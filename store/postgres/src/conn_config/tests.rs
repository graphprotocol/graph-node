use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use openssl::asn1::Asn1Time;
use openssl::bn::BigNum;
use openssl::ec::{EcGroup, EcKey};
use openssl::hash::MessageDigest;
use openssl::nid::Nid;
use openssl::pkey::{PKey, Private};
use openssl::ssl::{SslAcceptor, SslMethod};
use openssl::x509::extension::{BasicConstraints, KeyUsage, SubjectAlternativeName};
use openssl::x509::{X509, X509Builder, X509NameBuilder};
use tempfile::TempDir;
use tokio_postgres::config::{Host, SslMode};

use super::{ConnConfig, RootCerts, Tls};

fn parse(s: &str) -> ConnConfig {
    s.parse()
        .unwrap_or_else(|e| panic!("failed to parse `{s}`: {e:#}"))
}

fn parse_err(s: &str) -> String {
    match s.parse::<ConnConfig>() {
        Ok(config) => panic!("`{s}` parsed as {config:?}"),
        Err(e) => format!("{e:#}"),
    }
}

fn verify(path: &str, host: bool) -> Tls {
    Tls::Verify {
        roots: RootCerts::File(path.into()),
        host,
    }
}

#[test]
fn url_parameters_are_split() {
    let config = parse(
        "postgresql://user:p%40ss?word@db.example:5433/graph\
         ?application_name=gn&sslmode=verify-full&sslrootcert=%2Fetc%2Fca%20s.pem&connect_timeout=5",
    );
    assert_eq!(config.tls, verify("/etc/ca s.pem", true));
    let config = config.config();
    assert_eq!(config.get_user(), Some("user"));
    assert_eq!(config.get_password(), Some(&b"p@ss?word"[..]));
    assert_eq!(config.get_dbname(), Some("graph"));
    assert_eq!(config.get_ports(), &[5433]);
    assert_eq!(config.get_application_name(), Some("gn"));
    assert_eq!(config.get_connect_timeout(), Some(&Duration::from_secs(5)));

    let config = parse("postgres://user@db.example/graph?sslmode=require");
    assert_eq!(config.tls, Tls::Require);
    assert_eq!(config.config().get_dbname(), Some("graph"));
}

#[test]
fn key_value_parameters_are_split() {
    let config = parse(
        r"host=db.example dbname='my db'  password='it\'s \\ ok' sslmode = verify-ca sslrootcert='/etc/ca s.pem' user=me",
    );
    assert_eq!(config.tls, verify("/etc/ca s.pem", false));
    let config = config.config();
    assert_eq!(config.get_dbname(), Some("my db"));
    assert_eq!(config.get_password(), Some(&br"it's \ ok"[..]));
    assert_eq!(config.get_user(), Some("me"));

    assert_eq!(parse("host=h sslmode=require").tls, Tls::Require);
    assert_eq!(parse("sslmode=disable").tls, Tls::Disable);
    assert_eq!(parse("").tls, Tls::Prefer);
}

#[test]
fn sslmode_maps_as_in_libpq() {
    use SslMode as M;
    let system = Tls::Verify {
        roots: RootCerts::System,
        host: true,
    };
    let cases = [
        ("", Tls::Prefer, M::Prefer),
        ("sslmode=disable", Tls::Disable, M::Disable),
        ("sslmode=allow", Tls::Allow, M::Disable),
        ("sslmode=prefer", Tls::Prefer, M::Prefer),
        ("sslmode=require", Tls::Require, M::Require),
        // The root certificates are not used without `require` or stronger
        ("sslmode=prefer&sslrootcert=/c", Tls::Prefer, M::Prefer),
        ("sslmode=allow&sslrootcert=/c", Tls::Allow, M::Disable),
        // `require` with root certificates is `verify-ca`
        (
            "sslmode=require&sslrootcert=/c",
            verify("/c", false),
            M::Require,
        ),
        (
            "sslmode=verify-ca&sslrootcert=/c",
            verify("/c", false),
            M::Require,
        ),
        (
            "sslmode=verify-full&sslrootcert=/c",
            verify("/c", true),
            M::Require,
        ),
        // An empty file name is no file
        ("sslmode=require&sslrootcert=", Tls::Require, M::Require),
        // The last value counts
        ("sslmode=require&sslmode=disable", Tls::Disable, M::Disable),
        ("sslrootcert=system", system, M::Require),
    ];
    for (params, tls, ssl_mode) in cases {
        let config = parse(&format!("postgresql://u@h/db?{params}"));
        assert_eq!(config.tls, tls, "{params}");
        assert_eq!(config.ssl_mode(), ssl_mode, "{params}");
    }

    // As libpq, `sslmode` doesn't apply to Unix-domain sockets
    let config = parse("host=/run/postgresql sslmode=verify-full sslrootcert=/ca.pem");
    assert_eq!(config.tls, Tls::Disable);
    let config = parse("host=/run/postgresql,db.example sslmode=require");
    assert_eq!(config.tls, Tls::Require);

    // Without a host name, the address is the name for TLS
    let config = parse("hostaddr=10.0.0.1 sslmode=require");
    assert_eq!(config.config().get_hosts(), &[]);
    let hosts = config.attempt(SslMode::Require).get_hosts().to_vec();
    assert_eq!(hosts, [Host::Tcp("10.0.0.1".to_string())]);

    // With `hostaddr`, the connection goes over TCP
    let config = parse("host=/tmp hostaddr=127.0.0.1 sslmode=require");
    assert_eq!(config.tls, Tls::Require);
}

#[test]
fn bad_tls_parameters_are_rejected() {
    let weak = r#"weak sslmode "#;
    let cases = [
        (
            "sslmode=verify_full",
            r#"invalid sslmode value: "verify_full""#,
        ),
        ("sslmode=", r#"invalid sslmode value: """#),
        (
            "sslmode=verify-ca",
            r#"sslmode "verify-ca" needs sslrootcert"#,
        ),
        (
            "host=h sslmode=verify-full",
            r#"sslmode "verify-full" needs sslrootcert"#,
        ),
        ("sslmode=require&sslrootcert=system", weak),
        (
            "sslmode=verify-full&sslrootcert=/c&sslnegotiation=direct",
            "not supported",
        ),
        (
            "sslnegotiation=fast",
            r#"invalid sslnegotiation value: "fast""#,
        ),
        // Parameters tokio-postgres doesn't know are still errors
        ("sslcert=/c.pem", "unknown option `sslcert`"),
        ("sslcrl=/crl.pem", "unknown option `sslcrl`"),
        (
            "hostaddr=10.0.0.1 sslmode=verify-full sslrootcert=/c",
            "host name must be specified",
        ),
        // Positions, not text that could be part of a password
        (
            "host=h password=hunter2 secretpart dbname=x",
            "expected `=` at byte 35",
        ),
        (
            "host=h password='hunter2",
            "unterminated quoted value at byte 16",
        ),
    ];
    for (params, msg) in cases {
        // Key-value strings contain spaces
        let err = match params.contains(' ') {
            true => parse_err(params),
            false => parse_err(&format!("postgresql://u@h/db?{params}")),
        };
        assert!(err.contains(msg), "{params}: `{err}` lacks `{msg}`");
        assert!(
            !err.contains("hunter2") && !err.contains("secretpart"),
            "{err}"
        );
    }
}

/// The certificates for the fake servers, in `dir`
struct Pki {
    dir: TempDir,
    server: (X509, PKey<Private>),
}

impl Pki {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();

        let ca_key = key();
        let ca = cert("Test CA", &ca_key, None, 1);
        let server_key = key();
        let server = cert("localhost", &server_key, Some((&ca, &ca_key)), 2);
        // A CA with the same name, but another key
        let other_ca_key = key();
        let other_ca = cert("Test CA", &other_ca_key, None, 1);

        let write = |name: &str, pem: Vec<u8>| std::fs::write(dir.path().join(name), pem).unwrap();
        write("ca.pem", ca.to_pem().unwrap());
        write("other-ca.pem", other_ca.to_pem().unwrap());

        Pki {
            dir,
            server: (server, server_key),
        }
    }

    fn path(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    /// The fake server's TLS
    fn acceptor(&self) -> SslAcceptor {
        let mut builder = SslAcceptor::mozilla_intermediate_v5(SslMethod::tls_server()).unwrap();
        builder.set_certificate(&self.server.0).unwrap();
        builder.set_private_key(&self.server.1).unwrap();
        builder.build()
    }
}

fn key() -> PKey<Private> {
    let group = EcGroup::from_curve_name(Nid::X9_62_PRIME256V1).unwrap();
    PKey::from_ec_key(EcKey::generate(&group).unwrap()).unwrap()
}

/// A certificate for `cn`, signed by `issuer`, or a self-signed CA
/// certificate without an issuer
fn cert(
    cn: &str,
    key: &PKey<Private>,
    issuer: Option<(&X509, &PKey<Private>)>,
    serial: u32,
) -> X509 {
    let mut name = X509NameBuilder::new().unwrap();
    name.append_entry_by_nid(Nid::COMMONNAME, cn).unwrap();
    let name = name.build();

    let mut builder = X509Builder::new().unwrap();
    builder.set_version(2).unwrap();
    let serial = BigNum::from_u32(serial).unwrap().to_asn1_integer().unwrap();
    builder.set_serial_number(&serial).unwrap();
    builder.set_subject_name(&name).unwrap();
    builder.set_pubkey(key).unwrap();
    builder
        .set_not_before(&Asn1Time::days_from_now(0).unwrap())
        .unwrap();
    builder
        .set_not_after(&Asn1Time::days_from_now(1).unwrap())
        .unwrap();
    let signer = match issuer {
        None => {
            builder.set_issuer_name(&name).unwrap();
            let ca = BasicConstraints::new().critical().ca().build().unwrap();
            builder.append_extension(ca).unwrap();
            let usage = KeyUsage::new().critical().key_cert_sign().build().unwrap();
            builder.append_extension(usage).unwrap();
            key
        }
        Some((issuer, issuer_key)) => {
            builder.set_issuer_name(issuer.subject_name()).unwrap();
            let san = SubjectAlternativeName::new()
                .dns(cn)
                .ip("127.0.0.1")
                .build(&builder.x509v3_context(Some(issuer), None))
                .unwrap();
            builder.append_extension(san).unwrap();
            issuer_key
        }
    };
    builder.sign(signer, MessageDigest::sha256()).unwrap();
    builder.build()
}

/// A fake Postgres server on a local port. It answers a request for TLS
/// as `acceptor` says. It refuses a startup with TLS with `tls_refusal`, a
/// SQLSTATE and a message, and one without TLS with libpq's `no
/// encryption` error unless `plaintext`. It notes each startup it accepts,
/// and then closes the connection
struct Server {
    port: u16,
    startups: Arc<Mutex<Vec<&'static str>>>,
}

type Refusal = Option<(&'static str, &'static str)>;

const TLS: &str = "startup with TLS";
const PLAINTEXT: &str = "startup without TLS";
const REFUSED: &str = "FATAL: no encryption";
const SSL_REFUSED: &str = "pg_hba.conf rejects connection, SSL encryption";
const NO_TLS: &str = "server does not support TLS";
const UNVERIFIED: &str = "certificate verify failed";

impl Server {
    fn new(acceptor: Option<SslAcceptor>, tls_refusal: Refusal, plaintext: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let startups = Arc::new(Mutex::new(vec![]));
        let notes = startups.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let (acceptor, notes) = (acceptor.clone(), notes.clone());
                let stream = stream.unwrap();
                std::thread::spawn(move || {
                    let refusals = [
                        tls_refusal,
                        (!plaintext).then_some(("28000", "no encryption")),
                    ];
                    Self::handle(stream, acceptor.as_ref(), refusals, &notes)
                });
            }
        });
        Server { port, startups }
    }

    /// Note the startup before closing the connection, so that the note
    /// is there when the client sees the connection close
    fn handle(
        mut stream: TcpStream,
        acceptor: Option<&SslAcceptor>,
        [tls_refusal, plaintext_refusal]: [Refusal; 2],
        notes: &Mutex<Vec<&'static str>>,
    ) -> io::Result<()> {
        const SSL_REQUEST: [u8; 4] = 80877103u32.to_be_bytes();

        /// Accept or refuse the startup message the client just sent
        fn startup(
            stream: &mut impl Write,
            refusal: Refusal,
            note: &'static str,
            notes: &Mutex<Vec<&'static str>>,
        ) -> io::Result<()> {
            match refusal {
                None => {
                    notes.lock().unwrap().push(note);
                    Ok(())
                }
                Some((code, msg)) => refuse(stream, code, msg),
            }
        }

        if read_message(&mut stream)? != SSL_REQUEST {
            return startup(&mut stream, plaintext_refusal, PLAINTEXT, notes);
        }
        match acceptor {
            None => {
                stream.write_all(b"N")?;
                read_message(&mut stream)?;
                startup(&mut stream, plaintext_refusal, PLAINTEXT, notes)
            }
            Some(acceptor) => {
                stream.write_all(b"S")?;
                let mut stream = acceptor.accept(stream).map_err(io::Error::other)?;
                read_message(&mut stream)?;
                startup(&mut stream, tls_refusal, TLS, notes)
            }
        }
    }

    /// How a connection attempt that failed with `err` went: the
    /// server's note on its startup, or `err` if there was no startup
    fn outcome(&self, err: String) -> String {
        let startups = std::mem::take(&mut *self.startups.lock().unwrap());
        if startups.is_empty() {
            err
        } else {
            startups.join(", ")
        }
    }
}

fn read_message(stream: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut len = [0; 4];
    stream.read_exact(&mut len)?;
    let mut body = vec![0; u32::from_be_bytes(len) as usize - 4];
    stream.read_exact(&mut body)?;
    Ok(body)
}

/// Send a Postgres error with SQLSTATE `code` and `msg`
fn refuse(stream: &mut impl Write, code: &str, msg: &str) -> io::Result<()> {
    let mut fields = vec![];
    for (field, value) in [(b'S', "FATAL"), (b'C', code), (b'M', msg)] {
        fields.push(field);
        fields.extend(value.as_bytes());
        fields.push(0);
    }
    fields.push(0);
    let mut message = vec![b'E'];
    message.extend((fields.len() as u32 + 4).to_be_bytes());
    message.extend(fields);
    stream.write_all(&message)?;
    stream.flush()
}

struct Servers {
    pki: Pki,
    /// Only TLS
    tls: Server,
    /// TLS, or without
    mixed: Server,
    /// Never TLS
    plain: Server,
    /// Offers TLS, but `pg_hba.conf` accepts only connections without TLS
    nossl: Server,
    /// `pg_hba.conf` rejects both kinds of connections
    neither: Server,
    /// Offers TLS, accepts connections without TLS, but refuses the
    /// password over TLS
    bad_password: Server,
}

impl Servers {
    fn new() -> Self {
        let pki = Pki::new();
        let hba = Some(("28000", SSL_REFUSED));
        let password = Some(("28P01", "password authentication failed"));
        Servers {
            tls: Server::new(Some(pki.acceptor()), None, false),
            mixed: Server::new(Some(pki.acceptor()), None, true),
            plain: Server::new(None, None, true),
            nossl: Server::new(Some(pki.acceptor()), hba, true),
            neither: Server::new(Some(pki.acceptor()), hba, false),
            bad_password: Server::new(Some(pki.acceptor()), password, true),
            pki,
        }
    }

    /// The test cases: the connection string, the server, and what the
    /// outcome must contain. The server's certificate is for `localhost`
    /// and `127.0.0.1`, and connections go to `127.0.0.1` whatever the
    /// host. Without a host, the connection string has only the address;
    /// a host that is a path is a Unix-domain socket
    fn cases(&self) -> Vec<(String, &Server, &'static str)> {
        let (tls, mixed, plain, nossl) = (&self.tls, &self.mixed, &self.plain, &self.nossl);
        let (neither, bad_password) = (&self.neither, &self.bad_password);
        let host = "localhost";
        let wrong = "db.invalid";
        let both = "SSL encryption; then without TLS: db error: FATAL: no encryption";
        let no_name = "no hostname provided";
        let cases = [
            (host, tls, "", TLS),
            (host, mixed, "", TLS),
            (host, plain, "", PLAINTEXT),
            (host, nossl, "", PLAINTEXT),
            (host, tls, "sslmode=disable", REFUSED),
            (host, mixed, "sslmode=disable", PLAINTEXT),
            (host, plain, "sslmode=disable", PLAINTEXT),
            (host, tls, "sslmode=allow", TLS),
            (host, mixed, "sslmode=allow", PLAINTEXT),
            (host, plain, "sslmode=allow", PLAINTEXT),
            (host, tls, "sslmode=prefer", TLS),
            (host, mixed, "sslmode=prefer", TLS),
            (host, plain, "sslmode=prefer", PLAINTEXT),
            (host, nossl, "sslmode=prefer", PLAINTEXT),
            // Only `pg_hba.conf` rejections make `prefer` try without TLS
            (host, neither, "sslmode=prefer", both),
            (
                host,
                bad_password,
                "sslmode=prefer",
                "password authentication failed",
            ),
            (host, tls, "sslmode=prefer&{other_ca}", TLS),
            ("", tls, "sslmode=prefer", TLS),
            (host, tls, "sslmode=require", TLS),
            (host, plain, "sslmode=require", NO_TLS),
            (host, nossl, "sslmode=require", SSL_REFUSED),
            (host, tls, "sslmode=require&{ca}", TLS),
            (host, tls, "sslmode=require&{other_ca}", UNVERIFIED),
            (wrong, tls, "sslmode=require&{ca}", TLS),
            ("", tls, "sslmode=require", TLS),
            ("/tmp", tls, "sslmode=require", no_name),
            (host, tls, "sslmode=verify-ca&{ca}", TLS),
            (host, tls, "sslmode=verify-ca&{other_ca}", UNVERIFIED),
            (wrong, tls, "sslmode=verify-ca&{ca}", TLS),
            (host, plain, "sslmode=verify-ca&{ca}", NO_TLS),
            (host, nossl, "sslmode=verify-ca&{ca}", SSL_REFUSED),
            ("", tls, "sslmode=verify-ca&{ca}", TLS),
            (host, tls, "sslmode=verify-full&{ca}", TLS),
            ("127.0.0.1", tls, "sslmode=verify-full&{ca}", TLS),
            (host, tls, "sslmode=verify-full&{other_ca}", UNVERIFIED),
            (wrong, tls, "sslmode=verify-full&{ca}", "hostname mismatch"),
            ("db.invalid,localhost", tls, "sslmode=verify-full&{ca}", TLS),
            (host, plain, "sslmode=verify-full&{ca}", NO_TLS),
            (host, nossl, "sslmode=verify-full&{ca}", SSL_REFUSED),
            ("/tmp", tls, "sslmode=verify-full&{ca}", no_name),
            // The test CA is not one of the system's roots
            (host, tls, "sslrootcert=system", UNVERIFIED),
        ];

        let path = |name| self.pki.path(name);
        cases
            .into_iter()
            .map(|(host, server, params, expected)| {
                let params = params
                    .replace("{ca}", &format!("sslrootcert={}", path("ca.pem")))
                    .replace(
                        "{other_ca}",
                        &format!("sslrootcert={}", path("other-ca.pem")),
                    );
                let conn_str = match host {
                    "" | "/tmp" => format!(
                        "host={host} hostaddr=127.0.0.1 port={} user=graph {}",
                        server.port,
                        params.replace('&', " ")
                    )
                    .replace("host= ", ""),
                    _ => url(host, server.port, &params),
                };
                (conn_str, server, expected)
            })
            .collect()
    }
}

/// A connection string for `hosts`, a comma-separated list, all at
/// `127.0.0.1:port`
fn url(hosts: &str, port: u16, params: &str) -> String {
    let addrs = hosts.split(',').map(|_| "127.0.0.1").collect::<Vec<_>>();
    let hosts = hosts
        .split(',')
        .map(|host| format!("{host}:{port}"))
        .collect::<Vec<_>>();
    format!(
        "postgresql://graph:pw@{}/graph?hostaddr={}&{params}",
        hosts.join(","),
        addrs.join(",")
    )
}

#[graph::test]
async fn pool_connections_use_tls_as_sslmode_asks() {
    let servers = Servers::new();
    for (conn_str, server, expected) in servers.cases() {
        let outcome = match parse(&conn_str).connect().await {
            Ok(_) => panic!("the fake server completed a connection"),
            Err(e) => server.outcome(e.to_string()),
        };
        assert!(
            outcome.contains(expected),
            "{conn_str}: `{outcome}` lacks `{expected}`"
        );
    }
}

#[test]
fn listener_connections_use_tls_as_sslmode_asks() {
    let servers = Servers::new();
    for (conn_str, server, expected) in servers.cases() {
        let outcome = match parse(&conn_str).connect_sync() {
            Ok(_) => panic!("the fake server completed a connection"),
            Err(e) => server.outcome(format!("{e:#}")),
        };
        assert!(
            outcome.contains(expected),
            "{conn_str}: `{outcome}` lacks `{expected}`"
        );
    }
}

/// `sslrootcert=system` uses the system's roots, and checks the host name.
/// The test runs itself in a child process, with `SSL_CERT_FILE` and
/// `SSL_CERT_DIR` making the test CA the system's only root
#[test]
fn system_roots_are_used_with_the_host_name() {
    const CONN_STR: &str = "GRAPH_TEST_SYSTEM_ROOTS_CONN_STR";
    if let Ok(conn_str) = std::env::var(CONN_STR) {
        match parse(&conn_str).connect_sync() {
            Ok(_) => println!("outcome: connected"),
            Err(e) => println!("outcome: {e:#}"),
        }
        return;
    }

    let pki = Pki::new();
    let server = Server::new(Some(pki.acceptor()), None, false);
    let no_certs = TempDir::new().unwrap();
    for (host, expected) in [("localhost", TLS), ("db.invalid", "hostname mismatch")] {
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "conn_config::tests::system_roots_are_used_with_the_host_name",
            ])
            .args(["--nocapture", "--test-threads=1"])
            .env("SSL_CERT_FILE", pki.path("ca.pem"))
            .env("SSL_CERT_DIR", no_certs.path())
            .env(CONN_STR, url(host, server.port, "sslrootcert=system"))
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let err = stdout
            .lines()
            .find_map(|line| line.split_once("outcome: ").map(|(_, outcome)| outcome))
            .unwrap_or_else(|| panic!("no outcome from the child process: {stdout}"));
        let outcome = server.outcome(err.to_string());
        assert!(
            outcome.contains(expected),
            "{host}: `{outcome}` lacks `{expected}`"
        );
    }
}

#[test]
fn certificate_files_are_checked() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("missing.pem").display().to_string();
    let empty = dir.path().join("empty.pem").display().to_string();
    std::fs::write(Path::new(&empty), "").unwrap();
    for (file, msg) in [(missing, "No such file"), (empty, "no certificates found")] {
        let config = parse(&format!("host=h sslmode=verify-ca sslrootcert={file}"));
        let err = format!("{:#}", config.connector().err().unwrap());
        assert!(err.contains(msg) && err.contains("sslrootcert"), "{err}");
    }
}
