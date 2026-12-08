//! Postgres connection strings, and connecting with them, with TLS as in
//! libpq
//!
//! The parser of tokio-postgres knows `sslmode` only as `disable`, `prefer`
//! and `require`, and doesn't know `sslrootcert`. `ConnConfig` takes those
//! parameters out of a connection string and interprets them as libpq
//! does, leaves everything else to tokio-postgres, and builds the OpenSSL
//! connector for each connection. The pools and the notification listener
//! both connect through it.

use std::borrow::Cow;
use std::fs;
use std::iter::Peekable;
use std::path::{Path, PathBuf};
use std::str::{CharIndices, FromStr};

use anyhow::{Context, anyhow, bail};
use diesel::ConnectionError;
use diesel_async::AsyncPgConnection;
use openssl::ssl::{SslConnector, SslMethod, SslVerifyMode};
use openssl::x509::X509;
use openssl::x509::store::{X509Store, X509StoreBuilder};
use percent_encoding::percent_decode_str;
use postgres_openssl::MakeTlsConnector;
use tokio_postgres::config::{Host, SslMode};
use tokio_postgres::error::SqlState;

/// The parameters that `ConnConfig` handles instead of tokio-postgres
const TLS_PARAMS: [&str; 3] = ["sslmode", "sslnegotiation", "sslrootcert"];

/// What a connection string's `sslmode` and `sslrootcert` ask for
#[derive(Clone, Debug, PartialEq, Eq)]
enum Tls {
    /// `disable`, and any `sslmode` for Unix-domain sockets: never TLS
    Disable,
    /// `allow`: first without TLS, and with TLS if `pg_hba.conf` rejects
    /// that
    Allow,
    /// `prefer`, the default: TLS if the server supports it, and without
    /// TLS if `pg_hba.conf` rejects the connection with TLS
    Prefer,
    /// `require` without `sslrootcert`: always TLS
    Require,
    /// `verify-ca`, `verify-full`, and `require` with `sslrootcert`: always
    /// TLS, and the server's certificate must chain to `roots`. With
    /// `host` (`verify-full`), it must also name the host the connection
    /// string gives
    Verify { roots: RootCerts, host: bool },
}

/// The value of `sslrootcert`
#[derive(Clone, Debug, PartialEq, Eq)]
enum RootCerts {
    /// A file with one or more certificates in PEM format
    File(PathBuf),
    /// `system`: the system's trusted roots
    System,
}

/// A parsed Postgres connection string. It is either a URL
/// (`postgresql://...`) or a list of `key=value` pairs, as in libpq.
///
/// In `allow` and `prefer`, the server's certificate is not checked: libpq
/// checks it there when `sslrootcert` is set, but connects without TLS if
/// the check fails, which defeats the check. As libpq, the certificate
/// files are read for each connection, so that changes to them take effect
/// without a restart. Unlike libpq, there are no default certificate files
/// in `~/.postgresql`, and the `PGSSLMODE` etc. environment variables are not
/// read.
#[derive(Clone, Debug)]
pub struct ConnConfig {
    /// Everything but `TLS_PARAMS`
    config: tokio_postgres::Config,
    tls: Tls,
}

impl FromStr for ConnConfig {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (rest, params) = if s.starts_with("postgres://") || s.starts_with("postgresql://") {
            take_from_url(s)?
        } else {
            take_from_key_values(s)?
        };
        let config = rest
            .parse::<tokio_postgres::Config>()
            .map_err(anyhow::Error::from)?;

        // As in libpq, a later value overrides an earlier one, and an
        // empty file name means none
        let (mut mode, mut roots) = (None, None);
        for (name, value) in params {
            match (name.as_str(), value.as_str()) {
                ("sslmode", _) => mode = Some(value),
                // Not supported yet: tokio-postgres does it without the
                // ALPN that servers require
                ("sslnegotiation", "postgres") => {}
                ("sslnegotiation", "direct") => bail!("sslnegotiation=direct is not supported"),
                ("sslnegotiation", other) => bail!(r#"invalid sslnegotiation value: "{other}""#),
                ("sslrootcert", "system") => roots = Some(RootCerts::System),
                ("sslrootcert", "") => roots = None,
                ("sslrootcert", file) => roots = Some(RootCerts::File(file.into())),
                _ => unreachable!("only TLS_PARAMS are taken"),
            }
        }

        // `sslrootcert=system` makes `verify-full` the default, and
        // forbids anything weaker
        let default = match roots {
            Some(RootCerts::System) => "verify-full",
            _ => "prefer",
        };
        let mode = mode.as_deref().unwrap_or(default);
        let mut tls = match (mode, roots) {
            (
                weak @ ("disable" | "allow" | "prefer" | "require" | "verify-ca"),
                Some(RootCerts::System),
            ) => bail!(
                r#"weak sslmode "{weak}" may not be used with sslrootcert=system (use "verify-full")"#
            ),
            ("disable", _) => Tls::Disable,
            ("allow", _) => Tls::Allow,
            ("prefer", _) => Tls::Prefer,
            ("require", None) => Tls::Require,
            ("require" | "verify-ca", Some(roots)) => Tls::Verify { roots, host: false },
            ("verify-full", Some(roots)) => Tls::Verify { roots, host: true },
            ("verify-ca" | "verify-full", None) => bail!(
                r#"sslmode "{mode}" needs sslrootcert, the root certificates to check the server's certificate against"#
            ),
            (mode, _) => bail!(r#"invalid sslmode value: "{mode}""#),
        };

        let (hosts, addrs) = (config.get_hosts(), config.get_hostaddrs());
        if matches!(tls, Tls::Verify { host: true, .. }) && hosts.is_empty() && !addrs.is_empty() {
            bail!("host name must be specified for a verified SSL connection");
        }
        // libpq ignores `sslmode` for Unix-domain sockets. With `hostaddr`,
        // the connection goes over TCP whatever `host` says
        if addrs.is_empty() && !hosts.is_empty() && hosts.iter().all(|h| !matches!(h, Host::Tcp(_)))
        {
            tls = Tls::Disable;
        }

        Ok(Self { config, tls })
    }
}

impl ConnConfig {
    /// The connection string's parameters other than those for TLS
    pub(crate) fn config(&self) -> &tokio_postgres::Config {
        &self.config
    }

    /// Connect for the pools
    pub(crate) async fn connect(&self) -> Result<AsyncPgConnection, ConnectionError> {
        let bad = ConnectionError::BadConnection;
        let tls = self.connector().map_err(|e| bad(format!("{e:#}")))?;
        let res = match self.attempt(self.ssl_mode()).connect(tls.clone()).await {
            Err(e) => match self.fallback(&e) {
                Some(mode) => {
                    (self.attempt(mode).connect(tls).await).map_err(|e2| self.both(&e, mode, &e2))
                }
                None => Err(describe(&e)),
            },
            Ok(conn) => Ok(conn),
        };
        let (client, conn) = res.map_err(bad)?;
        AsyncPgConnection::try_from_client_and_connection(client, conn).await
    }

    /// Connect with the synchronous client
    pub(crate) fn connect_sync(&self) -> Result<postgres::Client, anyhow::Error> {
        let tls = self.connector()?;
        let attempt = |mode| postgres::Config::from(self.attempt(mode));
        let res = match attempt(self.ssl_mode()).connect(tls.clone()) {
            Err(e) => match self.fallback(&e) {
                Some(mode) => attempt(mode)
                    .connect(tls)
                    .map_err(|e2| self.both(&e, mode, &e2)),
                None => Err(describe(&e)),
            },
            Ok(client) => Ok(client),
        };
        res.map_err(|e| anyhow!(e))
    }

    /// The `sslmode` for tokio-postgres' first attempt to connect
    fn ssl_mode(&self) -> SslMode {
        match self.tls {
            Tls::Disable | Tls::Allow => SslMode::Disable,
            Tls::Prefer => SslMode::Prefer,
            Tls::Require | Tls::Verify { .. } => SslMode::Require,
        }
    }

    /// The `sslmode` to try again with after the first attempt failed
    /// with `err`: `allow` tries with TLS, and `prefer` without, when the
    /// server rejected the connection with SQLSTATE 28000, which is how
    /// `pg_hba.conf` rejects a connection because of its encryption. libpq
    /// tries again after any error before authentication completes
    /// (`CONNECTION_AWAITING_RESPONSE` in `fe-connect.c`), which also
    /// repeats a wrong password; we report such errors as they are. With
    /// several hosts, the decision is made on the error from the last host,
    /// and the second attempt goes through all hosts again
    fn fallback(&self, err: &tokio_postgres::Error) -> Option<SslMode> {
        err.as_db_error()
            .filter(|e| *e.code() == SqlState::INVALID_AUTHORIZATION_SPECIFICATION)?;
        match self.tls {
            Tls::Allow => Some(SslMode::Require),
            Tls::Prefer => Some(SslMode::Disable),
            _ => None,
        }
    }

    /// The errors of both attempts, as libpq reports them
    fn both(
        &self,
        first: &tokio_postgres::Error,
        mode: SslMode,
        second: &tokio_postgres::Error,
    ) -> String {
        let second_attempt = match mode {
            SslMode::Disable => "without TLS",
            _ => "with TLS",
        };
        format!(
            "{}; then {second_attempt}: {}",
            describe(first),
            describe(second)
        )
    }

    fn attempt(&self, ssl_mode: SslMode) -> tokio_postgres::Config {
        let mut config = self.config.clone();
        config.ssl_mode(ssl_mode);
        // As libpq, use the address as the name for TLS when there is no
        // host name; tokio-postgres would refuse TLS
        if config.get_hosts().is_empty() {
            for addr in self.config.get_hostaddrs() {
                config.host(addr.to_string());
            }
        }
        config
    }

    /// The TLS connector for a connection
    fn connector(&self) -> Result<MakeTlsConnector, anyhow::Error> {
        let mut builder = SslConnector::builder(SslMethod::tls_client())?;
        match &self.tls {
            Tls::Disable | Tls::Allow | Tls::Prefer | Tls::Require => {
                builder.set_verify(SslVerifyMode::NONE)
            }
            // `SslConnector` checks the chain by default, and the host name
            // when the connection is made
            Tls::Verify { roots, .. } => match roots {
                RootCerts::File(path) => builder.set_cert_store(
                    root_store(path).with_context(|| format!("sslrootcert {}", path.display()))?,
                ),
                // Only what `openssl_probe` finds: the vendored OpenSSL
                // looks for the system's roots only in `/usr/local/ssl`
                RootCerts::System => {
                    let probe = openssl_probe::probe();
                    if probe.cert_file.is_none() && probe.cert_dir.is_none() {
                        bail!("sslrootcert=system: no system root certificates found");
                    }
                    builder.set_cert_store(X509StoreBuilder::new()?.build());
                    builder.load_verify_locations(
                        probe.cert_file.as_deref(),
                        probe.cert_dir.as_deref(),
                    )?;
                }
            },
        }

        let mut connector = MakeTlsConnector::new(builder.build());
        if let Tls::Verify { host: false, .. } = self.tls {
            connector.set_callback(|config, _| {
                config.set_verify_hostname(false);
                Ok(())
            });
        }
        Ok(connector)
    }
}

/// `err` and its sources. The details, like the server's message or why
/// the server's certificate was rejected, are in the sources. Leave out
/// sources that only repeat what is already there, as OpenSSL's do
fn describe(err: &tokio_postgres::Error) -> String {
    let mut msg = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(err) = source {
        let detail = err.to_string();
        if !msg.contains(&detail) {
            msg.push_str(": ");
            msg.push_str(&detail);
        }
        source = err.source();
    }
    msg
}

/// A certificate store with the certificates in the PEM file `path`
fn root_store(path: &Path) -> Result<X509Store, anyhow::Error> {
    let certs = X509::stack_from_pem(&fs::read(path)?)?;
    if certs.is_empty() {
        bail!("no certificates found");
    }
    let mut store = X509StoreBuilder::new()?;
    for cert in certs {
        store.add_cert(cert)?;
    }
    Ok(store.build())
}

type Params = Vec<(String, String)>;

/// Take `TLS_PARAMS` out of the query of a `postgresql://` URL. Return the
/// URL without them, and their decoded keys and values
fn take_from_url(url: &str) -> Result<(String, Params), anyhow::Error> {
    fn decode(s: &str) -> Result<Cow<'_, str>, anyhow::Error> {
        Ok(percent_decode_str(s).decode_utf8()?)
    }

    // As tokio-postgres does, look for the query after the credentials,
    // which may contain a `?`
    let start = url.find('@').map_or(0, |at| at + 1);
    let Some(query) = url[start..].find('?').map(|q| start + q) else {
        return Ok((url.to_string(), vec![]));
    };

    let mut taken = vec![];
    let mut kept = vec![];
    for param in url[query + 1..].split('&') {
        match param.split_once('=') {
            Some((key, value)) if TLS_PARAMS.contains(&decode(key)?.as_ref()) => {
                taken.push((decode(key)?.into_owned(), decode(value)?.into_owned()))
            }
            _ => kept.push(param),
        }
    }

    let mut rest = url[..query].to_string();
    if !kept.is_empty() {
        rest.push('?');
        rest.push_str(&kept.join("&"));
    }
    Ok((rest, taken))
}

/// Take `TLS_PARAMS` out of a `key=value` connection string. Return a
/// connection string with the other parameters, and the taken keys and
/// values
fn take_from_key_values(s: &str) -> Result<(String, Params), anyhow::Error> {
    let (taken, kept): (Params, Params) = key_values(s)?
        .into_iter()
        .partition(|(key, _)| TLS_PARAMS.contains(&key.as_str()));
    let rest = kept
        .iter()
        .map(|(key, value)| {
            let value = value.replace('\\', r"\\").replace('\'', r"\'");
            format!("{key}='{value}'")
        })
        .collect::<Vec<_>>()
        .join(" ");
    Ok((rest, taken))
}

/// The keys and values of a `key=value` connection string, parsed as libpq
/// and tokio-postgres do: values can be in single quotes, and a backslash
/// escapes the next character. Errors give positions, not text, which
/// could be part of a password
fn key_values(s: &str) -> Result<Params, anyhow::Error> {
    fn skip_whitespace(chars: &mut Peekable<CharIndices>) {
        while chars.next_if(|(_, c)| c.is_whitespace()).is_some() {}
    }
    let pos = |chars: &mut Peekable<CharIndices>| chars.peek().map_or(s.len(), |(i, _)| *i);

    let mut chars = s.char_indices().peekable();
    let mut params = vec![];
    loop {
        skip_whitespace(&mut chars);
        let mut key = String::new();
        while let Some((_, c)) = chars.next_if(|(_, c)| !c.is_whitespace() && *c != '=') {
            key.push(c);
        }
        if key.is_empty() {
            return match chars.peek() {
                None => Ok(params),
                Some((i, _)) => Err(anyhow!("missing parameter name at byte {i}")),
            };
        }
        skip_whitespace(&mut chars);
        let at = pos(&mut chars);
        if chars.next().map(|(_, c)| c) != Some('=') {
            bail!("expected `=` at byte {at}");
        }
        skip_whitespace(&mut chars);

        let at = pos(&mut chars);
        let quoted = chars.next_if(|(_, c)| *c == '\'').is_some();
        let mut value = String::new();
        loop {
            match chars.next().map(|(_, c)| c) {
                Some('\'') if quoted => break,
                Some(c) if c.is_whitespace() && !quoted => break,
                Some('\\') => value.extend(chars.next().map(|(_, c)| c)),
                Some(c) => value.push(c),
                None if quoted => bail!("unterminated quoted value at byte {at}"),
                None => break,
            }
        }
        if value.is_empty() && !quoted {
            bail!("missing value at byte {at}");
        }
        params.push((key, value));
    }
}

#[cfg(test)]
mod tests;
