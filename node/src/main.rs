use clap::Parser as _;
use git_testament::git_testament;
use graph::{env::EnvVars, log::logger_with_guard, prelude::*};
use graph_core::polling_monitor::ipfs_service;
use graph_node::launcher::Shutdown;
use graph_node::{launcher, opt};
use std::sync::atomic::Ordering;
use tokio::time::Instant;

git_testament!(TESTAMENT);

lazy_static! {
    pub static ref MAX_BLOCKING_THREADS: usize = std::env::var("GRAPH_MAX_BLOCKING_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(512);
}

/// Time reserved at the end of the shutdown timeout to write out log records
const LOG_FLUSH_TIME: Duration = Duration::from_secs(1);

fn main() {
    graph::tls::install_default_crypto_provider();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .max_blocking_threads(*MAX_BLOCKING_THREADS)
        .build()
        .unwrap();
    let code = runtime.block_on(async { main_inner().await });
    // Exit without shutting down the runtime, which would wait for blocking
    // tasks that never finish, like the job runner
    std::process::exit(code)
}

async fn main_inner() -> i32 {
    env_logger::init();

    let env_vars = Arc::new(EnvVars::from_env().unwrap());
    let opt = opt::Opt::parse();

    // Set up logger
    let (logger, log_guard) = logger_with_guard(opt.debug);
    debug!(
        logger,
        "Runtime configured with {} max blocking threads", *MAX_BLOCKING_THREADS
    );

    // Listen for signals first so that a signal during startup also stops
    // the node
    let mut signals = Signals::new();
    let shutdown = Shutdown::default();
    let signal = tokio::select! {
        () = start(&logger, opt, env_vars.cheap_clone(), shutdown.clone()) => {
            unreachable!("the node runs until it receives a signal")
        }
        (signal, _) = signals.next() => signal,
    };

    let deadline = Instant::now() + env_vars.shutdown_timeout;
    info!(logger, "Received {signal}, shutting down; send it again to exit immediately";
        "timeout_s" => env_vars.shutdown_timeout.as_secs());
    shutdown.token.cancel();
    shutdown.tasks.close();

    let wait = tokio::time::timeout_at(deadline - LOG_FLUSH_TIME, shutdown.tasks.wait());
    let code = tokio::select! {
        res = wait => match res {
            Ok(()) if !shutdown.failed.load(Ordering::SeqCst) => {
                info!(logger, "Shutdown complete");
                0
            }
            Ok(()) => {
                error!(logger, "Shutdown complete, but writing subgraph changes failed");
                1
            }
            Err(_) => {
                error!(logger, "Shutdown timed out"; "pending_tasks" => shutdown.tasks.len());
                1
            }
        },
        (signal, code) = signals.next() => {
            warn!(logger, "Received {signal} again, exiting immediately");
            code
        }
    };

    // Write out buffered log records, but do not wait past the deadline
    let (flushed, wait_flushed) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(log_guard);
        let _ = flushed.send(());
    });
    let _ = wait_flushed.recv_timeout(deadline.saturating_duration_since(Instant::now()));
    code
}

/// Start the node; it runs until the process exits
async fn start(logger: &Logger, opt: opt::Opt, env_vars: Arc<EnvVars>, shutdown: Shutdown) {
    let (prometheus_registry, metrics_registry) = launcher::setup_metrics(logger);

    let ipfs_client = graph::ipfs::new_ipfs_client(&opt.ipfs, &metrics_registry, logger)
        .await
        .unwrap_or_else(|err| panic!("Failed to create IPFS client: {err:#}"));

    let ipfs_service = ipfs_service(
        ipfs_client.cheap_clone(),
        env_vars.mappings.max_ipfs_file_bytes,
        env_vars.mappings.ipfs_timeout,
        env_vars.mappings.ipfs_request_limit,
    );

    let link_resolver = Arc::new(IpfsResolver::new(ipfs_client, env_vars.cheap_clone()));

    launcher::run(
        logger.clone(),
        opt,
        env_vars,
        ipfs_service,
        link_resolver,
        None,
        prometheus_registry,
        metrics_registry,
        shutdown,
    )
    .await;
}

/// SIGTERM and SIGINT, with the exit code of a process they kill
#[cfg(unix)]
struct Signals(tokio::signal::unix::Signal, tokio::signal::unix::Signal);

#[cfg(unix)]
impl Signals {
    fn new() -> Self {
        use tokio::signal::unix::{SignalKind, signal};
        let handle = |kind| signal(kind).expect("failed to install signal handler");
        Self(
            handle(SignalKind::terminate()),
            handle(SignalKind::interrupt()),
        )
    }

    async fn next(&mut self) -> (&'static str, i32) {
        tokio::select! {
            _ = self.0.recv() => ("SIGTERM", 143),
            _ = self.1.recv() => ("SIGINT", 130),
        }
    }
}

#[cfg(not(unix))]
struct Signals;

#[cfg(not(unix))]
impl Signals {
    fn new() -> Self {
        Self
    }

    async fn next(&mut self) -> (&'static str, i32) {
        let _ = tokio::signal::ctrl_c().await;
        ("Ctrl-C", 130)
    }
}
