use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use hyper::Request;
use hyper::body::Incoming;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::anyhow;
use crate::cheap_clone::CheapClone;
use crate::hyper::server::conn::http1;
use crate::hyper::service::service_fn;
use crate::hyper_util::rt::TokioIo;
use crate::hyper_util::server::graceful::GracefulShutdown;
use crate::slog::error;

use crate::prelude::Logger;

use super::query::ServerResult;

/// A handle to the server. The `handle` completes once the server has shut
/// down. The `accepting` field is only used in tests to check if the server
/// is running
pub struct ServerHandle {
    pub handle: JoinHandle<()>,
    pub local_addr: SocketAddr,
    pub accepting: Arc<AtomicBool>,
}

/// Serve requests on `port` with `handler` until `shutdown` is cancelled.
/// Then stop accepting connections, close idle ones and finish the
/// requests in flight.
pub async fn start<F, S>(
    logger: Logger,
    port: u16,
    shutdown: CancellationToken,
    handler: F,
) -> Result<ServerHandle, anyhow::Error>
where
    F: Fn(Request<Incoming>) -> S + Send + Clone + 'static,
    S: Future<Output = ServerResult> + Send + 'static,
{
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    let accepting = Arc::new(AtomicBool::new(false));
    let accepting2 = accepting.cheap_clone();
    let handle = crate::spawn(async move {
        let connections = GracefulShutdown::new();
        accepting2.store(true, std::sync::atomic::Ordering::SeqCst);
        loop {
            let (stream, _) = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                res = listener.accept() => match res {
                    Ok(res) => res,
                    Err(e) => {
                        error!(logger, "Error accepting connection"; "error" => e.to_string());
                        continue;
                    }
                },
            };

            // Use an adapter to access something implementing `tokio::io` traits as if they implement
            // `hyper::rt` IO traits.
            let io = TokioIo::new(stream);

            let handler = handler.clone();
            let conn = http1::Builder::new().serve_connection(io, service_fn(handler));
            // Spawn a tokio task to serve multiple connections concurrently
            tokio::task::spawn(connections.watch(conn));
        }
        drop(listener);
        connections.shutdown().await;
    });
    Ok(ServerHandle {
        handle,
        local_addr,
        accepting,
    })
}

#[cfg(test)]
mod tests {
    use http_body_util::Full;
    use hyper::Response;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;
    use tokio::sync::Notify;

    use super::*;

    #[crate::test]
    async fn shutdown_finishes_requests_in_flight() {
        let shutdown = CancellationToken::new();
        let (entered, release) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        let handler = {
            let (entered, release) = (entered.clone(), release.clone());
            move |_req| {
                let (entered, release) = (entered.clone(), release.clone());
                async move {
                    entered.notify_one();
                    release.notified().await;
                    Ok(Response::new(Full::from("done")))
                }
            }
        };
        let server = start(crate::log::discard(), 0, shutdown.clone(), handler)
            .await
            .unwrap();
        let addr = SocketAddr::from(([127, 0, 0, 1], server.local_addr.port()));

        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET / HTTP/1.1\r\nhost: localhost\r\n\r\n")
            .await
            .unwrap();
        entered.notified().await;

        shutdown.cancel();
        // The listener closes, the request in flight keeps the server running
        while TcpStream::connect(addr).await.is_ok() {
            tokio::task::yield_now().await;
        }
        assert!(!server.handle.is_finished());

        release.notify_one();
        let mut response = String::new();
        client.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(response.ends_with("done"), "{response}");
        server.handle.await.unwrap();
    }
}
