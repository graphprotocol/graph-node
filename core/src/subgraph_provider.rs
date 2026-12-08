use std::{collections::HashMap, sync::Arc, time::Instant};

use graph::{
    cheap_clone::CheapClone as _,
    components::{
        metrics::subgraph::SubgraphCountMetric,
        store::DeploymentLocator,
        subgraph::{SubgraphInstanceManager, SubgraphStopped},
    },
    futures03::{FutureExt as _, future::join_all},
    log::factory::LoggerFactory,
    tokio_util::sync::CancellationToken,
};
use parking_lot::Mutex;
use slog::debug;

/// Starts and stops subgraph deployments.
///
/// Forwards subgraph deployment start and stop requests to the subgraph instance manager.
pub struct SubgraphProvider {
    logger_factory: LoggerFactory,
    count_metrics: Arc<SubgraphCountMetric>,

    /// Handles the processing of started subgraph deployments.
    instance_manager: Arc<dyn SubgraphInstanceManager>,

    /// The started subgraphs with their start request tasks, or `None` once
    /// the provider is shut down.
    ///
    /// Used to ignore duplicate start requests and to stop active start request tasks.
    assignments: Mutex<Option<HashMap<DeploymentLocator, tokio::task::JoinHandle<()>>>>,

    /// Cancelled when a pending stop of a deployment has finished. Starting
    /// the deployment waits for it, as it would otherwise pick up the
    /// writer that the stop shuts down.
    pending_stops: Arc<Mutex<HashMap<DeploymentLocator, CancellationToken>>>,
}

impl SubgraphProvider {
    /// Creates a new subgraph provider.
    ///
    /// # Arguments
    /// - `logger_factory`: Creates loggers for each subgraph deployment start/stop request
    /// - `count_metrics`: Tracks the number of started subgraph deployments
    /// - `instance_manager`: Handles the processing of started subgraph deployments
    pub fn new(
        logger_factory: &LoggerFactory,
        count_metrics: Arc<SubgraphCountMetric>,
        instance_manager: Arc<dyn SubgraphInstanceManager>,
    ) -> Self {
        let logger = logger_factory.component_logger("SubgraphProvider", None);
        let logger_factory = logger_factory.with_parent(logger.cheap_clone());

        debug!(logger, "Creating subgraph provider");

        Self {
            logger_factory,
            count_metrics,
            instance_manager,
            assignments: Mutex::new(Some(HashMap::new())),
            pending_stops: Default::default(),
        }
    }
}

#[async_trait::async_trait]
impl SubgraphInstanceManager for SubgraphProvider {
    async fn start_subgraph(self: Arc<Self>, loc: DeploymentLocator, stop_block: Option<i32>) {
        let logger = self
            .logger_factory
            .subgraph_logger(&loc)
            .new(slog::o!("method" => "start_subgraph"));

        let mut assignments = self.assignments.lock();
        let Some(assignments) = assignments.as_mut() else {
            debug!(logger, "Not starting subgraph, shutting down");
            return;
        };
        if assignments.contains_key(&loc) {
            debug!(logger, "Subgraph is already started");
            return;
        }

        self.count_metrics.deployment_count.inc();
        let pending_stop = self.pending_stops.lock().remove(&loc);

        let handle = tokio::spawn({
            let instance_manager = self.instance_manager.cheap_clone();
            let loc = loc.cheap_clone();
            let start_instant = Instant::now();

            async move {
                if let Some(pending_stop) = pending_stop {
                    pending_stop.cancelled().await;
                }
                debug!(logger, "Starting subgraph");

                instance_manager.start_subgraph(loc, stop_block).await;

                debug!(logger, "Subgraph started";
                    "duration_ms" => start_instant.elapsed().as_millis()
                );
            }
        });

        assignments.insert(loc, handle);
    }

    async fn stop_subgraph(&self, loc: DeploymentLocator) -> SubgraphStopped {
        let logger = self
            .logger_factory
            .subgraph_logger(&loc)
            .new(slog::o!("method" => "stop_subgraph"));

        debug!(logger, "Stopping subgraph");

        let handle = self
            .assignments
            .lock()
            .as_mut()
            .and_then(|a| a.remove(&loc));
        let Some(handle) = handle else {
            debug!(logger, "Subgraph is not started");
            return graph::futures03::future::ok(()).boxed();
        };

        self.stop(loc, handle).await
    }
}

impl SubgraphProvider {
    /// Stop all started subgraphs and ignore start requests from now on
    pub async fn shutdown(&self) -> Vec<SubgraphStopped> {
        let started = self.assignments.lock().take().unwrap_or_default();
        join_all(
            started
                .into_iter()
                .map(|(loc, handle)| self.stop(loc, handle)),
        )
        .await
    }

    async fn stop(
        &self,
        loc: DeploymentLocator,
        handle: tokio::task::JoinHandle<()>,
    ) -> SubgraphStopped {
        handle.abort();
        self.count_metrics.deployment_count.dec();

        let stopped = self.instance_manager.stop_subgraph(loc.cheap_clone()).await;
        let done = CancellationToken::new();
        self.pending_stops.lock().insert(loc, done.clone());
        let (done, pending_stops) = (done.drop_guard(), self.pending_stops.cheap_clone());
        async move {
            let res = stopped.await;
            drop(done);
            pending_stops.lock().retain(|_, stop| !stop.is_cancelled());
            res
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use graph::components::store::DeploymentId;
    use graph::prelude::{DeploymentHash, MetricsRegistry};

    use super::*;

    /// Counts starts; stops finish once `stops_done` is cancelled
    #[derive(Default)]
    struct MockInstanceManager {
        starts: AtomicUsize,
        stops_done: CancellationToken,
    }

    #[async_trait::async_trait]
    impl SubgraphInstanceManager for MockInstanceManager {
        async fn start_subgraph(self: Arc<Self>, _: DeploymentLocator, _: Option<i32>) {
            self.starts.fetch_add(1, Ordering::SeqCst);
        }

        async fn stop_subgraph(&self, _: DeploymentLocator) -> SubgraphStopped {
            let done = self.stops_done.clone();
            async move {
                done.cancelled().await;
                Ok(())
            }
            .boxed()
        }
    }

    #[graph::test]
    async fn start_waits_for_pending_stop() {
        let registry = Arc::new(MetricsRegistry::mock());
        let logger_factory = LoggerFactory::new(graph::log::discard(), None, registry.clone());
        let instance_manager = Arc::new(MockInstanceManager::default());
        let provider = Arc::new(SubgraphProvider::new(
            &logger_factory,
            Arc::new(SubgraphCountMetric::new(registry)),
            instance_manager.clone(),
        ));
        let loc = DeploymentLocator::new(DeploymentId(1), DeploymentHash::new("Qm1").unwrap());
        let starts = || instance_manager.starts.load(Ordering::SeqCst);

        provider
            .cheap_clone()
            .start_subgraph(loc.clone(), None)
            .await;
        while starts() < 1 {
            tokio::task::yield_now().await;
        }
        let stopped = graph::spawn(provider.stop_subgraph(loc.clone()).await);
        provider
            .cheap_clone()
            .start_subgraph(loc.clone(), None)
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(starts(), 1, "the second start waits for the stop");

        instance_manager.stops_done.cancel();
        stopped.await.unwrap().unwrap();
        while starts() < 2 {
            tokio::task::yield_now().await;
        }
    }
}
