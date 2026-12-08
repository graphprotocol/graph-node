use std::sync::Arc;

use futures03::future::BoxFuture;

use crate::components::store::{DeploymentLocator, StoreError};

/// Completes once a stopped deployment has written all its changes and its
/// writer has stopped
pub type SubgraphStopped = BoxFuture<'static, Result<(), StoreError>>;

/// A `SubgraphInstanceManager` loads and manages subgraph instances.
///
/// When a subgraph is added, the subgraph instance manager creates and starts
/// a subgraph instances for the subgraph. When a subgraph is removed, the
/// subgraph instance manager stops and removes the corresponding instance.
#[async_trait::async_trait]
pub trait SubgraphInstanceManager: Send + Sync + 'static {
    async fn start_subgraph(self: Arc<Self>, loc: DeploymentLocator, stop_block: Option<i32>);

    /// Stop indexing the deployment. The returned future waits until the
    /// deployment has finished its current block and written its queued
    /// changes, and then stops its writer; callers must run it to
    /// completion.
    async fn stop_subgraph(&self, loc: DeploymentLocator) -> SubgraphStopped;
}
