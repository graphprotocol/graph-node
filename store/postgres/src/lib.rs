//! This crate implements the store for all chain and subgraph data. See the
//! [Store] for the details of how the store is organized across
//! different databases/shards.

#[macro_use]
extern crate diesel;
#[macro_use]
extern crate diesel_migrations;
#[macro_use]
extern crate diesel_derive_enum;

mod advisory_lock;
mod block_compression;
mod block_range;
mod block_store;
mod catalog;
mod chain_head_listener;
mod chain_store;
mod compress_blocks;
mod copy;
mod deployment;
mod deployment_store;
mod detail;
mod dynds;
mod fork;
mod functions;
mod jobs;
mod notification_listener;
mod parquet;
mod pool;
mod primary;
pub mod query_store;
mod relational;
mod relational_queries;
mod retry;
mod sql;
mod store;
mod store_events;
mod subgraph_store;
pub mod transaction_receipt;
mod vid_batcher;
mod writable;

pub mod graphman;

#[cfg(debug_assertions)]
pub mod layout_for_tests {
    pub use crate::block_range::*;
    pub use crate::block_store::FAKE_NETWORK_SHARED;
    pub use crate::catalog::set_account_like;
    pub use crate::primary::{
        Connection, EVENT_TAP, EVENT_TAP_ENABLED, Mirror, Namespace, make_dummy_site,
    };
    pub use crate::relational::*;
    pub use crate::relational_queries::CopyEntityBatchQuery;
    pub mod writable {
        pub use crate::writable::test_support::allow_steps;
    }
}

pub use self::block_compression::BlockCompression;
pub use self::block_store::primary::{add_chain, find_chain, update_chain_name};
pub use self::block_store::{BlockStore, ChainStoreConfig};
pub use self::chain_head_listener::ChainHeadUpdateListener;
pub use self::chain_store::{ChainStore, ChainStoreMetrics, Storage};
pub use self::compress_blocks::{
    CompressBlocksPause, CompressBlocksProgress, CompressBlocksReporter, CompressBlocksRequest,
    CompressBlocksStatus, CompressBlocksStep, ShrinkBlocksReport, ShrinkBlocksRequest,
};
pub use self::detail::DeploymentDetail;
pub use self::jobs::register as register_jobs;
pub use self::notification_listener::NotificationSender;
pub use self::pool::{AsyncPgConnection, ConnectionPool, ForeignServer, PoolCoordinator, PoolRole};
pub use self::primary::{RestoreMode, UnusedDeployment, db_version};
pub use self::store::Store;
pub use self::store_events::SubscriptionManager;
pub use self::subgraph_store::{DeploymentPlacer, PRIMARY_SHARD, Shard, SubgraphStore, unused};

/// This module is only meant to support command line tooling. It must not
/// be used in 'normal' graph-node code
pub mod command_support {
    pub mod catalog {
        pub use crate::block_store::primary as block_store;
        pub use crate::catalog::{Catalog, account_like};
        pub use crate::copy::{copy_state, copy_table_state};
        pub use crate::primary::{Connection, Mirror};
        pub use crate::primary::{
            Site, active_copies, deployment_schemas, ens_names, subgraph,
            subgraph_deployment_assignment, subgraph_version,
        };
    }
    pub mod index {
        pub use crate::relational::index::{CreateIndex, Expr, IndexCreator, Method};
    }
    pub use crate::deployment::{OnSync, on_sync};
    pub use crate::primary::Namespace;
    pub use crate::relational::prune::{Phase, PruneState, PruneTableState, Viewer};
    pub use crate::relational::{Catalog, Column, ColumnType, Layout, SqlName};
}
