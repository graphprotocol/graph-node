use std::iter::FromIterator;
use std::{collections::HashMap, sync::Arc};

use graph::components::store::BLOCK_CACHE_SIZE;
use graph::prelude::{MetricsRegistry, NodeId, o};
use graph::slog::warn;
use graph::url::Url;
use graph::{
    prelude::{CheapClone, Logger, info},
    util::security::SafeDisplay,
};
use graph_store_postgres::{
    BlockStore as DieselBlockStore, ChainHeadUpdateListener as PostgresChainHeadUpdateListener,
    ChainStoreMetrics, ConnectionPool, ForeignServer, NotificationSender, PRIMARY_SHARD,
    PoolCoordinator, PoolRole, Shard as ShardName, Store as DieselStore, SubgraphStore,
    SubscriptionManager,
};

use crate::config::{Config, Shard};

pub struct StoreBuilder {
    logger: Logger,
    subgraph_store: Arc<SubgraphStore>,
    pools: HashMap<ShardName, ConnectionPool>,
    subscription_manager: Arc<SubscriptionManager>,
    chain_head_update_listener: Arc<PostgresChainHeadUpdateListener>,
    /// Map network names to the shards where they are/should be stored
    /// and their cache_size setting
    chains: HashMap<String, (ShardName, i32)>,
    pub coord: Arc<PoolCoordinator>,
    registry: Arc<MetricsRegistry>,
}

impl StoreBuilder {
    /// Set up all stores, and run migrations. This does a complete store
    /// setup whereas other methods here only get connections for an already
    /// initialized store
    pub async fn new(
        logger: &Logger,
        node: &NodeId,
        config: &Config,
        fork_base: Option<Url>,
        registry: Arc<MetricsRegistry>,
    ) -> Self {
        let primary_shard = config.primary_store().clone();

        let subscription_manager = Arc::new(SubscriptionManager::new(
            logger.cheap_clone(),
            primary_shard.connection.clone(),
            registry.clone(),
        ));

        let (store, pools, coord) = Self::make_subgraph_store_and_pools(
            logger,
            node,
            config,
            fork_base,
            registry.cheap_clone(),
        );

        // Try to perform setup (migrations etc.) for all the pools. If this
        // attempt doesn't work for all of them because the database is
        // unavailable, they will try again later in the normal course of
        // using the pool
        coord.setup_all(logger).await;

        let chains = HashMap::from_iter(config.chains.chains.iter().map(|(name, chain)| {
            let shard = ShardName::new(chain.shard.to_string())
                .expect("config validation catches invalid names");
            (name.to_string(), (shard, chain.cache_size))
        }));

        let chain_head_update_listener = Arc::new(PostgresChainHeadUpdateListener::new(
            logger,
            registry.cheap_clone(),
            primary_shard.connection.clone(),
        ));

        Self {
            logger: logger.cheap_clone(),
            subgraph_store: store,
            pools,
            subscription_manager,
            chain_head_update_listener,
            chains,
            coord,
            registry,
        }
    }

    /// Make a `ShardedStore` across all configured shards, and also return
    /// the main connection pools for each shard, but not any pools for
    /// replicas
    pub fn make_subgraph_store_and_pools(
        logger: &Logger,
        node: &NodeId,
        config: &Config,
        fork_base: Option<Url>,
        registry: Arc<MetricsRegistry>,
    ) -> (
        Arc<SubgraphStore>,
        HashMap<ShardName, ConnectionPool>,
        Arc<PoolCoordinator>,
    ) {
        let notification_sender = Arc::new(NotificationSender::new(registry.cheap_clone()));

        let servers = config
            .stores
            .iter()
            .map(|(name, shard)| {
                ForeignServer::new_from_raw(name.to_string(), &shard.connection).map(|server| {
                    server.with_fdw_address(shard.fdw_host.as_deref(), shard.fdw_port)
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .expect("connection url's contain enough detail");
        let servers = Arc::new(servers);
        let coord = Arc::new(PoolCoordinator::new(logger, servers));

        let shards: Vec<_> = config
            .stores
            .iter()
            .filter_map(|(name, shard)| {
                let logger = logger.new(o!("shard" => name.to_string()));
                let pool_size = shard.pool_size.size_for(node, name).unwrap_or_else(|_| {
                    panic!("cannot determine the pool size for store {}", name)
                });
                if pool_size == 0 {
                    if name == PRIMARY_SHARD.as_str() {
                        panic!("pool size for primary shard must be greater than 0");
                    } else {
                        warn!(
                            logger,
                            "pool size for shard {} is 0, ignoring this shard", name
                        );
                        return None;
                    }
                }

                let conn_pool = Self::main_pool(
                    &logger,
                    node,
                    name,
                    shard,
                    registry.cheap_clone(),
                    coord.clone(),
                );

                let (read_only_conn_pools, weights) = Self::replica_pools(
                    &logger,
                    node,
                    name,
                    shard,
                    registry.cheap_clone(),
                    coord.clone(),
                );

                let name =
                    ShardName::new(name.to_string()).expect("shard names have been validated");
                Some((name, conn_pool, read_only_conn_pools, weights))
            })
            .collect();

        let pools: HashMap<_, _> = HashMap::from_iter(
            shards
                .iter()
                .map(|(name, pool, _, _)| (name.clone(), pool.clone())),
        );

        let store = Arc::new(SubgraphStore::new(
            logger,
            shards,
            Arc::new(config.deployment.clone()),
            notification_sender,
            fork_base,
            registry,
        ));

        (store, pools, coord)
    }

    pub async fn make_store(
        logger: &Logger,
        pools: HashMap<ShardName, ConnectionPool>,
        subgraph_store: Arc<SubgraphStore>,
        chains: HashMap<String, (ShardName, i32)>,
        networks: Vec<String>,
        registry: Arc<MetricsRegistry>,
    ) -> Arc<DieselStore> {
        let networks = networks
            .into_iter()
            .map(|name| {
                let (shard, cache_size) = chains
                    .get(&name)
                    .cloned()
                    .unwrap_or_else(|| (PRIMARY_SHARD.clone(), BLOCK_CACHE_SIZE));
                (name, shard, cache_size)
            })
            .collect();

        let logger = logger.new(o!("component" => "BlockStore"));

        let chain_store_metrics = Arc::new(ChainStoreMetrics::new(registry));
        let block_store = DieselBlockStore::new(
            logger,
            networks,
            pools,
            subgraph_store.notification_sender(),
            chain_store_metrics,
        )
        .await
        .expect("Creating the BlockStore works");
        block_store
            .update_db_version()
            .await
            .expect("Updating `db_version` should work");

        Arc::new(DieselStore::new(subgraph_store, block_store))
    }

    /// Create a connection pool for the main (non-replica) database of a
    /// shard
    pub fn main_pool(
        logger: &Logger,
        node: &NodeId,
        name: &str,
        shard: &Shard,
        registry: Arc<MetricsRegistry>,
        coord: Arc<PoolCoordinator>,
    ) -> ConnectionPool {
        let logger = logger.new(o!("pool" => "main"));
        let pool_size = shard
            .pool_size
            .size_for(node, name)
            .unwrap_or_else(|_| panic!("cannot determine the pool size for store {}", name));
        let fdw_pool_size = shard
            .fdw_pool_size
            .size_for(node, name)
            .unwrap_or_else(|_| panic!("cannot determine the fdw pool size for store {}", name));
        info!(
            logger,
            "Connecting to Postgres";
            "url" => SafeDisplay(shard.connection.as_str()),
            "conn_pool_size" => pool_size,
            "weight" => shard.weight
        );
        coord.create_pool(
            &logger,
            name,
            PoolRole::Main,
            shard.connection.clone(),
            pool_size,
            Some(fdw_pool_size),
            registry.cheap_clone(),
        )
    }

    /// Create connection pools for each of the replicas
    fn replica_pools(
        logger: &Logger,
        node: &NodeId,
        name: &str,
        shard: &Shard,
        registry: Arc<MetricsRegistry>,
        coord: Arc<PoolCoordinator>,
    ) -> (Vec<ConnectionPool>, Vec<usize>) {
        let mut weights: Vec<_> = vec![shard.weight];
        (
            shard
                .replicas
                .values()
                .enumerate()
                .map(|(i, replica)| {
                    let pool = format!("replica{}", i + 1);
                    let logger = logger.new(o!("pool" => pool.clone()));
                    info!(
                        &logger,
                        "Connecting to Postgres (read replica {})", i+1;
                        "url" => SafeDisplay(replica.connection.as_str()),
                        "weight" => replica.weight
                    );
                    weights.push(replica.weight);
                    let pool_size = replica.pool_size.size_for(node, name).unwrap_or_else(|_| {
                        panic!("we can determine the pool size for replica {}", name)
                    });

                    coord.clone().create_pool(
                        &logger,
                        name,
                        PoolRole::Replica(pool),
                        replica.connection.clone(),
                        pool_size,
                        None,
                        registry.cheap_clone(),
                    )
                })
                .collect(),
            weights,
        )
    }

    /// Return a store that combines both a `Store` for subgraph data
    /// and a `BlockStore` for all chain related data
    pub async fn network_store(self, networks: Vec<impl Into<String>>) -> Arc<DieselStore> {
        Self::make_store(
            &self.logger,
            self.pools,
            self.subgraph_store,
            self.chains,
            networks.into_iter().map(Into::into).collect(),
            self.registry,
        )
        .await
    }

    pub fn subscription_manager(&self) -> Arc<SubscriptionManager> {
        self.subscription_manager.cheap_clone()
    }

    pub fn chain_head_update_listener(&self) -> Arc<PostgresChainHeadUpdateListener> {
        self.chain_head_update_listener.clone()
    }

    pub fn primary_pool(&self) -> ConnectionPool {
        self.pools.get(&*PRIMARY_SHARD).unwrap().clone()
    }
}
