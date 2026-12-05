//! Test ChainStore implementation of Store, in particular, how
//! the chain head pointer gets updated in various situations

use diesel_async::RunQueryDsl;
use graph::blockchain::{Block as _, BlockHash, BlockPtr};
use graph::data::store::ethereum::call;
use graph::data::store::scalar::Bytes;
use graph::env::ENV_VARS;
use graph::futures03::executor;
use graph::futures03::future::{BoxFuture, FutureExt as _};
use graph::prelude::alloy::primitives::{Address, B256};
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use graph::cheap_clone::CheapClone;
use graph::prelude::alloy;
use graph::prelude::{BlockNumber, MetricsRegistry, QueryStoreManager, QueryTarget, StoreError};
use graph::prelude::{anyhow::Error, anyhow::anyhow};
use graph::{components::store::BlockStore as _, prelude::DeploymentHash};
use graph::{
    components::store::ChainHeadStore as _, components::store::ChainStore as _,
    prelude::EthereumCallCache as _,
};
use graph_store_postgres::Store as DieselStore;
use graph_store_postgres::{
    BlockCompression, ChainStoreMetrics, CompressBlocksPause, CompressBlocksProgress,
    CompressBlocksReporter, CompressBlocksRequest, CompressBlocksStatus, CompressBlocksStep,
    ShrinkBlocksRequest,
};
use graph_store_postgres::{ChainStore as DieselChainStore, layout_for_tests::FAKE_NETWORK_SHARED};

use test_store::block_store::{
    BLOCK_FIVE, BLOCK_FIVE_AFTER_SKIP, BLOCK_FOUR, BLOCK_FOUR_SKIPPED_2_AND_3, BLOCK_ONE,
    BLOCK_ONE_NO_PARENT, BLOCK_ONE_SIBLING, BLOCK_THREE, BLOCK_THREE_NO_PARENT,
    BLOCK_THREE_NO_TIMESTAMP, BLOCK_THREE_TIMESTAMP, BLOCK_THREE_TIMESTAMP_FIREHOSE, BLOCK_TWO,
    BLOCK_TWO_NO_PARENT, FakeBlock, FakeBlockList, GENESIS_BLOCK, NO_PARENT,
};
use test_store::*;

// The ancestor count we use for chain head updates. We keep this very small
// to make setting up the tests easier
const ANCESTOR_COUNT: BlockNumber = 3;

/// Test harness for running database integration tests.
fn run_test<F>(chain: FakeBlockList, test: F)
where
    F: Fn(Arc<DieselChainStore>, Arc<DieselStore>) -> Result<(), Error> + Send + 'static,
{
    run_test_sequentially(|store| async move {
        for name in &[NETWORK_NAME, FAKE_NETWORK_SHARED] {
            block_store::set_chain(chain.clone(), name).await;

            let chain_store = store
                .block_store()
                .chain_store(name)
                .await
                .expect("chain store");

            // Run test
            test(chain_store.cheap_clone(), store.cheap_clone()).unwrap_or_else(|err| {
                panic!(
                    "test finishes successfully on network {} with error {}",
                    name, err
                )
            });
        }
    });
}

fn run_test_async<R, F>(chain: FakeBlockList, test: F)
where
    F: Fn(Arc<DieselChainStore>, Arc<DieselStore>, Vec<(BlockPtr, BlockHash)>) -> R
        + Send
        + Sync
        + 'static,
    R: Future<Output = ()> + Send + 'static,
{
    run_test_sequentially(|store| async move {
        for name in &[NETWORK_NAME, FAKE_NETWORK_SHARED] {
            let cached = block_store::set_chain(chain.clone(), name).await;

            let chain_store = store
                .block_store()
                .chain_store(name)
                .await
                .expect("chain store");

            // Run test
            test(chain_store.cheap_clone(), store.clone(), cached).await;
        }
    });
}

/// Check that `attempt_chain_head_update` works as expected on the given
/// chain. After writing the blocks in `chain` to the store, call
/// `attempt_chain_head_update` and check its result. Check that the new head
/// is the one indicated in `head_exp`. If `missing` is not `None`, check that
/// `attempt_chain_head_update` reports that block as missing
fn check_chain_head_update_cache(
    chain: FakeBlockList,
    head_exp: Option<&'static FakeBlock>,
    missing: Option<&'static str>,
    cached_exp: usize,
) {
    let cached_exp = ENV_VARS.store.recent_blocks_cache_capacity.min(cached_exp);

    run_test_async(chain, move |store, _, cached| async move {
        let missing_act: Vec<_> = store
            .clone()
            .attempt_chain_head_update(ANCESTOR_COUNT)
            .await
            .expect("attempt_chain_head_update failed")
            .iter()
            .map(|h| format!("{:x}", h))
            .collect();
        let missing_exp: Vec<_> = missing.into_iter().collect();
        assert_eq!(missing_exp, missing_act);

        let head_hash_exp = head_exp.map(|block| block.hash.clone());
        let head_hash_act = store
            .chain_head_ptr()
            .await
            .expect("chain_head_ptr failed")
            .map(|ebp| ebp.hash_hex());
        assert_eq!(head_hash_exp, head_hash_act);

        assert_eq!(cached_exp, cached.len());
    })
}

fn check_chain_head_update(
    chain: FakeBlockList,
    head_exp: Option<&'static FakeBlock>,
    missing: Option<&'static str>,
) {
    let cached_exp = chain
        .iter()
        .filter(|block| block.number != 0)
        .fold((0, None), |(len, parent_hash), block| {
            match (len, parent_hash) {
                (0, None) => (1, Some(&block.hash)),
                (0, Some(_)) | (_, None) => unreachable!(),
                (len, Some(parent_hash)) => {
                    if &block.parent_hash == parent_hash {
                        (len + 1, Some(&block.hash))
                    } else {
                        (1, Some(&block.hash))
                    }
                }
            }
        })
        .0;

    check_chain_head_update_cache(chain, head_exp, missing, cached_exp);
}

#[test]
fn genesis_only() {
    check_chain_head_update(vec![&*GENESIS_BLOCK], Some(&GENESIS_BLOCK), None);
}

#[test]
fn genesis_plus_one() {
    check_chain_head_update(vec![&*GENESIS_BLOCK, &*BLOCK_ONE], Some(&BLOCK_ONE), None);
}

#[test]
fn genesis_plus_two() {
    check_chain_head_update(
        vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO],
        Some(&*BLOCK_TWO),
        None,
    );
}

#[test]
fn genesis_plus_one_with_sibling() {
    // Two valid blocks at the same height should give an error, but
    // we currently get one of them at random
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_ONE_SIBLING];
    check_chain_head_update_cache(chain, Some(&*BLOCK_ONE), None, 1);
}

#[test]
fn short_chain_missing_parent() {
    let chain = vec![&*BLOCK_ONE_NO_PARENT];
    check_chain_head_update(chain, None, Some(NO_PARENT));
}

#[test]
fn long_chain() {
    let chain = vec![
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_THREE,
        &*BLOCK_FOUR,
        &*BLOCK_FIVE,
    ];
    check_chain_head_update_cache(chain, Some(&*BLOCK_FIVE), None, 5);
}

#[test]
fn long_chain_missing_blocks_within_ancestor_count() {
    // BLOCK_THREE does not have a parent in the store
    let chain = vec![&*BLOCK_THREE, &*BLOCK_FOUR, &*BLOCK_FIVE];
    check_chain_head_update(chain, None, Some(&BLOCK_THREE.parent_hash));
}

#[test]
fn long_chain_missing_blocks_beyond_ancestor_count() {
    // We don't mind missing blocks ANCESTOR_COUNT many blocks out, in
    // this case BLOCK_ONE
    let chain = vec![&*BLOCK_TWO, &*BLOCK_THREE, &*BLOCK_FOUR, &*BLOCK_FIVE];
    check_chain_head_update(chain, Some(&*BLOCK_FIVE), None);
}

#[test]
fn long_chain_with_uncles() {
    let chain = vec![
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_TWO_NO_PARENT,
        &*BLOCK_THREE,
        &*BLOCK_THREE_NO_PARENT,
        &*BLOCK_FOUR,
    ];
    check_chain_head_update_cache(chain, Some(&*BLOCK_FOUR), None, 4);
}

#[test]
fn test_get_block_number() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    let subgraph = DeploymentHash::new("nonExistentSubgraph").unwrap();

    run_test_async(chain, move |_, subgraph_store, _| {
        let subgraph = subgraph.cheap_clone();
        async move {
            create_test_subgraph(&subgraph, "type Dummy @entity { id: ID! }").await;

            let query_store = subgraph_store
                .query_store(QueryTarget::Deployment(
                    subgraph.cheap_clone(),
                    Default::default(),
                ))
                .await
                .unwrap();

            let block = query_store
                .block_number(&GENESIS_BLOCK.block_hash())
                .await
                .expect("Found genesis block");
            assert_eq!(Some(0), block);

            let block = query_store
                .block_number(&BLOCK_ONE.block_hash())
                .await
                .expect("Found block 1");
            assert_eq!(Some(1), block);

            let block = query_store
                .block_number(&BLOCK_THREE.block_hash())
                .await
                .expect("Looked for block 3");
            assert!(block.is_none());
        }
    })
}

#[test]
fn block_hashes_by_number() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_TWO_NO_PARENT,
    ];
    run_test_async(chain, move |store, _, _| async move {
        let hashes = store.block_hashes_by_block_number(1).await.unwrap();
        assert_eq!(vec![BLOCK_ONE.block_hash()], hashes);

        let hashes = store.block_hashes_by_block_number(2).await.unwrap();
        assert_eq!(2, hashes.len());
        assert!(hashes.contains(&BLOCK_TWO.block_hash()));
        assert!(hashes.contains(&BLOCK_TWO_NO_PARENT.block_hash()));

        let hashes = store.block_hashes_by_block_number(127).await.unwrap();
        assert_eq!(0, hashes.len());

        let deleted = store
            .confirm_block_hash(1, &BLOCK_ONE.block_hash())
            .await
            .unwrap();
        assert_eq!(0, deleted);

        let deleted = store
            .confirm_block_hash(2, &BLOCK_TWO.block_hash())
            .await
            .unwrap();
        assert_eq!(1, deleted);

        // Make sure that we do not delete anything for a nonexistent block
        let deleted = store
            .confirm_block_hash(127, &GENESIS_BLOCK.block_hash())
            .await
            .unwrap();
        assert_eq!(0, deleted);

        let hashes = store.block_hashes_by_block_number(1).await.unwrap();
        assert_eq!(vec![BLOCK_ONE.block_hash()], hashes);

        let hashes = store.block_hashes_by_block_number(2).await.unwrap();
        assert_eq!(vec![BLOCK_TWO.block_hash()], hashes);
    })
}

#[track_caller]
fn check_ancestor(
    store: &Arc<DieselChainStore>,
    child: &FakeBlock,
    offset: BlockNumber,
    exp: &FakeBlock,
    root: Option<BlockHash>,
) -> Result<(), Error> {
    let act = executor::block_on(store.cheap_clone().ancestor_block(
        child.block_ptr(),
        offset,
        root,
    ))?
    .ok_or_else(|| anyhow!("block {} has no ancestor at offset {}", child.hash, offset))?;

    let act_ptr = act.1;
    let exp_ptr = exp.block_ptr();

    if exp_ptr != act_ptr {
        return Err(anyhow!("expected ptr `{}` but got `{}`", exp_ptr, act_ptr));
    }

    let act_hash = format!("{:x}", act.0.light_block().hash());
    let exp_hash = &exp.hash;

    if &act_hash != exp_hash {
        Err(anyhow!(
            "expected hash `{}` but got `{}`",
            exp_hash,
            act_hash
        ))
    } else {
        Ok(())
    }
}

#[test]
fn ancestor_block_simple() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_THREE,
        &*BLOCK_FOUR,
        &*BLOCK_FIVE,
    ];

    run_test(chain, move |store, _| -> Result<(), Error> {
        check_ancestor(&store, &BLOCK_FIVE, 1, &BLOCK_FOUR, None)?;
        check_ancestor(&store, &BLOCK_FIVE, 2, &BLOCK_THREE, None)?;
        check_ancestor(&store, &BLOCK_FIVE, 3, &BLOCK_TWO, None)?;
        check_ancestor(&store, &BLOCK_FIVE, 4, &BLOCK_ONE, None)?;
        check_ancestor(&store, &BLOCK_FIVE, 5, &GENESIS_BLOCK, None)?;
        check_ancestor(&store, &BLOCK_THREE, 2, &BLOCK_ONE, None)?;

        for offset in [6, 7, 8, 50].iter() {
            let offset = *offset;
            let res = executor::block_on(store.cheap_clone().ancestor_block(
                BLOCK_FIVE.block_ptr(),
                offset,
                None,
            ));
            assert!(res.is_err());
        }

        let block =
            executor::block_on(store.ancestor_block(BLOCK_TWO_NO_PARENT.block_ptr(), 1, None))?;
        assert!(block.is_none());
        Ok(())
    });
}

#[test]
fn ancestor_block_ommers() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_ONE_SIBLING,
        &*BLOCK_TWO,
    ];

    run_test(chain, move |store, _| -> Result<(), Error> {
        check_ancestor(&store, &BLOCK_ONE, 1, &GENESIS_BLOCK, None)?;
        check_ancestor(&store, &BLOCK_ONE_SIBLING, 1, &GENESIS_BLOCK, None)?;
        check_ancestor(&store, &BLOCK_TWO, 1, &BLOCK_ONE, None)?;
        check_ancestor(&store, &BLOCK_TWO, 2, &GENESIS_BLOCK, None)?;
        Ok(())
    });
}

#[test]
fn ancestor_block_skipped() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_FOUR_SKIPPED_2_AND_3,
        &BLOCK_FIVE_AFTER_SKIP,
    ];

    run_test(chain, move |store, _| -> Result<(), Error> {
        check_ancestor(&store, &BLOCK_FIVE_AFTER_SKIP, 2, &BLOCK_ONE, None)?;

        check_ancestor(
            &store,
            &BLOCK_FIVE_AFTER_SKIP,
            2,
            &BLOCK_FOUR_SKIPPED_2_AND_3,
            Some(BLOCK_ONE.block_hash()),
        )?;

        check_ancestor(&store, &BLOCK_FIVE_AFTER_SKIP, 5, &GENESIS_BLOCK, None)?;

        check_ancestor(
            &store,
            &BLOCK_FIVE_AFTER_SKIP,
            5,
            &BLOCK_ONE,
            Some(GENESIS_BLOCK.block_hash()),
        )?;

        Ok(())
    });
}

#[test]
fn eth_call_cache() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];

    run_test_async(chain, |store, _, _| async move {
        let logger = LOGGER.cheap_clone();
        fn ccr(value: &[u8]) -> call::Retval {
            call::Retval::Value(Bytes::from(value))
        }

        let address = alloy::primitives::Address::from_slice(&[
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ]);
        let call: [u8; 6] = [1, 2, 3, 4, 5, 6];
        let return_value: [u8; 3] = [7, 8, 9];

        let call = call::Request::new(address, call.to_vec(), 0);
        store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_ONE.block_ptr(),
                ccr(&return_value),
            )
            .await
            .unwrap();

        let ret = store
            .get_call(&call, GENESIS_BLOCK.block_ptr())
            .await
            .unwrap();
        assert!(ret.is_none());

        let ret = store
            .get_call(&call, BLOCK_ONE.block_ptr())
            .await
            .unwrap()
            .unwrap()
            .retval
            .unwrap();
        assert_eq!(&return_value, ret.as_slice());

        let ret = store.get_call(&call, BLOCK_TWO.block_ptr()).await.unwrap();
        assert!(ret.is_none());

        let new_return_value: [u8; 3] = [10, 11, 12];
        store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_TWO.block_ptr(),
                ccr(&new_return_value),
            )
            .await
            .unwrap();
        let ret = store
            .get_call(&call, BLOCK_TWO.block_ptr())
            .await
            .unwrap()
            .unwrap()
            .retval
            .unwrap();
        assert_eq!(&new_return_value, ret.as_slice());

        // Reverted calls should not be cached
        store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_THREE.block_ptr(),
                call::Retval::Null,
            )
            .await
            .unwrap();
        let ret = store
            .get_call(&call, BLOCK_THREE.block_ptr())
            .await
            .unwrap();
        assert_eq!(None, ret);

        // Empty return values should not be cached
        let return_value: [u8; 0] = [];
        store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_FOUR.block_ptr(),
                ccr(&return_value),
            )
            .await
            .unwrap();
        let ret = store.get_call(&call, BLOCK_FOUR.block_ptr()).await.unwrap();
        assert_eq!(None, ret);
    })
}

#[test]
fn test_disable_call_cache() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];

    run_test_async(chain, |store, _, _| async move {
        ENV_VARS.set_store_call_cache_disabled_for_tests(true);

        let logger = LOGGER.cheap_clone();
        let address = Address::new([1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 5]);
        let call: [u8; 6] = [1, 2, 3, 4, 5, 6];
        let return_value: [u8; 3] = [7, 8, 9];

        let call = call::Request::new(address, call.to_vec(), 0);

        store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_ONE.block_ptr(),
                call::Retval::Value(Bytes::from(return_value)),
            )
            .await
            .unwrap();

        let ret = store
            .cheap_clone()
            .get_call(&call, BLOCK_ONE.block_ptr())
            .await
            .unwrap();

        assert!(ret.is_none());
    });
}

#[test]
/// Tests mainly query correctness. Requires data in order not to hit early returns when no stale contracts are found.
fn test_clear_stale_call_cache() {
    let chain = vec![];

    #[derive(diesel::QueryableByName)]
    struct Namespace {
        #[diesel(sql_type = diesel::sql_types::Text)]
        namespace: String,
    }

    run_test_async(chain, |chain_store, _, _| async move {
        let logger = LOGGER.cheap_clone();
        let address = alloy::primitives::Address::from([
            1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 3,
        ]);
        let call: [u8; 6] = [1, 2, 3, 4, 5, 6];
        let return_value: [u8; 3] = [7, 8, 9];

        // Insert a call cache entry, otherwise it will hit an early return and won't test all queries
        let call = call::Request::new(address, call.to_vec(), 0);
        chain_store
            .cheap_clone()
            .set_call(
                &logger,
                call.cheap_clone(),
                BLOCK_ONE.block_ptr(),
                call::Retval::Value(Bytes::from(return_value)),
            )
            .await
            .unwrap();

        // Confirm the call cache entry is there
        let ret = chain_store
            .get_call(&call, BLOCK_ONE.block_ptr())
            .await
            .unwrap();
        assert!(ret.is_some());

        // Now we need to update the accessed_at timestamp to be stale, so it gets deleted
        // Get namespace from chains table in the primary
        let namespace: String = {
            let mut conn = PRIMARY_POOL.get().await.unwrap();
            diesel::sql_query(format!(
                "SELECT namespace FROM public.chains WHERE name = '{}'",
                chain_store.chain
            ))
            .get_result::<Namespace>(&mut conn)
            .await
            .unwrap()
            .namespace
        };

        // Determine the correct meta table name
        let meta_table: String = match namespace.as_str() {
            "public" => "eth_call_meta".to_owned(),
            _ => format!("{namespace}.call_meta"),
        };

        // Update accessed_at to be 8 days ago, so it's stale for a 7 day
        // threshold in the shard where the chain lives
        {
            let mut conn = chain_store.get_conn_for_test().await.unwrap();
            diesel::sql_query(format!(
                "UPDATE {meta_table} SET accessed_at = NOW() - INTERVAL '8 days' WHERE contract_address = $1"
            ))
            .bind::<diesel::sql_types::Bytea, _>(address.as_slice())
            .execute(&mut conn)
            .await
            .unwrap();
        }
        let result = chain_store.clear_stale_call_cache(7, None).await;
        assert!(result.is_ok());

        // Confirm the call cache entry was removed
        let ret = chain_store
            .get_call(&call, BLOCK_ONE.block_ptr())
            .await
            .unwrap();
        assert!(ret.is_none());
    });
}

/// Make sure that there is no column for compressed blocks and return a chain
/// store that does not know whether that column exists
async fn store_without_column(
    store: &DieselChainStore,
    diesel_store: &DieselStore,
    namespace: &str,
) -> Arc<DieselChainStore> {
    execute(
        store,
        format!("alter table {namespace}.blocks drop column if exists data_zstd"),
    )
    .await;
    new_store(store, diesel_store).await
}

/// Make sure that there is a column for compressed blocks and return a chain
/// store that does not know whether that column exists
async fn store_with_column(
    store: &DieselChainStore,
    diesel_store: &DieselStore,
    namespace: &str,
) -> Arc<DieselChainStore> {
    restore_column(store, namespace).await;
    new_store(store, diesel_store).await
}

async fn new_store(store: &DieselChainStore, diesel_store: &DieselStore) -> Arc<DieselChainStore> {
    let mut conn = PRIMARY_POOL.get().await.unwrap();
    let chain = graph_store_postgres::find_chain(&mut conn, &store.chain)
        .await
        .unwrap()
        .expect("the chain exists");
    diesel_store
        .block_store()
        .add_chain_store(&chain, false)
        .await
        .unwrap()
}

/// Add the column for compressed blocks if it does not exist
async fn restore_column(store: &DieselChainStore, namespace: &str) {
    execute(
        store,
        format!(
            "alter table {namespace}.blocks
               add column if not exists data_zstd bytea,
               alter column data_zstd set storage external"
        ),
    )
    .await;
}

/// What a test does when a run reaches a step
type StepHook =
    Box<dyn FnMut(CompressBlocksStep) -> BoxFuture<'static, Result<(), StoreError>> + Send>;

/// A reporter that remembers what happened, turns pauses into errors unless
/// told otherwise, and lets a test change the database during a run
#[derive(Default)]
struct TestReporter {
    messages: Vec<String>,
    pauses: Vec<CompressBlocksPause>,
    steps: Vec<CompressBlocksStep>,
    allow_pauses: bool,
    hook: Option<StepHook>,
}

impl TestReporter {
    fn with_hook(
        hook: impl FnMut(CompressBlocksStep) -> BoxFuture<'static, Result<(), StoreError>>
        + Send
        + 'static,
    ) -> Self {
        TestReporter {
            hook: Some(Box::new(hook)),
            ..Default::default()
        }
    }
}

#[async_trait::async_trait]
impl CompressBlocksReporter for TestReporter {
    fn message(&mut self, msg: &str) {
        self.messages.push(msg.to_string());
    }

    fn progress(&mut self, _: &CompressBlocksProgress) {}

    fn paused(&mut self, pause: &CompressBlocksPause) -> Result<(), StoreError> {
        self.pauses.push(pause.clone());
        if self.allow_pauses {
            Ok(())
        } else {
            Err(anyhow!("paused: {pause}").into())
        }
    }

    async fn reached(&mut self, step: CompressBlocksStep) -> Result<(), StoreError> {
        self.steps.push(step);
        match self.hook.as_mut() {
            Some(hook) => hook(step).await,
            None => Ok(()),
        }
    }
}

fn compress_request(compression: BlockCompression) -> CompressBlocksRequest {
    CompressBlocksRequest {
        compression,
        max_wal_rate: 1_000_000_000_000,
        vacuum_every: None,
        max_wal_backlog: 1_000_000_000_000,
        jobs: 1,
    }
}

/// Store the blocks with `compression` in a new run with `jobs` workers
async fn compress_with_jobs(
    store: &DieselChainStore,
    namespace: &str,
    jobs: usize,
    compression: BlockCompression,
) -> CompressBlocksProgress {
    reset_compress_blocks(store, namespace).await;
    let req = CompressBlocksRequest {
        jobs,
        ..compress_request(compression)
    };
    store
        .compress_blocks(&req, &mut TestReporter::default())
        .await
        .unwrap()
}

async fn compress_blocks(
    store: &DieselChainStore,
    compression: BlockCompression,
) -> Result<CompressBlocksProgress, StoreError> {
    store
        .compress_blocks(&compress_request(compression), &mut TestReporter::default())
        .await
}

/// Forget earlier runs so that the next run starts with the first block
async fn reset_compress_blocks(store: &DieselChainStore, namespace: &str) {
    execute(
        store,
        format!("delete from public.compress_blocks_progress where namespace = '{namespace}'"),
    )
    .await;
}

/// Read blocks through a chain store that has nothing cached in memory
async fn read_stored_blocks(store: &DieselChainStore, blocks: &[&FakeBlock]) -> Vec<String> {
    let hashes = blocks.iter().map(|block| block.block_hash()).collect();
    read_blocks(store, hashes).await
}

/// Read the blocks with the given hashes through the chain store
async fn read_blocks(store: &DieselChainStore, hashes: Vec<BlockHash>) -> Vec<String> {
    let store = compressing_store(store, BlockCompression::None);
    let mut blocks: Vec<_> = store
        .blocks(hashes)
        .await
        .unwrap()
        .iter()
        .map(|block| format!("{block:?}"))
        .collect();
    blocks.sort();
    blocks
}

fn uncompress(data_zstd: Option<&Vec<u8>>) -> serde_json::Value {
    let bytes = zstd::stream::decode_all(data_zstd.expect("the block is compressed").as_slice());
    serde_json::from_slice(&bytes.unwrap()).unwrap()
}

#[derive(diesel::QueryableByName)]
struct Name {
    #[diesel(sql_type = diesel::sql_types::Text)]
    name: String,
}

async fn names(store: &DieselChainStore, query: String) -> Vec<String> {
    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(query)
        .load::<Name>(&mut conn)
        .await
        .unwrap()
        .into_iter()
        .map(|name| name.name)
        .collect()
}

/// The tables and views in `namespace`
async fn tables(store: &DieselChainStore, namespace: &str) -> Vec<String> {
    names(
        store,
        format!(
            "select relname::text as name from pg_class
              where relnamespace = '{namespace}'::regnamespace
                and relkind in ('r', 'p', 'v', 'm', 'f')
              order by relname"
        ),
    )
    .await
}

/// The file in which the blocks table is stored
async fn blocks_file(store: &DieselChainStore, namespace: &str) -> Vec<String> {
    names(
        store,
        format!("select pg_relation_filepath('{namespace}.blocks') as name"),
    )
    .await
}

/// The `xmin` of the blocks with a number below `number`
async fn xmins(store: &DieselChainStore, namespace: &str, number: i64) -> Vec<String> {
    names(
        store,
        format!(
            "select xmin::text as name from {namespace}.blocks
              where number < {number} order by number"
        ),
    )
    .await
}

async fn count_compressed(store: &DieselChainStore, namespace: &str) -> usize {
    names(
        store,
        format!(
            "select hash::text as name from {namespace}.blocks
              where data ? '__zstd' and data_zstd is not null"
        ),
    )
    .await
    .len()
}

/// Add `count` copies of `BLOCK_ONE` with numbers from `first` on, each with
/// its own hash and about `pad` bytes of hex digits in `extraData`
async fn add_blocks(store: &DieselChainStore, namespace: &str, first: i64, count: i64, pad: i64) {
    use diesel::sql_types::{BigInt, Jsonb};

    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(format!(
        "insert into {namespace}.blocks(hash, number, parent_hash, data)
         select decode(lpad(to_hex(n), 64, '0'), 'hex'), n,
                decode(lpad(to_hex(n - 1), 64, '0'), 'hex'),
                jsonb_set(jsonb_set(jsonb_set($1,
                  '{{block,hash}}', to_jsonb('0x' || lpad(to_hex(n), 64, '0'))),
                  '{{block,number}}', to_jsonb('0x' || to_hex(n))),
                  '{{block,extraData}}', to_jsonb('0x' || coalesce(
                    (select string_agg(md5(n || '-' || i), '')
                       from generate_series(1, $4) i), '')))
           from generate_series($2, $2 + $3 - 1) n"
    ))
    .bind::<Jsonb, _>(BLOCK_ONE.data().unwrap())
    .bind::<BigInt, _>(first)
    .bind::<BigInt, _>(count)
    .bind::<BigInt, _>(pad / 32)
    .execute(&mut conn)
    .await
    .unwrap();
}

/// Return the storage type of the column for compressed blocks if it exists
async fn column_storage(store: &DieselChainStore, namespace: &str) -> Option<String> {
    use diesel::OptionalExtension as _;

    #[derive(diesel::QueryableByName)]
    struct Storage {
        #[diesel(sql_type = diesel::sql_types::Text)]
        storage: String,
    }

    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(format!(
        "select attstorage::text as storage from pg_attribute
          where attrelid = '{namespace}.blocks'::regclass and attname = 'data_zstd'"
    ))
    .get_result::<Storage>(&mut conn)
    .await
    .optional()
    .unwrap()
    .map(|s| s.storage)
}

/// Return a chain store that compresses blocks
fn compressing_store(
    store: &DieselChainStore,
    compression: BlockCompression,
) -> Arc<DieselChainStore> {
    let metrics = Arc::new(ChainStoreMetrics::new(Arc::new(MetricsRegistry::mock())));
    store.with_block_compression_for_tests(metrics, compression)
}

#[derive(diesel::QueryableByName, Debug)]
struct RawBlock {
    #[diesel(sql_type = diesel::sql_types::Jsonb)]
    data: serde_json::Value,
    #[diesel(sql_type = diesel::sql_types::Nullable<diesel::sql_types::Bytea>)]
    data_zstd: Option<Vec<u8>>,
}

impl RawBlock {
    fn is_compressed(&self) -> bool {
        self.data.get("__zstd") == Some(&serde_json::Value::Bool(true)) && self.data_zstd.is_some()
    }
}

/// Read what is stored in the database for `block`
async fn raw_block(store: &DieselChainStore, namespace: &str, block: &FakeBlock) -> RawBlock {
    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(format!(
        "select data, data_zstd from {namespace}.blocks where hash = $1"
    ))
    .bind::<diesel::sql_types::Bytea, _>(block.block_hash().as_slice())
    .get_result(&mut conn)
    .await
    .unwrap()
}

/// Return the namespace with the tables for the chain. Returns `None` if the
/// chain uses the tables that are shared between chains
async fn private_namespace(store: &DieselChainStore) -> Option<String> {
    #[derive(diesel::QueryableByName)]
    struct Namespace {
        #[diesel(sql_type = diesel::sql_types::Text)]
        namespace: String,
    }

    let mut conn = PRIMARY_POOL.get().await.unwrap();
    let Namespace { namespace } =
        diesel::sql_query("select namespace from public.chains where name = $1")
            .bind::<diesel::sql_types::Text, _>(&store.chain)
            .get_result(&mut conn)
            .await
            .unwrap();
    (namespace != "public").then_some(namespace)
}

async fn execute(store: &DieselChainStore, sql: String) {
    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(sql).execute(&mut conn).await.unwrap();
}

/// Count the blocks with the given number in the database
async fn count_blocks(store: &DieselChainStore, namespace: &str, number: i32) -> i64 {
    #[derive(diesel::QueryableByName)]
    struct Count {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        count: i64,
    }

    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(format!(
        "select count(*) as count from {namespace}.blocks where number = $1"
    ))
    .bind::<diesel::sql_types::BigInt, _>(number as i64)
    .get_result::<Count>(&mut conn)
    .await
    .unwrap()
    .count
}

/// Write a block directly to the database with `zstd` as the compressed data
async fn insert_compressed_block(
    store: &DieselChainStore,
    namespace: &str,
    block: &FakeBlock,
    zstd: Vec<u8>,
) {
    use diesel::sql_types::{BigInt, Bytea, Jsonb};

    let data = serde_json::json!({
        "timestamp": block.data().unwrap()["block"]["timestamp"],
        "__zstd": true
    });
    let parent_hash = BlockHash::try_from(block.parent_hash.as_str()).unwrap();
    let mut conn = store.get_conn_for_test().await.unwrap();
    diesel::sql_query(format!(
        "insert into {namespace}.blocks(hash, number, parent_hash, data, data_zstd)
         values($1, $2, $3, $4, $5)"
    ))
    .bind::<Bytea, _>(block.block_hash().as_slice())
    .bind::<BigInt, _>(block.number as i64)
    .bind::<Bytea, _>(parent_hash.as_slice())
    .bind::<Jsonb, _>(data)
    .bind::<Bytea, _>(zstd)
    .execute(&mut conn)
    .await
    .unwrap();
}

fn zstd(block: &FakeBlock) -> Vec<u8> {
    let json = serde_json::to_vec(&block.data().unwrap()).unwrap();
    zstd::bulk::compress(&json, 1).unwrap()
}

async fn read_block(store: &Arc<DieselChainStore>, block: &FakeBlock) -> Option<String> {
    let mut blocks = store
        .cheap_clone()
        .blocks(vec![block.block_hash()])
        .await
        .unwrap();
    blocks
        .pop()
        .map(|block| format!("{:x}", block.light_block().hash()))
}

#[test]
fn write_compressed_block() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            // Shared storage can not compress blocks and ignores the setting
            let zstd_store = compressing_store(&store, BlockCompression::Zstd(1));
            let block = Arc::new(BLOCK_THREE_TIMESTAMP.clone());
            zstd_store.upsert_block(block).await.unwrap();
            assert_eq!(
                Some(BLOCK_THREE_TIMESTAMP.hash.clone()),
                read_block(&store, &BLOCK_THREE_TIMESTAMP).await
            );
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let zstd_store = compressing_store(&store, BlockCompression::Zstd(1));
        let block = &*BLOCK_THREE_TIMESTAMP;

        let light: Vec<&dyn graph::blockchain::Block> = vec![block];
        zstd_store.upsert_light_blocks(&light).await.unwrap();
        assert!(raw_block(&store, &nsp, block).await.is_compressed());

        // Read with a store that has not seen the block yet
        assert_eq!(Some(block.hash.clone()), read_block(&store, block).await);
        let (_, number, timestamp, _) = store
            .block_number(&block.block_hash())
            .await
            .unwrap()
            .expect("the block exists");
        assert_eq!((block.number, Some(1657712166)), (number, timestamp));

        // Light blocks do not overwrite existing blocks
        store.upsert_light_blocks(&light).await.unwrap();
        assert!(raw_block(&store, &nsp, block).await.is_compressed());

        // Other blocks do, with and without compression
        for compression in [BlockCompression::None, BlockCompression::Zstd(3)] {
            compressing_store(&store, compression)
                .upsert_block(Arc::new(block.clone()))
                .await
                .unwrap();
            let raw = raw_block(&store, &nsp, block).await;
            if compression == BlockCompression::None {
                assert_eq!(block.data().unwrap(), raw.data);
                assert_eq!(None, raw.data_zstd);
            } else {
                assert!(raw.is_compressed());
            }
        }

        // The chain head is compressed, too
        zstd_store
            .cheap_clone()
            .set_chain_head(Arc::new(BLOCK_FOUR.clone()), "cursor".to_string())
            .await
            .unwrap();
        assert!(raw_block(&store, &nsp, &BLOCK_FOUR).await.is_compressed());
    })
}

#[test]
fn do_not_compress_shallow_blocks() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let block = &*BLOCK_THREE_TIMESTAMP_FIREHOSE;
        compressing_store(&store, BlockCompression::Zstd(1))
            .upsert_block(Arc::new(block.clone()))
            .await
            .unwrap();
        let raw = raw_block(&store, &nsp, block).await;
        assert_eq!(block.data().unwrap(), raw.data);
        assert_eq!(None, raw.data_zstd);
    })
}

#[test]
fn read_compressed_block() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let block = &*BLOCK_THREE_TIMESTAMP;
        insert_compressed_block(&store, &nsp, block, zstd(block)).await;

        // Read the block by number and hash before it makes it into the
        // recent blocks cache
        let (chain, number, timestamp, parent_hash) = store
            .block_number(&block.block_hash())
            .await
            .unwrap()
            .expect("the block exists");
        assert_eq!(store.chain, chain);
        assert_eq!(block.number, number);
        assert_eq!(Some(1657712166), timestamp);
        assert_eq!(Some(BLOCK_TWO.block_hash()), parent_hash);

        let (ancestor, ptr) = store
            .cheap_clone()
            .ancestor_block(block.block_ptr(), 0, None)
            .await
            .unwrap()
            .expect("the ancestor exists");
        assert_eq!(block.block_ptr(), ptr);
        assert_eq!(Some(1657712166), ancestor.timestamp());
        assert!(ancestor.into_full_block().is_some());

        let receipts = store
            .transaction_receipts_in_block(&block.block_hash().as_b256())
            .await
            .unwrap();
        assert!(receipts.is_empty());

        // `ancestor_block` puts blocks into the recent blocks cache; use a
        // block that can only come from the database
        insert_compressed_block(&store, &nsp, &BLOCK_FOUR, zstd(&BLOCK_FOUR)).await;
        assert_eq!(
            Some(BLOCK_FOUR.hash.clone()),
            read_block(&store, &BLOCK_FOUR).await
        );
    })
}

#[test]
fn read_damaged_compressed_block() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let block = &*BLOCK_THREE_TIMESTAMP;
        let mut bytes = zstd(block);
        bytes.pop();
        insert_compressed_block(&store, &nsp, block, bytes.clone()).await;
        insert_compressed_block(&store, &nsp, &BLOCK_FOUR, zstd(&BLOCK_FOUR)).await;

        for (block, damaged) in [
            (block, true),
            (&*BLOCK_FOUR, false),
            (&*BLOCK_TWO, false),
            (&*BLOCK_FIVE, false),
        ] {
            let act = store
                .is_damaged_block(&block.block_hash().as_b256())
                .await
                .unwrap();
            assert_eq!(damaged, act, "block {}", block.number);
        }

        // One damaged block must not keep us from reading other blocks, and
        // reading it deletes it so that it is fetched again
        let hashes = vec![block.block_hash(), BLOCK_FOUR.block_hash()];
        let blocks = store.cheap_clone().blocks(hashes).await.unwrap();
        let blocks: Vec<_> = blocks
            .iter()
            .map(|block| format!("{:x}", block.light_block().hash()))
            .collect();
        assert_eq!(vec![BLOCK_FOUR.hash.clone()], blocks);
        assert_eq!(0, count_blocks(&store, &nsp, 3).await);

        insert_compressed_block(&store, &nsp, block, bytes).await;
        let ancestor = store
            .cheap_clone()
            .ancestor_block(block.block_ptr(), 0, None)
            .await
            .unwrap();
        assert!(ancestor.is_none());
        assert_eq!(0, count_blocks(&store, &nsp, 3).await);

        // A block without any compressed data is damaged, too
        execute(
            &store,
            format!("update {nsp}.blocks set data_zstd = null where number = 4"),
        )
        .await;
        let hash = BLOCK_FOUR.block_hash().as_b256();
        assert!(store.is_damaged_block(&hash).await.unwrap());
    })
}

#[test]
fn damaged_compressed_block_hides_its_number() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let mut bytes = zstd(&BLOCK_THREE_TIMESTAMP);
        bytes.pop();
        insert_compressed_block(&store, &nsp, &BLOCK_THREE_TIMESTAMP, bytes).await;
        insert_compressed_block(&store, &nsp, &BLOCK_THREE, zstd(&BLOCK_THREE)).await;

        // The second lookup would find anything that the first one put into
        // the recent blocks cache
        for _ in 0..2 {
            let ptrs = store
                .cheap_clone()
                .block_ptrs_by_numbers(vec![3])
                .await
                .unwrap();
            assert!(!ptrs.contains_key(&3), "got {ptrs:?}");
        }

        // Reading the damaged block deletes every block with its number, so a
        // block from a fork can't become the only block with that number
        assert_eq!(0, count_blocks(&store, &nsp, 3).await);
    })
}

#[test]
fn ignore_outdated_compressed_data() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let block = &*BLOCK_THREE_TIMESTAMP;
        insert_compressed_block(&store, &nsp, block, b"outdated".to_vec()).await;
        let json = block.data().unwrap().to_string();
        execute(
            &store,
            format!("update {nsp}.blocks set data = '{json}' where number = 3"),
        )
        .await;

        assert_eq!(Some(block.hash.clone()), read_block(&store, block).await);
    })
}

#[test]
fn read_compressed_block_from_new_column() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_without_column(&store, &diesel_store, &nsp).await;
        let blocks = store
            .cheap_clone()
            .blocks(vec![BLOCK_TWO.block_hash()])
            .await;
        let receipts = store
            .transaction_receipts_in_block(&BLOCK_TWO.block_hash().as_b256())
            .await;
        restore_column(&store, &nsp).await;
        assert_eq!(1, blocks.unwrap().len());
        assert!(receipts.unwrap().is_empty());

        let block = &*BLOCK_THREE_TIMESTAMP;
        insert_compressed_block(&store, &nsp, block, zstd(block)).await;
        assert_eq!(Some(block.hash.clone()), read_block(&store, block).await);
    })
}

#[test]
fn add_column_for_compressed_blocks() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_without_column(&store, &diesel_store, &nsp).await;

        let block = &*BLOCK_THREE_TIMESTAMP;
        let uncompressed = store.upsert_block(Arc::new(block.clone())).await;
        let storage_before = column_storage(&store, &nsp).await;
        let compressed = compressing_store(&store, BlockCompression::Zstd(1))
            .upsert_block(Arc::new(block.clone()))
            .await;
        let storage_after = column_storage(&store, &nsp).await;
        restore_column(&store, &nsp).await;

        uncompressed.unwrap();
        compressed.unwrap();
        assert_eq!(None, storage_before);
        assert_eq!(Some("e".to_string()), storage_after);
        assert!(raw_block(&store, &nsp, block).await.is_compressed());
    })
}

#[test]
fn store_blocks_uncompressed_while_column_is_missing() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        use diesel_async::{AsyncConnection as _, SimpleAsyncConnection as _};

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_without_column(&store, &diesel_store, &nsp).await;
        let zstd_store = compressing_store(&store, BlockCompression::Zstd(1));

        // Reading from the table is enough to keep us from adding the column
        let mut conn = store.get_conn_for_test().await.unwrap();
        let res = conn
            .transaction::<_, diesel::result::Error, _>(async |conn| {
                conn.batch_execute(&format!("lock table {nsp}.blocks in access share mode"))
                    .await?;
                Ok(zstd_store
                    .upsert_block(Arc::new(BLOCK_THREE_TIMESTAMP.clone()))
                    .await)
            })
            .await;
        let storage = column_storage(&store, &nsp).await;
        restore_column(&store, &nsp).await;

        res.unwrap().unwrap();
        assert_eq!(None, storage);
        assert_eq!(
            Some(BLOCK_THREE_TIMESTAMP.hash.clone()),
            read_block(&store, &BLOCK_THREE_TIMESTAMP).await
        );
    })
}

#[test]
fn compress_blocks_in_place() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_THREE_NO_TIMESTAMP,
        &*BLOCK_FOUR,
    ];
    run_test_async(chain.clone(), move |store, _, _| {
        let chain = chain.clone();
        async move {
            let Some(nsp) = private_namespace(&store).await else {
                compress_blocks(&store, BlockCompression::Zstd(1))
                    .await
                    .unwrap_err();
                return;
            };
            reset_compress_blocks(&store, &nsp).await;
            let compressible = [&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO, &*BLOCK_FOUR];
            let mut stored = Vec::new();
            for block in compressible {
                stored.push(raw_block(&store, &nsp, block).await.data);
            }
            let read = read_stored_blocks(&store, &chain).await;
            let tables_before = tables(&store, &nsp).await;
            let file = blocks_file(&store, &nsp).await;

            let progress = compress_blocks(&store, BlockCompression::Zstd(1))
                .await
                .unwrap();
            assert_eq!(
                (4, 0, 0),
                (progress.blocks, progress.retry, progress.skipped)
            );
            for (block, data) in compressible.into_iter().zip(stored) {
                let raw = raw_block(&store, &nsp, block).await;
                assert!(raw.is_compressed(), "{} is not compressed", block.number);
                assert_eq!(data, uncompress(raw.data_zstd.as_ref()));
            }
            let raw = raw_block(&store, &nsp, &BLOCK_THREE_NO_TIMESTAMP).await;
            assert_eq!(BLOCK_THREE_NO_TIMESTAMP.data().unwrap(), raw.data);
            assert_eq!(None, raw.data_zstd);
            assert_eq!(read, read_stored_blocks(&store, &chain).await);

            // The blocks stay where they are, and nothing is added to the
            // chain's schema
            assert_eq!(tables_before, tables(&store, &nsp).await);
            assert_eq!(file, blocks_file(&store, &nsp).await);
            let CompressBlocksStatus::Finished(status) =
                store.compress_blocks_status().await.unwrap()
            else {
                panic!("compressing blocks did not finish");
            };
            assert_eq!((5, 4), (status.next_block, status.last_block));

            // Running again finds nothing to do
            let progress = compress_blocks(&store, BlockCompression::Zstd(1))
                .await
                .unwrap();
            assert_eq!(0, progress.blocks);
            reset_compress_blocks(&store, &nsp).await;
        }
    })
}

#[test]
fn keep_blocks_that_nodes_change() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // A node rewrites block 1 after we read it and before we write it
        let node = store.cheap_clone();
        let change = format!(
            "update {nsp}.blocks
                set data = jsonb_set(data, '{{block,extraData}}', '\"0x17\"')
              where number = 1"
        );
        let mut changed = false;
        let mut reporter = TestReporter::with_hook(move |step| {
            let now = !changed
                && matches!(step, CompressBlocksStep::Read { first, last }
                                  if first <= 1 && 1 <= last);
            changed |= now;
            let (node, change) = (node.cheap_clone(), change.clone());
            async move {
                if now {
                    execute(&node, change).await;
                }
                Ok(())
            }
            .boxed()
        });
        let progress = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await
            .unwrap();

        // We left the block alone and compressed what the node wrote later
        let retry = CompressBlocksStep::Retry {
            attempt: 1,
            blocks: 1,
        };
        assert!(reporter.steps.contains(&retry), "{:?}", reporter.steps);
        assert_eq!((3, 0), (progress.blocks, progress.skipped));
        let raw = raw_block(&store, &nsp, &BLOCK_ONE).await;
        assert!(raw.is_compressed());
        let block = uncompress(raw.data_zstd.as_ref());
        assert_eq!("0x17", block["block"]["extraData"]);
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn retry_blocks_that_are_locked() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // Another transaction locks block 2 until we try it again
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(&format!(
                "begin; select 1 from {nsp}.blocks where number = 2 for update"
            ))
            .await
            .unwrap();
        let holder = Arc::new(tokio::sync::Mutex::new(Some(holder)));
        let release = holder.clone();
        let mut reporter = TestReporter::with_hook(move |step| {
            let release = release.clone();
            async move {
                if let CompressBlocksStep::Retry { .. } = step
                    && let Some(mut conn) = release.lock().await.take()
                {
                    conn.batch_execute("commit").await.unwrap();
                }
                Ok(())
            }
            .boxed()
        });
        let res = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await;
        if let Some(mut conn) = holder.lock().await.take() {
            conn.batch_execute("rollback").await.unwrap();
        }

        let progress = res.unwrap();
        let retry = CompressBlocksStep::Retry {
            attempt: 1,
            blocks: 1,
        };
        assert!(reporter.steps.contains(&retry), "{:?}", reporter.steps);
        assert_eq!((3, 0), (progress.blocks, progress.skipped));
        assert!(raw_block(&store, &nsp, &BLOCK_TWO).await.is_compressed());
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn uncompress_blocks() {
    let chain = vec![
        &*GENESIS_BLOCK,
        &*BLOCK_ONE,
        &*BLOCK_TWO,
        &*BLOCK_THREE_NO_TIMESTAMP,
        &*BLOCK_FOUR,
    ];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let restored = [&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
        let mut stored = Vec::new();
        for block in restored {
            stored.push(raw_block(&store, &nsp, block).await.data);
        }
        let read = read_stored_blocks(&store, &restored).await;

        compress_blocks(&store, BlockCompression::Zstd(1))
            .await
            .unwrap();
        // Code that does not know about compression overwrote block 3, and
        // block 4 is damaged
        execute(
            &store,
            format!("update {nsp}.blocks set data_zstd = '\\x0102' where number = 3"),
        )
        .await;
        execute(
            &store,
            format!("update {nsp}.blocks set data_zstd = '\\xdead' where number = 4"),
        )
        .await;

        // The run tells us that it could not uncompress a block
        let mut reporter = TestReporter::default();
        let err = store
            .compress_blocks(&compress_request(BlockCompression::None), &mut reporter)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("left 1 block as it was"), "{err}");
        let CompressBlocksStatus::Finished(status) = store.compress_blocks_status().await.unwrap()
        else {
            panic!("uncompressing blocks did not finish");
        };
        assert_eq!(BlockCompression::None, status.compression);
        assert_eq!((1, 0), (status.failed, status.skipped));
        for (block, data) in restored.into_iter().zip(stored) {
            let raw = raw_block(&store, &nsp, block).await;
            assert_eq!((data, None), (raw.data, raw.data_zstd), "{}", block.number);
        }
        assert_eq!(read, read_stored_blocks(&store, &restored).await);
        let raw = raw_block(&store, &nsp, &BLOCK_THREE_NO_TIMESTAMP).await;
        assert_eq!(BLOCK_THREE_NO_TIMESTAMP.data().unwrap(), raw.data);
        assert_eq!(None, raw.data_zstd);

        // The damaged block stays as it is, and we hear about it
        let raw = raw_block(&store, &nsp, &BLOCK_FOUR).await;
        assert_eq!(Some(vec![0xde, 0xad]), raw.data_zstd);
        assert!(
            reporter
                .messages
                .iter()
                .any(|msg| msg.contains("left block 4 as it was")),
            "{:?}",
            reporter.messages
        );
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn compress_sparse_blocks_in_few_batches() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // 2,000 blocks spread over 20,000,000 numbers, like the early blocks
        // of a chain that nodes only fetched here and there
        add_blocks(&store, &nsp, 100, 2_000, 0).await;
        execute(
            &store,
            format!(
                "update {nsp}.blocks set number = 100 + (number - 100) * 10000
                  where number >= 100"
            ),
        )
        .await;

        let mut reporter = TestReporter::default();
        let progress = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await
            .unwrap();
        let batches = reporter
            .steps
            .iter()
            .filter(|step| matches!(step, CompressBlocksStep::Read { .. }))
            .count();
        let compressed = count_compressed(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;

        assert_eq!(2_003, progress.blocks);
        assert_eq!(2_003, compressed);
        // Batches start small and grow while they are quick, whatever the
        // gaps between the numbers of their blocks
        assert!(batches <= 50, "{batches} batches");
    })
}

#[test]
fn keep_blocks_with_the_same_number_in_one_batch() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // Every number from 100 to 139 has 2 blocks, so the first batch ends
        // at a number that 2 blocks share
        add_blocks(&store, &nsp, 100, 40, 0).await;
        execute(
            &store,
            format!(
                "insert into {nsp}.blocks(hash, number, parent_hash, data)
                 select sha256(hash), number, parent_hash, data
                   from {nsp}.blocks where number >= 100"
            ),
        )
        .await;

        let mut reporter = TestReporter::default();
        let progress = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await
            .unwrap();
        let reads: Vec<(i64, i64)> = reporter
            .steps
            .iter()
            .filter_map(|step| match step {
                CompressBlocksStep::Read { first, last } => Some((*first, *last)),
                _ => None,
            })
            .collect();
        let compressed = count_compressed(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;

        assert_eq!(83, progress.blocks);
        assert_eq!(83, compressed);
        let end = reads[0].1;
        assert!((100..140).contains(&end), "{reads:?}");
        assert!(reads[1].0 > end, "{reads:?}");
    })
}

#[test]
fn split_big_blocks_into_small_batches() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // 10 blocks of 10 MB each are too much to hold in memory at once,
        // even though a batch of 10 blocks is small by count
        add_blocks(&store, &nsp, 100, 10, 10_000_000).await;

        let mut reporter = TestReporter::default();
        let progress = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await
            .unwrap();
        let with_100 = reporter.steps.iter().find_map(|step| match step {
            CompressBlocksStep::Read { first, last } if *first <= 100 && 100 <= *last => {
                Some(*last)
            }
            _ => None,
        });
        let compressed = count_compressed(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;

        assert_eq!(13, progress.blocks);
        assert_eq!(13, compressed);
        let last = with_100.expect("a batch held block 100");
        assert!(last < 106, "the batch with block 100 ended at {last}");
    })
}

#[test]
fn several_jobs_store_blocks_like_one() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 2_000, 1_000).await;
        let stored = format!(
            "select encode(hash, 'hex') || ' ' || md5(data::text) || ' '
                    || coalesce(md5(data_zstd), '-') as name
               from {nsp}.blocks order by hash"
        );
        let original = names(&store, stored.clone()).await;

        let four = compress_with_jobs(&store, &nsp, 4, BlockCompression::Zstd(1)).await;
        let with_four = names(&store, stored.clone()).await;
        let undone = compress_with_jobs(&store, &nsp, 4, BlockCompression::None).await;
        let uncompressed = names(&store, stored.clone()).await;
        let one = compress_with_jobs(&store, &nsp, 1, BlockCompression::Zstd(1)).await;
        let with_one = names(&store, stored).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        assert_eq!(
            (2_003, 2_003, 2_003),
            (four.blocks, undone.blocks, one.blocks)
        );
        assert_ne!(original, with_four);
        assert_eq!(with_one, with_four);
        assert_eq!(original, uncompressed);
    })
}

#[test]
fn batches_are_written_at_the_same_time() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 100, 0).await;

        // Writing a batch waits until another batch is being written, too
        execute(&store, format!("create sequence {nsp}.arrivals")).await;
        execute(
            &store,
            format!(
                "create function {nsp}.meet() returns trigger language plpgsql as $$
                 declare
                   deadline timestamptz := clock_timestamp() + interval '20 seconds';
                 begin
                   if current_setting('compress_test.arrived', true) is distinct from 'yes' then
                     perform set_config('compress_test.arrived', 'yes', true);
                     perform nextval('{nsp}.arrivals');
                   end if;
                   while (select case when is_called then last_value else 0 end
                            from {nsp}.arrivals) < 2 loop
                     if clock_timestamp() > deadline then
                       raise exception 'no other batch was written at the same time';
                     end if;
                     perform pg_sleep(0.01);
                   end loop;
                   return new;
                 end $$"
            ),
        )
        .await;
        execute(
            &store,
            format!(
                "create trigger meet before update on {nsp}.blocks
                   for each row execute function {nsp}.meet()"
            ),
        )
        .await;

        let req = CompressBlocksRequest {
            jobs: 2,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        execute(&store, format!("drop trigger meet on {nsp}.blocks")).await;
        execute(&store, format!("drop function {nsp}.meet()")).await;
        execute(&store, format!("drop sequence {nsp}.arrivals")).await;
        let compressed = count_compressed(&store, &nsp).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        assert_eq!(103, res.unwrap().blocks);
        assert_eq!(103, compressed);
    })
}

#[test]
fn time_only_the_work_of_a_batch() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 100, 1_000).await;

        // The run takes 2s to answer that the first batch was read
        let mut held = false;
        let mut reporter = TestReporter::with_hook(move |step| {
            let now = !held && matches!(step, CompressBlocksStep::Read { .. });
            held |= now;
            async move {
                if now {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                Ok(())
            }
            .boxed()
        });
        let res = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;
        res.unwrap();

        // The first batch has 10 blocks, 0 to 2 and 100 to 106, and waiting
        // for the run must not make the next one smaller
        let reads: Vec<(i64, i64)> = reporter
            .steps
            .iter()
            .filter_map(|step| match step {
                CompressBlocksStep::Read { first, last } => Some((*first, *last)),
                _ => None,
            })
            .collect();
        assert_eq!((0, 106), reads[0], "{reads:?}");
        let (first, last) = reads[1];
        assert!(last - first + 1 >= 10, "{reads:?}");
    })
}

#[test]
fn report_the_wal_of_the_whole_run() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // Enough blocks that their last VACUUM writes far more WAL than the
        // total may be off by
        add_blocks(&store, &nsp, 100, 1_000, 4_000).await;
        let lsn = async || {
            let query =
                "select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::int8::text as name";
            names(&store, query.to_string()).await[0]
                .parse::<u64>()
                .unwrap()
        };

        let before = lsn().await;
        let mut reporter = TestReporter::default();
        let res = store
            .compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter)
            .await;
        let run = lsn().await - before;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        // The total covers the WAL up to the end of the run, after its last
        // VACUUM, and a message says what it is
        let wal = res.unwrap().wal_bytes;
        assert!(wal <= run && wal + 100_000 >= run, "{wal} of {run}");
        let total = format!(
            "the server wrote {} MB of WAL during the run",
            wal / 1_000_000
        );
        assert!(
            reporter.messages.contains(&total),
            "{:?}",
            reporter.messages
        );
    })
}

#[test]
fn report_every_batch_that_failed() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 100, 1_000).await;

        // Of the first 4 batches of 10 blocks, the second and third fail
        execute(
            &store,
            format!(
                "create function {nsp}.fail_some() returns trigger language plpgsql as $$
                 begin
                   if new.number in (110, 120) then
                     raise exception 'writing block % failed', new.number;
                   end if;
                   return new;
                 end $$"
            ),
        )
        .await;
        execute(
            &store,
            format!(
                "create trigger fail_some before update on {nsp}.blocks
                   for each row execute function {nsp}.fail_some()"
            ),
        )
        .await;

        let req = CompressBlocksRequest {
            jobs: 4,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let mut reporter = TestReporter::default();
        let res = store.compress_blocks(&req, &mut reporter).await;
        execute(&store, format!("drop trigger fail_some on {nsp}.blocks")).await;
        execute(&store, format!("drop function {nsp}.fail_some()")).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        // The run fails with 1 of the errors and reports the other
        let err = res.unwrap_err().to_string();
        let said = format!("{err}\n{}", reporter.messages.join("\n"));
        for block in [110, 120] {
            assert!(
                said.contains(&format!("writing block {block} failed")),
                "{said}"
            );
        }
    })
}

#[test]
fn keep_progress_before_a_batch_that_failed() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 400, 1_000).await;

        // Writing block 150 fails once another worker wrote a later batch
        execute(
            &store,
            format!(
                "create function {nsp}.fail_150() returns trigger language plpgsql as $$
                 declare
                   deadline timestamptz := clock_timestamp() + interval '20 seconds';
                 begin
                   if new.number = 150 then
                     while not exists (
                             select 1 from {nsp}.blocks
                              where number > 150 and data ? '__zstd'
                                and xmin::text::int8
                                    <> pg_current_xact_id()::text::int8 % 4294967296)
                           and clock_timestamp() < deadline loop
                       perform pg_sleep(0.01);
                     end loop;
                     raise exception 'writing block 150 failed';
                   end if;
                   return new;
                 end $$"
            ),
        )
        .await;
        execute(
            &store,
            format!(
                "create trigger fail_150 before update on {nsp}.blocks
                   for each row execute function {nsp}.fail_150()"
            ),
        )
        .await;

        let req = CompressBlocksRequest {
            jobs: 4,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        let later = names(
            &store,
            format!(
                "select number::text as name from {nsp}.blocks
                  where number > 150 and data ? '__zstd'"
            ),
        )
        .await
        .len();
        let status = store.compress_blocks_status().await.unwrap();
        execute(&store, format!("drop trigger fail_150 on {nsp}.blocks")).await;
        execute(&store, format!("drop function {nsp}.fail_150()")).await;

        // Running again continues before the batch that failed
        let rerun = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        let compressed = count_compressed(&store, &nsp).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        let err = res.unwrap_err().to_string();
        assert!(err.contains("writing block 150 failed"), "{err}");
        assert!(later > 0, "no later batch was written");
        let CompressBlocksStatus::Unfinished(status) = status else {
            panic!("the run did not stop: {status:?}");
        };
        assert!(status.next_block <= 150, "saved {}", status.next_block);
        rerun.unwrap();
        assert_eq!(403, compressed);
    })
}

#[test]
fn refuse_more_jobs_than_the_pool_has_connections_for() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        let req = CompressBlocksRequest {
            jobs: 1_000,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            store.compress_blocks(&req, &mut TestReporter::default()),
        )
        .await;
        let status = store.compress_blocks_status().await.unwrap();

        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("needs 1002 connections"), "{err}");
        assert!(err.contains("--pool-size"), "{err}");
        assert_eq!(CompressBlocksStatus::NotStarted, status);
    })
}

#[test]
fn resume_compressing_blocks() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 40, 0).await;
        let req = compress_request(BlockCompression::Zstd(1));

        // Stop after the first batch
        let mut reporter = TestReporter::with_hook(|step| {
            async move {
                match step {
                    CompressBlocksStep::Written { .. } => Err(anyhow!("stopped").into()),
                    _ => Ok(()),
                }
            }
            .boxed()
        });
        let err = store
            .compress_blocks(&req, &mut reporter)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("stopped"), "{err}");
        let CompressBlocksStatus::Unfinished(status) =
            store.compress_blocks_status().await.unwrap()
        else {
            panic!("compressing blocks did not stop");
        };
        // The first batch holds 10 blocks: 0 to 2 and 100 to 106
        assert_eq!((107, 139), (status.next_block, status.last_block));
        assert_eq!(10, count_compressed(&store, &nsp).await);
        let first_blocks = xmins(&store, &nsp, 107).await;

        // Continuing starts where the first run stopped and compresses every
        // other block once
        let mut reporter = TestReporter::default();
        let progress = store.compress_blocks(&req, &mut reporter).await.unwrap();
        assert_eq!(33, progress.blocks);
        assert!(
            matches!(
                reporter.steps[0],
                CompressBlocksStep::Read { first: 107, .. }
            ),
            "{:?}",
            reporter.steps
        );
        assert_eq!(43, count_compressed(&store, &nsp).await);
        assert_eq!(first_blocks, xmins(&store, &nsp, 107).await);
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn vacuum_counts_what_a_stopped_run_rewrote() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        // Continuing the stopped run counts what it rewrote, and so does
        // starting another run in its place
        for again in [BlockCompression::Zstd(1), BlockCompression::Zstd(3)] {
            reset_compress_blocks(&store, &nsp).await;
            // The first batch, blocks 0 to 2 and 100 to 106, holds 7 big blocks,
            // and VACUUM is due once 8 small blocks after them are rewritten too
            add_blocks(&store, &nsp, 100, 7, 20_000).await;
            add_blocks(&store, &nsp, 107, 33, 0).await;
            let query = format!(
                "select sum(pg_column_size(data))::text as name
                   from {nsp}.blocks where number between 100 and 114"
            );
            let due = names(&store, query).await[0].parse::<u64>().unwrap();
            let req = CompressBlocksRequest {
                vacuum_every: Some(due),
                ..compress_request(BlockCompression::Zstd(1))
            };
            let vacuums = |reporter: &TestReporter| {
                let ran = reporter
                    .messages
                    .iter()
                    .filter(|m| m.starts_with("ran VACUUM"));
                ran.count()
            };

            let mut reporter = TestReporter::with_hook(|step| {
                async move {
                    match step {
                        CompressBlocksStep::Written { .. } => Err(anyhow!("stopped").into()),
                        _ => Ok(()),
                    }
                }
                .boxed()
            });
            let stopped = store.compress_blocks(&req, &mut reporter).await;
            let before = vacuums(&reporter);
            let req = CompressBlocksRequest {
                compression: again,
                ..req
            };
            let mut reporter = TestReporter::default();
            let res = store.compress_blocks(&req, &mut reporter).await;
            execute(
                &store,
                format!("delete from {nsp}.blocks where number >= 100"),
            )
            .await;
            reset_compress_blocks(&store, &nsp).await;

            let err = stopped.unwrap_err();
            assert!(err.to_string().contains("stopped"), "{err}");
            assert_eq!(0, before);
            // VACUUM runs within the first batch of the second run, and again
            // once that run ends
            res.unwrap();
            assert_eq!(2, vacuums(&reporter), "{again}: {:?}", reporter.messages);
        }
    })
}

#[test]
fn vacuum_gives_way_to_others() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // Our VACUUM has to wait for a lock, and then somebody else asks for
        // a lock that conflicts with it
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(&format!(
                "begin; lock table {nsp}.blocks in share update exclusive mode"
            ))
            .await
            .unwrap();
        let asked: Arc<std::sync::Mutex<Option<Instant>>> = Default::default();
        let task: Arc<std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>> = Default::default();
        let mut reporter = TestReporter::with_hook({
            let (store, nsp, asked, task) = (
                store.cheap_clone(),
                nsp.clone(),
                asked.clone(),
                task.clone(),
            );
            move |step| {
                let mut task = task.lock().unwrap();
                if step == CompressBlocksStep::Vacuum && task.is_none() {
                    let (store, nsp, asked) = (store.cheap_clone(), nsp.clone(), asked.clone());
                    *task = Some(tokio::spawn(async move {
                        let mut conn = store.get_conn_for_test().await.unwrap();
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        *asked.lock().unwrap() = Some(Instant::now());
                        conn.batch_execute(&format!(
                            "begin;
                             set local application_name = 'compress-test-waiter';
                             lock table {nsp}.blocks in access exclusive mode;
                             rollback"
                        ))
                        .await
                        .unwrap();
                    }));
                }
                async { Ok(()) }.boxed()
            }
        });
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            store.compress_blocks(&req, &mut reporter),
        )
        .await;
        let stopped = Instant::now();
        holder.batch_execute("rollback").await.unwrap();
        let waiter = task.lock().unwrap().take();
        waiter.expect("VACUUM started").await.unwrap();

        let err = res
            .expect("VACUUM did not give way within 15s")
            .unwrap_err()
            .to_string();
        assert!(err.contains("compress-test-waiter"), "{err}");
        let asked = asked.lock().unwrap().expect("the waiter asked for a lock");
        let waited = stopped.duration_since(asked);
        assert!(waited < Duration::from_secs(5), "waited for {waited:?}");
        let running = names(
            &store,
            "select pid::text as name from pg_stat_activity
              where state = 'active' and query like '/* graph-node compress-blocks */%'"
                .to_string(),
        )
        .await;
        assert_eq!(Vec::<String>::new(), running);
        reset_compress_blocks(&store, &nsp).await;
    })
}

/// Whether our VACUUM still runs on the server
async fn vacuum_backends(store: &DieselChainStore) -> Vec<String> {
    names(
        store,
        "select pid::text as name from pg_stat_activity
          where query like '/* graph-node compress-blocks */%' and pid <> pg_backend_pid()"
            .to_string(),
    )
    .await
}

/// Wait up to `limit` for our VACUUM to stop on the server, and return the
/// backends still running it. A connection that went back to the pool while
/// it still ran VACUUM can not answer, so give up after a while
async fn wait_for_vacuum_to_stop(store: &DieselChainStore, limit: Duration) -> Vec<String> {
    let wait = async {
        let start = Instant::now();
        loop {
            let running = vacuum_backends(store).await;
            if running.is_empty() || start.elapsed() > limit {
                return running;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(limit + Duration::from_secs(5), wait)
        .await
        .unwrap_or_else(|_| vec!["no answer; a connection in the pool still runs VACUUM".into()])
}

/// Hold a lock that keeps our VACUUM waiting until the transaction ends
async fn block_vacuum(
    store: &DieselChainStore,
    nsp: &str,
) -> impl diesel_async::SimpleAsyncConnection {
    use diesel_async::SimpleAsyncConnection as _;

    let mut holder = store.get_conn_for_test().await.unwrap();
    holder
        .batch_execute(&format!(
            "begin; lock table {nsp}.blocks in share update exclusive mode"
        ))
        .await
        .unwrap();
    holder
}

#[test]
fn stop_vacuum_when_the_client_dies() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let mut holder = block_vacuum(&store, &nsp).await;

        // The run dies while its VACUUM waits for the lock, like a process
        // that was killed
        let (running_tx, running_rx) = tokio::sync::oneshot::channel();
        let running_tx = Arc::new(std::sync::Mutex::new(Some(running_tx)));
        let mut reporter = TestReporter::with_hook(move |step| {
            if step == CompressBlocksStep::VacuumRunning
                && let Some(tx) = running_tx.lock().unwrap().take()
            {
                tx.send(()).unwrap();
            }
            async { Ok(()) }.boxed()
        });
        let run = tokio::spawn({
            let store = store.cheap_clone();
            async move {
                let req = CompressBlocksRequest {
                    vacuum_every: Some(1),
                    ..compress_request(BlockCompression::Zstd(1))
                };
                store.compress_blocks(&req, &mut reporter).await
            }
        });
        tokio::time::timeout(Duration::from_secs(15), running_rx)
            .await
            .expect("VACUUM did not start")
            .unwrap();
        run.abort();
        let _ = run.await;

        let running = wait_for_vacuum_to_stop(&store, Duration::from_secs(10)).await;
        holder.batch_execute("rollback").await.unwrap();
        // The lock that keeps two runs apart went with the dead run
        let locks = names(
            &store,
            "select pid::text as name from pg_locks
              where locktype = 'advisory' and classid = 4 and objsubid = 2"
                .to_string(),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;
        assert_eq!(Vec::<String>::new(), running);
        assert_eq!(Vec::<String>::new(), locks);
    })
}

#[test]
fn stop_vacuum_when_watching_it_fails() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let mut holder = block_vacuum(&store, &nsp).await;

        let mut reporter = TestReporter::with_hook(|step| {
            async move {
                if step == CompressBlocksStep::VacuumRunning {
                    Err(StoreError::Unknown(anyhow!("watching VACUUM failed")))
                } else {
                    Ok(())
                }
            }
            .boxed()
        });
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            store.compress_blocks(&req, &mut reporter),
        )
        .await;

        // We cancel the VACUUM before we return, so it is gone right away
        let running = wait_for_vacuum_to_stop(&store, Duration::ZERO).await;
        holder.batch_execute("rollback").await.unwrap();
        reset_compress_blocks(&store, &nsp).await;
        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("watching VACUUM failed"), "{err}");
        assert_eq!(Vec::<String>::new(), running);
    })
}

#[cfg(unix)]
#[test]
fn stop_vacuum_on_ctrl_c() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let mut holder = block_vacuum(&store, &nsp).await;

        // Press Ctrl-C while our VACUUM waits for the lock. The run listens
        // for it by then, so the signal does not end the test process
        let mut reporter = TestReporter::with_hook(|step| {
            async move {
                if step == CompressBlocksStep::VacuumRunning {
                    let pid = std::process::id().to_string();
                    let status = std::process::Command::new("kill")
                        .args(["-INT", &pid])
                        .status()
                        .unwrap();
                    assert!(status.success());
                }
                Ok(())
            }
            .boxed()
        });
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            store.compress_blocks(&req, &mut reporter),
        )
        .await;

        let running = wait_for_vacuum_to_stop(&store, Duration::ZERO).await;
        holder.batch_execute("rollback").await.unwrap();
        let progress = names(
            &store,
            format!(
                "select next_block::text as name from public.compress_blocks_progress
                  where namespace = '{nsp}'"
            ),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;
        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("interrupted"), "{err}");
        assert_eq!(Vec::<String>::new(), running);
        // All blocks were written before VACUUM ran, and that was saved
        assert_eq!(vec!["3".to_string()], progress);
    })
}

/// Send SIGINT to this process, which a run that listens for Ctrl-C catches
#[cfg(unix)]
fn press_ctrl_c() {
    let pid = std::process::id().to_string();
    let status = std::process::Command::new("kill")
        .args(["-INT", &pid])
        .status()
        .unwrap();
    assert!(status.success());
}

/// Press Ctrl-C once the first batch is written, and keep the run from going
/// on until it notices. Then do `stopping` while it cleans up
#[cfg(unix)]
fn interrupt_after_first_batch(
    stopping: impl Fn() -> BoxFuture<'static, Result<(), StoreError>> + Send + 'static,
) -> TestReporter {
    let mut pressed = false;
    TestReporter::with_hook(move |step| match step {
        CompressBlocksStep::Written { .. } if !pressed => {
            pressed = true;
            press_ctrl_c();
            tokio::time::sleep(Duration::from_secs(60)).map(Ok).boxed()
        }
        CompressBlocksStep::Stopping => stopping(),
        _ => async { Ok(()) }.boxed(),
    })
}

#[cfg(unix)]
#[test]
fn give_up_cleaning_up_after_ctrl_c() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // Cleaning up hangs, as it does when the database stops answering
        let mut reporter = interrupt_after_first_batch(|| std::future::pending().boxed());
        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(60),
            store.compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter),
        )
        .await;
        let waited = start.elapsed();

        // Closing the connection released the lock, so another run works
        let mut rerun = Err(StoreError::Unknown(anyhow!("never ran")));
        for _ in 0..50 {
            rerun = compress_blocks(&store, BlockCompression::Zstd(1)).await;
            if !rerun
                .as_ref()
                .is_err_and(|e| e.to_string().contains("another process"))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        reset_compress_blocks(&store, &nsp).await;

        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("interrupted"), "{err}");
        assert!(err.contains("30s"), "{err}");
        assert!(waited < Duration::from_secs(40), "stopped after {waited:?}");
        rerun.unwrap();
    })
}

#[cfg(unix)]
#[test]
fn ctrl_c_twice_stops_at_once() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // Cleaning up hangs, and the user presses Ctrl-C again
        let mut reporter = interrupt_after_first_batch(|| {
            async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                press_ctrl_c();
                std::future::pending().await
            }
            .boxed()
        });
        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(20),
            store.compress_blocks(&compress_request(BlockCompression::Zstd(1)), &mut reporter),
        )
        .await;
        let waited = start.elapsed();
        reset_compress_blocks(&store, &nsp).await;

        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("Ctrl-C was pressed again"), "{err}");
        assert!(waited < Duration::from_secs(10), "stopped after {waited:?}");
    })
}

#[cfg(unix)]
#[test]
fn ctrl_c_stops_every_worker() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 100, 0).await;

        // Writing a batch hangs
        execute(
            &store,
            format!(
                "create function {nsp}.hang() returns trigger language plpgsql as $$
                 begin
                   perform pg_sleep(20);
                   return new;
                 end $$"
            ),
        )
        .await;
        execute(
            &store,
            format!(
                "create trigger hang before update on {nsp}.blocks
                   for each row execute function {nsp}.hang()"
            ),
        )
        .await;
        let hanging = "select pid::text as name from pg_stat_activity
                        where wait_event = 'PgSleep' and query like 'update%'"
            .to_string();

        // Once the first batch hangs, press Ctrl-C as the second batch is read
        let mut reads = 0;
        let mut reporter = TestReporter::with_hook({
            let (store, hanging) = (store.cheap_clone(), hanging.clone());
            move |step| {
                if !matches!(step, CompressBlocksStep::Read { .. }) {
                    return async { Ok(()) }.boxed();
                }
                reads += 1;
                if reads != 2 {
                    return async { Ok(()) }.boxed();
                }
                let (store, hanging) = (store.cheap_clone(), hanging.clone());
                async move {
                    for _ in 0..100 {
                        if !names(&store, hanging.clone()).await.is_empty() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    press_ctrl_c();
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(())
                }
                .boxed()
            }
        });
        let req = CompressBlocksRequest {
            jobs: 2,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(40),
            store.compress_blocks(&req, &mut reporter),
        )
        .await;
        let waited = start.elapsed();
        let still_hanging = names(&store, hanging).await;
        execute(&store, format!("drop trigger hang on {nsp}.blocks")).await;
        execute(&store, format!("drop function {nsp}.hang()")).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("interrupted"), "{err}");
        assert_eq!(Vec::<String>::new(), still_hanging);
        assert!(waited < Duration::from_secs(15), "stopped after {waited:?}");
    })
}

#[test]
fn compress_blocks_adds_column() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let store = store_without_column(&store, &diesel_store, &nsp).await;

        // Compressing blocks adds the column the way nodes do
        let res = store
            .compress_blocks(
                &compress_request(BlockCompression::Zstd(1)),
                &mut TestReporter::default(),
            )
            .await;
        let storage = column_storage(&store, &nsp).await;
        let compressed = raw_block(&store, &nsp, &BLOCK_ONE).await.is_compressed();
        reset_compress_blocks(&store, &nsp).await;
        restore_column(&store, &nsp).await;

        res.unwrap();
        assert_eq!(Some("e".to_string()), storage);
        assert!(compressed);
    })
}

#[test]
fn only_the_owner_can_add_the_column() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let store = store_without_column(&store, &diesel_store, &nsp).await;

        // A user who may write the blocks table but does not own it can not
        // add the column, and learns why at once. Like graphman, let the run
        // carry on after pauses
        let role = "compress_blocks_not_owner";
        execute(&store, format!("drop role if exists {role}")).await;
        execute(&store, format!("create role {role}")).await;
        execute(&store, format!("grant usage on schema {nsp} to {role}")).await;
        execute(
            &store,
            format!("grant select, update on {nsp}.blocks to {role}"),
        )
        .await;
        let mut reporter = TestReporter {
            allow_pauses: true,
            ..Default::default()
        };
        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            store.compress_blocks_as_for_tests(
                role,
                &compress_request(BlockCompression::Zstd(1)),
                &mut reporter,
            ),
        )
        .await;
        let waited = start.elapsed();
        execute(&store, format!("drop owned by {role}")).await;
        execute(&store, format!("drop role {role}")).await;
        let storage = column_storage(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;
        restore_column(&store, &nsp).await;

        let err = res.expect("the run did not end").unwrap_err().to_string();
        assert!(err.contains("only its owner"), "{err}");
        assert!(waited < Duration::from_secs(5), "failed after {waited:?}");
        assert_eq!(None, storage);
    })
}

#[test]
fn give_up_rather_than_queue_for_the_table() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // One session reads the table, and another waits for an exclusive
        // lock on it; whatever touches the table next has to queue behind
        // that and holds up everybody after it
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(&format!("begin; select count(*) from {nsp}.blocks"))
            .await
            .unwrap();
        let waiter = tokio::spawn({
            let (store, nsp) = (store.cheap_clone(), nsp.clone());
            async move {
                let mut conn = store.get_conn_for_test().await.unwrap();
                conn.batch_execute(&format!(
                    "begin; lock table {nsp}.blocks in access exclusive mode; rollback"
                ))
                .await
            }
        });
        let waiting = format!(
            "select pid::text as name from pg_locks
              where relation = '{nsp}.blocks'::regclass and not granted"
        );
        while names(&store, waiting.clone()).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            store.compress_blocks(
                &compress_request(BlockCompression::Zstd(1)),
                &mut TestReporter::default(),
            ),
        )
        .await;
        let waited = start.elapsed();
        holder.batch_execute("rollback").await.unwrap();
        waiter.await.unwrap().unwrap();

        let err = res
            .expect("the run queued behind the exclusive lock")
            .unwrap_err()
            .to_string();
        assert!(err.contains("lock timeout"), "{err}");
        assert!(waited < Duration::from_secs(5), "gave up after {waited:?}");
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn compress_blocks_needs_migration() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // graphman does not run database migrations, so the table for the
        // progress, or its newest column, can be missing
        let progress = "public.compress_blocks_progress";
        let hidden = [
            (
                format!("alter table {progress} rename to compress_blocks_progress_hidden"),
                format!("alter table {progress}_hidden rename to compress_blocks_progress"),
            ),
            (
                format!("alter table {progress} drop column rows_since_vacuum"),
                format!(
                    "alter table {progress} add column rows_since_vacuum int8 not null default 0"
                ),
            ),
        ];
        for (hide, show) in hidden {
            execute(&store, hide.clone()).await;
            let run = store
                .compress_blocks(
                    &compress_request(BlockCompression::Zstd(1)),
                    &mut TestReporter::default(),
                )
                .await;
            let status = store.compress_blocks_status().await;
            execute(&store, show).await;

            for err in [run.unwrap_err(), status.unwrap_err()] {
                assert!(
                    err.to_string().contains("database migrate"),
                    "{hide}: {err}"
                );
            }
        }
        assert!(!raw_block(&store, &nsp, &BLOCK_ONE).await.is_compressed());
    })
}

#[test]
fn undo_grows_the_table_without_stopping() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 20_000, 4_000).await;
        compress_blocks(&store, BlockCompression::Zstd(1))
            .await
            .unwrap();
        // Leave no free space in the table, so uncompressing the blocks has
        // to grow it by much more than what we rewrite between two VACUUMs
        execute(&store, format!("vacuum full {nsp}.blocks")).await;

        let req = CompressBlocksRequest {
            vacuum_every: Some(64 * 1024),
            ..compress_request(BlockCompression::None)
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        let raw = raw_block(&store, &nsp, &BLOCK_ONE).await;
        reset_compress_blocks(&store, &nsp).await;

        let progress = res.unwrap();
        assert_eq!(20_003, progress.blocks);
        assert!(!raw.is_compressed());
    })
}

#[test]
fn compress_small_blocks_without_stopping() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // Blocks of about 2 KB are kept in the TOAST table, but compressed
        // they fit in the row, so the table's main part grows by them while
        // the space they free in the TOAST table can not hold them
        add_blocks(&store, &nsp, 100, 5_000, 2_000).await;
        execute(&store, format!("vacuum full {nsp}.blocks")).await;

        let req = CompressBlocksRequest {
            vacuum_every: Some(64 * 1024),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        let compressed = count_compressed(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;

        let progress = res.unwrap();
        assert_eq!(5_003, progress.blocks);
        assert_eq!(5_003, compressed);
    })
}

#[test]
fn blocks_that_nodes_add_do_not_stop_the_run() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 1_000, 16_000).await;
        execute(&store, format!("vacuum full {nsp}.blocks")).await;

        // While we work, nodes add many more blocks than we rewrite between
        // two runs of VACUUM
        let node = store.cheap_clone();
        let node_nsp = nsp.clone();
        let mut added = false;
        let mut reporter = TestReporter::with_hook(move |step| {
            let now = !added && matches!(step, CompressBlocksStep::Written { .. });
            added |= now;
            let (node, nsp) = (node.cheap_clone(), node_nsp.clone());
            async move {
                if now {
                    add_blocks(&node, &nsp, 1_000_000, 2_000, 16_000).await;
                }
                Ok(())
            }
            .boxed()
        });
        let req = CompressBlocksRequest {
            vacuum_every: Some(64 * 1024),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store.compress_blocks(&req, &mut reporter).await;
        let added = names(
            &store,
            format!("select hash::text as name from {nsp}.blocks where number >= 1000000"),
        )
        .await
        .len();
        reset_compress_blocks(&store, &nsp).await;

        let progress = res.unwrap();
        assert_eq!(1_003, progress.blocks);
        assert_eq!(2_000, added);
    })
}

#[test]
fn vacuum_first_after_cleanup_was_held_back() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 100, 16_000).await;

        // An old snapshot keeps VACUUM from removing the rows we rewrite, and
        // the run stops for it
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute("begin isolation level repeatable read; select 1")
            .await
            .unwrap();
        let req = CompressBlocksRequest {
            vacuum_every: Some(64 * 1024),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let stopped = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        holder.batch_execute("commit").await.unwrap();
        let stopped_at = count_compressed(&store, &nsp).await;

        // Once it is gone, running again cleans up what the first run left
        // before rewriting more
        let mut reporter = TestReporter::default();
        let rerun = store.compress_blocks(&req, &mut reporter).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        let err = stopped.unwrap_err().to_string();
        assert!(err.contains("clean"), "{err}");
        assert!(0 < stopped_at && stopped_at < 103, "{stopped_at}");
        rerun.unwrap();
        let first = |wanted: fn(&CompressBlocksStep) -> bool| {
            reporter.steps.iter().position(wanted).unwrap()
        };
        let vacuum = first(|step| matches!(step, CompressBlocksStep::Vacuum));
        let read = first(|step| matches!(step, CompressBlocksStep::Read { .. }));
        assert!(vacuum < read, "{:?}", reporter.steps);
    })
}

#[test]
fn pause_before_vacuum_runs_in_vain() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        // Enough blocks for several runs of VACUUM
        add_blocks(&store, &nsp, 100, 1_000, 16_000).await;

        // An old snapshot keeps VACUUM from removing the rows we rewrite, so
        // the run pauses for it rather than run VACUUM in vain
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute("begin isolation level repeatable read; select 1")
            .await
            .unwrap();
        let req = CompressBlocksRequest {
            vacuum_every: Some(64 * 1024),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        holder.batch_execute("commit").await.unwrap();
        reset_compress_blocks(&store, &nsp).await;

        let err = res.unwrap_err().to_string();
        assert!(err.contains("can not clean up"), "{err}");
    })
}

#[test]
fn say_how_to_see_the_sessions_that_hold_back_cleanup() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // The run's user owns the table, but may not see all about the
        // session of another user that holds on to an old snapshot
        let role = "compress_blocks_no_stats";
        let owner = names(
            &store,
            format!(
                "select tableowner::text as name from pg_tables
                  where schemaname = '{nsp}' and tablename = 'blocks'"
            ),
        )
        .await
        .remove(0);
        execute(&store, format!("drop role if exists {role}")).await;
        execute(&store, format!("create role {role} nosuperuser")).await;
        for stmt in [
            format!("grant usage on schema {nsp} to {role}"),
            format!(
                "grant select, insert, update, delete on public.compress_blocks_progress to {role}"
            ),
            format!("alter table {nsp}.blocks owner to {role}"),
        ] {
            execute(&store, stmt).await;
        }
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(
                "begin isolation level repeatable read;
                 set local application_name = 'compress-test-holder';
                 select 1",
            )
            .await
            .unwrap();
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let hidden = store
            .compress_blocks_as_for_tests(role, &req, &mut TestReporter::default())
            .await;

        // With pg_read_all_stats it sees everything
        reset_compress_blocks(&store, &nsp).await;
        execute(&store, format!("grant pg_read_all_stats to {role}")).await;
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::None)
        };
        let shown = store
            .compress_blocks_as_for_tests(role, &req, &mut TestReporter::default())
            .await;
        holder.batch_execute("commit").await.unwrap();
        execute(&store, format!("alter table {nsp}.blocks owner to {owner}")).await;
        execute(&store, format!("drop owned by {role}")).await;
        execute(&store, format!("drop role {role}")).await;
        reset_compress_blocks(&store, &nsp).await;

        let hidden = hidden.unwrap_err().to_string();
        assert!(
            hidden.contains("application compress-test-holder, state ?"),
            "{hidden}"
        );
        assert!(
            hidden.contains(&format!("grant pg_read_all_stats to {role}")),
            "{hidden}"
        );
        let shown = shown.unwrap_err().to_string();
        assert!(shown.contains("state idle in transaction"), "{shown}");
        assert!(!shown.contains("pg_read_all_stats"), "{shown}");
    })
}

#[test]
fn pause_while_cleanup_is_held_back() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // A transaction holds on to a snapshot from before our writes
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(
                "begin isolation level repeatable read;
                 set local application_name = 'compress-test-holder';
                 select 1",
            )
            .await
            .unwrap();
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        holder.batch_execute("commit").await.unwrap();

        let err = res.unwrap_err().to_string();
        assert!(err.contains("can not clean up"), "{err}");
        assert!(err.contains("application compress-test-holder"), "{err}");
        assert!(err.contains("state idle in transaction"), "{err}");

        // Once it is gone, the run finishes
        compress_blocks(&store, BlockCompression::Zstd(1))
            .await
            .unwrap();
        assert!(raw_block(&store, &nsp, &BLOCK_TWO).await.is_compressed());
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn vacuum_elsewhere_does_not_hold_back_cleanup() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // A slow manual VACUUM of another table has a snapshot from before
        // our writes, but VACUUM never holds back what other VACUUMs remove
        for stmt in [
            "drop table if exists public.compress_test_slow",
            "create table public.compress_test_slow as
               select n, repeat('x', 1000) as pad from generate_series(1, 4000) n",
            "delete from public.compress_test_slow where n % 2 = 0",
        ] {
            execute(&store, stmt.to_string()).await;
        }
        let slow = tokio::spawn({
            let store = store.cheap_clone();
            async move {
                let mut conn = store.get_conn_for_test().await.unwrap();
                conn.batch_execute("set vacuum_cost_delay = 100; set vacuum_cost_limit = 1")
                    .await
                    .unwrap();
                conn.batch_execute("vacuum public.compress_test_slow").await
            }
        });
        let vacuuming = "select v.pid::text as name from pg_stat_progress_vacuum v
                          where v.relid = 'public.compress_test_slow'::regclass"
            .to_string();
        let start = Instant::now();
        while names(&store, vacuuming.clone()).await.is_empty() {
            assert!(
                start.elapsed() < Duration::from_secs(10),
                "VACUUM did not start"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        let still_vacuuming = !names(&store, vacuuming.clone()).await.is_empty();
        execute(
            &store,
            "select pg_cancel_backend(pid) from pg_stat_progress_vacuum
              where relid = 'public.compress_test_slow'::regclass"
                .to_string(),
        )
        .await;
        let _ = slow.await.unwrap();
        execute(&store, "drop table public.compress_test_slow".to_string()).await;
        reset_compress_blocks(&store, &nsp).await;

        assert!(still_vacuuming, "the other VACUUM ended too soon to tell");
        res.unwrap();
    })
}

#[test]
fn stop_vacuum_when_a_slot_holds_wal() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        let mut holder = block_vacuum(&store, &nsp).await;

        // While our VACUUM waits for the lock, a slot that nobody reads
        // starts to keep WAL
        let created = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut reporter = TestReporter::with_hook({
            let (store, created) = (store.cheap_clone(), created.clone());
            move |step| {
                let (store, created) = (store.cheap_clone(), created.clone());
                async move {
                    if step == CompressBlocksStep::VacuumRunning
                        && !created.swap(true, std::sync::atomic::Ordering::SeqCst)
                    {
                        execute(
                            &store,
                            "select pg_create_physical_replication_slot('compress_blocks_vacuum_test', true)"
                                .to_string(),
                        )
                        .await;
                        execute(
                            &store,
                            "select pg_logical_emit_message(false, 'compress-test', 'x')".to_string(),
                        )
                        .await;
                    }
                    Ok(())
                }
                .boxed()
            }
        });
        let req = CompressBlocksRequest {
            vacuum_every: Some(1),
            max_wal_backlog: 1,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = tokio::time::timeout(
            Duration::from_secs(15),
            store.compress_blocks(&req, &mut reporter),
        )
        .await;

        let running = wait_for_vacuum_to_stop(&store, Duration::ZERO).await;
        holder.batch_execute("rollback").await.unwrap();
        if std::sync::atomic::AtomicBool::load(&created, std::sync::atomic::Ordering::SeqCst) {
            execute(
                &store,
                "select pg_drop_replication_slot('compress_blocks_vacuum_test')".to_string(),
            )
            .await;
        }
        reset_compress_blocks(&store, &nsp).await;
        let err = res
            .expect("VACUUM did not stop for the WAL the slot holds")
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("replication slot compress_blocks_vacuum_test holds"),
            "{err}"
        );
        assert_eq!(Vec::<String>::new(), running);
    })
}

#[test]
fn pause_while_a_slot_holds_wal() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;

        // A slot that nobody reads keeps all WAL from now on
        execute(
            &store,
            "select pg_create_physical_replication_slot('compress_blocks_test', true)".to_string(),
        )
        .await;
        execute(
            &store,
            format!("update {nsp}.blocks set number = number where number = 0"),
        )
        .await;
        let req = CompressBlocksRequest {
            max_wal_backlog: 1,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store
            .compress_blocks(&req, &mut TestReporter::default())
            .await;
        execute(
            &store,
            "select pg_drop_replication_slot('compress_blocks_test')".to_string(),
        )
        .await;

        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("replication slot compress_blocks_test holds"),
            "{err}"
        );
        assert!(!raw_block(&store, &nsp, &BLOCK_TWO).await.is_compressed());
        reset_compress_blocks(&store, &nsp).await;
    })
}

/// The size of the TOAST table of the blocks table, and of the block data in it
#[derive(Debug)]
struct ToastSize {
    toast: i64,
    live: i64,
}

async fn toast_size(store: &DieselChainStore, namespace: &str) -> ToastSize {
    #[derive(diesel::QueryableByName)]
    struct Size {
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        toast: i64,
        #[diesel(sql_type = diesel::sql_types::BigInt)]
        live: i64,
    }

    let mut conn = store.get_conn_for_test().await.unwrap();
    let size: Size = diesel::sql_query(format!(
        "select pg_relation_size(reltoastrelid)::int8 as toast,
                (select coalesce(sum(pg_column_size(data))
                                   filter (where pg_column_toast_chunk_id(data) is not null), 0)
                        + coalesce(sum(pg_column_size(data_zstd))
                                   filter (where pg_column_toast_chunk_id(data_zstd) is not null), 0)
                   from {namespace}.blocks)::int8 as live
           from pg_class where oid = '{namespace}.blocks'::regclass"
    ))
    .get_result(&mut conn)
    .await
    .unwrap();
    ToastSize {
        toast: size.toast,
        live: size.live,
    }
}

fn shrink_request() -> ShrinkBlocksRequest {
    ShrinkBlocksRequest {
        compression: Some(BlockCompression::Zstd(1)),
        max_wal_rate: 1_000_000_000_000,
        max_wal_backlog: 1_000_000_000_000,
        window: Some(1 << 20),
    }
}

#[test]
fn shrink_blocks_table() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let version = names(
            &store,
            "select current_setting('server_version_num') as name".to_string(),
        )
        .await;
        if version[0].parse::<i32>().unwrap() < 170000 {
            let err = store
                .shrink_blocks(&shrink_request(), &mut TestReporter::default())
                .await
                .unwrap_err();
            assert!(err.to_string().contains("Postgres 17"), "{err}");
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Compressing leaves the space the uncompressed blocks took up
        // inside the table. Blocks of realistic size waste little space at
        // the end of their last page in the TOAST table
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        compress_blocks(&store, BlockCompression::Zstd(1))
            .await
            .unwrap();
        let hashes: Vec<BlockHash> = names(
            &store,
            format!("select encode(hash, 'hex') as name from {nsp}.blocks"),
        )
        .await
        .iter()
        .map(|hash| hash.parse().unwrap())
        .collect();
        let read = read_blocks(&store, hashes.clone()).await;
        let tables_before = tables(&store, &nsp).await;
        let before = toast_size(&store, &nsp).await;
        assert!(before.toast > 2 * before.live, "{before:?}");

        let report = store
            .shrink_blocks(&shrink_request(), &mut TestReporter::default())
            .await
            .unwrap();
        let after = toast_size(&store, &nsp).await;
        assert!(report.done, "{report:?}");
        assert!(10 * after.toast <= 12 * after.live, "{after:?}");
        assert_eq!(
            (before.toast, after.toast, after.live),
            (
                report.toast_before as i64,
                report.toast_after as i64,
                report.live as i64
            )
        );
        assert_eq!(read, read_blocks(&store, hashes).await);
        assert_eq!(tables_before, tables(&store, &nsp).await);

        // A user who may not read TOAST tables learns how to change that
        let role = "compress_blocks_no_toast";
        execute(&store, format!("drop role if exists {role}")).await;
        execute(&store, format!("create role {role}")).await;
        let res = store
            .shrink_blocks_as_for_tests(role, &shrink_request(), &mut TestReporter::default())
            .await;
        execute(&store, format!("drop role {role}")).await;
        let err = res.unwrap_err().to_string();
        assert!(
            err.contains(&format!("grant usage on schema pg_toast to {role}")),
            "{err}"
        );
        reset_compress_blocks(&store, &nsp).await;
    })
}

#[test]
fn shrink_moves_blocks_as_they_are() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let version = names(
            &store,
            "select current_setting('server_version_num') as name".to_string(),
        )
        .await;
        if version[0].parse::<i32>().unwrap() < 170000 {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Deleting the first blocks frees space at the start of the table,
        // and uncompressed blocks sit at its end
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 300"),
        )
        .await;
        execute(&store, format!("vacuum {nsp}.blocks")).await;
        let uncompressed = format!(
            "select number::text as name from {nsp}.blocks
              where not coalesce((data->>'__zstd')::bool, false) order by number"
        );
        let plain = names(&store, uncompressed.clone()).await;
        assert_eq!(203, plain.len());
        let hashes: Vec<BlockHash> = names(
            &store,
            format!("select encode(hash, 'hex') as name from {nsp}.blocks"),
        )
        .await
        .iter()
        .map(|hash| hash.parse().unwrap())
        .collect();
        let read = read_blocks(&store, hashes.clone()).await;

        // By default, blocks move as they are stored
        let req = ShrinkBlocksRequest {
            compression: None,
            ..shrink_request()
        };
        let report = store
            .shrink_blocks(&req, &mut TestReporter::default())
            .await
            .unwrap();
        let after = names(&store, uncompressed).await;
        reset_compress_blocks(&store, &nsp).await;

        assert!(report.blocks > 0, "{report:?}");
        assert_eq!(plain, after);
        assert_eq!(read, read_blocks(&store, hashes).await);
    })
}

#[test]
fn shrink_moves_big_blocks_in_small_batches() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let version = names(
            &store,
            "select current_setting('server_version_num') as name".to_string(),
        )
        .await;
        if version[0].parse::<i32>().unwrap() < 170000 {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Deleting the first 6 of 12 blocks of 12 MB frees space at the start
        // of the table for the last 6, which are too big to move all at once
        add_blocks(&store, &nsp, 100, 12, 12_000_000).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 106"),
        )
        .await;
        execute(&store, format!("vacuum {nsp}.blocks")).await;

        let req = ShrinkBlocksRequest {
            compression: None,
            window: Some(72 << 20),
            ..shrink_request()
        };
        let mut reporter = TestReporter::default();
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        let batches: Vec<usize> = reporter
            .steps
            .iter()
            .filter_map(|step| match step {
                CompressBlocksStep::Moving { blocks } => Some(*blocks),
                _ => None,
            })
            .collect();
        reset_compress_blocks(&store, &nsp).await;

        assert!(report.blocks >= 6, "{report:?}");
        // A batch ends once its blocks take up 32 MiB
        assert!(batches.iter().all(|blocks| *blocks <= 3), "{batches:?}");
    })
}

#[test]
fn shrink_keeps_its_map_in_a_temporary_table() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let version = names(
            &store,
            "select current_setting('server_version_num') as name".to_string(),
        )
        .await;
        if version[0].parse::<i32>().unwrap() < 170000 {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 300"),
        )
        .await;
        execute(&store, format!("vacuum {nsp}.blocks")).await;

        // Look for the map while shrinking runs VACUUM
        let maps = "select n.nspname || ' ' || c.relpersistence::text as name
                      from pg_class c join pg_namespace n on n.oid = c.relnamespace
                     where c.relname = 'compress_blocks_chunks' and c.relkind = 'r'"
            .to_string();
        let seen: Arc<std::sync::Mutex<Vec<Vec<String>>>> = Default::default();
        let mut reporter = TestReporter::with_hook({
            let (store, maps, seen) = (store.cheap_clone(), maps.clone(), seen.clone());
            move |step| {
                let (store, maps, seen) = (store.cheap_clone(), maps.clone(), seen.clone());
                async move {
                    if step == CompressBlocksStep::Vacuum {
                        let found = names(&store, maps).await;
                        seen.lock().unwrap().push(found);
                    }
                    Ok(())
                }
                .boxed()
            }
        });
        let req = ShrinkBlocksRequest {
            compression: None,
            ..shrink_request()
        };
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        let left = names(&store, maps).await;
        reset_compress_blocks(&store, &nsp).await;

        assert!(report.rounds > 0, "{report:?}");
        let seen = seen.lock().unwrap().clone();
        assert!(!seen.is_empty());
        for found in seen {
            assert_eq!(1, found.len(), "{found:?}");
            assert!(found[0].starts_with("pg_temp_"), "{found:?}");
            assert!(found[0].ends_with(" t"), "{found:?}");
        }
        assert_eq!(Vec::<String>::new(), left);
    })
}

/// Make room at the start of the TOAST table by deleting the first of the
/// blocks we add, so that shrinking has blocks at its end to move
async fn make_room(store: &DieselChainStore, nsp: &str) {
    add_blocks(store, nsp, 100, 400, 64_000).await;
    execute(
        store,
        format!("delete from {nsp}.blocks where number >= 100 and number < 300"),
    )
    .await;
    execute(store, format!("vacuum {nsp}.blocks")).await;
}

async fn all_hashes(store: &DieselChainStore, nsp: &str) -> Vec<BlockHash> {
    names(
        store,
        format!("select encode(hash, 'hex') as name from {nsp}.blocks order by number"),
    )
    .await
    .iter()
    .map(|hash| hash.parse().unwrap())
    .collect()
}

async fn shrinks(store: &DieselChainStore) -> bool {
    let version = names(
        store,
        "select current_setting('server_version_num') as name".to_string(),
    )
    .await;
    version[0].parse::<i32>().unwrap() >= 170000
}

#[test]
fn shrink_as_an_owner_who_is_not_a_superuser() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;
        make_room(&store, &nsp).await;
        let hashes = all_hashes(&store, &nsp).await;
        let read = read_blocks(&store, hashes.clone()).await;
        let before = toast_size(&store, &nsp).await;

        // A user who owns the blocks table and may read TOAST tables, but
        // is no superuser, runs every statement, VACUUM included
        let role = "compress_blocks_owner";
        let owner = names(
            &store,
            format!(
                "select tableowner::text as name from pg_tables
                  where schemaname = '{nsp}' and tablename = 'blocks'"
            ),
        )
        .await
        .remove(0);
        execute(&store, format!("drop role if exists {role}")).await;
        execute(&store, format!("create role {role} nosuperuser")).await;
        for stmt in [
            format!("grant usage on schema {nsp} to {role}"),
            format!("grant usage on schema pg_toast to {role}"),
            format!("alter table {nsp}.blocks owner to {role}"),
        ] {
            execute(&store, stmt).await;
        }
        let req = ShrinkBlocksRequest {
            compression: None,
            ..shrink_request()
        };
        let res = store
            .shrink_blocks_as_for_tests(role, &req, &mut TestReporter::default())
            .await;
        let after = toast_size(&store, &nsp).await;
        for stmt in [
            format!("alter table {nsp}.blocks owner to {owner}"),
            format!("revoke usage on schema pg_toast from {role}"),
            format!("revoke usage on schema {nsp} from {role}"),
            format!("drop role {role}"),
        ] {
            execute(&store, stmt).await;
        }
        reset_compress_blocks(&store, &nsp).await;

        let report = res.unwrap();
        assert!(report.rounds > 0 && report.blocks > 0, "{report:?}");
        assert!(after.toast < before.toast, "{before:?} {after:?}");
        assert_eq!(read, read_blocks(&store, hashes).await);
    })
}

#[test]
fn shrink_stops_once_moved_blocks_no_longer_fit() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;
        // pglz leaves these blocks just over 1 TOAST chunk, while lz4, which
        // Postgres 19 uses by default, fits each in 1
        let compression =
            |method| format!("alter table {nsp}.blocks alter column data set compression {method}");
        execute(&store, compression("pglz")).await;

        // Blocks of about 2 KB fill only 3 quarters of each TOAST page, so once
        // VACUUM FULL packs them the table is as small as it gets, yet not
        // within 10% of their size. The window covers all of it
        add_blocks(&store, &nsp, 100, 2_000, 1_408).await;
        execute(&store, format!("vacuum full {nsp}.blocks")).await;
        let before = toast_size(&store, &nsp).await;
        assert!(10 * before.toast > 11 * before.live, "{before:?}");
        let req = ShrinkBlocksRequest {
            compression: None,
            window: None,
            ..shrink_request()
        };
        let mut reporter = TestReporter::default();
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        let after = toast_size(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;
        execute(&store, compression("default")).await;

        // It stops after its first batch of 10 blocks, which each take up
        // less than a page
        let said = reporter.messages.join("\n");
        assert!(
            after.toast <= before.toast + 10 * 8192,
            "{before:?} {after:?} {report:?}\n{said}"
        );
        assert!(
            said.contains("as small as moving blocks can make it"),
            "{said}"
        );
    })
}

#[test]
fn shrink_keeps_going_while_moved_blocks_fit() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Deleting the first half of the blocks leaves plenty of room at the
        // start of the TOAST table once VACUUM runs, and moving the rest
        // there 1 window at a time takes several rounds
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 300"),
        )
        .await;
        let req = ShrinkBlocksRequest {
            compression: None,
            ..shrink_request()
        };
        let mut reporter = TestReporter::default();
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        reset_compress_blocks(&store, &nsp).await;

        let said = reporter.messages.join("\n");
        assert!(report.done && report.rounds >= 3, "{report:?}\n{said}");
    })
}

#[test]
fn shrink_compresses_blocks_that_do_not_fit_in_front() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Blocks that get smaller as they move all move, although most of them
        // do not fit into the space that deleting the first ones freed
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(&store, format!("vacuum full {nsp}.blocks")).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 160"),
        )
        .await;
        let before = toast_size(&store, &nsp).await;
        let req = ShrinkBlocksRequest {
            window: None,
            ..shrink_request()
        };
        let mut reporter = TestReporter::default();
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        let after = toast_size(&store, &nsp).await;
        let plain = names(
            &store,
            format!(
                "select number::text as name from {nsp}.blocks
                  where number >= 100 and not coalesce((data->>'__zstd')::bool, false)"
            ),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        let said = reporter.messages.join("\n");
        assert!(
            plain.is_empty() && after.toast < before.toast,
            "{} uncompressed {before:?} {after:?} {report:?}\n{said}",
            plain.len()
        );
    })
}

#[test]
fn shrink_waits_for_sessions_that_keep_deleted_rows() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        use diesel_async::SimpleAsyncConnection as _;

        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // A session that took its snapshot before most blocks were deleted
        // keeps VACUUM from removing them, and ends while shrinking waits
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(&store, format!("vacuum full {nsp}.blocks")).await;
        let mut holder = store.get_conn_for_test().await.unwrap();
        holder
            .batch_execute(
                "begin isolation level repeatable read;
                 set local application_name = 'compress-test-holder';
                 select 1",
            )
            .await
            .unwrap();
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100 and number < 400"),
        )
        .await;
        let before = toast_size(&store, &nsp).await;
        let holder = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(2)).await;
            holder.batch_execute("commit").await.unwrap();
        });
        let req = ShrinkBlocksRequest {
            compression: None,
            window: None,
            ..shrink_request()
        };
        let mut reporter = TestReporter {
            allow_pauses: true,
            ..Default::default()
        };
        let report = store.shrink_blocks(&req, &mut reporter).await.unwrap();
        holder.await.unwrap();
        let after = toast_size(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;

        let said = reporter.messages.join("\n");
        assert!(
            report.done && 2 * after.toast < before.toast,
            "{before:?} {after:?} {report:?}\n{said}"
        );
        let named = reporter.pauses.iter().any(|pause| {
            matches!(pause, CompressBlocksPause::CleanupHeldBack { holders, .. }
                if holders.iter().any(|holder| holder.contains("compress-test-holder")))
        });
        assert!(named, "{:?}", reporter.pauses);
    })
}

#[test]
fn shrink_counts_the_wal_of_its_first_vacuum() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;

        // Packing the table first puts the blocks we add behind everything
        // else, in the order we add them, so deleting the last ones leaves all
        // the work to the first VACUUM
        execute(&store, format!("vacuum full {nsp}.blocks")).await;
        add_blocks(&store, &nsp, 100, 400, 64_000).await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 200"),
        )
        .await;
        let lsn = async || {
            let query =
                "select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::int8::text as name";
            names(&store, query.to_string()).await[0]
                .parse::<u64>()
                .unwrap()
        };
        let start = lsn().await;
        let req = ShrinkBlocksRequest {
            compression: None,
            ..shrink_request()
        };
        let report = store
            .shrink_blocks(&req, &mut TestReporter::default())
            .await
            .unwrap();
        let run = lsn().await - start;
        reset_compress_blocks(&store, &nsp).await;

        assert!(report.done && report.rounds == 0, "{report:?}");
        let wal = report.wal_bytes;
        assert!(wal > 0 && wal <= run, "{wal} of {run}");
    })
}

#[test]
fn only_the_owner_can_shrink_without_the_column() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;
        let store = store_without_column(&store, &diesel_store, &nsp).await;

        // A user who may write the blocks table and read TOAST tables but
        // does not own the table learns at once that it can not shrink it
        let role = "compress_blocks_not_owner";
        execute(&store, format!("drop role if exists {role}")).await;
        execute(&store, format!("create role {role}")).await;
        for stmt in [
            format!("grant usage on schema {nsp} to {role}"),
            format!("grant usage on schema pg_toast to {role}"),
            format!("grant select, update on {nsp}.blocks to {role}"),
        ] {
            execute(&store, stmt).await;
        }
        let mut reporter = TestReporter {
            allow_pauses: true,
            ..Default::default()
        };
        let start = Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            store.shrink_blocks_as_for_tests(role, &shrink_request(), &mut reporter),
        )
        .await;
        let waited = start.elapsed();
        execute(&store, format!("drop owned by {role}")).await;
        execute(&store, format!("drop role {role}")).await;
        let storage = column_storage(&store, &nsp).await;
        reset_compress_blocks(&store, &nsp).await;
        restore_column(&store, &nsp).await;

        let err = res.expect("shrinking did not end").unwrap_err().to_string();
        assert!(err.contains("only its owner"), "{err}");
        assert!(waited < Duration::from_secs(5), "failed after {waited:?}");
        assert_eq!(None, storage);
    })
}

#[test]
fn shrink_while_a_node_writes_blocks() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        if !shrinks(&store).await {
            return;
        }
        reset_compress_blocks(&store, &nsp).await;
        make_room(&store, &nsp).await;

        // After shrinking read the first blocks it moves, a node changes
        // every block at the end of the table and adds new ones
        let changed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut reporter = TestReporter::with_hook({
            let (store, nsp, changed) = (store.cheap_clone(), nsp.clone(), changed.clone());
            move |step| {
                let (store, nsp, changed) = (store.cheap_clone(), nsp.clone(), changed.clone());
                async move {
                    if matches!(step, CompressBlocksStep::Moving { blocks } if blocks > 0)
                        && !changed.swap(true, std::sync::atomic::Ordering::SeqCst)
                    {
                        execute(
                            &store,
                            format!(
                                "update {nsp}.blocks
                                    set data = jsonb_set(data, '{{block,extraData}}',
                                                         '\"0xc0ffee\"')
                                  where number >= 300"
                            ),
                        )
                        .await;
                        add_blocks(&store, &nsp, 600, 20, 64_000).await;
                    }
                    Ok(())
                }
                .boxed()
            }
        });
        let report = store
            .shrink_blocks(&shrink_request(), &mut reporter)
            .await
            .unwrap();

        // Every block reads as the node last wrote it
        let rows = names(
            &store,
            format!(
                "select number::text || ' ' || encode(hash, 'hex') as name
                   from {nsp}.blocks order by number"
            ),
        )
        .await;
        let mut blocks = Vec::new();
        for row in &rows {
            let (number, hash) = row.split_once(' ').unwrap();
            let block = read_blocks(&store, vec![hash.parse().unwrap()]).await;
            assert_eq!(1, block.len(), "block {number}");
            blocks.push((number.parse::<i64>().unwrap(), block[0].clone()));
        }
        let compressed = names(
            &store,
            format!(
                "select number::text as name from {nsp}.blocks
                  where coalesce((data->>'__zstd')::bool, false)"
            ),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        assert!(report.blocks > 0, "{report:?}");
        assert!(!compressed.is_empty());
        assert_eq!(223, blocks.len());
        for (number, block) in blocks {
            let changed = (300..600).contains(&number);
            assert_eq!(changed, block.contains("c0ffee"), "block {number}");
        }
    })
}

#[test]
fn stop_handing_out_batches_once_a_slot_holds_wal() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, _, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        reset_compress_blocks(&store, &nsp).await;
        add_blocks(&store, &nsp, 100, 400, 1_000).await;

        // A slot that nobody reads appears while the first 2 batches are written
        let node = store.cheap_clone();
        let mut created = false;
        let mut reporter = TestReporter::with_hook(move |step| {
            let now = !created && matches!(step, CompressBlocksStep::Read { .. });
            created |= now;
            let node = node.cheap_clone();
            async move {
                if now {
                    let slot =
                        "select pg_create_physical_replication_slot('compress_blocks_test', true)";
                    execute(&node, slot.to_string()).await;
                }
                Ok(())
            }
            .boxed()
        });
        let req = CompressBlocksRequest {
            jobs: 2,
            max_wal_backlog: 1,
            ..compress_request(BlockCompression::Zstd(1))
        };
        let res = store.compress_blocks(&req, &mut reporter).await;
        let later = names(
            &store,
            format!(
                "select number::text as name from {nsp}.blocks
                  where number >= 200 and data ? '__zstd'"
            ),
        )
        .await
        .len();
        execute(
            &store,
            "select pg_drop_replication_slot('compress_blocks_test')".to_string(),
        )
        .await;
        execute(
            &store,
            format!("delete from {nsp}.blocks where number >= 100"),
        )
        .await;
        reset_compress_blocks(&store, &nsp).await;

        let err = res.unwrap_err().to_string();
        assert!(
            err.contains("replication slot compress_blocks_test holds"),
            "{err}"
        );
        assert_eq!(0, later, "batches were handed out while the slot held WAL");
    })
}

#[test]
fn receipts_of_compressed_block() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_with_column(&store, &diesel_store, &nsp).await;
        let block = &*BLOCK_THREE_TIMESTAMP;
        let receipt = |index: &str, status: serde_json::Value| {
            serde_json::json!({
                "transactionHash": format!("0x{}", index.repeat(64)),
                "transactionIndex": format!("0x{index}"),
                "blockHash": format!("0x{}", block.hash),
                "blockNumber": "0x3",
                "gasUsed": "0x5208",
                "logs": [{ "data": "0x01", "logIndex": "0x0" }],
                "status": status,
            })
        };
        let mut data = block.data().unwrap();
        data["transaction_receipts"] = serde_json::json!([
            receipt("1", serde_json::json!("0x1")),
            receipt("2", serde_json::json!("0x0")),
            receipt("3", serde_json::Value::Null),
            serde_json::json!({
                "transactionHash": format!("0x{}", "Ab".repeat(32)),
                "transactionIndex": "0x10",
            }),
        ]);
        let read_receipts = async || {
            store
                .transaction_receipts_in_block(&block.block_hash().as_b256())
                .await
                .unwrap()
        };

        // Leave outdated compressed data behind that must be ignored
        insert_compressed_block(&store, &nsp, block, b"outdated".to_vec()).await;
        execute(
            &store,
            format!("update {nsp}.blocks set data = '{data}' where number = 3"),
        )
        .await;
        let uncompressed = read_receipts().await;
        let status: Vec<_> = uncompressed.iter().map(|receipt| receipt.status).collect();
        assert_eq!(vec![true, false, true, true], status);

        execute(&store, format!("delete from {nsp}.blocks where number = 3")).await;
        let zstd = zstd::bulk::compress(data.to_string().as_bytes(), 1).unwrap();
        insert_compressed_block(&store, &nsp, block, zstd).await;
        assert_eq!(uncompressed, read_receipts().await);

        // Receipts that can't be parsed are the same as no receipts, and a
        // damaged block is deleted so that it is fetched again
        data["transaction_receipts"] = serde_json::json!([{ "transactionIndex": "0x1" }]);
        let without_hash = zstd::bulk::compress(data.to_string().as_bytes(), 1).unwrap();
        for (bytes, kept) in [(without_hash, 1), (b"damaged".to_vec(), 0)] {
            let hex = graph::prelude::hex::encode(bytes);
            execute(
                &store,
                format!("update {nsp}.blocks set data_zstd = '\\x{hex}' where number = 3"),
            )
            .await;
            assert!(read_receipts().await.is_empty());
            assert_eq!(kept, count_blocks(&store, &nsp, 3).await);
        }
    })
}

#[test]
fn receipts_of_compressed_block_from_new_column() {
    let chain = vec![&*GENESIS_BLOCK, &*BLOCK_ONE, &*BLOCK_TWO];
    run_test_async(chain, |store, diesel_store, _| async move {
        let Some(nsp) = private_namespace(&store).await else {
            return;
        };
        let store = store_without_column(&store, &diesel_store, &nsp).await;
        // This makes the chain store remember that there is no such column
        let receipts = store
            .transaction_receipts_in_block(&BLOCK_TWO.block_hash().as_b256())
            .await;
        restore_column(&store, &nsp).await;
        assert!(receipts.unwrap().is_empty());

        let block = &*BLOCK_THREE_TIMESTAMP;
        let mut data = block.data().unwrap();
        data["transaction_receipts"] = serde_json::json!([{
            "transactionHash": format!("0x{}", "1".repeat(64)),
            "transactionIndex": "0x1",
        }]);
        let bytes = zstd::bulk::compress(data.to_string().as_bytes(), 1).unwrap();
        insert_compressed_block(&store, &nsp, block, bytes).await;
        insert_compressed_block(&store, &nsp, &BLOCK_FOUR, zstd(&BLOCK_FOUR)).await;
        let receipts = async || {
            store
                .transaction_receipts_in_block(&block.block_hash().as_b256())
                .await
                .unwrap()
        };
        assert!(receipts().await.is_empty());

        // Reading any compressed block makes the chain store notice the column
        let hash = BLOCK_FOUR.hash.clone();
        assert_eq!(Some(hash), read_block(&store, &BLOCK_FOUR).await);
        assert_eq!(1, receipts().await.len());
    })
}

#[test]
/// Tests only query correctness. No data is involved.
fn test_transaction_receipts_in_block_function() {
    let chain = vec![];
    run_test_async(chain, move |store, _, _| async move {
        let receipts = store
            .transaction_receipts_in_block(&B256::ZERO)
            .await
            .unwrap();
        assert!(receipts.is_empty())
    })
}
