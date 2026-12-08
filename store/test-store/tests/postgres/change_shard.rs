//! Tests for `graphman chain change-shard`

use std::collections::HashMap;

use graph::blockchain::ChainIdentifier;
use graph::components::store::BlockStore as _;
use graph::prelude::ChainStore as _;
use graph_node::manager::commands::chain::change_block_cache_shard;
use graph_store_postgres::command_support::catalog::block_store::add_chain as add_chain_row;
use graph_store_postgres::{BlockStore, PRIMARY_SHARD, Shard, find_chain};
use test_store::*;

const CHAINS: [&str; 6] = [
    "change_shard_a",
    "change_shard_b",
    "change_shard_c",
    "change_shard_d",
    "change_shard_e",
    "change_shard_f",
];

fn ident() -> ChainIdentifier {
    ChainIdentifier {
        net_version: NETWORK_VERSION.to_string(),
        genesis_block_hash: GENESIS_PTR.hash.clone(),
    }
}

/// All names that the tests might create
fn all_names() -> Vec<String> {
    CHAINS
        .iter()
        .flat_map(|name| [name.to_string(), format!("{name}-old")])
        .collect()
}

fn other_shard() -> Option<Shard> {
    let shard = all_shards()
        .into_iter()
        .find(|shard| shard != &*PRIMARY_SHARD);
    if shard.is_none() {
        println!("skipping test since there is no shard to move to");
    }
    shard
}

async fn add_chain(store: &BlockStore, name: &str, shard: &Shard) {
    let mut conn = PRIMARY_POOL.get().await.unwrap();
    let chain = add_chain_row(&mut conn, name, shard, ident())
        .await
        .unwrap();
    store.add_chain_store(&chain, true).await.unwrap();
}

/// Map each chain name to its shard and namespace in `chains`, and point
/// `store` at them, since `store` doesn't see switches
async fn chains(store: &BlockStore) -> HashMap<String, (String, String)> {
    let mut conn = PRIMARY_POOL.get().await.unwrap();
    let mut chains = HashMap::new();
    for name in all_names() {
        if let Some(chain) = find_chain(&mut conn, &name).await.unwrap() {
            store.add_chain_store(&chain, false).await.unwrap();
            let entry = (chain.shard.to_string(), chain.storage.to_string());
            chains.insert(name, entry);
        }
    }
    chains
}

async fn remove_chains(store: &BlockStore) {
    for name in chains(store).await.keys() {
        // This removes the chain from `chains` even if it has no block
        // cache and dropping that fails
        let _ = store.drop_chain(name).await;
    }
}

#[track_caller]
fn assert_contains(err: &str, part: &str) {
    assert!(err.contains(part), "`{part}` not in: {err}");
}

async fn change_shard(store: &BlockStore, chains: &[&str], shard: &str) -> Result<(), String> {
    change_block_cache_shard(
        PRIMARY_POOL.clone(),
        store.clone(),
        chains.iter().map(|name| name.to_string()).collect(),
        shard.to_string(),
        true,
    )
    .await
    .map_err(|e| e.to_string())
}

#[test]
fn change_shard_checks_all_chains_first() {
    run_test_sequentially(|store| async move {
        let store = store.block_store();
        let a = CHAINS[0];
        remove_chains(&store).await;
        add_chain(&store, a, &PRIMARY_SHARD).await;
        let before = chains(&store).await;

        let err = change_shard(&store, &[a, "change_shard_unknown", a], "primary")
            .await
            .unwrap_err();
        assert_contains(&err, &format!("{a}: already in shard `primary`"));
        assert_contains(&err, "change_shard_unknown: unknown chain");
        assert_contains(&err, &format!("{a}: listed more than once"));

        let err = change_shard(&store, &[a], "unconfigured")
            .await
            .unwrap_err();
        assert_contains(&err, "there is no pool for shard unconfigured");

        assert_eq!(before, chains(&store).await);
        remove_chains(&store).await;
    })
}

// This test only does something if the test configuration uses at least
// two shards
#[test]
fn change_shard_of_several_chains() {
    run_test_sequentially(|store| async move {
        let Some(target) = other_shard() else { return };
        let store = store.block_store();
        let [a, b, c, d, e, f] = CHAINS;
        remove_chains(&store).await;
        for name in CHAINS {
            add_chain(&store, name, &PRIMARY_SHARD).await;
        }
        add_chain(&store, &format!("{a}-old"), &target).await;
        add_chain(&store, &format!("{b}-old"), &target).await;
        // `e-old` is in `chains`, but the target shard has no entry for it
        let mut conn = PRIMARY_POOL.get().await.unwrap();
        let e_old = format!("{e}-old");
        add_chain_row(&mut conn, &e_old, &target, ident())
            .await
            .unwrap();
        // A block cache `f` in the target shard, as a failed run leaves it
        let leftover = BlockStore::allocate_chain(&mut conn, f, &target, &ident())
            .await
            .unwrap();
        store.add_chain_store(&leftover, true).await.unwrap();
        let before = chains(&store).await;

        // `e` and `f` keep all other chains from being changed
        let err = change_shard(&store, &CHAINS, target.as_str())
            .await
            .unwrap_err();
        let missing =
            format!("{e}: shard `{target}` has no entry `{e_old}` in `ethereum_networks`");
        let leftover_entry =
            format!("{f}: shard `{target}` already has an entry `{f}` in `ethereum_networks`");
        assert_contains(&err, &missing);
        assert_contains(&err, &leftover_entry);
        assert_eq!(before, chains(&store).await);

        // `a` and `b` reuse their backups, `c` and `d` get new block caches
        change_shard(&store, &[a, b, c, d], target.as_str())
            .await
            .unwrap();

        let after = chains(&store).await;
        let primary = PRIMARY_SHARD.to_string();
        for name in [a, b] {
            let old = format!("{name}-old");
            assert_eq!(before[&old], after[name]);
            assert_eq!(before[name], after[&old]);
        }
        for name in [c, d] {
            let old = format!("{name}-old");
            assert_eq!(before[name], after[&old]);
            assert_eq!(primary, after[&old].0);
            assert_eq!(target.as_str(), after[name].0);
            assert!(!before.values().any(|(_, ns)| ns == &after[name].1));
        }
        assert_ne!(after[c].1, after[d].1);
        // Each shard knows each block cache under its new name
        for name in [a, b, c, d] {
            for name in [name.to_string(), format!("{name}-old")] {
                let chain_store = store.chain_store(&name).await.unwrap();
                assert_eq!(ident(), chain_store.chain_identifier().await.unwrap());
            }
        }

        remove_chains(&store).await;
        store.add_chain_store(&leftover, false).await.unwrap();
        store.drop_chain(f).await.unwrap();
    })
}
