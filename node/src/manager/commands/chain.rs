use std::collections::HashSet;
use std::sync::Arc;

use diesel_async::AsyncConnection;
use graph::blockchain::BlockHash;
use graph::blockchain::BlockPtr;
use graph::blockchain::ChainIdentifier;
use graph::cheap_clone::CheapClone;
use graph::components::network_provider::ChainName;
use graph::components::store::ChainIdStore;
use graph::components::store::StoreError;
use graph::prelude::BlockNumber;
use graph::prelude::ChainStore as _;
use graph::prelude::LightEthereumBlock;
use graph::prelude::{anyhow, anyhow::bail};
use graph::slog::Logger;
use graph::{
    components::store::BlockStore as _, components::store::ChainHeadStore as _,
    prelude::anyhow::Error,
};
use graph_chain_ethereum::EthereumAdapter;
use graph_chain_ethereum::EthereumAdapterTrait as _;
use graph_chain_ethereum::chain::BlockFinality;
use graph_store_postgres::AsyncPgConnection;
use graph_store_postgres::BlockStore;
use graph_store_postgres::ChainStore;
use graph_store_postgres::PoolCoordinator;
use graph_store_postgres::Shard;
use graph_store_postgres::find_chain;
use graph_store_postgres::switch_chain_storage;
use graph_store_postgres::{ConnectionPool, command_support::catalog::block_store};

use crate::manager::prompt::prompt_for_confirmation;
use crate::network_setup::Networks;

pub async fn list(primary: ConnectionPool, store: BlockStore) -> Result<(), Error> {
    let mut chains = {
        let mut conn = primary.get().await?;
        block_store::load_chains(&mut conn).await?
    };
    chains.sort_by_key(|chain| chain.name.clone());

    if !chains.is_empty() {
        println!(
            "{:^20} | {:^10} | {:^10} | {:^7} | {:^10}",
            "name", "shard", "namespace", "version", "head block"
        );
        println!(
            "{:-^20}-+-{:-^10}-+-{:-^10}-+-{:-^7}-+-{:-^10}",
            "", "", "", "", ""
        );
    }
    for chain in chains {
        let head_block = match store.chain_store(&chain.name).await {
            None => "no chain".to_string(),
            Some(chain_store) => chain_store
                .chain_head_ptr()
                .await?
                .map(|ptr| ptr.number.to_string())
                .unwrap_or("none".to_string()),
        };
        println!(
            "{:<20} | {:<10} | {:<10} | {:>7} | {:>10}",
            chain.name, chain.shard, chain.storage, chain.net_version, head_block
        );
    }
    Ok(())
}

pub async fn clear_call_cache(
    chain_store: Arc<ChainStore>,
    from: i32,
    to: i32,
) -> Result<(), Error> {
    println!(
        "Removing entries for blocks from {from} to {to} from the call cache for `{}`",
        chain_store.chain
    );
    chain_store.clear_call_cache(from, to).await?;
    Ok(())
}

pub async fn clear_stale_call_cache(
    chain_store: Arc<ChainStore>,
    ttl_days: usize,
    max_contracts: Option<usize>,
) -> Result<(), Error> {
    println!(
        "Removing stale entries from the call cache for `{}`",
        chain_store.chain
    );
    let result = chain_store
        .clear_stale_call_cache(ttl_days, max_contracts)
        .await?;
    if result.effective_ttl_days != ttl_days {
        println!(
            "Effective TTL: {} days (adjusted from {} to stay within {} contracts)",
            result.effective_ttl_days,
            ttl_days,
            max_contracts.unwrap()
        );
    }
    println!(
        "Deleted {} cache entries for {} contracts",
        result.cache_entries_deleted, result.contracts_deleted
    );
    Ok(())
}

pub async fn info(
    primary: ConnectionPool,
    store: BlockStore,
    name: String,
    offset: BlockNumber,
    hashes: bool,
) -> Result<(), Error> {
    fn row(label: &str, value: impl std::fmt::Display) {
        println!("{:<16} | {}", label, value);
    }

    fn print_ptr(label: &str, ptr: Option<BlockPtr>, hashes: bool) {
        match ptr {
            None => {
                row(label, "ø");
            }
            Some(ptr) => {
                row(label, ptr.number);
                if hashes {
                    row("", ptr.hash);
                }
            }
        }
    }

    let mut conn = primary.get().await?;

    let chain = block_store::find_chain(&mut conn, &name)
        .await?
        .ok_or_else(|| anyhow!("unknown chain: {}", name))?;

    let chain_store = store
        .chain_store(&chain.name)
        .await
        .ok_or_else(|| anyhow!("unknown chain: {}", name))?;
    let head_block = chain_store.cheap_clone().chain_head_ptr().await?;
    let ancestor = match &head_block {
        None => None,
        Some(head_block) => {
            chain_store
                .ancestor_block_ptr(head_block.clone(), offset, None)
                .await?
        }
    };

    row("name", chain.name);
    row("shard", chain.shard);
    row("namespace", chain.storage);
    row("net_version", chain.net_version);
    if hashes {
        row("genesis", chain.genesis_block);
    }
    print_ptr("head block", head_block, hashes);
    row("reorg threshold", offset);
    print_ptr("reorg ancestor", ancestor, hashes);

    Ok(())
}

pub async fn remove(primary: ConnectionPool, store: BlockStore, name: String) -> Result<(), Error> {
    let sites = {
        let mut conn = graph_store_postgres::command_support::catalog::Connection::new(
            primary.get_permitted().await?,
        );
        conn.find_sites_for_network(&name).await?
    };

    if !sites.is_empty() {
        println!(
            "there are {} deployments using chain {}:",
            sites.len(),
            name
        );
        for site in sites {
            println!("{:<8} | {} ", site.namespace, site.deployment);
        }
        bail!("remove all deployments using chain {} first", name);
    }

    store.drop_chain(&name).await?;

    Ok(())
}

pub async fn update_chain_genesis(
    networks: &Networks,
    coord: Arc<PoolCoordinator>,
    store: Box<dyn ChainIdStore>,
    logger: &Logger,
    chain_id: ChainName,
    genesis_hash: BlockHash,
    force: bool,
) -> Result<(), Error> {
    let ident = networks.chain_identifier(logger, &chain_id).await?;
    if !genesis_hash.eq(&ident.genesis_block_hash) {
        println!(
            "Expected adapter for chain {} to return genesis hash {} but got {}",
            chain_id, genesis_hash, ident.genesis_block_hash
        );
        if !force {
            println!("Not performing update");
            return Ok(());
        } else {
            println!("--force used, updating anyway");
        }
    }

    println!("Updating shard...");
    // Update the local shard's genesis, whether or not it is the primary.
    // The chains table is replicated from the primary and keeps another genesis hash.
    // To keep those in sync we need to update the primary and then refresh the shard tables.
    store
        .set_chain_identifier(
            &chain_id,
            &ChainIdentifier {
                net_version: ident.net_version.clone(),
                genesis_block_hash: genesis_hash,
            },
        )
        .await?;

    // Refresh the new values
    println!("Refresh mappings");
    crate::manager::commands::database::remap(&coord, None, None, false).await?;

    Ok(())
}

/// How `change_block_cache_shard` switches one chain
struct ShardChange {
    name: String,
    /// The shard that holds the current block cache
    shard: Shard,
    /// The current block cache, which is kept as `<name>-old`
    current: Arc<ChainStore>,
    ident: ChainIdentifier,
    /// An existing `<name>-old` in the target shard that becomes the block
    /// cache of `<name>`. Without one, a new block cache is created
    reuse: Option<Arc<ChainStore>>,
}

/// Check that the chain `name` can be switched to `target`, whose
/// `ethereum_networks` table has the entries `target_names`
async fn plan_shard_change(
    conn: &mut AsyncPgConnection,
    store: &BlockStore,
    target_names: &[String],
    name: &str,
    target: &Shard,
) -> Result<ShardChange, Error> {
    let chain = find_chain(conn, name)
        .await?
        .ok_or_else(|| anyhow!("unknown chain"))?;
    if &chain.shard == target {
        bail!("already in shard `{target}`");
    }
    let current = store
        .chain_store(name)
        .await
        .ok_or_else(|| anyhow!("shard `{}` is not configured", chain.shard))?;
    let ident = current.chain_identifier().await?;

    // A failed earlier run can leave an entry behind
    if target_names.iter().any(|n| n == name) {
        bail!("shard `{target}` already has an entry `{name}` in `ethereum_networks`");
    }

    let backup = format!("{name}-old");

    let reuse = match find_chain(conn, &backup).await? {
        None => None,
        Some(old) if &old.shard != target => bail!(
            "`{backup}` already exists in shard `{}`. Remove it with `graphman chain remove {backup}`",
            old.shard
        ),
        Some(_) => {
            if !target_names.contains(&backup) {
                bail!("shard `{target}` has no entry `{backup}` in `ethereum_networks`");
            }
            let old = store
                .chain_store(&backup)
                .await
                .ok_or_else(|| anyhow!("no block cache for `{backup}`"))?;
            let old_ident = old.chain_identifier().await?;
            if old_ident != ident {
                bail!(
                    "`{backup}` has a different chain identifier ({old_ident}) than `{name}` ({ident}). Remove it with `graphman chain remove {backup}`"
                );
            }
            Some(old)
        }
    };

    Ok(ShardChange {
        name: name.to_string(),
        shard: chain.shard,
        current,
        ident,
        reuse,
    })
}

/// Move the block cache of `chain_names` to `shard`. All chains are checked
/// before any of them is changed, and they are switched in the primary in
/// one transaction
pub async fn change_block_cache_shard(
    primary_store: ConnectionPool,
    store: BlockStore,
    chain_names: Vec<String>,
    shard: String,
    force: bool,
) -> Result<(), Error> {
    let target = Shard::new(shard)?;
    let target_names = store.network_names(&target).await?;
    let mut conn = primary_store.get().await?;

    let mut problems = Vec::new();
    let mut changes = Vec::new();
    let mut seen = HashSet::new();
    for name in &chain_names {
        if !seen.insert(name) {
            problems.push(format!("{name}: listed more than once"));
            continue;
        }
        match plan_shard_change(&mut conn, &store, &target_names, name, &target).await {
            Ok(change) => changes.push(change),
            Err(e) => problems.push(format!("{name}: {e:#}")),
        }
    }
    if !problems.is_empty() {
        bail!("no chain was changed:\n  {}", problems.join("\n  "));
    }

    println!(
        "Changing block cache shard to {target}; the current block cache of each chain is kept as `<chain>-old`"
    );
    for change in &changes {
        let next = match &change.reuse {
            Some(old) => match old.cheap_clone().chain_head_ptr().await? {
                Some(head) => format!("reusing `{}` (head block {})", old.chain, head.number),
                None => format!("reusing `{}` (no head block)", old.chain),
            },
            None => "new block cache".to_string(),
        };
        println!("  {}: from {}, {next}", change.name, change.shard);
    }
    if !force && !prompt_for_confirmation("Proceed?")? {
        bail!("aborted, no chain was changed");
    }

    // New block caches are created first and stay unused if the switch fails
    let mut created = Vec::new();
    let switched: Result<(), Error> = async {
        for change in changes.iter().filter(|change| change.reuse.is_none()) {
            let chain =
                BlockStore::allocate_chain(&mut conn, &change.name, &target, &change.ident).await?;
            store.add_chain_store(&chain, true).await?;
            created.push(chain);
        }
        conn.transaction::<(), StoreError, _>(async |conn| {
            for change in changes.iter().filter(|change| change.reuse.is_some()) {
                let backup = format!("{}-old", change.name);
                switch_chain_storage(conn, &change.name, &backup, None).await?;
            }
            for chain in &created {
                let backup = format!("{}-old", chain.name);
                switch_chain_storage(conn, &chain.name, &backup, Some(chain)).await?;
            }
            Ok(())
        })
        .await?;
        Ok(())
    }
    .await;
    if let Err(e) = switched {
        if created.is_empty() {
            return Err(e);
        }
        let created: Vec<_> = created
            .iter()
            .map(|chain| format!("{} for `{}`", chain.storage, chain.name))
            .collect();
        bail!(
            "{e:#}\nNo chain was switched. These new block caches in shard `{target}` are unused:\n  {}\n\
             Drop each with `drop schema <namespace> cascade; delete from ethereum_networks where namespace = '<namespace>'` in that shard",
            created.join("\n  ")
        );
    }

    // Each shard names its block caches in `ethereum_networks`; follow the
    // switch there
    let mut failed = Vec::new();
    for change in &changes {
        let backup = format!("{}-old", change.name);
        let mut renames = vec![(&change.current, &change.shard, &backup)];
        renames.extend(
            change
                .reuse
                .as_ref()
                .map(|old| (old, &target, &change.name)),
        );
        for (chain_store, shard, to) in renames {
            if let Err(e) = chain_store.update_name(to).await {
                failed.push(format!(
                    "shard `{shard}`: `{}` to `{to}`: {e:#}",
                    chain_store.chain
                ));
            }
        }
    }
    if !failed.is_empty() {
        bail!(
            "all chains were switched in the primary, but renaming these entries in `ethereum_networks` failed:\n  {}\n\
             Finish each with `update ethereum_networks set name = '<to>' where name = '<from>'` in its shard",
            failed.join("\n  ")
        );
    }

    println!(
        "Changed block cache shard of {} chain(s) to {target}",
        changes.len()
    );
    Ok(())
}

pub async fn ingest(
    logger: &Logger,
    chain_store: Arc<ChainStore>,
    ethereum_adapter: Arc<EthereumAdapter>,
    number: BlockNumber,
) -> Result<(), Error> {
    let Some(block) = ethereum_adapter
        .block_by_number(logger, number)
        .await
        .map_err(|e| anyhow!("error getting block number {number}: {}", e))?
    else {
        bail!("block number {number} not found");
    };
    let hash = block.header.hash;
    let number = block.header.number;
    // For inserting the block, it doesn't matter whether the block is final or not.
    let block = Arc::new(BlockFinality::Final(Arc::new(LightEthereumBlock::new(
        block,
    ))));
    chain_store.upsert_block(block).await?;

    let hash = hash.into();
    let rows = chain_store.confirm_block_hash(number as i32, &hash).await?;

    println!("Inserted block {}", hash);
    if rows > 0 {
        println!("    (also deleted {rows} duplicate row(s) with that number)");
    }
    Ok(())
}
