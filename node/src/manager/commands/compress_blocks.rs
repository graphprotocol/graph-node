use std::sync::Arc;
use std::time::{Duration, Instant};

use graph::prelude::anyhow::{Error, bail};
use graph_store_postgres::{
    BlockCompression, ChainStore, CompressBlocksProgress, CompressBlocksReporter,
    CompressBlocksRequest, CompressBlocksStatus, ShrinkBlocksRequest,
};

const MB: u64 = 1_000_000;
const GB: u64 = 1_000_000_000;

/// How often to print progress
const REPORT_INTERVAL: Duration = Duration::from_secs(10);

struct Reporter {
    start: Instant,
    last_report: Option<Instant>,
}

impl Reporter {
    fn new() -> Self {
        Reporter {
            start: Instant::now(),
            last_report: None,
        }
    }

    /// Return `true` if enough time has passed since we last printed progress
    fn is_due(&mut self) -> bool {
        let due = self
            .last_report
            .is_none_or(|last| last.elapsed() >= REPORT_INTERVAL);
        if due {
            self.last_report = Some(Instant::now());
        }
        due
    }
}

impl CompressBlocksReporter for Reporter {
    fn message(&mut self, msg: &str) {
        println!("{msg}");
    }

    fn progress(&mut self, progress: &CompressBlocksProgress) {
        let done = progress.next_block > progress.last_block;
        if !self.is_due() && !done {
            return;
        }
        let secs = self.start.elapsed().as_secs_f64().max(1.0);
        println!(
            "rewrote blocks up to {} of {}: {} blocks that took up {} MB and now take up {} MB, \
             {} MB of WAL, {:.0} blocks/s",
            progress.next_block - 1,
            progress.last_block,
            progress.blocks,
            progress.old_bytes / MB,
            progress.new_bytes / MB,
            progress.wal_bytes / MB,
            progress.blocks as f64 / secs
        );
        if progress.retry > 0 {
            println!(
                "{} blocks were locked or changed and will be tried again at the end",
                progress.retry
            );
        }
    }
}

/// How `run` stores the blocks of `chain`: as `--compression` says, or like
/// an `unfinished` run that compresses when the configuration does too, so
/// that it continues instead of starting over, or else as the configuration says
pub fn run_compression(
    chain: &str,
    requested: Option<BlockCompression>,
    configured: BlockCompression,
    unfinished: Option<BlockCompression>,
    allow_mismatch: bool,
) -> Result<BlockCompression, Error> {
    let compression = match (requested, unfinished) {
        (Some(compression), _) => compression,
        (None, Some(earlier)) if compresses(earlier) && compresses(configured) => earlier,
        (None, _) if compresses(configured) => configured,
        (None, earlier) => {
            let continuing = earlier
                .filter(|earlier| compresses(*earlier))
                .map(|earlier| {
                    format!(
                        "; an unfinished run stores blocks with {earlier}, which \
                         `--compression {earlier} --allow-mismatch` continues"
                    )
                })
                .unwrap_or_default();
            bail!(
                "the configuration stores new blocks for {chain} uncompressed; set \
                 `block_compression` for it first, or pass `--compression none` to uncompress \
                 the blocks in the cache{continuing}"
            )
        }
    };
    check_matches_config(chain, compression, configured, allow_mismatch)?;
    Ok(compression)
}

/// Refuse to compress the blocks of `chain` when the configuration stores
/// new blocks uncompressed, or the other way round, unless `allow_mismatch`
/// is set. Levels don't matter since compressed blocks keep theirs
pub fn check_matches_config(
    chain: &str,
    compression: BlockCompression,
    configured: BlockCompression,
    allow_mismatch: bool,
) -> Result<(), Error> {
    if compresses(compression) == compresses(configured) {
        return Ok(());
    }
    if !allow_mismatch {
        bail!(
            "the configuration stores new blocks for {chain} {}, so storing the blocks in the \
             cache {} would leave them stored differently from new ones; set \
             `block_compression = \"{compression}\"` for {chain} first, or pass \
             `--allow-mismatch`",
            stored(configured),
            stored(compression)
        );
    }
    println!(
        "new blocks for {chain} are still stored {} as the configuration says",
        stored(configured)
    );
    Ok(())
}

fn compresses(compression: BlockCompression) -> bool {
    compression != BlockCompression::None
}

fn stored(compression: BlockCompression) -> String {
    match compression {
        BlockCompression::None => "uncompressed".to_string(),
        BlockCompression::Zstd(_) => format!("with {compression}"),
    }
}

/// The compression of the run that did not finish, if there is one
pub async fn unfinished_compression(
    chain_store: &ChainStore,
) -> Result<Option<BlockCompression>, Error> {
    Ok(match chain_store.compress_blocks_status().await? {
        CompressBlocksStatus::Unfinished(progress) => Some(progress.compression),
        CompressBlocksStatus::NotStarted | CompressBlocksStatus::Finished(_) => None,
    })
}

pub async fn run(
    chain_store: Arc<ChainStore>,
    compression: BlockCompression,
    max_rate: u64,
    vacuum_every: Option<u64>,
    max_wal_backlog: u64,
    jobs: u64,
) -> Result<(), Error> {
    let req = CompressBlocksRequest {
        compression,
        max_wal_rate: max_rate * MB,
        vacuum_every: vacuum_every.map(|gb| gb * GB),
        max_wal_backlog: max_wal_backlog * GB,
        jobs: jobs as usize,
    };
    let progress = chain_store
        .compress_blocks(&req, &mut Reporter::new())
        .await?;
    println!(
        "stored the blocks for {} with {}",
        chain_store.chain, progress.compression
    );
    Ok(())
}

pub async fn shrink(
    chain_store: Arc<ChainStore>,
    compression: Option<BlockCompression>,
    max_rate: u64,
    max_wal_backlog: u64,
) -> Result<(), Error> {
    let req = ShrinkBlocksRequest {
        compression,
        max_wal_rate: max_rate * MB,
        max_wal_backlog: max_wal_backlog * GB,
        window: None,
    };
    let report = chain_store
        .shrink_blocks(&req, &mut Reporter::new())
        .await?;
    println!(
        "the TOAST table of the blocks for {} went from {} MB to {} MB in {} rounds that moved \
         {} blocks and wrote {} MB of WAL; it holds {} MB of blocks",
        chain_store.chain,
        report.toast_before / MB,
        report.toast_after / MB,
        report.rounds,
        report.blocks,
        report.wal_bytes / MB,
        report.live / MB
    );
    if !report.done {
        println!(
            "it stopped shrinking before it got close to the size of the blocks in it; \
             the messages above say what got in the way"
        );
    }
    Ok(())
}

pub async fn status(chain_store: Arc<ChainStore>) -> Result<(), Error> {
    match chain_store.compress_blocks_status().await? {
        CompressBlocksStatus::NotStarted => println!("not started"),
        CompressBlocksStatus::Unfinished(progress) => {
            println!(
                "unfinished; storing blocks with {}, all blocks before {} of {} are done",
                progress.compression, progress.next_block, progress.last_block
            );
            if progress.retry > 0 {
                println!(
                    "{} blocks were locked or changed and still need to be tried again",
                    progress.retry
                );
            }
            left_as_they_were(&progress);
        }
        CompressBlocksStatus::Finished(progress) => {
            println!(
                "finished; all blocks up to {} are stored with {}",
                progress.last_block, progress.compression
            );
            left_as_they_were(&progress);
        }
    }
    Ok(())
}

fn left_as_they_were(progress: &CompressBlocksProgress) {
    if progress.failed > 0 {
        println!(
            "{} blocks were left as they were since they could not be converted",
            progress.failed
        );
    }
    if progress.skipped > 0 {
        println!(
            "{} blocks were left as they were since they were locked or changed each time",
            progress.skipped
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_stores_blocks_as_the_configuration_does() {
        let none = BlockCompression::None;
        let zstd1: BlockCompression = "zstd:1".parse().unwrap();
        let zstd3: BlockCompression = "zstd:3".parse().unwrap();
        let run = |requested, configured, allow_mismatch| {
            run_compression("mainnet", requested, configured, None, allow_mismatch)
        };
        let refusal = |requested, configured| {
            run(requested, configured, false)
                .expect_err("run should refuse")
                .to_string()
        };

        // Without --compression, blocks are stored like new blocks
        assert_eq!(zstd3, run(None, zstd3, false).unwrap());
        // which does not uncompress blocks just because the setting is missing
        assert!(refusal(None, none).contains("--compression none"));

        // An explicit --compression that agrees with the configuration,
        // including 'none' to undo compressing
        assert_eq!(zstd3, run(Some(zstd3), zstd3, false).unwrap());
        assert_eq!(none, run(Some(none), none, false).unwrap());

        // A different level is fine since blocks keep the level they have
        assert_eq!(zstd1, run(Some(zstd1), zstd3, false).unwrap());

        // Compressing when new blocks are not, or the other way round,
        // needs --allow-mismatch
        assert!(refusal(Some(zstd1), none).contains("--allow-mismatch"));
        assert!(refusal(Some(none), zstd1).contains("--allow-mismatch"));
        assert_eq!(zstd1, run(Some(zstd1), zstd3, true).unwrap());
        assert_eq!(none, run(Some(none), zstd1, true).unwrap());
    }

    #[test]
    fn run_continues_an_unfinished_run_that_agrees_with_the_configuration() {
        let none = BlockCompression::None;
        let zstd1: BlockCompression = "zstd:1".parse().unwrap();
        let zstd3: BlockCompression = "zstd:3".parse().unwrap();
        let run = |configured, unfinished| {
            run_compression("mainnet", None, configured, Some(unfinished), false)
        };

        // It keeps its own level, since a new one would start over from the
        // first block
        assert_eq!(zstd1, run(zstd3, zstd1).unwrap());
        // but uncompressing still has to be asked for
        let err = run(none, none).unwrap_err().to_string();
        assert!(err.contains("`--compression none`"), "got: {err}");
        // One that went the other way starts over as the configuration says
        assert_eq!(zstd3, run(zstd3, none).unwrap());
        let err = run(none, zstd1).unwrap_err().to_string();
        assert!(
            err.contains("`--compression zstd:1 --allow-mismatch` continues"),
            "got: {err}"
        );
        // An explicit --compression still decides
        let explicit = run_compression("mainnet", Some(zstd3), zstd3, Some(zstd1), false);
        assert_eq!(zstd3, explicit.unwrap());
    }

    #[test]
    fn shrink_keeps_moved_blocks_like_new_ones() {
        let none = BlockCompression::None;
        let zstd1: BlockCompression = "zstd:1".parse().unwrap();

        assert!(check_matches_config("mainnet", zstd1, zstd1, false).is_ok());
        let zstd3: BlockCompression = "zstd:3".parse().unwrap();
        assert!(check_matches_config("mainnet", zstd1, zstd3, false).is_ok());
        let err = check_matches_config("mainnet", zstd1, none, false).unwrap_err();
        assert!(err.to_string().contains("--allow-mismatch"), "got: {err}");
        assert!(check_matches_config("mainnet", zstd1, none, true).is_ok());
    }
}
