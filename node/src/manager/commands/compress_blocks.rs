use std::sync::Arc;
use std::time::{Duration, Instant};

use graph::prelude::anyhow::Error;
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
