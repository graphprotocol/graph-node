//! Compress blocks that are already in the block cache by rewriting each block
//! where it is stored, in batches that several connections write at once, while
//! the chain is in use. A block that a node changes meanwhile keeps its changes

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::anyhow;
use async_trait::async_trait;
use diesel::sql_query;
use diesel::sql_types::{Array, BigInt, Bool, Bytea, Integer, Jsonb, Nullable, Text};
use diesel_async::{AsyncConnection as _, RunQueryDsl as _, SimpleAsyncConnection as _};
use graph::futures03::future::{join, join_all};
use graph::prelude::{Error, Logger, StoreError, serde_json as json, warn};
use tokio::sync::{mpsc, oneshot};

use crate::block_compression::{BlockCompression, decompress, is_placeholder};
use crate::chain_store::{Storage, ZSTD_COLUMN as ZSTD};
use crate::pool::PermittedConnection;
use crate::vid_batcher::AdaptiveBatchSize;
use crate::{AsyncPgConnection, ConnectionPool, advisory_lock, catalog, copy};

/// We hold a whole batch in memory, so a batch has at most this many blocks,
/// and ends once its blocks take up this many bytes as they are stored
const MAX_BATCH_SIZE: i64 = 10_000;
const MAX_BATCH_BYTES: i64 = 32 << 20;
const INITIAL_BATCH_SIZE: i64 = 10;
/// Blocks we try again are few, and we look them up by hash
const RETRY_BATCH_SIZE: usize = 100;
/// How long we want one batch to take
const BATCH_DURATION: Duration = Duration::from_secs(1);

/// Queries that need a conflicting lock queue behind us while we wait for a
/// lock, so give up quickly. This must be longer than the default
/// `deadlock_timeout` of 1s, or Postgres won't cancel autovacuum for us
const LOCK_TIMEOUT: Duration = Duration::from_secs(2);

/// How often to try again to rewrite blocks that were locked or changed when
/// we first tried, and how long to wait before each new attempt
const RETRY_ATTEMPTS: usize = 3;
const RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// Bytes of blocks to rewrite between runs of VACUUM, unless the TOAST index it
/// reads is bigger. With small blocks each VACUUM visits most of the TOAST table
/// however much was rewritten, so running it less often saves much time
const DEFAULT_VACUUM_EVERY: u64 = 50_000_000_000;

/// How many bytes of blocks to rewrite between two runs of VACUUM when the
/// TOAST table's index takes `index` bytes and no interval was asked for
fn default_vacuum_every(index: u64) -> u64 {
    index.max(DEFAULT_VACUUM_EVERY)
}

/// How often our VACUUM checks whether others wait for a lock on the table,
/// and how long they may wait before it gives way and we try again later
const VACUUM_WATCH_INTERVAL: Duration = Duration::from_secs(1);
const MAX_LOCK_WAIT: Duration = Duration::from_secs(1);
const VACUUM_RETRY_INTERVAL: Duration = Duration::from_secs(10);
/// Settings for our VACUUM. A short cost delay keeps it from hogging I/O
const VACUUM_MEMORY: &str = "1GB";
const VACUUM_COST_DELAY_MS: u64 = 2;
/// How often the server checks during our VACUUM whether we are still
/// there, and how long we wait for our VACUUM to stop after cancelling it
const CLIENT_CHECK_INTERVAL: Duration = Duration::from_secs(2);
const CANCEL_WAIT: Duration = Duration::from_secs(10);
/// How long we clean up after the user pressed Ctrl-C at most
const STOP_TIMEOUT: Duration = Duration::from_secs(30);
/// Marks the statement of our VACUUM so that we never cancel anything else
const VACUUM_MARKER: &str = "/* graph-node compress-blocks */";

const MB: u64 = 1_000_000;

/// The table that a database migration creates for the progress of each
/// chain's run
const PROGRESS_TABLE: &str = "public.compress_blocks_progress";
/// Shrinking moves the blocks in this much of the end of the TOAST table at a
/// time, and at least as much as the size of its index, which VACUUM reads
const SHRINK_WINDOW: u64 = 256 << 20;
/// How much of the window to look at in one query
const SHRINK_SLICE: u64 = 1 << 30;
/// Stop shrinking once the TOAST table is at most this much bigger than the
/// data in it, or when it stopped shrinking for this many rounds
const SHRINK_TARGET: f64 = 1.1;
const MAX_ROUNDS_WITHOUT_PROGRESS: usize = 3;
/// How many block numbers to look at in one query when we find out which
/// block owns which data in the TOAST table
const CHUNKS_BATCH: i64 = 100_000;
/// How often to tell the operator how far shrinking got
const SHRINK_REPORT_INTERVAL: Duration = Duration::from_secs(10);
/// Which block owns which value in the TOAST table while we shrink it. It
/// is a temporary table of the connection that shrinks, which nobody else
/// sees and which goes away with the connection
const CHUNKS_TABLE: &str = "pg_temp.compress_blocks_chunks";

/// How long to wait before checking whether a reason to pause went away
const PAUSE_INTERVAL: Duration = Duration::from_secs(10);
/// How often we try to add the column for compressed blocks, `PAUSE_INTERVAL`
/// apart, before we give up
const COLUMN_ATTEMPTS: usize = 6;

pub struct CompressBlocksRequest {
    /// How to store the blocks. With `None`, compressed blocks are
    /// uncompressed
    pub compression: BlockCompression,
    /// How many bytes of WAL to write per second at most
    pub max_wal_rate: u64,
    /// Run VACUUM after rewriting this many bytes of blocks. By default 50 GB,
    /// or the size of the index of the TOAST table if that is bigger
    pub vacuum_every: Option<u64>,
    /// Pause while a replication slot or the WAL archiver holds back more
    /// than this many bytes of WAL
    pub max_wal_backlog: u64,
    /// How many batches to write at once, each on a connection of its own
    pub jobs: usize,
}

impl CompressBlocksRequest {
    /// How many connections a run with `jobs` workers uses at once: 1 for
    /// each worker, 1 of its own and 1 for VACUUM
    pub fn connections_for(jobs: usize) -> usize {
        jobs.max(1) + 2
    }
}

/// How to give the space that rewriting blocks freed inside the blocks table
/// back to the disk
#[derive(Clone, Debug)]
pub struct ShrinkBlocksRequest {
    /// Store the blocks that move with this compression, or as they are
    /// stored now if it is `None`
    pub compression: Option<BlockCompression>,
    /// How many bytes of WAL to write per second at most
    pub max_wal_rate: u64,
    /// Pause while a replication slot or the WAL archiver holds back more
    /// than this many bytes of WAL
    pub max_wal_backlog: u64,
    /// How many bytes at the end of the TOAST table to empty in each round
    pub window: Option<u64>,
}

/// What shrinking the blocks table achieved
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ShrinkBlocksReport {
    pub rounds: usize,
    /// How many blocks we moved
    pub blocks: usize,
    /// The size of the TOAST table before and after, and of the block data
    /// in it at the end
    pub toast_before: u64,
    pub toast_after: u64,
    pub live: u64,
    pub wal_bytes: u64,
    /// Whether the TOAST table ended up close to the size of its data. If
    /// not, it stopped shrinking
    pub done: bool,
}

/// How far compressing blocks has gotten
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CompressBlocksProgress {
    /// How the blocks are being stored
    pub compression: BlockCompression,
    /// All blocks with a smaller number have been rewritten
    pub next_block: i64,
    /// The last block that needs to be rewritten
    pub last_block: i64,
    /// How many blocks were locked or changed when we wanted to rewrite them
    /// and still need to be tried again
    pub retry: usize,
    /// How many blocks were left as they were because they were locked or
    /// changed every time we tried to rewrite them
    pub skipped: usize,
    /// How many blocks were left as they were because they could not be
    /// converted, for example since their compressed data was damaged
    pub failed: usize,
    /// How many blocks this process rewrote
    pub blocks: usize,
    /// How much space these blocks took up before and after
    pub old_bytes: u64,
    pub new_bytes: u64,
    /// How much WAL the database wrote while this process ran
    pub wal_bytes: u64,
}

/// What is known about compressing the blocks of a chain
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompressBlocksStatus {
    NotStarted,
    Unfinished(CompressBlocksProgress),
    Finished(CompressBlocksProgress),
}

/// Why a run pauses
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompressBlocksPause {
    /// Replicas lag behind by this much
    ReplicaLag(Duration),
    /// Our VACUUM gave way to these sessions that waited for a lock
    VacuumGaveWay { table: String, waiters: Vec<String> },
    /// Adding the column for compressed blocks failed with `error`
    NoColumn { table: String, error: String },
    /// Replication slots or the WAL archiver hold back too much WAL
    WalBacklog(Vec<String>),
    /// VACUUM could not clean up after us because of these sessions, slots,
    /// or prepared transactions
    CleanupHeldBack {
        table: String,
        holders: Vec<String>,
        /// The role we run as, if it may not see all about some holders
        hidden_from: Option<String>,
    },
}

impl fmt::Display for CompressBlocksPause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CompressBlocksPause::ReplicaLag(lag) => write!(
                f,
                "replicas are lagging by {}s; waiting for them to catch up",
                lag.as_secs()
            ),
            CompressBlocksPause::VacuumGaveWay { table, waiters } => write!(
                f,
                "stopped VACUUM of {table} since others waited for a lock on it: {}; \
                 trying again once nobody waits",
                waiters.join(", ")
            ),
            CompressBlocksPause::NoColumn { table, error } => write!(
                f,
                "could not add the column {ZSTD} to {table}: {error}; trying again in {}s",
                PAUSE_INTERVAL.as_secs()
            ),
            CompressBlocksPause::WalBacklog(holders) => write!(
                f,
                "too much WAL is waiting: {}; waiting for it to go down",
                holders.join(", ")
            ),
            CompressBlocksPause::CleanupHeldBack {
                table,
                holders,
                hidden_from,
            } => {
                write!(
                    f,
                    "VACUUM can not clean up {table} after us since these are older than \
                     our writes: {}; waiting for them to finish",
                    holders.join(", ")
                )?;
                if let Some(role) = hidden_from {
                    write!(
                        f,
                        ". {role} may not see the details shown as ?; grant \
                         pg_read_all_stats to {role} to show them"
                    )?;
                }
                Ok(())
            }
        }
    }
}

/// Points in a run at which tests can change the database
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompressBlocksStep {
    /// The blocks with numbers from `first` to `last` were read but not
    /// written yet
    Read { first: i64, last: i64 },
    /// All blocks before `next_block` have been rewritten
    Written { next_block: i64 },
    /// We are about to try again to rewrite blocks that were locked or
    /// changed
    Retry { attempt: usize, blocks: usize },
    /// We are about to run VACUUM on the blocks table
    Vacuum,
    /// Our VACUUM is running, and we are about to check whether it needs to
    /// give way
    VacuumRunning,
    /// The user pressed Ctrl-C, and we are about to clean up
    Stopping,
    /// Shrinking read this many blocks to move but did not write them yet
    Moving { blocks: usize },
}

#[async_trait]
pub trait CompressBlocksReporter: Send {
    fn message(&mut self, msg: &str);

    fn progress(&mut self, progress: &CompressBlocksProgress);

    /// The run pauses because of `pause` and checks again in a while.
    /// Returning an error stops the run
    fn paused(&mut self, pause: &CompressBlocksPause) -> Result<(), StoreError> {
        self.message(&format!("pausing: {pause}"));
        Ok(())
    }

    /// The run reached `step`. Tests use this to change the database at
    /// that point; returning an error stops the run
    async fn reached(&mut self, _step: CompressBlocksStep) -> Result<(), StoreError> {
        Ok(())
    }
}

#[derive(QueryableByName)]
struct BlockRow {
    #[diesel(sql_type = Bytea)]
    hash: Vec<u8>,
    #[diesel(sql_type = BigInt)]
    number: i64,
    /// The row's `xmin`, which changes whenever the row is written
    #[diesel(sql_type = Text)]
    xmin: String,
    #[diesel(sql_type = Jsonb)]
    data: json::Value,
    #[diesel(sql_type = Nullable<Bytea>)]
    data_zstd: Option<Vec<u8>>,
    /// How much space `data` and `data_zstd` take up
    #[diesel(sql_type = BigInt)]
    size: i64,
}

/// How to rewrite a row
#[derive(Debug, PartialEq)]
struct Rewrite {
    hash: Vec<u8>,
    xmin: String,
    /// The new `data`, or `None` to keep it as it is
    data: Option<json::Value>,
    data_zstd: Option<Vec<u8>>,
    /// How much space the row's data took up before
    old_size: u64,
}

impl BlockRow {
    /// Return how to rewrite the row so that the block is stored with
    /// `compression`, or `None` if it does not need to be rewritten. Without
    /// compression, `data_zstd` must have been read
    fn rewrite(self, compression: BlockCompression) -> Result<Option<Rewrite>, Error> {
        let BlockRow {
            hash,
            xmin,
            data,
            data_zstd,
            size,
            ..
        } = self;
        let (data, data_zstd) = match compression {
            BlockCompression::Zstd(_) => {
                if is_placeholder(&data) {
                    return Ok(None);
                }
                let Some((placeholder, bytes)) = compress_block(&data, compression)? else {
                    return Ok(None);
                };
                (Some(placeholder), Some(bytes))
            }
            BlockCompression::None => {
                if is_placeholder(&data) {
                    (Some(uncompress_block(data_zstd)?), None)
                } else if data_zstd.is_some() {
                    // Code that does not know about compressed blocks left an
                    // outdated value behind that readers ignore
                    (None, None)
                } else {
                    return Ok(None);
                }
            }
        };
        Ok(Some(Rewrite {
            hash,
            xmin,
            data,
            data_zstd,
            old_size: size as u64,
        }))
    }

    /// Return how to rewrite the row so that its data moves to wherever Postgres
    /// finds space, stored with `compression`, or as it is if that is `None`.
    /// Compressed blocks keep their bytes; `data_zstd` must have been read
    fn relocate(self, compression: Option<BlockCompression>) -> Result<Option<Rewrite>, Error> {
        let BlockRow {
            hash,
            xmin,
            data,
            data_zstd,
            size,
            ..
        } = self;
        let (data, data_zstd) = match (compression, is_placeholder(&data)) {
            (Some(BlockCompression::Zstd(_)) | None, true) => {
                let bytes = data_zstd.ok_or_else(|| anyhow!("there is no compressed data"))?;
                (None, Some(bytes))
            }
            (Some(zstd @ BlockCompression::Zstd(_)), false) => match compress_block(&data, zstd)? {
                Some((placeholder, bytes)) => (Some(placeholder), Some(bytes)),
                None => (Some(data), None),
            },
            (Some(BlockCompression::None), true) => (Some(uncompress_block(data_zstd)?), None),
            (Some(BlockCompression::None) | None, false) => (Some(data), None),
        };
        Ok(Some(Rewrite {
            hash,
            xmin,
            data,
            data_zstd,
            old_size: size as u64,
        }))
    }
}

/// Compress `data` and check that it uncompresses to the same data, or return
/// `None` if the block should be stored as it is
fn compress_block(
    data: &json::Value,
    compression: BlockCompression,
) -> Result<Option<(json::Value, Vec<u8>)>, Error> {
    let Some((placeholder, bytes)) = compression.encode(data)? else {
        return Ok(None);
    };
    anyhow::ensure!(
        json::from_slice::<json::Value>(&decompress(&bytes)?)? == *data,
        "uncompressing the block produces different data"
    );
    Ok(Some((placeholder, bytes)))
}

fn uncompress_block(data_zstd: Option<Vec<u8>>) -> Result<json::Value, Error> {
    let bytes = data_zstd.ok_or_else(|| anyhow!("there is no compressed data"))?;
    Ok(json::from_slice(&decompress(&bytes)?)?)
}

#[derive(QueryableByName)]
struct ProgressRow {
    #[diesel(sql_type = BigInt)]
    next_block: i64,
    #[diesel(sql_type = BigInt)]
    last_block: i64,
    #[diesel(sql_type = Text)]
    compression: String,
    #[diesel(sql_type = Array<Bytea>)]
    retry: Vec<Vec<u8>>,
    #[diesel(sql_type = BigInt)]
    skipped: i64,
    #[diesel(sql_type = BigInt)]
    failed: i64,
    #[diesel(sql_type = BigInt)]
    since_vacuum: i64,
    #[diesel(sql_type = BigInt)]
    rows_since_vacuum: i64,
}

#[derive(QueryableByName)]
struct Running {
    #[diesel(sql_type = Bool)]
    running: bool,
}

#[derive(QueryableByName)]
struct Number {
    #[diesel(sql_type = Nullable<BigInt>)]
    number: Option<i64>,
}

#[derive(QueryableByName)]
struct Hash {
    #[diesel(sql_type = Bytea)]
    hash: Vec<u8>,
}

/// A session that waits for a lock
#[derive(QueryableByName)]
struct Waiter {
    #[diesel(sql_type = Integer)]
    pid: i32,
    #[diesel(sql_type = Text)]
    what: String,
}

async fn is_true(conn: &mut AsyncPgConnection, query: String) -> Result<bool, StoreError> {
    #[derive(QueryableByName)]
    struct Res {
        #[diesel(sql_type = Bool)]
        res: bool,
    }

    Ok(sql_query(query).get_result::<Res>(conn).await?.res)
}

async fn text(conn: &mut AsyncPgConnection, query: String) -> Result<String, StoreError> {
    #[derive(QueryableByName)]
    struct Res {
        #[diesel(sql_type = Text)]
        res: String,
    }

    Ok(sql_query(query).get_result::<Res>(conn).await?.res)
}

async fn number(conn: &mut AsyncPgConnection, query: String) -> Result<Option<i64>, StoreError> {
    Ok(sql_query(query).get_result::<Number>(conn).await?.number)
}

/// Return the LSN at which the WAL file `name` ends. Its name holds the
/// timeline, the high 32 bits of the LSN, and the segment within those, in 3
/// groups of 8 hex digits, maybe followed by a suffix like `.partial`
fn wal_file_end(name: &str, segment_size: u64) -> Option<u64> {
    let name = name.get(..24)?;
    if segment_size == 0 || !name.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let high = u64::from_str_radix(&name[8..16], 16).ok()?;
    let segment = u64::from_str_radix(&name[16..24], 16).ok()?;
    if segment >= (1 << 32) / segment_size {
        return None;
    }
    Some((high << 32) + (segment + 1) * segment_size)
}

/// Why our VACUUM gave way
enum GaveWay {
    /// These sessions waited for a lock on the table
    Waiters(Vec<String>),
    /// Replication slots or the WAL archiver hold back too much WAL
    WalBacklog(Vec<String>),
}

/// What the WAL archiver reports
#[derive(QueryableByName)]
struct Archiver {
    #[diesel(sql_type = Bool)]
    archiving: bool,
    #[diesel(sql_type = Nullable<Text>)]
    last_archived_wal: Option<String>,
    #[diesel(sql_type = Bool)]
    failing: bool,
    #[diesel(sql_type = Nullable<Text>)]
    last_failed_wal: Option<String>,
    /// The current WAL position
    #[diesel(sql_type = BigInt)]
    lsn: i64,
    #[diesel(sql_type = BigInt)]
    segment_size: i64,
}

impl Archiver {
    /// Why the archiver holds back more than `max_backlog` bytes of WAL
    fn holders(&self, max_backlog: u64) -> Vec<String> {
        let mut holders = Vec::new();
        if !self.archiving {
            return holders;
        }
        if self.failing {
            holders.push(format!(
                "the WAL archiver fails to archive {}",
                self.last_failed_wal.as_deref().unwrap_or("WAL")
            ));
        }
        let archived = self
            .last_archived_wal
            .as_deref()
            .and_then(|name| wal_file_end(name, self.segment_size as u64));
        match archived {
            Some(archived) => {
                let behind = (self.lsn as u64).saturating_sub(archived);
                if behind > max_backlog {
                    holders.push(format!("the WAL archiver is {} MB behind", behind / MB));
                }
            }
            // Until the archiver reports a WAL file it archived, for example
            // after its stats were reset, it might be any distance behind
            None => holders.push(format!(
                "we can not tell how far behind the WAL archiver is since it reports no WAL file it \
                 archived (last archived: {}); it does once it archives the next one",
                self.last_archived_wal.as_deref().unwrap_or("none")
            )),
        }
        holders
    }
}

/// VACUUM only truncates a table once this many pages or this fraction of it
/// at its end are empty
const TRUNCATE_PAGES: u64 = 1000;
const TRUNCATE_FRACTION: u64 = 16;

/// How many pages at the end of the TOAST table of `pages` pages to empty in
/// a round: twice what VACUUM needs to truncate it if the window is smaller
fn shrink_window_pages(window: u64, page: u64, pages: u64) -> u64 {
    (window / page)
        .max(2 * (pages / TRUNCATE_FRACTION).min(TRUNCATE_PAGES))
        .max(1)
}

/// How many of the blocks that take up `sizes` go into the next batch: at
/// most `size`, and none after those that take up `MAX_BATCH_BYTES`
fn batch_len(sizes: &[i64], size: i64) -> usize {
    let mut total = 0;
    sizes
        .iter()
        .take(size.max(1) as usize)
        .take_while(|block| {
            let before = total;
            total += **block;
            before < MAX_BATCH_BYTES
        })
        .count()
}

/// How much to do at once, and how long to pause so that the server writes
/// no more WAL than we allow
struct Pace {
    batch_size: AdaptiveBatchSize,
    max_wal_rate: u64,
    /// When we last looked at the server's WAL position, and where it was
    looked: Option<(Instant, u64)>,
    /// How long we still need to pause for the WAL written until then
    owed: Duration,
}

impl Pace {
    fn new(max_wal_rate: u64) -> Self {
        let mut batch_size = AdaptiveBatchSize::with_size(INITIAL_BATCH_SIZE);
        batch_size.target = BATCH_DURATION;
        Pace {
            batch_size,
            max_wal_rate: max_wal_rate.max(1),
            looked: None,
            owed: Duration::ZERO,
        }
    }

    fn batch_size(&self) -> i64 {
        self.batch_size.size
    }

    /// Adjust the batch size after a batch of `size` blocks took `elapsed`.
    /// With several jobs, batches end long after later ones were handed out
    /// at other sizes, so start from the size this batch had
    fn adapt(&mut self, size: i64, elapsed: Duration) {
        self.batch_size.size = size;
        self.batch_size.adapt(elapsed);
        self.batch_size.size = self.batch_size.size.clamp(1, MAX_BATCH_SIZE);
    }

    /// The server's WAL is at `lsn` at `now`. Return how much it wrote since
    /// we last looked, and how long to pause so that it writes no more than
    /// `max_wal_rate` bytes a second; writing less for a while earns nothing
    fn wal(&mut self, now: Instant, lsn: u64) -> (u64, Duration) {
        let Some((then, last)) = self.looked.replace((now, lsn)) else {
            return (0, Duration::ZERO);
        };
        let written = lsn.saturating_sub(last);
        let needed = Duration::from_secs_f64(written as f64 / self.max_wal_rate as f64);
        self.owed = (self.owed + needed).saturating_sub(now.saturating_duration_since(then));
        (written, self.owed)
    }
}

/// The TOAST table of the blocks table, and how much of its end to empty in
/// each round of shrinking it
struct Toast {
    name: String,
    page: u64,
    window: u64,
}

/// What we rewrite blocks for
#[derive(Clone, Copy, PartialEq, Eq)]
enum Pass {
    /// Store the blocks with this compression, and remember how far we got
    Run(BlockCompression),
    /// Move the blocks within the TOAST table, stored with this compression
    /// or as they are, and remember where they went
    Shrink(Option<BlockCompression>),
}

/// Which blocks to rewrite
enum Batch<'a> {
    Numbers { first: i64, last: i64 },
    Hashes(&'a [Vec<u8>]),
}

/// What we wrote for a batch
#[derive(Default)]
struct Done {
    blocks: usize,
    old_bytes: u64,
    new_bytes: u64,
    /// The blocks of the batch that need to be tried again
    retry: Vec<Vec<u8>>,
    /// How many blocks we could not convert
    failed: usize,
    /// The transaction that wrote the blocks
    xid: Option<String>,
    /// How long the batch took
    elapsed: Duration,
}

/// What a worker tells the run
enum Event {
    /// The worker reached a step, and waits until the reporter saw it
    Step(CompressBlocksStep, oneshot::Sender<Result<(), StoreError>>),
    Message(String),
    /// The worker is done with the batch that starts with block `first`
    Done {
        worker: usize,
        first: i64,
        res: Result<Done, StoreError>,
    },
}

/// Passes what a worker reports on to the run, which has the reporter
struct WorkerReporter {
    events: mpsc::UnboundedSender<Event>,
    logger: Logger,
}

#[async_trait]
impl CompressBlocksReporter for WorkerReporter {
    fn message(&mut self, msg: &str) {
        // Nobody reads the events of a run that ended, so log the message
        if self.events.send(Event::Message(msg.to_string())).is_err() {
            warn!(self.logger, "{msg}");
        }
    }

    fn progress(&mut self, _: &CompressBlocksProgress) {}

    async fn reached(&mut self, step: CompressBlocksStep) -> Result<(), StoreError> {
        let stopped = || StoreError::from(anyhow!("the run stopped before it saw {step:?}"));
        let (seen, wait) = oneshot::channel();
        self.events
            .send(Event::Step(step, seen))
            .map_err(|_| stopped())?;
        wait.await.map_err(|_| stopped())?
    }
}

/// The batches handed out to workers, and those of them whose progress we
/// still need to save
#[derive(Default)]
struct Batches {
    /// Batches being written, by their first block, with their last block and
    /// the size they were handed out at
    running: BTreeMap<i64, (i64, i64)>,
    /// Batches written while an earlier one still ran, by their first block
    written: BTreeMap<i64, Done>,
    /// The first block of the first batch that failed
    failed: Option<i64>,
}

impl Batches {
    /// How many batches are past the progress we saved
    fn len(&self) -> usize {
        self.running.len() + self.written.len()
    }

    /// The first block that is not written yet, when the batches handed out
    /// so far end just before `next`
    fn written_up_to(&self, next: i64) -> i64 {
        self.running
            .keys()
            .copied()
            .chain(self.failed)
            .fold(next, i64::min)
    }

    /// Take the written batches that start before `block`
    fn take_before(&mut self, block: i64) -> Vec<Done> {
        let later = self.written.split_off(&block);
        std::mem::replace(&mut self.written, later)
            .into_values()
            .collect()
    }
}

/// A session of the database, which the microsecond it started at tells
/// apart from later sessions with the same process id
#[derive(QueryableByName)]
struct Session {
    #[diesel(sql_type = Integer)]
    pid: i32,
    #[diesel(sql_type = BigInt)]
    started: i64,
}

/// How many rows of a table were ever updated or deleted, and how many are
/// dead, as the statistics count them
#[derive(QueryableByName)]
struct RowStats {
    #[diesel(sql_type = BigInt)]
    changed: i64,
    #[diesel(sql_type = BigInt)]
    dead: i64,
}

/// The progress of a run and the blocks it needs to try again
struct State {
    progress: CompressBlocksProgress,
    retry: Vec<Vec<u8>>,
    /// Run VACUUM after rewriting this many bytes of blocks
    vacuum_every: u64,
    /// How many bytes of blocks, in how many rows, we rewrote since the last
    /// VACUUM
    since_vacuum: u64,
    rows_since_vacuum: u64,
    /// Whether the server counts the dead rows VACUUM leaves behind as it ends
    counts_dead_rows: bool,
    /// The transaction of our first write since the last VACUUM
    first_write: Option<String>,
    /// Pause while slots or the WAL archiver hold back more WAL than this
    max_wal_backlog: u64,
}

impl State {
    /// Count the blocks that a batch rewrote
    fn wrote(&mut self, done: &Done) {
        let progress = &mut self.progress;
        progress.blocks += done.blocks;
        progress.old_bytes += done.old_bytes;
        progress.new_bytes += done.new_bytes;
        self.since_vacuum += done.old_bytes;
        self.rows_since_vacuum += done.blocks as u64;
        // Workers finish in any order, so keep the oldest of their transactions
        if let Some(xid) = &done.xid
            && self
                .first_write
                .as_deref()
                .is_none_or(|first| xid_precedes(xid, first))
        {
            self.first_write = Some(xid.clone());
        }
    }
}

/// Whether the transaction `a` started before `b`, comparing their ids the way
/// Postgres does, which allows for ids wrapping around
fn xid_precedes(a: &str, b: &str) -> bool {
    match (a.parse::<u32>(), b.parse::<u32>()) {
        (Ok(a), Ok(b)) => (a.wrapping_sub(b) as i32) < 0,
        _ => false,
    }
}

/// Compress the blocks of a chain that has its own schema
pub(crate) struct BlocksCompressor {
    nsp: String,
    /// The table with the blocks
    blocks: String,
    /// How far we got
    progress: String,
    /// What the chain store knows about the blocks table
    storage: Storage,
    logger: Logger,
    /// Where VACUUM gets its connection
    pool: ConnectionPool,
    /// The process id of our VACUUM while it runs, and 0 otherwise
    vacuum_pid: AtomicI32,
    /// The role that a test runs as, which our VACUUM takes on, too
    #[cfg(debug_assertions)]
    role: Option<String>,
    /// The sessions of our workers while they run
    workers: Mutex<Vec<Session>>,
}

/// The connection of a run, which holds the lock that keeps two runs apart.
/// If the run is dropped before it ends, close the connection rather than
/// put it back in the pool, so that the lock does not outlive the run
struct CloseOnDrop(Option<PermittedConnection>);

impl CloseOnDrop {
    fn get(&mut self) -> &mut AsyncPgConnection {
        self.0
            .as_mut()
            .expect("the connection is there until released")
    }

    /// Put the connection back in the pool unless it was closed
    fn release(mut self) {
        self.0.take();
    }

    /// Close the connection now
    fn close(&mut self) {
        if let Some(conn) = self.0.take() {
            drop(conn.detach());
        }
    }
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.close();
    }
}

/// Resolve when the user presses Ctrl-C. Listening for it replaces the
/// default of ending the process, so if listening fails, never resolve
async fn interrupted(logger: &Logger) {
    if let Err(e) = tokio::signal::ctrl_c().await {
        warn!(logger, "can not listen for Ctrl-C to stop compressing blocks cleanly";
              "error" => e.to_string());
        std::future::pending::<()>().await;
    }
}

/// The number in the name of the namespace, which is unique in a database
fn lock_id(nsp: &str) -> Result<i32, StoreError> {
    nsp.trim_start_matches(|c: char| !c.is_ascii_digit())
        .parse()
        .map_err(|_| anyhow!("unexpected name for a namespace: {nsp}").into())
}

impl BlocksCompressor {
    pub(crate) fn new(
        storage: Storage,
        logger: Logger,
        pool: ConnectionPool,
    ) -> Result<Self, StoreError> {
        let nsp = storage.to_string();
        let blocks = storage
            .blocks_qname()
            .ok_or_else(|| anyhow!("the blocks in {nsp} are shared with other chains"))?
            .to_string();
        Ok(BlocksCompressor {
            progress: PROGRESS_TABLE.to_string(),
            nsp,
            blocks,
            storage,
            logger,
            pool,
            vacuum_pid: AtomicI32::new(0),
            #[cfg(debug_assertions)]
            role: None,
            workers: Mutex::new(Vec::new()),
        })
    }

    fn lock_id(&self) -> Result<i32, StoreError> {
        lock_id(&self.nsp)
    }

    /// Make sure that nobody else compresses these blocks, and that none of
    /// our statements waits long for a lock on the table, since queries that
    /// need a conflicting lock would queue behind it
    async fn lock(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        if !advisory_lock::try_lock_compressing(conn, self.lock_id()?).await? {
            return Err(anyhow!("another process is compressing {}", self.blocks).into());
        }
        let timeout = format!("set lock_timeout = {}", LOCK_TIMEOUT.as_millis());
        match conn.batch_execute(&timeout).await {
            Ok(()) => Ok(()),
            Err(e) => self.unlock(conn, Err(e.into())).await,
        }
    }

    /// Undo `lock` and return `res`
    async fn unlock<R>(
        &self,
        conn: &mut AsyncPgConnection,
        res: Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let reset = conn
            .batch_execute("reset lock_timeout")
            .await
            .map_err(StoreError::from);
        let unlocked = advisory_lock::unlock_compressing(conn, self.lock_id()?).await;
        let mut failures = Vec::new();
        for (what, e) in [
            ("resetting the lock timeout", reset),
            ("releasing the lock", unlocked),
        ]
        .into_iter()
        .filter_map(|(what, r)| r.err().map(|e| (what, e)))
        {
            failures.push(format!("{what} failed: {e:#}"));
        }
        match (res, failures.is_empty()) {
            (res, true) => res,
            (Ok(_), false) => Err(anyhow!("{}", failures.join("; ")).into()),
            (Err(e), false) => Err(anyhow!("{e:#}; {}", failures.join("; ")).into()),
        }
    }

    pub(crate) async fn status(
        &self,
        conn: &mut AsyncPgConnection,
    ) -> Result<CompressBlocksStatus, StoreError> {
        self.check_progress_table(conn).await?;
        Ok(match self.load(conn).await? {
            None => CompressBlocksStatus::NotStarted,
            Some(state) if Self::is_unfinished(&state) => {
                CompressBlocksStatus::Unfinished(state.progress)
            }
            Some(state) => CompressBlocksStatus::Finished(state.progress),
        })
    }

    /// graphman does not run database migrations, and the table for the
    /// progress, or its newest column, is missing until something else does
    async fn check_progress_table(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        let migrated = format!(
            "select exists(select 1 from pg_attribute
                            where attrelid = to_regclass('{}')
                              and attname = 'rows_since_vacuum' and not attisdropped) as res",
            self.progress
        );
        if is_true(conn, migrated).await? {
            return Ok(());
        }
        Err(anyhow!(
            "the table {} is missing or out of date since the database migrations of this version of \
             graph-node have not run yet; graphman does not run them itself, so run \
             `graphman --config <config> database migrate` or start a graph-node of this \
             version first",
            self.progress
        )
        .into())
    }

    fn is_unfinished(state: &State) -> bool {
        state.progress.next_block <= state.progress.last_block || !state.retry.is_empty()
    }

    /// Store all blocks with `req.compression`. If an earlier run with the
    /// same compression did not finish, continue it
    pub(crate) async fn run(
        &self,
        conn: PermittedConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
        let mut conn = CloseOnDrop(Some(conn));
        let res = match self.check_pool(req.jobs) {
            Ok(()) => self.run_on(&mut conn, req, reporter).await,
            Err(e) => Err(e),
        };
        conn.release();
        res
    }

    /// Run as `role` to see what users without some privileges get
    #[cfg(debug_assertions)]
    pub(crate) async fn run_as_for_tests(
        mut self,
        conn: PermittedConnection,
        role: &str,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
        self.role = Some(role.to_string());
        self.check_pool(req.jobs)?;
        let mut conn = CloseOnDrop(Some(conn));
        conn.get()
            .batch_execute(&format!("set role \"{role}\""))
            .await?;
        let res = self.run_on(&mut conn, req, reporter).await;
        if let Some(open) = conn.0.as_mut() {
            open.batch_execute("reset role").await?;
        }
        conn.release();
        res
    }

    async fn run_on(
        &self,
        conn: &mut CloseOnDrop,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
        self.lock(conn.get()).await?;
        let res = tokio::select! {
            res = self.run_locked(conn.get(), req, reporter) => res,
            () = interrupted(&self.logger) => {
                return self.stop_after_interrupt(conn, reporter).await;
            }
        };
        self.unlock(conn.get(), res).await
    }

    /// Stop what our workers and our VACUUM still do and release the lock
    /// after the user pressed Ctrl-C; the run saved its progress as batches
    /// were written. If that takes too long or Ctrl-C comes again, close
    async fn stop_after_interrupt<R>(
        &self,
        conn: &mut CloseOnDrop,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<R, StoreError> {
        let msg = "interrupted; how far the run got is saved, and running the command again \
                   continues from there";
        let cleanup = async {
            reporter.reached(CompressBlocksStep::Stopping).await?;
            let mut failures = Vec::new();
            if let Err(e) = self.cancel_dropped_workers().await {
                failures.push(format!("stopping our workers failed: {e:#}"));
            }
            if let Err(e) = self.cancel_dropped_vacuum().await {
                failures.push(format!("cancelling our VACUUM failed: {e:#}"));
            }
            let res = match failures.is_empty() {
                true => Err(anyhow!(msg).into()),
                false => Err(anyhow!("{msg}; {}", failures.join("; ")).into()),
            };
            self.unlock(conn.get(), res).await
        };
        let gave_up = tokio::select! {
            res = tokio::time::timeout(STOP_TIMEOUT, cleanup) => match res {
                Ok(res) => return res,
                Err(_) => format!("cleaning up took more than {}s", STOP_TIMEOUT.as_secs()),
            },
            () = interrupted(&self.logger) => "Ctrl-C was pressed again".to_string(),
        };
        conn.close();
        Err(anyhow!(
            "{msg}; {gave_up}, so we closed the connection without cleaning up, and the \
             server releases our lock and stops our VACUUM once it notices"
        )
        .into())
    }

    /// Give the space that rewriting blocks freed inside the blocks table
    /// back to the disk by moving the blocks at the end of its TOAST table
    /// into free space nearer the start and truncating the empty end
    pub(crate) async fn shrink(
        &self,
        conn: PermittedConnection,
        req: &ShrinkBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<ShrinkBlocksReport, StoreError> {
        // Close the connection afterwards rather than put it back in the
        // pool, so that the map and the memory for it go with it however
        // shrinking ends
        let mut conn = CloseOnDrop(Some(conn));
        self.shrink_on(&mut conn, req, reporter).await
    }

    /// Shrink as `role` to see what users without some privileges get
    #[cfg(debug_assertions)]
    pub(crate) async fn shrink_as_for_tests(
        mut self,
        conn: PermittedConnection,
        role: &str,
        req: &ShrinkBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<ShrinkBlocksReport, StoreError> {
        self.role = Some(role.to_string());
        let mut conn = CloseOnDrop(Some(conn));
        conn.get()
            .batch_execute(&format!("set role \"{role}\""))
            .await?;
        self.shrink_on(&mut conn, req, reporter).await
    }

    async fn shrink_on(
        &self,
        conn: &mut CloseOnDrop,
        req: &ShrinkBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<ShrinkBlocksReport, StoreError> {
        self.lock(conn.get()).await?;
        let res = tokio::select! {
            res = self.shrink_locked(conn.get(), req, reporter) => res,
            () = interrupted(&self.logger) => {
                return self.stop_after_interrupt(conn, reporter).await;
            }
        };
        self.unlock(conn.get(), res).await
    }

    async fn shrink_locked(
        &self,
        conn: &mut AsyncPgConnection,
        req: &ShrinkBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<ShrinkBlocksReport, StoreError> {
        self.check_shrink(conn).await?;
        self.check_owner(conn).await?;
        if !self.storage.has_zstd_column(conn).await? {
            let Some(BlockCompression::Zstd(_)) = req.compression else {
                return Err(anyhow!(
                    "{} has never had compressed blocks; shrink it with compression to \
                     compress blocks as they move",
                    self.blocks
                )
                .into());
            };
            self.add_zstd_column(conn, reporter).await?;
        }

        let name = text(
            conn,
            format!(
                "select reltoastrelid::regclass::text as res from pg_class
                  where oid = '{}'::regclass",
                self.blocks
            ),
        )
        .await?;
        let page = number(
            conn,
            "select current_setting('block_size')::int8 as number".to_string(),
        )
        .await?
        .unwrap_or(8192) as u64;
        let window = match req.window {
            Some(window) => window,
            None => self.toast_index_size(conn).await?.max(SHRINK_WINDOW),
        }
        .max(page);
        let toast = Toast { name, page, window };

        // Whatever an earlier run left behind is outdated
        self.drop_chunks(conn).await?;
        conn.batch_execute(&format!(
            "create temporary table {CHUNKS_TABLE}(
                 chunk_id oid primary key, hash bytea not null, size int8 not null);
             create index on {CHUNKS_TABLE}(hash)"
        ))
        .await?;
        let res = self.shrink_rounds(conn, req, reporter, &toast).await;
        let dropped = self.drop_chunks(conn).await;
        match (res, dropped) {
            (Ok(report), Ok(())) => Ok(report),
            (Ok(_), Err(e)) | (Err(e), Ok(())) => Err(e),
            (Err(e), Err(drop)) => {
                Err(anyhow!("{e:#}; dropping {CHUNKS_TABLE} failed, too: {drop:#}").into())
            }
        }
    }

    /// Shrinking needs to read the TOAST table and to know where the data
    /// of each block is in it
    async fn check_shrink(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        let version = number(
            conn,
            "select current_setting('server_version_num')::int8 as number".to_string(),
        )
        .await?
        .unwrap_or(0);
        if version < 170000 {
            let shown = text(
                conn,
                "select current_setting('server_version') as res".to_string(),
            )
            .await?;
            return Err(anyhow!(
                "shrinking blocks needs Postgres 17 or later, but the database runs {shown}"
            )
            .into());
        }
        if !is_true(
            conn,
            "select has_schema_privilege('pg_toast', 'USAGE') as res".to_string(),
        )
        .await?
        {
            let user = text(conn, "select quote_ident(current_user) as res".to_string()).await?;
            return Err(anyhow!(
                "shrinking blocks needs to read the TOAST table of {}; as a superuser, run \
                 `grant usage on schema pg_toast to {user}`",
                self.blocks
            )
            .into());
        }
        Ok(())
    }

    async fn drop_chunks(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        sql_query(format!("drop table if exists {CHUNKS_TABLE}"))
            .execute(conn)
            .await?;
        Ok(())
    }

    async fn toast_index_size(&self, conn: &mut AsyncPgConnection) -> Result<u64, StoreError> {
        let size = number(
            conn,
            format!(
                "select coalesce(sum(pg_relation_size(i.indexrelid)), 0)::int8 as number
                   from pg_class c join pg_index i on i.indrelid = c.reltoastrelid
                  where c.oid = '{}'::regclass",
                self.blocks
            ),
        )
        .await?;
        Ok(size.unwrap_or(0) as u64)
    }

    async fn relation_size(
        &self,
        conn: &mut AsyncPgConnection,
        relation: &str,
    ) -> Result<u64, StoreError> {
        let size = number(
            conn,
            format!("select pg_relation_size('{relation}')::int8 as number"),
        )
        .await?;
        Ok(size.unwrap_or(0) as u64)
    }

    /// How much block data the TOAST table holds
    async fn live_size(&self, conn: &mut AsyncPgConnection) -> Result<u64, StoreError> {
        let size = number(
            conn,
            format!("select coalesce(sum(size), 0)::int8 as number from {CHUNKS_TABLE}"),
        )
        .await?;
        Ok(size.unwrap_or(0) as u64)
    }

    /// Find out which block owns which value in the TOAST table, a range of
    /// block numbers at a time so that we never hold on to a snapshot long
    async fn map_chunks(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        #[derive(QueryableByName)]
        struct Range {
            #[diesel(sql_type = Nullable<BigInt>)]
            first: Option<i64>,
            #[diesel(sql_type = Nullable<BigInt>)]
            last: Option<i64>,
        }

        sql_query(format!("truncate {CHUNKS_TABLE}"))
            .execute(conn)
            .await?;
        let range: Range = sql_query(format!(
            "select min(number) as first, max(number) as last from {}",
            self.blocks
        ))
        .get_result(conn)
        .await?;
        let (Some(mut first), Some(last)) = (range.first, range.last) else {
            return Ok(());
        };
        while first <= last {
            let end = first.saturating_add(CHUNKS_BATCH);
            sql_query(format!(
                "insert into {chunks}(chunk_id, hash, size)
                 select pg_column_toast_chunk_id(data), hash, pg_column_size(data)
                   from {blocks}
                  where number >= $1 and number < $2
                    and pg_column_toast_chunk_id(data) is not null
                 union all
                 select pg_column_toast_chunk_id(data_zstd), hash, pg_column_size(data_zstd)
                   from {blocks}
                  where number >= $1 and number < $2
                    and pg_column_toast_chunk_id(data_zstd) is not null
                 on conflict (chunk_id) do nothing",
                chunks = CHUNKS_TABLE,
                blocks = self.blocks
            ))
            .bind::<BigInt, _>(first)
            .bind::<BigInt, _>(end)
            .execute(conn)
            .await?;
            first = end;
        }
        Ok(())
    }

    /// Remember where the data of the blocks `hashes` is now
    async fn record_chunks(
        &self,
        conn: &mut AsyncPgConnection,
        hashes: &[&[u8]],
        ids: &[i64],
        owners: &[&[u8]],
        sizes: &[i64],
    ) -> Result<(), StoreError> {
        sql_query(format!("delete from {CHUNKS_TABLE} where hash = any($1)"))
            .bind::<Array<Bytea>, _>(hashes)
            .execute(conn)
            .await?;
        sql_query(format!(
            "insert into {CHUNKS_TABLE}(chunk_id, hash, size)
             select id::oid, hash, size from unnest($1, $2, $3) as v(id, hash, size)
             on conflict (chunk_id) do update set hash = excluded.hash, size = excluded.size"
        ))
        .bind::<Array<BigInt>, _>(ids)
        .bind::<Array<Bytea>, _>(owners)
        .bind::<Array<BigInt>, _>(sizes)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// The blocks that own values stored in the pages `first` up to `end` of
    /// the TOAST table with the size of all their values, and how many values
    /// there belong to blocks we do not know about
    async fn owners(
        &self,
        conn: &mut AsyncPgConnection,
        toast: &str,
        first: u64,
        end: u64,
    ) -> Result<(Vec<(Vec<u8>, i64)>, u64), StoreError> {
        #[derive(QueryableByName)]
        struct Owner {
            #[diesel(sql_type = Nullable<Bytea>)]
            hash: Option<Vec<u8>>,
            #[diesel(sql_type = BigInt)]
            values: i64,
            #[diesel(sql_type = BigInt)]
            size: i64,
        }

        // Postgres reads only these pages with a TID range scan
        let owners = sql_query(format!(
            "with ids as (select distinct chunk_id from {toast}
                           where ctid >= '({first},0)'::tid and ctid < '({end},0)'::tid),
                  owners as (select c.hash, count(*)::int8 as n
                               from ids left join {chunks} c on c.chunk_id = ids.chunk_id
                              group by c.hash)
             select o.hash, o.n as values,
                    coalesce((select sum(s.size) from {chunks} s where s.hash = o.hash), 0)::int8
                      as size
               from owners o",
            chunks = CHUNKS_TABLE
        ))
        .load::<Owner>(conn)
        .await?;
        let mut blocks = Vec::new();
        let mut unknown = 0;
        for owner in owners {
            match owner.hash {
                Some(hash) => blocks.push((hash, owner.size)),
                None => unknown += owner.values as u64,
            }
        }
        Ok((blocks, unknown))
    }

    async fn shrink_rounds(
        &self,
        conn: &mut AsyncPgConnection,
        req: &ShrinkBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
        toast: &Toast,
    ) -> Result<ShrinkBlocksReport, StoreError> {
        let Toast { name, window, .. } = toast;
        let window = *window;
        let mut state = State {
            progress: CompressBlocksProgress::default(),
            retry: Vec::new(),
            // We only run VACUUM at the end of each round, and the table
            // grows by at most what one round moves
            vacuum_every: shrink_window_pages(window, toast.page, u64::MAX) * toast.page,
            since_vacuum: 0,
            rows_since_vacuum: 0,
            counts_dead_rows: self.counts_dead_rows(conn, reporter).await?,
            first_write: None,
            max_wal_backlog: req.max_wal_backlog,
        };
        let mut pace = Pace::new(req.max_wal_rate);
        let mut report = ShrinkBlocksReport {
            toast_before: self.relation_size(conn, name).await?,
            ..Default::default()
        };
        reporter.message(&format!(
            "shrinking {name} of {} from {} MB, moving the blocks in the last {} MB at a time",
            self.blocks,
            report.toast_before / MB,
            window / MB
        ));

        // Rows that died before we started only make room once VACUUM removed
        // them, so wait for what still needs them as for our own writes. Rows it
        // leaves anyway are not ours, and each round's VACUUM checks for those
        let now = "select pg_current_xact_id()::xid::text as res";
        state.first_write = Some(text(conn, now.to_string()).await?);
        // Start counting the WAL so that this VACUUM's counts like any other's
        self.meter_wal(conn, &mut pace, &mut state).await?;
        self.vacuum(conn, reporter, &mut pace, &mut state, true)
            .await?;
        self.map_chunks(conn).await?;
        let mut smallest = report.toast_before;
        let mut stalled = 0;
        let mut unknown = 0;
        loop {
            let size = self.relation_size(conn, name).await?;
            report.live = self.live_size(conn).await?;
            if size as f64 <= report.live as f64 * SHRINK_TARGET {
                report.done = true;
                break;
            }
            if stalled >= MAX_ROUNDS_WITHOUT_PROGRESS {
                reporter.message(&format!(
                    "stopped since {name} did not get smaller in the last {stalled} rounds; \
                     it takes up {} MB for {} MB of blocks. Old rows that VACUUM could not \
                     remove or blocks written at its end while we worked keep it from \
                     shrinking; {unknown} values at its end belonged to blocks written after \
                     we looked",
                    size / MB,
                    report.live / MB
                ));
                break;
            }
            report.rounds += 1;
            // A round that did not help may have missed blocks written since
            // we looked
            if stalled > 0 {
                self.map_chunks(conn).await?;
            }
            let full;
            (unknown, full) = self
                .shrink_round(
                    conn,
                    reporter,
                    &mut pace,
                    &mut state,
                    toast,
                    req.compression,
                    stalled > 0,
                )
                .await?;
            if let Some(held) = self
                .vacuum(conn, reporter, &mut pace, &mut state, true)
                .await?
            {
                return Err(anyhow!(
                    "{held}. Stopped, since moving more blocks would only grow the table; \
                     running the command again once that is resolved shrinks it further"
                )
                .into());
            }

            let after = self.relation_size(conn, name).await?;
            if after < smallest {
                smallest = after;
                stalled = 0;
            } else {
                stalled += 1;
            }
            reporter.message(&format!(
                "after round {}, {name} takes up {} MB; moved {} blocks and wrote {} MB of WAL \
                 so far",
                report.rounds,
                after / MB,
                state.progress.blocks,
                state.progress.wal_bytes / MB
            ));
            if full {
                reporter.message(&format!(
                    "stopped since {name} is as small as moving blocks can make it: the blocks \
                     we moved no longer fit into free space in front of the others. It takes up \
                     {} MB for {} MB of blocks",
                    after / MB,
                    report.live / MB
                ));
                break;
            }
        }
        report.toast_after = self.relation_size(conn, name).await?;
        report.blocks = state.progress.blocks;
        report.wal_bytes = state.progress.wal_bytes;
        Ok(report)
    }

    /// Move the blocks whose data is in the last `window` bytes of the TOAST
    /// table. Return how many values there belong to blocks we do not know, and
    /// whether we stopped since the blocks no longer fit in front of the others
    async fn shrink_round(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pace: &mut Pace,
        state: &mut State,
        toast: &Toast,
        compression: Option<BlockCompression>,
        mut mapped: bool,
    ) -> Result<(u64, bool), StoreError> {
        let Toast { name, page, window } = toast;
        let pages = self.relation_size(conn, name).await? / page;
        let mut first = pages.saturating_sub(shrink_window_pages(*window, *page, pages));
        let slice = (SHRINK_SLICE / page).max(1);
        let mut moved: HashSet<Vec<u8>> = HashSet::new();
        let mut unknown = 0;
        let mut last_report = Instant::now();
        while first < pages {
            let end = (first + slice).min(pages);
            let (mut blocks, mut strangers) = self.owners(conn, name, first, end).await?;
            if strangers > 0 && !mapped {
                self.map_chunks(conn).await?;
                mapped = true;
                (blocks, strangers) = self.owners(conn, name, first, end).await?;
            }
            unknown += strangers;
            // Blocks we moved this round may have landed in a later slice
            blocks.retain(|(hash, _)| !moved.contains(hash));
            let (hashes, sizes): (Vec<_>, Vec<_>) = blocks.into_iter().unzip();

            let mut start = 0;
            while start < hashes.len() {
                let size = pace.batch_size();
                let end = start + batch_len(&sizes[start..], size);
                let batch = &hashes[start..end];
                self.wait_until_clear(conn, reporter, state).await?;
                let done = self
                    .rewrite(
                        conn,
                        Pass::Shrink(compression),
                        reporter,
                        &Batch::Hashes(batch),
                    )
                    .await?;
                moved.extend(batch.iter().cloned());
                start = end;
                pace.adapt(size, done.elapsed);
                state.wrote(&done);
                state.progress.failed += done.failed;
                // Blocks that did not get smaller yet went past where the table
                // ended when the round began found no room in front of the
                // others, and moving more of them only grows the table
                if done.new_bytes >= done.old_bytes
                    && self.moved_past(conn, name, pages, batch).await?
                {
                    return Ok((unknown, true));
                }
                self.pause_for_wal(conn, pace, state).await?;
                if last_report.elapsed() >= SHRINK_REPORT_INTERVAL {
                    reporter.message(&format!(
                        "moved {} blocks and wrote {} MB of WAL so far",
                        state.progress.blocks,
                        state.progress.wal_bytes / MB
                    ));
                    last_report = Instant::now();
                }
            }
            first = end;
        }
        Ok((unknown, false))
    }

    /// Whether data of the blocks `hashes` is in page `end` of the TOAST
    /// table or after it
    async fn moved_past(
        &self,
        conn: &mut AsyncPgConnection,
        toast: &str,
        end: u64,
        hashes: &[Vec<u8>],
    ) -> Result<bool, StoreError> {
        #[derive(QueryableByName)]
        struct Res {
            #[diesel(sql_type = Bool)]
            res: bool,
        }

        let res = sql_query(format!(
            "select exists(select 1 from {toast} t join {CHUNKS_TABLE} c on c.chunk_id = t.chunk_id
                            where t.ctid >= '({end},0)'::tid and c.hash = any($1)) as res"
        ))
        .bind::<Array<Bytea>, _>(hashes)
        .get_result::<Res>(conn)
        .await?;
        Ok(res.res)
    }

    async fn run_locked(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
        self.check_progress_table(conn).await?;
        self.check_owner(conn).await?;
        if !self.storage.has_zstd_column(conn).await? {
            if req.compression == BlockCompression::None {
                reporter.message(&format!("{} has no compressed blocks", self.blocks));
                return Ok(CompressBlocksProgress {
                    last_block: -1,
                    ..Default::default()
                });
            }
            self.add_zstd_column(conn, reporter).await?;
        }

        let mut state = self.start(conn, req.compression, reporter).await?;
        state.vacuum_every = self.vacuum_every(conn, req).await?;
        state.counts_dead_rows = self.counts_dead_rows(conn, reporter).await?;
        state.max_wal_backlog = req.max_wal_backlog;
        let mut pace = Pace::new(req.max_wal_rate);
        if state.progress.next_block <= state.progress.last_block {
            self.rewrite_all(conn, req, reporter, &mut state, &mut pace)
                .await?;
        }

        // The last blocks might have been deleted while we were working
        if state.progress.next_block <= state.progress.last_block {
            state.progress.next_block = state.progress.last_block + 1;
            sql_query(format!(
                "update {} set next_block = $1 where namespace = $2",
                self.progress
            ))
            .bind::<BigInt, _>(state.progress.next_block)
            .bind::<Text, _>(&self.nsp)
            .execute(conn)
            .await?;
            reporter.progress(&state.progress);
        }

        self.retry(conn, req, reporter, &mut state, &mut pace)
            .await?;
        // Make the space of the last blocks we rewrote available, too. Stopping
        // now would not keep the table from growing
        if state.since_vacuum > 0 {
            let held = self
                .vacuum(conn, reporter, &mut pace, &mut state, false)
                .await?;
            self.save_since_vacuum(conn, &state).await?;
            if let Some(held) = held {
                reporter.message(&format!(
                    "{held}; their space is reused once that is resolved and VACUUM runs again"
                ));
            }
        }
        // The last report of our progress came before the last batches and
        // VACUUM wrote their WAL
        self.meter_wal(conn, &mut pace, &mut state).await?;
        reporter.message(&format!(
            "the server wrote {} MB of WAL during the run",
            state.progress.wal_bytes / MB
        ));
        Self::left_as_they_were(state.progress)
    }

    /// Fail if blocks were left as they were, since they are not stored the
    /// way we were asked to
    fn left_as_they_were(
        progress: CompressBlocksProgress,
    ) -> Result<CompressBlocksProgress, StoreError> {
        let CompressBlocksProgress {
            failed, skipped, ..
        } = progress;
        if failed + skipped == 0 {
            return Ok(progress);
        }
        let mut why = Vec::new();
        if failed > 0 {
            why.push(format!(
                "{failed} could not be converted, as the messages above say"
            ));
        }
        if skipped > 0 {
            why.push(format!(
                "{skipped} were locked or changed each time we tried"
            ));
        }
        let count = match failed + skipped {
            1 => "1 block as it was".to_string(),
            n => format!("{n} blocks as they were"),
        };
        Err(anyhow!(
            "left {count}: {}; running the command again tries them again",
            why.join(" and ")
        )
        .into())
    }

    /// Only the owner can run VACUUM on the table, and VACUUM silently skips
    /// tables that the user may not vacuum
    async fn check_owner(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        let owner = text(
            conn,
            format!(
                "select case when r.rolsuper or pg_has_role(current_user, c.relowner, 'USAGE')
                             then '' else pg_get_userbyid(c.relowner)::text end as res
                   from pg_class c, pg_roles r
                  where c.oid = '{}'::regclass and r.rolname = current_user",
                self.blocks
            ),
        )
        .await?;
        if owner.is_empty() {
            Ok(())
        } else {
            Err(anyhow!(
                "can not compress {}: only its owner {owner} can run VACUUM on it",
                self.blocks
            )
            .into())
        }
    }

    /// How many bytes of blocks to rewrite between two runs of VACUUM
    async fn vacuum_every(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
    ) -> Result<u64, StoreError> {
        if let Some(bytes) = req.vacuum_every {
            return Ok(bytes.max(1));
        }
        Ok(default_vacuum_every(self.toast_index_size(conn).await?))
    }

    async fn vacuum_if_due(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pace: &mut Pace,
        state: &mut State,
    ) -> Result<(), StoreError> {
        if state.since_vacuum < state.vacuum_every {
            return Ok(());
        }
        let held = self.vacuum(conn, reporter, pace, state, false).await?;
        self.save_since_vacuum(conn, state).await?;
        match held {
            None => Ok(()),
            Some(held) => Err(anyhow!(
                "{held}. Stopped so that the table does not keep growing; every batch written \
                 so far is saved, and running the command again once that is resolved \
                 continues from where it stopped"
            )
            .into()),
        }
    }

    /// Run VACUUM on the blocks table so that later writes reuse the space
    /// that rewritten blocks took up, truncating its files if `truncate` is
    /// set. Return what to look for if something holds back its cleanup
    async fn vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pace: &mut Pace,
        state: &mut State,
        truncate: bool,
    ) -> Result<Option<String>, StoreError> {
        loop {
            self.wait_for_cleanup(conn, reporter, state).await?;
            reporter.reached(CompressBlocksStep::Vacuum).await?;
            let before = if state.counts_dead_rows {
                // Count the rows we made dead before VACUUM counts what it left
                sql_query("select pg_stat_force_next_flush()")
                    .execute(conn)
                    .await?;
                Some(self.row_stats(conn).await?)
            } else {
                None
            };

            let start = Instant::now();
            let gave_way = self
                .try_vacuum(conn, reporter, truncate, state.max_wal_backlog)
                .await?;
            let Some(gave_way) = gave_way else {
                reporter.message(&format!(
                    "ran VACUUM on {} in {}s",
                    self.blocks,
                    start.elapsed().as_secs()
                ));
                let held = match before {
                    Some(before) => {
                        self.held_back(conn, &before, state.rows_since_vacuum)
                            .await?
                    }
                    None => None,
                };
                // What VACUUM could not clean up still counts, so that the
                // next run starts with a VACUUM
                if held.is_none() {
                    state.since_vacuum = 0;
                    state.rows_since_vacuum = 0;
                    state.first_write = None;
                }
                self.pause_for_wal(conn, pace, state).await?;
                return Ok(held);
            };

            match gave_way {
                GaveWay::Waiters(waiters) => {
                    reporter.paused(&CompressBlocksPause::VacuumGaveWay {
                        table: self.blocks.clone(),
                        waiters,
                    })?;
                    while !self.lock_waiters(conn, 0).await?.is_empty() {
                        tokio::time::sleep(VACUUM_WATCH_INTERVAL).await;
                    }
                    tokio::time::sleep(VACUUM_RETRY_INTERVAL).await;
                }
                GaveWay::WalBacklog(holders) => {
                    reporter.paused(&CompressBlocksPause::WalBacklog(holders))?;
                    tokio::time::sleep(PAUSE_INTERVAL).await;
                    self.wait_for_wal(conn, reporter, state.max_wal_backlog)
                        .await?;
                }
            }
        }
    }

    /// Run VACUUM, cancelling it once anybody waited `MAX_LOCK_WAIT` for a lock or
    /// slots or the archiver hold more than `max_wal_backlog` of WAL; return why.
    /// Its connection leaves the pool, so a stopped VACUUM never holds it up later
    async fn try_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        truncate: bool,
        max_wal_backlog: u64,
    ) -> Result<Option<GaveWay>, StoreError> {
        let mut vacuum_conn = self.pool.get_permitted().await?.detach();
        let pid = sql_query("select pg_backend_pid()::int8 as number")
            .get_result::<Number>(&mut vacuum_conn)
            .await?
            .number
            .ok_or_else(|| anyhow!("could not read the process id of our VACUUM"))?
            as i32;
        vacuum_conn
            .batch_execute(&format!(
                "set maintenance_work_mem = '{VACUUM_MEMORY}';
                 set vacuum_cost_delay = {VACUUM_COST_DELAY_MS};
                 set statement_timeout = 0"
            ))
            .await?;
        #[cfg(debug_assertions)]
        if let Some(role) = &self.role {
            vacuum_conn
                .batch_execute(&format!("set role \"{role}\""))
                .await?;
        }
        // If we die without cancelling it, the server stops our VACUUM once
        // it notices that we are gone. Not every platform can notice
        let check = format!(
            "set client_connection_check_interval = {}",
            CLIENT_CHECK_INTERVAL.as_millis()
        );
        if let Err(e) = vacuum_conn.batch_execute(&check).await {
            reporter.message(&format!(
                "the server can not stop our VACUUM by itself if this process dies, since \
                 setting client_connection_check_interval failed: {e}"
            ));
        }

        let vacuum = format!(
            "{VACUUM_MARKER} vacuum (index_cleanup on, truncate {}) {}",
            if truncate { "on" } else { "off" },
            self.blocks
        );
        /// How watching our VACUUM ended
        enum Watched {
            Finished(Result<(), diesel::result::Error>),
            GiveWay(GaveWay),
            Failed(StoreError),
        }

        self.vacuum_pid.store(pid, Ordering::SeqCst);
        let vacuum = vacuum_conn.batch_execute(&vacuum);
        tokio::pin!(vacuum);
        let mut waiting_since: HashMap<i32, Instant> = HashMap::new();
        let watched = loop {
            tokio::select! {
                res = &mut vacuum => break Watched::Finished(res),
                _ = tokio::time::sleep(VACUUM_WATCH_INTERVAL) => {
                    let watch = self.watch_vacuum(
                        conn,
                        reporter,
                        pid,
                        &mut waiting_since,
                        max_wal_backlog,
                    );
                    match watch.await {
                        Ok(None) => {}
                        Ok(Some(gave_way)) => break Watched::GiveWay(gave_way),
                        Err(e) => break Watched::Failed(e),
                    }
                }
            }
        };
        let res = match watched {
            Watched::Finished(res) => res.map(|()| None).map_err(StoreError::from),
            Watched::GiveWay(gave_way) => {
                let cancelled = self.cancel_vacuum(conn, pid).await;
                let ended = tokio::time::timeout(CANCEL_WAIT, &mut vacuum).await;
                match (cancelled, ended) {
                    // Our VACUUM finished before the cancel reached it
                    (Ok(()), Ok(Ok(()))) => Ok(None),
                    (Ok(()), Ok(Err(_))) => Ok(Some(gave_way)),
                    (Err(e), _) => Err(e),
                    (Ok(()), Err(_)) => Err(anyhow!(
                        "our VACUUM did not stop within {}s of cancelling it",
                        CANCEL_WAIT.as_secs()
                    )
                    .into()),
                }
            }
            // Never leave our VACUUM running when we stop watching it
            Watched::Failed(e) => {
                let cancelled = self.cancel_vacuum(conn, pid).await;
                let ended = tokio::time::timeout(CANCEL_WAIT, &mut vacuum).await;
                match (cancelled, ended) {
                    (Ok(()), Ok(_)) => Err(e),
                    (Err(cancel), _) => {
                        Err(anyhow!("{e:#}; cancelling our VACUUM failed, too: {cancel:#}").into())
                    }
                    (Ok(()), Err(_)) => Err(anyhow!(
                        "{e:#}; our VACUUM did not stop within {}s of cancelling it",
                        CANCEL_WAIT.as_secs()
                    )
                    .into()),
                }
            }
        };
        self.vacuum_pid.store(0, Ordering::SeqCst);
        res
    }

    /// Check whether our VACUUM, running as `pid`, needs to give way, and
    /// return why if it does
    async fn watch_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pid: i32,
        waiting_since: &mut HashMap<i32, Instant>,
        max_wal_backlog: u64,
    ) -> Result<Option<GaveWay>, StoreError> {
        reporter.reached(CompressBlocksStep::VacuumRunning).await?;
        let waiters = self.lock_waiters(conn, pid).await?;
        let now = Instant::now();
        waiting_since.retain(|pid, _| waiters.iter().any(|w| w.pid == *pid));
        let mut waited = false;
        for waiter in &waiters {
            let since = *waiting_since.entry(waiter.pid).or_insert(now);
            waited |= now.duration_since(since) >= MAX_LOCK_WAIT;
        }
        if waited {
            let waiters = waiters.into_iter().map(|w| w.what).collect();
            return Ok(Some(GaveWay::Waiters(waiters)));
        }
        let holders = self.wal_backlog(conn, max_wal_backlog).await?;
        Ok((!holders.is_empty()).then_some(GaveWay::WalBacklog(holders)))
    }

    /// The sessions other than `vacuum_pid` that wait for a lock on the
    /// blocks table or its TOAST table
    async fn lock_waiters(
        &self,
        conn: &mut AsyncPgConnection,
        vacuum_pid: i32,
    ) -> Result<Vec<Waiter>, StoreError> {
        let waiters = sql_query(format!(
            "select l.pid,
                    format('session %s (user %s, application %s) waiting for %s',
                           l.pid, coalesce(a.usename::text, '?'),
                           coalesce(a.application_name, '?'), l.mode) as what
               from pg_locks l left join pg_stat_activity a on a.pid = l.pid
              where l.locktype = 'relation' and not l.granted
                and l.database = (select oid from pg_database where datname = current_database())
                and l.relation in (select oid from pg_class where oid = '{blocks}'::regclass
                                   union all
                                   select reltoastrelid from pg_class
                                    where oid = '{blocks}'::regclass)
                and l.pid <> $1 and l.pid <> pg_backend_pid()
              order by l.pid",
            blocks = self.blocks
        ))
        .bind::<Integer, _>(vacuum_pid)
        .load::<Waiter>(conn)
        .await?;
        Ok(waiters)
    }

    /// Cancel our VACUUM, running as `pid`. If that fails on `conn`, which
    /// may be what failed in the first place, try again on a new connection
    async fn cancel_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        pid: i32,
    ) -> Result<(), StoreError> {
        match Self::cancel_backend(conn, pid).await {
            Ok(()) => Ok(()),
            Err(e) => {
                let mut fresh = self.pool.get_permitted().await.map_err(|e2| {
                    anyhow!("{e:#}; getting another connection to cancel it failed: {e2:#}")
                })?;
                Self::cancel_backend(&mut fresh, pid).await
            }
        }
    }

    async fn cancel_backend<C>(conn: &mut C, pid: i32) -> Result<(), StoreError>
    where
        C: diesel_async::AsyncConnection<Backend = diesel::pg::Pg> + Send,
    {
        sql_query(format!(
            "select pg_cancel_backend(pid) from pg_stat_activity
              where pid = $1 and state = 'active' and query like '{VACUUM_MARKER}%'"
        ))
        .bind::<Integer, _>(pid)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Cancel our VACUUM if one runs, for when the work that watched it was
    /// dropped, and wait until it has stopped
    async fn cancel_dropped_vacuum(&self) -> Result<(), StoreError> {
        let pid = self.vacuum_pid.swap(0, Ordering::SeqCst);
        if pid == 0 {
            return Ok(());
        }
        let mut conn = self.pool.get_permitted().await?;
        Self::cancel_backend(&mut conn, pid).await?;
        let start = Instant::now();
        let running = format!(
            "select count(*) > 0 as running from pg_stat_activity
              where pid = $1 and query like '{VACUUM_MARKER}%'"
        );
        while sql_query(&running)
            .bind::<Integer, _>(pid)
            .get_result::<Running>(&mut conn)
            .await?
            .running
        {
            if start.elapsed() > CANCEL_WAIT {
                return Err(anyhow!(
                    "our VACUUM (process {pid}) did not stop within {}s of cancelling it",
                    CANCEL_WAIT.as_secs()
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// Add the column for compressed blocks. A node might hold a lock that
    /// keeps us from doing that for a moment, so try a few times
    async fn add_zstd_column(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
        let mut attempt = 1;
        while let Err(e) = self.storage.add_zstd_column(conn).await {
            if attempt >= COLUMN_ATTEMPTS {
                return Err(anyhow!(
                    "could not add the column {ZSTD} to {} in {attempt} attempts: {e:#}",
                    self.blocks
                )
                .into());
            }
            reporter.paused(&CompressBlocksPause::NoColumn {
                table: self.blocks.clone(),
                error: format!("{e:#}"),
            })?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
            attempt += 1;
        }
        reporter.message(&format!("{} has the column {ZSTD}", self.blocks));
        Ok(())
    }

    /// Return the progress of the run to continue, or of a new run
    async fn start(
        &self,
        conn: &mut AsyncPgConnection,
        compression: BlockCompression,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<State, StoreError> {
        let earlier = self.load(conn).await?;
        // A run in place of one that stopped still has to VACUUM after what
        // that one rewrote
        let (since_vacuum, rows_since_vacuum) = earlier.as_ref().map_or((0, 0), |state| {
            (state.since_vacuum, state.rows_since_vacuum)
        });
        if let Some(state) = earlier
            && state.progress.compression == compression
            && Self::is_unfinished(&state)
        {
            reporter.message(&format!(
                "continuing the earlier run at block {}",
                state.progress.next_block
            ));
            return Ok(state);
        }

        conn.transaction::<_, StoreError, _>(async |conn| {
            sql_query(format!(
                "delete from {} where namespace = $1",
                self.progress
            ))
            .bind::<Text, _>(&self.nsp)
            .execute(conn)
            .await?;
            sql_query(format!(
                "insert into {}(namespace, next_block, last_block, compression,
                                since_vacuum, rows_since_vacuum)
                 select $2, coalesce(min(number), 0), coalesce(max(number), -1), $1, $3, $4
                   from {}",
                self.progress, self.blocks
            ))
            .bind::<Text, _>(compression.to_string())
            .bind::<Text, _>(&self.nsp)
            .bind::<BigInt, _>(since_vacuum as i64)
            .bind::<BigInt, _>(rows_since_vacuum as i64)
            .execute(conn)
            .await?;
            Ok(())
        })
        .await?;
        self.load(conn)
            .await?
            .ok_or_else(|| anyhow!("{} has no row for {}", self.progress, self.nsp).into())
    }

    async fn load(&self, conn: &mut AsyncPgConnection) -> Result<Option<State>, StoreError> {
        let row = sql_query(format!(
            "select next_block, last_block, compression, retry, skipped, failed,
                    since_vacuum, rows_since_vacuum
               from {} where namespace = $1",
            self.progress
        ))
        .bind::<Text, _>(&self.nsp)
        .load::<ProgressRow>(conn)
        .await?
        .into_iter()
        .next();
        let Some(row) = row else {
            return Ok(None);
        };
        let progress = CompressBlocksProgress {
            compression: row.compression.parse()?,
            next_block: row.next_block,
            last_block: row.last_block,
            retry: row.retry.len(),
            skipped: row.skipped as usize,
            failed: row.failed as usize,
            ..Default::default()
        };
        Ok(Some(State {
            progress,
            retry: row.retry,
            vacuum_every: DEFAULT_VACUUM_EVERY,
            since_vacuum: row.since_vacuum as u64,
            rows_since_vacuum: row.rows_since_vacuum as u64,
            counts_dead_rows: false,
            first_write: None,
            max_wal_backlog: u64::MAX,
        }))
    }

    /// Where the server's WAL ends. `pg_current_wal_lsn()` leaves out WAL
    /// not yet written to disk, such as that of a VACUUM, which can wait for
    /// the next round of the WAL writer
    async fn wal_lsn(&self, conn: &mut AsyncPgConnection) -> Result<u64, StoreError> {
        let lsn = number(
            conn,
            "select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '0/0')::int8 as number"
                .to_string(),
        )
        .await?;
        Ok(lsn.unwrap_or(0) as u64)
    }

    /// Wait until nothing keeps us from writing more
    async fn wait_until_clear(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        state: &State,
    ) -> Result<(), StoreError> {
        self.wait_for_replicas(conn, reporter).await?;
        self.wait_for_wal(conn, reporter, state.max_wal_backlog)
            .await
    }

    /// Whether VACUUM counts the dead rows it could not remove as it ends,
    /// which Postgres does from version 15 on while it tracks table statistics
    async fn counts_dead_rows(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<bool, StoreError> {
        let counts = is_true(
            conn,
            "select current_setting('server_version_num')::int >= 150000
                    and current_setting('track_counts')::bool as res"
                .to_string(),
        )
        .await?;
        if !counts {
            reporter.message(&format!(
                "can not tell whether something holds back the cleanup of {}, which needs \
                 Postgres 15 or later with track_counts on; watch its size while this runs",
                self.blocks
            ));
        }
        Ok(counts)
    }

    /// If the VACUUM that just ended left more dead rows than the `rewritten`
    /// rows we made dead since the VACUUM before, something holds back its
    /// cleanup; say what to look for
    async fn held_back(
        &self,
        conn: &mut AsyncPgConnection,
        before: &RowStats,
        rewritten: u64,
    ) -> Result<Option<String>, StoreError> {
        let after = self.row_stats(conn).await?;
        // Others' counts can reach the server after VACUUM counted what it
        // left, so leave out the rows they changed since it started
        let others = after.changed.saturating_sub(before.changed).max(0);
        let left = after.dead.saturating_sub(others).max(0) as u64;
        if left <= rewritten {
            return Ok(None);
        }
        Ok(Some(format!(
            "VACUUM could not remove {left} dead rows from {}, more than the {rewritten} blocks \
             we rewrote since the VACUUM before, so something holds back its cleanup: a \
             long-running transaction (see backend_xmin in pg_stat_activity), a replication \
             slot (pg_replication_slots), a prepared transaction (pg_prepared_xacts) or a \
             replica with hot_standby_feedback",
            self.blocks
        )))
    }

    /// What the statistics say about the rows of the blocks table
    async fn row_stats(&self, conn: &mut AsyncPgConnection) -> Result<RowStats, StoreError> {
        let stats = sql_query(format!(
            "select coalesce(n_tup_upd + n_tup_del, 0)::int8 as changed,
                    coalesce(n_dead_tup, 0)::int8 as dead
               from pg_stat_all_tables where relid = '{}'::regclass",
            self.blocks
        ))
        .get_result::<RowStats>(conn)
        .await?;
        Ok(stats)
    }

    /// Wait while replication slots or the WAL archiver hold back more than
    /// `max_backlog` bytes of WAL, or the archiver fails
    async fn wait_for_wal(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        max_backlog: u64,
    ) -> Result<(), StoreError> {
        loop {
            let holders = self.wal_backlog(conn, max_backlog).await?;
            if holders.is_empty() {
                return Ok(());
            }
            reporter.paused(&CompressBlocksPause::WalBacklog(holders))?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
        }
    }

    async fn wal_backlog(
        &self,
        conn: &mut AsyncPgConnection,
        max_backlog: u64,
    ) -> Result<Vec<String>, StoreError> {
        #[derive(QueryableByName)]
        struct Slot {
            #[diesel(sql_type = Text)]
            name: String,
            #[diesel(sql_type = BigInt)]
            bytes: i64,
        }

        let max_backlog = max_backlog.min(i64::MAX as u64) as i64;
        let mut holders: Vec<_> = sql_query(
            "select slot_name::text as name,
                    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::int8 as bytes
               from pg_replication_slots
              where restart_lsn is not null
                and pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) > $1
              order by 2 desc",
        )
        .bind::<BigInt, _>(max_backlog)
        .load::<Slot>(conn)
        .await?
        .into_iter()
        .map(|slot| {
            format!(
                "replication slot {} holds {} MB of WAL",
                slot.name,
                slot.bytes as u64 / MB
            )
        })
        .collect();

        let archiver: Archiver = sql_query(
            "select current_setting('archive_mode') <> 'off' as archiving,
                    last_archived_wal, last_failed_wal,
                    coalesce(last_failed_time > coalesce(last_archived_time, '-infinity'), false)
                      as failing,
                    pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::int8 as lsn,
                    pg_size_bytes(current_setting('wal_segment_size'))::int8 as segment_size
               from pg_stat_archiver",
        )
        .get_result(conn)
        .await?;
        holders.extend(archiver.holders(max_backlog as u64));
        Ok(holders)
    }

    /// Wait until VACUUM can clean up after our writes since the last VACUUM,
    /// which it can only do once nothing that started before them still needs
    /// the rows they replaced
    async fn wait_for_cleanup(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        state: &State,
    ) -> Result<(), StoreError> {
        let Some(xid) = &state.first_write else {
            return Ok(());
        };
        loop {
            let (holders, hidden_from) = self.cleanup_holders(conn, xid).await?;
            if holders.is_empty() {
                return Ok(());
            }
            reporter.paused(&CompressBlocksPause::CleanupHeldBack {
                table: self.blocks.clone(),
                holders,
                hidden_from,
            })?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
        }
    }

    /// What keeps VACUUM from cleaning up after the transaction `xid`, other than our
    /// sessions, VACUUMs, which hold nothing back, and autovacuum, whose ANALYZE is
    /// short; and the role we run as, if it may not see all about those sessions
    async fn cleanup_holders(
        &self,
        conn: &mut AsyncPgConnection,
        xid: &str,
    ) -> Result<(Vec<String>, Option<String>), StoreError> {
        #[derive(QueryableByName)]
        struct Holder {
            #[diesel(sql_type = Text)]
            what: String,
            #[diesel(sql_type = Nullable<Text>)]
            hidden_from: Option<String>,
        }

        let workers: Vec<i32> = self.worker_sessions().iter().map(|s| s.pid).collect();
        // Every user can see `backend_xmin`, `usesysid` and the progress of a
        // VACUUM, but not the type of a backend whose stats they may not see. The
        // catalog horizon of logical slots does not matter for the blocks table
        let holders = sql_query(
            "with ours as (select age($1::xid) as age),
                  db as (select oid from pg_database where datname = current_database())
             select format('session %s (user %s, application %s, state %s, \
                            transaction started %s)',
                           a.pid, coalesce(a.usename::text, '?'),
                           coalesce(a.application_name, '?'), coalesce(a.state, '?'),
                           coalesce(a.xact_start::text, '?')) as what,
                    case when not (pg_has_role(a.usesysid, 'USAGE')
                                   or pg_has_role('pg_read_all_stats', 'USAGE'))
                         then quote_ident(current_user) end as hidden_from
               from pg_stat_activity a, ours
              where a.pid <> pg_backend_pid() and a.pid <> $2 and a.pid <> all($3)
                and (a.datid = (select oid from db) or a.datid is null)
                and a.pid not in (select pid from pg_stat_progress_vacuum)
                and a.usesysid is not null
                and greatest(age(a.backend_xmin), age(a.backend_xid)) >= ours.age
             union all
             select format('replication slot %s', s.slot_name), null
               from pg_replication_slots s, ours
              where age(s.xmin) >= ours.age
             union all
             select format('prepared transaction %s (owner %s, prepared %s)',
                           p.gid, p.owner, p.prepared), null
               from pg_prepared_xacts p, ours
              where p.database = current_database() and age(p.transaction) >= ours.age",
        )
        .bind::<Text, _>(xid)
        .bind::<Integer, _>(AtomicI32::load(&self.vacuum_pid, Ordering::SeqCst))
        .bind::<Array<Integer>, _>(workers)
        .load::<Holder>(conn)
        .await?;
        let hidden_from = holders.iter().find_map(|holder| holder.hidden_from.clone());
        Ok((
            holders.into_iter().map(|holder| holder.what).collect(),
            hidden_from,
        ))
    }

    async fn wait_for_replicas(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
        // Without the privilege to see them, the lag of replicas reads as 0
        let hidden = number(
            conn,
            "select count(*)::int8 as number from pg_stat_replication where state is null"
                .to_string(),
        )
        .await?;
        if hidden.unwrap_or(0) > 0 {
            let user = text(conn, "select current_user::text as res".to_string()).await?;
            return Err(anyhow!(
                "can not see whether replicas keep up since {user} may not see their state; \
                 grant pg_read_all_stats or pg_monitor to {user}"
            )
            .into());
        }
        let mut lag = catalog::replication_lag(conn).await?;
        if lag > copy::MAX_REPLICATION_LAG {
            while lag > copy::ACCEPTABLE_REPLICATION_LAG {
                reporter.paused(&CompressBlocksPause::ReplicaLag(lag))?;
                tokio::time::sleep(copy::REPLICATION_SLEEP).await;
                lag = catalog::replication_lag(conn).await?;
            }
        }
        Ok(())
    }

    /// Make sure the pool has every connection the run needs. With fewer, getting
    /// one waits without end for a permit, and then fails once it waited longer than
    /// GRAPH_STORE_CONNECTION_TIMEOUT for a connection, which marks the pool unavailable
    fn check_pool(&self, jobs: usize) -> Result<(), StoreError> {
        let needed = CompressBlocksRequest::connections_for(jobs);
        let size = self.pool.max_size()?;
        if size >= needed {
            return Ok(());
        }
        Err(anyhow!(
            "running {jobs} jobs needs {needed} connections, but the connection pool for {} \
             has only {size}; raise graphman's --pool-size to {needed} or more, or, with \
             --pool-size 0, the pool_size of its shard in the configuration",
            self.blocks
        )
        .into())
    }

    fn worker_sessions(&self) -> MutexGuard<'_, Vec<Session>> {
        self.workers.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Rewrite the blocks from where the run stands, in batches that
    /// `req.jobs` workers write at once, each on a connection of its own. The
    /// progress we save never passes a batch that has not been written
    async fn rewrite_all(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
        state: &mut State,
        pace: &mut Pace,
    ) -> Result<(), StoreError> {
        let workers = match self.open_workers(conn, req.jobs.max(1), reporter).await {
            Ok(workers) => workers,
            Err(e) => {
                self.worker_sessions().clear();
                return Err(e);
            }
        };
        let (events, received) = mpsc::unbounded_channel();
        let mut jobs = Vec::new();
        let mut runs = Vec::new();
        for (worker, worker_conn) in workers.into_iter().enumerate() {
            let (job, next_job) = mpsc::channel(1);
            jobs.push(job);
            runs.push(self.work(
                worker,
                worker_conn,
                next_job,
                events.clone(),
                req.compression,
                state.counts_dead_rows,
            ));
        }
        drop(events);
        let handed_out = self.hand_out(conn, reporter, state, pace, jobs, received);
        let (res, _) = join(handed_out, join_all(runs)).await;
        self.worker_sessions().clear();
        res
    }

    /// Open a connection for each of `jobs` workers that acts like `conn`: it
    /// runs as the same role and waits as briefly for locks, and the server
    /// stops what it does once we are gone
    async fn open_workers(
        &self,
        conn: &mut AsyncPgConnection,
        jobs: usize,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<Vec<CloseOnDrop>, StoreError> {
        let role = text(
            conn,
            "select case when current_user = session_user then ''
                         else current_user::text end as res"
                .to_string(),
        )
        .await?;
        let mut setup = format!("set lock_timeout = {}", LOCK_TIMEOUT.as_millis());
        if !role.is_empty() {
            setup.push_str(&format!("; set role \"{role}\""));
        }
        let check = format!(
            "set client_connection_check_interval = {}",
            CLIENT_CHECK_INTERVAL.as_millis()
        );
        let mut check_failed = None;
        let mut workers = Vec::with_capacity(jobs);
        for _ in 0..jobs {
            let mut worker = CloseOnDrop(Some(self.pool.get_permitted().await?));
            // Look before switching roles, since a role may not see when a session
            // of the user it switched from started
            let session = sql_query(
                "select pid, (extract(epoch from backend_start) * 1000000)::int8 as started
                   from pg_stat_activity where pid = pg_backend_pid()",
            )
            .get_result::<Session>(worker.get())
            .await?;
            worker.get().batch_execute(&setup).await?;
            if let Err(e) = worker.get().batch_execute(&check).await {
                check_failed = Some(e);
            }
            self.worker_sessions().push(session);
            workers.push(worker);
        }
        if let Some(e) = check_failed {
            reporter.message(&format!(
                "the server can not stop our workers by itself if this process dies, since \
                 setting client_connection_check_interval failed: {e}"
            ));
        }
        Ok(workers)
    }

    /// Write the batches that `jobs` hands us on `conn` until there are no
    /// more, and tell the run about each through `events`
    async fn work(
        &self,
        worker: usize,
        mut conn: CloseOnDrop,
        mut jobs: mpsc::Receiver<(i64, i64)>,
        events: mpsc::UnboundedSender<Event>,
        compression: BlockCompression,
        flush_stats: bool,
    ) {
        let mut reporter = WorkerReporter {
            events: events.clone(),
            logger: self.logger.clone(),
        };
        while let Some((first, last)) = jobs.recv().await {
            let batch = Batch::Numbers { first, last };
            let mut res = self
                .rewrite(conn.get(), Pass::Run(compression), &mut reporter, &batch)
                .await;
            // VACUUM counts the dead rows it leaves as it ends, and by then
            // needs to know about every row we made dead
            if flush_stats && res.is_ok() {
                let flushed = sql_query("select pg_stat_force_next_flush()")
                    .execute(conn.get())
                    .await;
                if let Err(e) = flushed {
                    res = Err(e.into());
                }
            }
            if events.send(Event::Done { worker, first, res }).is_err() {
                break;
            }
        }
        // Our settings must not reach whoever would get the connection next
        conn.close();
    }

    /// Hand out batches in order of block number to the workers behind `jobs`,
    /// with no more batches past the saved progress than there are workers.
    /// Once VACUUM is due, wait for the batches handed out and then run it
    async fn hand_out(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        state: &mut State,
        pace: &mut Pace,
        jobs: Vec<mpsc::Sender<(i64, i64)>>,
        mut events: mpsc::UnboundedReceiver<Event>,
    ) -> Result<(), StoreError> {
        let mut idle: Vec<usize> = (0..jobs.len()).rev().collect();
        let mut batches = Batches::default();
        let mut next = state.progress.next_block;
        let mut more = true;
        let mut error = None;
        loop {
            while more
                && error.is_none()
                && batches.len() < jobs.len()
                && state.since_vacuum < state.vacuum_every
                && let Some(&worker) = idle.last()
            {
                self.wait_until_clear(conn, reporter, state).await?;
                self.pause_for_wal(conn, pace, state).await?;
                let size = pace.batch_size();
                let to = state.progress.last_block;
                let Some((first, last)) = self.next_batch(conn, next, to, size).await? else {
                    more = false;
                    break;
                };
                jobs[worker]
                    .send((first, last))
                    .await
                    .map_err(|_| anyhow!("worker {worker} stopped"))?;
                idle.pop();
                batches.running.insert(first, (last, size));
                next = last + 1;
            }
            if idle.len() == jobs.len() {
                if let Some(e) = error {
                    return Err(e);
                }
                if state.since_vacuum >= state.vacuum_every {
                    self.vacuum_if_due(conn, reporter, pace, state).await?;
                    continue;
                }
                return Ok(());
            }

            let event = events
                .recv()
                .await
                .ok_or_else(|| anyhow!("every worker stopped while it wrote a batch"))?;
            match event {
                Event::Message(msg) => reporter.message(&msg),
                Event::Step(step, seen) => {
                    // A worker that stopped waiting has no use for the answer
                    let _ = seen.send(reporter.reached(step).await);
                }
                Event::Done { worker, first, res } => {
                    idle.push(worker);
                    let Some((_, size)) = batches.running.remove(&first) else {
                        return Err(
                            anyhow!("worker {worker} wrote a batch it was not given").into()
                        );
                    };
                    match res {
                        Ok(done) => {
                            pace.adapt(size, done.elapsed);
                            state.wrote(&done);
                            batches.written.insert(first, done);
                        }
                        Err(e) => {
                            batches.failed = Some(batches.failed.map_or(first, |f| f.min(first)));
                            // Only the first error ends the run, so say what the
                            // others were
                            match &error {
                                None => error = Some(e),
                                Some(_) => reporter.message(&format!(
                                    "writing the batch from block {first} on failed, too: {e}"
                                )),
                            }
                        }
                    }
                    self.save(conn, reporter, state, &mut batches, next).await?;
                }
            }
        }
    }

    /// Save the progress of the batches written before the first that still
    /// runs or failed, with the blocks they need to try again
    async fn save(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        state: &mut State,
        batches: &mut Batches,
        next: i64,
    ) -> Result<(), StoreError> {
        let up_to = batches.written_up_to(next);
        if up_to <= state.progress.next_block {
            reporter.progress(&state.progress);
            return Ok(());
        }
        let mut failed = 0;
        for done in batches.take_before(up_to) {
            state.retry.extend(done.retry);
            failed += done.failed;
        }
        state.progress.next_block = up_to;
        state.progress.retry = state.retry.len();
        state.progress.failed += failed;
        self.save_progress(conn, state, failed).await?;
        reporter.progress(&state.progress);
        reporter
            .reached(CompressBlocksStep::Written { next_block: up_to })
            .await
    }

    /// Save how far the run got, which blocks it needs to try again and how
    /// much it rewrote since the last VACUUM, and count `failed` more blocks
    /// that could not be converted
    async fn save_progress(
        &self,
        conn: &mut AsyncPgConnection,
        state: &State,
        failed: usize,
    ) -> Result<(), StoreError> {
        sql_query(format!(
            "update {} set next_block = $1, retry = $2, failed = failed + $3,
                    since_vacuum = $5, rows_since_vacuum = $6
              where namespace = $4",
            self.progress
        ))
        .bind::<BigInt, _>(state.progress.next_block)
        .bind::<Array<Bytea>, _>(&state.retry)
        .bind::<BigInt, _>(failed as i64)
        .bind::<Text, _>(&self.nsp)
        .bind::<BigInt, _>(state.since_vacuum as i64)
        .bind::<BigInt, _>(state.rows_since_vacuum as i64)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Save how much the run rewrote since the last VACUUM, so that running
    /// the command again after a stop still runs VACUUM in time
    async fn save_since_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        state: &State,
    ) -> Result<(), StoreError> {
        sql_query(format!(
            "update {} set since_vacuum = $1, rows_since_vacuum = $2 where namespace = $3",
            self.progress
        ))
        .bind::<BigInt, _>(state.since_vacuum as i64)
        .bind::<BigInt, _>(state.rows_since_vacuum as i64)
        .bind::<Text, _>(&self.nsp)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Pause as long as it takes to keep the server's WAL within our limit,
    /// and count the WAL it wrote since we last looked
    async fn pause_for_wal(
        &self,
        conn: &mut AsyncPgConnection,
        pace: &mut Pace,
        state: &mut State,
    ) -> Result<(), StoreError> {
        let pause = self.meter_wal(conn, pace, state).await?;
        tokio::time::sleep(pause).await;
        Ok(())
    }

    /// Count the WAL the server wrote since we last looked, and return how
    /// long to pause to keep it within our limit
    async fn meter_wal(
        &self,
        conn: &mut AsyncPgConnection,
        pace: &mut Pace,
        state: &mut State,
    ) -> Result<Duration, StoreError> {
        let lsn = self.wal_lsn(conn).await?;
        let (written, pause) = pace.wal(Instant::now(), lsn);
        state.progress.wal_bytes += written;
        Ok(pause)
    }

    /// Stop what our workers still do, for when the work that drove them was
    /// dropped, which closed their connections, and wait until their sessions
    /// have ended
    async fn cancel_dropped_workers(&self) -> Result<(), StoreError> {
        let sessions = std::mem::take(&mut *self.worker_sessions());
        if sessions.is_empty() {
            return Ok(());
        }
        let pids: Vec<i32> = sessions.iter().map(|s| s.pid).collect();
        let started: Vec<i64> = sessions.iter().map(|s| s.started).collect();
        let ours = "from pg_stat_activity a
                    join unnest($1::int4[], $2::int8[]) as w(pid, started)
                      on a.pid = w.pid
                     and (extract(epoch from a.backend_start) * 1000000)::int8 = w.started";
        let mut conn = self.pool.get_permitted().await?;
        sql_query(format!("select pg_cancel_backend(a.pid) {ours}"))
            .bind::<Array<Integer>, _>(&pids)
            .bind::<Array<BigInt>, _>(&started)
            .execute(&mut conn)
            .await?;
        let start = Instant::now();
        while sql_query(format!("select count(*) > 0 as running {ours}"))
            .bind::<Array<Integer>, _>(&pids)
            .bind::<Array<BigInt>, _>(&started)
            .get_result::<Running>(&mut conn)
            .await?
            .running
        {
            if start.elapsed() > CANCEL_WAIT {
                return Err(anyhow!(
                    "the sessions of our workers ({pids:?}) did not end within {}s of \
                     cancelling them",
                    CANCEL_WAIT.as_secs()
                )
                .into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Ok(())
    }

    /// The numbers of the first and last of the next `size` blocks from `from`
    /// to `to`, fewer if they take up more than `MAX_BATCH_BYTES`. Counting
    /// blocks rather than numbers keeps batches full where numbers are sparse
    async fn next_batch(
        &self,
        conn: &mut AsyncPgConnection,
        from: i64,
        to: i64,
        size: i64,
    ) -> Result<Option<(i64, i64)>, StoreError> {
        #[derive(QueryableByName)]
        struct Range {
            #[diesel(sql_type = Nullable<BigInt>)]
            first: Option<i64>,
            #[diesel(sql_type = Nullable<BigInt>)]
            last: Option<i64>,
        }

        let range = sql_query(format!(
            "select min(number) as first, max(number) as last
               from (select number,
                            sum(size) over (order by number
                                            rows between unbounded preceding
                                                     and 1 preceding) as before
                       from (select number,
                                    pg_column_size(data)
                                    + coalesce(pg_column_size({ZSTD}), 0) as size
                               from {} where number between $1 and $2
                              order by number limit $3) b) s
              where coalesce(before, 0) < $4",
            self.blocks
        ))
        .bind::<BigInt, _>(from)
        .bind::<BigInt, _>(to)
        .bind::<BigInt, _>(size)
        .bind::<BigInt, _>(MAX_BATCH_BYTES)
        .get_result::<Range>(conn)
        .await?;
        // A batch covers every block with the numbers in it
        Ok(range.first.zip(range.last))
    }

    /// Read the blocks in `batch` with what we need to rewrite them with
    /// `compression`
    async fn read(
        &self,
        conn: &mut AsyncPgConnection,
        batch: &Batch<'_>,
        pass: Pass,
    ) -> Result<Vec<BlockRow>, StoreError> {
        // Compressing a block replaces `data_zstd`, and we therefore only
        // need it to uncompress blocks or to move them
        let data_zstd = match pass {
            Pass::Run(BlockCompression::Zstd(_)) => "null::bytea",
            Pass::Run(BlockCompression::None) | Pass::Shrink(_) => ZSTD,
        };
        let select = format!(
            "select hash, number, xmin::text as xmin, data, {data_zstd} as data_zstd,
                    (pg_column_size(data) + coalesce(pg_column_size({ZSTD}), 0))::int8 as size
               from {}",
            self.blocks
        );
        let rows = match batch {
            Batch::Numbers { first, last } => {
                sql_query(format!("{select} where number between $1 and $2"))
                    .bind::<BigInt, _>(first)
                    .bind::<BigInt, _>(last)
                    .load::<BlockRow>(conn)
                    .await?
            }
            Batch::Hashes(hashes) => {
                sql_query(format!("{select} where hash = any($1)"))
                    .bind::<Array<Bytea>, _>(hashes)
                    .load::<BlockRow>(conn)
                    .await?
            }
        };
        Ok(rows)
    }

    /// Rewrite the blocks in `batch` with `compression`
    async fn rewrite(
        &self,
        conn: &mut AsyncPgConnection,
        pass: Pass,
        reporter: &mut dyn CompressBlocksReporter,
        batch: &Batch<'_>,
    ) -> Result<Done, StoreError> {
        let start = Instant::now();
        let rows = self.read(conn, batch, pass).await?;
        // A worker waits here until the run has time for it, which says
        // nothing about how big the next batch can be
        let mut waited = Duration::ZERO;
        if let Batch::Numbers { first, last } = batch {
            let asked = Instant::now();
            reporter
                .reached(CompressBlocksStep::Read {
                    first: *first,
                    last: *last,
                })
                .await?;
            waited = asked.elapsed();
        }
        if let Pass::Shrink(_) = pass {
            let asked = Instant::now();
            reporter
                .reached(CompressBlocksStep::Moving { blocks: rows.len() })
                .await?;
            waited += asked.elapsed();
        }
        let (rewrites, failed) = Self::plan(rows, pass, reporter).await?;
        let mut done = self.write(conn, rewrites, failed, pass).await?;
        done.elapsed = start.elapsed().saturating_sub(waited);
        Ok(done)
    }

    /// Work out how to rewrite `rows`. Compressing blocks can take a while,
    /// and we therefore do that on another thread
    async fn plan(
        rows: Vec<BlockRow>,
        pass: Pass,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(Vec<Rewrite>, usize), StoreError> {
        let (rewrites, problems) = graph::spawn_blocking_allow_panic(move || {
            let mut rewrites = Vec::new();
            let mut problems = Vec::new();
            for row in rows {
                let number = row.number;
                let rewrite = match pass {
                    Pass::Run(compression) => row.rewrite(compression),
                    Pass::Shrink(compression) => row.relocate(compression),
                };
                match rewrite {
                    Ok(Some(rewrite)) => rewrites.push(rewrite),
                    Ok(None) => {}
                    Err(e) => problems.push(format!("left block {number} as it was: {e:#}")),
                }
            }
            (rewrites, problems)
        })
        .await
        .map_err(|e| anyhow!("compressing blocks panicked: {e}"))?;
        for problem in &problems {
            reporter.message(problem);
        }
        Ok((rewrites, problems.len()))
    }

    /// Write `rewrites` in one short transaction without waiting for row locks,
    /// changing only rows nobody changed since we read them. Rows we could not
    /// write need to be tried again
    async fn write(
        &self,
        conn: &mut AsyncPgConnection,
        rewrites: Vec<Rewrite>,
        failed: usize,
        pass: Pass,
    ) -> Result<Done, StoreError> {
        #[derive(QueryableByName)]
        struct Written {
            #[diesel(sql_type = Bytea)]
            hash: Vec<u8>,
            #[diesel(sql_type = Text)]
            xmin: String,
        }

        /// What we stored. `returning` would show what we wrote before
        /// Postgres compressed it or moved it into the TOAST table
        #[derive(QueryableByName)]
        struct Stored {
            #[diesel(sql_type = Bytea)]
            hash: Vec<u8>,
            #[diesel(sql_type = BigInt)]
            size: i64,
            /// Where the data of the block now is in the TOAST table
            #[diesel(sql_type = Nullable<BigInt>)]
            data_chunk: Option<i64>,
            #[diesel(sql_type = Nullable<BigInt>)]
            data_size: Option<i64>,
            #[diesel(sql_type = Nullable<BigInt>)]
            zstd_chunk: Option<i64>,
            #[diesel(sql_type = Nullable<BigInt>)]
            zstd_size: Option<i64>,
        }

        // Only Postgres 17 and later can tell, and only shrinking needs it
        let chunks = match pass {
            Pass::Run(_) => {
                "null::int8 as data_chunk, null::int8 as data_size,
                 null::int8 as zstd_chunk, null::int8 as zstd_size"
            }
            Pass::Shrink(_) => {
                "pg_column_toast_chunk_id(data)::int8 as data_chunk,
                 pg_column_size(data)::int8 as data_size,
                 pg_column_toast_chunk_id(data_zstd)::int8 as zstd_chunk,
                 pg_column_size(data_zstd)::int8 as zstd_size"
            }
        };
        conn.transaction::<_, StoreError, _>(async |conn| {
            let hashes: Vec<&[u8]> = rewrites.iter().map(|r| r.hash.as_slice()).collect();
            let locked: HashSet<Vec<u8>> = if hashes.is_empty() {
                HashSet::new()
            } else {
                sql_query(format!(
                    "select hash from {} where hash = any($1) for update skip locked",
                    self.blocks
                ))
                .bind::<Array<Bytea>, _>(&hashes)
                .load::<Hash>(conn)
                .await?
                .into_iter()
                .map(|h| h.hash)
                .collect()
            };

            let mut done = Done {
                failed,
                ..Default::default()
            };
            let mut old_sizes = std::collections::HashMap::new();
            let mut hashes = Vec::new();
            let mut xmins = Vec::new();
            let mut datas = Vec::new();
            let mut data_zstds = Vec::new();
            let mut not_written = HashSet::new();
            for rewrite in rewrites {
                not_written.insert(rewrite.hash.clone());
                if !locked.contains(&rewrite.hash) {
                    continue;
                }
                old_sizes.insert(rewrite.hash.clone(), rewrite.old_size);
                hashes.push(rewrite.hash);
                xmins.push(rewrite.xmin);
                datas.push(rewrite.data);
                data_zstds.push(rewrite.data_zstd);
            }
            let updated = if hashes.is_empty() {
                Vec::new()
            } else {
                sql_query(format!(
                    "update {blocks} b
                        set data = coalesce(v.data, b.data), {ZSTD} = v.data_zstd
                       from unnest($1, $2, $3, $4) as v(hash, xmin, data, data_zstd)
                      where b.hash = v.hash and b.xmin = v.xmin::xid
                     returning b.hash, b.xmin::text as xmin",
                    blocks = self.blocks
                ))
                .bind::<Array<Bytea>, _>(&hashes)
                .bind::<Array<Text>, _>(&xmins)
                .bind::<Array<Nullable<Jsonb>>, _>(&datas)
                .bind::<Array<Nullable<Bytea>>, _>(&data_zstds)
                .load::<Written>(conn)
                .await?
            };
            // All rows we wrote carry the id of our transaction
            done.xid = <[Written]>::first(&updated).map(|row| row.xmin.clone());
            // `returning` shows the new values before Postgres compresses
            // them or moves them out of line, so read their size afterwards
            let written: Vec<&[u8]> = updated.iter().map(|row| row.hash.as_slice()).collect();
            let stored = if written.is_empty() {
                Vec::new()
            } else {
                sql_query(format!(
                    "select hash,
                            (pg_column_size(data)
                             + coalesce(pg_column_size({ZSTD}), 0))::int8 as size,
                            {chunks}
                       from {} where hash = any($1)",
                    self.blocks
                ))
                .bind::<Array<Bytea>, _>(&written)
                .load::<Stored>(conn)
                .await?
            };
            for row in &updated {
                not_written.remove(&row.hash);
                done.blocks += 1;
                done.old_bytes += old_sizes.get(&row.hash).copied().unwrap_or(0);
            }
            done.new_bytes = stored.iter().map(|row| row.size as u64).sum();

            if let Pass::Shrink(_) = pass {
                // Blocks we could not move stay where they are until the
                // next round finds them again
                let mut ids = Vec::new();
                let mut owners = Vec::new();
                let mut sizes = Vec::new();
                for row in &stored {
                    for (id, size) in [
                        (row.data_chunk, row.data_size),
                        (row.zstd_chunk, row.zstd_size),
                    ] {
                        if let Some(id) = id {
                            ids.push(id);
                            owners.push(row.hash.as_slice());
                            sizes.push(size.unwrap_or(0));
                        }
                    }
                }
                self.record_chunks(conn, &written, &ids, &owners, &sizes)
                    .await?;
                return Ok(done);
            }

            // Blocks that were deleted since we read them need no retry
            let not_written: Vec<_> = not_written.into_iter().collect();
            if !not_written.is_empty() {
                done.retry = sql_query(format!(
                    "select hash from {} where hash = any($1)",
                    self.blocks
                ))
                .bind::<Array<Bytea>, _>(&not_written)
                .load::<Hash>(conn)
                .await?
                .into_iter()
                .map(|h| h.hash)
                .collect();
            }
            Ok(done)
        })
        .await
    }

    /// Try again to rewrite the blocks that were locked or changed, and give
    /// up on those that still are after a few attempts
    async fn retry(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
        state: &mut State,
        pace: &mut Pace,
    ) -> Result<(), StoreError> {
        for attempt in 1..=RETRY_ATTEMPTS {
            if state.retry.is_empty() {
                return Ok(());
            }
            if attempt > 1 {
                tokio::time::sleep(RETRY_INTERVAL).await;
            }
            reporter.message(&format!(
                "trying again to rewrite {} blocks that were locked or changed",
                state.retry.len()
            ));
            reporter
                .reached(CompressBlocksStep::Retry {
                    attempt,
                    blocks: state.retry.len(),
                })
                .await?;
            let hashes = state.retry.clone();
            for hashes in hashes.chunks(RETRY_BATCH_SIZE) {
                self.wait_until_clear(conn, reporter, state).await?;
                let batch = Batch::Hashes(hashes);
                let done = self
                    .rewrite(conn, Pass::Run(req.compression), reporter, &batch)
                    .await?;
                state.wrote(&done);
                // Blocks we tried leave the list unless they need another try
                let tried: HashSet<&Vec<u8>> = hashes.iter().collect();
                state.retry.retain(|hash| !tried.contains(hash));
                state.retry.extend(done.retry);
                state.progress.retry = state.retry.len();
                state.progress.failed += done.failed;
                self.save_progress(conn, state, done.failed).await?;
                reporter.progress(&state.progress);
                self.pause_for_wal(conn, pace, state).await?;
                self.vacuum_if_due(conn, reporter, pace, state).await?;
            }
        }

        if !state.retry.is_empty() {
            let skipped = state.retry.len();
            reporter.message(&format!(
                "left {skipped} blocks as they were since they were locked or changed \
                 each time we tried to rewrite them; run this again to rewrite them"
            ));
            sql_query(format!(
                "update {} set retry = '{{}}', skipped = $1 where namespace = $2",
                self.progress
            ))
            .bind::<BigInt, _>(skipped as i64)
            .bind::<Text, _>(&self.nsp)
            .execute(conn)
            .await?;
            state.retry.clear();
            state.progress.retry = 0;
            state.progress.skipped = skipped;
            reporter.progress(&state.progress);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use json::json;

    #[test]
    fn vacuum_every_is_50_gb_unless_the_toast_index_is_bigger() {
        assert_eq!(default_vacuum_every(0), 50_000_000_000);
        assert_eq!(default_vacuum_every(6_400_000_000), 50_000_000_000);
        assert_eq!(default_vacuum_every(80_000_000_000), 80_000_000_000);
    }

    fn row(data: json::Value, data_zstd: Option<Vec<u8>>) -> BlockRow {
        BlockRow {
            hash: vec![1],
            number: 1,
            xmin: "7".to_string(),
            data,
            data_zstd,
            size: 100,
        }
    }

    fn uncompress(bytes: &[u8]) -> json::Value {
        json::from_slice(&decompress(bytes).unwrap()).unwrap()
    }

    #[test]
    fn rewrite_compresses_blocks() {
        let compression = BlockCompression::Zstd(1);
        let block = json!({ "block": { "timestamp": "0x1" }, "transaction_receipts": [] });

        // Outdated compressed data is replaced
        let rewrite = row(block.clone(), Some(vec![1, 2, 3]))
            .rewrite(compression)
            .unwrap()
            .unwrap();
        assert!(is_placeholder(rewrite.data.as_ref().unwrap()));
        assert_eq!(block, uncompress(rewrite.data_zstd.as_ref().unwrap()));
        assert_eq!(("7", 100), (rewrite.xmin.as_str(), rewrite.old_size));

        // Compressed blocks stay as they are, even with another level
        let compressed = row(rewrite.data.unwrap(), rewrite.data_zstd);
        assert_eq!(None, compressed.rewrite(BlockCompression::Zstd(9)).unwrap());

        // Blocks without a timestamp are left alone
        let block = json!({ "block": { "number": "0x1" } });
        assert_eq!(None, row(block, None).rewrite(compression).unwrap());
    }

    #[test]
    fn rewrite_uncompresses_blocks() {
        let block = json!({ "block": { "timestamp": "0x1" }, "transaction_receipts": [] });
        let (placeholder, bytes) = BlockCompression::Zstd(1).encode(&block).unwrap().unwrap();

        let rewrite = row(placeholder.clone(), Some(bytes))
            .rewrite(BlockCompression::None)
            .unwrap()
            .unwrap();
        assert_eq!(
            (Some(block.clone()), None),
            (rewrite.data, rewrite.data_zstd)
        );

        // Outdated compressed data is removed, and the block kept
        let rewrite = row(block.clone(), Some(vec![1, 2, 3]))
            .rewrite(BlockCompression::None)
            .unwrap()
            .unwrap();
        assert_eq!((None, None), (rewrite.data, rewrite.data_zstd));

        // Uncompressed blocks stay as they are
        assert_eq!(
            None,
            row(block, None).rewrite(BlockCompression::None).unwrap()
        );

        // Damaged blocks are left as they are
        row(placeholder.clone(), Some(vec![1, 2, 3]))
            .rewrite(BlockCompression::None)
            .unwrap_err();
        row(placeholder, None)
            .rewrite(BlockCompression::None)
            .unwrap_err();
    }

    #[test]
    fn relocate_blocks() {
        let block = json!({ "block": { "timestamp": "0x1" }, "transaction_receipts": [] });
        let (placeholder, bytes) = BlockCompression::Zstd(1).encode(&block).unwrap().unwrap();
        let relocate = |data: &json::Value, data_zstd: Option<&Vec<u8>>, compression| {
            let rewrite = row(data.clone(), data_zstd.cloned())
                .relocate(compression)
                .unwrap()
                .expect("every block moves");
            assert_eq!(("7", 100), (rewrite.xmin.as_str(), rewrite.old_size));
            (rewrite.data, rewrite.data_zstd)
        };

        // By default, blocks move as they are stored: compressed blocks keep
        // their bytes, and uncompressed blocks stay uncompressed and lose
        // outdated compressed data
        assert_eq!(
            (None, Some(bytes.clone())),
            relocate(&placeholder, Some(&bytes), None)
        );
        for data_zstd in [None, Some(&vec![1, 2, 3])] {
            assert_eq!(
                (Some(block.clone()), None),
                relocate(&block, data_zstd, None)
            );
        }

        // Compressed blocks keep their bytes, even with another level
        let zstd = Some(BlockCompression::Zstd(9));
        assert_eq!(
            (None, Some(bytes.clone())),
            relocate(&placeholder, Some(&bytes), zstd)
        );
        // Uncompressed blocks are compressed, and outdated compressed data
        // replaced
        for data_zstd in [None, Some(&vec![1, 2, 3])] {
            let (data, data_zstd) = relocate(&block, data_zstd, zstd);
            assert!(is_placeholder(data.as_ref().unwrap()));
            assert_eq!(block, uncompress(data_zstd.as_ref().unwrap()));
        }
        // Blocks that can not be compressed move as they are
        let plain = json!({ "block": { "number": "0x1" } });
        assert_eq!((Some(plain.clone()), None), relocate(&plain, None, zstd));

        // Without compression, compressed blocks are uncompressed, and
        // uncompressed blocks move as they are
        let none = Some(BlockCompression::None);
        assert_eq!(
            (Some(block.clone()), None),
            relocate(&placeholder, Some(&bytes), none)
        );
        assert_eq!(
            (Some(block.clone()), None),
            relocate(&block, Some(&vec![1, 2, 3]), none)
        );

        // Damaged blocks are left as they are
        for compression in [None, zstd, none] {
            row(placeholder.clone(), None)
                .relocate(compression)
                .unwrap_err();
        }
        row(placeholder, Some(vec![1, 2, 3]))
            .relocate(none)
            .unwrap_err();
    }

    #[test]
    fn pace_by_wal() {
        const MB: u64 = 1_000_000;
        let secs = Duration::from_secs_f64;
        let start = Instant::now();
        let at = |s: f64| start + secs(s);

        let mut pace = Pace::new(20 * MB);
        // The first look only tells us where the WAL is
        assert_eq!((0, Duration::ZERO), pace.wal(at(0.0), 100 * MB));
        // Writing 40 MB of WAL in 0.5s needs a pause of 1.5s for 20 MB/s
        assert_eq!((40 * MB, secs(1.5)), pace.wal(at(0.5), 140 * MB));
        // After that pause, writing less than the limit needs no pause
        assert_eq!((0, Duration::ZERO), pace.wal(at(2.0), 140 * MB));
        assert_eq!((10 * MB, Duration::ZERO), pace.wal(at(3.0), 150 * MB));
        // Writing nothing for a while does not allow writing more later
        assert_eq!((0, Duration::ZERO), pace.wal(at(100.0), 150 * MB));
        assert_eq!((40 * MB, secs(1.5)), pace.wal(at(100.5), 190 * MB));

        let adapt = |pace: &mut Pace, elapsed| pace.adapt(pace.batch_size(), elapsed);
        assert_eq!(INITIAL_BATCH_SIZE, pace.batch_size());
        adapt(&mut pace, secs(0.5));
        assert_eq!(2 * INITIAL_BATCH_SIZE, pace.batch_size());
        adapt(&mut pace, secs(1.0));
        assert_eq!(2 * INITIAL_BATCH_SIZE, pace.batch_size());
        // Slow batches get smaller, but never empty
        adapt(&mut pace, secs(4.0));
        assert_eq!(INITIAL_BATCH_SIZE / 2, pace.batch_size());
        for _ in 0..10 {
            adapt(&mut pace, secs(100.0));
        }
        assert_eq!(1, pace.batch_size());
        // Fast batches get bigger, but no bigger than the maximum
        for _ in 0..20 {
            adapt(&mut pace, secs(0.001));
        }
        assert_eq!(MAX_BATCH_SIZE, pace.batch_size());
    }

    #[test]
    fn batch_size_settles_with_several_jobs() {
        // Hand out batches to 4 workers like the run does, where a batch takes
        // 5ms plus 1ms per block, and finish them in the order they end
        let ms = |n: i64| Duration::from_millis(n as u64);
        let mut pace = Pace::new(u64::MAX);
        let mut now = Duration::ZERO;
        // When each running batch started, and its size
        let mut running: Vec<(Duration, i64)> = Vec::new();
        let mut took = Vec::new();
        for _ in 0..400 {
            while running.len() < 4 {
                running.push((now, pace.batch_size()));
            }
            let ends = |(start, size): &(Duration, i64)| *start + ms(5 + size);
            let first = (0..running.len())
                .min_by_key(|i| ends(&running[*i]))
                .unwrap();
            let (start, size) = running.remove(first);
            now = start + ms(5 + size);
            pace.adapt(size, now - start);
            took.push(now - start);
        }
        // Once settled, every batch takes about the 1s we aim for
        for elapsed in &took[200..] {
            assert!(
                (ms(800)..=ms(1250)).contains(elapsed),
                "{elapsed:?} in {:?}",
                &took[200..]
            );
        }
    }

    #[test]
    fn save_progress_up_to_the_first_unwritten_batch() {
        let mut batches = Batches::default();
        batches.running.insert(10, (19, 10));
        batches.written.insert(20, Done::default());
        batches.running.insert(30, (39, 10));
        // Nothing before the batch that still runs
        assert_eq!(10, batches.written_up_to(40));
        assert_eq!(0, batches.take_before(10).len());
        assert_eq!(3, batches.len());
        // Up to the next batch that runs once it is written
        batches.running.remove(&10);
        assert_eq!(30, batches.written_up_to(40));
        assert_eq!(1, batches.take_before(30).len());
        // A batch that failed stops the progress for good
        batches.running.remove(&30);
        batches.failed = Some(30);
        assert_eq!(30, batches.written_up_to(40));
        batches.failed = None;
        assert_eq!(40, batches.written_up_to(40));
        assert_eq!(0, batches.len());
    }

    #[test]
    fn keep_the_oldest_transaction_that_wrote() {
        let mut state = State {
            progress: CompressBlocksProgress::default(),
            retry: Vec::new(),
            vacuum_every: 0,
            since_vacuum: 0,
            rows_since_vacuum: 0,
            counts_dead_rows: false,
            first_write: None,
            max_wal_backlog: 0,
        };
        let done = |xid: &str| Done {
            xid: Some(xid.to_string()),
            ..Done::default()
        };
        // Workers finish in any order
        state.wrote(&done("120"));
        state.wrote(&done("110"));
        state.wrote(&done("130"));
        assert_eq!(Some("110"), state.first_write.as_deref());
        // Transaction ids wrap around after 2^32
        state.first_write = None;
        state.wrote(&done("4294967290"));
        state.wrote(&done("5"));
        assert_eq!(Some("4294967290"), state.first_write.as_deref());
        // A batch that wrote nothing has no transaction
        state.wrote(&Done::default());
        assert_eq!(Some("4294967290"), state.first_write.as_deref());
    }

    fn archiver(last_archived_wal: Option<&str>, lsn: u64) -> Archiver {
        Archiver {
            archiving: true,
            last_archived_wal: last_archived_wal.map(str::to_string),
            failing: false,
            last_failed_wal: None,
            lsn: lsn as i64,
            segment_size: 16 * 1024 * 1024,
        }
    }

    #[test]
    fn archiver_backlog() {
        const SEGMENT: u64 = 16 * 1024 * 1024;
        const MAX: u64 = 8 * SEGMENT;

        // Not archiving, or archiving and keeping up
        let off = Archiver {
            archiving: false,
            ..archiver(None, 100 * SEGMENT)
        };
        assert!(off.holders(MAX).is_empty());
        let wal = "000000010000000000000009";
        assert!(archiver(Some(wal), 12 * SEGMENT).holders(MAX).is_empty());

        // Too far behind, or failing
        let behind = archiver(Some(wal), 30 * SEGMENT).holders(MAX);
        assert_eq!(
            vec!["the WAL archiver is 335 MB behind".to_string()],
            behind
        );
        let failing = Archiver {
            failing: true,
            last_failed_wal: Some("00000001000000000000000A".to_string()),
            ..archiver(Some(wal), 12 * SEGMENT)
        };
        assert_eq!(
            vec!["the WAL archiver fails to archive 00000001000000000000000A".to_string()],
            failing.holders(MAX)
        );

        // Without a file it archived, we can not tell how far behind it is
        for name in [None, Some("00000002.history")] {
            let unknown = archiver(name, 12 * SEGMENT).holders(MAX);
            assert_eq!(1, unknown.len(), "{name:?}");
            assert!(unknown[0].contains("can not tell"), "{unknown:?}");
        }
    }

    #[test]
    fn wal_file_names_to_lsn() {
        const SEGMENT: u64 = 16 * 1024 * 1024;

        let end = |name| wal_file_end(name, SEGMENT);
        assert_eq!(Some(4 * SEGMENT), end("000000010000000000000003"));
        // The timeline does not matter
        assert_eq!(Some(4 * SEGMENT), end("0000000A0000000000000003"));
        assert_eq!(
            Some((2 << 32) + 11 * SEGMENT),
            end("00000001000000020000000A")
        );
        assert_eq!(Some(1 << 32), end("0000000100000000000000FF"));
        // Backup history files and partial segments name a segment, too
        assert_eq!(
            Some(4 * SEGMENT),
            end("000000010000000000000003.00000028.backup")
        );
        assert_eq!(Some(4 * SEGMENT), end("000000010000000000000003.partial"));
        // Larger segments mean fewer of them per 4 GiB
        assert_eq!(
            Some((5 << 32) + 2 * (1 << 30)),
            wal_file_end("000000010000000500000001", 1 << 30)
        );
        // Timeline history files, segments that can not exist, and garbage
        for name in [
            "00000002.history",
            "000000010000000000000100",
            "00000001000000000000000G",
            "",
        ] {
            assert_eq!(None, end(name), "{name}");
        }
        assert_eq!(None, wal_file_end("000000010000000000000003", 0));
    }

    #[test]
    fn shrink_windows_let_vacuum_truncate() {
        const PAGE: u64 = 8192;

        // Large tables use the window we were given
        assert_eq!(32768, shrink_window_pages(256 << 20, PAGE, 10_000_000));
        // VACUUM truncates small tables once a 16th of them is empty, and
        // others once 1,000 pages are
        assert_eq!(2 * 312, shrink_window_pages(1 << 20, PAGE, 5000));
        assert_eq!(2000, shrink_window_pages(1 << 20, PAGE, 1_000_000));
        assert_eq!(1, shrink_window_pages(0, PAGE, 0));
    }

    #[test]
    fn lock_id_is_number_of_chain() {
        assert_eq!(17, lock_id("chain17").unwrap());
        lock_id("public").unwrap_err();
    }
}
