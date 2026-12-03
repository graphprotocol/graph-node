//! Compress blocks that are already in the block cache by rewriting each block
//! where it is stored, a batch at a time, while the chain is in use. A block
//! that a node changes while we work on it keeps what the node wrote

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use async_trait::async_trait;
use diesel::sql_query;
use diesel::sql_types::{Array, BigInt, Bool, Bytea, Integer, Jsonb, Nullable, Text};
use diesel_async::{AsyncConnection as _, RunQueryDsl as _, SimpleAsyncConnection as _};
use graph::prelude::{Error, Logger, StoreError, serde_json as json};

use crate::block_compression::{BlockCompression, decompress, is_placeholder};
use crate::chain_store::{Storage, ZSTD_COLUMN as ZSTD};
use crate::vid_batcher::AdaptiveBatchSize;
use crate::{AsyncPgConnection, ConnectionPool, advisory_lock, catalog, copy};

/// Blocks can be large, and we hold a whole batch in memory
const MAX_BATCH_SIZE: i64 = 100;
const INITIAL_BATCH_SIZE: i64 = 10;
/// How long we want one batch to take
const BATCH_DURATION: Duration = Duration::from_secs(1);

/// Queries that need a conflicting lock wait while we wait for a lock, so give
/// up quickly and try again later. This must be longer than the default
/// `deadlock_timeout` of 1s, or Postgres won't cancel autovacuum for us
const LOCK_TIMEOUT: Duration = Duration::from_secs(2);
const LOCK_RETRY_INTERVAL: Duration = Duration::from_secs(5);
const MAX_LOCK_ATTEMPTS: usize = 60;

/// How often to try again to rewrite blocks that were locked or changed when
/// we first tried, and how long to wait before each new attempt
const RETRY_ATTEMPTS: usize = 3;
const RETRY_INTERVAL: Duration = Duration::from_secs(10);

/// We run VACUUM after rewriting this many bytes of blocks at least, and no
/// less than the size of the index of the TOAST table since VACUUM reads it all
const MIN_VACUUM_EVERY: u64 = 1 << 30;
/// How often our VACUUM checks whether others wait for a lock on the table,
/// and how long they may wait before it gives way and we try again later
const VACUUM_WATCH_INTERVAL: Duration = Duration::from_secs(1);
const MAX_LOCK_WAIT: Duration = Duration::from_secs(1);
const VACUUM_RETRY_INTERVAL: Duration = Duration::from_secs(10);
/// Settings for our VACUUM. A short cost delay keeps it from hogging I/O
const VACUUM_MEMORY: &str = "1GB";
const VACUUM_COST_DELAY_MS: u64 = 2;
/// Marks the statement of our VACUUM so that we never cancel anything else
const VACUUM_MARKER: &str = "/* graph-node compress-blocks */";

const MB: u64 = 1_000_000;

/// How long to wait before checking whether a reason to pause went away
const PAUSE_INTERVAL: Duration = Duration::from_secs(10);

/// The setting in which SQL tells us why it could not take a lock
const LOCK_FAILURE_SETTING: &str = "graph_node.compress_blocks_lock_failure";

pub struct CompressBlocksRequest {
    /// How to store the blocks. With `None`, compressed blocks are
    /// uncompressed
    pub compression: BlockCompression,
    /// How many bytes of WAL to write per second at most
    pub max_wal_rate: u64,
    /// Run VACUUM after rewriting this many bytes of blocks. By default, the
    /// size of the index of the TOAST table, but at least 1 GiB
    pub vacuum_every: Option<u64>,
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
    /// How many blocks this process rewrote
    pub blocks: usize,
    /// How much space these blocks took up before and after
    pub old_bytes: u64,
    pub new_bytes: u64,
    /// How much WAL the database wrote while we rewrote these blocks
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
    /// We could not lock the table, and have tried this many times
    Locked {
        table: String,
        why: String,
        attempts: usize,
    },
    /// Our VACUUM gave way to these sessions that waited for a lock
    VacuumGaveWay { table: String, waiters: Vec<String> },
    /// A VACUUM that prevents transaction ID wraparound runs on the table
    Wraparound { table: String, pids: Vec<i64> },
    /// We could not add the column for compressed blocks yet
    NoColumn { table: String },
    /// The table grew by more than we allow, which happens when VACUUM can
    /// not clean up after us
    Growth {
        table: String,
        start: u64,
        size: u64,
        limit: u64,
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
            CompressBlocksPause::Locked {
                table,
                why,
                attempts,
            } => write!(
                f,
                "could not lock {table} ({why}) after {attempts} attempts; trying again in {}s",
                LOCK_RETRY_INTERVAL.as_secs()
            ),
            CompressBlocksPause::VacuumGaveWay { table, waiters } => write!(
                f,
                "stopped VACUUM of {table} since others waited for a lock on it: {}; \
                 trying again once nobody waits",
                waiters.join(", ")
            ),
            CompressBlocksPause::NoColumn { table } => write!(
                f,
                "could not add the column {ZSTD} to {table} yet; trying again later"
            ),
            CompressBlocksPause::Growth {
                table,
                start,
                size,
                limit,
            } => write!(
                f,
                "{table} grew from {} MB to {} MB, more than the {} MB we allow; \
                 something may keep VACUUM from cleaning up",
                start / MB,
                size / MB,
                limit / MB
            ),
            CompressBlocksPause::Wraparound { table, pids } => write!(
                f,
                "a VACUUM that prevents transaction ID wraparound runs on {table} (pid {pids:?}); \
                 waiting for it to finish"
            ),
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

/// Why we could not take a lock
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LockFailure {
    Timeout,
    Deadlock,
}

impl LockFailure {
    /// Classify an error by its SQLSTATE. The database driver only tells us
    /// the error message, which depends on the language of the server, and
    /// SQL therefore classifies errors for us
    fn from_sqlstate(sqlstate: &str) -> Option<Self> {
        match sqlstate {
            // lock_not_available
            "55P03" => Some(LockFailure::Timeout),
            // deadlock_detected
            "40P01" => Some(LockFailure::Deadlock),
            _ => None,
        }
    }
}

impl fmt::Display for LockFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LockFailure::Timeout => write!(f, "it stayed locked for {}s", LOCK_TIMEOUT.as_secs()),
            LockFailure::Deadlock => write!(f, "there was a deadlock"),
        }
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
                let Some((placeholder, bytes)) = compression.encode(&data)? else {
                    return Ok(None);
                };
                anyhow::ensure!(
                    json::from_slice::<json::Value>(&decompress(&bytes)?)? == data,
                    "uncompressing the block produces different data"
                );
                (Some(placeholder), Some(bytes))
            }
            BlockCompression::None => {
                if is_placeholder(&data) {
                    let bytes = data_zstd.ok_or_else(|| anyhow!("there is no compressed data"))?;
                    let block: json::Value = json::from_slice(&decompress(&bytes)?)?;
                    (Some(block), None)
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

/// Run `stmt`, which takes a lock, and give up if that takes longer than
/// `LOCK_TIMEOUT`. Return why we could not take the lock. Must run in a
/// transaction, which keeps the lock and the timeout
async fn try_lock(
    conn: &mut AsyncPgConnection,
    stmt: &str,
) -> Result<Option<LockFailure>, StoreError> {
    conn.batch_execute(&format!(
        "set local lock_timeout = {timeout};
         do $$
         begin
           {stmt};
         exception when lock_not_available or deadlock_detected then
           perform set_config('{LOCK_FAILURE_SETTING}', sqlstate, true);
         end $$",
        timeout = LOCK_TIMEOUT.as_millis()
    ))
    .await?;
    let sqlstate = text(
        conn,
        format!("select coalesce(current_setting('{LOCK_FAILURE_SETTING}', true), '') as res"),
    )
    .await?;
    if sqlstate.is_empty() {
        return Ok(None);
    }
    LockFailure::from_sqlstate(&sqlstate)
        .map(Some)
        .ok_or_else(|| anyhow!("unexpected SQLSTATE {sqlstate} while taking a lock").into())
}

/// How much to do at once, and how long to pause after that
struct Pace {
    batch_size: AdaptiveBatchSize,
    max_wal_rate: u64,
}

impl Pace {
    fn new(max_wal_rate: u64) -> Self {
        let mut batch_size = AdaptiveBatchSize::with_size(INITIAL_BATCH_SIZE);
        batch_size.target = BATCH_DURATION;
        Pace {
            batch_size,
            max_wal_rate: max_wal_rate.max(1),
        }
    }

    fn batch_size(&self) -> i64 {
        self.batch_size.size
    }

    /// How long to pause after something that took `elapsed` while the
    /// database wrote `wal_bytes` of WAL so that it writes no more than
    /// `max_wal_rate` bytes per second on average
    fn pause(&self, elapsed: Duration, wal_bytes: u64) -> Duration {
        Duration::from_secs_f64(wal_bytes as f64 / self.max_wal_rate as f64).saturating_sub(elapsed)
    }

    /// Adjust the batch size after a batch that took `elapsed` while the
    /// database wrote `wal_bytes`, and return how long to pause
    fn adapt(&mut self, elapsed: Duration, wal_bytes: u64) -> Duration {
        self.batch_size.adapt(elapsed);
        self.batch_size.size = self.batch_size.size.clamp(1, MAX_BATCH_SIZE);
        self.pause(elapsed, wal_bytes)
    }
}

/// Which blocks to rewrite
enum Batch<'a> {
    Numbers { first: i64, last: i64 },
    Hashes(&'a [Vec<u8>]),
}

/// What happened when we tried to write a batch
enum Written {
    /// We could not lock the table, and wrote nothing
    Locked(LockFailure),
    Done(Done),
}

/// What we wrote for a batch
#[derive(Default)]
struct Done {
    blocks: usize,
    old_bytes: u64,
    new_bytes: u64,
    /// The blocks that still need to be tried again
    retry: Vec<Vec<u8>>,
    /// How long the batch took, and how much WAL the database wrote
    elapsed: Duration,
    wal_bytes: u64,
}

/// The progress of a run and the blocks it needs to try again
struct State {
    progress: CompressBlocksProgress,
    retry: Vec<Vec<u8>>,
    /// Run VACUUM after rewriting this many bytes of blocks
    vacuum_every: u64,
    /// How many bytes of blocks we rewrote since the last VACUUM
    since_vacuum: u64,
    /// The size of the table when we started
    start_size: u64,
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
            progress: format!("{nsp}.compress_blocks_progress"),
            nsp,
            blocks,
            storage,
            logger,
            pool,
        })
    }

    fn lock_id(&self) -> Result<i32, StoreError> {
        lock_id(&self.nsp)
    }

    async fn exists(&self, conn: &mut AsyncPgConnection, table: &str) -> Result<bool, StoreError> {
        is_true(
            conn,
            format!("select to_regclass('{table}') is not null as res"),
        )
        .await
    }

    /// Make sure that nobody else compresses these blocks
    async fn lock(&self, conn: &mut AsyncPgConnection) -> Result<(), StoreError> {
        if advisory_lock::try_lock_compressing(conn, self.lock_id()?).await? {
            Ok(())
        } else {
            Err(anyhow!("another process is compressing {}", self.blocks).into())
        }
    }

    /// Release the lock from `lock` and return `res`
    async fn unlock<R>(
        &self,
        conn: &mut AsyncPgConnection,
        res: Result<R, StoreError>,
    ) -> Result<R, StoreError> {
        let unlocked = advisory_lock::unlock_compressing(conn, self.lock_id()?).await;
        match (res, unlocked) {
            (Ok(res), Ok(())) => Ok(res),
            (Ok(_), Err(e)) | (Err(e), Ok(())) => Err(e),
            (Err(e), Err(unlock)) => {
                Err(anyhow!("{e:#}; releasing the lock failed, too: {unlock:#}").into())
            }
        }
    }

    pub(crate) async fn status(
        &self,
        conn: &mut AsyncPgConnection,
    ) -> Result<CompressBlocksStatus, StoreError> {
        if !self.exists(conn, &self.progress).await? {
            return Ok(CompressBlocksStatus::NotStarted);
        }
        Ok(match self.load(conn).await? {
            None => CompressBlocksStatus::NotStarted,
            Some(state) if Self::is_unfinished(&state) => {
                CompressBlocksStatus::Unfinished(state.progress)
            }
            Some(state) => CompressBlocksStatus::Finished(state.progress),
        })
    }

    fn is_unfinished(state: &State) -> bool {
        state.progress.next_block <= state.progress.last_block || !state.retry.is_empty()
    }

    /// Store all blocks with `req.compression`. If an earlier run with the
    /// same compression did not finish, continue it
    pub(crate) async fn run(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
        self.lock(conn).await?;
        let res = self.run_locked(conn, req, reporter).await;
        self.unlock(conn, res).await
    }

    async fn run_locked(
        &self,
        conn: &mut AsyncPgConnection,
        req: &CompressBlocksRequest,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<CompressBlocksProgress, StoreError> {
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
        self.check_owner(conn).await?;

        let mut state = self.start(conn, req.compression, reporter).await?;
        state.vacuum_every = self.vacuum_every(conn, req).await?;
        state.start_size = self.total_size(conn).await?;
        let mut pace = Pace::new(req.max_wal_rate);
        while state.progress.next_block <= state.progress.last_block {
            self.wait_until_clear(conn, reporter, &state).await?;

            // Skip over gaps in the block numbers
            let first = number(
                conn,
                format!(
                    "select min(number) as number from {} where number >= {}",
                    self.blocks, state.progress.next_block
                ),
            )
            .await?;
            let Some(first) = first.filter(|first| *first <= state.progress.last_block) else {
                break;
            };
            let last = (first + pace.batch_size() - 1).min(state.progress.last_block);

            let batch = Batch::Numbers { first, last };
            let done = self
                .rewrite(conn, req.compression, reporter, &batch, &mut state)
                .await?;
            state.progress.next_block = last + 1;
            reporter.progress(&state.progress);
            reporter
                .reached(CompressBlocksStep::Written {
                    next_block: last + 1,
                })
                .await?;
            tokio::time::sleep(pace.adapt(done.elapsed, done.wal_bytes)).await;
            self.vacuum_if_due(conn, reporter, &pace, &mut state)
                .await?;
        }

        // The last blocks might have been deleted while we were working
        if state.progress.next_block <= state.progress.last_block {
            state.progress.next_block = state.progress.last_block + 1;
            sql_query(format!("update {} set next_block = $1", self.progress))
                .bind::<BigInt, _>(state.progress.next_block)
                .execute(conn)
                .await?;
            reporter.progress(&state.progress);
        }

        self.retry(conn, req, reporter, &mut state, &pace).await?;
        // Make the space of the last blocks we rewrote available, too
        if state.since_vacuum > 0 {
            self.vacuum(conn, reporter, &pace, &mut state, false)
                .await?;
        }
        Ok(state.progress)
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
        let index = number(
            conn,
            format!(
                "select coalesce(sum(pg_relation_size(i.indexrelid)), 0)::int8 as number
                   from pg_class c join pg_index i on i.indrelid = c.reltoastrelid
                  where c.oid = '{}'::regclass",
                self.blocks
            ),
        )
        .await?;
        Ok((index.unwrap_or(0) as u64).max(MIN_VACUUM_EVERY))
    }

    async fn vacuum_if_due(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pace: &Pace,
        state: &mut State,
    ) -> Result<(), StoreError> {
        if state.since_vacuum >= state.vacuum_every {
            self.vacuum(conn, reporter, pace, state, false).await?;
        }
        Ok(())
    }

    /// Run VACUUM on the blocks table so that later writes reuse the space
    /// that rewritten blocks took up, and truncate the empty end of its files
    /// if `truncate` is set. VACUUM gives way to anybody who needs a lock
    async fn vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        pace: &Pace,
        state: &mut State,
        truncate: bool,
    ) -> Result<(), StoreError> {
        loop {
            self.wait_for_wraparound_vacuum(conn, reporter).await?;
            reporter.reached(CompressBlocksStep::Vacuum).await?;

            let start = Instant::now();
            let wal_start = self.wal_lsn(conn).await?;
            let waiters = self.try_vacuum(conn, truncate).await?;
            let wal_bytes = self.wal_lsn(conn).await?.saturating_sub(wal_start);
            state.progress.wal_bytes += wal_bytes;
            if waiters.is_empty() {
                state.since_vacuum = 0;
                reporter.message(&format!(
                    "ran VACUUM on {} in {}s",
                    self.blocks,
                    start.elapsed().as_secs()
                ));
                tokio::time::sleep(pace.pause(start.elapsed(), wal_bytes)).await;
                return Ok(());
            }

            reporter.paused(&CompressBlocksPause::VacuumGaveWay {
                table: self.blocks.clone(),
                waiters,
            })?;
            while !self.lock_waiters(conn, 0).await?.is_empty() {
                tokio::time::sleep(VACUUM_WATCH_INTERVAL).await;
            }
            tokio::time::sleep(VACUUM_RETRY_INTERVAL).await;
        }
    }

    /// Run VACUUM on another connection, and cancel it when anybody waited
    /// for a lock on the table for longer than `MAX_LOCK_WAIT` since a VACUUM
    /// we start does not give way like autovacuum. Return who waited
    async fn try_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        truncate: bool,
    ) -> Result<Vec<String>, StoreError> {
        #[derive(QueryableByName)]
        struct Session {
            #[diesel(sql_type = Integer)]
            pid: i32,
            #[diesel(sql_type = Text)]
            maintenance_work_mem: String,
            #[diesel(sql_type = Text)]
            vacuum_cost_delay: String,
            #[diesel(sql_type = Text)]
            statement_timeout: String,
        }

        let mut vacuum_conn = self.pool.get_permitted().await?;
        let session: Session = sql_query(
            "select pg_backend_pid() as pid,
                    current_setting('maintenance_work_mem') as maintenance_work_mem,
                    current_setting('vacuum_cost_delay') as vacuum_cost_delay,
                    current_setting('statement_timeout') as statement_timeout",
        )
        .get_result(&mut vacuum_conn)
        .await?;
        vacuum_conn
            .batch_execute(&format!(
                "set maintenance_work_mem = '{VACUUM_MEMORY}';
                 set vacuum_cost_delay = {VACUUM_COST_DELAY_MS};
                 set statement_timeout = 0"
            ))
            .await?;

        let vacuum = format!(
            "{VACUUM_MARKER} vacuum (index_cleanup on, truncate {}) {}",
            if truncate { "on" } else { "off" },
            self.blocks
        );
        let mut waiting_since: HashMap<i32, Instant> = HashMap::new();
        let mut gave_way = Vec::new();
        let res = {
            let vacuum = vacuum_conn.batch_execute(&vacuum);
            tokio::pin!(vacuum);
            loop {
                tokio::select! {
                    res = &mut vacuum => break res,
                    _ = tokio::time::sleep(VACUUM_WATCH_INTERVAL) => {
                        if !gave_way.is_empty() {
                            continue;
                        }
                        let waiters = self.lock_waiters(conn, session.pid).await?;
                        let now = Instant::now();
                        waiting_since.retain(|pid, _| waiters.iter().any(|w| w.pid == *pid));
                        let mut waited = false;
                        for waiter in &waiters {
                            let since = *waiting_since.entry(waiter.pid).or_insert(now);
                            waited |= now.duration_since(since) >= MAX_LOCK_WAIT;
                        }
                        if waited {
                            self.cancel_vacuum(conn, session.pid).await?;
                            gave_way = waiters.into_iter().map(|w| w.what).collect();
                        }
                    }
                }
            }
        };

        // The connection goes back to the pool
        let restored = sql_query(
            "select set_config('maintenance_work_mem', $1, false),
                    set_config('vacuum_cost_delay', $2, false),
                    set_config('statement_timeout', $3, false)",
        )
        .bind::<Text, _>(&session.maintenance_work_mem)
        .bind::<Text, _>(&session.vacuum_cost_delay)
        .bind::<Text, _>(&session.statement_timeout)
        .execute(&mut vacuum_conn)
        .await;
        match res {
            Ok(()) => restored.map(|_| Vec::new()).map_err(StoreError::from),
            Err(_) if !gave_way.is_empty() => restored.map(|_| gave_way).map_err(StoreError::from),
            Err(e) => Err(e.into()),
        }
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

    async fn cancel_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        pid: i32,
    ) -> Result<(), StoreError> {
        sql_query(format!(
            "select pg_cancel_backend(pid) from pg_stat_activity
              where pid = $1 and state = 'active' and query like '{VACUUM_MARKER}%'"
        ))
        .bind::<Integer, _>(pid)
        .execute(conn)
        .await?;
        Ok(())
    }

    /// An anti-wraparound autovacuum does not give way to us, and a VACUUM
    /// we start would just wait for it. Without the privileges to see what
    /// autovacuum does, assume it prevents wraparound if the table is due
    async fn wait_for_wraparound_vacuum(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
        loop {
            let pids: Vec<i64> = sql_query(format!(
                "with rels as (select oid from pg_class where oid = '{blocks}'::regclass
                               union all
                               select reltoastrelid from pg_class where oid = '{blocks}'::regclass),
                      due as (select bool_or(age(c.relfrozenxid)
                                               > current_setting('autovacuum_freeze_max_age')::int8
                                             or mxid_age(c.relminmxid)
                                               > current_setting('autovacuum_multixact_freeze_max_age')::int8)
                                       as due
                                from pg_class c where c.oid in (select oid from rels))
                 select l.pid::int8 as number
                   from pg_locks l left join pg_stat_activity a on a.pid = l.pid, due
                  where l.locktype = 'relation' and l.granted
                    and l.mode = 'ShareUpdateExclusiveLock'
                    and l.relation in (select oid from rels) and l.pid <> pg_backend_pid()
                    and case when a.backend_type is null then coalesce(due.due, false)
                             else a.backend_type = 'autovacuum worker'
                                  and a.query like '%(to prevent wraparound)%' end",
                blocks = self.blocks
            ))
            .load::<Number>(conn)
            .await?
            .into_iter()
            .filter_map(|n| n.number)
            .collect();
            if pids.is_empty() {
                return Ok(());
            }
            reporter.paused(&CompressBlocksPause::Wraparound {
                table: self.blocks.clone(),
                pids,
            })?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
        }
    }

    /// Add the column for compressed blocks, and try that several times if
    /// the table is locked
    /// Add the column for compressed blocks the way nodes do, and wait while
    /// that is not possible
    async fn add_zstd_column(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
        while !self.storage.prepare_compression(&self.logger, conn).await? {
            reporter.paused(&CompressBlocksPause::NoColumn {
                table: self.blocks.clone(),
            })?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
        }
        reporter.message(&format!("{} has the column {ZSTD}", self.blocks));
        Ok(())
    }

    /// Tell the reporter that we could not lock the table, and wait or fail if
    /// we tried too often
    async fn locked(
        &self,
        reporter: &mut dyn CompressBlocksReporter,
        failure: LockFailure,
        attempts: usize,
    ) -> Result<(), StoreError> {
        if attempts >= MAX_LOCK_ATTEMPTS {
            return Err(anyhow!(
                "could not lock {} ({failure}); giving up after {attempts} attempts",
                self.blocks
            )
            .into());
        }
        reporter.paused(&CompressBlocksPause::Locked {
            table: self.blocks.clone(),
            why: failure.to_string(),
            attempts,
        })?;
        tokio::time::sleep(LOCK_RETRY_INTERVAL).await;
        Ok(())
    }

    /// Return the progress of the run to continue, or of a new run
    async fn start(
        &self,
        conn: &mut AsyncPgConnection,
        compression: BlockCompression,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<State, StoreError> {
        conn.batch_execute(&format!(
            "create table if not exists {} (
               next_block  int8 not null,
               last_block  int8 not null,
               compression text not null,
               retry       bytea[] not null default '{{}}',
               skipped     int8 not null default 0
             )",
            self.progress
        ))
        .await?;
        if let Some(state) = self.load(conn).await?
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
            conn.batch_execute(&format!("delete from {}", self.progress))
                .await?;
            sql_query(format!(
                "insert into {}(next_block, last_block, compression)
                 select coalesce(min(number), 0), coalesce(max(number), -1), $1 from {}",
                self.progress, self.blocks
            ))
            .bind::<Text, _>(compression.to_string())
            .execute(conn)
            .await?;
            Ok(())
        })
        .await?;
        self.load(conn)
            .await?
            .ok_or_else(|| anyhow!("{} is empty", self.progress).into())
    }

    async fn load(&self, conn: &mut AsyncPgConnection) -> Result<Option<State>, StoreError> {
        let row = sql_query(format!(
            "select next_block, last_block, compression, retry, skipped from {}",
            self.progress
        ))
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
            ..Default::default()
        };
        Ok(Some(State {
            progress,
            retry: row.retry,
            vacuum_every: MIN_VACUUM_EVERY,
            since_vacuum: 0,
            start_size: 0,
        }))
    }

    async fn wal_lsn(&self, conn: &mut AsyncPgConnection) -> Result<u64, StoreError> {
        let lsn = number(
            conn,
            "select pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::int8 as number".to_string(),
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
        self.wait_for_growth(conn, reporter, state).await
    }

    async fn total_size(&self, conn: &mut AsyncPgConnection) -> Result<u64, StoreError> {
        let size = number(
            conn,
            format!(
                "select pg_total_relation_size('{}')::int8 as number",
                self.blocks
            ),
        )
        .await?;
        Ok(size.unwrap_or(0) as u64)
    }

    /// The table should grow by no more than what we rewrite between two
    /// runs of VACUUM. If it grows by much more, VACUUM is not doing its job
    async fn wait_for_growth(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
        state: &State,
    ) -> Result<(), StoreError> {
        let limit = state
            .start_size
            .saturating_add(state.vacuum_every.saturating_mul(2));
        loop {
            let size = self.total_size(conn).await?;
            if size <= limit {
                return Ok(());
            }
            reporter.paused(&CompressBlocksPause::Growth {
                table: self.blocks.clone(),
                start: state.start_size,
                size,
                limit,
            })?;
            tokio::time::sleep(PAUSE_INTERVAL).await;
        }
    }

    async fn wait_for_replicas(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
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

    /// Read the blocks in `batch` with what we need to rewrite them with
    /// `compression`
    async fn read(
        &self,
        conn: &mut AsyncPgConnection,
        batch: &Batch<'_>,
        compression: BlockCompression,
    ) -> Result<Vec<BlockRow>, StoreError> {
        // Compressing a block replaces `data_zstd`, and we therefore only
        // need it to uncompress blocks
        let data_zstd = match compression {
            BlockCompression::Zstd(_) => "null::bytea",
            BlockCompression::None => ZSTD,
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

    /// Rewrite the blocks in `batch` with `compression` and update the progress
    /// of the run. If the table is locked, wait and read the blocks again
    async fn rewrite(
        &self,
        conn: &mut AsyncPgConnection,
        compression: BlockCompression,
        reporter: &mut dyn CompressBlocksReporter,
        batch: &Batch<'_>,
        state: &mut State,
    ) -> Result<Done, StoreError> {
        let mut attempts = 0;
        loop {
            let start = Instant::now();
            let wal_start = self.wal_lsn(conn).await?;

            let rows = self.read(conn, batch, compression).await?;
            if let Batch::Numbers { first, last } = batch {
                reporter
                    .reached(CompressBlocksStep::Read {
                        first: *first,
                        last: *last,
                    })
                    .await?;
            }
            // Blocks we try again leave the list of blocks to try again unless
            // they need to be tried once more
            let tried: HashSet<Vec<u8>> = match batch {
                Batch::Numbers { .. } => rows.iter().map(|row| row.hash.clone()).collect(),
                Batch::Hashes(hashes) => hashes.iter().cloned().collect(),
            };
            let rewrites = Self::plan(rows, compression, reporter).await?;
            let next_block = match batch {
                Batch::Numbers { last, .. } => Some(last + 1),
                Batch::Hashes(_) => None,
            };

            match self
                .write(conn, rewrites, next_block, &state.retry, &tried)
                .await?
            {
                Written::Locked(failure) => {
                    attempts += 1;
                    self.locked(reporter, failure, attempts).await?;
                }
                Written::Done(mut done) => {
                    done.elapsed = start.elapsed();
                    done.wal_bytes = self.wal_lsn(conn).await?.saturating_sub(wal_start);
                    state.retry = std::mem::take(&mut done.retry);
                    let progress = &mut state.progress;
                    progress.retry = state.retry.len();
                    progress.blocks += done.blocks;
                    progress.old_bytes += done.old_bytes;
                    progress.new_bytes += done.new_bytes;
                    progress.wal_bytes += done.wal_bytes;
                    state.since_vacuum += done.old_bytes;
                    return Ok(done);
                }
            }
        }
    }

    /// Work out how to rewrite `rows`. Compressing blocks can take a while,
    /// and we therefore do that on another thread
    async fn plan(
        rows: Vec<BlockRow>,
        compression: BlockCompression,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<Vec<Rewrite>, StoreError> {
        let (rewrites, problems) = graph::spawn_blocking_allow_panic(move || {
            let mut rewrites = Vec::new();
            let mut problems = Vec::new();
            for row in rows {
                let number = row.number;
                match row.rewrite(compression) {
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
        Ok(rewrites)
    }

    /// Write `rewrites` in one short transaction without waiting for row locks,
    /// changing only rows nobody changed since we read them. Rows we could not
    /// write are tried again; the blocks in `tried` leave the list `retry`
    async fn write(
        &self,
        conn: &mut AsyncPgConnection,
        rewrites: Vec<Rewrite>,
        next_block: Option<i64>,
        retry: &[Vec<u8>],
        tried: &HashSet<Vec<u8>>,
    ) -> Result<Written, StoreError> {
        #[derive(QueryableByName)]
        struct Updated {
            #[diesel(sql_type = Bytea)]
            hash: Vec<u8>,
            #[diesel(sql_type = BigInt)]
            size: i64,
        }

        conn.transaction::<_, StoreError, _>(async |conn| {
            let lock = format!("lock table {} in row exclusive mode", self.blocks);
            if let Some(failure) = try_lock(conn, &lock).await? {
                return Ok(Written::Locked(failure));
            }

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

            let mut done = Done::default();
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
                     returning b.hash,
                               (pg_column_size(b.data)
                                + coalesce(pg_column_size(b.{ZSTD}), 0))::int8 as size",
                    blocks = self.blocks
                ))
                .bind::<Array<Bytea>, _>(&hashes)
                .bind::<Array<Text>, _>(&xmins)
                .bind::<Array<Nullable<Jsonb>>, _>(&datas)
                .bind::<Array<Nullable<Bytea>>, _>(&data_zstds)
                .load::<Updated>(conn)
                .await?
            };
            for row in updated {
                not_written.remove(&row.hash);
                done.blocks += 1;
                done.old_bytes += old_sizes.get(&row.hash).copied().unwrap_or(0);
                done.new_bytes += row.size as u64;
            }

            // Blocks that were deleted since we read them need no retry
            let not_written: Vec<_> = not_written.into_iter().collect();
            let still_there: Vec<Vec<u8>> = if not_written.is_empty() {
                Vec::new()
            } else {
                sql_query(format!(
                    "select hash from {} where hash = any($1)",
                    self.blocks
                ))
                .bind::<Array<Bytea>, _>(&not_written)
                .load::<Hash>(conn)
                .await?
                .into_iter()
                .map(|h| h.hash)
                .collect()
            };
            done.retry = retry
                .iter()
                .filter(|hash| !tried.contains(*hash))
                .cloned()
                .chain(still_there)
                .collect();

            sql_query(format!(
                "update {} set next_block = coalesce($1, next_block), retry = $2",
                self.progress
            ))
            .bind::<Nullable<BigInt>, _>(next_block)
            .bind::<Array<Bytea>, _>(&done.retry)
            .execute(conn)
            .await?;
            Ok(Written::Done(done))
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
        pace: &Pace,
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
            for hashes in hashes.chunks(MAX_BATCH_SIZE as usize) {
                self.wait_until_clear(conn, reporter, state).await?;
                let batch = Batch::Hashes(hashes);
                let done = self
                    .rewrite(conn, req.compression, reporter, &batch, state)
                    .await?;
                reporter.progress(&state.progress);
                tokio::time::sleep(pace.pause(done.elapsed, done.wal_bytes)).await;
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
                "update {} set retry = '{{}}', skipped = $1",
                self.progress
            ))
            .bind::<BigInt, _>(skipped as i64)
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
    fn classify_lock_failures_by_sqlstate() {
        assert_eq!(
            Some(LockFailure::Timeout),
            LockFailure::from_sqlstate("55P03")
        );
        assert_eq!(
            Some(LockFailure::Deadlock),
            LockFailure::from_sqlstate("40P01")
        );
        // query_canceled, serialization_failure, and nothing at all
        for sqlstate in ["57014", "40001", ""] {
            assert_eq!(None, LockFailure::from_sqlstate(sqlstate), "{sqlstate}");
        }
    }

    #[test]
    fn pace_by_wal() {
        const MB: u64 = 1_000_000;
        let secs = Duration::from_secs_f64;

        let mut pace = Pace::new(20 * MB);
        assert_eq!(INITIAL_BATCH_SIZE, pace.batch_size());
        // Writing 40 MB of WAL in 0.5s needs a pause of 1.5s for 20 MB/s
        assert_eq!(secs(1.5), pace.adapt(secs(0.5), 40 * MB));
        assert_eq!(2 * INITIAL_BATCH_SIZE, pace.batch_size());
        // Writing less than the limit needs no pause
        assert_eq!(Duration::ZERO, pace.adapt(secs(1.0), 10 * MB));
        // Slow batches get smaller, but never empty
        pace.adapt(secs(4.0), 0);
        assert_eq!(INITIAL_BATCH_SIZE / 2, pace.batch_size());
        for _ in 0..10 {
            pace.adapt(secs(100.0), 0);
        }
        assert_eq!(1, pace.batch_size());
        // Fast batches get bigger, but no bigger than the maximum
        for _ in 0..10 {
            pace.adapt(secs(0.001), 0);
        }
        assert_eq!(MAX_BATCH_SIZE, pace.batch_size());
        // Pausing after a VACUUM does not change the batch size
        assert_eq!(secs(2.0), pace.pause(Duration::ZERO, 40 * MB));
        assert_eq!(MAX_BATCH_SIZE, pace.batch_size());
    }

    #[test]
    fn lock_id_is_number_of_chain() {
        assert_eq!(17, lock_id("chain17").unwrap());
        lock_id("public").unwrap_err();
    }
}
