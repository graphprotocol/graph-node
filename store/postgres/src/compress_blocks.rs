//! Compress blocks that are already in the block cache by rewriting each block
//! where it is stored, a batch at a time, while the chain is in use. A block
//! that a node changes while we work on it keeps what the node wrote

use std::collections::HashSet;
use std::fmt;
use std::time::{Duration, Instant};

use anyhow::anyhow;
use async_trait::async_trait;
use diesel::sql_query;
use diesel::sql_types::{Array, BigInt, Bool, Bytea, Jsonb, Nullable, Text};
use diesel_async::{AsyncConnection as _, RunQueryDsl as _, SimpleAsyncConnection as _};
use graph::prelude::{Error, StoreError, serde_json as json};

use crate::block_compression::{BlockCompression, decompress, is_placeholder};
use crate::vid_batcher::AdaptiveBatchSize;
use crate::{AsyncPgConnection, advisory_lock, catalog, copy};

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

/// The setting in which SQL tells us why it could not take a lock
const LOCK_FAILURE_SETTING: &str = "graph_node.compress_blocks_lock_failure";

pub struct CompressBlocksRequest {
    /// How to store the blocks. With `None`, compressed blocks are
    /// uncompressed
    pub compression: BlockCompression,
    /// How many bytes of WAL to write per second at most
    pub max_wal_rate: u64,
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
}

/// Compress the blocks in the table `{nsp}.blocks`
pub(crate) struct BlocksCompressor {
    nsp: String,
    /// The table with the blocks
    blocks: String,
    /// How far we got
    progress: String,
}

impl BlocksCompressor {
    pub(crate) fn new(nsp: &str) -> Self {
        BlocksCompressor {
            nsp: nsp.to_string(),
            blocks: format!("{nsp}.blocks"),
            progress: format!("{nsp}.compress_blocks_progress"),
        }
    }

    /// The number in the name of the namespace, which is unique in a database
    fn lock_id(&self) -> Result<i32, StoreError> {
        self.nsp
            .trim_start_matches(|c: char| !c.is_ascii_digit())
            .parse()
            .map_err(|_| anyhow!("unexpected name for a namespace: {}", self.nsp).into())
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
        if !catalog::table_has_column(conn, &self.nsp, "blocks", "data_zstd").await? {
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
        let mut pace = Pace::new(req.max_wal_rate);
        while state.progress.next_block <= state.progress.last_block {
            self.wait_for_replicas(conn, reporter).await?;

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
        Ok(state.progress)
    }

    /// Add the column for compressed blocks, and try that several times if
    /// the table is locked
    async fn add_zstd_column(
        &self,
        conn: &mut AsyncPgConnection,
        reporter: &mut dyn CompressBlocksReporter,
    ) -> Result<(), StoreError> {
        let stmt = format!(
            "alter table {} add column if not exists data_zstd bytea, \
                          alter column data_zstd set storage external",
            self.blocks
        );
        let mut attempts = 0;
        loop {
            let failure = conn
                .transaction::<_, StoreError, _>(async |conn| try_lock(conn, &stmt).await)
                .await?;
            let Some(failure) = failure else {
                reporter.message(&format!("added the column data_zstd to {}", self.blocks));
                return Ok(());
            };
            attempts += 1;
            self.locked(reporter, failure, attempts).await?;
        }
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
            BlockCompression::None => "data_zstd",
        };
        let select = format!(
            "select hash, number, xmin::text as xmin, data, {data_zstd} as data_zstd,
                    (pg_column_size(data) + coalesce(pg_column_size(data_zstd), 0))::int8 as size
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
                        set data = coalesce(v.data, b.data), data_zstd = v.data_zstd
                       from unnest($1, $2, $3, $4) as v(hash, xmin, data, data_zstd)
                      where b.hash = v.hash and b.xmin = v.xmin::xid
                     returning b.hash,
                               (pg_column_size(b.data)
                                + coalesce(pg_column_size(b.data_zstd), 0))::int8 as size",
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
                self.wait_for_replicas(conn, reporter).await?;
                let batch = Batch::Hashes(hashes);
                let done = self
                    .rewrite(conn, req.compression, reporter, &batch, state)
                    .await?;
                reporter.progress(&state.progress);
                tokio::time::sleep(pace.pause(done.elapsed, done.wal_bytes)).await;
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
        assert_eq!(17, BlocksCompressor::new("chain17").lock_id().unwrap());
        BlocksCompressor::new("public").lock_id().unwrap_err();
    }
}
