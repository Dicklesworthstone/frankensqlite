//! SQLite (C SQLite) executor for OpLogs.
//!
//! This module executes an [`crate::oplog::OpLog`] against stock SQLite via
//! `rusqlite` (bundled libsqlite3) with configurable concurrency and
//! retry-on-busy instrumentation.
//!
//! The design goal is *reproducible differential testing*: given the same OpLog
//! and fixture DB file, both the FrankenSQLite executor and this executor
//! should apply identical logical effects. Physical file layout is handled by
//! separate canonicalization steps (VACUUM/exports) in other beads.

use std::path::Path;
use std::sync::{Barrier, Mutex};
use std::time::{Duration, Instant};

use rusqlite::ffi::ErrorCode;
use rusqlite::types::Value;
use rusqlite::{Connection, Transaction, TransactionBehavior, params_from_iter};

use crate::oplog::{ExpectedResult, OpKind, OpLog, OpRecord};
use crate::report::{CorrectnessReport, EngineRunReport};
use crate::{E2eError, E2eResult};

/// How the C SQLite executor opens each transaction batch (bd-5p6y2).
///
/// `Deferred` is a plain `BEGIN`: the write lock is taken by the first write.
/// `Immediate` takes it at `BEGIN IMMEDIATE`, as SQLite's documentation
/// advises for writers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteBeginMode {
    Deferred,
    Immediate,
}

impl SqliteBeginMode {
    /// The CLI and receipt spelling.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Deferred => "deferred",
            Self::Immediate => "immediate",
        }
    }

    const fn behavior(self) -> TransactionBehavior {
        match self {
            Self::Deferred => TransactionBehavior::Deferred,
            Self::Immediate => TransactionBehavior::Immediate,
        }
    }
}

/// Whether the C SQLite executor's application serializes its own writers
/// (bd-5p6y2).
///
/// `AppMutex` is one in-process mutex per run, held from BEGIN
/// through COMMIT of every batch and released before any retry sleep, so a
/// waiting writer wakes as soon as the previous one commits. With `None`,
/// every wait for SQLite's single write lock is SQLite's busy handler
/// (`busy_timeout_ms`) or, with a zero timeout, this executor's own retry
/// backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqliteWriterLock {
    None,
    AppMutex,
}

impl SqliteWriterLock {
    /// The CLI and receipt spelling.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::AppMutex => "app-mutex",
        }
    }
}

/// Execution configuration for the C SQLite (rusqlite) OpLog executor.
#[derive(Debug, Clone)]
pub struct SqliteExecConfig {
    /// PRAGMA statements executed once per worker connection before running,
    /// after `busy_timeout_ms` is applied (so a `busy_timeout` PRAGMA here
    /// wins over it).
    ///
    /// Each entry should be a complete statement, e.g. `"PRAGMA journal_mode=WAL;"`.
    pub pragmas: Vec<String>,

    /// How each transaction batch begins (bd-5p6y2).
    pub begin_mode: SqliteBeginMode,

    /// Whether writers are serialized by an in-process mutex (bd-5p6y2).
    pub writer_lock: SqliteWriterLock,

    /// SQLite's own busy handler timeout, applied to every connection before
    /// `pragmas`. Zero leaves every busy wait to this executor's retry
    /// backoff.
    pub busy_timeout_ms: u32,

    /// Maximum number of retries for a single transaction batch when SQLite
    /// returns `SQLITE_BUSY` / `SQLITE_LOCKED`.
    pub max_busy_retries: u32,

    /// Base backoff applied after each busy retry.
    pub busy_backoff: Duration,

    /// Maximum backoff cap.
    pub busy_backoff_max: Duration,

    /// Run `PRAGMA integrity_check` after the workload completes and populate
    /// [`CorrectnessReport::integrity_check_ok`].  Defaults to `true`.
    pub run_integrity_check: bool,
}

/// The stock writer discipline (`begin_mode`, `writer_lock`,
/// `busy_timeout_ms`) a run uses: the best measured on bd-5p6y2 by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SqliteWriterDiscipline {
    pub begin_mode: SqliteBeginMode,
    pub writer_lock: SqliteWriterLock,
    pub busy_timeout_ms: u32,
}

impl SqliteWriterDiscipline {
    /// The best stock writer discipline measured on bd-5p6y2.
    ///
    /// `BEGIN IMMEDIATE` under the writer mutex with busy_timeout=5000 behind
    /// it had the best median in 20 of 27 cells (three workloads, three
    /// fixtures, c1/c4/c8, 15 runs each, thinkstation1) and every c4 and c8
    /// cell; nothing beat it outside the run ranges. At c8 on
    /// hot_page_contention it ran 24-28k ops/s, against 1.0-1.5k for the
    /// discipline before (busy handler off, 2-250 ms backoff) and 4.1k for
    /// `BEGIN IMMEDIATE` with the busy handler alone.
    pub const BEST: Self = Self {
        begin_mode: SqliteBeginMode::Immediate,
        writer_lock: SqliteWriterLock::AppMutex,
        busy_timeout_ms: 5_000,
    };

    /// The discipline before bd-5p6y2.
    ///
    /// A deferred `BEGIN`, SQLite's busy handler off (`busy_timeout=0`), and
    /// this executor's own backoff of 2, 4, 8 ... 250 ms on every
    /// SQLITE_BUSY. Kept as a labeled diagnostic and for the harness tests
    /// that count every busy event themselves.
    pub const LEGACY_INSTRUMENTED: Self = Self {
        begin_mode: SqliteBeginMode::Deferred,
        writer_lock: SqliteWriterLock::None,
        busy_timeout_ms: 0,
    };

    /// `best-default` or `diagnostic`, for run receipts.
    #[must_use]
    pub fn role(self) -> &'static str {
        if self == Self::BEST {
            "best-default"
        } else {
            "diagnostic"
        }
    }

    /// `<role>:<begin>:<lock>:busy_timeout=<ms>`.
    #[must_use]
    pub fn receipt(self) -> String {
        format!(
            "{}:{}:{}:busy_timeout={}",
            self.role(),
            self.begin_mode.label(),
            self.writer_lock.label(),
            self.busy_timeout_ms
        )
    }
}

impl SqliteExecConfig {
    /// The writer discipline this configuration runs.
    #[must_use]
    pub const fn writer_discipline(&self) -> SqliteWriterDiscipline {
        SqliteWriterDiscipline {
            begin_mode: self.begin_mode,
            writer_lock: self.writer_lock,
            busy_timeout_ms: self.busy_timeout_ms,
        }
    }

    /// This configuration with `discipline`'s BEGIN mode, writer lock and
    /// busy timeout.
    #[must_use]
    pub fn with_writer_discipline(self, discipline: SqliteWriterDiscipline) -> Self {
        Self {
            begin_mode: discipline.begin_mode,
            writer_lock: discipline.writer_lock,
            busy_timeout_ms: discipline.busy_timeout_ms,
            ..self
        }
    }
}

impl Default for SqliteExecConfig {
    fn default() -> Self {
        let best = SqliteWriterDiscipline::BEST;
        Self {
            pragmas: vec![
                "PRAGMA journal_mode=WAL;".to_owned(),
                "PRAGMA synchronous=NORMAL;".to_owned(),
                "PRAGMA temp_store=MEMORY;".to_owned(),
            ],
            begin_mode: best.begin_mode,
            writer_lock: best.writer_lock,
            busy_timeout_ms: best.busy_timeout_ms,
            max_busy_retries: 10_000,
            busy_backoff: Duration::from_millis(1),
            busy_backoff_max: Duration::from_millis(250),
            run_integrity_check: true,
        }
    }
}

#[derive(Debug, Clone)]
struct WorkerStats {
    ops_ok: u64,
    ops_err: u64,
    retries: u64,
    aborts: u64,
    error: Option<String>,
    /// When the worker finished its last batch, before its connection closed
    /// (bd-jlznj): the end of the timed window.
    workload_finished: Option<Instant>,
}

/// The two rendezvous of a parallel run (bd-jlznj): every worker opens and
/// configures its connection before `configured`, and the timed window opens
/// at `start`. The coordinating thread takes part in both.
struct WorkerBarriers {
    configured: Barrier,
    start: Barrier,
}

impl WorkerBarriers {
    fn new(worker_count: u16) -> Self {
        let parties = usize::from(worker_count) + 1;
        Self {
            configured: Barrier::new(parties),
            start: Barrier::new(parties),
        }
    }

    /// A worker that failed to open or configure still releases both
    /// rendezvous, so the run reports its error instead of hanging.
    fn pass_both(&self) {
        self.configured.wait();
        self.start.wait();
    }
}

/// The timed window of a parallel run (bd-jlznj): from `started` (the start
/// rendezvous) to the last worker's finish stamp. A worker without a stamp
/// (open or configuration failed, or it panicked) ends the window at `joined`.
pub(crate) fn workload_window(
    finished: impl IntoIterator<Item = Option<Instant>>,
    started: Instant,
    joined: Instant,
) -> Duration {
    finished
        .into_iter()
        .map(|stamp| stamp.unwrap_or(joined))
        .max()
        .unwrap_or(joined)
        .saturating_duration_since(started)
}

/// A probe for which connection runs each worker's batches (bd-jlznj): setup
/// creates a TEMP table, which only the connection that created it can see,
/// and every worker inserts one row into it.
#[cfg(test)]
pub(crate) fn connection_local_probe_oplog(worker_count: u16) -> OpLog {
    use crate::oplog::{ConcurrencyModel, OpLogHeader, RngSpec};

    let mut records = vec![OpRecord {
        op_id: 0,
        worker: 0,
        kind: OpKind::Sql {
            statement: "CREATE TEMP TABLE setup_local(id INTEGER PRIMARY KEY);".to_owned(),
        },
        expected: None,
    }];
    for worker in 0..worker_count {
        for kind in [
            OpKind::Begin,
            OpKind::Sql {
                statement: format!("INSERT INTO setup_local(id) VALUES ({worker});"),
            },
            OpKind::Commit,
        ] {
            let op_id = u64::try_from(records.len()).unwrap_or(u64::MAX);
            records.push(OpRecord {
                op_id,
                worker,
                kind,
                expected: None,
            });
        }
    }
    OpLog {
        header: OpLogHeader {
            fixture_id: "connection-local-probe".to_owned(),
            seed: 1,
            rng: RngSpec::default(),
            concurrency: ConcurrencyModel {
                worker_count,
                transaction_size: 1,
                commit_order_policy: "free".to_owned(),
            },
            preset: None,
        },
        records,
    }
}

/// Run an OpLog against C SQLite with concurrent worker threads.
///
/// - Uses one rusqlite `Connection` per worker (opened inside the worker thread);
///   with one worker, the setup connection runs the workload.
/// - Times only the workload: opening, configuring and closing connections
///   fall outside `wall_time_ns`, as in the FrankenSQLite executor (bd-jlznj).
/// - Retries whole transaction batches on `SQLITE_BUSY` / `SQLITE_LOCKED`.
///
/// # Errors
///
/// Returns an error only for setup failures (e.g. cannot open DB). Per-worker
/// execution failures are returned in the [`EngineRunReport::error`] field.
#[allow(clippy::too_many_lines)]
pub fn run_oplog_sqlite(
    db_path: &Path,
    oplog: &OpLog,
    config: &SqliteExecConfig,
) -> E2eResult<EngineRunReport> {
    let worker_count = oplog.header.concurrency.worker_count;
    if worker_count == 0 {
        return Err(E2eError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "oplog worker_count=0",
        )));
    }

    if db_path == Path::new(":memory:") {
        return run_oplog_sqlite_in_memory(oplog, config);
    }

    // Extract leading SQL-only records as global setup (DDL/PRAGMAs).
    let setup_len = oplog
        .records
        .iter()
        .take_while(|r| matches!(&r.kind, OpKind::Sql { .. }))
        .count();

    // Run setup SQL on a single connection first (bd-jlznj). As in the
    // FrankenSQLite executor, it stays open until every worker has finished:
    // closing the last connection deletes the `-wal`, and the first worker
    // COMMIT would then re-create it inside the timed window. With one worker,
    // it also runs the workload, as FrankenSQLite's one-worker path does.
    let mut setup_conn = Connection::open(db_path)?;
    apply_pragmas(&setup_conn, config)?;
    for rec in &oplog.records[..setup_len] {
        if let OpKind::Sql { statement } = &rec.kind {
            setup_conn.execute_batch(statement)?;
        }
    }

    // Partition remaining records by worker.
    let mut per_worker: Vec<Vec<OpRecord>> = vec![Vec::new(); usize::from(worker_count)];
    for rec in oplog.records.iter().skip(setup_len) {
        let idx = usize::from(rec.worker);
        if idx >= per_worker.len() {
            return Err(E2eError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "oplog record worker={} out of range (worker_count={worker_count})",
                    rec.worker
                ),
            )));
        }
        per_worker[idx].push(rec.clone());
    }

    // bd-jlznj: the timed window opens once every worker's connection is open
    // and configured, and closes when the last worker finishes its last batch,
    // before any connection closes (the last close checkpoints the WAL). The
    // FrankenSQLite executor times the same span.
    let (worker_stats, wall) = if worker_count == 1 {
        let started = Instant::now();
        let stats = replay_worker_batches_serially(&mut setup_conn, &per_worker[0], config);
        (vec![stats], started.elapsed())
    } else {
        // bd-5p6y2: one writer mutex per run when the application serializes
        // its writers.
        let writer_mutex = Mutex::new(());
        let writer_lock =
            (config.writer_lock == SqliteWriterLock::AppMutex).then_some(&writer_mutex);
        let barriers = WorkerBarriers::new(worker_count);
        let (worker_stats, started, joined) = std::thread::scope(|s| {
            let mut joins = Vec::with_capacity(usize::from(worker_count));
            for w in 0..worker_count {
                let records = per_worker[usize::from(w)].clone();
                let cfg = config.clone();
                let db = db_path.to_path_buf();
                let barriers_ref = &barriers;
                joins.push(
                    s.spawn(move || run_worker(&db, w, &records, barriers_ref, writer_lock, &cfg)),
                );
            }
            barriers.configured.wait();
            let started = Instant::now();
            barriers.start.wait();
            let stats: Vec<WorkerStats> = joins
                .into_iter()
                .map(|j| {
                    j.join().unwrap_or_else(|_| WorkerStats {
                        ops_ok: 0,
                        ops_err: 0,
                        retries: 0,
                        aborts: 0,
                        error: Some("worker thread panicked".to_owned()),
                        workload_finished: None,
                    })
                })
                .collect();
            (stats, started, Instant::now())
        });
        let wall = workload_window(
            worker_stats.iter().map(|stats| stats.workload_finished),
            started,
            joined,
        );
        (worker_stats, wall)
    };
    // The last close checkpoints the WAL, after the timed window.
    drop(setup_conn);

    let wall_ms = duration_to_u64_ms(wall);
    let wall_secs = wall.as_secs_f64();

    let ops_ok = worker_stats.iter().map(|s| s.ops_ok).sum::<u64>();
    let ops_err = worker_stats.iter().map(|s| s.ops_err).sum::<u64>();
    let retries = worker_stats.iter().map(|s| s.retries).sum::<u64>();
    let aborts = worker_stats.iter().map(|s| s.aborts).sum::<u64>();

    let error = worker_stats
        .iter()
        .find_map(|s| s.error.clone())
        .or_else(|| {
            if ops_err > 0 {
                Some(format!("ops_err={ops_err}"))
            } else {
                None
            }
        });

    let ops_total = ops_ok + ops_err;
    #[allow(clippy::cast_precision_loss)]
    let ops_per_sec = if wall_secs > 0.0 {
        (ops_ok as f64) / wall_secs
    } else {
        0.0
    };

    let integrity_check_ok = if config.run_integrity_check {
        Some(run_integrity_check_sqlite(db_path))
    } else {
        None
    };

    Ok(EngineRunReport {
        wall_time_ns: u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX),
        wall_time_ms: wall_ms,
        ops_total,
        ops_per_sec,
        retries,
        aborts,
        correctness: CorrectnessReport {
            raw_sha256_match: None,
            dump_match: None,
            canonical_sha256_match: None,
            integrity_check_ok,
            raw_sha256: None,
            canonical_sha256: None,
            logical_sha256: None,
            notes: Some(stock_writers_note(config)),
        },
        latency_ms: None,
        first_failure_diagnostic: error.clone(),
        error,
        storage_wiring: None,
        runtime_phase_timing: None,
        hot_path_profile: None,
    })
}

fn run_oplog_sqlite_in_memory(
    oplog: &OpLog,
    config: &SqliteExecConfig,
) -> E2eResult<EngineRunReport> {
    let worker_count = oplog.header.concurrency.worker_count;
    let setup_len = oplog
        .records
        .iter()
        .take_while(|record| matches!(&record.kind, OpKind::Sql { .. }))
        .count();

    let mut conn = Connection::open(":memory:")?;
    apply_pragmas(&conn, config)?;
    for rec in &oplog.records[..setup_len] {
        if let OpKind::Sql { statement } = &rec.kind {
            conn.execute_batch(statement)?;
        }
    }

    let mut per_worker: Vec<Vec<OpRecord>> = vec![Vec::new(); usize::from(worker_count)];
    for rec in oplog.records.iter().skip(setup_len) {
        let idx = usize::from(rec.worker);
        if idx >= per_worker.len() {
            return Err(E2eError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "oplog record worker={} out of range (worker_count={worker_count})",
                    rec.worker
                ),
            )));
        }
        per_worker[idx].push(rec.clone());
    }

    let started = Instant::now();
    let mut stats = WorkerStats {
        ops_ok: 0,
        ops_err: 0,
        retries: 0,
        aborts: 0,
        error: None,
        workload_finished: None,
    };

    for records in &per_worker {
        let worker_stats = replay_worker_batches_serially(&mut conn, records, config);
        stats.ops_ok = stats.ops_ok.saturating_add(worker_stats.ops_ok);
        stats.ops_err = stats.ops_err.saturating_add(worker_stats.ops_err);
        stats.retries = stats.retries.saturating_add(worker_stats.retries);
        stats.aborts = stats.aborts.saturating_add(worker_stats.aborts);
        if stats.error.is_none() {
            stats.error = worker_stats.error;
        }
    }

    let wall = started.elapsed();
    let wall_ms = duration_to_u64_ms(wall);
    let wall_secs = wall.as_secs_f64();
    let ops_total = stats.ops_ok + stats.ops_err;
    #[allow(clippy::cast_precision_loss)]
    let ops_per_sec = if wall_secs > 0.0 {
        (stats.ops_ok as f64) / wall_secs
    } else {
        0.0
    };

    Ok(EngineRunReport {
        wall_time_ns: u64::try_from(wall.as_nanos()).unwrap_or(u64::MAX),
        wall_time_ms: wall_ms,
        ops_total,
        ops_per_sec,
        retries: stats.retries,
        aborts: stats.aborts,
        correctness: CorrectnessReport {
            raw_sha256_match: None,
            dump_match: None,
            canonical_sha256_match: None,
            integrity_check_ok: None,
            raw_sha256: None,
            canonical_sha256: None,
            logical_sha256: None,
            notes: Some(stock_writers_note(config)),
        },
        latency_ms: None,
        first_failure_diagnostic: stats.error.clone(),
        error: stats
            .error
            .or_else(|| (stats.ops_err > 0).then(|| format!("ops_err={}", stats.ops_err))),
        storage_wiring: None,
        runtime_phase_timing: None,
        hot_path_profile: None,
    })
}

/// The run receipt for the stock arm's writer discipline (bd-5p6y2), e.g.
/// `stock_writers=best-default:immediate:app-mutex:busy_timeout=5000`.
fn stock_writers_note(config: &SqliteExecConfig) -> String {
    format!("stock_writers={}", config.writer_discipline().receipt())
}

/// Run `PRAGMA integrity_check` on the database at `db_path`.
///
/// Opens a fresh connection, checkpoints the WAL, then executes the pragma.
/// Returns `true` if the only result row is the string `"ok"`.
/// Returns `false` on any integrity error or if the connection/query fails.
pub fn run_integrity_check_sqlite(db_path: &Path) -> bool {
    let Ok(conn) = Connection::open(db_path) else {
        return false;
    };
    // Checkpoint WAL before checking so the integrity check covers all data.
    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");

    let result: Result<String, _> =
        conn.pragma_query_value(None, "integrity_check", |row| row.get(0));
    matches!(result, Ok(ref msg) if msg == "ok")
}

fn run_worker(
    db_path: &Path,
    worker_id: u16,
    records: &[OpRecord],
    barriers: &WorkerBarriers,
    writer_lock: Option<&Mutex<()>>,
    config: &SqliteExecConfig,
) -> WorkerStats {
    let mut stats = WorkerStats {
        ops_ok: 0,
        ops_err: 0,
        retries: 0,
        aborts: 0,
        error: None,
        workload_finished: None,
    };

    let mut conn = match Connection::open(db_path) {
        Ok(c) => c,
        Err(e) => {
            stats.error = Some(format!("worker {worker_id} open failed: {e}"));
            barriers.pass_both();
            return stats;
        }
    };

    if let Err(e) = apply_pragmas(&conn, config) {
        stats.error = Some(format!("worker {worker_id} pragmas failed: {e}"));
        barriers.pass_both();
        return stats;
    }

    let batches = split_into_batches(records);

    // Every worker starts at once, which also aligns them for contention.
    barriers.pass_both();

    for batch in batches {
        if stats.error.is_some() {
            break;
        }

        let mut attempt: u32 = 0;
        loop {
            // bd-5p6y2: the writer mutex covers BEGIN through COMMIT of a
            // writing batch and is released before any retry sleep.
            let outcome = {
                let _writer_guard = writer_lock.filter(|_| batch.writes()).map(|lock| {
                    lock.lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                });
                execute_batch(&mut conn, &batch, config.begin_mode)
            };
            match outcome {
                Ok((ok, err)) => {
                    stats.ops_ok += ok;
                    stats.ops_err += err;
                    break;
                }
                Err(BatchError::Busy(msg)) => {
                    stats.retries += 1;
                    stats.aborts += 1;
                    attempt = attempt.saturating_add(1);
                    if attempt > config.max_busy_retries {
                        stats.error = Some(format!(
                            "worker {worker_id}: exceeded max_busy_retries={} (last={msg})",
                            config.max_busy_retries
                        ));
                        break;
                    }
                    std::thread::sleep(backoff_duration(config, attempt));
                }
                Err(BatchError::Fatal(msg)) => {
                    stats.error = Some(format!("worker {worker_id}: {msg}"));
                    break;
                }
            }
        }
    }

    // Stamped before `conn` drops: its close is outside the timed window.
    stats.workload_finished = Some(Instant::now());
    stats
}

fn replay_worker_batches_serially(
    conn: &mut Connection,
    records: &[OpRecord],
    config: &SqliteExecConfig,
) -> WorkerStats {
    let mut stats = WorkerStats {
        ops_ok: 0,
        ops_err: 0,
        retries: 0,
        aborts: 0,
        error: None,
        workload_finished: None,
    };

    for batch in split_into_batches(records) {
        if stats.error.is_some() {
            break;
        }

        let mut attempt = 0_u32;
        loop {
            match execute_batch(conn, &batch, config.begin_mode) {
                Ok((ok, err)) => {
                    stats.ops_ok = stats.ops_ok.saturating_add(ok);
                    stats.ops_err = stats.ops_err.saturating_add(err);
                    break;
                }
                Err(BatchError::Busy(msg)) => {
                    stats.retries = stats.retries.saturating_add(1);
                    stats.aborts = stats.aborts.saturating_add(1);
                    attempt = attempt.saturating_add(1);
                    if attempt > config.max_busy_retries {
                        stats.error = Some(format!(
                            "exceeded max_busy_retries={} (last={msg})",
                            config.max_busy_retries
                        ));
                        break;
                    }
                    std::thread::sleep(backoff_duration(config, attempt));
                }
                Err(BatchError::Fatal(msg)) => {
                    stats.error = Some(msg);
                    break;
                }
            }
        }
    }

    stats
}

fn apply_pragmas(conn: &Connection, config: &SqliteExecConfig) -> Result<(), rusqlite::Error> {
    conn.busy_timeout(Duration::from_millis(u64::from(config.busy_timeout_ms)))?;
    for p in &config.pragmas {
        let mut attempt = 0;
        loop {
            match conn.execute_batch(p) {
                Ok(()) => break,
                Err(rusqlite::Error::SqliteFailure(err, msg))
                    if err.code == rusqlite::ErrorCode::DatabaseBusy =>
                {
                    attempt += 1;
                    if attempt > config.max_busy_retries {
                        return Err(rusqlite::Error::SqliteFailure(err, msg));
                    }
                    std::thread::sleep(backoff_duration(config, attempt));
                }
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct Batch {
    ops: Vec<OpRecord>,
    commit: bool,
}

impl Batch {
    /// Whether any operation writes. A read-only batch takes neither
    /// `BEGIN IMMEDIATE` nor the writer mutex (bd-5p6y2): an application that
    /// serializes its writers lets its readers run.
    fn writes(&self) -> bool {
        self.ops.iter().any(|op| match &op.kind {
            OpKind::Sql { statement } => !statement
                .split_whitespace()
                .next()
                .is_some_and(|word| word.eq_ignore_ascii_case("SELECT")),
            OpKind::Insert { .. } | OpKind::Update { .. } => true,
            OpKind::Begin | OpKind::Commit | OpKind::Rollback => false,
        })
    }
}

fn split_into_batches(records: &[OpRecord]) -> Vec<Batch> {
    let mut out = Vec::new();
    let mut in_txn = false;
    let mut current = Vec::new();

    for rec in records {
        match rec.kind {
            OpKind::Begin => {
                // Flush any prior autocommit ops.
                if !current.is_empty() {
                    out.push(Batch {
                        ops: std::mem::take(&mut current),
                        commit: true,
                    });
                }
                in_txn = true;
            }
            OpKind::Commit => {
                out.push(Batch {
                    ops: std::mem::take(&mut current),
                    commit: true,
                });
                in_txn = false;
            }
            OpKind::Rollback => {
                out.push(Batch {
                    ops: std::mem::take(&mut current),
                    commit: false,
                });
                in_txn = false;
            }
            _ => {
                current.push(rec.clone());
                if !in_txn && !current.is_empty() {
                    // Autocommit mode: one op per batch.
                    out.push(Batch {
                        ops: std::mem::take(&mut current),
                        commit: true,
                    });
                }
            }
        }
    }

    if !current.is_empty() {
        out.push(Batch {
            ops: current,
            commit: true,
        });
    }

    out
}

#[derive(Debug)]
enum BatchError {
    Busy(String),
    Fatal(String),
}

fn execute_batch(
    conn: &mut Connection,
    batch: &Batch,
    begin_mode: SqliteBeginMode,
) -> Result<(u64, u64), BatchError> {
    let begin_mode = if batch.writes() {
        begin_mode
    } else {
        SqliteBeginMode::Deferred
    };
    let tx = conn
        .transaction_with_behavior(begin_mode.behavior())
        .map_err(|e| classify_rusqlite_error(&e))?;

    let mut ok: u64 = 0;

    for op in &batch.ops {
        match execute_op(&tx, op) {
            Ok(()) => ok = ok.saturating_add(1),
            Err(OpError::Busy(msg)) => return Err(BatchError::Busy(msg)),
            Err(OpError::Fatal(msg)) => return Err(BatchError::Fatal(msg)),
        }
    }

    if batch.commit {
        tx.commit().map_err(|e| classify_rusqlite_error(&e))?;
    } else {
        // Rollback by dropping the transaction.
        drop(tx);
    }

    Ok((ok, 0))
}

#[derive(Debug)]
enum OpError {
    Busy(String),
    Fatal(String),
}

fn execute_op(tx: &Transaction<'_>, op: &OpRecord) -> Result<(), OpError> {
    match &op.kind {
        OpKind::Sql { statement } => execute_sql_stmt(tx, statement, op.expected.as_ref()),
        OpKind::Insert { table, key, values } => {
            execute_structured_insert(tx, table, *key, values, op.expected.as_ref())
        }
        OpKind::Update { table, key, values } => {
            execute_structured_update(tx, table, *key, values, op.expected.as_ref())
        }
        OpKind::Begin | OpKind::Commit | OpKind::Rollback => Ok(()),
    }
}

fn execute_sql_stmt(
    tx: &Transaction<'_>,
    statement: &str,
    expected: Option<&ExpectedResult>,
) -> Result<(), OpError> {
    let trimmed = statement.trim();
    let is_query = trimmed
        .split_whitespace()
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("SELECT"));

    if is_query {
        match query_row_count(tx, trimmed) {
            Ok(rc) => {
                if matches!(expected, Some(ExpectedResult::Error)) {
                    return Err(OpError::Fatal(format!(
                        "expected error, but query succeeded: `{trimmed}`"
                    )));
                }
                if let Some(ExpectedResult::RowCount(n)) = expected
                    && rc != *n
                {
                    return Err(OpError::Fatal(format!(
                        "rowcount mismatch: expected {n}, got {rc} for `{trimmed}`"
                    )));
                }
                Ok(())
            }
            Err(e) => {
                if matches!(expected, Some(ExpectedResult::Error)) {
                    Ok(())
                } else {
                    Err(classify_rusqlite_error_as_op(&e))
                }
            }
        }
    } else {
        match tx.execute(trimmed, []) {
            Ok(affected) => {
                if matches!(expected, Some(ExpectedResult::Error)) {
                    return Err(OpError::Fatal(format!(
                        "expected error, but statement succeeded: `{trimmed}`"
                    )));
                }
                if let Some(ExpectedResult::AffectedRows(n)) = expected
                    && affected != *n
                {
                    return Err(OpError::Fatal(format!(
                        "affected mismatch: expected {n}, got {affected} for `{trimmed}`"
                    )));
                }
                Ok(())
            }
            Err(e) => {
                if matches!(expected, Some(ExpectedResult::Error)) {
                    Ok(())
                } else {
                    Err(classify_rusqlite_error_as_op(&e))
                }
            }
        }
    }
}

fn execute_structured_insert(
    tx: &Transaction<'_>,
    table: &str,
    key: i64,
    values: &[(String, String)],
    expected: Option<&ExpectedResult>,
) -> Result<(), OpError> {
    let mut cols = Vec::with_capacity(values.len() + 1);
    let mut params: Vec<Value> = Vec::with_capacity(values.len() + 1);

    cols.push("\"id\"".to_owned());
    params.push(Value::Integer(key));

    for (col, v) in values {
        cols.push(format!("\"{}\"", escape_ident(col)));
        params.push(parse_sql_value(v));
    }

    let placeholders: Vec<String> = (1..=params.len()).map(|i| format!("?{i}")).collect();
    let sql = format!(
        "INSERT INTO \"{}\" ({}) VALUES ({})",
        escape_ident(table),
        cols.join(", "),
        placeholders.join(", ")
    );

    match tx.execute(&sql, params_from_iter(params)) {
        Ok(affected) => {
            if matches!(expected, Some(ExpectedResult::Error)) {
                return Err(OpError::Fatal(format!(
                    "expected error, but statement succeeded: `{sql}`"
                )));
            }
            if let Some(ExpectedResult::AffectedRows(n)) = expected
                && affected != *n
            {
                return Err(OpError::Fatal(format!(
                    "affected mismatch: expected {n}, got {affected} for `{sql}`"
                )));
            }
            Ok(())
        }
        Err(e) => {
            if matches!(expected, Some(ExpectedResult::Error)) {
                Ok(())
            } else {
                Err(classify_rusqlite_error_as_op(&e))
            }
        }
    }
}

fn execute_structured_update(
    tx: &Transaction<'_>,
    table: &str,
    key: i64,
    values: &[(String, String)],
    expected: Option<&ExpectedResult>,
) -> Result<(), OpError> {
    let mut sets = Vec::with_capacity(values.len());
    let mut params: Vec<Value> = Vec::with_capacity(values.len() + 1);

    // Param 1 is key.
    params.push(Value::Integer(key));

    for (idx, (col, v)) in values.iter().enumerate() {
        // Params start at ?2 for SET values.
        let p = idx + 2;
        sets.push(format!("\"{}\"=?{p}", escape_ident(col)));
        params.push(parse_sql_value(v));
    }

    let sql = format!(
        "UPDATE \"{}\" SET {} WHERE id=?1",
        escape_ident(table),
        sets.join(", ")
    );

    match tx.execute(&sql, params_from_iter(params)) {
        Ok(affected) => {
            if matches!(expected, Some(ExpectedResult::Error)) {
                return Err(OpError::Fatal(format!(
                    "expected error, but statement succeeded: `{sql}`"
                )));
            }
            if let Some(ExpectedResult::AffectedRows(n)) = expected
                && affected != *n
            {
                return Err(OpError::Fatal(format!(
                    "affected mismatch: expected {n}, got {affected} for `{sql}`"
                )));
            }
            Ok(())
        }
        Err(e) => {
            if matches!(expected, Some(ExpectedResult::Error)) {
                Ok(())
            } else {
                Err(classify_rusqlite_error_as_op(&e))
            }
        }
    }
}

fn query_row_count(tx: &Transaction<'_>, sql: &str) -> Result<usize, rusqlite::Error> {
    let mut stmt = tx.prepare(sql)?;
    let mut rows = stmt.query([])?;
    let mut count: usize = 0;
    while rows.next()?.is_some() {
        count = count.saturating_add(1);
    }
    Ok(count)
}

fn escape_ident(s: &str) -> String {
    s.replace('"', "\"\"")
}

fn parse_sql_value(s: &str) -> Value {
    if s.eq_ignore_ascii_case("null") {
        return Value::Null;
    }

    // Try integer first, then float, then text.
    if let Ok(i) = s.parse::<i64>() {
        return Value::Integer(i);
    }
    if let Ok(f) = s.parse::<f64>()
        && f.is_finite()
    {
        return Value::Real(f);
    }

    Value::Text(s.to_owned())
}

fn classify_rusqlite_error(err: &rusqlite::Error) -> BatchError {
    let code = err.sqlite_error_code();
    if matches!(
        code,
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    ) {
        BatchError::Busy(err.to_string())
    } else {
        BatchError::Fatal(err.to_string())
    }
}

fn classify_rusqlite_error_as_op(err: &rusqlite::Error) -> OpError {
    let code = err.sqlite_error_code();
    if matches!(
        code,
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    ) {
        OpError::Busy(err.to_string())
    } else {
        OpError::Fatal(err.to_string())
    }
}

fn backoff_duration(config: &SqliteExecConfig, attempt: u32) -> Duration {
    // Exponential backoff with cap.  Uses microsecond granularity so that
    // sub-millisecond base backoffs (e.g. 200µs) are not truncated to zero.
    let shift = attempt.min(31);
    let base_us = duration_to_u64_us(config.busy_backoff);
    let max_us = duration_to_u64_us(config.busy_backoff_max);
    let factor = 1_u64 << shift;
    let raw = base_us.saturating_mul(factor);
    Duration::from_micros(raw.min(max_us))
}

fn duration_to_u64_us(d: Duration) -> u64 {
    u64::try_from(d.as_micros()).unwrap_or(u64::MAX)
}

fn duration_to_u64_ms(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::oplog::{
        ConcurrencyModel, OpKind, OpLog, OpLogHeader, OpRecord, RngSpec,
        commutative_inserts_disjoint_keys_expected_rows, preset_commutative_inserts_disjoint_keys,
    };

    #[test]
    fn test_run_oplog_sqlite_basic_concurrent() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("test.db");

        // Start from an empty DB file.
        Connection::open(&db_path).unwrap();

        let worker_count = 4;
        let rows_per_worker = 25;
        let oplog = preset_commutative_inserts_disjoint_keys(
            "test-fixture",
            1,
            worker_count,
            rows_per_worker,
        );
        let report = run_oplog_sqlite(&db_path, &oplog, &SqliteExecConfig::default()).unwrap();
        assert!(report.error.is_none(), "error={:?}", report.error);
        assert!(report.ops_total > 0);

        // Verify row count is as expected.
        let conn = Connection::open(&db_path).unwrap();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM t0", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            count,
            i64::try_from(commutative_inserts_disjoint_keys_expected_rows(
                worker_count,
                rows_per_worker
            ))
            .unwrap()
        );
    }

    /// bd-5p6y2: every stock writer discipline applies the hot-page workload
    /// exactly (every worker's last round wins nothing it should not: the
    /// counters hold a value written in the last round) with integrity ok, and
    /// the run receipt names the discipline. Under the writer mutex no batch
    /// ever meets SQLITE_BUSY, so retries are exactly 0. Negative case: the
    /// legacy discipline (busy handler off) is a labeled diagnostic, never the
    /// best default, and its receipt says so.
    #[test]
    fn every_stock_writer_discipline_applies_hot_page_contention_exactly() {
        let worker_count = 4_u16;
        let rounds = 6_u32;
        let disciplines = [
            SqliteWriterDiscipline::LEGACY_INSTRUMENTED,
            SqliteWriterDiscipline {
                begin_mode: SqliteBeginMode::Immediate,
                writer_lock: SqliteWriterLock::None,
                busy_timeout_ms: 5_000,
            },
            SqliteWriterDiscipline {
                begin_mode: SqliteBeginMode::Immediate,
                writer_lock: SqliteWriterLock::AppMutex,
                busy_timeout_ms: 5_000,
            },
        ];
        for discipline in disciplines {
            let dir = tempfile::tempdir().unwrap();
            let db_path = dir.path().join("hot.db");
            Connection::open(&db_path).unwrap();
            let oplog =
                crate::oplog::preset_hot_page_contention("test-fixture", 42, worker_count, rounds);
            let config = SqliteExecConfig::default().with_writer_discipline(discipline);
            let report = run_oplog_sqlite(&db_path, &oplog, &config).unwrap();
            assert!(report.error.is_none(), "{discipline:?}: {:?}", report.error);
            assert_eq!(report.correctness.integrity_check_ok, Some(true));
            assert_eq!(
                report.ops_total,
                u64::from(worker_count) * u64::from(rounds) * 10,
                "{discipline:?}"
            );
            assert_eq!(
                report.correctness.notes.as_deref(),
                Some(format!("stock_writers={}", discipline.receipt()).as_str())
            );
            if discipline.writer_lock == SqliteWriterLock::AppMutex {
                assert_eq!(
                    report.retries, 0,
                    "the writer mutex leaves nothing to retry"
                );
            }
            let conn = Connection::open(&db_path).unwrap();
            let last_round_floor = i64::from(rounds - 1) * i64::from(worker_count);
            let stale: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM hot WHERE counter < ?1",
                    [last_round_floor],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(stale, 0, "{discipline:?}: a counter missed the last round");
        }
        assert_eq!(
            SqliteWriterDiscipline::LEGACY_INSTRUMENTED.role(),
            "diagnostic"
        );
        assert_eq!(
            SqliteWriterDiscipline::BEST.receipt(),
            "best-default:immediate:app-mutex:busy_timeout=5000"
        );
        assert_eq!(
            SqliteExecConfig::default().writer_discipline(),
            SqliteWriterDiscipline::BEST
        );
    }

    /// bd-5p6y2: a read-only batch takes neither `BEGIN IMMEDIATE` nor the
    /// writer mutex. Negative case: a batch with any INSERT, UPDATE or
    /// non-SELECT statement writes.
    #[test]
    fn only_batches_with_a_write_count_as_writers() {
        let op = |kind| OpRecord {
            op_id: 0,
            worker: 0,
            kind,
            expected: None,
        };
        let select = || {
            op(OpKind::Sql {
                statement: "  select count(*) FROM hot".to_owned(),
            })
        };
        let read_only = Batch {
            ops: vec![select(), select()],
            commit: true,
        };
        assert!(!read_only.writes());
        for write in [
            op(OpKind::Sql {
                statement: "UPDATE hot SET counter = 1".to_owned(),
            }),
            op(OpKind::Insert {
                table: "hot".to_owned(),
                key: 1,
                values: Vec::new(),
            }),
            op(OpKind::Update {
                table: "hot".to_owned(),
                key: 1,
                values: Vec::new(),
            }),
        ] {
            let batch = Batch {
                ops: vec![select(), write],
                commit: true,
            };
            assert!(batch.writes());
        }
    }

    #[test]
    fn test_run_oplog_sqlite_in_memory_replays_with_single_connection() {
        let oplog = preset_commutative_inserts_disjoint_keys("test-fixture", 101, 4, 25);
        let report =
            run_oplog_sqlite(Path::new(":memory:"), &oplog, &SqliteExecConfig::default()).unwrap();

        assert!(report.error.is_none(), "error={:?}", report.error);
        assert!(report.ops_total > 0);
        assert_eq!(
            report.correctness.integrity_check_ok, None,
            "in-memory replays should not claim file-backed integrity_check coverage"
        );
    }

    #[test]
    fn integrity_check_populates_report() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("integrity.db");
        Connection::open(&db_path).unwrap();

        let oplog = preset_commutative_inserts_disjoint_keys("test-fixture", 99, 1, 10);
        let report = run_oplog_sqlite(&db_path, &oplog, &SqliteExecConfig::default()).unwrap();

        assert_eq!(
            report.correctness.integrity_check_ok,
            Some(true),
            "healthy database should pass integrity_check"
        );
    }

    #[test]
    fn integrity_check_disabled_leaves_none() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("no_ic.db");
        Connection::open(&db_path).unwrap();

        let oplog = preset_commutative_inserts_disjoint_keys("test-fixture", 7, 1, 5);
        let config = SqliteExecConfig {
            run_integrity_check: false,
            ..SqliteExecConfig::default()
        };
        let report = run_oplog_sqlite(&db_path, &oplog, &config).unwrap();

        assert_eq!(
            report.correctness.integrity_check_ok, None,
            "integrity_check_ok should be None when disabled"
        );
    }

    #[test]
    fn run_deterministic_transform_sqlite() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("dt_sqlite.db");

        let oplog = crate::oplog::preset_deterministic_transform("dt-sqlite", 42, 30);
        let report = run_oplog_sqlite(&db_path, &oplog, &SqliteExecConfig::default()).unwrap();

        assert!(report.error.is_none(), "error={:?}", report.error);
        assert!(report.ops_total > 100);
        assert_eq!(
            report.correctness.integrity_check_ok,
            Some(true),
            "DB should pass integrity_check after deterministic transform"
        );
    }

    #[test]
    fn run_integrity_check_on_healthy_db() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("healthy.db");
        let conn = Connection::open(&db_path).unwrap();
        conn.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES(1);")
            .unwrap();
        drop(conn);

        assert!(
            run_integrity_check_sqlite(&db_path),
            "healthy database should pass"
        );
    }

    #[test]
    fn execute_sql_stmt_expected_error_behavior() {
        let mut conn = Connection::open_in_memory().unwrap();
        let tx = conn.transaction().unwrap();
        let expected = ExpectedResult::Error;

        assert!(execute_sql_stmt(&tx, "SELECT * FROM no_such_table;", Some(&expected)).is_ok());
        assert!(execute_sql_stmt(&tx, "SELECT 1;", Some(&expected)).is_err());

        drop(tx);
    }

    #[test]
    fn run_oplog_sqlite_expected_error_is_counted_success() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("expected_error.db");
        Connection::open(&db_path).unwrap();

        let oplog = OpLog {
            header: OpLogHeader {
                fixture_id: "sqlite-expected-error".to_owned(),
                seed: 2,
                rng: RngSpec::default(),
                concurrency: ConcurrencyModel {
                    worker_count: 1,
                    transaction_size: 1,
                    commit_order_policy: "deterministic".to_owned(),
                },
                preset: None,
            },
            records: vec![
                OpRecord {
                    op_id: 0,
                    worker: 0,
                    kind: OpKind::Sql {
                        statement: "CREATE TABLE t0(id INTEGER PRIMARY KEY);".to_owned(),
                    },
                    expected: None,
                },
                OpRecord {
                    op_id: 1,
                    worker: 0,
                    kind: OpKind::Begin,
                    expected: None,
                },
                OpRecord {
                    op_id: 2,
                    worker: 0,
                    kind: OpKind::Sql {
                        statement: "SELECT * FROM no_such_table;".to_owned(),
                    },
                    expected: Some(ExpectedResult::Error),
                },
                OpRecord {
                    op_id: 3,
                    worker: 0,
                    kind: OpKind::Commit,
                    expected: None,
                },
            ],
        };

        let report = run_oplog_sqlite(&db_path, &oplog, &SqliteExecConfig::default()).unwrap();
        assert!(report.error.is_none(), "error={:?}", report.error);
        assert_eq!(report.ops_total, 1);
    }

    /// bd-jlznj: with one worker the stock arm runs the workload on the
    /// connection that ran the setup, as FrankenSQLite's one-worker path does,
    /// so no worker open sits on either side of the comparison. Negative case:
    /// with two workers each opens its own connection, which cannot see the
    /// setup connection's TEMP table.
    #[test]
    fn one_worker_runs_its_batches_on_the_setup_connection() {
        let dir = tempfile::tempdir().unwrap();
        let one = run_oplog_sqlite(
            &dir.path().join("one_worker.db"),
            &connection_local_probe_oplog(1),
            &SqliteExecConfig::default(),
        )
        .unwrap();
        assert!(one.error.is_none(), "error={:?}", one.error);
        assert_eq!(one.ops_total, 1);

        let two = run_oplog_sqlite(
            &dir.path().join("two_workers.db"),
            &connection_local_probe_oplog(2),
            &SqliteExecConfig::default(),
        )
        .unwrap();
        assert!(
            two.error
                .as_deref()
                .is_some_and(|error| error.contains("setup_local")),
            "worker connections must not see the setup connection's TEMP table: {:?}",
            two.error
        );
    }

    /// bd-jlznj: the parallel timed window ends at the last worker's finish
    /// stamp, not at the join (which follows every connection close). Negative
    /// case: a window that ran to the join would read 50 ms here.
    #[test]
    fn workload_window_ends_at_the_last_finish_stamp() {
        let started = Instant::now();
        let first = started + Duration::from_millis(3);
        let last = started + Duration::from_millis(7);
        let joined = started + Duration::from_millis(50);
        assert_eq!(
            workload_window([Some(first), Some(last)], started, joined),
            Duration::from_millis(7)
        );
        assert_eq!(
            workload_window([Some(first), None], started, joined),
            Duration::from_millis(50),
            "a worker without a stamp ends the window at the join"
        );
        assert_eq!(
            workload_window(std::iter::empty(), started, joined),
            Duration::from_millis(50)
        );
    }

    #[test]
    fn backoff_duration_sub_millisecond_base() {
        let config = SqliteExecConfig {
            busy_backoff: Duration::from_micros(200),
            busy_backoff_max: Duration::from_millis(2),
            ..SqliteExecConfig::default()
        };
        // Attempt 1: 200µs * 2 = 400µs
        let d1 = backoff_duration(&config, 1);
        assert_eq!(d1, Duration::from_micros(400));
        // Attempt 3: 200µs * 8 = 1600µs
        let d3 = backoff_duration(&config, 3);
        assert_eq!(d3, Duration::from_micros(1600));
        // Attempt 4: 200µs * 16 = 3200µs → capped at 2000µs
        let d4 = backoff_duration(&config, 4);
        assert_eq!(d4, Duration::from_millis(2));
    }

    #[test]
    fn backoff_duration_millisecond_base() {
        let config = SqliteExecConfig::default();
        // Default: base=1ms, max=250ms
        let d0 = backoff_duration(&config, 0);
        assert_eq!(d0, Duration::from_millis(1));
        let d1 = backoff_duration(&config, 1);
        assert_eq!(d1, Duration::from_millis(2));
        // Attempt 8: 1ms * 256 = 256ms → capped at 250ms
        let d8 = backoff_duration(&config, 8);
        assert_eq!(d8, Duration::from_millis(250));
    }
}
