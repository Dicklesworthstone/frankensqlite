//! Paired multi-writer comparator for FrankenSQLite vs live stock SQLite
//! across disjoint, same-page, and hot-key workloads (1/2/4/8 writers) with
//! strict serial-history verification, fresh-reopen persistence proof, and
//! `PRAGMA integrity_check` on every round (GH#549).

use fsqlite::SqliteValue;
use fsqlite::blocking::{Connection as FsqliteBlockingConn, block_on as fsqlite_block_on};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

const BUSY_TIMEOUT_MS: i64 = 5000;
const RETRY_DEADLINE: Duration = Duration::from_secs(10);
const MAX_RETRIES: usize = 2048;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Workload {
    Disjoint,
    SamePage,
    HotKey,
}

impl Workload {
    const fn name(self) -> &'static str {
        match self {
            Self::Disjoint => "disjoint",
            Self::SamePage => "same_page",
            Self::HotKey => "hot_key",
        }
    }

    const fn txns_per_writer(self) -> usize {
        match self {
            Self::Disjoint | Self::SamePage => 100,
            Self::HotKey => 50,
        }
    }
}

#[derive(Debug, Clone)]
enum AckRecord {
    Row {
        table_idx: usize,
        id: i64,
        tid: i64,
        seq: i64,
        payload: String,
    },
    HotTransition {
        before: i64,
        after: i64,
    },
}

/// What one writer thread reports: commits, failures, retries, the latency
/// of each commit, and the rows it was told are committed.
type WriterTally = (usize, usize, usize, Vec<u64>, Vec<AckRecord>);

#[derive(Debug, Clone)]
struct RoundMetrics {
    wall_ms: f64,
    cpu_ms: f64,
    committed: usize,
    failed: usize,
    retries: usize,
    min_per_worker: usize,
    max_per_worker: usize,
    txn_lat_us: Vec<u64>,
    serial_ok: bool,
    integrity_ok: bool,
}

impl RoundMetrics {
    fn tps(&self) -> f64 {
        if self.wall_ms <= 0.0 {
            0.0
        } else {
            (self.committed as f64) / (self.wall_ms / 1000.0)
        }
    }
}

#[cfg(target_os = "linux")]
fn process_cpu_ns() -> u64 {
    nix::time::clock_gettime(nix::time::ClockId::CLOCK_PROCESS_CPUTIME_ID)
        .map(|ts| {
            let secs = u64::try_from(ts.tv_sec()).unwrap_or(0);
            let nanos = u64::try_from(ts.tv_nsec()).unwrap_or(0);
            secs.saturating_mul(1_000_000_000).saturating_add(nanos)
        })
        .unwrap_or(0)
}

#[cfg(not(target_os = "linux"))]
fn process_cpu_ns() -> u64 {
    0
}

fn self_exe_sha256() -> String {
    let Ok(path) = std::env::current_exe() else {
        return "unknown".to_owned();
    };
    let Ok(bytes) = std::fs::read(&path) else {
        return "unknown".to_owned();
    };
    let mut hasher = Sha256::new();
    hasher.update(&bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn fsqlite_is_retryable(err: &fsqlite::FrankenError) -> bool {
    matches!(
        err,
        fsqlite::FrankenError::Busy
            | fsqlite::FrankenError::BusyRecovery
            | fsqlite::FrankenError::BusySnapshot { .. }
            | fsqlite::FrankenError::DatabaseLocked { .. }
            | fsqlite::FrankenError::WriteConflict { .. }
            | fsqlite::FrankenError::SerializationFailure { .. }
            | fsqlite::FrankenError::PageBufferCapacityExhausted { .. }
    )
}

fn rusqlite_is_retryable(err: &rusqlite::Error) -> bool {
    match err {
        rusqlite::Error::SqliteFailure(code, _) => matches!(
            code.code,
            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
        ),
        _ => false,
    }
}

fn backoff_duration(attempt: usize, tid: usize) -> Duration {
    let shift = (attempt / 8).min(5);
    let base_us = 200u64.saturating_mul(1u64 << shift).min(10_000);
    let jitter_us = ((tid as u64)
        .wrapping_mul(137)
        .wrapping_add(attempt as u64 * 53))
        % 300;
    Duration::from_micros(base_us + jitter_us)
}

fn configure_fsqlite(conn: &FsqliteBlockingConn) -> Result<(), String> {
    let async_conn = conn.as_async();
    for sql in [
        "PRAGMA journal_mode = WAL;",
        "PRAGMA synchronous = NORMAL;",
        "PRAGMA fsqlite.concurrent_mode = ON;",
        &format!("PRAGMA busy_timeout = {BUSY_TIMEOUT_MS};"),
        "PRAGMA cache_size = -64000;",
        "PRAGMA wal_autocheckpoint = 1000;",
    ] {
        fsqlite_block_on(async_conn.execute(sql))
            .map_err(|e| format!("fsqlite pragma `{sql}` failed: {e}"))?;
    }
    Ok(())
}

fn configure_rusqlite(conn: &rusqlite::Connection) -> Result<(), String> {
    conn.pragma_update(None, "journal_mode", "WAL")
        .map_err(|e| format!("sqlite WAL: {e}"))?;
    conn.pragma_update(None, "synchronous", "NORMAL")
        .map_err(|e| format!("sqlite sync: {e}"))?;
    conn.busy_timeout(Duration::from_millis(BUSY_TIMEOUT_MS as u64))
        .map_err(|e| format!("sqlite busy_timeout: {e}"))?;
    conn.pragma_update(None, "cache_size", -64000_i64)
        .map_err(|e| format!("sqlite cache_size: {e}"))?;
    conn.pragma_update(None, "wal_autocheckpoint", 1000_i64)
        .map_err(|e| format!("sqlite autocheckpoint: {e}"))?;
    Ok(())
}

fn setup_schema_fsqlite(
    conn: &FsqliteBlockingConn,
    workload: Workload,
    threads: usize,
) -> Result<(), String> {
    let async_conn = conn.as_async();
    match workload {
        Workload::Disjoint => {
            for t in 0..threads {
                fsqlite_block_on(async_conn.execute(&format!(
                    "CREATE TABLE t_{t} (id INTEGER PRIMARY KEY, tid INTEGER, seq INTEGER, payload TEXT);"
                )))
                .map_err(|e| format!("fsqlite create t_{t}: {e}"))?;
            }
        }
        Workload::SamePage => {
            fsqlite_block_on(async_conn.execute(
                "CREATE TABLE shared (id INTEGER PRIMARY KEY, tid INTEGER, seq INTEGER, payload TEXT);",
            ))
            .map_err(|e| format!("fsqlite create shared: {e}"))?;
        }
        Workload::HotKey => {
            fsqlite_block_on(async_conn.execute(
                "CREATE TABLE hot (id INTEGER PRIMARY KEY, val INTEGER NOT NULL, last_tid INTEGER NOT NULL);",
            ))
            .map_err(|e| format!("fsqlite create hot: {e}"))?;
            fsqlite_block_on(
                async_conn.execute("INSERT INTO hot (id, val, last_tid) VALUES (1, 0, -1);"),
            )
            .map_err(|e| format!("fsqlite seed hot: {e}"))?;
        }
    }
    Ok(())
}

fn setup_schema_rusqlite(
    conn: &rusqlite::Connection,
    workload: Workload,
    threads: usize,
) -> Result<(), String> {
    match workload {
        Workload::Disjoint => {
            for t in 0..threads {
                conn.execute(
                    &format!(
                        "CREATE TABLE t_{t} (id INTEGER PRIMARY KEY, tid INTEGER, seq INTEGER, payload TEXT);"
                    ),
                    [],
                )
                .map_err(|e| format!("sqlite create t_{t}: {e}"))?;
            }
        }
        Workload::SamePage => {
            conn.execute(
                "CREATE TABLE shared (id INTEGER PRIMARY KEY, tid INTEGER, seq INTEGER, payload TEXT);",
                [],
            )
            .map_err(|e| format!("sqlite create shared: {e}"))?;
        }
        Workload::HotKey => {
            conn.execute(
                "CREATE TABLE hot (id INTEGER PRIMARY KEY, val INTEGER NOT NULL, last_tid INTEGER NOT NULL);",
                [],
            )
            .map_err(|e| format!("sqlite create hot: {e}"))?;
            conn.execute("INSERT INTO hot (id, val, last_tid) VALUES (1, 0, -1);", [])
                .map_err(|e| format!("sqlite seed hot: {e}"))?;
        }
    }
    Ok(())
}

fn verify_fresh_reopen_sqlite(
    db_path: &Path,
    workload: Workload,
    threads: usize,
    acks: &[AckRecord],
) -> Result<(bool, bool), String> {
    let conn = rusqlite::Connection::open(db_path).map_err(|e| format!("reopen sqlite: {e}"))?;
    let integrity: String = conn
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .map_err(|e| format!("sqlite integrity_check: {e}"))?;
    let integrity_ok = integrity.eq_ignore_ascii_case("ok");

    let serial_ok = match workload {
        Workload::Disjoint => {
            let mut expected: HashMap<(usize, i64), (i64, i64, String)> = HashMap::new();
            for ack in acks {
                if let AckRecord::Row {
                    table_idx,
                    id,
                    tid,
                    seq,
                    payload,
                } = ack
                {
                    expected.insert((*table_idx, *id), (*tid, *seq, payload.clone()));
                }
            }
            let mut observed_total = 0usize;
            let mut all_match = true;
            for t in 0..threads {
                let mut stmt = conn
                    .prepare(&format!("SELECT id, tid, seq, payload FROM t_{t};"))
                    .map_err(|e| format!("verify disjoint t_{t}: {e}"))?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    })
                    .map_err(|e| format!("verify disjoint query: {e}"))?;
                for row in rows {
                    let (id, tid, seq, payload) = row.map_err(|e| format!("row: {e}"))?;
                    observed_total += 1;
                    if expected.get(&(t, id)) != Some(&(tid, seq, payload)) {
                        all_match = false;
                    }
                }
            }
            all_match && observed_total == expected.len()
        }
        Workload::SamePage => {
            let mut expected: HashMap<i64, (i64, i64, String)> = HashMap::new();
            for ack in acks {
                if let AckRecord::Row {
                    id,
                    tid,
                    seq,
                    payload,
                    ..
                } = ack
                {
                    expected.insert(*id, (*tid, *seq, payload.clone()));
                }
            }
            let mut stmt = conn
                .prepare("SELECT id, tid, seq, payload FROM shared;")
                .map_err(|e| format!("verify same_page: {e}"))?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .map_err(|e| format!("verify same_page query: {e}"))?;
            let mut observed_total = 0usize;
            let mut all_match = true;
            for row in rows {
                let (id, tid, seq, payload) = row.map_err(|e| format!("row: {e}"))?;
                observed_total += 1;
                if expected.get(&id) != Some(&(tid, seq, payload)) {
                    all_match = false;
                }
            }
            all_match && observed_total == expected.len()
        }
        Workload::HotKey => {
            let mut transitions: Vec<(i64, i64)> = Vec::with_capacity(acks.len());
            for ack in acks {
                if let AckRecord::HotTransition { before, after } = ack {
                    transitions.push((*before, *after));
                }
            }
            let mut seen_before: HashSet<i64> = HashSet::with_capacity(transitions.len());
            let mut chain_ok = true;
            for &(before, after) in &transitions {
                if after != before + 1 || !seen_before.insert(before) {
                    chain_ok = false;
                }
            }
            for step in 0..(transitions.len() as i64) {
                if !seen_before.contains(&step) {
                    chain_ok = false;
                }
            }
            let final_val: i64 = conn
                .query_row("SELECT val FROM hot WHERE id = 1;", [], |r| r.get(0))
                .map_err(|e| format!("verify hot final_val: {e}"))?;
            chain_ok && final_val == (transitions.len() as i64)
        }
    };

    Ok((serial_ok, integrity_ok))
}

fn verify_fresh_reopen_fsqlite(
    db_path: &Path,
    workload: Workload,
    threads: usize,
    acks: &[AckRecord],
) -> Result<(bool, bool), String> {
    // Reopen through FrankenSQLite itself AND run PRAGMA integrity_check, then
    // also cross-check durability via stock rusqlite on the exact same file.
    let fconn = FsqliteBlockingConn::open(db_path.to_str().expect("utf8 path"))
        .map_err(|e| format!("reopen fsqlite: {e}"))?;
    let f_integrity_rows = fsqlite_block_on(fconn.as_async().query("PRAGMA integrity_check;"))
        .map_err(|e| format!("fsqlite integrity_check: {e}"))?;
    let f_integrity_ok = f_integrity_rows.len() == 1
        && matches!(
            f_integrity_rows[0].values().first(),
            Some(SqliteValue::Text(s)) if s.eq_ignore_ascii_case("ok")
        );
    drop(fconn);

    let (serial_ok, sqlite_integrity_ok) =
        verify_fresh_reopen_sqlite(db_path, workload, threads, acks)?;
    Ok((serial_ok, f_integrity_ok && sqlite_integrity_ok))
}

fn run_fsqlite_round(workload: Workload, threads: usize) -> Result<RoundMetrics, String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db_path = dir.path().join("fsqlite.db");
    let db_str = db_path.to_str().expect("utf8 path").to_owned();

    let setup =
        FsqliteBlockingConn::open(&db_str).map_err(|e| format!("fsqlite setup open: {e}"))?;
    configure_fsqlite(&setup)?;
    setup_schema_fsqlite(&setup, workload, threads)?;

    let txns_per_worker = workload.txns_per_writer();
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let path = db_str.clone();
        let barrier = Arc::clone(&start_barrier);
        handles.push(thread::spawn(move || -> Result<WriterTally, String> {
            let bconn =
                FsqliteBlockingConn::open(&path).map_err(|e| format!("[f t{tid}] open: {e}"))?;
            configure_fsqlite(&bconn)?;
            let conn = bconn.as_async();

            let insert_sql = match workload {
                Workload::Disjoint => {
                    format!("INSERT INTO t_{tid} (id, tid, seq, payload) VALUES (?1, ?2, ?3, ?4);")
                }
                Workload::SamePage => {
                    "INSERT INTO shared (id, tid, seq, payload) VALUES (?1, ?2, ?3, ?4);".to_owned()
                }
                Workload::HotKey => String::new(),
            };
            let insert_stmt = if workload != Workload::HotKey {
                Some(
                    fsqlite_block_on(conn.prepare(&insert_sql))
                        .map_err(|e| format!("[f t{tid}] prepare insert: {e}"))?,
                )
            } else {
                None
            };
            let hot_select = if workload == Workload::HotKey {
                Some(
                    fsqlite_block_on(conn.prepare("SELECT val FROM hot WHERE id = 1;"))
                        .map_err(|e| format!("[f t{tid}] prepare sel: {e}"))?,
                )
            } else {
                None
            };
            let hot_update = if workload == Workload::HotKey {
                Some(
                    fsqlite_block_on(
                        conn.prepare("UPDATE hot SET val = ?1, last_tid = ?2 WHERE id = 1;"),
                    )
                    .map_err(|e| format!("[f t{tid}] prepare upd: {e}"))?,
                )
            } else {
                None
            };

            barrier.wait();

            let mut committed = 0usize;
            let mut failed = 0usize;
            let mut retries = 0usize;
            let mut lats = Vec::with_capacity(txns_per_worker);
            let mut acks = Vec::with_capacity(txns_per_worker);

            for seq in 0..txns_per_worker {
                let txn_start = Instant::now();
                let mut attempt = 0usize;
                let mut done = false;
                while attempt < MAX_RETRIES && txn_start.elapsed() < RETRY_DEADLINE {
                    let res: Result<AckRecord, fsqlite::FrankenError> = (|| {
                        fsqlite_block_on(conn.execute("BEGIN CONCURRENT;"))?;
                        let ack = match workload {
                            Workload::Disjoint => {
                                let id = (tid as i64) * 1_000_000 + (seq as i64) + 1;
                                let payload = format!("f_d_t{tid}_s{seq}");
                                let params = [
                                    SqliteValue::Integer(id),
                                    SqliteValue::Integer(tid as i64),
                                    SqliteValue::Integer(seq as i64),
                                    SqliteValue::Text(payload.clone().into()),
                                ];
                                fsqlite_block_on(
                                    insert_stmt.as_ref().unwrap().execute_with_params(&params),
                                )?;
                                AckRecord::Row {
                                    table_idx: tid,
                                    id,
                                    tid: tid as i64,
                                    seq: seq as i64,
                                    payload,
                                }
                            }
                            Workload::SamePage => {
                                // Interleaved rowids: adjacent keys from all writers share the same B-tree leaf pages.
                                let id = (seq as i64) * 16 + (tid as i64) + 1;
                                let payload = format!("f_s_t{tid}_s{seq}");
                                let params = [
                                    SqliteValue::Integer(id),
                                    SqliteValue::Integer(tid as i64),
                                    SqliteValue::Integer(seq as i64),
                                    SqliteValue::Text(payload.clone().into()),
                                ];
                                fsqlite_block_on(
                                    insert_stmt.as_ref().unwrap().execute_with_params(&params),
                                )?;
                                AckRecord::Row {
                                    table_idx: 0,
                                    id,
                                    tid: tid as i64,
                                    seq: seq as i64,
                                    payload,
                                }
                            }
                            Workload::HotKey => {
                                let rows = fsqlite_block_on(hot_select.as_ref().unwrap().query())?;
                                let before = match rows.first().and_then(|r| r.values().first()) {
                                    Some(SqliteValue::Integer(v)) => *v,
                                    other => {
                                        return Err(fsqlite::FrankenError::internal(format!(
                                            "unexpected hot val: {other:?}"
                                        )));
                                    }
                                };
                                let after = before + 1;
                                let params = [
                                    SqliteValue::Integer(after),
                                    SqliteValue::Integer(tid as i64),
                                ];
                                fsqlite_block_on(
                                    hot_update.as_ref().unwrap().execute_with_params(&params),
                                )?;
                                AckRecord::HotTransition { before, after }
                            }
                        };
                        fsqlite_block_on(conn.execute("COMMIT;"))?;
                        Ok(ack)
                    })();

                    match res {
                        Ok(ack) => {
                            committed += 1;
                            lats.push(txn_start.elapsed().as_micros() as u64);
                            acks.push(ack);
                            done = true;
                            break;
                        }
                        Err(e) if fsqlite_is_retryable(&e) => {
                            let _ = fsqlite_block_on(conn.execute("ROLLBACK;"));
                            attempt += 1;
                            retries += 1;
                            thread::sleep(backoff_duration(attempt, tid));
                        }
                        Err(e) => {
                            let _ = fsqlite_block_on(conn.execute("ROLLBACK;"));
                            return Err(format!("[f t{tid}] fatal error on seq {seq}: {e}"));
                        }
                    }
                }
                if !done {
                    failed += 1;
                }
            }
            Ok((committed, failed, retries, lats, acks))
        }));
    }

    let cpu_start = process_cpu_ns();
    let wall_start = Instant::now();
    start_barrier.wait();

    let mut committed = 0usize;
    let mut failed = 0usize;
    let mut retries = 0usize;
    let mut min_w = usize::MAX;
    let mut max_w = 0usize;
    let mut all_lats = Vec::with_capacity(threads * txns_per_worker);
    let mut all_acks = Vec::with_capacity(threads * txns_per_worker);

    for h in handles {
        let (c, f, r, lats, acks) = h
            .join()
            .map_err(|_| "fsqlite worker panicked".to_owned())??;
        committed += c;
        failed += f;
        retries += r;
        min_w = min_w.min(c);
        max_w = max_w.max(c);
        all_lats.extend(lats);
        all_acks.extend(acks);
    }

    let wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;
    let cpu_ms = process_cpu_ns().saturating_sub(cpu_start) as f64 / 1_000_000.0;
    drop(setup);

    let (serial_ok, integrity_ok) =
        verify_fresh_reopen_fsqlite(&db_path, workload, threads, &all_acks)?;

    Ok(RoundMetrics {
        wall_ms,
        cpu_ms,
        committed,
        failed,
        retries,
        min_per_worker: if min_w == usize::MAX { 0 } else { min_w },
        max_per_worker: max_w,
        txn_lat_us: all_lats,
        serial_ok,
        integrity_ok,
    })
}

fn run_sqlite_round(workload: Workload, threads: usize) -> Result<RoundMetrics, String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db_path = dir.path().join("sqlite.db");

    let setup = rusqlite::Connection::open(&db_path).map_err(|e| format!("sqlite setup: {e}"))?;
    configure_rusqlite(&setup)?;
    setup_schema_rusqlite(&setup, workload, threads)?;

    let txns_per_worker = workload.txns_per_writer();
    let start_barrier = Arc::new(Barrier::new(threads + 1));
    let mut handles = Vec::with_capacity(threads);

    for tid in 0..threads {
        let path = db_path.clone();
        let barrier = Arc::clone(&start_barrier);
        handles.push(thread::spawn(move || -> Result<WriterTally, String> {
            let conn =
                rusqlite::Connection::open(&path).map_err(|e| format!("[s t{tid}] open: {e}"))?;
            configure_rusqlite(&conn)?;

            let insert_sql = match workload {
                Workload::Disjoint => {
                    format!("INSERT INTO t_{tid} (id, tid, seq, payload) VALUES (?1, ?2, ?3, ?4);")
                }
                Workload::SamePage => {
                    "INSERT INTO shared (id, tid, seq, payload) VALUES (?1, ?2, ?3, ?4);".to_owned()
                }
                Workload::HotKey => String::new(),
            };
            let mut insert_stmt = if workload != Workload::HotKey {
                Some(
                    conn.prepare(&insert_sql)
                        .map_err(|e| format!("[s t{tid}] prep ins: {e}"))?,
                )
            } else {
                None
            };
            let mut hot_select = if workload == Workload::HotKey {
                Some(
                    conn.prepare("SELECT val FROM hot WHERE id = 1;")
                        .map_err(|e| format!("[s t{tid}] prep sel: {e}"))?,
                )
            } else {
                None
            };
            let mut hot_update = if workload == Workload::HotKey {
                Some(
                    conn.prepare("UPDATE hot SET val = ?1, last_tid = ?2 WHERE id = 1;")
                        .map_err(|e| format!("[s t{tid}] prep upd: {e}"))?,
                )
            } else {
                None
            };

            barrier.wait();

            let mut committed = 0usize;
            let mut failed = 0usize;
            let mut retries = 0usize;
            let mut lats = Vec::with_capacity(txns_per_worker);
            let mut acks = Vec::with_capacity(txns_per_worker);

            for seq in 0..txns_per_worker {
                let txn_start = Instant::now();
                let mut attempt = 0usize;
                let mut done = false;
                while attempt < MAX_RETRIES && txn_start.elapsed() < RETRY_DEADLINE {
                    let res: Result<AckRecord, rusqlite::Error> = (|| {
                        conn.execute_batch("BEGIN IMMEDIATE;")?;
                        let ack = match workload {
                            Workload::Disjoint => {
                                let id = (tid as i64) * 1_000_000 + (seq as i64) + 1;
                                let payload = format!("s_d_t{tid}_s{seq}");
                                insert_stmt.as_mut().unwrap().execute(rusqlite::params![
                                    id, tid as i64, seq as i64, &payload
                                ])?;
                                AckRecord::Row {
                                    table_idx: tid,
                                    id,
                                    tid: tid as i64,
                                    seq: seq as i64,
                                    payload,
                                }
                            }
                            Workload::SamePage => {
                                let id = (seq as i64) * 16 + (tid as i64) + 1;
                                let payload = format!("s_s_t{tid}_s{seq}");
                                insert_stmt.as_mut().unwrap().execute(rusqlite::params![
                                    id, tid as i64, seq as i64, &payload
                                ])?;
                                AckRecord::Row {
                                    table_idx: 0,
                                    id,
                                    tid: tid as i64,
                                    seq: seq as i64,
                                    payload,
                                }
                            }
                            Workload::HotKey => {
                                let before: i64 =
                                    hot_select.as_mut().unwrap().query_row([], |r| r.get(0))?;
                                let after = before + 1;
                                hot_update
                                    .as_mut()
                                    .unwrap()
                                    .execute(rusqlite::params![after, tid as i64])?;
                                AckRecord::HotTransition { before, after }
                            }
                        };
                        conn.execute_batch("COMMIT;")?;
                        Ok(ack)
                    })();

                    match res {
                        Ok(ack) => {
                            committed += 1;
                            lats.push(txn_start.elapsed().as_micros() as u64);
                            acks.push(ack);
                            done = true;
                            break;
                        }
                        Err(e) if rusqlite_is_retryable(&e) => {
                            let _ = conn.execute_batch("ROLLBACK;");
                            attempt += 1;
                            retries += 1;
                            thread::sleep(Duration::from_millis(1));
                        }
                        Err(e) => {
                            let _ = conn.execute_batch("ROLLBACK;");
                            return Err(format!("[s t{tid}] fatal error on seq {seq}: {e}"));
                        }
                    }
                }
                if !done {
                    failed += 1;
                }
            }
            Ok((committed, failed, retries, lats, acks))
        }));
    }

    let cpu_start = process_cpu_ns();
    let wall_start = Instant::now();
    start_barrier.wait();

    let mut committed = 0usize;
    let mut failed = 0usize;
    let mut retries = 0usize;
    let mut min_w = usize::MAX;
    let mut max_w = 0usize;
    let mut all_lats = Vec::with_capacity(threads * txns_per_worker);
    let mut all_acks = Vec::with_capacity(threads * txns_per_worker);

    for h in handles {
        let (c, f, r, lats, acks) = h
            .join()
            .map_err(|_| "sqlite worker panicked".to_owned())??;
        committed += c;
        failed += f;
        retries += r;
        min_w = min_w.min(c);
        max_w = max_w.max(c);
        all_lats.extend(lats);
        all_acks.extend(acks);
    }

    let wall_ms = wall_start.elapsed().as_secs_f64() * 1000.0;
    let cpu_ms = process_cpu_ns().saturating_sub(cpu_start) as f64 / 1_000_000.0;
    drop(setup);

    let (serial_ok, integrity_ok) =
        verify_fresh_reopen_sqlite(&db_path, workload, threads, &all_acks)?;

    Ok(RoundMetrics {
        wall_ms,
        cpu_ms,
        committed,
        failed,
        retries,
        min_per_worker: if min_w == usize::MAX { 0 } else { min_w },
        max_per_worker: max_w,
        txn_lat_us: all_lats,
        serial_ok,
        integrity_ok,
    })
}

fn percentile_u64(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() - 1) as f64 * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn median_f64(vals: &[f64]) -> f64 {
    let mut s = vals.to_vec();
    s.sort_by(f64::total_cmp);
    if s.is_empty() {
        0.0
    } else if s.len() % 2 == 1 {
        s[s.len() / 2]
    } else {
        f64::midpoint(s[s.len() / 2 - 1], s[s.len() / 2])
    }
}

fn paired_ratio_ci95(ratios: &[f64]) -> (f64, f64, f64) {
    let n = ratios.len();
    if n == 0 {
        return (0.0, 0.0, 0.0);
    }
    let med = median_f64(ratios);
    if n == 1 {
        return (med, med, med);
    }
    let logs: Vec<f64> = ratios.iter().map(|r| r.max(1e-9).ln()).collect();
    let mean = logs.iter().sum::<f64>() / (n as f64);
    let var = logs.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / ((n - 1) as f64);
    let se = (var / (n as f64)).sqrt();
    // Student-t 95% critical values for df = n - 1 (small n).
    let t = match n - 1 {
        1 => 12.706,
        2 => 4.303,
        3 => 3.182,
        4 => 2.776,
        5 => 2.571,
        6 => 2.447,
        7 => 2.365,
        8 => 2.306,
        9 => 2.262,
        _ => 2.131,
    };
    let lo = f64::mul_add(t, -se, mean).exp();
    let hi = f64::mul_add(t, se, mean).exp();
    (med, lo, hi)
}

fn main() {
    let rounds: usize = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(5);

    println!(
        "=== audit549-multiwriter-bench (FrankenSQLite vs live SQLite {}) ===",
        rusqlite::version()
    );
    println!(
        "elf_sha256={} rounds={} cpus={} arch={} pragma=[WAL,synchronous=NORMAL,busy_timeout={}ms,cache_size=-64000,wal_autocheckpoint=1000]",
        self_exe_sha256(),
        rounds,
        thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1),
        std::env::consts::ARCH,
        BUSY_TIMEOUT_MS
    );

    let mut any_verification_failure = false;

    for workload in [Workload::Disjoint, Workload::SamePage, Workload::HotKey] {
        println!(
            "\n--- WORKLOAD: {} ({} txns/writer, paired alternating order, {} rounds) ---",
            workload.name(),
            workload.txns_per_writer(),
            rounds
        );
        for &threads in &[1usize, 2, 4, 8] {
            let mut f_rounds = Vec::with_capacity(rounds);
            let mut s_rounds = Vec::with_capacity(rounds);
            let mut ratios = Vec::with_capacity(rounds);

            for r in 0..rounds {
                let (fm, sm) = if r % 2 == 0 {
                    let s = run_sqlite_round(workload, threads).expect("sqlite round");
                    let f = run_fsqlite_round(workload, threads).expect("fsqlite round");
                    (f, s)
                } else {
                    let f = run_fsqlite_round(workload, threads).expect("fsqlite round");
                    let s = run_sqlite_round(workload, threads).expect("sqlite round");
                    (f, s)
                };
                if !fm.serial_ok || !fm.integrity_ok || !sm.serial_ok || !sm.integrity_ok {
                    any_verification_failure = true;
                }
                ratios.push(fm.tps() / sm.tps().max(1e-9));
                f_rounds.push(fm);
                s_rounds.push(sm);
            }

            let f_tps: Vec<f64> = f_rounds.iter().map(RoundMetrics::tps).collect();
            let s_tps: Vec<f64> = s_rounds.iter().map(RoundMetrics::tps).collect();
            let (ratio_med, ci_lo, ci_hi) = paired_ratio_ci95(&ratios);

            let mut f_lats: Vec<u64> = f_rounds
                .iter()
                .flat_map(|r| r.txn_lat_us.iter().copied())
                .collect();
            let mut s_lats: Vec<u64> = s_rounds
                .iter()
                .flat_map(|r| r.txn_lat_us.iter().copied())
                .collect();
            f_lats.sort_unstable();
            s_lats.sort_unstable();

            let f_committed: usize = f_rounds.iter().map(|r| r.committed).sum();
            let f_failed: usize = f_rounds.iter().map(|r| r.failed).sum();
            let f_retries: usize = f_rounds.iter().map(|r| r.retries).sum();
            let f_min_w = f_rounds.iter().map(|r| r.min_per_worker).min().unwrap_or(0);
            let f_max_w = f_rounds.iter().map(|r| r.max_per_worker).max().unwrap_or(0);
            let f_cpu_us = f_rounds.iter().map(|r| r.cpu_ms).sum::<f64>() * 1000.0
                / (f_committed.max(1) as f64);

            let s_committed: usize = s_rounds.iter().map(|r| r.committed).sum();
            let s_failed: usize = s_rounds.iter().map(|r| r.failed).sum();
            let s_retries: usize = s_rounds.iter().map(|r| r.retries).sum();
            let s_min_w = s_rounds.iter().map(|r| r.min_per_worker).min().unwrap_or(0);
            let s_max_w = s_rounds.iter().map(|r| r.max_per_worker).max().unwrap_or(0);
            let s_cpu_us = s_rounds.iter().map(|r| r.cpu_ms).sum::<f64>() * 1000.0
                / (s_committed.max(1) as f64);

            let f_verified = f_rounds.iter().all(|r| r.serial_ok && r.integrity_ok);
            let s_verified = s_rounds.iter().all(|r| r.serial_ok && r.integrity_ok);

            println!(
                "{:<9} {:>1}w | fsqlite: tps={:>8.1} p50={:>5}us p99={:>6}us cpu={:>5.1}us/tx ok={}/{} fail={} retries={} worker=[{}..{}] serial+ic={} | sqlite: tps={:>8.1} p50={:>5}us p99={:>6}us cpu={:>5.1}us/tx ok={}/{} fail={} retries={} worker=[{}..{}] serial+ic={} | F/C={:.2}x [{:.2}x..{:.2}x]",
                workload.name(),
                threads,
                median_f64(&f_tps),
                percentile_u64(&f_lats, 0.50),
                percentile_u64(&f_lats, 0.99),
                f_cpu_us,
                f_committed,
                rounds * threads * workload.txns_per_writer(),
                f_failed,
                f_retries,
                f_min_w,
                f_max_w,
                f_verified,
                median_f64(&s_tps),
                percentile_u64(&s_lats, 0.50),
                percentile_u64(&s_lats, 0.99),
                s_cpu_us,
                s_committed,
                rounds * threads * workload.txns_per_writer(),
                s_failed,
                s_retries,
                s_min_w,
                s_max_w,
                s_verified,
                ratio_med,
                ci_lo,
                ci_hi
            );
        }
    }

    assert!(
        !any_verification_failure,
        "serial-history or integrity_check verification failed"
    );
    println!("\nAUDIT549_MULTIWRITER_VERIFIED_OK");
}
