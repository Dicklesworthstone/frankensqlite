//! Correctness test: concurrent multi-thread writes with logical equivalence.
//!
//! Bead: bd-244z
//!
//! Spawns multiple writer threads on C SQLite (via rusqlite, using a temp
//! file with WAL mode), then verifies FrankenSQLite produces the same
//! logical result when executing the same operations sequentially.
//!
//! FrankenSQLite's MVCC concurrent writer path is not yet wired to the
//! persistence layer, so this test validates **logical equivalence**: the
//! final set of rows produced by the same set of operations must be
//! identical regardless of execution order or concurrency model.
//!
//! For C SQLite, true multi-threaded concurrent writes are exercised
//! (each thread opens its own connection to a shared WAL-mode file).
#![recursion_limit = "512"]

use std::sync::{Arc, Barrier};
use std::thread;

use serde_json::json;

const BEAD_ID: &str = "bd-244z";
const SCENARIO_COMPLETENESS_BEAD_ID: &str = "bd-mblr.4";
const SCENARIO_COMPLETENESS_REPLAY: &str = "cargo test -p fsqlite-e2e --test correctness_concurrent_writes -- --nocapture --test-threads=1";
const SEED_CONCURRENT_WRITES_2T: u64 = 0x006D_626C_722E_3402;
const SEED_CONCURRENT_WRITES_4T: u64 = 0x006D_626C_722E_3403;
const SEED_CONCURRENT_WRITES_8T: u64 = 0x006D_626C_722E_3404;
const SEED_CONCURRENT_WRITES_NO_LOSS: u64 = 0x006D_626C_722E_3405;

// ─── Helpers ───────────────────────────────────────────────────────────

fn emit_scenario_completeness_log(
    test_name: &str,
    seed: u64,
    phase: &str,
    extra: serde_json::Value,
) {
    eprintln!(
        "SCENARIO_COMPLETENESS:{}",
        json!({
            "bead_id": SCENARIO_COMPLETENESS_BEAD_ID,
            "seed": seed,
            "replay_command": SCENARIO_COMPLETENESS_REPLAY,
            "test_name": test_name,
            "phase": phase,
            "extra": extra
        })
    );
}

fn row_summary(rows: &[(i64, String, i64)]) -> serde_json::Value {
    let first_row = rows.first().map(|(id, name, val)| {
        json!({
            "id": id,
            "name": name,
            "val": val,
        })
    });
    let last_row = rows.last().map(|(id, name, val)| {
        json!({
            "id": id,
            "name": name,
            "val": val,
        })
    });

    json!({
        "row_count": rows.len(),
        "min_id": rows.first().map(|(id, _, _)| *id),
        "max_id": rows.last().map(|(id, _, _)| *id),
        "first_row": first_row,
        "last_row": last_row,
    })
}

/// Query all rows from the test table, returning sorted by id.
fn query_sorted(conn: &rusqlite::Connection) -> Vec<(i64, String, i64)> {
    let mut stmt = conn
        .prepare("SELECT id, name, val FROM concurrent_test ORDER BY id")
        .unwrap();
    stmt.query_map([], |row| {
        Ok((
            row.get::<_, i64>(0).unwrap(),
            row.get::<_, String>(1).unwrap(),
            row.get::<_, i64>(2).unwrap(),
        ))
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

/// Query all rows from the FrankenSQLite test table.
async fn frank_query_sorted(conn: &fsqlite::Connection) -> Vec<(i64, String, i64)> {
    let rows = conn
        .query("SELECT id, name, val FROM concurrent_test ORDER BY id")
        .await
        .unwrap();
    rows.iter()
        .map(|r| {
            let vals = r.values();
            let id = match &vals[0] {
                fsqlite_types::value::SqliteValue::Integer(i) => *i,
                other => {
                    assert!(
                        matches!(other, fsqlite_types::value::SqliteValue::Integer(_)),
                        "expected Integer for id, got {other:?}"
                    );
                    0
                }
            };
            let name = match &vals[1] {
                fsqlite_types::value::SqliteValue::Text(s) => s.to_string(),
                other => {
                    assert!(
                        matches!(other, fsqlite_types::value::SqliteValue::Text(_)),
                        "expected Text for name, got {other:?}"
                    );
                    String::new()
                }
            };
            let val = match &vals[2] {
                fsqlite_types::value::SqliteValue::Integer(i) => *i,
                other => {
                    assert!(
                        matches!(other, fsqlite_types::value::SqliteValue::Integer(_)),
                        "expected Integer for val, got {other:?}"
                    );
                    0
                }
            };
            (id, name, val)
        })
        .collect()
}

/// Generate INSERT statements for a thread's non-overlapping key range.
fn gen_thread_inserts(thread_id: usize, count: usize, range_size: usize) -> Vec<String> {
    let base = thread_id * range_size;
    (0..count)
        .map(|i| {
            let id = base + i;
            let name = format!("t{thread_id}_row{i}");
            #[allow(clippy::cast_possible_wrap)]
            let val = (id * 7 + 13) as i64;
            format!("INSERT INTO concurrent_test VALUES ({id}, '{name}', {val})")
        })
        .collect()
}

// ─── Tests ─────────────────────────────────────────────────────────────

#[test]
fn concurrent_writes_2_threads_disjoint_keys() {
    asupersync::test_utils::run_test(|| async {
        concurrent_writes_n_threads(
            "concurrent_writes_2_threads_disjoint_keys",
            SEED_CONCURRENT_WRITES_2T,
            2,
            500,
        )
        .await;
    });
}

#[test]
fn concurrent_writes_4_threads_disjoint_keys() {
    asupersync::test_utils::run_test(|| async {
        concurrent_writes_n_threads(
            "concurrent_writes_4_threads_disjoint_keys",
            SEED_CONCURRENT_WRITES_4T,
            4,
            250,
        )
        .await;
    });
}

#[test]
fn concurrent_writes_8_threads_disjoint_keys() {
    asupersync::test_utils::run_test(|| async {
        concurrent_writes_n_threads(
            "concurrent_writes_8_threads_disjoint_keys",
            SEED_CONCURRENT_WRITES_8T,
            8,
            125,
        )
        .await;
    });
}

async fn concurrent_writes_n_threads(
    test_name: &str,
    seed: u64,
    n_threads: usize,
    ops_per_thread: usize,
) {
    let range_size = 10_000; // non-overlapping ranges
    let total_expected = n_threads * ops_per_thread;

    // ── C SQLite: true concurrent writes via temp file ──
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let db_path = tmp.path().to_str().unwrap().to_owned();

    {
        let setup = rusqlite::Connection::open(&db_path).unwrap();
        setup
            .execute_batch(
                "PRAGMA journal_mode=WAL;\
                 CREATE TABLE concurrent_test (id INTEGER PRIMARY KEY, name TEXT, val INTEGER);",
            )
            .unwrap();
    }

    let barrier = Arc::new(Barrier::new(n_threads));
    let handles: Vec<_> = (0..n_threads)
        .map(|tid| {
            let path = db_path.clone();
            let bar = barrier.clone();
            let stmts = gen_thread_inserts(tid, ops_per_thread, range_size);
            thread::spawn(move || {
                let conn = rusqlite::Connection::open(&path).unwrap();
                conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;")
                    .unwrap();
                bar.wait();
                conn.execute_batch("BEGIN;").unwrap();
                for sql in &stmts {
                    conn.execute(sql, []).unwrap();
                }
                conn.execute_batch("COMMIT;").unwrap();
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let csqlite_conn = rusqlite::Connection::open(&db_path).unwrap();
    let csqlite_rows = query_sorted(&csqlite_conn);
    let frank = fsqlite::Connection::open(":memory:").await.unwrap();

    // ── FrankenSQLite: sequential execution (same operations) ──
    frank
        .execute("CREATE TABLE concurrent_test (id INTEGER PRIMARY KEY, name TEXT, val INTEGER)")
        .await
        .unwrap();

    for tid in 0..n_threads {
        let stmts = gen_thread_inserts(tid, ops_per_thread, range_size);
        frank.execute("BEGIN").await.unwrap();
        for sql in &stmts {
            frank.execute(sql).await.unwrap();
        }
        frank.execute("COMMIT").await.unwrap();
    }

    let frank_rows = frank_query_sorted(&frank).await;
    let logically_equivalent = csqlite_rows == frank_rows;

    emit_scenario_completeness_log(
        test_name,
        seed,
        "result",
        json!({
            "scenario_bead_id": BEAD_ID,
            "threads": n_threads,
            "ops_per_thread": ops_per_thread,
            "range_size": range_size,
            "total_expected": total_expected,
            "logical_equivalence": logically_equivalent,
            "csqlite": row_summary(&csqlite_rows),
            "fsqlite": row_summary(&frank_rows),
        }),
    );

    assert_eq!(
        csqlite_rows.len(),
        total_expected,
        "C SQLite row count mismatch"
    );
    assert_eq!(
        frank_rows.len(),
        total_expected,
        "FrankenSQLite row count mismatch"
    );

    // ── Compare logical equivalence ──
    assert_eq!(
        csqlite_rows,
        frank_rows,
        "logical equivalence failed: {n_threads} threads x {ops_per_thread} ops\n  \
         csqlite has {} rows, fsqlite has {} rows",
        csqlite_rows.len(),
        frank_rows.len()
    );
}

#[test]
fn concurrent_writes_verify_no_data_loss() {
    // 4 threads, 200 ops each, verify every single row is present.
    let n_threads = 4;
    let ops_per_thread = 200;
    let range_size = 10_000;

    let tmp = tempfile::NamedTempFile::new().unwrap();
    let db_path = tmp.path().to_str().unwrap().to_owned();

    {
        let setup = rusqlite::Connection::open(&db_path).unwrap();
        setup
            .execute_batch(
                "PRAGMA journal_mode=WAL;\
                 CREATE TABLE concurrent_test (id INTEGER PRIMARY KEY, name TEXT, val INTEGER);",
            )
            .unwrap();
    }

    let barrier = Arc::new(Barrier::new(n_threads));
    let handles: Vec<_> = (0..n_threads)
        .map(|tid| {
            let path = db_path.clone();
            let bar = barrier.clone();
            let stmts = gen_thread_inserts(tid, ops_per_thread, range_size);
            thread::spawn(move || -> rusqlite::Result<()> {
                let conn = rusqlite::Connection::open(&path)?;
                conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;")?;
                bar.wait();
                for sql in &stmts {
                    loop {
                        match conn.execute(sql, []) {
                            Ok(_) => break,
                            Err(e) if e.to_string().contains("database is locked") => {
                                thread::sleep(std::time::Duration::from_millis(1));
                            }
                            Err(e) => return Err(e),
                        }
                    }
                }
                Ok(())
            })
        })
        .collect();

    for h in handles {
        let r = h.join().unwrap();
        assert!(r.is_ok(), "worker thread error: {r:?}");
    }

    let conn = rusqlite::Connection::open(&db_path).unwrap();
    let rows = query_sorted(&conn);

    let mut missing_ids = Vec::new();
    for tid in 0..n_threads {
        for i in 0..ops_per_thread {
            #[allow(clippy::cast_possible_wrap)]
            let expected_id = (tid * range_size + i) as i64;
            if !rows.iter().any(|(id, _, _)| *id == expected_id) {
                missing_ids.push(expected_id);
            }
        }
    }

    emit_scenario_completeness_log(
        "concurrent_writes_verify_no_data_loss",
        SEED_CONCURRENT_WRITES_NO_LOSS,
        "result",
        json!({
            "scenario_bead_id": BEAD_ID,
            "threads": n_threads,
            "ops_per_thread": ops_per_thread,
            "range_size": range_size,
            "row_summary": row_summary(&rows),
            "missing_id_count": missing_ids.len(),
            "missing_id_sample": missing_ids.iter().take(8).copied().collect::<Vec<_>>(),
        }),
    );

    assert!(
        missing_ids.is_empty(),
        "missing row ids detected: {:?}",
        missing_ids.iter().take(8).copied().collect::<Vec<_>>()
    );
    assert_eq!(rows.len(), n_threads * ops_per_thread);
}

fn bd_qlc7z_retry_exec(
    conn: &fsqlite::blocking::Connection,
    sql: &str,
    params: &[fsqlite_types::value::SqliteValue],
) -> Result<usize, fsqlite_error::FrankenError> {
    if params.is_empty() {
        fsqlite::blocking::block_on(conn.as_async().execute(sql))
    } else {
        fsqlite::blocking::block_on(conn.as_async().execute_with_params(sql, params))
    }
}

fn bd_qlc7z_query_i64(
    conn: &fsqlite::blocking::Connection,
    sql: &str,
) -> Result<i64, fsqlite_error::FrankenError> {
    let rows = fsqlite::blocking::block_on(conn.as_async().query(sql))?;
    let val = rows
        .first()
        .and_then(|r| r.values().first())
        .and_then(fsqlite_types::value::SqliteValue::as_integer)
        .unwrap_or(0);
    Ok(val)
}

fn bd_qlc7z_query_text(
    conn: &fsqlite::blocking::Connection,
    sql: &str,
) -> Result<String, fsqlite_error::FrankenError> {
    let rows = fsqlite::blocking::block_on(conn.as_async().query(sql))?;
    let val = rows
        .first()
        .and_then(|r| r.values().first())
        .and_then(fsqlite_types::value::SqliteValue::as_text)
        .unwrap_or("")
        .to_owned();
    Ok(val)
}

fn bd_qlc7z_run_fsqlite_writers(
    db_path: &std::path::Path,
    threads: usize,
    batches_per_thread: usize,
    rows_per_batch: usize,
    payload_bytes: usize,
    spawn_readers: bool,
) -> (u64, u64, i64, u64) {
    let db_str = db_path.to_str().expect("utf-8 temp path").to_owned();
    {
        let setup = fsqlite::blocking::Connection::open(&db_str).expect("open setup fsqlite conn");
        assert!(
            setup.as_async().is_concurrent_mode_default(),
            "concurrent_mode_default must remain ON"
        );
        bd_qlc7z_retry_exec(&setup, "PRAGMA journal_mode=WAL;", &[]).unwrap();
        bd_qlc7z_retry_exec(&setup, "PRAGMA synchronous=NORMAL;", &[]).unwrap();
        bd_qlc7z_retry_exec(&setup, "PRAGMA busy_timeout=15000;", &[]).unwrap();
        for w in 0..threads {
            let ddl = format!(
                "CREATE TABLE t_{w} (id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL, payload TEXT NOT NULL);"
            );
            bd_qlc7z_retry_exec(&setup, &ddl, &[]).unwrap();
        }
    }

    let fallbacks_before = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    let payload = "x".repeat(payload_bytes);
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader_count = if spawn_readers { 4 } else { 0 };
    let barrier = Arc::new(Barrier::new(threads + reader_count));

    let reader_handles: Vec<_> = (0..reader_count)
        .map(|rid| {
            let path = db_str.clone();
            let bar = Arc::clone(&barrier);
            let done_flag = Arc::clone(&done);
            thread::spawn(move || -> u64 {
                let conn = fsqlite::blocking::Connection::open(&path).expect("open reader");
                bd_qlc7z_retry_exec(&conn, "PRAGMA busy_timeout=15000;", &[]).unwrap();
                let mut last_seen = vec![0_i64; threads];
                let mut snapshots_checked = 0_u64;
                bar.wait();
                while !done_flag.load(std::sync::atomic::Ordering::Acquire) {
                    let t_idx = (rid * 17 + usize::try_from(snapshots_checked).unwrap_or(0)) % threads;
                    let sql = format!("SELECT count(*) FROM t_{t_idx};");
                    if let Ok(cnt) = bd_qlc7z_query_i64(&conn, &sql) {
                        let batch_sz = i64::try_from(rows_per_batch).expect("batch size fits i64");
                        assert_eq!(
                            cnt % batch_sz,
                            0,
                            "torn published snapshot observed on t_{t_idx}: count={cnt} not multiple of {batch_sz}"
                        );
                        assert!(
                            cnt >= last_seen[t_idx],
                            "published snapshot regressed on t_{t_idx}: prev={} cur={cnt}",
                            last_seen[t_idx]
                        );
                        last_seen[t_idx] = cnt;
                        snapshots_checked += 1;
                    }
                    thread::yield_now();
                }
                snapshots_checked
            })
        })
        .collect();

    let writer_handles: Vec<_> = (0..threads)
        .map(|tid| {
            let path = db_str.clone();
            let bar = Arc::clone(&barrier);
            let body = payload.clone();
            thread::spawn(move || -> (u64, u64) {
                let conn = fsqlite::blocking::Connection::open(&path).expect("open writer");
                assert!(
                    conn.as_async().is_concurrent_mode_default(),
                    "writer concurrent_mode_default must remain ON"
                );
                bd_qlc7z_retry_exec(&conn, "PRAGMA synchronous=NORMAL;", &[]).unwrap();
                bd_qlc7z_retry_exec(&conn, "PRAGMA busy_timeout=15000;", &[]).unwrap();
                let insert_sql =
                    format!("INSERT INTO t_{tid} (id, batch_id, payload) VALUES (?1, ?2, ?3);");
                let stmt = fsqlite::blocking::block_on(conn.as_async().prepare(&insert_sql))
                    .expect("prepare insert");
                let mut committed_txns = 0_u64;
                let mut retries = 0_u64;
                bar.wait();
                for batch in 0..batches_per_thread {
                    let mut attempt = 0_u32;
                    loop {
                        let res: Result<(), fsqlite_error::FrankenError> = (|| {
                            bd_qlc7z_retry_exec(&conn, "BEGIN CONCURRENT;", &[])?;
                            for r in 0..rows_per_batch {
                                let row_id =
                                    i64::try_from(tid * 1_000_000 + batch * rows_per_batch + r + 1)
                                        .expect("rowid fits i64");
                                let batch_i64 = i64::try_from(batch + 1).expect("batch fits i64");
                                let params = [
                                    fsqlite_types::value::SqliteValue::Integer(row_id),
                                    fsqlite_types::value::SqliteValue::Integer(batch_i64),
                                    fsqlite_types::value::SqliteValue::Text(body.as_str().into()),
                                ];
                                fsqlite::blocking::block_on(stmt.execute_with_params(&params))?;
                            }
                            bd_qlc7z_retry_exec(&conn, "COMMIT;", &[])?;
                            Ok(())
                        })(
                        );
                        match res {
                            Ok(()) => {
                                committed_txns += 1;
                                break;
                            }
                            Err(err) if err.is_transient() => {
                                let _ = bd_qlc7z_retry_exec(&conn, "ROLLBACK;", &[]);
                                retries += 1;
                                attempt = attempt.saturating_add(1);
                                assert!(
                                    attempt < 2048,
                                    "writer {tid} exhausted retries on batch {batch}: {err}"
                                );
                                let sleep_us =
                                    (50_u64 << attempt.min(8)).min(10_000).saturating_add(
                                        ((tid as u64 * 31 + u64::from(attempt) * 17) % 127) * 5,
                                    );
                                thread::sleep(std::time::Duration::from_micros(sleep_us));
                            }
                            Err(err) => {
                                let _ = bd_qlc7z_retry_exec(&conn, "ROLLBACK;", &[]);
                                panic!("writer {tid} non-transient error on batch {batch}: {err}");
                            }
                        }
                    }
                }
                (committed_txns, retries)
            })
        })
        .collect();

    let mut total_txns = 0_u64;
    let mut total_retries = 0_u64;
    for h in writer_handles {
        let (txns, retries) = h.join().expect("writer thread panicked");
        total_txns += txns;
        total_retries += retries;
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    for h in reader_handles {
        let _snapshots = h.join().expect("reader thread panicked");
    }

    let fallbacks_after = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    let fallback_delta = fallbacks_after.saturating_sub(fallbacks_before);

    let verify = fsqlite::blocking::Connection::open(&db_str).expect("open verify conn");
    let integrity = bd_qlc7z_query_text(&verify, "PRAGMA integrity_check;").unwrap();
    assert_eq!(integrity, "ok", "integrity_check failed: {integrity}");
    let page_count = bd_qlc7z_query_i64(&verify, "PRAGMA page_count;").unwrap();
    let expected_per_table =
        i64::try_from(batches_per_thread * rows_per_batch).expect("expected rows fit i64");
    for w in 0..threads {
        let count = bd_qlc7z_query_i64(&verify, &format!("SELECT count(*) FROM t_{w};")).unwrap();
        assert_eq!(
            count, expected_per_table,
            "table t_{w} row count mismatch: expected {expected_per_table}, got {count}"
        );
    }

    (total_txns, total_retries, page_count, fallback_delta)
}

/// Keeper for bd-qlc7z: 64 concurrent writers grow a fresh WAL database well past
/// 512 pages while concurrent readers verify atomic, monotonic published snapshots
/// and direct-slot exhaustion fallbacks stay strictly zero.
#[test]
fn bd_qlc7z_64_concurrent_writers_published_state_exact_and_zero_fallbacks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("bd_qlc7z_64w.db");
    // 64 writers * 6 batches * 20 rows * 280B payload -> ~750-900 pages (> 512),
    // exercising direct-slot growth well past both the 128 and 512 fixed floors.
    let (txns, _retries, page_count, fallbacks) =
        bd_qlc7z_run_fsqlite_writers(&db_path, 64, 6, 20, 280, true);
    assert_eq!(txns, 64 * 6);
    assert!(
        page_count > 512,
        "keeper DB must exceed 512 pages to stress direct-slot growth, got page_count={page_count}"
    );
    assert_eq!(
        fallbacks, 0,
        "bead_id=bd-qlc7z expected 0 published-page direct-slot exhaustion fallbacks at 64 writers (page_count={page_count}), got {fallbacks}"
    );
}

/// Keeper for bd-ocljy: FrankenSQLite writes uncheckpointed WAL batches across
/// varying transaction sizes (single-page through multi-dozen-page batches) via
/// the concurrent WAL append path (`prepare_frame_bytes_with_transforms_into`).
/// Copying the raw `.db` + `.db-wal` (deliberately omitting `-shm`) and opening
/// with stock C SQLite (`rusqlite` 3.54.1) forces a full from-scratch WAL
/// checksum recovery (`walIndexRecover`) and proves 100% wire/checksum parity.
#[test]
fn bd_ocljy_wal_prepared_batch_recovered_and_read_by_stock_sqlite3() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("bd_ocljy_src.db");
    let db_str = db_path.to_str().expect("utf-8 path").to_owned();

    // Keep one connection alive until after copying `.db` + `.db-wal` so a
    // clean close-time checkpoint cannot erase the WAL before stock SQLite
    // verifies every frame checksum from scratch.
    let keeper_conn = fsqlite::blocking::Connection::open(&db_str).expect("open keeper conn");
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA journal_mode=WAL;", &[]).unwrap();
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA synchronous=NORMAL;", &[]).unwrap();
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA wal_autocheckpoint=0;", &[]).unwrap();
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA busy_timeout=10000;", &[]).unwrap();
    bd_qlc7z_retry_exec(
        &keeper_conn,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, batch INTEGER NOT NULL, val INTEGER NOT NULL, payload TEXT NOT NULL);",
        &[],
    )
    .unwrap();

    // Force one checkpoint of the empty schema so the main DB contains the
    // table definition, then disable autocheckpoint and write all data frames
    // purely into the uncheckpointed WAL across small, medium, and large batches.
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA wal_checkpoint(TRUNCATE);", &[]).unwrap();
    bd_qlc7z_retry_exec(&keeper_conn, "PRAGMA wal_autocheckpoint=0;", &[]).unwrap();

    // Batch sizes chosen to exercise 1-frame, ~2-frame, ~8-frame, and >64-frame
    // prepared WAL batches (each row payload is ~500 bytes, ~7 rows/page).
    let batch_row_counts: &[i64] = &[1, 10, 60, 500];
    let mut next_id = 1_i64;
    let mut expected_rows = 0_i64;
    let mut expected_val_sum = 0_i64;

    let writer = fsqlite::blocking::Connection::open(&db_str).expect("open writer conn");
    bd_qlc7z_retry_exec(&writer, "PRAGMA journal_mode=WAL;", &[]).unwrap();
    bd_qlc7z_retry_exec(&writer, "PRAGMA synchronous=NORMAL;", &[]).unwrap();
    bd_qlc7z_retry_exec(&writer, "PRAGMA wal_autocheckpoint=0;", &[]).unwrap();
    bd_qlc7z_retry_exec(&writer, "PRAGMA busy_timeout=10000;", &[]).unwrap();

    for (batch_idx, &rows_in_batch) in batch_row_counts.iter().enumerate() {
        let batch_tag = i64::try_from(batch_idx + 1).expect("batch fits i64");
        bd_qlc7z_retry_exec(&writer, "BEGIN CONCURRENT;", &[]).unwrap();
        for row_i in 0..rows_in_batch {
            let id = next_id;
            next_id += 1;
            let val = batch_tag * 10_000 + row_i;
            let payload = format!("bd-ocljy-b{batch_tag}-r{row_i:04}-{}", "X".repeat(480));
            bd_qlc7z_retry_exec(
                &writer,
                "INSERT INTO items (id, batch, val, payload) VALUES (?1, ?2, ?3, ?4);",
                &[
                    fsqlite::SqliteValue::Integer(id),
                    fsqlite::SqliteValue::Integer(batch_tag),
                    fsqlite::SqliteValue::Integer(val),
                    fsqlite::SqliteValue::Text(payload.into()),
                ],
            )
            .unwrap();
            expected_rows += 1;
            expected_val_sum += val;
        }
        bd_qlc7z_retry_exec(&writer, "COMMIT;", &[]).unwrap();
    }

    let wal_src = dir.path().join("bd_ocljy_src.db-wal");
    let wal_len = std::fs::metadata(&wal_src)
        .expect("uncheckpointed -wal file must exist")
        .len();
    // 500 rows * ~500B > 250 KiB -> well over 64 WAL frames (4120 bytes each).
    assert!(
        wal_len > 32 + 64 * 4120,
        "expected uncheckpointed WAL > 64 frames, got {wal_len} bytes"
    );

    // Copy ONLY `.db` and `.db-wal` (no `-shm`) so stock C SQLite MUST run full
    // WAL header + frame checksum validation on every frame during recovery.
    let recovery_dir = tempfile::tempdir().expect("recovery tempdir");
    let rec_db = recovery_dir.path().join("recovered.db");
    let rec_wal = recovery_dir.path().join("recovered.db-wal");
    std::fs::copy(&db_path, &rec_db).expect("copy db");
    std::fs::copy(&wal_src, &rec_wal).expect("copy wal");
    drop(writer);
    drop(keeper_conn);

    let stock = rusqlite::Connection::open(&rec_db).expect("stock sqlite3 open");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("stock integrity_check");
    assert_eq!(
        integrity, "ok",
        "stock SQLite integrity_check failed after WAL recovery: {integrity}"
    );
    let (actual_rows, actual_val_sum): (i64, i64) = stock
        .query_row(
            "SELECT count(*), coalesce(sum(val), 0) FROM items;",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .expect("stock query items");
    assert_eq!(
        actual_rows, expected_rows,
        "bead_id=bd-ocljy stock SQLite WAL recovery lost rows (expected {expected_rows}, got {actual_rows}); check WAL frame checksums"
    );
    assert_eq!(
        actual_val_sum, expected_val_sum,
        "bead_id=bd-ocljy stock SQLite WAL recovery value sum mismatch"
    );
}

fn bd_w4pr1_9_query_rows_fsqlite(
    conn: &fsqlite::blocking::Connection,
    sql: &str,
) -> Vec<(i64, String)> {
    let rows = fsqlite::blocking::block_on(conn.as_async().query(sql)).expect("fsqlite query");
    rows.into_iter()
        .map(|row| {
            let id = match row.get(0) {
                Some(fsqlite::SqliteValue::Integer(v)) => *v,
                other => panic!("expected integer col 0, got {other:?}"),
            };
            let tag = match row.get(1) {
                Some(fsqlite::SqliteValue::Text(s)) => s.to_string(),
                other => panic!("expected text col 1, got {other:?}"),
            };
            (id, tag)
        })
        .collect()
}

fn bd_w4pr1_9_query_rows_stock(conn: &rusqlite::Connection, sql: &str) -> Vec<(i64, String)> {
    let mut stmt = conn.prepare(sql).expect("stock prepare");
    stmt.query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .expect("stock query_map")
        .map(|r| r.expect("stock row"))
        .collect()
}

/// Keeper for bd-w4pr1.9: verifies per-writer `SessionRowIdCache` range
/// reservation + sync hot `AUTOINCREMENT` `NewRowid` achieve 100% rowid and
/// `sqlite_sequence` parity with live stock C SQLite (`rusqlite` 3.54.1) across
/// partial-range commits, 64-boundary failed statements, `OR IGNORE`,
/// `SAVEPOINT`/`ROLLBACK TO`, interleaved explicit rowids, mixed VDBE+direct
/// inserts, and 8 concurrent writers sharing indexed tables.
#[test]
fn bd_w4pr1_9_concurrent_implicit_rowid_range_parity_and_multiwriter() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fsqlite_path = dir.path().join("bd_w4pr1_9_fsqlite.db");
    let stock_path = dir.path().join("bd_w4pr1_9_stock.db");
    let fsqlite_str = fsqlite_path.to_str().expect("utf-8 path").to_owned();

    let fconn = fsqlite::blocking::Connection::open(&fsqlite_str).expect("open fsqlite");
    assert!(
        fconn.as_async().is_concurrent_mode_default(),
        "concurrent_mode_default must stay ON"
    );
    let sconn = rusqlite::Connection::open(&stock_path).expect("open stock");

    let setup_sql: &[&str] = &[
        "PRAGMA journal_mode=WAL;",
        "PRAGMA synchronous=NORMAL;",
        "PRAGMA busy_timeout=15000;",
        "CREATE TABLE t_norm (id INTEGER PRIMARY KEY, tag TEXT UNIQUE NOT NULL);",
        "CREATE INDEX idx_t_norm_tag ON t_norm(tag);",
        "CREATE TABLE t_auto (id INTEGER PRIMARY KEY AUTOINCREMENT, tag TEXT UNIQUE NOT NULL);",
        "CREATE INDEX idx_t_auto_tag ON t_auto(tag);",
        "CREATE TABLE t_plain (id INTEGER PRIMARY KEY, tag TEXT NOT NULL);",
        "CREATE TABLE src63 (n INTEGER PRIMARY KEY);",
        "WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM cnt WHERE x < 63) INSERT INTO src63 SELECT x FROM cnt;",
        "CREATE TABLE src_fail (ord INTEGER PRIMARY KEY, tag TEXT NOT NULL);",
        "INSERT INTO src_fail(ord, tag) VALUES (1,'f1'),(2,'f2'),(3,'f3'),(4,'f4'),(5,'f5'),(6,'f6'),(7,'f7'),(8,'f8'),(9,'p1-2'),(10,'f10');",
    ];
    for sql in setup_sql {
        bd_qlc7z_retry_exec(&fconn, sql, &[]).unwrap();
        sconn.execute_batch(sql).expect("stock setup");
    }

    // Scripted steps: `(sql, expect_err)`. Every statement runs identically on
    // both engines (with FrankenSQLite promoting BEGIN -> BEGIN CONCURRENT).
    let steps: &[(&str, bool)] = &[
        // Phase 1: partial-range commit (4 rows -> reserves 1 then 64, must flush unused tail).
        ("BEGIN;", false),
        (
            "INSERT INTO t_norm(tag) VALUES ('p1-1'),('p1-2'),('p1-3'),('p1-4');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('p1-1'),('p1-2'),('p1-3'),('p1-4');",
            false,
        ),
        ("COMMIT;", false),
        // Solo follow-up insert MUST get id = 5 (not 66!).
        ("BEGIN;", false),
        ("INSERT INTO t_norm(tag) VALUES ('p1-5');", false),
        ("INSERT INTO t_auto(tag) VALUES ('p1-5');", false),
        ("COMMIT;", false),
        // Phase 2: 64-boundary statement rollback inside a transaction.
        ("BEGIN;", false),
        (
            "INSERT INTO t_norm(tag) SELECT 'b-' || n FROM src63;",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) SELECT 'b-' || n FROM src63;",
            false,
        ),
        // Inserts 8 rows (crossing the 64-row refill boundary) then fails on 'p1-2' UNIQUE.
        (
            "INSERT INTO t_norm(tag) SELECT tag FROM src_fail ORDER BY ord;",
            true,
        ),
        (
            "INSERT INTO t_auto(tag) SELECT tag FROM src_fail ORDER BY ord;",
            true,
        ),
        ("INSERT INTO t_norm(tag) VALUES ('after-fail');", false),
        ("INSERT INTO t_auto(tag) VALUES ('after-fail');", false),
        ("COMMIT;", false),
        // Phase 3: OR IGNORE (Normal reuses unlanded rowid; AUTOINCREMENT burns it).
        ("BEGIN;", false),
        (
            "INSERT OR IGNORE INTO t_norm(tag) VALUES ('ig-1'),('p1-1'),('ig-2');",
            false,
        ),
        (
            "INSERT OR IGNORE INTO t_auto(tag) VALUES ('ig-1'),('p1-1'),('ig-2');",
            false,
        ),
        ("COMMIT;", false),
        // Phase 4: SAVEPOINT + ROLLBACK TO with cached range active before SAVEPOINT.
        ("BEGIN;", false),
        (
            "INSERT INTO t_norm(tag) VALUES ('sp-pre-1'),('sp-pre-2'),('sp-pre-3');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('sp-pre-1'),('sp-pre-2'),('sp-pre-3');",
            false,
        ),
        ("SAVEPOINT sp1;", false),
        (
            "INSERT INTO t_norm(tag) VALUES ('sp-drop-1'),('sp-drop-2'),('sp-drop-3');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('sp-drop-1'),('sp-drop-2'),('sp-drop-3');",
            false,
        ),
        ("ROLLBACK TO sp1;", false),
        (
            "INSERT INTO t_norm(tag) VALUES ('sp-keep-1'),('sp-keep-2');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('sp-keep-1'),('sp-keep-2');",
            false,
        ),
        ("RELEASE sp1;", false),
        ("COMMIT;", false),
        // Phase 5: Interleaved explicit rowid inside active cached-range transaction.
        ("BEGIN;", false),
        (
            "INSERT INTO t_norm(tag) VALUES ('exp-pre-1'),('exp-pre-2');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('exp-pre-1'),('exp-pre-2');",
            false,
        ),
        (
            "INSERT INTO t_norm(id, tag) VALUES (500, 'exp-500');",
            false,
        ),
        (
            "INSERT INTO t_auto(id, tag) VALUES (500, 'exp-500');",
            false,
        ),
        (
            "INSERT INTO t_norm(tag) VALUES ('exp-post-1'),('exp-post-2');",
            false,
        ),
        (
            "INSERT INTO t_auto(tag) VALUES ('exp-post-1'),('exp-post-2');",
            false,
        ),
        ("COMMIT;", false),
        // Phase 6: Mixed VDBE multi-row + single-row prepared direct explicit insert.
        ("BEGIN;", false),
        (
            "INSERT INTO t_plain(tag) VALUES ('pl-1'),('pl-2'),('pl-3'),('pl-4');",
            false,
        ),
        ("INSERT INTO t_plain(id, tag) VALUES (20, 'pl-20');", false),
        (
            "INSERT INTO t_plain(tag) VALUES ('pl-after-1'),('pl-after-2');",
            false,
        ),
        ("COMMIT;", false),
    ];

    for (idx, &(sql, expect_err)) in steps.iter().enumerate() {
        let fres = bd_qlc7z_retry_exec(&fconn, sql, &[]);
        let sres = sconn.execute(sql, []);
        assert_eq!(
            fres.is_err(),
            expect_err,
            "step {idx} ({sql}) fsqlite err mismatch: {fres:?}"
        );
        assert_eq!(
            sres.is_err(),
            expect_err,
            "step {idx} ({sql}) stock err mismatch: {sres:?}"
        );
    }

    for (label, query) in [
        ("t_norm", "SELECT id, tag FROM t_norm ORDER BY id;"),
        ("t_auto", "SELECT id, tag FROM t_auto ORDER BY id;"),
        ("t_plain", "SELECT id, tag FROM t_plain ORDER BY id;"),
        (
            "sqlite_sequence",
            "SELECT seq, name FROM sqlite_sequence ORDER BY name;",
        ),
    ] {
        let frows = bd_w4pr1_9_query_rows_fsqlite(&fconn, query);
        let srows = bd_w4pr1_9_query_rows_stock(&sconn, query);
        assert_eq!(
            frows, srows,
            "bead_id=bd-w4pr1.9 parity mismatch on {label} vs stock SQLite 3.54.1"
        );
    }
    drop(fconn);
    drop(sconn);

    // Part B: 8 concurrent writers sharing an indexed table (both Normal & AUTOINCREMENT).
    let shared_path = dir.path().join("bd_w4pr1_9_shared.db");
    let shared_str = shared_path.to_str().expect("utf-8 path").to_owned();
    {
        let init = fsqlite::blocking::Connection::open(&shared_str).expect("open shared init");
        for sql in [
            "PRAGMA journal_mode=WAL;",
            "PRAGMA synchronous=NORMAL;",
            "PRAGMA busy_timeout=15000;",
            "CREATE TABLE shared_norm (id INTEGER PRIMARY KEY, w INTEGER NOT NULL, b INTEGER NOT NULL, r INTEGER NOT NULL);",
            "CREATE INDEX idx_shared_norm_w ON shared_norm(w, b);",
            "CREATE TABLE shared_auto (id INTEGER PRIMARY KEY AUTOINCREMENT, w INTEGER NOT NULL, b INTEGER NOT NULL, r INTEGER NOT NULL);",
            "CREATE INDEX idx_shared_auto_w ON shared_auto(w, b);",
        ] {
            bd_qlc7z_retry_exec(&init, sql, &[]).unwrap();
        }
    }

    let threads = 8_usize;
    let batches = 4_i64;
    let rows_per_batch = 50_i64;
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let path = shared_str.clone();
            let bar = Arc::clone(&barrier);
            thread::spawn(move || {
                let conn = fsqlite::blocking::Connection::open(&path).expect("open writer");
                assert!(
                    conn.as_async().is_concurrent_mode_default(),
                    "writer concurrent_mode_default must remain ON"
                );
                bd_qlc7z_retry_exec(&conn, "PRAGMA synchronous=NORMAL;", &[]).unwrap();
                bd_qlc7z_retry_exec(&conn, "PRAGMA busy_timeout=15000;", &[]).unwrap();
                let stmt_norm = fsqlite::blocking::block_on(
                    conn.as_async()
                        .prepare("INSERT INTO shared_norm(w, b, r) VALUES (?1, ?2, ?3);"),
                )
                .expect("prepare norm");
                let stmt_auto = fsqlite::blocking::block_on(
                    conn.as_async()
                        .prepare("INSERT INTO shared_auto(w, b, r) VALUES (?1, ?2, ?3);"),
                )
                .expect("prepare auto");
                let tid_i64 = i64::try_from(tid).expect("tid fits i64");
                bar.wait();
                for batch in 0..batches {
                    let mut attempt = 0_u32;
                    loop {
                        let res: Result<(), fsqlite_error::FrankenError> = (|| {
                            bd_qlc7z_retry_exec(&conn, "BEGIN CONCURRENT;", &[])?;
                            for r in 0..rows_per_batch {
                                let params = [
                                    fsqlite_types::value::SqliteValue::Integer(tid_i64),
                                    fsqlite_types::value::SqliteValue::Integer(batch),
                                    fsqlite_types::value::SqliteValue::Integer(r),
                                ];
                                fsqlite::blocking::block_on(
                                    stmt_norm.execute_with_params(&params),
                                )?;
                                fsqlite::blocking::block_on(
                                    stmt_auto.execute_with_params(&params),
                                )?;
                            }
                            bd_qlc7z_retry_exec(&conn, "COMMIT;", &[])?;
                            Ok(())
                        })(
                        );
                        match res {
                            Ok(()) => break,
                            Err(err) if err.is_transient() => {
                                let _ = bd_qlc7z_retry_exec(&conn, "ROLLBACK;", &[]);
                                attempt = attempt.saturating_add(1);
                                assert!(
                                    attempt < 2048,
                                    "writer {tid} exhausted retries on batch {batch}: {err}"
                                );
                                let sleep_us = (50_u64 << attempt.min(8)).min(10_000);
                                thread::sleep(std::time::Duration::from_micros(sleep_us));
                            }
                            Err(err) => {
                                let _ = bd_qlc7z_retry_exec(&conn, "ROLLBACK;", &[]);
                                panic!("writer {tid} non-transient error on batch {batch}: {err}");
                            }
                        }
                    }
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("writer panicked");
    }

    let expected = i64::try_from(threads).expect("threads") * batches * rows_per_batch;
    let stock_verify = rusqlite::Connection::open(&shared_path).expect("stock verify open");
    let integrity: String = stock_verify
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("integrity_check");
    assert_eq!(integrity, "ok", "integrity_check failed: {integrity}");
    for tbl in ["shared_norm", "shared_auto"] {
        let query = if tbl == "shared_norm" {
            "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM shared_norm;"
        } else {
            "SELECT count(*), count(DISTINCT id), min(id), max(id) FROM shared_auto;"
        };
        let (cnt, distinct_ids, min_id, max_id): (i64, i64, i64, i64) = stock_verify
            .query_row(query, [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .expect("verify counts");
        assert_eq!(cnt, expected, "{tbl} row count mismatch");
        assert_eq!(distinct_ids, expected, "{tbl} distinct id count mismatch");
        assert!(min_id >= 1, "{tbl} min_id={min_id} must be >= 1");
        if tbl == "shared_auto" {
            let seq: i64 = stock_verify
                .query_row(
                    "SELECT seq FROM sqlite_sequence WHERE name = 'shared_auto';",
                    [],
                    |r| r.get(0),
                )
                .expect("sqlite_sequence shared_auto");
            assert!(
                seq >= max_id,
                "shared_auto sqlite_sequence.seq={seq} < max(id)={max_id}"
            );
        }
    }
}
