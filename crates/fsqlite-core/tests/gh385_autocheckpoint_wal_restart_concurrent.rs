#![recursion_limit = "512"]

//! bd-qwg5c: the WAL has to stay bounded while several connections of one
//! process commit without a pause, as stock's does.
//!
//! The autocheckpoint skipped every commit that found another transaction open,
//! and with eight writers one always is: the WAL kept every frame of the run and
//! was never reset. `gh385_autocheckpoint_wal_restart.rs` is the single-writer
//! half.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const AUTOCHECKPOINT_PAGES: u64 = 1_000;
const FRAME_BYTES: u64 = 4_096 + 24;

struct Load {
    /// Largest `-wal` size seen while the writers ran.
    max_wal_bytes: u64,
    /// Every error a `BEGIN CONCURRENT` returned.
    begin_errors: Vec<String>,
    elapsed: Duration,
}

fn wal_path(path: &Path) -> PathBuf {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    PathBuf::from(wal)
}

async fn open(path: &Path) -> Connection {
    Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open")
}

async fn count(conn: &Connection, table: usize) -> i64 {
    let rows = conn
        .query(&format!("SELECT count(*) FROM t{table}"))
        .await
        .expect("count");
    match rows[0].values()[0] {
        SqliteValue::Integer(rows) => rows,
        ref other => panic!("count(*) returned {other:?}"),
    }
}

fn create_tables(path: &Path, writers: usize) {
    asupersync::test_utils::run_test(|| async {
        let conn = open(path).await;
        for table in 0..writers {
            conn.execute(&format!("CREATE TABLE t{table}(id INTEGER PRIMARY KEY, v)"))
                .await
                .expect("create");
        }
        conn.close().await.expect("close");
    });
}

/// One thread and one connection per writer, one table each, one row per
/// transaction. There is no busy timeout, so nothing hides an error.
fn run_writers(path: &Path, writers: usize, commits: usize) -> Load {
    let running = AtomicUsize::new(writers);
    let started = Instant::now();
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..writers)
            .map(|table| {
                let running = &running;
                scope.spawn(move || {
                    let mut begin_errors = Vec::new();
                    asupersync::test_utils::run_test(|| async {
                        let conn = open(path).await;
                        conn.execute("PRAGMA busy_timeout=0").await.expect("pragma");
                        let insert = format!("INSERT INTO t{table}(v) VALUES ('row')");
                        let deadline = Instant::now() + Duration::from_secs(120);
                        let mut committed = 0;
                        while committed < commits {
                            assert!(Instant::now() < deadline, "writer {table} is stuck");
                            if let Err(error) = conn.execute("BEGIN CONCURRENT").await {
                                begin_errors.push(error.to_string());
                                continue;
                            }
                            if conn.execute(&insert).await.is_ok()
                                && conn.execute("COMMIT").await.is_ok()
                            {
                                committed += 1;
                            } else {
                                // A refused COMMIT may have ended it already.
                                let _ = conn.execute("ROLLBACK").await;
                            }
                        }
                        conn.close().await.expect("close");
                    });
                    running.fetch_sub(1, Ordering::Release);
                    begin_errors
                })
            })
            .collect();
        let wal = wal_path(path);
        let mut max_wal_bytes = 0;
        while running.load(Ordering::Acquire) != 0 && !workers.iter().all(|w| w.is_finished()) {
            max_wal_bytes = max_wal_bytes.max(std::fs::metadata(&wal).map_or(0, |meta| meta.len()));
            std::thread::sleep(Duration::from_millis(1));
        }
        let elapsed = started.elapsed();
        let begin_errors: Vec<String> = workers
            .into_iter()
            .flat_map(|worker| worker.join().expect("writer thread"))
            .collect();
        eprintln!(
            "event=wal_restart_concurrent writers={writers} commits={commits} \
             max_wal_frames={} begin_errors={} elapsed_ms={}",
            max_wal_bytes / FRAME_BYTES,
            begin_errors.len(),
            elapsed.as_millis()
        );
        Load {
            max_wal_bytes,
            begin_errors,
            elapsed,
        }
    })
}

fn stock_checks(path: &Path, writers: usize, commits: usize) {
    let stock = rusqlite::Connection::open(path).expect("stock open");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("stock integrity");
    assert_eq!(integrity, "ok");
    for table in 0..writers {
        let rows: i64 = stock
            .query_row(&format!("SELECT count(*) FROM t{table}"), [], |row| {
                row.get(0)
            })
            .expect("stock count");
        assert_eq!(rows, i64::try_from(commits).expect("commits"), "t{table}");
    }
}

#[test]
fn eight_writers_keep_the_wal_bounded_and_no_begin_fails() {
    const WRITERS: usize = 8;
    const COMMITS: usize = 2_500;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("concurrent.db");
    create_tables(&path, WRITERS);
    let load = run_writers(&path, WRITERS, COMMITS);
    stock_checks(&path, WRITERS, COMMITS);
    // 20,000 frames are written. The file keeps its largest size.
    let bound = 3 * AUTOCHECKPOINT_PAGES * FRAME_BYTES;
    assert!(
        load.max_wal_bytes <= bound,
        "the WAL reached {} frames in {:?}, more than {}",
        load.max_wal_bytes / FRAME_BYTES,
        load.elapsed,
        bound / FRAME_BYTES
    );
    assert!(
        load.begin_errors.is_empty(),
        "{} BEGIN CONCURRENT failed, first: {}",
        load.begin_errors.len(),
        load.begin_errors[0]
    );
}

/// A reader's snapshot keeps the WAL from being reset, and the writers neither
/// fail nor wait for it.
#[test]
fn an_open_reader_keeps_its_snapshot_and_the_wal() {
    const WRITERS: usize = 4;
    const COMMITS: usize = 1_500;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("reader.db");
    create_tables(&path, WRITERS);
    asupersync::test_utils::run_test(|| async {
        let reader = open(&path).await;
        reader.execute("BEGIN").await.expect("begin");
        assert_eq!(count(&reader, 0).await, 0);
        let load = run_writers(&path, WRITERS, COMMITS);
        assert_eq!(count(&reader, 0).await, 0, "the snapshot moved");
        assert_eq!(count(&reader, WRITERS - 1).await, 0, "the snapshot moved");
        reader.execute("COMMIT").await.expect("commit");
        assert_eq!(
            count(&reader, 0).await,
            i64::try_from(COMMITS).expect("commits")
        );
        reader.close().await.expect("close");
        let written = u64::try_from(WRITERS * COMMITS).expect("frames");
        assert!(
            load.max_wal_bytes >= written * FRAME_BYTES,
            "the WAL was reset under an open snapshot: {} of at least {written} frames",
            load.max_wal_bytes / FRAME_BYTES
        );
        assert!(load.begin_errors.is_empty(), "{:?}", load.begin_errors[0]);
    });
    stock_checks(&path, WRITERS, COMMITS);
}
