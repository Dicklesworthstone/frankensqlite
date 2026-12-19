//! bd-qlggy — a WAL reader must not get "database is busy" because one
//! writer is committing.
//!
//! Stock SQLite in WAL mode lets a reader run beside a writer: the reader
//! takes a read mark on the WAL-index and never waits for the writer. Here a
//! reader running prepared point lookups in autocommit beside one writer
//! (`BEGIN CONCURRENT`, one INSERT, COMMIT, with automatic checkpoints every
//! 1,000 pages) got `database is busy` within half a second, inside a 5 s
//! busy timeout (mt-oltp-bench 1R/1W, three runs out of three).

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

use asupersync::runtime::RuntimeBuilder;
use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// Run `future` to completion on a fresh current-thread runtime and return
/// its output (`run_test` discards it).
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    RuntimeBuilder::current_thread()
        .build()
        .expect("build runtime")
        .block_on(future)
}

const SEED_ROWS: i64 = 5_000;
const WRITER_OPS: i64 = 20_000;
const READERS: usize = 3;
const READ_SQL: &str = "SELECT payload FROM bench WHERE id = ?1";

async fn open_worker(path: &str) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    for pragma in [
        "PRAGMA synchronous=NORMAL",
        "PRAGMA cache_size=-64000",
        "PRAGMA busy_timeout=5000",
        "PRAGMA wal_autocheckpoint=1000",
        "PRAGMA fsqlite.concurrent_mode=ON",
    ] {
        conn.execute(pragma).await.expect(pragma);
    }
    conn
}

fn payload() -> SqliteValue {
    SqliteValue::Text("x".repeat(64).into())
}

#[test]
fn a_reader_beside_one_committing_writer_never_gets_busy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("oltp.db");
    let path = path.to_str().expect("utf-8 path").to_owned();

    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let conn = open_worker(&path).await;
            conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
            conn.execute("CREATE TABLE bench (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
                .await
                .expect("create");
            conn.execute("BEGIN").await.expect("seed begin");
            let insert = conn
                .prepare("INSERT INTO bench (id, payload) VALUES (?1, ?2)")
                .await
                .expect("prepare seed insert");
            for id in 1..=SEED_ROWS {
                insert
                    .execute_with_params(&[SqliteValue::Integer(id), payload()])
                    .await
                    .expect("seed insert");
            }
            conn.execute("COMMIT").await.expect("seed commit");
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                .await
                .expect("seed checkpoint");
        }
    });

    let start = Arc::new(Barrier::new(READERS + 1));
    let writer_done = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(AtomicU64::new(0));

    let readers: Vec<_> = (0..READERS).map(|reader_id| {
        let (path, start, writer_done, reads) = (
            path.clone(),
            Arc::clone(&start),
            Arc::clone(&writer_done),
            Arc::clone(&reads),
        );
        std::thread::spawn(move || -> Result<(), String> {
            block_on(async move {
                let conn = open_worker(&path).await;
                let stmt = conn
                    .prepare(READ_SQL)
                    .await
                    .map_err(|error| format!("reader prepare: {error}"))?;
                let mut state = 0x0102_0304_u64 ^ (reader_id as u64).wrapping_mul(0x9e37);
                start.wait();
                while !writer_done.load(Ordering::Acquire) {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let id =
                        i64::try_from(state % u64::try_from(SEED_ROWS).unwrap()).unwrap() + 1;
                    let params = [SqliteValue::Integer(id)];
                    // Reader 0 goes through the connection's SQL-text API,
                    // which reuses a prepared statement for a lone SELECT;
                    // the others step a prepared statement directly.
                    let row = if reader_id == 0 {
                        conn.query_row_with_params(READ_SQL, &params).await
                    } else {
                        stmt.query_row_with_params(&params).await
                    }
                    .map_err(|error| {
                            format!(
                                "read {} (row {id}) failed: {error}",
                                reads.load(Ordering::Relaxed)
                            )
                        })?;
                    match row.values() {
                        [SqliteValue::Text(_)] => {}
                        other => return Err(format!("row {id} read back {other:?}")),
                    }
                    reads.fetch_add(1, Ordering::Relaxed);
                }
                Ok(())
            })
        })
    }).collect();

    let writer = {
        let (path, start, writer_done) =
            (path.clone(), Arc::clone(&start), Arc::clone(&writer_done));
        std::thread::spawn(move || -> Result<(), String> {
            let result = block_on(async move {
                let conn = open_worker(&path).await;
                let stmt = conn
                    .prepare("INSERT INTO bench (id, payload) VALUES (?1, ?2)")
                    .await
                    .map_err(|error| format!("writer prepare: {error}"))?;
                start.wait();
                for i in 0..WRITER_OPS {
                    let id = SEED_ROWS + 1 + i;
                    conn.execute("BEGIN CONCURRENT")
                        .await
                        .map_err(|error| format!("writer begin {i}: {error}"))?;
                    stmt.execute_with_params(&[SqliteValue::Integer(id), payload()])
                        .await
                        .map_err(|error| format!("writer insert {i}: {error}"))?;
                    conn.execute("COMMIT")
                        .await
                        .map_err(|error| format!("writer commit {i}: {error}"))?;
                }
                Ok(())
            });
            writer_done.store(true, Ordering::Release);
            result
        })
    };

    let writer_result = writer.join().expect("writer thread");
    let reader_results: Vec<_> = readers
        .into_iter()
        .map(|reader| reader.join().expect("reader thread"))
        .collect();
    writer_result.expect("the writer commits every row");
    for reader_result in reader_results {
        reader_result.expect("bd-qlggy: a reader beside one writer never fails with busy");
    }
    assert!(
        reads.load(Ordering::Relaxed) > 0,
        "the reader ran while the writer committed"
    );

    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let conn = open_worker(&path).await;
            let rows = conn.query("SELECT count(*) FROM bench").await.expect("count");
            assert_eq!(
                rows[0].values(),
                &[SqliteValue::Integer(SEED_ROWS + WRITER_OPS)],
                "every seeded and written row is present"
            );
        }
    });
}
