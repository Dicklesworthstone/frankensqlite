#![recursion_limit = "512"]

//! bd-w4pr1.13.11 — scans of one committed snapshot on several threads,
//! checked against stock SQLite (rusqlite) on the same data.
//!
//! `PRAGMA fsqlite.parallel_workers = N` lets an autocommit read of a
//! file-backed WAL database read its snapshot through a
//! `fsqlite_pager::SnapshotPageReader` on N threads. Every answer here must
//! equal stock's at every N, and N = 1 must take the serial path (no
//! parallel walk recorded on the thread); there a `count(*)` of a tree worth a
//! second thread reads the snapshot on the connection's own thread
//! (bd-read-miss-path-cost-w8msq). The walk's own record of the threads that
//! did work is the evidence that a parallel plan ran.
//!
//! Two operators use it: `count(*)` of a table or index b-tree (the `Count`
//! opcode), and ungrouped `count` / `sum` / `min` / `max` over a filtered
//! rowid-table scan (a plan codegen attaches to the program). The aggregate
//! tests cover what a naive parallel aggregate gets wrong: SQLite's mixed-type
//! comparison and coercion rules, an integer `sum` that overflows only in
//! rowid order (and one that only rowid order keeps in range), the rowid
//! alias, rows ALTER TABLE left short, payloads on overflow pages, and the
//! shapes that must stay serial.
//!
//! A third, `SELECT cols FROM t [WHERE ...] ORDER BY keys LIMIT n`
//! (bd-w4pr1.13.11.1), fills the bounded sorter from the threads' runs. Its
//! tests are mostly about ties: the serial sorter keeps the earlier of two
//! rows with equal keys and emits equal keys in scan order, so a parallel
//! top-N that merges runs without the rowid tie-break returns other rows, or
//! the same rows in another order, on tables where most keys repeat.

use fsqlite_btree::snapshot_walk::{
    SNAPSHOT_COUNT_MIN_LEAF_PAGES, SerialReason, SnapshotCountRecord, WalkRecord,
    take_last_parallel_walk, take_last_snapshot_count,
};
use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use fsqlite_vdbe::engine::{set_vdbe_metrics_thread_override, vdbe_thread_opcodes_executed};

const WORKERS: [usize; 4] = [1, 2, 4, 8];

/// Whether the statement took the parallel path: it walked, or found the
/// process's helper budget used up by the other tests in this binary and
/// ran serially for that reason only.
fn took_parallel_path(record: Option<WalkRecord>) -> bool {
    matches!(
        record,
        Some(WalkRecord::Ran { .. } | WalkRecord::Serial(SerialReason::BudgetExhausted))
    )
}

fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{}", b.len()),
    }
}

async fn frank(c: &Connection, sql: &str) -> Vec<Vec<String>> {
    c.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}`: {e}"))
        .iter()
        .map(|r| r.values().iter().map(render).collect())
        .collect()
}

fn stock(c: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = c.prepare(sql).unwrap();
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!("x{}", b.len()),
            })
            .collect())
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

async fn both(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    f.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}`: {e}"));
    r.execute_batch(sql).unwrap();
}

async fn set_workers(f: &Connection, workers: usize) {
    let echoed = frank(f, &format!("PRAGMA fsqlite.parallel_workers = {workers};")).await;
    assert_eq!(echoed, vec![vec![workers.to_string()]]);
}

/// Rows `1..=n` of `(id, a, b)`: `a` cycles through 1,000 values, `b` is a
/// short text, so a 4 KiB page holds a little over a hundred rows.
fn fill(table: &str, n: i64) -> String {
    format!(
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < {n}) \
         INSERT INTO {table} SELECT x, (x * 7919) % 1000, 'row-' || x FROM c;"
    )
}

#[test]
fn parallel_count_star_matches_stock_on_table_and_index_btrees() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("count.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE big(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE TABLE ix(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE INDEX ix_a ON ix(a);",
            "CREATE TABLE tiny(x);",
            "INSERT INTO tiny VALUES (1), (2), (3);",
            "CREATE TABLE empty(x);",
        ] {
            both(&f, &r, sql).await;
        }
        both(&f, &r, &fill("big", 60_000)).await;
        both(&f, &r, &fill("ix", 40_000)).await;
        // Rows below the split frontier and above it: delete a run so the
        // leaves are uneven.
        both(&f, &r, "DELETE FROM big WHERE id BETWEEN 20000 AND 26000;").await;

        for workers in WORKERS {
            set_workers(&f, workers).await;
            // `big` is a multi-level table b-tree; `ix` counts through its
            // index, whose interior cells are entries too (a count of leaf
            // cells alone would be short); `tiny` and `empty` are one leaf,
            // too small for a second thread.
            for (sql, multi_level) in [
                ("SELECT count(*) FROM big;", true),
                ("SELECT count(*) FROM ix;", true),
                ("SELECT count(*) FROM tiny;", false),
                ("SELECT count(*) FROM empty;", false),
            ] {
                let _ = take_last_parallel_walk();
                assert_eq!(frank(&f, sql).await, stock(&r, sql), "workers={workers} `{sql}`");
                let record = take_last_parallel_walk();
                if workers == 1 {
                    assert_eq!(record, None, "workers=1 must stay serial: `{sql}`");
                } else if multi_level {
                    assert!(
                        took_parallel_path(record),
                        "workers={workers} `{sql}`: walk {record:?}"
                    );
                } else {
                    assert_eq!(
                        record,
                        Some(WalkRecord::Serial(SerialReason::SmallTree)),
                        "workers={workers} `{sql}`"
                    );
                }
            }
        }
    });
}

#[test]
fn parallel_count_stays_serial_inside_a_transaction_and_sees_own_writes() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("txn.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);").await;
        both(&f, &r, &fill("t", 30_000)).await;
        set_workers(&f, 8).await;
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "DELETE FROM t WHERE id % 3 = 0;").await;
        let _ = take_last_parallel_walk();
        let sql = "SELECT count(*) FROM t;";
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
        assert_eq!(take_last_parallel_walk(), None, "explicit transaction ran parallel");
        both(&f, &r, "COMMIT;").await;
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
        assert!(took_parallel_path(take_last_parallel_walk()));
    });
}

/// bd-read-miss-path-cost-w8msq: with one worker, an autocommit `count(*)` of
/// a tree worth a second thread counts it through the snapshot reader on the
/// connection's own thread (no parallel walk, no helper thread). A smaller
/// tree stays on the cursor path, and so does every count inside an explicit
/// transaction, concurrent or not, with or without its own writes.
#[test]
fn one_worker_count_walks_the_snapshot_on_its_own_thread() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("one.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE big(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE TABLE ix(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE INDEX ix_a ON ix(a);",
            "CREATE TABLE small(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
        ] {
            both(&f, &r, sql).await;
        }
        // Some 300 table leaves for `big`, some 150 index leaves for `ix`, and
        // some 15 table leaves for `small`: the first two are worth a second
        // thread, the third is not.
        both(&f, &r, &fill("big", 60_000)).await;
        both(&f, &r, &fill("ix", 60_000)).await;
        both(&f, &r, &fill("small", 3_000)).await;
        set_workers(&f, 1).await;
        let walked = |sql: &str, record: Option<SnapshotCountRecord>| {
            let record = record.unwrap_or_else(|| panic!("`{sql}` did not walk the snapshot"));
            assert!(record.counted, "`{sql}`: {record:?}");
            assert!(
                record.leaves_walked >= SNAPSHOT_COUNT_MIN_LEAF_PAGES
                    && record.leaves_walked >= record.leaf_pages,
                "`{sql}`: {record:?}"
            );
        };
        for sql in ["SELECT count(*) FROM big;", "SELECT count(*) FROM ix;"] {
            let _ = take_last_parallel_walk();
            let _ = take_last_snapshot_count();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "`{sql}`");
            assert_eq!(take_last_parallel_walk(), None, "`{sql}` ran a parallel walk");
            walked(sql, take_last_snapshot_count());
        }
        let sql = "SELECT count(*) FROM small;";
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
        assert_eq!(take_last_snapshot_count(), None, "a small tree walked the snapshot");

        // Explicit transactions keep their counts on the cursors: the default
        // concurrent BEGIN, and a plain one with concurrent mode off.
        let sql = "SELECT count(*) FROM big;";
        for (setup, begin) in [
            (None, "BEGIN;"),
            (Some("PRAGMA fsqlite.concurrent_mode = OFF;"), "BEGIN;"),
            (Some("PRAGMA fsqlite.concurrent_mode = OFF;"), "BEGIN DEFERRED;"),
        ] {
            if let Some(setup) = setup {
                f.execute(setup).await.unwrap();
            }
            both(&f, &r, begin).await;
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "{begin} read");
            assert_eq!(take_last_snapshot_count(), None, "{setup:?} {begin}: read walked");
            both(&f, &r, "DELETE FROM big WHERE id % 7 = 0;").await;
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "{begin} after its own delete");
            assert_eq!(take_last_snapshot_count(), None, "{setup:?} {begin}: write walked");
            both(&f, &r, "ROLLBACK;").await;
        }
        f.execute("PRAGMA fsqlite.concurrent_mode = ON;").await.unwrap();
        // Back in autocommit, the count walks the snapshot again.
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
        walked(sql, take_last_snapshot_count());
    });
}

#[test]
fn parallel_count_reads_one_committed_snapshot_while_a_writer_commits() {
    const BASE: i64 = 30_000;
    const BATCH: i64 = 500;
    const BATCHES: i64 = 40;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("race.db");
    let path = path.to_str().unwrap().to_owned();
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
            f.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);")
                .await
                .unwrap();
            f.execute(&fill("t", BASE)).await.unwrap();
        }
    });
    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        asupersync::test_utils::run_test(|| {
            let path = writer_path.clone();
            async move {
                let w = Connection::open(&path).await.unwrap();
                for batch in 0..BATCHES {
                    let first = BASE + batch * BATCH + 1;
                    let last = first + BATCH - 1;
                    w.execute("BEGIN;").await.unwrap();
                    w.execute(&format!(
                        "WITH RECURSIVE c(x) AS (SELECT {first} UNION ALL SELECT x + 1 FROM c \
                         WHERE x < {last}) INSERT INTO t SELECT x, x % 1000, 'w-' || x FROM c;"
                    ))
                    .await
                    .unwrap();
                    w.execute("COMMIT;").await.unwrap();
                }
            }
        });
    });
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            set_workers(&f, 4).await;
            let mut previous = BASE;
            let mut parallel_runs = 0_usize;
            for _ in 0..60 {
                let rows = f.query("SELECT count(*) FROM t;").await.unwrap();
                let SqliteValue::Integer(count) = rows[0].values()[0] else {
                    panic!("count is not an integer");
                };
                // Every answer is one committed state: the base plus whole
                // batches, never fewer than an earlier answer.
                assert_eq!((count - BASE) % BATCH, 0, "partial batch visible: {count}");
                assert!(count >= previous, "count went back from {previous} to {count}");
                assert!(count <= BASE + BATCH * BATCHES);
                previous = count;
                if matches!(take_last_parallel_walk(), Some(WalkRecord::Ran { .. })) {
                    parallel_runs += 1;
                }
            }
            assert!(parallel_runs > 0, "no count ran in parallel");
        }
    });
    writer.join().expect("writer thread");
}

/// The reader and the walk on a file stock SQLite wrote (rollback journal,
/// so every page is in the database file): counts on every thread count
/// equal stock's, and a `stop` that fires mid-walk ends it with no answer.
#[test]
fn snapshot_walk_counts_a_stock_written_file_and_stops_when_asked() {
    use fsqlite_btree::snapshot_walk::{
        count_entries_on_this_thread, count_entries_parallel, split_subtrees,
    };
    use fsqlite_pager::SnapshotPageReader;
    use fsqlite_types::PageNumber;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("stock.db");
    let r = rusqlite::Connection::open(&path).unwrap();
    r.execute_batch(
        "PRAGMA page_size = 4096; PRAGMA journal_mode = DELETE;
         CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
         CREATE INDEX t_b ON t(b);",
    )
    .unwrap();
    r.execute_batch(&fill("t", 50_000)).unwrap();
    let rows: i64 = r.query_row("SELECT count(*) FROM t", [], |row| row.get(0)).unwrap();
    let root = |name: &str| -> PageNumber {
        let page: u32 = r
            .query_row("SELECT rootpage FROM sqlite_master WHERE name = ?1", [name], |row| {
                row.get(0)
            })
            .unwrap();
        PageNumber::new(page).unwrap()
    };
    let (table_root, index_root) = (root("t"), root("t_b"));
    let file = std::fs::File::open(&path).unwrap();
    let pages = u32::try_from(file.metadata().unwrap().len() / 4096).unwrap();
    let reader = SnapshotPageReader::new(Arc::new(file), None, 4096, pages);
    let never = || false;

    // A multi-level split covers the tree with more than one subtree and
    // counts enough leaves for 8 threads; one worker is the serial path.
    let split = split_subtrees(&reader, table_root, 4096, 32).unwrap();
    assert!(split.subtrees.len() >= 32, "split {:?}", split.subtrees.len());
    // 50,000 rows of about 20 bytes: some 250 leaves, one thread per 32.
    assert!((200..400).contains(&split.leaf_pages), "leaf pages {}", split.leaf_pages);
    let by_size = usize::try_from(split.leaf_pages / 32).unwrap();
    assert_eq!(
        (split.threads_for(1), split.threads_for(4), split.threads_for(64)),
        (1, 4, by_size)
    );
    for workers in [1, 2, 4, 8] {
        for root in [table_root, index_root] {
            let counted = count_entries_parallel(&reader, root, 4096, workers, &never).unwrap();
            let record = take_last_parallel_walk();
            let at = format!("workers={workers} root={}", root.get());
            match counted {
                Some(n) => assert_eq!(n, rows, "{at}"),
                None if workers == 1 => assert!(
                    matches!(record, Some(WalkRecord::Serial(_))),
                    "{at}: {record:?}"
                ),
                None => assert_eq!(
                    record,
                    Some(WalkRecord::Serial(SerialReason::BudgetExhausted)),
                    "{at}"
                ),
            }
        }
    }
    // Asked to stop before the first page: no answer.
    assert_eq!(count_entries_parallel(&reader, table_root, 4096, 4, &|| true).unwrap(), None);
    // Asked to stop after 50 pages of a tree of hundreds: no answer either.
    let polls = AtomicUsize::new(0);
    let later = || polls.fetch_add(1, Ordering::Relaxed) >= 50;
    assert_eq!(count_entries_parallel(&reader, table_root, 4096, 4, &later).unwrap(), None);
    // A page past the snapshot's end is an error, not a short count.
    let short = SnapshotPageReader::new(
        Arc::new(std::fs::File::open(&path).unwrap()),
        None,
        4096,
        pages / 2,
    );
    match count_entries_parallel(&short, table_root, 4096, 4, &never) {
        Err(_) => {}
        Ok(None) => assert_eq!(
            take_last_parallel_walk(),
            Some(WalkRecord::Serial(SerialReason::BudgetExhausted))
        ),
        Ok(Some(count)) => panic!("counted {count} rows of a truncated snapshot"),
    }

    // bd-read-miss-path-cost-w8msq: the same counts on the calling thread
    // alone. They record no parallel walk and walk every leaf once.
    for root in [table_root, index_root] {
        let _ = take_last_parallel_walk();
        let counted = count_entries_on_this_thread(&reader, root, 4096, &never).unwrap();
        assert_eq!(counted, Some(rows), "root={}", root.get());
        assert_eq!(take_last_parallel_walk(), None);
        let record = take_last_snapshot_count().expect("a one-thread count records its walk");
        assert!(record.counted && record.leaves_walked >= record.leaf_pages, "{record:?}");
    }
    // Asked to stop before the first page, or after 50 of a tree of hundreds:
    // no answer, and the record says the walk did not finish.
    assert_eq!(count_entries_on_this_thread(&reader, table_root, 4096, &|| true).unwrap(), None);
    assert!(!take_last_snapshot_count().expect("stopped walk").counted);
    let polls = AtomicUsize::new(0);
    let later = || polls.fetch_add(1, Ordering::Relaxed) >= 50;
    assert_eq!(count_entries_on_this_thread(&reader, table_root, 4096, &later).unwrap(), None);
    let record = take_last_snapshot_count().expect("stopped walk");
    // `stop` is asked once before each page is read: 50 pages read, and the
    // 51st ask ends the walk. Pages read are leaves plus any interior pages
    // under the split, so at most 50 leaves.
    assert_eq!(polls.load(Ordering::Relaxed), 51, "{record:?}");
    assert!(!record.counted && record.leaves_walked <= 50, "{record:?}");
    // A page past the snapshot's end is an error, not a short count.
    assert!(count_entries_on_this_thread(&short, table_root, 4096, &never).is_err());
    // A tree under SNAPSHOT_COUNT_MIN_LEAF_PAGES leaves is left to the cursor
    // path, unwalked.
    r.execute_batch("CREATE TABLE s(x); INSERT INTO s VALUES (1), (2), (3);").unwrap();
    let small = SnapshotPageReader::new(
        Arc::new(std::fs::File::open(&path).unwrap()),
        None,
        4096,
        u32::try_from(std::fs::metadata(&path).unwrap().len() / 4096).unwrap(),
    );
    assert_eq!(count_entries_on_this_thread(&small, root("s"), 4096, &never).unwrap(), None);
    assert_eq!(take_last_snapshot_count(), None);
}

/// bd-w4pr1.13.11 sizing: a tree of one interior level over a few leaves
/// (2,000 rows) is not worth a second thread, so even with 8 workers asked
/// for, count(*) and the filtered aggregate take the serial path; a tree a
/// few times larger gets threads in proportion to its leaves.
#[test]
fn small_trees_stay_serial_and_larger_ones_get_threads_by_leaf_pages() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sizes.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE small(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            "CREATE TABLE medium(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
        ] {
            both(&f, &r, sql).await;
        }
        both(&f, &r, &fill("small", 2_000)).await;
        both(&f, &r, &fill("medium", 20_000)).await;
        set_workers(&f, 8).await;
        for sql in [
            "SELECT count(*) FROM small;",
            "SELECT count(*), sum(a) FROM small WHERE a > 500;",
        ] {
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "`{sql}`");
            assert_eq!(
                take_last_parallel_walk(),
                Some(WalkRecord::Serial(SerialReason::SmallTree)),
                "`{sql}`"
            );
        }
        for sql in [
            "SELECT count(*) FROM medium;",
            "SELECT count(*), sum(a) FROM medium WHERE a > 500;",
        ] {
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "`{sql}`");
            let record = take_last_parallel_walk();
            // About 150 leaves: more than one thread, fewer than 8.
            assert!(
                matches!(record, Some(WalkRecord::Ran { workers, .. }) if (2..8).contains(&workers))
                    || record == Some(WalkRecord::Serial(SerialReason::BudgetExhausted)),
                "`{sql}`: {record:?}"
            );
        }
    });
}

/// bd-w4pr1.13.11 default: without the pragma a connection allows
/// min(available parallelism, 8) workers, and an explicit transaction still
/// reads serially (and sees its own writes).
#[test]
fn the_default_worker_count_and_explicit_transactions() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("default.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let expected = std::thread::available_parallelism().map_or(1, usize::from).min(8);
        assert_eq!(
            frank(&f, "PRAGMA fsqlite.parallel_workers;").await,
            vec![vec![expected.to_string()]]
        );
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);").await;
        both(&f, &r, &fill("t", 30_000)).await;
        let sql = "SELECT count(*), sum(a) FROM t WHERE a > 500;";
        let _ = take_last_parallel_walk();
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
        let record = take_last_parallel_walk();
        if expected > 1 {
            assert!(took_parallel_path(record), "{record:?}");
        } else {
            assert_eq!(record, None);
        }
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "DELETE FROM t WHERE id % 4 = 0;").await;
        for sql in [sql, "SELECT count(*) FROM t;"] {
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "`{sql}`");
            assert_eq!(take_last_parallel_walk(), None, "transaction ran `{sql}` in parallel");
        }
        both(&f, &r, "COMMIT;").await;
    });
}

/// Run `sql` on fsqlite at every worker count and on stock; the answers
/// must be equal. Returns what the last parallel run's walk did.
async fn same_at_every_worker_count(
    f: &Connection,
    r: &rusqlite::Connection,
    sql: &str,
) -> Option<WalkRecord> {
    let expected = stock_result(r, sql);
    let mut record = None;
    for workers in WORKERS {
        set_workers(f, workers).await;
        let _ = take_last_parallel_walk();
        assert_eq!(frank_result(f, sql).await, expected, "workers={workers} `{sql}`");
        record = take_last_parallel_walk();
        if workers == 1 {
            assert_eq!(record, None, "workers=1 must stay serial: `{sql}`");
        }
    }
    record
}

/// An answer or the error message, so a raised error compares as well.
async fn frank_result(c: &Connection, sql: &str) -> std::result::Result<Vec<Vec<String>>, String> {
    match c.query(sql).await {
        Ok(rows) => Ok(rows
            .iter()
            .map(|r| r.values().iter().map(render).collect())
            .collect()),
        Err(e) => Err(e.to_string()),
    }
}

fn stock_result(c: &rusqlite::Connection, sql: &str) -> std::result::Result<Vec<Vec<String>>, String> {
    let mut st = c.prepare(sql).unwrap();
    let n = st.column_count();
    let rows = st.query_map([], |row| {
        Ok((0..n)
            .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!("x{}", b.len()),
            })
            .collect::<Vec<_>>())
    });
    match rows.and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>()) {
        Ok(rows) => Ok(rows),
        Err(e) => Err(e.to_string()),
    }
}

async fn file_pair(dir: &tempfile::TempDir, name: &str) -> (Connection, rusqlite::Connection) {
    let path = dir.path().join(name);
    let f = Connection::open(path.to_str().unwrap()).await.unwrap();
    f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
    (f, rusqlite::Connection::open_in_memory().unwrap())
}

#[test]
fn parallel_aggregates_match_stock_on_the_scorecard_shape() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "shape.db").await;
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 80000) \
             INSERT INTO t SELECT x, (x * 7919) % 1000, 'row-' || x, x * 1.5 FROM s;",
        )
        .await;
        for sql in [
            "SELECT count(*), sum(a) FROM t WHERE a > 500;",
            "SELECT count(*), sum(a), min(a), max(a), count(b) FROM t;",
            "SELECT sum(id), min(id), max(id), count(*) FROM t WHERE a > 100;",
            "SELECT count(*) FROM t WHERE a = 7 OR a = 993;",
            "SELECT min(b), max(b), count(*) FROM t WHERE b > 'row-5' AND a < 100;",
            "SELECT max(c), min(c), count(c) FROM t WHERE c >= 12.5 AND c < 9000;",
            "SELECT sum(a) FROM t WHERE a > 5000;",
            "SELECT count(*) FROM t WHERE a IS NULL;",
            "SELECT count(a) FROM t WHERE b IS NOT NULL AND 500 < a;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
        // A REAL sum depends on addition order, so its plan is ordered: it
        // folds the rows on the statement's own thread (bd-f5922) and no
        // thread walk starts.
        let sql = "SELECT sum(c) FROM t WHERE a > 500;";
        let threads = same_at_every_worker_count(&f, &r, sql).await;
        assert_eq!(threads, None, "`{sql}` started a walk");
        // No thread walk: order-dependent aggregates (ordered plans,
        // bd-f5922), and a rowid range, which seeks instead of scanning.
        for sql in [
            "SELECT avg(a) FROM t;",
            "SELECT total(a) FROM t;",
            "SELECT sum(id), min(id), max(id) FROM t WHERE id > 1000 AND id <= 70000;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert_eq!(threads, None, "`{sql}`");
        }
    });
}

/// The answer to `sql` and the opcodes it executed on this thread. The
/// process-wide total would also count a sibling test's serial loop running
/// on another thread at the same time.
async fn frank_with_opcodes(f: &Connection, sql: &str) -> (Vec<Vec<String>>, u64) {
    set_vdbe_metrics_thread_override(Some(true));
    let before = vdbe_thread_opcodes_executed();
    let rows = frank(f, sql).await;
    let opcodes = vdbe_thread_opcodes_executed() - before;
    set_vdbe_metrics_thread_override(None);
    (rows, opcodes)
}

/// That the parallel aggregate itself answered `sql` over `rows` rows, not
/// some other walk in the program followed by its serial loop: the loop runs
/// at least one opcode per row, the aggregate a handful in all. The one-worker
/// run is the control that the count sees this thread's opcodes at all.
async fn aggregate_answered(f: &Connection, sql: &str, rows: u64) {
    set_workers(f, 1).await;
    let (serial_rows, serial) = frank_with_opcodes(f, sql).await;
    assert!(serial >= rows, "`{sql}`: the serial loop ran only {serial} opcodes");
    set_workers(f, 8).await;
    // Sibling tests can hold the helper budget: retry until a walk runs.
    for _ in 0..200 {
        let _ = take_last_parallel_walk();
        let (parallel_rows, opcodes) = frank_with_opcodes(f, sql).await;
        assert_eq!(parallel_rows, serial_rows, "`{sql}`");
        match take_last_parallel_walk() {
            Some(WalkRecord::Ran { .. }) => {
                assert!(opcodes < 100, "`{sql}`: a walk ran, then {opcodes} opcodes");
                return;
            }
            Some(WalkRecord::Serial(SerialReason::BudgetExhausted)) => {}
            other => panic!("`{sql}`: {other:?}"),
        }
    }
    panic!("`{sql}`: the helper budget never had a thread");
}

/// bd-y9frs: an unfiltered `count(*)` with one `sum` compiles to a `Count`
/// and a serial SUM loop. The plan its scan carries counts and sums in one
/// parallel pass, on a file and on an in-memory database alike.
#[test]
fn unfiltered_count_star_and_sum_run_in_parallel() {
    asupersync::test_utils::run_test(|| async {
        for memory in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = if memory {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            } else {
                file_pair(&dir, "count_sum.db").await
            };
            top_n_table(&f, &r, 80_000).await;
            for sql in [
                "SELECT count(*), sum(a) FROM t;",
                "SELECT sum(a), count(*) FROM t;",
                "SELECT count(*), sum(id) FROM t;",
                "SELECT sum(rowid), count(*) FROM t;",
            ] {
                let threads = same_at_every_worker_count(&f, &r, sql).await;
                assert!(
                    took_parallel_path(threads),
                    "memory={memory}: `{sql}` did not run in parallel: {threads:?}"
                );
                aggregate_answered(&f, sql, 80_000).await;
            }
            // A REAL sum gets an ordered plan (bd-f5922) and starts no thread
            // walk. (On a file the `Count` of `count(*), sum(c)` walks the
            // tree for its own count.)
            for sql in ["SELECT sum(c) FROM t;", "SELECT count(*), sum(c) FROM t;"] {
                let threads = same_at_every_worker_count(&f, &r, sql).await;
                if memory || !sql.contains("count") {
                    assert_eq!(threads, None, "memory={memory}: `{sql}` started a walk");
                }
            }
            // An explicit transaction keeps the program serial.
            set_workers(&f, 8).await;
            both(&f, &r, "BEGIN;").await;
            both(&f, &r, "DELETE FROM t WHERE id % 3 = 0;").await;
            let sql = "SELECT count(*), sum(a) FROM t;";
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "memory={memory}");
            assert_eq!(take_last_parallel_walk(), None, "memory={memory}: transaction");
            both(&f, &r, "COMMIT;").await;
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "memory={memory}");
            assert!(took_parallel_path(take_last_parallel_walk()), "memory={memory}: after COMMIT");
        }
    });
}

#[test]
fn parallel_aggregates_follow_sqlite_type_and_comparison_rules() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "types.db").await;
        // `v` has no affinity, `n` INTEGER, `s` TEXT, `x` REAL: every storage
        // class in each, so comparisons cross classes and coerce by affinity.
        both(&f, &r, "CREATE TABLE m(id INTEGER PRIMARY KEY, v, n INTEGER, s TEXT, x REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 30000) \
             INSERT INTO m SELECT i, \
               CASE i % 6 WHEN 0 THEN i WHEN 1 THEN i * 0.5 WHEN 2 THEN 'v' || i \
                 WHEN 3 THEN x'00ff' WHEN 4 THEN NULL ELSE '' || (i % 100) END, \
               CASE i % 5 WHEN 0 THEN 'abc' WHEN 1 THEN '42' WHEN 2 THEN 3.0 WHEN 3 THEN NULL \
                 ELSE i END, \
               CASE i % 4 WHEN 0 THEN i WHEN 1 THEN 'k' || i WHEN 2 THEN NULL ELSE 7.5 END, \
               CASE i % 3 WHEN 0 THEN i WHEN 1 THEN '12' ELSE 'zz' END \
             FROM q;",
        )
        .await;
        for sql in [
            "SELECT count(*), count(v), min(v), max(v) FROM m;",
            "SELECT count(*), min(v), max(v) FROM m WHERE v > 10;",
            "SELECT count(*), min(v), max(v) FROM m WHERE v < 'v2';",
            "SELECT count(*), max(n), min(n) FROM m WHERE n > 40;",
            "SELECT count(*) FROM m WHERE n = 42;",
            "SELECT count(*) FROM m WHERE n = '42';",
            "SELECT count(*), min(s), max(s) FROM m WHERE s > 500;",
            "SELECT count(*), min(s) FROM m WHERE s = 7.5;",
            "SELECT count(*), max(x), min(x) FROM m WHERE x < 13;",
            "SELECT count(*) FROM m WHERE x = '12';",
            "SELECT count(*) FROM m WHERE v IS NULL OR n IS NULL;",
            "SELECT sum(id), count(*) FROM m WHERE v = 3.0 OR n = 3;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
        // sum() over mixed classes coerces TEXT and adds REALs: the threads
        // decline it, and the REAL column's gets an ordered plan (bd-f5922).
        for sql in ["SELECT sum(v) FROM m;", "SELECT sum(n) FROM m WHERE n > 0;", "SELECT sum(x) FROM m;"] {
            same_at_every_worker_count(&f, &r, sql).await;
        }
    });
}

#[test]
fn parallel_aggregates_read_every_serial_type_as_the_column_opcode_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "serial_types.db").await;
        // The integers 0 and 1 are stored as serial types 8 and 9, with no
        // body bytes; `w` (no affinity) also holds 600, the REAL 600.0, the
        // TEXT '600', 500.5, a BLOB, NULL and integers up to 6 bytes; `z` is
        // INTEGER with 0, 1, negatives and 6-byte values; `x` is REAL, whose
        // integral values are stored as integers and read back as REALs. A
        // cell decoded as the wrong storage class changes one of these answers.
        both(&f, &r, "CREATE TABLE k(id INTEGER PRIMARY KEY, w, z INTEGER, x REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 30000) \
             INSERT INTO k SELECT i, \
               CASE i % 9 WHEN 0 THEN 0 WHEN 1 THEN 1 WHEN 2 THEN 600 WHEN 3 THEN 600.0 \
                 WHEN 4 THEN '600' WHEN 5 THEN 500.5 WHEN 6 THEN x'01' WHEN 7 THEN NULL \
                 ELSE i * 100003 END, \
               CASE i % 4 WHEN 0 THEN 0 WHEN 1 THEN 1 WHEN 2 THEN -i ELSE i * 4294967311 END, \
               CASE i % 3 WHEN 0 THEN 0 WHEN 1 THEN 1 ELSE i END \
             FROM q;",
        )
        .await;
        for sql in [
            "SELECT count(*), count(w), min(w), max(w) FROM k;",
            "SELECT count(*), min(w), max(w) FROM k WHERE w > 500;",
            "SELECT count(*), min(w), max(w) FROM k WHERE w = 600;",
            "SELECT count(*), count(w) FROM k WHERE w = 1 OR w = 0;",
            "SELECT count(*), sum(z), min(z), max(z) FROM k;",
            "SELECT sum(z), count(z) FROM k WHERE z < 2;",
            "SELECT count(*), min(x), max(x) FROM k WHERE x <= 1;",
            "SELECT count(*), sum(id) FROM k WHERE z IS NOT NULL AND w IS NULL;",
            // An integer against a TEXT literal is not an integer comparison:
            // `w` (no affinity) matches only the TEXT '600', `z` (INTEGER)
            // compares '5' as the number 5.
            "SELECT count(*), min(w), max(w) FROM k WHERE w = '600';",
            "SELECT count(*), min(z) FROM k WHERE z > '5';",
            "SELECT count(*), max(z) FROM k WHERE '5' < z;",
            // One plan reading the REAL column, an INTEGER column and the
            // INTEGER PRIMARY KEY: each column keeps its own source and class.
            "SELECT count(*), min(x), max(z), sum(id) FROM k WHERE x <= 1 AND z <> 0;",
            "SELECT min(id), max(x), min(z), count(w) FROM k WHERE z > 0 OR x < 1;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
    });
}

#[test]
fn parallel_sum_raises_integer_overflow_exactly_when_the_serial_sum_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "overflow.db").await;
        both(&f, &r, "CREATE TABLE o(id INTEGER PRIMARY KEY, v INTEGER, w INTEGER, z INTEGER);").await;
        // 40,000 rows of zeros across many leaves; then:
        //  v: MAX at row 1, +1 at row 30,000 and -1 at row 30,001. The total
        //     fits, but in rowid order the running sum passes MAX at row
        //     30,000: SQLite raises. Summing per run and adding the totals,
        //     or checking only the final total, answers MAX.
        //  w: +MAX and -MAX alternating every 1,000 rows. In rowid order the
        //     running sum stays in range: the answer is 0. Adding the runs in
        //     any other order can pass MAX.
        //  z: MIN at row 1 then -1 at the last row: the running sum passes MIN.
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000) \
             INSERT INTO o SELECT i, \
               CASE i WHEN 1 THEN 9223372036854775807 WHEN 30000 THEN 1 WHEN 30001 THEN -1 ELSE 0 END, \
               CASE WHEN i % 1000 <> 0 THEN 0 WHEN (i / 1000) % 2 = 1 THEN 9223372036854775807 \
                 ELSE -9223372036854775807 END, \
               CASE i WHEN 1 THEN -9223372036854775808 WHEN 40000 THEN -1 ELSE 0 END \
             FROM q;",
        )
        .await;
        for sql in [
            "SELECT sum(v) FROM o;",
            "SELECT count(*), sum(v) FROM o;",
            "SELECT sum(w), count(*) FROM o;",
            "SELECT count(*), sum(v) FROM o WHERE w IS NOT NULL;",
            "SELECT sum(w) FROM o;",
            "SELECT sum(w), count(w) FROM o WHERE w <> 0;",
            "SELECT sum(z) FROM o;",
            "SELECT sum(v) FROM o WHERE z = 0;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
        // The negative case itself: stock raises, so must every worker count.
        assert!(stock_result(&r, "SELECT sum(v) FROM o;").is_err());
        assert_eq!(stock_result(&r, "SELECT sum(w) FROM o;").unwrap(), vec![vec!["0".to_owned()]]);
    });
}

#[test]
fn parallel_aggregates_read_aliases_short_rows_and_overflow_payloads() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "layout.db").await;
        // `b` is long enough that most rows spill onto overflow pages, and
        // `a` is stored after it, on an overflow page.
        both(&f, &r, "CREATE TABLE p(id INTEGER PRIMARY KEY, b TEXT, a INTEGER);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 6000) \
             INSERT INTO p SELECT i * 3, replace(hex(zeroblob(1500 + i % 1000)), '0', 'x'), \
               i % 97 FROM q;",
        )
        .await;
        // ALTER TABLE ADD COLUMN: every existing row is one column short and
        // reads the default; later rows store it.
        both(&f, &r, "ALTER TABLE p ADD COLUMN z INTEGER DEFAULT 7;").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 6001 UNION ALL SELECT i + 1 FROM q WHERE i < 6500) \
             INSERT INTO p SELECT i * 3, 'short', i % 97, i % 5 FROM q;",
        )
        .await;
        for sql in [
            "SELECT count(*), sum(a), min(a), max(a) FROM p;",
            "SELECT sum(a), count(*) FROM p WHERE a > 50 AND id > 300;",
            "SELECT sum(id), min(id), max(id) FROM p WHERE a = 3;",
            "SELECT sum(z), count(z), min(z), max(z) FROM p;",
            "SELECT count(*) FROM p WHERE z = 7;",
            "SELECT count(*), sum(a) FROM p WHERE z < 3 OR a > 90;",
            "SELECT max(length(b)) FROM p;",
        ] {
            same_at_every_worker_count(&f, &r, sql).await;
        }
        for sql in [
            "SELECT count(*), sum(a), min(a), max(a) FROM p;",
            "SELECT sum(z), count(z), min(z), max(z) FROM p;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
    });
}

#[test]
fn parallel_aggregates_decline_without_rowid_user_functions_and_transactions() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "decline.db").await;
        both(&f, &r, "CREATE TABLE w(k INTEGER PRIMARY KEY, a INTEGER) WITHOUT ROWID;").await;
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER);").await;
        for table in ["w", "t"] {
            both(
                &f,
                &r,
                &format!(
                    "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 30000) \
                     INSERT INTO {table} SELECT i, i % 1000 FROM q;"
                ),
            )
            .await;
        }
        // WITHOUT ROWID: no plan.
        let threads = same_at_every_worker_count(&f, &r, "SELECT count(*), sum(a) FROM w WHERE a > 5;").await;
        assert_eq!(threads, None);
        // Explicit transaction: serial, and it sees its own writes.
        set_workers(&f, 8).await;
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "UPDATE t SET a = a + 1 WHERE id % 2 = 0;").await;
        let sql = "SELECT count(*), sum(a) FROM t WHERE a > 5;";
        let _ = take_last_parallel_walk();
        assert_eq!(frank_result(&f, sql).await, stock_result(&r, sql));
        assert_eq!(take_last_parallel_walk(), None);
        both(&f, &r, "COMMIT;").await;
        assert!(took_parallel_path(same_at_every_worker_count(&f, &r, sql).await));
        // EXPLAIN is the serial program whatever the worker count.
        set_workers(&f, 1).await;
        let serial = frank(&f, "EXPLAIN SELECT count(*), sum(a) FROM t WHERE a > 5;").await;
        set_workers(&f, 8).await;
        assert_eq!(frank(&f, "EXPLAIN SELECT count(*), sum(a) FROM t WHERE a > 5;").await, serial);
        // An application function anywhere in the registry: serial, with
        // stock's answer (stock computes twice(a) as a * 2).
        f.register_deterministic_scalar_function(Twice);
        let plain = "SELECT count(*), sum(a) FROM t WHERE a > 5;";
        assert_eq!(same_at_every_worker_count(&f, &r, plain).await, None);
        for workers in WORKERS {
            set_workers(&f, workers).await;
            assert_eq!(
                frank_result(&f, "SELECT count(*) FROM t WHERE twice(a) > 5;").await,
                stock_result(&r, "SELECT count(*) FROM t WHERE a * 2 > 5;"),
            );
            assert_eq!(take_last_parallel_walk(), None);
        }
    });
}

struct Twice;

impl fsqlite_func::ScalarFunction for Twice {
    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(args[0].to_integer() * 2))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "twice"
    }
}

#[test]
fn parallel_aggregate_reads_one_committed_snapshot_while_a_writer_commits() {
    const BASE: i64 = 30_000;
    const BATCH: i64 = 500;
    const BATCHES: i64 = 40;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("agg_race.db").to_str().unwrap().to_owned();
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
            f.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);")
                .await
                .unwrap();
            f.execute(&fill("t", BASE)).await.unwrap();
        }
    });
    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        asupersync::test_utils::run_test(|| {
            let path = writer_path.clone();
            async move {
                let w = Connection::open(&path).await.unwrap();
                for batch in 0..BATCHES {
                    let first = BASE + batch * BATCH + 1;
                    let last = first + BATCH - 1;
                    // Every row of a batch has a = 1001: a committed batch
                    // adds exactly BATCH rows and BATCH * 1001 to the sum.
                    w.execute(&format!(
                        "WITH RECURSIVE c(x) AS (SELECT {first} UNION ALL SELECT x + 1 FROM c \
                         WHERE x < {last}) INSERT INTO t SELECT x, 1001, 'w' FROM c;"
                    ))
                    .await
                    .unwrap();
                }
            }
        });
    });
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            set_workers(&f, 4).await;
            let mut parallel_runs = 0_usize;
            let mut previous = 0;
            for _ in 0..60 {
                // Only the writer's rows have a > 1000 (the base rows hold
                // 0..=999): every answer is a whole number of batches.
                let rows = f
                    .query("SELECT count(*), sum(a) FROM t WHERE a > 1000;")
                    .await
                    .unwrap();
                let (SqliteValue::Integer(count), sum) =
                    (&rows[0].values()[0], &rows[0].values()[1])
                else {
                    panic!("count is not an integer");
                };
                assert_eq!(count % BATCH, 0, "partial batch visible: {count}");
                assert!(*count >= previous, "count went back from {previous} to {count}");
                previous = *count;
                let expected = if *count == 0 {
                    SqliteValue::Null
                } else {
                    SqliteValue::Integer(count * 1001)
                };
                assert_eq!(*sum, expected);
                if matches!(take_last_parallel_walk(), Some(WalkRecord::Ran { .. })) {
                    parallel_runs += 1;
                }
            }
            assert!(parallel_runs > 0, "no aggregate ran in parallel");
        }
    });
    writer.join().expect("writer thread");
}

/// `t(id, a, b, c)` with `rows` rows: `a` repeats every 1,000 rows (so about
/// `rows / 1000` rows share each value) and is NULL on every 97th row, `b` is
/// a short text, `c` a REAL.
async fn top_n_table(f: &Connection, r: &rusqlite::Connection, rows: i64) {
    both(f, r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);").await;
    both(
        f,
        r,
        &format!(
            "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < {rows}) \
             INSERT INTO t SELECT x, CASE WHEN x % 97 = 0 THEN NULL ELSE (x * 7919) % 1000 END, \
               'row-' || (x % 5000), x * 1.5 FROM s;"
        ),
    )
    .await;
}

#[test]
fn parallel_top_n_matches_stock_and_keeps_ties_in_scan_order() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "top_n.db").await;
        top_n_table(&f, &r, 80_000).await;
        for sql in [
            // ASC puts the ~800 NULLs first: every kept row ties on its key.
            "SELECT id, a FROM t ORDER BY a LIMIT 10;",
            "SELECT id, a FROM t ORDER BY a LIMIT 10 OFFSET 795;",
            "SELECT * FROM t ORDER BY a DESC LIMIT 25;",
            // 80 rows per value of `a`: the cut falls inside a run of ties.
            "SELECT id, a FROM t WHERE a IS NOT NULL ORDER BY a LIMIT 1000;",
            "SELECT a, id FROM t ORDER BY a NULLS LAST LIMIT 30;",
            "SELECT a, b FROM t ORDER BY a DESC NULLS FIRST LIMIT 900;",
            "SELECT b, a FROM t ORDER BY a, b DESC LIMIT 100;",
            "SELECT b, id FROM t WHERE a > 500 ORDER BY b LIMIT 50;",
            "SELECT id FROM t ORDER BY c DESC LIMIT 7;",
            "SELECT a AS k, id FROM t ORDER BY k DESC LIMIT 12;",
            "SELECT id, a FROM t ORDER BY 2, 1 DESC LIMIT 40;",
            "SELECT rowid, a FROM t ORDER BY a DESC, rowid DESC LIMIT 20;",
            "SELECT id FROM t ORDER BY a LIMIT 1000 OFFSET 24;",
            "SELECT id, b FROM t WHERE a = 7 OR a IS NULL ORDER BY b DESC LIMIT 64;",
            // Fewer rows match than the LIMIT keeps, and none at all.
            "SELECT id, b FROM t WHERE a = 7 ORDER BY b LIMIT 1000;",
            "SELECT id FROM t WHERE a > 5000 ORDER BY a LIMIT 10;",
            // The user-shape scorecard's row: the top-N inside a FROM subquery.
            "SELECT count(*), sum(id) FROM (SELECT id FROM t ORDER BY b DESC LIMIT 10);",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
        // A bound LIMIT is read from its register when the scan starts.
        let sql = "SELECT id, a FROM t ORDER BY a DESC, id LIMIT ?1;";
        for limit in [0_i64, 1, 33, 1024] {
            let expected = stock(&r, &sql.replace("?1", &limit.to_string()));
            for workers in WORKERS {
                set_workers(&f, workers).await;
                let _ = take_last_parallel_walk();
                let rows: Vec<Vec<String>> = f
                    .query_with_params(sql, &[SqliteValue::Integer(limit)])
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.values().iter().map(render).collect())
                    .collect();
                assert_eq!(rows, expected, "workers={workers} LIMIT {limit}");
                let record = take_last_parallel_walk();
                if workers == 1 || limit == 0 {
                    assert_eq!(record, None, "workers={workers} LIMIT {limit}");
                } else if workers == 8 {
                    assert!(took_parallel_path(record), "LIMIT {limit}: {record:?}");
                }
            }
        }
        // LIMIT 0 keeps nothing; a LIMIT over the cap, a collation, DISTINCT,
        // an expression key or result column, and no LIMIT at all stay serial.
        for sql in [
            "SELECT id FROM t ORDER BY a LIMIT 0;",
            "SELECT id, a FROM t ORDER BY a LIMIT 1025;",
            "SELECT id FROM t ORDER BY a LIMIT 1000 OFFSET 25;",
            "SELECT id, b FROM t ORDER BY b COLLATE NOCASE LIMIT 10;",
            "SELECT DISTINCT a FROM t ORDER BY a LIMIT 10;",
            "SELECT id FROM t ORDER BY a + 1 LIMIT 10;",
            "SELECT a * 2, id FROM t ORDER BY a LIMIT 10;",
            "SELECT id, a FROM t WHERE a < 3 ORDER BY a;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert_eq!(threads, None, "`{sql}`");
        }
    });
}

#[test]
fn parallel_top_n_orders_mixed_storage_classes_as_the_sorter_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "top_n_types.db").await;
        // `v` has no affinity and holds every storage class; `x` is REAL, so
        // its integral values are stored as integers and read back as REALs.
        both(&f, &r, "CREATE TABLE m(id INTEGER PRIMARY KEY, v, x REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000) \
             INSERT INTO m SELECT i, \
               CASE i % 6 WHEN 0 THEN i % 50 WHEN 1 THEN (i % 50) * 0.5 WHEN 2 THEN 'v' || (i % 40) \
                 WHEN 3 THEN x'00ff' WHEN 4 THEN NULL ELSE '' || (i % 100) END, \
               CASE i % 3 WHEN 0 THEN i % 70 ELSE (i % 70) + 0.25 END \
             FROM q;",
        )
        .await;
        for sql in [
            "SELECT id, v FROM m ORDER BY v LIMIT 200;",
            "SELECT id, v FROM m ORDER BY v DESC LIMIT 200;",
            "SELECT v, id FROM m WHERE v > 10 ORDER BY v LIMIT 150;",
            "SELECT v, id FROM m WHERE v < 'v2' ORDER BY v DESC LIMIT 150;",
            "SELECT id, x FROM m ORDER BY x LIMIT 90;",
            "SELECT x, v FROM m ORDER BY x DESC, v LIMIT 300;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
    });
}

#[test]
fn parallel_top_n_reads_aliases_short_rows_and_overflow_payloads() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "top_n_layout.db").await;
        // `b` spills onto overflow pages and differs only in length; `a` is
        // stored after it.
        both(&f, &r, "CREATE TABLE p(id INTEGER PRIMARY KEY, b TEXT, a INTEGER);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 6000) \
             INSERT INTO p SELECT i * 3, replace(hex(zeroblob(1500 + i % 1000)), '0', 'x'), \
               i % 97 FROM q;",
        )
        .await;
        both(&f, &r, "ALTER TABLE p ADD COLUMN z INTEGER DEFAULT 7;").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 6001 UNION ALL SELECT i + 1 FROM q WHERE i < 6500) \
             INSERT INTO p SELECT i * 3, 'short', i % 97, i % 5 FROM q;",
        )
        .await;
        for sql in [
            "SELECT id FROM p ORDER BY b DESC LIMIT 20;",
            "SELECT id, a FROM p ORDER BY a DESC, b LIMIT 50;",
            // Short rows read z's default 7; stored z runs 0..=4.
            "SELECT id, z FROM p ORDER BY z DESC LIMIT 40;",
            "SELECT z, id FROM p WHERE a > 90 ORDER BY z LIMIT 40;",
            "SELECT id, a FROM p ORDER BY id DESC LIMIT 5;",
        ] {
            same_at_every_worker_count(&f, &r, sql).await;
        }
        for sql in [
            "SELECT id FROM p ORDER BY b DESC LIMIT 20;",
            "SELECT id, z FROM p ORDER BY z DESC LIMIT 40;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
    });
}

#[test]
fn parallel_top_n_declines_without_rowid_and_inside_transactions() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "top_n_decline.db").await;
        both(&f, &r, "CREATE TABLE w(k INTEGER PRIMARY KEY, a INTEGER) WITHOUT ROWID;").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 30000) \
             INSERT INTO w SELECT i, i % 1000 FROM q;",
        )
        .await;
        top_n_table(&f, &r, 40_000).await;
        let threads =
            same_at_every_worker_count(&f, &r, "SELECT k, a FROM w ORDER BY a LIMIT 10;").await;
        assert_eq!(threads, None);
        // Explicit transaction: serial, and it sees its own writes.
        set_workers(&f, 8).await;
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "UPDATE t SET a = -1 WHERE id % 1000 = 3;").await;
        let sql = "SELECT id, a FROM t ORDER BY a LIMIT 50;";
        let _ = take_last_parallel_walk();
        assert_eq!(frank_result(&f, sql).await, stock_result(&r, sql));
        assert_eq!(take_last_parallel_walk(), None);
        both(&f, &r, "COMMIT;").await;
        assert!(took_parallel_path(same_at_every_worker_count(&f, &r, sql).await));
        // EXPLAIN is the serial program whatever the worker count.
        set_workers(&f, 1).await;
        let serial = frank(&f, &format!("EXPLAIN {sql}")).await;
        set_workers(&f, 8).await;
        assert_eq!(frank(&f, &format!("EXPLAIN {sql}")).await, serial);
        // An application function anywhere in the registry: serial.
        f.register_deterministic_scalar_function(Twice);
        assert_eq!(same_at_every_worker_count(&f, &r, sql).await, None);
    });
}

#[test]
fn parallel_top_n_reads_one_committed_snapshot_while_a_writer_commits() {
    const BASE: i64 = 30_000;
    const BATCH: i64 = 100;
    const BATCHES: i64 = 9;
    const LIMIT: usize = 1000;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("top_n_race.db").to_str().unwrap().to_owned();
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
            f.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);")
                .await
                .unwrap();
            f.execute(&fill("t", BASE)).await.unwrap();
        }
    });
    let writer_path = path.clone();
    let writer = std::thread::spawn(move || {
        asupersync::test_utils::run_test(|| {
            let path = writer_path.clone();
            async move {
                let w = Connection::open(&path).await.unwrap();
                for batch in 0..BATCHES {
                    let first = BASE + batch * BATCH + 1;
                    let last = first + BATCH - 1;
                    // Every row of a batch has a = -1, below every base row:
                    // a committed batch puts exactly BATCH more of them first.
                    w.execute(&format!(
                        "WITH RECURSIVE c(x) AS (SELECT {first} UNION ALL SELECT x + 1 FROM c \
                         WHERE x < {last}) INSERT INTO t SELECT x, -1, 'w' FROM c;"
                    ))
                    .await
                    .unwrap();
                }
            }
        });
    });
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            set_workers(&f, 4).await;
            // The base rows in (a, id) order, as `fill` wrote them.
            let mut base: Vec<(i64, i64)> = (1..=BASE).map(|id| ((id * 7919) % 1000, id)).collect();
            base.sort_unstable();
            let batch = usize::try_from(BATCH).unwrap();
            let mut parallel_runs = 0_usize;
            let mut previous = 0;
            for _ in 0..60 {
                let rows = f
                    .query(&format!("SELECT a, id FROM t ORDER BY a LIMIT {LIMIT};"))
                    .await
                    .unwrap();
                assert_eq!(rows.len(), LIMIT);
                let keys: Vec<(i64, i64)> = rows
                    .iter()
                    .map(|row| match (&row.values()[0], &row.values()[1]) {
                        (SqliteValue::Integer(a), SqliteValue::Integer(id)) => (*a, *id),
                        other => panic!("not two integers: {other:?}"),
                    })
                    .collect();
                // Equal keys come out in scan (rowid) order.
                assert!(keys.windows(2).all(|w| w[0] < w[1]), "rows out of (a, id) order");
                let written = keys.iter().filter(|(a, _)| *a == -1).count();
                assert_eq!(written % batch, 0, "partial batch visible: {written}");
                assert!(written >= previous, "batches went back from {previous} to {written}");
                previous = written;
                // The rest are the base rows that come first.
                assert_eq!(keys[written..], base[..LIMIT - written]);
                if matches!(take_last_parallel_walk(), Some(WalkRecord::Ran { .. })) {
                    parallel_runs += 1;
                }
            }
            assert!(parallel_runs > 0, "no top-N ran in parallel");
        }
    });
    writer.join().expect("writer thread");
}

/// bd-w4pr1.13.11.2: a `:memory:` database has no WAL. Each commit writes its
/// image into the memory file, so an autocommit read of that file on several
/// threads must answer exactly as the serial loop does: before and after
/// writes of every kind, each of which changes the bytes the next reader
/// reads. Inside an explicit transaction the reads stay serial and see the
/// transaction's own deletes.
#[test]
fn memory_databases_run_parallel_scans_on_their_committed_image() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        top_n_table(&f, &r, 80_000).await;
        // `count(*)` walks a memory image on the statement's own thread at
        // every worker count: more threads would only contend for its lock.
        let count = "SELECT count(*) FROM t;";
        let counted_here = |when: &str| {
            assert_eq!(take_last_parallel_walk(), None, "{when}: `{count}` ran a parallel walk");
            let record = take_last_snapshot_count()
                .unwrap_or_else(|| panic!("{when}: `{count}` did not walk the snapshot"));
            assert!(
                record.counted && record.leaves_walked >= SNAPSHOT_COUNT_MIN_LEAF_PAGES,
                "{when}: {record:?}"
            );
        };
        let parallel = [
            "SELECT count(*), sum(a) FROM t WHERE a > 500;",
            "SELECT count(*), sum(a), min(a), max(a), count(b) FROM t;",
            "SELECT id, a FROM t WHERE a IS NOT NULL ORDER BY a LIMIT 1000;",
            "SELECT * FROM t ORDER BY a DESC LIMIT 25;",
        ];
        for write in [
            None,
            Some("UPDATE t SET a = a + 1 WHERE id % 7 = 0;"),
            Some("DELETE FROM t WHERE id BETWEEN 20000 AND 26000;"),
            Some("INSERT INTO t SELECT id + 100000, a, b, c FROM t WHERE id % 5 = 0;"),
        ] {
            if let Some(sql) = write {
                both(&f, &r, sql).await;
            }
            for sql in parallel {
                let threads = same_at_every_worker_count(&f, &r, sql).await;
                assert!(
                    took_parallel_path(threads),
                    "after {write:?}: `{sql}` did not run in parallel: {threads:?}"
                );
            }
            for workers in WORKERS {
                set_workers(&f, workers).await;
                let _ = take_last_parallel_walk();
                let _ = take_last_snapshot_count();
                assert_eq!(frank(&f, count).await, stock(&r, count), "workers={workers}");
                counted_here(&format!("after {write:?}, workers={workers}"));
            }
        }
        set_workers(&f, 8).await;
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "DELETE FROM t WHERE id % 3 = 0;").await;
        for sql in parallel.into_iter().chain([count]) {
            let _ = take_last_parallel_walk();
            let _ = take_last_snapshot_count();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "in the transaction: `{sql}`");
            assert_eq!(take_last_parallel_walk(), None, "transaction ran `{sql}` in parallel");
            assert_eq!(take_last_snapshot_count(), None, "transaction walked `{sql}`");
        }
        both(&f, &r, "COMMIT;").await;
        for sql in parallel {
            let _ = take_last_parallel_walk();
            assert_eq!(frank(&f, sql).await, stock(&r, sql), "after COMMIT: `{sql}`");
            assert!(took_parallel_path(take_last_parallel_walk()), "after COMMIT: `{sql}`");
        }
        let _ = take_last_snapshot_count();
        assert_eq!(frank(&f, count).await, stock(&r, count), "after COMMIT");
        counted_here("after COMMIT");
    });
}

/// The shell's sequence: autocommit writes straight before the scan, with no
/// statement between them that could flush or drop the parked writer.
#[test]
fn memory_scans_straight_after_autocommit_writes() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        set_workers(&f, 8).await;
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE s(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM s WHERE v < 200000) \
             INSERT INTO t SELECT v, (v * 7919) % 1000, 'row-' || v, v * 1.5 FROM s;",
        )
        .await;
        for write in [
            None,
            Some("UPDATE t SET a = a + 1 WHERE id % 10 = 0;"),
            Some("DELETE FROM t WHERE id % 7 = 0;"),
            Some("UPDATE t SET b = 'x' WHERE id = 5;"),
        ] {
            if let Some(write) = write {
                both(&f, &r, write).await;
            }
            for sql in [
                "SELECT sum(a), max(c), count(b) FROM t;",
                "SELECT id, b FROM t ORDER BY a DESC, id LIMIT 7;",
            ] {
                let _ = take_last_parallel_walk();
                assert_eq!(frank(&f, sql).await, stock(&r, sql), "after {write:?}: `{sql}`");
                let walk = take_last_parallel_walk();
                assert!(took_parallel_path(walk), "after {write:?}: `{sql}`: {walk:?}");
            }
        }
    });
}

/// The two scorecard joins' tables: `p(k)` holds keys into `t`'s rowids,
/// NULL every 97th row, some past `t`'s last rowid, many repeated; `u` is
/// keyed by its INTEGER PRIMARY KEY `a`, the value `t.a` cycles through, and
/// its names have several lengths, characters past ASCII and NULLs.
async fn join_tables(f: &Connection, r: &rusqlite::Connection) {
    both(f, r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, name TEXT);").await;
    both(
        f,
        r,
        "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 60000) \
         INSERT INTO t SELECT x, CASE WHEN x % 89 = 0 THEN NULL ELSE (x * 7919) % 1000 END, \
           'name-' || x FROM s;",
    )
    .await;
    both(f, r, "CREATE TABLE p(id INTEGER PRIMARY KEY, k INTEGER);").await;
    both(
        f,
        r,
        "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 80000) \
         INSERT INTO p SELECT x, CASE WHEN x % 97 = 0 THEN NULL ELSE (x * 31) % 70000 END FROM s;",
    )
    .await;
    both(f, r, "CREATE TABLE u(a INTEGER PRIMARY KEY, name TEXT);").await;
    both(
        f,
        r,
        "WITH RECURSIVE s(x) AS (SELECT 0 UNION ALL SELECT x + 1 FROM s WHERE x < 999) \
         INSERT INTO u SELECT x, CASE x % 5 WHEN 0 THEN NULL WHEN 1 THEN 'ü' || x \
           WHEN 2 THEN '' ELSE substr('abcdefghijklmnopqrstuvwxyz', 1, x % 26) END FROM s;",
    )
    .await;
}

/// bd-w4pr1.13.11.3: an ungrouped aggregate over a join that scans its outer
/// table and looks each row's inner row up by rowid runs on several threads,
/// on a file and on an in-memory database alike, and answers as stock does.
#[test]
fn parallel_join_aggregates_match_stock_on_the_scorecard_shapes() {
    asupersync::test_utils::run_test(|| async {
        for memory in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = if memory {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            } else {
                file_pair(&dir, "join.db").await
            };
            join_tables(&f, &r).await;
            let parallel = [
                "SELECT count(*), sum(t.a) FROM p CROSS JOIN t WHERE t.id = p.k;",
                "SELECT count(*), sum(length(u.name)) FROM t JOIN u ON u.a = t.a;",
                "SELECT count(*), sum(t.a), min(t.name), max(t.name), count(p.k) \
                 FROM p JOIN t ON t.id = p.k;",
                "SELECT min(p.id), max(p.id), sum(p.id), count(t.a) FROM p, t WHERE t.id = p.k;",
                "SELECT max(length(t.name)), min(length(u.name)), count(u.name) \
                 FROM t JOIN u ON u.a = t.a;",
                "SELECT count(*), sum(q.a) FROM t AS o JOIN t AS q ON q.id = o.a;",
                "SELECT sum(t.a), count(*) FROM p JOIN t ON t.id = p.id;",
            ];
            for sql in parallel {
                let threads = same_at_every_worker_count(&f, &r, sql).await;
                assert!(
                    took_parallel_path(threads),
                    "memory={memory}: `{sql}` did not run in parallel: {threads:?}"
                );
            }
            aggregate_answered(&f, parallel[0], 80_000).await;
            aggregate_answered(&f, parallel[1], 60_000).await;
            // A page cache of a page or two: the threads read most inner pages
            // once per lookup, with the same answers.
            both(&f, &r, "PRAGMA cache_size = 2;").await;
            for sql in parallel {
                same_at_every_worker_count(&f, &r, sql).await;
            }
            both(&f, &r, "PRAGMA cache_size = -2000;").await;
            // Writes between scans: each scan reads the latest commit.
            both(&f, &r, "UPDATE t SET a = a + 1 WHERE id % 10 = 0;").await;
            both(&f, &r, "DELETE FROM t WHERE id % 7 = 0;").await;
            both(&f, &r, "UPDATE p SET k = NULL WHERE id % 11 = 0;").await;
            for sql in parallel {
                same_at_every_worker_count(&f, &r, sql).await;
            }
        }
    });
}

/// `MustBeInt` turns a REAL, TEXT or BLOB key that names an integer into
/// that rowid ('5' and 5.0 find rowid 5) and rejects the rest; the threads
/// decline such a key, and the serial loop gives stock's answer. A walk that
/// skipped those keys, as it skips a NULL, would miss their rows.
#[test]
fn parallel_join_aggregates_decline_keys_must_be_int_converts() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "keys.db").await;
        both(&f, &r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 40000) \
             INSERT INTO t SELECT x, x % 1000 FROM s;",
        )
        .await;
        // `k` has no affinity, so it keeps every storage class.
        both(&f, &r, "CREATE TABLE p(id INTEGER PRIMARY KEY, k);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 50000) \
             INSERT INTO p SELECT x, x % 45000 FROM s;",
        )
        .await;
        let sql = "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k;";
        let threads = same_at_every_worker_count(&f, &r, sql).await;
        assert!(took_parallel_path(threads), "`{sql}`: {threads:?}");
        for (id, key) in [
            (40_001, "'5'"),
            (40_002, "5.0"),
            (40_003, "2.5"),
            (40_004, "'abc'"),
            (40_005, "x'05'"),
            (40_006, "' 7'"),
            (40_007, "'9223372036854775807'"),
        ] {
            both(&f, &r, &format!("UPDATE p SET k = {key} WHERE id = {id};")).await;
            same_at_every_worker_count(&f, &r, sql).await;
            // The serial loop answered: one opcode or more per outer row.
            set_workers(&f, 8).await;
            let (_, opcodes) = frank_with_opcodes(&f, sql).await;
            assert!(opcodes >= 50_000, "key {key}: only {opcodes} opcodes");
        }
        // The REAL and TEXT keys that name rowids are counted.
        let counted = stock(&r, sql);
        both(&f, &r, "UPDATE p SET k = NULL WHERE id IN (40001, 40002);").await;
        assert_ne!(stock(&r, sql), counted, "the converted keys found no rows");
        assert_eq!(frank(&f, sql).await, stock(&r, sql));
    });
}

/// Shapes the threads do not compute exactly as the loop stay serial: a LEFT
/// JOIN, a filter anywhere, an order-dependent or unplanned aggregate, a REAL
/// key or sum, another collation, an explicit transaction and an
/// application function.
#[test]
fn parallel_join_aggregates_stay_serial_where_they_must() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "serial.db").await;
        join_tables(&f, &r).await;
        both(&f, &r, "CREATE TABLE c(id INTEGER PRIMARY KEY, k REAL, x REAL, s TEXT COLLATE NOCASE);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000) \
             INSERT INTO c SELECT i, i % 50000, i * 0.5, CASE i % 3 WHEN 0 THEN 'B' ELSE 'a' END FROM q;",
        )
        .await;
        for sql in [
            "SELECT count(*), sum(t.a) FROM p LEFT JOIN t ON t.id = p.k;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k WHERE t.a > 500;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k AND p.id % 2 = 0;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k WHERE p.id > 100;",
            "SELECT avg(t.a) FROM p JOIN t ON t.id = p.k;",
            "SELECT total(t.a) FROM p JOIN t ON t.id = p.k;",
            "SELECT sum(t.a + 1) FROM p JOIN t ON t.id = p.k;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k + 1;",
            "SELECT count(*), sum(t.a) FROM c JOIN t ON t.id = c.k;",
            "SELECT sum(c.x) FROM t JOIN c ON c.id = t.id;",
            "SELECT min(c.s), max(c.s) FROM t JOIN c ON c.id = t.id;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k ORDER BY 1;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert_eq!(threads, None, "`{sql}` started a walk");
        }
        // A count or a length's sum reads no collation, and an integer key
        // walks.
        for sql in [
            "SELECT count(c.s), sum(length(c.s)) FROM t JOIN c ON c.id = t.id;",
            "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}`: {threads:?}");
        }
        // An explicit transaction: serial, and it sees its own writes.
        let sql = "SELECT count(*), sum(t.a) FROM p JOIN t ON t.id = p.k;";
        set_workers(&f, 8).await;
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "UPDATE t SET a = a * 3 WHERE id % 2 = 0;").await;
        let _ = take_last_parallel_walk();
        assert_eq!(frank_result(&f, sql).await, stock_result(&r, sql));
        assert_eq!(take_last_parallel_walk(), None);
        both(&f, &r, "COMMIT;").await;
        assert!(took_parallel_path(same_at_every_worker_count(&f, &r, sql).await));
        // An application function anywhere in the registry: serial.
        f.register_deterministic_scalar_function(Twice);
        assert_eq!(same_at_every_worker_count(&f, &r, sql).await, None);
    });
}

/// The joined rows fold in outer-scan order, so an integer `sum` raises
/// exactly when the serial running sum leaves the range; inner rows on
/// overflow pages and rows ALTER TABLE left short read as the loop reads
/// them.
#[test]
fn parallel_join_aggregates_overflow_and_layout_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "overflow.db").await;
        both(&f, &r, "CREATE TABLE v(id INTEGER PRIMARY KEY, v INTEGER, b TEXT);").await;
        // v: MAX at 1, +1 at 2, -1 at 3, zeros after; `b` spills onto
        // overflow pages, longer on every row.
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 3000) \
             INSERT INTO v SELECT i, CASE i WHEN 1 THEN 9223372036854775807 WHEN 2 THEN 1 \
               WHEN 3 THEN -1 ELSE 0 END, replace(hex(zeroblob(1500 + i % 1000)), '0', 'é') FROM q;",
        )
        .await;
        both(&f, &r, "ALTER TABLE v ADD COLUMN z INTEGER DEFAULT 7;").await;
        both(&f, &r, "UPDATE v SET z = id % 5 WHERE id > 2500;").await;
        // `up` visits 1, then 2 (MAX + 1 overflows) far down the scan;
        // `down` visits 1, then 3, then 2: the running sum stays in range.
        for (table, second, third) in [("up", 2, 3), ("down", 3, 2)] {
            both(&f, &r, &format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, k INTEGER);")).await;
            both(
                &f,
                &r,
                &format!(
                    "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 60000) \
                     INSERT INTO {table} SELECT i, CASE i WHEN 1 THEN 1 WHEN 40000 THEN {second} \
                       WHEN 40001 THEN {third} ELSE 4 + i % 2900 END FROM q;"
                ),
            )
            .await;
        }
        for sql in [
            "SELECT sum(v.v) FROM up JOIN v ON v.id = up.k;",
            "SELECT count(*), sum(v.v) FROM down JOIN v ON v.id = down.k;",
            "SELECT count(*), sum(length(v.b)), max(length(v.b)), sum(v.z), min(v.z) \
             FROM up JOIN v ON v.id = up.k;",
            "SELECT count(v.z), max(v.z), sum(v.z) FROM down JOIN v ON v.id = down.k;",
        ] {
            let threads = same_at_every_worker_count(&f, &r, sql).await;
            assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        }
        // The negative case itself: stock raises on `up`, not on `down`.
        assert!(stock_result(&r, "SELECT sum(v.v) FROM up JOIN v ON v.id = up.k;").is_err());
        assert_eq!(
            stock_result(&r, "SELECT sum(v.v) FROM down JOIN v ON v.id = down.k;").unwrap(),
            vec![vec!["9223372036854775807".to_owned()]]
        );
        // Empty tables on either side.
        both(&f, &r, "CREATE TABLE e(id INTEGER PRIMARY KEY, k INTEGER);").await;
        for sql in [
            "SELECT count(*), sum(v.v), max(v.b) FROM e JOIN v ON v.id = e.k;",
            "SELECT count(*), sum(e.k) FROM up JOIN e ON e.id = up.k;",
        ] {
            same_at_every_worker_count(&f, &r, sql).await;
        }
    });
}

/// `length()` of every storage class, as the builtin the serial loop calls
/// computes it: a TEXT's characters before its first NUL (not its bytes), a
/// BLOB's bytes, a number's text (a REAL column's stored integer reads as a
/// REAL, so 100 is '100.0'), NULL for NULL.
#[test]
fn parallel_join_length_reads_every_storage_class_as_the_builtin_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "length.db").await;
        both(&f, &r, "CREATE TABLE w(id INTEGER PRIMARY KEY, v, x REAL);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 800) \
             INSERT INTO w SELECT i, CASE i % 8 WHEN 0 THEN x'00ff00' WHEN 1 THEN 12345 \
               WHEN 2 THEN -7 WHEN 3 THEN 3.25 WHEN 4 THEN 'ab' || char(0) || 'cd' \
               WHEN 5 THEN NULL WHEN 6 THEN 'héllo' ELSE '' END, \
               CASE i % 3 WHEN 0 THEN 100 WHEN 1 THEN -0.5 ELSE NULL END FROM q;",
        )
        .await;
        both(&f, &r, "CREATE TABLE o(id INTEGER PRIMARY KEY, k INTEGER);").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 50000) \
             INSERT INTO o SELECT i, 1 + (i * 13) % 800 FROM q;",
        )
        .await;
        let sql = "SELECT count(*), sum(length(w.v)), max(length(w.v)), min(length(w.v)), \
                   count(length(w.v)), sum(length(w.x)), max(length(w.x)) FROM o JOIN w ON w.id = o.k;";
        let threads = same_at_every_worker_count(&f, &r, sql).await;
        assert!(took_parallel_path(threads), "`{sql}` did not run in parallel: {threads:?}");
        // The negative case: a byte count would differ from stock on 'héllo'
        // and on the TEXT with a NUL in it.
        assert_ne!(
            stock(&r, "SELECT sum(length(v)) FROM w WHERE typeof(v) = 'text';"),
            stock(&r, "SELECT sum(length(CAST(v AS BLOB))) FROM w WHERE typeof(v) = 'text';"),
        );
    });
}

/// The table the index-build tests index (bd-w4pr1.13.11.4), `rows` rows:
/// - `a` repeats each value about every thousand rows, so equal keys are
///   spread over every run of subtrees, with a NULL every 97th row;
/// - `b` is text in three letter cases;
/// - `c` is a REAL column that stores half its values as integers;
/// - `d` is text, every thousandth value too long for an index cell, so it
///   spills onto overflow pages;
/// - `e` and `g` came from ALTER TABLE ADD COLUMN, so most rows are short
///   and read their defaults.
async fn index_table(f: &Connection, r: &rusqlite::Connection, rows: i64) {
    both(f, r, "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, d TEXT);").await;
    both(
        f,
        r,
        &format!(
            "WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < {rows}) \
             INSERT INTO t SELECT x, CASE WHEN x % 97 = 0 THEN NULL ELSE (x * 7919) % 1000 END, \
               CASE x % 3 WHEN 0 THEN 'Row-' WHEN 1 THEN 'row-' ELSE 'ROW-' END || (x % 5000), \
               CASE WHEN x % 2 = 0 THEN x / 2 ELSE x * 1.5 END, \
               CASE WHEN x % 1000 = 0 THEN replace(hex(zeroblob(1500)), '00', 'zy') || x \
                 ELSE 'k' || x END FROM s;"
        ),
    )
    .await;
    both(f, r, "ALTER TABLE t ADD COLUMN e TEXT DEFAULT 'dflt';").await;
    both(f, r, "ALTER TABLE t ADD COLUMN g INTEGER DEFAULT 42;").await;
    both(f, r, "UPDATE t SET e = 'v' || (id % 7), g = id % 3 WHERE id % 5 = 0;").await;
}

/// The indexes the index-build tests create over [`index_table`], each a
/// shape the parallel build takes, and the queries that read each through
/// its index.
const PARALLEL_INDEXES: [(&str, &str, &str); 10] = [
    ("i_a", "CREATE INDEX i_a ON t(a);", "SELECT count(*), sum(id) FROM t WHERE a = 7;"),
    (
        "i_a_desc",
        "CREATE INDEX i_a_desc ON t(a DESC);",
        "SELECT count(*), max(id) FROM t WHERE a > 990;",
    ),
    (
        "i_b",
        "CREATE INDEX i_b ON t(b COLLATE NOCASE);",
        "SELECT count(*), min(id) FROM t WHERE b = 'ROW-17' COLLATE NOCASE;",
    ),
    (
        "i_ab",
        "CREATE INDEX i_ab ON t(a, b DESC);",
        "SELECT id FROM t WHERE a = 3 ORDER BY b DESC;",
    ),
    ("i_c", "CREATE INDEX i_c ON t(c);", "SELECT id, c FROM t WHERE c BETWEEN 100 AND 104;"),
    (
        "i_d",
        "CREATE INDEX i_d ON t(d);",
        "SELECT id, length(d) FROM t WHERE d > 'zy' ORDER BY d LIMIT 5;",
    ),
    (
        "i_eg",
        "CREATE INDEX i_eg ON t(e, g);",
        "SELECT count(*), sum(id) FROM t WHERE e = 'dflt' AND g = 42;",
    ),
    ("i_id", "CREATE INDEX i_id ON t(id);", "SELECT count(*) FROM t WHERE id > 59000;"),
    (
        "u_ida",
        "CREATE UNIQUE INDEX u_ida ON t(id, a);",
        "SELECT count(*) FROM t WHERE id = 97 AND a IS NULL;",
    ),
    ("u_d", "CREATE UNIQUE INDEX u_d ON t(d);", "SELECT id FROM t WHERE d = 'k12345';"),
];

/// Run `create` on fsqlite, which must build its index on several threads
/// with the sorted records loaded page by page: the program then runs a
/// handful of opcodes in all. A naive build whose records were not in index
/// order still leaves a correct index (the bulk load declines and the
/// per-record `IdxInsert` loop runs, several opcodes a row), so the count is
/// what tells the two apart. Sibling tests can hold the helper budget: the
/// index is dropped and built again until a walk runs.
async fn index_built_in_parallel(f: &Connection, name: &str, create: &str) {
    for _ in 0..200 {
        let _ = take_last_parallel_walk();
        let (_, opcodes) = frank_with_opcodes(f, create).await;
        match take_last_parallel_walk() {
            Some(WalkRecord::Ran { .. }) => {
                assert!(opcodes < 100, "`{create}`: a walk ran, then {opcodes} opcodes");
                return;
            }
            Some(WalkRecord::Serial(SerialReason::BudgetExhausted)) => {
                frank(f, &format!("DROP INDEX {name};")).await;
            }
            other => panic!("`{create}`: {other:?}"),
        }
    }
    panic!("`{create}`: the helper budget never had a thread");
}

/// bd-w4pr1.13.11.4: CREATE INDEX on a rowid table whose key terms are
/// stored columns builds its records on several threads and loads them in
/// index order. Stock 3.54.1 is the oracle twice over: the queries read
/// each index as stock reads its own, and stock's integrity_check on
/// fsqlite's file checks every entry of every index against its row and
/// the order of each b-tree. The negative cases:
/// - equal keys must stay in rowid order across the threads' runs, or the
///   bulk load declines (the opcode count catches it) or a b-tree is out
///   of order (stock's check catches it);
/// - a REAL column's stored integer keys as that integer, as stock's CREATE
///   INDEX keys it (bd-wbefq), on one thread and on eight;
/// - a short row's key is its column's default;
/// - a duplicate under a UNIQUE index fails as stock fails, and leaves no
///   index behind.
///
/// The file one worker builds must be byte for byte the file eight workers
/// build.
#[test]
fn parallel_index_builds_match_stock_and_the_serial_build() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut files = Vec::new();
        for workers in [1, 8] {
            let name = format!("index_build_{workers}.db");
            let path = dir.path().join(&name);
            let f = Connection::open(path.to_str().unwrap()).await.unwrap();
            f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
            let r = &rusqlite::Connection::open_in_memory().unwrap();
            index_table(&f, r, 60_000).await;
            set_workers(&f, workers).await;
            for (index, create, query) in PARALLEL_INDEXES {
                if workers == 1 {
                    let _ = take_last_parallel_walk();
                    let (_, opcodes) = frank_with_opcodes(&f, create).await;
                    assert_eq!(take_last_parallel_walk(), None, "`{create}` walked at 1 worker");
                    assert!(opcodes >= 60_000, "`{create}`: the serial scan ran {opcodes} opcodes");
                } else {
                    index_built_in_parallel(&f, index, create).await;
                }
                r.execute_batch(create).unwrap();
                assert_eq!(frank_result(&f, query).await, stock_result(r, query), "`{query}`");
            }
            // REINDEX rebuilds every index of the table with the same
            // program; the queries below read what it built.
            let _ = take_last_parallel_walk();
            frank(&f, "REINDEX t;").await;
            r.execute_batch("REINDEX t;").unwrap();
            if workers == 8 {
                assert!(took_parallel_path(take_last_parallel_walk()), "REINDEX was serial");
            }
            // A UNIQUE index over a repeated key fails as stock fails and
            // leaves nothing behind.
            let create = "CREATE UNIQUE INDEX u_a ON t(a);";
            let _ = take_last_parallel_walk();
            let failed = frank_result(&f, create).await;
            assert_eq!(failed, stock_result(r, create), "`{create}`");
            assert!(failed.is_err(), "`{create}` succeeded");
            if workers == 8 {
                assert!(took_parallel_path(take_last_parallel_walk()), "`{create}` was serial");
            }
            let left = "SELECT count(*) FROM sqlite_master WHERE name = 'u_a';";
            assert_eq!(frank(&f, left).await, vec![vec!["0".to_owned()]]);
            assert_eq!(frank(&f, "PRAGMA integrity_check;").await, vec![vec!["'ok'".to_owned()]]);
            f.close().await.unwrap();
            let stock_reader = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(stock(&stock_reader, "PRAGMA integrity_check;"), vec![vec!["'ok'".to_owned()]]);
            for (_, _, query) in PARALLEL_INDEXES {
                assert_eq!(stock(&stock_reader, query), stock(r, query), "stock on fsqlite's file: `{query}`");
            }
            drop(stock_reader);
            let mut file = std::fs::read(&path).unwrap();
            // Header bytes 76..92 hold the file's random identity
            // (`db_file_id`), which differs between any two files.
            file[76..92].fill(0);
            files.push(file);
        }
        let page_size = 4096;
        let differing: Vec<(usize, Vec<usize>)> = files[0]
            .chunks(page_size)
            .zip(files[1].chunks(page_size))
            .enumerate()
            .filter(|(_, (serial, parallel))| serial != parallel)
            .map(|(page, (serial, parallel))| {
                let offsets = serial
                    .iter()
                    .zip(parallel.iter())
                    .enumerate()
                    .filter(|(_, (a, b))| a != b)
                    .map(|(offset, _)| offset)
                    .take(8)
                    .collect();
                (page + 1, offsets)
            })
            .collect();
        assert!(
            files[0].len() == files[1].len() && differing.is_empty(),
            "the 8-worker file ({} bytes) differs from the 1-worker file ({} bytes) on pages \
             (page, first offsets): {differing:?}",
            files[1].len(),
            files[0].len(),
        );
    });
}

/// bd-w4pr1.13.11.4: the index builds that stay serial, and stay right:
/// - an expression index;
/// - a partial index;
/// - a key on a VIRTUAL generated column;
/// - a WITHOUT ROWID table;
/// - an explicit transaction, whose own uncommitted rows the committed
///   snapshot the threads read does not hold. The index must hold them.
#[test]
fn parallel_index_builds_stay_serial_where_they_must() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = file_pair(&dir, "index_build_serial.db").await;
        index_table(&f, &r, 40_000).await;
        both(
            &f,
            &r,
            "CREATE TABLE gen(id INTEGER PRIMARY KEY, a INTEGER, v INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL);",
        )
        .await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000) \
             INSERT INTO gen(id, a) SELECT i, i % 777 FROM q;",
        )
        .await;
        both(&f, &r, "CREATE TABLE w(k INTEGER PRIMARY KEY, a INTEGER) WITHOUT ROWID;").await;
        both(
            &f,
            &r,
            "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000) \
             INSERT INTO w SELECT i, i % 1000 FROM q;",
        )
        .await;
        set_workers(&f, 8).await;
        for (create, query) in [
            ("CREATE INDEX x_expr ON t(a + 1);", "SELECT count(*) FROM t WHERE a + 1 = 8;"),
            ("CREATE INDEX x_part ON t(a) WHERE a > 500;", "SELECT count(*) FROM t WHERE a = 700 AND a > 500;"),
            ("CREATE INDEX x_gen ON gen(v);", "SELECT count(*), sum(id) FROM gen WHERE v = 20;"),
            ("CREATE INDEX x_w ON w(a);", "SELECT count(*), sum(k) FROM w WHERE a = 9;"),
        ] {
            let _ = take_last_parallel_walk();
            both(&f, &r, create).await;
            assert_eq!(take_last_parallel_walk(), None, "`{create}` walked");
            assert_eq!(frank_result(&f, query).await, stock_result(&r, query), "`{query}`");
        }
        both(&f, &r, "BEGIN;").await;
        both(&f, &r, "UPDATE t SET b = 'mine' WHERE id % 1000 = 1;").await;
        both(
            &f,
            &r,
            "INSERT INTO t(id, a, b) SELECT id + 100000, a, 'mine' FROM t WHERE id <= 300;",
        )
        .await;
        let _ = take_last_parallel_walk();
        both(&f, &r, "CREATE INDEX x_txn ON t(b);").await;
        assert_eq!(take_last_parallel_walk(), None, "the index build inside BEGIN walked");
        let query = "SELECT count(*), sum(id) FROM t WHERE b = 'mine';";
        assert_eq!(frank_result(&f, query).await, stock_result(&r, query));
        both(&f, &r, "COMMIT;").await;
        assert_eq!(frank_result(&f, query).await, stock_result(&r, query));
        assert_eq!(frank(&f, "PRAGMA integrity_check;").await, vec![vec!["'ok'".to_owned()]]);
    });
}

/// bd-w4pr1.13.11.4: an index built on several threads while a peer commits
/// rows holds every row the table holds. The threads read the schema
/// change's begin snapshot without recording their reads for conflict
/// detection. What keeps a peer's rows in the index is the commit check that
/// fails a schema change any peer committed after (the build then runs again
/// on a fresh snapshot) and fails a peer whose schema went stale. An index
/// built over a stale snapshot that committed anyway would miss the peer's
/// rows: integrity_check, fsqlite's after every build and stock's on the
/// final file, reports such a row missing from the index.
#[test]
fn parallel_index_builds_hold_every_row_a_concurrent_writer_commits() {
    const BASE: i64 = 40_000;
    const BATCH: i64 = 20;
    const BATCHES: i64 = 400;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("index_race.db").to_str().unwrap().to_owned();
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        async move {
            let f = Connection::open(&path).await.unwrap();
            f.execute("PRAGMA journal_mode = WAL;").await.unwrap();
            f.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);")
                .await
                .unwrap();
            f.execute(&fill("t", BASE)).await.unwrap();
            f.close().await.unwrap();
        }
    });
    let done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let writer_path = path.clone();
    let writer_done = std::sync::Arc::clone(&done);
    let writer = std::thread::spawn(move || {
        asupersync::test_utils::run_test(|| {
            let path = writer_path.clone();
            let done = std::sync::Arc::clone(&writer_done);
            async move {
                let w = Connection::open(&path).await.unwrap();
                for batch in 0..BATCHES {
                    let first = BASE + batch * BATCH + 1;
                    let last = first + BATCH - 1;
                    let insert = format!(
                        "WITH RECURSIVE c(x) AS (SELECT {first} UNION ALL SELECT x + 1 FROM c \
                         WHERE x < {last}) INSERT INTO t SELECT x, x % 1000, 'w' FROM c;"
                    );
                    // A batch whose schema went stale under it fails whole
                    // and runs again.
                    let mut attempts = 0;
                    while let Err(error) = w.execute(&insert).await {
                        attempts += 1;
                        assert!(attempts < 1000, "batch {batch}: {error}");
                    }
                    std::thread::sleep(std::time::Duration::from_millis(2));
                }
                w.close().await.unwrap();
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });
    });
    asupersync::test_utils::run_test(|| {
        let path = path.clone();
        let done = std::sync::Arc::clone(&done);
        async move {
            let f = Connection::open(&path).await.unwrap();
            set_workers(&f, 8).await;
            let mut rounds = 0_usize;
            let mut parallel_builds_during_writes = 0_usize;
            loop {
                let writing = !done.load(std::sync::atomic::Ordering::SeqCst);
                let mut attempts = 0;
                loop {
                    let _ = take_last_parallel_walk();
                    match f.execute("CREATE INDEX i ON t(a);").await {
                        Ok(_) => break,
                        Err(error) => {
                            attempts += 1;
                            assert!(attempts < 1000, "round {rounds}: {error}");
                        }
                    }
                }
                if writing && matches!(take_last_parallel_walk(), Some(WalkRecord::Ran { .. })) {
                    parallel_builds_during_writes += 1;
                }
                assert_eq!(
                    frank(&f, "PRAGMA integrity_check;").await,
                    vec![vec!["'ok'".to_owned()]],
                    "round {rounds}"
                );
                rounds += 1;
                if !writing {
                    break;
                }
                let mut attempts = 0;
                while let Err(error) = f.execute("DROP INDEX i;").await {
                    attempts += 1;
                    assert!(attempts < 1000, "round {rounds}: DROP INDEX: {error}");
                }
            }
            assert!(
                parallel_builds_during_writes > 0,
                "no parallel build committed while the writer ran ({rounds} rounds)"
            );
            let all = "SELECT count(*) FROM t;";
            assert_eq!(
                frank(&f, all).await,
                vec![vec![(BASE + BATCH * BATCHES).to_string()]]
            );
            f.close().await.unwrap();
        }
    });
    writer.join().expect("writer thread");
    let stock_reader = rusqlite::Connection::open(&path).unwrap();
    assert_eq!(
        stock(&stock_reader, "PRAGMA integrity_check;"),
        vec![vec!["'ok'".to_owned()]]
    );
}
