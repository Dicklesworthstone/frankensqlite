#![recursion_limit = "512"]

//! bd-ih8ak — a flusher's remembered size floor must not outlive a peer's
//! publication.
//!
//! Before appending, a flusher floors its base database size with the size the
//! latest durable commit certified (bd-vnxjd), so a writer whose view predates a
//! peer's growth does not certify a smaller database. Deriving that floor reads
//! the WAL and the certificate sidecar. A flusher now remembers the floor its
//! own last flush certified and reuses it while the WAL-index header that flush
//! published is still the published one.
//!
//! The case a remembered floor gets wrong if it is ever reused across a peer's
//! publication: writer A begins, a peer grows the file and commits, and A then
//! commits a write to a page that already existed. A's base size is the one from
//! its BEGIN and its remembered floor is older still; only the floor read from
//! the files covers the peer's growth. Reusing the remembered one would make A
//! certify the smaller size, which the append gate refuses (`BusySnapshot`), so
//! a commit that succeeds today would start failing.
//!
//! The same holds for the rest of the state a connection keeps between
//! transactions. The last tests here check which commits a BEGIN may follow
//! and which make it start over (bd-w4pr1.8).
//!
//! Every round checks the row count on both connections and `integrity_check`.
//! After both connections close, stock SQLite (rusqlite) reads the file:
//! `integrity_check`, the row count and both counters. Stock is not opened
//! while the connections are live: an in-process stock connection cannot see
//! their locks and would checkpoint the WAL away under them.

use std::process::Command;
use std::sync::{Mutex, MutexGuard, PoisonError};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::fallible_iterator::FallibleIterator as _;

/// `pre_gate_db_size_reads_total` counts for the whole process, so the tests
/// of this file that flush run one at a time.
fn one_test_at_a_time() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

const SEED_ROWS: i64 = 2_000;
const PEER_ROWS_PER_ROUND: i64 = 400;
const ROUNDS: i64 = 4;
const GROWER_DB_ENV: &str = "FSQLITE_BD_IH8AK_GROWER_DB";
const GROWER_FIRST_ID_ENV: &str = "FSQLITE_BD_IH8AK_GROWER_FIRST_ID";
const CROSS_PROCESS_TEST: &str = "process_floor_is_not_reused_after_another_process_grows_the_file";

async fn open(path: &str) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA busy_timeout=10000")
        .await
        .expect("busy_timeout");
    conn
}

async fn scalar(conn: &Connection, sql: &str) -> i64 {
    let rows = conn.query(sql).await.expect("query");
    match rows[0].values()[0] {
        SqliteValue::Integer(value) => value,
        ref other => panic!("expected an integer from {sql}, got {other:?}"),
    }
}

async fn text(conn: &Connection, sql: &str) -> String {
    let rows = conn.query(sql).await.expect("query");
    match rows[0].values()[0] {
        SqliteValue::Text(ref value) => value.to_string(),
        ref other => panic!("expected text from {sql}, got {other:?}"),
    }
}

/// What stock SQLite reads from the file: (`integrity_check`, row count, `v` of id 1, `v` of id 2).
fn stock_view(path: &str) -> (String, i64, i64, i64) {
    let stock = rusqlite::Connection::open(path).expect("stock open");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("stock integrity_check");
    let count: i64 = stock
        .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
        .expect("stock count");
    let first: i64 = stock
        .query_row("SELECT v FROM t WHERE id = 1", [], |row| row.get(0))
        .expect("stock id 1");
    let second: i64 = stock
        .query_row("SELECT v FROM t WHERE id = 2", [], |row| row.get(0))
        .expect("stock id 2");
    (integrity, count, first, second)
}

#[test]
fn stale_writer_with_a_remembered_floor_commits_after_peer_growth() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("floor.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)")
            .await
            .expect("ddl");
        // Enough rows that the leaf holding ids 1 and 2 is far from the right
        // edge, where the peer's inserts land.
        a.execute("BEGIN").await.expect("seed begin");
        for id in 1..=SEED_ROWS {
            a.execute(&format!(
                "INSERT INTO t(id, v, pad) VALUES ({id}, 0, '{}')",
                "x".repeat(200)
            ))
            .await
            .expect("seed row");
        }
        a.execute("COMMIT").await.expect("seed commit");

        // A's own back-to-back commits: from the second one on, A flushes with
        // the floor its previous flush remembered.
        for _ in 0..3 {
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("own autocommit update");
        }

        let b = open(&path).await;
        let mut next_peer_id = SEED_ROWS + 1;
        for round in 1..=ROUNDS {
            a.execute("BEGIN CONCURRENT").await.expect("a begin");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes an existing page");

            // The peer grows the file past A's snapshot and publishes.
            b.execute("BEGIN CONCURRENT").await.expect("b begin");
            for _ in 0..PEER_ROWS_PER_ROUND {
                b.execute(&format!(
                    "INSERT INTO t(id, v, pad) VALUES ({next_peer_id}, {round}, '{}')",
                    "y".repeat(200)
                ))
                .await
                .expect("peer row");
                next_peer_id += 1;
            }
            b.execute("COMMIT").await.expect("peer growth commit");

            a.execute("COMMIT")
                .await
                .expect("a disjoint existing-page writer must commit after peer growth");

            // A's follow-up commits run on a remembered floor again, and must
            // keep the peer's growth.
            for _ in 0..2 {
                a.execute("UPDATE t SET v = v + 1 WHERE id = 2")
                    .await
                    .expect("a follow-up autocommit update");
            }

            let expected_rows = SEED_ROWS + round * PEER_ROWS_PER_ROUND;
            assert_eq!(
                scalar(&a, "SELECT count(*) FROM t").await,
                expected_rows,
                "round {round}: A sees every peer row"
            );
            assert_eq!(
                scalar(&b, "SELECT count(*) FROM t").await,
                expected_rows,
                "round {round}: the peer still sees its own rows after A's commits"
            );
            assert_eq!(
                scalar(&a, "SELECT v FROM t WHERE id = 1").await,
                3 + round,
                "round {round}: A's write under the peer's growth landed once"
            );
            assert_eq!(
                scalar(&b, "SELECT v FROM t WHERE id = 2").await,
                2 * round,
                "round {round}: the peer reads A's follow-up commits"
            );
            assert_eq!(
                text(&a, "PRAGMA integrity_check").await,
                "ok",
                "round {round}: integrity_check"
            );
        }

        drop(b);
        drop(a);
        assert_eq!(
            stock_view(&path),
            (
                "ok".to_owned(),
                SEED_ROWS + ROUNDS * PEER_ROWS_PER_ROUND,
                3 + ROUNDS,
                2 * ROUNDS
            ),
            "after both connections close"
        );
    });
}

/// Database and SQL of the stock process below; unset in an ordinary test run.
const STOCK_DB_ENV: &str = "FSQLITE_BD_HF8R0_STOCK_DB";
const STOCK_SQL_ENV: &str = "FSQLITE_BD_HF8R0_STOCK_SQL";

/// Not a test of its own: the stock process of the tests below.
#[test]
fn stock_statements_child() {
    let Some(path) = std::env::var_os(STOCK_DB_ENV) else {
        return;
    };
    let sql = std::env::var(STOCK_SQL_ENV).expect("stock SQL");
    let stock = rusqlite::Connection::open(path).expect("stock opens the live database");
    stock
        .busy_timeout(std::time::Duration::from_secs(10))
        .expect("busy_timeout");
    let check = |when: &str| {
        let verdict: String = stock
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .expect("stock integrity_check");
        assert_eq!(verdict, "ok", "stock integrity_check {when} {sql}");
    };
    check("before");
    // `execute_batch` steps a statement once, and `incremental_vacuum` gives
    // back one page per step.
    let mut batch = rusqlite::Batch::new(&stock, &sql);
    while let Some(mut statement) = batch.next().expect("stock prepares a statement") {
        let mut rows = statement.query([]).expect("stock runs a statement");
        while rows.next().expect("stock finishes a statement").is_some() {}
    }
    check("after");
}

/// Run `sql` on a stock connection in another process, which finds the
/// database sound before and after it.
fn run_stock(path: &str, sql: &str) {
    let child = Command::new(std::env::current_exe().expect("current_exe"))
        .args(["stock_statements_child", "--exact", "--test-threads=1"])
        .env(STOCK_DB_ENV, path)
        .env(STOCK_SQL_ENV, sql)
        .output()
        .expect("run the stock process");
    assert!(
        child.status.success(),
        "stock process failed on {sql}: stdout={} stderr={}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
}

/// `t` with `SEED_ROWS` rows over many leaves, so that ids 1, 1000 and 2000
/// are on leaves of their own.
async fn seed_t(conn: &Connection) {
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)")
        .await
        .expect("ddl");
    conn.execute("BEGIN").await.expect("seed begin");
    for id in 1..=SEED_ROWS {
        conn.execute(&format!(
            "INSERT INTO t(id, v, pad) VALUES ({id}, 0, '{}')",
            "x".repeat(200)
        ))
        .await
        .expect("seed row");
    }
    conn.execute("COMMIT").await.expect("seed commit");
}

/// bd-hf8r0: a group flush that grows nothing and writes no page 1 reads no
/// size from the files before the append gate, although a sibling and another
/// process have both committed since its BEGIN. The foreign commit sends the
/// commit to the group path; the sibling's, the last of this process, leaves
/// a published floor that is not the one this connection's BEGIN saw, which
/// is what used to cost the read.
#[test]
fn a_flush_past_other_commits_leaves_the_size_to_the_append_gate() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("no_read.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        for round in 1..=ROUNDS {
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits before a begins");
            a.execute("BEGIN").await.expect("a begin");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes an existing page");
            run_stock(&path, "UPDATE t SET v = v + 1 WHERE id = 2000");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits past the foreign commit");

            let reads = fsqlite_pager::pre_gate_db_size_reads_total();
            a.execute("COMMIT").await.expect("a commit");
            assert_eq!(
                fsqlite_pager::pre_gate_db_size_reads_total() - reads,
                0,
                "round {round}: the commit read the size before the append gate"
            );
            for (name, conn) in [("A", &a), ("B", &b)] {
                assert_eq!(
                    scalar(conn, "SELECT sum(v) FROM t").await,
                    4 * round,
                    "round {round}: {name} reads all four commits of every round"
                );
            }
        }
        drop(b);
        drop(a);
        let (integrity, count, first, _) = stock_view(&path);
        assert_eq!(
            (integrity.as_str(), count, first),
            ("ok", SEED_ROWS, ROUNDS)
        );
    });
}

/// bd-hf8r0 negative case: the last size this process published is too large
/// once another process shrank the file. Here B publishes the large size, a
/// stock process vacuums the freed pages away, and A begins on the small file
/// and commits a write to an existing page through the group path. A floor
/// taken from this process without reading the files would make A certify the
/// large size again, and the append gate raises a size that is too small but
/// never lowers one that is too large: the next growth would start past it,
/// and the file would gain those pages in every round.
#[test]
fn a_flush_after_another_process_shrank_the_file_keeps_the_small_size() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("shrunk.db");
        let path = path.to_str().expect("utf-8 path").to_owned();
        run_stock(
            &path,
            "PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL;\
             CREATE TABLE junk(id INTEGER PRIMARY KEY, pad TEXT);",
        );

        let a = open(&path).await;
        seed_t(&a).await;
        let b = open(&path).await;
        let mut first_large = None;
        for round in 1..=ROUNDS {
            b.execute("BEGIN").await.expect("b begin");
            for id in 1..=PEER_ROWS_PER_ROUND {
                b.execute(&format!(
                    "INSERT INTO junk(id, pad) VALUES ({id}, '{}')",
                    "j".repeat(200)
                ))
                .await
                .expect("junk row");
            }
            b.execute("COMMIT").await.expect("junk commit");
            b.execute("DELETE FROM junk").await.expect("free the junk");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b publishes the large size");
            let large = scalar(&a, "PRAGMA page_count").await;
            // `page_count` answers from the page-1 header, which A's commit
            // does not write. A size too large in its commit marker shows
            // here, one round later: the growth starts past it.
            assert_eq!(
                large,
                *first_large.get_or_insert(large),
                "round {round}: the same rows grow the file to the same size"
            );

            run_stock(&path, "PRAGMA incremental_vacuum;");
            let small = scalar(&a, "PRAGMA page_count").await;
            assert!(
                small < large,
                "round {round}: the stock process shrank the file ({large} -> {small})"
            );

            a.execute("BEGIN").await.expect("a begin");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes an existing page");
            // Another process's commit past A's BEGIN: the group path.
            run_stock(&path, "UPDATE t SET v = v + 1 WHERE id = 2000");
            a.execute("COMMIT").await.expect("a commit");

            for (name, conn) in [("A", &a), ("B", &b)] {
                assert_eq!(
                    scalar(conn, "PRAGMA page_count").await,
                    small,
                    "round {round}: {name} sees the size the stock process left"
                );
                assert_eq!(
                    scalar(conn, "SELECT sum(v) FROM t").await,
                    3 * round,
                    "round {round}: {name} reads all three commits of every round"
                );
            }
            assert_eq!(
                text(&a, "PRAGMA integrity_check").await,
                "ok",
                "round {round}: integrity_check"
            );
            run_stock(
                &path,
                &format!(
                    "CREATE TEMP TABLE small(pages INTEGER CHECK (pages = {small}));\
                     INSERT INTO small SELECT page_count FROM pragma_page_count;\
                     CREATE TEMP TABLE sound(verdict TEXT CHECK (verdict = 'ok'));\
                     INSERT INTO sound SELECT integrity_check FROM pragma_integrity_check;"
                ),
            );
        }
        drop(b);
        drop(a);
        let (integrity, count, first, _) = stock_view(&path);
        assert_eq!(
            (integrity.as_str(), count, first),
            ("ok", SEED_ROWS, ROUNDS)
        );
    });
}

/// bd-867qy: once another process made the file smaller, the pages it cut off
/// still have frames in the WAL. Growing the file again must take exactly
/// those page numbers: passing over them leaves pages that no tree and no
/// freelist owns, and the file larger than before. The stock process checks
/// the file's integrity before and after each shrink.
#[test]
fn growth_after_another_process_shrank_the_file_takes_the_same_pages_again() {
    let _one = one_test_at_a_time();
    for (setup, shrink) in [
        ("PRAGMA journal_mode=WAL;", "VACUUM;"),
        (
            "PRAGMA auto_vacuum=INCREMENTAL; PRAGMA journal_mode=WAL;",
            "PRAGMA incremental_vacuum;",
        ),
    ] {
        asupersync::test_utils::run_test(|| async {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("regrown.db");
            let path = path.to_str().expect("utf-8 path").to_owned();
            run_stock(
                &path,
                &format!("{setup} CREATE TABLE junk(id INTEGER PRIMARY KEY, pad TEXT);"),
            );
            let conn = open(&path).await;
            let small = scalar(&conn, "PRAGMA page_count").await;
            let mut first_growth = None;
            for round in 1..=ROUNDS {
                conn.execute("BEGIN").await.expect("begin");
                for id in 1..=PEER_ROWS_PER_ROUND {
                    conn.execute(&format!(
                        "INSERT INTO junk(id, pad) VALUES ({id}, '{}')",
                        "j".repeat(200)
                    ))
                    .await
                    .expect("row");
                }
                conn.execute("COMMIT").await.expect("commit");
                let grown = scalar(&conn, "PRAGMA page_count").await;
                assert!(
                    grown > small,
                    "{shrink} round {round}: the rows grow the file"
                );
                assert_eq!(
                    grown,
                    *first_growth.get_or_insert(grown),
                    "{shrink} round {round}: the same rows take the same number of pages"
                );
                conn.execute("DELETE FROM junk")
                    .await
                    .expect("free the rows");
                run_stock(&path, shrink);
                assert_eq!(
                    scalar(&conn, "PRAGMA page_count").await,
                    small,
                    "{shrink} round {round}: the stock process gave every page back"
                );
            }
        });
    }
}

/// bd-hf8r0: the size read before the append gate also moved the flusher's
/// WAL handle on to a newer WAL generation. Without it the append gate binds
/// the handle first. A begins on a fully checkpointed WAL, which its claim
/// does not keep from being restarted; a stock process restarts it and a
/// sibling commits on the new generation before A commits.
#[test]
fn a_flush_after_the_wal_restarted_since_its_begin_commits() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("restarted.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        for round in 1..=ROUNDS {
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits on the old generation");
            b.query("PRAGMA wal_checkpoint(RESTART)")
                .await
                .expect("checkpoint every frame");
            let salts = wal_salts(&path);

            a.execute("BEGIN").await.expect("a begin");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes an existing page");
            run_stock(&path, "UPDATE t SET v = v + 1 WHERE id = 2000");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits on the new generation");
            assert_ne!(
                wal_salts(&path),
                salts,
                "round {round}: the WAL was restarted between A's BEGIN and its COMMIT"
            );
            a.execute("COMMIT").await.expect("a commit");

            for (name, conn) in [("A", &a), ("B", &b)] {
                assert_eq!(
                    scalar(conn, "SELECT sum(v) FROM t").await,
                    4 * round,
                    "round {round}: {name} reads all four commits of every round"
                );
            }
            assert_eq!(
                text(&a, "PRAGMA integrity_check").await,
                "ok",
                "round {round}: integrity_check"
            );
        }
        drop(b);
        drop(a);
        let (integrity, count, first, _) = stock_view(&path);
        assert_eq!(
            (integrity.as_str(), count, first),
            ("ok", SEED_ROWS, ROUNDS)
        );
    });
}

/// `BEGIN` on `conn`, and how many full refreshes of the committed state it
/// cost (bd-w4pr1.8).
async fn begin_refreshes(conn: &Connection, begin: &str) -> u64 {
    let before = fsqlite_pager::full_begin_refreshes_total();
    conn.execute(begin).await.expect("begin");
    fsqlite_pager::full_begin_refreshes_total() - before
}

/// Rows `first..first + rows` of `junk`, in one transaction.
async fn insert_junk(conn: &Connection, first: i64, rows: i64) {
    for id in first..first + rows {
        conn.execute(&format!(
            "INSERT INTO junk(id, pad) VALUES ({id}, '{}')",
            "j".repeat(200)
        ))
        .await
        .expect("junk row");
    }
}

/// bd-w4pr1.8: a BEGIN after a sibling's commit to existing pages follows that
/// commit instead of re-deriving the committed state, and reads it. So does a
/// BEGIN after an own commit that jumped over a sibling's.
#[test]
fn a_begin_follows_sibling_commits_to_existing_pages() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("followed.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        for conn in [&a, &b] {
            assert_eq!(scalar(conn, "SELECT sum(v) FROM t").await, 0);
        }
        for round in 0..ROUNDS {
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits before a begins");
            assert_eq!(
                begin_refreshes(&a, "BEGIN").await,
                0,
                "round {round}: the BEGIN after a sibling's commit started over"
            );
            assert_eq!(
                scalar(&a, "SELECT sum(v) FROM t").await,
                4 * round + 1,
                "round {round}: A reads the commit it followed"
            );
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes another page");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 2000")
                .await
                .expect("b commits during a's transaction");
            assert_eq!(
                scalar(&a, "SELECT sum(v) FROM t").await,
                4 * round + 2,
                "round {round}: A keeps its snapshot"
            );
            a.execute("COMMIT").await.expect("a commits past b");

            assert_eq!(
                begin_refreshes(&a, "BEGIN").await,
                0,
                "round {round}: the BEGIN after an own commit past a sibling's started over"
            );
            assert_eq!(
                scalar(&a, "SELECT sum(v) FROM t").await,
                4 * round + 3,
                "round {round}: A reads the commit its own jumped over"
            );
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes again");
            a.execute("COMMIT").await.expect("a commits again");
            assert_eq!(
                scalar(&b, "SELECT sum(v) FROM t").await,
                4 * round + 4,
                "round {round}: B reads all four commits"
            );
        }
        drop(b);
        drop(a);
        let (integrity, count, first, _) = stock_view(&path);
        assert_eq!(
            (integrity.as_str(), count, first),
            ("ok", SEED_ROWS, 2 * ROUNDS)
        );
    });
}

/// Bytes the read syscalls of this process have returned.
#[cfg(target_os = "linux")]
fn bytes_read() -> u64 {
    std::fs::read_to_string("/proc/self/io")
        .expect("/proc/self/io")
        .lines()
        .find_map(|line| line.strip_prefix("rchar: "))
        .and_then(|count| count.trim().parse().ok())
        .expect("rchar")
}

/// bd-jf6xg: a BEGIN that follows a sibling's commit keeps the page images
/// that commit did not write. The leaf this connection wrote itself one
/// transaction earlier is one of them; it used to be read back from the WAL.
#[cfg(target_os = "linux")]
#[test]
fn a_begin_keeps_the_page_images_a_followed_commit_did_not_write() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("kept.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        let mut read = Vec::new();
        for _ in 0..=ROUNDS {
            b.execute("UPDATE t SET v = v + 1 WHERE id = 2000")
                .await
                .expect("b writes its page");
            let before = bytes_read();
            a.execute("BEGIN").await.expect("a follows b's commit");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes its page");
            a.execute("COMMIT").await.expect("a commits");
            read.push(bytes_read() - before);
        }
        // The first round is A's first after B opened the file.
        assert!(
            read[1..].iter().all(|&bytes| bytes < 4096),
            "A read a whole page again after B's commit to another one: {read:?}"
        );
        assert_eq!(
            scalar(&a, "SELECT sum(v) FROM t").await,
            2 * (ROUNDS + 1),
            "A reads every commit"
        );
    });
}

/// bd-jf6xg negative case: the image of a page a followed commit wrote goes,
/// although this connection wrote the page itself just before. A writer that
/// kept it would lose the sibling's update. The same holds when the sibling
/// has committed so often since that nothing records any more at which frame
/// this connection's images were complete, and past an own commit that jumped
/// over a sibling's.
#[test]
fn a_begin_drops_the_page_images_a_followed_commit_wrote() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("dropped.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        let bump = "UPDATE t SET v = v + 1 WHERE id = 1";
        let mut v = 0;
        for sibling_commits in [1, 1, 2, 20, 1] {
            a.execute(bump).await.expect("a writes the page");
            for _ in 0..sibling_commits {
                b.execute(bump).await.expect("b writes the page after a");
            }
            b.execute("UPDATE t SET v = v + 1 WHERE id = 2000")
                .await
                .expect("b writes another page last");
            assert_eq!(
                begin_refreshes(&a, "BEGIN").await,
                0,
                "{sibling_commits} sibling commits: the BEGIN started over"
            );
            a.execute(bump).await.expect("a writes the page again");
            a.execute("COMMIT").await.expect("a commits");
            v += sibling_commits + 2;
            assert_eq!(
                scalar(&a, "SELECT v FROM t WHERE id = 1").await,
                v,
                "{sibling_commits} sibling commits: A wrote over an update it had not read"
            );

            a.execute("BEGIN").await.expect("a begins");
            a.execute(bump).await.expect("a writes the page");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits during a's transaction");
            a.execute("COMMIT").await.expect("a commits past b");
            b.execute(bump).await.expect("b writes the page after a");
            assert_eq!(
                begin_refreshes(&a, "BEGIN").await,
                0,
                "{sibling_commits} sibling commits: the BEGIN past a jump started over"
            );
            a.execute(bump).await.expect("a writes the page again");
            a.execute("COMMIT").await.expect("a commits");
            v += 3;
            assert_eq!(
                scalar(&a, "SELECT v FROM t WHERE id = 1").await,
                v,
                "{sibling_commits} sibling commits: A lost an update behind its jump"
            );
        }
        drop(b);
        drop(a);
        let (integrity, count, first, _) = stock_view(&path);
        assert_eq!((integrity.as_str(), count, first), ("ok", SEED_ROWS, v));
    });
}

/// bd-w4pr1.8 negative cases: what a BEGIN may not follow page by page. A
/// freelist kept across a sibling's commit that took pages from it would hand
/// out the same pages twice, although the size did not change; a size, another
/// process's commit and a restarted WAL are as much outside what A holds.
#[test]
fn a_begin_starts_over_when_more_than_existing_pages_changed() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("not_followed.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        a.execute("CREATE TABLE junk(id INTEGER PRIMARY KEY, pad TEXT)")
            .await
            .expect("junk table");
        a.execute("BEGIN").await.expect("begin");
        insert_junk(&a, 1, PEER_ROWS_PER_ROUND).await;
        a.execute("COMMIT").await.expect("commit");
        a.execute("DELETE FROM junk").await.expect("free pages");
        let b = open(&path).await;
        for round in 1..=ROUNDS {
            // B takes pages from the freelist; the size stays.
            let pages = scalar(&b, "PRAGMA page_count").await;
            let free = scalar(&a, "PRAGMA freelist_count").await;
            b.execute("BEGIN").await.expect("b begin");
            insert_junk(&b, 1, PEER_ROWS_PER_ROUND / 4).await;
            b.execute("COMMIT").await.expect("b takes free pages");
            assert_eq!(
                (
                    scalar(&b, "PRAGMA page_count").await,
                    scalar(&b, "PRAGMA freelist_count").await < free
                ),
                (pages, true),
                "round {round}: B's rows went into free pages"
            );
            assert!(
                begin_refreshes(&a, "BEGIN").await > 0,
                "round {round}: A kept a freelist B took pages from"
            );
            insert_junk(&a, 10_000, PEER_ROWS_PER_ROUND / 4).await;
            a.execute("COMMIT").await.expect("a takes other free pages");
            for conn in [&a, &b] {
                assert_eq!(
                    (
                        scalar(conn, "SELECT count(*) FROM junk").await,
                        text(conn, "PRAGMA integrity_check").await
                    ),
                    (PEER_ROWS_PER_ROUND / 2, "ok".to_owned()),
                    "round {round}: both connections' rows are on pages of their own"
                );
            }
            a.execute("DELETE FROM junk").await.expect("free pages");

            // B grows the file.
            let pages = scalar(&a, "PRAGMA page_count").await;
            let rows = PEER_ROWS_PER_ROUND * (round + 1);
            b.execute("BEGIN").await.expect("b begin");
            insert_junk(&b, 1, rows).await;
            b.execute("COMMIT").await.expect("b grows the file");
            assert!(
                scalar(&b, "PRAGMA page_count").await > pages,
                "round {round}: B's rows grew the file"
            );
            assert!(
                begin_refreshes(&a, "BEGIN").await > 0,
                "round {round}: A kept the size from before B's growth"
            );
            assert_eq!(scalar(&a, "SELECT count(*) FROM junk").await, rows);
            a.execute("COMMIT").await.expect("a commit");
            b.execute("DELETE FROM junk").await.expect("free pages");

            // Another process commits to an existing page.
            assert_eq!(scalar(&a, "SELECT sum(v) FROM t").await, 2 * round - 2);
            run_stock(&path, "UPDATE t SET v = v + 1 WHERE id = 2000");
            assert!(
                begin_refreshes(&a, "BEGIN").await > 0,
                "round {round}: A followed a commit this process did not check"
            );
            assert_eq!(scalar(&a, "SELECT sum(v) FROM t").await, 2 * round - 1);
            a.execute("COMMIT").await.expect("a commit");

            // B's commit is the first of a new WAL generation.
            let salts = wal_salts(&path);
            b.query("PRAGMA wal_checkpoint(RESTART)")
                .await
                .expect("checkpoint every frame");
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits on the new generation");
            assert_ne!(wal_salts(&path), salts, "round {round}: the WAL restarted");
            assert!(
                begin_refreshes(&a, "BEGIN").await > 0,
                "round {round}: A followed a commit into another WAL generation"
            );
            assert_eq!(scalar(&a, "SELECT sum(v) FROM t").await, 2 * round);
            a.execute("COMMIT").await.expect("a commit");
        }
        drop(b);
        drop(a);
        let (integrity, count, _, _) = stock_view(&path);
        assert_eq!((integrity.as_str(), count), ("ok", SEED_ROWS));
    });
}

/// bd-w4pr1.8 negative case: a transaction that followed a sibling's commit
/// is bound there and no later. The sibling's next commit to the page it then
/// writes must refuse it, or an update is lost.
#[test]
fn a_transaction_that_followed_a_commit_conflicts_with_the_next_one() {
    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("lost_update.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        seed_t(&a).await;
        let b = open(&path).await;
        for round in 0..ROUNDS {
            assert_eq!(scalar(&a, "SELECT sum(v) FROM t").await, 2 * round);
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits before a begins");
            assert_eq!(
                begin_refreshes(&a, "BEGIN CONCURRENT").await,
                0,
                "round {round}: A follows B's commit"
            );
            assert_eq!(
                scalar(&a, "SELECT v FROM t WHERE id = 1000").await,
                2 * round + 1
            );
            b.execute("UPDATE t SET v = v + 1 WHERE id = 1000")
                .await
                .expect("b commits after a began");
            let refused = match a.execute("UPDATE t SET v = v + 1 WHERE id = 1000").await {
                Ok(_) => a.execute("COMMIT").await.err(),
                Err(error) => Some(error),
            };
            assert!(
                matches!(
                    refused,
                    Some(fsqlite_error::FrankenError::BusySnapshot { .. })
                ),
                "round {round}: A overwrote a commit it had not read: {refused:?}"
            );
            // The refused COMMIT may already have ended the transaction.
            let _ = a.execute("ROLLBACK").await;
            for conn in [&a, &b] {
                assert_eq!(
                    scalar(conn, "SELECT v FROM t WHERE id = 1000").await,
                    2 * round + 2,
                    "round {round}: both of B's updates are there"
                );
            }
        }
    });
}

/// The salts in the WAL file's header, which every restart changes.
fn wal_salts(path: &str) -> [u8; 8] {
    let wal = std::fs::read(format!("{path}-wal")).expect("read the WAL");
    wal[16..24].try_into().expect("WAL header salts")
}

/// bd-w4pr1.7: a flusher takes the floor of the last flush any connection of
/// its process published, not only its own, while that flush's WAL-index
/// header is still the published one. Another process's commit is the
/// publication that floor knows nothing about. Here B's flush is the last one
/// in this process, A begins, and a separate process grows the file and
/// commits; A then commits a write to an existing page. Only the header check
/// sends A back to the files for the other process's size: a process floor
/// taken without it would certify B's smaller size, which the append gate
/// refuses (or, past it, would cut the other process's rows off).
#[test]
fn process_floor_is_not_reused_after_another_process_grows_the_file() {
    if let Some(path) = std::env::var_os(GROWER_DB_ENV) {
        let path = path.to_str().expect("utf-8 path").to_owned();
        let first_id: i64 = std::env::var(GROWER_FIRST_ID_ENV)
            .expect("grower first id")
            .parse()
            .expect("numeric first id");
        asupersync::test_utils::run_test(|| async {
            let grower = open(&path).await;
            grower.execute("BEGIN").await.expect("grower begin");
            for id in first_id..first_id + PEER_ROWS_PER_ROUND {
                grower
                    .execute(&format!(
                        "INSERT INTO t(id, v, pad) VALUES ({id}, -1, '{}')",
                        "z".repeat(200)
                    ))
                    .await
                    .expect("grower row");
            }
            grower.execute("COMMIT").await.expect("grower commit");
            drop(grower);
        });
        return;
    }

    let _one = one_test_at_a_time();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("process_floor.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)")
            .await
            .expect("ddl");
        a.execute("BEGIN").await.expect("seed begin");
        for id in 1..=SEED_ROWS {
            a.execute(&format!(
                "INSERT INTO t(id, v, pad) VALUES ({id}, 0, '{}')",
                "x".repeat(200)
            ))
            .await
            .expect("seed row");
        }
        a.execute("COMMIT").await.expect("seed commit");

        let b = open(&path).await;
        let mut next_id = SEED_ROWS + 1;
        for round in 1..=ROUNDS {
            // B's flush is the last one this process publishes before A's.
            b.execute("UPDATE t SET v = v + 1 WHERE id = 2")
                .await
                .expect("b autocommit update");

            a.execute("BEGIN CONCURRENT").await.expect("a begin");
            a.execute("UPDATE t SET v = v + 1 WHERE id = 1")
                .await
                .expect("a writes an existing page");

            let grower = Command::new(std::env::current_exe().expect("current_exe"))
                .args([CROSS_PROCESS_TEST, "--exact", "--nocapture", "--test-threads=1"])
                .env(GROWER_DB_ENV, &path)
                .env(GROWER_FIRST_ID_ENV, next_id.to_string())
                .output()
                .expect("run the growing process");
            assert!(
                grower.status.success(),
                "round {round}: growing process failed: stdout={} stderr={}",
                String::from_utf8_lossy(&grower.stdout),
                String::from_utf8_lossy(&grower.stderr)
            );
            next_id += PEER_ROWS_PER_ROUND;

            a.execute("COMMIT").await.expect(
                "a disjoint existing-page writer must commit after another process's growth",
            );

            let expected_rows = SEED_ROWS + round * PEER_ROWS_PER_ROUND;
            for (name, conn) in [("A", &a), ("B", &b)] {
                assert_eq!(
                    scalar(conn, "SELECT count(*) FROM t").await,
                    expected_rows,
                    "round {round}: {name} sees every row of the other process"
                );
                assert_eq!(
                    scalar(conn, "SELECT v FROM t WHERE id = 1").await,
                    round,
                    "round {round}: {name} reads A's commit once"
                );
                assert_eq!(
                    scalar(conn, "SELECT v FROM t WHERE id = 2").await,
                    round,
                    "round {round}: {name} reads B's commit once"
                );
            }
            assert_eq!(
                text(&a, "PRAGMA integrity_check").await,
                "ok",
                "round {round}: integrity_check"
            );
        }

        drop(b);
        drop(a);
        assert_eq!(
            stock_view(&path),
            (
                "ok".to_owned(),
                SEED_ROWS + ROUNDS * PEER_ROWS_PER_ROUND,
                ROUNDS,
                ROUNDS
            ),
            "after both connections close"
        );
    });
}
