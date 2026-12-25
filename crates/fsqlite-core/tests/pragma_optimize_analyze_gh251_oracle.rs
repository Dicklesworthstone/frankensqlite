#![recursion_limit = "512"]

//! GH #251 (bd-gh-pragma-optimize-analyze): `PRAGMA optimize` was unimplemented
//! — it fell through to the unknown-pragma no-op, so it never ran ANALYZE and
//! `sqlite_stat1` was never created, making a follow-up `SELECT * FROM
//! sqlite_stat1` fail with "no such table". The statistics machinery itself
//! (plain `ANALYZE`) was already complete and byte-identical to stock.
//!
//! The fix routes `PRAGMA optimize(MASK)` through the existing `execute_analyze`
//! machinery for the tables that would benefit (those holding at least one
//! row), honoring the SQLite >= 3.46 mask bits: 0x0001 = debug (list the
//! ANALYZE statements that would run without executing them), 0x0002 = run
//! ANALYZE, default (no argument) = 0xfffe.
//!
//! Oracle: bundled rusqlite (the parity target named in the issue, SQLite
//! 3.5x), NOT the system sqlite3 CLI. Rows are populated with a recursive CTE
//! rather than `generate_series` because bundled rusqlite lacks that TVF.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

const POPULATE: &str = "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);\
                        CREATE INDEX idx_b ON t(b);\
                        INSERT INTO t(b) WITH RECURSIVE c(x) AS (\
                            SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100\
                        ) SELECT 'row' || x FROM c;";

fn cell_text(v: &SqliteValue) -> Option<String> {
    match v {
        SqliteValue::Text(s) => Some(s.as_ref().to_owned()),
        SqliteValue::Null => None,
        SqliteValue::Integer(n) => Some(n.to_string()),
        other => panic!("unexpected cell {other:?}"),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Row> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank error on `{sql}`: {e:?}"))
}

/// Sorted `(tbl, idx, stat)` tuples of frank's `sqlite_stat1`.
async fn frank_stat1(conn: &Connection) -> Vec<(String, Option<String>, String)> {
    let mut out: Vec<(String, Option<String>, String)> =
        frank_rows(conn, "SELECT tbl, idx, stat FROM sqlite_stat1")
            .await
            .iter()
            .map(|row| {
                let v = row.values();
                (
                    cell_text(&v[0]).expect("tbl is text"),
                    cell_text(&v[1]),
                    cell_text(&v[2]).expect("stat is text"),
                )
            })
            .collect();
    out.sort();
    out
}

async fn frank_stat1_exists(conn: &Connection) -> bool {
    let rows = frank_rows(
        conn,
        "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'",
    )
    .await;
    matches!(rows[0].values()[0], SqliteValue::Integer(n) if n > 0)
}

fn rusqlite_stat1(conn: &rusqlite::Connection) -> Vec<(String, Option<String>, String)> {
    let mut stmt = conn
        .prepare("SELECT tbl, idx, stat FROM sqlite_stat1")
        .unwrap();
    let mut out: Vec<(String, Option<String>, String)> = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    out.sort();
    out
}

fn rusqlite_stat1_exists(conn: &rusqlite::Connection) -> bool {
    conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'",
        [],
        |row| row.get::<_, i64>(0),
    )
    .unwrap()
        > 0
}

/// The headline fix: `PRAGMA optimize(0x10002)` on a populated database
/// materializes `sqlite_stat1` exactly as stock SQLite does.
#[test]
fn optimize_mask_materializes_stat1_matching_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(POPULATE).await.unwrap();
        // Before: sqlite_stat1 does not exist.
        assert!(!frank_stat1_exists(&conn).await);
        frank_rows(&conn, "PRAGMA optimize(0x10002)").await;
        assert!(
            frank_stat1_exists(&conn).await,
            "optimize(0x10002) must create sqlite_stat1"
        );
        let frank = frank_stat1(&conn).await;

        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(POPULATE).unwrap();
        r.execute_batch("PRAGMA optimize(0x10002)").unwrap();
        let sqlite = rusqlite_stat1(&r);

        assert_eq!(
            frank, sqlite,
            "sqlite_stat1 must match stock after optimize"
        );
        assert!(!frank.is_empty(), "sqlite_stat1 must be non-empty");
    });
}

/// The no-argument default mask (0xfffe) also analyzes and matches stock, and
/// the result is identical to what plain `ANALYZE` produces (frank-internal).
#[test]
fn optimize_default_mask_matches_analyze_and_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(POPULATE).await.unwrap();
        frank_rows(&conn, "PRAGMA optimize").await;
        let via_optimize = frank_stat1(&conn).await;

        // Plain ANALYZE on a fresh identical DB yields the same stat1 content.
        let conn2 = Connection::open(":memory:").await.unwrap();
        conn2.execute(POPULATE).await.unwrap();
        conn2.execute("ANALYZE").await.unwrap();
        let via_analyze = frank_stat1(&conn2).await;
        assert_eq!(
            via_optimize, via_analyze,
            "optimize must match plain ANALYZE"
        );

        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(POPULATE).unwrap();
        r.execute_batch("PRAGMA optimize").unwrap();
        assert_eq!(
            via_optimize,
            rusqlite_stat1(&r),
            "default optimize vs stock"
        );
    });
}

/// `PRAGMA optimize(0)` (analyze bit clear) analyzes nothing and must NOT create
/// `sqlite_stat1`, matching stock.
#[test]
fn optimize_zero_mask_does_not_create_stat1() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(POPULATE).await.unwrap();
        frank_rows(&conn, "PRAGMA optimize(0)").await;
        assert!(
            !frank_stat1_exists(&conn).await,
            "optimize(0) must not create sqlite_stat1"
        );

        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(POPULATE).unwrap();
        r.execute_batch("PRAGMA optimize(0)").unwrap();
        assert!(
            !rusqlite_stat1_exists(&r),
            "stock optimize(0) creates nothing"
        );
    });
}

/// On an all-empty database `PRAGMA optimize` analyzes nothing worth analyzing,
/// so `sqlite_stat1` is never created — matching stock (and frank's prior
/// silent no-op did NOT regress on this edge).
#[test]
fn optimize_on_empty_db_creates_no_stat1() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT); CREATE INDEX idx_b ON t(b);")
            .await
            .unwrap();
        frank_rows(&conn, "PRAGMA optimize").await;
        assert!(
            !frank_stat1_exists(&conn).await,
            "optimize on empty DB must not create sqlite_stat1"
        );

        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT); CREATE INDEX idx_b ON t(b);",
        )
        .unwrap();
        r.execute_batch("PRAGMA optimize").unwrap();
        assert!(
            !rusqlite_stat1_exists(&r),
            "stock optimize on empty DB creates nothing"
        );
    });
}

/// Debug mode (`mask & 0x0001`) lists the ANALYZE statements that WOULD run,
/// one per beneficial table, WITHOUT modifying the database. `PRAGMA
/// optimize(-1)` sets every bit including debug and analyze.
#[test]
fn optimize_debug_mode_lists_without_executing() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(POPULATE).await.unwrap();
        conn.execute(
            "CREATE TABLE t2(a INTEGER PRIMARY KEY, b TEXT); INSERT INTO t2(b) VALUES('x');",
        )
        .await
        .unwrap();

        let mut frank: Vec<String> = frank_rows(&conn, "PRAGMA optimize(-1)")
            .await
            .iter()
            .map(|row| cell_text(&row.values()[0]).expect("debug row is text"))
            .collect();
        frank.sort();
        // Debug mode must NOT have created sqlite_stat1.
        assert!(
            !frank_stat1_exists(&conn).await,
            "debug optimize must not modify the database"
        );

        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(POPULATE).unwrap();
        r.execute_batch(
            "CREATE TABLE t2(a INTEGER PRIMARY KEY, b TEXT); INSERT INTO t2(b) VALUES('x');",
        )
        .unwrap();
        let mut sqlite: Vec<String> = {
            let mut stmt = r.prepare("PRAGMA optimize(-1)").unwrap();
            let v = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            v
        };
        sqlite.sort();

        assert_eq!(frank, sqlite, "debug-mode ANALYZE listing must match stock");
        assert_eq!(
            frank,
            vec![
                "ANALYZE \"main\".\"t\"".to_owned(),
                "ANALYZE \"main\".\"t2\"".to_owned(),
            ],
            "both non-empty tables must be listed"
        );
        assert!(
            !rusqlite_stat1_exists(&r),
            "stock debug optimize creates nothing"
        );
    });
}

/// Control: `PRAGMA optimize(1)` is debug-only (analyze bit clear) — it lists
/// nothing and creates nothing, and plain `ANALYZE` still works unchanged.
#[test]
fn optimize_debug_only_bit_and_plain_analyze_control() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute(POPULATE).await.unwrap();

        let debug_only = frank_rows(&conn, "PRAGMA optimize(1)").await;
        assert!(
            debug_only.is_empty(),
            "optimize(1) lists nothing (analyze bit clear)"
        );
        assert!(
            !frank_stat1_exists(&conn).await,
            "optimize(1) must not create sqlite_stat1"
        );

        // Plain ANALYZE still creates sqlite_stat1 (unchanged machinery).
        conn.execute("ANALYZE").await.unwrap();
        assert!(frank_stat1_exists(&conn).await, "plain ANALYZE still works");
    });
}

async fn frank_debug_optimize(conn: &Connection, sql: &str) -> Vec<String> {
    let mut rows: Vec<String> = frank_rows(conn, sql)
        .await
        .iter()
        .map(|row| cell_text(&row.values()[0]).expect("debug row is text"))
        .collect();
    rows.sort();
    rows
}

fn rusqlite_debug_optimize(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).unwrap();
    let mut rows: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    rows.sort();
    rows
}

async fn open_pair(file_backed: bool) -> (Option<tempfile::TempDir>, Connection, rusqlite::Connection) {
    if file_backed {
        let dir = tempfile::tempdir().expect("temp dir");
        let f_path = dir.path().join("frank.db").to_string_lossy().into_owned();
        let r_path = dir.path().join("stock.db");
        let f = Connection::open(&f_path).await.unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        (Some(dir), f, r)
    } else {
        (
            None,
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    }
}

async fn exec_both(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    f.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("frank error on `{sql}`: {e:?}"));
    r.execute_batch(sql)
        .unwrap_or_else(|e| panic!("stock error on `{sql}`: {e:?}"));
}

/// bd-yqkh0: `PRAGMA optimize` under the default mask (`0xfffe`) and debug mask
/// `0x0003` skips index-less tables, `INTEGER PRIMARY KEY`-only tables, empty
/// indexed tables, and TEMP tables, while selecting indexed, UNIQUE-autoindex,
/// `WITHOUT ROWID`, and partial-index tables; `0x10000` widens selection to
/// index-less tables, and execution updates ONLY the selected tables in
/// `sqlite_stat1`. Verified live against bundled rusqlite in both `:memory:`
/// and file-backed modes.
#[test]
fn bd_yqkh0_optimize_skips_indexless_under_default_and_matches_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let mode = if file_backed { "file" } else { "memory" };
            let (_dir, f, r) = open_pair(file_backed).await;
            let setup = "\
                CREATE TABLE noidx(a INT); INSERT INTO noidx VALUES (1),(2),(3);\
                CREATE TABLE ipk(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO ipk VALUES (1,'a'),(2,'b'),(3,'c');\
                CREATE TABLE emptynoidx(a INT);\
                CREATE TABLE withidx(a INT); CREATE INDEX withidx_a ON withidx(a); INSERT INTO withidx VALUES (1),(2),(3);\
                CREATE TABLE emptyidx(a INT); CREATE INDEX emptyidx_a ON emptyidx(a);\
                CREATE TABLE uniq(a INT UNIQUE, b INT); INSERT INTO uniq VALUES (1,10),(2,20),(3,30);\
                CREATE TABLE wr(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID; INSERT INTO wr VALUES ('a',1),('b',2),('c',3);\
                CREATE TABLE wr_empty(k TEXT PRIMARY KEY) WITHOUT ROWID;\
                CREATE TABLE ptab(a INT, b INT); CREATE INDEX ptab_a ON ptab(a) WHERE b > 0; INSERT INTO ptab VALUES (1,1),(2,1),(3,0),(4,0);\
                CREATE TEMP TABLE tmptab(a INT); INSERT INTO tmptab VALUES (1),(2),(3);";
            exec_both(&f, &r, setup).await;

            // Default-style debug mask (0x0003): NO 0x10000 bit.
            let f_0003 = frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await;
            let r_0003 = rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)");
            assert_eq!(f_0003, r_0003, "{mode}: optimize(0x0003) mismatch");
            assert!(
                !f_0003.iter().any(|s| s.contains("\"noidx\"")),
                "{mode}: index-less table must NOT be listed under 0x0003: {f_0003:?}"
            );
            assert!(
                !f_0003.iter().any(|s| s.contains("\"ipk\"")),
                "{mode}: IPK-only table must NOT be listed under 0x0003: {f_0003:?}"
            );
            assert!(
                !f_0003.iter().any(|s| s.contains("\"emptyidx\"")),
                "{mode}: empty indexed table must NOT be listed under 0x0003: {f_0003:?}"
            );
            assert!(
                !f_0003.iter().any(|s| s.contains("\"tmptab\"")),
                "{mode}: TEMP table must NOT be listed under 0x0003: {f_0003:?}"
            );
            assert!(
                f_0003.iter().any(|s| s.contains("\"withidx\"")),
                "{mode}: non-empty indexed table must be listed under 0x0003"
            );
            assert!(
                f_0003.iter().any(|s| s.contains("\"wr\"")),
                "{mode}: non-empty WITHOUT ROWID table must be listed under 0x0003"
            );

            // Widened debug mask (0x10003): includes index-less tables, still skips empty indexed & TEMP.
            let f_10003 = frank_debug_optimize(&f, "PRAGMA optimize(0x10003)").await;
            let r_10003 = rusqlite_debug_optimize(&r, "PRAGMA optimize(0x10003)");
            assert_eq!(f_10003, r_10003, "{mode}: optimize(0x10003) mismatch");
            assert!(
                f_10003.iter().any(|s| s.contains("\"noidx\"")),
                "{mode}: index-less table must be listed under 0x10003"
            );
            assert!(
                !f_10003.iter().any(|s| s.contains("\"emptyidx\"")),
                "{mode}: empty indexed table must NOT be listed under 0x10003"
            );

            // PRAGMA temp.optimize(0x10003) is always empty in stock.
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA temp.optimize(0x10003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA temp.optimize(0x10003)"),
                "{mode}: temp.optimize(0x10003)"
            );

            // Default `PRAGMA optimize` analyzes ONLY the selected tables (no `noidx` or `ipk`).
            frank_rows(&f, "PRAGMA optimize").await;
            r.execute_batch("PRAGMA optimize").unwrap();
            let f_stat1 = frank_stat1(&f).await;
            let r_stat1 = rusqlite_stat1(&r);
            assert_eq!(
                f_stat1, r_stat1,
                "{mode}: sqlite_stat1 after default PRAGMA optimize"
            );
            assert!(
                !f_stat1.iter().any(|(tbl, _, _)| tbl == "noidx" || tbl == "ipk"),
                "{mode}: default PRAGMA optimize must not write index-less tables to sqlite_stat1: {f_stat1:?}"
            );

            // Immediately after default optimize: 0x0003 is empty; 0x10003 lists only unanalyzed index-less tables.
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: 0x0003 after default optimize"
            );
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x10003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x10003)"),
                "{mode}: 0x10003 after default optimize"
            );

            // `PRAGMA optimize(0x10002)` now analyzes the index-less tables too.
            frank_rows(&f, "PRAGMA optimize(0x10002)").await;
            r.execute_batch("PRAGMA optimize(0x10002)").unwrap();
            assert_eq!(
                frank_stat1(&f).await,
                rusqlite_stat1(&r),
                "{mode}: sqlite_stat1 after PRAGMA optimize(0x10002)"
            );
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x10003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x10003)"),
                "{mode}: 0x10003 after 0x10002"
            );
        }
    });
}

/// bd-yqkh0: `PRAGMA optimize` compares current row counts against `sqlite_stat1`
/// via SQLite's 10× `LogEst` threshold and per-connection `TF_MaybeReanalyze`
/// tracking across growth, shrinkage, unique-vs-non-unique queries, and newly
/// added indexes.
#[test]
fn bd_yqkh0_optimize_stat1_growth_and_reanalyze_lifecycle_matches_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let mode = if file_backed { "file" } else { "memory" };
            let (_dir, f, r) = open_pair(file_backed).await;
            let setup = "\
                CREATE TABLE noidx(a INT);\
                WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 10) INSERT INTO noidx SELECT x FROM c;\
                CREATE TABLE withidx(a INT, b INT);\
                CREATE INDEX withidx_a ON withidx(a);\
                INSERT INTO withidx VALUES (1,10),(2,20),(3,30);\
                CREATE TABLE uq(a INT UNIQUE, b INT);\
                INSERT INTO uq VALUES (1,10),(2,20),(3,30);\
                CREATE TABLE uq2(a INT, b INT, c INT, UNIQUE(a, b));\
                INSERT INTO uq2 VALUES (1,1,10),(2,2,20),(3,3,30);";
            exec_both(&f, &r, setup).await;

            // Analyze all tables once via 0x10002 so every table has a stat1 baseline.
            frank_rows(&f, "PRAGMA optimize(0x10002)").await;
            r.execute_batch("PRAGMA optimize(0x10002)").unwrap();
            assert_eq!(frank_stat1(&f).await, rusqlite_stat1(&r), "{mode}: baseline stat1");

            // Modest growth (<10x): 3->6 on withidx, 10->50 on noidx.
            exec_both(
                &f,
                &r,
                "INSERT INTO withidx VALUES (4,40),(5,50),(6,60);\
                 WITH RECURSIVE c(x) AS (SELECT 11 UNION ALL SELECT x + 1 FROM c WHERE x < 50) INSERT INTO noidx SELECT x FROM c;",
            )
            .await;
            // Query withidx via its non-unique index (sets TF_MaybeReanalyze).
            let _ = frank_rows(&f, "SELECT b FROM withidx WHERE a = 1").await;
            let _: i64 = r
                .query_row("SELECT b FROM withidx WHERE a = 1", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: <10x growth must not reanalyze under 0x0003"
            );
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x10003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x10003)"),
                "{mode}: <10x growth must not reanalyze under 0x10003"
            );

            // >10x growth across all four tables.
            exec_both(
                &f,
                &r,
                "WITH RECURSIVE c(x) AS (SELECT 7 UNION ALL SELECT x + 1 FROM c WHERE x < 66) INSERT INTO withidx SELECT x, x * 10 FROM c;\
                 WITH RECURSIVE c(x) AS (SELECT 4 UNION ALL SELECT x + 1 FROM c WHERE x < 66) INSERT INTO uq SELECT x, x * 10 FROM c;\
                 WITH RECURSIVE c(x) AS (SELECT 4 UNION ALL SELECT x + 1 FROM c WHERE x < 66) INSERT INTO uq2 SELECT x, x, x * 10 FROM c;\
                 WITH RECURSIVE c(x) AS (SELECT 51 UNION ALL SELECT x + 1 FROM c WHERE x < 120) INSERT INTO noidx SELECT x FROM c;",
            )
            .await;

            // Only `withidx` was queried via a non-unique index so far.
            let f_after_growth = frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await;
            let r_after_growth = rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)");
            assert_eq!(
                f_after_growth, r_after_growth,
                "{mode}: >10x growth under 0x0003 (only queried non-unique table)"
            );
            assert_eq!(
                f_after_growth,
                vec!["ANALYZE \"main\".\"withidx\"".to_owned()],
                "{mode}: stock control for >10x growth under 0x0003"
            );
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x10003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x10003)"),
                "{mode}: >10x growth under 0x10003 lists all 4 tables"
            );

            // Full-key lookups on unique indexes do NOT set TF_MaybeReanalyze.
            let _ = frank_rows(&f, "SELECT b FROM uq WHERE a = 5").await;
            let _: i64 = r
                .query_row("SELECT b FROM uq WHERE a = 5", [], |row| row.get(0))
                .unwrap();
            let _ = frank_rows(&f, "SELECT c FROM uq2 WHERE a = 5 AND b = 5").await;
            let _: i64 = r
                .query_row("SELECT c FROM uq2 WHERE a = 5 AND b = 5", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: unique full-key queries must not mark TF_MaybeReanalyze"
            );

            // Prefix lookup on composite unique index DOES set TF_MaybeReanalyze.
            let _ = frank_rows(&f, "SELECT c FROM uq2 WHERE a = 5").await;
            let _: i64 = r
                .query_row("SELECT c FROM uq2 WHERE a = 5", [], |row| row.get(0))
                .unwrap();
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: composite unique prefix marks uq2"
            );

            // Adding a new unanalyzed index on `uq` marks it immediately under 0x0003.
            exec_both(&f, &r, "CREATE INDEX uq_b ON uq(b);").await;
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: new unanalyzed index triggers 0x0003"
            );

            // Default `PRAGMA optimize` refreshes uq/uq2/withidx while leaving `noidx` untouched at 10.
            frank_rows(&f, "PRAGMA optimize").await;
            r.execute_batch("PRAGMA optimize").unwrap();
            assert_eq!(
                frank_stat1(&f).await,
                rusqlite_stat1(&r),
                "{mode}: stat1 after selective default re-optimize"
            );

            // Emptying a 66-row analyzed table (>10x shrink) triggers re-analyze and drops its stat1 row.
            exec_both(&f, &r, "DELETE FROM withidx;").await;
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: emptying 66-row analyzed table triggers 0x0003"
            );
            frank_rows(&f, "PRAGMA optimize").await;
            r.execute_batch("PRAGMA optimize").unwrap();
            assert_eq!(
                frank_stat1(&f).await,
                rusqlite_stat1(&r),
                "{mode}: stat1 after re-optimizing emptied table"
            );
            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: 0x0003 empty after re-optimizing emptied table"
            );
        }
    });
}

/// bd-yqkh0: A database containing ONLY index-less tables must neither list
/// them under `0x0003` nor create `sqlite_stat1` under default `PRAGMA optimize`,
/// while `PRAGMA optimize(0x10002)` materializes `sqlite_stat1` matching stock.
#[test]
fn bd_yqkh0_optimize_only_indexless_does_not_create_stat1_under_default() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let mode = if file_backed { "file" } else { "memory" };
            let (_dir, f, r) = open_pair(file_backed).await;
            exec_both(
                &f,
                &r,
                "CREATE TABLE only_noidx(a INT); INSERT INTO only_noidx VALUES (1),(2),(3);",
            )
            .await;

            assert_eq!(
                frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await,
                rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                "{mode}: only_noidx under 0x0003"
            );
            frank_rows(&f, "PRAGMA optimize").await;
            r.execute_batch("PRAGMA optimize").unwrap();
            assert_eq!(
                frank_stat1_exists(&f).await,
                rusqlite_stat1_exists(&r),
                "{mode}: default optimize must not create sqlite_stat1 for index-less-only DB"
            );
            assert!(
                !frank_stat1_exists(&f).await,
                "{mode}: sqlite_stat1 must stay absent"
            );

            frank_rows(&f, "PRAGMA optimize(0x10002)").await;
            r.execute_batch("PRAGMA optimize(0x10002)").unwrap();
            assert!(
                frank_stat1_exists(&f).await && rusqlite_stat1_exists(&r),
                "{mode}: 0x10002 creates sqlite_stat1"
            );
            assert_eq!(
                frank_stat1(&f).await,
                rusqlite_stat1(&r),
                "{mode}: stat1 after 0x10002"
            );
        }
    });
}

/// A query, an UPDATE and a DELETE through a non-unique index mark the MAIN
/// table they name for `PRAGMA optimize` when a TEMP table of the same name
/// hides it (`main.t`), and the unqualified name means the TEMP table, which
/// marks nothing.
#[test]
fn optimize_marks_the_main_table_a_temp_table_hides() {
    const T: &str = "ANALYZE \"main\".\"t\"";
    const U: &str = "ANALYZE \"main\".\"u\"";
    /// Statements, each with the tables marked after it.
    type Marking<'a> = (&'a str, &'a [&'a str]);
    let by_query: (&[Marking<'_>], &[Marking<'_>]) = (
        &[],
        &[
            ("SELECT b FROM t WHERE a = 1", &[]),
            ("SELECT b FROM main.t WHERE a = 1", &[T]),
        ],
    );
    let by_change: (&[Marking<'_>], &[Marking<'_>]) = (
        &[
            ("UPDATE t SET b = b WHERE a = 1", &[]),
            ("DELETE FROM t WHERE a = 1000", &[]),
            ("UPDATE u SET b = b WHERE b = 10", &[]),
            ("UPDATE main.t SET b = b WHERE a = 1", &[T]),
            ("DELETE FROM u AS x WHERE x.a = 1000", &[T, U]),
        ],
        &[("SELECT b FROM t WHERE a = 1", &[T, U])],
    );
    asupersync::test_utils::run_test(|| async {
        for (file_backed, (changes, queries)) in [
            (false, by_query),
            (true, by_query),
            (false, by_change),
            (true, by_change),
        ] {
            let mode = if file_backed { "file" } else { "memory" };
            let (_dir, f, r) = open_pair(file_backed).await;
            exec_both(
                &f,
                &r,
                "CREATE TABLE t(a INT, b INT);\
                 CREATE INDEX t_a ON t(a);\
                 INSERT INTO t VALUES (1,10),(2,20),(3,30);\
                 CREATE TABLE u(a INT, b INT);\
                 CREATE INDEX u_a ON u(a);\
                 INSERT INTO u VALUES (1,10),(2,20),(3,30);",
            )
            .await;
            frank_rows(&f, "PRAGMA optimize(0x10002)").await;
            r.execute_batch("PRAGMA optimize(0x10002)").unwrap();
            exec_both(
                &f,
                &r,
                "WITH RECURSIVE c(x) AS (SELECT 4 UNION ALL SELECT x + 1 FROM c WHERE x < 66) \
                 INSERT INTO t SELECT x, x * 10 FROM c;\
                 WITH RECURSIVE c(x) AS (SELECT 4 UNION ALL SELECT x + 1 FROM c WHERE x < 66) \
                 INSERT INTO u SELECT x, x * 10 FROM c;\
                 CREATE TEMP TABLE t(a INT, b INT);\
                 CREATE INDEX temp.tt_a ON t(a);\
                 INSERT INTO temp.t VALUES (1, 1);",
            )
            .await;
            for (change, listed) in changes {
                exec_both(&f, &r, change).await;
                let ours = frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await;
                assert_eq!(
                    ours,
                    rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                    "{mode}: after `{change}`"
                );
                assert_eq!(ours, *listed, "{mode}: stock control after `{change}`");
            }
            for (query, listed) in queries {
                let ours = frank_rows(&f, query).await.len();
                let stock = r
                    .prepare(query)
                    .unwrap()
                    .query_map([], |row| row.get::<_, i64>(0))
                    .unwrap()
                    .count();
                assert_eq!(ours, stock, "{mode}: `{query}`");
                let ours = frank_debug_optimize(&f, "PRAGMA optimize(0x0003)").await;
                assert_eq!(
                    ours,
                    rusqlite_debug_optimize(&r, "PRAGMA optimize(0x0003)"),
                    "{mode}: after `{query}`"
                );
                assert_eq!(ours, *listed, "{mode}: stock control after `{query}`");
            }
        }
    });
}
