//! bd-69fkp keepers: a TEXT column compared with a typeless or BLOB column is
//! compared as stored, against a live stock-SQLite oracle (bundled rusqlite).
//!
//! Both operands carry an affinity and neither is numeric, so stock's
//! comparison affinity is BLOB and nothing converts: `'1' = 1` is false and
//! `'3' < 3.0` is false. Several evaluators that run outside the VDBE treated
//! the typeless side as affinity-less and applied TEXT to it. VACUUM rebuilt
//! expression and partial indexes that way (stock's integrity_check: a row
//! missing from the index; index reads returned extra rows on both engines),
//! integrity_check re-evaluated them that way (a valid database reported
//! malformed), and the single-table grouped executor grouped and filtered
//! that way.
//!
//! Every expectation comes from stock: its premises (integrity_check `ok`;
//! each `INDEXED BY` read equals its `NOT INDEXED` scan) are asserted on the
//! file stock builds and vacuums, and the files fsqlite writes must read back
//! the same in stock and in fsqlite.
//!
//! Negative controls, which a change that stopped converting altogether would
//! fail: a TEXT column against an INTEGER column converts to a number
//! (`'1' = 1` through `n`), against a literal it converts the literal to TEXT
//! (`a = 1`), and `a IN (d)` applies the left operand's TEXT affinity.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Rows = Vec<Vec<String>>;

/// `a` is TEXT; `d` is typeless and `b` is declared BLOB, so both compare
/// with `a` unconverted; `n` is INTEGER, so comparing with it makes `a` a
/// number. Stock: `a = d` holds for '2', '4', 'x'; `a < d` for none; `a = b`
/// for '2', 'x'; `a = n` for '1', '2', '3'; `a = 1` for '1'.
const TABLE_ROWS: &str = "VALUES ('1', 1, 1, 1), ('2', '2', '2', 2), ('3', 3.0, 3.0, 3), \
     ('4', '4', x'34', 5), ('x', 'x', 'x', 0)";

/// The indexed table: expression and partial indexes over those comparisons.
fn indexed_schema() -> Vec<String> {
    vec![
        "CREATE TABLE t(a TEXT, d, b BLOB, n INTEGER)".to_owned(),
        "CREATE INDEX t_eq_d ON t(a = d)".to_owned(),
        "CREATE INDEX t_lt_b ON t(a < b, a = b)".to_owned(),
        "CREATE INDEX t_part_d ON t(a) WHERE a = d".to_owned(),
        "CREATE INDEX t_part_lt ON t(a) WHERE a < d".to_owned(),
        "CREATE INDEX t_part_b ON t(n) WHERE a = b".to_owned(),
        // Controls: these comparisons do convert `a` (or the literal).
        "CREATE INDEX t_part_n ON t(a) WHERE a = n".to_owned(),
        "CREATE INDEX t_part_lit ON t(n) WHERE a = 1".to_owned(),
        format!("INSERT INTO t {TABLE_ROWS}"),
    ]
}

/// `(projection, index, predicate)`: a stock read through the index, which
/// must equal the same read with `NOT INDEXED`.
const INDEXED_READS: &[(&str, &str, &str)] = &[
    ("a", "t_part_d", "a = d AND a > ''"),
    ("a", "t_part_lt", "a < d AND a > ''"),
    ("n", "t_part_b", "a = b AND n > -1"),
    ("a", "t_part_n", "a = n AND a > ''"),
    ("n", "t_part_lit", "a = 1 AND n > -1"),
    ("a", "t_eq_d", "(a = d) = 1"),
    ("a", "t_lt_b", "(a < b) = 0 AND (a = b) = 1"),
];

/// Reads both engines run, letting the planner choose.
const PLAIN_READS: &[&str] = &[
    "SELECT a FROM t WHERE a = d ORDER BY a",
    "SELECT a FROM t WHERE a < d AND a > '' ORDER BY a",
    "SELECT n FROM t WHERE a = b ORDER BY n",
    "SELECT a FROM t WHERE a = n ORDER BY a",
    "SELECT n FROM t WHERE a = 1 ORDER BY n",
    "SELECT count(*) FROM t WHERE (a = d) = 1",
    "SELECT a, a = d, a < d, a = b, a = n, a = 1, a IN (d) FROM t ORDER BY a",
];

/// Grouped shapes over an index-free copy, so the single-table grouped
/// executor evaluates them; the last three are the controls.
const GROUPED: &[&str] = &[
    "SELECT a = d, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT d = a, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT a = b, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT a < d, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT count(*) FROM g GROUP BY a = d ORDER BY 1",
    "SELECT a, count(*) FROM g GROUP BY a HAVING a = d ORDER BY 1",
    "SELECT a BETWEEN d AND d, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT CASE a WHEN d THEN 'eq' ELSE 'ne' END, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT a = n, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT a = 1, count(*) FROM g GROUP BY 1 ORDER BY 1",
    "SELECT a IN (d), count(*) FROM g GROUP BY 1 ORDER BY 1",
];

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

fn ok_rows() -> Rows {
    vec![vec!["text:ok".to_owned()]]
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Rows {
    let mut statement = db
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"))
        .collect::<rusqlite::Result<Rows>>()
        .unwrap_or_else(|e| panic!("stock rows `{sql}`: {e}"))
}

async fn frank_rows(conn: &Connection, sql: &str, label: &str) -> Rows {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

fn indexed_read(projection: &str, index: &str, predicate: &str) -> String {
    format!("SELECT {projection} FROM t INDEXED BY {index} WHERE {predicate} ORDER BY 1")
}

fn scan_read(projection: &str, predicate: &str) -> String {
    format!("SELECT {projection} FROM t NOT INDEXED WHERE {predicate} ORDER BY 1")
}

/// What stock reads from a file.
#[derive(Debug, PartialEq, Eq)]
struct StockView {
    integrity: Rows,
    indexed: Vec<Rows>,
    plain: Vec<Rows>,
}

fn stock_view(path: &Path) -> StockView {
    let db = rusqlite::Connection::open(path).expect("stock open");
    StockView {
        integrity: stock_rows(&db, "PRAGMA integrity_check"),
        indexed: INDEXED_READS
            .iter()
            .map(|(projection, index, predicate)| {
                stock_rows(&db, &indexed_read(projection, index, predicate))
            })
            .collect(),
        plain: PLAIN_READS.iter().map(|sql| stock_rows(&db, sql)).collect(),
    }
}

fn stock_run(path: &Path, statements: &[String]) {
    let db = rusqlite::Connection::open(path).expect("stock open");
    for sql in statements {
        db.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    }
}

async fn frank_run(conn: &Connection, statements: &[String], label: &str) {
    for sql in statements {
        conn.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"));
    }
}

async fn frank_open(path: &Path, label: &str) -> Connection {
    Connection::open(path.to_string_lossy().into_owned())
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}"))
}

/// fsqlite's own integrity_check and plain reads of a file.
async fn frank_view(path: &Path, label: &str) -> (Rows, Vec<Rows>) {
    let conn = frank_open(path, label).await;
    let integrity = frank_rows(&conn, "PRAGMA integrity_check", label).await;
    let mut plain = Vec::new();
    for sql in PLAIN_READS {
        plain.push(frank_rows(&conn, sql, label).await);
    }
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
    (integrity, plain)
}

/// The stock file both checks compare with, after asserting its premises.
fn oracle_view(path: &Path, vacuum: bool) -> StockView {
    let mut statements = indexed_schema();
    if vacuum {
        statements.push("VACUUM".to_owned());
    }
    stock_run(path, &statements);
    let view = stock_view(path);
    assert_eq!(view.integrity, ok_rows(), "stock premise: integrity_check");
    let db = rusqlite::Connection::open(path).expect("stock open");
    for ((projection, index, predicate), rows) in INDEXED_READS.iter().zip(&view.indexed) {
        assert_eq!(
            rows,
            &stock_rows(&db, &scan_read(projection, predicate)),
            "stock premise: {index} reads as its scan"
        );
    }
    view
}

#[derive(Clone, Copy, Debug)]
enum Origin {
    /// fsqlite builds the file, then runs VACUUM on it.
    FileVacuum,
    /// fsqlite builds another file and runs VACUUM INTO this one.
    FileVacuumInto,
    /// fsqlite builds `:memory:` and runs VACUUM INTO this file.
    MemoryVacuumInto,
}

async fn frank_vacuumed(dir: &Path, origin: Origin) -> std::path::PathBuf {
    let label = format!("{origin:?}");
    let target = dir.join(format!("{origin:?}.db"));
    let into = format!("VACUUM INTO '{}'", target.display());
    let conn = match origin {
        Origin::FileVacuum => frank_open(&target, &label).await,
        Origin::FileVacuumInto => frank_open(&dir.join("source.db"), &label).await,
        Origin::MemoryVacuumInto => Connection::open(":memory:")
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}")),
    };
    frank_run(&conn, &indexed_schema(), &label).await;
    let last = match origin {
        Origin::FileVacuum => "VACUUM".to_owned(),
        Origin::FileVacuumInto | Origin::MemoryVacuumInto => into,
    };
    frank_run(&conn, &[last], &label).await;
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
    target
}

#[test]
fn vacuum_rebuilds_text_vs_typeless_indexes_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let oracle = oracle_view(&dir.path().join("oracle.db"), true);
        for origin in [
            Origin::FileVacuum,
            Origin::FileVacuumInto,
            Origin::MemoryVacuumInto,
        ] {
            let path = frank_vacuumed(dir.path(), origin).await;
            assert_eq!(
                stock_view(&path),
                oracle,
                "[{origin:?}] stock reads of the file fsqlite vacuumed"
            );
            let (integrity, plain) = frank_view(&path, &format!("{origin:?}")).await;
            assert_eq!(integrity, ok_rows(), "[{origin:?}] fsqlite integrity_check");
            assert_eq!(plain, oracle.plain, "[{origin:?}] fsqlite reads");
        }
    });
}

#[test]
fn integrity_check_accepts_text_vs_typeless_indexes() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let stock_path = dir.path().join("stock.db");
        let oracle = oracle_view(&stock_path, false);
        let (integrity, plain) = frank_view(&stock_path, "stock-written").await;
        assert_eq!(
            integrity,
            ok_rows(),
            "fsqlite integrity_check, stock-written file"
        );
        assert_eq!(plain, oracle.plain, "fsqlite reads, stock-written file");

        let frank_path = dir.path().join("frank.db");
        let conn = frank_open(&frank_path, "fsqlite-written").await;
        frank_run(&conn, &indexed_schema(), "fsqlite-written").await;
        conn.close().await.expect("fsqlite close");
        assert_eq!(
            stock_view(&frank_path),
            oracle,
            "stock reads, fsqlite-written file"
        );
        let (integrity, plain) = frank_view(&frank_path, "fsqlite-written").await;
        assert_eq!(
            integrity,
            ok_rows(),
            "fsqlite integrity_check, fsqlite-written file"
        );
        assert_eq!(plain, oracle.plain, "fsqlite reads, fsqlite-written file");
    });
}

#[test]
fn grouped_text_vs_typeless_comparisons_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let schema = vec![
            "CREATE TABLE g(a TEXT, d, b BLOB, n INTEGER)".to_owned(),
            format!("INSERT INTO g {TABLE_ROWS}"),
        ];
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        for sql in &schema {
            stock
                .execute_batch(sql)
                .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
        }
        let dir = tempfile::tempdir().expect("tempdir");
        for lane in ["memory", "file"] {
            let conn = if lane == "memory" {
                Connection::open(":memory:")
                    .await
                    .unwrap_or_else(|e| panic!("[{lane}] fsqlite open: {e}"))
            } else {
                frank_open(&dir.path().join("grouped.db"), lane).await
            };
            frank_run(&conn, &schema, lane).await;
            for sql in GROUPED {
                assert_eq!(
                    frank_rows(&conn, sql, lane).await,
                    stock_rows(&stock, sql),
                    "[{lane}] {sql}"
                );
            }
            conn.close()
                .await
                .unwrap_or_else(|e| panic!("[{lane}] fsqlite close: {e}"));
        }
    });
}
