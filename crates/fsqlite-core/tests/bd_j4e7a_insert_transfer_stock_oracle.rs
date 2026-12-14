//! bd-j4e7a: `INSERT INTO t2 SELECT * FROM t1` copies each source record as it
//! is stored, as stock's transfer optimization (insert.c `xferOptimization`)
//! does, when both tables are compatible rowid tables and the target has no
//! index.
//!
//! Stock-file oracle: stock (bundled SQLite) writes one file holding the
//! source and the empty target; stock runs the copy on one copy of the file
//! and FrankenSQLite on another. The target's rows and storage classes, and
//! the record bytes its b-tree stores (`dbstat`'s summed payload), must match
//! stock's, and stock must find FrankenSQLite's file sound. The transfer
//! shapes must compile to a `RowData` copy; the shapes stock does not transfer
//! (or this first cut leaves row by row) must not, and must still store the
//! values stock stores.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// 2,000 source rows: `c` holds `v * 1.5`, an integral real for every even
/// `v`, which stock's row-by-row INSERT into an unindexed table stores as an
/// integer.
const FILL_T1: &str = "WITH RECURSIVE s(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM s WHERE v < 2000) \
     INSERT INTO t1 SELECT v, (v * 7919) % 1000, 'row-' || v, v * 1.5 FROM s;";

const COPY: &str = "INSERT INTO t2 SELECT * FROM t1;";

/// The target's rows with each value's storage class, as stock reads them.
const PROBE: &str = "SELECT rowid, * , typeof(t2.c) FROM t2 ORDER BY rowid;";

fn stock_rows(path: &Path, sql: &str) -> Vec<Vec<String>> {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    let mut statement = conn.prepare(sql).expect("stock prepare");
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..width)
                .map(|i| format!("{:?}", row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .expect("stock query")
        .collect::<Result<Vec<_>, _>>()
        .expect("stock rows")
}

/// The target b-tree's cells and record payload bytes, from stock's `dbstat`.
fn stored_payload(path: &Path, table: &str) -> (i64, i64) {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    conn.query_row(
        "SELECT coalesce(sum(ncell), 0), coalesce(sum(payload), 0) FROM dbstat WHERE name = ?1",
        [table],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )
    .expect("stock dbstat")
}

fn stock_integrity(path: &Path) -> String {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    conn.query_row("PRAGMA integrity_check;", [], |row| row.get(0))
        .expect("stock integrity_check")
}

/// Whether FrankenSQLite compiles `sql` to a record copy (`RowData`).
async fn compiles_to_transfer(conn: &Connection, sql: &str) -> bool {
    let rows = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .expect("fsqlite EXPLAIN");
    rows.iter().any(|row| {
        row.values()
            .get(1)
            .is_some_and(|opcode| matches!(opcode, SqliteValue::Text(name) if name.as_str() == "RowData"))
    })
}

struct Outcome {
    stock_error: Option<String>,
    fsqlite_error: Option<String>,
    transferred: bool,
    stock_file: std::path::PathBuf,
    fsqlite_file: std::path::PathBuf,
}

/// Write `setup` with stock, then run `copy` with stock on one copy of the
/// file and with FrankenSQLite on another.
async fn run_copy(dir: &Path, name: &str, setup: &str, copy: &str) -> Outcome {
    let template = dir.join(format!("{name}-template.db"));
    {
        let conn = rusqlite::Connection::open(&template).expect("stock open template");
        conn.execute_batch(setup).expect("stock setup");
    }
    let stock_file = dir.join(format!("{name}-stock.db"));
    let fsqlite_file = dir.join(format!("{name}-fsqlite.db"));
    std::fs::copy(&template, &stock_file).expect("copy template for stock");
    std::fs::copy(&template, &fsqlite_file).expect("copy template for fsqlite");

    let stock_error = {
        let conn = rusqlite::Connection::open(&stock_file).expect("stock open");
        conn.execute_batch(copy).err().map(|error| error.to_string())
    };
    let (fsqlite_error, transferred) = {
        let conn = Connection::open(fsqlite_file.to_string_lossy().as_ref())
            .await
            .expect("fsqlite open");
        let transferred = compiles_to_transfer(&conn, copy).await;
        let error = conn.execute(copy).await.err().map(|error| error.to_string());
        (error, transferred)
    };
    Outcome {
        stock_error,
        fsqlite_error,
        transferred,
        stock_file,
        fsqlite_file,
    }
}

/// The copy must store what stock stores: the same rows, the same storage
/// classes, and (`same_bytes`) the same record payload bytes.
fn assert_same_target(outcome: &Outcome, same_bytes: bool, case: &str) {
    assert_eq!(
        outcome.stock_error.is_some(),
        outcome.fsqlite_error.is_some(),
        "{case}: stock error {:?}, fsqlite error {:?}",
        outcome.stock_error,
        outcome.fsqlite_error
    );
    assert_eq!(
        stock_rows(&outcome.fsqlite_file, PROBE),
        stock_rows(&outcome.stock_file, PROBE),
        "{case}: target rows differ from stock's"
    );
    if same_bytes {
        assert_eq!(
            stored_payload(&outcome.fsqlite_file, "t2"),
            stored_payload(&outcome.stock_file, "t2"),
            "{case}: target record bytes differ from stock's"
        );
    }
    assert_eq!(stock_integrity(&outcome.fsqlite_file), "ok", "{case}");
}

/// The shapes stock transfers and this first cut takes: the copy compiles to
/// `RowData` and stores stock's bytes.
#[test]
fn transfer_copies_records_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ipk = "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                   CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);";
        let cases = [
            // Stock stored the source's integral reals as integers; the
            // row-by-row path reads them back as reals.
            ("ipk_integral_reals_as_integers", format!("{ipk} {FILL_T1}")),
            // An index made stock store the source's integral reals as reals;
            // the copy keeps them so (the target has no index).
            (
                "ipk_integral_reals_as_reals",
                format!("{ipk} CREATE INDEX t1c ON t1(c); {FILL_T1}"),
            ),
            // No rowid alias: stock gives the rows new rowids.
            (
                "no_rowid_alias_new_rowids",
                "CREATE TABLE t1(id INTEGER, a INTEGER, b TEXT, c REAL); \
                 CREATE TABLE t2(id INTEGER, a INTEGER, b TEXT, c REAL); \
                 INSERT INTO t1(rowid, id, a, b, c) VALUES (5, 1, 2, 'x', 3.0), (10, 4, 5, 'y', 6.5), (20, 7, 8, 'z', 9.0);"
                    .to_owned(),
            ),
            // Records written before ALTER TABLE ADD COLUMN hold fewer values;
            // reading them supplies the shared DEFAULT.
            (
                "short_records_after_add_column",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT); \
                 INSERT INTO t1 VALUES (1, 10, 'p'), (2, 20, 'q'); \
                 ALTER TABLE t1 ADD COLUMN c REAL DEFAULT 2.5; \
                 INSERT INTO t1 VALUES (3, 30, 'r', 4.0); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL DEFAULT 2.5);"
                    .to_owned(),
            ),
            // STRICT from STRICT, and an identical CHECK on both sides.
            (
                "strict_with_same_check",
                format!(
                    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c >= 0)) STRICT; \
                     CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c >= 0)) STRICT; {FILL_T1}"
                ),
            ),
        ];
        for (case, setup) in &cases {
            let outcome = run_copy(dir.path(), case, setup, COPY).await;
            assert!(outcome.transferred, "{case}: the copy should compile to RowData");
            assert!(outcome.stock_error.is_none(), "{case}: {:?}", outcome.stock_error);
            assert_same_target(&outcome, true, case);
        }
    });
}

/// A rowid already in the target fails the copy as stock fails it, and the
/// failed statement leaves the target as it was.
#[test]
fn transfer_rowid_collision_aborts_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup = format!(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
             CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); {FILL_T1} \
             INSERT INTO t2 VALUES (1500, -1, 'kept', 0.5);"
        );
        let outcome = run_copy(dir.path(), "rowid_collision", &setup, COPY).await;
        assert!(outcome.transferred);
        let stock_error = outcome.stock_error.clone().expect("stock fails the copy");
        let fsqlite_error = outcome.fsqlite_error.clone().expect("fsqlite fails the copy");
        assert!(stock_error.contains("UNIQUE constraint failed: t2.id"), "{stock_error}");
        assert!(fsqlite_error.contains("UNIQUE constraint failed: t2.id"), "{fsqlite_error}");
        assert_same_target(&outcome, true, "rowid_collision");
        assert_eq!(stock_rows(&outcome.fsqlite_file, PROBE).len(), 1);
    });
}

/// Negative cases: shapes stock does not transfer (and an indexed target,
/// which this first cut copies row by row) compile to no `RowData` and still
/// store the values and storage classes stock stores.
#[test]
fn non_transfer_shapes_run_row_by_row() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ipk_t1 = format!(
            "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); {FILL_T1}"
        );
        let cases = [
            (
                "affinity_mismatch",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT); \
                 INSERT INTO t1 VALUES (1, '12', 'x', '3.0'), (2, 'abc', 'y', '4.5'); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);"
                    .to_owned(),
                COPY,
            ),
            (
                "target_has_index",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE INDEX t2a ON t2(a);"
                ),
                COPY,
            ),
            (
                "target_has_insert_trigger",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     CREATE TABLE log(n); \
                     CREATE TRIGGER t2_ins AFTER INSERT ON t2 BEGIN INSERT INTO log VALUES (new.id); END;"
                ),
                COPY,
            ),
            (
                "where_clause",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL);"
                ),
                "INSERT INTO t2 SELECT * FROM t1 WHERE id > 1000;",
            ),
            (
                "strict_target_from_plain_source",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL) STRICT;"
                ),
                COPY,
            ),
            (
                "target_check_not_in_source",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL CHECK (c < 2000));"
                ),
                COPY,
            ),
            (
                "or_ignore",
                format!(
                    "{ipk_t1} CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                     INSERT INTO t2 VALUES (7, 0, 'kept', 0.5);"
                ),
                "INSERT OR IGNORE INTO t2 SELECT * FROM t1;",
            ),
            (
                "different_collation",
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL); \
                 INSERT INTO t1 VALUES (1, 1, 'A', 1.0), (2, 2, 'b', 2.0); \
                 CREATE TABLE t2(id INTEGER PRIMARY KEY, a INTEGER, b TEXT COLLATE NOCASE, c REAL);"
                    .to_owned(),
                COPY,
            ),
        ];
        for (case, setup, copy) in &cases {
            let outcome = run_copy(dir.path(), case, setup, copy).await;
            assert!(!outcome.transferred, "{case}: the copy must run row by row");
            assert_same_target(&outcome, false, case);
        }
    });
}
