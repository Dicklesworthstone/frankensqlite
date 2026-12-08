//! bd-ach07 keepers: inside UPSERT DO UPDATE SET/WHERE, and in the
//! correlated-subquery fallback's simple CASE, a TEXT column compared with a
//! typeless or BLOB column converts nothing, against a live stock-SQLite
//! oracle (bundled rusqlite).
//!
//! When both operands carry an affinity and neither is numeric, stock's
//! comparison affinity is BLOB (`sqlite3CompareAffinity`): `'1' = 1` is
//! false. Codegen applied TEXT there instead, so `DO UPDATE ... WHERE a = d`
//! updated a row stock leaves alone, `RETURNING` emitted it, and
//! `CASE u.x WHEN t.d` matched.
//!
//! Negative controls, which a change that stopped converting altogether would
//! fail: `a = +d` (unary plus strips the affinity, so TEXT applies),
//! `a = excluded.d` (an `excluded.*` value carries no affinity), `a IN (d)`
//! (a value list takes the left operand's affinity), `a = 1`, and
//! `CASE u.x WHEN +t.d`.
//!
//! The target tables carry no triggers: bd-320n3 owns the trigger OLD/NEW
//! images of these statements.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Rows = Vec<Vec<String>>;

/// `a` is TEXT, `d` typeless, `b` BLOB, `n` INTEGER. The `unique` table
/// reaches the conflict through a secondary UNIQUE index.
const TABLES: &[(&str, &str)] = &[
    (
        "rowid",
        "CREATE TABLE t(a TEXT PRIMARY KEY, d, b BLOB, n INTEGER)",
    ),
    (
        "without_rowid",
        "CREATE TABLE t(a TEXT PRIMARY KEY, d, b BLOB, n INTEGER) WITHOUT ROWID",
    ),
    (
        "unique",
        "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT UNIQUE, d, b BLOB, n INTEGER)",
    ),
];

/// Row '1' holds the integer 1 in `d` and `b` (unequal to '1' as stored), row
/// '2' the text '2' (equal), row '3' the real 3.0 (unequal).
const ROWS: &str = "VALUES ('1', 1, 1, 0), ('2', '2', '2', 0), ('3', 3.0, 3.0, 0)";

/// DO UPDATE tails, each run as a three-row upsert that conflicts on every
/// row. The last four are the controls that do convert.
const DO_UPDATE: &[&str] = &[
    "n = n + 1 WHERE a = d",
    "n = n + 1 WHERE d = a",
    "n = n + 1 WHERE a <> d",
    "n = n + 1 WHERE a IS d",
    "n = n + 1 WHERE a IS NOT d",
    "n = n + 1 WHERE a BETWEEN d AND d",
    "n = n + 1 WHERE CASE a WHEN d THEN 1 ELSE 0 END",
    "n = n + 1 WHERE a = b",
    "n = n + 1 WHERE a = d COLLATE NOCASE",
    "n = n + 1 WHERE NOT (a = d)",
    "n = n + 1 WHERE (a, n) = (d, 0)",
    "n = iif(a = d, 5, 6)",
    "n = (a = d) + 10 * (a = b) + 100 * (a = +d) + 1000 * (a = excluded.d)",
    "n = CASE a WHEN d THEN 7 ELSE 8 END + 10 * (a BETWEEN b AND b)",
    "n = n + 1 WHERE a = d RETURNING a, n",
    "n = n + 1 WHERE a = +d",
    "n = n + 1 WHERE a = excluded.d",
    "n = n + 1 WHERE a IN (d)",
    "n = n + 1 WHERE a = 1 RETURNING a, n",
];

/// Other routes into the same DO UPDATE codegen.
const OTHER_UPSERTS: &[&str] = &[
    "INSERT INTO t(a, d, b, n) SELECT a, d, b, 0 FROM t WHERE true \
     ON CONFLICT(a) DO UPDATE SET n = n + 1 WHERE a = d",
    "INSERT INTO t(a, d, b, n) VALUES ('1', 1, 1, 0) \
     ON CONFLICT DO UPDATE SET n = n + 1 WHERE a = d",
    "INSERT INTO t AS x(a, d, b, n) VALUES ('1', 1, 1, 0), ('2', '2', '2', 0) \
     ON CONFLICT(a) DO UPDATE SET n = n + 1 WHERE x.a = x.d",
];

/// The fallback simple CASE: a correlated EXISTS in a result column.
const CASE_SCHEMA: &[&str] = &[
    "CREATE TABLE t(a TEXT, d, b BLOB)",
    "CREATE TABLE u(x TEXT, y, z BLOB)",
    "INSERT INTO t VALUES ('1', 1, 1), ('2', '2', '2')",
    "INSERT INTO u VALUES ('1', 1, 1), ('2', '2', '2')",
];

/// The last two are the controls that do convert.
const CASE_READS: &[&str] = &[
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE u.x WHEN t.d THEN 1 END) FROM t ORDER BY 1",
    "SELECT t.a, NOT EXISTS (SELECT 1 FROM u WHERE CASE t.d WHEN u.x THEN 1 END) \
     FROM t ORDER BY 1",
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE u.x WHEN t.b THEN 1 END) FROM t ORDER BY 1",
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE t.a WHEN u.z THEN 1 END) FROM t ORDER BY 1",
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE t.a WHEN u.y THEN 1 END) FROM t ORDER BY 1",
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE u.x WHEN +t.d THEN 1 END) FROM t ORDER BY 1",
    "SELECT t.a, EXISTS (SELECT 1 FROM u WHERE CASE u.x WHEN 1 THEN 1 END) FROM t ORDER BY 1",
];

const STATE: &str = "SELECT * FROM t ORDER BY a";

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

fn returns_rows(sql: &str) -> bool {
    sql.contains(" RETURNING ") || sql.trim_start().starts_with("SELECT")
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Rows {
    if !returns_rows(sql) {
        db.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
        return Vec::new();
    }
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
    if !returns_rows(sql) {
        conn.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"));
        return Vec::new();
    }
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

/// Runs `setup` then `statement` on a fresh stock database; returns the
/// statement's rows and the table afterwards.
fn stock_outcome(setup: &[String], statement: &str) -> (Rows, Rows) {
    let db = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in setup {
        stock_rows(&db, sql);
    }
    let returned = stock_rows(&db, statement);
    (returned, stock_rows(&db, STATE))
}

async fn frank_outcome(path: &str, setup: &[String], statement: &str, label: &str) -> (Rows, Rows) {
    let conn = Connection::open(path.to_owned())
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}"));
    for sql in setup {
        frank_rows(&conn, sql, label).await;
    }
    let returned = frank_rows(&conn, statement, label).await;
    let state = frank_rows(&conn, STATE, label).await;
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
    (returned, state)
}

fn setup_for(create: &str) -> Vec<String> {
    vec![
        create.to_owned(),
        format!("INSERT INTO t(a, d, b, n) {ROWS}"),
    ]
}

fn statements() -> Vec<String> {
    DO_UPDATE
        .iter()
        .map(|tail| format!("INSERT INTO t(a, d, b, n) {ROWS} ON CONFLICT(a) DO UPDATE SET {tail}"))
        .chain(OTHER_UPSERTS.iter().map(|sql| (*sql).to_owned()))
        .collect()
}

/// The `n` column of the stock row whose `a` is `key`.
fn stock_n(state: &Rows, key: &str) -> String {
    let a = format!("text:{key}");
    let row = state
        .iter()
        .find(|row| row.contains(&a))
        .unwrap_or_else(|| panic!("stock row {key} missing: {state:?}"));
    row.last().expect("n column").clone()
}

#[test]
fn upsert_text_vs_typeless_comparisons_match_stock() {
    // Stock premises on the rowid table: the comparison converts nothing,
    // the unary-plus control converts.
    let setup = setup_for(TABLES[0].1);
    let head = format!("INSERT INTO t(a, d, b, n) {ROWS} ON CONFLICT(a) DO UPDATE SET n = n + 1");
    let (_, plain) = stock_outcome(&setup, &format!("{head} WHERE a = d"));
    assert_eq!(
        stock_n(&plain, "1"),
        "int:0",
        "stock premise: '1' = 1 is false"
    );
    assert_eq!(
        stock_n(&plain, "2"),
        "int:1",
        "stock premise: '2' = '2' is true"
    );
    let (_, control) = stock_outcome(&setup, &format!("{head} WHERE a = +d"));
    assert_eq!(
        stock_n(&control, "1"),
        "int:1",
        "stock premise: '1' = +1 is true"
    );

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (table, create) in TABLES {
            let setup = setup_for(create);
            for statement in statements() {
                let expected = stock_outcome(&setup, &statement);
                for lane in ["memory", "file"] {
                    case += 1;
                    let path = if lane == "memory" {
                        ":memory:".to_owned()
                    } else {
                        dir.path()
                            .join(format!("c{case}.db"))
                            .to_string_lossy()
                            .into_owned()
                    };
                    let label = format!("{lane}/{table}");
                    let actual = frank_outcome(&path, &setup, &statement, &label).await;
                    assert_eq!(actual, expected, "[{label}] {statement}");
                }
            }
        }
    });
}

#[test]
fn fallback_simple_case_text_vs_typeless_matches_stock() {
    let schema = CASE_SCHEMA
        .iter()
        .map(|sql| (*sql).to_owned())
        .collect::<Vec<_>>();
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in &schema {
        stock_rows(&stock, sql);
    }
    let first = stock_rows(&stock, CASE_READS[0]);
    assert_eq!(
        first[0],
        ["text:1", "int:0"],
        "stock premise: CASE '1' WHEN 1 does not match"
    );
    let control = stock_rows(&stock, CASE_READS[5]);
    assert_eq!(
        control[0],
        ["text:1", "int:1"],
        "stock premise: CASE '1' WHEN +1 matches"
    );

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for lane in ["memory", "file"] {
            let path = if lane == "memory" {
                ":memory:".to_owned()
            } else {
                dir.path().join("case.db").to_string_lossy().into_owned()
            };
            let conn = Connection::open(path)
                .await
                .unwrap_or_else(|e| panic!("[{lane}] fsqlite open: {e}"));
            for sql in &schema {
                frank_rows(&conn, sql, lane).await;
            }
            for sql in CASE_READS {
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
