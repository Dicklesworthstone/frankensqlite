//! bd-d8ftu: a statement run by `query(sql)`, which passes no bind list, reads
//! every unbound parameter as NULL. Stock SQLite does the same when it steps a
//! statement with nothing bound, and fsqlite's VDBE path already did
//! (`SELECT ?1`, `SELECT a FROM t LIMIT ?1`).
//! The fallback evaluators substituted placeholders from an empty bind list and
//! failed with "bind parameter index out of range: N". The affected paths were
//! in-memory GROUP BY, joins, window functions, recursive CTEs, derived tables,
//! table-valued functions, and the fallback LIMIT.
//!
//! Stock runs every statement through rusqlite's `raw_query`, which steps
//! without binding. Its outcome is therefore observed live, and three outcomes
//! are pinned so the comparison cannot pass vacuously. fsqlite runs each
//! statement through `query(sql)` on `:memory:` and on a file. A prepared
//! statement stepped by `query()` is out of scope: the prepared query path
//! turns the missing list into an explicit empty one, which
//! `validate_bound_parameters` and the fallback binders refuse. That separate
//! contract is not tested here.
//!
//! Negative cases that a naive "every missing slot is NULL" fix fails:
//! - An explicit bind list that is too short still reports the index out of
//!   range on the same shapes. That is `validate_bound_parameters`' contract on
//!   the VDBE path.
//! - A full list is still read.

use fsqlite::{Connection, FrankenError, SqliteValue};

const SETUP: &[&str] = &[
    "CREATE TABLE t(a INTEGER, b TEXT)",
    "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
    "CREATE TABLE u(a INTEGER)",
    "INSERT INTO u VALUES (1)",
    "CREATE TABLE empty_t(id INTEGER PRIMARY KEY, y INTEGER)",
];

/// Statements naming parameters no caller binds.
const UNBOUND: &[&str] = &[
    "SELECT a, count(*), ?1 FROM t GROUP BY a ORDER BY a",
    "SELECT a FROM t GROUP BY a HAVING ?1 IS NULL ORDER BY a",
    "SELECT t.a, ?1 FROM t JOIN u ON t.a = u.a",
    "SELECT t.a, u.a FROM t LEFT JOIN u ON u.a = ?1 ORDER BY t.a",
    "SELECT a, sum(a) OVER (), ?1 FROM t ORDER BY a",
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
     WHERE x < 3 AND ?1 IS NULL) SELECT count(*) FROM c",
    "SELECT ?1 IS NULL FROM (SELECT 1)",
    "SELECT x IS NULL, typeof(x) FROM (SELECT ?1 AS x)",
    "SELECT key, ?1 FROM json_each('[1,2]') ORDER BY key",
    "SELECT key FROM json_each('[1,2]') WHERE ?1 IS NULL ORDER BY key",
    "SELECT count(*) FROM json_each(?1)",
    "SELECT a, :name, ?3, @other FROM t, json_each('[1]') ORDER BY a",
    "SELECT count(*), max(?2) FROM t JOIN u ON t.a = u.a",
    "SELECT t.a, (SELECT count(*) FROM u WHERE u.a = t.a AND ?1 IS NOT NULL) \
     FROM t JOIN u ON t.a = u.a",
    "SELECT 1 LIMIT ?",
    "SELECT COUNT(*) FROM empty_t AS a LEFT JOIN empty_t AS b ON a.id = b.id LIMIT ?",
];

/// Stock outcomes pinned for a few statements, so a comparison in which both
/// engines fail the same way cannot pass.
const PINNED: &[(&str, &str)] = &[
    (
        "SELECT a, count(*), ?1 FROM t GROUP BY a ORDER BY a",
        "1|1|NULL; 2|1|NULL",
    ),
    (
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
         WHERE x < 3 AND ?1 IS NULL) SELECT count(*) FROM c",
        "3",
    ),
    ("SELECT 1 LIMIT ?", "error: datatype mismatch"),
];

/// Statements that read slot 2, run with one explicit bind. With a full list,
/// the correlated subquery shows that a nested statement still reads the
/// caller's binds. A path that dropped them would read NULL there and count 0.
const SHORT_LIST: &[&str] = &[
    "SELECT a, count(*), ?2 FROM t GROUP BY a ORDER BY a",
    "SELECT t.a, ?2 FROM t JOIN u ON t.a = u.a",
    "SELECT t.a, (SELECT count(*) FROM u WHERE u.a = t.a AND ?2 IS NOT NULL) \
     FROM t JOIN u ON t.a = u.a",
    "SELECT a, sum(a) OVER (), ?2 FROM t ORDER BY a",
    "SELECT key, ?2 FROM json_each('[1,2]') ORDER BY key",
    "SELECT ?2 IS NULL FROM (SELECT 1)",
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c \
     WHERE x < ?2) SELECT count(*) FROM c",
];

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_message(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

fn stock_connection() -> rusqlite::Connection {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        conn.execute_batch(sql).unwrap();
    }
    conn
}

/// Stock's outcome with `binds` bound to slots 1.. and every other slot left
/// unbound.
fn stock_outcome(conn: &rusqlite::Connection, sql: &str, binds: &[i64]) -> String {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("error: {}", stock_message(&error)),
    };
    for (slot, value) in binds.iter().enumerate() {
        statement.raw_bind_parameter(slot + 1, value).unwrap();
    }
    let columns = statement.column_count();
    let mut cursor = statement.raw_query();
    let mut rows = Vec::new();
    loop {
        match cursor.next() {
            Ok(Some(row)) => rows.push(
                (0..columns)
                    .map(|index| render_stock(row.get::<_, rusqlite::types::Value>(index).unwrap()))
                    .collect::<Vec<_>>()
                    .join("|"),
            ),
            Ok(None) => return rows.join("; "),
            Err(error) => return format!("error: {}", stock_message(&error)),
        }
    }
}

fn render_rows(rows: &[fsqlite::Row]) -> String {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(render_fsqlite)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join("; ")
}

fn render_outcome(result: Result<Vec<fsqlite::Row>, FrankenError>) -> String {
    match result {
        Ok(rows) => render_rows(&rows),
        Err(error) => format!("error: {error}"),
    }
}

async fn fsqlite_connection(path: &str) -> Connection {
    let conn = Connection::open(path).await.unwrap();
    for sql in SETUP {
        conn.execute(sql).await.unwrap();
    }
    conn
}

fn fsqlite_databases() -> (tempfile::TempDir, Vec<String>) {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bd_d8ftu.db");
    (
        dir,
        vec![":memory:".to_owned(), file.to_string_lossy().into_owned()],
    )
}

#[test]
fn unbound_parameters_read_null_on_every_path() {
    asupersync::test_utils::run_test(|| async {
        let stock = stock_connection();
        for (sql, expected) in PINNED {
            assert_eq!(
                &stock_outcome(&stock, sql, &[]),
                expected,
                "stock SQLite 3.54.1 outcome moved for `{sql}`"
            );
        }
        let (_dir, paths) = fsqlite_databases();
        let mut mismatches = Vec::new();
        for path in &paths {
            let conn = fsqlite_connection(path).await;
            for sql in UNBOUND {
                let expected = stock_outcome(&stock, sql, &[]);
                let actual = render_outcome(conn.query(sql).await);
                if actual != expected {
                    mismatches.push(format!(
                        "{path} `{sql}`\n  stock:   {expected}\n  fsqlite: {actual}"
                    ));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "unbound parameters diverge from stock:\n{}",
            mismatches.join("\n")
        );
    });
}

#[test]
fn explicit_bind_lists_are_still_checked_and_read() {
    asupersync::test_utils::run_test(|| async {
        let stock = stock_connection();
        let (_dir, paths) = fsqlite_databases();
        for path in &paths {
            let conn = fsqlite_connection(path).await;
            for sql in SHORT_LIST {
                // One bind for a statement that reads slot 2: the list is
                // explicit, so the missing slot is an error, not NULL.
                let error = conn
                    .query_with_params(sql, &[SqliteValue::Integer(7)])
                    .await
                    .expect_err("a too-short explicit bind list must be refused");
                assert!(
                    matches!(
                        &error,
                        FrankenError::OutOfRange { what, value }
                            if what == "bind parameter index" && value == "2"
                    ),
                    "{path} `{sql}`: expected bind parameter index 2 out of range, got {error}"
                );
                // A full list is read, as stock reads it.
                let bound = render_outcome(
                    conn.query_with_params(
                        sql,
                        &[SqliteValue::Integer(7), SqliteValue::Integer(8)],
                    )
                    .await,
                );
                assert_eq!(
                    bound,
                    stock_outcome(&stock, sql, &[7, 8]),
                    "{path} `{sql}` with binds 7, 8"
                );
            }
        }
    });
}
