//! bd-384q6: an IN, EXISTS or scalar subquery that names a parameter, run by
//! `query(sql)` with no bind list, reads the parameter as NULL, as stock does.
//!
//! The subquery rewrite skips a placeholder-bearing subquery when `params` is
//! `None` (frankensim-kl17o), because `prepare_parsed` rewrites with `None`
//! before any binds exist. An execution with no bind list passed `None` too,
//! so the subquery survived to codegen:
//! - an IN over a compound, VALUES or a FROM-less arm failed with "IN probe
//!   codegen invariant failed: unsupported probe source";
//! - `emit_exists_subquery` answered EXISTS from the first arm's FROM table
//!   alone. It read a FROM-less arm as true, ignored the WHERE of a FROM-less
//!   subquery, later compound arms, OFFSET and HAVING, and read a derived
//!   table or VALUES as false.
//!
//! Stock runs every statement through rusqlite's `raw_query`/`raw_execute`,
//! which step without binding, so its outcome is observed live. Three outcomes
//! are pinned so the comparison cannot pass vacuously. fsqlite runs each
//! statement through `query(sql)` on `:memory:` and on a file.
//!
//! Negative cases that a naive "fold every placeholder subquery as NULL" fix
//! fails: a statement prepared once and run with two different binds must read
//! each bind, and so must `query_with_params` after an unbound `query(sql)` of
//! the same text on the same connection. Folding at prepare time would bake
//! NULL into the compiled program.

use fsqlite::{Connection, FrankenError, SqliteValue};

const SETUP: &[&str] = &[
    "CREATE TABLE t(a INTEGER)",
    "INSERT INTO t VALUES (1), (2)",
    "CREATE TABLE u(b INTEGER)",
    "INSERT INTO u VALUES (5)",
    "CREATE VIEW v AS SELECT b FROM u",
];

/// Queries naming parameters no caller binds.
const UNBOUND: &[&str] = &[
    "SELECT a FROM t WHERE a IN (SELECT ?1 UNION SELECT 1) ORDER BY a",
    "SELECT a FROM t WHERE a IN (SELECT 1 UNION ALL SELECT ?1) ORDER BY a",
    "SELECT a FROM t WHERE a IN (SELECT ?1) ORDER BY a",
    "SELECT a FROM t WHERE a NOT IN (SELECT ?1 UNION SELECT 2) ORDER BY a",
    "SELECT a FROM t WHERE a NOT IN (SELECT ?1) ORDER BY a",
    "SELECT a FROM t WHERE a IN (VALUES (?1), (1)) ORDER BY a",
    "SELECT a FROM t WHERE a IN (SELECT ?1 INTERSECT SELECT 1) ORDER BY a",
    "SELECT a FROM t WHERE a IN (SELECT 1 EXCEPT SELECT ?1) ORDER BY a",
    "SELECT a, a IN (SELECT ?1 UNION SELECT 1) FROM t ORDER BY a",
    "SELECT ?1 IN (SELECT 1 UNION SELECT 2)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 WHERE ?1) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (SELECT ?1 WHERE 0) ORDER BY a",
    "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 WHERE ?1) ORDER BY a",
    "SELECT a, EXISTS (SELECT 1 WHERE ?1) FROM t ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (SELECT ?1 INTERSECT SELECT 1) ORDER BY a",
    "SELECT a FROM t WHERE NOT EXISTS (SELECT ?1 EXCEPT SELECT NULL) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (SELECT b FROM u WHERE b = ?1 UNION SELECT 1) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (SELECT b FROM u WHERE ?1 IS NULL EXCEPT SELECT 5) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS \
     (SELECT b FROM u WHERE ?1 IS NULL ORDER BY b LIMIT 1 OFFSET 1) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS \
     (SELECT b FROM u WHERE ?1 IS NULL GROUP BY b HAVING count(*) > 1) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) WHERE ?1 IS NULL) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS (VALUES (?1)) ORDER BY a",
    "SELECT (SELECT ?1 UNION SELECT 1 ORDER BY 1 LIMIT 1)",
    "SELECT a FROM t WHERE a = coalesce((SELECT ?1 INTERSECT SELECT 1), 2) ORDER BY a",
];

/// A write naming an unbound parameter, then the query that shows its effect.
/// Each runs on a fresh database.
const UNBOUND_WRITES: &[(&str, &str)] = &[
    (
        "DELETE FROM t WHERE a IN (SELECT ?1 UNION SELECT 1)",
        "SELECT a FROM t ORDER BY a",
    ),
    (
        "UPDATE t SET a = 9 WHERE a IN (SELECT ?1 UNION SELECT 2)",
        "SELECT a FROM t ORDER BY a",
    ),
    (
        "DELETE FROM t WHERE EXISTS (SELECT 1 WHERE ?1)",
        "SELECT a FROM t ORDER BY a",
    ),
];

/// Stock outcomes pinned for a few statements.
const PINNED: &[(&str, &str)] = &[
    (
        "SELECT a FROM t WHERE a IN (SELECT ?1 UNION SELECT 1) ORDER BY a",
        "1",
    ),
    (
        "SELECT a FROM t WHERE EXISTS (SELECT 1 WHERE ?1) ORDER BY a",
        "",
    ),
    (
        "SELECT a FROM t WHERE NOT EXISTS (SELECT 1 WHERE ?1) ORDER BY a",
        "1; 2",
    ),
];

/// Each statement reads `?1`, and the two binds give different answers.
const REBOUND: &[(&str, i64, i64)] = &[
    (
        "SELECT a FROM t WHERE a IN (SELECT ?1 UNION SELECT 1) ORDER BY a",
        2,
        9,
    ),
    (
        "SELECT a FROM t WHERE EXISTS (SELECT 1 WHERE ?1) ORDER BY a",
        1,
        0,
    ),
    (
        "SELECT a FROM t WHERE EXISTS (SELECT b FROM u WHERE b = ?1 UNION SELECT 7 WHERE 0) \
         ORDER BY a",
        5,
        6,
    ),
    (
        "SELECT a, (SELECT ?1 UNION SELECT 0 ORDER BY 1 DESC LIMIT 1) FROM t ORDER BY a",
        3,
        -3,
    ),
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

/// Stock runs `write` with nothing bound, then `check`.
fn stock_write_outcome(write: &str, check: &str) -> String {
    let conn = stock_connection();
    let written = match conn.prepare(write) {
        Ok(mut statement) => statement.raw_execute().map(|_| ()),
        Err(error) => Err(error),
    };
    match written {
        Ok(()) => stock_outcome(&conn, check, &[]),
        Err(error) => format!("error: {}", stock_message(&error)),
    }
}

fn render_outcome(result: Result<Vec<fsqlite::Row>, FrankenError>) -> String {
    match result {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(render_fsqlite)
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join("; "),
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

#[test]
fn unbound_placeholder_subqueries_read_null() {
    asupersync::test_utils::run_test(|| async {
        let stock = stock_connection();
        for (sql, expected) in PINNED {
            assert_eq!(
                &stock_outcome(&stock, sql, &[]),
                expected,
                "stock SQLite 3.54.1 outcome moved for `{sql}`"
            );
        }
        let dir = tempfile::tempdir().unwrap();
        let paths = [
            ":memory:".to_owned(),
            dir.path()
                .join("bd_384q6.db")
                .to_string_lossy()
                .into_owned(),
        ];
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
        for (write, check) in UNBOUND_WRITES {
            let expected = stock_write_outcome(write, check);
            let conn = fsqlite_connection(":memory:").await;
            let actual = match conn.execute(write).await {
                Ok(_) => render_outcome(conn.query(check).await),
                Err(error) => format!("error: {error}"),
            };
            if actual != expected {
                mismatches.push(format!(
                    "`{write}` then `{check}`\n  stock:   {expected}\n  fsqlite: {actual}"
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "unbound placeholder subqueries diverge from stock:\n{}",
            mismatches.join("\n")
        );
    });
}

/// Statements whose uncorrelated subquery reads a table and names no
/// parameter.
const REREAD: &[&str] = &[
    "SELECT a FROM t WHERE a = (SELECT max(a) FROM t)",
    "SELECT (SELECT max(a) FROM t)",
    "SELECT a, (SELECT count(*) FROM t) FROM t ORDER BY a DESC LIMIT 1",
    "SELECT a FROM t WHERE a IN (SELECT b FROM u) ORDER BY a",
    "SELECT a FROM t WHERE a > 4 AND EXISTS (SELECT 1 FROM u WHERE b = 2) ORDER BY a",
    "SELECT count(*) FROM t HAVING count(*) = (SELECT count(*) FROM u) + 1",
    "SELECT a FROM t ORDER BY a LIMIT (SELECT count(*) FROM u)",
    // A subquery holding one the compiled program cannot answer: a view, a
    // grouped EXISTS, one that reads the subquery around it.
    "SELECT count(*) FROM t WHERE a IN (SELECT a FROM t WHERE a IN (SELECT b FROM v))",
    "SELECT count(*) FILTER (WHERE a IN (SELECT a FROM t WHERE a IN (SELECT b FROM v))) FROM t",
    "SELECT a FROM t WHERE EXISTS \
     (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM t GROUP BY a HAVING a > 4)) ORDER BY a",
    "SELECT a FROM t WHERE EXISTS \
     (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM t AS t2 WHERE t2.a = u.b AND t2.a <> 1)) \
     ORDER BY a",
    "SELECT a FROM t WHERE a IN \
     (SELECT a FROM t AS t2 WHERE EXISTS (SELECT 1 FROM u WHERE u.b = t2.a AND u.b <> 1)) \
     ORDER BY a",
];

/// A statement prepared once reads its subqueries again on every run: a value
/// folded while preparing would outlive the change to the table it came from.
#[test]
fn prepared_subqueries_read_each_execution_data() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reread.db").to_string_lossy().into_owned();
        for path in [":memory:".to_owned(), path] {
            let stock = stock_connection();
            let conn = fsqlite_connection(&path).await;
            let mut prepared = Vec::new();
            for sql in REREAD {
                prepared.push((sql, conn.prepare(sql).await.unwrap()));
            }
            let mut last = vec![String::new(); REREAD.len()];
            for write in ["", "INSERT INTO t VALUES (5)", "INSERT INTO u VALUES (2)"] {
                if !write.is_empty() {
                    stock.execute_batch(write).unwrap();
                    conn.execute(write).await.unwrap();
                }
                for ((sql, statement), last) in prepared.iter().zip(&mut last) {
                    let expected = stock_outcome(&stock, sql, &[]);
                    assert_eq!(
                        render_outcome(statement.query().await),
                        expected,
                        "{path} prepared `{sql}` after `{write}`"
                    );
                    *last = expected;
                }
            }
            // Every answer moved, so none of them could be the first one kept.
            let fresh = stock_connection();
            for (sql, last) in REREAD.iter().zip(&last) {
                assert_ne!(&stock_outcome(&fresh, sql, &[]), last, "`{sql}`");
            }
        }
    });
}

#[test]
fn bound_placeholder_subqueries_read_each_execution_binds() {
    asupersync::test_utils::run_test(|| async {
        let stock = stock_connection();
        let conn = fsqlite_connection(":memory:").await;
        for &(sql, first, second) in REBOUND {
            let expected_first = stock_outcome(&stock, sql, &[first]);
            let expected_second = stock_outcome(&stock, sql, &[second]);
            assert_ne!(
                expected_first, expected_second,
                "`{sql}`: the two binds must give different stock answers"
            );
            // One prepared statement, two executions: nothing read at prepare
            // time may stand in for either bind.
            let prepared = conn.prepare(sql).await.unwrap();
            for (bind, expected) in [(first, &expected_first), (second, &expected_second)] {
                let actual = render_outcome(
                    prepared
                        .query_with_params(&[SqliteValue::Integer(bind)])
                        .await,
                );
                assert_eq!(&actual, expected, "prepared `{sql}` with ?1 = {bind}");
            }
            // An unbound run of the same text first, then bound runs: the
            // NULL fold must not be reused for a bound execution.
            assert_eq!(
                render_outcome(conn.query(sql).await),
                stock_outcome(&stock, sql, &[]),
                "unbound `{sql}`"
            );
            for (bind, expected) in [(first, &expected_first), (second, &expected_second)] {
                let actual = render_outcome(
                    conn.query_with_params(sql, &[SqliteValue::Integer(bind)])
                        .await,
                );
                assert_eq!(&actual, expected, "`{sql}` with ?1 = {bind}");
            }
        }
    });
}
