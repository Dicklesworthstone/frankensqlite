//! bd-gqh0s: a row-value comparison with a multi-column subquery reads that
//! subquery's ORDER BY / GROUP BY result references as stock reads them.
//!
//! The row-value lowering (fsqlite-ast `row_value.rs`) turns
//! `(x, y) = (SELECT a, b ...)` into one scalar subquery per column, each a
//! copy of the subquery cut down to one result column. The copies kept the
//! original ORDER BY and GROUP BY, which stock resolves against the WHOLE
//! result list (`resolveOrderGroupBy`): an ordinal (`ORDER BY 2`, `+(+2)`,
//! `-(-2)`, `2 COLLATE nocase`) or, in ORDER BY, a bare name equal to an AS
//! alias, which comes before any source column. In a one-column copy
//! `ORDER BY 2` was "1st ORDER BY term out of range - should be between 1 and
//! 1", an alias was "no such column", and an alias that is also a source
//! column name (`SELECT a AS b, b AS a ... ORDER BY a`) silently sorted by
//! the source column.
//!
//! Every statement runs on bundled SQLite 3.54.1 and on fsqlite, on
//! `:memory:` and on a file, executed directly and prepared (DDL always
//! directly: fsqlite's `prepare` takes DML only). Each statement's outcome
//! (its rows, its `changes()` for DML, or its error text) and the final
//! contents of the listed queries must equal stock's. File-backed runs also
//! reopen the database and re-run the listed queries.
//!
//! Not covered here, filed apart: the split runs the subquery once per
//! column (bd-liseu: an aggregate beside a bare column, DISTINCT, a volatile
//! ORDER BY), and a subquery whose width its text does not give (bd-sxsf7).
//! A result alias inside a larger ORDER BY term, and a GROUP BY ordinal out
//! of range, keep fsqlite's answers (an error) where stock's differ.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_error(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

fn is_ddl(sql: &str) -> bool {
    let head = sql.trim_start().to_ascii_uppercase();
    head.starts_with("CREATE") || head.starts_with("ALTER") || head.starts_with("DROP")
}

/// `changes()` is a statement's own outcome only after INSERT, UPDATE or
/// DELETE, so it is recorded for DML only.
fn is_dml(sql: &str) -> bool {
    let head = sql.trim_start().to_ascii_uppercase();
    head.starts_with("INSERT") || head.starts_with("UPDATE") || head.starts_with("DELETE")
}

fn returns_rows(sql: &str) -> bool {
    let head = sql.trim_start().to_ascii_uppercase();
    sql.contains("RETURNING") || head.starts_with("SELECT") || head.starts_with("WITH")
}

/// What one statement did: its rows, in order, and `changes()`, or its error
/// text.
fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = (|| -> rusqlite::Result<String> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows: Vec<Vec<String>> = Vec::new();
        if returns_rows(sql) {
            let mut cursor = statement.query([])?;
            while let Some(row) = cursor.next()? {
                rows.push(
                    (0..columns)
                        .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                        .collect(),
                );
            }
        } else {
            statement.execute([])?;
        }
        drop(statement);
        if !is_dml(sql) {
            return Ok(format!("rows={rows:?}"));
        }
        let changes: i64 = conn.query_row("SELECT changes()", [], |row| row.get(0))?;
        Ok(format!("changes={changes} rows={rows:?}"))
    })();
    result.unwrap_or_else(|error| format!("error: {}", stock_error(&error)))
}

async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let rows_wanted = returns_rows(sql);
    let result: Result<Vec<Vec<String>>, String> = async {
        let rows = if prepared && !is_ddl(sql) {
            let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
            if rows_wanted {
                statement.query().await.map_err(|e| e.to_string())?
            } else {
                statement.execute().await.map_err(|e| e.to_string())?;
                Vec::new()
            }
        } else if rows_wanted {
            conn.query(sql).await.map_err(|e| e.to_string())?
        } else {
            conn.execute(sql).await.map_err(|e| e.to_string())?;
            Vec::new()
        };
        Ok(rows
            .iter()
            .map(|row| row.values().iter().map(render_fsqlite).collect())
            .collect())
    }
    .await;
    match result {
        Ok(rows) if !is_dml(sql) => format!("rows={rows:?}"),
        Ok(rows) => {
            let changes = conn
                .query("SELECT changes()")
                .await
                .expect("changes()")
                .first()
                .map(|row| render_fsqlite(&row.values()[0]))
                .unwrap_or_default();
            format!("changes={changes} rows={rows:?}")
        }
        Err(error) => format!("error: {error}"),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock verify `{sql}` prepares: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .unwrap_or_else(|e| panic!("stock verify `{sql}` runs: {e}"))
}

async fn fsqlite_rows(conn: &Connection, sql: &str, mode: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("{mode}: fsqlite verify `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect()
}

/// Stock's outcome of every step and the final result of every verify query.
struct StockRun {
    outcomes: Vec<String>,
}

impl StockRun {
    /// Stock's outcome of the step whose text contains `needle`.
    fn outcome_of(&self, steps: &[&str], needle: &str) -> &str {
        let index = steps
            .iter()
            .position(|sql| sql.contains(needle))
            .unwrap_or_else(|| panic!("no step contains `{needle}`"));
        &self.outcomes[index]
    }
}

/// Run the scenario on fsqlite in every mode and compare it with stock.
async fn assert_matches_stock(
    name: &str,
    setup: &[&str],
    steps: &[&str],
    verify: &[&str],
) -> StockRun {
    let stock_conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in setup {
        stock_conn
            .execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock setup `{sql}`: {e}"));
    }
    let outcomes: Vec<String> = steps
        .iter()
        .map(|sql| stock_outcome(&stock_conn, sql))
        .collect();
    let tables: Vec<Vec<Vec<String>>> = verify
        .iter()
        .map(|sql| stock_rows(&stock_conn, sql))
        .collect();
    for file_backed in [false, true] {
        for prepared in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = if file_backed {
                dir.path().join("bd_gqh0s.db").to_str().unwrap().to_owned()
            } else {
                ":memory:".to_owned()
            };
            let mode = format!("{name}: file_backed={file_backed} prepared={prepared}");
            let conn = Connection::open(&path).await.unwrap();
            for sql in setup {
                conn.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("{mode}: setup `{sql}`: {e}"));
            }
            for (sql, expected) in steps.iter().zip(&outcomes) {
                let got = fsqlite_outcome(&conn, sql, prepared).await;
                assert_eq!(&got, expected, "{mode}: `{sql}`");
            }
            for (sql, expected) in verify.iter().zip(&tables) {
                assert_eq!(
                    &fsqlite_rows(&conn, sql, &mode).await,
                    expected,
                    "{mode}: `{sql}`"
                );
            }
            if file_backed {
                conn.close().await.unwrap();
                let reopened = Connection::open(&path).await.unwrap();
                let mode = format!("{mode} reopened");
                for (sql, expected) in verify.iter().zip(&tables) {
                    assert_eq!(
                        &fsqlite_rows(&reopened, sql, &mode).await,
                        expected,
                        "{mode}: `{sql}`"
                    );
                }
                reopened.close().await.unwrap();
            }
        }
    }
    StockRun { outcomes }
}

const TABLE: &[&str] = &[
    "CREATE TABLE t(a, b)",
    "INSERT INTO t VALUES (1, 'z'), (2, 'y'), (3, 'x')",
];

const ONE: &str = r#"rows=[["1"]]"#;

/// Ordinals and aliases in the ORDER BY / GROUP BY of a row-value subquery,
/// on either side of `=`, `<=`, `IS` and a simple CASE, as a result column
/// over a FROM clause, correlated in WHERE, and inside a view.
#[test]
fn row_value_subquery_result_references_match_stock() {
    const STEPS: &[&str] = &[
        // Ordinals: plain, under signs, under COLLATE, with OFFSET.
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 2 LIMIT 1)",
        "SELECT (1, 'z') = (SELECT a, b FROM t ORDER BY +2 DESC LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY +(+2) LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY -(-2) LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 2 COLLATE nocase LIMIT 1)",
        "SELECT (2, 'y') = (SELECT a, b FROM t ORDER BY 2 LIMIT 1 OFFSET 1)",
        // GROUP BY ordinals, an ordinal naming an aggregate.
        "SELECT (3, 1) = (SELECT a, count(*) FROM t GROUP BY 1 ORDER BY 1 DESC LIMIT 1)",
        "SELECT ('x', 1) = (SELECT b, count(*) FROM t GROUP BY b ORDER BY 2, 1 LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t GROUP BY 1, 2 ORDER BY 2 LIMIT 1)",
        // Aliases come before source columns; ASCII case is ignored; the
        // first column with the alias wins.
        "SELECT (3, 'x') = (SELECT a AS b, b AS a FROM t ORDER BY a LIMIT 1)",
        "SELECT (SELECT a AS b, b AS a FROM t ORDER BY a LIMIT 1) = (3, 'x')",
        "SELECT (3, 'x') = (SELECT a AS p, b AS q FROM t ORDER BY Q COLLATE nocase LIMIT 1)",
        "SELECT (1, 'z') = (SELECT a AS k, b AS k FROM t ORDER BY k LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b AS a FROM t ORDER BY a LIMIT 1)",
        // The copy is the source column `a`, which the first column's alias
        // `a` must not capture.
        "SELECT ('x', 3) = (SELECT b AS a, a FROM t ORDER BY 2 DESC LIMIT 1)",
        // A constant copy orders and groups as a constant.
        "SELECT (1, 'x') = (SELECT 1, b FROM t ORDER BY 1, 2 LIMIT 1)",
        "SELECT (1, 3) = (SELECT 1, count(*) FROM t GROUP BY 1)",
        // Other comparison shapes.
        "SELECT o.a, (o.a, o.b) <= (SELECT a, b FROM t ORDER BY 2 LIMIT 1) FROM t AS o \
           ORDER BY 1",
        "SELECT (1, 'z') IS (SELECT a, b FROM t ORDER BY 2 DESC LIMIT 1)",
        "SELECT CASE (SELECT a, b FROM t ORDER BY 2 LIMIT 1) WHEN (3, 'x') THEN 'hit' \
           ELSE 'miss' END",
        "SELECT o.a FROM t AS o WHERE (o.a, o.b) = (SELECT a, b FROM t AS i WHERE i.a >= o.a \
           ORDER BY 2 LIMIT 1) ORDER BY 1",
        "SELECT o.a FROM t AS o WHERE (o.a, o.b) = (SELECT a AS p, b AS q FROM t AS i \
           WHERE i.a >= o.a ORDER BY q LIMIT 1) ORDER BY 1",
        "SELECT o.a FROM t AS o WHERE (o.b, o.a) = (SELECT b, a FROM t AS i WHERE i.a <= o.a \
           ORDER BY 2 DESC LIMIT 1) ORDER BY 1",
        "CREATE VIEW v AS SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 2 LIMIT 1) AS m",
        "SELECT m FROM v",
        // Controls: terms that name no result column stay errors or
        // constants, and IN was never split.
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 0 LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 3 LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY -2 LIMIT 1)",
        "SELECT (3, 'x') = (SELECT a, b FROM t ORDER BY 1 + 1 LIMIT 1)",
        "SELECT 2 IN (SELECT a FROM t ORDER BY 1), (2, 'y') IN (SELECT a, b FROM t ORDER BY 2)",
    ];
    const VERIFY: &[&str] = &["SELECT * FROM t ORDER BY a"];
    asupersync::test_utils::run_test(|| async {
        let stock = assert_matches_stock("queries", TABLE, STEPS, VERIFY).await;
        // Not vacuous: stock answers these, where a one-column copy errs or
        // sorts by the wrong column.
        for needle in [
            "ORDER BY 2 LIMIT 1)",
            "ORDER BY -(-2)",
            "GROUP BY 1 ORDER BY 1 DESC",
            "b AS a FROM t ORDER BY a LIMIT 1) = (3",
            "b AS a, a FROM t ORDER BY 2 DESC",
            "ORDER BY 1, 2 LIMIT 1",
        ] {
            assert_eq!(stock.outcome_of(STEPS, needle), ONE, "stock `{needle}`");
        }
        assert_eq!(
            stock.outcome_of(STEPS, "ORDER BY 3 LIMIT 1"),
            "error: 1st ORDER BY term out of range - should be between 1 and 2"
        );
    });
}

/// The same references in UPDATE and DELETE ... RETURNING.
#[test]
fn row_value_subquery_result_references_in_dml_match_stock() {
    const STEPS: &[&str] = &[
        "DELETE FROM t WHERE (a, b) = (SELECT a, b FROM t ORDER BY 2 LIMIT 1) RETURNING a",
        "UPDATE t SET b = 'U' WHERE (a, b) = (SELECT a AS p, b AS q FROM t ORDER BY q DESC \
           LIMIT 1)",
        "UPDATE t SET b = b || '!' WHERE (a, b) >= (SELECT a, b FROM t ORDER BY 1 DESC LIMIT 1)",
    ];
    const VERIFY: &[&str] = &["SELECT * FROM t ORDER BY a"];
    asupersync::test_utils::run_test(|| async {
        let stock = assert_matches_stock("dml", TABLE, STEPS, VERIFY).await;
        assert_eq!(
            stock.outcome_of(STEPS, "DELETE"),
            r#"changes=1 rows=[["3"]]"#
        );
    });
}
