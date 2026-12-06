#![recursion_limit = "512"]

//! bd-pgqsk M6: truth-context `AND` folds. In a FILTER position (WHERE / HAVING
//! / JOIN-ON) a `<never-true-const> AND E` conjunction is never TRUE, so the row
//! is filtered and E — even an erroring uncorrelated subquery — is never
//! evaluated, matching stock. Frank previously folded only the integer literal
//! `0`, so `0.0`/`NULL`/`FALSE`/`+0`/falsy-text still eagerly materialized E and
//! surfaced its error; aggregate/GROUP BY shapes were excluded entirely.
//!
//! rusqlite's bundled SQLite (3.54.1) is the oracle. `E` is
//! `(SELECT 1 FROM json_each('bare'))`, which errors when evaluated.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank error on `{sql}`: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

fn tag_r(v: rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(x) => x.to_string(),
        rusqlite::types::Value::Real(x) => format!("{x}"),
        rusqlite::types::Value::Text(t) => format!("'{t}'"),
        rusqlite::types::Value::Blob(b) => {
            format!(
                "X'{}'",
                b.iter().map(|x| format!("{x:02X}")).collect::<String>()
            )
        }
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    sqlite_outcome(conn, sql).unwrap_or_else(|e| panic!("sqlite error on `{sql}`: {e}"))
}

/// Stock's own message: rusqlite's Display appends " in <sql> at offset N" to a
/// prepare error that carries an offset.
fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

/// The rows stock returns for `sql`, or its error message (from prepare or step).
fn sqlite_outcome(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_error_message)?;
    let n = stmt.column_count();
    stmt.query_map([], |row| Ok((0..n).map(|i| tag_r(row.get_unwrap(i))).collect()))
        .map_err(stock_error_message)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(stock_error_message)
}

/// The rows fsqlite returns for `sql`, or its error text.
async fn frank_outcome(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|r| r.values().iter().map(tag_f).collect())
                .collect()
        })
        .map_err(|e| e.to_string())
}

/// fsqlite returns stock's rows, or fails where stock fails with stock's message.
fn assert_outcomes_agree(
    sql: &str,
    frank: &Result<Vec<Vec<String>>, String>,
    stock: &Result<Vec<Vec<String>>, String>,
) {
    match (frank, stock) {
        (Ok(f), Ok(s)) => assert_eq!(f, s, "rows differ from stock on `{sql}`"),
        (Err(f), Err(s)) => assert!(
            f.contains(s.as_str()),
            "`{sql}`: fsqlite error `{f}` lacks stock's `{s}`"
        ),
        _ => panic!("`{sql}`: fsqlite {frank:?}, stock {stock:?}"),
    }
}

async fn assert_agree(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    let fr = frank_rows(f, sql).await;
    let rr = sqlite_rows(r, sql);
    assert_eq!(fr, rr, "oracle mismatch on `{sql}`");
}

async fn setup_f() -> Connection {
    let f = Connection::open(":memory:").await.unwrap();
    f.execute("CREATE TABLE t(a INTEGER)").await.unwrap();
    f.execute("INSERT INTO t VALUES (1),(2),(3)").await.unwrap();
    f
}

fn setup_r() -> rusqlite::Connection {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    r.execute_batch("CREATE TABLE t(a INTEGER); INSERT INTO t VALUES (1),(2),(3);")
        .unwrap();
    r
}

#[test]
fn bd_pgqsk_m6_where_never_true_and_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let f = setup_f().await;
        let r = setup_r();
        const E: &str = "(SELECT 1 FROM json_each('bare'))";
        for lhs in ["0", "0.0", "NULL", "FALSE", "+0", "'0'", "'x'", "''"] {
            // Plain scan.
            assert_agree(
                &f,
                &r,
                &format!("SELECT a FROM t WHERE {lhs} AND {E} ORDER BY a"),
            )
            .await;
            // Aggregate (was excluded from the short-circuit routing).
            assert_agree(
                &f,
                &r,
                &format!("SELECT count(*) FROM t WHERE {lhs} AND {E}"),
            )
            .await;
            // Nested under OR — the dead AND branch is still folded.
            assert_agree(
                &f,
                &r,
                &format!("SELECT count(*) FROM t WHERE ({lhs} AND {E}) OR a = 2"),
            )
            .await;
        }
        // A truthy constant still evaluates E (both engines error) — no over-fold.
        assert!(
            f.query(&format!("SELECT count(*) FROM t WHERE 1 AND {E}"))
                .await
                .is_err(),
            "a truthy LHS must NOT short-circuit E"
        );
    });
}

#[test]
fn bd_kcvra_never_true_and_does_not_swallow_prepare_errors() {
    // bd-kcvra regression: the M6 fold must not drop a `<never-true> AND E` dead
    // branch BEFORE name/aggregate resolution. Stock folds ONLY literal integer 0
    // pre-resolution; every other never-true constant resolves the dead branch
    // first and raises `no such column` / `misuse of aggregate` (verified vs
    // sqlite3 3.46.1). Frank previously folded all of them, silently swallowing
    // those prepare-time errors.
    asupersync::test_utils::run_test(|| async {
        let f = setup_f().await;
        for lhs in ["NULL", "0.0", "FALSE", "'x'", "''", "+0"] {
            assert!(
                f.query(&format!("SELECT 1 FROM t WHERE {lhs} AND nosuchcol"))
                    .await
                    .is_err(),
                "`{lhs} AND nosuchcol` must raise no-such-column, not silently fold"
            );
            assert!(
                f.query(&format!("SELECT 1 FROM t WHERE {lhs} AND max(a)"))
                    .await
                    .is_err(),
                "`{lhs} AND max(a)` must raise misuse-of-aggregate, not silently fold"
            );
        }
        // Control: literal integer 0 IS stock's one pre-resolution fold, so the
        // dead branch is never resolved and no error is raised (empty result).
        assert!(
            f.query("SELECT 1 FROM t WHERE 0 AND nosuchcol")
                .await
                .is_ok(),
            "`0 AND nosuchcol` must fold silently (stock-correct)"
        );
        // bd-ihfr0: but only when neither operand calls a function (EP_HasFunc in
        // sqlite3ExprAnd). The bundled SQLite 3.54.1 resolves `0 AND max(a)` and
        // raises; the 3.46.1 shell this control was first written against folded it.
        let r = setup_r();
        let sql = "SELECT 1 FROM t WHERE 0 AND max(a)";
        let stock = sqlite_outcome(&r, sql);
        assert_eq!(
            stock,
            Err("misuse of aggregate function max()".to_owned()),
            "the bundled SQLite resolves `0 AND max(a)`"
        );
        assert_outcomes_agree(sql, &frank_outcome(&f, sql).await, &stock);
    });
}

#[test]
fn bd_pgqsk_m6_having_never_true_and_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let f = setup_f().await;
        let r = setup_r();
        const E: &str = "(SELECT 1 FROM json_each('bare'))";
        for lhs in ["0", "0.0", "NULL", "FALSE"] {
            assert_agree(
                &f,
                &r,
                &format!("SELECT count(*) FROM t HAVING {lhs} AND {E}"),
            )
            .await;
            assert_agree(
                &f,
                &r,
                &format!("SELECT a, count(*) FROM t GROUP BY a HAVING {lhs} AND {E} ORDER BY a"),
            )
            .await;
        }
    });
}

#[test]
fn bd_pgqsk_m6_join_on_never_true_and_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let f = setup_f().await;
        f.execute("CREATE TABLE u(b INTEGER)").await.unwrap();
        f.execute("INSERT INTO u VALUES (1),(2)").await.unwrap();
        let r = setup_r();
        r.execute_batch("CREATE TABLE u(b INTEGER); INSERT INTO u VALUES (1),(2);")
            .unwrap();
        const E: &str = "(SELECT 1 FROM json_each('bare'))";
        assert_agree(
            &f,
            &r,
            &format!("SELECT count(*) FROM t JOIN u ON (NULL AND {E}) OR t.a = u.b"),
        )
        .await;
    });
}

/// bd-ihfr0 fixture: empty `t` and `u`, `h` with rows whose `b` is not JSON, and
/// `big`, whose `sum(b)` overflows for `a = 1`.
const IHFR0_DDL: &[&str] = &[
    "CREATE TABLE t(a)",
    "CREATE TABLE u(b)",
    "CREATE TABLE h(a, b)",
    "INSERT INTO h VALUES (1, 'x'), (2, 'x'), (2, 'y'), (3, '{\"a\":1}')",
    "CREATE TABLE big(a, b)",
    "INSERT INTO big VALUES (1, 9223372036854775807), (1, 1), (2, 5)",
];

/// Queries with a `0 AND E` whose `E` calls a function. Stock's parser folds an
/// AND to the integer 0 only when neither operand calls one (sqlite3ExprAnd,
/// EP_HasFunc), so stock resolves `E` (and reports its misuse, unknown function,
/// argument count or unknown column), counts its aggregates (and steps them for
/// every group), and only when it codes the AND reduces it to the 0
/// (sqlite3ExprSimplifiedAndOr), so the rest of `E` never runs.
const IHFR0_QUERIES: &[&str] = &[
    // Resolution errors in `E`.
    "SELECT count(*) FROM h WHERE 0 AND count(*)",
    "SELECT count(*) FROM h WHERE count(*) AND 0",
    "SELECT a FROM h WHERE 0 AND (0 AND max(a))",
    "SELECT a FROM h WHERE 0 AND row_number() OVER ()",
    "SELECT a FROM h GROUP BY a HAVING 0 AND sum(sum(a))",
    "SELECT a FROM h GROUP BY 0 AND count(*)",
    "SELECT a FROM h WHERE 0 AND nosuchfunc(1)",
    "SELECT a FROM h WHERE 0 AND abs()",
    "SELECT a FROM h WHERE 0 AND abs(nosuchcol)",
    "SELECT a FROM h WHERE 0 AND nosuchcol LIKE 'x'",
    "SELECT a FROM h WHERE 0 AND nosuchcol -> '$.a'",
    "SELECT 0 AND abs(nosuchcol)",
    "SELECT a FROM h WHERE 0 AND count(*) AND (SELECT 1)",
    "SELECT CASE WHEN abs(nosuchcol) AND 0 THEN 1 ELSE 2 END FROM h",
    // An aggregate in `E` is still stepped for every group.
    "SELECT a FROM h GROUP BY a HAVING 0 AND sum(json_extract(b,'$.a'))",
    "SELECT a FROM big GROUP BY a HAVING 0 AND sum(b)",
    "SELECT count(*) FROM big HAVING 0 AND sum(b)",
    "SELECT count(*) HAVING 0 AND sum(json_extract('x','$.a'))",
    // A value: not an ORDER BY / GROUP BY ordinal, and still an aggregate.
    "SELECT a FROM h ORDER BY 0 AND abs(a), a DESC",
    "SELECT count(*) FROM h GROUP BY 0 AND abs(a)",
    "SELECT 0 AND count(*) FROM h",
    "SELECT 0 AND max(a) FROM h",
    "SELECT max(a), 0 AND count(*) FROM h",
    // An inner `0 AND nosuchcol` the parser folded names no column.
    "SELECT a FROM h ORDER BY 0 AND nosuchcol AND abs(a), a DESC",
    "SELECT 0 AND nosuchcol AND abs(1)",
    "SELECT abs(1) AND (0 AND nosuchcol)",
    "SELECT CASE WHEN (0 AND nosuchcol) AND abs(1) THEN 1 ELSE 2 END",
    "SELECT a FROM h WHERE (0 AND nosuchcol) AND abs(a)",
    "SELECT a, 0 AND row_number() OVER () FROM h ORDER BY a",
    "SELECT CASE WHEN abs(a) AND 0 THEN 1 ELSE 2 END FROM h",
    // A subquery the coded 0 drops never runs.
    "SELECT a FROM h WHERE 0 AND abs(1) AND (SELECT json_extract('x','$'))",
    "SELECT a FROM h WHERE 0 AND abs(a) AND (SELECT json_extract('x','$'))",
    "SELECT 1 WHERE 0 AND abs(1) AND (SELECT json_extract('x','$'))",
    "SELECT a FROM h GROUP BY a HAVING 0 AND abs(1) AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h HAVING 0 AND abs(1) AND (SELECT json_extract('x','$'))",
    "SELECT h.a FROM h JOIN h AS g ON 0 AND abs(g.a) AND (SELECT json_extract('x','$'))",
    "SELECT h.a FROM h JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND g.a IN (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND EXISTS (SELECT json_extract('x','$'))",
    "SELECT h.a FROM h JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract(g.b,'$'))",
    "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract(g.b,'$'))",
    // An outer join's ON keeps every operand, so the jump on 0 or FALSE leaves
    // before the subquery after it runs.
    "SELECT h.a, g.a FROM h LEFT JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND FALSE AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract(g.b,'$'))",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND 0 AND EXISTS (SELECT json_extract('x','$'))",
    "SELECT 0 AND abs(1) AND (SELECT json_extract('x','$'))",
    "SELECT a, 0 AND abs(a) AND (SELECT json_extract('x','$')) FROM h",
    // Controls: the parser's own fold, ordinals, and a subquery that is reached.
    "SELECT a FROM h WHERE 0 AND nosuchcol",
    "SELECT a FROM h WHERE 0 AND (SELECT count(*) FROM h)",
    "SELECT a FROM h GROUP BY a HAVING 0 AND (SELECT json_extract(h.b,'$.a'))",
    "SELECT a FROM h ORDER BY 0",
    "SELECT a FROM h GROUP BY 0",
    "SELECT a FROM h WHERE (0 AND abs(a)) OR (SELECT json_extract('x','$'))",
    "SELECT a FROM h WHERE 1 AND abs(a) AND (SELECT json_extract('x','$'))",
    "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND (SELECT json_extract(g.b,'$'))",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND (SELECT json_extract(g.b,'$'))",
    // An outer join's ON terms are coded in two passes, those without a correlated
    // subquery first: an uncorrelated subquery before FALSE runs and raises, a
    // correlated one never runs. An inner join's ON drops either beside FALSE.
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract('x','$')) AND FALSE",
    "SELECT count(*) FROM h JOIN h AS g ON (SELECT json_extract('x','$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(h.b,'$')) AND NULL",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a < 0 AND (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON NOT (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a = (SELECT json_extract(g.b,'$')) AND 0.0",
    "SELECT count(*) FROM h RIGHT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h FULL JOIN h AS g ON (SELECT json_extract(h.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND (SELECT json_extract('x','$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND json_extract(g.b,'$') AND FALSE",
    // A top-level `x IN (SELECT ...)` term is not marked by its own SELECT, so it
    // runs before FALSE; NOT IN, an IN list, an IN under OR, and an IN whose SELECT
    // nests a correlated subquery are marked.
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON 5 IN (SELECT json_extract(g.b,'$')) AND NULL",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a NOT IN (SELECT json_extract(g.b,'$')) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN ((SELECT json_extract(g.b,'$')), 7) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (g.a IN (SELECT json_extract(g.b,'$')) OR g.a IS NULL) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT s.x FROM (SELECT 'x' AS x) AS s WHERE (SELECT json_extract(s.x,'$'))) AND FALSE",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT s.x FROM (SELECT 'x' AS x) AS s WHERE (SELECT json_extract('x','$'))) AND FALSE",
    // Below the split, `X AND Y` codes `Y` first when only `X` holds a subquery.
    "SELECT count(*) FROM h LEFT JOIN h AS g ON ((SELECT json_extract('x','$')) AND FALSE) OR g.a = 1",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a = 1 OR ((SELECT json_extract(g.b,'$')) AND FALSE)",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON ((SELECT json_extract('x','$')) AND (SELECT 0)) OR g.a = 1",
    // A term stock never reaches is still resolved.
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE AND nosuchcol",
    "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE AND (SELECT nosuchcol)",
];

/// Stock's answers for some of [`IHFR0_QUERIES`] (rows joined by `~`, columns by
/// `|`), so the fixture provably reaches each kind of shape.
const IHFR0_PINS: &[(&str, &str)] = &[
    (
        "SELECT count(*) FROM h WHERE 0 AND count(*)",
        "ERR misuse of aggregate: count()",
    ),
    ("SELECT a FROM h WHERE 0 AND abs()", "ERR wrong number of arguments to function abs()"),
    ("SELECT a FROM big GROUP BY a HAVING 0 AND sum(b)", "ERR integer overflow"),
    ("SELECT a FROM h ORDER BY 0 AND abs(a), a DESC", "3~2~2~1"),
    ("SELECT 0 AND count(*) FROM h", "0"),
    (
        "SELECT a FROM h WHERE 0 AND abs(1) AND (SELECT json_extract('x','$'))",
        "",
    ),
    ("SELECT a FROM h WHERE 0 AND nosuchcol", ""),
    (
        "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract(g.b,'$'))",
        "0",
    ),
    (
        "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND 0 AND g.a IN (SELECT json_extract('x','$'))",
        "0",
    ),
    (
        "SELECT count(*) FROM h JOIN h AS g ON abs(g.a) AND (SELECT json_extract(g.b,'$'))",
        "ERR malformed JSON",
    ),
    (
        "SELECT a FROM h WHERE (0 AND abs(a)) OR (SELECT json_extract('x','$'))",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND 0 AND (SELECT json_extract(g.b,'$'))",
        "4",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON abs(g.a) AND (SELECT json_extract(g.b,'$'))",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract('x','$')) AND FALSE",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h JOIN h AS g ON (SELECT json_extract('x','$')) AND FALSE",
        "0",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE",
        "4",
    ),
    (
        "SELECT count(*) FROM h FULL JOIN h AS g ON (SELECT json_extract(h.b,'$')) AND FALSE",
        "8",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND (SELECT json_extract('x','$')) AND FALSE",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT json_extract(g.b,'$')) AND FALSE",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a NOT IN (SELECT json_extract(g.b,'$')) AND FALSE",
        "4",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT s.x FROM (SELECT 'x' AS x) AS s WHERE (SELECT json_extract(s.x,'$'))) AND FALSE",
        "4",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT s.x FROM (SELECT 'x' AS x) AS s WHERE (SELECT json_extract('x','$'))) AND FALSE",
        "ERR malformed JSON",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON ((SELECT json_extract('x','$')) AND FALSE) OR g.a = 1",
        "4",
    ),
    (
        "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND FALSE AND nosuchcol",
        "ERR no such column: nosuchcol",
    ),
];

/// DML whose WHERE or source SELECT holds such a `0 AND E`; both tables are
/// compared after each statement.
const IHFR0_DML: &[&str] = &[
    "UPDATE t SET a = 1 WHERE 0 AND count(*)",
    "DELETE FROM t WHERE 0 AND count(*)",
    "INSERT INTO t SELECT a FROM h WHERE 0 AND abs(a) AND (SELECT json_extract('x','$'))",
    "UPDATE h SET b = 'z' WHERE 0 AND abs(a) AND (SELECT json_extract('x','$'))",
    "DELETE FROM h WHERE 0 AND abs(a) AND (SELECT json_extract('x','$'))",
];

fn render(outcome: &Result<Vec<Vec<String>>, String>) -> String {
    match outcome {
        Ok(rows) => rows
            .iter()
            .map(|row| row.join("|"))
            .collect::<Vec<_>>()
            .join("~"),
        Err(e) => format!("ERR {e}"),
    }
}

async fn ihfr0_pair(dir: Option<&tempfile::TempDir>) -> (Connection, rusqlite::Connection) {
    let (f, r) = match dir {
        Some(dir) => (
            Connection::open(dir.path().join("f.db").to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
        ),
        None => (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        ),
    };
    for stmt in IHFR0_DDL {
        f.execute(stmt).await.unwrap();
        r.execute_batch(stmt).unwrap();
    }
    (f, r)
}

#[test]
fn bd_ihfr0_zero_and_with_a_call_is_resolved_then_coded_as_zero() {
    asupersync::test_utils::run_test(|| async {
        for (pinned, _) in IHFR0_PINS {
            assert!(IHFR0_QUERIES.contains(pinned), "pin `{pinned}` is not run");
        }
        for file_backed in [false, true] {
            let mode = if file_backed { "file" } else { "memory" };
            for sql in IHFR0_QUERIES {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) = ihfr0_pair(file_backed.then_some(&dir)).await;
                let stock = sqlite_outcome(&r, sql);
                if let Some((_, pin)) = IHFR0_PINS.iter().find(|(pinned, _)| pinned == sql) {
                    assert_eq!(render(&stock), *pin, "stock's answer to `{sql}` moved");
                }
                let label = format!("[{mode}] {sql}");
                assert_outcomes_agree(&label, &frank_outcome(&f, sql).await, &stock);
            }
            for sql in IHFR0_DML {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) = ihfr0_pair(file_backed.then_some(&dir)).await;
                let label = format!("[{mode}] {sql}");
                let frank = f.execute(sql).await.map(|_| ()).map_err(|e| e.to_string());
                let stock = r.execute(sql, []).map(|_| ()).map_err(stock_error_message);
                match (&frank, &stock) {
                    (Ok(()), Ok(())) => {}
                    (Err(fe), Err(se)) => assert!(
                        fe.contains(se.as_str()),
                        "{label}: fsqlite error `{fe}` lacks stock's `{se}`"
                    ),
                    _ => panic!("{label}: fsqlite {frank:?}, stock {stock:?}"),
                }
                for table in ["SELECT a FROM t ORDER BY rowid", "SELECT a, b FROM h ORDER BY rowid"] {
                    assert_eq!(
                        frank_outcome(&f, table).await,
                        sqlite_outcome(&r, table),
                        "{label}: `{table}` after the statement"
                    );
                }
            }
        }
    });
}
