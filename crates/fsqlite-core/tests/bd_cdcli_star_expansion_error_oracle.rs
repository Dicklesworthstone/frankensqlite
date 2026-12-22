//! bd-cdcli: a result-column star that cannot expand reports SQLite's error,
//! in SQLite's order. With no FROM, `*` fails "no tables specified" and an
//! `X.*` naming no FROM source fails "no such table: X", both verbatim (no
//! "SQL error at offset 0:" prefix). Every star of a list is expanded and the
//! last failing one is reported; a compound is expanded from its last arm and
//! the first SELECT with an error ends the walk. The whole statement, nested
//! SELECTs included, is expanded before any name, function or width in it is
//! resolved, while its FROM tables are looked up first. Ahead of all that an
//! INSERT finds its target and checks its column list, and a CREATE TABLE ...
//! AS checks its name (IF NOT EXISTS meeting a table leaves the SELECT
//! unchecked); the column binder's errors for `schema.table.column` names come
//! after every one of these. Each statement runs on a fresh pair of
//! connections, and its result or error text is compared with rusqlite's
//! bundled SQLite; the pinned texts are asserted against both engines, so a
//! changed oracle cannot make the comparison vacuous.
//!
//! Local-only: fsqlite-core/tests targets are not in any CI allowlist.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &[&str] = &[
    "CREATE TABLE t(a, b)",
    "CREATE TABLE w(a PRIMARY KEY, b) WITHOUT ROWID",
    "CREATE TABLE g(a, b AS (a + 1))",
    "CREATE VIEW v AS SELECT a FROM t",
    "INSERT INTO t VALUES (1, 2)",
];

/// Statements whose result or error must match stock's.
const QUERIES: &[&str] = &[
    // FROM-less stars, alone and among other columns.
    "SELECT *",
    "SELECT 1, *",
    "SELECT DISTINCT *",
    "SELECT * WHERE 0",
    "SELECT * LIMIT 0",
    "SELECT * GROUP BY 1",
    "SELECT * HAVING 1",
    "SELECT * WINDOW w AS ()",
    "SELECT count(*), *",
    "SELECT *, count(*)",
    "SELECT row_number() OVER (), *",
    "SELECT t.*",
    "SELECT x.*",
    // The last failing star of a list.
    "SELECT x.*, *",
    "SELECT *, x.*",
    "SELECT x.*, y.*",
    "SELECT x.*, y.* FROM t",
    "SELECT x.*, t.* FROM t",
    "SELECT t.*, x.* FROM t",
    // Stars expand before names, functions and arities resolve.
    "SELECT 1 + nosuchcol, *",
    "SELECT *, 1 + nosuchcol",
    "SELECT *, nosuchfunc(1)",
    "SELECT nosuchfunc(1), *",
    "SELECT *, abs()",
    "SELECT max(), *",
    "SELECT *, 1 WHERE nosuch(1)",
    "SELECT * ORDER BY nosuch(1)",
    "SELECT *, json_each(1)",
    "SELECT *, a.b.c",
    "SELECT * LIMIT nosuchcol",
    "SELECT ?1, *",
    "SELECT x.*, abs() FROM t",
    "SELECT nosuch(1), x.* FROM t",
    // Nested SELECTs expand before the statement's names resolve.
    "SELECT nosuchcol, (SELECT x.*)",
    "SELECT abs(), (SELECT *)",
    "SELECT a FROM t WHERE nosuch = (SELECT x.*)",
    "SELECT a FROM t WHERE nosuch(1) AND (SELECT x.*)",
    "SELECT (SELECT x.*) UNION SELECT nosuch FROM t",
    "SELECT (SELECT y.*), (SELECT x.*)",
    "SELECT (SELECT * FROM t WHERE (SELECT x.*)), *",
    "SELECT x.* FROM (SELECT y.*) AS s",
    "VALUES (1, (SELECT x.*))",
    // Compounds expand from the last arm.
    "SELECT x.* UNION SELECT y.*",
    "SELECT * UNION SELECT y.*",
    "SELECT y.* UNION SELECT *",
    "SELECT x.*, * UNION SELECT 1",
    "SELECT x.*, nosuch(1) UNION SELECT 1",
    "SELECT 1 UNION SELECT nosuchcol, *",
    "SELECT 1 UNION VALUES ((SELECT *))",
    // CTEs: a used body expands, an unused one does not.
    "WITH c AS (SELECT x.*) SELECT 1",
    "WITH c AS (SELECT x.*) SELECT nosuch",
    "WITH c AS (SELECT x.*) SELECT * FROM c, (SELECT y.*)",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT * WHERE 0) SELECT * FROM r",
    // A CTE body sees the WITH clauses around it, not its reference's.
    "WITH a AS (SELECT * FROM b), b AS (SELECT q.*) SELECT nosuch FROM (WITH b AS (SELECT 1) SELECT * FROM a)",
    "WITH a AS (SELECT * FROM b), b AS (SELECT 1) SELECT nosuch FROM (WITH b AS (SELECT q.*) SELECT * FROM a)",
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT x.* FROM r, r AS s",
    // Subqueries in the ON terms of a parenthesized join: a leading join is
    // part of the outer FROM list, any other one is a subquery of its own.
    "SELECT nosuch FROM (t JOIN t AS u ON (SELECT x.*))",
    "SELECT y.* FROM (t JOIN t AS u ON (SELECT x.*))",
    "SELECT nosuch FROM t, (t AS q JOIN t AS r ON (SELECT x.*))",
    "SELECT y.* FROM t, (t AS q JOIN t AS r ON (SELECT x.*))",
    // Subqueries in a window definition.
    "SELECT nosuch, count(*) OVER (ORDER BY (SELECT x.*)) FROM t",
    // FROM tables are looked up before the stars expand.
    "SELECT * FROM missing, (SELECT x.*)",
    "SELECT (SELECT 1 FROM missing), *",
    "SELECT *, (SELECT 1 FROM missing)",
    "SELECT * UNION SELECT 1 FROM missing",
    "SELECT 1 FROM missing UNION SELECT *",
    "SELECT x.* FROM missing",
    "SELECT * FROM (SELECT x.*) JOIN t USING (a)",
    "SELECT x.* FROM t JOIN t AS u USING (nosuch)",
    "SELECT x.* FROM t NATURAL JOIN t AS u",
    // INSERT ... SELECT: the source's stars before its names and width.
    "INSERT INTO t SELECT *",
    "INSERT INTO t SELECT * WHERE 0",
    "INSERT INTO t SELECT * LIMIT 0",
    "INSERT INTO t(a) SELECT *",
    "INSERT INTO t(a) SELECT x.*, *",
    "INSERT INTO t(a, a) SELECT *",
    "INSERT INTO t(a, a) SELECT 1",
    "INSERT INTO t(nosuch) SELECT *",
    "INSERT INTO t SELECT x.*",
    "INSERT INTO t SELECT x.* FROM t",
    "INSERT INTO t SELECT x.*, t.* FROM t",
    "INSERT INTO t SELECT x.* UNION SELECT *",
    "INSERT INTO t SELECT 1, 2 UNION SELECT *",
    "INSERT INTO t SELECT *, nosuchcol",
    "INSERT INTO t SELECT nosuch, (SELECT x.*)",
    "INSERT INTO t SELECT * RETURNING t.*",
    "WITH c AS (SELECT 1) INSERT INTO t SELECT * WHERE 0",
    "INSERT INTO w SELECT *",
    "INSERT INTO w SELECT x.*",
    "INSERT INTO t SELECT 1",
    // The target and its column list come before the whole SELECT source.
    "INSERT INTO t(nosuch) SELECT nosuchcol FROM t",
    "INSERT INTO t(nosuch) SELECT * FROM missing",
    "INSERT INTO t(nosuch) SELECT nosuchfn(1)",
    "INSERT INTO main.t(nosuch) SELECT *",
    "INSERT INTO temp.t(nosuch) SELECT *",
    "INSERT INTO w(rowid, a) SELECT 1, 2",
    "INSERT INTO w(oid) SELECT *",
    "INSERT INTO g(b) SELECT *",
    "INSERT INTO g(B) SELECT 1",
    "INSERT INTO t(rowid, a) SELECT x.*",
    "INSERT INTO missing(a) SELECT *",
    "INSERT INTO missing SELECT x.*",
    "INSERT INTO v SELECT *",
    "INSERT INTO v(nosuch) SELECT x.*",
    // CREATE TABLE ... AS SELECT.
    "CREATE TABLE c2 AS SELECT x.*",
    "CREATE TABLE c2 AS SELECT nosuch, *",
    "CREATE TABLE c2 AS SELECT nosuch, (SELECT x.*)",
    "CREATE TABLE t AS SELECT x.*",
    "CREATE TABLE IF NOT EXISTS t AS SELECT x.*",
    "CREATE TABLE IF NOT EXISTS t AS SELECT nosuchfn(1)",
    "CREATE VIEW v2 AS SELECT x.*",
    // The column binder's errors come after the stars, the INSERT column
    // list and the CREATE TABLE name.
    "SELECT *, a.b.c FROM t",
    "SELECT x.*, main.t.zz FROM t",
    "SELECT main.t.zz, x.* FROM t",
    "INSERT INTO t SELECT *, main.t.zz",
    "INSERT INTO t(nosuch) SELECT main.t.zz FROM t",
    "CREATE TABLE IF NOT EXISTS t AS SELECT *, main.zz.q",
    "CREATE TABLE t AS SELECT *, main.zz.q",
    // Subqueries of UPDATE and DELETE.
    "UPDATE t SET a = (SELECT *) WHERE 1",
    "DELETE FROM t WHERE a IN (SELECT *)",
    // RETURNING's own refusal, verbatim.
    "INSERT INTO t VALUES (1, 2) RETURNING t.*",
    "INSERT INTO t VALUES (1, 2) RETURNING *, t.*",
    "DELETE FROM t WHERE 1 RETURNING x.*",
    // Controls: stars that expand.
    "SELECT * FROM t",
    "SELECT t.*, * FROM t",
    "SELECT u.* FROM t AS u",
    "SELECT * FROM (SELECT 1 AS k)",
    "INSERT INTO t SELECT * FROM t",
    "INSERT INTO t SELECT t.* FROM t RETURNING *",
];

/// Stock's texts, asserted against both engines.
const PINS: &[(&str, &str)] = &[
    ("SELECT *", "no tables specified"),
    ("SELECT x.*", "no such table: x"),
    ("SELECT x.*, *", "no tables specified"),
    ("SELECT *, x.*", "no such table: x"),
    ("SELECT x.*, y.* FROM t", "no such table: y"),
    ("SELECT 1 + nosuchcol, *", "no tables specified"),
    ("SELECT *, abs()", "no tables specified"),
    ("SELECT nosuchcol, (SELECT x.*)", "no such table: x"),
    (
        "SELECT (SELECT x.*) UNION SELECT nosuch FROM t",
        "no such table: x",
    ),
    ("SELECT x.* UNION SELECT y.*", "no such table: y"),
    (
        "SELECT 1 FROM missing UNION SELECT *",
        "no such table: missing",
    ),
    ("INSERT INTO t SELECT * WHERE 0", "no tables specified"),
    ("INSERT INTO t SELECT x.* FROM t", "no such table: x"),
    (
        "INSERT INTO t(nosuch) SELECT *",
        "table t has no column named nosuch",
    ),
    ("CREATE TABLE t AS SELECT x.*", "table t already exists"),
    (
        "INSERT INTO t(nosuch) SELECT * FROM missing",
        "table t has no column named nosuch",
    ),
    (
        "INSERT INTO main.t(nosuch) SELECT *",
        "table main.t has no column named nosuch",
    ),
    (
        "INSERT INTO w(rowid, a) SELECT 1, 2",
        "table w has no column named rowid",
    ),
    (
        "INSERT INTO g(B) SELECT 1",
        "cannot INSERT into generated column \"b\"",
    ),
    ("INSERT INTO missing(a) SELECT *", "no such table: missing"),
    (
        "INSERT INTO v SELECT *",
        "cannot modify v because it is a view",
    ),
    ("SELECT *, a.b.c", "no tables specified"),
    ("SELECT x.*, main.t.zz FROM t", "no such table: x"),
    (
        "CREATE TABLE t AS SELECT *, main.zz.q",
        "table t already exists",
    ),
    (
        "INSERT INTO t VALUES (1, 2) RETURNING t.*",
        "RETURNING may not use \"TABLE.*\" wildcards",
    ),
];

/// Writes whose qualified target is not in the schema they name, run with
/// `only_temp` in TEMP and `t` in MAIN. Stock looks the target up first, so
/// that error comes ahead of any other in the statement, and at prepare.
const MISSING_TARGETS: &[(&str, &str)] = &[
    ("INSERT INTO temp.t VALUES (1, 2)", "no such table: temp.t"),
    (
        "INSERT INTO temp.t(nosuch) SELECT *",
        "no such table: temp.t",
    ),
    (
        "INSERT INTO temp.t SELECT * FROM missing",
        "no such table: temp.t",
    ),
    (
        "WITH c AS (SELECT * FROM missing) INSERT INTO temp.t SELECT 1, 2",
        "no such table: temp.t",
    ),
    (
        "INSERT INTO main.only_temp VALUES (1)",
        "no such table: main.only_temp",
    ),
    (
        "UPDATE temp.t SET nosuch = 1 WHERE a = 1",
        "no such table: temp.t",
    ),
    (
        "UPDATE main.only_temp SET a = 1 WHERE a = 1",
        "no such table: main.only_temp",
    ),
    (
        "DELETE FROM temp.t WHERE nosuch = 1",
        "no such table: temp.t",
    ),
    (
        "DELETE FROM main.only_temp WHERE a = 1",
        "no such table: main.only_temp",
    ),
];

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

async fn frank_outcome(sql: &str) -> Result<Vec<Vec<String>>, String> {
    let conn = Connection::open(":memory:").await.unwrap();
    for statement in SETUP {
        conn.execute(statement).await.unwrap();
    }
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect()
        })
        .map_err(|e| e.to_string())
}

/// Stock's message alone: rusqlite renders a prepare error that carries an
/// offset as "MSG in SQL at offset N".
fn stock_error(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn stock_outcome(sql: &str) -> Result<Vec<Vec<String>>, String> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for statement in SETUP {
        conn.execute_batch(statement).unwrap();
    }
    let mut st = conn.prepare(sql).map_err(stock_error)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_error)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_error)
}

#[test]
fn bd_cdcli_star_expansion_errors_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for sql in QUERIES {
            let frank = frank_outcome(sql).await;
            let stock = stock_outcome(sql);
            if frank != stock {
                diffs.push(format!(
                    "  `{sql}`\n     frank= {frank:?}\n     stock= {stock:?}"
                ));
            }
        }
        for (sql, expected) in PINS {
            let want: Result<Vec<Vec<String>>, String> = Err((*expected).to_owned());
            let stock = stock_outcome(sql);
            if stock != want {
                diffs.push(format!(
                    "  pin `{sql}`: stock= {stock:?}, pinned {expected:?}"
                ));
            }
            let frank = frank_outcome(sql).await;
            if frank != want {
                diffs.push(format!(
                    "  pin `{sql}`: frank= {frank:?}, pinned {expected:?}"
                ));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} star-expansion divergence(s) from stock over {} statements and {} pins:\n{}",
            diffs.len(),
            QUERIES.len(),
            PINS.len(),
            diffs.join("\n")
        );
    });
}

/// Preparing the statement and running it both refuse with stock's text, and
/// writes to the schema that does hold the table are accepted.
#[test]
fn a_target_missing_from_its_schema_is_refused_at_prepare() {
    const TEMP: &str = "CREATE TEMP TABLE only_temp(a)";
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let conn = Connection::open(":memory:").await.unwrap();
        for statement in SETUP.iter().copied().chain([TEMP]) {
            stock.execute_batch(statement).unwrap();
            conn.execute(statement).await.unwrap();
        }
        for (sql, expected) in MISSING_TARGETS {
            let refused = stock.prepare(sql).err().map(stock_error);
            assert_eq!(
                refused.as_deref(),
                Some(*expected),
                "stock prepare `{sql}`"
            );
            let prepared = conn.prepare(sql).await.err().map(|e| e.to_string());
            assert_eq!(
                prepared.as_deref(),
                Some(*expected),
                "fsqlite prepare `{sql}`"
            );
            let executed = conn.execute(sql).await.err().map(|e| e.to_string());
            assert_eq!(
                executed.as_deref(),
                Some(*expected),
                "fsqlite execute `{sql}`"
            );
        }
        for sql in [
            "INSERT INTO main.t VALUES (1, 2)",
            "INSERT INTO temp.only_temp VALUES (1)",
            "UPDATE main.t SET a = 1 WHERE a = 1",
            "DELETE FROM temp.only_temp WHERE a = 1",
        ] {
            assert!(stock.prepare(sql).is_ok(), "stock prepare `{sql}`");
            if let Err(error) = conn.prepare(sql).await {
                panic!("fsqlite prepare `{sql}`: {error}");
            }
        }
    });
}
