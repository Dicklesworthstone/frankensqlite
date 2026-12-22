//! bd-sxsf7 / bd-liseu: a comparison, BETWEEN or simple CASE that reads a
//! subquery as a row value runs that subquery once and compares the columns
//! of its first row, as stock does (`TK_SELECT_COLUMN`).
//!
//! fsqlite expanded `(x, y) OP (SELECT a, b ...)` into one one-column copy of
//! the subquery per element (bd-liseu). Each copy ran on its own, so a bare
//! column beside an aggregate read the first row instead of the aggregate's
//! row, DISTINCT kept other rows, and `ORDER BY random() LIMIT 1` compared
//! each element with a different row. A subquery whose width its text does
//! not give (`SELECT *`, a compound, VALUES) was not expanded at all and
//! compared as NULL in a statement with a FROM clause; a BETWEEN or CASE with
//! one raised an error; a width mismatch reported another message (bd-sxsf7).
//!
//! Stock sizes such a subquery after expanding its `*` in a SELECT statement,
//! but in the positions DML and trigger resolution check before expansion
//! (UPDATE SET and WHERE, DELETE WHERE, single-row INSERT VALUES, RETURNING,
//! upsert clauses, trigger WHEN) it sizes it by its text, a `*` counting as
//! one column, and reports "row value misused".
//!
//! Every case runs on a fresh fsqlite connection and on rusqlite's bundled
//! SQLite, in memory and on a file, ad hoc and prepared, and the outcome of
//! every statement must match. The controls already matched: an all-aggregate
//! row (`max(a), min(a)`), a vector IN over a `*` subquery, and a nested
//! SELECT inside DML, which stock expands before sizing.

use std::path::Path;

use fsqlite_core::connection::Connection;

const SETUP: &[&str] = &[
    "CREATE TABLE t(a, b)",
    "INSERT INTO t VALUES (1, 'x'), (3, 'y'), (2, 'z')",
    "CREATE TABLE u(a, b)",
    "CREATE TABLE w(p, q, r)",
    "INSERT INTO w VALUES (2, 'z', 9)",
    "CREATE TABLE w1(p)",
    "INSERT INTO w1 VALUES ('z')",
    "CREATE TABLE r(a, b)",
    "INSERT INTO r VALUES (1, 'x'), (1, 'y'), (2, 'z')",
    "CREATE TABLE k(a PRIMARY KEY, b)",
    "INSERT INTO k VALUES (2, 'z')",
    "CREATE TABLE ti(x INTEGER, y TEXT)",
    "INSERT INTO ti VALUES (1, '2')",
    "CREATE TABLE n(c TEXT COLLATE NOCASE, d)",
    "INSERT INTO n VALUES ('A', 1)",
];

/// The `ORDER BY random() LIMIT 1` comparison: one row matches the row the
/// subquery picked, whichever it is, so stock always counts 1.
const RANDOM_ROW: &str = "SELECT count(*) FROM t AS o \
                          WHERE (o.a, o.b) = (SELECT a, b FROM t ORDER BY random() LIMIT 1)";

/// [`RANDOM_ROW`] inside a FROM-less SELECT.
const RANDOM_ROW_NESTED: &str = "SELECT (SELECT count(*) FROM t AS o \
                                 WHERE (o.a, o.b) = (SELECT a, b FROM t ORDER BY random() LIMIT 1))";

/// Each case: a label and the statements it runs in order on a fresh
/// connection.
const CASES: &[(&str, &[&str])] = &[
    // One evaluation (bd-liseu).
    (
        "aggregate beside a bare column, FROM-less",
        &["SELECT (3, 'y') = (SELECT max(a), b FROM t), (SELECT max(a), b FROM t) = (3, 'y'), \
           (3, 'y') > (SELECT min(a), b FROM t), (1, 'x') IS (SELECT min(a), b FROM t)"],
    ),
    (
        "aggregate beside a bare column, WHERE",
        &["SELECT a FROM t WHERE (a, b) = (SELECT max(a), b FROM t)"],
    ),
    (
        "aggregate beside a bare column, result column",
        &["SELECT a, (a, b) = (SELECT max(a), b FROM t) FROM t ORDER BY a"],
    ),
    (
        "aggregate beside a bare column inside a correlated EXISTS",
        &["SELECT x.a FROM t AS x WHERE EXISTS (SELECT 1 FROM t AS o WHERE o.a = x.a \
           AND (o.a, o.b) = (SELECT max(a), b FROM t)) ORDER BY 1"],
    ),
    (
        "aggregate beside a bare column inside an IN subquery",
        &["SELECT a FROM t WHERE a IN (SELECT o.a FROM t AS o \
           WHERE (o.a, o.b) = (SELECT max(a), b FROM t))"],
    ),
    (
        "aggregate beside a bare column inside a FROM-less scalar subquery",
        &["SELECT (SELECT count(*) FROM t AS o WHERE (o.a, o.b) = (SELECT max(a), b FROM t))"],
    ),
    (
        "DISTINCT with OFFSET",
        &[
            "SELECT (1, 'y') = (SELECT DISTINCT a, b FROM r ORDER BY a LIMIT 1 OFFSET 1)",
            "SELECT (1, 'y') = (SELECT DISTINCT 1, b FROM r ORDER BY 2 LIMIT 1 OFFSET 1)",
            "SELECT (2, 'y') < (SELECT DISTINCT a, b FROM t ORDER BY a LIMIT 1 OFFSET 1)",
        ],
    ),
    ("random row", &[RANDOM_ROW]),
    ("random row, nested", &[RANDOM_ROW_NESTED]),
    (
        "first row of an ordered subquery",
        &["SELECT (a, b) = (SELECT a, b FROM t ORDER BY a DESC) FROM t ORDER BY a"],
    ),
    (
        "correlated",
        &["SELECT a, (a, b) = (SELECT a, b FROM t AS i WHERE i.a = o.a + 1) FROM t AS o ORDER BY a"],
    ),
    (
        "UPDATE WHERE, aggregate beside a bare column",
        &[
            "UPDATE t SET b = 'U' WHERE (a, b) = (SELECT max(a), b FROM t)",
            "SELECT a, b FROM t ORDER BY a",
        ],
    ),
    (
        "DELETE WHERE, aggregate beside a bare column",
        &[
            "DELETE FROM t WHERE (a, b) = (SELECT max(a), b FROM t)",
            "SELECT a FROM t ORDER BY a",
        ],
    ),
    // Widths the text does not give, in SELECT statements (bd-sxsf7).
    (
        "star subquery, result column",
        &["SELECT o.a, (o.a, o.b) = (SELECT * FROM t AS i WHERE i.a = 2) FROM t AS o ORDER BY 1"],
    ),
    (
        "star subquery of another width",
        &[
            "SELECT o.a, (o.a, o.b) = (SELECT * FROM w) FROM t AS o ORDER BY 1",
            "SELECT (1, 2) = (SELECT * FROM w)",
            "SELECT (1, 2) = (SELECT * FROM t)",
        ],
    ),
    (
        "empty star subquery",
        &[
            "SELECT o.a FROM t AS o WHERE (o.a, o.b) = (SELECT * FROM t WHERE a = 99)",
            "SELECT o.a, (o.a, o.b) IS (SELECT * FROM t WHERE a = 99) FROM t AS o ORDER BY 1",
        ],
    ),
    (
        "star subquery on the left and on both sides",
        &[
            "SELECT (SELECT * FROM t WHERE a = 2) = (2, 'z') FROM t LIMIT 1",
            "SELECT (SELECT * FROM t WHERE a = 2) = (SELECT * FROM t WHERE a = 2) FROM t LIMIT 1",
            "SELECT (2, 'z') = (SELECT * FROM t WHERE a = 2), (2, 'z') < (SELECT * FROM t WHERE a = 3)",
        ],
    ),
    (
        "star subquery, simple CASE",
        &[
            "SELECT a, CASE (a, b) WHEN (SELECT * FROM t WHERE a = 2) THEN 'hit' ELSE 'miss' END \
             FROM t ORDER BY a",
            "SELECT CASE (2, 'z') WHEN (SELECT * FROM t WHERE a = 2) THEN 'hit' ELSE 'miss' END",
        ],
    ),
    (
        "subquery BETWEEN bounds",
        &[
            "SELECT a, (a, b) BETWEEN (SELECT * FROM t WHERE a = 1) AND (SELECT * FROM t WHERE a = 2) \
             FROM t ORDER BY a",
            "SELECT (1, 'z') BETWEEN (SELECT a, b FROM t WHERE a = 1) AND (9, 'z')",
            "SELECT (1, 'z') BETWEEN (SELECT * FROM t WHERE a = 1) AND (9, 'z')",
        ],
    ),
    (
        "star subquery in JOIN ON, HAVING and ORDER BY",
        &[
            "SELECT count(*) FROM t AS o JOIN t AS p ON (o.a, o.b) = (SELECT * FROM t WHERE a = 3)",
            "SELECT a FROM t GROUP BY a HAVING (a, max(b)) = (SELECT * FROM t WHERE a = 3)",
            "SELECT a FROM t ORDER BY (a, b) = (SELECT * FROM t WHERE a = 3), a",
        ],
    ),
    (
        "qualified stars and a star over a derived table",
        &[
            "SELECT (a, b) = (SELECT t.* FROM t WHERE a = 3) FROM t ORDER BY a",
            "SELECT (a, b) = (SELECT i.* FROM t AS i, w WHERE i.a = 3) FROM t ORDER BY a",
            "SELECT (1, 'y') = (SELECT * FROM (SELECT b, a FROM t) WHERE a = 3)",
        ],
    ),
    (
        "compound subqueries",
        &[
            "SELECT (a, b) = (SELECT 2, 'z' UNION ALL SELECT 3, 'y') FROM t ORDER BY a",
            "SELECT (a, b) = (SELECT * FROM t WHERE a = 2 UNION SELECT 9, 9) FROM t ORDER BY a",
            "SELECT (a, b, 1) = (SELECT *, 1 FROM t WHERE a = 2) FROM t ORDER BY a",
        ],
    ),
    (
        "affinity and collation of the subquery's columns",
        &[
            "SELECT ('1', 2) = (SELECT * FROM ti), ('1', 2) = (SELECT x, y FROM ti)",
            "SELECT ('a', 1) = (SELECT * FROM n), ('a', 1) = (SELECT c, d FROM n), \
             (SELECT c, d FROM n) = ('a', 1)",
        ],
    ),
    (
        "a CTE the nested subquery reads",
        &["WITH c(a, b) AS (VALUES (2, 'z')) \
           SELECT (2, 'z') = (SELECT a, b FROM c), (SELECT count(*) FROM c)"],
    ),
    (
        "INSERT ... SELECT and a RETURNING nested SELECT",
        &[
            "INSERT INTO u SELECT (1, 'z') = (SELECT * FROM t WHERE a = 2), 0",
            "INSERT INTO u VALUES (1, 1) RETURNING (SELECT (2, 'z') = (SELECT * FROM t WHERE a = 2))",
            "SELECT * FROM u ORDER BY a",
        ],
    ),
    (
        "DML that stock accepts",
        &[
            "INSERT INTO u VALUES ((1, 'z') = (SELECT * FROM t WHERE a = 2), 0), (3, 4)",
            "SELECT * FROM u ORDER BY a",
            "UPDATE t SET b = b WHERE a IN (SELECT a FROM t WHERE (a, b) = (SELECT * FROM t WHERE a = 2))",
            "SELECT changes()",
            "UPDATE t SET b = b WHERE (a, b) = (2, (SELECT * FROM w1))",
            "SELECT changes()",
            "UPDATE t SET b = b WHERE (2, b) = (SELECT 2, * FROM w1)",
            "SELECT changes()",
            "UPDATE t SET b = b WHERE (SELECT * FROM t WHERE a = 2) = (SELECT * FROM t WHERE a = 2)",
            "SELECT changes()",
            "UPDATE t SET b = b WHERE (a, b) = (SELECT * FROM t WHERE a = 2 UNION SELECT 9, 9 \
             ORDER BY 1 LIMIT 1)",
            "SELECT changes()",
            "UPDATE t SET b = b FROM (SELECT 1) AS s WHERE (t.a, t.b) = (SELECT * FROM t WHERE a = 2)",
            "SELECT changes()",
            "UPDATE t SET b = 'U' WHERE (a, b) = (VALUES (2, 'z'))",
            "SELECT changes()",
            "UPDATE t SET b = CASE (a, b) WHEN (SELECT * FROM t WHERE a = 3) THEN 'h' ELSE b END \
             RETURNING a, b",
        ],
    ),
    (
        "DML positions that size a star subquery by its text",
        &[
            "INSERT INTO u VALUES ((1, 'z') = (SELECT * FROM t WHERE a = 2), 0)",
            "UPDATE t SET b = b RETURNING a, ((a, b) = (SELECT * FROM t WHERE a = 2))",
            "UPDATE t SET b = b WHERE (a, b) BETWEEN (SELECT * FROM t WHERE a = 1) AND (9, 9)",
            "UPDATE t SET b = b WHERE (a, b, 1) = (SELECT *, 1 FROM t WHERE a = 2)",
            "UPDATE t SET b = b WHERE (SELECT * FROM t WHERE a = 2) = (2, 'z')",
            "UPDATE t SET b = b WHERE (a, b) = (SELECT 2, 'z' UNION SELECT * FROM t WHERE a = 9)",
            "UPDATE t SET b = b WHERE coalesce((a, b) = (SELECT * FROM t WHERE a = 2), 0)",
            "UPDATE t SET b = b WHERE (a, b) = (SELECT * FROM (VALUES (2, 'z')))",
            "UPDATE t SET b = b WHERE (a, b) = (SELECT *)",
            "UPDATE t SET b = b WHERE a = (SELECT * FROM t WHERE a = 2)",
            "DELETE FROM u WHERE (a, b) = (SELECT * FROM t WHERE a = 2)",
            "INSERT INTO k VALUES (2, 'q') ON CONFLICT(a) DO UPDATE SET b = 'up' \
             WHERE (a, b) = (SELECT * FROM t WHERE a = 2)",
            "INSERT INTO k VALUES (2, 'q') ON CONFLICT(a) WHERE (1, 2) = (SELECT * FROM t) DO NOTHING",
            "SELECT * FROM k",
        ],
    ),
    (
        "trigger WHEN and trigger body",
        &[
            "CREATE TRIGGER tw AFTER INSERT ON u WHEN (new.a, new.b) = (SELECT * FROM t WHERE a = 2) \
             BEGIN SELECT 1; END",
            "INSERT INTO u VALUES (2, 'z')",
            "DROP TRIGGER tw",
            "CREATE TRIGGER tb AFTER INSERT ON u \
             BEGIN UPDATE t SET b = b WHERE (a, b) = (SELECT * FROM t WHERE a = 2); END",
            "INSERT INTO u VALUES (5, 'q')",
            "DROP TRIGGER tb",
            "CREATE TRIGGER ts AFTER INSERT ON u \
             BEGIN INSERT INTO k SELECT 7, (new.a, new.b) = (SELECT * FROM t WHERE a = 2); END",
            "INSERT INTO u VALUES (2, 'z')",
            "SELECT * FROM k ORDER BY a",
            "SELECT count(*) FROM u",
        ],
    ),
    // Operands a row may never reach: they run once if one does, and not at
    // all otherwise, so an error in one appears only when it is reached.
    (
        "aggregate beside a bare column under AND / OR",
        &["SELECT a FROM t WHERE a > 0 AND ((a, b) = (SELECT max(a), b FROM t) OR a = 1) \
           ORDER BY a"],
    ),
    (
        "aggregate beside a bare column in a CASE branch",
        &["SELECT a, CASE WHEN a > 1 THEN (a, b) = (SELECT max(a), b FROM t) ELSE 'n' END \
           FROM t ORDER BY a"],
    ),
    (
        "failing subquery under AND",
        &[
            "SELECT a FROM t WHERE a > 5 AND (a, b) = (SELECT abs(-9223372036854775808), b FROM t)",
            "SELECT a FROM t WHERE a > 2 AND (a, b) = (SELECT abs(-9223372036854775808), b FROM t)",
        ],
    ),
    (
        "aggregate beside a bare column in a grouped HAVING",
        &["SELECT b FROM t GROUP BY b HAVING (max(a), b) = (SELECT max(a), b FROM t)"],
    ),
    (
        "star subquery under OR",
        &[
            "SELECT a FROM t WHERE a = 1 OR (a, b) = (SELECT * FROM t ORDER BY a DESC LIMIT 1) \
             ORDER BY a",
            "SELECT a FROM t WHERE a = 1 OR (a, b, 1) = (SELECT * FROM t)",
        ],
    ),
    (
        "star subquery over a CTE",
        &["WITH c(a, b) AS (VALUES (2, 'z')) \
           SELECT (2, 'z') = (SELECT * FROM c), (SELECT count(*) FROM c)"],
    ),
    (
        "subquery BETWEEN bounds and CASE operands, FROM-less",
        &[
            "SELECT (1, 2) BETWEEN (SELECT 1, 1) AND (SELECT 3, 3)",
            "SELECT (1, 'x') BETWEEN (SELECT * FROM t ORDER BY a) \
             AND (SELECT * FROM t ORDER BY a DESC)",
            "SELECT CASE (1, 2) WHEN (SELECT 1, 2) THEN 'hit' ELSE 'miss' END",
        ],
    ),
    // Controls.
    (
        "all-aggregate row",
        &[
            "SELECT (3, 1) = (SELECT max(a), min(a) FROM t)",
            "SELECT a FROM t WHERE (a, a) = (SELECT max(a), max(a) FROM t)",
        ],
    ),
    (
        "vector IN over a star subquery",
        &["SELECT a FROM t WHERE (a, b) IN (SELECT * FROM t WHERE a = 2)"],
    ),
];

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(v) => v.to_string(),
        rusqlite::types::ValueRef::Real(v) => v.to_string(),
        rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
        rusqlite::types::ValueRef::Blob(v) => format!("blob{v:?}"),
    }
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = conn.prepare(sql).and_then(|mut statement| {
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let values: Vec<String> = (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect();
            out.push(values.join("|"));
        }
        Ok(out)
    });
    match result {
        Ok(rows) => format!("ok [{}]", rows.join(", ")),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error {message}"),
        Err(other) => format!("error {other}"),
    }
}

fn fsqlite_value(value: &fsqlite_types::SqliteValue) -> String {
    match value {
        fsqlite_types::SqliteValue::Null => "NULL".to_owned(),
        fsqlite_types::SqliteValue::Float(v) => v.to_string(),
        fsqlite_types::SqliteValue::Text(v) => v.to_string(),
        fsqlite_types::SqliteValue::Blob(v) => format!("blob{:?}", &**v),
        other => other.to_string(),
    }
}

async fn fsqlite_run(conn: &Connection, sql: &str, prepared: bool) -> String {
    let result = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    match result {
        Ok(rows) => format!(
            "ok [{}]",
            rows.iter()
                .map(|row| row
                    .values()
                    .iter()
                    .map(fsqlite_value)
                    .collect::<Vec<_>>()
                    .join("|"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Err(error) => format!("error {error}"),
    }
}

fn stock_open(path: Option<&Path>) -> rusqlite::Connection {
    let conn = path
        .map_or_else(rusqlite::Connection::open_in_memory, rusqlite::Connection::open)
        .unwrap();
    for sql in SETUP {
        conn.execute(sql, []).unwrap();
    }
    conn
}

async fn fsqlite_open(path: Option<&Path>) -> Connection {
    let conn = Connection::open(path.map_or(":memory:", |path| path.to_str().unwrap()))
        .await
        .unwrap();
    for sql in SETUP {
        conn.execute(sql).await.unwrap();
    }
    conn
}

/// The stock outcome of every statement of every case, each case on a fresh
/// connection (on a file in `dir` when given).
fn stock_results(dir: Option<&Path>) -> Vec<Vec<String>> {
    CASES
        .iter()
        .enumerate()
        .map(|(index, (_, statements))| {
            let path = dir.map(|dir| dir.join(format!("stock_{index}.db")));
            let conn = stock_open(path.as_deref());
            statements.iter().map(|sql| stock_run(&conn, sql)).collect()
        })
        .collect()
}

async fn fsqlite_results(dir: Option<&Path>, prepared: bool) -> Vec<Vec<String>> {
    let mut out = Vec::with_capacity(CASES.len());
    for (index, (_, statements)) in CASES.iter().enumerate() {
        let path = dir.map(|dir| dir.join(format!("fs_{prepared}_{index}.db")));
        let conn = fsqlite_open(path.as_deref()).await;
        let mut outcomes = Vec::with_capacity(statements.len());
        for sql in *statements {
            outcomes.push(fsqlite_run(&conn, sql, prepared).await);
        }
        out.push(outcomes);
    }
    out
}

fn case(results: &[Vec<String>], label: &str) -> Vec<String> {
    let index = CASES
        .iter()
        .position(|(name, _)| *name == label)
        .unwrap_or_else(|| panic!("no case {label}"));
    results[index].clone()
}

#[test]
fn row_value_subquery_operands_run_once_and_size_as_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let stock_memory = stock_results(None);
        // The premises: the stock results these shapes are about, so a pass
        // is not two engines agreeing on something else.
        assert_eq!(
            case(&stock_memory, "aggregate beside a bare column, FROM-less"),
            ["ok [1|1|1|1]"],
            "stock premise: the bare column comes from the aggregate's row"
        );
        assert_eq!(
            case(&stock_memory, "aggregate beside a bare column, WHERE"),
            ["ok [3]"],
            "stock premise: the bare column comes from the aggregate's row"
        );
        assert_eq!(
            case(&stock_memory, "DISTINCT with OFFSET")[0],
            "ok [1]",
            "stock premise: DISTINCT keeps whole rows"
        );
        assert_eq!(
            case(&stock_memory, "star subquery, result column"),
            ["ok [1|0, 2|1, 3|0]"],
            "stock premise: a SELECT statement expands the star before sizing"
        );
        assert_eq!(
            case(&stock_memory, "star subquery of another width"),
            ["error row value misused", "error row value misused", "ok [0]"],
            "stock premise: an expanded width that differs is a misuse"
        );
        assert_eq!(
            case(&stock_memory, "subquery BETWEEN bounds")[0],
            "ok [1|1, 2|1, 3|0]",
            "stock premise: BETWEEN compares row values"
        );
        let dml = case(&stock_memory, "DML positions that size a star subquery by its text");
        assert!(
            dml[..dml.len() - 2]
                .iter()
                .all(|outcome| outcome.starts_with("error ")),
            "stock premise: every DML position here refuses: {dml:?}"
        );
        assert_eq!(
            dml[9], "error sub-select returns 2 columns - expected 1",
            "stock premise: a scalar position expands the star"
        );
        assert_eq!(
            case(&stock_memory, "DML that stock accepts")[9],
            "ok [3]",
            "stock premise: two star subqueries have the same written size"
        );
        assert_eq!(
            case(&stock_memory, "all-aggregate row"),
            ["ok [1]", "ok [3]"],
            "stock premise: the control's answer"
        );

        let mut failures = Vec::new();
        for file in [false, true] {
            let stock = if file {
                stock_results(Some(dir.path()))
            } else {
                stock_memory.clone()
            };
            for prepared in [false, true] {
                let fsqlite = fsqlite_results(file.then_some(dir.path()), prepared).await;
                for (((label, statements), stock), fsqlite) in
                    CASES.iter().zip(&stock).zip(&fsqlite)
                {
                    for ((sql, stock), fsqlite) in statements.iter().zip(stock).zip(fsqlite) {
                        if stock != fsqlite {
                            failures.push(format!(
                                "file={file} prepared={prepared} [{label}] `{sql}`\n  \
                                 stock:   {stock}\n  fsqlite: {fsqlite}"
                            ));
                        }
                    }
                }
            }
        }

        // A volatile subquery runs once: the row it picked always matches
        // exactly one row of t.
        for file in [false, true] {
            for prepared in [false, true] {
                let path = dir.path().join(format!("random_{prepared}.db"));
                let conn = fsqlite_open(file.then_some(path.as_path())).await;
                for sql in [RANDOM_ROW, RANDOM_ROW_NESTED] {
                    for run in 0..50 {
                        let outcome = fsqlite_run(&conn, sql, prepared).await;
                        if outcome != "ok [1]" {
                            failures.push(format!(
                                "file={file} prepared={prepared} run {run} `{sql}`: {outcome}"
                            ));
                            break;
                        }
                    }
                }
            }
        }

        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// Prepared SELECTs, the parameters they run with, and stock's rows before
/// and after [`RERUN_CHANGE`].
const RERUNS: &[(&str, &[i64], &str, &str)] = &[
    (
        "SELECT a FROM t WHERE (a, b) = (SELECT max(a), b FROM t)",
        &[],
        "3",
        "9",
    ),
    (
        "SELECT a FROM t WHERE a = 1 OR (a, b) = (SELECT * FROM t ORDER BY a DESC LIMIT 1) \
         ORDER BY a",
        &[],
        "1, 3",
        "1, 9",
    ),
    (
        "SELECT a FROM t WHERE (a, b) = (SELECT max(a), b FROM t WHERE a < ?1)",
        &[3],
        "2",
        "2",
    ),
    (
        "SELECT a FROM t WHERE (a, b) = (SELECT max(a), b FROM t WHERE a > ?1)",
        &[1],
        "3",
        "9",
    ),
    (
        "SELECT x.a FROM t AS x WHERE EXISTS (SELECT 1 FROM t AS o WHERE o.a = x.a \
         AND (o.a, o.b) = (SELECT max(a), b FROM t WHERE a > ?1))",
        &[1],
        "3",
        "9",
    ),
    (
        "SELECT (9, 'n') = (SELECT max(a), b FROM t)",
        &[],
        "0",
        "1",
    ),
];

const RERUN_CHANGE: &str = "INSERT INTO t VALUES (9, 'n')";

/// A prepared SELECT runs its row-value subqueries again on each execution,
/// with that execution's data and parameters: none keeps the row an earlier
/// execution, or the prepare, read.
#[test]
fn a_prepared_select_runs_its_row_value_subqueries_on_each_execution() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut failures = Vec::new();
        for file in [false, true] {
            for (index, (sql, params, before, after)) in RERUNS.iter().enumerate() {
                let stock = stock_open(None);
                let mut stock_statement = stock.prepare(sql).unwrap();
                let path = dir.path().join(format!("rerun_{index}.db"));
                let conn = fsqlite_open(file.then_some(path.as_path())).await;
                let statement = conn.prepare(sql).await.unwrap();
                let bound: Vec<fsqlite_types::SqliteValue> = params
                    .iter()
                    .map(|value| fsqlite_types::SqliteValue::Integer(*value))
                    .collect();
                for (run, expected) in [before, before, after].into_iter().enumerate() {
                    if run == 2 {
                        stock.execute(RERUN_CHANGE, []).unwrap();
                        conn.execute(RERUN_CHANGE).await.unwrap();
                    }
                    let stock_rows: Vec<String> = stock_statement
                        .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                            Ok(stock_value(row.get_ref_unwrap(0)))
                        })
                        .unwrap()
                        .collect::<Result<_, _>>()
                        .unwrap();
                    assert_eq!(
                        stock_rows.join(", "),
                        **expected,
                        "stock premise, run {run}: {sql}"
                    );
                    let outcome = match statement.query_with_params(&bound).await {
                        Ok(rows) => rows
                            .iter()
                            .map(|row| fsqlite_value(&row.values()[0]))
                            .collect::<Vec<_>>()
                            .join(", "),
                        Err(error) => format!("error {error}"),
                    };
                    if outcome != **expected {
                        failures.push(format!(
                            "file={file} run {run} `{sql}`\n  stock:   {expected}\n  \
                             fsqlite: {outcome}"
                        ));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
