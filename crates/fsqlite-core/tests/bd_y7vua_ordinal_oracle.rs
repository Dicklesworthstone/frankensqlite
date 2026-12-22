//! bd-y7vua: ORDER BY and GROUP BY ordinals answer as the pinned oracle
//! (bundled SQLite 3.54.1) does. Stock strips a term's top-level COLLATE
//! wrappers and follows unary `+` / `-` down to an integer literal that fits a
//! 32-bit `int` (`sqlite3ExprIsInteger`); only such a term is an ordinal. Any
//! other integer (`2147483648`, `0x80000000`) is a constant, a parameter is
//! never an ordinal, and a GROUP BY ordinal is replaced by a copy of the
//! result expression it names (resolveAlias), keeping the term's outermost
//! COLLATE. A copy holding an aggregate is rejected ("aggregate functions are
//! not allowed in the GROUP BY clause") unless that COLLATE hides it, when
//! code generation reports "misuse of aggregate: NAME()"; a window function
//! there is "misuse of window function NAME()".
//!
//! Each statement runs on FrankenSQLite as a one-shot query and as a prepared
//! statement queried twice, in memory and in a reopened file (where the GROUP
//! BY storage substrate takes aggregate queries), and must give stock's
//! answer: in order where an ORDER BY is the subject, else as a sorted
//! multiset. Stock's answer is pinned, and bare ordinals, out-of-range and
//! negative ordinals, arithmetic terms and scalar `max` are controls.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::{Value, ValueRef};

struct Case {
    query: &'static str,
    /// Bound integer parameters, in order.
    params: &'static [i64],
    /// Whether the row order is part of the answer.
    ordered: bool,
    /// Stock's answer, pinned so a moved oracle cannot pass unnoticed.
    pinned: &'static str,
}

const fn rows(query: &'static str, pinned: &'static str) -> Case {
    Case {
        query,
        params: &[],
        ordered: false,
        pinned,
    }
}

const fn ordered(query: &'static str, pinned: &'static str) -> Case {
    Case {
        query,
        params: &[],
        ordered: true,
        pinned,
    }
}

const fn bound(query: &'static str, params: &'static [i64], pinned: &'static str) -> Case {
    Case {
        query,
        params,
        ordered: true,
        pinned,
    }
}

const SETUP: &[&str] = &[
    "CREATE TABLE t(a, b)",
    "INSERT INTO t VALUES (1, 'x'), (2, 'y'), (2, 'z')",
    "CREATE TABLE u(s TEXT)",
    "INSERT INTO u VALUES ('a'), ('A'), ('b')",
    "CREATE TABLE v(s TEXT COLLATE nocase)",
    "INSERT INTO v VALUES ('a'), ('A'), ('b')",
    // `b` follows `a`, so a bare `b` is the same whichever row a group keeps.
    "CREATE TABLE w(a, b)",
    "INSERT INTO w VALUES (1, 'x'), (2, 'y'), (2, 'y')",
    "CREATE VIEW grouped AS SELECT a, count(*) AS c FROM t GROUP BY +1",
    "CREATE TABLE copied(a, c)",
    "INSERT INTO copied SELECT a, count(*) FROM t GROUP BY 1 COLLATE nocase",
    // A trigger's NEW value is a column to stock, never an ordinal.
    "CREATE TABLE src(a)",
    "CREATE TABLE trig_log(n)",
    "CREATE TRIGGER trig AFTER INSERT ON src BEGIN \
     INSERT INTO trig_log SELECT count(*) FROM t GROUP BY +new.a; \
     INSERT INTO trig_log SELECT a FROM t ORDER BY +new.a, a DESC LIMIT 1; \
     INSERT INTO trig_log SELECT count(*) FROM t GROUP BY new.a COLLATE nocase; END",
    "INSERT INTO src VALUES (1)",
];

const GROUP_BY_CASES: &[Case] = &[
    // A signed, hex or COLLATE-wrapped ordinal names the result column.
    rows("SELECT a, count(*) FROM t GROUP BY +1", "1|1;2|2"),
    rows("SELECT a, count(*) FROM t GROUP BY -(-1)", "1|1;2|2"),
    rows("SELECT a, count(*) FROM t GROUP BY 0x1", "1|1;2|2"),
    rows(
        "SELECT a, count(*) FROM t GROUP BY 1 COLLATE nocase",
        "1|1;2|2",
    ),
    rows("SELECT *, count(*) FROM w GROUP BY +1", "1|'x'|1;2|'y'|2"),
    // The term's COLLATE stays on the copy and decides the groups.
    rows(
        "SELECT s, max(s), count(*) FROM u GROUP BY 1 COLLATE nocase",
        "'a'|'a'|2;'b'|'b'|1",
    ),
    rows(
        "SELECT s, max(s), count(*) FROM v GROUP BY 1 COLLATE binary",
        "'A'|'A'|1;'a'|'a'|1;'b'|'b'|1",
    ),
    rows(
        "SELECT s, max(s), count(*) FROM v GROUP BY +1",
        "'a'|'a'|2;'b'|'b'|1",
    ),
    rows(
        "SELECT c FROM (SELECT s, count(*) AS c FROM u GROUP BY 1 COLLATE nocase)",
        "1;2",
    ),
    // Nested selects, a view, a CTE, a compound arm, HAVING, INSERT ... SELECT.
    rows(
        "SELECT * FROM (SELECT a, count(*) AS c FROM t GROUP BY +1)",
        "1|1;2|2",
    ),
    rows(
        "WITH g AS (SELECT a, count(*) AS c FROM t GROUP BY +1) SELECT * FROM g",
        "1|1;2|2",
    ),
    rows(
        "SELECT a FROM t WHERE a IN (SELECT a FROM t GROUP BY +1 HAVING count(*) > 1)",
        "2;2",
    ),
    rows(
        "SELECT a, count(*) FROM t GROUP BY +1 UNION ALL SELECT 9, 9",
        "1|1;2|2;9|9",
    ),
    rows("SELECT a, count(*) FROM t GROUP BY +1 HAVING a > 1", "2|2"),
    rows("SELECT * FROM grouped", "1|1;2|2"),
    rows("SELECT * FROM copied", "1|1;2|2"),
    // An integer that does not fit 32 bits is a constant: one group.
    rows("SELECT count(*), max(a) FROM t GROUP BY 2147483648", "3|2"),
    rows("SELECT count(*) FROM t GROUP BY 4294967297", "3"),
    rows("SELECT count(*) FROM t GROUP BY 0x80000000", "3"),
    rows("SELECT 1 GROUP BY 2147483648", "1"),
    // A copied aggregate or window function is rejected, whatever the rows.
    rows(
        "SELECT a, count(*) FROM t GROUP BY 2",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT a, count(*) FROM t GROUP BY +2",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT a, count(*) FROM t WHERE 0 GROUP BY 2",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT *, count(*) FROM t GROUP BY 3",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT count(*), * FROM t GROUP BY 1",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT a, count(*) FROM t GROUP BY 2 COLLATE nocase, 2",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT * FROM (SELECT a, count(*) FROM t GROUP BY 2)",
        "ERR aggregate functions are not allowed in the GROUP BY clause",
    ),
    rows(
        "SELECT a, count(*) FROM t GROUP BY 2 COLLATE nocase",
        "ERR misuse of aggregate: count()",
    ),
    rows(
        "SELECT a, count(*) + max(a) FROM t GROUP BY 2 COLLATE nocase",
        "ERR misuse of aggregate: max()",
    ),
    rows(
        "SELECT a, sum(a) OVER () FROM t GROUP BY 2",
        "ERR misuse of window function sum()",
    ),
    // Controls: a bare ordinal, an arithmetic term, scalar max, and range.
    rows("SELECT a, count(*) FROM t GROUP BY 1", "1|1;2|2"),
    rows("SELECT count(*) FROM t GROUP BY 1 + 0", "3"),
    rows("SELECT count(*), max(a, 5) FROM t GROUP BY 2", "3|5"),
    rows(
        "SELECT a, count(*) FROM t GROUP BY 3",
        "ERR 1st GROUP BY term out of range - should be between 1 and 2",
    ),
];

const ORDER_BY_CASES: &[Case] = &[
    ordered(
        "SELECT a, b FROM t ORDER BY 2147483648, b DESC",
        "2|'z';2|'y';1|'x'",
    ),
    ordered(
        "SELECT a, b FROM t ORDER BY +1 DESC, 2",
        "2|'y';2|'z';1|'x'",
    ),
    ordered(
        "SELECT a, b FROM t ORDER BY 2 COLLATE nocase DESC",
        "2|'z';2|'y';1|'x'",
    ),
    ordered(
        "SELECT a, count(*) FROM t GROUP BY a ORDER BY 2147483648, 1 DESC",
        "2|2;1|1",
    ),
    ordered(
        "SELECT a, count(*) FROM t GROUP BY 1 HAVING count(*) > 1 ORDER BY +1",
        "2|2",
    ),
    ordered("SELECT 1 ORDER BY 2147483648", "1"),
    ordered(
        "SELECT 4294967297 UNION SELECT 1 ORDER BY 4294967297",
        "1;4294967297",
    ),
    ordered(
        "SELECT 1 AS a UNION SELECT 2 ORDER BY 2147483648",
        "ERR 1st ORDER BY term does not match any column in the result set",
    ),
    ordered(
        "SELECT 2 UNION ALL SELECT 1 ORDER BY +(1 COLLATE nocase)",
        "ERR 1st ORDER BY term does not match any column in the result set",
    ),
    // A constant sort key over a FROM subquery or a join, beside a real key.
    ordered(
        "SELECT x FROM (SELECT 3 AS x UNION ALL SELECT 1 UNION ALL SELECT 2) \
         ORDER BY 2147483648",
        "3;1;2",
    ),
    ordered(
        "SELECT a.b FROM t AS a JOIN t AS c USING (b) ORDER BY 2147483648, a.b DESC",
        "'z';'y';'x'",
    ),
    ordered(
        "SELECT a.a, c.b FROM t AS a JOIN t AS c USING (b) ORDER BY 0x80000000, 2 DESC",
        "2|'z';2|'y';1|'x'",
    ),
    rows(
        "SELECT a.b FROM t AS a JOIN t AS c USING (b) ORDER BY 2147483648",
        "'x';'y';'z'",
    ),
    ordered(
        "SELECT a.b FROM t AS a JOIN t AS c USING (b) ORDER BY +1 DESC",
        "'z';'y';'x'",
    ),
    // A signed ordinal in a row-value subquery names that subquery's column.
    ordered(
        "SELECT (1, 'x') = (SELECT a, b FROM t ORDER BY +1 LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT (2, 'z') = (SELECT a, b FROM t ORDER BY +2 DESC LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT (2, 'z') IN (SELECT a, b FROM t ORDER BY +2 DESC LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT (1, 'x') IN (SELECT a, b FROM t ORDER BY 2147483648, a LIMIT 1)",
        "1",
    ),
    // A row-value comparison splits the subquery per column (bd-gqh0s),
    // which must keep a non-ordinal integer and a sign over COLLATE constant.
    ordered(
        "SELECT (1, 'x') = (SELECT a, b FROM t ORDER BY 2147483648, a LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT (2, 'z') = (SELECT a, b FROM t ORDER BY 2147483648, 2 DESC LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT (1, 'x') = (SELECT a, b FROM t ORDER BY +(2 COLLATE nocase) LIMIT 1)",
        "1",
    ),
    // Controls.
    ordered(
        "SELECT (2, 'z') IN (SELECT a, b FROM t ORDER BY 2 DESC LIMIT 1)",
        "1",
    ),
    ordered(
        "SELECT a.b FROM t AS a JOIN t AS c USING (b) ORDER BY 1 COLLATE nocase DESC",
        "'z';'y';'x'",
    ),
    ordered("SELECT 2 UNION ALL SELECT 1 ORDER BY +1", "1;2"),
    ordered(
        "SELECT 2 UNION ALL SELECT 1 ORDER BY 1 COLLATE nocase",
        "1;2",
    ),
    ordered(
        "SELECT a FROM t ORDER BY -1",
        "ERR 1st ORDER BY term out of range - should be between 1 and 1",
    ),
    ordered(
        "SELECT a FROM t ORDER BY 0x7fffffff",
        "ERR 1st ORDER BY term out of range - should be between 1 and 1",
    ),
];

/// A bound parameter or a trigger's NEW value is never an ordinal, even when
/// it holds one.
const PARAMETER_CASES: &[Case] = &[
    rows("SELECT n FROM trig_log", "2;3;3"),
    bound("SELECT count(*) FROM t GROUP BY ?1", &[1], "3"),
    bound("SELECT count(*) FROM t GROUP BY +?1", &[1], "3"),
    bound(
        "SELECT count(*) FROM t GROUP BY ?1 COLLATE nocase",
        &[2],
        "3",
    ),
    bound(
        "SELECT a, b FROM t ORDER BY ?1, b DESC",
        &[1],
        "2|'z';2|'y';1|'x'",
    ),
    bound(
        "SELECT a, b FROM t ORDER BY +?1, b DESC",
        &[1],
        "2|'z';2|'y';1|'x'",
    ),
    // Nor is a subquery, whose value is folded in before the term is read.
    rows("SELECT count(*) FROM t GROUP BY (SELECT 1)", "3"),
    rows(
        "SELECT a, count(*) FROM t GROUP BY (SELECT 1), a",
        "1|1;2|2",
    ),
    rows("SELECT (SELECT count(*) FROM t GROUP BY (SELECT 1))", "3"),
    ordered(
        "SELECT b, a FROM t ORDER BY (SELECT 2), b DESC",
        "'z'|2;'y'|2;'x'|1",
    ),
    ordered(
        "SELECT b FROM t ORDER BY +(SELECT 9) COLLATE nocase, b DESC",
        "'z';'y';'x'",
    ),
    ordered(
        "SELECT b FROM t WHERE a IN (SELECT count(*) FROM t GROUP BY (SELECT 1), a) ORDER BY b",
        "'x';'y';'z'",
    ),
    ordered(
        "SELECT a FROM t UNION SELECT 5 ORDER BY (SELECT 1)",
        "ERR 1st ORDER BY term does not match any column in the result set",
    ),
    // A LIMIT and an OFFSET read from subqueries.
    ordered(
        "SELECT b FROM t ORDER BY b DESC LIMIT (SELECT 2) OFFSET (SELECT 1)",
        "'y';'x'",
    ),
];

/// TEXT by its exact bytes: quoted when UTF-8, else the byte list.
fn text_repr(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => format!("'{text}'"),
        Err(_) => format!("t{bytes:?}"),
    }
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => text_repr(s.as_bytes_direct()),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(t) => text_repr(t),
        ValueRef::Blob(b) => format!("x{b:?}"),
    }
}

fn render(mut rows: Vec<String>, ordered: bool) -> String {
    if !ordered {
        rows.sort();
    }
    rows.join(";")
}

fn frank_outcome(
    rows: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>,
    ordered: bool,
) -> String {
    match rows {
        Ok(rows) => render(
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(frank_text)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect(),
            ordered,
        ),
        Err(error) => format!("ERR {error}"),
    }
}

/// The one-shot answer, then a prepared statement's first and second answer
/// (a statement that fails to prepare answers with that error each time).
async fn frank_outcomes(conn: &Connection, case: &Case, params: &[SqliteValue]) -> [String; 3] {
    let direct = frank_outcome(
        conn.query_with_params(case.query, params).await,
        case.ordered,
    );
    match conn.prepare(case.query).await {
        Ok(statement) => {
            let first = frank_outcome(statement.query_with_params(params).await, case.ordered);
            let second = frank_outcome(statement.query_with_params(params).await, case.ordered);
            [direct, first, second]
        }
        Err(error) => {
            let refused = format!("ERR {error}");
            [direct, refused.clone(), refused]
        }
    }
}

fn stock_outcome(conn: &rusqlite::Connection, case: &Case, params: &[Value]) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(case.query)?;
        let columns = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut fields = Vec::with_capacity(columns);
            for index in 0..columns {
                fields.push(stock_text(row.get_ref(index)?));
            }
            out.push(fields.join("|"));
        }
        Ok(out)
    };
    match run() {
        Ok(rows) => render(rows, case.ordered),
        // A prepare-time error carries a token offset, and rusqlite's Display
        // appends " in <sql> at offset <n>" to it; compare the message alone.
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// Compare every answer of `case` with stock's, recording each disagreement.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    case: &Case,
    storage: &str,
    failures: &mut Vec<String>,
) {
    let frank_params: Vec<SqliteValue> = case
        .params
        .iter()
        .copied()
        .map(SqliteValue::Integer)
        .collect();
    let stock_params: Vec<Value> = case.params.iter().copied().map(Value::Integer).collect();
    let expected = stock_outcome(stock, case, &stock_params);
    assert_eq!(
        expected, case.pinned,
        "stock's answer to `{}` with {:?} moved",
        case.query, case.params
    );
    let [direct, first, second] = frank_outcomes(frank, case, &frank_params).await;
    for (how, got) in [
        ("query", direct),
        ("prepared", first),
        ("prepared again", second),
    ] {
        if got != expected {
            failures.push(format!(
                "{storage} {how} `{}` {:?}: fsqlite {got} / stock {expected}",
                case.query, case.params
            ));
        }
    }
}

async fn setup_both(frank: &Connection, stock: &rusqlite::Connection) {
    for sql in SETUP {
        frank
            .execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
        stock.execute_batch(sql).unwrap();
    }
}

/// Run every case against a pair of in-memory databases and a pair of files
/// reopened after the setup.
async fn run_cases(cases: &[Case]) {
    let mut failures = Vec::new();

    let frank = Connection::open(":memory:").await.unwrap();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    setup_both(&frank, &stock).await;
    for case in cases {
        compare(&frank, &stock, case, "memory", &mut failures).await;
    }

    let dir = tempfile::tempdir().unwrap();
    let frank_path = dir.path().join("frank.db");
    let frank_path = frank_path.to_str().unwrap();
    let stock_path = dir.path().join("stock.db");
    {
        let frank = Connection::open(frank_path).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        setup_both(&frank, &stock).await;
    }
    for case in cases {
        // A fresh connection per case keeps the reopened file's memory
        // mirror unloaded, so the storage-backed paths answer.
        let frank = Connection::open(frank_path).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        compare(&frank, &stock, case, "file", &mut failures).await;
    }

    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn bd_y7vua_group_by_ordinals_match_stock() {
    asupersync::test_utils::run_test(|| async { run_cases(GROUP_BY_CASES).await });
}

#[test]
fn bd_y7vua_order_by_ordinals_match_stock() {
    asupersync::test_utils::run_test(|| async { run_cases(ORDER_BY_CASES).await });
}

#[test]
fn bd_y7vua_bound_parameters_are_not_ordinals() {
    asupersync::test_utils::run_test(|| async { run_cases(PARAMETER_CASES).await });
}
