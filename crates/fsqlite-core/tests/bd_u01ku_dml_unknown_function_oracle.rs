//! bd-u01ku (item 2): an INSERT, UPDATE or DELETE calling a function that does
//! not exist, or with a wrong number of arguments, is refused while it is
//! prepared, with stock SQLite 3.54.1's text: `UPDATE w SET x = nofunc(1)` is
//! "no such function: nofunc". fsqlite raised it only when the VDBE reached
//! the call, as "internal error: no such function: NOFUNC/1".
//!
//! Every statement runs on bundled SQLite 3.54.1 and on fsqlite, on `:memory:`
//! and on a file, executed directly and prepared. Each statement's rows, or
//! its error text, must equal stock's, and is pinned to stock's.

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

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = (|| -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = Vec::new();
        let mut cursor = statement.query([])?;
        while let Some(row) = cursor.next()? {
            rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect(),
            );
        }
        Ok(rows)
    })();
    match result {
        Ok(rows) => format!("rows={rows:?}"),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error: {message}"),
        Err(error) => format!("error: {error}"),
    }
}

/// `sql` on fsqlite, run directly or prepared first: a prepared SELECT is
/// queried, a prepared INSERT, UPDATE or DELETE executed (one with RETURNING
/// queried, for its rows).
async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let result = if prepared {
        match conn.prepare(sql).await {
            Ok(statement)
                if sql.starts_with("SELECT")
                    || sql.starts_with("WITH")
                    || sql.contains("RETURNING") =>
            {
                statement.query().await
            }
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    match result {
        Ok(rows) => {
            let rows: Vec<Vec<String>> = rows
                .iter()
                .map(|row| row.values().iter().map(render_fsqlite).collect())
                .collect();
            format!("rows={rows:?}")
        }
        Err(error) => format!("error: {error}"),
    }
}

const NO_SUCH: &str = "error: no such function: nofunc";
const ABS_ARITY: &str = "error: wrong number of arguments to function abs()";
const READ: &str = "SELECT x, y FROM w ORDER BY x";
const UNCHANGED: &str = "rows=[[\"1\", \"2\"]]";

const SETUP: &[&str] = &[
    "CREATE TABLE w(x, y)",
    "INSERT INTO w VALUES (1, 2)",
    "CREATE TABLE u(k UNIQUE, v)",
    "INSERT INTO u VALUES (1, 2)",
];

const STATEMENTS: &[(&str, &str)] = &[
    // The bead's shape, a name as written, each clause.
    ("UPDATE w SET x = nofunc(1)", NO_SUCH),
    (
        "UPDATE w SET x = NoFunc(1)",
        "error: no such function: NoFunc",
    ),
    ("UPDATE w SET x = 1 WHERE nofunc(x)", NO_SUCH),
    ("UPDATE w SET x = 1 RETURNING nofunc(x)", NO_SUCH),
    ("UPDATE w SET x = (SELECT nofunc(1))", NO_SUCH),
    ("UPDATE w SET x = nofunc(1) WHERE nope", NO_SUCH),
    ("DELETE FROM w WHERE nofunc(x)", NO_SUCH),
    ("DELETE FROM w RETURNING nofunc(x)", NO_SUCH),
    ("INSERT INTO w VALUES (nofunc(1), 2)", NO_SUCH),
    ("INSERT INTO w VALUES (1, 2) RETURNING nofunc(x)", NO_SUCH),
    ("INSERT INTO w SELECT nofunc(1), 2", NO_SUCH),
    // An upsert's DO UPDATE, its WHERE, and one whose row does not conflict.
    (
        "INSERT INTO u VALUES (1, 2) ON CONFLICT(k) DO UPDATE SET v = nofunc(1)",
        NO_SUCH,
    ),
    (
        "INSERT INTO u VALUES (1, 2) ON CONFLICT(k) DO UPDATE SET v = 1 WHERE nofunc(v)",
        NO_SUCH,
    ),
    (
        "INSERT INTO u VALUES (5, 2) ON CONFLICT(k) DO UPDATE SET v = nofunc(1)",
        NO_SUCH,
    ),
    ("SELECT k, v FROM u", "rows=[[\"1\", \"2\"]]"),
    // Wrong argument counts.
    ("UPDATE w SET x = abs(1, 2)", ABS_ARITY),
    ("UPDATE w SET x = abs()", ABS_ARITY),
    ("DELETE FROM w WHERE abs(x, 1)", ABS_ARITY),
    // Nothing ran.
    (READ, UNCHANGED),
    // Negatives: known functions run.
    ("UPDATE w SET x = abs(-3) WHERE length(y) = 1", "rows=[]"),
    (
        "INSERT INTO w VALUES (upper('a'), 4) RETURNING lower(x)",
        "rows=[[\"'a'\"]]",
    ),
    (
        "DELETE FROM w WHERE typeof(x) = 'text' RETURNING abs(y)",
        "rows=[[\"4\"]]",
    ),
    (READ, "rows=[[\"3\", \"2\"]]"),
];

const NO_REGEXP: &str = "error: no such function: REGEXP";
const GLOB_ARITY: &str = "error: wrong number of arguments to function GLOB()";

/// SQLite resolves `v REGEXP p` as a call `regexp(p, v)` while it prepares
/// the statement, and has no function of that name. fsqlite raised it when a
/// row reached the operator, as "internal error: no such function: REGEXP/2",
/// and ran a statement whose rows never did.
const OPERATORS: &[(&str, &str)] = &[
    ("SELECT x REGEXP 'a' FROM w", NO_REGEXP),
    ("SELECT x FROM w WHERE x NOT REGEXP 'a'", NO_REGEXP),
    ("SELECT x FROM w WHERE 0 AND x REGEXP 'a'", NO_REGEXP),
    ("SELECT CASE WHEN 0 THEN x REGEXP 'a' END FROM w", NO_REGEXP),
    ("SELECT max(x REGEXP 'a') FROM w GROUP BY y", NO_REGEXP),
    ("SELECT x FROM w GROUP BY y HAVING x REGEXP 'a'", NO_REGEXP),
    ("SELECT x FROM w ORDER BY x REGEXP 'a'", NO_REGEXP),
    ("SELECT w.x FROM w JOIN u ON w.x REGEXP u.v", NO_REGEXP),
    ("SELECT x, (SELECT v REGEXP w.x FROM u) FROM w", NO_REGEXP),
    (
        "SELECT sum(x) OVER (ORDER BY x REGEXP 'a') FROM w",
        NO_REGEXP,
    ),
    (
        "WITH q AS (SELECT x REGEXP 'a' AS r FROM w) SELECT r FROM q",
        NO_REGEXP,
    ),
    ("SELECT 'x' REGEXP 'x' ESCAPE 'y'", NO_REGEXP),
    // No row to read.
    ("SELECT x REGEXP 'a' FROM w WHERE x > 5", NO_REGEXP),
    ("INSERT INTO w SELECT x REGEXP 'a', y FROM w", NO_REGEXP),
    ("INSERT INTO w VALUES ('x' REGEXP 'a', 1)", NO_REGEXP),
    ("UPDATE w SET y = x REGEXP 'a'", NO_REGEXP),
    ("UPDATE w SET y = 1 WHERE 0 AND x REGEXP 'a'", NO_REGEXP),
    ("UPDATE w SET y = 1 RETURNING x REGEXP 'a'", NO_REGEXP),
    ("DELETE FROM w WHERE x REGEXP 'a'", NO_REGEXP),
    (
        "INSERT INTO u VALUES (5, 2) ON CONFLICT(k) DO UPDATE SET v = k REGEXP 'a'",
        NO_REGEXP,
    ),
    ("CREATE INDEX wi ON w(x REGEXP 'a')", NO_REGEXP),
    ("CREATE INDEX wi ON w(x) WHERE x REGEXP 'a'", NO_REGEXP),
    // A view or trigger may name it; using them may not.
    (
        "CREATE VIEW wr AS SELECT x REGEXP 'a' AS r FROM w",
        "rows=[]",
    ),
    ("SELECT r FROM wr", NO_REGEXP),
    ("SELECT count(*) FROM wr", NO_REGEXP),
    (
        "CREATE TRIGGER ut AFTER INSERT ON u BEGIN UPDATE w SET y = new.k REGEXP 'a'; END",
        "rows=[]",
    ),
    ("INSERT INTO u VALUES (6, 2)", NO_REGEXP),
    ("DROP TRIGGER ut", "rows=[]"),
    ("DROP VIEW wr", "rows=[]"),
    // The pattern is the first argument; the last operand in error is named.
    ("SELECT nope REGEXP 'a' FROM w", NO_REGEXP),
    ("SELECT nofunc(1) REGEXP 'a' FROM w", NO_REGEXP),
    ("SELECT x REGEXP nofunc(1) FROM w", NO_SUCH),
    ("SELECT x REGEXP nope FROM w", "error: no such column: nope"),
    ("SELECT nofunc(1) LIKE 'a' FROM w", NO_SUCH),
    ("SELECT nofunc(1) LIKE nofunc2(1) FROM w", NO_SUCH),
    ("UPDATE w SET y = nofunc(1) LIKE nofunc2(1)", NO_SUCH),
    (
        "SELECT nofunc(1) LIKE 'a' ESCAPE nofunc2(1) FROM w",
        "error: no such function: nofunc2",
    ),
    (
        "UPDATE w SET y = nofunc(1) LIKE 'a' ESCAPE nofunc2(1)",
        "error: no such function: nofunc2",
    ),
    ("SELECT x GLOB 'a' ESCAPE 'b' FROM w", GLOB_ARITY),
    ("UPDATE w SET y = x GLOB 'a' ESCAPE 'b'", GLOB_ARITY),
    (
        "UPDATE w SET y = x MATCH 'a' ESCAPE 'b'",
        "error: wrong number of arguments to function MATCH()",
    ),
    // Nothing ran, and the operators SQLite has work.
    (READ, UNCHANGED),
    ("SELECT k, v FROM u", "rows=[[\"1\", \"2\"]]"),
    (
        "SELECT 'abc' LIKE 'A_c', 'a%c' LIKE 'a\\%c' ESCAPE '\\', 'abc' GLOB 'a*'",
        "rows=[[\"1\", \"1\", \"1\"]]",
    ),
    ("SELECT 0 AND 'x' MATCH 'x'", "rows=[[\"0\"]]"),
];

const COUNT_MISUSE: &str = "error: misuse of aggregate function count()";

/// An aggregate or window call where none may stand is refused at prepare too:
/// a prepared `SELECT count(count(x)) FROM w` answered a row.
const MISPLACED: &[(&str, &str)] = &[
    ("SELECT x FROM w WHERE count(x)", COUNT_MISUSE),
    ("SELECT x FROM w WHERE 0 AND count(x)", COUNT_MISUSE),
    ("SELECT x FROM w WHERE count(x) AND 0", COUNT_MISUSE),
    ("SELECT x FROM w WHERE x = 1 AND count(x) > 1", COUNT_MISUSE),
    (
        "SELECT x FROM w WHERE 0 AND sum(x) OVER ()",
        "error: misuse of window function sum()",
    ),
    (
        "SELECT x FROM w WHERE 0 AND row_number() OVER ()",
        "error: misuse of window function row_number()",
    ),
    (
        "SELECT max(x) FROM w WHERE max(x) > 0",
        "error: misuse of aggregate: max()",
    ),
    (
        "SELECT x FROM w GROUP BY count(x)",
        "error: aggregate functions are not allowed in the GROUP BY clause",
    ),
    ("SELECT count(count(x)) FROM w", COUNT_MISUSE),
    (
        "SELECT * FROM (SELECT x FROM w WHERE 0 AND count(x))",
        COUNT_MISUSE,
    ),
    ("SELECT x FROM w LIMIT count(1)", COUNT_MISUSE),
    ("SELECT x FROM w LIMIT 1 OFFSET count(1)", COUNT_MISUSE),
    (
        "SELECT x FROM w ORDER BY count(x)",
        "error: misuse of aggregate: count()",
    ),
    // A name that does not resolve is the error reported first.
    (
        "SELECT nope FROM w WHERE count(x)",
        "error: no such column: nope",
    ),
    // Where they may stand, prepared or not.
    (
        "SELECT x FROM w GROUP BY x HAVING 0 AND count(x)",
        "rows=[]",
    ),
    (
        "SELECT x FROM w GROUP BY x HAVING count(x) = 1",
        "rows=[[\"1\"]]",
    ),
    (
        "SELECT x FROM w LIMIT (SELECT count(*) FROM u)",
        "rows=[[\"1\"]]",
    ),
    (
        "SELECT x FROM w WHERE 1 = (SELECT count(*) FROM u)",
        "rows=[[\"1\"]]",
    ),
    ("SELECT sum(count(*)) OVER () FROM w", "rows=[[\"1\"]]"),
];

#[test]
fn a_misplaced_aggregate_is_refused_at_prepare() {
    outcomes_match_stock(MISPLACED);
}

#[test]
fn dml_naming_an_unknown_function_is_refused_with_stocks_text() {
    outcomes_match_stock(STATEMENTS);
}

#[test]
fn an_operator_without_a_function_is_refused_like_a_call() {
    outcomes_match_stock(OPERATORS);
}

/// `regexp(pattern, value)`: whether `value` contains `pattern`.
struct ContainsRegexp;

impl fsqlite_func::ScalarFunction for ContainsRegexp {
    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        let found = args[1].to_text().contains(&args[0].to_text());
        Ok(SqliteValue::Integer(i64::from(found)))
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "regexp"
    }
}

/// The same operator once the application has defined regexp().
#[test]
fn a_registered_regexp_answers_the_operator() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        for sql in SETUP {
            conn.execute(sql).await.unwrap();
        }
        let sql = "SELECT 'cab' REGEXP 'a', 'cob' NOT REGEXP 'a' FROM w WHERE x REGEXP '1'";
        assert_eq!(fsqlite_outcome(&conn, sql, false).await, NO_REGEXP);
        conn.register_deterministic_scalar_function(ContainsRegexp);
        for prepared in [false, true] {
            assert_eq!(
                fsqlite_outcome(&conn, sql, prepared).await,
                "rows=[[\"1\", \"1\"]]"
            );
        }
        // One of another arity does not define the operator.
        assert_eq!(
            fsqlite_outcome(&conn, "SELECT 'a' REGEXP 'a' ESCAPE 'b'", false).await,
            "error: wrong number of arguments to function REGEXP()"
        );
    });
}

fn outcomes_match_stock(statements: &[(&str, &str)]) {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        stock.execute_batch(sql).unwrap();
    }
    let expected: Vec<String> = statements
        .iter()
        .map(|(sql, _)| stock_outcome(&stock, sql))
        .collect();
    // Not vacuous: stock gives each pinned outcome.
    for ((sql, pinned), stock_gave) in statements.iter().zip(&expected) {
        assert_eq!(stock_gave, pinned, "stock on `{sql}`");
    }
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = if file_backed {
                    dir.path().join("bd_u01ku.db").to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                for ((sql, _), expected) in statements.iter().zip(&expected) {
                    let got = fsqlite_outcome(&conn, sql, prepared).await;
                    assert_eq!(
                        &got, expected,
                        "file_backed={file_backed} prepared={prepared}: `{sql}`"
                    );
                }
            }
        }
    });
}
