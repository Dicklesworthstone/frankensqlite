//! bd-hav7q — Oracle-parity e2e: NULL semantics / three-valued logic + CASE
//! vs rusqlite (real SQLite).
//!
//! SQLite's three-valued logic is a dense divergence source: `x = NULL` is
//! never true, `NOT IN (.., NULL)` returns NO rows (the classic trap), `IS`/
//! `IS NOT` are the only NULL-safe comparisons, CASE treats a NULL WHEN as
//! "not matched", NULL propagates through arithmetic/concat, `AND`/`OR` follow
//! Kleene logic (`0 AND NULL = 0`, `1 OR NULL = 1`), and aggregates/DISTINCT/
//! GROUP BY each have specific NULL rules. All inputs are fixed.
//!
//! bd-iypxw adds the evaluation order of builtin `coalesce` / `ifnull`: an
//! argument past the first non-NULL one is never evaluated.

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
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

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

/// Scalar (table-less) parity batch.
async fn assert_scalar_parity(queries: &[&str], label: &str) {
    let fconn = Connection::open(":memory:").await.expect("open frank");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    check(&fconn, &rconn, queries, label).await;
}

async fn check(fconn: &Connection, rconn: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(fconn, q).await, sqlite_rows(rconn, q)) {
            (Ok(f), Ok(s)) if f == s => {}
            (Ok(f), Ok(s)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {f:?}\n  csql:  {s:?}"));
            }
            (Err(fe), Ok(s)) => {
                mismatches.push(format!(
                    "FRANK_ERR: {q}\n  frank: ERROR({fe})\n  csql:  {s:?}"
                ));
            }
            (Ok(f), Err(se)) => {
                mismatches.push(format!(
                    "CSQL_ERR: {q}\n  frank: {f:?}\n  csql: ERROR({se})"
                ));
            }
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

async fn setup(stmts: &[&str]) -> (Connection, rusqlite::Connection) {
    let fconn = Connection::open(":memory:").await.expect("open frank");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        fconn
            .execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        rconn
            .execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (fconn, rconn)
}

fn data_table() -> [&'static str; 2] {
    [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1,10),(2,20),(3,NULL),(4,30),(5,NULL)",
    ]
}

#[test]
fn null_equality_is_never_true() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar_parity(
            &[
                "SELECT 1 WHERE NULL = NULL",        // empty
                "SELECT 1 WHERE 1 = NULL",           // empty
                "SELECT NULL = NULL",                // NULL
                "SELECT 1 = NULL",                   // NULL
                "SELECT NULL <> NULL",               // NULL
                "SELECT NULL IS NULL",               // 1
                "SELECT NULL IS NOT NULL",           // 0
                "SELECT 1 IS NULL",                  // 0
                "SELECT NULL IS 1",                  // 0
                "SELECT NULL IS NULL AND 1 IS NULL", // 0
            ],
            "null_equality_is_never_true",
        )
        .await;
    });
}

#[test]
fn not_in_with_null_trap() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&data_table()).await;
        check(
            &f,
            &r,
            &[
                // NOT IN containing NULL -> no rows (classic SQL trap).
                "SELECT id FROM t WHERE v NOT IN (10, NULL) ORDER BY id",
                // IN containing NULL -> matches non-null members; others are NULL (falsy).
                "SELECT id FROM t WHERE v IN (10, NULL) ORDER BY id",
                // NOT IN without NULL behaves normally (NULL v never matches).
                "SELECT id FROM t WHERE v NOT IN (10, 20) ORDER BY id",
                "SELECT id FROM t WHERE v IN (10, 30) ORDER BY id",
                // Scalar NOT IN with NULL -> NULL.
                "SELECT 5 NOT IN (1, 2, NULL)",
                "SELECT 5 IN (1, 2, NULL)",
            ],
            "not_in_with_null_trap",
        )
        .await;
    });
}

#[test]
fn case_three_valued() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar_parity(
            &[
                // NULL WHEN condition is not true -> ELSE.
                "SELECT CASE WHEN NULL THEN 'a' ELSE 'b' END",
                "SELECT CASE WHEN 0 THEN 'a' WHEN NULL THEN 'b' ELSE 'c' END",
                "SELECT CASE WHEN 1 THEN 'a' ELSE 'b' END",
                // No ELSE and no match -> NULL.
                "SELECT CASE WHEN NULL THEN 'a' END",
                // Simple CASE: operand = NULL never matches a WHEN, even WHEN NULL.
                "SELECT CASE NULL WHEN NULL THEN 'match' ELSE 'no' END",
                "SELECT CASE NULL WHEN 1 THEN 'one' ELSE 'no' END",
                "SELECT CASE 1 WHEN 1 THEN 'one' ELSE 'no' END",
                // Result can be NULL.
                "SELECT CASE WHEN 1 THEN NULL ELSE 'b' END",
            ],
            "case_three_valued",
        )
        .await;
    });
}

#[test]
fn coalesce_ifnull_nullif() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar_parity(
            &[
                "SELECT coalesce(NULL, NULL, 7, 8)",
                "SELECT coalesce(NULL, NULL, NULL)",
                "SELECT ifnull(NULL, 'x')",
                "SELECT ifnull(5, 'x')",
                "SELECT nullif('a', 'a')",           // NULL
                "SELECT nullif('a', 'b')",           // 'a'
                "SELECT nullif(NULL, 1)",            // NULL
                "SELECT coalesce(nullif(3, 3), 99)", // 99
            ],
            "coalesce_ifnull_nullif",
        )
        .await;
    });
}

/// Stock's pinned answer to one step of the bd-iypxw keeper.
#[derive(Debug)]
enum Stock {
    Rows(&'static [&'static [&'static str]]),
    Error(&'static str),
}

/// `abs(i64::MIN)` raises "integer overflow" whenever it is evaluated.
const OVERFLOW: &str = "integer overflow";

/// bd-iypxw: stock codes builtin `coalesce` / `ifnull` inline
/// (INLINEFUNC_coalesce): each argument is evaluated only when the call
/// reaches it, so an argument past the first non-NULL one never raises.
/// fsqlite evaluated every argument first on almost every path (VDBE
/// codegen, the FROM-less compiler, the row / grouped / HAVING
/// interpreters), so `coalesce(a, abs(-9223372036854775807 - 1))` raised
/// "integer overflow" for a non-NULL `a` in a SELECT list, WHERE, ORDER BY,
/// LIMIT, GROUP BY, HAVING, a join, a subquery, a CTE, a view, VALUES, a
/// generated column, a CHECK, an index key, INSERT ... SELECT, UPDATE,
/// DELETE, an upsert and a trigger body.
///
/// Negative cases: a reached argument still raises (`coalesce(NULL, ...)`),
/// and an aggregate in an unreached argument still raises its error,
/// because stock finalizes every aggregate of a group before any output
/// expression runs (`coalesce(1, sum(a))` over an overflowing sum).
///
/// Every step pins stock's rows or exact message (live rusqlite 3.54.1),
/// so a comparison cannot pass vacuously. It runs in memory and
/// file-backed and reports every mismatch at once.
#[test]
#[allow(clippy::too_many_lines)]
fn coalesce_ifnull_evaluate_lazily_like_stock_bd_iypxw() {
    asupersync::test_utils::run_test(|| async {
        let steps: &[(&str, Stock)] = &[
            ("CREATE TABLE x(g, a)", Stock::Rows(&[])),
            ("INSERT INTO x VALUES (1, 5), (1, 1)", Stock::Rows(&[])),
            ("CREATE TABLE big(g, a)", Stock::Rows(&[])),
            (
                "INSERT INTO big VALUES (1, 9223372036854775807), (1, 1)",
                Stock::Rows(&[]),
            ),
            ("CREATE TABLE y(b)", Stock::Rows(&[])),
            ("INSERT INTO y VALUES (1)", Stock::Rows(&[])),
            (
                "SELECT coalesce(1, abs(-9223372036854775807 - 1)), \
                 ifnull(1, abs(-9223372036854775807 - 1)), \
                 coalesce(NULL, 2, abs(-9223372036854775807 - 1)), \
                 coalesce(NULL, coalesce(NULL, 3), abs(-9223372036854775807 - 1))",
                Stock::Rows(&[&["1", "1", "2", "3"]]),
            ),
            (
                "SELECT coalesce(NULL, abs(-9223372036854775807 - 1))",
                Stock::Error(OVERFLOW),
            ),
            (
                "SELECT ifnull(NULL, NULL) IS NULL, coalesce(NULL, NULL, NULL) IS NULL, \
                 typeof(coalesce(NULL, 1.5)), typeof(ifnull(NULL, x'01'))",
                Stock::Rows(&[&["1", "1", "'real'", "'blob'"]]),
            ),
            (
                "SELECT g, coalesce(a, abs(-9223372036854775807 - 1)) FROM x ORDER BY a",
                Stock::Rows(&[&["1", "1"], &["1", "5"]]),
            ),
            (
                "SELECT a FROM x WHERE coalesce(a, abs(-9223372036854775807 - 1)) = 5",
                Stock::Rows(&[&["5"]]),
            ),
            (
                "SELECT g, coalesce(max(a), abs(-9223372036854775807 - 1)) FROM x GROUP BY g",
                Stock::Rows(&[&["1", "5"]]),
            ),
            (
                "SELECT g FROM x GROUP BY g \
                 HAVING coalesce(max(a), abs(-9223372036854775807 - 1))",
                Stock::Rows(&[&["1"]]),
            ),
            (
                "SELECT x.g, coalesce(max(x.a), abs(-9223372036854775807 - 1)) \
                 FROM x JOIN y ON y.b = x.g GROUP BY x.g",
                Stock::Rows(&[&["1", "5"]]),
            ),
            (
                "SELECT (SELECT coalesce(x.a, abs(-9223372036854775807 - 1)) FROM y) \
                 FROM x ORDER BY 1",
                Stock::Rows(&[&["1"], &["5"]]),
            ),
            (
                "SELECT a FROM x ORDER BY coalesce(a, abs(-9223372036854775807 - 1))",
                Stock::Rows(&[&["1"], &["5"]]),
            ),
            (
                "SELECT coalesce(a, abs(-9223372036854775807 - 1)), \
                 row_number() OVER (ORDER BY a) FROM x ORDER BY a",
                Stock::Rows(&[&["1", "1"], &["5", "2"]]),
            ),
            // An unreached aggregate is still finalized, and raises.
            (
                "SELECT coalesce(1, sum(a)) FROM big",
                Stock::Error(OVERFLOW),
            ),
            (
                "SELECT g, coalesce(1, sum(a)) FROM big GROUP BY g",
                Stock::Error(OVERFLOW),
            ),
            (
                "SELECT g FROM big GROUP BY g HAVING coalesce(1, sum(a))",
                Stock::Error(OVERFLOW),
            ),
            (
                "SELECT coalesce(max(a), 7) FROM x WHERE 0",
                Stock::Rows(&[&["7"]]),
            ),
            (
                "SELECT 1 LIMIT coalesce(1, abs(-9223372036854775807 - 1))",
                Stock::Rows(&[&["1"]]),
            ),
            (
                "SELECT v FROM (WITH c AS \
                 (SELECT coalesce(1, abs(-9223372036854775807 - 1)) AS v) SELECT v FROM c)",
                Stock::Rows(&[&["1"]]),
            ),
            (
                "SELECT * FROM (VALUES (coalesce(1, abs(-9223372036854775807 - 1))), (2))",
                Stock::Rows(&[&["1"], &["2"]]),
            ),
            (
                "CREATE VIEW vw AS SELECT coalesce(1, abs(-9223372036854775807 - 1)) AS v",
                Stock::Rows(&[]),
            ),
            ("SELECT v FROM vw", Stock::Rows(&[&["1"]])),
            (
                "CREATE TABLE z(a, b AS (coalesce(a, abs(-9223372036854775807 - 1))), \
                 c AS (coalesce(a, abs(-9223372036854775807 - 1))) STORED, \
                 CHECK (coalesce(a, abs(-9223372036854775807 - 1))))",
                Stock::Rows(&[]),
            ),
            (
                "CREATE INDEX zi ON z(coalesce(a, abs(-9223372036854775807 - 1)))",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO z(a) VALUES (1)", Stock::Rows(&[])),
            (
                "INSERT INTO z(a) SELECT coalesce(2, abs(-9223372036854775807 - 1))",
                Stock::Rows(&[]),
            ),
            (
                "UPDATE z SET a = coalesce(a, abs(-9223372036854775807 - 1)) + 10",
                Stock::Rows(&[]),
            ),
            (
                "SELECT a, b, c FROM z ORDER BY a",
                Stock::Rows(&[&["11", "11", "11"], &["12", "12", "12"]]),
            ),
            ("CREATE TABLE u(a PRIMARY KEY, b)", Stock::Rows(&[])),
            ("INSERT INTO u VALUES (1, 1)", Stock::Rows(&[])),
            (
                "INSERT INTO u VALUES (1, 2) ON CONFLICT(a) DO UPDATE \
                 SET b = coalesce(excluded.b, abs(-9223372036854775807 - 1))",
                Stock::Rows(&[]),
            ),
            (
                "CREATE TRIGGER tg AFTER INSERT ON y BEGIN \
                 UPDATE u SET b = b + coalesce(new.b, abs(-9223372036854775807 - 1)); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO y VALUES (4)", Stock::Rows(&[])),
            ("SELECT b FROM u", Stock::Rows(&[&["6"]])),
            (
                "DELETE FROM x WHERE coalesce(a, abs(-9223372036854775807 - 1)) = 1",
                Stock::Rows(&[]),
            ),
            ("SELECT a FROM x", Stock::Rows(&[&["5"]])),
            // The SET terms read the old row while each writes its column.
            ("CREATE TABLE s(a, b)", Stock::Rows(&[])),
            ("INSERT INTO s VALUES (1, NULL)", Stock::Rows(&[])),
            (
                "UPDATE s SET a = coalesce(b, a), b = coalesce(a, 9)",
                Stock::Rows(&[]),
            ),
            ("SELECT a, b FROM s", Stock::Rows(&[&["1", "1"]])),
            (
                "CREATE TABLE w(id INTEGER PRIMARY KEY, a, b) WITHOUT ROWID",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (1, 1, NULL)", Stock::Rows(&[])),
            (
                "UPDATE w SET a = coalesce(b, a), b = coalesce(a, 9)",
                Stock::Rows(&[]),
            ),
            ("SELECT a, b FROM w", Stock::Rows(&[&["1", "1"]])),
            // The result carries the chosen argument's JSON subtype, on the
            // coded and the interpreted paths; a plain string argument stays
            // a string, and an unreached json() argument lends none.
            (
                "SELECT json_array(coalesce(NULL, json('[1]'))), \
                 json_array(ifnull(json('[1]'), 2))",
                Stock::Rows(&[&["'[[1]]'", "'[[1]]'"]]),
            ),
            (
                "SELECT json_array(ifnull(nullif(a, 5), json('{\"k\":2}'))), \
                 json_object('x', coalesce(nullif(a, 5), NULL, json('[3]'))) FROM x",
                Stock::Rows(&[&["'[{\"k\":2}]'", "'{\"x\":[3]}'"]]),
            ),
            (
                "SELECT json_array(coalesce(a, json('[1]'))) FROM (SELECT NULL AS a)",
                Stock::Rows(&[&["'[[1]]'"]]),
            ),
            (
                "SELECT json_array(coalesce(max(a), json('[1]'))) FROM (SELECT NULL AS a)",
                Stock::Rows(&[&["'[[1]]'"]]),
            ),
            (
                "SELECT json_array(coalesce(a, json('[1]'))) FROM (SELECT NULL AS a) \
                 GROUP BY a HAVING json_array(coalesce(a, json('[1]'))) IS NOT NULL",
                Stock::Rows(&[&["'[[1]]'"]]),
            ),
            (
                "SELECT json_array(coalesce(json_extract('{\"k\":[5]}', '$.k'), 1)) \
                 FROM (SELECT 1 AS a)",
                Stock::Rows(&[&["'[[5]]'"]]),
            ),
            (
                "SELECT json_group_array(coalesce(a, json('[1]'))) \
                 FROM (SELECT NULL AS a UNION ALL SELECT '[2]')",
                Stock::Rows(&[&["'[[1],\"[2]\"]'"]]),
            ),
            (
                "SELECT json_array(coalesce(coalesce(NULL, json('[1]')), 2)), \
                 json_array(ifnull(a, json('{}'))) FROM (SELECT NULL AS a)",
                Stock::Rows(&[&["'[[1]]'", "'[{}]'"]]),
            ),
            (
                "SELECT json_array(coalesce(a, '[1]')) FROM (SELECT NULL AS a)",
                Stock::Rows(&[&["'[\"[1]\"]'"]]),
            ),
            (
                "SELECT json_array(coalesce('[2]', json('[1]'))), \
                 json_array(coalesce(a, '[2]', json('[1]'))) FROM (SELECT NULL AS a)",
                Stock::Rows(&[&["'[\"[2]\"]'", "'[\"[2]\"]'"]]),
            ),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            let mut mismatches = Vec::new();
            for (sql, pinned) in steps {
                let is_query = sql.starts_with("SELECT");
                let stock = if is_query {
                    sqlite_rows(&rconn, sql)
                } else {
                    rconn
                        .execute_batch(sql)
                        .map(|()| Vec::new())
                        .map_err(|e| e.to_string())
                };
                let pinned_holds = match (pinned, &stock) {
                    (Stock::Rows(rows), Ok(got)) => {
                        got.len() == rows.len()
                            && got.iter().zip(rows.iter()).all(|(got, row)| {
                                got.len() == row.len()
                                    && got.iter().zip(row.iter()).all(|(g, r)| g == r)
                            })
                    }
                    (Stock::Error(message), Err(err)) => err == message,
                    _ => false,
                };
                assert!(
                    pinned_holds,
                    "stock answer changed for `{sql}`: {stock:?}, pinned {pinned:?}"
                );
                let frank = if is_query {
                    frank_rows(&fconn, sql).await
                } else {
                    fconn
                        .execute(sql)
                        .await
                        .map(|_| Vec::new())
                        .map_err(|e| e.to_string())
                };
                if frank != stock {
                    mismatches.push(format!(
                        "(file_backed={file_backed}) `{sql}`\n  frank: {frank:?}\n  stock: {stock:?}"
                    ));
                }
            }
            assert!(
                mismatches.is_empty(),
                "bd-iypxw: {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}

/// An application `coalesce` that answers 42, to show that it replaced the
/// builtin.
struct AppCoalesce;

impl fsqlite_func::ScalarFunction for AppCoalesce {
    fn invoke(&self, _args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(42))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn name(&self) -> &str {
        "coalesce"
    }
}

/// bd-iypxw control: a `coalesce` the application registers replaces the
/// builtin (stock's sqlite3FindFunction prefers the connection's function)
/// and is an ordinary call, whose every argument is evaluated before it
/// runs. So an erroring argument raises even past a non-NULL one: the lazy
/// form belongs to the builtin only. fsqlite only: rusqlite here is built
/// without its `functions` feature, so this one is not a live comparison.
#[test]
fn application_coalesce_stays_an_ordinary_call_bd_iypxw() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open frank");
        conn.execute("CREATE TABLE x(a)").await.expect("create");
        conn.execute("INSERT INTO x VALUES (1)")
            .await
            .expect("insert");
        // Before registration the builtin is lazy.
        assert_eq!(
            frank_rows(&conn, "SELECT coalesce(1, abs(-9223372036854775807 - 1))").await,
            Ok(vec![vec!["1".to_owned()]])
        );
        conn.register_deterministic_scalar_function(AppCoalesce);
        assert_eq!(
            frank_rows(&conn, "SELECT coalesce(1, 2), coalesce(a, 3) FROM x").await,
            Ok(vec![vec!["42".to_owned(), "42".to_owned()]])
        );
        for sql in [
            "SELECT coalesce(1, abs(-9223372036854775807 - 1))",
            "SELECT coalesce(a, abs(-9223372036854775807 - 1)) FROM x",
            "SELECT a FROM x WHERE coalesce(a, abs(-9223372036854775807 - 1))",
        ] {
            assert_eq!(
                frank_rows(&conn, sql).await,
                Err(OVERFLOW.to_owned()),
                "`{sql}`"
            );
        }
    });
}

#[test]
fn null_in_arithmetic_and_concat() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar_parity(
            &[
                "SELECT 1 + NULL",
                "SELECT NULL * 0",
                "SELECT NULL / 2",
                "SELECT NULL % 3",
                "SELECT -NULL",
                "SELECT 'a' || NULL || 'b'",
                "SELECT NULL < 1",
                "SELECT NULL > 1",
                "SELECT NULL BETWEEN 1 AND 10",
                "SELECT 5 BETWEEN NULL AND 10",
                "SELECT abs(NULL)",
            ],
            "null_in_arithmetic_and_concat",
        )
        .await;
    });
}

#[test]
fn null_kleene_boolean_logic() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar_parity(
            &[
                "SELECT 0 AND NULL",    // 0 (false dominates)
                "SELECT 1 AND NULL",    // NULL
                "SELECT NULL AND 0",    // 0
                "SELECT NULL AND 1",    // NULL
                "SELECT 1 OR NULL",     // 1 (true dominates)
                "SELECT 0 OR NULL",     // NULL
                "SELECT NULL OR 0",     // NULL
                "SELECT NOT NULL",      // NULL
                "SELECT NULL AND NULL", // NULL
                "SELECT NULL OR NULL",  // NULL
            ],
            "null_kleene_boolean_logic",
        )
        .await;
    });
}

#[test]
fn null_aggregate_distinct_groupby() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&data_table()).await;
        check(
            &f,
            &r,
            &[
                // count(*) counts all rows; count(col) skips NULL.
                "SELECT count(*), count(v) FROM t",
                // sum skips NULL; sum of all-NULL is NULL; total of all-NULL is 0.0.
                "SELECT sum(v), avg(v), total(v) FROM t",
                "SELECT sum(v) FROM t WHERE v IS NULL",
                "SELECT total(v) FROM t WHERE v IS NULL",
                // DISTINCT treats NULLs as equal -> a single NULL.
                "SELECT count(DISTINCT v) FROM t",
                "SELECT v FROM t GROUP BY v ORDER BY v",
                // GROUP BY collapses the two NULL rows into one group.
                "SELECT v, count(*) FROM t GROUP BY v ORDER BY v",
                // max/min ignore NULLs.
                "SELECT max(v), min(v) FROM t",
            ],
            "null_aggregate_distinct_groupby",
        )
        .await;
    });
}

#[test]
fn null_exists_and_correlated() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE a (id INTEGER PRIMARY KEY, v INTEGER)",
            "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO a VALUES (1,10),(2,NULL),(3,30)",
            "INSERT INTO b VALUES (1,10),(2,NULL)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                // EXISTS is two-valued (true/false), unaffected by NULL rows.
                "SELECT id FROM a WHERE EXISTS (SELECT 1 FROM b WHERE b.v = a.v) ORDER BY id",
                // NOT EXISTS.
                "SELECT id FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.v = a.v) ORDER BY id",
                // Correlated NOT IN against a column containing NULL -> trap (no rows).
                "SELECT id FROM a WHERE v NOT IN (SELECT v FROM b) ORDER BY id",
                // IN against subquery with NULL.
                "SELECT id FROM a WHERE v IN (SELECT v FROM b) ORDER BY id",
            ],
            "null_exists_and_correlated",
        )
        .await;
    });
}
