//! bd-qhml0 — Oracle-parity e2e: UPDATE / DELETE statement semantics vs rusqlite.
//!
//! Covers the SQL-level semantics of mutation statements (autocommit, the
//! BEGIN-CONCURRENT-promoted default path): self-referencing SET expressions
//! (`x = x + 1`), multi-column SET, CASE in SET, UPDATE with no WHERE (all
//! rows), a correlated subquery in SET, `UPDATE ... FROM` (SQLite 3.33+),
//! rewriting the INTEGER PRIMARY KEY / rowid, and DELETE with WHERE, with a
//! subquery predicate, and with no WHERE. Each scenario runs the DDL/DML
//! asserting per-statement agreement with rusqlite, then compares the resulting
//! table state. `UPDATE ... FROM` is isolated so a divergence there is clean.
#![recursion_limit = "512"]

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

/// Stock's own message, without the statement text and offset rusqlite adds.
fn stock_error(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_error)?;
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
    .map_err(stock_error)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_error)
}

async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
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

#[test]
fn update_self_ref_and_multi_column() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
                "INSERT INTO t VALUES (1,10,'x'),(2,20,'y'),(3,30,'z')",
                "UPDATE t SET a = a + 5 WHERE id = 2",
                "UPDATE t SET b = 'Z', a = a * 2 WHERE id = 3",
            ],
            &["SELECT id, a, b FROM t ORDER BY id"], // (1,10,x),(2,25,y),(3,60,Z)
            "update_self_ref_and_multi_column",
        )
        .await;
    });
}

#[test]
fn update_all_rows_and_case() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)",
                "INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4)",
                "UPDATE t SET n = n * n", // no WHERE -> all rows
                "UPDATE t SET n = CASE WHEN n > 5 THEN n ELSE 0 END",
            ],
            &["SELECT id, n FROM t ORDER BY id"], // 0,0,9,16
            "update_all_rows_and_case",
        )
        .await;
    });
}

#[test]
fn update_correlated_subquery_set() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, cat TEXT, v INTEGER)",
                "INSERT INTO t VALUES (1,'a',1),(2,'a',2),(3,'b',10),(4,'b',20)",
                // Set each row's v to the per-category max (correlated to the same table).
                "UPDATE t SET v = (SELECT max(v) FROM t t2 WHERE t2.cat = t.cat)",
            ],
            &["SELECT id, cat, v FROM t ORDER BY id"], // a->2, b->20
            "update_correlated_subquery_set",
        )
        .await;
    });
}

#[test]
fn update_rewrites_integer_primary_key() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20)",
                "UPDATE t SET id = 5 WHERE id = 1",
            ],
            &["SELECT id, a FROM t ORDER BY id"], // (2,20),(5,10)
            "update_rewrites_integer_primary_key",
        )
        .await;
    });
}

#[test]
fn update_multicol_set_row_value_literals() {
    // bd-cz9o6: multi-column SET (a, b) = (e1, e2) with a parenthesized
    // row-value of scalar expressions (SQLite 3.15+).
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
                "INSERT INTO t VALUES (1,10,100),(2,20,200),(3,30,300)",
                "UPDATE t SET (a, b) = (99, 999) WHERE id = 1",
                // RHS elements may be arbitrary scalar expressions, incl. the row's
                // own columns (read of the pre-update value, SQLite semantics).
                "UPDATE t SET (a, b) = (b + 1, a + 1) WHERE id = 2",
            ],
            &["SELECT id, a, b FROM t ORDER BY id"], // (1,99,999),(2,201,21),(3,30,300)
            "update_multicol_set_row_value_literals",
        )
        .await;
    });
}

#[test]
fn update_multicol_set_subquery_scalar() {
    // bd-6utze: row-value SET fed by an (uncorrelated) scalar subquery.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0),(3,0)",
                "INSERT INTO src VALUES (1,11),(2,22),(3,33)",
                "UPDATE t SET (v) = (SELECT max(v) FROM src) WHERE id = 1",
            ],
            &["SELECT id, v FROM t ORDER BY id"], // (1,33),(2,0),(3,0)
            "update_multicol_set_subquery_scalar",
        )
        .await;
    });
}

#[test]
fn update_multicol_set_subquery_correlated() {
    // bd-6utze: single-column row-value SET fed by a correlated subquery,
    // plus a no-match row (subquery returns no rows -> NULL).
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0),(3,0)",
                "INSERT INTO src VALUES (1,11),(2,22)",
                "UPDATE t SET (v) = (SELECT v FROM src WHERE src.id = t.id)",
            ],
            &["SELECT id, v FROM t ORDER BY id"], // (1,11),(2,22),(3,NULL)
            "update_multicol_set_subquery_correlated",
        )
        .await;
    });
}

#[test]
fn update_multicol2_set_subquery_correlated() {
    // bd-6utze: two-column row-value SET fed by a correlated subquery.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
                "INSERT INTO t VALUES (1,0,0),(2,0,0),(3,0,0)",
                "INSERT INTO src VALUES (1,11,111),(2,22,222)",
                "UPDATE t SET (a, b) = (SELECT a, b FROM src WHERE src.id = t.id)",
            ],
            &["SELECT id, a, b FROM t ORDER BY id"], // (1,11,111),(2,22,222),(3,NULL,NULL)
            "update_multicol2_set_subquery_correlated",
        )
        .await;
    });
}

#[test]
fn update_multicol2_set_subquery_uncorrelated() {
    // bd-6utze: two-column row-value SET fed by an uncorrelated row subquery
    // (cannot fold to a scalar -> stays a Subquery; both targets drawn from the
    // same matched row).
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
                "INSERT INTO t VALUES (1,0,0),(2,0,0)",
                "INSERT INTO src VALUES (7,77,777),(8,88,888)",
                "UPDATE t SET (a, b) = (SELECT a, b FROM src WHERE src.id = 7) WHERE id = 1",
            ],
            &["SELECT id, a, b FROM t ORDER BY id"], // (1,77,777),(2,0,0)
            "update_multicol2_set_subquery_uncorrelated",
        )
        .await;
    });
}

#[test]
fn update_from_subquery_source() {
    // bd-kkfok: UPDATE ... FROM a (flattenable) subquery source. Note `val`
    // exists on BOTH t and src, so `s.val` must resolve to the source (not the
    // target) after flattening.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0),(3,0)",
                "INSERT INTO src VALUES (1,100),(2,200)",
                "UPDATE t SET val = s.val FROM (SELECT id, val FROM src) s WHERE t.id = s.id",
            ],
            &["SELECT id, val FROM t ORDER BY id"], // (1,100),(2,200),(3,0)
            "update_from_subquery_source",
        )
        .await;
    });
}

#[test]
fn update_from_subquery_with_inner_where() {
    // bd-kkfok: the subquery's own WHERE must be merged (and alias-qualified)
    // into the join so only those source rows participate.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0),(3,0)",
                "INSERT INTO src VALUES (1,100),(2,200),(3,300)",
                // Only src rows with val >= 200 contribute; row 1 keeps its old value.
                "UPDATE t SET val = s.val FROM (SELECT id, val FROM src WHERE val >= 200) s WHERE t.id = s.id",
            ],
            &["SELECT id, val FROM t ORDER BY id"], // (1,0),(2,200),(3,300)
            "update_from_subquery_with_inner_where",
        )
        .await;
    });
}

#[test]
fn update_from_subquery_star() {
    // bd-kkfok: `SELECT *` subquery source (passthrough columns).
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0)",
                "INSERT INTO src VALUES (1,11),(2,22)",
                "UPDATE t SET val = s.val FROM (SELECT * FROM src) s WHERE t.id = s.id",
            ],
            &["SELECT id, val FROM t ORDER BY id"], // (1,11),(2,22)
            "update_from_subquery_star",
        )
        .await;
    });
}

#[test]
fn update_from_source_table() {
    // UPDATE ... FROM (SQLite 3.33+). Unmatched rows keep their old value.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)",
                "CREATE TABLE src (id INTEGER PRIMARY KEY, val INTEGER)",
                "INSERT INTO t VALUES (1,0),(2,0),(3,0)",
                "INSERT INTO src VALUES (1,100),(2,200)",
                "UPDATE t SET val = src.val FROM src WHERE t.id = src.id",
            ],
            &["SELECT id, val FROM t ORDER BY id"], // (1,100),(2,200),(3,0)
            "update_from_source_table",
        )
        .await;
    });
}

#[test]
fn delete_where_predicate() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30),(4,40)",
                "DELETE FROM t WHERE a > 25",
            ],
            &[
                "SELECT id, a FROM t ORDER BY id", // (1,10),(2,20)
                "SELECT count(*) FROM t",          // 2
            ],
            "delete_where_predicate",
        )
        .await;
    });
}

#[test]
fn delete_with_subquery_predicate() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE keep (v INTEGER)",
                "INSERT INTO t VALUES (1,1),(2,2),(3,3),(4,4)",
                "INSERT INTO keep VALUES (2),(4)",
                "DELETE FROM t WHERE v NOT IN (SELECT v FROM keep)",
            ],
            &["SELECT id, v FROM t ORDER BY id"], // (2,2),(4,4)
            "delete_with_subquery_predicate",
        )
        .await;
    });
}

#[test]
fn delete_all_rows() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)",
                "INSERT INTO t VALUES (1,1),(2,2),(3,3)",
                "DELETE FROM t",
            ],
            &[
                "SELECT count(*) FROM t", // 0
                // A fresh insert after a full delete reuses rowid space per SQLite rules.
                "SELECT max(id) FROM t", // NULL
            ],
            "delete_all_rows",
        )
        .await;
    });
}

/// What one bd-hy0ga statement does in sqlite3 3.54.1.
enum UfExpect {
    /// Refused at prepare with exactly this message, changing nothing.
    Refused(&'static str),
    /// Runs.
    Runs,
}

/// One bd-hy0ga case: statements after the shared setup, the statement
/// under test, what stock does with it, and the query read afterwards.
struct UfCase {
    setup: &'static [&'static str],
    sql: &'static str,
    expect: UfExpect,
    check: &'static str,
}

const UF_SETUP: &[&str] = &[
    "CREATE TABLE a(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO a VALUES (1, 10), (2, 20)",
    "CREATE TABLE b(w)",
    "INSERT INTO b VALUES (7)",
];

const UF_A: &str = "SELECT * FROM a ORDER BY id";

const fn uf(
    setup: &'static [&'static str],
    sql: &'static str,
    expect: UfExpect,
    check: &'static str,
) -> UfCase {
    UfCase {
        setup,
        sql,
        expect,
        check,
    }
}

const UF_TARGET_A: UfExpect =
    UfExpect::Refused("target object/alias may not appear in FROM clause: a");

const UF_CASES: &[UfCase] = &[
    // The target named again: same table, same (or no) alias, any database
    // spelling, including inside a parenthesized join.
    uf(&[], "UPDATE a SET v = 2 FROM a", UF_TARGET_A, UF_A),
    uf(&[], "UPDATE main.a SET v = 6 FROM a", UF_TARGET_A, UF_A),
    uf(
        &[],
        "UPDATE a SET v = 3 FROM b JOIN a ON 1",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 5 FROM (SELECT 1) AS z, main.a",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "WITH c AS (SELECT 1) UPDATE a SET v = 7 FROM c, a",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a AS X SET v = 1 FROM a AS x",
        UfExpect::Refused("target object/alias may not appear in FROM clause: X"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE OR IGNORE a SET v = 1 FROM a",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET (id, v) = (SELECT 1, 2) FROM a",
        UF_TARGET_A,
        UF_A,
    ),
    uf(&[], "UPDATE a SET v = count(*) FROM a", UF_TARGET_A, UF_A),
    uf(&[], "UPDATE a SET v = 1 FROM a WHERE 0", UF_TARGET_A, UF_A),
    uf(&[], "UPDATE a SET v = 1 FROM a, a AS z", UF_TARGET_A, UF_A),
    uf(&[], "UPDATE a SET v = 1 FROM (b JOIN a)", UF_TARGET_A, UF_A),
    // Stock reads RETURNING, and plans a forced partial index, only later.
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a AS z, a RETURNING nosuch",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a RETURNING (SELECT nosuch)",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a RETURNING abs(1, 2)",
        UF_TARGET_A,
        UF_A,
    ),
    uf(
        &["CREATE INDEX p ON a(v) WHERE v > 0"],
        "UPDATE a INDEXED BY p SET v = 1 FROM a",
        UF_TARGET_A,
        UF_A,
    ),
    // A TEMP table shadows MAIN for an unqualified name.
    uf(
        &[
            "CREATE TEMP TABLE a(id, v)",
            "INSERT INTO temp.a VALUES (1, 5)",
        ],
        "UPDATE a SET v = 1 FROM temp.a",
        UF_TARGET_A,
        "SELECT * FROM temp.a",
    ),
    uf(
        &[
            "CREATE TEMP TABLE a(id, v)",
            "INSERT INTO temp.a VALUES (1, 5)",
        ],
        "UPDATE temp.a SET v = 1 FROM a",
        UF_TARGET_A,
        "SELECT * FROM temp.a",
    ),
    uf(
        &["CREATE TEMP TABLE a(id, v)"],
        "UPDATE main.a SET v = 1 FROM main.a",
        UF_TARGET_A,
        "SELECT * FROM main.a ORDER BY id",
    ),
    uf(
        &[
            "CREATE TABLE w(k TEXT PRIMARY KEY, v) WITHOUT ROWID",
            "INSERT INTO w VALUES ('x', 1)",
        ],
        "UPDATE w SET v = 2 FROM w",
        UfExpect::Refused("target object/alias may not appear in FROM clause: w"),
        "SELECT * FROM w",
    ),
    // The table's declared name, not the spelling used.
    uf(
        &[
            "CREATE TABLE \"Mixed\"(id, v)",
            "INSERT INTO \"Mixed\" VALUES (1, 1)",
        ],
        "UPDATE mixed SET v = 2 FROM \"MIXED\"",
        UfExpect::Refused("target object/alias may not appear in FROM clause: Mixed"),
        "SELECT * FROM Mixed",
    ),
    uf(
        &[
            "CREATE VIEW vv AS SELECT * FROM a",
            "CREATE TRIGGER vt INSTEAD OF UPDATE ON vv BEGIN UPDATE b SET w = w + 1; END",
        ],
        "UPDATE vv SET v = 1 FROM vv",
        UfExpect::Refused("target object/alias may not appear in FROM clause: vv"),
        "SELECT * FROM b",
    ),
    uf(
        &[
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.t(id, v)",
            "INSERT INTO aux.t VALUES (1, 1)",
        ],
        "UPDATE aux.t SET v = 2 FROM aux.t",
        UfExpect::Refused("target object/alias may not appear in FROM clause: t"),
        "SELECT * FROM aux.t",
    ),
    // A trigger body is checked when the statement that fires it compiles.
    uf(
        &[
            "CREATE TABLE log(x)",
            "CREATE TRIGGER tr AFTER INSERT ON log BEGIN UPDATE a SET v = new.x FROM a; END",
        ],
        "INSERT INTO log VALUES (5)",
        UF_TARGET_A,
        "SELECT id, v, (SELECT count(*) FROM log) FROM a ORDER BY id",
    ),
    // What the synthesized SELECT's name resolution finds comes first.
    uf(
        &[],
        "UPDATE a SET v = id FROM a",
        UfExpect::Refused("ambiguous column name: id"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = max(v) OVER () FROM a",
        UfExpect::Refused("ambiguous column name: v"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a WHERE nosuch = 1",
        UfExpect::Refused("no such column: nosuch"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET nosuch = 1 FROM a",
        UfExpect::Refused("no such column: nosuch"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a, nosuchtable",
        UfExpect::Refused("no such table: nosuchtable"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = nosuchfn(1) FROM a",
        UfExpect::Refused("no such function: nosuchfn"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a WHERE abs(1, 2)",
        UfExpect::Refused("wrong number of arguments to function abs()"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = 1 FROM a WHERE count(*) > 0",
        UfExpect::Refused("misuse of aggregate function count()"),
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a SET v = (SELECT nosuch) FROM a",
        UfExpect::Refused("no such column: nosuch"),
        UF_A,
    ),
    uf(
        &["CREATE TABLE g(id INTEGER PRIMARY KEY, v GENERATED ALWAYS AS (id))"],
        "UPDATE g SET v = 1 FROM g",
        UfExpect::Refused("cannot UPDATE generated column \"v\""),
        UF_A,
    ),
    // Not the target: another alias, another database, a subquery, a CTE or
    // another table under the target's name. All of these run.
    uf(
        &[],
        "UPDATE a SET v = a.v + 1 FROM a AS z WHERE z.id = a.id",
        UfExpect::Runs,
        UF_A,
    ),
    uf(&[], "UPDATE a AS x SET v = 2 FROM a", UfExpect::Runs, UF_A),
    uf(&[], "UPDATE a AS a SET v = 3 FROM a", UfExpect::Runs, UF_A),
    uf(&[], "UPDATE a SET v = 4 FROM a AS a", UfExpect::Runs, UF_A),
    uf(
        &[],
        "UPDATE a SET v = 5 FROM (SELECT * FROM a) AS a",
        UfExpect::Runs,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a AS x SET v = 6 FROM (SELECT * FROM a) AS x",
        UfExpect::Runs,
        UF_A,
    ),
    uf(
        &[],
        "UPDATE a AS x SET v = 6 FROM (SELECT * FROM a GROUP BY id) AS x",
        UfExpect::Runs,
        UF_A,
    ),
    uf(
        &[],
        "WITH a AS (SELECT 1 AS k) UPDATE a SET v = 7 FROM a",
        UfExpect::Runs,
        UF_A,
    ),
    uf(&[], "UPDATE a SET v = 8 FROM b AS a", UfExpect::Runs, UF_A),
    uf(&[], "UPDATE a SET v = w FROM b", UfExpect::Runs, UF_A),
    uf(
        &[
            "CREATE TEMP TABLE a(id, v)",
            "INSERT INTO temp.a VALUES (1, 5)",
        ],
        "UPDATE main.a SET v = 9 FROM a",
        UfExpect::Runs,
        "SELECT 'm', id, v FROM main.a UNION ALL SELECT 't', id, v FROM temp.a ORDER BY 1, 2",
    ),
    uf(
        &[
            "CREATE TABLE log(x)",
            "CREATE TRIGGER tr AFTER INSERT ON log BEGIN UPDATE a SET v = new.x FROM a AS z WHERE z.id = a.id; END",
        ],
        "INSERT INTO log VALUES (5)",
        UfExpect::Runs,
        UF_A,
    ),
    // A rename rewrites such a trigger without compiling it (a setup
    // statement that fails on either engine fails the keeper).
    uf(
        &[
            "CREATE TABLE log(x)",
            "CREATE TRIGGER tr AFTER INSERT ON log BEGIN UPDATE a SET v = new.x FROM a; END",
            "ALTER TABLE log RENAME TO log2",
            "ALTER TABLE a RENAME COLUMN v TO w",
        ],
        "UPDATE b SET w = w + 1",
        UfExpect::Runs,
        "SELECT name, (SELECT w FROM b) FROM sqlite_schema WHERE type = 'table' ORDER BY name",
    ),
];

/// How a bd-hy0ga statement ended on fsqlite.
enum UfOutcome {
    Ran,
    /// Refused by `execute`, or by `prepare` on the prepared path.
    Refused(String),
    /// Prepared, then refused when executed: stock refuses at prepare.
    RefusedAfterPrepare(String),
}

/// Runs `case` once on a fresh connection: on disk or in memory, through
/// `execute` or through `prepare` then the prepared statement's `execute`.
async fn uf_run_frank(
    case: &UfCase,
    path: &str,
    prepared: bool,
) -> (UfOutcome, Result<Vec<Vec<String>>, String>) {
    let f = Connection::open(path).await.expect("open frank");
    for statement in UF_SETUP.iter().chain(case.setup) {
        f.execute(statement)
            .await
            .unwrap_or_else(|e| panic!("bd-hy0ga setup `{statement}` for `{}`: {e}", case.sql));
    }
    let outcome = if prepared {
        match f.prepare(case.sql).await {
            Ok(statement) => match statement.execute().await {
                Ok(_) => UfOutcome::Ran,
                Err(e) => UfOutcome::RefusedAfterPrepare(e.to_string()),
            },
            Err(e) => UfOutcome::Refused(e.to_string()),
        }
    } else {
        match f.execute(case.sql).await {
            Ok(_) => UfOutcome::Ran,
            Err(e) => UfOutcome::Refused(e.to_string()),
        }
    };
    (outcome, frank_rows(&f, case.check).await)
}

/// bd-hy0ga: an `UPDATE ... FROM` whose FROM names the target again (the
/// same table of the same database, under the same alias or with neither
/// aliased) is refused at prepare with stock's message, changing nothing,
/// in memory and on disk, ad hoc and prepared, and in a trigger body when
/// the statement firing it compiles. What the statement's synthesized
/// SELECT resolves (names, functions, aggregate placement) is reported
/// first, and RETURNING after. The controls are not the target and must
/// keep running (a check refusing every FROM that names the target's table
/// fails them). Every expectation is also checked against rusqlite live.
#[test]
fn update_from_naming_the_target_again_is_refused_like_stock_bd_hy0ga() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut failures = Vec::new();
        for (index, case) in UF_CASES.iter().enumerate() {
            let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
            for statement in UF_SETUP.iter().chain(case.setup) {
                r.execute_batch(statement).unwrap_or_else(|e| {
                    panic!("bd-hy0ga stock setup `{statement}` for `{}`: {e}", case.sql)
                });
            }
            let stock = r.execute_batch(case.sql).map_err(stock_error);
            match (&case.expect, &stock) {
                (UfExpect::Refused(message), Err(got)) if got == message => {}
                (UfExpect::Runs, Ok(())) => {}
                _ => failures.push(format!(
                    "STOCK DRIFT `{}`: stock {stock:?}, keeper pins {}",
                    case.sql,
                    match &case.expect {
                        UfExpect::Refused(message) => *message,
                        UfExpect::Runs => "Runs",
                    }
                )),
            }
            let stock_check = sqlite_rows(&r, case.check);
            for (mode, path, prepared) in [
                ("memory/adhoc", ":memory:".to_owned(), false),
                ("memory/prepared", ":memory:".to_owned(), true),
                (
                    "file/adhoc",
                    dir.path()
                        .join(format!("hy0ga_{index}_a.db"))
                        .to_string_lossy()
                        .into_owned(),
                    false,
                ),
                (
                    "file/prepared",
                    dir.path()
                        .join(format!("hy0ga_{index}_p.db"))
                        .to_string_lossy()
                        .into_owned(),
                    true,
                ),
            ] {
                let (outcome, check) = uf_run_frank(case, &path, prepared).await;
                let outcome_ok = match (&case.expect, &outcome) {
                    (UfExpect::Refused(message), UfOutcome::Refused(got)) => got.contains(message),
                    (UfExpect::Runs, UfOutcome::Ran) => true,
                    _ => false,
                };
                if !outcome_ok {
                    let frank = match outcome {
                        UfOutcome::Ran => "ran it".to_owned(),
                        UfOutcome::Refused(error) => format!("refused it: {error}"),
                        UfOutcome::RefusedAfterPrepare(error) => {
                            format!("prepared it, then refused it when executed: {error}")
                        }
                    };
                    failures.push(format!(
                        "{mode} `{}`: frank {frank}, stock {stock:?}",
                        case.sql
                    ));
                }
                if check != stock_check {
                    failures.push(format!(
                        "{mode} `{}` then `{}`: frank {check:?}, stock {stock_check:?}",
                        case.sql, case.check
                    ));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "bd-hy0ga: {} failure(s)\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
