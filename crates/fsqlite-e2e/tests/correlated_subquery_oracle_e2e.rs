//! bd-ay6ji — Oracle-parity e2e: correlated subqueries vs rusqlite.
//!
//! subquery_oracle has one correlated-scalar case; this exercises correlation
//! across positions and shapes: a correlated scalar subquery in the SELECT list
//! (per-row aggregate of related rows), correlated EXISTS / NOT EXISTS in WHERE,
//! a correlated IN subquery (top-per-group), a self-correlated comparison
//! (rows above their own group's average), and doubly-nested correlation (an
//! inner subquery referencing two enclosing levels). Each scenario compares
//! query results against rusqlite; row order is pinned with ORDER BY and the
//! data is chosen so all averages are exact integers.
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

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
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

async fn setup(stmts: &[&str]) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in stmts {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (f, r)
}

// dept sizes eng=3 sales=2 hr=1; dept avgs eng=100 sales=70 hr=150 (all exact);
// dept max eng=120 sales=80 hr=150.
fn emp() -> [&'static str; 2] {
    [
        "CREATE TABLE emp (id INTEGER PRIMARY KEY, dept TEXT, salary INTEGER)",
        "INSERT INTO emp VALUES (1,'eng',100),(2,'eng',120),(3,'sales',80),(4,'sales',60),(5,'eng',80),(6,'hr',150)",
    ]
}

#[test]
fn correlated_scalar_in_select_list() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&emp()).await;
        check(
            &f,
            &r,
            &[
                // Per-row count of same-dept rows.
                "SELECT id, (SELECT count(*) FROM emp e2 WHERE e2.dept = e1.dept) AS sz FROM emp e1 ORDER BY id",
                // Per-row dept average (exact integers -> rendered as whole numbers).
                "SELECT id, (SELECT avg(salary) FROM emp e2 WHERE e2.dept = e1.dept) AS a FROM emp e1 ORDER BY id",
            ],
            "correlated_scalar_in_select_list",
        )
        .await;
    });
}

#[test]
fn correlated_exists_and_not_exists() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)",
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, cust_id INTEGER)",
            "INSERT INTO customers VALUES (1,'a'),(2,'b'),(3,'c')",
            "INSERT INTO orders VALUES (10,1),(11,1),(12,3)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                "SELECT id FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = c.id) ORDER BY id", // 1,3
                "SELECT id FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.cust_id = c.id) ORDER BY id", // 2
            ],
            "correlated_exists_and_not_exists",
        )
        .await;
    });
}

/// bd-zvk68(A): a correlated IN-subquery returns no rows, though the identical
/// correlated+aggregate subquery via scalar `=` works and a non-correlated IN
/// works. Correlation is not threaded into the `x IN (SELECT ...)` path.
#[test]
fn correlated_in_top_per_group() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&emp()).await;
        check(
            &f,
            &r,
            &[
                // Top earner(s) per dept: salary == max(salary) within the same dept.
                "SELECT id FROM emp e1 WHERE salary IN (SELECT max(salary) FROM emp e2 WHERE e2.dept = e1.dept) ORDER BY id", // 2,3,6
            ],
            "correlated_in_top_per_group",
        )
        .await;
    });
}

#[test]
fn self_correlated_above_group_average() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&emp()).await;
        check(
            &f,
            &r,
            &[
                // Rows strictly above their own dept's average (eng>100->id2; sales>70->id3; hr none).
                "SELECT id, salary FROM emp e1 WHERE salary > (SELECT avg(salary) FROM emp e2 WHERE e2.dept = e1.dept) ORDER BY id", // 2,3
            ],
            "self_correlated_above_group_average",
        )
        .await;
    });
}

/// bd-zvk68(B): the innermost EXISTS is not bound to the middle query's row, so
/// it evaluates true regardless and the outer query over-matches. Single-level
/// correlated EXISTS works (correlated_exists_and_not_exists).
#[test]
fn doubly_nested_correlation() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE a (id INTEGER PRIMARY KEY)",
            "CREATE TABLE b (id INTEGER PRIMARY KEY, aid INTEGER)",
            "CREATE TABLE c (id INTEGER PRIMARY KEY, bid INTEGER)",
            "INSERT INTO a VALUES (1),(2),(3)",
            "INSERT INTO b VALUES (10,1),(11,2)",
            "INSERT INTO c VALUES (100,10)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                // a qualifies iff it has a b that itself has a c. Only a=1.
                "SELECT id FROM a WHERE EXISTS (\
                   SELECT 1 FROM b WHERE b.aid = a.id AND EXISTS (\
                     SELECT 1 FROM c WHERE c.bid = b.id)) ORDER BY id",
            ],
            "doubly_nested_correlation",
        )
        .await;
    });
}

// bd-idipr, bd-u9cs3: what the code generator's one-table programs cannot
// answer, inside a correlated subquery or beside an aggregate.

const NESTED: &str = "CREATE TABLE k(id INTEGER PRIMARY KEY, c INTEGER, s TEXT, r REAL); \
    CREATE TABLE v(i INTEGER, n INTEGER); CREATE INDEX v_i ON v(i); \
    CREATE TABLE one(x INTEGER); CREATE TABLE nc(t TEXT COLLATE NOCASE); \
    CREATE TABLE w(id INTEGER PRIMARY KEY, g INTEGER, t TEXT); \
    CREATE VIEW vw AS SELECT i FROM v WHERE i > 1; \
    CREATE VIEW vx AS SELECT x FROM one WHERE x > 1; \
    INSERT INTO k VALUES (1,5,'5',5.5),(2,2,'X',2.5),(3,3,'3',3.5),(4,9,'x',9.5),(5,NULL,NULL,NULL); \
    INSERT INTO v VALUES (5,1),(2,2),(7,2),(3,NULL),(NULL,4); \
    INSERT INTO one VALUES (3),(9); INSERT INTO nc VALUES ('x'),('X'); \
    INSERT INTO w VALUES (1,1,'5'),(2,1,'X'),(3,2,'3'),(4,2,'4'),(5,3,NULL),(6,3,'6');";

const RESET_W: &str = "DELETE FROM w WHERE id > 0; \
    INSERT INTO w VALUES (1,1,'5'),(2,1,'X'),(3,2,'3'),(4,2,'4'),(5,3,NULL),(6,3,'6');";

/// Terms on a row of `k` whose subquery the code generator has a program for.
const COMPILED: &[&str] = &[
    "k.c IN (SELECT i FROM v)",
    "k.c NOT IN (SELECT i FROM v WHERE n > 0)",
    "k.c IN (SELECT i FROM v ORDER BY i DESC LIMIT 2)",
    "k.c IN (SELECT DISTINCT i FROM v)",
    "k.c IN one",
    "EXISTS (SELECT 1 FROM v WHERE v.i = k.c)",
    "NOT EXISTS (SELECT 1 FROM v WHERE v.i > 90)",
    "k.c >= (SELECT max(v.i) FROM v WHERE v.n = 1)",
    "k.c < (SELECT v.i FROM v WHERE v.n = 1)",
    "k.c > (SELECT 3)",
];

/// Terms whose subquery it has none for. A correlated subquery that held one
/// answered from the first table of a join alone, took a `SELECT 3 WHERE 0`
/// for 3, read `w.g` as NULL, or ended in an internal error.
const UNCOMPILED: &[&str] = &[
    "k.c >= (SELECT max(v.i) FROM v JOIN one ON one.x = v.i)",
    "k.c >= (SELECT v.i FROM v, one WHERE one.x = v.i)",
    "k.c > (SELECT 3 WHERE 0)",
    "k.c IS NOT (SELECT 3 WHERE 0)",
    "coalesce((SELECT max(i) FROM v HAVING count(*) > 99), 3) < k.c",
    "k.c >= (SELECT max(a) FROM (SELECT i AS a FROM v WHERE n = 1))",
    "k.c >= (SELECT min(i) FROM vw WHERE i > 2)",
    "k.c >= (WITH q(a) AS (SELECT i FROM v WHERE n = 1) SELECT max(a) FROM q)",
    "k.c >= (SELECT max(value) FROM json_each('[3,4]'))",
    "k.c > (VALUES (3))",
    "k.c >= (SELECT i FROM v WHERE n = 1 UNION SELECT 5)",
    "k.c IN (SELECT i FROM v WHERE n = 1 UNION SELECT 3)",
    "k.c NOT IN (SELECT i FROM v WHERE i > 2 EXCEPT SELECT x FROM one)",
    "k.c IN (VALUES (3), (9))",
    "k.c IN (SELECT 9)",
    "k.c IN (SELECT max(i) FROM v WHERE n < 3 GROUP BY n)",
    "k.c IN (SELECT v.i FROM v JOIN one ON one.x = v.i)",
    "k.c IN (WITH q(a) AS (SELECT i FROM v) SELECT a FROM q WHERE a > 2)",
    "k.c IN (SELECT a FROM (SELECT i AS a FROM v WHERE n = 2))",
    "k.c NOT IN (SELECT i FROM vw WHERE i > 2)",
    "k.c IN vx",
    "k.c IN main.one",
    "k.c IN (SELECT i FROM main.v WHERE i > 2)",
    "k.c IN (SELECT i FROM v WHERE i IN (SELECT x FROM one))",
    "k.c IN (SELECT i FROM v WHERE i > 0 ORDER BY i LIMIT (SELECT 2))",
    "k.c IN (SELECT value FROM json_each('[3,9]'))",
    "k.s IN (SELECT DISTINCT t FROM nc)",
    "EXISTS (SELECT 1 FROM v JOIN one ON one.x >= v.i WHERE v.i = k.c)",
    "EXISTS (SELECT i FROM v WHERE i = 90 UNION SELECT x FROM one WHERE x = k.c)",
    "EXISTS (SELECT 1 FROM v WHERE v.n = w.g)",
    "k.c >= (SELECT max(v.i) FROM v WHERE v.n = w.g)",
    "k.c >= (SELECT max(v.i) FROM v JOIN one ON one.x >= v.i WHERE v.n <= w.g)",
    "k.c IN (SELECT i FROM v WHERE v.n = w.g UNION SELECT 9)",
];

/// Correlated subqueries over `k`, in the places a statement can hold them,
/// that are compiled if the term in place of `{}` is.
const PLACES: &[&str] = &[
    "SELECT w.id FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {}) ORDER BY 1",
    "SELECT w.id, EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {}) FROM w ORDER BY 1",
    "SELECT w.id, (SELECT k.r FROM k WHERE k.id = w.id AND {}) FROM w ORDER BY 1",
    "SELECT w.id FROM w WHERE NOT EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {}) ORDER BY 1",
    "SELECT count(*), sum(w.id) FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {})",
    "DELETE FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {})",
    "UPDATE w SET g = 100 WHERE id > 1 AND EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND {})",
    "UPDATE w SET g = (SELECT k.c FROM k WHERE k.id = w.id AND {}) WHERE id > 0",
    "UPDATE w SET g = g + 1 WHERE id < 5 \
     RETURNING id, (SELECT k.r FROM k WHERE k.id = w.id AND {})",
    "INSERT INTO w VALUES (1, 7, 'a'), (4, 7, 'b') \
     ON CONFLICT (id) DO UPDATE SET g = (SELECT k.c FROM k WHERE k.id = w.id AND {})",
];

/// Places that go to the row evaluator with some or all compiled terms. The
/// first subquery is correlated only if the term itself reads `w`.
const MORE_PLACES: &[&str] = &[
    "SELECT w.id, (SELECT k.r FROM k WHERE k.id = 4 AND {}) FROM w ORDER BY 1",
    "SELECT w.id FROM w WHERE w.id IN (SELECT k.id FROM k WHERE k.id >= w.g AND {}) ORDER BY 1",
    "SELECT w.id, CASE WHEN w.id > 2 THEN (SELECT count(*) FROM k WHERE k.id >= w.id AND {}) END \
     FROM w ORDER BY 1",
];

/// The tables of [`NESTED`] on both engines, in memory or in files in `dir`.
async fn nested_tables(dir: Option<&tempfile::TempDir>) -> (Connection, rusqlite::Connection) {
    let (f, r) = match dir {
        Some(dir) => (
            Connection::open(dir.path().join("f.db").to_str().unwrap()).await,
            rusqlite::Connection::open(dir.path().join("r.db")),
        ),
        None => (
            Connection::open(":memory:").await,
            rusqlite::Connection::open_in_memory(),
        ),
    };
    let (f, r) = (f.unwrap(), r.unwrap());
    f.execute_batch(NESTED).await.unwrap();
    r.execute_batch("PRAGMA synchronous = OFF").unwrap();
    r.execute_batch(NESTED).unwrap();
    (f, r)
}

/// The rows `sql` returns, run as text or prepared, then, if it writes, those
/// of `w` after it. `w` holds its first rows again afterwards.
async fn frank_outcome(
    conn: &Connection,
    sql: &str,
    prepared: bool,
) -> Result<Vec<Vec<String>>, String> {
    let is_select = sql.starts_with("SELECT");
    let returns_rows = is_select || sql.contains("RETURNING");
    let result = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) if returns_rows => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    } else if returns_rows {
        conn.query(sql).await
    } else {
        conn.execute(sql).await.map(|_| Vec::new())
    };
    let mut rows: Vec<Vec<String>> = result
        .map_err(|e| e.to_string())?
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect();
    if !is_select {
        rows.extend(frank_rows(conn, "SELECT * FROM w ORDER BY id").await?);
        conn.execute_batch(RESET_W)
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(rows)
}

fn sqlite_outcome(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut rows = sqlite_rows(conn, sql)?;
    if !sql.starts_with("SELECT") {
        rows.extend(sqlite_rows(conn, "SELECT * FROM w ORDER BY id")?);
        conn.execute_batch(RESET_W).map_err(|e| e.to_string())?;
    }
    Ok(rows)
}

#[test]
fn any_subquery_inside_a_correlated_one_answers_as_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = nested_tables(file_backed.then_some(&dir)).await;
            for place in PLACES.iter().chain(MORE_PLACES) {
                let mut answers = std::collections::HashSet::new();
                for term in COMPILED.iter().chain(UNCOMPILED) {
                    let sql = place.replace("{}", term);
                    let stock =
                        sqlite_outcome(&r, &sql).unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
                    for prepared in [false, true] {
                        let frank = frank_outcome(&f, &sql, prepared).await;
                        if frank.as_ref() != Ok(&stock) {
                            wrong.push(format!(
                                "file={file_backed} prepared={prepared} {sql}\n  \
                                 frank: {frank:?}\n  csql:  {stock:?}"
                            ));
                        }
                    }
                    answers.insert(stock);
                }
                // Else the place tells no term from another.
                assert!(answers.len() >= 3, "{place}: {answers:?}");
            }
        }
        assert!(
            wrong.is_empty(),
            "{} mismatch(es)\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// Strict mode refuses a statement the row evaluator would run.
#[test]
fn only_uncompiled_terms_send_a_correlated_subquery_to_the_row_evaluator() {
    asupersync::test_utils::run_test(|| async {
        let (f, _) = nested_tables(None).await;
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        for place in PLACES {
            for term in COMPILED {
                let sql = place.replace("{}", term);
                if let Err(error) = frank_outcome(&f, &sql, false).await {
                    panic!("`{sql}` is no longer compiled: {error}");
                }
            }
            for term in UNCOMPILED {
                let sql = place.replace("{}", term);
                let refused = frank_outcome(&f, &sql, false).await;
                assert!(
                    matches!(&refused, Err(error) if error.contains("strict parity-cert mode")),
                    "`{sql}` ran as a program: {refused:?}"
                );
            }
        }
    });
}

/// A subquery that no row reaches is not run: `abs` of the least integer is an
/// error in both engines, so the first of each pair answers and the second
/// fails.
#[test]
fn a_subquery_inside_a_correlated_one_runs_only_when_reached() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = nested_tables(None).await;
        for (sql, fails) in [
            (
                "SELECT w.id, CASE WHEN w.id > 90 THEN (SELECT k.c FROM k WHERE k.id = w.id \
                 AND k.c IN (SELECT abs(-9223372036854775807 - 1) UNION SELECT 3)) END \
                 FROM w ORDER BY 1",
                false,
            ),
            (
                "SELECT w.id, CASE WHEN w.id > 3 THEN (SELECT k.c FROM k WHERE k.id = w.id \
                 AND k.c IN (SELECT abs(-9223372036854775807 - 1) UNION SELECT 3)) END \
                 FROM w ORDER BY 1",
                true,
            ),
            (
                "SELECT w.id FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id + 90 AND k.c > \
                 (SELECT abs(-9223372036854775807 - 1) FROM v JOIN one ON one.x = v.i))",
                false,
            ),
            (
                "SELECT w.id FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id AND k.c > \
                 (SELECT abs(-9223372036854775807 - 1) FROM v JOIN one ON one.x = v.i))",
                true,
            ),
            (
                "DELETE FROM w WHERE id > 90 AND EXISTS (SELECT 1 FROM k WHERE k.id = w.id \
                 AND k.c IN (SELECT abs(-9223372036854775807 - 1) UNION SELECT 3))",
                false,
            ),
            (
                "DELETE FROM w WHERE EXISTS (SELECT 1 FROM k WHERE k.id = w.id \
                 AND k.c IN (SELECT abs(-9223372036854775807 - 1) UNION SELECT 3))",
                true,
            ),
            (
                "SELECT count(*) FROM k WHERE id > 90 AND c > \
                 (SELECT abs(-9223372036854775807 - 1) FROM v JOIN one ON one.x = v.i)",
                false,
            ),
            (
                "SELECT count(*) FROM k WHERE id > 3 AND c > \
                 (SELECT abs(-9223372036854775807 - 1) FROM v JOIN one ON one.x = v.i)",
                true,
            ),
        ] {
            let stock = sqlite_outcome(&r, sql);
            assert_eq!(stock.is_err(), fails, "stock `{sql}`: {stock:?}");
            for prepared in [false, true] {
                let frank = frank_outcome(&f, sql, prepared).await;
                assert_eq!(
                    frank.as_ref().ok(),
                    stock.as_ref().ok(),
                    "prepared={prepared} `{sql}`: {frank:?}"
                );
            }
        }
    });
}

/// The rows that passed the WHERE came back one by one, each aggregate NULL,
/// and none at all when no row passed (bd-u9cs3); a HAVING ended in an
/// internal error beside an IN over a UNION (bd-idipr).
#[test]
fn an_aggregate_beside_an_uncompiled_subquery_is_aggregated() {
    const JOINED: &str = "(SELECT max(v.i) FROM v JOIN one ON one.x = v.i)";
    asupersync::test_utils::run_test(|| async {
        let mut queries = Vec::new();
        for filter in [
            format!("id >= 1 AND c >= {JOINED}"),
            format!("id > 90 AND c >= {JOINED}"),
            format!("id = 2 OR c > {JOINED}"),
            "id >= 1 AND c IN (SELECT x FROM one UNION SELECT 5)".to_owned(),
            "id >= 1 AND c IN (SELECT i FROM v WHERE i IN (SELECT 3 UNION SELECT 5))".to_owned(),
            "id >= 1 AND c IN main.one".to_owned(),
            "id > 90 OR c NOT IN vx".to_owned(),
        ] {
            for (outputs, rest) in [
                ("count(*)", ""),
                ("sum(c), max(r), min(s)", ""),
                ("count(DISTINCT c > 3)", ""),
                ("count(*) + 1, sum(c)", "HAVING count(*) > 1"),
                ("count(*)", "HAVING count(*) > 10"),
                ("count(*)", "HAVING sum(c) > (SELECT count(*) FROM v)"),
                ("count(*)", "LIMIT 0"),
                ("count(*)", "LIMIT 1 OFFSET 1"),
                ("DISTINCT count(*)", ""),
                ("DISTINCT c > 3", "ORDER BY 1"),
                ("c > 3, count(*)", "GROUP BY c > 3 ORDER BY 1"),
                ("c, sum(c) OVER (ORDER BY c)", "ORDER BY 1"),
                ("id", "ORDER BY c DESC LIMIT 2"),
            ] {
                queries.push(format!("SELECT {outputs} FROM k WHERE {filter} {rest}"));
            }
        }
        let mut wrong = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = nested_tables(file_backed.then_some(&dir)).await;
            for sql in &queries {
                let stock =
                    sqlite_outcome(&r, sql).unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
                // Open (bd-z359l): the program of a GROUP BY has no set for an
                // `IN name` behind another term. It must fail, never give other
                // rows, and leaves this list once it answers. In memory no program
                // runs here: the queries before have loaded the rows.
                let is_open = file_backed
                    && sql.contains("GROUP BY")
                    && (sql.contains("IN main.one") || sql.contains("NOT IN vx"));
                for prepared in [false, true] {
                    let frank = frank_outcome(&f, sql, prepared).await;
                    let is_right = if is_open {
                        frank.is_err()
                    } else {
                        frank.as_ref() == Ok(&stock)
                    };
                    if !is_right {
                        wrong.push(format!(
                            "file={file_backed} prepared={prepared} {sql}\n  \
                             frank: {frank:?}\n  csql:  {stock:?}"
                        ));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} mismatch(es)\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}
