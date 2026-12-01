//! bd-3kwf5: under `PRAGMA fsqlite.parity_cert_strict = ON` every statement
//! that would leave the compiled path is refused. Two simple shapes left it:
//! a WITH clause (`with_clause_materialization`) and a FROM subquery with an
//! ORDER BY or a LIMIT (`join_or_subquery_fallback`). Stock plans a
//! non-recursive CTE referenced once as the subquery it names, and flattens a
//! subquery's ORDER BY and LIMIT into the outer query when its rules allow
//! (`flattenSubquery` restrictions 9, 11, 13, 14, 16, 19, 21 and the
//! co-routine rule for an outer result that calls a function).
//!
//! `compiled_shapes_run_under_strict_like_stock`: each COMPILED statement
//! answers stock 3.54.1's rows (rusqlite, live), strict OFF and ON, in memory
//! and file-backed, ad hoc and prepared. Each CONTROL statement is a shape a
//! naive inliner or flattener answers wrongly (a CTE read twice, a LIMIT under
//! an outer WHERE, an ORDER BY under an aggregate, a name the subquery cannot
//! see, an ORDER BY name an outer alias would capture): it must answer as
//! stock does, or, under strict ON only, be refused.
//!
//! `bd_5ap77_strict_shapes_census` runs every strict-mode shape of
//! bd_5ap77's `inner_where_keeps_its_result_alias_scope` once under strict ON
//! and prints the refused set with each refusal's reason (run with
//! `--nocapture`); a shape that is not refused must answer as stock does.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE s(p INTEGER, q INTEGER, r TEXT); \
                     INSERT INTO s VALUES (8, 1, 'b'), (2, 5, 'A'), (6, 3, 'd'), (9, 7, 'C'), \
                     (1, 4, 'e'), (7, 2, 'F'), (3, 6, 'g'), (5, 8, 'H');";

/// Shapes that must compile: no refusal under strict ON.
const COMPILED: &[&str] = &[
    // A non-recursive CTE referenced once, as bd_5ap77 runs it and without its LIMIT.
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w LIMIT 1",
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w",
    "WITH w AS (SELECT p, q FROM s) SELECT count(*), sum(q) FROM w",
    "WITH w(a, b) AS (SELECT p, q FROM s) SELECT a + b FROM w WHERE b > 2",
    "WITH w AS (SELECT p, q FROM s WHERE p > 2) SELECT q FROM w WHERE q < 7 ORDER BY q DESC",
    // An unreferenced CTE is never planned, even when its body is broken.
    "WITH unused AS (SELECT nope FROM nowhere), w AS (SELECT p FROM s) SELECT max(p) FROM w",
    // A subquery's ORDER BY, by alias, by expression over aliases, by number.
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5 ORDER BY y)",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s ORDER BY x + y)",
    "SELECT * FROM (SELECT p, q FROM s ORDER BY 2 DESC, 1)",
    "SELECT r FROM (SELECT p, r FROM s ORDER BY r COLLATE NOCASE)",
    // An outer ORDER BY makes the subquery's ORDER BY moot.
    "SELECT p FROM (SELECT p, q FROM s ORDER BY q) ORDER BY p DESC",
    // A subquery's ORDER BY with a LIMIT.
    "SELECT y FROM (SELECT p AS x, q AS y FROM s ORDER BY y DESC LIMIT 3)",
    "SELECT x FROM (SELECT p AS x FROM s ORDER BY x LIMIT 2)",
    // An unordered LIMIT moves under the outer ORDER BY, which then picks
    // the rows: stock answers 1, 2, 3, not the first three rows sorted.
    "SELECT q FROM (SELECT q FROM s LIMIT 3) ORDER BY q",
];

/// Shapes a naive rewrite gets wrong; under strict ON they may stay refused.
const CONTROLS: &[&str] = &[
    // Read twice: stock materializes it once, so the two reads agree.
    "WITH w AS (SELECT random() AS r) SELECT (SELECT r FROM w) = (SELECT r FROM w)",
    "WITH a AS (SELECT p, q FROM s), b AS (SELECT p FROM a WHERE q > 2) SELECT p FROM b",
    "WITH w AS MATERIALIZED (SELECT p FROM s) SELECT p FROM w ORDER BY p",
    "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 4) SELECT sum(i) FROM c",
    // An aggregate sees the subquery's order (restriction 16).
    "SELECT group_concat(y) FROM (SELECT q AS y FROM s ORDER BY p DESC)",
    // The LIMIT applies before the outer WHERE (19), OFFSET (14), DISTINCT (21),
    // both LIMITs (13), and an outer function call (the co-routine rule).
    "SELECT y FROM (SELECT p AS x, q AS y FROM s ORDER BY p LIMIT 3) WHERE y > 2",
    "SELECT y FROM (SELECT q AS y FROM s ORDER BY p LIMIT 2 OFFSET 1)",
    "SELECT DISTINCT y FROM (SELECT q % 2 AS y FROM s ORDER BY p LIMIT 3)",
    "SELECT p, q FROM (SELECT p, q FROM s ORDER BY q LIMIT 4) LIMIT 2",
    "SELECT abs(y) FROM (SELECT q AS y FROM s ORDER BY p LIMIT 3)",
    // The subquery's ORDER BY p means s.p, not the outer alias p.
    "SELECT y AS p FROM (SELECT q AS y FROM s ORDER BY p)",
    // A number names the subquery's own result column; +1 is still column 1.
    "SELECT x FROM (SELECT p AS x FROM s ORDER BY +1)",
    "SELECT x FROM (SELECT p AS x, 5 AS k FROM s ORDER BY k, x)",
    // Names the subquery cannot resolve stay errors, even when an outer alias matches.
    "SELECT y FROM (SELECT q AS y FROM s ORDER BY z)",
    "SELECT p AS z FROM (SELECT p FROM s ORDER BY z)",
    "SELECT y FROM (SELECT q AS y FROM s ORDER BY 3)",
];

/// bd_5ap77 `inner_where_keeps_its_result_alias_scope`: its setup and every
/// statement it runs under strict ON.
const BD_5AP77_SETUP: &str = "CREATE TABLE s(p, q); INSERT INTO s VALUES (8, 1), (2, 5);";
const BD_5AP77_SHAPES: &[&str] = &[
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE X > 5)",
    "SELECT x AS z FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT y AS x FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w LIMIT 1",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5 ORDER BY y)",
    "SELECT y FROM (SELECT p + 5 AS x, q AS y FROM s WHERE abs(x) > 9)",
    "SELECT y FROM (SELECT q AS p, q AS y FROM s WHERE p > 5)",
    "SELECT a AS q FROM (SELECT p AS a FROM s) WHERE q > 5",
    "SELECT a + 1 AS q FROM (SELECT p AS a FROM s) WHERE q BETWEEN 3 AND 7",
    "SELECT a AS q FROM (SELECT p AS a FROM s) ORDER BY q + 0",
    "SELECT a AS q FROM (SELECT p AS a, q FROM s) WHERE q = 1",
    "SELECT q FROM (SELECT *, p AS q FROM s) ORDER BY q",
    "SELECT a AS q FROM (SELECT p AS a, q FROM s) ORDER BY q COLLATE NOCASE",
    "SELECT a, q AS a FROM (SELECT p AS a, q FROM s) ORDER BY a",
    "SELECT q FROM (SELECT p FROM s)",
    "SELECT s.p FROM (SELECT p FROM s) AS d",
    "SELECT main.d.p FROM (SELECT p FROM s) AS d",
    "SELECT a AS q, q FROM (SELECT p AS a FROM s)",
    "SELECT y AS x FROM (SELECT q AS y FROM s WHERE x > 5)",
];

const STRICT_REFUSAL: &str = "in-memory fallback disabled in strict parity-cert mode";

type Rows = Result<Vec<Vec<String>>, String>;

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

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

/// Both answers agree: equal rows, or both errors.
fn agree(actual: &Rows, stock: &Rows) -> bool {
    match (actual, stock) {
        (Ok(a), Ok(s)) => a == s,
        (Err(_), Err(_)) => true,
        _ => false,
    }
}

fn refused(actual: &Rows) -> bool {
    actual
        .as_ref()
        .is_err_and(|message| message.contains(STRICT_REFUSAL))
}

async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
    tag: &str,
    setup: &str,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
        (
            Connection::open(dir.path().join(format!("f{tag}.db")).to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join(format!("r{tag}.db"))).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    f.execute_batch(setup).await.unwrap();
    r.execute_batch(setup).unwrap();
    (f, r)
}

#[test]
fn compiled_shapes_run_under_strict_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            for strict in ["OFF", "ON"] {
                let (f, r) = open_pair(&dir, file_backed, strict, SETUP).await;
                f.execute(&format!("PRAGMA fsqlite.parity_cert_strict = {strict}"))
                    .await
                    .unwrap();
                for (sql, compiled) in COMPILED
                    .iter()
                    .map(|sql| (*sql, true))
                    .chain(CONTROLS.iter().map(|sql| (*sql, false)))
                {
                    let stock = rq(&r, sql);
                    if compiled {
                        assert!(stock.is_ok(), "a compiled shape must be valid SQL: {sql}");
                    }
                    for prepared in [false, true] {
                        let actual = fq(&f, sql, prepared).await;
                        let excused = !compiled && strict == "ON" && refused(&actual);
                        if !excused && !agree(&actual, &stock) {
                            diffs.push(format!(
                                "file={file_backed} strict={strict} prepared={prepared} {sql}: \
                                 fsqlite={actual:?}, stock={stock:?}"
                            ));
                        }
                    }
                }
                f.close().await.unwrap();
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn bd_5ap77_strict_shapes_census() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed, "census", BD_5AP77_SETUP).await;
            f.execute("PRAGMA fsqlite.parity_cert_strict = ON")
                .await
                .unwrap();
            let mut refusals = Vec::new();
            for sql in BD_5AP77_SHAPES {
                let (actual, stock) = (fq(&f, sql, false).await, rq(&r, sql));
                if refused(&actual) {
                    let reason = actual
                        .as_ref()
                        .err()
                        .and_then(|message| message.split("decision_reason=").nth(1))
                        .and_then(|rest| rest.split(',').next())
                        .unwrap_or("?")
                        .to_owned();
                    refusals.push(format!("  {sql}  [{reason}]"));
                } else if !agree(&actual, &stock) {
                    diffs.push(format!(
                        "file={file_backed} {sql}: fsqlite={actual:?}, stock={stock:?}"
                    ));
                }
            }
            eprintln!(
                "bd_5ap77 strict census, file={file_backed}: {} of {} refused{}{}",
                refusals.len(),
                BD_5AP77_SHAPES.len(),
                if refusals.is_empty() { "" } else { ":\n" },
                refusals.join("\n")
            );
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
