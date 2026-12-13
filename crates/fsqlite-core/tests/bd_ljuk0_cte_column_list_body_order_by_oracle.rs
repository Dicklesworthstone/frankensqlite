//! bd-ljuk0: a CTE or view body resolves its own clauses against its own
//! result aliases; its column list names only what the outer query sees.
//! Inlining gave the body the declared names as its result aliases first, so
//! `WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s WHERE p > 5 ORDER BY y
//! DESC) SELECT c1 FROM w LIMIT 1` failed with "no such column: y" (stock:
//! [[7]]) and an alias that shadows a source column ordered by that column
//! instead. A CTE referenced once is inlined when the outer query has a
//! LIMIT (bd-ct8zm), and a NOT MATERIALIZED one always; a column-listed view
//! is flattened. Flattening also moved a body WHERE that names a body alias
//! into the outer statement, where the alias does not exist.
//!
//! Every statement is compared with rusqlite's bundled SQLite 3.54.1 (rows,
//! or the error message), in memory and file-backed, ad hoc and prepared:
//! a column-listed CTE body ordered by an alias, an ordinal and an
//! expression, with and without an outer LIMIT and each materialization
//! hint; body WHERE, GROUP BY and HAVING naming aliases; a recursive CTE and
//! a compound body with column lists; column-listed views; and the negative
//! cases, where stock fails: the outer query naming a body alias, and the
//! body naming a declared column.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE s(p, q); \
                     INSERT INTO s VALUES (7, 8), (3, 4), (9, 1); \
                     CREATE VIEW v1(c1, c2) AS SELECT p AS x, q AS y FROM s WHERE p > 5 \
                       ORDER BY y DESC; \
                     CREATE VIEW v2(c1, c2) AS SELECT p AS x, q AS y FROM s WHERE x > 5; \
                     CREATE VIEW v3(c1) AS SELECT p AS x FROM s ORDER BY x DESC; \
                     CREATE VIEW v4(c1, c2) AS SELECT q AS p, p AS q FROM s ORDER BY p; \
                     CREATE VIEW v5(c1, c2) AS SELECT p AS x, q AS y FROM s ORDER BY c2; \
                     CREATE VIEW v6(c1, c2) AS SELECT p AS x, q AS y FROM s WHERE c1 > 5;";

/// The column-listed body `w` most cases share, ordered by its alias `y`.
const W: &str = "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY y DESC)";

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

/// Stock's message alone, without the SQL text rusqlite appends.
fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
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

const CASES: &[&str] = &[
    // The bead's statement, and the body ordered by its alias with and
    // without an outer LIMIT, OFFSET, `*`, and under COLLATE.
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s WHERE p > 5 ORDER BY y DESC) \
         SELECT c1 FROM w LIMIT 1",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s WHERE p > 5 ORDER BY y DESC) \
         SELECT c1 FROM w",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY y COLLATE NOCASE DESC) \
         SELECT c1 FROM w LIMIT 2",
    // An alias that shadows a source column orders by the aliased one.
    "WITH w(c1, c2) AS (SELECT q AS p, p AS q FROM s ORDER BY p) SELECT c1 FROM w LIMIT 2",
    "WITH w(c1, c2) AS (SELECT q AS p, p AS q FROM s ORDER BY p) SELECT c1 FROM w",
    // By ordinal and by an expression over the source columns.
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY 2 DESC) SELECT c1 FROM w LIMIT 1",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY p + q) SELECT c1, c2 FROM w \
         LIMIT 2",
    // The body's WHERE, GROUP BY and HAVING name its aliases.
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT c1 FROM w LIMIT 1",
    "WITH w(c1, c2) AS (SELECT p AS x, count(*) AS y FROM s GROUP BY x HAVING y > 0 \
         ORDER BY y, x) SELECT c1 FROM w LIMIT 2",
    // No column list: a body WHERE naming a body alias, inlined or flattened.
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w LIMIT 1",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT x AS z FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT x FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    // A recursive CTE and a compound body with column lists.
    "WITH RECURSIVE r(n) AS (SELECT 1 AS m UNION ALL SELECT n + 1 FROM r WHERE n < 4) \
         SELECT n FROM r LIMIT 3",
    "WITH RECURSIVE r(n) AS (SELECT p AS m FROM s UNION ALL SELECT n - 4 FROM r \
         WHERE n > 4 ORDER BY 1) SELECT n FROM r LIMIT 4",
    "WITH w(c1) AS (SELECT p AS x FROM s UNION ALL SELECT q FROM s ORDER BY x DESC) \
         SELECT c1 FROM w LIMIT 3",
    "WITH w(c1) AS (SELECT p AS x FROM s UNION SELECT q AS z FROM s ORDER BY x) \
         SELECT c1 FROM w LIMIT 2",
    // Column-listed views.
    "SELECT c1 FROM v1 LIMIT 1",
    "SELECT c1 FROM v1",
    "SELECT c1 FROM v2",
    "SELECT * FROM v2",
    "SELECT c1 FROM v2 WHERE c2 > 0 LIMIT 1",
    "SELECT c1 FROM v3 LIMIT 2",
    "SELECT c1 FROM v4 LIMIT 2",
    "SELECT c1, c2 FROM v4",
    // Negative: stock refuses each.
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY c2) SELECT c1 FROM w LIMIT 1",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY c2) SELECT c1 FROM w",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY c2 + 0) SELECT c1 FROM w \
         LIMIT 1",
    "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s WHERE c1 > 5) SELECT c1 FROM w LIMIT 1",
    "WITH w(c1, c2) AS NOT MATERIALIZED (SELECT p AS x, q AS y FROM s ORDER BY c2) \
         SELECT c1 FROM w",
    "SELECT c1 FROM v5",
    "SELECT c1 FROM v6",
];

fn answered_cases() -> Vec<String> {
    let mut cases: Vec<String> = CASES.iter().map(|&sql| sql.to_owned()).collect();
    // The shared body under each hint and outer clause; the outer query
    // cannot name the body's aliases (negative).
    for hint in ["", "MATERIALIZED ", "NOT MATERIALIZED "] {
        let with = W.replace("AS (", &format!("AS {hint}("));
        for outer in [
            "SELECT c1 FROM w LIMIT 1",
            "SELECT c1, c2 FROM w LIMIT 2",
            "SELECT * FROM w LIMIT 1",
            "SELECT c1 FROM w LIMIT 1 OFFSET 1",
            "SELECT c1 FROM w",
            "SELECT c1 FROM w WHERE c2 > 1 LIMIT 2",
            "SELECT y FROM w LIMIT 1",
            "SELECT x FROM w",
        ] {
            cases.push(format!("{with} {outer}"));
        }
    }
    cases
}

/// A body ordered by an expression that names its alias. Stock resolves the
/// name to the alias after the source columns (bd-z0qqu).
fn alias_expression_cases() -> Vec<String> {
    [
        "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY -y) SELECT c1 FROM w LIMIT 1",
        "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY -y) SELECT c1 FROM w",
        "WITH w(c1, c2) AS (SELECT p AS x, q AS y FROM s ORDER BY y + 0) SELECT c1, c2 FROM w",
        "SELECT x FROM (SELECT p AS x, q AS y FROM s ORDER BY -y)",
        "SELECT p AS x, q AS y FROM s ORDER BY -y",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect()
}

async fn divergences(cases: &[String]) -> Vec<String> {
    let mut diffs = Vec::new();
    for file_backed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (f, r) = if file_backed {
            (
                Connection::open(dir.path().join("f.db").to_str().unwrap())
                    .await
                    .unwrap(),
                rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
            )
        } else {
            (
                Connection::open(":memory:").await.unwrap(),
                rusqlite::Connection::open_in_memory().unwrap(),
            )
        };
        f.execute_batch(SETUP).await.unwrap();
        r.execute_batch(SETUP).unwrap();
        for sql in cases {
            let stock = rq(&r, sql);
            for prepared in [false, true] {
                let actual = fq(&f, sql, prepared).await;
                if actual != stock {
                    diffs.push(format!(
                        "file={file_backed} prepared={prepared} {sql}: \
                         fsqlite={actual:?}, stock={stock:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    diffs
}

#[test]
fn cte_and_view_bodies_resolve_their_own_aliases_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = divergences(&answered_cases()).await;
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn cte_body_order_by_expression_over_its_alias_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = divergences(&alias_expression_cases()).await;
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
