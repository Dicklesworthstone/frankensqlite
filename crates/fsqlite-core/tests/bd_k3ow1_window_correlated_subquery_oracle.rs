//! bd-k3ow1: a window query without GROUP BY that holds a correlated subquery
//! returned NULL for every window function, or failed "not implemented:
//! eval_join_expr: unsupported expression type: Subquery".
//!
//! - A subquery the compiled lanes cannot run sends the statement to the
//!   correlated-subquery fallback, which ran it through the join executor.
//!   That executor reads `f(...) OVER (...)` as a plain call: count(*) and
//!   sum(x) gave NULL, one-argument max(x) gave x, row_number() gave NULL.
//! - The window executor computes the windows synchronously, and evaluated a
//!   subquery in an argument, FILTER, PARTITION BY or ORDER BY term without
//!   subquery support.
//! - Its single-table scan compiles the WHERE clause, which cannot run such a
//!   subquery either.
//!
//! Each statement runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite, in memory and file-backed after a reopen, ad hoc and prepared. The
//! rows must match stock's, in order. Non-vacuity: each case names one row of
//! stock's answer that only computed windows give. Cases marked control
//! already matched. Local-only: no CI workflow runs fsqlite-core integration
//! targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

/// Text that is valid UTF-8 reads as itself; other text is hex.
fn tag_text(bytes: &[u8]) -> String {
    std::str::from_utf8(bytes).map_or_else(
        |_| tag_bytes("text-bytes", bytes),
        |text| format!("text:{text}"),
    )
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_text(text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_text(bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

/// Rows as lists of tagged values, in the order they came, or an error's text.
type Outcome = Result<Vec<Vec<String>>, String>;

fn stock(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
        }
        Ok(out)
    };
    run().map_err(|error| error.to_string())
}

/// fsqlite's rows, ad hoc (`false`) or through a prepared statement (`true`).
async fn fsqlite(conn: &Connection, sql: &str, prepared: bool) -> Outcome {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query_with_params(&[]).await,
            Err(error) => Err(error),
        }
    } else {
        conn.query_with_params(sql, &[]).await
    };
    Ok(rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

/// `n3.lbl` is declared NOCASE, and its 'Beta' sorts first only under BINARY.
const SETUP: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, x INT, y REAL); \
    INSERT INTO t VALUES (1,'a',1,1.5),(2,'a',2,NULL),(3,'a',2,3.0),(4,'b',NULL,4.0), \
    (5,'b',5,5.5),(6,'b',5,NULL),(7,'c',7,7.0); \
    CREATE TABLE names(k TEXT PRIMARY KEY, label TEXT, w INT); \
    INSERT INTO names VALUES ('a','alpha',3),('b','beta',1),('c','gamma',2); \
    CREATE TABLE n3(k TEXT PRIMARY KEY, lbl TEXT COLLATE NOCASE); \
    INSERT INTO n3 VALUES ('a','alpha'),('b','Beta'),('c','gamma');";

/// Each statement and one row of stock's answer, its values joined by `|`.
const CASES: &[(&str, &str)] = &[
    // A correlated subquery in the projection.
    (
        "SELECT id, (SELECT count(*) FROM t AS u WHERE u.g = t.g) AS n, \
         rank() OVER (PARTITION BY g ORDER BY x) FROM t ORDER BY id",
        "int:2|int:3|int:2",
    ),
    // In the WHERE clause: a scalar subquery, EXISTS, IN.
    (
        "SELECT id, sum(x) OVER (ORDER BY id) FROM t \
         WHERE x > (SELECT min(u.x) FROM t AS u WHERE u.g = t.g) ORDER BY id",
        "int:3|int:4",
    ),
    (
        "SELECT id, lag(id) OVER (ORDER BY id) FROM t \
         WHERE EXISTS (SELECT 1 FROM names WHERE k = t.g AND w > 1) ORDER BY id",
        "int:7|int:3",
    ),
    (
        "SELECT id, count(*) OVER () FROM t \
         WHERE t.g IN (SELECT k FROM names WHERE label LIKE t.g || '%') ORDER BY id",
        "int:6|int:6",
    ),
    // DISTINCT, with and without LIMIT; LIMIT with OFFSET.
    (
        "SELECT DISTINCT g, count(*) OVER (PARTITION BY g), \
         (SELECT label FROM names WHERE k = t.g) FROM t ORDER BY g",
        "text:b|int:3|text:beta",
    ),
    (
        "SELECT DISTINCT g, count(*) OVER (PARTITION BY g), \
         (SELECT label FROM names WHERE k = t.g) FROM t ORDER BY g LIMIT 2",
        "text:b|int:3|text:beta",
    ),
    (
        "SELECT id, row_number() OVER (ORDER BY id) FROM t \
         WHERE (SELECT count(*) FROM t AS u WHERE u.x < t.x) >= 1 \
         ORDER BY id LIMIT 2 OFFSET 1",
        "int:5|int:3",
    ),
    // A window only in ORDER BY.
    (
        "SELECT id FROM t \
         WHERE x > (SELECT min(u.x) FROM t AS u WHERE u.g = t.g) OR x IS NULL \
         ORDER BY sum(x) OVER (ORDER BY id) DESC, id",
        "int:3",
    ),
    // In each window input: ORDER BY, PARTITION BY, an argument, FILTER.
    (
        "SELECT id, sum(x) OVER (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < t.x)) \
         FROM t ORDER BY id",
        "int:5|int:15",
    ),
    (
        "SELECT id, count(*) OVER (PARTITION BY (SELECT count(*) FROM t AS u WHERE u.x < t.x)) \
         FROM t ORDER BY id",
        "int:1|int:2",
    ),
    (
        "SELECT id, sum((SELECT count(*) FROM t AS u WHERE u.x < t.x)) OVER (ORDER BY id) \
         FROM t ORDER BY id",
        "int:7|int:13",
    ),
    (
        "SELECT id, sum((SELECT w FROM names WHERE k = t.g)) OVER (ORDER BY id) \
         FROM t ORDER BY id",
        "int:7|int:14",
    ),
    (
        "SELECT id, count(*) FILTER (WHERE (SELECT w FROM names WHERE k = t.g) > 1) \
         OVER (ORDER BY id) FROM t ORDER BY id",
        "int:7|int:4",
    ),
    (
        "SELECT id, max(x) OVER (PARTITION BY (SELECT w FROM names WHERE k = t.g) % 2 \
         ORDER BY id) FROM t ORDER BY id",
        "int:4|int:2",
    ),
    (
        "SELECT id, sum(x) OVER (ORDER BY EXISTS (SELECT 1 FROM t AS u WHERE u.x > t.x)) \
         FROM t ORDER BY id",
        "int:4|int:7",
    ),
    // NULL and REAL keys, with peers.
    (
        "SELECT id, sum(x) OVER (ORDER BY (SELECT u.y FROM t AS u WHERE u.id = t.id)) \
         FROM t ORDER BY id",
        "int:3|int:10",
    ),
    (
        "SELECT id, ntile(2) OVER (PARTITION BY (SELECT count(*) FROM t AS u WHERE u.g = t.g) \
         ORDER BY id) FROM t ORDER BY id",
        "int:4|int:2",
    ),
    // Over a join, and over one aliased table with a correlated WHERE.
    (
        "SELECT a.id, b.label, row_number() OVER \
         (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < a.x), a.id) \
         FROM t AS a JOIN names AS b ON b.k = a.g ORDER BY a.id",
        "int:4|text:beta|int:2",
    ),
    (
        "SELECT a.id, sum(a.x) OVER (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < a.x)) \
         FROM t AS a WHERE a.x > (SELECT min(u.x) FROM t AS u WHERE u.g = a.g) OR a.id = 1 \
         ORDER BY a.id",
        "int:3|int:5",
    ),
    // A named window, a wrapped window, a frame, two windows.
    (
        "SELECT id, sum(x) OVER w FROM t \
         WINDOW w AS (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < t.x)) ORDER BY id",
        "int:5|int:15",
    ),
    (
        "SELECT id, 100 + sum(x) OVER (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < t.x)) \
         FROM t ORDER BY id",
        "int:7|int:122",
    ),
    (
        "SELECT id, sum(x) OVER (ORDER BY (SELECT count(*) FROM t AS u WHERE u.x < t.x) \
         RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
        "int:5|int:10",
    ),
    (
        "SELECT id, sum(x) OVER (ORDER BY id), \
         count(*) OVER (PARTITION BY (SELECT count(*) FROM t AS u WHERE u.g = t.g)) \
         FROM t ORDER BY id",
        "int:7|int:22|int:1",
    ),
    // Text results and text keys.
    (
        "SELECT id, group_concat(id, '.') OVER \
         (PARTITION BY (SELECT label FROM names WHERE k = t.g) ORDER BY id) FROM t ORDER BY id",
        "int:6|text:4.5.6",
    ),
    (
        "SELECT id, sum(x) OVER (ORDER BY (SELECT label FROM names WHERE k = t.g) DESC, id) \
         FROM t ORDER BY id",
        "int:3|int:22",
    ),
    // A JSON result keeps its subtype in the first window. A later window
    // whose spec holds a subquery loses it, even one sharing a named window:
    // stock never finds such specs equal.
    (
        "SELECT id, json_group_array(x) OVER \
         (PARTITION BY (SELECT w FROM names WHERE k = t.g) ORDER BY id) FROM t ORDER BY id",
        "int:6|text:[null,5,5]",
    ),
    (
        "SELECT id, json_array(json_group_array(x) OVER \
         (PARTITION BY (SELECT w FROM names WHERE k = t.g) ORDER BY id)) FROM t ORDER BY id",
        "int:3|text:[[1,2,2]]",
    ),
    (
        "SELECT id, json_array(json_group_array((SELECT w FROM names WHERE k = t.g)) \
         OVER (ORDER BY id)) FROM t ORDER BY id",
        "int:4|text:[[3,3,3,1]]",
    ),
    (
        "SELECT id, sum(x) OVER w, json_array(json_group_array(x) OVER w) FROM t \
         WINDOW w AS (PARTITION BY (SELECT w FROM names WHERE k = t.g) ORDER BY id) ORDER BY id",
        r#"int:2|int:3|text:["[1,2]"]"#,
    ),
    (
        "SELECT id, sum(x) OVER (PARTITION BY (SELECT w FROM names WHERE k = t.g) ORDER BY id), \
         json_array(json_group_array(x) OVER \
         (PARTITION BY (SELECT w FROM names WHERE k = t.g) ORDER BY id)) FROM t ORDER BY id",
        r#"int:2|int:3|text:["[1,2]"]"#,
    ),
    // A term's own COLLATE orders it; a subquery's column collation does not.
    (
        "SELECT id, first_value(id) OVER \
         (ORDER BY (SELECT lbl FROM n3 WHERE k = t.g) COLLATE NOCASE, id) FROM t ORDER BY id",
        "int:7|int:1",
    ),
    (
        "SELECT id, first_value(id) OVER (ORDER BY (SELECT lbl FROM n3 WHERE k = t.g), id) \
         FROM t ORDER BY id",
        "int:7|int:4",
    ),
    // Controls: a projection lookup, an uncorrelated ORDER BY term, a grouped
    // window, plain windows.
    (
        "SELECT id, (SELECT label FROM names WHERE k = t.g) AS lbl, \
         row_number() OVER (ORDER BY id) FROM t ORDER BY id",
        "int:4|text:beta|int:4",
    ),
    (
        "SELECT id, sum(x) OVER (ORDER BY (SELECT 1)) FROM t ORDER BY id",
        "int:1|int:22",
    ),
    (
        "SELECT g, sum(x), rank() OVER (ORDER BY (SELECT w FROM names WHERE k = t.g)) \
         FROM t GROUP BY g ORDER BY g",
        "text:a|int:5|int:3",
    ),
    (
        "SELECT id, sum(x) OVER (PARTITION BY g ORDER BY id) FROM t ORDER BY id",
        "int:6|int:10",
    ),
    (
        "SELECT id, sum(x) OVER w, json_array(json_group_array(x) OVER w) FROM t \
         WINDOW w AS (PARTITION BY g ORDER BY id) ORDER BY id",
        "int:2|int:3|text:[[1,2]]",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`. File-backed,
/// both are closed and reopened first.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if file_backed {
        let path = dir.path().join("f.db");
        let path = path.to_str().unwrap();
        let f = Connection::open(path).await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        f.close().await.unwrap();
        let f = Connection::open(path).await.unwrap();
        let r_path = dir.path().join("r.db");
        rusqlite::Connection::open(&r_path)
            .unwrap()
            .execute_batch(SETUP)
            .unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        (f, r)
    } else {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).unwrap();
        (f, r)
    }
}

#[test]
fn window_query_with_correlated_subquery_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed).await;
            for &(sql, needle) in CASES {
                let expected = stock(&r, sql);
                assert!(
                    expected
                        .as_ref()
                        .is_ok_and(|rows| rows.iter().any(|row| row.join("|") == needle)),
                    "stock: {sql} -> {expected:?} lacks the row {needle}"
                );
                for prepared in [false, true] {
                    let actual = fsqlite(&f, sql, prepared).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                }
            }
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
