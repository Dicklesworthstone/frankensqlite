//! bd-fu7q8: SELECT DISTINCT with GROUP BY, an aggregate or a window function
//! returned duplicate rows when the statement took a connection-level
//! fallback. The grouping and window executors leave DISTINCT to their caller
//! and apply the statement's LIMIT themselves; the dispatcher dedups after
//! them, and two other callers did not:
//!
//! - execute_interpreted_select_by_shape, which runs a SELECT that mixes an
//!   attached schema with main, and the in-memory fallback's statements. It
//!   also applied LIMIT and OFFSET before any dedup.
//! - execute_correlated_subquery_where_fallback's grouped-window and GROUP BY
//!   branches, which a correlated subquery the compiled lanes cannot run
//!   reaches.
//!
//! Each statement runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite, in memory and file-backed after a reopen, ad hoc and prepared. The
//! rows must match stock's, in order. Non-vacuity: each case names how many
//! rows stock returns; the DISTINCT ones return fewer than the rows before
//! the dedup. Cases marked control already matched. Local-only: no CI
//! workflow runs fsqlite-core integration targets.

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

/// `aux` is attached first. `aux.u2` holds each letter in both cases, and
/// `c` lives in main.
const SETUP: &str = "CREATE TABLE aux.t(id INTEGER PRIMARY KEY, g TEXT, x INT); \
    INSERT INTO aux.t VALUES (1,'a',1),(2,'a',2),(3,'b',3),(4,'b',4),(5,'c',5); \
    CREATE TABLE m(k TEXT); \
    INSERT INTO m VALUES ('a'),('b'); \
    CREATE TABLE aux.u2(g TEXT); \
    INSERT INTO aux.u2 VALUES ('A'),('A'),('B'),('B'),('C'),('a'),('a'),('b'),('b'),('c'); \
    CREATE TABLE c(id INTEGER PRIMARY KEY, g TEXT, x INT); \
    INSERT INTO c VALUES (1,'a',1),(2,'a',2),(3,'a',3),(4,'b',4),(5,'b',5),(6,'b',6), \
    (7,'c',7),(8,'c',8);";

/// Each statement and how many rows stock returns for it.
const CASES: &[(&str, usize)] = &[
    // An attached table joined with main: window, with LIMIT and OFFSET.
    (
        "SELECT DISTINCT g, count(*) OVER (PARTITION BY g) FROM aux.t \
         JOIN m ON m.k = aux.t.g ORDER BY g",
        2,
    ),
    (
        "SELECT DISTINCT g, count(*) OVER (PARTITION BY g) FROM aux.t \
         JOIN m ON m.k = aux.t.g ORDER BY g LIMIT 1",
        1,
    ),
    (
        "SELECT DISTINCT g, count(*) OVER (PARTITION BY g) FROM aux.t \
         JOIN m ON m.k = aux.t.g ORDER BY g LIMIT 1 OFFSET 1",
        1,
    ),
    (
        "SELECT DISTINCT count(*) OVER (PARTITION BY g) FROM aux.t JOIN m ON m.k = aux.t.g",
        1,
    ),
    (
        "SELECT DISTINCT g, max(x) OVER (PARTITION BY g) FROM aux.t \
         WHERE g IN (SELECT k FROM m) ORDER BY g",
        2,
    ),
    // GROUP BY, a grouped window, an implicit aggregate (control).
    (
        "SELECT DISTINCT count(*) FROM aux.t JOIN m ON m.k = aux.t.g GROUP BY g",
        1,
    ),
    (
        "SELECT DISTINCT count(*) FROM aux.t LEFT JOIN m ON m.k = aux.t.g GROUP BY g \
         ORDER BY 1 DESC LIMIT 1 OFFSET 1",
        1,
    ),
    (
        "SELECT DISTINCT count(*), rank() OVER (ORDER BY count(*)) FROM aux.t \
         LEFT JOIN m ON m.k = aux.t.g GROUP BY g ORDER BY 1",
        2,
    ),
    (
        "SELECT DISTINCT count(*) FROM aux.t JOIN m ON m.k = aux.t.g",
        1,
    ),
    // DISTINCT under the result column's collation.
    (
        "SELECT DISTINCT g COLLATE NOCASE, count(*) OVER (PARTITION BY g COLLATE NOCASE) \
         FROM aux.u2 JOIN m ON m.k = lower(aux.u2.g) ORDER BY 1",
        2,
    ),
    (
        "SELECT DISTINCT g COLLATE NOCASE, count(*) FROM aux.u2 \
         JOIN m ON m.k = lower(aux.u2.g) GROUP BY g ORDER BY 1",
        2,
    ),
    // A correlated subquery the compiled lanes cannot run.
    (
        "SELECT DISTINCT count(*) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) GROUP BY g ORDER BY 1",
        2,
    ),
    (
        "SELECT DISTINCT count(*) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) GROUP BY g \
         ORDER BY 1 DESC LIMIT 1 OFFSET 1",
        1,
    ),
    (
        "SELECT DISTINCT count(*), rank() OVER (ORDER BY count(*)) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) GROUP BY g ORDER BY 1",
        2,
    ),
    (
        "SELECT DISTINCT count(*), rank() OVER (ORDER BY count(*)) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) GROUP BY g \
         ORDER BY 1 DESC LIMIT 1 OFFSET 1",
        1,
    ),
    (
        "SELECT DISTINCT max(x) - min(x) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) GROUP BY g ORDER BY 1",
        2,
    ),
    (
        "SELECT DISTINCT count(*) OVER (PARTITION BY g) FROM c \
         WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) ORDER BY 1",
        2,
    ),
    // Controls: a plain DISTINCT join on the attached path; no DISTINCT, with
    // LIMIT and OFFSET, on each path.
    (
        "SELECT DISTINCT g FROM aux.t JOIN m ON m.k = aux.t.g ORDER BY g",
        2,
    ),
    (
        "SELECT g, count(*) OVER (PARTITION BY g) FROM aux.t JOIN m ON m.k = aux.t.g \
         ORDER BY id LIMIT 2 OFFSET 1",
        2,
    ),
    (
        "SELECT g, count(*) FROM c WHERE x > (SELECT min(u.x) FROM c AS u WHERE u.g = c.g) \
         GROUP BY g ORDER BY g LIMIT 2 OFFSET 1",
        2,
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`, each with
/// `aux` attached. File-backed, both are closed, reopened and reattached
/// first.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if file_backed {
        let f_main = dir.path().join("f.db");
        let f_main = f_main.to_str().unwrap();
        let attach_f = format!("ATTACH '{}' AS aux", dir.path().join("fa.db").display());
        let f = Connection::open(f_main).await.unwrap();
        f.execute(&attach_f).await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        f.close().await.unwrap();
        let f = Connection::open(f_main).await.unwrap();
        f.execute(&attach_f).await.unwrap();
        let r_main = dir.path().join("r.db");
        let attach_r = format!("ATTACH '{}' AS aux", dir.path().join("ra.db").display());
        let r = rusqlite::Connection::open(&r_main).unwrap();
        r.execute(&attach_r, []).unwrap();
        r.execute_batch(SETUP).unwrap();
        drop(r);
        let r = rusqlite::Connection::open(&r_main).unwrap();
        r.execute(&attach_r, []).unwrap();
        (f, r)
    } else {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("ATTACH ':memory:' AS aux").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute("ATTACH ':memory:' AS aux", []).unwrap();
        r.execute_batch(SETUP).unwrap();
        (f, r)
    }
}

#[test]
fn fallback_distinct_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed).await;
            for &(sql, stock_rows) in CASES {
                let expected = stock(&r, sql);
                assert!(
                    expected.as_ref().is_ok_and(|rows| rows.len() == stock_rows),
                    "stock: {sql} -> {expected:?}, expected {stock_rows} row(s)"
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
