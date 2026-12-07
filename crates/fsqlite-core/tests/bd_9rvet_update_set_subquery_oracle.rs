//! bd-9rvet: two UPDATE shapes stock runs were refused.
//!
//! - A live virtual-table UPDATE (rtree, FTS5) whose SET value holds a scalar,
//!   EXISTS or IN subquery: its new rows came from an evaluator that reads the
//!   old row alone and cannot run a subquery ("eval_join_expr: unsupported
//!   expression type: Subquery"). Stock computes every new row, subqueries
//!   included, before its first xUpdate; fsqlite now takes them from the
//!   SELECT over the target.
//! - `SET (a, b) = (SELECT x, y ... <correlated>)` on a virtual table, or on a
//!   table with an UPDATE trigger (with or without FROM and RETURNING): the
//!   SET list did not flatten such a source, so it reached the snapshot
//!   evaluator ("internal error: UPDATE trigger snapshot: column-list
//!   assignment requires row-value expression of matching arity"). It now
//!   reads one projection of the subquery per target, as the compiled UPDATE
//!   does.
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its rows and the rows of a check query (with
//! `changes()`) must match stock's as sorted multisets. Non-vacuity: each case
//! names a value only the updated state holds. The `control` cases already
//! matched: an uncorrelated SET subquery and a plain UPDATE of the virtual
//! table, and the compiled row-value lane of a table without triggers.

#![cfg(all(feature = "ext-rtree", feature = "ext-fts5"))]

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_bytes("text", text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_bytes("text", bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

/// Rows as sorted lists of tagged values, or an error's text.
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
    let mut rows = run().map_err(|error| error.to_string())?;
    rows.sort();
    Ok(rows)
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
    let mut rows: Vec<Vec<String>> = rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

/// `w3` logs every updated row through an AFTER UPDATE trigger; `w4` has none.
const SETUP: &str = "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1); \
     INSERT INTO r VALUES (1, 0, 10), (2, 5, 15), (3, 20, 30); \
     CREATE VIRTUAL TABLE f USING fts5(body); \
     INSERT INTO f VALUES ('alpha beta'), ('beta gamma'); \
     CREATE TABLE t(k INTEGER PRIMARY KEY, lo, hi); \
     INSERT INTO t VALUES (1, 6, 7), (2, 25, 26); \
     CREATE TABLE w3(k INTEGER PRIMARY KEY, a, b); \
     INSERT INTO w3 VALUES (1, 'p', 'q'), (2, 'r', 's'), (3, 'x', 'y'); \
     CREATE TABLE lg(m); \
     CREATE TRIGGER tw AFTER UPDATE ON w3 BEGIN \
         INSERT INTO lg VALUES (new.k || ':' || new.a || '-' || new.b); \
     END; \
     CREATE TABLE w4(k INTEGER PRIMARY KEY, a, b); \
     INSERT INTO w4 VALUES (1, 'p', 'q'), (2, 'r', 's'), (3, 'x', 'y');";

/// The rtree's coordinate sums change with every case below.
const R: &str = "SELECT changes(), count(*), sum(x0), sum(x1) FROM r";
const F: &str = "SELECT changes(), rowid, body FROM f";
/// The FTS5 index, not only its content, must hold the new token.
const FM: &str = "SELECT changes(), rowid, body FROM f WHERE f MATCH '1'";
const W3: &str = "SELECT changes(), k, a, b FROM w3";
const LOG: &str = "SELECT m FROM lg";
const W4: &str = "SELECT changes(), k, a, b FROM w4";

/// Each statement with the query that reads what it leaves and a tagged value
/// stock's rows or that query hold.
const CASES: &[(&str, &str, &str)] = &[
    // A virtual-table UPDATE with a scalar (reading the target itself), EXISTS
    // or IN subquery in SET.
    (
        "UPDATE r SET x0 = (SELECT max(x1) FROM r AS r2 WHERE r2.id <> r.id) - 1 WHERE id = 3",
        R,
        "real:19",
    ),
    (
        "UPDATE r SET x1 = x1 + (SELECT count(*) FROM t WHERE t.k <= r.id) WHERE id < 3",
        R,
        "real:58",
    ),
    (
        "UPDATE r SET x1 = x1 + EXISTS (SELECT 1 FROM t WHERE t.k = r.id)",
        R,
        "real:57",
    ),
    (
        "UPDATE r SET x1 = CASE WHEN id IN (SELECT k FROM t WHERE t.lo < r.x1) \
         THEN x1 + 1 ELSE x1 END",
        R,
        "real:56",
    ),
    (
        "UPDATE f SET body = body || ' ' || \
         (SELECT count(*) FROM f AS f2 WHERE f2.rowid >= f.rowid)",
        F,
        "text:616c70686120626574612032",
    ),
    (
        "UPDATE f SET body = body || ' ' || \
         (SELECT count(*) FROM f AS f2 WHERE f2.rowid >= f.rowid)",
        FM,
        "text:626574612067616d6d612031",
    ),
    // A correlated row-value SET source: on the virtual table, and on the
    // trigger table (its log rows too), with FROM, and with RETURNING.
    (
        "UPDATE r SET (x0, x1) = (SELECT lo - 1, hi + 1 FROM t WHERE t.k = r.id) \
         WHERE id IN (1, 2)",
        R,
        "real:65",
    ),
    (
        "UPDATE w3 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w3.k) WHERE k < 3",
        W3,
        "int:25",
    ),
    (
        "UPDATE w3 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w3.k) WHERE k < 3",
        LOG,
        "text:323a32352d3236",
    ),
    (
        "UPDATE w3 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w3.k) \
         FROM t AS tt WHERE tt.k = w3.k",
        W3,
        "int:26",
    ),
    (
        "UPDATE w3 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w3.k) \
         FROM t AS tt WHERE tt.k = w3.k",
        LOG,
        "text:313a362d37",
    ),
    (
        "UPDATE w3 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w3.k) WHERE k = 2 \
         RETURNING k, a, b",
        W3,
        "int:25",
    ),
    // control: these already matched.
    ("UPDATE r SET x1 = (SELECT max(hi) FROM t)", R, "real:78"),
    ("UPDATE r SET x1 = x1 + 1 WHERE id = 2", R, "real:56"),
    (
        "UPDATE w4 SET (a, b) = (SELECT lo, hi FROM t WHERE t.k = w4.k) WHERE k < 3",
        W4,
        "int:25",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`; a file-backed
/// fsqlite database is closed and reopened first, so its virtual tables are
/// the ones the schema reload rebuilds from the file.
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
        let r = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
        r.execute_batch(SETUP).unwrap();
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
fn update_set_subqueries_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for &(sql, check, needle) in CASES {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = (stock(&r, sql), stock(&r, check));
                    assert!(
                        format!("{expected:?}").contains(&format!("\"{needle}\"")),
                        "stock: {sql} -> {expected:?} lacks {needle}"
                    );
                    let returned = fsqlite(&f, sql, prepared).await;
                    let actual = (returned, fsqlite(&f, check, false).await);
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                    f.close().await.unwrap();
                }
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
