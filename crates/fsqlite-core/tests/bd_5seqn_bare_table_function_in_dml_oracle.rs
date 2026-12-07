//! bd-5seqn: a parenless eponymous table-valued function (`FROM json_each
//! WHERE json = ...`, `FROM pragma_table_info WHERE arg = ...`) takes its
//! call form, with each hidden-column equality bound as an argument, before a
//! statement is validated. That pass covered SELECT, INSERT ... SELECT and
//! CREATE TABLE ... AS only, so the bare name reached the catalog ("no such
//! table: json_each") in an UPDATE or DELETE subquery (WHERE, SET, RETURNING,
//! a CTE), in an INSERT ... VALUES row or DO UPDATE clause, in a trigger body,
//! and as an UPDATE ... FROM source. Stock binds it in all of them as it does
//! in a SELECT.
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its RETURNING rows and the table it leaves (with
//! `changes()`) must match stock's as sorted multisets. Non-vacuity: each case
//! names a value stock's answer holds. The `control` cases already matched: a
//! CTE named `json_each` shadows the function, and the call form and INSERT
//! ... SELECT were rewritten before.

#![cfg(feature = "ext-json")]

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

/// An insert into `log` fires a trigger whose UPDATE of `g` reads a bare
/// `json_each`.
const SETUP: &str = "CREATE TABLE t(k INTEGER PRIMARY KEY, lo, hi); \
     INSERT INTO t VALUES (1, 6, 7), (2, 25, 26); \
     CREATE TABLE u(k INTEGER PRIMARY KEY, v); \
     INSERT INTO u VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'); \
     CREATE TABLE g(k INTEGER PRIMARY KEY, v); \
     INSERT INTO g VALUES (1, 'a'), (2, 'b'); \
     CREATE TABLE log(m); \
     CREATE TRIGGER lt AFTER INSERT ON log BEGIN \
         UPDATE g SET v = new.m WHERE k IN (SELECT value FROM json_each WHERE json = '[2]'); \
     END;";

const U: &str = "SELECT changes(), k, v FROM u";
const G: &str = "SELECT changes(), k, v FROM g";

/// Each statement with the query that reads what it leaves and a tagged value
/// stock's RETURNING rows or that query hold.
const CASES: &[(&str, &str, &str)] = &[
    // UPDATE and DELETE: an IN, EXISTS and scalar subquery in WHERE, a SET
    // value, a RETURNING column, a CTE, and a pragma function.
    (
        "UPDATE u SET v = 'j' WHERE k IN (SELECT value FROM json_each WHERE json = '[2,4]') \
         RETURNING k, v",
        U,
        "text:6a",
    ),
    (
        "DELETE FROM u WHERE k IN (SELECT value FROM json_each WHERE json = '[1]') RETURNING k",
        U,
        "int:1",
    ),
    (
        "UPDATE u SET v = 'e' WHERE EXISTS \
         (SELECT 1 FROM json_each WHERE json = '[1,3]' AND value = u.k) RETURNING k, v",
        U,
        "text:65",
    ),
    (
        "UPDATE u SET v = 'p' WHERE k = \
         (SELECT count(*) FROM pragma_table_info WHERE arg = 'u') RETURNING k, v",
        U,
        "text:70",
    ),
    (
        "UPDATE u SET v = (SELECT group_concat(name) FROM pragma_table_info WHERE arg = 't') \
         WHERE k = 3 RETURNING k, v",
        U,
        "text:6b2c6c6f2c6869",
    ),
    (
        "DELETE FROM u WHERE k = 2 \
         RETURNING k, (SELECT count(*) FROM json_each WHERE json = '[1,2,3]')",
        U,
        "int:3",
    ),
    (
        "WITH c AS (SELECT value FROM json_each WHERE json = '[2,3]') \
         DELETE FROM u WHERE k IN (SELECT value FROM c) RETURNING k",
        U,
        "int:3",
    ),
    // UPDATE ... FROM a bare function, its argument naming the target.
    (
        "UPDATE u SET v = j.value * 10 FROM json_each j \
         WHERE j.json = '[' || u.k || ']' AND u.k = 4 RETURNING k, v",
        U,
        "int:40",
    ),
    // INSERT: a VALUES row and a DO UPDATE value.
    (
        "INSERT INTO u VALUES ((SELECT max(value) FROM json_each WHERE json = '[7,8]'), 'x') \
         RETURNING k, v",
        U,
        "int:8",
    ),
    (
        "INSERT INTO u VALUES (1, 'x') ON CONFLICT(k) DO UPDATE SET v = \
         (SELECT group_concat(value) FROM json_each WHERE json = '[5,6]') RETURNING k, v",
        U,
        "text:352c36",
    ),
    // A trigger body (its names are qualified `main.json_each`).
    ("INSERT INTO log VALUES ('trg')", G, "text:747267"),
    // control: these already matched.
    (
        "WITH json_each(value) AS (SELECT 2) \
         UPDATE u SET v = 'cte' WHERE k IN (SELECT value FROM json_each) RETURNING k, v",
        U,
        "text:637465",
    ),
    (
        "UPDATE u SET v = 'z' WHERE k IN (SELECT value FROM json_each('[2]')) RETURNING k, v",
        U,
        "text:7a",
    ),
    (
        "INSERT INTO u SELECT value + 10, 'i' FROM json_each WHERE json = '[1,2]' \
         RETURNING k, v",
        U,
        "int:12",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`; a file-backed
/// fsqlite database is closed and reopened first.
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
fn bare_table_functions_in_dml_match_stock() {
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
