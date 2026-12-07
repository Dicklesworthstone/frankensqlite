//! bd-ndssp: the compiled `UPDATE ... FROM` program joins each FROM source as
//! a B-tree of the schema, so a FROM clause that names a view failed with
//! "no such table: <view>", and one that holds a table-valued function or a
//! parenthesized join failed with "UPDATE ... FROM only supports named
//! tables" (an OUTER JOIN of a view with "... OUTER JOIN source is not yet
//! supported"). Ad hoc and prepared both failed (a prepared UPDATE compiles
//! when it is prepared), and so did a WITHOUT ROWID target and a target with
//! an UPDATE trigger. Stock runs every one: it reads the FROM clause as a
//! SELECT and updates each matched target row.
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its RETURNING rows and the target it leaves (with
//! `changes()`, and the trigger's log) must match stock's as sorted multisets.
//! Bundled SQLite has no `generate_series`, so the table-valued functions are
//! `json_each` and `pragma_table_info`. Non-vacuity: each case names a value
//! stock's answer holds. A view that matches no row must update none and
//! report `changes()` 0. The `control` cases (a compound subquery, a CTE and a
//! plain table in FROM) already matched; the new routing must not break them.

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

/// `u` and `g` are rowid targets (`g` logs each update through a trigger),
/// `n` a WITHOUT ROWID target; `jv` and `fv` are views.
const SETUP: &str = "CREATE TABLE t(k INTEGER PRIMARY KEY, lo, hi); \
     INSERT INTO t VALUES (1, 6, 7), (2, 25, 26); \
     CREATE TABLE w(k INTEGER PRIMARY KEY, z); \
     INSERT INTO w VALUES (1, 'x'), (2, 'y'); \
     CREATE TABLE u(k INTEGER PRIMARY KEY, v); \
     INSERT INTO u VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'); \
     CREATE TABLE n(k PRIMARY KEY, v) WITHOUT ROWID; \
     INSERT INTO n VALUES (1, 'a'), (2, 'b'), (3, 'c'); \
     CREATE TABLE log(m); \
     CREATE TABLE g(k INTEGER PRIMARY KEY, v); \
     INSERT INTO g VALUES (1, 'a'), (2, 'b'); \
     CREATE TRIGGER gt AFTER UPDATE ON g BEGIN \
         INSERT INTO log VALUES (old.v || '>' || new.v); END; \
     CREATE VIEW jv AS SELECT t.k AS k, t.hi || w.z AS x FROM t JOIN w ON w.k = t.k; \
     CREATE VIEW fv AS SELECT k, hi FROM t WHERE hi > 10;";

/// Created on each connection, after any reopen: a TEMP view does not persist.
const CONNECTION_SETUP: &str = "CREATE TEMP VIEW tmpv AS SELECT k, lo FROM t";

const U: &str = "SELECT changes(), k, v FROM u";
const N: &str = "SELECT changes(), k, v FROM n";
const G: &str = "SELECT changes(), k, v FROM g UNION ALL SELECT NULL, NULL, m FROM log";

/// Each UPDATE with the query that reads what it leaves and a tagged value
/// stock's RETURNING rows or that query hold.
const CASES: &[(&str, &str, &str)] = &[
    // A view in FROM: over a join, filtered, TEMP, joined with a table, the
    // left side of an OUTER JOIN, and one that matches no row.
    (
        "UPDATE u SET v = jv.x FROM jv WHERE jv.k = u.k RETURNING k, v",
        U,
        "text:323679",
    ),
    (
        "UPDATE u SET v = fv.hi FROM fv WHERE fv.k = u.k RETURNING k, v",
        U,
        "int:26",
    ),
    (
        "UPDATE u SET v = tmpv.lo FROM tmpv WHERE tmpv.k = u.k RETURNING k, v",
        U,
        "int:25",
    ),
    (
        "UPDATE u SET v = fv.hi FROM fv, t WHERE fv.k = u.k AND t.k = fv.k AND t.lo = 25 \
         RETURNING k, v",
        U,
        "int:26",
    ),
    (
        "UPDATE u SET v = coalesce(t.lo, 'none') FROM fv LEFT JOIN t ON t.k = fv.k + 5 \
         WHERE fv.k = u.k RETURNING k, v",
        U,
        "text:6e6f6e65",
    ),
    (
        "UPDATE u SET v = 'none' FROM fv WHERE fv.k = u.k + 10",
        U,
        "int:0",
    ),
    // A table-valued function in FROM: alone, its hidden column read, joined
    // to a table, beside a table, and a pragma function.
    (
        "UPDATE u SET v = j.value || '-' || j.key FROM json_each('[2,3]') AS j \
         WHERE j.value = u.k RETURNING k, v",
        U,
        "text:332d31",
    ),
    (
        "UPDATE u SET v = j.value FROM json_each('[5,6]') AS j WHERE u.k = j.key + 1 \
         RETURNING k, v",
        U,
        "int:6",
    ),
    (
        "UPDATE u SET v = j.value * 10 FROM t JOIN json_each('[1,2]') AS j ON j.value = t.k \
         WHERE u.k = t.k RETURNING k, v",
        U,
        "int:20",
    ),
    (
        "UPDATE u SET v = j.value + 100 FROM json_each('[1,2,3,4]') AS j, t \
         WHERE j.value = u.k AND t.k = 1",
        U,
        "int:104",
    ),
    (
        "UPDATE u SET v = p.name FROM pragma_table_info('w') AS p WHERE p.cid + 1 = u.k \
         RETURNING k, v",
        U,
        "text:7a",
    ),
    // No arguments: WHERE binds the hidden `json` column, as a constant and
    // from the target row.
    (
        "UPDATE u SET v = j.value * 10 FROM json_each() AS j \
         WHERE j.json = '[3]' AND j.value = u.k RETURNING k, v",
        U,
        "int:30",
    ),
    (
        "UPDATE u SET v = j.value * 10 FROM json_each() AS j \
         WHERE j.json = '[' || u.k || ']' AND u.k = 4 RETURNING k, v",
        U,
        "int:40",
    ),
    // A parenthesized join in FROM.
    (
        "UPDATE u SET v = t.hi || w.z FROM (t JOIN w ON w.k = t.k) WHERE t.k = u.k \
         RETURNING k, v",
        U,
        "text:3778",
    ),
    // A WITHOUT ROWID target, and a target with an UPDATE trigger.
    (
        "UPDATE n SET v = fv.hi FROM fv WHERE fv.k = n.k RETURNING k, v",
        N,
        "int:26",
    ),
    (
        "UPDATE n SET v = j.value * 7 FROM json_each('[1,2]') AS j WHERE j.value = n.k \
         RETURNING k, v",
        N,
        "int:14",
    ),
    (
        "UPDATE g SET v = fv.hi FROM fv WHERE fv.k = g.k RETURNING k, v",
        G,
        "text:623e3236",
    ),
    // control: these already matched.
    (
        "UPDATE u SET v = d.x FROM (SELECT 2 AS k, 'q' AS x UNION ALL SELECT 3, 'r') AS d \
         WHERE d.k = u.k RETURNING k, v",
        U,
        "text:72",
    ),
    (
        "WITH c(k, x) AS (VALUES (3, 'm'), (4, 'n')) UPDATE u SET v = c.x FROM c \
         WHERE c.k = u.k RETURNING k, v",
        U,
        "text:6e",
    ),
    (
        "UPDATE u SET v = w.z FROM w WHERE w.k = u.k RETURNING k, v",
        U,
        "text:79",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP` and
/// `CONNECTION_SETUP`; a file-backed fsqlite database is closed and reopened
/// before `CONNECTION_SETUP`.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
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
    };
    f.execute_batch(CONNECTION_SETUP).await.unwrap();
    r.execute_batch(CONNECTION_SETUP).unwrap();
    (f, r)
}

#[test]
fn update_from_views_and_table_functions_matches_stock() {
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
