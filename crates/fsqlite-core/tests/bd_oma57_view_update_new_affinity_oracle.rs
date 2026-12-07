//! bd-oma57: UPDATE on a view with an INSTEAD OF UPDATE trigger handed NEW
//! to the trigger without the view's column affinities. Stock applies them
//! (INSTEAD OF is coded as BEFORE, whose `sqlite3TableAffinity` runs over
//! every NEW column, on the FROM path too); a view INSERT applies none.
//!
//! A view column read from a table column has that column's affinity, a CAST
//! its type's; an expression column, an untyped column and a compound column
//! whose arms disagree have none (an INT arm beside a REAL arm keeps INT).
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its rows (or error) and the trigger log, which
//! records `typeof`/`quote` of NEW, must match stock's. Non-vacuity: each
//! case names the log stock's triggers write. The `control` cases (both
//! compound orders, and view INSERT) already matched; a naive first-arm or
//! INSERT-side affinity fails them.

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

/// Views over `b(n INT, t TEXT, r REAL, x)`, each with an INSTEAD OF trigger
/// that logs `typeof`/`quote` of NEW: `v` (table, CAST and expression
/// columns), `w` (explicit column list), `u` and `u2` (compounds whose arms
/// disagree), `vv` (a view over `v`), `j` (a join with an untyped column),
/// `g` (a compound of an INT and a REAL arm).
const SETUP: &str = "CREATE TABLE b(id INTEGER PRIMARY KEY, n INT, t TEXT, r REAL, x); \
     INSERT INTO b VALUES (1, 1, 'a', 1.5, 'z'); \
     CREATE TABLE k(v); \
     INSERT INTO k VALUES ('7'); \
     CREATE TABLE log(m); \
     CREATE VIEW v AS SELECT id, n, t, r, x, CAST(x AS INTEGER) AS c, n + 0 AS e FROM b; \
     CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN INSERT INTO log VALUES ('i ' || \
         typeof(new.n) || typeof(new.t) || typeof(new.r) || typeof(new.x) || typeof(new.c) || \
         typeof(new.e) || ' ' || quote(new.r) || quote(new.c)); END; \
     CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN INSERT INTO log VALUES ('u ' || \
         typeof(new.n) || typeof(new.t) || typeof(new.r) || typeof(new.x) || typeof(new.c) || \
         typeof(new.e) || ' ' || quote(new.r) || quote(new.c) || ' ' || typeof(old.n) || \
         typeof(old.r)); END; \
     CREATE VIEW w(a, b2, c2) AS SELECT n, r, t FROM b; \
     CREATE TRIGGER wu INSTEAD OF UPDATE ON w BEGIN INSERT INTO log VALUES ('w ' || \
         typeof(new.a) || typeof(new.b2) || typeof(new.c2) || ' ' || quote(new.c2)); END; \
     CREATE VIEW u AS SELECT n AS p FROM b UNION ALL SELECT t FROM b; \
     CREATE TRIGGER uu INSTEAD OF UPDATE ON u BEGIN \
         INSERT INTO log VALUES ('c ' || quote(new.p)); END; \
     CREATE VIEW u2 AS SELECT t AS p FROM b UNION ALL SELECT n FROM b; \
     CREATE TRIGGER uu2 INSTEAD OF UPDATE ON u2 BEGIN \
         INSERT INTO log VALUES ('c2 ' || quote(new.p)); END; \
     CREATE VIEW vv AS SELECT * FROM v; \
     CREATE TRIGGER vvu INSTEAD OF UPDATE ON vv BEGIN \
         INSERT INTO log VALUES ('vv ' || quote(new.n) || quote(new.c)); END; \
     CREATE VIEW j AS SELECT b.n, k.v FROM b, k; \
     CREATE TRIGGER ju INSTEAD OF UPDATE ON j BEGIN \
         INSERT INTO log VALUES ('j ' || quote(new.n) || quote(new.v)); END; \
     CREATE VIEW g AS SELECT n FROM b WHERE 0 UNION SELECT r FROM b; \
     CREATE TRIGGER gu INSTEAD OF UPDATE ON g BEGIN \
         INSERT INTO log VALUES ('g ' || quote(new.n)); END;";

const CHECK: &str = "SELECT group_concat(m, ' | ') FROM (SELECT m FROM log ORDER BY rowid)";

/// Each statement with the tagged trigger log stock writes.
const CASES: &[(&str, &str)] = &[
    (
        "UPDATE v SET n = '5', t = 3.0, r = '6', x = '9', c = '8.0', e = '4'",
        "text:7520696e7465676572746578747265616c74657874696e74656765727465787420362e303820696e74656765727265616c",
    ),
    (
        "UPDATE v SET n = '5', r = '6', c = '8.0' \
         RETURNING typeof(n), typeof(r), typeof(c), quote(r), quote(c), quote(e)",
        "text:7520696e7465676572746578747265616c74657874696e7465676572696e746567657220362e303820696e74656765727265616c",
    ),
    (
        "UPDATE v SET n = n || '', r = 2",
        "text:7520696e7465676572746578747265616c74657874696e7465676572696e746567657220322e303020696e74656765727265616c",
    ),
    (
        "UPDATE v SET n = 'abc', r = '1e2', c = ' 12 '",
        "text:752074657874746578747265616c74657874696e7465676572696e7465676572203130302e30313220696e74656765727265616c",
    ),
    (
        "UPDATE v SET n = k.v, r = k.v, c = '12', t = 3.0 FROM k",
        "text:7520696e7465676572746578747265616c74657874696e7465676572696e746567657220372e30313220696e74656765727265616c",
    ),
    (
        "UPDATE v SET n = (SELECT v FROM k), r = (SELECT v FROM k WHERE v <> v.t)",
        "text:7520696e7465676572746578747265616c74657874696e7465676572696e746567657220372e303020696e74656765727265616c",
    ),
    (
        "UPDATE w SET a = '9', b2 = '9', c2 = 9",
        "text:7720696e74656765727265616c7465787420273927",
    ),
    // control: compound arms that disagree convert nothing, in either order.
    ("UPDATE u SET p = '4'", "text:6320273427207c206320273427"),
    ("UPDATE u2 SET p = 4", "text:63322034207c2063322034"),
    ("UPDATE vv SET n = '3', c = '3'", "text:7676203333"),
    ("UPDATE j SET n = '2', v = '2'", "text:6a2032273227"),
    ("UPDATE g SET n = '2'", "text:672032"),
    // control: a view INSERT converts nothing.
    (
        "INSERT INTO v(id, n, t, r, x, c, e) VALUES (2, '7', 8, '3', '9', '4', '4')",
        "text:692074657874696e74656765727465787474657874746578747465787420273327273427",
    ),
    (
        "INSERT INTO v SELECT 3, '7', 8, '3', '9', '4', '4'",
        "text:692074657874696e74656765727465787474657874746578747465787420273327273427",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`. File-backed,
/// both are closed and reopened first, so fsqlite's views and triggers are
/// the ones its schema reload rebuilds.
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
fn view_update_new_carries_view_column_affinity_as_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for &(sql, needle) in CASES {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = (stock(&r, sql), stock(&r, CHECK));
                    assert!(
                        format!("{expected:?}").contains(&format!("\"{needle}\"")),
                        "stock: {sql} -> {expected:?} lacks {needle}"
                    );
                    let returned = fsqlite(&f, sql, prepared).await;
                    let actual = (returned, fsqlite(&f, CHECK, false).await);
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
