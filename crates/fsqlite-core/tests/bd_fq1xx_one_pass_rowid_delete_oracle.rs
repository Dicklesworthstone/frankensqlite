//! bd-fq1xx keeper: `DELETE ... WHERE <rowid> = <constant>` deletes the row
//! where its seek lands, in one pass, as stock's ONEPASS_SINGLE does, instead
//! of collecting the rowid and seeking it again. Every row, index entry,
//! trigger effect and change count must be the ones stock SQLite 3.54.1
//! leaves after the same statements, and stock's `PRAGMA integrity_check`
//! must pass on our file.
//!
//! Specifically kills:
//! 1. A one-pass delete that skips or misplaces index maintenance: a plain,
//!    a partial and an expression index on the table.
//! 2. A one-pass delete that takes a key no rowid equals for a rowid, or
//!    loses the NUMERIC affinity a key takes: '7', ' 11', 8.0, 9.5, NULL, a
//!    blob, '1.8e1', -0.0, 'abc' and the extreme integers, as literals in
//!    both operand orders through `rowid`, `oid` and `_rowid_`, and as bound
//!    parameters.
//! 3. A one-pass delete that loses trigger or foreign-key work: an AFTER
//!    DELETE trigger logging OLD, a BEFORE DELETE trigger deleting the next
//!    row, ON DELETE CASCADE children, and the change count of each
//!    statement.
//! 4. A one-pass delete whose write escapes a savepoint rolled back or a
//!    transaction rolled back.
//!
//! The RETURNING form, which keeps two passes, runs beside it.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use std::sync::Arc;

const SCHEMA: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
     CREATE INDEX t_a ON t(a); \
     CREATE INDEX t_bp ON t(b) WHERE a > 0; \
     CREATE INDEX t_ex ON t(abs(a), b); \
     CREATE TABLE log(x TEXT); \
     CREATE TRIGGER t_after AFTER DELETE ON t BEGIN \
       INSERT INTO log(x) VALUES ('t ' || old.id || ' ' || old.a || ' ' || old.b); END; \
     CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT); \
     CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id) ON DELETE CASCADE); \
     CREATE INDEX c_pid ON c(pid); \
     CREATE TRIGGER p_before BEFORE DELETE ON p WHEN old.id % 7 = 0 BEGIN \
       DELETE FROM p WHERE id = old.id + 1; END;";

const LOAD: &str = "INSERT INTO t(id, a, b) WITH RECURSIVE g(x) AS (SELECT 1 UNION ALL \
     SELECT x + 1 FROM g WHERE x < 2000) SELECT x, (x * 37) % 101 - 50, 'b' || (x * 13 % 300) FROM g; \
     INSERT INTO t(id, a, b) VALUES (9223372036854775807, 1, 'max'), (-9223372036854775807, -1, 'min'); \
     INSERT INTO p(id, v) WITH RECURSIVE g(x) AS (SELECT 1 UNION ALL \
     SELECT x + 1 FROM g WHERE x < 60) SELECT x, 'p' || x FROM g; \
     INSERT INTO c(id, pid) SELECT id, id % 60 + 1 FROM t WHERE id BETWEEN 1 AND 300;";

const DELETE_T: &str = "DELETE FROM t WHERE id = ?1";
const DELETE_P: &str = "DELETE FROM p WHERE id = ?1";

#[derive(Clone)]
enum Key {
    Int(i64),
    Real(f64),
    Text(&'static str),
    Blob(&'static [u8]),
    Null,
}

impl Key {
    fn ours(&self) -> SqliteValue {
        match self {
            Self::Int(n) => SqliteValue::Integer(*n),
            Self::Real(r) => SqliteValue::Float(*r),
            Self::Text(s) => SqliteValue::Text((*s).into()),
            Self::Blob(b) => SqliteValue::Blob(Arc::from(*b)),
            Self::Null => SqliteValue::Null,
        }
    }

    fn stock(&self) -> rusqlite::types::Value {
        use rusqlite::types::Value;
        match self {
            Self::Int(n) => Value::Integer(*n),
            Self::Real(r) => Value::Real(*r),
            Self::Text(s) => Value::Text((*s).to_owned()),
            Self::Blob(b) => Value::Blob(b.to_vec()),
            Self::Null => Value::Null,
        }
    }
}

enum Step {
    Sql(&'static str),
    /// Each key through one prepared statement.
    Keys(&'static str, Vec<Key>),
}

fn ids(range: impl Iterator<Item = i64>) -> Vec<Key> {
    range.map(Key::Int).collect()
}

fn script() -> Vec<Step> {
    use Step::{Keys, Sql};
    vec![
        Sql("DELETE FROM t WHERE id = 5"),
        Sql("DELETE FROM t WHERE 6 = id"),
        Sql("DELETE FROM t WHERE rowid = '7'"),
        Sql("DELETE FROM t WHERE _rowid_ = 8.0"),
        Sql("DELETE FROM t WHERE oid = 9.5"),
        Sql("DELETE FROM t WHERE id = NULL"),
        Sql("DELETE FROM t WHERE id = -3"),
        Sql("DELETE FROM t WHERE id = X'3130'"),
        Sql("DELETE FROM t WHERE id = ' 11'"),
        Sql("DELETE FROM t WHERE id = 999999"),
        Sql("DELETE FROM t WHERE id = 9223372036854775807"),
        Sql("DELETE FROM t WHERE id = 5"),
        Keys(
            DELETE_T,
            vec![
                Key::Int(12),
                Key::Text("13"),
                Key::Text(" 14 "),
                Key::Real(15.0),
                Key::Real(16.5),
                Key::Null,
                Key::Blob(b"17"),
                Key::Text("1.8e1"),
                Key::Int(i64::MIN),
                Key::Int(-9_223_372_036_854_775_807),
                Key::Text("abc"),
                Key::Real(-0.0),
                Key::Int(12),
            ],
        ),
        Sql("DELETE FROM t WHERE id = (SELECT max(id) FROM t WHERE id < 1000)"),
        // Deletes in a transaction, some inside a savepoint rolled back.
        Sql("BEGIN"),
        Keys(DELETE_T, ids((100..=160).step_by(3))),
        Sql("SAVEPOINT s"),
        Keys(DELETE_T, ids(200..=240)),
        Sql("ROLLBACK TO s"),
        Keys(DELETE_T, ids(235..=250)),
        Sql("RELEASE s"),
        Sql("COMMIT"),
        Sql("BEGIN"),
        Keys(DELETE_T, ids(300..=340)),
        Sql("ROLLBACK"),
        // ON DELETE CASCADE, and a BEFORE trigger deleting the next row.
        Keys(
            DELETE_P,
            vec![
                Key::Int(7),
                Key::Int(8),
                Key::Int(14),
                Key::Int(3),
                Key::Text("21"),
                Key::Int(22),
            ],
        ),
        // RETURNING keeps two passes.
        Sql("DELETE FROM t WHERE id = 400 RETURNING id, a, b"),
        Sql("DELETE FROM t WHERE id = 400 RETURNING id"),
        Sql("DELETE FROM t WHERE rowid = 401 RETURNING a + 1"),
        // Many single-row deletes, the fk_delete shape, in autocommit.
        Keys(DELETE_T, ids((500..=1_500).step_by(7))),
    ]
}

const DIGESTS: [&str; 6] = [
    "SELECT count(*), sum(id), sum(a), group_concat(b) FROM (SELECT * FROM t ORDER BY id)",
    "SELECT count(*), sum(id), sum(a) FROM t INDEXED BY t_a WHERE a >= -1000",
    "SELECT count(*), group_concat(x, ',') FROM (SELECT x FROM log ORDER BY rowid)",
    "SELECT count(*), sum(id), group_concat(v) FROM (SELECT * FROM p ORDER BY id)",
    "SELECT count(*), sum(id), sum(pid) FROM c",
    "PRAGMA integrity_check",
];

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(r) => format!("{r:?}"),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Blob(b) => format!("X{b:?}"),
    }
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
    rows.iter()
        .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| {
                    Ok(match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                        rusqlite::types::ValueRef::Real(r) => format!("{r:?}"),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8_lossy(text).into_owned()
                        }
                        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                        rusqlite::types::ValueRef::Blob(b) => format!("X{b:?}"),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .join(";")
}

fn stock_digests(conn: &rusqlite::Connection) -> Vec<String> {
    DIGESTS.iter().map(|d| stock_rows(conn, d)).collect()
}

/// Each statement's outcome: its RETURNING rows, the change count it
/// reported and `changes()` after it.
async fn run_ours(path: &str) -> Vec<String> {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute("PRAGMA foreign_keys=ON").await.expect("fk");
    conn.execute_batch(SCHEMA).await.expect("schema");
    conn.execute_batch(LOAD).await.expect("load");
    let mut outcomes = Vec::new();
    for step in script() {
        match step {
            Step::Sql(sql) if sql.contains("RETURNING") => {
                let rows = ours_rows(&conn, sql).await;
                let changes = ours_rows(&conn, "SELECT changes()").await;
                outcomes.push(format!("{sql} -> [{rows}] changes() {changes}"));
            }
            Step::Sql(sql) => {
                let reported = conn
                    .execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
                if sql.starts_with("DELETE") {
                    let changes = ours_rows(&conn, "SELECT changes()").await;
                    outcomes.push(format!("{sql} -> {reported} changes() {changes}"));
                }
            }
            Step::Keys(sql, keys) => {
                let statement = conn.prepare(sql).await.expect("prepare");
                for key in keys {
                    let value = key.ours();
                    let reported = statement
                        .execute_with_params(std::slice::from_ref(&value))
                        .await
                        .unwrap_or_else(|e| panic!("fsqlite {sql} {value:?}: {e}"));
                    let changes = ours_rows(&conn, "SELECT changes()").await;
                    outcomes.push(format!("{sql} {} -> {reported} changes() {changes}", tag(&value)));
                }
            }
        }
    }
    let mut out = vec![outcomes.join("\n")];
    for digest in DIGESTS {
        out.push(ours_rows(&conn, digest).await);
    }
    conn.close().await.expect("close");
    out
}

fn run_stock(path: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("open");
    stock_rows(&conn, "PRAGMA journal_mode=WAL");
    conn.execute_batch("PRAGMA foreign_keys=ON").expect("fk");
    conn.execute_batch(SCHEMA).expect("schema");
    conn.execute_batch(LOAD).expect("load");
    let mut outcomes = Vec::new();
    for step in script() {
        match step {
            Step::Sql(sql) if sql.contains("RETURNING") => {
                let rows = stock_rows(&conn, sql);
                let changes = stock_rows(&conn, "SELECT changes()");
                outcomes.push(format!("{sql} -> [{rows}] changes() {changes}"));
            }
            Step::Sql(sql) => {
                let reported = conn
                    .execute(sql, [])
                    .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
                if sql.starts_with("DELETE") {
                    let changes = stock_rows(&conn, "SELECT changes()");
                    outcomes.push(format!("{sql} -> {reported} changes() {changes}"));
                }
            }
            Step::Keys(sql, keys) => {
                let mut statement = conn.prepare(sql).expect("prepare");
                for key in keys {
                    let reported = statement
                        .execute([key.stock()])
                        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
                    let changes = stock_rows(&conn, "SELECT changes()");
                    outcomes.push(format!(
                        "{sql} {} -> {reported} changes() {changes}",
                        tag(&key.ours())
                    ));
                }
            }
        }
    }
    let mut out = vec![outcomes.join("\n")];
    out.extend(stock_digests(&conn));
    out
}

fn first_difference(ours: &[String], stock: &[String]) -> Option<String> {
    if ours.len() != stock.len() {
        return Some(format!("{} results vs stock's {}", ours.len(), stock.len()));
    }
    for (i, (o, s)) in ours.iter().zip(stock).enumerate() {
        if o != s {
            let line = o
                .lines()
                .zip(s.lines())
                .find(|(ol, sl)| ol != sl)
                .map_or_else(String::new, |(ol, sl)| format!(": ours `{ol}`, stock `{sl}`"));
            return Some(format!("result {i} differs{line}"));
        }
    }
    None
}

#[test]
fn bd_fq1xx_rowid_deletes_match_stock_and_pass_its_integrity_check() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ours_path = dir.path().join("ours.db");
        let ours_path = ours_path.to_str().expect("utf-8 path");
        let stock_path = dir.path().join("stock.db");
        let ours = run_ours(ours_path).await;
        let stock = run_stock(stock_path.to_str().expect("utf-8 path"));
        // Non-vacuity: keys found rows and missed some, the triggers logged
        // and cascaded, and stock's file is sound.
        assert!(stock[0].contains("-> 1 changes() 1"), "{}", stock[0]);
        assert!(stock[0].contains("-> 0 changes() 0"), "{}", stock[0]);
        assert!(stock[0].contains("[400|"), "{}", stock[0]);
        assert_ne!(stock[3], "0|", "the AFTER trigger logged");
        assert_eq!(stock.last().map(String::as_str), Some("ok"));
        let mut diffs = Vec::new();
        if let Some(diff) = first_difference(&ours, &stock) {
            diffs.push(diff);
        }
        let reader = rusqlite::Connection::open(ours_path).expect("stock opens ours");
        if let Some(diff) = first_difference(&stock_digests(&reader), &stock[1..]) {
            diffs.push(format!("stock reading ours: {diff}"));
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    });
}
