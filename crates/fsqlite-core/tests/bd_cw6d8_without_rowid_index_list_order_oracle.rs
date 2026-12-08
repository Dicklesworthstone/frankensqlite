//! bd-cw6d8 — PRAGMA index_list orders a WITHOUT ROWID table's PRIMARY KEY
//! as stock does.
//!
//! Stock lists a table's indexes newest first (an ON CONFLICT REPLACE index
//! after the others). A WITHOUT ROWID table's PRIMARY KEY is built by CREATE
//! TABLE, so it is older than every CREATE INDEX on the table: after
//! `CREATE TABLE x(k PRIMARY KEY, v) WITHOUT ROWID; CREATE INDEX xi ON x(v)`
//! stock lists xi at seq 0 and the key at seq 1. fsqlite synthesizes the key's
//! row (it has no schema row) and spliced it in as newer than every CREATE
//! INDEX whenever it was the table's last auto-index, so it listed the key
//! first.
//!
//! The key is not simply last either: in `y(a, b UNIQUE, c, PRIMARY KEY(c,
//! a))` the UNIQUE auto-index is older than the key and follows it. Compared
//! with rusqlite (bundled 3.54.1), the pragma and its table-valued form, in
//! memory, in a file, after reopening it, and with fsqlite reading stock's
//! file.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: [&str; 9] = [
    "CREATE TABLE x(k PRIMARY KEY, v) WITHOUT ROWID; CREATE INDEX xi ON x(v)",
    "CREATE TABLE x2(k PRIMARY KEY, u UNIQUE, v) WITHOUT ROWID; CREATE INDEX x2i ON x2(v)",
    "CREATE TABLE y(a, b UNIQUE, c, PRIMARY KEY(c, a)) WITHOUT ROWID; CREATE INDEX yi ON y(b, c)",
    "CREATE TABLE z(a PRIMARY KEY ON CONFLICT REPLACE, b UNIQUE, c) WITHOUT ROWID; \
     CREATE INDEX zi ON z(c)",
    "CREATE TABLE z2(a UNIQUE, b PRIMARY KEY ON CONFLICT REPLACE, c) WITHOUT ROWID; \
     CREATE INDEX z2i ON z2(c)",
    "CREATE TABLE v(a UNIQUE ON CONFLICT REPLACE, b PRIMARY KEY, c) WITHOUT ROWID; \
     CREATE INDEX vi ON v(c)",
    "CREATE TABLE w(a, b, PRIMARY KEY(a, b), UNIQUE(b)) WITHOUT ROWID; \
     CREATE UNIQUE INDEX wi ON w(b, a); CREATE INDEX wj ON w(a) WHERE b > 0",
    "CREATE TABLE r(a PRIMARY KEY, b UNIQUE, c); CREATE INDEX ri ON r(c)",
    "CREATE TABLE n(a PRIMARY KEY, b) WITHOUT ROWID",
];

const TABLES: [&str; 9] = ["x", "x2", "y", "z", "z2", "v", "w", "r", "n"];

type Rows = Vec<String>;

fn frank_value(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("blob of {} bytes", b.len()),
    }
}

fn stock_value(v: rusqlite::types::ValueRef<'_>) -> String {
    match v {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
        rusqlite::types::ValueRef::Real(f) => format!("{f:?}"),
        rusqlite::types::ValueRef::Text(s) => format!("'{}'", String::from_utf8_lossy(s)),
        rusqlite::types::ValueRef::Blob(b) => format!("blob of {} bytes", b.len()),
    }
}

async fn frank(conn: &Connection, sql: &str) -> Result<Rows, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(frank_value)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Result<Rows, String> {
    let mut statement = conn.prepare(sql).map_err(|e| e.to_string())?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|e| e.to_string())?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|e| e.to_string())? {
        out.push(
            (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect::<Vec<_>>()
                .join("|"),
        );
    }
    Ok(out)
}

fn queries() -> Vec<String> {
    TABLES
        .iter()
        .flat_map(|t| {
            [
                format!("PRAGMA index_list({t})"),
                format!("SELECT * FROM pragma_index_list('{t}') ORDER BY seq"),
            ]
        })
        .collect()
}

/// Compares every query between `f` and `r`, and returns stock's rows for
/// `PRAGMA index_list(<table>)` by table.
async fn compare(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    mismatches: &mut Vec<String>,
) -> Vec<(String, Rows)> {
    let mut stock_lists = Vec::new();
    for sql in queries() {
        let theirs = stock(r, &sql);
        let ours = frank(f, &sql).await;
        if ours != theirs {
            mismatches.push(format!(
                "{mode}: {sql}\n  fsqlite {ours:?}\n  stock   {theirs:?}"
            ));
        }
        if let Some(table) = sql
            .strip_prefix("PRAGMA index_list(")
            .and_then(|rest| rest.strip_suffix(')'))
        {
            stock_lists.push((table.to_owned(), theirs.unwrap()));
        }
    }
    stock_lists
}

fn premise(stock_lists: &[(String, Rows)], mode: &str) {
    let list = |table: &str| {
        stock_lists
            .iter()
            .find(|(name, _)| name == table)
            .map(|(_, rows)| rows.clone())
            .unwrap()
    };
    // The key follows a later CREATE INDEX ...
    assert_eq!(
        list("x"),
        ["0|'xi'|0|'c'|0", "1|'sqlite_autoindex_x_1'|1|'pk'|0"],
        "{mode}: stock lists xi first"
    );
    // ... and precedes an older UNIQUE auto-index.
    assert_eq!(
        list("y").last().map(String::as_str),
        Some("2|'sqlite_autoindex_y_1'|1|'u'|0"),
        "{mode}: stock lists y's UNIQUE auto-index last"
    );
}

async fn open_pair(dir: &Path) -> (Connection, rusqlite::Connection) {
    (
        Connection::open(dir.join("frank.db").to_str().unwrap())
            .await
            .unwrap(),
        rusqlite::Connection::open(dir.join("stock.db")).unwrap(),
    )
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// bd-cw6d8 — in memory.
#[test]
fn without_rowid_index_list_orders_the_key_as_stock_in_memory_bd_cw6d8() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in SETUP {
            f.execute_batch(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        let mut mismatches = Vec::new();
        let stock_lists = compare(&f, &r, "memory", &mut mismatches).await;
        premise(&stock_lists, "memory");
        report(&mismatches);
    });
}

/// bd-cw6d8 — in a file, after reopening it, and with fsqlite reading the
/// file stock wrote.
#[test]
fn without_rowid_index_list_orders_the_key_as_stock_in_a_file_bd_cw6d8() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut mismatches = Vec::new();
        {
            let (f, r) = open_pair(dir.path()).await;
            for sql in SETUP {
                f.execute_batch(sql).await.unwrap();
                r.execute_batch(sql).unwrap();
            }
            let stock_lists = compare(&f, &r, "file", &mut mismatches).await;
            premise(&stock_lists, "file");
            f.close().await.unwrap();
        }
        {
            let (f, r) = open_pair(dir.path()).await;
            compare(&f, &r, "reopen", &mut mismatches).await;
            f.close().await.unwrap();
        }
        let f = Connection::open(dir.path().join("stock.db").to_str().unwrap())
            .await
            .unwrap();
        let r = rusqlite::Connection::open(dir.path().join("stock.db")).unwrap();
        compare(&f, &r, "fsqlite reads stock's file", &mut mismatches).await;
        report(&mismatches);
    });
}
