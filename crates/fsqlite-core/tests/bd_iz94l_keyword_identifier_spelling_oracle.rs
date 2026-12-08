#![recursion_limit = "512"]

//! bd-iz94l: a keyword written as a name keeps its spelling. Stock reads the
//! text of an identifier token whatever its kind, so `CREATE TABLE
//! Action(Key INT)` stores the table `Action` with the column `Key`, a result
//! column `Key` is headed `Key`, and a refusal names `TEMP` as written. The
//! parser lowercased every keyword token used as a name, so fsqlite reported
//! `action`, `key` and `temp` in sqlite_master, pragma_table_info, result
//! headers, CREATE TABLE AS column definitions and error messages, sorted
//! sqlite_master by the lowered names, and wrote them into the schema text an
//! ALTER TABLE RENAME stores (`CREATE TABLE "query"(.. plan TEXT ..)`).
//!
//! Each case runs on fsqlite and on rusqlite's bundled SQLite: rows and result
//! column names for queries, the message for refusals. The schema is then
//! written to a file and read back, which parses the stored text again.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &[&str] = &[
    "CREATE TABLE Action(Key INT, Abort TEXT, Temp INT)",
    "INSERT INTO Action VALUES (1, 'x', 3)",
    "CREATE INDEX Desc ON Action(Key)",
    "CREATE VIEW Row AS SELECT Key AS Replace, Abort FROM Action",
    "CREATE TABLE c2 AS SELECT Key, Abort AS Plan FROM Action",
    // ALTER writes the names it is given into the stored schema text.
    "CREATE TABLE Ignore(Key INTEGER PRIMARY KEY, Abort TEXT UNIQUE)",
    "ALTER TABLE Ignore RENAME COLUMN Abort TO Plan",
    "ALTER TABLE Ignore RENAME TO Query",
    "ALTER TABLE Query ADD COLUMN Replace TEXT DEFAULT 'r'",
    "INSERT INTO Query(Key, Plan) VALUES (1, 'x')",
    "CREATE TABLE Rows(Key INT REFERENCES Query(Key))",
    "CREATE TRIGGER After AFTER INSERT ON Rows BEGIN SELECT 1; END",
    // Last: a TEMP table does not survive the reopen.
    "CREATE TEMP TABLE tt(z)",
];

/// Queries whose rows and result column names must match stock.
const QUERIES: &[&str] = &[
    "SELECT Key, Abort, Action.Key, main.Action.Temp FROM Action",
    "SELECT * FROM Action",
    "SELECT Action.* FROM Action",
    "SELECT name FROM pragma_table_info('Action')",
    "SELECT name FROM pragma_table_info('c2')",
    "SELECT * FROM Row",
    "SELECT * FROM c2",
    "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY name",
    "SELECT 1 AS Desc, 2 AS Over",
    "SELECT Ignore.Key FROM Action AS Ignore",
    "SELECT Key.value FROM json_each('[7]') AS Key",
    "SELECT * FROM TEMP.tt",
    "SELECT * FROM Query",
    "SELECT name, \"unique\", origin FROM pragma_index_list('Query')",
    "SELECT \"table\", \"from\", \"to\" FROM pragma_foreign_key_list('Rows')",
];

/// Statements stock refuses, with the name as written in the message.
const REFUSALS: &[&str] = &[
    "SELECT Replace.Nope FROM Action AS Replace",
    "SELECT * FROM Abort",
    "SELECT Rollback(1)",
    "SELECT * FROM TEMP.nosuch",
    "CREATE VIEW v1 AS SELECT * FROM TEMP.tt",
    "INSERT INTO Query(Key, Plan) VALUES (2, 'x')",
    "INSERT INTO Query(Key, Nope) VALUES (3, 'z')",
];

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

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(m))
        | rusqlite::Error::SqlInputError { msg: m, .. } => m,
        other => other.to_string(),
    }
}

/// Result column names, then rows; or the error message.
async fn frank(conn: &Connection, sql: &str) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let names = conn
        .prepare(sql)
        .await
        .map_err(|e| e.to_string())?
        .column_names()
        .clone();
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok((
        names,
        rows.iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
    ))
}

fn stock(
    conn: &rusqlite::Connection,
    sql: &str,
) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let mut st = conn.prepare(sql).map_err(stock_message)?;
    let names = st.column_names().map(str::to_owned).collect();
    let n = st.column_count();
    let rows = st
        .query_map([], |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        })
        .map_err(stock_message)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(stock_message)?;
    Ok((names, rows))
}

async fn compare(f: &Connection, r: &rusqlite::Connection, label: &str, diffs: &mut Vec<String>) {
    for sql in QUERIES {
        let fr = frank(f, sql).await;
        let rr = stock(r, sql);
        if fr != rr {
            diffs.push(format!(
                "  [{label}] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
            ));
        }
    }
}

#[test]
fn keyword_names_keep_their_spelling_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in SETUP {
            f.execute(sql).await.unwrap();
            r.execute(sql, []).unwrap();
        }

        // The premise: stock keeps the spelling. A lowercasing oracle would
        // make every comparison below vacuous.
        let premise = stock(&r, QUERIES[0]).unwrap();
        assert_eq!(premise.0, ["Key", "Abort", "Key", "Temp"], "stock premise");

        let mut diffs = Vec::new();
        compare(&f, &r, "memory", &mut diffs).await;
        for sql in REFUSALS {
            let fr = f.execute(sql).await.map(|_| ()).map_err(|e| e.to_string());
            let rr = r.execute(sql, []).map(|_| ()).map_err(stock_message);
            assert!(rr.is_err(), "stock accepted `{sql}`");
            if fr != rr {
                diffs.push(format!(
                    "  [refusal] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
                ));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} keyword-spelling divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn keyword_names_keep_their_spelling_after_reopen() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let frank_path = frank_path.to_str().unwrap();
        {
            let f = Connection::open(frank_path).await.unwrap();
            let r = rusqlite::Connection::open(&stock_path).unwrap();
            // The TEMP table does not survive a reopen; the rest does.
            for sql in &SETUP[..SETUP.len() - 1] {
                f.execute(sql).await.unwrap();
                r.execute(sql, []).unwrap();
            }
            f.close().await.unwrap();
        }
        let f = Connection::open(frank_path).await.unwrap();
        let r = rusqlite::Connection::open(&stock_path).unwrap();
        let temp_table = SETUP[SETUP.len() - 1];
        f.execute(temp_table).await.unwrap();
        r.execute(temp_table, []).unwrap();
        let mut diffs = Vec::new();
        compare(&f, &r, "reopened", &mut diffs).await;
        assert!(
            diffs.is_empty(),
            "{} keyword-spelling divergence(s) vs rusqlite after reopen:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
