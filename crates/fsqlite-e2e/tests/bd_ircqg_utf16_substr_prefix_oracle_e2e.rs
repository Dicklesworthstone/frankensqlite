//! bd-ircqg: on a UTF-16 database, `substr(col, 1, N)` returns the first N
//! characters of a long TEXT cell, as stock does.
//!
//! Codegen lowers `substr(col, 1, <integer>)` and `substr(col, 1, ?N)` to
//! `ColumnSubstrPrefix`. For a cell longer than 4N+8 bytes the opcode reads
//! only that window of the record (GH#400). It decoded the window as UTF-8,
//! so a UTF-16le ASCII cell came back as one character (cut at the first NUL
//! byte), and a non-ASCII or UTF-16be cell came back as ''.
//!
//! Stock SQLite 3.54.1 (rusqlite, bundled) writes each file and answers every
//! query on it first; fsqlite then opens the same file and must give the same
//! answers. The rows cover a window that ends between the halves of a
//! surrogate pair, NUL inside and past the prefix, and unpaired surrogates
//! inside and past the window (those take the whole-cell path). An UPDATE
//! storing `substr(b, 1, 4)` must persist what stock persists: the opcode
//! serves writes too. A UTF-8 file is the control. Stock outcomes for two rows
//! are pinned, and the test checks EXPLAIN still shows `ColumnSubstrPrefix`,
//! so it cannot pass vacuously.

use fsqlite::{Connection, FrankenError, SqliteValue};

const ROWS: &[&str] = &[
    "INSERT INTO t VALUES (1, 'a' || printf('%.*c', 20, char(128512)))",
    "INSERT INTO t VALUES (2, printf('%.*c', 300, 'é'))",
    "INSERT INTO t VALUES (3, 'ab' || char(0) || 'cd' || printf('%.*c', 200, 'z'))",
    "INSERT INTO t VALUES (4, 'abcdefgh' || char(0) || printf('%.*c', 200, 'z'))",
    "INSERT INTO t VALUES (5, 'ab' || printf('%.*c', 30, char(128512)) || 'end')",
    "INSERT INTO t VALUES (6, printf('%.*c', 40, 'x'))",
    "INSERT INTO t VALUES (7, 'short')",
    "INSERT INTO t VALUES (8, NULL)",
];

/// Rows only a UTF-16 file can hold: TEXT with an unpaired surrogate, made by
/// casting UTF-16le bytes. Row 9's sits inside every prefix window; row 10's
/// lies past them.
const UTF16LE_ONLY_ROWS: &[&str] = &[
    "INSERT INTO t VALUES (9, CAST(x'610000d86200630064006500' AS TEXT) || printf('%.*c', 100, 'q'))",
    "INSERT INTO t VALUES (10, printf('%.*c', 60, 'r') || CAST(x'00d8' AS TEXT) || printf('%.*c', 100, 'q'))",
];

const QUERIES: &[&str] = &[
    "SELECT a, substr(b, 1, 0) FROM t ORDER BY a",
    "SELECT a, substr(b, 1, 1) FROM t ORDER BY a",
    "SELECT a, substr(b, 1, 4) FROM t ORDER BY a",
    "SELECT a, substr(b, 1, 6) FROM t ORDER BY a",
    "SELECT a, substr(b, 1, 50) FROM t ORDER BY a",
    "SELECT a, substring(b, 1, 4) FROM t ORDER BY a",
    "SELECT a, length(substr(b, 1, 4)), unicode(substr(b, 1, 6)) FROM t ORDER BY a",
    "SELECT a, substr(b, 0, 5) FROM t ORDER BY a",
];

/// `substr(b, 1, ?1)`: the prefix length read from a bound parameter.
const BOUND_QUERY: &str = "SELECT a, substr(b, 1, ?1) FROM t ORDER BY a";
const BOUND_LENGTHS: &[i64] = &[3, 7];

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str, bind: Option<i64>) -> String {
    let mut statement = conn.prepare(sql).unwrap();
    if let Some(value) = bind {
        statement.raw_bind_parameter(1, value).unwrap();
    }
    let columns = statement.column_count();
    let mut cursor = statement.raw_query();
    let mut rows = Vec::new();
    while let Some(row) = cursor.next().unwrap() {
        rows.push(
            (0..columns)
                .map(|index| render_stock(row.get::<_, rusqlite::types::Value>(index).unwrap()))
                .collect::<Vec<_>>()
                .join("|"),
        );
    }
    rows.join("; ")
}

fn render_outcome(result: Result<Vec<fsqlite::Row>, FrankenError>) -> String {
    match result {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(render_fsqlite)
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(error) => format!("error: {error}"),
    }
}

/// One query and the answer stock gave on its own file.
struct Expected {
    label: String,
    sql: &'static str,
    bind: Option<i64>,
    stock: String,
}

/// The write case: an UPDATE storing `substr(b, 1, 4)` runs the same opcode,
/// so a wrong prefix would be persisted.
const UPDATE_SQL: &str = "UPDATE t SET b = substr(b, 1, 4) WHERE a <= 6";
const AFTER_UPDATE: &str = "SELECT a, b, length(b) FROM t ORDER BY a";

/// Stock writes the rows to `path` in `encoding`.
fn build_stock_file(path: &std::path::Path, encoding: &str) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(&format!("PRAGMA encoding = '{encoding}'"))
        .unwrap();
    conn.execute_batch("CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)")
        .unwrap();
    for sql in ROWS {
        conn.execute_batch(sql).unwrap();
    }
    if encoding == "UTF-16le" {
        for sql in UTF16LE_ONLY_ROWS {
            conn.execute_batch(sql).unwrap();
        }
    }
    let stored: String = conn
        .query_row("PRAGMA encoding", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        stored, encoding,
        "stock must have written a {encoding} file"
    );
    conn
}

/// Stock writes `path` in `encoding` and answers every query on it.
fn stock_file(path: &std::path::Path, encoding: &str) -> Vec<Expected> {
    let conn = build_stock_file(path, encoding);
    let mut expected: Vec<Expected> = QUERIES
        .iter()
        .map(|&sql| Expected {
            label: sql.to_owned(),
            sql,
            bind: None,
            stock: stock_outcome(&conn, sql, None),
        })
        .collect();
    expected.extend(BOUND_LENGTHS.iter().map(|&len| Expected {
        label: format!("{BOUND_QUERY} with ?1 = {len}"),
        sql: BOUND_QUERY,
        bind: Some(len),
        stock: stock_outcome(&conn, BOUND_QUERY, Some(len)),
    }));
    expected
}

#[test]
fn utf16_substr_prefix_reads_whole_characters() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut mismatches = Vec::new();
        for encoding in ["UTF-16le", "UTF-16be", "UTF-8"] {
            let path = dir.path().join(format!("bd_ircqg_{encoding}.db"));
            let expected = stock_file(&path, encoding);
            let prefix4 = &expected[2];
            assert_eq!(prefix4.sql, QUERIES[2]);
            assert!(
                prefix4.stock.contains("2|'éééé'") && prefix4.stock.contains("6|'xxxx'"),
                "stock SQLite 3.54.1 outcome moved for `{}` on {encoding}: {}",
                prefix4.sql,
                prefix4.stock
            );

            let conn = Connection::open(path.to_string_lossy().into_owned())
                .await
                .unwrap();
            let explain = conn
                .query("EXPLAIN SELECT a, substr(b, 1, 4) FROM t")
                .await
                .unwrap();
            assert!(
                explain.iter().any(|row| row
                    .values()
                    .iter()
                    .any(|value| value == &SqliteValue::Text("ColumnSubstrPrefix".into()))),
                "the literal prefix must run through ColumnSubstrPrefix on {encoding}"
            );
            for case in &expected {
                let actual = match case.bind {
                    None => render_outcome(conn.query(case.sql).await),
                    Some(len) => render_outcome(
                        conn.query_with_params(case.sql, &[SqliteValue::Integer(len)])
                            .await,
                    ),
                };
                if actual != case.stock {
                    mismatches.push(format!(
                        "{encoding} `{}`\n  stock:   {}\n  fsqlite: {actual}",
                        case.label, case.stock
                    ));
                }
            }

            // Stock runs the UPDATE on a second file with the same rows;
            // fsqlite runs it on the file it has open.
            let stock_updated = {
                let path = dir
                    .path()
                    .join(format!("bd_ircqg_{encoding}_stock_update.db"));
                let stock = build_stock_file(&path, encoding);
                stock.execute_batch(UPDATE_SQL).unwrap();
                stock_outcome(&stock, AFTER_UPDATE, None)
            };
            let actual = match conn.execute(UPDATE_SQL).await {
                Ok(_) => render_outcome(conn.query(AFTER_UPDATE).await),
                Err(error) => format!("error: {error}"),
            };
            if actual != stock_updated {
                mismatches.push(format!(
                    "{encoding} `{UPDATE_SQL}` then `{AFTER_UPDATE}`\n  stock:   \
                     {stock_updated}\n  fsqlite: {actual}"
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "substr prefixes on stock-written files diverge:\n{}",
            mismatches.join("\n")
        );
    });
}
