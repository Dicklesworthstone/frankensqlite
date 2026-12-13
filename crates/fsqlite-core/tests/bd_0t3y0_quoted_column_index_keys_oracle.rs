//! bd-0t3y0: an index on a column whose name needs quoting stores the
//! column's value as its key, as stock SQLite 3.54.1 does.
//!
//! The defect: a plain-column index term was rebuilt into an index key by
//! parsing the bare column name as an SQL expression. A name that is not a
//! bare identifier (`na me`, `order`, `a"b`, `x-y`, `x]y`) failed to parse,
//! or parsed as something else, and INSERT, UPDATE, REPLACE and UPSERT wrote a
//! NULL key: an index probe missed the row, `IS NULL` counted it, fsqlite's
//! integrity_check reported the mismatch, and stock called the file corrupt
//! ("row 1 missing from index pi").
//!
//! Every statement runs on bundled SQLite 3.54.1 and on fsqlite, on `:memory:`
//! and on a file, executed directly and prepared then stepped. Each outcome
//! (rows, or the error text and whether prepare or the step raised it) must
//! equal stock's, and is pinned to stock's so the comparison cannot pass
//! vacuously. On the file, fsqlite closes the database and stock then runs
//! `PRAGMA integrity_check` and every final query on fsqlite's file.
//!
//! Negative cases a naive fix fails: a keyword name (`order`, `group`), a
//! name holding a double quote (`a"b`, which a fix that wraps the name in
//! double quotes without doubling them breaks), a name holding `]` (`x]y`,
//! which bracket-wrapping breaks), and a name that parses as an expression
//! over other names (`x-y`). The unique checks must see the real keys too:
//! a duplicate under the spaced UNIQUE column is a UNIQUE error with stock's
//! column label, not a silent second row. An expression index over the
//! spaced column, a composite index with a DESC spaced term, an index built
//! over existing rows, a WITHOUT ROWID table, and a column renamed to a
//! spaced name by ALTER TABLE RENAME COLUMN are covered as well.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_message(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

/// Stock's outcome, prepared then stepped: rows, or which of the two failed.
fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {}", stock_message(&error)),
    };
    let columns = statement.column_count();
    let mut cursor = statement.raw_query();
    let mut rows = Vec::new();
    loop {
        match cursor.next() {
            Ok(Some(row)) => rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect::<Vec<_>>(),
            ),
            Ok(None) => return format!("rows={rows:?}"),
            Err(error) => return format!("step error: {}", stock_message(&error)),
        }
    }
}

fn render_rows(rows: &[fsqlite_core::connection::Row]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect();
    format!("rows={rows:?}")
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.starts_with("PRAGMA")
}

async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    if !prepared {
        let result = if returns_rows(sql) {
            conn.query(sql).await
        } else {
            conn.execute(sql).await.map(|_| Vec::new())
        };
        return match result {
            Ok(rows) => render_rows(&rows),
            Err(error) => format!("error: {error}"),
        };
    }
    let statement = match conn.prepare(sql).await {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {error}"),
    };
    let result = if returns_rows(sql) {
        statement.query().await
    } else {
        statement.execute().await.map(|_| Vec::new())
    };
    match result {
        Ok(rows) => render_rows(&rows),
        Err(error) => format!("step error: {error}"),
    }
}

/// An outcome as a direct `execute` or `query` reports it, which cannot tell
/// prepare from step.
fn untimed(outcome: &str) -> String {
    outcome
        .strip_prefix("prepare ")
        .or_else(|| outcome.strip_prefix("step "))
        .unwrap_or(outcome)
        .to_owned()
}

const SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, [na me] TEXT, \"order\" INT, \"a\"\"b\" TEXT, \
     \"x-y\" INT, w INT, nm TEXT, \"x]y\" TEXT)",
    "CREATE INDEX p_sp ON p([na me])",
    "CREATE INDEX p_kw ON p(\"order\")",
    "CREATE INDEX p_q ON p(\"a\"\"b\")",
    "CREATE INDEX p_h ON p(\"x-y\")",
    "CREATE INDEX p_comp ON p(w, [na me] DESC)",
    "CREATE INDEX p_expr ON p(lower([na me]))",
    "CREATE INDEX p_nm ON p(nm)",
    "CREATE TABLE u(id INTEGER PRIMARY KEY, [k ey] TEXT UNIQUE, v INT)",
    "CREATE TABLE wr([k ey] TEXT PRIMARY KEY, [v al] INT, \"group\" TEXT) WITHOUT ROWID",
    "CREATE INDEX wr_v ON wr([v al])",
    "CREATE INDEX wr_g ON wr(\"group\", [v al])",
];

/// Writes and the checks between them, each with stock's outcome.
const STEPS: &[(&str, &str)] = &[
    (
        "INSERT INTO p VALUES (1, 'a', 10, 'q1', 5, 1, 'n1', 'b1'), \
         (2, 'B', 20, 'q2', 6, 1, 'n2', 'b2'), (3, 'c', 30, 'q3', 7, 2, 'n3', 'b3')",
        "rows=[]",
    ),
    (
        "INSERT INTO p(id, [na me], \"order\", \"a\"\"b\", \"x-y\", w, nm, \"x]y\") \
         VALUES (4, 'd', 40, 'q4', 8, 2, 'n4', 'b4')",
        "rows=[]",
    ),
    ("PRAGMA integrity_check", "rows=[[\"'ok'\"]]"),
    ("SELECT id FROM p INDEXED BY p_sp WHERE [na me] = 'a'", "rows=[[\"1\"]]"),
    ("SELECT count(*) FROM p WHERE [na me] IS NULL", "rows=[[\"0\"]]"),
    ("UPDATE p SET [na me] = 'z' WHERE id = 2", "rows=[]"),
    ("UPDATE p SET w = 3, \"order\" = 31 WHERE id = 3", "rows=[]"),
    ("DELETE FROM p WHERE id = 4", "rows=[]"),
    (
        "REPLACE INTO p VALUES (3, 'r', 32, 'q3r', 9, 3, 'n3', 'b3r')",
        "rows=[]",
    ),
    ("CREATE INDEX p_late ON p(\"x]y\", [na me])", "rows=[]"),
    ("INSERT INTO u VALUES (1, 'k1', 1), (2, 'k2', 2)", "rows=[]"),
    (
        "INSERT INTO u VALUES (3, 'k1', 3) ON CONFLICT([k ey]) DO UPDATE SET v = v + 100",
        "rows=[]",
    ),
    ("REPLACE INTO u VALUES (4, 'k2', 4)", "rows=[]"),
    ("INSERT OR IGNORE INTO u VALUES (5, 'k1', 5)", "rows=[]"),
    (
        "INSERT INTO u VALUES (6, 'k1', 6)",
        "step error: UNIQUE constraint failed: u.k ey",
    ),
    (
        "UPDATE u SET [k ey] = 'k2' WHERE id = 1",
        "step error: UNIQUE constraint failed: u.k ey",
    ),
    (
        "INSERT INTO wr VALUES ('a', 1, 'g1'), ('b', 2, 'g1'), ('c c', 3, 'g2')",
        "rows=[]",
    ),
    ("UPDATE wr SET [v al] = 20 WHERE [k ey] = 'b'", "rows=[]"),
    ("REPLACE INTO wr VALUES ('c c', 30, 'g3')", "rows=[]"),
    ("ALTER TABLE p RENAME COLUMN nm TO \"n m\"", "rows=[]"),
    (
        "INSERT INTO p VALUES (5, 'e', 50, 'q5', 10, 5, 'n5', 'b5')",
        "rows=[]",
    ),
    ("UPDATE p SET \"n m\" = 'n1x' WHERE id = 1", "rows=[]"),
];

/// Final reads, each with stock's outcome. On the file, stock also runs them
/// on fsqlite's database.
const FINAL: &[(&str, &str)] = &[
    ("SELECT id FROM p INDEXED BY p_sp WHERE [na me] = 'a'", "rows=[[\"1\"]]"),
    ("SELECT id FROM p INDEXED BY p_sp WHERE [na me] = 'z'", "rows=[[\"2\"]]"),
    ("SELECT count(*) FROM p WHERE [na me] IS NULL", "rows=[[\"0\"]]"),
    ("SELECT id FROM p INDEXED BY p_kw WHERE \"order\" = 32", "rows=[[\"3\"]]"),
    ("SELECT id FROM p INDEXED BY p_q WHERE \"a\"\"b\" = 'q2'", "rows=[[\"2\"]]"),
    ("SELECT id FROM p INDEXED BY p_h WHERE \"x-y\" = 9", "rows=[[\"3\"]]"),
    (
        "SELECT id FROM p INDEXED BY p_comp WHERE w = 1 AND [na me] = 'z'",
        "rows=[[\"2\"]]",
    ),
    (
        "SELECT id FROM p INDEXED BY p_expr WHERE lower([na me]) = 'r'",
        "rows=[[\"3\"]]",
    ),
    (
        "SELECT id FROM p INDEXED BY p_late WHERE \"x]y\" = 'b3r' AND [na me] = 'r'",
        "rows=[[\"3\"]]",
    ),
    ("SELECT id FROM p INDEXED BY p_late WHERE \"x]y\" = 'b5'", "rows=[[\"5\"]]"),
    ("SELECT id FROM p INDEXED BY p_nm WHERE \"n m\" = 'n1x'", "rows=[[\"1\"]]"),
    ("SELECT id FROM p INDEXED BY p_nm WHERE \"n m\" = 'n5'", "rows=[[\"5\"]]"),
    (
        "SELECT id, [na me], \"order\", \"a\"\"b\", \"x-y\", w, \"n m\", \"x]y\" \
         FROM p NOT INDEXED ORDER BY id",
        "rows=[[\"1\", \"'a'\", \"10\", \"'q1'\", \"5\", \"1\", \"'n1x'\", \"'b1'\"], \
         [\"2\", \"'z'\", \"20\", \"'q2'\", \"6\", \"1\", \"'n2'\", \"'b2'\"], \
         [\"3\", \"'r'\", \"32\", \"'q3r'\", \"9\", \"3\", \"'n3'\", \"'b3r'\"], \
         [\"5\", \"'e'\", \"50\", \"'q5'\", \"10\", \"5\", \"'n5'\", \"'b5'\"]]",
    ),
    (
        "SELECT id, [k ey], v FROM u ORDER BY id",
        "rows=[[\"1\", \"'k1'\", \"101\"], [\"4\", \"'k2'\", \"4\"]]",
    ),
    ("SELECT id FROM u WHERE [k ey] = 'k1'", "rows=[[\"1\"]]"),
    (
        "SELECT [k ey], [v al], \"group\" FROM wr ORDER BY [k ey]",
        "rows=[[\"'a'\", \"1\", \"'g1'\"], [\"'b'\", \"20\", \"'g1'\"], \
         [\"'c c'\", \"30\", \"'g3'\"]]",
    ),
    ("SELECT [k ey] FROM wr INDEXED BY wr_v WHERE [v al] = 20", "rows=[[\"'b'\"]]"),
    (
        "SELECT [k ey] FROM wr INDEXED BY wr_g WHERE \"group\" = 'g3' AND [v al] = 30",
        "rows=[[\"'c c'\"]]",
    ),
    ("PRAGMA integrity_check", "rows=[[\"'ok'\"]]"),
];

#[test]
fn indexes_on_columns_whose_names_need_quoting_store_real_keys_like_stock() {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        stock.execute_batch(sql).unwrap();
    }
    // Not vacuous: stock gives each pinned outcome.
    for (sql, pinned) in STEPS.iter().chain(FINAL) {
        assert_eq!(stock_outcome(&stock, sql), *pinned, "stock on `{sql}`");
    }
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let file = dir.path().join("bd_0t3y0.db");
                let path = if file_backed {
                    file.to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let label = format!("file_backed={file_backed} prepared={prepared}");
                let conn = Connection::open(&path).await.unwrap();
                for sql in SETUP {
                    conn.execute(sql).await.unwrap();
                }
                for (sql, pinned) in STEPS.iter().chain(FINAL) {
                    let want = if prepared {
                        (*pinned).to_owned()
                    } else {
                        untimed(pinned)
                    };
                    let got = fsqlite_outcome(&conn, sql, prepared).await;
                    if got != want {
                        mismatches.push(format!(
                            "{label} `{sql}`:\n    got  {got}\n    want {want}"
                        ));
                    }
                }
                if !file_backed {
                    continue;
                }
                conn.close().await.unwrap();
                let reader = rusqlite::Connection::open(&file).unwrap();
                for (sql, pinned) in FINAL {
                    let got = stock_outcome(&reader, sql);
                    if got != *pinned {
                        mismatches.push(format!(
                            "{label} stock reading fsqlite's file `{sql}`:\n    \
                             got  {got}\n    want {pinned}"
                        ));
                    }
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} outcome(s) differ from stock:\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
