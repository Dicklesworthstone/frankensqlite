//! bd-sjhvv: `CREATE TABLE aux.x AS SELECT ...` into an `ATTACH ':memory:'`
//! database failed in autocommit whenever the SELECT returned rows ("table x
//! already exists", or "database is busy") and left a half-made table that
//! aux.sqlite_master did not hold. The delegation ran the child's CTAS step
//! directly, outside the child's statement machinery, so in autocommit no
//! transaction spanned the table creation, the row replay and the
//! sqlite_master write. Inside BEGIN ... COMMIT it worked, because the
//! child was enrolled in a transaction. The delegation now opens the
//! child's transaction for the step when none is open.
//!
//! Each CTAS runs on stock (rusqlite's bundled SQLite 3.54.1) and on fsqlite
//! with `aux` in memory and as a file, in autocommit, inside BEGIN ... COMMIT
//! and inside BEGIN ... ROLLBACK, ad hoc and prepared. `changes()`, the
//! table's aux.sqlite_master sql and its rows must match stock's. With `aux`
//! a file, a fresh connection reattaches it and must read the same sql and
//! rows. Non-vacuity: each case names stock's result in compact form
//! (`changes|sql|rows`). The base code missed every autocommit case with
//! `aux` in memory and a non-empty source. The controls are the empty
//! source, `IF NOT EXISTS` on an existing table, and the COMMIT and
//! ROLLBACK modes.
//! Local-only: no CI workflow runs fsqlite-core integration targets.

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

/// A missing table reads as `no such table`; other errors as themselves.
fn normalize_error(error: &str) -> String {
    if error.contains("no such table") {
        "no such table".to_owned()
    } else {
        error.to_owned()
    }
}

/// The table's aux.sqlite_master sql (`none` when absent) and its rows, each
/// value tagged with its type (or the error reading them).
#[derive(Debug, PartialEq, Eq)]
struct Catalog {
    sql: String,
    rows: Result<Vec<Vec<String>>, String>,
}

/// What the CTAS left: `changes()`, the catalog in the same session, and,
/// with `aux` a file, the catalog a fresh connection reads.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    changes: i64,
    catalog: Catalog,
    reopened: Option<Catalog>,
}

impl Outcome {
    /// `changes|sql|rows`, rows as `a:b` joined by spaces, type tags dropped.
    fn compact(&self) -> String {
        let value = |tagged: &String| -> String {
            if tagged == "NULL" {
                return "N".to_owned();
            }
            tagged
                .split_once(':')
                .map_or_else(|| tagged.clone(), |(_, value)| value.to_owned())
        };
        let rows = match &self.catalog.rows {
            Ok(rows) => rows
                .iter()
                .map(|row| row.iter().map(value).collect::<Vec<_>>().join(":"))
                .collect::<Vec<_>>()
                .join(" "),
            Err(error) => error.clone(),
        };
        format!("{}|{}|{rows}", self.changes, self.catalog.sql)
    }
}

/// How the CTAS runs.
#[derive(Clone, Copy, Debug)]
enum Mode {
    Autocommit,
    Commit,
    Rollback,
}

const SETUP: &str = "CREATE TABLE aux.u(id INTEGER PRIMARY KEY, y INT, s TEXT); \
    INSERT INTO aux.u VALUES (1,10,'p'),(2,20,'q'),(3,30,'p'); \
    CREATE TABLE m(a INT); \
    INSERT INTO m VALUES (7),(9),(8);";

fn catalog_sql(table: &str) -> String {
    format!("SELECT coalesce((SELECT sql FROM aux.sqlite_master WHERE name = '{table}'), 'none')")
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut statement = conn.prepare(sql)?;
    let width = statement.column_count();
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
    }
    Ok(out)
}

fn stock_catalog(conn: &rusqlite::Connection, table: &str) -> rusqlite::Result<Catalog> {
    let sql = conn.query_row(&catalog_sql(table), [], |row| row.get(0))?;
    let rows = stock_rows(conn, &format!("SELECT * FROM aux.{table}"))
        .map_err(|error| normalize_error(&error.to_string()));
    Ok(Catalog { sql, rows })
}

fn stock(
    dir: &tempfile::TempDir,
    aux_file: bool,
    sql: &str,
    table: &str,
    mode: Mode,
) -> Result<Outcome, String> {
    let run = || -> rusqlite::Result<Outcome> {
        let aux = aux_path(dir, "r", aux_file);
        let conn = rusqlite::Connection::open_in_memory()?;
        conn.execute_batch(&format!("ATTACH '{aux}' AS aux"))?;
        conn.execute_batch(SETUP)?;
        if !matches!(mode, Mode::Autocommit) {
            conn.execute_batch("BEGIN")?;
        }
        conn.execute_batch(sql)?;
        match mode {
            Mode::Autocommit => {}
            Mode::Commit => conn.execute_batch("COMMIT")?,
            Mode::Rollback => conn.execute_batch("ROLLBACK")?,
        }
        let changes = conn.query_row("SELECT changes()", [], |row| row.get(0))?;
        let catalog = stock_catalog(&conn, table)?;
        drop(conn);
        let reopened = if aux_file {
            let conn = rusqlite::Connection::open_in_memory()?;
            conn.execute_batch(&format!("ATTACH '{aux}' AS aux"))?;
            Some(stock_catalog(&conn, table)?)
        } else {
            None
        };
        Ok(Outcome {
            changes,
            catalog,
            reopened,
        })
    };
    run().map_err(|error| error.to_string())
}

fn rows_f(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

async fn fsqlite_catalog(conn: &Connection, table: &str) -> Result<Catalog, String> {
    let sql = conn
        .query(&catalog_sql(table))
        .await
        .map_err(|e| e.to_string())?;
    let sql = match sql.first().and_then(|row| row.values().first()) {
        Some(SqliteValue::Text(text)) => {
            String::from_utf8_lossy(text.as_bytes_direct()).into_owned()
        }
        other => return Err(format!("catalog sql read {other:?}")),
    };
    let rows = conn
        .query(&format!("SELECT * FROM aux.{table}"))
        .await
        .map(|rows| rows_f(&rows))
        .map_err(|error| normalize_error(&error.to_string()));
    Ok(Catalog { sql, rows })
}

/// fsqlite's outcome, the CTAS run ad hoc (`false`) or prepared (`true`).
async fn fsqlite(
    dir: &tempfile::TempDir,
    aux_file: bool,
    sql: &str,
    table: &str,
    mode: Mode,
    prepared: bool,
) -> Result<Outcome, String> {
    let aux = aux_path(dir, "f", aux_file);
    let conn = Connection::open(":memory:")
        .await
        .map_err(|e| e.to_string())?;
    conn.execute(&format!("ATTACH '{aux}' AS aux"))
        .await
        .map_err(|e| e.to_string())?;
    conn.execute_batch(SETUP).await.map_err(|e| e.to_string())?;
    if !matches!(mode, Mode::Autocommit) {
        conn.execute("BEGIN").await.map_err(|e| e.to_string())?;
    }
    if prepared {
        let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
        statement.execute().await.map_err(|e| e.to_string())?;
    } else {
        conn.execute(sql).await.map_err(|e| e.to_string())?;
    }
    match mode {
        Mode::Autocommit => {}
        Mode::Commit => {
            conn.execute("COMMIT").await.map_err(|e| e.to_string())?;
        }
        Mode::Rollback => {
            conn.execute("ROLLBACK").await.map_err(|e| e.to_string())?;
        }
    }
    let changes = conn
        .query("SELECT changes()")
        .await
        .map_err(|e| e.to_string())?;
    let changes = match changes.first().and_then(|row| row.values().first()) {
        Some(SqliteValue::Integer(n)) => *n,
        other => return Err(format!("changes() read {other:?}")),
    };
    let catalog = fsqlite_catalog(&conn, table).await?;
    conn.close().await.map_err(|e| e.to_string())?;
    let reopened = if aux_file {
        let conn = Connection::open(":memory:")
            .await
            .map_err(|e| e.to_string())?;
        conn.execute(&format!("ATTACH '{aux}' AS aux"))
            .await
            .map_err(|e| e.to_string())?;
        let catalog = fsqlite_catalog(&conn, table).await?;
        conn.close().await.map_err(|e| e.to_string())?;
        Some(catalog)
    } else {
        None
    };
    Ok(Outcome {
        changes,
        catalog,
        reopened,
    })
}

fn aux_path(dir: &tempfile::TempDir, prefix: &str, aux_file: bool) -> String {
    if aux_file {
        let path = dir.path().join(format!("{prefix}_aux.db"));
        path.to_str().unwrap().to_owned()
    } else {
        ":memory:".to_owned()
    }
}

/// Each CTAS, the table it reads back, and stock's compact result when it
/// commits (autocommit or COMMIT). Under ROLLBACK a new table is gone.
const CASES: &[(&str, &str, &str)] = &[
    (
        "CREATE TABLE aux.c AS SELECT * FROM aux.u",
        "c",
        "3|CREATE TABLE c(id INT,y INT,s TEXT)|1:10:p 2:20:q 3:30:p",
    ),
    (
        "CREATE TABLE aux.c AS SELECT id, y * 2 AS dbl FROM aux.u WHERE y > 15",
        "c",
        "3|CREATE TABLE c(id INT,dbl)|2:40 3:60",
    ),
    (
        "CREATE TABLE aux.c AS VALUES (1, 'a'), (2, 'b')",
        "c",
        "3|CREATE TABLE c(column1,column2)|1:a 2:b",
    ),
    (
        "CREATE TABLE aux.c AS SELECT a, a * 2 AS b FROM main.m ORDER BY a DESC",
        "c",
        "3|CREATE TABLE c(a INT,b)|9:18 8:16 7:14",
    ),
    (
        "CREATE TABLE aux.c AS SELECT s, count(*) AS n FROM aux.u GROUP BY s",
        "c",
        "3|CREATE TABLE c(s TEXT,n)|p:2 q:1",
    ),
    // Controls: an empty source, and IF NOT EXISTS on an existing table.
    (
        "CREATE TABLE aux.c AS SELECT * FROM aux.u WHERE 0",
        "c",
        "3|CREATE TABLE c(id INT,y INT,s TEXT)|",
    ),
    (
        "CREATE TABLE IF NOT EXISTS aux.u AS SELECT 1",
        "u",
        "3|CREATE TABLE u(id INTEGER PRIMARY KEY, y INT, s TEXT)|1:10:p 2:20:q 3:30:p",
    ),
];

#[test]
fn attached_ctas_matches_stock_in_every_transaction_mode() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for &(sql, table, committed) in CASES {
            for mode in [Mode::Autocommit, Mode::Commit, Mode::Rollback] {
                let stock_compact = match mode {
                    Mode::Rollback if table == "c" => "3|none|no such table",
                    _ => committed,
                };
                for aux_file in [false, true] {
                    for prepared in [false, true] {
                        let dir = tempfile::tempdir().unwrap();
                        let expected = stock(&dir, aux_file, sql, table, mode);
                        assert_eq!(
                            expected.as_ref().map(Outcome::compact).as_deref(),
                            Ok(stock_compact),
                            "stock: {mode:?} {sql}"
                        );
                        let actual = fsqlite(&dir, aux_file, sql, table, mode, prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "{mode:?} aux_file={aux_file} prepared={prepared} {sql}: \
                                 fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                    }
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
