//! bd-ffxhe: leaving WAL before the first write must work as in stock SQLite.
//!
//! A cleanly closed WAL database reopens with a zero-byte, header-less `-wal`
//! (bd-w4pr1.13.10), and a non-default `PRAGMA page_size` on an empty database
//! reinstalls one (bd-4kzzp). Switching such a database to any rollback
//! journal mode before anything was written answered `database is busy
//! (recovery in progress)` and left it in WAL.
//!
//! Every case runs the same steps against bundled `rusqlite` (SQLite 3.54.1)
//! in the same test and compares the `journal_mode` answers, the rows, the
//! main-file header's format bytes 18-19 and page size, that any `-wal` left
//! after close is empty, the journal mode stock reopens each file in, and
//! stock's own `integrity_check` of the FrankenSQLite file.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const ROLLBACK_MODES: [&str; 5] = ["DELETE", "TRUNCATE", "PERSIST", "MEMORY", "OFF"];

#[derive(Clone, Copy, Debug)]
enum Creator {
    Stock,
    Fsqlite,
}

fn wal_path(db: &Path) -> PathBuf {
    let mut name = db.as_os_str().to_os_string();
    name.push("-wal");
    PathBuf::from(name)
}

fn header_format_bytes(db: &Path) -> [u8; 2] {
    let bytes = std::fs::read(db).expect("database file exists");
    assert!(bytes.len() >= 100, "{} lacks a header", db.display());
    [bytes[18], bytes[19]]
}

fn header_page_size(db: &Path) -> u32 {
    let bytes = std::fs::read(db).expect("database file exists");
    let raw = u16::from_be_bytes([bytes[16], bytes[17]]);
    if raw == 1 { 65_536 } else { u32::from(raw) }
}

/// A WAL database holding rows 1, 2 and 3, cleanly closed by `creator`.
async fn build_wal_database(creator: Creator, path: &Path) {
    let setup = "CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (1), (2), (3);";
    match creator {
        Creator::Stock => {
            let conn = rusqlite::Connection::open(path).expect("stock open");
            let mode: String = conn
                .query_row("PRAGMA journal_mode = WAL;", [], |row| row.get(0))
                .expect("stock WAL");
            assert_eq!(mode, "wal");
            conn.execute_batch(setup).expect("stock setup");
            conn.close().expect("stock close");
        }
        Creator::Fsqlite => {
            let conn = Connection::open(path.to_str().expect("utf8 path"))
                .await
                .expect("fsqlite open");
            let rows = conn
                .query("PRAGMA journal_mode = WAL;")
                .await
                .expect("fsqlite WAL");
            assert_eq!(text(&rows[0].values()[0]), "wal");
            conn.execute_batch(setup).await.expect("fsqlite setup");
            conn.close().await.expect("fsqlite close");
        }
    }
}

fn text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Text(s) => s.to_string().to_ascii_lowercase(),
        SqliteValue::Integer(n) => n.to_string(),
        other => format!("{other:?}"),
    }
}

/// Each statement's first value, or its error, in order.
async fn run_fsqlite(path: &Path, statements: &[String]) -> Vec<String> {
    let conn = Connection::open(path.to_str().expect("utf8 path"))
        .await
        .expect("fsqlite open");
    let mut answers = Vec::new();
    for sql in statements {
        answers.push(match conn.query(sql).await {
            Ok(rows) => rows
                .first()
                .and_then(|row| row.values().first())
                .map_or_else(|| "<no row>".to_owned(), text),
            Err(error) => format!("error: {error}"),
        });
    }
    conn.close().await.expect("fsqlite close");
    answers
}

fn run_stock(path: &Path, statements: &[String]) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    let mut answers = Vec::new();
    for sql in statements {
        let answer = conn.query_row(sql, [], |row| {
            Ok(match row.get_ref(0)? {
                rusqlite::types::ValueRef::Text(s) => {
                    String::from_utf8_lossy(s).to_ascii_lowercase()
                }
                rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                other => format!("{other:?}"),
            })
        });
        answers.push(match answer {
            Ok(value) => value,
            Err(rusqlite::Error::QueryReturnedNoRows) => "<no row>".to_owned(),
            Err(error) => format!("error: {error}"),
        });
    }
    conn.close().expect("stock close");
    answers
}

/// Compare everything observable after both engines ran `statements`.
fn compare(
    label: &str,
    f_path: &Path,
    r_path: &Path,
    f: &[String],
    r: &[String],
    diffs: &mut Vec<String>,
) {
    if f != r {
        diffs.push(format!("{label}: answers fsqlite={f:?} stock={r:?}"));
    }
    let (f_fmt, r_fmt) = (header_format_bytes(f_path), header_format_bytes(r_path));
    if f_fmt != r_fmt {
        diffs.push(format!(
            "{label}: header bytes 18-19 fsqlite={f_fmt:?} stock={r_fmt:?}"
        ));
    }
    let (f_ps, r_ps) = (header_page_size(f_path), header_page_size(r_path));
    if f_ps != r_ps {
        diffs.push(format!(
            "{label}: header page size fsqlite={f_ps} stock={r_ps}"
        ));
    }
    // Stock unlinks the `-wal` when it leaves WAL; FrankenSQLite truncates it
    // to zero bytes and keeps it (`WalBackend::retire_empty_wal`), which stock
    // reads as no WAL. No WAL byte may survive, and stock must reopen the file
    // in the journal mode it reopens its own in.
    let f_wal_len = std::fs::metadata(wal_path(f_path)).map_or(0, |meta| meta.len());
    if f_wal_len != 0 {
        diffs.push(format!("{label}: fsqlite left a {f_wal_len}-byte -wal"));
    }
    let (f_mode, f_check) = stock_view(f_path);
    let (r_mode, _) = stock_view(r_path);
    if f_mode != r_mode {
        diffs.push(format!(
            "{label}: stock reopens journal_mode fsqlite file={f_mode} own file={r_mode}"
        ));
    }
    if f_check != "ok" {
        diffs.push(format!(
            "{label}: stock integrity_check of fsqlite file = {f_check}"
        ));
    }
}

/// Stock's `journal_mode` and `integrity_check` of the database at `path`.
fn stock_view(path: &Path) -> (String, String) {
    let conn = rusqlite::Connection::open(path).expect("stock reopens");
    let query = |sql: &str| {
        conn.query_row(sql, [], |row| row.get::<_, String>(0))
            .unwrap_or_else(|error| format!("error: {error}"))
    };
    let view = (
        query("PRAGMA journal_mode;"),
        query("PRAGMA integrity_check;"),
    );
    conn.close().expect("close stock reopen");
    view
}

#[test]
fn reopened_wal_database_leaves_wal_before_first_write_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for creator in [Creator::Stock, Creator::Fsqlite] {
            for read_first in [false, true] {
                for mode in ROLLBACK_MODES {
                    let label = format!("{creator:?} read_first={read_first} {mode}");
                    let dir = tempfile::tempdir().expect("tempdir");
                    let f_path = dir.path().join("f.db");
                    let r_path = dir.path().join("r.db");
                    build_wal_database(creator, &f_path).await;
                    build_wal_database(creator, &r_path).await;
                    let mut statements = Vec::new();
                    if read_first {
                        statements.push("SELECT count(*) FROM t;".to_owned());
                    }
                    statements.push(format!("PRAGMA journal_mode = {mode};"));
                    statements.push("PRAGMA journal_mode;".to_owned());
                    statements.push("SELECT sum(x) FROM t;".to_owned());
                    statements.push("INSERT INTO t VALUES (4) RETURNING x;".to_owned());
                    statements.push("SELECT sum(x) FROM t;".to_owned());
                    let f = run_fsqlite(&f_path, &statements).await;
                    let r = run_stock(&r_path, &statements);
                    compare(&label, &f_path, &r_path, &f, &r, &mut diffs);
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergences:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn page_size_then_rollback_journal_mode_on_empty_database_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for page_size in [1024_u32, 8192, 65_536] {
            for mode in ["DELETE", "TRUNCATE"] {
                let label = format!("page_size={page_size} {mode}");
                let dir = tempfile::tempdir().expect("tempdir");
                let f_path = dir.path().join("f.db");
                let r_path = dir.path().join("r.db");
                let statements = vec![
                    format!("PRAGMA page_size = {page_size};"),
                    format!("PRAGMA journal_mode = {mode};"),
                    "CREATE TABLE t(x INTEGER);".to_owned(),
                    "INSERT INTO t VALUES (7) RETURNING x;".to_owned(),
                    "PRAGMA page_size;".to_owned(),
                    "PRAGMA journal_mode;".to_owned(),
                ];
                let f = run_fsqlite(&f_path, &statements).await;
                let r = run_stock(&r_path, &statements);
                compare(&label, &f_path, &r_path, &f, &r, &mut diffs);
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergences:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
