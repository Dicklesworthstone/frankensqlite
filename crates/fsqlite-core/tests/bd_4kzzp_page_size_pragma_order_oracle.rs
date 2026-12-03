//! bd-4kzzp: `PRAGMA page_size = N` set before the database is initialized must
//! govern the actual page size of the written database and WAL files, and once
//! the database has been materialized (by `PRAGMA journal_mode = WAL`, the
//! first `CREATE TABLE`, or another header write) subsequent `PRAGMA page_size`
//! assignments must not make read-back disagree with the file header.
//!
//! Every test runs against bundled `rusqlite` (SQLite 3.54.1) live and asserts
//! parity on:
//! - read-back `PRAGMA page_size`,
//! - on-disk main-file header bytes 16..18 (decoding `0x0001` as `65536`),
//! - `PRAGMA page_size` after reopen in both FrankenSQLite and stock SQLite,
//! - cross-engine readability (`PRAGMA integrity_check` and row contents).

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    PageSize(u32),
    JournalModeWal,
    CreateTable,
}

fn permutations(page_size: u32) -> [[Step; 3]; 6] {
    let ps = Step::PageSize(page_size);
    let wal = Step::JournalModeWal;
    let tbl = Step::CreateTable;
    [
        [ps, wal, tbl],
        [ps, tbl, wal],
        [wal, ps, tbl],
        [wal, tbl, ps],
        [tbl, ps, wal],
        [tbl, wal, ps],
    ]
}

fn decode_header_page_size(path: &Path) -> u32 {
    let bytes = std::fs::read(path).expect("database file must exist on disk");
    assert!(
        bytes.len() >= 100,
        "database file {} too small for SQLite header: {} bytes",
        path.display(),
        bytes.len()
    );
    let raw = u16::from_be_bytes([bytes[16], bytes[17]]);
    let page_size = if raw == 1 { 65_536 } else { u32::from(raw) };
    assert_eq!(
        bytes.len() % usize::try_from(page_size).expect("page_size fits usize"),
        0,
        "database file {} length {} must be a multiple of header page size {}",
        path.display(),
        bytes.len(),
        page_size
    );
    page_size
}

fn stock_pragma_i64(conn: &rusqlite::Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get(0)).expect(sql)
}

fn stock_pragma_string(conn: &rusqlite::Connection, sql: &str) -> String {
    conn.query_row(sql, [], |row| row.get(0)).expect(sql)
}

async fn fsqlite_pragma_i64(conn: &Connection, sql: &str) -> i64 {
    let rows = conn.query(sql).await.expect(sql);
    assert_eq!(rows.len(), 1, "{sql}: expected 1 row, got {rows:?}");
    match &rows[0].values()[0] {
        SqliteValue::Integer(n) => *n,
        other => panic!("{sql}: expected integer, got {other:?}"),
    }
}

async fn fsqlite_pragma_string(conn: &Connection, sql: &str) -> String {
    let rows = conn.query(sql).await.expect(sql);
    assert_eq!(rows.len(), 1, "{sql}: expected 1 row, got {rows:?}");
    match &rows[0].values()[0] {
        SqliteValue::Text(s) => s.to_string(),
        other => panic!("{sql}: expected text, got {other:?}"),
    }
}

async fn run_step_fsqlite(conn: &Connection, step: Step) {
    match step {
        Step::PageSize(n) => {
            conn.execute(&format!("PRAGMA page_size = {n};"))
                .await
                .expect("fsqlite PRAGMA page_size");
        }
        Step::JournalModeWal => {
            let mode = fsqlite_pragma_string(conn, "PRAGMA journal_mode = WAL;").await;
            assert_eq!(mode.to_ascii_lowercase(), "wal");
        }
        Step::CreateTable => {
            conn.execute("CREATE TABLE t(x INTEGER);")
                .await
                .expect("fsqlite CREATE TABLE");
        }
    }
}

fn run_step_stock(conn: &rusqlite::Connection, step: Step) {
    match step {
        Step::PageSize(n) => {
            conn.execute_batch(&format!("PRAGMA page_size = {n};"))
                .expect("stock PRAGMA page_size");
        }
        Step::JournalModeWal => {
            let mode = stock_pragma_string(conn, "PRAGMA journal_mode = WAL;");
            assert_eq!(mode.to_ascii_lowercase(), "wal");
        }
        Step::CreateTable => {
            conn.execute_batch("CREATE TABLE t(x INTEGER);")
                .expect("stock CREATE TABLE");
        }
    }
}

#[test]
fn page_size_wal_create_table_all_orders_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for page_size in [512_u32, 1024, 8192, 65_536] {
            for (perm_idx, order) in permutations(page_size).into_iter().enumerate() {
                let dir = tempfile::tempdir().expect("tempdir");
                let f_path = dir.path().join(format!("f_{page_size}_{perm_idx}.db"));
                let r_path = dir.path().join(format!("r_{page_size}_{perm_idx}.db"));

                let f_conn = Connection::open(f_path.to_str().expect("utf8 path"))
                    .await
                    .expect("open fsqlite");
                let r_conn = rusqlite::Connection::open(&r_path).expect("open stock");

                for step in order {
                    run_step_fsqlite(&f_conn, step).await;
                    run_step_stock(&r_conn, step);
                }

                // Write a real row so WAL frames and B-tree leaf pages are written
                // under the active page size.
                f_conn
                    .execute("INSERT INTO t VALUES (42);")
                    .await
                    .expect("fsqlite insert");
                r_conn
                    .execute("INSERT INTO t VALUES (42);", [])
                    .expect("stock insert");

                let f_rb = fsqlite_pragma_i64(&f_conn, "PRAGMA page_size;").await;
                let r_rb = stock_pragma_i64(&r_conn, "PRAGMA page_size;");
                let f_jm = fsqlite_pragma_string(&f_conn, "PRAGMA journal_mode;")
                    .await
                    .to_ascii_lowercase();
                let r_jm = stock_pragma_string(&r_conn, "PRAGMA journal_mode;")
                    .to_ascii_lowercase();

                // Header bytes 16..18 must already agree before close as well as after.
                let f_hdr_open = decode_header_page_size(&f_path);
                let r_hdr_open = decode_header_page_size(&r_path);

                f_conn.close().await.expect("close fsqlite");
                r_conn.close().expect("close stock");

                let f_hdr_closed = decode_header_page_size(&f_path);
                let r_hdr_closed = decode_header_page_size(&r_path);

                let f_reopen_conn = Connection::open(f_path.to_str().expect("utf8 path"))
                    .await
                    .expect("reopen fsqlite");
                let f_reopen_ps = fsqlite_pragma_i64(&f_reopen_conn, "PRAGMA page_size;").await;
                let f_rows = f_reopen_conn
                    .query("SELECT x FROM t;")
                    .await
                    .expect("reopen fsqlite select");
                let f_val = match f_rows.first().and_then(|r| r.values().first()) {
                    Some(SqliteValue::Integer(n)) => *n,
                    other => panic!("unexpected reopened fsqlite row: {other:?}"),
                };
                f_reopen_conn.close().await.expect("close reopened fsqlite");

                let r_reopen_conn = rusqlite::Connection::open(&r_path).expect("reopen stock");
                let r_reopen_ps = stock_pragma_i64(&r_reopen_conn, "PRAGMA page_size;");
                r_reopen_conn.close().expect("close reopened stock");

                // Stock SQLite 3.54.1 must also cleanly read the file FrankenSQLite wrote.
                let stock_on_fsqlite =
                    rusqlite::Connection::open(&f_path).expect("stock opens fsqlite db");
                let stock_sees_ps = stock_pragma_i64(&stock_on_fsqlite, "PRAGMA page_size;");
                let stock_ic = stock_pragma_string(&stock_on_fsqlite, "PRAGMA integrity_check;");
                let stock_sees_val: i64 = stock_on_fsqlite
                    .query_row("SELECT x FROM t;", [], |row| row.get(0))
                    .expect("stock reads fsqlite table");
                stock_on_fsqlite
                    .close()
                    .expect("close stock on fsqlite db");

                let f_summary = (
                    f_rb,
                    f_jm,
                    f_hdr_open,
                    f_hdr_closed,
                    f_reopen_ps,
                    stock_sees_ps,
                    stock_ic.as_str(),
                    f_val,
                    stock_sees_val,
                );
                let r_summary = (
                    r_rb,
                    r_jm,
                    r_hdr_open,
                    r_hdr_closed,
                    r_reopen_ps,
                    r_reopen_ps,
                    "ok",
                    42_i64,
                    42_i64,
                );
                if f_summary != r_summary {
                    diffs.push(format!(
                        "page_size={page_size} order={order:?}: fsqlite={f_summary:?}, stock={r_summary:?}"
                    ));
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s) against live stock SQLite 3.54.1:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn page_size_additional_orders_memory_and_vacuum_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let cases: &[(&str, &[&str])] = &[
            (
                "override_before_wal",
                &[
                    "PRAGMA page_size = 1024;",
                    "PRAGMA page_size = 8192;",
                    "PRAGMA journal_mode = WAL;",
                    "CREATE TABLE t(x);",
                ],
            ),
            (
                "delete_then_page_size_then_table",
                &[
                    "PRAGMA journal_mode = DELETE;",
                    "PRAGMA page_size = 1024;",
                    "CREATE TABLE t(x);",
                ],
            ),
            (
                "wal_then_delete_then_page_size_then_table",
                &[
                    "PRAGMA journal_mode = WAL;",
                    "PRAGMA journal_mode = DELETE;",
                    "PRAGMA page_size = 1024;",
                    "CREATE TABLE t(x);",
                ],
            ),
            (
                "user_version_then_page_size_then_table",
                &[
                    "PRAGMA user_version = 7;",
                    "PRAGMA page_size = 1024;",
                    "CREATE TABLE t(x);",
                ],
            ),
            (
                "page_size_then_user_version_then_wal_then_table",
                &[
                    "PRAGMA page_size = 1024;",
                    "PRAGMA user_version = 7;",
                    "PRAGMA journal_mode = WAL;",
                    "CREATE TABLE t(x);",
                ],
            ),
            (
                "rollback_vacuum_applies_deferred_page_size",
                &[
                    "PRAGMA journal_mode = DELETE;",
                    "CREATE TABLE t(x);",
                    "INSERT INTO t VALUES (1);",
                    "PRAGMA page_size = 2048;",
                    "VACUUM;",
                ],
            ),
            (
                "wal_vacuum_does_not_change_page_size",
                &[
                    "PRAGMA journal_mode = WAL;",
                    "CREATE TABLE t(x);",
                    "INSERT INTO t VALUES (1);",
                    "PRAGMA page_size = 2048;",
                    "VACUUM;",
                ],
            ),
        ];

        let mut diffs = Vec::new();
        for (name, stmts) in cases {
            let dir = tempfile::tempdir().expect("tempdir");
            let f_path = dir.path().join(format!("f_{name}.db"));
            let r_path = dir.path().join(format!("r_{name}.db"));

            let f_conn = Connection::open(f_path.to_str().expect("utf8 path"))
                .await
                .expect("open fsqlite");
            let r_conn = rusqlite::Connection::open(&r_path).expect("open stock");

            for stmt in *stmts {
                f_conn.execute(stmt).await.expect(stmt);
                r_conn.execute_batch(stmt).expect(stmt);
            }

            let f_rb = fsqlite_pragma_i64(&f_conn, "PRAGMA page_size;").await;
            let r_rb = stock_pragma_i64(&r_conn, "PRAGMA page_size;");
            let f_uv = fsqlite_pragma_i64(&f_conn, "PRAGMA user_version;").await;
            let r_uv = stock_pragma_i64(&r_conn, "PRAGMA user_version;");
            f_conn.close().await.expect("close fsqlite");
            r_conn.close().expect("close stock");

            let f_hdr = decode_header_page_size(&f_path);
            let r_hdr = decode_header_page_size(&r_path);

            let f_reopen = Connection::open(f_path.to_str().expect("utf8 path"))
                .await
                .expect("reopen fsqlite");
            let f_reopen_ps = fsqlite_pragma_i64(&f_reopen, "PRAGMA page_size;").await;
            f_reopen.close().await.expect("close reopened fsqlite");

            let r_reopen = rusqlite::Connection::open(&r_path).expect("reopen stock");
            let r_reopen_ps = stock_pragma_i64(&r_reopen, "PRAGMA page_size;");
            r_reopen.close().expect("close reopened stock");

            let f_tuple = (f_rb, f_uv, f_hdr, f_reopen_ps);
            let r_tuple = (r_rb, r_uv, r_hdr, r_reopen_ps);
            if f_tuple != r_tuple {
                diffs.push(format!("{name}: fsqlite={f_tuple:?}, stock={r_tuple:?}"));
            }
        }

        // In-memory parity: settable before first table, locked on read-back afterward.
        let f_mem = Connection::open(":memory:").await.expect("open fsqlite mem");
        let r_mem = rusqlite::Connection::open_in_memory().expect("open stock mem");
        f_mem.execute("PRAGMA page_size = 1024;").await.unwrap();
        r_mem.execute_batch("PRAGMA page_size = 1024;").unwrap();
        let f_mem_before = fsqlite_pragma_i64(&f_mem, "PRAGMA page_size;").await;
        let r_mem_before = stock_pragma_i64(&r_mem, "PRAGMA page_size;");
        f_mem.execute("CREATE TABLE t(x);").await.unwrap();
        r_mem.execute_batch("CREATE TABLE t(x);").unwrap();
        f_mem.execute("PRAGMA page_size = 8192;").await.unwrap();
        r_mem.execute_batch("PRAGMA page_size = 8192;").unwrap();
        let f_mem_after = fsqlite_pragma_i64(&f_mem, "PRAGMA page_size;").await;
        let r_mem_after = stock_pragma_i64(&r_mem, "PRAGMA page_size;");
        f_mem.close().await.unwrap();
        r_mem.close().unwrap();
        if (f_mem_before, f_mem_after) != (r_mem_before, r_mem_after) {
            diffs.push(format!(
                ":memory:: fsqlite=({f_mem_before}, {f_mem_after}), stock=({r_mem_before}, {r_mem_after})"
            ));
        }

        assert!(
            diffs.is_empty(),
            "{} divergence(s) against live stock SQLite 3.54.1:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn page_size_512_and_65536_wal_overflow_roundtrip_with_stock() {
    asupersync::test_utils::run_test(|| async {
        for (page_size, payload_len) in [(512_u32, 4_096_usize), (65_536_u32, 100_000_usize)] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(format!("overflow_{page_size}.db"));
            let conn = Connection::open(path.to_str().expect("utf8 path"))
                .await
                .expect("open fsqlite");
            conn.execute(&format!("PRAGMA page_size = {page_size};"))
                .await
                .expect("set page_size");
            let jm = fsqlite_pragma_string(&conn, "PRAGMA journal_mode = WAL;").await;
            assert_eq!(jm.to_ascii_lowercase(), "wal");
            conn.execute("CREATE TABLE blobs(id INTEGER PRIMARY KEY, p BLOB);")
                .await
                .expect("create table");
            conn.execute(&format!(
                "INSERT INTO blobs VALUES (1, zeroblob({payload_len}));"
            ))
            .await
            .expect("insert overflow blob");
            assert_eq!(
                fsqlite_pragma_i64(&conn, "PRAGMA page_size;").await,
                i64::from(page_size)
            );
            conn.close().await.expect("close fsqlite");

            assert_eq!(decode_header_page_size(&path), page_size);

            let stock = rusqlite::Connection::open(&path).expect("stock opens fsqlite db");
            assert_eq!(
                stock_pragma_i64(&stock, "PRAGMA page_size;"),
                i64::from(page_size)
            );
            assert_eq!(stock_pragma_string(&stock, "PRAGMA integrity_check;"), "ok");
            let seen_len: i64 = stock
                .query_row("SELECT length(p) FROM blobs WHERE id = 1;", [], |r| r.get(0))
                .expect("stock reads blob length");
            assert_eq!(seen_len, i64::try_from(payload_len).unwrap());
            stock.close().expect("close stock");
        }
    });
}
