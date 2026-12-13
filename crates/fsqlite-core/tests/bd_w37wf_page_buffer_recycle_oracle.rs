//! bd-w37wf keeper: page images that the pager copies into recycled
//! page-size buffers read exactly as stock SQLite reads them.
//!
//! The pager copies every page a transaction fetches (a shared-cache hit or a
//! file read) into an owned buffer, and the b-tree drops that buffer when its
//! cursor moves on. bd-w37wf keeps the buffers of dropped fetch copies in a
//! per-thread pool (one page size at a time: a fetch copy of another size
//! switches it) and hands them to the next copies. This test makes the pool
//! turn over constantly: four databases (rollback and WAL journals; 1 KiB,
//! 4 KiB and 64 KiB pages) are open at once on one thread with a tiny page
//! cache, and every query step runs on each of them in turn, so the pool
//! switches between three sizes while joins, index range scans, rowid
//! lookups, updates and deletes run. Every answer,
//! including whole rows whose text names their own row id, is compared with
//! rusqlite's (stock SQLite), and both engines must pass `integrity_check`.
//!
//! Fails a pool that hands a buffer back with any byte of its earlier image
//! still in it (a page would read as another page, or as itself before an
//! update), one that gives a buffer of one page size to a copy of another,
//! and one whose dropped write-set images leak into later reads.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const A_ROWS: i64 = 3_000;
const B_ROWS: i64 = 6_000;
const P_ROWS: i64 = 500;
const PAD: &str = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyzabcdefgh";

/// (label, journal mode, page size, fewest pages the shape must span). The
/// 16-page cache holds a small share of the 1 KiB and 4 KiB files; the 64 KiB
/// file is there for its buffer size, its cold reads still miss.
const VARIANTS: [(&str, &str, u32, i64); 4] = [
    ("delete_4k", "DELETE", 4096, 64),
    ("wal_4k", "WAL", 4096, 64),
    ("wal_1k", "WAL", 1024, 256),
    ("delete_64k", "DELETE", 65536, 4),
];

fn setup(journal_mode: &str, page_size: u32) -> Vec<String> {
    vec![
        format!("PRAGMA page_size={page_size}"),
        format!("PRAGMA journal_mode={journal_mode}"),
        "PRAGMA cache_size=16".to_owned(),
        "CREATE TABLE a(id INTEGER PRIMARY KEY, k INTEGER, v TEXT)".to_owned(),
        "CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INTEGER, w TEXT)".to_owned(),
        "CREATE TABLE p(k INTEGER)".to_owned(),
        format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {A_ROWS}) \
             INSERT INTO a SELECT i, (i * 7919) % {A_ROWS}, 'a-' || i || '-{PAD}' FROM n"
        ),
        format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {B_ROWS}) \
             INSERT INTO b SELECT i, (i * 104729) % {A_ROWS} + 1, 'b-' || i || '-' || substr('{PAD}', 1, i % 50) FROM n"
        ),
        "CREATE INDEX b_a ON b(a_id)".to_owned(),
        format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {P_ROWS}) \
             INSERT INTO p SELECT (i * 6007) % {A_ROWS} + 1 FROM n"
        ),
    ]
}

/// One query step, run on every variant in turn.
enum Step {
    Read(&'static str),
    Write(&'static str),
}

const STEPS: &[Step] = &[
    Step::Read(
        "SELECT count(*), sum(a.k), sum(length(b.w)), sum(b.id % 1000) FROM a JOIN b ON b.a_id = a.id",
    ),
    Step::Read(
        "SELECT count(*), sum(b.id), sum(length(b.w)) FROM b WHERE a_id BETWEEN 100 AND 900",
    ),
    Step::Read(
        "SELECT count(*), sum(length(a.v)), sum(unicode(substr(a.v, 3, 1))) FROM p JOIN a ON a.id = p.k",
    ),
    Step::Read("SELECT group_concat(id || ':' || v, ';') FROM a WHERE id % 97 = 0"),
    // No index on either key: the join builds a temporary b-tree whose own
    // page images (never fetch copies) are dropped between fetches.
    Step::Read("SELECT count(*), sum(a.id), sum(length(a.v)) FROM p JOIN a ON a.k = p.k"),
    Step::Read("SELECT group_concat(id || ':' || a_id || ':' || w, ';') FROM b WHERE id % 211 = 0"),
    Step::Write("UPDATE a SET v = 'u-' || id || '-' || substr(v, 1, 40) WHERE id % 5 = 0"),
    Step::Read(
        "SELECT count(*), sum(length(v)), sum(CASE WHEN v LIKE 'u-%' THEN 1 ELSE 0 END) FROM a",
    ),
    Step::Read("SELECT group_concat(id || ':' || v, ';') FROM a WHERE id % 89 = 0"),
    Step::Write("DELETE FROM b WHERE id % 3 = 0"),
    Step::Write("UPDATE b SET w = w || '+' || a_id WHERE id % 7 = 1"),
    Step::Read(
        "SELECT count(*), sum(a.k), sum(length(b.w)), sum(b.id % 1000) FROM a JOIN b ON b.a_id = a.id",
    ),
    Step::Read("SELECT group_concat(id || ':' || a_id || ':' || w, ';') FROM b WHERE id % 199 = 1"),
    Step::Read(
        "SELECT count(*), sum(length(a.v)), sum(unicode(substr(a.v, 3, 1))) FROM p JOIN a ON a.id = p.k",
    ),
    Step::Read("PRAGMA integrity_check"),
];

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        other => format!("{other:?}"),
    }
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    match conn.query(sql).await {
        Ok(rows) if rows.is_empty() => "none".to_owned(),
        Ok(rows) => rows
            .iter()
            .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>()
            .join(";"),
        Err(error) => format!("error {error}"),
    }
}

async fn ours_exec(conn: &Connection, sql: &str) -> String {
    match conn.execute(sql).await {
        Ok(_) => "ok".to_owned(),
        Err(error) => format!("error {error}"),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = statement.column_count();
    let rows = statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| {
                    Ok(match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8_lossy(text).into_owned()
                        }
                        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                        other => format!("{other:?}"),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    if rows.is_empty() {
        "none".to_owned()
    } else {
        rows.join(";")
    }
}

fn stock_exec(conn: &rusqlite::Connection, sql: &str) -> String {
    conn.execute_batch(sql)
        .map_or_else(|error| format!("error {error}"), |()| "ok".to_owned())
}

/// Rows of one engine: `[variant][step]`, every step run on each variant in
/// turn so the variants' page sizes interleave on this thread.
async fn ours(dir: &std::path::Path) -> Vec<Vec<String>> {
    let mut conns = Vec::new();
    let mut out = Vec::new();
    for (label, journal_mode, page_size, _) in VARIANTS {
        let path = dir.join(format!("ours_{label}.db"));
        let conn = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open fsqlite");
        let mut lines = Vec::new();
        for sql in setup(journal_mode, page_size) {
            let answer = if sql.starts_with("PRAGMA journal_mode") {
                ours_rows(&conn, &sql).await.to_lowercase()
            } else {
                ours_exec(&conn, &sql).await
            };
            lines.push(format!("setup {sql}: {answer}"));
        }
        lines.push(format!(
            "page_size {}",
            ours_rows(&conn, "PRAGMA page_size").await
        ));
        conns.push(conn);
        out.push(lines);
    }
    for (index, step) in STEPS.iter().enumerate() {
        for (conn, lines) in conns.iter().zip(out.iter_mut()) {
            let answer = match step {
                Step::Read(sql) => ours_rows(conn, sql).await,
                Step::Write(sql) => ours_exec(conn, sql).await,
            };
            lines.push(format!("step {index}: {answer}"));
        }
    }
    for conn in conns {
        conn.close().await.expect("close fsqlite");
    }
    out
}

fn stock(dir: &std::path::Path) -> Vec<Vec<String>> {
    let mut conns = Vec::new();
    let mut out = Vec::new();
    for (label, journal_mode, page_size, _) in VARIANTS {
        let path = dir.join(format!("stock_{label}.db"));
        let conn = rusqlite::Connection::open(path).expect("open stock");
        let mut lines = Vec::new();
        for sql in setup(journal_mode, page_size) {
            let answer = if sql.starts_with("PRAGMA journal_mode") {
                stock_rows(&conn, &sql).to_lowercase()
            } else {
                stock_exec(&conn, &sql)
            };
            lines.push(format!("setup {sql}: {answer}"));
        }
        lines.push(format!(
            "page_size {}",
            stock_rows(&conn, "PRAGMA page_size")
        ));
        conns.push(conn);
        out.push(lines);
    }
    for (index, step) in STEPS.iter().enumerate() {
        for (conn, lines) in conns.iter().zip(out.iter_mut()) {
            let answer = match step {
                Step::Read(sql) => stock_rows(conn, sql),
                Step::Write(sql) => stock_exec(conn, sql),
            };
            lines.push(format!("step {index}: {answer}"));
        }
    }
    out
}

#[test]
fn bd_w37wf_recycled_page_buffers_read_every_page_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let ours = ours(dir.path()).await;
        let stock = stock(dir.path());
        let mut diffs = Vec::new();
        for (index, (label, _, page_size, min_pages)) in VARIANTS.iter().enumerate() {
            // The shape must discriminate: stock reads the page size asked
            // for, the tables span the pages the variant needs, and every
            // step answered.
            assert!(
                stock[index].contains(&format!("page_size {page_size}")),
                "{label}: stock page size: {:?}",
                stock[index]
            );
            let pages: i64 = {
                let conn = rusqlite::Connection::open(dir.path().join(format!("stock_{label}.db")))
                    .expect("reopen stock");
                conn.query_row("PRAGMA page_count", [], |row| row.get(0))
                    .expect("page_count")
            };
            assert!(
                pages >= *min_pages,
                "{label}: {pages} pages, the shape needs {min_pages}"
            );
            assert!(
                stock[index].iter().all(|line| !line.contains(": error ")),
                "{label}: stock errored: {:?}",
                stock[index]
            );
            for (line, (frank, stock)) in ours[index].iter().zip(&stock[index]).enumerate() {
                if frank != stock {
                    diffs.push(format!(
                        "{label} line {line}\n  frank={}\n  stock={}",
                        frank.chars().take(400).collect::<String>(),
                        stock.chars().take(400).collect::<String>()
                    ));
                }
            }
            assert_eq!(
                ours[index].len(),
                stock[index].len(),
                "{label}: line counts differ"
            );
        }
        assert!(
            diffs.is_empty(),
            "pages read through recycled buffers differ from stock:\n{}",
            diffs.join("\n")
        );
    });
}
