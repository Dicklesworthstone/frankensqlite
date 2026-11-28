#![recursion_limit = "512"]

//! bd-yb70u: a multi-row UPDATE / DELETE fires its triggers in row-key order.
//!
//! Stock collects the rows such a statement changes into a table keyed by the
//! row key (an ephemeral rowid table, or one keyed like the WITHOUT ROWID
//! PRIMARY KEY) before changing any of them, so its triggers see the rows in
//! ascending rowid / primary-key order even when the WHERE clause is answered
//! by an index. fsqlite visited them in the WHERE scan's order (index order),
//! both in the row-by-row replay and in the batched DELETE trigger path.
//!
//! Every case is compared against stock SQLite (rusqlite), in memory and
//! file-backed.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

const SCHEMA: &str = "\
CREATE TABLE log(seq INTEGER PRIMARY KEY, msg);\
CREATE TABLE t(a INTEGER PRIMARY KEY, b, c);\
CREATE INDEX tb ON t(b);\
INSERT INTO t VALUES (1, 30, 0), (2, 20, 0), (3, 10, 0), (4, 25, 0), (5, 5, 0), \
    (-7, 15, 0), (9000000000, 12, 0);\
CREATE TRIGGER t_bu BEFORE UPDATE ON t BEGIN INSERT INTO log(msg) VALUES ('t bu ' || OLD.a); END;\
CREATE TRIGGER t_au AFTER UPDATE ON t BEGIN INSERT INTO log(msg) VALUES \
    ('t au ' || NEW.a || ' done ' || (SELECT count(*) FROM t WHERE c > 0)); END;\
CREATE TRIGGER t_ad AFTER DELETE ON t BEGIN INSERT INTO log(msg) VALUES ('t ad ' || OLD.a); END;\
CREATE TABLE h(b, c);\
CREATE INDEX hb ON h(b);\
INSERT INTO h(rowid, b, c) VALUES (10, 30, 0), (20, 10, 0), (30, 20, 0);\
CREATE TRIGGER h_ad AFTER DELETE ON h BEGIN INSERT INTO log(msg) VALUES ('h ad ' || OLD.rowid); END;\
CREATE TABLE wd(k TEXT PRIMARY KEY DESC, v) WITHOUT ROWID;\
CREATE INDEX wdv ON wd(v);\
INSERT INTO wd VALUES ('c', 1), ('a', 2), ('b', 3), ('d', 0);\
CREATE TRIGGER wd_au AFTER UPDATE ON wd BEGIN INSERT INTO log(msg) VALUES ('wd au ' || NEW.k); END;\
CREATE TRIGGER wd_bd BEFORE DELETE ON wd BEGIN INSERT INTO log(msg) VALUES ('wd bd ' || OLD.k); END;\
CREATE TRIGGER wd_ad AFTER DELETE ON wd BEGIN INSERT INTO log(msg) VALUES ('wd ad ' || OLD.k); END;\
CREATE TABLE wn(k TEXT COLLATE NOCASE, j INT, v, PRIMARY KEY(k, j DESC)) WITHOUT ROWID;\
CREATE INDEX wnv ON wn(v);\
INSERT INTO wn VALUES ('B', 1, 1), ('a', 2, 2), ('A', 3, 3), ('c', 0, 4), ('b', 5, 5);\
CREATE TRIGGER wn_bd BEFORE DELETE ON wn BEGIN INSERT INTO log(msg) VALUES ('wn bd ' || OLD.k || OLD.j); END;\
CREATE TABLE g(id INTEGER PRIMARY KEY, b);\
CREATE INDEX gb ON g(b);\
INSERT INTO g VALUES (1, 3), (2, 1), (3, 2), (4, 9);\
CREATE TRIGGER g_bu BEFORE UPDATE ON g WHEN OLD.id = 3 BEGIN SELECT RAISE(IGNORE); END;\
CREATE TRIGGER g_au AFTER UPDATE ON g BEGIN INSERT INTO log(msg) VALUES ('g au ' || NEW.id); END;\
CREATE TABLE p(id INTEGER PRIMARY KEY, b);\
CREATE INDEX pb ON p(b);\
CREATE TABLE ch(pid REFERENCES p(id) ON UPDATE CASCADE ON DELETE CASCADE);\
INSERT INTO p VALUES (1, 3), (2, 1), (3, 2);\
INSERT INTO ch VALUES (1), (2), (3);\
CREATE TRIGGER p_au AFTER UPDATE ON p BEGIN INSERT INTO log(msg) VALUES ('p au ' || NEW.id); END;\
CREATE TRIGGER p_bd BEFORE DELETE ON p BEGIN INSERT INTO log(msg) VALUES ('p bd ' || OLD.id); END;\
CREATE TRIGGER ch_ad AFTER DELETE ON ch BEGIN INSERT INTO log(msg) VALUES ('ch ad ' || OLD.pid); END;";

const STATEMENTS: &[&str] = &[
    // Rowid table, WHERE answered by index tb: BEFORE + AFTER replay.
    "UPDATE t SET c = c + 1 WHERE b > 6",
    // The indexed column itself changes.
    "UPDATE t SET b = b + 1 WHERE b BETWEEN 6 AND 40",
    "UPDATE t SET c = c + 1 WHERE b IN (31, 11, 21)",
    // Batched AFTER-only DELETE triggers: rowid and hidden rowid.
    "DELETE FROM t WHERE b > 13",
    "DELETE FROM h WHERE b > 0",
    // WITHOUT ROWID, PRIMARY KEY DESC: UPDATE replay, BEFORE + AFTER DELETE replay.
    "UPDATE wd SET v = v + 10 WHERE v > 0",
    "DELETE FROM wd WHERE v > 0",
    // WITHOUT ROWID, (k NOCASE, j DESC): batched BEFORE-only DELETE.
    "DELETE FROM wn WHERE v > 0",
    // RAISE(IGNORE) skips one row of the replay.
    "UPDATE g SET b = b + 10 WHERE b > 0",
    // FK parent with cascades.
    "PRAGMA foreign_keys = ON",
    "UPDATE p SET b = b + 1 WHERE b > 0",
    "DELETE FROM p WHERE b > 0",
];

const DUMPS: &[&str] = &[
    "SELECT seq, msg FROM log ORDER BY seq",
    "SELECT a, b, c FROM t ORDER BY a",
    "SELECT rowid, b, c FROM h ORDER BY rowid",
    "SELECT k, v FROM wd ORDER BY k",
    "SELECT k, j, v FROM wn ORDER BY k, j",
    "SELECT id, b FROM g ORDER BY id",
    "SELECT id, b FROM p ORDER BY id",
    "SELECT pid FROM ch ORDER BY pid",
];

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(v) => format!("i:{v}"),
        SqliteValue::Float(v) => format!("f:{v}"),
        SqliteValue::Text(v) => format!("t:{v}"),
        SqliteValue::Blob(v) => format!("b:{:?}", v.to_vec()),
        SqliteValue::Null => "null".to_owned(),
    }
}

fn render_rusqlite(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Integer(v) => format!("i:{v}"),
        rusqlite::types::ValueRef::Real(v) => format!("f:{v}"),
        rusqlite::types::ValueRef::Text(v) => format!("t:{}", String::from_utf8_lossy(v)),
        rusqlite::types::ValueRef::Blob(v) => format!("b:{v:?}"),
        rusqlite::types::ValueRef::Null => "null".to_owned(),
    }
}

fn render_rows(rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(render_fsqlite)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn stock_transcript() -> Vec<String> {
    let conn = rusqlite::Connection::open_in_memory().expect("stock open");
    conn.execute_batch(SCHEMA).expect("stock schema");
    let query = |sql: &str| -> Result<Vec<String>, String> {
        let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
        let width = stmt.column_count();
        let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            out.push(
                (0..width)
                    .map(|i| render_rusqlite(row.get_ref(i).expect("stock cell")))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
        Ok(out)
    };
    let mut transcript = Vec::new();
    for sql in STATEMENTS {
        let outcome = match query(sql) {
            Ok(rows) => format!("ok {rows:?}"),
            Err(message) => format!("error:{message}"),
        };
        transcript.push(format!("{sql} => {outcome}"));
    }
    for sql in DUMPS {
        transcript.push(format!("{sql} => {:?}", query(sql).expect("stock dump")));
    }
    transcript
}

async fn fsqlite_transcript(conn: &Connection) -> Vec<String> {
    conn.execute_batch(SCHEMA).await.expect("schema");
    let mut transcript = Vec::new();
    for sql in STATEMENTS {
        let outcome = match conn.query(sql).await {
            Ok(rows) => format!("ok {:?}", render_rows(&rows)),
            Err(error) => format!("error:{error}"),
        };
        transcript.push(format!("{sql} => {outcome}"));
    }
    for sql in DUMPS {
        let rows = conn.query(sql).await.expect("dump");
        transcript.push(format!("{sql} => {:?}", render_rows(&rows)));
    }
    transcript
}

fn assert_matches_stock(label: &str, got: &[String], want: &[String]) {
    for (line, (got, want)) in got.iter().zip(want).enumerate() {
        assert_eq!(got, want, "bd-yb70u {label} parity line {line}");
    }
    assert_eq!(got.len(), want.len(), "bd-yb70u {label} transcript length");
}

#[test]
fn dml_trigger_row_order_matches_stock_in_memory() {
    let expected = stock_transcript();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(":memory:").await.expect("open");
        let got = fsqlite_transcript(&conn).await;
        assert_matches_stock("in-memory", &got, &expected);
    });
}

#[test]
fn dml_trigger_row_order_matches_stock_file_backed() {
    let expected = stock_transcript();
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("yb70u.db");
    let path_str = path.to_str().expect("utf-8 path").to_owned();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(&path_str).await.expect("open");
        let got = fsqlite_transcript(&conn).await;
        assert_matches_stock("file-backed", &got, &expected);
    });
    let checked = rusqlite::Connection::open(&path).expect("stock open of fsqlite file");
    let verdict: String = checked
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok", "stock integrity_check of the fsqlite file");
}

// Lever Y1 (bd-yb70u): a same-rowid UPDATE whose cell changes size rewrites
// it in place on a compact leaf instead of deleting and re-inserting it. These
// UPDATEs grow, shrink and widen rows (text, integer serial types, blobs), fill
// leaves until the fallback splits them, move a row to overflow and back, run
// under a trigger, a secondary index, RETURNING, a savepoint rolled back and a
// statement that fails on a UNIQUE conflict after rewriting earlier rows.
const RESIZE_SCHEMA: &str = "\
CREATE TABLE r(id INTEGER PRIMARY KEY, n INTEGER, s TEXT, b BLOB);\
CREATE INDEX rs ON r(s);\
CREATE TABLE rlog(id, len);\
CREATE TRIGGER r_au AFTER UPDATE OF s ON r WHEN NEW.id % 97 = 0 BEGIN \
    INSERT INTO rlog VALUES (NEW.id, length(NEW.s)); END;\
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 3000) \
    INSERT INTO r SELECT i, i, substr('abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz', 1, 10 + i % 40), \
    zeroblob(i % 7) FROM c;\
CREATE TABLE u(id INTEGER PRIMARY KEY, k TEXT UNIQUE);\
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 500) \
    INSERT INTO u SELECT i, 'k' || i FROM c;";

const RESIZE_STATEMENTS: &[&str] = &[
    "UPDATE r SET s = s || 'xy'",
    "UPDATE r SET s = substr(s, 4) WHERE id % 3 = 0",
    "UPDATE r SET n = n * 100003 WHERE id % 2 = 0",
    "UPDATE r SET b = zeroblob(150 + id % 50) WHERE id % 11 = 0",
    "UPDATE r SET b = zeroblob(6000) WHERE id = 77",
    "SELECT length(b) FROM r WHERE id = 77",
    "UPDATE r SET b = x'01' WHERE id = 77",
    "BEGIN",
    "SAVEPOINT sp",
    "UPDATE r SET s = s || 'zzzz' WHERE id <= 1500",
    "SELECT count(*), sum(length(s)) FROM r",
    "ROLLBACK TO sp",
    "RELEASE sp",
    "COMMIT",
    "UPDATE r SET s = s || '!' WHERE id = 500 RETURNING id, length(s), n",
    // Rows 1-299 are rewritten first; row 300 then takes row 400's key.
    "UPDATE u SET k = CASE WHEN id = 300 THEN 'k400' ELSE k || 'qq' END",
    "UPDATE u SET k = k || 'qq' WHERE id <= 200",
];

const RESIZE_DUMPS: &[&str] = &[
    "SELECT id, n, s, hex(b) FROM r ORDER BY id",
    "SELECT count(*), sum(length(s)), min(s), max(s) FROM r WHERE s > 'k'",
    "SELECT * FROM rlog ORDER BY rowid",
    "SELECT * FROM u ORDER BY id",
    "PRAGMA integrity_check",
];

/// A statement's rows, or "error" (the messages' wording is not compared:
/// what matters is what the failed statement left behind).
fn resize_stock_transcript() -> Vec<String> {
    let conn = rusqlite::Connection::open_in_memory().expect("stock open");
    conn.execute_batch(RESIZE_SCHEMA).expect("stock schema");
    let query = |sql: &str| -> Option<Vec<String>> {
        let mut stmt = conn.prepare(sql).ok()?;
        let width = stmt.column_count();
        let mut rows = stmt.query([]).ok()?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().ok()? {
            out.push(
                (0..width)
                    .map(|i| render_rusqlite(row.get_ref(i).expect("stock cell")))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
        Some(out)
    };
    RESIZE_STATEMENTS
        .iter()
        .chain(RESIZE_DUMPS)
        .map(|sql| match query(sql) {
            Some(rows) => format!("{sql} => ok {rows:?}"),
            None => format!("{sql} => error"),
        })
        .collect()
}

async fn resize_fsqlite_transcript(conn: &Connection) -> Vec<String> {
    conn.execute_batch(RESIZE_SCHEMA).await.expect("schema");
    let mut transcript = Vec::new();
    for sql in RESIZE_STATEMENTS.iter().chain(RESIZE_DUMPS) {
        transcript.push(match conn.query(sql).await {
            Ok(rows) => format!("{sql} => ok {:?}", render_rows(&rows)),
            Err(_) => format!("{sql} => error"),
        });
    }
    transcript
}

#[test]
fn resized_rewrites_match_stock_in_memory() {
    let expected = resize_stock_transcript();
    // Not vacuous: the UNIQUE conflict fails on stock and leaves u as it was.
    assert!(
        expected
            .iter()
            .any(|line| line.starts_with("UPDATE u SET k = CASE") && line.ends_with("=> error")),
        "{expected:?}"
    );
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(":memory:").await.expect("open");
        let got = resize_fsqlite_transcript(&conn).await;
        assert_matches_stock("resize in-memory", &got, &expected);
    });
}

#[test]
fn resized_rewrites_match_stock_file_backed() {
    let expected = resize_stock_transcript();
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("yb70u_resize.db");
    let path_str = path.to_str().expect("utf-8 path").to_owned();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(&path_str).await.expect("open");
        let got = resize_fsqlite_transcript(&conn).await;
        assert_matches_stock("resize file-backed", &got, &expected);
    });
    let checked = rusqlite::Connection::open(&path).expect("stock open of fsqlite file");
    let verdict: String = checked
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok", "stock integrity_check of the fsqlite file");
}

// Lever Y1 under concurrent writers (bd-yb70u). Two file-backed connections
// in BEGIN CONCURRENT: resized UPDATEs of rows on different leaves both
// commit. Resized UPDATEs of two rows on one leaf are a page-level conflict:
// the second writer is refused (at its statement or at COMMIT) with a
// retryable busy-class error, at the same point and with the same error as in
// the control round, an explicit DELETE + INSERT of two rows on that leaf (the
// pair the rewrite replaces), and only the first writer's row changes. The
// rows then equal stock's for the committed statements, and fsqlite's and
// stock's integrity_check of the file say ok. In memory (one connection, so no
// peer) the same rewrites inside one BEGIN CONCURRENT transaction match
// stock's rows and fsqlite's integrity_check says ok; stock cannot open an
// in-memory image.
const CONCURRENT_SCHEMA: &str = "\
CREATE TABLE c(id INTEGER PRIMARY KEY, s TEXT NOT NULL);\
WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 2000) \
    INSERT INTO c SELECT i, substr('abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz', 1, 20 + i % 30) \
    FROM n;";

/// (round, the first writer's statements, the second writer's, whether their
/// rows are on different leaves). Rows 3 to 15 share the first leaf; row 1990
/// is near the end of the table. Each grow puts back the bytes the same row
/// lost in the round before, so its leaf has room for it.
const CONCURRENT_ROUNDS: &[(&str, &str, &str, bool)] = &[
    (
        "shrink, different leaves",
        "UPDATE c SET s = substr(s, 3) WHERE id = 3",
        "UPDATE c SET s = substr(s, 3) WHERE id = 1990",
        true,
    ),
    (
        "grow, different leaves",
        "UPDATE c SET s = s || 'gg' WHERE id = 3",
        "UPDATE c SET s = s || 'gg' WHERE id = 1990",
        true,
    ),
    (
        "shrink, one leaf",
        "UPDATE c SET s = substr(s, 3) WHERE id = 10",
        "UPDATE c SET s = substr(s, 3) WHERE id = 11",
        false,
    ),
    (
        "grow, one leaf",
        "UPDATE c SET s = s || 'gg' WHERE id = 10",
        "UPDATE c SET s = s || 'gg' WHERE id = 11",
        false,
    ),
    (
        "control: DELETE + INSERT, one leaf",
        "DELETE FROM c WHERE id = 14; INSERT INTO c VALUES (14, 'control a')",
        "DELETE FROM c WHERE id = 15; INSERT INTO c VALUES (15, 'control b')",
        false,
    ),
];

const CONCURRENT_DUMPS: &[&str] = &[
    "SELECT id, s FROM c ORDER BY id",
    "SELECT count(*), sum(length(s)) FROM c",
    "PRAGMA integrity_check",
];

/// How one writer's transaction in a concurrent round ended.
#[derive(Debug, PartialEq, Eq)]
enum ConcurrentOutcome {
    Committed,
    /// Refused at its statement, with the error's variant.
    StatementRefused(String),
    /// Refused at COMMIT, with the error's variant.
    CommitRefused(String),
}

fn error_variant(error: &fsqlite_error::FrankenError) -> String {
    let text = format!("{error:?}");
    text.split(['(', ' ', '{'])
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// COMMIT `conn`'s transaction unless `statement` was refused. A refusal must
/// be busy-class (retryable); the transaction is then rolled back.
async fn settle_concurrent(
    conn: &Connection,
    statement: fsqlite_error::Result<()>,
) -> ConcurrentOutcome {
    if let Err(error) = statement {
        assert!(
            error.is_transient(),
            "a refused statement must be busy-class: {error:?}"
        );
        let _ = conn.execute_batch("ROLLBACK;").await;
        return ConcurrentOutcome::StatementRefused(error_variant(&error));
    }
    match conn.execute_batch("COMMIT;").await {
        Ok(()) => ConcurrentOutcome::Committed,
        Err(error) => {
            assert!(
                error.is_transient(),
                "a refused COMMIT must be busy-class: {error:?}"
            );
            let _ = conn.execute_batch("ROLLBACK;").await;
            ConcurrentOutcome::CommitRefused(error_variant(&error))
        }
    }
}

fn stock_query(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn.prepare(sql).expect("stock prepare");
    let width = stmt.column_count();
    let mut rows = stmt.query([]).expect("stock query");
    let mut out = Vec::new();
    while let Some(row) = rows.next().expect("stock row") {
        out.push(
            (0..width)
                .map(|i| render_rusqlite(row.get_ref(i).expect("stock cell")))
                .collect::<Vec<_>>()
                .join("|"),
        );
    }
    out
}

#[test]
fn resized_rewrites_keep_page_conflicts_between_concurrent_writers() {
    // Stock applies what must commit: both writers of a round on different
    // leaves, only the first writer of a round on one leaf.
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    stock.execute_batch(CONCURRENT_SCHEMA).expect("stock schema");
    for (_, first, second, different_leaves) in CONCURRENT_ROUNDS {
        stock.execute_batch(first).expect("stock first writer");
        if *different_leaves {
            stock.execute_batch(second).expect("stock second writer");
        }
    }
    let expected: Vec<Vec<String>> = CONCURRENT_DUMPS
        .iter()
        .map(|sql| stock_query(&stock, sql))
        .collect();
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("yb70u_concurrent.db");
    let path_str = path.to_str().expect("utf-8 path").to_owned();
    asupersync::test_utils::run_test(|| async move {
        let setup = Connection::open(&path_str).await.expect("open");
        setup
            .execute_batch("PRAGMA journal_mode = WAL;")
            .await
            .expect("wal");
        setup.execute_batch(CONCURRENT_SCHEMA).await.expect("schema");
        setup.close().await.expect("close setup");
        let a = Connection::open(&path_str).await.expect("open a");
        let b = Connection::open(&path_str).await.expect("open b");
        let mut refusals = Vec::new();
        for (round, first, second, different_leaves) in CONCURRENT_ROUNDS {
            a.execute_batch("BEGIN CONCURRENT;").await.expect("a begins");
            b.execute_batch("BEGIN CONCURRENT;").await.expect("b begins");
            let first_statement = a.execute_batch(first).await;
            let second_statement = b.execute_batch(second).await;
            let first_outcome = settle_concurrent(&a, first_statement).await;
            let second_outcome = settle_concurrent(&b, second_statement).await;
            assert_eq!(
                first_outcome,
                ConcurrentOutcome::Committed,
                "{round}: the first writer commits"
            );
            if *different_leaves {
                assert_eq!(
                    second_outcome,
                    ConcurrentOutcome::Committed,
                    "{round}: writers on different leaves both commit"
                );
            } else {
                assert_ne!(
                    second_outcome,
                    ConcurrentOutcome::Committed,
                    "{round}: the second writer on the first writer's leaf is refused"
                );
                refusals.push((*round, second_outcome));
            }
        }
        let (control_round, control) = refusals.last().expect("the control round");
        for (round, outcome) in &refusals {
            assert_eq!(
                outcome, control,
                "{round}: refused unlike the {control_round}"
            );
        }
        a.close().await.expect("close a");
        b.close().await.expect("close b");
        let verify = Connection::open(&path_str).await.expect("open verify");
        for (sql, want) in CONCURRENT_DUMPS.iter().zip(&expected) {
            let rows = verify.query(sql).await.expect("dump");
            assert_eq!(&render_rows(&rows), want, "{sql} after the concurrent rounds");
        }
        verify.close().await.expect("close verify");
    });
    let checked = rusqlite::Connection::open(&path).expect("stock open of fsqlite file");
    let verdict: String = checked
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok", "stock integrity_check of the fsqlite file");
}

#[test]
fn resized_rewrites_inside_begin_concurrent_match_stock_in_memory() {
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    stock.execute_batch(CONCURRENT_SCHEMA).expect("stock schema");
    stock.execute_batch("BEGIN").expect("stock begin");
    for (_, first, second, _) in CONCURRENT_ROUNDS {
        stock.execute_batch(first).expect("stock first");
        stock.execute_batch(second).expect("stock second");
    }
    stock.execute_batch("COMMIT").expect("stock commit");
    let expected: Vec<Vec<String>> = CONCURRENT_DUMPS
        .iter()
        .map(|sql| stock_query(&stock, sql))
        .collect();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(":memory:").await.expect("open");
        conn.execute_batch(CONCURRENT_SCHEMA).await.expect("schema");
        conn.execute_batch("BEGIN CONCURRENT;")
            .await
            .expect("begin concurrent");
        for (round, first, second, _) in CONCURRENT_ROUNDS {
            for sql in [first, second] {
                if let Err(error) = conn.execute_batch(sql).await {
                    panic!("{round}: {sql}: {error}");
                }
            }
        }
        conn.execute_batch("COMMIT;").await.expect("commit");
        for (sql, want) in CONCURRENT_DUMPS.iter().zip(&expected) {
            let rows = conn.query(sql).await.expect("dump");
            assert_eq!(&render_rows(&rows), want, "{sql} in memory");
        }
    });
}
