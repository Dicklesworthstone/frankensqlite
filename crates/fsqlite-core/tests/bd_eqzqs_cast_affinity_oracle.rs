//! bd-eqzqs: a CAST converts to the affinity SQLite's `sqlite3AffinityType`
//! reads from the CAST's own token: the type as written (`typetoken`, its
//! words and size arguments), dequoted only when it starts with a quote,
//! which keeps just the quoted part (`"x"INT` is `x`, NUMERIC, although its
//! words `x INT` contain INT), with ASCII-only case folding (`ınteger`, with
//! a dotless i, is NUMERIC) and an empty type NUMERIC. A string is a type word
//! (`CAST(x AS 'int')` is an INTEGER cast). Every CAST evaluator agrees: the
//! SELECT / WHERE / ORDER BY / GROUP BY / HAVING paths, joins, correlated
//! subqueries, CTEs, INSERT and UPDATE values, CHECK constraints, virtual and
//! stored generated columns, views, triggers and expression-index keys; two
//! CASTs are the same expression only when their tokens are, so an index on
//! `CAST(a AS x INT)` does not answer `CAST(a AS "x"INT)`.
//!
//! Every read runs on FrankenSQLite and on the bundled stock SQLite, in memory
//! and in files reopened after the schema is built (where the CHECK, the
//! generated columns, the view, the trigger and the expression indexes come
//! from the schema read back, and rows written after the reopen use it), and
//! stock must find the file FrankenSQLite wrote intact (`integrity_check`
//! re-derives every expression-index key) and read it as its own. Stock's
//! answer is pinned for the reads a naive implementation gets wrong (the
//! affinity taken from the words, Unicode case folding, a string type
//! refused, an empty type read as BLOB, a text NUMERIC cast left as text, an
//! index matched by the words), and for one control where the words and the
//! token agree, so neither a wrong engine nor a moved oracle passes.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const SETUP: &[&str] = &[
    "CREATE TABLE t(k INTEGER PRIMARY KEY, a, w)",
    "INSERT INTO t VALUES(1, '12.5', '12abc'), (2, '3', 'abc'), (3, '12.7', '7')",
    "CREATE TABLE u(b)",
    "INSERT INTO u VALUES(12.5), (12), (3)",
    "CREATE TABLE r(v)",
    "CREATE TABLE tl(v)",
    "CREATE TRIGGER tr AFTER INSERT ON r BEGIN \
     INSERT INTO tl VALUES(CAST(new.v || '.5' AS \"x\"INT)); END",
    "CREATE TABLE c(a, CHECK (CAST(a AS \"x\"INT) > 12))",
    "CREATE TABLE g(a, b AS (CAST(a AS \"x\"INT)), s AS (CAST(a AS 'x' INT)) STORED)",
    "CREATE VIEW v AS SELECT k, CAST(a AS \"x\"INT) AS c FROM t",
    "CREATE TABLE e(a)",
    "INSERT INTO e VALUES('12.5'), ('12.7'), ('3')",
    "CREATE INDEX e_words ON e(CAST(a AS x INT))",
    "CREATE TABLE f(a)",
    "INSERT INTO f VALUES('12.5'), ('12.7'), ('3')",
    "CREATE INDEX f_quoted ON f(CAST(a AS \"x\"INT))",
    "CREATE TABLE p(a INTEGER PRIMARY KEY, b)",
];

/// Writes through every CAST-carrying schema object; run after the setup and
/// again after the reopen.
const WRITES: &[&str] = &[
    "INSERT INTO r VALUES(CAST('12.5' AS \u{131}nteger)), (CAST('12.5' AS \"x\"INT)), (7)",
    "INSERT INTO c VALUES('12.5')",
    "INSERT INTO g(a) VALUES('12.5')",
    "INSERT INTO f VALUES('13.5')",
    "INSERT INTO p(b) VALUES('12.5')",
    "UPDATE p SET b = CAST(b AS \"x\"INT) WHERE typeof(b) = 'text'",
];

const READS: &[&str] = &[
    "SELECT 's1', CAST('12.5' AS \u{131}nteger), typeof(CAST('12.5' AS \u{131}nteger))",
    "SELECT 's2', CAST('12.5' AS \"x\"INT), typeof(CAST('12.5' AS \"x\"INT))",
    "SELECT 's3', CAST('12.5' AS 'x' INT), typeof(CAST('12.5' AS 'x' INT))",
    "SELECT 's4', CAST(12 AS \"x\"TEXT), typeof(CAST(12 AS \"x\"TEXT))",
    "SELECT 's5', CAST('12.5' AS 'int'), typeof(CAST('12.5' AS 'int'))",
    "SELECT 's6', CAST('12.5' AS [INTEGER](5)), typeof(CAST('12.5' AS [INTEGER](5)))",
    "SELECT 's7', CAST('12.5' AS \"\"), typeof(CAST('12.5' AS \"\"))",
    "SELECT 's8', CAST(12 AS \"x\"TEXT) < '9', CAST(12 AS x TEXT) < '9'",
    "SELECT 's9', CAST('12.5' AS x \"INT\"), typeof(CAST('12.5' AS x \"INT\"))",
    "SELECT 's10', CASE CAST('12.5' AS \u{131}nteger) WHEN 12.5 THEN 'num' WHEN 12 THEN 'int' END",
    "SELECT 's11', CAST('12.5' AS \"x\"INT) IN (12, 13), CAST('12.5' AS \"x\"INT) IN (12.5)",
    "SELECT 'w1', count(*) FROM t WHERE CAST(a AS \u{131}nteger) = 12.5",
    "SELECT 'w2', count(*) FROM t WHERE CAST(a AS \"x\"INT) > 12",
    "SELECT 'o1', k FROM t ORDER BY CAST(a AS \"x\"TEXT), k",
    "SELECT 'h1', k FROM t GROUP BY k HAVING CAST(min(a) AS \"\") = 12.5",
    "SELECT 'h2', k FROM t GROUP BY k HAVING typeof(CAST(min(a) AS \"x\"INT)) = 'real' ORDER BY k",
    "SELECT 'h3', k FROM t GROUP BY k HAVING CAST(min(w) AS NUMERIC) = 12 ORDER BY k",
    "SELECT 'g1', CAST(a AS \"x\"INT) AS c, count(*) FROM t GROUP BY CAST(a AS \"x\"INT) ORDER BY c",
    "SELECT 'g2', count(*) FROM (SELECT CAST(a AS x INT) FROM t GROUP BY CAST(a AS \"x\"INT))",
    "SELECT 'j1', t.k, u.b FROM t JOIN u ON CAST(t.a AS \"x\"INT) = u.b ORDER BY t.k, u.b",
    "SELECT 'j2', u.b, CAST(max(t.a) AS \"x\"INT) FROM t JOIN u ON t.k = 1 GROUP BY u.b ORDER BY u.b",
    "SELECT 'j3', t.k, CAST(t.a AS \"x\"INT), typeof(CAST(t.a AS \"x\"INT)) \
     FROM t JOIN u ON u.b = 3 ORDER BY t.k",
    "SELECT 'q1', k, (SELECT CAST(t.a AS \"x\"INT) FROM u LIMIT 1) FROM t ORDER BY k",
    "SELECT 'c1', c, typeof(c) FROM (WITH x(c) AS (SELECT CAST('12.5' AS \"x\"INT)) SELECT c FROM x)",
    "SELECT 'r1', v, typeof(v) FROM r ORDER BY rowid",
    "SELECT 'r2', v, typeof(v) FROM tl ORDER BY rowid",
    "SELECT 'k1', count(*) FROM c",
    "SELECT 'n1', b, typeof(b), s, typeof(s) FROM g ORDER BY rowid",
    "SELECT 'v1', k, c, typeof(c) FROM v ORDER BY k",
    "SELECT 'x1', count(*) FROM e WHERE CAST(a AS \"x\"INT) = 12.5",
    "SELECT 'x2', a FROM f WHERE CAST(a AS \"x\"INT) = 12.7",
    "SELECT 'x3', count(*) FROM f INDEXED BY f_quoted WHERE CAST(a AS \"x\"INT) > 12",
    "SELECT 'u1', a, b, typeof(b) FROM p ORDER BY a",
];

/// Stock's answers to the reads a naive implementation gets wrong, and to
/// one control (`s9`: the quote is not first, so the words decide).
const PINNED: &[(&str, &[&str])] = &[
    ("s1", &["s1|12.5|real"]),
    ("s2", &["s2|12.5|real"]),
    ("s3", &["s3|12.5|real"]),
    ("s4", &["s4|12|integer"]),
    ("s5", &["s5|12|integer"]),
    ("s7", &["s7|12.5|real"]),
    ("s8", &["s8|0|1"]),
    ("s9", &["s9|12|integer"]),
    ("s10", &["s10|num"]),
    ("w2", &["w2|2"]),
    ("o1", &["o1|2", "o1|1", "o1|3"]),
    ("h1", &["h1|1"]),
    ("h3", &["h3|1"]),
    ("j1", &["j1|1|12.5", "j1|2|3"]),
    ("x1", &["x1|1"]),
    ("x2", &["x2|12.7"]),
];

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => s.to_string(),
        SqliteValue::Blob(b) => format!("{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f}"),
        ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
        ValueRef::Blob(b) => format!("{b:?}"),
    }
}

async fn frank_read(conn: &Connection, sql: &str) -> Vec<String> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(frank_text)
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect(),
        Err(error) => vec![format!("ERR {error}")],
    }
}

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn stock_read(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let read = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut fields = Vec::with_capacity(columns);
            for index in 0..columns {
                fields.push(stock_text(row.get_ref(index)?));
            }
            out.push(fields.join("|"));
        }
        Ok(out)
    };
    read().unwrap_or_else(|error| vec![format!("ERR {}", stock_message(error))])
}

async fn frank_execute(conn: &Connection, sql: &str) -> String {
    match conn.execute(sql).await {
        Ok(_) => "ok".to_owned(),
        Err(error) => format!("ERR {error}"),
    }
}

fn stock_execute(conn: &rusqlite::Connection, sql: &str) -> String {
    conn.execute_batch(sql).map_or_else(
        |error| format!("ERR {}", stock_message(error)),
        |()| "ok".to_owned(),
    )
}

/// Runs statements on both engines; every statement's outcome must agree,
/// and stock must accept each one (a refused write would leave a read with
/// nothing to show).
async fn run(
    frank: &Connection,
    stock: &rusqlite::Connection,
    label: &str,
    statements: &[&str],
    mismatches: &mut Vec<String>,
) {
    for sql in statements {
        let expected = stock_execute(stock, sql);
        let actual = frank_execute(frank, sql).await;
        if actual != expected {
            mismatches.push(format!(
                "[{label}] {sql}\n  frank: {actual}\n  stock: {expected}"
            ));
        }
        if expected != "ok" {
            mismatches.push(format!("[{label}] stock refused {sql}: {expected}"));
        }
    }
}

/// Compares every read, and checks stock's answer to the pinned ones.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    label: &str,
    mismatches: &mut Vec<String>,
) {
    for sql in READS {
        let expected = stock_read(stock, sql);
        let actual = frank_read(frank, sql).await;
        if actual != expected {
            mismatches.push(format!(
                "[{label}] {sql}\n  frank: {}\n  stock: {}",
                actual.join("  ;  "),
                expected.join("  ;  ")
            ));
        }
        if let Some((_, pinned)) = PINNED
            .iter()
            .find(|(read, _)| sql.starts_with(&format!("SELECT '{read}'")))
            && expected != *pinned
        {
            mismatches.push(format!(
                "[{label}] stock's answer to {sql} moved: {expected:?}, pinned {pinned:?}"
            ));
        }
    }
}

#[test]
fn cast_affinity_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        // Every pin names a read.
        for (read, _) in PINNED {
            assert!(
                READS
                    .iter()
                    .any(|sql| sql.starts_with(&format!("SELECT '{read}'"))),
                "pin {read} names no read"
            );
        }

        let frank = Connection::open(":memory:").await.expect("open frank");
        let stock = rusqlite::Connection::open_in_memory().expect("open stock");
        run(&frank, &stock, "memory", SETUP, &mut mismatches).await;
        run(&frank, &stock, "memory", WRITES, &mut mismatches).await;
        compare(&frank, &stock, "memory", &mut mismatches).await;

        let dir = tempfile::tempdir().expect("tempdir");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let frank_name = frank_path.to_str().expect("utf-8 path");
        {
            let frank = Connection::open(frank_name).await.expect("open frank file");
            let stock = rusqlite::Connection::open(&stock_path).expect("open stock file");
            run(&frank, &stock, "file", SETUP, &mut mismatches).await;
            run(&frank, &stock, "file", WRITES, &mut mismatches).await;
            compare(&frank, &stock, "file", &mut mismatches).await;
        }
        // The schema read back from the files, and writes through it.
        let frank = Connection::open(frank_name)
            .await
            .expect("reopen frank file");
        let stock = rusqlite::Connection::open(&stock_path).expect("reopen stock file");
        compare(&frank, &stock, "reopened", &mut mismatches).await;
        run(&frank, &stock, "reopened", WRITES, &mut mismatches).await;
        compare(&frank, &stock, "after reopen", &mut mismatches).await;
        drop(frank);

        // Stock finds the file FrankenSQLite wrote intact (every expression
        // index key re-derived) and reads it as its own.
        let frank_in_stock =
            rusqlite::Connection::open(&frank_path).expect("open frank.db in stock");
        let integrity = stock_read(&frank_in_stock, "PRAGMA integrity_check");
        if integrity != ["ok"] {
            mismatches.push(format!("[frank.db] stock integrity_check: {integrity:?}"));
        }
        for sql in READS {
            let expected = stock_read(&stock, sql);
            let actual = stock_read(&frank_in_stock, sql);
            if actual != expected {
                mismatches.push(format!(
                    "[frank.db read by stock] {sql}\n  frank.db: {}\n  stock.db: {}",
                    actual.join("  ;  "),
                    expected.join("  ;  ")
                ));
            }
        }

        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
