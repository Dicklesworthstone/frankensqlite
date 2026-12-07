//! bd-0f4rg: values past SQLite's 1,000,000,000-byte length limit were built
//! and returned where stock refuses them with SQLITE_TOOBIG: `||`, concat(),
//! concat_ws(), hex(), quote(), group_concat() and string_agg() (aggregate
//! and window), JSON results, and a recursive CTE doubling a string, which
//! exhausted memory instead of failing.
//!
//! `length_limit_boundaries_match_stock` runs each builder one byte inside
//! and one byte past stock's own boundary, which is not always the result
//! length: hex() refuses 2n+1 > L, quote() of a blob 2n+5 > L, quote() of text
//! a rendering of L bytes or more, group_concat the grown text plus one > L,
//! and every other function result n > L. It compares each outcome with
//! rusqlite's bundled SQLite 3.54.1 and checks stock against the boundary the
//! case documents, so a check of `>=` where stock has `>`, or of the input
//! length, fails one case of a pair. Values reach 1 GB, so the heavy
//! statements run serially in this one test.
//!
//! `group_concat_keeps_exact_bytes_like_stock` (bd-zzb7q): the interpreted
//! group_concat / string_agg paths (a join, a derived table, an in-aggregate
//! ORDER BY, a column or BLOB separator) and the prepared in-memory
//! `GROUP BY` fast path turned BLOB and non-UTF-8 bytes into U+FFFD. They now
//! build with the builtin's GroupConcatText. Text-only groups are the control.

use std::sync::Arc;

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

/// A statement's outcome: its rows, each value tagged with its type and its
/// exact bytes, or SQLITE_TOOBIG, or another error's text.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Rows(Vec<Vec<String>>),
    TooBig,
    Error(String),
}

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    if bytes.len() > 4096 {
        return format!("{kind}[{}]", bytes.len());
    }
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_bytes("text", text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_bytes("text", bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn r_param(value: &SqliteValue) -> rusqlite::types::Value {
    match value {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(n) => rusqlite::types::Value::Integer(*n),
        SqliteValue::Float(f) => rusqlite::types::Value::Real(*f),
        SqliteValue::Text(text) => rusqlite::types::Value::Text(text.to_string()),
        SqliteValue::Blob(bytes) => rusqlite::types::Value::Blob(bytes.to_vec()),
    }
}

fn stock(conn: &rusqlite::Connection, sql: &str, params: &[SqliteValue]) -> Outcome {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params.iter().map(r_param)))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
        }
        Ok(out)
    };
    match run() {
        Ok(rows) => Outcome::Rows(rows),
        Err(rusqlite::Error::SqliteFailure(error, _))
            if error.code == rusqlite::ErrorCode::TooBig =>
        {
            Outcome::TooBig
        }
        Err(error) => Outcome::Error(error.to_string()),
    }
}

/// fsqlite's outcome, ad hoc (`false`) or through a prepared statement
/// (`true`). A statement without result columns runs as DML.
async fn fsqlite(conn: &Connection, sql: &str, params: &[SqliteValue], prepared: bool) -> Outcome {
    let is_dml = sql.starts_with("INSERT");
    let rows = match (prepared, is_dml) {
        (false, false) => conn.query_with_params(sql, params).await,
        (false, true) => conn
            .execute_with_params(sql, params)
            .await
            .map(|_| Vec::new()),
        (true, dml) => match conn.prepare(sql).await {
            Ok(statement) if dml => statement
                .execute_with_params(params)
                .await
                .map(|_| Vec::new()),
            Ok(statement) => statement.query_with_params(params).await,
            Err(error) => Err(error),
        },
    };
    match rows {
        Ok(rows) => Outcome::Rows(
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect(),
        ),
        Err(FrankenError::TooBig) => Outcome::TooBig,
        Err(error) => Outcome::Error(error.to_string()),
    }
}

/// Each statement with whether stock refuses it as too big.
const BOUNDARIES: &[(&str, bool)] = &[
    // hex(): contextMalloc(2n + 1).
    ("SELECT octet_length(hex(zeroblob(499999999)))", false),
    ("SELECT octet_length(hex(zeroblob(500000000)))", true),
    // quote() of a blob: StrAccum enlarged by 2n + 4, plus its terminator.
    ("SELECT octet_length(quote(zeroblob(499999997)))", false),
    ("SELECT octet_length(quote(zeroblob(499999998)))", true),
    // quote() of text: '%Q' refuses a rendering of L bytes or more; quotes
    // inside are doubled, so 499999999 of them render to exactly L.
    (
        "SELECT octet_length(quote(printf('%.*c', 999999997, 'a')))",
        false,
    ),
    (
        "SELECT octet_length(quote(printf('%.*c', 999999998, 'a')))",
        true,
    ),
    (
        "SELECT octet_length(quote(printf('%.*c', 499999998, '''')))",
        false,
    ),
    (
        "SELECT octet_length(quote(printf('%.*c', 499999999, '''')))",
        true,
    ),
    // `||`: the summed operands, exactly L allowed; a number by its digits.
    (
        "SELECT octet_length(zeroblob(500000000) || zeroblob(500000000))",
        false,
    ),
    (
        "SELECT octet_length(zeroblob(500000000) || zeroblob(500000001))",
        true,
    ),
    (
        "SELECT octet_length(zeroblob(999999990) || 1234567890)",
        false,
    ),
    (
        "SELECT octet_length(zeroblob(999999990) || 12345678901)",
        true,
    ),
    ("SELECT octet_length(zeroblob(999999997) || 2.5)", false),
    ("SELECT octet_length(zeroblob(999999998) || 2.5)", true),
    // concat() / concat_ws(): the result; NULL adds nothing, not even a
    // separator.
    (
        "SELECT octet_length(concat(zeroblob(999999999), NULL, 'x'))",
        false,
    ),
    (
        "SELECT octet_length(concat(zeroblob(999999999), NULL, 'xy'))",
        true,
    ),
    (
        "SELECT octet_length(concat_ws('abc', zeroblob(499999999), NULL, zeroblob(499999998)))",
        false,
    ),
    (
        "SELECT octet_length(concat_ws('abc', zeroblob(499999999), zeroblob(499999999)))",
        true,
    ),
    // group_concat / string_agg: the grown text plus StrAccum's terminator.
    (
        "SELECT octet_length(group_concat(b)) FROM \
         (SELECT zeroblob(499999999) AS b UNION ALL SELECT zeroblob(499999999))",
        false,
    ),
    (
        "SELECT octet_length(group_concat(b)) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(499999999))",
        true,
    ),
    (
        "SELECT octet_length(string_agg(CAST(b AS TEXT), '')) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(499999999))",
        false,
    ),
    (
        "SELECT octet_length(string_agg(CAST(b AS TEXT), '')) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(500000000))",
        true,
    ),
    (
        "SELECT octet_length(group_concat(b, '' ORDER BY b)) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(500000000))",
        true,
    ),
    (
        "SELECT octet_length(group_concat(b, '') OVER ()) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(499999999))",
        false,
    ),
    (
        "SELECT octet_length(group_concat(b, '') OVER ()) FROM \
         (SELECT zeroblob(500000000) AS b UNION ALL SELECT zeroblob(500000000))",
        true,
    ),
    // JSON: the result itself, n > L.
    (
        "SELECT octet_length(json_quote(printf('%.*c', 999999998, 'a')))",
        false,
    ),
    (
        "SELECT octet_length(json_quote(printf('%.*c', 999999999, 'a')))",
        true,
    ),
    (
        "SELECT octet_length(json_quote(printf('%.*c', n, 'a'))) FROM (SELECT 999999999 AS n)",
        true,
    ),
    // `||` in the grouped HAVING interpreter.
    (
        "SELECT g FROM (SELECT 1 AS g, zeroblob(500000000) AS b) GROUP BY g \
         HAVING octet_length(max(b) || max(b)) > 0",
        false,
    ),
    (
        "SELECT g FROM (SELECT 1 AS g, zeroblob(500000000) AS b) GROUP BY g \
         HAVING octet_length(max(b) || max(b) || 'x') > 0",
        true,
    ),
    // The bead's recursive CTE, bounded at a 1 GB string; 2^29 bytes fit.
    (
        "WITH RECURSIVE r(n, s) AS (SELECT 1, 'xy' UNION ALL SELECT n + 1, s || s FROM r \
         WHERE n < 29) SELECT max(n), max(length(s)) FROM r",
        false,
    ),
    (
        "WITH RECURSIVE r(n, s) AS (SELECT 1, 'xy' UNION ALL SELECT n + 1, s || s FROM r \
         WHERE n < 30) SELECT max(n), max(length(s)) FROM r",
        true,
    ),
];

fn zeros(len: usize) -> SqliteValue {
    SqliteValue::Blob(Arc::from(vec![0_u8; len]))
}

#[test]
fn length_limit_boundaries_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for &(sql, too_big) in BOUNDARIES {
            let expected = stock(&r, sql, &[]);
            assert_eq!(
                expected == Outcome::TooBig,
                too_big,
                "stock does not answer as documented: {sql} -> {expected:?}"
            );
            assert!(
                matches!(expected, Outcome::Rows(_) | Outcome::TooBig),
                "stock: {sql} -> {expected:?}"
            );
            let actual = fsqlite(&f, sql, &[], false).await;
            if actual != expected {
                diffs.push(format!("{sql}: fsqlite={actual:?}, stock={expected:?}"));
            }
        }
        f.close().await.unwrap();

        // A prepared INSERT's `||` chain, in memory and file-backed: the
        // direct-insert paths build it without the VDBE's Concat.
        let insert = "INSERT INTO t(a) VALUES (?1 || ?2)";
        let over = [zeros(500_000_000), zeros(500_000_001)];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = if file_backed {
                (
                    Connection::open(dir.path().join("f.db").to_str().unwrap())
                        .await
                        .unwrap(),
                    rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute("CREATE TABLE t(a)").await.unwrap();
            r.execute_batch("CREATE TABLE t(a)").unwrap();
            assert_eq!(stock(&r, insert, &over), Outcome::TooBig);
            for prepared in [false, true] {
                let actual = fsqlite(&f, insert, &over, prepared).await;
                if actual != Outcome::TooBig {
                    diffs.push(format!(
                        "file={file_backed} prepared={prepared} {insert}: fsqlite={actual:?}"
                    ));
                }
            }
            // Control: a small chain is stored, and nothing of the refused one.
            let small = [SqliteValue::Text("ab".into()), SqliteValue::Integer(7)];
            assert_eq!(stock(&r, insert, &small), Outcome::Rows(Vec::new()));
            assert_eq!(
                fsqlite(&f, insert, &small, true).await,
                Outcome::Rows(Vec::new())
            );
            let check = "SELECT a FROM t";
            assert_eq!(fsqlite(&f, check, &[], false).await, stock(&r, check, &[]));
            f.close().await.unwrap();
        }

        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

const BYTES_SETUP: &str = "CREATE TABLE a(g); CREATE TABLE b(g, v, s); CREATE TABLE t(g, b); \
     INSERT INTO a VALUES (1), (2); \
     INSERT INTO b VALUES (1, x'ff41', '-'), (1, x'fe', x'fd'), (2, 'ok', '+'), (2, NULL, x'00'); \
     INSERT INTO t VALUES (1, x'ff41'), (1, x'fe'), (2, 'ok'), (3, NULL);";

/// Statements whose stock answer holds the raw bytes FF 41; the text-only
/// group (g = 2) is the control in each.
const BYTES_CASES: &[&str] = &[
    "SELECT a.g, group_concat(b.v, '-' ORDER BY b.v) FROM a JOIN b ON a.g = b.g GROUP BY a.g",
    "SELECT a.g, group_concat(b.v, b.s) FROM a JOIN b ON a.g = b.g GROUP BY a.g",
    "SELECT g, group_concat(v) FROM (SELECT g, v FROM b) GROUP BY g",
    "SELECT g, group_concat(v, s ORDER BY v DESC) FROM (SELECT g, v, s FROM b) GROUP BY g",
    "SELECT g, string_agg(v, x'2d') FROM (SELECT g, v FROM b) GROUP BY g",
    "SELECT g, group_concat(b, '-') FROM t GROUP BY g",
    "SELECT g, string_agg(b, '-') FROM t GROUP BY g",
    "SELECT group_concat(v, s) OVER (ORDER BY rowid) FROM b",
];

#[test]
fn group_concat_keeps_exact_bytes_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = if file_backed {
                (
                    Connection::open(dir.path().join("f.db").to_str().unwrap())
                        .await
                        .unwrap(),
                    rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute_batch(BYTES_SETUP).await.unwrap();
            r.execute_batch(BYTES_SETUP).unwrap();
            for &sql in BYTES_CASES {
                let expected = stock(&r, sql, &[]);
                // Non-vacuity: stock keeps the bytes FF 41, which U+FFFD
                // (EF BF BD) would replace.
                assert!(
                    format!("{expected:?}").contains("ff41"),
                    "stock: {sql} -> {expected:?}"
                );
                for prepared in [false, true] {
                    let actual = fsqlite(&f, sql, &[], prepared).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
