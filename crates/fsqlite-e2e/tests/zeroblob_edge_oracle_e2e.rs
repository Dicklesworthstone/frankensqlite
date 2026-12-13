//! bd-5q1ie — Oracle-parity e2e: zeroblob() edge sizes vs rusqlite.
//!
//! blob_oracle covers `zeroblob(5)` (length 5). This pins the edges: a size of 0
//! yields the empty blob `X''`, and a negative size is treated as 0 by SQLite
//! (not an error), so `zeroblob(-N)` is also the empty blob.

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn assert_scalar(queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn zeroblob_zero_size() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT length(zeroblob(0))", // 0
                "SELECT typeof(zeroblob(0))", // blob
                "SELECT zeroblob(0) = X''",   // 1 (empty blob == empty literal)
            ],
            "zeroblob_zero_size",
        )
        .await;
    });
}

#[test]
fn zeroblob_negative_size() {
    asupersync::test_utils::run_test(|| async {
        assert_scalar(
            &[
                "SELECT length(zeroblob(-1))",   // 0
                "SELECT length(zeroblob(-100))", // 0
                "SELECT typeof(zeroblob(-1))",   // blob
            ],
            "zeroblob_negative_size",
        )
        .await;
    });
}

fn stock_err_text(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg.clone(),
        other => other.to_string(),
    }
}

async fn assert_toobig_exact_error_text(file_backed: bool) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (f, r) = if file_backed {
        let fp = dir.path().join("frank_toobig.db");
        let rp = dir.path().join("stock_toobig.db");
        (
            Connection::open(fp.to_str().expect("utf8 path"))
                .await
                .expect("open frank file"),
            rusqlite::Connection::open(&rp).expect("open stock file"),
        )
    } else {
        (
            Connection::open(":memory:").await.expect("open frank mem"),
            rusqlite::Connection::open_in_memory().expect("open stock mem"),
        )
    };

    let cases = [
        "SELECT zeroblob(1e10)",
        "SELECT randomblob(1e10)",
        "SELECT randomblob(2000000000)",
        "SELECT length(printf('%.*c', 2000000000, 'x'))",
    ];
    for sql in cases {
        let Err(f_err) = f.query(sql).await else {
            panic!("frank must fail on `{sql}`");
        };
        let Err(r_err) = r.query_row(sql, [], |_| Ok(())) else {
            panic!("stock must fail on `{sql}`");
        };
        assert_eq!(
            f_err.to_string(),
            stock_err_text(&r_err),
            "SQLITE_TOOBIG exact error text mismatch on `{sql}` (file_backed={file_backed})"
        );
        assert_eq!(
            f_err.error_code(),
            fsqlite_error::ErrorCode::TooBig,
            "expected ErrorCode::TooBig on `{sql}`"
        );
    }
}

/// bd-btsuz: `SQLITE_TOOBIG` reports exact SQLite text `'string or blob too big'`
/// (matching `sqlite3ErrStr(SQLITE_TOOBIG)`), verified verbatim against live
/// `rusqlite` in both `:memory:` and file-backed modes.
#[test]
fn toobig_exact_error_text_oracle_bd_btsuz() {
    asupersync::test_utils::run_test(|| async {
        assert_toobig_exact_error_text(false).await;
        assert_toobig_exact_error_text(true).await;
    });
}
