//! bd-6zqj4: the prepared direct-INSERT fast path built an `a || b` chain in a
//! `String`, so a BLOB segment went through `String::from_utf8_lossy` and TEXT
//! held as raw bytes through SmallText's lossy `as_str`: x'ff' was stored as
//! EF BF BD where stock stores the byte FF. The owned record value of a
//! non-chain expression (`CAST(?1 AS TEXT)` over a BLOB) wrote TEXT the same
//! lossy way. A segment that is not UTF-8 now sends the row to the value path,
//! which builds that chain from exact values.
//!
//! Each INSERT runs on stock (rusqlite's bundled SQLite 3.54.1) and on fsqlite,
//! in memory and file-backed, ad hoc and prepared, into an untyped and a TEXT
//! column; the stored rows (exact bytes and type) must match. Non-vacuity:
//! stock stores the byte FF, which U+FFFD (EF BF BD) would replace. Controls:
//! UTF-8 BLOBs and TEXT, which keep the fast path, and a NULL segment after an
//! FF one.

use std::sync::Arc;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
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

/// Rows of tagged values, or an error's text.
type Outcome = Result<Vec<Vec<String>>, String>;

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
    run().map_err(|error| error.to_string())
}

/// fsqlite's rows, ad hoc (`false`) or through a prepared statement (`true`).
/// An INSERT runs as DML and yields no rows.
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
    Ok(rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

fn blob(bytes: &[u8]) -> SqliteValue {
    SqliteValue::Blob(Arc::from(bytes))
}

#[test]
fn direct_insert_concat_keeps_exact_bytes_like_stock() {
    asupersync::test_utils::run_test(|| async {
        // (value expression, parameters); `{}` is replaced by the column's table.
        let cases: Vec<(&str, Vec<SqliteValue>)> = vec![
            ("?1 || 'x'", vec![blob(&[0xff])]),
            ("'x' || ?1 || ?2", vec![blob(&[0xff, 0x41]), blob(&[0xfe])]),
            ("x'ff41' || ?1", vec![SqliteValue::Text("ok".into())]),
            ("?1 || ?2", vec![SqliteValue::Integer(5), blob(&[0xff])]),
            (
                "?1 || 2.5 || ?2",
                vec![blob(&[0xfd]), SqliteValue::Integer(-1)],
            ),
            ("CAST(?1 AS TEXT)", vec![blob(&[0xff, 0x00, 0x41])]),
            (
                "CAST(?1 AS TEXT) || ?2",
                vec![blob(&[0xff]), SqliteValue::Integer(7)],
            ),
            // Controls: a NULL after an FF segment, and UTF-8 segments.
            ("?1 || ?2", vec![blob(&[0xff]), SqliteValue::Null]),
            ("?1 || 'x'", vec![blob(b"AB")]),
            ("?1 || 'x'", vec![SqliteValue::Text("ok".into())]),
            (
                "?1 || ?2",
                vec![SqliteValue::Integer(5), SqliteValue::Float(0.5)],
            ),
        ];
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for prepared in [false, true] {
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
                let schema = "CREATE TABLE t(k INTEGER PRIMARY KEY, a); \
                              CREATE TABLE tt(k INTEGER PRIMARY KEY, a TEXT);";
                f.execute_batch(schema).await.unwrap();
                r.execute_batch(schema).unwrap();
                for table in ["t", "tt"] {
                    for (expr, params) in &cases {
                        let insert = format!("INSERT INTO {table}(a) VALUES ({expr})");
                        let expected = stock(&r, &insert, params);
                        let actual = fsqlite(&f, &insert, params, prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "file={file_backed} prepared={prepared} {insert} {params:?}: \
                                 fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                    }
                    let check = format!("SELECT k, a, typeof(a) FROM {table} ORDER BY k");
                    let expected = stock(&r, &check, &[]);
                    // Non-vacuity: stock keeps the byte FF in a TEXT value.
                    assert!(
                        format!("{expected:?}").contains("\"text:ff78\""),
                        "stock {table}: {expected:?}"
                    );
                    let actual = fsqlite(&f, &check, &[], false).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {check}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                }
                f.close().await.unwrap();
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
