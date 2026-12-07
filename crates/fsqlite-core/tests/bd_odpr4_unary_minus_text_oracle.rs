//! bd-odpr4: every interpreted evaluator negated only INTEGER and REAL and
//! returned NULL for anything else, where stock codes `-x` as `0 - x`, so a
//! TEXT or BLOB operand converts as arithmetic converts it: -'5' is -5,
//! -'1.5' is -1.5, -'abc' is 0, -' 7 ' is -7, -x'35' is -5. The VDBE was
//! right; join rows, grouped expressions, HAVING, recursive CTEs, CASE inside
//! a join and the prepared direct INSERT (`VALUES (-?1)`) were not.
//!
//! Each statement runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite, in memory and file-backed, ad hoc and prepared, and the rows must
//! match (compared as sorted multisets: the shapes keep no ORDER BY, so the
//! interpreted plans stay the ones that were wrong). Non-vacuity: each case
//! names a value stock must produce that the old arms turned into NULL; the
//! integer, REAL, NULL and -i64::MIN rows are the controls.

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

/// Rows as sorted lists of tagged values, or an error's text.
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
    let mut rows = run().map_err(|error| error.to_string())?;
    rows.sort();
    Ok(rows)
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
    let mut rows: Vec<Vec<String>> = rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

const SETUP: &str = "CREATE TABLE a(g); CREATE TABLE b(g, v); \
     INSERT INTO a VALUES (1), (2); \
     INSERT INTO b VALUES (1, '5'), (1, 'abc'), (1, x'35'), (1, '1.5'), (1, ' 7 '), (1, NULL), \
     (2, 3), (2, 2.5), (2, -9223372036854775808);";

/// Each statement with a tagged value stock's answer must hold, which the old
/// NULL arms lost.
const CASES: &[(&str, &str)] = &[
    // Join rows (try_eval_expr_with_subqueries_sync / eval_join_expr).
    ("SELECT b.rowid, -b.v FROM a JOIN b ON a.g = b.g", "int:-7"),
    (
        "SELECT b.rowid, CASE WHEN -b.v < 0 THEN 'n' ELSE 'p' END FROM a JOIN b ON a.g = b.g",
        "text:6e",
    ),
    // Aggregates over a join (eval_group_agg_join_expr).
    (
        "SELECT a.g, count(-b.v), min(-b.v), max(-b.v) FROM a JOIN b ON a.g = b.g GROUP BY a.g",
        "int:-7",
    ),
    (
        "SELECT a.g, -min(b.v), -max(b.v) FROM a JOIN b ON a.g = b.g GROUP BY a.g",
        "int:-7",
    ),
    // Grouped expressions and HAVING (evaluate_having_value and friends).
    ("SELECT g, -min(v), -max(v) FROM b GROUP BY g", "int:-5"),
    ("SELECT g FROM b GROUP BY g HAVING -min(v) < 0", "int:1"),
    ("SELECT g FROM b GROUP BY g HAVING -max(v) = -5", "int:1"),
    // Recursive CTEs (eval_recursive_cte_direct_expr_sync).
    (
        "WITH RECURSIVE r(n, s) AS (SELECT 1, '5' UNION ALL SELECT n + 1, -s FROM r WHERE n < 3) \
         SELECT n, s FROM r",
        "int:-5",
    ),
    (
        "WITH RECURSIVE r(n, s) AS (SELECT 1, x'35' UNION ALL SELECT n + 1, -s FROM r WHERE n < 2) \
         SELECT n, s FROM r",
        "int:-5",
    ),
    (
        "WITH RECURSIVE r(n, s) AS (SELECT 1, 'abc' UNION ALL SELECT n + 1, -s FROM r WHERE n < 2) \
         SELECT n, s FROM r",
        "int:0",
    ),
    // VDBE controls: a plain scan and a derived table were already right.
    ("SELECT rowid, -v FROM b", "int:-7"),
    ("SELECT -v FROM (SELECT v FROM b)", "real:-1.5"),
];

fn blob(bytes: &[u8]) -> SqliteValue {
    SqliteValue::Blob(Arc::from(bytes))
}

#[test]
fn unary_minus_converts_text_and_blob_like_stock() {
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
            f.execute_batch(SETUP).await.unwrap();
            r.execute_batch(SETUP).unwrap();
            for &(sql, needle) in CASES {
                let expected = stock(&r, sql, &[]);
                assert!(
                    format!("{expected:?}").contains(&format!("\"{needle}\"")),
                    "stock: {sql} -> {expected:?} lacks {needle}"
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

/// `INSERT ... VALUES (-?1)` takes the prepared direct-insert evaluator; the
/// stored values must be stock's. Each parameter is inserted on its own row.
#[test]
fn direct_insert_negates_a_text_parameter_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let params = [
            SqliteValue::Text("5".into()),
            SqliteValue::Text("abc".into()),
            SqliteValue::Text("1.5".into()),
            SqliteValue::Text(" 7 ".into()),
            blob(b"5"),
            SqliteValue::Integer(3),
            SqliteValue::Float(2.5),
            SqliteValue::Null,
            SqliteValue::Integer(i64::MIN),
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
                let schema = "CREATE TABLE t(k INTEGER PRIMARY KEY, x); \
                              CREATE TABLE n(k INTEGER PRIMARY KEY, x NUMERIC);";
                f.execute_batch(schema).await.unwrap();
                r.execute_batch(schema).unwrap();
                for table in ["t", "n"] {
                    let insert = format!("INSERT INTO {table}(x) VALUES (-?1)");
                    for param in &params {
                        let one = std::slice::from_ref(param);
                        let expected = stock(&r, &insert, one);
                        let actual = fsqlite(&f, &insert, one, prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "file={file_backed} prepared={prepared} {insert} {param:?}: \
                                 fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                    }
                    for sql in [
                        format!("INSERT INTO {table}(x) VALUES (-'5')"),
                        format!("INSERT INTO {table}(x) VALUES (-x'35')"),
                    ] {
                        let expected = stock(&r, &sql, &[]);
                        let actual = fsqlite(&f, &sql, &[], prepared).await;
                        if actual != expected {
                            diffs.push(format!(
                                "file={file_backed} prepared={prepared} {sql}: \
                                 fsqlite={actual:?}, stock={expected:?}"
                            ));
                        }
                    }
                    let check = format!("SELECT k, x FROM {table}");
                    let expected = stock(&r, &check, &[]);
                    // Non-vacuity: -'5' and -x'35' stored as the integer -5.
                    assert!(
                        format!("{expected:?}").contains("\"int:-5\""),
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
