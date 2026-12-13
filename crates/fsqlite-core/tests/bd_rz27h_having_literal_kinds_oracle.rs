//! bd-rz27h: a GROUP BY over a derived table or CTE evaluates HAVING in the
//! fallback interpreter (`evaluate_having_value`), which turned blob literals,
//! CURRENT_TIME/DATE/TIMESTAMP, `->` / `->>` and an unregistered REGEXP into
//! NULL, so every group whose HAVING mentioned one was silently dropped:
//! `WITH c AS (SELECT g, b FROM t) SELECT g FROM c GROUP BY g HAVING max(b) =
//! x'02'` returned no row (stock: 2). A bound blob parameter and a folded
//! blob-valued subquery reach the interpreter as blob literals too, and so
//! does a plain table's grouped query with an ORDER BY: `SELECT g FROM t
//! GROUP BY g HAVING max(b) = x'02' ORDER BY 1` returned no row either.
//!
//! `having_literal_kinds_match_stock` compares each statement with rusqlite's
//! bundled SQLite 3.54.1, in memory and file-backed, ad hoc and prepared.
//! Negative cases: a blob parameter one byte off (or longer by a byte) keeps
//! no group; text, integer, NULL and boolean literals keep their results.
//! `having_regexp_without_function_fails_like_stock`: with no regexp()
//! registered, stock refuses the statement; fsqlite must fail too (the error
//! text differs from stock's everywhere in fsqlite, not only here).

use std::sync::Arc;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE t(g, b, j); \
                     INSERT INTO t VALUES (1, x'00ff', '{\"a\":5}'), (1, x'01', '{\"a\":5}'), \
                     (2, x'02', '{\"a\":7}');";

type Rows = Result<Vec<Vec<String>>, String>;

#[derive(Clone, Copy)]
enum P {
    Blob(&'static [u8]),
    Text(&'static str),
    Int(i64),
}

fn f_param(p: P) -> SqliteValue {
    match p {
        P::Blob(b) => SqliteValue::Blob(Arc::from(b)),
        P::Text(s) => SqliteValue::Text(s.into()),
        P::Int(n) => SqliteValue::Integer(n),
    }
}

fn r_param(p: P) -> rusqlite::types::Value {
    match p {
        P::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
        P::Text(s) => rusqlite::types::Value::Text(s.to_owned()),
        P::Int(n) => rusqlite::types::Value::Integer(n),
    }
}

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

/// Stock's message alone, without the SQL text rusqlite appends.
fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str, params: &[P]) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map(
        rusqlite::params_from_iter(params.iter().map(|p| r_param(*p))),
        |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect())
        },
    )
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, params: &[P], prepared: bool) -> Rows {
    let params: Vec<SqliteValue> = params.iter().map(|p| f_param(*p)).collect();
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query_with_params(&params).await,
            Err(error) => Err(error),
        }
    } else {
        conn.query_with_params(sql, &params).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

const D: &str = "(SELECT g, b, j FROM t)";

fn cases() -> Vec<(String, Vec<P>)> {
    let mut cases: Vec<(String, Vec<P>)> = [
        // The bead's statements: blob literals, CURRENT_*, arrows.
        format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = x'02'"),
        "WITH c AS (SELECT g, b FROM t) SELECT g FROM c GROUP BY g HAVING max(b) = x'02'"
            .to_owned(),
        format!("SELECT g FROM {D} GROUP BY g HAVING CURRENT_DATE IS NOT NULL"),
        format!("SELECT g FROM {D} GROUP BY g HAVING max(j) ->> '$.a' = 7"),
        format!("SELECT g FROM {D} GROUP BY g HAVING max(j) -> '$.a' = '5'"),
        // More literal shapes: typeof, empty blob, inside a call, CURRENT_*
        // lengths, an arrow over a missing path, a UNION ALL source.
        format!("SELECT g, count(*) FROM {D} GROUP BY g HAVING typeof(x'00ff') = 'blob'"),
        format!("SELECT g FROM {D} GROUP BY g HAVING x'' IS NOT NULL"),
        format!("SELECT g FROM {D} GROUP BY g HAVING coalesce(NULL, x'aa') = x'aa'"),
        format!("SELECT g FROM {D} GROUP BY g HAVING min(b) < x'01'"),
        format!("SELECT g FROM {D} GROUP BY g HAVING length(CURRENT_TIMESTAMP) = 19"),
        format!("SELECT g FROM {D} GROUP BY g HAVING length(CURRENT_TIME) = 8"),
        format!("SELECT g FROM {D} GROUP BY g HAVING max(j) ->> '$.zz' IS NULL"),
        format!("SELECT g FROM {D} GROUP BY g HAVING max(j) -> '$.a' = max(j) ->> '$.a'"),
        "SELECT g FROM (SELECT g, b FROM t UNION ALL SELECT 3, x'03') GROUP BY g \
         HAVING max(b) = x'03'"
            .to_owned(),
        // A blob-valued subquery is folded into a blob literal.
        format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = (SELECT x'02')"),
        // A plain table's grouped query takes the same interpreter once it
        // has an ORDER BY. Without one it runs as a VDBE program on a file
        // (the last statement here, a control there); in memory a grouped
        // query reaches this interpreter either way.
        "SELECT g FROM t GROUP BY g HAVING max(b) < x'02' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING max(b) > x'01' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING max(b) <> x'02' ORDER BY 1".to_owned(),
        "SELECT g, count(*) FROM t GROUP BY g HAVING count(*) < x'00' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING max(j) < x'00' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING min(b) BETWEEN x'00' AND x'01' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING max(b) = x'02' ORDER BY 1".to_owned(),
        "SELECT g FROM t GROUP BY g HAVING max(b) = x'02'".to_owned(),
        // Negative: other literal kinds keep their results.
        format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = '02'"),
        format!("SELECT g FROM {D} GROUP BY g HAVING g = 2"),
        format!("SELECT g FROM {D} GROUP BY g HAVING NULL"),
        format!("SELECT g FROM {D} GROUP BY g HAVING TRUE"),
        format!("SELECT g FROM {D} GROUP BY g HAVING NOT FALSE AND g = 'x'"),
        format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = x'03'"),
        "SELECT g FROM t GROUP BY g HAVING max(b) >= x'03' ORDER BY 1".to_owned(),
    ]
    .into_iter()
    .map(|sql| (sql, Vec::new()))
    .collect();
    let param_sql = format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = ?1");
    // A bound blob parameter selects its group; one byte off, or one byte
    // longer, selects none.
    for p in [
        P::Blob(b"\x02"),
        P::Blob(b"\x01"),
        P::Blob(b"\x03"),
        P::Blob(b"\x02\x00"),
        P::Text("\x02"),
        P::Int(2),
    ] {
        cases.push((param_sql.clone(), vec![p]));
    }
    cases.push((
        format!("SELECT g FROM {D} GROUP BY g HAVING max(b) = ?1 OR min(b) = ?2"),
        vec![P::Blob(b"\x00\xff"), P::Blob(b"\x02")],
    ));
    cases
}

async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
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
    (f, r)
}

#[test]
fn having_literal_kinds_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        let mut selected = 0_usize;
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed).await;
            for (sql, params) in cases() {
                let stock = rq(&r, &sql, &params);
                if stock.as_ref().is_ok_and(|rows| !rows.is_empty()) {
                    selected += 1;
                }
                for prepared in [false, true] {
                    let actual = fq(&f, &sql, &params, prepared).await;
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql} {:?}: \
                             fsqlite={actual:?}, stock={stock:?}",
                            params.iter().map(|p| f_param(*p)).collect::<Vec<_>>()
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        // Non-vacuity: most statements keep at least one group in stock.
        assert!(selected >= 30, "only {selected} statements keep a group");
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn having_regexp_without_function_fails_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let sql = format!("SELECT g FROM {D} GROUP BY g HAVING g REGEXP '2'");
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed).await;
            let stock = rq(&r, &sql, &[]);
            assert!(
                stock
                    .as_ref()
                    .is_err_and(|e| e.contains("no such function")),
                "stock: {stock:?}"
            );
            for prepared in [false, true] {
                let actual = fq(&f, &sql, &[], prepared).await;
                assert!(
                    actual
                        .as_ref()
                        .is_err_and(|e| e.contains("no such function")),
                    "file={file_backed} prepared={prepared}: fsqlite={actual:?}"
                );
            }
            // Negative: LIKE through the same interpreter still answers.
            let like = format!("SELECT g FROM {D} GROUP BY g HAVING g LIKE '2'");
            assert_eq!(fq(&f, &like, &[], false).await, rq(&r, &like, &[]));
            assert_eq!(rq(&r, &like, &[]), Ok(vec![vec!["int:2".to_owned()]]));
            f.close().await.unwrap();
        }
    });
}
