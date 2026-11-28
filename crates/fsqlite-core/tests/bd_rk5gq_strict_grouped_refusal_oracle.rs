//! bd-rk5gq: under `PRAGMA fsqlite.parity_cert_strict = ON` a statement runs
//! compiled or is refused as an in-memory fallback. Grouped shapes that the
//! storage substrate admits but codegen cannot compile (a result column that
//! is an expression over a GROUP BY key, such as `abs(x)` for GROUP BY x, or a
//! GROUP BY that names a result alias) failed instead with the codegen's
//! internal "not implemented: result column not in GROUP BY clause".
//!
//! `strict_grouped_shapes_run_compiled_or_are_refused` checks, in memory and
//! file-backed, ad hoc and prepared, that each such shape answers as rusqlite's
//! bundled SQLite 3.54.1 does or is refused with the strict fallback refusal.
//! Negative cases: a grouped shape codegen compiles still answers under strict
//! mode (a refuse-everything fix fails it), and a grouped statement with a real
//! SQL error still reports stock's error, not a refusal (a swallow-every-error
//! fix fails it).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE e(x INTEGER); \
                     INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                     CREATE TABLE j(t TEXT); \
                     INSERT INTO j VALUES ('1'), ('[2]'), ('{bad'); \
                     CREATE TABLE s(p, q); \
                     INSERT INTO s VALUES (8, 1), (2, 5), (8, 3);";

const REFUSAL: &str = "in-memory fallback disabled in strict parity-cert mode";

type Rows = Result<Vec<Vec<String>>, String>;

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

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

/// Shapes the storage substrate admitted and codegen could not compile: each
/// must answer like stock or be refused.
const COMPILED_OR_REFUSED: &[&str] = &[
    "SELECT abs(x), count(*) FROM e GROUP BY x HAVING x > -5",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0 AND x > -5",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0",
    "SELECT abs(sum(x)) FROM e GROUP BY x HAVING sum(x) > -5",
    "SELECT abs(max(x)) FROM e GROUP BY x HAVING max(x) > -5",
    "SELECT json(t), count(*) FROM j GROUP BY t HAVING count(*) > 0 AND t <> '{bad'",
    "SELECT json(t) FROM j GROUP BY t HAVING count(*) > 0",
    "SELECT p AS x, count(*) AS c FROM s WHERE p > 5 GROUP BY x",
    "SELECT p + 1 AS x, count(*) FROM s WHERE p > 5 GROUP BY p",
    "SELECT p AS x, sum(q) AS c FROM s WHERE p > 5 GROUP BY x HAVING c > 1",
];

/// Negative: shapes that must answer exactly as stock does under strict mode
/// (compiled grouped shapes, and real SQL errors, which are no refusal).
const EXACT: &[&str] = &[
    "SELECT x, count(*) FROM e GROUP BY x HAVING count(*) > 0",
    "SELECT p, sum(q) FROM s WHERE p > 5 GROUP BY p",
    "SELECT nosuch, count(*) FROM e GROUP BY x",
    "SELECT x, count(*) FROM e GROUP BY x HAVING nosuch > 0",
];

#[test]
fn strict_grouped_shapes_run_compiled_or_are_refused() {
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
            f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                .await
                .unwrap();
            for (sql, refusal_allowed) in COMPILED_OR_REFUSED
                .iter()
                .map(|sql| (sql, true))
                .chain(EXACT.iter().map(|sql| (sql, false)))
            {
                let stock = rq(&r, sql);
                for prepared in [false, true] {
                    let actual = fq(&f, sql, prepared).await;
                    let refused = actual
                        .as_ref()
                        .is_err_and(|error| error.contains(REFUSAL));
                    if actual != stock && !(refusal_allowed && refused) {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={stock:?}"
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
