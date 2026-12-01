//! bd-hv7fc: under `PRAGMA fsqlite.parity_cert_strict = ON` a `:memory:`
//! GROUP BY (alone, or as a UNION ALL arm) ran the storage substrate, a VDBE
//! program over the pager, only while the connection's in-memory mirror held
//! no rows. Once an earlier statement had loaded them (any fallback read
//! does, as with strict OFF), the same statement took the mirror's grouped
//! evaluator, which strict mode refuses: the outcome depended on connection
//! history.
//!
//! `grouped_statements_compile_whatever_ran_before`: each grouped statement
//! runs under strict ON on a fresh connection, after warm-up statements run
//! with strict OFF, and again after warm-ups under strict ON (whose own
//! outcomes are not checked). Every run must compile and answer stock 3.54.1's
//! rows (rusqlite, live). File-backed runs are the control: the substrate
//! always runs there.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, c REAL); \
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30) \
                     INSERT INTO t SELECT i, i * 7 % 11, i * 0.5 FROM n;";

const GROUPED: &[&str] = &[
    "SELECT a % 3 AS g, sum(c) AS s FROM t GROUP BY a % 3 UNION ALL SELECT 9, 9",
    "SELECT a % 3 AS g, sum(c) AS s FROM t GROUP BY a % 3 UNION ALL SELECT 9, 9 LIMIT 2 OFFSET 1",
    "SELECT a % 3 AS g, count(*) FROM t GROUP BY a % 3",
];

/// Statements that read through the mirror with strict OFF (window, join,
/// materialized CTE) or write.
const WARM_UPS: &[&str] = &[
    "SELECT * FROM t WHERE id = 3",
    "SELECT a, row_number() OVER (ORDER BY id) FROM t LIMIT 2",
    "SELECT count(*) FROM t AS x JOIN t AS y ON x.a = y.a",
    "WITH w AS MATERIALIZED (SELECT a FROM t) SELECT count(*) FROM w",
    "INSERT INTO t VALUES (100, 7, 0.25)",
    "SELECT a % 3, count(*) FROM t GROUP BY a % 3",
];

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

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn fq(conn: &Connection, sql: &str) -> Rows {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
    tag: &str,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
        (
            Connection::open(dir.path().join(format!("f{tag}.db")).to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join(format!("r{tag}.db"))).unwrap(),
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

async fn strict(f: &Connection, on: bool) {
    f.execute(&format!(
        "PRAGMA fsqlite.parity_cert_strict = {}",
        if on { "ON" } else { "OFF" }
    ))
    .await
    .unwrap();
}

/// Runs every warm-up on both engines; with strict ON fsqlite may refuse one.
async fn warm_up(f: &Connection, r: &rusqlite::Connection) {
    for sql in WARM_UPS {
        let _ = fq(f, sql).await;
        if sql.starts_with("INSERT") {
            r.execute_batch(sql).unwrap();
        } else {
            let _ = rq(r, sql);
        }
    }
}

#[test]
fn grouped_statements_compile_whatever_ran_before() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            for history in ["fresh", "warm-off", "warm-on"] {
                let (f, r) = open_pair(&dir, file_backed, history).await;
                match history {
                    "warm-off" => {
                        strict(&f, false).await;
                        warm_up(&f, &r).await;
                        strict(&f, true).await;
                    }
                    "warm-on" => {
                        strict(&f, true).await;
                        for sql in GROUPED {
                            let _ = fq(&f, sql).await;
                        }
                        warm_up(&f, &r).await;
                    }
                    _ => strict(&f, true).await,
                }
                for sql in GROUPED {
                    let (actual, stock) = (fq(&f, sql).await, rq(&r, sql));
                    if actual.is_err() || actual != stock {
                        diffs.push(format!(
                            "file={file_backed} {history} {sql}: fsqlite={actual:?}, stock={stock:?}"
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
