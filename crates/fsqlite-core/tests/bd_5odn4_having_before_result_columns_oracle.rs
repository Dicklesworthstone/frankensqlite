//! bd-5odn4: stock checks HAVING in a group's output step, after it finalizes
//! the group's aggregates and before selectInnerLoop computes its result
//! columns, so a group HAVING drops never computes them. The grouped executors
//! (single table and join) computed every result column of a group first and
//! evaluated HAVING afterwards, so an error in a dropped group's result
//! expression failed the statement: `SELECT abs(x) FROM e GROUP BY x HAVING
//! x > -5` with x = 1, -9223372036854775808, 3 raised "integer overflow"
//! (stock: [[1],[3]]).
//!
//! `having_drops_groups_before_result_columns_like_stock` compares each
//! statement with rusqlite's bundled SQLite 3.54.1 (rows, or the error
//! message), in memory and file-backed, ad hoc and prepared. Negative cases,
//! where stock fails too: a group HAVING keeps still computes its failing
//! result column; a HAVING that reads the failing result alias evaluates it
//! for every group; a dropped group still computes its aggregates (stock
//! finalizes them before HAVING), so an aggregate's error (a sum() overflow)
//! still fails the statement.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE e(x INTEGER); \
                     INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                     CREATE TABLE u(b); \
                     INSERT INTO u VALUES (1), (3), (-9223372036854775808); \
                     CREATE TABLE j(t TEXT); \
                     INSERT INTO j VALUES ('1'), ('[2]'), ('{bad'); \
                     CREATE TABLE so(x, y); \
                     INSERT INTO so VALUES (1, 9223372036854775807), (1, 1), (2, 5);";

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

const CASES: &[&str] = &[
    // The bead's statements: HAVING drops the failing group.
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5",
    "SELECT json(t) FROM j GROUP BY t HAVING t <> '{bad'",
    // With an aggregate beside, an alias, and an aggregate HAVING.
    "SELECT abs(x), count(*) FROM e GROUP BY x HAVING x > -5",
    "SELECT abs(x) AS a FROM e GROUP BY x HAVING x > -5",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0 AND x > -5",
    "SELECT abs(sum(x)) FROM e GROUP BY x HAVING sum(x) > -5",
    "SELECT abs(max(x)) FROM e GROUP BY x HAVING max(x) > -5",
    "SELECT abs(x), count(*) FROM e GROUP BY x HAVING sum(x) > -5 LIMIT 1 OFFSET 1",
    "SELECT json(t), count(*) FROM j GROUP BY t HAVING count(*) > 0 AND t <> '{bad'",
    // Under an ORDER BY (with and without a sorter), DISTINCT and LIMIT.
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 ORDER BY x",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 ORDER BY x DESC",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 ORDER BY 1",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 ORDER BY count(*)",
    "SELECT abs(x) FROM e GROUP BY x HAVING max(x) > -5 ORDER BY x DESC",
    "SELECT DISTINCT abs(x) FROM e GROUP BY x HAVING x > -5",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 LIMIT 5",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 LIMIT 1 OFFSET 1",
    // After a join, as a UNION ALL arm and as a FROM subquery.
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x HAVING e.x > -5",
    "SELECT abs(e.x), count(*) FROM e JOIN u ON u.b = e.x GROUP BY e.x HAVING e.x > -5",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 UNION ALL SELECT 99",
    "SELECT * FROM (SELECT abs(x) AS a FROM e GROUP BY x HAVING x > -5)",
    // Negative: a group HAVING keeps still computes its failing column.
    "SELECT abs(x) FROM e GROUP BY x HAVING x < 5",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0",
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x HAVING e.x < 5",
    "SELECT json(t) FROM j GROUP BY t HAVING count(*) > 0",
    // Negative: HAVING names the failing alias, so each group computes it.
    "SELECT abs(x) AS a FROM e GROUP BY x HAVING a > 0",
    // Negative: a dropped group still computes its aggregates (an executor
    // that skips the whole group answers instead).
    "SELECT abs(x), sum(y) FROM so GROUP BY x HAVING count(*) < 2",
    "SELECT abs(x), abs(sum(y) - 1) FROM so GROUP BY x HAVING count(*) < 2",
];

#[test]
fn having_drops_groups_before_result_columns_like_stock() {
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
            for sql in CASES {
                let stock = rq(&r, sql);
                for prepared in [false, true] {
                    let actual = fq(&f, sql, prepared).await;
                    if actual != stock {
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
