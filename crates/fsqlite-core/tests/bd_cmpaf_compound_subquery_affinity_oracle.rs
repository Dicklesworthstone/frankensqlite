//! bd-cmpaf: a compound subquery in FROM gives each of its columns the
//! affinity stock's `sqlite3SubqueryColumnTypes` gives it (the first arm, left
//! to right, whose column has an affinity, dropped to none when another arm
//! may produce a value of the other class) and applies it to every row the
//! subquery produces, whichever arm produced the row.
//!
//! Stock reads such a column with `OP_RealAffinity` wherever the rows come
//! from: a FROM subquery, a CTE (materialized or not) or a view. fsqlite stores
//! views, materialized CTEs and the derived tables of a join aggregate in
//! temporary tables, so each form reaches a different path.
//!
//! Stock oracle: each query runs on stock (bundled SQLite) and FrankenSQLite
//! over the same schema and rows, and must give the same values with the same
//! storage classes, with `t2` empty and holding one row, for UNION, UNION ALL,
//! INTERSECT and EXCEPT.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const SCHEMA: &[&str] = &[
    "CREATE TABLE t2(a REAL, b INTEGER, d INTEGER)",
    "CREATE TABLE ts(s TEXT)",
];

/// Compound bodies, each read as `x0` with its first column `a`.
const BODIES: &[&str] = &[
    "SELECT a, b FROM t2 UNION SELECT 1, 'a'",
    "SELECT a, b FROM t2 UNION ALL SELECT 1, 'a'",
    "SELECT a FROM t2 UNION SELECT 1",
    "SELECT a FROM t2 UNION ALL SELECT 1",
    "SELECT a FROM t2 UNION SELECT 1 LIMIT 5",
    "SELECT a FROM t2 UNION SELECT '1'",
    "SELECT s AS a FROM ts UNION SELECT 6",
    "SELECT b AS a FROM t2 UNION SELECT 2.0",
    "SELECT 1 AS a UNION SELECT a FROM t2",
    "SELECT 1 AS a UNION ALL SELECT a FROM t2 UNION ALL SELECT '7'",
    "SELECT a FROM t2 INTERSECT SELECT 2",
    "SELECT a FROM t2 EXCEPT SELECT 5",
];

/// Readers of `x0`: `{x0}` is replaced by the subquery, CTE name or view.
const READERS: &[&str] = &[
    "SELECT x0.a, typeof(x0.a) FROM {x0} ORDER BY 1, 2",
    "SELECT count(*) FROM {x0} WHERE x0.a = 1",
    "SELECT sum(x0.a), typeof(sum(x0.a)) FROM {x0} JOIN (SELECT 1 AS j) y ON y.j = 1",
];

/// A reader whose WHERE stock pushes into each arm of the subquery
/// (`pushDownWhereTerms`), where the literal arm compares `1 = '1.0'` without
/// an affinity and keeps no row. fsqlite filters the subquery's rows instead.
const PUSHED_DOWN_READERS: &[&str] = &["SELECT count(*) FROM {x0} WHERE x0.a = '1.0'"];

fn fsqlite_text(value: &SqliteValue) -> String {
    format!("{value:?}")
}

fn stock_text(value: ValueRef<'_>) -> String {
    let value = match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    };
    format!("{value:?}")
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut statement = db.prepare(sql).map_err(|error| error.to_string())?;
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            (0..width).map(|i| row.get_ref(i).map(stock_text)).collect()
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(fsqlite_text).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

/// Every reader over every body in every form; returns the queries whose
/// results differ from stock's, with both results.
async fn differences(with_row: bool, readers: &[&str]) -> Vec<String> {
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    let conn = Connection::open(":memory:").await.expect("fsqlite open");
    let mut setup: Vec<String> = SCHEMA.iter().map(|sql| (*sql).to_owned()).collect();
    if with_row {
        setup.push("INSERT INTO t2 VALUES (2, 3, 4)".to_owned());
        setup.push("INSERT INTO ts VALUES ('6')".to_owned());
    }
    for (index, body) in BODIES.iter().enumerate() {
        setup.push(format!("CREATE VIEW v{index} AS {body}"));
    }
    for sql in &setup {
        stock.execute_batch(sql).expect("stock setup");
        conn.execute(sql).await.expect("fsqlite setup");
    }

    let mut differ = Vec::new();
    for (index, body) in BODIES.iter().enumerate() {
        for reader in readers {
            for (form, sql) in [
                ("subquery", reader.replace("{x0}", &format!("({body}) x0"))),
                (
                    "cte",
                    format!("WITH x0 AS ({body}) {}", reader.replace("{x0}", "x0")),
                ),
                (
                    "materialized cte",
                    format!(
                        "WITH x0 AS MATERIALIZED ({body}) {}",
                        reader.replace("{x0}", "x0")
                    ),
                ),
                ("view", reader.replace("{x0}", &format!("v{index} x0"))),
            ] {
                let theirs = stock_rows(&stock, &sql);
                let ours = fsqlite_rows(&conn, &sql).await;
                if theirs != ours {
                    differ.push(format!(
                        "{form} (t2 {}): {sql}\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                        if with_row { "holds (2, 3, 4)" } else { "empty" }
                    ));
                }
            }
        }
    }
    differ
}

fn assert_like_stock(readers: &'static [&'static str]) {
    asupersync::test_utils::run_test(move || async move {
        let mut differ = differences(false, readers).await;
        differ.extend(differences(true, readers).await);
        assert!(
            differ.is_empty(),
            "{} queries differ from stock {}:\n{}",
            differ.len(),
            rusqlite::version(),
            differ.join("\n")
        );
    });
}

#[test]
fn compound_subquery_columns_take_stock_affinity() {
    assert_like_stock(READERS);
}

#[test]
#[ignore = "bd-cmpaf: fsqlite does not push WHERE terms into the arms of a subquery"]
fn a_where_term_compares_as_if_pushed_into_each_arm() {
    assert_like_stock(PUSHED_DOWN_READERS);
}
