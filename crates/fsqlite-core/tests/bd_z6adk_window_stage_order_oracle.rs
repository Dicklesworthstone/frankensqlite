//! bd-z6adk: stock runs a SELECT's window functions in nested stages
//! (`sqlite3WindowRewrite`). The windows identical to the first one run in
//! the outermost stage, over rows sorted by that window's PARTITION BY and
//! ORDER BY; every other window is pushed into a subquery staged the same way
//! by the next distinct window. Each stage sorts the rows of the stage inside
//! it, stably, so a window's ties keep the inner stages' order, the rows come
//! out in the first window's order, and the innermost stage's expressions are
//! evaluated (and fail) first. fsqlite sorted every window from the scan order
//! and evaluated the windows first to last, so it numbered ties differently,
//! emitted rows in another order, and reported the first window's error.
//!
//! The stage identity also decides which JSON subtypes reach an enclosing
//! JSON constructor (bd-0pj4x). It now compares windows as
//! `sqlite3WindowCompare` does: ASC is no direction, a default NULLS clause
//! is no clause, the implicit frame is `RANGE BETWEEN UNBOUNDED PRECEDING AND
//! CURRENT ROW` with or without an ORDER BY, and row_number, rank,
//! dense_rank, percent_rank, cume_dist, ntile, lead and lag carry the frames
//! stock imposes on them. The grouped window path emitted rows in group
//! order even with one window.
//!
//! Every query runs on fsqlite and on rusqlite's bundled SQLite, in memory
//! and on a file, ad hoc and prepared, and the results must match. The
//! controls already matched: one window, identical windows, a written frame
//! equal to an imposed one, and an EXCLUDE NO OTHERS clause, which stock
//! keeps distinct from no clause.

use std::path::Path;

use fsqlite_core::connection::Connection;

const SETUP: &[&str] = &[
    "CREATE TABLE t(a, b, c)",
    "INSERT INTO t VALUES (1, 'x', 1.5), (2, 'y', NULL), (3, 'x', 2.5), (4, 'y', 4.0), \
     (5, 'x', NULL), (6, 'z', 0.5)",
    "CREATE TABLE j(a)",
    "INSERT INTO j VALUES (1), (2)",
    "CREATE TABLE g(a, b)",
    "INSERT INTO g VALUES (1, 'p'), (2, 'q'), (3, 'r'), (4, 's'), (5, 'p'), (6, 'q'), (7, 'u')",
];

const QUERIES: &[&str] = &[
    // Ties numbered in the inner stage's order.
    "SELECT a, row_number() OVER (ORDER BY b), sum(a) OVER (ORDER BY c) FROM t ORDER BY a",
    "SELECT a, sum(a) OVER (ORDER BY b ROWS 1 PRECEDING), max(a) OVER (ORDER BY c DESC) FROM t \
     ORDER BY a",
    // Rows in the first window's order, ties in the inner stage's, also as
    // the tiebreak of an outer ORDER BY.
    "SELECT a, sum(a) OVER (PARTITION BY b), sum(a) OVER (ORDER BY c) FROM t ORDER BY b",
    "SELECT a, sum(a) OVER (PARTITION BY b), count(*) OVER (ORDER BY c) FROM t",
    "SELECT a, row_number() OVER (ORDER BY b), row_number() OVER (ORDER BY c), \
     row_number() OVER (ORDER BY b DESC) FROM t",
    "SELECT a, row_number() OVER (ORDER BY b), \
     group_concat(a) OVER (ORDER BY c ROWS UNBOUNDED PRECEDING), \
     row_number() OVER (ORDER BY b) FROM t",
    // The innermost stage's error first.
    "SELECT sum(abs(-9223372036854775807 - a)) OVER (ORDER BY b), \
     sum(json('y2')) OVER (ORDER BY c) FROM t",
    // JSON subtypes: the same stage keeps them, another drops them.
    "SELECT sum(a) OVER (ORDER BY a), json_array(json_group_array(a) OVER (ORDER BY a ASC)) \
     FROM j",
    "SELECT sum(a) OVER (ORDER BY a), \
     json_array(json_group_array(a) OVER (ORDER BY a NULLS FIRST)) FROM j",
    "SELECT row_number() OVER (ORDER BY a), json_array(json_group_array(a) OVER (ORDER BY a)) \
     FROM j",
    "SELECT row_number() OVER (ORDER BY a), \
     json_array(json_group_array(a) OVER (ORDER BY a ROWS UNBOUNDED PRECEDING)) FROM j",
    "SELECT count(*) OVER (), json_array(json_group_array(a) OVER \
     (RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)) FROM j",
    // Grouped window SELECTs.
    "SELECT b, row_number() OVER (ORDER BY max(a) DESC) FROM g GROUP BY b",
    "SELECT b, row_number() OVER (ORDER BY count(*)), sum(max(a)) OVER (ORDER BY min(a) % 2) \
     FROM g GROUP BY b",
    "SELECT b, count(*) OVER (ORDER BY b), \
     json_array(json_group_array(b) OVER (ORDER BY b ASC)) FROM g GROUP BY b",
    "SELECT b, max(a), sum(count(*)) OVER (ORDER BY max(a) % 3) FROM g GROUP BY b \
     ORDER BY count(*)",
    // A SELECT without FROM.
    "SELECT row_number() OVER (), json_array(json_group_array(1) OVER ())",
    // Imposed frames equal to written ones share the stage.
    "SELECT ntile(2) OVER (ORDER BY a), json_array(json_group_array(a) OVER \
     (ORDER BY a ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)) FROM j",
    "SELECT cume_dist() OVER (ORDER BY a), json_array(json_group_array(a) OVER \
     (ORDER BY a GROUPS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)) FROM j",
    "SELECT lag(a) OVER (ORDER BY a), \
     json_array(json_group_array(a) OVER (ORDER BY a ROWS UNBOUNDED PRECEDING)) FROM j",
    "SELECT percent_rank() OVER (ORDER BY a), json_array(json_group_array(a) OVER \
     (ORDER BY a GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)) FROM j",
    // Controls.
    "SELECT a, row_number() OVER (ORDER BY b) FROM t ORDER BY a",
    "SELECT sum(a) OVER (ORDER BY a), json_array(json_group_array(a) OVER (ORDER BY a)) FROM j",
    "SELECT sum(a) OVER (ORDER BY a DESC), json_array(json_group_array(a) OVER (ORDER BY a)) \
     FROM j",
    "SELECT b, count(*) OVER (ORDER BY b) FROM g GROUP BY b",
    "SELECT a, sum(a) OVER (ORDER BY b), count(*) OVER (ORDER BY b) FROM t",
    "SELECT json_array(json_group_array(1) OVER ()), count(*) OVER ()",
    "SELECT sum(a) OVER (ORDER BY a ROWS 1 PRECEDING), json_array(json_group_array(a) OVER \
     (ORDER BY a ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)) FROM j",
    "SELECT a, ntile(2) OVER (ORDER BY b), \
     sum(a) OVER (ORDER BY b ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM t",
    "SELECT sum(a) OVER (ORDER BY a ROWS UNBOUNDED PRECEDING EXCLUDE NO OTHERS), \
     json_array(json_group_array(a) OVER (ORDER BY a ROWS UNBOUNDED PRECEDING)) FROM j",
];

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(v) => v.to_string(),
        rusqlite::types::ValueRef::Real(v) => v.to_string(),
        rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
        rusqlite::types::ValueRef::Blob(v) => format!("blob{v:?}"),
    }
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = conn.prepare(sql).and_then(|mut statement| {
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let values: Vec<String> = (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect();
            out.push(values.join("|"));
        }
        Ok(out)
    });
    match result {
        Ok(rows) => format!("ok [{}]", rows.join(", ")),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error {message}"),
        Err(other) => format!("error {other}"),
    }
}

fn fsqlite_value(value: &fsqlite_types::SqliteValue) -> String {
    match value {
        fsqlite_types::SqliteValue::Null => "NULL".to_owned(),
        fsqlite_types::SqliteValue::Text(v) => v.to_string(),
        fsqlite_types::SqliteValue::Float(v) => v.to_string(),
        fsqlite_types::SqliteValue::Blob(v) => format!("blob{:?}", &**v),
        other => other.to_string(),
    }
}

async fn fsqlite_run(conn: &Connection, sql: &str, prepared: bool) -> String {
    let result = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    match result {
        Ok(rows) => format!(
            "ok [{}]",
            rows.iter()
                .map(|row| row
                    .values()
                    .iter()
                    .map(fsqlite_value)
                    .collect::<Vec<_>>()
                    .join("|"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Err(error) => format!("error {error}"),
    }
}

/// The stock result of every query, on a connection opened at `path`
/// (memory when `None`).
fn stock_results(path: Option<&Path>) -> Vec<String> {
    let conn = path.map_or_else(rusqlite::Connection::open_in_memory, |path| {
        rusqlite::Connection::open(path)
    });
    let conn = conn.unwrap();
    for sql in SETUP {
        conn.execute(sql, []).unwrap();
    }
    QUERIES.iter().map(|sql| stock_run(&conn, sql)).collect()
}

async fn fsqlite_results(path: Option<&Path>, prepared: bool) -> Vec<String> {
    let conn = Connection::open(path.map_or(":memory:", |path| path.to_str().unwrap()))
        .await
        .unwrap();
    for sql in SETUP {
        conn.execute(sql).await.unwrap();
    }
    let mut out = Vec::with_capacity(QUERIES.len());
    for sql in QUERIES {
        out.push(fsqlite_run(&conn, sql, prepared).await);
    }
    out
}

#[test]
fn window_functions_run_in_stock_stages_with_stock_ties_order_and_subtypes() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let stock_memory = stock_results(None);
        // The premises: the stock results these shapes are about, so a pass
        // is not two engines agreeing on something else.
        assert_eq!(
            stock_memory[0], "ok [1|2|14, 2|4|7, 3|3|17, 4|5|21, 5|1|7, 6|6|13]",
            "stock premise: row_number's ties follow the inner stage's ORDER BY c"
        );
        assert_eq!(
            stock_memory[6], "error malformed JSON",
            "stock premise: the innermost stage fails first"
        );
        assert_eq!(
            stock_memory[9], r#"ok [1|["[1]"], 2|["[1,2]"]]"#,
            "stock premise: row_number's imposed ROWS frame puts it in another stage"
        );
        assert_eq!(
            stock_memory[12], "ok [u|1, q|2, p|3, s|4, r|5]",
            "stock premise: grouped rows come out in the window's order"
        );
        assert_eq!(
            stock_memory[17], "ok [1|[[1,2]], 2|[[2]]]",
            "stock premise: ntile's imposed frame equals the written one"
        );

        let mut failures = Vec::new();
        for file in [false, true] {
            let stock = if file {
                stock_results(Some(&dir.path().join("stock.db")))
            } else {
                stock_memory.clone()
            };
            for prepared in [false, true] {
                let db = dir.path().join(format!("fs_{prepared}.db"));
                let fsqlite = fsqlite_results(file.then_some(db.as_path()), prepared).await;
                for ((sql, stock), fsqlite) in QUERIES.iter().zip(&stock).zip(&fsqlite) {
                    if stock != fsqlite {
                        failures.push(format!(
                            "file={file} prepared={prepared} `{sql}`\n  stock:   {stock}\n  \
                             fsqlite: {fsqlite}"
                        ));
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
