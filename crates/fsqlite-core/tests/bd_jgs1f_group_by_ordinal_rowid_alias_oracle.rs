//! bd-jgs1f: on a table with an INTEGER PRIMARY KEY, a GROUP BY term that
//! reaches a rowid alias through a result-column ordinal or alias
//! (`SELECT oid FROM t2 GROUP BY 1`, `SELECT oid AS z ... GROUP BY z`) failed
//! with "internal error: column not found: oid". The grouped scan maps a
//! rowid alias to the key column before it substitutes ordinals and aliases,
//! so a substituted result expression kept the alias. Stock groups by the
//! key. A written `GROUP BY rowid`, an unaliased key column, a table without
//! an INTEGER PRIMARY KEY and a join already worked, and stay controls; so
//! does `SELECT v AS oid ... GROUP BY oid`, where the table's rowid alias wins
//! over the result alias, as in stock.
//!
//! Every query runs on fsqlite and on rusqlite's bundled SQLite, in memory
//! and on a file, ad hoc and prepared, and the rows must match.

use std::path::Path;

use fsqlite_core::connection::Connection;

const SETUP: &[&str] = &[
    "CREATE TABLE t2(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO t2 VALUES (7, 'q'), (9, 'q'), (10, 'r')",
    "CREATE TABLE t3(v)",
    "INSERT INTO t3 VALUES ('r'), ('s')",
];

const QUERIES: &[&str] = &[
    "SELECT oid FROM t2 GROUP BY 1",
    "SELECT rowid, count(*) FROM t2 GROUP BY 1",
    "SELECT _rowid_ FROM t2 GROUP BY 1",
    "SELECT t2.oid FROM t2 GROUP BY 1",
    "SELECT oid AS z FROM t2 GROUP BY z",
    "SELECT oid FROM t2 GROUP BY 1 HAVING count(*) > 0",
    "SELECT oid, count(*) FROM t2 GROUP BY 1 ORDER BY 1 DESC",
    "SELECT oid AS k, count(*) FROM t2 GROUP BY k HAVING k > 7",
    "SELECT oid, count(*) FROM t2 WHERE oid > 0 GROUP BY 1",
    "SELECT oid FROM t2 GROUP BY 1 LIMIT 1",
    "SELECT _rowid_ % 2, count(*) FROM t2 GROUP BY 1",
    // Controls.
    "SELECT v AS oid, count(*) FROM t2 GROUP BY oid",
    "SELECT count(*) FROM t2 GROUP BY rowid",
    "SELECT id FROM t2 GROUP BY 1",
    "SELECT rowid FROM t3 GROUP BY 1",
    "SELECT t2.oid, count(*) FROM t2 JOIN t3 GROUP BY 1",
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

/// The stock rows of every query, on a connection opened at `path` (memory
/// when `None`).
fn stock_rows(path: Option<&Path>) -> Vec<String> {
    let conn = path.map_or_else(rusqlite::Connection::open_in_memory, |path| {
        rusqlite::Connection::open(path)
    });
    let conn = conn.unwrap();
    for sql in SETUP {
        conn.execute(sql, []).unwrap();
    }
    QUERIES.iter().map(|sql| stock_run(&conn, sql)).collect()
}

async fn fsqlite_rows(path: Option<&Path>, prepared: bool) -> Vec<String> {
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
fn group_by_ordinal_or_alias_naming_a_rowid_alias_groups_by_the_key_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let stock_memory = stock_rows(None);
        // The premise: stock groups by the key, so a pass is not two engines
        // agreeing on an error.
        assert_eq!(stock_memory[0], "ok [7, 9, 10]", "stock premise");
        assert_eq!(stock_memory[7], "ok [9|1, 10|1]", "stock premise");
        assert_eq!(
            stock_memory[11], "ok [q|1, q|1, r|1]",
            "stock premise: the rowid alias wins over the result alias"
        );

        let mut failures = Vec::new();
        for file in [false, true] {
            let stock = if file {
                stock_rows(Some(&dir.path().join("stock.db")))
            } else {
                stock_memory.clone()
            };
            for prepared in [false, true] {
                let db = dir.path().join(format!("fs_{prepared}.db"));
                let fsqlite = fsqlite_rows(file.then_some(db.as_path()), prepared).await;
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
