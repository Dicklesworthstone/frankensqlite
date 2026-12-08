#![recursion_limit = "512"]

//! bd-g2cjb: stock names an unaliased result column that is a bare column
//! reference by the column it binds to once names are resolved: the source's
//! declared spelling (`SELECT A, d FROM t(a, [D])` is headed `a|D`), and for a
//! rowid alias the table's INTEGER PRIMARY KEY column, else `rowid`. That
//! holds for the result header (sqlite3GenerateColumnNames), RETURNING, a
//! view's columns and a `CREATE TABLE ... AS` table's columns
//! (sqlite3ColumnsFromExprList after resolution). A FROM subquery's or CTE's
//! own columns are named before resolution, so they keep the spelling
//! written there, and an outer reference to one takes that spelling. fsqlite
//! named every column by the spelling written in the outer query. An outer
//! query binds a view's columns by those resolved names (`CREATE VIEW w AS
//! SELECT rowid FROM t2` has a column `id` and no `rowid`), and PRAGMA
//! table_info types a rowid alias column as the INTEGER key.
//!
//! Each statement is prepared on fsqlite and on rusqlite's bundled SQLite and
//! the result column names compared; queries also compare rows, and the
//! stored schema text of the CREATE TABLE AS tables is compared.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &[&str] = &[
    "CREATE TABLE t(a INT, [D] REAL)",
    "INSERT INTO t VALUES (1, 2.5)",
    "CREATE TABLE t2(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO t2 VALUES (7, 'q')",
    "CREATE TABLE t3(v)",
    "INSERT INTO t3 VALUES ('r')",
    "CREATE VIEW v AS SELECT a AS U, d FROM t",
    "CREATE VIEW w AS SELECT rowid FROM t2",
    "CREATE TABLE c4 AS SELECT A, d, rowid FROM t",
    "CREATE TABLE c5 AS SELECT rowid, oid FROM t2",
    "CREATE TABLE c6 AS SELECT * FROM v",
    // COLLATE and likely() are looked through (sqlite3ExprSkipCollateAndLikely);
    // a FROM subquery's column keeps its written spelling.
    "CREATE TABLE c7 AS SELECT A COLLATE NOCASE, +d, (A), T.D FROM t",
    "CREATE TABLE c8 AS SELECT a FROM (SELECT A FROM t)",
    "CREATE TABLE c9 AS SELECT x.ROWID, Id FROM t2 AS x",
    "CREATE TABLE ca AS SELECT likely(A), unlikely(D), likelihood(A, 0.5) FROM t",
    "CREATE VIEW v2 AS SELECT A COLLATE NOCASE, (D), likely(A) FROM t",
    // A view's columns are named after resolution, so the outer query binds
    // them by those names (and its PRAGMA table_info types a rowid alias).
    "CREATE TABLE t4(k integer primary key, n int)",
    "INSERT INTO t4 VALUES (3, 4)",
    "CREATE VIEW w3 AS SELECT t2.rowid, t2.oid AS k FROM t2",
    "CREATE VIEW w4 AS SELECT rowid FROM t3",
    "CREATE VIEW w5 AS SELECT rowid, id FROM t2",
    "CREATE VIEW w7 AS SELECT x.rowid FROM t2 AS x",
    "CREATE VIEW w8 AS SELECT rowid FROM t2 UNION SELECT 8",
    "CREATE VIEW w10 AS SELECT w3.id FROM w3",
    "CREATE VIEW w12 AS SELECT rowid, oid AS o, _rowid_ COLLATE nocase, t4.rowid FROM t4",
    "CREATE VIEW w14 AS SELECT x.oid FROM t4 AS x, t3",
    "CREATE TEMP VIEW tw AS SELECT rowid FROM t2",
    // Bodies whose subquery or CTE is named on the way to the view's columns:
    // read in one statement, each keeps its own names.
    "CREATE VIEW s1 AS SELECT * FROM (SELECT a, d FROM t)",
    "CREATE VIEW s2 AS SELECT * FROM (SELECT id, v FROM t2)",
    "CREATE VIEW s3 AS WITH q AS (SELECT k, n FROM t4) SELECT * FROM q",
    "CREATE VIEW dup AS SELECT a, A, D FROM t",
    // An attached database's views name their columns on its own connection.
    "ATTACH ':memory:' AS aux",
    "CREATE TABLE aux.at(k INTEGER PRIMARY KEY, n)",
    "INSERT INTO aux.at VALUES (3, 4)",
    "CREATE VIEW aux.av AS SELECT oid FROM at",
    "CREATE VIEW aux.av2 AS SELECT av.K FROM av",
];

/// Queries: result column names and rows must match stock.
const QUERIES: &[&str] = &[
    "SELECT A, d, T.A, t.d, main.T.D FROM t",
    "SELECT rowid, _rowid_, oid, ROWID, Id FROM t2",
    "SELECT rowid, OID, _ROWID_ FROM t3",
    "SELECT t2.ROWID, x.OID FROM t2 JOIN t3 AS x ON 1",
    "SELECT x FROM (SELECT a AS X FROM t)",
    "SELECT a FROM (SELECT A FROM t)",
    "SELECT a FROM (SELECT A FROM t LIMIT 5)",
    "SELECT * FROM (SELECT rowid FROM t2)",
    "SELECT * FROM (SELECT ROWID, V FROM t3 LIMIT 9)",
    "SELECT u, D FROM v",
    "SELECT * FROM v",
    "SELECT * FROM w",
    "SELECT ID FROM w",
    "WITH c(P) AS (SELECT a FROM t) SELECT p FROM c",
    "WITH c AS (SELECT a AS Q FROM t) SELECT q FROM c",
    "SELECT A FROM t GROUP BY A",
    "SELECT (A), ((d)) FROM t",
    "SELECT A FROM t UNION SELECT d FROM t",
    "SELECT y.A FROM t AS y",
    "SELECT ID FROM t2 AS x JOIN t AS y ON 1",
    "SELECT max(A), A, +A, A COLLATE NOCASE, A AS Aliased FROM t",
    "SELECT likely(A), unlikely(D) FROM t",
    "SELECT * FROM c4",
    "SELECT * FROM c5",
    "SELECT * FROM c6",
    "SELECT * FROM c8",
    "SELECT * FROM v2",
    "SELECT name FROM pragma_table_info('v')",
    "SELECT name FROM pragma_table_info('w')",
    "SELECT name FROM pragma_table_info('v2')",
    "SELECT name, sql FROM sqlite_master WHERE name LIKE 'c_' ORDER BY name",
    "SELECT w.Id FROM w",
    "SELECT * FROM w WHERE id = 7",
    "SELECT ID, k FROM w3",
    "SELECT rowid FROM w4",
    "SELECT * FROM w5",
    "SELECT id FROM w5",
    "SELECT id FROM w7",
    "SELECT id FROM w8",
    "SELECT * FROM w10",
    "SELECT * FROM w12",
    "SELECT k FROM w14",
    "SELECT ID FROM tw",
    // Stock refuses these: w's only column is `id`.
    "SELECT rowid FROM w",
    "SELECT w.rowid FROM w",
    "SELECT name, type FROM pragma_table_info('w')",
    "SELECT name, type FROM pragma_table_info('w4')",
    "SELECT name, type FROM pragma_table_info('w5')",
    "SELECT name, type FROM pragma_table_info('w12')",
    "SELECT name, type FROM pragma_table_info('w14')",
    "SELECT * FROM s1, s2",
    "SELECT * FROM s2, s1",
    "SELECT * FROM s3, s2, s1",
    "SELECT s2.*, s1.* FROM s1, s2",
    "SELECT V, k FROM s2, s3",
    "SELECT * FROM dup",
    "SELECT \"a:1\", A FROM dup",
    "SELECT main.w.id FROM w",
    "SELECT temp.tw.ID FROM tw",
    "SELECT aux.av.k FROM aux.av",
    "SELECT * FROM aux.av2",
    "SELECT K, Id FROM aux.av2, w",
];

/// DML with RETURNING: only the prepared result column names are compared.
const RETURNING: &[&str] = &[
    "UPDATE t SET a = a RETURNING A, D, rowid",
    "INSERT INTO t2(v) VALUES ('z') RETURNING ROWID, ID, V",
    "DELETE FROM t3 WHERE 0 RETURNING OID, V, _ROWID_",
    "UPDATE t SET a = a FROM t3 RETURNING T.A, D, T.ROWID, A COLLATE NOCASE, likely(A)",
];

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

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(m))
        | rusqlite::Error::SqlInputError { msg: m, .. } => m,
        other => other.to_string(),
    }
}

async fn frank_names(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    Ok(conn
        .prepare(sql)
        .await
        .map_err(|e| e.to_string())?
        .column_names()
        .clone())
}

fn stock_names(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let st = conn.prepare(sql).map_err(stock_message)?;
    Ok(st.column_names().map(str::to_owned).collect())
}

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect())
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut st = conn.prepare(sql).map_err(stock_message)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_message)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_message)
}

#[test]
fn result_columns_take_the_declared_name_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in SETUP {
            f.execute(sql).await.unwrap();
            r.execute(sql, []).unwrap();
        }

        // The premises: stock renames, so a comparison that passes is not
        // stock echoing the written spelling back.
        assert_eq!(
            stock_names(&r, QUERIES[0]).unwrap(),
            ["a", "D", "a", "D", "D"],
            "stock premise: declared spelling"
        );
        assert_eq!(
            stock_names(&r, QUERIES[1]).unwrap(),
            ["id", "id", "id", "id", "id"],
            "stock premise: a rowid alias is the INTEGER PRIMARY KEY"
        );
        assert_eq!(
            stock_names(&r, QUERIES[5]).unwrap(),
            ["A"],
            "stock premise: a subquery's own column keeps its written spelling"
        );
        assert_eq!(
            stock_rows(&r, "SELECT id FROM w5").unwrap(),
            [["int:7"]],
            "stock premise: a view's rowid alias column binds as `id`"
        );
        assert_eq!(
            stock_rows(&r, "SELECT rowid FROM w").unwrap_err(),
            "no such column: rowid",
            "stock premise: the view exposes no rowid"
        );
        assert_eq!(
            stock_rows(&r, "SELECT type FROM pragma_table_info('w4')").unwrap(),
            [["text:INTEGER"]],
            "stock premise: a view's rowid alias column is typed INTEGER"
        );

        let mut diffs = Vec::new();
        for sql in QUERIES {
            let fr = (frank_names(&f, sql).await, frank_rows(&f, sql).await);
            let rr = (stock_names(&r, sql), stock_rows(&r, sql));
            if fr != rr {
                diffs.push(format!("  `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"));
            }
        }
        for sql in RETURNING {
            let fr = frank_names(&f, sql).await;
            let rr = stock_names(&r, sql);
            if fr != rr {
                diffs.push(format!(
                    "  [returning] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
                ));
            }
        }
        assert!(
            diffs.is_empty(),
            "{} result-column-name divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Each view names two qualified columns of the one before, so naming the
/// last by walking each source again per column would double at every level.
#[test]
fn a_deep_chain_of_views_names_its_columns_like_stock() {
    asupersync::test_utils::run_test(|| async {
        const DEPTH: usize = 60;
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let mut setup = vec![
            "CREATE TABLE n0(a INT, [D] REAL)".to_owned(),
            "INSERT INTO n0 VALUES (1, 2.5)".to_owned(),
        ];
        for level in 1..=DEPTH {
            let below = level - 1;
            setup.push(format!(
                "CREATE VIEW n{level} AS SELECT n{below}.A, n{below}.d FROM n{below}"
            ));
        }
        for sql in &setup {
            f.execute(sql).await.unwrap();
            r.execute(sql, []).unwrap();
        }
        let sql = format!("SELECT A, d, n{DEPTH}.* FROM n{DEPTH}");
        let stock = (stock_names(&r, &sql), stock_rows(&r, &sql));
        assert_eq!(
            stock.0.as_deref().unwrap(),
            ["a", "D", "a", "D"],
            "stock premise: the declared names reach the last view"
        );
        assert_eq!(
            (frank_names(&f, &sql).await, frank_rows(&f, &sql).await),
            stock
        );
    });
}
