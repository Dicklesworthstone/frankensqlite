//! bd-gbdir: when GROUP BY and ORDER BY have the same number of terms, SQLite
//! gives each GROUP BY term the direction of the ORDER BY term in its place,
//! whatever the terms (sqlite3CopySortOrder in select.c). A GROUP BY formed by
//! a sorter then emits its groups in those directions, and the ORDER BY sort
//! keeps that order among the rows it ties: `SELECT ord FROM item GROUP BY ord
//! ORDER BY count(*) > 0 DESC` lists the three tied groups 3, 2, 1. fsqlite
//! formed every group ascending, so each such tie came out the other way, and
//! a LIMIT kept other groups (the top 8 of 600 groups of equal count: stock
//! 599..592, fsqlite 0..7).
//!
//! `ties_follow_the_directions_stock_groups_in` compares each statement with
//! rusqlite's bundled SQLite (rows in order, or the error message), in memory
//! and file-backed, ad hoc and prepared: one table and joins, two keys in one
//! direction and in mixed ones, HAVING, WHERE, LIMIT and OFFSET, a subquery in
//! the ORDER BY, an expression key, a COLLATE the column lacks, NULL keys,
//! DISTINCT, which keeps the groups in the order they are formed in.
//! Negative cases, where the groups stay forward in stock: an index, a unique
//! column, the rowid or a WITHOUT ROWID key delivers the key (also an index
//! column a WHERE pins the columns before), the ORDER BY has another number of
//! terms, every term is ASC. `stock_pins` holds stock's answers for
//! one statement of each kind, so the comparison cannot pass by both sides
//! changing.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE item(id INTEGER PRIMARY KEY, ord INTEGER, prod INTEGER, qty INTEGER); \
     INSERT INTO item VALUES (1,1,1,10),(2,1,3,1),(3,2,1,2),(4,2,2,4),(5,2,4,3),(6,2,9,1),(7,3,1,1); \
     CREATE TABLE tag(prod INTEGER, t TEXT); \
     INSERT INTO tag VALUES (1,'a'),(1,'b'),(2,'c'); \
     CREATE TABLE w(k INTEGER, v INTEGER); \
     CREATE INDEX w_k ON w(k); \
     INSERT INTO w SELECT ord, qty FROM item; \
     CREATE TABLE z(z INTEGER, a INTEGER, q INTEGER); \
     CREATE INDEX z_za ON z(z, a); \
     INSERT INTO z VALUES (1, 1, 5), (1, 2, 5), (1, 3, 5); \
     CREATE TABLE u(a TEXT UNIQUE, b INTEGER); \
     INSERT INTO u VALUES ('p', 1), ('q', 2), ('r', 3); \
     CREATE TABLE wr(x INTEGER PRIMARY KEY, y INTEGER) WITHOUT ROWID; \
     INSERT INTO wr VALUES (1, 1), (2, 1), (3, 1); \
     CREATE TABLE cn(n TEXT COLLATE NOCASE, v INTEGER); \
     CREATE INDEX cn_n ON cn(n); \
     INSERT INTO cn VALUES ('a', 1), ('b', 1), ('c', 1); \
     CREATE TABLE nk(g INTEGER, v INTEGER); \
     INSERT INTO nk VALUES (NULL, 1), (1, 1), (2, 1), (NULL, 2); \
     CREATE TABLE ei(a INTEGER, b INTEGER); \
     CREATE INDEX ei_x ON ei(a + 1); \
     INSERT INTO ei VALUES (1, 1), (1, 2), (1, 3); \
     CREATE TABLE big(id INTEGER PRIMARY KEY, x INTEGER); \
     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
     INSERT INTO big SELECT i, (i * 7919) % 600 FROM n;";

/// Stock forms these groups with a sorter in the ORDER BY's directions.
const SORTED_CASES: &[&str] = &[
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC",
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC LIMIT 2",
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC LIMIT 2 OFFSET 1",
    "SELECT ord, prod FROM item GROUP BY ord, prod ORDER BY count(*) DESC, sum(qty) > 0 DESC",
    "SELECT ord, prod FROM item GROUP BY ord, prod ORDER BY count(*) DESC, sum(qty) > 0",
    "SELECT ord, prod FROM item GROUP BY ord, prod ORDER BY count(*), sum(qty) > 0 DESC",
    "SELECT ord FROM item GROUP BY ord HAVING count(*) > 0 ORDER BY 1 = 1 DESC",
    "SELECT ord FROM item WHERE qty > 0 GROUP BY ord ORDER BY count(*) > 0 DESC",
    "SELECT ord FROM item GROUP BY ord \
     ORDER BY max((SELECT count(*) FROM tag WHERE tag.prod = item.prod)) >= 0 DESC",
    "SELECT ord FROM item GROUP BY ord ORDER BY prod > 0 DESC",
    "SELECT prod AS p FROM item GROUP BY prod ORDER BY count(*) > 0 DESC",
    "SELECT qty % 2 AS g FROM item GROUP BY qty % 2 ORDER BY count(*) > 0 DESC",
    "SELECT ord, sum(qty) FROM item GROUP BY ord ORDER BY sum(qty) > 0 DESC",
    // An index that holds the key second, with nothing to pin the first.
    "SELECT a FROM z GROUP BY a ORDER BY count(*) DESC",
    // A COLLATE the column and its index lack.
    "SELECT k FROM w GROUP BY k COLLATE NOCASE ORDER BY count(*) > 0 DESC",
    "SELECT n FROM cn GROUP BY n COLLATE BINARY ORDER BY count(*) DESC",
    // NULL keys come last under DESC.
    "SELECT g FROM nk GROUP BY g ORDER BY count(*) > 0 DESC",
    // An expression index delivers only its expression.
    "SELECT b FROM ei GROUP BY b ORDER BY count(*) DESC",
    "SELECT x FROM big GROUP BY x ORDER BY count(*) DESC LIMIT 8",
    "SELECT x, count(*) FROM big GROUP BY x ORDER BY count(*) DESC LIMIT 5 OFFSET 300",
    // Joins.
    "SELECT item.ord FROM item JOIN w ON w.k = item.ord GROUP BY item.ord \
     ORDER BY count(*) > 0 DESC",
    "SELECT tag.t FROM item JOIN tag ON tag.prod = item.prod GROUP BY tag.t \
     ORDER BY count(*) > 0 DESC",
    "SELECT i.ord, t.t FROM item AS i JOIN tag AS t ON t.prod = i.prod GROUP BY i.ord, t.t \
     ORDER BY count(*) DESC, 1 = 1",
    // DISTINCT.
    "SELECT DISTINCT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC",
    "SELECT DISTINCT ord, count(*) > 0 FROM item GROUP BY ord ORDER BY 2 DESC",
    "SELECT DISTINCT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC LIMIT 1 OFFSET 1",
    "SELECT DISTINCT tag.t FROM item JOIN tag ON tag.prod = item.prod GROUP BY tag.t \
     ORDER BY count(*) > 0 DESC",
];

/// Negative cases: the groups stay forward in stock.
const FORWARD_CASES: &[&str] = &[
    "SELECT k FROM w GROUP BY k ORDER BY count(*) > 0 DESC",
    "SELECT k FROM w WHERE k > 0 GROUP BY k ORDER BY sum(v) > 0 DESC",
    "SELECT id FROM item GROUP BY id ORDER BY count(*) DESC",
    "SELECT a FROM u GROUP BY a ORDER BY count(*) DESC",
    "SELECT x FROM wr GROUP BY x ORDER BY count(*) DESC",
    "SELECT a FROM z WHERE z = 1 GROUP BY a ORDER BY count(*) DESC",
    "SELECT n FROM cn GROUP BY n ORDER BY count(*) DESC",
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC, ord > 0 DESC",
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC, ord",
    "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0",
    "SELECT g FROM nk GROUP BY g ORDER BY count(*) > 0",
    "SELECT DISTINCT k FROM w GROUP BY k ORDER BY count(*) > 0 DESC",
    "SELECT DISTINCT ord FROM item ORDER BY ord > 0 DESC",
    "SELECT x FROM big GROUP BY x ORDER BY count(*) LIMIT 8",
    "SELECT ord FROM item GROUP BY ord ORDER BY ord DESC",
];

/// Stock's answers, one statement of each kind (rows joined by `;`).
const STOCK_PINS: &[(&str, &str)] = &[
    (
        "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC",
        "int:3;int:2;int:1",
    ),
    (
        "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC LIMIT 2",
        "int:3;int:2",
    ),
    (
        "SELECT ord, prod FROM item GROUP BY ord, prod ORDER BY count(*) DESC, sum(qty) > 0",
        "int:3,int:1;int:2,int:1;int:2,int:2;int:2,int:4;int:2,int:9;int:1,int:1;int:1,int:3",
    ),
    (
        "SELECT g FROM nk GROUP BY g ORDER BY count(*) > 0 DESC",
        "int:2;int:1;NULL",
    ),
    (
        "SELECT x FROM big GROUP BY x ORDER BY count(*) DESC LIMIT 8",
        "int:599;int:598;int:597;int:596;int:595;int:594;int:593;int:592",
    ),
    (
        "SELECT item.ord FROM item JOIN w ON w.k = item.ord GROUP BY item.ord \
         ORDER BY count(*) > 0 DESC",
        "int:3;int:2;int:1",
    ),
    (
        "SELECT DISTINCT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC",
        "int:3;int:2;int:1",
    ),
    (
        "SELECT k FROM w GROUP BY k ORDER BY count(*) > 0 DESC",
        "int:1;int:2;int:3",
    ),
    (
        "SELECT id FROM item GROUP BY id ORDER BY count(*) DESC LIMIT 3",
        "int:1;int:2;int:3",
    ),
    (
        "SELECT ord FROM item GROUP BY ord ORDER BY count(*) > 0 DESC, ord > 0 DESC",
        "int:1;int:2;int:3",
    ),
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

fn joined(rows: &Rows) -> String {
    match rows {
        Ok(rows) => rows
            .iter()
            .map(|row| row.join(","))
            .collect::<Vec<_>>()
            .join(";"),
        Err(error) => format!("error: {error}"),
    }
}

async fn divergences(cases: &[&str]) -> Vec<String> {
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
        for sql in cases {
            let stock = rq(&r, sql);
            for prepared in [false, true] {
                let actual = fq(&f, sql, prepared).await;
                if actual != stock {
                    diffs.push(format!(
                        "file={file_backed} prepared={prepared} {sql}:\n  fsqlite {}\n  stock   {}",
                        joined(&actual),
                        joined(&stock)
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    diffs
}

#[test]
fn stock_pins() {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    r.execute_batch(SETUP).unwrap();
    for (sql, expected) in STOCK_PINS {
        assert_eq!(joined(&rq(&r, sql)), *expected, "{sql}");
    }
}

#[test]
fn ties_follow_the_directions_stock_groups_in() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = divergences(SORTED_CASES).await;
        diffs.extend(divergences(FORWARD_CASES).await);
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
