//! bd-57stw: with several indexes whose equality prefix is the whole WHERE,
//! stock seeks the one its planner ranks first: a fully pinned UNIQUE index
//! (`whereShortCut`), else the lowest loop cost, which puts an index holding
//! every column the statement reads ahead of one that needs table lookups,
//! then the smaller estimated index row on the LogEst scale, then the newest
//! index. The scan order follows the index, and max()/min() keep the first of
//! values their collation finds equal, so with NOCASE ties
//! `SELECT MAX(c), MIN(c) FROM t WHERE a = 0` answers 'k30', 'k00' in stock
//! (covering idx_ac, ties in rowid order) and answered 'K30', 'K00' here
//! (fsqlite took idx_ab, the first index on `a`, where the upper-case rows
//! sort first by `b`).
//!
//! `nocase_ties_and_index_choice_like_stock` compares each statement's rows
//! (or error) with rusqlite's bundled SQLite 3.54.1, ad hoc and prepared, and
//! each EXPLAIN QUERY PLAN detail ad hoc (fsqlite refuses a prepared EXPLAIN),
//! in memory and file-backed, each statement both as the first statement of a
//! fresh connection and after the others on one connection. Three schemas:
//! - `t`: covering beats narrower (MIN/MAX of `c` read idx_ac), and for
//!   count(*) three equally narrow indexes tie, so the newest (idx_ad) wins;
//! - `t2`: (a, c) is narrower than (a, b, c) but both cost the same on stock's
//!   LogEst scale, so the newer (a, b, c) wins, and a "narrowest first" rule
//!   would answer 'k30', 'k00' where stock answers 'K30', 'K00';
//! - `t3`: a UNIQUE index the WHERE pins completely wins even though another
//!   index covers the statement.
//!
//! Controls: group a = 2 of `t`, where both index orders put the same row
//! first, and the lone MAX(c) / MIN(c), which seek an end of idx_ac in both
//! engines.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, w TEXT, x REAL, \
                     c TEXT COLLATE NOCASE, d INTEGER, e INTEGER); \
                     CREATE INDEX idx_ab ON t(a, b); CREATE INDEX idx_aw ON t(a, w); \
                     CREATE INDEX idx_ax ON t(a, x); CREATE INDEX idx_ac ON t(a, c); \
                     CREATE INDEX idx_ad ON t(a, d DESC); CREATE INDEX idx_e ON t(e); \
                     INSERT INTO t VALUES \
                     (1, 0, 5, 'w1', 1.5, 'k30', 1, 0), (2, 0, 1, 'w2', 2.5, 'K30', 2, 0), \
                     (3, 0, 4, 'w3', 3.5, 'k00', 3, 0), (4, 0, 2, 'w4', 4.5, 'K00', 4, 0), \
                     (5, 0, 3, 'w5', 5.5, 'k10', 5, 0), \
                     (11, 1, 5, 'w1', 1.5, 'k31', 1, 1), (12, 1, 1, 'w2', 2.5, 'K31', 2, 1), \
                     (13, 1, 4, 'w3', 3.5, 'k01', 3, 1), (14, 1, 2, 'w4', 4.5, 'K01', 4, 1), \
                     (15, 1, 3, 'w5', 5.5, 'k11', 5, 1), \
                     (21, 2, 1, 'w1', 1.5, 'K32', 1, 2), (22, 2, 5, 'w2', 2.5, 'k32', 2, 2), \
                     (23, 2, 2, 'w3', 3.5, 'K02', 3, 2), (24, 2, 4, 'w4', 4.5, 'k02', 4, 2), \
                     (25, 2, NULL, 'w5', 5.5, 'k12', 5, 2); \
                     CREATE TABLE t2 (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, \
                     c TEXT COLLATE NOCASE, d VARCHAR(24)); \
                     CREATE INDEX i2_ac ON t2(a, c); CREATE INDEX i2_abc ON t2(a, b, c); \
                     INSERT INTO t2 VALUES (1, 0, 2, 'k30', 1), (2, 0, 1, 'K30', 2), \
                     (3, 0, 3, 'k00', 3), (4, 0, 1, 'K00', 4), (5, 1, 9, 'q', 5); \
                     CREATE TABLE t3 (id INTEGER PRIMARY KEY, a INTEGER, c TEXT COLLATE NOCASE); \
                     CREATE UNIQUE INDEX u3 ON t3(a); CREATE INDEX i3_ac ON t3(a, c); \
                     INSERT INTO t3 VALUES (1, 0, 'k'), (2, 1, 'K');";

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

/// An EXPLAIN QUERY PLAN answer reduced to its detail column (the last).
fn plan_details(rows: Rows) -> Rows {
    rows.map(|rows| {
        rows.into_iter()
            .map(|row| row.last().cloned().into_iter().collect())
            .collect()
    })
}

const CASES: &[&str] = &[
    // The bead's shape in every group, both orders, beside count(*).
    "SELECT MAX(c), MIN(c) FROM t WHERE a = 0",
    "SELECT MAX(c), MIN(c) FROM t WHERE a = 1",
    "SELECT MIN(c), MAX(c) FROM t WHERE a = 0",
    "SELECT MAX(c), count(*) FROM t WHERE a = 1",
    // The aggregate's scan order itself.
    "SELECT group_concat(c) FROM t WHERE a = 1",
    // A LogEst-scale width tie: the newer, wider index wins.
    "SELECT MAX(c), MIN(c) FROM t2 WHERE a = 0",
    "SELECT group_concat(c) FROM t2 WHERE a = 0",
    "SELECT count(*), MAX(c) FROM t2 WHERE a = 1",
    // A fully pinned UNIQUE index.
    "SELECT MAX(c), MIN(c), count(*) FROM t3 WHERE a = 0",
    // Controls: both index orders agree; the lone min/max seek.
    "SELECT MAX(c), MIN(c) FROM t WHERE a = 2",
    "SELECT MAX(c) FROM t WHERE a = 0",
    "SELECT MIN(c) FROM t WHERE a = 1",
];

const PLANS: &[&str] = &[
    "EXPLAIN QUERY PLAN SELECT MAX(c), MIN(c) FROM t WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT count(*) FROM t WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT MAX(c) FROM t WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT MAX(c), MIN(c) FROM t2 WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT count(*) FROM t2 WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT MAX(c), MIN(c) FROM t3 WHERE a = 0",
    "EXPLAIN QUERY PLAN SELECT count(*) FROM t3 WHERE a = 0",
];

async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
    tag: usize,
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

/// The statements and the ways each one runs: a query ad hoc and prepared, an
/// EXPLAIN QUERY PLAN ad hoc (its detail column compared).
fn runs() -> Vec<(&'static str, bool, bool)> {
    CASES
        .iter()
        .flat_map(|sql| [(*sql, false, false), (*sql, true, false)])
        .chain(PLANS.iter().map(|sql| (*sql, false, true)))
        .collect()
}

async fn compare(
    f: &Connection,
    r: &rusqlite::Connection,
    sql: &str,
    prepared: bool,
    plan: bool,
) -> Option<String> {
    let (mut actual, mut stock) = (fq(f, sql, prepared).await, rq(r, sql));
    if plan {
        (actual, stock) = (plan_details(actual), plan_details(stock));
    }
    (actual != stock).then(|| {
        format!("prepared={prepared} {sql}: fsqlite={actual:?}, stock={stock:?}")
    })
}

#[test]
fn nocase_ties_and_index_choice_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        let runs = runs();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            // Each statement as the first one of a fresh connection.
            for (tag, (sql, prepared, plan)) in runs.iter().enumerate() {
                let (f, r) = open_pair(&dir, file_backed, tag).await;
                if let Some(diff) = compare(&f, &r, sql, *prepared, *plan).await {
                    diffs.push(format!("file={file_backed} first {diff}"));
                }
                f.close().await.unwrap();
            }
            // Every statement after the others on one connection.
            let (f, r) = open_pair(&dir, file_backed, 1000).await;
            for (sql, prepared, plan) in &runs {
                if let Some(diff) = compare(&f, &r, sql, *prepared, *plan).await {
                    diffs.push(format!("file={file_backed} warm {diff}"));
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
