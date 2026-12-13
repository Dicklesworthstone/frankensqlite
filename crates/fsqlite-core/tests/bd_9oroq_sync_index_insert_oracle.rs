//! bd-9oroq keeper: a plain `IdxInsert` into a B-tree index runs without
//! waiting when the b-tree can put the key into a resident leaf with room.
//! Every index those inserts build must be the index stock SQLite 3.54.1
//! builds from the same statements, and stock's `PRAGMA integrity_check` must
//! pass on our file.
//!
//! Specifically kills:
//! 1. A sync insert that lands a key in the wrong slot or leaf: committed
//!    leaves touched for the first time, leaves the transaction already
//!    staged, keys that spill, and leaves with freeblocks left by deletes all
//!    take inserts out of key order.
//! 2. A sync insert whose page write escapes the statement or savepoint
//!    journal: `ROLLBACK TO`, `ROLLBACK`, and a multi-row INSERT aborted by a
//!    later row's UNIQUE conflict must leave no index entry behind.
//! 3. A sync insert that skips the bookkeeping of the interpreter's arm: an
//!    `OR IGNORE` conflict on a UNIQUE index created after the plain ones must
//!    remove the plain entries already inserted for the row (the pending
//!    index entries), and one on a UNIQUE index created before them must skip
//!    the plain inserts that follow.
//! 4. A first-touch page write that bypasses MVCC page locks: two concurrent
//!    writers inserting into one index must still end with every row and a
//!    consistent index.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SCHEMA: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT, c TEXT); \
     CREATE INDEX t_a ON t(a); \
     CREATE INDEX t_bc ON t(b, c); \
     CREATE UNIQUE INDEX t_c ON t(c); \
     CREATE TABLE u(id INTEGER PRIMARY KEY, k TEXT, a INT); \
     CREATE UNIQUE INDEX u_k ON u(k); \
     CREATE INDEX u_a ON u(a);";

const INSERT_T: &str = "INSERT INTO t(id, a, b, c) VALUES (?1, ?2, ?3, ?4)";

/// One row of `t`: the key of `t_a` repeats, and every 97th `b` is long
/// enough that its `t_bc` key spills to an overflow page.
fn t_row(id: i64) -> (i64, i64, String, String) {
    let a = (id * 7_919) % 1_000 - 500;
    let b = if id % 97 == 0 {
        format!("b{id}-{}", "x".repeat(3_000))
    } else {
        format!("b{:05}", (id * 31) % 2_500)
    };
    (id, a, b, format!("c{id}"))
}

enum Op {
    Sql(String),
    /// Rows inserted through one prepared `INSERT_T`.
    InsertT(Vec<i64>),
}

/// Ids `lo..=hi` in an order that scatters `a` (a step coprime with the
/// range's length).
fn scattered(lo: i64, hi: i64) -> Vec<i64> {
    let n = hi - lo + 1;
    let step = (1..n).rev().find(|step| gcd(*step, n) == 1 && *step > n / 3).unwrap_or(1);
    (0..n).map(|i| lo + (i * step + 3) % n).collect()
}

fn gcd(a: i64, b: i64) -> i64 {
    if b == 0 { a } else { gcd(b, a % b) }
}

fn script(begin: &str) -> Vec<Op> {
    let sql = |s: &str| Op::Sql(s.to_owned());
    vec![
        // Committed part, then a transaction touching its leaves first.
        sql(begin),
        Op::InsertT(scattered(1, 2_500)),
        sql("COMMIT"),
        sql(begin),
        Op::InsertT(scattered(2_501, 5_000)),
        sql("COMMIT"),
        // A savepoint rolled back over sync inserts, then released.
        sql(begin),
        sql("SAVEPOINT s1"),
        Op::InsertT(scattered(5_001, 5_400)),
        sql("ROLLBACK TO s1"),
        Op::InsertT(scattered(5_401, 5_700)),
        sql("RELEASE s1"),
        sql("COMMIT"),
        // A whole transaction rolled back.
        sql(begin),
        Op::InsertT(scattered(6_001, 6_200)),
        sql("ROLLBACK"),
        // A multi-row INSERT whose last row conflicts on t_c after its t_a and
        // t_bc entries went in: the statement leaves nothing, in autocommit
        // and inside a transaction.
        sql(
            "INSERT INTO t(id, a, b, c) VALUES (7001, 1, 'ab1', 'c7001'), \
             (7002, 2, 'ab2', 'c7002'), (7003, 3, 'ab3', 'c5')",
        ),
        sql(begin),
        sql(
            "INSERT INTO t(id, a, b, c) VALUES (7011, 4, 'ab4', 'c7011'), \
             (7012, 5, 'ab5', 'c7')",
        ),
        Op::InsertT(vec![7_021, 7_022]),
        sql("COMMIT"),
        // OR IGNORE on t: t_c comes after t_a and t_bc.
        sql(
            "INSERT OR IGNORE INTO t(id, a, b, c) VALUES (7101, 11, 'ig1', 'c10'), \
             (7102, 12, 'ig2', 'c7102'), (7103, 13, 'ig3', 'c11')",
        ),
        // OR REPLACE on t.
        sql("INSERT OR REPLACE INTO t(id, a, b, c) VALUES (7201, 14, 'rep', 'c20')"),
        // u: u_k comes before u_a.
        sql(
            "INSERT INTO u(id, k, a) WITH RECURSIVE g(v) AS (SELECT 1 UNION ALL \
             SELECT v + 1 FROM g WHERE v < 1500) SELECT v, 'k' || (v * 37 % 1500), v * 13 % 400 FROM g",
        ),
        sql(
            "INSERT OR IGNORE INTO u(id, k, a) VALUES (2001, 'k5', 1), (2002, 'knew', 2), \
             (2003, 'k6', 3)",
        ),
        // UPDATE moving t_a keys, DELETE leaving freeblocks, then inserts
        // into those leaves.
        sql("UPDATE t SET a = a + 1000 WHERE id % 5 = 0"),
        sql("DELETE FROM t WHERE id % 7 = 0"),
        sql(begin),
        Op::InsertT(scattered(8_001, 8_600)),
        sql("COMMIT"),
    ]
}

const DIGESTS: [&str; 6] = [
    "SELECT count(*), sum(id), sum(a), sum(length(b)), sum(length(c)) FROM t",
    "SELECT count(*), sum(a), sum(id) FROM t INDEXED BY t_a WHERE a >= -100000",
    "SELECT count(*), sum(length(b)), sum(id) FROM t INDEXED BY t_bc WHERE b >= ''",
    "SELECT sum((SELECT count(*) FROM t AS y WHERE y.a = x.a)) FROM t AS x",
    "SELECT count(*), sum(id), sum(a) FROM u INDEXED BY u_a WHERE a >= 0",
    "SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY a, id)",
];

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        other => format!("{other:?}"),
    }
}

fn params(id: i64) -> [SqliteValue; 4] {
    let (id, a, b, c) = t_row(id);
    [
        SqliteValue::Integer(id),
        SqliteValue::Integer(a),
        SqliteValue::Text(b.as_str().into()),
        SqliteValue::Text(c.as_str().into()),
    ]
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
    rows.iter()
        .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            (0..columns)
                .map(|i| {
                    Ok(match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                        rusqlite::types::ValueRef::Text(text) => {
                            String::from_utf8_lossy(text).into_owned()
                        }
                        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                        other => format!("{other:?}"),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
                .map(|values| values.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
        .join(";")
}

fn stock_digests(conn: &rusqlite::Connection) -> Vec<String> {
    let mut out: Vec<String> = DIGESTS.iter().map(|d| stock_rows(conn, d)).collect();
    out.push(stock_rows(conn, "PRAGMA integrity_check"));
    out
}

async fn run_ours(path: &str, begin: &str) -> Vec<String> {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute_batch(SCHEMA).await.expect("schema");
    let mut outcomes = String::new();
    for op in script(begin) {
        match op {
            Op::Sql(sql) => match conn.execute(&sql).await {
                Ok(_) => outcomes.push('o'),
                Err(err) => {
                    let msg = err.to_string();
                    assert!(msg.contains("UNIQUE"), "unexpected error on `{sql}`: {msg}");
                    outcomes.push('e');
                }
            },
            Op::InsertT(ids) => {
                let statement = conn.prepare(INSERT_T).await.expect("prepare");
                for id in ids {
                    match statement.execute_with_params(&params(id)).await {
                        Ok(_) => outcomes.push('o'),
                        Err(err) => panic!("insert {id}: {err}"),
                    }
                }
            }
        }
    }
    let mut out = vec![outcomes];
    for digest in DIGESTS {
        out.push(ours_rows(&conn, digest).await);
    }
    out.push(ours_rows(&conn, "PRAGMA integrity_check").await);
    conn.close().await.expect("close");
    out
}

fn run_stock(path: &str, begin: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("open");
    stock_rows(&conn, "PRAGMA journal_mode=WAL");
    conn.execute_batch(SCHEMA).expect("schema");
    let mut outcomes = String::new();
    for op in script(begin) {
        match op {
            Op::Sql(sql) => {
                let ok = conn.execute_batch(&sql).is_ok();
                outcomes.push(if ok { 'o' } else { 'e' });
            }
            Op::InsertT(ids) => {
                let mut statement = conn.prepare(INSERT_T).expect("prepare");
                for id in ids {
                    let (id, a, b, c) = t_row(id);
                    statement
                        .execute(rusqlite::params![id, a, b, c])
                        .unwrap_or_else(|e| panic!("stock insert {id}: {e}"));
                    outcomes.push('o');
                }
            }
        }
    }
    let mut out = vec![outcomes];
    out.extend(stock_digests(&conn));
    out
}

fn first_difference(ours: &[String], stock: &[String]) -> Option<String> {
    let at = ours.iter().zip(stock).position(|(a, b)| a != b)?;
    Some(format!(
        "line {at} differs\n  frank={}\n  stock={}",
        ours[at].chars().take(300).collect::<String>(),
        stock[at].chars().take(300).collect::<String>()
    ))
}

#[test]
fn bd_9oroq_index_inserts_match_stock_and_pass_its_integrity_check() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut diffs = Vec::new();
        for (variant, begin) in [("concurrent", "BEGIN"), ("immediate", "BEGIN IMMEDIATE")] {
            let ours_path = dir.path().join(format!("ours_{variant}.db"));
            let ours_path = ours_path.to_str().expect("utf-8 path");
            let stock_path = dir.path().join(format!("stock_{variant}.db"));
            let ours = run_ours(ours_path, begin).await;
            let stock = run_stock(stock_path.to_str().expect("utf-8 path"), begin);
            // Non-vacuity: the script's two refused statements are the
            // UNIQUE conflicts it was written to raise.
            assert_eq!(stock[0].matches('e').count(), 2, "{variant}");
            assert_eq!(stock.last().map(String::as_str), Some("ok"), "{variant}");
            if let Some(diff) = first_difference(&ours, &stock) {
                diffs.push(format!("{variant}: {diff}"));
            }
            let reader = rusqlite::Connection::open(ours_path).expect("stock opens ours");
            if let Some(diff) = first_difference(&stock_digests(&reader), &stock[1..]) {
                diffs.push(format!("{variant}, stock reading ours: {diff}"));
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    });
}

#[test]
fn bd_9oroq_concurrent_writers_into_one_index_keep_every_row() {
    // Two writers alternate prepared inserts into one index in overlapping
    // key ranges, so they reach the same leaves; a writer whose commit or
    // insert is refused retries its whole transaction. Every row survives
    // and stock finds the index consistent.
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("concurrent.db");
        let path = path.to_str().expect("utf-8 path");
        let setup = Connection::open(path).await.expect("open");
        setup.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        setup.execute_batch(SCHEMA).await.expect("schema");
        let statement = setup.prepare(INSERT_T).await.expect("prepare");
        setup.execute("BEGIN").await.expect("begin");
        for id in scattered(1, 2_000) {
            statement.execute_with_params(&params(id)).await.expect("seed");
        }
        setup.execute("COMMIT").await.expect("commit");
        drop(statement);
        setup.close().await.expect("close");

        let writers = vec![
            Connection::open(path).await.expect("open"),
            Connection::open(path).await.expect("open"),
        ];
        // One thread drives both writers, so a writer waiting on the other's
        // page lock waits out its whole busy timeout.
        for writer in &writers {
            writer.execute("PRAGMA busy_timeout=20").await.expect("busy_timeout");
        }
        let batches: Vec<Vec<i64>> = (0..8)
            .map(|batch| scattered(3_001 + batch * 100, 3_100 + batch * 100))
            .collect();
        let mut retries = 0_usize;
        for pair in batches.chunks(2) {
            let mut pending: Vec<(usize, &Vec<i64>)> = pair.iter().enumerate().collect();
            while !pending.is_empty() {
                assert!(retries < 200, "writers keep refusing each other");
                for (writer, _) in &pending {
                    writers[*writer].execute("BEGIN").await.expect("begin");
                }
                let mut failed = vec![false; pending.len()];
                let longest = pending.iter().map(|(_, ids)| ids.len()).max().unwrap_or(0);
                for step in 0..longest {
                    for (slot, (writer, ids)) in pending.iter().enumerate() {
                        if failed[slot] {
                            continue;
                        }
                        if let Some(id) = ids.get(step) {
                            failed[slot] = writers[*writer]
                                .execute_with_params(INSERT_T, &params(*id))
                                .await
                                .is_err();
                            // A refused statement leaves its transaction open
                            // and its page locks held, as in stock: give them
                            // up now, or the other writer waits on them.
                            if failed[slot] {
                                let _ = writers[*writer].execute("ROLLBACK").await;
                            }
                        }
                    }
                }
                let mut next = Vec::new();
                for (slot, (writer, ids)) in pending.iter().enumerate() {
                    let committed =
                        !failed[slot] && writers[*writer].execute("COMMIT").await.is_ok();
                    if !committed {
                        if !failed[slot] {
                            let _ = writers[*writer].execute("ROLLBACK").await;
                        }
                        retries += 1;
                        next.push((*writer, *ids));
                    }
                }
                pending = next;
            }
        }
        for writer in writers {
            writer.close().await.expect("close");
        }

        let reader = rusqlite::Connection::open(path).expect("stock opens ours");
        assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "ok");
        let expected_ids: i64 = (1..=2_000).sum::<i64>() + (3_001..=3_800).sum::<i64>();
        assert_eq!(
            stock_rows(
                &reader,
                "SELECT count(*), sum(id) FROM t INDEXED BY t_a WHERE a >= -100000"
            ),
            format!("2800|{expected_ids}")
        );
    });
}
