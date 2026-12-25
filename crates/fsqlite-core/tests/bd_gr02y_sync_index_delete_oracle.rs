//! bd-gr02y keeper: a plain `IdxDelete` runs without waiting when every page
//! its probe reads is resident and the entry sits in a leaf with others after
//! it, and a table row is deleted without waiting from a leaf whose pointers
//! no longer descend. Every table and index those deletes leave must be the
//! one stock SQLite 3.54.1 leaves after the same statements, every DELETE
//! must report stock's change count, and stock's `PRAGMA integrity_check`
//! must pass on our file.
//!
//! Specifically kills:
//! 1. A sync delete that removes the wrong entry or leaves one behind:
//!    prepared deletes by rowid and by an indexed column, with reinserts in
//!    between (which leave leaves out of pointer order), over committed
//!    leaves touched first and leaves already staged, with keys that spill
//!    (those decline) and a NOCASE index whose equal keys differ in case, and
//!    probes for rows that are not there.
//! 2. A sync delete whose page write escapes the statement or savepoint
//!    journal: `ROLLBACK TO`, `ROLLBACK`, and a multi-row DELETE that a
//!    foreign key refuses after its first rows went must leave every entry.
//! 3. A sync delete that skips the interpreter arm's bookkeeping: the change
//!    count of a WITHOUT ROWID delete (P5 bit 0 on its `IdxDelete`), and the
//!    rows an `UPDATE` moves before later deletes.
//! 4. A first-touch page write that bypasses MVCC page locks: two writers
//!    deleting and reinserting rows of one table must end with every row
//!    they put back and a consistent index.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SCHEMA: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT, c TEXT); \
     CREATE INDEX t_a ON t(a); \
     CREATE INDEX t_bc ON t(b, c); \
     CREATE UNIQUE INDEX t_c ON t(c); \
     CREATE INDEX t_bn ON t(b COLLATE NOCASE); \
     CREATE TABLE w(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID; \
     CREATE INDEX w_v ON w(v); \
     CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, k TEXT); \
     CREATE INDEX p_a ON p(a); \
     CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id)); \
     CREATE INDEX c_pid ON c(pid);";

const LOAD: &str = "INSERT INTO w(k, v) WITH RECURSIVE g(x) AS (SELECT 1 UNION ALL \
     SELECT x + 1 FROM g WHERE x < 1500) SELECT 'w' || (x * 37 % 1500), x * 13 % 400 FROM g; \
     INSERT INTO p(id, a, k) WITH RECURSIVE g(x) AS (SELECT 1 UNION ALL \
     SELECT x + 1 FROM g WHERE x < 400) SELECT x, x * 7 % 50, 'p' || x FROM g; \
     INSERT INTO c(id, pid) SELECT id, id * 3 FROM p WHERE id <= 100;";

const INSERT_T: &str = "INSERT INTO t(id, a, b, c) VALUES (?1, ?2, ?3, ?4)";
const DELETE_T_ID: &str = "DELETE FROM t WHERE id = ?1";
const DELETE_T_A: &str = "DELETE FROM t WHERE a = ?1";
const DELETE_W_K: &str = "DELETE FROM w WHERE k = ?1";

/// One row of `t`: the key of `t_a` repeats about three times in 3,000 rows,
/// every 97th `b` is long enough that its `t_bc` and `t_bn` keys spill to
/// overflow pages, and the rows `id` and `id + 2500` have the same `b`, two
/// times in three with its first letter in another case.
fn t_row(id: i64) -> (i64, i64, String, String) {
    let a = (id * 7_919) % 1_000 - 500;
    let b = if id % 97 == 0 {
        format!("B{id}-{}", "x".repeat(3_000))
    } else {
        let first = if id % 3 == 0 { 'B' } else { 'b' };
        format!("{first}{:05}", (id * 31) % 2_500)
    };
    (id, a, b, format!("c{id}"))
}

enum Op {
    Sql(String),
    /// Rows inserted through one prepared `INSERT_T`.
    InsertT(Vec<i64>),
    /// Each id deleted through one prepared `DELETE_T_ID`, and put back
    /// through one prepared `INSERT_T` when `reinsert` (the fk_delete shape).
    DeleteT { ids: Vec<i64>, reinsert: bool },
    /// Each value deleted through one prepared `DELETE_T_A`.
    DeleteA(Vec<i64>),
    /// Each key deleted through one prepared `DELETE_W_K`.
    DeleteW(Vec<String>),
}

/// Ids `lo..=hi` in an order that scatters them (a step coprime with the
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
        sql(begin),
        Op::InsertT(scattered(1, 3_000)),
        sql("COMMIT"),
        // Delete and put back, then delete for good (absent ids included),
        // over committed leaves and then staged ones.
        sql(begin),
        Op::DeleteT { ids: scattered(1, 600), reinsert: true },
        Op::DeleteT { ids: scattered(601, 1_200), reinsert: false },
        Op::DeleteT { ids: scattered(601, 640), reinsert: false },
        Op::DeleteT { ids: scattered(5_001, 5_020), reinsert: false },
        sql("COMMIT"),
        // A savepoint rolled back over sync deletes, then released.
        sql(begin),
        sql("SAVEPOINT s1"),
        Op::DeleteT { ids: scattered(1_201, 1_500), reinsert: false },
        sql("ROLLBACK TO s1"),
        Op::DeleteT { ids: scattered(1_501, 1_600), reinsert: true },
        Op::DeleteT { ids: scattered(1_601, 1_700), reinsert: false },
        sql("RELEASE s1"),
        sql("COMMIT"),
        // A whole transaction rolled back.
        sql(begin),
        Op::DeleteT { ids: scattered(1_701, 1_900), reinsert: false },
        sql("ROLLBACK"),
        // Multi-row deletes through t_a, in autocommit and in a transaction.
        Op::DeleteA((-500..-460).collect()),
        sql(begin),
        Op::DeleteA((-100..0).collect()),
        sql("COMMIT"),
        // WITHOUT ROWID deletes, present and absent keys.
        sql(begin),
        Op::DeleteW((0..300).map(|x| format!("w{}", x * 5)).collect()),
        Op::DeleteW(vec!["wnone".to_owned(), "w".to_owned()]),
        sql("COMMIT"),
        // A multi-row DELETE a foreign key refuses after its first rows went,
        // then the same rows minus the referenced ones.
        sql("DELETE FROM p WHERE a >= 20"),
        sql("DELETE FROM p WHERE a >= 20 AND id NOT IN (SELECT pid FROM c)"),
        // An UPDATE moving t_a keys, then deletes and reinserts over them.
        sql("UPDATE t SET a = a + 1000 WHERE id % 5 = 0"),
        sql(begin),
        Op::DeleteT {
            ids: scattered(2_001, 2_600),
            reinsert: true,
        },
        Op::DeleteA((500..560).collect()),
        sql("COMMIT"),
        // An UPDATE and a REPLACE whose new `t_bn` key equals the old one but
        // for its case, then deletes over the replaced entries.
        sql("UPDATE t SET b = upper(b) WHERE id % 7 = 0"),
        sql("INSERT OR REPLACE INTO t SELECT id, a, lower(b), c FROM t WHERE id % 11 = 0"),
        sql(begin),
        Op::DeleteT {
            ids: scattered(2_601, 2_800),
            reinsert: false,
        },
        sql("COMMIT"),
    ]
}

const DIGESTS: [&str; 11] = [
    "SELECT count(*), sum(id), sum(a), sum(length(b)), sum(length(c)) FROM t",
    "SELECT count(*), sum(a), sum(id) FROM t INDEXED BY t_a WHERE a >= -100000",
    "SELECT count(*), sum(length(b)), sum(id) FROM t INDEXED BY t_bc WHERE b >= ''",
    "SELECT count(*), sum(id) FROM t INDEXED BY t_c WHERE c >= ''",
    "SELECT count(*), sum(id) FROM t INDEXED BY t_bn WHERE b >= ''",
    "SELECT count(*), sum(unicode(b)), sum(length(b)) FROM (SELECT b FROM t INDEXED BY t_bn ORDER BY b COLLATE NOCASE)",
    "SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY b COLLATE NOCASE, id)",
    "SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY a, id)",
    "SELECT count(*), sum(v), group_concat(k) FROM (SELECT k, v FROM w INDEXED BY w_v WHERE v >= 0 ORDER BY v, k)",
    "SELECT count(*), sum(id), sum(a) FROM p INDEXED BY p_a WHERE a >= 0",
    "SELECT count(*), sum(pid) FROM c",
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

/// The change count of each prepared statement execution, as `n,`.
fn record(outcomes: &mut String, changes: usize) {
    outcomes.push_str(&changes.to_string());
    outcomes.push(',');
}

async fn run_ours(path: &str, begin: &str) -> Vec<String> {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute("PRAGMA foreign_keys=ON").await.expect("fk");
    conn.execute_batch(SCHEMA).await.expect("schema");
    conn.execute_batch(LOAD).await.expect("load");
    let mut outcomes = String::new();
    for op in script(begin) {
        match op {
            Op::Sql(sql) => match conn.execute(&sql).await {
                Ok(_) => outcomes.push('o'),
                Err(err) => {
                    let msg = err.to_string();
                    assert!(msg.contains("FOREIGN KEY"), "unexpected error on `{sql}`: {msg}");
                    outcomes.push('e');
                }
            },
            Op::InsertT(ids) => {
                let insert = conn.prepare(INSERT_T).await.expect("prepare");
                for id in ids {
                    let changes = insert
                        .execute_with_params(&params(id))
                        .await
                        .unwrap_or_else(|e| panic!("insert {id}: {e}"));
                    record(&mut outcomes, changes);
                }
            }
            Op::DeleteT { ids, reinsert } => {
                let delete = conn.prepare(DELETE_T_ID).await.expect("prepare");
                let insert = conn.prepare(INSERT_T).await.expect("prepare");
                for id in ids {
                    let changes = delete
                        .execute_with_params(&[SqliteValue::Integer(id)])
                        .await
                        .unwrap_or_else(|e| panic!("delete {id}: {e}"));
                    record(&mut outcomes, changes);
                    if reinsert {
                        let changes = insert
                            .execute_with_params(&params(id))
                            .await
                            .unwrap_or_else(|e| panic!("reinsert {id}: {e}"));
                        record(&mut outcomes, changes);
                    }
                }
            }
            Op::DeleteA(values) => {
                let delete = conn.prepare(DELETE_T_A).await.expect("prepare");
                for a in values {
                    let changes = delete
                        .execute_with_params(&[SqliteValue::Integer(a)])
                        .await
                        .unwrap_or_else(|e| panic!("delete a {a}: {e}"));
                    record(&mut outcomes, changes);
                }
            }
            Op::DeleteW(keys) => {
                let delete = conn.prepare(DELETE_W_K).await.expect("prepare");
                for k in keys {
                    let changes = delete
                        .execute_with_params(&[SqliteValue::Text(k.as_str().into())])
                        .await
                        .unwrap_or_else(|e| panic!("delete w {k}: {e}"));
                    record(&mut outcomes, changes);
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
    conn.execute_batch("PRAGMA foreign_keys=ON").expect("fk");
    conn.execute_batch(SCHEMA).expect("schema");
    conn.execute_batch(LOAD).expect("load");
    let mut outcomes = String::new();
    for op in script(begin) {
        match op {
            Op::Sql(sql) => {
                let ok = conn.execute_batch(&sql).is_ok();
                outcomes.push(if ok { 'o' } else { 'e' });
            }
            Op::InsertT(ids) => {
                let mut insert = conn.prepare(INSERT_T).expect("prepare");
                for id in ids {
                    let (id, a, b, c) = t_row(id);
                    let changes = insert
                        .execute(rusqlite::params![id, a, b, c])
                        .unwrap_or_else(|e| panic!("stock insert {id}: {e}"));
                    record(&mut outcomes, changes);
                }
            }
            Op::DeleteT { ids, reinsert } => {
                let mut delete = conn.prepare(DELETE_T_ID).expect("prepare");
                let mut insert = conn.prepare(INSERT_T).expect("prepare");
                for id in ids {
                    let changes = delete
                        .execute([id])
                        .unwrap_or_else(|e| panic!("stock delete {id}: {e}"));
                    record(&mut outcomes, changes);
                    if reinsert {
                        let (id, a, b, c) = t_row(id);
                        let changes = insert
                            .execute(rusqlite::params![id, a, b, c])
                            .unwrap_or_else(|e| panic!("stock reinsert {id}: {e}"));
                        record(&mut outcomes, changes);
                    }
                }
            }
            Op::DeleteA(values) => {
                let mut delete = conn.prepare(DELETE_T_A).expect("prepare");
                for a in values {
                    let changes = delete
                        .execute([a])
                        .unwrap_or_else(|e| panic!("stock delete a {a}: {e}"));
                    record(&mut outcomes, changes);
                }
            }
            Op::DeleteW(keys) => {
                let mut delete = conn.prepare(DELETE_W_K).expect("prepare");
                for k in keys {
                    let changes = delete
                        .execute([&k])
                        .unwrap_or_else(|e| panic!("stock delete w {k}: {e}"));
                    record(&mut outcomes, changes);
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
    let (ours_line, stock_line) = (&ours[at], &stock[at]);
    let from = ours_line
        .chars()
        .zip(stock_line.chars())
        .position(|(a, b)| a != b)
        .unwrap_or(0)
        .saturating_sub(40);
    Some(format!(
        "line {at} differs from char {from}\n  frank={}\n  stock={}",
        ours_line.chars().skip(from).take(300).collect::<String>(),
        stock_line.chars().skip(from).take(300).collect::<String>()
    ))
}

#[test]
fn bd_gr02y_deletes_match_stock_and_pass_its_integrity_check() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut diffs = Vec::new();
        for (variant, begin) in [("concurrent", "BEGIN"), ("immediate", "BEGIN IMMEDIATE")] {
            let ours_path = dir.path().join(format!("ours_{variant}.db"));
            let ours_path = ours_path.to_str().expect("utf-8 path");
            let stock_path = dir.path().join(format!("stock_{variant}.db"));
            let ours = run_ours(ours_path, begin).await;
            let stock = run_stock(stock_path.to_str().expect("utf-8 path"), begin);
            // Non-vacuity: the one refused statement is the foreign-key
            // conflict the script raises; deletes found rows and missed some.
            assert_eq!(stock[0].matches('e').count(), 1, "{variant}");
            assert!(stock[0].contains(",0,") && stock[0].contains(",1,"), "{variant}");
            assert!(stock[0].contains(",3,") || stock[0].contains(",4,"), "{variant}");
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
fn bd_gr02y_concurrent_writers_deleting_from_one_index_keep_every_row() {
    // Two writers alternate prepared delete-and-reinsert pairs over
    // interleaved ids, so they reach the same leaves; a writer whose
    // statement or commit is refused rolls back and retries its whole
    // transaction. Every row is back at the end and stock finds the indexes
    // consistent.
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("concurrent.db");
        let path = path.to_str().expect("utf-8 path");
        let setup = Connection::open(path).await.expect("open");
        setup.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        setup.execute_batch(SCHEMA).await.expect("schema");
        let insert = setup.prepare(INSERT_T).await.expect("prepare");
        setup.execute("BEGIN").await.expect("begin");
        for id in scattered(1, 2_000) {
            insert.execute_with_params(&params(id)).await.expect("seed");
        }
        setup.execute("COMMIT").await.expect("commit");
        drop(insert);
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
        // In each pair of batches writer 0 takes the even ids of a range and
        // writer 1 the odd ones.
        let batches: Vec<Vec<i64>> = (0..8)
            .map(|batch| {
                let range = batch / 2;
                scattered(1 + range * 200, 200 + range * 200)
                    .into_iter()
                    .filter(|id| id % 2 == batch % 2)
                    .collect()
            })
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
                            let conn = &writers[*writer];
                            failed[slot] = conn
                                .execute_with_params(DELETE_T_ID, &[SqliteValue::Integer(*id)])
                                .await
                                .is_err()
                                || conn.execute_with_params(INSERT_T, &params(*id)).await.is_err();
                            // A refused statement leaves its transaction open
                            // and its page locks held, as in stock: give them
                            // up now, or the other writer waits on them.
                            if failed[slot] {
                                let _ = conn.execute("ROLLBACK").await;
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
        // Non-vacuity: the writers did meet on shared leaves.
        assert!(retries > 0, "the writers never conflicted");

        let reader = rusqlite::Connection::open(path).expect("stock opens ours");
        assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "ok");
        let expected_ids: i64 = (1..=2_000).sum();
        assert_eq!(
            stock_rows(
                &reader,
                "SELECT count(*), sum(id) FROM t INDEXED BY t_a WHERE a >= -100000"
            ),
            format!("2000|{expected_ids}")
        );
        assert_eq!(
            stock_rows(&reader, "SELECT count(*), sum(id) FROM t INDEXED BY t_c WHERE c >= ''"),
            format!("2000|{expected_ids}")
        );
    });
}
