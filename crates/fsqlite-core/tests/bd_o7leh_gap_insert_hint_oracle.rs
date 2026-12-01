//! bd-o7leh keeper: prepared single-row INSERTs by explicit rowid BELOW a
//! table's maximum key land where stock SQLite puts them, also when the
//! direct insert lane reuses the leaf its previous insert landed on instead of
//! seeking from the root.
//!
//! Each engine runs the identical script on its own WAL file through one
//! prepared `INSERT [OR IGNORE | OR REPLACE] INTO t(id, v) VALUES (?1, ?2)`
//! per conflict action. The table starts with three runs of ids (1..=1000,
//! 3001..=4000, 6001..=7000); the transactions then fill the gaps: in order
//! (the leaf fills and splits many times), alternating between two regions
//! of one gap (consecutive keys land on different leaves once it splits),
//! with a duplicate key inside the reused leaf's range (ABORT, IGNORE and
//! REPLACE), an overflow payload, a ROLLBACK and a ROLLBACK TO between runs,
//! interleaved blocks of eight and a permutation. The script runs once under
//! `BEGIN` (concurrent mode, the default) and once under `BEGIN IMMEDIATE`.
//!
//! Every statement's outcome, a scan digest, a rowid-seek digest over every
//! possible key, the full scan order of the ids and `PRAGMA integrity_check`
//! must equal stock's, and stock's own `integrity_check` of the file this
//! engine wrote must answer `ok`.
//!
//! Fails an implementation that puts a key on the reused leaf without proving
//! that the key lies strictly between two keys of that leaf (a key above the
//! leaf's last key or below its first can belong to a neighbour leaf; stock's
//! integrity check reports the row out of order and the seek digest misses
//! it), and one that carries the reused leaf across a ROLLBACK, a ROLLBACK TO
//! or a COMMIT.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const PAD: &str = "abcdefghijklmnopqrstuvwxyzabcdefghijklmnopqrstuvwxyz";

#[derive(Clone, Copy)]
enum Conflict {
    Abort,
    Ignore,
    Replace,
}

enum Op {
    Sql(String),
    Insert(Conflict, i64, String),
}

fn row(tag: &str, id: i64) -> String {
    format!("{tag}-{id}-{PAD}")
}

fn ins(ops: &mut Vec<Op>, tag: &str, ids: impl IntoIterator<Item = i64>) {
    for id in ids {
        ops.push(Op::Insert(Conflict::Abort, id, row(tag, id)));
    }
}

fn sql(ops: &mut Vec<Op>, text: &str) {
    ops.push(Op::Sql(text.to_owned()));
}

/// The script after `CREATE TABLE`, with `begin` opening every transaction.
fn script(begin: &str) -> Vec<Op> {
    let mut ops = Vec::new();
    sql(&mut ops, "BEGIN");
    ins(
        &mut ops,
        "b",
        (1..=1000).chain(3001..=4000).chain(6001..=7000),
    );
    sql(&mut ops, "COMMIT");

    // In order below the maximum: the leaf the gap starts on fills and splits.
    sql(&mut ops, begin);
    ins(&mut ops, "a", 1001..=1600);
    sql(&mut ops, "COMMIT");

    // Two regions of one gap, alternating: once the gap's leaf splits, each
    // key lands on a different leaf from the one before it, above its last
    // key or below its first.
    sql(&mut ops, begin);
    for i in 0..700 {
        ins(&mut ops, "x", [1601 + i]);
        ins(&mut ops, "y", [2301 + i]);
    }
    sql(&mut ops, "COMMIT");

    // A duplicate inside the reused leaf's range under each conflict action,
    // then an overflow payload inside it.
    sql(&mut ops, begin);
    ins(&mut ops, "c", 4001..=4100);
    ops.push(Op::Insert(Conflict::Abort, 4050, row("dup", 4050)));
    ops.push(Op::Insert(Conflict::Ignore, 4060, row("ign", 4060)));
    ops.push(Op::Insert(Conflict::Replace, 4070, row("rep", 4070)));
    ins(&mut ops, "c", 4101..=4200);
    ops.push(Op::Insert(Conflict::Abort, 4201, "z".repeat(6000)));
    ins(&mut ops, "c", 4202..=4300);
    sql(&mut ops, "COMMIT");

    // A reused leaf must not outlive ROLLBACK or ROLLBACK TO.
    sql(&mut ops, begin);
    ins(&mut ops, "d", 4301..=4400);
    sql(&mut ops, "ROLLBACK");
    sql(&mut ops, begin);
    ins(&mut ops, "e", 4301..=4350);
    sql(&mut ops, "COMMIT");
    sql(&mut ops, begin);
    ins(&mut ops, "f", 4401..=4450);
    sql(&mut ops, "SAVEPOINT s");
    ins(&mut ops, "g", 4451..=4500);
    sql(&mut ops, "ROLLBACK TO s");
    ins(&mut ops, "h", 4451..=4470);
    sql(&mut ops, "RELEASE s");
    sql(&mut ops, "COMMIT");

    // Interleaved blocks of eight in a stride-7 block order, then a
    // permutation.
    sql(&mut ops, begin);
    for block in 0..125 {
        let base = 4501 + (block * 7 % 125) * 8;
        ins(&mut ops, "k", [7, 0, 6, 1, 5, 2, 4, 3].map(|j| base + j));
    }
    sql(&mut ops, "COMMIT");
    sql(&mut ops, begin);
    ins(&mut ops, "p", (0..500).map(|i| 5501 + i * 211 % 500));
    sql(&mut ops, "COMMIT");
    ops
}

const DIGESTS: [&str; 3] = [
    "SELECT count(*), sum(id), sum(length(v)), \
     sum(CASE WHEN v LIKE 'rep-%' THEN 1 ELSE 0 END) FROM t",
    "SELECT count(*), sum(length(t.v)) \
     FROM (WITH RECURSIVE n(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM n WHERE k < 7000) \
     SELECT k FROM n) AS g CROSS JOIN t WHERE t.id = g.k",
    "SELECT id FROM t",
];

fn insert_sql(conflict: Conflict) -> &'static str {
    match conflict {
        Conflict::Abort => "INSERT INTO t(id, v) VALUES (?1, ?2)",
        Conflict::Ignore => "INSERT OR IGNORE INTO t(id, v) VALUES (?1, ?2)",
        Conflict::Replace => "INSERT OR REPLACE INTO t(id, v) VALUES (?1, ?2)",
    }
}

fn tag(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        SqliteValue::Null => "NULL".to_owned(),
        other => format!("{other:?}"),
    }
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

/// Runs the script on fsqlite; returns the outcome letters and the digests.
async fn ours(path: &str, begin: &str) -> Vec<String> {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .expect("create");
    let abort = conn
        .prepare(insert_sql(Conflict::Abort))
        .await
        .expect("prepare");
    let ignore = conn
        .prepare(insert_sql(Conflict::Ignore))
        .await
        .expect("prepare");
    let replace = conn
        .prepare(insert_sql(Conflict::Replace))
        .await
        .expect("prepare");
    let mut outcomes = String::new();
    for op in script(begin) {
        let ok = match &op {
            Op::Sql(text) => conn.execute(text).await.is_ok(),
            Op::Insert(conflict, id, v) => {
                let stmt = match conflict {
                    Conflict::Abort => &abort,
                    Conflict::Ignore => &ignore,
                    Conflict::Replace => &replace,
                };
                let params = [SqliteValue::Integer(*id), SqliteValue::from(v.as_str())];
                stmt.execute_with_params(&params).await.is_ok()
            }
        };
        outcomes.push(if ok { 'o' } else { 'e' });
    }
    let mut out = vec![outcomes];
    for digest in DIGESTS {
        out.push(ours_rows(&conn, digest).await);
    }
    out.push(ours_rows(&conn, "PRAGMA integrity_check").await);
    drop((abort, ignore, replace));
    conn.close().await.expect("close");
    out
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
    let mut out: Vec<String> = DIGESTS
        .iter()
        .map(|digest| stock_rows(conn, digest))
        .collect();
    out.push(stock_rows(conn, "PRAGMA integrity_check"));
    out
}

fn stock(path: &str, begin: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).expect("open");
    stock_rows(&conn, "PRAGMA journal_mode=WAL");
    conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        .expect("create");
    let mut outcomes = String::new();
    for op in script(begin) {
        let ok = match &op {
            Op::Sql(text) => conn.execute_batch(text).is_ok(),
            Op::Insert(conflict, id, v) => conn
                .prepare_cached(insert_sql(*conflict))
                .expect("prepare")
                .execute(rusqlite::params![id, v])
                .is_ok(),
        };
        outcomes.push(if ok { 'o' } else { 'e' });
    }
    let mut out = vec![outcomes];
    out.extend(stock_digests(&conn));
    out
}

#[test]
fn bd_o7leh_inserts_below_the_max_key_land_where_stock_puts_them() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut diffs = Vec::new();
        for (variant, begin) in [("concurrent", "BEGIN"), ("immediate", "BEGIN IMMEDIATE")] {
            let ours_path = dir.path().join(format!("ours_{variant}.db"));
            let stock_path = dir.path().join(format!("stock_{variant}.db"));
            let ours_path = ours_path.to_str().expect("utf-8 path");
            let ours = ours(ours_path, begin).await;
            let stock = stock(stock_path.to_str().expect("utf-8 path"), begin);
            // The script must discriminate: stock refuses exactly the ABORT
            // duplicate, and the rows rolled back are gone.
            assert_eq!(
                stock[0].matches('e').count(),
                1,
                "{variant}: stock refuses only the duplicate"
            );
            assert!(
                stock[1].starts_with("6920|"),
                "{variant}: stock row count: {}",
                stock[1]
            );
            if ours != stock {
                let first = ours
                    .iter()
                    .zip(&stock)
                    .position(|(a, b)| a != b)
                    .unwrap_or(0);
                diffs.push(format!(
                    "{variant}: line {first} differs\n  frank={}\n  stock={}",
                    ours[first].chars().take(400).collect::<String>(),
                    stock[first].chars().take(400).collect::<String>()
                ));
            }
            // Stock reads the file this engine wrote: same rows, a sound tree.
            let reader = rusqlite::Connection::open(ours_path).expect("stock opens ours");
            let stock_on_ours = stock_digests(&reader);
            if stock_on_ours[..] != stock[1..] {
                let first = stock_on_ours
                    .iter()
                    .zip(&stock[1..])
                    .position(|(a, b)| a != b)
                    .unwrap_or(0);
                diffs.push(format!(
                    "{variant}: stock reading our file, digest {first} differs\n  ours_file={}\n  stock={}",
                    stock_on_ours[first].chars().take(400).collect::<String>(),
                    stock[first + 1].chars().take(400).collect::<String>()
                ));
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
    });
}
