//! bd-f5922 — `sum` of a REAL column, `total` and `avg` fold the committed
//! snapshot in rowid order on the statement's own thread instead of running
//! the bytecode loop, and must give exactly the serial loop's and stock
//! SQLite's answers.
//!
//! A float sum depends on the order of its additions, and SQLite adds with
//! Kahan-Babuska-Neumaier compensation, so the data here is chosen where a
//! plain `f64` sum, or partial sums merged from threads, gives another value:
//! cancelling large magnitudes beside small ones, tenths, integral reals that
//! stock stores as integers, numeric and non-numeric TEXT, NULLs and integers
//! past `i64` in a sum that must overflow. Each query runs three ways on the
//! same rows: autocommit (the ordered walk, proved by its walk record), inside
//! an explicit transaction (the serial loop, which records no walk), and on
//! stock SQLite.

use fsqlite_btree::snapshot_walk::{OrderedWalkRecord, take_last_ordered_walk};
use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => format!("int {n}"),
        SqliteValue::Float(f) => format!("real {:?}", f.to_bits()),
        SqliteValue::Text(s) => format!("text '{s}'"),
        SqliteValue::Blob(b) => format!("blob {}", b.len()),
    }
}

async fn frank(c: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    c.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|r| r.values().iter().map(render).collect())
                .collect()
        })
        .map_err(|e| e.to_string())
}

fn stock(c: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut st = c.prepare(sql).map_err(|e| e.to_string())?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => format!("int {x}"),
                rusqlite::types::Value::Real(f) => format!("real {:?}", f.to_bits()),
                rusqlite::types::Value::Text(s) => format!("text '{s}'"),
                rusqlite::types::Value::Blob(b) => format!("blob {}", b.len()),
            })
            .collect())
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

/// 6,000 rows over many leaves. `c` is REAL: tenths, integral reals (stored
/// by stock as integers), a cancelling 1e16 pair around small values, NULLs.
/// `u` has no affinity: the same numbers plus numeric and non-numeric TEXT.
/// `big` holds integers whose running sum leaves `i64` in rowid order.
const SETUP: &str = "
    PRAGMA journal_mode = WAL;
    CREATE TABLE t(id INTEGER PRIMARY KEY, c REAL, u, big INTEGER, pad TEXT);
    WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 6000)
    INSERT INTO t SELECT x,
        CASE x % 7
            WHEN 0 THEN NULL
            WHEN 1 THEN x * 0.1
            WHEN 2 THEN x * 1.0
            WHEN 3 THEN 1e16
            WHEN 4 THEN -1e16
            WHEN 5 THEN 3.0e-5 * x
            ELSE -x / 3.0 END,
        CASE x % 9
            WHEN 0 THEN '2.5'
            WHEN 1 THEN 'abc'
            WHEN 2 THEN NULL
            WHEN 3 THEN 1e300
            WHEN 4 THEN -1e300
            ELSE x * 0.7 END,
        CASE WHEN x % 1000 = 0 THEN 9223372036854775000 ELSE x END,
        'row-' || x
    FROM s;
";

const ORDERED: [&str; 7] = [
    "SELECT total(c) FROM t;",
    "SELECT avg(c) FROM t;",
    "SELECT sum(c), count(*), count(c) FROM t;",
    "SELECT total(u), avg(u), min(c), max(c) FROM t;",
    "SELECT sum(c), avg(c) FROM t WHERE c > 0.5 AND u IS NOT NULL;",
    "SELECT total(big), avg(big) FROM t;",
    // The ordered plan's `sum` of an integer column overflows in rowid order,
    // as the serial `sum` does: an error on every path.
    "SELECT sum(big), total(c) FROM t;",
];

#[test]
fn ordered_aggregates_equal_the_serial_loop_and_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ordered.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute_batch(SETUP).await.expect("fsqlite setup");
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).expect("stock setup");

        for workers in [1_usize, 4] {
            let echoed = frank(&f, &format!("PRAGMA fsqlite.parallel_workers = {workers};"))
                .await
                .expect("set workers");
            assert_eq!(echoed, vec![vec![format!("int {workers}")]]);
            for sql in ORDERED {
                let _ = take_last_ordered_walk();
                let ordered = frank(&f, sql).await;
                let walk = take_last_ordered_walk();
                assert!(
                    matches!(walk, Some(OrderedWalkRecord { completed: true, leaves_walked }) if leaves_walked > 10),
                    "workers={workers} `{sql}` did not fold the snapshot in order: {walk:?}"
                );

                f.execute("BEGIN;").await.unwrap();
                let serial = frank(&f, sql).await;
                assert_eq!(
                    take_last_ordered_walk(),
                    None,
                    "`{sql}` walked the snapshot inside a transaction"
                );
                f.execute("COMMIT;").await.unwrap();

                let expected = stock(&r, sql);
                assert_eq!(ordered.is_err(), expected.is_err(), "`{sql}`: {ordered:?} vs stock {expected:?}");
                if let (Ok(ordered), Ok(expected)) = (&ordered, &expected) {
                    assert_eq!(ordered, expected, "workers={workers} `{sql}` vs stock");
                }
                assert_eq!(ordered, serial, "workers={workers} `{sql}` vs the serial loop");
            }
        }
    });
}

/// The negative case a merged-runs float sum fails: values whose sum the
/// order of additions changes. A plain `f64` sum of these rows in rowid order
/// gives 0.0; SQLite's compensated sum gives their exact total, 6.0.
#[test]
fn ordered_total_keeps_the_compensated_sum_of_cancelling_values() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cancel.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        let setup = "
            PRAGMA journal_mode = WAL;
            CREATE TABLE k(id INTEGER PRIMARY KEY, c REAL, pad TEXT);
            WITH RECURSIVE s(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM s WHERE x < 3000)
            INSERT INTO k SELECT x,
                CASE x % 3 WHEN 1 THEN 1e17 WHEN 2 THEN 2.0 ELSE -1e17 END,
                printf('%080d', x)
            FROM s WHERE x <= 9;
        ";
        f.execute_batch(setup).await.expect("fsqlite setup");
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(setup).expect("stock setup");
        let naive: f64 = [1e17, 2.0, -1e17, 1e17, 2.0, -1e17, 1e17, 2.0, -1e17]
            .iter()
            .sum();
        assert_eq!(naive, 0.0, "the data must defeat a plain f64 sum");
        for sql in ["SELECT total(c) FROM k;", "SELECT sum(c), avg(c) FROM k;"] {
            let _ = take_last_ordered_walk();
            let ordered = frank(&f, sql).await.expect(sql);
            assert!(take_last_ordered_walk().is_some_and(|w| w.completed), "`{sql}` did not walk");
            assert_eq!(ordered, stock(&r, sql).expect(sql), "`{sql}`");
        }
        assert_eq!(
            frank(&f, "SELECT total(c) FROM k;").await.expect("total"),
            vec![vec![format!("real {:?}", 6.0_f64.to_bits())]]
        );
    });
}
