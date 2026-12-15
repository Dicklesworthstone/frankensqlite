//! bd-0z5f0: `min` / `max` of the parallel aggregate plan compare a row's
//! stored UTF-8 TEXT where it lies and decode it only when it becomes the new
//! extreme. The answers must stay stock SQLite's for text that a careless
//! in-place comparison gets wrong: multibyte UTF-8 (byte order, not char
//! order), a prefix of another string, the empty string, ties, invalid UTF-8
//! (which must take the decoding path), and text beside numbers, BLOBs and
//! NULLs in one column (numbers sort before text, BLOBs after).

use fsqlite_btree::snapshot_walk::{SerialReason, WalkRecord, take_last_parallel_walk};
use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => format!("int {n}"),
        SqliteValue::Float(f) => format!("real {:?}", f.to_bits()),
        SqliteValue::Text(s) => format!("text {:?}", s.as_bytes_direct()),
        SqliteValue::Blob(b) => format!("blob {:?}", &b[..]),
    }
}

async fn frank(c: &Connection, sql: &str) -> Vec<Vec<String>> {
    c.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}`: {e}"))
        .iter()
        .map(|r| r.values().iter().map(render).collect())
        .collect()
}

fn stock(c: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = c.prepare(sql).unwrap();
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| match row.get_ref_unwrap(i) {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(x) => format!("int {x}"),
                rusqlite::types::ValueRef::Real(f) => format!("real {:?}", f.to_bits()),
                rusqlite::types::ValueRef::Text(s) => format!("text {s:?}"),
                rusqlite::types::ValueRef::Blob(b) => format!("blob {b:?}"),
            })
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

/// 40,000 rows, enough leaves for several threads. `t` is TEXT-only apart
/// from NULLs: ASCII, multibyte UTF-8 whose byte order differs from its code
/// point order between scripts, prefixes, the empty string, ties.
/// `m` has no affinity and mixes every class, including invalid UTF-8 TEXT.
/// `s` holds one BLOB (row 3, the maximum) and one integer (row 7, the
/// minimum) among texts that follow them in the same run of rows: a text
/// compared in place that wrongly beat either would end that run as its
/// extreme, and the merged answer would be that text.
const SETUP: &str = "
    PRAGMA journal_mode = WAL;
    CREATE TABLE w(id INTEGER PRIMARY KEY, t TEXT, m, k INTEGER, s);
    WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 40000)
    INSERT INTO w SELECT i,
        CASE i % 11
            WHEN 0 THEN NULL
            WHEN 1 THEN 'row-' || i
            WHEN 2 THEN 'é' || (i % 97)
            WHEN 3 THEN '日本' || (i % 13)
            WHEN 4 THEN ''
            WHEN 5 THEN 'row-'
            WHEN 6 THEN 'Z' || i
            WHEN 7 THEN '😀'
            WHEN 8 THEN 'ÿ'
            WHEN 9 THEN 'row-4'
            ELSE 'a' END,
        CASE i % 9
            WHEN 0 THEN i
            WHEN 1 THEN i * 0.25
            WHEN 2 THEN 'm' || i
            WHEN 3 THEN x'00ff'
            WHEN 4 THEN NULL
            WHEN 5 THEN CAST(x'c328' AS TEXT)
            WHEN 6 THEN CAST(x'ff' AS TEXT)
            WHEN 7 THEN ''
            ELSE 'zz' END,
        i % 1000,
        CASE i WHEN 3 THEN x'01' WHEN 7 THEN 5 ELSE 's' || (i % 1000) END
    FROM q;
";

const QUERIES: [&str; 10] = [
    "SELECT min(s), max(s) FROM w;",
    "SELECT max(s), count(*) FROM w WHERE k <> 1;",
    "SELECT min(t), max(t) FROM w;",
    "SELECT max(t), count(*) FROM w WHERE k > 500;",
    "SELECT min(t) FROM w WHERE t > 'row-';",
    "SELECT min(m), max(m), count(m) FROM w;",
    "SELECT max(m) FROM w WHERE k < 300;",
    "SELECT min(m) FROM w WHERE m > 100;",
    "SELECT max(t), min(t), max(m), min(m) FROM w WHERE k <> 7;",
    "SELECT count(*), max(t) FROM w WHERE t IS NOT NULL;",
];

#[test]
fn text_min_max_compared_in_place_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("text.db");
        let f = Connection::open(path.to_str().unwrap()).await.unwrap();
        f.execute_batch(SETUP).await.expect("fsqlite setup");
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).expect("stock setup");
        for workers in [1_usize, 8] {
            f.execute(&format!("PRAGMA fsqlite.parallel_workers = {workers};"))
                .await
                .expect("workers");
            for sql in QUERIES {
                let _ = take_last_parallel_walk();
                assert_eq!(frank(&f, sql).await, stock(&r, sql), "workers={workers} `{sql}`");
                let walk = take_last_parallel_walk();
                if workers > 1 {
                    assert!(
                        matches!(
                            walk,
                            Some(WalkRecord::Ran { .. } | WalkRecord::Serial(SerialReason::BudgetExhausted))
                        ),
                        "`{sql}` did not take the parallel plan: {walk:?}"
                    );
                }
            }
        }
    });
}
