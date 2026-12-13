//! bd-nbmnl: an index-leaf delete moves only the cells below the removed one
//! instead of sorting and re-sizing every cell on the page.
//!
//! Index entries are deleted by DELETE, by an UPDATE of an indexed column
//! (delete then insert), by REPLACE on a UNIQUE index, and on a WITHOUT ROWID
//! table, whose rows live in an index-format b-tree. Keys of many lengths
//! arrive out of key order, so the leaves' pointer order is disturbed and the
//! physical-neighbor bound is exercised, not only the descending one. The same
//! statements run on bundled SQLite 3.54.1. Contents must agree at every
//! checkpoint, fsqlite's integrity_check must pass, and at the end stock opens
//! the file fsqlite wrote and its own integrity_check must pass. Stock's
//! check audits every page's free-space accounting, which a wrong move breaks.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("X'{}'", b.iter().map(|x| format!("{x:02X}")).collect::<String>()),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("X'{}'", b.iter().map(|x| format!("{x:02X}")).collect::<String>()),
    }
}

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    f.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e:?}"))
        .iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = r.prepare(sql).unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

const SETUP: &[&str] = &[
    "PRAGMA journal_mode = WAL",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c TEXT UNIQUE)",
    "CREATE INDEX t_a ON t(a)",
    "CREATE INDEX t_b ON t(b)",
    "CREATE INDEX t_ba ON t(b, a)",
    "CREATE TABLE w(k TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID",
];

const PROBES: &[&str] = &[
    "SELECT id, a, b, c FROM t ORDER BY id",
    "SELECT a, count(*) FROM t INDEXED BY t_a GROUP BY a ORDER BY a",
    "SELECT b, a FROM t INDEXED BY t_ba ORDER BY b, a",
    "SELECT k, v FROM w ORDER BY k",
];

/// A deterministic text of 1 to 40 bytes for `seed`: index cells of many sizes.
fn text_for(seed: u64) -> String {
    let len = 1 + (seed % 40) as usize;
    (0..len)
        .map(|i| {
            let mixed = (seed >> (i % 13)).wrapping_add(i as u64);
            char::from(b'a' + (mixed % 26) as u8)
        })
        .collect()
}

#[test]
fn index_delete_churn_matches_stock_and_passes_stock_integrity_check() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f_path = dir.path().join("f.db").to_string_lossy().into_owned();
        let f = Connection::open(&f_path).await.unwrap();
        let r = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
        let both = |sql: String| {
            let r = &r;
            let f = &f;
            async move {
                let fo = f.execute(&sql).await.map(|_| ()).map_err(|e| format!("{e:?}"));
                let ro = r.execute_batch(&sql).map_err(|e| e.to_string());
                assert_eq!(fo.is_ok(), ro.is_ok(), "{sql}: fsqlite {fo:?}, stock {ro:?}");
            }
        };
        for sql in SETUP {
            both((*sql).to_owned()).await;
        }
        // Rows inserted out of key order for every index.
        both("BEGIN".to_owned()).await;
        for i in 0..2_000_u64 {
            let id = (i * 7_919) % 2_000 + 1;
            let seed = id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
            both(format!(
                "INSERT INTO t VALUES ({id}, {}, '{}', 'c{id}-{}')",
                seed % 97,
                text_for(seed),
                text_for(seed >> 7)
            ))
            .await;
            both(format!("INSERT INTO w VALUES ('{}-{id}', {i})", text_for(seed >> 3))).await;
        }
        both("COMMIT".to_owned()).await;

        let mut state = 0x2545_F491_4F6C_DD1D_u64;
        for step in 0..3_000_u64 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            let id = state % 2_200 + 1;
            let seed = state >> 11;
            let sql = match step % 7 {
                0 => format!("DELETE FROM t WHERE id = {id}"),
                1 => format!("DELETE FROM t WHERE a = {}", seed % 97),
                2 => format!("UPDATE t SET b = '{}' WHERE id BETWEEN {id} AND {}", text_for(seed), id + 3),
                3 => format!("UPDATE t SET a = {} WHERE b < '{}'", seed % 97, text_for(seed)),
                4 => format!(
                    "INSERT OR REPLACE INTO t VALUES ({id}, {}, '{}', 'c{}')",
                    seed % 97,
                    text_for(seed),
                    seed % 1_500
                ),
                5 => format!("DELETE FROM w WHERE k > '{}' AND k < '{}'", text_for(seed), text_for(seed >> 5)),
                _ => format!("INSERT OR REPLACE INTO w VALUES ('{}-{id}', {step})", text_for(seed)),
            };
            both(sql).await;
            if step % 500 == 499 {
                for probe in PROBES {
                    assert_eq!(fq(&f, probe).await, rq(&r, probe), "step {step}: {probe}");
                }
                assert_eq!(
                    fq(&f, "PRAGMA integrity_check").await,
                    vec![vec!["'ok'".to_owned()]],
                    "step {step}: fsqlite integrity_check"
                );
            }
        }
        let remaining = rq(&r, "SELECT count(*) FROM t");
        assert_ne!(remaining, vec![vec!["0".to_owned()]], "the churn must leave rows to check");
        f.execute("PRAGMA wal_checkpoint(TRUNCATE)").await.unwrap();
        f.close().await.unwrap();

        let reader = rusqlite::Connection::open(&f_path).unwrap();
        assert_eq!(rq(&reader, "PRAGMA integrity_check"), vec![vec!["'ok'".to_owned()]]);
        for probe in PROBES {
            assert_eq!(rq(&reader, probe), rq(&r, probe), "stock reading fsqlite's file: {probe}");
        }
    });
}
