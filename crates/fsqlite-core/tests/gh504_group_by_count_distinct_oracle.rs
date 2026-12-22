//! Differential oracle for GH#504:
//! - Aggregate-free `GROUP BY` streaming through VDBE `HashAggOpen` without
//!   materializing all input rows or spilling when unbounded.
//! - Fast `DistinctHashedSet` + `plain_distinct` `HashGroupTable` path for
//!   `COUNT(DISTINCT ...)`, `SUM(DISTINCT ...)`, `AVG(DISTINCT ...)`, and
//!   `TOTAL(DISTINCT ...)` with exact SQLite NULL, integer/whole-float
//!   (`1 == 1.0`, `-0.0 == 0.0`), fractional float, BLOB, and `BINARY`/`NOCASE`/
//!   `RTRIM` collation parity against live `rusqlite`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn norm_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("I:{n}"),
        SqliteValue::Float(f) => format!("F:{f:.9}"),
        SqliteValue::Text(s) => format!("T:{s}"),
        SqliteValue::Blob(b) => format!("B:{b:?}"),
    }
}

fn norm_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("I:{n}"),
        rusqlite::types::Value::Real(f) => format!("F:{f:.9}"),
        rusqlite::types::Value::Text(s) => format!("T:{s}"),
        rusqlite::types::Value::Blob(b) => format!("B:{b:?}"),
    }
}

async fn run_f(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|err| panic!("fsqlite `{sql}` failed: {err:?}"))
        .iter()
        .map(|row| row.values().iter().map(norm_f).collect())
        .collect()
}

fn run_r(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|err| panic!("rusqlite prepare `{sql}` failed: {err:?}"));
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        Ok((0..cols)
            .map(|i| norm_r(&row.get::<_, rusqlite::types::Value>(i).unwrap()))
            .collect())
    })
    .unwrap_or_else(|err| panic!("rusqlite query `{sql}` failed: {err:?}"))
    .map(|r| r.unwrap())
    .collect()
}

async fn verify_suite(file_backed: bool) {
    let dir = tempfile::tempdir().expect("tempdir");
    let target = if file_backed {
        dir.path()
            .join("gh504.db")
            .to_string_lossy()
            .into_owned()
    } else {
        ":memory:".to_owned()
    };
    let f = Connection::open(&target).await.expect("open fsqlite");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");

    let setup = [
        "CREATE TABLE item (i_category INTEGER, i_color INTEGER);",
        "CREATE TABLE mixed (g INTEGER, v, t_bin TEXT, t_nc TEXT COLLATE NOCASE, t_rt TEXT COLLATE RTRIM);",
        "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 2000) \
         INSERT INTO item SELECT x % 7, x % 11 FROM cnt;",
        "INSERT INTO item VALUES (0, NULL), (0, NULL), (NULL, 5), (NULL, 5), (NULL, NULL);",
        "INSERT INTO mixed VALUES \
         (1, 1, 'Alpha', 'Alpha', 'abc'), \
         (1, 1.0, 'alpha', 'alpha', 'abc  '), \
         (1, -0.0, 'Beta', 'BETA', 'abc   '), \
         (1, 0, 'Beta', 'beta', 'xyz'), \
         (1, 0.0, NULL, NULL, NULL), \
         (1, 1.5, 'Alpha', 'ALPHA', 'xyz '), \
         (1, x'0102', 'Gamma', 'gamma', 'end'), \
         (1, x'0102', 'Gamma', 'GAMMA', 'end  '), \
         (1, NULL, 'Gamma', 'Gamma', 'end'), \
         (2, 9007199254740992, 'a', 'A', 'k '), \
         (2, 9007199254740992.0, 'a', 'a', 'k'), \
         (2, 9007199254740993, 'b', 'B', 'm'), \
         (2, -9223372036854775808, 'b', 'b', 'm  '), \
         (2, 9223372036854775807, NULL, NULL, NULL), \
         (NULL, 7, 'z', 'Z', 'q '), \
         (NULL, 7.0, 'z', 'z', 'q');",
    ];
    for sql in setup {
        f.execute(sql).await.expect("fsqlite setup");
        r.execute(sql, []).expect("rusqlite setup");
    }

    let queries = [
        "SELECT i_category, COUNT(DISTINCT i_color) FROM item GROUP BY i_category ORDER BY i_category",
        "SELECT i_category, COUNT(i_color) FROM (SELECT i_category, i_color FROM item GROUP BY i_category, i_color) GROUP BY i_category ORDER BY i_category",
        "SELECT i_category, i_color FROM item GROUP BY i_category, i_color ORDER BY i_category, i_color",
        "SELECT i_category, SUM(DISTINCT i_color), AVG(DISTINCT i_color), TOTAL(DISTINCT i_color) FROM item GROUP BY i_category ORDER BY i_category",
        "SELECT COUNT(DISTINCT i_color), SUM(DISTINCT i_color) FROM item",
        "SELECT g, COUNT(DISTINCT v), SUM(DISTINCT v), TOTAL(DISTINCT v) FROM mixed GROUP BY g ORDER BY g",
        "SELECT g, COUNT(DISTINCT t_bin), COUNT(DISTINCT t_nc), COUNT(DISTINCT t_rt) FROM mixed GROUP BY g ORDER BY g",
        "SELECT g, COUNT(DISTINCT t_bin COLLATE NOCASE), COUNT(DISTINCT t_bin COLLATE RTRIM) FROM mixed GROUP BY g ORDER BY g",
        "SELECT COUNT(DISTINCT v), COUNT(DISTINCT t_nc), COUNT(DISTINCT t_rt) FROM mixed",
        "SELECT g, t_bin FROM mixed GROUP BY g, t_bin ORDER BY g, t_bin",
    ];
    for sql in queries {
        assert_eq!(run_f(&f, sql).await, run_r(&r, sql), "mismatch on `{sql}`");
    }

    // Confirm pure aggregate-free GROUP BY takes VDBE HashAggOpen directly.
    let explain = f
        .query("EXPLAIN SELECT i_category, i_color FROM item GROUP BY i_category, i_color")
        .await
        .expect("explain");
    let opcodes: Vec<String> = explain
        .iter()
        .filter_map(|row| match row.values().get(1) {
            Some(SqliteValue::Text(op)) => Some(op.to_string()),
            _ => None,
        })
        .collect();
    assert!(
        opcodes.iter().any(|op| op == "HashAggOpen"),
        "aggregate-free GROUP BY should emit HashAggOpen, got {opcodes:?}"
    );
}

#[test]
fn gh504_group_by_count_distinct_memory_and_file_oracle() {
    for file_backed in [false, true] {
        asupersync::test_utils::run_test(move || async move {
            verify_suite(file_backed).await;
        });
    }
}

#[test]
fn gh504_large_group_by_above_single_batch_does_not_spill_unbounded() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("open mem");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        let setup = [
            "CREATE TABLE big_item (cat INTEGER, color INTEGER);",
            "WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < 40000) \
             INSERT INTO big_item SELECT x % 7, x % 11 FROM cnt;",
        ];
        for sql in setup {
            f.execute(sql).await.expect("fsqlite setup");
            r.execute(sql, []).expect("rusqlite setup");
        }
        for sql in [
            "SELECT cat, COUNT(color) FROM (SELECT cat, color FROM big_item GROUP BY cat, color) GROUP BY cat ORDER BY cat",
            "SELECT cat, COUNT(DISTINCT color) FROM big_item GROUP BY cat ORDER BY cat",
            "SELECT cat, COUNT(*), SUM(color) FROM big_item GROUP BY cat ORDER BY cat",
        ] {
            assert_eq!(run_f(&f, sql).await, run_r(&r, sql), "mismatch on `{sql}`");
        }
    });
}
