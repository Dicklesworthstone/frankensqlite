#![recursion_limit = "512"]

//! bd-kr65j keeper: `INDEXED BY ... ORDER BY k DESC` (and ASC, with and without
//! `INDEXED BY`) must match live bundled stock SQLite 3.54.1 on both
//! `EXPLAIN QUERY PLAN` and table-cursor `OpenRead` count — covering when the
//! index covers the projection and WHERE filter, non-covering when a table
//! column is needed — and return identical rows across NULLs, boundaries,
//! parameters, and limits.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &[&str] = &[
    // Single composite index `t2_ks(k, s)` — matches the SSI lane r1 schema
    // that surfaced bd-kr65j (`bd_v9e8q_split_lineage_write_skew`).
    "CREATE TABLE t2 (id INTEGER PRIMARY KEY, k INTEGER, s TEXT NOT NULL, pad BLOB NOT NULL)",
    "CREATE INDEX t2_ks ON t2 (k, s)",
    "INSERT INTO t2 VALUES \
     (1, NULL, 'z_null_1', zeroblob(64)), \
     (2, NULL, 'a_null_2', zeroblob(64)), \
     (3, -10, 'neg', zeroblob(64)), \
     (4, 5, 's05', zeroblob(64)), \
     (5, 10, 's10_a', zeroblob(64)), \
     (6, 10, 's10_b', zeroblob(64)), \
     (7, 12, 's12', zeroblob(64)), \
     (8, 15, 's15_a', zeroblob(64)), \
     (9, 15, 's15_b', zeroblob(64)), \
     (10, 18, 's18', zeroblob(64)), \
     (11, 20, 's20_a', zeroblob(64)), \
     (12, 20, 's20_b', zeroblob(64)), \
     (13, 25, 's25', zeroblob(64)), \
     (14, 100, 's100', zeroblob(64))",
    // Single-column index `t1_k(k)` and unique index `t1_u(u)`.
    "CREATE TABLE t1 (id INTEGER PRIMARY KEY, k INTEGER, u INTEGER, pad BLOB NOT NULL)",
    "CREATE INDEX t1_k ON t1 (k)",
    "CREATE UNIQUE INDEX t1_u ON t1 (u)",
    "INSERT INTO t1 VALUES \
     (1, NULL, NULL, zeroblob(64)), \
     (2, 5, 5, zeroblob(64)), \
     (3, 10, 10, zeroblob(64)), \
     (4, 10, 11, zeroblob(64)), \
     (5, 15, 15, zeroblob(64)), \
     (6, 20, 20, zeroblob(64)), \
     (7, 20, 21, zeroblob(64)), \
     (8, 30, 30, zeroblob(64))",
    // Table with both wider `t3_ks(k, s)` (created first) and narrower `t3_k(k)`.
    "CREATE TABLE t3 (id INTEGER PRIMARY KEY, k INTEGER, s TEXT NOT NULL, pad BLOB NOT NULL)",
    "CREATE INDEX t3_ks ON t3 (k, s)",
    "CREATE INDEX t3_k ON t3 (k)",
    "INSERT INTO t3 SELECT id, k, s, pad FROM t2",
];

#[derive(Debug, Clone, PartialEq)]
enum Val {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn from_frank(v: &SqliteValue) -> Val {
    match v {
        SqliteValue::Null => Val::Null,
        SqliteValue::Integer(i) => Val::Int(*i),
        SqliteValue::Float(f) => Val::Real(*f),
        SqliteValue::Text(s) => Val::Text(s.to_string()),
        SqliteValue::Blob(b) => Val::Blob(b.to_vec()),
    }
}

fn from_stock(v: rusqlite::types::Value) -> Val {
    match v {
        rusqlite::types::Value::Null => Val::Null,
        rusqlite::types::Value::Integer(i) => Val::Int(i),
        rusqlite::types::Value::Real(f) => Val::Real(f),
        rusqlite::types::Value::Text(s) => Val::Text(s),
        rusqlite::types::Value::Blob(b) => Val::Blob(b),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<Val>> {
    let mut stmt = conn.prepare(sql).expect("stock prepare");
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        Ok((0..cols)
            .map(|idx| from_stock(row.get::<_, rusqlite::types::Value>(idx).expect("col")))
            .collect())
    })
    .expect("stock query")
    .map(|r| r.expect("stock row"))
    .collect()
}

fn stock_rows_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> Vec<Vec<Val>> {
    let mut stmt = conn.prepare(sql).expect("stock prepare params");
    let cols = stmt.column_count();
    stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((0..cols)
            .map(|idx| from_stock(row.get::<_, rusqlite::types::Value>(idx).expect("col")))
            .collect())
    })
    .expect("stock query params")
    .map(|r| r.expect("stock row"))
    .collect()
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<Val>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank query `{sql}`: {e}"))
        .into_iter()
        .map(|row| row.values().iter().map(from_frank).collect())
        .collect()
}

async fn frank_rows_params(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
) -> Vec<Vec<Val>> {
    let stmt = conn
        .prepare(sql)
        .await
        .unwrap_or_else(|e| panic!("frank prepare `{sql}`: {e}"));
    stmt.query_with_params(params)
        .await
        .unwrap_or_else(|e| panic!("frank query_with_params `{sql}`: {e}"))
        .into_iter()
        .map(|row| row.values().iter().map(from_frank).collect())
        .collect()
}

fn stock_eqp(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("stock eqp prepare");
    stmt.query_map([], |row| row.get::<_, String>(3))
        .expect("stock eqp query")
        .map(|r| r.expect("stock eqp row"))
        .collect()
}

async fn frank_eqp(conn: &Connection, sql: &str) -> Vec<String> {
    conn.query(&format!("EXPLAIN QUERY PLAN {sql}"))
        .await
        .unwrap_or_else(|e| panic!("frank eqp `{sql}`: {e}"))
        .into_iter()
        .map(|row| match row.values().get(3) {
            Some(SqliteValue::Text(text)) => text.to_string(),
            other => panic!("unexpected EQP detail {other:?}"),
        })
        .collect()
}

fn stock_table_root(conn: &rusqlite::Connection, table: &str) -> i64 {
    conn.query_row(
        "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = ?1",
        [table],
        |row| row.get::<_, i64>(0),
    )
    .expect("stock table rootpage")
}

async fn frank_table_root(conn: &Connection, table: &str) -> i64 {
    let rows = conn
        .query(&format!(
            "SELECT rootpage FROM sqlite_master WHERE type = 'table' AND name = '{table}'"
        ))
        .await
        .expect("frank table rootpage");
    match rows[0].values().first() {
        Some(SqliteValue::Integer(root)) => *root,
        other => panic!("unexpected rootpage {other:?}"),
    }
}

fn stock_table_open_reads_params(
    conn: &rusqlite::Connection,
    table_root: i64,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> usize {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN {sql}"))
        .expect("stock explain prepare");
    stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?))
    })
    .expect("stock explain query")
    .map(|r| r.expect("stock explain row"))
    .filter(|(opcode, p2)| opcode == "OpenRead" && *p2 == table_root)
    .count()
}

fn stock_table_open_reads(conn: &rusqlite::Connection, table_root: i64, sql: &str) -> usize {
    stock_table_open_reads_params(conn, table_root, sql, &[])
}

async fn frank_table_open_reads(conn: &Connection, table_root: i64, sql: &str) -> usize {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap_or_else(|e| panic!("frank explain `{sql}`: {e}"))
        .into_iter()
        .filter(|row| {
            matches!(row.values().get(1), Some(SqliteValue::Text(op)) if op.as_str() == "OpenRead")
                && matches!(row.values().get(3), Some(SqliteValue::Integer(p2)) if *p2 == table_root)
        })
        .count()
}

#[test]
fn eqp_and_table_cursor_opens_match_stock_for_asc_and_desc() {
    // (table_name, sql, expect_covering)
    let cases: &[(&str, &str, bool)] = &[
        // --- Composite index t2_ks(k, s): WITH and WITHOUT INDEXED BY, ASC and DESC ---
        (
            "t2",
            "SELECT k FROM t2 WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= 10 AND k <= 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k > 10 AND k < 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k ASC, s ASC",
            true,
        ),
        (
            "t2",
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC, s DESC",
            true,
        ),
        (
            "t2",
            "SELECT id, k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC, s DESC, id DESC",
            true,
        ),
        // One-sided bounds in ASC and DESC.
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k <= 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k < 20 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= 10 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k > 10 ORDER BY k DESC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= 10 ORDER BY k ASC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k <= 20 ORDER BY k ASC",
            true,
        ),
        // Unbounded full index scan with ORDER BY DESC / ASC.
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks ORDER BY k ASC",
            true,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks ORDER BY k DESC",
            true,
        ),
        // Equality prefix + trailing range on composite index.
        (
            "t2",
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k = 10 AND s BETWEEN 's10_a' AND 's10_z' ORDER BY s ASC",
            true,
        ),
        (
            "t2",
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k = 10 AND s BETWEEN 's10_a' AND 's10_z' ORDER BY s DESC",
            true,
        ),
        // Leading range + covering residual on 2nd index column.
        (
            "t2",
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 AND s >= 's15_a' ORDER BY k DESC, s DESC",
            true,
        ),
        // --- Non-covering projections and non-covering residuals MUST open the table cursor ---
        (
            "t2",
            "SELECT k, length(pad) FROM t2 WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            false,
        ),
        (
            "t2",
            "SELECT k, length(pad) FROM t2 WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            false,
        ),
        (
            "t2",
            "SELECT k, length(pad) FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            false,
        ),
        (
            "t2",
            "SELECT k, length(pad) FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            false,
        ),
        (
            "t2",
            "SELECT k, length(pad) FROM t2 INDEXED BY t2_ks WHERE k >= 10 ORDER BY k DESC",
            false,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 AND length(pad) = 64 ORDER BY k ASC",
            false,
        ),
        (
            "t2",
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 AND length(pad) = 64 ORDER BY k DESC",
            false,
        ),
        // --- Single-column non-unique and unique indexes: with & without INDEXED BY ---
        (
            "t1",
            "SELECT k FROM t1 WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t1",
            "SELECT k FROM t1 WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t1",
            "SELECT k FROM t1 INDEXED BY t1_k WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t1",
            "SELECT k FROM t1 INDEXED BY t1_k WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t1",
            "SELECT id, k FROM t1 INDEXED BY t1_k WHERE k BETWEEN 10 AND 20 ORDER BY k DESC, id DESC",
            true,
        ),
        (
            "t1",
            "SELECT id, k, length(pad) FROM t1 INDEXED BY t1_k WHERE k BETWEEN 10 AND 20 ORDER BY k DESC, id DESC",
            false,
        ),
        (
            "t1",
            "SELECT u FROM t1 INDEXED BY t1_u WHERE u BETWEEN 10 AND 21 ORDER BY u ASC",
            true,
        ),
        (
            "t1",
            "SELECT u FROM t1 INDEXED BY t1_u WHERE u BETWEEN 10 AND 21 ORDER BY u DESC",
            true,
        ),
        // --- Table with both t3_ks(k, s) and narrower t3_k(k): INDEXED BY forces t3_ks, unhinted prefers t3_k ---
        (
            "t3",
            "SELECT k FROM t3 WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t3",
            "SELECT k FROM t3 WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t3",
            "SELECT k FROM t3 INDEXED BY t3_ks WHERE k BETWEEN 10 AND 20 ORDER BY k ASC",
            true,
        ),
        (
            "t3",
            "SELECT k FROM t3 INDEXED BY t3_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
        (
            "t3",
            "SELECT k FROM t3 INDEXED BY t3_k WHERE k BETWEEN 10 AND 20 ORDER BY k DESC",
            true,
        ),
    ];

    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        for sql in SETUP {
            stock.execute(sql, []).expect("stock setup");
        }
        let mut failures = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = if file_backed {
                dir.path()
                    .join("bd_kr65j.db")
                    .to_str()
                    .expect("utf-8 path")
                    .to_owned()
            } else {
                ":memory:".to_owned()
            };
            let frank = Connection::open(&path).await.expect("frank open");
            for sql in SETUP {
                frank.execute(sql).await.expect("frank setup");
            }
            for &(table, sql, expect_covering) in cases {
                let s_root = stock_table_root(&stock, table);
                let f_root = frank_table_root(&frank, table).await;

                let s_eqp = stock_eqp(&stock, sql);
                let f_eqp = frank_eqp(&frank, sql).await;
                if f_eqp != s_eqp {
                    failures.push(format!(
                        "[file={file_backed}] EQP `{sql}`:\n  frank: {f_eqp:?}\n  stock: {s_eqp:?}"
                    ));
                }

                let s_opens = stock_table_open_reads(&stock, s_root, sql);
                let f_opens = frank_table_open_reads(&frank, f_root, sql).await;
                let expected_opens = usize::from(!expect_covering);
                if s_opens != expected_opens {
                    failures.push(format!(
                        "[file={file_backed}] STOCK ORACLE SANITY `{sql}`: stock table opens={s_opens}, expected={expected_opens} (eqp={s_eqp:?})"
                    ));
                }
                if f_opens != s_opens {
                    failures.push(format!(
                        "[file={file_backed}] TABLE OPENS `{sql}`: frank={f_opens} vs stock={s_opens} (frank_eqp={f_eqp:?}, stock_eqp={s_eqp:?})"
                    ));
                }

                let s_rows = stock_rows(&stock, sql);
                let f_rows = frank_rows(&frank, sql).await;
                if f_rows != s_rows {
                    failures.push(format!(
                        "[file={file_backed}] ROWS `{sql}`:\n  frank: {f_rows:?}\n  stock: {s_rows:?}"
                    ));
                }
            }
            frank.close().await.expect("frank close");
        }
        assert!(
            failures.is_empty(),
            "{} bd-kr65j failures:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

#[test]
fn edge_cases_nulls_boundaries_params_and_limits_match_stock() {
    let queries: &[&str] = &[
        // Empty and inverted ranges.
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 20 AND 10 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 50 AND 60 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k < -100 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k > 1000 ORDER BY k DESC",
        // NULLs must never leak into bounded DESC/ASC range queries, and must appear at the right end of unbounded walks.
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k <= 5 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k < 5 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k <= -10 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k < -10 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks ORDER BY k ASC",
        // Duplicate bounds on one side (`exact = false` in ordered_scan_key_bounds).
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k > 5 AND k >= 10 AND k <= 20 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= 10 AND k <= 25 AND k < 20 ORDER BY k DESC",
        // LIMIT and OFFSET.
        "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k DESC, s DESC LIMIT 3 OFFSET 2",
        "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN 10 AND 20 ORDER BY k ASC, s ASC LIMIT 3 OFFSET 2",
        "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k <= 20 ORDER BY k DESC, s DESC LIMIT 4",
        // Cross-type / float bounds on INTEGER column.
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= 10.5 AND k <= 19.5 ORDER BY k DESC",
        "SELECT k FROM t2 INDEXED BY t2_ks WHERE k >= '10' AND k <= '20' ORDER BY k DESC",
    ];

    let param_cases: &[(&str, &[SqliteValue], &[rusqlite::types::Value])] = &[
        (
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k BETWEEN ?1 AND ?2 ORDER BY k DESC, s DESC",
            &[SqliteValue::Integer(10), SqliteValue::Integer(20)],
            &[
                rusqlite::types::Value::Integer(10),
                rusqlite::types::Value::Integer(20),
            ],
        ),
        (
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k >= ?1 AND k <= ?2 ORDER BY k DESC, s DESC LIMIT 4 OFFSET 1",
            &[SqliteValue::Integer(10), SqliteValue::Integer(20)],
            &[
                rusqlite::types::Value::Integer(10),
                rusqlite::types::Value::Integer(20),
            ],
        ),
        (
            "SELECT k FROM t2 INDEXED BY t2_ks WHERE k <= ?1 ORDER BY k DESC",
            &[SqliteValue::Null],
            &[rusqlite::types::Value::Null],
        ),
        (
            "SELECT k, s FROM t2 INDEXED BY t2_ks WHERE k = ?1 AND s BETWEEN ?2 AND ?3 ORDER BY s DESC",
            &[
                SqliteValue::Integer(10),
                SqliteValue::Text("s10_a".into()),
                SqliteValue::Text("s10_z".into()),
            ],
            &[
                rusqlite::types::Value::Integer(10),
                rusqlite::types::Value::Text("s10_a".to_owned()),
                rusqlite::types::Value::Text("s10_z".to_owned()),
            ],
        ),
    ];

    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("bd_kr65j_edges.db");
        let frank = Connection::open(path.to_str().expect("utf8"))
            .await
            .expect("frank open");
        for sql in SETUP {
            stock.execute(sql, []).expect("stock setup");
            frank.execute(sql).await.expect("frank setup");
        }
        let f_root = frank_table_root(&frank, "t2").await;
        let s_root = stock_table_root(&stock, "t2");

        for &sql in queries {
            assert_eq!(
                frank_rows(&frank, sql).await,
                stock_rows(&stock, sql),
                "rows mismatch for `{sql}`"
            );
            assert_eq!(
                frank_table_open_reads(&frank, f_root, sql).await,
                stock_table_open_reads(&stock, s_root, sql),
                "table opens mismatch for `{sql}`"
            );
        }
        for &(sql, f_params, s_params) in param_cases {
            assert_eq!(
                frank_rows_params(&frank, sql, f_params).await,
                stock_rows_params(&stock, sql, s_params),
                "param rows mismatch for `{sql}`"
            );
            assert_eq!(
                frank_table_open_reads(&frank, f_root, sql).await,
                stock_table_open_reads_params(&stock, s_root, sql, s_params),
                "param table opens mismatch for `{sql}`"
            );
        }
        frank.close().await.expect("close");
    });
}
