#![recursion_limit = "512"]

//! Stock-oracle differential keeper for bd-4hs1g:
//! A partial index whose predicate the query's WHERE implies (e.g. `CREATE INDEX
//! p_a ON p(a) WHERE c = 3` for `WHERE a = 10 AND c = 3` or `WHERE a IN (10, 20)
//! AND c = 3`, with or without `c` in the projection) must be planned and executed
//! as a COVERING index scan with zero table-cursor opens, matching SQLite 3.54.1.
//!
//! Negative shapes whose WHERE does NOT imply the partial predicate (`c = 4`,
//! `c > 2`, `OR` forms, non-matching literal types), whose projection/residual
//! needs uncovered columns (`pad`, `b = 100`), or whose predicate column cannot
//! be constant-propagated (`COLLATE NOCASE`, `BLOB` affinity, non-equality `c > 0`)
//! must keep the table read and match stock SQLite 3.54.1's plan and rows.

use std::fmt::Write as _;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::Value as RusqliteValue;

const SETUP: &[&str] = &[
    "CREATE TABLE p (
        id INTEGER PRIMARY KEY,
        a INTEGER,
        b INTEGER,
        c INTEGER,
        d TEXT,
        pad TEXT
    )",
    "CREATE INDEX p_a ON p (a) WHERE c = 3",
    "CREATE INDEX p_ab ON p (a, b) WHERE c = 3 AND d = 'ok'",
    "INSERT INTO p VALUES
        (1,  10, 100, 3, 'ok',  'pad1'),
        (2,  10, 200, 4, 'ok',  'pad2'),
        (3,  10, 5,   3, 'ok',  'pad3'),
        (4,  10, 5,   3, 'no',  'pad4'),
        (5,  20, 100, 3, 'ok',  'pad5'),
        (6,  20, 200, 2, 'ok',  'pad6'),
        (7,  20, 300, 5, 'ok',  'pad7'),
        (8,  25, 100, 3, 'ok',  'pad8'),
        (9,  30, 100, 3, 'no',  'pad9'),
        (10, 10, 100, NULL, 'ok', 'pad10'),
        (11, NULL, 100, 3, 'ok', 'pad11'),
        (12, 15, 5,   3, 'ok',  'pad12')",
    "CREATE TABLE pt (
        id INTEGER PRIMARY KEY,
        a INTEGER,
        c INTEGER,
        r REAL,
        n NUMERIC,
        t TEXT,
        tag TEXT COLLATE NOCASE,
        bl BLOB,
        pad TEXT
    )",
    "CREATE INDEX pt_r ON pt (a) WHERE r = 3",
    "CREATE INDEX pt_n ON pt (a) WHERE n = -5",
    "CREATE INDEX pt_t ON pt (a) WHERE t = 'active'",
    "CREATE INDEX pt_t_int ON pt (a) WHERE t = 3",
    "CREATE INDEX pt_c_03 ON pt (a) WHERE c = '03'",
    "CREATE INDEX pt_tag ON pt (a) WHERE tag = 'active'",
    "CREATE INDEX pt_bl ON pt (a) WHERE bl = 3",
    "INSERT INTO pt VALUES
        (1, 10, 3,   3,   -5, 'active', 'active', 3,    'p1'),
        (2, 10, 3,   3.0, -5, '3',      'ACTIVE', 3.0,  'p2'),
        (3, 10, 4,   4.0, -4, 'other',  'other',  4,    'p3'),
        (4, 20, 3,   3,   -5, 'active', 'Active', 3,    'p4'),
        (5, 20, '3', 3.0, -5, '3',      'ACTIVE', 3.0,  'p5')",
    "CREATE TABLE p_gt (
        id INTEGER PRIMARY KEY,
        a INTEGER,
        c INTEGER,
        pad TEXT
    )",
    "CREATE INDEX p_gt_a ON p_gt (a) WHERE c > 0",
    "INSERT INTO p_gt VALUES
        (1, 10, 1, 'g1'),
        (2, 10, 5, 'g2'),
        (3, 10, 0, 'g3'),
        (4, 20, 3, 'g4')",
];

fn fmt_frank_value(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(i) => format!("I({i})"),
        SqliteValue::Float(f) => format!("F({f:.12})"),
        SqliteValue::Text(s) => format!("T({s:?})"),
        SqliteValue::Blob(b) => format!("B({b:?})"),
    }
}

fn fmt_stock_value(v: &RusqliteValue) -> String {
    match v {
        RusqliteValue::Null => "NULL".to_owned(),
        RusqliteValue::Integer(i) => format!("I({i})"),
        RusqliteValue::Real(f) => format!("F({f:.12})"),
        RusqliteValue::Text(s) => format!("T({s:?})"),
        RusqliteValue::Blob(b) => format!("B({b:?})"),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank query failed for `{sql}`: {e}"))
        .into_iter()
        .map(|row| row.values().iter().map(fmt_frank_value).collect())
        .collect()
}

async fn frank_rows_params(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
) -> Vec<Vec<String>> {
    conn.query_with_params(sql, params)
        .await
        .unwrap_or_else(|e| panic!("frank param query failed for `{sql}`: {e}"))
        .into_iter()
        .map(|row| row.values().iter().map(fmt_frank_value).collect())
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare failed for `{sql}`: {e}"));
    let ncols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(ncols);
        for i in 0..ncols {
            out.push(fmt_stock_value(&row.get::<_, RusqliteValue>(i)?));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock query failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock row"))
    .collect()
}

fn stock_rows_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[RusqliteValue],
) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare failed for `{sql}`: {e}"));
    let ncols = stmt.column_count();
    stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        let mut out = Vec::with_capacity(ncols);
        for i in 0..ncols {
            out.push(fmt_stock_value(&row.get::<_, RusqliteValue>(i)?));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock param query failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock row"))
    .collect()
}

async fn frank_eqp(conn: &Connection, sql: &str) -> Vec<String> {
    conn.query(&format!("EXPLAIN QUERY PLAN {sql}"))
        .await
        .unwrap_or_else(|e| panic!("frank EQP failed for `{sql}`: {e}"))
        .into_iter()
        .map(|row| match &row.values()[3] {
            SqliteValue::Text(s) => s.to_string(),
            other => panic!("unexpected EQP detail: {other:?}"),
        })
        .collect()
}

fn stock_eqp(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap_or_else(|e| panic!("stock EQP prepare failed for `{sql}`: {e}"));
    stmt.query_map([], |row| row.get::<_, String>(3))
        .unwrap_or_else(|e| panic!("stock EQP failed for `{sql}`: {e}"))
        .map(|r| r.expect("stock eqp row"))
        .collect()
}

fn stock_eqp_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[RusqliteValue],
) -> Vec<String> {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap_or_else(|e| panic!("stock EQP params prepare failed for `{sql}`: {e}"));
    stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        row.get::<_, String>(3)
    })
    .unwrap_or_else(|e| panic!("stock EQP params failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock eqp row"))
    .collect()
}

async fn frank_table_rootpage(conn: &Connection, table: &str) -> i64 {
    let rows = conn
        .query(&format!(
            "SELECT rootpage FROM sqlite_master WHERE type='table' AND name='{table}'"
        ))
        .await
        .expect("frank rootpage");
    match &rows[0].values()[0] {
        SqliteValue::Integer(r) => *r,
        other => panic!("unexpected rootpage: {other:?}"),
    }
}

fn stock_table_rootpage(conn: &rusqlite::Connection, table: &str) -> i64 {
    conn.query_row(
        &format!("SELECT rootpage FROM sqlite_master WHERE type='table' AND name='{table}'"),
        [],
        |row| row.get::<_, i64>(0),
    )
    .expect("stock rootpage")
}

async fn frank_table_open_reads(conn: &Connection, sql: &str, table_root: i64) -> usize {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap_or_else(|e| panic!("frank EXPLAIN failed for `{sql}`: {e}"))
        .into_iter()
        .filter(|row| {
            matches!(&row.values()[1], SqliteValue::Text(op) if op.as_str() == "OpenRead")
                && matches!(&row.values()[3], SqliteValue::Integer(p2) if *p2 == table_root)
        })
        .count()
}

async fn frank_table_open_reads_params(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
    table_root: i64,
) -> usize {
    conn.query_with_params(&format!("EXPLAIN {sql}"), params)
        .await
        .unwrap_or_else(|e| panic!("frank EXPLAIN params failed for `{sql}`: {e}"))
        .into_iter()
        .filter(|row| {
            matches!(&row.values()[1], SqliteValue::Text(op) if op.as_str() == "OpenRead")
                && matches!(&row.values()[3], SqliteValue::Integer(p2) if *p2 == table_root)
        })
        .count()
}

fn stock_table_open_reads(conn: &rusqlite::Connection, sql: &str, table_root: i64) -> usize {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("stock EXPLAIN prepare failed for `{sql}`: {e}"));
    stmt.query_map([], |row| {
        Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?))
    })
    .unwrap_or_else(|e| panic!("stock EXPLAIN failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock explain row"))
    .filter(|(op, p2)| op == "OpenRead" && *p2 == table_root)
    .count()
}

fn stock_table_open_reads_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[RusqliteValue],
    table_root: i64,
) -> usize {
    let mut stmt = conn
        .prepare(&format!("EXPLAIN {sql}"))
        .unwrap_or_else(|e| panic!("stock EXPLAIN params prepare failed for `{sql}`: {e}"));
    stmt.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?))
    })
    .unwrap_or_else(|e| panic!("stock EXPLAIN params failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock explain row"))
    .filter(|(op, p2)| op == "OpenRead" && *p2 == table_root)
    .count()
}

struct Case {
    table: &'static str,
    sql: &'static str,
    /// `true` => stock uses `USING COVERING INDEX` with 0 table opens;
    /// `false` => stock opens the table cursor (1 table open) and does NOT use a covering index.
    expect_covering: bool,
    /// `true` => row order is deterministic (`ORDER BY` or single-row/agg) so compare ordered;
    /// `false` => compare as sorted multisets.
    ordered: bool,
}

fn covering_cases() -> &'static [Case] {
    &[
        // --- Equality forms on p_a(a) WHERE c = 3 ---
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, id FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, id, c, typeof(c) FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c + 10 FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a = 10 AND 3 = c",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE c = 3 AND a = 10",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p AS q WHERE q.a = 10 AND q.c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p INDEXED BY p_a WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        // --- IN and OR-chain forms on p_a(a) WHERE c = 3 ---
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a IN (10, 20) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, id FROM p WHERE a IN (10, 20) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10, 20) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, id, c, typeof(c) FROM p WHERE a IN (10, 20, 999) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE (a = 10 OR a = 20) AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10, 20) AND c = 3 ORDER BY a DESC",
            expect_covering: true,
            ordered: true,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10, 20) AND c = 3 ORDER BY a ASC",
            expect_covering: true,
            ordered: true,
        },
        // --- Compound partial predicate p_ab(a, b) WHERE c = 3 AND d = 'ok' ---
        Case {
            table: "p",
            sql: "SELECT a, b, c, d FROM p WHERE a = 10 AND b = 5 AND c = 3 AND d = 'ok'",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c, d FROM p WHERE a IN (10, 20) AND c = 3 AND d = 'ok'",
            expect_covering: true,
            ordered: false,
        },
        // --- Range, full partial scan, ORDER BY, aggregates ---
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a BETWEEN 5 AND 25 AND c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a BETWEEN 5 AND 25 AND c = 3 ORDER BY a DESC",
            expect_covering: true,
            ordered: true,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE c = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE c = 3 ORDER BY a DESC",
            expect_covering: true,
            ordered: true,
        },
        Case {
            table: "p",
            sql: "SELECT count(*) FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: true,
        },
        Case {
            table: "p",
            sql: "SELECT count(*), sum(a), sum(c) FROM p WHERE a = 10 AND c = 3",
            expect_covering: true,
            ordered: true,
        },
        Case {
            table: "p",
            sql: "SELECT count(*) FROM p WHERE a IN (10, 20) AND c = 3",
            expect_covering: true,
            ordered: true,
        },
        // --- Affinity & literal variety (REAL, NUMERIC, TEXT BINARY, cross-type) ---
        Case {
            table: "pt",
            sql: "SELECT a, r, typeof(r) FROM pt WHERE a = 10 AND r = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "pt",
            sql: "SELECT a, n, typeof(n) FROM pt WHERE a = 10 AND n = -5",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "pt",
            sql: "SELECT a, t, typeof(t) FROM pt WHERE a = 10 AND t = 'active'",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "pt",
            sql: "SELECT a, t, typeof(t) FROM pt WHERE a = 10 AND t = 3",
            expect_covering: true,
            ordered: false,
        },
        Case {
            table: "pt",
            sql: "SELECT a, c, typeof(c) FROM pt WHERE a = 10 AND c = '03'",
            expect_covering: true,
            ordered: false,
        },
    ]
}

fn negative_cases() -> &'static [Case] {
    &[
        // --- WHERE does NOT imply partial predicate (must NOT use p_a; SCAN p) ---
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c = 4",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a = 10 AND c = 4",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c > 2",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10, 20) AND c = 4",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a IN (10, 20) AND c > 2",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c != 3",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c IS NULL",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE (a = 10 AND c = 3) OR c = 4",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE (a = 10 AND c = 3) OR (a = 20 AND c = 4)",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c = 3.0",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c FROM p WHERE a = 10 AND c = '3'",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10",
            expect_covering: false,
            ordered: false,
        },
        // --- Uncovered projection or uncovered residual (partial index OK, NOT covering) ---
        Case {
            table: "p",
            sql: "SELECT a, pad FROM p WHERE a = 10 AND c = 3",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a, c, pad FROM p WHERE a IN (10, 20) AND c = 3",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p",
            sql: "SELECT a FROM p WHERE a = 10 AND c = 3 AND b = 100",
            expect_covering: false,
            ordered: false,
        },
        // --- Non-propagatable collation/affinity or non-equality predicate (NOT covering) ---
        Case {
            table: "pt",
            sql: "SELECT a, tag FROM pt WHERE a = 10 AND tag = 'active'",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "pt",
            sql: "SELECT a, bl, typeof(bl) FROM pt WHERE a = 10 AND bl = 3",
            expect_covering: false,
            ordered: false,
        },
        Case {
            table: "p_gt",
            sql: "SELECT a FROM p_gt WHERE a = 10 AND c > 0",
            expect_covering: false,
            ordered: false,
        },
    ]
}

async fn check_cases(cases: &[Case], file_backed: bool) {
    let dir = tempfile::tempdir().expect("temp dir");
    let fconn = if file_backed {
        let path = dir.path().join("bd_4hs1g_frank.db");
        Connection::open(path.to_str().unwrap())
            .await
            .expect("open frank file")
    } else {
        Connection::open(":memory:").await.expect("open frank mem")
    };
    let sconn = if file_backed {
        let path = dir.path().join("bd_4hs1g_stock.db");
        rusqlite::Connection::open(path).expect("open stock file")
    } else {
        rusqlite::Connection::open_in_memory().expect("open stock mem")
    };

    for sql in SETUP {
        fconn
            .execute(sql)
            .await
            .unwrap_or_else(|e| panic!("frank setup `{sql}`: {e}"));
        sconn
            .execute(sql, [])
            .unwrap_or_else(|e| panic!("stock setup `{sql}`: {e}"));
    }

    let mut failures = Vec::new();
    for c in cases {
        let f_root = frank_table_rootpage(&fconn, c.table).await;
        let s_root = stock_table_rootpage(&sconn, c.table);

        let f_eqp = frank_eqp(&fconn, c.sql).await;
        let s_eqp = stock_eqp(&sconn, c.sql);
        let f_opens = frank_table_open_reads(&fconn, c.sql, f_root).await;
        let s_opens = stock_table_open_reads(&sconn, c.sql, s_root);

        let mut f_rows = frank_rows(&fconn, c.sql).await;
        let mut s_rows = stock_rows(&sconn, c.sql);
        if !c.ordered {
            f_rows.sort();
            s_rows.sort();
        }

        // Sanity-check our expectations against live stock SQLite 3.54.1 first.
        let s_is_covering = s_eqp.iter().any(|l| l.contains("USING COVERING INDEX"));
        if s_is_covering != c.expect_covering {
            failures.push(format!(
                "[file={file_backed}] STOCK SANITY `{}`: expect_covering={} but stock_eqp={s_eqp:?}",
                c.sql, c.expect_covering
            ));
        }
        let expected_opens = usize::from(!c.expect_covering);
        if s_opens != expected_opens {
            failures.push(format!(
                "[file={file_backed}] STOCK OPENS SANITY `{}`: expected={expected_opens} stock_opens={s_opens} stock_eqp={s_eqp:?}",
                c.sql
            ));
        }

        if f_eqp != s_eqp {
            failures.push(format!(
                "[file={file_backed}] EQP `{}`:\n  frank: {f_eqp:?}\n  stock: {s_eqp:?}",
                c.sql
            ));
        }
        if f_opens != s_opens {
            failures.push(format!(
                "[file={file_backed}] TABLE OPENS `{}`: frank={f_opens} vs stock={s_opens} (frank_eqp={f_eqp:?}, stock_eqp={s_eqp:?})",
                c.sql
            ));
        }
        if f_rows != s_rows {
            failures.push(format!(
                "[file={file_backed}] ROWS `{}`:\n  frank: {f_rows:?}\n  stock: {s_rows:?}",
                c.sql
            ));
        }
    }

    fconn.close().await.expect("frank close");

    if !failures.is_empty() {
        let mut msg = format!("{} bd-4hs1g failures:\n", failures.len());
        for f in &failures {
            let _ = writeln!(msg, "{f}");
        }
        panic!("{msg}");
    }
}

#[test]
fn partial_index_implied_by_where_is_covering_like_stock() {
    asupersync::test_utils::run_test(|| async {
        check_cases(covering_cases(), false).await;
        check_cases(covering_cases(), true).await;
    });
}

#[test]
fn partial_index_negative_shapes_keep_table_read_like_stock() {
    asupersync::test_utils::run_test(|| async {
        check_cases(negative_cases(), false).await;
        check_cases(negative_cases(), true).await;
    });
}

#[test]
fn partial_index_parameterized_covering_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let fconn = Connection::open(":memory:").await.expect("frank mem");
        let sconn = rusqlite::Connection::open_in_memory().expect("stock mem");
        for sql in SETUP {
            fconn.execute(sql).await.expect("frank setup");
            sconn.execute(sql, []).expect("stock setup");
        }

        let f_root = frank_table_rootpage(&fconn, "p").await;
        let s_root = stock_table_rootpage(&sconn, "p");

        let sql = "SELECT a, c, typeof(c) FROM p WHERE a = ?1 AND c = 3";
        let f_params = [SqliteValue::Integer(10)];
        let s_params = [RusqliteValue::Integer(10)];

        let f_eqp = frank_eqp(&fconn, sql).await;
        let s_eqp = stock_eqp_params(&sconn, sql, &s_params);
        assert_eq!(f_eqp, s_eqp, "EQP mismatch for parameterized `{sql}`");
        assert!(
            s_eqp.iter().any(|l| l.contains("USING COVERING INDEX")),
            "stock sanity: expected covering index for `{sql}`, got {s_eqp:?}"
        );

        let f_opens = frank_table_open_reads_params(&fconn, sql, &f_params, f_root).await;
        let s_opens = stock_table_open_reads_params(&sconn, sql, &s_params, s_root);
        assert_eq!(s_opens, 0, "stock should open 0 table cursors for `{sql}`");
        assert_eq!(
            f_opens, s_opens,
            "frank opened {f_opens} table cursors for `{sql}`, expected 0"
        );

        let mut f_rows = frank_rows_params(&fconn, sql, &f_params).await;
        let mut s_rows = stock_rows_params(&sconn, sql, &s_params);
        f_rows.sort();
        s_rows.sort();
        assert_eq!(f_rows, s_rows, "row mismatch for `{sql}`");

        fconn.close().await.expect("frank close");
    });
}

/// Regression test for partial-index + equality-prefix conjunct overlap:
/// When a partial index's `WHERE` predicate pins the index's leading key column
/// (e.g. `CREATE INDEX idx_jobs_pending ON jobs(status, priority DESC, submitted_at ASC)
/// WHERE status = 'pending'`), querying `WHERE status = 'pending' AND submitted_at <= ?1`
/// must NOT double-count `status = 'pending'` as satisfying both the partial predicate and
/// the equality prefix while silently dropping the residual `submitted_at <= ?1` filter in
/// either aggregate seek (`COUNT(*)`, `MIN`, `MAX`) or `ORDER BY` index-prefix plans.
#[test]
fn partial_index_overlapping_prefix_retains_residual_predicates_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let fconn = Connection::open(":memory:").await.expect("frank mem");
        let sconn = rusqlite::Connection::open_in_memory().expect("stock mem");

        let setup = [
            "CREATE TABLE jobs (
                job_id INTEGER PRIMARY KEY,
                status TEXT NOT NULL,
                priority INTEGER NOT NULL,
                submitted_at INTEGER NOT NULL
            )",
            "CREATE INDEX idx_jobs_pending
                ON jobs(status, priority DESC, submitted_at ASC)
                WHERE status = 'pending'",
            "INSERT INTO jobs VALUES
                (1, 'pending',   10, 1000),
                (2, 'pending',    5, 5000),
                (3, 'completed', 20,  500),
                (4, 'pending',   10, 2000),
                (5, 'pending',    1, 9000)",
        ];
        for sql in setup {
            fconn.execute(sql).await.expect("frank setup");
            sconn.execute(sql, []).expect("stock setup");
        }

        let param_queries = [
            "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND submitted_at <= ?1",
            "SELECT MIN(submitted_at), MAX(submitted_at) FROM jobs WHERE status = 'pending' AND submitted_at <= ?1",
            "SELECT job_id, priority, submitted_at FROM jobs WHERE status = 'pending' AND submitted_at <= ?1 ORDER BY priority DESC, submitted_at ASC",
            "SELECT job_id FROM jobs WHERE status = 'pending' AND submitted_at <= ?1 ORDER BY priority DESC, submitted_at ASC, job_id ASC",
        ];
        for cutoff in [500_i64, 1000, 1500, 2000, 5000, 10000] {
            let f_params = [SqliteValue::Integer(cutoff)];
            let s_params = [RusqliteValue::Integer(cutoff)];
            for sql in param_queries {
                let f_rows = frank_rows_params(&fconn, sql, &f_params).await;
                let s_rows = stock_rows_params(&sconn, sql, &s_params);
                assert_eq!(
                    f_rows, s_rows,
                    "partial-index overlap mismatch for `{sql}` with ?1={cutoff}"
                );
            }
        }

        let literal_queries = [
            "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND submitted_at <= 1500",
            "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND submitted_at <= 500",
            "SELECT job_id, priority, submitted_at FROM jobs WHERE status = 'pending' AND submitted_at <= 2000 ORDER BY priority DESC, submitted_at ASC",
            "SELECT COUNT(*) FROM jobs WHERE status = 'pending' AND status = 'completed'",
            "SELECT job_id FROM jobs WHERE status = 'pending' AND status = 'completed' ORDER BY priority DESC, submitted_at ASC",
        ];
        for sql in literal_queries {
            let f_rows = frank_rows(&fconn, sql).await;
            let s_rows = stock_rows(&sconn, sql);
            assert_eq!(f_rows, s_rows, "partial-index literal mismatch for `{sql}`");
        }

        fconn.close().await.expect("frank close");
    });
}
