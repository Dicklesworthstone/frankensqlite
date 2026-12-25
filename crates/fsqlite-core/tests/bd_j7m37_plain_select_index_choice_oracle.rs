//! bd-j7m37: a plain equality SELECT with several indexes led by the probed
//! column must choose the same index as stock SQLite 3.54.1 (covering over
//! non-covering, LogEst loop cost, newest on tie, fully-pinned UNIQUE shortcut),
//! matching both `EXPLAIN QUERY PLAN` (including `USING COVERING INDEX`),
//! zero table `OpenRead`s when covering, and exact unordered row order.
//!
//! Compares FrankenSQLite live against bundled `rusqlite` (SQLite 3.54.1) on:
//! 1. Targeted schemas covering: covering-beats-first, LogEst width tie
//!    (newest wins over narrower raw width), fully-pinned UNIQUE shortcut,
//!    covering `SELECT *`, expression projections, `REAL` affinity covering
//!    reads, flipped `1 = a` with `LIMIT`, multi-column equality `a = 0 AND b = 1`,
//!    and negative controls (`INDEXED BY`, `NOT INDEXED`, single index).
//!    Tested across `:memory:` and file-backed, ad hoc and prepared, and
//!    `PRAGMA fsqlite.parity_cert_strict` OFF and ON.
//! 2. 1,500 randomized schemas x 6 unordered plain-SELECT shapes (9,000 live
//!    comparisons against bundled SQLite 3.54.1): exact EQP detail string,
//!    exact unordered row order, zero table `OpenRead`s when stock uses a
//!    covering index, plus prepared execution every 5th schema and file-backed
//!    execution every 15th schema.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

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

async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(stmt) => stmt.query().await,
            Err(err) => Err(err),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|err| err.to_string())
}

/// The lines of a plan, without the type that `tag_f` and `tag_r` prepend.
fn plan_details(rows: &[Vec<String>]) -> Vec<String> {
    rows.iter()
        .filter_map(|row| row.last()?.strip_prefix("text:"))
        .map(str::to_owned)
        .collect()
}

fn eqp_detail_r(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let rows = rq(conn, &format!("EXPLAIN QUERY PLAN {sql}"))?;
    Ok(plan_details(&rows))
}

async fn eqp_detail_f(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let rows = fq(conn, &format!("EXPLAIN QUERY PLAN {sql}"), false).await?;
    Ok(plan_details(&rows))
}

async fn table_open_read_count(conn: &Connection, sql: &str, table_name: &str) -> usize {
    let rows = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .expect("EXPLAIN should succeed");
    rows.iter()
        .filter(|row| {
            let opcode = row.values().get(1).and_then(SqliteValue::as_text);
            let p4 = row.values().get(5).and_then(SqliteValue::as_text);
            opcode == Some("OpenRead") && p4.is_some_and(|p4| p4.eq_ignore_ascii_case(table_name))
        })
        .count()
}

const TARGETED_SETUP: &str = "\
CREATE TABLE t (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    w TEXT,
    x REAL,
    c TEXT COLLATE NOCASE,
    d INTEGER
);
CREATE INDEX idx_ab ON t(a, b);
CREATE INDEX idx_aw ON t(a, w);
CREATE INDEX idx_ax ON t(a, x);
CREATE INDEX idx_ac ON t(a, c);
CREATE INDEX idx_ad ON t(a, d DESC);
INSERT INTO t VALUES
    (1, 0, 5, 'w3', 5,   'k30', 10),
    (2, 0, 1, 'w1', 1.5, 'K30', 40),
    (3, 0, 4, 'w4', 4,   'k00', 20),
    (4, 0, 2, 'w2', 2.5, 'K00', 50),
    (5, 0, 3, 'w5', 3,   'k10', 30),
    (6, 1, 9, 'w9', 9,   'z99', 90),
    (7, 1, 2, 'w0', 0.5, 'a00', 10),
    (8, 1, 5, 'w5', 5.0, 'm55', 50),
    (9, 1, 1, 'w8', 8,   'b11', 20);

CREATE TABLE t2 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT COLLATE NOCASE,
    d VARCHAR(24)
);
CREATE INDEX i2_ac ON t2(a, c);
CREATE INDEX i2_abc ON t2(a, b, c);
INSERT INTO t2 VALUES
    (1, 0, 2, 'k30', 'd1'),
    (2, 0, 1, 'K30', 'd2'),
    (3, 0, 3, 'k00', 'd3'),
    (4, 0, 1, 'K00', 'd4'),
    (5, 1, 9, 'q',   'd5');

CREATE TABLE t3 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    c TEXT COLLATE NOCASE
);
CREATE UNIQUE INDEX u3 ON t3(a);
CREATE INDEX i3_ac ON t3(a, c);
INSERT INTO t3 VALUES (1, 0, 'k'), (2, 1, 'K');

CREATE TABLE t4 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT
);
CREATE INDEX i4_ab ON t4(a, b);
CREATE INDEX i4_abc ON t4(a, b, c);
INSERT INTO t4 VALUES
    (1, 0, 3, 'z'),
    (2, 0, 1, 'm'),
    (3, 0, 2, 'a'),
    (4, 0, 1, 'b');

CREATE TABLE t5 (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c TEXT
);
CREATE INDEX i5_ac ON t5(a, c);
CREATE INDEX i5_ab ON t5(a, b);
INSERT INTO t5 VALUES
    (1, 0, 1, 'z'),
    (2, 0, 2, 'a'),
    (3, 0, 1, 'b');

-- bd-8uxe0: the UNIQUE index of the key is older and starts with `a` too.
CREATE TABLE p (
    a TEXT NOT NULL,
    b INTEGER NOT NULL,
    c TEXT,
    d TEXT,
    e TEXT,
    PRIMARY KEY (a, b)
);
CREATE INDEX p_acd ON p(a, c, d);
INSERT INTO p VALUES
    ('x', 1, 'c5', 'd3', 'e1'),
    ('x', 2, 'c6', 'd1', 'e1'),
    ('x', 3, 'c5', 'd1', 'e2'),
    ('x', 4, 'c4', 'd2', NULL),
    ('x', 5, 'c5', 'd2', NULL),
    ('x', 6, 'c5', 'd0', 'e1'),
    ('x', 7, NULL, 'd4', 'e1'),
    ('y', 1, 'c5', 'd1', 'e1');

CREATE TABLE q (
    id INTEGER PRIMARY KEY,
    a INTEGER,
    b INTEGER,
    c INTEGER,
    d INTEGER,
    e INTEGER
);
CREATE INDEX q_ab ON q(a, b);
CREATE INDEX q_acd ON q(a, c, d);
CREATE INDEX q_adc ON q(a, d DESC, c);
CREATE INDEX q_part ON q(a, b, e) WHERE d IS NOT NULL;
INSERT INTO q VALUES
    (1, 1, 5, 3, 4, 7),
    (2, 1, 4, 3, 4, 8),
    (3, 1, 3, 2, 4, 7),
    (4, 1, 2, 3, 5, 9),
    (5, 1, 1, 3, NULL, 7),
    (6, 2, 5, 3, 4, 7);

CREATE TABLE s (id INTEGER PRIMARY KEY, a INTEGER, e INTEGER, f INTEGER);
CREATE INDEX s_a ON s(a);
CREATE INDEX s_e ON s(e);
INSERT INTO s VALUES
    (1, 1, 5, 3), (2, 1, 2, 1), (3, 1, 1, 4), (4, 2, 5, 4), (5, 1, 5, 4);
";

const TARGETED_CASES: &[(&str, &str)] = &[
    // Covering beats first index; row order follows the covering index.
    ("t", "SELECT c FROM t WHERE a = 0"),
    ("t", "SELECT id, c FROM t WHERE a = 0"),
    ("t", "SELECT a, c FROM t WHERE a = 0"),
    ("t", "SELECT b FROM t WHERE a = 0"),
    ("t", "SELECT w FROM t WHERE a = 0"),
    ("t", "SELECT x FROM t WHERE a = 0"),
    ("t", "SELECT d FROM t WHERE a = 0"),
    ("t", "SELECT id FROM t WHERE a = 0"),
    ("t", "SELECT a, rowid FROM t WHERE a = 0"),
    ("t", "SELECT a + 1 FROM t WHERE a = 0"),
    // Flipped equality + LIMIT.
    ("t", "SELECT c, a FROM t WHERE 1 = a LIMIT 3"),
    ("t", "SELECT d, a FROM t WHERE 1 = a LIMIT 3"),
    // Non-covering: narrowest on LogEst scale, newest on tie.
    ("t", "SELECT * FROM t WHERE a = 0"),
    ("t", "SELECT b, c FROM t WHERE a = 0"),
    // LogEst width tie: newer (a, b, c) beats older (a, c).
    ("t2", "SELECT c FROM t2 WHERE a = 0"),
    ("t2", "SELECT id, c FROM t2 WHERE a = 0"),
    ("t2", "SELECT id FROM t2 WHERE a = 0"),
    ("t2", "SELECT d FROM t2 WHERE a = 0"),
    // Fully pinned UNIQUE index wins even when another index covers.
    ("t3", "SELECT c FROM t3 WHERE a = 0"),
    ("t3", "SELECT a FROM t3 WHERE a = 0"),
    ("t3", "SELECT * FROM t3 WHERE a = 0"),
    // Covering SELECT * (all non-IPK columns in i4_abc).
    ("t4", "SELECT * FROM t4 WHERE a = 0"),
    ("t4", "SELECT id, a, b, c FROM t4 WHERE a = 0"),
    ("t4", "SELECT b FROM t4 WHERE a = 0"),
    // Multi-column equality picks the 2-column pinned index.
    ("t5", "SELECT c FROM t5 WHERE a = 0 AND b = 1"),
    ("t5", "SELECT id, a, b FROM t5 WHERE a = 0 AND b = 1"),
    // Explicit index hints must remain authoritative (negative controls).
    ("t", "SELECT c FROM t INDEXED BY idx_ab WHERE a = 0"),
    ("t", "SELECT c FROM t NOT INDEXED WHERE a = 0"),
    // bd-8uxe0: a condition no index serves must not decide the index. The
    // one that pins two columns wins over the UNIQUE one that pins one.
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e = 'e1'",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e <> 'e1'",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e IS NULL",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e IS NOT NULL",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e IN ('e1', 'e2')",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e > 'e1'",
    ),
    (
        "p",
        "SELECT b FROM p WHERE e = 'e1' AND 'c5' = c AND a = 'x'",
    ),
    (
        "p",
        "SELECT * FROM p WHERE a = 'x' AND c = 'c5' AND (e = 'e1' OR e = 'e2')",
    ),
    (
        "p",
        "SELECT b FROM p WHERE a = 'x' AND c = 'c5' AND e <> 'e1' LIMIT 1",
    ),
    ("p", "SELECT b FROM p WHERE a = 'x' AND e <> 'e1'"),
    (
        "p",
        "SELECT d FROM p WHERE a = 'x' AND c = 'c5' AND d <> 'd1'",
    ),
    // The whole UNIQUE key is still one row.
    ("p", "SELECT c FROM p WHERE a = 'x' AND b = 3 AND c = 'c5'"),
    // A descending key column pins as an ascending one does.
    ("q", "SELECT b FROM q WHERE a = 1 AND d = 4 AND b <> 9"),
    (
        "q",
        "SELECT b FROM q WHERE a = 1 AND d = 4 AND c = 3 AND b <> 9",
    ),
    // `c <> 9` proves nothing about `d`, `d <> 1` proves the partial index.
    ("q", "SELECT c FROM q WHERE a = 1 AND b = 4 AND c <> 9"),
    (
        "q",
        "SELECT c FROM q WHERE a = 1 AND b = 4 AND e = 8 AND d <> 1",
    ),
    // One column each: the newest index, whatever the list on `e` would find.
    ("s", "SELECT f FROM s WHERE a = 1 AND e = 5 AND f <> 2"),
    ("s", "SELECT f FROM s WHERE a = 1 AND e IN (1, 5)"),
    // A hint stays authoritative beside a leftover condition.
    (
        "p",
        "SELECT b FROM p INDEXED BY sqlite_autoindex_p_1 WHERE a = 'x' AND c = 'c5' AND e = 'e1'",
    ),
];

/// Stock seeks these by a range, a list or IS NULL behind the equality. Our
/// program may seek the equality alone, but no other index is any better, so
/// it is the same one and the rows keep stock's order.
const SAME_INDEX_CASES: &[&str] = &[
    "SELECT b FROM p WHERE a = 'x' AND c > 'c4' AND e <> 'e2'",
    "SELECT b FROM p WHERE a = 'x' AND c BETWEEN 'c4' AND 'c5' AND e <> 'e2'",
    "SELECT b FROM p WHERE a = 'x' AND c IS NULL AND e = 'e1'",
    "SELECT b FROM p WHERE a = 'x' AND c IN ('c6', 'c4', 'c5') AND e = 'e1'",
    "SELECT b FROM p INDEXED BY p_acd WHERE a = 'x' AND c > 'c4' AND e <> 'e2'",
    "SELECT b FROM q WHERE a = 1 AND c IS NULL",
    "SELECT b FROM q WHERE a = 1 AND d IS NOT NULL AND b + 0 > 1",
];

/// What a plan detail says before the key terms: the scan and the index.
fn index_of(detail: &str) -> &str {
    detail.split(" (").next().unwrap_or(detail)
}

#[test]
fn plain_select_index_choice_targeted_cases() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for strict in [false, true] {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) = if file_backed {
                    (
                        Connection::open(
                            dir.path().join(format!("f_{strict}.db")).to_str().unwrap(),
                        )
                        .await
                        .unwrap(),
                        rusqlite::Connection::open(dir.path().join(format!("r_{strict}.db")))
                            .unwrap(),
                    )
                } else {
                    (
                        Connection::open(":memory:").await.unwrap(),
                        rusqlite::Connection::open_in_memory().unwrap(),
                    )
                };
                f.execute_batch(TARGETED_SETUP).await.unwrap();
                r.execute_batch(TARGETED_SETUP).unwrap();
                if strict {
                    f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                        .await
                        .unwrap();
                }

                for &(table_name, sql) in TARGETED_CASES {
                    let stock_eqp = eqp_detail_r(&r, sql);
                    let frank_eqp = eqp_detail_f(&f, sql).await;
                    if frank_eqp != stock_eqp {
                        diffs.push(format!(
                            "[EQP] strict={strict} file={file_backed} `{sql}`: \
                             fsqlite={frank_eqp:?}, stock={stock_eqp:?}"
                        ));
                    }

                    if stock_eqp
                        .as_ref()
                        .is_ok_and(|rows| rows.iter().any(|d| d.contains("USING COVERING INDEX")))
                    {
                        let opens = table_open_read_count(&f, sql, table_name).await;
                        if opens != 0 {
                            diffs.push(format!(
                                "[COVERING_OPEN] strict={strict} file={file_backed} `{sql}`: \
                                 table OpenRead count={opens}, expected 0 (stock_eqp={stock_eqp:?})"
                            ));
                        }
                    }

                    let stock_rows = rq(&r, sql);
                    for prepared in [false, true] {
                        let frank_rows = fq(&f, sql, prepared).await;
                        if frank_rows != stock_rows {
                            diffs.push(format!(
                                "[ROWS] strict={strict} file={file_backed} prepared={prepared} \
                                 `{sql}`: fsqlite={frank_rows:?}, stock={stock_rows:?}"
                            ));
                        }
                    }
                }
                for &sql in SAME_INDEX_CASES {
                    let stock_eqp = eqp_detail_r(&r, sql).unwrap();
                    let frank_eqp = eqp_detail_f(&f, sql).await.unwrap();
                    if frank_eqp
                        .iter()
                        .map(|d| index_of(d))
                        .ne(stock_eqp.iter().map(|d| index_of(d)))
                    {
                        diffs.push(format!(
                            "[INDEX] strict={strict} file={file_backed} `{sql}`: \
                             fsqlite={frank_eqp:?}, stock={stock_eqp:?}"
                        ));
                    }
                    let stock_rows = rq(&r, sql);
                    for prepared in [false, true] {
                        let frank_rows = fq(&f, sql, prepared).await;
                        if frank_rows != stock_rows {
                            diffs.push(format!(
                                "[ROWS] strict={strict} file={file_backed} prepared={prepared} \
                                 `{sql}`: fsqlite={frank_rows:?}, stock={stock_rows:?}"
                            ));
                        }
                    }
                }
                f.close().await.unwrap();
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Tables whose indexes, the oldest first, make stock seek more behind an
/// equality than our programs can. All have the columns `a` to `f`.
const PART_INDEXES: &[(&str, &[&str])] = &[
    ("k", &["k_e ON k(e)", "k_ac ON k(a, c)"]),
    ("k2", &["k2_ac ON k2(a, c)", "k2_e ON k2(e)"]),
    ("d", &["d_asc ON d(a, c)", "d_desc ON d(a, c DESC)"]),
    ("x", &["x_acd ON x(a, c, d)", "x_ad ON x(a, d)"]),
    ("w", &["w_e ON w(e)", "w_abc ON w(a, b, c)"]),
    ("u", &["u_ef ON u(e, f)", "u_ac ON u(a, c)"]),
    ("v", &["v_ed ON v(e DESC)", "v_ac ON v(a, c)"]),
    (
        "g",
        &[
            "g_adc ON g(a, d DESC, c)",
            "g_abe ON g(a, b, e) WHERE d IS NOT NULL",
        ],
    ),
];

/// The query, what stock seeks for it and what we seek.
const PART_CASES: &[(&str, &str, &str)] = &[
    // Of `k_ac` we would seek `a = 1` alone, which is no better than `e = 5`.
    (
        "SELECT b FROM k WHERE a = 1 AND c > 10 AND e = 5",
        "k_ac (a=? AND c>?)",
        "k_e (e=?)",
    ),
    (
        "SELECT b FROM k WHERE a = 1 AND c BETWEEN 3 AND 9 AND e = 5",
        "k_ac (a=? AND c>? AND c<?)",
        "k_e (e=?)",
    ),
    (
        "SELECT b FROM k2 WHERE a = 1 AND c > 10 AND e = 5",
        "k2_ac (a=? AND c>?)",
        "k2_e (e=?)",
    ),
    (
        "SELECT b FROM k WHERE a = 1 AND c > 10 AND e IN (3, 5)",
        "k_ac (a=? AND c>?)",
        "k_e (e=?)",
    ),
    (
        "SELECT b FROM v WHERE a = 1 AND c > 10 AND e = 5",
        "v_ac (a=? AND c>?)",
        "v_ed (e=?)",
    ),
    (
        "SELECT f FROM w WHERE a = 1 AND b > 1 AND c = 11 AND e = 5",
        "w_abc (a=? AND b>?)",
        "w_e (e=?)",
    ),
    // Two equalities are better than one of them and a range.
    (
        "SELECT b FROM u WHERE a = 1 AND c > 10 AND e = 5 AND f = 3",
        "u_ac (a=? AND c>?)",
        "u_ef (e=? AND f=?)",
    ),
    (
        "SELECT b FROM u WHERE a = 1 AND c = 11 AND e = 5 AND f > 1",
        "u_ef (e=? AND f>?)",
        "u_ac (a=? AND c=?)",
    ),
    (
        "SELECT f FROM w WHERE a = 1 AND b = 2 AND c > 10 AND e = 5",
        "w_abc (a=? AND b=? AND c>?)",
        "w_abc (a=? AND b=?)",
    ),
    // A program that seeks the range in another index beats a part of this.
    (
        "SELECT b FROM d WHERE a = 1 AND c > 15",
        "d_desc (a=? AND c>?)",
        "d_asc (a=? AND c>?)",
    ),
    // Of a range over a descending column we seek the equality before it.
    (
        "SELECT c FROM g WHERE a = 1 AND b = 2 AND e = 5 AND d > 1",
        "g_adc (a=? AND d>?)",
        "g_abe (a=? AND b=? AND e=?)",
    ),
    // Nothing better is left than the equality.
    (
        "SELECT b FROM d WHERE a = 1 AND c > 15 AND b = 1",
        "d_desc (a=? AND c>?)",
        "d_desc (a=?)",
    ),
    (
        "SELECT b FROM k WHERE a = 1 AND c > 10 AND e IN (3, 5) LIMIT 2",
        "k_ac (a=? AND c>?)",
        "k_ac (a=?)",
    ),
    // One range or one lookup of the row saved.
    (
        "SELECT c FROM x WHERE a = 1 AND d > 2 AND c <> 7",
        "x_ad (a=? AND d>?)",
        "COVERING x_acd (a=?)",
    ),
    // The probe for `name = 'b'` is not exact beside the same value under
    // another collation.
    (
        "SELECT note FROM r WHERE city = 'a' AND name = 'b' AND name = 'b' COLLATE BINARY",
        "r_name (name=?)",
        "r_city (city=?)",
    ),
];

/// Neighbours of those, all of which we seek as stock does.
const WHOLE_CASES: &[(&str, &str)] = &[
    (
        "SELECT b FROM k WHERE a = 1 AND c = 11 AND e = 5",
        "k_ac (a=? AND c=?)",
    ),
    ("SELECT b FROM k WHERE a = 1 AND e = 5", "k_e (e=?)"),
    (
        "SELECT b FROM k WHERE a = 1 AND c IS NULL AND e = 5",
        "k_e (e=?)",
    ),
    (
        "SELECT b FROM k WHERE a = 1 AND c IN (11, 13) AND e = 5",
        "k_e (e=?)",
    ),
    (
        "SELECT b FROM k WHERE a = 1 AND (c = 11 OR c = 13) AND e = 5",
        "k_e (e=?)",
    ),
    ("SELECT b FROM k2 WHERE a = 1 AND e = 5", "k2_e (e=?)"),
    // Its first key term descends.
    ("SELECT b FROM v WHERE a = 1 AND e = 5", "v_ed (e=?)"),
    (
        "SELECT b FROM x WHERE a = 1 AND d > 2",
        "x_ad (a=? AND d>?)",
    ),
    (
        "SELECT f FROM w WHERE a = 1 AND b = 2 AND c IN (11, 17) AND e = 5",
        "w_abc (a=? AND b=? AND c=?)",
    ),
    (
        "SELECT note FROM r WHERE city = 'a' AND name = 'b' AND name <> 'B' COLLATE BINARY",
        "r_name (name=?)",
    ),
    (
        "SELECT note FROM r WHERE city = 'a' AND name = 'b' \
         AND (name = 'b' COLLATE BINARY OR note = 'n4')",
        "r_name (name=?)",
    ),
    (
        "SELECT note FROM r WHERE city = 'a' AND name = 'b' COLLATE BINARY",
        "r_city (city=?)",
    ),
    // What is always true proves no partial index usable: `b` is NOT NULL.
    (
        "SELECT b FROM h WHERE a = 1 AND b IS NOT NULL",
        "h_ac (a=?)",
    ),
    ("SELECT b FROM h WHERE a = 1 AND b > 0", "h_a (a=?)"),
    (
        "SELECT b FROM h WHERE d = 1 AND id IS NOT NULL",
        "h_d (d=?)",
    ),
    ("SELECT b FROM h WHERE d = 1 AND id <> 0", "h_id (d=?)"),
];

fn part_setup() -> String {
    let rows: Vec<String> = (1..=120)
        .map(|id| {
            let c = if id % 7 == 0 {
                "NULL".to_owned()
            } else {
                (id % 20).to_string()
            };
            format!(
                "({id}, {}, {}, {c}, {}, {}, {})",
                id % 2,
                id % 3,
                id % 5,
                id % 6,
                id % 4
            )
        })
        .collect();
    let rows = rows.join(", ");
    let mut setup = String::new();
    for (table, indexes) in PART_INDEXES {
        setup.push_str(&format!(
            "CREATE TABLE {table}(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, \
             c INTEGER, d INTEGER, e INTEGER, f INTEGER);"
        ));
        for index in *indexes {
            setup.push_str(&format!("CREATE INDEX {index};"));
        }
        setup.push_str(&format!("INSERT INTO {table} VALUES {rows};"));
    }
    setup.push_str(
        "CREATE TABLE r(id INTEGER PRIMARY KEY, city TEXT, name TEXT COLLATE NOCASE, note TEXT);\
         CREATE INDEX r_city ON r(city);\
         CREATE INDEX r_name ON r(name);\
         INSERT INTO r VALUES (1, 'a', 'b', 'n1'), (2, 'a', 'B', 'n2'), (3, 'a', 'c', 'n3'), \
         (4, 'a', 'B', 'n4'), (5, 'x', 'b', 'n5'), (6, 'a', 'b', 'n6');\
         CREATE TABLE h(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER NOT NULL, c INTEGER, \
         d INTEGER);\
         CREATE INDEX h_ac ON h(a, c);\
         CREATE INDEX h_a ON h(a) WHERE b IS NOT NULL;\
         CREATE INDEX h_d ON h(d, c);\
         CREATE INDEX h_id ON h(d) WHERE id IS NOT NULL;\
         INSERT INTO h VALUES (1, 1, 5, 9, 1), (2, 1, 0, 3, 1), (3, 2, 7, 1, 1), (4, 1, 6, 5, 2), \
         (5, 1, 8, 1, 1);",
    );
    setup
}

/// The plan line of a search of `table`, from the short form above.
fn search_line(sql: &str, seek: &str) -> String {
    let table = sql
        .split_once(" FROM ")
        .and_then(|(_, rest)| rest.split(' ').next())
        .unwrap();
    match seek.strip_prefix("COVERING ") {
        Some(seek) => format!("SEARCH {table} USING COVERING INDEX {seek}"),
        None => format!("SEARCH {table} USING INDEX {seek}"),
    }
}

/// bd-8uxe0: stock's index is no gain where our program would seek less of it
/// than stock does and another index finds the rows as well by equalities.
/// Taking it all the same turned a lookup of a few rows into a walk through
/// everything with `a = 1`, or through the table.
#[test]
fn an_index_we_can_seek_only_in_part_does_not_replace_a_better_one() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let setup = part_setup();
        f.execute_batch(&setup).await.unwrap();
        r.execute_batch(&setup).unwrap();
        let mut diffs = Vec::new();
        let cases = PART_CASES
            .iter()
            .copied()
            .chain(WHOLE_CASES.iter().map(|&(sql, seek)| (sql, seek, seek)));
        for (sql, stocks, ours) in cases {
            assert_eq!(
                eqp_detail_r(&r, sql).unwrap(),
                [search_line(sql, stocks)],
                "stock: {sql}"
            );
            let plan = eqp_detail_f(&f, sql).await.unwrap();
            if plan != [search_line(sql, ours)] {
                diffs.push(format!("[EQP] `{sql}`: {plan:?}, expected {ours}"));
            }
            // Another index gives the same rows in another order.
            let is_same_index = index_of(stocks) == index_of(ours);
            let mut stock_rows = rq(&r, sql).unwrap();
            assert!(!stock_rows.is_empty(), "finds nothing: {sql}");
            if !is_same_index {
                stock_rows.sort();
            }
            for prepared in [false, true] {
                let mut our_rows = fq(&f, sql, prepared).await.unwrap();
                if !is_same_index {
                    our_rows.sort();
                }
                if our_rows != stock_rows {
                    diffs.push(format!(
                        "[ROWS] prepared={prepared} `{sql}`: {our_rows:?}, stock {stock_rows:?}"
                    ));
                }
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));

        // One prepared statement, run again with other values.
        for sql in [
            "SELECT id FROM k WHERE a = ?1 AND c > ?2 AND e = ?3",
            "SELECT id FROM k WHERE a = ?1 AND c = ?2 AND e = ?3",
            "SELECT id FROM w WHERE a = ?1 AND b = ?2 AND c > 3 AND e <> ?3",
        ] {
            let ours = f.prepare(sql).await.unwrap();
            let mut stocks = r.prepare(sql).unwrap();
            for values in [[1_i64, 2, 5], [0, 4, 4], [1, 11, 5], [0, 1, 0], [9, 9, 9]] {
                let bound = values.map(SqliteValue::Integer);
                let mut our_ids: Vec<i64> = ours
                    .query_with_params(&bound)
                    .await
                    .unwrap()
                    .iter()
                    .map(|row| row.values()[0].to_integer())
                    .collect();
                let mut stock_ids = stocks
                    .query_map(values, |row| row.get(0))
                    .unwrap()
                    .collect::<Result<Vec<i64>, _>>()
                    .unwrap();
                our_ids.sort_unstable();
                stock_ids.sort_unstable();
                assert_eq!(our_ids, stock_ids, "{sql} with {values:?}");
            }
        }
        f.close().await.unwrap();
    });
}

/// Conditions beside a partial index `WHERE d IS NOT NULL`.
const NOT_NULL_CONDITIONS: &[&str] = &[
    "d = 'x'",
    "'x' = d",
    "d <> 'z'",
    "d > 'a'",
    "d = n",
    "d = NULL",
    "d",
    "NOT d",
    "d IS NOT NULL",
    "(d IS NOT NULL) = 1",
    "d + 1 IS NOT NULL",
    "d IS NULL",
    "d IS 'x'",
    "d IS NOT 'z'",
    "d IS TRUE",
    "d IS NOT TRUE",
    "d IS FALSE",
    "(d IN ('x', 'y')) IS TRUE",
    "d IN ('x', 'y')",
    "d IN ('x')",
    "d IN (SELECT 'x')",
    "(d IN (SELECT 'x')) = 0",
    "(d IN ('x', 'y')) = 0",
    "d NOT IN ('z', 'y')",
    "d NOT IN ('z')",
    "d NOT IN ()",
    "d NOT IN (SELECT 'z')",
    "NOT (d IN ('z', 'y'))",
    "n IN ('x', d)",
    "d BETWEEN 'a' AND 'x'",
    "'m' BETWEEN d AND 'z'",
    "'m' BETWEEN 'a' AND d",
    "d NOT BETWEEN 'y' AND 'z'",
    "'a' NOT BETWEEN d AND 'b'",
    "(d BETWEEN 'y' AND 'z') = 0",
    "NOT (d BETWEEN 'y' AND 'z')",
    "d = 'x' OR d = 'y'",
    "'x' = d OR d = 'y' OR d = 'z'",
    "d = 'x' OR d > 'y'",
    "d = 'x' OR d IN ('y', 'z')",
    "d = 'x' OR n = 'x'",
    "d = 'x' OR d IS NULL",
    "d = 'x' OR length(d) = 1",
    "(d = 'x' AND n = 'x') OR d = 'z'",
    "d = 'x' OR (d IS NOT NULL AND n = 'q')",
    "(d = 'x' OR d = 'y') = 1",
    "NOT (d = 'z' OR d = 'y')",
    "NOT (d = 'z' AND n = 'z')",
    "d || 'a' = 'xa'",
    "d + 0 = 0",
    "d * 1 = 0",
    "(d = 'x') * 2",
    "(d & 1) = 0",
    "(d | 1) = 1",
    "(d << 1) = 0",
    "-d = 0",
    "+d = 'x'",
    "~d = -1",
    "NOT NOT (d = 'x')",
    "d COLLATE NOCASE = 'X'",
    "d COLLATE NOCASE IN ('X', 'Y')",
    "CAST(d AS TEXT) = 'x'",
    "length(d) = 1",
    "coalesce(d, 'x') = 'x'",
    "d LIKE 'x%'",
    "d LIKE '%x'",
    "d NOT LIKE 'z%'",
    "d GLOB 'x*'",
    "(d, n) = ('x', 'x')",
];

/// bd-8uxe0: an index `WHERE d IS NOT NULL` serves the queries whose
/// condition is true of no row with a NULL in `d`, as far as stock sees that.
/// We take it where stock does and leave it where stock does, and INDEXED BY
/// is refused by both or by neither.
#[test]
fn a_partial_index_serves_the_conditions_stock_takes_as_proof() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let setup = "\
            CREATE TABLE q(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, d TEXT, \
                           e INTEGER, n TEXT COLLATE NOCASE);\
            CREATE INDEX q_ab ON q(a, b);\
            CREATE INDEX q_part ON q(a, b, e) WHERE d IS NOT NULL;\
            INSERT INTO q VALUES (1, 1, 4, 'x', 8, 'x'), (2, 1, 4, 'z', 8, 'x'), \
                                 (3, 1, 4, NULL, 8, 'x'), (4, 1, 4, 'y', 8, 'q');";
        f.execute_batch(setup).await.unwrap();
        r.execute_batch(setup).unwrap();
        let seek_of =
            |plan: Vec<String>| plan.into_iter().find(|line| line.starts_with("SEARCH q"));
        let mut diffs = Vec::new();
        let (mut proven, mut refused) = (0, 0);
        for condition in NOT_NULL_CONDITIONS {
            let sql = format!("SELECT id FROM q WHERE a = 1 AND b = 4 AND e = 8 AND ({condition})");
            let stocks = seek_of(eqp_detail_r(&r, &sql).unwrap()).unwrap();
            let ours = seek_of(eqp_detail_f(&f, &sql).await.unwrap());
            if ours.as_ref() != Some(&stocks) {
                diffs.push(format!("[EQP] {condition}: {ours:?}, stock {stocks:?}"));
            }
            proven += usize::from(stocks.contains("q_part"));

            let hinted =
                format!("SELECT id FROM q INDEXED BY q_part WHERE a = 1 AND ({condition})");
            for sql in [&sql, &hinted] {
                let mut stock_rows = rq(&r, sql);
                if let Ok(rows) = &mut stock_rows {
                    rows.sort();
                }
                refused += usize::from(stock_rows.is_err());
                for prepared in [false, true] {
                    let mut our_rows = fq(&f, sql, prepared).await;
                    if let Ok(rows) = &mut our_rows {
                        rows.sort();
                    }
                    if our_rows != stock_rows {
                        diffs.push(format!(
                            "[ROWS] prepared={prepared} `{sql}`: {our_rows:?}, stock {stock_rows:?}"
                        ));
                    }
                }
            }
        }
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
        assert!(
            proven > 30 && refused > 15,
            "{proven} proven, {refused} refused"
        );
        f.close().await.unwrap();
    });
}

/// bd-8uxe0: with ANALYZE data the planner ranks the indexes itself. A range
/// behind an equality in a composite index, beside a condition the index does
/// not serve, must still seek the equality and not read the whole table.
#[test]
fn an_analyzed_range_beside_a_leftover_condition_still_seeks() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let rows: Vec<String> = (1..=400)
            .map(|id| format!("({id}, {}, {}, {})", id % 20, id % 7, id % 3))
            .collect();
        let setup = format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, c INTEGER, e INTEGER);\
             CREATE INDEX t_ac ON t(a, c);\
             INSERT INTO t VALUES {};\
             ANALYZE;",
            rows.join(", ")
        );
        f.execute_batch(&setup).await.unwrap();
        r.execute_batch(&setup).unwrap();
        for sql in [
            "SELECT id FROM t WHERE a = 3 AND c > 2 AND e <> 1",
            "SELECT id, c FROM t WHERE a = 3 AND c BETWEEN 1 AND 4 AND e = 1",
        ] {
            let stock = eqp_detail_r(&r, sql).unwrap();
            let ours = eqp_detail_f(&f, sql).await.unwrap();
            assert_eq!(index_of(&stock[0]), "SEARCH t USING INDEX t_ac", "{sql}");
            assert_eq!(index_of(&ours[0]), index_of(&stock[0]), "{sql}");
            let rows = rq(&r, sql);
            assert!(rows.as_ref().is_ok_and(|rows| rows.len() > 1), "{sql}");
            assert_eq!(fq(&f, sql, false).await, rows, "{sql}");
            assert_eq!(fq(&f, sql, true).await, rows, "{sql} (prepared)");
        }
        f.close().await.unwrap();
    });
}

struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }
}

const COL_TYPES: &[&str] = &[
    "INTEGER",
    "INT",
    "BIGINT",
    "REAL",
    "TEXT",
    "TEXT COLLATE NOCASE",
    "BLOB",
    "VARCHAR(8)",
    "VARCHAR(24)",
    "VARCHAR(40)",
    "VARCHAR(100)",
    "CHAR(12)",
    "NUMERIC",
    "",
];

fn val_for_type(ty: &str, seed_val: i64) -> String {
    if ty.starts_with("BLOB") {
        format!("x'{:04x}'", (seed_val.unsigned_abs() % 65535) as u16)
    } else if ty.contains("NOCASE") {
        let ch = if seed_val % 2 == 0 { 'K' } else { 'k' };
        format!("'{ch}{:02}'", seed_val.unsigned_abs() % 17)
    } else if ty.starts_with("TEXT") || ty.starts_with("VARCHAR") || ty.starts_with("CHAR") {
        format!("'s{:02}'", seed_val.unsigned_abs() % 31)
    } else if ty == "REAL" {
        if seed_val % 3 == 0 {
            format!("{}", seed_val % 19)
        } else {
            format!("{}.5", seed_val % 19)
        }
    } else {
        format!("{}", seed_val % 29)
    }
}

fn generate_schema(rng: &mut SplitMix64, schema_id: usize) -> (String, Vec<String>) {
    let has_ipk = rng.next_usize(4) != 0;
    let unique_a = rng.next_usize(7) == 0;
    let num_extra = 3 + rng.next_usize(3); // 3..=5 extra columns: c1..cN
    let mut col_defs = Vec::new();
    let mut col_names = Vec::new();
    let mut col_types = Vec::new();

    if has_ipk {
        col_defs.push("id INTEGER PRIMARY KEY".to_owned());
    } else {
        col_defs.push("id INTEGER".to_owned());
    }
    col_defs.push("a INTEGER".to_owned());

    for j in 1..=num_extra {
        let name = format!("c{j}");
        let ty = COL_TYPES[rng.next_usize(COL_TYPES.len())];
        if ty.is_empty() {
            col_defs.push(name.clone());
        } else {
            col_defs.push(format!("{name} {ty}"));
        }
        col_names.push(name);
        col_types.push(ty);
    }

    let mut ddl = vec![format!("CREATE TABLE t ({});", col_defs.join(", "))];

    let num_a_indexes = 2 + rng.next_usize(5); // 2..=6 indexes led by `a`
    for idx_i in 0..num_a_indexes {
        let trailing_len = rng.next_usize(4.min(num_extra + 1)); // 0..=3 trailing cols
        let mut chosen = Vec::new();
        let mut pool: Vec<usize> = (0..num_extra).collect();
        for _ in 0..trailing_len {
            let pick = rng.next_usize(pool.len());
            chosen.push(pool.swap_remove(pick));
        }
        let mut terms = vec!["a".to_owned()];
        for &cidx in &chosen {
            let desc = rng.next_usize(4) == 0;
            if desc {
                terms.push(format!("{} DESC", col_names[cidx]));
            } else {
                terms.push(col_names[cidx].clone());
            }
        }
        let is_unique = unique_a && trailing_len == 0 && rng.next_usize(2) == 0;
        let unique_kw = if is_unique { "UNIQUE " } else { "" };
        ddl.push(format!(
            "CREATE {unique_kw}INDEX idx_{schema_id}_{idx_i} ON t({});",
            terms.join(", ")
        ));
    }

    // Optional distractor index not led by `a`.
    if rng.next_usize(2) == 0 {
        let dcol = &col_names[rng.next_usize(num_extra)];
        ddl.push(format!("CREATE INDEX idx_{schema_id}_dist ON t({dcol});"));
    }

    // Seed rows with different sort orders across every column so distinct
    // index choices yield distinct unordered row orders.
    let mut inserts = Vec::new();
    let row_count = 10_i64;
    for r in 1..=row_count {
        let a_val = if unique_a {
            r - 1
        } else if r <= 5 {
            0
        } else if r <= 9 {
            1
        } else {
            2
        };
        let mut vals = vec![r.to_string(), a_val.to_string()];
        for (cidx, ty) in col_types.iter().enumerate() {
            // Distinct permutations per column index.
            let raw = ((r * (3 + 2 * cidx as i64)) + (schema_id as i64) + (cidx as i64 * 7)) % 23;
            vals.push(val_for_type(ty, raw));
        }
        inserts.push(format!("({})", vals.join(", ")));
    }
    ddl.push(format!("INSERT INTO t VALUES {};", inserts.join(", ")));

    let c_one = &col_names[rng.next_usize(num_extra)];
    let c_two_a = &col_names[rng.next_usize(num_extra)];
    let c_two_b = &col_names[(rng.next_usize(num_extra - 1) + 1) % num_extra];
    let c_lim = &col_names[rng.next_usize(num_extra)];

    let queries = vec![
        "SELECT id FROM t WHERE a = 0".to_owned(),
        "SELECT a, rowid FROM t WHERE a = 0".to_owned(),
        format!("SELECT {c_one} FROM t WHERE a = 0"),
        format!("SELECT id, {c_two_a}, {c_two_b} FROM t WHERE a = 0"),
        "SELECT * FROM t WHERE a = 0".to_owned(),
        format!("SELECT {c_lim}, a FROM t WHERE 1 = a LIMIT 3"),
    ];
    (ddl.join("\n"), queries)
}

#[test]
fn randomized_1500_schemas_match_stock_eqp_and_row_order() {
    asupersync::test_utils::run_test(|| async {
        const TOTAL_SCHEMAS: usize = 1500;
        let mut rng = SplitMix64(0xBD17_3700_2026_1203);
        let dir = tempfile::tempdir().unwrap();
        let mut eqp_diffs = Vec::new();
        let mut row_diffs = Vec::new();
        let mut open_diffs = Vec::new();
        let mut total_queries = 0usize;

        for schema_id in 0..TOTAL_SCHEMAS {
            let (setup_sql, queries) = generate_schema(&mut rng, schema_id);
            let file_backed = schema_id % 15 == 0;
            let test_prepared = schema_id % 5 == 0;

            let (f, r) = if file_backed {
                (
                    Connection::open(
                        dir.path()
                            .join(format!("f_{schema_id}.db"))
                            .to_str()
                            .unwrap(),
                    )
                    .await
                    .unwrap(),
                    rusqlite::Connection::open(dir.path().join(format!("r_{schema_id}.db")))
                        .unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute_batch(&setup_sql).await.unwrap();
            r.execute_batch(&setup_sql).unwrap();

            for sql in &queries {
                total_queries += 1;
                let stock_eqp = eqp_detail_r(&r, sql);
                let frank_eqp = eqp_detail_f(&f, sql).await;
                if frank_eqp != stock_eqp {
                    if eqp_diffs.len() < 25 {
                        eqp_diffs.push(format!(
                            "schema={schema_id} file={file_backed} `{sql}`: \
                             fsqlite={frank_eqp:?}, stock={stock_eqp:?}"
                        ));
                    } else {
                        eqp_diffs.push(String::new());
                    }
                }

                if stock_eqp
                    .as_ref()
                    .is_ok_and(|rows| rows.iter().any(|d| d.contains("USING COVERING INDEX")))
                {
                    let opens = table_open_read_count(&f, sql, "t").await;
                    if opens != 0 {
                        if open_diffs.len() < 15 {
                            open_diffs.push(format!(
                                "schema={schema_id} file={file_backed} `{sql}`: \
                                 table OpenRead={opens}, stock_eqp={stock_eqp:?}"
                            ));
                        } else {
                            open_diffs.push(String::new());
                        }
                    }
                }

                let stock_rows = rq(&r, sql);
                let frank_rows = fq(&f, sql, false).await;
                if frank_rows != stock_rows {
                    if row_diffs.len() < 25 {
                        row_diffs.push(format!(
                            "schema={schema_id} file={file_backed} prepared=false `{sql}`: \
                             fsqlite={frank_rows:?}, stock={stock_rows:?}"
                        ));
                    } else {
                        row_diffs.push(String::new());
                    }
                }
                if test_prepared {
                    let frank_prep = fq(&f, sql, true).await;
                    if frank_prep != stock_rows {
                        if row_diffs.len() < 25 {
                            row_diffs.push(format!(
                                "schema={schema_id} file={file_backed} prepared=true `{sql}`: \
                                 fsqlite={frank_prep:?}, stock={stock_rows:?}"
                            ));
                        } else {
                            row_diffs.push(String::new());
                        }
                    }
                }
            }
            f.close().await.unwrap();
        }

        assert_eq!(total_queries, TOTAL_SCHEMAS * 6);
        let sample_eqp: Vec<&str> = eqp_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        let sample_rows: Vec<&str> = row_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        let sample_opens: Vec<&str> = open_diffs
            .iter()
            .filter(|s| !s.is_empty())
            .map(String::as_str)
            .collect();
        assert!(
            eqp_diffs.is_empty() && row_diffs.is_empty() && open_diffs.is_empty(),
            "bd-j7m37 1500-schema oracle ({total_queries} queries): \
             {} EQP diffs, {} row-order diffs, {} covering-table-open diffs.\n\
             Sample EQP diffs:\n{}\n\
             Sample row diffs:\n{}\n\
             Sample open diffs:\n{}",
            eqp_diffs.len(),
            row_diffs.len(),
            open_diffs.len(),
            sample_eqp.join("\n"),
            sample_rows.join("\n"),
            sample_opens.join("\n"),
        );
    });
}

/// A column of the random tables of the leftover test.
struct Column {
    name: String,
    ty: &'static str,
    is_not_null: bool,
    /// Three values it holds, in ascending order.
    values: [String; 3],
}

impl Column {
    fn definition(&self) -> String {
        let not_null = if self.is_not_null { " NOT NULL" } else { "" };
        format!("{} {}{not_null}", self.name, self.ty)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Condition {
    Equal,
    NotEqual,
    IsNull,
    IsNotNull,
    In,
    Below,
    Above,
    Between,
}

impl Condition {
    const ALL: [Self; 8] = [
        Self::Equal,
        Self::NotEqual,
        Self::IsNull,
        Self::IsNotNull,
        Self::In,
        Self::Below,
        Self::Above,
        Self::Between,
    ];

    fn on(self, column: &Column, value: usize) -> String {
        let name = &column.name;
        let [low, _, high] = &column.values;
        let value = &column.values[value];
        match self {
            Self::Equal => format!("{name} = {value}"),
            Self::NotEqual => format!("{name} <> {value}"),
            Self::IsNull => format!("{name} IS NULL"),
            Self::IsNotNull => format!("{name} IS NOT NULL"),
            Self::In => format!("{name} IN ({high}, {low})"),
            Self::Below => format!("{name} < {value}"),
            Self::Above => format!("{name} > {value}"),
            Self::Between => format!("{name} BETWEEN {low} AND {high}"),
        }
    }
}

struct LeftoverQuery {
    sql: String,
    /// The columns it holds equal to a value.
    equal: Vec<String>,
    /// Whether indexed columns have no other conditions than `=` and `<>`, so
    /// that our program can seek all that stock seeks.
    is_plain: bool,
}

/// A table with indexes on `a`, `u` and `c1` to `c4`, none on `e1` and `e2`,
/// and queries that hold `a` and one or two of them equal to values beside
/// conditions that no index serves. `u` is different in every row, so an index
/// that holds it can be UNIQUE over more columns than a query pins.
fn leftover_schema(rng: &mut SplitMix64) -> (String, Vec<LeftoverQuery>) {
    let mut columns = Vec::new();
    let indexed_count = 3 + rng.next_usize(2);
    for j in 1..=indexed_count + 2 {
        let name = if j <= indexed_count {
            format!("c{j}")
        } else {
            format!("e{}", j - indexed_count)
        };
        let ty = COL_TYPES[rng.next_usize(COL_TYPES.len())];
        columns.push(Column {
            name,
            ty,
            is_not_null: rng.next_usize(5) == 0,
            values: [2, 9, 16].map(|seed| val_for_type(ty, seed)),
        });
    }
    let unindexed = columns.split_off(indexed_count);
    columns.push(Column {
        name: "u".to_owned(),
        ty: "INTEGER",
        is_not_null: true,
        values: ["7", "14", "21"].map(str::to_owned),
    });

    let id = if rng.next_usize(4) == 0 {
        "id INTEGER"
    } else {
        "id INTEGER PRIMARY KEY"
    };
    let mut definitions = vec![id.to_owned(), "a INTEGER NOT NULL".to_owned()];
    definitions.extend(columns.iter().chain(&unindexed).map(Column::definition));
    if rng.next_usize(3) == 0 {
        definitions.push("UNIQUE (a, u)".to_owned());
    }
    let mut ddl = vec![format!("CREATE TABLE t ({});", definitions.join(", "))];
    for index in 0..2 + rng.next_usize(4) {
        let mut pool: Vec<&Column> = columns.iter().collect();
        let mut terms = if index == 0 || rng.next_usize(5) != 0 {
            vec!["a".to_owned()]
        } else {
            vec![pool.swap_remove(rng.next_usize(pool.len())).name.clone()]
        };
        for _ in 0..rng.next_usize(4) {
            let column = pool.swap_remove(rng.next_usize(pool.len()));
            let direction = if rng.next_usize(4) == 0 { " DESC" } else { "" };
            terms.push(format!("{}{direction}", column.name));
        }
        let holds_u = terms.iter().any(|term| term.starts_with('u'));
        let unique = if holds_u && rng.next_usize(2) == 0 {
            "UNIQUE "
        } else {
            ""
        };
        let part = if rng.next_usize(6) == 0 {
            format!(
                " WHERE {} IS NOT NULL",
                columns[rng.next_usize(indexed_count)].name
            )
        } else {
            String::new()
        };
        ddl.push(format!(
            "CREATE {unique}INDEX i{index} ON t({}){part};",
            terms.join(", ")
        ));
    }

    let rows: Vec<String> = (1..=24_usize)
        .map(|row| {
            let mut values = vec![row.to_string(), usize::from(row > 18).to_string()];
            for (position, column) in columns.iter().chain(&unindexed).enumerate() {
                values.push(if column.name == "u" {
                    ((row * 7) % 29).to_string()
                } else {
                    match (row * (position + 2) + row / 5) % 4 {
                        3 if column.is_not_null => column.values[0].clone(),
                        3 => "NULL".to_owned(),
                        value => column.values[value].clone(),
                    }
                });
            }
            format!("({})", values.join(", "))
        })
        .collect();
    ddl.push(format!("INSERT INTO t VALUES {};", rows.join(", ")));

    let queries = (0..6)
        .map(|number| leftover_query(rng, &columns, &unindexed, number < 4))
        .collect();
    (ddl.join("\n"), queries)
}

fn leftover_query(
    rng: &mut SplitMix64,
    columns: &[Column],
    unindexed: &[Column],
    is_plain: bool,
) -> LeftoverQuery {
    let mut conditions = vec!["a = 0".to_owned()];
    let mut equal = vec!["a".to_owned()];
    let mut pool: Vec<&Column> = columns.iter().collect();
    for _ in 0..=rng.next_usize(2) {
        let column = pool.swap_remove(rng.next_usize(pool.len()));
        let condition = if !is_plain {
            Condition::ALL[rng.next_usize(Condition::ALL.len())]
        } else if rng.next_usize(4) == 0 {
            Condition::NotEqual
        } else {
            Condition::Equal
        };
        if condition == Condition::Equal {
            equal.push(column.name.clone());
        }
        conditions.push(condition.on(column, rng.next_usize(3)));
    }
    for column in &unindexed[..=rng.next_usize(2)] {
        let condition = Condition::ALL[rng.next_usize(Condition::ALL.len())];
        conditions.push(condition.on(column, rng.next_usize(3)));
    }
    for last in (1..conditions.len()).rev() {
        conditions.swap(last, rng.next_usize(last + 1));
    }
    let first = &columns[rng.next_usize(columns.len())].name;
    let second = &columns[rng.next_usize(columns.len())].name;
    let output = match rng.next_usize(5) {
        0 => "*".to_owned(),
        1 => "id".to_owned(),
        2 => "a".to_owned(),
        3 => first.clone(),
        _ => format!("{first}, {second}"),
    };
    LeftoverQuery {
        sql: format!("SELECT {output} FROM t WHERE {}", conditions.join(" AND ")),
        equal,
        is_plain,
    }
}

/// How many key terms `detail` seeks and how many of them, from the first on,
/// by an equality on one of `equal`.
fn key_terms(detail: &str, equal: &[String]) -> (usize, usize) {
    let Some((_, key)) = detail.split_once(" (") else {
        return (0, 0);
    };
    let terms: Vec<&str> = key.trim_end_matches(')').split(" AND ").collect();
    let pinned = terms
        .iter()
        .take_while(|term| {
            term.strip_suffix("=?")
                .is_some_and(|column| equal.iter().any(|equal| equal == column))
        })
        .count();
    (terms.len(), pinned)
}

/// Whether `detail` seeks the first key term by an IN list: the plan has `=?`
/// there too, but the query holds the column equal to no one value.
fn seeks_a_list(detail: &str, equal: &[String]) -> bool {
    detail
        .split_once(" (")
        .and_then(|(_, key)| key.split_once("=?"))
        .is_some_and(|(column, _)| {
            !column.contains(['<', '>']) && !equal.iter().any(|equal| equal == column)
        })
}

/// bd-8uxe0: conditions that no index serves leave the choice of the index as
/// stock makes it. Where indexed columns have only `=` and `<>`, the whole plan
/// is stock's. A range, a list or IS NULL behind an equality may be left for
/// our program to test on each row. That is in the index stock takes, and so
/// in stock's order, or in one where it seeks no fewer equalities than stock
/// does there, or an IN list (as for `k` in [`PART_CASES`]). Left out: queries
/// that stock seeks by a range, a list or IS NULL on the first key column;
/// there only the set of the rows is compared.
#[test]
fn leftover_conditions_keep_stocks_index() {
    const SCHEMAS: usize = 1_000;
    asupersync::test_utils::run_test(|| async {
        let mut rng = SplitMix64(0xBD80_0E00_2026_1225);
        let dir = tempfile::tempdir().unwrap();
        let mut diffs = Vec::new();
        let (mut plain, mut alike, mut apart) = (0_usize, 0_usize, 0_usize);
        for schema in 0..SCHEMAS {
            let (setup, queries) = leftover_schema(&mut rng);
            let (f, r) = if schema % 15 == 0 {
                let path = |name: &str| dir.path().join(format!("{name}_{schema}.db"));
                (
                    Connection::open(path("f").to_str().unwrap()).await.unwrap(),
                    rusqlite::Connection::open(path("r")).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute_batch(&setup).await.unwrap();
            r.execute_batch(&setup).unwrap();
            for query in &queries {
                let sql = &query.sql;
                let stock_plan = eqp_detail_r(&r, sql).unwrap();
                let our_plan = eqp_detail_f(&f, sql).await.unwrap();
                let (stock_terms, stock_pinned) = key_terms(&stock_plan[0], &query.equal);
                let (_, our_pinned) = key_terms(&our_plan[0], &query.equal);
                let is_same_index = index_of(&our_plan[0]) == index_of(&stock_plan[0]);
                let is_right = if query.is_plain {
                    plain += 1;
                    our_plan == stock_plan
                } else if stock_pinned > 0 {
                    alike += 1;
                    is_same_index
                        || (stock_pinned < stock_terms
                            && (our_pinned >= stock_pinned
                                || seeks_a_list(&our_plan[0], &query.equal)))
                } else {
                    apart += 1;
                    true
                };
                if !is_right {
                    diffs.push(format!(
                        "[PLAN] {schema} `{sql}`:\n  ours  {our_plan:?}\n  \
                         stock {stock_plan:?}\n{setup}"
                    ));
                }
                let mut stock_rows = rq(&r, sql).unwrap();
                if !is_same_index {
                    stock_rows.sort();
                }
                for prepared in [false, true] {
                    if prepared && schema % 5 != 0 {
                        continue;
                    }
                    let mut our_rows = fq(&f, sql, prepared).await.unwrap();
                    if !is_same_index {
                        our_rows.sort();
                    }
                    if our_rows != stock_rows {
                        diffs.push(format!(
                            "[ROWS] {schema} prepared={prepared} `{sql}`:\n  \
                             ours  {our_rows:?}\n  stock {stock_rows:?}\n{setup}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert_eq!(plain, SCHEMAS * 4);
        assert!(
            alike > apart * 3,
            "stock seeks no equality in {apart} of {} queries",
            alike + apart
        );
        assert!(
            diffs.is_empty(),
            "{} divergence(s) in {} queries:\n{}",
            diffs.len(),
            SCHEMAS * 6,
            diffs[..diffs.len().min(12)].join("\n")
        );
    });
}
