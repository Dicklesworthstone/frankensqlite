//! bd-a5nsg — Oracle-parity e2e: generated columns (VIRTUAL/STORED) vs rusqlite.
//!
//! Covers VIRTUAL (computed on read) and STORED (computed on write) generated
//! columns, the `GENERATED ALWAYS AS (...)` long form, expressions referencing
//! multiple base columns and functions, generated columns in WHERE / SELECT *,
//! type-affinity coercion of the generated value, recomputation on UPDATE of a
//! base column, that an explicit value for a generated column is rejected, and
//! an index over a generated column. All data is fixed and deterministic.
//!
//! Each scenario runs its full statement list on BOTH engines and reports the
//! first place they diverge (a frank error where rusqlite succeeds is itself a
//! finding), then compares query results.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

/// Run `stmts` (DDL/DML) on both engines, asserting they agree on success/
/// failure of each, then compare each query in `queries`.
async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn generated_virtual_basic() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (a INTEGER, b INTEGER, c INTEGER AS (a + b) VIRTUAL)",
                "INSERT INTO t(a, b) VALUES (1, 2), (10, 20), (100, 200)",
            ],
            &[
                "SELECT a, b, c FROM t ORDER BY a",
                "SELECT c FROM t WHERE c > 30 ORDER BY c",
                "SELECT * FROM t ORDER BY a",
            ],
            "generated_virtual_basic",
        )
        .await;
    });
}

#[test]
fn generated_stored_basic() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (a INTEGER, b INTEGER, c INTEGER AS (a * b) STORED)",
                "INSERT INTO t(a, b) VALUES (2, 3), (4, 5)",
            ],
            &[
                "SELECT a, b, c FROM t ORDER BY a",
                "SELECT * FROM t ORDER BY a",
            ],
            "generated_stored_basic",
        )
        .await;
    });
}

#[test]
fn generated_always_long_form() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (a INTEGER, \
                   v INTEGER GENERATED ALWAYS AS (a + 1) VIRTUAL, \
                   s INTEGER GENERATED ALWAYS AS (a * 10) STORED)",
                "INSERT INTO t(a) VALUES (5), (7)",
            ],
            &["SELECT a, v, s FROM t ORDER BY a"],
            "generated_always_long_form",
        )
        .await;
    });
}

#[test]
fn generated_expression_with_functions_and_text() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE p (first TEXT, last TEXT, \
                   full TEXT AS (first || ' ' || last) VIRTUAL, \
                   initials TEXT AS (upper(substr(first,1,1)) || upper(substr(last,1,1))) STORED)",
                "INSERT INTO p(first, last) VALUES ('ada','lovelace'),('alan','turing')",
            ],
            &[
                "SELECT full, initials FROM p ORDER BY first",
                "SELECT first FROM p WHERE full = 'ada lovelace'",
            ],
            "generated_expression_with_functions_and_text",
        )
        .await;
    });
}

#[test]
fn generated_type_affinity_coercion() {
    // The generated value is coerced to the column's declared affinity.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (a INTEGER, \
                   txt TEXT AS (a * 2) VIRTUAL, \
                   num INTEGER AS (a / 2.0) STORED)",
                "INSERT INTO t(a) VALUES (3), (4)",
            ],
            &["SELECT a, typeof(txt), txt, typeof(num), num FROM t ORDER BY a"],
            "generated_type_affinity_coercion",
        )
        .await;
    });
}

/// bd-8e5ry: stock's `sqlite3ComputeGeneratedColumns` gives the ordinary
/// columns their affinity before any generated column is computed, computes a
/// STORED column only after the generated columns it references, and in a
/// STRICT table type-checks each VIRTUAL value as it is computed (INSERT,
/// INSERT ... SELECT, UPDATE, upsert, REPLACE, WITHOUT ROWID and TEMP alike),
/// before NOT NULL, CHECK and the STORED columns' own type check.
const BD_8E5RY_STEPS: &[&str] = &[
    "CREATE TABLE z (a, m1 AS (m2 + 1) STORED, m2 AS (a * 2) STORED)",
    "INSERT INTO z(a) VALUES (1)",
    "SELECT 'z1', * FROM z",
    "UPDATE z SET a = 10",
    "SELECT 'z2', * FROM z",
    "CREATE TABLE z2 (a, m1 AS (v + 1) STORED, v AS (m2 * 3), m2 AS (a + 1) STORED)",
    "INSERT INTO z2(a) VALUES (1)",
    "SELECT 'z3', * FROM z2",
    "CREATE TABLE n (a INT, m TEXT AS (typeof(a)) STORED, v TEXT AS (typeof(a)))",
    "INSERT INTO n(a) VALUES ('5')",
    "SELECT 'n1', a, typeof(a), m, v FROM n",
    "CREATE TABLE z4 (a INT, m1 AS (m2 || 'x') STORED, m2 AS (typeof(a)) STORED)",
    "INSERT INTO z4(a) VALUES ('8')",
    "SELECT 'z4', * FROM z4",
    "CREATE TABLE z5 (id INTEGER PRIMARY KEY, a REAL, m AS (typeof(a) || a) STORED)",
    "INSERT INTO z5(id, a) VALUES (1, 3), (2, '4')",
    "UPDATE z5 SET a = 7 WHERE id = 1",
    "INSERT INTO z5(id, a) VALUES (2, 9) ON CONFLICT(id) DO UPDATE SET a = excluded.a",
    "REPLACE INTO z5(id, a) VALUES (3, 5)",
    "SELECT 'z5', * FROM z5 ORDER BY id",
    "CREATE TABLE z6 (k TEXT PRIMARY KEY, a INT, m AS (typeof(a)) STORED) WITHOUT ROWID",
    "INSERT INTO z6 VALUES ('x', '5')",
    "SELECT 'z6', * FROM z6",
    "CREATE TABLE z7 (a INT, b TEXT, m AS (typeof(a) || typeof(b)) STORED)",
    "INSERT INTO z7(a, b) SELECT '1', 2",
    "SELECT 'z7', * FROM z7",
    "CREATE TABLE z8 (a INT, m AS (typeof(a)) STORED, CHECK (m = 'integer'))",
    "INSERT INTO z8(a) VALUES ('5')",
    "SELECT 'z8', * FROM z8",
    "CREATE TEMP TABLE z9 (a INT, m AS (typeof(a)) STORED)",
    "INSERT INTO z9(a) VALUES ('5')",
    "SELECT 'z9', * FROM z9",
    "CREATE TABLE s2 (a INT, g INT AS (a * 2), \
     n INT AS (CASE WHEN a > 1 THEN 'bad' END)) STRICT",
    "INSERT INTO s2(a) VALUES (1), (2)",
    "SELECT 's1', count(*) FROM s2",
    "INSERT INTO s2(a) VALUES (1)",
    "UPDATE s2 SET a = 5",
    "INSERT INTO s2(a) SELECT 3",
    "SELECT 's2', a, g, n FROM s2",
    "CREATE TABLE u (id INTEGER PRIMARY KEY, a INT, \
     g INT AS (CASE WHEN a > 5 THEN 'big' ELSE a END)) STRICT",
    "INSERT INTO u(id, a) VALUES (1, 1), (2, 2)",
    "UPDATE u SET a = 9 WHERE id = 2",
    "INSERT INTO u(id, a) VALUES (1, 9) ON CONFLICT(id) DO UPDATE SET a = excluded.a",
    "REPLACE INTO u(id, a) VALUES (2, 10)",
    "SELECT 'u1', id, a, g FROM u ORDER BY id",
    "CREATE TABLE w (k TEXT PRIMARY KEY, a INT, g INT AS (a || 'w')) STRICT, WITHOUT ROWID",
    "INSERT INTO w(k, a) VALUES ('x', 1)",
    "SELECT 'w1', count(*) FROM w",
    "CREATE TEMP TABLE tt (a INT, m INT AS (a || 'm') STORED, g INT AS (a || 't')) STRICT",
    "INSERT INTO tt(a) VALUES (1)",
    "CREATE TABLE o (a INT, g INT AS (a || 'x'), b TEXT NOT NULL CHECK (b <> 'z'), \
     m INT AS (a || 'm') STORED) STRICT",
    "INSERT INTO o(a, b) VALUES ('q', 'ok')",
    "INSERT INTO o(a, b) VALUES (1, X'00')",
    "INSERT INTO o(a, b) VALUES (1, NULL)",
    "INSERT INTO o(a, b) VALUES (1, 'z')",
    "CREATE TABLE o5 (a INT, g INT AS (m + 1), m INT AS (a || 'm') STORED) STRICT",
    "INSERT INTO o5(a) VALUES (1)",
    // Controls: a STRICT VIRTUAL value that converts losslessly is kept
    // converted, a STRICT ANY value keeps its type, a non-STRICT VIRTUAL value
    // is never type-checked, and a table without generated columns is as before.
    "CREATE TABLE sv (a INT, g REAL AS (a), h INTEGER AS (a * 1.0), v ANY AS (b), b ANY) STRICT",
    "INSERT INTO sv(a, b) VALUES ('4', '7')",
    "SELECT 'v1', typeof(g), g, typeof(h), h, typeof(v), v FROM sv",
    "CREATE TABLE ns (a INT, g INT AS (a || 'x'), h AS (a + 0.5) STORED)",
    "INSERT INTO ns(a) VALUES (1)",
    "SELECT 'v2', typeof(g), g, typeof(h), h FROM ns",
    "CREATE TABLE pl (a INT, b REAL, c TEXT)",
    "INSERT INTO pl VALUES ('5', '6', 7)",
    "SELECT 'v3', typeof(a), typeof(b), typeof(c) FROM pl",
];

/// Stock outcomes the keeper pins, so a scenario that stopped exercising the
/// fix (or a stock change) cannot pass by both engines agreeing on nothing.
const BD_8E5RY_PINNED: &[(&str, &str)] = &[
    ("SELECT 'z1', * FROM z", "[[\"'z1'\", \"1\", \"3\", \"2\"]]"),
    (
        "SELECT 'z2', * FROM z",
        "[[\"'z2'\", \"10\", \"21\", \"20\"]]",
    ),
    (
        "SELECT 'n1', a, typeof(a), m, v FROM n",
        "[[\"'n1'\", \"5\", \"'integer'\", \"'integer'\", \"'integer'\"]]",
    ),
    (
        "INSERT INTO s2(a) VALUES (1), (2)",
        "ERR cannot store TEXT value in INT column s2.n",
    ),
    (
        "INSERT INTO o(a, b) VALUES ('q', 'ok')",
        "ERR cannot store TEXT value in INT column o.a",
    ),
    (
        "INSERT INTO o(a, b) VALUES (1, NULL)",
        "ERR cannot store TEXT value in INT column o.g",
    ),
    (
        "SELECT 'v2', typeof(g), g, typeof(h), h FROM ns",
        "[[\"'v2'\", \"'text'\", \"'1x'\", \"'real'\", \"1.5\"]]",
    ),
];

async fn bd_8e5ry_frank_outcome(conn: &Connection, sql: &str) -> String {
    if sql.starts_with("SELECT") {
        match frank_rows(conn, sql).await {
            Ok(rows) => format!("{rows:?}"),
            Err(e) => format!("ERR {e}"),
        }
    } else {
        match conn.execute(sql).await {
            Ok(_) => "OK".to_owned(),
            Err(e) => format!("ERR {e}"),
        }
    }
}

fn bd_8e5ry_stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    if sql.starts_with("SELECT") {
        match sqlite_rows(conn, sql) {
            Ok(rows) => format!("{rows:?}"),
            Err(e) => format!("ERR {e}"),
        }
    } else {
        match conn.execute_batch(sql) {
            Ok(()) => "OK".to_owned(),
            Err(e) => format!("ERR {e}"),
        }
    }
}

#[test]
fn generated_columns_computed_like_stock_bd_8e5ry() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            let (frank, stock) = if file_backed {
                let frank_path = dir.path().join("frank.db");
                let stock_path = dir.path().join("stock.db");
                (
                    Connection::open(frank_path.to_str().expect("utf-8 path"))
                        .await
                        .expect("open frank"),
                    rusqlite::Connection::open(&stock_path).expect("open stock"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open stock"),
                )
            };
            let mode = if file_backed { "file" } else { "memory" };
            for sql in BD_8E5RY_STEPS {
                let expected = bd_8e5ry_stock_outcome(&stock, sql);
                let actual = bd_8e5ry_frank_outcome(&frank, sql).await;
                // An error matches when frank's message carries stock's.
                let agrees = match (expected.strip_prefix("ERR "), actual.strip_prefix("ERR ")) {
                    (Some(stock_msg), Some(frank_msg)) => frank_msg.contains(stock_msg),
                    (None, None) => expected == actual,
                    _ => false,
                };
                if !agrees {
                    mismatches.push(format!(
                        "[{mode}] {sql}\n  frank: {actual}\n  stock: {expected}"
                    ));
                }
                if let Some((_, pinned)) = BD_8E5RY_PINNED.iter().find(|(pin, _)| pin == sql)
                    && expected != *pinned
                {
                    mismatches.push(format!(
                        "[{mode}] stock changed: {sql}\n  stock:  {expected}\n  pinned: {pinned}"
                    ));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}

#[test]
fn generated_recomputes_on_update() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, c INTEGER AS (a + 1) VIRTUAL, d INTEGER AS (a + 1) STORED)",
                "INSERT INTO t(id, a) VALUES (1, 10), (2, 20)",
                "UPDATE t SET a = a * 2 WHERE id = 1",
            ],
            &["SELECT id, a, c, d FROM t ORDER BY id"],
            "generated_recomputes_on_update",
        )
        .await;
    });
}

#[test]
fn generated_explicit_value_rejected() {
    // Supplying a value for a generated column must error on both engines.
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        {
            let s = "CREATE TABLE t (a INTEGER, c INTEGER AS (a + 1) VIRTUAL)";
            let fe = f.execute(s).await;
            let re = r.execute_batch(s);
            assert!(
                fe.is_ok() == re.is_ok(),
                "generated_explicit_value_rejected setup `{s}`: frank ok={:?} csql ok={:?}",
                fe.is_ok(),
                re.is_ok()
            );
            if fe.is_err() {
                return; // generated columns unsupported at DDL — covered elsewhere.
            }
        }
        let fe = f.execute("INSERT INTO t(a, c) VALUES (1, 999)").await;
        let re = r.execute_batch("INSERT INTO t(a, c) VALUES (1, 999)");
        assert!(
            fe.is_err() && re.is_err(),
            "explicit value for generated column must be rejected: frank ok={:?}, csql ok={:?}",
            fe.is_ok(),
            re.is_ok()
        );
    });
}

#[test]
fn generated_indexed_lookup() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, hi INTEGER AS (a * 1000) VIRTUAL)",
                "CREATE INDEX idx_hi ON t(hi)",
                "INSERT INTO t(id, a) VALUES (1,3),(2,1),(3,2)",
            ],
            &[
                "SELECT id, hi FROM t WHERE hi = 2000",
                "SELECT id FROM t WHERE hi >= 2000 ORDER BY hi",
                "SELECT a FROM t ORDER BY hi",
            ],
            "generated_indexed_lookup",
        )
        .await;
    });
}

// ---------------------------------------------------------------------------
// STORED generated columns work end-to-end (the on-write computation path); the
// following exercise it thoroughly. VIRTUAL equivalents are tracked in bd-r3303.
// ---------------------------------------------------------------------------

#[test]
fn generated_stored_with_functions_and_text() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE p (first TEXT, last TEXT, \
                   full TEXT AS (first || ' ' || last) STORED, \
                   initials TEXT AS (upper(substr(first,1,1)) || upper(substr(last,1,1))) STORED)",
                "INSERT INTO p(first, last) VALUES ('ada','lovelace'),('alan','turing')",
            ],
            &[
                "SELECT full, initials FROM p ORDER BY first",
                "SELECT first FROM p WHERE full = 'ada lovelace'",
            ],
            "generated_stored_with_functions_and_text",
        )
        .await;
    });
}

#[test]
fn generated_stored_recomputes_on_update() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, d INTEGER AS (a + 1) STORED)",
                "INSERT INTO t(id, a) VALUES (1, 10), (2, 20)",
                "UPDATE t SET a = a * 2 WHERE id = 1",
            ],
            &["SELECT id, a, d FROM t ORDER BY id"],
            "generated_stored_recomputes_on_update",
        )
        .await;
    });
}

#[test]
fn generated_stored_indexed_lookup() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, hi INTEGER AS (a * 1000) STORED)",
                "CREATE INDEX idx_hi ON t(hi)",
                "INSERT INTO t(id, a) VALUES (1,3),(2,1),(3,2)",
            ],
            &[
                "SELECT id, hi FROM t WHERE hi = 2000",
                "SELECT id FROM t WHERE hi >= 2000 ORDER BY hi",
                "SELECT a FROM t ORDER BY hi",
            ],
            "generated_stored_indexed_lookup",
        )
        .await;
    });
}

/// bd-lmy1i: an upsert's DO UPDATE may not assign a generated column. Stock
/// rejects the statement at prepare, conflict or not, naming the declared
/// column. fsqlite inserted the row, or on a conflict dropped the assignment
/// and applied the rest. That covered rowid, WITHOUT ROWID and TEMP tables,
/// several ON CONFLICT clauses, INSERT ... SELECT and a trigger body. Stock
/// checks the ON CONFLICT target first, then each SET item's value before its
/// target, so the precedence cases keep stock's message. The final table
/// states show that no rejected statement wrote anything. Every message and
/// state is pinned to stock's. The controls must still succeed: reading
/// `excluded.g`, `SET rowid`, and an ordinary DO UPDATE on each lane. Runs in
/// memory and file-backed against live rusqlite.
#[test]
#[allow(clippy::too_many_lines)]
fn generated_upsert_do_update_rejected_like_stock_bd_lmy1i() {
    asupersync::test_utils::run_test(|| async {
        let setup = [
            "CREATE TABLE k(id INTEGER PRIMARY KEY, u TEXT UNIQUE, n INT DEFAULT 0, \
             g AS (n * 2), h INT GENERATED ALWAYS AS (length(u)) STORED)",
            "INSERT INTO k(id, u, n) VALUES (1, 'a', 1)",
            "CREATE TABLE wr(u TEXT PRIMARY KEY, n INT, g AS (n * 3)) WITHOUT ROWID",
            "INSERT INTO wr(u, n) VALUES ('a', 1)",
            "CREATE TEMP TABLE tk(id INTEGER PRIMARY KEY, u TEXT UNIQUE, n INT, g AS (n + 1))",
            "INSERT INTO tk(id, u, n) VALUES (1, 'a', 1)",
            "CREATE TABLE src(x)",
            "CREATE TRIGGER tr AFTER INSERT ON src BEGIN INSERT INTO k(id, u, n) \
             VALUES (new.x, 'a', 3) ON CONFLICT(u) DO UPDATE SET g = 7; END",
        ];
        let g = Some("cannot UPDATE generated column \"g\"");
        let h = Some("cannot UPDATE generated column \"h\"");
        let steps: [(&str, Option<&str>); 30] = [
            (
                "INSERT INTO k(id, u, n) VALUES (20, 'new', 1) ON CONFLICT(u) DO UPDATE SET g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (21, 'a', 4) ON CONFLICT(u) \
                 DO UPDATE SET g = 1, n = 9",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (22, 'a', 4) ON CONFLICT(u) DO UPDATE SET h = 1",
                h,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (23, 'a', 4) ON CONFLICT(u) \
                 DO UPDATE SET (n, g) = (5, 6)",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (24, 'a', 4) ON CONFLICT(u) DO UPDATE SET (G) = (1)",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (25, 'fc', 1) ON CONFLICT DO UPDATE SET g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) SELECT 26, 'fb', 1 WHERE 1 ON CONFLICT(u) \
                 DO UPDATE SET g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (27, 'q', 1) ON CONFLICT(id) DO NOTHING \
                 ON CONFLICT(u) DO UPDATE SET h = 1",
                h,
            ),
            (
                "INSERT INTO wr(u, n) VALUES ('b', 1) ON CONFLICT(u) DO UPDATE SET g = 1",
                g,
            ),
            (
                "INSERT INTO wr(u, n) VALUES ('a', 5) ON CONFLICT(u) DO UPDATE SET n = 9, g = 1",
                g,
            ),
            (
                "INSERT INTO tk(id, u, n) VALUES (2, 'b', 1) ON CONFLICT(u) DO UPDATE SET g = 1",
                g,
            ),
            (
                "INSERT INTO tk(id, u, n) VALUES (3, 'a', 5) ON CONFLICT(u) \
                 DO UPDATE SET n = 9, g = 1",
                g,
            ),
            ("INSERT INTO src VALUES (60)", g),
            (
                "INSERT INTO k(id, u, n) VALUES (41, 'f2', 1) ON CONFLICT(u) \
                 DO UPDATE SET g = 1, n = nosuch",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (42, 'f3', 1) ON CONFLICT(u) \
                 DO UPDATE SET g = 1 WHERE nosuch = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (43, 'f4', 1) ON CONFLICT(u) \
                 DO UPDATE SET g = 1 RETURNING nosuch",
                g,
            ),
            (
                "INSERT INTO k AS t(id, u, n) VALUES (44, 'f5', 1) ON CONFLICT(u) \
                 DO UPDATE SET n = t.n, g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (45, 'f6', 1) ON CONFLICT(u) \
                 DO UPDATE SET n = excluded.rowid, g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (46, 'f7', 1) ON CONFLICT(u) \
                 DO UPDATE SET n = main.k.n, g = 1",
                g,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (47, 'f8', 1) ON CONFLICT(u) \
                 DO UPDATE SET g = excluded.nosuch",
                Some("no such column: excluded.nosuch"),
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (48, 'f9', 1) ON CONFLICT(u) \
                 DO UPDATE SET g = nofunc(1)",
                Some("no such function: nofunc"),
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (49, 'fa', 1) ON CONFLICT(n) DO UPDATE SET g = 1",
                Some("ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint"),
            ),
            (
                "INSERT INTO k AS t(id, u, n) VALUES (50, 'fb', 1) ON CONFLICT(u) \
                 DO UPDATE SET n = k.n, g = 1",
                Some("no such column: k.n"),
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (51, 'fc', 1) ON CONFLICT(u) \
                 DO UPDATE SET nosuch = 1, g = 1",
                Some("no such column: nosuch"),
            ),
            ("UPDATE k SET G = 1 WHERE id = 1", g),
            (
                "INSERT INTO k(id, u, n) VALUES (30, 'a', 5) ON CONFLICT(u) \
                 DO UPDATE SET n = excluded.g",
                None,
            ),
            (
                "INSERT INTO k(id, u, n) VALUES (52, 'fd', 1) ON CONFLICT(u) \
                 DO UPDATE SET rowid = 99",
                None,
            ),
            (
                "INSERT INTO wr(u, n) VALUES ('a', 7) ON CONFLICT(u) DO UPDATE SET n = excluded.n",
                None,
            ),
            (
                "INSERT INTO tk(id, u, n) VALUES (5, 'a', 2) ON CONFLICT(u) \
                 DO UPDATE SET n = n + excluded.n",
                None,
            ),
            ("UPDATE k SET n = 3 WHERE id = 52", None),
        ];
        let states: [(&str, &[&[&str]]); 4] = [
            (
                "SELECT * FROM k ORDER BY id",
                &[
                    &["1", "'a'", "10", "20", "1"],
                    &["52", "'fd'", "3", "6", "2"],
                ],
            ),
            ("SELECT * FROM wr ORDER BY u", &[&["'a'", "7", "21"]]),
            ("SELECT * FROM tk ORDER BY id", &[&["1", "'a'", "3", "4"]]),
            ("SELECT count(*) FROM src", &[&["0"]]),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            for s in setup {
                fconn
                    .execute(s)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
                rconn
                    .execute_batch(s)
                    .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
            }
            for (sql, stock_error) in steps {
                let stock = rconn.execute_batch(sql).map_err(|e| e.to_string());
                match (stock_error, &stock) {
                    (Some(message), Err(err)) => {
                        assert!(err.contains(message), "stock error `{sql}`: {err}");
                    }
                    (None, Ok(())) => {}
                    _ => panic!("stock answer changed for `{sql}`: {stock:?}"),
                }
                let frank = fconn
                    .execute(sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string());
                match (stock_error, &frank) {
                    (Some(message), Err(err)) => assert!(
                        err.contains(message),
                        "bd-lmy1i (file_backed={file_backed}) `{sql}`: frank {err}, stock {message}"
                    ),
                    (None, Ok(())) => {}
                    _ => panic!(
                        "bd-lmy1i (file_backed={file_backed}) `{sql}`: frank {frank:?}, \
                         stock {stock:?}"
                    ),
                }
            }
            for (q, pinned) in states {
                let pinned: Vec<Vec<String>> = pinned
                    .iter()
                    .map(|row| row.iter().map(|v| (*v).to_owned()).collect())
                    .collect();
                let stock = sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(stock, pinned, "stock state: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                assert_eq!(
                    frank, stock,
                    "bd-lmy1i (file_backed={file_backed}) state: {q}"
                );
            }
        }
    });
}
