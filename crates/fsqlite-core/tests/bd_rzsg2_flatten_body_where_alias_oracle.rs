#![allow(
    clippy::await_holding_lock,
    reason = "the process-global VDBE opcode counter needs each test serialized"
)]

//! bd-rzsg2: a WHERE may name a result alias of its own SELECT, which stock
//! resolves to the aliased expression when no FROM column has that name. Two
//! paths lost the alias:
//!
//! - Flattening a FROM subquery (`flatten_from_subquery_select`, also used by
//!   a single-use CTE that is inlined and by a simple view) hoisted the body's
//!   WHERE into the outer statement, where the body's aliases do not exist:
//!   `SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)` failed with
//!   "no such column: x" (stock: [[1]]). An outer alias spelled like the body
//!   alias captured the name instead and filtered on the wrong column:
//!   `SELECT y AS x FROM (...)` returned no rows. Fixed by 5d43af54f, which
//!   keeps the body's aliases when it flattens.
//! - A grouped core's WHERE reached the grouped executors and the grouped
//!   codegen with the alias unresolved, so `SELECT p AS x, q AS y FROM s WHERE
//!   x > 5 GROUP BY q` failed with "no such column: x" (stock: [[8, 1], [8,
//!   3]]). The statement rewrite stage now resolves such a name to the aliased
//!   expression in every grouped core, as stock's name resolution does.
//!
//! `body_where_names_body_alias_like_stock` compares each statement with
//! rusqlite's bundled SQLite 3.54.1 (rows, or the error message), in memory
//! and file-backed, ad hoc and prepared, with `fsqlite.parity_cert_strict`
//! OFF, and ON: every shape that runs compiled (the flattened subqueries and
//! views) must answer as stock does; a CTE body, an ordered body and the
//! grouped executor are in-memory paths, so there strict mode's refusal is
//! accepted in place of stock's answer. The
//! negative cases: a FROM column spelled like an alias wins
//! over it, an alias that renames its own column, a name that is neither an
//! alias nor a column, a qualified name, and an alias of an aggregate (stock:
//! "misuse of aggregate").
//!
//! `legal_flattening_still_seeks` bounds the opcodes of subqueries that are
//! flattened (an outer rowid equality then seeks the base table), with strict
//! mode ON, and a control the flattener declines (which reads every row).

use std::sync::{Mutex, MutexGuard};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use fsqlite_vdbe::engine::{reset_vdbe_metrics, set_vdbe_metrics_enabled, vdbe_metrics_snapshot};

static SERIAL: Mutex<()> = Mutex::new(());

fn serial() -> MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

const SETUP: &str = "CREATE TABLE s(p, q); \
                     INSERT INTO s VALUES (8, 1), (2, 5), (8, 3); \
                     CREATE TABLE s2(p, q, x); \
                     INSERT INTO s2 VALUES (8, 1, 0), (2, 5, 9); \
                     CREATE VIEW v AS SELECT p AS x, q AS y FROM s WHERE x > 5; \
                     CREATE VIEW vg AS SELECT p AS x, q AS y FROM s WHERE x > 5 GROUP BY q;";

const REFUSAL: &str = "in-memory fallback disabled in strict parity-cert mode";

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

/// Stock's message alone, without the SQL text rusqlite appends.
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

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

/// Statements that run compiled (flattened, or a materialized FROM subquery),
/// checked with strict mode OFF and ON.
const COMPILED_CASES: &[&str] = &[
    // The bead's first two statements (its third, a CTE, is in FALLBACK_CASES).
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT x AS z FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    // An outer alias spelled like the body alias must not capture it.
    "SELECT y AS x FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT y AS x FROM (SELECT p AS x, q AS y FROM s WHERE x > 5) ORDER BY 1",
    // A simple view, an outer WHERE, `*`, an aggregate outer query, and an
    // alias of an expression (the strict flattener) named in another case.
    "SELECT y FROM v",
    "SELECT y AS x FROM v",
    "SELECT * FROM v",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5) WHERE y < 3",
    "SELECT count(*) FROM (SELECT p AS x, q AS y FROM s WHERE x > 5)",
    "SELECT y FROM (SELECT p AS x, q + 0 AS y FROM s WHERE X > 5)",
    "SELECT y FROM (SELECT p + 0 AS x, q AS y FROM s WHERE x > 5 AND q < 5)",
    // Negative: a FROM column spelled like the alias wins (s2.x), an alias
    // that renames its own column, an unknown name, a qualified name.
    "SELECT y FROM (SELECT p AS x, q AS y FROM s2 WHERE x > 5)",
    "SELECT y AS x FROM (SELECT p AS x, q AS y FROM s2 WHERE x > 5)",
    "SELECT p FROM (SELECT p AS p, q AS y FROM s WHERE p > 5)",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE zz > 5)",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE s.x > 5)",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE p > 5)",
];

/// Statements that run an in-memory path, which strict mode refuses on every
/// tree whether or not the WHERE names an alias (the grouped executor, a
/// materialized CTE, an ordered FROM subquery): checked with strict OFF.
const FALLBACK_CASES: &[&str] = &[
    // A CTE body (materialized unless inlined for an outer LIMIT, and NOT
    // MATERIALIZED), and an ordered body, which is never flattened.
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w LIMIT 1",
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w",
    "WITH w AS NOT MATERIALIZED (SELECT p AS x, q AS y FROM s WHERE x > 5) SELECT y FROM w",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5 ORDER BY y)",
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5 ORDER BY y) SELECT y FROM w LIMIT 1",
    // The grouped executor.
    "SELECT p AS x, q AS y FROM s WHERE x > 5 GROUP BY q",
    "SELECT p AS x, q AS y FROM s WHERE x > 5 GROUP BY y",
    "SELECT p AS x, q AS y FROM s WHERE x > 5 AND y < 3 GROUP BY y ORDER BY y",
    "SELECT p AS x, count(*) AS c FROM s WHERE x > 5 GROUP BY x",
    "SELECT p + 1 AS x, count(*) FROM s WHERE x > 5 GROUP BY p",
    "SELECT p AS x, sum(q) AS c FROM s WHERE x > 5 GROUP BY x HAVING c > 1",
    "SELECT y FROM (SELECT p AS x, q AS y FROM s WHERE x > 5 GROUP BY y)",
    "SELECT x FROM (SELECT p AS x, count(*) AS c FROM s WHERE x > 5 GROUP BY x)",
    "WITH w AS (SELECT p AS x, q AS y FROM s WHERE x > 5 GROUP BY y) SELECT y FROM w",
    "SELECT y FROM vg",
    // Negative: the FROM column wins, an unknown name, an aggregate's alias.
    "SELECT p AS x, count(*) FROM s2 WHERE x > 5 GROUP BY p",
    "SELECT q AS p, count(*) FROM s WHERE p > 5 GROUP BY q",
    "SELECT p AS x, count(*) FROM s WHERE zz > 5 GROUP BY x",
    "SELECT p AS x, count(*) AS c FROM s WHERE c > 0 GROUP BY x",
];

/// With `refusal_allowed`, a strict-mode refusal of an in-memory fallback is
/// accepted in place of stock's answer.
async fn divergences(cases: &[&str], strict: bool, refusal_allowed: bool) -> Vec<String> {
    let mut diffs = Vec::new();
    for file_backed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (f, r) = if file_backed {
            (
                Connection::open(dir.path().join("f.db").to_str().unwrap())
                    .await
                    .unwrap(),
                rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
            )
        } else {
            (
                Connection::open(":memory:").await.unwrap(),
                rusqlite::Connection::open_in_memory().unwrap(),
            )
        };
        f.execute_batch(SETUP).await.unwrap();
        r.execute_batch(SETUP).unwrap();
        if strict {
            f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                .await
                .unwrap();
        }
        for sql in cases {
            let stock = rq(&r, sql);
            for prepared in [false, true] {
                let actual = fq(&f, sql, prepared).await;
                let refused = refusal_allowed
                    && actual
                        .as_ref()
                        .is_err_and(|error| error.contains(REFUSAL));
                if actual != stock && !refused {
                    diffs.push(format!(
                        "strict={strict} file={file_backed} prepared={prepared} {sql}: \
                         fsqlite={actual:?}, stock={stock:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    diffs
}

#[test]
fn body_where_names_body_alias_like_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut diffs = divergences(COMPILED_CASES, false, false).await;
        diffs.extend(divergences(COMPILED_CASES, true, false).await);
        diffs.extend(divergences(FALLBACK_CASES, false, false).await);
        diffs.extend(divergences(FALLBACK_CASES, true, true).await);
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

const PLAN_ROWS: i64 = 2000;
/// Opcodes one seek of the flattened statement may run; reading every row
/// of the materialized subquery runs several per row.
const PLAN_LIMIT: u64 = 400;

#[test]
fn legal_flattening_still_seeks() {
    // Flattenable: no alias in the body WHERE, an alias that renames its own
    // column, a body WHERE naming its alias `y` (rewritten to `q`), and one
    // naming an alias spelled like a column of `t` (the column).
    const FLATTENED: &[&str] = &[
        "SELECT y FROM (SELECT id, q AS y FROM t WHERE q >= 0) WHERE id = 7",
        "SELECT y FROM (SELECT id AS id, q AS y FROM t WHERE id > 0) WHERE id = 7",
        "SELECT y FROM (SELECT id, q AS y FROM t) WHERE id = 7",
        "SELECT y FROM (SELECT id, q AS y FROM t WHERE y >= 0) WHERE id = 7",
        "SELECT y FROM (SELECT id, id + 0 AS q, q AS y FROM t WHERE q >= 0) WHERE id = 7",
        // bd-3kwf5: a body's ORDER BY moves into a plain outer query, as stock
        // 3.54.1 flattens it (EXPLAIN QUERY PLAN: SEARCH t USING INTEGER PRIMARY
        // KEY (rowid=?)); this was the control before.
        "SELECT y FROM (SELECT id, q AS y FROM t ORDER BY q) WHERE id = 7",
    ];
    // Not flattened (the control): a body with ORDER BY and LIMIT under the
    // outer WHERE (flattenSubquery restriction 19; stock runs it as a
    // co-routine that scans t).
    const MATERIALIZED: &[&str] =
        &["SELECT y FROM (SELECT id, q AS y FROM t ORDER BY q LIMIT 1000000) WHERE id = 7"];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let f = Connection::open(dir.path().join("plan.db").to_str().unwrap())
            .await
            .unwrap();
        f.execute_batch(&format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, q INTEGER);\
             INSERT INTO t WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c \
               WHERE i < {PLAN_ROWS}) SELECT i, i % 13 FROM c;"
        ))
        .await
        .unwrap();
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        let mut report = Vec::new();
        let mut wrong = Vec::new();
        for (sql, flattened) in FLATTENED
            .iter()
            .map(|sql| (*sql, true))
            .chain(MATERIALIZED.iter().map(|sql| (*sql, false)))
        {
            set_vdbe_metrics_enabled(true);
            reset_vdbe_metrics();
            let rows = f.query(sql).await;
            let opcodes = vdbe_metrics_snapshot().opcodes_executed_total;
            set_vdbe_metrics_enabled(false);
            let answer: Vec<Vec<String>> = match rows {
                Ok(rows) => rows
                    .iter()
                    .map(|row| row.values().iter().map(tag_f).collect())
                    .collect(),
                Err(error) => {
                    wrong.push(format!("  `{sql}` failed: {error}"));
                    continue;
                }
            };
            report.push(format!("  {opcodes:>8} flattened={flattened} `{sql}`"));
            if answer != vec![vec!["int:7".to_owned()]] {
                wrong.push(format!("  `{sql}` answered {answer:?}, want [[int:7]]"));
            }
            if (opcodes <= PLAN_LIMIT) != flattened {
                wrong.push(format!("  {opcodes} opcodes, flattened={flattened}: `{sql}`"));
            }
        }
        f.close().await.unwrap();
        eprintln!(
            "opcodes per statement (limit {PLAN_LIMIT}):\n{}",
            report.join("\n")
        );
        assert!(
            wrong.is_empty(),
            "flattened statements must seek (at most {PLAN_LIMIT} opcodes) and the declined \
             ones read every row:\n{}",
            wrong.join("\n")
        );
    });
}
