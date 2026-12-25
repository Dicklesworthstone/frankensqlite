#![recursion_limit = "512"]

//! bd-9gl3w: a two-table join with a LIMIT and no ORDER BY ran the whole join
//! in the materializing executor and only then truncated it (80k rows: 42 ms
//! per `... JOIN k ON t.g = k.g LIMIT 5`, stock under 1 ms). The VDBE join
//! codegen now compiles LIMIT/OFFSET where it emits each row, and a lookup
//! join (a rowid or index seek per outer row) with a LIMIT runs there, so it
//! stops after its last row. bd-ct8zm also routes unordered nested-loop joins
//! there when LIMIT/OFFSET can stop or skip row expression evaluation.
//!
//! The keepers compare rows, in order, with rusqlite's bundled SQLite for
//! lookup joins (INNER and LEFT, rowid, index and UNIQUE text seeks, WHERE
//! terms on both sides), unindexed joins, `*`, aliases, and every LIMIT form:
//! zero, negative, past the end,
//! `LIMIT a, b`, expressions, a subquery, and parameters (anonymous ones
//! numbered in text order), ad hoc and prepared. The shapes are also checked
//! as correlated EXISTS probes, which now carry LIMIT 1 over a lookup join.
//! The opcode keeper pins the early exit: the hot-path profile counters are
//! process-global, so the tests here run one at a time. Chains of three or
//! more tables in their written order (bd-w4pr1.38.4) and `CROSS JOIN ... ON`
//! (bd-w4pr1.38.5) take the same lanes and are covered with them. A join whose
//! loops deliver its ORDER BY, or the first terms of it, ends with its LIMIT
//! as well (bd-w4pr1.38.9).
//!
//! Left out, each diverging the same way before this change: a correlated
//! EXISTS with a WHERE term on the joined table (bd-jf4s4) or with an OFFSET
//! (bd-zje20). `k JOIN t ON t.g = k.g` is left
//! out because stock scans `t` first and fsqlite scans `k`.

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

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

type Rows = Result<Vec<Vec<String>>, String>;

fn tag_rows(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.values().iter().map(tag_f).collect())
        .collect()
}

/// Stock's error message. For an error found while preparing, rusqlite's
/// Display appends the SQL text and the error offset; keep the message alone.
fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str, params: &[i64]) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

const SCHEMA: &str = "\
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, g INTEGER, n INTEGER);\
CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
CREATE TABLE u(id INTEGER PRIMARY KEY, tid INTEGER, w TEXT);\
CREATE INDEX u_tid ON u(tid);\
CREATE TABLE p(id INTEGER PRIMARY KEY, code TEXT UNIQUE, note TEXT);\
CREATE TABLE q(x INTEGER, y TEXT);\
INSERT INTO t WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 60) \
  SELECT i, 'v' || (i % 7), i % 9, i % 5 FROM s;\
INSERT INTO k WITH RECURSIVE s(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM s WHERE i < 6) \
  SELECT i, 'k' || i FROM s;\
INSERT INTO u WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40) \
  SELECT i, i % 25 + 3, 'w' || i FROM s;\
INSERT INTO p VALUES (1, 'v3', 'p3'), (2, 'v0', 'p0'), (3, 'v4', 'p4'), (4, 'v1', 'p1');\
INSERT INTO q VALUES (2, 'q2a'), (4, 'q4'), (2, 'q2b'), (0, 'q0');";

/// Join shapes, and whether a correlated EXISTS probes each. Stock scans `t`
/// as the outer table of every one (EXPLAIN QUERY PLAN), so their unordered
/// rows have one order to compare.
const SHAPES: &[(&str, bool)] = &[
    ("SELECT t.id, k.label FROM t JOIN k ON t.g = k.g", true),
    ("SELECT t.id, k.label FROM t LEFT JOIN k ON t.g = k.g", true),
    ("SELECT t.id, u.w FROM t LEFT JOIN u ON u.tid = t.id", true),
    ("SELECT t.id, p.note FROM t JOIN p ON p.code = t.v", true),
    // bd-jf4s4: its EXISTS form tests the joined table.
    (
        "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.n > 1 AND k.label <> 'k3'",
        false,
    ),
    (
        "SELECT a.id, b.label FROM t AS a LEFT JOIN k AS b ON b.g = a.g WHERE a.n <> 2",
        true,
    ),
    ("SELECT * FROM t JOIN k ON t.g = k.g", true),
    // No index on q.x: a nested loop, which keeps the materializing executor.
    ("SELECT t.id, q.y FROM t JOIN q ON q.x = t.n", true),
    // bd-w4pr1.38.5: CROSS JOIN ... ON, whose written order stock keeps.
    ("SELECT t.id, u.w FROM t CROSS JOIN u ON u.tid = t.id", true),
    (
        "SELECT * FROM t CROSS JOIN k ON t.g = k.g WHERE t.n > 1",
        true,
    ),
    // bd-w4pr1.38.4: chains of lookups in the written order.
    (
        "SELECT t.id, k.label, u.w FROM t CROSS JOIN k ON t.g = k.g CROSS JOIN u ON u.tid = t.id",
        true,
    ),
    (
        "SELECT * FROM t CROSS JOIN k ON t.g = k.g LEFT JOIN u ON u.tid = t.id AND u.id > 5",
        true,
    ),
    (
        "SELECT t.id, u.w, p.note FROM t CROSS JOIN u CROSS JOIN p ON p.code = t.v \
         WHERE u.tid = t.id AND t.n <> 2 AND u.w <> 'w9'",
        false,
    ),
];

/// The LIMIT forms an EXISTS probe also takes; none has an OFFSET past the
/// first row (bd-zje20). The empty one gets EXISTS's own LIMIT 1.
const EXISTS_LIMITS: &[&str] = &[
    "",
    "LIMIT 1",
    "LIMIT 3",
    "LIMIT 0",
    "LIMIT -1",
    "LIMIT 4 OFFSET -3",
    "LIMIT '3'",
    "LIMIT (SELECT 2)",
];

const LIMITS: &[&str] = &[
    "LIMIT 3",
    "LIMIT 3 OFFSET 4",
    "LIMIT 1",
    "LIMIT 0",
    "LIMIT -1",
    "LIMIT -1 OFFSET 50",
    "LIMIT 5 OFFSET 1000",
    "LIMIT 4 OFFSET -3",
    "LIMIT 2, 3",
    "LIMIT 1 + 2 OFFSET 2 * 2",
    "LIMIT '3'",
    "LIMIT (SELECT 2) OFFSET 1",
];

async fn open_pair(
    file_backed: bool,
    dir: &tempfile::TempDir,
) -> (Connection, rusqlite::Connection) {
    open_pair_with(file_backed, dir, SCHEMA).await
}

async fn open_pair_with(
    file_backed: bool,
    dir: &tempfile::TempDir,
    schema: &str,
) -> (Connection, rusqlite::Connection) {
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
    f.execute_batch(schema).await.unwrap();
    r.execute_batch(schema).unwrap();
    (f, r)
}

async fn compare_limits(file_backed: bool) -> (Vec<String>, usize) {
    let dir = tempfile::tempdir().unwrap();
    let (f, r) = open_pair(file_backed, &dir).await;
    let label = if file_backed { "file" } else { "memory" };
    let mut diffs = Vec::new();
    let mut statements = 0usize;
    let mut statements_sql = Vec::new();
    for &(shape, probe_with_exists) in SHAPES {
        statements_sql.extend(LIMITS.iter().map(|limit| format!("{shape} {limit}")));
        if !probe_with_exists {
            continue;
        }
        // The EXISTS probe keeps the shape's rows up to the outer row's id.
        let inner_id = if shape.contains(" AS a ") {
            "a.id"
        } else {
            "t.id"
        };
        let keyword = if shape.contains(" WHERE ") {
            "AND"
        } else {
            "WHERE"
        };
        let correlated = format!("{shape} {keyword} {inner_id} <= o.id");
        statements_sql.extend(EXISTS_LIMITS.iter().map(|limit| {
            format!("SELECT id, EXISTS ({correlated} {limit}) FROM t AS o WHERE o.id % 7 = 0")
        }));
    }
    for sql in &statements_sql {
        statements += 1;
        let fr = f.query(sql).await.map(|rows| tag_rows(&rows));
        let fr = fr.map_err(|e| e.to_string());
        let rr = rq(&r, sql, &[]);
        if fr != rr {
            diffs.push(format!(
                "  [{label}] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
            ));
        }
    }
    f.close().await.unwrap();
    (diffs, statements)
}

#[test]
fn join_limit_matches_stock_in_order() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let (mut diffs, mut statements) = compare_limits(false).await;
        let (file_diffs, file_statements) = compare_limits(true).await;
        diffs.extend(file_diffs);
        statements += file_statements;
        assert!(
            diffs.is_empty(),
            "{} of {statements} statement(s) diverge from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Bound LIMIT/OFFSET parameters, ad hoc and through a prepared statement.
/// Anonymous `?` are numbered in text order: the WHERE's before the LIMIT's,
/// although the LIMIT is evaluated before the join's loops.
#[test]
fn join_limit_parameters_match_stock() {
    let cases: [(&str, &[i64]); 6] = [
        (
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g LIMIT ? OFFSET ?",
            &[3, 2],
        ),
        (
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.n > ? LIMIT ?",
            &[1, 4],
        ),
        (
            "SELECT t.id, u.w FROM t LEFT JOIN u ON u.tid = t.id WHERE t.n <> ? LIMIT ? OFFSET ?",
            &[3, 5, 2],
        ),
        (
            "SELECT t.id, p.note FROM t JOIN p ON p.code = t.v LIMIT ?2 OFFSET ?1",
            &[1, 3],
        ),
        (
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g LIMIT ?1, ?2",
            &[2, 3],
        ),
        (
            "SELECT t.id, k.label FROM t LEFT JOIN k ON t.g = k.g LIMIT ?",
            &[0],
        ),
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| assert_parameters_match_stock(SCHEMA, &cases));
}

/// Every statement with its parameters, ad hoc and prepared, in memory and on
/// a file.
async fn assert_parameters_match_stock(schema: &str, cases: &[(&str, &[i64])]) {
    let mut diffs = Vec::new();
    for file_backed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let (f, r) = open_pair_with(file_backed, &dir, schema).await;
        for (sql, params) in cases {
            let values: Vec<SqliteValue> =
                params.iter().copied().map(SqliteValue::Integer).collect();
            let rr = rq(&r, sql, params);
            let adhoc = f
                .query_with_params(sql, &values)
                .await
                .map(|rows| tag_rows(&rows))
                .map_err(|e| e.to_string());
            let prepared = match f.prepare(sql).await {
                Ok(stmt) => stmt
                    .query_with_params(&values)
                    .await
                    .map(|rows| tag_rows(&rows))
                    .map_err(|e| e.to_string()),
                Err(e) => Err(e.to_string()),
            };
            for (path, fr) in [("ad hoc", adhoc), ("prepared", prepared)] {
                if fr != rr {
                    diffs.push(format!(
                        "  [file={file_backed}, {path}] `{sql}` {params:?}\n     \
                         frank= {fr:?}\n     stock= {rr:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    assert!(
        diffs.is_empty(),
        "{} divergence(s) from rusqlite:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

/// bd-ct8zm: a LIMIT constrains execution, not just the returned vector.
/// Overflowing expressions after the last requested row (or anywhere under
/// LIMIT 0) must stay unevaluated. Sorting by that expression and requesting
/// the overflowing row are controls that must still fail in both engines.
#[test]
fn fallback_select_limits_do_not_evaluate_unreachable_rows() {
    let cases: &[(&str, &[i64])] = &[
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT 1", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT 1 OFFSET 2", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT 1 OFFSET 1", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT -1", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT -1 OFFSET 2", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT ? OFFSET ?", &[1, 2]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT ?, ?", &[2, 1]),
        ("SELECT abs(e.x) FROM e LEFT JOIN u ON u.a = 1 LIMIT 1", &[]),
        ("SELECT abs(e.x), u.a FROM e LEFT JOIN u ON u.a = 2 LIMIT 1 OFFSET 2", &[]),
        ("SELECT e.x FROM e JOIN u ON u.a = 1 WHERE abs(e.x) > 0 LIMIT 1", &[]),
        ("SELECT e.x FROM e JOIN u ON abs(e.x) = u.a LIMIT 1", &[]),
        ("SELECT e.x FROM e JOIN u ON abs(e.x) = u.a LIMIT 0", &[]),
        ("SELECT abs(e.x) FROM e JOIN u ON u.a = 1 ORDER BY abs(e.x) LIMIT 1", &[]),
        ("SELECT abs(x) FROM e GROUP BY x LIMIT 0", &[]),
        ("SELECT abs(x) FROM e GROUP BY x LIMIT ?", &[0]),
        ("SELECT ? + abs(x) FROM e GROUP BY x LIMIT ?", &[7, 0]),
        ("SELECT abs(x) FROM e GROUP BY x LIMIT ?, ?", &[2, 0]),
        ("SELECT abs(x) FROM e GROUP BY x LIMIT 1 - 1 OFFSET NULL", &[]),
        ("SELECT sum(abs(x)) FROM e LIMIT 0", &[]),
        ("SELECT sum(abs(e.x)) FROM e JOIN u ON u.a = 1 GROUP BY u.a LIMIT 0", &[]),
        ("SELECT abs(x), row_number() OVER (ORDER BY x) FROM e LIMIT 0", &[]),
        ("SELECT row_number() OVER (ORDER BY abs(x)) FROM e LIMIT ?", &[0]),
        ("SELECT sum(abs(x)), row_number() OVER (ORDER BY x) FROM e GROUP BY x LIMIT 0", &[]),
        ("SELECT abs(x) FROM e GROUP BY x ORDER BY abs(x) LIMIT 1", &[]),
        ("SELECT row_number() OVER (ORDER BY abs(x)) FROM e LIMIT 1", &[]),
        (
            "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
             SELECT abs(-9223372036854775808)) LIMIT 0",
            &[],
        ),
        (
            "WITH c(v) AS (SELECT v FROM s WHERE k = 2 UNION ALL \
             SELECT abs(-9223372036854775808)) SELECT v FROM c LIMIT ?",
            &[0],
        ),
        // LIMIT cannot suppress errors found during name/function resolution.
        ("SELECT missing FROM e GROUP BY x LIMIT 0", &[]),
        ("SELECT no_such_function(x) FROM e GROUP BY x LIMIT 0", &[]),
        ("WITH c AS (SELECT missing FROM e) SELECT * FROM c LIMIT 0", &[]),
        ("WITH c AS (SELECT no_such_function(x) FROM e) SELECT * FROM c LIMIT 0", &[]),
        ("SELECT * FROM (SELECT x FROM no_such_table) LIMIT 0", &[]),
        ("SELECT abs(x) FROM e GROUP BY x LIMIT NULL", &[]),
    ];
    compare_fallback_limit_cases(cases);
}

/// A plain derived/CTE consumer can bound a UNION ALL source before it
/// materializes. Filters, sorting, set operations, shared/recursive CTEs,
/// and explicit MATERIALIZED retain their existing execution semantics.
const DERIVED_COMPOUND_LIMIT_CASES: &[(&str, &[i64])] = &[
    (
        "SELECT (SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)))",
        &[],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT ?",
        &[1],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 1 OFFSET 1",
        &[],
    ),
    // A FROM-less UNION ALL arm keeps this wrapper as a coroutine in
    // stock, so its skipped source rows still evaluate their projection.
    (
        "SELECT v FROM (SELECT abs(x) AS v FROM e UNION ALL SELECT 99) LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "WITH c(v) AS (SELECT abs(x) FROM e UNION ALL SELECT 99) \
         SELECT v FROM c LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) ORDER BY v LIMIT 1",
        &[],
    ),
    (
        "WITH c(v) AS (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) SELECT v FROM c LIMIT 1",
        &[],
    ),
    (
        "WITH c(v) AS MATERIALIZED (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) SELECT v FROM c LIMIT 1",
        &[],
    ),
    (
        "SELECT q.* FROM (SELECT v AS n, k AS tag FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808), 0) AS q LIMIT 1",
        &[],
    ),
    (
        "WITH c(z) AS (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) SELECT z FROM c LIMIT 1",
        &[],
    ),
    (
        "WITH c(z) AS NOT MATERIALIZED (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) SELECT z FROM c LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = ? UNION ALL SELECT abs(?)) LIMIT ?",
        &[2, i64::MIN, 1],
    ),
    (
        "WITH c(z) AS (SELECT v FROM s WHERE k = ? UNION ALL SELECT abs(?)) \
         SELECT z FROM c LIMIT ?",
        &[2, i64::MIN, 1],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT ? OFFSET ?",
        &[1, -4],
    ),
    (
        "SELECT v FROM (SELECT v FROM s UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 2",
        &[],
    ),
    // The next arm is needed when the first cannot satisfy the limit.
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 99 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 2",
        &[],
    ),
    // Capping before a filter, deduplication or sort changes the answer.
    (
        "SELECT v FROM (SELECT v FROM s WHERE k = 2 UNION ALL \
         SELECT abs(-9223372036854775808)) WHERE v < 0 LIMIT 1",
        &[],
    ),
    (
        "SELECT DISTINCT v FROM (SELECT 1 AS v UNION ALL SELECT 1 UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 2",
        &[],
    ),
    (
        "SELECT v FROM (SELECT 80 AS v UNION SELECT abs(-9223372036854775808)) LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT 80 AS v UNION ALL SELECT abs(-9223372036854775808) \
         ORDER BY 1) LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT 80 AS v UNION ALL SELECT abs(-9223372036854775808) \
         LIMIT 1 OFFSET 1) LIMIT 1",
        &[],
    ),
    (
        "SELECT sum(v) FROM (SELECT 80 AS v UNION ALL \
         SELECT abs(-9223372036854775808)) LIMIT 1",
        &[],
    ),
    (
        "WITH c(v) AS (SELECT 80 UNION ALL SELECT abs(-9223372036854775808)) \
         SELECT c.v FROM c JOIN c AS d ON 1 LIMIT 1",
        &[],
    ),
    // SQLite recognizes recursion without the RECURSIVE keyword too.
    (
        "WITH c(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM c WHERE v < 3) \
         SELECT v FROM c LIMIT 2",
        &[],
    ),
    // Limiting execution does not hide static errors in later arms.
    (
        "SELECT v FROM (SELECT 80 AS v UNION ALL SELECT missing FROM s) LIMIT 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT 80 AS v UNION ALL SELECT no_such_function(0)) LIMIT 1",
        &[],
    ),
];

#[test]
fn derived_compound_limits_do_not_evaluate_unreachable_rows() {
    compare_fallback_limit_cases(DERIVED_COMPOUND_LIMIT_CASES);
}

#[test]
fn derived_compound_limit_rebinds_on_prepared_reuse() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for sql in [
                "SELECT v FROM (SELECT ? AS v UNION ALL \
                 SELECT abs(-9223372036854775808)) LIMIT ?",
                "WITH c(z) AS (SELECT ? UNION ALL SELECT abs(-9223372036854775808)) \
                 SELECT z FROM c LIMIT ?",
            ] {
                let prepared = f.prepare(sql).await.expect(sql);
                for limit in [1, 2, 1] {
                    let params = [7, limit];
                    let values = params.map(SqliteValue::Integer);
                    let expected = rq(&r, sql, &params);
                    let actual = prepared
                        .query_with_params(&values)
                        .await
                        .map(|rows| tag_rows(&rows))
                        .map_err(|error| error.to_string());
                    assert_eq!(
                        actual, expected,
                        "file={file_backed} {sql} {params:?}: recompute source cap for each execution"
                    );
                }
            }
            f.close().await.unwrap();
        }
    });
}

/// A positive OFFSET must skip expressions inside each compound arm; a
/// materialized LIMIT+OFFSET prefix still evaluates these unreachable rows.
#[test]
fn compound_offsets_skip_unreachable_projection_rows() {
    let cases: &[(&str, &[i64])] = &[
        ("SELECT abs(x) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2", &[]),
        (
            "SELECT v FROM (SELECT abs(x) AS v FROM e UNION ALL SELECT 99 FROM u) \
             LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "WITH c(v) AS (SELECT abs(x) FROM e UNION ALL SELECT 99 FROM u) \
             SELECT v FROM c LIMIT 1 OFFSET 2",
            &[],
        ),
    ];
    compare_fallback_limit_cases(cases);
}

const COMPOUND_OFFSET_CARDINALITY_CASES: &[(&str, &[i64])] = &[
    (
        "SELECT sum(v) FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT sum(v) FROM s UNION ALL SELECT 99 UNION ALL SELECT 100 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT count(*) FROM s UNION ALL SELECT 99 LIMIT -1 OFFSET 2",
        &[],
    ),
    (
        "SELECT min(v) FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT sum(v) FROM s WHERE k < 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT count(*) FROM s WHERE k < 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT sum(v) FROM s HAVING 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT sum(v) FROM s HAVING 1 UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT v FROM s WHERE k = 1 UNION ALL SELECT sum(v) FROM s \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT sum(v) FROM s GROUP BY k % 2 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT DISTINCT 1 FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT row_number() OVER () FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
        &[],
    ),
    (
        "SELECT (SELECT sum(v) FROM s) FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT v FROM s WHERE CASE WHEN k = 3 THEN abs(-9223372036854775808) \
         ELSE v END > 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT v FROM s WHERE random() IS NOT NULL AND \
         CASE WHEN k = 3 THEN abs(-9223372036854775808) ELSE v END > 0 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    // A larger offset, an unlimited result, and ORDER BY must still reach
    // the failing predicate; LIMIT cannot suppress work needed for those rows.
    (
        "SELECT v FROM s WHERE CASE WHEN k = 3 THEN abs(-9223372036854775808) \
         ELSE v END > 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT v FROM s WHERE CASE WHEN k = 3 THEN abs(-9223372036854775808) \
         ELSE v END > 0 UNION ALL SELECT 99 LIMIT -1 OFFSET 1",
        &[],
    ),
    (
        "SELECT v FROM s WHERE CASE WHEN k = 3 THEN abs(-9223372036854775808) \
         ELSE v END > 0 UNION ALL SELECT 99 ORDER BY v LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT ? + v FROM s WHERE k >= ? UNION ALL SELECT ? LIMIT ? OFFSET ?",
        &[10, 1, 99, 1, 1],
    ),
    (
        "SELECT sum(v) FROM s UNION ALL SELECT ? LIMIT ?, ?",
        &[99, 2, 1],
    ),
    (
        "SELECT v FROM s WHERE k < 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    ("SELECT v FROM s UNION ALL SELECT 99 LIMIT -1 OFFSET 2", &[]),
    (
        "SELECT v FROM s UNION ALL SELECT 99 LIMIT 1 OFFSET 9223372036854775807",
        &[],
    ),
    (
        "SELECT CASE WHEN x < 0 THEN abs(x) ELSE x END FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(x) FROM e WHERE x IN (1, -9223372036854775808, 3) UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(x) FROM e WHERE x IN e UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(e.x) FROM e JOIN u ON u.a = 1 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT s.v FROM s LEFT JOIN u ON u.a = 1 WHERE \
         CASE WHEN s.k = 3 THEN abs(-9223372036854775808) ELSE s.v END > 0 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT (SELECT abs(inner_e.x) FROM e AS inner_e \
         WHERE inner_e.rowid = outer_e.rowid) FROM e AS outer_e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(x) IN (SELECT v FROM s ORDER BY v LIMIT 1 OFFSET 1) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
        &[],
    ),
    // The interpreted correlated/join lanes report the same progress after
    // filtering and before projection, including an exhausted first arm.
    (
        "SELECT (SELECT abs(e.x)) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e WHERE e.x <> 0 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e UNION ALL SELECT 99 LIMIT -1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e NOT INDEXED \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM main.e UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) FROM e JOIN u ON u.a = 1 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT EXISTS(SELECT 1 FROM u WHERE abs(e.x) > 0) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(e.x)) IN (SELECT v FROM s) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT (SELECT abs(CASE WHEN s.k = 1 THEN -9223372036854775808 ELSE s.v END)) \
         FROM s WHERE random() IS NOT NULL AND \
         CASE WHEN k = 3 THEN abs(-9223372036854775808) ELSE v END > 0 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT (SELECT abs(s.v)) FROM s WHERE \
         CASE WHEN k = 3 THEN abs(-9223372036854775808) ELSE v END > 0 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(e.x) FROM e CROSS JOIN u UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(e.x) FROM e CROSS JOIN u UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
        &[],
    ),
    (
        "SELECT abs(e.x) FROM e CROSS JOIN u UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
        &[],
    ),
    (
        "SELECT abs(d.x) FROM (SELECT x FROM e) AS d CROSS JOIN u \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT abs(-9223372036854775808) FROM sqlite_schema \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 100",
        &[],
    ),
    (
        "SELECT abs(-9223372036854775808) FROM main.sqlite_schema WHERE name = 'e' \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT count(*) FROM sqlite_schema UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        &[],
    ),
    (
        "SELECT count(*) FROM sqlite_schema WHERE name = 'offset_absent' \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT abs(-9223372036854775808) FROM sqlite_schema WHERE name = 'offset_absent' \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    // Aggregate state is finalized even when its output row is skipped, but
    // a scalar wrapper used only by that output is evaluated after OFFSET.
    (
        "SELECT abs(sum(x)) FROM e WHERE x < 0 UNION ALL SELECT 99 FROM u \
         LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT abs(sum(x)) AS v FROM e WHERE x < 0 HAVING 1 \
         UNION ALL SELECT 99 FROM u LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT abs(sum(x)) AS v FROM e WHERE x < 0 HAVING v > 0 \
         UNION ALL SELECT 99 FROM u LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT sum(abs(x)) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
        &[],
    ),
    // These source shapes cannot flatten into the consumer. Its OFFSET must
    // not suppress a source projection that SQLite evaluates in a coroutine.
    (
        "SELECT v FROM (SELECT abs(sum(x)) AS v FROM e WHERE x < 0 \
         UNION ALL SELECT 99 FROM u) LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "WITH c(v) AS (SELECT abs(sum(x)) FROM e WHERE x < 0 \
         UNION ALL SELECT 99 FROM u) SELECT v FROM c LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT DISTINCT abs(x) AS v FROM e WHERE x < 0 \
         UNION ALL SELECT 99 FROM u) LIMIT 1 OFFSET 1",
        &[],
    ),
    (
        "SELECT v FROM (SELECT abs(x) AS v, row_number() OVER () AS n FROM e WHERE x < 0 \
         UNION ALL SELECT 99, 1 FROM u) LIMIT 1 OFFSET 1",
        &[],
    ),
];

/// OFFSET belongs to the arm's output stream. It must neither count aggregate
/// input rows nor run a second, unbounded copy of the arm's WHERE expression.
#[test]
fn compound_offsets_use_output_cardinality_and_stop_predicates() {
    compare_fallback_limit_cases(COMPOUND_OFFSET_CARDINALITY_CASES);
}

#[cfg(feature = "ext-json")]
#[test]
fn compound_offsets_preserve_table_function_projection_skips() {
    let cases: &[(&str, &[i64])] = &[
        (
            "SELECT abs(value) FROM json_each('[1,-9223372036854775808,3]') \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT abs(value) FROM json_each('[1,-9223372036854775808,3]') \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
            &[],
        ),
    ];
    compare_fallback_limit_cases(cases);
}

#[cfg(feature = "ext-fts5")]
#[test]
fn compound_offsets_preserve_live_virtual_table_projection_skips() {
    let cases: &[(&str, &[i64])] = &[
        (
            "SELECT abs(CAST(x AS INTEGER)) FROM offset_fts UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT abs(CAST(x AS INTEGER)) FROM offset_fts UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT abs(CAST(x AS INTEGER)) FROM offset_fts UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
            &[],
        ),
        (
            "SELECT abs(CAST(x AS INTEGER)) FROM offset_fts UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
            &[],
        ),
    ];
    compare_fallback_limit_cases_with_setup(
        cases,
        "CREATE VIRTUAL TABLE offset_fts USING fts5(x); \
         INSERT INTO offset_fts VALUES ('1'), ('-9223372036854775808'), ('3');",
    );
}

struct OffsetPredicateCalls(Arc<AtomicUsize>);

impl fsqlite_func::ScalarFunction for OffsetPredicateCalls {
    fn name(&self) -> &'static str {
        "offset_predicate"
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(args[0].clone())
    }
}

#[test]
fn compound_offsets_preserve_single_predicate_evaluation_on_prepared_reuse() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            let setup = "CREATE TABLE probe(k INTEGER, v INTEGER); \
                         INSERT INTO probe VALUES (1, -9223372036854775808), (2, 80), (3, 30);";
            f.execute_batch(setup).await.unwrap();
            r.execute_batch(setup).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            f.register_nondeterministic_scalar_function(OffsetPredicateCalls(Arc::clone(&calls)));
            // The registered function is the identity with an observable call
            // count. Stock's equivalent predicate supplies the row/error oracle.
            let stock_sql = "SELECT abs(v) FROM probe WHERE k > 0 \
                             UNION ALL SELECT 99 LIMIT ? OFFSET ?";
            for sql in [
                "SELECT abs(v) FROM probe WHERE offset_predicate(k) > 0 \
                 UNION ALL SELECT 99 LIMIT ? OFFSET ?",
                "SELECT (SELECT abs(probe.v)) FROM probe WHERE offset_predicate(k) > 0 \
                 UNION ALL SELECT 99 LIMIT ? OFFSET ?",
            ] {
                let prepared = f.prepare(sql).await.unwrap();
                for (limit, offset, expected_calls) in [
                    (1, 1, 2),
                    (2, 1, 3),
                    (1, 3, 3),
                    (1, 4, 3),
                    (0, 1, 0),
                    (1, 0, 1),
                    (1, 1, 2),
                ] {
                    let expected = rq(&r, stock_sql, &[limit, offset]);
                    let values = [SqliteValue::Integer(limit), SqliteValue::Integer(offset)];
                    for prepared_path in [false, true] {
                        calls.store(0, Ordering::Relaxed);
                        let actual = if prepared_path {
                            prepared.query_with_params(&values).await
                        } else {
                            f.query_with_params(sql, &values).await
                        }
                        .map(|rows| tag_rows(&rows))
                        .map_err(|error| error.to_string());
                        assert_eq!(
                            actual, expected,
                            "file={file_backed} prepared={prepared_path} {limit}/{offset}: {sql}"
                        );
                        assert_eq!(
                            calls.load(Ordering::Relaxed),
                            expected_calls,
                            "predicate replay or excess scan: {limit}/{offset}: {sql}"
                        );
                    }
                }
                drop(prepared);
            }
            f.close().await.unwrap();
        }
    });
}

fn compare_fallback_limit_cases(cases: &[(&str, &[i64])]) {
    compare_fallback_limit_cases_with_setup(cases, "");
}

fn compare_fallback_limit_cases_with_setup(cases: &[(&str, &[i64])], extra_setup: &str) {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            let setup = "CREATE TABLE e(x INTEGER); \
                         INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                         CREATE TABLE s(k INTEGER, v INTEGER); \
                         INSERT INTO s VALUES (1, 10), (2, 80), (3, 30); \
                         ALTER TABLE u ADD COLUMN a INTEGER; \
                         DELETE FROM u; INSERT INTO u(id, a) VALUES (1, 1);";
            f.execute_batch(setup).await.unwrap();
            r.execute_batch(setup).unwrap();
            if !extra_setup.is_empty() {
                f.execute_batch(extra_setup).await.unwrap();
                r.execute_batch(extra_setup).unwrap();
            }
            for &(sql, params) in cases {
                let values: Vec<_> = params.iter().copied().map(SqliteValue::Integer).collect();
                let stock = rq(&r, sql, params);
                let direct = f
                    .query_with_params(sql, &values)
                    .await
                    .map(|rows| tag_rows(&rows))
                    .map_err(|error| error.to_string());
                let prepared = match f.prepare(sql).await {
                    Ok(statement) => statement
                        .query_with_params(&values)
                        .await
                        .map(|rows| tag_rows(&rows))
                        .map_err(|error| error.to_string()),
                    Err(error) => Err(error.to_string()),
                };
                for (path, actual) in [("direct", direct), ("prepared", prepared)] {
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} {path} {sql} {params:?}: \
                             fsqlite={actual:?}, stock={stock:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// The comma spelling numbers the OFFSET first, even though the engine must
/// evaluate the LIMIT first. Bind each prepared statement twice to catch reuse.
#[test]
fn pagination_binds_in_sql_text_order() {
    type PageCase = (&'static str, [i64; 2], &'static [i64], &'static [i64]);

    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let shapes = [
            "SELECT id FROM t WHERE id BETWEEN 1 AND 6 ORDER BY id",
            "SELECT t.id FROM t JOIN k ON k.g = t.g WHERE t.id <= 6 ORDER BY t.id",
            "SELECT min(id) AS id FROM t WHERE id <= 6 GROUP BY id ORDER BY id",
            "SELECT id FROM t WHERE id <= 3 UNION ALL SELECT id FROM t WHERE id BETWEEN 4 AND 6 ORDER BY id",
        ];
        let cases: &[PageCase] = &[
            ("LIMIT ?, ?", [2, 3], &[3, 4, 5], &[4, 5]),
            ("LIMIT ? OFFSET ?", [2, 3], &[4, 5], &[3, 4, 5]),
            ("LIMIT ?1, ?2", [2, 3], &[3, 4, 5], &[4, 5]),
            ("LIMIT (SELECT ? + 1), max(?, 0)", [1, 3], &[3, 4, 5], &[5]),
            ("LIMIT :skip, :take + :skip", [1, 2], &[2, 3, 4], &[3, 4, 5]),
            ("LIMIT ?, ?", [0, 2], &[1, 2], &[]),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for shape in shapes {
                for &(limit, [a, b], first_page, second_page) in cases {
                    let sql = format!("{shape} {limit}");
                    let prepared = f.prepare(&sql).await.expect(&sql);
                    for (params, ids) in [([a, b], first_page), ([b, a], second_page)] {
                        let expected: Vec<_> =
                            ids.iter().map(|id| vec![format!("int:{id}")]).collect();
                        assert_eq!(rq(&r, &sql, &params).unwrap(), expected, "stock {sql}");
                        let values = params.map(SqliteValue::Integer);
                        let rows = f
                            .query_with_params(&sql, &values)
                            .await
                            .unwrap_or_else(|err| panic!("ad hoc {sql} {params:?}: {err}"));
                        assert_eq!(tag_rows(&rows), expected, "ad hoc {sql} {params:?}");
                        let rows = prepared
                            .query_with_params(&values)
                            .await
                            .unwrap_or_else(|err| panic!("prepared {sql} {params:?}: {err}"));
                        assert_eq!(tag_rows(&rows), expected, "prepared {sql} {params:?}");
                    }
                }
            }
            // Splitting a compound into arms must preserve the slot numbers
            // of predicates in both arms and of both trailing operands.
            let sql = "SELECT id FROM t WHERE id <= ? UNION ALL \
                       SELECT id FROM t WHERE id > ? AND id <= 6 ORDER BY id LIMIT ?, ?";
            let prepared = f.prepare(sql).await.expect(sql);
            for (params, ids) in [([3, 3, 2, 3], [3, 4, 5]), ([1, 4, 0, 6], [1, 5, 6])] {
                let expected: Vec<_> = ids.iter().map(|id| vec![format!("int:{id}")]).collect();
                assert_eq!(rq(&r, sql, &params).unwrap(), expected);
                let values = params.map(SqliteValue::Integer);
                let rows = f.query_with_params(sql, &values).await.expect(sql);
                assert_eq!(tag_rows(&rows), expected);
                let rows = prepared.query_with_params(&values).await.expect(sql);
                assert_eq!(tag_rows(&rows), expected);
            }
            f.close().await.unwrap();
        }
    });
}

const ROWS: i64 = 20_000;

/// Opcodes allowed for a LIMIT 10 lookup join: it stops after its tenth
/// row. Running the join to the end costs at least one opcode per outer row.
const MAX_LIMITED_OPCODES: u64 = 5_000;

#[test]
fn join_limit_stops_after_its_last_row() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("f.db");
            let conn = if file_backed {
                Connection::open(path.to_str().unwrap()).await.unwrap()
            } else {
                Connection::open(":memory:").await.unwrap()
            };
            conn.execute_batch(&format!(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, g INTEGER);\
                 INSERT INTO t SELECT value, 'v' || value, value % 50 \
                   FROM generate_series(1, {ROWS});\
                 CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
                 INSERT INTO k SELECT value, 'k' || value FROM generate_series(0, 49);"
            ))
            .await
            .expect("schema");
            for join in [
                "SELECT t.v, k.label FROM t JOIN k ON t.g = k.g",
                // bd-w4pr1.38.5 and .4: CROSS JOIN ... ON, and a chain.
                "SELECT t.v, k.label FROM t CROSS JOIN k ON t.g = k.g",
                "SELECT t.v, k.label FROM t JOIN k ON t.g = k.g JOIN k AS l ON l.g = k.g",
            ] {
                let mut opcodes = Vec::new();
                for limit in ["LIMIT 10", "LIMIT -1"] {
                    let sql = format!("{join} {limit}");
                    let (rows, ran) = count_opcodes(&conn, &sql).await;
                    opcodes.push(ran);
                    let expected = if limit == "LIMIT 10" {
                        10
                    } else {
                        ROWS as usize
                    };
                    assert_eq!(rows.len(), expected, "`{sql}` (file={file_backed})");
                    assert_eq!(
                        rows[0],
                        ["text:v1".to_owned(), "text:k1".to_owned()],
                        "`{sql}` (file={file_backed})"
                    );
                }
                eprintln!(
                    "bd-9gl3w (file={file_backed}) `{join}`: LIMIT 10 ran {} opcodes, LIMIT -1 \
                     ran {}",
                    opcodes[0], opcodes[1]
                );
                assert!(
                    opcodes[0] > 0 && opcodes[0] <= MAX_LIMITED_OPCODES,
                    "bd-9gl3w (file={file_backed}) `{join}`: LIMIT 10 ran {} VDBE opcodes; it \
                     must run in the VDBE (more than 0) and stop after its tenth row (at most \
                     {MAX_LIMITED_OPCODES})",
                    opcodes[0]
                );
                assert!(
                    opcodes[1] >= ROWS as u64,
                    "bd-9gl3w (file={file_backed}) `{join}`: LIMIT -1 ran {} opcodes for {ROWS} \
                     outer rows; the counter does not see this statement",
                    opcodes[1]
                );
            }
            conn.close().await.unwrap();
        }
    });
}

/// The rows of `sql` and how many VDBE opcodes it ran.
async fn count_opcodes(conn: &Connection, sql: &str) -> (Vec<Vec<String>>, u64) {
    set_hot_path_profile_enabled(true);
    reset_hot_path_profile();
    let rows = conn.query(sql).await;
    let ran = hot_path_profile_snapshot().vdbe.opcodes_executed_total;
    set_hot_path_profile_enabled(false);
    let rows = rows.unwrap_or_else(|err| panic!("`{sql}`: {err}"));
    (tag_rows(&rows), ran)
}

/// bd-w4pr1.38.4: a chain of lookups whose WHERE, or an inner ON, pins an
/// indexed column of its first table seeks that table's rows. Three customers
/// have the region at either size, so four times the customers must not cost
/// more; a term no index serves (`c.name`) is the control that does scan.
#[test]
fn a_filtered_chain_reads_only_the_driving_rows_it_needs() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let seeking = [
            "SELECT c.id, o.day, i.sku FROM cust c JOIN ord o ON o.cust_id = c.id \
             JOIN item i ON i.ord_id = o.id WHERE c.region = 'r7'",
            "SELECT c.id, o.day, i.sku FROM cust c JOIN ord o ON o.cust_id = c.id \
             JOIN item i ON i.ord_id = o.id AND c.region = 'r7'",
            "SELECT c.id, o.day, i.sku FROM cust c JOIN ord o ON o.cust_id = c.id \
             LEFT JOIN item i ON i.ord_id = o.id WHERE c.region = 'r7' AND o.day >= 0",
            "SELECT c.id, o.day, i.sku FROM cust c, ord o, item i \
             WHERE o.cust_id = c.id AND i.ord_id = o.id AND c.region = 'r7'",
            "SELECT count(*), sum(i.id), max(o.day) FROM cust c JOIN ord o ON o.cust_id = c.id \
             JOIN item i ON i.ord_id = o.id WHERE c.region = 'r7'",
        ];
        let scanning = "SELECT c.id, o.day, i.sku FROM cust c JOIN ord o ON o.cust_id = c.id \
                        JOIN item i ON i.ord_id = o.id WHERE c.name = 'n7'";
        for file_backed in [false, true] {
            let mut ran: Vec<Vec<u64>> = Vec::new();
            for customers in [1_000, 4_000] {
                let dir = tempfile::tempdir().unwrap();
                let path = dir.path().join("f.db");
                let conn = if file_backed {
                    Connection::open(path.to_str().unwrap()).await.unwrap()
                } else {
                    Connection::open(":memory:").await.unwrap()
                };
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                let setup = format!(
                    "CREATE TABLE cust(id INTEGER PRIMARY KEY, region TEXT, name TEXT);\
                     CREATE INDEX cust_region ON cust(region);\
                     CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, day INTEGER);\
                     CREATE INDEX ord_cust ON ord(cust_id);\
                     CREATE TABLE item(id INTEGER PRIMARY KEY, ord_id INTEGER, sku TEXT);\
                     CREATE INDEX item_ord ON item(ord_id);\
                     INSERT INTO cust WITH RECURSIVE s(i) AS \
                       (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {customers}) \
                       SELECT i, CASE WHEN i IN (5, 9, 700) THEN 'r7' ELSE 'r' || (i % 5) END, \
                         CASE i WHEN 5 THEN 'n7' ELSE 'n' END FROM s;\
                     INSERT INTO ord SELECT id * 2 + d, id, d FROM cust, \
                       (SELECT 0 AS d UNION ALL SELECT 1);\
                     INSERT INTO item SELECT id, id, 's' || id FROM ord;"
                );
                conn.execute_batch(&setup).await.expect("schema");
                stock.execute_batch(&setup).expect("stock schema");
                let mut counts = Vec::new();
                for sql in seeking.iter().copied().chain([scanning]) {
                    let (mut rows, opcodes) = count_opcodes(&conn, sql).await;
                    let mut expected = rq(&stock, sql, &[]).expect(sql);
                    rows.sort();
                    expected.sort();
                    assert!(!expected.is_empty(), "vacuous: `{sql}`");
                    assert_eq!(rows, expected, "`{sql}` (file={file_backed}, {customers})");
                    counts.push(opcodes);
                }
                ran.push(counts);
                conn.close().await.unwrap();
            }
            for (n, sql) in seeking.iter().enumerate() {
                assert!(
                    ran[0][n] > 0 && ran[0][n] == ran[1][n],
                    "`{sql}` (file={file_backed}) ran {} opcodes over 1,000 customers and {} over \
                     4,000; it must run in the VDBE and read the three customers it needs",
                    ran[0][n],
                    ran[1][n]
                );
            }
            let control = seeking.len();
            assert!(
                ran[1][control] >= 3 * ran[0][control] && ran[0][control] >= 1_000,
                "`{scanning}` (file={file_backed}) ran {} and {} opcodes; the counter does not \
                 see a scan",
                ran[0][control],
                ran[1][control]
            );
        }
    });
}

/// ORDER BY + LIMIT on a lookup join runs in the VDBE: the join's rows are
/// sorted, then the LIMIT/OFFSET applies (it cost 1.5G instructions in the
/// materializing executor for `t JOIN p ON p.tid = t.id WHERE t.a = 5 ORDER BY
/// t.id LIMIT 5`, against 8M here). Every ORDER BY is a total order, so stock's
/// rows are the only answer. A nested-loop join and a statement only the GH#386
/// keyset lane can stop early keep the materializing executor; their rows must
/// still match.
const ORDERED_SHAPES: &[&str] = &[
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g ORDER BY t.id DESC",
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g ORDER BY k.label, t.id",
    "SELECT t.id, u.w FROM t LEFT JOIN u ON u.tid = t.id ORDER BY t.id DESC, u.id",
    "SELECT t.id, u.w FROM t JOIN u ON u.tid = t.id ORDER BY u.w",
    "SELECT t.id, p.note FROM t JOIN p ON p.code = t.v ORDER BY p.note DESC, t.id",
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.n > 1 AND k.label <> 'k3' \
     ORDER BY t.n, t.id DESC",
    "SELECT a.id AS x, b.label FROM t AS a LEFT JOIN k AS b ON b.g = a.g WHERE a.n <> 2 \
     ORDER BY x DESC",
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g ORDER BY 1 DESC",
    "SELECT t.id, k.label FROM t, k WHERE t.g = k.g ORDER BY t.id DESC",
    // No index on q.x: the VDBE builds an automatic one and looks it up.
    "SELECT t.id, q.y FROM t JOIN q ON q.x = t.n ORDER BY t.id, q.y",
    // No lookup at all: keeps the materializing executor.
    "SELECT t.id, q.y FROM t JOIN q ON q.x < t.n ORDER BY t.id, q.y",
    // GH#386 keyset candidates: the first walks `t` in the VDBE
    // (bd-w4pr1.38.9), the second would sort and keeps the executor.
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.id > 10 ORDER BY t.id",
    "SELECT t.id, u.w FROM t JOIN u ON u.tid = t.id WHERE u.id > 10 ORDER BY u.w",
    // bd-w4pr1.38.4: chains of lookups.
    "SELECT t.id, k.label, u.w FROM t JOIN k ON t.g = k.g JOIN u ON u.tid = t.id ORDER BY u.id DESC",
    "SELECT t.id, k.label, u.w FROM t JOIN k ON t.g = k.g LEFT JOIN u ON u.tid = t.id \
     ORDER BY k.label DESC, t.id, u.id",
    "SELECT t.id, k.label, u.w FROM t, k, u WHERE t.g = k.g AND u.tid = t.id AND t.n < 4 \
     ORDER BY u.id",
    "SELECT t.id, k.label, p.note FROM t JOIN k ON t.g = k.g JOIN p ON p.code = t.v \
     WHERE t.id > 10 ORDER BY t.id",
    "SELECT t.id, u.w FROM t CROSS JOIN u ON u.tid = t.id ORDER BY u.w DESC",
    // A step with no index: keeps the materializing executor.
    "SELECT t.id, k.label, q.y FROM t JOIN k ON t.g = k.g JOIN q ON q.x = t.n ORDER BY t.id, q.y",
];

#[test]
fn join_order_by_limit_matches_stock_in_order() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        let mut statements = 0usize;
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for shape in ORDERED_SHAPES {
                for limit in LIMITS {
                    let sql = format!("{shape} {limit}");
                    statements += 1;
                    let fr = f
                        .query(&sql)
                        .await
                        .map(|rows| tag_rows(&rows))
                        .map_err(|e| e.to_string());
                    let rr = rq(&r, &sql, &[]);
                    if fr != rr {
                        diffs.push(format!(
                            "  [file={file_backed}] `{sql}`\n     frank= {fr:?}\n     stock= {rr:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} of {statements} statement(s) diverge from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Strict parity-cert mode refuses the materializing executor, so a lookup
/// join with ORDER BY + LIMIT must now run in the VDBE, while a join with no
/// lookup and a GH#386 keyset candidate the VDBE would sort (both still the
/// executor's) are refused: the check tells the routes apart. In memory,
/// because a file database may run the executor's join on the real backend
/// without asking strict mode.
#[test]
fn join_order_by_limit_runs_in_the_vdbe() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let (f, _r) = open_pair(false, &dir).await;
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        for sql in [
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g ORDER BY t.id DESC LIMIT 3",
            "SELECT t.id, u.w FROM t LEFT JOIN u ON u.tid = t.id ORDER BY t.id DESC, u.id \
             LIMIT 3 OFFSET 4",
            "SELECT t.id, k.label FROM t, k WHERE t.g = k.g ORDER BY t.id DESC LIMIT 2",
            "SELECT t.id, q.y FROM t JOIN q ON q.x = t.n ORDER BY t.id, q.y LIMIT 3",
            "SELECT t.id, k.label, u.w FROM t JOIN k ON t.g = k.g JOIN u ON u.tid = t.id \
             ORDER BY u.id DESC LIMIT 3",
            "SELECT t.id, k.label, u.w FROM t JOIN k ON t.g = k.g LEFT JOIN u ON u.tid = t.id \
             LIMIT 3",
            "SELECT t.id, k.label, p.note FROM t JOIN k ON t.g = k.g JOIN p ON p.code = t.v \
             WHERE t.id > 10 ORDER BY t.id LIMIT 3",
            "SELECT t.id, u.w FROM t CROSS JOIN u ON u.tid = t.id LIMIT 3",
            // bd-w4pr1.38.9: walks of `t`, with and without a LIMIT.
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.id > 10 ORDER BY t.id \
             LIMIT 3",
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g ORDER BY t.id DESC",
        ] {
            let rows = f.query(sql).await;
            assert!(
                rows.is_ok(),
                "`{sql}` must run in the VDBE: {:?}",
                rows.err()
            );
        }
        for sql in [
            "SELECT t.id, q.y FROM t JOIN q ON q.x < t.n ORDER BY t.id, q.y LIMIT 3",
            "SELECT t.id, u.w FROM t JOIN u ON u.tid = t.id WHERE u.id > 10 ORDER BY u.w LIMIT 3",
            "SELECT t.id, k.label, q.y FROM t JOIN k ON t.g = k.g JOIN q ON q.x = t.n \
             ORDER BY t.id, q.y LIMIT 3",
        ] {
            assert!(
                f.query(sql).await.is_err(),
                "`{sql}` keeps the materializing executor, which strict mode refuses"
            );
        }
        f.close().await.unwrap();
    });
}

/// bd-w4pr1.38.9: tables whose indexes can deliver an ORDER BY on a join.
/// Days, amounts and priorities tie often, a day in eleven is NULL, some
/// orders have no customer and some no item. `ord_prio` and `item_ord` have a
/// descending term, `cust_name` a collation its column lacks.
const WALK_SCHEMA: &str = "\
CREATE TABLE cust(id INTEGER PRIMARY KEY, name TEXT, region TEXT);\
CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, status TEXT, day INTEGER, \
  amount REAL, prio INTEGER);\
CREATE TABLE item(id INTEGER PRIMARY KEY, ord_id INTEGER, sku TEXT, qty INTEGER);\
CREATE INDEX cust_name ON cust(name COLLATE NOCASE);\
CREATE INDEX ord_cust ON ord(cust_id);\
CREATE INDEX ord_status_day ON ord(status, day);\
CREATE INDEX ord_day ON ord(day);\
CREATE INDEX ord_prio ON ord(prio DESC, day);\
CREATE INDEX item_ord ON item(ord_id, qty DESC);\
INSERT INTO cust WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 40) \
  SELECT i, CASE i % 3 WHEN 0 THEN 'Name' ELSE 'name' END || (i * 7 % 20), \
    CASE i % 4 WHEN 0 THEN 'east' WHEN 1 THEN 'west' WHEN 2 THEN 'north' END FROM s;\
INSERT INTO ord WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 240) \
  SELECT i, 1 + i * 7 % 45, CASE i % 3 WHEN 0 THEN 'open' WHEN 1 THEN 'paid' ELSE 'sent' END, \
    CASE WHEN i % 11 = 0 THEN NULL ELSE i * 37 % 17 END, (i * 7 % 50) * 1.5, i % 4 FROM s;\
INSERT INTO item WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) \
  SELECT i, 1 + i * 13 % 260, 'sku' || (i % 9), i % 5 FROM s;";

/// The joins the tails below are put to; each has `o`, and says whether it
/// has `c` and `i`.
const WALK_JOINS: &[(&str, bool, bool)] = &[
    (
        "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id",
        true,
        false,
    ),
    (
        "SELECT o.id, c.name FROM ord o LEFT JOIN cust c ON c.id = o.cust_id",
        true,
        false,
    ),
    // Stock drives this one from `ord` where that delivers the order.
    (
        "SELECT o.id, c.name FROM cust c JOIN ord o ON c.id = o.cust_id",
        true,
        false,
    ),
    (
        "SELECT o.id, c.name FROM ord o CROSS JOIN cust c ON c.id = o.cust_id",
        true,
        false,
    ),
    (
        "SELECT * FROM ord o JOIN cust c ON c.id = o.cust_id",
        true,
        false,
    ),
    (
        "SELECT o.id, i.id, i.sku FROM ord o JOIN item i ON i.ord_id = o.id",
        false,
        true,
    ),
    (
        "SELECT o.id, i.id, i.sku FROM ord o LEFT JOIN item i ON i.ord_id = o.id",
        false,
        true,
    ),
    (
        "SELECT o.id, i.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id \
         JOIN item i ON i.ord_id = o.id",
        true,
        true,
    ),
    (
        "SELECT o.id, i.id, c.name FROM ord o LEFT JOIN cust c ON c.id = o.cust_id \
         LEFT JOIN item i ON i.ord_id = o.id",
        true,
        true,
    ),
];

const ORD_TAILS: &[&str] = &[
    "ORDER BY o.day DESC",
    "ORDER BY o.day",
    "ORDER BY o.day DESC, o.id",
    "ORDER BY o.day, o.id DESC",
    "ORDER BY o.day DESC, o.id DESC",
    "ORDER BY o.id",
    "ORDER BY o.id DESC",
    "ORDER BY o.day NULLS LAST",
    "ORDER BY o.day NULLS LAST, o.id",
    "ORDER BY o.day DESC NULLS LAST",
    "ORDER BY o.day DESC NULLS FIRST, o.id",
    "ORDER BY o.status, o.day DESC",
    "ORDER BY o.status DESC, o.day DESC, o.id",
    "ORDER BY o.status, o.amount",
    "ORDER BY o.prio DESC, o.day",
    "ORDER BY o.prio, o.day DESC",
    "ORDER BY o.prio, o.day",
    "ORDER BY o.prio",
    "ORDER BY o.prio DESC",
    "ORDER BY o.status",
    "ORDER BY o.status DESC",
    "ORDER BY o.status DESC, o.amount",
    "ORDER BY o.amount DESC",
    "ORDER BY o.amount DESC, o.id",
    "ORDER BY o.day + 0",
    "ORDER BY abs(o.day), o.id",
    "ORDER BY 1 DESC",
    "WHERE o.status = 'open' ORDER BY o.day DESC",
    "WHERE o.status = 'open' ORDER BY o.day DESC, o.id",
    "WHERE o.status = 'open' ORDER BY o.day, o.id",
    "WHERE o.status = 'open' ORDER BY o.status, o.day",
    "WHERE o.status = 'open' ORDER BY o.id DESC",
    "WHERE o.status = 'open' ORDER BY o.amount",
    "WHERE o.status = 'open' AND o.day < 12 ORDER BY o.day DESC",
    "WHERE o.status = 'open' AND o.day = 5 ORDER BY o.id DESC",
    "WHERE o.status IN ('open', 'paid') ORDER BY o.day DESC",
    "WHERE o.day > 8 ORDER BY o.day",
    "WHERE o.day > 8 ORDER BY o.day DESC",
    "WHERE o.day > 8 ORDER BY o.id",
    "WHERE o.day >= 8 AND o.status <> 'paid' ORDER BY o.day, o.id",
    "WHERE o.day BETWEEN 4 AND 9 ORDER BY o.day DESC",
    "WHERE o.day BETWEEN 4 AND 9 ORDER BY o.id DESC",
    "WHERE o.day = 5 ORDER BY o.id DESC",
    "WHERE o.day = 5 ORDER BY o.status DESC",
    "WHERE o.day IS NULL ORDER BY o.id DESC",
    // One end of a range makes a walk cheaper to stock, not better than one
    // that delivers the order.
    "WHERE o.id > 30 ORDER BY o.day",
    "WHERE o.id > 30 ORDER BY o.day DESC",
    "WHERE o.prio > 1 ORDER BY o.prio",
    "WHERE o.prio > 1 ORDER BY o.day",
    "WHERE o.id > 30 AND o.id < 90 ORDER BY o.day",
    "WHERE o.id > 30 ORDER BY o.id DESC",
    "WHERE o.id >= 30 AND o.id < 60 ORDER BY o.id DESC",
    "WHERE o.id < 60 ORDER BY o.id",
    "WHERE o.cust_id = 5 ORDER BY o.id DESC",
    "WHERE o.cust_id = 5 ORDER BY o.day DESC",
    "WHERE o.amount > 20 ORDER BY o.id DESC",
    "WHERE o.amount > 20 ORDER BY o.day DESC",
    "WHERE o.day = 5 OR o.cust_id = 7 ORDER BY o.day",
    "WHERE o.id IN (7, 3, 90, 33) ORDER BY o.id DESC",
    "WHERE o.day IN (3, 9) ORDER BY o.day DESC",
];

const CUST_TAILS: &[&str] = &[
    "ORDER BY o.day DESC, c.name",
    "ORDER BY o.day DESC, c.name, o.id",
    "ORDER BY o.id, c.name",
    "ORDER BY o.day, o.id, c.name DESC",
    "ORDER BY o.cust_id DESC, c.name",
    "ORDER BY o.cust_id, c.id, o.id DESC",
    "ORDER BY c.name, o.id",
    "ORDER BY c.name COLLATE NOCASE, o.id",
    "ORDER BY c.id DESC",
    "ORDER BY c.id, o.id DESC",
    "ORDER BY c.id DESC, o.day",
    "WHERE c.id = 5 ORDER BY o.day DESC",
    "WHERE c.id > 30 ORDER BY o.day",
    "WHERE c.id > 30 ORDER BY c.id",
    "WHERE c.region > 'a' ORDER BY o.day DESC",
    "WHERE c.region = 'east' ORDER BY o.day DESC",
    "WHERE c.region = 'east' ORDER BY o.id DESC",
    "WHERE o.status = 'open' ORDER BY o.day DESC, c.name",
];

const ITEM_TAILS: &[&str] = &[
    "ORDER BY o.id DESC, i.id",
    "ORDER BY o.id DESC, i.id DESC",
    "ORDER BY o.id, i.qty DESC",
    "ORDER BY o.id, i.qty",
    "ORDER BY o.id DESC, i.qty, i.id DESC",
    "ORDER BY o.id, i.qty DESC, i.id",
    "ORDER BY o.day DESC, i.id",
    "ORDER BY o.day DESC, o.id DESC, i.id DESC",
    "ORDER BY o.day DESC, o.id DESC, i.sku",
    "ORDER BY o.day, o.id, i.qty DESC, i.id",
    "WHERE o.status = 'open' ORDER BY o.day DESC, i.id",
    "WHERE i.qty > 1 ORDER BY o.day DESC, o.id",
    "ORDER BY i.id DESC",
    "ORDER BY i.sku, i.id",
];

/// Limits that end inside a run of equal keys, between runs, and past the end.
const WALK_LIMITS: &[&str] = &[
    "",
    "LIMIT 1",
    "LIMIT 20",
    "LIMIT 7 OFFSET 5",
    "LIMIT 0",
    "LIMIT 1000",
];

/// Where stock reads the tables another way than fsqlite does, and so puts
/// rows the ORDER BY ties in another order: joins, by their position in
/// [`WALK_JOINS`], with the tails they differ on.
const TIES_APART: &[(&[usize], &[&str])] = &[
    // For the smaller limits stock scans the table and keeps the first rows
    // in a sorter; fsqlite walks the index for any limit.
    (
        &[0, 1, 2, 3, 4],
        &[
            "ORDER BY o.status, o.amount",
            "ORDER BY o.status DESC, o.amount",
            "ORDER BY o.prio, o.day",
            "WHERE o.id > 30 ORDER BY o.day DESC",
            "WHERE c.id > 30 ORDER BY o.day",
        ],
    ),
    (
        &[5],
        &[
            "ORDER BY o.day",
            "ORDER BY o.id, i.qty",
            "ORDER BY o.status DESC",
        ],
    ),
    (
        &[5, 7],
        &[
            "ORDER BY o.prio",
            "ORDER BY o.prio DESC",
            "ORDER BY o.status",
        ],
    ),
    // For the larger ones it walks the index here, where fsqlite reads the
    // range of rowids and sorts, as stock does for the joins above.
    (&[5, 7], &["WHERE o.id > 30 ORDER BY o.day DESC"]),
    // Stock seeks the members of an IN list in the driving table's index
    // (bd-w4pr1.38.6).
    (
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
        &[
            "WHERE o.status IN ('open', 'paid') ORDER BY o.day DESC",
            "WHERE o.day IN (3, 9) ORDER BY o.day DESC",
        ],
    ),
    // Stock drives from the second table though that spares it no sort
    // (bd-w4pr1.38.30).
    (
        &[2],
        &[
            "ORDER BY o.day NULLS LAST",
            "ORDER BY o.amount DESC",
            "ORDER BY o.day + 0",
            "WHERE o.status = 'open' ORDER BY o.amount",
            "WHERE o.day = 5 ORDER BY o.status DESC",
            "WHERE o.id > 30 AND o.id < 90 ORDER BY o.day",
        ],
    ),
    (&[5], &["ORDER BY o.day + 0"]),
    // Stock scans a covering index of the driving table (bd-w4pr1.38.6).
    (&[1], &["ORDER BY c.id DESC"]),
    (&[6], &["ORDER BY i.id DESC", "ORDER BY i.sku, i.id"]),
    // Stock walks the index of a chain's last table backwards; fsqlite does
    // so for two tables only.
    (&[7], &["ORDER BY o.id, i.qty"]),
    // Two LEFT JOINs in a row are not compiled (bd-w4pr1.38.7).
    (
        &[8],
        &[
            "ORDER BY o.day DESC",
            "ORDER BY o.day DESC NULLS LAST",
            "ORDER BY o.status, o.amount",
            "ORDER BY o.status DESC, o.amount",
            "ORDER BY o.prio, o.day DESC",
            "ORDER BY o.prio, o.day",
            "ORDER BY o.prio",
            "ORDER BY o.prio DESC",
            "ORDER BY o.status",
            "ORDER BY o.status DESC",
            "WHERE o.id > 30 ORDER BY o.day DESC",
            "WHERE o.prio > 1 ORDER BY o.prio",
            "WHERE c.region > 'a' ORDER BY o.day DESC",
            "WHERE o.status = 'open' ORDER BY o.day DESC",
            "WHERE o.status = 'open' ORDER BY o.amount",
            "WHERE o.status = 'open' AND o.day < 12 ORDER BY o.day DESC",
            "WHERE o.day > 8 ORDER BY o.day DESC",
            "WHERE o.day BETWEEN 4 AND 9 ORDER BY o.day DESC",
            "WHERE o.amount > 20 ORDER BY o.day DESC",
            "ORDER BY o.day DESC, c.name",
            "ORDER BY o.cust_id DESC, c.name",
            "ORDER BY c.id DESC",
            "WHERE c.region = 'east' ORDER BY o.day DESC",
            "ORDER BY o.id, i.qty",
            "ORDER BY o.day DESC, i.id",
            "WHERE o.status = 'open' ORDER BY o.day DESC, i.id",
            "ORDER BY i.id DESC",
            "ORDER BY i.sku, i.id",
        ],
    ),
];

/// Every row of a join, each of which its ids set apart, with the values the
/// ORDER BY terms of `tail` have there.
fn order_keys_by_row(
    stock: &rusqlite::Connection,
    join: &str,
    tail: &str,
) -> HashMap<Vec<String>, Vec<String>> {
    let (columns, tables) = join.split_once(" FROM ").unwrap();
    let (filter, order) = tail.split_once("ORDER BY ").unwrap();
    let terms: Vec<&str> = order
        .split(", ")
        .map(|term| {
            let term = term.split(" NULLS ").next().unwrap();
            match term.strip_suffix(" DESC").unwrap_or(term) {
                "1" => "o.id",
                term => term,
            }
        })
        .collect();
    let sql = format!("{columns}, {} FROM {tables} {filter}", terms.join(", "));
    let rows = rq(stock, &sql, &[]).expect(&sql);
    let count = rows.len();
    let keys: HashMap<_, _> = rows
        .into_iter()
        .map(|mut row| {
            let keys = row.split_off(row.len() - terms.len());
            (row, keys)
        })
        .collect();
    assert_eq!(keys.len(), count, "`{join}` repeats a row");
    keys
}

/// Whether two answers differ only in which of the rows an ORDER BY ties they
/// have, and in what order.
fn differ_in_ties_alone(
    ours: &[Vec<String>],
    stock: &[Vec<String>],
    keys: &HashMap<Vec<String>, Vec<String>>,
) -> bool {
    let distinct: HashSet<_> = ours.iter().collect();
    distinct.len() == ours.len()
        && ours.len() == stock.len()
        && ours
            .iter()
            .zip(stock)
            .all(|(ours, stock)| keys.contains_key(ours) && keys.get(ours) == keys.get(stock))
}

/// bd-w4pr1.38.9: which of several rows an ORDER BY ties comes first follows
/// from the loops of the join, so rows are compared in order, ties included.
/// In [`TIES_APART`] the ties may fall otherwise, and must in one statement at
/// least, so that no shape stays listed once it follows stock.
#[test]
fn an_ordered_join_delivers_the_rows_of_stock_in_order() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let mut listed: HashSet<(usize, &str)> = HashSet::new();
        for &(joins, tails) in TIES_APART {
            for &tail in tails {
                listed.extend(joins.iter().map(|&number| (number, tail)));
            }
        }
        let mut apart: HashSet<(usize, &str)> = HashSet::new();
        let mut diffs = Vec::new();
        let mut statements = 0usize;
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair_with(file_backed, &dir, WALK_SCHEMA).await;
            for (number, &(join, has_cust, has_item)) in WALK_JOINS.iter().enumerate() {
                let tails = ORD_TAILS
                    .iter()
                    .chain(CUST_TAILS.iter().filter(|_| has_cust))
                    .chain(ITEM_TAILS.iter().filter(|_| has_item));
                for &tail in tails {
                    let mut keys = None;
                    for limit in WALK_LIMITS {
                        let sql = format!("{join} {tail} {limit}");
                        statements += 1;
                        let ours = f.query(&sql).await.map(|rows| tag_rows(&rows));
                        let ours = ours.unwrap_or_else(|error| panic!("`{sql}`: {error}"));
                        let stock = rq(&r, &sql, &[]).expect(&sql);
                        if ours == stock {
                            continue;
                        }
                        let keys = keys.get_or_insert_with(|| order_keys_by_row(&r, join, tail));
                        let ties_alone = differ_in_ties_alone(&ours, &stock, keys);
                        if ties_alone && listed.contains(&(number, tail)) {
                            apart.insert((number, tail));
                        } else {
                            diffs.push(format!(
                                "  [file={file_backed}] `{sql}` (ties alone: {ties_alone})"
                            ));
                        }
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} of {statements} statement(s) diverge from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
        let now_as_stock: Vec<_> = listed.difference(&apart).collect();
        assert!(
            now_as_stock.is_empty(),
            "these order ties as stock does and belong off the list: {now_as_stock:?}"
        );
    });
}

/// bd-w4pr1.38.9: the rows with an equal key end where the key does, whichever
/// way the join reads them. NULL keys lie right below the smallest one, and a
/// read backwards from it that let them pass joined them to it.
#[test]
fn a_join_read_backwards_ends_at_the_smallest_key() {
    const INDEXES: &[&str] = &[
        "u(a)",
        "u(a DESC)",
        "u(a, b)",
        "u(a, b DESC)",
        "u(a DESC, b)",
        "u(a, b, c)",
        "u(b, a)",
    ];
    const KEYS: &[&str] = &[
        "u.a = t.a",
        "u.a = t.a + 0",
        "u.a = t.a AND u.b = t.b",
        "u.a = t.a AND u.b = -1",
        "u.a = t.a AND u.b = t.b AND u.c = t.c",
        "u.b = t.a AND u.a > -5",
    ];
    const TAILS: &[&str] = &[
        "ORDER BY t.id, u.id DESC",
        "ORDER BY t.id DESC, u.id DESC",
        "ORDER BY t.id, u.b DESC, u.id DESC",
        "ORDER BY t.id DESC, u.b DESC, u.c DESC, u.id DESC",
        "ORDER BY t.id, u.id DESC LIMIT 9 OFFSET 2",
        "ORDER BY u.a DESC, u.b DESC, u.id DESC, t.id",
        "ORDER BY t.id, u.b, u.c, u.id",
    ];
    // Read as a, b and c in turn, so that -1, the smallest, has NULLs beside
    // it in every key column.
    const VALUES: &[&str] = &["NULL", "-1", "0", "2", "NULL", "-1", "2", "5"];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let count = VALUES.len();
        let (mut joined, mut statements, mut diffs) = (0, 0, Vec::new());
        for (index, affinity) in INDEXES
            .iter()
            .flat_map(|index| ["INTEGER", "TEXT", ""].map(|affinity| (index, affinity)))
        {
            let columns =
                format!("(id INTEGER PRIMARY KEY, a {affinity}, b {affinity}, c {affinity})");
            let mut schema = format!(
                "CREATE TABLE u{columns}; CREATE TABLE t{columns}; CREATE INDEX u_key ON {index};"
            );
            for at in 0..count * count {
                let (a, b) = (at / count, at % count);
                schema.push_str(&format!(
                    "INSERT INTO u VALUES ({at}, {}, {}, {});",
                    VALUES[a],
                    VALUES[b],
                    VALUES[(a + 3 * b) % count]
                ));
            }
            for at in 0..count {
                schema.push_str(&format!(
                    "INSERT INTO t VALUES ({at}, {}, {}, {});",
                    VALUES[at],
                    VALUES[(at + 5) % count],
                    VALUES[(at + 2) % count]
                ));
            }
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair_with(false, &dir, &schema).await;
            for join in ["JOIN", "LEFT JOIN", "CROSS JOIN"] {
                for (key, tail) in KEYS
                    .iter()
                    .flat_map(|key| TAILS.iter().map(move |tail| (key, tail)))
                {
                    let sql = format!("SELECT t.id, u.id FROM t {join} u ON {key} {tail}");
                    let ours = f.query(&sql).await.map(|rows| tag_rows(&rows));
                    let ours = ours.unwrap_or_else(|error| panic!("`{sql}`: {error}"));
                    let stock = rq(&r, &sql, &[]).expect(&sql);
                    statements += 1;
                    joined += stock.len();
                    if ours != stock {
                        diffs.push(format!("  [{index} {affinity}] `{sql}`"));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            joined > 50_000,
            "{joined} rows from {statements} statements"
        );
        assert!(
            diffs.is_empty(),
            "{} of {statements} statement(s) diverge from rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// bd-w4pr1.38.9: a parameter pins a key, bounds the walk or limits it as the
/// literal does, for a plan made before its value is known.
#[test]
fn an_ordered_join_takes_parameters_as_stock_does() {
    let o_c = "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id";
    let o_i = "SELECT o.id, i.id FROM ord o LEFT JOIN item i ON i.ord_id = o.id";
    let statements = [
        (
            format!("{o_c} WHERE o.day = ? ORDER BY o.id DESC LIMIT ? OFFSET ?"),
            vec![vec![5_i64, 4, 2], vec![99, 4, 0], vec![5, 0, 0]],
        ),
        (
            format!("{o_c} WHERE o.day > ? ORDER BY o.day, o.id LIMIT ?"),
            vec![vec![8, 20], vec![-1, 3], vec![40, 3], vec![8, -1]],
        ),
        (
            format!("{o_c} WHERE o.day >= ?1 AND o.day < ?2 ORDER BY o.day DESC LIMIT ?3"),
            vec![vec![4, 9, 11], vec![9, 4, 11], vec![4, 4, 11]],
        ),
        (
            format!("{o_c} WHERE o.id < ? ORDER BY o.id DESC LIMIT ?"),
            vec![vec![60, 7], vec![0, 7], vec![i64::MIN, 7]],
        ),
        (
            format!(
                "{o_c} WHERE o.status = 'open' AND o.id <> ? ORDER BY o.day DESC, o.id LIMIT ?"
            ),
            vec![vec![33, 9]],
        ),
        (
            format!("{o_i} WHERE o.prio = ? AND o.day <= ? ORDER BY o.day DESC, i.id LIMIT ?"),
            vec![vec![3, 9, 9], vec![7, 9, 9]],
        ),
        (
            format!("{o_i} ORDER BY o.day DESC, o.id DESC, i.id DESC LIMIT ?2 OFFSET ?1"),
            vec![vec![5, 13], vec![1000, 13]],
        ),
    ];
    let cases: Vec<(&str, &[i64])> = statements
        .iter()
        .flat_map(|(sql, sets)| sets.iter().map(|set| (sql.as_str(), set.as_slice())))
        .collect();
    let _serial = serial();
    asupersync::test_utils::run_test(|| assert_parameters_match_stock(WALK_SCHEMA, &cases));
}

/// bd-w4pr1.38.9: a LIMIT on an ordered join ends it after the rows it asks
/// for, so four times the orders must cost no more. An ORDER BY on the joined
/// table's column, which no loop delivers, is the control that reads them all.
#[test]
fn an_ordered_join_reads_only_the_rows_a_limit_needs() {
    // Twenty rows a day and the lookups they take; reading 20,000 orders
    // costs at least an opcode each.
    const MAX_OPCODES: u64 = 3_000;

    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let o_c = "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id";
        let o_i = "SELECT o.id, i.id FROM ord o LEFT JOIN item i ON i.ord_id = o.id";
        let o_c_i = "SELECT o.id, i.id FROM ord o JOIN cust c ON c.id = o.cust_id \
                     JOIN item i ON i.ord_id = o.id";
        let walking = [
            // The bead's own statement: runs of one day, sorted by id.
            format!("{o_c} WHERE o.status = 'open' ORDER BY o.day DESC, o.id LIMIT 20"),
            format!("{o_c} WHERE o.status = 'open' ORDER BY o.day DESC LIMIT 20"),
            format!("{o_c} ORDER BY o.day DESC, c.name LIMIT 20"),
            format!("{o_c} ORDER BY o.id DESC LIMIT 20 OFFSET 7"),
            format!("{o_c} WHERE o.day > 300 ORDER BY o.day LIMIT 20"),
            // A late page by the key of the driving table (GH#386).
            format!("{o_c} WHERE o.id > 19500 ORDER BY o.id LIMIT 20"),
            format!("{o_c} WHERE o.id >= 19500 ORDER BY o.id LIMIT 20"),
            "SELECT o.id, c.name FROM cust c JOIN ord o ON c.id = o.cust_id \
             ORDER BY o.day DESC LIMIT 20"
                .to_owned(),
            format!("{o_i} ORDER BY o.id DESC, i.id DESC LIMIT 20"),
            format!("{o_c_i} WHERE o.status = 'open' ORDER BY o.day DESC LIMIT 20"),
            format!("{o_c_i} ORDER BY o.day, o.id, i.sku LIMIT 20"),
        ];
        let sorting = format!("{o_c} ORDER BY c.name, o.id LIMIT 20");
        for file_backed in [false, true] {
            let mut ran: Vec<Vec<u64>> = Vec::new();
            for orders in [20_000, 80_000] {
                let dir = tempfile::tempdir().unwrap();
                // Twenty orders to a day and one status to a day at either
                // size, so a LIMIT needs as many of them.
                let setup = format!(
                    "CREATE TABLE cust(id INTEGER PRIMARY KEY, name TEXT);\
                     CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, status TEXT, \
                       day INTEGER);\
                     CREATE TABLE item(id INTEGER PRIMARY KEY, ord_id INTEGER, sku TEXT);\
                     CREATE INDEX ord_status_day ON ord(status, day);\
                     CREATE INDEX ord_day ON ord(day);\
                     CREATE INDEX item_ord ON item(ord_id);\
                     INSERT INTO cust WITH RECURSIVE s(i) AS \
                       (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 500) \
                       SELECT i, 'n' || i FROM s;\
                     INSERT INTO ord WITH RECURSIVE s(i) AS \
                       (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < {orders}) \
                       SELECT i, 1 + i * 7 % 500, CASE i % 2 WHEN 0 THEN 'open' ELSE 'paid' END, \
                         i * 37 % ({orders} / 20) FROM s;\
                     INSERT INTO item SELECT id, id, 's' || id FROM ord;"
                );
                let (conn, stock) = open_pair_with(file_backed, &dir, &setup).await;
                let mut counts = Vec::new();
                for sql in walking.iter().chain([&sorting]) {
                    let (rows, opcodes) = count_opcodes(&conn, sql).await;
                    let expected = rq(&stock, sql, &[]).expect(sql);
                    assert_eq!(expected.len(), 20, "`{sql}`");
                    assert_eq!(rows, expected, "`{sql}` (file={file_backed}, {orders})");
                    counts.push(opcodes);
                }
                ran.push(counts);
                conn.close().await.unwrap();
            }
            for (n, sql) in walking.iter().enumerate() {
                let (small, large) = (ran[0][n], ran[1][n]);
                assert!(
                    small > 0 && small <= MAX_OPCODES && large <= MAX_OPCODES,
                    "`{sql}` (file={file_backed}) ran {small} opcodes over 20,000 orders and \
                     {large} over 80,000; it must run in the VDBE and end with its LIMIT (at \
                     most {MAX_OPCODES})"
                );
            }
            let control = walking.len();
            assert!(
                ran[0][control] >= 20_000 && ran[1][control] >= 3 * ran[0][control],
                "`{sorting}` (file={file_backed}) ran {} and {} opcodes; the counter does not \
                 see a full read",
                ran[0][control],
                ran[1][control]
            );
        }
    });
}

/// bd-w4pr1.38.9: a walk of an index that does not hold what the statement
/// reads looks up each driving row by its rowid, in the order of the key.
/// Reading the table and sorting costs a fraction of that, so only a join that
/// ends early, or whose walk a key pins or bounds, makes it. The rows are
/// those of [`an_ordered_join_delivers_the_rows_of_stock_in_order`].
#[test]
fn an_ordered_join_read_to_its_end_sorts_a_scan() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let o_c = "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id";
        let c_o = "SELECT o.id, c.name FROM cust c JOIN ord o ON c.id = o.cust_id";
        let o_i = "SELECT o.id, i.id FROM ord o LEFT JOIN item i ON i.ord_id = o.id";
        let o_c_i = "SELECT o.id, i.id FROM ord o JOIN cust c ON c.id = o.cust_id \
                     JOIN item i ON i.ord_id = o.id";
        let day_alone = "SELECT o.id, o.day, c.name FROM ord o JOIN cust c ON c.id = o.id";
        // Whether the program sorts, and whether it seeks the driving table.
        let (sorts, walks, index_alone) = ((true, false), (false, true), (false, false));
        let expected = [
            (format!("{o_c} ORDER BY o.day"), sorts),
            (format!("{o_c} ORDER BY o.day DESC"), sorts),
            (format!("{o_c} ORDER BY o.status, o.day"), sorts),
            (format!("{o_c} WHERE o.amount > 20 ORDER BY o.day"), sorts),
            (format!("{c_o} ORDER BY o.day DESC"), sorts),
            (format!("{o_i} WHERE o.amount > 20 ORDER BY o.day"), sorts),
            (format!("{o_c_i} ORDER BY o.day DESC"), sorts),
            (format!("{o_c} ORDER BY o.day LIMIT 1000"), walks),
            (format!("{o_c} ORDER BY o.day DESC LIMIT 5"), walks),
            (format!("{o_c_i} ORDER BY o.day DESC LIMIT 5"), walks),
            (
                format!("{o_c} WHERE o.status = 'open' ORDER BY o.day"),
                walks,
            ),
            (format!("{o_c} WHERE o.day > 8 ORDER BY o.day DESC"), walks),
            (format!("{day_alone} ORDER BY o.day"), index_alone),
            (format!("{o_i} ORDER BY o.day"), index_alone),
            (format!("{o_c} ORDER BY o.id DESC"), index_alone),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (conn, _stock) = open_pair_with(file_backed, &dir, WALK_SCHEMA).await;
            for (sql, how) in &expected {
                let program = conn.query(&format!("EXPLAIN {sql}")).await.expect(sql);
                let has = |opcode: &str, cursor: Option<i64>| {
                    program.iter().any(|row| {
                        let values = row.values();
                        values[1] == SqliteValue::Text(opcode.into())
                            && cursor.is_none_or(|p1| values[2] == SqliteValue::Integer(p1))
                    })
                };
                let got = (has("SorterOpen", None), has("SeekRowid", Some(0)));
                assert_eq!(
                    got, *how,
                    "`{sql}` (file={file_backed}): (sorts, seeks the driving table)"
                );
            }
            conn.close().await.unwrap();
        }
    });
}

/// bd-w4pr1.38.9: two indexes pin the same column, and one of them delivers the
/// ORDER BY while the other gives its next column a range. As in stock the
/// range wins where the joined table's rows complete the order, although the
/// rows are then sorted, since the join looks up a fiftieth of them. An order
/// the driving table settles by itself is worth more than the range, and so is
/// one a LIMIT may end early beside a range with one end.
#[test]
fn an_ordered_join_prefers_the_range_of_a_pinned_index() {
    const SETUP: &str = "\
        CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, pad TEXT);\
        CREATE TABLE p(id INTEGER PRIMARY KEY, tid INTEGER, val INTEGER);\
        CREATE INDEX t_a ON t(a);\
        CREATE INDEX t_ab ON t(a, b);\
        CREATE INDEX t_ac ON t(a, c);\
        CREATE INDEX p_tid ON p(tid);\
        INSERT INTO t WITH RECURSIVE s(i) AS \
          (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 20000) \
          SELECT i, i % 4, (i / 4) * 37 % 1000, i % 7, 'x' || i FROM s;\
        INSERT INTO p SELECT id, 1 + id * 3 % 20000, id % 25 FROM t;";
    // The hundred rows of the range, looked up and sorted, against at least
    // four opcodes for each of the 5,000 rows that `a` alone leaves.
    const MAX_OPCODES: u64 = 6_000;
    let narrow = "t.a = 1 AND t.b >= 980";
    let bounded = "t.a = 1 AND t.b BETWEEN 980 AND 999";
    // Whether the statement reads the range and sorts, or walks in order.
    let (range, walk) = (true, false);
    let tails = [
        (narrow, "ORDER BY t.id, p.id", range),
        (narrow, "ORDER BY t.id DESC, p.id DESC", range),
        (narrow, "ORDER BY t.id, p.val", range),
        (narrow, "ORDER BY t.c, t.id, p.id", range),
        (bounded, "ORDER BY t.id, p.id", range),
        (bounded, "ORDER BY t.id, p.id LIMIT 5", range),
        (bounded, "ORDER BY t.id, p.id LIMIT 500 OFFSET 7", range),
        (narrow, "ORDER BY t.id, p.id LIMIT 50", walk),
        (narrow, "ORDER BY t.id", walk),
        (bounded, "ORDER BY t.id", walk),
        (narrow, "ORDER BY t.id DESC LIMIT 30", walk),
        (narrow, "ORDER BY t.c", walk),
        ("t.a = 1 AND t.b IN (980, 990)", "ORDER BY t.id, p.id", walk),
        ("t.a = 1 AND t.id > 19000", "ORDER BY t.id, p.id", walk),
        // The equality seeks more than any range narrows.
        ("t.a = 1 AND t.b = 980", "ORDER BY t.id, p.id", walk),
    ];
    let joins = [
        "SELECT t.id, t.b, p.val FROM t JOIN p ON p.tid = t.id",
        "SELECT t.id, t.pad, p.id FROM t JOIN p ON p.tid = t.id",
        "SELECT t.id, t.b, p.id FROM t LEFT JOIN p ON p.tid = t.id AND p.val > 3",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (conn, stock) = open_pair_with(file_backed, &dir, SETUP).await;
            for join in joins {
                for (filter, tail, reads_range) in tails {
                    let sql = format!("{join} WHERE {filter} {tail}");
                    let program = conn.query(&format!("EXPLAIN {sql}")).await.expect(&sql);
                    let sorts = program
                        .iter()
                        .any(|row| row.values()[1] == SqliteValue::Text("SorterOpen".into()));
                    assert_eq!(sorts, reads_range, "`{sql}` (file={file_backed}): sorts");
                    let (rows, opcodes) = count_opcodes(&conn, &sql).await;
                    let expected = rq(&stock, &sql, &[]).expect(&sql);
                    assert!(!expected.is_empty(), "`{sql}` has no rows");
                    assert_eq!(rows, expected, "`{sql}` (file={file_backed})");
                    // A file's join executor still takes a join with an IN list
                    // (bd-w4pr1.38.53), and it runs no opcodes.
                    let compiled = opcodes > 0 || (file_backed && filter.contains(" IN ("));
                    assert!(
                        compiled && (!reads_range || opcodes <= MAX_OPCODES),
                        "`{sql}` (file={file_backed}) ran {opcodes} opcodes; it must read the \
                         range alone (at most {MAX_OPCODES})"
                    );
                }
            }
            // Read to its end, the walk is the control the bound is held to.
            let control = format!("{} WHERE {narrow} ORDER BY t.id", joins[0]);
            let (_, opcodes) = count_opcodes(&conn, &control).await;
            assert!(
                opcodes > 2 * MAX_OPCODES,
                "`{control}` ran {opcodes} opcodes; the counter does not see the rows it skips"
            );
            conn.close().await.unwrap();
        }
    });
}

/// bd-w4pr1.38.38: how a program spells its parameters does not change what a
/// join reads. The route was chosen before `?` and `:name` had their numbers,
/// so a join filtered by one built every joined row where the same join with
/// `?1` stopped at its LIMIT.
#[test]
fn a_join_reads_as_little_with_every_spelling_of_a_parameter() {
    // Twenty joined rows, against at least an opcode for each of the 20,000
    // orders that a join without the index reads.
    const MAX_OPCODES: u64 = 3_000;
    const SETUP: &str = "\
        CREATE TABLE cust(id INTEGER PRIMARY KEY, name TEXT);\
        CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, kind INTEGER, day INTEGER);\
        CREATE TABLE item(id INTEGER PRIMARY KEY, ord_id INTEGER, sku TEXT);\
        CREATE INDEX ord_kind_day ON ord(kind, day);\
        CREATE INDEX item_ord ON item(ord_id);\
        INSERT INTO cust WITH RECURSIVE s(i) AS \
          (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 500) SELECT i, 'n' || i FROM s;\
        INSERT INTO ord WITH RECURSIVE s(i) AS \
          (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 20000) \
          SELECT i, 1 + i * 7 % 500, i % 2, i * 37 % 1000 FROM s;\
        INSERT INTO item SELECT id, id, 's' || id FROM ord;";
    let o_c = "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id";
    let o_i = "SELECT o.id, i.sku FROM ord o LEFT JOIN item i ON i.ord_id = o.id";
    let joins = [
        // Without an ORDER BY the join seeks one kind and tests the day of
        // each of its orders, so a day or a range of days would read more than
        // it needs (bd-w4pr1.38.6).
        format!("{o_c} WHERE o.kind = ?1 AND o.day <> ?2 LIMIT ?3"),
        format!("{o_c} WHERE o.kind = ?1 AND o.day > ?2 ORDER BY o.day LIMIT ?3"),
        format!("{o_c} WHERE o.kind = ?1 AND o.day < ?2 ORDER BY o.day DESC, o.id LIMIT ?3"),
        format!("{o_i} WHERE o.kind = ?1 AND o.day <> ?2 LIMIT ?3"),
        format!(
            "{o_c} JOIN item i ON i.ord_id = o.id \
             WHERE o.kind = ?1 AND o.day > ?2 ORDER BY o.day LIMIT ?3"
        ),
        "SELECT o.id, c.name FROM ord o, cust c \
         WHERE c.id = o.cust_id AND o.kind = ?1 AND o.day <> ?2 LIMIT ?3"
            .to_owned(),
        // No LIMIT: the twenty orders of one day.
        format!("{o_c} WHERE o.kind = ?1 AND o.day = ?2 AND o.id > ?3 ORDER BY o.id"),
    ];
    let spellings: [(&str, [&str; 3]); 3] = [
        ("numbered", ["?1", "?2", "?3"]),
        ("anonymous", ["?", "?", "?"]),
        ("named", [":kind", "@day", "$n"]),
    ];
    let params = [0, 500, 20];
    let values = params.map(SqliteValue::Integer);

    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (conn, stock) = open_pair_with(file_backed, &dir, SETUP).await;
            for join in &joins {
                let expected = rq(&stock, join, &params).expect(join);
                assert!(expected.len() >= 19, "`{join}`: {} rows", expected.len());
                let mut numbered = [0; 2];
                for (spelling, [kind, day, n]) in &spellings {
                    let sql = join.replace("?1", kind).replace("?2", day).replace("?3", n);
                    let stmt = conn.prepare(&sql).await.expect(&sql);
                    let mut ran = [0; 2];
                    for (path, opcodes) in ["ad hoc", "prepared"].into_iter().zip(&mut ran) {
                        set_hot_path_profile_enabled(true);
                        reset_hot_path_profile();
                        let rows = if path == "prepared" {
                            stmt.query_with_params(&values).await
                        } else {
                            conn.query_with_params(&sql, &values).await
                        };
                        *opcodes = hot_path_profile_snapshot().vdbe.opcodes_executed_total;
                        set_hot_path_profile_enabled(false);
                        let rows = tag_rows(&rows.expect(&sql));
                        assert_eq!(rows, expected, "{path} `{sql}` (file={file_backed})");
                        assert!(
                            *opcodes > 0 && *opcodes <= MAX_OPCODES,
                            "{path} `{sql}` (file={file_backed}) ran {opcodes} opcodes; it must \
                             run in the VDBE and read only its rows (at most {MAX_OPCODES})"
                        );
                    }
                    if *spelling == "numbered" {
                        numbered = ran;
                    }
                    assert_eq!(
                        ran, numbered,
                        "`{sql}` (file={file_backed}): opcodes ad hoc and prepared, against \
                         those of the numbered spelling"
                    );
                }
            }
            conn.close().await.unwrap();
        }
    });
}

/// bd-w4pr1.38.9: a join that stops early is still serialized with a write
/// into what it read. One transaction reads the last days' orders and logs
/// that it did; the other, which sees no such log entry, adds an order. If
/// that order belongs among the ones read, no serial order explains both and
/// one of them must fail. If it lies far from them, both commit, which reading
/// every order would not allow.
///
/// Reads are witnessed by page. The orders around the far one are deleted
/// first, so that it fits into its leaf: in the full pages of a bulk load it
/// would split the leaf, and so write the root every reader descends through.
#[test]
fn an_ordered_join_is_serialized_with_writes_into_what_it_read() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for (day, both_may_commit) in [(1_000_000, false), (10_001, true)] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("f.db");
            let path = path.to_str().unwrap();
            let reader = Connection::open(path).await.unwrap();
            reader
                .execute_batch(
                    "CREATE TABLE cust(id INTEGER PRIMARY KEY, name TEXT);\
                     CREATE TABLE ord(id INTEGER PRIMARY KEY, cust_id INTEGER, day INTEGER);\
                     CREATE INDEX ord_day ON ord(day);\
                     CREATE TABLE log(id INTEGER PRIMARY KEY, note TEXT);\
                     INSERT INTO cust VALUES (1, 'a'), (2, 'b');\
                     INSERT INTO ord WITH RECURSIVE s(i) AS \
                       (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 20000) \
                       SELECT i * 2, 1 + i % 2, i * 2 FROM s;\
                     DELETE FROM ord WHERE id BETWEEN 9980 AND 10020;",
                )
                .await
                .expect("schema");
            let writer = Connection::open(path).await.unwrap();
            reader.execute("BEGIN").await.expect("begin");
            writer.execute("BEGIN").await.expect("begin");
            let latest = reader
                .query(
                    "SELECT o.id, c.name FROM ord o JOIN cust c ON c.id = o.cust_id \
                     ORDER BY o.day DESC LIMIT 5",
                )
                .await
                .expect("ordered join");
            assert_eq!(latest.len(), 5);
            let logged = writer.query("SELECT count(*) FROM log").await.expect("log");
            assert_eq!(tag_rows(&logged), [["int:0"]]);
            let run = async |conn: &Connection, write: &str| {
                conn.execute(write).await?;
                conn.execute("COMMIT").await
            };
            let read_and_logged = run(&reader, "INSERT INTO log(note) VALUES ('read')").await;
            // An id beside its day: the row, too, lies among the rows read or
            // far from them.
            let insert = format!("INSERT INTO ord(id, cust_id, day) VALUES ({day}, 1, {day})");
            let added = run(&writer, &insert).await;
            assert_eq!(
                read_and_logged.is_ok() && added.is_ok(),
                both_may_commit,
                "day {day}: the reader ended with {read_and_logged:?}, the writer with {added:?}"
            );
            reader.close().await.unwrap();
            writer.close().await.unwrap();
        }
    });
}

/// bd-msu6d: rows skipped by OFFSET must evaluate none of their result
/// expressions across simple SELECTs (including index-ordered ORDER BY),
/// each arm of UNION ALL and UNION/INTERSECT/EXCEPT + UNION ALL, and joins.
/// Negative controls with OFFSET 0 (and pure UNION before dedup) must still
/// raise, matching live bundled rusqlite 3.54.1 across :memory:/file and
/// ad hoc/prepared paths.
#[test]
fn bd_msu6d_offset_skips_result_expressions_and_matches_stock() {
    let setup = "\
CREATE TABLE ms_e(id INTEGER PRIMARY KEY, x INTEGER, k INTEGER);\
INSERT INTO ms_e VALUES (1, -9223372036854775808, 10), (2, 1, 10), (3, 2, 10), (4, 3, 20);\
CREATE INDEX idx_ms_e_k ON ms_e(k);\
CREATE TABLE ms_u(id INTEGER PRIMARY KEY, a INTEGER);\
INSERT INTO ms_u VALUES (1, 10), (2, 20);\
CREATE INDEX idx_ms_u_a ON ms_u(a);";

    let cases: &[(&str, &[i64])] = &[
        // Simple SELECT (plain scan, index seek, index-ordered ASC/DESC, correlated EXISTS/scalar)
        ("SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 1", &[]),
        ("SELECT abs(x) FROM ms_e WHERE k = 10 LIMIT 1 OFFSET 1", &[]),
        ("SELECT abs(x) FROM ms_e ORDER BY k LIMIT 1 OFFSET 1", &[]),
        ("SELECT abs(x) FROM ms_e ORDER BY k DESC LIMIT 1 OFFSET 3", &[]),
        ("SELECT abs(x) FROM ms_e ORDER BY id LIMIT 1 OFFSET 1", &[]),
        (
            "SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT (SELECT abs(ms_e.x) FROM ms_u WHERE ms_u.a = ms_e.k) FROM ms_e LIMIT 1 OFFSET 1",
            &[],
        ),
        // Compound arms: UNION ALL arm 1 & arm 2, correlated EXISTS, mixed UNION/INTERSECT/EXCEPT + UNION ALL
        (
            "SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT 10 UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT abs(x) FROM ms_e UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 5",
            &[],
        ),
        (
            "SELECT 10 UNION SELECT 20 UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 3",
            &[],
        ),
        (
            "SELECT 10 UNION SELECT 20 UNION ALL SELECT abs(x) FROM ms_e LIMIT -1 OFFSET 3",
            &[],
        ),
        (
            "SELECT 10 INTERSECT SELECT 10 UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT 10 EXCEPT SELECT 20 UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 2",
            &[],
        ),
        (
            "SELECT 10 UNION SELECT 20 UNION ALL \
             SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e LIMIT 1 OFFSET 3",
            &[],
        ),
        // Pure UNION must still evaluate before dedup (negative control matching stock)
        ("SELECT abs(x) FROM ms_e UNION SELECT 99 LIMIT 1 OFFSET 1", &[]),
        // Joins (lookup, index, LEFT, nested-loop, and join inside UNION ALL)
        (
            "SELECT abs(ms_e.x) FROM ms_e JOIN ms_u ON ms_u.a = ms_e.k LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT abs(ms_e.x) FROM ms_e LEFT JOIN ms_u ON ms_u.a = ms_e.k LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT abs(ms_e.x) FROM ms_e JOIN ms_u ON ms_u.id = ms_e.id LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT abs(ms_e.x) FROM ms_e JOIN ms_u ON ms_u.a = 10 LIMIT 1 OFFSET 1",
            &[],
        ),
        (
            "SELECT abs(ms_e.x) FROM ms_e JOIN ms_u ON ms_u.a = ms_e.k \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
            &[],
        ),
        // Negative controls: the exact same shapes with OFFSET 0 MUST still raise
        ("SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 0", &[]),
        ("SELECT abs(x) FROM ms_e ORDER BY k LIMIT 1 OFFSET 0", &[]),
        (
            "SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e LIMIT 1 OFFSET 0",
            &[],
        ),
        (
            "SELECT EXISTS(SELECT 1 FROM ms_u WHERE abs(ms_e.x) > 0) FROM ms_e \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 0",
            &[],
        ),
        (
            "SELECT abs(ms_e.x) FROM ms_e JOIN ms_u ON ms_u.a = ms_e.k LIMIT 1 OFFSET 0",
            &[],
        ),
        (
            "SELECT 10 UNION SELECT 20 UNION ALL SELECT abs(x) FROM ms_e LIMIT 1 OFFSET 2",
            &[],
        ),
    ];

    compare_fallback_limit_cases_with_setup(cases, setup);
}

/// bd-msu6d: a counting scalar UDF in the SELECT list must not be invoked for
/// rows skipped by OFFSET across simple SELECT, index-ordered SELECT, joins,
/// UNION ALL arms, and UNION + UNION ALL streaming suffixes (:memory:/file,
/// ad hoc and prepared).
#[test]
fn bd_msu6d_offset_never_invokes_counting_udf_for_skipped_rows() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            let setup = "\
CREATE TABLE cu_e(id INTEGER PRIMARY KEY, x INTEGER, k INTEGER);\
INSERT INTO cu_e VALUES (1, 100, 10), (2, 200, 10), (3, 300, 10), (4, 400, 20);\
CREATE INDEX idx_cu_e_k ON cu_e(k);\
CREATE TABLE cu_u(id INTEGER PRIMARY KEY, a INTEGER);\
INSERT INTO cu_u VALUES (1, 10), (2, 20);\
CREATE INDEX idx_cu_u_a ON cu_u(a);";
            f.execute_batch(setup).await.unwrap();
            r.execute_batch(setup).unwrap();

            let calls = Arc::new(AtomicUsize::new(0));
            f.register_nondeterministic_scalar_function(OffsetPredicateCalls(Arc::clone(&calls)));

            // (fsqlite SQL calling offset_predicate, stock-equivalent SQL, expected UDF calls)
            let cases: &[(&str, &str, usize)] = &[
                (
                    "SELECT offset_predicate(x) FROM cu_e LIMIT 1 OFFSET 2",
                    "SELECT x FROM cu_e LIMIT 1 OFFSET 2",
                    1,
                ),
                (
                    "SELECT offset_predicate(x) FROM cu_e ORDER BY k LIMIT 1 OFFSET 2",
                    "SELECT x FROM cu_e ORDER BY k LIMIT 1 OFFSET 2",
                    1,
                ),
                (
                    "SELECT offset_predicate(x) FROM cu_e WHERE k = 10 LIMIT 1 OFFSET 2",
                    "SELECT x FROM cu_e WHERE k = 10 LIMIT 1 OFFSET 2",
                    1,
                ),
                (
                    "SELECT offset_predicate(cu_e.x) FROM cu_e JOIN cu_u ON cu_u.a = cu_e.k LIMIT 1 OFFSET 2",
                    "SELECT cu_e.x FROM cu_e JOIN cu_u ON cu_u.a = cu_e.k LIMIT 1 OFFSET 2",
                    1,
                ),
                (
                    "SELECT offset_predicate(x) FROM cu_e UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
                    "SELECT x FROM cu_e UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
                    0,
                ),
                (
                    "SELECT 10 UNION ALL SELECT offset_predicate(x) FROM cu_e LIMIT 1 OFFSET 3",
                    "SELECT 10 UNION ALL SELECT x FROM cu_e LIMIT 1 OFFSET 3",
                    1,
                ),
                (
                    "SELECT EXISTS(SELECT 1 FROM cu_u WHERE offset_predicate(cu_e.x) > 0) FROM cu_e \
                     UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
                    "SELECT EXISTS(SELECT 1 FROM cu_u WHERE cu_e.x > 0) FROM cu_e \
                     UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
                    0,
                ),
                (
                    "SELECT 10 UNION SELECT 20 UNION ALL SELECT offset_predicate(x) FROM cu_e LIMIT 1 OFFSET 4",
                    "SELECT 10 UNION SELECT 20 UNION ALL SELECT x FROM cu_e LIMIT 1 OFFSET 4",
                    1,
                ),
                (
                    "SELECT offset_predicate(x) FROM cu_e LIMIT 2 OFFSET 0",
                    "SELECT x FROM cu_e LIMIT 2 OFFSET 0",
                    2,
                ),
            ];

            for &(sql, stock_sql, expected_calls) in cases {
                let stock_rows = rq(&r, stock_sql, &[]).unwrap();

                calls.store(0, Ordering::SeqCst);
                let direct_rows = tag_rows(&f.query(sql).await.unwrap());
                let direct_calls = calls.load(Ordering::SeqCst);
                assert_eq!(
                    direct_rows, stock_rows,
                    "[file={file_backed} direct] `{sql}` diverged from stock"
                );
                assert_eq!(
                    direct_calls, expected_calls,
                    "[file={file_backed} direct] `{sql}` invoked UDF {direct_calls} times, expected {expected_calls}"
                );

                let stmt = f.prepare(sql).await.unwrap();
                for run in 0..2 {
                    calls.store(0, Ordering::SeqCst);
                    let prep_rows = tag_rows(&stmt.query().await.unwrap());
                    let prep_calls = calls.load(Ordering::SeqCst);
                    assert_eq!(
                        prep_rows, stock_rows,
                        "[file={file_backed} prepared run={run}] `{sql}` diverged from stock"
                    );
                    assert_eq!(
                        prep_calls, expected_calls,
                        "[file={file_backed} prepared run={run}] `{sql}` invoked UDF {prep_calls} times, expected {expected_calls}"
                    );
                }
            }
            f.close().await.unwrap();
        }
    });
}
