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
//! (bd-w4pr1.38.5) take the same lanes and are covered with them.
//!
//! Left out, each diverging the same way before this change: a correlated
//! EXISTS with a WHERE term on the joined table (bd-jf4s4) or with an OFFSET
//! (bd-zje20). `k JOIN t ON t.g = k.g` is left
//! out because stock scans `t` first and fsqlite scans `k`.

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;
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
    (
        "SELECT t.id, u.w FROM t CROSS JOIN u ON u.tid = t.id",
        true,
    ),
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
    f.execute_batch(SCHEMA).await.unwrap();
    r.execute_batch(SCHEMA).unwrap();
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
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for (sql, params) in &cases {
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
    });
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
/// rows are the only answer. A nested-loop join and a statement the GH#386
/// keyset lane may take keep the materializing executor; their rows must still
/// match.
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
    // A GH#386 keyset candidate: keeps the materializing executor.
    "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.id > 10 ORDER BY t.id",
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
/// lookup and a GH#386 keyset candidate (both still the executor's) are
/// refused: the check tells the routes apart. In memory, because a file
/// database may run the executor's join on the real backend without asking
/// strict mode.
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
            "SELECT t.id, k.label FROM t JOIN k ON t.g = k.g WHERE t.id > 10 ORDER BY t.id \
             LIMIT 3",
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
