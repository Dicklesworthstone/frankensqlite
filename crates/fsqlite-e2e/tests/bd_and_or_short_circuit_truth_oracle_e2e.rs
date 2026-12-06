//! bd-and-or-short-circuit-value-jump-gaps-dkswh (GAP-1/2) — Oracle-parity e2e.
//!
//! SQLite short-circuits AND/OR in predicates. It can also skip a subquery
//! operand in a value expression, even when that operand appears first.
//! Check both skipped errors and errors that a later row must still raise.
//!
//! Two families of repro, deliberately separated to isolate the failing organ:
//!   * `_subq_` cases use `EXISTS(SELECT 1 FROM json_each(x))` — a CORRELATED
//!     subquery, which routes SELECTs through the connection.rs semantic
//!     fallback (`execute_correlated_subquery_where_fallback`), NOT codegen.
//!   * `_scalar_` cases use `json_extract(x,'$.a')` — a plain scalar function on
//!     the in-scope column, no subquery, so the query stays in VDBE codegen
//!     (`emit_where_filter` / `emit_case_expr`). These isolate the codegen
//!     truth-context AND/OR short-circuit behavior.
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

/// Stock's own message: rusqlite's Display appends " in <sql> at offset N"
/// to an error SQLite reports with an offset (a prepare-time name error).
fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_error_message)?;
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
    .map_err(stock_error_message)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_error_message)
}

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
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

const DDL: [&str; 2] = [
    "CREATE TABLE t(x TEXT)",
    "INSERT INTO t VALUES ('{}'), ('bare')",
];

async fn setup_mem() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in DDL {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (f, r)
}

// ── Original bead repro: correlated EXISTS(json_each(x)) — connection.rs path ──

/// GAP-1 (subquery form): WHERE OR short-circuit with a correlated EXISTS.
///
/// HANDBACK (Option B, connection.rs — NOT codegen). This SELECT never reaches
/// VDBE codegen: `select_correlated_exists_where_requires_fallback` routes it to
/// `execute_correlated_subquery_where_fallback` -> `execute_join_select`, whose
/// WHERE filter (connection.rs ~line 78924) formerly called the EAGER
/// `eval_expr_with_subqueries` on the whole predicate rather than the
/// short-circuiting `eval_expr_truthiness`. Two connection.rs defects stack here:
///   1. FIXED: the WHERE filter now routes through `eval_expr_truthiness`, so
///      AND/OR short-circuit left-to-right. The `x='bare'` row (left disjunct
///      TRUE) is let through without evaluating the erroring EXISTS.
///   2. STILL OPEN (blocks this all-or-nothing single-query keeper): an
///      UNQUALIFIED outer column `x` is not substituted into the `json_each(x)`
///      table-valued-function argument in the correlated-EXISTS WHERE fallback,
///      so the nested `SELECT 1 FROM json_each(x)` fails with
///      "column not found: x". This fires on the `x='{}'` row, which genuinely
///      must evaluate the EXISTS — short-circuit alone does not fix it. A
///      QUALIFIED ref (`json_each(t.x)`) already substitutes correctly, so the
///      lever is the unqualified-outer-ref binding in the TVF-arg substitution
///      (see `probe_unqualified_external_ref` in
///      `substitute_outer_refs_in_select_with_schema_context`).
/// Fixed by bd-l3tce (gap 2): the unqualified outer column `x` is now
/// substituted into the `json_each(x)` TVF arg in the correlated-EXISTS WHERE
/// fallback — `substitute_outer_refs_in_table_or_subquery`'s `TableFunction` arm
/// falls back to an empty protected set when the source's protected set is
/// unknown, so an unqualified TVF arg resolves as the outer ref it is.
#[test]
fn where_or_subq_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT x FROM t WHERE x IS NOT '{}' OR EXISTS(SELECT 1 FROM json_each(x)) ORDER BY x"],
            "where_or_subq_short_circuits",
        )
        .await;
    });
}

/// GAP-2 (subquery form): CASE-WHEN condition OR short-circuit with a correlated EXISTS.
#[test]
fn case_or_subq_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT CASE WHEN (x IS NOT '{}' OR EXISTS(SELECT 1 FROM json_each(x))) THEN 1 ELSE 0 END AS c FROM t ORDER BY x"],
            "case_or_subq_short_circuits",
        )
        .await;
    });
}

// ── Codegen-path isolation: scalar json_extract(x,'$.a'), no subquery ──────────
// json_extract('bare', '$.a') raises "malformed JSON" in stock and fsqlite;
// json_extract('{}', '$.a') is NULL in both. So the ONLY way the row x='bare'
// survives (OR) or is filtered without error (AND) is genuine short-circuit.

/// GAP-1 (codegen WHERE): left TRUE must skip the erroring right disjunct.
#[test]
fn where_or_scalar_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT x FROM t WHERE x IS NOT '{}' OR json_extract(x,'$.a') IS NOT NULL ORDER BY x"],
            "where_or_scalar_short_circuits",
        )
        .await;
    });
}

/// GAP-1 (codegen WHERE, AND polarity): left FALSE must skip the erroring right conjunct.
#[test]
fn where_and_scalar_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT x FROM t WHERE x = '{}' AND json_extract(x,'$.a') IS NOT NULL ORDER BY x"],
            "where_and_scalar_short_circuits",
        )
        .await;
    });
}

/// GAP-2 (codegen CASE-WHEN): left TRUE must skip the erroring right disjunct.
#[test]
fn case_or_scalar_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT CASE WHEN (x IS NOT '{}' OR json_extract(x,'$.a') IS NOT NULL) THEN 1 ELSE 0 END AS c FROM t ORDER BY x"],
            "case_or_scalar_short_circuits",
        )
        .await;
    });
}

/// GAP-2 (codegen CASE-WHEN, AND polarity): left FALSE must skip the erroring right conjunct.
#[test]
fn case_and_scalar_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT CASE WHEN (x = '{}' AND json_extract(x,'$.a') IS NOT NULL) THEN 1 ELSE 0 END AS c FROM t ORDER BY x"],
            "case_and_scalar_short_circuits",
        )
        .await;
    });
}

/// GAP-2 (codegen ON CONFLICT DO UPDATE searched-CASE-WHEN): the searched-CASE in
/// an upsert SET clause is a TRUTH context too — left TRUE must skip the erroring
/// right disjunct (emit_upsert_expr path, distinct from emit_case_expr).
#[test]
fn upsert_case_or_scalar_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let ddl = [
            "CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT, note TEXT)",
            "INSERT INTO u VALUES (1, '{}', 'orig')",
            "INSERT INTO u(id, x, note) VALUES (1, 'bare', 'ignored') \
             ON CONFLICT(id) DO UPDATE SET note = \
             CASE WHEN (excluded.x IS NOT '{}' OR json_extract(excluded.x,'$.a') IS NOT NULL) \
             THEN 'matched' ELSE 'nomatch' END",
        ];
        for s in ddl {
            f.execute(s)
                .await
                .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
            r.execute_batch(s)
                .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
        }
        check(
            &f,
            &r,
            &["SELECT note FROM u WHERE id = 1"],
            "upsert_case_or_scalar_short_circuits",
        )
        .await;
    });
}

// ── GAP-3 / root-cause-A: `0 AND E` folds BEFORE the eager subquery hoist ───────
// An UNCORRELATED subquery `(SELECT count(*) FROM json_each('bare'))` errors if
// evaluated. It was eager-executed at PREPARE time (connection.rs rewrite_in_expr
// Exists/Subquery arms) BEFORE the planner GAP-3 fold, so `0 AND E` / `E AND 0`
// errored in the FROM-bearing result-column / HAVING / nested-comparison paths
// where stock sqlite3 3.46.1 folds to FALSE and never evaluates E (verified). The
// fix folds `0 AND E` -> FALSE at the top of rewrite_in_expr, one phase earlier,
// so the dead operand's subquery is never hoisted. FALSE absorbs AND in every
// context/position/polarity.
#[test]
fn and_false_folds_before_uncorrelated_subquery_hoist() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &[
                // value context, FROM-bearing (defeats the no-FROM fast path):
                "SELECT (0 AND (SELECT count(*) FROM json_each('bare'))) FROM t ORDER BY x",
                // literal 0 on the RIGHT arm:
                "SELECT ((SELECT count(*) FROM json_each('bare')) AND 0) FROM t ORDER BY x",
                // HAVING truth context:
                "SELECT count(*) FROM t HAVING 0 AND (SELECT count(*) FROM json_each('bare'))",
                // nested inside a comparison operand — still folds (context-independent):
                "SELECT x FROM t WHERE (0 AND (SELECT count(*) FROM json_each('bare'))) = 0 ORDER BY x",
                // under NOT — polarity-independent:
                "SELECT x FROM t WHERE NOT(0 AND (SELECT count(*) FROM json_each('bare'))) ORDER BY x",
            ],
            "and_false_folds_before_uncorrelated_subquery_hoist",
        )
        .await;
    });
}

/// These ordinary scalar operands are evaluated even in the presence of a
/// false floating-point or text value. A subquery operand has different rules,
/// and the literals that do drop an operand in a VALUE context (`1 OR E`,
/// `E AND FALSE`) are bd-5pdwm's keepers below.
#[test]
fn and_or_fold_does_not_over_fold_value_context() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        // `1 AND E` keeps E, and 0.0 / '0' are not FALSE literals, so the erroring
        // operand IS reached and each must ERROR in both engines (`check` treats
        // both-error as parity; a spurious fold surfaces as an Ok-vs-Err
        // mismatch). Use json_extract('bare','$.a') — it raises
        // "malformed JSON" identically in both engines (unlike `json_each('bare')`,
        // which rusqlite's laxer bundled sqlite treats as zero rows). The value arm
        // is on the RIGHT so a truthy/non-fold left cannot short-circuit it away.
        check(
            &f,
            &r,
            &[
                // 1 AND E: 1 is truthy, so E must be evaluated (no fold):
                "SELECT 1 AND json_extract('bare','$.a')",
                // 0.0 AND E: float 0.0 is NOT the fold literal — stays eager:
                "SELECT 0.0 AND json_extract('bare','$.a')",
                // '0' AND E: text '0' is NOT the fold literal — stays eager:
                "SELECT '0' AND json_extract('bare','$.a')",
            ],
            "and_or_fold_does_not_over_fold_value_context",
        )
        .await;
    });
}

// ── bd-lryih: searched CASE-WHEN short-circuits in the interpreter path ──────────
/// A CASE-WHEN *condition* is a TRUTH context: stock short-circuits `1 OR E` to
/// TRUE without evaluating E. This FROM-less SELECT carries an uncorrelated
/// subquery, so it routes through the connection.rs interpreter
/// (`execute_expression_only_with_subqueries` -> `eval_expr_with_subqueries`),
/// whose searched-CASE arm now evaluates the WHEN condition through the
/// short-circuiting `eval_expr_truthiness` instead of eager-evaluating both OR
/// operands. Pre-fix fsqlite eager-ran `json_each('bare')` and errored; post-fix it
/// short-circuits and returns 1 — matching rusqlite (whose laxer json_each yields
/// zero rows, so `1 OR 0` = 1). Either way `check` requires fsqlite == stock, so a
/// missing fold surfaces as an Ok-vs-Err mismatch, not a false pass. The
/// pure-scalar FROM-less form (`SELECT CASE WHEN json_extract('bare','$.a') OR 1
/// ...`), compiled by `compile_expression_select`, is in bd-5pdwm's
/// `SIMPLIFY_TRUTH_QUERIES` below.
#[test]
fn case_when_const_true_or_short_circuits() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        check(
            &f,
            &r,
            &["SELECT CASE WHEN 1 OR (SELECT count(*) FROM json_each('bare')) THEN 1 ELSE 0 END"],
            "case_when_const_true_or_short_circuits",
        )
        .await;
    });
}

// Pin the expected rows independently of both engines. A pair of errors cannot
// satisfy a success case, and the error controls must actually reach JSON.
async fn check_subquery_branches(cases: &[(&str, &str)], errors: &[&str]) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("frank.db");
    let mut failures = Vec::new();
    for path in [":memory:", db.to_str().unwrap()] {
        let f = Connection::open(path).await.unwrap();
        let r = if path == ":memory:" {
            rusqlite::Connection::open_in_memory().unwrap()
        } else {
            rusqlite::Connection::open(dir.path().join("stock.db")).unwrap()
        };
        for ddl in [
            "CREATE TABLE t(a,b)",
            "INSERT INTO t VALUES(1,'x')",
            "CREATE TABLE h(a,b)",
            r#"INSERT INTO h VALUES(1,'x'),(2,'x'),(2,'y'),(3,'{"a":1}')"#,
        ] {
            f.execute(ddl).await.unwrap();
            r.execute_batch(ddl).unwrap();
        }
        for &(sql, expected) in cases {
            let rows = expected
                .split_whitespace()
                .map(|row| row.split('|').map(str::to_owned).collect::<Vec<_>>())
                .collect::<Vec<_>>();
            assert_eq!(sqlite_rows(&r, sql).as_ref(), Ok(&rows), "stock {sql}");
            let got = frank_rows(&f, sql).await;
            if got.as_ref() != Ok(&rows) {
                failures.push(format!("{path} {sql} expected {rows:?}, got {got:?}"));
            }
        }
        for &sql in errors {
            let stock = sqlite_rows(&r, sql).expect_err(sql);
            assert!(stock.contains("malformed JSON"), "{sql} {stock}");
            let got = frank_rows(&f, sql).await;
            if !matches!(&got, Err(e) if e.contains("malformed JSON")) {
                failures.push(format!("{path} {sql} expected malformed JSON, got {got:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn bd_idwug_value_subqueries_respect_operand_order_and_null() {
    asupersync::test_utils::run_test(|| async {
        check_subquery_branches(
            &[
                ("SELECT a=1 OR (SELECT json_extract('bare','$.a')) FROM t", "1"),
                ("SELECT (SELECT json_extract('bare','$.a')) OR a=1 FROM t", "1"),
                ("SELECT a=2 AND (SELECT json_extract('bare','$.a')) FROM t", "0"),
                ("SELECT a=1 OR EXISTS(SELECT json_extract('bare','$.a') FROM t) FROM t", "1"),
                ("SELECT 2=2 OR (SELECT json_extract('bare','$.a'))", "1"),
                ("SELECT a, a<3 OR (SELECT json_extract(h.b,'$.a')-1) FROM h ORDER BY a", "1|1 2|1 2|1 3|0"),
                ("SELECT NULL OR (SELECT 0), NULL AND (SELECT 0), NULL OR (SELECT 2), NULL AND (SELECT 1)", "NULL|0|1|NULL"),
                ("SELECT (SELECT 2) OR (SELECT json_extract('x','$'))", "1"),
                ("SELECT a, a>0 OR (SELECT json_extract('x','$')) FROM h GROUP BY a ORDER BY a", "1|1 2|1 3|1"),
                ("SELECT count(*) OR (SELECT json_extract('x','$')) FROM h GROUP BY a ORDER BY a", "1 1 1"),
                ("SELECT a FROM h GROUP BY a HAVING (SELECT json_extract('x','$')) OR count(*)>0 ORDER BY a", "1 2 3"),
                ("SELECT a FROM h GROUP BY a HAVING (count(*) OR (SELECT json_extract(h.b,'$.a')))=1 ORDER BY a", "1 2 3"),
                ("SELECT a FROM h GROUP BY a HAVING CASE count(*) WHEN 99 THEN (SELECT json_extract(h.b,'$.a')) ELSE 1 END ORDER BY a", "1 2 3"),
            ],
            &[
                "SELECT a=1 OR json_extract('bare','$.a') FROM t",
                "SELECT a=2 OR (SELECT json_extract('bare','$.a')) FROM t",
                "SELECT NULL AND (SELECT json_extract('bare','$.a'))",
                "SELECT (SELECT json_extract('x','$')) OR (SELECT 1)",
                "SELECT a FROM h GROUP BY a HAVING CASE count(*) WHEN 1 THEN (SELECT json_extract(h.b,'$.a')) ELSE 1 END",
            ],
        ).await;
    });
}

// ── bd-5pdwm: sqlite3ExprSimplifiedAndOr in every context ───────────────────────
//
// SQLite codes only what sqlite3ExprSimplifiedAndOr keeps of an AND / OR. A TRUE
// / FALSE literal (`TRUE`, `FALSE`, or an integer within 32 bits) decides it and
// the other operand never runs, in a value (reduced to the kept operand's truth
// value) and in a WHERE / HAVING / CASE / trigger WHEN condition alike. fsqlite
// applied the rule only to an expression containing a RAISE, so a dropped
// operand that raises failed the statement. json_extract('bare', '$.a') raises
// "malformed JSON" in both engines.

const SIMPLIFY_DDL: [&str; 4] = [
    "CREATE TABLE t(a, b)",
    "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
    "CREATE TABLE u(c)",
    "INSERT INTO u VALUES (1)",
];

/// Value contexts: FROM-less (VDBE expression compiler and the interpreter for
/// a subquery), table scans, GROUP BY, HAVING, window, join, correlated and
/// hoisted subqueries.
const SIMPLIFY_VALUE_QUERIES: &[&str] = &[
    "SELECT 1 OR json_extract('bare','$.a')",
    "SELECT json_extract('bare','$.a') OR 1",
    "SELECT json_extract('bare','$.a') OR TRUE",
    "SELECT json_extract('bare','$.a') OR 2147483647",
    "SELECT json_extract('bare','$.a') AND FALSE",
    "SELECT FALSE AND json_extract('bare','$.a')",
    "SELECT 1 OR json_extract('bare','$.a') AND json_extract('bare','$.b')",
    "SELECT (json_extract('bare','$.a') OR 1) AND NULL",
    "SELECT NOT (json_extract('bare','$.a') OR 1), -(json_extract('bare','$.a') OR 1), \
     (json_extract('bare','$.a') OR 1) + 5",
    "SELECT (SELECT json_extract('bare','$.a')) AND FALSE",
    "SELECT (SELECT json_extract('bare','$.a')) OR 1",
    "SELECT 1 OR (SELECT json_extract('bare','$.a'))",
    // The kept operand's truth value, not the operand: 1, not 7 or 'x'.
    "SELECT 0 OR json_extract('[7]','$[0]'), 1 AND 'x', 'x' AND 1, NULL AND 1, NULL OR 0, \
     5 AND 1, 0 OR 5, (json_extract('bare','$.a') AND 0) OR 3",
    "SELECT typeof(json_extract('bare','$.a') OR 1), typeof('abc' AND 1)",
    "SELECT 1 OR abs(-9223372036854775807 - 1) FROM t",
    "SELECT a, json_extract('bare','$.a') OR 1, json_extract(b,'$.a') AND 0 FROM t",
    "SELECT a, json_extract(b,'$.a') AND FALSE FROM t",
    "SELECT a, json_extract(b,'$.a') OR TRUE FROM t ORDER BY 2, 1",
    // The parser folds `a = 1 AND 0` and then the whole AND to 0, before name
    // resolution (sqlite3ExprAnd): the missing table is never looked up.
    "SELECT a, (a = 1 AND 0 AND (SELECT json_extract('bare','$.a'))) FROM t",
    "SELECT a, (a = 1 AND 0) AND (SELECT x FROM missing) FROM t",
    "SELECT nosuch AND 0, (nosuch OR 1) AND 0",
    "SELECT a, json_extract(b,'$.a') OR 1 FROM t GROUP BY a",
    "SELECT a, max(json_extract('bare','$.a') OR 1) FROM t GROUP BY a",
    "SELECT a, sum(json_extract(b,'$.a') OR 1) OVER () FROM t",
    "SELECT a, json_extract(b,'$.a') OR 1 FROM t WHERE a IN (SELECT 1)",
    "SELECT a, json_extract(b,'$.a') OR 1 FROM t JOIN u ON u.c = t.a",
    "SELECT (SELECT json_extract(v.b,'$.a') OR 1 FROM t AS v WHERE v.a = t.a) FROM t",
    "SELECT a, (SELECT json_extract('bare','$.a') FROM t) AND FALSE FROM t",
    "SELECT a, 1 OR (SELECT json_extract('bare','$.a') FROM t) FROM t",
    "SELECT a, 1 OR a IN (SELECT json_extract('bare','$.a') FROM t) FROM t",
    "SELECT a, 1 OR EXISTS (SELECT json_extract('bare','$.a') FROM t) FROM t",
];

/// Truth contexts: WHERE (single table and join), HAVING, CASE WHEN, iif().
const SIMPLIFY_TRUTH_QUERIES: &[&str] = &[
    "SELECT a FROM t WHERE json_extract(b,'$.a') OR 1",
    "SELECT a FROM t WHERE json_extract('bare','$.a') OR 1",
    "SELECT a FROM t WHERE (json_extract(b,'$.a') AND FALSE) OR a = 1",
    "SELECT a FROM t WHERE a = 1 AND (json_extract(b,'$.a') OR 1)",
    "SELECT a FROM t WHERE NOT (json_extract(b,'$.a') AND FALSE)",
    "SELECT a FROM t, u WHERE json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t, u WHERE json_extract(t.b,'$.a') AND FALSE",
    "SELECT a FROM t GROUP BY a HAVING json_extract(b,'$.a') OR 1",
    "SELECT a FROM t GROUP BY a HAVING (json_extract(b,'$.a') AND FALSE) OR a = 2",
    "SELECT a FROM t GROUP BY a HAVING 1 OR json_extract(b,'$.a')",
    "SELECT a FROM t GROUP BY a HAVING json_extract(b,'$.a') AND FALSE",
    "SELECT a, count(*) FROM t GROUP BY a HAVING json_extract(b,'$.a') AND FALSE OR count(*) = 1",
    "SELECT a FROM t GROUP BY a HAVING CASE WHEN 1 OR json_extract(b,'$.a') THEN 1 END",
    "SELECT a FROM t GROUP BY a HAVING abs(1 OR json_extract(b,'$.a'))",
    "SELECT CASE WHEN json_extract(b,'$.a') OR 1 THEN 'y' ELSE 'n' END FROM t",
    "SELECT CASE WHEN json_extract(b,'$.a') AND FALSE THEN 'y' ELSE 'n' END FROM t",
    "SELECT CASE WHEN json_extract('bare','$.a') OR 1 THEN 'y' ELSE 'n' END",
    "SELECT CASE WHEN json_extract('bare','$.a') AND FALSE THEN 'y' ELSE 'n' END",
    "SELECT iif(json_extract('bare','$.a') OR 1, 'y', 'n')",
    "SELECT iif(json_extract('bare','$.a') AND FALSE, 'y', 'n')",
    // The parser folds these ANDs to 0 before `nosuch` is resolved.
    "SELECT CASE WHEN nosuch AND 0 THEN 1 ELSE 2 END, \
     CASE WHEN (nosuch OR 1) AND 0 THEN 1 ELSE 2 END",
];

/// No TRUE / FALSE literal decides these, or the dropped operand still fails
/// name resolution, so both engines raise.
const SIMPLIFY_CONTROLS: &[&str] = &[
    "SELECT json_extract('bare','$.a') OR 4294967296",
    "SELECT json_extract('bare','$.a') OR 2147483648",
    "SELECT json_extract('bare','$.a') OR 2.5",
    "SELECT json_extract('bare','$.a') OR -1",
    "SELECT json_extract('bare','$.a') OR '1'",
    "SELECT json_extract('bare','$.a') AND 0.0",
    "SELECT 1 AND json_extract('bare','$.a')",
    "SELECT a FROM t WHERE json_extract(b,'$.a') OR 4294967296",
    "SELECT CASE WHEN json_extract(b,'$.a') OR 2.5 THEN 'y' END FROM t",
    "SELECT a FROM t GROUP BY a HAVING json_extract(b,'$.a') OR 4294967296",
    "SELECT 1 OR (SELECT x FROM missing)",
    "SELECT a, 1 OR (SELECT nosuch FROM t) FROM t",
];

/// SQLite resolves every name before it simplifies, so a missing column in a
/// dropped operand still fails, and the message names the first missing column
/// in text order. A function call keeps the parser from folding `X AND 0`.
const SIMPLIFY_NAME_ERRORS: &[&str] = &[
    "SELECT 1 OR nosuch",
    "SELECT nosuch AND FALSE",
    "SELECT k AND (d OR 1)",
    "SELECT 1 OR (d AND k)",
    "SELECT abs(nosuch) AND 0",
    "SELECT CASE WHEN 1 OR nosuch THEN 'y' END",
    "SELECT CASE WHEN 1 OR (d AND k) THEN 'y' END",
    "SELECT CASE WHEN abs(nosuch) AND 0 THEN 1 ELSE 2 END",
    "SELECT iif(nosuch AND FALSE, 'y', 'n')",
    "SELECT a FROM t WHERE 1 OR nosuch",
    "SELECT a FROM t GROUP BY a HAVING 1 OR nosuch",
];

async fn open_simplify_pair(dir: Option<&std::path::Path>) -> (Connection, rusqlite::Connection) {
    let (f, r) = match dir {
        None => (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        ),
        Some(dir) => (
            Connection::open(dir.join("fs.db").to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.join("stock.db")).unwrap(),
        ),
    };
    for s in SIMPLIFY_DDL {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (f, r)
}

/// Each query returns rows in stock, which shows the raising operand is dropped
/// there, and the same rows in fsqlite.
async fn expect_stock_rows(
    f: &Connection,
    r: &rusqlite::Connection,
    queries: &[&str],
    label: &str,
) {
    let mut mismatches = Vec::new();
    for q in queries {
        let stock =
            sqlite_rows(r, q).unwrap_or_else(|e| panic!("{label}: stock raised `{q}`: {e}"));
        match frank_rows(f, q).await {
            Ok(rows) if rows == stock => {}
            Ok(rows) => mismatches.push(format!(
                "MISMATCH: {q}\n  frank: {rows:?}\n  csql:  {stock:?}"
            )),
            Err(e) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {stock:?}"
            )),
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// Each control raises in stock and in fsqlite.
async fn expect_both_raise(
    f: &Connection,
    r: &rusqlite::Connection,
    queries: &[&str],
    label: &str,
) {
    for q in queries {
        let stock = sqlite_rows(r, q);
        assert!(
            stock.is_err(),
            "{label}: stock must raise `{q}`, got {stock:?}"
        );
        let frank = frank_rows(f, q).await;
        assert!(
            frank.is_err(),
            "{label}: fsqlite must raise `{q}`, got {frank:?}"
        );
    }
}

/// Each query raises in stock, and fsqlite raises with an error carrying
/// stock's message.
async fn expect_stock_error(
    f: &Connection,
    r: &rusqlite::Connection,
    queries: &[&str],
    label: &str,
) {
    let mut mismatches = Vec::new();
    for q in queries {
        let stock = match sqlite_rows(r, q) {
            Err(message) => message,
            Ok(rows) => panic!("{label}: stock must raise `{q}`, got {rows:?}"),
        };
        match frank_rows(f, q).await {
            Err(message) if message.contains(&stock) => {}
            outcome => mismatches.push(format!(
                "MISMATCH: {q}\n  frank: {outcome:?}\n  csql:  ERROR({stock})"
            )),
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
fn simplified_and_or_drops_the_operand_in_memory_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = open_simplify_pair(None).await;
        expect_stock_rows(&f, &r, SIMPLIFY_VALUE_QUERIES, "value, :memory:").await;
        expect_stock_rows(&f, &r, SIMPLIFY_TRUTH_QUERIES, "truth, :memory:").await;
        expect_both_raise(&f, &r, SIMPLIFY_CONTROLS, "controls, :memory:").await;
        expect_stock_error(&f, &r, SIMPLIFY_NAME_ERRORS, "names, :memory:").await;
    });
}

#[test]
fn bd_wok1f_filter_subqueries_run_only_for_reached_terms() {
    asupersync::test_utils::run_test(|| async {
        check_subquery_branches(
            &[
                ("SELECT count(*) FROM h WHERE a=99 AND (SELECT json_extract('x','$'))", "0"),
                ("SELECT a FROM h WHERE (SELECT json_extract('x','$')) OR a>0 ORDER BY a", "1 2 2 3"),
                ("SELECT a FROM h WHERE (SELECT json_extract(h.b,'$.a')) AND a=3", "3"),
                ("SELECT a FROM h WHERE (SELECT json_extract(h.b,'$.a') WHERE a>0) OR a<3 ORDER BY a", "1 2 2 3"),
                ("SELECT a,count(*) FROM h WHERE a>1 AND a IN (SELECT a FROM h GROUP BY a HAVING count(*)>1) GROUP BY a ORDER BY a", "2|2"),
                ("SELECT a,count(*) FROM h WHERE a>0 OR a IN (SELECT json_extract(b,'$') FROM t GROUP BY a) GROUP BY a ORDER BY a", "1|1 2|2 3|1"),
                ("SELECT a,row_number() OVER (ORDER BY a) FROM h WHERE a>0 OR a IN (SELECT json_extract(b,'$') FROM t GROUP BY a) ORDER BY a", "1|1 2|2 2|3 3|4"),
                ("SELECT a,row_number() OVER (ORDER BY a) FROM h WHERE (SELECT json_extract(h.b,'$.a')) OR a<3 ORDER BY a LIMIT 2 OFFSET 2", "2|3 3|4"),
                ("SELECT a,row_number() OVER (ORDER BY a) FROM h WHERE (SELECT json_extract(h.b,'$.a')) AND a=3", "3|1"),
                ("SELECT DISTINCT a,rank() OVER (ORDER BY a) FROM h WHERE a<3 OR (SELECT json_extract(h.b,'$.a')) ORDER BY a LIMIT 1 OFFSET 2", "3|4"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract('x','$')) OR g.a>0", "16"),
                ("SELECT count(*) FROM h JOIN h AS g ON g.a<0 AND (SELECT json_extract(g.b,'$'))", "0"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON g.a=99 AND (SELECT json_extract('x','$'))", "4"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON g.a<0 AND (SELECT json_extract(g.b,'$'))", "4"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON (abs(g.a) OR 1) OR (SELECT json_extract('x','$'))", "16"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract('x','$')) OR 1", "16"),
                ("SELECT count(*) FROM h RIGHT JOIN h AS g ON (SELECT json_extract('x','$')) OR 1", "16"),
                ("SELECT h.a,g.a FROM h LEFT JOIN h AS g ON 1 OR (SELECT json_extract('x','$')) ORDER BY h.a,g.a", "1|1 1|2 1|2 1|3 2|1 2|1 2|2 2|2 2|2 2|2 2|3 2|3 3|1 3|2 3|2 3|3"),
                ("SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract(g.b,'$')) AND g.a<0", "4"),
                ("SELECT h.a,g.a FROM h LEFT JOIN h AS g ON g.a=h.a AND g.a=3 AND (SELECT json_extract(g.b,'$.a')) ORDER BY h.a", "1|NULL 2|NULL 2|NULL 3|3"),
            ],
            &[
                "SELECT count(*) FROM h JOIN h AS g ON g.a=99 AND (SELECT json_extract('x','$'))",
                "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a=1 OR (SELECT json_extract('x','$'))",
                "SELECT count(*) FROM h LEFT JOIN h AS g ON (SELECT json_extract('x','$')) AND FALSE",
                "SELECT count(*) FROM h LEFT JOIN h AS g ON g.a IN (SELECT json_extract(g.b,'$')) AND g.a<0",
                "SELECT count(*) FROM h WHERE a=2 AND (SELECT json_extract('x','$'))",
                "SELECT a FROM h WHERE (SELECT json_extract('x','$')) AND a<0",
                "SELECT a,count(*) FROM h WHERE a=1 OR a IN (SELECT json_extract(b,'$') FROM t GROUP BY a) GROUP BY a",
                "SELECT a,row_number() OVER (ORDER BY a) FROM h WHERE a=1 OR a IN (SELECT json_extract(b,'$') FROM t GROUP BY a)",
            ],
        ).await;
    });
}

#[test]
fn guarded_subquery_uses_textual_bind_slots_on_every_execution() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(a); INSERT INTO t VALUES(1),(2)")
            .await
            .unwrap();
        let sql = "SELECT (SELECT json_extract(?,'$')) OR a<=? FROM t ORDER BY a";
        let stmt = f.prepare(sql).await.unwrap();
        for (json, limit, expected) in [
            ("bare", 2, Some([1, 1])),
            ("0", 1, Some([1, 0])),
            ("bare", 1, None),
            ("2", 0, Some([1, 1])),
            ("bare", 2, Some([1, 1])),
        ] {
            let result = stmt
                .query_with_params(&[SqliteValue::Text(json.into()), SqliteValue::Integer(limit)])
                .await;
            if let Some(expected) = expected {
                let rows = result.unwrap();
                assert_eq!(rows.len(), 2);
                for (row, value) in rows.iter().zip(expected) {
                    assert_eq!(row.values(), &[SqliteValue::Integer(value)]);
                }
            } else {
                assert!(result.unwrap_err().to_string().contains("malformed JSON"));
            }
        }
    });
}

#[test]
fn independent_boolean_probe_runs_once_on_first_use() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Tick(Arc<AtomicUsize>);
    impl fsqlite_func::ScalarFunction for Tick {
        fn invoke(&self, _: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(SqliteValue::Integer(1))
        }

        fn name(&self) -> &'static str {
            "tick"
        }

        fn num_args(&self) -> i32 {
            0
        }
    }

    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute("CREATE TABLE t(a); INSERT INTO t VALUES(1),(2),(3)")
            .await
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        f.register_nondeterministic_scalar_function(Tick(Arc::clone(&calls)));
        for (sql, expected) in [
            ("SELECT a>0 OR (SELECT tick()) FROM t", 0),
            ("SELECT a=1 OR (SELECT tick()) FROM t", 1),
            ("SELECT a=1 OR (SELECT tick() WHERE 1) FROM t", 1),
            ("SELECT a=1 OR (SELECT tick() WHERE t.a>0) FROM t", 2),
            ("SELECT a FROM t WHERE a=1 OR (SELECT tick())", 1),
            (
                "SELECT x.a FROM t x LEFT JOIN t y ON x.a=y.a AND (SELECT tick())",
                1,
            ),
        ] {
            calls.store(0, Ordering::Relaxed);
            let stmt = f.prepare(sql).await.unwrap();
            assert_eq!(calls.load(Ordering::Relaxed), 0, "prepare {sql}");
            for run in 1..=2 {
                let rows = stmt.query().await.unwrap();
                assert_eq!(rows.len(), 3, "{sql}");
                assert_eq!(calls.load(Ordering::Relaxed), run * expected, "{sql}");
            }
        }
    });
}

#[test]
fn simplified_and_or_drops_the_operand_file_backed_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let (f, r) = open_simplify_pair(Some(dir.path())).await;
        expect_stock_rows(&f, &r, SIMPLIFY_VALUE_QUERIES, "value, file").await;
        expect_stock_rows(&f, &r, SIMPLIFY_TRUTH_QUERIES, "truth, file").await;
        expect_both_raise(&f, &r, SIMPLIFY_CONTROLS, "controls, file").await;
        expect_stock_error(&f, &r, SIMPLIFY_NAME_ERRORS, "names, file").await;
    });
}

/// sqlite3SetJoinExpr marks the ON tree of a LEFT, RIGHT or FULL join
/// EP_OuterON, every operand but a subquery's body, and ExprAlwaysTrue /
/// ExprAlwaysFalse reject a marked literal. So no literal there drops an
/// operand: `json_extract(t.b, '$.a') OR 1` runs the call first and raises.
/// An inner or CROSS join's ON, the WHERE clause and a subquery body in the
/// ON still drop it; so does an AND the parser folds to 0 before marking.
const OUTER_ON_RAISES: &[&str] = &[
    "SELECT a FROM t LEFT JOIN u ON json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t LEFT JOIN u ON (json_extract(t.b,'$.a') OR 1) AND u.c = t.a",
    "SELECT a, c FROM t LEFT JOIN u ON u.c = t.a AND (json_extract(t.b,'$.a') OR TRUE)",
    "SELECT a FROM t LEFT JOIN u ON CASE WHEN json_extract(t.b,'$.a') OR 1 THEN 1 END",
    "SELECT a FROM t LEFT JOIN u ON abs(json_extract(t.b,'$.a') OR 1)",
    "SELECT a FROM t LEFT JOIN u ON u.c IN (json_extract(t.b,'$.a') OR 1, 5)",
    "SELECT a FROM t LEFT JOIN u \
     ON u.c = t.a AND (json_extract(t.b,'$.a') OR 1) BETWEEN 0 AND 2",
    "SELECT a FROM u RIGHT JOIN t ON json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t FULL JOIN u ON json_extract(t.b,'$.a') OR 1",
];

const OUTER_ON_ROWS: &[&str] = &[
    "SELECT a FROM t JOIN u ON json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t JOIN u ON (json_extract(t.b,'$.a') OR 1) AND u.c = t.a",
    "SELECT a FROM t CROSS JOIN u ON json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t LEFT JOIN u ON u.c = 1 WHERE json_extract(t.b,'$.a') OR 1",
    "SELECT a FROM t LEFT JOIN u ON (SELECT json_extract(t.b,'$.a') OR 1)",
    "SELECT a FROM t LEFT JOIN u ON (u.c = 1 AND 0) AND json_extract(t.b,'$.a')",
    "SELECT a, c FROM t LEFT JOIN u ON (u.c = t.a AND 0) OR u.c = t.a",
];

/// Stock collects a group's aggregates before it simplifies HAVING, so an
/// aggregate in a dropped operand still steps and its overflow still raises;
/// the kept literal alone would pass every group.
#[test]
fn dropped_having_operand_still_steps_its_aggregates_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_simplify_pair(file_backed.then(|| dir.path())).await;
            for s in [
                "CREATE TABLE big(a, b)",
                "INSERT INTO big VALUES (1, 9223372036854775807), (1, 1), (2, 5)",
            ] {
                f.execute(s).await.expect("frank setup");
                r.execute_batch(s).expect("stock setup");
            }
            expect_stock_error(
                &f,
                &r,
                &[
                    "SELECT a FROM big GROUP BY a HAVING 1 OR sum(b)",
                    "SELECT a FROM big GROUP BY a HAVING sum(b) AND FALSE",
                    "SELECT a FROM big GROUP BY a HAVING (sum(b) OR 1) AND a > 0",
                ],
                label,
            )
            .await;
            // Without the overflowing group the same HAVING keeps every group.
            expect_stock_rows(
                &f,
                &r,
                &["SELECT a FROM big WHERE a = 2 GROUP BY a HAVING 1 OR sum(b)"],
                label,
            )
            .await;
        }
    });
}

/// The mark is a unary plus, which the compiled join codes as its operand (as
/// stock codes TK_UPLUS), so an outer join whose ON holds a literal keeps its
/// join loop: the plan scans both tables, as stock's does. Before, `+x` in an
/// ON sent the join to the interpreter and the plan lost the right table.
#[test]
fn outer_join_on_literal_keeps_the_compiled_join_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = open_simplify_pair(None).await;
        for q in [
            "EXPLAIN QUERY PLAN SELECT a FROM t LEFT JOIN u ON a = c OR 1",
            "EXPLAIN QUERY PLAN SELECT a FROM t LEFT JOIN u ON a = c OR +1",
            "EXPLAIN QUERY PLAN SELECT a FROM t LEFT JOIN u ON +a = +c OR 0",
        ] {
            let detail = |rows: Vec<Vec<String>>| -> Vec<String> {
                rows.into_iter().map(|row| row[3].clone()).collect()
            };
            let stock = detail(sqlite_rows(&r, q).expect("stock plan"));
            let frank = detail(frank_rows(&f, q).await.expect("frank plan"));
            assert_eq!(frank, stock, "`{q}`");
        }
    });
}

/// `+x` in a compiled join's ON: the value of `x`, no affinity, `x`'s
/// collation, and no index on `x`. `+a = +c` compares '1' with 1 unconverted
/// (no match, where `a = c` matches), `+m = n` compares BINARY (m's), and
/// `u LEFT JOIN t ON +a = c` matches '1.0' to 1 by scanning t: a seek on
/// `t(a)` would convert the probe to TEXT '1' and miss it.
const JOIN_UNARY_PLUS_DDL: [&str; 4] = [
    "CREATE TABLE p(a TEXT, b INTEGER, n TEXT COLLATE NOCASE)",
    "CREATE TABLE q(c INTEGER, d TEXT, m TEXT)",
    "INSERT INTO p VALUES ('1', 1, 'A'), ('2', 2, 'b'), ('1.0', 3, 'z'), ('x', NULL, NULL)",
    "INSERT INTO q VALUES (1, '1', 'a'), (3, '3.0', 'B'), (NULL, 'x', NULL)",
];

const JOIN_UNARY_PLUS_QUERIES: &[&str] = &[
    "SELECT a, c FROM p LEFT JOIN q ON a = c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +a = c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON a = +c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +a = +c ORDER BY 1, 2",
    "SELECT b, d FROM p LEFT JOIN q ON +b = d ORDER BY 1, 2",
    "SELECT b, d FROM p LEFT JOIN q ON +b = +d ORDER BY 1, 2",
    "SELECT n, m FROM p LEFT JOIN q ON +n = m ORDER BY 1, 2",
    "SELECT n, m FROM p LEFT JOIN q ON m = +n ORDER BY 1, 2",
    "SELECT n, m FROM p LEFT JOIN q ON +m = n ORDER BY 1, 2",
    "SELECT n, m FROM p LEFT JOIN q ON +n COLLATE BINARY = m ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +a < +c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +-b = -c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON a = c OR +NULL ORDER BY 1, 2",
    "SELECT typeof(+c), a FROM p LEFT JOIN q ON +a = c ORDER BY 2",
    "SELECT a, c FROM p JOIN q ON +a = +c ORDER BY 1, 2",
    "SELECT a, c FROM q RIGHT JOIN p ON +a = c ORDER BY 1, 2",
    "SELECT a, c FROM p FULL JOIN q ON +a = +c ORDER BY 1, 2",
];

const JOIN_UNARY_PLUS_INDEXED: &[&str] = &[
    "SELECT a, c FROM q LEFT JOIN p ON a = c ORDER BY 1, 2",
    "SELECT a, c FROM q LEFT JOIN p ON +a = c ORDER BY 1, 2",
    "SELECT a, c FROM q LEFT JOIN p ON c = +a ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +a = c ORDER BY 1, 2",
    "SELECT a, c FROM p LEFT JOIN q ON +a = +c ORDER BY 1, 2",
    "SELECT n, m FROM p LEFT JOIN q ON +n = m ORDER BY 1, 2",
    "SELECT a, c FROM q JOIN p ON +a = c ORDER BY 1, 2",
    "SELECT count(*) FROM q LEFT JOIN p ON +a = c WHERE a IS NULL",
];

#[test]
fn join_on_unary_plus_keeps_affinity_collation_and_scan_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_simplify_pair(file_backed.then(|| dir.path())).await;
            for s in JOIN_UNARY_PLUS_DDL {
                f.execute(s).await.expect("frank setup");
                r.execute_batch(s).expect("stock setup");
            }
            expect_stock_rows(&f, &r, JOIN_UNARY_PLUS_QUERIES, label).await;
            for s in [
                "CREATE INDEX pa ON p(a)",
                "CREATE INDEX qc ON q(c)",
                "CREATE INDEX qm ON q(m COLLATE NOCASE)",
            ] {
                f.execute(s).await.expect("frank index");
                r.execute_batch(s).expect("stock index");
            }
            expect_stock_rows(&f, &r, JOIN_UNARY_PLUS_INDEXED, label).await;
        }
    });
}

#[test]
fn outer_join_on_literals_decide_nothing_bd_5pdwm() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_simplify_pair(file_backed.then(|| dir.path())).await;
            expect_stock_error(&f, &r, OUTER_ON_RAISES, label).await;
            expect_stock_rows(&f, &r, OUTER_ON_ROWS, label).await;
        }
    });
}

/// DML, upsert and trigger statements: stock runs each, fsqlite must too, and
/// the final tables must match. The last case is a control whose final
/// statement raises in both engines (4294967296 is not a TRUE literal).
#[test]
fn simplified_and_or_in_dml_upsert_and_triggers_bd_5pdwm() {
    let cases: &[(&[&str], &str)] = &[
        (
            &["UPDATE t SET a = a + 10 WHERE json_extract(b, '$.a') OR 1"],
            "SELECT a, b FROM t ORDER BY a",
        ),
        (
            &["UPDATE t SET a = (json_extract(b, '$.a') OR 1) + 10"],
            "SELECT a, b FROM t ORDER BY a",
        ),
        (
            &["DELETE FROM t WHERE json_extract(b, '$.a') AND FALSE"],
            "SELECT a, b FROM t ORDER BY a",
        ),
        (
            &["DELETE FROM t WHERE json_extract(b, '$.a') OR 1"],
            "SELECT count(*) FROM t",
        ),
        (
            &["INSERT INTO t SELECT 3, json_extract('bare', '$.a') OR 1"],
            "SELECT a, b FROM t ORDER BY a",
        ),
        (
            &[
                "CREATE UNIQUE INDEX ta ON t(a)",
                "INSERT INTO t VALUES (1, 'z') ON CONFLICT(a) DO UPDATE \
                 SET b = (json_extract(excluded.b, '$.a') OR 1) \
                 WHERE json_extract(excluded.b, '$.a') OR 1",
                "INSERT INTO t VALUES (2, 'z') ON CONFLICT(a) DO UPDATE \
                 SET b = CASE WHEN json_extract(excluded.b, '$.a') OR 1 THEN 'c' END",
            ],
            "SELECT a, b FROM t ORDER BY a",
        ),
        (
            &[
                "CREATE TABLE log(m)",
                "CREATE TRIGGER tr AFTER UPDATE ON t \
                 WHEN json_extract(new.b, '$.a') AND FALSE \
                 BEGIN INSERT INTO log VALUES ('fired'); END",
                "UPDATE t SET a = a + 1",
            ],
            "SELECT (SELECT count(*) FROM log), group_concat(a) FROM t",
        ),
        (
            &[
                "CREATE TABLE log(m)",
                "CREATE TRIGGER tr AFTER UPDATE ON t \
                 WHEN json_extract(new.b, '$.a') OR 1 \
                 BEGIN INSERT INTO log SELECT json_extract(new.b, '$.a') OR TRUE; END",
                "UPDATE t SET a = a + 1",
            ],
            "SELECT m FROM log",
        ),
    ];
    let control: &[&str] = &[
        "CREATE TABLE log(m)",
        "CREATE TRIGGER tr AFTER UPDATE ON t \
         WHEN json_extract(new.b, '$.a') OR 4294967296 \
         BEGIN INSERT INTO log VALUES ('fired'); END",
        "UPDATE t SET a = a + 1",
    ];
    asupersync::test_utils::run_test(|| async move {
        for file_backed in [false, true] {
            let storage = if file_backed { "file" } else { ":memory:" };
            for (statements, final_query) in cases {
                let dir = tempfile::tempdir().expect("tempdir");
                let (f, r) = open_simplify_pair(file_backed.then(|| dir.path())).await;
                for s in *statements {
                    r.execute_batch(s)
                        .unwrap_or_else(|e| panic!("{storage}: stock raised `{s}`: {e}"));
                    f.execute(s)
                        .await
                        .unwrap_or_else(|e| panic!("{storage}: fsqlite raised `{s}`: {e}"));
                }
                let stock = sqlite_rows(&r, final_query).expect("stock final query");
                let frank = frank_rows(&f, final_query)
                    .await
                    .expect("frank final query");
                assert_eq!(frank, stock, "{storage}: after {statements:?}");
            }
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_simplify_pair(file_backed.then(|| dir.path())).await;
            let (last, setup) = control.split_last().expect("control statements");
            for s in setup {
                r.execute_batch(s).expect("stock control setup");
                f.execute(s).await.expect("frank control setup");
            }
            assert!(
                r.execute_batch(last).is_err(),
                "{storage}: stock must raise `{last}`"
            );
            let frank = f.execute(last).await;
            assert!(
                frank.is_err(),
                "{storage}: fsqlite must raise `{last}`, got {frank:?}"
            );
        }
    });
}

/// bd-kpelv: SQLite codes HAVING as a jump (`sqlite3ExprIfFalse`), so an AND /
/// OR there stops at the operand that decides it, NOT and IS [NOT] TRUE / FALSE
/// pass the test to their operand, `x BETWEEN lo AND hi` tests `lo` first, and
/// a searched CASE WHEN condition is a jump as well. With a subquery, the
/// operand that holds one goes second (`exprEvalRhsFirst`). The call
/// `json_extract(b, '$.a')` raises on the malformed 'x' and 'y' rows, so each
/// query returns rows in stock only because the call is skipped. The bare `b`
/// keeps a file-backed GROUP BY in the row interpreter, where every `:memory:`
/// GROUP BY runs.
const HAVING_JUMP_DDL: [&str; 6] = [
    "CREATE TABLE h(a, b)",
    "INSERT INTO h VALUES (1, 'x'), (2, 'x'), (2, 'y'), (3, '{\"a\":1}')",
    "CREATE TABLE k(c)",
    "INSERT INTO k VALUES (1), (3)",
    "CREATE TABLE big(a, b)",
    "INSERT INTO big VALUES (1, 9223372036854775807), (1, 1), (2, 5)",
];

const HAVING_JUMP_ROWS: &[&str] = &[
    "SELECT a, count(*) FROM h GROUP BY a HAVING count(*) OR json_extract(b,'$.a')",
    "SELECT a FROM h GROUP BY a HAVING max(a) > 0 OR json_extract(b,'$.a')",
    "SELECT a FROM h GROUP BY a HAVING count(*) = 0 AND json_extract(b,'$.a')",
    "SELECT a FROM h GROUP BY a HAVING NOT (count(*) = 0 AND json_extract(b,'$.a'))",
    "SELECT a FROM h GROUP BY a HAVING NOT (count(*) OR json_extract(b,'$.a'))",
    "SELECT a FROM h GROUP BY a HAVING (count(*) OR json_extract(b,'$.a')) IS TRUE",
    "SELECT a FROM h GROUP BY a HAVING (count(*) = 0 AND json_extract(b,'$.a')) IS NOT TRUE",
    "SELECT a FROM h GROUP BY a HAVING (count(*) = 0 AND json_extract(b,'$.a')) IS FALSE",
    "SELECT a FROM h GROUP BY a HAVING (count(*) OR json_extract(b,'$.a')) IS NOT FALSE",
    "SELECT a FROM h GROUP BY a HAVING a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a FROM h GROUP BY a HAVING a NOT BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a FROM h GROUP BY a HAVING CASE WHEN count(*) OR json_extract(b,'$.a') THEN 1 END",
    "SELECT a FROM h GROUP BY a HAVING a > 1 AND (count(*) = 2 OR json_extract(b,'$.a'))",
    "SELECT a FROM h GROUP BY a HAVING (SELECT json_extract(h.b,'$.a')) OR count(*) >= 1",
    "SELECT a FROM h GROUP BY a HAVING (SELECT json_extract(h.b,'$.a')) AND count(*) = 0",
    "SELECT a FROM h GROUP BY a \
     HAVING NOT ((SELECT json_extract(h.b,'$.a')) OR count(*) >= 1)",
    "SELECT a FROM h GROUP BY a \
     HAVING count(*) BETWEEN 5 AND (SELECT json_extract(h.b,'$.a'))",
    "SELECT a FROM h GROUP BY a HAVING (SELECT json_extract(h.b,'$.a')) IS NULL OR count(*)",
    "SELECT a FROM h GROUP BY a \
     HAVING CASE WHEN count(*) OR (SELECT json_extract(h.b,'$.a')) THEN 1 END",
    "SELECT a FROM h GROUP BY a \
     HAVING CASE WHEN 1 THEN count(*) = 0 AND (SELECT json_extract(h.b,'$.a')) END",
    "SELECT a FROM h GROUP BY a HAVING CASE WHEN (SELECT 0) THEN 1 ELSE count(*) END",
    "SELECT count(*) HAVING count(*) OR json_extract('x','$.a')",
    "SELECT count(*) HAVING (SELECT json_extract('x','$.a')) OR count(*) = 1",
    "SELECT count(*) HAVING NOT (count(*) = 0 AND (SELECT json_extract('x','$.a')))",
    "SELECT count(*) HAVING 0 AND (SELECT json_extract('x','$.a'))",
    "SELECT a FROM big WHERE a = 2 GROUP BY a HAVING count(*) OR sum(b)",
];

/// The left operand does not decide, the call is coded first, or the context
/// is a value (a CASE result, a result column): stock runs the call and
/// raises, and fsqlite raises with stock's message.
const HAVING_JUMP_RAISES: &[&str] = &[
    "SELECT a FROM h GROUP BY a HAVING count(*) = 5 OR json_extract(b,'$.a')",
    "SELECT a, (count(*) OR json_extract(b,'$.a')) FROM h GROUP BY a",
    "SELECT a FROM h GROUP BY a HAVING json_extract(b,'$.a') OR count(*)",
    "SELECT a FROM h GROUP BY a \
     HAVING CASE WHEN count(*) = 5 OR json_extract(b,'$.a') THEN 1 END",
    "SELECT a FROM h GROUP BY a HAVING CASE WHEN 1 THEN count(*) OR json_extract(b,'$.a') END",
    "SELECT a FROM h GROUP BY a HAVING (SELECT json_extract(h.b,'$.a')) OR count(*) = 5",
];

/// An operand the jump skips still steps its aggregates, as stock finalizes
/// every aggregate of the group first: group 1's sum() overflows.
const SKIPPED_AGGREGATE_RAISES: &[&str] = &[
    "SELECT a FROM big GROUP BY a HAVING count(*) OR sum(b)",
    "SELECT a FROM big GROUP BY a HAVING a BETWEEN 5 AND sum(b)",
    "SELECT a FROM big GROUP BY a HAVING (SELECT 1) OR (sum(b) + (SELECT 0))",
    "SELECT a FROM big GROUP BY a HAVING NOT (count(*) = 0 AND sum(b))",
    "SELECT a, CASE WHEN count(*) OR sum(b) THEN 'y' END FROM big GROUP BY a",
];

async fn open_having_jump_pair(
    dir: Option<&std::path::Path>,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = open_simplify_pair(dir).await;
    for s in HAVING_JUMP_DDL {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (f, r)
}

#[test]
fn having_is_a_jump_that_skips_the_deciding_operand_bd_kpelv() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            // Stock's answers, pinned so the comparison cannot pass on two
            // empty results.
            assert_eq!(
                sqlite_rows(&r, HAVING_JUMP_ROWS[0]).expect("stock"),
                [["1", "1"], ["2", "2"], ["3", "1"]],
                "{label}"
            );
            assert_eq!(
                sqlite_rows(&r, HAVING_JUMP_ROWS[12]).expect("stock"),
                [["2"], ["3"]],
                "{label}"
            );
            expect_stock_rows(&f, &r, HAVING_JUMP_ROWS, label).await;
            expect_stock_error(&f, &r, HAVING_JUMP_RAISES, label).await;
            expect_stock_error(&f, &r, SKIPPED_AGGREGATE_RAISES, label).await;
        }
    });
}

/// bd-4me7a: `x IN table` in a GROUP BY's HAVING reads the table, as stock
/// does. It used to read NULL, so no group passed `IN` or `NOT IN`.
const HAVING_IN_TABLE_ROWS: &[&str] = &[
    "SELECT a FROM h GROUP BY a HAVING a IN k",
    "SELECT a FROM h GROUP BY a HAVING a NOT IN k",
    "SELECT a FROM h GROUP BY a HAVING a IN k AND count(*) = 1",
    "SELECT a, b FROM h GROUP BY a HAVING a IN k",
    "SELECT a FROM h GROUP BY a HAVING count(*) = 2 OR a IN k",
    "SELECT a FROM h GROUP BY a HAVING a IN (SELECT c FROM k)",
];

#[test]
fn having_reads_an_in_table_bd_4me7a() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            assert_eq!(
                sqlite_rows(&r, HAVING_IN_TABLE_ROWS[0]).expect("stock"),
                [["1"], ["3"]],
                "{label}"
            );
            assert_eq!(
                sqlite_rows(&r, HAVING_IN_TABLE_ROWS[1]).expect("stock"),
                [["2"]],
                "{label}"
            );
            expect_stock_rows(&f, &r, HAVING_IN_TABLE_ROWS, label).await;
        }
    });
}

/// bd-7r80j: a searched CASE WHEN condition that reads an aggregate, in a
/// grouped result column or ORDER BY term, is a jump too (`iif()` is a CASE),
/// while the CASE result stays a value. (A condition without an aggregate
/// runs in the per-row evaluator: its BETWEEN is bd-lexzp.)
const GROUP_CASE_JUMP_ROWS: &[&str] = &[
    "SELECT a, CASE WHEN count(*) >= 1 OR json_extract(b,'$.a') THEN 'y' END FROM h GROUP BY a",
    "SELECT a, iif(count(*) >= 1 OR json_extract(b,'$.a'), 'y', 'n') FROM h GROUP BY a",
    "SELECT a FROM h GROUP BY a \
     ORDER BY CASE WHEN count(*) >= 1 OR json_extract(b,'$.a') THEN a END",
    "SELECT a, CASE WHEN NOT (count(*) = 0 AND json_extract(b,'$.a')) THEN 'y' END \
     FROM h GROUP BY a",
    "SELECT a, CASE WHEN count(*) BETWEEN 5 AND json_extract(b,'$.a') THEN 'in' ELSE 'out' END \
     FROM h GROUP BY a",
    "SELECT a, CASE WHEN (count(*) OR json_extract(b,'$.a')) IS TRUE THEN 'y' END \
     FROM h GROUP BY a",
];

const GROUP_CASE_JUMP_RAISES: &[&str] = &[
    "SELECT a, CASE WHEN count(*) = 5 OR json_extract(b,'$.a') THEN 'y' END FROM h GROUP BY a",
    "SELECT a, CASE WHEN 1 THEN count(*) OR json_extract(b,'$.a') END FROM h GROUP BY a",
];

#[test]
fn grouped_case_when_condition_is_a_jump_bd_7r80j() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            assert_eq!(
                sqlite_rows(&r, GROUP_CASE_JUMP_ROWS[0]).expect("stock"),
                [["1", "'y'"], ["2", "'y'"], ["3", "'y'"]],
                "{label}"
            );
            expect_stock_rows(&f, &r, GROUP_CASE_JUMP_ROWS, label).await;
            expect_stock_error(&f, &r, GROUP_CASE_JUMP_RAISES, label).await;
        }
    });
}

/// bd-lexzp: a row's condition is a jump as well (WHERE, ON, a searched CASE
/// WHEN condition and `iif()`, an UPDATE / DELETE WHERE), so `x BETWEEN lo
/// AND hi` reaches `hi` only when `x >= lo` does not decide, `NOT` passes the
/// flipped test to its operand, and `e IS [NOT] TRUE / FALSE` passes a test
/// to `e`. `json_extract(b, '$.a')` raises on the malformed 'x' and 'y' rows,
/// so each query returns rows in stock only because the call is skipped.
const ROW_JUMP_ROWS: &[&str] = &[
    "SELECT a FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a FROM h WHERE a NOT BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT count(*) FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a, c FROM h JOIN k ON a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a, c FROM h LEFT JOIN k ON a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a, c FROM h, k WHERE c = 1 AND a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT CASE WHEN a BETWEEN 5 AND json_extract(b,'$.a') THEN 'in' ELSE 'out' END FROM h",
    "SELECT iif(a BETWEEN 5 AND json_extract(b,'$.a'), 'in', 'out') FROM h",
    "SELECT a FROM h ORDER BY CASE WHEN a BETWEEN 5 AND json_extract(b,'$.a') THEN 0 ELSE a END",
    "SELECT a, CASE WHEN a BETWEEN 5 AND json_extract(b,'$.a') THEN 'in' ELSE 'out' END \
     FROM h GROUP BY a",
    "SELECT a FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a') OR a = 1",
    "SELECT a FROM h WHERE NULL BETWEEN 1 AND json_extract(b,'$.a')",
    "SELECT a FROM h WHERE a BETWEEN NULL AND json_extract(b,'$.a')",
    "SELECT a FROM h WHERE EXISTS (SELECT 1 FROM k WHERE c = a) \
     AND a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a FROM (SELECT a, b FROM h) WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    "SELECT a FROM h WHERE NOT (a > 5 AND json_extract(b,'$.a'))",
    "SELECT CASE WHEN NOT (a > 5 AND json_extract(b,'$.a')) THEN 1 ELSE 0 END FROM h",
    "SELECT a FROM h WHERE NOT NOT (a < 5 OR json_extract(b,'$.a'))",
    "SELECT a FROM h WHERE (a > 5 AND json_extract(b,'$.a')) IS NOT TRUE",
    "SELECT a FROM h WHERE (a > 5 AND json_extract(b,'$.a')) IS FALSE",
    "SELECT CASE WHEN (a < 5 OR json_extract(b,'$.a')) IS TRUE THEN 1 ELSE 0 END FROM h",
    "SELECT a FROM h WHERE (a < 5 OR json_extract(b,'$.a')) IS NOT FALSE",
    "SELECT a FROM h WHERE (NULL AND json_extract(b,'$.a')) IS NOT TRUE",
    "SELECT a FROM h WHERE (NULL OR json_extract(b,'$.a')) IS FALSE",
    "SELECT a, c FROM h JOIN k ON NOT (a > 5 AND json_extract(b,'$.a'))",
    "SELECT a, c FROM h JOIN k ON (a < 5 OR json_extract(b,'$.a')) IS TRUE",
    // The jump coder keeps the value semantics of the shapes it now codes.
    "SELECT a FROM h WHERE a NOT BETWEEN 1 AND 2",
    "SELECT a FROM h WHERE b COLLATE nocase BETWEEN 'X' AND 'Y'",
    "SELECT a FROM h WHERE a BETWEEN '1' AND '2'",
    "SELECT a FROM h WHERE NOT ((a, b) BETWEEN (1, 'y') AND (2, 'x'))",
    "SELECT a FROM h WHERE NOT ((a, b) = (SELECT 2, 'y'))",
    "SELECT a FROM h WHERE NOT b",
    "SELECT a FROM h WHERE b IS TRUE",
    "SELECT a FROM h WHERE NOT EXISTS (SELECT 1 FROM k WHERE c = a)",
];

/// The call is reached (`x >= lo` does not decide, the call is the lower
/// bound, or the context is a value): stock raises, and fsqlite raises with
/// stock's message.
const ROW_JUMP_RAISES: &[&str] = &[
    "SELECT a BETWEEN 5 AND json_extract(b,'$.a') FROM h",
    "SELECT a FROM h WHERE a BETWEEN json_extract(b,'$.a') AND 0",
    "SELECT a FROM h WHERE a NOT BETWEEN 0 AND json_extract(b,'$.a')",
    "SELECT a FROM h WHERE NOT (a < 5 AND json_extract(b,'$.a'))",
    "SELECT a FROM h WHERE (a < 5 AND json_extract(b,'$.a')) IS TRUE",
    "SELECT a, c FROM h JOIN k ON a BETWEEN 0 AND json_extract(b,'$.a')",
    "SELECT CASE WHEN a BETWEEN 0 AND json_extract(b,'$.a') THEN 1 END FROM h",
];

/// UPDATE / DELETE WHERE: the same jumps, the same change counts.
const ROW_JUMP_DML: &[&str] = &[
    "UPDATE h SET a = a WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    "DELETE FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    "UPDATE h SET a = a WHERE NOT (a > 5 AND json_extract(b,'$.a'))",
    "UPDATE h SET a = a WHERE (a > 5 AND json_extract(b,'$.a')) IS NOT TRUE",
];

#[test]
fn row_conditions_are_jumps_bd_lexzp() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            assert_eq!(
                sqlite_rows(&r, ROW_JUMP_ROWS[1]).expect("stock"),
                [["1"], ["2"], ["2"], ["3"]],
                "{label}"
            );
            assert_eq!(
                sqlite_rows(&r, ROW_JUMP_ROWS[4]).expect("stock"),
                [["1", "NULL"], ["2", "NULL"], ["2", "NULL"], ["3", "NULL"]],
                "{label}"
            );
            expect_stock_rows(&f, &r, ROW_JUMP_ROWS, label).await;
            expect_stock_error(&f, &r, ROW_JUMP_RAISES, label).await;
            for sql in ROW_JUMP_DML {
                let stock = r
                    .execute(sql, [])
                    .unwrap_or_else(|e| panic!("{label}: stock raised `{sql}`: {e}"));
                let frank = f
                    .execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("{label}: fsqlite raised `{sql}`: {e}"));
                assert_eq!(frank, stock, "{label}: changes of `{sql}`");
            }
        }
    });
}

/// bd-1bque: `(query, bound integers)`: SQLite numbers each `?` and named
/// placeholder as it parses, so an operand that `sqlite3ExprSimplifiedAndOr`
/// drops, or a jump skips, keeps its number, and every later `?` reads the
/// value bound at its position.
const PLACEHOLDER_DROPS: &[(&str, &[i64])] = &[
    ("SELECT (? OR 1), ?", &[5, 7]),
    ("SELECT (? AND 0), ?", &[5, 7]),
    ("SELECT (? OR 1), ? FROM h", &[5, 7]),
    ("SELECT (?5 OR 1), ?", &[1, 2, 3, 4, 5, 6]),
    ("SELECT (:a AND 0), ?, :a", &[5, 7]),
    (
        "SELECT a FROM h WHERE NULL AND (SELECT ?) OR a = ?",
        &[1, 2],
    ),
    // No operand drops here: numbering first changes nothing.
    ("SELECT (? OR a = 1), ? FROM h", &[0, 7]),
    ("SELECT a FROM h WHERE (? AND 0) OR a = ?", &[1, 2]),
    (
        "SELECT a FROM h WHERE a = ? OR (? AND 0) OR a = ?",
        &[1, 9, 3],
    ),
    ("SELECT CASE WHEN ? OR 1 THEN ? END", &[0, 8]),
    (
        "SELECT CASE WHEN a = 1 OR (? AND 0) THEN ? ELSE ? END FROM h",
        &[1, 10, 20],
    ),
    (
        "SELECT a FROM h GROUP BY a HAVING (? AND 0) OR a = ?",
        &[1, 2],
    ),
    ("SELECT a FROM h WHERE NOT ((? AND 0) OR a = ?)", &[1, 2]),
    (
        "SELECT a FROM h WHERE a BETWEEN ? AND ? AND a <> ?",
        &[1, 2, 1],
    ),
    (
        "SELECT a, c FROM h JOIN k ON (? AND 0) OR a = c + ?",
        &[1, 0],
    ),
];

/// The same through DML, applied in order to both connections: a `?` read
/// with a shifted number changes which rows match.
const PLACEHOLDER_DROP_DML: &[(&str, &[i64])] = &[
    ("UPDATE h SET b = ? WHERE (? AND 0) OR a = ?", &[7, 1, 2]),
    (
        "UPDATE h SET b = ? WHERE (? OR 1) AND a BETWEEN ? AND ?",
        &[8, 0, 2, 2],
    ),
    (
        "INSERT INTO k SELECT ? WHERE (? AND 0) OR ? = 1",
        &[5, 9, 1],
    ),
    ("DELETE FROM h WHERE (? AND 0) OR a = ?", &[1, 3]),
    ("UPDATE h SET b = (? OR 1), a = ? WHERE a = 2", &[0, 5]),
];

fn sqlite_rows_with_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[i64],
) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_error_message)?;
    let n = stmt.column_count();
    stmt.query_map(rusqlite::params_from_iter(params), |row| {
        (0..n)
            .map(|i| {
                let v: rusqlite::types::Value = row.get(i)?;
                Ok(match v {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(x) => x.to_string(),
                    rusqlite::types::Value::Real(f) => format!("{f}"),
                    rusqlite::types::Value::Text(s) => format!("'{s}'"),
                    rusqlite::types::Value::Blob(b) => format!(
                        "X'{}'",
                        b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                    ),
                })
            })
            .collect()
    })
    .map_err(stock_error_message)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_error_message)
}

#[test]
fn dropped_operand_keeps_placeholder_numbers_bd_1bque() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            assert_eq!(
                sqlite_rows_with_params(&r, PLACEHOLDER_DROPS[0].0, PLACEHOLDER_DROPS[0].1)
                    .expect("stock"),
                [["1", "7"]],
                "{label}"
            );
            let mut mismatches = Vec::new();
            for &(sql, ints) in PLACEHOLDER_DROPS {
                let stock = sqlite_rows_with_params(&r, sql, ints)
                    .unwrap_or_else(|e| panic!("{label}: stock raised `{sql}`: {e}"));
                let params: Vec<SqliteValue> =
                    ints.iter().copied().map(SqliteValue::Integer).collect();
                let render = |rows: Vec<fsqlite::Row>| -> Vec<Vec<String>> {
                    rows.iter()
                        .map(|row| row.values().iter().map(render_frank).collect())
                        .collect()
                };
                let direct = f.query_with_params(sql, &params).await.map(render);
                let prepared = match f.prepare(sql).await {
                    Ok(stmt) => stmt.query_with_params(&params).await.map(render),
                    Err(e) => Err(e),
                };
                for (mode, outcome) in [("direct", direct), ("prepared", prepared)] {
                    match outcome {
                        Ok(rows) if rows == stock => {}
                        outcome => mismatches.push(format!(
                            "{mode} {sql} {ints:?}\n  frank: {outcome:?}\n  csql:  {stock:?}"
                        )),
                    }
                }
            }
            for &(sql, ints) in PLACEHOLDER_DROP_DML {
                let stock = r
                    .execute(sql, rusqlite::params_from_iter(ints))
                    .unwrap_or_else(|e| panic!("{label}: stock raised `{sql}`: {e}"));
                let params: Vec<SqliteValue> =
                    ints.iter().copied().map(SqliteValue::Integer).collect();
                let frank = f.execute_with_params(sql, &params).await;
                if frank.as_ref().ok() != Some(&stock) {
                    mismatches.push(format!(
                        "{sql} {ints:?}\n  frank: {frank:?}\n  csql:  {stock} change(s)"
                    ));
                }
            }
            for table in [
                "SELECT a, b FROM h ORDER BY rowid",
                "SELECT c FROM k ORDER BY rowid",
            ] {
                let stock = sqlite_rows(&r, table).expect("stock");
                let frank = frank_rows(&f, table).await;
                if frank.as_ref() != Ok(&stock) {
                    mismatches.push(format!(
                        "after DML: {table}\n  frank: {frank:?}\n  csql:  {stock:?}"
                    ));
                }
            }
            assert!(
                mismatches.is_empty(),
                "{label}: {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}

/// bd-lexzp: the other conditions SQLite codes with its jump coder: an
/// aggregate's FILTER, a FROM-less or column-free WHERE, INSERT ... SELECT,
/// UPDATE ... FROM, a CHECK constraint, a partial index's predicate, an
/// UPSERT's DO UPDATE WHERE, a trigger's WHEN, and the WHERE of index,
/// DISTINCT, rowid and correlated scans. `(statements, query)`: on a fresh
/// pair the statements run (stock accepts each), then the query's rows must
/// be stock's.
const CONDITION_SITE_SCRIPTS: &[(&[&str], &str)] = &[
    (
        &[],
        "SELECT count(*) FILTER (WHERE a BETWEEN 5 AND json_extract(b,'$.a')) FROM h",
    ),
    (
        &[],
        "SELECT sum(a) FILTER (WHERE NOT (a > 5 AND json_extract(b,'$.a'))) FROM h",
    ),
    (
        &[],
        "SELECT count(*) FILTER (WHERE a > 5 AND json_extract(b,'$.a')) FROM h",
    ),
    (
        &[],
        "SELECT 1 WHERE 5 BETWEEN 6 AND json_extract('x','$.a')",
    ),
    (
        &[],
        "SELECT count(*) FROM h WHERE 5 BETWEEN 6 AND json_extract('x','$.a')",
    ),
    (
        &[],
        "SELECT a FROM h WHERE 5 BETWEEN 6 AND json_extract('x','$.a') AND a > 0",
    ),
    (
        &[
            "CREATE TABLE tv(v)",
            "INSERT INTO tv SELECT a FROM h \
             WHERE a BETWEEN 5 AND json_extract(b,'$.a') OR a = 1",
        ],
        "SELECT v FROM tv",
    ),
    (
        &[
            "CREATE TABLE tv(v)",
            "INSERT INTO tv SELECT 7 WHERE 5 BETWEEN 6 AND json_extract('x','$.a')",
        ],
        "SELECT count(*) FROM tv",
    ),
    (
        &[
            "CREATE TABLE wr(c PRIMARY KEY, d) WITHOUT ROWID",
            "INSERT INTO wr SELECT a, b FROM h \
             WHERE a = 1 AND NOT (a > 5 AND json_extract(b,'$.a'))",
        ],
        "SELECT c, d FROM wr",
    ),
    (
        &["UPDATE h SET a = a + 10 FROM k \
           WHERE h.a = k.c AND NOT (h.a > 5 AND json_extract(h.b,'$.a'))"],
        "SELECT a FROM h ORDER BY a",
    ),
    (
        &[
            "CREATE TABLE ck(a, b, CHECK (NOT (a > 5 AND json_extract(b,'$.a'))))",
            "INSERT INTO ck VALUES (1, 'x')",
        ],
        "SELECT a, b FROM ck",
    ),
    (
        &[
            "CREATE TABLE ck(a, b, CHECK (a < 5 OR json_extract(b,'$.a')))",
            "INSERT INTO ck VALUES (1, 'x')",
        ],
        "SELECT a, b FROM ck",
    ),
    (
        &[
            "CREATE TABLE ck(a, b, CHECK (a BETWEEN 5 AND json_extract(b,'$.a') OR a = 1))",
            "INSERT INTO ck VALUES (1, 'x')",
        ],
        "SELECT a, b FROM ck",
    ),
    (
        &[
            "CREATE INDEX hp ON h(a) WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
            "INSERT INTO h VALUES (4, 'z')",
        ],
        "SELECT a FROM h ORDER BY a",
    ),
    (
        &[
            "CREATE TABLE up(c UNIQUE, d)",
            "INSERT INTO up VALUES (1, 'x'), (3, 'y')",
            "INSERT INTO up VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE c < 5 OR json_extract(d,'$.a')",
        ],
        "SELECT c, d FROM up ORDER BY c",
    ),
    (
        &[
            "CREATE TABLE up(c UNIQUE, d)",
            "INSERT INTO up VALUES (1, 'x'), (3, 'y')",
            "INSERT INTO up VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE c > 5 AND json_extract(d,'$.a')",
        ],
        "SELECT c, d FROM up ORDER BY c",
    ),
    (
        &[
            "CREATE TABLE up(c UNIQUE, d)",
            "INSERT INTO up VALUES (1, 'x'), (3, 'y')",
            "INSERT INTO up VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE NOT (c < 5 AND excluded.c > 5 AND json_extract(excluded.d,'$.a'))",
        ],
        "SELECT c, d FROM up ORDER BY c",
    ),
    (
        &[
            "CREATE TABLE up(c UNIQUE, d)",
            "INSERT INTO up VALUES (1, 'x'), (3, 'y')",
            "INSERT INTO up VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE c BETWEEN 5 AND json_extract(d,'$.a')",
        ],
        "SELECT c, d FROM up ORDER BY c",
    ),
    (
        &[
            "CREATE TABLE wr(c PRIMARY KEY, d) WITHOUT ROWID",
            "INSERT INTO wr VALUES (1, 'x')",
            "INSERT INTO wr VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE c < 5 OR json_extract(d,'$.a')",
        ],
        "SELECT c, d FROM wr",
    ),
    (
        &[
            "CREATE TABLE wr(c PRIMARY KEY, d) WITHOUT ROWID",
            "INSERT INTO wr VALUES (1, 'x')",
            "INSERT INTO wr VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
             WHERE c BETWEEN 5 AND json_extract(d,'$.a')",
        ],
        "SELECT c, d FROM wr",
    ),
    (
        &[
            "CREATE TABLE lg(v)",
            "CREATE TRIGGER tr AFTER INSERT ON h \
             WHEN NEW.a BETWEEN 5 AND json_extract(NEW.b,'$.a') \
             BEGIN INSERT INTO lg VALUES (NEW.a); END",
            "INSERT INTO h VALUES (1, 'z')",
        ],
        "SELECT count(*) FROM lg",
    ),
    (
        &["CREATE INDEX hab ON h(a, b)"],
        "SELECT a FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    ),
    (
        &["CREATE INDEX hab ON h(a, b)"],
        "SELECT a, b FROM h WHERE NOT (a > 5 AND json_extract(b,'$.a'))",
    ),
    (
        &["CREATE INDEX hab ON h(a, b)"],
        "SELECT count(*) FROM h WHERE b BETWEEN 'z' AND json_extract(b,'$.a')",
    ),
    (
        &["CREATE INDEX hab ON h(a, b)"],
        "SELECT DISTINCT a FROM h WHERE a BETWEEN 5 AND json_extract(b,'$.a')",
    ),
    (
        &[],
        "SELECT a FROM h WHERE a IN (1, 2) AND a BETWEEN 5 AND json_extract(b,'$.a')",
    ),
    (
        &[],
        "SELECT a FROM h WHERE rowid = 1 AND a BETWEEN 5 AND json_extract(b,'$.a')",
    ),
    (
        &[],
        "SELECT a FROM h WHERE rowid BETWEEN 1 AND 2 AND NOT (a > 5 AND json_extract(b,'$.a'))",
    ),
    (
        &[],
        "SELECT h.a, (SELECT count(*) FROM k \
         WHERE k.c = h.a AND h.a BETWEEN 5 AND json_extract(h.b,'$.a')) FROM h",
    ),
    (
        &[],
        "SELECT a FROM h WHERE EXISTS (SELECT 1 FROM k \
         WHERE k.c = h.a AND NOT (h.a > 5 AND json_extract(h.b,'$.a')))",
    ),
    // The jump keeps the comparison's collation, affinity and NULL rules.
    (
        &[],
        "SELECT count(*) FILTER (WHERE b COLLATE nocase BETWEEN 'X' AND 'Y') FROM h",
    ),
    (
        &[],
        "SELECT count(*) FILTER (WHERE a BETWEEN '1' AND '2') FROM h",
    ),
    (&[], "SELECT count(*) FILTER (WHERE NOT (a = NULL)) FROM h"),
    (
        &[
            "CREATE TABLE ck(a TEXT, CHECK (a BETWEEN 1 AND 5))",
            "INSERT INTO ck VALUES ('3')",
        ],
        "SELECT a, typeof(a) FROM ck",
    ),
    (
        &[
            "CREATE TABLE ck(a, CHECK (NOT (a > 5)))",
            "INSERT INTO ck VALUES (NULL)",
        ],
        "SELECT count(*) FROM ck",
    ),
    (
        &["CREATE INDEX hab ON h(b COLLATE nocase, a)"],
        "SELECT a FROM h WHERE b BETWEEN 'X' AND 'Y'",
    ),
];

/// The call is reached, so the last statement raises, in stock and in fsqlite
/// with stock's message: `(statements, raising statement)`.
const CONDITION_SITE_RAISES: &[(&[&str], &str)] = &[
    (
        &["CREATE TABLE ck(a, b, CHECK (a < 5 AND json_extract(b,'$.a')))"],
        "INSERT INTO ck VALUES (1, 'x')",
    ),
    (
        &["CREATE TABLE ck(a, CHECK (a BETWEEN 0 AND json_extract('x','$.a')))"],
        "INSERT INTO ck VALUES (1)",
    ),
    (
        &[
            "CREATE TABLE up(c UNIQUE, d)",
            "INSERT INTO up VALUES (1, 'x')",
        ],
        "INSERT INTO up VALUES (1, 'n') ON CONFLICT(c) DO UPDATE SET d = 'z' \
         WHERE c < 5 AND json_extract(d,'$.a')",
    ),
    (
        &[],
        "SELECT count(*) FILTER (WHERE a BETWEEN 0 AND json_extract(b,'$.a')) FROM h",
    ),
    (
        &["CREATE INDEX hab ON h(a, b)"],
        "SELECT a FROM h WHERE a BETWEEN 0 AND json_extract(b,'$.a')",
    ),
    (
        &[],
        "CREATE INDEX hp ON h(a) WHERE a BETWEEN 0 AND json_extract(b,'$.a')",
    ),
];

#[test]
fn condition_sites_are_jumps_bd_lexzp() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let mut mismatches = Vec::new();
            for &(statements, query) in CONDITION_SITE_SCRIPTS {
                let dir = tempfile::tempdir().expect("tempdir");
                let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
                let mut frank_error = None;
                for s in statements {
                    r.execute_batch(s)
                        .unwrap_or_else(|e| panic!("{label}: stock raised `{s}`: {e}"));
                    if frank_error.is_none()
                        && let Err(e) = f.execute(s).await
                    {
                        frank_error = Some(format!("`{s}`: {e}"));
                    }
                }
                let stock = sqlite_rows(&r, query)
                    .unwrap_or_else(|e| panic!("{label}: stock raised `{query}`: {e}"));
                let frank = match frank_error {
                    Some(e) => Err(e),
                    None => frank_rows(&f, query).await,
                };
                if frank.as_ref() != Ok(&stock) {
                    mismatches.push(format!(
                        "{statements:?} {query}\n  frank: {frank:?}\n  csql:  {stock:?}"
                    ));
                }
            }
            for &(statements, raising) in CONDITION_SITE_RAISES {
                let dir = tempfile::tempdir().expect("tempdir");
                let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
                for s in statements {
                    r.execute_batch(s)
                        .unwrap_or_else(|e| panic!("{label}: stock raised `{s}`: {e}"));
                    f.execute(s)
                        .await
                        .unwrap_or_else(|e| panic!("{label}: fsqlite raised `{s}`: {e}"));
                }
                let stock = match r.execute_batch(raising) {
                    Err(e) => stock_error_message(e),
                    Ok(()) => panic!("{label}: stock must raise `{raising}`"),
                };
                match f.execute(raising).await {
                    Err(e) if e.to_string().contains(&stock) => {}
                    outcome => mismatches.push(format!(
                        "{statements:?} {raising}\n  frank: {outcome:?}\n  csql:  ERROR({stock})"
                    )),
                }
            }
            assert!(
                mismatches.is_empty(),
                "{label}: {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}

/// Counts its calls and returns its argument.
struct LexzpCalls(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl fsqlite_func::ScalarFunction for LexzpCalls {
    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(args[0].clone())
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "lexzp_calls"
    }
}

/// `(query, calls)`: stock codes the `x` of a BETWEEN once per row
/// (exprCodeBetween) and reaches `hi` only on the rows where `x >= lo` does
/// not decide, so `lexzp_calls` runs `calls` times over the four rows of `h`
/// (in the third query, on the three rows with `a >= 2`). A BETWEEN rewritten
/// as `x >= lo AND x <= hi` over two copies of `x` calls it more often.
const COUNTED_BETWEEN: &[(&str, usize)] = &[
    ("SELECT a FROM h WHERE lexzp_calls(a) BETWEEN 1 AND 2", 4),
    ("SELECT a FROM h WHERE a BETWEEN 5 AND lexzp_calls(a)", 0),
    (
        "SELECT a FROM h WHERE a NOT BETWEEN 2 AND lexzp_calls(a)",
        3,
    ),
    (
        "SELECT CASE WHEN lexzp_calls(a) BETWEEN 2 AND 3 THEN 'in' ELSE 'out' END FROM h",
        4,
    ),
    (
        "SELECT iif(a BETWEEN 2 AND lexzp_calls(a), 'in', 'out') FROM h",
        3,
    ),
];

#[test]
fn between_codes_x_once_and_reaches_hi_only_when_needed_bd_lexzp() {
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let label = if file_backed { "file" } else { ":memory:" };
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = open_having_jump_pair(file_backed.then(|| dir.path())).await;
            let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            f.register_nondeterministic_scalar_function(LexzpCalls(std::sync::Arc::clone(&calls)));
            for &(sql, stock_calls) in COUNTED_BETWEEN {
                let stock = sqlite_rows(&r, &sql.replace("lexzp_calls(a)", "a"))
                    .unwrap_or_else(|e| panic!("{label}: stock raised `{sql}`: {e}"));
                calls.store(0, std::sync::atomic::Ordering::Relaxed);
                let frank = frank_rows(&f, sql)
                    .await
                    .unwrap_or_else(|e| panic!("{label}: fsqlite raised `{sql}`: {e}"));
                assert_eq!(frank, stock, "{label}: rows of `{sql}`");
                assert_eq!(
                    calls.load(std::sync::atomic::Ordering::Relaxed),
                    stock_calls,
                    "{label}: calls of `{sql}`"
                );
            }
        }
    });
}
