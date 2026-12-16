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
/// false floating-point or text value. A subquery operand has different rules.
#[test]
fn and_or_fold_does_not_over_fold_value_context() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup_mem().await;
        // Only the *integer literal 0* AND-absorbs. Every other AND operand stays
        // eager and the erroring operand IS reached, so each must ERROR in both
        // engines (`check` treats both-error as parity; a spurious fold surfaces as
        // an Ok-vs-Err mismatch). Use json_extract('bare','$.a') — it raises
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
/// missing fold surfaces as an Ok-vs-Err mismatch, not a false pass.
///
/// NB residual (tracked on bd-lryih): the pure-*scalar* FROM-less form
/// `SELECT CASE WHEN 1 OR json_extract('bare','$.a') THEN 1 ELSE 0 END` routes
/// through `compile_expression_select` (fsqlite-vdbe expression compiler), whose
/// CASE-WHEN codegen is still eager — not closed here.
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
