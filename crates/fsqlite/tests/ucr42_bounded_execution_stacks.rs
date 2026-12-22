//! FrankenOS UCR-42 (`Dicklesworthstone/frankensqlite#547`, bead `bd-fos-ucr-42-lwg`):
//! Reproducible public-interface qualification suite proving bounded execution
//! stacks across both the `fsqlite` facade (`Connection` + `blocking::Connection`)
//! and `fsqlite_core::connection::Connection` without `stacker` or `psm`.
//!
//! Replay command:
//! ```text
//! cargo test --locked --offline -p fsqlite --test ucr42_bounded_execution_stacks -- --nocapture
//! ```
#![cfg(all(feature = "native", not(target_arch = "wasm32")))]

use std::fmt::Write as _;
use std::sync::atomic::{AtomicUsize, Ordering};

use fsqlite::{Connection as FacadeConnection, FrankenError, SqliteValue};
use fsqlite_core::connection::Connection as CoreConnection;
use fsqlite_types::cx::{CancelReason, LocalCancelRelay};
use sha2::{Digest as _, Sha256};

const BOUNDED_STACK_BYTES: usize = 2 * 1024 * 1024;
const SMALL_SWEEP_STACK_BYTES: usize = 768 * 1024;
const VIEW_NESTING_LIMIT: usize = 999;
const EXPR_NESTING_LIMIT: usize = 1000;

fn run_on_bounded_stack<F, R>(name: &str, stack_bytes: usize, f: F) -> R
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    std::thread::Builder::new()
        .name(name.to_owned())
        .stack_size(stack_bytes)
        .spawn(f)
        .expect("spawn bounded-stack worker thread")
        .join()
        .unwrap_or_else(|payload| std::panic::resume_unwind(payload))
}

fn nested_scalar_subquery(depth: usize, inner: &str) -> String {
    let mut sql = String::with_capacity(depth * 10 + inner.len() + 16);
    sql.push_str("SELECT ");
    for _ in 0..depth {
        sql.push_str("(SELECT ");
    }
    sql.push_str(inner);
    for _ in 0..depth {
        sql.push(')');
    }
    sql
}

fn nested_counting_subquery(depth: usize) -> String {
    let mut sql = String::with_capacity(depth * 14 + 24);
    sql.push_str("SELECT ");
    for _ in 0..depth {
        sql.push_str("1 + (SELECT ");
    }
    sql.push('0');
    for _ in 0..depth {
        sql.push(')');
    }
    sql
}

fn nested_in_subquery(depth: usize, leaf: &str) -> String {
    let mut sql = String::with_capacity(depth * 10 + leaf.len() + 24);
    sql.push_str("SELECT ");
    sql.push_str(leaf);
    sql.push_str(" IN ");
    for _ in 0..depth {
        sql.push_str("(SELECT ");
    }
    sql.push_str(leaf);
    for _ in 0..depth {
        sql.push(')');
    }
    sql
}

fn nested_exists_subquery(depth: usize) -> String {
    let mut sql = String::with_capacity(depth * 17 + 16);
    sql.push_str("SELECT ");
    for _ in 0..depth {
        sql.push_str("EXISTS (SELECT ");
    }
    sql.push('1');
    for _ in 0..depth {
        sql.push(')');
    }
    sql
}

fn nested_add_expr(depth: usize) -> String {
    // `depth` nested parenthesized additions: depth 1 = `(1+1)`,
    // depth N = `(1+(1+...))`.
    let mut sql = String::with_capacity(depth * 4 + 16);
    sql.push_str("SELECT ");
    for _ in 0..depth {
        sql.push_str("(1+");
    }
    sql.push('0');
    for _ in 0..depth {
        sql.push(')');
    }
    sql
}

fn flat_cte_chain_sql(count: usize) -> String {
    let mut sql = String::with_capacity(count * 36 + 64);
    sql.push_str("WITH c0(x) AS (SELECT 1)");
    for i in 1..count {
        let _ = write!(sql, ", c{i}(x) AS (SELECT x FROM c{})", i - 1);
    }
    let _ = write!(sql, " SELECT x FROM c{}", count - 1);
    sql
}

fn oracle_rows(oracle: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut stmt = oracle.prepare(sql).expect("oracle prepare");
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        (0..cols)
            .map(|idx| {
                Ok(match row.get_ref(idx)? {
                    rusqlite::types::ValueRef::Null => SqliteValue::Null,
                    rusqlite::types::ValueRef::Integer(v) => SqliteValue::Integer(v),
                    rusqlite::types::ValueRef::Real(v) => SqliteValue::Float(v),
                    rusqlite::types::ValueRef::Text(bytes) => {
                        SqliteValue::Text(String::from_utf8_lossy(bytes).into_owned().into())
                    }
                    rusqlite::types::ValueRef::Blob(bytes) => SqliteValue::Blob(bytes.into()),
                })
            })
            .collect::<rusqlite::Result<Vec<_>>>()
    })
    .expect("oracle query")
    .collect::<rusqlite::Result<Vec<_>>>()
    .expect("oracle rows")
}

fn compiled_feature_set() -> String {
    let mut features = Vec::new();
    if cfg!(feature = "native") {
        features.push("native");
    }
    if cfg!(feature = "linux-asupersync-uring") {
        features.push("linux-asupersync-uring");
    }
    if cfg!(feature = "json") {
        features.push("json");
    }
    if cfg!(feature = "fts5") {
        features.push("fts5");
    }
    if cfg!(feature = "rtree") {
        features.push("rtree");
    }
    if cfg!(feature = "icu") {
        features.push("icu");
    }
    if cfg!(feature = "misc") {
        features.push("misc");
    }
    if cfg!(feature = "async-api") {
        features.push("async-api");
    }
    features.join(",")
}

struct CheckReceipt {
    name: &'static str,
    expected: String,
    observed: String,
    passed: bool,
}

struct QualificationReport {
    fixture_hasher: Sha256,
    checks: Vec<CheckReceipt>,
    unrun: usize,
}

impl QualificationReport {
    fn new() -> Self {
        Self {
            fixture_hasher: Sha256::new(),
            checks: Vec::new(),
            unrun: 0,
        }
    }

    fn absorb_fixture(&mut self, sql: &str) {
        self.fixture_hasher.update(sql.as_bytes());
        self.fixture_hasher.update(b"\n");
    }

    fn record(&mut self, name: &'static str, expected: String, observed: String, passed: bool) {
        self.checks.push(CheckReceipt {
            name,
            expected,
            observed,
            passed,
        });
    }

    fn emit_and_assert(self) {
        let digest = self.fixture_hasher.finalize();
        let mut hex = String::with_capacity(digest.len() * 2);
        for byte in digest {
            let _ = write!(hex, "{byte:02x}");
        }
        let passed = self.checks.iter().filter(|c| c.passed).count();
        let failed = self.checks.iter().filter(|c| !c.passed).count();
        let revision = option_env!("CARGO_PKG_VERSION").unwrap_or("unknown");
        println!("=== UCR-42 Bounded Execution Stacks Qualification Receipt ===");
        println!("crate_version: {revision}");
        println!(
            "target: {}-{}",
            std::env::consts::ARCH,
            std::env::consts::OS
        );
        println!("feature_set: {}", compiled_feature_set());
        println!("sqlite_oracle_version: {}", rusqlite::version());
        println!(
            "command: cargo test --locked --offline -p fsqlite --test ucr42_bounded_execution_stacks -- --nocapture"
        );
        println!("fixture_sha256: {hex}");
        for check in &self.checks {
            let status = if check.passed { "PASS" } else { "FAIL" };
            println!(
                "[{status}] {} | expected={} | observed={}",
                check.name, check.expected, check.observed
            );
        }
        println!(
            "summary: passed={passed} failed={failed} unrun={}",
            self.unrun
        );
        assert_eq!(
            failed, 0,
            "UCR-42 qualification had {failed} failed check(s)"
        );
    }
}

/// Nondeterministic scalar function that fires cooperative cancellation on the
/// N-th invocation inside a deeply nested scalar subquery or recursive CTE.
struct CancelAfterCalls {
    relay: LocalCancelRelay,
    trigger_at: usize,
    calls: AtomicUsize,
}

impl fsqlite_func::ScalarFunction for CancelAfterCalls {
    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        let count = self.calls.fetch_add(1, Ordering::Relaxed) + 1;
        if count == self.trigger_at {
            let _ = self.relay.cancel_local(CancelReason::UserInterrupt);
        }
        Ok(args.first().cloned().unwrap_or(SqliteValue::Integer(1)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "ucr42_cancel_after"
    }

    fn is_deterministic(&self) -> bool {
        false
    }
}

#[test]
fn ucr42_facade_and_core_bounded_nesting_limits_and_recovery() {
    run_on_bounded_stack("ucr42-main-2mib", BOUNDED_STACK_BYTES, || {
        asupersync::test_utils::run_test(|| async {
            let mut report = QualificationReport::new();
            let oracle = rusqlite::Connection::open_in_memory().expect("open stock SQLite oracle");
            let facade = FacadeConnection::open(":memory:")
                .await
                .expect("open facade connection");
            let core = CoreConnection::open(":memory:")
                .await
                .expect("open core connection");

            // 1. Shallow scalar/counting/IN/EXISTS parity vs stock SQLite 3.54.1
            // on both facade and core (direct + prepared).
            let shallow_cases = [
                ("scalar_depth_20", nested_scalar_subquery(20, "7")),
                ("scalar_depth_40", nested_scalar_subquery(40, "7")),
                ("counting_depth_20", nested_counting_subquery(20)),
                ("in_subquery_depth_20", nested_in_subquery(20, "7")),
                ("exists_depth_20", nested_exists_subquery(20)),
            ];
            for (label, sql) in &shallow_cases {
                report.absorb_fixture(sql);
                let expected = oracle_rows(&oracle, sql);
                let f_direct: Vec<Vec<SqliteValue>> = facade
                    .query(sql)
                    .await
                    .expect("facade direct")
                    .into_iter()
                    .map(|r| r.values().to_vec())
                    .collect();
                let f_prep_stmt = facade.prepare(sql).await.expect("facade prepare");
                let f_prep: Vec<Vec<SqliteValue>> = f_prep_stmt
                    .query()
                    .await
                    .expect("facade prepared query")
                    .into_iter()
                    .map(|r| r.values().to_vec())
                    .collect();
                let c_direct: Vec<Vec<SqliteValue>> = core
                    .query(sql)
                    .await
                    .expect("core direct")
                    .into_iter()
                    .map(|r| r.values().to_vec())
                    .collect();
                let ok = f_direct == expected && f_prep == expected && c_direct == expected;
                report.record(
                    label,
                    format!("{expected:?}"),
                    format!("facade={f_direct:?}, prep={f_prep:?}, core={c_direct:?}"),
                    ok,
                );
            }

            // 2. Deep scalar subqueries: just below (998), at (999), and above (1000)
            // the parser expression-depth limit, on both facade and core.
            for (label, depth) in [
                ("scalar_below_limit_998", EXPR_NESTING_LIMIT - 2),
                ("scalar_at_limit_999", EXPR_NESTING_LIMIT - 1),
            ] {
                let sql = nested_scalar_subquery(depth, "7");
                report.absorb_fixture(&sql);
                let f_val = facade
                    .query_row(&sql)
                    .await
                    .expect("facade deep scalar")
                    .values()
                    .to_vec();
                let f_prep_val = facade
                    .prepare(&sql)
                    .await
                    .expect("facade prepare deep scalar")
                    .query_row()
                    .await
                    .expect("facade prepared deep scalar")
                    .values()
                    .to_vec();
                let c_val = core
                    .query_row(&sql)
                    .await
                    .expect("core deep scalar")
                    .values()
                    .to_vec();
                let expected = vec![SqliteValue::Integer(7)];
                let ok = f_val == expected && f_prep_val == expected && c_val == expected;
                report.record(
                    label,
                    format!("{expected:?}"),
                    format!("facade={f_val:?}, prep={f_prep_val:?}, core={c_val:?}"),
                    ok,
                );
            }
            {
                let sql = nested_scalar_subquery(EXPR_NESTING_LIMIT, "7");
                report.absorb_fixture(&sql);
                let f_err = facade
                    .query(&sql)
                    .await
                    .expect_err("facade must refuse depth 1000");
                let c_err = core
                    .query(&sql)
                    .await
                    .expect_err("core must refuse depth 1000");
                let ok = matches!(
                    f_err,
                    FrankenError::ExpressionTooDeep {
                        max: EXPR_NESTING_LIMIT
                    }
                ) && matches!(
                    c_err,
                    FrankenError::ExpressionTooDeep {
                        max: EXPR_NESTING_LIMIT
                    }
                );
                // Immediately resume with a simple query on both connections.
                let f_after = facade
                    .query_row("SELECT 41 + 1")
                    .await
                    .expect("facade recover");
                let c_after = core.query_row("SELECT 41 + 1").await.expect("core recover");
                let recovered = f_after.values() == [SqliteValue::Integer(42)]
                    && c_after.values() == [SqliteValue::Integer(42)];
                report.record(
                    "scalar_above_limit_1000_and_recovery",
                    "ExpressionTooDeep(max 1000) + post-error SELECT 41+1 = 42".to_owned(),
                    format!("facade={f_err:?}, core={c_err:?}, recovered={recovered}"),
                    ok && recovered,
                );
            }

            // 3. Deep counting (400), IN-subquery (400), EXISTS (400), and deep arithmetic expr
            // below/at/above limit.
            {
                let sql = nested_counting_subquery(400);
                report.absorb_fixture(&sql);
                let val = facade
                    .query_row(&sql)
                    .await
                    .expect("counting 400")
                    .values()
                    .to_vec();
                report.record(
                    "counting_subquery_depth_400",
                    "[Integer(400)]".to_owned(),
                    format!("{val:?}"),
                    val == [SqliteValue::Integer(400)],
                );
            }
            {
                let sql = nested_in_subquery(400, "7");
                report.absorb_fixture(&sql);
                let val = facade
                    .query_row(&sql)
                    .await
                    .expect("in-subquery 400")
                    .values()
                    .to_vec();
                report.record(
                    "in_subquery_depth_400",
                    "[Integer(1)]".to_owned(),
                    format!("{val:?}"),
                    val == [SqliteValue::Integer(1)],
                );
            }
            {
                let sql = nested_exists_subquery(400);
                report.absorb_fixture(&sql);
                let val = facade
                    .query_row(&sql)
                    .await
                    .expect("exists 400")
                    .values()
                    .to_vec();
                report.record(
                    "exists_subquery_depth_400",
                    "[Integer(1)]".to_owned(),
                    format!("{val:?}"),
                    val == [SqliteValue::Integer(1)],
                );
            }
            {
                let sql_ok = nested_add_expr(998);
                let sql_over = nested_add_expr(1000);
                report.absorb_fixture(&sql_ok);
                report.absorb_fixture(&sql_over);
                let ok_val = facade
                    .query_row(&sql_ok)
                    .await
                    .expect("expr depth 998")
                    .values()
                    .to_vec();
                let over_err = facade
                    .query(&sql_over)
                    .await
                    .expect_err("expr depth 1000 must fail");
                let stock_over = oracle.prepare(&sql_over).is_err();
                let recovered = facade
                    .query_row("SELECT 99")
                    .await
                    .expect("recover after expr overflow")
                    .values()
                    == [SqliteValue::Integer(99)];
                report.record(
                    "expr_depth_below_and_above_1000",
                    "depth 998 -> 998; depth 1000 -> ExpressionTooDeep (stock also refuses)"
                        .to_owned(),
                    format!(
                        "val={ok_val:?}, err={over_err:?}, stock_refused={stock_over}, recovered={recovered}"
                    ),
                    ok_val == [SqliteValue::Integer(998)]
                        && matches!(
                            over_err,
                            FrankenError::ExpressionTooDeep {
                                max: EXPR_NESTING_LIMIT
                            }
                        )
                        && stock_over
                        && recovered,
                );
            }

            // 4. Flat CTE chains: just below (998), at (999), and above (1000)
            // the view/CTE nesting limit (with stock comparison at 50).
            {
                let sql_50 = flat_cte_chain_sql(50);
                report.absorb_fixture(&sql_50);
                let expected_50 = oracle_rows(&oracle, &sql_50);
                let actual_50: Vec<Vec<SqliteValue>> = facade
                    .query(&sql_50)
                    .await
                    .expect("cte 50")
                    .into_iter()
                    .map(|r| r.values().to_vec())
                    .collect();

                let sql_998 = flat_cte_chain_sql(VIEW_NESTING_LIMIT - 1);
                let sql_999 = flat_cte_chain_sql(VIEW_NESTING_LIMIT);
                let sql_1000 = flat_cte_chain_sql(VIEW_NESTING_LIMIT + 1);
                report.absorb_fixture(&sql_998);
                report.absorb_fixture(&sql_999);
                report.absorb_fixture(&sql_1000);

                let v998 = facade.query_row(&sql_998).await.expect("cte 998");
                let v999 = facade.query_row(&sql_999).await.expect("cte 999");
                let err1000 = facade
                    .query(&sql_1000)
                    .await
                    .expect_err("cte 1000 must fail");
                let recovered = facade
                    .query_row("SELECT 7")
                    .await
                    .expect("recover after cte 1000")
                    .values()
                    == [SqliteValue::Integer(7)];
                let ok = actual_50 == expected_50
                    && v998.values() == [SqliteValue::Integer(1)]
                    && v999.values() == [SqliteValue::Integer(1)]
                    && matches!(
                        err1000,
                        FrankenError::ViewNestingTooDeep {
                            max: VIEW_NESTING_LIMIT
                        }
                    )
                    && recovered;
                report.record(
                    "flat_cte_chain_below_at_above_999",
                    "50==stock, 998->1, 999->1, 1000->ViewNestingTooDeep(max 999)".to_owned(),
                    format!(
                        "50={actual_50:?}, 998={:?}, 999={:?}, 1000={err1000:?}, recovered={recovered}",
                        v998.values(),
                        v999.values()
                    ),
                    ok,
                );
            }

            // 5. View chains: just below (998), at (999), and above (1000)
            // the view nesting limit (comparing v50 against stock SQLite 3.54.1).
            {
                let view_db = FacadeConnection::open(":memory:")
                    .await
                    .expect("open view db");
                let view_oracle =
                    rusqlite::Connection::open_in_memory().expect("open stock view db");
                view_db
                    .execute("CREATE VIEW v1 AS SELECT 1 AS x")
                    .await
                    .expect("create v1");
                view_oracle
                    .execute("CREATE VIEW v1 AS SELECT 1 AS x", [])
                    .expect("stock v1");
                for level in 2..=1000_usize {
                    let ddl = format!("CREATE VIEW v{level} AS SELECT x FROM v{}", level - 1);
                    view_db.execute(&ddl).await.expect("create view");
                    if level <= 50 {
                        view_oracle.execute(&ddl, []).expect("stock view");
                    }
                }
                let q50 = "SELECT x FROM v50";
                let q998 = "SELECT x FROM v998";
                let q999 = "SELECT x FROM v999";
                let q1000 = "SELECT x FROM v1000";
                for q in [q50, q998, q999, q1000] {
                    report.absorb_fixture(q);
                }
                let stock_50 = oracle_rows(&view_oracle, q50);
                let f_50: Vec<Vec<SqliteValue>> = view_db
                    .query(q50)
                    .await
                    .expect("v50")
                    .into_iter()
                    .map(|r| r.values().to_vec())
                    .collect();
                let f_998 = view_db.query_row(q998).await.expect("v998");
                let f_999 = view_db.query_row(q999).await.expect("v999");
                let f_1000 = view_db.query(q1000).await.expect_err("v1000 must fail");
                let recovered = view_db
                    .query_row("SELECT 100 + 23")
                    .await
                    .expect("recover after v1000")
                    .values()
                    == [SqliteValue::Integer(123)];
                let ok = f_50 == stock_50
                    && f_998.values() == [SqliteValue::Integer(1)]
                    && f_999.values() == [SqliteValue::Integer(1)]
                    && matches!(
                        f_1000,
                        FrankenError::ViewNestingTooDeep {
                            max: VIEW_NESTING_LIMIT
                        }
                    )
                    && recovered;
                report.record(
                    "view_chain_below_at_above_999",
                    "v50==stock, v998->1, v999->1, v1000->ViewNestingTooDeep(max 999)".to_owned(),
                    format!(
                        "v50={f_50:?}, v998={:?}, v999={:?}, v1000={f_1000:?}, recovered={recovered}",
                        f_998.values(),
                        f_999.values()
                    ),
                    ok,
                );
            }

            // 6. Recursive trigger depth cap exhaustion + clean rollback & recovery.
            {
                let trig_db = FacadeConnection::open(":memory:")
                    .await
                    .expect("open trigger db");
                trig_db
                    .execute("PRAGMA recursive_triggers = ON")
                    .await
                    .expect("enable recursive triggers");
                trig_db
                    .execute("CREATE TABLE log(x INTEGER)")
                    .await
                    .expect("create log");
                trig_db
                    .execute(
                        "CREATE TRIGGER trig_loop AFTER INSERT ON log BEGIN \
                         INSERT INTO log VALUES (NEW.x + 1); \
                         END",
                    )
                    .await
                    .expect("create recursive trigger");
                let err = trig_db
                    .execute("INSERT INTO log VALUES (1)")
                    .await
                    .expect_err("recursive trigger must hit depth cap");
                let count_after = trig_db
                    .query_row("SELECT count(*) FROM log")
                    .await
                    .expect("query after trigger cap");
                let simple_after = trig_db
                    .query_row("SELECT 2 + 2")
                    .await
                    .expect("simple query after trigger cap");
                let ok = matches!(err, FrankenError::TriggerRecursionDepthExceeded)
                    && count_after.values() == [SqliteValue::Integer(0)]
                    && simple_after.values() == [SqliteValue::Integer(4)];
                report.record(
                    "recursive_trigger_depth_cap_and_recovery",
                    "TriggerRecursionDepthExceeded + rolled-back count=0 + SELECT 2+2=4".to_owned(),
                    format!(
                        "err={err:?}, count={:?}, simple={:?}",
                        count_after.values(),
                        simple_after.values()
                    ),
                    ok,
                );
            }

            // 7. Cooperative cancellation mid-traversal of a deep nested scalar subquery
            // AND recovery with a simple query on the same connection.
            {
                let cancel_db = FacadeConnection::open(":memory:")
                    .await
                    .expect("open cancel db");
                let (op_cx, relay) = cancel_db.root_cx().create_child_with_local_cancel_relay();
                cancel_db.register_nondeterministic_scalar_function(CancelAfterCalls {
                    relay,
                    trigger_at: 1,
                    calls: AtomicUsize::new(0),
                });
                // Innermost subquery triggers cancellation via scalar function,
                // then 400 enclosing subquery continuations unwind through
                // `checkpoint_bounded_work` and must abort cleanly.
                let sql = nested_counting_subquery(400).replace('0', "ucr42_cancel_after(1)");
                report.absorb_fixture(&sql);
                let result = {
                    let _binding = cancel_db.bind_operation_cx(&op_cx);
                    cancel_db.query(&sql).await
                };
                let recovered = cancel_db
                    .query_row("SELECT 41 + 1")
                    .await
                    .expect("recover after cooperative cancel")
                    .values()
                    == [SqliteValue::Integer(42)];
                let ok = op_cx.is_cancel_requested()
                    && matches!(result, Err(FrankenError::Abort))
                    && recovered;
                report.record(
                    "cooperative_cancel_mid_deep_subquery_and_recovery",
                    "Err(Abort) + post-cancel SELECT 41+1 = 42".to_owned(),
                    format!("result={result:?}, recovered={recovered}"),
                    ok,
                );
            }

            // 8. Cooperative cancellation on a pre-cancelled context before deep view
            // resolution + immediate reuse on the same connection.
            {
                let view_cancel_db = FacadeConnection::open(":memory:")
                    .await
                    .expect("open view cancel db");
                view_cancel_db
                    .execute("CREATE VIEW cv0 AS SELECT 1 AS x")
                    .await
                    .expect("cv0");
                for i in 1..=320_usize {
                    view_cancel_db
                        .execute(&format!("CREATE VIEW cv{i} AS SELECT x FROM cv{}", i - 1))
                        .await
                        .expect("create cv");
                }
                let (op_cx, relay) = view_cancel_db
                    .root_cx()
                    .create_child_with_local_cancel_relay();
                assert!(relay.cancel_local(CancelReason::UserInterrupt));
                let sql = "SELECT x FROM cv320";
                report.absorb_fixture(sql);
                let result = {
                    let _binding = view_cancel_db.bind_operation_cx(&op_cx);
                    view_cancel_db.query(sql).await
                };
                let recovered = view_cancel_db
                    .query_row("SELECT x FROM cv320")
                    .await
                    .expect("same query succeeds once uncancelled")
                    .values()
                    == [SqliteValue::Integer(1)];
                let ok = matches!(result, Err(FrankenError::Abort)) && recovered;
                report.record(
                    "cooperative_cancel_deep_view_and_recovery",
                    "Err(Abort) when cancelled + succeeds with 1 on same connection".to_owned(),
                    format!("result={result:?}, recovered={recovered}"),
                    ok,
                );
            }

            report.emit_and_assert();
        });
    });
}

#[test]
fn ucr42_blocking_facade_deep_queries_and_768kib_view_subquery_chain() {
    // Exercise `fsqlite::blocking::Connection` directly on a bounded 2 MiB thread.
    run_on_bounded_stack("ucr42-blocking-2mib", BOUNDED_STACK_BYTES, || {
        let conn = fsqlite::blocking::Connection::open_in_memory().expect("open blocking");
        let sql_999 = nested_scalar_subquery(EXPR_NESTING_LIMIT - 1, "7");
        let val: i64 = conn
            .query_row(&sql_999, [], |row| row.get(0))
            .expect("blocking depth 999");
        assert_eq!(val, 7);

        let sql_1000 = nested_scalar_subquery(EXPR_NESTING_LIMIT, "7");
        let err = conn
            .query_row(&sql_1000, [], |row| row.get::<_, i64>(0))
            .expect_err("blocking depth 1000 must fail");
        assert!(
            matches!(
                &err,
                fsqlite::blocking::Error::SqliteFailure(_, Some(msg))
                    if msg.contains("expression tree too deep (max 1000)")
            ),
            "unexpected blocking error: {err:?}"
        );
        // Same blocking connection remains healthy after depth exhaustion.
        let recovered: i64 = conn
            .query_row("SELECT 41 + 1", [], |row| row.get(0))
            .expect("blocking recover");
        assert_eq!(recovered, 42);
    });

    // Exercise 16 views each wrapping 3 nested scalar subqueries (64 levels total)
    // on a tight 768 KiB thread stack (matching bd-5iud6's tightest stack bound).
    run_on_bounded_stack("ucr42-views-768kib", SMALL_SWEEP_STACK_BYTES, || {
        asupersync::test_utils::run_test(|| async {
            let db = FacadeConnection::open(":memory:")
                .await
                .expect("open 768kib db");
            db.execute("CREATE VIEW v0 AS SELECT 1 AS x")
                .await
                .expect("v0");
            for level in 1..=16_usize {
                let prev = level - 1;
                db.execute(&format!(
                    "CREATE VIEW v{level} AS SELECT (SELECT (SELECT (SELECT x FROM v{prev}) AS x) AS x) AS x"
                ))
                .await
                .expect("create nested view");
            }
            let direct = db.query_row("SELECT * FROM v16").await.expect("direct v16");
            assert_eq!(direct.values(), &[SqliteValue::Integer(1)]);
            let prep = db
                .prepare("SELECT * FROM v16")
                .await
                .expect("prepare v16")
                .query_row()
                .await
                .expect("prepared v16");
            assert_eq!(prep.values(), &[SqliteValue::Integer(1)]);
        });
    });
}
