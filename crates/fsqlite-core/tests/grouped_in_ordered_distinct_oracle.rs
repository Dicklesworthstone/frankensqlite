#![recursion_limit = "512"]

//! Differential stock-SQLite oracle tests for ordered `DISTINCT` function
//! projections in grouped `IN` subqueries (GH #554).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fsqlite_core::connection::{Connection, ConnectionEnv, RuntimeConfig};
use fsqlite_error::{FrankenError, Result};
use fsqlite_func::ScalarFunction;
use fsqlite_types::SqliteValue;
use fsqlite_types::cx::Cx;

fn rusqlite_value_to_sqlite(value: rusqlite::types::Value) -> SqliteValue {
    match value {
        rusqlite::types::Value::Null => SqliteValue::Null,
        rusqlite::types::Value::Integer(v) => SqliteValue::Integer(v),
        rusqlite::types::Value::Real(v) => SqliteValue::Float(v),
        rusqlite::types::Value::Text(v) => SqliteValue::Text(v.into()),
        rusqlite::types::Value::Blob(v) => SqliteValue::Blob(v.into()),
    }
}

fn sqlite_to_rusqlite_value(value: &SqliteValue) -> rusqlite::types::Value {
    match value {
        SqliteValue::Null => rusqlite::types::Value::Null,
        SqliteValue::Integer(v) => rusqlite::types::Value::Integer(*v),
        SqliteValue::Float(v) => rusqlite::types::Value::Real(*v),
        SqliteValue::Text(s) => rusqlite::types::Value::Text(s.to_string()),
        SqliteValue::Blob(b) => rusqlite::types::Value::Blob(b.to_vec()),
    }
}

fn stock_query_params(
    stock: &rusqlite::Connection,
    sql: &str,
    params: &[SqliteValue],
) -> rusqlite::Result<Vec<Vec<SqliteValue>>> {
    let mut stmt = stock.prepare(sql)?;
    let col_count = stmt.column_count();
    let rusqlite_params: Vec<rusqlite::types::Value> =
        params.iter().map(sqlite_to_rusqlite_value).collect();
    let rows = stmt.query_map(rusqlite::params_from_iter(rusqlite_params), |row| {
        let mut out = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            let val: rusqlite::types::Value = row.get(idx)?;
            out.push(rusqlite_value_to_sqlite(val));
        }
        Ok(out)
    })?;
    rows.collect()
}

async fn native_query_params(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
    prepared: bool,
) -> Result<Vec<Vec<SqliteValue>>> {
    let rows = if prepared {
        let stmt = conn.prepare(sql).await?;
        if params.is_empty() {
            stmt.query().await?
        } else {
            stmt.query_with_params(params).await?
        }
    } else if params.is_empty() {
        conn.query(sql).await?
    } else {
        conn.query_with_params(sql, params).await?
    };
    Ok(rows.into_iter().map(|row| row.values().to_vec()).collect())
}

async fn assert_query_parity(
    conn: &Connection,
    stock: &rusqlite::Connection,
    sql: &str,
    params: &[SqliteValue],
    ctx: &str,
) {
    let expected = stock_query_params(stock, sql, params)
        .unwrap_or_else(|err| panic!("{ctx}: stock query failed for `{sql}` ({params:?}): {err}"));
    for prepared in [false, true] {
        let actual = native_query_params(conn, sql, params, prepared)
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "{ctx} (prepared={prepared}): native query failed for `{sql}` ({params:?}): {err}"
                )
            });
        assert_eq!(
            actual, expected,
            "{ctx} (prepared={prepared}): result mismatch for `{sql}` ({params:?})"
        );
    }
}

struct InstrumentedAbs {
    calls: Arc<Mutex<Vec<SqliteValue>>>,
    fail_on_sentinel: Arc<AtomicBool>,
    sentinel: i64,
}

impl ScalarFunction for InstrumentedAbs {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let arg = args.first().cloned().unwrap_or(SqliteValue::Null);
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(arg.clone());
        match arg {
            SqliteValue::Null => Ok(SqliteValue::Null),
            SqliteValue::Integer(v) => {
                if self.fail_on_sentinel.load(Ordering::SeqCst) && v == self.sentinel {
                    return Err(FrankenError::FunctionError(format!(
                        "controlled probe_abs failure on {v}"
                    )));
                }
                Ok(SqliteValue::Integer(v.abs()))
            }
            SqliteValue::Float(v) => Ok(SqliteValue::Float(v.abs())),
            other => Ok(other),
        }
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "probe_abs"
    }
}

struct CancellingAbs {
    cx: Cx,
    calls: Arc<AtomicUsize>,
}

impl ScalarFunction for CancellingAbs {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let count = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if count == 1 {
            self.cx.cancel();
        }
        match args.first() {
            Some(SqliteValue::Integer(v)) => Ok(SqliteValue::Integer(v.abs())),
            _ => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "cancel_abs"
    }
}

#[test]
fn grouped_in_ordered_distinct_all_order_forms_direct_prepared_and_ungrouped_controls() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();

        for sql in [
            "CREATE TABLE rhs_semantics(y INTEGER)",
            "INSERT INTO rhs_semantics VALUES(-1),(1),(3)",
            "CREATE TABLE outer_probe(k INTEGER)",
            "INSERT INTO outer_probe VALUES(0),(1),(3)",
        ] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }

        // Exact issue #554 examples across all three ORDER BY forms (alias, position,
        // expression + qualified/aliased expression), DESC, LIMIT/OFFSET, and
        // ungrouped controls.
        let cases: &[(&str, &str, Vec<Vec<SqliteValue>>)] = &[
            (
                "grouped_alias_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_pos_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_expr_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(y) LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_qualified_expr_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_aliased_table_expr_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics AS r GROUP BY y ORDER BY ABS(r.y) LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_pos_offset1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1 OFFSET 1)",
                vec![vec![SqliteValue::Integer(0)]],
            ),
            (
                "grouped_alias_offset1_match3",
                "SELECT 3 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1 OFFSET 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_expr_desc_limit1",
                "SELECT 3 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(y) DESC LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "grouped_table_backed_outer",
                "SELECT k, k IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1) FROM outer_probe ORDER BY k",
                vec![
                    vec![SqliteValue::Integer(0), SqliteValue::Integer(0)],
                    vec![SqliteValue::Integer(1), SqliteValue::Integer(1)],
                    vec![SqliteValue::Integer(3), SqliteValue::Integer(0)],
                ],
            ),
            // Ungrouped controls must stay identical to stock SQLite.
            (
                "ungrouped_alias_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics ORDER BY x LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
            (
                "ungrouped_pos_offset1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics ORDER BY 1 LIMIT 1 OFFSET 1)",
                vec![vec![SqliteValue::Integer(0)]],
            ),
            (
                "ungrouped_qualified_expr_limit1",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics ORDER BY abs(rhs_semantics.y) LIMIT 1)",
                vec![vec![SqliteValue::Integer(1)]],
            ),
        ];

        for (label, sql, expected) in cases {
            assert_query_parity(&conn, &stock, sql, &[], label).await;
            let actual = native_query_params(&conn, sql, &[], false).await.unwrap();
            assert_eq!(actual, *expected, "{label}: unexpected value");
        }

        // Verify GROUP BY + DISTINCT + LIMIT on a storage-substrate-shaped query
        // applies DISTINCT before LIMIT (not LIMIT before DISTINCT).
        for sql in [
            "CREATE TABLE counts_tbl(g INTEGER, v INTEGER)",
            "INSERT INTO counts_tbl VALUES(1,10),(2,20),(3,30),(3,31)",
        ] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }
        assert_query_parity(
            &conn,
            &stock,
            "SELECT 2 IN (SELECT DISTINCT count(*) AS c FROM counts_tbl GROUP BY g ORDER BY c LIMIT 2)",
            &[],
            "distinct_before_limit_on_grouped_count",
        )
        .await;
    });
}

#[test]
fn grouped_in_ordered_distinct_duplicates_empty_bound_params_and_null_first_row() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();

        for sql in [
            "CREATE TABLE rhs_semantics(y INTEGER)",
            "CREATE TABLE outer_probe(k INTEGER)",
            "INSERT INTO outer_probe VALUES(NULL),(1),(3)",
        ] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }

        // 1. Empty groups (empty RHS table): IN is 0 (even for NULL LHS), NOT IN is 1.
        for sql in [
            "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            "SELECT NULL IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1)",
            "SELECT 1 NOT IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(y) LIMIT 1)",
            "SELECT NULL NOT IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT 1)",
            "SELECT k, k IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1) FROM outer_probe ORDER BY k",
        ] {
            assert_query_parity(&conn, &stock, sql, &[], "empty_rhs").await;
        }

        // 2. Duplicated rows AND duplicated projected values (-1, -1, 1, 1 -> abs=1; 3, -3 -> abs=3)
        // with bound LIMIT / OFFSET parameters across direct & prepared (expression-only + table-backed).
        for sql in ["INSERT INTO rhs_semantics VALUES(-1),(-1),(1),(1),(3),(-3)"] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }

        let bound_expr_sql = "SELECT ?1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT ?2 OFFSET ?3)";
        let bound_table_sql = "SELECT k, k IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT ?1 OFFSET ?2) FROM outer_probe ORDER BY k";

        // Reuse ONE prepared statement across all parameter combinations to verify
        // parameter rebinding and statement cleanliness.
        let prep_expr = conn.prepare(bound_expr_sql).await.unwrap();
        let prep_table = conn.prepare(bound_table_sql).await.unwrap();

        for (lhs, limit, offset) in [
            (SqliteValue::Integer(1), 1, 0),
            (SqliteValue::Integer(1), 1, 1),
            (SqliteValue::Integer(3), 1, 1),
            (SqliteValue::Integer(1), 0, 0),
            (SqliteValue::Null, 0, 0),
            (SqliteValue::Integer(3), -1, 0),
            (SqliteValue::Integer(1), 1, 10),
            (SqliteValue::Null, 1, 10),
            (SqliteValue::Integer(1), 1, -5),
        ] {
            let expr_params = [lhs, SqliteValue::Integer(limit), SqliteValue::Integer(offset)];
            assert_query_parity(&conn, &stock, bound_expr_sql, &expr_params, "bound_expr")
                .await;
            let expected_expr = stock_query_params(&stock, bound_expr_sql, &expr_params).unwrap();
            let reused_expr: Vec<Vec<SqliteValue>> = prep_expr
                .query_with_params(&expr_params)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.values().to_vec())
                .collect();
            assert_eq!(reused_expr, expected_expr, "reused bound_expr mismatch");

            let table_params = [SqliteValue::Integer(limit), SqliteValue::Integer(offset)];
            assert_query_parity(&conn, &stock, bound_table_sql, &table_params, "bound_table")
                .await;
            let expected_table =
                stock_query_params(&stock, bound_table_sql, &table_params).unwrap();
            let reused_table: Vec<Vec<SqliteValue>> = prep_table
                .query_with_params(&table_params)
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.values().to_vec())
                .collect();
            assert_eq!(reused_table, expected_table, "reused bound_table mismatch");
        }

        // 3. NULL first row: NULL sorts first under default ASC, so LIMIT 1 yields
        // {NULL} -> `1 IN (NULL)` is NULL, while OFFSET 1 yields {1} -> `1 IN (1)` is 1.
        for sql in ["INSERT INTO rhs_semantics VALUES(NULL),(NULL),(0)"] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }

        for sql in [
            // All three ORDER BY forms with NULL first row.
            "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1)",
            "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(y) LIMIT 1)",
            "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT 1)",
            "SELECT 1 NOT IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            "SELECT NULL IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            // Multiple groups projecting NULL (y=NULL and y=0 via nullif(abs(y),0)) must
            // collapse to a SINGLE NULL under DISTINCT so OFFSET 1 sees 1 (not a second NULL).
            "SELECT 1 IN (SELECT DISTINCT nullif(abs(y), 0) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            "SELECT 1 IN (SELECT DISTINCT nullif(abs(y), 0) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1 OFFSET 1)",
            "SELECT 1 IN (SELECT DISTINCT nullif(abs(y), 0) AS x FROM rhs_semantics GROUP BY y ORDER BY x NULLS LAST LIMIT 1)",
            "SELECT k, k IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1) FROM outer_probe ORDER BY k",
        ] {
            assert_query_parity(&conn, &stock, sql, &[], "null_first_row").await;
        }
        // Double-check the key NULL-first-row assertion explicitly.
        let null_first = native_query_params(
            &conn,
            "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            &[],
            false,
        )
        .await
        .unwrap();
        assert_eq!(null_first, vec![vec![SqliteValue::Null]]);
    });
}

#[test]
fn grouped_in_ordered_distinct_instrumented_udf_error_reusability_refusals_and_cancel() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();

        let native_calls = Arc::new(Mutex::new(Vec::new()));
        let fail_flag = Arc::new(AtomicBool::new(false));

        conn.register_deterministic_scalar_function(InstrumentedAbs {
            calls: Arc::clone(&native_calls),
            fail_on_sentinel: Arc::clone(&fail_flag),
            sentinel: 1,
        });

        for sql in [
            "CREATE TABLE rhs_semantics(y INTEGER)",
            // 4 rows, 3 distinct y-groups (-1, 1, 3), 2 distinct probe_abs values (1, 3).
            "INSERT INTO rhs_semantics VALUES(-1),(-1),(1),(3)",
            "CREATE TABLE outer_probe(k INTEGER)",
            "INSERT INTO outer_probe VALUES(0),(1),(2),(3)",
        ] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }

        // 1. Verify no unintended re-evaluation beyond the selected projection across
        // alias, position, unqualified expression, and table-qualified expression forms,
        // and verify prepare() performs 0 UDF invocations.
        let udf_queries = [
            (
                "udf_alias",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
                "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            ),
            (
                "udf_position",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1)",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY 1 LIMIT 1)",
            ),
            (
                "udf_expr",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) FROM rhs_semantics GROUP BY y ORDER BY probe_abs(y) LIMIT 1)",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(y) LIMIT 1)",
            ),
            (
                "udf_qualified_expr",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) FROM rhs_semantics GROUP BY y ORDER BY probe_abs(rhs_semantics.y) LIMIT 1)",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT 1)",
            ),
            (
                "udf_table_backed_outer",
                "SELECT k, k IN (SELECT DISTINCT probe_abs(y) FROM rhs_semantics GROUP BY y ORDER BY probe_abs(rhs_semantics.y) LIMIT 1) FROM outer_probe ORDER BY k",
                "SELECT k, k IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT 1) FROM outer_probe ORDER BY k",
            ),
        ];

        for (label, sql, stock_sql) in udf_queries {
            native_calls.lock().unwrap().clear();

            // Prepare must NOT invoke probe_abs.
            let prepared = conn.prepare(sql).await.unwrap();
            assert_eq!(
                native_calls.lock().unwrap().len(),
                0,
                "{label}: prepare() must not evaluate projection UDF"
            );

            // Direct execution: exact value parity with stock abs(y) + exactly 3 calls (once per group).
            let expected = stock_query_params(&stock, stock_sql, &[]).unwrap();
            let direct = native_query_params(&conn, sql, &[], false).await.unwrap();
            let native_direct_count = native_calls.lock().unwrap().len();
            assert_eq!(direct, expected, "{label}: direct result mismatch");
            assert_eq!(
                native_direct_count, 3,
                "{label}: direct path evaluated probe_abs {native_direct_count} times (expected 3, once per group)"
            );

            // Prepared execution: exact value parity + exactly 3 calls (once per group).
            native_calls.lock().unwrap().clear();
            let prep_rows: Vec<Vec<SqliteValue>> = prepared
                .query()
                .await
                .unwrap()
                .into_iter()
                .map(|r| r.values().to_vec())
                .collect();
            let native_prep_count = native_calls.lock().unwrap().len();
            assert_eq!(prep_rows, expected, "{label}: prepared result mismatch");
            assert_eq!(
                native_prep_count, 3,
                "{label}: prepared path evaluated probe_abs {native_prep_count} times (expected 3)"
            );
        }

        // LIMIT 0 short-circuits before evaluating probe_abs.
        native_calls.lock().unwrap().clear();
        let limit_zero_native = "SELECT 1 IN (SELECT DISTINCT probe_abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 0)";
        let limit_zero_stock = "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 0)";
        let expected_zero = stock_query_params(&stock, limit_zero_stock, &[]).unwrap();
        for prepared in [false, true] {
            let actual = native_query_params(&conn, limit_zero_native, &[], prepared)
                .await
                .unwrap();
            assert_eq!(actual, expected_zero, "udf_limit_zero (prepared={prepared})");
        }
        assert_eq!(
            native_calls.lock().unwrap().len(),
            0,
            "LIMIT 0 must not invoke probe_abs"
        );

        // 2. Controlled failure via custom scalar UDF: prepare() succeeds even when
        // armed, direct and prepared executions propagate the exact error, and reusing
        // the SAME prepared statement after disarming succeeds cleanly.
        for (label, sql, stock_sql) in [
            (
                "fail_expr_only",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) FROM rhs_semantics GROUP BY y ORDER BY probe_abs(rhs_semantics.y) LIMIT ?1 OFFSET ?2)",
                "SELECT 1 IN (SELECT DISTINCT abs(y) FROM rhs_semantics GROUP BY y ORDER BY abs(rhs_semantics.y) LIMIT ?1 OFFSET ?2)",
            ),
            (
                "fail_table_backed",
                "SELECT k, k IN (SELECT DISTINCT probe_abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT ?1 OFFSET ?2) FROM outer_probe ORDER BY k",
                "SELECT k, k IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT ?1 OFFSET ?2) FROM outer_probe ORDER BY k",
            ),
        ] {
            fail_flag.store(true, Ordering::SeqCst);
            let prepared = conn
                .prepare(sql)
                .await
                .unwrap_or_else(|err| panic!("{label}: prepare failed while error armed: {err}"));

            let params = [SqliteValue::Integer(1), SqliteValue::Integer(0)];
            let direct_err = conn
                .query_with_params(sql, &params)
                .await
                .expect_err("native direct must fail while controlled error is armed");
            assert!(
                direct_err
                    .to_string()
                    .contains("controlled probe_abs failure on 1"),
                "{label}: unexpected direct error `{direct_err}`"
            );
            let prep_err = prepared
                .query_with_params(&params)
                .await
                .expect_err("native prepared must fail while controlled error is armed");
            assert!(
                prep_err
                    .to_string()
                    .contains("controlled probe_abs failure on 1"),
                "{label}: unexpected prepared error `{prep_err}`"
            );

            // Disarm and reuse the exact same prepared statement + connection.
            fail_flag.store(false, Ordering::SeqCst);
            native_calls.lock().unwrap().clear();
            let expected = stock_query_params(&stock, stock_sql, &params).unwrap();
            let recovered_prep: Vec<Vec<SqliteValue>> = prepared
                .query_with_params(&params)
                .await
                .unwrap_or_else(|err| panic!("{label}: prepared reuse after error failed: {err}"))
                .into_iter()
                .map(|r| r.values().to_vec())
                .collect();
            assert_eq!(recovered_prep, expected, "{label}: prepared reuse mismatch");
            assert_eq!(
                native_calls.lock().unwrap().len(),
                3,
                "{label}: prepared reuse must evaluate probe_abs once per group"
            );
            let recovered_direct = native_query_params(&conn, sql, &params, false)
                .await
                .unwrap();
            assert_eq!(
                recovered_direct, expected,
                "{label}: direct reuse after error mismatch"
            );
        }

        // 2b. Controlled builtin runtime failure (`abs(-9223372036854775808)` integer
        // overflow) compared directly against stock SQLite for BOTH error propagation
        // and prepared-statement reusability afterward.
        for sql in [
            "CREATE TABLE rhs_overflow(y INTEGER)",
            "INSERT INTO rhs_overflow VALUES(-9223372036854775808),(-1),(1),(3)",
        ] {
            conn.execute(sql).await.unwrap();
            stock.execute(sql, []).unwrap();
        }
        let overflow_sql = "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_overflow WHERE y >= ?1 GROUP BY y ORDER BY x LIMIT 1)";
        let native_overflow_prep = conn.prepare(overflow_sql).await.unwrap();
        let mut stock_overflow_prep = stock.prepare(overflow_sql).unwrap();

        // Including i64::MIN triggers SQLite's integer overflow error on both engines.
        let trigger_min = [SqliteValue::Integer(i64::MIN)];
        assert!(
            stock_overflow_prep
                .query_map([i64::MIN], |r| r.get::<_, rusqlite::types::Value>(0))
                .and_then(|rows| rows.collect::<rusqlite::Result<Vec<_>>>())
                .is_err(),
            "stock SQLite must fail on abs(i64::MIN) overflow"
        );
        let native_overflow_err = native_overflow_prep
            .query_with_params(&trigger_min)
            .await
            .expect_err("native must propagate abs(i64::MIN) overflow error");
        assert!(
            native_overflow_err
                .to_string()
                .to_ascii_lowercase()
                .contains("overflow"),
            "expected integer overflow error, got `{native_overflow_err}`"
        );

        // Reusing the SAME prepared statement on both engines with y >= -1 succeeds identically.
        let safe_bound = [SqliteValue::Integer(-1)];
        let stock_recovered: Vec<Vec<SqliteValue>> = stock_overflow_prep
            .query_map([-1_i64], |r| {
                Ok(vec![rusqlite_value_to_sqlite(r.get(0)?)])
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let native_recovered: Vec<Vec<SqliteValue>> = native_overflow_prep
            .query_with_params(&safe_bound)
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.values().to_vec())
            .collect();
        assert_eq!(
            native_recovered, stock_recovered,
            "prepared reuse after overflow error must match stock SQLite"
        );

        // 3. Retain refusal evidence for unsupported ordered DISTINCT function shapes
        // whose evaluation order cannot be preserved on the generic eager fallback.
        for (label, unsupported_sql) in [
            (
                "extra_order_key",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x, y LIMIT 1)",
            ),
            (
                "joined_source",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(a.y) AS x FROM rhs_semantics AS a JOIN rhs_semantics AS b ON a.y = b.y GROUP BY a.y ORDER BY x LIMIT 1)",
            ),
            (
                "derived_from_source",
                "SELECT 1 IN (SELECT DISTINCT probe_abs(y) AS x FROM (SELECT y FROM rhs_semantics) GROUP BY y ORDER BY x LIMIT 1)",
            ),
            (
                "cte_source",
                "SELECT 1 IN (WITH c AS (SELECT y FROM rhs_semantics) SELECT DISTINCT probe_abs(y) AS x FROM c GROUP BY y ORDER BY x LIMIT 1)",
            ),
        ] {
            let direct_err = conn
                .query(unsupported_sql)
                .await
                .expect_err("unsupported shape must fail closed on direct query");
            assert!(
                matches!(
                    direct_err,
                    FrankenError::NotImplemented(ref msg)
                        if msg.contains("deferred projection semantics")
                ),
                "{label}: expected NotImplemented(deferred projection semantics), got {direct_err:?}"
            );
            let prep_err = conn
                .prepare(unsupported_sql)
                .await
                .expect_err("unsupported shape must fail closed on prepare");
            assert!(
                matches!(
                    prep_err,
                    FrankenError::NotImplemented(ref msg)
                        if msg.contains("deferred projection semantics")
                ),
                "{label}: expected prepare NotImplemented(deferred projection semantics), got {prep_err:?}"
            );
        }

        // Connection stays usable after unsupported-shape refusals.
        let expected_usable = stock_query_params(
            &stock,
            "SELECT 1 IN (SELECT DISTINCT abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            &[],
        )
        .unwrap();
        let actual_usable = native_query_params(
            &conn,
            "SELECT 1 IN (SELECT DISTINCT probe_abs(y) AS x FROM rhs_semantics GROUP BY y ORDER BY x LIMIT 1)",
            &[],
            false,
        )
        .await
        .unwrap();
        assert_eq!(actual_usable, expected_usable, "usable_after_refusals");

        // 4. Cancellation aborts mid-grouping evaluation cleanly with zero leaked temp files.
        let root_cx = Cx::new();
        let env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), &root_cx);
        let cancel_conn = Connection::open_with_env(":memory:", env).await.unwrap();
        let cancel_calls = Arc::new(AtomicUsize::new(0));
        cancel_conn.register_deterministic_scalar_function(CancellingAbs {
            cx: root_cx.clone(),
            calls: Arc::clone(&cancel_calls),
        });
        cancel_conn
            .execute("CREATE TABLE rhs_cancel(y INTEGER)")
            .await
            .unwrap();
        cancel_conn
            .execute("INSERT INTO rhs_cancel VALUES(-1),(1),(2),(3),(4),(5)")
            .await
            .unwrap();
        let cancel_err = cancel_conn
            .query("SELECT 1 IN (SELECT DISTINCT cancel_abs(y) AS x FROM rhs_cancel GROUP BY y ORDER BY x LIMIT 1)")
            .await
            .expect_err("cancelled cx must abort grouped IN subquery");
        assert!(
            matches!(cancel_err, FrankenError::Abort),
            "expected FrankenError::Abort on cancellation, got {cancel_err:?}"
        );
        assert_eq!(
            cancel_calls.load(Ordering::SeqCst),
            1,
            "cancellation after first group must stop remaining group evaluations"
        );
        assert_eq!(cancel_conn.temp_store_stats().active_temp_files, 0);
    });
}
