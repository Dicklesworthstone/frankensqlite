//! Real-execution acceptance tests for FrankenSQLite #551:
//! Connect the planner and vectorized kernels (`vectorized_hash_join`,
//! `vectorized_agg`, `vectorized_sort`) to real SQL execution through the
//! public `fsqlite::Connection` facade with inspectable route/fallback
//! reporting, spill/OOM/cancellation enforcement, memory-image consistency
//! across writes/DDL/reopen, and stock SQLite (`rusqlite`) + scalar parity.

use std::time::Instant;

use asupersync::runtime::RuntimeBuilder;
use fsqlite::{Connection, FrankenError, SqliteValue};
use fsqlite_types::cx::Cx;
use tempfile::tempdir;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    RuntimeBuilder::current_thread()
        .build()
        .expect("build current-thread runtime")
        .block_on(future)
}

fn rows_to_vecs(rows: Vec<fsqlite::Row>) -> Vec<Vec<SqliteValue>> {
    rows.into_iter().map(|r| r.values().to_vec()).collect()
}

fn rusqlite_query(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut stmt = conn.prepare(sql).expect("rusqlite prepare");
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(cols);
        for i in 0..cols {
            let v = match row.get_ref(i)? {
                rusqlite::types::ValueRef::Null => SqliteValue::Null,
                rusqlite::types::ValueRef::Integer(n) => SqliteValue::Integer(n),
                rusqlite::types::ValueRef::Real(f) => SqliteValue::Float(f),
                rusqlite::types::ValueRef::Text(t) => {
                    SqliteValue::Text(String::from_utf8_lossy(t).into_owned().into())
                }
                rusqlite::types::ValueRef::Blob(b) => SqliteValue::Blob(b.to_vec().into()),
            };
            out.push(v);
        }
        Ok(out)
    })
    .expect("rusqlite query")
    .map(|r| r.expect("rusqlite row"))
    .collect()
}

fn assert_rows_approx_equal(
    label: &str,
    actual: &[Vec<SqliteValue>],
    expected: &[Vec<SqliteValue>],
) {
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: row count mismatch (actual={}, expected={})",
        actual.len(),
        expected.len()
    );
    for (r_idx, (ar, er)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(ar.len(), er.len(), "{label}: row {r_idx} width mismatch");
        for (c_idx, (av, ev)) in ar.iter().zip(er.iter()).enumerate() {
            match (av, ev) {
                (SqliteValue::Float(a), SqliteValue::Float(e)) => {
                    assert!(
                        (a - e).abs() <= 1e-9 * e.abs().max(1.0),
                        "{label}: row {r_idx} col {c_idx} float mismatch: actual={a}, expected={e}"
                    );
                }
                _ => assert_eq!(
                    av, ev,
                    "{label}: row {r_idx} col {c_idx} mismatch: actual={av:?}, expected={ev:?}"
                ),
            }
        }
    }
}

async fn setup_fixture_schema(fsql: &Connection, rsql: &rusqlite::Connection) {
    let ddl = [
        "CREATE TABLE dept (id INTEGER PRIMARY KEY, name TEXT NOT NULL, region TEXT)",
        "CREATE TABLE emp (id INTEGER PRIMARY KEY, dept_id INTEGER, name TEXT, salary INTEGER, bonus REAL)",
        "CREATE TABLE bonus_log (dept_name TEXT, headcount INTEGER, total_sal INTEGER)",
    ];
    for sql in ddl {
        fsql.execute(sql).await.expect("fsql ddl");
        rsql.execute(sql, []).expect("rsql ddl");
    }

    let depts = [
        (1, "Eng", Some("West")),
        (2, "Ops", Some("East")),
        (3, "Research", None),
        (4, "Sales", Some("Central")),
    ];
    for (id, name, region) in depts {
        let reg_sql = match region {
            Some(r) => format!("'{r}'"),
            None => "NULL".to_owned(),
        };
        let sql = format!("INSERT INTO dept VALUES ({id}, '{name}', {reg_sql})");
        fsql.execute(&sql).await.expect("fsql insert dept");
        rsql.execute(&sql, []).expect("rsql insert dept");
    }

    for i in 1..=80_i64 {
        let dept_id_sql = if i % 19 == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", (i % 4) + 1)
        };
        let name = if i % 2 == 0 {
            format!("emp_{:03}", i)
        } else {
            format!("EMP_{:03}", i)
        };
        let salary_sql = if i % 13 == 0 {
            "NULL".to_owned()
        } else {
            format!("{}", 50_000 + (i * 1_375) % 40_000)
        };
        let bonus_sql = if i % 11 == 0 {
            "NULL".to_owned()
        } else {
            format!("{:.2}", (i as f64) * 12.5)
        };
        let sql = format!(
            "INSERT INTO emp VALUES ({i}, {dept_id_sql}, '{name}', {salary_sql}, {bonus_sql})"
        );
        fsql.execute(&sql).await.expect("fsql insert emp");
        rsql.execute(&sql, []).expect("rsql insert emp");
    }
}

#[test]
fn acceptance_1_joins_ctes_windows_aggregates_insert_select_route_disable_and_reopen() {
    block_on(async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("audit551_routes.db");
        let db_str = db_path.to_str().expect("utf8 path");

        let fsql = Connection::open(db_str)
            .await
            .expect("open file-backed fsqlite");
        assert!(!fsql.vectorized_execution(), "the slower route is opt-in");
        fsql.set_vectorized_execution(true);
        let rsql = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        setup_fixture_schema(&fsql, &rsql).await;

        // 1a. Representative INNER JOIN + ORDER BY -> must use planner + vectorized_hash_join + vectorized_sort.
        let join_sql = "SELECT e.id, e.name, d.name, e.salary \
                        FROM emp e INNER JOIN dept d ON e.dept_id = d.id \
                        ORDER BY e.salary DESC NULLS LAST, e.id ASC";
        let join_vec = rows_to_vecs(fsql.query(join_sql).await.expect("vec join"));
        let join_route = fsql.last_execution_route().expect("join route");
        assert!(
            join_route.planner_used,
            "planner must participate in join: {join_route:?}"
        );
        assert!(
            join_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_hash_join"),
            "join must invoke vectorized_hash_join: {join_route:?}"
        );
        assert!(
            join_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_sort"),
            "join ORDER BY must invoke vectorized_sort: {join_route:?}"
        );
        assert!(
            join_route.vectorized_rows_processed > 0 && join_route.has_vectorized_coverage(),
            "vectorized join must process real rows: {join_route:?}"
        );
        // Inspect via PRAGMA fsqlite.execution_route without overwriting last_execution_route.
        let pragma_route = fsql
            .query("PRAGMA fsqlite.execution_route")
            .await
            .expect("pragma route");
        assert_eq!(pragma_route.len(), 1);
        assert_eq!(
            pragma_route[0].values()[0],
            SqliteValue::Text("join".into())
        );
        assert_eq!(pragma_route[0].values()[1], SqliteValue::Integer(1));
        assert!(matches!(
            &pragma_route[0].values()[3],
            SqliteValue::Text(s) if s.contains("vectorized_hash_join") && s.contains("vectorized_sort")
        ));
        let join_oracle = rusqlite_query(&rsql, join_sql);
        assert_rows_approx_equal("inner_join_vec_vs_sqlite", &join_vec, &join_oracle);

        // Disable vectorized operators and confirm the route assertion FAILS cleanly while results match.
        fsql.execute("PRAGMA fsqlite.vectorized_execution = OFF")
            .await
            .expect("disable vectorized");
        assert!(!fsql.vectorized_execution());
        let join_scalar = rows_to_vecs(fsql.query(join_sql).await.expect("scalar join"));
        let join_off_route = fsql.last_execution_route().expect("join off route");
        assert!(
            !join_off_route.has_vectorized_coverage()
                && join_off_route.vectorized_operators.is_empty()
                && join_off_route.vectorized_rows_processed == 0,
            "disabling vectorized execution must fail optimized route assertion: {join_off_route:?}"
        );
        assert_eq!(join_off_route.fallback_reason, Some("vectorized_disabled"));
        assert_rows_approx_equal("inner_join_scalar_vs_vec", &join_scalar, &join_vec);
        fsql.execute("PRAGMA fsqlite.vectorized_execution = ON")
            .await
            .expect("re-enable vectorized");

        // 1b. Representative GROUP BY + aggregates (single-table AND joined).
        let agg_sql = "SELECT dept_id, COUNT(*), COUNT(salary), SUM(salary), AVG(salary), MIN(salary), MAX(salary), TOTAL(bonus) \
                       FROM emp GROUP BY dept_id ORDER BY dept_id ASC NULLS FIRST";
        let agg_vec = rows_to_vecs(fsql.query(agg_sql).await.expect("vec agg"));
        let agg_route = fsql.last_execution_route().expect("agg route");
        assert!(
            agg_route.planner_used,
            "single-table agg scan uses planner: {agg_route:?}"
        );
        assert!(
            agg_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_hash_aggregate"),
            "agg must invoke vectorized_hash_aggregate: {agg_route:?}"
        );
        assert!(
            agg_route.vectorized_rows_processed >= 80 && agg_route.has_vectorized_coverage(),
            "agg must process all 80 rows: {agg_route:?}"
        );
        let agg_oracle = rusqlite_query(&rsql, agg_sql);
        assert_rows_approx_equal("single_agg_vs_sqlite", &agg_vec, &agg_oracle);

        // Joined GROUP BY must execute BOTH vectorized_hash_join AND vectorized_hash_aggregate AND vectorized_sort!
        let join_agg_sql = "SELECT d.name, COUNT(*), SUM(e.salary), AVG(e.salary), TOTAL(e.bonus) \
                            FROM emp e INNER JOIN dept d ON e.dept_id = d.id \
                            GROUP BY d.name ORDER BY d.name ASC";
        let join_agg_vec = rows_to_vecs(fsql.query(join_agg_sql).await.expect("join agg"));
        let join_agg_route = fsql.last_execution_route().expect("join agg route");
        assert!(
            join_agg_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_hash_join")
                && join_agg_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_hash_aggregate")
                && join_agg_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_sort"),
            "joined agg must engage join + agg + sort vectorized kernels: {join_agg_route:?}"
        );
        let join_agg_oracle = rusqlite_query(&rsql, join_agg_sql);
        assert_rows_approx_equal("join_agg_vs_sqlite", &join_agg_vec, &join_agg_oracle);

        // 1c. Representative CTE driving join + aggregate + sort.
        let cte_sql = "WITH active_emp AS (SELECT id, dept_id, salary FROM emp WHERE salary IS NOT NULL) \
                       SELECT d.name, COUNT(*), SUM(a.salary) \
                       FROM active_emp a INNER JOIN dept d ON a.dept_id = d.id \
                       GROUP BY d.name ORDER BY d.name DESC";
        let cte_vec = rows_to_vecs(fsql.query(cte_sql).await.expect("cte query"));
        let cte_route = fsql.last_execution_route().expect("cte route");
        assert_eq!(cte_route.statement_kind, "cte");
        assert!(
            cte_route.has_vectorized_coverage()
                && cte_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_hash_join")
                && cte_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_hash_aggregate"),
            "CTE query must report vectorized inner operators: {cte_route:?}"
        );
        let cte_oracle = rusqlite_query(&rsql, cte_sql);
        assert_rows_approx_equal("cte_vs_sqlite", &cte_vec, &cte_oracle);

        // 1d. Representative Window function + ORDER BY -> window runs cleanly and outer ORDER BY engages vectorized_sort.
        let win_sql = "SELECT id, dept_id, salary, SUM(salary) OVER (PARTITION BY dept_id ORDER BY id) \
                       FROM emp WHERE salary IS NOT NULL ORDER BY dept_id ASC NULLS FIRST, id ASC";
        let win_vec = rows_to_vecs(fsql.query(win_sql).await.expect("window query"));
        let win_route = fsql.last_execution_route().expect("window route");
        assert_eq!(win_route.statement_kind, "window");
        assert!(
            win_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_sort")
                && win_route.vectorized_rows_processed > 0,
            "window outer ORDER BY must invoke vectorized_sort: {win_route:?}"
        );
        let win_oracle = rusqlite_query(&rsql, win_sql);
        assert_rows_approx_equal("window_vs_sqlite", &win_vec, &win_oracle);

        // 1e. Representative INSERT ... SELECT feeding from join + aggregate.
        let ins_sql = "INSERT INTO bonus_log (dept_name, headcount, total_sal) \
                       SELECT d.name, COUNT(*), SUM(e.salary) \
                       FROM emp e INNER JOIN dept d ON e.dept_id = d.id \
                       GROUP BY d.name ORDER BY d.name ASC";
        fsql.execute(ins_sql).await.expect("fsql insert select");
        let ins_route = fsql.last_execution_route().expect("insert_select route");
        assert_eq!(ins_route.statement_kind, "insert_select");
        assert!(
            ins_route.has_vectorized_coverage()
                && ins_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_hash_join")
                && ins_route
                    .vectorized_operators
                    .iter()
                    .any(|o| o == "vectorized_hash_aggregate"),
            "INSERT ... SELECT must propagate vectorized operator coverage: {ins_route:?}"
        );
        rsql.execute(ins_sql, []).expect("rsql insert select");
        let log_fsql = rows_to_vecs(
            fsql.query("SELECT dept_name, headcount, total_sal FROM bonus_log ORDER BY dept_name")
                .await
                .expect("query bonus_log"),
        );
        let log_rsql = rusqlite_query(
            &rsql,
            "SELECT dept_name, headcount, total_sal FROM bonus_log ORDER BY dept_name",
        );
        assert_rows_approx_equal("insert_select_vs_sqlite", &log_fsql, &log_rsql);

        // 1f. Memory-image consistency across writes, DDL schema changes, and full reopen!
        fsql.execute(
            "UPDATE emp SET salary = salary + 5000 WHERE dept_id = 1 AND salary IS NOT NULL",
        )
        .await
        .expect("update emp");
        rsql.execute(
            "UPDATE emp SET salary = salary + 5000 WHERE dept_id = 1 AND salary IS NOT NULL",
            [],
        )
        .expect("rsql update emp");
        fsql.execute("DELETE FROM emp WHERE id <= 5")
            .await
            .expect("delete emp");
        rsql.execute("DELETE FROM emp WHERE id <= 5", [])
            .expect("rsql delete emp");
        fsql.execute("ALTER TABLE dept ADD COLUMN tier INTEGER DEFAULT 1")
            .await
            .expect("alter dept");
        rsql.execute("ALTER TABLE dept ADD COLUMN tier INTEGER DEFAULT 1", [])
            .expect("rsql alter dept");
        fsql.execute("UPDATE dept SET tier = id * 10")
            .await
            .expect("update tier");
        rsql.execute("UPDATE dept SET tier = id * 10", [])
            .expect("rsql update tier");
        fsql.execute("CREATE INDEX idx_emp_dept ON emp(dept_id)")
            .await
            .expect("create index");
        rsql.execute("CREATE INDEX idx_emp_dept ON emp(dept_id)", [])
            .expect("rsql create index");

        let post_ddl_sql = "SELECT d.name, d.tier, COUNT(*), SUM(e.salary) \
                            FROM emp e LEFT JOIN dept d ON e.dept_id = d.id \
                            GROUP BY d.name, d.tier ORDER BY d.name ASC NULLS FIRST";
        let before_reopen = rows_to_vecs(fsql.query(post_ddl_sql).await.expect("post ddl query"));
        let expected_post_ddl = rusqlite_query(&rsql, post_ddl_sql);
        assert_rows_approx_equal(
            "post_write_ddl_before_reopen",
            &before_reopen,
            &expected_post_ddl,
        );

        drop(fsql);
        let reopened = Connection::open(db_str)
            .await
            .expect("reopen file-backed db");
        reopened.set_vectorized_execution(true);
        let after_reopen = rows_to_vecs(
            reopened
                .query(post_ddl_sql)
                .await
                .expect("after reopen query"),
        );
        let reopen_route = reopened.last_execution_route().expect("reopen route");
        assert!(
            reopen_route.has_vectorized_coverage(),
            "reopened connection must execute vectorized path cleanly: {reopen_route:?}"
        );
        assert_rows_approx_equal("post_reopen_vs_sqlite", &after_reopen, &expected_post_ddl);
    });
}

#[test]
fn acceptance_2_collations_nulls_errors_txns_spill_oom_and_cancellation() {
    block_on(async {
        let fsql = Connection::open(":memory:")
            .await
            .expect("open mem fsqlite");
        fsql.set_vectorized_execution(true);
        let rsql = rusqlite::Connection::open_in_memory().expect("open mem rusqlite");
        setup_fixture_schema(&fsql, &rsql).await;

        // 2a. Non-BINARY collation (NOCASE) must fall back explicitly and match stock SQLite.
        let nocase_sql = "SELECT e.name, d.name FROM emp e INNER JOIN dept d ON e.dept_id = d.id \
                          ORDER BY e.name COLLATE NOCASE ASC, e.id ASC";
        let nocase_fsql = rows_to_vecs(fsql.query(nocase_sql).await.expect("nocase query"));
        let nocase_route = fsql.last_execution_route().expect("nocase route");
        assert_eq!(
            nocase_route.fallback_reason,
            Some("non_binary_collation"),
            "NOCASE ORDER BY must report non_binary_collation fallback: {nocase_route:?}"
        );
        let nocase_rsql = rusqlite_query(&rsql, nocase_sql);
        assert_rows_approx_equal("nocase_collation_vs_sqlite", &nocase_fsql, &nocase_rsql);

        // 2b. LEFT JOIN NULL semantics (NULL != NULL, NULL-padded build columns, NULLS FIRST/LAST).
        let left_sql = "SELECT e.id, e.dept_id, d.name, d.region \
                        FROM emp e LEFT JOIN dept d ON e.dept_id = d.id \
                        ORDER BY d.region ASC NULLS LAST, e.id ASC";
        let left_vec = rows_to_vecs(fsql.query(left_sql).await.expect("left join vec"));
        let left_route = fsql.last_execution_route().expect("left join route");
        assert!(
            left_route
                .vectorized_operators
                .iter()
                .any(|o| o == "vectorized_hash_join")
        );
        let left_rsql = rusqlite_query(&rsql, left_sql);
        assert_rows_approx_equal("left_join_nulls_vs_sqlite", &left_vec, &left_rsql);

        // 2c. Empty table & all-NULL aggregate semantics + SUM integer overflow error parity.
        fsql.execute("CREATE TABLE empty_t (k INTEGER, v INTEGER)")
            .await
            .expect("create empty");
        rsql.execute("CREATE TABLE empty_t (k INTEGER, v INTEGER)", [])
            .expect("rsql empty");
        let empty_agg =
            "SELECT COUNT(*), COUNT(v), SUM(v), AVG(v), MIN(v), MAX(v), TOTAL(v) FROM empty_t";
        assert_rows_approx_equal(
            "empty_implicit_agg",
            &rows_to_vecs(fsql.query(empty_agg).await.expect("empty agg")),
            &rusqlite_query(&rsql, empty_agg),
        );
        let empty_grp = "SELECT k, COUNT(*) FROM empty_t GROUP BY k";
        assert_rows_approx_equal(
            "empty_grouped_agg",
            &rows_to_vecs(fsql.query(empty_grp).await.expect("empty grp")),
            &rusqlite_query(&rsql, empty_grp),
        );

        fsql.execute("CREATE TABLE ovf (g INTEGER, x INTEGER)")
            .await
            .expect("create ovf");
        fsql.execute("INSERT INTO ovf VALUES (1, 9223372036854775807), (1, 1)")
            .await
            .expect("insert ovf");
        let ovf_err = fsql
            .query("SELECT g, SUM(x) FROM ovf GROUP BY g")
            .await
            .expect_err("SUM i64 overflow must error like SQLite");
        assert!(
            ovf_err
                .to_string()
                .to_ascii_lowercase()
                .contains("overflow"),
            "expected integer overflow error, got: {ovf_err}"
        );

        // 2d. Transaction rollback leaves zero partial effects on subsequent vectorized queries.
        fsql.execute("BEGIN").await.expect("begin");
        fsql.execute("INSERT INTO dept VALUES (99, 'TempGhost', 'Mars')")
            .await
            .expect("insert in txn");
        fsql.execute("ROLLBACK").await.expect("rollback");
        let dept_after_rb = rows_to_vecs(
            fsql.query("SELECT id, name FROM dept ORDER BY id")
                .await
                .expect("query after rb"),
        );
        assert_eq!(dept_after_rb.len(), 4);

        // 2e. Real external SPILL on join, aggregate, and sort under tight memory budget!
        fsql.set_operator_memory_limit_bytes(1024);
        fsql.set_operator_spill_enabled(true);
        let spill_sql = "SELECT d.name, COUNT(*), SUM(e.salary) \
                         FROM emp e INNER JOIN dept d ON e.dept_id = d.id \
                         GROUP BY d.name ORDER BY d.name ASC";
        let spill_rows = rows_to_vecs(fsql.query(spill_sql).await.expect("spilled query"));
        let spill_route = fsql.last_execution_route().expect("spill route");
        assert!(
            spill_route.spilled_runs > 0 && spill_route.spilled_bytes > 0,
            "tight budget with spill=ON must write real spill runs: {spill_route:?}"
        );
        assert!(
            spill_route
                .vectorized_operators
                .iter()
                .any(|o| o.ends_with("_spilled")),
            "spilled run must report spilled vectorized operator: {spill_route:?}"
        );
        let spill_oracle = rusqlite_query(&rsql, spill_sql);
        assert_rows_approx_equal("spilled_vs_sqlite", &spill_rows, &spill_oracle);

        // 2f. Memory exhaustion with spill disabled MUST return FrankenError::OutOfMemory!
        fsql.set_operator_spill_enabled(false);
        let oom_err = fsql
            .query(spill_sql)
            .await
            .expect_err("tight memory limit with spill=OFF must fail with OutOfMemory");
        assert!(
            matches!(oom_err, FrankenError::OutOfMemory),
            "expected FrankenError::OutOfMemory, got: {oom_err:?}"
        );
        fsql.set_operator_memory_limit_bytes(0);
        fsql.set_operator_spill_enabled(true);

        // 2g. Cancellation via pre-cancelled Cx MUST return FrankenError::Abort!
        let cancel_cx = Cx::new();
        cancel_cx.cancel();
        let cancel_err = {
            let _cx_guard = fsql.bind_operation_cx(&cancel_cx);
            fsql.query(spill_sql)
                .await
                .expect_err("cancelled Cx must abort query")
        };
        assert!(
            matches!(cancel_err, FrankenError::Abort | FrankenError::Interrupt),
            "expected FrankenError::Abort or Interrupt on cancelled Cx, got: {cancel_err:?}"
        );
    });
}

#[test]
fn acceptance_3_end_to_end_latency_peak_memory_and_all_fallback_rejection() {
    block_on(async {
        let fsql = Connection::open(":memory:").await.expect("open mem");
        let rsql = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        fsql.execute("CREATE TABLE dim (id INTEGER PRIMARY KEY, bucket TEXT NOT NULL)")
            .await
            .expect("dim");
        rsql.execute(
            "CREATE TABLE dim (id INTEGER PRIMARY KEY, bucket TEXT NOT NULL)",
            [],
        )
        .expect("rsql dim");
        fsql.execute("CREATE TABLE fact (id INTEGER PRIMARY KEY, dim_id INTEGER NOT NULL, amount INTEGER NOT NULL)")
            .await
            .expect("fact");
        rsql.execute("CREATE TABLE fact (id INTEGER PRIMARY KEY, dim_id INTEGER NOT NULL, amount INTEGER NOT NULL)", [])
            .expect("rsql fact");

        fsql.execute("BEGIN").await.expect("begin");
        for d in 1..=20_i64 {
            let sql = format!("INSERT INTO dim VALUES ({d}, 'bucket_{:02}')", d);
            fsql.execute(&sql).await.expect("ins dim");
            rsql.execute(&sql, []).expect("rsql ins dim");
        }
        for f in 1..=2000_i64 {
            let dim_id = (f % 20) + 1;
            let amount = (f * 37) % 1000;
            let sql = format!("INSERT INTO fact VALUES ({f}, {dim_id}, {amount})");
            fsql.execute(&sql).await.expect("ins fact");
            rsql.execute(&sql, []).expect("rsql ins fact");
        }
        fsql.execute("COMMIT").await.expect("commit");

        let bench_sql = "SELECT d.bucket, COUNT(*), SUM(f.amount), AVG(f.amount), MIN(f.amount), MAX(f.amount) \
                         FROM fact f INNER JOIN dim d ON f.dim_id = d.id \
                         GROUP BY d.bucket ORDER BY d.bucket ASC";

        // Optimized vectorized run (planning + conversion + execution charged).
        fsql.set_vectorized_execution(true);
        let t_vec = Instant::now();
        let vec_rows = rows_to_vecs(fsql.query(bench_sql).await.expect("vec bench"));
        let vec_e2e_us = t_vec.elapsed().as_micros();
        let vec_route = fsql.last_execution_route().expect("vec bench route");

        // All-fallback scalar run (vectorized disabled).
        fsql.set_vectorized_execution(false);
        let t_off = Instant::now();
        let off_rows = rows_to_vecs(fsql.query(bench_sql).await.expect("off bench"));
        let off_e2e_us = t_off.elapsed().as_micros();
        let off_route = fsql.last_execution_route().expect("off bench route");

        let oracle_rows = rusqlite_query(&rsql, bench_sql);
        assert_rows_approx_equal("bench_vec_vs_sqlite", &vec_rows, &oracle_rows);
        assert_rows_approx_equal("bench_off_vs_sqlite", &off_rows, &oracle_rows);

        // Verify optimized run satisfies coverage AND all-fallback run CANNOT satisfy optimized coverage!
        assert!(
            vec_route.has_vectorized_coverage()
                && vec_route.vectorized_rows_processed >= 4000
                && vec_route.peak_operator_bytes > 0,
            "vectorized bench must charge conversion, execution, and peak memory: {vec_route:?}"
        );
        assert!(
            !off_route.has_vectorized_coverage()
                && off_route.vectorized_operators.is_empty()
                && off_route.vectorized_rows_processed == 0
                && off_route.fallback_reason == Some("vectorized_disabled"),
            "all-fallback run must NOT satisfy optimized coverage: {off_route:?}"
        );

        println!(
            "AUDIT551_BENCH_REPORT={{\"vectorized\":{{\"e2e_us\":{vec_e2e_us},\"planning_ns\":{},\"conversion_ns\":{},\"execution_ns\":{},\"peak_operator_bytes\":{},\"rows_processed\":{},\"operators\":{:?}}},\"scalar_fallback\":{{\"e2e_us\":{off_e2e_us},\"planning_ns\":{},\"conversion_ns\":{},\"execution_ns\":{},\"peak_operator_bytes\":{},\"rows_processed\":{},\"fallback_reason\":{:?}}}}}",
            vec_route.planning_ns,
            vec_route.conversion_ns,
            vec_route.execution_ns,
            vec_route.peak_operator_bytes,
            vec_route.vectorized_rows_processed,
            vec_route.vectorized_operators,
            off_route.planning_ns,
            off_route.conversion_ns,
            off_route.execution_ns,
            off_route.peak_operator_bytes,
            off_route.vectorized_rows_processed,
            off_route.fallback_reason,
        );
    });
}

/// bd-w4pr1.45: the history holds the newest 1,024 statements, oldest first,
/// and the last report is its newest entry.
#[test]
fn route_history_holds_the_newest_statements_in_order() {
    const KEPT: usize = 1024;
    const DROPPED: usize = 75;
    // Which of the two comes next follows no period, so a history that is off
    // by any number of statements reads differently.
    let statement = |number: usize| {
        if number.count_ones() & 1 == 0 {
            ("pragma", "PRAGMA user_version")
        } else {
            ("cte", "WITH n(i) AS (SELECT 1) SELECT i FROM n")
        }
    };
    block_on(async {
        let conn = Connection::open(":memory:").await.expect("open mem");
        conn.clear_execution_route_history();
        assert!(conn.last_execution_route().is_none());
        for number in 0..KEPT + DROPPED {
            let (kind, sql) = statement(number);
            conn.query(sql).await.expect(sql);
            let last = conn.last_execution_route().expect("a report");
            assert_eq!(last.statement_kind, kind, "statement {number}");
        }
        let history = conn.execution_route_history();
        let kinds: Vec<_> = history.iter().map(|report| report.statement_kind).collect();
        let newest: Vec<_> = (DROPPED..KEPT + DROPPED)
            .map(|number| statement(number).0)
            .collect();
        assert_eq!(kinds, newest);
        assert_eq!(history.last(), conn.last_execution_route().as_ref());

        conn.clear_execution_route_history();
        assert!(conn.last_execution_route().is_none());
        assert!(conn.execution_route_history().is_empty());
    });
}
