#![recursion_limit = "512"]

//! Differential stock-SQLite oracle tests for UNIQUE expression (and partial)
//! indexes on TEMP tables (GH #553).

use fsqlite_core::connection::Connection;
use fsqlite_types::SqliteValue;

fn rusqlite_value_to_sqlite(value: rusqlite::types::Value) -> SqliteValue {
    match value {
        rusqlite::types::Value::Null => SqliteValue::Null,
        rusqlite::types::Value::Integer(v) => SqliteValue::Integer(v),
        rusqlite::types::Value::Real(v) => SqliteValue::Float(v),
        rusqlite::types::Value::Text(v) => SqliteValue::Text(v.into()),
        rusqlite::types::Value::Blob(v) => SqliteValue::Blob(v.into()),
    }
}

fn stock_query_all(stock: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut stmt = stock
        .prepare(sql)
        .unwrap_or_else(|err| panic!("stock prepare failed for `{sql}`: {err}"));
    let col_count = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            let val: rusqlite::types::Value = row.get(idx)?;
            out.push(rusqlite_value_to_sqlite(val));
        }
        Ok(out)
    })
    .unwrap_or_else(|err| panic!("stock query failed for `{sql}`: {err}"))
    .collect::<rusqlite::Result<Vec<_>>>()
    .unwrap_or_else(|err| panic!("stock row read failed for `{sql}`: {err}"))
}

async fn native_query_all(conn: &Connection, sql: &str, prepared: bool) -> Vec<Vec<SqliteValue>> {
    let rows = if prepared {
        let stmt = conn
            .prepare(sql)
            .await
            .unwrap_or_else(|err| panic!("native prepare failed for `{sql}`: {err}"));
        stmt.query()
            .await
            .unwrap_or_else(|err| panic!("native prepared query failed for `{sql}`: {err}"))
    } else {
        conn.query(sql)
            .await
            .unwrap_or_else(|err| panic!("native query failed for `{sql}`: {err}"))
    };
    rows.into_iter()
        .map(|row| row.values().to_vec())
        .collect()
}

async fn native_exec(
    conn: &Connection,
    sql: &str,
    prepared: bool,
) -> fsqlite_error::Result<usize> {
    if prepared {
        let stmt = conn.prepare(sql).await?;
        stmt.execute().await
    } else {
        conn.execute(sql).await
    }
}

async fn assert_exec_parity(
    conn: &Connection,
    stock: &rusqlite::Connection,
    sql: &str,
    prepared: bool,
    ctx: &str,
) {
    let expected = stock.execute(sql, []);
    let actual = native_exec(conn, sql, prepared).await;
    match (expected, actual) {
        (Ok(exp_changes), Ok(act_changes)) => {
            assert_eq!(
                act_changes, exp_changes,
                "{ctx} (prepared={prepared}): changes mismatch for `{sql}`"
            );
        }
        (Err(_), Err(_)) => {}
        (Ok(exp_changes), Err(act_err)) => {
            panic!(
                "{ctx} (prepared={prepared}): stock succeeded ({exp_changes} changes) \
                 but native failed for `{sql}`: {act_err}"
            );
        }
        (Err(exp_err), Ok(act_changes)) => {
            panic!(
                "{ctx} (prepared={prepared}): stock failed ({exp_err}) \
                 but native succeeded ({act_changes} changes) for `{sql}`"
            );
        }
    }
}

async fn assert_query_parity(
    conn: &Connection,
    stock: &rusqlite::Connection,
    sql: &str,
    prepared: bool,
    ctx: &str,
) {
    let expected = stock_query_all(stock, sql);
    let actual = native_query_all(conn, sql, prepared).await;
    assert_eq!(
        actual, expected,
        "{ctx} (prepared={prepared}): query mismatch for `{sql}`"
    );
}

#[test]
fn temp_unique_expression_index_repro_direct_and_prepared_with_controls() {
    asupersync::test_utils::run_test(|| async {
        // Run the issue #553 reproduction plus both controls (non-expression
        // TEMP key and main-schema expression key) across direct and prepared
        // statement paths.
        struct Case {
            label: &'static str,
            create_table: &'static str,
            create_index: &'static str,
            index_list_sql: &'static str,
            index_xinfo_sql: &'static str,
            master_sql: &'static str,
            expected_rows: Vec<Vec<SqliteValue>>,
        }

        let cases = [
            Case {
                label: "temp_expression_key",
                create_table: "CREATE TEMP TABLE names(n TEXT)",
                create_index: "CREATE UNIQUE INDEX temp.folded ON names(lower(n))",
                index_list_sql: "PRAGMA temp.index_list('names')",
                index_xinfo_sql: "PRAGMA temp.index_xinfo('folded')",
                master_sql: "SELECT type, name, tbl_name, sql FROM sqlite_temp_master WHERE type = 'index' ORDER BY name",
                expected_rows: vec![
                    vec![SqliteValue::Text("one".into())],
                    vec![SqliteValue::Text("two".into())],
                ],
            },
            Case {
                label: "temp_plain_column_control",
                create_table: "CREATE TEMP TABLE names(n TEXT)",
                create_index: "CREATE UNIQUE INDEX temp.folded ON names(n)",
                index_list_sql: "PRAGMA temp.index_list('names')",
                index_xinfo_sql: "PRAGMA temp.index_xinfo('folded')",
                master_sql: "SELECT type, name, tbl_name, sql FROM sqlite_temp_master WHERE type = 'index' ORDER BY name",
                expected_rows: vec![
                    vec![SqliteValue::Text("One".into())],
                    vec![SqliteValue::Text("one".into())],
                    vec![SqliteValue::Text("two".into())],
                ],
            },
            Case {
                label: "main_expression_key_control",
                create_table: "CREATE TABLE names(n TEXT)",
                create_index: "CREATE UNIQUE INDEX main.folded ON names(lower(n))",
                index_list_sql: "PRAGMA main.index_list('names')",
                index_xinfo_sql: "PRAGMA main.index_xinfo('folded')",
                master_sql: "SELECT type, name, tbl_name, sql FROM sqlite_master WHERE type = 'index' ORDER BY name",
                expected_rows: vec![
                    vec![SqliteValue::Text("one".into())],
                    vec![SqliteValue::Text("two".into())],
                ],
            },
        ];

        for case in &cases {
            for prepared in [false, true] {
                let conn = Connection::open(":memory:").await.unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                let ctx = case.label;

                assert_exec_parity(&conn, &stock, case.create_table, prepared, ctx).await;
                assert_exec_parity(&conn, &stock, "INSERT INTO names VALUES('one')", prepared, ctx)
                    .await;
                assert_exec_parity(&conn, &stock, case.create_index, prepared, ctx).await;
                assert_exec_parity(
                    &conn,
                    &stock,
                    "INSERT OR IGNORE INTO names VALUES('One'),('two')",
                    prepared,
                    ctx,
                )
                .await;

                assert_query_parity(&conn, &stock, "SELECT n FROM names ORDER BY n", prepared, ctx)
                    .await;
                let actual_rows =
                    native_query_all(&conn, "SELECT n FROM names ORDER BY n", prepared).await;
                assert_eq!(actual_rows, case.expected_rows, "{ctx} (prepared={prepared})");

                // Metadata parity: index_list, index_xinfo, and sqlite[_temp]_master.
                assert_query_parity(&conn, &stock, case.index_list_sql, prepared, ctx).await;
                assert_query_parity(&conn, &stock, case.index_xinfo_sql, prepared, ctx).await;
                assert_query_parity(&conn, &stock, case.master_sql, prepared, ctx).await;
            }
        }
    });
}

#[test]
fn temp_unique_expression_index_collisions_dml_nulls_partial_and_rollback() {
    asupersync::test_utils::run_test(|| async {
        // 1. Pre-existing collision during CREATE UNIQUE INDEX (both direct and prepared):
        // must fail cleanly and leave table rows and TEMP schema completely untouched.
        for prepared in [false, true] {
            let conn = Connection::open(":memory:").await.unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let ctx = "preexisting_collision";

            assert_exec_parity(&conn, &stock, "CREATE TEMP TABLE names(n TEXT)", prepared, ctx)
                .await;
            assert_exec_parity(
                &conn,
                &stock,
                "INSERT INTO names VALUES('one'),('One')",
                prepared,
                ctx,
            )
            .await;

            // Both engines must reject CREATE UNIQUE INDEX over colliding rows.
            let stock_err = stock
                .execute("CREATE UNIQUE INDEX temp.folded ON names(lower(n))", [])
                .unwrap_err();
            let native_err = native_exec(
                &conn,
                "CREATE UNIQUE INDEX temp.folded ON names(lower(n))",
                prepared,
            )
            .await
            .expect_err("pre-existing collision must fail CREATE UNIQUE INDEX");
            assert!(
                native_err.to_string().to_ascii_lowercase().contains("unique"),
                "expected UNIQUE error, got {native_err} (stock: {stock_err})"
            );

            // Prior rows and TEMP schema must be completely untouched (no stray index).
            assert_query_parity(&conn, &stock, "SELECT n FROM names ORDER BY n", prepared, ctx)
                .await;
            assert_query_parity(
                &conn,
                &stock,
                "PRAGMA temp.index_list('names')",
                prepared,
                ctx,
            )
            .await;
            assert_query_parity(
                &conn,
                &stock,
                "SELECT type, name, tbl_name, sql FROM sqlite_temp_master ORDER BY type, name",
                prepared,
                ctx,
            )
            .await;

            // Removing the duplicate lets index creation succeed cleanly.
            assert_exec_parity(
                &conn,
                &stock,
                "DELETE FROM names WHERE n = 'One'",
                prepared,
                ctx,
            )
            .await;
            assert_exec_parity(
                &conn,
                &stock,
                "CREATE UNIQUE INDEX temp.folded ON names(lower(n))",
                prepared,
                ctx,
            )
            .await;
            assert_query_parity(
                &conn,
                &stock,
                "PRAGMA temp.index_list('names')",
                prepared,
                ctx,
            )
            .await;
        }

        // 2. Full DML matrix: ABORT statement atomicity, INSERT OR IGNORE,
        // INSERT OR REPLACE, conflicting UPDATE, UPDATE OR IGNORE,
        // UPDATE OR REPLACE, self-update, NULLs, collation, and DROP INDEX.
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let ctx = "dml_matrix";

        for sql in [
            "CREATE TEMP TABLE names(id INTEGER PRIMARY KEY, n TEXT)",
            "INSERT INTO names VALUES(1, 'one'),(2, 'two')",
            "CREATE UNIQUE INDEX temp.folded ON names(lower(n))",
        ] {
            assert_exec_parity(&conn, &stock, sql, false, ctx).await;
        }

        // Multi-row INSERT ABORT: first row ('three') must roll back atomically when
        // second row ('ONE') collides.
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('three'),('ONE')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT id, n FROM names ORDER BY id",
            false,
            ctx,
        )
        .await;

        // INSERT OR IGNORE skips 'ONE' and keeps 'three'.
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT OR IGNORE INTO names(n) VALUES('ONE'),('three')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // Multiple NULLs are allowed in a UNIQUE expression index (lower(NULL) IS NULL).
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES(NULL),(NULL)",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT count(*) FROM names WHERE n IS NULL",
            false,
            ctx,
        )
        .await;

        // Conflicting UPDATE (ABORT) must fail and preserve prior contents and index.
        assert_exec_parity(
            &conn,
            &stock,
            "UPDATE names SET n = 'One' WHERE n = 'two'",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;
        // 'two' must still be enforced in the index after the failed UPDATE.
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('TWO')",
            false,
            ctx,
        )
        .await;

        // UPDATE OR IGNORE skips the colliding row and preserves its old key.
        assert_exec_parity(
            &conn,
            &stock,
            "UPDATE OR IGNORE names SET n = 'One' WHERE n = 'two'",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // Updating a row to a value with the SAME folded key on the SAME rowid succeeds.
        assert_exec_parity(
            &conn,
            &stock,
            "UPDATE names SET n = 'ONE' WHERE n = 'one'",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // INSERT OR REPLACE replaces the colliding row ('ONE' -> 'One').
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT OR REPLACE INTO names(n) VALUES('One')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // INSERT OR REPLACE conflicting on rowid must remove the replaced row's old
        // expression-index entry ('two') so inserting 'TWO' afterward succeeds.
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT OR REPLACE INTO names(id, n) VALUES(2, 'four')",
            false,
            ctx,
        )
        .await;
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('TWO')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // UPDATE OR REPLACE replaces the colliding row ('four') with the updated row ('Four').
        assert_exec_parity(
            &conn,
            &stock,
            "UPDATE OR REPLACE names SET n = 'Four' WHERE n = 'three'",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // Explicit savepoint and transaction rollback around TEMP expression-index DML & DDL.
        assert_exec_parity(&conn, &stock, "BEGIN", false, ctx).await;
        assert_exec_parity(&conn, &stock, "SAVEPOINT sp1", false, ctx).await;
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('five')",
            false,
            ctx,
        )
        .await;
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('FIVE')",
            false,
            ctx,
        )
        .await;
        assert_exec_parity(&conn, &stock, "ROLLBACK TO sp1", false, ctx).await;
        // 'five' was rolled back, so inserting 'FIVE' now succeeds!
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('FIVE')",
            false,
            ctx,
        )
        .await;
        assert_exec_parity(&conn, &stock, "ROLLBACK", false, ctx).await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;
        // After full ROLLBACK, 'five' is absent and can be inserted cleanly.
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO names(n) VALUES('five')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "SELECT n FROM names ORDER BY n",
            false,
            ctx,
        )
        .await;

        // Rolling back a CREATE UNIQUE INDEX inside a transaction restores pre-DDL state.
        assert_exec_parity(&conn, &stock, "BEGIN", false, ctx).await;
        assert_exec_parity(
            &conn,
            &stock,
            "CREATE UNIQUE INDEX temp.folded_len ON names(length(n), lower(n))",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "PRAGMA temp.index_list('names')",
            false,
            ctx,
        )
        .await;
        assert_exec_parity(&conn, &stock, "ROLLBACK", false, ctx).await;
        assert_query_parity(
            &conn,
            &stock,
            "PRAGMA temp.index_list('names')",
            false,
            ctx,
        )
        .await;

        // 3. Collation + Partial WHERE predicate + Composite NULL semantics.
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let ctx = "partial_collation_and_composite_nulls";

        for sql in [
            "CREATE TEMP TABLE items(a TEXT, b INTEGER, active INTEGER)",
            "INSERT INTO items VALUES('one', 1, 0),('One', 1, 0),('one  ', 1, 1)",
            "CREATE UNIQUE INDEX temp.active_folded ON items(lower(a) COLLATE RTRIM, b) WHERE active = 1",
            // Inactive duplicates do not enter the partial index.
            "INSERT INTO items VALUES('ONE', 1, 0)",
            // Active duplicate collides under lower(a) COLLATE RTRIM!
            "INSERT INTO items VALUES('one', 1, 1)",
            "INSERT OR IGNORE INTO items VALUES('ONE   ', 1, 1),('two', 1, 1)",
            // NULL component in composite key does not collide even when active = 1.
            "INSERT INTO items VALUES('one', NULL, 1),('One', NULL, 1)",
            // Activating an inactive colliding row must fail and leave active = 0.
            "UPDATE items SET active = 1 WHERE a = 'One' AND b = 1",
        ] {
            assert_exec_parity(&conn, &stock, sql, false, ctx).await;
        }
        assert_query_parity(
            &conn,
            &stock,
            "SELECT a, b, active FROM items ORDER BY active, a, b",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "PRAGMA temp.index_list('items')",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "PRAGMA temp.index_xinfo('active_folded')",
            false,
            ctx,
        )
        .await;

        // Deactivating the indexed row frees the key so the previously colliding row can activate.
        for sql in [
            "UPDATE items SET active = 0 WHERE a = 'one  ' AND b = 1",
            "UPDATE items SET active = 1 WHERE a = 'One' AND b = 1",
        ] {
            assert_exec_parity(&conn, &stock, sql, false, ctx).await;
        }
        assert_query_parity(
            &conn,
            &stock,
            "SELECT a, b, active FROM items ORDER BY active, a, b",
            false,
            ctx,
        )
        .await;

        // Dropping the index lifts enforcement.
        assert_exec_parity(&conn, &stock, "DROP INDEX temp.active_folded", false, ctx).await;
        assert_exec_parity(
            &conn,
            &stock,
            "INSERT INTO items VALUES('ONE', 1, 1)",
            false,
            ctx,
        )
        .await;
        assert_query_parity(
            &conn,
            &stock,
            "PRAGMA temp.index_list('items')",
            false,
            ctx,
        )
        .await;
    });
}

#[test]
fn temp_unique_expression_index_isolation_and_nondeterministic_rejection() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let native_path = dir.path().join("native.db");
        let stock_path = dir.path().join("stock.db");
        let native_str = native_path.to_str().unwrap();

        let conn1 = Connection::open(native_str).await.unwrap();
        let stock1 = rusqlite::Connection::open(&stock_path).unwrap();

        // Create same table name in main (unindexed).
        assert_exec_parity(
            &conn1,
            &stock1,
            "CREATE TABLE names(n TEXT)",
            false,
            "main_setup",
        )
        .await;
        assert_exec_parity(
            &conn1,
            &stock1,
            "INSERT INTO main.names VALUES('alpha'),('Alpha')",
            false,
            "main_duplicates_allowed",
        )
        .await;

        // Create TEMP table with same name on conn1 + UNIQUE expression index on TEMP.
        assert_exec_parity(
            &conn1,
            &stock1,
            "CREATE TEMP TABLE names(n TEXT)",
            false,
            "conn1_temp_setup",
        )
        .await;
        assert_exec_parity(
            &conn1,
            &stock1,
            "INSERT INTO temp.names VALUES('one')",
            false,
            "conn1_temp_seed",
        )
        .await;
        assert_exec_parity(
            &conn1,
            &stock1,
            "CREATE UNIQUE INDEX temp.folded ON names(lower(n))",
            false,
            "conn1_temp_index",
        )
        .await;

        // Negative coverage: nondeterministic functions must stay rejected on TEMP
        // (both in the key expression and in the partial WHERE predicate).
        for bad_sql in [
            "CREATE UNIQUE INDEX temp.bad_rand ON names(random())",
            "CREATE UNIQUE INDEX temp.bad_where ON names(lower(n)) WHERE random() > 0",
        ] {
            let stock_err = stock1.execute(bad_sql, []).unwrap_err();
            let native_err = conn1
                .execute(bad_sql)
                .await
                .unwrap_err();
            assert!(
                native_err
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("non-deterministic"),
                "expected non-deterministic rejection for `{bad_sql}`, got {native_err} (stock: {stock_err})"
            );
        }
        assert_query_parity(
            &conn1,
            &stock1,
            "PRAGMA temp.index_list('names')",
            false,
            "after_nondeterministic_rejection",
        )
        .await;

        // conn1 enforces temp.folded on temp.names, while main.names stays unindexed.
        assert_exec_parity(
            &conn1,
            &stock1,
            "INSERT OR IGNORE INTO temp.names VALUES('One'),('two')",
            false,
            "conn1_temp_enforced",
        )
        .await;
        assert_exec_parity(
            &conn1,
            &stock1,
            "INSERT INTO main.names VALUES('beta'),('Beta')",
            false,
            "conn1_main_unindexed",
        )
        .await;
        assert_query_parity(
            &conn1,
            &stock1,
            "SELECT n FROM temp.names ORDER BY n",
            false,
            "conn1_temp_rows",
        )
        .await;
        assert_query_parity(
            &conn1,
            &stock1,
            "SELECT n FROM main.names ORDER BY n",
            false,
            "conn1_main_rows",
        )
        .await;

        // Second connection on the same database has completely isolated TEMP schema.
        let conn2 = Connection::open(native_str).await.unwrap();
        let stock2 = rusqlite::Connection::open(&stock_path).unwrap();
        assert_exec_parity(
            &conn2,
            &stock2,
            "CREATE TEMP TABLE names(n TEXT)",
            false,
            "conn2_temp_setup",
        )
        .await;
        assert_exec_parity(
            &conn2,
            &stock2,
            "INSERT INTO temp.names VALUES('one'),('One')",
            false,
            "conn2_temp_no_index",
        )
        .await;
        assert_query_parity(
            &conn2,
            &stock2,
            "SELECT n FROM temp.names ORDER BY n",
            false,
            "conn2_temp_rows",
        )
        .await;
        assert_query_parity(
            &conn2,
            &stock2,
            "PRAGMA temp.index_list('names')",
            false,
            "conn2_temp_index_list",
        )
        .await;
        assert_query_parity(
            &conn2,
            &stock2,
            "PRAGMA main.index_list('names')",
            false,
            "conn2_main_index_list",
        )
        .await;

        // Closing conn1 drops its TEMP schema and index; a fresh connection sees only main.names.
        drop(conn1);
        drop(stock1);
        drop(conn2);
        drop(stock2);

        let conn3 = Connection::open(native_str).await.unwrap();
        let stock3 = rusqlite::Connection::open(&stock_path).unwrap();
        assert_query_parity(
            &conn3,
            &stock3,
            "SELECT n FROM names ORDER BY n",
            false,
            "conn3_main_rows_after_close",
        )
        .await;
        assert_query_parity(
            &conn3,
            &stock3,
            "PRAGMA temp.index_list('names')",
            false,
            "conn3_temp_index_list_after_close",
        )
        .await;
        assert_exec_parity(
            &conn3,
            &stock3,
            "INSERT INTO names VALUES('one'),('One')",
            false,
            "conn3_main_unindexed_after_close",
        )
        .await;
        assert_query_parity(
            &conn3,
            &stock3,
            "SELECT n FROM names ORDER BY n",
            false,
            "conn3_main_rows_final",
        )
        .await;
    });
}
