//! bd-b0rs4: SQLite's decimal extension (`ext/misc/decimal.c`) through the
//! connection path.
//!
//! `decimal_sum` is an aggregate (whole table and per group) and a window
//! function (a sliding frame uses its inverse). `decimal(X, N)` and
//! `decimal_exp(X, N)` round to N significant digits. A NULL operand of
//! `decimal_add` is SQLITE_NOMEM ("out of memory"), which fails the statement
//! and leaves the open transaction alone.
//!
//! Expected values are the SQLite 3.54.1 shell's (sqlite-amalgamation-3540100
//! shell.c, which compiles ext/misc/decimal.c), oracle probes t187 p13 and p14,
//! 2026-12-07. The tables are file-backed so GROUP BY runs through the VDBE.
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn text(value: &str) -> SqliteValue {
    SqliteValue::Text(value.into())
}

async fn rows(conn: &Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .iter()
        .map(|row| row.values().to_vec())
        .collect()
}

#[test]
fn decimal_sum_as_aggregate_group_and_window_matches_stock_bd_b0rs4() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("decimal_sum.db");
        let conn = Connection::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        conn.execute("CREATE TABLE t(g INTEGER, i INTEGER, v)")
            .await
            .unwrap();
        conn.execute(
            "INSERT INTO t VALUES (1, 1, '1.1'), (1, 2, '2.20'), (2, 3, '-3'), \
             (3, 4, NULL), (3, 5, NULL)",
        )
        .await
        .unwrap();

        // p13 e01-e05.
        assert_eq!(
            rows(
                &conn,
                "SELECT decimal_sum(x) FROM \
                 (SELECT '0.10' x UNION ALL SELECT '0.2' UNION ALL SELECT '-0.30')"
            )
            .await,
            [[text("0.00")]]
        );
        assert_eq!(
            rows(
                &conn,
                "SELECT decimal_sum(x) FROM (SELECT 1.5 x UNION ALL SELECT 'abc' UNION ALL SELECT 2)"
            )
            .await,
            [[text("3.5")]]
        );
        assert_eq!(
            rows(
                &conn,
                "SELECT typeof(decimal_sum(x)), decimal_sum(x) FROM \
                 (SELECT 99999999999999999999 x UNION ALL SELECT 1)"
            )
            .await,
            [[text("text"), text("100000000000000000001")]]
        );
        // All-NULL input sums to 0; no rows at all is NULL.
        assert_eq!(
            rows(&conn, "SELECT decimal_sum(v) FROM t WHERE g = 3").await,
            [[text("0")]]
        );
        assert_eq!(
            rows(&conn, "SELECT decimal_sum(v) FROM t WHERE g = 9").await,
            [[SqliteValue::Null]]
        );

        // p13 e06, from a stored table.
        assert_eq!(
            rows(
                &conn,
                "SELECT g, decimal_sum(v) FROM t WHERE g < 3 GROUP BY g ORDER BY g"
            )
            .await,
            [
                [SqliteValue::Integer(1), text("3.30")],
                [SqliteValue::Integer(2), text("-3")],
            ]
        );

        // p13 w01: the two-row frame drops '0.1' at i=3 and '0.25' at i=4
        // through the inverse; the fraction length of 0.25 stays.
        assert_eq!(
            rows(
                &conn,
                "SELECT i, decimal_sum(v) OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
                 FROM (SELECT 1 i, '0.1' v UNION ALL SELECT 2, '0.25' UNION ALL SELECT 3, NULL \
                 UNION ALL SELECT 4, '1') ORDER BY i"
            )
            .await,
            [
                [SqliteValue::Integer(1), text("0.1")],
                [SqliteValue::Integer(2), text("0.35")],
                [SqliteValue::Integer(3), text("0.25")],
                [SqliteValue::Integer(4), text("1.00")],
            ]
        );
        // p13 w02: a running sum.
        assert_eq!(
            rows(
                &conn,
                "SELECT i, decimal_sum(v) OVER (ORDER BY i) FROM \
                 (SELECT 1 i, '0.1' v UNION ALL SELECT 2, '0.25' UNION ALL SELECT 3, '-0.35') \
                 ORDER BY i"
            )
            .await,
            [
                [SqliteValue::Integer(1), text("0.1")],
                [SqliteValue::Integer(2), text("0.35")],
                [SqliteValue::Integer(3), text("0.00")],
            ]
        );
    });
}

#[test]
fn decimal_rounding_and_stock_digit_layout_through_sql_bd_b0rs4() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        // p13/p15 rows: every fraction digit given is kept, X rounds to N
        // significant digits, a REAL expands exactly.
        assert_eq!(
            rows(
                &conn,
                "SELECT decimal('1.10'), decimal('1234.5678', 3), decimal_exp('1234.5678', 3), \
                 decimal('999.5', 3), decimal_exp(1.1, 4), decimal(47.49), \
                 decimal_add('123.450', '0.55'), decimal_mul('1.50', '2.0'), \
                 decimal_cmp('1e-1', '0.1'), decimal_pow2(10)"
            )
            .await,
            [[
                text("1.10"),
                text("1230.0000"),
                text("+1.23e+03"),
                text("1000.0"),
                text("+1.1e+00"),
                text("47.49000000000000198951966012828052043914794921875"),
                text("124.000"),
                text("3.0"),
                SqliteValue::Integer(1),
                text("+1.024e+03"),
            ]]
        );
    });
}

#[test]
fn decimal_out_of_memory_fails_the_statement_not_the_transaction_bd_b0rs4() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("decimal_nomem.db");
        let conn = Connection::open(path.to_string_lossy().as_ref())
            .await
            .unwrap();
        // p14: stock prints "out of memory" for the SELECT, then counts 2 rows
        // inside the still-open transaction and commits them.
        conn.execute("CREATE TABLE t(x)").await.unwrap();
        conn.execute("INSERT INTO t VALUES (1)").await.unwrap();
        conn.execute("BEGIN").await.unwrap();
        conn.execute("INSERT INTO t VALUES (2)").await.unwrap();
        let error = conn
            .query("SELECT decimal_add(NULL, '1')")
            .await
            .expect_err("stock reports SQLITE_NOMEM for a NULL decimal_add operand");
        assert!(
            error.to_string().contains("out of memory"),
            "expected stock's out-of-memory error, got {error}"
        );
        assert_eq!(
            rows(&conn, "SELECT count(*) FROM t").await,
            [[SqliteValue::Integer(2)]]
        );
        // The connection keeps working, and decimal_sub with a NULL
        // subtrahend is NULL, not an error.
        assert_eq!(
            rows(
                &conn,
                "SELECT decimal_add('1', '2'), decimal_sub(NULL, NULL)"
            )
            .await,
            [[text("3"), SqliteValue::Null]]
        );
        conn.execute("COMMIT").await.unwrap();
        assert_eq!(
            rows(&conn, "SELECT count(*) FROM t").await,
            [[SqliteValue::Integer(2)]]
        );
    });
}
