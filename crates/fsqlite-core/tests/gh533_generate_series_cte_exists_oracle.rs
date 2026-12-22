//! GH#533: CTE flattening over `generate_series`, O(1) correlated `EXISTS`
//! bound pushdown, self-aliased table `EXISTS` memoization, and streaming
//! `generate_series` aggregation / `WHERE` bound narrowing.

use std::time::Instant;

use fsqlite_core::connection::Connection;
use fsqlite_error::Result;
use fsqlite_func::vtab::{
    ColumnContext, ErasedVtabInstance, IndexInfo, VirtualTable, VirtualTableCursor,
    VtabModuleFactory,
};
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

async fn fsq_rows(conn: &Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|err| panic!("fsqlite failed on `{sql}`: {err}"))
        .into_iter()
        .map(|row| row.values().to_vec())
        .collect()
}

fn stock_value(value: ValueRef<'_>) -> SqliteValue {
    match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8 fixture").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    }
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Vec<Vec<SqliteValue>> {
    let mut stmt = db
        .prepare(sql)
        .unwrap_or_else(|err| panic!("rusqlite prepare failed on `{sql}`: {err}"));
    let width = stmt.column_count();
    stmt.query_map([], |row| {
        (0..width).map(|i| row.get_ref(i).map(stock_value)).collect()
    })
    .unwrap_or_else(|err| panic!("rusqlite query failed on `{sql}`: {err}"))
    .collect::<std::result::Result<Vec<_>, _>>()
    .unwrap_or_else(|err| panic!("rusqlite row decode failed on `{sql}`: {err}"))
}

#[test]
fn gh533_four_reproducer_queries_correct_and_fast() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open fsqlite");

        let t1 = Instant::now();
        let r1 = fsq_rows(&conn, "SELECT count(*) FROM generate_series(1, 1000000);").await;
        assert_eq!(r1, vec![vec![SqliteValue::Integer(1_000_000)]]);
        assert!(
            t1.elapsed().as_secs_f64() < 2.0,
            "q1 took {:?}",
            t1.elapsed()
        );

        let t2 = Instant::now();
        let r2 = fsq_rows(
            &conn,
            "WITH t AS (SELECT value FROM generate_series(1, 1000000)) SELECT count(*) FROM t;",
        )
        .await;
        assert_eq!(r2, vec![vec![SqliteValue::Integer(1_000_000)]]);
        assert!(
            t2.elapsed().as_secs_f64() < 2.0,
            "q2 took {:?}",
            t2.elapsed()
        );

        let t3 = Instant::now();
        let r3 = fsq_rows(
            &conn,
            "WITH t AS (SELECT value FROM generate_series(1, 10000)) \
             SELECT count(*) FROM t WHERE EXISTS (SELECT 1 FROM t t1 WHERE t.value = t1.value);",
        )
        .await;
        assert_eq!(r3, vec![vec![SqliteValue::Integer(10_000)]]);
        assert!(
            t3.elapsed().as_secs_f64() < 2.0,
            "q3 took {:?}",
            t3.elapsed()
        );

        let t4 = Instant::now();
        let r4 = fsq_rows(
            &conn,
            "SELECT count(*) FROM generate_series(1, 10000) t \
             WHERE EXISTS (SELECT 1 FROM generate_series(1, 10000) t1 WHERE t.value = t1.value);",
        )
        .await;
        assert_eq!(r4, vec![vec![SqliteValue::Integer(10_000)]]);
        assert!(
            t4.elapsed().as_secs_f64() < 2.0,
            "q4 took {:?}",
            t4.elapsed()
        );
    });
}

#[test]
fn gh533_cte_flattening_star_aliases_expressions_and_hidden_column_rejection() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open fsqlite");

        // SELECT * CTE flattens to expose `value` without exposing hidden columns.
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT * FROM generate_series(1, 1000000)) SELECT count(*) FROM t;"
            )
            .await,
            vec![vec![SqliteValue::Integer(1_000_000)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT * FROM generate_series(1, 5)) \
                 SELECT count(*), sum(value), min(value), max(value) FROM t;"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(5),
                SqliteValue::Integer(15),
                SqliteValue::Integer(1),
                SqliteValue::Integer(5),
            ]]
        );
        // Negative case: hidden columns (`start`, `stop`, `step`) MUST remain
        // unreachable through `SELECT *`.
        assert!(
            conn.query("WITH t AS (SELECT * FROM generate_series(1, 5)) SELECT start FROM t;")
                .await
                .is_err(),
            "hidden `start` column must not leak through flattened `SELECT *`"
        );

        // Column aliases, expressions, inner WHERE, negative step, step=0, empty range.
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t(x) AS (SELECT value FROM generate_series(1, 5)) SELECT count(*), sum(x) FROM t;"
            )
            .await,
            vec![vec![SqliteValue::Integer(5), SqliteValue::Integer(15)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value * 2 AS v FROM generate_series(1, 5)) SELECT count(*), sum(v) FROM t;"
            )
            .await,
            vec![vec![SqliteValue::Integer(5), SqliteValue::Integer(30)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value FROM generate_series(1, 10) WHERE value > 3) \
                 SELECT count(*), sum(value) FROM t;"
            )
            .await,
            vec![vec![SqliteValue::Integer(7), SqliteValue::Integer(49)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value FROM generate_series(10, 1, -3)) \
                 SELECT count(*), min(value), max(value) FROM t;"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(4),
                SqliteValue::Integer(1),
                SqliteValue::Integer(10),
            ]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value FROM generate_series(1, 5, 0)) \
                 SELECT count(*), min(value), max(value) FROM t;"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(5),
                SqliteValue::Integer(1),
                SqliteValue::Integer(5),
            ]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value FROM generate_series(10, 1, 1)) \
                 SELECT count(*), min(value), max(value) FROM t;"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(0),
                SqliteValue::Null,
                SqliteValue::Null,
            ]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS (SELECT value FROM generate_series(NULL, 10)) \
                 SELECT count(*), min(value), max(value) FROM t;"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(0),
                SqliteValue::Null,
                SqliteValue::Null,
            ]]
        );
        // Explicit MATERIALIZED hint must remain semantically identical.
        assert_eq!(
            fsq_rows(
                &conn,
                "WITH t AS MATERIALIZED (SELECT value FROM generate_series(1, 5)) \
                 SELECT count(*) FROM t WHERE EXISTS (SELECT 1 FROM t t1 WHERE t.value = t1.value);"
            )
            .await,
            vec![vec![SqliteValue::Integer(5)]]
        );
    });
}

#[test]
fn gh533_generate_series_exists_probe_edge_cases_and_affinities() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open fsqlite");

        // Non-aligned residue classes, negative steps, NOT EXISTS, range bounds.
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*) FROM generate_series(1, 20) t \
                 WHERE EXISTS (SELECT 1 FROM generate_series(2, 20, 3) t1 WHERE t1.value = t.value);"
            )
            .await,
            // 2, 5, 8, 11, 14, 17, 20 => 7 matches
            vec![vec![SqliteValue::Integer(7)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*) FROM generate_series(1, 20) t \
                 WHERE NOT EXISTS (SELECT 1 FROM generate_series(2, 20, 3) t1 WHERE t1.value = t.value);"
            )
            .await,
            vec![vec![SqliteValue::Integer(13)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*) FROM generate_series(1, 20) t \
                 WHERE EXISTS (SELECT 1 FROM generate_series(19, 1, -3) t1 WHERE t1.value = t.value);"
            )
            .await,
            // 19, 16, 13, 10, 7, 4, 1 => 7 matches
            vec![vec![SqliteValue::Integer(7)]]
        );
        // Compound inequality range with outer arithmetic: t1.value >= t.value AND t1.value < t.value + 2
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*) FROM generate_series(1, 10) t \
                 WHERE EXISTS (SELECT 1 FROM generate_series(1, 10, 3) t1 \
                               WHERE t1.value >= t.value AND t1.value < t.value + 2);"
            )
            .await,
            vec![vec![SqliteValue::Integer(7)]]
        );
        // Correlated bounds passed as generate_series arguments.
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*) FROM generate_series(1, 10) t \
                 WHERE EXISTS (SELECT 1 FROM generate_series(t.value, t.value + 4, 2) t1 WHERE t1.value = 6);"
            )
            .await,
            vec![vec![SqliteValue::Integer(3)]]
        );
        // Single-argument generate_series (default stop = u32::MAX) probed in O(1).
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT EXISTS (SELECT 1 FROM generate_series(1) gs WHERE gs.value = 500000);"
            )
            .await,
            vec![vec![SqliteValue::Integer(1)]]
        );
        // Boundary i64 values without overflow.
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*), min(value), max(value) \
                 FROM generate_series(9223372036854775805, 9223372036854775807, 2);"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(2),
                SqliteValue::Integer(i64::MAX - 2),
                SqliteValue::Integer(i64::MAX),
            ]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT count(*), min(value), max(value) \
                 FROM generate_series(-9223372036854775806, -9223372036854775808, -2);"
            )
            .await,
            vec![vec![
                SqliteValue::Integer(2),
                SqliteValue::Integer(i64::MIN),
                SqliteValue::Integer(i64::MIN + 2),
            ]]
        );

        // Affinity parity (matching live stock SQLite 3.46.1):
        // `generate_series.value` has declared BLOB (NONE) affinity.
        conn.execute(
            "CREATE TABLE u_text(v TEXT); INSERT INTO u_text VALUES ('5'), ('05'), ('abc'), (NULL);",
        )
        .await
        .expect("seed u_text");
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT v, EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value = u_text.v), \
                           EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value < u_text.v), \
                           EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value > u_text.v) \
                 FROM u_text ORDER BY rowid;"
            )
            .await,
            vec![
                vec![
                    SqliteValue::Text("5".into()),
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(1),
                    SqliteValue::Integer(0),
                ],
                vec![
                    SqliteValue::Text("05".into()),
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(1),
                    SqliteValue::Integer(0),
                ],
                vec![
                    SqliteValue::Text("abc".into()),
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(1),
                    SqliteValue::Integer(0),
                ],
                vec![
                    SqliteValue::Null,
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(0),
                    SqliteValue::Integer(0),
                ],
            ]
        );

        conn.execute(
            "CREATE TABLE u_mixed(v); INSERT INTO u_mixed VALUES (5), ('5'), (5.0), (5.5), (X'35'), (NULL);",
        )
        .await
        .expect("seed u_mixed");
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT typeof(v), EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value = u_mixed.v) \
                 FROM u_mixed ORDER BY rowid;"
            )
            .await,
            vec![
                vec![SqliteValue::Text("integer".into()), SqliteValue::Integer(1)],
                vec![SqliteValue::Text("text".into()), SqliteValue::Integer(0)],
                vec![SqliteValue::Text("real".into()), SqliteValue::Integer(1)],
                vec![SqliteValue::Text("real".into()), SqliteValue::Integer(0)],
                vec![SqliteValue::Text("blob".into()), SqliteValue::Integer(0)],
                vec![SqliteValue::Text("null".into()), SqliteValue::Integer(0)],
            ]
        );

        // Negative case: empty range MUST still report prepare-time error for
        // nonexistent column in WHERE/EXISTS.
        assert!(
            conn.query(
                "SELECT count(*) FROM generate_series(10, 1) t \
                 WHERE EXISTS (SELECT 1 FROM generate_series(1, 5) t1 WHERE t.no_such_col = t1.value);"
            )
            .await
            .is_err(),
            "empty generate_series must still validate WHERE/EXISTS column references"
        );
    });
}

#[test]
fn gh533_where_bound_pushdown_and_self_table_exists_oracle() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open fsqlite");
        let stock = rusqlite::Connection::open_in_memory().expect("open rusqlite");

        // Non-aggregate WHERE bound pushdown over 1,000,000 rows.
        let t = Instant::now();
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT value FROM generate_series(1, 1000000) WHERE value = 500000;"
            )
            .await,
            vec![vec![SqliteValue::Integer(500_000)]]
        );
        assert!(
            t.elapsed().as_secs_f64() < 1.0,
            "WHERE value = 500000 took {:?}",
            t.elapsed()
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT value FROM generate_series(1, 1000000, 3) \
                 WHERE value BETWEEN 100000 AND 100009 ORDER BY value;"
            )
            .await,
            vec![
                vec![SqliteValue::Integer(100_000)],
                vec![SqliteValue::Integer(100_003)],
                vec![SqliteValue::Integer(100_006)],
                vec![SqliteValue::Integer(100_009)],
            ]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT value FROM generate_series(10, 1, -3) WHERE value = 5;"
            )
            .await,
            Vec::<Vec<SqliteValue>>::new()
        );

        // Self-aliased base-table correlated EXISTS oracle parity + O(N) speed.
        let setup = "CREATE TABLE u(id INTEGER PRIMARY KEY, val INTEGER); \
                     INSERT INTO u VALUES (1, 10), (2, 20), (3, 10), (4, NULL), (5, 30);";
        conn.execute(setup).await.expect("seed fsq u");
        stock.execute_batch(setup).expect("seed stock u");

        for sql in [
            "SELECT count(*) FROM u WHERE EXISTS (SELECT 1 FROM u u1 WHERE u.val = u1.val);",
            "SELECT id FROM u WHERE EXISTS (SELECT 1 FROM u u1 WHERE u.val = u1.val) ORDER BY id;",
            "SELECT id FROM u WHERE NOT EXISTS (SELECT 1 FROM u u1 WHERE u.val = u1.val) ORDER BY id;",
            "SELECT count(*) FROM u WHERE EXISTS (SELECT 1 FROM u u1 WHERE u1.val = u1.val);",
        ] {
            assert_eq!(
                fsq_rows(&conn, sql).await,
                stock_rows(&stock, sql),
                "sql={sql}"
            );
        }
        // Negative scope check: `u.val` is hidden when `FROM u u1` has no outer `u`.
        assert!(
            conn.query("SELECT 1 FROM u u1 WHERE u.val = 10;")
                .await
                .is_err(),
            "aliased inner table must hide its original name"
        );
        assert!(stock.prepare("SELECT 1 FROM u u1 WHERE u.val = 10;").is_err());
    });
}

struct ShadowGenerateSeriesTable;
struct ShadowGenerateSeriesCursor {
    emitted: bool,
}

impl VirtualTable for ShadowGenerateSeriesTable {
    type Cursor = ShadowGenerateSeriesCursor;

    fn connect(_cx: &Cx, _args: &[&str]) -> Result<Self> {
        Ok(Self)
    }

    fn best_index(&self, _info: &mut IndexInfo) -> Result<()> {
        Ok(())
    }

    fn open(&self) -> Result<Self::Cursor> {
        Ok(ShadowGenerateSeriesCursor { emitted: false })
    }
}

impl VirtualTableCursor for ShadowGenerateSeriesCursor {
    fn filter(
        &mut self,
        _cx: &Cx,
        _idx_num: i32,
        _idx_str: Option<&str>,
        _args: &[SqliteValue],
    ) -> Result<()> {
        self.emitted = false;
        Ok(())
    }

    fn next(&mut self, _cx: &Cx) -> Result<()> {
        self.emitted = true;
        Ok(())
    }

    fn eof(&self) -> bool {
        self.emitted
    }

    fn column(&self, ctx: &mut ColumnContext, col: i32) -> Result<()> {
        if col == 0 {
            ctx.set_value(SqliteValue::Integer(999));
        } else {
            ctx.set_value(SqliteValue::Null);
        }
        Ok(())
    }

    fn rowid(&self) -> Result<i64> {
        Ok(1)
    }
}

struct ShadowGenerateSeriesFactory;

impl VtabModuleFactory for ShadowGenerateSeriesFactory {
    fn create(&self, cx: &Cx, args: &[&str]) -> Result<Box<dyn ErasedVtabInstance>> {
        Ok(Box::new(ShadowGenerateSeriesTable::connect(cx, args)?))
    }

    fn connect(&self, cx: &Cx, args: &[&str]) -> Result<Box<dyn ErasedVtabInstance>> {
        Ok(Box::new(ShadowGenerateSeriesTable::connect(cx, args)?))
    }

    fn column_info(&self, _args: &[&str]) -> Vec<(String, char)> {
        vec![("value".to_owned(), 'B')]
    }
}

#[test]
fn gh533_custom_overridden_generate_series_module_bypasses_builtin_fast_paths() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open fsqlite");
        conn.register_module("generate_series", Box::new(ShadowGenerateSeriesFactory));

        // Must observe the custom module's single row (999), never the builtin series 1..=10.
        assert_eq!(
            fsq_rows(&conn, "SELECT count(*) FROM generate_series(1, 10);").await,
            vec![vec![SqliteValue::Integer(1)]]
        );
        assert_eq!(
            fsq_rows(
                &conn,
                "SELECT EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value = 999), \
                        EXISTS (SELECT 1 FROM generate_series(1, 10) gs WHERE gs.value = 5);"
            )
            .await,
            vec![vec![SqliteValue::Integer(1), SqliteValue::Integer(0)]]
        );
    });
}
