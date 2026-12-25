//! bd-agg-rowid-range-residual: `SELECT COUNT(*)/SUM(...) FROM t WHERE <rowid> <range> AND <residual>`
//! seeks the rowid range on the table b-tree (a SUPERSET of the matching rows) and re-applies the whole
//! (placeholder-free) WHERE as a residual filter per row, instead of full-scanning. Works for SUM (via
//! codegen_select_aggregate) and COUNT(*) (which yields out of codegen_select_count_star when the range
//! carries a residual). HARD GATE: byte-identical to C SQLite across residual eq/range/IN/`<>`, one- and
//! two-sided rowid ranges, absent ranges (→ COUNT=0 / SUM=NULL), COALESCE, and both aggregates. Opcode
//! gate: the range seeks the table (Seek*); the residual is enforced by the filter, not dropped.

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(_) => "blob".to_owned(),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render).collect())
        .collect()
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn.prepare(sql).unwrap();
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(match row.get_unwrap::<_, rusqlite::types::Value>(i) {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f:?}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(_) => "blob".to_owned(),
            });
        }
        Ok(out)
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

async fn has_op(conn: &Connection, sql: &str, want: &str) -> bool {
    conn.query(&format!("EXPLAIN {sql}"))
        .await
        .unwrap()
        .iter()
        .any(
            |row| matches!(row.values().get(1), Some(SqliteValue::Text(op)) if op.to_string() == want),
        )
}

#[test]
fn agg_rowid_range_residual_matches_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("frank");
        let r = rusqlite::Connection::open_in_memory().expect("sqlite");
        let ddl = "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, y INTEGER);";
        f.execute(ddl).await.unwrap();
        r.execute_batch(ddl).unwrap();
        for i in 1..=1000_i64 {
            let stmt = format!("INSERT INTO t VALUES ({i}, {}, {});", i % 10, i % 3);
            f.execute(&stmt).await.unwrap();
            r.execute_batch(&stmt).unwrap();
        }

        for sql in [
            // Rowid range + residual, both aggregates.
            "SELECT COUNT(*) FROM t WHERE id > 500 AND x = 5",
            "SELECT SUM(x) FROM t WHERE id > 500 AND x = 5",
            "SELECT COUNT(*) FROM t WHERE id BETWEEN 100 AND 400 AND x > 3",
            "SELECT SUM(x) FROM t WHERE id >= 100 AND id <= 300 AND x <> 5",
            "SELECT COUNT(*) FROM t WHERE id < 200 AND x IN (2, 5, 8)",
            "SELECT COUNT(*) FROM t WHERE id > 100 AND id < 900 AND y = 1",
            // Multiple residuals.
            "SELECT COUNT(*) FROM t WHERE id > 100 AND x = 5 AND y = 2",
            // Absent range -> COUNT=0 / SUM=NULL, and COALESCE.
            "SELECT COUNT(*) FROM t WHERE id > 100000 AND x = 5",
            "SELECT SUM(x) FROM t WHERE id < 0 AND x = 5",
            "SELECT COALESCE(SUM(x), -1) FROM t WHERE id < 0 AND x = 5",
            // MIN/MAX riding the same seek.
            "SELECT MIN(x), MAX(x) FROM t WHERE id BETWEEN 100 AND 400 AND x > 1",
            // Residual-free rowid range still works (regression).
            "SELECT COUNT(*) FROM t WHERE id > 500",
            "SELECT SUM(x) FROM t WHERE id BETWEEN 100 AND 400",
        ] {
            assert_eq!(
                frank_rows(&f, sql).await,
                sqlite_rows(&r, sql),
                "diverged: `{sql}`"
            );
        }

        // Opcode gate: the rowid range seeks the table (SeekGT for `id > c`), residual enforced by filter.
        assert!(
            has_op(
                &f,
                "SELECT COUNT(*) FROM t WHERE id > 500 AND x = 5",
                "SeekGT"
            )
            .await,
            "COUNT(*) rowid range + residual must seek the range (SeekGT)"
        );
        assert!(
            has_op(
                &f,
                "SELECT SUM(x) FROM t WHERE id > 500 AND x = 5",
                "SeekGT"
            )
            .await,
            "SUM rowid range + residual must seek the range (SeekGT)"
        );
        // A bound parameter in the RESIDUAL keeps the seek.
        assert!(
            has_op(
                &f,
                "SELECT COUNT(*) FROM t WHERE id > 500 AND x = ?",
                "SeekGT"
            )
            .await,
            "rowid range (literal bound) + parameterized residual must still seek the range"
        );
        // So does one that bounds the rowid (bd-w4pr1.38.38), whatever type its value has.
        use rusqlite::types::Value;
        for sql in [
            "SELECT COUNT(*) FROM t WHERE id > ? AND x = 5",
            "SELECT SUM(x + y) FROM t WHERE id > ? AND x > 5",
        ] {
            assert!(
                has_op(&f, sql, "SeekGT").await,
                "a parameterized rowid bound must seek the range: `{sql}`"
            );
            for (bound, stock_bound) in [
                (SqliteValue::Integer(500), Value::Integer(500)),
                (SqliteValue::Integer(-3), Value::Integer(-3)),
                (SqliteValue::Integer(i64::MAX), Value::Integer(i64::MAX)),
                (SqliteValue::Float(499.5), Value::Real(499.5)),
                (
                    SqliteValue::Text("500".into()),
                    Value::Text("500".to_owned()),
                ),
                (SqliteValue::Text("x".into()), Value::Text("x".to_owned())),
                (SqliteValue::Null, Value::Null),
            ] {
                let ours = f
                    .query_with_params(sql, std::slice::from_ref(&bound))
                    .await
                    .unwrap();
                let stock: Option<i64> =
                    r.query_row(sql, [&stock_bound], |row| row.get(0)).unwrap();
                assert_eq!(
                    render(&ours[0].values()[0]),
                    stock.map_or_else(|| "NULL".to_owned(), |sum| sum.to_string()),
                    "diverged: `{sql}` with {bound:?}"
                );
            }
        }
    });
}
