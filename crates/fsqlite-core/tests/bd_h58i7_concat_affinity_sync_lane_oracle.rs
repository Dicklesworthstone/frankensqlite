//! bd-h58i7 / bd-w4pr1.13 (LA v2) stock-compared oracle keeper:
//! verifies `Opcode::Concat` and `Opcode::Affinity` (plus `FusedLiteralResultRow`)
//! against live stock SQLite (`rusqlite` 3.54.1) across every SQLite storage-class
//! pair (NULL, INTEGER, REAL, TEXT, BLOB, including `-0.0` and large-integer edges)
//! and every column affinity (`INTEGER`, `NUMERIC`, `REAL`, `TEXT`, `BLOB`),
//! executed BOTH in-lane (default synchronous lane, `hot_lane_single_step == false`)
//! and out-of-lane (metrics enabled, `hot_lane_single_step == true`).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use fsqlite_vdbe::engine::set_vdbe_metrics_thread_override;

struct MetricsOverrideGuard;

impl MetricsOverrideGuard {
    fn set(enabled: bool) -> Self {
        set_vdbe_metrics_thread_override(Some(enabled));
        Self
    }
}

impl Drop for MetricsOverrideGuard {
    fn drop(&mut self) {
        set_vdbe_metrics_thread_override(None);
    }
}

async fn fsql_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    let rows = conn.query(sql).await.unwrap_or_else(|e| {
        panic!("fsqlite query failed for `{sql}`: {e}");
    });
    rows.into_iter()
        .map(|r| {
            r.values()
                .iter()
                .map(|v| match v {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(i) => format!("I:{i}"),
                    SqliteValue::Float(f) => format!("R:{:#018x}:{f}", f.to_bits()),
                    SqliteValue::Text(s) => format!("T:{s}"),
                    SqliteValue::Blob(b) => format!("B:{b:02x?}"),
                })
                .collect()
        })
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn.prepare(sql).unwrap_or_else(|e| {
        panic!("stock prepare failed for `{sql}`: {e}");
    });
    let ncols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(ncols);
        for i in 0..ncols {
            let v = row.get_ref(i)?;
            let s = match v {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(n) => format!("I:{n}"),
                rusqlite::types::ValueRef::Real(f) => format!("R:{:#018x}:{f}", f.to_bits()),
                rusqlite::types::ValueRef::Text(b) => {
                    format!("T:{}", String::from_utf8_lossy(b))
                }
                rusqlite::types::ValueRef::Blob(b) => format!("B:{b:02x?}"),
            };
            out.push(s);
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock query failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock row decode"))
    .collect()
}

async fn assert_parity(mode: &str, fsql: &Connection, stock: &rusqlite::Connection, sql: &str) {
    let got = fsql_rows(fsql, sql).await;
    let exp = stock_rows(stock, sql);
    assert_eq!(got, exp, "[{mode}] stock parity mismatch for `{sql}`");
}

async fn run_matrix_in_mode(mode: &str, metrics_enabled: bool) {
    let _guard = MetricsOverrideGuard::set(metrics_enabled);
    let fsql = Connection::open(":memory:")
        .await
        .expect("open fsqlite :memory:");
    let stock = rusqlite::Connection::open_in_memory().expect("open stock :memory:");

    let setup_stmts = [
        "CREATE TABLE vals (id INTEGER PRIMARY KEY, v);",
        "INSERT INTO vals VALUES (1, NULL);",
        "INSERT INTO vals VALUES (2, 0);",
        "INSERT INTO vals VALUES (3, -1);",
        "INSERT INTO vals VALUES (4, 42);",
        "INSERT INTO vals VALUES (5, 9223372036854775807);",
        "INSERT INTO vals VALUES (6, -9223372036854775808);",
        "INSERT INTO vals VALUES (7, 9007199254740993);",
        "INSERT INTO vals VALUES (8, 0.0);",
        "INSERT INTO vals VALUES (9, -0.0);",
        "INSERT INTO vals VALUES (10, 42.0);",
        "INSERT INTO vals VALUES (11, -42.0);",
        "INSERT INTO vals VALUES (12, 42.5);",
        "INSERT INTO vals VALUES (13, 9223372036854775808.0);",
        "INSERT INTO vals VALUES (14, -9223372036854775808.0);",
        "INSERT INTO vals VALUES (15, -9223372036854774784.0);",
        "INSERT INTO vals VALUES (16, 1e20);",
        "INSERT INTO vals VALUES (17, '');",
        "INSERT INTO vals VALUES (18, 'abc');",
        "INSERT INTO vals VALUES (19, '42');",
        "INSERT INTO vals VALUES (20, '42.0');",
        "INSERT INTO vals VALUES (21, '-0.0');",
        "INSERT INTO vals VALUES (22, '9223372036854775807');",
        "INSERT INTO vals VALUES (23, '9223372036854775808');",
        "INSERT INTO vals VALUES (24, '-9223372036854775808');",
        "INSERT INTO vals VALUES (25, '-9223372036854775809');",
        "INSERT INTO vals VALUES (26, 'utf8-é');",
        "INSERT INTO vals VALUES (27, X'');",
        "INSERT INTO vals VALUES (28, X'3432');",
        "INSERT INTO vals VALUES (29, X'00ff80');",
        "CREATE TABLE typed_aff (id INTEGER PRIMARY KEY, c_blob BLOB, c_text TEXT, c_num NUMERIC, c_int INTEGER, c_real REAL);",
        "CREATE TABLE bulk_t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, d NUMERIC);",
    ];
    for sql in setup_stmts {
        fsql.execute(sql).await.unwrap_or_else(|e| panic!("fsql `{sql}`: {e}"));
        stock.execute(sql, []).unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    }

    // 1. Full 28x28 Concat Cartesian product across every type pair, checking
    //    both storage type and exact byte representation via hex(CAST(... AS BLOB)).
    assert_parity(
        mode,
        &fsql,
        &stock,
        "SELECT a.id, b.id, typeof(a.v || b.v), hex(CAST((a.v || b.v) AS BLOB)) \
         FROM vals a CROSS JOIN vals b ORDER BY a.id, b.id;",
    )
    .await;

    // 2. Column affinities via INSERT ... SELECT (drives Opcode::Affinity in-lane
    //    for all 5 affinities across every edge input including 42.0, -0.0,
    //    9223372036854775808.0, -9223372036854775808.0, large integer strings, BLOBs).
    let insert_aff_sql = "INSERT INTO typed_aff(id, c_blob, c_text, c_num, c_int, c_real) \
                          SELECT id, v, v, v, v, v FROM vals ORDER BY id;";
    fsql.execute(insert_aff_sql).await.expect("fsql insert typed_aff");
    stock.execute(insert_aff_sql, []).expect("stock insert typed_aff");

    assert_parity(
        mode,
        &fsql,
        &stock,
        "SELECT id, \
                typeof(c_blob), hex(CAST(c_blob AS BLOB)), \
                typeof(c_text), hex(CAST(c_text AS BLOB)), \
                typeof(c_num), quote(c_num), \
                typeof(c_int), quote(c_int), \
                typeof(c_real), quote(c_real) \
         FROM typed_aff ORDER BY id;",
    )
    .await;

    // Explicit assertion that REAL-to-INTEGER affinity conversion actually ran
    // (catches the planted mutant that skips REAL->INTEGER in-lane).
    let real_to_int = fsql_rows(
        &fsql,
        "SELECT id, typeof(c_int), c_int, typeof(c_num), c_num \
         FROM typed_aff WHERE id IN (8, 9, 10, 11, 14, 15) ORDER BY id;",
    )
    .await;
    assert_eq!(
        real_to_int,
        vec![
            vec!["I:8", "T:integer", "I:0", "T:integer", "I:0"],
            vec!["I:9", "T:integer", "I:0", "T:integer", "I:0"],
            vec!["I:10", "T:integer", "I:42", "T:integer", "I:42"],
            vec!["I:11", "T:integer", "I:-42", "T:integer", "I:-42"],
            vec![
                "I:14",
                "T:real",
                "R:0xc3e0000000000000:-9223372036854776000",
                "T:real",
                "R:0xc3e0000000000000:-9223372036854776000"
            ],
            vec![
                "I:15",
                "T:integer",
                "I:-9223372036854774784",
                "T:integer",
                "I:-9223372036854774784"
            ],
        ],
        "[{mode}] REAL integral values must convert to INTEGER under INTEGER/NUMERIC affinity (and -2^63 must stay REAL)"
    );

    // 3. Bulk INSERT ... SELECT shape combining Concat + Affinity + MakeRecord + Insert
    //    across 232 rows (including REAL-to-INTEGER rows via exact integral floats).
    let bulk_sql = "INSERT INTO bulk_t(id, a, b, c, d) \
                    SELECT id, CAST(id AS REAL), 'row-' || id || '-' || (id * 1.5), id * 1.5, \
                           CASE WHEN id % 2 = 0 THEN CAST(id AS REAL) ELSE CAST(id AS REAL) + 0.5 END \
                    FROM (SELECT (a.id - 1) * 29 + b.id AS id FROM vals a CROSS JOIN vals b WHERE a.id <= 8);";
    fsql.execute(bulk_sql).await.expect("fsql insert bulk_t");
    stock.execute(bulk_sql, []).expect("stock insert bulk_t");

    assert_parity(
        mode,
        &fsql,
        &stock,
        "SELECT id, typeof(a), a, typeof(b), b, typeof(c), c, typeof(d), quote(d) \
         FROM bulk_t ORDER BY id;",
    )
    .await;

    // 4. Literal-only SELECT (exercises FusedLiteralResultRow in both lanes).
    assert_parity(mode, &fsql, &stock, "SELECT 1;").await;
    assert_parity(mode, &fsql, &stock, "SELECT 42;").await;
}

#[test]
fn test_bd_h58i7_concat_and_affinity_sync_lane_matches_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        run_matrix_in_mode("in-lane", false).await;
        run_matrix_in_mode("out-of-lane", true).await;
    });
}
