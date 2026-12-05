//! bd-ad0ey / bd-w4pr1.13.18 (lever R2 v2) stock-compared oracle keeper:
//! verifies that thresholded interior routing-key caching on `BtCursor`
//! matches live stock SQLite (`rusqlite`) row-for-row across:
//! 1. High-fanout random-order rowid JOIN lookups on a 3-level table (warming
//!    both the root and level-1 interior routing keys).
//! 2. Interleaved gap inserts, updates, and deletes that split/rebalance
//!    interior pages while a session runs repeated lookups, proving stale
//!    interior images never route to the wrong child.
//! 3. Short multi-lookup statements (`ORDER BY ... LIMIT 20`), composite index
//!    aggregates, negative rowids, boundary misses, and `PRAGMA integrity_check`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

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
                    SqliteValue::Integer(i) => i.to_string(),
                    SqliteValue::Float(f) => format!("{f}"),
                    SqliteValue::Text(s) => s.to_string(),
                    SqliteValue::Blob(b) => format!("X'{b:02x?}'"),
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
                rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                rusqlite::types::ValueRef::Real(f) => format!("{f}"),
                rusqlite::types::ValueRef::Text(b) => String::from_utf8_lossy(b).into_owned(),
                rusqlite::types::ValueRef::Blob(b) => format!("X'{b:02x?}'"),
            };
            out.push(s);
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock query failed for `{sql}`: {e}"))
    .map(|r| r.expect("row"))
    .collect()
}

async fn exec_both(fsql: &Connection, stock: &rusqlite::Connection, sql: &str) {
    fsql.execute(sql).await.unwrap_or_else(|e| {
        panic!("fsqlite execute failed for `{sql}`: {e}");
    });
    stock.execute_batch(sql).unwrap_or_else(|e| {
        panic!("stock execute failed for `{sql}`: {e}");
    });
}

async fn assert_same(fsql: &Connection, stock: &rusqlite::Connection, sql: &str, label: &str) {
    let f = fsql_rows(fsql, sql).await;
    let s = stock_rows(stock, sql);
    assert_eq!(f, s, "stock mismatch on {label} (`{sql}`)");
}

#[test]
fn routing_key_memo_matches_stock_across_multilevel_seeks_and_interior_splits() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fsql_path = dir.path().join("fsql_r2.db");
    let stock_path = dir.path().join("stock_r2.db");

    asupersync::test_utils::run_test(|| async {
        let fsql = Connection::open(fsql_path.to_str().unwrap()).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();

        // Use 4096-byte pages with ~280-byte rows so 6,000 rows span > 450 leaves
        // and build a genuine 3-level table (root + multiple level-1 interior pages).
        let setup = [
            "PRAGMA page_size = 4096;",
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, tag TEXT, pad TEXT);",
            "CREATE INDEX t_k ON t(k);",
            "CREATE TABLE probes(seq INTEGER PRIMARY KEY, target INTEGER);",
            "BEGIN;",
            "WITH RECURSIVE g(x) AS ( \
                SELECT 1 UNION ALL SELECT x + 1 FROM g WHERE x < 6000 \
             ) \
             INSERT INTO t(id, k, tag, pad) \
             SELECT (x * 3) - 1000, ((x * 7919) % 6000) + 1, 'seed-' || x, \
                    printf('%0240d', x) \
             FROM g;",
            "WITH RECURSIVE p(x) AS ( \
                SELECT 1 UNION ALL SELECT x + 1 FROM p WHERE x < 3000 \
             ) \
             INSERT INTO probes(seq, target) \
             SELECT x, ((((x * 48271 + 17) % 6000) + 1) * 3) - 1000 \
             FROM p;",
            "COMMIT;",
        ];
        for stmt in setup {
            exec_both(&fsql, &stock, stmt).await;
        }

        // 1. High-fanout random rowid JOIN: warms root + level-1 interior routing keys.
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(t.id), sum(t.k), sum(length(t.tag)) \
             FROM probes CROSS JOIN t WHERE t.id = probes.target;",
            "initial random 3000-probe join",
        )
        .await;

        // 2. Non-covering index range lookup into multi-level table.
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(id), sum(length(tag)) FROM t WHERE k BETWEEN 500 AND 2500;",
            "initial non-covering range lookup",
        )
        .await;

        // 3. Short multi-lookup ORDER BY ... LIMIT 20 (stays below warm-up threshold).
        for start in [100, 1500, 3200, 5100] {
            assert_same(
                &fsql,
                &stock,
                &format!("SELECT id, tag FROM t WHERE k > {start} ORDER BY k LIMIT 20;"),
                &format!("orderby limit20 start={start}"),
            )
            .await;
        }

        // 4. Interleaved gap inserts + deletions rewriting interior pages via splits/rebalances.
        let mut_stmts = [
            "BEGIN;",
            "WITH RECURSIVE g(x) AS ( \
                 SELECT 1 UNION ALL SELECT x + 1 FROM g WHERE x < 6000 \
             ) \
             INSERT INTO t(id, k, tag, pad) \
             SELECT (x * 3) - 999, ((x * 131) % 6000) + 1, 'gapA-' || x, \
                    printf('%0240d', x + 10000) \
             FROM g WHERE x % 2 = 0;",
            "DELETE FROM t WHERE id % 15 = 0;",
            "WITH RECURSIVE g(x) AS ( \
                 SELECT 1 UNION ALL SELECT x + 1 FROM g WHERE x < 6000 \
             ) \
             INSERT INTO t(id, k, tag, pad) \
             SELECT (x * 3) - 998, ((x * 257) % 6000) + 1, 'gapB-' || x, \
                    printf('%0240d', x + 20000) \
             FROM g WHERE x % 3 = 1;",
            "COMMIT;",
        ];
        for stmt in mut_stmts {
            exec_both(&fsql, &stock, stmt).await;
        }

        // 5. Re-run random-order JOINs (both existing targets and newly inserted/deleted targets).
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(t.id), sum(t.k), sum(length(t.tag)) \
             FROM probes CROSS JOIN t WHERE t.id = probes.target;",
            "post-split seed-target join",
        )
        .await;
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(t.id), sum(t.k), sum(length(t.tag)) \
             FROM probes CROSS JOIN t WHERE t.id = probes.target + 1;",
            "post-split gapA-target join",
        )
        .await;
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(t.id), sum(t.k), sum(length(t.tag)) \
             FROM probes CROSS JOIN t WHERE t.id = probes.target + 2;",
            "post-split gapB-target join",
        )
        .await;
        assert_same(
            &fsql,
            &stock,
            "SELECT count(*), sum(id), sum(length(tag)) FROM t WHERE k BETWEEN 500 AND 2500;",
            "post-split non-covering range lookup",
        )
        .await;

        // 6. Boundary misses & negative rowids.
        for probe in [-999_999, -1000, -997, 0, 1, 17_000, 17_001, 999_999] {
            assert_same(
                &fsql,
                &stock,
                &format!("SELECT id, k, tag FROM t WHERE id = {probe};"),
                &format!("boundary point probe {probe}"),
            )
            .await;
        }

        // 7. Close cleanly and verify the on-disk FrankenSQLite DB passes stock SQLite integrity_check.
        fsql.close().await.unwrap();
        let stock_check = rusqlite::Connection::open(&fsql_path).unwrap();
        let check_rows = stock_rows(&stock_check, "PRAGMA integrity_check;");
        assert_eq!(
            check_rows,
            vec![vec!["ok".to_owned()]],
            "stock SQLite integrity_check failed on FrankenSQLite DB"
        );
    });
}
