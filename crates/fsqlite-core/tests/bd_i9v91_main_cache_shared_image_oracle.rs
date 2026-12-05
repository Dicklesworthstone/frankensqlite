//! bd-i9v91 / bd-05xlf stock-compared oracle keeper:
//! verifies that a reader holding a main-page-cache shared image on a
//! checkpointed WAL database preserves its snapshot bytes (copy-on-write)
//! while a concurrent writer modifies, commits, and checkpoints those exact
//! pages, and that subsequent transactions see the writer's committed bytes —
//! matching live stock SQLite (`rusqlite` 3.54.1) bit-for-bit.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use tempfile::tempdir;

async fn fsql_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite query failed for `{sql}`: {e}"));
    rows.into_iter()
        .map(|r| {
            r.values()
                .iter()
                .map(|v| match v {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(i) => format!("I:{i}"),
                    SqliteValue::Float(f) => format!("R:{f}"),
                    SqliteValue::Text(s) => format!("T:{s}"),
                    SqliteValue::Blob(b) => format!("B:{b:02x?}"),
                })
                .collect()
        })
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare failed for `{sql}`: {e}"));
    let ncols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(ncols);
        for i in 0..ncols {
            let s = match row.get_ref(i)? {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(n) => format!("I:{n}"),
                rusqlite::types::ValueRef::Real(f) => format!("R:{f}"),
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

#[test]
fn test_bd_i9v91_main_cache_shared_image_cow_under_concurrent_writer_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempdir().expect("tempdir");
        let fsql_path = dir.path().join("fsql_i9v91.db");
        let stock_path = dir.path().join("stock_i9v91.db");

        // 1. Seed both file-backed WAL databases and checkpoint TRUNCATE so all
        //    B-tree pages reside in the main DB file and serve via the main page
        //    cache (`ShardedPageCache::get_shared_bytes`).
        let fsql_a = Connection::open(fsql_path.to_string_lossy().into_owned())
            .await
            .expect("open fsql_a");
        let stock_a = rusqlite::Connection::open(&stock_path).expect("open stock_a");

        for sql in [
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, v TEXT, pad TEXT);",
            "CREATE INDEX t_a ON t(a);",
        ] {
            fsql_a.execute(sql).await.expect("fsql ddl");
            stock_a.execute_batch(sql).expect("stock ddl");
        }

        fsql_a.execute("BEGIN;").await.expect("fsql begin seed");
        stock_a.execute_batch("BEGIN;").expect("stock begin seed");
        for i in 1_i64..=500 {
            let a = (i * 73) % 500;
            let sql = format!(
                "INSERT INTO t VALUES ({i}, {a}, 'v0-{i}', '{}');",
                "p".repeat(180)
            );
            fsql_a.execute(&sql).await.expect("fsql seed row");
            stock_a.execute(&sql, []).expect("stock seed row");
        }
        fsql_a.execute("COMMIT;").await.expect("fsql commit seed");
        stock_a.execute_batch("COMMIT;").expect("stock commit seed");

        // Checkpoint TRUNCATE so the WAL is empty and pages come from main file + cache.
        fsql_a
            .query("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("fsql ckpt");
        stock_a
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("stock ckpt");

        // Warm main page cache on connection A via prepared/indexed lookups.
        let warm_queries = [
            "SELECT id, v FROM t WHERE a = 73 ORDER BY id;",
            "SELECT id, v FROM t WHERE id IN (1, 50, 125, 250, 375, 500) ORDER BY id;",
            "SELECT count(*), sum(a), sum(length(v)) FROM t;",
        ];
        for q in warm_queries {
            assert_eq!(
                fsql_rows(&fsql_a, q).await,
                stock_rows(&stock_a, q),
                "warm-up parity mismatch on `{q}`"
            );
        }

        // Open concurrent writer connection B on the same checkpointed WAL file.
        let fsql_b = Connection::open(fsql_path.to_string_lossy().into_owned())
            .await
            .expect("open fsql_b");
        let stock_b = rusqlite::Connection::open(&stock_path).expect("open stock_b");
        fsql_b
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("fsql_b wal");
        stock_b
            .execute_batch("PRAGMA journal_mode = WAL;")
            .expect("stock_b wal");

        // 2. Reader A starts a snapshot transaction and pins shared main-cache
        //    images for hot pages (both index `t_a` and table `t`).
        fsql_a.execute("BEGIN;").await.expect("fsql_a begin snap");
        stock_a.execute_batch("BEGIN;").expect("stock_a begin snap");
        let snap_queries = [
            "SELECT id, v FROM t WHERE a = 73 ORDER BY id;",
            "SELECT id, v FROM t WHERE id BETWEEN 1 AND 20 ORDER BY id;",
            "SELECT id, v FROM t WHERE id BETWEEN 240 AND 260 ORDER BY id;",
            "SELECT count(*), sum(a), sum(length(v)) FROM t;",
        ];
        let mut snap_before = Vec::new();
        for q in snap_queries {
            let f = fsql_rows(&fsql_a, q).await;
            let s = stock_rows(&stock_a, q);
            assert_eq!(f, s, "initial snapshot parity mismatch on `{q}`");
            snap_before.push(f);
        }

        // 3. Concurrent writer B modifies the exact rows/pages reader A holds,
        //    commits, checkpoints, and modifies again while reader A's snapshot
        //    remains open.
        for dml in [
            "UPDATE t SET v = 'w1-' || id, a = a + 1000 WHERE id BETWEEN 1 AND 25;",
            "UPDATE t SET v = 'w1-mid-' || id WHERE id BETWEEN 240 AND 260;",
            "DELETE FROM t WHERE id BETWEEN 480 AND 495;",
            "INSERT INTO t VALUES (501, 73, 'w1-new-501', 'newpad');",
        ] {
            fsql_b.execute(dml).await.expect("fsql_b dml");
            stock_b.execute(dml, []).expect("stock_b dml");
        }
        // Passive checkpoint while reader A is active (matches real concurrent load).
        fsql_b
            .query("PRAGMA wal_checkpoint(PASSIVE);")
            .await
            .expect("fsql_b passive ckpt");
        stock_b
            .execute_batch("PRAGMA wal_checkpoint(PASSIVE);")
            .expect("stock_b passive ckpt");

        // Reader A MUST still observe its exact pre-write snapshot bytes (zero leakage
        // from writer B), matching stock SQLite 3.54.1!
        for (idx, q) in snap_queries.iter().enumerate() {
            let f_after = fsql_rows(&fsql_a, q).await;
            let s_after = stock_rows(&stock_a, q);
            assert_eq!(
                f_after, snap_before[idx],
                "reader A's shared image mutated while writer B committed (`{q}`)"
            );
            assert_eq!(
                f_after, s_after,
                "reader A diverged from stock snapshot isolation (`{q}`)"
            );
        }
        // Also verify a fresh page read inside A's still-open snapshot (unpinned
        // page 480..495 that B deleted) matches stock!
        let uncached_in_snap = "SELECT id, v FROM t WHERE id BETWEEN 475 AND 501 ORDER BY id;";
        assert_eq!(
            fsql_rows(&fsql_a, uncached_in_snap).await,
            stock_rows(&stock_a, uncached_in_snap),
            "uncached page inside open snapshot must match stock"
        );

        fsql_a.execute("COMMIT;").await.expect("fsql_a end snap");
        stock_a.execute_batch("COMMIT;").expect("stock_a end snap");

        // 4. After closing its snapshot and checkpointing TRUNCATE, reader A MUST
        //    observe all of writer B's committed changes (no stale shared Arc).
        fsql_b
            .query("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("fsql_b truncate ckpt");
        stock_b
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("stock_b truncate ckpt");
        for q in snap_queries {
            assert_eq!(
                fsql_rows(&fsql_a, q).await,
                stock_rows(&stock_a, q),
                "post-checkpoint reader A parity mismatch on `{q}`"
            );
        }

        // 5. Close B so A runs on the single-connection fast path (bypassing
        //    `self.published` so every warm read on the checkpointed WAL file
        //    is served directly through `ShardedPageCache::get_shared_bytes`),
        //    then verify CoW write + ROLLBACK over main-cache-shared pages never
        //    leaks writer bytes into the shared main cache.
        fsql_b.close().await.expect("close fsql_b");
        drop(stock_b);
        fsql_a
            .query("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("fsql_a truncate ckpt");
        stock_a
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("stock_a truncate ckpt");
        // Warm A's main page cache on the single-connection path.
        for q in snap_queries {
            assert_eq!(
                fsql_rows(&fsql_a, q).await,
                stock_rows(&stock_a, q),
                "single-conn warm parity mismatch on `{q}`"
            );
        }

        fsql_a.execute("BEGIN;").await.expect("fsql_a begin rb");
        stock_a.execute_batch("BEGIN;").expect("stock_a begin rb");
        let _ = fsql_rows(&fsql_a, "SELECT id, v FROM t WHERE id = 10;").await;
        let _ = stock_rows(&stock_a, "SELECT id, v FROM t WHERE id = 10;");
        for dml in [
            "UPDATE t SET v = 'rolled-back-' || id WHERE id BETWEEN 1 AND 40;",
            "UPDATE t SET a = 99999 WHERE id BETWEEN 100 AND 120;",
        ] {
            fsql_a.execute(dml).await.expect("fsql_a rb dml");
            stock_a.execute(dml, []).expect("stock_a rb dml");
        }
        assert_eq!(
            fsql_rows(&fsql_a, "SELECT id, v FROM t WHERE id = 10;").await,
            stock_rows(&stock_a, "SELECT id, v FROM t WHERE id = 10;"),
            "in-txn read-your-writes mismatch"
        );
        fsql_a.execute("ROLLBACK;").await.expect("fsql_a rollback");
        stock_a.execute_batch("ROLLBACK;").expect("stock_a rollback");

        for q in snap_queries {
            assert_eq!(
                fsql_rows(&fsql_a, q).await,
                stock_rows(&stock_a, q),
                "post-rollback parity mismatch on A (`{q}`)"
            );
        }

        assert_eq!(
            fsql_rows(&fsql_a, "PRAGMA integrity_check;").await,
            stock_rows(&stock_a, "PRAGMA integrity_check;"),
            "integrity_check mismatch"
        );
        fsql_a.close().await.expect("close fsql_a");
    });
}
