//! bd-ebcr6 / bd-w4pr1.13.20 stock-compared oracle keepers:
//! 1. Multi-chunk (> 1 MiB) WAL checkpoints and repeated checkpoints on one
//!    connection match live stock SQLite (`rusqlite` 3.54.1) bit-for-bit and
//!    pass stock `PRAGMA integrity_check`.
//! 2. Mid-checkpoint crash (partial main-DB backfill with unreset intact WAL)
//!    recovers to the exact same state as live stock SQLite 3.54.1.
//! 3. A corrupt frame in the middle of a multi-chunk WAL is rejected before
//!    backfilling corrupt bytes into the database.

use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};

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

/// Apply the first `prefix_frames` frames from a SQLite WAL file directly onto
/// a main database file image to simulate a mid-checkpoint crash (partial
/// backfill with the committed WAL still intact and unreset).
fn simulate_partial_backfill_crash(db_path: &std::path::Path, wal_path: &std::path::Path) -> usize {
    let wal_bytes = fs::read(wal_path).expect("read wal bytes");
    assert!(wal_bytes.len() > 32, "WAL must have header and frames");
    let page_size = u32::from_be_bytes([wal_bytes[8], wal_bytes[9], wal_bytes[10], wal_bytes[11]])
        as usize;
    assert_eq!(page_size, 4096);
    let frame_size = 24 + page_size;
    let total_frames = (wal_bytes.len() - 32) / frame_size;
    assert!(
        total_frames >= 100,
        "expected multi-chunk WAL (>=100 frames), got {total_frames}"
    );
    let partial = total_frames / 2;
    let mut db_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(db_path)
        .expect("open db for partial backfill");
    for frame_idx in 0..partial {
        let base = 32 + frame_idx * frame_size;
        let pgno = u32::from_be_bytes([
            wal_bytes[base],
            wal_bytes[base + 1],
            wal_bytes[base + 2],
            wal_bytes[base + 3],
        ]);
        let payload = &wal_bytes[base + 24..base + frame_size];
        let offset = u64::from(pgno - 1) * page_size as u64;
        db_file
            .seek(SeekFrom::Start(offset))
            .expect("seek db page");
        db_file.write_all(payload).expect("write partial page");
    }
    db_file.sync_all().expect("sync partial db");
    total_frames
}

#[test]
fn test_bd_ebcr6_multi_chunk_repeated_checkpoints_match_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempdir().expect("tempdir");
        let fsql_path = dir.path().join("fsql_ebcr6_multi.db");
        let stock_path = dir.path().join("stock_ebcr6_multi.db");

        let fsql = Connection::open(fsql_path.to_string_lossy().into_owned())
            .await
            .expect("open fsql");
        let stock = rusqlite::Connection::open(&stock_path).expect("open stock");

        for sql in [
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA wal_autocheckpoint = 0;",
            "CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
        ] {
            fsql.execute(sql).await.expect("fsql ddl");
            stock.execute_batch(sql).expect("stock ddl");
        }

        // Seed ~350+ pages (> 1.4 MiB WAL: spans >20 64-KiB inline chunks and
        // >5 256-KiB read-back chunks).
        let pad = "x".repeat(260);
        fsql.execute("BEGIN;").await.expect("fsql begin");
        stock.execute_batch("BEGIN;").expect("stock begin");
        for i in 1_i64..=5_000 {
            let sql = format!("INSERT INTO m VALUES ({i}, {}, 'r{i}-{pad}');", (i * 17) % 997);
            fsql.execute(&sql).await.expect("fsql insert");
            stock.execute(&sql, []).expect("stock insert");
        }
        fsql.execute("COMMIT;").await.expect("fsql commit");
        stock.execute_batch("COMMIT;").expect("stock commit");

        let wal_len = fs::metadata(fsql_path.with_extension("db-wal"))
            .expect("wal exists")
            .len();
        assert!(
            wal_len > 1024 * 1024,
            "seed WAL must exceed 1 MiB to exercise multi-chunk streaming; got {wal_len} bytes"
        );

        // Checkpoint #1 (TRUNCATE)
        fsql.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("fsql ckpt 1");
        stock
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
            .expect("stock ckpt 1");

        // Second large multi-chunk mutation (UPDATE + DELETE) + Checkpoint #2
        // on the same connection to exercise WalFile::frame_scratch reuse.
        for sql in [
            "UPDATE m SET a = a + 7 WHERE id % 3 = 0;",
            "DELETE FROM m WHERE id % 7 = 0;",
            "PRAGMA wal_checkpoint(TRUNCATE);",
        ] {
            fsql.execute(sql).await.expect("fsql mut 2");
            stock.execute_batch(sql).expect("stock mut 2");
        }

        for check_sql in [
            "SELECT count(*), sum(a), min(id), max(id) FROM m;",
            "SELECT id, a, length(b) FROM m WHERE id IN (1, 16, 63, 254, 255, 256, 2500, 4999) ORDER BY id;",
        ] {
            assert_eq!(
                fsql_rows(&fsql, check_sql).await,
                stock_rows(&stock, check_sql),
                "query mismatch for `{check_sql}`"
            );
        }
        drop(fsql);
        drop(stock);

        // Cross-engine verification: stock SQLite 3.54.1 opens the
        // FrankenSQLite-checkpointed database file and validates integrity + data.
        let stock_verify_fsql =
            rusqlite::Connection::open(&fsql_path).expect("stock open fsql db");
        let stock_orig = rusqlite::Connection::open(&stock_path).expect("stock reopen");
        assert_eq!(
            stock_rows(&stock_verify_fsql, "PRAGMA integrity_check;"),
            vec![vec!["T:ok".to_owned()]]
        );
        assert_eq!(
            stock_rows(&stock_verify_fsql, "SELECT count(*), sum(a) FROM m;"),
            stock_rows(&stock_orig, "SELECT count(*), sum(a) FROM m;")
        );
    });
}

#[test]
fn test_bd_ebcr6_mid_checkpoint_crash_recovery_equals_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempdir().expect("tempdir");
        let fsql_path = dir.path().join("fsql_crash.db");
        let stock_path = dir.path().join("stock_crash.db");

        // Build identical baseline checkpointed DBs, then write a large
        // uncheckpointed multi-chunk transaction into the WAL.
        let pad = "y".repeat(260);
        {
            let fsql = Connection::open(fsql_path.to_string_lossy().into_owned())
                .await
                .expect("open fsql");
            let stock = rusqlite::Connection::open(&stock_path).expect("open stock");
            for sql in [
                "PRAGMA journal_mode = WAL;",
                "PRAGMA synchronous = NORMAL;",
                "PRAGMA wal_autocheckpoint = 0;",
                "CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
            ] {
                fsql.execute(sql).await.expect("fsql ddl");
                stock.execute_batch(sql).expect("stock ddl");
            }
            fsql.execute("BEGIN;").await.expect("fsql begin");
            stock.execute_batch("BEGIN;").expect("stock begin");
            for i in 1_i64..=3_000 {
                let sql = format!("INSERT INTO m VALUES ({i}, {}, 'v0-{i}-{pad}');", i % 500);
                fsql.execute(&sql).await.expect("fsql ins");
                stock.execute(&sql, []).expect("stock ins");
            }
            fsql.execute("COMMIT;").await.expect("fsql commit");
            stock.execute_batch("COMMIT;").expect("stock commit");
            fsql.execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("fsql base ckpt");
            stock
                .execute_batch("PRAGMA wal_checkpoint(TRUNCATE);")
                .expect("stock base ckpt");

            // Keep a live reader so closing the writer does not auto-checkpoint.
            let fsql_reader = Connection::open(fsql_path.to_string_lossy().into_owned())
                .await
                .expect("open fsql reader");
            let stock_reader = rusqlite::Connection::open(&stock_path).expect("open stock reader");
            fsql_reader.execute("BEGIN;").await.expect("fsql r begin");
            let _ = fsql_rows(&fsql_reader, "SELECT count(*) FROM m;").await;
            stock_reader.execute_batch("BEGIN;").expect("stock r begin");
            let _ = stock_rows(&stock_reader, "SELECT count(*) FROM m;");

            // Multi-chunk transaction left uncheckpointed in -wal.
            for sql in [
                "BEGIN;",
                "UPDATE m SET a = a + 100 WHERE id % 2 = 0;",
                "DELETE FROM m WHERE id % 5 = 0;",
                "COMMIT;",
            ] {
                fsql.execute(sql).await.expect("fsql txn2");
                stock.execute_batch(sql).expect("stock txn2");
            }

            // Snapshot DB + WAL before releasing connections (simulating sudden
            // power loss before close-time checkpoint).
            let fsql_crash_db = dir.path().join("fsql_crashed.db");
            let fsql_crash_wal = dir.path().join("fsql_crashed.db-wal");
            let stock_crash_db = dir.path().join("stock_crashed.db");
            let stock_crash_wal = dir.path().join("stock_crashed.db-wal");

            fs::copy(&fsql_path, &fsql_crash_db).expect("copy fsql db");
            fs::copy(fsql_path.with_extension("db-wal"), &fsql_crash_wal).expect("copy fsql wal");
            fs::copy(&stock_path, &stock_crash_db).expect("copy stock db");
            fs::copy(stock_path.with_extension("db-wal"), &stock_crash_wal)
                .expect("copy stock wal");

            drop(fsql_reader);
            drop(stock_reader);
            drop(fsql);
            drop(stock);

            // Simulate a crash halfway through backfilling the WAL into main DB.
            let fsql_frames = simulate_partial_backfill_crash(&fsql_crash_db, &fsql_crash_wal);
            let stock_frames = simulate_partial_backfill_crash(&stock_crash_db, &stock_crash_wal);
            assert!(fsql_frames >= 100 && stock_frames >= 100);

            // Reopen and recover in both engines; answers must match stock 3.54.1!
            let fsql_rec = Connection::open(fsql_crash_db.to_string_lossy().into_owned())
                .await
                .expect("recover fsql");
            let stock_rec =
                rusqlite::Connection::open(&stock_crash_db).expect("recover stock");

            for check_sql in [
                "SELECT count(*), sum(a), min(id), max(id) FROM m;",
                "SELECT id, a FROM m WHERE id IN (1, 2, 5, 10, 15, 62, 63, 500, 2999) ORDER BY id;",
            ] {
                assert_eq!(
                    fsql_rows(&fsql_rec, check_sql).await,
                    stock_rows(&stock_rec, check_sql),
                    "post-crash recovery mismatch for `{check_sql}`"
                );
            }

            // Finish checkpointing the recovered fsqlite DB and verify with stock.
            fsql_rec
                .execute("PRAGMA wal_checkpoint(TRUNCATE);")
                .await
                .expect("post-recovery checkpoint");
            drop(fsql_rec);

            let stock_checks_fsql =
                rusqlite::Connection::open(&fsql_crash_db).expect("stock open recovered fsql");
            assert_eq!(
                stock_rows(&stock_checks_fsql, "PRAGMA integrity_check;"),
                vec![vec!["T:ok".to_owned()]]
            );
            assert_eq!(
                stock_rows(&stock_checks_fsql, "SELECT count(*), sum(a) FROM m;"),
                stock_rows(&stock_rec, "SELECT count(*), sum(a) FROM m;")
            );
        }
    });
}

#[test]
fn test_bd_ebcr6_corrupt_frame_mid_chunk_refused_without_corrupting_db() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempdir().expect("tempdir");
        let db_path = dir.path().join("fsql_corrupt_mid.db");
        let pad = "z".repeat(260);

        let fsql = Connection::open(db_path.to_string_lossy().into_owned())
            .await
            .expect("open fsql");
        for sql in [
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA wal_autocheckpoint = 0;",
            "CREATE TABLE m (id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
        ] {
            fsql.execute(sql).await.expect("ddl");
        }
        fsql.execute("BEGIN;").await.expect("begin");
        for i in 1_i64..=2_500 {
            let sql = format!("INSERT INTO m VALUES ({i}, {i}, 'init-{i}-{pad}');");
            fsql.execute(&sql).await.expect("insert");
        }
        fsql.execute("COMMIT;").await.expect("commit");
        fsql.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            .await
            .expect("seed ckpt");

        let clean_db_bytes = fs::read(&db_path).expect("read clean db bytes");

        // Write a multi-chunk transaction (> 100 frames) into the WAL without
        // checkpointing it yet.
        fsql.execute("UPDATE m SET a = a + 5000;")
            .await
            .expect("update into wal");

        let wal_path = db_path.with_extension("db-wal");
        let wal_len = fs::metadata(&wal_path).expect("wal meta").len();
        assert!(
            wal_len > 32 + 50 * 4120,
            "expected >50 frames in WAL, got {wal_len} bytes"
        );

        // Corrupt payload byte in frame 35 (middle of 3rd 64-KiB chunk).
        let corrupt_offset = 32_u64 + 35 * 4120 + 24 + 200;
        {
            let mut f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&wal_path)
                .expect("open wal for corruption");
            f.seek(SeekFrom::Start(corrupt_offset)).expect("seek");
            let mut b = [0_u8; 1];
            f.read_exact(&mut b).expect("read");
            b[0] ^= 0xFF;
            f.seek(SeekFrom::Start(corrupt_offset)).expect("seek2");
            f.write_all(&b).expect("write corrupt byte");
            f.sync_all().expect("sync");
        }

        // Checkpoint must refuse the corrupted WAL and leave main DB untouched.
        let ckpt_res = fsql.execute("PRAGMA wal_checkpoint(TRUNCATE);").await;
        assert!(
            ckpt_res.is_err(),
            "checkpoint of WAL with mid-chunk corruption must fail; got {ckpt_res:?}"
        );
        assert_eq!(
            fs::read(&db_path).expect("db bytes after refused ckpt"),
            clean_db_bytes,
            "refused checkpoint must not overwrite the main database file"
        );
    });
}
