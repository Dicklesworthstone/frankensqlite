//! GH#538: an idle peer must allocate from the compacted image after VACUUM.
#![cfg(feature = "native")]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

const SETUP: &str = "PRAGMA auto_vacuum=NONE;
     PRAGMA journal_mode=WAL;
     CREATE TABLE keep(id INTEGER PRIMARY KEY, val TEXT);
     INSERT INTO keep VALUES (1, 'original');
     CREATE TABLE discarded(payload BLOB);
     INSERT INTO discarded VALUES (zeroblob(1048576));
     DROP TABLE discarded;";

fn integer(value: &SqliteValue) -> i64 {
    match value {
        SqliteValue::Integer(integer) => *integer,
        value => panic!("unexpected non-integer: {value:?}"),
    }
}

async fn page_count(conn: &Connection) -> i64 {
    let rows = conn.query("PRAGMA page_count").await.unwrap();
    integer(&rows[0].values()[0])
}

/// Stock's `wal_checkpoint(TRUNCATE)` row for the same two-connection history:
/// an idle writer's commit, then a checkpoint from a second connection.
fn stock_truncate_checkpoint_row(path: &std::path::Path) -> Vec<i64> {
    rusqlite::Connection::open(path)
        .unwrap()
        .execute_batch(SETUP)
        .unwrap();
    let writer = rusqlite::Connection::open(path).unwrap();
    let maintenance = rusqlite::Connection::open(path).unwrap();
    writer
        .execute("UPDATE keep SET val = 'before' WHERE id = 1", [])
        .unwrap();
    maintenance
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok(vec![row.get(0)?, row.get(1)?, row.get(2)?])
        })
        .unwrap()
}

#[test]
fn idle_wal_writer_uses_compacted_extent_after_peer_vacuum() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vacuum-peer.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(SETUP)
            .unwrap();

        let path_str = path.to_str().unwrap();
        let writer = Connection::open(path_str).await.unwrap();
        let maintenance = Connection::open(path_str).await.unwrap();
        writer
            .execute("UPDATE keep SET val = 'before' WHERE id = 1")
            .await
            .unwrap();
        // bd-wbukj: once the writer's commit bound the lazily header-less WAL,
        // the maintenance handle refused its path check, so this checkpoint
        // reported busy and moved nothing, and VACUUM failed `BusyRecovery`.
        let checkpoint = maintenance
            .query("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .unwrap();
        let checkpoint: Vec<i64> = checkpoint[0].values().iter().map(integer).collect();
        assert_eq!(
            checkpoint,
            stock_truncate_checkpoint_row(&dir.path().join("stock-twin.db")),
            "TRUNCATE checkpoint row must match stock on the same history"
        );
        // Establish the peer's old extent with an already empty WAL. VACUUM
        // can change the database without adding any frames to this index.
        let old_count = page_count(&writer).await;
        maintenance.execute("VACUUM").await.unwrap();
        let compact_count = page_count(&maintenance).await;
        assert!(old_count > compact_count + 64);
        assert_eq!(page_count(&writer).await, compact_count);

        let value = "x".repeat(2500);
        for id in 2..=13 {
            writer
                .execute(&format!("INSERT INTO keep VALUES ({id}, '{value}')"))
                .await
                .unwrap();
        }
        let grown_count = page_count(&writer).await;
        assert!(
            grown_count > compact_count && grown_count < old_count,
            "old={old_count} compact={compact_count} grown={grown_count}"
        );
        writer.close().await.unwrap();
        maintenance.close().await.unwrap();

        let stock = rusqlite::Connection::open(&path).unwrap();
        let integrity: String = stock
            .query_row("PRAGMA integrity_check", [], |r| r.get(0))
            .unwrap();
        assert_eq!(integrity, "ok");
        let (count, value): (i64, String) = stock
            .query_row(
                "SELECT count(*), (SELECT val FROM keep WHERE id = 1) FROM keep",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!((count, value.as_str()), (13, "before"));
    });
}
