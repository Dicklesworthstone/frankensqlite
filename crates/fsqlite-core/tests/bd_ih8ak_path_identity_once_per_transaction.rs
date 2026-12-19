#![recursion_limit = "512"]

//! Path-identity probes of an open connection: bd-ih8ak (owner decision
//! 2026-11-12) moved them to once per transaction; bd-todm5 (owner decision
//! 2026-12-16) moved them again, to a signal. The database and `-wal`
//! pathnames are now probed at open, at checkpoint, and when the shared
//! WAL-index header shows a WAL reset or another generation change, and
//! never in a steady state, which stock SQLite never probes either. These
//! keepers pin both halves:
//! - within one WAL generation a connection trusts the files it bound, as
//!   stock does: transactions after the database was moved aside and a
//!   stranger put at its path run on the bound file and never touch the
//!   stranger (a probe per transaction refuses them);
//! - after another connection starts a new WAL generation, the next
//!   statement probes, and a replaced database is refused before anything is
//!   appended (a connection that never probes reads on);
//! - a checkpoint probes, and refuses a replaced database before copying
//!   anything.

#![cfg(all(feature = "native", unix))]

use std::path::{Path, PathBuf};

use fsqlite_core::connection::{Connection, Row};
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

/// A valid database the connection has never seen, to put at its path.
fn stranger_database(dir: &Path) -> PathBuf {
    let path = dir.join("stranger.db");
    let conn = rusqlite::Connection::open(&path).expect("open stranger");
    conn.execute_batch("CREATE TABLE other(y); INSERT INTO other VALUES (42);")
        .expect("fill stranger");
    drop(conn);
    path
}

/// Move the database aside and put a copy of `stranger` at its path: a new
/// file at the stable path, which the connection's binding never bound. The
/// `-wal` path still names the connection's own WAL.
fn swap_database_file(db: &Path, aside: &Path, stranger: &Path) {
    std::fs::rename(db, aside).expect("move the database aside");
    std::fs::copy(stranger, db).expect("put the stranger at the path");
}

fn wal_len(db: &Path) -> u64 {
    let mut wal = db.as_os_str().to_owned();
    wal.push("-wal");
    std::fs::metadata(PathBuf::from(wal)).map_or(0, |metadata| metadata.len())
}

fn count(rows: &[Row]) -> i64 {
    match rows[0].values()[0] {
        SqliteValue::Integer(n) => n,
        ref other => panic!("expected an integer count, got {other:?}"),
    }
}

fn assert_refused_as_replaced<T: std::fmt::Debug>(result: Result<T, FrankenError>, what: &str) {
    match result {
        Err(FrankenError::CannotOpen { .. }) => {}
        other => panic!("{what} must be refused as a replaced database, got {other:?}"),
    }
}

async fn open_wal_table(db: &Path) -> Connection {
    let conn = Connection::open(db.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn.execute("CREATE TABLE IF NOT EXISTS t(x)")
        .await
        .expect("ddl");
    conn
}

async fn insert_in_transaction(conn: &Connection, value: i64) {
    conn.execute("BEGIN").await.expect("begin");
    conn.execute(&format!("INSERT INTO t VALUES ({value})"))
        .await
        .expect("insert inside the transaction");
    conn.execute("COMMIT").await.expect("commit");
}

#[test]
fn within_one_wal_generation_a_replaced_database_is_trusted_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("swap.db");
        let stranger = stranger_database(dir.path());
        let stranger_bytes = std::fs::read(&stranger).expect("read stranger");
        let conn = open_wal_table(&db).await;
        let peer = open_wal_table(&db).await;
        insert_in_transaction(&conn, 1).await;
        insert_in_transaction(&peer, 2).await;

        swap_database_file(&db, &dir.path().join("aside.db"), &stranger);

        insert_in_transaction(&conn, 3).await;
        // A peer's commit in the same generation moves the shared header, so
        // `conn`'s next begin rebinds through its full admission path.
        insert_in_transaction(&peer, 4).await;
        let rows = conn
            .query("SELECT count(*) FROM t")
            .await
            .expect("an autocommit SELECT in the same WAL generation runs on the bound file");
        assert_eq!(count(&rows), 4, "the bound file holds all four rows");
        conn.execute("INSERT INTO t VALUES (5)")
            .await
            .expect("an autocommit INSERT in the same WAL generation runs on the bound file");
        let rows = peer
            .query("SELECT count(*) FROM t")
            .await
            .expect("the peer reads the bound file");
        assert_eq!(count(&rows), 5, "the peer sees all five rows");
        assert_eq!(
            std::fs::read(&db).expect("read the file at the path"),
            stranger_bytes,
            "the stranger at the path was never written"
        );
    });
}

/// bd-b1tcv (owner decision 2026-12-16): the `-shm` file is as steady as the
/// pathnames. A connection checks its length when it attaches, and not again
/// at each BEGIN and COMMIT: neither alone, nor when a sibling's commit sends
/// its BEGIN through the full admission path. The count is the process's, so
/// the bound leaves room for the attachments of the tests beside this one.
/// `gh528_truncated_shm_first_attacher` holds the other half: a new
/// attachment checks the length again.
#[test]
fn transactions_of_an_attached_connection_do_not_check_the_shm_length() {
    const TRANSACTIONS: i64 = 1_000;
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("steady.db");
        let conn = open_wal_table(&db).await;
        insert_in_transaction(&conn, 0).await;

        let before = fsqlite_vfs::shm_length_checks_total();
        for value in 1..=TRANSACTIONS {
            insert_in_transaction(&conn, value).await;
        }
        let alone = fsqlite_vfs::shm_length_checks_total() - before;
        assert!(
            alone < 100,
            "{TRANSACTIONS} transactions of one connection checked the -shm length {alone} times"
        );

        let peer = open_wal_table(&db).await;
        insert_in_transaction(&peer, TRANSACTIONS + 1).await;
        let before = fsqlite_vfs::shm_length_checks_total();
        for value in 0..TRANSACTIONS / 2 {
            insert_in_transaction(&conn, TRANSACTIONS + 2 + 2 * value).await;
            insert_in_transaction(&peer, TRANSACTIONS + 3 + 2 * value).await;
        }
        let alternating = fsqlite_vfs::shm_length_checks_total() - before;
        assert!(
            alternating < 100,
            "{TRANSACTIONS} alternating transactions checked the -shm length {alternating} times"
        );
        let rows = conn
            .query("SELECT count(*) FROM t")
            .await
            .expect("count the rows");
        assert_eq!(count(&rows), 2 * TRANSACTIONS + 2);
    });
}

#[test]
fn a_new_wal_generation_makes_the_next_statement_probe_and_refuse_a_replaced_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("swap_generation.db");
        let stranger = stranger_database(dir.path());
        let conn = open_wal_table(&db).await;
        let peer = open_wal_table(&db).await;
        insert_in_transaction(&conn, 1).await;
        insert_in_transaction(&conn, 2).await;

        // The peer starts a new WAL generation: a truncating checkpoint, then
        // the first frame of the next generation. `conn` has not seen it.
        peer.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .expect("truncating checkpoint");
        insert_in_transaction(&peer, 10).await;

        swap_database_file(&db, &dir.path().join("aside_generation.db"), &stranger);
        let wal_before = wal_len(&db);

        assert_refused_as_replaced(
            conn.query("SELECT count(*) FROM t").await,
            "an autocommit SELECT after a new WAL generation",
        );
        assert_refused_as_replaced(
            conn.execute("INSERT INTO t VALUES (3)").await,
            "an autocommit INSERT after a new WAL generation",
        );
        assert_eq!(
            wal_len(&db),
            wal_before,
            "the refused INSERT appended nothing to the WAL"
        );
    });
}

#[test]
fn a_checkpoint_probes_and_refuses_a_replaced_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("swap_checkpoint.db");
        let stranger = stranger_database(dir.path());
        let stranger_bytes = std::fs::read(&stranger).expect("read stranger");
        let conn = open_wal_table(&db).await;
        insert_in_transaction(&conn, 1).await;
        insert_in_transaction(&conn, 2).await;

        swap_database_file(&db, &dir.path().join("aside_checkpoint.db"), &stranger);

        assert_refused_as_replaced(
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").await,
            "a checkpoint after the swap",
        );
        assert_eq!(
            std::fs::read(&db).expect("read the file at the path"),
            stranger_bytes,
            "the refused checkpoint copied nothing into the stranger"
        );
    });
}
