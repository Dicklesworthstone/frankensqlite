#![recursion_limit = "512"]

//! bd-xxz26: a power loss can take one sector of the WAL and keep the frames
//! after it. The next open reads up to the damage, as it must. If the
//! application then repeats the transaction that it lost, byte for byte, the
//! repeated frames carry the checksums of the lost ones, and the old frames
//! after them fit the checksum chain again. Those are commits that nobody has
//! made since the crash, and nobody may see them.
//!
//! Stock SQLite reads the same crash image in the same run. It reads no
//! further than its index says, so it is the control.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const ROWS: usize = 8;
/// The transaction that loses a sector.
const LOST: usize = 4;
/// The part of a file that a crash loses or keeps as a whole.
const SECTOR: usize = 512;

/// Rows fill a page from its end. They are long, so that those up to the lost
/// one reach into the sector that the crash takes.
fn insert(id: usize, text: &str) -> String {
    let long = "x".repeat(300);
    format!("INSERT INTO t(id, v) VALUES ({id}, '{text}-{id}-{long}');")
}

async fn ids(conn: &Connection) -> Vec<i64> {
    let rows = conn
        .query("SELECT id FROM t ORDER BY id;")
        .await
        .expect("read the ids");
    let id = |row: &fsqlite_core::connection::Row| match row.values()[0] {
        SqliteValue::Integer(id) => id,
        ref other => panic!("expected an integer, got {other:?}"),
    };
    rows.iter().map(id).collect()
}

fn stock_ids(conn: &rusqlite::Connection) -> Vec<i64> {
    let mut read = conn
        .prepare("SELECT id FROM t ORDER BY id")
        .expect("prepare");
    let rows = read.query_map([], |row| row.get(0)).expect("query");
    rows.map(|id| id.expect("an id")).collect()
}

fn first(count: usize) -> Vec<i64> {
    (1..=count)
        .map(|id| i64::try_from(id).expect("small"))
        .collect()
}

fn wal_of(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", db.display()))
}

/// The files of `live`, but for the shared memory, with one sector less in the
/// WAL. `wal` is the WAL after all rows, and `ends` its length after each one.
fn crash_image(live: &Path, dir: &Path, wal: &[u8], ends: &[usize]) -> PathBuf {
    std::fs::create_dir_all(dir).expect("make the directory");
    let image = dir.join("live.db");
    for suffix in ["", "-wal-fec", "-wal-cert", "-wal-cert-head"] {
        let from = PathBuf::from(format!("{}{suffix}", live.display()));
        if from.exists() {
            std::fs::copy(&from, format!("{}{suffix}", image.display())).expect("copy a file");
        }
    }
    let mut wal = wal.to_vec();
    // The last sector that is wholly in the page of the lost commit.
    let end = ends[LOST] / SECTOR * SECTOR;
    let sector = &mut wal[end - SECTOR..end];
    assert!(sector.iter().any(|&byte| byte != 0), "nothing to lose");
    sector.fill(0);
    std::fs::write(wal_of(&image), wal).expect("write the WAL");
    image
}

#[test]
fn a_repeated_transaction_brings_back_none_that_the_crash_took() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = dir.path().join("live.db");
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(live.to_str().expect("utf-8 path"))
            .await
            .expect("open the live database");
        for pragma in [
            "PRAGMA journal_mode = WAL;",
            "PRAGMA synchronous = NORMAL;",
            "PRAGMA wal_autocheckpoint = 0;",
        ] {
            conn.query(pragma).await.expect(pragma);
        }
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL);")
            .await
            .expect("create the table");
        let mut ends = Vec::new();
        for id in 0..=ROWS {
            if id > 0 {
                conn.execute(&insert(id, "row")).await.expect("insert");
            }
            ends.push(std::fs::read(wal_of(&live)).expect("read the WAL").len());
        }
        let wal = std::fs::read(wal_of(&live)).expect("read the WAL");

        let image = crash_image(&live, &dir.path().join("ours"), &wal, &ends);
        let path = image.to_str().expect("utf-8 path");
        let reopened = Connection::open(path).await.expect("open the crash image");
        reopened
            .query("PRAGMA wal_autocheckpoint = 0;")
            .await
            .expect("no checkpoint");
        assert_eq!(ids(&reopened).await, first(LOST - 1), "after the crash");
        reopened
            .execute(&insert(LOST, "row"))
            .await
            .expect("repeat the lost transaction");
        let repeated = std::fs::read(wal_of(&image)).expect("read the WAL");
        let same = ends[LOST - 1]..ends[LOST];
        assert!(
            repeated.get(same.clone()) == wal.get(same),
            "the repeated frames differ from the lost ones, so this tests nothing"
        );
        assert_eq!(ids(&reopened).await, first(LOST), "after the repetition");

        let peer = Connection::open(path)
            .await
            .expect("open another connection");
        assert_eq!(ids(&peer).await, first(LOST), "another connection");
        reopened
            .execute(&insert(LOST + 1, "new"))
            .await
            .expect("a transaction with other content");
        for (who, conn) in [("the same connection", &reopened), ("another", &peer)] {
            assert_eq!(ids(conn).await, first(LOST + 1), "{who}, one row later");
        }
        peer.close().await.expect("close");
        reopened.close().await.expect("close");
        let ours = rusqlite::Connection::open(&image).expect("stock opens our result");
        assert_eq!(stock_ids(&ours), first(LOST + 1), "stock on our result");
        let check: String = ours
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .expect("integrity_check");
        assert_eq!(check, "ok");

        let image = crash_image(&live, &dir.path().join("stock"), &wal, &ends);
        let stock = rusqlite::Connection::open(&image).expect("stock opens the crash image");
        stock
            .pragma_update(None, "wal_autocheckpoint", 0)
            .expect("no checkpoint");
        assert_eq!(stock_ids(&stock), first(LOST - 1), "stock after the crash");
        stock
            .execute_batch(&insert(LOST, "row"))
            .expect("stock repeats it");
        assert_eq!(stock_ids(&stock), first(LOST), "stock after the repetition");
        conn.close().await.expect("close the live database");
    });
}
