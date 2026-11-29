//! bd-ot56g keepers: the open after a last close recovers its WAL index into
//! the fresh `-shm` it created.
//!
//! Since bd-rjezr (b4bcb0645) the last clean close of a WAL database removes
//! `-wal` and `-shm`, as stock's does, so the next open creates both and
//! recovers the WAL index into a new file. bd-ot56g lets that recovery skip
//! its zero stores when the open's attachment won the first-attach EXCLUSIVE
//! claim on the dead-man-switch byte while the `-shm` was still empty. These
//! keepers hold either way: the parent writes the zeros, the lever proves
//! them unnecessary.
//!
//! - F1 `the_open_after_a_last_close_builds_a_valid_index_and_lets_peers_in`:
//!   the reopened database reads as written, its WAL index is a valid empty
//!   index (both header copies agree; every page word and hash slot is zero),
//!   a second connection opens promptly (the open's claim was downgraded),
//!   each connection reads the other's commit through the index, and stock
//!   reads the result with integrity ok. Also for a database fsqlite created,
//!   and for a rollback-journal database, which never attaches a `-shm`.
//! - F2 `concurrent_opens_after_a_last_close_all_attach_and_coordinate`:
//!   six threads open the database at once after its last close; every open
//!   succeeds, and every commit is read by all.
//! - N1 `a_shm_left_with_stale_index_words_is_rebuilt_in_full` (negative):
//!   a `-shm` holding stale page words and hash slots beside an invalid
//!   header, with a peer still attached (holding the dead-man-switch byte
//!   SHARED) or with none, is rebuilt in full: the reopened index is the
//!   empty index, not the stale words. A recovery that skipped its zero stores
//!   whenever the WAL is empty, without the fresh-file proof, fails here.
#![cfg(target_os = "linux")]

use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use fsqlite::Connection;

/// A downgraded claim lets the second open in at once; a claim never
/// downgraded keeps it out for its whole 5 s busy timeout.
const PROMPT: Duration = Duration::from_millis(2500);
const SEGMENT: usize = 32 * 1024;
/// The WAL-index header: two 48-byte copies, checkpoint info, reader marks,
/// lock bytes and reserved words. Page words follow it in region 0.
const INDEX_HEADER: usize = 136;
/// The `-shm` dead-man-switch byte (stock `UNIX_SHM_DMS`).
const DMS_BYTE: i64 = 128;

fn shm_of(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-shm", db.display()))
}

fn wal_of(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", db.display()))
}

/// A WAL database with rows a, b, c in `t`, written and closed by stock,
/// whose last close removes `-wal` and `-shm`.
fn stock_seed(dir: &Path) -> PathBuf {
    let db = dir.join("fresh.db");
    rusqlite::Connection::open(&db)
        .expect("stock open")
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             INSERT INTO t(v) VALUES ('a'), ('b'), ('c');",
        )
        .expect("stock seed");
    assert_closed_clean(&db, "stock seed");
    db
}

fn assert_closed_clean(db: &Path, context: &str) {
    assert!(
        !shm_of(db).exists() && !wal_of(db).exists(),
        "{context}: precondition, the last close removed -wal and -shm"
    );
}

fn stock_rows(db: &Path) -> (String, Vec<String>) {
    let stock = rusqlite::Connection::open(db).expect("stock open");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    let mut stmt = stock
        .prepare("SELECT v FROM t ORDER BY id")
        .expect("prepare");
    let rows = stmt
        .query_map([], |row| row.get(0))
        .expect("query")
        .collect::<rusqlite::Result<Vec<String>>>()
        .expect("rows");
    (integrity, rows)
}

async fn frank_rows(conn: &Connection) -> Vec<String> {
    conn.query("SELECT v FROM t ORDER BY id")
        .await
        .expect("fsqlite rows")
        .iter()
        .map(|row| row.values()[0].as_text().expect("text v").to_owned())
        .collect()
}

/// Whether the live `-shm` holds a valid empty WAL index.
///
/// Both header copies agree and are initialized with mxFrame 0, and region
/// 0's page words and hash slots are all zero. `Err` names what differs.
fn index_is_valid_and_empty(db: &Path) -> Result<(), String> {
    let shm = std::fs::read(shm_of(db)).map_err(|error| format!("read -shm: {error}"))?;
    if shm.len() < SEGMENT {
        return Err(format!("-shm holds {} bytes, under one region", shm.len()));
    }
    if shm[..48] != shm[48..96] {
        return Err("the two header copies differ".to_owned());
    }
    if shm[12] != 1 {
        return Err(format!(
            "the header is not initialized (isInit {})",
            shm[12]
        ));
    }
    let mx_frame = u32::from_ne_bytes(shm[16..20].try_into().expect("mxFrame"));
    if mx_frame != 0 {
        return Err(format!("mxFrame is {mx_frame}, not 0"));
    }
    if let Some(offset) = shm[INDEX_HEADER..SEGMENT]
        .iter()
        .position(|byte| *byte != 0)
    {
        return Err(format!(
            "region 0 holds a nonzero index byte at offset {}",
            INDEX_HEADER + offset
        ));
    }
    Ok(())
}

async fn open_and_time(db: &Path) -> (Connection, Duration) {
    let started = Instant::now();
    let conn = Connection::open(db.to_str().expect("utf8 path"))
        .await
        .expect("fsqlite open");
    (conn, started.elapsed())
}

/// F1 on one database whose last close removed `-wal` and `-shm`, holding
/// rows `seeded` in `t`.
async fn reopen_after_last_close(context: &str, db: &Path, seeded: &[&str], wal: bool) {
    let (first, first_took) = open_and_time(db).await;
    assert_eq!(
        frank_rows(&first).await,
        seeded,
        "{context}: the reopened rows"
    );
    if wal {
        index_is_valid_and_empty(db).unwrap_or_else(|problem| {
            panic!("{context}: the fresh -shm's WAL index after the open: {problem}")
        });
    } else {
        assert!(
            !shm_of(db).exists(),
            "{context}: a rollback-journal open attaches no -shm"
        );
    }
    let (second, second_took) = open_and_time(db).await;
    assert!(
        second_took < PROMPT,
        "{context}: a second connection opens promptly, after {second_took:?} (the first took \
         {first_took:?}); the first open's dead-man-switch claim must not outlive its open"
    );
    second
        .execute("INSERT INTO t(v) VALUES ('second')")
        .await
        .expect("second connection commit");
    first
        .execute("INSERT INTO t(v) VALUES ('first')")
        .await
        .expect("first connection commit");
    let mut expected: Vec<String> = seeded.iter().map(|v| (*v).to_owned()).collect();
    expected.push("second".to_owned());
    expected.push("first".to_owned());
    assert_eq!(
        frank_rows(&first).await,
        expected,
        "{context}: the first connection reads both commits"
    );
    assert_eq!(
        frank_rows(&second).await,
        expected,
        "{context}: the second connection reads both commits"
    );
    second.close().await.expect("second close");
    first.close().await.expect("first close");
    let (integrity, rows) = stock_rows(db);
    assert_eq!(
        (integrity.as_str(), rows),
        ("ok", expected),
        "{context}: stock reading the database afterwards"
    );
}

#[test]
fn the_open_after_a_last_close_builds_a_valid_index_and_lets_peers_in() {
    // Stock wrote the database and its last close removed -wal and -shm.
    let stock_dir = tempfile::tempdir().expect("tempdir");
    let db = stock_seed(stock_dir.path());
    asupersync::test_utils::run_test(|| async {
        reopen_after_last_close("stock-written", &db, &["a", "b", "c"], true).await;
    });

    // fsqlite created the database; its own last close removed -wal and -shm.
    let frank_dir = tempfile::tempdir().expect("tempdir");
    let db = frank_dir.path().join("fresh.db");
    asupersync::test_utils::run_test(|| async {
        let (conn, _) = open_and_time(&db).await;
        conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
            .await
            .expect("create");
        conn.execute("INSERT INTO t(v) VALUES ('x'), ('y')")
            .await
            .expect("insert");
        conn.close().await.expect("close");
    });
    assert_closed_clean(&db, "fsqlite-written");
    asupersync::test_utils::run_test(|| async {
        reopen_after_last_close("fsqlite-written", &db, &["x", "y"], true).await;
    });

    // A rollback-journal database: the open's request reaches no attachment.
    let rollback_dir = tempfile::tempdir().expect("tempdir");
    let db = rollback_dir.path().join("fresh.db");
    rusqlite::Connection::open(&db)
        .expect("stock open")
        .execute_batch(
            "PRAGMA journal_mode=DELETE;
             CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
             INSERT INTO t(v) VALUES ('r');",
        )
        .expect("stock seed");
    asupersync::test_utils::run_test(|| async {
        reopen_after_last_close("rollback-journal", &db, &["r"], false).await;
    });
}

#[test]
fn concurrent_opens_after_a_last_close_all_attach_and_coordinate() {
    const OPENERS: usize = 6;
    let dir = tempfile::tempdir().expect("tempdir");
    let db = stock_seed(dir.path());
    let barrier = std::sync::Arc::new(std::sync::Barrier::new(OPENERS));
    let handles: Vec<_> = (0..OPENERS)
        .map(|index| {
            let db = db.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            std::thread::spawn(move || {
                asupersync::test_utils::run_test(|| async move {
                    barrier.wait();
                    // Each open must succeed within its busy timeout.
                    let (conn, _) = open_and_time(&db).await;
                    // Concurrent writers of one table page may be told to
                    // retry; an application retries them.
                    let deadline = Instant::now() + Duration::from_secs(30);
                    loop {
                        match conn
                            .execute(&format!("INSERT INTO t(v) VALUES ('opener-{index}')"))
                            .await
                        {
                            Ok(_) => break,
                            Err(error) if error.is_transient() && Instant::now() < deadline => {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            Err(error) => panic!("opener {index} commit: {error:?}"),
                        }
                    }
                    // Every opener holds its connection until all have committed.
                    loop {
                        let rows = frank_rows(&conn).await;
                        if rows.len() == 3 + OPENERS {
                            break;
                        }
                        assert!(
                            Instant::now() < deadline,
                            "opener {index} still reads {rows:?} after 30 s"
                        );
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    conn.close().await.expect("opener close");
                });
            })
        })
        .collect();
    for handle in handles {
        handle.join().expect("opener thread");
    }
    let (integrity, rows) = stock_rows(&db);
    assert_eq!(integrity, "ok");
    assert_eq!(rows.len(), 3 + OPENERS, "every opener's commit: {rows:?}");
    for index in 0..OPENERS {
        assert!(
            rows.contains(&format!("opener-{index}")),
            "opener {index}'s row: {rows:?}"
        );
    }
}

/// Region 0 of a `-shm` a recovery left half done: an invalid (zero) header,
/// stale page words for frames 1..=3 and their hash slots.
fn stale_shm_image() -> Vec<u8> {
    let mut shm = vec![0_u8; SEGMENT];
    for (index, page) in [2_u32, 3, 2].into_iter().enumerate() {
        let at = INDEX_HEADER + index * 4;
        shm[at..at + 4].copy_from_slice(&page.to_ne_bytes());
    }
    // Stock's slot for page P is P * 383 mod 8192; a collision takes the next.
    for (slot, frame) in [(766_usize, 1_u16), (1149, 2), (767, 3)] {
        let at = 16 * 1024 + slot * 2;
        shm[at..at + 2].copy_from_slice(&frame.to_ne_bytes());
    }
    shm
}

#[test]
fn a_shm_left_with_stale_index_words_is_rebuilt_in_full() {
    for peer_attached in [true, false] {
        let context = if peer_attached {
            "a peer attached first and still holds the dead-man-switch byte"
        } else {
            "no peer attached"
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let db = stock_seed(dir.path());
        std::fs::write(shm_of(&db), stale_shm_image()).expect("stale -shm");
        // The peer's attachment: its own open file description holding the
        // DMS byte SHARED, as every attached stock or fsqlite connection does.
        let peer = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(shm_of(&db))
            .expect("peer -shm open");
        if peer_attached {
            let lock = nix::libc::flock {
                l_type: nix::libc::c_short::try_from(nix::libc::F_RDLCK).expect("F_RDLCK"),
                l_whence: nix::libc::c_short::try_from(nix::libc::SEEK_SET).expect("SEEK_SET"),
                l_start: DMS_BYTE,
                l_len: 1,
                l_pid: 0,
            };
            nix::fcntl::fcntl(peer.as_fd(), nix::fcntl::FcntlArg::F_OFD_SETLK(&lock))
                .expect("the peer's DMS SHARED claim");
        }
        asupersync::test_utils::run_test(|| async {
            let (conn, _) = open_and_time(&db).await;
            assert_eq!(
                frank_rows(&conn).await,
                ["a", "b", "c"],
                "{context}: the rows"
            );
            index_is_valid_and_empty(&db).unwrap_or_else(|problem| {
                panic!("{context}: the stale index words must be rebuilt away, not kept: {problem}")
            });
            conn.execute("INSERT INTO t(v) VALUES ('d')")
                .await
                .expect("commit after the rebuild");
            assert_eq!(
                frank_rows(&conn).await,
                ["a", "b", "c", "d"],
                "{context}: after a commit"
            );
            conn.close().await.expect("close");
        });
        drop(peer);
        let (integrity, rows) = stock_rows(&db);
        assert_eq!(
            (integrity.as_str(), rows),
            (
                "ok",
                vec![
                    "a".to_owned(),
                    "b".to_owned(),
                    "c".to_owned(),
                    "d".to_owned()
                ]
            ),
            "{context}: stock reading the database afterwards"
        );
    }
}
