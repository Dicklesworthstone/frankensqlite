//! GH#534: a writer killed after its WAL commit frame is durable but before
//! it publishes the shared WAL index (`-shm`) leaves a committed WAL tail that
//! no live connection will ever publish. Every later opener bound its
//! snapshot from the stale index, and every COMMIT on it then spent the whole
//! busy timeout (5 s) and failed with `BusyRecovery`, in every new process,
//! forever. Stock SQLite reads the same files with the dead writer's commit.
//!
//! Expected, matching stock SQLite:
//! - the next connection's first COMMIT succeeds at once, on top of every
//!   commit the WAL holds (the same rows stock reads from a copy of the
//!   post-crash files), and `PRAGMA integrity_check` is `ok`;
//! - a crash at any step of a commit leaves the commit either wholly present
//!   or wholly absent, the same way stock reads it;
//! - a connection that stayed open in another process across the crash still
//!   commits, retrying at most a transaction refused with `BusySnapshot`;
//! - a writer that is alive between its WAL sync and its publication is never
//!   mistaken for a dead one: readers keep the published prefix meanwhile;
//! - a recovery that dies partway is redone by the next opener;
//! - a transaction whose snapshot predates the dead writer's commit ends on
//!   top of it, with the dead writer's rows intact, as stock's application
//!   retry leaves them: one that returned nothing is replayed inside COMMIT
//!   (bd-q4o7z, a3d329d47); one that read is refused at once with a retryable
//!   `BusySnapshot`, and its retry commits (bd-c7onh).
//!
//! The writers are child processes killed for real (SIGKILL), or stopped at a
//! named commit step by the `fault-injection` crash points, which abort the
//! process the same way. POSIX locks are per process, so the dead writer must
//! not share this process.

#![cfg(all(unix, feature = "native"))]
// The async engine futures nest deeply; match the other integration suites.
#![recursion_limit = "512"]

use std::io::{BufRead as _, Write as _};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

const CHILD_TEST: &str = "gh534_child_process";
const CHILD_ROLE_ENV: &str = "FSQLITE_GH534_CHILD_ROLE";
const CHILD_DB_ENV: &str = "FSQLITE_GH534_CHILD_DB";
const CHILD_COMMITS_ENV: &str = "FSQLITE_GH534_CHILD_COMMITS";
const WITNESS: &str = "gh534:";
/// Process crash point environment, as `fsqlite_wal::fault_hooks` reads it.
#[cfg(feature = "fault-injection")]
const CRASH_POINT_ENV: &str = "FSQLITE_CRASH_POINT";
#[cfg(feature = "fault-injection")]
const CRASH_AFTER_ENV: &str = "FSQLITE_CRASH_AFTER";
#[cfg(feature = "fault-injection")]
const CRASH_ACTION_ENV: &str = "FSQLITE_CRASH_ACTION";
const CRASH_PAUSED_WITNESS: &str = "fsqlite-crash-point-paused:";
/// The commit window GH#534 is about: durable in the WAL, not yet indexed.
#[cfg(feature = "fault-injection")]
const SYNC_BEFORE_PUBLISH: &str = "commit_after_wal_sync_before_publish";
/// A first COMMIT after the crash must not come near the 5 s busy timeout.
const PROMPT: Duration = Duration::from_secs(2);

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut path = db.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

fn db_str(db: &Path) -> &str {
    db.to_str().expect("utf-8 path")
}

/// The reporter's connection settings.
async fn open(db: &Path) -> Connection {
    let conn = Connection::open(db_str(db)).await.expect("open");
    conn.execute("PRAGMA journal_mode = WAL").await.expect("wal");
    conn.execute("PRAGMA synchronous = FULL").await.expect("synchronous");
    conn.execute("PRAGMA fsqlite.stmt_microbatch = OFF")
        .await
        .expect("microbatch off");
    conn
}

/// A fresh WAL database holding `items(1)`, closed without a checkpoint.
async fn create(dir: &Path) -> PathBuf {
    let db = dir.join("b.db");
    let conn = open(&db).await;
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        .await
        .expect("create");
    conn.execute("INSERT INTO items VALUES (1)")
        .await
        .expect("seed");
    conn.close_without_checkpoint().await.expect("close");
    db
}

async fn count(conn: &Connection) -> Result<i64, FrankenError> {
    match conn.query_row("SELECT count(*) FROM items").await?.values() {
        [SqliteValue::Integer(rows)] => Ok(*rows),
        other => panic!("unexpected count row {other:?}"),
    }
}

async fn integrity(conn: &Connection) -> String {
    let row = conn
        .query_row("PRAGMA integrity_check")
        .await
        .expect("integrity_check");
    match row.values() {
        [SqliteValue::Text(text)] => text.to_string(),
        other => panic!("unexpected integrity row {other:?}"),
    }
}

/// BEGIN / INSERT `id` / COMMIT once, timing the COMMIT.
async fn commit_one(conn: &Connection, id: i64) -> (Result<usize, FrankenError>, Duration) {
    conn.execute("BEGIN").await.expect("begin");
    conn.execute(&format!("INSERT INTO items VALUES ({id})"))
        .await
        .expect("insert");
    let started = Instant::now();
    let result = conn.execute("COMMIT").await;
    (result, started.elapsed())
}

/// Copy the post-crash main/WAL/`-shm` files and count `items` there with
/// stock SQLite. Stock rebuilds the index from every valid WAL commit frame.
fn stock_count_of_copy(db: &Path, into: &Path) -> i64 {
    std::fs::create_dir_all(into).expect("copy dir");
    let copy = into.join("b.db");
    for suffix in ["", "-wal", "-shm"] {
        let source = sidecar(db, suffix);
        if source.exists() {
            std::fs::copy(&source, sidecar(&copy, suffix)).expect("copy post-crash file");
        }
    }
    let stock = rusqlite::Connection::open(&copy).expect("stock open copy");
    let rows: i64 = stock
        .query_row("SELECT count(*) FROM items", [], |row| row.get(0))
        .expect("stock count");
    let check: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("stock integrity");
    assert_eq!(check, "ok", "stock reads the post-crash files as intact");
    rows
}

/// The checks every crash scenario ends with: the next writer commits at
/// once on top of exactly what stock reads, and stock reads the result.
async fn assert_next_writer_commits_on_top(db: &Path, stock_rows: i64, context: &str) {
    let conn = open(db).await;
    let before = count(&conn).await.expect("count after crash");
    assert_eq!(before, stock_rows, "{context}: fsqlite reads what stock reads");
    let (result, took) = commit_one(&conn, 1_000_000).await;
    result.unwrap_or_else(|error| panic!("{context}: first COMMIT after the crash: {error}"));
    assert!(took < PROMPT, "{context}: first COMMIT took {took:?}");
    assert_eq!(count(&conn).await.expect("count"), stock_rows + 1, "{context}");
    assert_eq!(integrity(&conn).await, "ok", "{context}");
    conn.close_without_checkpoint().await.expect("close");
    let after = db.parent().expect("dir").join(format!("stock-after-{}", context.replace(' ', "-")));
    assert_eq!(
        stock_count_of_copy(db, &after),
        stock_rows + 1,
        "{context}: stock reads the new commit and every earlier one"
    );
}

#[test]
fn sigkill_during_a_commit_loop_never_blocks_the_next_commit() {
    let trials: u64 = std::env::var("GH534_TRIALS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(20);
    asupersync::test_utils::run_test(|| async move {
        for trial in 0..trials {
            let dir = tempfile::tempdir().expect("tempdir");
            let db = create(dir.path()).await;
            let mut writer = ChildProcess::spawn("writer", &db, &[]);
            writer.witness("committing");
            // Land the kill at varied points of the commit cycle.
            std::thread::sleep(Duration::from_millis(1 + (trial * 7_919) % 40));
            writer.sigkill();
            let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
            assert!(stock_rows >= 1);
            assert_next_writer_commits_on_top(&db, stock_rows, &format!("trial {trial}")).await;
        }
    });
}

/// Seed a WAL database at `dir/name` with `items(1)` and close it WITH its
/// checkpoint so the next writer starts a fresh WAL generation.
async fn init_checkpointed_db(dir: &Path, name: &str) -> PathBuf {
    let db = dir.join(name);
    let conn = open(&db).await;
    conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
        .await
        .expect("create");
    conn.execute("INSERT INTO items VALUES (1)")
        .await
        .expect("seed");
    conn.close().await.expect("close with checkpoint");
    db
}

/// GH#534 downstream multi-database shape: two WAL databases are initialized
/// and closed with checkpoints, a writer holds both open while committing to
/// the second and is SIGKILLed within its first few milliseconds, and the
/// reopening process opens both databases and must commit immediately on top
/// of exactly the rows stock SQLite sees.
#[test]
fn sigkill_with_peer_database_after_checkpointed_close_recovers() {
    let trials: u64 = std::env::var("GH534_TRIALS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(20);
    asupersync::test_utils::run_test(|| async move {
        for trial in 0..trials {
            let dir = tempfile::tempdir().expect("tempdir");
            let peer = init_checkpointed_db(dir.path(), "peer.db").await;
            let db = init_checkpointed_db(dir.path(), "b.db").await;
            let mut writer = ChildProcess::spawn("peer_writer", &db, &[]);
            writer.witness("committing");
            std::thread::sleep(Duration::from_millis(1 + trial % 8));
            writer.sigkill();
            let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
            assert!(
                stock_rows >= 1,
                "peer trial {trial}: stock reads {stock_rows} rows"
            );
            let _peer_conn = open(&peer).await;
            assert_next_writer_commits_on_top(&db, stock_rows, &format!("peer-db trial {trial}"))
                .await;
        }
    });
}

/// GH#534 deterministic stale-SHM construction: commit row 1, preserve the
/// `-shm` image, commit row 2, then restore the earlier `-shm` so both index
/// header copies are valid and equal at the older `mxFrame` while row 2's
/// valid commit frame sits past `mxFrame` in the WAL. Reopening must adopt
/// row 2 and allow an immediate commit without `BusyRecovery`.
#[test]
fn stale_shm_snapshot_recovers_unpublished_committed_tail() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = create(dir.path()).await;
        let shm_path = sidecar(&db, "-shm");
        let stale_shm_bytes = std::fs::read(&shm_path).expect("read initial -shm");

        let writer = open(&db).await;
        let (res, _) = commit_one(&writer, 2).await;
        res.expect("commit row 2");
        writer.close_without_checkpoint().await.expect("close");

        std::fs::write(&shm_path, &stale_shm_bytes).expect("restore stale -shm");

        let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
        assert_eq!(stock_rows, 2, "stock recovers committed row 2 past mxFrame");
        assert_next_writer_commits_on_top(&db, stock_rows, "stale-shm").await;
    });
}

/// A killed writer's `-shm` locks are gone by the time it is reaped, as a
/// stock process's are. Our locks are OFD locks, which live as long as their
/// open file description; the description that was also mapped kept the dead
/// writer's WRITE, reader-mark and DMS locks for several ms after waitpid
/// returned (measured 2026-11-16: still held 9 ms after the reap). The next
/// opener then took the dead writer for a live one and read only the
/// published prefix, without the durable commit stock reads (the 1-in-100
/// failure of the test above), and a stock opener took itself for a second
/// connection instead of the first attacher that rebuilds the index.
#[test]
fn a_killed_writers_shm_locks_are_gone_when_it_is_reaped() {
    let trials: u64 = std::env::var("GH534_TRIALS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(40);
    asupersync::test_utils::run_test(|| async move {
        let mut held = Vec::new();
        for trial in 0..trials {
            let dir = tempfile::tempdir().expect("tempdir");
            let db = create(dir.path()).await;
            let mut writer = ChildProcess::spawn("writer", &db, &[]);
            writer.witness("committing");
            std::thread::sleep(Duration::from_millis(1 + (trial * 7_919) % 40));
            writer.sigkill();
            // At once: nothing of this process holds a lock on the file.
            let shm = std::fs::File::open(sidecar(&db, "-shm")).expect("open -shm");
            for (byte, name) in [(120, "WRITE"), (128, "DMS")] {
                if let Some(lock_type) = ofd_lock_conflict(&shm, byte) {
                    held.push(format!("trial {trial}: {name} {lock_type}"));
                }
            }
        }
        assert!(
            held.is_empty(),
            "a reaped writer's -shm locks were still held: {held:?}"
        );
    });
}

/// The type of a lock another open file description holds on `byte`, if any.
fn ofd_lock_conflict(file: &std::fs::File, byte: i64) -> Option<&'static str> {
    use nix::libc;
    let mut probe = libc::flock {
        l_type: libc::c_short::try_from(libc::F_WRLCK).expect("F_WRLCK fits"),
        l_whence: libc::c_short::try_from(libc::SEEK_SET).expect("SEEK_SET fits"),
        l_start: byte,
        l_len: 1,
        l_pid: 0,
    };
    nix::fcntl::fcntl(file, nix::fcntl::FcntlArg::F_OFD_GETLK(&mut probe)).expect("F_OFD_GETLK");
    match i32::from(probe.l_type) {
        libc::F_UNLCK => None,
        libc::F_RDLCK => Some("read"),
        _ => Some("write"),
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn a_crash_at_any_commit_step_leaves_the_commit_whole_or_absent_like_stock() {
    // The fifth commit (id 6) dies at `point`; four committed before it.
    for (point, expected) in [
        ("commit_after_certificate", &[5][..]),
        // The appended frames may or may not have reached the file.
        ("commit_after_frame_append", &[5, 6][..]),
        (SYNC_BEFORE_PUBLISH, &[6][..]),
        ("commit_after_publish_before_unlock", &[6][..]),
    ] {
        asupersync::test_utils::run_test(|| async move {
            let dir = tempfile::tempdir().expect("tempdir");
            let db = create(dir.path()).await;
            let mut writer = ChildProcess::spawn(
                "writer",
                &db,
                &[(CRASH_POINT_ENV, point), (CRASH_AFTER_ENV, "5")],
            );
            writer.wait_aborted();
            let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
            assert!(
                expected.contains(&stock_rows),
                "{point}: stock reads {stock_rows} rows, expected one of {expected:?}"
            );
            assert_next_writer_commits_on_top(&db, stock_rows, point).await;
        });
    }
}

#[cfg(feature = "fault-injection")]
#[test]
fn a_connection_open_across_the_crash_keeps_committing() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = create(dir.path()).await;
        let mut survivor = ChildProcess::spawn("survivor", &db, &[]);
        assert_eq!(survivor.witness("ready"), "1");
        // The third commit (id 4) is durable but never published.
        let mut writer = ChildProcess::spawn(
            "writer",
            &db,
            &[(CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH), (CRASH_AFTER_ENV, "3")],
        );
        writer.wait_aborted();
        survivor.signal("commit");
        let report = survivor.witness("committed");
        let (attempts, millis) = report.split_once(' ').expect("attempts and millis");
        let attempts: u32 = attempts.parse().expect("attempts");
        let millis: u64 = millis.parse().expect("millis");
        assert!(attempts <= 2, "the survivor needed {attempts} attempts");
        assert!(millis < 2_000, "the survivor took {millis} ms");
        assert_eq!(survivor.witness("rows"), "5", "1 + 3 recovered + its own");
        survivor.wait_success();
        let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
        assert_eq!(stock_rows, 5);
        assert_next_writer_commits_on_top(&db, stock_rows, "after survivor").await;
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn a_live_writer_between_sync_and_publish_is_not_taken_for_dead() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = create(dir.path()).await;
        let mut writer = ChildProcess::spawn(
            "writer",
            &db,
            &[
                (CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH),
                (CRASH_AFTER_ENV, "3"),
                (CRASH_ACTION_ENV, "pause"),
                (CHILD_COMMITS_ENV, "3"),
            ],
        );
        writer.wait_paused();
        // The third commit is durable and its writer alive: a reader keeps
        // the published prefix and must not try to rebuild the index under
        // the live publisher (which would also fail busy against its WRITE).
        let reader = Connection::open(db_str(&db)).await.expect("open reader");
        let started = Instant::now();
        assert_eq!(count(&reader).await.expect("read beside a live writer"), 3);
        assert!(started.elapsed() < PROMPT);
        writer.signal("resume");
        assert_eq!(writer.witness("done"), "3");
        assert_eq!(count(&reader).await.expect("read after publication"), 4);
        writer.signal("exit");
        writer.wait_success();
        reader.close_without_checkpoint().await.expect("close reader");
        let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
        assert_eq!(stock_rows, 4);
        assert_next_writer_commits_on_top(&db, stock_rows, "after live writer").await;
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn reopening_repeatedly_after_the_crash_stays_consistent() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = create(dir.path()).await;
        let mut writer = ChildProcess::spawn(
            "writer",
            &db,
            &[(CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH), (CRASH_AFTER_ENV, "3")],
        );
        writer.wait_aborted();
        let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
        assert_eq!(stock_rows, 4);
        for reopen in 0..3 {
            let conn = Connection::open(db_str(&db)).await.expect("reopen");
            assert_eq!(count(&conn).await.expect("count"), stock_rows, "reopen {reopen}");
            conn.close_without_checkpoint().await.expect("close");
        }
        assert_next_writer_commits_on_top(&db, stock_rows, "after reopens").await;
    });
}

#[cfg(feature = "fault-injection")]
#[test]
fn a_recovery_that_dies_partway_is_redone_by_the_next_opener() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = create(dir.path()).await;
        let mut writer = ChildProcess::spawn(
            "writer",
            &db,
            &[(CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH), (CRASH_AFTER_ENV, "3")],
        );
        writer.wait_aborted();
        let mut recoverer = ChildProcess::spawn(
            "reader",
            &db,
            &[
                (CRASH_POINT_ENV, "index_recovery_before_header_publish"),
                (CRASH_AFTER_ENV, "1"),
            ],
        );
        recoverer.wait_aborted();
        let stock_rows = stock_count_of_copy(&db, &dir.path().join("stock"));
        assert_eq!(stock_rows, 4, "a half-done index rebuild loses no commit");
        assert_next_writer_commits_on_top(&db, stock_rows, "after dead recovery").await;
    });
}

/// Every `items` id, in order.
#[cfg(feature = "fault-injection")]
async fn ids(conn: &Connection) -> Vec<i64> {
    conn.query("SELECT id FROM items ORDER BY id")
        .await
        .expect("ids")
        .iter()
        .map(|row| match row.values() {
            [SqliteValue::Integer(id)] => *id,
            other => panic!("unexpected id row {other:?}"),
        })
        .collect()
}

/// Every `items` id as stock reads a copy of the files (see
/// [`stock_count_of_copy`], which also checks stock's integrity).
#[cfg(feature = "fault-injection")]
fn stock_ids_of_copy(db: &Path, into: &Path) -> Vec<i64> {
    stock_count_of_copy(db, into);
    let stock = rusqlite::Connection::open(into.join("b.db")).expect("stock open copy");
    let mut ids = stock
        .prepare("SELECT id FROM items ORDER BY id")
        .expect("stock prepare");
    ids.query_map([], |row| row.get(0))
        .expect("stock ids")
        .map(|id| id.expect("stock id"))
        .collect()
}

/// How a transaction begun before the dead writer's crash ends.
#[cfg(feature = "fault-injection")]
struct BegunBeforeTheCrash {
    commit: Result<usize, FrankenError>,
    commit_took: Duration,
    rows: Vec<i64>,
    stock_rows: Vec<i64>,
}

/// The writer's third commit (id 4) is durable in the WAL but never
/// published. A transaction binds its snapshot on the published prefix
/// (ids 1-3), INSERTs 500 and, with `read`, reads the table; then the writer
/// is SIGKILLed and the transaction COMMITs. A refused COMMIT is retried as
/// an application would: ROLLBACK, then the same transaction again. The rows
/// are what fsqlite and stock (from a copy of the files) read at the end.
#[cfg(feature = "fault-injection")]
async fn begun_before_the_crash(read: bool) -> BegunBeforeTheCrash {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = create(dir.path()).await;
    let mut writer = ChildProcess::spawn(
        "writer",
        &db,
        &[
            (CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH),
            (CRASH_AFTER_ENV, "3"),
            (CRASH_ACTION_ENV, "pause"),
        ],
    );
    writer.wait_paused();
    // Bind a snapshot while the writer is alive and holds WRITE.
    let conn = open(&db).await;
    conn.execute("BEGIN").await.expect("begin");
    conn.execute("INSERT INTO items VALUES (500)")
        .await
        .expect("insert on the published prefix");
    if read {
        assert_eq!(
            ids(&conn).await,
            [1, 2, 3, 500],
            "the snapshot predates the writer's durable commit"
        );
    }
    writer.sigkill();
    let started = Instant::now();
    let commit = conn.execute("COMMIT").await;
    let commit_took = started.elapsed();
    if commit.is_err() {
        let _ = conn.execute("ROLLBACK").await;
        let (result, took) = commit_one(&conn, 500).await;
        result.expect("the retried transaction commits");
        assert!(took < PROMPT, "retry took {took:?}");
    }
    let rows = ids(&conn).await;
    assert_eq!(integrity(&conn).await, "ok");
    conn.close_without_checkpoint().await.expect("close");
    let stock_rows = stock_ids_of_copy(&db, &dir.path().join("stock"));
    BegunBeforeTheCrash {
        commit,
        commit_took,
        rows,
        stock_rows,
    }
}

/// bd-q4o7z's COMMIT replay (a3d329d47) re-runs a transaction that returned
/// nothing on a fresh snapshot within busy_timeout, as the application's
/// retry would. So a write-only transaction whose snapshot predates the dead
/// writer's durable commit commits at once on top of it (bd-c7onh). Stock
/// refuses the same interleaving with SQLITE_BUSY_SNAPSHOT and the
/// application retries: the rows end the same. A lost update (the dead
/// writer's row 4 missing, or its pages overwritten from the stale snapshot)
/// fails the row check.
#[cfg(feature = "fault-injection")]
#[test]
fn a_write_only_transaction_begun_before_the_crash_is_replayed_on_top_of_it() {
    asupersync::test_utils::run_test(|| async {
        let outcome = begun_before_the_crash(false).await;
        if let Err(error) = &outcome.commit {
            panic!("the replayed COMMIT was refused: {error:?}");
        }
        assert!(
            outcome.commit_took < PROMPT,
            "the replayed COMMIT took {:?}",
            outcome.commit_took
        );
        assert_eq!(outcome.rows, [1, 2, 3, 4, 500], "1, the dead writer's 2-4, and 500");
        assert_eq!(outcome.stock_rows, outcome.rows, "stock reads the same rows");
    });
}

/// A transaction that returned rows is not replayed (what it returned could
/// change), so its COMMIT is refused at once with a retryable `BusySnapshot`,
/// and its retry commits on top of the dead writer's commit.
#[cfg(feature = "fault-injection")]
#[test]
fn a_transaction_that_read_before_the_crash_gets_a_prompt_retryable_conflict() {
    asupersync::test_utils::run_test(|| async {
        let outcome = begun_before_the_crash(true).await;
        let error = outcome
            .commit
            .as_ref()
            .expect_err("the snapshot predates a durable commit");
        assert!(
            matches!(error, FrankenError::BusySnapshot { .. }),
            "refused with {error:?}"
        );
        assert!(
            outcome.commit_took < Duration::from_secs(1),
            "refused after {:?}",
            outcome.commit_took
        );
        assert_eq!(
            outcome.rows,
            [1, 2, 3, 4, 500],
            "1, the dead writer's 2-4, and the retry's 500"
        );
        assert_eq!(outcome.stock_rows, outcome.rows, "stock reads the same rows");
    });
}

/// bd-nga3r: a connection whose own commit was the last one published keeps
/// its snapshot and its append baseline while the shared header stays put,
/// so neither its BEGIN nor its COMMIT reads the WAL file. A peer that dies
/// in the very next commit moves no header: only the append mark it left in
/// `-shm` tells this connection that a durable commit lies past `mxFrame`.
/// Without the mark the COMMIT writes over it and the dead writer's rows are
/// lost.
///
/// The peer dies in its first commit, in a later one, and in one too large
/// for a single inline write, which takes the asynchronous append: each must
/// leave the mark.
#[cfg(feature = "fault-injection")]
#[test]
fn the_last_committer_does_not_write_over_a_peer_that_died_in_the_next_commit() {
    for (earlier_commits, last_rows) in [(0_i64, 1_i64), (3, 1), (3, 60_000)] {
        asupersync::test_utils::run_test(|| async move {
            let context = format!("{earlier_commits} earlier commits, {last_rows} rows");
            let dir = tempfile::tempdir().expect("tempdir");
            let db = create(dir.path()).await;
            let mut writer = ChildProcess::spawn(
                "stepped_writer",
                &db,
                &[
                    (CRASH_POINT_ENV, SYNC_BEFORE_PUBLISH),
                    (CRASH_AFTER_ENV, &(earlier_commits + 1).to_string()),
                ],
            );
            writer.witness("ready");
            let mut expected = vec![1];
            for id in 2..2 + earlier_commits {
                writer.signal(&format!("{id} {id}"));
                writer.witness("committed");
                expected.push(id);
            }
            let survivor = open(&db).await;
            for id in 100..104 {
                let (result, _) = commit_one(&survivor, id).await;
                result.expect("the survivor commits beside an idle peer");
                expected.push(id);
            }
            let (first, last) = (10_000, 9_999 + last_rows);
            writer.signal(&format!("{first} {last}"));
            writer.wait_aborted();

            let started = Instant::now();
            let mut attempts = 0;
            loop {
                attempts += 1;
                match commit_one(&survivor, 500).await.0 {
                    Ok(_) => break,
                    Err(FrankenError::BusySnapshot { .. }) if attempts < 3 => {
                        let _ = survivor.execute("ROLLBACK").await;
                    }
                    Err(error) => panic!("{context}, attempt {attempts}: {error}"),
                }
            }
            assert!(
                started.elapsed() < PROMPT,
                "{context}: took {:?}",
                started.elapsed()
            );
            expected.push(500);
            expected.extend(first..=last);
            assert!(
                ids(&survivor).await == expected,
                "{context}: the dead writer's durable commit survives"
            );
            assert_eq!(integrity(&survivor).await, "ok", "{context}");
            survivor.close_without_checkpoint().await.expect("close");
            assert!(
                stock_ids_of_copy(&db, &dir.path().join("stock")) == expected,
                "{context}: stock reads the same rows"
            );
        });
    }
}

/// Child roles; a no-op unless the parent set the role environment.
#[test]
fn gh534_child_process() {
    let (Some(role), Some(db)) = (
        std::env::var_os(CHILD_ROLE_ENV),
        std::env::var_os(CHILD_DB_ENV),
    ) else {
        return;
    };
    let db = PathBuf::from(db);
    let commits: Option<i64> = std::env::var(CHILD_COMMITS_ENV)
        .ok()
        .map(|value| value.parse().expect("commit count"));
    asupersync::test_utils::run_test(|| async move {
        match role.to_str().expect("utf-8 role") {
            // The reporter's writer: BEGIN / INSERT / COMMIT in a loop.
            "writer" => {
                let conn = open(&db).await;
                witness("committing", "");
                let last = commits.map_or(i64::MAX, |n| n + 1);
                for id in 2..=last {
                    conn.execute("BEGIN").await.expect("begin");
                    conn.execute(&format!("INSERT INTO items VALUES ({id})"))
                        .await
                        .expect("insert");
                    conn.execute("COMMIT").await.expect("commit");
                }
                witness("done", &(last - 1).to_string());
                expect_line("exit");
            }
            // One transaction per `<first id> <last id>` line from the parent.
            "stepped_writer" => {
                let conn = open(&db).await;
                witness("ready", "");
                loop {
                    let line = parent_line();
                    let (first, last) = line.split_once(' ').expect("first and last id");
                    conn.execute("BEGIN").await.expect("begin");
                    conn.execute(&format!(
                        "INSERT INTO items WITH RECURSIVE n(i) AS (VALUES({first}) \
                         UNION ALL SELECT i + 1 FROM n WHERE i < {last}) SELECT i FROM n"
                    ))
                    .await
                    .expect("insert");
                    conn.execute("COMMIT").await.expect("stepped commit");
                    witness("committed", last);
                }
            }
            "peer_writer" => {
                let _peer_conn = open(&db.with_file_name("peer.db")).await;
                let conn = open(&db).await;
                witness("committing", "");
                for id in 2..=i64::MAX {
                    conn.execute("BEGIN").await.expect("begin");
                    conn.execute(&format!("INSERT INTO items VALUES ({id})"))
                        .await
                        .expect("insert");
                    conn.execute("COMMIT").await.expect("commit");
                }
            }
            "survivor" => {
                let conn = open(&db).await;
                witness("ready", &count(&conn).await.expect("count").to_string());
                expect_line("commit");
                let started = Instant::now();
                let mut attempts = 0;
                loop {
                    attempts += 1;
                    let (result, _) = commit_one(&conn, 900).await;
                    match result {
                        Ok(_) => break,
                        Err(FrankenError::BusySnapshot { .. }) if attempts < 3 => {
                            let _ = conn.execute("ROLLBACK").await;
                        }
                        Err(error) => panic!("survivor commit attempt {attempts}: {error}"),
                    }
                }
                let millis = started.elapsed().as_millis();
                witness("committed", &format!("{attempts} {millis}"));
                witness("rows", &count(&conn).await.expect("count").to_string());
                conn.close_without_checkpoint().await.expect("close");
            }
            "reader" => {
                let conn = Connection::open(db_str(&db)).await.expect("open");
                witness("rows", &count(&conn).await.expect("count").to_string());
            }
            other => panic!("unknown child role {other}"),
        }
    });
}

fn witness(tag: &str, value: &str) {
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{WITNESS}{tag} {value}").expect("witness");
    stdout.flush().expect("flush witness");
}

fn parent_line() -> String {
    let mut line = String::new();
    std::io::stdin().read_line(&mut line).expect("read parent line");
    line.trim().to_owned()
}

fn expect_line(expected: &str) {
    assert_eq!(parent_line(), expected);
}

/// One child running [`gh534_child_process`], killed if still alive on drop.
struct ChildProcess {
    child: std::process::Child,
    output: Receiver<String>,
    role: &'static str,
}

impl ChildProcess {
    fn spawn(role: &'static str, db: &Path, env: &[(&str, &str)]) -> Self {
        let mut command = Command::new(std::env::current_exe().expect("test binary"));
        command
            .args([CHILD_TEST, "--exact", "--nocapture", "--test-threads=1"])
            .env(CHILD_ROLE_ENV, role)
            .env(CHILD_DB_ENV, db.as_os_str())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped());
        for (key, value) in env {
            command.env(key, value);
        }
        let mut child = command.spawn().expect("spawn child");
        let stdout = child.stdout.take().expect("child stdout");
        let (sender, output) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                // The harness's `test ... ` banner may precede a witness.
                let witness = if let Some((_, witness)) = line.split_once(WITNESS) {
                    witness.to_owned()
                } else if let Some((_, point)) = line.split_once(CRASH_PAUSED_WITNESS) {
                    format!("paused {point}")
                } else {
                    continue;
                };
                if sender.send(witness).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            output,
            role,
        }
    }

    #[cfg(feature = "fault-injection")]
    fn signal(&mut self, line: &str) {
        let stdin = self.child.stdin.as_mut().expect("child stdin");
        writeln!(stdin, "{line}").expect("signal child");
        stdin.flush().expect("flush child stdin");
    }

    /// The value of the child's next `tag` witness.
    fn witness(&self, tag: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            let line = self.output.recv_timeout(remaining).unwrap_or_else(|error| {
                panic!("{} child produced no {tag} witness: {error}", self.role)
            });
            if let Some(value) = line.strip_prefix(tag) {
                return value.trim().to_owned();
            }
        }
    }

    #[cfg(feature = "fault-injection")]
    fn wait_paused(&self) {
        let point = self.witness("paused");
        assert_eq!(point, SYNC_BEFORE_PUBLISH, "{} paused elsewhere", self.role);
    }

    fn sigkill(&mut self) {
        self.child.kill().expect("SIGKILL child");
        let status = self.child.wait().expect("reap child");
        assert_eq!(status.signal(), Some(9), "{} child died by SIGKILL", self.role);
    }

    #[cfg(feature = "fault-injection")]
    fn wait_status(&mut self) -> std::process::ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Some(status) = self.child.try_wait().expect("poll child") {
                return status;
            }
            assert!(Instant::now() < deadline, "{} child did not exit", self.role);
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The crash point aborted the child (SIGABRT, no cleanup).
    #[cfg(feature = "fault-injection")]
    fn wait_aborted(&mut self) {
        let status = self.wait_status();
        assert_eq!(
            status.signal(),
            Some(6),
            "{} child should die at its crash point, exited with {status}",
            self.role
        );
    }

    #[cfg(feature = "fault-injection")]
    fn wait_success(&mut self) {
        let status = self.wait_status();
        assert!(status.success(), "{} child exited with {status}", self.role);
    }
}

impl Drop for ChildProcess {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
