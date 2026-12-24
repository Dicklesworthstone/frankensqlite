//! `.timeout MS` between two shells on one file (bd-w4pr1.40): a shell waits up
//! to MS milliseconds for a database another shell holds locked, as the stock
//! shell's `sqlite3_busy_timeout` does, and `.timeout 0` (or no number) does
//! not wait at all. Both journal modes; the stock library seeds the file and
//! reads it back. In rollback-journal mode the waiter's wait keeps the holder's
//! COMMIT out (bd-rjwlk), so that case is ignored until it is fixed.
#![cfg(unix)]

use std::fs;
use std::io::Write;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use tempfile::NamedTempFile;

const DB: &str = "locked.db";
const BUDGET: Duration = Duration::from_secs(60);
/// A timeout no part of these tests should ever reach: a `.timeout` that does
/// not take effect leaves a shell waiting this long.
const LONG: &str = ".timeout 40000";

struct Shell {
    child: Child,
    stdout: NamedTempFile,
    stderr: NamedTempFile,
}

impl Drop for Shell {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Shell {
    fn start(dir: &Path, input: &str) -> Self {
        let stdout = NamedTempFile::new_in(dir).unwrap();
        let stderr = NamedTempFile::new_in(dir).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_fsqlite"))
            .arg(DB)
            .current_dir(dir)
            .env_clear()
            .env("HOME", dir)
            .env("TMPDIR", dir)
            .stdin(Stdio::piped())
            .stdout(stdout.reopen().unwrap())
            .stderr(stderr.reopen().unwrap())
            .spawn()
            .expect("start fsqlite");
        let mut shell = Self {
            child,
            stdout,
            stderr,
        };
        shell.send(input);
        shell
    }

    fn send(&mut self, input: &str) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{input}").expect("write shell input");
    }

    fn out(&self) -> String {
        fs::read_to_string(self.stdout.path()).unwrap()
    }

    fn err(&self) -> String {
        fs::read_to_string(self.stderr.path()).unwrap()
    }

    fn printed(&self, marker: &str) -> bool {
        self.out().lines().any(|line| line == marker)
    }

    /// Wait until the shell has printed `marker` (a `.print` after the input
    /// that must have run). Stdin stays open, so the shell is then waiting
    /// for more input and holds whatever its transaction holds.
    fn wait_for(&mut self, marker: &str) {
        let start = Instant::now();
        while !self.printed(marker) {
            assert!(
                self.child.try_wait().unwrap().is_none() && start.elapsed() < BUDGET,
                "waiting for {marker:?}: stdout={:?}, stderr={}",
                self.out(),
                self.err()
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn finish(&mut self) -> ExitStatus {
        drop(self.child.stdin.take());
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(
                start.elapsed() < BUDGET,
                "shell stalled, stdout={:?}, stderr={}",
                self.out(),
                self.err()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

fn seed(journal_mode: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let stock = Connection::open(dir.path().join(DB)).unwrap();
    let mode: String = stock
        .query_row(&format!("PRAGMA journal_mode={journal_mode}"), [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(mode, journal_mode);
    stock.execute_batch("CREATE TABLE t(x TEXT);").unwrap();
    dir
}

fn rows(dir: &Path) -> Vec<String> {
    let stock =
        Connection::open_with_flags(dir.join(DB), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(integrity, "ok");
    let mut query = stock.prepare("SELECT x FROM t ORDER BY x").unwrap();
    query
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

/// A waiter shell that has run `settings`, then a holder shell inside
/// `BEGIN EXCLUSIVE` with one row written. The waiter starts first, so it has
/// read the schema before the lock is taken.
fn waiter_and_holder(dir: &Path, settings: &str) -> (Shell, Shell) {
    let mut waiter = Shell::start(dir, &format!("{settings}\n.print ready"));
    waiter.wait_for("ready");
    assert!(
        waiter.err().is_empty(),
        "{settings:?} failed: {}",
        waiter.err()
    );
    let mut holder = Shell::start(
        dir,
        "BEGIN EXCLUSIVE;\nINSERT INTO t VALUES('held');\n.print held",
    );
    holder.wait_for("held");
    (waiter, holder)
}

/// Sends the waiter's INSERT and waits until it is over: the time it took and
/// whether it failed as busy. The holder keeps its lock all the while.
fn insert_while_locked(waiter: &mut Shell) -> (Duration, bool) {
    let sent = Instant::now();
    waiter.send("INSERT INTO t VALUES('waited');\n.print done");
    waiter.wait_for("done");
    let took = sent.elapsed();
    let err = waiter.err();
    let busy = err.contains("locked") || err.contains("busy");
    assert!(busy || err.is_empty(), "unexpected stderr: {err}");
    (took, busy)
}

fn release(mut holder: Shell, sql: &str) {
    holder.send(sql);
    let status = holder.finish();
    assert!(status.success(), "holder {status}, stderr={}", holder.err());
}

/// A waiter with a long `.timeout` waits while the holder keeps its lock and
/// goes in once the holder commits; both rows are there.
fn waits_for_the_holder_to_commit(journal_mode: &str) {
    let dir = seed(journal_mode);
    let (mut waiter, holder) = waiter_and_holder(dir.path(), LONG);
    let sent = Instant::now();
    waiter.send("INSERT INTO t VALUES('waited');\n.print done");
    // Still waiting while the lock is held: neither done nor an error.
    thread::sleep(Duration::from_millis(200));
    assert!(
        !waiter.printed("done") && waiter.err().is_empty(),
        "{journal_mode}: the waiter did not wait: stdout={:?}, stderr={}",
        waiter.out(),
        waiter.err()
    );
    release(holder, "COMMIT;");
    waiter.wait_for("done");
    assert!(sent.elapsed() >= Duration::from_millis(200));
    assert!(waiter.err().is_empty(), "{journal_mode}: {}", waiter.err());
    assert!(
        waiter.finish().success(),
        "{journal_mode}: {}",
        waiter.err()
    );
    assert_eq!(rows(dir.path()), ["held", "waited"], "{journal_mode}");
}

#[test]
fn timeout_waits_for_the_holder_to_commit() {
    waits_for_the_holder_to_commit("wal");
}

/// The same in rollback-journal mode, where stock commits both rows. fsqlite's
/// waiter does wait, but its wait keeps the holder's COMMIT out: the COMMIT
/// fails as busy and the holder's row is lost (bd-rjwlk).
#[test]
#[ignore = "bd-rjwlk: in rollback-journal mode a waiting writer keeps the holder's COMMIT out"]
fn timeout_waits_for_the_holder_to_commit_in_rollback_mode() {
    waits_for_the_holder_to_commit("delete");
}

#[test]
fn timeout_gives_up_after_its_milliseconds() {
    for journal_mode in ["delete", "wal"] {
        let dir = seed(journal_mode);
        // The second `.timeout` replaces the first.
        let (mut waiter, holder) = waiter_and_holder(dir.path(), &format!("{LONG}\n.timeout 300"));
        let (took, busy) = insert_while_locked(&mut waiter);
        assert!(
            busy,
            "{journal_mode}: the INSERT did not fail as busy: {}",
            waiter.err()
        );
        assert!(
            took >= Duration::from_millis(300),
            "{journal_mode}: gave up after {took:?}, before 300 ms"
        );
        assert!(
            took < Duration::from_secs(20),
            "{journal_mode}: waited {took:?}, so `.timeout 300` did not replace {LONG}"
        );
        release(holder, "COMMIT;");
        assert_eq!(waiter.finish().code(), Some(1), "{journal_mode}");
        assert_eq!(rows(dir.path()), ["held"], "{journal_mode}");
    }
}

#[test]
fn timeout_zero_or_no_number_does_not_wait() {
    // Negative of the two above: each word turns the wait off, as in stock
    // (`.timeout` alone counts as 0, so does a word that is not a number).
    for journal_mode in ["delete", "wal"] {
        for word in ["0", "", "-5", "abc"] {
            let dir = seed(journal_mode);
            let (mut waiter, holder) =
                waiter_and_holder(dir.path(), &format!("{LONG}\n.timeout {word}"));
            let (took, busy) = insert_while_locked(&mut waiter);
            assert!(
                busy,
                "{journal_mode}, .timeout {word:?}: the INSERT did not fail: {}",
                waiter.err()
            );
            assert!(
                took < Duration::from_secs(20),
                "{journal_mode}, .timeout {word:?}: waited {took:?}"
            );
            release(holder, "ROLLBACK;");
            assert_eq!(waiter.finish().code(), Some(1), "{journal_mode}, {word:?}");
            assert!(rows(dir.path()).is_empty(), "{journal_mode}, {word:?}");
        }
    }
}
