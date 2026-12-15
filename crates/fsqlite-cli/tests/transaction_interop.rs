//! File-backed shell transactions, including the on-disk state left at death.
#![cfg(unix)]

use std::fs;
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use rusqlite::{Connection, OpenFlags};
use tempfile::NamedTempFile;

const DB: &str = "dispatch.db";
const BUDGET: Duration = Duration::from_secs(30);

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
    fn start(dir: &Path, sql: &str) -> Self {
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
        shell.send(sql);
        shell
    }

    fn send(&mut self, sql: &str) {
        writeln!(self.child.stdin.as_mut().unwrap(), "{sql}").expect("write shell input");
    }

    fn out(&self) -> String {
        fs::read_to_string(self.stdout.path()).unwrap()
    }

    fn err(&self) -> String {
        fs::read_to_string(self.stderr.path()).unwrap()
    }

    // A row read inside the transaction is the barrier. Keep stdin open so
    // that neither EOF nor orderly connection shutdown can end the transaction.
    fn read_staged_row(&mut self) -> String {
        let start = Instant::now();
        loop {
            let out = self.out();
            assert!(
                self.child.try_wait().unwrap().is_none() && start.elapsed() < BUDGET,
                "waiting for a live transaction, stdout={out:?}, stderr={}",
                self.err()
            );
            if out.ends_with('\n') {
                return out;
            }
            thread::sleep(Duration::from_millis(10));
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

    fn success(mut self) -> String {
        let status = self.finish();
        assert!(status.success(), "shell {status}, stderr={}", self.err());
        self.out()
    }

    fn rejected(mut self, message: &str) {
        let status = self.finish();
        let err = self.err();
        assert_eq!(status.code(), Some(1), "expected {message}, stderr={err}");
        assert!(err.contains(message), "expected {message}, stderr={err}");
    }
}

fn seed() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let stock = Connection::open(dir.path().join(DB)).unwrap();
    stock
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE stock(sku TEXT PRIMARY KEY, qty INTEGER NOT NULL CHECK(qty>=0));
             CREATE TABLE pickup(code TEXT PRIMARY KEY, state TEXT NOT NULL);
             INSERT INTO stock VALUES ('lamp',95),('chair',33);
             INSERT INTO pickup VALUES ('lille-7','queued');",
        )
        .unwrap();
    dir
}

fn stock_check(path: &Path, qty: i64, state: &str) {
    let stock = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok", "SQLite checking {}", path.display());
    let mut query = stock
        .prepare("SELECT sku, qty, state FROM stock CROSS JOIN pickup ORDER BY sku")
        .unwrap();
    let rows: Vec<(String, i64, String)> = query
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("chair".to_owned(), 33, state.to_owned()),
            ("lamp".to_owned(), qty, state.to_owned())
        ],
        "SQLite reopening {}",
        path.display()
    );
}

const RESERVE: &str =
    "BEGIN; UPDATE stock SET qty=qty-3 WHERE sku='lamp'; SELECT qty FROM stock WHERE sku='lamp';";

#[test]
fn overlapping_writers_preserve_disjoint_commits_and_reject_stale_commit() {
    let dir = seed();
    let path = dir.path();
    let mut first = Shell::start(path, RESERVE);
    assert_eq!(first.read_staged_row(), "92\n", "first reservation");
    // The second process must finish while the first still holds dirty pages.
    let other = Shell::start(
        path,
        "BEGIN; UPDATE pickup SET state='packed' WHERE code='lille-7'; COMMIT;
         SELECT qty FROM stock WHERE sku='lamp';",
    );
    assert_eq!(other.success(), "95\n", "other writer saw a dirty row");
    first.send("COMMIT;");
    assert_eq!(first.success(), "92\n");
    stock_check(&path.join(DB), 92, "packed");

    let mut stale = Shell::start(path, RESERVE);
    assert_eq!(stale.read_staged_row(), "89\n", "second reservation");
    let winner = Shell::start(
        path,
        "BEGIN; UPDATE stock SET qty=90 WHERE sku='lamp'; COMMIT;",
    );
    assert_eq!(winner.success(), "");
    stale.send("COMMIT;");
    stale.rejected("snapshot conflict");
    stock_check(&path.join(DB), 90, "packed");
}

#[test]
fn killed_writer_recovers_only_the_committed_wal_transaction() {
    let dir = seed();
    let path = dir.path();
    let mut writer = Shell::start(
        path,
        "BEGIN; UPDATE stock SET qty=77 WHERE sku='lamp'; COMMIT;
         BEGIN; UPDATE stock SET qty=0 WHERE sku='lamp'; SELECT qty FROM stock WHERE sku='lamp';",
    );
    assert_eq!(writer.read_staged_row(), "0\n", "uncommitted write");
    writer.child.kill().expect("kill while transaction open");
    assert_eq!(
        writer.child.wait().unwrap().signal(),
        Some(nix::libc::SIGKILL)
    );
    assert!(path.join("dispatch.db-wal").metadata().unwrap().len() > 32);
    // A successful read of a checkpointed value would prove nothing about WAL replay.
    let main_only = path.join("without-wal.db");
    fs::copy(path.join(DB), &main_only).unwrap();
    stock_check(&main_only, 95, "queued");
    let recovered = Shell::start(
        path,
        "SELECT qty FROM stock WHERE sku='lamp'; PRAGMA integrity_check;",
    );
    assert_eq!(recovered.success(), "77\nok\n", "post-crash recovery");
    stock_check(&path.join(DB), 77, "queued");
}

#[test]
fn sqlite_reads_indexed_edits_but_no_partial_failed_transaction() {
    let dir = seed();
    let path = dir.path();
    let update = Shell::start(
        path,
        "CREATE INDEX stock_qty ON stock(qty);
         BEGIN; UPDATE stock SET qty=qty-5 WHERE sku='lamp';
         UPDATE pickup SET state='sent' WHERE code='lille-7'; COMMIT;",
    );
    assert_eq!(update.success(), "");
    let mut invalid = Shell::start(
        path,
        "BEGIN; UPDATE pickup SET state='cancelled' WHERE code='lille-7';
         SELECT state FROM pickup WHERE code='lille-7';",
    );
    assert_eq!(invalid.read_staged_row(), "cancelled\n", "before rejection");
    invalid.send("UPDATE stock SET qty=-1 WHERE sku='chair';");
    invalid.rejected("CHECK constraint failed");
    stock_check(&path.join(DB), 90, "sent");
    let stock =
        Connection::open_with_flags(path.join(DB), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let sku: String = stock
        .query_row(
            "SELECT sku FROM stock INDEXED BY stock_qty WHERE qty=90",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(sku, "lamp");
}

#[test]
fn dump_restores_typed_delivery_notes_in_sqlite() {
    let dir = seed();
    let path = dir.path();
    let source = Connection::open(path.join(DB)).unwrap();
    source
        .execute_batch(
            "CREATE TABLE delivery(id INTEGER PRIMARY KEY, note, receipt);
             INSERT INTO delivery VALUES
               (7, 'Driver''s copy' || char(13,10) || 'Café' || char(0) || 'rear', X'0080FF'),
               (8, NULL, X''), (9, '', NULL);",
        )
        .unwrap();
    drop(source);
    let dump = Shell::start(path, ".dump").success();
    let copy = path.join("restored.db");
    let restored = Connection::open(&copy).unwrap();
    restored
        .execute_batch(&dump)
        .expect("restore shell SQL in SQLite");
    assert!(restored.is_autocommit(), "dump left a transaction open");
    drop(restored);
    stock_check(&copy, 95, "queued");
    let restored = Connection::open_with_flags(&copy, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = restored
        .prepare("SELECT id, note, receipt FROM delivery ORDER BY id")
        .unwrap();
    let rows = statement
        .query_map([], |r| {
            let id: i64 = r.get(0)?;
            let note: Option<String> = r.get(1)?;
            let receipt: Option<Vec<u8>> = r.get(2)?;
            Ok((id, note, receipt))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            (
                7,
                Some("Driver's copy\r\nCafé\0rear".to_owned()),
                Some(vec![0, 128, 255])
            ),
            (8, None, Some(vec![])),
            (9, Some(String::new()), None),
        ]
    );
}

#[cfg(feature = "fts5")]
#[test]
fn scoped_search_after_edits_preserves_ranking_and_markup() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let build = Shell::start(
        path,
        "CREATE VIRTUAL TABLE notes USING fts5(title,body);
         INSERT INTO notes(rowid,title,body) VALUES
           (11,'Loading dock','key stored in office'),(16,'Loading','loading dock moved'),
           (37,'Dock gate','loading ramp'),(52,'Ramp closed','loading dock moved');
         UPDATE notes SET title='Loading dock loading' WHERE rowid=37;
         DELETE FROM notes WHERE rowid=11;",
    );
    assert_eq!(build.success(), "");
    let sql = "SELECT rowid,highlight(notes,0,'[',']'),highlight(notes,1,'[',']')
               FROM notes WHERE notes MATCH 'title:loading' ORDER BY bm25(notes),rowid;";
    let found = Shell::start(path, sql).success();
    assert_eq!(
        found,
        "37|[Loading] dock [loading]|loading ramp\n16|[Loading]|loading dock moved\n"
    );
    let stock =
        Connection::open_with_flags(path.join(DB), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    let mut statement = stock.prepare(sql).unwrap();
    let rows = statement
        .query_map([], |r| {
            let id: i64 = r.get(0)?;
            let title: String = r.get(1)?;
            let body: String = r.get(2)?;
            Ok(format!("{id}|{title}|{body}\n"))
        })
        .unwrap()
        .collect::<Result<String, _>>()
        .unwrap();
    assert_eq!(found, rows, "SQLite reading the shell's index");
}
