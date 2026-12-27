//! bd-bexcl: in rollback-journal mode stock's `BEGIN EXCLUSIVE` takes the
//! EXCLUSIVE lock at BEGIN, so no other process reads until the transaction
//! ends; `BEGIN IMMEDIATE` takes RESERVED, beside which readers go on.
//! fsqlite's BEGIN EXCLUSIVE took RESERVED only, so another process went on
//! reading the committed rows beside it. In WAL mode the two are the same, in
//! stock and here.
//!
//! The holder (BEGIN, one INSERT, a hold, COMMIT) and the other process are
//! this test binary run again with `CHILD_ENV` set. Each case runs with each
//! engine in each role, stock with stock first as the oracle: a host so loaded
//! that stock misses the outcome asserted cannot judge fsqlite, and fails the
//! test. The cases:
//! - `read-now`: beside the uncommitted holder, a reader with no busy timeout
//!   counts the rows;
//! - `read-waits`: the same reader with a busy timeout, which counts once the
//!   holder has committed;
//! - `reader-first`: the other process reads in a transaction first; the
//!   holder's BEGIN EXCLUSIVE, with no busy timeout, comes while it reads and
//!   is refused; then the reader writes and commits with no busy timeout,
//!   which works only if the refused BEGIN left no lock behind.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use fsqlite::{Connection, SqliteValue};

const CHILD_ENV: &str = "FSQLITE_BEXCL_CHILD";
const HOLD: Duration = Duration::from_millis(1500);
const BUSY_TIMEOUT_MS: u64 = 5000;
/// The reader starts this long after the holder's INSERT.
const READER_DELAY: Duration = Duration::from_millis(200);
/// A statement that waits on nothing finishes well inside this.
const PROMPT: Duration = Duration::from_millis(1200);
/// A reader that waits for the holder's COMMIT waits at least this long.
const MIN_WAIT: Duration = Duration::from_millis(1000);

/// The cases spawn two processes each; one at a time keeps them off each
/// other's locks and timing.
static PARENT_TESTS: Mutex<()> = Mutex::new(());

fn wait_for(path: &Path, limit: Duration) -> bool {
    let started = Instant::now();
    while started.elapsed() < limit {
        if path.exists() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    false
}

fn touch(dir: &Path, name: &str) {
    std::fs::write(dir.join(name), b"").expect("signal file");
}

/// One role's connection. The fsqlite connection is boxed: it is about 13 KB,
/// a rusqlite one 112 bytes.
enum Engine {
    Stock(rusqlite::Connection),
    Fsqlite(Box<Connection>),
}

impl Engine {
    async fn run(&self, sql: &str) -> Result<(), String> {
        match self {
            Self::Stock(conn) => conn.execute_batch(sql).map_err(|error| error.to_string()),
            Self::Fsqlite(conn) => conn
                .execute(sql)
                .await
                .map(drop)
                .map_err(|error| error.to_string()),
        }
    }

    async fn count(&self) -> Result<i64, String> {
        const SQL: &str = "SELECT count(*) FROM t";
        match self {
            Self::Stock(conn) => conn
                .query_row(SQL, [], |row| row.get(0))
                .map_err(|error| error.to_string()),
            Self::Fsqlite(conn) => {
                let rows = conn.query(SQL).await.map_err(|error| error.to_string())?;
                match rows.first().and_then(|row| row.values().first().cloned()) {
                    Some(SqliteValue::Integer(count)) => Ok(count),
                    other => Err(format!("count(*) gave {other:?}")),
                }
            }
        }
    }
}

#[test]
fn bexcl_child() {
    let Ok(spec) = std::env::var(CHILD_ENV) else {
        return;
    };
    let fields: Vec<&str> = spec.split('|').collect();
    let [backend, db, dir, role, begin, case] = fields[..] else {
        panic!("malformed child spec {spec}");
    };
    let (db, dir) = (PathBuf::from(db), PathBuf::from(dir));
    let timeout_ms = match (role, case) {
        ("other", "read-waits") | ("holder", "read-now" | "read-waits") => BUSY_TIMEOUT_MS,
        _ => 0,
    };
    asupersync::test_utils::run_test(|| async move {
        let engine = match backend {
            "stock" => {
                let conn = rusqlite::Connection::open(&db).expect("stock open");
                conn.busy_timeout(Duration::from_millis(timeout_ms))
                    .expect("stock busy_timeout");
                Engine::Stock(conn)
            }
            "fsqlite" => {
                let conn = Connection::open(db.to_str().expect("utf8 path"))
                    .await
                    .expect("fsqlite open");
                conn.execute(&format!("PRAGMA busy_timeout={timeout_ms}"))
                    .await
                    .expect("fsqlite busy_timeout");
                Engine::Fsqlite(Box::new(conn))
            }
            other => panic!("unknown backend {other}"),
        };
        touch(&dir, &format!("ready-{role}"));
        assert!(wait_for(&dir.join("go"), Duration::from_secs(120)), "no go");
        let limit = Duration::from_secs(120);
        // (the statement that is reported, its result, the count it read, how long it took)
        let (reported, result, count, elapsed) = match (role, case) {
            ("holder", "reader-first") => {
                assert!(
                    wait_for(&dir.join("reading"), limit),
                    "the reader never read"
                );
                let started = Instant::now();
                let result = engine.run(&format!("BEGIN {begin}")).await;
                let elapsed = started.elapsed();
                touch(&dir, "refused");
                if result.is_ok() {
                    // The code before the fix: BEGIN took RESERVED beside the
                    // reader. Hold it until the reader is done, then end.
                    assert!(
                        wait_for(&dir.join("other-done"), limit),
                        "the reader never ended"
                    );
                    engine.run("ROLLBACK").await.expect("holder ROLLBACK");
                }
                ("BEGIN", result, None, elapsed)
            }
            ("holder", _) => {
                let mut result = engine.run(&format!("BEGIN {begin}")).await;
                if result.is_ok() {
                    result = engine.run("INSERT INTO t VALUES ('held')").await;
                }
                touch(&dir, "began");
                std::thread::sleep(HOLD);
                let started = Instant::now();
                if result.is_ok() {
                    result = engine.run("COMMIT").await;
                }
                ("COMMIT", result, None, started.elapsed())
            }
            ("other", "reader-first") => {
                // fsqlite's plain BEGIN is BEGIN CONCURRENT (README,
                // Transaction Modes); DEFERRED is what plain BEGIN means to
                // stock.
                engine.run("BEGIN DEFERRED").await.expect("reader BEGIN");
                let read = engine.count().await.expect("reader read");
                touch(&dir, "reading");
                assert!(
                    wait_for(&dir.join("refused"), limit),
                    "the holder never began"
                );
                let started = Instant::now();
                let mut result = engine.run("INSERT INTO t VALUES ('other')").await;
                if result.is_ok() {
                    result = engine.run("COMMIT").await;
                } else {
                    engine.run("ROLLBACK").await.expect("reader ROLLBACK");
                }
                let elapsed = started.elapsed();
                touch(&dir, "other-done");
                ("INSERT+COMMIT", result, Some(read), elapsed)
            }
            ("other", _) => {
                assert!(
                    wait_for(&dir.join("began"), limit),
                    "the holder never began"
                );
                std::thread::sleep(READER_DELAY);
                let started = Instant::now();
                let counted = engine.count().await;
                let elapsed = started.elapsed();
                let count = counted.as_ref().ok().copied();
                ("SELECT count(*)", counted.map(drop), count, elapsed)
            }
            _ => panic!("unknown role {role}"),
        };
        println!(
            "event=bexcl_child backend={backend} role={role} ok={} count={} elapsed_ms={} \
             statement={reported:?} error={:?}",
            u8::from(result.is_ok()),
            count.map_or_else(|| "-".to_owned(), |count| count.to_string()),
            elapsed.as_millis(),
            result.err()
        );
        if let Engine::Fsqlite(conn) = engine {
            let _ = conn.close().await;
        }
    });
}

#[derive(Debug)]
struct Report {
    ok: bool,
    count: Option<i64>,
    elapsed: Duration,
    line: String,
}

fn parse_report(stdout: &str) -> Option<Report> {
    let line = stdout
        .lines()
        .find_map(|line| line.find("event=bexcl_child ").map(|at| &line[at..]))?;
    let field = |name: &str| {
        line.split_whitespace()
            .find_map(|field| field.strip_prefix(name))
            .map(str::to_owned)
    };
    Some(Report {
        ok: field("ok=")? == "1",
        count: field("count=")?.parse().ok(),
        elapsed: Duration::from_millis(field("elapsed_ms=")?.parse().ok()?),
        line: line.to_owned(),
    })
}

struct Outcome {
    holder: Report,
    other: Report,
    rows: Vec<String>,
}

impl Outcome {
    /// What the engines must agree on: who succeeded, what the reader read,
    /// and the rows left.
    fn verdict(&self) -> (bool, bool, Option<i64>, Vec<String>) {
        (
            self.holder.ok,
            self.other.ok,
            self.other.count,
            self.rows.clone(),
        )
    }
}

fn run_case(holder: &str, other: &str, journal: &str, begin: &str, case: &str) -> Outcome {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("bexcl.db");
    rusqlite::Connection::open(&db)
        .expect("seed open")
        .execute_batch(&format!(
            "PRAGMA journal_mode={journal}; CREATE TABLE t(x TEXT);"
        ))
        .expect("seed");
    let exe = std::env::current_exe().expect("test binary path");
    // Each role's pipes drain from spawn, so neither blocks in a full pipe
    // while it holds a lock.
    let reapers: Vec<_> = [("holder", holder), ("other", other)]
        .iter()
        .map(|(role, backend)| {
            // ubs:ignore - the test's own binary or the stock shell under test; argv is not shell-evaluated.
            let child = Command::new(&exe)
                .args(["--exact", "bexcl_child", "--nocapture", "--test-threads=1"])
                .env(
                    CHILD_ENV,
                    format!(
                        "{backend}|{}|{}|{role}|{begin}|{case}",
                        db.display(),
                        dir.path().display()
                    ),
                )
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .expect("spawn role");
            std::thread::spawn(move || child.wait_with_output())
        })
        .collect();
    for role in ["holder", "other"] {
        assert!(
            wait_for(
                &dir.path().join(format!("ready-{role}")),
                Duration::from_secs(120)
            ),
            "{holder}/{other}: the {role} never became ready"
        );
    }
    std::fs::write(dir.path().join("go"), b"go").expect("start roles");
    let mut reports = reapers
        .into_iter()
        .zip(["holder", "other"])
        .map(|(reaper, role)| {
            let output = reaper.join().expect("role reaper").expect("role output");
            let stdout = String::from_utf8_lossy(&output.stdout);
            parse_report(&stdout)
                .filter(|_| output.status.success())
                // ubs:ignore - integration test helper; the panic is the test's failure report.
                .unwrap_or_else(|| {
                    panic!(
                        "{holder}/{other}: the {role} failed or gave no report ({}):\n{stdout}\n{}",
                        output.status,
                        String::from_utf8_lossy(&output.stderr)
                    )
                })
        });
    let (holder_report, other_report) = (reports.next().unwrap(), reports.next().unwrap());
    let stock = rusqlite::Connection::open(&db).expect("verify open");
    let rows = stock
        .prepare("SELECT x FROM t ORDER BY x")
        .expect("prepare")
        .query_map([], |row| row.get(0))
        .expect("query")
        .collect::<rusqlite::Result<_>>()
        .expect("rows");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(
        integrity, "ok",
        "{holder}/{other}: integrity_check after the case"
    );
    Outcome {
        holder: holder_report,
        other: other_report,
        rows,
    }
}

/// Run `case` with stock in both roles, check stock's outcome against
/// `expected`, then require every pairing with fsqlite to give stock's
/// verdict. `timing` checks the reader's elapsed time in each run.
fn check_case(
    journal: &str,
    begin: &str,
    case: &str,
    expected: (bool, bool, Option<i64>, &[&str]),
    timing: fn(&Outcome) -> Result<(), String>,
) {
    let _serial = PARENT_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    let expected = (
        expected.0,
        expected.1,
        expected.2,
        expected
            .3
            .iter()
            .map(|row| (*row).to_owned())
            .collect::<Vec<_>>(),
    );
    let mut failures = Vec::new();
    for (holder, other) in [
        ("stock", "stock"),
        ("fsqlite", "fsqlite"),
        ("fsqlite", "stock"),
        ("stock", "fsqlite"),
    ] {
        let outcome = run_case(holder, other, journal, begin, case);
        println!(
            "BEXCL journal={journal} begin={begin} case={case} holder={holder} other={other}\n  {}\n  {}\n  rows={:?}",
            outcome.holder.line, outcome.other.line, outcome.rows
        );
        let label = format!("{journal} BEGIN {begin} {case}, holder {holder}, other {other}");
        if outcome.verdict() != expected {
            failures.push(format!(
                "{label}: (holder ok, other ok, other count, rows) = {:?}, stock's is {expected:?}",
                outcome.verdict()
            ));
        }
        if let Err(problem) = timing(&outcome) {
            failures.push(format!("{label}: {problem}"));
        }
        if holder == "stock" && other == "stock" && !failures.is_empty() {
            // ubs:ignore - integration test helper; the panic is the test's failure report.
            panic!(
                "stock itself missed the case, so the host cannot judge it:\n{}",
                failures.join("\n")
            );
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

fn prompt(outcome: &Outcome) -> Result<(), String> {
    if outcome.other.elapsed < PROMPT {
        Ok(())
    } else {
        Err(format!(
            "the other process took {:?}, not promptly",
            outcome.other.elapsed
        ))
    }
}

fn waited_for_commit(outcome: &Outcome) -> Result<(), String> {
    if outcome.other.elapsed >= MIN_WAIT {
        Ok(())
    } else {
        Err(format!(
            "the reader read after {:?}, before the holder committed",
            outcome.other.elapsed
        ))
    }
}

#[test]
fn a_reader_beside_an_uncommitted_begin_exclusive_is_refused() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    check_case(
        "DELETE",
        "EXCLUSIVE",
        "read-now",
        (true, false, None, &["held"]),
        prompt,
    );
}

#[test]
fn a_reader_with_a_busy_timeout_reads_once_begin_exclusive_commits() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    check_case(
        "DELETE",
        "EXCLUSIVE",
        "read-waits",
        (true, true, Some(1), &["held"]),
        waited_for_commit,
    );
}

#[test]
fn a_reader_beside_begin_immediate_reads_at_once() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    check_case(
        "DELETE",
        "IMMEDIATE",
        "read-now",
        (true, true, Some(0), &["held"]),
        prompt,
    );
}

#[test]
fn in_wal_mode_begin_exclusive_keeps_no_reader_out() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    check_case(
        "WAL",
        "EXCLUSIVE",
        "read-now",
        (true, true, Some(0), &["held"]),
        prompt,
    );
}

#[test]
fn begin_exclusive_beside_a_reader_is_refused_and_leaves_no_lock() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    check_case(
        "DELETE",
        "EXCLUSIVE",
        "reader-first",
        (false, true, Some(0), &["other"]),
        prompt,
    );
}
