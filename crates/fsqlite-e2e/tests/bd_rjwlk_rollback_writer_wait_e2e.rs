//! bd-rjwlk: in rollback-journal mode a writer waiting on its busy timeout
//! must not keep the lock holder's COMMIT out. The holder (BEGIN IMMEDIATE or
//! EXCLUSIVE, one INSERT, a short hold, COMMIT) and the waiter run in two
//! processes. fsqlite's waiter waited for RESERVED while it kept its SHARED
//! lock, so the holder's COMMIT, which takes EXCLUSIVE and so waits for every
//! reader, waited its whole busy timeout and failed `database is busy`: the
//! holder's row was lost and only the waiter's committed. Stock's waiter gives
//! SHARED back before each busy-handler sleep, so both rows commit and the
//! holder's COMMIT does not wait on the waiter.
//!
//! A waiter whose transaction has already read cannot give its SHARED lock
//! back, so stock refuses its write at once with SQLITE_BUSY instead of
//! waiting; it rolls back, and the holder commits. A waiter whose busy
//! timeout ends before the holder commits still spends that timeout before it
//! gives up busy.
//!
//! Each role is this test binary run again with `CHILD_ENV` set. Stock
//! (bundled rusqlite) runs every case first as the oracle; a host so loaded
//! that stock itself misses the timing cannot judge fsqlite; a stock outcome
//! that differs from the one asserted fails the test.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use fsqlite::Connection;

const CHILD_ENV: &str = "FSQLITE_RJWLK_CHILD";
const HOLD: Duration = Duration::from_millis(1500);
const BUSY_TIMEOUT_MS: u64 = 5000;
/// The `gives-up` waiter's busy timeout, which ends inside the holder's hold.
const GIVE_UP_TIMEOUT_MS: u64 = 500;
/// The waiter starts this long after the holder's INSERT, so its write is
/// contended well before the holder commits.
const WAITER_DELAY: Duration = Duration::from_millis(200);
/// A COMMIT, or a refusal, that waits on nothing finishes well inside this.
const PROMPT: Duration = Duration::from_millis(1200);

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

/// One role's statements: `Ok(())` or the error text of the first that failed.
/// The fsqlite connection is boxed: it is about 13 KB, a rusqlite one 112 bytes.
enum Engine {
    Stock(rusqlite::Connection),
    Fsqlite(Box<Connection>),
}

impl Engine {
    async fn run(&self, sql: &str) -> Result<(), String> {
        match self {
            Self::Stock(conn) => conn.execute_batch(sql).map_err(|error| error.to_string()),
            Self::Fsqlite(conn) => {
                let result = if sql.starts_with("SELECT") {
                    conn.query(sql).await.map(drop)
                } else {
                    conn.execute(sql).await.map(drop)
                };
                result.map_err(|error| error.to_string())
            }
        }
    }
}

#[test]
fn rjwlk_child() {
    let Ok(spec) = std::env::var(CHILD_ENV) else {
        return;
    };
    let fields: Vec<&str> = spec.split('|').collect();
    let [backend, db, dir, role, begin, waiter] = fields[..] else {
        panic!("malformed child spec {spec}");
    };
    let (db, dir) = (PathBuf::from(db), PathBuf::from(dir));
    let timeout_ms = if role == "waiter" && waiter == "gives-up" {
        GIVE_UP_TIMEOUT_MS
    } else {
        BUSY_TIMEOUT_MS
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
        std::fs::write(dir.join(format!("ready-{role}")), b"").expect("ready");
        assert!(wait_for(&dir.join("go"), Duration::from_secs(120)), "no go");
        // (the statement that is timed, its result, how long it took)
        let (timed, result, elapsed) = if role == "holder" {
            let mut result = engine.run(&format!("BEGIN {begin}")).await;
            if result.is_ok() {
                result = engine.run("INSERT INTO t VALUES ('held')").await;
            }
            std::fs::write(dir.join("began"), b"").expect("began");
            std::thread::sleep(HOLD);
            let started = Instant::now();
            if result.is_ok() {
                result = engine.run("COMMIT").await;
            }
            ("COMMIT", result, started.elapsed())
        } else {
            assert!(
                wait_for(&dir.join("began"), Duration::from_secs(120)),
                "the holder never began"
            );
            std::thread::sleep(WAITER_DELAY);
            if waiter == "after-read" {
                // fsqlite's plain BEGIN is BEGIN CONCURRENT (README,
                // Transaction Modes), which takes its write lock at COMMIT;
                // DEFERRED is what plain BEGIN means to stock.
                engine.run("BEGIN DEFERRED").await.expect("waiter BEGIN");
                engine
                    .run("SELECT count(*) FROM t")
                    .await
                    .expect("waiter read");
            }
            let started = Instant::now();
            let result = engine.run("INSERT INTO t VALUES ('waited')").await;
            let elapsed = started.elapsed();
            if waiter == "after-read" {
                let end = if result.is_ok() { "COMMIT" } else { "ROLLBACK" };
                engine.run(end).await.expect("waiter end");
            }
            ("INSERT", result, elapsed)
        };
        println!(
            "event=rjwlk_child backend={backend} role={role} ok={} elapsed_ms={} \
             statement={timed} error={:?}",
            u8::from(result.is_ok()),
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
    elapsed: Duration,
    line: String,
}

fn parse_report(stdout: &str) -> Option<Report> {
    let line = stdout
        .lines()
        .find_map(|line| line.find("event=rjwlk_child ").map(|at| &line[at..]))?;
    let field = |name: &str| {
        line.split_whitespace()
            .find_map(|field| field.strip_prefix(name))
            .map(str::to_owned)
    };
    Some(Report {
        ok: field("ok=")? == "1",
        elapsed: Duration::from_millis(field("elapsed_ms=")?.parse().ok()?),
        line: line.to_owned(),
    })
}

struct Outcome {
    holder: Report,
    waiter: Report,
    rows: Vec<String>,
}

fn run_case(backend: &str, begin: &str, waiter: &str) -> Outcome {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("rollback.db");
    rusqlite::Connection::open(&db)
        .expect("seed open")
        .execute_batch("PRAGMA journal_mode=DELETE; CREATE TABLE t(x TEXT);")
        .expect("seed");
    let exe = std::env::current_exe().expect("test binary path");
    // Each role's pipes drain from spawn, so neither blocks in a full pipe
    // while it holds a lock.
    let reapers: Vec<_> = ["holder", "waiter"]
        .iter()
        .map(|role| {
            // ubs:ignore - the test's own binary or the stock shell under test; argv is not shell-evaluated.
            let child = Command::new(&exe)
                .args(["--exact", "rjwlk_child", "--nocapture", "--test-threads=1"])
                .env(
                    CHILD_ENV,
                    format!(
                        "{backend}|{}|{}|{role}|{begin}|{waiter}",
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
    for role in ["holder", "waiter"] {
        assert!(
            wait_for(
                &dir.path().join(format!("ready-{role}")),
                Duration::from_secs(120)
            ),
            "{backend}: the {role} never became ready"
        );
    }
    std::fs::write(dir.path().join("go"), b"go").expect("start roles");
    let mut reports = reapers
        .into_iter()
        .zip(["holder", "waiter"])
        .map(|(reaper, role)| {
            let output = reaper.join().expect("role reaper").expect("role output");
            let stdout = String::from_utf8_lossy(&output.stdout);
            parse_report(&stdout)
                .filter(|_| output.status.success())
                // ubs:ignore - integration test helper; the panic is the test's failure report.
                .unwrap_or_else(|| {
                    panic!(
                        "{backend}: the {role} failed or gave no report ({}):\n{stdout}\n{}",
                        output.status,
                        String::from_utf8_lossy(&output.stderr)
                    )
                })
        });
    let (holder, waiter_report) = (reports.next().unwrap(), reports.next().unwrap());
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
    assert_eq!(integrity, "ok", "{backend}: integrity_check");
    Outcome {
        holder,
        waiter: waiter_report,
        rows,
    }
}

/// What the case must end with, or why it does not: who committed, which
/// error, which rows are durable.
fn outcome_failure(outcome: &Outcome, waiter: &str) -> Option<String> {
    let Outcome {
        holder,
        waiter: waited,
        rows,
    } = outcome;
    let busy = |line: &str| line.contains("locked") || line.contains("busy");
    let failure = if !holder.ok {
        format!("the holder's COMMIT must succeed: {}", holder.line)
    } else if waiter == "autocommit" && !waited.ok {
        format!(
            "the waiting INSERT must commit after the holder: {}",
            waited.line
        )
    } else if waiter == "autocommit" && rows != &["held", "waited"] {
        format!("both rows must be durable, found {rows:?}")
    } else if waiter == "after-read" && (waited.ok || !busy(&waited.line)) {
        format!("a write after a read must be refused busy: {}", waited.line)
    } else if waiter == "gives-up" && (waited.ok || !busy(&waited.line)) {
        format!(
            "a waiter whose timeout ends first must give up busy: {}",
            waited.line
        )
    } else if waiter != "autocommit" && rows != &["held"] {
        format!("only the holder's row must be durable, found {rows:?}")
    } else {
        return None;
    };
    Some(failure)
}

/// Which wait the case must not show: the holder's COMMIT waiting on the
/// waiter, or a refusal after a read that waited first; and the wait it must
/// show: a waiter that gives up spends its busy timeout first.
fn timing_failure(outcome: &Outcome, waiter: &str) -> Option<String> {
    if outcome.holder.elapsed >= PROMPT {
        Some(format!(
            "the holder's COMMIT must not wait on the waiter: {}",
            outcome.holder.line
        ))
    } else if waiter == "after-read" && outcome.waiter.elapsed >= PROMPT {
        Some(format!(
            "a write after a read must be refused at once: {}",
            outcome.waiter.line
        ))
    } else if waiter == "gives-up"
        && outcome.waiter.elapsed < Duration::from_millis(GIVE_UP_TIMEOUT_MS - 100)
    {
        Some(format!(
            "a waiter must spend its busy timeout before it gives up: {}",
            outcome.waiter.line
        ))
    } else {
        None
    }
}

fn check(begin: &str, waiter: &str) {
    let _one_at_a_time = PARENT_TESTS.lock().unwrap_or_else(PoisonError::into_inner);
    assert!(
        std::env::var_os(CHILD_ENV).is_none(),
        "unexpected child marker in the parent test process"
    );
    let stock = run_case("stock", begin, waiter);
    eprintln!(
        "event=rjwlk_case backend=stock begin={begin} waiter={waiter} rows={:?}\n  holder {}\n  waiter {}",
        stock.rows, stock.holder.line, stock.waiter.line
    );
    // Stock's outcome is the oracle on any host; only its timing depends on
    // the host's load.
    if let Some(failure) = outcome_failure(&stock, waiter) {
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        panic!("stock oracle, BEGIN {begin}, {waiter} waiter: {failure}");
    }
    if let Some(failure) = timing_failure(&stock, waiter) {
        eprintln!("event=rjwlk_inconclusive stock missed the timing on this host: {failure}");
        return;
    }
    let frank = run_case("fsqlite", begin, waiter);
    eprintln!(
        "event=rjwlk_case backend=fsqlite begin={begin} waiter={waiter} rows={:?}\n  holder {}\n  waiter {}",
        frank.rows, frank.holder.line, frank.waiter.line
    );
    if let Some(failure) =
        outcome_failure(&frank, waiter).or_else(|| timing_failure(&frank, waiter))
    {
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        panic!("fsqlite, BEGIN {begin}, {waiter} waiter: {failure}");
    }
}

#[test]
fn an_immediate_holder_commits_beside_a_waiting_autocommit_writer() {
    check("IMMEDIATE", "autocommit");
}

#[test]
fn an_exclusive_holder_commits_beside_a_waiting_autocommit_writer() {
    check("EXCLUSIVE", "autocommit");
}

#[test]
fn a_write_after_a_read_is_refused_at_once_beside_an_immediate_holder() {
    check("IMMEDIATE", "after-read");
}

#[test]
fn a_waiter_whose_timeout_ends_first_still_spends_it_before_giving_up() {
    check("IMMEDIATE", "gives-up");
}
