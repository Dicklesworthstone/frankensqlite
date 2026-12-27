//! bd-atttx: an attached database takes part in the transaction as in stock.
//!
//! Connection A opens `m.db`, attaches `x.db` and runs a transaction; a peer
//! process B (stock SQLite, this test binary re-run with `PEER_ENV` set)
//! changes `x.db` in the middle. Each scenario runs with fsqlite and with stock
//! as A and compares what happened: which statements failed, whether B got
//! through, and what both files hold afterwards.
//!
//! On main before the fix (fsqlite 0.6), an attached database joined the
//! transaction only at its first write, in CONCURRENT mode, and its COMMIT ran
//! after main's: B's commit in between made A's COMMIT fail with main already
//! durable (a torn transaction), a read and a later write of `x.t` lost B's
//! update, two reads of `x.t` in one transaction saw different rows, and
//! `BEGIN IMMEDIATE` did not lock `x.db`.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

const PEER_ENV: &str = "FSQLITE_ATTTX_PEER";

/// The scenarios time a peer process; run one at a time in this binary.
static PARENT_TESTS: Mutex<()> = Mutex::new(());

fn one_parent_test_at_a_time() -> MutexGuard<'static, ()> {
    assert!(
        std::env::var_os(PEER_ENV).is_none(),
        "unexpected peer marker in a parent test"
    );
    PARENT_TESTS.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The peer: run one batch on a database with stock SQLite, after writing
/// `started`; write `ok` or the error to `result`.
#[test]
fn atttx_peer_child() {
    let Ok(spec) = std::env::var(PEER_ENV) else {
        return;
    };
    let fields: Vec<&str> = spec.splitn(4, '|').collect();
    let [db, dir, busy_ms, sql] = fields[..] else {
        panic!("malformed peer spec {spec}");
    };
    let dir = Path::new(dir);
    let conn = rusqlite::Connection::open(db).expect("peer open");
    conn.busy_timeout(Duration::from_millis(busy_ms.parse().expect("busy ms")))
        .expect("peer busy_timeout");
    std::fs::write(dir.join("started"), b"").expect("peer started");
    let outcome = match conn.execute_batch(sql) {
        Ok(()) => "ok".to_owned(),
        Err(error) => format!("err {error}"),
    };
    std::fs::write(dir.join("result.tmp"), outcome).expect("peer result");
    std::fs::rename(dir.join("result.tmp"), dir.join("result")).expect("peer result");
}

struct Peer {
    child: Child,
    dir: PathBuf,
}

impl Peer {
    /// Start B on `db` and wait until it is about to run `sql`.
    fn start(db: &Path, dir: PathBuf, busy_ms: u64, sql: &str) -> Self {
        std::fs::create_dir(&dir).expect("peer dir");
        let child = Command::new(std::env::current_exe().expect("test binary path"))
            .args([
                "--exact",
                "atttx_peer_child",
                "--nocapture",
                "--test-threads=1",
            ])
            .env(
                PEER_ENV,
                format!("{}|{}|{busy_ms}|{sql}", db.display(), dir.display()),
            )
            .stdout(Stdio::null())
            .spawn()
            .expect("spawn peer");
        assert!(
            wait_for(&dir.join("started"), Duration::from_secs(120)),
            "the peer never started"
        );
        Self { child, dir }
    }

    /// B's result if it finished within `limit`.
    fn result_within(&self, limit: Duration) -> Option<String> {
        wait_for(&self.dir.join("result"), limit)
            .then(|| std::fs::read_to_string(self.dir.join("result")).expect("peer result"))
    }

    /// Wait for B to end; its result: "ok" or "err ...".
    fn finish(mut self) -> String {
        let result = self
            .result_within(Duration::from_secs(120))
            .expect("the peer never finished");
        assert!(
            self.child.wait().expect("peer exit").success(),
            "peer failed"
        );
        result
    }
}

fn wait_for(path: &Path, limit: Duration) -> bool {
    let started = Instant::now();
    while !path.exists() {
        if started.elapsed() > limit {
            return false;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    true
}

/// B's result reduced to what both engines must agree on.
fn peer_outcome(result: &str) -> &'static str {
    if result == "ok" { "ok" } else { "refused" }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Engine {
    Fsqlite,
    Stock,
}

enum Conn {
    Fsqlite(Box<fsqlite::Connection>),
    Stock(rusqlite::Connection),
}

impl Conn {
    fn open(engine: Engine, db: &Path) -> Self {
        let conn = match engine {
            Engine::Fsqlite => Self::Fsqlite(Box::new(
                fsqlite_e2e::block_on(fsqlite::Connection::open(db.to_str().expect("utf8")))
                    .expect("fsqlite open"),
            )),
            Engine::Stock => Self::Stock(rusqlite::Connection::open(db).expect("stock open")),
        };
        conn.exec("PRAGMA busy_timeout = 5000")
            .expect("busy_timeout");
        conn
    }

    /// Run one statement; `Ok` or the error's text.
    fn exec(&self, sql: &str) -> Result<(), String> {
        match self {
            Self::Fsqlite(conn) => fsqlite_e2e::block_on(conn.execute(sql))
                .map(|_| ())
                .map_err(|error| error.to_string()),
            Self::Stock(conn) => conn.execute_batch(sql).map_err(|error| error.to_string()),
        }
    }

    /// Run one statement; `Ok` or its extended result code, which tells
    /// SQLITE_BUSY_SNAPSHOT (517) from SQLITE_BUSY_RECOVERY (261).
    fn exec_code(&self, sql: &str) -> Result<(), i32> {
        match self {
            Self::Fsqlite(conn) => fsqlite_e2e::block_on(conn.execute(sql))
                .map(|_| ())
                .map_err(|error| error.extended_error_code()),
            Self::Stock(conn) => conn.execute_batch(sql).map_err(|error| match error {
                rusqlite::Error::SqliteFailure(failure, _) => failure.extended_code,
                _ => -1,
            }),
        }
    }

    fn int(&self, sql: &str) -> Result<i64, String> {
        match self {
            Self::Fsqlite(conn) => {
                let rows = fsqlite_e2e::block_on(conn.query(sql)).map_err(|e| e.to_string())?;
                match rows.first().map(|row| row.values()) {
                    Some([fsqlite::SqliteValue::Integer(value)]) => Ok(*value),
                    // ubs:ignore - integration test helper; the panic is the test's failure report.
                    other => panic!("{sql}: {other:?}"),
                }
            }
            Self::Stock(conn) => conn
                .query_row(sql, [], |row| row.get(0))
                .map_err(|error| error.to_string()),
        }
    }

    fn close(self) {
        match self {
            Self::Fsqlite(conn) => fsqlite_e2e::block_on(conn.close()).expect("fsqlite close"),
            Self::Stock(conn) => drop(conn),
        }
    }
}

/// Stock has no `BEGIN CONCURRENT`; its plain BEGIN is the oracle there.
fn begin_for(engine: Engine, begin: &str) -> String {
    match (engine, begin) {
        (Engine::Stock, "BEGIN CONCURRENT") => "BEGIN".to_owned(),
        _ => begin.to_owned(),
    }
}

fn end_for(begin: &str) -> &'static str {
    if begin.starts_with("SAVEPOINT") {
        "RELEASE s"
    } else {
        "COMMIT"
    }
}

const BEGINS: &[&str] = &[
    "BEGIN",
    "BEGIN DEFERRED",
    "BEGIN IMMEDIATE",
    "BEGIN CONCURRENT",
    "SAVEPOINT s",
];
const MODES: &[&str] = &["wal", "delete"];

/// `m.db` with `m(v) = 100` and `x.db` with `t(v) = 100`, both in `mode`.
fn setup(dir: &Path, mode: &str) -> (PathBuf, PathBuf) {
    std::fs::create_dir_all(dir).expect("scenario dir");
    let (m, x) = (dir.join("m.db"), dir.join("x.db"));
    for (db, table) in [(&m, "m"), (&x, "t")] {
        let conn = rusqlite::Connection::open(db).expect("seed open");
        conn.execute_batch(&format!(
            "PRAGMA journal_mode = {mode}; CREATE TABLE {table}(v INTEGER); INSERT INTO {table} VALUES (100);"
        ))
        .expect("seed");
    }
    (m, x)
}

fn stock_int(db: &Path, sql: &str) -> i64 {
    rusqlite::Connection::open(db)
        .expect("verify open")
        .query_row(sql, [], |row| row.get(0))
        .expect("verify")
}

fn attach(a: &Conn, x: &Path) {
    a.exec(&format!("ATTACH '{}' AS x", x.display()))
        .expect("attach");
}

/// Run `scenario` with both engines for every journal mode and BEGIN; assert
/// fsqlite did what stock did.
fn compare<T: std::fmt::Debug + PartialEq>(
    name: &str,
    begins: &[&str],
    scenario: impl Fn(Engine, &Path, &str, &str) -> T,
) {
    let _serial = one_parent_test_at_a_time();
    let root = tempfile::tempdir().expect("tempdir");
    let mut differ = Vec::new();
    let mut runs = 0;
    for mode in MODES {
        for begin in begins {
            let tag = format!("{mode}-{}", begin.replace(' ', "_"));
            let stock = scenario(
                Engine::Stock,
                &root.path().join(format!("stock-{tag}")),
                mode,
                begin,
            );
            let fsqlite = scenario(
                Engine::Fsqlite,
                &root.path().join(format!("fsqlite-{tag}")),
                mode,
                begin,
            );
            runs += 1;
            if fsqlite != stock {
                differ.push(format!(
                    "  {mode} {begin}:\n    fsqlite {fsqlite:?}\n    stock   {stock:?}"
                ));
            }
        }
    }
    assert!(
        differ.is_empty(),
        "{name}: {} of {runs} runs differ from stock:\n{}",
        differ.len(),
        differ.join("\n")
    );
}

#[derive(Debug, PartialEq)]
struct TornOutcome {
    peer_done_before_commit: bool,
    commit: Result<(), ()>,
    peer: &'static str,
    m: i64,
    x: i64,
}

/// A moves 30 from `m` to `x.t` in one transaction while B adds 1 to `x.t`.
/// Stock's A holds `x.db`'s write lock from its write on, so B waits for A's
/// COMMIT, and both changes land whole.
#[test]
fn a_transaction_that_writes_an_attached_database_commits_whole() {
    compare("torn commit", BEGINS, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        a.exec("UPDATE m SET v = v - 30").expect("main write");
        a.exec("UPDATE x.t SET v = v + 30").expect("attached write");
        let peer = Peer::start(&x, dir.join("peer"), 20_000, "UPDATE t SET v = v + 1");
        let peer_done_before_commit = peer.result_within(Duration::from_secs(1)).is_some();
        let commit = a.exec(end_for(begin)).map_err(|_| ());
        if commit.is_err() {
            let _ = a.exec("ROLLBACK");
        }
        let peer = peer_outcome(&peer.finish());
        a.close();
        TornOutcome {
            peer_done_before_commit,
            commit,
            peer,
            m: stock_int(&m, "SELECT v FROM m"),
            x: stock_int(&x, "SELECT v FROM t"),
        }
    });
}

#[derive(Debug, PartialEq)]
struct LostUpdateOutcome {
    peer: &'static str,
    write: Result<(), i32>,
    commit: Result<(), ()>,
    x: i64,
}

/// A reads `x.t`, B adds 10 to it, A writes back what it read plus 1. Stock
/// refuses A's write in WAL mode (SQLITE_BUSY_SNAPSHOT, 517: the write is
/// compared by its extended code), and in rollback mode A's read lock makes B
/// give up: B's update is never lost.
#[test]
fn a_read_then_write_of_an_attached_database_loses_no_peer_update() {
    compare("lost update", BEGINS, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        let read = a.int("SELECT v FROM x.t").expect("attached read");
        let peer = peer_outcome(
            &Peer::start(&x, dir.join("peer"), 300, "UPDATE t SET v = v + 10").finish(),
        );
        let write = a.exec_code(&format!("UPDATE x.t SET v = {}", read + 1));
        let commit = a.exec(end_for(begin)).map_err(|_| ());
        if commit.is_err() {
            let _ = a.exec("ROLLBACK");
        }
        a.close();
        LostUpdateOutcome {
            peer,
            write,
            commit,
            x: stock_int(&x, "SELECT v FROM t"),
        }
    });
}

#[derive(Debug, PartialEq)]
struct ReadThenWriteOutcome {
    write: Result<(), i32>,
    commit: Result<(), i32>,
    x: i64,
}

/// With no peer, a transaction reads `x.t` and then writes it: the write and
/// the COMMIT succeed, in either journal mode, as in stock. In WAL mode the
/// first write of an attached database that began with a read checks its
/// snapshot against the shared WAL index; that check must not refuse an
/// unchanged one.
#[test]
fn a_read_then_write_of_an_attached_database_with_no_peer_commits() {
    compare("read then write", BEGINS, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        a.int("SELECT count(*) FROM x.t").expect("attached read");
        let write = a.exec_code("INSERT INTO x.t VALUES (5)");
        let commit = a.exec_code(end_for(begin));
        if commit.is_err() {
            let _ = a.exec("ROLLBACK");
        }
        a.close();
        ReadThenWriteOutcome {
            write,
            commit,
            x: stock_int(&x, "SELECT count(*) FROM t"),
        }
    });
}

#[derive(Debug, PartialEq)]
struct ReadsOutcome {
    first: i64,
    peer: &'static str,
    second: i64,
    after_commit: i64,
}

/// Two reads of `x.t` in one transaction see the same rows, whatever a peer
/// commits between them.
#[test]
fn reads_of_an_attached_database_share_one_snapshot() {
    let begins = ["BEGIN", "BEGIN DEFERRED", "BEGIN CONCURRENT", "SAVEPOINT s"];
    compare("unstable reads", &begins, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        let first = a.int("SELECT count(*) FROM x.t").expect("first read");
        let peer = peer_outcome(
            &Peer::start(&x, dir.join("peer"), 300, "INSERT INTO t VALUES (7)").finish(),
        );
        let second = a.int("SELECT count(*) FROM x.t").expect("second read");
        a.exec(end_for(begin)).expect("end");
        let after_commit = a.int("SELECT count(*) FROM x.t").expect("read after");
        a.close();
        ReadsOutcome {
            first,
            peer,
            second,
            after_commit,
        }
    });
}

#[derive(Debug, PartialEq)]
struct ImmediateOutcome {
    peer: &'static str,
    commit: Result<(), ()>,
    x: i64,
}

/// `BEGIN IMMEDIATE` and `EXCLUSIVE` lock every attached database too: a peer
/// that tries to write one gives up while the transaction is open.
#[test]
fn begin_immediate_locks_the_attached_databases() {
    compare(
        "BEGIN IMMEDIATE",
        &["BEGIN IMMEDIATE", "BEGIN EXCLUSIVE"],
        |engine, dir, mode, begin| {
            let (m, x) = setup(dir, mode);
            let a = Conn::open(engine, &m);
            attach(&a, &x);
            a.exec(begin).expect("begin");
            let peer = peer_outcome(
                &Peer::start(&x, dir.join("peer"), 300, "UPDATE t SET v = v + 10").finish(),
            );
            let commit = a.exec("COMMIT").map_err(|_| ());
            a.close();
            ImmediateOutcome {
                peer,
                commit,
                x: stock_int(&x, "SELECT v FROM t"),
            }
        },
    );
}

#[derive(Debug, PartialEq)]
struct DetachOutcome {
    detach_in_transaction: Result<(), &'static str>,
    detach_after: Result<(), &'static str>,
}

/// A DETACH refusal as both engines word it: "database x is locked".
fn detach_refusal(error: String) -> &'static str {
    if error.contains("database x is locked") {
        "locked"
    } else {
        "other"
    }
}

/// A transaction that read an attached database holds it: DETACH refuses it
/// ("database x is locked") until the transaction ends.
#[test]
fn detach_refuses_a_database_the_transaction_read() {
    let begins = ["BEGIN", "BEGIN CONCURRENT"];
    compare("DETACH", &begins, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        a.int("SELECT count(*) FROM x.t").expect("read");
        let detach_in_transaction = a.exec("DETACH x").map_err(detach_refusal);
        a.exec("COMMIT").expect("commit");
        let detach_after = a.exec("DETACH x").map_err(detach_refusal);
        a.close();
        DetachOutcome {
            detach_in_transaction,
            detach_after,
        }
    });
}

/// A savepoint opened before the transaction first read the attached database
/// covers its later writes there: ROLLBACK TO undoes them.
#[test]
fn a_savepoint_before_the_first_read_covers_the_attached_database() {
    let begins = ["BEGIN", "BEGIN CONCURRENT"];
    compare("savepoint", &begins, |engine, dir, mode, begin| {
        let (m, x) = setup(dir, mode);
        let a = Conn::open(engine, &m);
        attach(&a, &x);
        a.exec(&begin_for(engine, begin)).expect("begin");
        a.exec("SAVEPOINT sp").expect("savepoint");
        a.int("SELECT count(*) FROM x.t").expect("read");
        a.exec("INSERT INTO x.t VALUES (5)").expect("write");
        let rollback_to = a.exec("ROLLBACK TO sp").map_err(|_| ());
        let release = a.exec("RELEASE sp").map_err(|_| ());
        let commit = a.exec("COMMIT").map_err(|_| ());
        a.close();
        (
            rollback_to,
            release,
            commit,
            stock_int(&x, "SELECT count(*) FROM t"),
        )
    });
}
