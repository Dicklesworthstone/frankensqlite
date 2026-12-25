//! bd-jmode: no committed row may be lost when one connection changes the
//! journal mode of a database another connection has open.
//!
//! The journal mode belongs to the database file, and SQLite looks it up
//! whenever a connection starts to read. FrankenSQLite looked once, as it
//! opened: a connection left in the old mode wrote to the main file while its
//! peers read the WAL, or the other way round. Both answered success, and the
//! rows of one of them were gone.
//!
//! Every case lets connection `a` change the mode beside the idle connection
//! `b` and then has both write. Bundled `rusqlite` (SQLite 3.54.1) runs the
//! same cases first, against itself, so nothing is asked here that SQLite does
//! not do. The pairs cover one process, two processes, and SQLite on either
//! side; SQLite is always in a process of its own beside FrankenSQLite, since
//! two libraries in one process drop each other's POSIX locks.

#![cfg(all(unix, feature = "native"))]

use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::time::Duration;

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

const CHILD_ENGINE: &str = "FSQLITE_JMODE_CHILD_ENGINE";
const CHILD_DATABASE: &str = "FSQLITE_JMODE_CHILD_DATABASE";
const CHILD_TEST: &str = "answers_sql_in_a_process_of_its_own";
/// The test harness writes to the child's standard output too.
const ANSWER: &str = "JMODE-ANSWER ";
const WAIT: Duration = Duration::from_millis(500);

const ALL_ROWS: &str = "SELECT group_concat(a) FROM t";

/// The first column of every row, or the error's text.
type Answer = Result<String, String>;

struct ChildPeer {
    process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl ChildPeer {
    fn start(engine: &str, database: &str) -> Self {
        let mut process = Command::new(std::env::current_exe().expect("this test program"))
            .args([CHILD_TEST, "--exact", "--nocapture"])
            .env(CHILD_ENGINE, engine)
            .env(CHILD_DATABASE, database)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the peer");
        let mut peer = Self {
            input: process.stdin.take().expect("piped input"),
            output: BufReader::new(process.stdout.take().expect("piped output")),
            process,
        };
        assert_eq!(peer.answer(), Ok("ready".to_owned()));
        peer
    }

    fn answer(&mut self) -> Answer {
        let mut line = String::new();
        loop {
            line.clear();
            let read = self.output.read_line(&mut line).expect("read the peer");
            assert!(read > 0, "the peer ended without an answer");
            if let Some((_, answer)) = line.trim_end().split_once(ANSWER) {
                return match answer.split_once(':') {
                    Some(("ok", value)) => Ok(value.to_owned()),
                    Some(("error", text)) => Err(text.to_owned()),
                    _ => panic!("unexpected answer {answer:?}"),
                };
            }
        }
    }

    fn run(&mut self, sql: &str) -> Answer {
        writeln!(self.input, "{sql}").expect("ask the peer");
        self.answer()
    }

    fn close(mut self) {
        drop(self.input);
        let status = self.process.wait().expect("the peer ends");
        assert!(status.success(), "the peer failed: {status}");
    }

    /// End it in the middle of whatever it was doing.
    fn kill(mut self) {
        self.process.kill().expect("kill the peer");
        self.process.wait().expect("the peer is gone");
    }
}

enum Peer {
    Ours(Box<Connection>),
    Stock(rusqlite::Connection),
    Child(ChildPeer),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Ours,
    OursInAProcess,
    Stock,
    StockInAProcess,
}

impl Peer {
    /// `database` is a path, or `file:PATH?mode=ro` for a read-only connection
    /// (the engine itself reads no URIs; its callers turn that one into
    /// `open_schema_only`).
    async fn open(kind: Kind, database: &str) -> Self {
        match kind {
            Kind::Ours => {
                let read_only = database
                    .strip_prefix("file:")
                    .and_then(|name| name.strip_suffix("?mode=ro"));
                let connection = match read_only {
                    Some(path) => Connection::open_schema_only(path).await,
                    None => Connection::open(database).await,
                }
                .expect("open");
                connection
                    .query(&format!("PRAGMA busy_timeout = {}", WAIT.as_millis()))
                    .await
                    .expect("busy_timeout");
                Self::Ours(Box::new(connection))
            }
            Kind::Stock => {
                let connection = rusqlite::Connection::open(database).expect("stock open");
                connection.busy_timeout(WAIT).expect("stock busy_timeout");
                Self::Stock(connection)
            }
            Kind::OursInAProcess => Self::Child(ChildPeer::start("ours", database)),
            Kind::StockInAProcess => Self::Child(ChildPeer::start("stock", database)),
        }
    }

    async fn run(&mut self, sql: &str) -> Answer {
        match self {
            Self::Ours(connection) => connection
                .query(sql)
                .await
                .map(|rows| first_column(&rows))
                .map_err(|error| error.to_string()),
            Self::Stock(connection) => {
                run_stock(connection, sql).map_err(|error| error.to_string())
            }
            Self::Child(peer) => peer.run(sql),
        }
    }

    async fn close(self) {
        match self {
            Self::Ours(connection) => connection.close().await.expect("close"),
            Self::Stock(connection) => connection.close().expect("stock close"),
            Self::Child(peer) => peer.close(),
        }
    }
}

fn first_column(rows: &[Row]) -> String {
    rows.iter()
        .map(|row| match row.values().first() {
            Some(SqliteValue::Text(text)) => text.to_string(),
            other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn run_stock(connection: &rusqlite::Connection, sql: &str) -> rusqlite::Result<String> {
    step_stock(&mut connection.prepare(sql)?)
}

fn step_stock(statement: &mut rusqlite::Statement<'_>) -> rusqlite::Result<String> {
    let mut rows = statement.query([])?;
    let mut values = Vec::new();
    while let Some(row) = rows.next()? {
        values.push(match row.get_ref(0)? {
            rusqlite::types::ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
            other => format!("{other:?}"),
        });
    }
    Ok(values.join(" "))
}

/// Not a test of its own: what [`ChildPeer`] starts. Without its variables it
/// has nothing to do.
#[test]
fn answers_sql_in_a_process_of_its_own() {
    let (Ok(engine), Ok(database)) = (std::env::var(CHILD_ENGINE), std::env::var(CHILD_DATABASE))
    else {
        return;
    };
    asupersync::test_utils::run_test(|| async move {
        let kind = if engine == "stock" {
            Kind::Stock
        } else {
            Kind::Ours
        };
        let mut peer = Peer::open(kind, &database).await;
        println!("{ANSWER}ok:ready");
        for sql in std::io::stdin().lock().lines() {
            match peer.run(&sql.expect("a line of SQL")).await {
                Ok(value) => println!("{ANSWER}ok:{value}"),
                Err(text) => println!("{ANSWER}error:{}", text.replace('\n', " ")),
            }
        }
        peer.close().await;
    });
}

/// What `b` has done when `a` changes the mode.
#[derive(Clone, Copy, Debug)]
enum Before {
    /// Opened a database with rows and read them.
    Read,
    /// Opened a database with rows, and nothing else.
    Opened,
    /// Opened the file before there was anything in it.
    OpenedEmpty,
}

#[derive(Clone, Copy, Debug)]
enum Then {
    BWritesFirst,
    AWritesFirst,
    BWritesInATransaction,
    BChangesTheModeToo,
}

#[derive(Clone, Copy, Debug)]
struct Case {
    from: &'static str,
    to: &'static str,
    before: Before,
    then: Then,
}

fn cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for (from, to) in [("WAL", "DELETE"), ("DELETE", "WAL"), ("WAL", "TRUNCATE")] {
        for then in [
            Then::BWritesFirst,
            Then::AWritesFirst,
            Then::BWritesInATransaction,
            Then::BChangesTheModeToo,
        ] {
            cases.push(Case {
                from,
                to,
                before: Before::Read,
                then,
            });
        }
    }
    for before in [Before::Opened, Before::OpenedEmpty] {
        for (from, to) in [("WAL", "DELETE"), ("DELETE", "WAL")] {
            for then in [Then::BWritesFirst, Then::BWritesInATransaction] {
                cases.push(Case {
                    from,
                    to,
                    before,
                    then,
                });
            }
        }
    }
    cases
}

fn insert(word: &str) -> String {
    format!("INSERT INTO t(a) VALUES ('{word}')")
}

/// Whether `mode` keeps its commits in the WAL.
fn is_wal(mode: &Answer) -> bool {
    mode.as_deref()
        .is_ok_and(|mode| mode.eq_ignore_ascii_case("wal"))
}

/// Run `case` on a new database; what went wrong, if anything did.
async fn run_case(case: Case, a_kind: Kind, b_kind: Kind) -> Vec<String> {
    const TABLE: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)";
    let folder = tempfile::tempdir().expect("tempdir");
    let path: PathBuf = folder.path().join("modes.db");
    let database = path.to_str().expect("utf8 path");
    let change = format!("PRAGMA journal_mode = {}", case.to);
    let mut wrong = Vec::new();

    let mut a = Peer::open(a_kind, database).await;
    let mut b;
    let changed;
    if matches!(case.before, Before::OpenedEmpty) {
        b = Peer::open(b_kind, database).await;
        changed = a.run(&change).await;
        a.run(TABLE).await.expect("create the table");
        a.run(&insert("zero")).await.expect("the first row");
    } else {
        a.run(&format!("PRAGMA journal_mode = {}", case.from))
            .await
            .expect("the mode to start from");
        a.run(TABLE).await.expect("create the table");
        a.run(&insert("zero")).await.expect("the first row");
        b = Peer::open(b_kind, database).await;
        if matches!(case.before, Before::Read) {
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"));
        }
        changed = a.run(&change).await;
    }

    // SQLite refuses to leave WAL mode while another connection is using the
    // WAL, and so may we. Nothing else here has a lock to wait for.
    let (steps, stored): (Vec<(bool, String)>, &str) = match case.then {
        Then::BWritesFirst => (
            vec![
                (false, insert("b1")),
                (true, insert("a1")),
                (false, insert("b2")),
            ],
            "zero,b1,a1,b2",
        ),
        Then::AWritesFirst => (
            vec![
                (true, insert("a1")),
                (false, ALL_ROWS.to_owned()),
                (false, insert("b1")),
                (true, insert("a2")),
            ],
            "zero,a1,b1,a2",
        ),
        Then::BWritesInATransaction => (
            vec![
                (true, insert("a1")),
                (false, "BEGIN".to_owned()),
                (false, insert("b1")),
                (false, "COMMIT".to_owned()),
                (true, insert("a2")),
            ],
            "zero,a1,b1,a2",
        ),
        Then::BChangesTheModeToo => (
            vec![
                (true, insert("a1")),
                (false, change.clone()),
                (false, ALL_ROWS.to_owned()),
                (false, insert("b1")),
                (true, insert("a2")),
            ],
            "zero,a1,b1,a2",
        ),
    };
    for (by_a, sql) in &steps {
        let answer = if *by_a { &mut a } else { &mut b }.run(sql).await;
        let peer = if *by_a { "a" } else { "b" };
        match answer {
            Ok(rows) if *sql == ALL_ROWS && rows != "zero,a1" => {
                wrong.push(format!("{peer} read {rows:?} after a wrote"));
            }
            Err(error) if *sql != change => wrong.push(format!("{peer} {sql}: {error}")),
            Ok(_) | Err(_) => {}
        }
    }

    for (peer, name) in [(&mut a, "a"), (&mut b, "b")] {
        let rows = peer.run(ALL_ROWS).await;
        if rows.as_deref() != Ok(stored) {
            wrong.push(format!("{name} sees {rows:?}, not {stored:?}"));
        }
    }
    let modes = [
        a.run("PRAGMA journal_mode").await,
        b.run("PRAGMA journal_mode").await,
    ];
    if is_wal(&modes[0]) != is_wal(&modes[1]) {
        wrong.push(format!("a and b are in different modes: {modes:?}"));
    }
    if is_wal(&changed) && !is_wal(&modes[0]) {
        wrong.push(format!("a answered {changed:?} and is in {:?}", modes[0]));
    }
    a.close().await;
    b.close().await;
    wrong.extend(wrong_in_the_file(&path, stored, is_wal(&modes[0])));
    wrong
}

/// What SQLite finds wrong with the database once everybody has closed it.
fn wrong_in_the_file(path: &Path, stored: &str, wal: bool) -> Vec<String> {
    let stock = rusqlite::Connection::open(path).expect("stock opens the file");
    [
        (ALL_ROWS, stored),
        ("PRAGMA integrity_check", "ok"),
        ("PRAGMA journal_mode", if wal { "wal" } else { "delete" }),
    ]
    .into_iter()
    .filter_map(|(sql, wanted)| {
        let found = run_stock(&stock, sql).map_err(|error| error.to_string());
        (found.as_deref() != Ok(wanted))
            .then(|| format!("in the file, {sql}: {found:?}, not {wanted:?}"))
    })
    .collect()
}

fn no_case_loses_a_row(a: Kind, b: Kind) {
    asupersync::test_utils::run_test(|| async move {
        let mut wrong = Vec::new();
        for case in cases() {
            for fault in run_case(case, a, b).await {
                wrong.push(format!("{case:?}: {fault}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "a = {a:?}, b = {b:?}, {} faults:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// Pairs for the cases below; SQLite against itself is the reference.
const PAIRS: [(Kind, Kind); 5] = [
    (Kind::Stock, Kind::Stock),
    (Kind::Ours, Kind::Ours),
    (Kind::Ours, Kind::OursInAProcess),
    (Kind::StockInAProcess, Kind::Ours),
    (Kind::Ours, Kind::StockInAProcess),
];

const DIRECTIONS: [(&str, &str); 2] = [("WAL", "DELETE"), ("DELETE", "WAL")];

/// A new database in journal mode `mode` holding the row `zero`, with the
/// connection that made it.
async fn database_in(mode: &str, path: &Path, kind: Kind) -> Peer {
    let mut a = Peer::open(kind, path.to_str().expect("utf8 path")).await;
    for sql in [
        &format!("PRAGMA journal_mode = {mode}"),
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)",
        &insert("zero"),
    ] {
        a.run(sql).await.expect(sql);
    }
    a
}

/// Thirty rows of 1.8 kB each, on fifteen pages.
const FILL: &str = "INSERT INTO big(a) WITH RECURSIVE n(i) AS \
     (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30) \
     SELECT 'x' || hex(zeroblob(900)) FROM n";
const STORED: &str = "SELECT (SELECT count(*) FROM t) || ' ' || (SELECT count(*) FROM big)";

/// `b` is idle in rollback mode while `a` takes the database into WAL mode and
/// back, and somebody commits in between: `a` itself, or SQLite in a process
/// of its own. The new row is in the main file then, on a page `b` still
/// holds. A commit in the WAL need not move the change counter by which `b`
/// knows the file, and SQLite's does not; the change of the mode must.
#[test]
fn a_commit_between_two_changes_is_not_overwritten() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for (a_kind, b_kind) in PAIRS {
            for (commits, by_another) in [(1, false), (2, false), (1, true), (2, true)] {
                let folder = tempfile::tempdir().expect("tempdir");
                let path = folder.path().join("modes.db");
                let database = path.to_str().expect("utf8 path");
                let mut a = database_in("DELETE", &path, a_kind).await;
                let mut b = Peer::open(b_kind, database).await;
                assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"));
                let label = format!(
                    "a = {a_kind:?}, b = {b_kind:?}, {commits} commits, by another: {by_another}"
                );
                let mut stored = "zero".to_owned();
                let changed = a.run("PRAGMA journal_mode = WAL").await;
                assert!(is_wal(&changed), "{label}: {changed:?}");
                let mut another = if by_another {
                    Some(Peer::open(Kind::StockInAProcess, database).await)
                } else {
                    None
                };
                for n in 1..=commits {
                    let word = format!("w{n}");
                    let writer = another.as_mut().unwrap_or(&mut a);
                    let written = writer.run(&insert(&word)).await;
                    assert_eq!(written.as_deref(), Ok(""), "{label}");
                    stored = format!("{stored},{word}");
                }
                // While it is open in WAL mode, nobody can leave that mode.
                if let Some(another) = another {
                    another.close().await;
                }
                let back = a.run("PRAGMA journal_mode = DELETE").await;
                assert_eq!(back.as_deref(), Ok("delete"), "{label}");
                // Without reading first.
                if let Err(error) = b.run(&insert("b1")).await {
                    wrong.push(format!("{label}: b cannot write: {error}"));
                }
                stored.push_str(",b1");
                for (peer, name) in [(&mut a, "a"), (&mut b, "b")] {
                    let rows = peer.run(ALL_ROWS).await;
                    if rows.as_deref() != Ok(stored.as_str()) {
                        wrong.push(format!("{label}: {name} sees {rows:?}, not {stored:?}"));
                    }
                }
                a.close().await;
                b.close().await;
                for fault in wrong_in_the_file(&path, &stored, false) {
                    wrong.push(format!("{label}: {fault}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// Every column of every row, as the shell prints them.
async fn all_columns(peer: &Peer, sql: &str) -> Answer {
    let rows: Vec<Vec<SqliteValue>> = match peer {
        Peer::Ours(connection) => connection
            .query(sql)
            .await
            .map(|rows| rows.iter().map(|row| row.values().to_vec()).collect())
            .map_err(|error| error.to_string())?,
        Peer::Stock(connection) => {
            let read = || -> rusqlite::Result<Vec<Vec<SqliteValue>>> {
                let mut statement = connection.prepare(sql)?;
                let columns = statement.column_count();
                let mut rows = statement.query([])?;
                let mut values = Vec::new();
                while let Some(row) = rows.next()? {
                    let mut line = Vec::new();
                    for column in 0..columns {
                        line.push(match row.get_ref(column)? {
                            rusqlite::types::ValueRef::Integer(number) => {
                                SqliteValue::Integer(number)
                            }
                            other => SqliteValue::Text(other.as_str()?.into()),
                        });
                    }
                    values.push(line);
                }
                Ok(values)
            };
            read().map_err(|error| error.to_string())?
        }
        Peer::Child(_) => panic!("a peer in a process of its own answers one column"),
    };
    let line = |row: &Vec<SqliteValue>| {
        row.iter()
            .map(|value| match value {
                SqliteValue::Integer(number) => number.to_string(),
                SqliteValue::Text(text) => text.to_string(),
                other => format!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join("|")
    };
    Ok(rows.iter().map(line).collect::<Vec<_>>().join("\n"))
}

/// The index of the WAL is as empty as the WAL right after the change, so any
/// statement may be the first one. `VACUUM` was refused and `wal_checkpoint`
/// reported a busy database, because only a transaction brought the index up
/// to date.
#[test]
fn any_statement_may_be_the_first_after_the_change() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        let histories: [&[&str]; 3] = [&["WAL"], &["WAL", "DELETE"], &["WAL", "DELETE", "WAL"]];
        for modes in histories {
            for first in [
                "VACUUM",
                "PRAGMA wal_checkpoint",
                "PRAGMA wal_checkpoint(TRUNCATE)",
                "PRAGMA integrity_check",
                "INSERT INTO t(a) VALUES ('first')",
            ] {
                let mut answers = Vec::new();
                for kind in [Kind::Stock, Kind::Ours] {
                    let folder = tempfile::tempdir().expect("tempdir");
                    let path = folder.path().join("modes.db");
                    database_in("DELETE", &path, Kind::Stock)
                        .await
                        .close()
                        .await;
                    let peer = Peer::open(kind, path.to_str().expect("utf8 path")).await;
                    let mut found = Vec::new();
                    for (n, mode) in modes.iter().enumerate() {
                        if n > 0 {
                            found.push(all_columns(&peer, &insert(&format!("between {n}"))).await);
                        }
                        let change = format!("PRAGMA journal_mode = {mode}");
                        found.push(all_columns(&peer, &change).await);
                    }
                    for sql in [first, &insert("last"), ALL_ROWS] {
                        found.push(all_columns(&peer, sql).await);
                    }
                    peer.close().await;
                    let stock = rusqlite::Connection::open(&path).expect("stock opens the file");
                    for sql in [ALL_ROWS, "PRAGMA integrity_check"] {
                        found.push(run_stock(&stock, sql).map_err(|error| error.to_string()));
                    }
                    answers.push(found);
                }
                let [expected, ours] = answers.as_slice() else {
                    unreachable!("two engines")
                };
                assert!(expected.iter().all(Result::is_ok), "{first}: {expected:?}");
                if ours != expected {
                    wrong.push(format!("{modes:?}, {first}: {ours:?}, not {expected:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// An idle connection keeps the shared index attached while its neighbour
/// leaves WAL mode, lets the database grow, and comes back. Whoever joins then
/// finds an index that was never rebuilt, and SQLite takes the size of the
/// database from it: it must not be the size of the first WAL, which SQLite's
/// own TRUNCATE checkpoint leaves in an index without frames.
#[test]
fn sqlite_joins_a_new_wal_beside_an_old_index() {
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().expect("tempdir");
        let path = folder.path().join("modes.db");
        let database = path.to_str().expect("utf8 path");
        let mut a = database_in("WAL", &path, Kind::Ours).await;
        a.run("CREATE TABLE big(id INTEGER PRIMARY KEY, a TEXT)")
            .await
            .expect("another table");
        let mut idle = Peer::open(Kind::Ours, database).await;
        assert_eq!(idle.run(ALL_ROWS).await.as_deref(), Ok("zero"));
        assert_eq!(a.run(FILL).await.as_deref(), Ok(""));
        let mut stock = Peer::open(Kind::StockInAProcess, database).await;
        let truncated = stock.run("PRAGMA wal_checkpoint(TRUNCATE)").await;
        assert_eq!(truncated.as_deref(), Ok("Integer(0)"));
        stock.close().await;
        for (sql, answer) in [
            ("PRAGMA journal_mode = DELETE", "delete"),
            (FILL, ""),
            (FILL, ""),
            ("PRAGMA journal_mode = WAL", "wal"),
        ] {
            assert_eq!(a.run(sql).await.as_deref(), Ok(answer), "{sql}");
        }
        let mut stock = Peer::open(Kind::StockInAProcess, database).await;
        for (sql, answer) in [
            (STORED, "1 90"),
            ("PRAGMA integrity_check", "ok"),
            (insert("s1").as_str(), ""),
            (FILL, ""),
        ] {
            assert_eq!(stock.run(sql).await.as_deref(), Ok(answer), "SQLite: {sql}");
        }
        for (peer, name) in [(&mut a, "a"), (&mut idle, "the idle one")] {
            assert_eq!(peer.run(STORED).await.as_deref(), Ok("2 120"), "{name}");
        }
        for peer in [stock, idle, a] {
            peer.close().await;
        }
        assert_eq!(wrong_in_the_file(&path, "zero,s1", true), [""; 0]);
    });
}

/// `a` has changed to WAL mode and is gone, and `b` cannot read: either no WAL
/// can be made, or somebody holds the byte of its index that SQLite locks
/// while it makes a new one.
///
/// In the first case `b` has not followed, and its claim on the WAL must not
/// outlast the attempt: nobody could leave WAL mode again, or commit in
/// rollback mode, for as long as `b` is open. In the second case it has
/// followed, and nobody leaves WAL mode beside it, as beside any connection in
/// that mode. SQLite as `b` does the same in both.
#[cfg(target_os = "linux")]
#[test]
fn a_failed_attempt_to_follow_claims_nothing() {
    use nix::fcntl::{FcntlArg, fcntl};
    use nix::libc;

    const DEAD_MAN_SWITCH: i64 = 128;
    const WAL_HEADER: u64 = 32;

    async fn check(a_kind: Kind, b_kind: Kind, wal_can_be_made: bool) {
        let case = format!("a {a_kind:?}, b {b_kind:?}, a WAL can be made: {wal_can_be_made}");
        let folder = tempfile::tempdir().expect("tempdir");
        let path = folder.path().join("modes.db");
        let database = path.to_str().expect("utf8 path");
        let mut a = database_in("DELETE", &path, a_kind).await;
        let mut b = Peer::open(b_kind, database).await;
        assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{case}");
        let changed = a.run("PRAGMA journal_mode = WAL").await;
        assert!(is_wal(&changed), "{case}: {changed:?}");
        // It shares the byte for as long as it is attached.
        a.close().await;

        let refused = if wal_can_be_made {
            let index = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(folder.path().join("modes.db-shm"))
                .expect("the index");
            let switch = libc::flock {
                l_type: libc::c_short::try_from(libc::F_WRLCK).expect("a lock type"),
                l_whence: libc::c_short::try_from(libc::SEEK_SET).expect("a whence"),
                l_start: DEAD_MAN_SWITCH,
                l_len: 1,
                l_pid: 0,
            };
            // Of this descriptor: a lock of the process would go as soon as
            // `b`, if it is in it too, closes the file.
            fcntl(&index, FcntlArg::F_OFD_SETLK(&switch)).expect("hold the index");
            b.run(ALL_ROWS).await
        } else {
            let wal = folder.path().join("modes.db-wal");
            // This engine leaves the file where another connection is open.
            if let Ok(left) = std::fs::metadata(&wal) {
                assert!(left.len() <= WAL_HEADER, "{case}: {} bytes", left.len());
                std::fs::remove_file(&wal).expect("remove a WAL without frames");
            }
            std::os::unix::fs::symlink(folder.path().join("nowhere/wal"), &wal)
                .expect("a link that leads nowhere");
            let refused = b.run(ALL_ROWS).await;
            std::fs::remove_file(&wal).expect("remove the link");
            refused
        };
        assert!(refused.is_err(), "{case}: b could read: {refused:?}");

        let mut stock = Peer::open(Kind::StockInAProcess, database).await;
        let left = stock.run("PRAGMA journal_mode = DELETE").await;
        let expected = if wal_can_be_made {
            Err("database is locked")
        } else {
            Ok("delete")
        };
        assert_eq!(
            left.as_deref().map_err(String::as_str),
            expected,
            "{case}: leave WAL mode"
        );
        for (peer, word) in [(&mut stock, "s1"), (&mut b, "b1")] {
            let written = peer.run(&insert(word)).await;
            assert_eq!(written.as_deref(), Ok(""), "{case}: {word}");
        }
        let stored = "zero,s1,b1";
        for (peer, name) in [(&mut stock, "stock"), (&mut b, "b")] {
            let rows = peer.run(ALL_ROWS).await;
            assert_eq!(rows.as_deref(), Ok(stored), "{case}: {name}");
        }
        stock.close().await;
        b.close().await;
        assert_eq!(
            wrong_in_the_file(&path, stored, wal_can_be_made),
            [""; 0],
            "{case}"
        );
    }

    asupersync::test_utils::run_test(|| async {
        for b_kind in [Kind::StockInAProcess, Kind::Ours] {
            for a_kind in [Kind::StockInAProcess, Kind::OursInAProcess] {
                for wal_can_be_made in [false, true] {
                    check(a_kind, b_kind, wal_can_be_made).await;
                }
            }
        }
    });
}

/// Earlier versions wrote the header before they cut the WAL, and left a WAL
/// of nothing but its header beside a database in rollback mode if they were
/// stopped in between. SQLite follows such a WAL, and even a shorter one, and
/// this engine does not, so each would miss the other's commits: the next
/// writable connection cuts it.
#[test]
fn an_empty_wal_beside_a_database_in_rollback_mode_is_cut() {
    const WAL_HEADER: usize = 32;
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().expect("tempdir");
        let source = folder.path().join("source.db");
        let holder = database_in("WAL", &source, Kind::Stock).await;
        let wal = std::fs::read(folder.path().join("source.db-wal")).expect("a WAL with frames");
        holder.close().await;
        assert!(wal.len() > WAL_HEADER);

        for (name, left) in [
            ("empty", &wal[..WAL_HEADER]),
            ("short", &wal[..10]),
            ("frames", &wal[..]),
        ] {
            let prepare = async |case: &str| {
                let path = folder.path().join(format!("{name}-{case}.db"));
                database_in("DELETE", &path, Kind::Ours).await.close().await;
                let side = path.with_extension("db-wal");
                std::fs::write(&side, left).expect("leave the WAL");
                (path, side)
            };
            let size = |side: &Path| std::fs::metadata(side).expect("the WAL").len();
            let whole = left.len() as u64;

            // What makes it a fault: SQLite takes the WAL for the truth.
            let (path, _) = prepare("control").await;
            let mut stock = Peer::open(Kind::Stock, path.to_str().expect("utf8 path")).await;
            let mode = stock.run("PRAGMA journal_mode").await;
            assert!(is_wal(&mode), "{name}: {mode:?}");
            stock.close().await;

            let (path, side) = prepare("read-only").await;
            let read_only = format!("file:{}?mode=ro", path.display());
            let mut reader = Peer::open(Kind::Ours, &read_only).await;
            assert_eq!(reader.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{name}");
            reader.close().await;
            assert_eq!(
                size(&side),
                whole,
                "{name}: a read-only connection cuts nothing"
            );

            // SQLite is using the WAL, so it is not ours to cut.
            let (path, side) = prepare("busy").await;
            let database = path.to_str().expect("utf8 path");
            let mut stock = Peer::open(Kind::StockInAProcess, database).await;
            stock
                .run("PRAGMA journal_mode")
                .await
                .expect("SQLite opens the WAL");
            stock.run(ALL_ROWS).await.expect("SQLite reads by it");
            let ours = Peer::open(Kind::Ours, database).await;
            assert_eq!(size(&side), whole, "{name}: SQLite is using it");
            ours.close().await;
            stock.close().await;

            let (path, side) = prepare("writable").await;
            let database = path.to_str().expect("utf8 path");
            let mut ours = Peer::open(Kind::Ours, database).await;
            if name == "frames" {
                // Whose commits these are, nobody can say any more.
                assert_eq!(size(&side), whole, "a WAL with frames is left alone");
                ours.close().await;
                continue;
            }
            assert_eq!(size(&side), 0, "the empty WAL is cut");
            assert_eq!(ours.run(&insert("a1")).await.as_deref(), Ok(""));
            let mut stock = Peer::open(Kind::StockInAProcess, database).await;
            assert_eq!(stock.run(ALL_ROWS).await.as_deref(), Ok("zero,a1"));
            assert_eq!(stock.run(&insert("s1")).await.as_deref(), Ok(""));
            let stored = "zero,a1,s1";
            assert_eq!(ours.run(ALL_ROWS).await.as_deref(), Ok(stored));
            ours.close().await;
            stock.close().await;
            assert_eq!(wrong_in_the_file(&path, stored, false), [""; 0]);
        }
    });
}

/// bd-keptj: in the modes TRUNCATE and PERSIST the journal stays beside the
/// database for good, empty or with its header zeroed. That is no crash to
/// recover from: `b` reads beside a reader, leaves the journal where it is, and
/// holds no lock afterwards that would keep a writer out.
#[test]
fn a_journal_kept_after_the_commit_is_no_crash() {
    asupersync::test_utils::run_test(|| async {
        for (b_kind, left, idle) in [Kind::Stock, Kind::Ours].into_iter().flat_map(|kind| {
            ["TRUNCATE", "PERSIST", "empty"]
                .into_iter()
                .flat_map(move |left| [(kind, left, false), (kind, left, true)])
        }) {
            let case = format!("{b_kind:?}, {left}, idle: {idle}");
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            let database = path.to_str().expect("utf8 path");
            let journal = folder.path().join("modes.db-journal");
            let mut a = database_in("DELETE", &path, Kind::StockInAProcess).await;
            let mut early = None;
            if idle {
                let mut b = Peer::open(b_kind, database).await;
                assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{case}");
                early = Some(b);
            }
            let keep = format!("PRAGMA journal_mode = {left}");
            if left != "empty" {
                a.run(&keep).await.expect("SQLite changes its mode");
            }
            a.run(&insert("s1")).await.expect("SQLite commits");
            if left == "empty" {
                std::fs::write(&journal, "").expect("leave an empty journal");
            }
            let kept = std::fs::read(&journal).expect("the journal is kept");
            assert_eq!(kept.is_empty(), left != "PERSIST", "{case}");

            a.run("BEGIN").await.expect("SQLite begins");
            a.run(ALL_ROWS).await.expect("SQLite reads on");
            let mut b = match early {
                Some(b) => b,
                None => Peer::open(b_kind, database).await,
            };
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero,s1"), "{case}");
            let now = std::fs::read(&journal).expect("the journal is still there");
            assert!(now == kept, "{case}: reading has changed the journal");
            a.run("COMMIT").await.expect("SQLite has read");

            // `b` keeps its own journal after that, where it can.
            let (keep, answer) = if left == "empty" {
                ("PRAGMA journal_mode".to_owned(), "delete".to_owned())
            } else {
                (keep, left.to_lowercase())
            };
            for (by_a, sql, answer) in [
                (true, insert("s2"), ""),
                (false, insert("b1"), ""),
                (false, keep, answer.as_str()),
                (false, insert("b2"), ""),
                (false, ALL_ROWS.to_owned(), "zero,s1,s2,b1,b2"),
                (true, insert("s3"), ""),
            ] {
                let answered = if by_a { &mut a } else { &mut b }.run(&sql).await;
                assert_eq!(answered.as_deref(), Ok(answer), "{case}: {sql}");
            }
            b.close().await;
            a.close().await;
            assert_eq!(
                wrong_in_the_file(&path, "zero,s1,s2,b1,b2,s3", false),
                [""; 0],
                "{case}"
            );
        }
    });
}

/// bd-keptj: the journal of a writer that is still at work is not `b`'s to roll
/// back, and nothing to wait for either: until the writer commits, the database
/// is as it was. SQLite writes the journal's header last, just before it writes
/// to the database; with `synchronous = OFF`, though, at once.
#[test]
fn the_journal_of_a_writer_at_work_is_left_alone() {
    asupersync::test_utils::run_test(|| async {
        for (b_kind, level, idle) in [Kind::Stock, Kind::Ours].into_iter().flat_map(|kind| {
            ["FULL", "OFF"]
                .into_iter()
                .flat_map(move |level| [(kind, level, false), (kind, level, true)])
        }) {
            let case = format!("{b_kind:?}, synchronous {level}, idle: {idle}");
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            let database = path.to_str().expect("utf8 path");
            let journal = folder.path().join("modes.db-journal");
            let mut a = database_in("DELETE", &path, Kind::StockInAProcess).await;
            let mut early = None;
            if idle {
                let mut b = Peer::open(b_kind, database).await;
                assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{case}");
                early = Some(b);
            }
            for sql in [
                &format!("PRAGMA synchronous = {level}"),
                "BEGIN",
                &insert("s1"),
            ] {
                a.run(sql).await.expect(sql);
            }
            let written = std::fs::read(&journal).expect("SQLite's journal");
            assert_eq!(written[0] != 0, level == "OFF", "{case}: its header");

            let mut b = match early {
                Some(b) => b,
                None => Peer::open(b_kind, database).await,
            };
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{case}");
            let now = std::fs::read(&journal).expect("the journal is still there");
            assert!(now == written, "{case}: reading has changed the journal");
            assert_eq!(a.run("COMMIT").await.as_deref(), Ok(""), "{case}");
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero,s1"), "{case}");
            assert_eq!(b.run(&insert("b1")).await.as_deref(), Ok(""), "{case}");
            b.close().await;
            a.close().await;
            assert_eq!(
                wrong_in_the_file(&path, "zero,s1,b1", false),
                [""; 0],
                "{case}"
            );
        }
    });
}

/// bd-keptj, the other side: a journal with a header whose writer has died is
/// rolled back, whether or not the writer had reached the database. Not beside
/// a reader, though, under whom the pages would change; and a refused attempt
/// keeps no lock. A journal still without its header is no more than a kept one.
#[test]
fn the_journal_of_a_dead_writer_is_rolled_back() {
    const SPILLED: (&str, i64) = ("FULL", 5);
    const VALID_AT_ONCE: (&str, i64) = ("OFF", 2000);
    const NO_HEADER_YET: (&str, i64) = ("FULL", 2000);
    asupersync::test_utils::run_test(|| async {
        for (b_kind, writes, idle) in [Kind::Stock, Kind::Ours].into_iter().flat_map(|kind| {
            [SPILLED, VALID_AT_ONCE, NO_HEADER_YET]
                .into_iter()
                .flat_map(move |writes| [(kind, writes, false), (kind, writes, true)])
        }) {
            let case = format!("{b_kind:?}, {writes:?}, idle: {idle}");
            let due = writes != NO_HEADER_YET;
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            let database = path.to_str().expect("utf8 path");
            let journal = folder.path().join("modes.db-journal");
            let mut a = database_in("DELETE", &path, Kind::StockInAProcess).await;
            a.run("CREATE TABLE big(id INTEGER PRIMARY KEY, a TEXT)")
                .await
                .expect("another table");
            a.run(FILL).await.expect("fill it");
            let mut early = None;
            if idle {
                let mut b = Peer::open(b_kind, database).await;
                assert_eq!(b.run(STORED).await.as_deref(), Ok("1 30"), "{case}");
                early = Some(b);
            }
            // A writer that has written to the database lets no reader in.
            let beside_a_reader = idle && writes != SPILLED;
            if beside_a_reader {
                a.run("BEGIN").await.expect("SQLite begins");
                a.run(ALL_ROWS).await.expect("SQLite reads on");
            }
            let mut writer = ChildPeer::start("stock", database);
            let (level, cache) = writes;
            for sql in [
                &format!("PRAGMA synchronous = {level}"),
                &format!("PRAGMA cache_size = {cache}"),
                "BEGIN",
                &insert("lost"),
                "UPDATE big SET a = upper(a) || 'lost'",
                FILL,
            ] {
                writer.run(sql).expect(sql);
            }
            writer.kill();
            let left = std::fs::read(&journal).expect("the dead writer's journal");
            assert_eq!(left[0] != 0, due, "{case}: its header");

            let mut b = match early {
                Some(b) => b,
                None => Peer::open(b_kind, database).await,
            };
            if beside_a_reader {
                let answer = b.run(STORED).await;
                assert_eq!(answer.is_err(), due, "{case}: {answer:?} beside a reader");
                assert!(journal.exists(), "{case}: the journal is still there");
                let read_on = a.run(ALL_ROWS).await;
                assert_eq!(read_on.as_deref(), Ok("zero"), "{case}");
                a.run("COMMIT").await.expect("SQLite has read");
            }
            assert_eq!(b.run(STORED).await.as_deref(), Ok("1 30"), "{case}");
            assert_eq!(journal.exists(), !due, "{case}: rolled back if due");
            for (peer, word) in [(&mut a, "s1"), (&mut b, "b1")] {
                let answer = peer.run(&insert(word)).await;
                assert_eq!(answer.as_deref(), Ok(""), "{case}: {word}");
            }
            b.close().await;
            a.close().await;
            assert_eq!(
                wrong_in_the_file(&path, "zero,s1,b1", false),
                [""; 0],
                "{case}"
            );
        }
    });
}

/// The journal of a transaction that has changed page 1 alone, as SQLite leaves
/// it right before it would delete it: `page` is what was there before.
fn journal_of_page_one(page: &[u8], pages: u32) -> Vec<u8> {
    const NONCE: u32 = 0x1234_5678;
    let mut journal = b"\xd9\xd5\x05\xf9\x20\xa1\x63\xd7".to_vec();
    let page_size = u32::try_from(page.len()).expect("a page's size");
    for number in [1, NONCE, pages, 512, page_size] {
        journal.extend(number.to_be_bytes());
    }
    journal.resize(512, 0);
    journal.extend(1_u32.to_be_bytes());
    journal.extend(page);
    let summed = (1..page.len().div_ceil(200)).map(|step| page[page.len() - 200 * step]);
    let checksum = summed.fold(NONCE, |sum, byte| sum.wrapping_add(byte.into()));
    journal.extend(checksum.to_be_bytes());
    journal
}

/// `b` is idle in rollback mode, SQLite has taken the database into WAL mode,
/// and died in the commit that was to take it back. The journal `b` plays back
/// is the one that says WAL mode, and `b` has to follow into it at once: what
/// it wrote to the main file now, SQLite would miss in the WAL.
#[test]
fn a_played_back_journal_may_change_the_mode() {
    const VERSIONS: std::ops::Range<usize> = 18..20;
    asupersync::test_utils::run_test(|| async {
        for b_kind in [Kind::StockInAProcess, Kind::Ours, Kind::OursInAProcess] {
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            let journal = folder.path().join("modes.db-journal");
            let database = path.to_str().expect("utf8 path");
            let a = database_in("DELETE", &path, Kind::StockInAProcess).await;
            a.close().await;
            let mut b = Peer::open(b_kind, database).await;
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{b_kind:?}");

            let mut stock = ChildPeer::start("stock", database);
            let changed = stock.run("PRAGMA journal_mode = WAL");
            assert!(is_wal(&changed), "{b_kind:?}: {changed:?}");
            assert_eq!(stock.run(&insert("w1")).as_deref(), Ok(""), "{b_kind:?}");
            stock.close();
            let before = std::fs::read(&path).expect("the database in WAL mode");
            let mut stock = ChildPeer::start("stock", database);
            let changed = stock.run("PRAGMA journal_mode = DELETE");
            assert_eq!(changed.as_deref(), Ok("delete"), "{b_kind:?}");
            stock.close();
            let after = std::fs::read(&path).expect("the database in rollback mode");
            assert_eq!(
                (&before[VERSIONS], &after[VERSIONS]),
                (&[2, 2][..], &[1, 1][..])
            );
            let page = usize::from(u16::from_be_bytes([before[16], before[17]]));
            assert!(before[page..] == after[page..], "only page 1 has changed");
            let pages = u32::try_from(before.len() / page).expect("a few pages");
            std::fs::write(&journal, journal_of_page_one(&before[..page], pages))
                .expect("the journal of the crash");

            assert_eq!(
                b.run(ALL_ROWS).await.as_deref(),
                Ok("zero,w1"),
                "{b_kind:?}"
            );
            assert!(!journal.exists(), "{b_kind:?}: the journal is played back");
            // This one keeps the WAL open, and has its own row in it.
            let mut stock = ChildPeer::start("stock", database);
            assert_eq!(stock.run(&insert("s1")).as_deref(), Ok(""), "{b_kind:?}");
            assert_eq!(b.run(&insert("b1")).await.as_deref(), Ok(""), "{b_kind:?}");
            let stored = "zero,w1,s1,b1";
            assert_eq!(stock.run(ALL_ROWS).as_deref(), Ok(stored), "{b_kind:?}");
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok(stored), "{b_kind:?}");
            stock.close();
            b.close().await;
            assert_eq!(
                wrong_in_the_file(&path, stored, true),
                [""; 0],
                "{b_kind:?}"
            );
        }
    });
}

/// bd-keptj: a VACUUM or a copy of the whole file does not start with a
/// transaction that would meet the journal of a dead writer. It was refused,
/// every time until some other statement had played the journal back.
#[test]
fn work_on_the_whole_file_plays_back_a_dead_writers_journal() {
    asupersync::test_utils::run_test(|| async {
        for (kind, work) in [
            (Kind::Stock, "VACUUM"),
            (Kind::Stock, "VACUUM INTO"),
            (Kind::Ours, "VACUUM"),
            (Kind::Ours, "VACUUM INTO"),
            (Kind::Ours, "a receipt"),
        ] {
            let case = format!("{kind:?}, {work}");
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            let copy = folder.path().join("copy.db");
            let journal = folder.path().join("modes.db-journal");
            let database = path.to_str().expect("utf8 path");
            let mut a = database_in("DELETE", &path, Kind::StockInAProcess).await;
            a.run("CREATE TABLE big(id INTEGER PRIMARY KEY, a TEXT)")
                .await
                .expect("another table");
            a.run(FILL).await.expect("fill it");
            a.close().await;
            let mut b = Peer::open(kind, database).await;
            assert_eq!(b.run(STORED).await.as_deref(), Ok("1 30"), "{case}");

            let mut writer = ChildPeer::start("stock", database);
            for sql in ["PRAGMA cache_size = 5", "BEGIN", &insert("lost"), FILL] {
                writer.run(sql).expect(sql);
            }
            writer.kill();
            let left = std::fs::read(&journal).expect("the dead writer's journal");
            assert_ne!(left[0], 0, "{case}: the writer has reached the database");

            let done = match (&mut b, work) {
                (Peer::Ours(connection), "a receipt") => connection
                    .capture_database_image_receipt()
                    .await
                    .map(|_| String::new())
                    .map_err(|error| error.to_string()),
                (b, "VACUUM INTO") => b.run(&format!("VACUUM INTO '{}'", copy.display())).await,
                (b, _) => b.run(work).await,
            };
            assert_eq!(done.as_deref(), Ok(""), "{case}");
            assert!(!journal.exists(), "{case}: the journal is played back");
            assert_eq!(b.run(STORED).await.as_deref(), Ok("1 30"), "{case}");
            b.close().await;
            assert_eq!(wrong_in_the_file(&path, "zero", false), [""; 0], "{case}");
            if work == "VACUUM INTO" {
                let stock = rusqlite::Connection::open(&copy).expect("stock opens the copy");
                assert_eq!(run_stock(&stock, STORED).as_deref(), Ok("1 30"), "{case}");
                let check = run_stock(&stock, "PRAGMA integrity_check");
                assert_eq!(check.as_deref(), Ok("ok"), "{case}");
            }
        }
    });
}

/// `b` has seen free pages, and `a` has used them since. They are not free for
/// `b` once the mode has changed, whoever changed it and however often: in
/// rollback mode a page is made live without leaving a trace in a WAL.
#[test]
fn a_page_a_peer_has_used_is_not_free_after_the_change() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for (a_kind, b_kind) in PAIRS {
            for (from, to) in DIRECTIONS {
                for (b_changes, and_back) in
                    [(false, false), (true, false), (false, true), (true, true)]
                {
                    let folder = tempfile::tempdir().expect("tempdir");
                    let path = folder.path().join("modes.db");
                    let mut a = database_in(from, &path, a_kind).await;
                    let table = "CREATE TABLE big(id INTEGER PRIMARY KEY, a TEXT)";
                    for sql in [table, FILL, FILL, FILL, FILL, FILL, "DROP TABLE big", table] {
                        a.run(sql).await.expect(sql);
                    }
                    let mut b = Peer::open(b_kind, path.to_str().expect("utf8 path")).await;
                    b.run(&insert("b0"))
                        .await
                        .expect("b writes, and knows the free pages");

                    let mut steps = vec![(false, FILL.to_owned())];
                    let modes = if and_back { vec![to, from] } else { vec![to] };
                    for mode in modes {
                        steps.push((b_changes, format!("PRAGMA journal_mode = {mode}")));
                        steps.push((false, FILL.to_owned()));
                    }
                    let mut filled = 0;
                    for (by_b, sql) in &steps {
                        let answer = if *by_b { &mut b } else { &mut a }.run(sql).await;
                        // The mode may be refused, as above.
                        if sql == FILL {
                            answer.expect("a fills its table");
                            filled += 30;
                        }
                    }
                    let write = FILL.replace("INTO big", "INTO t");
                    let mut faults = Vec::new();
                    for by_b in [true, false, true] {
                        let peer = if by_b { &mut b } else { &mut a };
                        if let Err(error) = peer.run(&write).await {
                            faults.push(error);
                        }
                    }
                    let stored = format!("92 {filled}");
                    for (name, peer) in [("a", &mut a), ("b", &mut b)] {
                        for (sql, wanted) in
                            [(STORED, stored.as_str()), ("PRAGMA integrity_check", "ok")]
                        {
                            let found = peer.run(sql).await;
                            if found.as_deref() != Ok(wanted) {
                                faults.push(format!("{name} {sql}: {found:?}, not {wanted:?}"));
                            }
                        }
                    }
                    a.close().await;
                    b.close().await;
                    let stock = rusqlite::Connection::open(&path).expect("stock opens the file");
                    for (sql, wanted) in
                        [(STORED, stored.as_str()), ("PRAGMA integrity_check", "ok")]
                    {
                        let found = run_stock(&stock, sql).map_err(|error| error.to_string());
                        if found.as_deref() != Ok(wanted) {
                            faults.push(format!("in the file, {sql}: {found:?}, not {wanted:?}"));
                        }
                    }
                    if !faults.is_empty() {
                        wrong.push(format!(
                            "a = {a_kind:?}, b = {b_kind:?}, {from} to {to}, by {}{}: {}",
                            if b_changes { "b" } else { "a" },
                            if and_back { ", and back" } else { "" },
                            faults.join("; ")
                        ));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} faults:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

#[test]
fn a_read_only_connection_follows() {
    asupersync::test_utils::run_test(|| async {
        for (a_kind, b_kind) in PAIRS {
            for (from, to) in DIRECTIONS {
                let label = format!("a = {a_kind:?}, b = {b_kind:?}, {from} to {to}");
                let folder = tempfile::tempdir().expect("tempdir");
                let path = folder.path().join("modes.db");
                let mut a = database_in(from, &path, a_kind).await;
                let read_only = format!("file:{}?mode=ro", path.display());
                let mut b = Peer::open(b_kind, &read_only).await;
                assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{label}");
                // Refused by SQLite in one direction, as above.
                let _ = a.run(&format!("PRAGMA journal_mode = {to}")).await;
                let mut stored = "zero".to_owned();
                for word in ["a1", "a2"] {
                    assert_eq!(a.run(&insert(word)).await.as_deref(), Ok(""), "{label}");
                    stored = format!("{stored},{word}");
                    let seen = b.run(ALL_ROWS).await;
                    assert_eq!(seen.as_deref(), Ok(stored.as_str()), "{label}");
                    let refused = b.run(&insert("b")).await;
                    assert!(refused.is_err(), "{label}: a read-only write: {refused:?}");
                }
                let wal = is_wal(&a.run("PRAGMA journal_mode").await);
                a.close().await;
                b.close().await;
                assert_eq!(wrong_in_the_file(&path, &stored, wal), [""; 0], "{label}");
            }
        }
    });
}

/// The last connection to close took the WAL along, so there is none when the
/// read-only connection opens; the next writer makes one.
#[test]
fn a_read_only_connection_joins_a_wal_made_later() {
    asupersync::test_utils::run_test(|| async {
        for (a_kind, b_kind) in PAIRS {
            let label = format!("a = {a_kind:?}, b = {b_kind:?}");
            let folder = tempfile::tempdir().expect("tempdir");
            let path = folder.path().join("modes.db");
            database_in("WAL", &path, a_kind).await.close().await;
            let read_only = format!("file:{}?mode=ro", path.display());
            let mut b = Peer::open(b_kind, &read_only).await;
            assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{label}");
            let mut a = Peer::open(a_kind, path.to_str().expect("utf8 path")).await;
            let mut stored = "zero".to_owned();
            for word in ["a1", "a2"] {
                assert_eq!(a.run(&insert(word)).await.as_deref(), Ok(""), "{label}");
                stored = format!("{stored},{word}");
                let seen = b.run(ALL_ROWS).await;
                assert_eq!(seen.as_deref(), Ok(stored.as_str()), "{label}");
            }
            a.close().await;
            b.close().await;
            assert_eq!(wrong_in_the_file(&path, &stored, true), [""; 0], "{label}");
        }
    });
}

#[test]
fn an_attached_database_follows() {
    asupersync::test_utils::run_test(|| async {
        for (a_kind, b_kind) in PAIRS {
            for (from, to) in DIRECTIONS {
                let label = format!("a = {a_kind:?}, b = {b_kind:?}, {from} to {to}");
                let folder = tempfile::tempdir().expect("tempdir");
                let path = folder.path().join("modes.db");
                let mut a = database_in(from, &path, a_kind).await;
                let own = folder.path().join("own.db");
                let mut b = Peer::open(b_kind, own.to_str().expect("utf8 path")).await;
                b.run(&format!("ATTACH '{}' AS x", path.display()))
                    .await
                    .expect("attach");
                let all_rows = ALL_ROWS.replace("FROM t", "FROM x.t");
                let insert_there = |word: &str| insert(word).replace("INTO t", "INTO x.t");
                assert_eq!(b.run(&all_rows).await.as_deref(), Ok("zero"), "{label}");
                let _ = a.run(&format!("PRAGMA journal_mode = {to}")).await;
                for (peer, sql) in [(&mut b, insert_there("b1")), (&mut a, insert("a1"))] {
                    assert_eq!(peer.run(&sql).await.as_deref(), Ok(""), "{label}: {sql}");
                }
                let answer = b.run(&insert_there("b2")).await;
                assert_eq!(answer.as_deref(), Ok(""), "{label}: b2");
                let stored = "zero,b1,a1,b2";
                assert_eq!(a.run(ALL_ROWS).await.as_deref(), Ok(stored), "{label}");
                assert_eq!(b.run(&all_rows).await.as_deref(), Ok(stored), "{label}");
                let wal = is_wal(&a.run("PRAGMA journal_mode").await);
                a.close().await;
                b.close().await;
                assert_eq!(wrong_in_the_file(&path, stored, wal), [""; 0], "{label}");
            }
        }
    });
}

/// What `sql`, prepared and run by `b` before `a` changes the mode, answers
/// before that, after a write of `a`, and after another one; then what the
/// file holds.
async fn repeated(sql: &str, from: &str, to: &str, a_kind: Kind, stock_b: bool) -> Vec<Answer> {
    let folder = tempfile::tempdir().expect("tempdir");
    let path = folder.path().join("modes.db");
    let mut a = database_in(from, &path, a_kind).await;
    let change = format!("PRAGMA journal_mode = {to}");
    let mut answers = Vec::new();
    if stock_b {
        let b = rusqlite::Connection::open(&path).expect("stock open");
        b.busy_timeout(WAIT).expect("stock busy_timeout");
        let mut statement = b.prepare(sql).expect(sql);
        for word in ["", "a1", "a2"] {
            if word == "a1" {
                let _ = a.run(&change).await;
            }
            if !word.is_empty() {
                answers.push(a.run(&insert(word)).await);
            }
            answers.push(step_stock(&mut statement).map_err(|error| error.to_string()));
        }
    } else {
        let b = Connection::open(path.to_str().expect("utf8 path"))
            .await
            .expect("open");
        b.query(&format!("PRAGMA busy_timeout = {}", WAIT.as_millis()))
            .await
            .expect("busy_timeout");
        let statement = b.prepare(sql).await.expect(sql);
        for word in ["", "a1", "a2"] {
            if word == "a1" {
                let _ = a.run(&change).await;
            }
            if !word.is_empty() {
                answers.push(a.run(&insert(word)).await);
            }
            let rows = statement.query().await;
            answers.push(
                rows.map(|rows| first_column(&rows))
                    .map_err(|error| error.to_string()),
            );
        }
        drop(statement);
        b.close().await.expect("close");
    }
    a.close().await;
    let stock = rusqlite::Connection::open(&path).expect("stock opens the file");
    answers.push(run_stock(&stock, ALL_ROWS).map_err(|error| error.to_string()));
    answers
}

/// A statement prepared before the change begins to read without looking at
/// the file first, unlike one prepared after it.
#[test]
fn a_statement_prepared_before_the_change_follows() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for sql in [
            ALL_ROWS,
            "SELECT a FROM t",
            "SELECT a FROM t WHERE id = 2",
            "SELECT a FROM t ORDER BY a DESC",
            "SELECT CAST(count(*) AS TEXT) FROM t",
            "SELECT x.a FROM t AS x JOIN t AS y ON y.id = x.id + 1",
            "SELECT a FROM t WHERE id IN (SELECT max(id) FROM t)",
            "INSERT INTO t(a) VALUES ('b') RETURNING a",
        ] {
            for (from, to) in DIRECTIONS {
                let expected = repeated(sql, from, to, Kind::StockInAProcess, true).await;
                assert!(expected.iter().all(Result::is_ok), "{sql}: {expected:?}");
                for a_kind in [Kind::Ours, Kind::OursInAProcess, Kind::StockInAProcess] {
                    let answers = repeated(sql, from, to, a_kind, false).await;
                    if answers != expected {
                        wrong.push(format!(
                            "a = {a_kind:?}, {from} to {to}, {sql}: {answers:?}, not {expected:?}"
                        ));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}

/// The mode cannot change below a transaction that has read: it would go on
/// in the mode it began in.
#[test]
fn an_open_transaction_keeps_the_mode() {
    asupersync::test_utils::run_test(|| async {
        for (a_kind, b_kind) in PAIRS {
            for (from, to) in DIRECTIONS {
                let label = format!("a = {a_kind:?}, b = {b_kind:?}, {from} to {to}");
                let folder = tempfile::tempdir().expect("tempdir");
                let path = folder.path().join("modes.db");
                let change = format!("PRAGMA journal_mode = {to}");
                let mut a = database_in(from, &path, a_kind).await;
                let mut b = Peer::open(b_kind, path.to_str().expect("utf8 path")).await;
                b.run("BEGIN").await.expect("begin");
                assert_eq!(b.run(ALL_ROWS).await.as_deref(), Ok("zero"), "{label}");
                let refused = a.run(&change).await;
                assert!(refused.is_err(), "{label}: the mode changed: {refused:?}");
                b.run(&insert("b1")).await.expect("write");
                b.run("COMMIT").await.expect("commit");
                assert_eq!(a.run(ALL_ROWS).await.as_deref(), Ok("zero,b1"), "{label}");
                assert_eq!(a.run(&insert("a1")).await.as_deref(), Ok(""), "{label}");
                assert_eq!(
                    b.run(ALL_ROWS).await.as_deref(),
                    Ok("zero,b1,a1"),
                    "{label}"
                );
                a.close().await;
                b.close().await;
                assert_eq!(
                    wrong_in_the_file(&path, "zero,b1,a1", from == "WAL"),
                    [""; 0],
                    "{label}"
                );
            }
        }
    });
}

#[test]
fn sqlite_itself_keeps_every_row() {
    no_case_loses_a_row(Kind::Stock, Kind::Stock);
}

#[test]
fn a_connection_of_the_same_process_follows() {
    no_case_loses_a_row(Kind::Ours, Kind::Ours);
}

#[test]
fn a_connection_of_another_process_follows() {
    no_case_loses_a_row(Kind::Ours, Kind::OursInAProcess);
}

#[test]
fn a_connection_follows_sqlite() {
    no_case_loses_a_row(Kind::StockInAProcess, Kind::Ours);
}

#[test]
fn sqlite_follows_a_connection() {
    no_case_loses_a_row(Kind::Ours, Kind::StockInAProcess);
}
