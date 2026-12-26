//! Statements of an open connection after a peer has changed rows or schema.
//!
//! The first test runs one prepared lookup across a peer's commits and DDL.
//!
//! bd-peert: the rest have a peer in a process of its own change the schema. An
//! open connection judged a statement's names with the schema it had read last.
//! A table, view or index the peer had just created was "no such table" to it,
//! `PRAGMA table_info` answered nothing, a new column in double quotes was read
//! as a string, and a statement prepared on an attached database went on
//! without the new column for good. Bundled SQLite 3.54.1 runs every statement
//! beside FrankenSQLite, on a copy of the same database.
//!
//! bd-prepw: the last tests have the peer hold a database. Whatever its busy
//! timeout, an open connection took up to 30 seconds to prepare any statement,
//! `PRAGMA busy_timeout` included, and then failed. SQLite prepares from the
//! schema it has read and waits when the statement runs, or when it knows no
//! object of a name; that wait was missing beside a crashed writer's journal.
//! Of the statements it has prepared, only those wait that read the database.
//!
//! bd-encpe: two PRAGMAs count only for an empty database, `encoding = …` and
//! `auto_vacuum = …`. They wrote their setting into one that a peer had filled
//! meanwhile, and SQLite then called it malformed.
//!
//! The peer has to be another process: one in this process shares the engine's
//! commit clock, which told a connection of its changes all along.

use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use fsqlite_core::connection::{Connection, PreparedStatement, Row};
use fsqlite_types::value::SqliteValue;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;

#[test]
fn retained_prepared_lookup_matches_stock_after_peer_rows_and_ddl() {
    asupersync::test_utils::run_test(|| async {
        for (name, ddl, lookup) in [
            (
                "composite_pk",
                "CREATE TABLE t(tenant TEXT, id TEXT, party TEXT, v TEXT, PRIMARY KEY(tenant,id))",
                "SELECT v FROM t WHERE tenant='a' AND id=?1",
            ),
            (
                "without_rowid",
                "CREATE TABLE t(tenant TEXT, id TEXT, party TEXT, v TEXT, PRIMARY KEY(tenant,id)) WITHOUT ROWID",
                "SELECT v FROM t WHERE tenant='a' AND id=?1",
            ),
            (
                "secondary_index",
                "CREATE TABLE t(tenant TEXT, id TEXT, party TEXT, v TEXT); CREATE INDEX t_party ON t(tenant,party)",
                "SELECT v FROM t WHERE tenant='a' AND party=?1",
            ),
        ] {
            let dir = tempfile::tempdir()
                .expect("retained oracle directory")
                .keep();
            let frank_path = dir.join("frank.db");
            let stock_path = dir.join("stock.db");
            let frank = Connection::open(frank_path.to_str().expect("UTF-8 path"))
                .await
                .expect("open FrankenSQLite");
            let stock = rusqlite::Connection::open(&stock_path).expect("open stock");
            let setup = format!("{ddl}; INSERT INTO t VALUES('a','one','one','before')");
            frank
                .execute_batch(&setup)
                .await
                .expect("FrankenSQLite setup");
            stock.execute_batch(&setup).expect("stock setup");
            let peer = Connection::open(frank_path.to_str().expect("UTF-8 path"))
                .await
                .expect("open FrankenSQLite peer");
            let stock_peer = rusqlite::Connection::open(&stock_path).expect("open stock peer");
            // These exact statement objects survive every write and schema change.
            let stmt = frank.prepare(lookup).await.expect("prepare lookup");
            let mut stock_stmt = stock.prepare(lookup).expect("prepare stock lookup");
            for (change, keys) in [
                ("", &["one", "two"][..]),
                ("UPDATE t SET v='updated' WHERE id='one'", &["one"][..]),
                (
                    "INSERT INTO t VALUES('a','two','two','inserted')",
                    &["one", "two"][..],
                ),
                ("DELETE FROM t WHERE id='one'", &["one", "two"][..]),
                (
                    "ALTER TABLE t ADD COLUMN extra TEXT DEFAULT 'default-value'",
                    &["two"][..],
                ),
                (
                    "UPDATE t SET v='after-ddl' WHERE id='two'",
                    &["one", "two"][..],
                ),
            ] {
                if !change.is_empty() {
                    peer.execute_batch(change).await.expect("peer write");
                    stock_peer.execute_batch(change).expect("stock peer write");
                }
                for key in keys {
                    let actual = stmt
                        .query_with_params(&[SqliteValue::Text((*key).into())])
                        .await
                        .unwrap_or_else(|error| {
                            panic!("{name} after `{change}`, key {key}: {error:?}")
                        });
                    let expected: Vec<String> = stock_stmt
                        .query_map([key], |row| row.get(0))
                        .expect("stock retained lookup")
                        .collect::<rusqlite::Result<_>>()
                        .expect("stock rows");
                    let actual: Vec<String> = actual
                        .iter()
                        .map(|row| match &row.values()[0] {
                            SqliteValue::Text(value) => value.to_string(),
                            other => panic!("{name}: expected stock TEXT, got {other:?}"),
                        })
                        .collect();
                    assert_eq!(actual, expected, "{name} after `{change}`, key {key}");
                }
            }
        }
    });
}

const PEER_VARIABLE: &str = "FSQLITE_PEER_CHANGES_CHILD";
const PEER_TEST: &str = "changes_databases_in_a_process_of_its_own";
/// The test harness writes to the peer's standard output too.
const CHANGED: &str = "THE-PEER-CHANGED-IT";

/// Bundled SQLite in a process of its own.
struct Peer {
    process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Peer {
    fn start() -> Self {
        let mut process = Command::new(std::env::current_exe().expect("this test program"))
            .args([PEER_TEST, "--exact", "--nocapture"])
            .env(PEER_VARIABLE, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("start the peer");
        Self {
            input: process.stdin.take().expect("piped input"),
            output: BufReader::new(process.stdout.take().expect("piped output")),
            process,
        }
    }

    /// Open the database at `path`, run `sql`, and close it again.
    fn change(&mut self, path: &Path, sql: &str) {
        self.ask("change", path, sql);
        self.wait();
    }

    /// Open the database at `path`, run `sql`, and keep it open.
    fn hold(&mut self, path: &Path, sql: &str) {
        self.ask("hold", path, sql);
        self.wait();
    }

    /// Ask for something without waiting for it; [`Self::wait`] has to follow.
    fn ask(&mut self, verb: &str, path: &Path, sql: &str) {
        writeln!(self.input, "{verb}\t{}\t{sql}", path.display()).expect("ask the peer");
    }

    fn wait(&mut self) {
        let mut line = String::new();
        while !line.contains(CHANGED) {
            line.clear();
            let read = self.output.read_line(&mut line).expect("read the peer");
            assert!(read > 0, "the peer failed");
        }
    }

    fn stop(mut self) {
        drop(self.input);
        let status = self.process.wait().expect("the peer ends");
        assert!(status.success(), "the peer failed: {status}");
    }
}

/// Not a test of its own: what [`Peer`] starts. Without its variable it has
/// nothing to do.
#[test]
fn changes_databases_in_a_process_of_its_own() {
    if std::env::var_os(PEER_VARIABLE).is_none() {
        return;
    }
    let mut held = None;
    #[cfg(unix)]
    let mut read = None;
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("a line of input");
        let (verb, rest) = line.split_once('\t').expect("a verb");
        let (path, sql) = rest.split_once('\t').expect("a path and its SQL");
        match verb {
            "change" | "hold" => {
                let database = rusqlite::Connection::open(path).expect("the peer opens");
                // Hundreds of small databases that no crash has to spare.
                database
                    .execute_batch("PRAGMA synchronous = OFF")
                    .expect("synchronous");
                database.execute_batch(sql).expect(sql);
                if verb == "hold" {
                    held = Some(database);
                } else {
                    database.close().expect("the peer closes");
                }
            }
            "commit later" => {
                std::thread::sleep(LATER);
                let database: rusqlite::Connection = held.take().expect("a database held open");
                database.execute_batch("COMMIT").expect("commit");
                database.close().expect("the peer closes");
            }
            #[cfg(unix)]
            "read" => read = Some(shared_lock(path)),
            #[cfg(unix)]
            "stop reading later" => {
                std::thread::sleep(LATER);
                drop(read.take());
            }
            _ => panic!("no such verb: {verb}"),
        }
        println!("{CHANGED}");
    }
}

/// How long a peer that is waited for still holds the database.
const LATER: Duration = Duration::from_millis(300);

/// The lock of a reader, without a reader: one would roll the journal back.
#[cfg(unix)]
fn shared_lock(path: &str) -> std::fs::File {
    use nix::fcntl::{FcntlArg, fcntl};
    use nix::libc;

    const SHARED_FIRST: i64 = 0x4000_0002;
    const SHARED_SIZE: i64 = 510;
    let database = std::fs::File::open(path).expect("open the database file");
    let shared = libc::flock {
        l_type: libc::c_short::try_from(libc::F_RDLCK).expect("a lock type"),
        l_whence: libc::c_short::try_from(libc::SEEK_SET).expect("a whence"),
        l_start: SHARED_FIRST,
        l_len: SHARED_SIZE,
        l_pid: 0,
    };
    fcntl(&database, FcntlArg::F_SETLK(&shared)).expect("share the database");
    database
}

/// How the open connection runs a statement after the peer's change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Run {
    Text,
    /// The text again, inside a transaction begun after the change.
    InATransaction,
    /// Prepared after the change.
    Prepared,
    /// Prepared, and run, before the change.
    Held,
}

/// Which database the peer changes, and how the statements name it.
#[derive(Clone, Copy, Debug)]
struct Place {
    attached: bool,
    /// `{q}` in a statement.
    qualifier: &'static str,
    /// `{s}`: the same for a PRAGMA's table-valued function.
    argument: &'static str,
}

const PLACES: [Place; 3] = [
    Place {
        attached: false,
        qualifier: "",
        argument: "",
    },
    Place {
        attached: true,
        qualifier: "aux.",
        argument: ", 'aux'",
    },
    Place {
        attached: true,
        qualifier: "",
        argument: "",
    },
];

/// The database the peer changes; the other one is empty but for a table.
const SET_UP: &str = "CREATE TABLE early(a); INSERT INTO early VALUES(1);";
const OTHER: &str = "CREATE TABLE elsewhere(z); INSERT INTO elsewhere VALUES(9);";

/// A change of the peer's, and statements that depend on it.
const CHANGES: &[(&str, &[&str])] = &[
    (
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b); INSERT INTO t VALUES(1, 5);",
        &[
            "SELECT b FROM {q}t",
            "SELECT * FROM {q}early, {q}t",
            "SELECT z, b FROM elsewhere, {q}t",
            "WITH c AS (SELECT b FROM {q}t) SELECT max(b) FROM c",
            "INSERT INTO {q}t VALUES(2, 6)",
            "INSERT INTO {q}early SELECT b FROM {q}t",
            "UPDATE {q}early SET a = (SELECT b FROM {q}t)",
            "DELETE FROM {q}early WHERE a IN (SELECT a FROM {q}t)",
            "CREATE TABLE {q}copied AS SELECT b FROM {q}t",
            // The schema keeps these texts as they are written.
            "CREATE VIEW {q}w   AS   SELECT b FROM t",
            "ALTER TABLE {q}early ADD COLUMN   more   INT",
            "DROP TABLE {q}t",
            "PRAGMA {q}table_info(t)",
            "PRAGMA {q}integrity_check(t)",
            "SELECT name FROM pragma_table_info('t'{s})",
            "SELECT schema, name, ncol FROM pragma_table_list WHERE name = 't'",
            "SELECT name FROM {q}sqlite_master",
            "SELECT 5 LIMIT EXISTS (SELECT 1 FROM {q}sqlite_master WHERE name = 't')",
            // Not everything exists now that something new does.
            "SELECT a FROM {q}nosuch",
            "SELECT nosuch FROM {q}t",
            "INSERT INTO {q}nosuch VALUES(1)",
            "PRAGMA {q}table_info(nosuch)",
        ],
    ),
    (
        "ALTER TABLE early ADD COLUMN extra DEFAULT 7;",
        &[
            "SELECT * FROM {q}early",
            "SELECT extra FROM {q}early GROUP BY extra",
            "SELECT \"extra\" FROM {q}early",
            "SELECT (SELECT \"extra\") FROM {q}early",
            "SELECT x FROM (SELECT extra AS x FROM {q}early)",
            "UPDATE {q}early SET extra = extra + 1",
            "PRAGMA {q}table_info(early)",
            "SELECT name FROM pragma_table_info('early'{s})",
        ],
    ),
    (
        "CREATE VIEW v AS SELECT a + 1 AS n FROM early;",
        &[
            "SELECT n FROM {q}v",
            "SELECT * FROM {q}v, {q}early",
            "PRAGMA {q}table_info(v)",
        ],
    ),
    (
        "CREATE INDEX i ON early(a);",
        &[
            "SELECT a FROM {q}early INDEXED BY i WHERE a = 1",
            "PRAGMA {q}index_info(i)",
            "PRAGMA {q}index_list(early)",
        ],
    ),
    (
        "ALTER TABLE early RENAME TO older;",
        &[
            "SELECT a FROM {q}older",
            // The connection still knows it, but it is gone.
            "SELECT a FROM {q}early",
            "PRAGMA {q}table_info(early)",
        ],
    ),
    // bd-hdrpr: none of this changes the schema, and `PRAGMA user_version`
    // answered the number of before.
    (
        "PRAGMA user_version = 11; PRAGMA application_id = -7; PRAGMA default_cache_size = 300; \
         INSERT INTO early VALUES(zeroblob(20000)); DELETE FROM early WHERE a <> 1;",
        &[
            "PRAGMA {q}user_version",
            "PRAGMA {q}application_id",
            "PRAGMA {q}default_cache_size",
            "PRAGMA {q}page_count",
            "PRAGMA {q}freelist_count",
            "SELECT user_version FROM pragma_user_version",
        ],
    ),
];

/// Where FrankenSQLite is known to answer otherwise than SQLite, and how. The
/// answers must differ in exactly this way: a case listed in [`known`] that has
/// come to answer like SQLite fails the test too.
#[derive(Clone, Copy, Debug)]
enum Known {
    /// SQLite refuses to prepare the statement before the change. FrankenSQLite
    /// looks its names up when it runs: the first run is refused with this
    /// error, and from then on it answers like a statement SQLite prepares after
    /// the change.
    RefusedWhenRun(&'static str),
    /// `PRAGMA index_info` finds the new index, where SQLite answers with its
    /// old schema, even to a statement prepared after the change.
    FindsTheIndex,
}

/// The errors are written like the statements, with `{q}`.
fn known(statement: &str, place: Place, run: Run) -> Option<Known> {
    const NO_T: &str = "error: no such table: {q}t";
    const NO_EXTRA: &str = "error: no such column: extra";
    if statement == "PRAGMA {q}index_info(i)" {
        return Some(Known::FindsTheIndex);
    }
    let bare = place.attached && place.qualifier.is_empty();
    match (run, statement) {
        (Run::Held, "DROP TABLE {q}t" | "PRAGMA {q}integrity_check(t)") => {
            Some(Known::RefusedWhenRun(NO_T))
        }
        (Run::Held, "UPDATE {q}early SET extra = extra + 1") if place.attached => {
            Some(Known::RefusedWhenRun(NO_EXTRA))
        }
        (
            Run::Held,
            "INSERT INTO {q}t VALUES(2, 6)" | "CREATE TABLE {q}copied AS SELECT b FROM {q}t",
        ) if place.attached && !bare => Some(Known::RefusedWhenRun(NO_T)),
        (Run::Held, "INSERT INTO {q}nosuch VALUES(1)") if place.attached && !bare => {
            Some(Known::RefusedWhenRun("error: no such table: {q}nosuch"))
        }
        _ => None,
    }
}

fn show_error(error: &str) -> String {
    // Both may go on with the statement and the place in it.
    let message = error.split(" in ").next().unwrap_or(error);
    format!("error: {message}")
}

fn show(rows: fsqlite_error::Result<Vec<Row>>) -> String {
    let rows = match rows {
        Ok(rows) => rows,
        Err(error) => return show_error(&error.to_string()),
    };
    let value = |value: &SqliteValue| match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(number) => number.to_string(),
        SqliteValue::Text(text) => text.to_string(),
        other => format!("{other:?}"),
    };
    rows.iter()
        .map(|row| row.values().iter().map(value).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join("; ")
}

fn show_stock(statement: rusqlite::Result<&mut rusqlite::Statement<'_>>) -> String {
    let read = || -> rusqlite::Result<String> {
        let mut rows = statement?.query([])?;
        let mut lines = Vec::new();
        while let Some(row) = rows.next()? {
            let mut values = Vec::new();
            // Not before the first step: that may compile `SELECT *` again.
            for column in 0..row.as_ref().column_count() {
                values.push(match row.get_ref(column)? {
                    ValueRef::Null => "NULL".to_owned(),
                    ValueRef::Integer(number) => number.to_string(),
                    ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
                    other => format!("{other:?}"),
                });
            }
            lines.push(values.join("|"));
        }
        Ok(lines.join("; "))
    };
    read().unwrap_or_else(|error| show_error(&error.to_string()))
}

/// Two databases of one engine: the main one and the one attached to it.
struct Databases {
    main: PathBuf,
    aux: PathBuf,
    changed: PathBuf,
}

impl Databases {
    fn new(folder: &Path, engine: &str, mode: &str, place: Place, peer: &mut Peer) -> Self {
        let main = folder.join(format!("{engine}.db"));
        let aux = folder.join(format!("{engine}_aux.db"));
        let (changed, other) = if place.attached {
            (aux.clone(), &main)
        } else {
            (main.clone(), &aux)
        };
        let journal = format!("PRAGMA journal_mode = {mode};");
        peer.change(&changed, &format!("{journal} {SET_UP}"));
        peer.change(other, &format!("{journal} {OTHER}"));
        Self { main, aux, changed }
    }

    fn attach(&self) -> String {
        format!("ATTACH '{}' AS aux", self.aux.display())
    }
}

/// What is in the databases in the end, as the open connection sees it.
const IN_THE_END: [&str; 5] = [
    "SELECT * FROM early",
    "SELECT * FROM older",
    "SELECT * FROM t",
    "SELECT name, sql FROM main.sqlite_master ORDER BY name",
    "SELECT name, sql FROM aux.sqlite_master ORDER BY name",
];

/// The answers of `sql` run twice after the peer's `change`.
async fn answers_of_ours(
    databases: &Databases,
    change: &str,
    sql: &str,
    run: Run,
    peer: &mut Peer,
) -> Vec<String> {
    let connection = Connection::open(databases.main.to_str().expect("UTF-8 path"))
        .await
        .expect("open FrankenSQLite");
    connection
        .execute(&databases.attach())
        .await
        .expect("attach");
    let mut answers = vec![show(connection.query("SELECT * FROM early").await)];
    let held = match run {
        Run::Held => connection.prepare(sql).await.ok(),
        _ => None,
    };
    if let Some(statement) = &held {
        answers.push(show(statement.query().await));
    }
    peer.change(&databases.changed, change);
    if run == Run::InATransaction {
        answers.push(show(connection.query("BEGIN").await));
    }
    for _ in 0..2 {
        answers.push(match run {
            Run::Text | Run::InATransaction => show(connection.query(sql).await),
            Run::Prepared => match connection.prepare(sql).await {
                Ok(statement) => show(statement.query().await),
                Err(error) => show_error(&error.to_string()),
            },
            Run::Held => match &held {
                Some(statement) => show(statement.query().await),
                None => "cannot be held".to_owned(),
            },
        });
    }
    if run == Run::InATransaction {
        answers.push(show(connection.query("COMMIT").await));
    }
    for sql in IN_THE_END {
        answers.push(show(connection.query(sql).await));
    }
    drop(held);
    connection.close().await.expect("close FrankenSQLite");
    answers
}

/// [`answers_of_ours`] for SQLite.
fn answers_of_stock(
    databases: &Databases,
    change: &str,
    sql: &str,
    run: Run,
    peer: &mut Peer,
) -> Vec<String> {
    let connection = rusqlite::Connection::open(&databases.main).expect("open stock");
    let fresh = |sql: &str| match connection.prepare(sql) {
        Ok(mut statement) => show_stock(Ok(&mut statement)),
        Err(error) => show_stock(Err(error)),
    };
    fresh(&databases.attach());
    let mut answers = vec![fresh("SELECT * FROM early")];
    let mut held = match run {
        Run::Held => connection.prepare(sql).ok(),
        _ => None,
    };
    if let Some(statement) = &mut held {
        answers.push(show_stock(Ok(statement)));
    }
    peer.change(&databases.changed, change);
    if run == Run::InATransaction {
        answers.push(fresh("BEGIN"));
    }
    for _ in 0..2 {
        answers.push(match (run, &mut held) {
            (Run::Held, Some(statement)) => show_stock(Ok(statement)),
            (Run::Held, None) => "cannot be held".to_owned(),
            _ => fresh(sql),
        });
    }
    if run == Run::InATransaction {
        answers.push(fresh("COMMIT"));
    }
    answers.extend(IN_THE_END.iter().map(|sql| fresh(sql)));
    answers
}

fn statements_after_a_peers_change_match_stock(mode: &str, run: Run) {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let mut wrong = Vec::new();
        for place in PLACES {
            for (change, statements) in CHANGES {
                for statement in *statements {
                    let sql = statement
                        .replace("{q}", place.qualifier)
                        .replace("{s}", place.argument);
                    let folder = tempfile::tempdir().expect("tempdir");
                    let peer = &mut peer;
                    let stock = Databases::new(folder.path(), "stock", mode, place, peer);
                    let of_stock = answers_of_stock(&stock, change, &sql, run, peer);
                    let ours = Databases::new(folder.path(), "ours", mode, place, peer);
                    let answers = answers_of_ours(&ours, change, &sql, run, peer).await;
                    let known = known(statement, place, run);
                    let written = |error: &str| error.replace("{q}", place.qualifier);
                    let mut expected = of_stock.clone();
                    match known {
                        None => {}
                        Some(Known::RefusedWhenRun(error)) => {
                            let anew = Databases::new(folder.path(), "anew", mode, place, peer);
                            expected = answers_of_stock(&anew, change, &sql, Run::Prepared, peer);
                            expected.insert(1, written(error));
                        }
                        Some(Known::FindsTheIndex) => {
                            // Not the answer from before the change, or to BEGIN.
                            let first = if matches!(run, Run::Text | Run::Prepared) {
                                1
                            } else {
                                2
                            };
                            expected[first..first + 2].fill("0|0|a".to_owned());
                        }
                    }
                    assert!(
                        known.is_none() || expected != of_stock,
                        "{sql} ({run:?}) is listed, but SQLite answers the same: {of_stock:?}"
                    );
                    if answers != expected {
                        let attached = if place.attached { "attached" } else { "main" };
                        wrong.push(format!(
                            "{attached}, {change} {sql}\n   ours: {answers:?}\n  stock: {expected:?}"
                        ));
                    }
                }
            }
        }
        peer.stop();
        assert!(
            wrong.is_empty(),
            "{} statements differ ({mode}, {run:?}):\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

#[test]
fn a_text_sees_a_peers_schema_in_wal_mode() {
    statements_after_a_peers_change_match_stock("WAL", Run::Text);
}

#[test]
fn a_text_sees_a_peers_schema_in_rollback_mode() {
    statements_after_a_peers_change_match_stock("DELETE", Run::Text);
}

#[test]
fn a_transaction_sees_a_schema_changed_before_it() {
    statements_after_a_peers_change_match_stock("WAL", Run::InATransaction);
}

#[test]
fn a_new_statement_sees_a_peers_schema() {
    statements_after_a_peers_change_match_stock("WAL", Run::Prepared);
}

#[test]
fn a_held_statement_sees_a_peers_schema_in_wal_mode() {
    statements_after_a_peers_change_match_stock("WAL", Run::Held);
}

#[test]
fn a_held_statement_sees_a_peers_schema_in_rollback_mode() {
    statements_after_a_peers_change_match_stock("DELETE", Run::Held);
}

/// An open connection of one of the engines.
enum Open {
    Stock(rusqlite::Connection),
    Ours(Box<Connection>),
}

impl Open {
    /// It knows the schemas of both databases, and waits for a minute.
    async fn new(engine: &str, databases: &Databases) -> Self {
        let open = Self::at(engine, &databases.main).await;
        for sql in [
            databases.attach().as_str(),
            "SELECT * FROM early",
            "PRAGMA busy_timeout = 60000",
        ] {
            let answer = open.run(sql, true).await;
            assert!(!answer.contains("error"), "{engine}: {sql}: {answer}");
        }
        open
    }

    async fn at(engine: &str, path: &Path) -> Self {
        if engine == "stock" {
            Self::Stock(rusqlite::Connection::open(path).expect("open stock"))
        } else {
            let connection = Connection::open(path.to_str().expect("UTF-8 path")).await;
            Self::Ours(Box::new(connection.expect("open FrankenSQLite")))
        }
    }

    fn locked(answer: String) -> String {
        if answer.starts_with("error: database is busy") {
            "error: database is locked".to_owned()
        } else {
            answer
        }
    }

    /// Prepare `sql`, and do no more with it.
    async fn prepare(&self, sql: &str) -> String {
        let refused = match self {
            Self::Stock(connection) => connection.prepare(sql).err().map(|e| e.to_string()),
            Self::Ours(connection) => connection.prepare(sql).await.err().map(|e| e.to_string()),
        };
        refused.map_or_else(
            || "prepared".to_owned(),
            |error| Self::locked(show_error(&error)),
        )
    }

    /// Run `sql` from its text, or prepare it and run that.
    async fn run(&self, sql: &str, from_text: bool) -> String {
        Self::locked(match self {
            Self::Stock(connection) => match connection.prepare(sql) {
                Ok(mut statement) => show_stock(Ok(&mut statement)),
                Err(error) => show_stock(Err(error)),
            },
            Self::Ours(connection) if from_text => show(connection.query(sql).await),
            Self::Ours(connection) => match connection.prepare(sql).await {
                Ok(statement) => show(statement.query().await),
                Err(error) => show_error(&error.to_string()),
            },
        })
    }

    /// Prepare `sql` to run it later.
    async fn hold(&self, sql: &str) -> HeldStatement<'_> {
        match self {
            Self::Stock(connection) => HeldStatement::Stock(connection.prepare(sql).expect(sql)),
            Self::Ours(connection) => {
                HeldStatement::Ours(Box::new(connection.prepare(sql).await.expect(sql)))
            }
        }
    }

    async fn close(self) {
        if let Self::Ours(connection) = self {
            connection.close().await.expect("close FrankenSQLite");
        }
    }
}

/// A statement prepared on an [`Open`] connection.
enum HeldStatement<'a> {
    Stock(rusqlite::Statement<'a>),
    Ours(Box<PreparedStatement<'a>>),
}

impl HeldStatement<'_> {
    async fn run(&mut self) -> String {
        Open::locked(match self {
            Self::Stock(statement) => show_stock(Ok(statement)),
            Self::Ours(statement) => show(statement.query().await),
        })
    }

    /// Run it for the one row it gives, which FrankenSQLite does separately.
    async fn only_row(&mut self) -> String {
        match self {
            Self::Stock(_) => self.run().await,
            Self::Ours(statement) => {
                Open::locked(show(statement.query_row().await.map(|row| vec![row])))
            }
        }
    }
}

/// Far less than the minute a connection may wait, and than the 30 seconds a
/// prepare used to take, but enough for a busy machine.
const AT_ONCE: Duration = Duration::from_secs(12);

/// bd-prepw: a peer holds the database exclusively, in rollback mode. What
/// needs nothing from it runs, and the rest is prepared, without waiting. A
/// statement then waits when it runs, for as long as the connection was told
/// to, and a name nobody knows is looked for until the time is up or the peer
/// is done.
#[test]
fn a_statement_is_prepared_beside_a_locked_database() {
    const HOLD: &str = "BEGIN EXCLUSIVE; CREATE TABLE fresh(b); INSERT INTO fresh VALUES(7);";
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for place in PLACES {
            let folder = tempfile::tempdir().expect("tempdir");
            let known = format!("SELECT a FROM {}early", place.qualifier);
            let unknown = format!("SELECT b FROM {}fresh", place.qualifier);
            let missing = format!("error: no such table: {}fresh", place.qualifier);
            for engine in ["stock", "ours"] {
                let case = format!("{engine}, {place:?}");
                let databases = Databases::new(folder.path(), engine, "DELETE", place, &mut peer);
                let open = Open::new(engine, &databases).await;
                peer.hold(&databases.changed, HOLD);

                let began = Instant::now();
                assert_eq!(open.prepare(&known).await, "prepared", "{case}");
                assert_eq!(open.run("SELECT 'plain'", false).await, "plain", "{case}");
                let timeout = open.run("PRAGMA busy_timeout = 300", false).await;
                assert_eq!(timeout, "300", "{case}");
                assert!(began.elapsed() < AT_ONCE, "{case}: {:?}", began.elapsed());

                // Prepared or from its text, and with a database attached: a
                // statement waits once.
                for (sql, answer) in [
                    (&known, "error: database is locked"),
                    (&unknown, missing.as_str()),
                ] {
                    for from_text in [false, true] {
                        // A slow machine may add to one of the waits, but a
                        // second busy timeout is added to every one.
                        let mut waited = Duration::MAX;
                        for _ in 0..3 {
                            // After a wait that used the timeout up, SQLite's
                            // next prepare gives up at once. Setting the
                            // timeout ends that.
                            open.run("PRAGMA busy_timeout = 1000", false).await;
                            let began = Instant::now();
                            assert_eq!(open.run(sql, from_text).await, answer, "{case}");
                            waited = waited.min(began.elapsed());
                            if waited < Duration::from_millis(1900) {
                                break;
                            }
                        }
                        assert!(
                            waited > Duration::from_millis(900)
                                && waited < Duration::from_millis(1900),
                            "{case}: {sql}, from its text: {from_text}: waited {waited:?}"
                        );
                    }
                }
                // No lock hides that a table does not exist. (From its text, a
                // write to MAIN is refused for the lock first, not for the name.)
                if place.attached {
                    open.run("PRAGMA busy_timeout = 100", false).await;
                    for write in [
                        "DELETE FROM {q}fresh WHERE b = 7",
                        "INSERT INTO {q}fresh VALUES(1)",
                    ] {
                        let sql = write.replace("{q}", place.qualifier);
                        assert_eq!(open.run(&sql, true).await, missing, "{case}: {sql}");
                    }
                }

                open.run("PRAGMA busy_timeout = 60000", false).await;
                peer.ask("commit later", &databases.changed, "");
                assert_eq!(open.run(&unknown, false).await, "7", "{case}");
                peer.wait();
                open.close().await;
            }
        }
        peer.stop();
    });
}

/// Statements that SQLite answers without a look at the database.
const READS_NOTHING: [&str; 34] = [
    "SELECT 1",
    "SELECT abs(-3) || 'x'",
    "VALUES(1), (2)",
    // These have no program of their own in FrankenSQLite.
    "SELECT 5 WHERE 1",
    "SELECT 2 ORDER BY 1",
    "SELECT 2 LIMIT 1 + 0",
    "SELECT max(3)",
    "SELECT count(*)",
    "SELECT 1 GROUP BY 1",
    "SELECT row_number() OVER ()",
    "PRAGMA busy_timeout",
    "PRAGMA foreign_keys = ON",
    "PRAGMA foreign_keys",
    "PRAGMA query_only",
    "PRAGMA synchronous = FULL",
    "PRAGMA synchronous",
    "PRAGMA cache_size = 500",
    "PRAGMA cache_size",
    "PRAGMA temp_store = MEMORY",
    "PRAGMA temp_store",
    "PRAGMA locking_mode",
    "PRAGMA journal_size_limit",
    "PRAGMA secure_delete",
    "PRAGMA page_size",
    "PRAGMA database_list",
    "PRAGMA collation_list",
    "PRAGMA recursive_triggers = ON",
    "PRAGMA defer_foreign_keys = ON",
    "PRAGMA ignore_check_constraints = OFF",
    "PRAGMA read_uncommitted",
    "PRAGMA wal_autocheckpoint",
    "PRAGMA automatic_index",
    "PRAGMA case_sensitive_like = OFF",
    "PRAGMA nosuch",
];

/// Statements that have to read it.
const READS_THE_DATABASE: [&str; 11] = [
    "SELECT count(*) FROM early",
    "SELECT 1 IN early",
    "SELECT 5 LIMIT EXISTS (SELECT 1 FROM sqlite_master WHERE name = 't')",
    "SELECT count(*) FROM pragma_table_info('early')",
    "PRAGMA user_version",
    "PRAGMA application_id",
    "PRAGMA page_count",
    "PRAGMA schema_version",
    "PRAGMA table_info(early)",
    "PRAGMA table_list",
    "PRAGMA integrity_check",
];

/// bd-prepw: once prepared, every statement waited for a database that a peer
/// had locked, and then failed: a pool's `SELECT 1`, and the very PRAGMA that
/// sets how long to wait. Those that do read it have to wait and to fail.
#[test]
fn only_what_reads_a_locked_database_waits_for_it() {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let folder = tempfile::tempdir().expect("tempdir");
        for engine in ["stock", "ours"] {
            let databases = Databases::new(folder.path(), engine, "DELETE", PLACES[0], &mut peer);
            let open = Open::new(engine, &databases).await;
            let mut held_ones = Vec::new();
            for sql in READS_NOTHING.into_iter().chain(READS_THE_DATABASE) {
                held_ones.push(open.hold(sql).await);
            }
            let (nothing, database) = held_ones.split_at_mut(READS_NOTHING.len());
            peer.hold(&databases.changed, "BEGIN EXCLUSIVE");

            for (sql, held) in READS_NOTHING.into_iter().zip(nothing) {
                let began = Instant::now();
                let answer = held.run().await;
                assert!(!answer.contains("error"), "{engine}, {sql}: {answer}");
                assert_eq!(open.run(sql, false).await, answer, "{engine}, {sql}: new");
                assert_eq!(open.run(sql, true).await, answer, "{engine}, {sql}: text");
                if !answer.is_empty() && !answer.contains("; ") {
                    assert_eq!(held.only_row().await, answer, "{engine}, {sql}: one row");
                }
                assert!(
                    began.elapsed() < AT_ONCE,
                    "{engine}, {sql}: {:?}",
                    began.elapsed()
                );
            }

            open.run("PRAGMA busy_timeout = 150", false).await;
            for (sql, held) in READS_THE_DATABASE.into_iter().zip(database) {
                for way in ["held", "new", "text"] {
                    let began = Instant::now();
                    let answer = match way {
                        "held" => held.run().await,
                        _ => open.run(sql, way == "text").await,
                    };
                    let waited = began.elapsed();
                    assert_eq!(
                        answer, "error: database is locked",
                        "{engine}, {sql}: {way}"
                    );
                    assert!(
                        waited > Duration::from_millis(120) && waited < AT_ONCE,
                        "{engine}, {sql}: {way} waited {waited:?}"
                    );
                }
            }
            drop(held_ones);
            open.close().await;
        }
        peer.stop();
    });
}

/// Work of a connection's own. Not among it: a CREATE TABLE that is rolled back,
/// after which SQLite too reads the schema again before it prepares.
const OWN_WORK: [&[&str]; 9] = [
    &["INSERT INTO {q}early VALUES(2)"],
    &["UPDATE {q}early SET a = 3 WHERE a = 1"],
    &["DELETE FROM {q}early WHERE a = 1"],
    &["BEGIN", "INSERT INTO {q}early VALUES(2)", "COMMIT"],
    &["BEGIN", "INSERT INTO {q}early VALUES(2)", "ROLLBACK"],
    &[
        "CREATE TABLE {q}own(a INTEGER PRIMARY KEY AUTOINCREMENT, b)",
        "INSERT INTO {q}own(b) VALUES(5)",
    ],
    &["BEGIN", "CREATE TABLE {q}own(a)", "COMMIT"],
    &["CREATE TEMP TABLE own(a)", "INSERT INTO own VALUES(2)"],
    &["CREATE INDEX {q}own ON early(a)"],
];

/// bd-prepw: after a commit of its own a connection read the database again
/// before it prepared anything, and so waited for a peer that had it. What it
/// prepares then must still see its own work and the peer's.
#[test]
fn a_statement_is_prepared_after_own_work_beside_a_locked_database() {
    const PREPARED: [&str; 4] = [
        "SELECT 1",
        "SELECT a FROM {q}early",
        "SELECT a FROM {q}early WHERE rowid = 1",
        "SELECT a FROM {q}early WHERE rowid = 3",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for place in PLACES {
            for work in OWN_WORK {
                if place.attached && place.qualifier.is_empty() && work[0].contains("INDEX") {
                    // Without a qualifier it is an index of a table in MAIN.
                    continue;
                }
                let folder = tempfile::tempdir().expect("tempdir");
                let mut answers = Vec::new();
                for engine in ["stock", "ours"] {
                    let case = format!("{engine}, {work:?}, {place:?}");
                    let databases =
                        Databases::new(folder.path(), engine, "DELETE", place, &mut peer);
                    let open = Open::new(engine, &databases).await;
                    for sql in std::iter::once(&"PRAGMA synchronous = OFF").chain(work) {
                        let answer = open.run(&sql.replace("{q}", place.qualifier), true).await;
                        assert!(!answer.contains("error"), "{case}: {sql}: {answer}");
                    }
                    peer.hold(
                        &databases.changed,
                        "BEGIN EXCLUSIVE; INSERT INTO early(rowid, a) VALUES(3, 77);",
                    );

                    let began = Instant::now();
                    let mut held = Vec::new();
                    for sql in PREPARED {
                        held.push(open.hold(&sql.replace("{q}", place.qualifier)).await);
                    }
                    assert_eq!(held[0].run().await, "1", "{case}");
                    open.run("PRAGMA busy_timeout = 100", false).await;
                    let waited = began.elapsed();
                    assert!(waited < AT_ONCE, "{case}: waited {waited:?}");
                    for held in &mut held[1..] {
                        let answer = held.run().await;
                        assert_eq!(answer, "error: database is locked", "{case}");
                    }

                    open.run("PRAGMA busy_timeout = 60000", false).await;
                    peer.ask("commit later", &databases.changed, "");
                    let mut seen = Vec::new();
                    for held in &mut held {
                        seen.push(held.run().await);
                    }
                    peer.wait();
                    drop(held);
                    open.close().await;
                    assert!(seen[1].ends_with("77"), "{case}: {seen:?}");
                    answers.push(seen);
                }
                assert_eq!(answers[1], answers[0], "{work:?}, {place:?}");
            }
        }
        peer.stop();
    });
}

const SEEN: &str = "CREATE TEMP VIEW seen AS SELECT * FROM aux.early";
const LOG: &str = "CREATE TEMP TABLE log(q)";

/// What a connection has of its own, and statements that read `aux.early`.
const READS_AN_ATTACHED_DATABASE: [(&[&str], &[&str]); 9] = [
    (&[], &["SELECT * FROM aux.early, elsewhere"]),
    (&[SEEN], &["SELECT * FROM seen"]),
    (&[SEEN], &["SELECT * FROM seen, elsewhere"]),
    (
        &["CREATE TEMP VIEW both AS SELECT e.*, o.* FROM aux.early AS e, main.elsewhere AS o"],
        &["SELECT * FROM both"],
    ),
    (
        &[SEEN, "CREATE TEMP VIEW outside AS SELECT * FROM seen"],
        &["SELECT * FROM outside, elsewhere"],
    ),
    // The connection has not heard of `fresh` yet.
    (&[], &["SELECT * FROM third.fresh, aux.early"]),
    (&[], &["SELECT * FROM aux.early, third.fresh"]),
    (&[SEEN], &["SELECT * FROM third.fresh, seen"]),
    (
        &[
            LOG,
            "CREATE TEMP TRIGGER counts AFTER INSERT ON main.elsewhere \
             BEGIN INSERT INTO log SELECT count(*) FROM aux.early; END",
        ],
        &["INSERT INTO elsewhere VALUES(10)", "SELECT q FROM log"],
    ),
];

/// bd-prepw: a statement can reach a locked database through a TEMP view or
/// trigger, or name a table nobody knows beside one of its tables. It was not
/// waited for then: the peer's rows were read by the columns of the old schema,
/// and a column that was gone gave its own name as its value.
#[test]
fn an_attached_database_is_waited_for_through_a_view_or_trigger() {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for (own, statements) in READS_AN_ATTACHED_DATABASE {
            for from_text in [true, false] {
                let folder = tempfile::tempdir().expect("tempdir");
                let mut answers = Vec::new();
                for engine in ["stock", "ours"] {
                    let databases =
                        Databases::new(folder.path(), engine, "DELETE", PLACES[1], &mut peer);
                    let third = folder.path().join(format!("{engine}_third.db"));
                    peer.change(&third, "CREATE TABLE old(v)");
                    let open = Open::new(engine, &databases).await;
                    let attach = format!("ATTACH '{}' AS third", third.display());
                    let known = [attach.as_str(), "SELECT * FROM third.old"];
                    for sql in known.iter().chain(own) {
                        let answer = open.run(sql, true).await;
                        assert!(!answer.contains("error"), "{engine}: {sql}: {answer}");
                    }
                    peer.change(
                        &third,
                        "CREATE TABLE fresh(v); INSERT INTO fresh VALUES('V');",
                    );
                    peer.hold(
                        &databases.aux,
                        "BEGIN EXCLUSIVE; ALTER TABLE early RENAME TO later; \
                         CREATE TABLE early(n, m); INSERT INTO early VALUES('N', 'M'), ('O', 'P');",
                    );
                    peer.ask("commit later", &databases.aux, "");
                    let mut seen = Vec::new();
                    for sql in statements {
                        seen.push(open.run(sql, from_text).await);
                    }
                    peer.wait();
                    open.close().await;
                    answers.push(seen);
                }
                let of_the_peer = if statements.len() > 1 { "2" } else { "M" };
                assert!(
                    answers[0].last().unwrap().contains(of_the_peer),
                    "stock waits: {answers:?}"
                );
                assert_eq!(
                    answers[1], answers[0],
                    "{own:?}, {statements:?}, from its text: {from_text}"
                );
            }
        }
        peer.stop();
    });
}

/// What a connection has of its own, and a statement that reads only MAIN.
const READS_MAIN: [(&[&str], &str); 4] = [
    (&[], "SELECT * FROM elsewhere"),
    (
        &["CREATE TEMP VIEW seen AS SELECT * FROM main.elsewhere"],
        "SELECT * FROM seen",
    ),
    (
        &["CREATE TEMP VIEW seen AS SELECT * FROM elsewhere"],
        "SELECT * FROM seen",
    ),
    (
        &[
            LOG,
            "CREATE TEMP TRIGGER notes AFTER INSERT ON main.elsewhere \
             BEGIN INSERT INTO log VALUES(new.z); END",
        ],
        "INSERT INTO elsewhere VALUES(10)",
    ),
];

/// bd-prepw: because a TEMP view or trigger may read any database, a statement
/// with one looked at all of them. In a transaction each look made a database
/// part of it, and so waited for a peer that held one the statement never read.
#[test]
fn an_attached_database_that_is_not_read_holds_nothing_up() {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for (own, sql) in READS_MAIN {
            for in_a_transaction in [false, true] {
                let folder = tempfile::tempdir().expect("tempdir");
                for engine in ["stock", "ours"] {
                    let case = format!("{engine}, {own:?}, in a transaction: {in_a_transaction}");
                    let databases =
                        Databases::new(folder.path(), engine, "DELETE", PLACES[1], &mut peer);
                    let open = Open::new(engine, &databases).await;
                    for sql in own {
                        let answer = open.run(sql, true).await;
                        assert!(!answer.contains("error"), "{case}: {sql}: {answer}");
                    }
                    peer.hold(
                        &databases.aux,
                        "BEGIN EXCLUSIVE; INSERT INTO early VALUES(2);",
                    );

                    let began = Instant::now();
                    if in_a_transaction {
                        assert_eq!(open.run("BEGIN", true).await, "", "{case}");
                    }
                    for from_text in [true, false] {
                        let answer = open.run(sql, from_text).await;
                        let expected = if sql.starts_with("SELECT") { "9" } else { "" };
                        assert_eq!(answer, expected, "{case}: {sql}");
                    }
                    if in_a_transaction {
                        assert_eq!(open.run("COMMIT", true).await, "", "{case}");
                    }
                    let waited = began.elapsed();
                    assert!(waited < AT_ONCE, "{case}: {sql}: waited {waited:?}");

                    peer.ask("commit later", &databases.aux, "");
                    peer.wait();
                    open.close().await;
                }
            }
        }
        peer.stop();
    });
}

/// bd-prepw: a prepared `PRAGMA optimize` went by the tables of when it was
/// prepared, and wrote statistics for one that a peer had renamed since.
#[test]
fn a_held_optimize_analyzes_the_tables_there_are() {
    const MAKE: &str = "CREATE TABLE t(a, b); CREATE INDEX tb ON t(b); \
        INSERT INTO t VALUES(1, 2), (2, 3); ANALYZE; DELETE FROM sqlite_stat1 WHERE 1;";
    const CHANGE: &str = "ALTER TABLE t RENAME TO other; DROP INDEX tb; \
        CREATE INDEX oy ON other(b); INSERT INTO other VALUES(3, 3);";
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for mode in ["WAL", "DELETE"] {
            for run in [Run::Held, Run::Prepared, Run::Text] {
                for engine in ["stock", "ours"] {
                    let case = format!("{engine}, {mode}, {run:?}");
                    let folder = tempfile::tempdir().expect("tempdir");
                    let path = folder.path().join("database.db");
                    peer.change(&path, &format!("PRAGMA journal_mode = {mode}; {MAKE}"));
                    let open = Open::at(engine, &path).await;
                    // Every table, whether the connection has read it or not.
                    let optimize = "PRAGMA optimize(0x10002)";
                    let rows = open.run("SELECT count(*) FROM t", true).await;
                    assert_eq!(rows, "2", "{case}");
                    let mut held = match run {
                        Run::Held => Some(open.hold(optimize).await),
                        _ => None,
                    };
                    peer.change(&path, CHANGE);
                    let answer = match &mut held {
                        Some(held) => held.run().await,
                        None => open.run(optimize, run == Run::Text).await,
                    };
                    assert_eq!(answer, "", "{case}");
                    drop(held);
                    open.close().await;

                    let judge = Open::at("stock", &path).await;
                    let statistics = judge.run("SELECT * FROM sqlite_stat1", true).await;
                    assert_eq!(statistics, "other|oy|3 2", "{case}");
                    let check = judge.run("PRAGMA integrity_check", true).await;
                    assert_eq!(check, "ok", "{case}");
                }
            }
        }
        peer.stop();
    });
}

/// bd-prepw: a writer crashed, and a reader keeps its journal from being rolled
/// back. The look for a peer's new table failed at once, where SQLite waits
/// for the reader, and the table that was there all along was not found.
#[cfg(unix)]
#[test]
fn a_new_table_is_looked_for_beside_a_crashed_writers_journal() {
    const CRASH: &str = "PRAGMA synchronous = FULL; PRAGMA cache_size = 5; \
        CREATE TABLE fresh(b); INSERT INTO fresh VALUES(7); CREATE TABLE filler(c); BEGIN; \
        INSERT INTO filler WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n \
        WHERE i < 300) SELECT hex(zeroblob(400)) FROM n;";
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        for place in PLACES {
            let unknown = format!("SELECT b FROM {}fresh", place.qualifier);
            let missing = format!("error: no such table: {}fresh", place.qualifier);
            for (engine, from_text) in [("stock", true), ("ours", true), ("ours", false)] {
                let case = format!("{engine}, from its text: {from_text}, {place:?}");
                let folder = tempfile::tempdir().expect("tempdir");
                let databases = Databases::new(folder.path(), engine, "DELETE", place, &mut peer);
                let open = Open::new(engine, &databases).await;
                let mut writer = Peer::start();
                writer.hold(&databases.changed, CRASH);
                writer.process.kill().expect("the writer crashes");
                writer.process.wait().expect("the writer is gone");
                let journal = format!("{}-journal", databases.changed.display());
                let journal = std::fs::metadata(&journal).expect("the journal it left");
                assert!(journal.len() > 512, "{case}: {} bytes", journal.len());
                peer.ask("read", &databases.changed, "");
                peer.wait();

                let began = Instant::now();
                let timeout = open.run("PRAGMA busy_timeout = 300", from_text).await;
                assert_eq!(timeout, "300", "{case}");
                assert!(began.elapsed() < AT_ONCE, "{case}: {:?}", began.elapsed());
                let began = Instant::now();
                assert_eq!(open.run(&unknown, from_text).await, missing, "{case}");
                let waited = began.elapsed();
                assert!(
                    waited > Duration::from_millis(250) && waited < AT_ONCE,
                    "{case}: waited {waited:?}"
                );

                open.run("PRAGMA busy_timeout = 60000", from_text).await;
                peer.ask("stop reading later", &databases.changed, "");
                assert_eq!(open.run(&unknown, from_text).await, "7", "{case}");
                peer.wait();
                let filler = format!("SELECT count(*) FROM {}filler", place.qualifier);
                assert_eq!(open.run(&filler, from_text).await, "0", "{case}");
                open.close().await;
            }
        }
        peer.stop();
    });
}

/// What SQLite finds in the database file at `path`.
fn found_by_stock(path: &Path) -> Vec<String> {
    let judge = rusqlite::Connection::open(path).expect("open stock");
    [
        "PRAGMA integrity_check",
        "PRAGMA encoding",
        "PRAGMA auto_vacuum",
        "SELECT type, name, sql FROM sqlite_schema ORDER BY name",
        "SELECT a FROM t",
        "SELECT x FROM u",
    ]
    .iter()
    .map(|sql| match judge.prepare(sql) {
        Ok(mut statement) => show_stock(Ok(&mut statement)),
        Err(error) => show_stock(Err(error)),
    })
    .collect()
}

const FILL: &str = "CREATE TABLE t(a TEXT, b); CREATE INDEX i ON t(a); \
    INSERT INTO t VALUES('grün', zeroblob(9000));";
const FILL_WITH_A_VIEW: &str = "CREATE VIEW t AS SELECT 'grün' AS a;";

/// A connection chooses (the first) and then runs (the second) on an empty
/// database made with a setting (the third) that a peer fills (the last).
const FILLED_MEANWHILE: [(&str, &str, &str, &str); 9] = [
    ("", "PRAGMA encoding = 'UTF-16le'", "", FILL),
    ("", "PRAGMA encoding = 'UTF-16le'", "", FILL_WITH_A_VIEW),
    (
        "",
        "PRAGMA encoding = 'UTF-8'",
        "PRAGMA encoding = 'UTF-16be'",
        FILL,
    ),
    (
        "PRAGMA encoding = 'UTF-16le'",
        "CREATE TABLE w(x TEXT)",
        "",
        FILL,
    ),
    ("", "PRAGMA auto_vacuum = 1", "", FILL),
    ("", "PRAGMA auto_vacuum = 1", "", FILL_WITH_A_VIEW),
    ("", "PRAGMA auto_vacuum = 1", "PRAGMA auto_vacuum = 1", FILL),
    ("", "PRAGMA auto_vacuum = 2", "PRAGMA auto_vacuum = 1", FILL),
    ("", "PRAGMA auto_vacuum = 0", "PRAGMA auto_vacuum = 1", FILL),
];

/// bd-encpe: `PRAGMA encoding = …` and `PRAGMA auto_vacuum = …` count only for
/// an empty database, and went by what the connection had seen last. Another
/// process had filled the database since, or did so while the PRAGMA waited to
/// write. The first then made all its text unreadable, and the second said
/// that it had pointer maps, which it had not.
fn a_setting_for_an_empty_database_spares_a_peers_tables(mode: &str) {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let mut wrong = Vec::new();
        for (choice, statement, setting, fill) in FILLED_MEANWHILE {
            for (run, waits) in [
                (Run::Text, false),
                (Run::Text, true),
                (Run::Prepared, false),
                (Run::Prepared, true),
                (Run::Held, false),
                (Run::Held, true),
            ] {
                let folder = tempfile::tempdir().expect("tempdir");
                let mut found = Vec::new();
                for engine in ["stock", "ours"] {
                    let path = folder.path().join(format!("{engine}.db"));
                    // The last PRAGMA writes page 1, as FrankenSQLite does when
                    // it opens a file without one. A later choice of the peer's
                    // for auto_vacuum would then not count for either engine.
                    let make =
                        format!("{setting}; PRAGMA journal_mode = {mode}; PRAGMA user_version = 1");
                    peer.change(&path, &make);
                    let open = Open::at(engine, &path).await;
                    for sql in [
                        "PRAGMA busy_timeout = 60000",
                        "SELECT count(*) FROM sqlite_schema",
                        choice,
                    ] {
                        if sql.is_empty() {
                            continue;
                        }
                        let answer = open.run(sql, true).await;
                        assert!(!answer.contains("error"), "{engine}: {sql}: {answer}");
                    }
                    let mut held = match run {
                        Run::Held => Some(open.hold(statement).await),
                        _ => None,
                    };
                    if waits {
                        peer.hold(&path, &format!("{setting}; BEGIN EXCLUSIVE; {fill}"));
                        peer.ask("commit later", &path, "");
                    } else {
                        peer.change(&path, &format!("{setting}; {fill}"));
                    }
                    let mut answers = vec![match &mut held {
                        Some(held) => held.run().await,
                        None => open.run(statement, run == Run::Text).await,
                    }];
                    if waits {
                        peer.wait();
                    }
                    for sql in [
                        "SELECT a FROM t",
                        "PRAGMA encoding",
                        "PRAGMA auto_vacuum",
                        "CREATE TABLE u(x TEXT)",
                        "INSERT INTO u VALUES('später')",
                        "SELECT x FROM u",
                    ] {
                        answers.push(open.run(sql, run == Run::Text).await);
                    }
                    drop(held);
                    open.close().await;
                    answers.extend(found_by_stock(&path));
                    found.push(answers);
                }
                assert_eq!(found[0][7], "ok", "stock: {statement}");
                if found[0] != found[1] {
                    wrong.push(format!(
                        "{choice}; {statement} ({run:?}, waits: {waits}), {setting}; {fill}\n   \
                         ours: {:?}\n  stock: {:?}",
                        found[1], found[0]
                    ));
                }
            }
        }
        peer.stop();
        assert!(
            wrong.is_empty(),
            "{} differ ({mode}):\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

#[test]
fn a_setting_spares_a_peers_tables_in_wal_mode() {
    a_setting_for_an_empty_database_spares_a_peers_tables("WAL");
}

#[test]
fn a_setting_spares_a_peers_tables_in_rollback_mode() {
    a_setting_for_an_empty_database_spares_a_peers_tables("DELETE");
}

const CHOOSE: &str = "PRAGMA encoding = 'UTF-16le'";
const ATTACH: &str = "ATTACH '{aux}' AS aux";
const CREATE_T: &str = "CREATE TABLE main.t AS SELECT 'grün' AS a";
const CREATE_U: &str = "CREATE TABLE aux.u AS SELECT 'spät' AS x";
const READ_BOTH: &str = "SELECT a, x FROM t, u";

/// Whether the attached database has a table already, and what a connection to
/// a new one does.
const CHOSEN_BESIDE_ANOTHER: [(bool, &[&str]); 9] = [
    (false, &[ATTACH, CHOOSE, CREATE_U, CREATE_T, READ_BOTH]),
    (false, &[ATTACH, CHOOSE, CREATE_T, CREATE_U, READ_BOTH]),
    (false, &[CHOOSE, ATTACH, CREATE_U, CREATE_T, READ_BOTH]),
    (
        false,
        &[
            ATTACH,
            "PRAGMA aux.encoding = 'UTF-16le'",
            "PRAGMA encoding",
            "PRAGMA aux.encoding",
            CREATE_T,
            CREATE_U,
            READ_BOTH,
        ],
    ),
    (
        false,
        &[
            ATTACH,
            CHOOSE,
            "PRAGMA encoding = 'UTF-16be'",
            CREATE_T,
            CREATE_U,
            READ_BOTH,
        ],
    ),
    (
        false,
        &[
            ATTACH,
            CREATE_U,
            CHOOSE,
            "PRAGMA encoding",
            CREATE_T,
            READ_BOTH,
        ],
    ),
    (
        true,
        &[
            ATTACH,
            CHOOSE,
            "PRAGMA encoding",
            "CREATE TABLE t AS SELECT x AS a FROM u",
            READ_BOTH,
        ],
    ),
    (
        true,
        &[
            ATTACH,
            "PRAGMA aux.encoding = 'UTF-16le'",
            "PRAGMA aux.encoding",
            CREATE_T,
            READ_BOTH,
        ],
    ),
    // Refused: their encodings differ now.
    (true, &[CHOOSE, ATTACH, "SELECT x FROM u"]),
];

/// bd-encpe: databases attached to one another have one encoding. Only while
/// all of them are empty can it be chosen, and it is chosen for all of them.
#[test]
fn an_encoding_is_chosen_for_every_attached_database_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let mut wrong = Vec::new();
        for (filled, statements) in CHOSEN_BESIDE_ANOTHER {
            for from_text in [true, false] {
                let folder = tempfile::tempdir().expect("tempdir");
                let mut found = Vec::new();
                for engine in ["stock", "ours"] {
                    let main = folder.path().join(format!("{engine}.db"));
                    let attached = folder.path().join(format!("{engine}_aux.db"));
                    if filled {
                        peer.change(&attached, "CREATE TABLE u AS SELECT 'spät' AS x");
                    }
                    let open = Open::at(engine, &main).await;
                    let mut answers = Vec::new();
                    for sql in statements {
                        let sql = sql.replace("{aux}", &attached.display().to_string());
                        answers.push(open.run(&sql, from_text).await);
                    }
                    open.close().await;
                    answers.extend(found_by_stock(&main));
                    answers.extend(found_by_stock(&attached));
                    found.push(answers);
                }
                if found[0] != found[1] {
                    wrong.push(format!(
                        "filled: {filled}; {statements:?} (from its text: {from_text})\n   \
                         ours: {:?}\n  stock: {:?}",
                        found[1], found[0]
                    ));
                }
            }
        }
        peer.stop();
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// What is in a database, and what a connection then does with it alone.
const CHOSEN: [(&str, &[&str]); 13] = [
    ("", &["CREATE TABLE t AS SELECT 'grün' AS a"]),
    (
        "",
        &[
            "CREATE TEMP TABLE e(x)",
            "PRAGMA encoding = 'UTF-8'",
            "CREATE TABLE t(a)",
        ],
    ),
    (
        "",
        &[
            "BEGIN",
            "CREATE TABLE t(a)",
            "INSERT INTO t VALUES('grün')",
            "ROLLBACK",
            "PRAGMA encoding",
            "CREATE TABLE t(a)",
        ],
    ),
    (
        "",
        &[
            "SAVEPOINT s",
            "CREATE TABLE t(a)",
            "ROLLBACK TO s",
            "CREATE TABLE t(a, b)",
            "RELEASE s",
        ],
    ),
    (
        "",
        &[
            "CREATE TABLE t AS SELECT abs(-9223372036854775808) AS a",
            "PRAGMA encoding",
            "CREATE TABLE t(a)",
        ],
    ),
    (
        "",
        &["VACUUM", "PRAGMA encoding", "CREATE TABLE t(a, b UNIQUE)"],
    ),
    (
        "",
        &[
            "PRAGMA auto_vacuum = 1",
            "CREATE TABLE t(a)",
            "PRAGMA auto_vacuum",
        ],
    ),
    (
        "",
        &[
            "PRAGMA page_size = 8192",
            "CREATE TABLE t(a)",
            "PRAGMA page_size",
        ],
    ),
    (
        "",
        &[
            "PRAGMA user_version = 3",
            "PRAGMA encoding",
            "CREATE TABLE t(a)",
            "PRAGMA user_version",
        ],
    ),
    (
        "",
        &[
            "PRAGMA encoding = 'UTF-16be'",
            "CREATE VIEW t AS SELECT 'grün' AS a",
        ],
    ),
    ("CREATE TABLE t(a); INSERT INTO t VALUES('grün')", &[]),
    (
        "CREATE TABLE t(a); INSERT INTO t VALUES('grün'); PRAGMA schema_version = 0",
        &["INSERT INTO t VALUES('blau')"],
    ),
    (
        "CREATE VIEW t AS SELECT 'grün' AS a; PRAGMA schema_version = 0",
        &["SELECT a FROM t"],
    ),
];

/// bd-encpe: an encoding is a connection's choice until it creates the first
/// table: nothing is written for it, and no transaction or statement that
/// fails loses it. A database with tables has its encoding, though its schema
/// version may be 0.
#[test]
fn an_encoding_is_chosen_until_the_first_table_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let mut wrong = Vec::new();
        for (before, statements) in CHOSEN {
            for from_text in [true, false] {
                let folder = tempfile::tempdir().expect("tempdir");
                let mut found = Vec::new();
                for engine in ["stock", "ours"] {
                    let path = folder.path().join(format!("{engine}.db"));
                    if !before.is_empty() {
                        peer.change(&path, before);
                    }
                    let open = Open::at(engine, &path).await;
                    let mut answers = vec![open.run("SELECT * FROM sqlite_schema", true).await];
                    let written = || {
                        let log = folder.path().join(format!("{engine}.db-wal"));
                        let database = std::fs::read(&path).expect("read the database");
                        (database, std::fs::read(log).unwrap_or_default())
                    };
                    let earlier = written();
                    answers.push(open.run(CHOOSE, from_text).await);
                    assert!(earlier == written(), "{engine}: the PRAGMA wrote something");
                    let after = [
                        "PRAGMA encoding",
                        "CREATE TABLE u(x TEXT)",
                        "INSERT INTO u VALUES('später')",
                        "SELECT hex(CAST(x AS BLOB)) FROM u",
                    ];
                    for sql in statements.iter().chain(&after) {
                        answers.push(open.run(sql, from_text).await);
                    }
                    open.close().await;
                    answers.extend(found_by_stock(&path));
                    found.push(answers);
                }
                assert!(found[0].contains(&"ok".to_owned()), "stock: {statements:?}");
                if found[0] != found[1] {
                    wrong.push(format!(
                        "{before}; {statements:?} (from its text: {from_text})\n   \
                         ours: {:?}\n  stock: {:?}",
                        found[1], found[0]
                    ));
                }
            }
        }
        peer.stop();
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

struct Tick(Arc<AtomicI64>);

impl fsqlite_func::ScalarFunction for Tick {
    fn invoke(&self, _args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(
            self.0.fetch_add(1, Ordering::Relaxed) + 1,
        ))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "tick"
    }
}

/// To look at the schema again is to run the statement again. One that calls an
/// application's function must not: the function may have written somewhere.
/// `(SELECT tick())` is called before the statement begins to read, so a
/// statement that is simply repeated calls it twice.
#[test]
fn a_function_is_called_once_a_row_after_a_peers_change() {
    const CHANGE: &str = "CREATE TABLE t(b); INSERT INTO t VALUES(5), (6);";
    asupersync::test_utils::run_test(|| async {
        let mut peer = Peer::start();
        let mut wrong = Vec::new();
        for place in PLACES {
            for statement in [
                "SELECT (SELECT tick()), a FROM {q}early",
                "SELECT b, tick() FROM {q}t",
                "INSERT INTO {q}early SELECT tick() FROM {q}t",
                "UPDATE {q}early SET a = (SELECT tick())",
                "CREATE TABLE {q}ticks AS SELECT b, tick() AS n FROM {q}t",
            ] {
                let sql = statement.replace("{q}", place.qualifier);
                let folder = tempfile::tempdir().expect("tempdir");

                let stock = Databases::new(folder.path(), "stock", "WAL", place, &mut peer);
                let connection = rusqlite::Connection::open(&stock.main).expect("open stock");
                let calls = Arc::new(AtomicI64::new(0));
                let counted = Arc::clone(&calls);
                connection
                    .create_scalar_function("tick", 0, FunctionFlags::SQLITE_UTF8, move |_| {
                        Ok(counted.fetch_add(1, Ordering::Relaxed) + 1)
                    })
                    .expect("register in stock");
                let fresh = |sql: &str| match connection.prepare(sql) {
                    Ok(mut statement) => show_stock(Ok(&mut statement)),
                    Err(error) => show_stock(Err(error)),
                };
                fresh(&stock.attach());
                fresh("SELECT * FROM early");
                peer.change(&stock.changed, CHANGE);
                let expected = (
                    fresh(&sql),
                    calls.load(Ordering::Relaxed),
                    fresh("SELECT * FROM early"),
                );
                let rows = 1 + i64::from(statement.contains("FROM {q}t"));
                assert_eq!(expected.1, rows, "stock: {sql}");

                let ours = Databases::new(folder.path(), "ours", "WAL", place, &mut peer);
                let connection = Connection::open(ours.main.to_str().expect("UTF-8 path"))
                    .await
                    .expect("open FrankenSQLite");
                let calls = Arc::new(AtomicI64::new(0));
                connection.register_nondeterministic_scalar_function(Tick(Arc::clone(&calls)));
                connection.execute(&ours.attach()).await.expect("attach");
                show(connection.query("SELECT * FROM early").await);
                peer.change(&ours.changed, CHANGE);
                let answer = show(connection.query(&sql).await);
                let answers = (
                    answer,
                    calls.load(Ordering::Relaxed),
                    show(connection.query("SELECT * FROM early").await),
                );
                connection.close().await.expect("close FrankenSQLite");
                if answers != expected {
                    wrong.push(format!(
                        "{sql}\n   ours: {answers:?}\n  stock: {expected:?}"
                    ));
                }
            }
        }
        peer.stop();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}
