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
//! The peer has to be another process: one in this process shares the engine's
//! commit clock, which told a connection of its changes all along.

use std::io::{BufRead as _, BufReader, Write as _};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use fsqlite_core::connection::{Connection, Row};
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
        writeln!(self.input, "{}\t{sql}", path.display()).expect("ask the peer");
        let mut line = String::new();
        while !line.contains(CHANGED) {
            line.clear();
            let read = self.output.read_line(&mut line).expect("read the peer");
            assert!(read > 0, "the peer failed at {sql}");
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
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("a line of input");
        let (path, sql) = line.split_once('\t').expect("a path and its SQL");
        let database = rusqlite::Connection::open(path).expect("the peer opens");
        // Hundreds of small databases that no crash has to spare.
        database
            .execute_batch("PRAGMA synchronous = OFF")
            .expect("synchronous");
        database.execute_batch(sql).expect(sql);
        database.close().expect("the peer closes");
        println!("{CHANGED}");
    }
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
    /// A SELECT of a bare name that only an attached database holds is not
    /// prepared, with this error (bd-barea).
    NotPrepared(&'static str),
    /// A statement prepared on an attached database takes no name in double
    /// quotes for a string: refused with this error until the peer has made a
    /// column of that name (bd-dqstr).
    NoString(&'static str),
}

/// The errors are written like the statements, with `{q}`.
fn known(statement: &str, place: Place, run: Run) -> Option<Known> {
    const NO_T: &str = "error: no such table: {q}t";
    const NO_EARLY: &str = "error: no such table: early";
    const NO_EXTRA: &str = "error: no such column: extra";
    if statement == "PRAGMA {q}index_info(i)" {
        return Some(Known::FindsTheIndex);
    }
    let bare = place.attached && place.qualifier.is_empty();
    match (run, statement) {
        (Run::Prepared, "SELECT b FROM {q}t" | "SELECT nosuch FROM {q}t") if bare => {
            Some(Known::NotPrepared(NO_T))
        }
        (
            Run::Prepared,
            "SELECT x FROM (SELECT extra AS x FROM {q}early)"
            | "SELECT a FROM {q}early INDEXED BY i WHERE a = 1",
        )
        | (
            Run::Prepared | Run::Held,
            "SELECT * FROM {q}early" | "SELECT \"extra\" FROM {q}early",
        )
        | (Run::Held, "SELECT (SELECT \"extra\") FROM {q}early" | "SELECT a FROM {q}early")
            if bare =>
        {
            Some(Known::NotPrepared(NO_EARLY))
        }
        (Run::Prepared, "SELECT n FROM {q}v") if bare => {
            Some(Known::NotPrepared("error: no such table: v"))
        }
        (Run::Prepared, "SELECT a FROM {q}older") if bare => {
            Some(Known::NotPrepared("error: no such table: older"))
        }
        (Run::Held, "SELECT \"extra\" FROM {q}early") if place.attached => {
            Some(Known::NoString(NO_EXTRA))
        }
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
                        Some(Known::NotPrepared(_)) if run == Run::Held => {
                            expected.remove(1);
                            expected[1..3].fill("cannot be held".to_owned());
                        }
                        Some(Known::NotPrepared(error)) => expected[1..3].fill(written(error)),
                        Some(Known::NoString(error)) => expected[1] = written(error),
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
