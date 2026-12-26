//! bd-uaq43: a statement and the subqueries it runs read one state of the
//! database.
//!
//! A subquery that is evaluated once was run before the statement's implicit
//! transaction began. A peer that committed in between was seen by the
//! statement and not by the subquery: a SELECT mixed two states, and an
//! autocommit write stored a value computed from a state that was gone,
//! without a conflict.
//!
//! The peer commits at a fixed point here, not by timing: the subquery calls
//! an application function, and its first call commits the peer's change
//! through another connection. Stock runs the same code.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Every state the tables pass through has the same `x` in both rows of `t`.
const TABLES: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, x INTEGER, y INTEGER); \
     INSERT INTO t VALUES (1, 0, 0), (2, 0, 0); \
     CREATE TABLE log(n INTEGER);";

/// What the peer does at the first call of `peer()`, and whether it could.
#[derive(Default)]
struct Peer {
    sql: Option<String>,
    committed: Option<bool>,
}

/// The rows of a query of integers, or that it failed.
type Answer = Result<Vec<Vec<Option<i64>>>, String>;

/// One module per engine with the same code against the same API.
macro_rules! engine {
    ($name:ident, $($api:tt)+) => {
        mod $name {
            use super::{Answer, Arc, Duration, Mutex, Path, PathBuf, Peer, TABLES};
            use $($api)+ as api;
            use api::functions::FunctionFlags;

            pub struct Database {
                file: PathBuf,
                pub conn: api::Connection,
                peer: Arc<Mutex<Peer>>,
            }

            fn run_as_peer(file: &Path, sql: &str) -> bool {
                let conn = api::Connection::open(file).expect("the peer opens");
                conn.busy_timeout(Duration::ZERO).expect("busy_timeout");
                conn.execute_batch(sql).is_ok()
            }

            pub fn answer(conn: &api::Connection, sql: &str) -> Answer {
                let run = || -> api::Result<Vec<Vec<Option<i64>>>> {
                    let mut statement = conn.prepare(sql)?;
                    let columns = statement.column_count();
                    let mut rows = statement.query([])?;
                    let mut answer = Vec::new();
                    while let Some(row) = rows.next()? {
                        answer.push((0..columns).map(|i| row.get(i)).collect::<Result<_, _>>()?);
                    }
                    Ok(answer)
                };
                run().map_err(|error| error.to_string())
            }

            impl Database {
                /// A new database in `journal` mode, with `peer(v)` on its
                /// connection: `v`, after what [`Self::arm`] left to do.
                pub fn create(directory: &Path, journal: &str) -> Self {
                    let file = directory.join(concat!(stringify!($name), ".db"));
                    let conn = api::Connection::open(&file).expect("open");
                    conn.execute_batch(&format!("PRAGMA journal_mode = {journal}; {TABLES}"))
                        .expect("set up");
                    let peer = Arc::new(Mutex::new(Peer::default()));
                    let (state, path) = (Arc::clone(&peer), file.clone());
                    conn.create_scalar_function("peer", 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
                        let value: Option<i64> = ctx.get(0)?;
                        let armed = state.lock().expect("peer state").sql.take();
                        if let Some(sql) = armed {
                            let path = path.clone();
                            let committed = std::thread::spawn(move || run_as_peer(&path, &sql))
                                .join()
                                .expect("the peer's thread");
                            state.lock().expect("peer state").committed = Some(committed);
                        }
                        Ok(value)
                    })
                    .expect("register peer()");
                    Self { file, conn, peer }
                }

                /// The next call of `peer()` commits `sql` first.
                pub fn arm(&self, sql: &str) {
                    *self.peer.lock().expect("peer state") = Peer {
                        sql: Some(sql.to_owned()),
                        committed: None,
                    };
                }

                /// Whether the peer committed; `None` if `peer()` never ran.
                pub fn peer_committed(&self) -> Option<bool> {
                    self.peer.lock().expect("peer state").committed
                }

                /// `sql` through a connection of its own.
                pub fn elsewhere(&self, sql: &str) -> bool {
                    run_as_peer(&self.file, sql)
                }

                pub fn number(&self, sql: &str) -> i64 {
                    answer(&self.conn, sql).expect(sql)[0][0].expect(sql)
                }
            }

            /// `writers` connections, each running `sql` `times` times; how
            /// many of the statements reported success.
            pub fn write_side_by_side(file: &Path, writers: usize, times: usize, sql: &str) -> i64 {
                std::thread::scope(|scope| {
                    let threads: Vec<_> = (0..writers)
                        .map(|_| {
                            scope.spawn(|| {
                                let conn = api::Connection::open(file).expect("open");
                                conn.busy_timeout(Duration::from_secs(60)).expect("timeout");
                                (0..times).filter(|_| conn.execute(sql, []).is_ok()).count()
                            })
                        })
                        .collect();
                    threads
                        .into_iter()
                        .map(|thread| thread.join().expect("a writer's thread"))
                        .map(|landed| i64::try_from(landed).expect("a small count"))
                        .sum()
                })
            }
        }
    };
}

engine!(stock, rusqlite);
engine!(ours, fsqlite::blocking);

/// The rows of `sql` given to the engine as text, as the shell does. A
/// prepared SELECT opens its read transaction before anything else runs, so
/// only the text had the fault.
fn answer_to_text(conn: &fsqlite::blocking::Connection, sql: &str) -> Answer {
    let number = |value: &fsqlite::SqliteValue| match value {
        fsqlite::SqliteValue::Integer(number) => Ok(Some(*number)),
        fsqlite::SqliteValue::Null => Ok(None),
        other => Err(format!("not a number: {other:?}")),
    };
    let rows = fsqlite::blocking::block_on(conn.as_async().query(sql))
        .map_err(|error| error.to_string())?;
    rows.iter()
        .map(|row| row.values().iter().map(number).collect())
        .collect()
}

/// Statements with the same answer in every single state of the tables. Each
/// calls `peer()` after a subquery (or a part of the statement) has read `t`
/// and before the rest of the statement reads it.
const READS: &[(&str, &[&[i64]])] = &[
    (
        "SELECT x - (SELECT peer(max(x)) FROM t) FROM t WHERE id = 1",
        &[&[0]],
    ),
    (
        "SELECT count(*) FROM t WHERE x = (SELECT peer(max(x)) FROM t)",
        &[&[2]],
    ),
    (
        "SELECT id FROM t WHERE x >= (SELECT peer(max(x)) FROM t) ORDER BY id",
        &[&[1], &[2]],
    ),
    // Beside another condition the subquery waits for a row (bd-lryih).
    (
        "SELECT count(*) FROM t WHERE x = (SELECT peer(max(x)) FROM t) AND id > 0",
        &[&[2]],
    ),
    (
        "SELECT (SELECT peer(max(x)) FROM t) - (SELECT min(x) FROM t)",
        &[&[0]],
    ),
    (
        "SELECT (SELECT peer(max(x)) FROM t) - (SELECT min(x) FROM t) FROM t WHERE id = 1",
        &[&[0]],
    ),
    (
        "SELECT x - (SELECT peer(x) FROM t ORDER BY id DESC LIMIT 1) FROM t ORDER BY id",
        &[&[0], &[0]],
    ),
    (
        "SELECT count(*) FROM t WHERE x IN (SELECT peer(max(x)) FROM t GROUP BY id > 5)",
        &[&[2]],
    ),
    (
        "SELECT id FROM t ORDER BY x = (SELECT peer(max(x)) FROM t) DESC, id LIMIT 1",
        &[&[1]],
    ),
    (
        "SELECT max(x) - (SELECT peer(min(x)) FROM t) FROM t",
        &[&[0]],
    ),
    (
        "SELECT count(*) FROM t HAVING max(x) = (SELECT peer(min(x)) FROM t)",
        &[&[2]],
    ),
    (
        "SELECT count(*) FROM t GROUP BY id > 5 HAVING max(x) = (SELECT peer(min(x)) FROM t)",
        &[&[2]],
    ),
    (
        "SELECT x - (SELECT peer(max(x)) FROM t) FROM t UNION SELECT 0",
        &[&[0]],
    ),
    (
        "SELECT a.x - b.x - (SELECT peer(0 * max(x)) FROM t) FROM t a JOIN t b ON b.id = 2 WHERE a.id = 1",
        &[&[0]],
    ),
    (
        "WITH m AS (SELECT peer(max(x)) AS top FROM t) SELECT top - (SELECT min(x) FROM t) FROM m",
        &[&[0]],
    ),
    (
        "SELECT m.top - t.x FROM (SELECT peer(max(x)) AS top FROM t) m, t WHERE t.id = 1",
        &[&[0]],
    ),
    (
        "SELECT x - (SELECT peer(max(b.x)) FROM t b WHERE b.id >= a.id) FROM t a ORDER BY id",
        &[&[0], &[0]],
    ),
    (
        "SELECT EXISTS (SELECT max(x) FROM t HAVING peer(max(x)) <> min(x)) + max(x) - min(x) FROM t",
        &[&[0]],
    ),
    ("SELECT peer(max(x)) - min(x) FROM t", &[&[0]]),
];

#[test]
fn a_select_reads_its_subqueries_from_its_own_snapshot() {
    let directory = tempfile::tempdir().expect("tempdir");
    let theirs = stock::Database::create(directory.path(), "WAL");
    let ours = ours::Database::create(directory.path(), "WAL");
    let change = "UPDATE t SET x = x + 1";
    let mut wrong = Vec::new();
    let mut commits = 0;
    for &(sql, rows) in READS {
        let expected: Answer = Ok(rows
            .iter()
            .map(|row| row.iter().copied().map(Some).collect())
            .collect());
        for (explicit, text) in [(false, false), (false, true), (true, false), (true, true)] {
            let wrap = |sql: &str| {
                if explicit {
                    theirs.conn.execute_batch(sql).expect("stock's transaction");
                    ours.conn.execute_batch(sql).expect("our transaction");
                }
            };
            theirs.arm(change);
            ours.arm(change);
            wrap("BEGIN");
            let stocks = stock::answer(&theirs.conn, sql);
            let mine = if text {
                answer_to_text(&ours.conn, sql)
            } else {
                ours::answer(&ours.conn, sql)
            };
            wrap("COMMIT");
            // The peer's commit really fell into the statement, and the next
            // statement reads it.
            assert_eq!(theirs.peer_committed(), Some(true), "stock's peer: {sql}");
            assert_eq!(ours.peer_committed(), Some(true), "our peer: {sql}");
            commits += 1;
            assert_eq!(theirs.number("SELECT max(x) FROM t"), commits, "{sql}");
            assert_eq!(ours.number("SELECT max(x) FROM t"), commits, "{sql}");
            assert_eq!(stocks, expected, "stock: {sql}");
            if mine != expected {
                wrong.push(format!(
                    "explicit {explicit}, text {text}: {sql}\n  {mine:?}"
                ));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {commits}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// A write, the peer's write, and what the tables hold after both in either
/// order, after the write alone and after the peer's alone.
struct Write {
    sql: &'static str,
    peer: &'static str,
    holds: &'static str,
    both: &'static [i64],
    alone: i64,
    peers: i64,
}

const WRITES: &[Write] = &[
    Write {
        sql: "UPDATE t SET x = (SELECT peer(x) FROM t WHERE id = 1) + 1 WHERE id = 1",
        peer: "UPDATE t SET x = x + 10 WHERE id = 1",
        holds: "SELECT x FROM t WHERE id = 1",
        both: &[11],
        alone: 1,
        peers: 10,
    },
    Write {
        sql: "UPDATE t SET y = 1 WHERE x = (SELECT peer(max(x)) FROM t)",
        peer: "UPDATE t SET x = x + 1",
        holds: "SELECT sum(y) FROM t",
        both: &[2],
        alone: 2,
        peers: 0,
    },
    Write {
        sql: "DELETE FROM t WHERE x = (SELECT peer(max(x)) FROM t)",
        peer: "UPDATE t SET x = x + 1",
        holds: "SELECT count(*) FROM t",
        both: &[0],
        alone: 0,
        peers: 2,
    },
    // Both number their row after the largest one: two different numbers.
    Write {
        sql: "INSERT INTO log VALUES ((SELECT peer(coalesce(max(n), 0)) FROM log) + 1)",
        peer: "INSERT INTO log SELECT coalesce(max(n), 0) + 1 FROM log",
        holds: "SELECT coalesce(sum(n), 0) FROM log",
        both: &[3],
        alone: 1,
        peers: 1,
    },
    Write {
        sql: "INSERT INTO log SELECT (SELECT peer(coalesce(max(n), 0)) FROM log) + 1",
        peer: "INSERT INTO log SELECT coalesce(max(n), 0) + 1 FROM log",
        holds: "SELECT coalesce(sum(n), 0) FROM log",
        both: &[3],
        alone: 1,
        peers: 1,
    },
    // A peer that reads nothing may stand on either side of the write.
    Write {
        sql: "INSERT INTO log VALUES ((SELECT peer(coalesce(max(n), 0)) FROM log) + 1)",
        peer: "INSERT INTO log VALUES (40)",
        holds: "SELECT coalesce(sum(n), 0) FROM log",
        both: &[41, 81],
        alone: 1,
        peers: 40,
    },
    Write {
        sql: "INSERT INTO t(id, x) VALUES (2, (SELECT peer(max(x)) FROM t) + 1) \
              ON CONFLICT(id) DO UPDATE SET x = excluded.x",
        peer: "UPDATE t SET x = x + 10",
        holds: "SELECT x FROM t WHERE id = 2",
        both: &[11],
        alone: 1,
        peers: 10,
    },
];

/// Neither engine loses a write: what the tables hold is what the statements
/// that reported success leave one after the other. Stock holds its write
/// lock, so its peer is refused; ours lets both run and refuses, or repeats,
/// the one that read what the other changed.
#[test]
fn a_write_reads_its_subqueries_in_its_own_transaction() {
    let mut wrong = Vec::new();
    for write in WRITES {
        for returning in [false, true] {
            let sql = if returning {
                format!("{} RETURNING rowid", write.sql)
            } else {
                write.sql.to_owned()
            };
            let directory = tempfile::tempdir().expect("tempdir");
            let theirs = stock::Database::create(directory.path(), "WAL");
            let ours = ours::Database::create(directory.path(), "WAL");
            theirs.arm(write.peer);
            ours.arm(write.peer);
            let landed = [
                (
                    "stock",
                    stock::answer(&theirs.conn, &sql).is_ok(),
                    theirs.peer_committed().expect("stock's peer ran"),
                    theirs.number(write.holds),
                ),
                (
                    "ours",
                    ours::answer(&ours.conn, &sql).is_ok(),
                    ours.peer_committed().expect("our peer ran"),
                    ours.number(write.holds),
                ),
            ];
            for (engine, wrote, peer_wrote, holds) in landed {
                let right = match (wrote, peer_wrote) {
                    (true, true) => write.both.contains(&holds),
                    (true, false) => holds == write.alone,
                    (false, true) => holds == write.peers,
                    (false, false) => false,
                };
                if !right {
                    wrong.push(format!(
                        "{engine}: {sql}\n  beside {}\n  landed {wrote}, peer's {peer_wrote}, \
                         holds {holds}",
                        write.peer
                    ));
                }
            }
            // Once more with nobody beside it: the refusal was the peer's.
            assert!(ours::answer(&ours.conn, &sql).is_ok(), "alone: {sql}");
        }
    }
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
}

/// Without an application function a refused autocommit statement is run
/// again as a whole, its subquery included, until it lands.
#[test]
fn writers_that_read_a_subquery_lose_nothing_side_by_side() {
    const WRITERS: usize = 4;
    const TIMES: usize = 60;
    let directory = tempfile::tempdir().expect("tempdir");
    for (journal, sql, holds) in [
        (
            "WAL",
            "UPDATE t SET x = (SELECT x FROM t WHERE id = 1) + 1 WHERE id = 1",
            "SELECT x FROM t WHERE id = 1",
        ),
        (
            "WAL",
            "INSERT INTO log VALUES ((SELECT coalesce(max(n), 0) FROM log) + 1)",
            "SELECT count(DISTINCT n) FROM log",
        ),
        (
            "WAL",
            "INSERT INTO log SELECT (SELECT coalesce(max(n), 0) FROM log) + 1",
            "SELECT max(n) FROM log",
        ),
    ] {
        let place = tempfile::tempdir_in(directory.path()).expect("tempdir");
        let ours = ours::Database::create(place.path(), journal);
        let landed = ours::write_side_by_side(&place.path().join("ours.db"), WRITERS, TIMES, sql);
        assert_eq!(
            landed,
            i64::try_from(WRITERS * TIMES).expect("small"),
            "{sql}"
        );
        assert_eq!(ours.number(holds), landed, "{sql}");
        let theirs = stock::Database::create(place.path(), journal);
        let landed = stock::write_side_by_side(&place.path().join("stock.db"), WRITERS, TIMES, sql);
        assert_eq!(theirs.number(holds), landed, "stock: {sql}");
    }
}

/// A subquery that raises ends the transaction that was opened for it: the
/// connection reads what a peer commits next, the peer is not in its way, and
/// a schema change of its own succeeds.
#[test]
fn an_error_in_a_subquery_leaves_no_transaction_open() {
    const RAISES: &str = "(SELECT abs(0 * min(x) - 9223372036854775807 - 1) FROM t)";
    for journal in ["WAL", "DELETE"] {
        let directory = tempfile::tempdir().expect("tempdir");
        let theirs = stock::Database::create(directory.path(), journal);
        let ours = ours::Database::create(directory.path(), journal);
        let mut commits = 0;
        for sql in [
            format!("SELECT x FROM t WHERE x = {RAISES}"),
            format!("SELECT {RAISES}"),
            format!("UPDATE t SET x = {RAISES}"),
            format!("DELETE FROM t WHERE x = {RAISES}"),
            format!("INSERT INTO log VALUES ({RAISES})"),
        ] {
            assert!(stock::answer(&theirs.conn, &sql).is_err(), "stock: {sql}");
            assert!(ours::answer(&ours.conn, &sql).is_err(), "{sql}");
            assert!(ours.conn.is_autocommit(), "{journal}: {sql}");
            assert!(answer_to_text(&ours.conn, &sql).is_err(), "{sql}");
            assert!(ours.conn.is_autocommit(), "text: {journal}: {sql}");
            let change = "BEGIN IMMEDIATE; UPDATE t SET x = x + 1; COMMIT";
            assert!(theirs.elsewhere(change), "stock: {journal}: {sql}");
            assert!(ours.elsewhere(change), "{journal}: {sql}");
            commits += 1;
            assert_eq!(theirs.number("SELECT min(x) FROM t"), commits, "{sql}");
            assert_eq!(ours.number("SELECT min(x) FROM t"), commits, "{sql}");
            ours.conn
                .execute_batch(&format!("CREATE TABLE after_{commits}(a)"))
                .expect("a schema change after the error");
        }
        assert_eq!(ours.number("SELECT count(*) FROM log"), 0);
        assert_eq!(ours.number("SELECT count(*) FROM t"), 2);
    }
}
