//! bd-aturi: `ATTACH` took its name for a path whatever the connection's open
//! flags said, so `ATTACH 'file:b.db?mode=ro'` created and wrote a file called
//! `file:b.db?mode=ro`; and a memory database that connections share by name
//! (`file:NAME?mode=memory&cache=shared`, `file:/NAME?vfs=memdb`) was refused.
//!
//! Every statement runs on bundled SQLite 3.54.1 and on fsqlite, each in a
//! folder of its own, and both must give the pinned answer. Afterwards both
//! folders must hold the same files.
//!
//! Negative cases a naive fix fails:
//! - reading every name as a URI: without the URI flag the name is a path;
//! - giving `ATTACH` the access the main URI was narrowed to: a `mode=ro` main
//!   attaches writable files, a main opened with read-only flags does not;
//! - sharing every memory database, or one by the name of another;
//! - a shared database that outlives its last connection, or ends with the
//!   connection that made it.
//!
//! SQLite's shared cache locks tables, and gives every connection the access of
//! the first one. fsqlite does neither: a connection reads and writes beside
//! another that writes, and has the access it asked for. The steps where that
//! shows (`Differs`) pin both answers.

use fsqlite_core::connection::{Connection, ConnectionEnv, OpenAccess, OpenOptions};
use fsqlite_types::value::SqliteValue;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Barrier;

const URI: OpenOptions = OpenOptions {
    access: OpenAccess::ReadWriteCreate,
    uri: true,
    shared_cache: false,
    memory: false,
    no_follow: false,
};

fn stock_flags(options: OpenOptions) -> rusqlite::OpenFlags {
    use rusqlite::OpenFlags;
    let mut flags = match options.access {
        OpenAccess::ReadOnly => OpenFlags::SQLITE_OPEN_READ_ONLY,
        OpenAccess::ReadWrite => OpenFlags::SQLITE_OPEN_READ_WRITE,
        OpenAccess::ReadWriteCreate => {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        }
    };
    flags.set(OpenFlags::SQLITE_OPEN_URI, options.uri);
    flags.set(OpenFlags::SQLITE_OPEN_SHARED_CACHE, options.shared_cache);
    flags.set(OpenFlags::SQLITE_OPEN_MEMORY, options.memory);
    flags.set(OpenFlags::SQLITE_OPEN_NOFOLLOW, options.no_follow);
    flags
}

fn stock_open(name: &str, options: OpenOptions) -> rusqlite::Connection {
    rusqlite::Connection::open_with_flags(name, stock_flags(options))
        .unwrap_or_else(|error| panic!("stock opens {name}: {error}"))
}

async fn our_open(name: &str, options: OpenOptions) -> Connection {
    Connection::open_with_options_and_env(name, options, ConnectionEnv::default())
        .await
        .unwrap_or_else(|error| panic!("fsqlite opens {name}: {error}"))
}

fn failure(extended_code: i32, message: &str) -> String {
    format!("error {}: {message}", extended_code & 0xff)
}

fn rendered(rows: &[String]) -> String {
    if rows.is_empty() {
        "ok".to_owned()
    } else {
        rows.join("; ")
    }
}

/// `ok` for a statement without rows, its rows, or its error.
fn stock_answer(conn: &rusqlite::Connection, sql: &str) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut answer = Vec::new();
        while let Some(row) = rows.next()? {
            let mut cells = Vec::new();
            for column in 0..columns {
                cells.push(match row.get(column)? {
                    rusqlite::types::Value::Null => "NULL".to_owned(),
                    rusqlite::types::Value::Integer(value) => value.to_string(),
                    rusqlite::types::Value::Real(value) => value.to_string(),
                    rusqlite::types::Value::Text(value) => value,
                    rusqlite::types::Value::Blob(value) => format!("{value:?}"),
                });
            }
            answer.push(cells.join("|"));
        }
        Ok(answer)
    };
    match run() {
        Ok(rows) => rendered(&rows),
        Err(
            rusqlite::Error::SqliteFailure(error, Some(msg))
            | rusqlite::Error::SqlInputError { error, msg, .. },
        ) => failure(error.extended_code, &msg),
        Err(error) => panic!("{sql}: {error}"),
    }
}

async fn our_answer(conn: &Connection, sql: &str) -> String {
    our_answer_by(Route::Text, conn, sql).await
}

/// How a statement reaches fsqlite.
#[derive(Clone, Copy, Debug)]
enum Route {
    /// By its text.
    Text,
    /// Prepared, as every client of the C API does it. A write has its own way
    /// from there, with its own check of the access.
    Prepared,
    /// Prepared, on a connection whose writers take the write lock.
    PreparedSerialized,
}

async fn our_answer_by(route: Route, conn: &Connection, sql: &str) -> String {
    let rows = match route {
        Route::Text => conn.query(sql).await,
        Route::Prepared | Route::PreparedSerialized => match conn.prepare(sql).await {
            Ok(statement) if statement.is_dml() && statement.column_count() == 0 => {
                statement.execute().await.map(|_| Vec::new())
            }
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        },
    };
    match rows {
        Ok(rows) => {
            let rows: Vec<String> = rows
                .iter()
                .map(|row| {
                    let cells: Vec<String> = row
                        .values()
                        .iter()
                        .map(|value| match value {
                            SqliteValue::Null => "NULL".to_owned(),
                            SqliteValue::Integer(value) => value.to_string(),
                            SqliteValue::Float(value) => value.to_string(),
                            SqliteValue::Text(value) => value.to_string(),
                            SqliteValue::Blob(value) => format!("{value:?}"),
                        })
                        .collect();
                    cells.join("|")
                })
                .collect();
            rendered(&rows)
        }
        Err(error) => failure(error.extended_error_code(), &error.to_string()),
    }
}

/// A folder with `a.db` and `b.db`, each with a table `t` of one row.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let folder = tempfile::tempdir().expect("a folder").keep();
        let folder = folder.canonicalize().expect("its real path");
        for name in ["a.db", "b.db"] {
            rusqlite::Connection::open(folder.join(name))
                .and_then(|conn| conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1);"))
                .expect("a database made by SQLite");
        }
        Self(folder)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("a UTF-8 path")
    }

    fn fill(&self, text: &str) -> String {
        text.replace("{dir}", self.path())
    }

    fn hide(&self, text: &str) -> String {
        text.replace(self.path(), "{dir}")
    }

    /// The databases in the folder. What an engine keeps beside one is not.
    fn databases(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.0)
            .expect("the folder")
            .map(|entry| entry.expect("an entry").file_name().into_string().unwrap())
            .filter(|name| {
                !name.contains("-fsqlite-")
                    && ![
                        "-wal",
                        "-wal-cert",
                        "-shm",
                        "-journal",
                        ".fsqlite-migration-state",
                    ]
                    .iter()
                    .any(|suffix| name.ends_with(suffix))
            })
            .collect();
        names.sort();
        names
    }
}

struct Scenario {
    main: &'static str,
    options: OpenOptions,
    /// Statements with the answer of both engines.
    statements: &'static [(&'static str, &'static str)],
    /// The databases in the folder in the end.
    databases: &'static [&'static str],
}

const SCENARIOS: &[Scenario] = &[
    Scenario {
        main: "file:{dir}/a.db",
        options: URI,
        statements: &[
            ("ATTACH 'file:{dir}/b.db' AS b", "ok"),
            ("INSERT INTO b.t VALUES (2)", "ok"),
            ("ATTACH 'file:{dir}/b.db?mode=ro' AS r", "ok"),
            ("SELECT count(*) FROM r.t", "2"),
            (
                "INSERT INTO r.t VALUES (3)",
                "error 8: attempt to write a readonly database",
            ),
            (
                "ATTACH 'file:{dir}/none.db?mode=rw' AS n",
                "error 14: unable to open database: file:{dir}/none.db?mode=rw",
            ),
            (
                "ATTACH 'file:{dir}/none.db?mode=ro' AS n",
                "error 14: unable to open database: file:{dir}/none.db?mode=ro",
            ),
            (
                "ATTACH '{dir}/none/n.db' AS n",
                "error 14: unable to open database: {dir}/none/n.db",
            ),
            (
                "ATTACH 'file:{dir}' AS n",
                "error 14: unable to open database: file:{dir}",
            ),
            (
                "ATTACH 'file:{dir}/none.db?mode=zz' AS n",
                "error 1: no such access mode: zz",
            ),
            (
                "ATTACH 'file:{dir}/none.db?cache=zz' AS n",
                "error 1: no such cache mode: zz",
            ),
            (
                "ATTACH 'file:{dir}/none.db?vfs=zz' AS n",
                "error 1: no such vfs: zz",
            ),
            (
                "ATTACH 'file://host{dir}/none.db' AS n",
                "error 1: invalid uri authority: host",
            ),
            // A table in a database that isn't there is a missing table.
            ("INSERT INTO n.t VALUES (1)", "error 1: no such table: n.t"),
            (
                "INSERT INTO n.t SELECT a FROM t",
                "error 1: no such table: n.t",
            ),
            (
                "UPDATE n.t SET a = 1 WHERE a = 2",
                "error 1: no such table: n.t",
            ),
            ("DELETE FROM n.t WHERE a = 1", "error 1: no such table: n.t"),
            (
                "INSERT INTO t SELECT a FROM n.t",
                "error 1: no such table: n.t",
            ),
            ("CREATE TABLE n.x(a)", "error 1: unknown database n"),
            ("ATTACH 'file:m1?mode=memory' AS m", "ok"),
            ("CREATE TABLE m.x(a)", "ok"),
            ("ATTACH 'file:' AS e", "ok"),
            ("CREATE TABLE e.x(a)", "ok"),
            ("ATTACH 'file:{dir}/sp%20ace.db?cache=shared' AS sp", "ok"),
            ("CREATE TABLE sp.x(a)", "ok"),
            ("ATTACH '' AS q", "ok"),
            ("CREATE TABLE q.x(a)", "ok"),
            (
                "PRAGMA database_list",
                "0|main|{dir}/a.db; 2|b|{dir}/b.db; 3|r|{dir}/b.db; 4|m|; 5|e|; \
                 6|sp|{dir}/sp ace.db; 7|q|",
            ),
            ("DETACH r", "ok"),
            ("SELECT count(*) FROM b.t", "2"),
        ],
        databases: &["a.db", "b.db", "sp ace.db"],
    },
    // Without the flag, the name is a path. This one is relative, and its first
    // folder, `file:`, does not exist.
    Scenario {
        main: "{dir}/a.db",
        options: OpenOptions { uri: false, ..URI },
        statements: &[
            (
                "ATTACH 'file:{dir}/b.db' AS b",
                "error 14: unable to open database: file:{dir}/b.db",
            ),
            ("ATTACH '{dir}/c.db?mode=ro' AS c", "ok"),
            ("CREATE TABLE c.x(a)", "ok"),
            (
                "PRAGMA database_list",
                "0|main|{dir}/a.db; 2|c|{dir}/c.db?mode=ro",
            ),
        ],
        databases: &["a.db", "b.db", "c.db?mode=ro"],
    },
    // The URI of main narrows the access to main alone.
    Scenario {
        main: "file:{dir}/a.db?mode=ro",
        options: URI,
        statements: &[
            (
                "INSERT INTO t VALUES (9)",
                "error 8: attempt to write a readonly database",
            ),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("INSERT INTO b.t SELECT a + 1 FROM main.t", "ok"),
            ("UPDATE b.t SET a = a * 10", "ok"),
            ("SELECT a FROM b.t ORDER BY a", "10; 20"),
            ("ATTACH 'file:{dir}/new.db' AS nw", "ok"),
            ("CREATE TABLE nw.x(a)", "ok"),
            ("INSERT INTO nw.x VALUES (1)", "ok"),
            ("SELECT count(*) FROM nw.x", "1"),
            ("BEGIN", "ok"),
            ("DELETE FROM b.t", "ok"),
            ("ROLLBACK", "ok"),
            ("SELECT count(*) FROM b.t", "2"),
            ("BEGIN IMMEDIATE", "ok"),
            ("INSERT INTO b.t VALUES (30)", "ok"),
            ("SAVEPOINT s", "ok"),
            ("DELETE FROM b.t", "ok"),
            ("ROLLBACK TO s", "ok"),
            (
                "DELETE FROM main.t",
                "error 8: attempt to write a readonly database",
            ),
            ("COMMIT", "ok"),
            ("SELECT count(*) FROM b.t", "3"),
            ("BEGIN EXCLUSIVE", "ok"),
            ("ROLLBACK", "ok"),
            ("PRAGMA b.user_version = 5", "ok"),
            ("PRAGMA b.user_version", "5"),
            (
                "PRAGMA user_version = 6",
                "error 8: attempt to write a readonly database",
            ),
            ("PRAGMA user_version", "0"),
            (
                "PRAGMA application_id = 6",
                "error 8: attempt to write a readonly database",
            ),
            ("PRAGMA application_id", "0"),
            ("CREATE INDEX b.i ON t(a)", "ok"),
            ("ANALYZE b", "ok"),
            ("SELECT tbl, idx, stat FROM b.sqlite_stat1", "t|i|3 1"),
            ("REINDEX b.t", "ok"),
            ("ANALYZE", "error 8: attempt to write a readonly database"),
            (
                "ANALYZE main.t",
                "error 8: attempt to write a readonly database",
            ),
            ("ANALYZE nosuch", "error 1: no such table: nosuch"),
            (
                "REINDEX nosuch",
                "error 1: unable to identify the object to be reindexed",
            ),
            // Main has no index, so nothing is written there.
            ("REINDEX", "ok"),
            ("CREATE VIEW b.v AS SELECT a FROM t", "ok"),
            ("ALTER TABLE b.t ADD COLUMN c", "ok"),
            ("VACUUM b", "ok"),
            ("DROP VIEW b.v", "ok"),
            ("VACUUM", "error 8: attempt to write a readonly database"),
        ],
        databases: &["a.db", "b.db", "new.db"],
    },
    // TEMP is the connection's own, whatever the access to main.
    Scenario {
        main: "file:{dir}/a.db?mode=ro",
        options: URI,
        statements: &[
            ("CREATE TEMP TABLE x(a PRIMARY KEY, b)", "ok"),
            ("INSERT INTO x SELECT a, a FROM main.t", "ok"),
            ("INSERT INTO temp.x VALUES (2, 2), (3, 3)", "ok"),
            ("UPDATE x SET b = a * 10 WHERE a > 1", "ok"),
            ("DELETE FROM x WHERE a = 3", "ok"),
            (
                "INSERT INTO x VALUES (2, 9) ON CONFLICT(a) DO UPDATE SET b = 9",
                "ok",
            ),
            ("SELECT * FROM x ORDER BY a", "1|1; 2|9"),
            ("REINDEX x", "ok"),
            ("CREATE TEMP TABLE y AS SELECT a + 1 AS a FROM main.t", "ok"),
            ("SELECT x.b FROM x JOIN y USING (a)", "9"),
            ("CREATE INDEX temp.i ON y(a)", "ok"),
            ("CREATE TEMP VIEW v AS SELECT a FROM main.t", "ok"),
            ("SELECT * FROM v", "1"),
            ("BEGIN IMMEDIATE", "ok"),
            ("INSERT INTO y VALUES (8)", "ok"),
            ("ROLLBACK", "ok"),
            ("SELECT * FROM y", "2"),
            ("ALTER TABLE y ADD COLUMN z", "ok"),
            ("DROP TABLE y", "ok"),
            // A TEMP table of the same name hides main's from the bare name.
            ("CREATE TEMP TABLE t(a)", "ok"),
            ("INSERT INTO t VALUES (7)", "ok"),
            ("SELECT * FROM t", "7"),
            (
                "INSERT INTO main.t VALUES (7)",
                "error 8: attempt to write a readonly database",
            ),
            ("DROP TABLE t", "ok"),
            (
                "DROP TABLE t",
                "error 8: attempt to write a readonly database",
            ),
            (
                "CREATE TABLE z(a)",
                "error 8: attempt to write a readonly database",
            ),
            // A trigger on a TEMP table is refused where it writes main.
            (
                "CREATE TEMP TRIGGER r AFTER INSERT ON x BEGIN INSERT INTO t VALUES (new.a); END",
                "ok",
            ),
            (
                "INSERT INTO x VALUES (5, 5)",
                "error 8: attempt to write a readonly database",
            ),
            ("SELECT count(*) FROM x", "2"),
            ("SELECT * FROM main.t", "1"),
        ],
        databases: &["a.db", "b.db"],
    },
    Scenario {
        main: "file:{dir}/a.db?immutable=1",
        options: URI,
        statements: &[
            (
                "INSERT INTO t VALUES (9)",
                "error 8: attempt to write a readonly database",
            ),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("INSERT INTO b.t VALUES (4)", "ok"),
            ("SELECT count(*) FROM b.t", "2"),
            ("ATTACH '{dir}/new.db' AS nw", "ok"),
            ("CREATE TABLE nw.x(a)", "ok"),
        ],
        databases: &["a.db", "b.db", "new.db"],
    },
    // A connection that its flags put in memory makes no file for a name, and
    // opens none except where a URI has a mode of its own.
    Scenario {
        main: "{dir}/new.db",
        options: OpenOptions {
            memory: true,
            ..URI
        },
        statements: &[
            ("CREATE TABLE x(a)", "ok"),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("SELECT count(*) FROM b.sqlite_schema", "0"),
            ("ATTACH 'file:{dir}/b.db?mode=rw' AS f", "ok"),
            ("SELECT count(*) FROM f.t", "1"),
        ],
        databases: &["a.db", "b.db"],
    },
    // The flags limit every database of the connection.
    Scenario {
        main: "{dir}/a.db",
        options: OpenOptions {
            access: OpenAccess::ReadOnly,
            ..URI
        },
        statements: &[
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("SELECT count(*) FROM b.t", "1"),
            (
                "INSERT INTO b.t VALUES (4)",
                "error 8: attempt to write a readonly database",
            ),
            (
                "ATTACH 'file:{dir}/b.db?mode=rw' AS w",
                "error 1: access mode not allowed: rw",
            ),
            (
                "ATTACH '{dir}/new.db' AS n",
                "error 14: unable to open database: {dir}/new.db",
            ),
            ("ATTACH ':memory:' AS p", "ok"),
            (
                "CREATE TABLE p.x(a)",
                "error 8: attempt to write a readonly database",
            ),
            ("ATTACH 'file:w?mode=memory' AS w", "ok"),
            ("CREATE TABLE w.x(a)", "ok"),
        ],
        databases: &["a.db", "b.db"],
    },
    Scenario {
        main: ":memory:",
        options: OpenOptions {
            access: OpenAccess::ReadOnly,
            ..URI
        },
        statements: &[
            (
                "CREATE TABLE x(a)",
                "error 8: attempt to write a readonly database",
            ),
            ("BEGIN IMMEDIATE", "ok"),
            ("COMMIT", "ok"),
            ("SELECT count(*) FROM sqlite_schema", "0"),
            ("CREATE TEMP TABLE y(a)", "ok"),
            ("INSERT INTO y VALUES (1)", "ok"),
            ("INSERT INTO y SELECT a + 1 FROM y", "ok"),
            ("UPDATE y SET a = 7 WHERE a = 1", "ok"),
            ("BEGIN", "ok"),
            ("INSERT INTO temp.y VALUES (3)", "ok"),
            ("DELETE FROM y WHERE a = 7", "ok"),
            ("ROLLBACK", "ok"),
            ("DELETE FROM y WHERE a = 2", "ok"),
            ("SELECT * FROM y", "7"),
            (
                "CREATE TABLE x AS SELECT a FROM y",
                "error 8: attempt to write a readonly database",
            ),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            (
                "INSERT INTO b.t VALUES (4)",
                "error 8: attempt to write a readonly database",
            ),
            ("SELECT count(*) FROM b.t", "1"),
        ],
        databases: &["a.db", "b.db"],
    },
    Scenario {
        main: "{dir}/a.db",
        options: OpenOptions {
            access: OpenAccess::ReadWrite,
            ..URI
        },
        statements: &[
            (
                "ATTACH '{dir}/new.db' AS n",
                "error 14: unable to open database: {dir}/new.db",
            ),
            (
                "ATTACH 'file:{dir}/new.db?mode=rwc' AS n",
                "error 1: access mode not allowed: rwc",
            ),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("INSERT INTO b.t VALUES (4)", "ok"),
            ("SELECT count(*) FROM b.t", "2"),
        ],
        databases: &["a.db", "b.db"],
    },
    Scenario {
        main: "file:ignored?mode=memory&immutable=1",
        options: URI,
        statements: &[
            ("CREATE TABLE t(a)", "ok"),
            ("ATTACH 'file:{dir}/b.db' AS b", "ok"),
            ("INSERT INTO t SELECT a FROM b.t", "ok"),
            ("SELECT count(*) FROM main.t", "1"),
            ("PRAGMA database_list", "0|main|; 2|b|{dir}/b.db"),
        ],
        databases: &["a.db", "b.db"],
    },
    Scenario {
        main: "",
        options: OpenOptions { uri: false, ..URI },
        statements: &[
            ("CREATE TABLE t(a)", "ok"),
            ("INSERT INTO t VALUES (1)", "ok"),
            ("PRAGMA database_list", "0|main|"),
        ],
        databases: &["a.db", "b.db"],
    },
];

#[test]
fn attach_reads_a_name_as_the_connections_flags_say() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for scenario in SCENARIOS {
            // rusqlite builds its SQLite with SQLITE_USE_URI, which reads every
            // name as a URI whatever the flags say. The answers without the
            // flag were taken from SQLite 3.54.1 built without that option.
            if scenario.options.uri {
                let folder = Folder::new();
                let stock = stock_open(&folder.fill(scenario.main), scenario.options);
                for (sql, expected) in scenario.statements {
                    let answer = folder.hide(&stock_answer(&stock, &folder.fill(sql)));
                    assert_eq!(&answer, expected, "SQLite, {}: {sql}", scenario.main);
                }
                drop(stock);
                assert_eq!(folder.databases(), scenario.databases);
            }
            for route in [Route::Text, Route::Prepared, Route::PreparedSerialized] {
                let folder = Folder::new();
                let ours = our_open(&folder.fill(scenario.main), scenario.options).await;
                if matches!(route, Route::PreparedSerialized) {
                    ours.execute("PRAGMA fsqlite.concurrent_mode = OFF")
                        .await
                        .expect("serialized writes");
                }
                for (sql, expected) in scenario.statements {
                    let answer = our_answer_by(route, &ours, &folder.fill(sql)).await;
                    let answer = folder.hide(&answer);
                    if &answer != expected {
                        wrong.push(format!(
                            "{route:?}, {}: {sql}\n    expected {expected}\n    fsqlite  {answer}",
                            scenario.main
                        ));
                    }
                }
                ours.close().await.expect("close");
                if folder.databases() != scenario.databases {
                    wrong.push(format!(
                        "{route:?}, {}: databases {:?}",
                        scenario.main,
                        folder.databases()
                    ));
                }
            }
        }
        assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    });
}

/// `SQLITE_OPEN_NOFOLLOW` keeps out a file behind a symbolic link, one on the
/// way to it included, and holds for the connection's `ATTACH` too.
#[cfg(unix)]
#[test]
fn a_connection_that_follows_no_link_refuses_them_as_sqlite_does() {
    use std::os::unix::fs::symlink;

    let no_follow = OpenOptions {
        no_follow: true,
        ..URI
    };
    asupersync::test_utils::run_test(|| async {
        let folder = Folder::new();
        symlink(folder.0.join("a.db"), folder.0.join("link.db")).unwrap();
        symlink(&folder.0, folder.0.join("folder")).unwrap();

        for name in [
            "{dir}/link.db",
            "{dir}/folder/a.db",
            "file:{dir}/link.db",
            "{dir}/folder/missing.db",
        ] {
            let name = folder.fill(name);
            let stock = rusqlite::Connection::open_with_flags(&name, stock_flags(no_follow))
                .expect_err("SQLite refuses a link");
            let stock = stock.sqlite_error().map(|error| error.extended_code);
            let ours =
                Connection::open_with_options_and_env(&name, no_follow, ConnectionEnv::default())
                    .await
                    .err()
                    .map(|error| (error.extended_error_code(), error.to_string()));
            assert_eq!(stock, Some(1550), "{name}");
            let text = "unable to open database file".to_owned();
            assert_eq!(ours, Some((1550, text)), "{name}");
        }
        assert!(!folder.databases().contains(&"missing.db".to_owned()));

        let main = folder.fill("{dir}/a.db");
        let stock = stock_open(&main, no_follow);
        let ours = our_open(&main, no_follow).await;
        for (sql, expected) in [
            ("SELECT count(*) FROM t", "1"),
            (
                "ATTACH '{dir}/link.db' AS l",
                "error 14: unable to open database: {dir}/link.db",
            ),
            ("ATTACH '{dir}/b.db' AS b", "ok"),
            ("SELECT count(*) FROM b.t", "1"),
        ] {
            let sql = folder.fill(sql);
            let answer = folder.hide(&stock_answer(&stock, &sql));
            assert_eq!(answer, expected, "SQLite: {sql}");
            let answer = folder.hide(&our_answer(&ours, &sql).await);
            assert_eq!(answer, expected, "fsqlite: {sql}");
        }
        drop(stock);
        ours.close().await.expect("close");

        // Without the flag a link leads to its file.
        let ours = our_open(&folder.fill("{dir}/link.db"), URI).await;
        assert_eq!(our_answer(&ours, "SELECT count(*) FROM t").await, "1");
        ours.close().await.expect("close");
    });
}

/// A connection opened by a path alone reads its `ATTACH` names as paths too.
#[test]
fn a_connection_without_flags_attaches_by_path() {
    asupersync::test_utils::run_test(|| async {
        let folder = Folder::new();
        let conn = Connection::open(folder.fill("{dir}/a.db")).await.unwrap();
        assert_eq!(
            folder.hide(&our_answer(&conn, &folder.fill("ATTACH 'file:{dir}/b.db' AS b")).await),
            "error 14: unable to open database: file:{dir}/b.db"
        );
        assert_eq!(
            our_answer(&conn, &folder.fill("ATTACH '{dir}/b.db' AS b")).await,
            "ok"
        );
        assert_eq!(our_answer(&conn, "SELECT count(*) FROM b.t").await, "1");
        conn.close().await.unwrap();
    });
}

enum Step {
    Open(&'static str, &'static str),
    /// With `SQLITE_OPEN_SHAREDCACHE`.
    OpenSharing(&'static str, &'static str),
    /// Both engines give this answer.
    Run(&'static str, &'static str, &'static str),
    /// The answer of SQLite, then that of fsqlite.
    Differs(&'static str, &'static str, &'static str, &'static str),
    Close(&'static str),
}

use Step::{Close, Differs, Open, OpenSharing, Run};

const SHARED: &str = "file:bd_aturi_1?mode=memory&cache=shared";

const SHARED_MEMORY: &[Step] = &[
    Open("a", SHARED),
    Open("b", SHARED),
    Run("a", "CREATE TABLE t(a INTEGER PRIMARY KEY, b)", "ok"),
    Run("b", "SELECT count(*) FROM t", "0"),
    Run("b", "INSERT INTO t VALUES (1, 'x')", "ok"),
    Run("a", "SELECT * FROM t", "1|x"),
    Run("a", "CREATE TABLE u(a)", "ok"),
    Run("a", "BEGIN", "ok"),
    Run("a", "INSERT INTO t VALUES (2, 'y')", "ok"),
    // SQLite's shared cache locks tables. Here `b` has its snapshot, and
    // writes beside `a`.
    Differs(
        "b",
        "SELECT count(*) FROM t",
        "error 6: database table is locked: t",
        "1",
    ),
    Differs(
        "b",
        "INSERT INTO u VALUES (3)",
        "error 6: database table is locked",
        "ok",
    ),
    Run("a", "COMMIT", "ok"),
    Run("b", "SELECT count(*) FROM t", "2"),
    Run("b", "DELETE FROM u", "ok"),
    Run("b", "BEGIN", "ok"),
    Run("b", "UPDATE t SET b = 'gone'", "ok"),
    Run("b", "ROLLBACK", "ok"),
    Run("a", "SELECT * FROM t", "1|x; 2|y"),
    // It answers for a database in memory, and has no file to list.
    Run("a", "PRAGMA journal_mode", "memory"),
    Run("a", "PRAGMA journal_mode = wal", "memory"),
    Run("a", "PRAGMA journal_mode = delete", "memory"),
    Run("a", "PRAGMA wal_checkpoint", "0|-1|-1"),
    Run("a", "PRAGMA database_list", "0|main|"),
    Run("a", "PRAGMA integrity_check", "ok"),
    Run("a", "INSERT INTO t VALUES (3, 'z')", "ok"),
    Run("b", "SELECT count(*) FROM t", "3"),
    // Others by the same name are not it: a private one, a file's, memdb's.
    Open("p", "file:bd_aturi_1?mode=memory"),
    Run("p", "SELECT count(*) FROM sqlite_master", "0"),
    Close("p"),
    Open("p", "file:/bd_aturi_1?vfs=memdb"),
    Run("p", "SELECT count(*) FROM sqlite_master", "0"),
    Close("p"),
    Open("p", "file:bd_aturi_1?cache=shared&mode=memory&mode=memory"),
    Run("p", "SELECT count(*) FROM t", "3"),
    Close("p"),
    OpenSharing("p", "file:bd_aturi_1?mode=memory"),
    Run("p", "SELECT count(*) FROM t", "3"),
    Close("p"),
    OpenSharing("p", ":memory:"),
    Run("p", "SELECT count(*) FROM sqlite_master", "0"),
    Close("p"),
    // Attached, it is the same database, and stays while attached.
    Open("o", "file:bd_aturi_2?mode=memory&cache=shared"),
    Run("o", "SELECT count(*) FROM sqlite_master", "0"),
    Run(
        "o",
        "ATTACH 'file:bd_aturi_1?mode=memory&cache=shared' AS s",
        "ok",
    ),
    Run("o", "SELECT count(*) FROM s.t", "3"),
    Run("o", "INSERT INTO s.t VALUES (7, 'q')", "ok"),
    Run("o", "PRAGMA database_list", "0|main|; 2|s|"),
    Run("o", "PRAGMA s.journal_mode", "memory"),
    Run("a", "SELECT count(*) FROM t", "4"),
    Close("a"),
    Run("b", "SELECT count(*) FROM t", "4"),
    Close("b"),
    Run("o", "SELECT count(*) FROM s.t", "4"),
    Run("o", "DETACH s", "ok"),
    // Nobody has it any more.
    Open("a", SHARED),
    Run("a", "SELECT count(*) FROM sqlite_master", "0"),
    Close("a"),
    Close("o"),
    // The name of the private database can be shared as well.
    Open("a", "file::memory:?cache=shared"),
    Open("b", "file::memory:?cache=shared"),
    Run("a", "CREATE TABLE z(a)", "ok"),
    Run("b", "SELECT name FROM sqlite_master", "z"),
    // SQLite's `r` writes, since the shared cache was opened for writing.
    Open("r", "file::memory:?cache=shared&mode=ro"),
    Run("r", "SELECT count(*) FROM z", "0"),
    Differs(
        "r",
        "INSERT INTO z VALUES (1)",
        "ok",
        "error 8: attempt to write a readonly database",
    ),
    Close("r"),
    Close("a"),
    Close("b"),
    Open("a", "file:/bd_aturi_3?vfs=memdb"),
    Open("b", "file:/bd_aturi_3?vfs=memdb"),
    Run("a", "CREATE TABLE x(a)", "ok"),
    Run("a", "INSERT INTO x VALUES (5)", "ok"),
    Run("b", "SELECT * FROM x", "5"),
    Run("b", "PRAGMA database_list", "0|main|"),
    Run("b", "PRAGMA journal_mode = wal", "memory"),
    Open("r", "file:/bd_aturi_3?vfs=memdb&mode=ro"),
    Run("r", "SELECT * FROM x", "5"),
    Run(
        "r",
        "DELETE FROM x",
        "error 8: attempt to write a readonly database",
    ),
    Close("r"),
    Close("a"),
    Close("b"),
    // A name that does not look like a path is not shared there.
    Open("a", "file:bd_aturi_4?vfs=memdb"),
    Open("b", "file:bd_aturi_4?vfs=memdb"),
    Run("a", "CREATE TABLE x(a)", "ok"),
    Run("b", "SELECT count(*) FROM sqlite_master", "0"),
    Close("a"),
    Close("b"),
];

#[test]
fn connections_share_a_memory_database_by_its_name() {
    asupersync::test_utils::run_test(|| async {
        let mut stock = HashMap::new();
        let mut ours = HashMap::new();
        let mut wrong = Vec::new();
        for (number, step) in SHARED_MEMORY.iter().enumerate() {
            match step {
                Open(who, name) | OpenSharing(who, name) => {
                    let options = OpenOptions {
                        shared_cache: matches!(step, OpenSharing(..)),
                        ..URI
                    };
                    stock.insert(*who, stock_open(name, options));
                    ours.insert(*who, our_open(name, options).await);
                }
                Close(who) => {
                    drop(stock.remove(who));
                    let conn: Connection = ours.remove(who).expect("an open connection");
                    conn.close().await.expect("close");
                }
                Run(who, sql, expected) | Differs(who, sql, _, expected) => {
                    let answer = stock_answer(&stock[who], sql);
                    let sqlite = match step {
                        Differs(_, _, sqlite, _) => sqlite,
                        _ => expected,
                    };
                    assert_eq!(&answer, sqlite, "SQLite, step {number}, {who}: {sql}");
                    let answer = our_answer(&ours[who], sql).await;
                    if &answer != expected {
                        wrong.push(format!(
                            "step {number}, {who}: {sql}\n    expected {expected}\n    fsqlite  {answer}"
                        ));
                    }
                }
            }
        }
        assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    });
}

/// The path of a shared memory database is a URI that opens it.
#[test]
fn the_path_of_a_shared_memory_database_opens_it() {
    asupersync::test_utils::run_test(|| async {
        for name in [
            "file:bd_aturi_5%3F50%25?mode=memory&cache=shared",
            "file:/bd_aturi_5%23?vfs=memdb",
        ] {
            let first = our_open(name, URI).await;
            first.execute("CREATE TABLE here(x)").await.unwrap();
            let again = our_open(first.path(), URI).await;
            assert_eq!(again.path(), first.path());
            assert_eq!(
                our_answer(&again, "SELECT name FROM sqlite_master").await,
                "here"
            );
            again.close().await.unwrap();
            first.close().await.unwrap();
        }
    });
}

/// Eight threads open a database none of them has made yet, all at once, then
/// write it side by side, each a table of its own and all of them one more,
/// for long enough that its log is checkpointed on the way.
#[test]
fn many_threads_make_and_write_a_shared_memory_database() {
    const WRITERS: usize = 8;
    const ROWS: usize = 150;
    const NAME: &str = "file:bd_aturi_6?mode=memory&cache=shared";
    let barrier = Barrier::new(WRITERS + 1);
    std::thread::scope(|scope| {
        for writer in 0..WRITERS {
            let barrier = &barrier;
            scope.spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    barrier.wait();
                    let conn = our_open(NAME, URI).await;
                    barrier.wait();
                    if writer == 0 {
                        for table in 0..WRITERS {
                            let sql = format!("CREATE TABLE own{table}(a INTEGER PRIMARY KEY, b)");
                            conn.execute(&sql).await.expect("a table");
                        }
                        conn.execute("CREATE TABLE common(writer, row)")
                            .await
                            .expect("the common table");
                    }
                    barrier.wait();
                    for row in 0..ROWS {
                        let sql = format!(
                            "INSERT INTO own{writer}(b) VALUES (hex(zeroblob({})))",
                            1000 + row
                        );
                        conn.execute(&sql).await.expect("a row nobody contends for");
                        if row % 10 == 0 {
                            let sql = format!("INSERT INTO common VALUES ({writer}, {row})");
                            let mut tries = 0;
                            while let Err(error) = conn.execute(&sql).await {
                                tries += 1;
                                assert_eq!(error.extended_error_code() & 0xff, 5, "{error}");
                                assert!(tries < 1000, "{error}");
                            }
                        }
                    }
                    barrier.wait();
                    barrier.wait();
                    conn.close().await.expect("close");
                });
            });
        }
        asupersync::test_utils::run_test(|| async {
            // All open it, the tables are made, all write.
            for _ in 0..4 {
                barrier.wait();
            }
            let conn = our_open(NAME, URI).await;
            for writer in 0..WRITERS {
                let sql = format!("SELECT count(*), sum(length(b)) FROM own{writer}");
                let bytes = (0..ROWS).map(|row| 2 * (1000 + row)).sum::<usize>();
                assert_eq!(our_answer(&conn, &sql).await, format!("{ROWS}|{bytes}"));
            }
            assert_eq!(
                our_answer(&conn, "SELECT count(*), count(DISTINCT writer) FROM common").await,
                format!("{}|{WRITERS}", WRITERS * ROWS.div_ceil(10))
            );
            assert_eq!(our_answer(&conn, "PRAGMA integrity_check").await, "ok");
            barrier.wait();
            conn.close().await.expect("close");
        });
    });
}
