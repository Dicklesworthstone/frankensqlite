//! bd-uy4pm: SQLite lists the rows of `sqlite_schema` in the order in which
//! the objects were created, each under the rowid it was stored with. fsqlite
//! listed them grouped (each table with all its indexes, then the views, then
//! the triggers), numbered 1, 2, 3 …, and VACUUM stored that order.
//!
//! Every script runs on bundled SQLite 3.54.1 and on fsqlite: in memory, in a
//! file, and in a file that is opened again after each statement. After each
//! statement both must list the same rows, rowids and root pages included.
//! Then each engine reads the file the other one wrote.
//!
//! Negative cases a naive fix fails:
//! - numbering the rows that are left from 1: the rowid of a dropped object
//!   stays free, unless it was the highest, which the next object takes;
//! - storing a renamed table's autoindex again, under a new rowid;
//! - a VACUUM that keeps the stored order (it makes the indexes after all
//!   tables), or that keeps a `sqlite_sequence` nothing needs;
//! - a rolled-back CREATE that uses up a rowid.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use std::path::Path;

/// Asked without ORDER BY.
const ROWS: &str = "SELECT rowid, type, name, tbl_name, rootpage FROM sqlite_schema";
const ROWS_WITHOUT_ROOTS: &str = "SELECT rowid, type, name, tbl_name FROM sqlite_schema";
/// TEMP's root pages differ: fsqlite numbers them apart from every file's.
const TEMP_ROWS: &str = "SELECT rowid, type, name, tbl_name FROM sqlite_temp_schema";

struct Script {
    name: &'static str,
    /// Uses TEMP objects, which end with the connection.
    of_one_connection: bool,
    /// The statement that leaves several free pages. Which of them an object
    /// made later gets is each engine's own choice, so root pages are not
    /// compared from there on.
    leaves_free_pages: Option<&'static str>,
    statements: &'static [&'static str],
}

const SCRIPTS: &[Script] = &[
    Script {
        name: "tables, indexes, views and triggers",
        of_one_connection: false,
        leaves_free_pages: None,
        statements: &[
            "CREATE TABLE a(x)",
            "CREATE TRIGGER at AFTER INSERT ON a BEGIN SELECT 1; END",
            "CREATE TABLE b(y UNIQUE, z PRIMARY KEY)",
            "CREATE VIEW v AS SELECT 1",
            "CREATE INDEX ai ON a(x)",
            "CREATE TABLE c(k INTEGER PRIMARY KEY AUTOINCREMENT, w UNIQUE)",
            "CREATE TABLE d(k INTEGER PRIMARY KEY AUTOINCREMENT)",
            "CREATE INDEX bi ON b(y, z) WHERE y > 3",
            "CREATE TABLE wr(p TEXT PRIMARY KEY, q UNIQUE) WITHOUT ROWID",
            "CREATE TRIGGER a AFTER INSERT ON b BEGIN SELECT 2; END",
            "INSERT INTO c(w) VALUES ('one'), ('two')",
            // The highest rowid is free again, a lower one stays free.
            "DROP TRIGGER a",
            "CREATE VIEW v2 AS SELECT 2",
            "DROP TABLE d",
            "CREATE TABLE d2(k)",
            "DROP TABLE d2",
            "CREATE TABLE s AS SELECT 1 AS q",
            "SELECT rowid, name FROM sqlite_schema WHERE rowid = 4",
            "SELECT rowid, name FROM sqlite_schema WHERE rowid = 1",
            "SELECT name FROM sqlite_schema WHERE type = 'table'",
            "SELECT rowid, name FROM sqlite_schema ORDER BY rowid DESC",
            "SELECT max(rowid), count(*) FROM sqlite_schema",
            "SELECT name, sql FROM sqlite_schema WHERE type <> 'table'",
            // A rename keeps every row, autoindexes included.
            "ALTER TABLE b RENAME TO b9",
            "ALTER TABLE a RENAME COLUMN x TO x9",
            "ALTER TABLE a ADD COLUMN n",
            "VACUUM",
            "SELECT * FROM sqlite_sequence",
            "DROP TABLE a",
            "CREATE TABLE a2(m)",
            "CREATE TABLE e(k INTEGER PRIMARY KEY AUTOINCREMENT)",
            "DROP TABLE c",
            "VACUUM",
            // The last AUTOINCREMENT table goes, and its `sqlite_sequence`
            // with the next VACUUM.
            "DROP TABLE e",
            "SELECT count(*) FROM sqlite_sequence",
            "VACUUM",
            "SELECT count(*) FROM sqlite_sequence",
            "CREATE TABLE f(k INTEGER PRIMARY KEY AUTOINCREMENT)",
            "PRAGMA integrity_check",
        ],
    },
    Script {
        name: "transactions",
        of_one_connection: false,
        // Pages a rolled-back transaction had reserved stay in the file.
        leaves_free_pages: Some("ROLLBACK"),
        statements: &[
            "CREATE TABLE m(x)",
            "CREATE TABLE n(x UNIQUE)",
            "BEGIN",
            "CREATE TABLE gone(x)",
            "CREATE INDEX mi ON m(x)",
            "ALTER TABLE n RENAME TO n2",
            "ROLLBACK",
            "CREATE TRIGGER mt AFTER INSERT ON m BEGIN SELECT 1; END",
            "CREATE TABLE o(x)",
            "BEGIN",
            "SAVEPOINT s",
            "DROP TABLE m",
            "CREATE VIEW w AS SELECT 3",
            "ROLLBACK TO s",
            "CREATE VIEW w2 AS SELECT 4",
            "RELEASE s",
            "DROP TABLE o",
            "COMMIT",
            "CREATE TABLE p(x)",
            "PRAGMA integrity_check",
        ],
    },
    Script {
        name: "virtual tables",
        of_one_connection: false,
        leaves_free_pages: Some("DROP TABLE g"),
        statements: &[
            "CREATE TABLE a(x)",
            "CREATE VIRTUAL TABLE f USING fts5(t)",
            "CREATE INDEX ai ON a(x)",
            "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)",
            "CREATE TABLE z(x)",
            "CREATE TRIGGER zt AFTER INSERT ON z BEGIN SELECT 1; END",
            "INSERT INTO f VALUES ('hello world')",
            "INSERT INTO r VALUES (1, 2, 3)",
            "ALTER TABLE f RENAME TO g",
            "VACUUM",
            "SELECT * FROM g WHERE g MATCH 'hello'",
            "SELECT * FROM r",
            "CREATE TABLE y(x)",
            "DROP TABLE a",
            "CREATE VIRTUAL TABLE h USING fts5(t, content='', columnsize=0)",
            "VACUUM",
            "DROP TABLE g",
            "CREATE TABLE last(x)",
            "PRAGMA integrity_check",
        ],
    },
    Script {
        name: "auto_vacuum",
        of_one_connection: false,
        leaves_free_pages: None,
        statements: &[
            "PRAGMA auto_vacuum = FULL",
            "CREATE TABLE a(x)",
            "CREATE INDEX ai ON a(x)",
            "CREATE TABLE b(y UNIQUE)",
            "CREATE VIEW v AS SELECT 1",
            "CREATE TABLE c(k INTEGER PRIMARY KEY AUTOINCREMENT)",
            "CREATE INDEX bi ON b(y)",
            "VACUUM",
            "PRAGMA integrity_check",
        ],
    },
    Script {
        name: "temp objects",
        of_one_connection: true,
        leaves_free_pages: Some("ROLLBACK"),
        statements: &[
            "CREATE TABLE m(x)",
            "CREATE TEMP TABLE ta(x UNIQUE)",
            "CREATE TEMP TRIGGER tt AFTER INSERT ON ta BEGIN SELECT 1; END",
            "CREATE TEMP VIEW tv AS SELECT 1",
            "CREATE TEMP TABLE tb(k INTEGER PRIMARY KEY AUTOINCREMENT, y UNIQUE)",
            "CREATE INDEX temp.tai ON ta(x)",
            "CREATE TEMP TRIGGER mt AFTER INSERT ON main.m BEGIN SELECT 1; END",
            "CREATE TEMP TABLE tc AS SELECT 1 AS q",
            "SELECT rowid, type, name FROM temp.sqlite_master",
            "ALTER TABLE ta RENAME TO ta9",
            "DROP TABLE tc",
            "CREATE TEMP TABLE td(x PRIMARY KEY, y UNIQUE) WITHOUT ROWID",
            "DROP TRIGGER tt",
            "CREATE TEMP TRIGGER tt AFTER INSERT ON ta9 BEGIN SELECT 1; END",
            "BEGIN",
            "CREATE TEMP TABLE te(x)",
            "CREATE TABLE n(x)",
            "ROLLBACK",
            "CREATE TEMP TABLE tf(x)",
            "CREATE TABLE o(x)",
            "SAVEPOINT s",
            "DROP TABLE tb",
            "CREATE TEMP VIEW tw AS SELECT 3",
            "ROLLBACK TO s",
            "RELEASE s",
            "DROP TABLE m",
            "CREATE TEMP TABLE o(x)",
            "SELECT max(rowid), count(*) FROM sqlite_temp_schema",
        ],
    },
];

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
        Ok(rows) if rows.is_empty() => "ok".to_owned(),
        Ok(rows) => rows.join("\n"),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error: {message}"),
        Err(error) => panic!("{sql}: {error}"),
    }
}

async fn our_answer(conn: &Connection, sql: &str) -> String {
    match conn.query(sql).await {
        Ok(rows) if rows.is_empty() => "ok".to_owned(),
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values()
                    .iter()
                    .map(|value| match value {
                        SqliteValue::Null => "NULL".to_owned(),
                        SqliteValue::Integer(value) => value.to_string(),
                        SqliteValue::Float(value) => value.to_string(),
                        SqliteValue::Text(value) => value.to_string(),
                        SqliteValue::Blob(value) => format!("{value:?}"),
                    })
                    .collect::<Vec<_>>()
                    .join("|")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Err(error) => format!("error: {error}"),
    }
}

fn stock_open(name: &str) -> rusqlite::Connection {
    rusqlite::Connection::open(name).expect("stock opens the file")
}

async fn our_open(name: &str) -> Connection {
    Connection::open(name)
        .await
        .unwrap_or_else(|error| panic!("fsqlite opens {name}: {error}"))
}

/// Runs `script` on `stock_name` and `our_name`, and notes where the answers
/// or the schema rows after a statement differ. `reopen` opens both again
/// after each statement outside a transaction.
async fn run(
    script: &Script,
    mode: &str,
    (stock_name, our_name): (&str, &str),
    reopen: bool,
    wrong: &mut Vec<String>,
) {
    let mut stock = stock_open(stock_name);
    let mut ours = our_open(our_name).await;
    let mut in_transaction = false;
    let mut rows = ROWS;
    for statement in script.statements {
        in_transaction = match *statement {
            "BEGIN" => true,
            "COMMIT" | "ROLLBACK" => false,
            _ => in_transaction,
        };
        if script.leaves_free_pages == Some(*statement) {
            rows = ROWS_WITHOUT_ROOTS;
        }
        let mut same = true;
        for sql in [*statement, rows, TEMP_ROWS] {
            let expected = stock_answer(&stock, sql);
            let answer = our_answer(&ours, sql).await;
            if answer != expected {
                same = false;
                wrong.push(format!(
                    "[{}, {mode}] {statement}\n--- fsqlite, {sql}\n{answer}\n--- SQLite\n{expected}",
                    script.name
                ));
            }
        }
        if !same {
            // What follows would differ for the same reason.
            break;
        }
        if reopen && !in_transaction {
            drop(stock);
            ours.close().await.expect("close");
            stock = stock_open(stock_name);
            ours = our_open(our_name).await;
        }
    }
    ours.close().await.expect("close");
}

fn path(folder: &Path, name: &str) -> String {
    folder.join(name).to_str().expect("a UTF-8 path").to_owned()
}

#[test]
fn schema_rows_have_sqlites_order_and_rowids() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for script in SCRIPTS {
            let folder = tempfile::tempdir().expect("a folder");
            let (stock_name, our_name) = (
                path(folder.path(), "stock.db"),
                path(folder.path(), "ours.db"),
            );
            run(
                script,
                "memory",
                (":memory:", ":memory:"),
                false,
                &mut wrong,
            )
            .await;
            run(script, "file", (&stock_name, &our_name), false, &mut wrong).await;
            if !script.of_one_connection {
                let names = (
                    path(folder.path(), "stock2.db"),
                    path(folder.path(), "ours2.db"),
                );
                run(script, "reopened", (&names.0, &names.1), true, &mut wrong).await;
            }

            let on_stocks_file = our_open(&stock_name).await;
            let rows = if script.leaves_free_pages.is_some() {
                ROWS_WITHOUT_ROOTS
            } else {
                ROWS
            };
            for sql in [rows, "PRAGMA integrity_check"] {
                let expected = stock_answer(&stock_open(&stock_name), sql);
                for (reader, answer) in [
                    (
                        "fsqlite on SQLite's file",
                        our_answer(&on_stocks_file, sql).await,
                    ),
                    (
                        "SQLite on fsqlite's file",
                        stock_answer(&stock_open(&our_name), sql),
                    ),
                ] {
                    if answer != expected {
                        wrong.push(format!(
                            "[{}, {reader}] {sql}\n--- answers\n{answer}\n--- expected\n{expected}",
                            script.name
                        ));
                    }
                }
            }
            on_stocks_file.close().await.expect("close");
        }
        assert!(
            wrong.is_empty(),
            "{} answers differ from SQLite's:\n{}",
            wrong.len(),
            wrong.join("\n\n")
        );
    });
}

/// `VACUUM INTO` writes the order a VACUUM would, and leaves the source as it
/// was.
#[test]
fn vacuum_into_writes_sqlites_order() {
    const SCHEMA: [&str; 7] = [
        "CREATE TABLE a(x)",
        "CREATE TRIGGER at AFTER INSERT ON a BEGIN SELECT 1; END",
        "CREATE INDEX ai ON a(x)",
        "CREATE TABLE gone(x)",
        "CREATE TABLE c(k INTEGER PRIMARY KEY AUTOINCREMENT, w UNIQUE)",
        "DROP TABLE gone",
        "CREATE VIEW v AS SELECT 1",
    ];
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().expect("a folder");
        let stock = stock_open(":memory:");
        let ours = our_open(&path(folder.path(), "ours.db")).await;
        for sql in SCHEMA {
            assert_eq!(stock_answer(&stock, sql), "ok", "{sql}");
            assert_eq!(our_answer(&ours, sql).await, "ok", "{sql}");
        }
        let copies = [
            path(folder.path(), "stock_copy.db"),
            path(folder.path(), "our_copy.db"),
        ];
        let before = stock_answer(&stock, ROWS);
        assert_eq!(
            stock_answer(&stock, &format!("VACUUM INTO '{}'", copies[0])),
            "ok"
        );
        assert_eq!(
            our_answer(&ours, &format!("VACUUM INTO '{}'", copies[1])).await,
            "ok"
        );
        assert_eq!(our_answer(&ours, ROWS).await, before);
        ours.close().await.expect("close");

        let expected = stock_answer(&stock_open(&copies[0]), ROWS);
        assert_ne!(
            expected, before,
            "the copy has another order than the source"
        );
        let copy = stock_open(&copies[1]);
        assert_eq!(stock_answer(&copy, ROWS), expected);
        assert_eq!(stock_answer(&copy, "PRAGMA integrity_check"), "ok");
    });
}
