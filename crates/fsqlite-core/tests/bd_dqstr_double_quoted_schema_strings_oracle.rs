//! bd-dqstr: SQLite reads a bare `"name"` in schema text that names no column
//! as the string `'name'`, and stores the statement as written. fsqlite did so
//! while it ran the statement, and stored rewritten text, but not when it
//! loaded a file: one written by SQLite with such a string in an index could
//! not be opened at all, a generated column with one read NULL, and a CHECK
//! with one was not enforced.
//!
//! Every script runs on bundled SQLite 3.54.1 and on fsqlite, which must give
//! the same answers, stored texts included: in memory, in a file, and in a file
//! that is opened again before each statement. Then each engine reads the file
//! the other one wrote.
//!
//! Negative cases a naive fix fails:
//! - taking every `"name"` for a string, or `[name]`, `` `name` ``, `t."name"`;
//! - `"rowid"`, which is the rowid in a CHECK and in an index's WHERE, but a
//!   string as an index key and in a generated column;
//! - a string whose name a later ADD COLUMN takes: it is the column then;
//! - RENAME COLUMN and DROP COLUMN, which put every such string in the database
//!   in single quotes first, and fail beside an index with a constant key.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use std::path::Path;

struct Script {
    name: &'static str,
    /// Uses TEMP or attached databases, which end with the connection.
    of_one_connection: bool,
    statements: &'static [&'static str],
    /// What to ask of the finished file, by both engines. Changes nothing.
    checks: &'static [&'static str],
}

/// The stored texts of MAIN.
const TEXTS: &str = "SELECT type, name, tbl_name, sql FROM sqlite_schema";

const SCRIPTS: &[Script] = &[
    Script {
        name: "tables",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE t(x, y AS (x || \"gen\"), z DEFAULT \"d d\", CHECK (x <> \"bad\"))",
            "INSERT INTO t(x) VALUES (1), ('ok')",
            "INSERT INTO t(x) VALUES ('bad')",
            "SELECT * FROM t",
            "SELECT x FROM t WHERE y = '1gen'",
            // Names that are columns stay columns, in any case.
            "CREATE TABLE c(x, \"k\" AS (\"x\" + 1), CHECK (\"k\" < 10 AND \"X\" > 0))",
            "INSERT INTO c VALUES (1)",
            "INSERT INTO c VALUES (20)",
            "INSERT INTO c VALUES (-1)",
            "SELECT * FROM c",
            // The failed constraint is named by its text or its own name.
            "CREATE TABLE l(x, CHECK (\"no\" <> x), CONSTRAINT \"nm\" CHECK (\"off\" <> x))",
            "INSERT INTO l VALUES ('no')",
            "INSERT INTO l VALUES ('off')",
            "CREATE TABLE q(x CHECK (x IN (\"p\", \"q\"\"r\", 'z')))",
            "INSERT INTO q VALUES ('p'), ('q\"r'), ('z')",
            "INSERT INTO q VALUES ('x')",
            // The other quotes only ever name a column.
            "CREATE TABLE bad1(x, CHECK (nocol > 1))",
            "CREATE TABLE bad2(x, CHECK ([nocol] > 1))",
            "CREATE TABLE bad3(x, y AS (nocol))",
            "CREATE TABLE bad4(x, y AS (`nocol`))",
            "CREATE TABLE bad5(x, y AS (bad5.\"nocol\"))",
            "UPDATE t SET x = 'bad' WHERE x = 1",
            "UPDATE t SET x = 2 WHERE x = 1",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM t",
            "SELECT * FROM c",
            "SELECT * FROM q",
            "INSERT INTO t(x) VALUES ('bad')",
            "INSERT INTO c VALUES (20)",
            "INSERT INTO l VALUES ('no')",
            "INSERT INTO q VALUES ('x')",
        ],
    },
    Script {
        name: "the rowid",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE a(x, CHECK (\"rowid\" > 0))",
            "INSERT INTO a VALUES (1)",
            "INSERT INTO a(rowid, x) VALUES (-1, 2)",
            "CREATE TABLE g(x, y AS (\"rowid\" || x))",
            "INSERT INTO g VALUES (1)",
            "SELECT * FROM g",
            "CREATE TABLE w(x PRIMARY KEY, CHECK (\"rowid\" <> x)) WITHOUT ROWID",
            "INSERT INTO w VALUES (1)",
            "INSERT INTO w VALUES ('rowid')",
            "CREATE TABLE b(x, a)",
            "INSERT INTO b VALUES (1, 'p'), (2, 'q')",
            "CREATE INDEX b1 ON b(\"rowid\")",
            "CREATE INDEX b2 ON b(x) WHERE \"rowid\" > 1",
            "SELECT * FROM pragma_index_xinfo('b1')",
            "SELECT x FROM b INDEXED BY b2 WHERE rowid > 1",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT rowid, x FROM a",
            "SELECT * FROM g",
            "SELECT * FROM w",
            "SELECT x FROM b INDEXED BY b2 WHERE rowid > 1",
            "INSERT INTO a(rowid, x) VALUES (-1, 2)",
            "INSERT INTO w VALUES ('rowid')",
        ],
    },
    Script {
        name: "indexes",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE b(x, a)",
            "INSERT INTO b VALUES (1, 'p'), (2, 'part'), (3, 'part')",
            "CREATE INDEX i1 ON b(x) WHERE a = \"part\"",
            "CREATE INDEX i2 ON b(x || \"expr\")",
            "CREATE INDEX i3 ON b(\"nocol\")",
            "CREATE INDEX i4 ON b(\"nocol\" COLLATE NOCASE, \"a\" COLLATE NOCASE DESC)",
            "CREATE INDEX i5 ON b((\"nocol\"))",
            "CREATE INDEX i6 ON b(\"true\")",
            "CREATE INDEX i7 ON b(\"a\", x || \"z\")",
            "CREATE INDEX i8 ON b('a')",
            "CREATE UNIQUE INDEX i9 ON b(\"nocol\")",
            "CREATE INDEX n1 ON b('nocol')",
            "CREATE INDEX n2 ON b(nocol)",
            "CREATE INDEX n3 ON b(x) WHERE a = [nocol]",
            "CREATE INDEX n4 ON b(x) WHERE a = `nocol`",
            "CREATE INDEX n5 ON b(x) WHERE b.\"nocol\" = 1",
            "INSERT INTO b VALUES (4, 'part')",
            "DELETE FROM b WHERE x = 2",
            "UPDATE b SET a = 'p' WHERE x = 3",
            "SELECT * FROM pragma_index_xinfo('i1')",
            "SELECT * FROM pragma_index_xinfo('i4')",
            "SELECT x FROM b INDEXED BY i1 WHERE a = 'part'",
            "SELECT x FROM b INDEXED BY i2 WHERE x || 'expr' = '4expr'",
            "CREATE UNIQUE INDEX u1 ON b(a) WHERE a <> \"p\"",
            "INSERT INTO b VALUES (5, 'part')",
            "INSERT INTO b VALUES (6, 'p')",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM b",
            "SELECT x FROM b INDEXED BY i1 WHERE a = 'part'",
            "SELECT x FROM b INDEXED BY i2 WHERE x || 'expr' = '4expr'",
            "SELECT a FROM b INDEXED BY i7 WHERE a = 'p'",
            "INSERT INTO b VALUES (7, 'part')",
            "REINDEX",
        ],
    },
    Script {
        name: "a new column takes the name of a string",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE t(x, a, CHECK (x <> \"bad\"))",
            "CREATE INDEX i ON t(x) WHERE a = \"part\"",
            "CREATE TABLE u(p, q AS (p || \"uu\"))",
            "CREATE VIEW v AS SELECT x, \"vl\" FROM t",
            "INSERT INTO u VALUES (5)",
            "ALTER TABLE t RENAME TO t9",
            TEXTS,
            "ALTER TABLE t9 ADD COLUMN bad",
            "INSERT INTO t9(x, bad) VALUES (1, 2)",
            "INSERT INTO t9(x, bad) VALUES (2, 2)",
            "INSERT INTO t9(x) VALUES ('bad')",
            "SELECT * FROM t9",
            "ALTER TABLE t9 ADD COLUMN g AS (x || \"gg\") CHECK (g <> \"7gg\")",
            "INSERT INTO t9(x) VALUES (7)",
            "SELECT * FROM t9",
            "ALTER TABLE u ADD COLUMN uu DEFAULT 'new'",
            "SELECT * FROM u",
            "SELECT * FROM v",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM t9",
            "SELECT * FROM u",
            "SELECT * FROM v",
            "INSERT INTO t9(x, bad) VALUES (2, 2)",
            "INSERT INTO t9(x) VALUES (7)",
        ],
    },
    Script {
        name: "a new column an index then means",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE t(x, a)",
            "CREATE INDEX i ON t(x) WHERE a = \"part\"",
            "CREATE INDEX k ON t(\"nocol\")",
            "ALTER TABLE t ADD COLUMN part",
            "INSERT INTO t VALUES (1, 'part', 'z'), (2, 'z', 'z')",
            "SELECT x FROM t INDEXED BY i WHERE a = part",
            "ALTER TABLE t ADD COLUMN nocol",
            "INSERT INTO t VALUES (3, 'z', 'y', 'c')",
            "SELECT x FROM t INDEXED BY k WHERE nocol = 'c'",
            "SELECT * FROM pragma_index_xinfo('k')",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT x FROM t INDEXED BY i WHERE a = part",
            "SELECT x FROM t INDEXED BY k WHERE nocol = 'c'",
        ],
    },
    Script {
        name: "rename column",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE r(a, b, g AS (a || \"gen\"), dq DEFAULT \"dd\", CHECK (b <> \"bad\"), \
             CHECK (\"b\" <> 'it''s' AND a <> \"it's\"))",
            "CREATE INDEX ri ON r(a, b || \"x\") WHERE b <> \"part\" AND \"a\" > 0",
            "CREATE VIEW rv AS SELECT a, \"lit\" AS l FROM r WHERE b <> \"vv\"",
            "CREATE TABLE log(what, which)",
            "CREATE TRIGGER rt AFTER INSERT ON r WHEN new.b <> \"tt\" BEGIN \
             INSERT INTO log VALUES (\"body\", new.a); END",
            "CREATE TABLE other(z CHECK (z <> \"zz\"))",
            "INSERT INTO r(a, b) VALUES (1, 'ok'), (2, 'tt')",
            "ALTER TABLE r RENAME COLUMN a TO a2",
            TEXTS,
            "SELECT * FROM r",
            "SELECT * FROM rv",
            "INSERT INTO r(a2, b) VALUES (1, 'bad')",
            "INSERT INTO r(a2, b) VALUES (\"it's\", 'b')",
            "INSERT INTO r(a2, b) VALUES (3, 'more')",
            "INSERT INTO other VALUES ('zz')",
            "SELECT * FROM log",
            // The name of a string: it stays a string.
            "CREATE TABLE s(a, b, CHECK (b <> \"bad\"))",
            "INSERT INTO s VALUES (1, 'x')",
            "ALTER TABLE s RENAME COLUMN a TO bad",
            "INSERT INTO s VALUES ('q', 'q')",
            "INSERT INTO s VALUES ('q', 'bad')",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM r",
            "SELECT * FROM rv",
            "SELECT * FROM s",
            "INSERT INTO r(a2, b) VALUES (1, 'bad')",
            "INSERT INTO other VALUES ('zz')",
            "INSERT INTO s VALUES ('q', 'bad')",
        ],
    },
    Script {
        name: "drop column",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE t(x, a, z, y AS (x || \"yy\"), CHECK (x <> \"bad\"))",
            "CREATE INDEX i ON t(x) WHERE a = \"part\"",
            "CREATE TABLE u(p, q AS (p || \"uu\"))",
            "INSERT INTO t VALUES (1, 'part', 2)",
            "INSERT INTO u VALUES (1)",
            "ALTER TABLE t DROP COLUMN z",
            TEXTS,
            "SELECT * FROM t",
            "SELECT * FROM u",
            "INSERT INTO t VALUES ('bad', 1)",
            "SELECT x FROM t INDEXED BY i WHERE a = 'part'",
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM t",
            "SELECT * FROM u",
            "INSERT INTO t VALUES ('bad', 1)",
        ],
    },
    // An index key `'nocol'` would be a column, so there is no way to store
    // this one in single quotes. The failed ALTERs change nothing.
    Script {
        name: "constant keys block RENAME COLUMN and DROP COLUMN",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE k(a, b, c)",
            "CREATE TABLE r(a, b, CHECK (a <> \"bad\"))",
            "CREATE VIEW v AS SELECT a, \"lit\" FROM r",
            "INSERT INTO r VALUES (1, 2)",
            "CREATE INDEX ki ON k(\"nocol\")",
            "ALTER TABLE k RENAME COLUMN a TO a2",
            "ALTER TABLE r RENAME COLUMN a TO a2",
            "ALTER TABLE k DROP COLUMN c",
            "ALTER TABLE r DROP COLUMN b",
            // What fails before the strings are looked at.
            "ALTER TABLE r RENAME COLUMN nosuch TO a2",
            "ALTER TABLE r DROP COLUMN nosuch",
            TEXTS,
            "SELECT * FROM v",
            "INSERT INTO r VALUES ('bad', 1)",
            "ALTER TABLE k RENAME TO k2",
            "ALTER TABLE k2 ADD COLUMN nocol",
            TEXTS,
            "ALTER TABLE r RENAME COLUMN a TO a2",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &["SELECT * FROM r", "SELECT * FROM v"],
    },
    Script {
        name: "a failed ALTER leaves the strings alone",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE t(a, b, CHECK (a <> \"bad\"))",
            "CREATE TABLE u(p, q AS (p || \"uu\"))",
            "CREATE INDEX i ON t(b)",
            "ALTER TABLE t DROP COLUMN b",
            "ALTER TABLE t RENAME COLUMN a TO b",
            TEXTS,
            "BEGIN",
            "ALTER TABLE t RENAME COLUMN a TO a2",
            TEXTS,
            "ROLLBACK",
            TEXTS,
            "INSERT INTO t VALUES ('bad', 1)",
            "INSERT INTO u VALUES (1)",
            "SELECT * FROM u",
        ],
        checks: &["SELECT * FROM u", "INSERT INTO t VALUES ('bad', 1)"],
    },
    // The missing name is read from the error's text, where nothing may be cut
    // off it.
    Script {
        name: "strings of spaces, and empty ones",
        of_one_connection: false,
        statements: &[
            "CREATE TABLE s(c, d, CHECK (c <> \"\"), CHECK (d <> \" \"))",
            "INSERT INTO s VALUES ('ann', 'lee'), ('bob', 'ray')",
            "INSERT INTO s VALUES ('', 'x')",
            "INSERT INTO s VALUES ('x', \" \")",
            "CREATE INDEX i ON s(c || \" \") WHERE d <> \"\"",
            "CREATE TABLE log(m)",
            "INSERT INTO log SELECT c || \" \" || d FROM s",
            "CREATE TRIGGER tr AFTER UPDATE ON s BEGIN \
             INSERT INTO log SELECT new.c || \" \" || new.d; END",
            "UPDATE s SET c = c || \" \" || d",
            "SELECT * FROM s",
            "UPDATE s SET c = \" \" || c || \"\" WHERE c <> \"\"",
            "INSERT INTO log SELECT c || \" in table \" || d FROM s WHERE d <> \"\"",
            "INSERT INTO log SELECT c || \" in table s\" FROM s",
            "INSERT INTO log VALUES (\"  \") RETURNING m || \" \"",
            "SELECT * FROM log",
            "SELECT count(*) FROM s WHERE d = \"\" OR c = \" \"",
            "SELECT c || \" in table \" || \"\" FROM s ORDER BY 1",
            "SELECT value || \" \" || value FROM json_each('[1, 2]')",
            "DELETE FROM log WHERE m = \"  \"",
            "DELETE FROM log WHERE m = \"\"",
            "SELECT count(*) FROM log",
            // The other quotes only ever name a column, and so does a SET.
            "DELETE FROM log WHERE m = ``",
            "DELETE FROM log WHERE m = [ ]",
            "DELETE FROM log WHERE log.\" \" = 1",
            "UPDATE log SET \" \" = 1",
            // Where there is such a column, the name is the column's.
            "CREATE TABLE w(\" \", b)",
            "INSERT INTO w VALUES (1, 2)",
            "UPDATE w SET b = \" \" || \"  \"",
            "SELECT * FROM w",
            TEXTS,
            "PRAGMA integrity_check",
        ],
        checks: &[
            "SELECT * FROM s",
            "SELECT * FROM log",
            "SELECT c FROM s INDEXED BY i WHERE c || ' ' = ' ann lee ' AND d <> ''",
            "INSERT INTO s VALUES ('', 'x')",
        ],
    },
    Script {
        name: "TEMP",
        of_one_connection: true,
        statements: &[
            "CREATE TEMP TABLE d(x, y AS (x || \"tmp\"), CHECK (x <> \"no\"))",
            "INSERT INTO d VALUES (1)",
            "INSERT INTO d VALUES ('no')",
            "CREATE INDEX temp.di ON d(x || \"tt\") WHERE x <> \"ww\"",
            "SELECT * FROM d",
            "SELECT name, sql FROM sqlite_temp_schema ORDER BY name",
            // An ALTER in MAIN puts TEMP's strings in single quotes too.
            "CREATE TABLE m(a, CHECK (a <> \"mm\"))",
            "CREATE TEMP VIEW tv AS SELECT a, \"tl\" FROM m",
            "ALTER TABLE m RENAME COLUMN a TO a2",
            "SELECT name, sql FROM sqlite_temp_schema ORDER BY name",
            TEXTS,
            "INSERT INTO d VALUES ('no')",
            "INSERT INTO m VALUES (1)",
            "SELECT * FROM tv",
            // One in TEMP leaves MAIN's as they are.
            "CREATE TABLE m2(a, CHECK (a <> \"m2\"))",
            "CREATE TEMP TABLE e(x, CHECK (x <> \"ee\"))",
            "ALTER TABLE temp.e RENAME COLUMN x TO x2",
            "SELECT name, sql FROM sqlite_temp_schema ORDER BY name",
            TEXTS,
        ],
        checks: &["SELECT * FROM m", "INSERT INTO m2 VALUES ('m2')"],
    },
    Script {
        name: "attached",
        of_one_connection: true,
        statements: &[
            "CREATE TABLE t(x, CHECK (x <> \"main\"))",
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.t(x, y AS (x || \"ax\"), CHECK (x <> \"bad\"))",
            "CREATE INDEX aux.k ON t(x || \"ii\") WHERE y <> \"ww\"",
            "INSERT INTO aux.t VALUES (3)",
            "INSERT INTO aux.t VALUES ('bad')",
            "SELECT * FROM aux.t",
            "SELECT name, sql FROM aux.sqlite_schema ORDER BY name",
            "ALTER TABLE aux.t ADD COLUMN w AS (x || \"ww\")",
            "SELECT * FROM aux.t",
            "ALTER TABLE aux.t RENAME COLUMN x TO x2",
            "SELECT name, sql FROM aux.sqlite_schema ORDER BY name",
            TEXTS,
        ],
        checks: &["INSERT INTO t VALUES ('main')"],
    },
];

fn failure(extended_code: i32, message: &str) -> String {
    format!("error {}: {message}", extended_code & 0xff)
}

fn rendered(rows: &[String]) -> String {
    if rows.is_empty() {
        "ok".to_owned()
    } else {
        rows.join("\n")
    }
}

/// Both answers must be the same. Where SQLite's integrity check has findings
/// (an index holds what a string meant before a column took its name), ours must
/// have some too, whose wording is not compared: it stops at the first index
/// entry that does not match, where SQLite lists the rows (bd-intmm).
fn agree(sql: &str, answer: &str, expected: &str) -> bool {
    let has_findings = |text: &str| text.starts_with('\'') && text != "'ok'";
    answer == expected
        || (sql == "PRAGMA integrity_check" && has_findings(answer) && has_findings(expected))
}

fn stock_cell(value: rusqlite::types::Value) -> String {
    use rusqlite::types::Value;
    match value {
        Value::Null => "NULL".to_owned(),
        Value::Integer(value) => value.to_string(),
        Value::Real(value) => value.to_string(),
        Value::Text(value) => format!("'{value}'"),
        Value::Blob(value) => format!("{value:?}"),
    }
}

fn our_row(row: &Row) -> String {
    let cells: Vec<String> = row
        .values()
        .iter()
        .map(|value| match value {
            SqliteValue::Null => "NULL".to_owned(),
            SqliteValue::Integer(value) => value.to_string(),
            SqliteValue::Float(value) => value.to_string(),
            SqliteValue::Text(value) => format!("'{value}'"),
            SqliteValue::Blob(value) => format!("{value:?}"),
        })
        .collect();
    cells.join("|")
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
                cells.push(stock_cell(row.get(column)?));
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
    match conn.query(sql).await {
        Ok(rows) => {
            let rows: Vec<String> = rows.iter().map(our_row).collect();
            rendered(&rows)
        }
        Err(error) => failure(error.extended_error_code(), &error.to_string()),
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

/// Runs the statements of `script` on `stock_name` and `our_name`, and notes
/// where the answers differ. `reopen` opens both again before each statement.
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
    for sql in script.statements {
        in_transaction = match *sql {
            "BEGIN" => true,
            "ROLLBACK" => false,
            _ => in_transaction,
        };
        let expected = stock_answer(&stock, sql);
        let answer = our_answer(&ours, sql).await;
        if !agree(sql, &answer, &expected) {
            wrong.push(format!(
                "[{}, {mode}] {sql}\n--- fsqlite\n{answer}\n--- SQLite\n{expected}",
                script.name
            ));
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
fn double_quoted_strings_in_schema_text_read_as_in_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for script in SCRIPTS {
            let folder = tempfile::tempdir().expect("a folder");
            let (stock_name, our_name) = (
                path(folder.path(), "stock.db"),
                path(folder.path(), "ours.db"),
            );
            run(script, "memory", (":memory:", ":memory:"), false, &mut wrong).await;
            run(script, "file", (&stock_name, &our_name), false, &mut wrong).await;
            if !script.of_one_connection {
                let names = (
                    path(folder.path(), "stock2.db"),
                    path(folder.path(), "ours2.db"),
                );
                run(script, "reopened", (&names.0, &names.1), true, &mut wrong).await;
            }

            // Each engine asks the file the other one wrote.
            let expected: Vec<String> = {
                let stock = stock_open(&stock_name);
                [TEXTS, "PRAGMA integrity_check"]
                    .iter()
                    .chain(script.checks)
                    .map(|sql| stock_answer(&stock, sql))
                    .collect()
            };
            let on_stocks_file = our_open(&stock_name).await;
            let mut answers = Vec::new();
            for sql in [TEXTS, "PRAGMA integrity_check"].iter().chain(script.checks) {
                answers.push(our_answer(&on_stocks_file, sql).await);
            }
            on_stocks_file.close().await.expect("close");
            let on_our_file = stock_open(&our_name);
            for (index, sql) in [TEXTS, "PRAGMA integrity_check"]
                .iter()
                .chain(script.checks)
                .enumerate()
            {
                for (reader, answer) in [
                    ("fsqlite on SQLite's file", answers[index].clone()),
                    ("SQLite on fsqlite's file", stock_answer(&on_our_file, sql)),
                ] {
                    if !agree(sql, &answer, &expected[index]) {
                        wrong.push(format!(
                            "[{}, {reader}] {sql}\n--- answers\n{answer}\n--- expected\n{}",
                            script.name, expected[index]
                        ));
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} answers differ from SQLite's:\n{}",
            wrong.len(),
            wrong.join("\n\n")
        );
    });
}

/// `PRAGMA fsqlite.dqs = OFF` (stock's `SQLITE_DBCONFIG_DQS_DDL`) refuses the
/// strings in new statements. What is stored already keeps its meaning.
#[test]
fn stored_strings_keep_their_meaning_without_dqs() {
    use rusqlite::config::DbConfig;
    asupersync::test_utils::run_test(|| async {
        let folder = tempfile::tempdir().expect("a folder");
        let name = path(folder.path(), "stock.db");
        {
            let stock = stock_open(&name);
            stock
                .execute_batch(
                    "CREATE TABLE t(x, y AS (x || \"gen\"), CHECK (x <> \"bad\")); \
                     CREATE INDEX i ON t(x) WHERE x <> \"part\"; \
                     INSERT INTO t VALUES (1), ('part');",
                )
                .expect("the schema");
        }
        let stock = stock_open(&name);
        stock
            .set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DDL, false)
            .expect("DQS off");
        let mut expected = Vec::new();
        let statements = [
            "SELECT * FROM t",
            "INSERT INTO t VALUES ('bad')",
            "SELECT x FROM t INDEXED BY i WHERE x <> 'part'",
            "CREATE TABLE u(x, CHECK (x <> \"new\"))",
            "CREATE TABLE u(x, y AS (x || \"new\"))",
            "CREATE INDEX j ON t(x) WHERE x <> \"new\"",
            "CREATE INDEX j ON t(\"new\")",
            "CREATE INDEX j ON t(\"x\") WHERE \"x\" > 0",
            "PRAGMA integrity_check",
        ];
        for sql in statements {
            expected.push(stock_answer(&stock, sql));
        }
        stock.execute_batch("DROP INDEX j").expect("drop");
        drop(stock);
        let ours = our_open(&name).await;
        // This pragma answers with the value now in force.
        assert_eq!(our_answer(&ours, "PRAGMA fsqlite.dqs = OFF").await, "0");
        for (sql, expected) in statements.iter().zip(&expected) {
            assert_eq!(&our_answer(&ours, sql).await, expected, "{sql}");
        }
        ours.close().await.expect("close");
    });
}

/// SQLite has a setting for the strings of queries and changes
/// (`SQLITE_DBCONFIG_DQS_DML`) and one for those of new tables and indexes
/// (`SQLITE_DBCONFIG_DQS_DDL`). Views and triggers go by the first, each time
/// they are used; what is stored, `DEFAULT` and ADD COLUMN go by neither.
#[test]
fn each_setting_for_strings_is_sqlites() {
    use fsqlite_core::connection::DoubleQuotedStrings;
    use rusqlite::config::DbConfig;
    let schema = [
        "CREATE TABLE t(x, y)",
        "INSERT INTO t VALUES (1, 2)",
        "CREATE TABLE old(x CHECK (x <> \"bad\"), y AS (x || \"tail\"))",
        "CREATE INDEX oldi ON t(x) WHERE x <> \"bad\"",
        "CREATE VIEW oldv AS SELECT \"text\" AS s FROM t",
        "CREATE TRIGGER oldt AFTER INSERT ON old BEGIN UPDATE t SET y = \"fired\"; END",
        "CREATE TABLE guarded(x)",
        "CREATE TRIGGER oldg AFTER INSERT ON guarded WHEN NEW.x = \"never\" BEGIN SELECT 1; END",
    ];
    let statements = [
        "SELECT \"nope\" FROM t",
        "SELECT nope FROM t",
        "SELECT t.\"nope\" FROM t",
        "SELECT \"x\" FROM t",
        "SELECT x FROM t WHERE y = \"nope\"",
        "INSERT INTO t VALUES (\"nope\", 1)",
        "UPDATE t SET x = \"nope\" WHERE x = 5",
        "DELETE FROM t WHERE x = \"nope\"",
        "CREATE TABLE a(x CHECK (x <> \"new\"))",
        "CREATE TABLE b(x, y AS (x || \"new\"))",
        "CREATE TABLE c(x DEFAULT \"word\")",
        "INSERT INTO c DEFAULT VALUES",
        "SELECT * FROM c",
        "CREATE INDEX i1 ON t(x) WHERE x <> \"new\"",
        "CREATE INDEX i2 ON t(x || \"new\")",
        "CREATE INDEX i3 ON t(\"new\")",
        "CREATE INDEX i4 ON t(\"y\")",
        "ALTER TABLE t ADD COLUMN d DEFAULT \"late\"",
        "ALTER TABLE t ADD COLUMN e CHECK (e <> \"bad\")",
        "ALTER TABLE t ADD COLUMN f AS (x || \"bad\")",
        "INSERT INTO t(x, e) VALUES (6, 'bad')",
        "SELECT * FROM t",
        "CREATE VIEW v AS SELECT \"nope\" AS s FROM t",
        "SELECT * FROM v",
        "SELECT * FROM oldv",
        "CREATE TABLE copy AS SELECT \"nope\" AS s",
        "SELECT * FROM copy",
        "CREATE TRIGGER r AFTER INSERT ON a BEGIN SELECT \"nope\"; END",
        "INSERT INTO a VALUES (1)",
        "INSERT INTO old(x) VALUES (3)",
        "SELECT * FROM old",
        "INSERT INTO old(x) VALUES ('bad')",
        "INSERT INTO guarded VALUES (1)",
        "SELECT x, y FROM t",
        "PRAGMA writable_schema = ON",
        "CREATE TABLE w(x CHECK (x <> \"new\"))",
        "CREATE INDEX i5 ON t(x) WHERE x <> \"newer\"",
        "SELECT type, name, sql FROM sqlite_schema",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for (in_statements, in_definitions) in
            [(true, true), (true, false), (false, true), (false, false)]
        {
            let stock = stock_open(":memory:");
            let ours = our_open(":memory:").await;
            for sql in schema {
                assert_eq!(our_answer(&ours, sql).await, stock_answer(&stock, sql), "{sql}");
            }
            for (setting, wanted) in [
                (DbConfig::SQLITE_DBCONFIG_DQS_DML, in_statements),
                (DbConfig::SQLITE_DBCONFIG_DQS_DDL, in_definitions),
            ] {
                stock.set_db_config(setting, wanted).expect("a setting");
            }
            let allowed = DoubleQuotedStrings {
                statements: in_statements,
                definitions: in_definitions,
            };
            ours.set_double_quoted_strings(allowed);
            assert_eq!(ours.double_quoted_strings(), allowed);
            for sql in statements {
                let expected = stock_answer(&stock, sql);
                let answer = our_answer(&ours, sql).await;
                if answer != expected {
                    wrong.push(format!(
                        "[{allowed:?}] {sql}\n--- fsqlite\n{answer}\n--- SQLite\n{expected}"
                    ));
                }
            }
            ours.close().await.expect("close");
        }
        assert!(
            wrong.is_empty(),
            "{} answers differ:\n\n{}",
            wrong.len(),
            wrong.join("\n\n")
        );
    });
}

/// The tables of the statements below: ordinary ones, a view with triggers, a
/// TEMP table, a full-text table and an attached database.
const PREPARED_SCHEMA: &[&str] = &[
    "ATTACH ':memory:' AS side",
    "CREATE TABLE t(a INTEGER PRIMARY KEY, b, c)",
    "CREATE TABLE s(a, c)",
    "CREATE TABLE named(a, \"word\")",
    "CREATE TABLE log(m)",
    "CREATE VIEW v AS SELECT a, b FROM t",
    "CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN INSERT INTO log VALUES (new.b || old.a); END",
    "CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN INSERT INTO log VALUES (new.b); END",
    "CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN INSERT INTO log VALUES (old.b); END",
    "CREATE TEMP TABLE tmp(a, b)",
    "CREATE VIRTUAL TABLE f USING fts5(x)",
    "CREATE TABLE side.u(a, b)",
    "INSERT INTO t VALUES (1, 'x', 0), (2, 'text', 0), (3, 'y', 0)",
    "INSERT INTO s VALUES (1, 'c1')",
    "INSERT INTO side.u VALUES (1, 'x'), (2, 'text')",
    "INSERT INTO f VALUES ('hello')",
];

/// Statements to prepare and to run twice, each with a string in double quotes
/// or, as the negative case, with a name that must stay unknown.
const PREPARED_STATEMENTS: &[&str] = &[
    // Without a table.
    "SELECT 1 WHERE \"text\" = 'text'",
    "SELECT 1 AS k WHERE k = 1 AND \"text\" = 'text'",
    "SELECT max(\"text\")",
    "SELECT max([text])",
    "SELECT max(text)",
    "SELECT max(1) FILTER (WHERE \"text\" = 'text')",
    "SELECT group_concat(\"text\", \"sep\")",
    "INSERT INTO t SELECT 10, \"text\", 0",
    "INSERT INTO t SELECT 11, max(\"text\"), 0",
    "INSERT INTO t SELECT 12, max(nosuch), 0",
    "INSERT INTO t SELECT NULL, \"text\", 0 RETURNING b, \"again\"",
    // From tables.
    "INSERT INTO t SELECT NULL, \"text\", 0 FROM s",
    "INSERT INTO t SELECT NULL, nosuch, 0 FROM s",
    "INSERT INTO named(a, \"word\") SELECT a, \"word\" FROM s",
    "WITH q AS (SELECT 21 AS x) INSERT INTO t SELECT NULL, \"text\", x FROM q",
    "INSERT INTO t SELECT 1, \"one\", 0 WHERE 1 ON CONFLICT(a) DO UPDATE SET b = \"up\"",
    "INSERT INTO t SELECT a, \"one\", 0 FROM s WHERE 1 ON CONFLICT(a) DO UPDATE SET b = \"up\" || excluded.b",
    "UPDATE t SET b = \"new\" WHERE a IN (SELECT a FROM s)",
    "UPDATE t SET b = nosuch WHERE a IN (SELECT a FROM s)",
    "UPDATE t SET b = 'k' WHERE a IN (SELECT a FROM s) AND c = nosuch",
    "UPDATE t SET (b, c) = (\"row\", 6) WHERE a IN (SELECT 3)",
    "UPDATE t SET b = \"a\" WHERE \"a\" IN (SELECT 2)",
    "WITH q AS (SELECT 2 AS x) UPDATE t SET b = \"cte\" WHERE a IN (SELECT x FROM q)",
    "DELETE FROM t WHERE a IN (SELECT 11) AND b = \"text\"",
    "DELETE FROM t WHERE a IN (SELECT 10) AND nosuch = 1",
    // A TEMP table.
    "INSERT INTO tmp SELECT a, \"text\" FROM s",
    "UPDATE tmp SET b = \"tmp\" WHERE a IN (SELECT a FROM s)",
    "UPDATE tmp SET b = nosuch WHERE a IN (SELECT a FROM s)",
    "UPDATE tmp SET a = a WHERE a IN (SELECT a FROM s) \
     RETURNING \"b\", \"c\", \"it's\", \"A\" || \"c\", \"c\" AS k",
    // A view.
    "UPDATE v SET b = \"text\" WHERE b = \"new\"",
    "UPDATE v SET b = nosuch WHERE a = 1",
    "UPDATE v SET b = \"text\" WHERE a = 1 RETURNING \"B\", \"c\"",
    "INSERT INTO v SELECT a, \"text\" FROM s",
    "DELETE FROM v WHERE b = \"cte\"",
    "DELETE FROM v WHERE nosuch = 1",
    // An attached database.
    "SELECT a, \"lit\" FROM side.u WHERE b = \"text\"",
    "SELECT a, \"lit\" FROM side.u WHERE nosuch = \"text\"",
    "SELECT max(\"lit\") FROM side.u",
    "SELECT side.u.a, \"lit\", \"b\" FROM side.u",
    "SELECT name, \"lit\" FROM side.sqlite_schema",
    "SELECT t.a, \"lit\" FROM t JOIN side.u ON t.a = u.a WHERE u.b = \"text\"",
    "INSERT INTO side.u SELECT a + 2, \"text\" FROM s",
    "UPDATE side.u SET b = \"side\" WHERE a IN (SELECT a FROM s) AND b = \"x\"",
    "UPDATE side.u SET b = nosuch WHERE a = 1",
    "UPDATE side.u SET a = a WHERE a = 1 RETURNING \"b\", \"c\", \"rowid\"",
    "UPDATE u SET a = a WHERE a = 1 RETURNING \"b\", \"c\", nosuch",
    "INSERT INTO u SELECT 9, \"nine\" RETURNING \"c\", \"a\", \"d\" || \"b\"",
    "DELETE FROM side.u WHERE b = \"text\" AND a = 3",
    // A full-text table.
    "SELECT x, \"lit\" FROM f WHERE f MATCH \"hello\"",
    "SELECT x FROM f WHERE nosuch = 1",
    // Its hidden column `rank` is a column.
    "SELECT x, \"rank\", \"lit\" FROM f WHERE x = 'none'",
    "INSERT INTO f SELECT c || \" more\" FROM s",
    "INSERT INTO f(f) VALUES (\"integrity-check\")",
    "UPDATE f SET x = \"changed\" WHERE rowid = 1",
    "UPDATE f SET x = nosuch WHERE rowid = 1",
    "DELETE FROM f WHERE f MATCH \"more\"",
    // What all this left.
    "SELECT * FROM t ORDER BY a",
    "SELECT * FROM named",
    "SELECT * FROM log",
    "SELECT * FROM tmp",
    "SELECT * FROM side.u ORDER BY rowid",
    "SELECT rowid, x FROM f",
];

/// The statements above with two strings of which SQLite reports the first and
/// this engine the other one when names in double quotes are no strings
/// (bd-smlsq). Both refuse them.
const REPORTS_THE_OTHER_NAME: [(&str, &str, &str); 3] = [
    (
        "INSERT INTO t SELECT a, \"one\", 0 FROM s WHERE 1 ON CONFLICT(a) DO UPDATE SET b = \"up\" || excluded.b",
        "up",
        "one",
    ),
    (
        "SELECT t.a, \"lit\" FROM t JOIN side.u ON t.a = u.a WHERE u.b = \"text\"",
        "text",
        "lit",
    ),
    (
        "SELECT x, \"lit\" FROM f WHERE f MATCH \"hello\"",
        "hello",
        "lit",
    ),
];

/// What `sql` answers when it is prepared once and run twice, with the names of
/// its columns.
fn stock_prepared_answer(conn: &rusqlite::Connection, sql: &str) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let names: Vec<String> = statement.column_names().map(str::to_owned).collect();
        let mut answer = vec![names.join("|")];
        for _ in 0..2 {
            let mut rows = statement.query([])?;
            answer.push("--".to_owned());
            while let Some(row) = rows.next()? {
                let mut cells = Vec::new();
                for column in 0..names.len() {
                    cells.push(stock_cell(row.get(column)?));
                }
                answer.push(cells.join("|"));
            }
        }
        Ok(answer)
    };
    match run() {
        Ok(answer) => answer.join("\n"),
        Err(
            rusqlite::Error::SqliteFailure(error, Some(msg))
            | rusqlite::Error::SqlInputError { error, msg, .. },
        ) => failure(error.extended_code, &msg),
        Err(error) => panic!("{sql}: {error}"),
    }
}

async fn our_prepared_answer(conn: &Connection, sql: &str) -> String {
    let run = async || -> fsqlite_error::Result<Vec<String>> {
        let statement = conn.prepare(sql).await?;
        let names = statement.column_names();
        let mut answer = vec![names.join("|")];
        for _ in 0..2 {
            answer.push("--".to_owned());
            if names.is_empty() {
                statement.execute().await?;
            } else {
                answer.extend(statement.query().await?.iter().map(our_row));
            }
        }
        assert_eq!(statement.column_names(), names, "{sql}");
        Ok(answer)
    };
    match run().await {
        Ok(answer) => answer.join("\n"),
        Err(error) => failure(error.extended_error_code(), &error.to_string()),
    }
}

/// A statement that runs from its text (a change with a subquery, one of a view
/// or of a TEMP, virtual or attached table) resolves its names only when it
/// runs. Its strings in double quotes were unknown columns then, for every
/// client that prepares its statements; the same SQL run as text was answered.
#[test]
fn strings_in_prepared_statements_read_as_in_sqlite() {
    use fsqlite_core::connection::DoubleQuotedStrings;
    use rusqlite::config::DbConfig;
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for allowed in [true, false] {
            let stock = stock_open(":memory:");
            let ours = our_open(":memory:").await;
            for sql in PREPARED_SCHEMA {
                assert_eq!(our_answer(&ours, sql).await, stock_answer(&stock, sql), "{sql}");
            }
            stock
                .set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, allowed)
                .expect("a setting");
            ours.set_double_quoted_strings(DoubleQuotedStrings {
                statements: allowed,
                definitions: true,
            });
            for sql in PREPARED_STATEMENTS {
                let mut expected = stock_prepared_answer(&stock, sql);
                let answer = our_prepared_answer(&ours, sql).await;
                if !allowed
                    && let Some((_, other, first)) = REPORTS_THE_OTHER_NAME
                        .iter()
                        .find(|(statement, ..)| statement == sql)
                {
                    let first = format!("no such column: \"{first}\"");
                    assert!(expected.contains(&first), "{sql}: {expected}");
                    expected = expected.replace(&first, &format!("no such column: \"{other}\""));
                }
                if answer != expected {
                    wrong.push(format!(
                        "[strings {allowed}] {sql}\n--- fsqlite\n{answer}\n--- SQLite\n{expected}"
                    ));
                }
            }
            ours.close().await.expect("close");
        }
        assert!(
            wrong.is_empty(),
            "{} answers differ:\n\n{}",
            wrong.len(),
            wrong.join("\n\n")
        );
    });
}

/// One statement may have the same name as a string and as a column of another
/// table. Every one of them became a string, so that such a change found no
/// rows, or other ones.
#[test]
fn a_name_is_a_string_only_where_it_names_no_column() {
    let schema = [
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b, d)",
        "CREATE TABLE s(a, c)",
        "INSERT INTO t VALUES (1, 'x', 5), (2, 'y', 6), (3, 'z', 7)",
        "INSERT INTO s VALUES (1, 1), (7, 2)",
    ];
    let statements = [
        "UPDATE t SET b = \"c\" WHERE a IN (SELECT \"c\" FROM s WHERE \"c\" = 1)",
        "UPDATE t SET b = \"c\" || \"e\", d = \"c\" \
         WHERE a IN (SELECT \"c\" FROM s WHERE \"c\" = 2 AND \"e\" = 'e')",
        "UPDATE t SET d = \"a\" WHERE a = 3 AND EXISTS (SELECT 1 FROM s WHERE \"c\" = t.a - 1) \
         RETURNING b, \"c\", (SELECT max(\"c\") FROM s)",
        "UPDATE t SET d = 0 WHERE a IN (SELECT \"c\" FROM s) \
         RETURNING a, b, \"c\", (SELECT max(\"c\") FROM s)",
        "INSERT OR REPLACE INTO t SELECT 20 + \"c\", \"c\", \"d\" FROM s",
        "INSERT OR REPLACE INTO t SELECT 30 + \"c\", \"d\", \"c\" FROM s WHERE \"c\" = 1 \
         RETURNING a, \"c\", b",
        "INSERT INTO t SELECT a, \"c\", 0 FROM s WHERE \"c\" = 1 \
         ON CONFLICT(a) DO UPDATE SET b = excluded.b || \"c\"",
        "SELECT * FROM t",
        "DELETE FROM t WHERE b <> \"c\" AND a IN (SELECT \"c\" + 30 FROM s) RETURNING a, \"c\"",
        "UPDATE t SET b = \"c\" WHERE a = 2",
        "DELETE FROM t WHERE b = \"c\" AND a IN (SELECT \"c\" FROM s)",
        "SELECT * FROM t",
    ];
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for prepared in [false, true] {
            let stock = stock_open(":memory:");
            let ours = our_open(":memory:").await;
            for sql in schema {
                assert_eq!(our_answer(&ours, sql).await, stock_answer(&stock, sql), "{sql}");
            }
            for sql in statements {
                let (answer, expected) = if prepared {
                    (
                        our_prepared_answer(&ours, sql).await,
                        stock_prepared_answer(&stock, sql),
                    )
                } else {
                    (our_answer(&ours, sql).await, stock_answer(&stock, sql))
                };
                if answer != expected {
                    wrong.push(format!(
                        "[prepared {prepared}] {sql}\n--- fsqlite\n{answer}\n--- SQLite\n{expected}"
                    ));
                }
            }
            ours.close().await.expect("close");
        }
        assert!(
            wrong.is_empty(),
            "{} answers differ:\n\n{}",
            wrong.len(),
            wrong.join("\n\n")
        );
    });
}

/// A held statement's string is a column once the table has one of its name.
#[test]
fn a_held_statement_reads_its_string_as_a_new_column() {
    asupersync::test_utils::run_test(|| async {
        let change = "UPDATE t SET b = \"late\" WHERE a IN (SELECT a FROM s)";
        let grow = "ALTER TABLE t ADD COLUMN late DEFAULT 'of the column'";
        let read = "SELECT b FROM t";
        let schema = [
            "CREATE TABLE t(a, b)",
            "CREATE TABLE s(a)",
            "INSERT INTO t VALUES (1, 'old')",
            "INSERT INTO s VALUES (1)",
        ];
        let stock = stock_open(":memory:");
        let ours = our_open(":memory:").await;
        for sql in schema {
            assert_eq!(our_answer(&ours, sql).await, stock_answer(&stock, sql), "{sql}");
        }
        let mut stock_change = stock.prepare(change).expect("SQLite prepares it");
        let our_change = ours.prepare(change).await.expect("fsqlite prepares it");
        for expected in ["'late'", "'of the column'"] {
            assert_eq!(stock_change.execute([]).expect("SQLite runs it"), 1);
            assert_eq!(our_change.execute().await.expect("fsqlite runs it"), 1);
            assert_eq!(stock_answer(&stock, read), expected);
            assert_eq!(our_answer(&ours, read).await, expected);
            if expected == "'late'" {
                // Reading a name as a string is no change of the schema.
                assert_eq!(our_change.reprepare_count(), 0);
                assert_eq!(our_answer(&ours, grow).await, stock_answer(&stock, grow));
            }
        }
        drop(our_change);
        ours.close().await.expect("close");
    });
}
