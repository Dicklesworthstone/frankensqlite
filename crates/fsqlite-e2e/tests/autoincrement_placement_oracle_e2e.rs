//! bd-u2dim — Oracle-parity e2e: AUTOINCREMENT placement validation vs rusqlite.
//!
//! autoincrement_edge_oracle covers AUTOINCREMENT *behavior*; this pins the
//! placement rule. SQLite only allows `AUTOINCREMENT` on a true `INTEGER PRIMARY
//! KEY` column (a rowid alias) and rejects every other position ("AUTOINCREMENT
//! is only allowed on an INTEGER PRIMARY KEY", or a parse error). This confirms
//! frank accepts the one valid form and rejects the misplaced ones, rather than
//! silently ignoring the keyword. Only statement success/failure is compared, on
//! a fresh connection per statement.
//!
//! bd-l4n76 adds exact outcomes for the table-constraint spelling
//! `PRIMARY KEY (id AUTOINCREMENT)` (rows, sqlite_sequence, schema text, error
//! text) and for where SQLite raises AUTOINCREMENT and PRIMARY KEY errors
//! against WITHOUT ROWID, STRICT and a second PRIMARY KEY.
#![recursion_limit = "512"]

use std::path::Path;

use fsqlite::{Connection, SqliteValue};

async fn check_ddl(stmts: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for s in stmts {
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => {
                mismatches.push(format!("FRANK_OK / CSQL_ERR: `{s}`\n  csql: ERROR({e})"))
            }
            (Err(e), Ok(())) => {
                mismatches.push(format!("FRANK_ERR / CSQL_OK: `{s}`\n  frank: ERROR({e})"))
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn autoincrement_valid_on_integer_pk_ok() {
    asupersync::test_utils::run_test(|| async {
        check_ddl(
            &[
                "CREATE TABLE t (a INTEGER PRIMARY KEY AUTOINCREMENT)",
                "CREATE TABLE t (a INTEGER PRIMARY KEY AUTOINCREMENT, b TEXT)",
            ],
            "autoincrement_valid_on_integer_pk_ok",
        )
        .await;
    });
}

#[test]
fn autoincrement_without_primary_key_rejected() {
    asupersync::test_utils::run_test(|| async {
        // AUTOINCREMENT with no PRIMARY KEY is a (parse-level) error on both engines.
        check_ddl(
            &[
                "CREATE TABLE t (a TEXT AUTOINCREMENT)", // not INTEGER, no PK
                "CREATE TABLE t (a INTEGER AUTOINCREMENT)", // INTEGER but no PRIMARY KEY
                "CREATE TABLE t (a AUTOINCREMENT)",      // no type, no PK
            ],
            "autoincrement_without_primary_key_rejected",
        )
        .await;
    });
}

#[test]
fn autoincrement_on_non_integer_pk_rejected() {
    asupersync::test_utils::run_test(|| async {
        // PRIMARY KEY present but the column type is not INTEGER -> SQLite errors
        // "AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY".
        check_ddl(
            &["CREATE TABLE t (a TEXT PRIMARY KEY AUTOINCREMENT)"],
            "autoincrement_on_non_integer_pk_rejected",
        )
        .await;
    });
}

/// A bd-l4n76 case: statements run in order (the first error ends the case
/// as `ERR <message>`), then the reads (`|` between values, `;` between
/// rows, ` / ` between reads). `REOPEN` closes and reopens a file database
/// and does nothing in memory.
type OutcomeCase = (
    &'static [&'static str],
    &'static [&'static str],
    &'static str,
);

const TABLE_PK_AUTOINCREMENT_CASES: &[OutcomeCase] = &[
    // The table-constraint spelling makes the column the rowid alias and
    // keeps its sequence, whatever the term's order, collation or quoting.
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x'), ('y')",
            "DELETE FROM t WHERE a = 2",
            "INSERT INTO t(b) VALUES ('z')",
        ],
        &[
            "SELECT a, b FROM t ORDER BY a",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "1|x;3|z / t|3",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a DESC AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x'), ('y')",
            "DELETE FROM t WHERE a = 2",
            "INSERT INTO t(b) VALUES ('z')",
        ],
        &[
            "SELECT a, b, rowid FROM t ORDER BY a",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "1|x|1;3|z|3 / t|3",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT) ON CONFLICT REPLACE)",
            "INSERT INTO t VALUES (1, 'x')",
            "INSERT INTO t VALUES (1, 'y')",
        ],
        &[
            "SELECT a, b FROM t",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "1|y / t|1",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a COLLATE nocase AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x')",
        ],
        &["SELECT name, seq FROM sqlite_sequence"],
        "t|1",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY('a' AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x')",
        ],
        &["SELECT name, seq FROM sqlite_sequence"],
        "t|1",
    ),
    (
        &[
            r#"CREATE TABLE "t" ("id" INTEGER, "v" TEXT, PRIMARY KEY("id" AUTOINCREMENT))"#,
            "INSERT INTO t VALUES (100, 'x')",
            "DELETE FROM t",
            "INSERT INTO t(v) VALUES ('y')",
        ],
        &[
            "SELECT id, v FROM t",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "101|y / t|101",
    ),
    // Reloaded from the file, the table keeps its sequence.
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x'), ('y')",
            "DELETE FROM t WHERE a = 2",
            "REOPEN",
            "INSERT INTO t(b) VALUES ('z')",
        ],
        &[
            "SELECT a, b FROM t ORDER BY a",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "1|x;3|z / t|3",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))"],
        &[
            "SELECT cid, name, pk FROM pragma_table_info('t')",
            "SELECT sql FROM sqlite_master WHERE name = 't'",
        ],
        "0|a|1;1|b|0 / CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
            "ALTER TABLE t ADD COLUMN c",
        ],
        &["SELECT sql FROM sqlite_master WHERE name = 't'"],
        "CREATE TABLE t(a INTEGER, b, c, PRIMARY KEY(a AUTOINCREMENT))",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
            "ALTER TABLE t RENAME COLUMN a TO z",
            "INSERT INTO t(b) VALUES ('q')",
        ],
        &[
            "SELECT sql FROM sqlite_master WHERE name = 't'",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "CREATE TABLE t(z INTEGER, b, PRIMARY KEY(z AUTOINCREMENT)) / t|1",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT))",
            "INSERT INTO t(b) VALUES ('x')",
            "ALTER TABLE t RENAME TO u",
            "INSERT INTO u(b) VALUES ('y')",
        ],
        &[
            "SELECT a, b FROM u ORDER BY a",
            "SELECT name, seq FROM sqlite_sequence",
        ],
        "1|x;2|y / u|2",
    ),
    // Only a rowid alias may carry it: stock decides in sqlite3AddPrimaryKey.
    (
        &["CREATE TABLE t(a INT, b, PRIMARY KEY(a AUTOINCREMENT))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(c AUTOINCREMENT))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a, b AUTOINCREMENT))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(t.a AUTOINCREMENT))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a AS (1), b AS (2), PRIMARY KEY(a AUTOINCREMENT))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a TEXT, b, PRIMARY KEY(a AUTOINCREMENT), UNIQUE(c))"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a INTEGER AS (1), b, PRIMARY KEY(a AUTOINCREMENT))"],
        &[],
        "ERR generated columns cannot be part of the PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT), UNIQUE(c))"],
        &[],
        "ERR no such column: c",
    ),
    // A second PRIMARY KEY is refused before its own AUTOINCREMENT is read.
    (
        &["CREATE TABLE t(a INTEGER PRIMARY KEY, b, PRIMARY KEY(a AUTOINCREMENT))"],
        &[],
        r#"ERR table "t" has more than one primary key"#,
    ),
    (
        &["CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT PRIMARY KEY AUTOINCREMENT)"],
        &[],
        r#"ERR table "t" has more than one primary key"#,
    ),
    (
        &["CREATE TABLE t(a TEXT PRIMARY KEY AUTOINCREMENT, b INTEGER PRIMARY KEY)"],
        &[],
        "ERR AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
    ),
    // sqlite3EndTable: STRICT datatypes, then WITHOUT ROWID (AUTOINCREMENT,
    // then a missing PRIMARY KEY), then CHECK and generated columns.
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT)) WITHOUT ROWID"],
        &[],
        "ERR AUTOINCREMENT not allowed on WITHOUT ROWID tables",
    ),
    (
        &["CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT) WITHOUT ROWID"],
        &[],
        "ERR AUTOINCREMENT not allowed on WITHOUT ROWID tables",
    ),
    (
        &["CREATE TEMP TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b) WITHOUT ROWID"],
        &[],
        "ERR AUTOINCREMENT not allowed on WITHOUT ROWID tables",
    ),
    (
        &["CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b PRIMARY KEY) WITHOUT ROWID"],
        &[],
        r#"ERR table "t" has more than one primary key"#,
    ),
    (
        &["CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b) STRICT, WITHOUT ROWID"],
        &[],
        "ERR missing datatype for t.b",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT)) WITHOUT ROWID, STRICT"],
        &[],
        "ERR missing datatype for t.b",
    ),
    (
        &["CREATE TABLE t(a INTEGER, b ANY, PRIMARY KEY(a AUTOINCREMENT)) STRICT, WITHOUT ROWID"],
        &[],
        "ERR AUTOINCREMENT not allowed on WITHOUT ROWID tables",
    ),
    (
        &[
            "CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT), CHECK (b > (SELECT 1))) WITHOUT ROWID",
        ],
        &[],
        "ERR AUTOINCREMENT not allowed on WITHOUT ROWID tables",
    ),
    (
        &["CREATE TABLE t(a, b) STRICT, WITHOUT ROWID"],
        &[],
        "ERR missing datatype for t.a",
    ),
    (
        &["CREATE TABLE t(a FOO, b) STRICT, WITHOUT ROWID"],
        &[],
        r#"ERR unknown datatype for t.a: "FOO""#,
    ),
    (
        &["CREATE TABLE t(a INT, b INT) STRICT, WITHOUT ROWID"],
        &[],
        "ERR PRIMARY KEY missing on table t",
    ),
    (
        &["CREATE TABLE t(a AS (1)) WITHOUT ROWID"],
        &[],
        "ERR PRIMARY KEY missing on table t",
    ),
    (
        &["CREATE TABLE t(a AS (1) PRIMARY KEY)"],
        &[],
        "ERR generated columns cannot be part of the PRIMARY KEY",
    ),
    (
        &["CREATE TABLE t(a AS (1), CHECK (x > 0))"],
        &[],
        "ERR must have at least one non-generated column",
    ),
    // Anywhere else the keyword is a syntax error.
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a) AUTOINCREMENT)"],
        &[],
        r#"ERR near "AUTOINCREMENT": syntax error"#,
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, PRIMARY KEY(a AUTOINCREMENT, b))"],
        &[],
        r#"ERR near ",": syntax error"#,
    ),
    (
        &["CREATE TABLE t(a INTEGER, b, UNIQUE(b AUTOINCREMENT))"],
        &[],
        r#"ERR near "AUTOINCREMENT": syntax error"#,
    ),
];

fn stock_text(value: rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => s,
        rusqlite::types::Value::Blob(b) => format!("{b:02X?}"),
    }
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => s.to_string(),
        SqliteValue::Blob(b) => format!("{b:02X?}"),
    }
}

/// Stock's own message, without the statement text and offset rusqlite adds.
fn stock_error(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

fn stock_read(conn: &rusqlite::Connection, sql: &str) -> String {
    let rows = conn.prepare(sql).and_then(|mut statement| {
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get::<_, rusqlite::types::Value>(i).map(stock_text))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    match rows {
        Ok(rows) => rows
            .iter()
            .map(|row| row.join("|"))
            .collect::<Vec<_>>()
            .join(";"),
        Err(e) => format!("ERR {}", stock_error(&e)),
    }
}

fn stock_outcome(path: Option<&Path>, (steps, reads, _): &OutcomeCase) -> String {
    let open = || {
        path.map_or_else(
            rusqlite::Connection::open_in_memory,
            rusqlite::Connection::open,
        )
        .expect("open rusqlite")
    };
    let mut conn = open();
    for step in *steps {
        if *step == "REOPEN" {
            if path.is_some() {
                drop(conn);
                conn = open();
            }
            continue;
        }
        if let Err(e) = conn.execute_batch(step) {
            return format!("ERR {}", stock_error(&e));
        }
    }
    reads
        .iter()
        .map(|sql| stock_read(&conn, sql))
        .collect::<Vec<_>>()
        .join(" / ")
}

async fn frank_outcome(path: &str, (steps, reads, _): &OutcomeCase) -> String {
    let mut conn = Connection::open(path).await.expect("open frank");
    for step in *steps {
        if *step == "REOPEN" {
            if path != ":memory:" {
                drop(conn);
                conn = Connection::open(path).await.expect("reopen frank");
            }
            continue;
        }
        if let Err(e) = conn.execute(step).await {
            return format!("ERR {e}");
        }
    }
    let mut out = Vec::new();
    for sql in *reads {
        out.push(match conn.query(sql).await {
            Ok(rows) => rows
                .iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(frank_text)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
                .join(";"),
            Err(e) => format!("ERR {e}"),
        });
    }
    out.join(" / ")
}

/// bd-l4n76: `PRIMARY KEY (id AUTOINCREMENT)`, the spelling DB Browser for
/// SQLite writes, was a syntax error (and a stock file holding one would not
/// open); AUTOINCREMENT on WITHOUT ROWID had an fsqlite-worded error raised
/// ahead of STRICT and duplicate-PRIMARY-KEY errors. Each case runs live
/// against rusqlite (which must still answer as pinned) and fsqlite, in
/// memory and on disk, ad hoc (when a DDL error surfaces, prepare or step, is
/// not compared).
#[test]
fn table_primary_key_autoincrement_and_its_errors_like_stock_bd_l4n76() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut failures = Vec::new();
        for (index, case) in TABLE_PK_AUTOINCREMENT_CASES.iter().enumerate() {
            for on_disk in [false, true] {
                let stock_path = dir.path().join(format!("stock_{index}.db"));
                let stock = stock_outcome(on_disk.then_some(stock_path.as_path()), case);
                if stock != case.2 {
                    failures.push(format!(
                        "STOCK DRIFT (on disk: {on_disk}) {:?}: stock {stock:?}, pinned {:?}",
                        case.0, case.2
                    ));
                }
                let frank_path = if on_disk {
                    dir.path()
                        .join(format!("frank_{index}.db"))
                        .to_string_lossy()
                        .into_owned()
                } else {
                    ":memory:".to_owned()
                };
                let frank = frank_outcome(&frank_path, case).await;
                if frank != stock {
                    failures.push(format!(
                        "on disk: {on_disk} {:?}: frank {frank:?}, stock {stock:?}",
                        case.0
                    ));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "bd-l4n76: {} failure(s)\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
