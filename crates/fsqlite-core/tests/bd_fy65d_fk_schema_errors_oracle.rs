#![recursion_limit = "512"]

//! bd-fy65d: stock resolves the parent table and parent key of the foreign
//! keys an INSERT, UPDATE or DELETE enforces while it compiles the statement,
//! and refuses the statement, whatever rows it would touch, when one has no
//! parent table in the child's own database (`no such table: main.P`) or names
//! a parent key that is no key of the parent (`foreign key mismatch - "C"
//! referencing "P"`). `PRAGMA foreign_key_check` reports every keyed child row
//! of a missing parent and fails on a mismatch.
//!
//! Every statement runs on FrankenSQLite and on the bundled stock SQLite, in
//! memory and in files reopened after the schema is built; each outcome (the
//! rows, `ok`, or the error message) must agree. Stock's outcome is pinned for
//! each refusal and for the statements that must still run (a single-row
//! INSERT into a parent, an UPDATE that changes no key column, foreign keys
//! that do resolve), so neither a refuse-everything implementation nor a moved
//! oracle passes. Local-only target (no CI allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const OK: Option<&str> = Some("ok");
const MISSING: Option<&str> = Some("ERR no such table: main.nosuch");
const BAD2_MISMATCH: Option<&str> = Some("ERR foreign key mismatch - \"bad2\" referencing \"p\"");

type Step = (&'static str, Option<&'static str>);

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.contains("foreign_key_check")
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => s.to_string(),
        SqliteValue::Blob(b) => format!("{b:?}"),
    }
}

async fn frank_outcome(conn: &Connection, sql: &str) -> String {
    if returns_rows(sql) {
        match conn.query(sql).await {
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
            Err(error) => format!("ERR {error}"),
        }
    } else {
        match conn.execute(sql).await {
            Ok(_) => "ok".to_owned(),
            Err(error) => format!("ERR {error}"),
        }
    }
}

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<String> {
    let mut statement = conn.prepare(sql)?;
    let columns = statement.column_count();
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut fields = Vec::with_capacity(columns);
        for index in 0..columns {
            fields.push(match row.get_ref(index)? {
                ValueRef::Null => "NULL".to_owned(),
                ValueRef::Integer(n) => n.to_string(),
                ValueRef::Real(f) => format!("{f}"),
                ValueRef::Text(t) => String::from_utf8_lossy(t).into_owned(),
                ValueRef::Blob(b) => format!("{b:?}"),
            });
        }
        out.push(fields.join("|"));
    }
    Ok(out.join(";"))
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let outcome = if returns_rows(sql) {
        stock_rows(conn, sql)
    } else {
        conn.execute_batch(sql).map(|()| "ok".to_owned())
    };
    outcome.unwrap_or_else(|error| format!("ERR {}", stock_message(error)))
}

/// Run `checks` on both engines: each outcome must equal stock's, and stock's
/// must equal the pinned one where a step pins it.
async fn run_checks(
    frank: &Connection,
    stock: &rusqlite::Connection,
    checks: &[Step],
    label: &str,
) {
    for &(sql, pinned) in checks {
        let expected = stock_outcome(stock, sql);
        if let Some(pinned) = pinned {
            assert_eq!(
                expected, pinned,
                "{label}: stock's outcome of `{sql}` moved"
            );
        }
        assert_eq!(
            frank_outcome(frank, sql).await,
            expected,
            "{label}: `{sql}`"
        );
    }
}

/// Run `setup` on both engines with foreign keys off. The bundled SQLite is
/// built with `SQLITE_DEFAULT_FOREIGN_KEYS=1` (libsqlite3-sys), so a fresh
/// rusqlite connection enforces them unless told otherwise; FrankenSQLite's
/// default is stock's, off.
async fn run_setup(frank: &Connection, stock: &rusqlite::Connection, setup: &[&str], label: &str) {
    for sql in std::iter::once("PRAGMA foreign_keys = OFF").chain(setup.iter().copied()) {
        frank
            .execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{label} setup `{sql}`: {e}"));
        stock
            .execute_batch(sql)
            .unwrap_or_else(|e| panic!("{label} stock setup `{sql}`: {e}"));
    }
}

/// Build `setup` with foreign keys off, then run `checks`: once in memory,
/// once in files reopened in between (so the schema is reloaded from disk).
async fn run_both_storages(setup: &[&str], checks: &[Step], label: &str) {
    let frank = Connection::open(":memory:").await.unwrap();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    run_setup(&frank, &stock, setup, label).await;
    run_checks(&frank, &stock, checks, &format!("{label} (memory)")).await;

    let dir = tempfile::tempdir().unwrap();
    let frank_path = dir.path().join("frank.db");
    let stock_path = dir.path().join("stock.db");
    let frank_path = frank_path.to_str().unwrap();
    {
        let frank = Connection::open(frank_path).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        run_setup(&frank, &stock, setup, label).await;
    }
    let frank = Connection::open(frank_path).await.unwrap();
    let stock = rusqlite::Connection::open(&stock_path).unwrap();
    run_checks(&frank, &stock, checks, &format!("{label} (file)")).await;
}

const CHILD_AND_PARENT_SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, k2 INT, n INT)",
    "INSERT INTO p VALUES (1, 10, 100), (2, 20, 200)",
    "CREATE TABLE bad(x REFERENCES nosuch(id), y)",
    "CREATE TABLE bad2(x REFERENCES p(k2), y)",
    "INSERT INTO bad VALUES (1, 1)",
    "INSERT INTO bad2 VALUES (10, 1)",
];

const CHILD_AND_PARENT_CHECKS: &[Step] = &[
    ("PRAGMA foreign_keys = ON", OK),
    // The child's keys: refused whatever the rows, NULL keys and WHERE 0 included.
    ("INSERT INTO bad SELECT 5, 5 WHERE 0", MISSING),
    ("INSERT INTO bad VALUES (NULL, 9)", MISSING),
    ("DELETE FROM bad WHERE 0", MISSING),
    ("UPDATE bad SET y = 2", OK),
    ("UPDATE bad SET x = 2", MISSING),
    ("INSERT INTO bad2 SELECT 5, 5 WHERE 0", BAD2_MISMATCH),
    ("DELETE FROM bad2 WHERE y = 99", BAD2_MISMATCH),
    ("UPDATE bad2 SET y = 3", OK),
    ("UPDATE bad2 SET x = 20", BAD2_MISMATCH),
    // The parent's side: a single-row INSERT and an UPDATE of no key run.
    ("INSERT INTO p VALUES (3, 30, 300)", OK),
    (
        "INSERT INTO p VALUES (4, 40, 400), (5, 50, 500)",
        BAD2_MISMATCH,
    ),
    ("INSERT INTO p SELECT 6, 60, 600", BAD2_MISMATCH),
    (
        "INSERT OR REPLACE INTO p VALUES (1, 11, 111)",
        BAD2_MISMATCH,
    ),
    (
        "INSERT INTO p VALUES (1, 12, 112) ON CONFLICT(id) DO UPDATE SET n = 0",
        OK,
    ),
    (
        "INSERT INTO p VALUES (1, 12, 112) ON CONFLICT(id) DO UPDATE SET k2 = 0",
        BAD2_MISMATCH,
    ),
    ("UPDATE p SET n = 7 WHERE id = 1", OK),
    ("UPDATE p SET k2 = 7 WHERE id = 99", BAD2_MISMATCH),
    ("UPDATE p SET id = 70 WHERE id = 99", OK),
    ("DELETE FROM p WHERE id = 99", BAD2_MISMATCH),
    // foreign_key_check: a missing parent reports the row; a mismatch fails.
    ("PRAGMA foreign_key_check(bad)", Some("bad|1|nosuch|0")),
    ("PRAGMA foreign_key_check(bad2)", BAD2_MISMATCH),
    ("PRAGMA foreign_key_check", BAD2_MISMATCH),
    (
        "SELECT id, k2, n FROM p ORDER BY id",
        Some("1|10|7;2|20|200;3|30|300"),
    ),
    ("SELECT x, y FROM bad ORDER BY rowid", Some("1|2")),
    ("SELECT x, y FROM bad2 ORDER BY rowid", Some("10|3")),
    // DROP TABLE runs its implicit DELETE without these checks.
    ("DROP TABLE p", OK),
    ("DROP TABLE bad", OK),
    ("SELECT name FROM sqlite_schema ORDER BY name", Some("bad2")),
];

#[test]
fn child_and_parent_statements_are_refused_like_stock() {
    asupersync::test_utils::run_test(|| async {
        run_both_storages(
            CHILD_AND_PARENT_SETUP,
            CHILD_AND_PARENT_CHECKS,
            "child/parent",
        )
        .await;
    });
}

const KEY_MATCH_SETUP: &[&str] = &[
    "CREATE TABLE ipk(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE tpk(k TEXT PRIMARY KEY, v)",
    "CREATE TABLE cpk(a, b, v, PRIMARY KEY (a, b))",
    "CREATE TABLE wr(a, b, v, PRIMARY KEY (b, a)) WITHOUT ROWID",
    "CREATE TABLE wrn(k TEXT PRIMARY KEY COLLATE NOCASE, v) WITHOUT ROWID",
    "CREATE TABLE u1(a TEXT UNIQUE, b TEXT, c TEXT, d INT)",
    "CREATE UNIQUE INDEX u1_b_nocase ON u1(b COLLATE NOCASE)",
    "CREATE UNIQUE INDEX u1_c_part ON u1(c) WHERE c > 'm'",
    "CREATE UNIQUE INDEX u1_expr ON u1(d + 1)",
    "CREATE UNIQUE INDEX u1_cd ON u1(d, c)",
    "CREATE TABLE u2(a TEXT COLLATE NOCASE UNIQUE, b TEXT COLLATE NOCASE)",
    "CREATE UNIQUE INDEX u2_b_binary ON u2(b COLLATE BINARY)",
    "CREATE VIEW v AS SELECT id FROM ipk",
    "INSERT INTO ipk VALUES (1, 1)",
    "INSERT INTO tpk VALUES ('k', 1)",
    "INSERT INTO cpk VALUES (1, 2, 1)",
    "INSERT INTO wr VALUES (1, 2, 1)",
    "INSERT INTO wrn VALUES ('k', 1)",
    "INSERT INTO u1 VALUES ('a', 'b', 'c', 4)",
    "INSERT INTO u2 VALUES ('a', 'b')",
    "CREATE TABLE c01(x REFERENCES ipk)",
    "CREATE TABLE c02(x REFERENCES ipk(id))",
    "CREATE TABLE c03(x REFERENCES ipk(v))",
    "CREATE TABLE c04(x REFERENCES tpk)",
    "CREATE TABLE c05(x REFERENCES tpk(k))",
    "CREATE TABLE c06(x, y, FOREIGN KEY (x, y) REFERENCES cpk)",
    "CREATE TABLE c07(x, y, FOREIGN KEY (y, x) REFERENCES cpk(b, a))",
    "CREATE TABLE c08(x REFERENCES cpk(a))",
    "CREATE TABLE c09(x, y, FOREIGN KEY (x, y) REFERENCES wr)",
    "CREATE TABLE c10(x, y, FOREIGN KEY (x, y) REFERENCES wr(a, b))",
    "CREATE TABLE c11(x REFERENCES wrn(k))",
    "CREATE TABLE c12(x REFERENCES u1(a))",
    "CREATE TABLE c13(x REFERENCES u1(b))",
    "CREATE TABLE c14(x REFERENCES u1(c))",
    "CREATE TABLE c15(x REFERENCES u1(d))",
    "CREATE TABLE c16(x, y, FOREIGN KEY (x, y) REFERENCES u1(c, d))",
    "CREATE TABLE c17(x REFERENCES u2(a))",
    "CREATE TABLE c18(x REFERENCES u2(b))",
    "CREATE TABLE c19(x REFERENCES u1)",
    "CREATE TABLE c20(x REFERENCES \"IPK\"(\"ID\"))",
    "CREATE TABLE cv(x REFERENCES v)",
];

const KEY_MATCH_CHECKS: &[Step] = &[
    ("PRAGMA foreign_keys = ON", OK),
    ("INSERT INTO c01 VALUES (1)", OK),
    ("INSERT INTO c02 VALUES (1)", OK),
    (
        "INSERT INTO c03 VALUES (1)",
        Some("ERR foreign key mismatch - \"c03\" referencing \"ipk\""),
    ),
    ("INSERT INTO c04 VALUES ('k')", OK),
    ("INSERT INTO c05 VALUES ('k')", OK),
    ("INSERT INTO c06 VALUES (1, 2)", OK),
    ("INSERT INTO c07 VALUES (1, 2)", OK),
    (
        "INSERT INTO c08 VALUES (1)",
        Some("ERR foreign key mismatch - \"c08\" referencing \"cpk\""),
    ),
    ("INSERT INTO c09 VALUES (2, 1)", OK),
    ("INSERT INTO c10 VALUES (1, 2)", OK),
    ("INSERT INTO c11 VALUES ('K')", OK),
    ("INSERT INTO c12 VALUES ('a')", OK),
    (
        "INSERT INTO c13 VALUES ('b')",
        Some("ERR foreign key mismatch - \"c13\" referencing \"u1\""),
    ),
    (
        "INSERT INTO c14 VALUES ('c')",
        Some("ERR foreign key mismatch - \"c14\" referencing \"u1\""),
    ),
    (
        "INSERT INTO c15 VALUES (4)",
        Some("ERR foreign key mismatch - \"c15\" referencing \"u1\""),
    ),
    ("INSERT INTO c16 VALUES ('c', 4)", OK),
    ("INSERT INTO c17 VALUES ('A')", OK),
    (
        "INSERT INTO c18 VALUES ('b')",
        Some("ERR foreign key mismatch - \"c18\" referencing \"u2\""),
    ),
    (
        "INSERT INTO c19 VALUES (1)",
        Some("ERR foreign key mismatch - \"c19\" referencing \"u1\""),
    ),
    ("INSERT INTO c20 VALUES (1)", OK),
    (
        "INSERT INTO cv VALUES (NULL)",
        Some("ERR foreign key mismatch - \"cv\" referencing \"v\""),
    ),
    // A key that resolves is still enforced.
    (
        "INSERT INTO c01 VALUES (99)",
        Some("ERR FOREIGN KEY constraint failed"),
    ),
    // A parent resolves in the child's own database only.
    ("CREATE TEMP TABLE t01(x REFERENCES nosuch)", OK),
    (
        "INSERT INTO t01 VALUES (1)",
        Some("ERR no such table: temp.nosuch"),
    ),
    ("CREATE TEMP TABLE t02(x REFERENCES ipk)", OK),
    (
        "INSERT INTO t02 VALUES (1)",
        Some("ERR no such table: temp.ipk"),
    ),
    ("CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY)", OK),
    ("CREATE TABLE m01(x REFERENCES tp)", OK),
    (
        "INSERT INTO m01 VALUES (1)",
        Some("ERR no such table: main.tp"),
    ),
    ("CREATE TEMP TABLE t03(x REFERENCES tp)", OK),
    ("INSERT INTO t03 VALUES (NULL)", OK),
    (
        "SELECT (SELECT count(*) FROM c01), (SELECT count(*) FROM c03), \
         (SELECT count(*) FROM c11), (SELECT count(*) FROM c17), \
         (SELECT count(*) FROM t02), (SELECT count(*) FROM m01), (SELECT count(*) FROM t03)",
        Some("1|0|1|1|0|0|1"),
    ),
];

#[test]
fn parent_keys_resolve_like_stock() {
    asupersync::test_utils::run_test(|| async {
        run_both_storages(KEY_MATCH_SETUP, KEY_MATCH_CHECKS, "key match").await;
    });
}

const PARENT_INSERT_SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, k2 INT)",
    "CREATE TABLE bad2(x REFERENCES p(k2))",
    "CREATE TABLE log(m)",
    "INSERT INTO p VALUES (1, 10)",
    "CREATE TABLE plain(a)",
    "CREATE TABLE badp(x REFERENCES plain(a))",
];

const PARENT_INSERT_CHECKS: &[Step] = &[
    ("PRAGMA foreign_keys = ON", OK),
    ("INSERT INTO p VALUES (2, 20)", OK),
    (
        "CREATE TRIGGER p_ai AFTER INSERT ON p BEGIN INSERT INTO log VALUES (new.id); END",
        OK,
    ),
    ("INSERT INTO p VALUES (3, 30)", BAD2_MISMATCH),
    ("DROP TRIGGER p_ai", OK),
    (
        "CREATE TRIGGER log_ai AFTER INSERT ON log BEGIN INSERT INTO p VALUES (new.m + 100, 0); END",
        OK,
    ),
    ("INSERT INTO log VALUES (5)", BAD2_MISMATCH),
    ("DROP TRIGGER log_ai", OK),
    ("INSERT INTO p DEFAULT VALUES", OK),
    ("REPLACE INTO bad2 VALUES (10)", BAD2_MISMATCH),
    ("INSERT OR REPLACE INTO plain VALUES (1)", OK),
    ("PRAGMA defer_foreign_keys = ON", OK),
    ("INSERT INTO p VALUES (9, 90)", BAD2_MISMATCH),
    ("PRAGMA defer_foreign_keys = OFF", OK),
    ("SELECT id, k2 FROM p ORDER BY id", Some("1|10;2|20;3|NULL")),
    ("SELECT count(*) FROM log", Some("0")),
    ("SELECT count(*) FROM plain", Some("1")),
];

#[test]
fn parent_insert_rules_match_stock() {
    asupersync::test_utils::run_test(|| async {
        run_both_storages(PARENT_INSERT_SETUP, PARENT_INSERT_CHECKS, "parent insert").await;
    });
}

const DROP_PARENT_SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, k2 INT)",
    "INSERT INTO p VALUES (1, 10), (2, 20)",
    "CREATE TABLE bad_cascade(x REFERENCES p(k2) ON DELETE CASCADE)",
    "INSERT INTO bad_cascade VALUES (10)",
    "CREATE TABLE bad_restrict(x REFERENCES p(k2) ON DELETE RESTRICT)",
    "INSERT INTO bad_restrict VALUES (20)",
    "CREATE TABLE good_cascade(x REFERENCES p(id) ON DELETE CASCADE)",
    "INSERT INTO good_cascade VALUES (2)",
    "CREATE TABLE good(x REFERENCES p(id))",
    "INSERT INTO good VALUES (1)",
];

const DROP_PARENT_CHECKS: &[Step] = &[
    ("PRAGMA foreign_keys = ON", OK),
    // A key that resolves is enforced, and the refused DROP changes nothing.
    (
        "DROP TABLE p",
        Some("ERR FOREIGN KEY constraint failed"),
    ),
    (
        "SELECT (SELECT count(*) FROM p), (SELECT count(*) FROM good_cascade)",
        Some("2|1"),
    ),
    ("DELETE FROM good", OK),
    // One that does not is skipped, its action too.
    ("DROP TABLE p", OK),
    (
        "SELECT (SELECT x FROM bad_cascade), (SELECT x FROM bad_restrict), \
         (SELECT count(*) FROM good_cascade)",
        Some("10|20|0"),
    ),
];

/// DROP TABLE first deletes the table's rows under foreign keys; stock skips
/// a key with no usable parent key there instead of refusing the statement.
#[test]
fn drop_table_skips_unresolved_keys_like_stock() {
    asupersync::test_utils::run_test(|| async {
        run_both_storages(DROP_PARENT_SETUP, DROP_PARENT_CHECKS, "drop parent").await;
    });
}

/// Stock refuses to prepare the statement while foreign keys are on; one
/// prepared with them off is recompiled when they are turned on, and refused.
#[test]
fn prepared_statements_are_refused_like_stock() {
    asupersync::test_utils::run_test(|| async {
        const INSERT: &str = "INSERT INTO bad VALUES (?1, ?2)";
        const MESSAGE: &str = "no such table: main.nosuch";
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TABLE bad(x REFERENCES nosuch(id), y)",
            "PRAGMA foreign_keys = ON",
        ] {
            frank.execute(sql).await.unwrap();
            stock.execute_batch(sql).unwrap();
        }
        let stock_error = stock_message(stock.prepare(INSERT).expect_err("stock refuses"));
        assert_eq!(stock_error, MESSAGE);
        match frank.prepare(INSERT).await {
            Ok(_) => panic!("FrankenSQLite prepared `{INSERT}`"),
            Err(error) => assert_eq!(error.to_string(), stock_error),
        }

        frank.execute("PRAGMA foreign_keys = OFF").await.unwrap();
        stock.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
        let mut stock_statement = stock.prepare(INSERT).unwrap();
        let frank_statement = frank.prepare(INSERT).await.unwrap();
        stock_statement.execute(rusqlite::params![1, 1]).unwrap();
        frank_statement
            .execute_with_params(&[SqliteValue::Integer(1), SqliteValue::Integer(1)])
            .await
            .unwrap();

        frank.execute("PRAGMA foreign_keys = ON").await.unwrap();
        stock.execute_batch("PRAGMA foreign_keys = ON").unwrap();
        let stock_outcome = stock_statement
            .execute(rusqlite::params![2, 2])
            .map(|_| "ok".to_owned())
            .unwrap_or_else(|error| format!("ERR {}", stock_message(error)));
        assert_eq!(stock_outcome, format!("ERR {MESSAGE}"));
        let frank_second = frank_statement
            .execute_with_params(&[SqliteValue::Integer(2), SqliteValue::Integer(2)])
            .await
            .map(|_| "ok".to_owned())
            .unwrap_or_else(|error| format!("ERR {error}"));
        assert_eq!(frank_second, stock_outcome);
        drop(stock_statement);
        assert_eq!(
            frank_outcome(&frank, "SELECT x, y FROM bad").await,
            stock_rows(&stock, "SELECT x, y FROM bad").unwrap()
        );
    });
}
