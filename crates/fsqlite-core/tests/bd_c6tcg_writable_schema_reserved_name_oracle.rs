//! bd-c6tcg: `PRAGMA writable_schema` lifts the `sqlite_` reserved-name
//! check, as on a stock connection outside SQLITE_DBCONFIG_DEFENSIVE.
//!
//! Stock's sqlite3CheckObjectName skips the "object name reserved for
//! internal use" check while sqlite3WritableSchema holds, for tables, views,
//! indexes, triggers and a table's new name. sqlite3_open leaves defensive
//! mode off (the stock shell turns it on, so the shell refuses), and fsqlite
//! has no defensive mode. A stock `.dump` of a database with an AUTOINCREMENT
//! table relies on it: it ends with `PRAGMA writable_schema=ON; CREATE TABLE
//! IF NOT EXISTS sqlite_sequence(name,seq); DELETE FROM sqlite_sequence;
//! INSERT INTO sqlite_sequence ...`, and a library caller restoring it with
//! execute_batch stopped at the CREATE, before the counters and the COMMIT.
//!
//! What stays refused, as in stock: every such name with writable_schema off
//! (IF NOT EXISTS included); the catalog's own names, which stock's
//! sqlite3FindTable finds in every schema ("table sqlite_master already
//! exists"); DROP of a `sqlite_` table or view other than the statistics
//! tables, and every ALTER of one; an index on a `sqlite_` table. ANALYZE
//! skips every `sqlite_` table and its autoindexes, as stock's
//! analyzeOneTable does, now that a user table can carry the prefix. fsqlite also
//! keeps the TEMP catalog's names reserved outside TEMP, where stock would
//! store an ordinary relation that fsqlite would resolve to the TEMP catalog;
//! [`temp_catalog_names_stay_reserved_outside_temp`] pins that divergence.
//!
//! Stock (rusqlite, bundled SQLite, not defensive) and fsqlite each run a
//! case on their own copy of one file, ad hoc and (fsqlite) through prepared
//! statements; every statement's rows or error must match, and so must a
//! readback through a fresh connection, a VACUUM and a second reopen.
//!
//! Local-only: no workflow runs `crates/fsqlite-core/tests`.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;

const SETUP: &str = "
CREATE TABLE t(a INTEGER PRIMARY KEY, b);
INSERT INTO t(b) VALUES (1), (2);
CREATE TABLE u(x);
";

// The oracle is built with SQLITE_ENABLE_STAT4, so its ANALYZE also creates
// sqlite_stat4, which fsqlite's does not (see bd_tnyui_system_table_ddl_oracle).
const CATALOG: &str = "SELECT type, name, tbl_name, sql FROM sqlite_master \
                       WHERE name <> 'sqlite_stat4' ORDER BY type, name";
const TEMP_CATALOG: &str = "SELECT type, name FROM sqlite_temp_master ORDER BY type, name";
const SQLITE_X: &str = "SELECT a FROM sqlite_x ORDER BY a";
const SEQUENCE: &str = "SELECT name, seq FROM sqlite_sequence ORDER BY name";

/// Run through a fresh connection after a case, then (after the VACUUM) once
/// more through another.
const READBACK: &[&str] = &[
    CATALOG,
    SQLITE_X,
    "SELECT * FROM sqlite_v ORDER BY 1",
    "INSERT INTO u VALUES (7)",
    SQLITE_X,
    "SELECT x FROM sqlite_u ORDER BY x",
    SEQUENCE,
    "INSERT INTO e2(v) VALUES ('z')",
    "SELECT id, v FROM e2 ORDER BY id",
    "PRAGMA integrity_check",
    "VACUUM",
    CATALOG,
    SQLITE_X,
];
const SECOND_READBACK: &[&str] = &[CATALOG, SQLITE_X, SEQUENCE, "PRAGMA integrity_check"];

struct Case {
    name: &'static str,
    statements: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "writable_schema lifts the reservation for tables, indexes, views and triggers",
        statements: &[
            "PRAGMA writable_schema=ON",
            "CREATE TABLE sqlite_x(a)",
            "INSERT INTO sqlite_x VALUES (1), (2)",
            "CREATE INDEX sqlite_ix ON t(b)",
            "CREATE INDEX IF NOT EXISTS sqlite_ix ON t(b)",
            "CREATE VIEW sqlite_v AS SELECT a FROM sqlite_x",
            "CREATE TRIGGER sqlite_tr AFTER INSERT ON u BEGIN INSERT INTO sqlite_x VALUES (new.x); END",
            "CREATE TABLE IF NOT EXISTS sqlite_x(a)",
            "CREATE TABLE sqlite_x(a)",
            "CREATE VIEW sqlite_x AS SELECT 1",
            "CREATE INDEX sqlite_x ON t(b)",
            "CREATE TABLE Sqlite_Mixed(a)",
            "CREATE TEMP TABLE sqlite_tx(a)",
            "CREATE TEMP VIEW sqlite_tv AS SELECT 1",
            "CREATE TEMP TRIGGER sqlite_ttr AFTER INSERT ON u BEGIN SELECT 1; END",
            "PRAGMA writable_schema=OFF",
            "CREATE TABLE sqlite_y(a)",
            "CREATE TABLE IF NOT EXISTS sqlite_x(a)",
            "CREATE VIEW sqlite_y AS SELECT 1",
            "CREATE INDEX sqlite_y ON t(b)",
            "CREATE TRIGGER sqlite_y AFTER INSERT ON u BEGIN SELECT 1; END",
            "CREATE TEMP TABLE sqlite_y(a)",
            "ALTER TABLE u RENAME TO sqlite_y",
            "INSERT INTO u VALUES (3)",
            "SELECT a FROM sqlite_v ORDER BY a",
            TEMP_CATALOG,
            CATALOG,
        ],
    },
    Case {
        name: "sqlite_ tables and views may not be dropped or altered, their indexes and triggers may",
        statements: &[
            "PRAGMA writable_schema=ON",
            "CREATE TABLE sqlite_x(a)",
            "CREATE VIEW sqlite_v AS SELECT 1",
            "CREATE INDEX sqlite_ix ON t(b)",
            "CREATE TRIGGER sqlite_tr AFTER INSERT ON u BEGIN SELECT 1; END",
            "CREATE TEMP TABLE sqlite_tx(a)",
            "CREATE TEMP VIEW sqlite_tv AS SELECT 1",
            "DROP TABLE sqlite_x",
            "ALTER TABLE sqlite_x RENAME TO x2",
            "PRAGMA writable_schema=OFF",
            "DROP TABLE sqlite_x",
            "DROP TABLE IF EXISTS sqlite_x",
            "DROP VIEW sqlite_v",
            "DROP VIEW IF EXISTS sqlite_v",
            "ALTER TABLE sqlite_x RENAME TO x2",
            "ALTER TABLE sqlite_x ADD COLUMN q",
            "ALTER TABLE sqlite_x RENAME COLUMN a TO b",
            "ALTER TABLE sqlite_x DROP COLUMN a",
            "ALTER TABLE sqlite_v RENAME TO v2",
            "DROP TABLE sqlite_tx",
            "DROP VIEW sqlite_tv",
            "CREATE INDEX temp.sqlite_tix ON sqlite_tx(a)",
            "DROP INDEX sqlite_ix",
            "DROP TRIGGER sqlite_tr",
            "PRAGMA writable_schema=ON",
            "ALTER TABLE u RENAME TO sqlite_u",
            "ALTER TABLE sqlite_u RENAME TO u",
            "PRAGMA writable_schema=OFF",
            "INSERT INTO sqlite_u VALUES (5)",
            "SELECT x FROM sqlite_u",
            TEMP_CATALOG,
            CATALOG,
        ],
    },
    Case {
        name: "the catalog's names collide with the catalog",
        statements: &[
            "PRAGMA writable_schema=ON",
            "CREATE TABLE sqlite_master(x)",
            "CREATE TABLE SQLITE_SCHEMA(x)",
            "CREATE TABLE IF NOT EXISTS sqlite_master(x)",
            "CREATE TABLE main.sqlite_schema(x)",
            "CREATE TEMP TABLE sqlite_master(x)",
            "CREATE TABLE temp.sqlite_temp_schema(x)",
            "CREATE TEMP TABLE sqlite_temp_master(x)",
            "CREATE VIEW sqlite_schema AS SELECT 1",
            "CREATE VIEW IF NOT EXISTS sqlite_schema AS SELECT 1",
            "CREATE TEMP VIEW sqlite_temp_master AS SELECT 1",
            "CREATE INDEX sqlite_master ON t(b)",
            "CREATE INDEX IF NOT EXISTS sqlite_schema ON t(b)",
            "ALTER TABLE u RENAME TO sqlite_master",
            "ALTER TABLE u RENAME TO SQLITE_SCHEMA",
            "CREATE TRIGGER sqlite_master AFTER INSERT ON u BEGIN SELECT 1; END",
            "PRAGMA writable_schema=OFF",
            "ALTER TABLE u RENAME TO sqlite_master",
            "INSERT INTO u VALUES (1)",
            "SELECT x FROM u",
            TEMP_CATALOG,
            CATALOG,
        ],
    },
    Case {
        name: "hand-made sqlite_sequence and sqlite_stat1 are the ones AUTOINCREMENT and ANALYZE use",
        statements: &[
            "PRAGMA writable_schema=ON",
            "CREATE TABLE IF NOT EXISTS sqlite_sequence(name,seq)",
            "CREATE TABLE sqlite_sequence(name,seq)",
            "CREATE TABLE sqlite_stat1(tbl,idx,stat)",
            "PRAGMA writable_schema=OFF",
            "CREATE TABLE e2(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
            "INSERT INTO e2(v) VALUES ('x'), ('y')",
            SEQUENCE,
            "CREATE INDEX tb ON t(b)",
            "ANALYZE",
            STAT1,
            "DROP TABLE sqlite_sequence",
            "DROP TABLE sqlite_stat1",
            CATALOG,
        ],
    },
    Case {
        name: "ANALYZE skips sqlite_ tables and their autoindexes, REINDEX does not",
        statements: &[
            "PRAGMA writable_schema=ON",
            "CREATE TABLE sqlite_k(a UNIQUE)",
            "INSERT INTO sqlite_k VALUES (1), (2), (3)",
            "CREATE INDEX tb ON t(b)",
            "PRAGMA writable_schema=OFF",
            "ANALYZE",
            STAT1,
            "ANALYZE sqlite_k",
            "ANALYZE main.sqlite_k",
            "ANALYZE sqlite_autoindex_sqlite_k_1",
            "ANALYZE tb",
            STAT1,
            "REINDEX sqlite_k",
            "REINDEX sqlite_autoindex_sqlite_k_1",
            "REINDEX",
            "SELECT a FROM sqlite_k WHERE a = 2",
            "INSERT INTO sqlite_k VALUES (2)",
            CATALOG,
        ],
    },
];

const STAT1: &str = "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx";

/// The shape of a stock 3.54 `.dump` of a database with an AUTOINCREMENT
/// table whose counter (3) is past its largest rowid (a deleted row).
const DUMP: &str = "PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT);
INSERT INTO t1 VALUES(1,'one');
INSERT INTO t1 VALUES(2,'it''s');
CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, v);
INSERT INTO ai VALUES(1,'a');
INSERT INTO ai VALUES(2,'b');
PRAGMA writable_schema=ON;
CREATE TABLE IF NOT EXISTS sqlite_sequence(name,seq);
DELETE FROM sqlite_sequence;
INSERT INTO sqlite_sequence VALUES('ai',3);
CREATE VIEW v1 AS SELECT a, b FROM t1 WHERE a < 3;
CREATE TRIGGER tr1 AFTER INSERT ON t1 BEGIN INSERT INTO ai(v) VALUES (new.b); END;
CREATE INDEX i1 ON t1(b);
PRAGMA writable_schema=OFF;
COMMIT;
";

const AFTER_RESTORE: &[&str] = &[
    SEQUENCE,
    "INSERT INTO ai(v) VALUES ('c')",
    "INSERT INTO t1 VALUES (3, 'three')",
    "SELECT id, v FROM ai ORDER BY id",
    SEQUENCE,
    "SELECT a, b FROM v1 ORDER BY a",
    CATALOG,
    "PRAGMA integrity_check",
];
const AFTER_RESTORE_REOPEN: &[&str] = &[
    SEQUENCE,
    "INSERT INTO ai(v) VALUES ('d')",
    "SELECT id, v FROM ai ORDER BY id",
    CATALOG,
    "PRAGMA integrity_check",
];

/// The dump without its `PRAGMA writable_schema=ON`: the restore stops at
/// the CREATE, in stock as in fsqlite.
fn dump_without_writable_schema() -> String {
    let stripped = DUMP.replacen("PRAGMA writable_schema=ON;\n", "", 1);
    assert_ne!(stripped, DUMP);
    stripped
}

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(v) => v.to_string(),
        rusqlite::types::ValueRef::Real(v) => v.to_string(),
        rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
        rusqlite::types::ValueRef::Blob(v) => format!("blob{v:?}"),
    }
}

fn stock_error(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => format!("error {message}"),
        other => format!("error {other}"),
    }
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = conn.prepare(sql).and_then(|mut statement| {
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let values: Vec<String> = (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect();
            out.push(values.join("|"));
        }
        Ok(out)
    });
    match result {
        Ok(rows) => format!("ok [{}]", rows.join(", ")),
        Err(error) => stock_error(error),
    }
}

fn fsqlite_value(value: &fsqlite_types::SqliteValue) -> String {
    match value {
        fsqlite_types::SqliteValue::Null => "NULL".to_owned(),
        fsqlite_types::SqliteValue::Text(v) => v.to_string(),
        fsqlite_types::SqliteValue::Blob(v) => format!("blob{:?}", &**v),
        other => other.to_string(),
    }
}

fn starts_with_any(sql: &str, keywords: &[&str]) -> bool {
    let head = sql.trim_start().to_ascii_uppercase();
    keywords.iter().any(|keyword| head.starts_with(keyword))
}

/// Prepared mode prepares the DDL (whose checks run at prepare time) and the
/// reads and writes around it; PRAGMA and VACUUM run ad hoc.
async fn fsqlite_run(conn: &Connection, sql: &str, prepared: bool) -> String {
    let prepare = prepared
        && starts_with_any(
            sql,
            &["CREATE", "DROP", "ALTER", "ANALYZE", "SELECT", "INSERT"],
        );
    let result = if !prepare {
        conn.query(sql).await
    } else {
        match conn.prepare(sql).await {
            Ok(statement) if starts_with_any(sql, &["SELECT"]) => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    };
    match result {
        Ok(rows) => format!(
            "ok [{}]",
            rows.iter()
                .map(|row| row
                    .values()
                    .iter()
                    .map(fsqlite_value)
                    .collect::<Vec<_>>()
                    .join("|"))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Err(error) => format!("error {error}"),
    }
}

/// Stock's file for a case: the setup, run by stock, in `dir`.
fn source(dir: &Path) -> PathBuf {
    let source = dir.join("source.db");
    rusqlite::Connection::open(&source)
        .unwrap()
        .execute_batch(SETUP)
        .unwrap();
    source
}

/// A case's outputs, then the two readbacks' outputs.
type Outcome = (Vec<String>, Vec<String>, Vec<String>);

fn stock_case(source: &Path, dir: &Path, statements: &[&str]) -> Outcome {
    let db = dir.join("stock.db");
    std::fs::copy(source, &db).unwrap();
    let run_all = |statements: &[&str]| {
        let conn = rusqlite::Connection::open(&db).unwrap();
        statements.iter().map(|sql| stock_run(&conn, sql)).collect()
    };
    (
        run_all(statements),
        run_all(READBACK),
        run_all(SECOND_READBACK),
    )
}

async fn fsqlite_case(source: &Path, dir: &Path, statements: &[&str], prepared: bool) -> Outcome {
    let db = dir.join(if prepared { "fs_prepared.db" } else { "fs.db" });
    std::fs::copy(source, &db).unwrap();
    let path = db.to_str().unwrap();
    let mut outcome: Outcome = (Vec::new(), Vec::new(), Vec::new());
    for (pass, statements) in [statements, READBACK, SECOND_READBACK]
        .into_iter()
        .enumerate()
    {
        let conn = Connection::open(path).await.unwrap();
        let outputs = match pass {
            0 => &mut outcome.0,
            1 => &mut outcome.1,
            _ => &mut outcome.2,
        };
        for sql in statements {
            // The readbacks run ad hoc, as a later session would.
            outputs.push(fsqlite_run(&conn, sql, prepared && pass == 0).await);
        }
    }
    outcome
}

fn compare(
    failures: &mut Vec<String>,
    label: &str,
    statements: &[&str],
    stock: &[String],
    fsqlite: &[String],
) {
    assert_eq!(stock.len(), statements.len(), "{label}");
    assert_eq!(fsqlite.len(), statements.len(), "{label}");
    for ((sql, stock), fsqlite) in statements.iter().zip(stock).zip(fsqlite) {
        if stock != fsqlite {
            failures.push(format!(
                "{label}: `{sql}`\n  stock:   {stock}\n  fsqlite: {fsqlite}"
            ));
        }
    }
}

#[test]
fn writable_schema_reserved_names_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for case in CASES {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let source = source(dir.path());
                let stock = stock_case(&source, dir.path(), case.statements);
                let fsqlite = fsqlite_case(&source, dir.path(), case.statements, prepared).await;
                let mode = if prepared { "prepared" } else { "ad hoc" };
                let label = format!("{} ({mode})", case.name);
                compare(&mut failures, &label, case.statements, &stock.0, &fsqlite.0);
                compare(
                    &mut failures,
                    &format!("{label}, reopened"),
                    READBACK,
                    &stock.1,
                    &fsqlite.1,
                );
                compare(
                    &mut failures,
                    &format!("{label}, reopened after VACUUM"),
                    SECOND_READBACK,
                    &stock.2,
                    &fsqlite.2,
                );
            }
        }
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

fn stock_restore(conn: &rusqlite::Connection, dump: &str) -> String {
    conn.execute_batch(dump)
        .map_or_else(stock_error, |()| "ok".to_owned())
}

async fn fsqlite_restore(conn: &Connection, dump: &str) -> String {
    conn.execute_batch(dump)
        .await
        .map_or_else(|error| format!("error {error}"), |()| "ok".to_owned())
}

/// A restore's result, then [`AFTER_RESTORE`]'s outputs, then (file only)
/// [`AFTER_RESTORE_REOPEN`]'s through a fresh connection.
type RestoreOutcome = (String, Vec<String>, Vec<String>);

fn stock_dump_restore(file: Option<&Path>, dump: &str) -> RestoreOutcome {
    let open = || {
        file.map_or_else(
            rusqlite::Connection::open_in_memory,
            rusqlite::Connection::open,
        )
        .unwrap()
    };
    let conn = open();
    let restored = stock_restore(&conn, dump);
    let after = AFTER_RESTORE
        .iter()
        .map(|sql| stock_run(&conn, sql))
        .collect();
    drop(conn);
    let reopened = if file.is_some() {
        let conn = open();
        AFTER_RESTORE_REOPEN
            .iter()
            .map(|sql| stock_run(&conn, sql))
            .collect()
    } else {
        Vec::new()
    };
    (restored, after, reopened)
}

async fn fsqlite_dump_restore(file: Option<&Path>, dump: &str) -> RestoreOutcome {
    let path = file.map_or(":memory:", |path| path.to_str().unwrap());
    let conn = Connection::open(path).await.unwrap();
    let restored = fsqlite_restore(&conn, dump).await;
    let mut after = Vec::new();
    for sql in AFTER_RESTORE {
        after.push(fsqlite_run(&conn, sql, false).await);
    }
    drop(conn);
    let mut reopened = Vec::new();
    if file.is_some() {
        let conn = Connection::open(path).await.unwrap();
        for sql in AFTER_RESTORE_REOPEN {
            reopened.push(fsqlite_run(&conn, sql, false).await);
        }
    }
    (restored, after, reopened)
}

#[test]
fn stock_dump_with_autoincrement_restores_through_execute_batch() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        let stripped = dump_without_writable_schema();
        for (dump_name, dump) in [("dump", DUMP), ("dump without writable_schema", &stripped)] {
            for on_file in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let stock_db = dir.path().join("stock.db");
                let fs_db = dir.path().join("fs.db");
                let stock = stock_dump_restore(on_file.then_some(stock_db.as_path()), dump);
                let fsqlite = fsqlite_dump_restore(on_file.then_some(fs_db.as_path()), dump).await;
                let label = format!("{dump_name} ({})", if on_file { "file" } else { "memory" });
                if stock.0 != fsqlite.0 {
                    failures.push(format!(
                        "{label}: execute_batch\n  stock:   {}\n  fsqlite: {}",
                        stock.0, fsqlite.0
                    ));
                }
                compare(&mut failures, &label, AFTER_RESTORE, &stock.1, &fsqlite.1);
                if on_file {
                    compare(
                        &mut failures,
                        &format!("{label}, reopened"),
                        AFTER_RESTORE_REOPEN,
                        &stock.2,
                        &fsqlite.2,
                    );
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} divergence(s) from stock:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

const TEMP_CATALOG_NAMES_IN_MAIN: &[&str] = &[
    "ALTER TABLE u RENAME TO sqlite_temp_master",
    "CREATE TABLE sqlite_temp_schema(a)",
    "CREATE TABLE main.sqlite_temp_master(a)",
    "CREATE VIEW sqlite_temp_master AS SELECT 1",
    "CREATE INDEX sqlite_temp_schema ON t(b)",
];

/// The one deliberate divergence: fsqlite resolves the TEMP catalog's names
/// to the TEMP catalog, so it does not let writable_schema give a MAIN table,
/// view or index one of them. Triggers have their own namespace and may.
#[test]
fn temp_catalog_names_stay_reserved_outside_temp() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = source(dir.path());
        let conn = Connection::open(source.to_str().unwrap()).await.unwrap();
        assert_eq!(
            fsqlite_run(&conn, "PRAGMA writable_schema=ON", false).await,
            "ok []"
        );
        for sql in TEMP_CATALOG_NAMES_IN_MAIN {
            let output = fsqlite_run(&conn, sql, false).await;
            assert!(
                output.starts_with("error object name reserved for internal use: sqlite_temp_"),
                "`{sql}`: {output}"
            );
        }
        assert_eq!(
            fsqlite_run(
                &conn,
                "CREATE TRIGGER sqlite_temp_master AFTER INSERT ON u BEGIN SELECT 1; END",
                false
            )
            .await,
            "ok []"
        );
        assert_eq!(
            fsqlite_run(&conn, "INSERT INTO u VALUES (4)", false).await,
            "ok []"
        );
        assert_eq!(fsqlite_run(&conn, "SELECT x FROM u", false).await, "ok [4]");
        assert_eq!(
            fsqlite_run(
                &conn,
                "SELECT type, name FROM main.sqlite_master ORDER BY name",
                false
            )
            .await,
            "ok [trigger|sqlite_temp_master, table|t, table|u]"
        );
    });
}

fn output_of<'a>(case: &Case, outputs: &'a [String], nth: usize, sql: &str) -> &'a str {
    let index = case
        .statements
        .iter()
        .enumerate()
        .filter(|(_, statement)| **statement == sql)
        .nth(nth)
        .map(|(index, _)| index)
        .unwrap_or_else(|| panic!("`{sql}` #{nth} is not in {}", case.name));
    &outputs[index]
}

/// Non-vacuity: stock's answers exercise every rule the cases claim to, and
/// the oracle connection is not defensive.
#[test]
fn stock_baseline_for_the_cases() {
    let run = |case: &Case| {
        let dir = tempfile::tempdir().unwrap();
        let source = source(dir.path());
        stock_case(&source, dir.path(), case.statements)
    };
    let reserved = |name: &str| format!("error object name reserved for internal use: {name}");

    let lifted = &CASES[0];
    let (out, readback, second) = run(lifted);
    let at = |sql: &str, nth: usize| output_of(lifted, &out, nth, sql).to_owned();
    for sql in [
        "CREATE TABLE sqlite_x(a)",
        "CREATE INDEX sqlite_ix ON t(b)",
        "CREATE VIEW sqlite_v AS SELECT a FROM sqlite_x",
        "CREATE TEMP TABLE sqlite_tx(a)",
        "CREATE TABLE Sqlite_Mixed(a)",
    ] {
        assert_eq!(at(sql, 0), "ok []", "{sql}");
    }
    assert_eq!(
        at("CREATE TABLE sqlite_x(a)", 1),
        "error table sqlite_x already exists"
    );
    assert_eq!(at("CREATE TABLE IF NOT EXISTS sqlite_x(a)", 0), "ok []");
    assert_eq!(
        at("CREATE TABLE IF NOT EXISTS sqlite_x(a)", 1),
        reserved("sqlite_x")
    );
    assert_eq!(
        at("CREATE INDEX sqlite_x ON t(b)", 0),
        "error there is already a table named sqlite_x"
    );
    for sql in [
        "CREATE TABLE sqlite_y(a)",
        "CREATE VIEW sqlite_y AS SELECT 1",
        "CREATE INDEX sqlite_y ON t(b)",
        "CREATE TRIGGER sqlite_y AFTER INSERT ON u BEGIN SELECT 1; END",
        "CREATE TEMP TABLE sqlite_y(a)",
        "ALTER TABLE u RENAME TO sqlite_y",
    ] {
        assert_eq!(at(sql, 0), reserved("sqlite_y"), "{sql}");
    }
    assert_eq!(at("SELECT a FROM sqlite_v ORDER BY a", 0), "ok [1, 2, 3]");
    assert!(
        readback[0].contains("table|sqlite_x|sqlite_x|CREATE TABLE sqlite_x(a)"),
        "{}",
        readback[0]
    );
    assert_eq!(readback[4], "ok [1, 2, 3, 7]");
    assert_eq!(readback[9], "ok [ok]");
    assert_eq!(second[1], "ok [1, 2, 3, 7]");

    let drops = &CASES[1];
    let (out, ..) = run(drops);
    let at = |sql: &str, nth: usize| output_of(drops, &out, nth, sql).to_owned();
    assert_eq!(
        at("DROP TABLE sqlite_x", 0),
        "error table sqlite_x may not be dropped"
    );
    assert_eq!(
        at("ALTER TABLE sqlite_x RENAME TO x2", 0),
        "error table sqlite_x may not be altered"
    );
    assert_eq!(
        at("DROP VIEW sqlite_v", 0),
        "error table sqlite_v may not be dropped"
    );
    assert_eq!(
        at("ALTER TABLE sqlite_x DROP COLUMN a", 0),
        "error table sqlite_x may not be altered"
    );
    assert_eq!(
        at("DROP TABLE sqlite_tx", 0),
        "error table sqlite_tx may not be dropped"
    );
    assert_eq!(
        at("CREATE INDEX temp.sqlite_tix ON sqlite_tx(a)", 0),
        "error table sqlite_tx may not be indexed"
    );
    assert_eq!(at("DROP INDEX sqlite_ix", 0), "ok []");
    assert_eq!(at("DROP TRIGGER sqlite_tr", 0), "ok []");
    assert_eq!(at("ALTER TABLE u RENAME TO sqlite_u", 0), "ok []");
    assert_eq!(
        at("ALTER TABLE sqlite_u RENAME TO u", 0),
        "error table sqlite_u may not be altered"
    );
    assert_eq!(at("SELECT x FROM sqlite_u", 0), "ok [5]");

    let catalog = &CASES[2];
    let (out, ..) = run(catalog);
    let at = |sql: &str, nth: usize| output_of(catalog, &out, nth, sql).to_owned();
    assert_eq!(
        at("CREATE TABLE sqlite_master(x)", 0),
        "error table sqlite_master already exists"
    );
    assert_eq!(
        at("CREATE TABLE IF NOT EXISTS sqlite_master(x)", 0),
        "ok []"
    );
    assert_eq!(
        at("CREATE TEMP TABLE sqlite_temp_master(x)", 0),
        "error table sqlite_temp_master already exists"
    );
    assert_eq!(
        at("CREATE VIEW sqlite_schema AS SELECT 1", 0),
        "error table sqlite_schema already exists"
    );
    assert_eq!(
        at("CREATE INDEX sqlite_master ON t(b)", 0),
        "error there is already a table named sqlite_master"
    );
    assert_eq!(
        at("ALTER TABLE u RENAME TO sqlite_master", 0),
        "error there is already another table or index with this name: sqlite_master"
    );
    assert_eq!(
        at("ALTER TABLE u RENAME TO sqlite_master", 1),
        at("ALTER TABLE u RENAME TO sqlite_master", 0)
    );
    assert_eq!(
        at(
            "CREATE TRIGGER sqlite_master AFTER INSERT ON u BEGIN SELECT 1; END",
            0
        ),
        "ok []"
    );

    let adopted = &CASES[3];
    let (out, readback, _) = run(adopted);
    let at = |sql: &str, nth: usize| output_of(adopted, &out, nth, sql).to_owned();
    assert_eq!(
        at("CREATE TABLE sqlite_sequence(name,seq)", 0),
        "error table sqlite_sequence already exists"
    );
    assert_eq!(at(SEQUENCE, 0), "ok [e2|2]");
    assert!(at(STAT1, 0).contains("t|tb|2 1"), "{}", at(STAT1, 0));
    assert_eq!(
        at("DROP TABLE sqlite_sequence", 0),
        "error table sqlite_sequence may not be dropped"
    );
    assert_eq!(at("DROP TABLE sqlite_stat1", 0), "ok []");
    assert_eq!(readback[8], "ok [1|x, 2|y, 3|z]");

    let analyzed = &CASES[4];
    let (out, ..) = run(analyzed);
    let at = |sql: &str, nth: usize| output_of(analyzed, &out, nth, sql).to_owned();
    assert_eq!(at("CREATE TABLE sqlite_k(a UNIQUE)", 0), "ok []");
    assert_eq!(at(STAT1, 0), "ok [t|tb|2 1]");
    assert_eq!(at("ANALYZE sqlite_autoindex_sqlite_k_1", 0), "ok []");
    assert_eq!(at(STAT1, 1), "ok [t|tb|2 1]");
    assert_eq!(at("REINDEX sqlite_k", 0), "ok []");
    assert_eq!(
        at("INSERT INTO sqlite_k VALUES (2)", 0),
        "error UNIQUE constraint failed: sqlite_k.a"
    );

    let (restored, after, reopened) = {
        let dir = tempfile::tempdir().unwrap();
        stock_dump_restore(Some(&dir.path().join("dump.db")), DUMP)
    };
    assert_eq!(restored, "ok");
    assert_eq!(after[0], "ok [ai|3]");
    assert_eq!(after[3], "ok [1|a, 2|b, 4|c, 5|three]");
    assert_eq!(reopened[2], "ok [1|a, 2|b, 4|c, 5|three, 6|d]");
    let (restored, ..) = stock_dump_restore(None, &dump_without_writable_schema());
    assert_eq!(restored, reserved("sqlite_sequence"));

    // Stock stores each of them, one per fresh file (they share a name).
    for sql in TEMP_CATALOG_NAMES_IN_MAIN {
        let dir = tempfile::tempdir().unwrap();
        let conn = rusqlite::Connection::open(source(dir.path())).unwrap();
        assert_eq!(stock_run(&conn, "PRAGMA writable_schema=ON"), "ok []");
        assert_eq!(stock_run(&conn, sql), "ok []", "{sql}");
        assert_eq!(
            stock_run(
                &conn,
                "SELECT count(*) FROM main.sqlite_master WHERE name LIKE 'sqlite^_temp^_%' ESCAPE '^'"
            ),
            "ok [1]",
            "{sql}"
        );
    }
}
