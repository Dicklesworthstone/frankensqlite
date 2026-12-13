//! bd-zowdu: ALTER TABLE refuses internal tables and reserved names, and
//! resolves its target and RENAME TO conflicts per schema, as stock SQLite
//! 3.54.1 does.
//!
//! - No ALTER action may change a table whose name begins with `sqlite_`
//!   (stock's `isAlterableTable`: "table sqlite_sequence may not be altered").
//!   fsqlite renamed `sqlite_sequence`, so AUTOINCREMENT stopped counting.
//!   Dropping its `seq` column left `PRAGMA integrity_check` reporting
//!   "database disk image is malformed".
//! - RENAME TO may not take a `sqlite_` name (`sqlite3CheckObjectName`:
//!   "object name reserved for internal use: X", the name as written).
//! - The schema table's spellings (`sqlite_schema`, `temp.sqlite_master`, ...)
//!   name the schema table, which may not be altered; fsqlite said "no such
//!   table".
//! - RENAME TO first reports a name the target's own schema holds. A view is
//!   refused only after that and the reserved-name check. A TEMP table does
//!   not block a MAIN table's new name; fsqlite refused it. The renamed MAIN
//!   table then sits behind the TEMP table: `u` still reaches the TEMP table,
//!   with its own rowid alias, and `main.u` the renamed one.
//! - A `main.` or `temp.` target that its database does not hold is "no such
//!   table: temp.t". fsqlite said "attempt to write a readonly database"
//!   (MAIN-only table), an internal error (TEMP-only table), or dropped the
//!   qualifier.
//!
//! Every case runs on bundled SQLite 3.54.1 and on fsqlite, on `:memory:` and
//! on a file, executed directly and prepared then stepped. Each outcome (rows,
//! or the error text and whether prepare or the step raised it) is pinned to
//! stock's, so the comparison cannot pass vacuously. After each case the
//! catalog, the internal tables' rows and text, `PRAGMA integrity_check` and,
//! for AUTOINCREMENT, the next sequence value must also equal stock's.
//!
//! Negative cases a naive fix fails: renames to `sqlitex` and `sqlite`, a
//! column renamed or added as `sqlite_c`, a live FTS5 table renamed through
//! `main.`, a MAIN table renamed past a TEMP name, and a shadowed MAIN table
//! altered through `main.` all still succeed; a MAIN name still conflicts,
//! also when a TEMP table shadows it; a view still may not be altered.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_message(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

/// Stock's outcome, prepared then stepped: rows, or which of the two failed.
fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {}", stock_message(&error)),
    };
    let columns = statement.column_count();
    let mut cursor = statement.raw_query();
    let mut rows = Vec::new();
    loop {
        match cursor.next() {
            Ok(Some(row)) => rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect::<Vec<_>>(),
            ),
            Ok(None) => return format!("rows={rows:?}"),
            Err(error) => return format!("step error: {}", stock_message(&error)),
        }
    }
}

fn render_rows(rows: &[fsqlite_core::connection::Row]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect();
    format!("rows={rows:?}")
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.starts_with("PRAGMA")
}

async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    if !prepared {
        let result = if returns_rows(sql) {
            conn.query(sql).await
        } else {
            conn.execute(sql).await.map(|_| Vec::new())
        };
        return match result {
            Ok(rows) => render_rows(&rows),
            Err(error) => format!("error: {error}"),
        };
    }
    let statement = match conn.prepare(sql).await {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {error}"),
    };
    let result = if returns_rows(sql) {
        statement.query().await
    } else {
        statement.execute().await.map(|_| Vec::new())
    };
    match result {
        Ok(rows) => render_rows(&rows),
        Err(error) => format!("step error: {error}"),
    }
}

/// An outcome as a direct `execute` or `query` reports it, which cannot tell
/// prepare from step.
fn untimed(outcome: &str) -> String {
    outcome
        .strip_prefix("prepare ")
        .or_else(|| outcome.strip_prefix("step "))
        .unwrap_or(outcome)
        .to_owned()
}

const AUTOINC: &[&str] = &[
    "CREATE TABLE t(x INTEGER PRIMARY KEY AUTOINCREMENT)",
    "INSERT INTO t VALUES(NULL)",
];
const AUTOINC_U: &[&str] = &[
    "CREATE TABLE t(x INTEGER PRIMARY KEY AUTOINCREMENT)",
    "INSERT INTO t VALUES(NULL)",
    "CREATE TABLE u(y)",
];
const AUTOINC_TEMP_U: &[&str] = &[
    "CREATE TABLE t(x INTEGER PRIMARY KEY AUTOINCREMENT)",
    "INSERT INTO t VALUES(NULL)",
    "CREATE TEMP TABLE u(y)",
];
// The oracle (rusqlite's bundled SQLite) is compiled with
// SQLITE_ENABLE_STAT4, so its ANALYZE also creates sqlite_stat4, which
// fsqlite's does not (a separate gap). Dropping it, as stock allows, keeps
// these cases about ALTER on sqlite_stat1.
const STAT: &[&str] = &[
    "CREATE TABLE t(a)",
    "CREATE INDEX ta ON t(a)",
    "INSERT INTO t VALUES(1),(2)",
    "ANALYZE",
    "DROP TABLE IF EXISTS sqlite_stat4",
];
const PLAIN: &[&str] = &["CREATE TABLE t(x)"];
const PLAIN_XY: &[&str] = &["CREATE TABLE t(x, y)"];
const TEMP_T: &[&str] = &["CREATE TEMP TABLE t(x)"];
const SHADOWED_T: &[&str] = &["CREATE TABLE t(x)", "CREATE TEMP TABLE t(y)"];
const VIEW: &[&str] = &["CREATE TABLE t(x)", "CREATE VIEW v AS SELECT 1 AS c"];
const TEMP_VIEW_MAIN_T: &[&str] = &["CREATE TEMP VIEW v AS SELECT 1 AS c", "CREATE TABLE t(x)"];
const TEMP_VIEW_TEMP_T: &[&str] = &[
    "CREATE TEMP VIEW v AS SELECT 1 AS c",
    "CREATE TEMP TABLE t(x)",
];
const TEMP_U_MAIN_T: &[&str] = &["CREATE TEMP TABLE u(y)", "CREATE TABLE t(x)"];
const MAIN_U_TEMP_T: &[&str] = &["CREATE TABLE u(y)", "CREATE TEMP TABLE t(x)"];
const MAIN_T_U: &[&str] = &["CREATE TABLE t(x)", "CREATE TABLE u(y)"];
const SHADOWED_U: &[&str] = &[
    "CREATE TABLE t(x)",
    "CREATE TEMP TABLE u(y)",
    "CREATE TABLE main.u(z)",
];
/// TEMP `u` keeps its rowid alias in its second column, MAIN `t` in its
/// first, so `routing_witnesses` sees whose alias each `u` uses.
const TEMP_IPK_U: &str = "CREATE TEMP TABLE u(z, y INTEGER PRIMARY KEY)";
const TEMP_IPK_U_MAIN_IPK_T: &[&str] = &["CREATE TABLE t(x INTEGER PRIMARY KEY)", TEMP_IPK_U];
const SHADOWED_IPK_T_TEMP_IPK_U: &[&str] = &[
    "CREATE TABLE t(x INTEGER PRIMARY KEY)",
    "CREATE TEMP TABLE t(w)",
    TEMP_IPK_U,
];
const FTS: &[&str] = &["CREATE VIRTUAL TABLE f USING fts5(a)"];
const FTS_T: &[&str] = &["CREATE VIRTUAL TABLE f USING fts5(a)", "CREATE TABLE t(x)"];
const ATTACHED: &[&str] = &["ATTACH ':memory:' AS aux", "CREATE TABLE t(x)"];

const MAY_NOT_ALTER_SEQ: &str = "prepare error: table sqlite_sequence may not be altered";
const OK: &str = "rows=[]";

/// (setup, statement, stock's outcome prepared then stepped).
const CASES: &[(&[&str], &str, &str)] = &[
    // Internal tables may not be altered, by any action or spelling.
    (
        AUTOINC,
        "ALTER TABLE sqlite_sequence RENAME TO q",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE SQLITE_SEQUENCE ADD COLUMN z",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE sqlite_sequence RENAME COLUMN name TO nm",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE sqlite_sequence DROP COLUMN seq",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE main.sqlite_sequence RENAME COLUMN nosuch TO y",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE sqlite_sequence RENAME TO sqlite_q",
        MAY_NOT_ALTER_SEQ,
    ),
    (
        AUTOINC,
        "ALTER TABLE sqlite_sequence RENAME TO t",
        "prepare error: there is already another table or index with this name: t",
    ),
    (
        STAT,
        "ALTER TABLE sqlite_stat1 ADD COLUMN z",
        "prepare error: table sqlite_stat1 may not be altered",
    ),
    (
        STAT,
        "ALTER TABLE sqlite_stat1 RENAME TO s",
        "prepare error: table sqlite_stat1 may not be altered",
    ),
    // RENAME TO may not take a reserved name; a conflict is reported first.
    (
        PLAIN,
        "ALTER TABLE t RENAME TO sqlite_x",
        "prepare error: object name reserved for internal use: sqlite_x",
    ),
    (
        PLAIN,
        "ALTER TABLE t RENAME TO SQLITE_X",
        "prepare error: object name reserved for internal use: SQLITE_X",
    ),
    (
        PLAIN,
        "ALTER TABLE t RENAME TO \"sqlite_x\"",
        "prepare error: object name reserved for internal use: sqlite_x",
    ),
    (
        PLAIN,
        "ALTER TABLE t RENAME TO sqlite_",
        "prepare error: object name reserved for internal use: sqlite_",
    ),
    (
        PLAIN,
        "ALTER TABLE main.t RENAME TO sqlite_z",
        "prepare error: object name reserved for internal use: sqlite_z",
    ),
    (
        PLAIN,
        "ALTER TABLE t RENAME TO sqlite_stat1",
        "prepare error: object name reserved for internal use: sqlite_stat1",
    ),
    (
        TEMP_T,
        "ALTER TABLE t RENAME TO sqlite_y",
        "prepare error: object name reserved for internal use: sqlite_y",
    ),
    (
        ATTACHED,
        "ALTER TABLE t RENAME TO sqlite_x",
        "prepare error: object name reserved for internal use: sqlite_x",
    ),
    (
        AUTOINC_U,
        "ALTER TABLE u RENAME TO sqlite_sequence",
        "prepare error: there is already another table or index with this name: sqlite_sequence",
    ),
    (
        AUTOINC_TEMP_U,
        "ALTER TABLE u RENAME TO sqlite_sequence",
        "prepare error: object name reserved for internal use: sqlite_sequence",
    ),
    (
        FTS,
        "ALTER TABLE f RENAME TO SQLITE_F",
        "prepare error: object name reserved for internal use: SQLITE_F",
    ),
    (
        FTS_T,
        "ALTER TABLE f RENAME TO t",
        "prepare error: there is already another table or index with this name: t",
    ),
    // Names that only look reserved are ordinary.
    (PLAIN, "ALTER TABLE t RENAME TO sqlitex", OK),
    (PLAIN, "ALTER TABLE t RENAME TO sqlite", OK),
    (PLAIN, "ALTER TABLE t RENAME COLUMN x TO sqlite_c", OK),
    (PLAIN, "ALTER TABLE t ADD COLUMN sqlite_d", OK),
    (FTS, "ALTER TABLE main.f RENAME TO g", OK),
    // The schema table, under each spelling.
    (
        PLAIN,
        "ALTER TABLE sqlite_master RENAME TO m",
        "prepare error: table sqlite_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE sqlite_schema ADD COLUMN z",
        "prepare error: table sqlite_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE main.sqlite_schema RENAME TO q",
        "prepare error: table sqlite_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE sqlite_temp_master RENAME TO m",
        "prepare error: table sqlite_temp_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE temp.sqlite_schema ADD COLUMN x",
        "prepare error: table sqlite_temp_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE temp.sqlite_temp_master DROP COLUMN x",
        "prepare error: table sqlite_temp_master may not be altered",
    ),
    (
        PLAIN,
        "ALTER TABLE sqlite_master RENAME TO t",
        "prepare error: there is already another table or index with this name: t",
    ),
    (
        PLAIN,
        "ALTER TABLE sqlite_temp_master RENAME TO t",
        "prepare error: table sqlite_temp_master may not be altered",
    ),
    // A qualified target its database does not hold.
    (
        PLAIN,
        "ALTER TABLE main.sqlite_temp_master ADD COLUMN x",
        "prepare error: no such table: main.sqlite_temp_master",
    ),
    (
        PLAIN,
        "ALTER TABLE temp.t ADD COLUMN y",
        "prepare error: no such table: temp.t",
    ),
    (
        PLAIN,
        "ALTER TABLE temp.t RENAME TO u",
        "prepare error: no such table: temp.t",
    ),
    (
        PLAIN_XY,
        "ALTER TABLE temp.t DROP COLUMN y",
        "prepare error: no such table: temp.t",
    ),
    (
        TEMP_T,
        "ALTER TABLE main.t ADD COLUMN y",
        "prepare error: no such table: main.t",
    ),
    (
        TEMP_T,
        "ALTER TABLE main.t RENAME TO u",
        "prepare error: no such table: main.t",
    ),
    (
        PLAIN,
        "ALTER TABLE main.nosuch ADD COLUMN y",
        "prepare error: no such table: main.nosuch",
    ),
    (
        AUTOINC,
        "ALTER TABLE temp.sqlite_sequence ADD COLUMN y",
        "prepare error: no such table: temp.sqlite_sequence",
    ),
    (SHADOWED_T, "ALTER TABLE main.t ADD COLUMN z", OK),
    // A view: a conflict, then a reserved name, then "may not be altered".
    (
        VIEW,
        "ALTER TABLE v RENAME TO t",
        "prepare error: there is already another table or index with this name: t",
    ),
    (
        VIEW,
        "ALTER TABLE v RENAME TO V",
        "prepare error: there is already another table or index with this name: V",
    ),
    (
        VIEW,
        "ALTER TABLE v RENAME TO sqlite_x",
        "prepare error: object name reserved for internal use: sqlite_x",
    ),
    (
        VIEW,
        "ALTER TABLE v RENAME TO w",
        "prepare error: view v may not be altered",
    ),
    (
        TEMP_VIEW_MAIN_T,
        "ALTER TABLE v RENAME TO t",
        "prepare error: view v may not be altered",
    ),
    (
        TEMP_VIEW_TEMP_T,
        "ALTER TABLE v RENAME TO t",
        "prepare error: there is already another table or index with this name: t",
    ),
    // A RENAME TO conflict is looked for in the renamed table's own schema.
    (TEMP_U_MAIN_T, "ALTER TABLE t RENAME TO u", OK),
    (MAIN_U_TEMP_T, "ALTER TABLE t RENAME TO u", OK),
    (
        MAIN_T_U,
        "ALTER TABLE t RENAME TO u",
        "prepare error: there is already another table or index with this name: u",
    ),
    (
        SHADOWED_U,
        "ALTER TABLE t RENAME TO u",
        "prepare error: there is already another table or index with this name: u",
    ),
    // The renamed MAIN table goes behind the TEMP table of its new name:
    // `u` stays the TEMP table (with its own rowid alias), `main.u` is the
    // renamed one. Also from behind another TEMP name, through `main.`.
    (TEMP_IPK_U_MAIN_IPK_T, "ALTER TABLE t RENAME TO u", OK),
    (
        SHADOWED_IPK_T_TEMP_IPK_U,
        "ALTER TABLE main.t RENAME TO u",
        OK,
    ),
    (
        SHADOWED_IPK_T_TEMP_IPK_U,
        "ALTER TABLE main.t RENAME TO v",
        OK,
    ),
    // Unqualified, `t` is the TEMP table, whose schema holds `u`.
    (
        SHADOWED_IPK_T_TEMP_IPK_U,
        "ALTER TABLE t RENAME TO u",
        "prepare error: there is already another table or index with this name: u",
    ),
];

/// What must equal stock's after each case: the catalogs, the internal
/// tables' text and integrity. `t` holds the AUTOINCREMENT table when the
/// setup made one, so its next value checks that the sequence still counts.
fn witnesses(setup: &[&str]) -> Vec<&'static str> {
    let mut witnesses = vec![
        "SELECT type, name, tbl_name FROM sqlite_master ORDER BY type, name",
        "SELECT type, name, tbl_name FROM sqlite_temp_master ORDER BY type, name",
        "SELECT name, sql FROM sqlite_master WHERE name LIKE 'sqlite%' ORDER BY name",
        "PRAGMA integrity_check",
    ];
    if setup.iter().any(|sql| sql.contains("AUTOINCREMENT")) {
        witnesses.extend([
            "SELECT * FROM sqlite_sequence",
            "INSERT INTO t VALUES(NULL)",
            "SELECT * FROM sqlite_sequence",
        ]);
    }
    // Which table `u` and `main.u` reach, and whose rowid alias each uses:
    // the alias column takes the rowid only if the table's own alias is
    // registered under its name.
    if setup.contains(&TEMP_IPK_U) {
        witnesses.extend([
            "INSERT INTO u(z) VALUES('temp')",
            "INSERT INTO main.u(x) VALUES(7)",
            "SELECT rowid, * FROM u",
            "SELECT rowid, * FROM main.u",
        ]);
    }
    witnesses
}

#[test]
fn alter_on_internal_and_reserved_names_matches_stock() {
    // The FTS5 cases need the extension (on in the default features).
    let cases: Vec<_> = CASES
        .iter()
        .filter(|(setup, _, _)| {
            cfg!(feature = "ext-fts5") || !setup.iter().any(|sql| sql.contains("fts5"))
        })
        .collect();
    // Stock's outcomes: each pinned one, then the witnesses, from a fresh
    // connection per case.
    let mut stock_witnesses = Vec::new();
    for (setup, sql, pinned) in &cases {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for setup_sql in *setup {
            stock.execute_batch(setup_sql).unwrap();
        }
        assert_eq!(stock_outcome(&stock, sql), *pinned, "stock on `{sql}`");
        stock_witnesses.push(
            witnesses(setup)
                .into_iter()
                .map(|witness| untimed(&stock_outcome(&stock, witness)))
                .collect::<Vec<_>>(),
        );
    }
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            for prepared in [false, true] {
                for ((setup, sql, pinned), stock_witness) in cases.iter().zip(&stock_witnesses) {
                    let dir = tempfile::tempdir().unwrap();
                    let path = if file_backed {
                        dir.path().join("bd_zowdu.db").to_str().unwrap().to_owned()
                    } else {
                        ":memory:".to_owned()
                    };
                    let conn = Connection::open(&path).await.unwrap();
                    for setup_sql in *setup {
                        conn.execute(setup_sql).await.unwrap();
                    }
                    let mode = format!("file_backed={file_backed} prepared={prepared}");
                    let want = if prepared {
                        (*pinned).to_owned()
                    } else {
                        untimed(pinned)
                    };
                    let got = fsqlite_outcome(&conn, sql, prepared).await;
                    if got != want {
                        mismatches
                            .push(format!("{mode} `{sql}`:\n    got  {got}\n    want {want}"));
                    }
                    for (witness, want) in witnesses(setup).into_iter().zip(stock_witness) {
                        let got = fsqlite_outcome(&conn, witness, false).await;
                        if got != *want {
                            mismatches.push(format!(
                                "{mode} after `{sql}`, `{witness}`:\n    got  {got}\n    want {want}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} outcome(s) differ from stock:\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
