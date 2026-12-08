//! bd-tnyui: DDL on `sqlite_` system tables as stock allows and refuses it.
//!
//! Stock's tableMayNotBeDropped lets DROP TABLE remove the statistics tables
//! (`sqlite_stat1`, ...) and `sqlite_parameters` but no other system table,
//! the catalog under any of its spellings included. sqlite3CreateIndex
//! refuses every `sqlite_` table, the catalog included, once it has found the
//! table and before it looks at the index name. sqlite3BeginTrigger refuses a
//! trigger on one after the "already exists" check and before the INSTEAD OF
//! and view checks.
//!
//! Stock (rusqlite, bundled SQLite) builds one file per case; stock and
//! fsqlite each run the case's statements on their own copy, and every
//! statement's rows or error must match. fsqlite runs each case twice, ad hoc
//! and through prepared statements, and both files are read back through a
//! fresh connection at the end.
//!
//! Local-only: no workflow runs `crates/fsqlite-core/tests`.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;

const SETUP: &str = "
CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b);
INSERT INTO t(b) VALUES (1), (2), (2);
CREATE INDEX tb ON t(b);
CREATE TABLE u(x);
CREATE VIEW v AS SELECT b FROM t;
CREATE TRIGGER tu AFTER INSERT ON u BEGIN SELECT 1; END;
ANALYZE;
";

const STAT1: &str = "SELECT tbl, idx, stat FROM sqlite_stat1 ORDER BY tbl, idx";
// The oracle is built with SQLITE_ENABLE_STAT4, so its ANALYZE also creates
// sqlite_stat4, which fsqlite's does not (a separate gap, see
// bd_zowdu_alter_internal_and_reserved_names_oracle); the listing leaves that
// one table out.
const CATALOG: &str = "SELECT type, name, tbl_name FROM sqlite_master \
                       WHERE name <> 'sqlite_stat4' ORDER BY type, name";
const HAS_STAT1: &str = "SELECT count(*) FROM sqlite_master WHERE name = 'sqlite_stat1'";

struct Case {
    name: &'static str,
    statements: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "DROP TABLE sqlite_stat1, then ANALYZE recreates it",
        statements: &[
            "DROP TABLE sqlite_stat1",
            CATALOG,
            "SELECT a, b FROM t WHERE b = 2 ORDER BY a",
            "DROP TABLE sqlite_stat1",
            "DROP TABLE IF EXISTS sqlite_stat1",
            "ANALYZE",
            STAT1,
        ],
    },
    Case {
        name: "other spellings of DROP TABLE sqlite_stat1",
        statements: &[
            "DROP TABLE IF EXISTS SQLITE_STAT1",
            HAS_STAT1,
            "ANALYZE",
            "DROP TABLE main.sqlite_stat1",
            HAS_STAT1,
            "ANALYZE t",
            "DROP VIEW sqlite_stat1",
            STAT1,
        ],
    },
    Case {
        name: "ROLLBACK and ROLLBACK TO restore sqlite_stat1",
        statements: &[
            "BEGIN",
            "DROP TABLE sqlite_stat1",
            HAS_STAT1,
            "ROLLBACK",
            STAT1,
            "SAVEPOINT s",
            "DROP TABLE sqlite_stat1",
            "ROLLBACK TO s",
            "RELEASE s",
            STAT1,
            "SELECT a, b FROM t WHERE b = 2 ORDER BY a",
        ],
    },
    Case {
        name: "the catalog and sqlite_sequence may not be dropped",
        statements: &[
            "DROP TABLE sqlite_master",
            "DROP TABLE sqlite_schema",
            "DROP TABLE IF EXISTS sqlite_schema",
            "DROP TABLE sqlite_temp_master",
            "DROP TABLE sqlite_temp_schema",
            "DROP TABLE temp.sqlite_master",
            "DROP VIEW sqlite_master",
            "DROP TABLE main.sqlite_temp_master",
            "DROP TABLE sqlite_sequence",
            "DROP TABLE IF EXISTS sqlite_sequence",
            CATALOG,
        ],
    },
    Case {
        name: "CREATE INDEX on a system table",
        statements: &[
            "CREATE INDEX si ON sqlite_stat1(tbl)",
            "CREATE UNIQUE INDEX IF NOT EXISTS si ON sqlite_stat1(tbl)",
            "CREATE INDEX IF NOT EXISTS tb ON sqlite_stat1(tbl)",
            "CREATE INDEX si ON sqlite_sequence(name)",
            "CREATE INDEX si ON sqlite_master(name)",
            "CREATE INDEX si ON sqlite_schema(name)",
            "CREATE INDEX si ON sqlite_temp_master(name)",
            "CREATE INDEX si ON sqlite_temp_schema(name)",
            "CREATE INDEX main.si ON sqlite_temp_master(name)",
            "CREATE INDEX sqlite_x ON sqlite_stat1(tbl)",
            "CREATE INDEX sqlite_x ON nosuch(a)",
            "CREATE INDEX sqlite_x ON v(b)",
            "CREATE INDEX sqlite_x ON u(x)",
            "SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name",
        ],
    },
    Case {
        name: "CREATE TRIGGER on a system table",
        statements: &[
            "CREATE TRIGGER tr AFTER INSERT ON sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS tr BEFORE DELETE ON sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER tr AFTER INSERT ON sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER INSERT ON main.sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TRIGGER tr INSTEAD OF INSERT ON sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER UPDATE ON sqlite_sequence BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER INSERT ON sqlite_master BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER INSERT ON sqlite_schema BEGIN SELECT 1; END",
            "CREATE TRIGGER tr INSTEAD OF INSERT ON sqlite_master BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER INSERT ON sqlite_temp_master BEGIN SELECT 1; END",
            "CREATE TRIGGER tr AFTER INSERT ON temp.sqlite_master BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER tr AFTER INSERT ON sqlite_master BEGIN SELECT 1; END",
            "CREATE TRIGGER main.tr AFTER INSERT ON sqlite_temp_master BEGIN SELECT 1; END",
            "CREATE TRIGGER tu AFTER INSERT ON sqlite_stat1 BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS tu AFTER INSERT ON sqlite_master BEGIN SELECT 1; END",
            "CREATE TRIGGER tu INSTEAD OF INSERT ON sqlite_stat1 BEGIN SELECT 1; END",
            "SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger' ORDER BY name",
            "SELECT name FROM sqlite_temp_master WHERE type = 'trigger' ORDER BY name",
        ],
    },
    Case {
        name: "control: user tables and ALTER of sqlite_stat1 are unchanged",
        statements: &[
            "ALTER TABLE sqlite_stat1 ADD COLUMN q",
            "ALTER TABLE sqlite_stat1 RENAME TO s1",
            "CREATE INDEX ux ON u(x)",
            "CREATE TRIGGER tu2 AFTER INSERT ON u BEGIN SELECT 1; END",
            "INSERT INTO u VALUES (1)",
            "DROP TRIGGER tu2",
            "DROP INDEX ux",
            "DROP TABLE u",
            CATALOG,
            "DROP TABLE nosuch",
            "CREATE INDEX si ON nosuch(a)",
            "CREATE TRIGGER tr AFTER INSERT ON nosuch BEGIN SELECT 1; END",
        ],
    },
];

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(v) => v.to_string(),
        rusqlite::types::ValueRef::Real(v) => v.to_string(),
        rusqlite::types::ValueRef::Text(v) => String::from_utf8_lossy(v).into_owned(),
        rusqlite::types::ValueRef::Blob(v) => format!("blob{v:?}"),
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
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => format!("error {message}"),
        Err(other) => format!("error {other}"),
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

/// Prepared mode prepares the DDL (whose binders run at prepare time) and the
/// reads and writes around it; transaction control runs ad hoc.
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

fn stock_case(source: &Path, dir: &Path, statements: &[&str]) -> (Vec<String>, String) {
    let db = dir.join("stock.db");
    std::fs::copy(source, &db).unwrap();
    let conn = rusqlite::Connection::open(&db).unwrap();
    let outputs = statements.iter().map(|sql| stock_run(&conn, sql)).collect();
    drop(conn);
    let reopened = rusqlite::Connection::open(&db).unwrap();
    (outputs, stock_run(&reopened, CATALOG))
}

async fn fsqlite_case(
    source: &Path,
    dir: &Path,
    statements: &[&str],
    prepared: bool,
) -> (Vec<String>, String) {
    let db = dir.join(if prepared { "fs_prepared.db" } else { "fs.db" });
    std::fs::copy(source, &db).unwrap();
    let path = db.to_str().unwrap();
    let conn = Connection::open(path).await.unwrap();
    let mut outputs = Vec::with_capacity(statements.len());
    for sql in statements {
        outputs.push(fsqlite_run(&conn, sql, prepared).await);
    }
    drop(conn);
    let reopened = Connection::open(path).await.unwrap();
    let readback = fsqlite_run(&reopened, CATALOG, false).await;
    (outputs, readback)
}

#[test]
fn system_table_ddl_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for case in CASES {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let source = source(dir.path());
                let (stock, stock_readback) = stock_case(&source, dir.path(), case.statements);
                let (fsqlite, fs_readback) =
                    fsqlite_case(&source, dir.path(), case.statements, prepared).await;
                let mode = if prepared { "prepared" } else { "ad hoc" };
                for ((sql, stock), fsqlite) in case.statements.iter().zip(&stock).zip(&fsqlite) {
                    if stock != fsqlite {
                        failures.push(format!(
                            "{} ({mode}): `{sql}`\n  stock:   {stock}\n  fsqlite: {fsqlite}",
                            case.name
                        ));
                    }
                }
                if stock_readback != fs_readback {
                    failures.push(format!(
                        "{} ({mode}): reopened sqlite_master\n  stock:   {stock_readback}\n  fsqlite: {fs_readback}",
                        case.name
                    ));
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

/// Non-vacuity: stock's answers exercise every rule the cases claim to.
#[test]
fn stock_baseline_for_the_cases() {
    let run = |case: &Case| {
        let dir = tempfile::tempdir().unwrap();
        let source = source(dir.path());
        stock_case(&source, dir.path(), case.statements).0
    };
    let drops = run(&CASES[0]);
    assert_eq!(drops[0], "ok []");
    assert!(!drops[1].contains("sqlite_stat1"), "{}", drops[1]);
    assert_eq!(drops[3], "error no such table: sqlite_stat1");
    assert!(drops[6].contains("t|tb|3 2"), "{}", drops[6]);

    let views = run(&CASES[1]);
    assert_eq!(
        views[6],
        "error use DROP TABLE to delete table sqlite_stat1"
    );

    let catalog = run(&CASES[3]);
    assert_eq!(catalog[0], "error table sqlite_master may not be dropped");
    assert_eq!(catalog[1], "error table sqlite_master may not be dropped");
    assert_eq!(catalog[2], "error table sqlite_master may not be dropped");
    assert_eq!(
        catalog[3],
        "error table sqlite_temp_master may not be dropped"
    );
    assert_eq!(
        catalog[5],
        "error table sqlite_temp_master may not be dropped"
    );
    assert_eq!(catalog[7], "error no such table: main.sqlite_temp_master");
    assert_eq!(catalog[8], "error table sqlite_sequence may not be dropped");

    let indexes = run(&CASES[4]);
    assert_eq!(indexes[0], "error table sqlite_stat1 may not be indexed");
    assert_eq!(indexes[2], "error table sqlite_stat1 may not be indexed");
    assert_eq!(indexes[4], "error table sqlite_master may not be indexed");
    assert_eq!(
        indexes[7],
        "error table sqlite_temp_master may not be indexed"
    );
    assert_eq!(indexes[10], "error no such table: main.nosuch");
    assert_eq!(indexes[11], "error views may not be indexed");
    assert_eq!(
        indexes[12],
        "error object name reserved for internal use: sqlite_x"
    );

    let triggers = run(&CASES[5]);
    for output in &triggers[..12] {
        assert_eq!(output, "error cannot create trigger on system table");
    }
    assert_eq!(triggers[12], "error no such table: main.sqlite_temp_master");
    assert_eq!(triggers[13], "error trigger tu already exists");
    assert_eq!(triggers[14], "ok []");
    assert_eq!(triggers[16], "ok [tu|u]");

    let controls = run(&CASES[6]);
    assert_eq!(controls[0], "error table sqlite_stat1 may not be altered");
    assert_eq!(controls[2], "ok []");
    assert_eq!(controls[3], "ok []");
    assert_eq!(controls[9], "error no such table: nosuch");
}
