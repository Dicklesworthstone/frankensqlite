//! bd-p57kz: CREATE TRIGGER refuses a virtual table and runs its checks in
//! stock's order.
//!
//! Stock's sqlite3BeginTrigger looks up the target ("no such table"), refuses
//! a virtual table, checks the trigger name ("object name reserved for
//! internal use"), then "already exists" (a no-op under IF NOT EXISTS), a
//! system table, and only then the view and INSTEAD OF rules. It refuses a
//! trigger on a virtual table while loading a schema too, so a file holding
//! one opens in neither engine: the reopened read below is part of the
//! comparison.
//!
//! Stock (rusqlite, bundled SQLite) builds one file per case; stock and
//! fsqlite each run the case's statements on their own copy, and every
//! statement's rows or error must match. fsqlite runs each case twice, ad hoc
//! and through prepared statements.
//!
//! Local-only: no workflow runs `crates/fsqlite-core/tests`.

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;

const SETUP: &str = "
CREATE TABLE u(x);
CREATE VIEW v AS SELECT x FROM u;
CREATE TRIGGER tu AFTER INSERT ON u BEGIN SELECT 1; END;
CREATE TRIGGER tv INSTEAD OF INSERT ON v BEGIN SELECT 1; END;
CREATE VIRTUAL TABLE f USING fts5(a);
";

// The virtual tables' shadow tables are left out: the cases are about the
// triggers.
const CATALOG: &str = "SELECT type, name, tbl_name FROM sqlite_master \
                       WHERE type IN ('trigger', 'view') OR name IN ('u', 'f', 'g', 'r') \
                       ORDER BY type, name";
const TEMP_TRIGGERS: &str =
    "SELECT name, tbl_name FROM sqlite_temp_master WHERE type = 'trigger' ORDER BY name";

struct Case {
    name: &'static str,
    statements: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "a trigger on a virtual table is refused",
        statements: &[
            "CREATE TRIGGER tf AFTER INSERT ON f BEGIN SELECT 1; END",
            "CREATE TRIGGER tf BEFORE DELETE ON f BEGIN SELECT 1; END",
            "CREATE TRIGGER tf INSTEAD OF INSERT ON f BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER tf AFTER INSERT ON f BEGIN SELECT 1; END",
            "CREATE TRIGGER tf AFTER INSERT ON main.f BEGIN SELECT 1; END",
            "CREATE TRIGGER sqlite_x AFTER INSERT ON f BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS tu AFTER INSERT ON f BEGIN SELECT 1; END",
            "CREATE TRIGGER tu AFTER INSERT ON f BEGIN SELECT 1; END",
            "SELECT count(*) FROM f",
            CATALOG,
            TEMP_TRIGGERS,
        ],
    },
    Case {
        name: "a virtual table made in the session",
        statements: &[
            "CREATE VIRTUAL TABLE g USING fts5(a)",
            "CREATE TRIGGER tg AFTER INSERT ON g BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER tg AFTER INSERT ON g BEGIN SELECT 1; END",
            "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)",
            "CREATE TRIGGER tr AFTER INSERT ON r BEGIN SELECT 1; END",
            CATALOG,
            TEMP_TRIGGERS,
        ],
    },
    Case {
        name: "the trigger name is checked once the target is found",
        statements: &[
            "CREATE TRIGGER sqlite_x AFTER INSERT ON nosuch BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER sqlite_x AFTER INSERT ON nosuch BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS sqlite_x AFTER INSERT ON nosuch BEGIN SELECT 1; END",
            "CREATE TRIGGER sqlite_x INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER sqlite_x AFTER INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER sqlite_x AFTER INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER tu AFTER INSERT ON nosuch BEGIN SELECT 1; END",
        ],
    },
    Case {
        name: "already exists comes before the view and INSTEAD OF rules",
        statements: &[
            "CREATE TRIGGER tu INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS tu INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER tu AFTER INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER IF NOT EXISTS tu BEFORE INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER tv BEFORE INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER tv INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TEMP TRIGGER tu INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER tw INSTEAD OF INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER tw AFTER INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER tw UPDATE ON v BEGIN SELECT 1; END",
            CATALOG,
            TEMP_TRIGGERS,
        ],
    },
    Case {
        name: "control: ordinary triggers and an FTS5 shadow table",
        statements: &[
            "CREATE TRIGGER tw AFTER INSERT ON u BEGIN SELECT 1; END",
            "CREATE TRIGGER tw2 INSTEAD OF INSERT ON v BEGIN SELECT 1; END",
            "CREATE TRIGGER tw3 AFTER INSERT ON f_data BEGIN SELECT 1; END",
            "INSERT INTO u VALUES ('hello')",
            "INSERT INTO f VALUES ('hello')",
            "SELECT a FROM f",
            CATALOG,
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

/// Prepared mode prepares every statement: CREATE TRIGGER's checks run at
/// prepare time.
async fn fsqlite_run(conn: &Connection, sql: &str, prepared: bool) -> String {
    let result = if !prepared {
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
    // A file fsqlite cannot open again is a divergence, not a panic.
    let readback = match Connection::open(path).await {
        Ok(reopened) => fsqlite_run(&reopened, CATALOG, false).await,
        Err(error) => format!("reopen error {error}"),
    };
    (outputs, readback)
}

#[test]
fn create_trigger_checks_match_stock() {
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
    const VTAB: &str = "error cannot create triggers on virtual tables";
    let run = |case: &Case| {
        let dir = tempfile::tempdir().unwrap();
        let source = source(dir.path());
        stock_case(&source, dir.path(), case.statements)
    };
    let (vtab, vtab_readback) = run(&CASES[0]);
    for output in &vtab[..8] {
        assert_eq!(output, VTAB);
    }
    assert_eq!(vtab[10], "ok []");
    assert!(!vtab_readback.contains("|tf|"), "{vtab_readback}");
    assert!(vtab_readback.contains("table|f|f"), "{vtab_readback}");

    let (session, _) = run(&CASES[1]);
    assert_eq!(session[0], "ok []");
    assert_eq!(session[1], VTAB);
    assert_eq!(session[2], VTAB);
    assert_eq!(session[3], "ok []", "the oracle is built with R*Tree");
    assert_eq!(session[4], VTAB);

    let (names, _) = run(&CASES[2]);
    assert_eq!(names[0], "error no such table: main.nosuch");
    assert_eq!(names[1], "error no such table: nosuch");
    assert_eq!(names[2], "error no such table: main.nosuch");
    for output in &names[3..6] {
        assert_eq!(
            output,
            "error object name reserved for internal use: sqlite_x"
        );
    }

    let (order, _) = run(&CASES[3]);
    assert_eq!(order[0], "error trigger tu already exists");
    assert_eq!(order[1], "ok []");
    assert_eq!(order[2], "error trigger tu already exists");
    assert_eq!(order[3], "ok []");
    assert_eq!(order[4], "error trigger tv already exists");
    assert_eq!(
        order[6],
        "error cannot create INSTEAD OF trigger on table: u"
    );
    assert_eq!(order[8], "error cannot create AFTER trigger on view: v");
    assert_eq!(order[9], "error cannot create BEFORE trigger on view: v");

    let (controls, controls_readback) = run(&CASES[4]);
    for output in &controls[..3] {
        assert_eq!(output, "ok []");
    }
    assert_eq!(controls[5], "ok [hello]");
    assert!(
        controls_readback.contains("trigger|tw3|f_data"),
        "{controls_readback}"
    );
}
