//! bd-mxssn: `VACUUM temp` is a no-op, as in stock.
//!
//! Stock's `sqlite3Vacuum` codes no `OP_Vacuum` for the temp schema
//! (`if( iDb!=1 )`): `VACUUM temp [INTO expr]` opens no transaction, never
//! evaluates its INTO expression, and succeeds inside an explicit
//! transaction, under `query_only` and on a read-only connection. fsqlite
//! refused it ("not implemented: VACUUM on attached schemas", the
//! within-transaction error, or the read-only error).
//!
//! On a main opened read-only, databases attach read-only too (stock's
//! `SQLITE_OPEN_READONLY`): `VACUUM temp` passes there, and `VACUUM aux`,
//! which writes to aux and not to main, is refused as read-only, or as within
//! a transaction when one is open.
//!
//! Stock (bundled 3.54.1) builds one file; fsqlite and stock each run every
//! case on their own copy. Each statement's result (rows or error text) must
//! match, and so must whether the main file's bytes changed (a VACUUM of main
//! compacts the freelist the setup leaves). Controls that both engines still
//! refuse: `VACUUM nosuch`, VACUUM inside a transaction, VACUUM of main under
//! `query_only` or on a read-only main.
#![cfg(unix)]

use std::path::{Path, PathBuf};

use fsqlite_core::connection::Connection;

const SETUP: &str = "
    CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
    INSERT INTO t VALUES (1, 'x'), (2, 'y'), (3, 'z');
    CREATE TABLE big(x);
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM c WHERE i < 20)
      INSERT INTO big SELECT zeroblob(3000) FROM c;
    DROP TABLE big;
";

/// `{into}` in a statement is replaced by a path in the case's directory
/// that each engine must leave uncreated.
const INTO_PLACEHOLDER: &str = "{into}";

struct Case {
    name: &'static str,
    statements: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "bare",
        statements: &[
            "VACUUM temp",
            "SELECT count(*) FROM t",
            "PRAGMA freelist_count",
        ],
    },
    Case {
        name: "spellings",
        statements: &[
            "VACUUM TEMP",
            "VACUUM \"temp\"",
            "VACUUM 'temp'",
            "VACUUM [Temp]",
            "PRAGMA freelist_count",
        ],
    },
    Case {
        name: "into is never evaluated",
        statements: &[
            "VACUUM temp INTO '{into}'",
            "VACUUM temp INTO NULL",
            "VACUUM temp INTO (SELECT nosuchcol FROM t)",
            "VACUUM temp INTO nosuchfn(1)",
            "PRAGMA freelist_count",
        ],
    },
    Case {
        name: "inside a transaction",
        statements: &[
            "BEGIN",
            "INSERT INTO t VALUES (9, 'q')",
            "VACUUM temp",
            "ROLLBACK",
            "SELECT count(*) FROM t",
        ],
    },
    Case {
        name: "inside a savepoint",
        statements: &["SAVEPOINT s", "VACUUM temp", "RELEASE s", "SELECT 1"],
    },
    Case {
        name: "under query_only",
        statements: &[
            "PRAGMA query_only = 1",
            "VACUUM temp",
            "VACUUM",
            "VACUUM main",
            "PRAGMA query_only = 0",
            "SELECT count(*) FROM t",
        ],
    },
    Case {
        name: "temp rows intact",
        statements: &[
            "CREATE TEMP TABLE tt(x)",
            "INSERT INTO tt VALUES (1), (2)",
            "DELETE FROM tt WHERE x = 1",
            "VACUUM temp",
            "SELECT * FROM tt",
            "BEGIN",
            "INSERT INTO tt VALUES (5)",
            "VACUUM temp",
            "COMMIT",
            "SELECT * FROM tt ORDER BY x",
        ],
    },
    Case {
        name: "control: refusals stay",
        statements: &["VACUUM nosuch", "BEGIN", "VACUUM", "ROLLBACK", "SELECT 1"],
    },
    Case {
        name: "control: VACUUM main rebuilds",
        statements: &["VACUUM", "PRAGMA freelist_count"],
    },
];

fn stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(i) => i.to_string(),
        rusqlite::types::ValueRef::Real(r) => format!("real {r}"),
        rusqlite::types::ValueRef::Text(t) => format!("'{}'", String::from_utf8_lossy(t)),
        rusqlite::types::ValueRef::Blob(b) => format!("blob {b:?}"),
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

async fn fsqlite_run(conn: &Connection, sql: &str) -> String {
    match conn.query(sql).await {
        Ok(rows) => format!(
            "ok [{}]",
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
                .join(", ")
        ),
        Err(error) => format!("error {error}"),
    }
}

fn with_into(sql: &str, into: &Path) -> String {
    sql.replace(INTO_PLACEHOLDER, into.to_str().unwrap())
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

#[test]
fn vacuum_temp_is_a_no_op_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        for case in CASES {
            let dir = tempfile::tempdir().unwrap();
            let source = source(dir.path());
            let original = std::fs::read(&source).unwrap();
            let fs_db = dir.path().join("fs.db");
            let stock_db = dir.path().join("stock.db");
            std::fs::copy(&source, &fs_db).unwrap();
            std::fs::copy(&source, &stock_db).unwrap();
            let fs_into = dir.path().join("fs_into.db");
            let stock_into = dir.path().join("stock_into.db");

            let stock_conn = rusqlite::Connection::open(&stock_db).unwrap();
            let stock: Vec<String> = case
                .statements
                .iter()
                .map(|sql| stock_run(&stock_conn, &with_into(sql, &stock_into)))
                .collect();
            drop(stock_conn);

            let fs_conn = Connection::open(fs_db.to_str().unwrap()).await.unwrap();
            let mut fs = Vec::new();
            for sql in case.statements {
                fs.push(fsqlite_run(&fs_conn, &with_into(sql, &fs_into)).await);
            }
            fs_conn.close().await.unwrap();

            for ((sql, fs), stock) in case.statements.iter().zip(&fs).zip(&stock) {
                assert_eq!(fs, stock, "case `{}`: `{sql}`", case.name);
            }
            let stock_changed = std::fs::read(&stock_db).unwrap() != original;
            let fs_changed = std::fs::read(&fs_db).unwrap() != original;
            assert_eq!(
                fs_changed, stock_changed,
                "case `{}`: whether the main file changed",
                case.name
            );
            assert!(
                !stock_into.exists(),
                "case `{}`: stock wrote INTO",
                case.name
            );
            assert!(
                !fs_into.exists(),
                "case `{}`: fsqlite wrote INTO",
                case.name
            );
        }
    });
}

/// The controls are not vacuous: stock's no-op cases leave the file alone,
/// and its VACUUM of main changes it.
#[test]
fn stock_baseline_for_the_cases() {
    let dir = tempfile::tempdir().unwrap();
    let source = source(dir.path());
    let conn = rusqlite::Connection::open(&source).unwrap();
    assert_ne!(stock_run(&conn, "PRAGMA freelist_count"), "ok [0]");
    assert_eq!(stock_run(&conn, "VACUUM temp"), "ok []");
    assert_eq!(stock_run(&conn, "VACUUM"), "ok []");
    assert_eq!(stock_run(&conn, "PRAGMA freelist_count"), "ok [0]");
}

#[test]
fn read_only_main_vacuums_only_temp_as_in_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let source = source(dir.path());
        let mut outcomes = Vec::new();
        for engine in ["stock", "fs"] {
            let main = dir.path().join(format!("{engine}_main.db"));
            let aux = dir.path().join(format!("{engine}_aux.db"));
            std::fs::copy(&source, &main).unwrap();
            std::fs::copy(&source, &aux).unwrap();
            let statements = [
                format!("ATTACH '{}' AS aux", aux.to_str().unwrap()),
                "PRAGMA aux.freelist_count".to_owned(),
                "VACUUM aux".to_owned(),
                "PRAGMA aux.freelist_count".to_owned(),
                "SELECT count(*) FROM aux.t".to_owned(),
                "VACUUM temp".to_owned(),
                "VACUUM".to_owned(),
                "VACUUM main".to_owned(),
                "BEGIN".to_owned(),
                "VACUUM temp".to_owned(),
                "VACUUM aux".to_owned(),
                "ROLLBACK".to_owned(),
                "SELECT count(*) FROM main.t".to_owned(),
                "PRAGMA main.freelist_count".to_owned(),
            ];
            let results: Vec<String> = if engine == "stock" {
                let conn = rusqlite::Connection::open_with_flags(
                    &main,
                    rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                )
                .unwrap();
                statements.iter().map(|sql| stock_run(&conn, sql)).collect()
            } else {
                let conn = Connection::open_schema_only(main.to_str().unwrap())
                    .await
                    .unwrap();
                let mut results = Vec::new();
                for sql in &statements {
                    results.push(fsqlite_run(&conn, sql).await);
                }
                conn.close().await.unwrap();
                results
            };
            outcomes.push((statements, results));
        }
        let (statements, stock) = &outcomes[0];
        let (_, fs) = &outcomes[1];
        assert_eq!(stock[1], stock[3], "stock's VACUUM aux changes nothing");
        for refused in [2, 6, 7, 10] {
            assert!(
                stock[refused].starts_with("error "),
                "stock refuses `{}` of a read-only database",
                statements[refused]
            );
        }
        for passes in [5, 9] {
            assert_eq!(
                stock[passes], "ok []",
                "stock runs `{}`",
                statements[passes]
            );
        }
        for ((sql, fs), stock) in statements.iter().zip(fs).zip(stock) {
            let sql = sql.replace(dir.path().to_str().unwrap(), "<dir>");
            assert_eq!(fs, stock, "read-only main: `{sql}`");
        }
    });
}
