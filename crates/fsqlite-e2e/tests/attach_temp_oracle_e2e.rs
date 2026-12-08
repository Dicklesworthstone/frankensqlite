//! bd-ghfn2 — Oracle-parity e2e: ATTACH / TEMP databases vs rusqlite.
//!
//! Covers TEMP tables (and a TEMP table shadowing a same-named main table),
//! `ATTACH DATABASE ':memory:' AS aux`, schema/inserts in the attached db,
//! cross-database queries and joins, the `main.` / `aux.` schema qualifiers,
//! and DETACH. Each scenario asserts per-statement success/failure agreement
//! between FrankenSQLite and rusqlite (a rejected ATTACH/TEMP statement is
//! itself a finding), then compares query results. bd-51f3e adds an exact
//! check that an UPDATE or DELETE of `temp.X` never writes MAIN's X.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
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
fn temp_table_basic() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TEMP TABLE tt (id INTEGER PRIMARY KEY, v TEXT)",
                "INSERT INTO tt VALUES (1,'a'),(2,'b')",
                "CREATE TEMPORARY TABLE tt2 (x INTEGER)",
                "INSERT INTO tt2 VALUES (10),(20),(30)",
            ],
            &[
                "SELECT id, v FROM tt ORDER BY id",
                "SELECT sum(x) FROM tt2",
                "SELECT count(*) FROM temp.tt",
            ],
            "temp_table_basic",
        )
        .await;
    });
}

#[test]
fn temp_table_shadows_main() {
    // A TEMP table shadows a same-named table in main within the connection.
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, src TEXT)",
                "INSERT INTO t VALUES (1,'main'),(2,'main')",
                "CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, src TEXT)",
                "INSERT INTO t VALUES (9,'temp')",
            ],
            &[
                // Unqualified `t` resolves to the TEMP table.
                "SELECT id, src FROM t ORDER BY id",
                // Explicit main. reaches the shadowed base table.
                "SELECT id, src FROM main.t ORDER BY id",
            ],
            "temp_table_shadows_main",
        )
        .await;
    });
}

#[test]
fn attach_memory_db_and_query() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "ATTACH DATABASE ':memory:' AS aux",
                "CREATE TABLE aux.t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO aux.t VALUES (1,100),(2,200)",
                "CREATE TABLE main.t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO main.t VALUES (1,1),(2,2),(3,3)",
            ],
            &[
                "SELECT id, v FROM aux.t ORDER BY id",
                "SELECT id, v FROM main.t ORDER BY id",
                "SELECT sum(v) FROM aux.t",
                // Unqualified resolves to main when only main has the table... both have `t`,
                // so qualify to stay unambiguous:
                "SELECT count(*) FROM aux.t",
            ],
            "attach_memory_db_and_query",
        )
        .await;
    });
}

#[test]
fn attach_cross_db_join() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "ATTACH DATABASE ':memory:' AS aux",
                "CREATE TABLE main.orders (id INTEGER PRIMARY KEY, cust INTEGER, amt INTEGER)",
                "CREATE TABLE aux.customers (id INTEGER PRIMARY KEY, name TEXT)",
                "INSERT INTO main.orders VALUES (1,10,100),(2,20,200),(3,10,50)",
                "INSERT INTO aux.customers VALUES (10,'ann'),(20,'bob')",
            ],
            &[
                // Join across the two attached databases.
                "SELECT c.name, sum(o.amt) FROM main.orders o JOIN aux.customers c ON o.cust = c.id \
                 GROUP BY c.id ORDER BY c.name",
                "SELECT o.id FROM main.orders o WHERE o.cust IN (SELECT id FROM aux.customers) ORDER BY o.id",
            ],
            "attach_cross_db_join",
        )
        .await;
    });
}

#[test]
fn attach_detach() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "ATTACH DATABASE ':memory:' AS aux",
                "CREATE TABLE aux.t (x INTEGER)",
                "INSERT INTO aux.t VALUES (1),(2)",
                "DETACH DATABASE aux",
                // The connection must stay fully usable after DETACH (it used to
                // fail every later statement with "callback requested query abort").
                "CREATE TABLE main.after (x INTEGER)",
                "INSERT INTO main.after VALUES (3)",
                "ATTACH DATABASE ':memory:' AS aux",
                "CREATE TABLE aux.t2 (y INTEGER)",
                "INSERT INTO aux.t2 VALUES (4)",
                "DETACH DATABASE aux",
                "DETACH DATABASE aux", // no longer attached -> error on both
            ],
            &[
                // After DETACH, aux.t is gone -> error on both.
                "SELECT * FROM aux.t",
                "SELECT 'after-detach'",
                "SELECT x FROM main.after",
            ],
            "attach_detach",
        )
        .await;
    });
}

#[test]
fn detach_refused_inside_a_transaction_that_uses_it() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "ATTACH DATABASE ':memory:' AS aux",
                "CREATE TABLE aux.t (x INTEGER)",
                "BEGIN",
                "INSERT INTO aux.t VALUES (1)",
                "DETACH DATABASE aux", // "database aux is locked" on both
                "COMMIT",
                "DETACH DATABASE aux",
            ],
            &["SELECT 'detached-after-commit'", "SELECT * FROM aux.t"],
            "detach_refused_inside_a_transaction_that_uses_it",
        )
        .await;
    });
}

// File-backed main and attached databases: DETACH closes the attached file
// cleanly, its rows stay readable by stock, and the main connection keeps
// working and closes without error.
#[test]
fn detach_file_backed_keeps_connection_and_data() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let main_path = dir.path().join("main.db");
        let aux_path = dir.path().join("aux.db");
        let f = Connection::open(main_path.to_str().expect("utf8"))
            .await
            .expect("open frank");
        f.execute(&format!(
            "ATTACH DATABASE '{}' AS aux",
            aux_path.to_str().expect("utf8")
        ))
        .await
        .expect("attach");
        f.execute("CREATE TABLE aux.t (x INTEGER)")
            .await
            .expect("create");
        f.execute("INSERT INTO aux.t VALUES (1), (2), (3)")
            .await
            .expect("insert");
        f.execute("DETACH DATABASE aux").await.expect("detach");
        f.execute("CREATE TABLE main.m (y INTEGER)")
            .await
            .expect("main still usable after DETACH");
        assert_eq!(
            frank_rows(&f, "SELECT count(*) FROM main.m").await,
            Ok(vec![vec!["0".to_owned()]])
        );
        f.close().await.expect("close after DETACH");

        let stock = rusqlite::Connection::open(&aux_path).expect("stock open aux");
        assert_eq!(
            sqlite_rows(&stock, "SELECT sum(x) FROM t"),
            Ok(vec![vec!["6".to_owned()]])
        );
        assert_eq!(
            sqlite_rows(&stock, "PRAGMA integrity_check"),
            Ok(vec![vec!["'ok'".to_owned()]])
        );
    });
}

/// bd-51f3e: one UPDATE or DELETE whose target is written `temp.X`.
struct TempTargetCase {
    /// Run after [`TEMP_TARGET_SETUP`].
    setup: &'static [&'static str],
    sql: &'static str,
    /// Stock's refusal; `None` when the statement runs.
    refused: Option<&'static str>,
    /// Read after the statement, on both engines.
    check: &'static str,
}

const TEMP_TARGET_SETUP: &[&str] = &["CREATE TABLE t(a)", "INSERT INTO t VALUES (5)"];

const TEMP_TARGET_BOTH: &str =
    "SELECT (SELECT group_concat(a) FROM main.t), (SELECT group_concat(b) FROM temp.t)";

const TEMP_TARGET_CASES: &[TempTargetCase] = &[
    // TEMP has no t: stock refuses, and MAIN's t keeps its row.
    TempTargetCase {
        setup: &[],
        sql: "UPDATE temp.t SET a = 9",
        refused: Some("no such table: temp.t"),
        check: "SELECT a FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "DELETE FROM temp.t",
        refused: Some("no such table: temp.t"),
        check: "SELECT count(*) FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "DELETE FROM temp.t WHERE a = 5",
        refused: Some("no such table: temp.t"),
        check: "SELECT count(*) FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "DELETE FROM TEMP.t",
        refused: Some("no such table: TEMP.t"),
        check: "SELECT count(*) FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "UPDATE temp.t SET a = 9 RETURNING a",
        refused: Some("no such table: temp.t"),
        check: "SELECT a FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "DELETE FROM temp.t RETURNING a",
        refused: Some("no such table: temp.t"),
        check: "SELECT count(*) FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "WITH c AS (SELECT 1) DELETE FROM temp.t",
        refused: Some("no such table: temp.t"),
        check: "SELECT count(*) FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "UPDATE OR REPLACE temp.t SET a = 9",
        refused: Some("no such table: temp.t"),
        check: "SELECT a FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "UPDATE temp.t SET a = 9 WHERE a IN (SELECT a FROM main.t)",
        refused: Some("no such table: temp.t"),
        check: "SELECT a FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "UPDATE temp.t SET a = 9 FROM (SELECT 1)",
        refused: Some("no such table: temp.t"),
        check: "SELECT a FROM main.t",
    },
    // A TEMP view keeps its own refusal.
    TempTargetCase {
        setup: &["CREATE VIEW temp.tv AS SELECT a FROM main.t"],
        sql: "DELETE FROM temp.tv",
        refused: Some("cannot modify tv because it is a view"),
        check: "SELECT count(*) FROM main.t",
    },
    // Controls: a TEMP table of the name takes the write and MAIN's is
    // untouched; a TEMP-only table, `main.t` and a bare `t` still run.
    TempTargetCase {
        setup: &["CREATE TEMP TABLE t(b)", "INSERT INTO temp.t VALUES (6)"],
        sql: "DELETE FROM temp.t",
        refused: None,
        check: TEMP_TARGET_BOTH,
    },
    TempTargetCase {
        setup: &["CREATE TEMP TABLE t(b)", "INSERT INTO temp.t VALUES (6)"],
        sql: "UPDATE temp.t SET b = 7",
        refused: None,
        check: TEMP_TARGET_BOTH,
    },
    TempTargetCase {
        setup: &["CREATE TEMP TABLE u(x)", "INSERT INTO u VALUES (1)"],
        sql: "UPDATE temp.u SET x = 2",
        refused: None,
        check: "SELECT x FROM u",
    },
    TempTargetCase {
        setup: &[],
        sql: "UPDATE main.t SET a = 8",
        refused: None,
        check: "SELECT a FROM main.t",
    },
    TempTargetCase {
        setup: &[],
        sql: "DELETE FROM t",
        refused: None,
        check: "SELECT count(*) FROM main.t",
    },
];

/// Stock's message alone: rusqlite renders a prepare error that carries an
/// offset as "MSG in SQL at offset N".
fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

/// Prepares and steps `sql` to the end on stock.
fn stock_dml(conn: &rusqlite::Connection, sql: &str) -> Result<(), String> {
    let mut statement = conn.prepare(sql).map_err(stock_message)?;
    let mut rows = statement.raw_query();
    while rows.next().map_err(stock_message)?.is_some() {}
    Ok(())
}

/// Runs `sql` on fsqlite through `execute`, or through `prepare` then the
/// prepared statement's `execute` (a refusal at either step counts: what is
/// checked is the message and that nothing was written).
async fn frank_dml(f: &Connection, sql: &str, prepared: bool) -> Result<(), String> {
    if prepared {
        let statement = f.prepare(sql).await.map_err(|e| e.to_string())?;
        statement
            .execute()
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    } else {
        f.execute(sql).await.map(|_| ()).map_err(|e| e.to_string())
    }
}

/// bd-51f3e: an UPDATE or DELETE of `temp.X` when TEMP has no table X is
/// refused with stock's "no such table: temp.X" (the qualifier as written)
/// and leaves MAIN's X as it was, in memory and on disk, ad hoc and prepared.
/// It used to update or delete MAIN's rows. The controls (a real TEMP X, a
/// TEMP-only table, `main.t`, a bare `t`) must keep writing the table they
/// name. Every expectation is also checked against rusqlite live.
#[test]
fn temp_qualified_update_delete_never_write_main_bd_51f3e() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut failures = Vec::new();
        for (index, case) in TEMP_TARGET_CASES.iter().enumerate() {
            let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
            for statement in TEMP_TARGET_SETUP.iter().chain(case.setup) {
                r.execute_batch(statement).unwrap_or_else(|e| {
                    panic!("bd-51f3e stock setup `{statement}` for `{}`: {e}", case.sql)
                });
            }
            let stock = stock_dml(&r, case.sql);
            let expected = case
                .refused
                .map_or(Ok(()), |message| Err(message.to_owned()));
            if stock != expected {
                failures.push(format!(
                    "STOCK DRIFT `{}`: stock {stock:?}, keeper pins {expected:?}",
                    case.sql
                ));
            }
            let stock_check = sqlite_rows(&r, case.check);
            for (mode, prepared, on_disk) in [
                ("memory/adhoc", false, false),
                ("memory/prepared", true, false),
                ("file/adhoc", false, true),
                ("file/prepared", true, true),
            ] {
                let path = if on_disk {
                    dir.path()
                        .join(format!("bd_51f3e_{index}_{prepared}.db"))
                        .to_str()
                        .expect("utf8")
                        .to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let f = Connection::open(&path).await.expect("open frank");
                for statement in TEMP_TARGET_SETUP.iter().chain(case.setup) {
                    f.execute(statement).await.unwrap_or_else(|e| {
                        panic!("bd-51f3e setup `{statement}` for `{}`: {e}", case.sql)
                    });
                }
                let outcome = frank_dml(&f, case.sql, prepared).await;
                let check = frank_rows(&f, case.check).await;
                if outcome != stock || check != stock_check {
                    failures.push(format!(
                        "{mode} `{}`\n  frank: {outcome:?} then {check:?}\n  stock: {stock:?} then {stock_check:?}",
                        case.sql
                    ));
                }
            }
        }
        assert!(
            failures.is_empty(),
            "bd-51f3e: {} failure(s) over {} statements x 4 modes\n{}",
            failures.len(),
            TEMP_TARGET_CASES.len(),
            failures.join("\n")
        );
    });
}
