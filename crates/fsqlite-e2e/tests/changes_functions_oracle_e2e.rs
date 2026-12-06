//! bd-rox2z — Oracle-parity e2e: changes() / total_changes() vs rusqlite.
//!
//! `changes()` returns the number of rows the most recent INSERT/UPDATE/DELETE
//! modified; `total_changes()` accumulates them over the connection's life.
//! SQLite counts rows matched by an UPDATE/DELETE (even a value-preserving
//! UPDATE), a multi-row INSERT counts every row, an UPDATE/DELETE matching no
//! rows yields 0, and INSERT OR REPLACE counts the inserted row. A trailing
//! SELECT does not reset the counter, so each scenario runs its DML last and
//! reads the counter as a query. Compared against rusqlite.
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
fn changes_after_multirow_insert() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30)",
            ],
            &[
                "SELECT changes()",       // 3
                "SELECT total_changes()", // 3
            ],
            "changes_after_multirow_insert",
        )
        .await;
    });
}

#[test]
fn changes_after_update_n() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30),(4,40)",
                "UPDATE t SET v = 0 WHERE v >= 30", // matches id3,id4
            ],
            &["SELECT changes()"], // 2
            "changes_after_update_n",
        )
        .await;
    });
}

#[test]
fn changes_after_delete_n() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30),(4,40)",
                "DELETE FROM t WHERE v < 25", // matches id1,id2
            ],
            &["SELECT changes()", "SELECT count(*) FROM t"], // 2, 2
            "changes_after_delete_n",
        )
        .await;
    });
}

#[test]
fn changes_after_delete_all() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30)",
                "DELETE FROM t",
            ],
            &["SELECT changes()"], // 3
            "changes_after_delete_all",
        )
        .await;
    });
}

#[test]
fn changes_zero_when_no_match() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20)",
                "UPDATE t SET v = 99 WHERE v = 999", // matches nothing
            ],
            &["SELECT changes()"], // 0
            "changes_zero_when_no_match",
        )
        .await;
    });
}

#[test]
fn total_changes_accumulates() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20),(3,30)", // +3
                "UPDATE t SET v = v WHERE 1",                // +3 (all rows matched)
                "DELETE FROM t WHERE id = 1",                // +1
            ],
            &[
                "SELECT changes()",       // 1 (last stmt = delete)
                "SELECT total_changes()", // 7
            ],
            "total_changes_accumulates",
        )
        .await;
    });
}

#[test]
fn changes_after_insert_or_replace() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t VALUES (1,10),(2,20)",
                "INSERT OR REPLACE INTO t VALUES (1, 99)", // replaces id1
            ],
            &["SELECT changes()", "SELECT v FROM t WHERE id = 1"], // 1, 99
            "changes_after_insert_or_replace",
        )
        .await;
    });
}

/// bd-uvjmi: DML on a view changes none of the view's own rows. Stock's
/// changes(), and sqlite3_changes() (which execute() returns), is 0 after an
/// INSERT, UPDATE or DELETE on a view, with or without RETURNING and whether
/// or not a row matched. The rows its INSTEAD OF triggers write still reach
/// total_changes(). fsqlite reported a count left over from the trigger bodies
/// or from the previous statement (3 for a view UPDATE that matched nothing).
/// The plain-table statements in between must keep their own counts, the
/// negative case for a fix that zeroes changes() everywhere. Every value is
/// pinned to stock's. Runs in memory and file-backed against live rusqlite.
#[test]
fn changes_after_instead_of_view_dml_bd_uvjmi() {
    asupersync::test_utils::run_test(|| async {
        let setup = [
            "CREATE TABLE base(id INTEGER PRIMARY KEY, a TEXT, b INT)",
            "INSERT INTO base VALUES (1,'x',10),(2,'y',20),(3,'z',30)",
            "CREATE TABLE log(ev TEXT)",
            "CREATE VIEW v AS SELECT id, a, b FROM base",
            "CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN \
             INSERT INTO base VALUES (new.id, new.a, new.b); INSERT INTO log VALUES ('i'); END",
            "CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN \
             UPDATE base SET a = new.a WHERE id = old.id; END",
            "CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN \
             DELETE FROM base WHERE id = old.id; END",
        ];
        // (DML, whether it returns rows, stock's changes(), stock's total_changes())
        let steps: [(&str, bool, &str, &str); 8] = [
            (
                "INSERT INTO v VALUES (4, 'w', 40), (5, 'v', 50)",
                false,
                "0",
                "7",
            ),
            ("UPDATE v SET a = 'u' WHERE id <= 3", false, "0", "10"),
            ("INSERT INTO base VALUES (9, 'n', 90)", false, "1", "11"),
            ("DELETE FROM v WHERE id >= 4", false, "0", "14"),
            ("UPDATE base SET b = b + 1", false, "3", "17"),
            ("UPDATE v SET a = 'q' WHERE id = 100", false, "0", "17"),
            ("DELETE FROM v WHERE id = 2 RETURNING id", true, "0", "18"),
            (
                "INSERT INTO v VALUES (6, 't', 60) RETURNING a",
                true,
                "0",
                "20",
            ),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            for s in setup {
                fconn
                    .execute(s)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
                rconn
                    .execute_batch(s)
                    .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
            }
            let mut mismatches = Vec::new();
            for (sql, returns_rows, changes, total) in steps {
                if returns_rows {
                    let stock =
                        sqlite_rows(&rconn, sql).unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
                    let frank = frank_rows(&fconn, sql)
                        .await
                        .unwrap_or_else(|e| panic!("frank `{sql}`: {e}"));
                    if frank != stock {
                        mismatches.push(format!("{sql}: rows frank {frank:?} stock {stock:?}"));
                    }
                } else {
                    let stock = rconn
                        .execute(sql, [])
                        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
                    let frank = fconn
                        .execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("frank `{sql}`: {e}"));
                    assert_eq!(stock.to_string(), changes, "stock execute() return: {sql}");
                    if frank != stock {
                        mismatches.push(format!("{sql}: execute() frank {frank} stock {stock}"));
                    }
                }
                let q = "SELECT changes(), total_changes()";
                let pinned = vec![vec![changes.to_owned(), total.to_owned()]];
                let stock = sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock: {e}"));
                assert_eq!(stock, pinned, "stock counters after `{sql}`");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank: {e}"));
                if frank != stock {
                    mismatches.push(format!("{sql}: counters frank {frank:?} stock {stock:?}"));
                }
            }
            // The prepared-statement lane routes view DML the same way.
            let sql = "UPDATE v SET a = 'p' WHERE id = 1";
            let stock = rconn
                .prepare(sql)
                .and_then(|mut stmt| stmt.execute([]))
                .unwrap_or_else(|e| panic!("stock prepared `{sql}`: {e}"));
            assert_eq!(stock, 0, "stock prepared execute() return: {sql}");
            let frank = fconn
                .prepare(sql)
                .await
                .unwrap_or_else(|e| panic!("frank prepare `{sql}`: {e}"))
                .execute()
                .await
                .unwrap_or_else(|e| panic!("frank prepared `{sql}`: {e}"));
            if frank != stock {
                mismatches.push(format!(
                    "prepared {sql}: execute() frank {frank} stock {stock}"
                ));
            }
            let q = "SELECT changes(), total_changes()";
            let stock = sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock: {e}"));
            assert_eq!(
                stock,
                vec![vec!["0".to_owned(), "21".to_owned()]],
                "stock counters after prepared `{sql}`"
            );
            let frank = frank_rows(&fconn, q)
                .await
                .unwrap_or_else(|e| panic!("frank: {e}"));
            if frank != stock {
                mismatches.push(format!(
                    "prepared {sql}: counters frank {frank:?} stock {stock:?}"
                ));
            }
            for q in [
                "SELECT id, a, b FROM base ORDER BY id",
                "SELECT count(*) FROM log",
            ] {
                let stock = sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                if frank != stock {
                    mismatches.push(format!("{q}: frank {frank:?} stock {stock:?}"));
                }
            }
            assert!(
                mismatches.is_empty(),
                "bd-uvjmi (file_backed={file_backed}):\n{}",
                mismatches.join("\n")
            );
        }
    });
}
