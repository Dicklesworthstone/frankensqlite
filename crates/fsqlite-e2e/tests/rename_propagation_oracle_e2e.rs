//! bd-pyh85 — Oracle-parity e2e: ALTER TABLE RENAME propagation vs rusqlite.
//!
//! Since SQLite 3.25, RENAME TABLE / RENAME COLUMN rewrites references in
//! dependent schema objects: foreign keys, indexes, views, triggers, and CHECK
//! constraints. These verify (against rusqlite) that the dependents keep working
//! after a rename — proving the references were rewritten, not just that the
//! rename itself succeeded. DML is autocommit; scenarios assert per-statement
//! agreement then compare query results.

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
fn rename_table_basic() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE old_t (id INTEGER PRIMARY KEY, v TEXT)",
                "INSERT INTO old_t VALUES (1,'a'),(2,'b')",
                "ALTER TABLE old_t RENAME TO new_t",
                "INSERT INTO new_t VALUES (3,'c')",
            ],
            &[
                "SELECT id, v FROM new_t ORDER BY id",
                "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='old_t'",
                "SELECT name FROM sqlite_master WHERE type='table' AND name='new_t'",
            ],
            "rename_table_basic",
        )
        .await;
    });
}

#[test]
fn rename_column_basic_and_index() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, old_name TEXT, qty INTEGER)",
                "CREATE INDEX idx_old ON t(old_name)",
                "INSERT INTO t VALUES (1,'a',10),(2,'b',20)",
                "ALTER TABLE t RENAME COLUMN old_name TO new_name",
            ],
            &[
                "SELECT id, new_name, qty FROM t ORDER BY id",
                // The index over the renamed column must still resolve.
                "PRAGMA index_info(idx_old)",
                "SELECT id FROM t WHERE new_name = 'b'",
            ],
            "rename_column_basic_and_index",
        )
        .await;
    });
}

#[test]
fn rename_table_rewrites_fk_reference() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
                "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
                "INSERT INTO parent VALUES (1),(2)",
                "INSERT INTO child VALUES (10,1)",
                // Rename the parent: the child's FK reference must be rewritten.
                "ALTER TABLE parent RENAME TO parent2",
                "INSERT INTO child VALUES (11,2)", // still valid against parent2
                "INSERT INTO child VALUES (12,99)", // still enforced -> violation error
            ],
            &[
                "SELECT id, pid FROM child ORDER BY id",
                "SELECT count(*) FROM parent2",
            ],
            "rename_table_rewrites_fk_reference",
        )
        .await;
    });
}

#[test]
fn rename_column_rewrites_view() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, amount INTEGER)",
                "CREATE VIEW v AS SELECT id, amount FROM t WHERE amount > 5",
                "INSERT INTO t VALUES (1,10),(2,3),(3,20)",
                // Renaming a column referenced by a view must rewrite the view body.
                "ALTER TABLE t RENAME COLUMN amount TO amt",
            ],
            &[
                "SELECT id, amount FROM v ORDER BY id", // view still exposes 'amount' alias
                "SELECT id, amt FROM t ORDER BY id",
            ],
            "rename_column_rewrites_view",
        )
        .await;
    });
}

#[test]
fn rename_column_rewrites_trigger() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, val INTEGER)",
                "CREATE TABLE log (v INTEGER)",
                "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO log(v) VALUES (NEW.val); END",
                // Rename the column the trigger references via NEW.val.
                "ALTER TABLE t RENAME COLUMN val TO value",
                "INSERT INTO t VALUES (1, 42),(2, 7)",
            ],
            &["SELECT v FROM log ORDER BY v"], // trigger still logs the renamed column's value
            "rename_column_rewrites_trigger",
        )
        .await;
    });
}

#[test]
fn rename_column_rewrites_check() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, qty INTEGER CHECK (qty >= 0))",
                "INSERT INTO t VALUES (1, 5)",
                "ALTER TABLE t RENAME COLUMN qty TO quantity",
                "INSERT INTO t VALUES (2, 10)", // ok
                "INSERT INTO t VALUES (3, -1)", // CHECK (now on 'quantity') still enforced -> error
            ],
            &["SELECT id, quantity FROM t ORDER BY id"], // 1 and 2
            "rename_column_rewrites_check",
        )
        .await;
    });
}

/// bd-29wxe: RENAME TO renames the table qualifier of every column reference
/// in the table's CHECKs and its partial indexes' WHERE, whatever its schema
/// prefix, and quotes the new name. Left stale, the CHECK stops rejecting rows
/// and the partial index stops matching them. Under `legacy_alter_table` stock
/// leaves the text alone and refuses the rename instead. Every statement must
/// agree with stock on its outcome and its exact message.
#[test]
fn rename_table_rewrites_self_qualified_check_and_partial_index() {
    asupersync::test_utils::run_test(|| async {
        let stmts = [
            "CREATE TABLE u(a, b, CHECK (u.a > 0 AND \"U\".a < 100), CHECK (main.u.b <> 7))",
            "CREATE INDEX u_part ON u(b) WHERE u.a > 1",
            "CREATE TABLE r3(x CHECK (temp.r3.x <> 0), y)",
            // A column named like the table keeps its name.
            "CREATE TABLE c(c, CHECK (c.c > 0))",
            // Control: another table's own qualifiers are not touched.
            "CREATE TABLE other(a CHECK (other.a > 0), b)",
            "CREATE INDEX other_part ON other(b) WHERE other.a > 2",
            "INSERT INTO u VALUES (1, 10), (2, 20), (5, 30)",
            "INSERT INTO other VALUES (1, 1), (3, 3)",
            "ALTER TABLE u RENAME TO uu",
            "ALTER TABLE r3 RENAME TO \"r 4\"",
            "ALTER TABLE c RENAME TO c2",
            "INSERT INTO uu VALUES (0, 1)",
            "INSERT INTO uu VALUES (500, 1)",
            "INSERT INTO uu VALUES (3, 7)",
            "INSERT INTO uu VALUES (3, 40)",
            "INSERT INTO \"r 4\" VALUES (0, 1)",
            "INSERT INTO \"r 4\" VALUES (1, 1)",
            "INSERT INTO c2 VALUES (0)",
            "INSERT INTO c2 VALUES (4)",
            "INSERT INTO other VALUES (0, 0)",
            "CREATE TEMP TABLE tq(z CHECK (tq.z > 0), w)",
            "CREATE INDEX temp.tq_part ON tq(w) WHERE tq.z > 5",
            "ALTER TABLE tq RENAME TO tq2",
            "INSERT INTO tq2 VALUES (0, 1)",
            "INSERT INTO tq2 VALUES (9, 1)",
            "INSERT INTO tq2 VALUES (3, 2)",
            "PRAGMA legacy_alter_table = ON",
            "CREATE TABLE lg(a CHECK (lg.a > 0))",
            "ALTER TABLE lg RENAME TO lg2",
            "CREATE TABLE ln(x CHECK (main.ln.x > 0))",
            "ALTER TABLE ln RENAME TO ln2",
            "CREATE TABLE li(a, b)",
            "CREATE INDEX li_part ON li(b) WHERE \"LI\".a > 0",
            "ALTER TABLE li RENAME TO li2",
            // Control: unqualified references rename fine in legacy mode.
            "CREATE TABLE lok(a CHECK (a > 0), b)",
            "CREATE INDEX lok_part ON lok(b) WHERE a > 0",
            "ALTER TABLE lok RENAME TO lok2",
        ];
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        let mut mismatches = Vec::new();
        let mut failures = 0_usize;
        for s in stmts {
            let frank = f.execute(s).await.map(|_| ()).map_err(|e| e.to_string());
            let csql = r.execute_batch(s).map_err(|e| e.to_string());
            failures += usize::from(csql.is_err());
            if frank != csql {
                mismatches.push(format!("`{s}`\n  frank: {frank:?}\n  csql:  {csql:?}"));
            }
        }
        assert_eq!(failures, 10, "the scenario must keep its 10 stock failures");
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
        for q in [
            "SELECT a, b FROM uu ORDER BY a, b",
            "SELECT b FROM uu WHERE a > 1 ORDER BY b",
            "SELECT b FROM other WHERE a > 2 ORDER BY b",
            "SELECT z, w FROM tq2 ORDER BY z",
            "SELECT w FROM tq2 WHERE z > 5",
            "SELECT * FROM c2",
            "PRAGMA integrity_check",
            "SELECT name, sql FROM sqlite_master ORDER BY name",
            "SELECT name, sql FROM sqlite_temp_master ORDER BY name",
        ] {
            assert_eq!(frank_rows(&f, q).await, sqlite_rows(&r, q), "{q}");
        }
    });
}

/// bd-29wxe: stock resolves CHECKs and partial-index WHERE when it loads a
/// schema, so a qualifier left naming the old table makes the whole file
/// unreadable ("malformed database schema"). FrankenSQLite renames the table,
/// writes rows on both sides of the rename, and closes; stock must then open
/// the file, find both indexes consistent, and enforce the renamed CHECK, and
/// a FrankenSQLite reopen must agree.
#[test]
fn rename_table_self_qualifiers_leave_a_stock_readable_file() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::TempDir::new().expect("tempdir");
        let db_path = dir.path().join("bd_29wxe_rename.db");
        let path_str = db_path.to_string_lossy().into_owned();
        {
            let conn = Connection::open(path_str.clone())
                .await
                .expect("open frank");
            for stmt in [
                "CREATE TABLE u(a, b, CHECK (u.a > 0))",
                "CREATE INDEX u_part ON u(b) WHERE u.a > 1",
                "INSERT INTO u VALUES (1, 10), (2, 20), (5, 30)",
                "ALTER TABLE u RENAME TO uu",
                "INSERT INTO uu VALUES (3, 40), (1, 50)",
            ] {
                conn.execute(stmt).await.expect("frank statement");
            }
            let refused = conn
                .execute("INSERT INTO uu VALUES (0, 60)")
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            assert_eq!(refused, Err("CHECK constraint failed: uu".to_owned()));
            conn.close().await.expect("await frank close");
        }

        let stock = rusqlite::Connection::open(&db_path).expect("stock reopen");
        let master = sqlite_rows(&stock, "SELECT name, sql FROM sqlite_master ORDER BY name")
            .expect("stock must load the renamed schema");
        assert_eq!(
            master,
            [
                vec![
                    "'u_part'".to_owned(),
                    "'CREATE INDEX u_part ON \"uu\"(b) WHERE \"uu\".a > 1'".to_owned(),
                ],
                vec![
                    "'uu'".to_owned(),
                    "'CREATE TABLE \"uu\"(a, b, CHECK (\"uu\".a > 0))'".to_owned(),
                ],
            ]
        );
        let indexed = "SELECT b FROM uu INDEXED BY u_part WHERE a > 1 ORDER BY b";
        let expected_indexed = vec![
            vec!["20".to_owned()],
            vec!["30".to_owned()],
            vec!["40".to_owned()],
        ];
        assert_eq!(sqlite_rows(&stock, indexed), Ok(expected_indexed.clone()));
        assert_eq!(
            sqlite_rows(&stock, "PRAGMA integrity_check"),
            Ok(vec![vec!["'ok'".to_owned()]])
        );
        assert_eq!(
            stock
                .execute_batch("INSERT INTO uu VALUES (0, 60)")
                .map_err(|e| e.to_string()),
            Err("CHECK constraint failed: uu".to_owned())
        );
        drop(stock);

        let reopened = Connection::open(path_str).await.expect("frank reopen");
        assert_eq!(
            frank_rows(&reopened, "SELECT b FROM uu WHERE a > 1 ORDER BY b").await,
            Ok(expected_indexed)
        );
        assert_eq!(
            frank_rows(&reopened, "PRAGMA integrity_check").await,
            Ok(vec![vec!["'ok'".to_owned()]])
        );
        reopened.close().await.expect("await frank close");
    });
}
