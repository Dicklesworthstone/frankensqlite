//! Differential oracle tests for `bd-gqg6d`: same-name `TEMP` and `main`
//! triggers must coexist across schema indexing, DDL (`DROP TRIGGER`,
//! `DROP TABLE`), savepoint rollbacks, file-backed schema reloads, and
//! `PRAGMA recursive_triggers = OFF` re-entry checks, matching live bundled
//! SQLite (`rusqlite`).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn run_async<T>(fut: impl std::future::Future<Output = T>) -> T {
    asupersync::runtime::RuntimeBuilder::current_thread()
        .blocking_threads(1, 2)
        .build()
        .expect("runtime")
        .block_on(fut)
}

#[derive(Debug, Clone, PartialEq)]
enum OracleVal {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn fsqlite_rows(conn: &Connection, sql: &str) -> Vec<Vec<OracleVal>> {
    run_async(conn.query(sql))
        .unwrap_or_else(|e| panic!("fsqlite query `{sql}` failed: {e}"))
        .into_iter()
        .map(|row| {
            row.values()
                .iter()
                .map(|v| match v {
                    SqliteValue::Null => OracleVal::Null,
                    SqliteValue::Integer(i) => OracleVal::Int(*i),
                    SqliteValue::Float(f) => OracleVal::Real(*f),
                    SqliteValue::Text(s) => OracleVal::Text(s.to_string()),
                    SqliteValue::Blob(b) => OracleVal::Blob(b.to_vec()),
                })
                .collect()
        })
        .collect()
}

fn rusqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<OracleVal>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("rusqlite prepare `{sql}` failed: {e}"));
    let col_count = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(col_count);
        for i in 0..col_count {
            let v = match row.get_ref(i)? {
                rusqlite::types::ValueRef::Null => OracleVal::Null,
                rusqlite::types::ValueRef::Integer(n) => OracleVal::Int(n),
                rusqlite::types::ValueRef::Real(f) => OracleVal::Real(f),
                rusqlite::types::ValueRef::Text(bytes) => {
                    OracleVal::Text(String::from_utf8_lossy(bytes).into_owned())
                }
                rusqlite::types::ValueRef::Blob(bytes) => OracleVal::Blob(bytes.to_vec()),
            };
            out.push(v);
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("rusqlite query `{sql}` failed: {e}"))
    .map(|r| r.expect("rusqlite row"))
    .collect()
}

fn exec_both(fconn: &Connection, rconn: &rusqlite::Connection, sql: &str) {
    let fres = run_async(fconn.execute(sql));
    let rres = rconn.execute_batch(sql);
    assert_eq!(
        fres.is_ok(),
        rres.is_ok(),
        "status mismatch for `{sql}`: fsqlite={fres:?}, rusqlite={rres:?}"
    );
}

#[test]
fn bd_gqg6d_repro_same_name_temp_and_main_trigger_drop_qualified() {
    let fconn = run_async(Connection::open(":memory:")).expect("open fsqlite");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");

    for sql in [
        "CREATE TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TABLE lg(tag, id);",
        "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v > 2 BEGIN INSERT INTO lg VALUES (1, NEW.id); END;",
        "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s WHEN NEW.v < 2 BEGIN INSERT INTO lg VALUES (21, NEW.id); END;",
        "INSERT INTO s(v) VALUES (1), (3);",
    ] {
        exec_both(&fconn, &rconn, sql);
    }
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "both main.t1 and temp.t1 must fire before DROP"
    );

    // Trigger validate_schema_index via unrelated DDL while BOTH main.t1 and
    // temp.t1 coexist (previously panicked with `triggers_by_name size mismatch`),
    // then run the exact bd-gqg6d DROP TRIGGER main.t1 sequence.
    exec_both(&fconn, &rconn, "CREATE TABLE scratch(x);");
    exec_both(&fconn, &rconn, "DROP TABLE scratch;");
    exec_both(&fconn, &rconn, "DROP TRIGGER main.t1;");
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (0), (5);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "temp.t1 must remain active after DROP TRIGGER main.t1"
    );

    // Dropping main.t1 a second time fails, while dropping temp.t1 succeeds.
    exec_both(&fconn, &rconn, "DROP TRIGGER main.t1;");
    exec_both(&fconn, &rconn, "DROP TRIGGER temp.t1;");
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (0), (5);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "neither trigger may fire after both are dropped"
    );
    exec_both(&fconn, &rconn, "DROP TRIGGER IF EXISTS t1;");
    exec_both(&fconn, &rconn, "DROP TRIGGER t1;");
}

#[test]
fn bd_gqg6d_unqualified_drop_trigger_drops_temp_before_main_and_if_not_exists_is_scoped() {
    let fconn = run_async(Connection::open(":memory:")).expect("open fsqlite");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");

    for sql in [
        "CREATE TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TABLE lg(tag, id);",
        "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v > 2 BEGIN INSERT INTO lg VALUES ('main', NEW.id); END;",
        "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s WHEN NEW.v < 2 BEGIN INSERT INTO lg VALUES ('temp', NEW.id); END;",
        // IF NOT EXISTS is scoped per namespace: main.t1 and temp.t1 both exist.
        "CREATE TRIGGER IF NOT EXISTS t1 AFTER INSERT ON s BEGIN INSERT INTO lg VALUES ('dup_main', NEW.id); END;",
        "CREATE TEMP TRIGGER IF NOT EXISTS t1 AFTER INSERT ON main.s BEGIN INSERT INTO lg VALUES ('dup_temp', NEW.id); END;",
        // Duplicate without IF NOT EXISTS must error in each scope.
        "CREATE TRIGGER t1 AFTER INSERT ON s BEGIN INSERT INTO lg VALUES ('err_main', NEW.id); END;",
        "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s BEGIN INSERT INTO lg VALUES ('err_temp', NEW.id); END;",
        "INSERT INTO s(v) VALUES (1), (5);",
    ] {
        exec_both(&fconn, &rconn, sql);
    }
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
    );

    // Unqualified DROP TRIGGER t1 must drop TEMP first, leaving main.t1 intact.
    exec_both(&fconn, &rconn, "DROP TRIGGER t1;");
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (1), (5);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "first unqualified DROP TRIGGER t1 must drop temp.t1 and keep main.t1"
    );

    // Second unqualified DROP TRIGGER t1 drops main.t1.
    exec_both(&fconn, &rconn, "DROP TRIGGER t1;");
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (1), (5);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "second unqualified DROP TRIGGER t1 must drop main.t1"
    );
}

#[test]
fn bd_gqg6d_savepoint_rollback_and_file_reload_preserve_same_name_triggers() {
    let dir = tempfile::tempdir().expect("tempdir");
    let fpath = dir.path().join("fsqlite_scoped_triggers.db");
    let rpath = dir.path().join("rusqlite_scoped_triggers.db");

    let fconn = run_async(Connection::open(fpath.to_string_lossy().into_owned())).expect("open f1");
    let rconn = rusqlite::Connection::open(&rpath).expect("open r1");

    for sql in [
        "CREATE TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TABLE lg(tag, id);",
        "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v > 2 BEGIN INSERT INTO lg VALUES ('main', NEW.id); END;",
        "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s WHEN NEW.v < 2 BEGIN INSERT INTO lg VALUES ('temp', NEW.id); END;",
    ] {
        exec_both(&fconn, &rconn, sql);
    }

    // Exercise restore_snapshot (ROLLBACK TO SAVEPOINT) while both main.t1 and
    // temp.t1 exist in the snapshot.
    for sql in [
        "BEGIN;",
        "SAVEPOINT sp;",
        "DROP TRIGGER main.t1;",
        "CREATE TRIGGER extra AFTER INSERT ON s BEGIN INSERT INTO lg VALUES ('extra', NEW.id); END;",
        "ROLLBACK TO sp;",
        "RELEASE sp;",
        "COMMIT;",
    ] {
        exec_both(&fconn, &rconn, sql);
    }

    // Mutate schema from a peer connection so fconn's next statement runs
    // reload_memdb_from_txn_with_mode while keeping its connection-local TEMP t1.
    let fpeer = run_async(Connection::open(fpath.to_string_lossy().into_owned())).expect("open f2");
    let rpeer = rusqlite::Connection::open(&rpath).expect("open r2");
    exec_both(&fpeer, &rpeer, "CREATE TABLE other(x INTEGER);");
    drop(rpeer);
    run_async(fpeer.close()).expect("close f2");

    // Next statement on fconn triggers schema reload + validate_schema_index
    // with both main.t1 (reloaded from sqlite_master) and temp.t1 (preserved).
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (1), (5);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        "both main.t1 and temp.t1 must survive savepoint rollback and peer-induced reload"
    );

    // Follow-up DDL after reload must also keep schema indices valid.
    exec_both(&fconn, &rconn, "DROP TRIGGER t1;");
    exec_both(&fconn, &rconn, "INSERT INTO s(v) VALUES (1), (6);");
    assert_eq!(
        fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
        rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;"),
    );
    run_async(fconn.close()).expect("close f1");
}

#[test]
fn bd_gqg6d_same_name_temp_trigger_body_fires_main_trigger_when_recursive_off() {
    let fconn = run_async(Connection::open(":memory:")).expect("open fsqlite");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");

    for sql in [
        "PRAGMA recursive_triggers = OFF;",
        "CREATE TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TABLE lg(tag, id);",
        "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v > 2 BEGIN INSERT INTO lg VALUES (1, NEW.id); END;",
        // temp.t1 inserts both a row matching main.t1 (v=5) and a row matching
        // temp.t1 itself (v=0): main.t1 MUST fire because it is a distinct
        // trigger in main, while temp.t1 MUST NOT re-enter itself.
        "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s WHEN NEW.v < 2 BEGIN \
            INSERT INTO lg VALUES (21, NEW.id); \
            INSERT INTO s(v) VALUES (5); \
            INSERT INTO s(v) VALUES (0); \
         END;",
        "INSERT INTO s(v) VALUES (1);",
    ] {
        exec_both(&fconn, &rconn, sql);
    }

    let frows = fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;");
    let rrows = rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;");
    assert_eq!(
        frows, rrows,
        "temp.t1 must allow main.t1 to fire while still suppressing self-reentry under recursive_triggers=OFF"
    );
    assert_eq!(
        frows,
        vec![
            vec![OracleVal::Int(21), OracleVal::Int(1)],
            vec![OracleVal::Int(1), OracleVal::Int(2)],
        ]
    );
}

#[test]
fn bd_gqg6d_drop_main_table_preserves_temp_trigger_on_shadowing_temp_table() {
    let fconn = run_async(Connection::open(":memory:")).expect("open fsqlite");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");

    for sql in [
        "CREATE TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TEMP TABLE s(id INTEGER PRIMARY KEY, v);",
        "CREATE TABLE lg(tag, id);",
        "CREATE TRIGGER tr AFTER INSERT ON main.s BEGIN INSERT INTO lg VALUES ('main', NEW.id); END;",
        "CREATE TEMP TRIGGER tr AFTER INSERT ON temp.s BEGIN INSERT INTO lg VALUES ('temp', NEW.id); END;",
        "DROP TABLE main.s;",
        "INSERT INTO temp.s(v) VALUES (10);",
    ] {
        exec_both(&fconn, &rconn, sql);
    }

    let frows = fsqlite_rows(&fconn, "SELECT tag, id FROM lg ORDER BY rowid;");
    let rrows = rusqlite_rows(&rconn, "SELECT tag, id FROM lg ORDER BY rowid;");
    assert_eq!(
        frows, rrows,
        "DROP TABLE main.s must preserve temp trigger bound to temp.s"
    );
    assert_eq!(
        frows,
        vec![vec![OracleVal::Text("temp".to_owned()), OracleVal::Int(1)]]
    );
}
