#![recursion_limit = "512"]

//! bd-gh-alter-rename-sqlite-sequence-gx6ds (GH #150): ALTER TABLE RENAME must
//! rewrite the on-disk sqlite_sequence row, not leave a stale entry.
//!
//! After `ALTER TABLE t RENAME TO t2`, the AUTOINCREMENT bookkeeping row in
//! sqlite_sequence must move from 't' to 't2' (C SQLite), so a later insert
//! continues the same sequence and a DROP removes the entry. fsqlite once left
//! the old 't' row behind (a second row appeared, and DROP orphaned it). This
//! keeper pins both scenarios against the rusqlite oracle.
//!
//! bd-nedk9 also covers TEMP sequence visibility, manual edits, allocation,
//! rollback and the connection-local lifetime of the table.

use fsqlite_core::connection::Connection;
use fsqlite_types::SqliteValue;

const RENAME_SCRIPT: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
    "INSERT INTO t(v) VALUES('a'),('b'),('c')",
    "ALTER TABLE t RENAME TO t2",
    "INSERT INTO t2(v) VALUES('d')",
];

const DROP_SCRIPT: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
    "INSERT INTO t(v) VALUES('a'),('b'),('c')",
    "ALTER TABLE t RENAME TO t2",
    "DROP TABLE t2",
];

fn oracle_seq_rows(script: &[&str]) -> Vec<(String, i64)> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for s in script {
        conn.execute(s, []).unwrap();
    }
    conn.prepare("SELECT name, seq FROM sqlite_sequence ORDER BY name")
        .unwrap()
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
        .unwrap()
        .map(Result::unwrap)
        .collect()
}

async fn fsqlite_seq_rows(script: &[&str]) -> Vec<(String, i64)> {
    let conn = Connection::open(":memory:").await.unwrap();
    for s in script {
        conn.execute(s).await.expect(s);
    }
    let rows = conn
        .query("SELECT name, seq FROM sqlite_sequence ORDER BY name")
        .await
        .expect("select sqlite_sequence");
    rows.iter()
        .map(|r| {
            match r.values() {
                [SqliteValue::Text(name), SqliteValue::Integer(seq)] => {
                    Some((name.as_ref().to_owned(), *seq))
                }
                _ => None,
            }
        })
        .collect::<Option<Vec<_>>>()
        .expect("every sequence row must contain a text name and integer counter")
}

#[test]
fn alter_rename_sqlite_sequence_matches_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        // Rename: only ('t2', 4) — the sequence moved and continued.
        let expected_rename = oracle_seq_rows(RENAME_SCRIPT);
        assert_eq!(
            expected_rename,
            vec![("t2".to_owned(), 4)],
            "oracle premise (rename)"
        );
        assert_eq!(
            fsqlite_seq_rows(RENAME_SCRIPT).await,
            expected_rename,
            "ALTER RENAME must move the sqlite_sequence row (no stale 't' entry)"
        );

        // Drop after rename: the entry is gone.
        let expected_drop = oracle_seq_rows(DROP_SCRIPT);
        assert_eq!(expected_drop, Vec::new(), "oracle premise (drop)");
        assert_eq!(
            fsqlite_seq_rows(DROP_SCRIPT).await,
            expected_drop,
            "DROP after RENAME must leave no orphan sqlite_sequence row"
        );
    });
}

async fn compare_rows(conn: &Connection, stock: &rusqlite::Connection, sql: &str) {
    use rusqlite::types::Value;

    let mut stmt = stock.prepare(sql).unwrap();
    let width = stmt.column_count();
    let expected = stmt
        .query_map([], |row| {
            (0..width)
                .map(|i| {
                    Ok(match row.get(i)? {
                        Value::Null => SqliteValue::Null,
                        Value::Integer(n) => SqliteValue::Integer(n),
                        Value::Real(n) => SqliteValue::Float(n),
                        Value::Text(s) => SqliteValue::from(s),
                        Value::Blob(bytes) => SqliteValue::from(bytes),
                    })
                })
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    let actual = conn.query(sql).await.expect(sql);
    assert_eq!(
        actual.iter().map(|r| r.values()).collect::<Vec<_>>(),
        expected,
        "{sql}"
    );
}

async fn run_both(conn: &Connection, stock: &rusqlite::Connection, sql: &str) {
    stock.execute_batch(sql).unwrap();
    conn.execute(sql).await.expect(sql);
}

#[test]
fn temp_autoincrement_sequence_shadows_main_and_tracks_ddl() {
    asupersync::test_utils::run_test(|| async {
        for temp_first in [false, true] {
            let conn = Connection::open(":memory:").await.unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let main = "CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT, v)";
            let temp = "CREATE TEMP TABLE Tp(id INTEGER PRIMARY KEY AUTOINCREMENT, v)";
            if temp_first {
                run_both(&conn, &stock, temp).await;
            }
            run_both(&conn, &stock, main).await;
            run_both(&conn, &stock, "INSERT INTO p(v) VALUES(0)").await;
            compare_rows(&conn, &stock, "SELECT * FROM sqlite_sequence").await;
            if !temp_first {
                run_both(&conn, &stock, temp).await;
            }
            let seq = "SELECT rowid, name, seq FROM temp.sqlite_sequence ORDER BY rowid";
            compare_rows(&conn, &stock, seq).await;
            compare_rows(&conn, &stock, "PRAGMA temp.table_info(sqlite_sequence)").await;
            let insert = "INSERT INTO tp(v) VALUES(1)";
            let prepared = conn.prepare(insert).await.unwrap();
            for seed in [
                None,
                Some("UPDATE temp.sqlite_sequence SET seq=9 WHERE name='Tp'"),
            ] {
                if let Some(sql) = seed {
                    run_both(&conn, &stock, sql).await;
                }
                stock.execute(insert, []).unwrap();
                prepared.execute().await.unwrap();
                compare_rows(&conn, &stock, "SELECT id FROM tp ORDER BY id").await;
                compare_rows(&conn, &stock, "SELECT * FROM sqlite_sequence").await;
                compare_rows(&conn, &stock, seq).await;
            }
            for sql in [
                "ALTER TABLE temp.tp RENAME TO renamed",
                "INSERT INTO renamed(v) VALUES(2)",
                "INSERT INTO p(v) VALUES(3)",
                "DROP TABLE renamed",
            ] {
                run_both(&conn, &stock, sql).await;
                compare_rows(&conn, &stock, seq).await;
                compare_rows(&conn, &stock, "SELECT * FROM main.sqlite_sequence").await;
            }
            compare_rows(&conn, &stock, "SELECT * FROM sqlite_sequence").await;
        }
    });
}

#[test]
fn temp_autoincrement_manual_seeds_and_rollback_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sequences.db");
        let path = path.to_str().unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let conn = Connection::open(path).await.unwrap();
        for sql in [
            "CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "INSERT INTO p DEFAULT VALUES",
            "CREATE TEMP TABLE Tp(id INTEGER PRIMARY KEY AUTOINCREMENT, v UNIQUE)",
            "CREATE TEMP TABLE other(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "INSERT INTO other DEFAULT VALUES",
        ] {
            run_both(&conn, &stock, sql).await;
        }
        let seq = "SELECT rowid, name, seq FROM temp.sqlite_sequence ORDER BY rowid";
        for sql in [
            "INSERT INTO tp(v) SELECT 7 WHERE 0",
            "DELETE FROM temp.sqlite_sequence WHERE name='Tp'",
            "INSERT INTO tp(v) SELECT 7 WHERE 0 ON CONFLICT(v) DO NOTHING",
            "INSERT INTO tp(v) VALUES(1),(2)",
            "SAVEPOINT before_seed",
            "UPDATE sqlite_sequence SET seq=50 WHERE name='Tp'",
            "INSERT INTO tp(v) VALUES(3)",
            "ROLLBACK TO before_seed",
            "RELEASE before_seed",
            "INSERT OR IGNORE INTO tp(v) VALUES(2),(3),(3)",
            "INSERT INTO tp(v) VALUES(3) ON CONFLICT(v) DO NOTHING",
            "INSERT INTO tp(v) VALUES(3) ON CONFLICT(v) DO UPDATE SET v=excluded.id",
            "INSERT OR IGNORE INTO tp(id,v) VALUES(99,1)",
            "DELETE FROM tp",
            "INSERT INTO temp.sqlite_sequence VALUES('Tp',100),('tp',200)",
            "UPDATE temp.sqlite_sequence SET seq='1e1' WHERE rowid=2",
            "INSERT INTO tp(v) SELECT 4",
            "DELETE FROM temp.sqlite_sequence WHERE name='Tp'",
            "INSERT INTO tp(v) VALUES(5)",
            "DELETE FROM tp",
            "DELETE FROM temp.sqlite_sequence WHERE name='Tp'",
            "INSERT INTO tp DEFAULT VALUES",
            "INSERT INTO temp.sqlite_sequence VALUES('Tp',88)",
        ] {
            run_both(&conn, &stock, sql).await;
            compare_rows(&conn, &stock, "SELECT id, v FROM tp ORDER BY id").await;
            compare_rows(&conn, &stock, seq).await;
        }
        for sql in [
            "ALTER TABLE tp RENAME TO NewName",
            "DROP TABLE newname",
            "DROP TABLE other",
        ] {
            run_both(&conn, &stock, sql).await;
            compare_rows(&conn, &stock, seq).await;
        }
        drop(conn);
        let reopened = Connection::open(path).await.unwrap();
        assert!(
            reopened
                .query("SELECT * FROM temp.sqlite_sequence")
                .await
                .is_err()
        );
        compare_rows(&reopened, &stock, "SELECT * FROM main.sqlite_sequence").await;
        compare_rows(&reopened, &stock, "PRAGMA main.integrity_check").await;
    });
}

#[test]
fn temp_autoincrement_overflow_and_temp_store_reset() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "PRAGMA temp_store=FILE",
            "CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "INSERT INTO p DEFAULT VALUES",
            "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "INSERT INTO temp.sqlite_sequence VALUES('t',9223372036854775806)",
            "INSERT INTO t DEFAULT VALUES",
        ] {
            run_both(&conn, &stock, sql).await;
        }
        let overflow = "INSERT INTO t DEFAULT VALUES";
        assert_eq!(
            stock.execute(overflow, []).unwrap_err().sqlite_error_code(),
            Some(rusqlite::ErrorCode::DiskFull)
        );
        assert!(matches!(
            conn.execute(overflow).await,
            Err(fsqlite_error::FrankenError::DatabaseFull)
        ));
        compare_rows(&conn, &stock, "SELECT id FROM t").await;
        compare_rows(&conn, &stock, "SELECT * FROM sqlite_sequence").await;
        run_both(&conn, &stock, "PRAGMA temp_store=MEMORY").await;
        compare_rows(&conn, &stock, "SELECT * FROM sqlite_sequence").await;
        compare_rows(&conn, &stock, "SELECT count(*) FROM sqlite_temp_master").await;
    });
}
