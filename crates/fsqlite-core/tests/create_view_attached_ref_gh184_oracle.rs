#![recursion_limit = "512"]

//! GH #184 (bd-qfgsa): a *persistent* (non-TEMP) `CREATE VIEW` whose body
//! references an ATTACHED database must be rejected at prepare, matching stock
//! SQLite. A `CREATE TEMP VIEW` may reference an attached database.
//!
//! Oracle (sqlite3 3.46.1, verified by hand):
//! ```text
//! ATTACH 'aux.db' AS aux; CREATE VIEW v AS SELECT * FROM aux.t;
//!   => Error: view v cannot reference objects in database aux
//! CREATE TEMP VIEW tv AS SELECT * FROM aux.t;      => allowed, selects rows
//! CREATE VIEW okv AS SELECT * FROM keep;           => allowed
//! CREATE VIEW vjoin AS SELECT * FROM keep
//!     WHERE x IN (SELECT a FROM aux.t);            => rejected (subquery ref)
//! ```
//!
//! The error text is matched verbatim: `view <name> cannot reference objects in
//! database <schema>`, where `<name>` is the view's bare name and `<schema>` is
//! the offending (attached) schema qualifier.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static UNIQ: AtomicU64 = AtomicU64::new(0);

/// A fresh, unique scratch directory under the system temp dir. Left in place
/// on purpose (deletion-averse): scratch files are intentionally not cleaned.
fn scratch_dir() -> PathBuf {
    let n = UNIQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "fsqlite-gh184-{}-{}-{}",
        std::process::id(),
        n,
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("create scratch dir");
    dir
}

/// Build a file-backed main DB plus a real attached `aux.db` file that holds a
/// single-row table `t(a)`. Returns the opened connection with `aux` attached.
async fn setup_persistent_main_with_attached_aux() -> (Connection, PathBuf) {
    let dir = scratch_dir();
    let main_path = dir.join("main.db");
    let aux_path = dir.join("aux.db");

    // Seed the attached database file first with a real table + row.
    {
        let aux = Connection::open(aux_path.to_str().unwrap())
            .await
            .expect("open aux.db");
        aux.execute("CREATE TABLE t(a INTEGER);")
            .await
            .expect("create aux.t");
        aux.execute("INSERT INTO t VALUES (42);")
            .await
            .expect("insert aux.t");
    }

    // File-backed (persistent) main DB with its own table, then ATTACH aux.
    let conn = Connection::open(main_path.to_str().unwrap())
        .await
        .expect("open main.db");
    conn.execute("CREATE TABLE keep(x INTEGER);")
        .await
        .expect("create main.keep");
    conn.execute("INSERT INTO keep VALUES (1);")
        .await
        .expect("insert main.keep");
    conn.execute(&format!("ATTACH '{}' AS aux;", aux_path.to_str().unwrap()))
        .await
        .expect("attach aux");

    (conn, dir)
}

/// bd-g17is. Only the stored object's own name loses the database prefix.
/// A child connection must resolve references to the alias again on reload.
#[test]
fn attached_views_and_triggers_keep_their_owner_across_reattach() {
    const VIEW: &str = "CREATE VIEW aux.vv AS SELECT ((x)) AS item FROM aux.at";
    const TRIGGER: &str = "CREATE TRIGGER aux.a_own AFTER INSERT ON at BEGIN \
        INSERT INTO alog SELECT count(*) FROM aux.at; END";
    const NESTED: &str = "CREATE TRIGGER aux.nested AFTER INSERT ON aux.at \
        WHEN EXISTS (SELECT 1 FROM AUX.at WHERE x = new.x) BEGIN \
        INSERT INTO checks VALUES ((SELECT max(aux.at.x) FROM aux.at)); END";
    const CATALOG: &str = "SELECT sql FROM aux.sqlite_schema \
        WHERE type IN ('trigger','view') ORDER BY name";
    asupersync::test_utils::run_test(|| async {
        let dir = scratch_dir();
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let attach = |file: &str| format!("ATTACH '{}' AS aux", dir.join(file).display());
        for sql in [
            "CREATE TABLE at(x)",
            "INSERT INTO at VALUES(900),(901)",
            "CREATE TABLE alog(y)",
        ] {
            frank.execute(sql).await.unwrap();
            stock.execute_batch(sql).unwrap();
        }
        for i in 1..=4 {
            frank.execute(&attach("frank.db")).await.unwrap();
            stock.execute_batch(&attach("stock.db")).unwrap();
            if i == 1 {
                for sql in [
                    "CREATE TABLE aux.at(x)",
                    "CREATE TABLE aux.alog(y)",
                    "CREATE TABLE aux.checks(z)",
                    VIEW,
                    TRIGGER,
                    NESTED,
                ] {
                    stock.execute_batch(sql).unwrap();
                    frank.execute(sql).await.unwrap();
                }
                for (sql, message) in [
                    (
                        "CREATE TRIGGER aux.bad AFTER INSERT ON at BEGIN SELECT * FROM main.at; END",
                        "trigger bad cannot reference objects in database main",
                    ),
                    (
                        "CREATE VIEW aux.bad AS SELECT x FROM main.at",
                        "view bad cannot reference objects in database main",
                    ),
                    (
                        "CREATE TRIGGER aux.bad AFTER INSERT ON at BEGIN INSERT INTO aux.alog VALUES(1); END",
                        "qualified table names are not allowed on INSERT, UPDATE, and DELETE statements within triggers",
                    ),
                ] {
                    assert!(stock.execute_batch(sql).unwrap_err().to_string().contains(message));
                    assert_eq!(frank.execute(sql).await.unwrap_err().to_string(), message);
                }
            }
            if let Some(alter) = match i {
                2 => Some("ALTER TABLE aux.at RENAME COLUMN x TO amount"),
                3 => Some("ALTER TABLE aux.at RENAME TO renamed"),
                _ => None,
            } {
                stock.execute_batch(alter).unwrap();
                frank.execute(alter).await.unwrap();
            }
            let table = if i >= 3 { "renamed" } else { "at" };
            let insert = format!("INSERT INTO aux.{table} VALUES({})", i * 7);
            stock.execute_batch(&insert).unwrap();
            frank.execute(&insert).await.unwrap();
            for (sql, count) in [
                (CATALOG, 3),
                ("SELECT item FROM aux.vv ORDER BY item", i),
                ("SELECT y FROM aux.alog ORDER BY y", i),
                ("SELECT z FROM aux.checks ORDER BY z", i),
                ("SELECT y FROM main.alog", 0),
            ] {
                let expected: Vec<SqliteValue> = stock
                    .prepare(sql)
                    .unwrap()
                    .query_map([], |row| {
                        if sql == CATALOG {
                            row.get::<_, String>(0).map(SqliteValue::from)
                        } else {
                            row.get::<_, i64>(0).map(SqliteValue::Integer)
                        }
                    })
                    .unwrap()
                    .collect::<rusqlite::Result<_>>()
                    .unwrap();
                assert_eq!(expected.len(), count, "stock {sql}");
                let rows = frank.query(sql).await.unwrap();
                let actual: Vec<_> = rows.iter().map(|r| r.values()[0].clone()).collect();
                assert_eq!(actual, expected, "round {i} {sql}");
            }
            frank.execute("DETACH aux").await.unwrap();
            stock.execute_batch("DETACH aux").unwrap();
        }
        // A file whose persistent SQL explicitly names aux cannot be
        // silently rebound to a different attachment.
        let wrong = |file: &str| format!("ATTACH '{}' AS other", dir.join(file).display());
        let message = "view vv cannot reference objects in database aux";
        assert!(stock.execute_batch(&wrong("stock.db")).unwrap_err().to_string().contains(message));
        assert!(frank.execute(&wrong("frank.db")).await.unwrap_err().to_string().contains(message));
        frank.close().await.unwrap();
    });
}

#[test]
fn test_persistent_view_referencing_attached_db_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (conn, _dir) = setup_persistent_main_with_attached_aux().await;

        let err = conn
            .execute("CREATE VIEW v AS SELECT * FROM aux.t;")
            .await
            .expect_err("persistent view referencing attached aux must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("cannot reference objects in database aux"),
            "unexpected error message: {msg:?} (err = {err:?})"
        );
        // Stock SQLite uses the view's bare name; confirm the full phrasing.
        assert!(
            msg.contains("view v cannot reference objects in database aux"),
            "error text must match stock SQLite verbatim, got: {msg:?}"
        );
    });
}

#[test]
fn test_persistent_view_referencing_attached_db_in_subquery_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (conn, _dir) = setup_persistent_main_with_attached_aux().await;

        let err = conn
            .execute("CREATE VIEW vjoin AS SELECT * FROM keep WHERE x IN (SELECT a FROM aux.t);")
            .await
            .expect_err("persistent view referencing attached aux via subquery must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("view vjoin cannot reference objects in database aux"),
            "unexpected error message: {msg:?} (err = {err:?})"
        );
    });
}

#[test]
fn test_temp_view_referencing_attached_db_is_allowed_and_selects() {
    asupersync::test_utils::run_test(|| async {
        let (conn, _dir) = setup_persistent_main_with_attached_aux().await;

        conn.execute("CREATE TEMP VIEW tv AS SELECT a FROM aux.t;")
            .await
            .expect("temp view referencing attached aux must be allowed");

        let rows = conn
            .query("SELECT a FROM tv;")
            .await
            .expect("temp view over attached aux must select");
        assert_eq!(rows.len(), 1, "expected exactly one row from tv");
        assert_eq!(rows[0].values(), &[SqliteValue::Integer(42)]);
    });
}

#[test]
fn test_persistent_view_referencing_only_main_is_allowed() {
    asupersync::test_utils::run_test(|| async {
        let (conn, _dir) = setup_persistent_main_with_attached_aux().await;

        // Unqualified + explicit main. references are fine on a persistent view.
        conn.execute("CREATE VIEW okv AS SELECT x FROM keep;")
            .await
            .expect("persistent view over main-only tables must be allowed");
        conn.execute("CREATE VIEW okv_main AS SELECT x FROM main.keep;")
            .await
            .expect("persistent view using main. qualifier must be allowed");

        let rows = conn
            .query("SELECT x FROM okv;")
            .await
            .expect("main-only persistent view must select");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values(), &[SqliteValue::Integer(1)]);
    });
}
