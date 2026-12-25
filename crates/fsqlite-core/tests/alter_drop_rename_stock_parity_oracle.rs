#![recursion_limit = "512"]

//! bd-reality-check-1022-llk6g.28: `ALTER TABLE` behaviour against stock.
//!
//! - `DROP COLUMN` of a column a trigger or view uses is refused, as stock
//!   refuses it. The bead's report that stock allows the trigger case came
//!   from a shell with `legacy_alter_table=1`. The trigger message differs in
//!   one documented way: stock repeats the reference as written (`new.c`),
//!   FrankenSQLite names the column (`c`).
//! - `RENAME TO` / `RENAME COLUMN` leave views, triggers, indexes and foreign
//!   keys working as stock does. The first rename test compares behaviour
//!   only; bd-38tgy's compares the rewritten `sqlite_schema` text too.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const DROP_PREFIX_TRIGGER: &str = "error in trigger tr after drop column: no such column: ";

/// Data, objects, ALTER statements, and one object's name and stock text.
type RenameCase<'a> = (&'a str, &'a [&'a str], &'a [&'a str], (&'a str, &'a str));

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(|value| match value {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(n) => n.to_string(),
                    SqliteValue::Float(f) => format!("{f}"),
                    SqliteValue::Text(s) => s.to_string(),
                    SqliteValue::Blob(b) => format!("{b:?}"),
                })
                .collect()
        })
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
    let columns = stmt.column_count();
    stmt.query_map([], |row| {
        (0..columns)
            .map(|i| {
                Ok(match row.get_ref(i)? {
                    rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                    rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                    rusqlite::types::ValueRef::Real(f) => format!("{f}"),
                    rusqlite::types::ValueRef::Text(s) => String::from_utf8_lossy(s).into_owned(),
                    rusqlite::types::ValueRef::Blob(b) => format!("{b:?}"),
                })
            })
            .collect()
    })
    .unwrap_or_else(|e| panic!("stock {sql}: {e}"))
    .map(Result::unwrap)
    .collect()
}

fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

async fn open_pair(schema: &str) -> (Connection, rusqlite::Connection) {
    let frank = Connection::open(":memory:").await.unwrap();
    frank.execute_batch(schema).await.unwrap();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    stock.execute_batch(schema).unwrap();
    (frank, stock)
}

async fn assert_same_rows(frank: &Connection, stock: &rusqlite::Connection, sql: &str) {
    assert_eq!(frank_rows(frank, sql).await, stock_rows(stock, sql), "{sql}");
}

/// [`assert_same_rows`] ignoring row order, for a query that sets none.
async fn assert_same_row_set(frank: &Connection, stock: &rusqlite::Connection, sql: &str) {
    let mut frank_got = frank_rows(frank, sql).await;
    let mut stock_got = stock_rows(stock, sql);
    frank_got.sort();
    stock_got.sort();
    assert_eq!(frank_got, stock_got, "{sql}");
}

#[test]
fn drop_column_used_by_trigger_or_view_is_refused_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "CREATE TABLE t(a, b, c); CREATE TABLE log(x);\
             CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.c); END;\
             CREATE TABLE u(a, b, c); CREATE VIEW v AS SELECT c FROM u;",
        )
        .await;

        let drop_trigger_column = "ALTER TABLE t DROP COLUMN c";
        let frank_error = frank
            .execute(drop_trigger_column)
            .await
            .expect_err("frank must refuse")
            .to_string();
        let stock_error = stock_error_message(
            stock
                .execute_batch(drop_trigger_column)
                .expect_err("stock refuses"),
        );
        assert_eq!(stock_error, format!("{DROP_PREFIX_TRIGGER}new.c"));
        assert_eq!(frank_error, format!("{DROP_PREFIX_TRIGGER}c"));

        let drop_view_column = "ALTER TABLE u DROP COLUMN c";
        let frank_error = frank.execute(drop_view_column).await.err().map(|e| e.to_string());
        let stock_error = stock.execute_batch(drop_view_column).err().map(stock_error_message);
        assert_eq!(
            frank_error.as_deref(),
            Some("error in view v after drop column: no such column: c")
        );
        assert_eq!(frank_error, stock_error);

        // Both refusals leave the tables, trigger and view intact; a column
        // nothing uses still drops.
        for sql in [
            "ALTER TABLE t DROP COLUMN b",
            "ALTER TABLE u DROP COLUMN a",
            "INSERT INTO t VALUES (1, 3)",
            "INSERT INTO u VALUES (2, 4)",
        ] {
            frank.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            stock.execute_batch(sql).unwrap();
        }
        for sql in [
            "SELECT * FROM t",
            "SELECT * FROM log",
            "SELECT * FROM u",
            "SELECT * FROM v",
            "SELECT name, type FROM pragma_table_info('t')",
            "SELECT name, type FROM pragma_table_info('u')",
        ] {
            assert_same_rows(&frank, &stock, sql).await;
        }
    });
}

/// bd-dropx: `DROP INDEX` took the index of a UNIQUE or PRIMARY KEY constraint
/// away. The table then accepted duplicates, and its schema, which still
/// declared the constraint, was reported as malformed. Stock refuses.
#[test]
fn index_of_a_constraint_is_not_dropped() {
    const NAMES: [&str; 3] = [
        "SELECT type, name, tbl_name FROM main.sqlite_schema",
        "SELECT type, name, tbl_name FROM temp.sqlite_schema",
        "SELECT type, name, tbl_name FROM other.sqlite_schema",
    ];
    let refused = "index associated with UNIQUE or PRIMARY KEY constraint cannot be dropped";
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "CREATE TABLE p(k PRIMARY KEY, w UNIQUE, x, UNIQUE(x, w)); INSERT INTO p VALUES(1, 1, 1);\
             CREATE TABLE r(k TEXT PRIMARY KEY, v UNIQUE) WITHOUT ROWID; INSERT INTO r VALUES('a', 1);\
             CREATE TABLE i(id INTEGER PRIMARY KEY, a); CREATE UNIQUE INDEX ia ON i(a);\
             CREATE TEMP TABLE t(a UNIQUE); INSERT INTO t VALUES(1);\
             ATTACH ':memory:' AS other; CREATE TABLE other.o(a UNIQUE); INSERT INTO o VALUES(1);",
        )
        .await;
        for (sql, expected) in [
            ("DROP INDEX sqlite_autoindex_p_1", Some(refused)),
            ("DROP INDEX SQLite_autoindex_P_2", Some(refused)),
            ("DROP INDEX main.sqlite_autoindex_p_3", Some(refused)),
            ("DROP INDEX IF EXISTS sqlite_autoindex_p_1", Some(refused)),
            // The table itself is the index of this one's key.
            ("DROP INDEX sqlite_autoindex_r_1", Some(refused)),
            ("DROP INDEX sqlite_autoindex_r_2", Some(refused)),
            ("DROP INDEX sqlite_autoindex_t_1", Some(refused)),
            ("DROP INDEX temp.sqlite_autoindex_t_1", Some(refused)),
            ("DROP INDEX other.sqlite_autoindex_o_1", Some(refused)),
            ("DROP INDEX sqlite_autoindex_o_1", Some(refused)),
            (
                "DROP INDEX main.sqlite_autoindex_t_1",
                Some("no such index: main.sqlite_autoindex_t_1"),
            ),
            (
                "DROP INDEX sqlite_autoindex_p_4",
                Some("no such index: sqlite_autoindex_p_4"),
            ),
            (
                "DROP INDEX sqlite_autoindex_i_1",
                Some("no such index: sqlite_autoindex_i_1"),
            ),
            ("DROP INDEX IF EXISTS sqlite_autoindex_i_1", None),
            // The constraints still hold ...
            ("INSERT INTO p VALUES(1, 2, 2)", Some("UNIQUE constraint failed: p.k")),
            ("INSERT INTO p VALUES(2, 1, 2)", Some("UNIQUE constraint failed: p.w")),
            ("INSERT INTO r VALUES('a', 2)", Some("UNIQUE constraint failed: r.k")),
            ("INSERT INTO r VALUES('b', 1)", Some("UNIQUE constraint failed: r.v")),
            ("INSERT INTO t VALUES(1)", Some("UNIQUE constraint failed: t.a")),
            ("INSERT INTO o VALUES(1)", Some("UNIQUE constraint failed: o.a")),
            // ... and an index of its own goes.
            ("DROP INDEX ia", None),
            ("INSERT INTO i(a) VALUES(1), (1)", None),
        ] {
            let ours = frank.execute(sql).await.err().map(|e| e.to_string());
            let theirs = stock.execute_batch(sql).err().map(stock_error_message);
            assert_eq!(theirs.as_deref(), expected, "stock {sql}");
            assert_eq!(ours, theirs, "{sql}");
            for names in NAMES {
                assert_same_row_set(&frank, &stock, names).await;
            }
        }
        for table in ["p", "r", "i", "t", "o"] {
            assert_same_rows(&frank, &stock, &format!("SELECT * FROM {table}")).await;
        }
    });
}

/// bd-dropx: an index with such a name that `CREATE INDEX` made, as files of
/// earlier versions can have, enforces nothing the table declares and goes.
#[test]
fn explicit_index_with_a_reserved_name_is_dropped() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let paths = ["frank.db", "stock.db"].map(|name| dir.path().join(name));
        for path in &paths {
            let writer = rusqlite::Connection::open(path).unwrap();
            writer
                .execute_batch(
                    "CREATE TABLE link(a, b); CREATE UNIQUE INDEX plain ON link(a);\
                     INSERT INTO link VALUES(1, 2);\
                     PRAGMA writable_schema = ON;\
                     UPDATE sqlite_schema SET name = 'sqlite_autoindex_link_1',\
                       sql = 'CREATE UNIQUE INDEX \"sqlite_autoindex_link_1\" ON link(a)'\
                       WHERE name = 'plain';\
                     PRAGMA schema_version = 9;",
                )
                .unwrap();
        }
        let frank = Connection::open(paths[0].to_str().unwrap()).await.unwrap();
        let stock = rusqlite::Connection::open(&paths[1]).unwrap();
        for (sql, expected) in [
            ("INSERT INTO link VALUES(1, 3)", Some("UNIQUE constraint failed: link.a")),
            ("DROP INDEX sqlite_autoindex_link_1", None),
            ("INSERT INTO link VALUES(1, 3)", None),
        ] {
            let ours = frank.execute(sql).await.err().map(|e| e.to_string());
            let theirs = stock.execute_batch(sql).err().map(stock_error_message);
            assert_eq!(theirs.as_deref(), expected, "stock {sql}");
            assert_eq!(ours, theirs, "{sql}");
        }
        for sql in ["SELECT type, name FROM sqlite_schema", "SELECT * FROM link"] {
            assert_same_rows(&frank, &stock, sql).await;
        }
    });
}

/// bd-sm90t: before it edits anything, stock's `DROP COLUMN` runs the schema
/// test `RENAME` runs (`renameTestSchema(.., "", 0)`): a view or trigger that
/// already fails to resolve, in the altered database or in TEMP, refuses the
/// drop and leaves the schema as it was, even when it has nothing to do with
/// the table. Once the broken object is gone the same drop goes through in
/// both, which shows the refusal came from that object.
#[test]
fn drop_column_refuses_while_any_view_or_trigger_is_broken_like_stock() {
    const BROKEN_TEMP_TRIGGER: &str = "CREATE TEMP TABLE tt(a, b);\
         CREATE TEMP TRIGGER ttr AFTER INSERT ON tt BEGIN INSERT INTO tt VALUES (old.a, 1); END;\
         CREATE TABLE y(a, b, c);";
    const TEMP_TRIGGER_ERROR: &str = "error in trigger ttr: no such column: old.a";
    let cases = [
        (
            "CREATE TABLE y(a, b, c); CREATE TABLE log(x);\
             CREATE TRIGGER broken AFTER INSERT ON y BEGIN INSERT INTO log VALUES (old.b); END;",
            "ALTER TABLE y DROP COLUMN c",
            "error in trigger broken: no such column: old.b",
            "DROP TRIGGER broken",
        ),
        (
            "CREATE TABLE t(a); CREATE VIEW v AS SELECT a FROM t; DROP TABLE t;\
             CREATE TABLE y(a, b, c);",
            "ALTER TABLE y DROP COLUMN c",
            "error in view v: no such table: main.t",
            "DROP VIEW v",
        ),
        (
            BROKEN_TEMP_TRIGGER,
            "ALTER TABLE y DROP COLUMN c",
            TEMP_TRIGGER_ERROR,
            "DROP TRIGGER ttr",
        ),
        (
            BROKEN_TEMP_TRIGGER,
            "ALTER TABLE tt DROP COLUMN b",
            TEMP_TRIGGER_ERROR,
            "DROP TRIGGER ttr",
        ),
    ];
    let compared = [
        "SELECT type, name, sql FROM sqlite_schema ORDER BY name",
        "SELECT type, name, sql FROM sqlite_temp_schema ORDER BY name",
        "SELECT name FROM pragma_table_info('y')",
        "SELECT name FROM pragma_table_info('tt')",
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for (n, (schema, drop, message, repair)) in cases.iter().enumerate() {
            let file = dir.path().join(format!("broken-{n}.db"));
            for target in [":memory:", file.to_str().unwrap()] {
                let frank = Connection::open(target).await.unwrap();
                frank.execute_batch(schema).await.unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                stock.execute_batch(schema).unwrap();

                let stock_error =
                    stock_error_message(stock.execute_batch(drop).expect_err("stock refuses"));
                assert_eq!(stock_error, *message, "stock `{drop}` over `{schema}`");
                let frank_error = frank.execute(drop).await.err().map(|e| e.to_string());
                assert_eq!(
                    frank_error.as_deref(),
                    Some(*message),
                    "`{drop}` over `{schema}` ({target})"
                );
                for sql in compared {
                    assert_same_rows(&frank, &stock, sql).await;
                }

                frank.execute(repair).await.unwrap();
                stock.execute_batch(repair).unwrap();
                frank
                    .execute(drop)
                    .await
                    .unwrap_or_else(|e| panic!("`{drop}` after `{repair}` ({target}): {e}"));
                stock.execute_batch(drop).unwrap();
                for sql in compared {
                    assert_same_rows(&frank, &stock, sql).await;
                }
            }
        }
    });
}

/// bd-otn1a. All the objects resolve before the edit. The rewritten SQL
/// must still bind, even when the reference is inside a correlated CTE.
#[test]
fn rename_rechecks_views_and_triggers_before_publishing_the_edit() {
    const CATALOG: &str = "SELECT type, name, tbl_name, sql FROM sqlite_schema ORDER BY name";
    let cases = [
        (
            "CREATE VIEW j6 AS SELECT (WITH c AS (SELECT t.b AS q) SELECT q FROM c) FROM t",
            "ALTER TABLE t RENAME TO tn",
            "error in view j6 after rename: no such column: t.b",
            "DROP VIEW j6",
        ),
        (
            "CREATE VIEW j6 AS SELECT (WITH c AS (SELECT t.b AS q) SELECT q FROM c) FROM t",
            "ALTER TABLE t RENAME COLUMN b TO y",
            "error in view j6 after rename: no such column: t.b",
            "DROP VIEW j6",
        ),
        (
            "CREATE TRIGGER tr AFTER INSERT ON u BEGIN \
             SELECT (WITH c AS (SELECT t.b AS q) SELECT q FROM c) FROM t; END",
            "ALTER TABLE t RENAME TO tn",
            "error in trigger tr after rename: no such column: t.b",
            "DROP TRIGGER tr",
        ),
        (
            "CREATE VIEW v AS SELECT a FROM t,u",
            "ALTER TABLE t RENAME COLUMN a TO x",
            "error in view v after rename: ambiguous column name: x",
            "DROP VIEW v",
        ),
        (
            "CREATE TRIGGER tr AFTER INSERT ON u BEGIN SELECT a FROM t,u; END",
            "ALTER TABLE t RENAME COLUMN a TO x",
            "error in trigger tr after rename: ambiguous column name: x",
            "DROP TRIGGER tr",
        ),
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for (i, (object, rename, message, repair)) in cases.into_iter().enumerate() {
            let file = dir.path().join(format!("rename-{i}.db"));
            for target in [":memory:", file.to_str().unwrap()] {
                let frank = Connection::open(target).await.unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                let setup = format!(
                    "CREATE TABLE t(a,b); CREATE TABLE u(x); \
                     CREATE VIEW keep AS SELECT t.a,t.b FROM t; \
                     CREATE TRIGGER log AFTER INSERT ON t BEGIN INSERT INTO u VALUES(new.a); END; \
                     {object}; BEGIN; INSERT INTO t VALUES(7,42);"
                );
                frank.execute_batch(&setup).await.unwrap();
                stock.execute_batch(&setup).unwrap();
                let before = frank_rows(&frank, CATALOG).await;
                let stock_before = stock_rows(&stock, CATALOG);
                let version = frank_rows(&frank, "PRAGMA schema_version").await;
                let error = stock_error_message(stock.execute_batch(rename).expect_err("stock"));
                assert_eq!(error, message);
                assert_eq!(
                    frank.execute(rename).await.expect_err("invalid rewrite").to_string(),
                    error,
                    "{target} {object}"
                );
                assert_eq!(frank_rows(&frank, CATALOG).await, before);
                assert_eq!(stock_rows(&stock, CATALOG), stock_before);
                assert_eq!(frank_rows(&frank, "PRAGMA schema_version").await, version);
                // The failed statement leaves preceding DML and the live definitions intact.
                let finish = "INSERT INTO t VALUES(8,43); COMMIT";
                frank.execute_batch(finish).await.unwrap();
                stock.execute_batch(finish).unwrap();
                assert_same_rows(&frank, &stock, "SELECT * FROM keep ORDER BY b").await;
                assert_same_rows(&frank, &stock, "SELECT x FROM u ORDER BY x").await;
                let frank = if target == ":memory:" {
                    frank
                } else {
                    frank.close().await.unwrap();
                    let reopened = Connection::open(target).await.unwrap();
                    assert_eq!(frank_rows(&reopened, CATALOG).await, before);
                    reopened
                };
                let table = if rename.ends_with("TO tn") { "tn" } else { "t" };
                let retry = format!("{repair}; {rename}; INSERT INTO {table} VALUES(9,44)");
                frank.execute_batch(&retry).await.unwrap();
                stock.execute_batch(&retry).unwrap();
                assert_same_rows(&frank, &stock, "SELECT * FROM keep ORDER BY 2").await;
                assert_same_rows(&frank, &stock, "SELECT x FROM u ORDER BY x").await;
                frank.close().await.unwrap();
            }
        }
    });
}

#[test]
fn main_rename_behind_temp_validates_the_new_main_binding() {
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "CREATE TABLE t(a); INSERT INTO t VALUES(7); \
             CREATE TEMP TABLE tn(x); INSERT INTO tn VALUES(8); \
             CREATE VIEW v AS SELECT a FROM t;",
        ).await;
        let rename = "ALTER TABLE main.t RENAME TO tn";
        stock.execute_batch(rename).unwrap();
        frank.execute(rename).await.unwrap();
        for sql in ["SELECT * FROM v", "SELECT a FROM main.tn", "SELECT x FROM tn"] {
            assert_same_rows(&frank, &stock, sql).await;
        }
        frank.close().await.unwrap();
    });
}

#[test]
fn rename_rechecks_temp_views_and_respects_legacy_mode() {
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "CREATE TEMP TABLE t(a,b); CREATE TABLE u(x); \
             INSERT INTO t VALUES (7,42); INSERT INTO u VALUES(7); \
             CREATE TEMP VIEW v AS SELECT a FROM t,u;",
        ).await;
        let rename = "ALTER TABLE temp.t RENAME COLUMN a TO x";
        let error = stock_error_message(stock.execute_batch(rename).expect_err("stock"));
        assert_eq!(error, "error in view v after rename: ambiguous column name: x");
        assert_eq!(frank.execute(rename).await.expect_err("ambiguous").to_string(), error);
        assert_same_rows(&frank, &stock, "SELECT a FROM v").await;
        let retry = format!("PRAGMA legacy_alter_table=ON; {rename}");
        stock.execute_batch(&retry).unwrap();
        frank.execute_batch(&retry).await.unwrap();
        assert_same_rows(&frank, &stock, "SELECT x,b FROM temp.t").await;
        frank.close().await.unwrap();
    });
}

#[cfg(feature = "ext-fts5")]
#[test]
fn rejected_fts5_rename_leaves_live_index_and_shadows_usable() {
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "CREATE VIRTUAL TABLE t USING fts5(a,b); \
             INSERT INTO t VALUES('alpha','beta'); \
             CREATE VIEW j6 AS SELECT (WITH c AS (SELECT t.b AS q) SELECT q FROM c) FROM t;",
        ).await;
        let rename = "ALTER TABLE t RENAME TO tn";
        let catalog = "SELECT name,sql FROM sqlite_schema ORDER BY name";
        let before = frank_rows(&frank, catalog).await;
        let error = stock_error_message(stock.execute_batch(rename).expect_err("stock"));
        assert_eq!(error, "error in view j6 after rename: no such column: t.b");
        assert_eq!(frank.execute(rename).await.expect_err("invalid rewrite").to_string(), error);
        assert_eq!(frank_rows(&frank, catalog).await, before);
        assert_same_rows(&frank, &stock, "SELECT b FROM t WHERE t MATCH 'alpha'").await;
        let retry = format!("DROP VIEW j6; {rename}");
        frank.execute_batch(&retry).await.unwrap();
        stock.execute_batch(&retry).unwrap();
        assert_same_rows(&frank, &stock, "SELECT b FROM tn WHERE tn MATCH 'alpha'").await;
        frank.close().await.unwrap();
    });
}

#[test]
fn rename_keeps_dependents_working_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let (frank, stock) = open_pair(
            "PRAGMA foreign_keys = OFF;\
             CREATE TABLE t4 (  x  INT , y TEXT  /* c */ , z REFERENCES t4(x) ) ;\
             CREATE TABLE child(a REFERENCES t4(x));\
             CREATE INDEX i4 ON t4 ( y );\
             CREATE VIEW v4 AS SELECT x, y FROM t4 WHERE t4.y > '';\
             CREATE TRIGGER tr4 AFTER INSERT ON t4 BEGIN INSERT INTO child VALUES (new.x); END;\
             CREATE TABLE \"q q\"(x);",
        )
        .await;
        for sql in [
            "ALTER TABLE t4 RENAME TO t5",
            "ALTER TABLE t5 RENAME COLUMN y TO yy",
            "ALTER TABLE \"q q\" RENAME TO [w w]",
            "INSERT INTO t5 VALUES (1, 'one', NULL)",
            "INSERT INTO t5 VALUES (2, 'two', 1)",
            "INSERT INTO \"w w\" VALUES (9)",
        ] {
            frank.execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            stock.execute_batch(sql).unwrap();
        }
        for sql in [
            "SELECT type, name, tbl_name FROM sqlite_schema ORDER BY name",
            "SELECT * FROM v4 ORDER BY x",
            "SELECT * FROM child ORDER BY a",
            "SELECT * FROM \"w w\"",
            "SELECT \"table\", \"from\", \"to\" FROM pragma_foreign_key_list('t5')",
            "SELECT \"table\", \"from\", \"to\" FROM pragma_foreign_key_list('child')",
            "SELECT name FROM pragma_index_info('i4')",
            "SELECT name FROM pragma_table_info('t5')",
        ] {
            assert_same_rows(&frank, &stock, sql).await;
        }
    });
}

/// bd-38tgy: `RENAME TO` rewrites a qualified reference wherever name
/// resolution binds it to the renamed table, as stock does: in a correlated
/// scalar, EXISTS or IN subquery (also one aliasing the same table), a VALUES
/// row, a FROM subquery inside a subquery, an ON-clause subquery, a
/// table-valued function's arguments and trigger steps. A scope that exposes
/// the name otherwise keeps it (j3: a CTE named `t`; j4: `u AS t`).
/// `RENAME COLUMN` reaches a parenthesized join's ON clause and table-valued
/// function arguments, and a bare name beside a table-valued function that
/// has no column of that name (also a `*` over one in a derived table); a
/// name one of the function's columns carries, hidden ones included, stays
/// bound to it (n1, n2). A view left unrenamed made every later
/// `ALTER TABLE` fail ("error in view c2: no such column: t.b").
#[test]
fn rename_rewrites_correlated_and_nested_references_like_stock() {
    const DATA: &str = "CREATE TABLE t(a, b); CREATE TABLE u(x);\
         INSERT INTO t VALUES (1, 10), (2, 20); INSERT INTO u VALUES (1), (20);";
    const TABLE_FUNCTION_DATA: &str = "CREATE TABLE t(a, b, json, value); CREATE TABLE u(x);\
         INSERT INTO t VALUES (1, '[5, 0]', 'j', 7), (9, '[3]', NULL, 8);\
         INSERT INTO u VALUES (1);";
    let rename_to = [
        "CREATE VIEW c1 AS SELECT (SELECT max(a) FROM t AS t2 WHERE t2.b = t.b) FROM t",
        "CREATE VIEW c2 AS SELECT (SELECT 1 FROM u WHERE u.x = t.b) FROM t",
        "CREATE VIEW c3 AS SELECT * FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.a = t.a)",
        "CREATE VIEW c4 AS SELECT * FROM t AS o WHERE EXISTS (SELECT 1 FROM t WHERE t.a = o.a)",
        "CREATE VIEW c5 AS SELECT * FROM t WHERE a IN (SELECT t2.a FROM t t2 JOIN u ON u.x = t.b)",
        "CREATE VIEW c6 AS SELECT (SELECT (SELECT t.b FROM u) FROM t AS t3) FROM t",
        "CREATE VIEW j1 AS SELECT value FROM t, json_each(t.a)",
        "CREATE VIEW j2 AS SELECT (VALUES (t.b)) FROM t",
        "CREATE VIEW j3 AS WITH t AS (SELECT 1 AS b) SELECT (SELECT t.b FROM u) FROM t",
        "CREATE VIEW j4 AS SELECT (SELECT t.x FROM u AS t) FROM t",
        "CREATE VIEW j5 AS SELECT (SELECT q FROM (SELECT t.b AS q)) FROM t",
        "CREATE VIEW j7 AS SELECT * FROM t WHERE b IN (SELECT x FROM u WHERE x = t.a) \
         ORDER BY (SELECT max(x) FROM u WHERE x < t.a)",
        "CREATE VIEW j8 AS SELECT * FROM u WHERE x IN (SELECT (SELECT t.b) FROM t)",
        "CREATE VIEW j9 AS SELECT * FROM t JOIN u ON u.x = (SELECT t.a)",
        "CREATE TRIGGER k1 AFTER INSERT ON u BEGIN \
         SELECT (SELECT max(a) FROM t AS t2 WHERE t2.b = t.b) FROM t; END",
        "CREATE TRIGGER k2 AFTER INSERT ON u BEGIN \
         UPDATE t SET a = (SELECT max(a) FROM t AS t2 WHERE t2.b = t.b); END",
        "CREATE TRIGGER g1 AFTER INSERT ON u BEGIN \
         DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = t.a); \
         INSERT INTO u SELECT (SELECT t.b) FROM t; END",
    ];
    let rename_column = [
        "CREATE VIEW k1 AS SELECT (SELECT max(x) FROM u WHERE u.x = t.a) FROM t",
        "CREATE VIEW k2 AS SELECT (SELECT max(x) FROM u WHERE x < a) FROM t",
        "CREATE VIEW k3 AS SELECT * FROM t WHERE EXISTS \
         (SELECT 1 FROM t AS t2 WHERE t2.a = t.a AND a > 0)",
        "CREATE VIEW k4 AS SELECT value FROM t, json_each(t.a)",
        "CREATE VIEW k5 AS SELECT (VALUES (a)) FROM t",
        "CREATE VIEW k6 AS SELECT (SELECT q FROM (SELECT a AS q)) FROM t",
        "CREATE VIEW m1 AS SELECT * FROM (t JOIN u ON t.a = u.x)",
        "CREATE VIEW m2 AS SELECT * FROM u, (t JOIN u AS u2 ON t.a = u2.x)",
        "CREATE VIEW m3 AS SELECT * FROM u, (t JOIN u AS u2 ON a = u2.x)",
        "CREATE VIEW m5 AS SELECT value FROM t, json_each(a)",
        "CREATE VIEW m6 AS SELECT value FROM t, generate_series(1, a) WHERE a > 0 ORDER BY a",
        "CREATE VIEW m7 AS SELECT key, a FROM t, json_each(t.b) WHERE a IS NOT NULL",
        "CREATE VIEW m8 AS SELECT value FROM t AS tt, json_each(tt.b), u WHERE a = x",
        "CREATE VIEW m9 AS SELECT (SELECT count(*) FROM json_each(a)) FROM t",
        "CREATE VIEW p3 AS SELECT \
         (SELECT max(value) FROM generate_series(1, 3) WHERE value < a) FROM t",
        "CREATE VIEW p4 AS SELECT \
         (SELECT count(*) FROM generate_series(1, 3) WHERE stop > 0 AND a > 0) FROM t",
        "CREATE VIEW s1 AS SELECT (SELECT a FROM (SELECT * FROM json_each(t.b))) FROM t",
        "CREATE VIEW s3 AS SELECT \
         (SELECT max(key) FROM (SELECT * FROM json_each(t.b)) WHERE key < a) FROM t",
        "CREATE TRIGGER g2 AFTER INSERT ON u BEGIN \
         DELETE FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.x = a); \
         UPDATE t SET b = (SELECT max(x) FROM u WHERE x = t.a); END",
        "CREATE TRIGGER g3 AFTER INSERT ON u BEGIN \
         SELECT value FROM t, json_each(a) WHERE b = new.x; END",
    ];
    let table_function_columns = [
        "CREATE VIEW n1 AS SELECT (SELECT value FROM json_each(t.b) WHERE key = 0) FROM t",
        "CREATE VIEW n2 AS SELECT \
         (SELECT count(*) FROM json_each(t.b) WHERE json IS NOT NULL) FROM t",
        "CREATE VIEW n3 AS SELECT (SELECT count(*) FROM json_each(t.b) WHERE value > a) FROM t",
        "CREATE VIEW n4 AS SELECT \
         (SELECT max(value) FROM generate_series(1, 3) WHERE value < value + a) FROM t",
        "CREATE TRIGGER g4 AFTER INSERT ON u BEGIN \
         SELECT (SELECT value FROM json_each(t.b) WHERE value > a) FROM t; END",
    ];
    // (data, objects, ALTERs in order (the last shows the schema still
    // resolves), one object's stock text after the first ALTER, so the case
    // cannot pass vacuously).
    let cases: [RenameCase<'_>; 3] = [
        (
            DATA,
            &rename_to,
            &["ALTER TABLE t RENAME TO tn", "ALTER TABLE u RENAME TO u2"],
            (
                "c2",
                "CREATE VIEW c2 AS SELECT (SELECT 1 FROM u WHERE u.x = \"tn\".b) FROM \"tn\"",
            ),
        ),
        (
            DATA,
            &rename_column,
            &[
                "ALTER TABLE t RENAME COLUMN a TO aa",
                "ALTER TABLE t RENAME TO tn",
            ],
            (
                "m1",
                "CREATE VIEW m1 AS SELECT * FROM (t JOIN u ON t.aa = u.x)",
            ),
        ),
        (
            TABLE_FUNCTION_DATA,
            &table_function_columns,
            &[
                "ALTER TABLE t RENAME COLUMN value TO vv",
                "ALTER TABLE t RENAME COLUMN json TO jj",
                "ALTER TABLE t RENAME COLUMN a TO aa",
                "ALTER TABLE t RENAME TO tn",
            ],
            (
                "n1",
                "CREATE VIEW n1 AS SELECT (SELECT value FROM json_each(t.b) WHERE key = 0) FROM t",
            ),
        ),
    ];
    let schema_text = "SELECT name, sql FROM sqlite_schema WHERE type IN ('view', 'trigger') \
                       ORDER BY name";
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for (n, (data, objects, alters, (pinned_name, pinned_sql))) in cases.iter().enumerate() {
            let views: Vec<String> = objects
                .iter()
                .filter_map(|sql| sql.strip_prefix("CREATE VIEW "))
                .map(|rest| {
                    let name = rest.split_whitespace().next().unwrap();
                    format!("SELECT * FROM {name}")
                })
                .collect();
            let file = dir.path().join(format!("rename-{n}.db"));
            for target in [":memory:", file.to_str().unwrap()] {
                let frank = Connection::open(target).await.unwrap();
                frank.execute_batch(data).await.unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                // SQLite's shell has generate_series built in; its library does not.
                rusqlite::vtab::series::load_module(&stock).unwrap();
                stock.execute_batch(data).unwrap();
                for sql in *objects {
                    frank
                        .execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("{sql}: {e}"));
                    stock.execute_batch(sql).unwrap();
                }
                for (step, alter) in alters.iter().enumerate() {
                    stock
                        .execute_batch(alter)
                        .unwrap_or_else(|e| panic!("stock `{alter}`: {e}"));
                    frank
                        .execute(alter)
                        .await
                        .unwrap_or_else(|e| panic!("`{alter}` ({target}): {e}"));
                    if step == 0 {
                        let pinned =
                            format!("SELECT sql FROM sqlite_schema WHERE name = '{pinned_name}'");
                        assert_eq!(
                            stock_rows(&stock, &pinned),
                            vec![vec![(*pinned_sql).to_owned()]]
                        );
                    }
                    assert_same_rows(&frank, &stock, schema_text).await;
                    for view in &views {
                        assert_same_row_set(&frank, &stock, view).await;
                    }
                }
                drop(frank);
                if target != ":memory:" {
                    // The stored text is what a reopened database runs.
                    let reopened = Connection::open(target).await.unwrap();
                    assert_same_rows(&reopened, &stock, schema_text).await;
                    for view in &views {
                        assert_same_row_set(&reopened, &stock, view).await;
                    }
                }
            }
        }
    });
}
