#![recursion_limit = "512"]

//! sqlite_master catalog-content leaf-hunt (pane af49, 2026-08-21): frank vs
//! rusqlite over the schema catalog rows (type,name,tbl_name) — extending the
//! bd-y4yjq catalog-listing bug into the MAIN schema. Covers: a table plus the
//! auto-index created by a UNIQUE constraint (sqlite_autoindex_*), explicit
//! indexes, a view, a trigger (whose tbl_name is the table it's ON), the
//! sqlite_sequence bookkeeping table appearing once AUTOINCREMENT is used,
//! catalog rows disappearing after DROP, and name/tbl_name rewrites after
//! ALTER TABLE RENAME. The opaque `sql`/`rootpage` columns are NOT compared
//! (version/whitespace-specific); only type/name/tbl_name. Pass = keeper.

use fsqlite_core::connection::Connection;
use fsqlite_error::ErrorCode;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

async fn fq(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
fn rq(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let Ok(mut st) = conn.prepare(sql) else {
        return vec![vec!["ERR".to_owned()]];
    };
    let n = st.column_count();
    match st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect::<Vec<_>>())
    }) {
        Ok(rows) => rows
            .collect::<Result<Vec<_>, _>>()
            .unwrap_or_else(|_| vec![vec!["ERR".to_owned()]]),
        Err(_) => vec![vec!["ERR".to_owned()]],
    }
}
async fn ex(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    let _ = f.execute(sql).await;
    let _ = r.execute(sql, []);
}

/// bd-2dtww: catalog SQL is untrusted persisted input, even when it parses.
/// Build the corruptions through stock's writable_schema so the table pages
/// remain valid and only the schema semantics differ from a healthy file.
#[test]
fn malformed_catalogs_are_rejected_before_schema_publication() {
    asupersync::test_utils::run_test(|| async {
        for (name, setup, corruption) in [
            (
                "duplicate_columns",
                "CREATE TABLE t(a INTEGER, b TEXT); INSERT INTO t VALUES(1, 'kept')",
                "UPDATE sqlite_schema SET sql='CREATE TABLE t(a INTEGER, A TEXT)' WHERE name='t'",
            ),
            (
                "quoted_duplicate_columns",
                "CREATE TABLE t(\"a b\" INTEGER, c TEXT)",
                "UPDATE sqlite_schema SET sql='CREATE TABLE t(\"a b\" INTEGER, [A B] TEXT)' WHERE name='t'",
            ),
            (
                "duplicate_fts5_table",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO sqlite_schema SELECT * FROM sqlite_schema WHERE name='ft'",
            ),
            (
                "case_variant_duplicate_fts5_table",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO sqlite_schema VALUES('table', 'FT', 'FT', 0, \
                 'CREATE VIRTUAL TABLE FT USING fts5(body)')",
            ),
            (
                "duplicate_fts5_content_modes",
                "CREATE VIRTUAL TABLE ft USING fts5(body, content='')",
                "INSERT INTO sqlite_schema VALUES('table', 'ft', 'ft', 0, \
                 'CREATE VIRTUAL TABLE ft USING fts5(body)')",
            ),
            (
                "duplicate_rtree_table",
                "CREATE VIRTUAL TABLE rt USING rtree(id, min_x, max_x)",
                "INSERT INTO sqlite_schema SELECT * FROM sqlite_schema WHERE name='rt'",
            ),
            (
                "before_trigger_on_virtual_table",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO sqlite_schema VALUES('trigger', 'tr', 'ft', 0, \
                 'CREATE TRIGGER tr BEFORE INSERT ON ft BEGIN SELECT 1; END')",
            ),
            (
                "after_trigger_on_virtual_table",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO sqlite_schema VALUES('trigger', 'tr', 'ft', 0, \
                 'CREATE TRIGGER tr AFTER DELETE ON ft BEGIN SELECT 1; END')",
            ),
            (
                "instead_of_trigger_on_virtual_table",
                "CREATE VIRTUAL TABLE ft USING fts5(body)",
                "INSERT INTO sqlite_schema VALUES('trigger', 'tr', 'ft', 0, \
                 'CREATE TRIGGER tr INSTEAD OF UPDATE ON ft BEGIN SELECT 1; END')",
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(format!("{name}.db"));
            {
                let stock = rusqlite::Connection::open(&path).unwrap();
                stock.execute_batch(setup).unwrap();
                stock.execute_batch("PRAGMA writable_schema=ON").unwrap();
                stock.execute_batch(corruption).unwrap();
            }
            let original = std::fs::read(&path).unwrap();
            {
                // SQLite loads its catalog lazily, so force the read before
                // comparing its error class with FrankenSQLite's eager open.
                let stock = rusqlite::Connection::open(&path).unwrap();
                let error = stock
                    .prepare("SELECT name FROM sqlite_schema")
                    .expect_err("stock must reject the malformed catalog");
                assert_eq!(
                    error.sqlite_error_code(),
                    Some(rusqlite::ErrorCode::DatabaseCorrupt),
                    "{name}: {error}"
                );
            }
            for mode in ["open", "existing", "schema_only", "writable_schema_only", "import"] {
                let result = match mode {
                    "open" => Connection::open(path.to_str().unwrap()).await,
                    "existing" => Connection::open_existing(path.to_str().unwrap()).await,
                    "schema_only" => Connection::open_schema_only(path.to_str().unwrap()).await,
                    "writable_schema_only" => {
                        Connection::open_existing_schema_only(path.to_str().unwrap()).await
                    }
                    "import" => Connection::import_bytes(&original).await,
                    _ => unreachable!(),
                };
                match result {
                    Ok(conn) => {
                        conn.close().await.unwrap();
                        panic!("{name}/{mode}: malformed catalog was accepted");
                    }
                    Err(error) => assert_eq!(
                        error.error_code(),
                        ErrorCode::Corrupt,
                        "{name}/{mode}: {error}"
                    ),
                }
                assert_eq!(
                    std::fs::read(&path).unwrap(),
                    original,
                    "{name}/{mode}: rejecting a malformed catalog must preserve its bytes"
                );
            }
        }
    });
}

#[test]
fn valid_catalog_semantics_remain_available() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("valid.db");
        {
            let stock = rusqlite::Connection::open(&path).unwrap();
            stock
                .execute_batch(
                    "CREATE TABLE t(\"ä\" INTEGER, \"Ä\" TEXT); \
                     INSERT INTO t VALUES(1, 'kept'); \
                     CREATE VIEW v AS SELECT * FROM t; \
                     CREATE TRIGGER t AFTER INSERT ON t BEGIN SELECT 1; END; \
                     CREATE TRIGGER v INSTEAD OF INSERT ON v BEGIN SELECT 1; END;",
                )
                .unwrap();
            #[cfg(feature = "ext-fts5")]
            stock
                .execute_batch(
                    "CREATE VIRTUAL TABLE ft USING fts5(body); \
                     INSERT INTO ft VALUES('preserved document');",
                )
                .unwrap();
        }
        let original = std::fs::read(&path).unwrap();
        let conn = Connection::open_schema_only(path.to_str().unwrap())
            .await
            .expect("valid tables, views, triggers and FTS5 must still open");
        assert_eq!(
            conn.query("SELECT * FROM t").await.unwrap()[0].values(),
            &[SqliteValue::Integer(1), SqliteValue::Text("kept".into())]
        );
        #[cfg(feature = "ext-fts5")]
        assert_eq!(
            conn.query("SELECT body FROM ft WHERE ft MATCH 'preserved'")
                .await
                .unwrap()[0]
                .values(),
            &[SqliteValue::Text("preserved document".into())]
        );
        conn.close().await.unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), original);
    });
}

#[test]
fn sqlite_master_catalog_content_match_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for s in [
            "CREATE TABLE users(id INTEGER PRIMARY KEY, email TEXT UNIQUE, name TEXT)",
            "CREATE TABLE posts(id INTEGER PRIMARY KEY, uid INTEGER, title TEXT)",
            "CREATE INDEX ix_posts_uid ON posts(uid)",
            "CREATE UNIQUE INDEX ux_posts_title ON posts(title)",
            "CREATE VIEW active_users AS SELECT id, name FROM users WHERE name IS NOT NULL",
            "CREATE TRIGGER trg_posts AFTER INSERT ON posts BEGIN UPDATE users SET name=name WHERE id=NEW.uid; END",
        ] {
            ex(&f, &r, s).await;
        }
        let mut diffs = Vec::new();
        let check =
            |label: &str, fr: Vec<Vec<String>>, rr: Vec<Vec<String>>, d: &mut Vec<String>| {
                if fr != rr {
                    d.push(format!(
                        "  [{label}]\n     frank= {fr:?}\n     stock= {rr:?}"
                    ));
                }
            };

        // all objects by (type, name)
        check(
            "all objects",
            fq(&f, "SELECT type,name FROM sqlite_master ORDER BY type,name").await,
            rq(&r, "SELECT type,name FROM sqlite_master ORDER BY type,name"),
            &mut diffs,
        );
        // tables only
        check(
            "tables",
            fq(
                &f,
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name",
            )
            .await,
            rq(
                &r,
                "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name",
            ),
            &mut diffs,
        );
        // indexes with their tbl_name (includes the UNIQUE auto-index sqlite_autoindex_users_1)
        check(
            "indexes + tbl_name",
            fq(
                &f,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='index' ORDER BY name",
            )
            .await,
            rq(
                &r,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='index' ORDER BY name",
            ),
            &mut diffs,
        );
        // the UNIQUE-constraint auto-index exists (by name prefix)
        check("autoindex present", fq(&f, "SELECT count(*) FROM sqlite_master WHERE type='index' AND name LIKE 'sqlite_autoindex_%'").await,
              rq(&r, "SELECT count(*) FROM sqlite_master WHERE type='index' AND name LIKE 'sqlite_autoindex_%'"), &mut diffs);
        // view + trigger with tbl_name
        check(
            "view row",
            fq(
                &f,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='view'",
            )
            .await,
            rq(
                &r,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='view'",
            ),
            &mut diffs,
        );
        check(
            "trigger row",
            fq(
                &f,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='trigger'",
            )
            .await,
            rq(
                &r,
                "SELECT type,name,tbl_name FROM sqlite_master WHERE type='trigger'",
            ),
            &mut diffs,
        );
        // an index's tbl_name points at its owning table
        check("index tbl_name mapping", fq(&f, "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='posts' ORDER BY name").await,
              rq(&r, "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='posts' ORDER BY name"), &mut diffs);

        // ── AUTOINCREMENT -> sqlite_sequence appears ──
        ex(
            &f,
            &r,
            "CREATE TABLE ai(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
        )
        .await;
        ex(&f, &r, "INSERT INTO ai(v) VALUES ('a'),('b')").await;
        check(
            "sqlite_sequence present",
            fq(
                &f,
                "SELECT name FROM sqlite_master WHERE name='sqlite_sequence'",
            )
            .await,
            rq(
                &r,
                "SELECT name FROM sqlite_master WHERE name='sqlite_sequence'",
            ),
            &mut diffs,
        );
        check(
            "sqlite_sequence row",
            fq(&f, "SELECT name,seq FROM sqlite_sequence WHERE name='ai'").await,
            rq(&r, "SELECT name,seq FROM sqlite_sequence WHERE name='ai'"),
            &mut diffs,
        );

        // ── DROP removes catalog rows (table + its indexes) ──
        ex(&f, &r, "DROP INDEX ix_posts_uid").await;
        check(
            "after drop index",
            fq(
                &f,
                "SELECT name FROM sqlite_master WHERE type='index' ORDER BY name",
            )
            .await,
            rq(
                &r,
                "SELECT name FROM sqlite_master WHERE type='index' ORDER BY name",
            ),
            &mut diffs,
        );
        ex(&f, &r, "DROP TABLE posts").await;
        check(
            "after drop table",
            fq(&f, "SELECT type,name FROM sqlite_master ORDER BY type,name").await,
            rq(&r, "SELECT type,name FROM sqlite_master ORDER BY type,name"),
            &mut diffs,
        );

        // ── ALTER RENAME updates name (and tbl_name of dependents) ──
        ex(&f, &r, "ALTER TABLE users RENAME TO members").await;
        check("after rename table", fq(&f, "SELECT type,name,tbl_name FROM sqlite_master WHERE type IN('table','index','view') ORDER BY type,name").await,
              rq(&r, "SELECT type,name,tbl_name FROM sqlite_master WHERE type IN('table','index','view') ORDER BY type,name"), &mut diffs);

        // total object count
        check(
            "total count",
            fq(&f, "SELECT count(*) FROM sqlite_master").await,
            rq(&r, "SELECT count(*) FROM sqlite_master"),
            &mut diffs,
        );

        assert!(
            diffs.is_empty(),
            "{} sqlite_master catalog divergence(s) vs rusqlite:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// bd-pkuz0: CREATE TABLE must allocate the table's own root page before its
/// PRIMARY KEY / UNIQUE autoindex roots (matching stock's `sqlite3StartTable`),
/// across `:memory:`, file-backed, and stock `rusqlite` reading the
/// frank-written file.
#[test]
fn create_table_rootpage_precedes_autoindexes_oracle_bd_pkuz0() {
    asupersync::test_utils::run_test(|| async {
        let cases: &[(&str, &[&str], &str, &str)] = &[
            (
                "single_unique",
                &["CREATE TABLE t(a UNIQUE)", "INSERT INTO t VALUES (1),(2)"],
                "t",
                "SELECT a FROM t ORDER BY a",
            ),
            (
                "pk_and_unique",
                &[
                    "CREATE TABLE t(a PRIMARY KEY, b UNIQUE)",
                    "INSERT INTO t VALUES ('k1', 10),('k2', 20)",
                ],
                "t",
                "SELECT a, b FROM t ORDER BY a",
            ),
            (
                "without_rowid_pk_and_unique",
                &[
                    "CREATE TABLE t(a PRIMARY KEY, b UNIQUE) WITHOUT ROWID",
                    "INSERT INTO t VALUES ('k1', 10),('k2', 20)",
                ],
                "t",
                "SELECT a, b FROM t ORDER BY a",
            ),
            (
                "auto_vacuum_full",
                &[
                    "PRAGMA auto_vacuum = FULL",
                    "CREATE TABLE a(x)",
                    "CREATE TABLE b(y UNIQUE)",
                    "INSERT INTO a VALUES (7)",
                    "INSERT INTO b VALUES (9),(11)",
                ],
                "b",
                "SELECT y FROM b ORDER BY y",
            ),
            (
                "autoincrement_and_unique",
                &[
                    "CREATE TABLE t(a INTEGER PRIMARY KEY AUTOINCREMENT, b UNIQUE)",
                    "INSERT INTO t(b) VALUES ('x'),('y')",
                ],
                "t",
                "SELECT a, b FROM t ORDER BY a",
            ),
        ];

        let rootpage_sql = "SELECT name, rootpage FROM sqlite_schema ORDER BY rootpage";

        for (label, stmts, table_name, data_sql) in cases {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let f_path = dir.path().join(format!("frank_{label}.db"));
                let r_path = dir.path().join(format!("stock_{label}.db"));

                let f = Connection::open(if file_backed {
                    f_path.to_str().unwrap()
                } else {
                    ":memory:"
                })
                .await
                .unwrap();
                let r = if file_backed {
                    rusqlite::Connection::open(&r_path).unwrap()
                } else {
                    rusqlite::Connection::open_in_memory().unwrap()
                };

                for s in *stmts {
                    ex(&f, &r, s).await;
                }

                let frank_roots = fq(&f, rootpage_sql).await;
                let stock_roots = rq(&r, rootpage_sql);
                assert_eq!(
                    frank_roots, stock_roots,
                    "case={label} file={file_backed}: sqlite_schema rootpage order diverged"
                );

                // Negative check: the table must NOT get a higher rootpage than
                // any of its own autoindexes.
                let table_tag = format!("text:{table_name}");
                let table_rp: i64 = frank_roots
                    .iter()
                    .find(|row| row[0] == table_tag)
                    .and_then(|row| row[1].strip_prefix("int:")?.parse().ok())
                    .unwrap_or_else(|| {
                        panic!("case={label} file={file_backed}: missing table {table_name} in {frank_roots:?}")
                    });
                let autoindex_prefix = format!("text:sqlite_autoindex_{table_name}_");
                let autoindex_rps: Vec<i64> = frank_roots
                    .iter()
                    .filter(|row| row[0].starts_with(&autoindex_prefix))
                    .map(|row| row[1].strip_prefix("int:").unwrap().parse::<i64>().unwrap())
                    .collect();
                assert!(
                    !autoindex_rps.is_empty(),
                    "case={label} file={file_backed}: expected autoindex rows in {frank_roots:?}"
                );
                for ai_rp in &autoindex_rps {
                    assert!(
                        table_rp < *ai_rp,
                        "case={label} file={file_backed}: table {table_name} rootpage ({table_rp}) must precede autoindex rootpage ({ai_rp})"
                    );
                }

                assert_eq!(
                    fq(&f, data_sql).await,
                    rq(&r, data_sql),
                    "case={label} file={file_backed}: data rows diverged"
                );
                assert_eq!(
                    fq(&f, "PRAGMA integrity_check").await,
                    vec![vec!["text:ok".to_owned()]],
                    "case={label} file={file_backed}: integrity_check failed"
                );

                f.close().await.unwrap();

                if file_backed {
                    let frank_read_by_stock = rusqlite::Connection::open_with_flags(
                        &f_path,
                        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
                    )
                    .unwrap();
                    assert_eq!(
                        rq(&frank_read_by_stock, "PRAGMA integrity_check"),
                        vec![vec!["text:ok".to_owned()]],
                        "case={label}: rusqlite integrity_check on frank-written file failed"
                    );
                    assert_eq!(
                        rq(&frank_read_by_stock, rootpage_sql),
                        stock_roots,
                        "case={label}: rusqlite reading frank-written file saw different rootpages"
                    );
                    assert_eq!(
                        rq(&frank_read_by_stock, data_sql),
                        rq(&r, data_sql),
                        "case={label}: rusqlite reading frank-written file saw different rows"
                    );
                }
            }
        }
    });
}
