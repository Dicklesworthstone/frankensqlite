#![recursion_limit = "512"]

//! GH #209 (bd-c6jre): `ALTER TABLE <fts5> RENAME TO <new>` must rename the
//! FTS5 virtual table together with all five of its shadow tables
//! (`_config`, `_content`, `_data`, `_docsize`, `_idx`) and keep the table
//! fully functional — exactly like stock SQLite. FrankenSQLite previously
//! rejected the rename with `Unsupported`.
//!
//! Cross-checked against stock SQLite (rusqlite, which ships fts5):
//!  (a) `MATCH` on the NEW name returns the indexed row,
//!  (b) the OLD name (and its shadows) are gone,
//!  (c) the renamed shadow tables exist in sqlite_master,
//!  (d) a fresh reopen of a file-backed DB still `MATCH`es on the new name,
//!      and stock SQLite can read the renamed image,
//!  plus a control that a non-FTS5 rename still works and that an `INSERT`
//!  after the rename still updates the index.
//!
//! Requires `--features ext-fts5`.

#![cfg(feature = "ext-fts5")]

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// Scalar `i64` from the first column of the first row.
async fn scalar_i64(conn: &Connection, sql: &str) -> i64 {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("query `{sql}`: {e}"));
    match rows.first().map(|row| row.values().first().cloned()) {
        Some(Some(SqliteValue::Integer(n))) => n,
        other => panic!("expected integer scalar from `{sql}`, got {other:?}"),
    }
}

/// Sorted set of `type='table'` names visible in frank's sqlite_master.
async fn frank_table_names(conn: &Connection) -> Vec<String> {
    let mut names: Vec<String> = conn
        .query("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .await
        .expect("query sqlite_master")
        .iter()
        .map(|row| match row.values().first() {
            Some(SqliteValue::Text(s)) => s.as_ref().to_owned(),
            other => panic!("expected text name, got {other:?}"),
        })
        .collect();
    names.sort();
    names
}

/// Sorted set of `type='table'` names visible in stock SQLite's sqlite_master.
fn stock_table_names(conn: &rusqlite::Connection) -> Vec<String> {
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .unwrap();
    let mut names: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names.sort();
    names
}

#[test]
fn fts5_rename_table_matches_stock_gh209() {
    asupersync::test_utils::run_test(|| async {
        // --- frank ---
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE VIRTUAL TABLE ft USING fts5(a, b)")
            .await
            .expect("create fts5");
        conn.execute("INSERT INTO ft VALUES('hello', 'world')")
            .await
            .expect("insert row");

        conn.execute("ALTER TABLE ft RENAME TO ft2")
            .await
            .expect("RENAME TO ft2 must succeed (GH #209)");

        // (a) MATCH on the new name returns the row.
        assert_eq!(
            scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'").await,
            1,
            "MATCH on the renamed fts5 table must find the indexed row"
        );

        // (b) The old name is gone.
        let old_lookup = conn
            .query("SELECT name FROM sqlite_master WHERE name='ft' AND type='table'")
            .await
            .unwrap();
        assert!(old_lookup.is_empty(), "old vtab name `ft` must be gone");
        assert!(
            conn.query("SELECT count(*) FROM ft WHERE ft MATCH 'hello'")
                .await
                .is_err(),
            "querying the old name must fail after rename"
        );

        // (c) The renamed shadow tables exist in sqlite_master.
        let frank_names = frank_table_names(&conn).await;
        for expected in [
            "ft2",
            "ft2_config",
            "ft2_content",
            "ft2_data",
            "ft2_docsize",
            "ft2_idx",
        ] {
            assert!(
                frank_names.iter().any(|n| n == expected),
                "expected `{expected}` in sqlite_master, got {frank_names:?}"
            );
        }
        // No `ft`-prefixed leftovers survive the rename.
        assert!(
            !frank_names
                .iter()
                .any(|n| n == "ft" || n.starts_with("ft_")),
            "no old `ft`/`ft_*` entries may remain, got {frank_names:?}"
        );

        // --- stock oracle: identical operations, identical catalog shape ---
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch("CREATE VIRTUAL TABLE ft USING fts5(a, b);")
            .unwrap();
        r.execute("INSERT INTO ft VALUES('hello', 'world')", [])
            .unwrap();
        r.execute_batch("ALTER TABLE ft RENAME TO ft2;").unwrap();
        let stock_match: i64 = r
            .query_row(
                "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stock_match, 1, "stock MATCH sanity after rename");

        assert_eq!(
            frank_table_names(&conn).await,
            stock_table_names(&r),
            "frank's renamed catalog (table names) must equal stock SQLite's"
        );
    });
}

#[test]
fn fts5_rename_table_insert_after_rename_updates_index_gh209() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE VIRTUAL TABLE ft USING fts5(a, b)")
            .await
            .unwrap();
        conn.execute("INSERT INTO ft VALUES('hello', 'world')")
            .await
            .unwrap();
        conn.execute("ALTER TABLE ft RENAME TO ft2").await.unwrap();

        // INSERT through the renamed table still updates the live index.
        conn.execute("INSERT INTO ft2 VALUES('fresh', 'document')")
            .await
            .expect("insert into renamed fts5 table");

        assert_eq!(
            scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'fresh'").await,
            1,
            "a row inserted after rename must be searchable"
        );
        assert_eq!(
            scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'").await,
            1,
            "the pre-rename row must still be searchable"
        );
        assert_eq!(
            scalar_i64(&conn, "SELECT count(*) FROM ft2").await,
            2,
            "both rows must be present after rename + insert"
        );
    });
}

#[test]
fn fts5_rename_table_survives_reopen_gh209() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("fts5_rename_gh209.db");
        let db_str = db_path.to_string_lossy().into_owned();

        // Create, populate, rename, then close.
        {
            let conn = Connection::open(&db_str).await.unwrap();
            conn.execute("CREATE VIRTUAL TABLE ft USING fts5(a, b)")
                .await
                .unwrap();
            conn.execute("INSERT INTO ft VALUES('hello', 'world')")
                .await
                .unwrap();
            conn.execute("INSERT INTO ft VALUES('lorem', 'ipsum')")
                .await
                .unwrap();
            conn.execute("ALTER TABLE ft RENAME TO ft2").await.unwrap();
            // MATCH works before the reopen too.
            assert_eq!(
                scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'").await,
                1
            );
            conn.close().await.unwrap();
        }

        // (d) A fresh reopen still MATCHes on the new name (lazy shadow bind).
        {
            let conn = Connection::open(&db_str).await.unwrap();
            assert_eq!(
                scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'").await,
                1,
                "reopened DB must MATCH on the renamed table"
            );
            assert_eq!(
                scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'lorem'").await,
                1,
                "reopened DB must MATCH the second row too"
            );
            // Insert after reopen keeps working against the renamed shadows.
            conn.execute("INSERT INTO ft2 VALUES('reopened', 'row')")
                .await
                .expect("insert after reopen");
            assert_eq!(
                scalar_i64(&conn, "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'reopened'").await,
                1,
                "insert after reopen must update the renamed index"
            );
            conn.close().await.unwrap();
        }

        // Stock SQLite reads the renamed on-disk image and MATCHes on it.
        let stock = rusqlite::Connection::open(&db_path).unwrap();
        let integrity: String = stock
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(integrity, "ok", "stock integrity_check on renamed image");
        let stock_match: i64 = stock
            .query_row(
                "SELECT count(*) FROM ft2 WHERE ft2 MATCH 'hello'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            stock_match, 1,
            "stock SQLite must MATCH on the frank-renamed table"
        );
        // The old name must not exist for stock either.
        let stock_old: i64 = stock
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE name='ft' AND type='table'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(stock_old, 0, "old vtab name must be absent on disk");
    });
}

#[test]
fn fts5_case_only_rename_matches_stock_message_bd_3nppp() {
    // bd-3nppp: `ALTER TABLE t RENAME TO T` (case-only) on an fts5 table must be
    // REJECTED with stock sqlite3's exact message and error code, not frank's
    // internal shadow-name preflight error ("internal error: table T_data
    // already exists" / SQLITE_INTERNAL). Both oracles agree and reject with
    // SQLITE_ERROR: "there is already another table or index with this name: T"
    // (verified against sqlite3 3.46.1 CLI and bundled 3.53.2 via rusqlite).
    // Stock never lets RENAME change a name's stored case. A non-fts5 control
    // asserts the ordinary rename path matches the same stock message.
    asupersync::test_utils::run_test(|| async {
        // --- stock oracle (bundled, fts5-capable) ---
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch("CREATE VIRTUAL TABLE t USING fts5(a, b);")
            .unwrap();
        let stock_msg = r
            .execute_batch("ALTER TABLE t RENAME TO T;")
            .expect_err("stock must reject a case-only fts5 rename")
            .to_string();
        assert_eq!(
            stock_msg, "there is already another table or index with this name: T",
            "stock oracle message drifted"
        );

        // --- frank: same op, error must match stock verbatim ---
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE VIRTUAL TABLE t USING fts5(a, b)")
            .await
            .expect("create fts5");
        let frank_msg = conn
            .execute("ALTER TABLE t RENAME TO T")
            .await
            .expect_err("frank must reject a case-only fts5 rename")
            .to_string();
        assert_eq!(
            frank_msg, stock_msg,
            "frank's case-only fts5 rename error must match stock verbatim"
        );

        // The vtab + its shadows must be untouched (reject, not partial-apply).
        let names = frank_table_names(&conn).await;
        for expected in ["t", "t_config", "t_content", "t_data", "t_docsize", "t_idx"] {
            assert!(
                names.iter().any(|n| n == expected),
                "fts5 table + shadows must survive the rejected rename, got {names:?}"
            );
        }
        assert!(
            !names.iter().any(|n| n == "T" || n.starts_with("T_")),
            "no upper-cased catalog entries may appear after a rejected rename, got {names:?}"
        );

        // --- non-fts5 control: ordinary case-only rename, same stock message ---
        let r2 = rusqlite::Connection::open_in_memory().unwrap();
        r2.execute_batch("CREATE TABLE p(a, b);").unwrap();
        let stock_ctrl = r2
            .execute_batch("ALTER TABLE p RENAME TO P;")
            .expect_err("stock must reject a case-only ordinary rename")
            .to_string();
        assert_eq!(
            stock_ctrl,
            "there is already another table or index with this name: P"
        );
        let conn2 = Connection::open(":memory:").await.unwrap();
        conn2.execute("CREATE TABLE p(a, b)").await.unwrap();
        let frank_ctrl = conn2
            .execute("ALTER TABLE p RENAME TO P")
            .await
            .expect_err("frank must reject a case-only ordinary rename")
            .to_string();
        assert_eq!(
            frank_ctrl, stock_ctrl,
            "frank's ordinary case-only rename error must match stock verbatim"
        );
    });
}

#[test]
fn non_fts5_rename_still_works_gh209() {
    // Regression guard: narrowing the live-vtab rename guard to FTS5 must not
    // disturb ordinary table renames.
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        conn.execute("CREATE TABLE plain(x INTEGER, y TEXT)")
            .await
            .unwrap();
        conn.execute("INSERT INTO plain VALUES(1, 'one'), (2, 'two')")
            .await
            .unwrap();
        conn.execute("ALTER TABLE plain RENAME TO plain2")
            .await
            .expect("ordinary table rename must still work");

        assert_eq!(
            scalar_i64(&conn, "SELECT count(*) FROM plain2").await,
            2,
            "renamed ordinary table must retain its rows"
        );
        assert!(
            conn.query("SELECT * FROM plain").await.is_err(),
            "old ordinary-table name must be gone"
        );
    });
}

/// bd-7sw05: one statement sequence run on both engines, plus outcomes stock
/// must produce (`"<sql> => <outcome>"`) so the comparison is never vacuous.
struct RenameRollbackCase {
    name: &'static str,
    statements: &'static [&'static str],
    stock_pins: &'static [&'static str],
}

const RENAME_ROLLBACK_CASES: &[RenameRollbackCase] = &[
    RenameRollbackCase {
        name: "ROLLBACK",
        statements: &[
            "CREATE VIRTUAL TABLE vt USING fts5(x)",
            "INSERT INTO vt VALUES ('a b')",
            "BEGIN",
            "ALTER TABLE vt RENAME TO w",
            "ROLLBACK",
            "SELECT x FROM vt ORDER BY rowid",
            "SELECT x FROM vt WHERE vt MATCH 'a'",
            "SELECT name FROM sqlite_master ORDER BY name",
            "SELECT x FROM w",
            "INSERT INTO vt VALUES ('d e')",
            "SELECT count(*) FROM vt WHERE vt MATCH 'd'",
            "DELETE FROM vt WHERE x = 'a b'",
            "SELECT x FROM vt ORDER BY rowid",
            "CREATE VIRTUAL TABLE w USING fts5(y)",
            "INSERT INTO w VALUES ('q')",
            "SELECT y FROM w WHERE w MATCH 'q'",
            "DROP TABLE w",
            "ALTER TABLE vt RENAME TO v2",
            "SELECT x FROM v2 WHERE v2 MATCH 'd'",
            "INSERT INTO v2(v2) VALUES ('integrity-check')",
            "PRAGMA integrity_check",
        ],
        stock_pins: &[
            "SELECT x FROM vt WHERE vt MATCH 'a' => a b",
            "SELECT x FROM w => err: no such table: w",
            "SELECT y FROM w WHERE w MATCH 'q' => q",
            "SELECT x FROM v2 WHERE v2 MATCH 'd' => d e",
        ],
    },
    RenameRollbackCase {
        name: "ROLLBACK TO a savepoint, then COMMIT",
        statements: &[
            "CREATE VIRTUAL TABLE vt USING fts5(x)",
            "INSERT INTO vt VALUES ('a b')",
            "BEGIN",
            "INSERT INTO vt VALUES ('c')",
            "SAVEPOINT s",
            "ALTER TABLE vt RENAME TO w",
            "INSERT INTO w VALUES ('z')",
            "ROLLBACK TO s",
            "COMMIT",
            "SELECT x FROM vt ORDER BY rowid",
            "SELECT x FROM vt WHERE vt MATCH 'c'",
            "SELECT count(*) FROM vt WHERE vt MATCH 'z'",
            "SELECT x FROM w",
            "CREATE VIRTUAL TABLE w USING fts5(y)",
            "SELECT count(*) FROM w",
        ],
        stock_pins: &[
            "SELECT x FROM vt ORDER BY rowid => a b~c",
            "SELECT count(*) FROM vt WHERE vt MATCH 'z' => 0",
            "CREATE VIRTUAL TABLE w USING fts5(y) => ok",
        ],
    },
    RenameRollbackCase {
        name: "rename, DROP the new name, ROLLBACK",
        statements: &[
            "CREATE VIRTUAL TABLE vt USING fts5(x)",
            "INSERT INTO vt VALUES ('a b')",
            "BEGIN",
            "ALTER TABLE vt RENAME TO w",
            "DROP TABLE w",
            "ROLLBACK",
            "SELECT x FROM vt WHERE vt MATCH 'a'",
            "SELECT x FROM w",
            "CREATE VIRTUAL TABLE w USING fts5(y)",
            "SELECT count(*) FROM w",
        ],
        stock_pins: &["SELECT x FROM vt WHERE vt MATCH 'a' => a b"],
    },
    RenameRollbackCase {
        name: "two renames, ROLLBACK",
        statements: &[
            "CREATE VIRTUAL TABLE vt USING fts5(x)",
            "INSERT INTO vt VALUES ('a b')",
            "BEGIN",
            "ALTER TABLE vt RENAME TO w",
            "ALTER TABLE w RENAME TO u",
            "ROLLBACK",
            "SELECT x FROM vt WHERE vt MATCH 'b'",
            "SELECT x FROM u",
            "SELECT x FROM w",
            "CREATE VIRTUAL TABLE u USING fts5(k)",
            "SELECT name FROM sqlite_master ORDER BY name",
        ],
        stock_pins: &[
            "SELECT x FROM vt WHERE vt MATCH 'b' => a b",
            "CREATE VIRTUAL TABLE u USING fts5(k) => ok",
        ],
    },
    RenameRollbackCase {
        name: "CREATE and rename in one transaction, ROLLBACK",
        statements: &[
            "BEGIN",
            "CREATE VIRTUAL TABLE nv USING fts5(y)",
            "ALTER TABLE nv RENAME TO w",
            "ROLLBACK",
            "SELECT name FROM sqlite_master ORDER BY name",
            "SELECT y FROM w",
            "CREATE VIRTUAL TABLE w USING fts5(z)",
            "INSERT INTO w VALUES ('q')",
            "SELECT z FROM w WHERE w MATCH 'q'",
            "CREATE VIRTUAL TABLE nv USING fts5(y)",
            "SELECT count(*) FROM nv",
        ],
        stock_pins: &[
            "CREATE VIRTUAL TABLE w USING fts5(z) => ok",
            "SELECT z FROM w WHERE w MATCH 'q' => q",
            "CREATE VIRTUAL TABLE nv USING fts5(y) => ok",
        ],
    },
    // Control: a committed rename keeps the new name and frees the old one.
    RenameRollbackCase {
        name: "committed rename (control)",
        statements: &[
            "CREATE VIRTUAL TABLE vt USING fts5(x)",
            "INSERT INTO vt VALUES ('a b')",
            "BEGIN",
            "ALTER TABLE vt RENAME TO w",
            "COMMIT",
            "SELECT x FROM w WHERE w MATCH 'a'",
            "SELECT x FROM vt",
            "SELECT name FROM sqlite_master ORDER BY name",
            "INSERT INTO w VALUES ('d e')",
            "SELECT count(*) FROM w WHERE w MATCH 'd'",
            "CREATE VIRTUAL TABLE vt USING fts5(y)",
            "INSERT INTO vt VALUES ('q')",
            "SELECT y FROM vt WHERE vt MATCH 'q'",
            "INSERT INTO w(w) VALUES ('integrity-check')",
            "PRAGMA integrity_check",
        ],
        stock_pins: &[
            "SELECT x FROM w WHERE w MATCH 'a' => a b",
            "SELECT x FROM vt => err: no such table: vt",
        ],
    },
];

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.starts_with("PRAGMA")
}

/// rusqlite appends the error offset to prepare errors; stock's message is
/// the part before it.
fn stock_message(error: &rusqlite::Error) -> String {
    let text = error.to_string();
    match text.find(" in SQL at offset ") {
        Some(at) => text[..at].to_owned(),
        None => text,
    }
}

fn stock_cell(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
        rusqlite::types::ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
        other => format!("{other:?}"),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = if returns_rows(sql) {
        conn.prepare(sql).and_then(|mut statement| {
            let columns = statement.column_count();
            let mut rows = statement.query([])?;
            let mut lines = Vec::new();
            while let Some(row) = rows.next()? {
                let cells = (0..columns)
                    .map(|i| row.get_ref(i).map(stock_cell))
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                lines.push(cells.join("|"));
            }
            Ok(lines.join("~"))
        })
    } else {
        conn.execute_batch(sql).map(|()| "ok".to_owned())
    };
    result.unwrap_or_else(|error| format!("err: {}", stock_message(&error)))
}

fn frank_cell(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Text(text) => text.as_ref().to_owned(),
        other => format!("{other:?}"),
    }
}

async fn frank_outcome(conn: &Connection, sql: &str) -> String {
    let result = if returns_rows(sql) {
        conn.query(sql).await.map(|rows| {
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(frank_cell)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect::<Vec<_>>()
                .join("~")
        })
    } else {
        conn.execute(sql).await.map(|_| "ok".to_owned())
    };
    result.unwrap_or_else(|error| format!("err: {error}"))
}

#[test]
fn fts5_rename_rolled_back_leaves_the_table_as_stock_does_bd_7sw05() {
    // bd-7sw05: a rolled-back `ALTER TABLE <fts5> RENAME` restored the schema
    // catalog but left the live virtual-table registry keyed by the new name,
    // so the old name read as a rootpage-0 ordinary table ("could not open
    // storage cursor on root page 0", "no such column: vt") and the new name
    // stayed taken ("live virtual table registry already contains w") until
    // the connection was reopened. Each case runs on a fresh stock connection
    // and on a fresh frank connection, in memory and file-backed, and the
    // statement-by-statement outcomes must be identical.
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for (index, case) in RENAME_ROLLBACK_CASES.iter().enumerate() {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let stock_log: Vec<String> = case
                .statements
                .iter()
                .map(|sql| format!("{sql} => {}", stock_outcome(&stock, sql)))
                .collect();
            for pin in case.stock_pins {
                assert!(
                    stock_log.iter().any(|entry| entry == pin),
                    "case `{}`: stock oracle drifted, `{pin}` missing from {stock_log:#?}",
                    case.name
                );
            }

            let file_path = dir.path().join(format!("bd_7sw05_{index}.db"));
            for target in [
                ":memory:".to_owned(),
                file_path.to_string_lossy().into_owned(),
            ] {
                let frank = Connection::open(&target).await.unwrap();
                let mut frank_log = Vec::with_capacity(case.statements.len());
                for sql in case.statements {
                    frank_log.push(format!("{sql} => {}", frank_outcome(&frank, sql).await));
                }
                assert_eq!(
                    frank_log, stock_log,
                    "case `{}` ({target}): frank must leave the table exactly as stock does",
                    case.name
                );
            }
        }
    });
}
