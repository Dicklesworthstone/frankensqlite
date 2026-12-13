//! bd-z9sdp — Oracle-parity e2e: multi-constraint column definitions.
//!
//! A single column may carry several constraints at once
//! (`NOT NULL DEFAULT 5 CHECK (a > 0) UNIQUE`); all of them must be enforced
//! together, and an omitted value takes the DEFAULT — which is itself then
//! subject to the column's UNIQUE/CHECK. This also covers a `COLLATE NOCASE
//! UNIQUE` column (case-insensitive uniqueness). Each scenario asserts
//! per-statement agreement with rusqlite, then compares the resulting rows.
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
fn all_four_constraints_on_one_column() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, \
             a INTEGER NOT NULL DEFAULT 5 CHECK (a > 0) UNIQUE)",
                "INSERT INTO t(id,a) VALUES (1,10)",   // ok
                "INSERT INTO t(id,a) VALUES (2,10)",   // UNIQUE(a) violation -> error
                "INSERT INTO t(id,a) VALUES (3,-5)",   // CHECK(a>0) violation -> error
                "INSERT INTO t(id,a) VALUES (4,NULL)", // NOT NULL violation -> error
                "INSERT INTO t(id) VALUES (5)",        // a defaults to 5 -> ok
            ],
            &["SELECT id, a FROM t ORDER BY id"], // (1,10),(5,5)
            "all_four_constraints_on_one_column",
        )
        .await;
    });
}

#[test]
fn default_value_rechecked_against_unique() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, \
             a INTEGER NOT NULL DEFAULT 5 CHECK (a > 0) UNIQUE)",
                "INSERT INTO t(id) VALUES (1)", // a -> default 5
                "INSERT INTO t(id) VALUES (2)", // a -> default 5 again -> UNIQUE violation -> error
                "INSERT INTO t(id,a) VALUES (3,7)",
            ],
            &["SELECT id, a FROM t ORDER BY id"], // (1,5),(3,7)
            "default_value_rechecked_against_unique",
        )
        .await;
    });
}

#[test]
fn collate_nocase_unique_column() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE UNIQUE)",
                "INSERT INTO t VALUES (1,'Apple')",
                "INSERT INTO t VALUES (2,'apple')", // NOCASE-equal -> UNIQUE violation -> error
                "INSERT INTO t VALUES (3,'Banana')",
            ],
            &[
                "SELECT id, name FROM t ORDER BY id", // (1,'Apple'),(3,'Banana')
                "SELECT id FROM t WHERE name = 'APPLE'", // NOCASE -> 1
            ],
            "collate_nocase_unique_column",
        )
        .await;
    });
}

#[test]
fn check_and_default_expression() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                // DEFAULT is an expression; CHECK references the column.
                "CREATE TABLE t (id INTEGER PRIMARY KEY, \
             qty INTEGER DEFAULT (2 * 5) CHECK (qty BETWEEN 0 AND 100))",
                "INSERT INTO t(id) VALUES (1)", // qty -> 10
                "INSERT INTO t(id,qty) VALUES (2,50)",
                "INSERT INTO t(id,qty) VALUES (3,200)", // CHECK fails -> error
            ],
            &["SELECT id, qty FROM t ORDER BY id"], // (1,10),(2,50)
            "check_and_default_expression",
        )
        .await;
    });
}

// An unparenthesized DEFAULT takes one signed term, so the constraints that
// follow it keep their meaning. Parsing `DEFAULT 0 NOT NULL` as the default
// `0 IS NOT NULL` used to store 1 and drop the NOT NULL constraint.
#[test]
fn default_term_before_not_null_and_collate() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "CREATE TABLE t (id INTEGER PRIMARY KEY, \
             deleted INTEGER DEFAULT 0 NOT NULL, \
             score INTEGER DEFAULT -7 CHECK (score < 100), \
             kind TEXT DEFAULT 'a' COLLATE NOCASE)",
                "INSERT INTO t(id) VALUES (1)", // all defaults
                "INSERT INTO t(id, deleted) VALUES (2, NULL)", // NOT NULL -> error
                "INSERT INTO t(id, kind) VALUES (3, 'A')",
                "ALTER TABLE t ADD COLUMN flag INTEGER DEFAULT 42 NOT NULL",
                "INSERT INTO t(id) VALUES (5)",
                "CREATE TABLE bad (a INTEGER DEFAULT 1 + 2)", // syntax error in both
            ],
            &[
                "SELECT id, deleted, score, kind, flag FROM t ORDER BY id",
                "SELECT count(*) FROM t WHERE kind = 'A'", // NOCASE -> 3
                "SELECT name, \"notnull\", dflt_value FROM pragma_table_info('t') ORDER BY cid",
            ],
            "default_term_before_not_null_and_collate",
        )
        .await;
    });
}

// Same shape on a database file created by stock SQLite: FrankenSQLite
// re-parses the stored schema text, and stock must still find the rows valid.
#[test]
fn default_term_on_stock_created_file() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir_in(std::env::temp_dir())
            .or_else(|_| tempfile::tempdir_in("."))
            .expect("tempdir");
        let path = dir.path().join("stock_default_term.db");
        {
            let c = rusqlite::Connection::open(&path).expect("stock create");
            c.execute_batch(
                "CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT NOT NULL, \
                 deleted INTEGER DEFAULT 0 NOT NULL, kind TEXT DEFAULT 'a' COLLATE NOCASE)",
            )
            .expect("stock schema");
        }
        let f = Connection::open(path.to_str().expect("utf8 path"))
            .await
            .expect("frank open");
        f.execute("INSERT INTO items(name) VALUES ('x')")
            .await
            .expect("default insert");
        assert!(
            f.execute("INSERT INTO items(name, deleted) VALUES ('y', NULL)")
                .await
                .is_err(),
            "NOT NULL after DEFAULT must still be enforced on a stock schema"
        );
        f.execute("INSERT INTO items(name, kind) VALUES ('z', 'A')")
            .await
            .expect("collated insert");
        assert_eq!(
            frank_rows(&f, "SELECT name, deleted, kind FROM items ORDER BY name")
                .await
                .expect("frank rows"),
            vec![
                vec!["'x'".to_owned(), "0".to_owned(), "'a'".to_owned()],
                vec!["'z'".to_owned(), "0".to_owned(), "'A'".to_owned()],
            ]
        );
        f.close().await.expect("frank close");

        let c = rusqlite::Connection::open(&path).expect("stock reopen");
        assert_eq!(
            sqlite_rows(&c, "SELECT name, deleted, kind FROM items ORDER BY name")
                .expect("stock rows"),
            vec![
                vec!["'x'".to_owned(), "0".to_owned(), "'a'".to_owned()],
                vec!["'z'".to_owned(), "0".to_owned(), "'A'".to_owned()],
            ]
        );
        assert_eq!(
            sqlite_rows(&c, "SELECT count(*) FROM items WHERE kind = 'A'").expect("nocase"),
            vec![vec!["2".to_owned()]]
        );
        assert_eq!(
            sqlite_rows(&c, "PRAGMA integrity_check").expect("integrity"),
            vec![vec!["'ok'".to_owned()]]
        );
    });
}

/// bd-zmt2x: stock's grammar for an unparenthesized DEFAULT is one term
/// (NULL, number, string, blob, CURRENT_*) with an optional sign, or a bare
/// identifier, `INDEXED` or keyword that falls back to ID, which it stores as
/// the string it spells. These are syntax errors there ...
const BD_ZMT2X_REJECTED: &[&str] = &[
    "CAST(1 AS INT)",
    "abs(1)",
    "-abs(1)",
    "NOT 1",
    "-true",
    "+-1",
    "- -1",
    "+abc",
    "CASE WHEN 1 THEN 2 END",
    "EXISTS (SELECT 1)",
    "?",
    "left",
    "select",
    "1 + 2",
    "'a' || 'b'",
];

/// ... and these are defaults stock stores.
const BD_ZMT2X_ACCEPTED: &[&str] = &[
    "abort",
    "Key",
    "replace",
    "indexed",
    "glob",
    "like",
    "raise",
    "cast",
    "match",
    "window",
    "stored",
    "concurrent",
    "with",
    "true",
    "FALSE",
    "-NULL",
    "-x'01'",
    "-'abc'",
    "+'x'",
    "1_000",
    "0x10",
    "-0x10",
    "1e5",
    ".5",
    "\"dq\"",
    "[br]",
    "rowid",
    "-9223372036854775808",
    "9223372036854775808",
    "(abs(-3))",
];

async fn bd_zmt2x_frank(conn: &Connection, sql: &str) -> String {
    if sql.starts_with("SELECT") {
        match frank_rows(conn, sql).await {
            Ok(rows) => format!("{rows:?}"),
            Err(e) => format!("ERR {e}"),
        }
    } else {
        match conn.execute(sql).await {
            Ok(_) => "OK".to_owned(),
            Err(e) => format!("ERR {e}"),
        }
    }
}

fn bd_zmt2x_stock(conn: &rusqlite::Connection, sql: &str) -> String {
    // rusqlite's Display appends " in <sql> at offset <n>" to a prepare
    // error; fsqlite must carry the engine's message itself.
    let message = |error: rusqlite::Error| match error {
        rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    };
    if sql.starts_with("SELECT") {
        if let Err(error) = conn.prepare(sql) {
            return format!("ERR {}", message(error));
        }
        match sqlite_rows(conn, sql) {
            Ok(rows) => format!("{rows:?}"),
            Err(e) => format!("ERR {e}"),
        }
    } else {
        match conn.execute_batch(sql) {
            Ok(()) => "OK".to_owned(),
            Err(e) => format!("ERR {}", message(e)),
        }
    }
}

#[test]
fn unparenthesized_default_grammar_like_stock_bd_zmt2x() {
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.expect("open frank");
        let stock = rusqlite::Connection::open_in_memory().expect("open stock");
        frank
            .execute("CREATE TABLE base (id INTEGER PRIMARY KEY)")
            .await
            .expect("frank base");
        stock
            .execute_batch(
                "CREATE TABLE base (id INTEGER PRIMARY KEY); INSERT INTO base VALUES (1)",
            )
            .expect("stock base");
        frank
            .execute("INSERT INTO base VALUES (1)")
            .await
            .expect("frank base row");
        let mut steps = Vec::new();
        for (i, form) in BD_ZMT2X_REJECTED
            .iter()
            .chain(BD_ZMT2X_ACCEPTED)
            .enumerate()
        {
            steps.push(format!("CREATE TABLE d{i} (a DEFAULT {form}, b)"));
            steps.push(format!("INSERT INTO d{i}(b) VALUES (0)"));
            steps.push(format!("SELECT quote(a), typeof(a) FROM d{i}"));
            steps.push(format!(
                "SELECT dflt_value FROM pragma_table_info('d{i}') WHERE name = 'a'"
            ));
            steps.push(format!("ALTER TABLE base ADD COLUMN c{i} DEFAULT {form}"));
        }
        steps.push("SELECT * FROM base".to_owned());
        let mut mismatches = Vec::new();
        for sql in &steps {
            let expected = bd_zmt2x_stock(&stock, sql);
            let actual = bd_zmt2x_frank(&frank, sql).await;
            // An error matches when frank's message carries stock's.
            let agrees = match (expected.strip_prefix("ERR "), actual.strip_prefix("ERR ")) {
                (Some(stock_msg), Some(frank_msg)) => frank_msg.contains(stock_msg),
                (None, None) => expected == actual,
                _ => false,
            };
            if !agrees {
                mismatches.push(format!("{sql}\n  frank: {actual}\n  stock: {expected}"));
            }
        }
        // Pinned stock answers, so the scenario cannot pass vacuously.
        for (sql, pinned) in [
            (
                "CREATE TABLE p1 (a DEFAULT CAST(1 AS INT), b)",
                "ERR near \"(\": syntax error",
            ),
            (
                "CREATE TABLE p2 (a DEFAULT NOT 1, b)",
                "ERR near \"NOT\": syntax error",
            ),
            ("CREATE TABLE p3 (a DEFAULT abort, b)", "OK"),
        ] {
            let expected = bd_zmt2x_stock(&stock, sql);
            if expected != pinned {
                mismatches.push(format!(
                    "stock changed: {sql}\n  stock:  {expected}\n  pinned: {pinned}"
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}

/// bd-zmt2x: a file fsqlite writes must stay readable by stock. fsqlite used
/// to persist `DEFAULT CAST(1 AS INT)`, after which stock refused the whole
/// file ("malformed database schema").
#[test]
fn unparenthesized_default_file_stays_stock_readable_bd_zmt2x() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("zmt2x.db");
        let frank = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("frank open");
        for form in BD_ZMT2X_REJECTED {
            assert!(
                frank
                    .execute(&format!("CREATE TABLE bad (a DEFAULT {form}, b)"))
                    .await
                    .is_err(),
                "fsqlite must refuse DEFAULT {form}, which stock cannot parse"
            );
        }
        let mut written = Vec::new();
        for (i, form) in BD_ZMT2X_ACCEPTED.iter().enumerate() {
            frank
                .execute(&format!("CREATE TABLE d{i} (a DEFAULT {form}, b)"))
                .await
                .unwrap_or_else(|e| panic!("DEFAULT {form}: {e}"));
            frank
                .execute(&format!("INSERT INTO d{i}(b) VALUES (0)"))
                .await
                .expect("frank default row");
            written.push(
                frank_rows(&frank, &format!("SELECT quote(a) FROM d{i}"))
                    .await
                    .expect("frank rows"),
            );
        }
        frank.close().await.expect("frank close");

        let stock = rusqlite::Connection::open(&path).expect("stock open");
        assert_eq!(
            sqlite_rows(&stock, "PRAGMA integrity_check").expect("stock reads the schema"),
            vec![vec!["'ok'".to_owned()]]
        );
        for (i, rows) in written.iter().enumerate() {
            stock
                .execute_batch(&format!("INSERT INTO d{i}(b) VALUES (1)"))
                .expect("stock default row");
            let mut expected = rows.clone();
            expected.extend(rows.iter().cloned());
            assert_eq!(
                sqlite_rows(&stock, &format!("SELECT quote(a) FROM d{i} ORDER BY b"))
                    .expect("rows"),
                expected,
                "DEFAULT {}",
                BD_ZMT2X_ACCEPTED[i]
            );
        }
    });
}
