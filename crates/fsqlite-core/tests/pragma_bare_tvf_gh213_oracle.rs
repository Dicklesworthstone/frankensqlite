#![recursion_limit = "512"]

//! bd-xl98m (GH #207/#213 family): the *parenless* eponymous no-arg pragma
//! table-valued function form — `SELECT * FROM pragma_compile_options` (no
//! parens) — used to error `no such table`, while the call form
//! `SELECT * FROM pragma_compile_options()` worked. Bare-table resolution
//! consulted real tables and registered vtab modules but never the pragma-TVF
//! synthesize path, so every no-arg synthesize-path pragma TVF failed in bare
//! form.
//!
//! The fix routes a bare `pragma_<name>` whose name is a NO-ARG pragma TVF
//! through the same table-function execution path the call form already uses,
//! before the bare-table resolver can raise `NoSuchTable`.
//!
//! Oracle strategy: rusqlite (stock SQLite) is the oracle for the pragmas whose
//! contents are portable (`pragma_database_list`) and a name-set oracle for the
//! ones whose contents are build-specific (`pragma_function_list`,
//! `pragma_compile_options` — the compile flags and function catalog differ from
//! any reference build). For the build-specific pragmas the stronger assertion
//! is frank-internal: the bare form must return exactly what the call form and
//! the `PRAGMA` statement form return.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use std::collections::BTreeSet;

fn text(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Text(s) => s.as_ref().to_owned(),
        other => panic!("expected TEXT, got {other:?}"),
    }
}

fn int(v: &SqliteValue) -> i64 {
    match v {
        SqliteValue::Integer(n) => *n,
        other => panic!("expected INTEGER, got {other:?}"),
    }
}

async fn frank_rows(conn: &Connection, sql: &str) -> Vec<Row> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("frank error on `{sql}`: {e:?}"))
}

/// Sorted first-column TEXT values from a frank query.
async fn frank_col0_text(conn: &Connection, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = frank_rows(conn, sql)
        .await
        .iter()
        .map(|row| text(&row.values()[0]))
        .collect();
    out.sort();
    out
}

/// Sorted (seq, name) pairs from a frank `pragma_database_list`-shaped query.
async fn frank_seq_name(conn: &Connection, sql: &str) -> Vec<(i64, String)> {
    let mut out: Vec<(i64, String)> = frank_rows(conn, sql)
        .await
        .iter()
        .map(|row| (int(&row.values()[0]), text(&row.values()[1])))
        .collect();
    out.sort();
    out
}

/// Sorted first-column TEXT values from a stock rusqlite query against a fresh
/// in-memory database.
fn rusqlite_col0_text(sql: &str) -> Vec<String> {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let mut stmt = r
        .prepare(sql)
        .unwrap_or_else(|e| panic!("rusqlite prepare failed on `{sql}`: {e:?}"));
    let mut out: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    out.sort();
    out
}

/// Sorted (seq, name) pairs from a stock rusqlite `pragma_database_list` query.
fn rusqlite_seq_name(sql: &str) -> Vec<(i64, String)> {
    let r = rusqlite::Connection::open_in_memory().unwrap();
    let mut stmt = r.prepare(sql).unwrap();
    let mut out: Vec<(i64, String)> = stmt
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })
        .unwrap()
        .map(Result::unwrap)
        .collect();
    out.sort();
    out
}

/// The bare form of every no-arg synthesize-path pragma TVF must return exactly
/// what the call form and the `PRAGMA` statement form return (frank-internal).
/// This is the primary regression proof: the bare form no longer errors.
#[test]
fn bare_form_matches_call_and_statement_forms() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();

        // compile_options (single build-specific column).
        let bare = frank_col0_text(&conn, "SELECT * FROM pragma_compile_options").await;
        let call = frank_col0_text(&conn, "SELECT * FROM pragma_compile_options()").await;
        let stmt = frank_col0_text(&conn, "PRAGMA compile_options").await;
        assert!(
            !bare.is_empty(),
            "compile_options bare form must be non-empty"
        );
        assert_eq!(bare, call, "compile_options: bare must match call form");
        assert_eq!(bare, stmt, "compile_options: bare must match PRAGMA form");

        // function_list (build-specific catalog).
        let bare = frank_col0_text(&conn, "SELECT name FROM pragma_function_list").await;
        let call = frank_col0_text(&conn, "SELECT name FROM pragma_function_list()").await;
        let stmt = frank_col0_text(
            &conn,
            "SELECT name FROM (SELECT * FROM pragma_function_list())",
        )
        .await;
        assert!(
            !bare.is_empty(),
            "function_list bare form must be non-empty"
        );
        assert_eq!(bare, call, "function_list: bare must match call form");
        assert_eq!(
            bare, stmt,
            "function_list: bare must match derived call form"
        );

        // database_list (portable contents).
        let bare = frank_seq_name(&conn, "SELECT seq, name FROM pragma_database_list").await;
        let call = frank_seq_name(&conn, "SELECT seq, name FROM pragma_database_list()").await;
        assert_eq!(bare, call, "database_list: bare must match call form");
        assert_eq!(bare, vec![(0, "main".to_owned())]);
    });
}

/// Cross-engine oracle for the portable pragma: frank's bare
/// `pragma_database_list` must agree with stock SQLite's bare form.
#[test]
fn bare_database_list_matches_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let frank = frank_seq_name(&conn, "SELECT seq, name FROM pragma_database_list").await;
        let sqlite = rusqlite_seq_name("SELECT seq, name FROM pragma_database_list");
        assert_eq!(
            frank, sqlite,
            "bare pragma_database_list must match stock SQLite"
        );
    });
}

/// Name-set oracle for the build-specific catalog: every core, portable function
/// stock SQLite reports through the bare `pragma_function_list` must also appear
/// in frank's bare-form result (both engines accept the same SQL shape).
#[test]
fn bare_function_list_covers_core_functions_vs_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let frank: BTreeSet<String> =
            frank_col0_text(&conn, "SELECT name FROM pragma_function_list ORDER BY name")
                .await
                .into_iter()
                .map(|n| n.to_ascii_lowercase())
                .collect();
        let sqlite: BTreeSet<String> =
            rusqlite_col0_text("SELECT name FROM pragma_function_list ORDER BY name")
                .into_iter()
                .map(|n| n.to_ascii_lowercase())
                .collect();

        for f in [
            "abs", "coalesce", "length", "lower", "upper", "count", "sum", "min", "max",
        ] {
            assert!(sqlite.contains(f), "oracle drift: stock SQLite lacks `{f}`");
            assert!(
                frank.contains(f),
                "frank bare pragma_function_list missing core function `{f}`"
            );
        }
    });
}

/// A WHERE filter over the bare form must match stock SQLite.
#[test]
fn bare_form_where_filter_matches_rusqlite() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();
        let frank =
            frank_col0_text(&conn, "SELECT name FROM pragma_database_list WHERE seq = 0").await;
        let sqlite = rusqlite_col0_text("SELECT name FROM pragma_database_list WHERE seq = 0");
        assert_eq!(frank, vec!["main".to_owned()]);
        assert_eq!(
            frank, sqlite,
            "bare-form WHERE filter must match stock SQLite"
        );
    });
}

/// A JOIN of two pragma TVFs in bare form: a self-join of `pragma_database_list`
/// exercises the bare rewrite on both the primary and the joined source, and its
/// full result must match stock SQLite. A join of two *different* bare pragmas
/// must also execute and match the call form (frank-internal, since one pragma's
/// contents are build-specific).
#[test]
fn bare_form_join_of_two_pragma_tvfs() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();

        // Two pragma-TVF sources (self-join), cross-engine oracle.
        let frank: Vec<(String, String)> = frank_rows(
            &conn,
            "SELECT a.name, b.name FROM pragma_database_list a \
             JOIN pragma_database_list b ORDER BY 1, 2",
        )
        .await
        .iter()
        .map(|row| (text(&row.values()[0]), text(&row.values()[1])))
        .collect();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        let mut stmt = r
            .prepare(
                "SELECT a.name, b.name FROM pragma_database_list a \
                 JOIN pragma_database_list b ORDER BY 1, 2",
            )
            .unwrap();
        let sqlite: Vec<(String, String)> = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .map(Result::unwrap)
            .collect();
        assert_eq!(
            frank, sqlite,
            "bare self-join of pragma_database_list must match stock"
        );
        assert_eq!(frank, vec![("main".to_owned(), "main".to_owned())]);

        // A join of two *different* bare pragma TVFs must execute (no NoSuchTable)
        // and yield the same cardinality as the equivalent call form.
        let bare = frank_rows(
            &conn,
            "SELECT b.compile_options FROM pragma_database_list a \
             JOIN pragma_compile_options b",
        )
        .await;
        let call = frank_rows(
            &conn,
            "SELECT b.compile_options FROM pragma_database_list() a \
             JOIN pragma_compile_options() b",
        )
        .await;
        assert!(
            !bare.is_empty(),
            "cross join with compile_options must be non-empty"
        );
        assert_eq!(
            bare.len(),
            call.len(),
            "bare join of two different pragma TVFs must match the call form"
        );
    });
}

/// Control: the parenthesized call form still works (no regression), an unknown
/// bare name still raises `no such table` (the fix does not over-route), and an
/// arg-requiring pragma TVF is unaffected — its bare no-arg form still errors as
/// before, while its arg call form still succeeds.
#[test]
fn controls_call_form_unknown_name_and_arg_pragma() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.unwrap();

        // Call form still works.
        let call = frank_rows(&conn, "SELECT * FROM pragma_compile_options()").await;
        assert!(!call.is_empty(), "call form must still work");

        // A genuinely unknown bare name still errors (not over-routed).
        match conn
            .query("SELECT * FROM definitely_not_a_real_table_xyz")
            .await
        {
            Ok(rows) => panic!("unknown bare name unexpectedly succeeded: {rows:?}"),
            Err(e) => assert!(
                e.to_string().to_ascii_lowercase().contains("no such table"),
                "unknown bare name must raise `no such table`, got: {e}"
            ),
        }

        // Arg-requiring pragma TVF: its call-with-arg form still works ...
        conn.execute("CREATE TABLE t(a, b)").await.unwrap();
        let info: Vec<String> = frank_rows(&conn, "SELECT name FROM pragma_table_info('t')")
            .await
            .iter()
            .map(|row| text(&row.values()[0]))
            .collect();
        assert_eq!(
            info,
            vec!["a".to_owned(), "b".to_owned()],
            "arg call form must be unaffected"
        );

        // Bare eponymous pragma_table_info (bd-c1q6u): without a constraint on
        // hidden `arg`, stock SQLite returns 0 rows; with `WHERE arg = 't'`, it
        // returns the columns of `t` with hidden `arg='t'` and `schema=NULL`.
        let bare_empty = frank_rows(&conn, "SELECT * FROM pragma_table_info").await;
        assert!(
            bare_empty.is_empty(),
            "bare pragma_table_info without arg constraint must return 0 rows, got: {bare_empty:?}"
        );
        let bare_filtered: Vec<String> =
            frank_rows(&conn, "SELECT name FROM pragma_table_info WHERE arg = 't'")
                .await
                .iter()
                .map(|row| text(&row.values()[0]))
                .collect();
        assert_eq!(
            bare_filtered,
            vec!["a".to_owned(), "b".to_owned()],
            "bare pragma_table_info WHERE arg = 't' must match stock SQLite"
        );
    });
}

fn format_frank_value(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(i) => i.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => s.as_ref().to_owned(),
        SqliteValue::Blob(b) => {
            let mut out = String::from("X'");
            for byte in b.as_ref() {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02x}");
            }
            out.push('\'');
            out
        }
    }
}

fn format_stock_value(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(i) => i.to_string(),
        rusqlite::types::ValueRef::Real(f) => format!("{f}"),
        rusqlite::types::ValueRef::Text(s) => String::from_utf8_lossy(s).into_owned(),
        rusqlite::types::ValueRef::Blob(b) => {
            let mut out = String::from("X'");
            for byte in b {
                use std::fmt::Write as _;
                let _ = write!(out, "{byte:02x}");
            }
            out.push('\'');
            out
        }
    }
}

async fn frank_matrix(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    frank_rows(conn, sql)
        .await
        .into_iter()
        .map(|row| row.values().iter().map(format_frank_value).collect())
        .collect()
}

fn stock_matrix(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("rusqlite prepare failed on `{sql}`: {e:?}"));
    let col_count = stmt.column_count();
    stmt.query_map([], |row| {
        let mut vals = Vec::with_capacity(col_count);
        for idx in 0..col_count {
            vals.push(format_stock_value(row.get_ref(idx)?));
        }
        Ok(vals)
    })
    .unwrap_or_else(|e| panic!("rusqlite query failed on `{sql}`: {e:?}"))
    .map(Result::unwrap)
    .collect()
}

/// bd-u2mfd: eponymous `json_each` and `json_tree` with hidden-column equality
/// constraints, bare scan, correlated forms, shadowing, and negative cases,
/// verified against live bundled SQLite 3.54.1 on both `:memory:` and
/// file-backed databases.
#[test]
fn bd_u2mfd_eponymous_json_tvfs_match_stock_memory_and_file() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("u2mfd_frank.db");
        let stock_path = dir.path().join("u2mfd_stock.db");
        let modes = [
            (":memory:".to_owned(), None),
            (
                frank_path.to_string_lossy().into_owned(),
                Some(stock_path.to_string_lossy().into_owned()),
            ),
        ];

        for (frank_target, stock_target) in modes {
            let f = Connection::open(&frank_target).await.unwrap();
            let r = match stock_target.as_deref() {
                Some(path) => rusqlite::Connection::open(path).unwrap(),
                None => rusqlite::Connection::open_in_memory().unwrap(),
            };

            for setup in [
                "CREATE TABLE docs(id INTEGER PRIMARY KEY, d TEXT)",
                "INSERT INTO docs VALUES (1, '[10,20]'), (2, '{\"a\":3}'), (3, NULL)",
            ] {
                f.execute(setup).await.unwrap();
                r.execute(setup, []).unwrap();
            }

            let queries = [
                // Core bd-u2mfd repros
                "SELECT key, value FROM json_each WHERE json = '[10,20]'",
                "SELECT value FROM json_each WHERE json = '{\"a\":{\"b\":1}}' AND root = '$.a'",
                "SELECT count(*) FROM json_tree WHERE json = '[1,[2,3]]'",
                "SELECT value FROM json_each",
                "SELECT j.value FROM (SELECT '[1,2]' AS d) t, json_each AS j WHERE j.json = t.d",
                // Reversed join order, outer correlation, LEFT JOIN ON, positional + hidden
                "SELECT j.value FROM json_each AS j, (SELECT '[1,2]' AS d) t WHERE j.json = t.d",
                "SELECT id, (SELECT count(*) FROM json_each WHERE json = docs.d) FROM docs ORDER BY id",
                "SELECT docs.id, j.key, j.value FROM docs LEFT JOIN json_each AS j ON j.json = docs.d ORDER BY docs.id, j.key",
                "SELECT value FROM json_each('{\"a\":{\"b\":7}}') WHERE root = '$.a'",
                "SELECT value FROM json_each WHERE root = '$.a'",
                "SELECT value FROM main.json_each WHERE json = '[5]'",
                "SELECT value FROM temp.json_each WHERE json = '[6]'",
                "SELECT value FROM json_tree WHERE json = '{\"x\":[1,2]}' AND root = '$.x' ORDER BY id",
                // Duplicate equalities: last binds, earlier stays residual
                "SELECT value FROM json_each WHERE json = '[1]' AND json = '[2]'",
                "SELECT value FROM json_each WHERE json = '[1]' AND json = '[1]'",
                "SELECT value FROM json_each WHERE json = (SELECT '{bad') AND json = (SELECT '[1]')",
                // Negatives: non-equality and OR-ed constraints must NOT bind
                "SELECT value FROM json_each WHERE json > '[1]'",
                "SELECT value FROM json_each WHERE json != '[1]'",
                "SELECT value FROM json_each WHERE json IS '[1]'",
                "SELECT value FROM json_each WHERE json = '[1]' OR 1 = 1",
                "SELECT value FROM json_each WHERE json = '[1]' OR value = 1",
                // Negatives: consumed term MUST be omitted so coercion/jsonb does not reject rows
                "SELECT value FROM json_each WHERE json = jsonb('[10,20]')",
                "SELECT value, typeof(json) FROM json_each WHERE json = 1",
                "SELECT value, typeof(json) FROM json_each WHERE json = CAST('[1]' AS BLOB)",
                // Positional arg already binds slot 0; WHERE json = '[1]' stays residual and rejects jsonb blob
                "SELECT value FROM json_each(jsonb('[1]')) WHERE json = '[1]'",
                // CTE shadowing rule (bd-xl98m)
                "WITH json_each(value) AS (SELECT 77) SELECT value FROM json_each",
                "WITH json_tree(value) AS (SELECT 88) SELECT value FROM json_tree",
            ];

            for sql in queries {
                let stock = stock_matrix(&r, sql);
                let frank = frank_matrix(&f, sql).await;
                assert_eq!(frank, stock, "bd-u2mfd ({frank_target}): {sql}");
            }

            // View shadowing rule.
            f.execute("CREATE VIEW json_tree AS SELECT 123 AS value")
                .await
                .unwrap();
            r.execute("CREATE VIEW json_tree AS SELECT 123 AS value", [])
                .unwrap();
            let view_sql = "SELECT value FROM json_tree";
            assert_eq!(
                frank_matrix(&f, view_sql).await,
                stock_matrix(&r, view_sql),
                "bd-u2mfd view shadow ({frank_target})"
            );
            // Qualified temp.json_tree still resolves eponymously when main has a view.
            let qual_sql = "SELECT count(*) FROM temp.json_tree WHERE json = '[1,2]'";
            assert_eq!(
                frank_matrix(&f, qual_sql).await,
                stock_matrix(&r, qual_sql),
                "bd-u2mfd temp bypasses main view ({frank_target})"
            );

            // Real table shadowing rule (temp shadows bare, main stays eponymous).
            f.execute("CREATE TEMP TABLE json_each(value INT)")
                .await
                .unwrap();
            f.execute("INSERT INTO temp.json_each VALUES (99)")
                .await
                .unwrap();
            r.execute("CREATE TEMP TABLE json_each(value INT)", [])
                .unwrap();
            r.execute("INSERT INTO temp.json_each VALUES (99)", [])
                .unwrap();
            for sql in [
                "SELECT value FROM json_each",
                "SELECT value FROM temp.json_each",
                "SELECT value FROM main.json_each WHERE json = '[42]'",
            ] {
                assert_eq!(
                    frank_matrix(&f, sql).await,
                    stock_matrix(&r, sql),
                    "bd-u2mfd temp table shadow ({frank_target}): {sql}"
                );
            }
        }
    });
}

fn run_system_sqlite3(db_arg: &str, sql: &str) -> std::process::Output {
    std::process::Command::new("sqlite3")
        .arg("-batch")
        .arg("-noheader")
        .arg(db_arg)
        .arg(sql)
        .output()
        .expect("system sqlite3 shell must be available for generate_series oracle")
}

/// bd-u2mfd: eponymous `generate_series` with hidden-column equality
/// constraints (`start`, `stop`, `step`), correlated forms, shadowing, and
/// missing-start error parity against the system `sqlite3` shell (whose
/// built-in series extension is compiled in) on both `:memory:` and
/// file-backed databases.
#[test]
fn bd_u2mfd_eponymous_generate_series_matches_system_sqlite3() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("u2mfd_series_frank.db");
        let stock_path = dir.path().join("u2mfd_series_stock.db");
        let modes = [
            (":memory:".to_owned(), ":memory:".to_owned()),
            (
                frank_path.to_string_lossy().into_owned(),
                stock_path.to_string_lossy().into_owned(),
            ),
        ];

        for (frank_target, stock_target) in modes {
            let f = Connection::open(&frank_target).await.unwrap();

            let queries = [
                "SELECT value FROM generate_series WHERE start = 2 AND stop = 6 AND step = 2",
                "SELECT value FROM generate_series WHERE start = 2 AND step = 2 LIMIT 3",
                "SELECT value FROM generate_series(1) WHERE stop = 3",
                "SELECT value, typeof(start), start FROM generate_series WHERE start = '2' AND stop = '6' AND step = '2'",
                "SELECT value, step FROM generate_series WHERE start = 2 AND stop = 4 AND step = 0",
                "SELECT g.value FROM (SELECT 1 AS a, 3 AS b) t, generate_series AS g WHERE g.start = t.a AND g.stop = t.b",
                "SELECT g.value FROM generate_series AS g, (SELECT 1 AS a, 3 AS b) t WHERE g.start = t.a AND g.stop = t.b",
                "SELECT value FROM generate_series WHERE start = NULL AND stop = 6",
                "WITH generate_series(value) AS (SELECT 77) SELECT value FROM generate_series",
                // bd-xlwk3: hidden start/stop/step have NUMERIC affinity; visible value has declared BLOB affinity.
                "SELECT start = '2', stop = '4', step = '1', value = '2' FROM generate_series(2, 4, 1)",
                "SELECT value = CAST('2' AS TEXT), start = CAST('2' AS TEXT) FROM generate_series(2, 2, 1)",
            ];

            for sql in queries {
                let stock_out = run_system_sqlite3(&stock_target, sql);
                assert!(
                    stock_out.status.success(),
                    "system sqlite3 failed on `{sql}`: {}",
                    String::from_utf8_lossy(&stock_out.stderr)
                );
                let stock_lines: Vec<String> = String::from_utf8(stock_out.stdout)
                    .unwrap()
                    .lines()
                    .map(str::to_owned)
                    .collect();
                let frank_lines: Vec<String> = frank_matrix(&f, sql)
                    .await
                    .into_iter()
                    .map(|row| row.join("|"))
                    .collect();
                assert_eq!(
                    frank_lines, stock_lines,
                    "bd-u2mfd generate_series ({frank_target}): {sql}"
                );
            }

            // Missing / non-equality start must fail like system sqlite3.
            for err_sql in [
                "SELECT value FROM generate_series",
                "SELECT value FROM generate_series WHERE stop = 6",
                "SELECT value FROM generate_series WHERE start > 2 AND stop = 6",
            ] {
                let stock_out = run_system_sqlite3(&stock_target, err_sql);
                assert!(
                    !stock_out.status.success(),
                    "system sqlite3 must reject `{err_sql}`"
                );
                let frank_res = f.query(err_sql).await;
                assert!(
                    frank_res.is_err(),
                    "bd-u2mfd ({frank_target}) must reject `{err_sql}`, got: {frank_res:?}"
                );
            }

            // Real table shadowing generate_series.
            f.execute("CREATE TABLE generate_series(value INT)")
                .await
                .unwrap();
            f.execute("INSERT INTO generate_series VALUES (555)")
                .await
                .unwrap();
            assert_eq!(
                frank_matrix(&f, "SELECT value FROM generate_series").await,
                vec![vec!["555".to_owned()]],
                "bd-u2mfd real table shadows generate_series ({frank_target})"
            );
        }
    });
}
