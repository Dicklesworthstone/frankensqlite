#![recursion_limit = "512"]

//! bd-bzd19 tail — differential/behavioral conformance for two review findings:
//!
//! * **L7**: `PRAGMA optimize` (and its masked forms) on a *read-only*
//!   connection is a silent no-op in stock SQLite — it can neither create nor
//!   update `sqlite_stat1`. FrankenSQLite previously took a write transaction to
//!   count rows and errored `ReadOnly`/`Busy`.
//! * **L11**: the bare pragma table-valued-function rewrite
//!   (`SELECT ... FROM pragma_database_list`) previously only visited the first
//!   SELECT core's FROM clause, so a compound (UNION/…) arm or a FROM-subquery
//!   raised "no such table". It also must respect a real relation of the same
//!   name (TEMP table / CTE) that shadows the eponymous pragma.
//! * **bd-wlmrf**: the value pragmas' tables (`pragma_user_version`,
//!   `pragma_page_count('main')`, ...) with stock's columns, hidden columns
//!   and positional arguments, and `PRAGMA optimize` reading its mask from
//!   text the way stock's `sqlite3Atoi` does.
//!
//! Cross-checked against stock SQLite (rusqlite, bundled 3.4x) and sqlite3
//! 3.46.1.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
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
fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}
async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e:?}>")]],
    }
}
fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}
async fn agree(setup: &[&str], query: &str, msg: &str) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in setup {
        let _ = f.execute(s).await;
        let _ = r.execute_batch(s);
    }
    let fr = fq(&f, query).await;
    let rr = rq(&r, query);
    assert_eq!(fr, rr, "{msg}\n  frank={fr:?}\n  stock={rr:?}");
}

#[test]
fn dysy4_bare_pragma_tvf_in_expressions() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "SELECT (SELECT count(*) FROM pragma_database_list WHERE name='main')",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM pragma_database_list WHERE name='main')",
            "SELECT CASE WHEN 1 IN (SELECT seq+1 FROM pragma_database_list WHERE name='main') THEN (SELECT count(*) FROM pragma_database_list WHERE name='main') ELSE 0 END",
            "SELECT coalesce((SELECT count(*) FROM pragma_database_list WHERE name='main'), 0)",
            "SELECT 1 ORDER BY (SELECT count(*) FROM pragma_database_list) LIMIT (SELECT count(*) FROM pragma_database_list WHERE name='main')",
            "VALUES ((SELECT count(*) FROM pragma_database_list WHERE name='main'))",
            "SELECT 1 FROM (SELECT 1 AS x) a JOIN (SELECT 1 AS y) b ON a.x=b.y AND EXISTS (SELECT 1 FROM pragma_database_list)",
        ] {
            let stock: i64 = r.query_row(sql, [], |row| row.get(0)).unwrap();
            assert_eq!(stock, 1, "stock control: {sql}");
            let actual = f.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(actual.len(), 1, "{sql}");
            assert_eq!(actual[0].values(), &[SqliteValue::Integer(stock)], "{sql}");
        }
    });
}

#[test]
fn dysy4_bare_pragma_expression_respects_cte_and_table_shadowing() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        for sql in [
            "CREATE TEMP TABLE pragma_database_list(v)",
            "INSERT INTO pragma_database_list VALUES(2),(3)",
        ] {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }
        for (sql, expected) in [
            ("SELECT (SELECT sum(v) FROM pragma_database_list)", 5),
            ("SELECT (WITH pragma_database_list(v) AS (VALUES(7)) SELECT v FROM pragma_database_list)", 7),
            ("WITH pragma_database_list(v) AS (VALUES(9)) SELECT (SELECT v FROM pragma_database_list)", 9),
        ] {
            let stock: i64 = r.query_row(sql, [], |row| row.get(0)).unwrap();
            assert_eq!(stock, expected, "stock control: {sql}");
            let actual = f.query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(actual.len(), 1, "{sql}");
            assert_eq!(actual[0].values(), &[SqliteValue::Integer(stock)], "{sql}");
        }
    });
}

// ---------------------------------------------------------------------------
// L11: bare pragma-TVF must resolve in compound arms and FROM-subqueries, and
// must yield to a same-named TEMP table / CTE that shadows the pragma.
// ---------------------------------------------------------------------------

#[test]
fn bare_pragma_tvf_in_compound_union_arm() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT 1 UNION SELECT seq FROM pragma_database_list ORDER BY 1",
            "L11: bare pragma_database_list in a UNION arm",
        )
        .await;
    });
}

#[test]
fn bare_pragma_tvf_in_from_subquery() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT x FROM (SELECT seq AS x FROM pragma_database_list)",
            "L11: bare pragma_database_list inside a FROM-subquery",
        )
        .await;
    });
}

#[test]
fn bare_pragma_tvf_in_compound_arm_from_subquery() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT 9 UNION SELECT x FROM (SELECT seq AS x FROM pragma_database_list) ORDER BY 1",
            "L11: bare pragma_database_list in a subquery inside a compound arm",
        )
        .await;
    });
}

#[test]
fn bare_pragma_tvf_call_form_still_works() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT 1 UNION SELECT seq FROM pragma_database_list() ORDER BY 1",
            "L11 control: the parenthesized call form works in a compound arm",
        )
        .await;
    });
}

#[test]
fn temp_table_shadows_bare_pragma_tvf() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[
                "CREATE TEMP TABLE pragma_database_list(x)",
                "INSERT INTO pragma_database_list VALUES (42)",
            ],
            "SELECT x FROM pragma_database_list",
            "L11: a TEMP table named pragma_database_list shadows the pragma-TVF",
        )
        .await;
    });
}

#[test]
fn cte_shadows_bare_pragma_tvf() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "WITH pragma_database_list(x) AS (SELECT 77) SELECT x FROM pragma_database_list",
            "L11: a CTE named pragma_database_list shadows the pragma-TVF",
        )
        .await;
    });
}

#[test]
fn nested_cte_shadows_bare_pragma_tvf_in_subquery() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "SELECT y FROM (WITH pragma_database_list(y) AS (SELECT 5) \
                            SELECT y FROM pragma_database_list)",
            "L11: a CTE local to a FROM-subquery shadows the pragma-TVF there",
        )
        .await;
    });
}

// ---------------------------------------------------------------------------
// bd-7p5z3(a): the bare pragma-TVF rewrite must also reach CTE *definition*
// bodies, not just the main/compound/subquery FROM positions.
// ---------------------------------------------------------------------------

#[test]
fn bare_pragma_tvf_in_cte_body() {
    asupersync::test_utils::run_test(|| async {
        agree(
            &[],
            "WITH w AS (SELECT name FROM pragma_database_list) SELECT name FROM w",
            "bd-7p5z3(a): bare pragma_database_list inside a CTE definition body",
        )
        .await;
    });
}

#[test]
fn bare_pragma_tvf_in_cte_body_sibling_shadow() {
    asupersync::test_utils::run_test(|| async {
        // The sibling CTE named pragma_database_list shadows the pragma-TVF for
        // the bare reference inside w's body, exactly as in stock.
        agree(
            &[],
            "WITH pragma_database_list(x) AS (SELECT 7), \
                  w AS (SELECT x FROM pragma_database_list) \
             SELECT x FROM w",
            "bd-7p5z3(a): a sibling CTE shadows the pragma-TVF inside another CTE body",
        )
        .await;
    });
}

// ---------------------------------------------------------------------------
// L7: PRAGMA optimize on a read-only connection is a silent no-op.
// ---------------------------------------------------------------------------

#[test]
fn pragma_optimize_on_read_only_connection_is_noop() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let src = dir.path().join("t.db").to_string_lossy().into_owned();

        // Populate a read-write database, then close it.
        {
            let rw = Connection::open(&src).await.expect("create source");
            rw.execute("CREATE TABLE t(a); CREATE TABLE u(b);")
                .await
                .expect("create tables");
            rw.execute("INSERT INTO t VALUES (1),(2),(3); INSERT INTO u VALUES (9);")
                .await
                .expect("insert");
            rw.close().await.expect("close source");
        }

        // Reopen read-only (open_schema_only opens a read-only pager). Every
        // PRAGMA optimize form must return Ok with no rows — never ReadOnly/Busy.
        let ro = Connection::open_schema_only(&src)
            .await
            .expect("open read-only source");
        for sql in [
            "PRAGMA optimize",
            "PRAGMA optimize(0x02)",
            "PRAGMA optimize(0x10)",
            "PRAGMA optimize(0x12)",
        ] {
            let rows = ro.query(sql).await.unwrap_or_else(|e| {
                panic!("`{sql}` must be a no-op on a read-only conn, got {e:?}")
            });
            assert!(
                rows.is_empty(),
                "`{sql}` returns no rows outside debug mode, got {rows:?}"
            );
        }
        ro.close().await.expect("close read-only");

        // Cross-engine: stock SQLite also treats these as no-ops on a read-only
        // connection (exit 0, no error).
        let stock =
            rusqlite::Connection::open_with_flags(&src, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                .expect("stock read-only open");
        for sql in ["PRAGMA optimize", "PRAGMA optimize(0x02)"] {
            stock
                .execute_batch(sql)
                .unwrap_or_else(|e| panic!("stock `{sql}` must be a read-only no-op, got {e}"));
        }
    });
}

// ---------------------------------------------------------------------------
// bd-wlmrf: the value pragmas' `pragma_<name>` tables, their positional
// arguments, and the text PRAGMA optimize reads its mask from.
// ---------------------------------------------------------------------------

/// Every value pragma bd-wlmrf serves as a table.
const WLMRF_VALUE_PRAGMAS: &[&str] = &[
    "application_id",
    "auto_vacuum",
    "automatic_index",
    "busy_timeout",
    "cache_size",
    "cache_spill",
    "cell_size_check",
    "checkpoint_fullfsync",
    "data_version",
    "default_cache_size",
    "defer_foreign_keys",
    "encoding",
    "foreign_keys",
    "freelist_count",
    "hard_heap_limit",
    "ignore_check_constraints",
    "integrity_check",
    "journal_mode",
    "journal_size_limit",
    "locking_mode",
    "optimize",
    "page_count",
    "page_size",
    "query_only",
    "quick_check",
    "read_uncommitted",
    "recursive_triggers",
    "reverse_unordered_selects",
    "schema_version",
    "secure_delete",
    "soft_heap_limit",
    "synchronous",
    "temp_store",
    "threads",
    "trusted_schema",
    "user_version",
    "writable_schema",
];

/// A table that `PRAGMA optimize` would analyze, then settings to read back.
const WLMRF_SETUP: &[&str] = &[
    "CREATE TABLE t(a)",
    "CREATE INDEX ti ON t(a)",
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 300) \
     INSERT INTO t SELECT x FROM c",
    "PRAGMA user_version = 7",
    "PRAGMA application_id = 42",
    "PRAGMA foreign_keys = 1",
    "PRAGMA recursive_triggers = 1",
];

/// A frank and a stock in-memory connection, both through `setup`. Unlike
/// `agree`, a setup statement that fails on either side fails the test.
async fn wlmrf_pair(setup: &[&str]) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for sql in setup {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("frank setup `{sql}`: {e:?}"));
        r.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock setup `{sql}`: {e}"));
    }
    (f, r)
}

/// Stock's error for `sql` from preparing it or stepping through every row.
fn wlmrf_stock_error(r: &rusqlite::Connection, sql: &str) -> Option<String> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return Some(e.to_string()),
    };
    let mut rows = match st.query([]) {
        Ok(rows) => rows,
        Err(e) => return Some(e.to_string()),
    };
    loop {
        match rows.next() {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(e) => return Some(e.to_string()),
        }
    }
}

#[test]
fn wlmrf_value_pragma_tables_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(WLMRF_SETUP).await;
        for sql in [
            "SELECT * FROM pragma_user_version",
            "SELECT user_version FROM pragma_user_version()",
            "SELECT * FROM pragma_application_id",
            "SELECT u.user_version + a.application_id \
             FROM pragma_user_version AS u, pragma_application_id AS a",
            "SELECT * FROM pragma_foreign_keys",
            "SELECT * FROM pragma_recursive_triggers",
            "SELECT * FROM pragma_encoding",
            "SELECT * FROM pragma_page_size",
            "SELECT * FROM pragma_automatic_index",
            "SELECT * FROM pragma_temp_store",
            "SELECT * FROM pragma_query_only",
            "SELECT * FROM pragma_integrity_check",
            "SELECT integrity_check, arg, schema FROM pragma_integrity_check('t', 'main')",
            "SELECT quick_check, quote(arg), quote(schema) FROM pragma_quick_check",
            // Positional arguments fill the hidden columns in order, so the
            // first argument of a function whose only hidden column is
            // `schema` names the schema.
            "SELECT schema FROM pragma_page_count('main')",
            "SELECT (SELECT * FROM pragma_page_count('main')) = (SELECT * FROM pragma_page_count)",
            "SELECT schema FROM pragma_journal_mode('main')",
            "SELECT (SELECT journal_mode FROM pragma_journal_mode('main')) \
             = (SELECT * FROM pragma_journal_mode)",
            // A `schema = ...` constraint becomes that same argument.
            "SELECT schema FROM pragma_page_count WHERE schema = 'main'",
            "SELECT schema FROM pragma_cache_size AS c WHERE c.schema = 'main'",
        ] {
            let stock = rq(&r, sql);
            assert!(!stock.is_empty(), "stock control returns a row: {sql}");
            let frank = fq(&f, sql).await;
            assert_eq!(frank, stock, "bd-wlmrf: {sql}");
        }
        // pragma_journal_mode('main') read the mode; it did not set it.
        assert_eq!(
            fq(&f, "PRAGMA journal_mode").await,
            rq(&r, "PRAGMA journal_mode"),
            "bd-wlmrf: pragma_journal_mode('main') must not change the journal mode"
        );
    });
}

/// pragmaVtabBestIndex takes the last equality on each hidden column as the
/// argument and omits it, so that term no longer filters. Every other
/// equality still filters the column's value. When the function declares
/// `arg` and only `schema` is constrained, it takes no argument at all. Each
/// query pins stock's row count, so an empty answer cannot pass vacuously.
/// The negative cases: `schema = 'main'` alone on pragma_integrity_check is
/// a filter that rejects every row (count 0), and the COLLATE pair returns
/// rows in one order and none in the other.
#[test]
fn wlmrf_pragma_constraints_bind_like_best_index() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(&[
            "CREATE TABLE t(a INTEGER, b TEXT)",
            "CREATE TABLE \"5\"(z)",
            "CREATE TABLE names(n TEXT)",
            "INSERT INTO names VALUES ('t'), ('zz')",
        ])
        .await;
        for (sql, stock_rows) in [
            // The omitted `schema = NULL` no longer rejects the row, and the
            // schema-only function reports `schema` as NULL.
            (
                "SELECT count(*), quote(max(schema)) FROM pragma_page_count WHERE schema = NULL",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_page_count WHERE schema = 'main' AND schema = 'temp'",
                1,
            ),
            // `arg = 5` reads table "5" and is not evaluated again.
            (
                "SELECT name, quote(arg) FROM pragma_table_info WHERE arg = 5",
                1,
            ),
            // The last equality is the argument; the first still filters.
            (
                "SELECT name FROM pragma_table_info \
                 WHERE arg = 'T' COLLATE NOCASE AND arg = 't' ORDER BY name",
                2,
            ),
            (
                "SELECT name FROM pragma_table_info WHERE arg = 't' AND arg = 'T' COLLATE NOCASE",
                0,
            ),
            (
                "SELECT name FROM pragma_table_info \
                 WHERE arg = 't' AND schema = 'main' AND name > 'a'",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_integrity_check WHERE schema = 'main'",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_quick_check WHERE schema = 'main'",
                1,
            ),
            (
                "SELECT quote(arg), quote(schema), integrity_check FROM pragma_integrity_check \
                 WHERE arg = 't' AND schema = 'main'",
                1,
            ),
            (
                "SELECT quote(arg), quote(schema), integrity_check \
                 FROM pragma_integrity_check(NULL, 'main')",
                1,
            ),
            (
                "SELECT quote(schema), cache_size FROM pragma_cache_size('main')",
                1,
            ),
            (
                "SELECT quote(schema) FROM pragma_journal_mode WHERE schema = 'main'",
                1,
            ),
            // ON equalities, including a LEFT JOIN whose ON becomes true.
            (
                "SELECT x.s, quote(p.schema), p.page_count > 0 \
                 FROM (SELECT 'main' AS s) x JOIN pragma_page_count p ON p.schema = x.s",
                1,
            ),
            (
                "SELECT x.s, quote(p.schema), p.page_count > 0 \
                 FROM (SELECT 'main' AS s) x LEFT JOIN pragma_page_count p ON p.schema = x.s",
                1,
            ),
            (
                "SELECT x.name, ti.name FROM (SELECT 't' AS name UNION ALL SELECT 'zz') x \
                 LEFT JOIN pragma_table_info ti ON ti.arg = x.name ORDER BY 1, 2",
                3,
            ),
            // An argument bound to another source's column is read per row
            // once the equality is gone, whichever side comes first.
            (
                "SELECT ti.name FROM pragma_table_info AS ti \
                 JOIN (SELECT 't' AS name) x ON ti.arg = x.name ORDER BY 1",
                2,
            ),
            (
                "SELECT ti.name FROM pragma_table_info AS ti, names \
                 WHERE ti.arg = names.n ORDER BY 1",
                2,
            ),
            (
                "SELECT names.n, ti.name FROM names, pragma_table_info AS ti \
                 WHERE ti.arg = names.n ORDER BY 1, 2",
                2,
            ),
            (
                "SELECT names.n, ti.name FROM names \
                 JOIN pragma_table_info AS ti ON ti.arg = names.n ORDER BY 1, 2",
                2,
            ),
            (
                "SELECT names.n, ti.name FROM names \
                 LEFT JOIN pragma_table_info AS ti ON ti.arg = names.n ORDER BY 1, 2",
                3,
            ),
            (
                "SELECT count(*) FROM pragma_table_info AS ti \
                 JOIN names ON ti.arg = names.n AND names.n = 't'",
                1,
            ),
        ] {
            let stock = rq(&r, sql);
            assert_eq!(stock.len(), stock_rows, "stock control row count: {sql}");
            let frank = fq(&f, sql).await;
            assert_eq!(frank, stock, "bd-wlmrf: {sql}");
        }
        for (sql, stock_count) in [
            (
                "SELECT count(*) FROM pragma_integrity_check WHERE schema = 'main'",
                "0",
            ),
            (
                "SELECT count(*) FROM pragma_table_info AS ti \
                 JOIN names ON ti.arg = names.n AND names.n = 't'",
                "2",
            ),
        ] {
            assert_eq!(
                rq(&r, sql),
                vec![vec![stock_count.to_owned()]],
                "stock control: {sql}"
            );
        }
    });
}

#[test]
fn wlmrf_value_pragma_table_layouts_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(&[]).await;
        for pragma in WLMRF_VALUE_PRAGMAS {
            let star = format!("SELECT * FROM pragma_{pragma}");
            let stock_names: Vec<String> = r
                .prepare(&star)
                .unwrap_or_else(|e| panic!("stock serves pragma_{pragma}: {e}"))
                .column_names()
                .map(str::to_owned)
                .collect();
            let frank_names = f
                .prepare(&star)
                .await
                .unwrap_or_else(|e| panic!("frank serves pragma_{pragma}: {e:?}"))
                .column_names();
            assert_eq!(
                frank_names, stock_names,
                "bd-wlmrf: visible columns of pragma_{pragma}"
            );
            for hidden in ["arg", "schema"] {
                let sql = format!("SELECT {hidden} FROM pragma_{pragma} WHERE 0");
                let stock_has = wlmrf_stock_error(&r, &sql).is_none();
                let frank_has = f.query(&sql).await.is_ok();
                assert_eq!(
                    frank_has, stock_has,
                    "bd-wlmrf: pragma_{pragma} declares hidden `{hidden}` in stock: {stock_has}"
                );
            }
        }
    });
}

#[test]
fn wlmrf_pragma_table_errors_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(&WLMRF_SETUP[..1]).await;
        for (sql, expected) in [
            // Stock registers no table for a pragma without a result.
            (
                "SELECT * FROM pragma_shrink_memory",
                "no such table: pragma_shrink_memory",
            ),
            (
                "SELECT * FROM pragma_wal_checkpoint",
                "no such table: pragma_wal_checkpoint",
            ),
            // One argument per hidden column.
            (
                "SELECT * FROM pragma_user_version(5)",
                "too many arguments on pragma_user_version() - max 0",
            ),
            (
                "SELECT * FROM pragma_page_count('main', 'x')",
                "too many arguments on pragma_page_count() - max 1",
            ),
            (
                "SELECT * FROM pragma_optimize(1, 2)",
                "too many arguments on pragma_optimize() - max 1",
            ),
            (
                "SELECT * FROM pragma_integrity_check('t', 'main', 3)",
                "too many arguments on pragma_integrity_check() - max 2",
            ),
            // pragma_page_count's one argument names the schema, and so does
            // a `schema = ...` constraint.
            ("SELECT * FROM pragma_page_count('nosuch')", "unknown database"),
            (
                "SELECT count(*) FROM pragma_page_count WHERE schema = 'nosuch'",
                "unknown database",
            ),
        ] {
            let stock = wlmrf_stock_error(&r, sql)
                .unwrap_or_else(|| panic!("stock control: `{sql}` fails"));
            assert!(stock.contains(expected), "stock control: `{sql}` -> {stock}");
            let frank = f
                .query(sql)
                .await
                .err()
                .map(|e| e.to_string())
                .unwrap_or_else(|| panic!("bd-wlmrf: frank `{sql}` must fail like stock: {stock}"));
            assert!(
                frank.contains(expected),
                "bd-wlmrf: `{sql}`\n  frank={frank}\n  stock={stock}"
            );
        }
    });
}

#[test]
fn wlmrf_optimize_reads_its_mask_as_stock_text() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(&WLMRF_SETUP[..3]).await;
        // Each mask has the debug bit (0x01) or lacks the analyze bit
        // (0x02), so nothing is analyzed and every row stays comparable.
        // Stock reads `(u32)sqlite3Atoi(text)`: a quoted mask, trailing text
        // and a sign work; a name, and a value outside i32 or past 8 hex
        // digits, read as 0.
        let mut listed = 0_usize;
        for sql in [
            "PRAGMA optimize(0x10003)",
            "PRAGMA optimize('0x10003')",
            "PRAGMA optimize = '0x10003'",
            "PRAGMA optimize('65539abc')",
            "PRAGMA optimize(-1)",
            "PRAGMA optimize(4294967299)",
            "PRAGMA optimize(abc)",
            "PRAGMA optimize(1.5)",
            "PRAGMA optimize('0x7fffffff')",
            "PRAGMA optimize('0x80010003')",
            "PRAGMA optimize('0x000010003')",
            "PRAGMA optimize('0x100010003')",
            "PRAGMA optimize('2147483647')",
            "PRAGMA optimize('2147483648')",
            "PRAGMA optimize('-2147483645')",
            "PRAGMA optimize('-2147483649')",
            "PRAGMA optimize('-0x10003')",
            "PRAGMA optimize('+65539')",
            "PRAGMA optimize(' 65539')",
            "PRAGMA optimize('00000000065539')",
            "PRAGMA optimize('0x')",
            "SELECT * FROM pragma_optimize('0x10003')",
            "SELECT optimize, arg FROM pragma_optimize(65539)",
            "SELECT * FROM pragma_optimize(0)",
        ] {
            let stock = rq(&r, sql);
            let frank = fq(&f, sql).await;
            assert_eq!(frank, stock, "bd-wlmrf: {sql}");
            listed += usize::from(!stock.is_empty());
        }
        assert_eq!(listed, 13, "stock control: the masks that list `t`");
    });
}

/// bd-mddtj: `A JOIN pragma_<schema-only> USING (schema)` (and other TVFs whose
/// hidden column is bound from `USING`) omits the consumed `USING` equality in
/// join execution while keeping `USING` visible to name resolution (so
/// unqualified `schema` stays unambiguous and resolves to the left side).
#[test]
fn mddtj_join_tvf_using_omits_consumed_hidden_equality() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = wlmrf_pair(&["CREATE TABLE t(a INTEGER, b TEXT)"]).await;

        for (sql, expected_rows) in [
            // Four core bd-mddtj repros.
            (
                "SELECT count(*) FROM pragma_table_list tl JOIN pragma_page_count p USING (schema)",
                1,
            ),
            (
                "SELECT tl.name, quote(p.schema), schema \
                 FROM pragma_table_list tl JOIN pragma_page_count p USING (schema) \
                 WHERE tl.name = 't'",
                1,
            ),
            (
                "SELECT count(*) FROM (SELECT 'main' AS schema) x \
                 JOIN pragma_page_count USING (schema)",
                1,
            ),
            (
                "SELECT count(*), quote(p.schema) FROM (SELECT 'main' AS schema) x \
                 LEFT JOIN pragma_page_count p USING (schema)",
                1,
            ),
            // Negative control: when an explicit positional arg already binds `schema`,
            // USING (schema) is NOT consumed and must still reject NULL.
            (
                "SELECT count(*) FROM pragma_table_list tl \
                 JOIN pragma_page_count('main') p USING (schema)",
                1,
            ),
            // Consumed USING omits the equality even for NULL (which passes NULL to pragma).
            (
                "SELECT count(*) FROM (SELECT NULL AS schema) x \
                 JOIN pragma_page_count p USING (schema)",
                1,
            ),
            // CTE donor + other schema-only value pragmas.
            (
                "WITH s(schema) AS (SELECT 'main') \
                 SELECT count(*) FROM s JOIN pragma_page_count p USING (schema)",
                1,
            ),
            (
                "SELECT count(*), quote(p.schema) FROM (SELECT 'main' AS schema) x \
                 JOIN pragma_cache_size p USING (schema)",
                1,
            ),
            (
                "SELECT count(*), quote(p.schema) FROM (SELECT 'main' AS schema) x \
                 JOIN pragma_journal_mode p USING (schema)",
                1,
            ),
            // Multi-column USING on pragma_table_info and json_each, plus coerced integer json.
            (
                "SELECT name, quote(ti.arg), quote(ti.schema) \
                 FROM (SELECT 't' AS arg, 'main' AS schema) x \
                 JOIN pragma_table_info ti USING (arg, schema) ORDER BY name",
                2,
            ),
            (
                "SELECT value, typeof(j.json), typeof(x.json) \
                 FROM (SELECT 1 AS json) x JOIN json_each j USING (json)",
                1,
            ),
            (
                "SELECT value, quote(j.json), quote(j.root) \
                 FROM (SELECT '{\"a\":{\"b\":9}}' AS json, '$.a' AS root) x \
                 JOIN json_each j USING (json, root)",
                1,
            ),
        ] {
            let stock = rq(&r, sql);
            assert_eq!(stock.len(), expected_rows, "stock control row count: {sql}");
            let frank = fq(&f, sql).await;
            assert_eq!(frank, stock, "bd-mddtj: {sql}");
        }

        // Pin exact stock values on the primary repros and the explicit-arg negative control.
        assert_eq!(
            fq(
                &f,
                "SELECT count(*) FROM pragma_table_list tl JOIN pragma_page_count p USING (schema)"
            )
            .await,
            rq(
                &r,
                "SELECT count(*) FROM pragma_table_list tl JOIN pragma_page_count p USING (schema)"
            )
        );
        assert_eq!(
            fq(
                &f,
                "SELECT tl.name, quote(p.schema), schema \
                 FROM pragma_table_list tl JOIN pragma_page_count p USING (schema) \
                 WHERE tl.name = 't'"
            )
            .await,
            vec![vec![
                "'t'".to_owned(),
                "'NULL'".to_owned(),
                "'main'".to_owned(),
            ]]
        );
        assert_eq!(
            fq(
                &f,
                "SELECT count(*) FROM pragma_table_list tl \
                 JOIN pragma_page_count('main') p USING (schema)"
            )
            .await,
            vec![vec!["0".to_owned()]]
        );
    });
}

/// bd-xlwk3: hidden table-valued-function columns (`arg`/`schema` on
/// `pragma_*`, `json`/`root` on `json_each`/`json_tree`, `start`/`stop`/`step`
/// on `generate_series`) inherit SQLite's NUMERIC affinity from their bare
/// `HIDDEN` declaration, while visible TVF columns keep declared BLOB affinity.
#[test]
fn xlwk3_hidden_tvf_columns_use_numeric_affinity() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();

        let setup = [
            "CREATE TABLE \"07\"(y)",
            "CREATE TABLE \"08\"(y)",
            "CREATE TABLE \"8\"(y)",
            "CREATE TABLE \"5\"(z)",
            "CREATE TABLE x(a)",
            "CREATE TABLE txt(s TEXT)",
            "INSERT INTO txt VALUES ('0'), ('1'), ('07'), ('7')",
            "CREATE TABLE num(n INT)",
            "INSERT INTO num VALUES (0), (1), (7)",
            "ATTACH ':memory:' AS \"07\"",
            "CREATE TABLE \"07\".z(a)",
        ];
        for sql in setup {
            f.execute(sql).await.unwrap();
            r.execute_batch(sql).unwrap();
        }

        for (sql, expected_rows) in [
            // Primary repros from bd-xlwk3.
            (
                "SELECT arg = 7, arg = '7', arg > 6, typeof(arg) FROM pragma_table_info('07')",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_table_info('07') WHERE arg = 7",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_table_info WHERE arg = 5 AND arg = '5'",
                1,
            ),
            // Reversed equality orders and IN / BETWEEN / float comparisons.
            (
                "SELECT count(*) FROM pragma_table_info WHERE arg = '5' AND arg = 5",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_table_info WHERE arg = 7 AND arg = '07'",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_table_info WHERE arg = '07' AND arg = 7",
                1,
            ),
            (
                "SELECT arg IN (7), arg BETWEEN 6 AND 8, arg = 7.0, arg = '7.0' \
                 FROM pragma_table_info('07')",
                1,
            ),
            // Non-numeric table-name control.
            (
                "SELECT arg = 'x', arg = 0 FROM pragma_table_info('x')",
                1,
            ),
            // Visible pragma columns keep declared BLOB affinity (no conversion against TEXT).
            (
                "SELECT cid = '0', cid = 0, name = 0 FROM pragma_table_info('07')",
                1,
            ),
            (
                "SELECT s, cid = s, name = s, arg = s \
                 FROM pragma_table_info('07') JOIN txt ORDER BY s",
                4,
            ),
            (
                "SELECT n, cid = n, name = n, arg = n \
                 FROM pragma_table_info('07') JOIN num ORDER BY n",
                3,
            ),
            (
                "SELECT count(*) FROM pragma_table_info('08') a \
                 JOIN pragma_table_info('8') b ON a.arg = b.arg",
                1,
            ),
            (
                "SELECT count(*) FROM pragma_table_info('07') a JOIN num ON a.arg = num.n",
                1,
            ),
            (
                "SELECT x = n FROM (SELECT arg AS x FROM pragma_table_info('07')) \
                 JOIN num WHERE n = 7",
                1,
            ),
            (
                "SELECT cid = CAST('0' AS TEXT), cid = CAST('0' AS INT), \
                        arg = CAST(7 AS TEXT), arg = CAST('7' AS BLOB) \
                 FROM pragma_table_info('07')",
                1,
            ),
            // Visible `schema` (pragma_table_list) vs hidden `schema` (pragma_table_info).
            (
                "SELECT schema = 7, schema = '7', schema = '07' \
                 FROM pragma_table_list WHERE name = 'z'",
                1,
            ),
            (
                "SELECT schema = 7, schema = '7', schema = '07' \
                 FROM pragma_table_info('z', '07')",
                1,
            ),
            // json_each / json_tree hidden `json`/`root` (NUMERIC) vs visible columns (BLOB).
            (
                "SELECT json = 1, json = '1', root = 1, typeof(json) FROM json_each('1')",
                1,
            ),
            (
                "SELECT json = 1, json = '1', root = 1, typeof(json) FROM json_tree('1')",
                1,
            ),
            (
                "SELECT s, json = s FROM json_each('7') JOIN txt WHERE s IN ('7', '07') ORDER BY s",
                2,
            ),
            (
                "SELECT key = CAST('0' AS TEXT), value = CAST('1' AS TEXT) FROM json_each('[1]')",
                1,
            ),
            (
                "SELECT value = s FROM json_each('[1]') JOIN txt WHERE s = '1'",
                1,
            ),
            (
                "SELECT value = n FROM json_each('[\"1\"]') JOIN num WHERE n = 1",
                1,
            ),
            // CTE, derived subquery, compound UNION, and IN/scalar subquery propagation.
            (
                "WITH c AS (SELECT arg FROM pragma_table_info('07')) \
                 SELECT arg = 7, arg = '7' FROM c",
                1,
            ),
            (
                "SELECT arg = 7, arg = '7' FROM (SELECT arg FROM pragma_table_info('07'))",
                1,
            ),
            (
                "WITH c AS (SELECT json FROM json_each('1')) \
                 SELECT json = 1, json = '1' FROM c",
                1,
            ),
            (
                "SELECT x = '0' FROM (SELECT cid AS x FROM pragma_table_info('07') \
                 UNION ALL SELECT n FROM num)",
                4,
            ),
            (
                "SELECT 7 IN (SELECT arg FROM pragma_table_info('07')), \
                        '7' IN (SELECT arg FROM pragma_table_info('07')), \
                        7 = (SELECT arg FROM pragma_table_info('07')), \
                        '0' IN (SELECT cid FROM pragma_table_info('07')), \
                        CAST('0' AS TEXT) IN (SELECT cid FROM pragma_table_info('07'))",
                1,
            ),
        ] {
            let stock = rq(&r, sql);
            assert_eq!(stock.len(), expected_rows, "stock control row count: {sql}");
            let frank = fq(&f, sql).await;
            assert_eq!(frank, stock, "bd-xlwk3: {sql}");
        }

        // Pin the exact stock results for the primary repros.
        assert_eq!(
            fq(
                &f,
                "SELECT arg = 7, arg = '7', arg > 6 FROM pragma_table_info('07')"
            )
            .await,
            vec![vec!["1".to_owned(), "1".to_owned(), "1".to_owned()]]
        );
        assert_eq!(
            fq(
                &f,
                "SELECT count(*) FROM pragma_table_info('07') WHERE arg = 7"
            )
            .await,
            vec![vec!["1".to_owned()]]
        );
        assert_eq!(
            fq(
                &f,
                "SELECT count(*) FROM pragma_table_info WHERE arg = 5 AND arg = '5'"
            )
            .await,
            vec![vec!["1".to_owned()]]
        );
    });
}
