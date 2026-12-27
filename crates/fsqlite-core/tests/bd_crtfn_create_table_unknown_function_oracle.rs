//! bd-crtfn: CREATE TABLE refuses a CHECK constraint or generated column
//! that calls a function no registry knows, as stock's `sqlite3EndTable`
//! does: "no such function: NAME" for an unknown name, and for REGEXP, which
//! stock registers only in its shell.
//!
//! Stock oracle: rusqlite's bundled SQLite. Each case runs on a fresh
//! database in both engines, through `execute` and through `prepare`. The
//! statement must give stock's result (its message for an error), and both
//! engines must then hold the same schema, so a refused CREATE leaves no
//! table behind.
//!
//! What must not change: a schema written while its function was registered
//! still opens and reads without it, in fsqlite as in stock, whichever
//! engine wrote it; ALTER TABLE ADD COLUMN still defers an unknown name, as
//! stock's schema reload does, to the row check stock runs after adding a
//! CHECK constraint, a NOT NULL generated column or a column of a STRICT
//! table, which reports "unknown function: NAME()" (bd-acufn); an
//! application function resolves; and no
//! name stock's `pragma_function_list` lists is refused unless fsqlite's own
//! SELECT refuses it too. On an attached database CREATE TABLE resolves the
//! connection's application functions and refuses an unknown name, as on main.

use fsqlite_core::connection::Connection;
use fsqlite_error::Result;
use fsqlite_func::ScalarFunction;
use fsqlite_types::value::SqliteValue;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::{Value, ValueRef};
use std::path::Path;

const TABLE_T: &[&str] = &["CREATE TABLE t(x)"];

/// `(setup, statement)`: the setup must succeed in both engines.
const CASES: &[(&[&str], &str)] = &[
    // The bead's two statements.
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x)))"),
    (&[], "CREATE TABLE t(x, y AS (x REGEXP 'a'))"),
    // Each place a CREATE TABLE resolves a call.
    (&[], "CREATE TABLE t(x CHECK (nosuch(x)))"),
    (&[], "CREATE TABLE t(x, y AS (nosuch(x)) STORED)"),
    (&[], "CREATE TABLE t(x, CHECK (x REGEXP 'a'))"),
    (
        &[],
        "CREATE TABLE t(x, CHECK (x LIKE 'a' ESCAPE 'b' AND x NOT REGEXP 'c'))",
    ),
    (&[], "CREATE TABLE t(x, CHECK (NOSUCH(x)))"),
    (&[], "CREATE TEMP TABLE t(x, CHECK (nosuch(x)))"),
    (
        &[],
        "CREATE TABLE t(x, CHECK (CASE WHEN nosuch(x) THEN 1 END))",
    ),
    (&[], "CREATE TABLE t(x, CHECK (x IN (nosuch(1), 2)))"),
    (&[], "CREATE TABLE t(x, CHECK (CAST(nosuch(x) AS INT)))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) COLLATE nocase))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) IS NULL))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) IS TRUE))"),
    (&[], "CREATE TABLE t(x, CHECK (x BETWEEN nosuch(1) AND 2))"),
    (&[], "CREATE TABLE t(x, CHECK (-nosuch(x)))"),
    (
        &[],
        "CREATE TABLE t(x, CHECK (sqlite_version() AND unlikely(nosuch(x))))",
    ),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) OVER ()))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(*)))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(DISTINCT x)))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) FILTER (WHERE 1)))"),
    // Where the error falls among the others: a later error replaces it,
    // and the CHECK constraints stop at the first that fails.
    (
        &[],
        "CREATE TABLE t(x, CHECK (nosuch(x)), CHECK (abs(x, 1)))",
    ),
    (
        &[],
        "CREATE TABLE t(x, CHECK (abs(x, 1)), CHECK (nosuch(x)))",
    ),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(x) AND ?))"),
    (&[], "CREATE TABLE t(x, CHECK (? AND nosuch(x)))"),
    (&[], "CREATE TABLE t(x, CHECK (nosuch(abs(x, 1))))"),
    (&[], "CREATE TABLE t(x, CHECK (abs(nosuch(x), 1)))"),
    (
        &[],
        "CREATE TABLE t(x, y AS (nosuch(x)), CHECK (abs(x, 1)))",
    ),
    (&[], "CREATE TABLE t(x, y AS (abs(x, 1)), z AS (nosuch(x)))"),
    (&[], "CREATE TABLE t(x, y AS (random() + nosuch(x)))"),
    (&[], "CREATE TABLE t(x, y AS (nosuch(x) + random()))"),
    // Names stock resolves, and an expression it does not resolve.
    (&[], "CREATE TABLE t(x, CHECK (x MATCH 'a'))"),
    (
        &[],
        "CREATE TABLE t(x, CHECK (x NOT GLOB 'a' AND x NOT LIKE 'b' AND x NOT MATCH 'c'))",
    ),
    (&[], "CREATE TABLE t(x, CHECK (x -> '$' IS NULL))"),
    (&[], "CREATE TABLE t(x, CHECK (bm25(x)))"),
    (&[], "CREATE TABLE t(x, CHECK (highlight(x, 1, 2, 3)))"),
    (&[], "CREATE TABLE t(x, CHECK (count(x)))"),
    (&[], "CREATE TABLE t(x, CHECK (row_number() OVER ()))"),
    (&[], "CREATE TABLE t(x, CHECK (json_group_array(x)))"),
    (&[], "CREATE TABLE t(x, CHECK (ABS(x, 1)))"),
    (
        &[],
        "CREATE TABLE t(x, CHECK (coalesce(x, 1) AND ifnull(x, 1) AND iif(x, 1, 0) \
         AND likely(x) AND unlikely(x) AND likelihood(x, 0.5)))",
    ),
    (
        &[],
        "CREATE TABLE t(x, CHECK (typeof(x) = 'integer' AND sqlite_version() \
         AND printf('%d', x) AND format('%d', x)))",
    ),
    (
        &[],
        "CREATE TABLE t(x, CHECK (json_valid(x) AND unixepoch(x) AND concat(x) \
         AND unistr(x) AND octet_length(x)))",
    ),
    (&[], "CREATE TABLE t(x DEFAULT (nosuch()))"),
    // ALTER TABLE ADD COLUMN defers an unknown name; its other errors stand.
    (TABLE_T, "ALTER TABLE t ADD COLUMN z AS (nosuch(x))"),
    (TABLE_T, "ALTER TABLE t ADD COLUMN w CHECK (abs(w, 1))"),
    // bd-acufn: the row check stock runs after adding a CHECK constraint, a
    // NOT NULL generated column or a column of a STRICT table compiles the
    // deferred name, on an empty table too; ignore_check_constraints skips
    // the CHECK constraints in it.
    (TABLE_T, "ALTER TABLE t ADD COLUMN w CHECK (nosuch(w))"),
    (TABLE_T_ROW, "ALTER TABLE t ADD COLUMN w CHECK (nosuch(w))"),
    (
        TABLE_T_ROW,
        "ALTER TABLE t ADD COLUMN v NOT NULL DEFAULT 1 CHECK (NoSuch(v))",
    ),
    (
        TABLE_T_ROW,
        "ALTER TABLE t ADD COLUMN w CHECK (w IS NULL OR nosuch(w))",
    ),
    (
        TABLE_T,
        "ALTER TABLE t ADD COLUMN g AS (nosuch(x)) NOT NULL",
    ),
    (
        TABLE_T_ROW,
        "ALTER TABLE t ADD COLUMN g AS (nosuch(x)) NOT NULL",
    ),
    (
        &["CREATE TABLE s(x INT) STRICT"],
        "ALTER TABLE s ADD COLUMN g INT AS (nosuch(x))",
    ),
    (
        &["CREATE TABLE s(x INT) STRICT", "INSERT INTO s VALUES (1)"],
        "ALTER TABLE s ADD COLUMN g INT AS (nosuch(x))",
    ),
    (
        &[
            "CREATE TABLE t(x)",
            "INSERT INTO t VALUES (1)",
            "PRAGMA ignore_check_constraints = ON",
        ],
        "ALTER TABLE t ADD COLUMN w CHECK (nosuch(w))",
    ),
];

const TABLE_T_ROW: &[&str] = &["CREATE TABLE t(x)", "INSERT INTO t VALUES (1)"];

const SCHEMA: &str = "SELECT 'main', type, name, sql FROM sqlite_schema \
     UNION ALL SELECT 'temp', type, name, sql FROM sqlite_temp_schema ORDER BY 1, 3";

#[derive(Clone, Copy, Debug)]
enum Lane {
    Execute,
    Prepare,
}

fn text_of(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(value) => value.to_string(),
        SqliteValue::Float(value) => format!("{value:?}"),
        SqliteValue::Text(value) => format!("'{value}'"),
        SqliteValue::Blob(value) => format!("x{value:?}"),
    }
}

fn stock_text_of(value: ValueRef<'_>) -> String {
    let value = match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    };
    text_of(&value)
}

/// A statement's result: its rows for a SELECT, `ok` or its error message.
fn stock_step(db: &rusqlite::Connection, sql: &str) -> String {
    if !sql.starts_with("SELECT") {
        return match db.execute_batch(sql) {
            Ok(()) => "ok".to_owned(),
            Err(
                rusqlite::Error::SqliteFailure(_, Some(message))
                | rusqlite::Error::SqlInputError { msg: message, .. },
            ) => message,
            Err(error) => error.to_string(),
        };
    }
    let rows = db.prepare(sql).and_then(|mut statement| {
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get_ref(i).map(stock_text_of))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    match rows {
        Ok(rows) => format!("{rows:?}"),
        Err(
            rusqlite::Error::SqliteFailure(_, Some(message))
            | rusqlite::Error::SqlInputError { msg: message, .. },
        ) => message,
        Err(error) => error.to_string(),
    }
}

async fn frank_step(conn: &Connection, lane: Lane, sql: &str) -> String {
    if sql.starts_with("SELECT") {
        return match conn.query(sql).await {
            Ok(rows) => {
                let rows: Vec<Vec<String>> = rows
                    .iter()
                    .map(|row| row.values().iter().map(text_of).collect())
                    .collect();
                format!("{rows:?}")
            }
            Err(error) => error.to_string(),
        };
    }
    let result = match lane {
        Lane::Execute => conn.execute(sql).await.map(drop),
        Lane::Prepare => match conn.prepare(sql).await {
            Ok(statement) => statement.execute().await.map(drop),
            Err(error) => Err(error),
        },
    };
    result.map_or_else(|error| error.to_string(), |()| "ok".to_owned())
}

#[test]
fn create_table_refuses_an_unknown_function_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        for &(setup, sql) in CASES {
            for lane in [Lane::Execute, Lane::Prepare] {
                let stock = rusqlite::Connection::open_in_memory().expect("stock");
                let conn = Connection::open(":memory:").await.expect("fsqlite");
                for step in setup {
                    assert_eq!(stock_step(&stock, step), "ok", "stock setup {step}");
                    assert_eq!(
                        frank_step(&conn, Lane::Execute, step).await,
                        "ok",
                        "fsqlite setup {step}"
                    );
                }
                let expected = stock_step(&stock, sql);
                let actual = frank_step(&conn, lane, sql).await;
                if actual != expected {
                    mismatches.push(format!(
                        "{lane:?} {sql}\n  stock:   {expected}\n  fsqlite: {actual}"
                    ));
                }
                let expected = stock_step(&stock, SCHEMA);
                let actual = frank_step(&conn, lane, SCHEMA).await;
                if actual != expected {
                    mismatches.push(format!(
                        "{lane:?} schema after {sql}\n  stock:   {expected}\n  fsqlite: {actual}"
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{}", mismatches.join("\n"));
    });
}

/// A scalar that returns its first argument, under any name and arity.
struct Echo(&'static str, i32);

impl ScalarFunction for Echo {
    fn name(&self) -> &str {
        self.0
    }

    fn num_args(&self) -> i32 {
        self.1
    }

    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }
}

fn stock_echo(db: &rusqlite::Connection, name: &str, args: i32, deterministic: bool) {
    let flags = if deterministic {
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC
    } else {
        FunctionFlags::SQLITE_UTF8
    };
    db.create_scalar_function(name, args, flags, |ctx| ctx.get::<Value>(0))
        .expect("stock function");
}

const APPLICATION_STEPS: &[&str] = &[
    "CREATE TABLE a(x CHECK (echo_fn(x) IS NOT NULL), y AS (echo_fn(x)))",
    "INSERT INTO a(x) VALUES (1)",
    "SELECT x, y FROM a",
    "CREATE TABLE b(x CHECK (ECHO_FN(x) IS NOT NULL))",
    "CREATE TABLE c(x CHECK (drift_fn(x) IS NOT NULL))",
    "CREATE TABLE d(x, y AS (drift_fn(x)))",
    "CREATE TABLE e(x CHECK (echo_fn(x, x)))",
    "SELECT name FROM sqlite_schema ORDER BY name",
];

#[test]
fn application_functions_resolve_in_create_table() {
    asupersync::test_utils::run_test(|| async {
        for lane in [Lane::Execute, Lane::Prepare] {
            let stock = rusqlite::Connection::open_in_memory().expect("stock");
            stock_echo(&stock, "echo_fn", 1, true);
            stock_echo(&stock, "drift_fn", 1, false);
            let conn = Connection::open(":memory:").await.expect("fsqlite");
            conn.register_deterministic_scalar_function(Echo("echo_fn", 1));
            conn.register_nondeterministic_scalar_function(Echo("drift_fn", 1));
            for sql in APPLICATION_STEPS {
                assert_eq!(
                    frank_step(&conn, lane, sql).await,
                    stock_step(&stock, sql),
                    "{lane:?} {sql}"
                );
            }
        }
    });
}

/// Run with `aux` attached and the application function `echo_fn`
/// registered on the connection.
const ATTACHED_STEPS: &[&str] = &[
    "CREATE TABLE aux.a(x CHECK (echo_fn(x) IS NOT NULL), y AS (echo_fn(x)))",
    "CREATE TABLE aux.n(x CHECK (nosuch(x)))",
    "CREATE TABLE aux.g(x, y AS (x REGEXP 'a'))",
    "CREATE TABLE aux.w(x, CHECK (echo_fn(x, x)))",
    "CREATE INDEX aux.ai ON a(echo_fn(x))",
    "CREATE TABLE m(x CHECK (echo_fn(x) IS NOT NULL))",
    "SELECT name, sql FROM aux.sqlite_schema ORDER BY name",
    "SELECT name FROM main.sqlite_schema ORDER BY name",
];

#[test]
fn an_attached_database_resolves_the_connections_functions() {
    asupersync::test_utils::run_test(|| async {
        for lane in [Lane::Execute, Lane::Prepare] {
            let dir = tempfile::tempdir().expect("tempdir");
            let stock = rusqlite::Connection::open_in_memory().expect("stock");
            stock_echo(&stock, "echo_fn", 1, true);
            let stock_aux = dir.path().join("stock-aux.db");
            assert_eq!(
                stock_step(&stock, &format!("ATTACH '{}' AS aux", stock_aux.display())),
                "ok"
            );
            let conn = Connection::open(":memory:").await.expect("fsqlite");
            conn.register_deterministic_scalar_function(Echo("echo_fn", 1));
            let frank_aux = dir.path().join("frank-aux.db");
            assert_eq!(
                frank_step(
                    &conn,
                    Lane::Execute,
                    &format!("ATTACH '{}' AS aux", frank_aux.display())
                )
                .await,
                "ok"
            );
            for sql in ATTACHED_STEPS {
                assert_eq!(
                    frank_step(&conn, lane, sql).await,
                    stock_step(&stock, sql),
                    "{lane:?} {sql}"
                );
            }
        }
    });
}

/// Written while `nosuch` and `regexp` are registered.
const STORED: &[&str] = &[
    "CREATE TABLE c(x CHECK (nosuch(x) IS NOT 0))",
    "CREATE TABLE g(x, y AS (nosuch(x)))",
    "CREATE TABLE r(x CHECK (x REGEXP 'a'))",
    "INSERT INTO c VALUES (1)",
    "INSERT INTO g(x) VALUES (1)",
];

/// Run on the stored file without those functions.
const READ_BACK: &[&str] = &[
    "SELECT name, sql FROM sqlite_schema ORDER BY name",
    "SELECT x FROM c",
    "SELECT x FROM g",
    "SELECT x FROM r",
    "CREATE TABLE d(x)",
    "ALTER TABLE c ADD COLUMN z",
    "ALTER TABLE d ADD COLUMN v AS (nosuch(x))",
    "SELECT name, sql FROM sqlite_schema ORDER BY name",
];

async fn read_back_matches_stock(written: &Path, writer: &str) {
    let dir = written.parent().expect("dir");
    let stock_copy = dir.join(format!("{writer}-stock.db"));
    let frank_copy = dir.join(format!("{writer}-frank.db"));
    std::fs::copy(written, &stock_copy).expect("copy");
    std::fs::copy(written, &frank_copy).expect("copy");
    let stock = rusqlite::Connection::open(&stock_copy).expect("stock");
    let conn = Connection::open(frank_copy.to_string_lossy().into_owned())
        .await
        .expect("fsqlite opens a schema that names a missing function");
    for sql in READ_BACK {
        assert_eq!(
            frank_step(&conn, Lane::Execute, sql).await,
            stock_step(&stock, sql),
            "{writer}-written file: {sql}"
        );
    }
}

#[test]
fn a_stored_table_naming_a_missing_function_still_loads() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");

        let stock_written = dir.path().join("stock-written.db");
        {
            let stock = rusqlite::Connection::open(&stock_written).expect("stock");
            stock_echo(&stock, "nosuch", 1, true);
            stock_echo(&stock, "regexp", 2, true);
            for sql in STORED {
                assert_eq!(stock_step(&stock, sql), "ok", "stock writes {sql}");
            }
        }
        read_back_matches_stock(&stock_written, "stock").await;

        let frank_written = dir.path().join("frank-written.db");
        {
            let conn = Connection::open(frank_written.to_string_lossy().into_owned())
                .await
                .expect("fsqlite");
            conn.register_deterministic_scalar_function(Echo("nosuch", 1));
            conn.register_deterministic_scalar_function(Echo("regexp", 2));
            for sql in STORED {
                assert_eq!(
                    frank_step(&conn, Lane::Execute, sql).await,
                    "ok",
                    "fsqlite writes {sql}"
                );
            }
            conn.close().await.expect("close");
        }
        read_back_matches_stock(&frank_written, "frank").await;
    });
}

fn call(name: &str, narg: i64, arg: &str) -> String {
    let count = usize::try_from(narg).unwrap_or(1);
    format!("{name}({})", vec![arg; count].join(", "))
}

#[test]
fn create_table_refuses_no_name_that_select_resolves() {
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().expect("stock");
        let mut statement = stock
            .prepare("SELECT DISTINCT name, narg FROM pragma_function_list ORDER BY name, narg")
            .expect("function list");
        let functions: Vec<(String, i64)> = statement
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .expect("function list")
            .collect::<rusqlite::Result<_>>()
            .expect("function list");
        let functions: Vec<(String, i64)> = functions
            .into_iter()
            .filter(|(name, _)| {
                name.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            })
            .collect();
        assert!(
            functions.len() > 100,
            "stock lists {} functions",
            functions.len()
        );

        let conn = Connection::open(":memory:").await.expect("fsqlite");
        let unknown = |name: &str, result: &str| result == format!("no such function: {name}");
        let select = frank_prepare(&conn, "SELECT nosuch(1)").await;
        assert!(
            unknown("nosuch", &select),
            "SELECT resolves at prepare: {select}"
        );
        let mut refused = Vec::new();
        for (i, (name, narg)) in functions.iter().enumerate() {
            let create = format!("CREATE TABLE t{i}(x, CHECK ({}))", call(name, *narg, "x"));
            let stock_result = stock_step(&stock, &create);
            assert!(
                !unknown(name, &stock_result),
                "stock: {create}: {stock_result}"
            );
            let frank = frank_step(&conn, Lane::Execute, &create).await;
            if unknown(name, &frank) {
                let select = format!("SELECT {}", call(name, *narg, "1"));
                let select_result = frank_prepare(&conn, &select).await;
                if !unknown(name, &select_result) {
                    refused.push(format!("{create}: {frank}; {select}: {select_result}"));
                }
            }
        }
        assert!(
            refused.is_empty(),
            "CREATE TABLE refuses names SELECT resolves:\n{}",
            refused.join("\n")
        );
    });
}

async fn frank_prepare(conn: &Connection, sql: &str) -> String {
    conn.prepare(sql)
        .await
        .map_or_else(|error| error.to_string(), |_| "ok".to_owned())
}
