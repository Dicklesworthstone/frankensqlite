//! bd-attfn: stock has one function registry per connection, so a statement
//! on an attached database calls the application functions the connection
//! registered: in its own expressions, and in the attached table's CHECK
//! constraints, generated columns, expression indexes and triggers. fsqlite
//! ran an attached database's statements on that database's own connection,
//! whose registry held only the built-in functions: once the table existed,
//! every INSERT, UPDATE or SELECT that reached the function failed with "no
//! such function: echo_fn", and an application function that replaces a
//! built-in one was not called there.
//!
//! Stock oracle: rusqlite's bundled SQLite, with the same functions
//! registered. Each case runs on a fresh main database with `aux` attached
//! from a file, through `execute` and through `prepare`; every statement must
//! give stock's result (its rows, `ok`, or its error message). A main-database
//! case is the control.

use fsqlite_core::connection::Connection;
use fsqlite_error::Result;
use fsqlite_func::ScalarFunction;
use fsqlite_types::value::SqliteValue;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::{Value, ValueRef};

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

/// An application function that returns its first argument unchanged.
struct Echo(&'static str);

impl ScalarFunction for Echo {
    fn name(&self) -> &str {
        self.0
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }
}

fn stock_echo(db: &rusqlite::Connection, name: &str) {
    db.create_scalar_function(
        name,
        1,
        FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| ctx.get::<Value>(0),
    )
    .expect("stock function");
}

struct Case {
    name: &'static str,
    /// The functions to register, each an echo of its argument.
    functions: &'static [&'static str],
    /// Register them after `ATTACH` instead of before it.
    register_after_attach: bool,
    steps: &'static [&'static str],
}

const CASES: &[Case] = &[
    Case {
        name: "schema-calls",
        functions: &["echo_fn"],
        register_after_attach: false,
        steps: &[
            "CREATE TABLE aux.a(x CHECK (echo_fn(x) IS NOT NULL), y AS (echo_fn(x)))",
            "CREATE INDEX aux.ai ON a(echo_fn(x))",
            "INSERT INTO aux.a(x) VALUES (1)",
            "UPDATE aux.a SET x = 2",
            "SELECT x, y FROM aux.a",
            "SELECT x FROM aux.a WHERE echo_fn(x) = 2",
            "INSERT INTO aux.a(x) SELECT x + 1 FROM aux.a",
            "SELECT x, y FROM aux.a ORDER BY x",
            "DELETE FROM aux.a WHERE x = 2",
            "SELECT count(*) FROM aux.a",
        ],
    },
    Case {
        name: "plain-table",
        functions: &["echo_fn"],
        register_after_attach: false,
        steps: &[
            "CREATE TABLE aux.p(x)",
            "INSERT INTO aux.p VALUES (1), (2)",
            "SELECT echo_fn(x) FROM aux.p ORDER BY 1",
            "SELECT count(*) FROM aux.p WHERE echo_fn(x) > 1",
            "UPDATE aux.p SET x = echo_fn(x) + 10",
            "SELECT x FROM aux.p ORDER BY x",
        ],
    },
    Case {
        name: "registered-after-attach",
        functions: &["echo_fn"],
        register_after_attach: true,
        steps: &[
            "CREATE TABLE aux.a(x CHECK (echo_fn(x) IS NOT NULL))",
            "INSERT INTO aux.a VALUES (1)",
            "SELECT echo_fn(x) FROM aux.a",
        ],
    },
    Case {
        name: "replaced-builtin",
        functions: &["upper"],
        register_after_attach: false,
        steps: &[
            "CREATE TABLE aux.u(x)",
            "INSERT INTO aux.u VALUES ('ab')",
            "SELECT upper(x) FROM aux.u",
            "UPDATE aux.u SET x = upper(x) || '!'",
            "SELECT x FROM aux.u",
        ],
    },
    Case {
        name: "trigger",
        functions: &["echo_fn"],
        register_after_attach: false,
        steps: &[
            "CREATE TABLE aux.a(x)",
            "CREATE TABLE aux.log(v)",
            "CREATE TRIGGER aux.tr AFTER INSERT ON a BEGIN INSERT INTO log VALUES (echo_fn(new.x)); END",
            "INSERT INTO aux.a VALUES (7)",
            "SELECT v FROM aux.log",
        ],
    },
    Case {
        name: "main-control",
        functions: &["echo_fn"],
        register_after_attach: false,
        steps: &[
            "CREATE TABLE a(x CHECK (echo_fn(x) IS NOT NULL), y AS (echo_fn(x)))",
            "CREATE INDEX ai ON a(echo_fn(x))",
            "INSERT INTO a(x) VALUES (1)",
            "UPDATE a SET x = 2",
            "SELECT x, y FROM a WHERE echo_fn(x) = 2",
        ],
    },
];

#[test]
fn an_attached_database_calls_the_connections_application_functions() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut statements = 0;
        for case in CASES {
            for lane in [Lane::Execute, Lane::Prepare] {
                let dir = tempfile::tempdir().expect("tempdir");
                let stock = rusqlite::Connection::open_in_memory().expect("stock");
                let conn = Connection::open(":memory:").await.expect("fsqlite");
                let register = |stock: &rusqlite::Connection, conn: &Connection| {
                    for name in case.functions {
                        stock_echo(stock, name);
                        conn.register_deterministic_scalar_function(Echo(name));
                    }
                };
                if !case.register_after_attach {
                    register(&stock, &conn);
                }
                let stock_aux = dir.path().join("stock-aux.db");
                let frank_aux = dir.path().join("frank-aux.db");
                assert_eq!(
                    stock_step(&stock, &format!("ATTACH '{}' AS aux", stock_aux.display())),
                    "ok"
                );
                assert_eq!(
                    frank_step(
                        &conn,
                        Lane::Execute,
                        &format!("ATTACH '{}' AS aux", frank_aux.display())
                    )
                    .await,
                    "ok"
                );
                if case.register_after_attach {
                    register(&stock, &conn);
                }
                for sql in case.steps {
                    let expected = stock_step(&stock, sql);
                    let got = frank_step(&conn, lane, sql).await;
                    statements += 1;
                    if got != expected {
                        differ.push(format!(
                            "  {} {lane:?}: {sql}\n    fsqlite {got}\n    stock   {expected}",
                            case.name
                        ));
                    }
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} of {statements} statements differ from stock:\n{}",
            differ.len(),
            differ.join("\n")
        );
    });
}
