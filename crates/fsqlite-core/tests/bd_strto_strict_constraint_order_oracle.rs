//! bd-strto: the order of a STRICT table's constraint checks, against stock.
//!
//! Stock (`sqlite3GenerateConstraintChecks`) checks NOT NULL first, then the
//! column types when the table has a CHECK constraint, then a rowid conflict,
//! then the types when not checked yet, then the UNIQUE indexes. The order
//! decides which error a row with several faults reports and whether a
//! conflict clause applies to it: INSERT OR IGNORE skips a row whose rowid
//! exists before its types are checked, OR FAIL keeps the rows before it and
//! OR ROLLBACK ends the transaction.
//!
//! Stock oracle: each statement runs on a fresh stock (bundled SQLite) and
//! FrankenSQLite database after the same setup, through `query`, `execute` and
//! `prepare` (a single-row INSERT through `execute` or `prepare` takes the
//! direct insert lanes), and must give the same result (stock's message for an
//! error) and leave the same rows. A second test binds the row as parameters,
//! the usual application INSERT, and runs one prepared statement several times.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

struct Case {
    setup: &'static [&'static str],
    table: &'static str,
    statements: &'static [&'static str],
}

const ROWID: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, a INT, b ANY) STRICT",
    "INSERT INTO s VALUES (1, 1, 2)",
];

const ROWID_TWO_ROWS: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, a INT, b ANY) STRICT",
    "INSERT INTO s VALUES (1, 1, 2), (2, 2, 2)",
];

const ROWID_IN_TRANSACTION: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, a INT, b ANY) STRICT",
    "INSERT INTO s VALUES (1, 1, 2)",
    "BEGIN",
    "INSERT INTO s VALUES (5, 5, 5)",
];

const NOT_NULL: &[&str] = &[
    "CREATE TABLE n(id INTEGER PRIMARY KEY, a INT NOT NULL, b INT) STRICT",
    "INSERT INTO n VALUES (1, 1, 1)",
];

const NOT_NULL_LAST: &[&str] = &[
    "CREATE TABLE m(id INTEGER PRIMARY KEY, a INT, b INT NOT NULL) STRICT",
    "INSERT INTO m VALUES (1, 1, 1)",
];

const NOT_NULL_DEFAULT: &[&str] = &[
    "CREATE TABLE n(id INTEGER PRIMARY KEY, a INT NOT NULL DEFAULT 7, b INT) STRICT",
    "INSERT INTO n VALUES (1, 1, 1)",
];

const CHECKED: &[&str] = &[
    "CREATE TABLE c(id INTEGER PRIMARY KEY, a INT NOT NULL CHECK (a > 0), b INT) STRICT",
    "INSERT INTO c VALUES (1, 1, 1)",
];

const UNIQUE: &[&str] = &[
    "CREATE TABLE u(id INTEGER PRIMARY KEY, a INT UNIQUE, b INT) STRICT",
    "INSERT INTO u VALUES (1, 5, 1)",
];

const WITHOUT_ROWID: &[&str] = &[
    "CREATE TABLE w(id INT PRIMARY KEY, a INT) STRICT, WITHOUT ROWID",
    "INSERT INTO w VALUES (1, 1)",
];

const CASES: &[Case] = &[
    // An existing rowid beside a value of the wrong type: the rowid first.
    Case {
        setup: ROWID,
        table: "s",
        statements: &[
            "INSERT INTO s VALUES (1, 'bad', 2)",
            "INSERT OR ABORT INTO s VALUES (1, 'bad', 2)",
            "INSERT OR IGNORE INTO s VALUES (1, 'bad', 2)",
            "INSERT OR REPLACE INTO s VALUES (1, 'bad', 2)",
            "INSERT OR FAIL INTO s VALUES (2, 2, 2), (1, 'bad', 2)",
            "INSERT OR IGNORE INTO s VALUES (3, 3, 3), (1, 'bad', 2), (4, 4, 4)",
            "INSERT OR IGNORE INTO s SELECT 1, 'bad', 2",
            "INSERT OR FAIL INTO s SELECT 2, 2, 2 UNION ALL SELECT 1, 'bad', 2",
            "INSERT INTO s VALUES (1, 'bad', 2) ON CONFLICT(id) DO NOTHING",
            "INSERT INTO s VALUES (1, 'bad', 2) ON CONFLICT DO NOTHING",
            "INSERT INTO s VALUES (1, 'bad', 2) ON CONFLICT(id) DO UPDATE SET b = 3",
            "INSERT INTO s VALUES (1, 'bad', 2) ON CONFLICT(id) DO UPDATE SET a = excluded.a",
            "INSERT INTO s VALUES (1, 'bad', 2) ON CONFLICT DO UPDATE SET b = 3",
            // A free rowid: the type is the only fault.
            "INSERT OR IGNORE INTO s VALUES (2, 'bad', 2)",
        ],
    },
    Case {
        setup: ROWID_IN_TRANSACTION,
        table: "s",
        statements: &[
            "INSERT OR ROLLBACK INTO s VALUES (1, 'bad', 2)",
            "INSERT OR FAIL INTO s VALUES (6, 6, 6), (1, 'bad', 2)",
        ],
    },
    Case {
        setup: ROWID_TWO_ROWS,
        table: "s",
        statements: &[
            "UPDATE s SET id = 1, a = 'bad' WHERE id = 2",
            "UPDATE OR IGNORE s SET id = 1, a = 'bad' WHERE id = 2",
            "UPDATE OR REPLACE s SET id = 1, a = 'bad' WHERE id = 2",
            "UPDATE OR FAIL s SET id = id - 1, a = CASE id WHEN 2 THEN 'bad' ELSE a END",
        ],
    },
    // NULL in a NOT NULL column beside a value of the wrong type: NOT NULL first.
    Case {
        setup: NOT_NULL,
        table: "n",
        statements: &[
            "INSERT INTO n VALUES (2, NULL, 'bad')",
            "INSERT INTO n(id, b) VALUES (2, 'bad')",
            "INSERT OR IGNORE INTO n VALUES (2, NULL, 'bad')",
            "INSERT OR REPLACE INTO n VALUES (2, NULL, 'bad')",
            "INSERT OR IGNORE INTO n VALUES (1, NULL, 'bad')",
            "UPDATE n SET a = NULL, b = 'bad'",
            "UPDATE OR IGNORE n SET a = NULL, b = 'bad'",
        ],
    },
    // The wrong type in a column before the NULL: still NOT NULL first, then
    // the rowid.
    Case {
        setup: NOT_NULL_LAST,
        table: "m",
        statements: &[
            "INSERT INTO m VALUES (2, 'bad', NULL)",
            "INSERT INTO m VALUES (NULL, 'bad', NULL)",
            "INSERT INTO m(a, b) VALUES ('bad', NULL)",
            "INSERT OR IGNORE INTO m VALUES (2, 'bad', NULL)",
            "INSERT INTO m VALUES (1, 'bad', 3)",
            "INSERT OR IGNORE INTO m SELECT 2, 'bad', NULL",
        ],
    },
    // OR REPLACE puts the default in; then the type is the only fault.
    Case {
        setup: NOT_NULL_DEFAULT,
        table: "n",
        statements: &["INSERT OR REPLACE INTO n VALUES (2, NULL, 'bad')"],
    },
    // With a CHECK constraint stock checks the types before the rowid and
    // before the CHECK, but after NOT NULL.
    Case {
        setup: CHECKED,
        table: "c",
        statements: &[
            "INSERT INTO c VALUES (1, 1, 'bad')",
            "INSERT OR IGNORE INTO c VALUES (1, 1, 'bad')",
            "INSERT INTO c VALUES (2, -1, 'bad')",
            "INSERT INTO c VALUES (2, NULL, 'bad')",
            "INSERT OR IGNORE INTO c VALUES (2, NULL, 'bad')",
        ],
    },
    // A UNIQUE index, and the PRIMARY KEY of a WITHOUT ROWID table, come
    // after the types.
    Case {
        setup: UNIQUE,
        table: "u",
        statements: &[
            "INSERT INTO u VALUES (2, 5, 'bad')",
            "INSERT OR IGNORE INTO u VALUES (2, 5, 'bad')",
            "INSERT OR IGNORE INTO u VALUES (1, 5, 'bad')",
            // A bare ON CONFLICT resolves a rowid conflict before the types,
            // an index conflict after them; a clause naming an index puts the
            // rowid check after the index checks.
            "INSERT INTO u VALUES (1, 6, 'bad') ON CONFLICT DO NOTHING",
            "INSERT INTO u VALUES (2, 5, 'bad') ON CONFLICT DO NOTHING",
            "INSERT INTO u VALUES (1, 6, 'bad') ON CONFLICT DO UPDATE SET b = 7",
            "INSERT INTO u VALUES (2, 5, 'bad') ON CONFLICT DO UPDATE SET b = 7",
            "INSERT INTO u VALUES (2, 5, 'bad') ON CONFLICT(a) DO NOTHING",
            "INSERT INTO u VALUES (1, 6, 'bad') ON CONFLICT(a) DO NOTHING",
            "INSERT INTO u VALUES (1, 6, 'bad') ON CONFLICT(id) DO NOTHING ON CONFLICT(a) DO NOTHING",
            "INSERT INTO u VALUES (2, 5, 'bad') ON CONFLICT(a) DO NOTHING ON CONFLICT(id) DO NOTHING",
        ],
    },
    Case {
        setup: WITHOUT_ROWID,
        table: "w",
        statements: &[
            "INSERT INTO w VALUES (1, 'bad')",
            "INSERT OR IGNORE INTO w VALUES (1, 'bad')",
        ],
    },
];

/// How the statement reaches the engine.
#[derive(Clone, Copy, Debug)]
enum Entry {
    Query,
    Execute,
    Prepare,
}

fn value_text(value: &SqliteValue) -> String {
    format!("{value:?}")
}

fn stock_value_text(value: ValueRef<'_>) -> String {
    let value = match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    };
    value_text(&value)
}

fn stock_result(db: &rusqlite::Connection, sql: &str) -> String {
    match db.execute_batch(sql) {
        Ok(()) => "ok".to_owned(),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => message,
        Err(error) => error.to_string(),
    }
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut statement = db.prepare(sql).expect("stock dump");
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            (0..width)
                .map(|i| row.get_ref(i).map(stock_value_text))
                .collect()
        })
        .expect("stock dump")
        .collect::<Result<Vec<_>, _>>()
        .expect("stock dump")
}

async fn fsqlite_result(conn: &Connection, entry: Entry, sql: &str) -> String {
    let result = match entry {
        Entry::Query => conn.query(sql).await.map(drop),
        Entry::Execute => conn.execute(sql).await.map(drop),
        Entry::Prepare => match conn.prepare(sql).await {
            Ok(statement) => statement.execute().await.map(drop),
            Err(error) => Err(error),
        },
    };
    result.map_or_else(|error| error.to_string(), |()| "ok".to_owned())
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .expect("fsqlite dump")
        .iter()
        .map(|row| row.values().iter().map(value_text).collect())
        .collect()
}

#[test]
fn strict_constraint_checks_run_in_stock_order() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut compared = 0;
        for case in CASES {
            let dump = format!("SELECT * FROM {} ORDER BY 1", case.table);
            for &sql in case.statements {
                for entry in [Entry::Query, Entry::Execute, Entry::Prepare] {
                    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
                    let conn = Connection::open(":memory:").await.expect("fsqlite open");
                    for &setup in case.setup {
                        stock.execute_batch(setup).expect("stock setup");
                        conn.execute(setup).await.expect("fsqlite setup");
                    }
                    let theirs = (stock_result(&stock, sql), stock_rows(&stock, &dump));
                    let ours = (
                        fsqlite_result(&conn, entry, sql).await,
                        fsqlite_rows(&conn, &dump).await,
                    );
                    compared += 1;
                    if theirs != ours {
                        differ.push(format!(
                            "{sql} ({entry:?})\n    stock   {theirs:?}\n    fsqlite {ours:?}"
                        ));
                    }
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} of {compared} statements differ from stock {}:\n{}",
            differ.len(),
            rusqlite::version(),
            differ.join("\n")
        );
    });
}

/// A bound parameter.
#[derive(Clone, Copy, Debug)]
enum P {
    I(i64),
    T(&'static str),
    N,
}

impl P {
    fn fsqlite(self) -> SqliteValue {
        match self {
            Self::I(value) => SqliteValue::Integer(value),
            Self::T(value) => SqliteValue::Text(value.into()),
            Self::N => SqliteValue::Null,
        }
    }

    fn stock(self) -> rusqlite::types::Value {
        match self {
            Self::I(value) => rusqlite::types::Value::Integer(value),
            Self::T(value) => rusqlite::types::Value::Text(value.to_owned()),
            Self::N => rusqlite::types::Value::Null,
        }
    }
}

struct BoundCase {
    setup: &'static [&'static str],
    table: &'static str,
    sql: &'static str,
    /// Each row is one execution of the statement.
    rows: &'static [&'static [P]],
}

const BAD_AT_ONE: &[P] = &[P::I(1), P::T("bad"), P::I(2)];

const BOUND_CASES: &[BoundCase] = &[
    BoundCase {
        setup: ROWID,
        table: "s",
        sql: "INSERT INTO s VALUES (?1, ?2, ?3)",
        rows: &[
            BAD_AT_ONE,
            &[P::I(2), P::T("bad"), P::I(2)],
            &[P::I(3), P::I(3), P::I(3)],
        ],
    },
    BoundCase {
        setup: ROWID,
        table: "s",
        sql: "INSERT OR IGNORE INTO s VALUES (?1, ?2, ?3)",
        rows: &[BAD_AT_ONE, &[P::I(2), P::I(2), P::I(2)], BAD_AT_ONE],
    },
    BoundCase {
        setup: ROWID,
        table: "s",
        sql: "INSERT OR FAIL INTO s VALUES (?1, ?2, ?3)",
        rows: &[&[P::I(2), P::I(2), P::I(2)], BAD_AT_ONE],
    },
    BoundCase {
        setup: ROWID,
        table: "s",
        sql: "INSERT INTO s(b, a, id) VALUES (?, ?, ?)",
        rows: &[
            &[P::I(2), P::T("bad"), P::I(1)],
            &[P::I(2), P::T("bad"), P::N],
        ],
    },
    BoundCase {
        setup: ROWID_IN_TRANSACTION,
        table: "s",
        sql: "INSERT OR ROLLBACK INTO s VALUES (?1, ?2, ?3)",
        rows: &[BAD_AT_ONE],
    },
    BoundCase {
        setup: NOT_NULL_LAST,
        table: "m",
        sql: "INSERT INTO m VALUES (?1, ?2, ?3)",
        rows: &[
            &[P::I(2), P::T("bad"), P::N],
            &[P::N, P::T("bad"), P::N],
            &[P::I(1), P::T("bad"), P::I(3)],
        ],
    },
    BoundCase {
        setup: NOT_NULL_LAST,
        table: "m",
        sql: "INSERT OR IGNORE INTO m VALUES (?1, ?2, ?3)",
        rows: &[
            &[P::I(2), P::T("bad"), P::N],
            &[P::I(1), P::T("bad"), P::I(3)],
        ],
    },
];

/// How a bound statement reaches the engine.
#[derive(Clone, Copy, Debug)]
enum BoundEntry {
    Execute,
    Query,
    Prepared,
}

fn stock_bound_result(db: &rusqlite::Connection, sql: &str, row: &[P]) -> String {
    match db.execute(
        sql,
        rusqlite::params_from_iter(row.iter().copied().map(P::stock)),
    ) {
        Ok(_) => "ok".to_owned(),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => message,
        Err(error) => error.to_string(),
    }
}

#[test]
fn bound_parameters_take_the_same_order() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut compared = 0;
        for case in BOUND_CASES {
            let dump = format!("SELECT * FROM {} ORDER BY 1", case.table);
            for entry in [BoundEntry::Execute, BoundEntry::Query, BoundEntry::Prepared] {
                let stock = rusqlite::Connection::open_in_memory().expect("stock open");
                let conn = Connection::open(":memory:").await.expect("fsqlite open");
                for &setup in case.setup {
                    stock.execute_batch(setup).expect("stock setup");
                    conn.execute(setup).await.expect("fsqlite setup");
                }
                let prepared = match entry {
                    BoundEntry::Prepared => {
                        Some(conn.prepare(case.sql).await.expect("fsqlite prepare"))
                    }
                    BoundEntry::Execute | BoundEntry::Query => None,
                };
                let mut theirs = Vec::new();
                let mut ours = Vec::new();
                for row in case.rows {
                    theirs.push(stock_bound_result(&stock, case.sql, row));
                    let params: Vec<SqliteValue> = row.iter().copied().map(P::fsqlite).collect();
                    let result = match (entry, prepared.as_ref()) {
                        (BoundEntry::Prepared, Some(statement)) => {
                            statement.execute_with_params(&params).await.map(drop)
                        }
                        (BoundEntry::Query, _) => {
                            conn.query_with_params(case.sql, &params).await.map(drop)
                        }
                        _ => conn.execute_with_params(case.sql, &params).await.map(drop),
                    };
                    ours.push(result.map_or_else(|error| error.to_string(), |()| "ok".to_owned()));
                }
                let theirs = (theirs, stock_rows(&stock, &dump));
                let ours = (ours, fsqlite_rows(&conn, &dump).await);
                compared += 1;
                if theirs != ours {
                    differ.push(format!(
                        "{} {:?} ({entry:?})\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                        case.sql, case.rows
                    ));
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} of {compared} bound runs differ from stock {}:\n{}",
            differ.len(),
            rusqlite::version(),
            differ.join("\n")
        );
    });
}
