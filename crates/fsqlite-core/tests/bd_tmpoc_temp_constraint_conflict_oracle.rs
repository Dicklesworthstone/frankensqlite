//! bd-tmpoc: a TEMP table's UNIQUE and PRIMARY KEY constraints apply their own
//! `ON CONFLICT` clause, as in stock.
//!
//! `CREATE TEMP TABLE a(id TEXT PRIMARY KEY ON CONFLICT REPLACE, v)` makes a
//! later INSERT of an existing id replace the row; `UNIQUE ON CONFLICT IGNORE`
//! skips the row, `FAIL` keeps the rows before it and `ROLLBACK` ends the
//! transaction. A statement's own clause (`INSERT OR ABORT`) overrides the
//! constraint's, and an UPSERT clause overrides both.
//!
//! Stock oracle: each scenario's steps run in order on a fresh stock (bundled
//! SQLite) and FrankenSQLite database after the same setup, through `query`,
//! `execute` and `prepare` (a single-row INSERT through `execute` or `prepare`
//! takes the direct insert lanes). Every step must give stock's result (its
//! message for an error), and the table must hold the same rows afterwards.
//! Each scenario runs on a TEMP table and, as a control, on a main table.
//! A second test runs one prepared INSERT several times with bound parameters.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

/// `{T}` in a setup or step is `TEMP ` for the TEMP run and empty for the
/// main-table control.
struct Scenario {
    name: &'static str,
    setup: &'static [&'static str],
    steps: &'static [&'static str],
    dump: &'static str,
}

const PK_REPLACE: &[&str] = &[
    "CREATE {T}TABLE a(id TEXT PRIMARY KEY ON CONFLICT REPLACE, v)",
    "INSERT INTO a VALUES (1, 'old')",
];
const A_ROWS: &str = "SELECT id, v FROM a ORDER BY id";

const UNIQUE_IGNORE: &[&str] = &[
    "CREATE {T}TABLE b(k INTEGER PRIMARY KEY, x UNIQUE ON CONFLICT IGNORE, y)",
    "INSERT INTO b VALUES (1, 1, 'one')",
];
const B_ROWS: &str = "SELECT k, x, y FROM b ORDER BY k";

const UNIQUE_FAIL: &[&str] = &[
    "CREATE {T}TABLE c(k INTEGER PRIMARY KEY, x UNIQUE ON CONFLICT FAIL, y)",
    "INSERT INTO c VALUES (1, 1, 'one')",
];
const C_ROWS: &str = "SELECT k, x, y FROM c ORDER BY k";

const UNIQUE_ROLLBACK: &[&str] = &[
    "CREATE {T}TABLE d(k INTEGER PRIMARY KEY, x UNIQUE ON CONFLICT ROLLBACK, y)",
    "INSERT INTO d VALUES (1, 1, 'one')",
    "BEGIN",
    "INSERT INTO d VALUES (5, 5, 'five')",
];
const D_ROWS: &str = "SELECT k, x, y FROM d ORDER BY k";

const COMPOSITE_REPLACE: &[&str] = &[
    "CREATE {T}TABLE e(a, b, c, UNIQUE(a, b) ON CONFLICT REPLACE)",
    "INSERT INTO e VALUES (1, 1, 'x'), (1, 2, 'y')",
];
const E_ROWS: &str = "SELECT a, b, c FROM e ORDER BY a, b, c";

const NOCASE_REPLACE: &[&str] = &[
    "CREATE {T}TABLE f(name TEXT COLLATE NOCASE UNIQUE ON CONFLICT REPLACE, v)",
    "INSERT INTO f VALUES ('Ann', 1)",
];
const F_ROWS: &str = "SELECT name, v FROM f ORDER BY v";

const REPLACE_BESIDE_ABORT: &[&str] = &[
    "CREATE {T}TABLE g(k INTEGER PRIMARY KEY, x UNIQUE ON CONFLICT REPLACE, y UNIQUE)",
    "INSERT INTO g VALUES (1, 1, 1), (2, 2, 2)",
];
const G_ROWS: &str = "SELECT k, x, y FROM g ORDER BY k";

const ROWID_KEY_REPLACE_BESIDE_UNIQUE: &[&str] = &[
    "CREATE {T}TABLE k(id INTEGER PRIMARY KEY ON CONFLICT REPLACE, v UNIQUE)",
    "INSERT INTO k VALUES (1, 'x'), (2, 'y')",
];
const K_ROWS: &str = "SELECT id, v FROM k ORDER BY id";

const UPDATE_ONTO_REPLACE: &[&str] = &[
    "CREATE {T}TABLE r(id INTEGER PRIMARY KEY, a UNIQUE ON CONFLICT REPLACE)",
    "INSERT INTO r VALUES (1, 'a1'), (2, 'a2'), (3, 'a3')",
];
const R_ROWS: &str = "SELECT id, a FROM r ORDER BY id";

const TEXT_KEY_IGNORE_BESIDE_UNIQUE: &[&str] = &[
    "CREATE {T}TABLE t(id TEXT PRIMARY KEY ON CONFLICT IGNORE, v UNIQUE)",
    "INSERT INTO t VALUES ('a', 1), ('b', 2)",
];
const T_ROWS: &str = "SELECT id, v FROM t ORDER BY id";

const TWO_COLUMN_IGNORE: &[&str] = &[
    "CREATE {T}TABLE m(a, b, c, UNIQUE(a, b) ON CONFLICT IGNORE)",
    "INSERT INTO m VALUES (1, 1, 'x'), (1, 2, 'y')",
    "CREATE {T}TABLE src(a, b, c)",
    "INSERT INTO src VALUES (1, 1, 'dup'), (2, 2, 'new'), (2, 2, 'dup2')",
];
const M_ROWS: &str = "SELECT a, b, c FROM m ORDER BY a, b, c";

const ROWID_KEY_REPLACE_LATER_INDEX: &[&str] = &[
    "CREATE {T}TABLE k2(id INTEGER PRIMARY KEY ON CONFLICT REPLACE, v, w)",
    "INSERT INTO k2 VALUES (1, 'x', 'p'), (2, 'y', 'q')",
];
const K2_ROWS: &str = "SELECT id, v, w FROM k2 ORDER BY id";

const ROWID_KEY_IGNORE_BESIDE_UNIQUE: &[&str] = &[
    "CREATE {T}TABLE g2(id INTEGER PRIMARY KEY ON CONFLICT IGNORE, v UNIQUE)",
    "INSERT INTO g2 VALUES (1, 'x'), (2, 'y')",
];
const G2_ROWS: &str = "SELECT id, v FROM g2 ORDER BY id";

const WITHOUT_ROWID_REPLACE: &[&str] = &[
    "CREATE {T}TABLE w(id TEXT PRIMARY KEY ON CONFLICT REPLACE, v) WITHOUT ROWID",
    "INSERT INTO w VALUES ('1', 'old')",
];
const W_ROWS: &str = "SELECT id, v FROM w ORDER BY id";

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "a later UNIQUE index beside a rowid key's REPLACE",
        setup: ROWID_KEY_REPLACE_LATER_INDEX,
        steps: &[
            "CREATE UNIQUE INDEX k2v ON k2(v)",
            "INSERT INTO k2 VALUES (1, 'y', 'r')",
            "INSERT INTO k2 VALUES (1, 'z', 's')",
            "REINDEX k2",
            "INSERT INTO k2 VALUES (3, 'y', 't')",
            "DROP INDEX k2v",
            "INSERT INTO k2 VALUES (3, 'y', 't')",
            "CREATE UNIQUE INDEX k2v ON k2(v)",
        ],
        dump: K2_ROWS,
    },
    Scenario {
        name: "a rowid key's IGNORE beside a plain UNIQUE",
        setup: ROWID_KEY_IGNORE_BESIDE_UNIQUE,
        steps: &[
            "INSERT INTO g2 VALUES (1, 'q')",
            "INSERT INTO g2 VALUES (3, 'x')",
            "INSERT INTO g2 VALUES (1, 'y')",
            "INSERT INTO g2 VALUES (4, 'w')",
            "UPDATE g2 SET id = 2 WHERE id = 4",
            "UPDATE g2 SET v = 'x' WHERE id = 4",
        ],
        dump: G2_ROWS,
    },
    Scenario {
        name: "a rowid key's REPLACE does not apply to another UNIQUE key",
        setup: ROWID_KEY_REPLACE_BESIDE_UNIQUE,
        steps: &[
            "INSERT INTO k VALUES (1, 'y')",
            "INSERT INTO k VALUES (1, 'z')",
            "INSERT INTO k VALUES (3, 'z')",
            "UPDATE k SET v = 'y' WHERE id = 3",
            "UPDATE k SET id = 2 WHERE id = 3",
            "INSERT OR REPLACE INTO k VALUES (4, 'y')",
        ],
        dump: K_ROWS,
    },
    Scenario {
        name: "an UPDATE onto a UNIQUE ON CONFLICT REPLACE value",
        setup: UPDATE_ONTO_REPLACE,
        steps: &[
            "UPDATE r SET a = 'a3' WHERE id = 2",
            "UPDATE OR ABORT r SET a = 'a1' WHERE id = 2",
            "UPDATE OR IGNORE r SET a = 'a1' WHERE id = 2",
        ],
        dump: R_ROWS,
    },
    Scenario {
        name: "a TEXT PRIMARY KEY ON CONFLICT IGNORE beside a plain UNIQUE",
        setup: TEXT_KEY_IGNORE_BESIDE_UNIQUE,
        steps: &[
            "INSERT INTO t VALUES ('a', 9), ('c', 3)",
            "INSERT INTO t VALUES ('d', 1)",
            "INSERT INTO t VALUES ('a', 2)",
            "UPDATE t SET id = 'a' WHERE id = 'c'",
        ],
        dump: T_ROWS,
    },
    Scenario {
        name: "a two-column UNIQUE ON CONFLICT IGNORE",
        setup: TWO_COLUMN_IGNORE,
        steps: &[
            "INSERT INTO m SELECT a, b, c FROM src",
            "UPDATE m SET b = 1 WHERE c = 'y'",
            "UPDATE OR REPLACE m SET b = 1 WHERE c = 'y'",
        ],
        dump: M_ROWS,
    },
    Scenario {
        name: "PRIMARY KEY ON CONFLICT REPLACE",
        setup: PK_REPLACE,
        steps: &[
            "INSERT INTO a VALUES (1, 'new'), (2, 'two')",
            "INSERT INTO a VALUES (2, 'again')",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "a replaced key, deleted and inserted again",
        setup: PK_REPLACE,
        steps: &[
            "INSERT INTO a VALUES (1, 'new')",
            "DELETE FROM a WHERE id = '1'",
            "INSERT INTO a VALUES (1, 'third')",
            "INSERT OR ABORT INTO a VALUES (1, 'fourth')",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "the statement's clause overrides the constraint's",
        setup: PK_REPLACE,
        steps: &[
            "INSERT OR ABORT INTO a VALUES (1, 'abort')",
            "INSERT OR IGNORE INTO a VALUES (1, 'ignore'), (3, 'three')",
            "INSERT OR FAIL INTO a VALUES (4, 'four'), (1, 'fail')",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "an UPSERT overrides the constraint's clause",
        setup: PK_REPLACE,
        steps: &[
            "INSERT INTO a VALUES (1, 'u') ON CONFLICT(id) DO UPDATE SET v = 'upserted'",
            "INSERT INTO a VALUES (1, 'n') ON CONFLICT DO NOTHING",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "UPDATE onto an existing key",
        setup: PK_REPLACE,
        steps: &[
            "INSERT INTO a VALUES (2, 'two')",
            "UPDATE a SET id = '1' WHERE id = '2'",
            "UPDATE OR ABORT a SET id = '9'",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "after main DDL reloads the schema",
        setup: PK_REPLACE,
        steps: &[
            "CREATE TABLE z(q)",
            "INSERT INTO a VALUES (1, 'after reload')",
        ],
        dump: A_ROWS,
    },
    Scenario {
        name: "UNIQUE ON CONFLICT IGNORE",
        setup: UNIQUE_IGNORE,
        steps: &[
            "INSERT INTO b VALUES (2, 1, 'dup'), (3, 3, 'three')",
            "INSERT INTO b VALUES (4, 1, 'dup')",
            "UPDATE b SET x = 1 WHERE k = 3",
        ],
        dump: B_ROWS,
    },
    Scenario {
        name: "UNIQUE ON CONFLICT FAIL",
        setup: UNIQUE_FAIL,
        steps: &[
            "INSERT INTO c VALUES (2, 2, 'two'), (3, 1, 'dup'), (4, 4, 'four')",
            "INSERT INTO c VALUES (5, 1, 'dup')",
        ],
        dump: C_ROWS,
    },
    Scenario {
        name: "UNIQUE ON CONFLICT ROLLBACK",
        setup: UNIQUE_ROLLBACK,
        steps: &[
            "INSERT INTO d VALUES (6, 1, 'dup')",
            "INSERT INTO d VALUES (7, 7, 'seven')",
        ],
        dump: D_ROWS,
    },
    Scenario {
        name: "a two-column UNIQUE ON CONFLICT REPLACE",
        setup: COMPOSITE_REPLACE,
        steps: &[
            "INSERT INTO e VALUES (1, 2, 'z')",
            "UPDATE e SET b = 2 WHERE c = 'x'",
            "INSERT INTO e VALUES (1, NULL, 'n1'), (1, NULL, 'n2')",
        ],
        dump: E_ROWS,
    },
    Scenario {
        name: "a NOCASE key ON CONFLICT REPLACE",
        setup: NOCASE_REPLACE,
        steps: &[
            "INSERT INTO f VALUES ('ANN', 2)",
            "INSERT INTO f VALUES ('bob', 3), ('BOB', 4)",
        ],
        dump: F_ROWS,
    },
    Scenario {
        name: "REPLACE beside a default UNIQUE",
        setup: REPLACE_BESIDE_ABORT,
        steps: &[
            "INSERT INTO g VALUES (3, 1, 2)",
            "INSERT INTO g VALUES (3, 1, 3)",
        ],
        dump: G_ROWS,
    },
    Scenario {
        name: "WITHOUT ROWID PRIMARY KEY ON CONFLICT REPLACE",
        setup: WITHOUT_ROWID_REPLACE,
        steps: &["INSERT INTO w VALUES ('1', 'new'), ('2', 'two')"],
        dump: W_ROWS,
    },
];

/// How a step reaches the engine.
#[derive(Clone, Copy, Debug)]
enum Entry {
    Query,
    Execute,
    Prepare,
}

fn with_temp(sql: &str, temp: bool) -> String {
    sql.replace("{T}", if temp { "TEMP " } else { "" })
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
    match conn.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|row| row.values().iter().map(value_text).collect())
            .collect(),
        Err(error) => vec![vec![format!("dump failed: {error}")]],
    }
}

#[test]
fn a_temp_tables_constraints_apply_their_own_conflict_clause() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut compared = 0;
        for scenario in SCENARIOS {
            for temp in [true, false] {
                for entry in [Entry::Query, Entry::Execute, Entry::Prepare] {
                    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
                    let conn = Connection::open(":memory:").await.expect("fsqlite open");
                    for &setup in scenario.setup {
                        let setup = with_temp(setup, temp);
                        stock.execute_batch(&setup).expect("stock setup");
                        conn.execute(&setup).await.expect("fsqlite setup");
                    }
                    let mut theirs = Vec::new();
                    let mut ours = Vec::new();
                    for &step in scenario.steps {
                        let step = with_temp(step, temp);
                        theirs.push(stock_result(&stock, &step));
                        ours.push(fsqlite_result(&conn, entry, &step).await);
                    }
                    let theirs = (theirs, stock_rows(&stock, scenario.dump));
                    let ours = (ours, fsqlite_rows(&conn, scenario.dump).await);
                    compared += 1;
                    if theirs != ours {
                        let table = if temp { "TEMP" } else { "main" };
                        differ.push(format!(
                            "{} ({table}, {entry:?})\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                            scenario.name
                        ));
                    }
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} of {compared} runs differ from stock {}:\n{}",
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
}

impl P {
    fn fsqlite(self) -> SqliteValue {
        match self {
            Self::I(value) => SqliteValue::Integer(value),
            Self::T(value) => SqliteValue::Text(value.into()),
        }
    }

    fn stock(self) -> rusqlite::types::Value {
        match self {
            Self::I(value) => rusqlite::types::Value::Integer(value),
            Self::T(value) => rusqlite::types::Value::Text(value.to_owned()),
        }
    }
}

struct BoundCase {
    setup: &'static [&'static str],
    sql: &'static str,
    /// Each row is one execution of the statement.
    rows: &'static [&'static [P]],
    dump: &'static str,
}

const BOUND_CASES: &[BoundCase] = &[
    BoundCase {
        setup: PK_REPLACE,
        sql: "INSERT INTO a VALUES (?1, ?2)",
        rows: &[
            &[P::I(1), P::T("new")],
            &[P::I(2), P::T("two")],
            &[P::I(1), P::T("third")],
        ],
        dump: A_ROWS,
    },
    BoundCase {
        setup: UNIQUE_IGNORE,
        sql: "INSERT INTO b VALUES (?1, ?2, ?3)",
        rows: &[
            &[P::I(2), P::I(1), P::T("dup")],
            &[P::I(3), P::I(3), P::T("three")],
            &[P::I(4), P::I(3), P::T("dup")],
        ],
        dump: B_ROWS,
    },
    BoundCase {
        setup: NOCASE_REPLACE,
        sql: "INSERT INTO f VALUES (?1, ?2)",
        rows: &[&[P::T("ANN"), P::I(2)], &[P::T("ann"), P::I(3)]],
        dump: F_ROWS,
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
fn bound_inserts_apply_the_constraints_conflict_clause() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        let mut compared = 0;
        for case in BOUND_CASES {
            for temp in [true, false] {
                for entry in [BoundEntry::Execute, BoundEntry::Query, BoundEntry::Prepared] {
                    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
                    let conn = Connection::open(":memory:").await.expect("fsqlite open");
                    for &setup in case.setup {
                        let setup = with_temp(setup, temp);
                        stock.execute_batch(&setup).expect("stock setup");
                        conn.execute(&setup).await.expect("fsqlite setup");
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
                        let params: Vec<SqliteValue> =
                            row.iter().copied().map(P::fsqlite).collect();
                        let result = match (entry, prepared.as_ref()) {
                            (BoundEntry::Prepared, Some(statement)) => {
                                statement.execute_with_params(&params).await.map(drop)
                            }
                            (BoundEntry::Query, _) => {
                                conn.query_with_params(case.sql, &params).await.map(drop)
                            }
                            _ => conn.execute_with_params(case.sql, &params).await.map(drop),
                        };
                        ours.push(
                            result.map_or_else(|error| error.to_string(), |()| "ok".to_owned()),
                        );
                    }
                    let theirs = (theirs, stock_rows(&stock, case.dump));
                    let ours = (ours, fsqlite_rows(&conn, case.dump).await);
                    compared += 1;
                    if theirs != ours {
                        let table = if temp { "TEMP" } else { "main" };
                        differ.push(format!(
                            "{} {:?} ({table}, {entry:?})\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                            case.sql, case.rows
                        ));
                    }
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
