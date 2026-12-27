//! bd-newim: a value that differs between two evaluations is evaluated once.
//!
//! The NEW and OLD rows of triggers, the foreign key checks and an upsert's
//! conflict plan are computed apart from the row the compiled program writes.
//! Each evaluated the statement's expressions again, so
//! `INSERT INTO c(t) VALUES (hex(randomblob(16)))` gave an AFTER INSERT
//! trigger another value than the one stored, `DELETE FROM c WHERE random() %
//! 2` fired its triggers for other rows than it deleted, and a random foreign
//! key was checked as one value and stored as another, which left orphans.
//!
//! `tick()` counts its own calls and is registered in both engines, so each
//! step compares the values themselves with stock's (rusqlite's bundled
//! SQLite), and the `SELECT tick()` that ends a script compares how often the
//! engines evaluated anything. Every script runs in memory and in a file,
//! one-shot and prepared.
//!
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use std::sync::atomic::{AtomicI64, Ordering};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::functions::FunctionFlags;
use rusqlite::types::ValueRef;

type Rows = Result<Vec<Vec<String>>, String>;

struct Script {
    name: &'static str,
    steps: &'static [&'static str],
    /// How many steps stock refuses, so a script cannot pass by failing
    /// everywhere, nor lose the refusal it is about.
    refused: usize,
}

const C: &str = "CREATE TABLE c(id INTEGER PRIMARY KEY, t, d DEFAULT (tick()), \
                 g TEXT AS ('g' || t) STORED)";
const LOG: &str = "CREATE TABLE log(ev, id, t, d, g)";
const AFTER_INSERT: &str = "CREATE TRIGGER ai AFTER INSERT ON c BEGIN \
                            INSERT INTO log VALUES ('ai', NEW.id, NEW.t, NEW.d, NEW.g); END";
const BEFORE_INSERT: &str = "CREATE TRIGGER bi BEFORE INSERT ON c BEGIN \
                             INSERT INTO log VALUES ('bi', NEW.id, NEW.t, NEW.d, NEW.g); END";
const AFTER_UPDATE: &str = "CREATE TRIGGER au AFTER UPDATE ON c BEGIN \
                            INSERT INTO log VALUES ('au', NEW.id, NEW.t, OLD.t, NEW.g); END";
const BEFORE_UPDATE: &str = "CREATE TRIGGER bu BEFORE UPDATE ON c BEGIN \
                             INSERT INTO log VALUES ('bu', NEW.id, NEW.t, OLD.t, NEW.g); END";
const AFTER_DELETE: &str = "CREATE TRIGGER ad AFTER DELETE ON c BEGIN \
                            INSERT INTO log VALUES ('ad', OLD.id, OLD.t, OLD.d, OLD.g); END";
const BEFORE_DELETE: &str = "CREATE TRIGGER bd BEFORE DELETE ON c BEGIN \
                             INSERT INTO log VALUES ('bd', OLD.id, OLD.t, OLD.d, OLD.g); END";
const TEN_ROWS: &str = "INSERT INTO c(id, t, d) VALUES (1, 'a', 0), (2, 'b', 0), (3, 'c', 0), \
                        (4, 'd', 0), (5, 'e', 0), (6, 'f', 0), (7, 'g', 0), (8, 'h', 0), \
                        (9, 'i', 0), (10, 'j', 0)";
const SEE_C: &str = "SELECT * FROM c";
const SEE_LOG: &str = "SELECT * FROM log";
const CALLS: &str = "SELECT tick()";

const TRIGGERS: &[Script] = &[
    Script {
        name: "insert_after",
        steps: &[
            C,
            LOG,
            AFTER_INSERT,
            "INSERT INTO c(t, d) VALUES (tick(), 0)",
            "INSERT INTO c(t) VALUES ('x')",
            "INSERT INTO c DEFAULT VALUES",
            "INSERT INTO c(id, t, d) VALUES (tick() * 100, 'y', 0)",
            "INSERT INTO c(t, d) VALUES (tick(), 0), (tick(), 0)",
            "INSERT INTO c(t) VALUES ('p'), ('q')",
            "INSERT INTO c(t, d) SELECT tick(), 0",
            "INSERT INTO c(t) SELECT 'r' UNION ALL SELECT 's'",
            "INSERT OR REPLACE INTO c(id, t, d) VALUES (1, tick(), 0)",
            "INSERT INTO c(t, d) VALUES (tick(), 0) RETURNING id, t, d, g",
            "WITH w(x) AS (SELECT 1) INSERT INTO c(t, d) VALUES (tick(), 0)",
            "INSERT INTO c(t, d) VALUES ((SELECT tick()), 0)",
            "INSERT INTO c(t, d) VALUES (max(tick(), 0) || CASE WHEN 1 THEN 'k' END, 0)",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "insert_before_and_after",
        steps: &[
            C,
            LOG,
            BEFORE_INSERT,
            AFTER_INSERT,
            "INSERT INTO c(id, t, d) VALUES (5, tick(), 0)",
            "INSERT INTO c(t) VALUES ('x')",
            "INSERT OR IGNORE INTO c(id, t, d) VALUES (5, tick(), 0)",
            "INSERT INTO c(id, t, d) VALUES (5, tick(), 0)",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 1,
    },
    Script {
        name: "insert_keys",
        steps: &[
            "CREATE TABLE u(id TEXT PRIMARY KEY, v)",
            "CREATE TABLE w(id TEXT PRIMARY KEY, v) WITHOUT ROWID",
            "CREATE TABLE seen(id, v)",
            "CREATE TRIGGER ut AFTER INSERT ON u BEGIN INSERT INTO seen VALUES (NEW.id, NEW.rowid); END",
            "CREATE TRIGGER wt AFTER INSERT ON w BEGIN INSERT INTO seen VALUES (NEW.id, NEW.v); END",
            "INSERT INTO u VALUES (tick(), 'x')",
            "INSERT INTO w VALUES (tick(), 'x')",
            "INSERT INTO u(rowid, id) VALUES (50, tick())",
            "SELECT rowid, * FROM u",
            "SELECT * FROM w",
            "SELECT * FROM seen",
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "update_after",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            AFTER_UPDATE,
            "UPDATE c SET t = tick() WHERE id = 1",
            "UPDATE c SET t = t || tick() WHERE id < 4",
            "UPDATE c SET (t, d) = (tick(), 'k') WHERE id = 4",
            "UPDATE c SET t = tick() WHERE id = 5 RETURNING id, t, g",
            "UPDATE c SET t = tick()",
            "UPDATE c SET id = 100 + tick() WHERE id = 6",
            "UPDATE c SET t = tick() || v FROM (SELECT 'z' AS v) WHERE id = 7",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "update_before",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            BEFORE_UPDATE,
            "UPDATE c SET t = tick() WHERE id = 1",
            "UPDATE c SET rowid = 200, t = tick() WHERE id = 2",
            "UPDATE c SET t = tick() WHERE id > 7",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "update_picks_its_rows_once",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            BEFORE_UPDATE,
            AFTER_UPDATE,
            "UPDATE c SET t = 'new' WHERE tick() % 2 = 0",
            "SELECT changes()",
            "UPDATE c SET t = 'one' WHERE id = 3 AND tick() % 2 = 0",
            "SELECT changes()",
            "UPDATE c SET t = 'one' WHERE id = 3 AND tick() % 2 = 0",
            "SELECT changes()",
            "UPDATE c SET t = 'none' WHERE tick() < 0",
            "SELECT changes()",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "delete_after_picks_its_rows_once",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            AFTER_DELETE,
            "DELETE FROM c WHERE tick() % 2 = 0",
            "SELECT changes()",
            "DELETE FROM c WHERE id = 3 AND tick() % 2 = 0",
            "SELECT changes()",
            "DELETE FROM c WHERE id = 3 AND tick() % 2 = 0",
            "SELECT changes()",
            "DELETE FROM c WHERE tick() < 0",
            "SELECT changes()",
            "DELETE FROM c WHERE tick() % 3 = 0 RETURNING id, t",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "delete_before_picks_its_rows_once",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            BEFORE_DELETE,
            "DELETE FROM c WHERE tick() % 2 = 0",
            "SELECT changes()",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "upsert",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            AFTER_INSERT,
            BEFORE_UPDATE,
            AFTER_UPDATE,
            "INSERT INTO c(id, t, d) VALUES (1, 'q', 0) ON CONFLICT(id) DO UPDATE SET t = tick()",
            "INSERT INTO c(id, t, d) VALUES (2, tick(), 0) \
             ON CONFLICT(id) DO UPDATE SET t = excluded.t, d = excluded.t",
            "INSERT INTO c(id, t, d) VALUES (3, 'q', 0) \
             ON CONFLICT(id) DO UPDATE SET t = 'even' WHERE tick() % 2 = 0",
            "INSERT INTO c(id, t, d) VALUES (3, 'q', 0) \
             ON CONFLICT(id) DO UPDATE SET t = 'even' WHERE tick() % 2 = 0",
            "INSERT INTO c(id, t, d) VALUES (4, 'q', 0) \
             ON CONFLICT(id) DO UPDATE SET (t, d) = (tick(), 'k') RETURNING id, t, d",
            "INSERT INTO c(id, t, d) VALUES (40, tick(), 0) ON CONFLICT(id) DO UPDATE SET t = 'no'",
            "INSERT INTO c(id, t, d) VALUES (5, tick(), 0) ON CONFLICT(id) DO NOTHING",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "statements_in_a_trigger_body",
        steps: &[
            C,
            LOG,
            TEN_ROWS,
            AFTER_INSERT,
            AFTER_UPDATE,
            AFTER_DELETE,
            "CREATE TABLE a(x)",
            "CREATE TRIGGER ta AFTER INSERT ON a BEGIN \
             INSERT INTO c(t, d) VALUES (NEW.x || tick(), 0); \
             UPDATE c SET t = tick() WHERE id = NEW.x; \
             DELETE FROM c WHERE id > 5 AND id < 8 AND tick() % 2 = 0; END",
            "INSERT INTO a VALUES (1)",
            "INSERT INTO a VALUES (2), (3)",
            "INSERT INTO a SELECT id FROM c WHERE id < 3",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "temp_table",
        steps: &[
            "CREATE TEMP TABLE c(id INTEGER PRIMARY KEY, t UNIQUE, d DEFAULT (tick()))",
            "CREATE TEMP TABLE log(ev, id, t, d)",
            "CREATE TEMP TRIGGER ai AFTER INSERT ON c BEGIN \
             INSERT INTO log VALUES ('ai', NEW.id, NEW.t, NEW.d); END",
            "CREATE TEMP TRIGGER au AFTER UPDATE ON c BEGIN \
             INSERT INTO log VALUES ('au', NEW.id, NEW.t, NEW.d); END",
            "INSERT INTO c(t, d) VALUES (tick(), 0)",
            "INSERT INTO c(t) VALUES ('x')",
            "UPDATE c SET d = tick()",
            "INSERT INTO c(id, t, d) VALUES (1, 'y', 0) ON CONFLICT(id) DO UPDATE SET d = tick()",
            SEE_C,
            SEE_LOG,
            CALLS,
        ],
        refused: 0,
    },
];

const FOREIGN_KEYS: &[Script] = &[
    Script {
        name: "child_keys",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (0), (1)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, x DEFAULT (tick() % 3) REFERENCES p(id))",
            // Two of three keys exist, so checking one value and storing the
            // next lets every third one through.
            "INSERT INTO c(x) VALUES (tick() % 3)",
            "INSERT INTO c(x) VALUES (tick() % 3)",
            "INSERT INTO c(x) VALUES (tick() % 3)",
            "INSERT INTO c(x) VALUES (tick() % 3)",
            "INSERT INTO c(id) VALUES (20)",
            "INSERT INTO c(id) VALUES (21)",
            "INSERT INTO c DEFAULT VALUES",
            "INSERT INTO c(x) VALUES (tick() % 3), (tick() % 3)",
            "INSERT INTO c(x) VALUES (tick() % 3), (tick() % 3)",
            "INSERT INTO c(id) VALUES (30), (31)",
            "SELECT * FROM c",
            "UPDATE c SET x = tick() % 3 WHERE id = 1",
            "UPDATE c SET x = tick() % 3 WHERE id = 1",
            "UPDATE c SET x = tick() % 3 WHERE id = 1",
            "UPDATE c SET x = tick() % 3",
            "INSERT INTO c VALUES (1, 0) ON CONFLICT(id) DO UPDATE SET x = tick() % 3",
            "INSERT INTO c VALUES (1, 0) ON CONFLICT(id) DO UPDATE SET x = tick() % 3",
            "INSERT INTO c VALUES (1, 0) ON CONFLICT(id) DO UPDATE SET x = tick() % 3",
            "SELECT * FROM c",
            "SELECT count(*) FROM pragma_foreign_key_check",
            CALLS,
        ],
        refused: 7,
    },
    Script {
        name: "parent_keys",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY, k UNIQUE)",
            "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
            "CREATE TABLE c(k REFERENCES p(k) ON UPDATE CASCADE ON DELETE CASCADE)",
            "INSERT INTO c VALUES ('a'), ('b'), ('c'), ('d')",
            "UPDATE p SET k = tick() WHERE id = 1",
            "INSERT INTO p VALUES (2, 'z') ON CONFLICT(id) DO UPDATE SET k = tick()",
            "INSERT INTO p VALUES (3, tick()) ON CONFLICT(id) DO UPDATE SET k = excluded.k",
            "SELECT * FROM p",
            "SELECT * FROM c",
            "DELETE FROM p WHERE tick() % 2 = 0",
            "SELECT * FROM p",
            "SELECT * FROM c",
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "held_parent_rows",
        steps: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3), (4), (5), (6)",
            "CREATE TABLE c(x REFERENCES p(id))",
            "INSERT INTO c VALUES (1), (3), (5)",
            // Row n sees n + (calls before): only the free rows go.
            "DELETE FROM p WHERE tick() % 2 = 0",
            "SELECT * FROM p",
            "SELECT tick()",
            "INSERT INTO p VALUES (2), (4), (6)",
            "DELETE FROM p WHERE tick() % 2 = 0",
            "SELECT * FROM p",
            "DELETE FROM p WHERE id = 5 AND tick() < 0",
            "SELECT changes()",
            "SELECT count(*) FROM pragma_foreign_key_check",
            CALLS,
        ],
        refused: 1,
    },
];

const TWELVE_ROWS: &str = "INSERT INTO t(id, a, c) VALUES (1, 1, 1), (2, 2, 2), (3, 3, 3), \
                           (4, 4, 4), (5, 1, 5), (6, 2, 6), (7, 3, 7), (8, 4, 8), (9, 1, 9), \
                           (10, 2, 10), (11, 3, 11), (12, 9, 12)";

/// A WHERE is tested once for a row, whatever the row comes from: a join, a
/// subquery, a compound, a window or a table function. A second test of
/// `tick() % 2 = 0` calls it more often than stock does and keeps other rows.
const FILTERS: &[Script] = &[
    Script {
        name: "filters_over_joins",
        steps: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a, c)",
            TWELVE_ROWS,
            "CREATE TABLE d(x INTEGER PRIMARY KEY, y)",
            "INSERT INTO d VALUES (1, 'one'), (2, 'two'), (3, 'three'), (4, 'four')",
            "SELECT count(*) FROM t LEFT JOIN d ON d.x = t.a WHERE tick() % 2 = 0",
            CALLS,
            "SELECT t.id, d.y FROM t LEFT JOIN d ON d.x = t.a WHERE tick() % 3 = 0 ORDER BY t.id",
            CALLS,
            "SELECT d.y, count(*), sum(t.id) FROM t LEFT JOIN d ON d.x = t.a \
             WHERE tick() % 2 = 0 GROUP BY d.y ORDER BY d.y",
            CALLS,
            // Terms that read the outer table, and one ahead of the call. Stock tests
            // them before it looks for the partner, so each row has one here.
            "INSERT INTO d VALUES (9, 'nine')",
            "SELECT count(*), sum(t.id) FROM t CROSS JOIN d ON d.x = t.a \
             WHERE (tick() + t.c * 0) % 2 = 0",
            CALLS,
            "SELECT count(*), sum(t.id) FROM t LEFT JOIN d ON d.x = t.a \
             WHERE t.c > 4 AND (tick() + t.c * 0) % 2 = 0",
            CALLS,
            "CREATE TABLE s AS SELECT t.id, d.y FROM t LEFT JOIN d ON d.x = t.a \
             WHERE tick() % 2 = 0",
            "SELECT * FROM s",
            CALLS,
            "INSERT INTO s SELECT t.id, d.y FROM t LEFT JOIN d ON d.x = t.a WHERE tick() % 5 = 0",
            "SELECT * FROM s",
            CALLS,
        ],
        refused: 0,
    },
    Script {
        name: "filters_over_other_sources",
        steps: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a, c)",
            TWELVE_ROWS,
            "SELECT count(*), sum(id) FROM (SELECT id FROM t LIMIT 10) WHERE tick() % 2 = 0",
            CALLS,
            "SELECT id FROM (SELECT id FROM t LIMIT 11) WHERE tick() % 3 = 0",
            CALLS,
            "SELECT count(*), sum(k) FROM (SELECT id AS k FROM t UNION ALL SELECT 100) \
             WHERE tick() % 2 = 0",
            CALLS,
            "SELECT count(*), sum(r) FROM (SELECT row_number() OVER (ORDER BY c) AS r FROM t) \
             WHERE tick() % 2 = 0",
            CALLS,
            "SELECT count(*), sum(value) FROM json_each('[1, 2, 3, 4, 5, 6, 7]') \
             WHERE tick() % 2 = 0",
            CALLS,
            "SELECT value FROM json_each('[1, 2, 3, 4, 5, 6, 7, 8, 9]') WHERE tick() % 4 = 0",
            CALLS,
            "SELECT count(*), sum(n) FROM (SELECT a, count(*) AS n FROM t GROUP BY a) \
             WHERE tick() % 2 = 0",
            CALLS,
        ],
        refused: 0,
    },
];

/// The built-in functions, whose values no test can predict: what the
/// observers saw is compared with what is stored.
const BUILT_INS: &[Script] = &[Script {
    name: "built_ins",
    steps: &[
        "CREATE TABLE c(id INTEGER PRIMARY KEY, t, d DEFAULT (hex(randomblob(8))))",
        "CREATE TABLE log(id, t, d)",
        "CREATE TRIGGER ai AFTER INSERT ON c BEGIN \
         INSERT INTO log VALUES (NEW.id, NEW.t, NEW.d); END",
        "CREATE TRIGGER au AFTER UPDATE ON c BEGIN \
         UPDATE log SET t = NEW.t, d = NEW.d WHERE id = NEW.id; END",
        "CREATE TRIGGER ad AFTER DELETE ON c BEGIN DELETE FROM log WHERE id = OLD.id; END",
        "INSERT INTO c(t) VALUES (random())",
        "INSERT INTO c(t) VALUES (hex(randomblob(8)))",
        "INSERT INTO c(t) VALUES (random()), (random()), (random()), (random())",
        "INSERT INTO c(t) SELECT random() FROM c, c",
        "UPDATE c SET t = random() WHERE id < 5",
        "SELECT count(*), sum(c.t IS log.t AND c.d IS log.d) FROM c JOIN log USING (id)",
        "DELETE FROM c WHERE random() % 2 = 0",
        "SELECT (SELECT count(*) FROM c) - (SELECT count(*) FROM log), \
         (SELECT count(*) FROM c JOIN log USING (id)) - (SELECT count(*) FROM c)",
        // Not random, but another value once a row or a trigger has changed
        // something.
        "INSERT INTO c(id, t) VALUES (1000, last_insert_rowid() > 0)",
        "INSERT INTO c(id, t) VALUES (1001, last_insert_rowid())",
        "UPDATE c SET t = changes() WHERE id = 1000",
        "SELECT c.id, c.t, log.t FROM c JOIN log USING (id) WHERE c.id >= 1000",
    ],
    refused: 0,
}];

struct Tick(AtomicI64);

impl fsqlite_func::ScalarFunction for Tick {
    fn invoke(&self, _args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        Ok(SqliteValue::Integer(
            self.0.fetch_add(1, Ordering::Relaxed) + 1,
        ))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "tick"
    }
}

async fn open_frank(target: &str) -> Connection {
    let conn = Connection::open(target).await.unwrap();
    conn.register_nondeterministic_scalar_function(Tick(AtomicI64::new(0)));
    conn
}

fn open_stock() -> rusqlite::Connection {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
    let calls = AtomicI64::new(0);
    conn.create_scalar_function("tick", 0, FunctionFlags::SQLITE_UTF8, move |_| {
        Ok(calls.fetch_add(1, Ordering::Relaxed) + 1)
    })
    .unwrap();
    conn
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn render_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(text) => format!("'{text}'"),
        SqliteValue::Blob(bytes) => format!("x'{}'", hex(bytes)),
    }
}

fn render_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(bytes) => format!("'{}'", String::from_utf8_lossy(bytes)),
        ValueRef::Blob(bytes) => format!("x'{}'", hex(bytes)),
    }
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.contains(" RETURNING ")
}

fn stock_step(conn: &rusqlite::Connection, sql: &str, params: &[&str]) -> Rows {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params))?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(
                (0..width)
                    .map(|i| render_r(row.get_ref_unwrap(i)))
                    .collect(),
            );
        }
        Ok(out)
    };
    let rows = run().map_err(|error| match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    });
    // A PRAGMA that sets a value answers nothing in one engine or the other.
    if returns_rows(sql) {
        rows
    } else {
        rows.map(|_| Vec::new())
    }
}

async fn frank_step(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let result = match (prepared && !sql.starts_with("PRAGMA"), returns_rows(sql)) {
        (false, true) => conn.query(sql).await,
        (false, false) => conn.execute(sql).await.map(|_| Vec::new()),
        (true, rows) => match conn.prepare(sql).await {
            Ok(statement) if rows => statement.query().await,
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        },
    };
    render_rows(result)
}

fn render_rows(result: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>) -> Rows {
    result
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(render_f).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

fn assert_no_differences(diffs: &[String]) {
    assert!(
        diffs.is_empty(),
        "{} difference(s) from stock:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

/// Run every script in both engines and list each step that answers
/// differently.
fn assert_scripts_match_stock(scripts: &[Script]) {
    let dir = tempfile::tempdir().unwrap();
    let mut diffs = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for script in scripts {
            let stock = open_stock();
            let expected: Vec<Rows> = script
                .steps
                .iter()
                .map(|sql| stock_step(&stock, sql, &[]))
                .collect();
            let refused = expected.iter().filter(|step| step.is_err()).count();
            assert_eq!(
                refused, script.refused,
                "{}: stock's refusals moved: {expected:?}",
                script.name
            );
            for (target, prepared) in [
                (":memory:".to_owned(), false),
                (":memory:".to_owned(), true),
                (
                    format!("{}/{}-0.db", dir.path().display(), script.name),
                    false,
                ),
                (
                    format!("{}/{}-1.db", dir.path().display(), script.name),
                    true,
                ),
            ] {
                let conn = open_frank(&target).await;
                for (sql, expected) in script.steps.iter().zip(&expected) {
                    let got = frank_step(&conn, sql, prepared).await;
                    if got != *expected {
                        diffs.push(format!(
                            "{} (file {}, prepared {prepared}) `{sql}`:\n  fsqlite {got:?}\n  stock   {expected:?}",
                            script.name,
                            target != ":memory:",
                        ));
                    }
                }
            }
        }
    });
    assert_no_differences(&diffs);
}

#[test]
fn triggers_see_the_values_and_rows_the_statement_writes() {
    assert_scripts_match_stock(TRIGGERS);
}

#[test]
fn foreign_keys_check_the_values_and_rows_the_statement_writes() {
    assert_scripts_match_stock(FOREIGN_KEYS);
}

#[test]
fn a_filter_tests_each_row_once() {
    assert_scripts_match_stock(FILTERS);
}

/// Where a row of the outer table has several partners, a WHERE that reads no
/// table is tested once for each joined row. Stock tests it once for the outer
/// row, before it looks for the partners, and so keeps all of them or none.
#[test]
fn a_filter_over_a_join_to_many_tests_each_joined_row_once() {
    asupersync::test_utils::run_test(|| async {
        let conn = open_frank(":memory:").await;
        for sql in [
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a, c)",
            TWELVE_ROWS,
            "CREATE TABLE m(k, v)",
            "INSERT INTO m VALUES (1, 'a'), (1, 'b'), (2, 'c'), (2, 'd'), (2, 'e'), (4, 'f')",
        ] {
            conn.execute(sql).await.unwrap();
        }
        let joined = "SELECT count(*) FROM t LEFT JOIN m ON m.k = t.a WHERE tick() > 0";
        let rows = frank_step(&conn, joined, false).await;
        assert_eq!(rows, Ok(vec![vec!["21".to_owned()]]));
        // The call that asks is the 22nd.
        let calls = frank_step(&conn, CALLS, false).await;
        assert_eq!(calls, Ok(vec![vec!["22".to_owned()]]));
    });
}

#[test]
fn built_in_volatile_functions_are_evaluated_once() {
    assert_scripts_match_stock(BUILT_INS);
}

/// The one evaluation is bound as a parameter after the caller's own, which
/// keep their numbers in every part of the statement. One prepared statement
/// runs three times and evaluates anew each time.
#[test]
fn the_callers_parameters_keep_their_slots() {
    const STEPS: &[(&str, &[&str])] = &[
        (
            "INSERT INTO c(t, d) VALUES (?2 || tick(), ?1) RETURNING id, t, d, ?3",
            &["one", "two", "three"],
        ),
        (
            "INSERT INTO c(t) VALUES (?1) RETURNING t, d, ?2",
            &["one", "two"],
        ),
        (
            "INSERT INTO c(id, t, d) VALUES (1, ?1 || tick(), ?2) \
             ON CONFLICT(id) DO UPDATE SET t = excluded.t || tick() || ?3, d = ?4 \
             WHERE ?5 = 'yes' RETURNING t, d, ?6",
            &["one", "two", "three", "four", "yes", "six"],
        ),
        (
            "UPDATE c SET t = ?2 || tick(), d = ?1 WHERE id = ?3 RETURNING t, d, ?4",
            &["one", "two", "1", "four"],
        ),
        (
            "DELETE FROM c WHERE id > ?1 AND tick() % 2 = ?2 + 0 RETURNING id, ?3",
            &["1", "0", "three"],
        ),
    ];
    let mut diffs = Vec::new();
    asupersync::test_utils::run_test(|| async {
        let stock = open_stock();
        let conn = open_frank(":memory:").await;
        for sql in [C, LOG, AFTER_INSERT, AFTER_UPDATE, AFTER_DELETE] {
            stock.execute_batch(sql).unwrap();
            conn.execute(sql).await.unwrap();
        }
        for &(sql, params) in STEPS {
            let bound: Vec<SqliteValue> = params
                .iter()
                .map(|text| SqliteValue::Text((*text).into()))
                .collect();
            let statement = conn.prepare(sql).await.unwrap();
            for _ in 0..3 {
                let expected = stock_step(&stock, sql, params);
                assert!(expected.is_ok(), "stock runs `{sql}`: {expected:?}");
                let got = render_rows(statement.query_with_params(&bound).await);
                if got != expected {
                    diffs.push(format!(
                        "`{sql}`:\n  fsqlite {got:?}\n  stock   {expected:?}"
                    ));
                }
            }
        }
        for sql in [SEE_C, SEE_LOG, CALLS] {
            let expected = stock_step(&stock, sql, &[]);
            let got = frank_step(&conn, sql, false).await;
            if got != expected {
                diffs.push(format!(
                    "`{sql}`:\n  fsqlite {got:?}\n  stock   {expected:?}"
                ));
            }
        }
    });
    assert_no_differences(&diffs);
}
