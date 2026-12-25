#![recursion_limit = "512"]

//! bd-u7sv8: trigger parity gaps against stock SQLite.
//!
//! - A trigger's NEW row is assembled from the statement's values (an
//!   INSERT's row, or the OLD row with the SET applied), so its generated
//!   columns read NULL in INSERT triggers and kept the OLD values in UPDATE
//!   triggers. Stock computes them from the new base columns, VIRTUAL and
//!   STORED alike, before any trigger reads NEW.
//! - bd-qcjpc: an UPDATE or DELETE went back to its WHERE after its BEFORE
//!   triggers, so a trigger that changed the row, or a table the WHERE reads,
//!   made it lose the row, and one that moved the row made it change that row
//!   under its new key. Stock finds the row again by its old key alone.
//! - bd-y2qch: a DO UPDATE was worked out twice, for its triggers and foreign
//!   keys and by the program that wrote the row, and the two disagreed on
//!   rowids, automatic ids and rows a BEFORE UPDATE trigger touched. TEMP
//!   tables had a third evaluator.
//!
//! Every case is compared against stock SQLite (rusqlite), in memory and
//! file-backed.

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

const SCHEMA: &str = "\
CREATE TABLE g(id INTEGER PRIMARY KEY, a INTEGER, s TEXT, \
    b INTEGER GENERATED ALWAYS AS (a * 10) VIRTUAL, \
    c TEXT GENERATED ALWAYS AS ('c' || a) STORED, \
    d GENERATED ALWAYS AS (b + 1) VIRTUAL, \
    e TEXT GENERATED ALWAYS AS (a + 0.5) STORED, \
    j GENERATED ALWAYS AS (json_object('s', s, 'b', b)) VIRTUAL);\
CREATE TABLE log(seq INTEGER PRIMARY KEY, msg);\
CREATE TRIGGER g_bi BEFORE INSERT ON g BEGIN INSERT INTO log(msg) VALUES \
    ('bi ' || quote(NEW.a) || ' ' || quote(NEW.b) || ' ' || quote(NEW.c) || ' ' || quote(NEW.d) \
     || ' ' || quote(NEW.e) || ' ' || NEW.j); END;\
CREATE TRIGGER g_ai AFTER INSERT ON g BEGIN INSERT INTO log(msg) VALUES \
    ('ai ' || quote(NEW.a) || ' ' || quote(NEW.b) || ' ' || quote(NEW.c) || ' ' || quote(NEW.d) \
     || ' ' || quote(NEW.e) || ' ' || NEW.j); END;\
CREATE TRIGGER g_bu BEFORE UPDATE ON g BEGIN INSERT INTO log(msg) VALUES \
    ('bu ' || quote(OLD.b) || '>' || quote(NEW.b) || ' ' || quote(OLD.c) || '>' || quote(NEW.c) \
     || ' ' || quote(NEW.d) || ' ' || quote(NEW.e) || ' ' || NEW.j); END;\
CREATE TRIGGER g_au AFTER UPDATE ON g BEGIN INSERT INTO log(msg) VALUES \
    ('au ' || quote(OLD.b) || '>' || quote(NEW.b) || ' ' || quote(OLD.c) || '>' || quote(NEW.c) \
     || ' ' || quote(NEW.d) || ' ' || quote(NEW.e) || ' ' || NEW.j); END;\
CREATE TRIGGER g_ad AFTER DELETE ON g BEGIN INSERT INTO log(msg) VALUES \
    ('ad ' || quote(OLD.b) || ' ' || quote(OLD.c) || ' ' || quote(OLD.d) || ' ' || OLD.j); END;\
CREATE TRIGGER g_bu_when BEFORE UPDATE OF a ON g WHEN NEW.b > 1000 BEGIN \
    INSERT INTO log(msg) VALUES ('when ' || NEW.id || ' ' || NEW.b); END;\
CREATE TABLE src(k INTEGER PRIMARY KEY, delta INTEGER);\
INSERT INTO src VALUES (1, 5), (3, 7);";

const STATEMENTS: &[&str] = &[
    "INSERT INTO g(id, a, s) VALUES (1, 5, 'x')",
    "INSERT INTO g(id, a, s) VALUES (2, 6, 'y'), (3, 7, 'z')",
    "INSERT INTO g(id, a, s) SELECT k + 10, delta, 'src' FROM src",
    "UPDATE g SET a = a + 1 WHERE id = 1",
    "UPDATE g SET a = a + 100",
    "UPDATE g SET s = s || '!' WHERE id = 2",
    "UPDATE g SET a = g.a + src.delta FROM src WHERE src.k = g.id",
    "INSERT INTO g(id, a, s) VALUES (2, 9, 'dup') ON CONFLICT(id) DO UPDATE SET a = excluded.a * 2",
    "INSERT OR REPLACE INTO g(id, a, s) VALUES (3, 1, 'replaced')",
    "DELETE FROM g WHERE id = 2",
    "DELETE FROM g WHERE id > 10",
];

const DUMPS: &[&str] = &[
    "SELECT seq, msg FROM log ORDER BY seq",
    "SELECT id, a, s, b, c, d, e, j FROM g ORDER BY id",
];

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Integer(v) => format!("i:{v}"),
        SqliteValue::Float(v) => format!("f:{v}"),
        SqliteValue::Text(v) => format!("t:{v}"),
        SqliteValue::Blob(v) => format!("b:{:?}", v.to_vec()),
        SqliteValue::Null => "null".to_owned(),
    }
}

fn render_rusqlite(value: rusqlite::types::ValueRef<'_>) -> String {
    match value {
        rusqlite::types::ValueRef::Integer(v) => format!("i:{v}"),
        rusqlite::types::ValueRef::Real(v) => format!("f:{v}"),
        rusqlite::types::ValueRef::Text(v) => format!("t:{}", String::from_utf8_lossy(v)),
        rusqlite::types::ValueRef::Blob(v) => format!("b:{v:?}"),
        rusqlite::types::ValueRef::Null => "null".to_owned(),
    }
}

fn render_rows(rows: &[Row]) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(render_fsqlite)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect()
}

fn stock_transcript() -> Vec<String> {
    let conn = rusqlite::Connection::open_in_memory().expect("stock open");
    conn.execute_batch(SCHEMA).expect("stock schema");
    let query = |sql: &str| -> Result<Vec<String>, String> {
        let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
        let width = stmt.column_count();
        let mut rows = stmt.query([]).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            out.push(
                (0..width)
                    .map(|i| render_rusqlite(row.get_ref(i).expect("stock cell")))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
        Ok(out)
    };
    let mut transcript = Vec::new();
    for sql in STATEMENTS {
        let outcome = match query(sql) {
            Ok(rows) => format!("ok {rows:?}"),
            Err(message) => format!("error:{message}"),
        };
        transcript.push(format!("{sql} => {outcome}"));
    }
    for sql in DUMPS {
        transcript.push(format!("{sql} => {:?}", query(sql).expect("stock dump")));
    }
    transcript
}

async fn fsqlite_transcript(conn: &Connection) -> Vec<String> {
    conn.execute_batch(SCHEMA).await.expect("schema");
    let mut transcript = Vec::new();
    for sql in STATEMENTS {
        let outcome = match conn.query(sql).await {
            Ok(rows) => format!("ok {:?}", render_rows(&rows)),
            Err(error) => format!("error:{error}"),
        };
        transcript.push(format!("{sql} => {outcome}"));
    }
    for sql in DUMPS {
        let rows = conn.query(sql).await.expect("dump");
        transcript.push(format!("{sql} => {:?}", render_rows(&rows)));
    }
    transcript
}

fn assert_matches_stock(label: &str, got: &[String], want: &[String]) {
    for (line, (got, want)) in got.iter().zip(want).enumerate() {
        assert_eq!(got, want, "bd-u7sv8 {label} parity line {line}");
    }
    assert_eq!(got.len(), want.len(), "bd-u7sv8 {label} transcript length");
}

#[test]
fn trigger_new_generated_columns_match_stock_in_memory() {
    let expected = stock_transcript();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(":memory:").await.expect("open");
        let got = fsqlite_transcript(&conn).await;
        assert_matches_stock("in-memory", &got, &expected);
    });
}

#[test]
fn trigger_new_generated_columns_match_stock_file_backed() {
    let expected = stock_transcript();
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("u7sv8.db");
    let path_str = path.to_str().expect("utf-8 path").to_owned();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(&path_str).await.expect("open");
        let got = fsqlite_transcript(&conn).await;
        assert_matches_stock("file-backed", &got, &expected);
    });
    let checked = rusqlite::Connection::open(&path).expect("stock open of fsqlite file");
    let verdict: String = checked
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok", "stock integrity_check of the fsqlite file");
}

struct Scenario {
    name: &'static str,
    setup: &'static str,
    statements: &'static [&'static str],
    dumps: &'static [&'static str],
}

const RETURNING_AND_TRIGGER_SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "insert_correlated_returning_rowid",
        setup: "\
            CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
            INSERT INTO k VALUES (1, 'one'), (2, 'two'), (3, 'three');\
            CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);\
            CREATE VIEW vk AS SELECT g, label FROM k WHERE g > 0;",
        statements: &[
            "INSERT INTO u VALUES (10, 1), (20, 2) RETURNING id, (SELECT label FROM k WHERE k.g = u.g)",
            "INSERT INTO u VALUES (30, 3) RETURNING id, (SELECT label FROM vk WHERE vk.g = u.g)",
            "INSERT INTO u VALUES (40, 1), (50, 2) RETURNING id, (SELECT count(*) FROM u AS x WHERE x.id <= u.id)",
            "INSERT INTO u SELECT g + 100, g FROM k ORDER BY g RETURNING id, (SELECT label FROM k AS x WHERE x.g = u.g)",
        ],
        dumps: &["SELECT id, g FROM u ORDER BY id"],
    },
    Scenario {
        name: "insert_correlated_returning_without_rowid",
        setup: "\
            CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
            INSERT INTO k VALUES (1, 'one'), (2, 'two');\
            CREATE TABLE u(id INTEGER NOT NULL PRIMARY KEY, g INTEGER) WITHOUT ROWID;",
        statements: &[
            "INSERT INTO u VALUES (10, 1), (20, 2) RETURNING id, (SELECT label FROM k WHERE k.g = u.g), (SELECT count(*) FROM u AS x WHERE x.id <= u.id)",
        ],
        dumps: &["SELECT id, g FROM u ORDER BY id"],
    },
    Scenario {
        name: "insert_before_after_trigger_returning_subqueries",
        setup: "\
            CREATE TABLE log(x INTEGER);\
            CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);\
            CREATE TRIGGER bi BEFORE INSERT ON u BEGIN INSERT INTO log VALUES (NEW.id); END;\
            CREATE TRIGGER ai AFTER INSERT ON u BEGIN INSERT INTO log VALUES (-NEW.id); END;",
        statements: &[
            "INSERT INTO u VALUES (10, 1), (20, 2) RETURNING id, (SELECT count(*) FROM log), (SELECT count(*) FROM log WHERE log.x = u.id)",
            "INSERT INTO u VALUES (30, 3), (40, 4) RETURNING id, (SELECT total_changes()), (SELECT last_insert_rowid())",
        ],
        dumps: &[
            "SELECT id, g FROM u ORDER BY id",
            "SELECT x FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "insert_no_trigger_fromless_stateful_returning_subqueries",
        setup: "CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);",
        statements: &[
            "INSERT INTO u VALUES (10, 1), (20, 2) RETURNING id, (SELECT last_insert_rowid()), (SELECT total_changes()), (SELECT changes())",
            "INSERT INTO u VALUES (30, 3), (40, 4) RETURNING id, last_insert_rowid(), total_changes(), changes()",
            "INSERT OR IGNORE INTO u VALUES (10, 99), (50, 5) RETURNING id, last_insert_rowid()",
            "INSERT INTO u VALUES (10, 88) ON CONFLICT(id) DO UPDATE SET g = 88 RETURNING id, last_insert_rowid()",
        ],
        dumps: &["SELECT id, g FROM u ORDER BY id"],
    },
    Scenario {
        name: "insert_upsert_and_replace_returning_subqueries_with_triggers",
        setup: "\
            CREATE TABLE log(tag TEXT, val INTEGER);\
            CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
            INSERT INTO k VALUES (1, 'one'), (2, 'two'), (9, 'nine');\
            CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);\
            INSERT INTO u VALUES (10, 1), (20, 2);\
            CREATE TRIGGER bi BEFORE INSERT ON u BEGIN INSERT INTO log VALUES ('bi', NEW.g); END;\
            CREATE TRIGGER bu BEFORE UPDATE ON u BEGIN INSERT INTO log VALUES ('bu', NEW.g); END;\
            CREATE TRIGGER bd BEFORE DELETE ON u BEGIN INSERT INTO log VALUES ('bd', OLD.g); END;",
        statements: &[
            "INSERT INTO u VALUES (10, 2) ON CONFLICT(id) DO UPDATE SET g = 9 RETURNING id, (SELECT label FROM k WHERE k.g = u.g), (SELECT count(*) FROM log)",
            "INSERT OR REPLACE INTO u VALUES (20, 1) RETURNING id, (SELECT label FROM k WHERE k.g = u.g), (SELECT count(*) FROM log)",
        ],
        dumps: &[
            "SELECT id, g FROM u ORDER BY id",
            "SELECT tag, val FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "insert_generated_column_correlated_and_before_trigger_returning",
        setup: "\
            CREATE TABLE log(x INTEGER);\
            CREATE TABLE k(g INTEGER PRIMARY KEY, label TEXT);\
            INSERT INTO k VALUES (50, 'fifty'), (60, 'sixty');\
            CREATE TABLE g(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER GENERATED ALWAYS AS (a * 10) VIRTUAL, c TEXT GENERATED ALWAYS AS ('c' || a) STORED);\
            CREATE TRIGGER bi BEFORE INSERT ON g BEGIN INSERT INTO log VALUES (NEW.b); END;",
        statements: &[
            "INSERT INTO g(id, a) VALUES (1, 5), (2, 6) RETURNING id, b, c, (SELECT label FROM k WHERE k.g = g.b), (SELECT count(*) FROM log)",
        ],
        dumps: &[
            "SELECT id, a, b, c FROM g ORDER BY id",
            "SELECT x FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "update_and_delete_before_triggers_returning_subqueries_and_with_cte",
        setup: "\
            CREATE TABLE log(x INTEGER);\
            CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);\
            INSERT INTO u VALUES (10, 1), (20, 2), (30, 3);\
            CREATE TRIGGER bu BEFORE UPDATE ON u BEGIN INSERT INTO log VALUES (NEW.id); END;\
            CREATE TRIGGER bd BEFORE DELETE ON u BEGIN INSERT INTO log VALUES (-OLD.id); END;",
        statements: &[
            "UPDATE u SET g = g + 1 WHERE id IN (10, 20) RETURNING id, (SELECT total_changes()), (SELECT last_insert_rowid()), (SELECT count(*) FROM log)",
            "WITH c(x) AS (SELECT 100) UPDATE u SET g = (SELECT x FROM c) WHERE id IN (10, 20) RETURNING id, (SELECT count(*) FROM log)",
            "WITH c(x) AS (SELECT 20) DELETE FROM u WHERE id <= (SELECT x FROM c) RETURNING id, (SELECT count(*) FROM log)",
            "DELETE FROM u WHERE id = 30 RETURNING id, (SELECT count(*) FROM log), (SELECT total_changes())",
        ],
        dumps: &[
            "SELECT id, g FROM u ORDER BY id",
            "SELECT x FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "delete_before_and_after_trigger_last_insert_rowid",
        setup: "\
            CREATE TABLE aux(a INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);\
            CREATE TABLE log(tag TEXT, lid INTEGER);\
            CREATE TABLE u(id INTEGER PRIMARY KEY, g INTEGER);\
            INSERT INTO u VALUES (10, 1), (20, 2), (30, 3);\
            CREATE TRIGGER bd BEFORE DELETE ON u BEGIN \
                INSERT INTO log VALUES ('bd1', last_insert_rowid()); \
                INSERT INTO aux(v) VALUES ('bd' || OLD.id); \
                INSERT INTO log VALUES ('bd2', last_insert_rowid()); \
            END;\
            CREATE TRIGGER ad AFTER DELETE ON u BEGIN \
                INSERT INTO log VALUES ('ad1', last_insert_rowid()); \
                INSERT INTO aux(v) VALUES ('ad' || OLD.id); \
                INSERT INTO log VALUES ('ad2', last_insert_rowid()); \
            END;",
        statements: &[
            "DELETE FROM u WHERE id = 10",
            "DELETE FROM u WHERE id IN (20, 30)",
        ],
        dumps: &[
            "SELECT tag, lid FROM log ORDER BY rowid",
            "SELECT a, v FROM aux ORDER BY a",
            "SELECT last_insert_rowid()",
        ],
    },
];

/// The values of a scenario statement: its parameter `?N` is bound to N.
fn bound_values(sql: &str) -> std::ops::RangeInclusive<i64> {
    let highest = sql
        .split('?')
        .skip(1)
        .filter_map(|rest| rest.chars().next()?.to_digit(10))
        .max();
    1..=i64::from(highest.unwrap_or(0))
}

fn run_stock_scenario(scenario: &Scenario, setup: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open_in_memory().expect("stock open");
    conn.execute_batch(setup).expect("stock setup");
    let query = |sql: &str| -> Result<Vec<String>, String> {
        let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
        let width = stmt.column_count();
        let mut rows = stmt
            .query(rusqlite::params_from_iter(bound_values(sql)))
            .map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().map_err(|e| e.to_string())? {
            out.push(
                (0..width)
                    .map(|i| render_rusqlite(row.get_ref(i).expect("stock cell")))
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
        Ok(out)
    };
    let mut out = Vec::new();
    for sql in scenario.statements {
        let res = match query(sql) {
            Ok(rows) => format!("ok {rows:?}"),
            Err(err) => format!("err:{err}"),
        };
        out.push(format!("{sql} => {res}"));
    }
    for sql in scenario.dumps {
        out.push(format!("{sql} => {:?}", query(sql).expect("stock dump")));
    }
    out
}

async fn run_fsqlite_scenario(
    conn: &Connection,
    scenario: &Scenario,
    setup: &str,
    prepared: bool,
) -> Vec<String> {
    conn.execute_batch(setup).await.expect("fsqlite setup");
    let mut out = Vec::new();
    for sql in scenario.statements {
        let params: Vec<SqliteValue> = bound_values(sql).map(SqliteValue::Integer).collect();
        let result = if prepared {
            match conn.prepare(sql).await {
                Ok(stmt) if params.is_empty() => stmt.query().await,
                Ok(stmt) => stmt.query_with_params(&params).await,
                Err(err) => Err(err),
            }
        } else if params.is_empty() {
            conn.query(sql).await
        } else {
            conn.query_with_params(sql, &params).await
        };
        let res = match result {
            Ok(rows) => format!("ok {:?}", render_rows(&rows)),
            Err(err) => format!("err:{err}"),
        };
        out.push(format!("{sql} => {res}"));
    }
    for sql in scenario.dumps {
        let rows = conn.query(sql).await.expect("fsqlite dump");
        out.push(format!("{sql} => {:?}", render_rows(&rows)));
    }
    out
}

/// Where `scenario`, made by `setup`, answers unlike stock: in memory and on a
/// file, ad hoc and prepared.
async fn scenario_differences(scenario: &Scenario, setup: &str) -> Vec<String> {
    let expected = run_stock_scenario(scenario, setup);
    let mut diffs = Vec::new();
    for file_backed in [false, true] {
        let mode = if file_backed { "file" } else { "mem" };
        for prepared in [false, true] {
            let dir = file_backed.then(|| tempfile::tempdir().expect("tempdir"));
            let conn = if let Some(ref d) = dir {
                let p = d.path().join(format!("{}.db", scenario.name));
                Connection::open(p.to_str().unwrap()).await.expect("open")
            } else {
                Connection::open(":memory:").await.expect("open")
            };
            let got = run_fsqlite_scenario(&conn, scenario, setup, prepared).await;
            for (got, expected) in got.iter().zip(&expected) {
                if got != expected {
                    diffs.push(format!(
                        "[{}/{mode}/prepared={prepared}]\n  stock:   {expected}\n  fsqlite: {got}",
                        scenario.name
                    ));
                }
            }
            conn.close().await.expect("close");
        }
    }
    diffs
}

#[test]
fn trigger_and_returning_subquery_matrix_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for scenario in RETURNING_AND_TRIGGER_SCENARIOS {
            diffs.extend(scenario_differences(scenario, scenario.setup).await);
        }
        assert!(
            diffs.is_empty(),
            "bd-u7sv8 trigger/RETURNING subquery mismatches ({}):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// How the table `t` of a scenario below names its rows: by an INTEGER PRIMARY
/// KEY, by a hidden rowid (its `id` is a plain column), by a PRIMARY KEY.
const ROW_KEYS: &[&str] = &[
    "id INTEGER PRIMARY KEY, n INTEGER, v TEXT, note TEXT)",
    "id INTEGER, n INTEGER, v TEXT, note TEXT)",
    "id INTEGER, n INTEGER, v TEXT, note TEXT, PRIMARY KEY(id)) WITHOUT ROWID",
];

/// bd-qcjpc: statements whose BEFORE triggers write the very row, or a table
/// the statement picks its rows by. `@` stands for nothing or for `TEMP `, `#`
/// for one of [`ROW_KEYS`].
const TOUCHED_ROW_SCENARIOS: &[Scenario] = &[
    // `v` says what the triggers do to a row: make the WHERE false, delete the
    // row, change its id (which finds it no more, unless `id` is no key), or
    // nothing. All take the row's id out of `q`.
    Scenario {
        name: "the_row_or_what_the_where_reads",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE q(x INTEGER);\
            INSERT INTO q VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12);\
            CREATE @TABLE t(#;\
            INSERT INTO t VALUES (1, 1, 'bump', 'a'), (2, 2, 'gone', 'b'), (3, 3, 'move', 'c'), \
                (4, 4, 'bump', 'd'), (5, 5, 'bump', 'e'), (6, 6, 'gone', 'f'), (7, 7, 'move', 'g'), \
                (8, 8, 'read', 'h'), (9, 9, 'read', 'i'), (10, 10, 'read', 'j'), \
                (11, 11, 'read', 'k'), (12, 12, 'bump', 'l');\
            CREATE @TRIGGER bd1 BEFORE DELETE ON t WHEN OLD.v = 'bump' BEGIN \
                UPDATE t SET n = n + 100, v = 'bumped' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bd2 BEFORE DELETE ON t WHEN OLD.v = 'gone' BEGIN \
                DELETE FROM t WHERE id = OLD.id; END;\
            CREATE @TRIGGER bd3 BEFORE DELETE ON t WHEN OLD.v = 'move' BEGIN \
                UPDATE t SET id = id + 100 WHERE id = OLD.id; END;\
            CREATE @TRIGGER bd4 BEFORE DELETE ON t BEGIN DELETE FROM q WHERE x = OLD.id; END;\
            CREATE @TRIGGER ad AFTER DELETE ON t BEGIN \
                INSERT INTO log VALUES ('ad', OLD.id, OLD.n, OLD.v || OLD.note); END;\
            CREATE @TRIGGER bu1 BEFORE UPDATE OF note ON t WHEN OLD.v = 'bump' BEGIN \
                UPDATE t SET n = n + 100, v = 'bumped' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu2 BEFORE UPDATE OF note ON t WHEN OLD.v = 'gone' BEGIN \
                DELETE FROM t WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu3 BEFORE UPDATE OF note ON t WHEN OLD.v = 'move' BEGIN \
                UPDATE t SET id = id + 100 WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu4 BEFORE UPDATE OF note ON t BEGIN \
                DELETE FROM q WHERE x = OLD.id; END;\
            CREATE @TRIGGER au AFTER UPDATE OF note ON t BEGIN INSERT INTO log VALUES \
                ('au', OLD.id || '>' || NEW.id, OLD.n || '>' || NEW.n, \
                 OLD.v || OLD.note || '>' || NEW.v || NEW.note); END;",
        statements: &[
            "DELETE FROM t WHERE id = 1 AND n = 1",
            "SELECT changes()",
            "DELETE FROM t WHERE id = 2 RETURNING id",
            "SELECT changes()",
            "DELETE FROM t WHERE v = 'move' AND n = 3",
            "SELECT changes()",
            "DELETE FROM t AS x WHERE x.n = ?4 AND x.v = 'bump' RETURNING id, n, v, note, ?2",
            "SELECT changes()",
            "UPDATE t SET note = note || n WHERE id = ?5 AND n = 5 RETURNING id, n, v, note, ?1",
            "SELECT changes()",
            "UPDATE t SET note = 'x' WHERE v = 'gone'",
            "SELECT changes()",
            "UPDATE t SET note = 'y' || ?3 WHERE n = ?7",
            "SELECT changes()",
            "DELETE FROM t WHERE id IN (SELECT x FROM q WHERE x = 8)",
            "SELECT changes()",
            "DELETE FROM t WHERE EXISTS (SELECT 1 FROM q WHERE x = t.id AND x BETWEEN 9 AND 10) \
             RETURNING id, n",
            "SELECT changes()",
            "UPDATE t SET note = note || '+' WHERE n IN (SELECT x FROM q WHERE x = 11)",
            "SELECT changes()",
            "INSERT INTO q VALUES (5), (11)",
            "UPDATE t SET note = note || '*' WHERE id IN (SELECT x FROM q WHERE x <> 12)",
            "SELECT changes()",
            "UPDATE t SET note = q.x || 'from' FROM q WHERE q.x = t.id AND t.id = 12 \
             RETURNING n, note",
            "SELECT changes()",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM q ORDER BY x",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    // The new values are those from before the trigger, except in the columns
    // the UPDATE does not assign, which AFTER triggers, RETURNING and the
    // constraints see as the trigger left them.
    Scenario {
        name: "columns_the_update_does_not_assign",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE t(#;\
            CREATE @TABLE u(id INTEGER PRIMARY KEY, a INTEGER NOT NULL DEFAULT 5, \
                b INTEGER CHECK (b > 0), c INTEGER UNIQUE, g AS (a + b));\
            INSERT INTO t VALUES (1, 1, 'a', 'x'), (2, 2, 'b', 'y'), (3, 3, 'c', 'z');\
            INSERT INTO u VALUES (1, 1, 1, 1), (2, 2, 2, 2), (3, 3, 3, 3), (5, 5, 5, 5);\
            CREATE @TRIGGER bu BEFORE UPDATE OF n ON t BEGIN \
                UPDATE t SET v = v || 'T', note = note || n WHERE id = OLD.id; END;\
            CREATE @TRIGGER au AFTER UPDATE OF n ON t BEGIN INSERT INTO log VALUES \
                ('au', OLD.n || '>' || NEW.n, OLD.v || '>' || NEW.v, OLD.note || '>' || NEW.note); END;\
            CREATE @TRIGGER ubu BEFORE UPDATE OF a ON u BEGIN \
                UPDATE u SET b = b + 10, c = c + 10 WHERE id = OLD.id; END;\
            CREATE @TRIGGER uau AFTER UPDATE OF a ON u BEGIN INSERT INTO log VALUES \
                ('uau', OLD.a || '>' || NEW.a, OLD.b || '>' || NEW.b || ' ' || NEW.g, \
                 OLD.c || '>' || NEW.c); END;",
        statements: &[
            "UPDATE t SET n = n * 10 + length(v || note) WHERE id = 1 AND v = 'a'",
            "UPDATE t SET (n, note) = (n + 7, note || '!') WHERE v IN ('b', 'c') RETURNING *",
            "UPDATE OR REPLACE u SET a = NULL WHERE b = 1",
            "SELECT changes()",
            "UPDATE OR IGNORE u SET a = 7, c = 11 WHERE b = 2",
            "SELECT changes()",
            "UPDATE u SET a = 8 WHERE b = 3 AND c IN (SELECT c FROM u WHERE c = 3) RETURNING *",
            "UPDATE u SET a = 9 WHERE id = 5 AND c = 5 RETURNING b, g",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM u ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    // Foreign keys work with the row from before the triggers, for a row that
    // is still there under its key.
    Scenario {
        name: "foreign_key_parents",
        setup: "\
            PRAGMA foreign_keys = ON;\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE p(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, v TEXT);\
            CREATE @TABLE c(id INTEGER PRIMARY KEY, \
                pk INTEGER REFERENCES p(k) ON DELETE CASCADE ON UPDATE CASCADE);\
            CREATE @TABLE r(id INTEGER PRIMARY KEY, pk INTEGER REFERENCES p(k) \
                ON DELETE RESTRICT ON UPDATE RESTRICT);\
            INSERT INTO p VALUES (1, 10, 'bump'), (2, 20, 'move'), (3, 30, 'gone'), (4, 40, 'key'), \
                (5, 50, 'bump'), (6, 60, 'move'), (7, 70, 'move'), (8, 80, 'move'), (9, 90, 'plain');\
            INSERT INTO c VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60);\
            INSERT INTO r VALUES (7, 70), (8, 80), (9, 90);\
            CREATE @TRIGGER bu1 BEFORE UPDATE OF k ON p WHEN OLD.v = 'bump' BEGIN \
                UPDATE p SET v = 'bumped' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu2 BEFORE UPDATE OF k ON p WHEN OLD.v = 'move' BEGIN \
                UPDATE p SET id = id + 100 WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu3 BEFORE UPDATE OF k ON p WHEN OLD.v = 'gone' BEGIN \
                DELETE FROM p WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu4 BEFORE UPDATE OF k ON p WHEN OLD.v = 'key' BEGIN \
                UPDATE p SET k = 41, v = 'keyed' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bd1 BEFORE DELETE ON p WHEN OLD.v = 'bumped' BEGIN \
                UPDATE p SET v = 'twice' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bd2 BEFORE DELETE ON p WHEN OLD.v = 'move' BEGIN \
                UPDATE p SET id = id + 100 WHERE id = OLD.id; END;\
            CREATE @TRIGGER pau AFTER UPDATE OF k ON p BEGIN INSERT INTO log VALUES \
                ('pau', OLD.id || '>' || NEW.id, OLD.k || '>' || NEW.k, OLD.v || '>' || NEW.v); END;\
            CREATE @TRIGGER pad AFTER DELETE ON p BEGIN \
                INSERT INTO log VALUES ('pad', OLD.id, OLD.k, OLD.v); END;\
            CREATE @TRIGGER cau AFTER UPDATE ON c BEGIN \
                INSERT INTO log VALUES ('cau', OLD.id, OLD.pk, NEW.pk); END;\
            CREATE @TRIGGER cad AFTER DELETE ON c BEGIN \
                INSERT INTO log VALUES ('cad', OLD.id, OLD.pk, NULL); END;",
        statements: &[
            "UPDATE p SET k = 11 WHERE v = 'bump' AND id = 1",
            "SELECT changes()",
            "UPDATE p SET k = 21 WHERE id = 2",
            "SELECT changes()",
            "UPDATE p SET k = 31 WHERE k = 30",
            "SELECT changes()",
            "UPDATE p SET k = 44 WHERE id = 4",
            "SELECT changes()",
            "DELETE FROM p WHERE v = 'bumped'",
            "SELECT changes()",
            "DELETE FROM p WHERE id = 6",
            "SELECT changes()",
            "DELETE FROM p WHERE k = 70",
            "SELECT changes()",
            "UPDATE p SET k = 81 WHERE k = 80",
            "SELECT changes()",
            "DELETE FROM p WHERE k = 90",
            "UPDATE p SET k = 91 WHERE k = 90",
            "UPDATE p SET k = k + 1000 WHERE id IN (5, 102)",
        ],
        dumps: &[
            "SELECT * FROM p ORDER BY id",
            "SELECT * FROM c ORDER BY id",
            "SELECT * FROM r ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
            "SELECT count(*) FROM c WHERE pk NOT IN (SELECT k FROM p)",
        ],
    },
    // `SET rowid` on a table without an INTEGER PRIMARY KEY, under triggers.
    Scenario {
        name: "assigned_hidden_rowids",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE h(k INTEGER UNIQUE, n);\
            INSERT INTO h(rowid, k, n) VALUES (3, 1, 'a'), (4, 2, 'b'), (5, 3, 'c'), (6, 4, 'd');\
            CREATE @TRIGGER hb BEFORE UPDATE ON h BEGIN \
                INSERT INTO log VALUES ('hb', OLD.rowid, NEW.rowid, OLD.n || '>' || NEW.n); END;\
            CREATE @TRIGGER ha AFTER UPDATE ON h BEGIN \
                INSERT INTO log VALUES ('ha', OLD.oid, NEW._rowid_, OLD.n || '>' || NEW.n); END;",
        statements: &[
            "UPDATE h SET rowid = 40 WHERE k = 1",
            "SELECT changes()",
            "UPDATE h SET (n, _rowid_) = ('q', oid + 100) WHERE k BETWEEN 2 AND 3 RETURNING rowid, *",
            "SELECT changes()",
            "UPDATE h SET rowid = 40 WHERE k = 2",
            "UPDATE OR REPLACE h SET rowid = 40, n = 'r' WHERE k = 2",
            "UPDATE h SET rowid = NULL WHERE k = 3",
            "UPDATE h SET rowid = 'abc' WHERE k = 3",
            "UPDATE h SET rowid = '77' WHERE k = 3",
            "UPDATE h SET oid = ?9 WHERE k = ?4",
        ],
        dumps: &[
            "SELECT rowid, * FROM h ORDER BY rowid",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    // SET values with an uncorrelated IN, which triggers and foreign keys
    // need before the program runs.
    Scenario {
        name: "in_subqueries_in_the_new_values",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE o(x INTEGER, z INTEGER);\
            CREATE @TABLE oz(z INTEGER);\
            CREATE @TABLE t(#;\
            INSERT INTO o VALUES (1, 7), (2, 8);\
            INSERT INTO oz VALUES (7);\
            INSERT INTO t VALUES (1, 1, 'a', 'x'), (2, 2, 'b', 'y');\
            CREATE @TRIGGER bu BEFORE UPDATE ON t BEGIN \
                INSERT INTO log VALUES ('bu', OLD.id, OLD.n, NEW.n); DELETE FROM oz; END;",
        statements: &[
            "UPDATE t SET n = 7 IN (SELECT z FROM o) WHERE id = 1",
            "UPDATE t SET n = 10 + (7 IN (SELECT z FROM o WHERE o.x = t.id)) WHERE v < 'c'",
            "UPDATE t SET n = 20 + (7 IN oz) WHERE id = 2",
            "UPDATE t SET n = 30 + (7 NOT IN (SELECT z FROM oz)) RETURNING id, n",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
];

/// What a DO UPDATE compares its `excluded` values and its row's columns with,
/// inside and outside subqueries. `s` holds rowids 1 to 4, `sx` the same rows
/// with indexes; a sum of bits says which of them a predicate admits.
const EXCLUDED_COMPARISONS: &[&str] = &[
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = (excluded.n = 'abc') || (excluded.k = 5) || (excluded.id = '1') || (excluded.r = '2') \
     || (t.n = excluded.n) || (excluded.n = t.n) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = (SELECT count(*) FROM s WHERE excluded.n = 'abc') || (SELECT count(*) FROM s WHERE excluded.k = 5) \
     || (SELECT count(*) FROM s WHERE excluded.id = '1') || (SELECT excluded.n = 'abc') RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = json_array((SELECT sum(1 << rowid) FROM s WHERE a = excluded.k), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.k = a), \
        (SELECT sum(1 << rowid) FROM s WHERE a = excluded.n), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.n = a), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.n = b), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.id = b), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.n = c), \
        (SELECT sum(1 << rowid) FROM s WHERE excluded.k = d)) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = json_array((SELECT sum(1 << rowid) FROM sx WHERE a = excluded.k), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.k = a), \
        (SELECT sum(1 << rowid) FROM sx WHERE a = excluded.n), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.n = a), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.n = b), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.id = b), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.n = c), \
        (SELECT sum(1 << rowid) FROM sx WHERE excluded.k = d)) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = (excluded.n IN (SELECT a FROM s WHERE d = 7)) || (excluded.k IN (SELECT a FROM s WHERE d = 1)) \
     || (excluded.id IN (SELECT b FROM s)) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = EXISTS (SELECT 1 FROM s WHERE d = 7 AND a = excluded.n) \
     || EXISTS (SELECT 1 FROM sx WHERE d = 7 AND excluded.n = a) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = ((SELECT excluded.n) = 'abc') || ((SELECT excluded.k) = 5) \
     || ((SELECT excluded.k FROM s LIMIT 1) = 5) || (SELECT count(*) FROM s WHERE (SELECT excluded.k) = 5) \
     RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = (SELECT count(*) FROM s WHERE excluded.n IS 'abc') \
     || (SELECT count(*) FROM s WHERE excluded.n IN ('abc', 'z')) \
     || (SELECT count(*) FROM s WHERE excluded.n BETWEEN 'abb' AND 'abd') \
     || (SELECT max(CASE excluded.n WHEN 'abc' THEN 1 ELSE 0 END) FROM s) RETURNING v",
    // The columns of the row itself keep theirs, by a bare name too.
    "INSERT INTO t VALUES (1, 'zzz', '9', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET \
     v = json_array((SELECT count(*) FROM s WHERE n = 'ABC'), \
        (SELECT count(*) FROM s WHERE t.n = 'ABC'), (SELECT count(*) FROM s WHERE k = 5), \
        (SELECT count(*) FROM s WHERE id = '1'), (SELECT sum(1 << rowid) FROM s WHERE n = a), \
        (SELECT sum(1 << rowid) FROM sx WHERE n = a), \
        (SELECT sum(1 << rowid) FROM s WHERE a = n), (SELECT k) = 5) RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET v = 'wrong' \
     WHERE (SELECT count(*) FROM s WHERE excluded.n = 'abc') RETURNING v",
    "INSERT INTO t VALUES (1, 'ABC', '5', 2, 7, 0) ON CONFLICT(id) DO UPDATE SET v = 'wrong' \
     WHERE EXISTS (SELECT 1 FROM s WHERE excluded.k = 5) RETURNING v",
];

/// bd-y2qch: a conflicting row of an upsert is an UPDATE of the row it met.
/// `@` and `#` as in [`TOUCHED_ROW_SCENARIOS`].
const UPSERT_SCENARIOS: &[Scenario] = &[
    // As there, `v` says what the BEFORE UPDATE triggers do to the row: change
    // it, delete it, take away the key that conflicted, or move it.
    Scenario {
        name: "a_before_trigger_touches_the_row",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE t(#;\
            CREATE UNIQUE INDEX t_n ON t(n);\
            INSERT INTO t VALUES (1, 10, 'bump', 'a'), (2, 20, 'gone', 'b'), (3, 30, 'key', 'c'), \
                (4, 40, 'move', 'd'), (5, 50, 'plain', 'e'), (6, 60, 'bump', 'f');\
            CREATE @TRIGGER bi BEFORE INSERT ON t BEGIN \
                INSERT INTO log VALUES ('bi', NEW.id, NEW.n, NEW.v || NEW.note); END;\
            CREATE @TRIGGER ai AFTER INSERT ON t BEGIN \
                INSERT INTO log VALUES ('ai', NEW.id, NEW.n, NEW.v || NEW.note); END;\
            CREATE @TRIGGER bu1 BEFORE UPDATE OF note ON t WHEN OLD.v = 'bump' BEGIN \
                UPDATE t SET v = 'bumped' WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu2 BEFORE UPDATE OF note ON t WHEN OLD.v = 'gone' BEGIN \
                DELETE FROM t WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu3 BEFORE UPDATE OF note ON t WHEN OLD.v = 'key' BEGIN \
                UPDATE t SET n = n + 1000 WHERE id = OLD.id; END;\
            CREATE @TRIGGER bu4 BEFORE UPDATE OF note ON t WHEN OLD.v = 'move' BEGIN \
                UPDATE t SET id = id + 100 WHERE id = OLD.id; END;\
            CREATE @TRIGGER au AFTER UPDATE OF note ON t BEGIN INSERT INTO log VALUES \
                ('au', OLD.id || '>' || NEW.id, OLD.n || '>' || NEW.n, \
                 OLD.v || OLD.note || '>' || NEW.v || NEW.note); END;",
        statements: &[
            "INSERT INTO t VALUES (91, 10, 'x', 'A') ON CONFLICT(n) DO UPDATE \
             SET note = note || excluded.note || excluded.id RETURNING id, n, v, note",
            "SELECT changes()",
            "INSERT INTO t VALUES (92, 20, 'x', 'B') ON CONFLICT(n) DO UPDATE SET note = 'lost' \
             RETURNING id",
            "SELECT changes()",
            "INSERT INTO t VALUES (93, 30, 'x', 'C') ON CONFLICT(n) DO UPDATE \
             SET note = excluded.note || n WHERE t.n = 30",
            "SELECT changes()",
            "INSERT INTO t VALUES (94, 40, 'x', 'D') ON CONFLICT(n) DO UPDATE SET note = 'moved'",
            "SELECT changes()",
            "INSERT INTO t AS y VALUES (?5, ?1 * 50, 'x', 'E') ON CONFLICT(n) DO UPDATE \
             SET note = y.note || ?3 || excluded.id WHERE y.n > ?2 RETURNING note, ?4",
            "INSERT INTO t VALUES (96, 60, 'x', 'F'), (97, 70, 'x', 'G'), (98, 70, 'y', 'H') \
             ON CONFLICT(n) DO UPDATE SET note = note || excluded.note, v = excluded.v \
             RETURNING id, n, v, note",
            "SELECT changes()",
            "INSERT INTO t(n, v, note) VALUES (50, 'x', 'auto') ON CONFLICT(n) DO UPDATE \
             SET note = note || coalesce(excluded.id, 'null')",
            "INSERT INTO t SELECT id + 200, n, v, note || '2' FROM t WHERE n IN (50, 70) \
             ON CONFLICT(n) DO UPDATE SET note = excluded.note",
            "SELECT changes()",
            "INSERT INTO t VALUES (5, 50, 'x', 'I') ON CONFLICT DO UPDATE \
             SET note = 'any', id = 55 RETURNING id, note",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "rowids_and_automatic_ids",
        setup: "\
            CREATE @TABLE log(w, a, b, c, d);\
            CREATE @TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, n);\
            CREATE @TABLE h(k INTEGER UNIQUE, n);\
            CREATE @TABLE g(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, n, \
                v AS (id * 2 + k), s AS (id * 3) STORED);\
            INSERT INTO t VALUES (1, 10, 0), (5, 50, 0), (7, 70, 0);\
            INSERT INTO h VALUES (10, 0), (20, 0), (30, 0);\
            INSERT INTO g(id, k, n) VALUES (1, 10, 0), (4, 40, 0);\
            CREATE @TRIGGER t_ai AFTER INSERT ON t BEGIN \
                INSERT INTO log VALUES ('t ai', NEW.id, NEW.k, NEW.n, NEW.rowid); END;\
            CREATE @TRIGGER t_bu BEFORE UPDATE ON t BEGIN \
                INSERT INTO log VALUES ('t bu', OLD.n, NEW.n, OLD.rowid, NEW.rowid); END;\
            CREATE @TRIGGER t_au AFTER UPDATE ON t BEGIN \
                INSERT INTO log VALUES ('t au', OLD.n, NEW.n, OLD.rowid, NEW.rowid); END;\
            CREATE @TRIGGER h_ai AFTER INSERT ON h BEGIN \
                INSERT INTO log VALUES ('h ai', NEW.k, NEW.n, NEW.rowid, NULL); END;\
            CREATE @TRIGGER h_au AFTER UPDATE ON h BEGIN \
                INSERT INTO log VALUES ('h au', OLD.n, NEW.n, OLD.rowid, NEW.rowid); END;\
            CREATE @TRIGGER g_au AFTER UPDATE ON g BEGIN \
                INSERT INTO log VALUES ('g au', OLD.n, NEW.n, OLD.v || ':' || OLD.s, \
                    NEW.v || ':' || NEW.s); END;",
        statements: &[
            "INSERT INTO t(k, n) VALUES (10, 0) ON CONFLICT(k) DO UPDATE SET n = excluded.id RETURNING *",
            "INSERT INTO t(k, n) VALUES (50, 0) ON CONFLICT(k) DO UPDATE SET n = excluded.rowid * 10",
            "INSERT INTO t VALUES (NULL, 50, 0) ON CONFLICT(k) DO UPDATE SET n = excluded._rowid_ * 100",
            "INSERT INTO t VALUES (NULL, 70, 0) ON CONFLICT(k) DO UPDATE SET n = 'x' WHERE excluded.oid > t.oid",
            "INSERT INTO t VALUES (NULL, 70, 0) ON CONFLICT(k) DO UPDATE SET n = 'never' WHERE excluded.id IS NULL",
            "INSERT INTO t VALUES (NULL, 70, 0) ON CONFLICT DO UPDATE SET n = (SELECT excluded.id + count(*) FROM t)",
            "INSERT INTO t VALUES ('4', 70, 0) ON CONFLICT(k) DO UPDATE SET n = typeof(excluded.rowid) || excluded.id",
            "INSERT INTO t VALUES (NULL, 10, 0) ON CONFLICT(k) DO UPDATE SET rowid = 21, n = 'rowid 21'",
            "INSERT INTO t VALUES (NULL, 10, 0) ON CONFLICT(k) DO UPDATE SET id = excluded.id, n = 'its own'",
            "INSERT INTO t VALUES (NULL, 10, 0) ON CONFLICT(k) DO UPDATE SET (oid, n) = (31, 'oid 31')",
            "INSERT INTO t VALUES (NULL, 10, 0) ON CONFLICT(k) DO UPDATE \
             SET n = (SELECT count(*) FROM t AS o WHERE o.rowid < t.rowid)",
            "INSERT INTO t AS x VALUES (NULL, 50, 0) ON CONFLICT(k) DO UPDATE SET n = x.rowid + (SELECT x._rowid_ * 100)",
            "INSERT INTO t VALUES (NULL, 50, 0) ON CONFLICT(k) DO UPDATE SET n = 'i' \
             WHERE rowid IN (SELECT id FROM t AS o WHERE o.k = excluded.k)",
            "INSERT INTO t(k, n) VALUES (60, 'x'), (60, 'z'), (10, 'v') ON CONFLICT(k) DO UPDATE \
             SET n = excluded.n || excluded.id RETURNING id, k, n",
            "SELECT changes(), last_insert_rowid()",
            "INSERT INTO t VALUES (NULL, 60, 0) ON CONFLICT(k) DO UPDATE SET id = 'x'",
            "INSERT INTO h VALUES (10, 0) ON CONFLICT(k) DO UPDATE SET n = rowid || '-' || excluded.oid",
            "INSERT INTO h(rowid, k, n) VALUES (77, 20, 0) ON CONFLICT(k) DO UPDATE SET n = excluded.rowid",
            "INSERT INTO h(rowid, k, n) VALUES (3, 99, 0) ON CONFLICT DO UPDATE SET n = 'by rowid'",
            "INSERT INTO h(rowid, k, n) VALUES (3, 98, 'c') ON CONFLICT(rowid) DO UPDATE SET n = excluded.n || excluded.rowid",
            "INSERT INTO h VALUES (30, 0) ON CONFLICT(k) DO UPDATE SET rowid = 40, n = 'moved'",
            "INSERT INTO h VALUES (30, 0) ON CONFLICT(k) DO UPDATE SET (n, _rowid_) = ('again', excluded.rowid + 1)",
            "INSERT INTO h VALUES (10, 0), (60, 0), (30, 0) ON CONFLICT(k) DO UPDATE SET n = excluded.rowid",
            "INSERT INTO g(k, n) VALUES (10, 0) ON CONFLICT(k) DO UPDATE SET n = excluded.v || ':' || excluded.s",
            "INSERT INTO g(k, n) VALUES (40, 0) ON CONFLICT(k) DO UPDATE SET n = (SELECT excluded.v + excluded.s + rowid)",
            "INSERT INTO g(k, n) VALUES (40, 0) ON CONFLICT(k) DO UPDATE SET id = 6, n = g.v",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT rowid, * FROM h ORDER BY rowid",
            "SELECT * FROM g ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    // Every conflicting row uses up a number, with an UPDATE trigger or not.
    Scenario {
        name: "autoincrement",
        setup: "\
            CREATE @TABLE log(w, a, b);\
            CREATE @TABLE s(id INTEGER PRIMARY KEY AUTOINCREMENT, k INTEGER UNIQUE, n);\
            CREATE @TABLE q(id INTEGER PRIMARY KEY AUTOINCREMENT, k INTEGER UNIQUE, n);\
            INSERT INTO s(k, n) VALUES (10, 0), (20, 0);\
            INSERT INTO q(k, n) VALUES (10, 0), (20, 0);\
            CREATE @TRIGGER q_au AFTER UPDATE ON q BEGIN \
                INSERT INTO log VALUES (NEW.id, OLD.n, NEW.n); END;",
        statements: &[
            "INSERT INTO s(k, n) VALUES (10, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "INSERT INTO s(id, k, n) VALUES (50, 10, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "INSERT INTO s(k, n) VALUES (10, 1) ON CONFLICT(k) DO NOTHING",
            "INSERT INTO s(k, n) VALUES (20, 1), (30, 1), (10, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "SELECT * FROM s ORDER BY id",
            "INSERT INTO q(k, n) VALUES (10, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "INSERT INTO q(id, k, n) VALUES (50, 10, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "INSERT INTO q(k, n) VALUES (10, 1) ON CONFLICT(k) DO UPDATE SET n = excluded.id WHERE 0",
            "INSERT INTO q(k, n) VALUES (20, 1), (30, 1), (10, 2) ON CONFLICT(k) DO UPDATE SET n = excluded.id",
            "SELECT * FROM q ORDER BY id",
        ],
        dumps: &[
            "SELECT name, seq FROM sqlite_sequence ORDER BY name",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "clauses_and_keys",
        setup: "\
            CREATE @TABLE log(w, a, b, c);\
            CREATE @TABLE t(id INTEGER PRIMARY KEY, x TEXT COLLATE NOCASE, live INTEGER, n, b, \
                g AS (n % 10), UNIQUE(id, b));\
            CREATE UNIQUE INDEX t_x ON t(x);\
            CREATE UNIQUE INDEX t_len ON t(length(x) * 100 + b);\
            CREATE UNIQUE INDEX t_live ON t(live) WHERE live > 0;\
            CREATE UNIQUE INDEX t_g ON t(g);\
            INSERT INTO t(id, x, live, n, b) VALUES (1, 'Ab', 1, 1, 10), (2, 'Cde', 0, 2, 20), \
                (3, 'Fghi', 0, 3, 30);\
            CREATE @TABLE excluded(id INTEGER PRIMARY KEY, k UNIQUE, n);\
            INSERT INTO excluded VALUES (1, 10, 'old');\
            CREATE @TRIGGER t_ai AFTER INSERT ON t BEGIN \
                INSERT INTO log VALUES ('ai', NEW.id, NEW.x, NEW.n); END;\
            CREATE @TRIGGER t_au AFTER UPDATE ON t BEGIN \
                INSERT INTO log VALUES ('au', NEW.id, NEW.x, OLD.live || '>' || NEW.live); END;\
            CREATE @TRIGGER x_au AFTER UPDATE ON excluded BEGIN \
                INSERT INTO log VALUES ('xu', NEW.rowid, OLD.n, NEW.n); END;",
        statements: &[
            "INSERT INTO t(x, live, n, b) VALUES ('aB', 0, 4, 40) ON CONFLICT(x) DO UPDATE SET live = 100 + excluded.id",
            "INSERT INTO t(x, live, n, b) VALUES ('zz', 0, 4, 10) ON CONFLICT(length(x) * 100 + b) DO UPDATE SET live = 200",
            "INSERT INTO t(x, live, n, b) VALUES ('q', 200, 4, 50) ON CONFLICT(live) WHERE live > 0 DO UPDATE SET live = 300",
            "INSERT INTO t(x, live, n, b) VALUES ('q', 0, 12, 50) ON CONFLICT(g) DO UPDATE SET live = -excluded.g",
            "INSERT INTO t(id, x, live, n, b) VALUES (3, 'q', 0, 4, 30) ON CONFLICT(id, b) DO UPDATE SET live = -7",
            "INSERT INTO t(x, live, n, b) VALUES ('CDE', 0, 4, 50) ON CONFLICT DO UPDATE SET live = -excluded.rowid",
            "INSERT INTO t(id, x, live, n, b) VALUES (1, 'cde', 0, 4, 50) ON CONFLICT(x) DO UPDATE SET live = -20 \
             ON CONFLICT(id) DO UPDATE SET live = -21",
            "INSERT INTO t(id, x, live, n, b) VALUES (1, 'q', 0, 4, 50) ON CONFLICT(x) DO UPDATE SET live = -30 \
             ON CONFLICT DO UPDATE SET live = -31",
            "INSERT INTO t(id, x, live, n, b) VALUES (1, 'q', 0, 4, 50) ON CONFLICT(x) DO UPDATE SET live = -40 \
             ON CONFLICT DO NOTHING",
            "INSERT INTO t(x, live, n, b) VALUES ('new', 0, 6, 60) ON CONFLICT(x) DO UPDATE SET live = -50 \
             ON CONFLICT DO UPDATE SET live = -51 RETURNING id, x, live, g",
            "INSERT INTO t(x, live, n, b) VALUES ('NEW', 0, 6, 60) ON CONFLICT(x) DO UPDATE \
             SET (live, b) = (SELECT -count(*), max(b) + 1 FROM t) RETURNING id, x, live, b",
            "INSERT INTO excluded VALUES (7, 10, 'new') ON CONFLICT(k) DO UPDATE \
             SET n = excluded.n || excluded.id || excluded.rowid",
            "INSERT INTO t(id, x, live, n, b) VALUES (9, 'Ab', 0, 4, 40) ON CONFLICT(x) DO UPDATE SET n = 12",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM excluded",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    // The attempted row is checked before its conflict is looked for, and the
    // update runs under ABORT whatever the INSERT's OR clause.
    Scenario {
        name: "checks_and_or_clauses",
        setup: "\
            CREATE @TABLE log(w, a, b);\
            CREATE @TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE, \
                n INTEGER NOT NULL CHECK (n < 100), m UNIQUE);\
            INSERT INTO t VALUES (1, 10, 1, 'a'), (2, 20, 2, 'b');\
            CREATE @TRIGGER bi BEFORE INSERT ON t BEGIN \
                INSERT INTO log VALUES ('bi', NEW.k, NEW.n); END;\
            CREATE @TRIGGER bu BEFORE UPDATE ON t BEGIN \
                INSERT INTO log VALUES ('bu', OLD.n, NEW.n); END;",
        statements: &[
            "INSERT INTO t VALUES (9, 10, NULL, 'x') ON CONFLICT(k) DO UPDATE SET n = 5",
            "INSERT INTO t VALUES (9, 10, 500, 'x') ON CONFLICT(k) DO UPDATE SET n = 5",
            "INSERT OR IGNORE INTO t VALUES (9, 10, NULL, 'x') ON CONFLICT(k) DO UPDATE SET n = 5",
            "INSERT OR IGNORE INTO t VALUES (9, 10, 500, 'x') ON CONFLICT(k) DO UPDATE SET n = 5",
            "INSERT INTO t VALUES (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET n = 101",
            "INSERT INTO t VALUES (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET n = NULL",
            "INSERT OR REPLACE INTO t VALUES (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET m = 'b'",
            "INSERT OR IGNORE INTO t VALUES (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET m = 'b'",
            "INSERT OR FAIL INTO t VALUES (8, 80, 8, 'h'), (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET m = 'b'",
            "SELECT * FROM t ORDER BY id",
            "INSERT OR IGNORE INTO t VALUES (8, 80, 8, 'a'), (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET n = 9",
            "INSERT OR REPLACE INTO t VALUES (8, 80, 8, 'b'), (9, 10, 3, 'x') ON CONFLICT(k) DO UPDATE SET n = 8",
            "SELECT changes()",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM log ORDER BY rowid",
        ],
    },
    Scenario {
        name: "foreign_keys",
        setup: "\
            PRAGMA foreign_keys = ON;\
            CREATE @TABLE t(id INTEGER PRIMARY KEY, code INTEGER UNIQUE, k INTEGER UNIQUE);\
            CREATE @TABLE c(t_id INTEGER REFERENCES t(id) ON UPDATE CASCADE, \
                t_code INTEGER REFERENCES t(code) ON UPDATE CASCADE);\
            CREATE @TABLE d(t_code INTEGER REFERENCES t(code) ON UPDATE RESTRICT);\
            CREATE @TABLE w(k INTEGER NOT NULL, a REFERENCES t, b REFERENCES t, n, PRIMARY KEY(k), \
                UNIQUE(n)) WITHOUT ROWID;\
            CREATE @TABLE r(k INTEGER PRIMARY KEY, a REFERENCES t, b REFERENCES t, n UNIQUE);\
            INSERT INTO t VALUES (1, 100, 10), (2, 200, 20), (3, 300, 30);\
            INSERT INTO c VALUES (1, 100), (2, 200), (3, 300);\
            INSERT INTO d VALUES (300);\
            INSERT INTO w VALUES (1, 1, 1, 10), (2, 2, 2, 20);\
            INSERT INTO r VALUES (1, 1, 1, 10), (2, 2, 2, 20);",
        statements: &[
            "INSERT INTO t VALUES (NULL, 0, 10) ON CONFLICT(k) DO UPDATE SET code = excluded.rowid + 100",
            "INSERT INTO t VALUES (NULL, 0, 20) ON CONFLICT(k) DO UPDATE SET code = t.rowid + 200",
            "INSERT INTO t VALUES (NULL, 0, 30) ON CONFLICT(k) DO UPDATE SET code = rowid",
            "INSERT INTO t VALUES (NULL, 0, 30) ON CONFLICT(k) DO UPDATE SET code = 300",
            // Only the keys the update assigns are checked.
            "INSERT INTO w VALUES (1, 99, 1, 0) ON CONFLICT(k) DO UPDATE SET n = 11",
            "INSERT INTO w VALUES (1, 1, 1, 0) ON CONFLICT(k) DO UPDATE SET a = 99",
            "INSERT INTO w VALUES (3, 99, 1, 30) ON CONFLICT(k) DO UPDATE SET a = 1",
            "INSERT INTO r VALUES (1, 99, 1, 0) ON CONFLICT(k) DO UPDATE SET n = 11 \
             ON CONFLICT(n) DO UPDATE SET b = 2",
            "INSERT INTO r VALUES (7, 1, 1, 20) ON CONFLICT(k) DO UPDATE SET n = 12 \
             ON CONFLICT(n) DO UPDATE SET b = 98",
            "INSERT INTO r VALUES (7, 97, 1, 70) ON CONFLICT(k) DO UPDATE SET n = 12 \
             ON CONFLICT(n) DO UPDATE SET b = 2",
            "INSERT INTO r VALUES (2, 99, 1, 0) ON CONFLICT(k) DO UPDATE SET a = 96 WHERE 0",
            "INSERT INTO r VALUES (1, 1, 1, 0), (2, 1, 1, 0) ON CONFLICT(k) DO UPDATE \
             SET a = CASE k WHEN 2 THEN 95 ELSE 2 END",
            "INSERT INTO r VALUES (1, 99, 1, 0), (5, 1, 1, 50) ON CONFLICT(k) DO UPDATE SET b = 2 \
             ON CONFLICT(n) DO UPDATE SET a = 1 RETURNING *",
            "SELECT changes()",
            "INSERT INTO t VALUES (NULL, 0, 20) ON CONFLICT(k) DO UPDATE SET id = 22",
        ],
        dumps: &[
            "SELECT * FROM t ORDER BY id",
            "SELECT * FROM c ORDER BY t_code",
            "SELECT * FROM d",
            "SELECT * FROM w ORDER BY k",
            "SELECT * FROM r ORDER BY k",
            "PRAGMA foreign_key_check",
        ],
    },
    Scenario {
        name: "excluded_values_have_no_affinity",
        setup: "\
            CREATE @TABLE t(id INTEGER PRIMARY KEY, n TEXT COLLATE NOCASE, k TEXT, r REAL, x, v);\
            CREATE @TABLE s(a, b TEXT, c TEXT COLLATE NOCASE, d INTEGER);\
            CREATE @TABLE sx(a, b TEXT, c TEXT COLLATE NOCASE, d INTEGER);\
            CREATE INDEX sx_a ON sx(a);\
            CREATE INDEX sx_b ON sx(b);\
            CREATE INDEX sx_c ON sx(c);\
            CREATE INDEX sx_d ON sx(d);\
            INSERT INTO s VALUES (5, '5', 'abc', 1), ('5', '1', 'ABC', 5), ('abc', 'abc', 'x', 7), \
                ('ABC', 'ABC', 'q', 2);\
            INSERT INTO sx SELECT * FROM s;\
            INSERT INTO t VALUES (1, 'abc', '5', 1.5, 7, 0);",
        statements: EXCLUDED_COMPARISONS,
        dumps: &["SELECT * FROM t"],
    },
    Scenario {
        name: "excluded_values_have_no_affinity_beside_a_trigger",
        setup: "\
            CREATE @TABLE log(a, b);\
            CREATE @TABLE t(id INTEGER, n TEXT COLLATE NOCASE, k TEXT, r REAL, x, v, \
                PRIMARY KEY(id)) WITHOUT ROWID;\
            CREATE @TABLE s(a, b TEXT, c TEXT COLLATE NOCASE, d INTEGER);\
            CREATE @TABLE sx(a, b TEXT, c TEXT COLLATE NOCASE, d INTEGER);\
            CREATE INDEX sx_a ON sx(a);\
            INSERT INTO s VALUES (5, '5', 'abc', 1), ('5', '1', 'ABC', 5), ('abc', 'abc', 'x', 7), \
                ('ABC', 'ABC', 'q', 2);\
            INSERT INTO sx SELECT * FROM s;\
            INSERT INTO t VALUES (1, 'abc', '5', 1.5, 7, 0);\
            CREATE @TRIGGER au AFTER UPDATE ON t BEGIN \
                INSERT INTO log VALUES (OLD.v, NEW.v); END;",
        statements: EXCLUDED_COMPARISONS,
        dumps: &["SELECT * FROM t", "SELECT * FROM log ORDER BY rowid"],
    },
];

/// Where `scenarios` answer unlike stock on plain and on TEMP tables, whose
/// rows are named in each of [`ROW_KEYS`] when a scenario leaves that open.
async fn scenarios_unlike_stock(scenarios: &[Scenario]) -> Vec<String> {
    let mut diffs = Vec::new();
    for scenario in scenarios {
        let row_keys = if scenario.setup.contains('#') {
            ROW_KEYS
        } else {
            &ROW_KEYS[..1]
        };
        for row_key in row_keys {
            for kind in ["", "TEMP "] {
                let setup = scenario.setup.replace('@', kind).replace('#', row_key);
                for diff in scenario_differences(scenario, &setup).await {
                    diffs.push(format!("{kind}t({row_key} {diff}"));
                }
            }
        }
    }
    diffs
}

#[test]
fn a_row_its_before_trigger_touched_is_found_by_its_key_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = scenarios_unlike_stock(TOUCHED_ROW_SCENARIOS).await;
        assert!(
            diffs.is_empty(),
            "bd-qcjpc: {} answers differ from stock:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn an_upsert_updates_the_row_it_met_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = scenarios_unlike_stock(UPSERT_SCENARIOS).await;
        assert!(
            diffs.is_empty(),
            "bd-y2qch: {} answers differ from stock:\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
