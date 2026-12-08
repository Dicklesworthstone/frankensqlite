//! bd-e0e0w — FK enforcement looks a child key up as the child row stores it.
//!
//! Stock gives the new row the child column's affinity (the record stores
//! that value), then probes the parent key with the parent key's affinity.
//! So `INSERT INTO c(x INTEGER REFERENCES p(b TEXT)) VALUES ('01')` stores 1
//! and fails against a parent '01' (TEXT '1' is no '01'), while '5.0' stores 5
//! and finds a parent '5'. fsqlite's per-row check probed the parent with the
//! row image from before the child column's affinity, so it admitted '01' and
//! refused '5.0'. Multi-row VALUES already applied the child affinity.
//!
//! Compared with rusqlite (bundled 3.54.1), in memory and in a file: every
//! child column affinity against every parent key affinity by single-row
//! INSERT; then, for a subset of the pairings, UPDATE, REPLACE, an upsert, a
//! deferred key at COMMIT, an INSERT in a trigger body, an INSERT with a bound
//! value (direct and prepared) and multi-row VALUES (already right, and it
//! must stay right); then every child table's rows.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::Value;

/// Parent tables: (name, key column declaration, rows).
const PARENTS: [(&str, &str, &str); 7] = [
    ("p_text", "b TEXT UNIQUE", "('01'), ('5'), ('2.5')"),
    ("p_num", "b NUMERIC UNIQUE", "(1), ('abc'), (2.5), (7)"),
    ("p_none", "b UNIQUE", "(5), ('7'), (x'01'), (1.0)"),
    ("p_int", "b INTEGER UNIQUE", "(1), (3), ('x1')"),
    ("p_ipk", "b INTEGER PRIMARY KEY", "(1), (3), (5)"),
    ("p_nocase", "b TEXT COLLATE NOCASE UNIQUE", "('Abc'), ('5')"),
    ("p_real", "b REAL UNIQUE", "(1), (2.5)"),
];

/// Child column types; the index names the child table (`c_<parent>_<i>`).
const CHILD_TYPES: [&str; 5] = ["INTEGER", "TEXT", "", "REAL", "NUMERIC"];

const CHILD_VALUES: [&str; 19] = [
    "1", "'01'", "5", "'5'", "'5.0'", "7", "'7'", "x'3031'", "x'01'", "1.0", "'1.0'", "3.0", "'3'",
    "'abc'", "'ABC'", "2.5", "'2.50'", "'x1'", "NULL",
];

/// The pairings every statement shape runs on: the ones whose answer depends
/// on the child affinity (INTEGER, REAL, NUMERIC and TEXT children of TEXT,
/// NOCASE and untyped parents) and two whose answer does not.
const SHAPE_TABLES: [&str; 7] = [
    "c_p_text_0",
    "c_p_text_3",
    "c_p_none_0",
    "c_p_none_1",
    "c_p_nocase_4",
    "c_p_num_1",
    "c_implicit_1",
];

fn child_tables() -> Vec<(String, String)> {
    let mut tables = Vec::new();
    for (parent, _, _) in PARENTS {
        for (i, ty) in CHILD_TYPES.iter().enumerate() {
            tables.push((
                format!("c_{parent}_{i}"),
                format!(
                    "CREATE TABLE c_{parent}_{i}(id INTEGER PRIMARY KEY, x {ty} REFERENCES {parent}(b))"
                ),
            ));
        }
    }
    for (i, ty) in CHILD_TYPES.iter().enumerate() {
        tables.push((
            format!("c_implicit_{i}"),
            format!("CREATE TABLE c_implicit_{i}(id INTEGER PRIMARY KEY, x {ty} REFERENCES p_ipk)"),
        ));
    }
    tables
}

fn setup_statements() -> Vec<String> {
    let mut sql = Vec::new();
    for (parent, key, rows) in PARENTS {
        sql.push(format!("CREATE TABLE {parent}({key})"));
        sql.push(format!("INSERT INTO {parent} VALUES {rows}"));
    }
    for (name, create) in child_tables() {
        sql.push(create);
        sql.push(format!("INSERT INTO {name}(id, x) VALUES (1, NULL)"));
    }
    for name in SHAPE_TABLES {
        sql.push(format!("CREATE TABLE stage_{name}(v)"));
        sql.push(format!(
            "CREATE TRIGGER tr_{name} AFTER INSERT ON stage_{name} BEGIN \
             INSERT INTO {name}(x) VALUES (NEW.v); END"
        ));
    }
    sql.push("PRAGMA foreign_keys = ON".to_owned());
    sql
}

/// Values bound to `INSERT INTO <t>(x) VALUES (?1)`.
fn bound_values() -> Vec<Value> {
    vec![
        Value::Integer(1),
        Value::Text("01".to_owned()),
        Value::Integer(5),
        Value::Text("5.0".to_owned()),
        Value::Real(5.0),
        Value::Text("2.50".to_owned()),
        Value::Real(2.5),
        Value::Blob(b"01".to_vec()),
        Value::Text("abc".to_owned()),
        Value::Null,
    ]
}

fn frank_param(value: &Value) -> SqliteValue {
    match value {
        Value::Null => SqliteValue::Null,
        Value::Integer(n) => SqliteValue::Integer(*n),
        Value::Real(f) => SqliteValue::Float(*f),
        Value::Text(s) => SqliteValue::from(s.as_str()),
        Value::Blob(b) => SqliteValue::Blob(b.clone().into()),
    }
}

type Outcome = Result<Vec<String>, String>;

fn hex(bytes: &[u8]) -> String {
    format!(
        "X'{}'",
        bytes.iter().map(|b| format!("{b:02X}")).collect::<String>()
    )
}

fn frank_value(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => hex(b),
    }
}

fn stock_value(v: rusqlite::types::ValueRef<'_>) -> String {
    match v {
        rusqlite::types::ValueRef::Null => "NULL".to_owned(),
        rusqlite::types::ValueRef::Integer(n) => n.to_string(),
        rusqlite::types::ValueRef::Real(f) => format!("{f:?}"),
        rusqlite::types::ValueRef::Text(s) => format!("'{}'", String::from_utf8_lossy(s)),
        rusqlite::types::ValueRef::Blob(b) => hex(b),
    }
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT")
}

async fn frank(conn: &Connection, sql: &str) -> Outcome {
    if !returns_rows(sql) {
        return conn
            .execute(sql)
            .await
            .map(|_| Vec::new())
            .map_err(|e| e.to_string());
    }
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(frank_value)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

fn stock_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    if !returns_rows(sql) {
        return conn
            .execute_batch(sql)
            .map(|()| Vec::new())
            .map_err(stock_message);
    }
    let mut statement = conn.prepare(sql).map_err(stock_message)?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(stock_message)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(stock_message)? {
        out.push(
            (0..columns)
                .map(|i| stock_value(row.get_ref_unwrap(i)))
                .collect::<Vec<_>>()
                .join("|"),
        );
    }
    Ok(out)
}

/// Runs `sql` in both engines, records a difference, and returns stock's
/// outcome.
async fn both(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    sql: &str,
    mismatches: &mut Vec<String>,
) -> Outcome {
    let theirs = stock(r, sql);
    let ours = frank(f, sql).await;
    if ours != theirs {
        mismatches.push(format!(
            "{mode}: {sql}\n  fsqlite {ours:?}\n  stock   {theirs:?}"
        ));
    }
    theirs
}

/// Runs `INSERT INTO <table>(x) VALUES (?1)` with `value` bound, directly or
/// through a prepared statement, records a difference, and returns whether
/// stock inserted the row.
async fn both_bound(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    table: &str,
    value: &Value,
    mismatches: &mut Vec<String>,
) -> bool {
    let sql = format!("INSERT INTO {table}(x) VALUES (?1)");
    let theirs = r
        .prepare(&sql)
        .and_then(|mut statement| statement.execute([value]))
        .map_err(stock_message);
    let params = [frank_param(value)];
    let direct = f
        .execute_with_params(&sql, &params)
        .await
        .map_err(|e| e.to_string());
    let prepared = match f.prepare(&sql).await {
        Ok(statement) => f.execute_prepared_with_params(&statement, &params).await,
        Err(e) => Err(e),
    }
    .map_err(|e| e.to_string());
    // The prepared run inserts a second row wherever stock's one run does.
    let again = r
        .prepare(&sql)
        .and_then(|mut statement| statement.execute([value]))
        .map_err(stock_message);
    for (how, ours, theirs) in [("direct", direct, &theirs), ("prepared", prepared, &again)] {
        if &ours != theirs {
            mismatches.push(format!(
                "{mode}: {sql} bound {value:?} ({how})\n  fsqlite {ours:?}\n  stock   {theirs:?}"
            ));
        }
    }
    theirs.is_ok()
}

async fn run_mode(path: Option<&Path>, mode: &str, mismatches: &mut Vec<String>) {
    let (f, r) = match path {
        Some(dir) => (
            Connection::open(dir.join("frank.db").to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.join("stock.db")).unwrap(),
        ),
        None => (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        ),
    };
    for sql in setup_statements() {
        let outcome = both(&f, &r, mode, &sql, mismatches).await;
        assert!(outcome.is_ok(), "{mode}: stock runs {sql}: {outcome:?}");
    }

    // The oracle exercises the case: stock stores INTEGER '01' as 1, which a
    // TEXT parent '01' lacks, and '5.0' as 5, which TEXT '5' matches; and it
    // stores a TEXT child's 5 as '5', which an untyped parent's 5 is not.
    for (sql, inserts) in [
        ("INSERT INTO c_p_text_0(x) VALUES ('01')", false),
        ("INSERT INTO c_p_text_0(x) VALUES ('5.0')", true),
        ("INSERT INTO c_p_none_1(x) VALUES (5)", false),
        ("INSERT INTO c_p_none_0(x) VALUES ('01')", true),
    ] {
        let outcome = both(&f, &r, mode, sql, mismatches).await;
        assert_eq!(
            outcome.is_ok(),
            inserts,
            "{mode}: stock runs {sql}: {outcome:?}"
        );
    }

    let mut refused = 0;
    for (name, _) in child_tables() {
        for value in CHILD_VALUES {
            let insert = format!("INSERT INTO {name}(x) VALUES ({value})");
            if both(&f, &r, mode, &insert, mismatches).await.is_err() {
                refused += 1;
            }
        }
    }
    assert!(refused > 200, "{mode}: stock refuses {refused} inserts");

    for name in SHAPE_TABLES {
        let mut shape_refused = 0;
        for value in CHILD_VALUES {
            for sql in [
                format!("UPDATE {name} SET x = {value} WHERE id = 1"),
                format!("UPDATE {name} SET x = NULL WHERE id = 1"),
                format!("REPLACE INTO {name}(id, x) VALUES (2, {value})"),
                format!(
                    "INSERT INTO {name}(id, x) VALUES (1, {value}) \
                     ON CONFLICT(id) DO UPDATE SET x = excluded.x WHERE {name}.id = 1"
                ),
                format!("UPDATE {name} SET x = NULL WHERE id = 1"),
                format!("INSERT INTO stage_{name} VALUES ({value})"),
                format!("INSERT INTO {name}(x) VALUES ({value}), ({value})"),
            ] {
                if both(&f, &r, mode, &sql, mismatches).await.is_err() {
                    shape_refused += 1;
                }
            }
            // A deferred key is checked at COMMIT, which stock leaves open
            // when the check fails.
            for sql in [
                "BEGIN".to_owned(),
                "PRAGMA defer_foreign_keys = ON".to_owned(),
                format!("INSERT INTO {name}(x) VALUES ({value})"),
            ] {
                let step = both(&f, &r, mode, &sql, mismatches).await;
                assert!(step.is_ok(), "{mode}: stock runs {sql}: {step:?}");
            }
            if both(&f, &r, mode, "COMMIT", mismatches).await.is_err() {
                shape_refused += 1;
                let rollback = both(&f, &r, mode, "ROLLBACK", mismatches).await;
                assert!(rollback.is_ok(), "{mode}: stock rolls back: {rollback:?}");
            }
        }
        // Each refused value is refused by all five shapes that write it
        // (UPDATE, REPLACE, upsert, trigger, multi-row VALUES) and at COMMIT.
        assert!(
            shape_refused >= 6 * 9,
            "{mode}: stock refuses {shape_refused} statements on {name}"
        );
        let mut bound_refused = 0;
        for value in bound_values() {
            if !both_bound(&f, &r, mode, name, &value, mismatches).await {
                bound_refused += 1;
            }
        }
        assert!(
            bound_refused > 0,
            "{mode}: stock refuses a bound value for {name}"
        );
    }

    for (name, _) in child_tables() {
        both(
            &f,
            &r,
            mode,
            &format!("SELECT id, quote(x) FROM {name} ORDER BY id"),
            mismatches,
        )
        .await
        .unwrap();
    }
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// bd-e0e0w — in memory.
#[test]
fn fk_enforcement_looks_up_the_stored_child_key_in_memory_bd_e0e0w() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        run_mode(None, "memory", &mut mismatches).await;
        report(&mismatches);
    });
}

/// bd-e0e0w — in a file.
#[test]
fn fk_enforcement_looks_up_the_stored_child_key_in_a_file_bd_e0e0w() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut mismatches = Vec::new();
        run_mode(Some(dir.path()), "file", &mut mismatches).await;
        report(&mismatches);
    });
}
