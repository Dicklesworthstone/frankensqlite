//! bd-iiodq — PRAGMA foreign_key_check looks a child key up with the parent
//! key's affinity, as stock does.
//!
//! Stock gives the child values the parent key's affinity (`OP_Affinity`),
//! then probes the parent key (`OP_Found`, or `OP_SeekRowid` for an INTEGER
//! PRIMARY KEY) under the parent's collation; the stored child value takes no
//! affinity from its own column, as a plain `=` would give it. So a child
//! INTEGER 1 has no parent TEXT '01', while a child TEXT 'abc' does have a
//! parent NUMERIC 'abc', and a child blob x'3031' has no parent TEXT '01'.
//! Enforcement looks keys up the same way (bd-e0e0w), so the check reports
//! exactly the rows enforcement would refuse.
//!
//! Every child column affinity against every parent key affinity (plus an
//! implicit INTEGER PRIMARY KEY parent, a composite key and a WITHOUT ROWID
//! child), compared with rusqlite (bundled 3.54.1) in memory and in a file:
//! each child table's check, the table-valued form and the whole-database
//! check. (Enforcement's lookup is bd-e0e0w's keeper.)

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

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

/// One child value per row, so a reported rowid names the value.
const CHILD_VALUES: [&str; 19] = [
    "1", "'01'", "5", "'5'", "'5.0'", "7", "'7'", "x'3031'", "x'01'", "1.0", "'1.0'", "3.0", "'3'",
    "'abc'", "'ABC'", "2.5", "'2.50'", "'x1'", "NULL",
];

fn child_tables() -> Vec<(String, String)> {
    let mut tables = Vec::new();
    for (parent, _, _) in PARENTS {
        for (i, ty) in CHILD_TYPES.iter().enumerate() {
            tables.push((
                format!("c_{parent}_{i}"),
                format!("CREATE TABLE c_{parent}_{i}(x {ty} REFERENCES {parent}(b))"),
            ));
        }
    }
    for (i, ty) in CHILD_TYPES.iter().enumerate() {
        tables.push((
            format!("c_implicit_{i}"),
            format!("CREATE TABLE c_implicit_{i}(x {ty} REFERENCES p_ipk)"),
        ));
    }
    tables
}

fn setup_statements() -> Vec<String> {
    // The bundled SQLite enforces foreign keys by default; the check needs
    // rows that enforcement would refuse.
    let mut sql = vec!["PRAGMA foreign_keys = OFF".to_owned()];
    for (parent, key, rows) in PARENTS {
        sql.push(format!("CREATE TABLE {parent}({key})"));
        sql.push(format!("INSERT INTO {parent} VALUES {rows}"));
    }
    let values = CHILD_VALUES
        .iter()
        .map(|v| format!("({v})"))
        .collect::<Vec<_>>()
        .join(", ");
    for (name, create) in child_tables() {
        sql.push(create);
        sql.push(format!("INSERT INTO {name} VALUES {values}"));
    }
    sql.push("CREATE TABLE p_comp(c TEXT, d INTEGER, UNIQUE(c, d))".to_owned());
    sql.push("INSERT INTO p_comp VALUES ('01', 2), ('7', 7)".to_owned());
    sql.push(
        "CREATE TABLE c_comp(z INTEGER, w TEXT, FOREIGN KEY(z, w) REFERENCES p_comp(c, d))"
            .to_owned(),
    );
    sql.push(
        "INSERT INTO c_comp VALUES (1, '2'), ('01', '2'), (7, '7'), ('7', 7.0), (1, NULL), \
         (x'3031', 2)"
            .to_owned(),
    );
    sql.push(
        "CREATE TABLE c_wr(k PRIMARY KEY, x INTEGER REFERENCES p_text(b)) WITHOUT ROWID".to_owned(),
    );
    sql.push("INSERT INTO c_wr VALUES (1, 1), (2, '01'), (3, '5'), (4, NULL)".to_owned());
    sql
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

async fn frank(conn: &Connection, sql: &str) -> Outcome {
    if !sql.starts_with("SELECT") && !sql.starts_with("PRAGMA") {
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
    if !sql.starts_with("SELECT") && !sql.starts_with("PRAGMA") {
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

/// Runs `sql` in both engines, records a difference (order-insensitive when
/// `sorted`), and returns stock's outcome.
async fn both(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    sql: &str,
    sorted: bool,
    mismatches: &mut Vec<String>,
) -> Outcome {
    let mut theirs = stock(r, sql);
    let mut ours = frank(f, sql).await;
    if sorted {
        for rows in [&mut theirs, &mut ours].into_iter().flatten() {
            rows.sort();
        }
    }
    if ours != theirs {
        mismatches.push(format!(
            "{mode}: {sql}\n  fsqlite {ours:?}\n  stock   {theirs:?}"
        ));
    }
    theirs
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
        let outcome = both(&f, &r, mode, &sql, false, mismatches).await;
        assert!(outcome.is_ok(), "{mode}: stock runs {sql}: {outcome:?}");
    }

    // The oracle exercises the case: stock reports the INTEGER child's 1 and
    // '01' (stored 1) against TEXT '01', and the untyped child's blob
    // x'3031', but not the TEXT child's 'abc' against NUMERIC 'abc'.
    let int_vs_text = both(
        &f,
        &r,
        mode,
        "PRAGMA foreign_key_check(c_p_text_0)",
        false,
        mismatches,
    )
    .await
    .unwrap();
    for rowid in [1, 2] {
        assert!(
            int_vs_text.contains(&format!("'c_p_text_0'|{rowid}|'p_text'|0")),
            "{mode}: stock reports row {rowid}: {int_vs_text:?}"
        );
    }
    let blob_vs_text = both(
        &f,
        &r,
        mode,
        "PRAGMA foreign_key_check(c_p_text_2)",
        false,
        mismatches,
    )
    .await
    .unwrap();
    assert!(
        blob_vs_text.contains(&"'c_p_text_2'|8|'p_text'|0".to_owned()),
        "{mode}: stock reports the blob x'3031': {blob_vs_text:?}"
    );
    let text_vs_numeric = both(
        &f,
        &r,
        mode,
        "PRAGMA foreign_key_check(c_p_num_1)",
        false,
        mismatches,
    )
    .await
    .unwrap();
    assert!(
        !text_vs_numeric.contains(&"'c_p_num_1'|14|'p_num'|0".to_owned()),
        "{mode}: stock finds TEXT 'abc' in NUMERIC 'abc': {text_vs_numeric:?}"
    );

    let mut checked = vec!["c_comp".to_owned(), "c_wr".to_owned()];
    checked.extend(child_tables().into_iter().map(|(name, _)| name));
    for name in &checked {
        both(
            &f,
            &r,
            mode,
            &format!("PRAGMA foreign_key_check({name})"),
            false,
            mismatches,
        )
        .await
        .unwrap();
        both(
            &f,
            &r,
            mode,
            &format!("SELECT * FROM pragma_foreign_key_check('{name}')"),
            false,
            mismatches,
        )
        .await
        .unwrap();
    }
    // Stock walks the schema's hash table, so the whole-database check is
    // compared as a set of rows.
    let all = both(&f, &r, mode, "PRAGMA foreign_key_check", true, mismatches)
        .await
        .unwrap();
    assert!(all.len() > 100, "{mode}: stock reports {} rows", all.len());
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// bd-iiodq — in memory.
#[test]
fn foreign_key_check_applies_the_parent_key_affinity_in_memory_bd_iiodq() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        run_mode(None, "memory", &mut mismatches).await;
        report(&mismatches);
    });
}

/// bd-iiodq — in a file.
#[test]
fn foreign_key_check_applies_the_parent_key_affinity_in_a_file_bd_iiodq() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut mismatches = Vec::new();
        run_mode(Some(dir.path()), "file", &mut mismatches).await;
        report(&mismatches);
    });
}
