//! bd-uj2un — ON UPDATE of a foreign key's parent key, under affinity.
//!
//! SQLite compares a parent's old and new key (`old.b IS new.b`) and copies
//! the new key into the children (ON UPDATE CASCADE) after the parent
//! column's affinity, and it checks each re-keyed child as an ordinary child
//! UPDATE: the copied key takes the child column's affinity, then is looked
//! up with the parent key's. So setting an INTEGER key to '1.0' changes no
//! key (no action fires), while re-keying a TEXT parent '5' to '07' fails
//! the statement when an INTEGER child stores the copy as 7. fsqlite compared
//! and copied the key from the UPDATE's row image, before the parent
//! column's affinity, and never checked the re-keyed children.
//!
//! Compared with rusqlite (bundled 3.54.1), in memory and in a file: every
//! parent key affinity against every child column affinity under ON UPDATE
//! CASCADE, with the parent and child rows after each statement; RESTRICT,
//! NO ACTION, SET NULL and CASCADE with keys that the parent's affinity or
//! collation leaves unchanged; a composite key; three-level cascades that
//! fail at the middle table and at the leaf; and a deferred key at COMMIT.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// Parent key declarations; the index names the tables (`p_<i>_<j>`).
const PARENT_KEYS: [&str; 6] = [
    "b TEXT UNIQUE",
    "b NUMERIC UNIQUE",
    "b UNIQUE",
    "b INTEGER UNIQUE",
    "b TEXT COLLATE NOCASE UNIQUE",
    "b REAL UNIQUE",
];

/// Child column types; the index names the tables.
const CHILD_TYPES: [&str; 5] = ["INTEGER", "TEXT", "", "REAL", "NUMERIC"];

/// Parent rows, by rowid.
const PARENT_ROWS: &str = "(1, '5'), (2, 7), (3, '01'), (4, 'abc'), (5, 2.5)";

/// Parent key updates (`{t}` is the parent table).
const UPDATES: [&str; 13] = [
    "UPDATE {t} SET b = '5.0' WHERE rowid = 1",
    "UPDATE {t} SET b = 5 WHERE rowid = 1",
    "UPDATE {t} SET b = '07' WHERE rowid = 2",
    "UPDATE {t} SET b = 8 WHERE rowid = 2",
    "UPDATE {t} SET b = '9' WHERE rowid = 2",
    "UPDATE {t} SET b = '1.0' WHERE rowid = 3",
    "UPDATE {t} SET b = x'3031' WHERE rowid = 3",
    "UPDATE {t} SET b = 'ABC' WHERE rowid = 4",
    "UPDATE {t} SET b = '2.50' WHERE rowid = 5",
    "UPDATE {t} SET b = NULL WHERE rowid = 5",
    "UPDATE {t} SET b = 2.5 WHERE rowid = 5",
    "UPDATE {t} SET b = b || '' WHERE rowid = 1",
    "UPDATE {t} SET b = b + 0 WHERE rowid IN (1, 2)",
];

/// Updates of an INTEGER PRIMARY KEY parent (`ipk_<j>`), whose key is the
/// rowid.
const IPK_UPDATES: [&str; 5] = [
    "UPDATE {t} SET b = '5' WHERE b = 5",
    "UPDATE {t} SET b = 5.0 WHERE b = 5",
    "UPDATE {t} SET b = '6' WHERE b = 5",
    "UPDATE {t} SET b = 8 WHERE b = 7",
    "UPDATE {t} SET b = '09' WHERE b = 1",
];

const ACTIONS: [&str; 4] = ["RESTRICT", "NO ACTION", "SET NULL", "CASCADE"];

/// (parent, child) table pairs of the cascade matrix.
fn pairs() -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    for i in 0..PARENT_KEYS.len() {
        for j in 0..CHILD_TYPES.len() {
            pairs.push((format!("p_{i}_{j}"), format!("c_{i}_{j}")));
        }
    }
    for j in 0..CHILD_TYPES.len() {
        pairs.push((format!("ipk_{j}"), format!("cipk_{j}")));
    }
    pairs
}

fn setup_statements() -> Vec<String> {
    // The bundled SQLite enforces foreign keys by default; some child rows
    // here have no parent once each key takes its own column's affinity.
    // Enforcement comes on after the rows are in.
    let mut sql = vec!["PRAGMA foreign_keys = OFF".to_owned()];
    for (i, key) in PARENT_KEYS.iter().enumerate() {
        for (j, ty) in CHILD_TYPES.iter().enumerate() {
            sql.push(format!("CREATE TABLE p_{i}_{j}({key})"));
            sql.push(format!(
                "INSERT INTO p_{i}_{j}(rowid, b) VALUES {PARENT_ROWS}"
            ));
            sql.push(format!(
                "CREATE TABLE c_{i}_{j}(id INTEGER PRIMARY KEY, \
                 x {ty} REFERENCES p_{i}_{j}(b) ON UPDATE CASCADE)"
            ));
            sql.push(format!(
                "INSERT INTO c_{i}_{j}(x) SELECT b FROM p_{i}_{j} ORDER BY rowid"
            ));
        }
    }
    for (j, ty) in CHILD_TYPES.iter().enumerate() {
        sql.push(format!("CREATE TABLE ipk_{j}(b INTEGER PRIMARY KEY)"));
        sql.push(format!("INSERT INTO ipk_{j} VALUES (5), (7), (1)"));
        sql.push(format!(
            "CREATE TABLE cipk_{j}(id INTEGER PRIMARY KEY, \
             x {ty} REFERENCES ipk_{j}(b) ON UPDATE CASCADE)"
        ));
        sql.push(format!(
            "INSERT INTO cipk_{j}(x) SELECT b FROM ipk_{j} ORDER BY b"
        ));
    }
    for (i, action) in ACTIONS.iter().enumerate() {
        sql.push(format!("CREATE TABLE pa_{i}(b INTEGER UNIQUE)"));
        sql.push(format!("INSERT INTO pa_{i} VALUES (5), (1)"));
        sql.push(format!(
            "CREATE TABLE ca_{i}(id INTEGER PRIMARY KEY, \
             x INTEGER REFERENCES pa_{i}(b) ON UPDATE {action})"
        ));
        sql.push(format!("INSERT INTO ca_{i}(x) VALUES (5), (1)"));
        sql.push(format!("CREATE TABLE pn_{i}(b TEXT COLLATE NOCASE UNIQUE)"));
        sql.push(format!("INSERT INTO pn_{i} VALUES ('abc')"));
        sql.push(format!(
            "CREATE TABLE cn_{i}(id INTEGER PRIMARY KEY, \
             x TEXT REFERENCES pn_{i}(b) ON UPDATE {action})"
        ));
        sql.push(format!("INSERT INTO cn_{i}(x) VALUES ('abc')"));
    }
    for statement in [
        "CREATE TABLE pc(c TEXT, d INTEGER, UNIQUE(c, d))",
        "INSERT INTO pc VALUES ('1', 1), ('a', 2)",
        "CREATE TABLE cc(id INTEGER PRIMARY KEY, z INTEGER, w TEXT, \
         FOREIGN KEY(z, w) REFERENCES pc(c, d) ON UPDATE CASCADE)",
        "INSERT INTO cc(z, w) VALUES (1, '1'), ('a', '2')",
        "CREATE TABLE gp(k TEXT PRIMARY KEY)",
        "INSERT INTO gp VALUES ('5'), ('7')",
        "CREATE TABLE mid(k INTEGER UNIQUE REFERENCES gp(k) ON UPDATE CASCADE)",
        "INSERT INTO mid VALUES (5), (7)",
        "CREATE TABLE leaf(k TEXT REFERENCES mid(k) ON UPDATE CASCADE)",
        "INSERT INTO leaf VALUES ('5'), ('7')",
        "CREATE TABLE gp2(k TEXT PRIMARY KEY)",
        "INSERT INTO gp2 VALUES ('5'), ('7')",
        "CREATE TABLE mid2(k TEXT UNIQUE REFERENCES gp2(k) ON UPDATE CASCADE)",
        "INSERT INTO mid2 VALUES ('5'), ('7')",
        "CREATE TABLE leaf2(k INTEGER REFERENCES mid2(k) ON UPDATE CASCADE)",
        "INSERT INTO leaf2 VALUES (5), (7)",
        "CREATE TABLE pd(b TEXT UNIQUE)",
        "INSERT INTO pd VALUES ('5')",
        "CREATE TABLE cd(id INTEGER PRIMARY KEY, x INTEGER REFERENCES pd(b) \
         ON UPDATE CASCADE DEFERRABLE INITIALLY DEFERRED)",
        "INSERT INTO cd(x) VALUES (5)",
        "PRAGMA foreign_keys = ON",
    ] {
        sql.push(statement.to_owned());
    }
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

/// Runs `sql`, asserts stock's verdict on it, then compares `tables`.
async fn expect(
    f: &Connection,
    r: &rusqlite::Connection,
    mode: &str,
    sql: &str,
    succeeds: bool,
    tables: &[&str],
    mismatches: &mut Vec<String>,
) {
    let outcome = both(f, r, mode, sql, mismatches).await;
    assert_eq!(
        outcome.is_ok(),
        succeeds,
        "{mode}: stock runs {sql}: {outcome:?}"
    );
    for table in tables {
        let rows = both(
            f,
            r,
            mode,
            &format!("SELECT rowid, * FROM {table} ORDER BY rowid"),
            mismatches,
        )
        .await;
        assert!(rows.is_ok(), "{mode}: stock reads {table}: {rows:?}");
    }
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

    // The oracle exercises the case. An INTEGER key set to '1.0' (or 5 to
    // '5' or 5.0) keeps its key, so RESTRICT and NO ACTION allow it and SET
    // NULL leaves the child; a NOCASE key set to 'ABC' from 'abc' likewise
    // (already right). A changed key fires the action.
    for (i, action) in ACTIONS.iter().enumerate() {
        let tables = [format!("ca_{i}"), format!("cn_{i}")];
        let tables = [tables[0].as_str(), tables[1].as_str()];
        for sql in [
            format!("UPDATE pa_{i} SET b = '5' WHERE b = 5"),
            format!("UPDATE pa_{i} SET b = 5.0 WHERE b = 5"),
            format!("UPDATE pa_{i} SET b = '1.0' WHERE b = 1"),
            format!("UPDATE pn_{i} SET b = 'ABC' WHERE b = 'abc'"),
        ] {
            expect(&f, &r, mode, &sql, true, &tables, mismatches).await;
        }
        let changed = format!("UPDATE pa_{i} SET b = 6 WHERE b = 5");
        let allowed = matches!(*action, "SET NULL" | "CASCADE");
        expect(&f, &r, mode, &changed, allowed, &tables, mismatches).await;
    }

    // A composite key: d '1.0' is d 1 (no action); c '01' copies into the
    // INTEGER z as 1, which finds no parent c '01'; ('b', '3') copies as
    // ('b', '3') and finds ('b', 3).
    for (sql, succeeds) in [
        ("UPDATE pc SET d = '1.0' WHERE c = '1'", true),
        ("UPDATE pc SET c = '01' WHERE d = 1", false),
        ("UPDATE pc SET c = 'b', d = '3' WHERE c = 'a'", true),
    ] {
        expect(&f, &r, mode, sql, succeeds, &["pc", "cc"], mismatches).await;
    }

    // Three levels. gp '06' copies into the INTEGER mid as 6, which finds no
    // gp '06'. gp2 '05' copies into the TEXT mid2 as '05' (found), then into
    // the INTEGER leaf2 as 5, which finds no mid2 '05'. '8' and '9' round-
    // trip at every level.
    for (sql, succeeds) in [
        ("UPDATE gp SET k = '06' WHERE k = '5'", false),
        ("UPDATE gp SET k = '8' WHERE k = '7'", true),
        ("UPDATE gp2 SET k = '05' WHERE k = '5'", false),
        ("UPDATE gp2 SET k = '9' WHERE k = '7'", true),
    ] {
        expect(
            &f,
            &r,
            mode,
            sql,
            succeeds,
            &["gp", "mid", "leaf", "gp2", "mid2", "leaf2"],
            mismatches,
        )
        .await;
    }

    // A deferred key fails at COMMIT, which stock leaves open; a key whose
    // copy finds its parent commits.
    for (sql, succeeds) in [
        ("BEGIN", true),
        ("UPDATE pd SET b = '05' WHERE b = '5'", true),
        ("COMMIT", false),
        ("ROLLBACK", true),
        ("BEGIN", true),
        ("UPDATE pd SET b = '7' WHERE b = '5'", true),
        ("COMMIT", true),
    ] {
        expect(&f, &r, mode, sql, succeeds, &["pd", "cd"], mismatches).await;
    }

    // Every parent key affinity against every child column affinity.
    let mut refused = 0;
    let mut cascaded = 0;
    for (parent, child) in pairs() {
        let updates: &[&str] = if parent.starts_with("ipk_") {
            &IPK_UPDATES
        } else {
            &UPDATES
        };
        for update in updates {
            let sql = update.replace("{t}", &parent);
            if both(&f, &r, mode, &sql, mismatches).await.is_err() {
                refused += 1;
            } else {
                cascaded += 1;
            }
            for (table, column) in [(&parent, "b"), (&child, "x")] {
                let rows = both(
                    &f,
                    &r,
                    mode,
                    &format!("SELECT rowid, quote({column}) FROM {table} ORDER BY rowid"),
                    mismatches,
                )
                .await;
                assert!(rows.is_ok(), "{mode}: stock reads {table}: {rows:?}");
            }
        }
    }
    assert!(
        refused >= 40 && cascaded >= 300,
        "{mode}: stock refuses {refused} and runs {cascaded} parent key updates"
    );
}

fn report(mismatches: &[String]) {
    assert!(
        mismatches.is_empty(),
        "{} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

/// bd-uj2un — in memory.
#[test]
fn fk_parent_key_update_applies_affinity_and_checks_cascaded_children_in_memory_bd_uj2un() {
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        run_mode(None, "memory", &mut mismatches).await;
        report(&mismatches);
    });
}

/// bd-uj2un — in a file.
#[test]
fn fk_parent_key_update_applies_affinity_and_checks_cascaded_children_in_a_file_bd_uj2un() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut mismatches = Vec::new();
        run_mode(Some(dir.path()), "file", &mut mismatches).await;
        report(&mismatches);
    });
}
