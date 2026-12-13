//! bd-8svl6: the blocking facade's `execute(sql, [])` runs a statement that
//! differs from earlier ones only in its literals through the cached program
//! of its parameterized form, instead of parsing, planning and compiling each
//! text anew.
//!
//! Every statement runs on FrankenSQLite's blocking facade and on bundled
//! `rusqlite` (SQLite 3.54.1) in the same test; change counts, rowids, errors
//! and the final rows must agree. The engagement check reads the compiled
//! program cache, which `prepare` fills once per distinct text: twenty UPDATEs
//! that differ only in literals must add at most one program.

use fsqlite::blocking::{Connection, Error};

/// Every row as SQL text, so a REAL or NULL in any column compares exactly.
type Rows = Vec<(String, String, String)>;
const ROWS_SQL: &str = "SELECT quote(id), quote(a), quote(b) FROM t ORDER BY rowid";

fn rows_fsqlite(conn: &Connection) -> Rows {
    let mut stmt = conn.prepare(ROWS_SQL).expect("fsqlite select");
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("fsqlite query")
        .collect::<Result<_, _>>()
        .expect("fsqlite rows")
}

fn rows_stock(conn: &rusqlite::Connection) -> Rows {
    let mut stmt = conn.prepare(ROWS_SQL).expect("stock select");
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .expect("stock query")
        .collect::<Result<_, _>>()
        .expect("stock rows")
}

fn open_pair(dir: &tempfile::TempDir, table: &str) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(dir.path().join("f.db")).expect("fsqlite open");
    let r = rusqlite::Connection::open(dir.path().join("r.db")).expect("stock open");
    f.execute(table, []).expect("fsqlite setup");
    r.execute(table, []).expect("stock setup");
    let insert = "INSERT INTO t(id, a, b) VALUES (?1, ?2, ?3)";
    for id in 1..=50_i64 {
        let b = format!("r{id}");
        f.execute(insert, (id, id * 10, b.as_str()))
            .expect("fsqlite row");
        r.execute(insert, (id, id * 10, b.as_str()))
            .expect("stock row");
    }
    (f, r)
}

/// Literal statements of every recognized DML shape, with escapes, NULL,
/// signs, floats and a row that does not exist.
fn literal_statements() -> Vec<String> {
    let mut statements = Vec::new();
    for i in 0..20 {
        statements.push(format!(
            "UPDATE t SET b = 'u{i}' WHERE id = {}",
            (i * 7) % 50 + 1
        ));
    }
    for i in 0..5 {
        statements.push(format!("UPDATE t SET a = a + {i} WHERE id = {}", i + 3));
        statements.push(format!("INSERT INTO t(a, b) VALUES ({i}, 'n{i}')"));
        statements.push(format!("DELETE FROM t WHERE id = {}", 40 + i));
    }
    statements.extend(
        [
            "UPDATE t SET b = 'it''s' WHERE id = 7",
            "UPDATE t SET b = NULL WHERE id = 8",
            "UPDATE t SET a = -5 WHERE id = 9",
            "UPDATE t SET a = 2.5 WHERE id = 10",
            "UPDATE t SET b = 'gone' WHERE id = 99999",
            "INSERT INTO t VALUES (500, 1, 'explicit')",
            "DELETE FROM t WHERE id = 500",
        ]
        .map(str::to_owned),
    );
    statements
}

fn run_both(f: &Connection, r: &rusqlite::Connection, sql: &str, diffs: &mut Vec<String>) {
    let fc = f.execute(sql, []).map_err(|e| e.to_string());
    let rc = r.execute(sql, []).map_err(|e| e.to_string());
    if fc != rc {
        diffs.push(format!("{sql}: changes fsqlite={fc:?} stock={rc:?}"));
    }
    let (fi, ri) = (f.last_insert_rowid(), r.last_insert_rowid());
    if fi != ri {
        diffs.push(format!("{sql}: last_insert_rowid fsqlite={fi} stock={ri}"));
    }
}

#[test]
fn literal_execute_matches_stock_and_shares_one_program() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (f, r) = open_pair(
        &dir,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
    );
    let mut diffs = Vec::new();
    let statements = literal_statements();
    let before = f.as_async().compiled_cache_len();
    for sql in &statements[..20] {
        run_both(&f, &r, sql, &mut diffs);
    }
    let added = f.as_async().compiled_cache_len() - before;
    assert!(
        added <= 1,
        "twenty UPDATEs differing only in literals compiled {added} programs"
    );
    for sql in &statements[20..] {
        run_both(&f, &r, sql, &mut diffs);
    }
    // A schema change, then a shape whose program was cached before it.
    for sql in [
        "ALTER TABLE t ADD COLUMN c INTEGER",
        "UPDATE t SET c = 5 WHERE id = 2",
        "UPDATE t SET b = 'after' WHERE id = 3",
    ] {
        run_both(&f, &r, sql, &mut diffs);
    }
    if rows_fsqlite(&f) != rows_stock(&r) {
        diffs.push(format!(
            "rows fsqlite={:?}\nstock={:?}",
            rows_fsqlite(&f),
            rows_stock(&r)
        ));
    }
    assert!(
        diffs.is_empty(),
        "{} divergences:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

#[test]
fn literal_execute_errors_and_non_rowid_keys_match_stock() {
    let dir = tempfile::tempdir().expect("tempdir");
    // `id INT` is not a rowid alias: the UPDATEs and DELETEs below are not
    // admitted and take their own text path, and the INSERTs, which are, run
    // against a table without one. Every answer must match stock.
    let (f, r) = open_pair(&dir, "CREATE TABLE t(id INT, a INTEGER, b TEXT)");
    let mut diffs = Vec::new();
    for sql in literal_statements() {
        run_both(&f, &r, &sql, &mut diffs);
    }
    if rows_fsqlite(&f) != rows_stock(&r) {
        diffs.push(format!(
            "rows fsqlite={:?}\nstock={:?}",
            rows_fsqlite(&f),
            rows_stock(&r)
        ));
    }

    // A recognized shape with a parameter it does not have.
    let sql = "UPDATE t SET b = 'x' WHERE id = 1";
    match (f.execute(sql, [1_i64]), r.execute(sql, [1_i64])) {
        (
            Err(Error::InvalidParameterCount(1, 0)),
            Err(rusqlite::Error::InvalidParameterCount(1, 0)),
        ) => {}
        other => diffs.push(format!("{sql} with one parameter: {other:?}")),
    }
    // A recognized shape naming a column the table lacks.
    let sql = "UPDATE t SET nosuch = 1 WHERE id = 1";
    let fe = f.execute(sql, []).map_err(|e| e.to_string());
    let re = r.execute(sql, []).map_err(|e| e.to_string());
    match (&fe, &re) {
        (Err(fm), Err(rm))
            if fm.contains("no such column: nosuch") && rm.contains("no such column: nosuch") => {}
        _ => diffs.push(format!("{sql}: fsqlite={fe:?} stock={re:?}")),
    }
    run_both(&f, &r, "UPDATE t SET a = 1 WHERE id = 1", &mut diffs);
    assert!(
        diffs.is_empty(),
        "{} divergences:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}
