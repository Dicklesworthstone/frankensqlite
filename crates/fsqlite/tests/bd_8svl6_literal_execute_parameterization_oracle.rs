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

/// The `i`th statement of each of seven shapes the byte recognizer does not
/// know.
fn unrecognized(shape: usize, i: i64) -> String {
    match shape {
        0 => format!("UPDATE t SET b = 'by a {i}' WHERE a = {}", (i % 60) * 10),
        1 => format!(
            "UPDATE t SET a = a + {i} WHERE b = 'r{i}' AND id < {}",
            i + 9
        ),
        2 => {
            let id = 100 + 2 * i;
            format!(
                "INSERT INTO t(id, a, b) VALUES ({id}, {i}, 'pair {id}'), ({}, -{i}, NULL)",
                id + 1
            )
        }
        3 => format!(
            "INSERT INTO t VALUES ({}, {i}, 'up {i}') \
             ON CONFLICT(id) DO UPDATE SET b = excluded.b, a = a + {i}",
            i % 12
        ),
        4 => format!(
            "INSERT OR REPLACE INTO t VALUES ({}, {i}, 'over {}')",
            i + 5,
            i / 2
        ),
        5 => format!("DELETE FROM t WHERE a BETWEEN {i} AND {}", i + 1),
        // Every second one breaks the UNIQUE key.
        _ => format!(
            "INSERT INTO t(b, a) VALUES ('twice {}', {i}), ('once {i}', 2.5)",
            i / 2
        ),
    }
}

/// bd-w4pr1.38.64: a shape the byte recognizer does not know is learned. Its
/// first statements compile as text; once its program is known not to depend
/// on its literals, the later ones share one program.
#[test]
fn literal_execute_of_any_shape_matches_stock_and_comes_to_share_one_program() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (f, r) = open_pair(
        &dir,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT UNIQUE)",
    );
    let mut diffs = Vec::new();
    for shape in 0..7 {
        let before = f.as_async().compiled_cache_len();
        for i in 1..=30 {
            run_both(&f, &r, &unrecognized(shape, i), &mut diffs);
        }
        let added = f.as_async().compiled_cache_len() - before;
        let like = unrecognized(shape, 1);
        if added > 5 {
            diffs.push(format!(
                "thirty statements like {like} compiled {added} programs"
            ));
        }
        if rows_fsqlite(&f) != rows_stock(&r) {
            diffs.push(format!("rows differ after statements like {like}"));
        }
    }

    // Two equal literals compile to one key and two parameters to two, so
    // every text of this shape must keep compiling for itself.
    let before = f.as_async().compiled_cache_len();
    for i in 1..=30 {
        let sql = format!("UPDATE t SET a = 7 WHERE id = {i} OR id = {}", i + 1);
        run_both(&f, &r, &sql, &mut diffs);
    }
    let added = f.as_async().compiled_cache_len() - before;
    if added < 30 {
        diffs.push(format!("thirty different programs were {added}"));
    }

    // A known shape: a parameter it does not have, and a column that is gone.
    let update = |i: i64| format!("UPDATE t SET a = {i} WHERE b = 'none {i}'");
    for i in 0..6 {
        run_both(&f, &r, &update(i), &mut diffs);
    }
    let sql = update(6);
    match (f.execute(&sql, [1_i64]), r.execute(&sql, [1_i64])) {
        (
            Err(Error::InvalidParameterCount(1, 0)),
            Err(rusqlite::Error::InvalidParameterCount(1, 0)),
        ) => {}
        other => diffs.push(format!("{sql} with one parameter: {other:?}")),
    }
    run_both(&f, &r, "ALTER TABLE t RENAME COLUMN b TO c", &mut diffs);
    let sql = update(7);
    match (f.execute(&sql, []), r.execute(&sql, [])) {
        // Text and place are those of this statement, not of the one whose
        // program it was to share.
        (
            Err(Error::SqlInputError {
                error,
                msg,
                sql: text,
                offset,
            }),
            Err(rusqlite::Error::SqlInputError {
                error: stock_error,
                msg: stock_msg,
                sql: stock_text,
                offset: stock_offset,
            }),
        ) if error.extended_code == stock_error.extended_code
            && (&msg, &text, offset) == (&stock_msg, &stock_text, stock_offset) => {}
        other => diffs.push(format!("{sql}: {other:?}")),
    }
    assert!(
        diffs.is_empty(),
        "{} divergences:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}
