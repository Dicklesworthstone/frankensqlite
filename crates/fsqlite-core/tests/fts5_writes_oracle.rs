#![recursion_limit = "512"]

//! Writes to FTS5 tables and the commands they take, compared with stock.
//!
//! A DELETE, an UPDATE, an `INSERT OR REPLACE` or a `'delete'` command used to
//! load the whole index into memory and write all of it again, and on a
//! reopened table so did the first INSERT and any read that was not a MATCH.
//! They now append one segment with delete markers, as stock does. Of the
//! other commands, the settings were not implemented at all. Every step below
//! is run on both engines, on files made by either, with the table created on
//! the same connection, opened once, or reopened before each step.

use std::path::Path;

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

const STORED_OPTIONS: &[&str] = &[
    "",
    ", detail=column",
    ", detail=none",
    ", columnsize=0",
    ", prefix='2 3'",
    ", tokenize='porter unicode61'",
    ", prefix='1', detail=none, columnsize=0",
];

/// Each group runs on one connection; the reopening mode reopens between them.
const STORED_GROUPS: &[&[&str]] = &[
    &["INSERT INTO f(rowid, title, body) VALUES \
       (1,'alpha one','alpha beta gamma'),(2,'beta two','beta beta delta'),\
       (3,'gamma','alpha alpha alpha epsilon'),(5,'','zeta eta theta'),(9,'nine','alpha beta')"],
    &["INSERT INTO f(title, body) VALUES ('ten','alpha zeta')"],
    &[
        "DELETE FROM f WHERE rowid = 2",
        "DELETE FROM f WHERE rowid = 2",
    ],
    // The highest rowid is free again after its row is gone.
    &["DELETE FROM f WHERE rowid = 10"],
    &["INSERT INTO f(title, body) VALUES ('ten again','iota beta')"],
    &["UPDATE f SET body = 'alpha beta kappa' WHERE rowid = 3"],
    &["UPDATE f SET body = body WHERE rowid = 3"],
    &["UPDATE f SET title = 'renamed ' || title WHERE rowid >= 5"],
    &["UPDATE f SET body = 'omega ' || body WHERE f MATCH 'alpha'"],
    &["INSERT OR REPLACE INTO f(rowid, title, body) VALUES \
       (3,'replaced','mu nu alpha'),(4,'new','alpha xi'),(4,'newer','beta xi')"],
    // A conflict undoes the whole statement.
    &["INSERT INTO f(rowid, title, body) VALUES (20,'twenty','alpha'),(3,'dup','alpha')"],
    &["REPLACE INTO f(title, body) VALUES ('auto','omicron')"],
    &["INSERT INTO f(rowid, title, body) VALUES \
       (-7,'negative','alpha pi'),(4000000000,'big','pi rho')"],
    &["INSERT INTO f(rowid, title, body) VALUES (30, NULL, 42),(31, 3.5, 'sigma 42'),(32,'','')"],
    &["DELETE FROM f WHERE rowid IN (30, 32, 77)"],
    &["UPDATE f SET rowid = 100 WHERE rowid = 1"],
    &["UPDATE f SET rowid = rowid + 1 WHERE rowid BETWEEN 3 AND 5"],
    &["UPDATE OR REPLACE f SET rowid = 9, body = 'moved alpha' WHERE rowid = 3"],
    &["UPDATE OR IGNORE f SET rowid = 9 WHERE rowid = 5"],
    &["UPDATE f SET rowid = rowid + 1000 WHERE rowid > 0 AND rowid < 1000"],
    &[
        "BEGIN",
        "DELETE FROM f WHERE f MATCH 'alpha'",
        "INSERT INTO f(title, body) VALUES ('in txn','alpha tau')",
        "ROLLBACK",
    ],
    &[
        "BEGIN",
        "UPDATE f SET body = 'upsilon alpha' WHERE rowid > 1005",
        "SAVEPOINT s",
        "DELETE FROM f WHERE rowid > 1000",
        "INSERT INTO f(title, body) VALUES ('undone','alpha tau')",
        "ROLLBACK TO s",
        "RELEASE s",
        "INSERT INTO f(rowid, title, body) VALUES (77,'kept','alpha phi')",
        "COMMIT",
    ],
    // New values that name the row.
    &["UPDATE f SET title = 'nr ' || rowid, body = body || ' ' || f._rowid_ WHERE rowid < 1006"],
    &["UPDATE f AS g SET body = body || ' alpha ' || g.oid WHERE g.rowid = 1009"],
    &["INSERT INTO f(rowid, title, body) VALUES (40, x'616c706861', 'blob title')"],
    &["UPDATE f SET body = 'blob row changed' WHERE rowid = 40"],
    &["DELETE FROM f WHERE rowid = 40"],
    // Enough single-row statements for the segments to merge twice over.
    &["INSERT INTO f(title, body) VALUES ('a1','alpha chi')"],
    &["INSERT INTO f(title, body) VALUES ('a2','alpha psi')"],
    &["DELETE FROM f WHERE rowid = 77"],
    &["INSERT INTO f(title, body) VALUES ('a3','beta psi')"],
    &["UPDATE f SET body = 'psi chi alpha' WHERE title = 'a1'"],
    &["DELETE FROM f WHERE title = 'a2'"],
    &["INSERT INTO f(title, body) VALUES ('a4','gamma psi')"],
    &["UPDATE f SET title = 'a5' WHERE title = 'a4'"],
    &["DELETE FROM f WHERE title = 'a3'"],
    &["INSERT INTO f(title, body) VALUES ('a6','delta psi'),('a7','alpha alpha')"],
    &["UPDATE f SET body = body || ' tail' WHERE title >= 'a5' AND title < 'b'"],
    &["DELETE FROM f WHERE rowid = -7"],
    &["INSERT INTO f(f) VALUES ('optimize')"],
    &["DELETE FROM f WHERE title = 'a6'"],
    // Each `OR` clause decides about a taken rowid in its own way.
    &[
        "INSERT OR IGNORE INTO f(rowid, title, body) VALUES \
         (500,'or','alpha one'),(500,'dup','beta'),(501,'or','alpha two')",
        "INSERT OR IGNORE INTO f(rowid, title, body) VALUES (500,'dup','alpha one')",
    ],
    &["INSERT OR FAIL INTO f(rowid, title, body) VALUES \
         (502,'or','alpha three'),(500,'dup','beta'),(503,'or','never')"],
    &["INSERT OR ABORT INTO f(rowid, title, body) VALUES (504,'or','never'),(500,'dup','beta')"],
    &["INSERT OR ABORT INTO f(title, body) VALUES ('or','next rowid')"],
    &[
        "BEGIN",
        "INSERT INTO f(rowid, title, body) VALUES (5000000000,'undone','alpha')",
        "INSERT OR ROLLBACK INTO f(rowid, title, body) VALUES (505,'or','never'),(500,'dup','beta')",
        "COMMIT",
    ],
    &[
        "UPDATE OR FAIL f SET rowid = CASE rowid WHEN 500 THEN 600 ELSE 502 END \
         WHERE rowid IN (500, 501)",
    ],
    &["DELETE FROM f"],
    &["INSERT INTO f(title, body) VALUES ('after empty','alpha omega')"],
    &[
        "DELETE FROM f",
        "INSERT INTO f(rowid, title, body) VALUES (6,'six','alpha')",
    ],
];

const EXTERNAL_OPTIONS: &[&str] = &[
    "",
    ", columnsize=0",
    ", detail=none",
    ", detail=column, prefix='2 3'",
    ", tokenize='porter unicode61'",
];

/// The index over the table `d`. Where a step leaves the two apart, stock
/// decides what that looks like.
const EXTERNAL_GROUPS: &[&[&str]] = &[
    &[
        "INSERT INTO d VALUES (1,'red fox','one two'),(2,'red hen','two three'),\
         (3,'blue fox','three'),(5,7,'4 5'),(9,NULL,'alpha beta')",
        "INSERT INTO f(f) VALUES('rebuild')",
    ],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 1, 'red fox', 'one two')"],
    // It is not in the index any more.
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 1, 'red fox', 'one two')"],
    &["INSERT INTO f(rowid, title, body) VALUES(1, 'red fox', 'one two')"],
    // The columns in any order, any case, values that convert, no rowid.
    &["INSERT INTO f(f, body, rowid, title) VALUES('delete', 'one two', 1, 'red fox')"],
    &["INSERT INTO f(title, body, F, rowid) VALUES('red hen', 'two three', 'DELETE', '2')"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', NULL, 'blue fox', 'three')"],
    &["INSERT INTO f(f, title, body) VALUES('delete', 'blue fox', 'three')"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 'x', 'blue fox', 'three')"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 3.0, 'blue fox', 'three')"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    // Values that were not indexed: the other terms stay, or it is corrupt.
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 2, 'red', 'two')"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 1, 'a b c d e f g h i j k l m', 'x')"],
    &["INSERT INTO f(f, rowid) VALUES('delete', 3)"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    // Many rows in one statement, and commands next to ordinary rows.
    &["INSERT INTO f(f, rowid, title, body) VALUES \
         ('delete', 1, 'red fox', 'one two'), ('delete', 2, 'red hen', 'two three')"],
    &["INSERT INTO f(f, rowid, title, body) SELECT 'delete', id, title, body FROM d WHERE id >= 3"],
    &["INSERT INTO f(rowid, title, body) SELECT id, title, body FROM d"],
    &[
        "INSERT INTO f(f, rowid, title, body) VALUES (NULL, 20, 'red twenty', 'x'), \
         ('delete', 3, 'blue fox', 'three'), (NULL, 21, 'red more', 'y')",
    ],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    // Without a rowid.
    &["INSERT INTO f(title, body) VALUES('red six', 'x')"],
    &["INSERT INTO f(title, body) VALUES('red seven', 'x'), ('red eight', 'y')"],
    &["INSERT INTO f(rowid, title, body) VALUES(NULL, 'red nine', 'x')"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    // A row that is refused undoes its own statement and no more.
    &[
        "BEGIN",
        "INSERT INTO f(f, rowid, title, body) VALUES('delete', 2, 'red hen', 'two three')",
        "INSERT INTO f(f, rowid, title, body) VALUES ('delete', 1, 'red fox', 'one two'), \
         ('delete', 1, 'a b c d e f g h i j k l m', 'x')",
        "COMMIT",
    ],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    // SQL writes to the index take the old values from `d` and leave it alone.
    &["DELETE FROM f WHERE rowid = 1"],
    &["DELETE FROM f WHERE rowid = 1"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["DELETE FROM f WHERE f MATCH 'red'"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["UPDATE f SET title = 'green cow' WHERE rowid = 1"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["UPDATE f SET body = body || ' more'"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["UPDATE f SET rowid = 40 WHERE rowid = 1"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &[
        "UPDATE d SET title = 'green fox' WHERE id = 1",
        "DELETE FROM f WHERE rowid = 1",
    ],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &[
        "DELETE FROM d WHERE id = 1",
        "DELETE FROM f WHERE rowid = 1",
    ],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["DELETE FROM f"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["INSERT INTO f(f) VALUES('delete-all')"],
    &["INSERT INTO f(rowid, title, body) SELECT id, title, body FROM d"],
    &["BEGIN", "INSERT INTO f(f) VALUES('delete-all')", "ROLLBACK"],
    &[
        "BEGIN",
        "INSERT INTO f(f) VALUES('delete-all')",
        "INSERT INTO f(rowid, title, body) VALUES(2, 'red hen', 'two three')",
        "SAVEPOINT s",
        "INSERT INTO f(f) VALUES('rebuild')",
        "ROLLBACK TO s",
        "RELEASE s",
        "ROLLBACK",
    ],
    &[
        "BEGIN",
        "UPDATE d SET title = 'red all'",
        "INSERT INTO f(f) VALUES('rebuild')",
        "ROLLBACK",
    ],
    // Kept in step by the triggers of stock's documentation.
    &[
        "CREATE TRIGGER d_ai AFTER INSERT ON d BEGIN \
         INSERT INTO f(rowid, title, body) VALUES (new.id, new.title, new.body); END",
        "CREATE TRIGGER d_ad AFTER DELETE ON d BEGIN \
         INSERT INTO f(f, rowid, title, body) VALUES('delete', old.id, old.title, old.body); END",
        "CREATE TRIGGER d_au AFTER UPDATE ON d BEGIN \
         INSERT INTO f(f, rowid, title, body) VALUES('delete', old.id, old.title, old.body); \
         INSERT INTO f(rowid, title, body) VALUES (new.id, new.title, new.body); END",
    ],
    &["INSERT INTO d(title, body) VALUES('red ant', 'nine')"],
    &["UPDATE d SET title = 'red fox two' WHERE id = 3"],
    &["DELETE FROM d WHERE id = 2"],
    &["UPDATE d SET body = body || ' three'"],
    &["UPDATE d SET id = id + 100 WHERE id > 4"],
    &["INSERT INTO d VALUES(300, 'red', 'one'), (3, 'red', 'refused')"],
    // The triggers' own INSERTs run under the clause of the statement.
    &["INSERT OR IGNORE INTO d VALUES(301, 'red or', 'one'), (3, 'red dup', 'x')"],
    &[
        "INSERT OR FAIL INTO d VALUES(302, 'red fail', 'one'), (3, 'red dup', 'x'), (303, 'no', 'x')",
    ],
    &["INSERT OR ABORT INTO d VALUES(304, 'red abort', 'one')"],
    &[
        "BEGIN",
        "INSERT OR ROLLBACK INTO d VALUES(305, 'red', 'one'), (3, 'red dup', 'x')",
        "COMMIT",
    ],
    &[
        "INSERT INTO d VALUES(3, 'red upsert', 'three') ON CONFLICT(id) DO UPDATE SET title = excluded.title",
    ],
    &[
        "INSERT INTO d VALUES(3, 'red nothing', 'three'), (306, 'red new', 'two') ON CONFLICT DO NOTHING",
    ],
    &["UPDATE OR IGNORE d SET id = 3, title = 'red moved' WHERE id IN (301, 302)"],
    &["UPDATE OR REPLACE d SET title = 'red replaced' WHERE id = 301"],
    // REPLACE deletes without firing the delete trigger, so the old words stay.
    &[
        "INSERT OR REPLACE INTO d VALUES(301, 'red again', 'two')",
        "INSERT INTO f(f) VALUES('rebuild')",
    ],
    &[
        "BEGIN",
        "INSERT INTO d(title, body) VALUES('red bee', 'two')",
        "DELETE FROM d WHERE id = 3",
        "SAVEPOINT s",
        "UPDATE d SET title = 'red fox three'",
        "ROLLBACK TO s",
        "COMMIT",
    ],
    &[
        "BEGIN",
        "DELETE FROM d",
        "INSERT INTO d VALUES(1, 'red fox', 'one')",
        "ROLLBACK",
    ],
    &["DELETE FROM d"],
    &["INSERT INTO d VALUES(4, 'red fox', 'one'), (5, 'fox', 'two')"],
];

const CONTENTLESS_OPTIONS: &[&str] = &[
    "",
    ", columnsize=0",
    ", detail=none",
    ", detail=column, prefix='2 3'",
    ", contentless_delete=1",
];

const CONTENTLESS_GROUPS: &[&[&str]] = &[
    &[
        "INSERT INTO f(rowid, title, body) VALUES (1,'red fox','one two'),(2,'red hen','two three'),\
         (3,'blue fox','three'),(5,7,'4 5'),(9,NULL,'alpha beta')",
    ],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 1, 'red fox', 'one two')"],
    &["INSERT INTO f(rowid, title, body) VALUES(1, 'red fox', 'one two again')"],
    &["INSERT INTO f(title, body) VALUES('red six', 'x')"],
    &["INSERT INTO f(title, body) VALUES('red seven', 'x'), ('red eight', 'y')"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 2, 'red', 'two')"],
    &["INSERT INTO f(f, rowid, title, body) \
         VALUES('delete', 3, 'a b c d e f g h i j k l m n o p', 'x')"],
    &[
        "INSERT INTO f(f, title, body, rowid) VALUES ('delete', 'red six', 'x', 10), \
         (NULL, 'red fifty', 'y', 50), ('delete', 'blue fox', 'three', 3)",
    ],
    &["BEGIN", "INSERT INTO f(f) VALUES('delete-all')", "ROLLBACK"],
    &["INSERT INTO f(f) VALUES('rebuild')"],
    &["DELETE FROM f WHERE rowid = 50"],
    &["UPDATE f SET title = 'red fifty-one', body = 'z' WHERE rowid = 50"],
    &["INSERT INTO f(f) VALUES('optimize')"],
    &["INSERT INTO f(f) VALUES('delete-all')"],
    &["INSERT INTO f(title, body) VALUES('red first', 'x')"],
];

/// `INSERT INTO f(f, ...)` on a table that keeps its rows.
const COMMAND_GROUPS: &[&[&str]] = &[
    &[
        "INSERT INTO f(rowid, title, body) VALUES (1,'red fox','one two'),(2,'fox','red hen three'),\
         (7,'blue','fox red red')",
    ],
    &["INSERT INTO f(f, rank) VALUES('automerge', 8)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 1)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 64)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 65)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', '9')"],
    &["INSERT INTO f(f, rank) VALUES('automerge', -1)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 8.0)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 'many')"],
    &[
        "INSERT INTO f(f, rank) VALUES('automerge', NULL)",
        "INSERT INTO f(f) VALUES('automerge')",
    ],
    &[
        "INSERT INTO f(rank, f) VALUES(2, 'usermerge')",
        "INSERT INTO f(rank, f) VALUES(1, 'usermerge')",
    ],
    &[
        "INSERT INTO f(f, rank) VALUES('usermerge', 16)",
        "INSERT INTO f(f, rank) VALUES('usermerge', 17)",
    ],
    &[
        "INSERT INTO f(f, rank) VALUES('crisismerge', 1)",
        "INSERT INTO f(f, rank) VALUES('crisismerge', 9000)",
    ],
    &["INSERT INTO f(f, rank) VALUES('crisismerge', -1)"],
    &[
        "INSERT INTO f(f, rank) VALUES('deletemerge', -5)",
        "INSERT INTO f(f, rank) VALUES('deletemerge', 400)",
    ],
    &["INSERT INTO f(f, rank) VALUES('deletemerge', 'x')"],
    &[
        "INSERT INTO f(f, rank) VALUES('hashsize', 5000)",
        "INSERT INTO f(f, rank) VALUES('hashsize', 0)",
    ],
    &[
        "INSERT INTO f(f, rank) VALUES('pgsz', 31)",
        "INSERT INTO f(f, rank) VALUES('pgsz', 70000)",
    ],
    &["INSERT INTO f(f, rank) VALUES('pgsz', 64)"],
    &[
        "INSERT INTO f(title, body) VALUES('after pgsz', 'some words that need more than one small page')",
    ],
    &[
        "INSERT INTO f(f, rank) VALUES('secure-delete', -1)",
        "INSERT INTO f(f, rank) VALUES('insttoken', 0)",
    ],
    &["INSERT INTO f(f, rank) VALUES('rank', 'bm25(10.0, 1.0)')"],
    &[
        "INSERT INTO f(f, rank) VALUES('rank', 'bm25(10.0')",
        "INSERT INTO f(f, rank) VALUES('rank', NULL)",
    ],
    // Any name is stored; the query that reads `rank` looks it up.
    &["INSERT INTO f(f, rank) VALUES('rank', 'nosuch(1)')"],
    &["INSERT INTO f(f, rank) VALUES('rank', 'bm25(1.0, 5.0)')"],
    &["INSERT INTO f(f, rank) VALUES('AutoMerge', 5)"],
    &["INSERT INTO f(f, rank) VALUES('automerge', 6), ('usermerge', 5)"],
    // The second row is refused, so the first is undone.
    &["INSERT INTO f(f, rank) VALUES('automerge', 3), ('usermerge', 99)"],
    &[
        "BEGIN",
        "INSERT INTO f(f, rank) VALUES('hashsize', 777)",
        "INSERT INTO f(f, rank) VALUES('automerge', 3), ('usermerge', 99)",
        "COMMIT",
    ],
    &["INSERT INTO f(f, rank) SELECT 'crisismerge', 20 UNION ALL SELECT 'hashsize', 4096"],
    &["INSERT INTO f(f, rowid, title) VALUES(NULL, 8, 'red row'), ('optimize', NULL, NULL)"],
    &["INSERT INTO f(f, rowid, title) VALUES(NULL, 18, 'red row'), ('optimize', NULL, NULL)"],
    &[
        "BEGIN",
        "INSERT INTO f(f, rank) VALUES('automerge', 11)",
        "ROLLBACK",
    ],
    &[
        "BEGIN",
        "SAVEPOINT s",
        "INSERT INTO f(f, rank) VALUES('rank', 'bm25(0.5, 0.5)')",
        "ROLLBACK TO s",
        "COMMIT",
    ],
    &[
        "INSERT INTO f(f) VALUES('nonsense')",
        "INSERT INTO f(f) VALUES(5)",
        "INSERT INTO f(f) VALUES('')",
    ],
    &["INSERT INTO f(f, nosuch) VALUES('optimize', 1)"],
    &["INSERT INTO f(rowid, title) VALUES(1, 'x') ON CONFLICT DO NOTHING"],
    &["INSERT INTO f(f) VALUES('optimize', 1)"],
    &["INSERT INTO f(f, rowid, title, body) VALUES('delete', 1, 'red fox', 'one two')"],
    &["INSERT INTO f(f) VALUES('delete-all')"],
    &[
        "INSERT INTO f(f) VALUES('flush')",
        "INSERT INTO f(f) VALUES('Merge')",
    ],
    &[
        "INSERT INTO f(f, rank) VALUES('merge', 4)",
        "INSERT INTO f(f, rank) VALUES('merge', -4)",
    ],
    &["INSERT INTO f(f, rank) VALUES('integrity-check', 1)"],
    &["INSERT INTO f(title, body) VALUES('next', 'red')"],
    &["DELETE FROM f WHERE rowid = 2"],
    &["INSERT INTO f(f) VALUES('REBUILD')"],
];

/// A table with the steps to run on it.
struct Kind {
    /// Makes it, with the options in the place of `OPTIONS`.
    setup: &'static [&'static str],
    options: &'static [&'static str],
    groups: &'static [&'static [&'static str]],
    /// Whether errors must have stock's text too.
    messages: bool,
    /// Whether the index matches the content when all steps are done.
    in_step: bool,
}

const STORED: Kind = Kind {
    setup: &["CREATE VIRTUAL TABLE f USING fts5(title, body OPTIONS)"],
    options: STORED_OPTIONS,
    groups: STORED_GROUPS,
    messages: false,
    in_step: true,
};
const EXTERNAL: Kind = Kind {
    setup: &[
        "CREATE TABLE d(id INTEGER PRIMARY KEY, title, body)",
        "CREATE VIRTUAL TABLE f USING fts5(title, body, content='d', content_rowid='id' OPTIONS)",
    ],
    options: EXTERNAL_OPTIONS,
    groups: EXTERNAL_GROUPS,
    messages: true,
    in_step: true,
};
const CONTENTLESS: Kind = Kind {
    setup: &["CREATE VIRTUAL TABLE f USING fts5(title, body, content='' OPTIONS)"],
    options: CONTENTLESS_OPTIONS,
    groups: CONTENTLESS_GROUPS,
    messages: true,
    in_step: true,
};
const COMMANDS: Kind = Kind {
    setup: &["CREATE VIRTUAL TABLE f USING fts5(title, body OPTIONS)"],
    options: &["", ", detail=none"],
    groups: COMMAND_GROUPS,
    messages: true,
    in_step: true,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// The table is created on the connection that writes to it.
    Created,
    /// Stock makes the file and writes the first group.
    StockMade,
    /// Both engines reopen before every group.
    Reopened,
}

fn ours_text(value: &SqliteValue) -> String {
    if value.is_null() {
        "NULL".to_owned()
    } else {
        value.to_text()
    }
}

async fn ours(conn: &Connection, sql: &str) -> Vec<String> {
    try_ours(conn, sql)
        .await
        .unwrap_or_else(|error| panic!("fsqlite `{sql}`: {error}"))
}

async fn try_ours(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    let rows = conn.query(sql).await.map_err(|error| error.to_string())?;
    Ok(rows
        .iter()
        .map(|row| {
            row.values()
                .iter()
                .map(ours_text)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect())
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    try_stock(conn, sql).unwrap_or_else(|error| panic!("stock `{sql}`: {error}"))
}

fn try_stock(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let mut stmt = conn.prepare(sql).map_err(|error| error.to_string())?;
    let width = stmt.column_count();
    let mut rows = stmt.query([]).expect(sql);
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(|error| error.to_string())? {
        let cells: Vec<String> = (0..width)
            .map(|idx| match row.get_ref(idx).expect(sql) {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(n) => n.to_string(),
                rusqlite::types::ValueRef::Text(text) => String::from_utf8_lossy(text).into_owned(),
                other => panic!("`{sql}` projects {other:?}, not text or an integer"),
            })
            .collect();
        out.push(cells.join("|"));
    }
    Ok(out)
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> Result<(), String> {
    conn.execute_batch(sql).map_err(|error| error.to_string())
}

/// What a reader can see of the table: the rows with their storage classes,
/// lookups by rowid, matches, and the scores the averages and docsizes give.
fn probes(options: &str) -> Vec<String> {
    let mut probes = vec![
        "SELECT rowid, quote(title), quote(body) FROM f".to_owned(),
        "SELECT count(*) FROM f".to_owned(),
        "SELECT max(rowid), min(rowid) FROM f".to_owned(),
        "SELECT quote(body) FROM f WHERE rowid = 3".to_owned(),
        "SELECT rowid FROM f WHERE rowid > 5 AND rowid <= 1009".to_owned(),
        "SELECT rowid FROM f WHERE rowid BETWEEN -10 AND 9 AND title <> ''".to_owned(),
        "SELECT rowid, quote(title) FROM f WHERE rowid IN (9, 3, 9, 1003, 5000)".to_owned(),
        "SELECT rowid FROM f WHERE rowid IN (9, 3) AND rowid < 9".to_owned(),
        "SELECT rowid FROM f WHERE rowid < 4 OR title = 'nine'".to_owned(),
        "SELECT a.rowid, b.rowid FROM f a JOIN f b ON b.rowid = a.rowid + 1 ORDER BY 1".to_owned(),
        "SELECT (SELECT quote(title) FROM f WHERE rowid = o.n) FROM (SELECT 9 AS n) o".to_owned(),
        "SELECT last_insert_rowid()".to_owned(),
        "SELECT k, typeof(v), v FROM f_config ORDER BY k".to_owned(),
        "SELECT hex(substr(block, 1, 4)) FROM f_data WHERE id = 10".to_owned(),
        "SELECT rowid, printf('%.6f', rank) FROM f WHERE f MATCH 'red' ORDER BY rank, rowid"
            .to_owned(),
    ];
    if !options.contains("columnsize=0") {
        probes.push("SELECT id, hex(sz) FROM f_docsize ORDER BY id".to_owned());
    }
    for term in [
        "alpha",
        "beta",
        "omega",
        "psi",
        "renam*",
        "al*",
        "blob",
        "42",
        "alpha NOT beta",
        "fox",
        "two OR three",
        "re*",
    ] {
        probes.push(format!(
            "SELECT rowid FROM f WHERE f MATCH '{term}' ORDER BY rowid"
        ));
        probes.push(format!(
            "SELECT rowid, printf('%.6f', bm25(f)) FROM f WHERE f MATCH '{term}' ORDER BY rowid"
        ));
    }
    if !options.contains("detail=none") {
        probes.push("SELECT rowid FROM f WHERE f MATCH 'title : alpha' ORDER BY rowid".to_owned());
        probes.push("SELECT rowid FROM f WHERE body MATCH 'beta' ORDER BY rowid".to_owned());
    }
    if !options.contains("detail=") {
        probes.push(
            "SELECT rowid, highlight(f, 1, '[', ']') FROM f WHERE f MATCH '\"alpha beta\"' \
             ORDER BY rowid"
                .to_owned(),
        );
    }
    probes
}

/// Both forms of the command: the second compares external content too.
const CHECKS: [&str; 2] = [
    "INSERT INTO f(f) VALUES ('integrity-check')",
    "INSERT INTO f(f, rank) VALUES ('integrity-check', 1)",
];

/// Stock verifies the index fsqlite left in `path`, and that it matches the
/// content where `in_step` says so.
fn stock_verifies(path: &Path, in_step: bool, label: &str) {
    let conn = rusqlite::Connection::open(path).expect("stock open");
    for sql in &CHECKS[..if in_step { 2 } else { 1 }] {
        stock_run(&conn, sql).unwrap_or_else(|error| panic!("{label}: stock `{sql}`: {error}"));
    }
    if in_step {
        assert_eq!(stock(&conn, "PRAGMA integrity_check"), ["ok"], "{label}");
    }
}

async fn run_kind(kind: &Kind, options: &str, mode: Mode) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("ours.db");
    let stock_path = dir.path().join("stock.db");
    let path_text = path.to_str().expect("UTF-8 path").to_owned();
    let setup: Vec<String> = kind
        .setup
        .iter()
        .map(|sql| sql.replace(" OPTIONS", options))
        .collect();
    let mut oracle = rusqlite::Connection::open(&stock_path).expect("open stock");
    for sql in &setup {
        stock_run(&oracle, sql).expect(sql);
    }

    let mut groups = kind.groups;
    let mut conn = if mode == Mode::StockMade {
        let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
        for sql in &setup {
            stock_run(&maker, sql).expect(sql);
        }
        for sql in groups[0] {
            stock_run(&maker, sql).expect(sql);
            stock_run(&oracle, sql).expect(sql);
        }
        groups = &groups[1..];
        drop(maker);
        drop(oracle);
        oracle = rusqlite::Connection::open(&stock_path).expect("reopen stock");
        Connection::open(&path_text).await.expect("fsqlite open")
    } else {
        let conn = Connection::open(&path_text).await.expect("fsqlite open");
        for sql in &setup {
            conn.execute(sql).await.expect(sql);
        }
        conn
    };

    let probes = probes(options);
    let compare = async |conn: &Connection, oracle: &rusqlite::Connection, label: &str| {
        for probe in &probes {
            let (got, expected) = (try_ours(conn, probe).await, try_stock(oracle, probe));
            let same = match (&got, &expected) {
                (Ok(got), Ok(expected)) => {
                    // Without sizes to write last, an UPDATE that moves rowids
                    // leaves stock with the id of its index's structure record.
                    got == expected
                        || (probe == "SELECT last_insert_rowid()"
                            && options.contains("columnsize=0")
                            && *expected == ["10"])
                }
                (Err(_), Err(_)) => true,
                _ => false,
            };
            assert!(
                same,
                "{label}\n  {probe}\n  fsqlite {got:?}\n  stock   {expected:?}"
            );
        }
    };
    let (mut refused, mut accepted) = (0, 0);
    for (index, group) in groups.iter().enumerate() {
        for sql in *group {
            let label = format!("[{options}] {mode:?} group {index} `{sql}`");
            let expected = stock_run(&oracle, sql);
            let got = conn.execute(sql).await.map_err(|error| error.to_string());
            match (&got, &expected) {
                (Ok(_), Ok(())) => {
                    accepted += 1;
                    // A SAVEPOINT makes stock's module write its pending terms,
                    // with statements of its own that set the count.
                    let changes = "SELECT changes()";
                    if !sql.starts_with("SAVEPOINT") {
                        assert_eq!(
                            ours(&conn, changes).await,
                            stock(&oracle, changes),
                            "{label}: changes"
                        );
                    }
                }
                (Err(got), Err(expected)) if !kind.messages || got.contains(expected) => {
                    refused += 1
                }
                _ => panic!("{label}\n  fsqlite {got:?}\n  stock   {expected:?}"),
            }
            compare(&conn, &oracle, &label).await;
            // Compares the index with the content, so a stale entry in either
            // engine's index cannot hide.
            for check in CHECKS {
                let expected = stock_run(&oracle, check);
                let got = conn.execute(check).await.map_err(|error| error.to_string());
                let same = match (&got, &expected) {
                    (Ok(_), Ok(())) => true,
                    (Err(got), Err(expected)) => got.contains(expected),
                    _ => false,
                };
                assert!(
                    same,
                    "{label}\n  {check}\n  fsqlite {got:?}\n  stock   {expected:?}"
                );
            }
        }
        if mode == Mode::Reopened {
            drop(conn);
            let label = format!("[{options}] reopened after group {index} `{}`", group[0]);
            stock_verifies(&path, false, &label);
            conn = Connection::open(&path_text).await.expect("fsqlite reopen");
            drop(oracle);
            oracle = rusqlite::Connection::open(&stock_path).expect("reopen stock");
            compare(&conn, &oracle, &label).await;
        }
    }
    assert!(
        refused >= 2,
        "conflicts and bad commands must be refused, saw {refused}"
    );
    assert!(accepted >= 8, "most steps must run, saw {accepted}");
    drop(conn);
    stock_verifies(
        &path,
        kind.in_step,
        &format!("[{options}] {mode:?} at the end"),
    );
}

/// One test for each way to come by the table, so that they run side by side.
macro_rules! compare_with_stock {
    ($($name:ident: $kind:expr, $mode:expr;)+) => {
        $(#[test]
        fn $name() {
            asupersync::test_utils::run_test(|| async {
                for options in $kind.options {
                    run_kind(&$kind, options, $mode).await;
                }
            });
        })+
    };
}

compare_with_stock! {
    stored_content_matches_stock_on_the_creating_connection: STORED, Mode::Created;
    stored_content_matches_stock_on_a_file_stock_made: STORED, Mode::StockMade;
    stored_content_matches_stock_when_every_step_reopens: STORED, Mode::Reopened;
    external_content_matches_stock_on_the_creating_connection: EXTERNAL, Mode::Created;
    external_content_matches_stock_on_a_file_stock_made: EXTERNAL, Mode::StockMade;
    external_content_matches_stock_when_every_step_reopens: EXTERNAL, Mode::Reopened;
    contentless_matches_stock_on_the_creating_connection: CONTENTLESS, Mode::Created;
    contentless_matches_stock_on_a_file_stock_made: CONTENTLESS, Mode::StockMade;
    contentless_matches_stock_when_every_step_reopens: CONTENTLESS, Mode::Reopened;
    commands_match_stock_on_the_creating_connection: COMMANDS, Mode::Created;
    commands_match_stock_on_a_file_stock_made: COMMANDS, Mode::StockMade;
    commands_match_stock_when_every_step_reopens: COMMANDS, Mode::Reopened;
}

/// Every segment page of the index, in key order.
async fn segment_pages(conn: &Connection) -> Vec<String> {
    ours(
        conn,
        "SELECT id, hex(block) FROM f_data WHERE id NOT IN (1, 10) ORDER BY id",
    )
    .await
}

/// The cost claim itself: a one-row write leaves every existing segment page
/// as it was and adds a few of its own.
#[test]
fn a_one_row_write_appends_instead_of_rewriting_the_index() {
    asupersync::test_utils::run_test(|| async {
        for reopen in [false, true] {
            for (content, write) in [
                ("", "DELETE FROM f WHERE rowid = 7"),
                ("", "UPDATE f SET body = 'changed words' WHERE rowid = 7"),
                (
                    "",
                    "INSERT OR REPLACE INTO f(rowid, title, body) VALUES (7, 'new', 'other words')",
                ),
                ("", "UPDATE f SET rowid = 9000 WHERE rowid = 7"),
                (", content='d'", "DELETE FROM f WHERE rowid = 7"),
                (
                    ", content='d'",
                    "UPDATE f SET body = 'changed words' WHERE rowid = 7",
                ),
                (
                    ", content='d'",
                    "INSERT INTO f(title, body) VALUES ('new', 'other words')",
                ),
                (
                    ", content='d'",
                    "INSERT INTO f(f, rowid, title, body) \
                     SELECT 'delete', rowid, title, body FROM d WHERE rowid = 7",
                ),
                (
                    ", content=''",
                    "INSERT INTO f(f, rowid, title, body) \
                     SELECT 'delete', rowid, title, body FROM d WHERE rowid = 7",
                ),
                (
                    ", content=''",
                    "INSERT INTO f(title, body) VALUES ('new', 'other words')",
                ),
            ] {
                let label = format!("[{content}] reopen={reopen} `{write}`");
                let dir = tempfile::tempdir().expect("temp dir");
                let path = dir.path().join("append.db");
                let path_text = path.to_str().expect("UTF-8 path");
                let mut conn = Connection::open(path_text).await.expect("open");
                conn.execute("CREATE TABLE d(title, body)")
                    .await
                    .expect("create");
                conn.execute(
                    "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 600) \
                     INSERT INTO d SELECT 'title ' || i, \
                     'word' || i || ' common word' || (i * 7) || ' filler' || (i % 13) FROM n",
                )
                .await
                .expect("content");
                conn.execute(&format!(
                    "CREATE VIRTUAL TABLE f USING fts5(title, body{content})"
                ))
                .await
                .expect("create");
                conn.execute("INSERT INTO f(rowid, title, body) SELECT rowid, title, body FROM d")
                    .await
                    .expect("fill");
                if reopen {
                    drop(conn);
                    conn = Connection::open(path_text).await.expect("reopen");
                }
                let before = segment_pages(&conn).await;
                assert!(
                    before.len() >= 4,
                    "{label}: want several pages, got {}",
                    before.len()
                );
                conn.execute(write).await.expect(write);
                let after = segment_pages(&conn).await;
                let kept = before.iter().filter(|page| after.contains(page)).count();
                assert_eq!(
                    kept,
                    before.len(),
                    "{label}: rewrote existing segment pages"
                );
                let added = after.len() - before.len();
                assert!((1..=2).contains(&added), "{label}: added {added} pages");
                drop(conn);
                stock_verifies(&path, false, &label);
            }
        }
    });
}

/// 'merge' with a positive count waits for a level with `usermerge` segments,
/// or with `deletemerge` percent of its rows deleted. It wrote the whole index
/// anew each time, for a program that calls it after each of its writes too.
#[test]
fn merge_waits_for_as_many_segments_as_stock() {
    const PAGES: &str = "SELECT id, hex(block) FROM f_data ORDER BY id";
    const MATCH: &str = "SELECT rowid FROM f WHERE f MATCH 'fox' ORDER BY rowid";
    let mut cases: Vec<(&str, String, Vec<String>)> = Vec::new();
    for usermerge in [2, 4, 16] {
        for rows in [1, 2, 3, 4, 5, 15] {
            let inserts = (0..rows)
                .map(|row| format!("INSERT INTO f(rowid, a) VALUES ({row}, 'red fox {row}')"))
                .collect();
            cases.push(("", format!("'usermerge', {usermerge}"), inserts));
        }
    }
    for deletemerge in [0, 10, 50, 100] {
        for gone in [0, 1, 5, 10] {
            cases.push((
                ", content='', contentless_delete=1",
                format!("'deletemerge', {deletemerge}"),
                vec![
                    "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 9) \
                     INSERT INTO f(rowid, a) SELECT i, 'red fox ' || i FROM n"
                        .to_owned(),
                    format!("DELETE FROM f WHERE rowid < {gone}"),
                ],
            ));
        }
    }
    // The segments of an index, and how many of their rows are deleted.
    let segments = |conn: &rusqlite::Connection| {
        let block: Vec<u8> = conn
            .query_row("SELECT block FROM f_data WHERE id = 10", [], |row| {
                row.get(0)
            })
            .expect("structure record");
        let structure =
            fsqlite_ext_fts5::Fts5StructureRecord::decode(&block).expect("structure decodes");
        let deleted: u64 = structure
            .levels
            .iter()
            .flat_map(|level| &level.segments)
            .map(|segment| segment.tombstone_entry_count)
            .sum();
        (structure.segment_count(), deleted)
    };
    asupersync::test_utils::run_test(|| async {
        let (mut left_alone, mut merged) = (0, 0);
        for (options, setting, writes) in &cases {
            let label = format!(
                "[{options}] {setting}, {} writes, {:?}",
                writes.len(),
                writes.last()
            );
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("stock.db");
            let oracle = rusqlite::Connection::open(&path).expect("stock makes the file");
            for sql in [
                format!("CREATE VIRTUAL TABLE f USING fts5(a{options})").as_str(),
                "INSERT INTO f(f, rank) VALUES ('automerge', 0)",
                format!("INSERT INTO f(f, rank) VALUES ({setting})").as_str(),
            ]
            .into_iter()
            .chain(writes.iter().map(String::as_str))
            {
                stock_run(&oracle, sql).expect(sql);
            }
            let before = segments(&oracle);
            drop(oracle);
            let our_path = dir.path().join("ours.db");
            std::fs::copy(&path, &our_path).expect("a copy for fsqlite");

            let merge = "INSERT INTO f(f, rank) VALUES ('merge', 100)";
            let oracle = rusqlite::Connection::open(&path).expect("stock reopens");
            stock_run(&oracle, merge).expect(merge);
            let expected = segments(&oracle);
            let conn = Connection::open(our_path.to_str().expect("UTF-8 path"))
                .await
                .expect("open");
            let pages = ours(&conn, PAGES).await;
            conn.execute(merge)
                .await
                .unwrap_or_else(|error| panic!("{label}: {error}"));
            if expected == before {
                left_alone += 1;
                assert_eq!(ours(&conn, PAGES).await, pages, "{label}: wrote something");
            } else {
                merged += 1;
            }
            assert_eq!(ours(&conn, MATCH).await, stock(&oracle, MATCH), "{label}");
            drop(conn);
            stock_verifies(&our_path, options.is_empty(), &label);
            let conn = rusqlite::Connection::open(&our_path).expect("stock reads ours");
            assert_eq!(segments(&conn), expected, "{label}: from {before:?}");
        }
        assert!(
            left_alone > 9 && merged > 9,
            "{left_alone} left, {merged} merged"
        );
    });
}

/// Without sizes a contentless table counts one of -1 for each indexed column,
/// so the order of its results must not depend on which columns those are, nor
/// change when the file is opened again.
#[test]
fn ranks_without_sizes_match_stock() {
    asupersync::test_utils::run_test(|| async {
        for columns in [
            "a, c",
            "a, b UNINDEXED, c",
            "a, b UNINDEXED, c, contentless_unindexed=1",
        ] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("ranks.db");
            let path_text = path.to_str().expect("UTF-8 path");
            let oracle = rusqlite::Connection::open_in_memory().expect("open stock");
            let mut conn = Connection::open(path_text).await.expect("open");
            for sql in [
                format!("CREATE VIRTUAL TABLE f USING fts5({columns}, content='', columnsize=0)"),
                "INSERT INTO f(rowid, a, c) VALUES (1, 'red', 'red one two three four five six'), \
                 (2, 'red fox', 'one'), (3, 'blue', 'red'), (4, 'x', 'y'), (5, 'x', 'y z')"
                    .to_owned(),
            ] {
                stock_run(&oracle, &sql).expect("stock");
                conn.execute(&sql).await.expect("fsqlite");
            }
            for reopened in [false, true] {
                if reopened {
                    drop(conn);
                    conn = Connection::open(path_text).await.expect("reopen");
                }
                for query in [
                    "red",
                    "red OR one",
                    "re*",
                    "\"red one\" OR blue",
                    "red NOT fox",
                ] {
                    let sql = format!(
                        "SELECT rowid, printf('%.6f', rank) FROM f WHERE f MATCH '{query}' \
                         ORDER BY rank, rowid"
                    );
                    assert_eq!(
                        ours(&conn, &sql).await,
                        stock(&oracle, &sql),
                        "[{columns}] reopened: {reopened}, {query}"
                    );
                }
            }
        }
    });
}

/// A statement over more text than one segment covers is written in several.
#[test]
fn a_long_statement_is_written_in_batches() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("batches.db");
        let path_text = path.to_str().expect("UTF-8 path");
        let conn = Connection::open(path_text).await.expect("open");
        conn.execute("CREATE VIRTUAL TABLE f USING fts5(title, body)")
            .await
            .expect("create");
        // 90 rows of about 60 KB: 5.4 MB, against 4 MiB of text for a segment.
        conn.execute(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 90) \
             INSERT INTO f(rowid, title, body) SELECT i, 'title ' || i, \
             'start' || i || ' ' || replace(hex(zeroblob(300)), '00', printf('%0200d ', i)) FROM n",
        )
        .await
        .expect("fill");
        let size = ours(&conn, "SELECT sum(length(body)) FROM f").await;
        assert!(
            size[0].parse::<i64>().expect("size") > 5 << 20,
            "corpus is {size:?}"
        );
        drop(conn);

        let conn = Connection::open(path_text).await.expect("reopen");
        conn.execute("UPDATE f SET title = 'renamed ' || rowid")
            .await
            .expect("update all");
        let renamed = "SELECT count(*) FROM f WHERE f MATCH 'renamed'";
        assert_eq!(ours(&conn, renamed).await, ["90"]);
        assert_eq!(
            ours(&conn, "SELECT count(*) FROM f WHERE f MATCH 'title'").await,
            ["0"]
        );
        conn.execute("BEGIN").await.expect("begin");
        conn.execute("DELETE FROM f WHERE rowid <> 90")
            .await
            .expect("delete most");
        assert_eq!(ours(&conn, renamed).await, ["1"]);
        assert_eq!(ours(&conn, "SELECT count(*) FROM f").await, ["1"]);
        conn.execute("ROLLBACK").await.expect("rollback");
        assert_eq!(ours(&conn, renamed).await, ["90"]);
        assert_eq!(ours(&conn, "SELECT count(*) FROM f").await, ["90"]);
        conn.execute("DELETE FROM f WHERE rowid <> 90")
            .await
            .expect("delete most again");
        assert_eq!(
            ours(&conn, "SELECT rowid FROM f WHERE f MATCH 'renamed'").await,
            ["90"]
        );
        drop(conn);
        stock_verifies(&path, true, "batches");
    });
}

/// The settings stock stored in `%_config` outlive our writes, and
/// `secure-delete` still means that a deleted term leaves the file.
#[test]
fn persisted_settings_hold_for_a_reopened_table() {
    asupersync::test_utils::run_test(|| async {
        for secure in [false, true] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("settings.db");
            let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
            stock_run(
                &maker,
                "CREATE VIRTUAL TABLE f USING fts5(title, body);
                 INSERT INTO f(f, rank) VALUES ('automerge', 0);
                 INSERT INTO f(f, rank) VALUES ('usermerge', 7);
                 INSERT INTO f(f, rank) VALUES ('pgsz', 500);
                 INSERT INTO f(f, rank) VALUES ('rank', 'bm25(10.0, 5.0)');",
            )
            .expect("settings");
            if secure {
                stock_run(&maker, "INSERT INTO f(f, rank) VALUES ('secure-delete', 1)")
                    .expect("secure-delete");
            }
            stock_run(
                &maker,
                "INSERT INTO f(rowid, title, body) VALUES
                 (1,'one','plain words'),(2,'two','confidentialterm here'),(3,'three','more words')",
            )
            .expect("rows");
            let settings = "SELECT k, v FROM f_config WHERE k <> 'version' ORDER BY k";
            let expected = stock(&maker, settings);
            assert_eq!(
                expected.len(),
                if secure { 5 } else { 4 },
                "stock keeps its settings"
            );
            drop(maker);

            let path_text = path.to_str().expect("UTF-8 path");
            let conn = Connection::open(path_text).await.expect("open");
            conn.execute("DELETE FROM f WHERE rowid = 2")
                .await
                .expect("delete");
            let left = ours(
                &conn,
                "SELECT count(*) FROM f_data \
                 WHERE instr(hex(block), hex('confidentialterm')) > 0",
            )
            .await;
            if secure {
                assert_eq!(left, ["0"], "secure-delete must remove the term");
            } else {
                assert_ne!(left, ["0"], "an ordinary delete only hides the term");
            }
            // With automerge off, single-row statements pile up segments.
            for rowid in 10..18 {
                conn.execute(&format!(
                    "INSERT INTO f(rowid, title, body) VALUES ({rowid}, 'many', 'words')"
                ))
                .await
                .expect("insert");
            }
            let segments = ours(
                &conn,
                "SELECT count(DISTINCT id >> 37) FROM f_data WHERE id NOT IN (1, 10)",
            )
            .await[0]
                .parse::<i64>()
                .expect("segments");
            assert!(
                segments >= 8,
                "automerge=0 must not merge, {segments} segments left"
            );
            conn.execute("INSERT INTO f(f) VALUES ('rebuild')")
                .await
                .expect("rebuild");
            assert_eq!(
                ours(&conn, settings).await,
                expected,
                "secure={secure}: settings"
            );
            assert_eq!(
                ours(
                    &conn,
                    "SELECT rowid FROM f WHERE f MATCH 'words' AND rowid < 10"
                )
                .await,
                ["1", "3"]
            );
            drop(conn);
            stock_verifies(&path, true, &format!("settings secure={secure}"));
        }
    });
}

/// One damaged record of a full-text index kept the whole database from
/// opening. Stock opens it, reads and writes every other table, and rebuilds
/// the index from its content.
#[test]
fn a_damaged_index_does_not_keep_the_database_from_opening() {
    asupersync::test_utils::run_test(|| async {
        for options in ["", ", columnsize=0", ", content='d', content_rowid='id'"] {
            for damage in [
                "UPDATE f_data SET block = x'00' WHERE id = 1",
                "UPDATE f_data SET block = x'00' WHERE id = 10",
                "UPDATE f_data SET block = x'ffff' WHERE id > 10",
            ] {
                let label = format!("[{options}] {damage}");
                let dir = tempfile::tempdir().expect("temp dir");
                let path = dir.path().join("damaged.db");
                let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
                for sql in [
                    "CREATE TABLE d(id INTEGER PRIMARY KEY, a, b, c)",
                    "INSERT INTO d VALUES (1, 'red', 'fox', 'x'), (2, 'red', 'hen', 'y')",
                    &format!("CREATE VIRTUAL TABLE f USING fts5(a, b, c{options})"),
                    "INSERT INTO f(rowid, a, b, c) SELECT * FROM d",
                    damage,
                ] {
                    stock_run(&maker, sql).expect(sql);
                }
                drop(maker);
                let conn = Connection::open(path.to_str().expect("UTF-8 path"))
                    .await
                    .unwrap_or_else(|error| panic!("{label}: open: {error}"));
                assert_eq!(
                    ours(&conn, "SELECT count(*) FROM d").await,
                    ["2"],
                    "{label}"
                );
                conn.execute("INSERT INTO d VALUES (3, 'blue', 'fox', 'z')")
                    .await
                    .unwrap_or_else(|error| panic!("{label}: another table: {error}"));
                assert_eq!(
                    ours(&conn, "SELECT b FROM f WHERE rowid = 2").await,
                    ["hen"],
                    "{label}"
                );
                conn.execute("INSERT INTO f(f) VALUES ('rebuild')")
                    .await
                    .unwrap_or_else(|error| panic!("{label}: rebuild: {error}"));
                assert_eq!(
                    ours(
                        &conn,
                        "SELECT rowid FROM f WHERE f MATCH 'red' ORDER BY rowid"
                    )
                    .await,
                    ["1", "2"],
                    "{label}"
                );
                drop(conn);
                stock_verifies(&path, true, &label);
            }
        }
    });
}

/// A program learns from `SQLITE_CORRUPT_VTAB` that an index wants a
/// 'rebuild'. Damage came out as the plain `SQLITE_ERROR` of a mistyped query,
/// and a row missing from the table's own content as one of NULLs.
#[test]
fn damage_has_the_code_it_has_in_stock() {
    const CORRUPT: i32 = 11;
    const CORRUPT_VTAB: i32 = 267;
    const EXTERNAL: &str = ", content='d', content_rowid='id'";
    const CONTENTLESS: &str = ", content=''";
    const DELETABLE: &str = ", content='', contentless_delete=1";
    let cases = [
        // Six bytes: stock reads zeros past a record's end, and a structure
        // record of only four as that of an empty index.
        (
            "",
            "UPDATE f_data SET block = x'ffffffffffff' WHERE id = 10",
        ),
        (
            "",
            "UPDATE f_data SET block = x'ffffffffffff' WHERE id > 10",
        ),
        ("", "DELETE FROM f_data WHERE id > 10"),
        ("", "UPDATE f_data SET block = x'ff' WHERE id = 1"),
        ("", "DELETE FROM f_docsize WHERE id = 2"),
        ("", "DELETE FROM f_content WHERE id = 2"),
        (EXTERNAL, "DELETE FROM d WHERE id = 2"),
        (EXTERNAL, "ALTER TABLE d RENAME TO elsewhere"),
        // CREATE writes both records. Without the first an index was taken for
        // empty: it matched nothing, and the next INSERT replaced it.
        ("", "DELETE FROM f_data WHERE id = 10"),
        (EXTERNAL, "DELETE FROM f_data WHERE id = 10"),
        (CONTENTLESS, "DELETE FROM f_data WHERE id = 10"),
        (DELETABLE, "DELETE FROM f_data WHERE id = 10"),
        ("", "DELETE FROM f_data WHERE id = 1"),
        (EXTERNAL, "DELETE FROM f_data WHERE id = 1"),
        (CONTENTLESS, "DELETE FROM f_data WHERE id = 1"),
        (DELETABLE, "DELETE FROM f_data WHERE id = 1"),
        (
            DELETABLE,
            "UPDATE f_data SET block = x'ffffffffffff' WHERE id = 10",
        ),
    ];
    let statements = [
        "SELECT rowid FROM f WHERE f MATCH 'fox'",
        "SELECT a FROM f WHERE f MATCH 'fox'",
        "SELECT a FROM f WHERE f MATCH 'fox' AND rowid = 1",
        "SELECT count(*) FROM f WHERE f MATCH 'fox' AND a LIKE '%x'",
        "SELECT rowid FROM f WHERE f MATCH 'fox' ORDER BY rank",
        "SELECT rowid FROM f WHERE f MATCH 'fox' ORDER BY bm25(f)",
        "SELECT highlight(f, 0, '<', '>') FROM f WHERE f MATCH 'fox'",
        "SELECT d.id FROM d JOIN f ON f.rowid = d.id WHERE f MATCH 'fox'",
        "SELECT rowid FROM f WHERE f MATCH '\"fox'",
        CHECKS[0],
        CHECKS[1],
        "SELECT rowid FROM f WHERE f MATCH '\"\"'",
        "INSERT INTO f(rowid, a, b) VALUES (9, 'red', 'fox')",
        "INSERT INTO f(f) VALUES ('optimize')",
        "INSERT INTO f(f, rank) VALUES ('merge', 4)",
        "INSERT INTO f(f) VALUES ('merge')",
        "INSERT INTO f(f, rank) VALUES ('pgsz', 1000)",
    ];
    let stock_code = |path: &Path, sql: &str| {
        let conn = rusqlite::Connection::open(path).expect("stock open");
        let result = conn.prepare(sql).and_then(|mut stmt| {
            let mut rows = stmt.query([])?;
            while rows.next()?.is_some() {}
            Ok(())
        });
        let error = result.err()?;
        Some(error.sqlite_error().expect(sql).extended_code)
    };
    asupersync::test_utils::run_test(|| async {
        for (options, damage) in cases {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("stock.db");
            let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
            for sql in [
                "CREATE TABLE d(id INTEGER PRIMARY KEY, a, b)",
                "INSERT INTO d VALUES (1, 'red fox', 'one'), (2, 'fox', 'two fox'), (3, 'hen', 'x')",
                &format!("CREATE VIRTUAL TABLE f USING fts5(a, b{options})"),
                "INSERT INTO f(rowid, a, b) SELECT * FROM d",
                damage,
            ] {
                stock_run(&maker, sql).expect(sql);
            }
            drop(maker);
            let our_path = dir.path().join("ours.db");
            std::fs::copy(&path, &our_path).expect("a copy for fsqlite");
            for sql in statements {
                let expected = match stock_code(&path, sql) {
                    // Stock's own statement for a sort by rank loses the rest
                    // of the code.
                    Some(CORRUPT) => Some(CORRUPT_VTAB),
                    // From damaged totals stock ranks, and counts on; and where
                    // it has no text to check them against, it does not look.
                    None if damage.ends_with("id = 1")
                        && ["ORDER BY", "VALUES (9", "integrity-check"]
                            .iter()
                            .any(|reads_totals| sql.contains(reads_totals)) =>
                    {
                        Some(CORRUPT_VTAB)
                    }
                    code => code,
                };
                let conn = Connection::open(our_path.to_str().expect("UTF-8 path"))
                    .await
                    .unwrap_or_else(|error| panic!("[{options}] {damage}: open: {error}"));
                let error = conn.query(sql).await.err();
                assert_eq!(
                    error.as_ref().map(FrankenError::extended_error_code),
                    expected,
                    "[{options}] {damage}\n  {sql}\n  fsqlite {error:?}"
                );
            }
        }
    });
}

/// 'rebuild' and 'delete-all' are what is left for an index that cannot be read
/// any more. 'delete-all' did nothing to one without a structure record, and
/// gave a damaged record back as the error it was to repair.
#[test]
fn rebuild_and_delete_all_repair_a_damaged_index() {
    const PROBES: [&str; 4] = [
        "SELECT rowid FROM f WHERE f MATCH 'fox' ORDER BY rowid",
        "SELECT count(*) FROM f",
        "SELECT count(*) FROM f_data",
        "SELECT count(*) FROM f_docsize",
    ];
    asupersync::test_utils::run_test(|| async {
        for options in [
            "",
            ", content='d', content_rowid='id'",
            ", content=''",
            ", content='', contentless_delete=1",
        ] {
            for damage in [
                "DELETE FROM f_data WHERE id = 10",
                "UPDATE f_data SET block = x'ffffffffffff' WHERE id = 10",
                "DELETE FROM f_data WHERE id = 1",
                "DELETE FROM f_data WHERE id > 0",
            ] {
                for command in ["rebuild", "delete-all"] {
                    let dir = tempfile::tempdir().expect("temp dir");
                    let path = dir.path().join("stock.db");
                    let oracle = rusqlite::Connection::open(&path).expect("stock makes the file");
                    for sql in [
                        "CREATE TABLE d(id INTEGER PRIMARY KEY, a, b)",
                        "INSERT INTO d VALUES (1, 'red fox', 'one'), (2, 'fox', 'two fox'), (3, 'hen', 'x')",
                        &format!("CREATE VIRTUAL TABLE f USING fts5(a, b{options})"),
                        "INSERT INTO f(rowid, a, b) SELECT * FROM d",
                        damage,
                    ] {
                        stock_run(&oracle, sql).expect(sql);
                    }
                    drop(oracle);
                    let our_path = dir.path().join("ours.db");
                    std::fs::copy(&path, &our_path).expect("a copy for fsqlite");
                    let oracle = rusqlite::Connection::open(&path).expect("stock reopens");
                    let conn = Connection::open(our_path.to_str().expect("UTF-8 path"))
                        .await
                        .expect("open");
                    let repair = format!("INSERT INTO f(f) VALUES ('{command}')");
                    for (step, sql) in [
                        repair.as_str(),
                        "INSERT INTO f(rowid, a, b) VALUES (9, 'red', 'fox')",
                        "DELETE FROM f WHERE rowid = 9",
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        let label = format!("[{options}] {damage}, {command}\n  {sql}");
                        let expected = stock_run(&oracle, sql);
                        let got = conn.execute(sql).await;
                        assert_eq!(
                            got.is_ok(),
                            expected.is_ok(),
                            "{label}: fsqlite {got:?}, stock {expected:?}"
                        );
                        if step == 0 && expected.is_err() {
                            break;
                        }
                        for probe in PROBES {
                            // Stock notes a deleted row beside its segment. An
                            // index this small is written anew here.
                            if step == 2
                                && options.contains("contentless_delete")
                                && probe.ends_with("f_data")
                            {
                                continue;
                            }
                            assert_eq!(
                                ours(&conn, probe).await,
                                stock(&oracle, probe),
                                "{label}\n  {probe}"
                            );
                        }
                        stock_verifies(&our_path, options.is_empty(), &label);
                    }
                }
            }
        }
    });
}

/// A program limits the time of a query in its progress handler. Reading a
/// full-text index told the handler nothing, so a MATCH ran to its end, and
/// where it did stop it reported a storage error.
#[test]
fn reading_an_index_stops_when_the_progress_handler_says_so() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("stopped.db");
        let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
        stock_run(
            &maker,
            "CREATE VIRTUAL TABLE f USING fts5(a);
             WITH RECURSIVE n(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM n WHERE i < 2000)
             INSERT INTO f(rowid, a) SELECT i, 'fox w' || i FROM n;",
        )
        .expect("rows");
        drop(maker);
        let conn = Connection::open(path.to_str().expect("UTF-8 path"))
            .await
            .expect("open");
        for sql in [
            "SELECT count(*) FROM f WHERE f MATCH 'fox OR w1*'",
            "SELECT rowid FROM f WHERE f MATCH 'fox' ORDER BY rank LIMIT 3",
            CHECKS[0],
            "PRAGMA integrity_check",
        ] {
            for allowed in [0, 1, 2, 20, 500, usize::MAX] {
                let mut calls = 0;
                let handler = move || {
                    calls += 1;
                    calls > allowed
                };
                conn.set_progress_handler(1, Some(Box::new(handler)));
                let result = match conn.begin_interruptible() {
                    Ok(statement) => {
                        let statement = statement.expect("a handler is set");
                        let result = conn.query(sql).await;
                        statement.finish(Some(sql), result).await
                    }
                    Err(error) => Err(error),
                };
                if allowed == usize::MAX {
                    result.unwrap_or_else(|error| panic!("{sql}: {error}"));
                } else {
                    assert!(
                        matches!(result, Err(FrankenError::Interrupt)),
                        "{sql}: stopped after {allowed} calls: {result:?}"
                    );
                }
            }
        }
    });
}

/// `execute` and prepared statements compiled `WHERE f MATCH ...` as an
/// ordinary table's filter, which has no column `f`.
#[test]
fn writes_find_rows_by_match_through_every_call() {
    asupersync::test_utils::run_test(|| async {
        for options in ["", ", content='d', content_rowid='id'"] {
            for prepared in [false, true] {
                let conn = Connection::open(":memory:").await.expect("open");
                let oracle = rusqlite::Connection::open_in_memory().expect("open stock");
                for sql in [
                    "CREATE TABLE d(id INTEGER PRIMARY KEY, a, b)",
                    "INSERT INTO d VALUES (1, 'red', 'fox'), (2, 'red', 'hen'), \
                     (3, 'blue', 'fox'), (4, 'grey', 'owl'), (5, 'red red', 'owl')",
                    &format!("CREATE VIRTUAL TABLE f USING fts5(a, b{options})"),
                    "INSERT INTO f(rowid, a, b) SELECT * FROM d",
                ] {
                    conn.execute(sql).await.expect(sql);
                    stock_run(&oracle, sql).expect(sql);
                }
                for sql in [
                    "UPDATE f SET b = 'cow' WHERE f MATCH 'red' AND rowid < 2",
                    "UPDATE f SET b = 'elk' WHERE a MATCH 'blue'",
                    "DELETE FROM f WHERE f MATCH 'nothing'",
                    "DELETE FROM f WHERE f MATCH 'red' AND rank < -5.0",
                    "DELETE FROM f WHERE f MATCH 'hen'",
                    "DELETE FROM f WHERE rowid = 4",
                    "DELETE FROM f WHERE nope = 1",
                ] {
                    let got = if prepared {
                        match conn.prepare(sql).await {
                            Ok(statement) => statement.execute().await,
                            Err(error) => Err(error),
                        }
                    } else {
                        conn.execute(sql).await
                    };
                    let expected = stock_run(&oracle, sql);
                    let label = format!("[{options}] prepared={prepared} `{sql}`");
                    assert_eq!(
                        got.is_ok(),
                        expected.is_ok(),
                        "{label}: {got:?} {expected:?}"
                    );
                    for probe in [
                        "SELECT changes()",
                        "SELECT rowid FROM f WHERE f MATCH 'red OR blue OR grey' ORDER BY rowid",
                        "SELECT rowid FROM f WHERE f MATCH 'fox OR cow OR elk' ORDER BY rowid",
                    ] {
                        assert_eq!(
                            ours(&conn, probe).await,
                            stock(&oracle, probe),
                            "{label}: {probe}"
                        );
                    }
                }
            }
        }
    });
}

/// The checks used to read the index without comparing it with the content,
/// and `PRAGMA integrity_check` did not look at it at all: every damaged table
/// here was ok. Whole tables, which span several batches and segments, must
/// not be called damaged either.
#[test]
fn integrity_checks_find_what_stock_finds() {
    const EXTERNAL: &str = ", content='d', content_rowid='id'";
    const WRITES: &str = "DELETE FROM f WHERE rowid % 5 = 0;
         UPDATE f SET b = 'other fox ' || rowid WHERE rowid % 7 = 0;
         INSERT INTO f(a, b) VALUES (NULL, 7), ('', 'last fox');";
    // Options, writes, and what is then done behind the back of the table.
    let cases = [
        ("", "", ""),
        ("", WRITES, ""),
        (", prefix='1 3', detail=column", WRITES, ""),
        (", prefix='2', detail=none", WRITES, ""),
        (", columnsize=0, tokenize='porter ascii'", WRITES, ""),
        (", tokenize='trigram'", WRITES, ""),
        (", c UNINDEXED", WRITES, ""),
        (
            ", content='', contentless_delete=1",
            "DELETE FROM f WHERE rowid % 5 = 0",
            "",
        ),
        (EXTERNAL, "", ""),
        ("", "", "DELETE FROM f_content WHERE id = 257"),
        ("", "", "INSERT INTO f_content VALUES (900, 'red', 'fox')"),
        (
            "",
            "",
            "UPDATE f_content SET c0 = 'green w1' WHERE id = 600",
        ),
        ("", "", "UPDATE f_content SET c0 = 'red' WHERE id = 1"),
        (
            "",
            WRITES,
            "UPDATE f_content SET c1 = 'other hen 7' WHERE id = 7",
        ),
        (
            ", detail=none",
            "",
            "UPDATE f_content SET c0 = 'green w1' WHERE id = 1",
        ),
        (
            ", detail=column",
            "",
            "UPDATE f_content SET c0 = c1, c1 = c0 || ' x' WHERE id = 1",
        ),
        (
            ", columnsize=0",
            "",
            "UPDATE f_content SET c0 = 'red' WHERE id = 1",
        ),
        ("", "", "DELETE FROM f_docsize WHERE id = 300"),
        ("", "", "INSERT INTO f_docsize VALUES (900, x'0000')"),
        ("", "", "UPDATE f_docsize SET sz = x'0505' WHERE id = 300"),
        ("", "", "UPDATE f_data SET block = x'00' WHERE id = 1"),
        ("", "", "DELETE FROM f_data WHERE id > 10"),
        (EXTERNAL, "", "DELETE FROM d WHERE id = 300"),
        (EXTERNAL, "", "INSERT INTO d VALUES (900, 'red', 'fox')"),
        (EXTERNAL, "", "UPDATE d SET a = 'green w1' WHERE id = 300"),
    ];
    let checks = [
        CHECKS[0],
        CHECKS[1],
        "PRAGMA integrity_check",
        "PRAGMA main.quick_check(1)",
        "PRAGMA integrity_check(f)",
        "PRAGMA integrity_check(d)",
    ];
    asupersync::test_utils::run_test(|| async {
        for (options, writes, damage) in cases {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("checked.db");
            let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
            stock_run(
                &maker,
                &format!(
                    "CREATE TABLE d(id INTEGER PRIMARY KEY, a, b);
                     WITH RECURSIVE n(i) AS (VALUES (1) UNION ALL SELECT i + 1 FROM n WHERE i < 600)
                     INSERT INTO d SELECT i, 'red w' || (i % 97), 'body fox ' || i FROM n;
                     CREATE VIRTUAL TABLE f USING fts5(a, b{options});
                     INSERT INTO f(rowid, a, b) SELECT * FROM d;
                     {writes};
                     {damage};"
                ),
            )
            .expect("make the file");
            drop(maker);
            let oracle = rusqlite::Connection::open(&path).expect("stock reopens");
            let expected: Vec<_> = checks
                .iter()
                .map(|check| try_stock(&oracle, check))
                .collect();
            drop(oracle);
            let found = expected.iter().any(|result| match result {
                Ok(rows) => !rows.is_empty() && *rows != ["ok"],
                Err(_) => true,
            });
            assert_eq!(
                found,
                !damage.is_empty(),
                "[{options}] {damage}: stock {expected:?}"
            );
            let conn = Connection::open(path.to_str().expect("UTF-8 path"))
                .await
                .expect("open");
            for (check, expected) in checks.iter().zip(expected) {
                let got = try_ours(&conn, check).await;
                let same = match (&got, &expected) {
                    // Which page could not be read is worded differently.
                    (Ok(got), Ok(expected)) if expected[..].concat().contains("reading blob") => {
                        got.len() == 1 && got[0].contains("fts5: corrupt")
                    }
                    (Err(got), Err(expected)) if expected.contains("reading blob") => {
                        got.contains("fts5: corrupt")
                    }
                    (Ok(got), Ok(expected)) => got == expected,
                    (Err(got), Err(expected)) => got.contains(expected),
                    _ => false,
                };
                assert!(
                    same,
                    "[{options}] {damage}\n  {check}\n  fsqlite {got:?}\n  stock   {expected:?}"
                );
            }
        }
    });
}

/// A `locale=1` table stores each value's locale after the columns.
#[test]
fn a_stock_made_locale_table_reads_its_columns_in_place() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("locale.db");
        let maker = rusqlite::Connection::open(&path).expect("stock makes the file");
        stock_run(
            &maker,
            "CREATE VIRTUAL TABLE f USING fts5(title, body, locale=1);
             INSERT INTO f(rowid, title, body) VALUES
             (1, fts5_locale('en_US', 'first title'), 'first body'),
             (2, 'second title', fts5_locale('tr_TR', 'second body'));",
        )
        .expect("rows");
        drop(maker);
        let conn = Connection::open(path.to_str().expect("UTF-8 path"))
            .await
            .expect("open");
        let rows = "SELECT rowid, title, body FROM f ORDER BY rowid";
        assert_eq!(
            ours(&conn, rows).await,
            ["1|first title|first body", "2|second title|second body"]
        );
        assert_eq!(
            ours(&conn, "SELECT title, body FROM f WHERE f MATCH 'second'").await,
            ["second title|second body"]
        );
        conn.execute("DELETE FROM f WHERE rowid = 1")
            .await
            .expect("delete");
        assert_eq!(ours(&conn, rows).await, ["2|second title|second body"]);
        assert_eq!(
            ours(&conn, "SELECT count(*) FROM f WHERE f MATCH 'first'").await,
            ["0"]
        );
    });
}

/// A command may come from bound parameters, and `f` may be declared as a
/// column of an ordinary table of that name.
#[test]
fn commands_take_parameters_and_ordinary_tables_do_not_take_commands() {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(":memory:").await.expect("open");
        conn.execute("CREATE VIRTUAL TABLE f USING fts5(title, body)")
            .await
            .expect("create");
        conn.execute("INSERT INTO f(title, body) VALUES ('red', 'fox'), ('fox', 'red')")
            .await
            .expect("rows");
        let text = |text: &str| SqliteValue::Text(text.into());
        conn.execute_with_params(
            "INSERT INTO f(f, rank) VALUES (?, ?)",
            &[text("rank"), text("bm25(1.0, 10.0)")],
        )
        .await
        .expect("setting");
        let best = "SELECT rowid FROM f WHERE f MATCH 'red' ORDER BY rank LIMIT 1";
        assert_eq!(ours(&conn, best).await, ["2"]);
        let refused = conn
            .execute_with_params(
                "INSERT INTO f(f, rank) VALUES (?, ?)",
                &[text("pgsz"), text("x")],
            )
            .await;
        assert!(refused.is_err(), "a page size must be a number");
        conn.execute("CREATE TABLE tag(id INTEGER PRIMARY KEY, tag)")
            .await
            .expect("table");
        conn.execute("INSERT INTO tag(tag) VALUES ('delete-all'), ('optimize')")
            .await
            .expect("rows");
        assert_eq!(
            ours(&conn, "SELECT tag FROM tag").await,
            ["delete-all", "optimize"]
        );
    });
}
