#![recursion_limit = "512"]
//! bd-d8s37: an ON CONFLICT target that names an expression index's key
//! (`ON CONFLICT (lower(tag))`) is that index's conflict target, as in stock.
//! fsqlite refused every expression target with "ON CONFLICT clause does not
//! match any PRIMARY KEY or UNIQUE constraint", so an UPSERT through an
//! expression index never ran, and its DO UPDATE could not be FK-checked.
//!
//! bd-upsvg: nor did one through a UNIQUE VIRTUAL column, the usual key of a
//! table of JSON documents, and a bare `ON CONFLICT` passed over expression
//! indexes: "UNIQUE constraint failed" came back even from DO NOTHING.
//!
//! Every statement's outcome (`changes()` and RETURNING rows, or its error
//! text) and the final tables match bundled SQLite 3.54.1, on `:memory:` and
//! on a file, executed directly and prepared.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_error(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let result = (|| -> rusqlite::Result<String> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows: Vec<Vec<String>> = Vec::new();
        if sql.contains("RETURNING") {
            let mut cursor = statement.query([])?;
            while let Some(row) = cursor.next()? {
                rows.push(
                    (0..columns)
                        .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                        .collect(),
                );
            }
        } else {
            statement.execute([])?;
        }
        drop(statement);
        rows.sort();
        let changes: i64 = conn.query_row("SELECT changes()", [], |row| row.get(0))?;
        Ok(format!("changes={changes} rows={rows:?}"))
    })();
    result.unwrap_or_else(|error| format!("error: {}", stock_error(&error)))
}

async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let returning = sql.contains("RETURNING");
    let result: Result<Vec<Vec<String>>, String> = async {
        let rows = match (prepared, returning) {
            (true, true) => {
                let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
                statement.query().await.map_err(|e| e.to_string())?
            }
            (true, false) => {
                let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
                statement.execute().await.map_err(|e| e.to_string())?;
                Vec::new()
            }
            (false, true) => conn.query(sql).await.map_err(|e| e.to_string())?,
            (false, false) => {
                conn.execute(sql).await.map_err(|e| e.to_string())?;
                Vec::new()
            }
        };
        Ok(rows
            .iter()
            .map(|row| row.values().iter().map(render_fsqlite).collect())
            .collect())
    }
    .await;
    match result {
        Ok(mut rows) => {
            rows.sort();
            let changes = conn
                .query("SELECT changes()")
                .await
                .expect("changes()")
                .first()
                .map(|row| render_fsqlite(&row.values()[0]))
                .unwrap_or_default();
            format!("changes={changes} rows={rows:?}")
        }
        Err(error) => format!("error: {error}"),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut statement = conn.prepare(sql).expect("stock verify prepares");
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .expect("stock verify runs")
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite verify `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect()
}

const SETUP: &[&str] = &[
    "PRAGMA foreign_keys=ON",
    "CREATE TABLE parent(id INTEGER PRIMARY KEY)",
    "INSERT INTO parent VALUES (1), (2)",
    "CREATE TABLE c(id INTEGER PRIMARY KEY, tag TEXT, k INTEGER, \
       parent_id INTEGER REFERENCES parent(id))",
    "CREATE UNIQUE INDEX c_lower ON c(lower(tag))",
    "CREATE UNIQUE INDEX c_mix ON c(k, abs(id - 100))",
    "INSERT INTO c VALUES (10, 'Ab', 1, 1)",
    "CREATE TABLE p(id INTEGER PRIMARY KEY, tag TEXT, live INTEGER)",
    "CREATE UNIQUE INDEX p_live ON p(lower(tag)) WHERE live = 1",
    "INSERT INTO p VALUES (1, 'A', 1), (2, 'B', 0)",
    "CREATE TABLE w(id INTEGER PRIMARY KEY, tag TEXT, n INTEGER) WITHOUT ROWID",
    "CREATE UNIQUE INDEX w_lower ON w(lower(tag))",
    "INSERT INTO w VALUES (1, 'Xy', 0)",
];

const STEPS: &[&str] = &[
    "INSERT INTO c VALUES (20, 'AB', 2, 1) ON CONFLICT (lower(tag)) DO UPDATE SET k = k + 10",
    "INSERT INTO c VALUES (21, 'aB', 3, 1) ON CONFLICT (lower(tag)) DO NOTHING",
    // The DO UPDATE result is FK-checked: 99 has no parent.
    "INSERT INTO c VALUES (22, 'ab', 4, 1) ON CONFLICT (lower(tag)) DO UPDATE SET parent_id = 99",
    "INSERT INTO c VALUES (23, 'ab', 5, 1) ON CONFLICT (lower(tag)) \
       DO UPDATE SET parent_id = excluded.k - 3",
    "INSERT INTO c VALUES (24, 'zz', 6, 1) ON CONFLICT (lower(tag)) DO UPDATE SET k = 0",
    // Negatives: no index has upper(tag), and the index's collation is BINARY.
    "INSERT INTO c VALUES (25, 'ab', 7, 1) ON CONFLICT (upper(tag)) DO NOTHING",
    "INSERT INTO c VALUES (25, 'ab', 7, 1) ON CONFLICT (lower(tag) COLLATE NOCASE) DO NOTHING",
    "INSERT INTO c VALUES (25, 'ab', 7, 1) ON CONFLICT (lower(tag) COLLATE BINARY) DO NOTHING",
    // A column and an expression, in either order.
    "INSERT INTO c VALUES (110, 'q', 11, 1) ON CONFLICT (abs(id - 100), k) \
       DO UPDATE SET tag = 'mix-hit'",
    "INSERT INTO c VALUES (90, 'q2', 11, 1) ON CONFLICT (k, abs(id - 100)) \
       DO UPDATE SET tag = 'mix-hit2' RETURNING id, tag",
    // A partial expression index is the target only with its WHERE.
    "INSERT INTO p VALUES (3, 'a', 1) ON CONFLICT (lower(tag)) WHERE live = 1 \
       DO UPDATE SET tag = 'partial-hit'",
    "INSERT INTO p VALUES (4, 'b', 1) ON CONFLICT (lower(tag)) WHERE live = 1 \
       DO UPDATE SET tag = 'partial-miss'",
    "INSERT INTO p VALUES (5, 'a', 1) ON CONFLICT (lower(tag)) DO NOTHING",
    "INSERT INTO w VALUES (2, 'xY', 5) ON CONFLICT (lower(tag)) DO UPDATE SET n = excluded.n + 1",
];

const VERIFY: &[&str] = &[
    "SELECT * FROM c ORDER BY id",
    "SELECT * FROM p ORDER BY id",
    "SELECT * FROM w ORDER BY id",
];

#[test]
fn upsert_expression_targets_match_stock() {
    let expected = compare(SETUP, STEPS, VERIFY);
    // Not vacuous: stock runs the DO UPDATE through the expression index,
    // FK-checks it, and refuses the targets no index matches.
    assert_eq!(expected[0], "changes=1 rows=[]", "{expected:?}");
    assert_eq!(
        expected[2], "error: FOREIGN KEY constraint failed",
        "{expected:?}"
    );
    assert!(
        expected[5].starts_with("error: ON CONFLICT clause"),
        "{expected:?}"
    );
    assert!(
        expected[6].starts_with("error: ON CONFLICT clause"),
        "{expected:?}"
    );
    assert_eq!(expected[7], "changes=0 rows=[]", "{expected:?}");
}

const COMPUTED_SETUP: &[&str] = &[
    "CREATE TABLE docs(doc TEXT, id TEXT AS (json_extract(doc, '$.id')) UNIQUE, \
       n INTEGER AS (json_extract(doc, '$.n')))",
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"a\",\"n\":1}'), ('{\"id\":\"b\",\"n\":2}'), \
       ('{\"n\":3}')",
    // The same with triggers, which are given the row the program writes.
    "CREATE TABLE seen(what, old_id, old_n, new_id, new_n)",
    "CREATE TABLE logged(doc TEXT, id TEXT AS (json_extract(doc, '$.id')) UNIQUE, \
       n INTEGER AS (json_extract(doc, '$.n')))",
    "INSERT INTO logged(doc) VALUES ('{\"id\":\"a\",\"n\":1}')",
    "CREATE TRIGGER bi BEFORE INSERT ON logged BEGIN \
       INSERT INTO seen VALUES ('bi', NULL, NULL, NEW.id, NEW.n); END",
    "CREATE TRIGGER ai AFTER INSERT ON logged BEGIN \
       INSERT INTO seen VALUES ('ai', NULL, NULL, NEW.id, NEW.n); END",
    "CREATE TRIGGER bu BEFORE UPDATE ON logged BEGIN \
       INSERT INTO seen VALUES ('bu', OLD.id, OLD.n, NEW.id, NEW.n); END",
    "CREATE TRIGGER au AFTER UPDATE ON logged BEGIN \
       INSERT INTO seen VALUES ('au', OLD.id, OLD.n, NEW.id, NEW.n); END",
    // Two columns, one computed and with a collation.
    "CREATE TABLE two(a INTEGER, b TEXT, k TEXT AS (upper(b)) COLLATE NOCASE, UNIQUE (a, k))",
    "INSERT INTO two(a, b) VALUES (1, 'x'), (1, 'y'), (2, 'x')",
    // Computed from a column declared later, and by affinity.
    "CREATE TABLE chain(a, m AS (k || 'm') UNIQUE, k AS (a || 'k'), z)",
    "INSERT INTO chain(a) VALUES (1), (2)",
    "CREATE TABLE affine(a TEXT, k INTEGER AS (a) UNIQUE, z)",
    "INSERT INTO affine(a) VALUES ('5')",
    "CREATE TABLE part(a, b, k AS (a * 2), g AS (b > 0))",
    "CREATE UNIQUE INDEX part_k ON part(k) WHERE g",
    "INSERT INTO part(a, b) VALUES (1, 1), (1, 0)",
    "CREATE TABLE wr(n TEXT PRIMARY KEY, a INTEGER, k INTEGER AS (a + 1) UNIQUE, z) WITHOUT ROWID",
    "INSERT INTO wr(n, a) VALUES ('p', 1), ('q', 2)",
    "CREATE TEMP TABLE tt(a INTEGER, k INTEGER AS (a + 1) UNIQUE, z)",
    "INSERT INTO tt(a) VALUES (1), (2)",
    // Expression indexes a bare ON CONFLICT has to try.
    "CREATE TABLE e(a INTEGER, b UNIQUE, z)",
    "CREATE UNIQUE INDEX e_low ON e(lower(z))",
    "INSERT INTO e VALUES (1, 1, 'p'), (2, 2, 'q')",
];

const COMPUTED_STEPS: &[&str] = &[
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"a\",\"n\":10}') \
       ON CONFLICT (id) DO UPDATE SET doc = excluded.doc",
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"b\",\"n\":20}') ON CONFLICT (id) DO NOTHING",
    // Without a conflict clause for it the duplicate is still refused.
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"b\",\"n\":20}')",
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"b\",\"n\":20}'), ('{\"id\":\"c\",\"n\":30}') \
       ON CONFLICT (id) DO UPDATE SET doc = excluded.doc RETURNING *",
    // A NULL key conflicts with nothing.
    "INSERT INTO docs(doc) VALUES ('{\"n\":4}') ON CONFLICT (id) DO UPDATE SET doc = 'never'",
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"a\",\"n\":5}') \
       ON CONFLICT (id) DO UPDATE SET doc = excluded.doc WHERE excluded.n > docs.n",
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"a\",\"n\":12}') ON CONFLICT (id) DO UPDATE \
       SET doc = json_set(doc, '$.id', excluded.id || excluded.n || n) RETURNING *",
    // The update's own key can conflict.
    "INSERT INTO docs(doc) VALUES ('{\"id\":\"b\"}') \
       ON CONFLICT (id) DO UPDATE SET doc = '{\"id\":\"c\"}'",
    "INSERT INTO docs(doc) SELECT '{\"id\":\"' || value || '\",\"n\":99}' \
       FROM json_each('[\"b\",\"c\",\"d\"]') WHERE true \
       ON CONFLICT DO UPDATE SET doc = excluded.doc",
    "INSERT INTO logged(doc) VALUES ('{\"id\":\"a\",\"n\":2}') \
       ON CONFLICT (id) DO UPDATE SET doc = excluded.doc",
    "INSERT INTO logged(doc) VALUES ('{\"id\":\"e\",\"n\":50}'), ('{\"id\":\"e\",\"n\":51}') \
       ON CONFLICT DO UPDATE SET doc = excluded.doc",
    "INSERT INTO logged(doc) VALUES ('{\"id\":\"e\",\"n\":52}') ON CONFLICT (id) DO NOTHING",
    "INSERT INTO two(a, b) VALUES (1, 'X') ON CONFLICT (a, k) DO UPDATE SET b = b || '!'",
    "INSERT INTO two(a, b) VALUES ('1', 'y') ON CONFLICT (a, k) DO UPDATE SET b = excluded.k || a",
    "INSERT INTO chain(a) VALUES (1) ON CONFLICT (m) DO UPDATE SET z = excluded.m",
    "INSERT INTO affine(a) VALUES ('05') ON CONFLICT (k) DO UPDATE SET z = typeof(excluded.k)",
    "INSERT INTO part(a, b) VALUES (1, 0) ON CONFLICT (k) WHERE g DO UPDATE SET b = 5",
    "INSERT INTO part(a, b) VALUES (1, 2) ON CONFLICT (k) WHERE g DO UPDATE SET b = 6",
    "INSERT INTO wr(n, a) VALUES ('r', 1) ON CONFLICT (k) \
       DO UPDATE SET z = excluded.n || excluded.k",
    "INSERT INTO wr(n, a) VALUES ('s', 2) ON CONFLICT DO NOTHING",
    "INSERT INTO tt(a) VALUES (1) ON CONFLICT (k) DO UPDATE SET z = excluded.k",
    "INSERT INTO tt(a) VALUES (2), (3) ON CONFLICT DO NOTHING",
    "INSERT INTO e VALUES (3, 3, 'P') ON CONFLICT DO NOTHING",
    "INSERT INTO e VALUES (4, 4, 'Q') ON CONFLICT DO UPDATE SET a = excluded.a * 10",
    "INSERT INTO e VALUES (5, 5, 'R') ON CONFLICT DO UPDATE SET a = 0",
    // The clause names another constraint than the one the row breaks.
    "INSERT INTO e VALUES (6, 6, 'r') ON CONFLICT (b) DO NOTHING",
];

const COMPUTED_VERIFY: &[&str] = &[
    "SELECT rowid, * FROM docs ORDER BY rowid",
    "SELECT rowid, * FROM logged ORDER BY rowid",
    "SELECT rowid, * FROM seen ORDER BY rowid",
    "SELECT * FROM two ORDER BY rowid",
    "SELECT * FROM chain ORDER BY rowid",
    "SELECT * FROM affine",
    "SELECT * FROM part ORDER BY rowid",
    "SELECT * FROM wr ORDER BY n",
    "SELECT * FROM tt ORDER BY rowid",
    "SELECT rowid, * FROM e ORDER BY rowid",
    "PRAGMA integrity_check",
];

#[test]
fn upsert_targets_the_row_computes_match_stock() {
    let expected = compare(COMPUTED_SETUP, COMPUTED_STEPS, COMPUTED_VERIFY);
    let refused: Vec<usize> = (0..expected.len())
        .filter(|&step| expected[step].starts_with("error: UNIQUE constraint failed"))
        .collect();
    assert_eq!(refused, [2, 7, 25], "{expected:?}");
}

const CONVERTED_SETUP: &[&str] = &[
    "PRAGMA foreign_keys = ON",
    "CREATE TABLE p(k INTEGER UNIQUE, v)",
    "CREATE TABLE q(k INTEGER REFERENCES p(k) ON UPDATE CASCADE)",
    "INSERT INTO p(k) VALUES (1), (2), (3)",
    "INSERT INTO q VALUES (1), (2), (3)",
    "CREATE TABLE seen(what, a, n)",
    "CREATE TABLE m(id INTEGER PRIMARY KEY, a INTEGER, n, g AS (a + 1))",
    "CREATE TRIGGER bu BEFORE UPDATE ON m BEGIN INSERT INTO seen VALUES ('bu', NEW.a, NEW.n); END",
    "CREATE TRIGGER au AFTER UPDATE ON m BEGIN INSERT INTO seen VALUES ('au', NEW.a, NEW.n); END",
    "INSERT INTO m(id, a) VALUES (1, 1)",
];

/// The text a client binds for an INTEGER column is a number once it is stored.
const CONVERTED_STEPS: &[&str] = &[
    "INSERT INTO p(k) VALUES ('1') ON CONFLICT (k) DO UPDATE SET k = 5 WHERE excluded.k < 3",
    "INSERT INTO p(k) VALUES ('2') ON CONFLICT (k) DO UPDATE SET k = 6 WHERE excluded.k > 3",
    "INSERT INTO p(k) VALUES ('3') ON CONFLICT (k) DO UPDATE SET k = excluded.k + 5",
    "INSERT INTO m(id, a) VALUES (1, '3') ON CONFLICT (id) DO UPDATE SET a = 9 WHERE excluded.a > 3",
    "INSERT INTO m(id, a) VALUES ('1', '4') ON CONFLICT (id) \
       DO UPDATE SET a = excluded.a, n = typeof(excluded.a) WHERE excluded.a < 5",
];

const CONVERTED_VERIFY: &[&str] = &[
    "SELECT * FROM p ORDER BY rowid",
    "SELECT * FROM q ORDER BY rowid",
    "SELECT * FROM pragma_foreign_key_check",
    "SELECT * FROM m",
    "SELECT rowid, * FROM seen ORDER BY rowid",
];

/// The program compared `excluded` with its column's affinity applied while the
/// plan for the triggers and the ON UPDATE actions compared the statement's
/// value, so the parent key moved and its children did not.
#[test]
fn triggers_and_key_actions_see_the_converted_row() {
    let expected = compare(CONVERTED_SETUP, CONVERTED_STEPS, CONVERTED_VERIFY);
    let changed: Vec<bool> = expected
        .iter()
        .map(|outcome| outcome.starts_with("changes=1"))
        .collect();
    assert_eq!(changed, [true, false, true, false, true], "{expected:?}");
}

const SEVERAL_SETUP: &[&str] = &[
    "PRAGMA foreign_keys = ON",
    "CREATE TABLE p(k PRIMARY KEY, x UNIQUE, y)",
    "CREATE TABLE q(k REFERENCES p(k) ON UPDATE CASCADE)",
    "INSERT INTO p VALUES (1, 1, 'one'), (2, 2, 'two'), (3, NULL, 'three')",
    "INSERT INTO q VALUES (1), (2), (3)",
    "CREATE TABLE seen(what, a, n)",
    "CREATE TABLE r(id INTEGER PRIMARY KEY, a UNIQUE ON CONFLICT REPLACE, b UNIQUE, c)",
    "CREATE UNIQUE INDEX rc ON r(c)",
    "CREATE TRIGGER bu BEFORE UPDATE ON r BEGIN INSERT INTO seen VALUES ('bu', OLD.id, NEW.c); END",
    "CREATE TRIGGER au AFTER UPDATE ON r BEGIN INSERT INTO seen VALUES ('au', OLD.id, NEW.c); END",
    "INSERT INTO r VALUES (1, 'a1', 'b1', 'c1'), (2, 'a2', 'b2', 'c2'), \
       (3, 'a3', 'b3', 'c3'), (4, 'a4', 'b4', 'c4')",
];

/// Rows that conflict with several rows: the one met first is updated.
const SEVERAL_STEPS: &[&str] = &[
    "INSERT INTO p VALUES (3, 1, 'n') ON CONFLICT DO UPDATE SET k = p.k + 10",
    "INSERT INTO r VALUES (9, 'a1', 'b2', 'c3') ON CONFLICT DO UPDATE SET c = r.c || '!'",
    "INSERT INTO r VALUES (9, 'a1', 'b2', 'c9') ON CONFLICT DO UPDATE SET c = r.c || '!'",
    "INSERT INTO r VALUES (4, 'a1', 'b2', 'c9') ON CONFLICT DO UPDATE SET c = r.c || '!'",
    "INSERT INTO r VALUES (9, 'a1', 'b9', 'c9') ON CONFLICT DO UPDATE SET c = r.c || '!'",
];

const SEVERAL_VERIFY: &[&str] = &[
    "SELECT * FROM p ORDER BY rowid",
    "SELECT * FROM q ORDER BY rowid",
    "SELECT * FROM pragma_foreign_key_check",
    "SELECT * FROM r ORDER BY id",
    "SELECT rowid, * FROM seen ORDER BY rowid",
];

/// bd-upsor: an upsert without a target updates the row of the constraint
/// stock checks first, the newest index's. Triggers and ON UPDATE actions ran
/// for the row of the oldest one: the wrong children followed the parent key,
/// and the updated row's own were left without a parent.
#[test]
fn triggers_and_key_actions_follow_the_row_an_upsert_updates() {
    let expected = compare(SEVERAL_SETUP, SEVERAL_STEPS, SEVERAL_VERIFY);
    assert!(
        expected
            .iter()
            .all(|outcome| outcome.starts_with("changes=1")),
        "{expected:?}"
    );
}

/// Run `steps` in stock and in fsqlite, on `:memory:` and on a file, directly
/// and prepared, and return stock's outcomes.
fn compare(setup: &[&str], steps: &[&str], verify: &[&str]) -> Vec<String> {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in setup {
        stock.execute_batch(sql).unwrap();
    }
    let expected: Vec<String> = steps.iter().map(|sql| stock_outcome(&stock, sql)).collect();
    let tables: Vec<Vec<Vec<String>>> = verify.iter().map(|sql| stock_rows(&stock, sql)).collect();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let path = if file_backed {
                    dir.path().join("upsert.db").to_str().unwrap().to_owned()
                } else {
                    ":memory:".to_owned()
                };
                let mode = format!("file_backed={file_backed} prepared={prepared}");
                let conn = Connection::open(&path).await.unwrap();
                for sql in setup {
                    conn.execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("{mode}: `{sql}`: {e}"));
                }
                for (sql, expected) in steps.iter().zip(&expected) {
                    assert_eq!(
                        &fsqlite_outcome(&conn, sql, prepared).await,
                        expected,
                        "{mode}: `{sql}`"
                    );
                }
                for (sql, expected) in verify.iter().zip(&tables) {
                    assert_eq!(&fsqlite_rows(&conn, sql).await, expected, "{mode}: `{sql}`");
                }
            }
        }
    });
    expected
}
