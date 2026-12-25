#![recursion_limit = "512"]
#![cfg(feature = "ext-fts5")]

//! bd-m7jnv: only an FTS5 table's index can answer a MATCH. In a join, fsqlite
//! asked it for the first FROM source alone; the MATCH of any other source was
//! judged per joined row by comparing words of the column text, which knows no
//! tokenizer, no phrase, no NOT and no NEAR. So `docs JOIN docs_fts ... WHERE
//! docs_fts MATCH '"hello world"'` lost rows, and a MATCH in ON, one under OR
//! or one whose pattern reads another table was an error.
//!
//! Every statement is compared, rows in order, with rusqlite's bundled SQLite
//! 3.54.1: in memory, in a file, and after the file was reopened, where the
//! index is read from its shadow tables; each time ad hoc and prepared.
//!
//! The data is chosen so that comparing words cannot answer: a stemmer
//! (`running` finds `run`), punctuation inside a phrase, a diacritic, a
//! phrase that spans no column, a prefix of a word that is not a token.
//!
//! Not covered, and not claimed: a MATCH in WHERE on the side an outer join
//! extends with NULLs, one in the result list, and one under OR, NOT or CASE.
//! fsqlite answers these from the index; SQLite refuses them with "unable to
//! use function MATCH in the requested context" (bd-b6sbq).

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

/// `f` stems and holds its own text, `g` reads its text from `docs`.
const SCHEMA: &str = "\
CREATE TABLE docs(id INTEGER PRIMARY KEY, title, body, kind);\
INSERT INTO docs VALUES \
  (1, 'Hello, world', 'one running', 'x'), \
  (2, 'the café is open', 'two walks', 'x'), \
  (3, 'one twofold', 'Hello. World!', 'y'), \
  (4, 'state-of-the-art', 'run', 'y'), \
  (5, 'plain hello world', NULL, 'z'), \
  (6, 'xoney world hello', 'ones', 'z');\
CREATE VIRTUAL TABLE f USING fts5(title, body, tokenize='porter');\
INSERT INTO f(rowid, title, body) SELECT id, title, body FROM docs;\
CREATE VIRTUAL TABLE g USING fts5(title, body, content='docs', content_rowid='id');\
INSERT INTO g(rowid, title, body) SELECT id, title, body FROM docs;\
CREATE TABLE q(id INTEGER PRIMARY KEY, term);\
INSERT INTO q VALUES (1, 'running'), (2, '\"hello world\"'), (3, 'zzz');\
CREATE TABLE bad(id INTEGER PRIMARY KEY, term);\
INSERT INTO bad VALUES (1, 'running'), (2, 'hello'), (3, '('), (4, NULL);\
CREATE TABLE none(id INTEGER PRIMARY KEY, term);";

/// Both engines must return the same rows. `@T@` is replaced by `f` and `g`.
const STATEMENTS: &[&str] = &[
    // The FTS5 table is the second source.
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello world' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one NOT two' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"state of the art\"' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'NEAR(hello world)' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'two*' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'title:one' ORDER BY 1",
    "SELECT d.id FROM docs d, @T@ WHERE @T@.rowid = d.id AND @T@ MATCH 'one' AND d.kind <> 'x' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a.@T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a.title MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE kind IS NOT NULL AND @T@.body MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'one' AND @T@ MATCH 'hello' ORDER BY 1",
    // It is the first one, as before.
    "SELECT d.id FROM @T@ JOIN docs d ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT a.rowid FROM @T@ AS a WHERE a.@T@ MATCH 'hello' ORDER BY 1",
    // Three sources, two of them the same FTS5 table.
    "SELECT q.id, d.id FROM q, docs d, @T@ WHERE @T@.rowid = d.id AND @T@ MATCH 'run' AND q.id = 1 ORDER BY 2",
    "SELECT a.rowid, b.rowid FROM @T@ a JOIN @T@ b ON a.rowid < b.rowid \
     WHERE a.title MATCH 'hello' AND b.body MATCH 'hello' ORDER BY 1, 2",
    "SELECT a.rowid, b.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid \
     WHERE a.@T@ MATCH 'hello' AND b.@T@ MATCH 'one' ORDER BY 1",
    "SELECT f.rowid, g.rowid FROM f JOIN g ON f.rowid = g.rowid WHERE f MATCH 'running' AND g MATCH 'one' ORDER BY 1",
    // The result goes through a grouping, a sort, a compound or a subquery.
    "SELECT count(*), max(d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"'",
    "SELECT d.kind, count(*) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello OR run' GROUP BY d.kind ORDER BY 1",
    "SELECT count(*) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' HAVING count(*) > 1",
    "SELECT DISTINCT d.kind FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id, row_number() OVER (ORDER BY d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY d.id DESC LIMIT 2",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'open' UNION SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id \
     WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "WITH m AS (SELECT d.id AS id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe') SELECT * FROM m",
    "SELECT id FROM docs WHERE id IN (SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'cafe')",
    "SELECT id FROM docs d WHERE EXISTS (SELECT 1 FROM @T@ WHERE @T@ MATCH '\"hello world\"' AND rowid = d.id) ORDER BY 1",
    "SELECT q.id, (SELECT group_concat(d.id) FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH q.term) FROM q ORDER BY 1",
    // rank and the auxiliary functions see the joined table's query.
    "SELECT d.id, highlight(@T@, 0, '[', ']') FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH '\"hello world\"' ORDER BY 1",
    "SELECT d.id, rank < 0, bm25(@T@) < 0 FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello' ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'title:hello OR body:hello' ORDER BY rank, 1",
    // There is no rank in a row that the outer join filled up.
    "SELECT d.id, @T@.rowid, @T@.rank < 0 FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, typeof(rank) FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'hello' ORDER BY rank IS NULL, 1",
    // The MATCH is in ON.
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id FROM @T@ JOIN docs d ON @T@.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, a.rowid FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT d.id, a.title FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH 'one NOT two' ORDER BY 1",
    "SELECT @T@.rowid, d.id FROM docs d RIGHT JOIN @T@ ON d.id = @T@.rowid AND @T@ MATCH 'running' ORDER BY 1",
    "SELECT @T@.rowid, d.id FROM docs d FULL JOIN @T@ ON d.id = @T@.rowid AND @T@ MATCH 'running' ORDER BY 1, 2",
    "SELECT d.id, q.id FROM docs d JOIN (q JOIN @T@ ON @T@ MATCH 'hello' AND q.id = 1) ON @T@.rowid = d.id ORDER BY 1",
    // The pattern is computed, or reads another table's row.
    "SELECT rowid FROM @T@ WHERE @T@ MATCH 'hel' || '*' ORDER BY 1",
    "SELECT rowid FROM @T@ WHERE @T@ MATCH lower('RUNNING') ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH lower('RUNNING') ORDER BY 1",
    "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH (SELECT term FROM q WHERE id = 2) ORDER BY 1",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q, @T@ WHERE @T@ MATCH q.term AND q.id < 3 ORDER BY 1, 2",
    "SELECT q.id, a.rowid FROM q LEFT JOIN @T@ a ON @T@ MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@.body MATCH q.term ORDER BY 1, 2",
    "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH 'body:' || q.term ORDER BY 1, 2",
    "SELECT q.id, d.id, @T@.rowid FROM q JOIN docs d JOIN @T@ ON @T@ MATCH q.term || ' ' || d.kind ORDER BY 1, 2, 3",
    "SELECT q.id, (SELECT count(*) FROM @T@ WHERE @T@ MATCH q.term) FROM q ORDER BY 1",
    // A bad query that no row reaches is not reported.
    "SELECT bad.id, @T@.rowid FROM bad JOIN @T@ ON @T@ MATCH bad.term WHERE bad.id < 3 ORDER BY 1, 2",
    "SELECT none.id, a.rowid FROM none LEFT JOIN @T@ a ON @T@ MATCH '('",
    "SELECT none.id, @T@.rank FROM none LEFT JOIN @T@ ON @T@ MATCH '('",
    "SELECT none.id, @T@.rowid FROM none CROSS JOIN @T@ WHERE @T@ MATCH '('",
    "SELECT q.id, @T@.rowid FROM q JOIN none ON none.id = q.id LEFT JOIN @T@ ON @T@ MATCH '('",
];

const NO_MATCH: &str = "unable to use function MATCH in the requested context";
const UNFINISHED: &str = "fts5: syntax error near \"\"";

/// Both engines must refuse these, with this text.
const REFUSED: &[(&str, &str)] = &[
    (
        "SELECT a.rowid FROM @T@ a JOIN @T@ b ON a.rowid = b.rowid WHERE @T@ MATCH 'hello'",
        "ambiguous column name: @T@",
    ),
    ("SELECT rowid FROM @T@ WHERE @T@ MATCH title", NO_MATCH),
    ("SELECT * FROM docs a, docs b WHERE a.title MATCH b.title", NO_MATCH),
    ("SELECT id FROM docs WHERE title MATCH 'hello'", NO_MATCH),
    ("SELECT match('a', 'b')", NO_MATCH),
    ("SELECT match('a')", "wrong number of arguments to function match()"),
    ("SELECT d.id FROM docs d JOIN @T@ a ON a.rowid = d.id WHERE a MATCH 'hello'", "no such column: a"),
    ("SELECT bad.id, @T@.rowid FROM bad JOIN @T@ ON @T@ MATCH bad.term ORDER BY 1", UNFINISHED),
    ("SELECT bad.id, a.rowid FROM bad LEFT JOIN @T@ a ON @T@ MATCH bad.term WHERE bad.id = 4", UNFINISHED),
    ("SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH 'hello AND'", UNFINISHED),
    ("SELECT q.id, a.rowid FROM q LEFT JOIN @T@ a ON @T@ MATCH '('", UNFINISHED),
    ("SELECT q.id, @T@.rank FROM q LEFT JOIN @T@ ON @T@ MATCH '('", UNFINISHED),
    ("SELECT q.id, @T@.rowid FROM q CROSS JOIN @T@ WHERE @T@ MATCH '('", UNFINISHED),
    ("SELECT none.id, @T@.rowid FROM none JOIN @T@ ON @T@ MATCH '('", UNFINISHED),
    (
        "SELECT d.id, bm25(@T@) FROM docs d LEFT JOIN @T@ ON @T@.rowid = d.id AND @T@ MATCH 'running'",
        "no such cursor: 0",
    ),
];

/// Statements whose pattern is a parameter, with its values.
const BOUND: &[(&str, &[&str])] = &[
    (
        "SELECT d.id FROM docs d JOIN @T@ ON @T@.rowid = d.id WHERE @T@ MATCH ?1 ORDER BY 1",
        &["\"hello world\"", "one NOT two", "zzz", "cafe"],
    ),
    (
        "SELECT d.id, a.rowid FROM docs d LEFT JOIN @T@ a ON a.rowid = d.id AND @T@ MATCH ?1 ORDER BY 1",
        &["running", "zzz"],
    ),
    (
        "SELECT q.id, @T@.rowid FROM q JOIN @T@ ON @T@ MATCH q.term || ?1 ORDER BY 1, 2",
        &["", " OR open"],
    ),
];

/// Writes that take their rows from such a join, each followed by the reads
/// that show what it did. They run in order on one database.
const WRITES: &[(&str, &str)] = &[
    (
        "CREATE TABLE made AS SELECT d.id AS id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'title:\"hello world\"'",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "INSERT INTO made SELECT d.id + 100 FROM docs d LEFT JOIN f ON f.rowid = d.id AND f MATCH 'running' WHERE f.rowid IS NULL",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "UPDATE docs SET kind = 'm' FROM f WHERE f.rowid = docs.id AND f MATCH '\"hello world\"'",
        "SELECT id, kind FROM docs ORDER BY 1",
    ),
    (
        "CREATE VIEW v AS SELECT d.id, d.title FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'cafe'",
        "SELECT * FROM v",
    ),
    (
        "CREATE TRIGGER t AFTER INSERT ON q BEGIN INSERT INTO made SELECT d.id + 1000 FROM docs d \
         JOIN f ON f.rowid = d.id WHERE f MATCH new.term; END",
        "SELECT count(*) FROM q",
    ),
    ("INSERT INTO q VALUES (9, 'running')", "SELECT id FROM made ORDER BY 1"),
    (
        "DELETE FROM made WHERE id IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH '\"hello world\"')",
        "SELECT id FROM made ORDER BY 1",
    ),
    (
        "DELETE FROM f WHERE rowid IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'running AND one')",
        "SELECT rowid FROM f ORDER BY 1",
    ),
    (
        "UPDATE f SET title = 'renamed' WHERE rowid IN (SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'cafe')",
        "SELECT d.id FROM docs d JOIN f ON f.rowid = d.id WHERE f MATCH 'renamed'",
    ),
];

type Rows = Result<Vec<Vec<String>>, String>;

fn ours(rows: fsqlite_error::Result<Vec<Row>>) -> Rows {
    let tag = |value: &SqliteValue| match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

fn stock(conn: &rusqlite::Connection, sql: &str, params: &[&str]) -> Rows {
    use rusqlite::types::Value;
    let text = |error: rusqlite::Error| match error {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    };
    let mut statement = conn.prepare(sql).map_err(text)?;
    let width = statement.column_count();
    statement
        .query_map(rusqlite::params_from_iter(params), |row| {
            (0..width)
                .map(|index| {
                    Ok(match row.get::<_, Value>(index)? {
                        Value::Null => "NULL".to_owned(),
                        Value::Integer(n) => format!("int:{n}"),
                        Value::Real(f) => format!("real:{f}"),
                        Value::Text(s) => format!("text:{s}"),
                        Value::Blob(b) => format!("blob:{b:?}"),
                    })
                })
                .collect()
        })
        .map_err(text)?
        .collect::<Result<_, _>>()
        .map_err(text)
}

async fn prepared(conn: &Connection, sql: &str, params: &[SqliteValue]) -> Rows {
    match conn.prepare(sql).await {
        Ok(statement) => ours(statement.query_with_params(params).await),
        Err(error) => Err(error.to_string()),
    }
}

async fn compare(label: &str, frank: &Connection, reference: &rusqlite::Connection) -> Vec<String> {
    let mut diffs = Vec::new();
    for table in ["f", "g"] {
        for template in STATEMENTS {
            let sql = template.replace("@T@", table);
            let expected = stock(reference, &sql, &[]);
            assert!(expected.is_ok(), "stock refuses `{sql}`: {expected:?}");
            for (path, answer) in [
                ("ad hoc", ours(frank.query(&sql).await)),
                ("prepared", prepared(frank, &sql, &[]).await),
            ] {
                if answer != expected {
                    diffs.push(format!(
                        "[{label}, {path}] `{sql}`\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
        }
        for (template, values) in BOUND {
            let sql = template.replace("@T@", table);
            for value in *values {
                let expected = stock(reference, &sql, &[value]);
                assert!(expected.is_ok(), "stock refuses `{sql}` with {value}: {expected:?}");
                let params = [SqliteValue::Text((*value).into())];
                for (path, answer) in [
                    ("ad hoc", ours(frank.query_with_params(&sql, &params).await)),
                    ("prepared", prepared(frank, &sql, &params).await),
                ] {
                    if answer != expected {
                        diffs.push(format!(
                            "[{label}, {path}] `{sql}` with {value}\n   fsqlite {answer:?}\n   stock   {expected:?}"
                        ));
                    }
                }
            }
        }
        for (template, text) in REFUSED {
            let sql = template.replace("@T@", table);
            let text = text.replace("@T@", table);
            let expected = stock(reference, &sql, &[]);
            assert!(
                expected.as_ref().is_err_and(|error| error.contains(&text)),
                "stock on `{sql}`: {expected:?}"
            );
            for (path, answer) in [
                ("ad hoc", ours(frank.query(&sql).await)),
                ("prepared", prepared(frank, &sql, &[]).await),
            ] {
                if !answer.as_ref().is_err_and(|error| error.contains(&text)) {
                    diffs.push(format!(
                        "[{label}, {path}] `{sql}`\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
        }
    }
    diffs
}

fn check(diffs: &[String]) {
    assert!(
        diffs.is_empty(),
        "{} answers differ from SQLite's:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}

#[test]
fn match_in_a_join_answers_from_the_index_in_memory() {
    asupersync::test_utils::run_test(|| async {
        let frank = Connection::open(":memory:").await.unwrap();
        frank.execute_batch(SCHEMA).await.unwrap();
        let reference = rusqlite::Connection::open_in_memory().unwrap();
        reference.execute_batch(SCHEMA).unwrap();
        check(&compare("memory", &frank, &reference).await);
    });
}

#[test]
fn match_in_a_join_answers_from_the_index_in_a_file_and_after_reopening_it() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frank.db");
        let path = path.to_str().unwrap();
        let reference = rusqlite::Connection::open_in_memory().unwrap();
        reference.execute_batch(SCHEMA).unwrap();

        let frank = Connection::open(path).await.unwrap();
        frank.execute_batch(SCHEMA).await.unwrap();
        let mut diffs = compare("file", &frank, &reference).await;
        frank.close().await.unwrap();

        let frank = Connection::open(path).await.unwrap();
        diffs.extend(compare("reopened", &frank, &reference).await);
        frank.close().await.unwrap();
        check(&diffs);
    });
}

#[test]
fn writes_from_a_match_join_change_the_rows_sqlite_changes() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("frank.db");
        let mut diffs = Vec::new();
        for target in [":memory:", path.to_str().unwrap()] {
            let frank = Connection::open(target).await.unwrap();
            frank.execute_batch(SCHEMA).await.unwrap();
            let reference = rusqlite::Connection::open_in_memory().unwrap();
            reference.execute_batch(SCHEMA).unwrap();
            for (write, read) in WRITES {
                reference
                    .execute_batch(write)
                    .unwrap_or_else(|error| panic!("stock refuses `{write}`: {error}"));
                let outcome = frank.execute(write).await.map_err(|error| error.to_string());
                let expected = stock(&reference, read, &[]);
                let answer = ours(frank.query(read).await);
                if outcome.is_err() || answer != expected {
                    diffs.push(format!(
                        "[{target}] `{write}` {outcome:?}\n   fsqlite {answer:?}\n   stock   {expected:?}"
                    ));
                }
            }
            frank.close().await.unwrap();
        }
        check(&diffs);
    });
}
