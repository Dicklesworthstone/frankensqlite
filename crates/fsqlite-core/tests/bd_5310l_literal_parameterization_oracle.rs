#![recursion_limit = "512"]

//! bd-5310l — a literal statement run through its parameterized form must be
//! indistinguishable from the same statement run as text.
//!
//! `Connection::query` rewrites a few literal statement shapes to numbered
//! parameters so that statements differing only in their literals share one
//! parse and one compiled program (`connection/literal_params.rs`). A
//! statement of any other shape runs that way too once its shape has come back
//! and its program turned out not to depend on its literals (bd-w4pr1.38.64).
//! Everything here is checked three ways:
//!
//! * `recognized`: the statement as an application writes it, which takes the
//!   parameterized path;
//! * `text`: the same statement with a comment before its table that no other
//!   statement carries, so its shape never comes back and it takes the
//!   ordinary text path;
//! * `stock`: the first form on stock SQLite (rusqlite).
//!
//! The case a careless rewrite gets wrong is in the matrix on purpose: binding
//! `'123'` as the integer it looks like, or a sign-carrying literal as its
//! magnitude, stores a different type in the BLOB and untyped columns, and
//! the stored type and value show it. Values are compared as values (a REAL
//! by its bits), not through the engines' own number formatting.
//!
//! The last part proves the mechanism is engaged at all: 120 distinct literal
//! statements of two shapes parse a handful of times on the recognized form
//! and once each on the text form.

use fsqlite_core::connection::{
    Connection, TraceEvent, TraceMask, hot_path_profile_snapshot, reset_hot_path_profile,
    set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;

const AFFINITY_TABLE: &str = "CREATE TABLE m(id INTEGER PRIMARY KEY, i INTEGER, r REAL, n NUMERIC, t TEXT, b BLOB, x)";
const AFFINITY_DUMP: &str = "SELECT id, typeof(i), i, typeof(r), r, typeof(n), n, typeof(t), t, typeof(b), b, typeof(x), x FROM m ORDER BY id";
const TWO_COLUMN_DUMP: &str = "SELECT typeof(a), a, typeof(b), b FROM s ORDER BY rowid";

/// Literals of every kind the recognizer binds, plus the ones it must refuse.
const LITERALS: &[&str] = &[
    "42",
    "-7",
    "+9",
    "0",
    "-0",
    "3.5",
    "-0.25",
    "5.0",
    "-5.0",
    "1e3",
    "-1.5e-3",
    ".5",
    "0x1F",
    "-0x10",
    "9223372036854775807",
    "-9223372036854775807",
    "007",
    "- 7",
    "1234.5678",
    "'abc'",
    "'123'",
    "'-7'",
    "'1.5'",
    "'1e3'",
    "' 12 '",
    "''",
    "'it''s'",
    "'semi;colon -- and /* comment */ openers'",
    "x'00ff'",
    "x''",
    "NULL",
    // Refused by the recognizer (as are the exponent, leading-dot, hex and
    // blob spellings above), so both fsqlite forms take the text path; they
    // stay in the matrix to pin that against stock as well.
    "9223372036854775808",
    "-9223372036854775808",
];

async fn open(path: &str) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
    conn
}

fn text_of(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(value) => value.to_string(),
        SqliteValue::Float(value) => format!("{value:?}"),
        SqliteValue::Text(value) => value.to_string(),
        SqliteValue::Blob(value) => format!("{value:?}"),
    }
}

/// Run one statement on fsqlite: rows as text lines, or the error text.
async fn run(conn: &Connection, sql: &str) -> Result<Vec<String>, String> {
    conn.query(sql)
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(text_of)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect()
        })
        .map_err(|error| error.to_string())
}

/// Run one statement on stock SQLite: rows as text lines, or the error text.
fn run_stock(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let mut statement = conn.prepare(sql).map_err(|error| error.to_string())?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|error| error.to_string())?;
    let mut out = Vec::new();
    loop {
        let row = match rows.next() {
            Ok(Some(row)) => row,
            Ok(None) => break,
            Err(error) => return Err(error.to_string()),
        };
        let mut cells = Vec::with_capacity(columns);
        for index in 0..columns {
            let value: rusqlite::types::Value = row.get(index).map_err(|error| error.to_string())?;
            cells.push(match value {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(value) => value.to_string(),
                rusqlite::types::Value::Real(value) => format!("{value:?}"),
                rusqlite::types::Value::Text(value) => value,
                rusqlite::types::Value::Blob(value) => format!("{value:?}"),
            });
        }
        out.push(cells.join("|"));
    }
    Ok(out)
}

/// The statement as the recognizer sees it, and the same statement on the
/// ordinary text path (a comment of its own before the table).
fn forms(sql: &str, table: &str) -> (String, String) {
    static WRITTEN: AtomicU64 = AtomicU64::new(0);
    let needle = format!(" {table}");
    let position = sql.find(&needle).expect("statement names its table");
    let mut text_form = sql.to_owned();
    let number = WRITTEN.fetch_add(1, Ordering::Relaxed);
    text_form.insert_str(position + 1, &format!("/* {number} */ "));
    (sql.to_owned(), text_form)
}

/// How closely a group of statements is held to stock. The parameterized and
/// text paths are always compared exactly with each other.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StockCheck {
    /// Rows, error text, `changes()` and `last_insert_rowid()` equal stock's.
    Exact,
    /// Success or failure and rows equal stock's, as do the final contents.
    /// For groups whose error wording or counters this change does not touch
    /// and whose parity with stock other suites own.
    Outcome,
}

/// Run `statements` on all three arms and compare every outcome, then the
/// result of `dump`.
async fn compare(
    recognized: &Connection,
    text: &Connection,
    stock: &rusqlite::Connection,
    table: &str,
    statements: &[String],
    dump: &str,
    stock_check: StockCheck,
) {
    for sql in statements {
        let (recognized_sql, text_sql) = forms(sql, table);
        let via_parameters = run(recognized, &recognized_sql).await;
        let via_text = run(text, &text_sql).await;
        let via_stock = run_stock(stock, &recognized_sql);
        assert_eq!(
            via_parameters, via_text,
            "parameterized and text paths differ for: {sql}"
        );
        match (&via_parameters, &via_stock) {
            (Ok(rows), Ok(stock_rows)) => {
                assert_eq!(rows, stock_rows, "rows differ from stock for: {sql}");
            }
            (Err(error), Err(stock_error)) => {
                if stock_check == StockCheck::Exact {
                    assert_eq!(error, stock_error, "error text differs from stock for: {sql}");
                }
            }
            (ours, theirs) => {
                panic!("outcome differs from stock for: {sql}\n fsqlite: {ours:?}\n stock: {theirs:?}")
            }
        }
        for probe in ["SELECT changes()", "SELECT last_insert_rowid()"] {
            let ours = run(recognized, probe).await;
            assert_eq!(ours, run(text, probe).await, "{probe} after: {sql}");
            if via_parameters.is_ok() && stock_check == StockCheck::Exact {
                assert_eq!(ours, run_stock(stock, probe), "{probe} vs stock after: {sql}");
            }
        }
    }
    let ours = run(recognized, dump).await;
    assert_eq!(ours, run(text, dump).await, "final contents: parameterized vs text");
    assert_eq!(ours, run_stock(stock, dump), "final contents: fsqlite vs stock");
}

/// Run `SELECT {columns} FROM {table} WHERE {key} = n` for the 60 keys from
/// `first` on the parameterized arm with the hot-path profile reset first
/// (texts no earlier call ran, so none is in a parse cache), then compare
/// every answer with the text form and with stock. Returns the parameterized
/// arm's parse-cache misses: a handful when the shape runs parameterized, at
/// least 60 when it is left to the text path (bd-05xlf).
async fn distinct_key_select_parses(
    recognized: &Connection,
    text: &Connection,
    stock: &rusqlite::Connection,
    table: &str,
    columns: &str,
    key: &str,
    first: i64,
) -> u64 {
    let statements: Vec<String> = (first..first + 60)
        .map(|n| format!("SELECT {columns} FROM {table} WHERE {key} = {n}"))
        .collect();
    distinct_statement_parses(recognized, text, stock, table, &statements).await
}

/// [`distinct_key_select_parses`] for statements written out by the caller:
/// each runs once on the parameterized arm with the hot-path profile reset
/// first, then every answer is compared with the text form and with stock.
/// Returns the parameterized arm's parse-cache misses.
async fn distinct_statement_parses(
    recognized: &Connection,
    text: &Connection,
    stock: &rusqlite::Connection,
    table: &str,
    statements: &[String],
) -> u64 {
    reset_hot_path_profile();
    let mut answers = Vec::with_capacity(statements.len());
    for sql in statements {
        answers.push(run(recognized, sql).await);
    }
    let misses = hot_path_profile_snapshot().parser.parse_cache_misses;
    for (sql, ours) in statements.iter().zip(&answers) {
        let (_, text_sql) = forms(sql, table);
        assert_eq!(ours, &run(text, &text_sql).await, "parameterized vs text: {sql}");
        assert_eq!(ours, &run_stock(stock, sql), "fsqlite vs stock: {sql}");
    }
    misses
}

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// Held by every test of this file: the parse counters are the process's, so a
/// test running beside one that reads them would be counted in.
static HOT_PATH_PROFILE_TEST_LOCK: Mutex<()> = Mutex::new(());

#[test]
fn literal_statements_run_identically_parameterized_as_text_and_on_stock() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path_of = |name: &str| {
            dir.path()
                .join(name)
                .to_str()
                .expect("utf-8 path")
                .to_owned()
        };
        let recognized = open(&path_of("recognized.db")).await;
        let text = open(&path_of("text.db")).await;
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");

        // --- every literal kind into every column affinity -----------------
        for conn in [&recognized, &text] {
            conn.execute(AFFINITY_TABLE).await.expect("ddl");
        }
        stock.execute_batch(AFFINITY_TABLE).expect("stock ddl");
        let inserts: Vec<String> = LITERALS
            .iter()
            .map(|literal| {
                format!(
                    "INSERT INTO m(i, r, n, t, b, x) VALUES ({literal}, {literal}, {literal}, {literal}, {literal}, {literal})"
                )
            })
            .collect();
        compare(&recognized, &text, &stock, "m", &inserts, AFFINITY_DUMP, StockCheck::Exact).await;

        // --- an explicit rowid, with and without a column list --------------
        let keyed = [
            "INSERT INTO m VALUES (1000, 1, 2.0, 3, 'four', x'05', 6)",
            "INSERT INTO m(id, t) VALUES (-5, 'negative key')",
            "INSERT INTO m(t, id) VALUES ('listed after', 2000)",
        ]
        .map(str::to_owned);
        compare(&recognized, &text, &stock, "m", &keyed, AFFINITY_DUMP, StockCheck::Exact).await;

        // --- rowid lookups, updates and deletes ----------------------------
        let by_key = [
            "SELECT t, typeof(t) FROM m WHERE id = 1000",
            "SELECT i, r, n, t, b, x FROM m WHERE id = 1000",
            "SELECT * FROM m WHERE id = -5",
            "SELECT t FROM m WHERE id = 424242",
            "SELECT t FROM m WHERE id = +2000",
            "UPDATE m SET i = i + 1, t = 'updated', x = NULL WHERE id = 1000",
            "UPDATE m SET r = r - 0.5, n = i WHERE id = 1000",
            "UPDATE m SET t = '123', b = '123', x = -7 WHERE id = 2000",
            "UPDATE m SET t = 'no such row' WHERE id = 424242",
            "DELETE FROM m WHERE id = -5",
            "DELETE FROM m WHERE id = 424242",
            "SELECT t FROM m WHERE id = -5",
        ]
        .map(str::to_owned);
        compare(&recognized, &text, &stock, "m", &by_key, AFFINITY_DUMP, StockCheck::Exact).await;

        // --- statements that fail -------------------------------------------
        let constrained = "CREATE TABLE c(id INTEGER PRIMARY KEY, u TEXT UNIQUE, nn INTEGER NOT NULL, k INTEGER CHECK (k < 10))";
        for conn in [&recognized, &text] {
            conn.execute(constrained).await.expect("ddl");
        }
        stock.execute_batch(constrained).expect("stock ddl");
        let failing = [
            "INSERT INTO c VALUES (1, 'a', 1, 1)",
            "INSERT INTO c VALUES (1, 'b', 1, 1)",
            "INSERT INTO c VALUES (2, 'a', 1, 1)",
            "INSERT INTO c(id, u) VALUES (3, 'c')",
            "INSERT INTO c VALUES (4, 'd', 1, 99)",
            "INSERT INTO c VALUES ('not a rowid', 'e', 1, 1)",
            "INSERT INTO c VALUES (5, 'f', 1)",
            "INSERT INTO c(id, nosuch) VALUES (6, 'g')",
            "INSERT INTO nosuch VALUES (1)",
            "UPDATE c SET nosuch = 1 WHERE id = 1",
            "UPDATE c SET u = 'a', k = 5 WHERE id = 1",
            "UPDATE c SET k = 99 WHERE id = 1",
            "SELECT nosuch FROM c WHERE id = 1",
            "SELECT u FROM nosuch WHERE id = 1",
            "DELETE FROM nosuch WHERE id = 1",
            "INSERT INTO c VALUES (7, 'h', 2, 3)",
        ]
        .map(str::to_owned);
        // The parameterized and text paths must report one error text; whether
        // that text equals stock's word for word is older than this change, so
        // only the outcome (error or not) and the final contents are compared.
        compare(
            &recognized,
            &text,
            &stock,
            "c",
            &failing[..8],
            "SELECT id, u, nn, k FROM c ORDER BY id",
            StockCheck::Outcome,
        )
        .await;
        for sql in &failing[8..] {
            // These name a table that does not exist, or are covered above;
            // `forms` needs the table name, so they run unqualified on both.
            let ours = run(&recognized, sql).await;
            assert_eq!(ours.is_ok(), run_stock(&stock, sql).is_ok(), "outcome vs stock: {sql}");
            let _ = run(&text, sql).await;
        }
        assert_eq!(
            run(&recognized, "SELECT id, u, nn, k FROM c ORDER BY id").await,
            run_stock(&stock, "SELECT id, u, nn, k FROM c ORDER BY id"),
            "contents after the failing statements"
        );

        // --- a schema change between two uses of one statement shape ---------
        for conn in [&recognized, &text] {
            conn.execute("CREATE TABLE s(a INTEGER, b TEXT)").await.expect("ddl");
        }
        stock.execute_batch("CREATE TABLE s(a INTEGER, b TEXT)").expect("stock ddl");
        let before = ["INSERT INTO s VALUES (1, '10')", "INSERT INTO s VALUES ('2', 20)"].map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "s",
            &before,
            TWO_COLUMN_DUMP,
            StockCheck::Exact,
        )
        .await;
        // Same statement texts, same arity, the two affinities swapped: a
        // program kept from the first table would store the old types.
        let swap = "DROP TABLE s; CREATE TABLE s(a TEXT, b INTEGER)";
        for conn in [&recognized, &text] {
            conn.execute_batch(swap).await.expect("schema change");
        }
        stock.execute_batch(swap).expect("stock schema change");
        compare(
            &recognized,
            &text,
            &stock,
            "s",
            &before,
            TWO_COLUMN_DUMP,
            StockCheck::Exact,
        )
        .await;
        assert_eq!(
            run(&recognized, "SELECT typeof(a), typeof(b) FROM s ORDER BY rowid").await,
            Ok(vec!["text|integer".to_owned(), "text|integer".to_owned()]),
            "the second table's affinities apply to the reused statement text"
        );

        // --- tables with behaviour attached -----------------------------------
        // Triggers, AUTOINCREMENT, defaults, a generated column, STRICT typing,
        // WITHOUT ROWID and foreign keys all read the inserted or assigned
        // values; a bound value must reach each of them as the literal did.
        let attached = "PRAGMA foreign_keys = ON; \
            CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT, a INTEGER DEFAULT 7, \
                b TEXT NOT NULL DEFAULT 'd', g INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL); \
            CREATE TABLE log(what TEXT, old_a, new_a, new_b); \
            CREATE TRIGGER p_ai AFTER INSERT ON p BEGIN \
                INSERT INTO log VALUES ('ins', NULL, new.a, new.b); END; \
            CREATE TRIGGER p_au AFTER UPDATE ON p BEGIN \
                INSERT INTO log VALUES ('upd', old.a, new.a, new.b); END; \
            CREATE TRIGGER p_bd BEFORE DELETE ON p BEGIN \
                INSERT INTO log VALUES ('del', old.a, NULL, old.b); END; \
            CREATE TABLE st(id INTEGER PRIMARY KEY, n INTEGER, t TEXT) STRICT; \
            CREATE TABLE wr(k INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID; \
            CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id))";
        for conn in [&recognized, &text] {
            conn.execute_batch(attached).await.expect("ddl");
        }
        stock.execute_batch(attached).expect("stock ddl");
        let on_p = [
            "INSERT INTO p(a) VALUES (5)",
            "INSERT INTO p(b) VALUES ('x')",
            "INSERT INTO p(id, a, b) VALUES (10, 1, 'ten')",
            "INSERT INTO p(a, b) VALUES (NULL, 'n')",
            "INSERT INTO p(a, b) VALUES ('12', 34)",
            "UPDATE p SET a = a + 10 WHERE id = 1",
            "UPDATE p SET b = 'z', a = 3 WHERE id = 10",
            "SELECT a, b, g FROM p WHERE id = 10",
            "UPDATE p SET b = NULL WHERE id = 10",
            "DELETE FROM p WHERE id = 2",
            "INSERT INTO p(a) VALUES (6)",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "p",
            &on_p,
            "SELECT id, a, b, g FROM p ORDER BY id",
            StockCheck::Outcome,
        )
        .await;
        let on_strict = [
            "INSERT INTO st VALUES (1, 5, 'five')",
            "INSERT INTO st VALUES (2, '6', 7)",
            "INSERT INTO st VALUES (3, 'x', 't')",
            "INSERT INTO st VALUES (4, 1.5, 't')",
            "UPDATE st SET n = 'y' WHERE id = 1",
            "UPDATE st SET n = '8', t = 9 WHERE id = 1",
            "SELECT n, t FROM st WHERE id = 1",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "st",
            &on_strict,
            "SELECT id, typeof(n), n, typeof(t), t FROM st ORDER BY id",
            StockCheck::Outcome,
        )
        .await;
        let on_without_rowid = [
            "INSERT INTO wr VALUES (1, 'one')",
            "INSERT INTO wr VALUES (1, 'again')",
            "INSERT INTO wr(v, k) VALUES ('two', 2)",
            "SELECT v FROM wr WHERE k = 1",
            "UPDATE wr SET v = 'uno' WHERE k = 1",
            "DELETE FROM wr WHERE k = 2",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "wr",
            &on_without_rowid,
            "SELECT k, v FROM wr ORDER BY k",
            StockCheck::Outcome,
        )
        .await;
        let on_child = [
            "INSERT INTO child VALUES (1, 10)",
            "INSERT INTO child VALUES (2, 999)",
            // An explicit rowid: on a file database the automatic rowid after
            // a failed explicit-rowid INSERT differs from stock on main
            // already (3 where stock gives 2), on the text path too. That is
            // bd-failed-insert-rowid-floor-l53w4; when it closes, this row can
            // go back to `INSERT INTO child(pid) VALUES (1)`.
            "INSERT INTO child VALUES (3, 1)",
            "UPDATE child SET pid = 998 WHERE id = 1",
            "UPDATE child SET pid = 11 WHERE id = 1",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "child",
            &on_child,
            "SELECT id, pid FROM child ORDER BY id",
            StockCheck::Outcome,
        )
        .await;
        // The parent rows the children point at cannot go; the others can.
        let parent_deletes = [
            "DELETE FROM p WHERE id = 3",
            "DELETE FROM p WHERE id = 1",
            "DELETE FROM p WHERE id = 10",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "p",
            &parent_deletes,
            "SELECT id, a, b, g FROM p ORDER BY id",
            StockCheck::Outcome,
        )
        .await;
        for dump in [
            "SELECT what, old_a, new_a, new_b FROM log ORDER BY rowid",
            "SELECT name, seq FROM sqlite_sequence ORDER BY name",
        ] {
            let ours = run(&recognized, dump).await;
            assert_eq!(ours, run(&text, dump).await, "{dump}: parameterized vs text");
            assert_eq!(ours, run_stock(&stock, dump), "{dump}: fsqlite vs stock");
        }

        // --- a key that is not the rowid alias: the SELECT runs parameterized
        // (bd-05xlf), the UPDATE and the DELETE are left to the text path ------
        for conn in [&recognized, &text] {
            conn.execute("CREATE TABLE w(k INTEGER, v TEXT)").await.expect("ddl");
            conn.execute("CREATE INDEX w_k ON w(k)").await.expect("index");
        }
        stock
            .execute_batch("CREATE TABLE w(k INTEGER, v TEXT); CREATE INDEX w_k ON w(k)")
            .expect("stock ddl");
        let non_key = [
            "INSERT INTO w VALUES (1, 'a')",
            "INSERT INTO w VALUES (1, 'b')",
            "INSERT INTO w VALUES (2, 'c')",
            "SELECT v FROM w WHERE k = 1",
            "UPDATE w SET v = 'z' WHERE k = 1",
            "DELETE FROM w WHERE k = 2",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "w",
            &non_key,
            "SELECT k, v FROM w ORDER BY rowid",
            StockCheck::Exact,
        )
        .await;

        // --- a SELECT keyed on another column (bd-05xlf) ----------------------
        // Every column affinity, indexed and not, a NOCASE column and a VIRTUAL
        // generated column, holding integers, integer-looking text, reals,
        // blobs and NULLs, several rows per key. An integer bound to ?1 must
        // match the rows the literal matches, in stock's order.
        let secondary = "CREATE TABLE sk(id INTEGER PRIMARY KEY, i INTEGER, t TEXT, r REAL, n NUMERIC, \
                b BLOB, x, c TEXT COLLATE NOCASE, u INTEGER, g INTEGER GENERATED ALWAYS AS (i * 2) VIRTUAL); \
            CREATE INDEX sk_i ON sk(i); CREATE INDEX sk_t ON sk(t); CREATE INDEX sk_r ON sk(r); \
            CREATE INDEX sk_n ON sk(n); CREATE INDEX sk_b ON sk(b); CREATE INDEX sk_x ON sk(x); \
            CREATE INDEX sk_c ON sk(c)";
        for conn in [&recognized, &text] {
            conn.execute_batch(secondary).await.expect("ddl");
        }
        stock.execute_batch(secondary).expect("stock ddl");
        let stored = [
            "13", "13", "'13'", "' 13'", "13.0", "13.5", "-7", "'-7'", "0", "NULL", "x'0d'", "'abc'",
            "26",
        ];
        let secondary_rows: Vec<String> = stored
            .iter()
            .map(|value| {
                format!(
                    "INSERT INTO sk(i, t, r, n, b, x, c, u) VALUES ({value}, {value}, {value}, {value}, {value}, {value}, {value}, {value})"
                )
            })
            .collect();
        compare(
            &recognized,
            &text,
            &stock,
            "sk",
            &secondary_rows,
            "SELECT id, typeof(i), i, typeof(t), t, typeof(r), r, typeof(n), n, typeof(b), b, \
                 typeof(x), x, typeof(c), c, typeof(u), u, g FROM sk ORDER BY id",
            StockCheck::Exact,
        )
        .await;
        let mut by_secondary = Vec::new();
        for column in ["i", "t", "r", "n", "b", "x", "c", "u", "g"] {
            for key in ["13", "+13", "-7", "0", "-0", "26", "424242"] {
                by_secondary.push(format!("SELECT id, {column} FROM sk WHERE {column} = {key}"));
            }
        }
        by_secondary.push("SELECT * FROM sk WHERE c = 13".to_owned());
        by_secondary.push("SELECT id FROM sk WHERE i = NULL".to_owned());
        compare(
            &recognized,
            &text,
            &stock,
            "sk",
            &by_secondary,
            "SELECT count(*) FROM sk",
            StockCheck::Exact,
        )
        .await;
        // An unknown projection column fails on the parameterized path as on
        // the text path; an unknown key column is left to the text path. Their
        // error wording against stock belongs to other suites.
        let secondary_errors = [
            "SELECT id, nosuch FROM sk WHERE i = 13",
            "SELECT id FROM sk WHERE nosuch = 13",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "sk",
            &secondary_errors,
            "SELECT count(*) FROM sk",
            StockCheck::Outcome,
        )
        .await;

        // --- the mechanism is engaged ----------------------------------------
        // Counters are process-global; this file has one test.
        for conn in [&recognized, &text] {
            conn.execute("CREATE TABLE e(id INTEGER PRIMARY KEY, w INTEGER, s TEXT)")
                .await
                .expect("ddl");
        }
        set_hot_path_profile_enabled(true);
        let mut misses = Vec::new();
        let mut direct_execs = Vec::new();
        for (conn, as_text) in [(&recognized, false), (&text, true)] {
            let written = |sql: String| if as_text { forms(&sql, "e").1 } else { sql };
            reset_hot_path_profile();
            for row in 0..60 {
                conn.query(&written(format!(
                    "INSERT INTO e(w, s) VALUES ({row}, 'payload-{row}')"
                )))
                .await
                .expect("insert");
            }
            for row in 1..=60 {
                conn.query(&written(format!("SELECT w, s FROM e WHERE id = {row}")))
                    .await
                    .expect("select");
            }
            let snap = hot_path_profile_snapshot();
            misses.push((snap.parser.parse_cache_misses, snap.parser.compiled_cache_misses));
            direct_execs.push(snap.prepared_direct_insert_executions);
        }
        // bd-w4pr1.13.35: verify explicit-txn & autocommit literal INSERTs via
        // both `query()` and `execute()` engage `PreparedDirectSimpleInsert`.
        reset_hot_path_profile();
        recognized.execute("BEGIN").await.expect("begin");
        for row in 60..80 {
            recognized
                .execute(&format!("INSERT INTO e(w, s) VALUES ({row}, 'exec-{row}')"))
                .await
                .expect("execute insert");
        }
        recognized.execute("COMMIT").await.expect("commit");
        let execute_direct_hits = hot_path_profile_snapshot().prepared_direct_insert_executions;
        set_hot_path_profile_enabled(false);
        let (recognized_misses, text_misses) = (misses[0], misses[1]);
        assert!(
            recognized_misses.0 <= 4 && recognized_misses.1 <= 4,
            "120 literal statements of two shapes parse and compile a handful of times, got {recognized_misses:?}"
        );
        assert!(
            direct_execs[0] >= 60,
            "recognized literal INSERTs must engage prepared direct-simple insert lane, got {}",
            direct_execs[0]
        );
        assert!(
            execute_direct_hits >= 20,
            "explicit-txn Connection::execute literal INSERTs must engage prepared direct-simple insert lane, got {execute_direct_hits}"
        );
        assert!(
            text_misses.0 >= 120,
            "the text path parses each distinct statement, got {text_misses:?}"
        );
        // Bring `text` to the same 80 rows before the equality check.
        text.execute("BEGIN").await.expect("begin text");
        for row in 60..80 {
            text.execute(&format!("INSERT INTO e(w, s) VALUES ({row}, 'exec-{row}')"))
                .await
                .expect("execute text insert");
        }
        text.execute("COMMIT").await.expect("commit text");
        assert_eq!(
            run(
                &recognized,
                "SELECT count(*), sum(w), sum(length(s)) FROM e"
            )
            .await,
            run(&text, "SELECT count(*), sum(w), sum(length(s)) FROM e").await,
        );

        // --- a secondary key runs parameterized; a table whose plan could
        // read the literal does not (bd-05xlf) -------------------------------
        let keyed = "CREATE TABLE e2(id INTEGER PRIMARY KEY, k INTEGER, v TEXT); \
            CREATE INDEX e2_k ON e2(k); \
            CREATE TABLE pk2(id INTEGER PRIMARY KEY, k INTEGER, v TEXT); \
            CREATE INDEX pk2_k ON pk2(k) WHERE k > 10; \
            CREATE TABLE wr2(k INTEGER PRIMARY KEY, j INTEGER, v TEXT) WITHOUT ROWID; \
            CREATE INDEX wr2_j ON wr2(j)";
        let keyed_rows = "INSERT INTO e2(k, v) VALUES (1, 'a'), (5, 'b'), (5, 'c'), (11, 'd'), (59, 'e'), \
                (105, 'f'), (205, 'g'); \
            INSERT INTO pk2(k, v) VALUES (1, 'a'), (5, 'b'), (11, 'c'), (11, 'd'), (59, 'e'); \
            INSERT INTO wr2(k, j, v) VALUES (1, 5, 'a'), (2, 5, 'b'), (3, 11, 'c'), (4, 59, 'd')";
        for conn in [&recognized, &text] {
            conn.execute_batch(keyed).await.expect("ddl");
            conn.execute_batch(keyed_rows).await.expect("rows");
        }
        stock.execute_batch(keyed).expect("stock ddl");
        stock.execute_batch(keyed_rows).expect("stock rows");
        set_hot_path_profile_enabled(true);
        let engaged =
            distinct_key_select_parses(&recognized, &text, &stock, "e2", "id, v", "k", 0).await;
        let partial =
            distinct_key_select_parses(&recognized, &text, &stock, "pk2", "id, v", "k", 0).await;
        let without_rowid =
            distinct_key_select_parses(&recognized, &text, &stock, "wr2", "k, v", "j", 0).await;
        // Schema changes between uses of one statement shape: a partial index
        // added to the table turns the shape back to the text path, and
        // dropping it admits the shape again.
        for conn in [&recognized, &text] {
            conn.execute("CREATE INDEX e2_v ON e2(v) WHERE k > 3")
                .await
                .expect("partial index");
        }
        stock
            .execute_batch("CREATE INDEX e2_v ON e2(v) WHERE k > 3")
            .expect("stock partial index");
        let after_partial =
            distinct_key_select_parses(&recognized, &text, &stock, "e2", "id, v", "k", 100).await;
        for conn in [&recognized, &text] {
            conn.execute("DROP INDEX e2_v").await.expect("drop index");
        }
        stock.execute_batch("DROP INDEX e2_v").expect("stock drop index");
        let after_drop =
            distinct_key_select_parses(&recognized, &text, &stock, "e2", "id, v", "k", 200).await;
        set_hot_path_profile_enabled(false);
        assert!(
            engaged <= 4,
            "60 secondary-key SELECTs parse a handful of times, got {engaged}"
        );
        assert!(
            partial >= 60,
            "a table with a partial index keeps the text path, got {partial}"
        );
        assert!(
            without_rowid <= 4,
            "the plan of a key of a WITHOUT ROWID table does not read it, got {without_rowid}"
        );
        assert!(
            after_partial >= 60,
            "a partial index added later turns the shape away, got {after_partial}"
        );
        assert!(
            after_drop <= 4,
            "dropping it admits the shape again, got {after_drop}"
        );

        // --- aggregates over one key (bd-dyt2n / bd-w4pr1.13.18, lever L5 v4) --
        // Every column affinity on `sk` (INTEGER, TEXT, REAL, NUMERIC, BLOB,
        // untyped, NOCASE, unindexed, virtual generated): the INTEGER-affinity
        // indexed `i` runs parameterized at once, every other one once its two
        // programs were compared. Every query must answer identically to text
        // and stock.
        let mut aggregate_by_key = Vec::new();
        for column in ["i", "t", "r", "n", "b", "x", "c", "u", "g"] {
            for key in ["13", "-7", "0", "26", "424242"] {
                aggregate_by_key.push(format!("SELECT count(*) FROM sk WHERE {column} = {key}"));
                aggregate_by_key.push(format!(
                    "SELECT count(*), min({column}), max({column}), sum({column}) FROM sk \
                     WHERE {column} = {key}"
                ));
                aggregate_by_key.push(format!(
                    "SELECT total(r), avg(r), count(t), max(id) FROM sk WHERE {column} = {key}"
                ));
            }
        }
        compare(
            &recognized,
            &text,
            &stock,
            "sk",
            &aggregate_by_key,
            "SELECT count(*) FROM sk",
            StockCheck::Exact,
        )
        .await;

        // --- aggregates over ANDed integer keys (bd-dyt2n / bd-w4pr1.13.18) ----
        // Composite ascending INTEGER index (`mk_gh`), descending composite
        // index (`mk_desc`), TEXT index (`mk_t`), mixed-affinity composite
        // index (`mk_gn`), partial-index table (`pk3`), WITHOUT ROWID (`wr3`),
        // and non-monotone bare-column aggregate table (`d4t`).
        let multi = "CREATE TABLE mk(id INTEGER PRIMARY KEY, g INTEGER, h INTEGER, val REAL, \
                t TEXT, n NUMERIC, u); \
            CREATE INDEX mk_gh ON mk(g, h); \
            CREATE INDEX mk_t ON mk(t); \
            CREATE INDEX mk_gn ON mk(g, n); \
            CREATE TABLE mkd(id INTEGER PRIMARY KEY, g INTEGER, h INTEGER, val REAL); \
            CREATE INDEX mkd_gh_desc ON mkd(g ASC, h DESC); \
            CREATE TABLE pk3(id INTEGER PRIMARY KEY, g INTEGER, h INTEGER, val REAL); \
            CREATE INDEX pk3_gh ON pk3(g, h); CREATE INDEX pk3_v ON pk3(val) WHERE val > 0; \
            CREATE TABLE wr3(k INTEGER PRIMARY KEY, g INTEGER, h INTEGER, val REAL) WITHOUT ROWID; \
            CREATE INDEX wr3_gh ON wr3(g, h); \
            CREATE TABLE d4t(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT, n INTEGER); \
            CREATE INDEX d4t_ab ON d4t(a, b); \
            CREATE INDEX d4t_b ON d4t(b); \
            CREATE INDEX d4t_c ON d4t(c)";
        let mut multi_rows = String::new();
        for i in 0..96_i64 {
            let g = i % 6 - 2;
            let h = (i / 6) % 4;
            let val = if i % 7 == 0 {
                "NULL".to_owned()
            } else {
                format!("{}.5", i - 40)
            };
            let t = match i % 5 {
                0 => "'13'".to_owned(),
                1 => "NULL".to_owned(),
                2 => "13".to_owned(),
                _ => format!("'x{i}'"),
            };
            let n = if i % 3 == 0 {
                "'13'".to_owned()
            } else {
                i.to_string()
            };
            let u = if i % 4 == 0 {
                "NULL".to_owned()
            } else {
                (i * 3).to_string()
            };
            multi_rows.push_str(&format!(
                "INSERT INTO mk(g, h, val, t, n, u) VALUES ({g}, {h}, {val}, {t}, {n}, {u}); \
                 INSERT INTO mkd(g, h, val) VALUES ({g}, {h}, {val}); \
                 INSERT INTO pk3(g, h, val) VALUES ({g}, {h}, {val}); \
                 INSERT INTO wr3(k, g, h, val) VALUES ({i}, {g}, {h}, {val}); "
            ));
        }
        for i in 1..=200_i64 {
            let a = i % 11;
            let b = if i % 29 == 0 {
                "NULL".to_owned()
            } else {
                ((i * 7) % 17).to_string()
            };
            let c = format!("'v{}'", (i * 5) % 23);
            let n = i % 5;
            multi_rows.push_str(&format!(
                "INSERT INTO d4t(id, a, b, c, n) VALUES ({i}, {a}, {b}, {c}, {n}); "
            ));
        }
        for conn in [&recognized, &text] {
            conn.execute_batch(multi).await.expect("ddl");
            conn.execute_batch(&multi_rows).await.expect("rows");
        }
        stock.execute_batch(multi).expect("stock ddl");
        stock.execute_batch(&multi_rows).expect("stock rows");

        let mut by_keys = Vec::new();
        for g in ["-2", "-1", "0", "+3", "99"] {
            for h in ["0", "1", "-0", "3"] {
                by_keys.push(format!(
                    "SELECT count(*), sum(val) FROM mk WHERE g = {g} AND h = {h}"
                ));
                by_keys.push(format!(
                    "SELECT count(val), total(val), avg(val), min(val), max(val) FROM mk \
                     WHERE g = {g} AND h = {h}"
                ));
                // Out-of-order AND list over ascending INTEGER prefix (g, h).
                by_keys.push(format!(
                    "SELECT min(t), max(t), count(t), sum(n), max(u) FROM mk WHERE h = {h} AND g = {g}"
                ));
                // Bare column beside aggregate in either order (refused by recognizer).
                by_keys.push(format!(
                    "SELECT g, count(*) FROM mk WHERE g = {g} AND h = {h}"
                ));
                by_keys.push(format!(
                    "SELECT count(*), id FROM mk WHERE g = {g} AND h = {h}"
                ));
                by_keys.push(format!(
                    "SELECT id, val, t FROM mk WHERE g = {g} AND h = {h}"
                ));
                by_keys.push(format!("SELECT count(*) FROM mk WHERE g = {g} AND h = {h}"));
                by_keys.push(format!(
                    "SELECT max(h), min(h) FROM mk WHERE g = {g} AND id = {h}"
                ));
                by_keys.push(format!(
                    "SELECT count(*), sum(val) FROM mk WHERE g = {g} AND u = {h}"
                ));
                by_keys.push(format!(
                    "SELECT id, h, val, count(*) FROM mk WHERE g = {g} AND n = {h}"
                ));
            }
            by_keys.push(format!(
                "SELECT max(h), min(h), count(*) FROM mk WHERE g = {g}"
            ));
        }
        by_keys.extend([
            "SELECT count(*), sum(val) FROM mk WHERE g = 1 AND h = 2 AND id = 45".to_owned(),
            "SELECT count(*), sum(val) FROM mk WHERE g = 1 AND h = 2 AND id = 46".to_owned(),
            "SELECT count(*) FROM mk WHERE g = 1 AND g = 1".to_owned(),
            "SELECT count(*) FROM mk WHERE g = 1 AND g = 2".to_owned(),
            "SELECT count(*), sum(val) FROM mk WHERE t = 13 AND g = 0".to_owned(),
            "SELECT count(*), sum(u) FROM mk WHERE n = 13 AND h = 1".to_owned(),
            "SELECT count(*), max(val) FROM mk WHERE u = 9 AND id = 3".to_owned(),
            "SELECT count(*) FROM mk WHERE g = 1 AND h = NULL".to_owned(),
            "SELECT count(*) FROM mk WHERE g = NULL AND h = 1".to_owned(),
            "SELECT * FROM mk WHERE g = 2 AND h = 3".to_owned(),
            "SELECT count(*), sum(val) FROM mk WHERE id = 5".to_owned(),
            "SELECT count(*) FROM mk WHERE id = 5".to_owned(),
        ]);
        compare(
            &recognized,
            &text,
            &stock,
            "mk",
            &by_keys,
            "SELECT count(*) FROM mk",
            StockCheck::Exact,
        )
        .await;

        // Bare columns beside aggregates on non-monotone `d4t` (bd-d4rbi shapes,
        // including bare columns before and after aggregates, over index prefix
        // and with leftover keys): must match stock and text identically.
        let bare_agg_queries = [
            "SELECT id, b, c, count(*) FROM d4t WHERE a = 5 AND n = 2",
            "SELECT count(*), id, b, c FROM d4t WHERE a = 5 AND n = 2",
            "SELECT id, count(*) FROM d4t WHERE a = 5",
            "SELECT count(*), id FROM d4t WHERE a = 5",
            "SELECT b, count(*) FROM d4t WHERE a = 5",
            "SELECT count(*), c FROM d4t WHERE a = 5",
            "SELECT id, min(c) FROM d4t WHERE a = 5",
            "SELECT min(c), id FROM d4t WHERE a = 5",
            "SELECT id, max(c) FROM d4t WHERE a = 5",
            "SELECT max(c), id FROM d4t WHERE a = 5",
            "SELECT id, count(*) FROM d4t WHERE a = 5 AND b = 3",
            "SELECT count(*), c FROM d4t WHERE a = 5 AND b = 3",
            "SELECT id, min(b) FROM d4t WHERE a = 5",
            "SELECT min(b), id FROM d4t WHERE a = 5",
        ]
        .map(str::to_owned);
        compare(
            &recognized,
            &text,
            &stock,
            "d4t",
            &bare_agg_queries,
            "SELECT count(*) FROM d4t",
            StockCheck::Exact,
        )
        .await;

        // Engagement: 60 distinct key pairs of one shape parse a handful of
        // times, whether the recognizer admits the shape at once or its two
        // programs were compared after two runs as text (an OR, a string key, a
        // WITHOUT ROWID table, a DESC index key, a key without INTEGER
        // affinity: bd-w4pr1.38.64). Only the table with a partial index, whose
        // WHERE a literal can prove and a parameter cannot, keeps the text path.
        let shape = |columns: &str, table: &str, filter: &dyn Fn(i64) -> String| -> Vec<String> {
            (0..60)
                .map(|n| format!("SELECT {columns} FROM {table} WHERE {}", filter(n)))
                .collect()
        };
        set_hot_path_profile_enabled(true);
        let anded = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "mk",
            &shape("count(*), sum(val)", "mk", &|n| {
                format!("g = 1 AND h = {n}")
            }),
        )
        .await;
        let one_key_int_count = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "sk",
            &shape("count(*)", "sk", &|n| format!("i = {n}")),
        )
        .await;
        let one_key_text_count = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "sk",
            &shape("count(*)", "sk", &|n| format!("t = {n}")),
        )
        .await;
        let ored = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "mk",
            &shape("count(*), sum(val)", "mk", &|n| format!("g = 1 OR h = {n}")),
        )
        .await;
        let string_key = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "mk",
            &shape("count(*), sum(val)", "mk", &|n| {
                format!("g = 1 AND t = 'x{n}'")
            }),
        )
        .await;
        let partial_index = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "pk3",
            &shape("count(*), sum(val)", "pk3", &|n| {
                format!("g = 1 AND h = {n}")
            }),
        )
        .await;
        let without_rowid_pair = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "wr3",
            &shape("count(*), sum(val)", "wr3", &|n| {
                format!("g = 1 AND h = {n}")
            }),
        )
        .await;
        let desc_prefix = distinct_statement_parses(
            &recognized,
            &text,
            &stock,
            "mkd",
            &shape("count(*), sum(val)", "mkd", &|n| {
                format!("g = 1 AND h = {n}")
            }),
        )
        .await;
        set_hot_path_profile_enabled(false);
        assert!(
            anded <= 4,
            "60 aggregate SELECTs over two ANDed INTEGER keys parse a handful of times, got {anded}"
        );
        assert!(
            one_key_int_count <= 4,
            "60 count(*) SELECTs over one INTEGER index key parse a handful of times, got {one_key_int_count}"
        );
        for (parses, what) in [
            (one_key_text_count, "a TEXT-affinity aggregate key"),
            (ored, "an OR"),
            (string_key, "a string key"),
            (without_rowid_pair, "a WITHOUT ROWID table"),
            (desc_prefix, "a DESC key in the index prefix"),
        ] {
            assert!(
                parses <= 4,
                "{what}: two runs as text, then one comparison and bound runs, got {parses}"
            );
        }
        assert!(
            partial_index >= 60,
            "a table with a partial index keeps the text path, got {partial_index}"
        );

        // --- EXPLAIN-equality keeper for every admitted shape (bd-dyt2n) -------
        // Every shape the recognizer admits MUST compile, bound, to the same
        // access path as its literal form. A shape it refuses runs bound (8
        // distinct statements parse at most 4 times) exactly when the two access
        // paths are equal, and stays text (they parse at least 8 times) when a
        // literal steers the plan. The access path is read here from EXPLAIN on
        // its own, not taken from the engine's comparison.
        let admitted: [(&str, &[&str]); 8] = [
            (
                "SELECT count(*), sum(val) FROM mk WHERE g = {} AND h = {}",
                &["1", "2"],
            ),
            (
                "SELECT count(val), total(val), avg(val), min(val), max(val) FROM mk \
                 WHERE g = {} AND h = {}",
                &["-1", "3"],
            ),
            (
                "SELECT min(t), max(t), count(t), sum(n), max(u) FROM mk WHERE h = {} AND g = {}",
                &["0", "2"],
            ),
            (
                "SELECT count(*) FROM mk WHERE g = {} AND h = {}",
                &["1", "2"],
            ),
            (
                "SELECT max(h), min(h), count(*) FROM mk WHERE g = {}",
                &["1"],
            ),
            ("SELECT count(*), sum(val) FROM mk WHERE id = {}", &["5"]),
            ("SELECT count(*) FROM mk WHERE id = {}", &["5"]),
            ("SELECT count(*) FROM sk WHERE i = {}", &["13"]),
        ];
        let compared: [(&str, &[&str]); 13] = [
            // Two literals are seeked one after the other; two parameters go
            // through a sorter first, which drops an equal pair.
            ("SELECT id FROM mk WHERE g = {} OR g = {}", &["1", "2"]),
            // Non-INTEGER affinity keys (TEXT, TEXT NOCASE, NUMERIC, REAL, BLOB,
            // mixed INTEGER+NUMERIC composite).
            ("SELECT count(*) FROM sk WHERE t = {}", &["13"]),
            (
                "SELECT count(*), min(c), max(c), sum(c) FROM sk WHERE c = {}",
                &["13"],
            ),
            (
                "SELECT total(r), avg(r), count(t), max(id) FROM sk WHERE n = {}",
                &["13"],
            ),
            ("SELECT count(*) FROM sk WHERE r = {}", &["13"]),
            ("SELECT count(*) FROM sk WHERE b = {}", &["13"]),
            (
                "SELECT count(*), sum(val) FROM mk WHERE g = {} AND n = {}",
                &["1", "13"],
            ),
            // Bare column beside aggregate (in either order) and leftover keys.
            (
                "SELECT count(*), sum(val) FROM mk WHERE g = {} AND u = {}",
                &["1", "3"],
            ),
            (
                "SELECT id, h, val, count(*) FROM mk WHERE g = {} AND n = {}",
                &["1", "3"],
            ),
            (
                "SELECT g, count(*) FROM mk WHERE g = {} AND h = {}",
                &["1", "2"],
            ),
            (
                "SELECT count(*), g FROM mk WHERE g = {} AND h = {}",
                &["1", "2"],
            ),
            (
                "SELECT max(h), min(h) FROM mk WHERE g = {} AND id = {}",
                &["1", "2"],
            ),
            (
                "SELECT count(*) FROM mk WHERE g = {} AND g = {}",
                &["1", "1"],
            ),
        ];
        set_hot_path_profile_enabled(true);
        for (admit, shapes) in [(true, &admitted[..]), (false, &compared[..])] {
            for (template, keys) in shapes {
                let (literal, bound, params) = literal_and_bound(template, keys);
                let literal_path = access_path(&recognized, &literal, &[]).await;
                let bound_path = access_path(&recognized, &bound, &params).await;
                assert!(
                    literal_path.iter().any(|step| step.starts_with("OpenRead")),
                    "the access path reads the program: {literal_path:?}"
                );
                let table = template
                    .split(" FROM ")
                    .nth(1)
                    .and_then(|rest| rest.split_whitespace().next())
                    .expect("FROM names the table");
                let statements: Vec<String> = (1000..1008)
                    .map(|n: i64| fill(template, keys.iter().map(|_| n.to_string())))
                    .collect();
                let parses =
                    distinct_statement_parses(&recognized, &text, &stock, table, &statements).await;
                if admit || parses < 8 {
                    assert_eq!(
                        literal_path, bound_path,
                        "the bound form of an admitted shape must take its literal plan: {template}"
                    );
                }
                if admit {
                    assert!(
                        parses <= 2,
                        "admitted, so 8 statements parse at most twice, got {parses}: {template}"
                    );
                } else if literal_path == bound_path {
                    assert!(
                        parses <= 4,
                        "one program, so 8 statements parse a handful of times, got {parses}: {template}"
                    );
                } else {
                    assert!(
                        parses >= 8,
                        "kept as text, so each statement parses, got {parses}: {template}"
                    );
                }
            }
        }
        set_hot_path_profile_enabled(false);
        // Negative control: prove `access_path` catches real literal-vs-bound
        // plan drift (one `SeekGE` per literal, one in a loop when bound), so
        // the shape above that stayed text was measured and not skipped.
        let (template, keys) = compared[0];
        let (literal, bound, params) = literal_and_bound(template, keys);
        assert_ne!(
            access_path(&recognized, &literal, &[]).await,
            access_path(&recognized, &bound, &params).await,
            "the EXPLAIN comparison sees the plan a literal steers: {template}"
        );
    });
}

/// `template` with its `{}` slots filled by `keys` as literals, and by `?1`,
/// `?2`, ... with `keys` as the integers to bind.
fn literal_and_bound(template: &str, keys: &[&str]) -> (String, String, Vec<SqliteValue>) {
    let literal = fill(template, keys.iter().map(|key| (*key).to_owned()));
    let bound = fill(
        template,
        (1..=keys.len()).map(|position| format!("?{position}")),
    );
    let params = keys
        .iter()
        .map(|key| SqliteValue::Integer(key.parse().expect("integer key")))
        .collect();
    (literal, bound, params)
}

/// `template` with each `{}` replaced by the next of `keys`.
fn fill(template: &str, keys: impl IntoIterator<Item = String>) -> String {
    let mut out = String::new();
    let mut rest = template;
    for key in keys {
        let (head, tail) = rest.split_once("{}").expect("a slot for every key");
        out.push_str(head);
        out.push_str(&key);
        rest = tail;
    }
    assert!(!rest.contains("{}"), "a key for every slot: {template}");
    out.push_str(rest);
    out
}

/// The access path of `sql`'s program (bd-dyt2n / bd-w4pr1.13.18): in program
/// order, each opcode that opens, positions or reads a cursor or steps an
/// aggregate, with the operand naming what it touches (the cursor and its
/// b-tree, the column, the aggregate function). Registers, jump targets, how
/// a key reaches its register (`Integer` for a literal, `Variable` for a
/// bound key) and the guard a bound key's type passes are left out, so the
/// literal and bound forms of one plan compare equal and two plans do not.
async fn access_path(conn: &Connection, sql: &str, params: &[SqliteValue]) -> Vec<String> {
    let explain = format!("EXPLAIN {sql}");
    let program = conn
        .query_with_params(&explain, params)
        .await
        .unwrap_or_else(|error| panic!("{explain}: {error}"));
    program
        .iter()
        .filter_map(|row| {
            let values = row.values();
            let opcode = values.get(1)?.as_text()?;
            let operand = |position: usize| values.get(position).map(text_of).unwrap_or_default();
            let step = match opcode {
                "OpenRead" | "OpenWrite" | "Column" => {
                    format!("{opcode} {} {}", operand(2), operand(3))
                }
                "AggStep" | "AggFinal" => format!("{opcode} {}", operand(5)),
                "ResultRow" => opcode.to_owned(),
                "Rewind" | "Last" | "Next" | "Prev" | "NotExists" | "Rowid" => {
                    format!("{opcode} {}", operand(2))
                }
                _ if opcode.starts_with("Seek") || opcode.starts_with("Idx") => {
                    format!("{opcode} {}", operand(2))
                }
                _ => return None,
            };
            Some(step)
        })
        .collect()
}

/// The three arms a statement of any shape runs on (bd-w4pr1.38.64).
struct Arms {
    /// Runs the statements as they are written, and so bound once their shape
    /// is known.
    bound: Connection,
    /// Runs them with a comment of their own ([`own_text`]), so always as text.
    text: Connection,
    stock: rusqlite::Connection,
}

/// `sql` with a comment after its verb that no other statement carries.
fn own_text(sql: &str) -> String {
    static WRITTEN: AtomicU64 = AtomicU64::new(0);
    let number = WRITTEN.fetch_add(1, Ordering::Relaxed);
    let verb = if sql.starts_with("/*") {
        sql.find("*/ ").expect("a closed comment") + 3
    } else {
        0
    };
    let after_verb = verb + sql[verb..].find(' ').expect("more than a verb");
    let (head, rest) = sql.split_at(after_verb);
    format!("{head} /* text {number} */{rest}")
}

impl Arms {
    async fn open(bound: &str, text: &str, setup: &[String]) -> Self {
        let arms = Self {
            bound: open(bound).await,
            text: open(text).await,
            stock: rusqlite::Connection::open_in_memory().expect("stock open"),
        };
        for sql in setup {
            arms.change(sql).await;
        }
        arms
    }

    /// Run a setup or schema statement everywhere.
    async fn change(&self, sql: &str) {
        for conn in [&self.bound, &self.text] {
            conn.execute(sql)
                .await
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
        }
        self.stock.execute(sql, []).expect("stock setup");
    }

    /// Compare what each arm made of `sql`, and the counters it left.
    async fn answers_alike(
        &self,
        sql: &str,
        ours: &Result<Vec<String>, String>,
        as_text: &Result<Vec<String>, String>,
        stock: &Result<Vec<String>, String>,
    ) {
        assert_eq!(ours, as_text, "bound vs text: {sql}");
        match (ours, stock) {
            // rusqlite adds the statement and the place in it to the message.
            (Err(ours), Err(stock)) => {
                assert!(
                    stock.starts_with(ours),
                    "{sql}: ours {ours:?}, stock {stock:?}"
                );
            }
            _ => assert_eq!(ours, stock, "bound vs stock: {sql}"),
        }
        let counters = "SELECT changes(), total_changes(), last_insert_rowid()";
        let left = run(&self.bound, counters).await;
        assert_eq!(
            left,
            run(&self.text, counters).await,
            "bound vs text after: {sql}"
        );
        if ours.is_ok() {
            assert_eq!(
                left,
                run_stock(&self.stock, counters),
                "bound vs stock after: {sql}"
            );
        }
    }

    /// Run `sql` by `query` everywhere and compare.
    async fn query(&self, sql: &str) {
        let ours = run(&self.bound, sql).await;
        let as_text = run(&self.text, &own_text(sql)).await;
        let stock = run_stock(&self.stock, sql);
        self.answers_alike(sql, &ours, &as_text, &stock).await;
    }

    /// Run `sql` by `execute` everywhere and compare the counts it returns.
    async fn execute(&self, sql: &str) {
        let count_of = |result: fsqlite_error::Result<usize>| match result {
            Ok(count) => Ok(vec![count.to_string()]),
            Err(error) => Err(error.to_string()),
        };
        let ours = count_of(self.bound.execute(sql).await);
        let as_text = count_of(self.text.execute(&own_text(sql)).await);
        let stock = match self.stock.execute(sql, []) {
            Ok(count) => Ok(vec![count.to_string()]),
            Err(error) => Err(error.to_string()),
        };
        self.answers_alike(sql, &ours, &as_text, &stock).await;
    }

    /// The parse-cache misses of `statements` on the bound arm. Their answers
    /// are compared with the other two afterwards.
    async fn parses(&self, statements: &[String]) -> u64 {
        reset_hot_path_profile();
        let mut answers = Vec::with_capacity(statements.len());
        for sql in statements {
            answers.push(run(&self.bound, sql).await);
        }
        let misses = hot_path_profile_snapshot().parser.parse_cache_misses;
        for (sql, ours) in statements.iter().zip(&answers) {
            let as_text = run(&self.text, &own_text(sql)).await;
            assert_eq!(ours, &as_text, "bound vs text: {sql}");
            assert_eq!(ours, &run_stock(&self.stock, sql), "bound vs stock: {sql}");
        }
        misses
    }

    async fn contents_alike(&self) {
        for table in ["t", "u", "w", "log"] {
            self.query(&format!("SELECT * FROM {table} ORDER BY 1, 2, 3, 4"))
                .await;
        }
    }
}

/// Tables with every kind of key and of column, and with rules of their own.
fn any_shape_setup() -> Vec<String> {
    let mut setup: Vec<String> = [
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, d, e TEXT COLLATE NOCASE)",
        "CREATE INDEX t_a ON t(a)",
        "CREATE INDEX t_ba ON t(b, a DESC)",
        "CREATE INDEX t_e ON t(e)",
        "CREATE INDEX t_x ON t(a % 10)",
        "CREATE TABLE u(id INTEGER PRIMARY KEY, t_id INTEGER, kind TEXT NOT NULL, n INTEGER CHECK (n < 900))",
        "CREATE INDEX u_t ON u(t_id)",
        "CREATE UNIQUE INDEX u_kn ON u(kind, n)",
        "CREATE TABLE w(k TEXT PRIMARY KEY, v, x, y) WITHOUT ROWID",
        "CREATE TABLE log(what, id, was, is_now)",
        "CREATE TRIGGER t_au AFTER UPDATE OF a ON t BEGIN \
            INSERT INTO log VALUES ('t', new.id, old.a, new.a); END",
        // A literal can prove the WHERE of a partial index.
        "CREATE TABLE part(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)",
        "CREATE INDEX part_b ON part(b) WHERE a > 5",
        "INSERT INTO part VALUES (1, 6, 1), (2, 5, 1), (3, 7, 2)",
    ]
    .map(str::to_owned)
    .into();
    for id in 1..=60 {
        let d = match id % 3 {
            0 => id.to_string(),
            1 => format!("'k{id}'"),
            _ => "NULL".to_owned(),
        };
        let e = if id % 2 == 0 { 'k' } else { 'K' };
        setup.push(format!(
            "INSERT INTO t VALUES ({id}, {}, 'k{}', {}.25, {d}, '{e}{}')",
            id * 7 % 23,
            id % 13,
            id / 4,
            id % 9
        ));
    }
    for id in 1..=120 {
        setup.push(format!(
            "INSERT INTO u VALUES ({id}, {}, 'c{}', {id})",
            id % 60 + 1,
            id % 5
        ));
    }
    for id in 1..=30 {
        setup.push(format!("INSERT INTO w VALUES ('a{id}', {id}, NULL, 'y')"));
    }
    setup
}

/// `template` with each marker replaced by a literal that changes with `run`:
/// `{i}` a number, `{s}` a string, `{v}` anything, `{o}` an OFFSET, `{r}` the
/// number of the run.
fn instance(template: &str, run: usize) -> String {
    const LARGEST: &str = "9223372036854775807";
    const NUMBERS: [&str; 10] = ["5", "3", "-1", "0", "12", "40", "7", "1000", LARGEST, "2.5"];
    const STRINGS: [&str; 10] = [
        "'k5'", "'a12'", "'K7'", "'k11'", "''", "'zz'", "'it''s'", "'k1'", "'c3'", "'5'",
    ];
    const ANYTHING: [&str; 13] = [
        "5", "'k5'", "2.5", "'5'", "-3", "''", "'K7'", "+ 7", "-0.0", "'it''s'", "1e1", "x'6b35'",
        "NULL",
    ];
    const OFFSETS: [&str; 5] = ["0", "2", "7", "100", "-1"];
    let mut sql = String::new();
    let mut rest = template;
    let mut slot = 0;
    while let Some((head, tail)) = rest.split_once('{') {
        let (marker, tail) = tail.split_once('}').expect("a closed marker");
        let literals: &[&str] = match marker {
            "i" => &NUMBERS,
            "s" => &STRINGS,
            "v" => &ANYTHING,
            "o" => &OFFSETS,
            "r" => &[],
            other => panic!("no such marker: {other}"),
        };
        sql.push_str(head);
        if literals.is_empty() {
            sql.push_str(&run.to_string());
        } else {
            sql.push_str(literals[(run * 7 + slot * 3) % literals.len()]);
        }
        slot += 1;
        rest = tail;
    }
    sql.push_str(rest);
    sql
}

/// bd-w4pr1.38.64: a statement of any shape runs as text at first. When its
/// shape comes back, its two programs are compared, and from then on it runs
/// with its literals bound if they agree. Rows, counts, counters, errors and
/// the final contents must not tell.
#[test]
fn statements_of_any_shape_answer_alike_bound_as_text_and_on_stock() {
    // The first ones of a shape run as text and one is compared, so these are
    // enough for every literal of the lists to be bound.
    const RUNS: usize = 16;
    const QUERIES: [&str; 27] = [
        "SELECT id, a FROM t WHERE a BETWEEN {i} AND {i} ORDER BY id",
        "SELECT id FROM t WHERE a = {i} AND b = {s}",
        "SELECT id, b FROM t WHERE b = {s} AND a < {i}",
        "SELECT id FROM t WHERE a = {i} OR b = {s} ORDER BY id",
        // One program for two literals, another for two parameters.
        "SELECT id FROM t WHERE a = {i} OR a = {i} ORDER BY id",
        "SELECT id FROM t WHERE a % 10 = {i} ORDER BY id",
        "SELECT id, a FROM t WHERE a > {i} ORDER BY b, id LIMIT 5 OFFSET {o}",
        "SELECT count(*), min(a), max(b) FROM t WHERE c >= {i}",
        "SELECT b, count(*), sum(a) FROM t WHERE a <> {i} GROUP BY b HAVING count(*) > 1 ORDER BY b",
        "SELECT DISTINCT b FROM t WHERE a > {i} ORDER BY b",
        "SELECT t.id, u.n FROM t JOIN u ON u.t_id = t.id WHERE t.a = {i} ORDER BY u.n",
        "SELECT t.id, u.n FROM t JOIN u ON u.t_id = t.id AND u.kind = {s} WHERE t.id > {i} ORDER BY u.n",
        "SELECT t.id, u.n FROM t LEFT JOIN u ON u.t_id = t.id AND u.n > {i} WHERE t.id < {i} ORDER BY t.id, u.n",
        "SELECT id FROM t WHERE CASE WHEN a > {i} THEN b = {s} ELSE c < {i} END ORDER BY id",
        "SELECT id FROM t WHERE e LIKE 'k%' AND a = {i} ORDER BY id",
        "SELECT id FROM t WHERE a IN (1, 2, 3) AND c > {i} ORDER BY id",
        "SELECT id FROM t WHERE length(b) = {i} OR d = {v} ORDER BY id",
        "SELECT id FROM t WHERE b || 'x' = {s} || 'x' ORDER BY id",
        "SELECT id FROM t WHERE d = {v} COLLATE NOCASE ORDER BY id",
        "SELECT id, a = 5, 'lit' FROM t WHERE id = {i} AND a <> {i}",
        "SELECT k, v FROM w WHERE k > {s} ORDER BY k",
        "SELECT v FROM w WHERE k = {s}",
        "SELECT id FROM t WHERE NOT a = {i} AND id < {i} ORDER BY id",
        "SELECT id FROM t WHERE a = {i} = {i} ORDER BY id",
        "SELECT id FROM t WHERE {i} < a AND a < {i} ORDER BY id",
        "SELECT id FROM part WHERE a > {i} AND b = {i} ORDER BY id",
        "SELECT nope FROM t WHERE a = {i}",
    ];
    const CHANGES: [&str; 20] = [
        "INSERT INTO t(a, b, c, d, e) VALUES ({i}, {s}, {i}, {v}, {s})",
        "INSERT INTO t(a, b, d) VALUES ({r}, 'many', {v}), ({i}, 'many', {s}), ({r}, {s}, NULL)",
        "INSERT OR REPLACE INTO t(id, a, b) VALUES ({r}, {i}, {s})",
        "REPLACE INTO w VALUES ({s}, {v}, {i}, 'z')",
        "INSERT OR IGNORE INTO w(k, v) VALUES ({s}, {i})",
        "INSERT INTO w(k, v) VALUES ({s}, {i}) ON CONFLICT(k) DO UPDATE SET v = {r}, x = excluded.v WHERE y <> {s}",
        "INSERT INTO w(k, v, x) VALUES ('up', 1, 1) ON CONFLICT(k) DO UPDATE SET x = x + {r}, v = {v}",
        "UPDATE t SET b = {s} WHERE a = {i}",
        "UPDATE t SET a = a + {r}, c = c - 0.5 WHERE b = {s}",
        "UPDATE t SET d = {v}, e = {s} WHERE a BETWEEN {i} AND {i}",
        "UPDATE t SET a = {r} WHERE id > {i} AND b < {s}",
        "UPDATE w SET v = {v}, y = 'set' WHERE k = {s}",
        "DELETE FROM w WHERE k = {s} AND v <> {i}",
        "DELETE FROM u WHERE t_id < {i} AND kind = 'c3'",
        "DELETE FROM t WHERE b = {s} OR a = {i}",
        // Refused: a NULL, a CHECK, and the UNIQUE key of a row before.
        "INSERT INTO u VALUES (5{r}, 1, NULL, {i})",
        "INSERT INTO u VALUES (6{r}, 1, 'check', {i})",
        "INSERT INTO u VALUES (7{r}, {r}, {s}, 1)",
        "UPDATE u SET n = {i} WHERE t_id = {r}",
        "UPDATE t SET nope = {i} WHERE b = {s}",
    ];
    const RETURNING: [&str; 3] = [
        "INSERT INTO t(a, b) VALUES ({i}, {s}) RETURNING id, a = 5, b",
        "UPDATE t SET d = {v} WHERE a = {i} RETURNING id, d, 'x'",
        "DELETE FROM u WHERE n = {r} AND kind <> {s} RETURNING id, kind",
    ];

    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let on_file = ["bound.db", "text.db"].map(|name| {
            let path = dir.path().join(name);
            path.to_str().expect("utf-8 path").to_owned()
        });
        let in_memory = [":memory:", ":memory:"].map(str::to_owned);
        for [bound, text] in [on_file, in_memory] {
            let arms = Arms::open(&bound, &text, &any_shape_setup()).await;
            for column in ["id", "a", "b", "c", "d", "e"] {
                for operator in ["=", "==", "<>", "!=", "<", "<=", ">", ">="] {
                    let shape =
                        format!("SELECT id FROM t WHERE {column} {operator} {{v}} ORDER BY id");
                    for run in 0..RUNS {
                        arms.query(&instance(&shape, run)).await;
                    }
                }
            }
            for shape in QUERIES {
                for run in 0..RUNS {
                    arms.query(&instance(shape, run)).await;
                }
            }
            // Inside a transaction that is rolled back, then for good, with the
            // two entry points in turn. The automatic rowids come before the
            // deletes of CHANGES: in one transaction ours do not reuse the
            // highest rowid it inserted and deleted itself, bound or not
            // (bd-sv433).
            for last in ["ROLLBACK", "COMMIT"] {
                arms.change("BEGIN").await;
                for shape in RETURNING {
                    for run in 0..RUNS {
                        arms.query(&instance(shape, run)).await;
                    }
                }
                for shape in CHANGES {
                    for run in 0..RUNS {
                        let sql = instance(shape, run);
                        if run % 2 == 0 {
                            arms.query(&sql).await;
                        } else {
                            arms.execute(&sql).await;
                        }
                    }
                }
                arms.contents_alike().await;
                arms.change(last).await;
                arms.contents_alike().await;
            }
            for shape in CHANGES {
                for run in RUNS..RUNS + 8 {
                    arms.execute(&instance(shape, run)).await;
                }
            }
            arms.contents_alike().await;
        }
    });
}

/// bd-w4pr1.38.64: which shapes come to share one program, and what takes that
/// away from them again.
#[test]
fn a_shape_shares_its_program_only_while_no_literal_steers_it() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let [bound, text] = ["bound.db", "text.db"].map(|name| {
            let path = dir.path().join(name);
            path.to_str().expect("utf-8 path").to_owned()
        });
        let arms = Arms::open(&bound, &text, &any_shape_setup()).await;
        let sixty = |shape: &str, first: usize| -> Vec<String> {
            (first..first + 60)
                .map(|run| instance(shape, run))
                .collect()
        };
        set_hot_path_profile_enabled(true);
        for shape in [
            "SELECT id, a FROM t WHERE a > {r} ORDER BY b, id LIMIT 5",
            "SELECT t.id, u.n FROM t JOIN u ON u.t_id = t.id WHERE t.a = {r} ORDER BY u.n",
            "SELECT b, count(*) FROM t WHERE c <> {r} GROUP BY b ORDER BY b",
            "UPDATE t SET d = 'm{r}' WHERE b = 'k{r}'",
            "DELETE FROM u WHERE t_id = {r} AND kind = 'none'",
            "INSERT INTO w(k, v) VALUES ('n{r}', {r}) ON CONFLICT(k) DO UPDATE SET v = v + {r}",
            "INSERT OR REPLACE INTO u VALUES (10{r}, {r}, 'r{r}', {r})",
            // Comments around a statement do not make a shape of their own.
            "SELECT v FROM w WHERE k = 'b{r}' /* call {r} */",
        ] {
            // A join takes 0 and 1 for the values of a flag: with one of them it
            // is a shape of its own, which runs twice here, as text.
            let most = if shape.contains(" JOIN ") { 4 + 2 } else { 4 };
            let parses = arms.parses(&sixty(shape, 0)).await;
            assert!(parses <= most, "{parses} parses for 60 like {shape}");
        }
        for shape in [
            // The two programs differ: literal rowids are sought one after the
            // other, bound ones through an automatic index that drops repeats.
            "SELECT id, c FROM t WHERE id = {r} OR id = 1{r}",
            // The literal stays in the text, so each is a shape of its own.
            "SELECT id FROM t WHERE b LIKE 'k{r}%' ORDER BY id",
            "SELECT id FROM t WHERE a IN ({r}, 1{r}) ORDER BY id",
            "SELECT id FROM t ORDER BY id LIMIT {r}",
            "SELECT {r}, id FROM t WHERE id = 1 AND b = 'k1'",
            // Not taken apart, or a table that does not admit it.
            "SELECT id FROM t WHERE a IN (SELECT n FROM u WHERE t_id = {r}) ORDER BY id",
            "SELECT id FROM part WHERE a > 5 AND b = {r}",
            "SELECT type FROM sqlite_master WHERE name = 't{r}'",
        ] {
            let parses = arms.parses(&sixty(shape, 0)).await;
            assert!(parses >= 60, "{parses} parses for 60 like {shape}");
        }

        // A verdict holds for one schema: a partial index added to the table
        // takes it back, and dropping the index lets the shape earn it again.
        let shape = "SELECT id FROM t WHERE c < {r} AND b <> 'q{r}' ORDER BY id";
        let shared = arms.parses(&sixty(shape, 0)).await;
        arms.change("CREATE INDEX t_part ON t(c) WHERE a > 3").await;
        let steered = arms.parses(&sixty(shape, 100)).await;
        arms.change("DROP INDEX t_part").await;
        let shared_again = arms.parses(&sixty(shape, 200)).await;
        assert!(
            shared <= 4 && steered >= 60 && shared_again <= 4,
            "a partial index takes the verdict back and its end returns it: \
             {shared}, {steered}, {shared_again} parses"
        );
        set_hot_path_profile_enabled(false);

        // A table made anew, by this connection and by another one: the values
        // are stored and compared by the affinities it has now.
        let shape = "INSERT INTO log(what, id) VALUES ({v}, {v}), ({s}, {i})";
        for (by_peer, columns) in [
            (false, "what TEXT, id INTEGER"),
            (true, "what REAL, id BLOB"),
            (false, "what, id TEXT"),
        ] {
            for sql in [
                "DROP TABLE log".to_owned(),
                format!("CREATE TABLE log({columns}, was, is_now)"),
            ] {
                if by_peer {
                    let peer = Connection::open(&bound).await.expect("peer open");
                    peer.execute(&sql).await.expect("peer ddl");
                    peer.close().await.expect("peer close");
                    arms.text.execute(&sql).await.expect("ddl");
                    arms.stock.execute(&sql, []).expect("stock ddl");
                } else {
                    arms.change(&sql).await;
                }
            }
            for run in 0..13 {
                arms.execute(&instance(shape, run)).await;
            }
            arms.query("SELECT typeof(what), what, typeof(id), id FROM log ORDER BY rowid")
                .await;
        }

        // A column that another connection renames is gone for a shape that is
        // known.
        let shape = "/* {r} */ SELECT k, v FROM w WHERE k = 'a{r}'";
        for run in 0..6 {
            arms.query(&instance(shape, run)).await;
        }
        let rename = "ALTER TABLE w RENAME COLUMN v TO renamed";
        let peer = Connection::open(&bound).await.expect("peer open");
        peer.execute(rename).await.expect("peer ddl");
        peer.close().await.expect("peer close");
        arms.text.execute(rename).await.expect("ddl");
        arms.stock.execute(rename, []).expect("stock ddl");
        for run in 6..10 {
            arms.query(&instance(shape, run)).await;
        }

        // A trace callback sees every text as it was written.
        let shape = "SELECT id FROM t WHERE b = {s} AND a < {r}";
        for run in 0..6 {
            arms.query(&instance(shape, run)).await;
        }
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        arms.bound.trace_v2(
            TraceMask::STMT,
            Some(Arc::new(move |event| {
                if let TraceEvent::Statement { sql } = event {
                    record.lock().expect("trace record").push(sql);
                }
            })),
        );
        let written: Vec<String> = (6..10).map(|run| instance(shape, run)).collect();
        for sql in &written {
            run(&arms.bound, sql).await.expect("traced");
        }
        arms.bound.trace_v2(TraceMask::STMT, None);
        assert_eq!(*seen.lock().expect("trace record"), written);
    });
}

/// bd-w4pr1.13.35: stock-SQLite differential and negative-control keeper for
/// routing single-row literal `INSERT`s through the cached
/// `PreparedDirectSimpleInsert` lane in both `Connection::query()` and
/// `Connection::execute()`, across explicit transactions, autocommit,
/// SmallText inline/heap/escaped string scans, mid-connection DDL/triggers,
/// `query_only`, `SAVEPOINT`/`ROLLBACK`, `AUTOINCREMENT` (>4 tables too), and
/// multi-connection shared rowid-allocator visibility.
#[test]
fn bd_w4pr1_13_35_literal_direct_insert_parity_and_negative_controls() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path_of = |name: &str| {
            dir.path()
                .join(name)
                .to_str()
                .expect("utf-8 path")
                .to_owned()
        };
        let f_path = path_of("direct_lit.db");
        let s_path = path_of("stock_lit.db");
        let conn = open(&f_path).await;
        let stock = rusqlite::Connection::open(&s_path).expect("stock open");
        stock
            .execute_batch("PRAGMA journal_mode=WAL;")
            .expect("stock wal");

        let ddl = "CREATE TABLE e(id INTEGER PRIMARY KEY, w INTEGER, s TEXT);";
        conn.execute(ddl).await.expect("ddl");
        stock.execute_batch(ddl).expect("stock ddl");

        // 1. Explicit-txn & autocommit literal INSERTs via BOTH query() and
        // execute(): short (<=23B SmallText inline), long (>23B heap), empty
        // '', escaped 'o''brien' / '''', negative ints, floats, NULL, explicit
        // PK, and implicit PK.
        let batch_stmts: &[(&str, bool)] = &[
            ("BEGIN;", false),
            ("INSERT INTO e(w, s) VALUES (1, 'short');", true),
            ("INSERT INTO e(w, s) VALUES (-2, 'o''brien');", false),
            ("INSERT INTO e(w, s) VALUES (3, '''');", true),
            ("INSERT INTO e(w, s) VALUES (4, '');", false),
            (
                "INSERT INTO e(w, s) VALUES (5, 'this-string-exceeds-23-bytes-smalltext-inline-cap');",
                true,
            ),
            (
                "INSERT INTO e(w, s) VALUES (6, 'escaped ''long'' string exceeding twenty-three bytes!');",
                false,
            ),
            ("INSERT INTO e(w, s) VALUES (7, NULL);", true),
            ("INSERT INTO e(id, w, s) VALUES (50, 50, 'explicit-50');", false),
            ("INSERT INTO e(w, s) VALUES (51, 'after-50');", true),
            ("COMMIT;", false),
            // Autocommit via both query() and execute()
            ("INSERT INTO e(w, s) VALUES (52, 'auto-q');", true),
            ("INSERT INTO e(w, s) VALUES (53, 'auto-e-''escaped''');", false),
            ("INSERT INTO e(id, w, s) VALUES (60, 60, 'auto-id-60');", true),
            // Duplicate PK in autocommit must fail without mutating table
            ("INSERT INTO e(id, w, s) VALUES (60, 999, 'dup-fail');", false),
            // SAVEPOINT + ROLLBACK TO + RELEASE
            ("BEGIN;", false),
            ("INSERT INTO e(w, s) VALUES (61, 'kept-in-txn');", true),
            ("SAVEPOINT sp1;", false),
            ("INSERT INTO e(w, s) VALUES (62, 'rolled-back-sp');", false),
            ("ROLLBACK TO sp1;", false),
            ("RELEASE sp1;", false),
            ("COMMIT;", false),
            // Full transaction ROLLBACK
            ("BEGIN;", false),
            ("INSERT INTO e(w, s) VALUES (63, 'rolled-back-txn');", true),
            ("ROLLBACK;", false),
        ];

        for &(sql, use_query) in batch_stmts {
            let f_res = if use_query {
                conn.query(sql)
                    .await
                    .map(|_| 0usize)
                    .map_err(|e| e.to_string())
            } else {
                conn.execute(sql).await.map_err(|e| e.to_string())
            };
            let s_res = run_stock(&stock, sql);
            assert_eq!(
                f_res.is_ok(),
                s_res.is_ok(),
                "parity mismatch on `{sql}`: fsqlite={f_res:?} stock={s_res:?}"
            );
            if f_res.is_ok() && sql.starts_with("INSERT") {
                assert_eq!(
                    run(&conn, "SELECT changes(), last_insert_rowid(), total_changes()").await,
                    run_stock(
                        &stock,
                        "SELECT changes(), last_insert_rowid(), total_changes()"
                    ),
                    "change/rowid counters diverged after `{sql}`"
                );
            }
        }
        assert_eq!(
            run(&conn, "SELECT id, typeof(w), w, typeof(s), s FROM e ORDER BY id").await,
            run_stock(
                &stock,
                "SELECT id, typeof(w), w, typeof(s), s FROM e ORDER BY id"
            ),
            "table contents diverged after explicit-txn/autocommit/savepoint/rollback literal inserts"
        );

        // 2. Negative control: PRAGMA query_only = ON must reject cached literal
        // direct INSERTs in both query() and execute().
        conn.execute("PRAGMA query_only = ON;").await.expect("qo on");
        stock
            .execute_batch("PRAGMA query_only = ON;")
            .expect("stock qo on");
        for sql in [
            "INSERT INTO e(w, s) VALUES (70, 'blocked-q');",
            "INSERT INTO e(w, s) VALUES (71, 'blocked-e');",
        ] {
            assert!(
                conn.query(sql).await.is_err(),
                "query_only must reject literal query INSERT: {sql}"
            );
            assert!(
                conn.execute(sql).await.is_err(),
                "query_only must reject literal execute INSERT: {sql}"
            );
            assert!(run_stock(&stock, sql).is_err());
        }
        conn.execute("PRAGMA query_only = OFF;")
            .await
            .expect("qo off");
        stock
            .execute_batch("PRAGMA query_only = OFF;")
            .expect("stock qo off");

        // 3. Negative control: mid-connection CREATE UNIQUE INDEX invalidates
        // cached direct-insert plan so duplicate keys are caught & indexed.
        conn.execute("CREATE UNIQUE INDEX idx_e_w ON e(w);")
            .await
            .expect("create unique index");
        stock
            .execute_batch("CREATE UNIQUE INDEX idx_e_w ON e(w);")
            .expect("stock create unique index");
        for sql in [
            "INSERT INTO e(w, s) VALUES (100, 'indexed-ok');",
            "INSERT INTO e(w, s) VALUES (100, 'indexed-dup');",
        ] {
            let f_ok = conn.execute(sql).await.is_ok();
            let s_ok = run_stock(&stock, sql).is_ok();
            assert_eq!(f_ok, s_ok, "post-CREATE-INDEX parity mismatch on `{sql}`");
        }
        assert_eq!(
            run(&conn, "SELECT id, w, s FROM e WHERE w = 100").await,
            run_stock(&stock, "SELECT id, w, s FROM e WHERE w = 100"),
            "post-CREATE-INDEX lookup diverged from stock"
        );

        // 4. Negative control: mid-connection CREATE TRIGGER on a plain table
        // whose literal INSERT was already warmed on the direct lane MUST fire!
        let tr_setup =
            "CREATE TABLE tlog(v TEXT); CREATE TABLE tplain(id INTEGER PRIMARY KEY, v TEXT);";
        conn.execute_batch(tr_setup).await.expect("tr setup");
        stock.execute_batch(tr_setup).expect("stock tr setup");
        // Warm cached direct-insert plan on `tplain` first:
        for sql in [
            "INSERT INTO tplain(v) VALUES ('before-tr-1');",
            "INSERT INTO tplain(v) VALUES ('before-tr-2');",
        ] {
            conn.query(sql).await.expect("warm query");
            run_stock(&stock, sql).expect("stock warm");
        }
        let tr_ddl = "CREATE TRIGGER tplain_ai AFTER INSERT ON tplain BEGIN INSERT INTO tlog(v) VALUES (new.v); END;";
        conn.execute(tr_ddl).await.expect("create trigger");
        stock.execute_batch(tr_ddl).expect("stock create trigger");
        conn.execute("BEGIN;").await.expect("begin tr");
        stock.execute_batch("BEGIN;").expect("stock begin tr");
        for (sql, use_query) in [
            ("INSERT INTO tplain(v) VALUES ('after-tr-q');", true),
            ("INSERT INTO tplain(v) VALUES ('after-tr-e');", false),
        ] {
            if use_query {
                conn.query(sql).await.expect("after trigger query");
            } else {
                conn.execute(sql).await.expect("after trigger execute");
            }
            run_stock(&stock, sql).expect("stock after trigger");
        }
        conn.execute("COMMIT;").await.expect("commit tr");
        stock.execute_batch("COMMIT;").expect("stock commit tr");
        assert_eq!(
            run(&conn, "SELECT v FROM tlog ORDER BY rowid").await,
            run_stock(&stock, "SELECT v FROM tlog ORDER BY rowid"),
            "trigger created after direct-insert warm-up must fire for subsequent literal INSERTs"
        );

        // 5. Negative control: >4 AUTOINCREMENT tables (exercises both len<=4
        // linear scan and len>4 HashSet fallback in is_autoincrement_target).
        for idx in 1..=6 {
            let ddl_ai = format!(
                "CREATE TABLE ai_{idx}(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);"
            );
            conn.execute(&ddl_ai).await.expect("ai ddl");
            stock.execute_batch(&ddl_ai).expect("stock ai ddl");
            let ins1 = format!("INSERT INTO ai_{idx}(v) VALUES ('a{idx}');");
            let del1 = format!("DELETE FROM ai_{idx};");
            let ins2 = format!("INSERT INTO ai_{idx}(v) VALUES ('b{idx}');");
            for sql in [&ins1, &del1, &ins2] {
                conn.query(sql).await.expect("ai op");
                run_stock(&stock, sql).expect("stock ai op");
            }
        }
        assert_eq!(
            run(&conn, "SELECT name, seq FROM sqlite_sequence ORDER BY name").await,
            run_stock(&stock, "SELECT name, seq FROM sqlite_sequence ORDER BY name"),
            "sqlite_sequence diverged across 6 AUTOINCREMENT tables"
        );

        // 6. Negative control: multi-connection (`open_connection_count > 1`)
        // explicit-rowid literal INSERT on conn1 must remain visible to conn2's
        // implicit-rowid allocation (guarding ConcurrentRowIdAllocator).
        let mc_path = path_of("multi_conn_lit.db");
        let mc1 = open(&mc_path).await;
        mc1.execute("CREATE TABLE mc(id INTEGER PRIMARY KEY, v TEXT);")
            .await
            .expect("mc ddl");
        // Warm mc1 while solo so its prepared_cache holds the direct template:
        mc1.query("INSERT INTO mc(id, v) VALUES (1, 'solo');")
            .await
            .expect("solo insert");
        let mc2 = open(&mc_path).await;
        // Now 2 connections share the same DB handle (`open_connection_count == 2`):
        mc1.query("INSERT INTO mc(id, v) VALUES (100, 'explicit-100');")
            .await
            .expect("mc1 explicit 100");
        mc2.query("INSERT INTO mc(v) VALUES ('from-mc2');")
            .await
            .expect("mc2 implicit");
        let rows = run(&mc1, "SELECT id, v FROM mc ORDER BY id")
            .await
            .expect("mc dump");
        assert_eq!(
            rows,
            vec![
                "1|solo".to_owned(),
                "100|explicit-100".to_owned(),
                "101|from-mc2".to_owned(),
            ],
            "multi-connection explicit-rowid literal INSERT must advance peer implicit rowid allocation"
        );
    });
}

#[test]
fn bd_ih8ak_deferred_direct_insert_autocommit_catches_peer_ddl() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let f_path = dir.path().join("peer_ddl_fsqlite.db");
        let s_path = dir.path().join("peer_ddl_stock.db");
        let f_str = f_path.to_str().expect("utf8").to_owned();
        let s_str = s_path.to_str().expect("utf8").to_owned();

        let conn_a = open(&f_str).await;
        let conn_b = open(&f_str).await;
        let stock_a = rusqlite::Connection::open(&s_str).expect("stock_a");
        let stock_b = rusqlite::Connection::open(&s_str).expect("stock_b");

        for sql in [
            "PRAGMA journal_mode=WAL;",
            "PRAGMA synchronous=NORMAL;",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);",
            "CREATE TABLE audit(v TEXT);",
        ] {
            conn_a.execute(sql).await.expect("setup fsqlite");
            stock_a.execute_batch(sql).expect("setup stock");
        }
        // Warm cached direct-simple literal INSERT on connection A in autocommit WAL mode.
        for sql in [
            "INSERT INTO t(id, v) VALUES (1, 'warm1');",
            "INSERT INTO t(id, v) VALUES (2, 'warm2');",
        ] {
            conn_a.query(sql).await.expect("warm fsqlite");
            run_stock(&stock_a, sql).expect("warm stock");
        }

        // Peer connection B adds a column with a non-null DEFAULT.
        let alter_sql = "ALTER TABLE t ADD COLUMN extra INT DEFAULT 77;";
        conn_b.execute(alter_sql).await.expect("peer alter fsqlite");
        stock_b.execute_batch(alter_sql).expect("peer alter stock");

        // Connection A runs another cached-shape autocommit literal INSERT and
        // must observe the peer DDL via refresh_concurrent_begin_from_open_txn.
        let ins3 = "INSERT INTO t(id, v) VALUES (3, 'after-alter');";
        conn_a.query(ins3).await.expect("post-alter fsqlite");
        run_stock(&stock_a, ins3).expect("post-alter stock");
        assert_eq!(
            run(&conn_a, "SELECT id, v, extra FROM t ORDER BY id").await,
            run_stock(&stock_a, "SELECT id, v, extra FROM t ORDER BY id"),
            "peer ALTER TABLE ADD COLUMN DEFAULT must be observed by deferred direct-insert autocommit"
        );

        // Peer connection B installs an AFTER INSERT trigger on `t`.
        let trig_sql = "CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO audit(v) VALUES (new.v); END;";
        conn_b
            .execute(trig_sql)
            .await
            .expect("peer trigger fsqlite");
        stock_b
            .execute_batch(trig_sql)
            .expect("peer trigger stock");

        let ins4 = "INSERT INTO t(id, v) VALUES (4, 'after-trigger');";
        conn_a.query(ins4).await.expect("post-trigger fsqlite");
        run_stock(&stock_a, ins4).expect("post-trigger stock");
        assert_eq!(
            run(&conn_a, "SELECT v FROM audit ORDER BY rowid").await,
            run_stock(&stock_a, "SELECT v FROM audit ORDER BY rowid"),
            "peer CREATE TRIGGER must fire on deferred direct-insert autocommit"
        );
    });
}

#[test]
fn bd_ih8ak_l5v7_sync_sole_writer_autocommit_growth_and_peer_visibility() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let f_path = dir.path().join("l5v7_sole_sync_fsqlite.db");
        let s_path = dir.path().join("l5v7_sole_sync_stock.db");
        let f_str = f_path.to_str().expect("utf8").to_owned();
        let s_str = s_path.to_str().expect("utf8").to_owned();

        let conn = open(&f_str).await;
        let stock = rusqlite::Connection::open(&s_str).expect("stock open");

        for sql in [
            "PRAGMA journal_mode=WAL;",
            "PRAGMA synchronous=NORMAL;",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, pad TEXT);",
        ] {
            conn.execute(sql).await.expect("setup fsqlite");
            stock.execute_batch(sql).expect("setup stock");
        }

        // Run 120 autocommit literal INSERTs with 120-byte payloads so we exercise
        // BOTH in-place steady-state sole-writer sync commits AND B-tree leaf splits
        // (DB page growth fallbacks to async group commit) on a real UnixVfs WAL DB.
        for i in 1_i64..=120 {
            let payload = format!("row-{i:04}-{}", "x".repeat(100));
            let sql = format!("INSERT INTO t(id, pad) VALUES ({i}, '{payload}');");
            conn.query(&sql).await.expect("autocommit insert fsqlite");
            run_stock(&stock, &sql).expect("autocommit insert stock");
        }
        #[cfg(debug_assertions)]
        {
            let sync_hits = conn.sync_autocommit_direct_insert_completed_count();
            assert!(
                sync_hits >= 100,
                "expected steady-state sync autocommit direct-insert fast path to complete >= 100/120 rows, got {sync_hits}"
            );
            let ac_hint_hits = conn.sync_autocommit_append_hint_hit_count();
            assert!(
                ac_hint_hits >= 90,
                "expected commit-seq-validated cross-autocommit leaf hint to hit >= 90/120 rows across splits, got {ac_hint_hits}"
            );
            let mru_template_hits = conn.sync_direct_insert_mru_template_hit_count();
            assert!(
                mru_template_hits >= 90,
                "expected zero-rewrite MRU template matcher to hit >= 90/120 rows, got {mru_template_hits}"
            );
        }

        // Exercise explicit transaction commit (sync sole-writer commit inside `commit()`).
        conn.execute("BEGIN;").await.expect("begin fsqlite");
        stock.execute_batch("BEGIN;").expect("begin stock");
        for i in 121_i64..=130 {
            let sql = format!("INSERT INTO t(id, pad) VALUES ({i}, 'txn-{i}');");
            conn.query(&sql).await.expect("txn insert fsqlite");
            run_stock(&stock, &sql).expect("txn insert stock");
        }
        conn.execute("COMMIT;").await.expect("commit fsqlite");
        stock.execute_batch("COMMIT;").expect("commit stock");

        // Open a second connection to confirm full WAL visibility AND force multi-connection
        // fallback when a peer commits externally.
        let peer = open(&f_str).await;
        assert_eq!(
            run(&peer, "SELECT count(*), min(id), max(id) FROM t").await,
            run_stock(&stock, "SELECT count(*), min(id), max(id) FROM t"),
            "fresh peer connection must see every sync-committed autocommit and explicit-txn row"
        );

        peer.query("INSERT INTO t(id, pad) VALUES (131, 'from-peer');")
            .await
            .expect("peer insert");
        run_stock(&stock, "INSERT INTO t(id, pad) VALUES (131, 'from-peer');")
            .expect("stock peer insert");

        conn.query("INSERT INTO t(id, pad) VALUES (132, 'after-peer');")
            .await
            .expect("conn insert after peer");
        run_stock(&stock, "INSERT INTO t(id, pad) VALUES (132, 'after-peer');")
            .expect("stock conn insert after peer");

        assert_eq!(
            run(&conn, "SELECT id, pad FROM t ORDER BY id").await,
            run_stock(&stock, "SELECT id, pad FROM t ORDER BY id"),
            "full table contents must match stock SQLite exactly across sync commits, splits, and peer writes"
        );
    });
}

#[test]
fn bd_ih8ak_l5v8_sync_autocommit_external_lock_contention_fallback() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Ok(db_path) = std::env::var("FSQLITE_L5V8_MP_DB") {
        let worker_id: i64 = std::env::var("FSQLITE_L5V8_MP_WORKER")
            .expect("worker id")
            .parse()
            .expect("u64 worker id");
        asupersync::test_utils::run_test(|| async {
            let conn = open(&db_path).await;
            conn.execute("PRAGMA busy_timeout=15000;")
                .await
                .expect("busy_timeout");
            conn.execute("PRAGMA synchronous=NORMAL;")
                .await
                .expect("sync normal");
            let base = worker_id * 100;
            for i in 1_i64..=100 {
                let sql = format!("INSERT INTO t VALUES({}, {}, {});", base + i, worker_id, i);
                conn.query(&sql).await.expect("multiprocess autocommit insert");
            }
        });
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("l5v8_mp_contention.db");
    let db_str = db_path.to_str().expect("utf8").to_owned();
    asupersync::test_utils::run_test(|| async {
        let init = open(&db_str).await;
        init.execute("PRAGMA journal_mode=WAL;").await.expect("wal");
        init.execute("PRAGMA synchronous=NORMAL;")
            .await
            .expect("sync");
        init.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, w INT, v INT);")
            .await
            .expect("ddl");
    });

    let mut children = Vec::new();
    for w in 0..4_u32 {
        let child = std::process::Command::new(std::env::current_exe().expect("current test binary"))
            .arg("--exact")
            .arg("bd_ih8ak_l5v8_sync_autocommit_external_lock_contention_fallback")
            .env("FSQLITE_L5V8_MP_DB", &db_str)
            .env("FSQLITE_L5V8_MP_WORKER", w.to_string())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn worker");
        children.push((w, child));
    }
    for (w, child) in children {
        let out = child.wait_with_output().expect("wait worker");
        assert!(
            out.status.success(),
            "worker {w} failed with status {:?}\nstdout:\n{}\nstderr:\n{}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    let stock = rusqlite::Connection::open(&db_str).expect("stock verify open");
    assert_eq!(
        run_stock(&stock, "SELECT count(*) FROM t"),
        Ok(vec!["400".to_owned()]),
        "all 4x100 multiprocess autocommit rows must be durable and visible to stock SQLite"
    );
    assert_eq!(
        run_stock(&stock, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_owned()]),
        "stock SQLite integrity_check must pass after multiprocess sync-autocommit contention"
    );
}

#[test]
fn bd_ih8ak_l5v10_sync_explicit_begin_commit_and_peer_visibility() {
    let _guard = HOT_PATH_PROFILE_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("l5v10_explicit_txn.db");
    let db_str = db_path.to_str().expect("utf8").to_owned();
    let stock_path = dir.path().join("l5v10_explicit_txn_stock.db");
    let stock = rusqlite::Connection::open(&stock_path).expect("stock open");
    stock
        .execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT);",
        )
        .expect("stock setup");

    asupersync::test_utils::run_test(|| async {
        let conn = open(&db_str).await;
        conn.execute("PRAGMA journal_mode=WAL;").await.expect("wal");
        conn.execute("PRAGMA synchronous=NORMAL;")
            .await
            .expect("sync");
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT);")
            .await
            .expect("ddl");

        let mut next_id = 1_i64;
        for txn_idx in 0..50_i64 {
            conn.query("BEGIN;").await.expect("begin");
            stock.execute_batch("BEGIN;").expect("stock begin");
            for _ in 0..10 {
                let sql = format!(
                    "INSERT INTO t VALUES({next_id}, {}, 'val_{next_id}_pad_0123456789');",
                    next_id * 3
                );
                conn.query(&sql).await.expect("insert");
                stock.execute(&sql, []).expect("stock insert");
                next_id += 1;
            }
            conn.query("COMMIT;").await.expect("commit");
            stock.execute_batch("COMMIT;").expect("stock commit");

            if txn_idx == 25 {
                // Verify ROLLBACK and read-only explicit COMMIT fall back cleanly.
                conn.query("BEGIN;").await.expect("rb begin");
                conn.query("INSERT INTO t VALUES(999999, 1, 'rolled_back');")
                    .await
                    .expect("rb insert");
                conn.query("ROLLBACK;").await.expect("rollback");

                conn.query("BEGIN;").await.expect("ro begin");
                let cnt = run(&conn, "SELECT count(*) FROM t").await;
                assert_eq!(cnt, run_stock(&stock, "SELECT count(*) FROM t"));
                conn.query("COMMIT;").await.expect("ro commit");
            }
        }

        #[cfg(debug_assertions)]
        {
            let begin_hits = conn.sync_explicit_begin_completed_count();
            let commit_hits = conn.sync_explicit_commit_completed_count();
            assert!(
                begin_hits >= 40,
                "expected >= 40/50 sync explicit BEGIN hits, got {begin_hits}"
            );
            assert!(
                commit_hits >= 40,
                "expected >= 40/50 sync explicit COMMIT hits, got {commit_hits}"
            );
        }

        // Peer visibility & subsequent explicit transaction after peer commit.
        let peer = open(&db_str).await;
        assert_eq!(
            run(&peer, "SELECT count(*), sum(a) FROM t").await,
            run_stock(&stock, "SELECT count(*), sum(a) FROM t"),
            "peer must see all 500 explicitly committed rows"
        );
        peer.query("INSERT INTO t VALUES(10001, 42, 'from_peer');")
            .await
            .expect("peer insert");
        stock
            .execute("INSERT INTO t VALUES(10001, 42, 'from_peer');", [])
            .expect("stock peer insert");

        conn.query("BEGIN;").await.expect("post-peer begin");
        conn.query("INSERT INTO t VALUES(10002, 84, 'after_peer');")
            .await
            .expect("post-peer insert");
        conn.query("COMMIT;").await.expect("post-peer commit");
        stock
            .execute_batch(
                "BEGIN;
                 INSERT INTO t VALUES(10002, 84, 'after_peer');
                 COMMIT;",
            )
            .expect("stock post-peer");

        assert_eq!(
            run(&conn, "SELECT id, a, b FROM t ORDER BY id").await,
            run_stock(&stock, "SELECT id, a, b FROM t ORDER BY id"),
            "explicit sync BEGIN/COMMIT contents must match stock SQLite exactly"
        );
    });

    let verify_stock = rusqlite::Connection::open(&db_str).expect("stock verify open");
    assert_eq!(
        run_stock(&verify_stock, "SELECT count(*), sum(a) FROM t"),
        run_stock(&stock, "SELECT count(*), sum(a) FROM t"),
        "stock SQLite opening fsqlite DB must see identical rows"
    );
    assert_eq!(
        run_stock(&verify_stock, "PRAGMA integrity_check"),
        Ok(vec!["ok".to_owned()]),
        "stock SQLite integrity_check must pass"
    );
}
