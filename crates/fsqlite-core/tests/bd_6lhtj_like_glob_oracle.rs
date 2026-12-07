//! bd-6lhtj: LIKE and GLOB answer as the pinned oracle (bundled SQLite 3.54.1)
//! does, on every evaluation path, and promptly.
//!
//! Stock's `likeFunc` refuses a pattern over 50000 bytes ("LIKE or GLOB
//! pattern too complex") before anything else, even when the string is NULL;
//! then an ESCAPE that is not one character is refused, even when an operand
//! is NULL; only then does a NULL make the answer NULL. Its `patternCompare`
//! reads a GLOB class with a `]` first (after any `^`) as a member that cannot
//! start a range, counts a range's first character as a member (so `[5-0]`
//! holds `5`), and does not let a range's end start another range. An ESCAPE
//! of `%` or `_` turns that wildcard off, and a trailing ESCAPE matches
//! nothing. It never retries a wildcard once a later one has failed at every
//! place, so a pattern of many wildcards answers in polynomial time.
//!
//! Each statement runs on FrankenSQLite as a one-shot query and as a prepared
//! statement queried twice, in memory and in a reopened file, across the
//! function path, a table scan, a join (the interpreter's row evaluator),
//! HAVING and correlated subqueries, and must give stock's answer. Stock's
//! answer is pinned. Ordinary matches and non-matches are the controls.
//!
//! Not covered: a literal prefix pattern over the limit on an indexed column.
//! Stock answers without calling like() / glob() where it range-seeks the
//! index (LIKE over a NOCASE index, GLOB over a BINARY one) and raises
//! elsewhere; matching that needs its index-collation seek rule.
//! Local-only target (no CI allowlist).

use std::sync::mpsc;
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const TOO_COMPLEX: &str = "ERR LIKE or GLOB pattern too complex";
const BAD_ESCAPE: &str = "ERR ESCAPE expression must be a single character";

#[derive(Clone)]
struct Case {
    query: String,
    /// Whether the row order is part of the answer.
    ordered: bool,
    /// Stock's answer, pinned so a moved oracle cannot pass unnoticed.
    pinned: String,
}

fn rows(query: impl Into<String>, pinned: impl Into<String>) -> Case {
    Case {
        query: query.into(),
        ordered: false,
        pinned: pinned.into(),
    }
}

fn ordered(query: impl Into<String>, pinned: impl Into<String>) -> Case {
    Case {
        query: query.into(),
        ordered: true,
        pinned: pinned.into(),
    }
}

const SETUP: &[&str] = &[
    "CREATE TABLE t(x)",
    "INSERT INTO t VALUES ('a5c'), ('a3c'), ('abc'), ('a]c'), ('-'), ('^'), ('a'), \
     ('aXb'), ('a_b'), ('ÀB'), ('àb'), (NULL)",
];

const JOIN: &str = "FROM t AS a JOIN t AS b ON a.x = b.x";

/// The pattern-length limit and the order of stock's checks.
fn limit_cases() -> Vec<Case> {
    let over = "a".repeat(50_001);
    let contains_over = format!("%{}%", "a".repeat(49_999));
    let prefix_over = format!("{}%", "a".repeat(50_000));
    vec![
        // The limit comes before NULL operands and before the ESCAPE checks.
        rows("SELECT NULL LIKE printf('%.*c', 50001, 'a')", TOO_COMPLEX),
        rows(
            "SELECT 'a' LIKE printf('%.*c', 50001, 'a') ESCAPE NULL",
            TOO_COMPLEX,
        ),
        rows(
            "SELECT 'a' LIKE printf('%.*c', 50001, 'a') ESCAPE 'xy'",
            TOO_COMPLEX,
        ),
        rows("SELECT 'a' GLOB printf('%.*c', 50001, 'a')", TOO_COMPLEX),
        rows("SELECT glob(printf('%.*c', 50001, '*'), NULL)", TOO_COMPLEX),
        // It counts bytes, a BLOB's own; a NULL pattern has none.
        rows("SELECT 'a' LIKE printf('%.*c', 25001, 'é')", TOO_COMPLEX),
        rows("SELECT x'61' LIKE zeroblob(50001)", TOO_COMPLEX),
        rows("SELECT printf('%.*c', 50001, 'a') LIKE NULL", "NULL"),
        rows(
            "SELECT 'a' LIKE printf('%.*c', 25000, 'é'), 'a' LIKE printf('%.*c', 50000, '%')",
            "0|1",
        ),
        // A literal pattern of each fast-path shape still reaches the limit.
        rows(format!("SELECT 'a' LIKE '{over}'"), TOO_COMPLEX),
        rows(
            format!("SELECT count(*) FROM t WHERE x LIKE '{over}'"),
            TOO_COMPLEX,
        ),
        rows(
            format!("SELECT count(*) FROM t WHERE x LIKE '{contains_over}'"),
            TOO_COMPLEX,
        ),
        rows(
            format!("SELECT count(*) FROM t WHERE x LIKE '{prefix_over}'"),
            TOO_COMPLEX,
        ),
        // On every evaluation path.
        rows(
            "SELECT count(*) FROM t WHERE x LIKE printf('%.*c', 50001, 'a')",
            TOO_COMPLEX,
        ),
        rows(
            format!("SELECT count(*) {JOIN} WHERE a.x LIKE printf('%.*c', 50001, 'a')"),
            TOO_COMPLEX,
        ),
        rows(
            "SELECT x FROM t GROUP BY x HAVING x LIKE printf('%.*c', 50001, 'a')",
            TOO_COMPLEX,
        ),
        // The ESCAPE check comes before NULL; a NULL ESCAPE answers NULL.
        rows("SELECT NULL LIKE 'a' ESCAPE 'ab'", BAD_ESCAPE),
        rows("SELECT like('a', NULL, 'ab')", BAD_ESCAPE),
        rows(
            "SELECT 'a' LIKE 'a' ESCAPE NULL, typeof('a' LIKE 'a' ESCAPE NULL)",
            "NULL|'null'",
        ),
        rows(
            "SELECT count(*) FROM t WHERE x LIKE 'a' ESCAPE 'ab'",
            BAD_ESCAPE,
        ),
        rows(
            format!("SELECT a.x {JOIN} WHERE a.x LIKE 'a' ESCAPE 'ab'"),
            BAD_ESCAPE,
        ),
        rows(
            "SELECT x FROM t GROUP BY x HAVING x LIKE 'a' ESCAPE 'ab'",
            BAD_ESCAPE,
        ),
    ]
}

/// GLOB classes, ESCAPE wildcards and case folding.
fn pattern_cases() -> Vec<Case> {
    vec![
        // A range's first character is a member: `[5-0]` holds `5` only.
        rows(
            "SELECT 'a5c' GLOB 'a[5-0]c', 'a3c' GLOB 'a[5-0]c', 'a0c' GLOB 'a[5-0]c'",
            "1|0|0",
        ),
        rows("SELECT x FROM t WHERE x GLOB 'a[5-0]c'", "'a5c'"),
        rows(
            format!("SELECT a.x {JOIN} WHERE a.x GLOB 'a[5-0]c'"),
            "'a5c'",
        ),
        rows(
            "SELECT x FROM t GROUP BY x HAVING x GLOB 'a[5-0]c'",
            "'a5c'",
        ),
        ordered(
            "SELECT (SELECT count(*) FROM t AS u WHERE u.x GLOB 'a[5-0]c' AND u.x = t.x) \
             FROM t WHERE x IN ('a5c', 'a3c') ORDER BY x",
            "0;1",
        ),
        // A leading `]` is a member and starts no range: `[]-a]` is
        // {']', '-', 'a'}, not the range ']'..'a' that holds '^'.
        rows(
            "SELECT 'ab' GLOB '[]-a]b', '^b' GLOB '[]-a]b', ']b' GLOB '[]-a]b', '-b' GLOB '[]-a]b'",
            "1|0|1|1",
        ),
        ordered("SELECT x FROM t WHERE x GLOB '[]-a]' ORDER BY x", "'-';'a'"),
        ordered(
            format!("SELECT a.x {JOIN} WHERE a.x GLOB '[]-a]' ORDER BY 1"),
            "'-';'a'",
        ),
        ordered(
            "SELECT x FROM t WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.x = t.x AND t.x GLOB '[]-a]') \
             ORDER BY 1",
            "'-';'a'",
        ),
        // A range's end starts no range: `[a-c-e]` is {a..c, '-', e}.
        rows(
            "SELECT 'db' GLOB '[a-c-e]b', 'eb' GLOB '[a-c-e]b', '-b' GLOB '[a-c-e]b'",
            "0|1|1",
        ),
        // An ESCAPE of `%` or `_` turns that wildcard off; a trailing ESCAPE
        // matches nothing.
        rows(
            "SELECT 'a%' LIKE 'a%%' ESCAPE '%', 'a%' LIKE 'a%' ESCAPE '%', \
             'a_' LIKE '%__' ESCAPE '_', 'ab' LIKE 'a%_' ESCAPE '_'",
            "1|0|1|0",
        ),
        rows(
            format!("SELECT a.x {JOIN} WHERE a.x LIKE 'a%_' ESCAPE '_'"),
            "",
        ),
        rows(
            format!("SELECT a.x {JOIN} WHERE a.x LIKE '%\\_b' ESCAPE '\\'"),
            "'a_b'",
        ),
        // Only ASCII folds.
        rows("SELECT 'xÀ' LIKE '%à', 'xàb' LIKE '%àB'", "0|1"),
        rows(format!("SELECT a.x {JOIN} WHERE a.x LIKE 'àB'"), "'àb'"),
        ordered(
            "SELECT x FROM t GROUP BY x HAVING x NOT LIKE '%a%' ORDER BY 1",
            "'-';'^';'ÀB';'àb'",
        ),
        // Controls.
        ordered(
            format!("SELECT a.x {JOIN} WHERE a.x NOT GLOB '*[^a-z]*' ORDER BY 1"),
            "'a';'abc'",
        ),
        ordered(
            format!(
                "SELECT a.x, a.x GLOB 'a[5-0]c', a.x LIKE 'A_C' {JOIN} WHERE a.x LIKE 'a_c' ORDER BY 1"
            ),
            "'a3c'|0|1;'a5c'|1|1;'a]c'|0|1;'abc'|0|1",
        ),
    ]
}

/// Many wildcards against a long string that never matches: trying every
/// place for every wildcard does not finish; stock answers at once.
fn wildcard_cases() -> Vec<Case> {
    let text = "a".repeat(60);
    let like = format!("{}%b", "%a".repeat(16));
    let glob = format!("{}*b", "*a".repeat(16));
    vec![
        rows(format!("SELECT '{text}' LIKE '{like}'"), "0"),
        rows(format!("SELECT '{text}' GLOB '{glob}'"), "0"),
        rows(
            format!("SELECT count(*) FROM big WHERE s LIKE '{like}'"),
            "0",
        ),
        rows(
            format!("SELECT count(*) FROM big WHERE s GLOB '{glob}'"),
            "0",
        ),
        rows(
            format!(
                "SELECT count(*) FROM big AS a JOIN big AS b ON a.s = b.s WHERE a.s LIKE '{like}'"
            ),
            "0",
        ),
        rows(
            format!(
                "SELECT count(*) FROM big AS a JOIN big AS b ON a.s = b.s WHERE a.s GLOB '{glob}'"
            ),
            "0",
        ),
        rows(
            format!("SELECT s FROM big GROUP BY s HAVING s LIKE '{like}'"),
            "",
        ),
        rows(
            format!("SELECT s FROM big GROUP BY s HAVING s GLOB '{glob}'"),
            "",
        ),
        // The same shapes match once the `b` is there.
        rows(format!("SELECT '{text}b' LIKE '{like}'"), "1"),
        rows(format!("SELECT '{text}b' GLOB '{glob}'"), "1"),
    ]
}

fn wildcard_setup() -> Vec<String> {
    vec![
        "CREATE TABLE big(s)".to_owned(),
        format!("INSERT INTO big VALUES ('{}')", "a".repeat(60)),
    ]
}

/// TEXT by its exact bytes: quoted when UTF-8, else the byte list.
fn text_repr(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(text) => format!("'{text}'"),
        Err(_) => format!("t{bytes:?}"),
    }
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => text_repr(s.as_bytes_direct()),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(t) => text_repr(t),
        ValueRef::Blob(b) => format!("x{b:?}"),
    }
}

fn render(mut rows: Vec<String>, ordered: bool) -> String {
    if !ordered {
        rows.sort();
    }
    rows.join(";")
}

fn frank_outcome(
    rows: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>,
    ordered: bool,
) -> String {
    match rows {
        Ok(rows) => render(
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(frank_text)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect(),
            ordered,
        ),
        Err(error) => format!("ERR {error}"),
    }
}

/// The one-shot answer, then a prepared statement's first and second answer
/// (a statement that fails to prepare answers with that error each time).
async fn frank_outcomes(conn: &Connection, case: &Case) -> [String; 3] {
    let direct = frank_outcome(conn.query(&case.query).await, case.ordered);
    match conn.prepare(&case.query).await {
        Ok(statement) => {
            let first = frank_outcome(statement.query().await, case.ordered);
            let second = frank_outcome(statement.query().await, case.ordered);
            [direct, first, second]
        }
        Err(error) => {
            let refused = format!("ERR {error}");
            [direct, refused.clone(), refused]
        }
    }
}

fn stock_outcome(conn: &rusqlite::Connection, case: &Case) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(&case.query)?;
        let columns = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let mut fields = Vec::with_capacity(columns);
            for index in 0..columns {
                fields.push(stock_text(row.get_ref(index)?));
            }
            out.push(fields.join("|"));
        }
        Ok(out)
    };
    match run() {
        Ok(rows) => render(rows, case.ordered),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// Stock's answer to every case, each checked against its pin.
fn stock_answers(setup: &[String], cases: &[Case]) -> Vec<String> {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in setup {
        stock.execute_batch(sql).unwrap();
    }
    cases
        .iter()
        .map(|case| {
            let answer = stock_outcome(&stock, case);
            assert_eq!(
                answer,
                case.pinned,
                "stock's answer to `{}` moved",
                abbreviated(&case.query)
            );
            answer
        })
        .collect()
}

/// A query with its long literals cut down, for failure messages.
fn abbreviated(query: &str) -> String {
    if query.len() <= 240 {
        return query.to_owned();
    }
    let head: String = query.chars().take(120).collect();
    let tail: String = query
        .chars()
        .rev()
        .take(80)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    format!("{head} ...[{} bytes]... {tail}", query.len())
}

async fn setup_frank(conn: &Connection, setup: &[String]) {
    for sql in setup {
        conn.execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{}`: {error}", abbreviated(sql)));
    }
}

/// FrankenSQLite's three answers to every case, in memory and then in a file
/// reopened after the setup (a fresh connection per case, so the storage
/// paths answer rather than a loaded memory mirror), each sent as it comes.
async fn frank_answers(
    setup: &[String],
    cases: &[Case],
    file: &std::path::Path,
    answers: &mpsc::Sender<(&'static str, [String; 3])>,
) {
    let memory = Connection::open(":memory:").await.unwrap();
    setup_frank(&memory, setup).await;
    for case in cases {
        if answers
            .send(("memory", frank_outcomes(&memory, case).await))
            .is_err()
        {
            return;
        }
    }
    let path = file.to_str().unwrap();
    {
        let conn = Connection::open(path).await.unwrap();
        setup_frank(&conn, setup).await;
    }
    for case in cases {
        let conn = Connection::open(path).await.unwrap();
        if answers
            .send(("file", frank_outcomes(&conn, case).await))
            .is_err()
        {
            return;
        }
    }
}

/// Compare every FrankenSQLite answer with stock's. FrankenSQLite runs on its
/// own thread, and all answers must arrive by `deadline`: a matcher that
/// backtracks exponentially fails here instead of hanging the run.
fn run_cases(setup: &[String], cases: &[Case], deadline: Duration) {
    let expected = stock_answers(setup, cases);
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("frank.db");
    let (sender, receiver) = mpsc::channel();
    {
        let setup = setup.to_vec();
        let cases = cases.to_vec();
        let file = file.clone();
        std::thread::spawn(move || {
            asupersync::test_utils::run_test(move || async move {
                frank_answers(&setup, &cases, &file, &sender).await;
            });
        });
    }
    let started = Instant::now();
    let mut failures = Vec::new();
    for _storage in ["memory", "file"] {
        for (case, expected) in cases.iter().zip(&expected) {
            let remaining = deadline.saturating_sub(started.elapsed());
            let Ok((storage, answers)) = receiver.recv_timeout(remaining) else {
                failures.push(format!(
                    "no answer to `{}` within {deadline:?} (or the FrankenSQLite thread failed)",
                    abbreviated(&case.query)
                ));
                panic!(
                    "{} disagreement(s) with stock:\n{}",
                    failures.len(),
                    failures.join("\n")
                );
            };
            for (how, got) in ["query", "prepared", "prepared again"].iter().zip(answers) {
                if got != *expected {
                    failures.push(format!(
                        "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                        abbreviated(&case.query)
                    ));
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

fn base_setup() -> Vec<String> {
    SETUP.iter().map(|sql| (*sql).to_owned()).collect()
}

#[test]
fn bd_6lhtj_pattern_length_and_escape_checks_run_in_stock_order() {
    run_cases(&base_setup(), &limit_cases(), Duration::from_secs(300));
}

#[test]
fn bd_6lhtj_glob_classes_and_like_escapes_match_stock_on_every_path() {
    run_cases(&base_setup(), &pattern_cases(), Duration::from_secs(300));
}

#[test]
fn bd_6lhtj_wildcard_heavy_patterns_answer_promptly_like_stock() {
    // Before bd-6lhtj each of these took longer than any run allows; the
    // answers below come back in microseconds.
    run_cases(
        &wildcard_setup(),
        &wildcard_cases(),
        Duration::from_secs(120),
    );
}
