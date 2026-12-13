//! bd-d66uu: `substr` answers as the pinned oracle (bundled SQLite 3.54.1)
//! does on every evaluation path. Stock reads the start and length with
//! `sqlite3_value_int64` (3.46.1 truncated both to 32 bits), an omitted length
//! is LARGEST_INT64, a negative length past the start is cut to the characters
//! before it, `substr` of a zero-length BLOB is NULL (`sqlite3_value_blob`
//! has no pointer for it), and TEXT that is not valid UTF-8 is walked byte by
//! byte.
//!
//! The statements reach literal evaluation, a table column through the
//! generic lane and the `ColumnSubstrPrefix` lane (literal and bound length),
//! the prepared in-memory string projection, a WHERE filter, GROUP BY over
//! aggregates, a FROM subquery, and the compiled correlated-EXISTS scan. Each
//! runs on FrankenSQLite as a one-shot query and as a prepared statement
//! queried twice, in memory and in a reopened file, and must give stock's rows
//! (compared as sorted multisets). Stock's answer is pinned, and ordinary
//! starts and lengths, non-ASCII text and an embedded NUL are controls.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::{Value, ValueRef};

struct Case {
    setup: &'static [&'static str],
    query: &'static str,
    /// Stock's answer, pinned so a moved oracle cannot pass unnoticed.
    pinned: &'static str,
}

const fn case(query: &'static str, pinned: &'static str) -> Case {
    Case {
        setup: &[],
        query,
        pinned,
    }
}

const fn table_case(
    setup: &'static [&'static str],
    query: &'static str,
    pinned: &'static str,
) -> Case {
    Case {
        setup,
        query,
        pinned,
    }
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

fn sorted_rows(mut rows: Vec<String>) -> String {
    rows.sort();
    rows.join(";")
}

fn frank_outcome(rows: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>) -> String {
    match rows {
        Ok(rows) => sorted_rows(
            rows.iter()
                .map(|row| {
                    row.values()
                        .iter()
                        .map(frank_text)
                        .collect::<Vec<_>>()
                        .join("|")
                })
                .collect(),
        ),
        Err(error) => format!("ERR {error}"),
    }
}

/// The one-shot answer, then a prepared statement's first and second answer.
async fn frank_outcomes(conn: &Connection, sql: &str, params: &[SqliteValue]) -> [String; 3] {
    let direct = frank_outcome(conn.query_with_params(sql, params).await);
    let statement = conn
        .prepare(sql)
        .await
        .unwrap_or_else(|error| panic!("prepare `{sql}`: {error}"));
    let first = frank_outcome(statement.query_with_params(params).await);
    let second = frank_outcome(statement.query_with_params(params).await);
    [direct, first, second]
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str, params: &[Value]) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(sql)?;
        let columns = statement.column_count();
        let mut rows = statement.query(rusqlite::params_from_iter(params))?;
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
        Ok(rows) => sorted_rows(rows),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// Compare every answer of `sql` with stock's, recording each disagreement.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    sql: &str,
    params: (&[SqliteValue], &[Value]),
    pinned: &str,
    storage: &str,
    failures: &mut Vec<String>,
) {
    let expected = stock_outcome(stock, sql, params.1);
    assert_eq!(
        expected, pinned,
        "stock's answer to `{sql}` with {:?} moved",
        params.1
    );
    let [direct, first, second] = frank_outcomes(frank, sql, params.0).await;
    for (how, got) in [
        ("query", direct),
        ("prepared", first),
        ("prepared again", second),
    ] {
        if got != expected {
            failures.push(format!(
                "{storage} {how} `{sql}` {:?}: fsqlite {got} / stock {expected}",
                params.1
            ));
        }
    }
}

async fn setup_both(frank: &Connection, stock: &rusqlite::Connection, setup: &[&str]) {
    for sql in setup {
        frank
            .execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
        stock.execute_batch(sql).unwrap();
    }
}

/// Run `body` against a pair of in-memory databases and a pair of files
/// reopened after the setup.
async fn for_each_storage<F>(setup: &[&str], mut body: F)
where
    F: AsyncFnMut(&Connection, &rusqlite::Connection, &'static str),
{
    let frank = Connection::open(":memory:").await.unwrap();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    setup_both(&frank, &stock, setup).await;
    body(&frank, &stock, "memory").await;

    let dir = tempfile::tempdir().unwrap();
    let frank_path = dir.path().join("frank.db");
    let frank_path = frank_path.to_str().unwrap();
    let stock_path = dir.path().join("stock.db");
    {
        let frank = Connection::open(frank_path).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        setup_both(&frank, &stock, setup).await;
    }
    let frank = Connection::open(frank_path).await.unwrap();
    let stock = rusqlite::Connection::open(&stock_path).unwrap();
    body(&frank, &stock, "file").await;
}

fn assert_no_failures(failures: &[String]) {
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

async fn run_cases(cases: &[Case]) {
    let mut failures = Vec::new();
    for case in cases {
        for_each_storage(case.setup, async |frank, stock, storage| {
            compare(
                frank,
                stock,
                case.query,
                (&[], &[]),
                case.pinned,
                storage,
                &mut failures,
            )
            .await;
        })
        .await;
    }
    assert_no_failures(&failures);
}

const LITERAL_CASES: &[Case] = &[
    case(
        "SELECT substr('abcdef', 9223372036854775807), substr('abcdef', -9223372036854775808), \
         substr('abcdef', 1, 9223372036854775807), substr('abcdef', 3, -9223372036854775808)",
        "''|'abcde'|'abcdef'|'ab'",
    ),
    case(
        "SELECT substr('abcdef', 4294967298, 2), substr('abcdef', 2, 4294967297), \
         substr('abc', -1, -9223372036854775808), substr('abc', 3, -9223372036854775807)",
        "''|'bcdef'|'ab'|'ab'",
    ),
    case(
        "SELECT substr(x'41424344', 4294967298, 1), substr(x'41424344', 1, 4294967297), \
         substr(x'41424344', -9223372036854775808, 9223372036854775807), \
         substr(x'41424344', 2, -9223372036854775808)",
        "x[]|x[65, 66, 67, 68]|x[65, 66, 67]|x[65]",
    ),
    case(
        "SELECT substr('abc', 1e19), substr('abc', 1, 1e19), substr('abc', -1e19, 2), \
         substr('abc', '9223372036854775807')",
        "''|'abc'|''|''",
    ),
    // A zero-length BLOB has no blob pointer in stock; an empty TEXT does.
    case(
        "SELECT substr(x'', 1), substr(zeroblob(0), 1, 2), substr(x'00', 1, 0), substr('', 1)",
        "NULL|NULL|x[]|''",
    ),
    case(
        "SELECT substr(CAST(x'41ff4280808043' AS TEXT), 2, 1), \
         substr(CAST(x'41ff4280808043' AS TEXT), 3, 2), \
         substr(CAST(x'41ff4280808043' AS TEXT), -4, 2)",
        "t[255]|t[66, 128, 128, 128]|t[128, 128, 128, 67]",
    ),
    // Controls.
    case(
        "SELECT substr('hello', 2, 3), substr('hello', -3), substr('hello', 0, 2), \
         substr('héllo', 2, 2), substr(12345, 2, 3), substr('a' || char(0) || 'bc', 1), \
         substr('hello', -2, -2)",
        "'ell'|'llo'|'h'|'él'|'234'|'a'|'el'",
    ),
];

const T_SETUP: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, s, b BLOB)",
    "INSERT INTO t VALUES (1, 'abcdef', x'41424344'), (2, 'a' || char(0) || 'bc', x''), \
     (3, 12345, x'00ff'), (4, NULL, NULL), (5, 'héllo', x'61')",
];

const TABLE_CASES: &[Case] = &[
    // Bare substr projections with integer literals: the prepared in-memory
    // string projection, and the generic lane elsewhere.
    table_case(
        T_SETUP,
        "SELECT substr(s, 1, 9223372036854775807), substr(s, 9223372036854775807), \
         substr(b, 2, 2), substr(s, 2), substr(s, 2, 4294967297) FROM t",
        "'12345'|''|x[255]|'2345'|'2345';'a'|''|NULL|''|'';\
         'abcdef'|''|x[66, 67]|'bcdef'|'bcdef';'héllo'|''|x[]|'éllo'|'éllo';\
         NULL|NULL|NULL|NULL|NULL",
    ),
    // ColumnSubstrPrefix (start 1, a literal length that fits P4) and the
    // generic lane for a length wider than 32 bits.
    table_case(
        T_SETUP,
        "SELECT id, substr(s, 1, 2), substr(s, 1, 4294967298), substr(b, 1, 3), \
         substr(b, 1, 4294967298) FROM t",
        "1|'ab'|'abcdef'|x[65, 66, 67]|x[65, 66, 67, 68];2|'a'|'a'|NULL|NULL;\
         3|'12'|'12345'|x[0, 255]|x[0, 255];4|NULL|NULL|NULL|NULL;\
         5|'hé'|'héllo'|x[97]|x[97]",
    ),
    table_case(
        T_SETUP,
        "SELECT id FROM t WHERE substr(s, 1, 9223372036854775807) = 'abcdef' \
         OR substr(s, 4294967299) = '345'",
        "1",
    ),
    table_case(
        T_SETUP,
        "SELECT substr(s, 2, 4294967297), substr(b, -9223372036854775808, 9223372036854775807) \
         FROM (SELECT s, b FROM t WHERE id IN (1, 2))",
        "''|NULL;'bcdef'|x[65, 66, 67]",
    ),
    table_case(
        &[
            "CREATE TABLE g(k, s)",
            "INSERT INTO g VALUES (1, 'abcdef'), (1, 'ghi'), (2, 'xy')",
        ],
        "SELECT k, substr(max(s), 1, 9223372036854775807), substr(group_concat(s), 4294967298) \
         FROM g GROUP BY k",
        "1|'ghi'|'';2|'xy'|''",
    ),
    // The compiled correlated-EXISTS scan (an OR of expression comparisons).
    table_case(
        &[
            "CREATE TABLE inner_t(id INTEGER PRIMARY KEY, t TEXT)",
            "INSERT INTO inner_t VALUES (1, 'abcdef'), (2, 'ab'), (3, 'bcdef'), (4, '')",
            "CREATE TABLE outer_t(id INTEGER PRIMARY KEY, s TEXT, n INTEGER)",
            "INSERT INTO outer_t VALUES (1, 'abcdef', 9223372036854775807), \
             (2, 'abcdef', 4294967297), (3, 'abcdef', -9223372036854775808), \
             (4, 'abc', 4294967298), (5, 'xyz', 1)",
        ],
        "SELECT o.id FROM outer_t o WHERE EXISTS (SELECT 1 FROM inner_t i \
         WHERE i.t = substr(o.s, 1, o.n) OR i.t = substr(o.s, 2, o.n))",
        "1;2;3",
    ),
];

#[test]
fn literal_substr_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        run_cases(LITERAL_CASES).await;
    });
}

#[test]
fn table_substr_paths_match_stock() {
    asupersync::test_utils::run_test(|| async {
        run_cases(TABLE_CASES).await;
    });
}

/// `substr(col, 1, ?1)` takes ColumnSubstrPrefix's bound-length mode: the
/// length is read as a 64-bit value, and an empty BLOB stays NULL.
#[test]
fn bound_prefix_length_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let sql = "SELECT id, substr(s, 1, ?1), substr(b, 1, ?1) FROM t";
        let lengths: [(SqliteValue, Value, &str); 5] = [
            (
                SqliteValue::Integer(4_294_967_298),
                Value::Integer(4_294_967_298),
                "1|'abcdef'|x[65, 66, 67, 68];2|'a'|NULL;3|'12345'|x[0, 255];4|NULL|NULL;\
                 5|'héllo'|x[97]",
            ),
            (
                SqliteValue::Integer(-4_294_967_295),
                Value::Integer(-4_294_967_295),
                "1|''|x[];2|''|NULL;3|''|x[];4|NULL|NULL;5|''|x[]",
            ),
            (
                SqliteValue::Integer(i64::MAX),
                Value::Integer(i64::MAX),
                "1|'abcdef'|x[65, 66, 67, 68];2|'a'|NULL;3|'12345'|x[0, 255];4|NULL|NULL;\
                 5|'héllo'|x[97]",
            ),
            (
                SqliteValue::Float(1e19),
                Value::Real(1e19),
                "1|'abcdef'|x[65, 66, 67, 68];2|'a'|NULL;3|'12345'|x[0, 255];4|NULL|NULL;\
                 5|'héllo'|x[97]",
            ),
            // Control: an ordinary length.
            (
                SqliteValue::Integer(2),
                Value::Integer(2),
                "1|'ab'|x[65, 66];2|'a'|NULL;3|'12'|x[0, 255];4|NULL|NULL;5|'hé'|x[97]",
            ),
        ];
        let mut failures = Vec::new();
        for_each_storage(T_SETUP, async |frank, stock, storage| {
            for (frank_length, stock_length, pinned) in &lengths {
                compare(
                    frank,
                    stock,
                    sql,
                    (
                        std::slice::from_ref(frank_length),
                        std::slice::from_ref(stock_length),
                    ),
                    pinned,
                    storage,
                    &mut failures,
                )
                .await;
            }
        })
        .await;
        assert_no_failures(&failures);
    });
}
