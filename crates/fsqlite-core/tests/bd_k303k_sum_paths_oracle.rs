//! bd-k303k: SUM, TOTAL and AVG answer as stock does on every evaluation
//! path, not only through the VDBE aggregates. Stock adds the compensation
//! term only while it is finite (an overflowing sum is +-Inf, not NaN), turns
//! a NaN result into NULL, and enters an integer too large for a double into
//! the REAL sum in two exact halves; `count(*)` beside a SUM counts every row
//! whatever the summed values are.
//!
//! The statements reach the FROM-subquery evaluator, GROUP BY over a join,
//! the rowid-bucket GROUP BY plan, the top-category CTE-join plan and the
//! `SELECT count(*), sum(x)` shortcuts. Each runs on FrankenSQLite as a
//! one-shot query and as a prepared statement queried twice (the second run
//! may answer from a cached result), in memory and in a reopened file, and
//! must give stock's rows (compared as sorted multisets: the order is not
//! under test). Stock's answer is pinned for the overflow, NaN and precision
//! rows, and finite and all-integer controls (an exact sum, 1e308 + -1e308,
//! an all-NULL input, an all-integer overflow error) keep a NULL-everything or
//! never-error implementation from passing. Local-only target (no CI
//! allowlist).

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

struct Case {
    setup: &'static [&'static str],
    query: &'static str,
    /// Stock's answer, pinned so a moved oracle cannot pass unnoticed.
    pinned: Option<&'static str>,
}

const fn case(query: &'static str, pinned: Option<&'static str>) -> Case {
    Case {
        setup: &[],
        query,
        pinned,
    }
}

const fn table_case(
    setup: &'static [&'static str],
    query: &'static str,
    pinned: Option<&'static str>,
) -> Case {
    Case {
        setup,
        query,
        pinned,
    }
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn sorted_rows(mut rows: Vec<String>) -> String {
    rows.sort();
    rows.join(";")
}

fn frank_rows<'a>(rows: impl Iterator<Item = &'a [SqliteValue]>) -> String {
    sorted_rows(
        rows.map(|values| {
            values
                .iter()
                .map(frank_text)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect(),
    )
}

/// The one-shot answer, then a prepared statement's first and second answer.
async fn frank_outcomes(conn: &Connection, sql: &str) -> [String; 3] {
    let direct = match conn.query(sql).await {
        Ok(rows) => frank_rows(rows.iter().map(|row| row.values())),
        Err(error) => format!("ERR {error}"),
    };
    let statement = conn
        .prepare(sql)
        .await
        .unwrap_or_else(|error| panic!("prepare `{sql}`: {error}"));
    let mut prepared = Vec::with_capacity(2);
    for _ in 0..2 {
        prepared.push(match statement.query().await {
            Ok(rows) => frank_rows(rows.iter().map(|row| row.values())),
            Err(error) => format!("ERR {error}"),
        });
    }
    let second = prepared.pop().unwrap_or_default();
    let first = prepared.pop().unwrap_or_default();
    [direct, first, second]
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Vec<String>> {
    let mut statement = conn.prepare(sql)?;
    let columns = statement.column_count();
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let mut fields = Vec::with_capacity(columns);
        for index in 0..columns {
            fields.push(match row.get_ref(index)? {
                ValueRef::Null => "NULL".to_owned(),
                ValueRef::Integer(n) => n.to_string(),
                ValueRef::Real(f) => format!("{f:?}"),
                ValueRef::Text(t) => format!("'{}'", String::from_utf8_lossy(t)),
                ValueRef::Blob(b) => format!("x{b:?}"),
            });
        }
        out.push(fields.join("|"));
    }
    Ok(out)
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    match stock_rows(conn, sql) {
        Ok(rows) => sorted_rows(rows),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// Compare every answer of `case` with stock's, recording each disagreement.
async fn compare(
    frank: &Connection,
    stock: &rusqlite::Connection,
    case: &Case,
    storage: &str,
    failures: &mut Vec<String>,
) {
    let expected = stock_outcome(stock, case.query);
    if let Some(pinned) = case.pinned {
        assert_eq!(expected, pinned, "stock's answer to `{}` moved", case.query);
    }
    let [direct, first, second] = frank_outcomes(frank, case.query).await;
    for (how, got) in [
        ("query", direct),
        ("prepared", first),
        ("prepared again", second),
    ] {
        if got != expected {
            failures.push(format!(
                "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                case.query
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

/// Run every case in memory and in files reopened after the setup; fail
/// with the full list of disagreements.
async fn run_cases(cases: &[Case]) {
    let mut failures = Vec::new();
    for case in cases {
        let frank = Connection::open(":memory:").await.unwrap();
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        setup_both(&frank, &stock, case.setup).await;
        compare(&frank, &stock, case, "memory", &mut failures).await;

        let dir = tempfile::tempdir().unwrap();
        let frank_path = dir.path().join("frank.db");
        let frank_path = frank_path.to_str().unwrap();
        let stock_path = dir.path().join("stock.db");
        {
            let frank = Connection::open(frank_path).await.unwrap();
            let stock = rusqlite::Connection::open(&stock_path).unwrap();
            setup_both(&frank, &stock, case.setup).await;
        }
        let frank = Connection::open(frank_path).await.unwrap();
        let stock = rusqlite::Connection::open(&stock_path).unwrap();
        compare(&frank, &stock, case, "file", &mut failures).await;
    }
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

const SUBQUERY_CASES: &[Case] = &[
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT 1e308 AS x UNION ALL SELECT 1e308)",
        Some("inf|inf|inf"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT -1e308 AS x UNION ALL SELECT -1e308)",
        Some("-inf|-inf|-inf"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) \
         FROM (SELECT 1e308 * 10 AS x UNION ALL SELECT -1e308 * 10)",
        Some("NULL|NULL|NULL"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) \
         FROM (SELECT 9007199254740993 AS x UNION ALL SELECT 1.0)",
        Some("9007199254740994.0|9007199254740994.0|4503599627370497.0"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) \
         FROM (SELECT '9007199254740993' AS x UNION ALL SELECT 1.0)",
        Some("9007199254740994.0|9007199254740994.0|4503599627370497.0"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT 9223372036854775807 AS x \
         UNION ALL SELECT 1e308 UNION ALL SELECT 1e308)",
        Some("inf|inf|inf"),
    ),
    // Controls: finite results, the empty sum, and the all-integer overflow.
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT 1e308 AS x UNION ALL SELECT -1e308)",
        Some("0.0|0.0|0.0"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT 1 AS x UNION ALL SELECT 2)",
        Some("3|3.0|1.5"),
    ),
    case(
        "SELECT sum(x), total(x), avg(x) FROM (SELECT NULL AS x UNION ALL SELECT NULL)",
        Some("NULL|0.0|NULL"),
    ),
    case(
        "SELECT total(x), avg(x) \
         FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 1)",
        Some("9.223372036854776e18|4.611686018427388e18"),
    ),
    case(
        "SELECT sum(x) FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 1)",
        Some("ERR integer overflow"),
    ),
];

const JOIN_SETUP: &[&str] = &[
    "CREATE TABLE a(id INTEGER PRIMARY KEY, g)",
    "CREATE TABLE b(aid, x)",
    "INSERT INTO a VALUES (1, 7), (2, 8), (3, 9), (4, 10)",
    "INSERT INTO b VALUES (1, 1e308), (1, 1e308), (2, 9007199254740993), (2, 1.0), \
     (3, 1e308 * 10), (3, -1e308 * 10), (4, 2), (4, 3)",
];

const INDEXED_JOIN_SETUP: &[&str] = &[
    "CREATE TABLE a(id INTEGER PRIMARY KEY, g)",
    "CREATE TABLE b(aid, x)",
    "CREATE INDEX b_aid ON b(aid)",
    "INSERT INTO a VALUES (1, 7), (2, 8), (3, 9), (4, 10)",
    "INSERT INTO b VALUES (1, 1e308), (1, 1e308), (2, 9007199254740993), (2, 1.0), \
     (3, 1e308 * 10), (3, -1e308 * 10), (4, 2), (4, 3)",
];

const TABLE_CASES: &[Case] = &[
    // `count(*)` beside a SUM over TEXT and BLOB values still counts every row.
    table_case(
        &[
            "CREATE TABLE c(id INTEGER PRIMARY KEY, x)",
            "INSERT INTO c(x) VALUES (1), ('2'), (3), (x'34'), (NULL), (5)",
        ],
        "SELECT count(*), sum(x) FROM c",
        Some("6|15.0"),
    ),
    table_case(
        &[
            "CREATE TABLE f(x)",
            "INSERT INTO f VALUES (1e308), (1e308), (NULL)",
        ],
        "SELECT count(*), sum(x) FROM f",
        Some("3|inf"),
    ),
    table_case(
        &[
            "CREATE TABLE q(x)",
            "INSERT INTO q VALUES (9007199254740993), (1.0)",
        ],
        "SELECT count(*), sum(x) FROM q",
        Some("2|9007199254740994.0"),
    ),
    table_case(
        &[
            "CREATE TABLE o(x)",
            "INSERT INTO o VALUES (9223372036854775807), (1)",
        ],
        "SELECT count(*), sum(x) FROM o",
        Some("ERR integer overflow"),
    ),
    table_case(
        &["CREATE TABLE i(x)", "INSERT INTO i VALUES (1), (2), (NULL)"],
        "SELECT count(*), sum(x) FROM i",
        Some("3|3"),
    ),
    // The rowid-bucket GROUP BY plan.
    table_case(
        &[
            "CREATE TABLE r(id INTEGER PRIMARY KEY, x)",
            "INSERT INTO r VALUES (1, 1e308), (2, 1e308), (3, 5), (10, 9007199254740993), \
             (11, 1.0), (20, 1e308 * 10), (21, -1e308 * 10), (30, 7)",
        ],
        "SELECT id / 10, sum(x) FROM r GROUP BY id / 10",
        Some("0|inf;1|9007199254740994.0;2|NULL;3|7"),
    ),
    // GROUP BY over a join, with and without an index on the joined column.
    table_case(
        JOIN_SETUP,
        "SELECT a.g, sum(b.x), total(b.x), avg(b.x) FROM a JOIN b ON a.id = b.aid GROUP BY a.g",
        Some(
            "10|5|5.0|2.5;7|inf|inf|inf;\
             8|9007199254740994.0|9007199254740994.0|4503599627370497.0;9|NULL|NULL|NULL",
        ),
    ),
    table_case(
        JOIN_SETUP,
        "SELECT a.g, count(*), sum(b.x) FROM a JOIN b ON a.id = b.aid GROUP BY a.g",
        None,
    ),
    table_case(
        INDEXED_JOIN_SETUP,
        "SELECT a.g, count(*), sum(b.x) FROM a JOIN b ON a.id = b.aid GROUP BY a.g",
        Some("10|2|5;7|2|inf;8|2|9007199254740994.0;9|2|NULL"),
    ),
    // The top-category CTE-join plan: an infinite total ranks first and a NaN
    // total is NULL, which ranks last.
    table_case(
        &[
            "CREATE TABLE products(id INTEGER PRIMARY KEY, name TEXT NOT NULL, price, \
             category_id INTEGER NOT NULL)",
            "INSERT INTO products VALUES (1, 'inf-a', 1e308 * 10, 1), \
             (2, 'inf-b', -1e308 * 10, 1), (3, 'five', 5, 2), (4, 'big-a', 1e308, 3), \
             (5, 'big-b', 1e308, 3), (6, 'six', 6, 4)",
        ],
        "WITH top_cats AS (SELECT category_id, SUM(price) AS total FROM products \
         GROUP BY category_id ORDER BY total DESC LIMIT 2) \
         SELECT p.name, p.price FROM products p \
         JOIN top_cats tc ON p.category_id = tc.category_id",
        Some("'big-a'|1e308;'big-b'|1e308;'six'|6"),
    ),
];

#[test]
fn subquery_sum_total_avg_match_stock() {
    asupersync::test_utils::run_test(|| async {
        run_cases(SUBQUERY_CASES).await;
    });
}

#[test]
fn table_sum_paths_match_stock() {
    asupersync::test_utils::run_test(|| async {
        run_cases(TABLE_CASES).await;
    });
}
