//! bd-w4pr1.38.22: `WHERE name LIKE 'abc%'` walks a NOCASE index on `name`,
//! as stock's LIKE optimization does, instead of reading every row.
//!
//! Stock (whereexpr.c `exprAnalyze`) bounds a case-insensitive LIKE prefix as
//! `name >= 'ABC' AND name < 'abd'` under NOCASE, so only an index whose key
//! is the column under NOCASE serves it. The walk tests the LIKE again on each
//! key: the bounds hold more keys than the LIKE matches (a prefix ending in
//! `@`, the BLOB keys of the second walk, a statement run after `PRAGMA
//! case_sensitive_like = ON`).
//!
//! Stock oracle: each statement runs on a stock (bundled SQLite) and a
//! FrankenSQLite database with the same table, index and rows, and must
//! return the same rows in the same order. Each case says whether FrankenSQLite
//! seeks the index (its program holds a `SeekGE`); where it seeks the NOCASE
//! index, stock's query plan must search that index too.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const ROWS: &str = "INSERT INTO t(name, v) VALUES \
    ('user1', 1), ('USER1', 2), ('User10', 3), ('uSeR199', 4), ('user2', 5), \
    ('user', 6), ('use', 7), ('userX', 8), ('a@b', 9), ('A@', 10), ('aA', 11), \
    ('a[', 12), ('a`', 13), ('A_b', 14), ('a_c', 15), ('', 16), (NULL, 17), \
    ('z', 18), ('Z9', 19), ('{', 20), ('Üser1', 21), ('üser1', 22), \
    ('user1 ', 23), (12, 24), (-3, 25), (1.5, 26), (X'7573657231', 27), \
    (X'5553455231', 28), (X'55736572', 29), ('Inf', 30), ('iNFO', 31), \
    ('user1', 32), ('-x', 33), ('12a', 34), ('user%1', 35), ('user_1', 36), \
    (X'61405a', 37), ('USER1', 38)";

/// A NOCASE index on a TEXT column.
const NOCASE_INDEX: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER)",
    "CREATE INDEX tn ON t(name COLLATE NOCASE)",
    ROWS,
];

/// A plain index on a NOCASE column.
const NOCASE_COLUMN: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, v INTEGER)",
    "CREATE INDEX tn ON t(name)",
    ROWS,
];

/// A NOCASE index on a column without affinity, which keeps numbers.
const NOCASE_UNTYPED: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name, v INTEGER)",
    "CREATE INDEX tn ON t(name COLLATE NOCASE)",
    ROWS,
];

const BINARY_INDEX: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER)",
    "CREATE INDEX tn ON t(name)",
    ROWS,
];

const NOCASE_DESC: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER)",
    "CREATE INDEX tn ON t(name COLLATE NOCASE DESC)",
    ROWS,
];

const NOCASE_COMPOSITE: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER)",
    "CREATE INDEX tn ON t(name COLLATE NOCASE, v)",
    ROWS,
];

const NOCASE_PARTIAL: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER)",
    "CREATE INDEX tn ON t(name COLLATE NOCASE) WHERE v > 3",
    ROWS,
];

const WITHOUT_ROWID: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INTEGER) WITHOUT ROWID",
    "CREATE INDEX tn ON t(name COLLATE NOCASE)",
    "INSERT INTO t(id, name, v) VALUES (1, 'user1', 1), (2, 'USER1', 2), \
     (3, 'User10', 3), (4, 'user2', 4), (5, NULL, 5)",
];

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Seek {
    /// FrankenSQLite seeks the NOCASE index, and stock searches it.
    Nocase,
    /// FrankenSQLite's range for a prefix without letters on a BINARY index,
    /// which stock does not take (bd-likeb).
    Binary,
    /// FrankenSQLite reads every row.
    Scan,
    /// FrankenSQLite reads every row where stock searches the index, so the
    /// rows come in another order, which no ORDER BY fixes: they are compared
    /// as sets. These shapes are bd-w4pr1.38.22's later steps.
    ScanAsSet,
}

struct Case {
    schema: &'static str,
    setup: &'static [&'static str],
    sql: &'static str,
    seek: Seek,
}

const fn case(
    schema: &'static str,
    setup: &'static [&'static str],
    seek: Seek,
    sql: &'static str,
) -> Case {
    Case {
        schema,
        setup,
        sql,
        seek,
    }
}

const CASES: &[Case] = &[
    // The bead's shape and its select lists.
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id, name FROM t WHERE name LIKE 'USER1%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT * FROM t WHERE name LIKE 'uSeR%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT v FROM t WHERE name LIKE 'user1%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user%' LIMIT 3"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user%' LIMIT 2 OFFSET 3"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user%%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE t.name LIKE 'user1%'"),
    // Prefixes whose bounds hold keys the LIKE does not match.
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'a@%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'A@%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'a[%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'a`%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'z%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'Z%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1 %'"),
    // Without letters, and a TEXT column, so numbers are stored as text.
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE '1%'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE '-%'"),
    // ESCAPE: the prefix holds the escaped wildcard.
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user\\_%' ESCAPE '\\'"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user!%%' ESCAPE '!'"),
    // Not a prefix the walk can bound.
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'u%r%'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user_%'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user1'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE '%'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'Ü%'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name NOT LIKE 'user1%'"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT id FROM t WHERE name GLOB 'user1*'"),
    case("nocase index", NOCASE_INDEX, Seek::ScanAsSet, "SELECT id FROM t WHERE name LIKE 'user1%' AND v > 1"),
    // An ORDER BY the NOCASE walk does not follow: the walk reads the range and
    // the rows are sorted, as stock searches tn and uses a temp B-tree.
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1%' ORDER BY id"),
    case("nocase index", NOCASE_INDEX, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1%' ORDER BY name"),
    case("nocase index", NOCASE_INDEX, Seek::Scan, "SELECT count(*) FROM t WHERE name LIKE 'user1%'"),
    // The column's own collation.
    case("nocase column", NOCASE_COLUMN, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("nocase column", NOCASE_COLUMN, Seek::Nocase, "SELECT * FROM t WHERE name LIKE 'A@%'"),
    // A column without affinity: a prefix a number's text may begin is not bounded.
    case("nocase untyped", NOCASE_UNTYPED, Seek::Nocase, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("nocase untyped", NOCASE_UNTYPED, Seek::Nocase, "SELECT * FROM t WHERE name LIKE 'a@%'"),
    case("nocase untyped", NOCASE_UNTYPED, Seek::Scan, "SELECT id FROM t WHERE name LIKE '1%'"),
    case("nocase untyped", NOCASE_UNTYPED, Seek::Scan, "SELECT id FROM t WHERE name LIKE '-%'"),
    // Indexes that cannot serve a case-insensitive prefix.
    case("binary index", BINARY_INDEX, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("binary index", BINARY_INDEX, Seek::Binary, "SELECT id FROM t WHERE name LIKE '1%'"),
    case("nocase desc", NOCASE_DESC, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("nocase composite", NOCASE_COMPOSITE, Seek::ScanAsSet, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("nocase partial", NOCASE_PARTIAL, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user1%'"),
    case("without rowid", WITHOUT_ROWID, Seek::Scan, "SELECT id FROM t WHERE name LIKE 'user1%'"),
];

fn value_text(value: &SqliteValue) -> String {
    format!("{value:?}")
}

fn stock_value_text(value: ValueRef<'_>) -> String {
    let value = match value {
        ValueRef::Null => SqliteValue::Null,
        ValueRef::Integer(value) => SqliteValue::Integer(value),
        ValueRef::Real(value) => SqliteValue::Float(value),
        ValueRef::Text(value) => {
            SqliteValue::Text(std::str::from_utf8(value).expect("UTF-8").into())
        }
        ValueRef::Blob(value) => SqliteValue::Blob(value.to_vec().into()),
    };
    value_text(&value)
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut statement = db.prepare(sql).map_err(|error| error.to_string())?;
    let width = statement.column_count();
    statement
        .query_map([], |row| {
            (0..width)
                .map(|i| row.get_ref(i).map(stock_value_text))
                .collect()
        })
        .map_err(|error| error.to_string())?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())
}

fn stock_plan(db: &rusqlite::Connection, sql: &str) -> String {
    let mut statement = db
        .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .expect("stock EXPLAIN QUERY PLAN");
    statement
        .query_map([], |row| row.get::<_, String>(3))
        .expect("stock plan rows")
        .collect::<Result<Vec<_>, _>>()
        .expect("stock plan")
        .join("; ")
}

fn rows_text(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(value_text).collect())
        .collect()
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.query(sql)
        .await
        .map(|rows| rows_text(&rows))
        .map_err(|error| error.to_string())
}

async fn fsqlite_seeks(conn: &Connection, sql: &str) -> bool {
    let rows = conn
        .query(&format!("EXPLAIN {sql}"))
        .await
        .expect("fsqlite EXPLAIN");
    rows.iter().any(|row| {
        row.values()
            .get(1)
            .is_some_and(|opcode| matches!(opcode, SqliteValue::Text(name) if name.as_str() == "SeekGE"))
    })
}

#[test]
fn a_like_prefix_walks_a_nocase_index_as_stock_does() {
    asupersync::test_utils::run_test(|| async {
        let mut differ = Vec::new();
        for case in CASES {
            let stock = rusqlite::Connection::open_in_memory().expect("stock open");
            let conn = Connection::open(":memory:").await.expect("fsqlite open");
            for &setup in case.setup {
                stock.execute_batch(setup).expect("stock setup");
                conn.execute(setup).await.expect("fsqlite setup");
            }
            let mut theirs = stock_rows(&stock, case.sql);
            let mut ours = fsqlite_rows(&conn, case.sql).await;
            if case.seek == Seek::ScanAsSet {
                for rows in [&mut theirs, &mut ours].into_iter().flatten() {
                    rows.sort();
                }
            }
            if theirs != ours {
                differ.push(format!(
                    "[{}] {}\n    stock   {theirs:?}\n    fsqlite {ours:?}",
                    case.schema, case.sql
                ));
            }
            let seeks = fsqlite_seeks(&conn, case.sql).await;
            if seeks != matches!(case.seek, Seek::Nocase | Seek::Binary) {
                differ.push(format!(
                    "[{}] {}: expected {:?}, fsqlite {}",
                    case.schema,
                    case.sql,
                    case.seek,
                    if seeks { "seeks" } else { "scans" }
                ));
            }
            if case.seek == Seek::Nocase {
                let plan = stock_plan(&stock, case.sql);
                if !(plan.contains("SEARCH t USING") && plan.contains("INDEX tn")) {
                    differ.push(format!(
                        "[{}] {}: stock does not search tn: {plan}",
                        case.schema, case.sql
                    ));
                }
            }
        }
        assert!(
            differ.is_empty(),
            "{} findings over {} statements (stock {}):\n{}",
            differ.len(),
            CASES.len(),
            rusqlite::version(),
            differ.join("\n")
        );
    });
}

/// One compiled statement, run before and after `PRAGMA case_sensitive_like =
/// ON`, returns the rows a scan returns each time: the walk's LIKE test reads
/// the setting when it runs. Stock recompiles after the PRAGMA and scans, so
/// its rows come in rowid order; they are compared as sets.
#[test]
fn a_compiled_like_prefix_walk_follows_case_sensitive_like() {
    asupersync::test_utils::run_test(|| async {
        let sql = "SELECT id FROM t WHERE name LIKE 'user1%'";
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        let conn = Connection::open(":memory:").await.expect("fsqlite open");
        for &setup in NOCASE_INDEX {
            stock.execute_batch(setup).expect("stock setup");
            conn.execute(setup).await.expect("fsqlite setup");
        }
        let prepared = conn.prepare(sql).await.expect("fsqlite prepare");
        let mut stock_statement = stock.prepare(sql).expect("stock prepare");
        let mut outcomes = Vec::new();
        for pragma in [None, Some("PRAGMA case_sensitive_like = ON"), Some("PRAGMA case_sensitive_like = OFF")] {
            if let Some(pragma) = pragma {
                stock.execute_batch(pragma).expect("stock pragma");
                conn.execute(pragma).await.expect("fsqlite pragma");
            }
            let mut theirs: Vec<i64> = stock_statement
                .query_map([], |row| row.get::<_, i64>(0))
                .expect("stock rows")
                .collect::<Result<_, _>>()
                .expect("stock rows");
            let mut ours: Vec<i64> = prepared
                .query()
                .await
                .expect("fsqlite rows")
                .iter()
                .map(|row| match row.values().first() {
                    Some(SqliteValue::Integer(id)) => *id,
                    other => panic!("id is not an integer: {other:?}"),
                })
                .collect();
            theirs.sort_unstable();
            ours.sort_unstable();
            outcomes.push((pragma, theirs, ours));
        }
        let case_sensitive = &outcomes[1];
        assert!(
            case_sensitive.1.len() < outcomes[0].1.len(),
            "the rows must change with the setting: {outcomes:?}"
        );
        for (pragma, theirs, ours) in &outcomes {
            assert_eq!(ours, theirs, "after {pragma:?}");
        }
    });
}
