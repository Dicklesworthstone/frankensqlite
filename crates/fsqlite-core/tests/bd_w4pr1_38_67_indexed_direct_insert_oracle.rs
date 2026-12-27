#![recursion_limit = "512"]

//! bd-w4pr1.38.67 keeper: a one-row INSERT into a table with indexes puts the
//! row and its index entries straight into resident leaves, without running
//! the statement's program. Whatever that direct row cannot do, or would have
//! to refuse, it leaves to the program with nothing written.
//!
//! The oracle runs the same statements on FrankenSQLite and on stock SQLite
//! (bundled rusqlite), on files, as literal text through `query` and `execute`
//! and as one prepared statement, in autocommit, in transactions and across
//! `ROLLBACK TO`. It compares each statement's outcome, `last_insert_rowid()`,
//! `changes()`, lookups through the indexes in between, the final contents
//! read through every index by both engines, stock's integrity check of our
//! file, and the stored cells of every b-tree byte for byte.
//!
//! What a wrong direct row fails:
//! * an entry in the wrong slot, or one missing after a row went in: the
//!   lookups, the index walks and stock's integrity check;
//! * a key built with the row record's compact form of a REAL, an entry
//!   without the affinity of its column, or an INTEGER PRIMARY KEY stored in
//!   an index as NULL: the stored cells;
//! * a number spelled as text that stays text in a numeric column, or a date
//!   there that does not: `affinities`, with and without indexes;
//! * a UNIQUE conflict not seen, or seen after the row was written: the
//!   repeated keys of `unique keys` and `text primary key`;
//! * a key order that ignores NOCASE, RTRIM or DESC: `collations`;
//! * an entry that survives a rollback: the savepoint of every script;
//! * a child row without its parent: `foreign key`;
//! * a direct row for a partial or expression index, a STRICT table or OR
//!   REPLACE: `tables_and_statements_without_a_direct_row_run_their_program`;
//! * a direct row that cannot change the pages its own transaction has added:
//!   `a_bulk_load_stays_on_the_direct_row`.
//!
//! Local-only: no workflow names this file.

use std::fmt::Write as _;

use fsqlite_core::connection::{
    Connection, PreparedStatement, hot_path_profile_snapshot, reset_hot_path_profile,
    set_hot_path_profile_enabled,
};
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

/// The hot-path profile counters are process-global, so the tests here run
/// one at a time.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Way {
    /// Literal text through `query`, as the shell runs it.
    Query,
    /// Literal text through `execute`.
    Execute,
    /// One prepared statement with bound values.
    Prepared,
}

const WAYS: [Way; 3] = [Way::Query, Way::Execute, Way::Prepared];

type Row = Vec<SqliteValue>;

fn int(n: i64) -> SqliteValue {
    SqliteValue::Integer(n)
}

fn real(x: f64) -> SqliteValue {
    SqliteValue::Float(x)
}

fn text(s: &str) -> SqliteValue {
    SqliteValue::Text(s.into())
}

fn literal(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(x) => format!("{x:?}"),
        SqliteValue::Text(s) => format!("'{}'", s.to_string().replace('\'', "''")),
        SqliteValue::Blob(bytes) => {
            let mut out = "x'".to_owned();
            for byte in bytes.iter() {
                write!(out, "{byte:02x}").expect("write to a string");
            }
            out + "'"
        }
    }
}

fn stock_value(value: &SqliteValue) -> rusqlite::types::Value {
    use rusqlite::types::Value;
    match value {
        SqliteValue::Null => Value::Null,
        SqliteValue::Integer(n) => Value::Integer(*n),
        SqliteValue::Float(x) => Value::Real(*x),
        SqliteValue::Text(s) => Value::Text(s.to_string()),
        SqliteValue::Blob(bytes) => Value::Blob(bytes.to_vec()),
    }
}

struct Case {
    name: &'static str,
    schema: &'static str,
    /// The column list of the INSERT, or nothing.
    columns: &'static str,
    /// The values of the `i`th row, counted from 1 through the whole script.
    row: fn(i64) -> Row,
    /// Lookups and walks through each index.
    looks: &'static [&'static str],
    foreign_keys: bool,
}

/// A number that scatters over `0..n`.
fn scatter(i: i64, n: i64) -> i64 {
    (i * 7_919 + 13) % n
}

/// Values that change with the affinity of their column, and ones that do not,
/// for `(n, r, a)`: a NUMERIC, a REAL and an INT column.
fn affinity_row(i: i64) -> Row {
    /// Numbers as text: a whole one, one that rounds as a REAL, the first whole
    /// REAL that is not stored as an integer, a signed zero, an infinity.
    const SPELLED: [&str; 6] = [
        "12",
        "9007199254740993",
        "140737488355328",
        " -0.0 ",
        "1e999",
        "2.50",
    ];
    let r = match i % 8 {
        0 => int(scatter(i, 90)),
        1 => real(f64::from(i32::try_from(scatter(i, 90)).expect("small"))),
        2 => real(-0.0),
        3 => real(f64::from(i32::try_from(i).expect("small")) / 8.0),
        4 => SqliteValue::Null,
        5 => text(SPELLED[usize::try_from(i / 8).expect("positive") % SPELLED.len()]),
        6 => text("abc"),
        _ => text("7.0"),
    };
    let n = match i % 5 {
        0 => real(3.0),
        1 => text("1e3"),
        2 => text("07"),
        3 => int(scatter(i, 40)),
        _ => text("2025-12-25 10:00:00"),
    };
    let a = match i % 4 {
        0 => real(2.0),
        1 => text("7"),
        2 => real(2.5),
        _ => int(scatter(i, 1_000)),
    };
    vec![n, r, a]
}

const CASES: [Case; 8] = [
    Case {
        name: "one index",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); CREATE INDEX t_a ON t(a)",
        columns: "(a, b)",
        row: |i| {
            let a = if i % 11 == 0 {
                SqliteValue::Null
            } else {
                int(scatter(i, 700) - 350)
            };
            vec![a, text(&format!("b{i}"))]
        },
        looks: &[
            "SELECT id, a, b FROM t INDEXED BY t_a WHERE a = 13",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_a WHERE a > -400",
            "SELECT count(*), sum(id) FROM t WHERE a IS NULL",
        ],
        foreign_keys: false,
    },
    Case {
        name: "affinities",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, r REAL, n NUMERIC, a INT); \
             CREATE INDEX t_r ON t(r); CREATE INDEX t_nr ON t(n, r DESC); CREATE INDEX t_a ON t(a)",
        columns: "(n, r, a)",
        row: affinity_row,
        looks: &[
            "SELECT id, r, typeof(r), n, typeof(n) FROM t INDEXED BY t_r WHERE r = 12",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_nr WHERE n = 1000",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_a WHERE a >= 2",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_r WHERE r = 0",
        ],
        foreign_keys: false,
    },
    Case {
        // Without an index a whole REAL is stored in another form.
        name: "affinities, no index",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, r REAL, n DATETIME, a INT)",
        columns: "(n, r, a)",
        row: affinity_row,
        looks: &[
            "SELECT id, r, typeof(r), n, typeof(n) FROM t WHERE r = 12",
            "SELECT typeof(r), typeof(n), typeof(a), count(*), sum(id) FROM t GROUP BY 1, 2, 3",
        ],
        foreign_keys: false,
    },
    Case {
        name: "collations",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE, c TEXT); \
             CREATE INDEX t_b ON t(b DESC, c COLLATE RTRIM); CREATE INDEX t_c ON t(c COLLATE NOCASE)",
        columns: "(b, c)",
        row: |i| {
            let word = format!("w{:03}", scatter(i, 160));
            let b = match i % 7 {
                0 => SqliteValue::Null,
                1 | 2 => text(&word.to_uppercase()),
                3 => SqliteValue::Blob(word.as_bytes().into()),
                _ => text(&word),
            };
            let c = match i % 3 {
                0 => text(&format!("C{}  ", scatter(i, 30))),
                1 => text(&format!("c{}", scatter(i, 30))),
                _ => text("it's"),
            };
            vec![b, c]
        },
        looks: &[
            "SELECT id, b FROM t INDEXED BY t_b WHERE b = 'W013'",
            "SELECT group_concat(id) FROM (SELECT id FROM t INDEXED BY t_b WHERE b > 'w1')",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_c WHERE c = 'c7' COLLATE NOCASE",
        ],
        foreign_keys: false,
    },
    Case {
        name: "unique keys",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT UNIQUE); \
             CREATE INDEX t_aid ON t(a, id); CREATE UNIQUE INDEX t_ab ON t(b, a)",
        columns: "",
        row: |i| {
            // Ids rise by two; some repeat an earlier id, some fall into a
            // gap, some are left to the table.
            let id = match i {
                _ if i % 45 == 0 => int(i * 2 - 60),
                _ if i % 35 == 0 => int(i * 2 - 7),
                _ if i % 13 == 0 => SqliteValue::Null,
                _ => int(i * 2),
            };
            let b = match i {
                _ if i % 40 == 0 => text(&format!("b{}", i - 17)),
                _ if i % 19 == 0 => SqliteValue::Null,
                _ => text(&format!("b{i}")),
            };
            vec![id, int(scatter(i, 50)), b]
        },
        looks: &[
            "SELECT id, a FROM t WHERE b = 'b23'",
            "SELECT count(*), sum(id), max(id) FROM t INDEXED BY t_aid WHERE a >= 0",
            "SELECT group_concat(id) FROM (SELECT id FROM t INDEXED BY t_aid WHERE a = 7)",
        ],
        foreign_keys: false,
    },
    Case {
        name: "text primary key",
        schema: "CREATE TABLE t(k TEXT PRIMARY KEY, a INT); CREATE INDEX t_a ON t(a)",
        columns: "",
        row: |i| {
            let k = match i {
                _ if i % 50 == 0 => text(&format!("k{}", scatter(i - 20, 100_000))),
                _ if i % 31 == 0 => SqliteValue::Null,
                _ => text(&format!("k{}", scatter(i, 100_000))),
            };
            vec![k, int(i % 90)]
        },
        looks: &[
            "SELECT rowid, a FROM t WHERE k = 'k7932'",
            "SELECT count(*), sum(rowid) FROM t INDEXED BY t_a WHERE a = 5",
            "SELECT count(*), sum(rowid) FROM t WHERE k > 'k5'",
        ],
        foreign_keys: false,
    },
    Case {
        name: "long keys",
        schema: "CREATE TABLE t(id INTEGER PRIMARY KEY, b TEXT, c BLOB); \
             CREATE INDEX t_b ON t(b); CREATE INDEX t_c ON t(c)",
        columns: "(b, c)",
        row: |i| {
            let mut b = format!("b{:05}", scatter(i, 9_000));
            if i % 90 == 0 {
                b.push_str(&"x".repeat(3_000));
            }
            let c = vec![u8::try_from(i % 251).expect("a byte"); 40];
            vec![text(&b), SqliteValue::Blob(c.into())]
        },
        looks: &[
            "SELECT id, length(b) FROM t INDEXED BY t_b WHERE b >= 'b08990'",
            "SELECT count(*), sum(id) FROM t INDEXED BY t_c WHERE c > x'10'",
        ],
        foreign_keys: false,
    },
    Case {
        name: "foreign key",
        schema: "CREATE TABLE p(id INTEGER PRIMARY KEY); \
             INSERT INTO p VALUES(1), (2), (3), (4), (5), (6), (7), (8), (9); \
             CREATE TABLE t(id INTEGER PRIMARY KEY, p INT REFERENCES p(id), a INT); \
             CREATE INDEX t_p ON t(p)",
        columns: "(p, a)",
        row: |i| {
            let p = if i % 17 == 0 { 10 } else { i % 9 + 1 };
            vec![int(p), int(i)]
        },
        looks: &[
            "SELECT count(*), sum(id) FROM t INDEXED BY t_p WHERE p = 4",
            "SELECT count(*) FROM t INDEXED BY t_p WHERE p = 10",
        ],
        foreign_keys: true,
    },
];

enum Step {
    Sql(&'static str),
    /// That many further rows.
    Rows(i64),
}

/// Rows in autocommit, in a transaction with a savepoint rolled back over
/// some of them, in a transaction rolled back whole, and after a DELETE has
/// left room inside the leaves.
const SCRIPT: [Step; 17] = [
    Step::Rows(130),
    Step::Sql("BEGIN"),
    Step::Rows(1_500),
    Step::Sql("SAVEPOINT s"),
    Step::Rows(150),
    Step::Sql("ROLLBACK TO s"),
    Step::Rows(150),
    Step::Sql("RELEASE s"),
    Step::Sql("COMMIT"),
    Step::Sql("BEGIN"),
    Step::Rows(90),
    Step::Sql("ROLLBACK"),
    Step::Rows(60),
    Step::Sql("DELETE FROM t WHERE rowid % 3 = 0"),
    Step::Rows(60),
    Step::Sql("BEGIN"),
    Step::Rows(400),
];

fn insert_sql(case: &Case, values: &Row) -> String {
    let values: Vec<String> = values.iter().map(literal).collect();
    format!(
        "INSERT INTO t{} VALUES ({})",
        case.columns,
        values.join(", ")
    )
}

fn insert_template(case: &Case) -> String {
    let holes = vec!["?"; (case.row)(1).len()];
    format!(
        "INSERT INTO t{} VALUES ({})",
        case.columns,
        holes.join(", ")
    )
}

fn tag(value: &SqliteValue) -> String {
    match value {
        // Stock prints a REAL with another format than `{:?}`; the bits are
        // what both must agree on.
        SqliteValue::Float(x) => format!("real:{:016x}", x.to_bits()),
        other => literal(other),
    }
}

async fn ours_rows(conn: &Connection, sql: &str) -> String {
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}`: {e}"));
    rows.iter()
        .map(|row| row.values().iter().map(tag).collect::<Vec<_>>().join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> String {
    use rusqlite::types::ValueRef;
    let mut statement = conn
        .prepare_cached(sql)
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    let columns = statement.column_count();
    let rows = statement
        .query_map([], |row| {
            let mut line = Vec::with_capacity(columns);
            for i in 0..columns {
                line.push(tag(&match row.get_ref(i)? {
                    ValueRef::Null => SqliteValue::Null,
                    ValueRef::Integer(n) => int(n),
                    ValueRef::Real(x) => real(x),
                    ValueRef::Text(s) => text(&String::from_utf8_lossy(s)),
                    ValueRef::Blob(b) => SqliteValue::Blob(b.into()),
                }));
            }
            Ok(line.join("|"))
        })
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    rows.join(";")
}

/// What a statement did: its error, or how many rows it changed, and the
/// last rowid.
type Outcome = (String, i64);

struct Ours<'a> {
    conn: &'a Connection,
    way: Way,
    prepared: PreparedStatement<'a>,
}

impl Ours<'_> {
    async fn insert(&self, case: &Case, values: &Row) -> Outcome {
        let result = match self.way {
            Way::Prepared => self.prepared.execute_with_params(values).await,
            Way::Execute => self.conn.execute(&insert_sql(case, values)).await,
            Way::Query => {
                let sql = insert_sql(case, values);
                // `query` returns no count.
                self.conn.query(&sql).await.map(|_| 1)
            }
        };
        let outcome = match result {
            Ok(changed) => format!("changed {changed}"),
            Err(error) => error.to_string(),
        };
        (outcome, self.conn.last_insert_rowid())
    }
}

fn stock_insert(conn: &rusqlite::Connection, template: &str, values: &Row) -> Outcome {
    let mut statement = conn.prepare_cached(template).expect("stock prepares");
    let outcome =
        match statement.execute(rusqlite::params_from_iter(values.iter().map(stock_value))) {
            Ok(changed) => format!("changed {changed}"),
            Err(rusqlite::Error::SqliteFailure(_, Some(message))) => message,
            Err(error) => error.to_string(),
        };
    (outcome, conn.last_insert_rowid())
}

/// The cells of every b-tree of a database file but its schema, sorted within
/// each tree. Table interior cells and child pointers are left out: they say
/// where pages lie, which the engines may choose differently. So may they the
/// overflow page of a cell, whose number ends it.
fn stored_cells(path: &std::path::Path) -> Vec<(String, Vec<Vec<u8>>)> {
    let conn = rusqlite::Connection::open(path).expect("stock opens the file");
    assert!(
        stock_rows(&conn, "PRAGMA wal_checkpoint(TRUNCATE)").starts_with("0|"),
        "the log is checkpointed"
    );
    let roots: Vec<(String, u32)> = conn
        .prepare("SELECT name, rootpage FROM sqlite_schema WHERE rootpage > 0 ORDER BY name")
        .expect("schema")
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("schema rows")
        .collect::<rusqlite::Result<_>>()
        .expect("schema rows");
    drop(conn);
    let file = std::fs::read(path).expect("read the file");
    let page_size = match u16::from_be_bytes([file[16], file[17]]) {
        1 => 65_536,
        size => usize::from(size),
    };
    roots
        .into_iter()
        .map(|(name, root)| {
            let mut cells = Vec::new();
            let mut pages = vec![root];
            while let Some(number) = pages.pop() {
                let start = (usize::try_from(number).expect("page number") - 1) * page_size;
                read_page(&file[start..start + page_size], &mut cells, &mut pages);
            }
            cells.sort();
            (name, cells)
        })
        .collect()
}

fn read_page(page: &[u8], cells: &mut Vec<Vec<u8>>, children: &mut Vec<u32>) {
    let be16 = |at: usize| usize::from(u16::from_be_bytes([page[at], page[at + 1]]));
    let be32 = |at: usize| u32::from_be_bytes(page[at..at + 4].try_into().expect("four bytes"));
    let kind = page[0];
    let interior = matches!(kind, 0x02 | 0x05);
    let header = if interior { 12 } else { 8 };
    if interior {
        children.push(be32(8));
    }
    let varint = |at: usize| {
        let mut value = 0_usize;
        for length in 1..=9 {
            let byte = page[at + length - 1];
            if length == 9 {
                return ((value << 8) | usize::from(byte), 9);
            }
            value = (value << 7) | usize::from(byte & 0x7f);
            if byte & 0x80 == 0 {
                return (value, length);
            }
        }
        unreachable!("a varint has at most nine bytes")
    };
    for slot in 0..be16(3) {
        let mut at = be16(header + 2 * slot);
        if interior {
            children.push(be32(at));
            at += 4;
        }
        if kind == 0x05 {
            continue;
        }
        let start = at;
        let (payload, length) = varint(at);
        at += length;
        let max_local = if kind == 0x0d {
            at += varint(at).1;
            page.len() - 35
        } else {
            (page.len() - 12) * 64 / 255 - 23
        };
        let local = if payload <= max_local {
            payload
        } else {
            let min_local = (page.len() - 12) * 32 / 255 - 23;
            let fitted = min_local + (payload - min_local) % (page.len() - 4);
            if fitted <= max_local {
                fitted
            } else {
                min_local
            }
        };
        cells.push(page[start..at + local].to_vec());
    }
}

async fn compare(case: &Case, way: Way) {
    let what = format!("{}, {way:?}", case.name);
    let dir = tempfile::tempdir().expect("tempdir");
    let ours_path = dir.path().join("ours.db");
    let stock_path = dir.path().join("stock.db");
    let conn = Connection::open(ours_path.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    let stock = rusqlite::Connection::open(&stock_path).expect("stock opens");
    let foreign_keys = i32::from(case.foreign_keys);
    let settings = format!(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF; PRAGMA foreign_keys = {foreign_keys}"
    );
    conn.execute_batch(&settings).await.expect("settings");
    stock.execute_batch(&settings).expect("stock settings");
    conn.execute_batch(case.schema).await.expect("schema");
    stock.execute_batch(case.schema).expect("stock schema");

    let template = insert_template(case);
    let ours = Ours {
        conn: &conn,
        way,
        prepared: conn.prepare(&template).await.expect("prepare"),
    };
    reset_hot_path_profile();
    set_hot_path_profile_enabled(true);
    let (mut next, mut landed, mut refused) = (1, 0_u64, 0_u64);
    for step in &SCRIPT {
        let rows = match step {
            Step::Sql(sql) => {
                conn.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("{what}: `{sql}`: {e}"));
                stock.execute_batch(sql).expect("stock runs the step");
                continue;
            }
            Step::Rows(rows) => *rows,
        };
        for i in next..next + rows {
            let values = (case.row)(i);
            let expected = stock_insert(&stock, &template, &values);
            assert_eq!(
                ours.insert(case, &values).await,
                expected,
                "{what}: row {i}, {}",
                insert_sql(case, &values)
            );
            if expected.0.starts_with("changed") {
                landed += 1;
            } else {
                refused += 1;
            }
            if i % 61 == 0 {
                let counts = "SELECT changes(), total_changes(), last_insert_rowid()";
                for look in std::iter::once(&counts).chain(case.looks) {
                    assert_eq!(
                        ours_rows(&conn, look).await,
                        stock_rows(&stock, look),
                        "{what}: after row {i}, `{look}`"
                    );
                }
            }
        }
        next += rows;
    }
    set_hot_path_profile_enabled(false);
    let direct = hot_path_profile_snapshot().prepared_direct_insert_executions;
    // Non-vacuity. The exact routes are pinned below, on a table whose leaves
    // have room.
    if case.foreign_keys {
        assert_eq!(direct, 0, "{what}: a child row is checked by the program");
    } else {
        assert!(
            direct * 2 > landed,
            "{what}: {direct} of {landed} rows direct"
        );
    }
    let refuses = matches!(
        case.name,
        "unique keys" | "text primary key" | "foreign key"
    );
    assert_eq!(refused > 0, refuses, "{what}: {refused} rows refused");

    for end in ["COMMIT", "PRAGMA integrity_check"] {
        assert_eq!(
            ours_rows(&conn, end).await,
            stock_rows(&stock, end),
            "{what}: {end}"
        );
    }
    drop(ours);
    conn.close().await.expect("close");
    let reader = rusqlite::Connection::open(&ours_path).expect("stock opens our file");
    for look in [
        "PRAGMA integrity_check",
        "SELECT rowid, * FROM t ORDER BY rowid",
    ]
    .iter()
    .chain(case.looks)
    {
        assert_eq!(
            stock_rows(&reader, look),
            stock_rows(&stock, look),
            "{what}: stock reading our file, `{look}`"
        );
    }
    drop((reader, stock));
    let (ours, stock) = (stored_cells(&ours_path), stored_cells(&stock_path));
    for ((name, ours), (stock_name, stock)) in ours.iter().zip(&stock) {
        assert_eq!(name, stock_name, "{what}");
        assert_eq!(ours.len(), stock.len(), "{what}: cells of {name}");
        let other = ours.iter().zip(stock).find(|(a, b)| a != b);
        assert!(other.is_none(), "{what}: a cell of {name}: {other:02x?}");
    }
    assert_eq!(ours.len(), stock.len(), "{what}");
}

#[test]
fn indexed_inserts_match_stock_in_every_way_and_byte() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for case in &CASES {
            for way in WAYS {
                Box::pin(compare(case, way)).await;
            }
        }
    });
}

/// How many of these `rows` of `sql` ran on the direct route. The row before
/// them goes in too, uncounted.
async fn direct_rows(
    conn: &Connection,
    way: Way,
    sql: impl Fn(i64) -> String,
    rows: std::ops::RangeInclusive<i64>,
) -> u64 {
    // The first statement of a shape prepares it.
    conn.execute(&sql(rows.start() - 1))
        .await
        .expect("the shape's first row");
    direct_rows_of_known_shape(conn, way, sql, rows).await
}

/// [`direct_rows`] without the row before them.
async fn direct_rows_of_known_shape(
    conn: &Connection,
    way: Way,
    sql: impl Fn(i64) -> String,
    rows: std::ops::RangeInclusive<i64>,
) -> u64 {
    let prepared = conn.prepare(&sql(-1)).await.expect("prepare");
    reset_hot_path_profile();
    set_hot_path_profile_enabled(true);
    for i in rows {
        let result = match way {
            Way::Query => conn.query(&sql(i)).await.map(|_| ()),
            Way::Execute => conn.execute(&sql(i)).await.map(|_| ()),
            Way::Prepared => prepared
                .execute_with_params(&[int(100 + i), text(&format!("b{i}"))])
                .await
                .map(|_| ()),
        };
        result.unwrap_or_else(|e| panic!("{way:?} row {i}: {e}"));
    }
    set_hot_path_profile_enabled(false);
    hot_path_profile_snapshot().prepared_direct_insert_executions
}

/// The `i`th row of a two-column insert, or its template for `i < 0`.
fn two_column_row(head: &str, i: i64) -> String {
    if i < 0 {
        format!("{head} VALUES (?, ?)")
    } else {
        format!("{head} VALUES ({}, 'b{i}')", 100 + i)
    }
}

async fn file_with(dir: &tempfile::TempDir, name: &str, schema: &str) -> Connection {
    let path = dir.path().join(name);
    let conn = Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = OFF")
        .await
        .expect("settings");
    conn.execute_batch(schema).await.expect("schema");
    conn
}

#[test]
fn every_way_to_run_an_indexed_insert_takes_the_direct_row() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for (n, way) in WAYS.into_iter().enumerate() {
            for in_transaction in [false, true] {
                let conn = file_with(
                    &dir,
                    &format!("direct_{n}_{in_transaction}.db"),
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
                     CREATE INDEX t_a ON t(a); CREATE UNIQUE INDEX t_b ON t(b); \
                     INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'y'), (3, 'z')",
                )
                .await;
                if in_transaction {
                    conn.execute("BEGIN").await.expect("begin");
                }
                let row = |i| two_column_row("INSERT INTO t(a, b)", i);
                assert_eq!(
                    direct_rows(&conn, way, row, 1..=9).await,
                    9,
                    "{way:?}, in a transaction: {in_transaction}"
                );
                if in_transaction {
                    conn.execute("COMMIT").await.expect("commit");
                }
                assert_eq!(
                    ours_rows(
                        &conn,
                        "SELECT group_concat(id) FROM t INDEXED BY t_a WHERE a > 100"
                    )
                    .await,
                    "'5,6,7,8,9,10,11,12,13'"
                );
                assert_eq!(ours_rows(&conn, "PRAGMA integrity_check").await, "'ok'");
                conn.close().await.expect("close");
            }
        }
    });
}

#[test]
fn a_bulk_load_stays_on_the_direct_row() {
    // The pages that splits add belong to the transaction alone until it
    // commits, and are changed another way than the pages of the file.
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for way in WAYS {
            let name = format!("bulk_{way:?}.db");
            let conn = file_with(
                &dir,
                &name,
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
                 CREATE INDEX t_a ON t(a); CREATE UNIQUE INDEX t_b ON t(b)",
            )
            .await;
            let row = |i| two_column_row("INSERT INTO t(a, b)", i);
            conn.execute("BEGIN").await.expect("begin");
            let kept = direct_rows(&conn, way, row, 1..=1_999).await;
            conn.execute("SAVEPOINT s").await.expect("savepoint");
            let undone = direct_rows(&conn, way, row, 2_001..=3_999).await;
            conn.execute("ROLLBACK TO s").await.expect("rollback");
            // The keys just undone, which an entry left behind would refuse.
            let again = direct_rows(&conn, way, row, 2_001..=2_999).await;
            conn.execute("COMMIT").await.expect("commit");
            for (direct, rows) in [(kept, 1_999), (undone, 1_999), (again, 999)] {
                assert!(direct * 10 > rows * 9, "{way:?}: {direct} of {rows} rows");
            }
            conn.close().await.expect("close");

            let reader =
                rusqlite::Connection::open(dir.path().join(&name)).expect("stock opens our file");
            assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "'ok'");
            for look in [
                "SELECT count(*), sum(a), max(b) FROM t NOT INDEXED",
                "SELECT count(*), sum(a), max(b) FROM t INDEXED BY t_a WHERE a >= 0",
                "SELECT count(*), sum(a), max(b) FROM t INDEXED BY t_b WHERE b >= ''",
            ] {
                assert_eq!(stock_rows(&reader, look), "3000|4798500|'b999'", "{look}");
            }
        }
    });
}

#[test]
fn tables_and_statements_without_a_direct_row_run_their_program() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let cases = [
            (
                "partial index",
                "CREATE TABLE t(a INT, b TEXT); CREATE INDEX i ON t(a) WHERE a > 103",
                "INSERT INTO t(a, b)",
                "SELECT count(*) FROM t INDEXED BY i WHERE a > 103",
                "6",
            ),
            (
                "expression index",
                "CREATE TABLE t(a INT, b TEXT); CREATE INDEX i ON t(a * 2)",
                "INSERT INTO t(a, b)",
                "SELECT count(*) FROM t INDEXED BY i WHERE a * 2 > 206",
                "6",
            ),
            (
                "strict table",
                "CREATE TABLE t(a INT, b TEXT) STRICT; CREATE INDEX i ON t(a)",
                "INSERT INTO t(a, b)",
                "SELECT count(*) FROM t INDEXED BY i WHERE a > 103",
                "6",
            ),
            (
                "or replace",
                "CREATE TABLE t(a INT, b TEXT); CREATE UNIQUE INDEX i ON t(a)",
                "INSERT OR REPLACE INTO t(a, b)",
                "SELECT count(*) FROM t INDEXED BY i WHERE a > 103",
                "6",
            ),
        ];
        for (n, (name, schema, head, look, found)) in cases.into_iter().enumerate() {
            for way in WAYS {
                let conn = file_with(&dir, &format!("program_{n}_{way:?}.db"), schema).await;
                let row = |i| two_column_row(head, i);
                let direct = direct_rows(&conn, way, row, 1..=9).await;
                assert_eq!(direct, 0, "{name}, {way:?}");
                assert_eq!(ours_rows(&conn, look).await, found, "{name}, {way:?}");
                assert_eq!(ours_rows(&conn, "PRAGMA integrity_check").await, "'ok'");
                conn.close().await.expect("close");
            }
        }
    });
}

#[test]
fn two_writers_cannot_both_commit_one_unique_key() {
    // The second writer's transaction starts before the first one writes, so
    // it cannot see the first one's row; the index leaf both need must tell.
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for first_commits_first in [false, true] {
            let name = format!("unique_{first_commits_first}.db");
            let first = file_with(
                &dir,
                &name,
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
                 CREATE UNIQUE INDEX t_b ON t(b); \
                 INSERT INTO t(a, b) VALUES (1, 'a'), (2, 'm'), (3, 'z')",
            )
            .await;
            let path = dir.path().join(&name);
            let second = Connection::open(path.to_str().expect("utf-8 path"))
                .await
                .expect("open");
            for conn in [&first, &second] {
                // One thread drives both, so neither can wait for the other.
                conn.execute("PRAGMA busy_timeout = 0")
                    .await
                    .expect("busy_timeout");
                conn.execute("BEGIN").await.expect("begin");
                assert_eq!(ours_rows(conn, "SELECT count(*) FROM t").await, "3");
            }
            let sql = "INSERT INTO t(a, b) VALUES (?, ?)";
            let row = |a| [int(a), text("k")];
            let mut committed = 0;
            first
                .execute_with_params(sql, &row(10))
                .await
                .expect("the first row");
            if first_commits_first {
                first.execute("COMMIT").await.expect("the first commit");
                committed += 1;
            }
            let inserted = second.execute_with_params(sql, &row(20)).await;
            if inserted.is_ok() && second.execute("COMMIT").await.is_ok() {
                committed += 1;
            } else {
                // A refused COMMIT has ended the transaction already.
                let _ = second.execute("ROLLBACK").await;
            }
            if !first_commits_first && first.execute("COMMIT").await.is_ok() {
                committed += 1;
            }
            assert_eq!(committed, 1, "first commits first: {first_commits_first}");
            second.close().await.expect("close");
            first.close().await.expect("close");
            let reader = rusqlite::Connection::open(&path).expect("stock opens our file");
            assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "'ok'");
            assert_eq!(
                stock_rows(
                    &reader,
                    "SELECT count(*) FROM t INDEXED BY t_b WHERE b = 'k'"
                ),
                "1"
            );
        }
    });
}

/// Two connections with an open transaction each on a table of 3,000 rows,
/// whose keys leave [`LOW_KEYS`] and [`HIGH_KEYS`] empty.
///
/// The keys go in out of order, which leaves room in the leaves of the index.
/// A split would move rows to pages past the end of the file, and those are
/// the program's.
async fn two_open_writers(dir: &tempfile::TempDir, name: &str) -> (Connection, Connection) {
    let first = file_with(
        dir,
        name,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
         CREATE INDEX t_a ON t(a); \
         INSERT INTO t(a, b) WITH RECURSIVE g(v) AS (SELECT 1 UNION ALL \
         SELECT v + 1 FROM g WHERE v < 3000) \
         SELECT (v * 7919 % 3000 + 1) * 1000, 's' || v FROM g",
    )
    .await;
    let path = dir.path().join(name);
    let second = Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    for conn in [&first, &second] {
        // One thread drives both, so neither can wait for the other.
        conn.execute("PRAGMA busy_timeout = 0")
            .await
            .expect("busy_timeout");
        conn.execute("BEGIN").await.expect("begin");
    }
    (first, second)
}

/// The keys of [`two_column_row`], before the first key of the table.
const LOW_KEYS: &str = "SELECT count(*) FROM t INDEXED BY t_a WHERE a BETWEEN 1 AND 999";
/// Keys at the other end of the index.
const HIGH_KEYS: &str = "SELECT count(*) FROM t INDEXED BY t_a WHERE a BETWEEN 2999001 AND 2999999";

#[test]
fn two_writers_of_rows_in_one_index_leaf_both_commit() {
    // Both add to the last leaf of the table and to the first leaf of the
    // index. The first one's rows are direct, and those leaves are its own
    // until it commits. The second one's snapshot is older than that commit, so
    // the program writes its first row. That makes its versions of the leaves
    // its own, and its next rows are direct. Its COMMIT merges the leaves. It
    // must fail once each writer has read the range of keys the other one
    // writes to: no serial order of the two gives both of them an empty range.
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for both_look in [false, true] {
            let name = format!("one_leaf_{both_look}.db");
            let (first, second) = two_open_writers(&dir, &name).await;
            if both_look {
                for conn in [&first, &second] {
                    assert_eq!(ours_rows(conn, LOW_KEYS).await, "0");
                }
            }
            let row = |i| two_column_row("INSERT INTO t(a, b)", i);
            let direct = direct_rows(&first, Way::Prepared, row, 10..=12).await;
            assert_eq!(direct, 3, "look {both_look}: rows of the first writer");
            let beside = second.execute(&row(19)).await;
            assert!(
                matches!(beside, Err(FrankenError::Busy)),
                "look {both_look}: a row beside the first writer's: {beside:?}"
            );
            first.execute("COMMIT").await.expect("the first commit");
            for (rows, on_the_direct_route) in [(19..=19, 0), (20..=22, 3)] {
                let direct =
                    direct_rows_of_known_shape(&second, Way::Prepared, row, rows.clone()).await;
                assert_eq!(
                    direct, on_the_direct_route,
                    "look {both_look}: rows {rows:?} on an older snapshot"
                );
            }
            let refused = second.execute("COMMIT").await.is_err();
            assert_eq!(refused, both_look, "look {both_look}: the second commit");
            second.close().await.expect("close");
            first.close().await.expect("close");

            let reader =
                rusqlite::Connection::open(dir.path().join(&name)).expect("stock opens our file");
            assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "'ok'");
            // Each writer has four rows.
            let written = if both_look { "4" } else { "8" };
            assert_eq!(stock_rows(&reader, LOW_KEYS), written, "look {both_look}");
            let rows = "SELECT count(DISTINCT id) FROM t NOT INDEXED WHERE a BETWEEN 1 AND 999";
            assert_eq!(stock_rows(&reader, rows), written, "look {both_look}");
        }
    });
}

#[test]
fn a_direct_row_counts_for_what_another_transaction_has_read() {
    // One writer's rows are direct. The other one moves a row to the other end
    // of the index, and commits before or after those rows go in. They write no
    // page in common, so only what they have read can refuse a COMMIT: one of
    // the two must fail once each writer has read the range the other one
    // writes to, and none may fail otherwise.
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        for (both_look, rows_go_first) in
            [(false, true), (false, false), (true, true), (true, false)]
        {
            let case = format!("look {both_look}, rows first {rows_go_first}");
            let name = format!("two_ends_{both_look}_{rows_go_first}.db");
            let (inserter, mover) = two_open_writers(&dir, &name).await;
            // Each takes its snapshot here, by a row in a leaf neither writes.
            for conn in [&inserter, &mover] {
                assert_eq!(
                    ours_rows(conn, "SELECT a FROM t WHERE id = 1500").await,
                    "1501000"
                );
            }
            if both_look {
                assert_eq!(ours_rows(&inserter, HIGH_KEYS).await, "0");
                assert_eq!(ours_rows(&mover, LOW_KEYS).await, "0");
            }
            let row = |i| two_column_row("INSERT INTO t(a, b)", i);
            if rows_go_first {
                let direct = direct_rows(&inserter, Way::Prepared, row, 10..=12).await;
                assert_eq!(direct, 3, "{case}: rows of the inserter");
            }
            mover
                .execute("UPDATE t SET a = 2999500 WHERE id = 1")
                .await
                .expect("a row of other leaves");
            let is_moved = mover.execute("COMMIT").await.is_ok();
            if !rows_go_first {
                let direct = direct_rows(&inserter, Way::Prepared, row, 10..=12).await;
                assert_eq!(direct, 3, "{case}: rows of the inserter");
            }
            let is_inserted = inserter.execute("COMMIT").await.is_ok();
            assert!(
                (is_moved != is_inserted) == both_look && (is_moved || is_inserted),
                "{case}: moved {is_moved}, inserted {is_inserted}"
            );
            mover.close().await.expect("close");
            inserter.close().await.expect("close");

            let reader =
                rusqlite::Connection::open(dir.path().join(&name)).expect("stock opens our file");
            assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "'ok'");
            let inserted = if is_inserted { "4" } else { "0" };
            assert_eq!(stock_rows(&reader, LOW_KEYS), inserted, "{case}");
            let moved = if is_moved { "1" } else { "0" };
            assert_eq!(stock_rows(&reader, HIGH_KEYS), moved, "{case}");
        }
    });
}

#[test]
fn concurrent_writers_keep_every_row_they_committed() {
    // Two connections insert rows that name no rowid. Each batch is tried
    // again until it commits; every row is there once, under a rowid of its
    // own, and in both indexes.
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup = file_with(
            &dir,
            "writers.db",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); \
             CREATE INDEX t_a ON t(a); CREATE UNIQUE INDEX t_b ON t(b); \
             INSERT INTO t(a, b) WITH RECURSIVE g(v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM g \
             WHERE v < 3000) SELECT v * 7919 % 3000, 's' || v FROM g",
        )
        .await;
        setup.close().await.expect("close");
        let path = dir.path().join("writers.db");
        let mut writers = Vec::new();
        for _ in 0..2 {
            let writer = Connection::open(path.to_str().expect("utf-8 path"))
                .await
                .expect("open");
            writer
                .execute_batch("PRAGMA busy_timeout = 0; PRAGMA synchronous = OFF")
                .await
                .expect("settings");
            writers.push(writer);
        }
        let sql = "INSERT INTO t(a, b) VALUES (?, ?)";
        let batches = 60_i64;
        let mut tries = 0;
        for batch in 0..batches {
            let mut open = [true, true];
            while open.contains(&true) {
                tries += 1;
                assert!(tries < batches * 20, "the writers keep refusing each other");
                let mut running = open;
                for (writer, _) in writers.iter().zip(running).filter(|(_, runs)| *runs) {
                    writer.execute("BEGIN").await.expect("begin");
                }
                for row in 0..5 {
                    for (w, writer) in writers.iter().enumerate() {
                        if !running[w] {
                            continue;
                        }
                        let n = (batch * 2 + i64::try_from(w).expect("small")) * 5 + row;
                        let values = [int(n * 7_919 % 3_000), text(&format!("n{n}"))];
                        if writer.execute_with_params(sql, &values).await.is_err() {
                            // The refused statement leaves its transaction open
                            // and its page locks held: give them up now.
                            let _ = writer.execute("ROLLBACK").await;
                            running[w] = false;
                        }
                    }
                }
                for (w, writer) in writers.iter().enumerate() {
                    if !running[w] {
                        continue;
                    }
                    if writer.execute("COMMIT").await.is_ok() {
                        open[w] = false;
                    } else {
                        // A refused COMMIT has ended the transaction already.
                        let _ = writer.execute("ROLLBACK").await;
                    }
                }
            }
        }
        for writer in writers {
            writer.close().await.expect("close");
        }
        let reader = rusqlite::Connection::open(&path).expect("stock opens our file");
        assert_eq!(stock_rows(&reader, "PRAGMA integrity_check"), "'ok'");
        let rows = 3_000 + batches * 2 * 5;
        for look in [
            "SELECT count(*), count(DISTINCT id), count(DISTINCT b) FROM t",
            "SELECT count(*), count(DISTINCT id), count(DISTINCT b) FROM t INDEXED BY t_a WHERE a >= 0",
            "SELECT count(*), count(DISTINCT id), count(DISTINCT b) FROM t INDEXED BY t_b WHERE b >= ''",
        ] {
            assert_eq!(
                stock_rows(&reader, look),
                format!("{rows}|{rows}|{rows}"),
                "{look}"
            );
        }
    });
}
