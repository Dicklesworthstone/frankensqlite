//! bd-44403: sum(), total() and avg() answer as the pinned oracle (bundled
//! SQLite 3.54.1) does on every path that sums a column.
//!
//! Stock's `sumStep` keeps an exact INTEGER total until the first REAL input or
//! INTEGER overflow, then goes on with a Kahan-Babuska-Neumaier REAL total
//! entered from that exact prefix: an INTEGER beyond 2^52 is split so no low
//! bit is lost (9007199254740993 then 0.5 sums to 9007199254740994.0), and a
//! total that overflows to an infinity stays one (1e308 + 1e308 is Inf, where
//! a compensation that kept running would turn it into NaN). A NaN total, from
//! +Inf and -Inf inputs, is NULL. It sums in scan order, so an INTEGER prefix
//! that overflows raises "integer overflow" even when the whole total fits.
//!
//! The statements run on FrankenSQLite as one-shot queries and as prepared
//! statements queried twice, in memory and in a reopened file: aggregates over
//! a FROM subquery, GROUP BY, HAVING, a join, a correlated subquery, the
//! rowid-bucket GROUP BY, the top-category `GROUP BY ... ORDER BY ... LIMIT 1`
//! join, the grouped join count+sum, and the prepared `SELECT count(*),
//! sum(c)` fast path; the plain aggregates that already agreed are controls.
//! Then scripts of prepared inserts, updates and deletes interleave with
//! prepared count+sum reads, which FrankenSQLite answers from a cache it
//! adjusts per write: a REAL appended after 0.1, rows inserted before the last
//! rowid, and an update or delete that makes a rowid-ordered prefix overflow
//! while the total fits. Stock's answers are pinned.
//!
//! Not covered: window frames (stock's `sumInverse` makes a sliding frame's
//! answer depend on the rows that left it, where FrankenSQLite sums each frame
//! afresh) and the order of a covering-index scan.
//! Local-only target (no CI allowlist).

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use rusqlite::types::{Value as StockValue, ValueRef};

const OVERFLOW: &str = "ERR integer overflow";

const SETUP: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, g, v);",
    "INSERT INTO s(g, v) VALUES (1, 1e308), (1, 1e308), (2, -1e308), (2, -1e308), \
     (3, 1e308), (3, -1e308), (4, 9007199254740993), (4, 0.5), \
     (5, 9223372036854775807), (5, 9223372036854775807), (5, -1.5), (6, 9e999), \
     (6, -9e999), (7, 0.1), (7, 0.2), (7, 0.3), (8, 'x'), (8, 5);",
    "CREATE TABLE r(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO r VALUES (2, 1e308), (3, 1e308), (4, -1e308), (5, -1e308), \
     (6, 9007199254740993), (7, 0.5), (8, 0.1), (9, 0.2), (10, 9e999), (11, -9e999);",
    "CREATE TABLE p1(id INTEGER PRIMARY KEY, name TEXT NOT NULL, price, \
     category_id INTEGER NOT NULL);",
    "INSERT INTO p1 VALUES (1, 'a', 9007199254740992.0, 1), (2, 'b', 9007199254740993, 2), \
     (3, 'c', 0.5, 2);",
    "CREATE TABLE p2(id INTEGER PRIMARY KEY, name TEXT NOT NULL, price, \
     category_id INTEGER NOT NULL);",
    "INSERT INTO p2 VALUES (1, 'a', 5.0, 1), (2, 'b', 9e999, 2), (3, 'c', -9e999, 2);",
    "CREATE TABLE p3(id INTEGER PRIMARY KEY, name TEXT NOT NULL, price, \
     category_id INTEGER NOT NULL);",
    "INSERT INTO p3 VALUES (1, 'a', 5.0, 1), (2, 'b', 1e308, 2), (3, 'c', 1e308, 2);",
    "CREATE TABLE customers(id INTEGER PRIMARY KEY, name TEXT);",
    "INSERT INTO customers VALUES (1, 'alice'), (2, 'bob'), (3, 'carol');",
    "CREATE TABLE orders(id INTEGER PRIMARY KEY, customer_id INTEGER, amount);",
    "INSERT INTO orders VALUES (1, 1, 1e308), (2, 1, 1e308), (3, 2, 9007199254740993), \
     (4, 2, 0.5), (5, 3, 9e999), (6, 3, -9e999);",
    "CREATE INDEX orders_customer ON orders(customer_id);",
    "CREATE TABLE t8(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO t8 VALUES (1, 'x'), (2, 5), (3, 2.5);",
    "CREATE TABLE u(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO u VALUES (1, 9007199254740993), (2, 0.5);",
    "CREATE TABLE w(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO w VALUES (1, 9e999), (2, -9e999), (3, 1.0);",
    "CREATE TABLE o(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO o VALUES (1, 9223372036854775807), (2, 1), (3, -1);",
    "CREATE TABLE o2(id INTEGER PRIMARY KEY, v);",
    "INSERT INTO o2 VALUES (1, 9223372036854775807), (2, 1), (3, 0.5);",
];

/// A query with stock's answer (rows sorted), pinned so a moved oracle cannot
/// pass unnoticed.
struct Case {
    query: &'static str,
    pinned: &'static str,
}

const CASES: &[Case] = &[
    // FROM subquery: the interpreter's aggregate.
    Case {
        query: "SELECT total(v), sum(v), avg(v) FROM (SELECT 1e308 AS v UNION ALL SELECT 1e308)",
        pinned: "inf|inf|inf",
    },
    Case {
        query: "SELECT total(v), sum(v), avg(v) FROM (SELECT -1e308 AS v UNION ALL SELECT -1e308)",
        pinned: "-inf|-inf|-inf",
    },
    Case {
        query: "SELECT total(v), sum(v), avg(v) FROM (SELECT 9e999 AS v UNION ALL SELECT -9e999)",
        pinned: "NULL|NULL|NULL",
    },
    Case {
        query: "SELECT total(v), sum(v), avg(v) \
                FROM (SELECT 9007199254740993 AS v UNION ALL SELECT 0.5)",
        pinned: "9007199254740994.0|9007199254740994.0|4503599627370497.0",
    },
    Case {
        query: "SELECT g, total(v), sum(v), avg(v) FROM s GROUP BY g",
        pinned: "1|inf|inf|inf;2|-inf|-inf|-inf;3|0.0|0.0|0.0;\
                 4|9007199254740994.0|9007199254740994.0|4503599627370497.0;\
                 5|1.8446744073709552e19|1.8446744073709552e19|6.148914691236517e18;\
                 6|NULL|NULL|NULL;7|0.6|0.6|0.19999999999999998;8|5.0|5.0|2.5",
    },
    Case {
        query: "SELECT g FROM s GROUP BY g HAVING sum(v) > 1e300",
        pinned: "1",
    },
    Case {
        query: "SELECT g FROM s GROUP BY g HAVING total(v) < -1e300",
        pinned: "2",
    },
    Case {
        query: "SELECT g FROM s GROUP BY g HAVING sum(v) IS NULL",
        pinned: "6",
    },
    Case {
        query: "SELECT a.g, sum(b.v), total(b.v), avg(b.v) FROM s AS a JOIN s AS b \
                ON a.id = b.id GROUP BY a.g",
        pinned: "1|inf|inf|inf;2|-inf|-inf|-inf;3|0.0|0.0|0.0;\
                 4|9007199254740994.0|9007199254740994.0|4503599627370497.0;\
                 5|1.8446744073709552e19|1.8446744073709552e19|6.148914691236517e18;\
                 6|NULL|NULL|NULL;7|0.6|0.6|0.19999999999999998;8|5.0|5.0|2.5",
    },
    Case {
        query: "SELECT g, (SELECT sum(v) FROM s AS i WHERE i.g = o.g) \
                FROM (SELECT DISTINCT g FROM s) AS o",
        pinned: "1|inf;2|-inf;3|0.0;4|9007199254740994.0;5|1.8446744073709552e19;\
                 6|NULL;7|0.6;8|5.0",
    },
    // The VDBE aggregate (a control: it agreed before bd-44403).
    Case {
        query: "SELECT sum(v), total(v), avg(v) FROM s WHERE g = 1",
        pinned: "inf|inf|inf",
    },
    Case {
        query: "SELECT total(v), avg(v) FROM s WHERE g IN (6, 7)",
        pinned: "NULL|NULL",
    },
    // Empty input on the same one-shot path: total() is 0.0 and count() 0, so
    // the NaN NULL above cannot be had by dropping the empty-set defaults.
    Case {
        query: "SELECT total(v), count(v), count(*), sum(v), avg(v) FROM s WHERE g = 99",
        pinned: "0.0|0|0|NULL|NULL",
    },
    Case {
        query: "SELECT total(v), count(*) FROM s WHERE g IN (98, 99)",
        pinned: "0.0|0",
    },
    Case {
        query: "SELECT g, sum(v) FROM s WHERE g IN (6, 7) GROUP BY g",
        pinned: "6|NULL;7|0.6",
    },
    // The rowid-bucket GROUP BY scan.
    Case {
        query: "SELECT id / 2, sum(v) FROM r GROUP BY id / 2",
        pinned: "1|inf;2|-inf;3|9007199254740994.0;4|0.30000000000000004;5|NULL",
    },
    // The top-category join: the largest category total picks the rows.
    Case {
        query: "SELECT p.name, p.price FROM p1 p JOIN (SELECT category_id, SUM(price) AS total \
                FROM p1 GROUP BY category_id ORDER BY total DESC LIMIT 1) tc \
                ON p.category_id = tc.category_id",
        pinned: "'b'|9007199254740993;'c'|0.5",
    },
    Case {
        query: "WITH top_cats AS (SELECT category_id, SUM(price) AS total FROM p1 \
                GROUP BY category_id ORDER BY total DESC LIMIT 1) \
                SELECT p.name, p.price FROM p1 p JOIN top_cats tc \
                ON p.category_id = tc.category_id",
        pinned: "'b'|9007199254740993;'c'|0.5",
    },
    Case {
        query: "WITH top_cats AS (SELECT category_id, SUM(price) AS total FROM p2 \
                GROUP BY category_id ORDER BY total DESC LIMIT 1) \
                SELECT p.name, p.price FROM p2 p JOIN top_cats tc \
                ON p.category_id = tc.category_id",
        pinned: "'a'|5.0",
    },
    Case {
        query: "WITH top_cats AS (SELECT category_id, SUM(price) AS total FROM p3 \
                GROUP BY category_id ORDER BY total DESC LIMIT 1) \
                SELECT p.name, p.price FROM p3 p JOIN top_cats tc \
                ON p.category_id = tc.category_id",
        pinned: "'b'|1e308;'c'|1e308",
    },
    // The grouped join count+sum.
    Case {
        query: "SELECT c.name, COUNT(*), SUM(o.amount) FROM customers c JOIN orders o \
                ON o.customer_id = c.id GROUP BY c.name",
        pinned: "'alice'|2|inf;'bob'|2|9007199254740994.0;'carol'|2|NULL",
    },
    // The prepared count+sum fast path.
    Case {
        query: "SELECT count(*), sum(v) FROM t8",
        pinned: "3|7.5",
    },
    Case {
        query: "SELECT count(*), sum(v) FROM u",
        pinned: "2|9007199254740994.0",
    },
    Case {
        query: "SELECT count(*), sum(v) FROM w",
        pinned: "3|NULL",
    },
    Case {
        query: "SELECT count(*), sum(v) FROM o",
        pinned: OVERFLOW,
    },
    Case {
        query: "SELECT count(*), sum(v) FROM o2",
        pinned: "3|9.223372036854776e18",
    },
    Case {
        query: "SELECT count(*), sum(v) FROM r",
        pinned: "10|NULL",
    },
];

/// A value a script writes.
#[derive(Clone, Copy)]
enum Input {
    Int(i64),
    Real(f64),
    Text(&'static str),
    Null,
}

impl Input {
    fn frank(self) -> SqliteValue {
        match self {
            Self::Int(n) => SqliteValue::Integer(n),
            Self::Real(f) => SqliteValue::Float(f),
            Self::Text(text) => SqliteValue::Text(text.into()),
            Self::Null => SqliteValue::Null,
        }
    }

    fn stock(self) -> StockValue {
        match self {
            Self::Int(n) => StockValue::Integer(n),
            Self::Real(f) => StockValue::Real(f),
            Self::Text(text) => StockValue::Text(text.to_owned()),
            Self::Null => StockValue::Null,
        }
    }
}

/// A step of a script on `t(id INTEGER PRIMARY KEY, x)`.
enum Step {
    Insert(i64, Input),
    Update(i64, Input),
    Delete(i64),
    /// Run each of the script's reads; stock's answers, pinned.
    Read(&'static [&'static str]),
}

struct Script {
    name: &'static str,
    reads: &'static [&'static str],
    steps: &'static [Step],
}

const CREATE: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, x)";
const INSERT: &str = "INSERT INTO t VALUES (?1, ?2)";
const UPDATE: &str = "UPDATE t SET x = ?2 WHERE id = ?1";
const DELETE: &str = "DELETE FROM t WHERE id = ?1";
const SUMS: &[&str] = &[
    "SELECT count(*), sum(x) FROM t",
    "SELECT total(x), avg(x) FROM t",
];

const SCRIPTS: &[Script] = &[
    Script {
        name: "real_appended_after_real",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Real(0.1)),
            Step::Read(&["1|0.1", "0.1|0.1"]),
            Step::Insert(2, Input::Real(0.2)),
            Step::Insert(3, Input::Real(0.3)),
            // A plain running total reads 0.6000000000000001.
            Step::Read(&["3|0.6", "0.6|0.19999999999999998"]),
        ],
    },
    Script {
        name: "real_after_integer_beyond_2_53",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Int(9007199254740993)),
            Step::Read(&[
                "1|9007199254740993",
                "9007199254740992.0|9007199254740992.0",
            ]),
            Step::Insert(2, Input::Real(0.5)),
            Step::Read(&[
                "2|9007199254740994.0",
                "9007199254740994.0|4503599627370497.0",
            ]),
        ],
    },
    Script {
        name: "real_overflow_to_infinity",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Real(1e308)),
            Step::Read(&["1|1e308", "1e308|1e308"]),
            Step::Insert(2, Input::Real(1e308)),
            Step::Insert(3, Input::Real(1.0)),
            Step::Read(&["3|inf", "inf|inf"]),
            Step::Insert(4, Input::Real(f64::NEG_INFINITY)),
            Step::Read(&["4|NULL", "NULL|NULL"]),
        ],
    },
    Script {
        name: "delete_makes_a_prefix_overflow",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Int(i64::MAX - 1)),
            Step::Insert(2, Input::Int(-3)),
            Step::Insert(3, Input::Int(2)),
            Step::Insert(4, Input::Int(-2)),
            Step::Read(&[
                "4|9223372036854775803",
                "9.223372036854776e18|2.305843009213694e18",
            ]),
            // MAX - 1, 2, -2: the total fits, the first two do not.
            Step::Delete(2),
            Step::Read(&[OVERFLOW, "9.223372036854776e18|3.0744573456182584e18"]),
            Step::Delete(3),
            Step::Read(&[
                "2|9223372036854775804",
                "9.223372036854776e18|4.611686018427388e18",
            ]),
        ],
    },
    Script {
        name: "integer_inserted_before_the_last_rowid",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Int(i64::MAX)),
            Step::Insert(3, Input::Int(-10)),
            Step::Read(&[
                "2|9223372036854775797",
                "9.223372036854776e18|4.611686018427388e18",
            ]),
            // Rowid order is MAX, 5, -10: the first two overflow.
            Step::Insert(2, Input::Int(5)),
            Step::Read(&[OVERFLOW, "9.223372036854776e18|3.0744573456182584e18"]),
            Step::Delete(2),
            Step::Read(&[
                "2|9223372036854775797",
                "9.223372036854776e18|4.611686018427388e18",
            ]),
        ],
    },
    Script {
        name: "real_inserted_before_the_last_rowid",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Real(1e308)),
            Step::Insert(3, Input::Real(-1e308)),
            Step::Read(&["2|0.0", "0.0|0.0"]),
            // Rowid order is 1e308, 1e308, -1e308: Inf before the -1e308.
            Step::Insert(2, Input::Real(1e308)),
            Step::Read(&["3|inf", "inf|inf"]),
        ],
    },
    Script {
        name: "update_makes_a_prefix_overflow",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Int(i64::MAX - 1)),
            Step::Insert(2, Input::Int(-3)),
            Step::Insert(3, Input::Int(2)),
            Step::Insert(4, Input::Int(-2)),
            Step::Read(&[
                "4|9223372036854775803",
                "9.223372036854776e18|2.305843009213694e18",
            ]),
            // MAX - 1, 0, 2, -2: the total fits, the first three do not.
            Step::Update(2, Input::Int(0)),
            Step::Read(&[OVERFLOW, "9.223372036854776e18|2.305843009213694e18"]),
            Step::Update(2, Input::Int(-3)),
            Step::Read(&[
                "4|9223372036854775803",
                "9.223372036854776e18|2.305843009213694e18",
            ]),
            Step::Update(3, Input::Real(1.5)),
            Step::Read(&[
                "4|9.223372036854776e18",
                "9.223372036854776e18|2.305843009213694e18",
            ]),
        ],
    },
    Script {
        name: "text_values",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Text("7")),
            Step::Read(&["1|7", "7.0|7.0"]),
            Step::Insert(2, Input::Text("x")),
            Step::Read(&["2|7.0", "7.0|3.5"]),
            Step::Insert(3, Input::Int(5)),
            Step::Read(&["3|12.0", "12.0|4.0"]),
            Step::Delete(2),
            Step::Read(&["2|12", "12.0|6.0"]),
        ],
    },
    Script {
        name: "null_values",
        reads: SUMS,
        steps: &[
            Step::Insert(1, Input::Null),
            Step::Read(&["1|NULL", "0.0|NULL"]),
            Step::Insert(2, Input::Int(5)),
            Step::Read(&["2|5", "5.0|5.0"]),
            Step::Update(2, Input::Null),
            Step::Read(&["2|NULL", "0.0|NULL"]),
            Step::Delete(1),
            Step::Read(&["1|NULL", "0.0|NULL"]),
            Step::Delete(2),
            Step::Read(&["0|NULL", "0.0|NULL"]),
        ],
    },
    Script {
        name: "rowid_alias",
        reads: &["SELECT count(*), sum(id) FROM t"],
        steps: &[
            Step::Insert(10, Input::Int(1)),
            Step::Read(&["1|10"]),
            Step::Insert(3, Input::Int(1)),
            Step::Read(&["2|13"]),
            Step::Delete(10),
            Step::Read(&["1|3"]),
        ],
    },
];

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

fn render(mut rows: Vec<String>) -> String {
    rows.sort();
    rows.join(";")
}

fn frank_outcome(rows: fsqlite_error::Result<Vec<Row>>) -> String {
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
        ),
        Err(error) => format!("ERR {error}"),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, query: &str) -> String {
    let run = || -> rusqlite::Result<Vec<String>> {
        let mut statement = conn.prepare(query)?;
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
        Ok(rows) => render(rows),
        Err(rusqlite::Error::SqliteFailure(_, Some(message))) => format!("ERR {message}"),
        Err(error) => format!("ERR {error}"),
    }
}

/// The one-shot answer, then a prepared statement's first and second answer
/// (a statement that fails to prepare answers with that error each time).
async fn frank_outcomes(conn: &Connection, query: &str) -> [String; 3] {
    let direct = frank_outcome(conn.query(query).await);
    match conn.prepare(query).await {
        Ok(statement) => {
            let first = frank_outcome(statement.query().await);
            let second = frank_outcome(statement.query().await);
            [direct, first, second]
        }
        Err(error) => {
            let refused = format!("ERR {error}");
            [direct, refused.clone(), refused]
        }
    }
}

async fn setup_frank(conn: &Connection) {
    for sql in SETUP {
        conn.execute(sql)
            .await
            .unwrap_or_else(|error| panic!("setup `{sql}`: {error}"));
    }
}

fn note_case(
    failures: &mut Vec<String>,
    storage: &str,
    case: &Case,
    expected: &str,
    answers: [String; 3],
) {
    for (how, got) in ["query", "prepared", "prepared again"].iter().zip(answers) {
        if got != expected {
            failures.push(format!(
                "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                case.query
            ));
        }
    }
}

/// The script on FrankenSQLite: the reads are prepared before any write, as an
/// application that reuses them would, and each read runs prepared, then as a
/// one-shot query. Each answer comes with the step and query it answers.
async fn frank_script(conn: &Connection, script: &Script) -> Vec<(String, [String; 2])> {
    let name = script.name;
    conn.execute(CREATE)
        .await
        .unwrap_or_else(|error| panic!("{name}: create: {error}"));
    let mut reads = Vec::with_capacity(script.reads.len());
    for query in script.reads {
        reads.push(
            conn.prepare(query)
                .await
                .unwrap_or_else(|error| panic!("{name}: prepare `{query}`: {error}")),
        );
    }
    let insert = conn.prepare(INSERT).await.unwrap();
    let update = conn.prepare(UPDATE).await.unwrap();
    let delete = conn.prepare(DELETE).await.unwrap();
    let mut answers = Vec::new();
    for (index, step) in script.steps.iter().enumerate() {
        match *step {
            Step::Insert(id, value) => {
                insert
                    .execute_with_params(&[SqliteValue::Integer(id), value.frank()])
                    .await
                    .unwrap_or_else(|error| panic!("{name} step {index}: insert: {error}"));
            }
            Step::Update(id, value) => {
                update
                    .execute_with_params(&[SqliteValue::Integer(id), value.frank()])
                    .await
                    .unwrap_or_else(|error| panic!("{name} step {index}: update: {error}"));
            }
            Step::Delete(id) => {
                delete
                    .execute_with_params(&[SqliteValue::Integer(id)])
                    .await
                    .unwrap_or_else(|error| panic!("{name} step {index}: delete: {error}"));
            }
            Step::Read(_) => {
                for (query, statement) in script.reads.iter().zip(&reads) {
                    let prepared = frank_outcome(statement.query().await);
                    let direct = frank_outcome(conn.query(query).await);
                    answers.push((format!("{name} step {index} `{query}`"), [prepared, direct]));
                }
            }
        }
    }
    answers
}

/// Stock's answer to each read of the script, each checked against its pin.
fn stock_script(script: &Script) -> Vec<String> {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    stock.execute_batch(CREATE).unwrap();
    let mut answers = Vec::new();
    for (index, step) in script.steps.iter().enumerate() {
        match *step {
            Step::Insert(id, value) => {
                stock
                    .execute(INSERT, rusqlite::params![id, value.stock()])
                    .unwrap();
            }
            Step::Update(id, value) => {
                stock
                    .execute(UPDATE, rusqlite::params![id, value.stock()])
                    .unwrap();
            }
            Step::Delete(id) => {
                stock.execute(DELETE, [id]).unwrap();
            }
            Step::Read(pins) => {
                assert_eq!(
                    pins.len(),
                    script.reads.len(),
                    "{} step {index}",
                    script.name
                );
                for (query, pinned) in script.reads.iter().zip(pins) {
                    let answer = stock_outcome(&stock, query);
                    assert_eq!(
                        answer, *pinned,
                        "stock's answer to `{query}` at {} step {index} moved",
                        script.name
                    );
                    answers.push(answer);
                }
            }
        }
    }
    answers
}

#[test]
fn bd_44403_sum_total_avg_match_stock_on_every_query_path() {
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SETUP {
        stock.execute_batch(sql).unwrap();
    }
    let expected = CASES
        .iter()
        .map(|case| {
            let answer = stock_outcome(&stock, case.query);
            assert_eq!(
                answer, case.pinned,
                "stock's answer to `{}` moved",
                case.query
            );
            answer
        })
        .collect::<Vec<_>>();

    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("frank.db");
    let path = file.to_str().unwrap();
    let mut failures = Vec::new();
    asupersync::test_utils::run_test(|| async {
        let memory = Connection::open(":memory:").await.unwrap();
        setup_frank(&memory).await;
        for (case, expected) in CASES.iter().zip(&expected) {
            let answers = frank_outcomes(&memory, case.query).await;
            note_case(&mut failures, "memory", case, expected, answers);
        }
        {
            let conn = Connection::open(path).await.unwrap();
            setup_frank(&conn).await;
        }
        for (case, expected) in CASES.iter().zip(&expected) {
            // A fresh connection per case, so the storage paths answer rather
            // than a loaded memory mirror.
            let conn = Connection::open(path).await.unwrap();
            let answers = frank_outcomes(&conn, case.query).await;
            note_case(&mut failures, "file", case, expected, answers);
        }
    });
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn bd_44403_prepared_count_sum_follows_writes_like_stock() {
    let expected = SCRIPTS.iter().map(stock_script).collect::<Vec<_>>();
    let dir = tempfile::tempdir().unwrap();
    let mut failures = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for (script, expected) in SCRIPTS.iter().zip(&expected) {
            let file = dir.path().join(format!("{}.db", script.name));
            for (storage, path) in [("memory", ":memory:"), ("file", file.to_str().unwrap())] {
                let conn = Connection::open(path).await.unwrap();
                let answers = frank_script(&conn, script).await;
                assert_eq!(answers.len(), expected.len(), "{} reads", script.name);
                for ((label, got), expected) in answers.iter().zip(expected) {
                    for (how, got) in ["prepared", "query"].iter().zip(got) {
                        if got != expected {
                            failures.push(format!(
                                "{storage} {how} {label}: fsqlite {got} / stock {expected}"
                            ));
                        }
                    }
                }
            }
        }
    });
    assert!(
        failures.is_empty(),
        "{} disagreement(s) with stock:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
