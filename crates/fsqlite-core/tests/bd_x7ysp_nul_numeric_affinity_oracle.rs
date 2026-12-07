//! bd-x7ysp: SQLite reads a TEXT value's number as a C string, so the number
//! ends at the first NUL, while its exact-integer test (`sqlite3Atoi64`) reads
//! every byte and counts the NUL as text after the number.
//!
//! So `'7' || char(0)` stores 7 in INTEGER and NUMERIC columns and 7.0 in a
//! REAL one, is accepted by STRICT INTEGER / REAL columns and an INTEGER
//! PRIMARY KEY, matches 7 under numeric comparison affinity (with and without
//! an index), types REAL in arithmetic, and sums as INTEGER only where
//! `sqlite3RealSameAsInt` holds (|i| below 2^51). Negatives: text malformed
//! before the NUL, a leading NUL, TEXT affinity, an out-of-range integer and
//! non-ASCII spaces around a number (stock trims only ASCII spaces; the VDBE
//! comparison used Rust's Unicode `trim`) all stay unconverted.
//!
//! The oracle is the bundled SQLite (3.54.1) run live on a fresh database per
//! case; the answers of the sqlite3 3.54.1 shell are pinned. FrankenSQLite runs
//! each case one-shot and prepared, in memory and in a file. Local-only target
//! (no CI allowlist).

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const SETUP: &str = "CREATE TABLE t(i INTEGER, r REAL, n NUMERIC, x TEXT, b BLOB)";
const CMP: &[&str] = &["INSERT INTO t(i, x) VALUES (7, '7'), (8, '8')"];
const CMP_INDEXED: &[&str] = &[
    "INSERT INTO t(i, x) VALUES (7, '7'), (8, '8')",
    "CREATE INDEX ti ON t(i)",
];
const IPK: &[&str] = &[
    "CREATE TABLE u(k INTEGER PRIMARY KEY, v)",
    "INSERT INTO u VALUES ('5' || char(0), 'a')",
];

struct Case {
    /// Run after `SETUP`; each statement's outcome is part of the answer.
    setup: &'static [&'static str],
    query: &'static str,
    /// The setup outcomes, then the query's rows, as the sqlite3 3.54.1 shell
    /// answers (hunt/t196/x7ysp_pins.sql); a control character in a text value
    /// reads `<xx>`.
    pinned: &'static str,
}

const CASES: &[Case] = &[
    Case {
        setup: &[
            "INSERT INTO t VALUES ('7' || char(0), '7' || char(0), '7' || char(0), \
                  '7' || char(0), '7' || char(0))",
        ],
        query: "SELECT typeof(i), quote(i), typeof(r), quote(r), typeof(n), quote(n), \
                typeof(x), hex(x), typeof(b), hex(b) FROM t",
        pinned: "ok => integer|7|real|7.0|integer|7|text|3700|text|3700",
    },
    Case {
        setup: &[
            "INSERT INTO t(i, r, n) VALUES (' 8 ' || char(0), '7.5' || char(0) || 'z', \
             '1e2' || char(0))",
            "INSERT INTO t(i, r, n) VALUES ('9223372036854775807' || char(0), \
             '1.0' || char(0), '9007199254740993' || char(0))",
            "INSERT INTO t(i, r, n) VALUES ('-0' || char(0), \
             '-9223372036854775808' || char(0), '9007199254740993')",
        ],
        query: "SELECT typeof(i), quote(i), typeof(r), quote(r), typeof(n), quote(n) \
                FROM t ORDER BY rowid",
        pinned: "ok,ok,ok => integer|8|real|7.5|integer|100;\
                 real|9.2233720368547758e+18|real|1.0|integer|9007199254740992;\
                 integer|0|real|-9.2233720368547758e+18|integer|9007199254740993",
    },
    Case {
        // Not a number before the NUL: the text stays.
        setup: &[
            "INSERT INTO t(i, r, n) VALUES ('7abc' || char(0), char(0) || '7', \
                  ' ' || char(0) || '7')",
        ],
        query: "SELECT typeof(i), hex(i), typeof(r), hex(r), typeof(n), hex(n) FROM t",
        pinned: "ok => text|3761626300|text|0037|text|200037",
    },
    Case {
        setup: &[
            "CREATE TABLE s(i INTEGER, r REAL) STRICT",
            "INSERT INTO s VALUES ('7' || char(0), '7.5' || char(0))",
            "INSERT INTO s VALUES ('7x' || char(0), 1)",
        ],
        query: "SELECT typeof(i), quote(i), typeof(r), quote(r) FROM s",
        pinned: "ok,ok,ERR cannot store TEXT value in INTEGER column s.i => integer|7|real|7.5",
    },
    Case {
        setup: &[
            "CREATE TABLE u(k INTEGER PRIMARY KEY, v)",
            "INSERT INTO u VALUES ('5' || char(0), 'a')",
            "INSERT INTO u VALUES ('6x' || char(0), 'b')",
        ],
        query: "SELECT k, typeof(k), v FROM u",
        pinned: "ok,ok,ERR datatype mismatch => 5|integer|a",
    },
    Case {
        setup: IPK,
        query: "SELECT v FROM u WHERE k = '5' || char(0)",
        pinned: "ok,ok => a",
    },
    Case {
        setup: IPK,
        query: "SELECT v FROM u WHERE rowid = '5' || char(0)",
        pinned: "ok,ok => a",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i = '7' || char(0)",
        pinned: "ok => 1",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i IN ('7' || char(0), 'x')",
        pinned: "ok => 1",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i BETWEEN '6' || char(0) AND '7' || char(0)",
        pinned: "ok => 1",
    },
    Case {
        setup: CMP,
        query: "SELECT i FROM t WHERE i IN (SELECT '7' || char(0))",
        pinned: "ok => 7",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i = char(160) || '7'",
        pinned: "ok => 0",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i = '7' || char(160)",
        pinned: "ok => 0",
    },
    Case {
        // ASCII spaces, vertical tab included, do surround a number.
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i = char(11) || '7 '",
        pinned: "ok => 1",
    },
    Case {
        // TEXT affinity compares the bytes: '7' is not '7' || char(0).
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE x = '7' || char(0)",
        pinned: "ok => 0",
    },
    Case {
        setup: CMP,
        query: "SELECT count(*) FROM t WHERE i = char(0) || '7'",
        pinned: "ok => 0",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i = '7' || char(0)",
        pinned: "ok,ok => 1",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i IN ('7' || char(0), 'x')",
        pinned: "ok,ok => 1",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i > '7' || char(0)",
        pinned: "ok,ok => 1",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT i FROM t WHERE i IN (SELECT '7' || char(0))",
        pinned: "ok,ok => 7",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i = char(160) || '7'",
        pinned: "ok,ok => 0",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i IN (char(160) || '7')",
        pinned: "ok,ok => 0",
    },
    Case {
        setup: CMP_INDEXED,
        query: "SELECT count(*) FROM t WHERE i = char(11) || '7 '",
        pinned: "ok,ok => 1",
    },
    Case {
        // A whole number before a NUL is REAL in arithmetic; a malformed one,
        // a leading NUL and no NUL stay INTEGER.
        setup: &[],
        query: "SELECT typeof(('7' || char(0)) + 0), quote(('7' || char(0)) * 2), \
                typeof(('7' || char(0)) % 2), typeof(x'3700' + 0), \
                typeof(('7abc' || char(0)) + 0), typeof((char(0) || '7') + 0), \
                typeof(('7 ' || char(0)) - 1), typeof(('7' || char(0)) / 1), typeof('7' + 0)",
        pinned: " => real|14.0|real|real|integer|integer|real|real|integer",
    },
    Case {
        setup: &[],
        query: "SELECT typeof(sum('7' || char(0))), typeof(sum('2251799813685247' || char(0))), \
                typeof(sum('2251799813685248' || char(0))), \
                typeof(sum('-2251799813685248' || char(0))), \
                typeof(sum('-2251799813685249' || char(0))), typeof(sum('7')), \
                typeof(sum('7.0' || char(0))), typeof(sum('7abc' || char(0)))",
        pinned: " => integer|integer|real|integer|real|integer|real|real",
    },
    Case {
        setup: &["INSERT INTO t(x) VALUES ('7' || char(0)), ('8' || char(0))"],
        query: "SELECT typeof(sum(x)), sum(x), typeof(total(x)), avg(x) FROM t",
        pinned: "ok => integer|15|real|7.5",
    },
    Case {
        setup: &["INSERT INTO t(x) VALUES ('7' || char(0)), ('8' || char(0))"],
        query: "SELECT count(*), typeof(sum(x)), sum(x) FROM t GROUP BY i",
        pinned: "ok => 2|integer|15",
    },
];

/// Text with each control character spelled `<xx>`.
fn visible(text: &str) -> String {
    text.chars()
        .map(|c| {
            if c.is_control() {
                format!("<{:02x}>", u32::from(c))
            } else {
                c.to_string()
            }
        })
        .collect()
}

fn frank_text(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => visible(s.as_str()),
        SqliteValue::Blob(b) => format!("x{b:?}"),
    }
}

fn stock_text(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f:?}"),
        ValueRef::Text(t) => visible(&String::from_utf8_lossy(t)),
        ValueRef::Blob(b) => format!("x{b:?}"),
    }
}

fn frank_rows(rows: &[Row]) -> String {
    rows.iter()
        .map(|row| {
            row.values()
                .iter()
                .map(frank_text)
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect::<Vec<_>>()
        .join(";")
}

fn stock_query(conn: &rusqlite::Connection, query: &str) -> Result<String, rusqlite::Error> {
    let mut statement = conn.prepare(query)?;
    let columns = statement.column_count();
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        let fields = (0..columns)
            .map(|index| row.get_ref(index).map(stock_text))
            .collect::<Result<Vec<_>, _>>()?;
        out.push(fields.join("|"));
    }
    Ok(out.join(";"))
}

fn stock_outcome(case: &Case) -> String {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    conn.execute_batch(SETUP).unwrap();
    let setup = case
        .setup
        .iter()
        .map(|sql| match conn.execute(sql, []) {
            Ok(_) => "ok".to_owned(),
            Err(error) => format!("ERR {error}"),
        })
        .collect::<Vec<_>>()
        .join(",");
    let rows = stock_query(&conn, case.query).unwrap_or_else(|error| format!("ERR {error}"));
    format!("{setup} => {rows}")
}

async fn frank_outcome(conn: &Connection, case: &Case, prepared: bool) -> String {
    conn.execute(SETUP).await.unwrap();
    let mut setup = Vec::new();
    for sql in case.setup {
        setup.push(match conn.execute(sql).await {
            Ok(_) => "ok".to_owned(),
            Err(error) => format!("ERR {error}"),
        });
    }
    let rows = if prepared {
        match conn.prepare(case.query).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(case.query).await
    };
    let rows = rows.map_or_else(|error| format!("ERR {error}"), |rows| frank_rows(&rows));
    format!("{} => {rows}", setup.join(","))
}

#[test]
fn bd_x7ysp_numbers_end_at_the_first_nul_as_in_stock() {
    let expected = CASES
        .iter()
        .map(|case| {
            let answer = stock_outcome(case);
            assert_eq!(
                answer, case.pinned,
                "stock's answer to `{}` moved",
                case.query
            );
            answer
        })
        .collect::<Vec<_>>();

    let dir = tempfile::tempdir().unwrap();
    let mut failures = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for (index, (case, expected)) in CASES.iter().zip(&expected).enumerate() {
            for (how, prepared) in [("one-shot", false), ("prepared", true)] {
                let file = dir.path().join(format!("case{index}_{how}.db"));
                for (storage, path) in [("memory", ":memory:"), ("file", file.to_str().unwrap())] {
                    let conn = Connection::open(path).await.unwrap();
                    let got = frank_outcome(&conn, case, prepared).await;
                    if got != *expected {
                        failures.push(format!(
                            "{storage} {how} `{}`: fsqlite {got} / stock {expected}",
                            case.query
                        ));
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
