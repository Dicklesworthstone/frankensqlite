//! bd-f69s7: SQLite's JSON functions take a JSON text, PATH or indent
//! argument with `sqlite3_value_text` and parse it as a C string, so it ends
//! at the first NUL; a BLOB that is not JSONB is read the same way. JSON
//! values (`json_quote`, `json_array`, `json_object` labels, `json_set`'s new
//! values) keep every byte.
//!
//! Covered: json, jsonb, json_valid (flags 1 and 8), json_type,
//! json_extract, `->` / `->>` (full and abbreviated paths), json_array_length
//! (scalar and in a grouped result), json_set / json_insert / json_replace /
//! json_remove / json_patch, json_pretty's indent, json_each / json_tree (input,
//! PATH and the hidden `json` and `root` columns), BLOB input and a BLOB path,
//! and a bad path cut at its NUL. Negatives: a NUL inside a string or before
//! the document or a value leaves it malformed; values keep their NUL.
//!
//! The oracle is the bundled SQLite (3.54.1) run live on a fresh database per
//! case; the answers of the sqlite3 3.54.1 shell are pinned
//! (hunt/t196/f69s7_pins.sql). FrankenSQLite runs each case one-shot and
//! prepared, in memory and in a file. Local-only target (no CI allowlist).

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

struct Case {
    /// Each statement's outcome is part of the answer.
    setup: &'static [&'static str],
    query: &'static str,
    /// The setup outcomes, then the query's rows; a control character in a
    /// text value reads `<xx>`.
    pinned: &'static str,
}

const CASES: &[Case] = &[
    Case {
        setup: &[],
        query: r#"SELECT json_valid('[1]' || char(0) || 'junk'), json('[1]' || char(0) || 'junk'),
                  json_extract('{"a":2}' || char(0) || '}}', '$.a'),
                  json_type('3' || char(0) || 'x')"#,
        pinned: " => 1|[1]|2|integer",
    },
    Case {
        setup: &[],
        query: "SELECT json_array_length('[1,2]' || char(0) || ',3]'),
                (SELECT count(*) FROM json_each('[1,2]' || char(0) || 'x'))",
        pinned: " => 2|2",
    },
    Case {
        setup: &[],
        query: r#"SELECT json_extract('[1]', '$[0]' || char(0) || 'zz'),
                  json_extract('{"a":1}', '$.a' || char(0) || '.b')"#,
        pinned: " => 1|1",
    },
    Case {
        setup: &[],
        query: "SELECT json_set('{}', '$.a' || char(0), 5),
                json_insert('[1]', '$[#]' || char(0) || 'q', 2)",
        pinned: r#" => {"a":5}|[1,2]"#,
    },
    Case {
        setup: &[],
        query: r#"SELECT json_valid('{"a":1}' || char(0) || '  '), json_valid('  [1]  ' || char(0)),
                  json_valid('[1]' || char(0), 1), json_valid('[1]' || char(0), 8)"#,
        pinned: " => 1|1|1|0",
    },
    Case {
        setup: &[],
        query: "SELECT json FROM json_each('[1]' || char(0) || 'x')",
        pinned: " => [1]",
    },
    Case {
        setup: &[],
        query: "SELECT hex(json), root FROM json_each('[1]' || char(0) || 'x', '$' || char(0) || 'q')",
        pinned: " => 5B315D|$",
    },
    Case {
        setup: &[],
        query: r#"SELECT '{"a":1}' -> ('$.a' || char(0) || 'x'), '{"a":1}' ->> ('a' || char(0) || 'x'),
                  '[5,6]' -> ('[1]' || char(0)), '{"a":1}' ->> ('a' || char(0))"#,
        pinned: " => 1|1|6|1",
    },
    Case {
        // The document ends at its NUL, and what is selected keeps its spelling.
        setup: &[],
        query: r#"SELECT ('{"a":1E+2}' || char(0) || 'x') -> 'a',
                  ('{"a":[1, 2]}' || char(0) || '}') -> '$.a', ('{"a":"b"}' || char(0)) ->> 'a'"#,
        pinned: " => 1E+2|[1,2]|b",
    },
    Case {
        setup: &[],
        query: r#"SELECT json_extract('{"a":1E+2,"b":"\u0074"}' || char(0) || 'x', '$.a', '$.b', '$.c')"#,
        pinned: r#" => [1E+2,"\u0074",null]"#,
    },
    Case {
        // JSON5 before the NUL.
        setup: &[],
        query: "SELECT json_extract('{a:1E+2,b:[0x10]}' || char(0) || 'x', '$.a', '$.b'),
                json_type('{a:1.5}' || char(0) || 'x', '$.a')",
        pinned: " => [1E+2,[16]]|real",
    },
    Case {
        setup: &[],
        query: "SELECT json_type('[1' || char(0) || ']')",
        pinned: " => ERR malformed JSON",
    },
    Case {
        setup: &[],
        query: "SELECT json_pretty('[1]', ' ' || char(0) || 'zz')",
        pinned: " => [<0a> 1<0a>]",
    },
    Case {
        setup: &[],
        query: r#"SELECT json_patch('{"a":1}' || char(0) || 'x', '{"b":2}' || char(0) || '}')"#,
        pinned: r#" => {"a":1,"b":2}"#,
    },
    Case {
        setup: &[],
        query: "SELECT json_remove('[1,2]' || char(0), '$[0]' || char(0) || 'q')",
        pinned: " => [2]",
    },
    Case {
        setup: &[],
        query: "SELECT hex(jsonb('[7]' || char(0) || 'zz')),
                json_extract(jsonb('[7]' || char(0) || 'zz'), '$[0]')",
        pinned: " => 2B1337|7",
    },
    Case {
        setup: &[],
        query: r#"SELECT path, key FROM json_tree('{"a":[1]}' || char(0) || 'x', '$.a' || char(0) || 'q')"#,
        pinned: " => $|a;$.a|0",
    },
    Case {
        setup: &[],
        query: r#"SELECT key, value FROM json_each('{"a":1,"b":2}', '$' || char(0) || '.a')"#,
        pinned: " => a|1;b|2",
    },
    Case {
        // A BLOB that is not JSONB is JSON text up to its NUL.
        setup: &[],
        query: "SELECT json_extract(x'5B315D00', '$[0]')",
        pinned: " => 1",
    },
    Case {
        setup: &[],
        query: "SELECT json_valid(x'5B315D0078'), json_valid(x'5B315D00')",
        pinned: " => 1|1",
    },
    Case {
        setup: &[],
        query: "SELECT json_extract('[1]', x'245B305D00')",
        pinned: " => 1",
    },
    Case {
        // The path is '$[0': the bytes after the NUL never reach the parser.
        setup: &[],
        query: "SELECT json_extract('[1]', '$[0' || char(0) || ']')",
        pinned: " => ERR bad JSON path: '$[0'",
    },
    Case {
        // json_set's new value keeps its NUL.
        setup: &[],
        query: r#"SELECT json_replace('{"a":1}' || char(0), '$.a' || char(0) || 'z', 9),
                  json_set('[1]' || char(0) || 'x', '$[0]', 'a' || char(0) || 'b')"#,
        pinned: r#" => {"a":9}|["a\u0000b"]"#,
    },
    Case {
        setup: &[],
        query: r#"SELECT json_type('{"a":[1]}' || char(0), '$.a' || char(0) || '[0]'),
                  json_array_length('[1,2]' || char(0), '$' || char(0) || '[0]')"#,
        pinned: " => array|2",
    },
    Case {
        setup: &[],
        query: r#"SELECT json_object('a', json('[1]' || char(0) || 'x')),
                  json_array(json('{"b":2}' || char(0)))"#,
        pinned: r#" => {"a":[1]}|[{"b":2}]"#,
    },
    Case {
        setup: &[],
        query: "SELECT json_quote(json('[1]' || char(0))),
                json_insert('{}', '$.k', json('[3]' || char(0) || 'y'))",
        pinned: r#" => [1]|{"k":[3]}"#,
    },
    Case {
        // Cut at the NUL, each document is malformed.
        setup: &[],
        query: r#"SELECT json_valid('"a' || char(0) || 'b"'), json_valid(char(0) || '[1]'),
                  json_valid('[1,' || char(0) || '2]')"#,
        pinned: " => 0|0|0",
    },
    Case {
        // Values are not JSON text: their NUL is escaped, not cut.
        setup: &[],
        query: "SELECT json_quote('a' || char(0)), json_array('a' || char(0) || 'b'),
                json_object('k' || char(0) || 'x', 1)",
        pinned: r#" => "a\u0000"|["a\u0000b"]|{"k\u0000x":1}"#,
    },
    Case {
        setup: &[],
        query: "SELECT json(char(0) || '[1]')",
        pinned: " => ERR malformed JSON",
    },
    Case {
        setup: &[
            "CREATE TABLE j(g INTEGER, x TEXT)",
            "INSERT INTO j VALUES (1, '[1,2]' || char(0) || 'x')",
        ],
        query: "SELECT g, json_array_length(max(x)), json_valid(max(x)) FROM j GROUP BY g",
        pinned: "ok,ok => 1|2|1",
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
fn bd_f69s7_json_arguments_end_at_the_first_nul_as_in_stock() {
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
