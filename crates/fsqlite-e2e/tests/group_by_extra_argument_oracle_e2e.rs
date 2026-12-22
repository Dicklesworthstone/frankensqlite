//! bd-7xuxu: a grouped aggregate's arguments after the first, against a live
//! stock-SQLite oracle (bundled rusqlite).
//!
//! The VDBE GROUP BY plan stored only an aggregate's first argument in its
//! sorter record and evaluated the rest at the step, after the sort, with no
//! row to read. So a column there stepped NULL: `json_group_object(k, v)`
//! gave every value null, and `group_concat(k, v)` / `string_agg(k, s)` lost a
//! separator taken from the row.
//!
//! Every statement runs first on a fresh database. A `:memory:` GROUP BY that
//! follows another read of its table can take the row-mirror evaluator, which
//! was right all along (json_aggregate_oracle_e2e passed that way).
//!
//! Negative cases a naive fix would fail: bare columns (`SELECT *`) stored
//! after the new sorter slots, a FILTER beside an extra argument, an extra
//! argument in HAVING, a covering index that holds every other value the
//! grouping reads, and the streaming equality seek and the IN probe on the
//! grouping index. Controls: literal and NULL separators, no separator and the
//! ungrouped aggregate, which were right before.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

type Rows = Vec<Vec<String>>;

/// `id` is the rowid (a plain key under WITHOUT ROWID), `g` the grouping
/// column, `k` a label, `v` a value and `s` a separator.
const SCHEMAS: &[(&str, &[&str])] = &[
    (
        "rowid",
        &["CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, v INTEGER, s TEXT)"],
    ),
    (
        "index",
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, v INTEGER, s TEXT)",
            "CREATE INDEX tg ON t(g)",
        ],
    ),
    (
        "covering",
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, v INTEGER, s TEXT)",
            "CREATE INDEX tgkv ON t(g, k, v)",
        ],
    ),
    (
        "without_rowid",
        &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, v INTEGER, s TEXT) WITHOUT ROWID",
        ],
    ),
];

/// Within each group `k` ascends with `id`, so a scan of the table, of either
/// index or of the WITHOUT ROWID key steps a group's rows in one order, and
/// stock gives one answer for all four schemas. In `u` a group's rows are
/// identical, so a bare column reads the same from any of them.
const SEED: &[&str] = &[
    "INSERT INTO t VALUES (1, 'a', 'p', 10, '+'), (2, 'a', 'q', 20, NULL), \
     (3, 'b', 'r', 30, '|'), (4, 'c', 's', NULL, '#'), (5, 'b', 't', 5, '/'), \
     (6, 'a', 'u', 35, '~'), (7, NULL, 'w', 7, '%')",
    "CREATE TABLE u(g TEXT, k TEXT, v INTEGER)",
    "INSERT INTO u VALUES ('a', 'p', 1), ('a', 'p', 1), ('b', 'q', 2), ('b', 'q', 2), \
     ('b', 'q', 2)",
];

/// An extra argument that reads the row. The last two ran correctly before the
/// fix, outside the VDBE grouping.
const ROW_QUERIES: &[&str] = &[
    "SELECT g, json_group_object(k, v) FROM t GROUP BY g ORDER BY g",
    "SELECT g, json_group_object(k, v) FROM t GROUP BY g",
    "SELECT json_group_object(k, v) FROM t WHERE g = 'a' GROUP BY NULL",
    "SELECT g, group_concat(k, v) FROM t GROUP BY g ORDER BY g",
    "SELECT g, group_concat(id, k) FROM t GROUP BY g ORDER BY g",
    "SELECT g, string_agg(k, s) FROM t GROUP BY g ORDER BY g",
    "SELECT g, group_concat(v, k || '-') FROM t GROUP BY g ORDER BY g",
    "SELECT g, json(jsonb_group_object(k, v)) FROM t GROUP BY g ORDER BY g",
    "SELECT lower(g), json_group_object(k, v) FROM t GROUP BY lower(g) ORDER BY 1",
];

/// Shapes that move the sorter layout or the row source: bare columns stored
/// after the extra arguments, FILTER slots beside them, an aggregate in HAVING,
/// and the streaming and seeking index plans.
const LAYOUT_QUERIES: &[&str] = &[
    "SELECT *, group_concat(k, v) FROM u GROUP BY g ORDER BY g",
    "SELECT g, json_group_object(k, v + 1) FILTER (WHERE v > 10), count(*), \
     group_concat(k, s) FILTER (WHERE s IS NOT NULL) FROM t GROUP BY g ORDER BY g",
    "SELECT g, group_concat(k, v), json_group_object(k, id), sum(v) FROM t GROUP BY g \
     HAVING group_concat(k, s) IS NOT NULL ORDER BY g",
    "SELECT g, group_concat(k, v) FROM t WHERE g = 'a' GROUP BY g",
    "SELECT g, json_group_object(k, v) FROM t WHERE g IN ('a', 'b') GROUP BY g ORDER BY g",
];

/// Controls, right before the fix.
const CONTROL_QUERIES: &[&str] = &[
    "SELECT g, group_concat(k, ',') FROM t GROUP BY g ORDER BY g",
    "SELECT g, group_concat(k, NULL) FROM t GROUP BY g ORDER BY g",
    "SELECT g, group_concat(k) FROM t GROUP BY g ORDER BY g",
    "SELECT group_concat(k, v), json_group_object(k, v) FROM t WHERE g = 'a'",
];

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

fn stock_open(schema: &[&str]) -> rusqlite::Connection {
    let db = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in schema.iter().chain(SEED) {
        db.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    }
    db
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Rows {
    let mut statement = db
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"))
        .collect::<rusqlite::Result<Rows>>()
        .unwrap_or_else(|e| panic!("stock rows `{sql}`: {e}"))
}

/// The rows of `sql` as the first read of a fresh fsqlite database.
async fn frank_first_read(path: String, schema: &[&str], sql: &str, label: &str) -> Rows {
    let conn = Connection::open(path)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}"));
    for statement in schema.iter().chain(SEED) {
        conn.execute(statement)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite `{statement}`: {e}"));
    }
    let rows = conn
        .query(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
    rows
}

/// Run every query, each on a fresh database per schema and lane, against stock.
fn assert_queries_match_stock(queries: &[&str]) {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (schema, schema_sql) in SCHEMAS {
            let stock = stock_open(schema_sql);
            for query in queries {
                let expected = stock_rows(&stock, query);
                for lane in ["memory", "file"] {
                    case += 1;
                    let path = if lane == "memory" {
                        ":memory:".to_owned()
                    } else {
                        dir.path()
                            .join(format!("c{case}.db"))
                            .to_string_lossy()
                            .into_owned()
                    };
                    let label = format!("{lane}/{schema}");
                    let actual = frank_first_read(path, schema_sql, query, &label).await;
                    assert_eq!(actual, expected, "[{label}] {query}");
                }
            }
        }
    });
}

#[test]
fn row_reading_extra_arguments_match_stock() {
    // Stock premises: the values and separators come from the rows.
    let stock = stock_open(SCHEMAS[0].1);
    assert_eq!(
        stock_rows(&stock, ROW_QUERIES[0])[1],
        ["text:a", r#"text:{"p":10,"q":20,"u":35}"#],
        "stock premise: json_group_object takes each row's value"
    );
    assert_eq!(
        stock_rows(&stock, ROW_QUERIES[3])[1],
        ["text:a", "text:p20q35u"],
        "stock premise: group_concat takes each row's separator"
    );
    assert_queries_match_stock(ROW_QUERIES);
}

#[test]
fn sorter_layout_and_row_source_shapes_match_stock() {
    // Stock premise: the bare columns and the separators both come through.
    let stock = stock_open(SCHEMAS[0].1);
    assert_eq!(
        stock_rows(&stock, LAYOUT_QUERIES[0]),
        [
            ["text:a", "text:p", "int:1", "text:p1p"],
            ["text:b", "text:q", "int:2", "text:q2q2q"],
        ],
        "stock premise: bare columns and row separators"
    );
    assert_queries_match_stock(LAYOUT_QUERIES);
}

#[test]
fn row_independent_extra_argument_controls_match_stock() {
    assert_queries_match_stock(CONTROL_QUERIES);
}
