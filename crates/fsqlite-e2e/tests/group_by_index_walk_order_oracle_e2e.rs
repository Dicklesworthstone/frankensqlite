//! bd-af27p: the order a GROUP BY reads its rows in, against a live
//! stock-SQLite oracle (bundled rusqlite).
//!
//! With no WHERE, stock answers a GROUP BY by walking the index its planner
//! prefers among those whose order groups the keys, backward when the ORDER BY
//! needs it, and the walk's order shows: in the order of the groups, in the row
//! a bare column reads, and in the order group_concat / json_group_array step
//! their rows. fsqlite scanned the table and sorted on the GROUP BY keys in
//! clause order, every key ascending unless the ORDER BY said otherwise, and
//! where it did walk an index (a covering one, under a LIMIT) it took the
//! first in creation order. The rows were right; their order was not.
//!
//! Every statement runs first on a fresh database. A `:memory:` GROUP BY that
//! follows another read of its table can take the row-mirror evaluator, which
//! this bead leaves alone, and WITHOUT ROWID tables are out of its scope.
//!
//! Negative cases a naive fix would fail: the narrower of two indexes and the
//! newest of two that tie, whatever their creation order; a sort-only key
//! under its index collation; bare columns, FILTER, rowid and extra-argument
//! slots after the sort-only keys; the hash-groupable aggregate list over a
//! permuted and a DESC index; and the LIMIT walk. Controls, where stock sorts
//! in clause order: a NOCASE, a partial and an expression index, and the plain
//! table.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

type Rows = Vec<Vec<String>>;

const TABLE: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, v INTEGER, s TEXT)";

/// `TABLE` with a VIRTUAL generated column, whose value no record holds.
const GENERATED_TABLE: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, k TEXT, \
                               v INTEGER, s TEXT, kv TEXT AS (k || v))";

/// Schemas whose index stock walks.
const WALK_SCHEMAS: &[(&str, &[&str])] = &[
    (
        "generated",
        &[GENERATED_TABLE, "CREATE INDEX tgv ON t(g, v)"],
    ),
    ("permuted", &[TABLE, "CREATE INDEX tvg ON t(v, g)"]),
    ("desc", &[TABLE, "CREATE INDEX tgd ON t(g DESC)"]),
    ("trailing", &[TABLE, "CREATE INDEX tgv ON t(g, v)"]),
    (
        "trailing_desc",
        &[TABLE, "CREATE INDEX tgvd ON t(g, v DESC)"],
    ),
    (
        "collated_trailing",
        &[TABLE, "CREATE INDEX tgk ON t(g, k COLLATE NOCASE)"],
    ),
    (
        "narrower_newest",
        &[
            TABLE,
            "CREATE INDEX tgv ON t(g, v)",
            "CREATE INDEX tg ON t(g)",
        ],
    ),
    (
        "narrower_oldest",
        &[
            TABLE,
            "CREATE INDEX tg ON t(g)",
            "CREATE INDEX tgv ON t(g, v)",
        ],
    ),
    (
        "tie",
        &[
            TABLE,
            "CREATE INDEX tgv ON t(g, v)",
            "CREATE INDEX tvg ON t(v, g)",
        ],
    ),
    (
        "tie_reversed",
        &[
            TABLE,
            "CREATE INDEX tvg ON t(v, g)",
            "CREATE INDEX tgv ON t(g, v)",
        ],
    ),
];

/// Controls: stock sorts in clause order, and so must fsqlite.
const SORT_SCHEMAS: &[(&str, &[&str])] = &[
    ("rowid", &[TABLE]),
    ("generated", &[GENERATED_TABLE]),
    (
        "nocase_index",
        &[TABLE, "CREATE INDEX tgn ON t(g COLLATE NOCASE)"],
    ),
    (
        "partial_index",
        &[TABLE, "CREATE INDEX tgp ON t(g) WHERE v > 0"],
    ),
    (
        "expression_index",
        &[TABLE, "CREATE INDEX tge ON t(lower(g))"],
    ),
];

/// Group `a` reads its labels `p`, `Q`, `O` in rowid order, `O`, `Q`, `p` in
/// BINARY order and `O`, `p`, `Q` under NOCASE; group `b` reads `r`, `t` in
/// rowid order and `t`, `r` in `v` order.
const SEED: &[&str] = &[
    "INSERT INTO t VALUES (1, 'a', 'p', 10, '+'), (2, 'a', 'Q', 20, NULL), \
     (3, 'b', 'r', 30, '|'), (4, 'c', 's', NULL, '#'), (5, 'b', 't', 5, '/'), \
     (6, 'a', 'O', 35, '~'), (7, NULL, 'w', 7, '%'), (8, 'B', 'x', 30, '^')",
];

/// Shapes whose answer shows the order the rows are read in.
const ORDER_QUERIES: &[&str] = &[
    "SELECT g, v, k FROM t GROUP BY g, v",
    "SELECT g, group_concat(k), count(*) FROM t GROUP BY g",
    "SELECT g, k FROM t GROUP BY g",
    "SELECT g, group_concat(k) FROM t GROUP BY g ORDER BY g DESC",
    "SELECT g, json_group_array(v) FROM t GROUP BY g",
    "SELECT g, string_agg(k, '-') FROM t GROUP BY g HAVING count(*) > 1",
    "SELECT g, group_concat(k) FROM t GROUP BY g LIMIT 3",
    "SELECT g, v, count(*) FROM t GROUP BY g, v",
    "SELECT g, v, count(*) FROM t GROUP BY g, v LIMIT 20",
];

/// Shapes that move the sorter layout behind the sort-only keys, and the
/// aggregate list the hash grouping admits.
const LAYOUT_QUERIES: &[&str] = &[
    "SELECT *, count(*) FROM t GROUP BY g",
    "SELECT g, group_concat(k) FILTER (WHERE v > 5), sum(id), max(v) FROM t GROUP BY g",
    "SELECT g, group_concat(k, s), group_concat(id, k) FROM t GROUP BY g",
    "SELECT g, count(*), sum(v) FROM t GROUP BY g",
    "SELECT g, v, count(*), sum(id) FROM t GROUP BY g, v",
    "SELECT v, g, count(*), total(v) FROM t GROUP BY v, g",
];

/// Bare columns beside aggregates: read from the group's first row in the
/// order of the walk, or from the row the last min() or max() picks.
const BARE_COLUMN_QUERIES: &[&str] = &[
    "SELECT * FROM t GROUP BY g",
    "SELECT g, k, rowid, count(*) FROM t GROUP BY g",
    "SELECT g, k, s, sum(v) FROM t GROUP BY g HAVING count(*) > 1",
    "SELECT *, max(v) FROM t GROUP BY g",
    "SELECT *, max(v), min(v) FROM t GROUP BY g",
    "SELECT *, min(v), max(v) FROM t GROUP BY g",
    "SELECT *, max(v) FILTER (WHERE v < 20), count(*) FROM t GROUP BY g",
    "SELECT g, k, max(v) FROM t GROUP BY g",
    "SELECT g, k FROM t GROUP BY g HAVING max(v) > 6",
];

/// Bare columns inside an expression or in HAVING, which the row evaluator
/// answers. It reads the right row but returns the groups in ascending key
/// order, so the `desc` schema, whose groups stock returns descending, is left
/// out: bd-6mu9l tracks that order.
const EVALUATED_BARE_COLUMN_QUERIES: &[&str] = &[
    "SELECT g, k AS label, max(v) FROM t GROUP BY g HAVING label <> 'x'",
    "SELECT g, k || max(v) FROM t GROUP BY g HAVING count(*) > 1",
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

/// The labels column of the row whose first column is `group`.
fn group_cell(rows: &Rows, group: &str, column: usize) -> String {
    rows.iter()
        .find(|row| row[0] == group)
        .unwrap_or_else(|| panic!("no group {group} in {rows:?}"))[column]
        .clone()
}

/// The label `k` of group `b` in the rows of a `SELECT *` over `t`.
fn group_cell_of(rows: &Rows) -> String {
    rows.iter()
        .find(|row| row[1] == "text:b")
        .unwrap_or_else(|| panic!("no group b in {rows:?}"))[2]
        .clone()
}

fn first_column(rows: &Rows) -> Vec<String> {
    rows.iter().map(|row| row[0].clone()).collect()
}

fn schema_sql<'a>(schemas: &[(&str, &'a [&'a str])], name: &str) -> &'a [&'a str] {
    schemas
        .iter()
        .find(|(schema, _)| *schema == name)
        .unwrap_or_else(|| panic!("no schema {name}"))
        .1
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

/// Run every query, each on a fresh database per schema and lane, against
/// stock, comparing the rows in order.
fn assert_queries_match_stock(schemas: &[(&str, &[&str])], queries: &[&str]) {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (schema, schema_sql) in schemas {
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
fn group_order_follows_the_index_stock_walks() {
    // Stock premises: each schema's walk shows in the answer.
    let rows = |schema: &str, query: &str| {
        stock_rows(&stock_open(schema_sql(WALK_SCHEMAS, schema)), query)
    };
    assert_eq!(
        rows("permuted", ORDER_QUERIES[0])[0],
        ["text:c", "NULL", "text:s"],
        "stock premise: tvg(v, g) orders the groups by v first"
    );
    assert_eq!(
        first_column(&rows("desc", ORDER_QUERIES[1])),
        ["text:c", "text:b", "text:a", "text:B", "NULL"],
        "stock premise: tgd(g DESC) orders the groups descending"
    );
    assert_eq!(
        group_cell(&rows("trailing", ORDER_QUERIES[2]), "text:b", 1),
        "text:t",
        "stock premise: a bare column reads the group's first row in tgv order"
    );
    assert_eq!(
        group_cell(&rows("trailing", ORDER_QUERIES[3]), "text:a", 1),
        "text:O,Q,p",
        "stock premise: ORDER BY g DESC walks tgv backward"
    );
    assert_eq!(
        group_cell(&rows("collated_trailing", ORDER_QUERIES[4]), "text:a", 1),
        "text:[35,10,20]",
        "stock premise: the trailing key orders the group under NOCASE"
    );
    for schema in ["narrower_newest", "narrower_oldest"] {
        assert_eq!(
            group_cell(&rows(schema, ORDER_QUERIES[1]), "text:b", 1),
            "text:r,t",
            "stock premise: {schema} walks tg, the narrower index"
        );
    }
    assert_eq!(
        rows("tie", ORDER_QUERIES[7])[0],
        ["text:c", "NULL", "int:1"],
        "stock premise: of two covering indexes that tie, the newest (tvg) walks"
    );
    assert_eq!(
        rows("tie_reversed", ORDER_QUERIES[7])[0],
        ["NULL", "int:7", "int:1"],
        "stock premise: of two covering indexes that tie, the newest (tgv) walks"
    );
    assert_queries_match_stock(WALK_SCHEMAS, ORDER_QUERIES);
}

#[test]
fn sorter_layout_behind_walk_sort_keys_matches_stock() {
    // Stock premise: the hash-groupable list still shows tgd's order.
    let stock = stock_open(schema_sql(WALK_SCHEMAS, "desc"));
    assert_eq!(
        first_column(&stock_rows(&stock, LAYOUT_QUERIES[3])),
        ["text:c", "text:b", "text:a", "text:B", "NULL"],
        "stock premise: count / sum over tgd(g DESC) come out descending"
    );
    assert_queries_match_stock(WALK_SCHEMAS, LAYOUT_QUERIES);
}

/// `m` and, in `shown`, an index past the GROUP BY key: in group `a` its walk
/// reads rows 3, 5, 2, 4, 1.
const SHOWN_TABLE: &str = "CREATE TABLE m(id INTEGER PRIMARY KEY, g TEXT, v INTEGER, w INTEGER, \
                           n INTEGER, r REAL, x, y, s TEXT COLLATE NOCASE)";
const SHOWN_ROWS: &str = "INSERT INTO m VALUES \
     (1, 'a', 5, 3, 2, 1.0, 1, 7, 'Zed'), \
     (2, 'a', 3, NULL, 1, 1e150, 1e150, 1, 'a'), \
     (3, 'a', 1, -4, 9223372036854775807, 1e300, 1e300, 7.0, 'ZED'), \
     (4, 'a', 4, 3, -7, -1e150, -1e150, 2, 'b'), \
     (5, 'a', 2, 9, -5, -1e300, -1e300, 3, 'c'), \
     (6, 'b', 2, 1, 1, 0.5, 2, 1, 'x'), \
     (7, 'b', 1, 1, 2, 0.25, 3, 2, 'y')";
const SHOWN_INDEX: &str = "CREATE INDEX mgv ON m(g, v)";

/// Aggregates the hash grouping admits whose value shows the order of the
/// rows: sums that round (a REAL column, REALs in an untyped one) or overflow,
/// and max() of values that are equal and differ (7 and 7.0; 'Zed' and 'ZED'
/// under NOCASE).
const SHOWN_QUERIES: &[&str] = &[
    "SELECT g, count(*), sum(r) FROM m GROUP BY g",
    "SELECT g, sum(x), total(x), avg(x) FROM m GROUP BY g",
    "SELECT g, max(y) FROM m GROUP BY g",
    "SELECT g, max(s) FROM m GROUP BY g",
    "SELECT g, sum(n) FROM m GROUP BY g",
];

/// The hash grouping steps a group's rows in rowid order. Behind an index
/// stock walks, it may answer only what does not show that: the last query
/// here, and none of `SHOWN_QUERIES`.
#[test]
fn hash_grouping_behind_a_walk_does_not_show_the_scan_order() {
    let walked: &[&str] = &[TABLE, SHOWN_TABLE, SHOWN_ROWS, SHOWN_INDEX];
    let scanned: &[&str] = &[TABLE, SHOWN_TABLE, SHOWN_ROWS];
    // Stock premises: the walk's order shows in every one of them. In rowid
    // order the last overflows.
    let (walk, scan) = (stock_open(walked), stock_open(scanned));
    for query in &SHOWN_QUERIES[..4] {
        assert_ne!(
            stock_rows(&walk, query)[0],
            stock_rows(&scan, query)[0],
            "stock premise: {query}"
        );
    }
    assert_eq!(
        stock_rows(&walk, SHOWN_QUERIES[4])[0],
        ["text:a", "int:9223372036854775798"],
        "stock premise: the walk's integer sum does not overflow"
    );
    let overflow = scan
        .prepare(SHOWN_QUERIES[4])
        .and_then(|mut statement| {
            statement
                .query_map([], |row| row.get::<_, rusqlite::types::Value>(1))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .expect_err("stock premise: the scan's integer sum overflows");
    assert!(
        overflow.to_string().contains("integer overflow"),
        "stock premise: {overflow}"
    );
    assert_queries_match_stock(&[("shown", walked)], SHOWN_QUERIES);
    assert_queries_match_stock(&[("scanned", scanned)], &SHOWN_QUERIES[..4]);
    assert_queries_match_stock(
        &[("shown", walked), ("scanned", scanned)],
        &[
            "SELECT g, count(*), sum(w), total(w), avg(w), min(w), max(w), count(DISTINCT w), \
             sum(DISTINCT w), min(id), max(rowid), count(s) FROM m GROUP BY g",
        ],
    );
}

#[test]
fn bare_columns_read_the_row_stock_reads() {
    // Stock premises: under tgv(g, v) group `b` starts at its row of least v,
    // and the last of two extremum aggregates picks the row.
    let stock = stock_open(schema_sql(WALK_SCHEMAS, "trailing"));
    let label = |query: usize| group_cell_of(&stock_rows(&stock, BARE_COLUMN_QUERIES[query]));
    assert_eq!(label(0), "text:t", "stock premise: the walk's first row");
    assert_eq!(label(4), "text:t", "stock premise: min() is the last");
    assert_eq!(label(5), "text:r", "stock premise: max() is the last");
    assert_queries_match_stock(WALK_SCHEMAS, BARE_COLUMN_QUERIES);
    assert_queries_match_stock(SORT_SCHEMAS, BARE_COLUMN_QUERIES);

    let ascending: Vec<_> = WALK_SCHEMAS
        .iter()
        .copied()
        .filter(|(schema, _)| *schema != "desc")
        .collect();
    assert_queries_match_stock(&ascending, EVALUATED_BARE_COLUMN_QUERIES);
    assert_queries_match_stock(SORT_SCHEMAS, EVALUATED_BARE_COLUMN_QUERIES);
}

#[test]
fn indexes_that_do_not_group_keep_the_clause_order_sort() {
    // Stock premise: these indexes cannot group, so stock sorts in clause
    // order and reads a group's rows in rowid order.
    for (schema, schema_sql) in SORT_SCHEMAS {
        let stock = stock_open(schema_sql);
        let groups = stock_rows(&stock, ORDER_QUERIES[1]);
        assert_eq!(
            first_column(&groups),
            ["NULL", "text:B", "text:a", "text:b", "text:c"],
            "stock premise: {schema} sorts the groups ascending"
        );
        assert_eq!(
            group_cell(&groups, "text:a", 1),
            "text:p,Q,O",
            "stock premise: {schema} reads a group in rowid order"
        );
    }
    assert_queries_match_stock(SORT_SCHEMAS, ORDER_QUERIES);
    assert_queries_match_stock(SORT_SCHEMAS, LAYOUT_QUERIES);
}
