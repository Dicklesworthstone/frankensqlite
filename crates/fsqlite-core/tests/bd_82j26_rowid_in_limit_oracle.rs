//! bd-82j26: `SELECT ... FROM t WHERE <rowid> IN (<list>) LIMIT n [OFFSET m]`
//! seeks each key, as the same statement without the LIMIT does, instead of
//! reading the whole table.
//!
//! Stock oracle: rusqlite's bundled SQLite. Every shape (literal and bound
//! lists, with a duplicate and a missing key; LIMIT 0, negative, past the end,
//! with OFFSET and in the comma form; no ORDER BY, ORDER BY the rowid either
//! way; with and without a residual term) must return stock's rows in stock's
//! order, and fsqlite's EXPLAIN of it must never Rewind (or Last) the table's
//! cursor: the keys are sought. So is a literal list with an anonymous `?` in
//! LIMIT, which the connection numbers before codegen; its opcodes are
//! printed. Detector control: an IN list on the unindexed `v` must be seen to
//! scan, so "no statement scans" cannot pass for a detector that sees nothing.
//! The negative for the change itself is this test on the code before it,
//! where the LIMIT shapes scan.
//!
//! `rowid_in_limit_timing` prints the bead's statements' fastest-of-5 times on
//! a 50,000-row file database (`--nocapture`): the paired benchmark, run on
//! the code before the change too.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;
use std::time::Instant;

const ROWS: i64 = 200;

const LISTS: &[(&str, &[i64])] = &[
    ("(5, 3, 9, 3, 100, 500)", &[]),
    ("(?1, ?2, ?3, ?4)", &[5, 3, 500, 3]),
];

const LIMITS: &[&str] = &[
    "",
    "LIMIT 0",
    "LIMIT 1",
    "LIMIT 2",
    "LIMIT 10",
    "LIMIT -1",
    "LIMIT 2 OFFSET 1",
    "LIMIT 2 OFFSET 10",
    "LIMIT -1 OFFSET 2",
    "LIMIT 1, 2",
];

const ORDERS: &[&str] = &["", "ORDER BY id", "ORDER BY id DESC"];

const RESIDUALS: &[&str] = &["", "AND v > 5"];

fn text_of(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(value) => value.to_string(),
        ValueRef::Real(value) => format!("{value:?}"),
        ValueRef::Text(value) => format!("'{}'", String::from_utf8_lossy(value)),
        ValueRef::Blob(value) => format!("x{value:?}"),
    }
}

fn frank_text_of(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(value) => value.to_string(),
        SqliteValue::Float(value) => format!("{value:?}"),
        SqliteValue::Text(value) => format!("'{value}'"),
        SqliteValue::Blob(value) => format!("x{value:?}"),
    }
}

fn stock_rows(db: &rusqlite::Connection, sql: &str, params: &[i64]) -> String {
    let rows = db.prepare(sql).and_then(|mut statement| {
        let width = statement.column_count();
        statement
            .query_map(rusqlite::params_from_iter(params.iter()), |row| {
                (0..width)
                    .map(|i| row.get_ref(i).map(text_of))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    rows.map_or_else(|error| error.to_string(), |rows| format!("{rows:?}"))
}

fn values_of(params: &[i64]) -> Vec<SqliteValue> {
    params
        .iter()
        .map(|value| SqliteValue::Integer(*value))
        .collect()
}

async fn frank_rows(conn: &Connection, sql: &str, params: &[i64]) -> String {
    match conn.query_with_params(sql, &values_of(params)).await {
        Ok(rows) => {
            let rows: Vec<Vec<String>> = rows
                .iter()
                .map(|row| row.values().iter().map(frank_text_of).collect())
                .collect();
            format!("{rows:?}")
        }
        Err(error) => error.to_string(),
    }
}

/// Whether fsqlite's program for `sql` rewinds (or starts from the end of)
/// the cursor it opens on the b-tree at `root`: a scan of that table.
async fn scans_table(conn: &Connection, sql: &str, params: &[i64], root: i64) -> bool {
    let explain = format!("EXPLAIN {sql}");
    let program = conn
        .query_with_params(&explain, &values_of(params))
        .await
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        .unwrap_or_else(|error| panic!("{explain}: {error}"));
    let operand =
        |row: &fsqlite_core::connection::Row, position: usize| match row.values().get(position) {
            Some(SqliteValue::Integer(value)) => Some(*value),
            _ => None,
        };
    let opcode = |row: &fsqlite_core::connection::Row| {
        row.values()
            .get(1)
            .and_then(SqliteValue::as_text)
            .map(str::to_owned)
            .unwrap_or_default()
    };
    let table_cursors: Vec<i64> = program
        .iter()
        .filter(|row| opcode(row) == "OpenRead" && operand(row, 3) == Some(root))
        .filter_map(|row| operand(row, 2))
        .collect();
    program.iter().any(|row| {
        matches!(opcode(row).as_str(), "Rewind" | "Last")
            && operand(row, 2).is_some_and(|cursor| table_cursors.contains(&cursor))
    })
}

/// The opcode names of `sql`'s EXPLAIN, space-separated.
async fn opcodes(conn: &Connection, sql: &str, params: &[i64]) -> String {
    let explain = format!("EXPLAIN {sql}");
    conn.query_with_params(&explain, &values_of(params))
        .await
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        .unwrap_or_else(|error| panic!("{explain}: {error}"))
        .iter()
        .filter_map(|row| {
            row.values()
                .get(1)
                .and_then(SqliteValue::as_text)
                .map(str::to_owned)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn setup_sql(rows: i64) -> String {
    format!(
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v);
         WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
         INSERT INTO t SELECT i, (i * 3) % 17 FROM n;"
    )
}

#[test]
fn a_rowid_in_list_with_a_limit_seeks_and_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let stock = rusqlite::Connection::open_in_memory().expect("stock");
        stock.execute_batch(&setup_sql(ROWS)).expect("stock setup");
        let conn = Connection::open(":memory:").await.expect("fsqlite");
        for statement in setup_sql(ROWS)
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            conn.execute(statement).await.expect("fsqlite setup");
        }
        let root = match conn
            .query("SELECT rootpage FROM sqlite_master WHERE name = 't'")
            .await
            .expect("root")
            .first()
            .and_then(|row| row.values().first().cloned())
        {
            Some(SqliteValue::Integer(root)) => root,
            other => panic!("root page of t: {other:?}"),
        };
        let mut differ = Vec::new();
        let mut scans = Vec::new();
        let mut statements = 0;
        for (list, params) in LISTS {
            for residual in RESIDUALS {
                for order in ORDERS {
                    for limit in LIMITS {
                        let sql = format!(
                            "SELECT id, v FROM t WHERE id IN {list} {residual} {order} {limit}"
                        );
                        statements += 1;
                        let expected = stock_rows(&stock, &sql, params);
                        let got = frank_rows(&conn, &sql, params).await;
                        if got != expected {
                            differ
                                .push(format!("{sql}\n    fsqlite {got}\n    stock   {expected}"));
                        }
                        if scans_table(&conn, &sql, params, root).await {
                            scans.push(sql);
                        }
                    }
                }
            }
        }
        // An anonymous placeholder in LIMIT: the connection numbers it before
        // codegen, so the seek takes it too.
        let placeholder = "SELECT id, v FROM t WHERE id IN (5, 3, 9) LIMIT ?";
        let expected = stock_rows(&stock, placeholder, &[2]);
        let got = frank_rows(&conn, placeholder, &[2]).await;
        if got != expected {
            differ.push(format!(
                "{placeholder}\n    fsqlite {got}\n    stock   {expected}"
            ));
        }
        let placeholder_scans = scans_table(&conn, placeholder, &[2], root).await;
        if placeholder_scans {
            scans.push(placeholder.to_owned());
        }
        println!(
            "RINL placeholder scans={placeholder_scans} opcodes={}",
            opcodes(&conn, placeholder, &[2]).await
        );
        // Detector control: `v` has no index, so this statement reads the
        // table, and the detector must say so.
        let control = "SELECT id, v FROM t WHERE v IN (5, 3, 9) LIMIT 2";
        let expected = stock_rows(&stock, control, &[]);
        let got = frank_rows(&conn, control, &[]).await;
        if got != expected {
            differ.push(format!(
                "{control}\n    fsqlite {got}\n    stock   {expected}"
            ));
        }
        let control_scans = scans_table(&conn, control, &[], root).await;
        println!(
            "RINL statements={statements} differ={} scans={} control_scans={control_scans}",
            differ.len(),
            scans.len()
        );
        assert!(
            differ.is_empty(),
            "{} of {statements} statements differ from stock:\n{}",
            differ.len(),
            differ.join("\n")
        );
        assert!(
            scans.is_empty(),
            "{} of {statements} statements scan the table:\n{}",
            scans.len(),
            scans.join("\n")
        );
        assert!(
            control_scans,
            "the scan detector must see the scan of {control}"
        );
    });
}

#[test]
fn rowid_in_limit_timing() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("t.db");
        let conn = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("fsqlite");
        for statement in setup_sql(50_000)
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            conn.execute(statement).await.expect("setup");
        }
        let keys: Vec<i64> = (40_000..40_256).collect();
        let bound = (1..=keys.len())
            .map(|i| format!("?{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let cases: Vec<(String, Vec<i64>)> = vec![
            (
                "SELECT id, v FROM t WHERE id IN (40000, 40001, 40002)".to_owned(),
                Vec::new(),
            ),
            (
                "SELECT id, v FROM t WHERE id IN (40000, 40001, 40002) LIMIT 3".to_owned(),
                Vec::new(),
            ),
            (
                format!("SELECT id, v FROM t WHERE id IN ({bound})"),
                keys.clone(),
            ),
            (
                format!("SELECT id, v FROM t WHERE id IN ({bound}) LIMIT 256"),
                keys.clone(),
            ),
        ];
        for (sql, params) in &cases {
            let mut fastest = f64::MAX;
            let mut rows = 0;
            for _ in 0..5 {
                let start = Instant::now();
                rows = conn
                    .query_with_params(sql, &values_of(params))
                    .await
                    .expect("query")
                    .len();
                fastest = fastest.min(start.elapsed().as_secs_f64() * 1000.0);
            }
            let shape: String = sql.chars().take(70).collect();
            println!(
                "RINL-TIME rows={rows} fastest_ms={fastest:.3} keys={} | {shape}",
                params.len()
            );
        }
    });
}
