//! bd-w4pr1.38.22: a WHERE that is one index range, or one case-insensitive
//! LIKE prefix, under an ORDER BY the range does not deliver reads the range's
//! rows and sorts them, as stock does, instead of reading the whole table.
//!
//! Stock oracle: rusqlite's bundled SQLite, on a file and in `:memory:`. Every
//! statement (ranges with one bound, two, an empty one, a NULL bound and bound
//! parameters; NOCASE LIKE prefixes, with `_` and over BLOB keys; a partial
//! index; ORDER BY the rowid either way, other columns, an expression, a
//! collation and NULLS LAST, each made total with the rowid; with no LIMIT,
//! LIMIT and OFFSET) must return stock's rows in stock's order. Route: without
//! a LIMIT, and under a LIMIT when no walk in ORDER BY order competes, the
//! program must not rewind (or start from the end of) the table's cursor, and
//! neither connection may record a fallback event after the setup (whose
//! sqlite_master lookup records one). Detector control: a range on
//! the unindexed `name` must be seen to scan. The negative is this test on the
//! code before the change, where these statements scan. The programs of the
//! statements without ORDER BY are printed (`--nocapture`), so a run on each
//! side shows the change leaves them as they were.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

const ROWS: i64 = 400;

/// What the route assertion expects of a WHERE.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Route {
    /// An index walks the range: the table is not scanned.
    Walk,
    /// Not asserted: a shape the range selection may not take (it is no
    /// worse than before; the rows are still compared).
    Any,
    /// Detector control: nothing indexes it, so the table is scanned.
    Scan,
}

/// (WHERE, its bound parameters, the route expected)
const WHERES: &[(&str, &[i64], Route)] = &[
    ("code >= 20 AND code < 40", &[], Route::Walk),
    ("code > 90", &[], Route::Walk),
    ("code <= 3", &[], Route::Walk),
    ("code BETWEEN 30 AND 30", &[], Route::Any),
    ("code > 500", &[], Route::Walk),
    ("code > ?1 AND code <= ?2", &[10, 25], Route::Walk),
    ("code < NULL", &[], Route::Any),
    ("email LIKE 'user1%'", &[], Route::Walk),
    ("email LIKE 'NEEDLE%'", &[], Route::Walk),
    ("email LIKE 'us_r2%'", &[], Route::Any),
    ("v > 350", &[], Route::Any),
    ("v > 320 AND v < 360", &[], Route::Any),
    ("name >= 'n1' AND name < 'n2'", &[], Route::Scan),
];

const ORDERS: &[&str] = &[
    "ORDER BY id",
    "ORDER BY id DESC",
    "ORDER BY name, id",
    "ORDER BY name DESC, id DESC",
    "ORDER BY code DESC, id",
    "ORDER BY code, id",
    "ORDER BY length(email), id",
    "ORDER BY email COLLATE NOCASE DESC, id",
    "ORDER BY v NULLS LAST, id",
];

const LIMITS: &[&str] = &["", "LIMIT 5", "LIMIT 3 OFFSET 2"];

fn setup_sql() -> Vec<String> {
    let mut sql = vec![
        "CREATE TABLE t(id INTEGER PRIMARY KEY, code INTEGER, name TEXT, email TEXT, v INTEGER)"
            .to_owned(),
        "CREATE INDEX tc ON t(code)".to_owned(),
        "CREATE INDEX te ON t(email COLLATE NOCASE)".to_owned(),
        "CREATE INDEX tv ON t(v) WHERE v > 300".to_owned(),
        "BEGIN".to_owned(),
    ];
    for id in 1..=ROWS {
        let code = if id % 29 == 0 {
            "NULL".to_owned()
        } else {
            ((id * 37) % 101).to_string()
        };
        let name = if id % 31 == 0 {
            "NULL".to_owned()
        } else {
            format!("'n{}'", (id * 13) % 50)
        };
        let email = match id % 9 {
            0 => format!("'User{id}@x'"),
            1 => format!("'USER{id}@X'"),
            2 => format!("'needle{id}'"),
            3 => format!("'NeEdLe{id}'"),
            4 => format!("CAST('user{id}' AS BLOB)"),
            5 => "NULL".to_owned(),
            _ => format!("'user{id}@y'"),
        };
        let v = if id % 23 == 0 {
            "NULL".to_owned()
        } else {
            ((id * 7) % 400).to_string()
        };
        sql.push(format!(
            "INSERT INTO t VALUES ({id}, {code}, {name}, {email}, {v})"
        ));
    }
    sql.push("COMMIT".to_owned());
    sql
}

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

/// `sql`'s EXPLAIN, one line per instruction, or the error.
async fn program(conn: &Connection, sql: &str, params: &[i64]) -> Result<Vec<Vec<String>>, String> {
    conn.query_with_params(&format!("EXPLAIN {sql}"), &values_of(params))
        .await
        .map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(frank_text_of).collect())
                .collect()
        })
        .map_err(|error| error.to_string())
}

/// Whether `program` rewinds (or starts from the end of) a cursor it opens on
/// the b-tree at `root`: a scan of that table.
fn scans_table(program: &[Vec<String>], root: i64) -> bool {
    let operand =
        |row: &Vec<String>, position: usize| row.get(position).and_then(|v| v.parse::<i64>().ok());
    let opcode = |row: &Vec<String>| {
        row.get(1)
            .map(|op| op.trim_matches('\'').to_owned())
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

async fn run_on(conn: &Connection, label: &str) -> Vec<String> {
    let stock = rusqlite::Connection::open_in_memory().expect("open stock");
    for sql in setup_sql() {
        stock
            .execute_batch(&sql)
            // ubs:ignore - integration test helper; the panic is the test's failure report.
            .unwrap_or_else(|error| panic!("stock setup {sql}: {error}"));
        if let Err(error) = conn.execute(&sql).await {
            // ubs:ignore - integration test helper; the panic is the test's failure report.
            panic!("{label} setup {sql}: {error}");
        }
    }
    let root = match conn
        .query("SELECT rootpage FROM sqlite_master WHERE name = 't'")
        .await
        .expect("root")
        .first()
        .and_then(|row| row.values().first().cloned())
    {
        Some(SqliteValue::Integer(root)) => root,
        // ubs:ignore - integration test helper; the panic is the test's failure report.
        other => panic!("root page of t: {other:?}"),
    };
    // Reading sqlite_master above records a fallback event of its own
    // (sqlite_schema_virtual_materialization): only events after it count.
    let events_before = frank_rows(conn, "PRAGMA fsqlite.fallback_events", &[]).await;
    let mut findings = Vec::new();
    let mut control_scans = 0;
    let mut statements = 0;
    for (where_sql, params, route) in WHERES {
        let plain = format!("SELECT id, code, name, email, v FROM t WHERE {where_sql}");
        match program(conn, &plain, params).await {
            Ok(lines) => {
                let text: Vec<String> = lines.iter().map(|line| line.join(" ")).collect();
                eprintln!(
                    "bd-w4pr1.38.22 {label} program of {plain}:\n  {}",
                    text.join("\n  ")
                );
            }
            Err(error) => findings.push(format!("{label}: EXPLAIN {plain}: {error}")),
        }
        for order in ORDERS {
            for limit in LIMITS {
                let sql = format!("{plain} {order} {limit}");
                statements += 1;
                let want = stock_rows(&stock, &sql, params);
                let got = frank_rows(conn, &sql, params).await;
                if got != want {
                    findings.push(format!(
                        "{label}: {sql} (params {params:?})\n  stock   {want}\n  fsqlite {got}"
                    ));
                }
                let walk_in_order =
                    order.starts_with("ORDER BY id") || order.starts_with("ORDER BY code,");
                let must_walk = *route == Route::Walk && (limit.is_empty() || !walk_in_order);
                let lines = match program(conn, &sql, params).await {
                    Ok(lines) => lines,
                    Err(error) => {
                        findings.push(format!("{label}: EXPLAIN {sql}: {error}"));
                        continue;
                    }
                };
                let scans = scans_table(&lines, root);
                if *route == Route::Scan && scans {
                    control_scans += 1;
                }
                if must_walk && scans {
                    let ops: Vec<&str> = lines
                        .iter()
                        .filter_map(|line| line.get(1).map(String::as_str))
                        .collect();
                    findings.push(format!("{label}: {sql} scans the table: {}", ops.join(" ")));
                }
            }
        }
    }
    let events = frank_rows(conn, "PRAGMA fsqlite.fallback_events", &[]).await;
    if events != events_before {
        findings.push(format!(
            "{label}: fallback events: {events} (after the setup: {events_before})"
        ));
    }
    // ORDER BY the rowid, or a column no index orders, has only the table to
    // read: at least those 6 statements of the control must be seen to scan
    // (an ORDER BY index walk reads the table by rowid instead).
    if control_scans < 2 * LIMITS.len() {
        findings.push(format!(
            "{label}: detector control: only {control_scans} statements on the unindexed name scan"
        ));
    }
    eprintln!(
        "bd-w4pr1.38.22 {label}: {statements} statements, {} findings",
        findings.len()
    );
    findings
}

#[test]
fn an_index_range_under_an_unrelated_order_by_reads_only_its_rows() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("range_sorter.db");
        let file = Connection::open(path.to_string_lossy().as_ref())
            .await
            .expect("open file");
        let memory = Connection::open(":memory:").await.expect("open memory");
        let mut findings = run_on(&file, "file").await;
        findings.extend(run_on(&memory, "memory").await);
        assert!(
            findings.is_empty(),
            "{} findings against stock 3.54.1 (schema: {}):\n{}",
            findings.len(),
            setup_sql()[..4].join("; "),
            findings.join("\n")
        );
    });
}
