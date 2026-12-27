//! bd-w4pr1.38.2: INSERT OR REPLACE and UPDATE OR REPLACE remove a victim's
//! entry from a partial index by seeking the victim's key, as they already did
//! for a plain index, instead of reading the index until they meet its rowid.
//!
//! Stock oracle: rusqlite's bundled SQLite runs the same statements. After each
//! statement both sides must agree on success or failure; after each case the
//! rows must match, stock's `PRAGMA integrity_check` on fsqlite's file must say
//! ok (an entry left behind for a removed row, or missing for a kept one, fails
//! it), and so must fsqlite's own check of an in-memory database that ran the
//! same case. The cases put victims inside and outside each partial index's
//! WHERE, reached through the rowid, a UNIQUE column, a partial UNIQUE index and
//! two UNIQUE columns at once; a victim the same statement inserted a moment
//! ago; UPDATE OR REPLACE, also of the rowid; NOCASE and DESC keys; a STORED
//! generated column; an expression index beside the partial one; a WITHOUT
//! ROWID table; and an untyped table that starts empty, with NULL keys, keys
//! of every storage class (7 and '7' are different keys there) and victims
//! among duplicate keys. Route: the statements run as programs, so neither
//! connection may record a fallback event (`PRAGMA fsqlite.fallback_events`).
//! The change leaves the programs as they were; the cleanup inside the engine
//! is shown by the counter test beside this one. A finding prints the case's
//! schema, the statement and both answers.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

struct Case {
    name: &'static str,
    setup: &'static [&'static str],
    statements: &'static [&'static str],
    order_by: &'static str,
}

const CASES: &[Case] = &[
    Case {
        name: "partial index on a plain column, an expression index beside it",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INT)",
            "CREATE INDEX tp ON t(name) WHERE n > 5",
            "CREATE INDEX te ON t(lower(name))",
            "INSERT INTO t VALUES (1, 'a', 1), (2, 'b', 9), (3, 'c', 7), (4, 'd', 2), (5, 'e', 10)",
        ],
        statements: &[
            // the rowid: a victim inside the WHERE, the new row outside, and back
            "REPLACE INTO t VALUES (2, 'b2', 3)",
            "REPLACE INTO t VALUES (1, 'a2', 8)",
            // the UNIQUE name: a victim inside, then one outside
            "INSERT OR REPLACE INTO t VALUES (6, 'c', 1)",
            "INSERT OR REPLACE INTO t VALUES (7, 'd', 9)",
            // the second row's victim is the row the first one just wrote
            "INSERT OR REPLACE INTO t VALUES (5, 'e', 6), (8, 'e', 1)",
            "UPDATE OR REPLACE t SET name = 'b2' WHERE id = 7",
            "UPDATE OR REPLACE t SET name = 'a2', n = 9 WHERE id = 6",
            "UPDATE OR REPLACE t SET id = 6 WHERE name = 'b2'",
            "UPDATE OR REPLACE t SET id = 8, n = 9 WHERE id = 6",
        ],
        order_by: "id",
    },
    Case {
        name: "NOCASE DESC two-column key, two partial indexes",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE COLLATE NOCASE, n INT, m INT)",
            "CREATE INDEX tp ON t(name COLLATE NOCASE DESC, m) WHERE n > 5",
            "CREATE INDEX tq ON t(m DESC) WHERE name >= 'k'",
            "INSERT INTO t VALUES (1, 'alpha', 9, 1), (2, 'Beta', 2, 2), (3, 'kappa', 8, 3), \
             (4, 'Lambda', 6, 4), (5, 'mu', 1, 5)",
        ],
        statements: &[
            "REPLACE INTO t VALUES (1, 'ALPHA', 3, 10)",
            "INSERT OR REPLACE INTO t VALUES (6, 'beta', 7, 6)",
            "INSERT OR REPLACE INTO t VALUES (7, 'KAPPA', 9, 7)",
            "UPDATE OR REPLACE t SET name = 'lambda' WHERE id = 5",
            "UPDATE OR REPLACE t SET m = m + 1, name = 'Alpha' WHERE id = 7",
            "REPLACE INTO t VALUES (4, 'zeta', 9, 0), (9, 'ZETA', 2, 1)",
        ],
        order_by: "id",
    },
    Case {
        name: "partial UNIQUE index",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT, n INT)",
            "CREATE UNIQUE INDEX tu ON t(k) WHERE n > 5",
            "INSERT INTO t VALUES (1, 'x', 9), (2, 'x', 1), (3, 'y', 7), (4, 'z', 8)",
        ],
        statements: &[
            // conflicts with 1 inside the index; 2 has the same k outside it
            "INSERT OR REPLACE INTO t VALUES (5, 'x', 6)",
            // two victims: 2 by the rowid (outside), 3 by the partial key (inside)
            "REPLACE INTO t VALUES (2, 'y', 9)",
            "INSERT OR REPLACE INTO t VALUES (6, 'z', 2)",
            "UPDATE OR REPLACE t SET n = 9 WHERE id = 6",
            "UPDATE OR REPLACE t SET k = 'x' WHERE id = 2",
        ],
        order_by: "id",
    },
    Case {
        name: "two UNIQUE columns, a victim through each",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT UNIQUE, b TEXT UNIQUE, n INT)",
            "CREATE INDEX tab ON t(a, b) WHERE n % 2 = 0",
            "INSERT INTO t VALUES (1, 'a1', 'b1', 2), (2, 'a2', 'b2', 3), (3, 'a3', 'b3', 4), \
             (4, 'a4', 'b4', 5)",
        ],
        statements: &[
            "INSERT OR REPLACE INTO t VALUES (5, 'a1', 'b3', 6)",
            "INSERT OR REPLACE INTO t VALUES (6, 'a2', 'b4', 8)",
            "REPLACE INTO t VALUES (5, 'a6', 'b6', 1)",
            "UPDATE OR REPLACE t SET a = 'a6', b = 'b9' WHERE id = 6",
        ],
        order_by: "id",
    },
    Case {
        name: "STORED generated column in the key",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT UNIQUE, n INT, \
             g TEXT GENERATED ALWAYS AS (upper(name)) STORED)",
            "CREATE INDEX tg ON t(g, n) WHERE n > 5",
            "INSERT INTO t(id, name, n) VALUES (1, 'a', 9), (2, 'b', 3), (3, 'c', 8)",
        ],
        statements: &[
            "REPLACE INTO t(id, name, n) VALUES (1, 'a1', 7)",
            "INSERT OR REPLACE INTO t(id, name, n) VALUES (4, 'c', 6)",
            "UPDATE OR REPLACE t SET name = 'b', n = 9 WHERE id = 4",
        ],
        order_by: "id",
    },
    Case {
        name: "WITHOUT ROWID table",
        setup: &[
            "CREATE TABLE t(k TEXT PRIMARY KEY, name TEXT UNIQUE, n INT) WITHOUT ROWID",
            "CREATE INDEX tp ON t(name) WHERE n > 5",
            "INSERT INTO t VALUES ('k1', 'a', 9), ('k2', 'b', 1), ('k3', 'c', 7)",
        ],
        statements: &[
            "REPLACE INTO t VALUES ('k1', 'a2', 3)",
            "INSERT OR REPLACE INTO t VALUES ('k4', 'c', 8)",
            "UPDATE OR REPLACE t SET name = 'b' WHERE k = 'k4'",
        ],
        order_by: "k",
    },
    Case {
        name: "untyped table from empty: NULLs, every storage class, duplicate keys",
        setup: &[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, name UNIQUE, n)",
            "CREATE INDEX tp ON t(name, n) WHERE n IS NOT NULL",
            "CREATE INDEX tn ON t(n) WHERE name IS NOT NULL",
        ],
        statements: &[
            "REPLACE INTO t VALUES (1, NULL, 9)",
            // UNIQUE lets NULLs repeat: no victim
            "REPLACE INTO t VALUES (2, NULL, 9)",
            "INSERT INTO t VALUES (3, 7, 8), (4, '7', 6), (5, 7.5, NULL), (6, x'07', 7)",
            // the integer 7 (inside), then the text '7' with the new row outside
            "INSERT OR REPLACE INTO t VALUES (7, 7, 1)",
            "INSERT OR REPLACE INTO t VALUES (8, '7', NULL)",
            // a victim outside tp (n is NULL) but inside tn
            "INSERT OR REPLACE INTO t VALUES (9, 7.5, 3)",
            // two victims: 1 by the rowid, 6 by the blob
            "REPLACE INTO t VALUES (1, x'07', 2)",
            "UPDATE OR REPLACE t SET name = 7 WHERE id = 8",
            "INSERT INTO t VALUES (10, 'a', 5), (11, 'b', 5), (12, 'c', 5), (13, 'd', 5), (14, NULL, 5)",
            // victims among four entries of n = 5 in tn
            "INSERT OR REPLACE INTO t VALUES (15, 'b', 5)",
            "REPLACE INTO t VALUES (12, NULL, 5)",
            "UPDATE OR REPLACE t SET name = 'd' WHERE id = 10",
            "UPDATE OR REPLACE t SET id = 14 WHERE name = 'd'",
        ],
        order_by: "id",
    },
];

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

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> String {
    let rows = db.prepare(sql).and_then(|mut statement| {
        let width = statement.column_count();
        statement
            .query_map([], |row| {
                (0..width)
                    .map(|i| row.get_ref(i).map(text_of))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
    });
    rows.map_or_else(|error| error.to_string(), |rows| format!("{rows:?}"))
}

async fn frank_rows(conn: &Connection, sql: &str) -> String {
    match conn.query(sql).await {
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

async fn run_case(case: &Case, index: usize, dir: &std::path::Path) -> Vec<String> {
    let mut findings = Vec::new();
    let stock = rusqlite::Connection::open_in_memory().expect("open stock");
    let path = dir.join(format!("case{index}.db"));
    let path_text = path.to_string_lossy().into_owned();
    let file = Connection::open(&path_text).await.expect("open file");
    let memory = Connection::open(":memory:").await.expect("open memory");
    for sql in case.setup {
        stock
            .execute(sql, [])
            // ubs:ignore - integration test helper; the panic is the test's failure report.
            .unwrap_or_else(|error| panic!("{}: stock setup {sql}: {error}", case.name));
        for (label, conn) in [("file", &file), ("memory", &memory)] {
            if let Err(error) = conn.execute(sql).await {
                // ubs:ignore - integration test helper; the panic is the test's failure report.
                panic!("{}: {label} setup {sql}: {error}", case.name);
            }
        }
    }
    for sql in case.statements {
        let want = stock
            .execute(sql, [])
            .map(drop)
            .map_err(|error| error.to_string());
        for (label, conn) in [("file", &file), ("memory", &memory)] {
            let got = conn
                .execute(sql)
                .await
                .map(drop)
                .map_err(|error| error.to_string());
            if want.is_ok() != got.is_ok() {
                findings.push(format!(
                    "{}: {label}: {sql}: stock {want:?}, fsqlite {got:?}",
                    case.name
                ));
            }
        }
    }
    let select = format!("SELECT * FROM t ORDER BY {}", case.order_by);
    let want = stock_rows(&stock, &select);
    for (label, conn) in [("file", &file), ("memory", &memory)] {
        let got = frank_rows(conn, &select).await;
        if got != want {
            findings.push(format!(
                "{}: {label} rows differ\n  stock   {want}\n  fsqlite {got}",
                case.name
            ));
        }
    }
    for (label, conn) in [("file", &file), ("memory", &memory)] {
        let events = frank_rows(conn, "PRAGMA fsqlite.fallback_events").await;
        if events != "[]" {
            findings.push(format!("{}: {label}: fallback events: {events}", case.name));
        }
    }
    let check = frank_rows(&memory, "PRAGMA integrity_check").await;
    if check != r#"[["'ok'"]]"# {
        findings.push(format!(
            "{}: memory: fsqlite's integrity_check: {check}",
            case.name
        ));
    }
    file.close().await.expect("close file");
    memory.close().await.expect("close memory");
    let reopened = rusqlite::Connection::open(&path).expect("stock opens fsqlite's file");
    let check: String = reopened
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap_or_else(|error| error.to_string());
    if check != "ok" {
        findings.push(format!(
            "{}: file: stock's integrity_check on fsqlite's file: {check}",
            case.name
        ));
    }
    let read_back = stock_rows(&reopened, &select);
    if read_back != want {
        findings.push(format!(
            "{}: file: stock reads other rows from fsqlite's file\n  stock   {want}\n  file    {read_back}",
            case.name
        ));
    }
    if !findings.is_empty() {
        findings.insert(
            0,
            format!("{}: schema: {}", case.name, case.setup.join("; ")),
        );
    }
    findings
}

#[test]
fn replace_on_a_table_with_a_partial_index_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut findings = Vec::new();
        for (index, case) in CASES.iter().enumerate() {
            findings.extend(run_case(case, index, dir.path()).await);
        }
        assert!(
            findings.is_empty(),
            "{} findings against stock:\n{}",
            findings.len(),
            findings.join("\n")
        );
    });
}
