//! bd-qvqd4 — Oracle-parity e2e: CREATE TABLE validation vs rusqlite.
//!
//! SQLite rejects a few malformed table definitions at CREATE time: a duplicate
//! column name (case-insensitively) — "duplicate column name: X" — and more than
//! one column-level PRIMARY KEY — "table T has more than one primary key". This
//! pins that frank rejects the same definitions (rather than silently accepting
//! the last/first), while still accepting the valid contrasts (a single PK, a
//! composite table-level PRIMARY KEY). Only the success/failure of each statement
//! is compared, on a fresh connection per statement. The FOREIGN KEY column-count
//! keeper (bd-muxzh) compares exact error text and reopens the file in rusqlite.
#![recursion_limit = "512"]

use fsqlite::Connection;

/// Run a single DDL statement on fresh frank + rusqlite connections and record a
/// divergence if one engine accepts it and the other rejects it.
async fn check_ddl(stmts: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for s in stmts {
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => {
                mismatches.push(format!("FRANK_OK / CSQL_ERR: `{s}`\n  csql: ERROR({e})"))
            }
            (Err(e), Ok(())) => {
                mismatches.push(format!("FRANK_ERR / CSQL_OK: `{s}`\n  frank: ERROR({e})"))
            }
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

#[test]
fn valid_table_definitions_ok() {
    asupersync::test_utils::run_test(|| async {
        // Well-formed definitions both engines accept.
        check_ddl(
            &[
                "CREATE TABLE t (a, b)",
                "CREATE TABLE t (a, b, c)",
                "CREATE TABLE t (a PRIMARY KEY, b)", // single column-level PK
                "CREATE TABLE t (a, b, PRIMARY KEY (a, b))", // composite table-level PK
            ],
            "valid_table_definitions_ok",
        )
        .await;
    });
}

#[test]
fn duplicate_column_name_rejected() {
    asupersync::test_utils::run_test(|| async {
        check_ddl(
            &[
                "CREATE TABLE t (a, a)",              // exact duplicate
                "CREATE TABLE t (a INTEGER, A TEXT)", // case-insensitive duplicate
                "CREATE TABLE t (x, y, x)",           // duplicate among more columns
            ],
            "duplicate_column_name_rejected",
        )
        .await;
    });
}

#[test]
fn multiple_primary_keys_rejected() {
    asupersync::test_utils::run_test(|| async {
        check_ddl(
            &[
                "CREATE TABLE t (a PRIMARY KEY, b PRIMARY KEY)",
                "CREATE TABLE t (a INTEGER PRIMARY KEY, b INTEGER PRIMARY KEY)",
            ],
            "multiple_primary_keys_rejected",
        )
        .await;
    });
}

/// bd-muxzh: a FOREIGN KEY whose column count differs from its parent column
/// list. Stock raises these while it parses (`sqlite3CreateForeignKey`), so
/// they come in the order the definition is written, before the checks made
/// once the table is parsed, and again while it loads a schema: a file that
/// kept one would not open in SQLite. Without a parent column list the count
/// is checked only when the key is used.
const BD_MUXZH_STEPS: &[&str] = &[
    "CREATE TABLE p (x, y)",
    "CREATE TABLE m1 (a, b, FOREIGN KEY (a, b) REFERENCES p(x))",
    "CREATE TABLE m2 (a REFERENCES p(x, y))",
    "CREATE TABLE m3 (a, b, FOREIGN KEY (a) REFERENCES p(x, y))",
    "CREATE TABLE m4 (a, FOREIGN KEY (zz, a) REFERENCES p(x))",
    "CREATE TABLE m5 (a REFERENCES p(x, y), b DEFAULT (?))",
    "CREATE TABLE m6 (a DEFAULT (?), b REFERENCES p(x, y))",
    "CREATE TABLE m7 (a REFERENCES p(x, y) DEFAULT (?))",
    "CREATE TABLE m8 (a DEFAULT (?) REFERENCES p(x, y))",
    "CREATE TABLE m9 (a, c CHECK (abs(1, 2)) REFERENCES p(x, y))",
    "CREATE TABLE m10 (g AS (1), FOREIGN KEY (g) REFERENCES p(x, y))",
    "CREATE TABLE m11 (a REFERENCES p(x, y) COLLATE nosuch)",
    "CREATE TABLE ok1 (a, b, FOREIGN KEY (a, b) REFERENCES p)",
    "CREATE TABLE ok2 (a, b, FOREIGN KEY (a, b) REFERENCES p(x, y))",
    "CREATE TABLE ok3 (a REFERENCES p(x))",
    "CREATE TABLE t (a)",
    "INSERT INTO t VALUES (1)",
    "ALTER TABLE t ADD COLUMN b REFERENCES p(x, y)",
    "ALTER TABLE t ADD COLUMN b PRIMARY KEY REFERENCES p(x, y)",
    "ALTER TABLE t ADD COLUMN b UNIQUE DEFAULT (a)",
    "ALTER TABLE t ADD COLUMN b DEFAULT 1 REFERENCES p(x, y)",
    "ALTER TABLE t ADD COLUMN b REFERENCES p(x)",
];

const FK_COUNT_MISMATCH: &str = "ERR number of columns in foreign key does not match the number \
                                 of columns in the referenced table";

/// Stock outcomes the keeper pins, so it cannot pass by both engines
/// accepting a statement.
const BD_MUXZH_PINNED: &[(&str, &str)] = &[
    (
        "CREATE TABLE m1 (a, b, FOREIGN KEY (a, b) REFERENCES p(x))",
        FK_COUNT_MISMATCH,
    ),
    (
        "CREATE TABLE m2 (a REFERENCES p(x, y))",
        "ERR foreign key on a should reference only one column of table p",
    ),
    (
        "CREATE TABLE m4 (a, FOREIGN KEY (zz, a) REFERENCES p(x))",
        FK_COUNT_MISMATCH,
    ),
    (
        "CREATE TABLE m6 (a DEFAULT (?), b REFERENCES p(x, y))",
        "ERR default value of column [a] is not constant",
    ),
    (
        "CREATE TABLE m7 (a REFERENCES p(x, y) DEFAULT (?))",
        "ERR foreign key on a should reference only one column of table p",
    ),
    (
        "CREATE TABLE m10 (g AS (1), FOREIGN KEY (g) REFERENCES p(x, y))",
        FK_COUNT_MISMATCH,
    ),
    (
        "ALTER TABLE t ADD COLUMN b PRIMARY KEY REFERENCES p(x, y)",
        "ERR foreign key on b should reference only one column of table p",
    ),
    (
        "ALTER TABLE t ADD COLUMN b UNIQUE DEFAULT (a)",
        "ERR default value of column [b] is not constant",
    ),
    ("ALTER TABLE t ADD COLUMN b REFERENCES p(x)", "OK"),
];

fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        // rusqlite's Display appends "in <sql> at offset N" to a message
        // stock reports with an error offset.
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn bd_muxzh_stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    match conn.execute_batch(sql) {
        Ok(()) => "OK".to_owned(),
        Err(e) => format!("ERR {}", stock_error_message(e)),
    }
}

fn bd_muxzh_schema_names(conn: &rusqlite::Connection) -> String {
    conn.query_row(
        "SELECT group_concat(name, ',') FROM sqlite_schema",
        [],
        |row| row.get::<_, Option<String>>(0),
    )
    .map_or_else(|e| format!("ERR {e}"), Option::unwrap_or_default)
}

#[test]
fn foreign_key_column_count_rejected_like_stock_bd_muxzh() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let frank_path = dir.path().join("frank.db");
        let stock_path = dir.path().join("stock.db");
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            let (frank, stock) = if file_backed {
                (
                    Connection::open(frank_path.to_str().expect("utf-8 path"))
                        .await
                        .expect("open frank"),
                    rusqlite::Connection::open(&stock_path).expect("open stock"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open stock"),
                )
            };
            let mode = if file_backed { "file" } else { "memory" };
            for sql in BD_MUXZH_STEPS {
                let expected = bd_muxzh_stock_outcome(&stock, sql);
                let actual = match frank.execute(sql).await {
                    Ok(_) => "OK".to_owned(),
                    Err(e) => format!("ERR {e}"),
                };
                if actual != expected {
                    mismatches.push(format!(
                        "[{mode}] {sql}\n  frank: {actual}\n  stock: {expected}"
                    ));
                }
                if let Some((_, pinned)) = BD_MUXZH_PINNED.iter().find(|(pin, _)| pin == sql)
                    && expected != *pinned
                {
                    mismatches.push(format!(
                        "[{mode}] stock changed: {sql}\n  stock:  {expected}\n  pinned: {pinned}"
                    ));
                }
            }
        }
        // The schema fsqlite wrote opens in SQLite and names what stock's does.
        let stock = rusqlite::Connection::open(&stock_path).expect("reopen stock.db");
        let reopened = rusqlite::Connection::open(&frank_path).expect("open frank.db in stock");
        let expected = bd_muxzh_schema_names(&stock);
        let actual = bd_muxzh_schema_names(&reopened);
        if actual != expected || expected != "p,ok1,ok2,ok3,t" {
            mismatches.push(format!(
                "schema read by stock\n  frank.db: {actual}\n  stock.db: {expected}"
            ));
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
