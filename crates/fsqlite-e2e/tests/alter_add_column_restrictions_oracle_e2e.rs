//! bd-eikt1 — Oracle-parity e2e: ALTER TABLE ADD COLUMN restrictions vs rusqlite.
//!
//! alter_column_oracle covers the ADD COLUMN happy paths. SQLite places hard
//! restrictions on the column an ADD COLUMN may introduce: it may not be a
//! PRIMARY KEY ("Cannot add a PRIMARY KEY column") nor UNIQUE ("Cannot add a
//! UNIQUE column"). This pins that frank accepts the legal additions and rejects
//! those two illegal ones. (The NOT-NULL-without-default rule interacts with
//! whether the table has rows and is split out separately.) Only statement
//! success/failure is compared, with the base table recreated per case.
//! `add_column_row_gated_checks_like_stock_bd_b2dsq` compares error text and
//! the resulting rows for stock's row-gated default checks and post-ALTER
//! row validation.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

/// Create `t(a INTEGER)`, run any extra setup, then run `alter` and return a
/// mismatch description if the two engines disagree on success/failure.
async fn alter_case(extra_setup: &[&str], alter: &str) -> Option<String> {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    f.execute("CREATE TABLE t (a INTEGER)").await.unwrap();
    r.execute_batch("CREATE TABLE t (a INTEGER)").unwrap();
    for s in extra_setup {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    let fe = f.execute(alter).await;
    let re = r.execute_batch(alter);
    match (&fe, &re) {
        (Ok(_), Ok(())) | (Err(_), Err(_)) => None,
        (Ok(_), Err(e)) => Some(format!(
            "FRANK_OK / CSQL_ERR: `{alter}`\n  csql: ERROR({e})"
        )),
        (Err(e), Ok(())) => Some(format!(
            "FRANK_ERR / CSQL_OK: `{alter}`\n  frank: ERROR({e})"
        )),
    }
}

async fn check(cases: &[(&[&str], &str)], label: &str) {
    let mut mismatches: Vec<String> = Vec::new();
    for (setup, alter) in cases {
        if let Some(m) = alter_case(setup, alter).await {
            mismatches.push(m);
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
fn add_column_legal_ok() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[
                (&[], "ALTER TABLE t ADD COLUMN b TEXT"),
                (&[], "ALTER TABLE t ADD COLUMN b INTEGER DEFAULT 5"),
                (&[], "ALTER TABLE t ADD COLUMN b TEXT NOT NULL DEFAULT 'x'"),
            ],
            "add_column_legal_ok",
        )
        .await;
    });
}

#[test]
fn add_primary_key_or_unique_column_rejected() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[
                (&[], "ALTER TABLE t ADD COLUMN b INTEGER PRIMARY KEY"), // cannot add PRIMARY KEY
                (&[], "ALTER TABLE t ADD COLUMN b TEXT UNIQUE"),         // cannot add UNIQUE
            ],
            "add_primary_key_or_unique_column_rejected",
        )
        .await;
    });
}

#[test]
fn add_not_null_without_default_when_rows_exist() {
    // With existing rows, back-filling NULL into a NOT NULL column is impossible,
    // so both engines reject ADD COLUMN ... NOT NULL (no default).
    asupersync::test_utils::run_test(|| async {
        check(
            &[(
                &["INSERT INTO t VALUES (1)"],
                "ALTER TABLE t ADD COLUMN b TEXT NOT NULL",
            )],
            "add_not_null_without_default_when_rows_exist",
        )
        .await;
    });
}

#[test]
fn add_not_null_without_default_empty_table() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[(&[], "ALTER TABLE t ADD COLUMN b TEXT NOT NULL")],
            "add_not_null_without_default_empty_table",
        )
        .await;
    });
}

/// bd-b2dsq: on a table with rows, stock's `sqlite3AlterFinishAddColumn`
/// refuses a REFERENCES column whose default is not the bare NULL literal
/// (with foreign keys on, ahead of the non-constant-default check), skips the
/// default checks for a generated column, and after adding the column checks
/// the existing rows when it has a CHECK, is a generated NOT NULL column, or
/// the table is STRICT: the first offending row in table order decides
/// between NOT NULL, a STRICT default or generated value its type does not
/// admit (bd-922s5), and CHECK.
const BD_B2DSQ_STEPS: &[&str] = &[
    "PRAGMA foreign_keys = ON",
    "CREATE TABLE e (id INTEGER PRIMARY KEY)",
    "ALTER TABLE e ADD COLUMN r1 INT REFERENCES e(id) DEFAULT 1",
    "CREATE TABLE f (id INTEGER PRIMARY KEY, a INT)",
    "INSERT INTO f VALUES (1, 5), (2, NULL)",
    "ALTER TABLE f ADD COLUMN r2 INT REFERENCES f(id) DEFAULT NULL",
    "ALTER TABLE f ADD COLUMN r3 INT REFERENCES f(id) DEFAULT 1",
    "ALTER TABLE f ADD COLUMN r4 INT DEFAULT 1 REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r5 INT DEFAULT (NULL) REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r6 INT DEFAULT ((NULL)) REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r7 INT DEFAULT 'x' REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r8 INT DEFAULT -NULL REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r9 INT REFERENCES f(id) DEFAULT CURRENT_TIME",
    "ALTER TABLE f ADD COLUMN r10 INT DEFAULT (random()) REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r11 INT NOT NULL DEFAULT 1 REFERENCES f(id)",
    "ALTER TABLE f ADD COLUMN r12 INT CHECK (r12 > 0) DEFAULT 1 REFERENCES f(id)",
    "PRAGMA foreign_keys = OFF",
    "ALTER TABLE f ADD COLUMN r13 INT REFERENCES f(id) DEFAULT 1",
    "PRAGMA foreign_keys = ON",
    "ALTER TABLE f ADD COLUMN g1 AS (a * 2) NOT NULL",
    "ALTER TABLE f ADD COLUMN g2 AS (a * 2) NOT NULL CHECK (g2 > 100)",
    "ALTER TABLE f ADD COLUMN g3 AS (coalesce(a, 1) * 2) NOT NULL CHECK (g3 > 100)",
    "ALTER TABLE f ADD COLUMN g4 AS (id) NOT NULL",
    "ALTER TABLE f ADD COLUMN nn INT NOT NULL",
    "SELECT 'f1', group_concat(name, ',') FROM pragma_table_xinfo('f')",
    "SELECT 'f2', * FROM f ORDER BY id",
    "CREATE TABLE f2 (id INTEGER PRIMARY KEY, a INT)",
    "INSERT INTO f2 VALUES (1, NULL), (2, 500)",
    "ALTER TABLE f2 ADD COLUMN g5 AS (a * 2) NOT NULL CHECK (g5 > 100)",
    "ALTER TABLE f2 ADD COLUMN g6 AS (a * 2) CHECK (g6 > 100) NOT NULL",
    "PRAGMA ignore_check_constraints = ON",
    "ALTER TABLE f2 ADD COLUMN g7 AS (a * 2) NOT NULL CHECK (g7 > 100000)",
    "ALTER TABLE f2 ADD COLUMN g8 AS (coalesce(a, 0)) NOT NULL CHECK (g8 > 100000)",
    "PRAGMA ignore_check_constraints = OFF",
    "SELECT 'f3', * FROM f2 ORDER BY id",
    // The first offending row in key order decides: 'a' fails CHECK in w and
    // NOT NULL in w2, whatever the insertion order.
    "CREATE TABLE w (k TEXT PRIMARY KEY, a INT) WITHOUT ROWID",
    "INSERT INTO w VALUES ('b', NULL), ('a', 1)",
    "ALTER TABLE w ADD COLUMN g AS (a * 2) NOT NULL CHECK (g > 100)",
    "CREATE TABLE w2 (k TEXT PRIMARY KEY, a INT) WITHOUT ROWID",
    "INSERT INTO w2 VALUES ('a', NULL), ('b', 1)",
    "ALTER TABLE w2 ADD COLUMN g AS (a * 2) NOT NULL CHECK (g > 100)",
    "CREATE TABLE g (id INTEGER PRIMARY KEY, a INT)",
    "INSERT INTO g VALUES (1, 5)",
    "ALTER TABLE g ADD COLUMN c1 INT CHECK (c1 > 0)",
    "ALTER TABLE g ADD COLUMN c2 INT DEFAULT 0 CHECK (c2 > 0)",
    "ALTER TABLE g ADD COLUMN c3 INT DEFAULT 9 CHECK (c3 > a)",
    "ALTER TABLE g ADD COLUMN c5 AS (a * 2) NOT NULL",
    "ALTER TABLE g ADD COLUMN c6 AS (NULL) NOT NULL",
    "SELECT 'g1', * FROM g",
    "CREATE TABLE h (id INTEGER PRIMARY KEY, a INT) STRICT",
    "INSERT INTO h VALUES (1, 5)",
    "ALTER TABLE h ADD COLUMN s1 INT DEFAULT 1.5",
    "ALTER TABLE h ADD COLUMN s2 INT DEFAULT 2.0",
    "ALTER TABLE h ADD COLUMN s3 REAL DEFAULT 1",
    "ALTER TABLE h ADD COLUMN s4 REAL DEFAULT '1.5'",
    "ALTER TABLE h ADD COLUMN s5 REAL DEFAULT 'x'",
    "ALTER TABLE h ADD COLUMN s6 TEXT DEFAULT X'00'",
    "ALTER TABLE h ADD COLUMN s7 BLOB DEFAULT 'x'",
    "ALTER TABLE h ADD COLUMN s8 BLOB DEFAULT X'01'",
    "ALTER TABLE h ADD COLUMN s9 ANY DEFAULT 'x'",
    "ALTER TABLE h ADD COLUMN s10 INTEGER DEFAULT ' 12 '",
    "ALTER TABLE h ADD COLUMN s11 INT DEFAULT NULL",
    "ALTER TABLE h ADD COLUMN s12 INT DEFAULT '1e3'",
    "ALTER TABLE h ADD COLUMN s13 INT DEFAULT 'abc' CHECK (s13 IS NULL)",
    "ALTER TABLE h ADD COLUMN s14 TEXT DEFAULT 1.5",
    "ALTER TABLE h ADD COLUMN s15 INT DEFAULT (-'7')",
    "ALTER TABLE h ADD COLUMN s16 INT DEFAULT 9223372036854775808",
    "ALTER TABLE h ADD COLUMN s17 INTEGER NOT NULL DEFAULT '7'",
    "ALTER TABLE h ADD COLUMN g2 TEXT AS (a)",
    "SELECT 'h1', * FROM h",
    "SELECT 'h2', typeof(s2), typeof(s3), typeof(s4), typeof(s10), typeof(s12), \
     typeof(s14), typeof(s15), typeof(s17), typeof(g2) FROM h",
    // bd-922s5: that quick_check computes a STRICT table's new VIRTUAL column
    // in every row with OP_TypeCheck, so a value its type does not admit
    // (after the column's affinity) fails the ALTER with the bare "constraint
    // failed", ahead of the row's NOT NULL and CHECK tests; the first
    // offending row in key order still decides, and ignore_check_constraints
    // does not skip the type.
    "CREATE TABLE sg (id INTEGER PRIMARY KEY, a INT) STRICT",
    "INSERT INTO sg VALUES (1, 5), (2, 6)",
    "ALTER TABLE sg ADD COLUMN g1 INT AS ('abc')",
    "ALTER TABLE sg ADD COLUMN g3 INT AS (a || 'x')",
    "ALTER TABLE sg ADD COLUMN g4 INT AS (CASE WHEN a = 5 THEN NULL ELSE 'abc' END) NOT NULL",
    "ALTER TABLE sg ADD COLUMN g5 INT AS (CASE WHEN a = 6 THEN NULL ELSE 'abc' END) NOT NULL",
    "ALTER TABLE sg ADD COLUMN g6 INT AS ('abc') CHECK (a > 100)",
    "ALTER TABLE sg ADD COLUMN g7 INT AS (CASE WHEN a = 6 THEN 'abc' ELSE 1 END) CHECK (a > 5)",
    "ALTER TABLE sg ADD COLUMN g8 INT AS (CASE WHEN a = 6 THEN 'abc' END)",
    "ALTER TABLE sg ADD COLUMN g9 INT AS (1.5)",
    "ALTER TABLE sg ADD COLUMN g10 BLOB AS (a)",
    "ALTER TABLE sg ADD COLUMN g11 INTEGER AS ('abc') NOT NULL",
    "PRAGMA ignore_check_constraints = ON",
    "ALTER TABLE sg ADD COLUMN g12 INT AS ('abc') CHECK (a > 100)",
    "PRAGMA ignore_check_constraints = OFF",
    "ALTER TABLE sg ADD COLUMN t1 TEXT AS (a)",
    "ALTER TABLE sg ADD COLUMN t2 INT AS ('7')",
    "ALTER TABLE sg ADD COLUMN t3 INT AS (2.0)",
    "ALTER TABLE sg ADD COLUMN t4 ANY AS ('abc')",
    "ALTER TABLE sg ADD COLUMN t5 REAL AS (a)",
    "SELECT 's1', group_concat(name, ',') FROM pragma_table_xinfo('sg')",
    "SELECT 's2', id, a, t1, typeof(t1), t2, typeof(t2), t3, typeof(t3), t4, typeof(t4), \
     t5, typeof(t5) FROM sg ORDER BY id",
    "CREATE TABLE sgw (k TEXT PRIMARY KEY, a INT) STRICT, WITHOUT ROWID",
    "INSERT INTO sgw VALUES ('b', 5), ('a', 6)",
    "ALTER TABLE sgw ADD COLUMN g INT AS (CASE WHEN a = 5 THEN NULL ELSE 'abc' END) NOT NULL",
    "ALTER TABLE sgw ADD COLUMN h INT AS (CASE WHEN a = 6 THEN NULL ELSE 'abc' END) NOT NULL",
    // Controls: a non-STRICT table never type-checks a default, and an empty
    // table accepts every default and generated NOT NULL column.
    "CREATE TABLE ns (a INT)",
    "INSERT INTO ns VALUES (1)",
    "ALTER TABLE ns ADD COLUMN b INT DEFAULT 'abc'",
    "SELECT 'n1', typeof(b), b FROM ns",
    "ALTER TABLE ns ADD COLUMN g INT AS ('abc')",
    "CREATE TABLE se (id INTEGER PRIMARY KEY, a INT) STRICT",
    "ALTER TABLE se ADD COLUMN s1 INT DEFAULT 'abc'",
    "CREATE TABLE sge (id INTEGER PRIMARY KEY, a INT) STRICT",
    "ALTER TABLE sge ADD COLUMN g1 INT AS ('abc')",
    "ALTER TABLE sge ADD COLUMN g3 INT AS (a || 'x')",
    "SELECT 's3', group_concat(name, ',') FROM pragma_table_xinfo('sge')",
    "CREATE TABLE fe (id INTEGER PRIMARY KEY)",
    "ALTER TABLE fe ADD COLUMN g AS (NULL) NOT NULL",
    "ALTER TABLE fe ADD COLUMN r INT REFERENCES fe(id) DEFAULT 1",
    "SELECT 'e1', group_concat(name, ',') FROM pragma_table_xinfo('se')",
    "SELECT 'e2', group_concat(name, ',') FROM pragma_table_xinfo('fe')",
    // bd-hh8k2: the new column's CHECK and generated expression get CREATE
    // TABLE's function resolution, on an empty table as on a non-empty one,
    // under stock's "error in table T after add column: " prefix.
    "CREATE TABLE ae (a)",
    "CREATE TABLE af (a)",
    "INSERT INTO af VALUES (1)",
    "ALTER TABLE ae ADD COLUMN g AS (abs(1, 2))",
    "ALTER TABLE ae ADD COLUMN c CHECK (sum(a) > 0)",
    "ALTER TABLE ae ADD COLUMN g AS (random())",
    "ALTER TABLE ae ADD COLUMN g AS (abs(sum(a), 2))",
    "ALTER TABLE af ADD COLUMN g AS (abs(1, 2))",
    "ALTER TABLE af ADD COLUMN c CHECK (count(*) > 0)",
    "ALTER TABLE af ADD COLUMN g AS (changes()) NOT NULL",
    "ALTER TABLE af ADD COLUMN c CHECK (abs(1, 2)) AS (sum(a))",
    "ALTER TABLE af ADD COLUMN d CHECK (abs(a ORDER BY a))",
    // Bound parameters, and the error carried from the CHECK into the
    // generated expression.
    "ALTER TABLE ae ADD COLUMN p CHECK (p > ?)",
    "ALTER TABLE af ADD COLUMN p AS (a + ?)",
    "ALTER TABLE ae ADD COLUMN p CHECK (? > 0) AS (a + abs(1, 2))",
    "ALTER TABLE af ADD COLUMN p CHECK (? > 0) AS (abs(1, 2))",
    "ALTER TABLE ae ADD COLUMN p CHECK (abs(1, sum(a)))",
    "ALTER TABLE ae ADD COLUMN c CHECK (random() IS NOT NULL)",
    "ALTER TABLE af ADD COLUMN g AS (max(a, 1))",
    "SELECT 'a1', group_concat(name, ',') FROM pragma_table_xinfo('ae')",
    "SELECT 'a2', group_concat(name, ',') FROM pragma_table_xinfo('af')",
    "SELECT 'a3', a, g FROM af",
];

/// Stock outcomes the keeper pins, so the scenario cannot pass by both engines
/// agreeing on something that no longer exercises the fix.
const BD_B2DSQ_PINNED: &[(&str, &str)] = &[
    (
        "ALTER TABLE f ADD COLUMN r3 INT REFERENCES f(id) DEFAULT 1",
        "ERR Cannot add a REFERENCES column with non-NULL default value",
    ),
    (
        "ALTER TABLE f ADD COLUMN r9 INT REFERENCES f(id) DEFAULT CURRENT_TIME",
        "ERR Cannot add a REFERENCES column with non-NULL default value",
    ),
    (
        "ALTER TABLE f ADD COLUMN g1 AS (a * 2) NOT NULL",
        "ERR NOT NULL constraint failed",
    ),
    ("ALTER TABLE g ADD COLUMN c5 AS (a * 2) NOT NULL", "OK"),
    (
        "ALTER TABLE w ADD COLUMN g AS (a * 2) NOT NULL CHECK (g > 100)",
        "ERR CHECK constraint failed",
    ),
    (
        "ALTER TABLE w2 ADD COLUMN g AS (a * 2) NOT NULL CHECK (g > 100)",
        "ERR NOT NULL constraint failed",
    ),
    (
        "ALTER TABLE h ADD COLUMN s1 INT DEFAULT 1.5",
        "ERR type mismatch on DEFAULT",
    ),
    ("ALTER TABLE ns ADD COLUMN b INT DEFAULT 'abc'", "OK"),
    (
        "SELECT 'e2', group_concat(name, ',') FROM pragma_table_xinfo('fe')",
        "[[\"'e2'\", \"'id,g,r'\"]]",
    ),
    (
        "ALTER TABLE sg ADD COLUMN g1 INT AS ('abc')",
        "ERR constraint failed",
    ),
    (
        "ALTER TABLE sg ADD COLUMN g4 INT AS (CASE WHEN a = 5 THEN NULL ELSE 'abc' END) NOT NULL",
        "ERR NOT NULL constraint failed",
    ),
    (
        "ALTER TABLE sg ADD COLUMN g6 INT AS ('abc') CHECK (a > 100)",
        "ERR constraint failed",
    ),
    (
        "ALTER TABLE sg ADD COLUMN g7 INT AS (CASE WHEN a = 6 THEN 'abc' ELSE 1 END) CHECK (a > 5)",
        "ERR CHECK constraint failed",
    ),
    (
        "ALTER TABLE sg ADD COLUMN g12 INT AS ('abc') CHECK (a > 100)",
        "ERR constraint failed",
    ),
    (
        "SELECT 's1', group_concat(name, ',') FROM pragma_table_xinfo('sg')",
        "[[\"'s1'\", \"'id,a,t1,t2,t3,t4,t5'\"]]",
    ),
    (
        "ALTER TABLE sgw ADD COLUMN g INT AS (CASE WHEN a = 5 THEN NULL ELSE 'abc' END) NOT NULL",
        "ERR constraint failed",
    ),
    ("ALTER TABLE ns ADD COLUMN g INT AS ('abc')", "OK"),
    (
        "SELECT 's3', group_concat(name, ',') FROM pragma_table_xinfo('sge')",
        "[[\"'s3'\", \"'id,a,g1,g3'\"]]",
    ),
    (
        "ALTER TABLE ae ADD COLUMN g AS (abs(1, 2))",
        "ERR error in table ae after add column: wrong number of arguments to function abs()",
    ),
    (
        "ALTER TABLE af ADD COLUMN g AS (changes()) NOT NULL",
        "ERR error in table af after add column: \
         non-deterministic functions prohibited in generated columns",
    ),
    (
        "ALTER TABLE af ADD COLUMN c CHECK (abs(1, 2)) AS (sum(a))",
        "ERR error in table af after add column: misuse of aggregate function sum()",
    ),
    (
        "ALTER TABLE af ADD COLUMN p AS (a + ?)",
        "ERR error in table af after add column: parameters prohibited in generated columns",
    ),
    (
        "ALTER TABLE ae ADD COLUMN p CHECK (? > 0) AS (a + abs(1, 2))",
        "ERR error in table ae after add column: parameters prohibited in CHECK constraints",
    ),
    (
        "SELECT 'a1', group_concat(name, ',') FROM pragma_table_xinfo('ae')",
        "[[\"'a1'\", \"'a,c'\"]]",
    ),
];

fn bd_b2dsq_render(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn bd_b2dsq_frank_outcome(conn: &Connection, sql: &str) -> String {
    if sql.starts_with("SELECT") {
        match conn.query(sql).await {
            Ok(rows) => {
                let rows: Vec<Vec<String>> = rows
                    .iter()
                    .map(|row| row.values().iter().map(bd_b2dsq_render).collect())
                    .collect();
                format!("{rows:?}")
            }
            Err(e) => format!("ERR {e}"),
        }
    } else {
        match conn.execute(sql).await {
            Ok(_) => "OK".to_owned(),
            Err(e) => format!("ERR {e}"),
        }
    }
}

fn bd_b2dsq_stock_rows(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<String> {
    let mut stmt = conn.prepare(sql)?;
    let n = stmt.column_count();
    let rows = stmt
        .query_map([], |row| {
            (0..n)
                .map(|i| {
                    Ok(match row.get::<_, rusqlite::types::Value>(i)? {
                        rusqlite::types::Value::Null => "NULL".to_owned(),
                        rusqlite::types::Value::Integer(x) => x.to_string(),
                        rusqlite::types::Value::Real(f) => format!("{f}"),
                        rusqlite::types::Value::Text(s) => format!("'{s}'"),
                        rusqlite::types::Value::Blob(b) => format!(
                            "X'{}'",
                            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                        ),
                    })
                })
                .collect::<rusqlite::Result<Vec<String>>>()
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(format!("{rows:?}"))
}

fn bd_b2dsq_stock_outcome(conn: &rusqlite::Connection, sql: &str) -> String {
    let outcome = if sql.starts_with("SELECT") {
        bd_b2dsq_stock_rows(conn, sql)
    } else {
        conn.execute_batch(sql).map(|()| "OK".to_owned())
    };
    outcome.unwrap_or_else(|e| format!("ERR {e}"))
}

#[test]
fn add_column_row_gated_checks_like_stock_bd_b2dsq() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            let (frank, stock) = if file_backed {
                let frank_path = dir.path().join("frank.db");
                (
                    Connection::open(frank_path.to_str().expect("utf-8 path"))
                        .await
                        .expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("stock.db")).expect("open stock"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open stock"),
                )
            };
            let mode = if file_backed { "file" } else { "memory" };
            for sql in BD_B2DSQ_STEPS {
                let expected = bd_b2dsq_stock_outcome(&stock, sql);
                let actual = bd_b2dsq_frank_outcome(&frank, sql).await;
                // An error matches when frank's message carries stock's. The
                // bare "constraint failed" (bd-922s5) ends the NOT NULL and
                // CHECK messages too, so it must match exactly.
                let agrees = match (expected.strip_prefix("ERR "), actual.strip_prefix("ERR ")) {
                    (Some("constraint failed"), Some(frank_msg)) => {
                        frank_msg == "constraint failed"
                    }
                    (Some(stock_msg), Some(frank_msg)) => frank_msg.contains(stock_msg),
                    (None, None) => expected == actual,
                    _ => false,
                };
                if !agrees {
                    mismatches.push(format!(
                        "[{mode}] {sql}\n  frank: {actual}\n  stock: {expected}"
                    ));
                }
                if let Some((_, pinned)) = BD_B2DSQ_PINNED.iter().find(|(pin, _)| pin == sql)
                    && expected != *pinned
                {
                    mismatches.push(format!(
                        "[{mode}] stock changed: {sql}\n  stock:  {expected}\n  pinned: {pinned}"
                    ));
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
