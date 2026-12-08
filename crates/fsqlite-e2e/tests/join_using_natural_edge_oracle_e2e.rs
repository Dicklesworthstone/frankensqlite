//! bd-8km51 — Oracle-parity e2e: JOIN USING / NATURAL edge cases vs rusqlite.
//!
//! join_types_oracle covers the USING/NATURAL coalescing happy paths. These
//! corners are pinned here: (1) `USING (col)` where `col` is not present in BOTH
//! tables is an error ("cannot join using column ... not present in both
//! tables"); (2) a NATURAL JOIN between tables with NO common column names is NOT
//! an error — it degrades to a cross join (every combination); (3) an ON or USING
//! clause on a FROM clause's first item, including the UPSERT parsing ambiguity
//! of INSERT ... SELECT (bd-5o895); and (4) an ON CONFLICT clause after a
//! targetless one (bd-6k8r5). Compared against rusqlite.
#![recursion_limit = "512"]

use fsqlite::Connection;
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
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

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

/// Stock's own message, without the statement text and offset rusqlite adds.
fn stock_error(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(stock_error)?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(stock_error)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_error)
}

async fn engines() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in [
        "CREATE TABLE a (id INTEGER, x TEXT)",
        "INSERT INTO a VALUES (1,'ax1'),(2,'ax2')",
        "CREATE TABLE b (id INTEGER, y TEXT)",
        "INSERT INTO b VALUES (1,'by1'),(3,'by3')",
        "CREATE TABLE c (p INTEGER)",
        "INSERT INTO c VALUES (10),(20)",
        "CREATE TABLE d (q INTEGER)",
        "INSERT INTO d VALUES (100),(200)",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    (f, r)
}

async fn check(queries: &[&str], label: &str) {
    let (f, r) = engines().await;
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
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
fn join_using_valid_column_ok() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[
                // 'id' is in both -> coalesced join (id=1 matches)
                "SELECT * FROM a JOIN b USING (id) ORDER BY id", // (1,'ax1','by1')
            ],
            "join_using_valid_column_ok",
        )
        .await;
    });
}

#[test]
fn join_using_nonexistent_column_rejected() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[
                "SELECT * FROM a JOIN b USING (nope)", // in neither table
                "SELECT * FROM a JOIN b USING (x)",    // only in a, not b
            ],
            "join_using_nonexistent_column_rejected",
        )
        .await;
    });
}

#[test]
fn natural_join_no_common_columns_is_cross_join() {
    asupersync::test_utils::run_test(|| async {
        check(
            &[
                // c and d share no column names -> NATURAL JOIN degrades to cross join
                "SELECT p, q FROM c NATURAL JOIN d ORDER BY p, q",
                // (10,100),(10,200),(20,100),(20,200)
                "SELECT count(*) FROM c NATURAL JOIN d", // 4
            ],
            "natural_join_no_common_columns_is_cross_join",
        )
        .await;
    });
}

/// Setup for the statement cases below: `s` is read, `t` is written.
const STATEMENT_SETUP: &[&str] = &[
    "CREATE TABLE s (a, b)",
    "INSERT INTO s VALUES (2, 30)",
    "CREATE TABLE t (a PRIMARY KEY, b)",
    "INSERT INTO t VALUES (2, 10)",
];

const JOIN_REQUIRED_ON: &str = "ERR a JOIN clause is required before ON";
const JOIN_REQUIRED_USING: &str = "ERR a JOIN clause is required before USING";

/// bd-5o895 cases and what sqlite 3.54.1 does with each after
/// `STATEMENT_SETUP` (format of `statement_outcome`).
const FIRST_ITEM_CASES: &[(&str, &str)] = &[
    ("SELECT * FROM s ON 1", JOIN_REQUIRED_ON),
    ("SELECT * FROM s USING (a)", JOIN_REQUIRED_USING),
    (
        "SELECT * FROM s AS x ON x.a = 2 WHERE nope",
        JOIN_REQUIRED_ON,
    ),
    ("SELECT * FROM nosuch ON 1", JOIN_REQUIRED_ON),
    ("SELECT * FROM (SELECT 1) ON 1", JOIN_REQUIRED_ON),
    ("SELECT * FROM json_each('[1]') ON 1", JOIN_REQUIRED_ON),
    (
        "SELECT * FROM (s JOIN s AS s2 USING (a)) ON 1",
        JOIN_REQUIRED_ON,
    ),
    (
        "SELECT * FROM s, (s AS s2 USING (a) JOIN s AS s3)",
        JOIN_REQUIRED_USING,
    ),
    ("SELECT 1 IN (SELECT a FROM s ON 1)", JOIN_REQUIRED_ON),
    (
        "WITH c AS (SELECT * FROM s ON 1) SELECT 1",
        JOIN_REQUIRED_ON,
    ),
    (
        "SELECT * FROM s ON 1 ORDER BY 1 UNION SELECT 1, 2",
        JOIN_REQUIRED_ON,
    ),
    ("SELECT * FROM s ON 1 CROSS", JOIN_REQUIRED_ON),
    (
        "UPDATE s SET b = 1 FROM s AS z ON 1 WHERE 1",
        JOIN_REQUIRED_ON,
    ),
    (
        "INSERT INTO t SELECT * FROM s ON 1 ON CONFLICT DO NOTHING",
        JOIN_REQUIRED_ON,
    ),
    (
        "INSERT INTO t SELECT * FROM s ON 1 RETURNING *",
        JOIN_REQUIRED_ON,
    ),
    (
        "INSERT INTO t SELECT * FROM s ON CONFLICT",
        JOIN_REQUIRED_ON,
    ),
    ("CREATE VIEW v AS SELECT * FROM s ON 1", JOIN_REQUIRED_ON),
    // The token after the clause cannot continue the statement there.
    (
        "INSERT INTO t SELECT * FROM s ON CONFLICT DO NOTHING",
        "ERR near \"DO\": syntax error",
    ),
    (
        "INSERT INTO t SELECT * FROM s AS x ON CONFLICT(a) DO UPDATE SET b = 1",
        "ERR near \"DO\": syntax error",
    ),
    (
        "INSERT INTO t SELECT 9, 9 UNION ALL SELECT * FROM s ON CONFLICT DO NOTHING",
        "ERR near \"DO\": syntax error",
    ),
    (
        "INSERT INTO t SELECT * FROM (SELECT * FROM s) ON CONFLICT DO NOTHING",
        "ERR near \"DO\": syntax error",
    ),
    (
        "WITH c AS (SELECT * FROM s) INSERT INTO t SELECT * FROM c ON CONFLICT DO NOTHING",
        "ERR near \"DO\": syntax error",
    ),
    ("SELECT * FROM s ON 1 ON 2", "ERR near \"ON\": syntax error"),
    (
        "SELECT * FROM s ON 1 RETURNING 1",
        "ERR near \"RETURNING\": syntax error",
    ),
    ("SELECT * FROM s ON 1 x", "ERR near \"x\": syntax error"),
    (
        "SELECT * FROM s USING (a) ON 1",
        "ERR near \"ON\": syntax error",
    ),
    ("SELECT * FROM s USING a", "ERR near \"a\": syntax error"),
    (
        "UPDATE s SET b = 1 FROM s AS z ON 1 GROUP BY 1",
        "ERR near \"GROUP\": syntax error",
    ),
    // Controls: a later item takes ON or USING; an INSERT ... SELECT whose
    // FROM does not end in an item without one keeps its upsert.
    (
        "SELECT * FROM s, s AS s2 ON s.a = s2.a",
        "2|30|2|30 / t: 2|10",
    ),
    (
        "SELECT * FROM s JOIN s AS s2 USING (a)",
        "2|30|30 / t: 2|10",
    ),
    (
        "INSERT INTO t SELECT * FROM s WHERE true \
         ON CONFLICT(a) DO UPDATE SET b = excluded.b + t.b",
        " / t: 2|40",
    ),
    (
        "INSERT INTO t SELECT * FROM s ORDER BY a ON CONFLICT DO NOTHING",
        " / t: 2|10",
    ),
    (
        "INSERT INTO t SELECT s.* FROM s JOIN s AS s2 ON 1 ON CONFLICT(a) DO UPDATE SET b = 5",
        " / t: 2|5",
    ),
    (
        "INSERT INTO t SELECT s.* FROM s, s AS s2 ON CONFLICT DO NOTHING",
        "ERR near \"DO\": syntax error",
    ),
];

/// bd-6k8r5 cases, as `FIRST_ITEM_CASES`.
const TARGETLESS_UPSERT_CASES: &[(&str, &str)] = &[
    (
        "INSERT INTO t VALUES (2, 10) ON CONFLICT DO NOTHING ON CONFLICT(a) DO NOTHING",
        "ERR near \"ON\": syntax error",
    ),
    (
        "INSERT INTO t VALUES (2, 10) ON CONFLICT DO UPDATE SET b = 1 ON CONFLICT(a) DO NOTHING",
        "ERR near \"ON\": syntax error",
    ),
    (
        "INSERT INTO t VALUES (2, 10) ON CONFLICT(a) DO NOTHING ON CONFLICT DO NOTHING",
        " / t: 2|10",
    ),
    (
        "INSERT INTO t VALUES (2, 99) ON CONFLICT(a) DO UPDATE SET b = excluded.b \
         ON CONFLICT DO NOTHING",
        " / t: 2|99",
    ),
];

fn join_rows(rows: &[Vec<String>]) -> String {
    rows.iter()
        .map(|row| row.join("|"))
        .collect::<Vec<_>>()
        .join(";")
}

/// Whether a case's statement returns the rows compared (the others are
/// compared by `t` afterwards).
fn reads_rows(sql: &str) -> bool {
    sql.starts_with("SELECT")
}

/// What `sql` does after `STATEMENT_SETUP`: `ERR <message>`, or its rows
/// (`|` between values, `;` between rows; none for other statements), then
/// ` / t: ` and the rows of `t`.
fn statement_outcome(rows: Result<Vec<Vec<String>>, String>, t: &[Vec<String>]) -> String {
    match rows {
        Err(message) => format!("ERR {message}"),
        Ok(rows) => format!("{} / t: {}", join_rows(&rows), join_rows(t)),
    }
}

fn stock_outcome(sql: &str) -> String {
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for statement in STATEMENT_SETUP {
        r.execute_batch(statement)
            .unwrap_or_else(|e| panic!("rusqlite setup `{statement}`: {e}"));
    }
    let rows = sqlite_rows(&r, sql);
    let t = sqlite_rows(&r, "SELECT * FROM t ORDER BY a").expect("stock t");
    statement_outcome(rows, &t)
}

async fn frank_outcome(path: &str, prepared: bool, sql: &str) -> String {
    let f = Connection::open(path).await.expect("open frank");
    for statement in STATEMENT_SETUP {
        f.execute(statement)
            .await
            .unwrap_or_else(|e| panic!("frank setup `{statement}`: {e}"));
    }
    let rows = if prepared {
        match f.prepare(sql).await {
            Err(e) => Err(e.to_string()),
            Ok(statement) if reads_rows(sql) => statement
                .query()
                .await
                .map(|rows| {
                    rows.iter()
                        .map(|row| row.values().iter().map(render_frank).collect())
                        .collect()
                })
                .map_err(|e| format!("refused after prepare: {e}")),
            Ok(statement) => statement
                .execute()
                .await
                .map(|_| Vec::new())
                .map_err(|e| format!("refused after prepare: {e}")),
        }
    } else if reads_rows(sql) {
        frank_rows(&f, sql).await
    } else {
        f.execute(sql)
            .await
            .map(|_| Vec::new())
            .map_err(|e| e.to_string())
    };
    let t = frank_rows(&f, "SELECT * FROM t ORDER BY a")
        .await
        .expect("frank t");
    statement_outcome(rows, &t)
}

/// Runs each case live against rusqlite (which must still answer as pinned)
/// and fsqlite in memory and on disk, ad hoc and prepared, comparing the
/// exact outcome.
async fn check_statement_cases(tag: &str, cases: &[(&str, &str)]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut failures = Vec::new();
    for (index, (sql, pinned)) in cases.iter().enumerate() {
        let stock = stock_outcome(sql);
        if stock != *pinned {
            failures.push(format!(
                "STOCK DRIFT `{sql}`: stock {stock:?}, pinned {pinned:?}"
            ));
        }
        for (mode, file, prepared) in [
            ("memory/adhoc", None, false),
            ("memory/prepared", None, true),
            ("file/adhoc", Some("a"), false),
            ("file/prepared", Some("p"), true),
        ] {
            let path = file.map_or_else(
                || ":memory:".to_owned(),
                |suffix| {
                    dir.path()
                        .join(format!("{tag}_{index}_{suffix}.db"))
                        .to_string_lossy()
                        .into_owned()
                },
            );
            let frank = frank_outcome(&path, prepared, sql).await;
            if frank != stock {
                failures.push(format!("{mode} `{sql}`: frank {frank:?}, stock {stock:?}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{tag}: {} failure(s)\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// bd-5o895: SQLite's grammar takes an ON or USING clause after any FROM
/// item and refuses it on the first one ("a JOIN clause is required before
/// ON") once the token after it continues the statement; a token that
/// cannot is a syntax error there instead. fsqlite called every such clause
/// a syntax error near ON, and ran `INSERT ... SELECT ... FROM s ON CONFLICT
/// ...` as an upsert where SQLite reads ON as the item's join constraint.
#[test]
fn first_from_item_on_or_using_needs_a_join_clause_like_stock_bd_5o895() {
    asupersync::test_utils::run_test(|| async {
        check_statement_cases("bd-5o895", FIRST_ITEM_CASES).await;
    });
}

/// bd-6k8r5: SQLite's grammar ends the ON CONFLICT list at a clause without
/// a conflict target, so another clause is a syntax error near its ON.
#[test]
fn upsert_clause_after_a_targetless_one_is_a_syntax_error_like_stock_bd_6k8r5() {
    asupersync::test_utils::run_test(|| async {
        check_statement_cases("bd-6k8r5", TARGETLESS_UPSERT_CASES).await;
    });
}
