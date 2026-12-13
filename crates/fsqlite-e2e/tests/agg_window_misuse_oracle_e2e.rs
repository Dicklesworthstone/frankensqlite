//! bd-w1393 — Oracle-parity e2e: aggregate/window misuse error parity.
//!
//! SQLite rejects several constructs at prepare time: an aggregate in WHERE
//! ("misuse of aggregate"), a nested aggregate (`sum(count(*))`), and a window
//! function anywhere other than the SELECT list or ORDER BY (WHERE / HAVING /
//! GROUP BY). A reimplementation can easily be too permissive and run these
//! anyway. These check that frank errors exactly where rusqlite errors, with
//! valid-aggregate / valid-window controls confirming the legitimate forms still
//! work. The shared comparison treats (Err,Err) as agreement and flags an
//! engine that diverges (one errors, the other succeeds).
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

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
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
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR (frank rejected, csql accepted): {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => mismatches.push(format!(
                "CSQL_ERR (frank accepted, csql rejected): {q}\n  frank: {a:?}\n  csql: ERROR({e})"
            )),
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

async fn data() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, x INTEGER, g TEXT)",
        "INSERT INTO t VALUES (1,10,'a'),(2,20,'a'),(3,30,'b'),(4,5,'b')",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    (f, r)
}

/// bd-fuxgg: frank runs an aggregate placed in WHERE instead of rejecting it.
#[test]
fn aggregate_in_where_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                "SELECT * FROM t WHERE sum(x) > 5", // misuse of aggregate -> error both
                "SELECT * FROM t WHERE count(*) > 1", // error both
                "SELECT * FROM t WHERE max(x) = x", // error both
            ],
            "aggregate_in_where_is_rejected",
        )
        .await;
    });
}

/// bd-fuxgg: frank runs a nested aggregate (returns NULL) instead of rejecting.
#[test]
fn nested_aggregate_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                "SELECT sum(count(*)) FROM t", // nested aggregate -> error both
                "SELECT max(avg(x)) FROM t GROUP BY g", // error both
            ],
            "nested_aggregate_is_rejected",
        )
        .await;
    });
}

/// frank correctly rejects a window function in WHERE (matches SQLite).
#[test]
fn window_function_in_where_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &["SELECT x FROM t WHERE row_number() OVER () = 1"],
            "window_function_in_where_is_rejected",
        )
        .await;
    });
}

/// bd-fuxgg: frank accepts a window function in HAVING / GROUP BY (SQLite rejects
/// it; window functions are only allowed in SELECT and ORDER BY).
#[test]
fn window_function_in_having_or_group_by_is_rejected() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                "SELECT g FROM t GROUP BY g HAVING row_number() OVER () > 0",
                "SELECT x FROM t GROUP BY row_number() OVER ()",
            ],
            "window_function_in_having_or_group_by_is_rejected",
        )
        .await;
    });
}

#[test]
fn valid_aggregate_and_window_controls() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // The legitimate forms must still succeed and match.
                "SELECT sum(x), count(*), max(x) FROM t",
                "SELECT g, sum(x) FROM t GROUP BY g HAVING sum(x) > 25 ORDER BY g",
                "SELECT id, row_number() OVER (ORDER BY x) FROM t ORDER BY id",
                "SELECT id, x FROM t ORDER BY count(*) OVER () , id", // window in ORDER BY is allowed
            ],
            "valid_aggregate_and_window_controls",
        )
        .await;
    });
}

fn sqlite_base_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn strip_offset_suffix(msg: &str) -> &str {
    msg.split(" in ").next().unwrap_or(msg)
}

/// bd-h4lyw: reject aggregates/windows in JOIN ON, aggregates/windows in
/// INSERT ... SELECT WHERE / JOIN ON, and unresolved column references in
/// INSERT ... VALUES, matching live rusqlite (SQLite 3.54.1) in memory and
/// file-backed modes.
#[test]
fn resolution_errors_join_on_insert_select_and_values_bd_h4lyw() {
    asupersync::test_utils::run_test(|| async {
        let setup = [
            "CREATE TABLE h(a, b)",
            "INSERT INTO h VALUES (1, 'x'), (2, 'x'), (2, 'y'), (3, 'z')",
            "CREATE TABLE u(b)",
            "CREATE TABLE t(a)",
        ];

        // (sql, is_query, expected_error_substr_or_none)
        let cases: &[(&str, bool, Option<&str>)] = &[
            // 1. Aggregate / window in JOIN ON (and precedence + controls).
            (
                "SELECT h.a FROM h JOIN u ON count(*)",
                true,
                Some("misuse of aggregate function count()"),
            ),
            (
                "SELECT h.a FROM h LEFT JOIN u ON 0 AND count(*)",
                true,
                Some("misuse of aggregate function count()"),
            ),
            (
                "SELECT h.a FROM h JOIN u ON sum(h.a) > 0",
                true,
                Some("misuse of aggregate function sum()"),
            ),
            (
                "SELECT count(*) FROM h JOIN u ON count(*)",
                true,
                Some("misuse of aggregate: count()"),
            ),
            (
                "SELECT h.a FROM h JOIN u ON row_number() OVER ()",
                true,
                Some("misuse of window function row_number()"),
            ),
            (
                "SELECT h.a FROM h JOIN u ON count(nosuchcol)",
                true,
                Some("no such column: nosuchcol"),
            ),
            (
                "SELECT h.a FROM h JOIN u ON (SELECT count(*) FROM u) = 0 ORDER BY h.a",
                true,
                None,
            ),
            (
                "SELECT h.a FROM h LEFT JOIN u ON 0 AND nosuchcol ORDER BY h.a",
                true,
                None,
            ),
            // 2. Aggregate / window in INSERT ... SELECT WHERE / JOIN ON + CTAS + controls.
            (
                "INSERT INTO t SELECT a FROM h WHERE count(*)",
                false,
                Some("misuse of aggregate function count()"),
            ),
            (
                "INSERT INTO t SELECT a FROM h WHERE sum(a) > 0",
                false,
                Some("misuse of aggregate function sum()"),
            ),
            (
                "INSERT INTO t SELECT a FROM h JOIN u ON count(*)",
                false,
                Some("misuse of aggregate function count()"),
            ),
            (
                "INSERT INTO t SELECT a FROM h WHERE row_number() OVER ()",
                false,
                Some("misuse of window function row_number()"),
            ),
            (
                "CREATE TABLE ct_bad AS SELECT a FROM h WHERE count(*)",
                false,
                Some("misuse of aggregate function count()"),
            ),
            (
                "INSERT INTO t SELECT a FROM h GROUP BY a HAVING count(*) > 0",
                false,
                None,
            ),
            ("INSERT INTO t SELECT count(*) FROM h", false, None),
            (
                "INSERT INTO t SELECT a FROM h WHERE a IN (SELECT count(*) FROM u)",
                false,
                None,
            ),
            // 3. Column references in INSERT ... VALUES + precedence + controls.
            (
                "INSERT INTO t VALUES (abs(nosuchcol))",
                false,
                Some("no such column: nosuchcol"),
            ),
            (
                "INSERT INTO t VALUES (FALSE AND nosuchcol)",
                false,
                Some("no such column: nosuchcol"),
            ),
            (
                "INSERT INTO t VALUES (nosuchcol)",
                false,
                Some("no such column: nosuchcol"),
            ),
            ("INSERT INTO t VALUES (a)", false, Some("no such column: a")),
            (
                "INSERT INTO t VALUES (1 + a)",
                false,
                Some("no such column: a"),
            ),
            (
                "INSERT INTO t VALUES (0 AND abs(nosuchcol))",
                false,
                Some("no such column: nosuchcol"),
            ),
            (
                "INSERT INTO t VALUES (1 OR nosuchcol)",
                false,
                Some("no such column: nosuchcol"),
            ),
            (
                "INSERT INTO t VALUES (999), (abs(nosuchcol))",
                false,
                Some("no such column: nosuchcol"),
            ),
            // Precedence controls: missing target table / column beat VALUES refs;
            // VALUES column ref beats aggregate misuse.
            (
                "INSERT INTO nosuchtable VALUES (abs(nosuchcol))",
                false,
                Some("no such table: nosuchtable"),
            ),
            (
                "INSERT INTO t(nosuchtarget) VALUES (nosuchcol)",
                false,
                Some("table t has no column named nosuchtarget"),
            ),
            (
                "INSERT INTO t VALUES (count(nosuchcol))",
                false,
                Some("no such column: nosuchcol"),
            ),
            // Valid negative controls in INSERT ... VALUES.
            ("INSERT INTO t VALUES (0 AND nosuchcol)", false, None),
            ("INSERT INTO t VALUES (nosuchcol AND 0)", false, None),
            ("INSERT INTO t VALUES (nosuchcol IN ())", false, None),
            ("INSERT INTO t VALUES (\"nosuchcol\")", false, None),
            ("INSERT INTO t VALUES (length(\"foo\"))", false, None),
            ("INSERT INTO t VALUES ((SELECT max(a) FROM h))", false, None),
            ("SELECT a FROM t ORDER BY typeof(a), a", true, None),
        ];

        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (f, r) = if file_backed {
                let fp = dir.path().join("f_h4lyw.db").to_string_lossy().into_owned();
                let rp = dir.path().join("r_h4lyw.db");
                (
                    Connection::open(&fp).await.expect("open frank"),
                    rusqlite::Connection::open(&rp).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };

            for s in setup {
                f.execute(s).await.expect("setup frank");
                r.execute_batch(s).expect("setup rusqlite");
            }

            let mut mismatches = Vec::new();
            for &(sql, is_query, expected_err) in cases {
                let stock = if is_query {
                    sqlite_rows(&r, sql)
                } else {
                    r.execute_batch(sql)
                        .map(|()| Vec::new())
                        .map_err(sqlite_base_message)
                };
                let frank = if is_query {
                    frank_rows(&f, sql).await
                } else {
                    f.execute(sql)
                        .await
                        .map(|_| Vec::new())
                        .map_err(|e| e.to_string())
                };

                match (expected_err, &frank, &stock) {
                    (None, Ok(fr), Ok(sr)) if fr == sr => {}
                    (Some(want), Err(fe), Err(se)) => {
                        let fe_base = strip_offset_suffix(fe);
                        if !se.contains(want) {
                            panic!(
                                "(file_backed={file_backed}) stock error changed for `{sql}`: got `{se}`, expected `{want}`"
                            );
                        }
                        if fe_base != want {
                            mismatches.push(format!(
                                "(file_backed={file_backed}) ERR_MSG `{sql}`\n  frank: `{fe}` (base `{fe_base}`)\n  stock: `{se}` (expected `{want}`)"
                            ));
                        }
                    }
                    _ => mismatches.push(format!(
                        "(file_backed={file_backed}) `{sql}`\n  frank: {frank:?}\n  stock: {stock:?}"
                    )),
                }
            }

            // Also confirm prepared-statement path rejects all three defect classes.
            for prep_sql in [
                "SELECT h.a FROM h LEFT JOIN u ON 0 AND count(*)",
                "INSERT INTO t SELECT a FROM h WHERE count(*)",
                "INSERT INTO t VALUES (abs(nosuchcol))",
                "INSERT INTO t VALUES (FALSE AND nosuchcol)",
            ] {
                assert!(
                    r.prepare(prep_sql).is_err(),
                    "stock prepare should fail for `{prep_sql}`"
                );
                if f.prepare(prep_sql).await.is_ok() {
                    mismatches.push(format!(
                        "(file_backed={file_backed}) prepare unexpectedly succeeded for `{prep_sql}`"
                    ));
                }
            }

            assert!(
                mismatches.is_empty(),
                "bd-h4lyw (file_backed={file_backed}): {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}
