//! bd-zk8sp — Oracle-parity e2e: RAISE() trigger resolution forms vs rusqlite.
//!
//! A trigger body's `SELECT RAISE(...)` can resolve four ways, and the
//! differences between them are subtle — exactly where a clean-room engine tends
//! to over-simplify:
//!   * `RAISE(ABORT, msg)` — the current statement fails AND all of its changes
//!     (rows inserted before the failing one) are rolled back; the surrounding
//!     transaction survives.
//!   * `RAISE(FAIL, msg)`  — the current statement fails but rows already changed
//!     earlier in the same statement are KEPT (no statement-level rollback).
//!   * `RAISE(ROLLBACK, msg)` — the entire transaction is rolled back, including
//!     changes made before the failing statement.
//!   * `RAISE(IGNORE)` — the current row (and the rest of this trigger program)
//!     is silently abandoned with NO error; the statement keeps going.
//! Each uses a BEFORE INSERT trigger that fires on one row of a multi-row insert,
//! then inspects the surviving table state. rusqlite is the oracle.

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

/// SQLite's own message for a rusqlite error. rusqlite renders an error that
/// names a token of the input as "<message> in <sql> at offset <n>".
fn sqlite_message(error: rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(sqlite_message)?;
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
    .map_err(sqlite_message)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(sqlite_message)
}

/// Run setup statements asserting per-statement success/failure agreement, then
/// compare the result of each query. A statement that errors on BOTH engines
/// (e.g. the RAISE-triggering INSERT) counts as agreement — the point of the test
/// is the surviving table state, captured by the queries.
async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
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
fn raise_abort_rolls_back_statement() {
    asupersync::test_utils::run_test(|| async {
        // ABORT on row 3 -> the whole multi-row INSERT is undone, table stays empty.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 3 \
                 BEGIN SELECT RAISE(ABORT, 'no 3'); END",
                "INSERT INTO t VALUES (1),(2),(3),(4)", // errors on both
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ], // [] (ABORT undid rows 1,2)
            "raise_abort_rolls_back_statement",
        )
        .await;
    });
}

#[test]
fn raise_fail_keeps_prior_rows() {
    asupersync::test_utils::run_test(|| async {
        // FAIL on row 3 -> rows inserted before it (1,2) are KEPT; 3,4 are not.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 3 \
                 BEGIN SELECT RAISE(FAIL, 'fail 3'); END",
                "INSERT INTO t VALUES (1),(2),(3),(4)", // errors on both
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ], // [1,2] (FAIL kept prior rows)
            "raise_fail_keeps_prior_rows",
        )
        .await;
    });
}

#[test]
fn raise_rollback_undoes_whole_transaction() {
    asupersync::test_utils::run_test(|| async {
        // ROLLBACK undoes the entire transaction, including the (10) row inserted
        // before the failing statement.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 99 \
                 BEGIN SELECT RAISE(ROLLBACK, 'rb'); END",
                "BEGIN",
                "INSERT INTO t VALUES (10)", // a prior change in the txn
                "INSERT INTO t VALUES (99)", // triggers ROLLBACK -> errors on both
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ], // [] (whole txn rolled back, even the 10)
            "raise_rollback_undoes_whole_transaction",
        )
        .await;
    });
}

#[test]
fn raise_ignore_skips_row_no_error() {
    asupersync::test_utils::run_test(|| async {
        // IGNORE silently drops row 3 and continues -> 1,2,4 inserted, no error.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 3 \
                 BEGIN SELECT RAISE(IGNORE); END",
                "INSERT INTO t VALUES (1),(2),(3),(4)", // succeeds on both (no error)
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ], // [1,2,4] (3 ignored)
            "raise_ignore_skips_row_no_error",
        )
        .await;
    });
}

#[test]
fn gh448_raise_fail_updates_changes_and_total_changes() {
    asupersync::test_utils::run_test(|| async {
        // GH#448 (bd-sf0pl):
        // 1. When BEFORE INSERT raises RAISE(FAIL) on the very first row after a
        //    prior multi-row DML statement, changes() must reset to 0 rather than
        //    returning the previous statement's stale count.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 99 \
                 BEGIN SELECT RAISE(FAIL, 'fail first row'); END",
                "INSERT INTO t VALUES (10), (20)",
                "INSERT INTO t VALUES (99)", // fails on row 1 via BEFORE INSERT RAISE(FAIL)
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ],
            "gh448_before_insert_first_row_raise_fail_resets_changes_to_zero",
        )
        .await;

        // 2. Multi-row INSERT failing on row 3 via BEFORE INSERT RAISE(FAIL)
        //    after a prior 5-row INSERT must report changes() = 2 (not 5 or 0),
        //    and total_changes() = 7.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t WHEN NEW.x = 3 \
                 BEGIN SELECT RAISE(FAIL, 'fail 3'); END",
                "INSERT INTO t VALUES (10),(20),(30),(40),(50)",
                "INSERT INTO t VALUES (1),(2),(3),(4)",
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ],
            "gh448_before_insert_mid_statement_raise_fail_changes",
        )
        .await;

        // 3. Multi-row INSERT with a trigger body that logs to an audit table
        //    before raising RAISE(FAIL) on row 2: both row 1 in `t` and the
        //    audit rows from row 1 and row 2 survive, and changes()/total_changes()
        //    match stock SQLite.
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TABLE audit (logged_x INTEGER)",
                "CREATE TRIGGER tr BEFORE INSERT ON t BEGIN \
                 INSERT INTO audit VALUES (NEW.x); \
                 SELECT CASE WHEN NEW.x = 2 THEN RAISE(FAIL, 'stop on 2') END; \
                 END",
                "INSERT INTO t VALUES (100),(200)",
                "INSERT INTO t VALUES (1),(2),(3)",
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT logged_x FROM audit ORDER BY rowid",
                "SELECT changes(), total_changes()",
            ],
            "gh448_before_insert_trigger_dml_then_raise_fail",
        )
        .await;

        // 4. AFTER INSERT, AFTER UPDATE, and AFTER DELETE triggers raising
        //    RAISE(FAIL) mid-statement preserve the row that fired the AFTER
        //    trigger and report matching changes()/total_changes().
        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "CREATE TRIGGER tr_ai AFTER INSERT ON t WHEN NEW.x = 2 \
                 BEGIN SELECT RAISE(FAIL, 'after insert fail 2'); END",
                "INSERT INTO t VALUES (1),(2),(3)",
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ],
            "gh448_after_insert_raise_fail_changes",
        )
        .await;

        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "INSERT INTO t VALUES (1),(2),(3)",
                "CREATE TRIGGER tr_au AFTER UPDATE ON t WHEN NEW.x = 20 \
                 BEGIN SELECT RAISE(FAIL, 'after update fail 20'); END",
                "UPDATE t SET x = x * 10",
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ],
            "gh448_after_update_raise_fail_changes",
        )
        .await;

        scenario(
            &[
                "CREATE TABLE t (x INTEGER)",
                "INSERT INTO t VALUES (1),(2),(3)",
                "CREATE TRIGGER tr_ad AFTER DELETE ON t WHEN OLD.x = 2 \
                 BEGIN SELECT RAISE(FAIL, 'after delete fail 2'); END",
                "DELETE FROM t",
            ],
            &[
                "SELECT x FROM t ORDER BY x",
                "SELECT changes(), total_changes()",
            ],
            "gh448_after_delete_raise_fail_changes",
        )
        .await;
    });
}

/// Stock's pinned answer to one step of the bd-6potf keeper.
#[derive(Debug)]
enum Stock {
    Rows(&'static [&'static [&'static str]]),
    Error(&'static str),
}

const RAISE_OUTSIDE: &str = "RAISE() may only be used within a trigger-program";

/// bd-6potf: a RAISE in an expression that the trigger RAISE recognizer does
/// not evaluate itself is coded into the statement's program, as stock codes
/// it. In a trigger body that covers an UPDATE / INSERT / DELETE value or
/// WHERE, INSERT ... SELECT, a multi-row VALUES, and a RAISE argument of
/// coalesce / ifnull / iif. fsqlite coded it as NULL there, so it wrote NULL
/// into the row or ignored the RAISE. The keeper checks the stock behaviour of
/// each action:
/// - IGNORE keeps the rows the statement already changed and abandons the
///   rest of the trigger program.
/// - FAIL keeps rows; ABORT undoes the statement; ROLLBACK ends the
///   transaction.
/// - coalesce / ifnull / iif evaluate an argument only when they reach it.
///
/// Outside a trigger program stock refuses every RAISE it codes, including a
/// CHECK constraint's and CASE / iif / coalesce operands. It accepts a RAISE
/// only where its AND / OR simplification drops it: `0 AND RAISE(...)` and
/// `1 OR RAISE(...)`, in a value or a WHERE. fsqlite coded those RAISEs as
/// NULL: the CHECK passed, UPDATE wrote NULL, DELETE matched nothing.
///
/// A RAISE that the row interpreter reaches (a WHEN clause, a scalar
/// subquery, a FROM-less SELECT's WHERE) acts as a coded one; fsqlite failed
/// with "not implemented". The DDL that codes an expression refuses a RAISE
/// it keeps: CREATE TABLE for a VIRTUAL column (fsqlite accepted it), and
/// CREATE INDEX for a key or a partial WHERE (fsqlite gave a "malformed
/// CREATE INDEX" text, and refused `0 AND RAISE(...)` too).
///
/// Every step pins stock's rows or message (live rusqlite 3.54.1), so a
/// comparison cannot pass vacuously. It runs in memory and file-backed and
/// reports every mismatch at once.
#[test]
#[allow(clippy::too_many_lines)]
fn coded_raise_matches_stock_bd_6potf() {
    asupersync::test_utils::run_test(|| async {
        let steps: &[(&str, Stock)] = &[
            (
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v)",
                Stock::Rows(&[]),
            ),
            ("CREATE TABLE x(a)", Stock::Rows(&[])),
            ("CREATE TABLE ins(a)", Stock::Rows(&[])),
            (
                "CREATE TABLE c(a CHECK (RAISE(ABORT, 'chk')))",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO x VALUES (1), (5), (7)", Stock::Rows(&[])),
            // Outside a trigger program.
            ("SELECT RAISE(IGNORE)", Stock::Error(RAISE_OUTSIDE)),
            (
                "SELECT 0 AND RAISE(ABORT, 'x'), 1 OR RAISE(ABORT, 'x'), \
                 RAISE(ABORT, 'x') OR 7, (0 OR 1) OR RAISE(ABORT, 'x')",
                Stock::Rows(&[&["0", "1", "1", "1"]]),
            ),
            (
                "SELECT a FROM x WHERE 0 AND RAISE(ABORT, 'x')",
                Stock::Rows(&[]),
            ),
            (
                "SELECT a FROM x WHERE a = 1 OR 1 OR RAISE(ABORT, 'x')",
                Stock::Rows(&[&["1"], &["5"], &["7"]]),
            ),
            (
                "SELECT a FROM x WHERE a = 1 AND RAISE(ABORT, 'x')",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT a, coalesce(a, RAISE(ABORT, 'x')) FROM x",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT CASE WHEN 0 THEN RAISE(ABORT, 'x') END",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT iif(0, RAISE(ABORT, 'x'), 1)",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT -1 OR RAISE(ABORT, 'x')",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "UPDATE x SET a = RAISE(FAIL, 'u') WHERE a = 1",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "UPDATE x SET a = a WHERE 0 AND RAISE(ABORT, 'x')",
                Stock::Rows(&[]),
            ),
            (
                "DELETE FROM x WHERE 0 AND RAISE(ABORT, 'x')",
                Stock::Rows(&[]),
            ),
            (
                "DELETE FROM x WHERE RAISE(ROLLBACK, 'd')",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "INSERT INTO x VALUES (RAISE(ABORT, 'i'))",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "INSERT INTO x SELECT RAISE(ABORT, 'is') FROM x WHERE 0",
                Stock::Error(RAISE_OUTSIDE),
            ),
            ("INSERT INTO c VALUES (1)", Stock::Error(RAISE_OUTSIDE)),
            (
                "SELECT group_concat(a) FROM x",
                Stock::Rows(&[&["'1,5,7'"]]),
            ),
            // IGNORE in an UPDATE keeps the row it already changed (1 -> 101)
            // and abandons the rest of the program (no -1 row).
            (
                "CREATE TRIGGER r1 AFTER INSERT ON t WHEN new.v = 1 BEGIN \
                 UPDATE x SET a = CASE WHEN a = 5 THEN RAISE(IGNORE) ELSE a + 100 END; \
                 INSERT INTO x VALUES (-1); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (1, 1)", Stock::Rows(&[])),
            (
                "SELECT group_concat(a) FROM x",
                Stock::Rows(&[&["'101,5,7'"]]),
            ),
            // IGNORE in INSERT ... SELECT keeps the row inserted before it.
            (
                "CREATE TRIGGER r2 AFTER INSERT ON t WHEN new.v = 2 BEGIN \
                 INSERT INTO ins SELECT CASE WHEN a = 5 THEN RAISE(IGNORE) ELSE a END FROM x; \
                 END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (2, 2)", Stock::Rows(&[])),
            (
                "SELECT group_concat(a) FROM ins",
                Stock::Rows(&[&["'101'"]]),
            ),
            // IGNORE in a multi-row VALUES keeps the first row, not the rest.
            (
                "CREATE TRIGGER r3 AFTER INSERT ON t WHEN new.v = 3 BEGIN \
                 INSERT INTO ins VALUES (1), (RAISE(IGNORE)), (3); \
                 INSERT INTO ins VALUES (4); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (3, 3)", Stock::Rows(&[])),
            (
                "SELECT group_concat(a) FROM ins",
                Stock::Rows(&[&["'101,1'"]]),
            ),
            // ABORT undoes the firing statement.
            (
                "CREATE TRIGGER r4 AFTER INSERT ON t WHEN new.v = 4 BEGIN \
                 UPDATE x SET a = RAISE(ABORT, 'upd') WHERE a = 7; END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (4, 4)", Stock::Error("upd")),
            // FAIL keeps the rows changed before it (t's row 5, 101 -> 1101).
            (
                "CREATE TRIGGER r5 AFTER INSERT ON t WHEN new.v = 5 BEGIN \
                 UPDATE x SET a = CASE WHEN a = 5 THEN RAISE(FAIL, 'f5') ELSE a + 1000 END; \
                 END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (5, 5)", Stock::Error("f5")),
            (
                "SELECT (SELECT group_concat(id) FROM t), (SELECT group_concat(a) FROM x)",
                Stock::Rows(&[&["'1,2,3,5'", "'1101,5,7'"]]),
            ),
            // coalesce / ifnull / iif reach a RAISE argument only when stock
            // does: never for a non-NULL v, so row 62 is inserted.
            (
                "CREATE TRIGGER r6 BEFORE INSERT ON t BEGIN \
                 SELECT coalesce(new.v, RAISE(ABORT, 'null v')); \
                 SELECT ifnull(new.v, RAISE(ABORT, 'null v2')); \
                 SELECT 1 + iif(new.v = 61, RAISE(ABORT, 'iif'), 1); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (60, NULL)", Stock::Error("null v")),
            ("INSERT INTO t VALUES (61, 61)", Stock::Error("iif")),
            ("INSERT INTO t VALUES (62, 62)", Stock::Rows(&[])),
            // A RAISE that is never reached, or that AND / OR drops.
            (
                "CREATE TRIGGER r7 BEFORE INSERT ON t WHEN new.v = 7 BEGIN \
                 SELECT 0 AND RAISE(ABORT, 'folded'); \
                 SELECT RAISE(ABORT, 'never') FROM x WHERE 0; \
                 UPDATE x SET a = a WHERE 0 AND RAISE(ABORT, 'w'); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (7, 7)", Stock::Rows(&[])),
            // ROLLBACK ends the explicit transaction (row 80 is gone).
            (
                "CREATE TRIGGER r8 AFTER INSERT ON t WHEN new.v = 8 BEGIN \
                 DELETE FROM x WHERE RAISE(ROLLBACK, 'rb') IS NULL; END",
                Stock::Rows(&[]),
            ),
            ("BEGIN", Stock::Rows(&[])),
            ("INSERT INTO ins VALUES (80)", Stock::Rows(&[])),
            ("INSERT INTO t VALUES (8, 8)", Stock::Error("rb")),
            (
                "COMMIT",
                Stock::Error("cannot commit - no transaction is active"),
            ),
            (
                "SELECT (SELECT group_concat(id) FROM t), (SELECT group_concat(a) FROM ins), \
                 (SELECT group_concat(a) FROM x)",
                Stock::Rows(&[&["'1,2,3,5,7,62'", "'101,1'", "'1101,5,7'"]]),
            ),
            // The row interpreter reaches a RAISE as a coded program does: in
            // a WHEN clause (IGNORE skips a BEFORE trigger's row, 2 and 7), a
            // scalar subquery (IGNORE abandons an AFTER trigger's program, so
            // 4 is not logged) and a FROM-less SELECT's WHERE.
            (
                "CREATE TABLE w(id INTEGER PRIMARY KEY, v)",
                Stock::Rows(&[]),
            ),
            ("CREATE TABLE wl(a)", Stock::Rows(&[])),
            (
                "CREATE TRIGGER w1 BEFORE INSERT ON w \
                 WHEN new.v = 1 AND RAISE(ABORT, 'when') BEGIN SELECT 1; END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (1, 1)", Stock::Error("when")),
            (
                "CREATE TRIGGER w2 BEFORE INSERT ON w WHEN new.v BETWEEN 2 AND 3 \
                 AND (new.v = 3 OR coalesce(NULL, RAISE(IGNORE))) BEGIN \
                 INSERT INTO wl VALUES (new.v); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (2, 2), (3, 3)", Stock::Rows(&[])),
            (
                "CREATE TRIGGER w3 AFTER INSERT ON w WHEN new.v BETWEEN 4 AND 5 BEGIN \
                 SELECT (SELECT RAISE(IGNORE) WHERE new.v = 4); \
                 INSERT INTO wl VALUES (new.v); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (4, 4), (5, 5)", Stock::Rows(&[])),
            (
                "CREATE TRIGGER w4 BEFORE INSERT ON w WHEN new.v = 6 BEGIN \
                 SELECT (SELECT RAISE(ABORT, 'sub')); END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (6, 6)", Stock::Error("sub")),
            (
                "CREATE TRIGGER w5 BEFORE INSERT ON w WHEN new.v BETWEEN 7 AND 8 BEGIN \
                 SELECT iif(new.v = 7, RAISE(IGNORE), 1) WHERE new.v > 0; END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (7, 7), (8, 8)", Stock::Rows(&[])),
            (
                "CREATE TRIGGER w6 BEFORE INSERT ON w WHEN new.v BETWEEN 9 AND 10 BEGIN \
                 SELECT coalesce(new.v, RAISE(ABORT, 'coal')) WHERE new.v = 9; \
                 SELECT coalesce(NULL, RAISE(ABORT, 'coal2')) WHERE new.v = 10; END",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO w VALUES (9, 9)", Stock::Rows(&[])),
            ("INSERT INTO w VALUES (10, 10)", Stock::Error("coal2")),
            (
                "SELECT (SELECT group_concat(id) FROM w), (SELECT group_concat(a) FROM wl)",
                Stock::Rows(&[&["'3,4,5,8,9'", "'3,5'"]]),
            ),
            (
                "SELECT 1 WHERE RAISE(ABORT, 'x')",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT (SELECT RAISE(ABORT, 'x'))",
                Stock::Error(RAISE_OUTSIDE),
            ),
            // An EXISTS subquery's result columns are never coded.
            (
                "SELECT 1 WHERE EXISTS (SELECT RAISE(ABORT, 'x'))",
                Stock::Rows(&[&["1"]]),
            ),
            // CREATE TABLE codes every VIRTUAL column (its closing
            // `SELECT * FROM <t>`); a STORED one is coded when a row is written.
            (
                "CREATE TABLE g1(a, b AS (coalesce(a, RAISE(IGNORE))))",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "CREATE TABLE g2(a, b AS ((a = 1 AND 0) AND RAISE(ABORT, 'y')), \
                 c AS (RAISE(FAIL, 'z')) STORED)",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO g2(a) VALUES (1)", Stock::Error(RAISE_OUTSIDE)),
            ("SELECT * FROM g2", Stock::Rows(&[])),
            // CREATE INDEX refuses a RAISE that it codes, after every other
            // check.
            (
                "CREATE INDEX gi ON g2(0 AND RAISE(ABORT, 'i'))",
                Stock::Rows(&[]),
            ),
            (
                "CREATE INDEX gj ON g2(a) WHERE NOT (1 OR RAISE(ABORT, 'i'))",
                Stock::Rows(&[]),
            ),
            (
                "CREATE INDEX gk ON g2(coalesce(a, RAISE(ABORT, 'i')))",
                Stock::Error(RAISE_OUTSIDE),
            ),
            (
                "CREATE INDEX gl ON g2(a) WHERE a IN (1, RAISE(ABORT, 'i'))",
                Stock::Error(RAISE_OUTSIDE),
            ),
            ("CREATE TABLE h(a)", Stock::Rows(&[])),
            (
                "CREATE INDEX hi ON h(a) WHERE RAISE(ABORT, 'i') AND 0",
                Stock::Rows(&[]),
            ),
            (
                "CREATE INDEX hj ON h(RAISE(ABORT, 'j') AND 0, a)",
                Stock::Rows(&[]),
            ),
            ("INSERT INTO h VALUES (1), (2)", Stock::Rows(&[])),
            ("SELECT a FROM h WHERE a = 2", Stock::Rows(&[&["2"]])),
            (
                "SELECT a FROM h INDEXED BY hj WHERE (RAISE(ABORT, 'j') AND 0) = 0 AND a = 1",
                Stock::Rows(&[&["1"]]),
            ),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            let mut mismatches = Vec::new();
            for (sql, pinned) in steps {
                let is_query = sql.starts_with("SELECT");
                let stock = if is_query {
                    sqlite_rows(&rconn, sql)
                } else {
                    rconn
                        .execute_batch(sql)
                        .map(|()| Vec::new())
                        .map_err(sqlite_message)
                };
                let pinned_holds = match (pinned, &stock) {
                    (Stock::Rows(rows), Ok(got)) => {
                        got.len() == rows.len()
                            && got.iter().zip(rows.iter()).all(|(got, row)| {
                                got.len() == row.len()
                                    && got.iter().zip(row.iter()).all(|(g, r)| g == r)
                            })
                    }
                    (Stock::Error(message), Err(err)) => err == message,
                    _ => false,
                };
                assert!(
                    pinned_holds,
                    "stock answer changed for `{sql}`: {stock:?}, pinned {pinned:?}"
                );
                let frank = if is_query {
                    frank_rows(&fconn, sql).await
                } else {
                    fconn
                        .execute(sql)
                        .await
                        .map(|_| Vec::new())
                        .map_err(|e| e.to_string())
                };
                if frank != stock {
                    mismatches.push(format!(
                        "(file_backed={file_backed}) `{sql}`\n  frank: {frank:?}\n  stock: {stock:?}"
                    ));
                }
            }
            assert!(
                mismatches.is_empty(),
                "bd-6potf: {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}

#[test]
fn dynamic_raise_message_exprs_match_stock_bd_rurdt() {
    asupersync::test_utils::run_test(|| async {
        const RAISE_OUTSIDE: &str = "RAISE() may only be used within a trigger-program";
        #[derive(Debug, Clone, Copy)]
        enum Expect {
            Rows(&'static [&'static [&'static str]]),
            Error(&'static str),
            SyntaxError,
        }

        let steps: &[(&str, Expect)] = &[
            // Setup tables for dynamic RAISE message trigger tests.
            ("CREATE TABLE t(v)", Expect::Rows(&[])),
            (
                "CREATE TABLE u(id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO u VALUES (42, 100, 9)", Expect::Rows(&[])),
            // 1. String concatenation with NEW.v.
            (
                "CREATE TRIGGER tr_neg BEFORE INSERT ON t WHEN new.v < 0 \
                 BEGIN SELECT RAISE(ABORT, 'neg ' || new.v); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (-5)", Expect::Error("neg -5")),
            // 2. printf() function call in RAISE(FAIL, ...).
            (
                "CREATE TRIGGER tr_printf BEFORE INSERT ON t WHEN new.v = 7 \
                 BEGIN SELECT RAISE(FAIL, printf('bad %d', new.v)); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (1), (7), (2)", Expect::Error("bad 7")),
            ("SELECT v FROM t ORDER BY v", Expect::Rows(&[&["1"]])),
            // 3. NULL message -> empty error message (exact SQLite 3.54.1 behavior).
            (
                "CREATE TRIGGER tr_null BEFORE INSERT ON t WHEN new.v = 8 \
                 BEGIN SELECT RAISE(ABORT, NULL); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (8)", Expect::Error("")),
            // 4. Arithmetic expression 3 + 4 -> "7".
            (
                "CREATE TRIGGER tr_arith BEFORE INSERT ON t WHEN new.v = 9 \
                 BEGIN SELECT RAISE(ABORT, 3 + 4); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (9)", Expect::Error("7")),
            // 5. Double-quoted identifier in RAISE message: DQS string literal when no column
            //    named `v` is in scope, vs column value when `FROM u` brings `v` into scope.
            (
                "CREATE TRIGGER tr_dqs_str BEFORE INSERT ON t WHEN new.v = 10 \
                 BEGIN SELECT RAISE(ABORT, \"v\"); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (10)", Expect::Error("v")),
            (
                "CREATE TRIGGER tr_dqs_col BEFORE INSERT ON t WHEN new.v = 11 \
                 BEGIN SELECT RAISE(ABORT, \"v\") FROM u WHERE u.id = 42; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (11)", Expect::Error("9")),
            // 6. ROLLBACK with dynamic expression ends active transaction.
            (
                "CREATE TRIGGER tr_rb BEFORE INSERT ON t WHEN new.v = 13 \
                 BEGIN SELECT RAISE(ROLLBACK, 'rb ' || (new.v * 2)); END",
                Expect::Rows(&[]),
            ),
            ("BEGIN", Expect::Rows(&[])),
            ("INSERT INTO t VALUES (12)", Expect::Rows(&[])),
            ("INSERT INTO t VALUES (13)", Expect::Error("rb 26")),
            (
                "COMMIT",
                Expect::Error("cannot commit - no transaction is active"),
            ),
            ("SELECT v FROM t ORDER BY v", Expect::Rows(&[&["1"]])),
            // 7. BLOB, NUL-truncated BLOB, and REAL value conversions.
            (
                "CREATE TRIGGER tr_blob BEFORE INSERT ON t WHEN new.v = 14 \
                 BEGIN SELECT RAISE(ABORT, X'6162'); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (14)", Expect::Error("ab")),
            (
                "CREATE TRIGGER tr_blob_nul BEFORE INSERT ON t WHEN new.v = 15 \
                 BEGIN SELECT RAISE(ABORT, X'610062'); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (15)", Expect::Error("a")),
            (
                "CREATE TRIGGER tr_float1 BEFORE INSERT ON t WHEN new.v = 16 \
                 BEGIN SELECT RAISE(ABORT, 1.0); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (16)", Expect::Error("1.0")),
            (
                "CREATE TRIGGER tr_float2 BEFORE INSERT ON t WHEN new.v = 17 \
                 BEGIN SELECT RAISE(ABORT, 1.5); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (17)", Expect::Error("1.5")),
            // 8. Scalar subquery inside dynamic RAISE message.
            (
                "CREATE TRIGGER tr_subq BEFORE INSERT ON t WHEN new.v = 18 \
                 BEGIN SELECT RAISE(ABORT, (SELECT 'sub-' || new.v)); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (18)", Expect::Error("sub-18")),
            // 9. Lazy evaluation: erroring message expression only evaluates when RAISE fires.
            (
                "CREATE TRIGGER tr_lazy BEFORE INSERT ON t WHEN new.v BETWEEN 19 AND 20 \
                 BEGIN SELECT RAISE(ABORT, json_extract('x', '$.a')) WHERE new.v = 20; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (19)", Expect::Rows(&[])),
            ("INSERT INTO t VALUES (20)", Expect::Error("malformed JSON")),
            // 10. SELECT ... FROM u with dynamic RAISE referencing both FROM table and NEW.
            (
                "CREATE TRIGGER tr_from_u BEFORE INSERT ON t WHEN new.v = 100 \
                 BEGIN SELECT RAISE(ABORT, 'dup ' || u.id) FROM u WHERE u.k = new.v; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (100)", Expect::Error("dup 42")),
            // 11. UPDATE statement inside trigger with dynamic RAISE referencing target and NEW.
            (
                "CREATE TRIGGER tr_upd BEFORE INSERT ON t WHEN new.v = 21 \
                 BEGIN UPDATE u SET v = RAISE(ABORT, 'upd ' || u.v || '/' || new.v) WHERE u.v = 9; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (21)", Expect::Error("upd 9/21")),
            // 12. WHEN clause and CASE expression containing dynamic RAISE.
            (
                "CREATE TRIGGER tr_when BEFORE INSERT ON t \
                 WHEN new.v = 22 AND RAISE(ABORT, 'when ' || new.v) BEGIN SELECT 1; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (22)", Expect::Error("when 22")),
            (
                "CREATE TRIGGER tr_case BEFORE INSERT ON t WHEN new.v BETWEEN 23 AND 24 \
                 BEGIN SELECT CASE WHEN new.v = 24 THEN RAISE(ABORT, 'case ' || new.v) END; END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (23)", Expect::Rows(&[])),
            ("INSERT INTO t VALUES (24)", Expect::Error("case 24")),
            // 13. Controls: static string literal, RAISE(IGNORE), syntax errors, outside-trigger.
            (
                "CREATE TRIGGER tr_static BEFORE INSERT ON t WHEN new.v = 25 \
                 BEGIN SELECT RAISE(ABORT, 'static literal'); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (25)", Expect::Error("static literal")),
            (
                "CREATE TRIGGER tr_ignore BEFORE INSERT ON t WHEN new.v = 26 \
                 BEGIN SELECT RAISE(IGNORE); END",
                Expect::Rows(&[]),
            ),
            ("INSERT INTO t VALUES (26)", Expect::Rows(&[])),
            (
                "CREATE TRIGGER tr_bad_ignore BEFORE INSERT ON t BEGIN SELECT RAISE(IGNORE, 'x'); END",
                Expect::SyntaxError,
            ),
            (
                "CREATE TRIGGER tr_bad_abort BEFORE INSERT ON t BEGIN SELECT RAISE(ABORT); END",
                Expect::SyntaxError,
            ),
            // Outside-trigger controls: folded literal RAISE vs function-bearing RAISE vs missing column.
            ("SELECT 1 WHERE 0 AND RAISE(ABORT, 'x')", Expect::Rows(&[])),
            ("SELECT 0 AND RAISE(ABORT, abs(1))", Expect::Rows(&[&["0"]])),
            (
                "SELECT 1 WHERE 1 OR RAISE(ABORT, abs(1))",
                Expect::Rows(&[&["1"]]),
            ),
            (
                "SELECT 1 WHERE 0 AND RAISE(ABORT, abs(1))",
                Expect::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT 1 FROM t WHERE 0 AND RAISE(ABORT, 'x')",
                Expect::Rows(&[]),
            ),
            (
                "SELECT 1 FROM t WHERE 0 AND RAISE(ABORT, abs(1))",
                Expect::Error(RAISE_OUTSIDE),
            ),
            (
                "SELECT RAISE(ABORT, nosuchcol)",
                Expect::Error("no such column: nosuchcol"),
            ),
            ("SELECT RAISE(ABORT, 3 + 4)", Expect::Error(RAISE_OUTSIDE)),
            // Verify final surviving rows and sqlite_master.sql preservation.
            (
                "SELECT v FROM t ORDER BY v",
                Expect::Rows(&[&["1"], &["19"], &["23"]]),
            ),
            (
                "SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND name IN ('tr_neg', 'tr_printf') ORDER BY name",
                Expect::Rows(&[
                    &[
                        "'tr_neg'",
                        "'CREATE TRIGGER tr_neg BEFORE INSERT ON t WHEN new.v < 0 BEGIN SELECT RAISE(ABORT, 'neg ' || new.v); END'",
                    ],
                    &[
                        "'tr_printf'",
                        "'CREATE TRIGGER tr_printf BEFORE INSERT ON t WHEN new.v = 7 BEGIN SELECT RAISE(FAIL, printf('bad %d', new.v)); END'",
                    ],
                ]),
            ),
        ];

        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let frank_path = dir.path().join("f_rurdt.db").to_string_lossy().into_owned();
            let stock_path = dir.path().join("r_rurdt.db");
            let (fconn, rconn) = if file_backed {
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(&stock_path).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };

            let mut mismatches = Vec::new();
            for (sql, expect) in steps {
                let is_query = sql.starts_with("SELECT");
                let stock = if is_query {
                    sqlite_rows(&rconn, sql)
                } else {
                    rconn
                        .execute_batch(sql)
                        .map(|()| Vec::new())
                        .map_err(|e| match e {
                            rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
                            rusqlite::Error::SqliteFailure(_, None) => String::new(),
                            other => sqlite_message(other),
                        })
                };
                let pinned_holds = match (expect, &stock) {
                    (Expect::Rows(rows), Ok(got)) => {
                        got.len() == rows.len()
                            && got.iter().zip(rows.iter()).all(|(got, row)| {
                                got.len() == row.len()
                                    && got.iter().zip(row.iter()).all(|(g, r)| g == r)
                            })
                    }
                    (Expect::Error(message), Err(err)) => err == message,
                    (Expect::SyntaxError, Err(err)) => err.contains("syntax error"),
                    _ => false,
                };
                assert!(
                    pinned_holds,
                    "(file_backed={file_backed}) stock answer changed for `{sql}`: {stock:?}, expected {expect:?}"
                );

                let frank = if is_query {
                    frank_rows(&fconn, sql).await
                } else {
                    fconn
                        .execute(sql)
                        .await
                        .map(|_| Vec::new())
                        .map_err(|e| e.to_string())
                };
                let matches = match (expect, &frank, &stock) {
                    (Expect::SyntaxError, Err(fe), Err(_)) => fe.contains("syntax error"),
                    _ => frank == stock,
                };
                if !matches {
                    mismatches.push(format!(
                        "(file_backed={file_backed}) `{sql}`\n  frank: {frank:?}\n  stock: {stock:?}"
                    ));
                }
            }

            // On file-backed DB, reopen both connections to verify persisted trigger SQL
            // re-parses and fires dynamically after schema reload.
            if file_backed {
                drop(fconn);
                drop(rconn);
                let fconn2 = Connection::open(&frank_path).await.expect("reopen frank");
                let rconn2 = rusqlite::Connection::open(&stock_path).expect("reopen rusqlite");
                let reopen_sql = "INSERT INTO t VALUES (-99)";
                let stock2 = rconn2.execute_batch(reopen_sql).map_err(|e| match e {
                    rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
                    rusqlite::Error::SqliteFailure(_, None) => String::new(),
                    other => sqlite_message(other),
                });
                let frank2 = fconn2
                    .execute(reopen_sql)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string());
                assert_eq!(stock2, Err("neg -99".to_owned()));
                if frank2 != stock2 {
                    mismatches.push(format!(
                        "(file_backed=true reopen) `{reopen_sql}`\n  frank: {frank2:?}\n  stock: {stock2:?}"
                    ));
                }
            }

            assert!(
                mismatches.is_empty(),
                "bd-rurdt (file_backed={file_backed}): {} mismatch(es)\n{}",
                mismatches.len(),
                mismatches.join("\n")
            );
        }
    });
}
