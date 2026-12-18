//! Differential and semantic oracle for joined `UPDATE ... FROM ... ORDER BY ... LIMIT ... OFFSET ...` (`#556`).
//!
//! Covers:
//! 1. Issue repro (`UPDATE t SET v=src.v FROM src WHERE t.k=src.k ORDER BY t.k DESC LIMIT 1 OFFSET 1;`
//!    -> `(1,0), (2,40), (3,0)`), zero limit, exhausted offset, negative limit with offset,
//!    aliases, `WITHOUT ROWID`, CTE sources, parameterized filters & bounds through BOTH direct
//!    and prepared paths, explicit `ORDER BY` without `LIMIT` and non-addressable-rowid refusals,
//!    and explicit `sqlite_compileoption_used('ENABLE_UPDATE_DELETE_LIMIT')` reporting on the
//!    bundled stock SQLite reference.
//! 2. Target-key changes (`INT PRIMARY KEY`, `INTEGER PRIMARY KEY`, `WITHOUT ROWID`),
//!    source-dependent `ORDER BY` terms, and duplicate join matches (constraining ambiguous cases
//!    to permitted matched outcomes and proving each target row is updated at most once).
//! 3. Mid-mutation constraint failures (`UNIQUE` and `CHECK`), cancellation during BOTH selection
//!    and mutation, atomic rollback, prepared statement reuse after error, and reopened
//!    file-backed database integrity verified in both FrankenSQLite and stock SQLite.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use fsqlite_core::connection::{Connection, ConnectionEnv, RuntimeConfig};
use fsqlite_error::{FrankenError, Result};
use fsqlite_func::ScalarFunction;
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::Value as StockValue;
use tempfile::TempDir;

#[derive(Debug, Clone, PartialEq)]
enum NormVal {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn norm_franken(v: &SqliteValue) -> NormVal {
    match v {
        SqliteValue::Null => NormVal::Null,
        SqliteValue::Integer(i) => NormVal::Int(*i),
        SqliteValue::Float(f) => NormVal::Real(*f),
        SqliteValue::Text(s) => NormVal::Text(s.to_string()),
        SqliteValue::Blob(b) => NormVal::Blob(b.to_vec()),
    }
}

fn norm_stock(v: StockValue) -> NormVal {
    match v {
        StockValue::Null => NormVal::Null,
        StockValue::Integer(i) => NormVal::Int(i),
        StockValue::Real(f) => NormVal::Real(f),
        StockValue::Text(s) => NormVal::Text(s),
        StockValue::Blob(b) => NormVal::Blob(b),
    }
}

async fn franken_rows(conn: &Connection, sql: &str) -> Vec<Vec<NormVal>> {
    conn.query(sql)
        .await
        .expect("FrankenSQLite query should succeed")
        .into_iter()
        .map(|row| row.values().iter().map(norm_franken).collect())
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<NormVal>> {
    let mut stmt = conn.prepare(sql).expect("stock SQLite prepare");
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(cols);
        for i in 0..cols {
            let val: StockValue = row.get(i)?;
            out.push(norm_stock(val));
        }
        Ok(out)
    })
    .expect("stock SQLite query")
    .map(|r| r.expect("stock SQLite row"))
    .collect()
}

fn int_pairs(pairs: &[(i64, i64)]) -> Vec<Vec<NormVal>> {
    pairs
        .iter()
        .map(|(a, b)| vec![NormVal::Int(*a), NormVal::Int(*b)])
        .collect()
}

fn text_rows(rows: &[&str]) -> Vec<Vec<NormVal>> {
    rows.iter()
        .map(|s| vec![NormVal::Text((*s).to_owned())])
        .collect()
}

fn stock_reference_capabilities() -> (String, bool) {
    let conn = rusqlite::Connection::open_in_memory().expect("open stock memory");
    let version: String = conn
        .query_row("SELECT sqlite_version();", [], |r| r.get(0))
        .expect("sqlite_version");
    let enabled: i64 = conn
        .query_row(
            "SELECT sqlite_compileoption_used('ENABLE_UPDATE_DELETE_LIMIT');",
            [],
            |r| r.get(0),
        )
        .expect("ENABLE_UPDATE_DELETE_LIMIT");
    (version, enabled != 0)
}

async fn setup_base_fixture(conn: &Connection) {
    conn.execute("CREATE TABLE t(k INT PRIMARY KEY, v INT);")
        .await
        .expect("create t");
    conn.execute("INSERT INTO t VALUES (1, 0), (2, 0), (3, 0);")
        .await
        .expect("seed t");
    conn.execute("CREATE TABLE src(k INT, v INT, prio INT);")
        .await
        .expect("create src");
    conn.execute("INSERT INTO src VALUES (1, 10, 20), (2, 40, 30), (3, 90, 10);")
        .await
        .expect("seed src");
}

fn setup_stock_base_fixture(conn: &rusqlite::Connection) {
    conn.execute_batch(
        "CREATE TABLE t(k INT PRIMARY KEY, v INT);
         INSERT INTO t VALUES (1, 0), (2, 0), (3, 0);
         CREATE TABLE src(k INT, v INT, prio INT);
         INSERT INTO src VALUES (1, 10, 20), (2, 40, 30), (3, 90, 10);",
    )
    .expect("seed stock fixture");
}

/// Compare a joined `UPDATE ... FROM ... ORDER BY ... LIMIT ...` against stock
/// SQLite: if the stock build compiled with `ENABLE_UPDATE_DELETE_LIMIT=1`, run
/// `limited_sql` directly on stock; otherwise explicitly assert stock rejects
/// `limited_sql` as unsupported syntax and compare against `stock_cte_oracle_sql`.
async fn assert_joined_update_matches_reference(
    limited_sql: &str,
    params: &[SqliteValue],
    stock_cte_oracle_sql: &str,
    expected_rows: &[(i64, i64)],
    expected_changes: usize,
    label: &str,
) {
    let (_stock_ver, stock_supports_limit) = stock_reference_capabilities();

    // 1) Stock SQLite reference check (direct when compiled in, else explicit unsupported + CTE oracle).
    let stock = rusqlite::Connection::open_in_memory().expect("stock memory");
    setup_stock_base_fixture(&stock);
    let rusqlite_params: Vec<StockValue> = params
        .iter()
        .map(|p| match p {
            SqliteValue::Null => StockValue::Null,
            SqliteValue::Integer(i) => StockValue::Integer(*i),
            SqliteValue::Float(f) => StockValue::Real(*f),
            SqliteValue::Text(s) => StockValue::Text(s.to_string()),
            SqliteValue::Blob(b) => StockValue::Blob(b.to_vec()),
        })
        .collect();
    if stock_supports_limit {
        let changed = stock
            .execute(limited_sql, rusqlite::params_from_iter(&rusqlite_params))
            .expect("stock SQLite with ENABLE_UPDATE_DELETE_LIMIT should run limited_sql");
        assert_eq!(changed, expected_changes, "[{label}] stock direct changes");
        assert_eq!(
            stock_rows(&stock, "SELECT k, v FROM t ORDER BY k;"),
            int_pairs(expected_rows),
            "[{label}] stock direct rows"
        );
    } else {
        // Distinguish unsupported reference build explicitly before running CTE oracle.
        let unsupported_err = stock
            .prepare(limited_sql)
            .expect_err("stock without ENABLE_UPDATE_DELETE_LIMIT must reject ORDER BY/LIMIT on UPDATE");
        assert!(
            unsupported_err.to_string().contains("syntax error"),
            "[{label}] expected syntax error on stock build without ENABLE_UPDATE_DELETE_LIMIT, got: {unsupported_err}"
        );
        let changed = stock
            .execute(
                stock_cte_oracle_sql,
                rusqlite::params_from_iter(&rusqlite_params),
            )
            .expect("stock SQLite CTE oracle should succeed");
        assert_eq!(changed, expected_changes, "[{label}] stock CTE oracle changes");
        assert_eq!(
            stock_rows(&stock, "SELECT k, v FROM t ORDER BY k;"),
            int_pairs(expected_rows),
            "[{label}] stock CTE oracle rows"
        );
    }

    // 2) FrankenSQLite direct execution path.
    let f_direct = Connection::open(":memory:").await.expect("open direct");
    setup_base_fixture(&f_direct).await;
    let direct_changes = f_direct
        .execute_with_params(limited_sql, params)
        .await
        .expect("FrankenSQLite direct joined UPDATE should succeed");
    assert_eq!(
        direct_changes, expected_changes,
        "[{label}] FrankenSQLite direct changes"
    );
    assert_eq!(
        franken_rows(&f_direct, "SELECT k, v FROM t ORDER BY k;").await,
        int_pairs(expected_rows),
        "[{label}] FrankenSQLite direct rows"
    );
    f_direct.close().await.expect("close direct");

    // 3) FrankenSQLite prepared execution path.
    let f_prep = Connection::open(":memory:").await.expect("open prepared");
    setup_base_fixture(&f_prep).await;
    let stmt = f_prep
        .prepare(limited_sql)
        .await
        .expect("FrankenSQLite prepare joined UPDATE should succeed");
    let prep_changes = stmt
        .execute_with_params(params)
        .await
        .expect("FrankenSQLite prepared joined UPDATE should succeed");
    assert_eq!(
        prep_changes, expected_changes,
        "[{label}] FrankenSQLite prepared changes"
    );
    assert_eq!(
        franken_rows(&f_prep, "SELECT k, v FROM t ORDER BY k;").await,
        int_pairs(expected_rows),
        "[{label}] FrankenSQLite prepared rows"
    );
    drop(stmt);
    f_prep.close().await.expect("close prepared");
}

// ---------------------------------------------------------------------------
// Bullet 1: Issue repro, zero limit, exhausted offset, negative limit,
// parameterized filters & limits (direct + prepared), explicit refusals,
// aliases, CTEs, and WITHOUT ROWID
// ---------------------------------------------------------------------------

#[test]
fn joined_update_repro_bounds_params_and_refusals_direct_and_prepared() {
    asupersync::test_utils::run_test(|| async {
        let (stock_ver, stock_supports_limit) = stock_reference_capabilities();
        eprintln!(
            "stock SQLite reference: version={stock_ver}, ENABLE_UPDATE_DELETE_LIMIT={}",
            i32::from(stock_supports_limit)
        );

        // 1) Exact issue #556 repro:
        //    UPDATE t SET v=src.v FROM src WHERE t.k=src.k ORDER BY t.k DESC LIMIT 1 OFFSET 1;
        //    -> (1,0), (2,40), (3,0)
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC LIMIT 1 OFFSET 1;",
            &[],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v FROM t JOIN src ON t.k = src.k
                 ORDER BY t.k DESC LIMIT 1 OFFSET 1
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 0), (2, 40), (3, 0)],
            1,
            "issue-556-repro",
        )
        .await;

        // 2) Zero limit (LIMIT 0): validates query, mutates zero rows.
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC LIMIT 0;",
            &[],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v FROM t JOIN src ON t.k = src.k
                 ORDER BY t.k DESC LIMIT 0
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 0), (2, 0), (3, 0)],
            0,
            "zero-limit",
        )
        .await;

        // 3) Exhausted offset (OFFSET beyond total eligible joined rows).
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC LIMIT 2 OFFSET 10;",
            &[],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v FROM t JOIN src ON t.k = src.k
                 ORDER BY t.k DESC LIMIT 2 OFFSET 10
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 0), (2, 0), (3, 0)],
            0,
            "exhausted-offset",
        )
        .await;

        // 4) Negative LIMIT with OFFSET (SQLite unlimited-after-offset semantics).
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC LIMIT -1 OFFSET 1;",
            &[],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v FROM t JOIN src ON t.k = src.k
                 ORDER BY t.k DESC LIMIT -1 OFFSET 1
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 10), (2, 40), (3, 0)],
            2,
            "negative-limit-with-offset",
        )
        .await;

        // 5) Parameterized SET delta, WHERE filter, LIMIT, and OFFSET (positional ?).
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v + ? FROM src WHERE t.k = src.k AND src.k >= ? ORDER BY t.k DESC LIMIT ? OFFSET ?;",
            &[
                SqliteValue::Integer(5),
                SqliteValue::Integer(2),
                SqliteValue::Integer(1),
                SqliteValue::Integer(1),
            ],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v + ?1 FROM t JOIN src ON t.k = src.k
                 WHERE src.k >= ?2 ORDER BY t.k DESC LIMIT ?3 OFFSET ?4
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 0), (2, 45), (3, 0)],
            1,
            "parameterized-filter-and-bounds",
        )
        .await;

        // 6) Target alias + source alias + WITH CTE + WITHOUT ROWID + explicit refusals.
        let conn = Connection::open(":memory:").await.expect("open memory");
        setup_base_fixture(&conn).await;

        // Aliased target and aliased source.
        let changed = conn
            .execute(
                "UPDATE t AS dst SET v = s.v FROM src AS s \
                 WHERE dst.k = s.k ORDER BY dst.k DESC LIMIT 1 OFFSET 1;",
            )
            .await
            .expect("aliased joined update");
        assert_eq!(changed, 1);
        assert_eq!(
            franken_rows(&conn, "SELECT k, v FROM t ORDER BY k;").await,
            int_pairs(&[(1, 0), (2, 40), (3, 0)])
        );

        // WITH CTE source + ORDER BY + LIMIT + OFFSET.
        conn.execute("UPDATE t SET v = 0;").await.expect("reset t");
        let cte_changed = conn
            .execute(
                "WITH delta(k, val) AS (VALUES (1, 11), (2, 22), (3, 33)) \
                 UPDATE t SET v = delta.val FROM delta \
                 WHERE t.k = delta.k ORDER BY t.k DESC LIMIT 1 OFFSET 1;",
            )
            .await
            .expect("CTE joined update");
        assert_eq!(cte_changed, 1);
        assert_eq!(
            franken_rows(&conn, "SELECT k, v FROM t ORDER BY k;").await,
            int_pairs(&[(1, 0), (2, 22), (3, 0)])
        );

        // WITHOUT ROWID target table with composite PK.
        conn.execute("CREATE TABLE w(a TEXT, b INT, v INT, PRIMARY KEY(a, b)) WITHOUT ROWID;")
            .await
            .expect("create w");
        conn.execute("INSERT INTO w VALUES ('x', 1, 0), ('x', 2, 0), ('y', 1, 0);")
            .await
            .expect("seed w");
        conn.execute("CREATE TABLE ws(a TEXT, b INT, v INT);")
            .await
            .expect("create ws");
        conn.execute("INSERT INTO ws VALUES ('x', 1, 100), ('x', 2, 200), ('y', 1, 300);")
            .await
            .expect("seed ws");
        let w_changed = conn
            .execute(
                "UPDATE w SET v = ws.v FROM ws \
                 WHERE w.a = ws.a AND w.b = ws.b \
                 ORDER BY w.a DESC, w.b DESC LIMIT 1 OFFSET 1;",
            )
            .await
            .expect("without rowid joined update");
        assert_eq!(w_changed, 1);
        assert_eq!(
            franken_rows(&conn, "SELECT a, b, v FROM w ORDER BY a, b;").await,
            vec![
                vec![NormVal::Text("x".into()), NormVal::Int(1), NormVal::Int(0)],
                vec![NormVal::Text("x".into()), NormVal::Int(2), NormVal::Int(200)],
                vec![NormVal::Text("y".into()), NormVal::Int(1), NormVal::Int(0)],
            ]
        );

        // Explicit refusal 1: ORDER BY without LIMIT.
        let no_limit_err = conn
            .execute("UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC;")
            .await
            .expect_err("ORDER BY without LIMIT must be refused");
        assert!(
            no_limit_err
                .to_string()
                .contains("ORDER BY without LIMIT on UPDATE"),
            "unexpected ORDER BY without LIMIT error: {no_limit_err}"
        );

        // Explicit refusal 2: LIMIT NULL produces datatype mismatch.
        let null_limit_err = conn
            .execute("UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY t.k DESC LIMIT NULL;")
            .await
            .expect_err("LIMIT NULL must fail with datatype mismatch");
        assert!(
            null_limit_err.to_string().contains("datatype mismatch"),
            "unexpected LIMIT NULL error: {null_limit_err}"
        );

        // Explicit refusal 3: table shadowing all three rowid aliases without IPK.
        conn.execute("CREATE TABLE no_rowid_alias(rowid TEXT, _rowid_ TEXT, oid TEXT, v INT);")
            .await
            .expect("create shadowed table");
        conn.execute("INSERT INTO no_rowid_alias VALUES ('r1', 'r2', 'r3', 0);")
            .await
            .expect("seed shadowed table");
        let unaddressable_err = conn
            .execute(
                "UPDATE no_rowid_alias SET v = src.v FROM src \
                 WHERE src.k = 1 ORDER BY no_rowid_alias.v LIMIT 1;",
            )
            .await
            .expect_err("table shadowing all rowid aliases must stay explicitly unsupported");
        assert!(
            matches!(unaddressable_err, FrankenError::NotImplemented(_)),
            "expected NotImplemented for unaddressable rowid target, got: {unaddressable_err:?}"
        );

        conn.close().await.expect("close memory conn");
    });
}

// ---------------------------------------------------------------------------
// Bullet 2: Target-key change, source-dependent ORDER BY, and duplicate join
// matches (at-most-once target update + permitted matched outcomes)
// ---------------------------------------------------------------------------

#[test]
fn joined_update_target_key_change_source_order_and_duplicate_matches() {
    asupersync::test_utils::run_test(|| async {
        // 1) Source-dependent ORDER BY term (ordering differs from target key order):
        //    src prios: k=2 -> prio=30, k=1 -> prio=20, k=3 -> prio=10.
        //    ORDER BY src.prio DESC LIMIT 1 OFFSET 1 -> picks k=1 (prio=20, v=10).
        assert_joined_update_matches_reference(
            "UPDATE t SET v = src.v FROM src WHERE t.k = src.k ORDER BY src.prio DESC LIMIT 1 OFFSET 1;",
            &[],
            "WITH picked(k, v) AS (
                 SELECT t.k, src.v FROM t JOIN src ON t.k = src.k
                 ORDER BY src.prio DESC LIMIT 1 OFFSET 1
             )
             UPDATE t SET v = picked.v FROM picked WHERE t.k = picked.k;",
            &[(1, 10), (2, 0), (3, 0)],
            1,
            "source-dependent-order-by",
        )
        .await;

        // 2) Target-key change on BOTH INT PRIMARY KEY (non-rowid PK) and INTEGER PRIMARY KEY (rowid alias).
        let conn = Connection::open(":memory:").await.expect("open memory");
        setup_base_fixture(&conn).await;
        let changed = conn
            .execute(
                "UPDATE t SET k = t.k + 10, v = src.v FROM src \
                 WHERE t.k = src.k ORDER BY t.k DESC LIMIT 2;",
            )
            .await
            .expect("target key shift on INT PK");
        assert_eq!(changed, 2);
        assert_eq!(
            franken_rows(&conn, "SELECT k, v FROM t ORDER BY k;").await,
            int_pairs(&[(1, 0), (12, 40), (13, 90)])
        );

        // Adjacent key shift on INTEGER PRIMARY KEY (ORDER BY k DESC ensures k=3->4 runs before k=2->3).
        conn.execute("CREATE TABLE ipk(k INTEGER PRIMARY KEY, v INT);")
            .await
            .expect("create ipk");
        conn.execute("INSERT INTO ipk VALUES (1, 0), (2, 0), (3, 0);")
            .await
            .expect("seed ipk");
        let ipk_changed = conn
            .execute(
                "UPDATE ipk SET k = ipk.k + 1, v = src.v FROM src \
                 WHERE ipk.k = src.k ORDER BY ipk.k DESC LIMIT 2;",
            )
            .await
            .expect("adjacent target key shift on IPK");
        assert_eq!(ipk_changed, 2);
        assert_eq!(
            franken_rows(&conn, "SELECT k, v FROM ipk ORDER BY k;").await,
            int_pairs(&[(1, 0), (3, 40), (4, 90)])
        );

        // 3) Duplicate join matches: prove each target row is updated AT MOST ONCE,
        //    duplicate matches do NOT distort distinct-target OFFSET/LIMIT, and
        //    outcomes stay strictly within the permitted matched source values.
        conn.execute("CREATE TABLE dup_t(k INTEGER PRIMARY KEY, v INT);")
            .await
            .expect("create dup_t");
        conn.execute("INSERT INTO dup_t VALUES (1, 0), (2, 0), (3, 0);")
            .await
            .expect("seed dup_t");
        conn.execute("CREATE TABLE dup_src(k INT, v INT, prio INT);")
            .await
            .expect("create dup_src");
        // k=3 has THREE duplicate source rows; k=2 has TWO; k=1 has ONE.
        conn.execute(
            "INSERT INTO dup_src VALUES \
             (1, 10, 50), \
             (2, 40, 20), (2, 45, 70), \
             (3, 90, 10), (3, 95, 99), (3, 92, 60);",
        )
        .await
        .expect("seed dup_src");
        conn.execute("CREATE TABLE update_log(old_k INT, new_v INT);")
            .await
            .expect("create update_log");
        conn.execute(
            "CREATE TRIGGER dup_t_after AFTER UPDATE ON dup_t \
             BEGIN INSERT INTO update_log VALUES (OLD.k, NEW.v); END;",
        )
        .await
        .expect("create trigger");

        // Case A: ORDER BY dup_t.k DESC LIMIT 1 OFFSET 1
        // Distinct target ordering is [k=3, k=2, k=1], so OFFSET 1 LIMIT 1 MUST hit k=2 ONCE
        // with one of k=2's permitted matched values {40, 45} (and never update k=3 or k=1).
        conn.execute("BEGIN;").await.expect("begin dup A");
        let dup_a_changes = conn
            .execute(
                "UPDATE dup_t SET v = dup_src.v FROM dup_src \
                 WHERE dup_t.k = dup_src.k \
                 ORDER BY dup_t.k DESC LIMIT 1 OFFSET 1;",
            )
            .await
            .expect("dup case A");
        assert_eq!(dup_a_changes, 1, "OFFSET 1 LIMIT 1 must update exactly 1 target");
        let log_a = franken_rows(&conn, "SELECT old_k, new_v FROM update_log ORDER BY rowid;").await;
        assert_eq!(log_a.len(), 1, "trigger must fire exactly once (no repeated update)");
        assert_eq!(log_a[0][0], NormVal::Int(2), "OFFSET 1 must skip k=3's duplicates and pick k=2");
        let permitted_k2 = [NormVal::Int(40), NormVal::Int(45)];
        assert!(
            permitted_k2.contains(&log_a[0][1]),
            "k=2 value must be one of permitted source matches {permitted_k2:?}, got {:?}",
            log_a[0][1]
        );
        let rows_a = franken_rows(&conn, "SELECT k, v FROM dup_t ORDER BY k;").await;
        assert_eq!(rows_a[0], vec![NormVal::Int(1), NormVal::Int(0)]);
        assert_eq!(rows_a[1][0], NormVal::Int(2));
        assert_eq!(rows_a[1][1], log_a[0][1]);
        assert_eq!(rows_a[2], vec![NormVal::Int(3), NormVal::Int(0)]);
        conn.execute("ROLLBACK;").await.expect("rollback dup A");

        // Case B: Source-dependent ORDER BY dup_src.prio DESC LIMIT 2
        // Top ordered distinct targets: k=3 (prio 99 -> v=95), k=2 (prio 70 -> v=45).
        // Must update 2 distinct targets with zero duplicate updates and permitted values.
        conn.execute("BEGIN;").await.expect("begin dup B");
        let dup_b_changes = conn
            .execute(
                "UPDATE dup_t SET v = dup_src.v FROM dup_src \
                 WHERE dup_t.k = dup_src.k \
                 ORDER BY dup_src.prio DESC LIMIT 2;",
            )
            .await
            .expect("dup case B");
        assert_eq!(dup_b_changes, 2, "LIMIT 2 must update 2 distinct targets");
        let log_b = franken_rows(&conn, "SELECT old_k, new_v FROM update_log ORDER BY rowid;").await;
        assert_eq!(log_b.len(), 2, "trigger must fire once per distinct target row");
        let mut seen_keys = BTreeSet::new();
        let mut permitted: BTreeMap<i64, Vec<i64>> = BTreeMap::new();
        permitted.insert(1, vec![10]);
        permitted.insert(2, vec![40, 45]);
        permitted.insert(3, vec![90, 92, 95]);
        for entry in &log_b {
            let NormVal::Int(k) = entry[0] else {
                unreachable!("old_k is INT");
            };
            let NormVal::Int(v) = entry[1] else {
                unreachable!("new_v is INT");
            };
            assert!(
                seen_keys.insert(k),
                "target key {k} was updated more than once: {log_b:?}"
            );
            assert!(
                permitted[&k].contains(&v),
                "target key {k} received unpermitted value {v}"
            );
        }
        // Under first-match-in-ORDER-BY-order semantics, k=3 gets 95 (prio 99) and k=2 gets 45 (prio 70).
        assert_eq!(
            franken_rows(&conn, "SELECT k, v FROM dup_t ORDER BY k;").await,
            int_pairs(&[(1, 0), (2, 45), (3, 95)])
        );
        conn.execute("ROLLBACK;").await.expect("rollback dup B");

        conn.close().await.expect("close memory conn");
    });
}

// ---------------------------------------------------------------------------
// Bullet 3: Constraint failure, cancellation during selection and mutation,
// rollback, prepared statement reuse, and reopened file-backed integrity
// ---------------------------------------------------------------------------

struct CancelAfterNCalls {
    name: &'static str,
    cx: Cx,
    trigger_at: usize,
    calls: Arc<AtomicUsize>,
}

impl ScalarFunction for CancelAfterNCalls {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let call_num = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call_num == self.trigger_at {
            self.cx.cancel();
        }
        Ok(args.first().cloned().unwrap_or(SqliteValue::Integer(1)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        self.name
    }
}

#[test]
fn joined_update_constraint_failure_cancellation_reuse_and_file_integrity() {
    asupersync::test_utils::run_test(|| async {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("joined_update_integrity.db");
        let db_path_str = db_path.to_str().expect("utf8 path");

        // Part 1: Constraint failures (CHECK and UNIQUE on row 2 after row 1 succeeds),
        // full atomic rollback (both autocommit and inside explicit txn), and statement reuse.
        let conn = Connection::open(db_path_str).await.expect("open file db");
        conn.execute(
            "CREATE TABLE items( \
                 k INTEGER PRIMARY KEY, \
                 code TEXT UNIQUE NOT NULL, \
                 v INT NOT NULL CHECK (v >= 0) \
             );",
        )
        .await
        .expect("create items");
        conn.execute(
            "INSERT INTO items VALUES \
             (1, 'c1', 10), \
             (2, 'c2', 20), \
             (3, 'c3', 30);",
        )
        .await
        .expect("seed items");
        conn.execute("CREATE TABLE patch(k INT, new_code TEXT, new_v INT);")
            .await
            .expect("create patch");
        // Row k=3 is valid; row k=2 violates CHECK (v = -5) when delta=0, and succeeds when delta=100.
        conn.execute(
            "INSERT INTO patch VALUES \
             (1, 'p1', 11), \
             (2, 'p2', -5), \
             (3, 'p3', 33);",
        )
        .await
        .expect("seed patch");

        // Prepare reusable parameterized joined UPDATE with ORDER BY + LIMIT.
        let check_stmt = conn
            .prepare(
                "UPDATE items SET code = patch.new_code, v = patch.new_v + ?1 \
                 FROM patch WHERE items.k = patch.k \
                 ORDER BY items.k DESC LIMIT ?2;",
            )
            .await
            .expect("prepare check_stmt");

        // 1a) Autocommit CHECK failure on row 2 (k=2) must roll back row 1 (k=3) atomically.
        let check_err = check_stmt
            .execute_with_params(&[SqliteValue::Integer(0), SqliteValue::Integer(2)])
            .await
            .expect_err("CHECK violation on row 2 must fail statement");
        assert!(
            check_err.to_string().to_ascii_lowercase().contains("check"),
            "expected CHECK constraint error, got: {check_err}"
        );
        assert_eq!(
            franken_rows(&conn, "SELECT k, code, v FROM items ORDER BY k;").await,
            vec![
                vec![NormVal::Int(1), NormVal::Text("c1".into()), NormVal::Int(10)],
                vec![NormVal::Int(2), NormVal::Text("c2".into()), NormVal::Int(20)],
                vec![NormVal::Int(3), NormVal::Text("c3".into()), NormVal::Int(30)],
            ],
            "failed row 2 CHECK must roll back row 1 update completely"
        );

        // 1b) Reuse the SAME prepared statement with valid delta (+100) inside BEGIN; ... COMMIT;
        //     and test UNIQUE violation on row 2 inside an explicit transaction.
        conn.execute("BEGIN;").await.expect("begin txn");
        conn.execute("CREATE TABLE marker(x INT);")
            .await
            .expect("create marker");
        conn.execute("INSERT INTO marker VALUES (777);")
            .await
            .expect("insert marker");

        // Force UNIQUE collision on row 2 (k=2 tries to set code='c1', which collides with k=1).
        conn.execute("CREATE TABLE bad_uniq(k INT, new_code TEXT, new_v INT);")
            .await
            .expect("create bad_uniq");
        conn.execute(
            "INSERT INTO bad_uniq VALUES \
             (3, 'u3', 300), \
             (2, 'c1', 200);",
        )
        .await
        .expect("seed bad_uniq");
        let uniq_err = conn
            .execute(
                "UPDATE items SET code = bad_uniq.new_code, v = bad_uniq.new_v \
                 FROM bad_uniq WHERE items.k = bad_uniq.k \
                 ORDER BY items.k DESC LIMIT 2;",
            )
            .await
            .expect_err("UNIQUE violation on row 2 must abort statement");
        assert!(
            uniq_err.to_string().to_ascii_lowercase().contains("unique"),
            "expected UNIQUE constraint error, got: {uniq_err}"
        );
        assert!(conn.in_transaction(), "outer explicit txn must stay active");
        assert_eq!(
            franken_rows(&conn, "SELECT x FROM marker;").await,
            vec![vec![NormVal::Int(777)]],
            "prior statements in outer txn must survive failed UPDATE"
        );
        assert_eq!(
            franken_rows(&conn, "SELECT k, code, v FROM items ORDER BY k;").await,
            vec![
                vec![NormVal::Int(1), NormVal::Text("c1".into()), NormVal::Int(10)],
                vec![NormVal::Int(2), NormVal::Text("c2".into()), NormVal::Int(20)],
                vec![NormVal::Int(3), NormVal::Text("c3".into()), NormVal::Int(30)],
            ],
            "UNIQUE failure on row 2 must roll back row 1 (k=3) inside explicit txn"
        );

        // Reuse check_stmt now with delta=+100 -> k=3 becomes ('p3', 133), k=2 becomes ('p2', 95).
        let reused_changes = check_stmt
            .execute_with_params(&[SqliteValue::Integer(100), SqliteValue::Integer(2)])
            .await
            .expect("reused prepared statement must succeed after prior failure");
        assert_eq!(reused_changes, 2);
        conn.execute("COMMIT;").await.expect("commit reused update");
        drop(check_stmt);
        assert_eq!(
            franken_rows(&conn, "SELECT k, code, v FROM items ORDER BY k;").await,
            vec![
                vec![NormVal::Int(1), NormVal::Text("c1".into()), NormVal::Int(10)],
                vec![NormVal::Int(2), NormVal::Text("p2".into()), NormVal::Int(95)],
                vec![NormVal::Int(3), NormVal::Text("p3".into()), NormVal::Int(133)],
            ]
        );
        conn.close().await.expect("close file db after part 1");

        // Part 2: Cancellation during SELECTION on the same file-backed DB.
        let sel_cx = Cx::new();
        let sel_env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), &sel_cx);
        let mut sel_conn = Connection::open_with_env(db_path_str, sel_env)
            .await
            .expect("open sel cancel conn");
        let sel_calls = Arc::new(AtomicUsize::new(0));
        sel_conn.register_deterministic_scalar_function(CancelAfterNCalls {
            name: "cancel_in_select",
            cx: sel_cx.clone(),
            trigger_at: 2,
            calls: Arc::clone(&sel_calls),
        });
        let sel_err = sel_conn
            .execute(
                "UPDATE items SET v = patch.new_v + 500 \
                 FROM patch WHERE items.k = patch.k AND cancel_in_select(patch.k) > 0 \
                 ORDER BY items.k DESC LIMIT 2;",
            )
            .await
            .expect_err("cancellation during selection must abort UPDATE");
        assert!(
            matches!(sel_err, FrankenError::Abort),
            "expected FrankenError::Abort on selection cancel, got: {sel_err:?}"
        );
        assert!(
            sel_calls.load(Ordering::SeqCst) >= 2,
            "selection hook must have fired before abort"
        );
        sel_conn.close_best_effort_in_place().await;

        // Verify selection cancellation left persisted rows untouched and integrity ok.
        let verify_sel = Connection::open(db_path_str)
            .await
            .expect("reopen after selection cancel");
        assert_eq!(
            franken_rows(&verify_sel, "PRAGMA integrity_check;").await,
            text_rows(&["ok"])
        );
        assert_eq!(
            franken_rows(&verify_sel, "SELECT k, code, v FROM items ORDER BY k;").await,
            vec![
                vec![NormVal::Int(1), NormVal::Text("c1".into()), NormVal::Int(10)],
                vec![NormVal::Int(2), NormVal::Text("p2".into()), NormVal::Int(95)],
                vec![NormVal::Int(3), NormVal::Text("p3".into()), NormVal::Int(133)],
            ]
        );
        verify_sel.close().await.expect("close verify_sel");

        // Part 3: Cancellation during MUTATION (row 1's AFTER UPDATE trigger cancels cx;
        // row 2 immediately aborts and rolls back row 1 atomically).
        let mut_cx = Cx::new();
        let mut_env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), &mut_cx);
        let mut mut_conn = Connection::open_with_env(db_path_str, mut_env)
            .await
            .expect("open mut cancel conn");
        let mut_calls = Arc::new(AtomicUsize::new(0));
        mut_conn.register_deterministic_scalar_function(CancelAfterNCalls {
            name: "cancel_in_mutation",
            cx: mut_cx.clone(),
            trigger_at: 1,
            calls: Arc::clone(&mut_calls),
        });
        mut_conn
            .execute(
                "CREATE TEMP TRIGGER cancel_on_first_mut AFTER UPDATE ON items \
                 BEGIN SELECT cancel_in_mutation(NEW.k); END;",
            )
            .await
            .expect("create temp cancel trigger");
        let mut_err = mut_conn
            .execute(
                "UPDATE items SET v = patch.new_v + 900 \
                 FROM patch WHERE items.k = patch.k \
                 ORDER BY items.k DESC LIMIT 2;",
            )
            .await
            .expect_err("cancellation during mutation must abort UPDATE");
        assert!(
            matches!(mut_err, FrankenError::Abort),
            "expected FrankenError::Abort on mutation cancel, got: {mut_err:?}"
        );
        assert_eq!(
            mut_calls.load(Ordering::SeqCst),
            1,
            "trigger must have fired on row 1 and stopped before row 2 mutated"
        );
        mut_conn.close_best_effort_in_place().await;

        // Reopen file-backed DB in BOTH FrankenSQLite AND stock SQLite to prove
        // row 1's mutation was completely rolled back and on-disk integrity is intact.
        let reopened = Connection::open(db_path_str)
            .await
            .expect("reopen after mutation cancel");
        assert_eq!(
            franken_rows(&reopened, "PRAGMA integrity_check;").await,
            text_rows(&["ok"])
        );
        let expected_final = vec![
            vec![NormVal::Int(1), NormVal::Text("c1".into()), NormVal::Int(10)],
            vec![NormVal::Int(2), NormVal::Text("p2".into()), NormVal::Int(95)],
            vec![NormVal::Int(3), NormVal::Text("p3".into()), NormVal::Int(133)],
        ];
        assert_eq!(
            franken_rows(&reopened, "SELECT k, code, v FROM items ORDER BY k;").await,
            expected_final,
            "cancellation during row 1->2 mutation must roll back row 1 completely"
        );
        reopened.close().await.expect("close reopened");

        let stock_reopened =
            rusqlite::Connection::open(&db_path).expect("stock open franken db");
        assert_eq!(
            stock_rows(&stock_reopened, "PRAGMA integrity_check;"),
            text_rows(&["ok"])
        );
        assert_eq!(
            stock_rows(&stock_reopened, "SELECT k, code, v FROM items ORDER BY k;"),
            expected_final
        );
    });
}
