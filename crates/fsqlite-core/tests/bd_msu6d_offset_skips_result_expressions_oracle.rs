//! bd-msu6d / bd-p9vt3: a row that OFFSET skips computes none of its result
//! columns, as in stock, where `selectInnerLoop` runs `codeOffset` before it
//! codes them. A compound arm whose result list holds a correlated EXISTS was
//! replayed with LIMIT + OFFSET rows projected before the skipped ones were
//! dropped, so `SELECT EXISTS(SELECT 1 FROM u WHERE abs(e.x) > 0) FROM e UNION
//! ALL SELECT 99 LIMIT 1 OFFSET 2` failed with "integer overflow" where stock
//! answers [[1]]. 21b14f64c (bd-msu6d) fixed the answer by sending such an
//! arm to the in-memory fallback, which strict mode refuses although the
//! plain SELECT runs compiled (bd-p9vt3). The arm now runs the program
//! statement dispatch compiles for it, whose OFFSET check precedes its result
//! columns.
//!
//! Every case is compared with rusqlite's bundled SQLite 3.54.1, in memory
//! and file-backed, ad hoc and prepared: a raising result column in a simple
//! SELECT, after a join, and in every arm position of UNION ALL and UNION;
//! the same statements with OFFSET 0 or an OFFSET short of the raising row,
//! which must still fail as stock does; and a counting function that must run
//! once per returned row of its arm (stock's rows give the count). A strict
//! parity-cert check shows the compound arm runs compiled, as its plain
//! SELECT does, while an EXISTS over a join (the interpreted lane, refused by
//! strict mode) is refused either way.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const SETUP: &str = "CREATE TABLE e(x INTEGER); \
                     INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                     CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER); \
                     INSERT INTO u VALUES (1, 1); \
                     CREATE TABLE s(k INTEGER, v INTEGER); \
                     INSERT INTO s VALUES (1, 10), (2, 80), (3, 30);";

/// The correlated EXISTS whose scan reaches `abs(-9223372036854775808)` on
/// the second row of `e`.
const EX: &str = "EXISTS(SELECT 1 FROM u WHERE abs(e.x) > 0)";

type Rows = Result<Vec<Vec<String>>, String>;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

/// Stock's message alone, without the SQL text rusqlite appends.
fn stock_err(e: rusqlite::Error) -> String {
    match e {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    }
}

fn rq(conn: &rusqlite::Connection, sql: &str, params: &[i64]) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map(rusqlite::params_from_iter(params.iter()), |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, params: &[i64], prepared: bool) -> Rows {
    let values: Vec<_> = params.iter().copied().map(SqliteValue::Integer).collect();
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query_with_params(&values).await,
            Err(error) => Err(error),
        }
    } else {
        conn.query_with_params(sql, &values).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

async fn open_pair(
    file_backed: bool,
    dir: &tempfile::TempDir,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
        (
            Connection::open(dir.path().join("f.db").to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
        )
    } else {
        (
            Connection::open(":memory:").await.unwrap(),
            rusqlite::Connection::open_in_memory().unwrap(),
        )
    };
    f.execute_batch(SETUP).await.unwrap();
    r.execute_batch(SETUP).unwrap();
    (f, r)
}

fn raising_cases() -> Vec<(String, Vec<i64>)> {
    let mut cases: Vec<(String, Vec<i64>)> = [
        // A simple SELECT.
        "SELECT abs(x) FROM e LIMIT 1 OFFSET 2".to_owned(),
        format!("SELECT {EX} FROM e LIMIT 1 OFFSET 2"),
        "SELECT (SELECT abs(e.x)) FROM e LIMIT 1 OFFSET 2".to_owned(),
        // After a join.
        "SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT 1 OFFSET 2".to_owned(),
        "SELECT abs(e.x), u.a FROM e LEFT JOIN u ON u.a = 1 LIMIT 1 OFFSET 2".to_owned(),
        "SELECT EXISTS(SELECT 1 FROM s WHERE abs(e.x) > 0) FROM e JOIN u ON u.a = 1 \
         LIMIT 1 OFFSET 2"
            .to_owned(),
        // UNION ALL: the first, a middle and the last arm, more than one arm
        // with an OFFSET still owed, and every LIMIT form.
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2"),
        format!("SELECT NOT {EX} FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2"),
        format!("SELECT x, {EX} FROM e UNION ALL SELECT 99, 98 LIMIT 1 OFFSET 2"),
        format!("SELECT {EX} FROM e WHERE x <> 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 2"),
        format!("SELECT 99 UNION ALL SELECT {EX} FROM e LIMIT 1 OFFSET 3"),
        format!("SELECT 98 UNION ALL SELECT 99 UNION ALL SELECT {EX} FROM e LIMIT 1 OFFSET 4"),
        format!("SELECT 98 UNION ALL SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 2 OFFSET 3"),
        format!("SELECT {EX} FROM e UNION ALL SELECT {EX} FROM e LIMIT 1 OFFSET 5"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT -1 OFFSET 2"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 5 OFFSET 2"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 3"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 2, 1"),
        "SELECT EXISTS(SELECT 1 FROM s WHERE s.k = e.x AND abs(e.x) > 0) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2"
            .to_owned(),
        "SELECT EXISTS(SELECT 1 FROM u WHERE u.a = 1 AND abs(e.x) > 0) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2"
            .to_owned(),
        "SELECT abs(x) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2".to_owned(),
        "SELECT (SELECT abs(e.x)) FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2".to_owned(),
        // A join inside the arm, and an EXISTS over a join (the interpreted
        // lane).
        "SELECT abs(e.x) FROM e JOIN u ON u.a = 1 UNION ALL SELECT 99 LIMIT 1 OFFSET 2".to_owned(),
        "SELECT EXISTS(SELECT 1 FROM s WHERE abs(e.x) > 0) FROM e JOIN u ON u.a = 1 \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2"
            .to_owned(),
        "SELECT EXISTS(SELECT 1 FROM u JOIN s ON s.k = u.id WHERE abs(e.x) > 0) FROM e \
         UNION ALL SELECT 99 LIMIT 1 OFFSET 2"
            .to_owned(),
        // UNION computes every arm row to remove duplicates; stock decides.
        "SELECT abs(x) FROM e UNION SELECT 99 LIMIT 1 OFFSET 2".to_owned(),
        format!("SELECT {EX} FROM e UNION SELECT 99 LIMIT 1 OFFSET 1"),
        format!("SELECT 99 UNION SELECT {EX} FROM e LIMIT 1 OFFSET 1"),
        // Negative: OFFSET 0, or an OFFSET short of the raising row, computes
        // that row and fails as stock does.
        "SELECT abs(x) FROM e LIMIT -1 OFFSET 0".to_owned(),
        format!("SELECT {EX} FROM e LIMIT 2 OFFSET 0"),
        "SELECT abs(e.x) FROM e JOIN u ON u.a = 1 LIMIT 2 OFFSET 0".to_owned(),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 3 OFFSET 0"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 1"),
        format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT -1 OFFSET 1"),
        format!("SELECT 99 UNION ALL SELECT {EX} FROM e LIMIT 1 OFFSET 2"),
        format!("SELECT {EX} FROM e WHERE x <> 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 1"),
    ]
    .into_iter()
    .map(|sql| (sql, Vec::new()))
    .collect();
    // Parameters, numbered across the arms in text order.
    let bound = "SELECT EXISTS(SELECT 1 FROM u WHERE u.a = ? AND abs(e.x) > 0) FROM e \
                 UNION ALL SELECT ? LIMIT ? OFFSET ?";
    for params in [[1, 99, 1, 2], [1, 99, 1, 1], [1, 99, -1, 0], [2, 99, 1, 3]] {
        cases.push((bound.to_owned(), params.to_vec()));
    }
    cases
}

#[test]
fn offset_skipped_rows_compute_no_result_column_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let cases = raising_cases();
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            for (sql, params) in &cases {
                let stock = rq(&r, sql, params);
                for prepared in [false, true] {
                    let actual = fq(&f, sql, params, prepared).await;
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql} {params:?}: \
                             fsqlite={actual:?}, stock={stock:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

struct OffsetCalls(Arc<AtomicUsize>);

impl fsqlite_func::ScalarFunction for OffsetCalls {
    fn name(&self) -> &'static str {
        "offset_calls"
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(args[0].clone())
    }
}

/// Statements whose first column is `'a'` on the rows of the arm that calls
/// `offset_calls` once per returned row, and `'b'` on the others. Stock runs
/// the same statement with the call removed, and its `'a'` rows are the
/// number of calls stock makes.
const COUNTED: &[&str] = &[
    "SELECT 'a', offset_calls(k) FROM s LIMIT ? OFFSET ?",
    "SELECT 'a', offset_calls(s.k) FROM s JOIN u ON u.a = 1 LIMIT ? OFFSET ?",
    "SELECT 'a', EXISTS(SELECT 1 FROM u WHERE offset_calls(s.k) > 0) FROM s LIMIT ? OFFSET ?",
    "SELECT 'a', offset_calls(k) FROM s UNION ALL SELECT 'b', 99 LIMIT ? OFFSET ?",
    "SELECT 'a', EXISTS(SELECT 1 FROM u WHERE offset_calls(s.k) > 0) FROM s \
     UNION ALL SELECT 'b', 99 LIMIT ? OFFSET ?",
    "SELECT 'b', 99 UNION ALL SELECT 'a', EXISTS(SELECT 1 FROM u WHERE offset_calls(s.k) > 0) \
     FROM s LIMIT ? OFFSET ?",
    "SELECT 'a', offset_calls(s.k) FROM s JOIN u ON u.a = 1 \
     UNION ALL SELECT 'b', 99 LIMIT ? OFFSET ?",
];

#[test]
fn offset_skipped_rows_never_call_a_result_function() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(file_backed, &dir).await;
            let calls = Arc::new(AtomicUsize::new(0));
            f.register_nondeterministic_scalar_function(OffsetCalls(Arc::clone(&calls)));
            for sql in COUNTED {
                let stock_sql = sql
                    .replace("offset_calls(s.k)", "s.k")
                    .replace("offset_calls(k)", "k");
                for (limit, offset) in [(1, 2), (2, 1), (1, 0), (5, 2), (-1, 2), (1, 3), (1, 4)] {
                    let stock = rq(&r, &stock_sql, &[limit, offset]);
                    let stock_calls = stock.as_ref().map_or(0, |rows| {
                        rows.iter().filter(|row| row[0] == "text:a").count()
                    });
                    for prepared in [false, true] {
                        calls.store(0, Ordering::Relaxed);
                        let actual = fq(&f, sql, &[limit, offset], prepared).await;
                        let made = calls.load(Ordering::Relaxed);
                        if actual != stock || made != stock_calls {
                            diffs.push(format!(
                                "file={file_backed} prepared={prepared} {limit}/{offset} {sql}: \
                                 fsqlite={actual:?} calls={made}, stock={stock:?} calls={stock_calls}"
                            ));
                        }
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

/// Strict parity-cert mode refuses the in-memory (interpreted) executor. A
/// compound arm with a correlated EXISTS the compiled scan answers runs
/// compiled, as its plain SELECT does; an EXISTS over a join keeps the
/// interpreted lane, refused plain and as an arm, so the check tells the
/// routes apart. In memory, where strict mode sees every fallback.
#[test]
fn compound_arm_runs_where_its_plain_select_runs() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let (f, r) = open_pair(false, &dir).await;
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        for sql in [
            format!("SELECT {EX} FROM e LIMIT 1 OFFSET 2"),
            format!("SELECT {EX} FROM e UNION ALL SELECT 99 LIMIT 1 OFFSET 2"),
            format!("SELECT 99 UNION ALL SELECT {EX} FROM e LIMIT 1 OFFSET 3"),
            format!("SELECT x, {EX} FROM e UNION ALL SELECT 99, 98 LIMIT 5 OFFSET 2"),
        ] {
            let stock = rq(&r, &sql, &[]);
            assert!(stock.is_ok(), "stock answers `{sql}`: {stock:?}");
            for prepared in [false, true] {
                assert_eq!(
                    fq(&f, &sql, &[], prepared).await,
                    stock,
                    "prepared={prepared}: `{sql}` must run compiled and match stock"
                );
            }
        }
        for sql in [
            "SELECT EXISTS(SELECT 1 FROM u JOIN s ON s.k = u.id WHERE abs(e.x) > 0) FROM e \
             LIMIT 1 OFFSET 2",
            "SELECT EXISTS(SELECT 1 FROM u JOIN s ON s.k = u.id WHERE abs(e.x) > 0) FROM e \
             UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
        ] {
            let refused = fq(&f, sql, &[], false).await;
            assert!(
                refused
                    .as_ref()
                    .is_err_and(|error| error.contains("in-memory fallback disabled")),
                "`{sql}` keeps the interpreted lane, which strict mode refuses: {refused:?}"
            );
        }
        f.close().await.unwrap();
    });
}
