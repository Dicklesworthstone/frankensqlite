//! bd-7td98: stock skips the OFFSET rows of a grouped or windowed SELECT
//! before it computes their result columns (codeOffset precedes
//! selectInnerLoop's result expressions), and computes nothing past the LIMIT,
//! whenever no final sorter runs: no ORDER BY, or one that names the GROUP BY
//! terms, and no DISTINCT. The grouped executors (single table and join) and
//! the window executor projected every group or row and only then dropped the
//! OFFSET ones, so a skipped row's error failed the statement:
//! `SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 2` with x = 1,
//! -9223372036854775808, 3 raised "integer overflow" (stock: [[3]]).
//!
//! `skipped_rows_never_compute_their_results_like_stock` compares each
//! statement with rusqlite's bundled SQLite 3.54.1 (rows, or the error
//! message), in memory and file-backed, ad hoc and prepared. Negative cases,
//! where stock fails too: the row at the OFFSET is emitted (OFFSET 0 for the
//! groups, OFFSET 1 for the window rows), a sorter computes every row (ORDER
//! BY a result column or an aggregate, an outer ORDER BY over a window,
//! DISTINCT), and a HAVING that names the failing result alias evaluates it
//! for every group. A skipped group still computes its aggregates, as stock's
//! finalizeAggFunctions runs before codeOffset: an aggregate's error (a sum()
//! overflow, an abs() overflow in its argument) still fails the statement,
//! while the expression around the call (the abs() of `abs(sum(x))`) is never
//! computed. `compiled_grouped_offsets_like_stock` checks the grouped
//! shapes the VDBE compiles, under `fsqlite.parity_cert_strict` ON.
//!
//! `compound_arms_skip_the_shared_offset_like_stock`: the arms of an
//! unordered UNION ALL share the compound's one OFFSET counter in stock, so a
//! grouped or windowed arm skips the OFFSET groups or rows it reaches before
//! their result columns and leaves the rest of the OFFSET to the next arm
//! (`SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 2`,
//! stock [[3]]; with OFFSET 3, [[99]]). Such an arm ran with LIMIT + OFFSET
//! and no OFFSET of its own, and the compound dropped the OFFSET rows after
//! their result columns: "integer overflow". Negative cases, where stock
//! fails too: the row at the OFFSET is computed (also in a later arm the
//! OFFSET does not reach), a skipped group still computes its aggregates, and
//! UNION, a DISTINCT arm, the compound's ORDER BY or a HAVING that names the
//! failing alias compute every row. A group HAVING drops consumes no OFFSET.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE e(x INTEGER); \
                     INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                     CREATE TABLE u(b); \
                     INSERT INTO u VALUES (1), (3), (-9223372036854775808); \
                     CREATE TABLE j(t TEXT); \
                     INSERT INTO j VALUES ('1'), ('[2]'), ('{bad'); \
                     CREATE TABLE so(x, y); \
                     INSERT INTO so VALUES (1, 9223372036854775807), (1, 1), (2, 5);";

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

fn rq(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let mut st = conn.prepare(sql).map_err(stock_err)?;
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .map_err(stock_err)?
    .collect::<Result<Vec<_>, _>>()
    .map_err(stock_err)
}

/// fsqlite's answer ad hoc (`false`) or through a prepared statement (`true`).
async fn fq(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|error| error.to_string())
}

/// Shapes the grouped and window executors run (strict mode refuses them on
/// every tree: they are in-memory fallbacks by design).
const EXECUTOR_CASES: &[&str] = &[
    // GROUP BY on one table: the bead's statement and its variants.
    "SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 1",
    "SELECT abs(x) FROM e GROUP BY x LIMIT -1 OFFSET 1",
    "SELECT abs(x) FROM e GROUP BY x LIMIT 2, 1",
    "SELECT abs(sum(x)) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(max(x)) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x), count(*) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x) AS a FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x HAVING 1 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0 LIMIT 1 OFFSET 1",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 LIMIT 1 OFFSET 1",
    "SELECT x FROM e GROUP BY x LIMIT 1 OFFSET 1",
    // An ORDER BY that names the GROUP BY terms needs no sorter, in either
    // direction (DESC puts the failing group last).
    "SELECT abs(x) FROM e GROUP BY x ORDER BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY e.x ASC LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY x DESC LIMIT 2",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY x DESC LIMIT 1 OFFSET 1",
    // Nothing past the LIMIT: the third group is malformed JSON.
    "SELECT json(t) FROM j GROUP BY t LIMIT 2",
    "SELECT json(t), count(*) FROM j GROUP BY t ORDER BY t LIMIT 1 OFFSET 1",
    // After a join.
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x LIMIT 1 OFFSET 2",
    "SELECT abs(e.x), count(*) FROM e JOIN u ON u.b = e.x GROUP BY e.x LIMIT 2 OFFSET 1",
    // Window functions: rows in window order.
    "SELECT abs(x), row_number() OVER () FROM e LIMIT 1 OFFSET 2",
    "SELECT abs(x), row_number() OVER (ORDER BY x) FROM e LIMIT 1 OFFSET 2",
    "SELECT abs(x), row_number() OVER (ORDER BY x) FROM e LIMIT -1 OFFSET 1",
    "SELECT abs(x), sum(x) OVER () FROM e LIMIT 1 OFFSET 2",
    "SELECT abs(x), count(*) OVER (PARTITION BY x) FROM e LIMIT 1 OFFSET 2",
    "SELECT json(t), row_number() OVER () FROM j LIMIT 2",
    // Negative: the row at the OFFSET fails, as in stock.
    "SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 0",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY x DESC LIMIT 1 OFFSET 2",
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x LIMIT 1",
    "SELECT abs(x), row_number() OVER () FROM e LIMIT 1 OFFSET 1",
    "SELECT json(t) FROM j GROUP BY t LIMIT 3",
    // Negative: a sorter computes every row, as in stock.
    "SELECT abs(x) FROM e GROUP BY x ORDER BY 1 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY count(*) LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x ORDER BY x NULLS LAST LIMIT 1 OFFSET 2",
    "SELECT DISTINCT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x), row_number() OVER () FROM e ORDER BY x LIMIT 1 OFFSET 2",
    "SELECT DISTINCT abs(x), row_number() OVER () FROM e LIMIT 1 OFFSET 2",
    // Negative: HAVING names the failing alias, so every group computes it.
    "SELECT abs(x) AS a, x FROM e GROUP BY x HAVING a > 0 LIMIT 1 OFFSET 2",
    // Negative: a skipped group still computes its aggregates, so their
    // errors fail the statement, as in stock (an executor that skips the
    // whole group answers instead).
    "SELECT abs(x), sum(abs(x)) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT x, abs(sum(abs(x))) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT abs(x), sum(y) FROM so GROUP BY x LIMIT 1 OFFSET 1",
    "SELECT x, sum(y) FROM so GROUP BY x LIMIT 1 OFFSET 1",
    "SELECT abs(e.x), sum(abs(e.x)) FROM e JOIN u ON u.b = e.x GROUP BY e.x LIMIT 1 OFFSET 2",
    // ... while a group past the LIMIT computes nothing, as in stock.
    "SELECT abs(x), sum(y) FROM so GROUP BY x ORDER BY x DESC LIMIT 1",
];

/// Grouped shapes the VDBE compiles, checked with strict mode ON and OFF.
const COMPILED_CASES: &[&str] = &[
    "SELECT x, count(*) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT x, sum(x) FROM e GROUP BY x LIMIT -1 OFFSET 1",
];

/// Grouped and windowed UNION ALL arms under the compound's OFFSET (strict
/// mode refuses the executors they run in, as for `EXECUTOR_CASES`).
const COMPOUND_ARM_CASES: &[&str] = &[
    // The arm skips the OFFSET groups before their result columns.
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 2 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT -1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
    "SELECT abs(x), count(*) FROM e GROUP BY x UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 2",
    "SELECT abs(sum(x)) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x HAVING count(*) > 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    // The OFFSET the arm's groups did not use carries on to the next arms.
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 98 UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 4",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 5",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 4",
    // A group HAVING drops consumes no OFFSET.
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x HAVING x > -5 UNION ALL SELECT 99 LIMIT 2 OFFSET 1",
    // A grouped arm after other arms gets the OFFSET they left.
    "SELECT 99 UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 3",
    "SELECT 99 UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 2",
    "SELECT 98 UNION ALL SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 2 OFFSET 3",
    "SELECT count(*) FROM e UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 3",
    "SELECT b FROM u UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 2 OFFSET 5",
    // After a join.
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(e.x) FROM e JOIN u ON u.b = e.x GROUP BY e.x UNION ALL SELECT 99 LIMIT 1 OFFSET 3",
    // Window arms: rows in window order.
    "SELECT abs(x), row_number() OVER () FROM e UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 2",
    "SELECT abs(x), row_number() OVER (ORDER BY x) FROM e UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 1",
    "SELECT abs(x), row_number() OVER () FROM e UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 3",
    "SELECT abs(x), count(*) OVER () FROM e UNION ALL SELECT 99, 0 LIMIT 2 OFFSET 2",
    "SELECT 7, 7 UNION ALL SELECT abs(x), row_number() OVER () FROM e LIMIT 1 OFFSET 3",
    // Nothing past the LIMIT: the third group is malformed JSON.
    "SELECT json(t) FROM j GROUP BY t UNION ALL SELECT 99 LIMIT 2",
    "SELECT json(t) FROM j GROUP BY t UNION ALL SELECT 99 LIMIT 1 OFFSET 1",
    // Negative: the row at the OFFSET fails, as in stock.
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 0",
    "SELECT json(t) FROM j GROUP BY t UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(x), row_number() OVER () FROM e UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 1",
    "SELECT 99 UNION ALL SELECT abs(x) FROM e GROUP BY x LIMIT 1 OFFSET 1",
    // Negative: a skipped group still computes its aggregates.
    "SELECT abs(x), sum(abs(x)) FROM e GROUP BY x UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 2",
    "SELECT abs(x), sum(y) FROM so GROUP BY x UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 1",
    "SELECT x, sum(y) FROM so GROUP BY x UNION ALL SELECT 99, 0 LIMIT 1 OFFSET 1",
    // Negative: UNION, a DISTINCT arm, the compound's ORDER BY, and a HAVING
    // that names the failing alias compute every row, as in stock.
    "SELECT abs(x) FROM e GROUP BY x UNION SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT DISTINCT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
    "SELECT abs(x) FROM e GROUP BY x UNION ALL SELECT 99 ORDER BY 1 LIMIT 1 OFFSET 2",
    "SELECT abs(x) AS a FROM e GROUP BY x HAVING a > 0 UNION ALL SELECT 99 LIMIT 1 OFFSET 2",
];

async fn divergences(cases: &[&str], strict: bool) -> Vec<String> {
    let mut diffs = Vec::new();
    for file_backed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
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
        if strict {
            f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                .await
                .unwrap();
        }
        for sql in cases {
            let stock = rq(&r, sql);
            for prepared in [false, true] {
                let actual = fq(&f, sql, prepared).await;
                if actual != stock {
                    diffs.push(format!(
                        "strict={strict} file={file_backed} prepared={prepared} {sql}: \
                         fsqlite={actual:?}, stock={stock:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
    }
    diffs
}

#[test]
fn skipped_rows_never_compute_their_results_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = divergences(EXECUTOR_CASES, false).await;
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn compound_arms_skip_the_shared_offset_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let diffs = divergences(COMPOUND_ARM_CASES, false).await;
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn compiled_grouped_offsets_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = divergences(COMPILED_CASES, true).await;
        diffs.extend(divergences(COMPILED_CASES, false).await);
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
