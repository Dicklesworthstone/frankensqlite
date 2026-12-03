//! bd-93im7: an uncorrelated HAVING subquery must not be evaluated when no
//! group exists (and must obey short-circuit and prepare-time validation rules
//! matching stock SQLite 3.54.1).
//!
//! Previously `rewrite_in_select_core` eagerly executed uncorrelated subqueries
//! in `HAVING` before any outer rows were scanned or grouped, so an empty
//! grouping such as
//! `SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)`
//! failed with "integer overflow" where stock returns `[]`.
//!
//! This oracle compares FrankenSQLite against bundled `rusqlite` (SQLite 3.54.1)
//! live across `:memory:` and file-backed databases, ad hoc and prepared
//! execution (including reusing a prepared statement across empty and non-empty
//! parameter bindings), and `PRAGMA fsqlite.parity_cert_strict` OFF and ON.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "\
CREATE TABLE e(x INTEGER);
INSERT INTO e VALUES (1), (2), (3);
CREATE TABLE empty_t(x INTEGER);
CREATE TABLE u(b INTEGER);
INSERT INTO u VALUES (1), (3), (-9223372036854775808);
CREATE TABLE ok_u(b INTEGER);
INSERT INTO ok_u VALUES (1), (2);
";

const STRICT_REFUSAL: &str = "in-memory fallback disabled in strict parity-cert mode";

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

async fn fq(conn: &Connection, sql: &str, params: &[i64], prepared: bool) -> Rows {
    let values: Vec<SqliteValue> = params.iter().map(|&p| SqliteValue::Integer(p)).collect();
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(stmt) => stmt.query_with_params(&values).await,
            Err(err) => Err(err),
        }
    } else {
        conn.query_with_params(sql, &values).await
    };
    rows.map(|rows| {
        rows.iter()
            .map(|row| row.values().iter().map(tag_f).collect())
            .collect()
    })
    .map_err(|err| err.to_string())
}

fn errors_match(actual: &str, stock: &str) -> bool {
    if actual == stock {
        return true;
    }
    let a = actual.to_ascii_lowercase();
    let s = stock.to_ascii_lowercase();
    (s.contains("integer overflow") && a.contains("integer overflow"))
        || (s.contains("malformed json") && a.contains("malformed json"))
        || (s.contains("no such column") && a.contains("no such column"))
        || (s.contains("no such table") && a.contains("no such table"))
        || (s.contains("no such function") && a.contains("no such function"))
        || (s.contains("sub-select returns") && a.contains("sub-select returns"))
}

fn outcomes_match(actual: &Rows, stock: &Rows) -> bool {
    match (actual, stock) {
        (Ok(a), Ok(s)) => a == s,
        (Err(a), Err(s)) => errors_match(a, s),
        _ => false,
    }
}

/// Single-table GROUP BY shapes that MUST compile and match stock in BOTH
/// `:memory:` and file-backed, with `parity_cert_strict` OFF AND ON (no
/// in-memory fallback refusal permitted).
const STRICT_COMPILED_CASES: &[(&str, &[i64])] = &[
    // --- Empty groupings: stock returns [] ---
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE 0 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM empty_t GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x > 100 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x > ?1 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[100],
    ),
    (
        "SELECT x, count(*) FROM e WHERE NULL GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x, sum(x) FROM e WHERE x > 100 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u) > 0",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT abs(b) FROM u WHERE b < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT json('{bad'))",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING EXISTS (SELECT 1 FROM u WHERE abs(b) > 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING NOT EXISTS (SELECT 1 FROM u WHERE abs(b) > 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING EXISTS (SELECT 1 FROM u WHERE abs(b) < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING NOT EXISTS (SELECT 1 FROM u WHERE abs(b) < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY X HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    // --- Short-circuit with a non-empty group ---
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING count(*) > 5 AND (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING count(*) = 1 OR (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING CASE WHEN count(*) > 5 THEN (SELECT sum(abs(b)) FROM u) ELSE 0 END",
        &[],
    ),
    // --- LIMIT 0 with a non-empty group ---
    (
        "SELECT x FROM e GROUP BY x HAVING (SELECT sum(abs(b)) FROM u) LIMIT 0",
        &[],
    ),
    // --- Negatives: group exists -> runtime error must surface ---
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x > ?1 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[0],
    ),
    (
        "SELECT x, count(*) FROM e WHERE x = 1 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING (SELECT abs(b) FROM u WHERE b < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING (SELECT json('{bad'))",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING EXISTS (SELECT 1 FROM u WHERE abs(b) > 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING EXISTS (SELECT 1 FROM u WHERE abs(b) < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING NOT EXISTS (SELECT 1 FROM u WHERE abs(b) < 0)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING count(*) = 1 AND (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    // --- Negatives: implicit aggregate (no GROUP BY) always has 1 group -> error surfaces ---
    (
        "SELECT count(*) FROM e WHERE NULL HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT count(*) FROM empty_t HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    // --- Negatives: prepare-time errors must still fail on empty groupings ---
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT no_such_col FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT 1 FROM no_such_table)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT no_such_fn(b) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT b, b FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING x IN (SELECT b, b FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING no_such_outer > 0 AND (SELECT 1)",
        &[],
    ),
    // --- Positive controls ---
    (
        "SELECT x, count(*) FROM e GROUP BY x HAVING (SELECT count(*) FROM ok_u) > 0 ORDER BY x",
        &[],
    ),
    (
        "SELECT x FROM e GROUP BY x HAVING EXISTS (SELECT 1 FROM ok_u WHERE ok_u.b = 1) ORDER BY x",
        &[],
    ),
    (
        "SELECT x, count(*) FROM e GROUP BY x HAVING count(*) = (SELECT min(b) FROM ok_u) ORDER BY x",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x > ?1 GROUP BY x HAVING (SELECT max(b) FROM ok_u) > 1 ORDER BY x",
        &[0],
    ),
    (
        "SELECT x FROM e WHERE x > ?1 GROUP BY x HAVING (SELECT max(b) FROM ok_u) > 1 ORDER BY x",
        &[100],
    ),
];

/// Broader grouped shapes (IN subqueries in HAVING, joins, CTEs, derived
/// tables, grouped windows, compounds, FROM-less GROUP BY, correlated HAVING).
/// Must match stock 100% with strict OFF; under strict ON must either match
/// stock or return the strict fallback refusal (never a wrong result or
/// premature subquery overflow).
const BROADER_CASES: &[(&str, &[i64])] = &[
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING x IN (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING 1 IN (SELECT abs(b) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING x NOT IN (SELECT abs(b) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE x = 1 GROUP BY x HAVING x IN (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e GROUP BY x HAVING x IN (SELECT b FROM ok_u) ORDER BY x",
        &[],
    ),
    (
        "SELECT e.x FROM e JOIN empty_t ON empty_t.x = e.x GROUP BY e.x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "WITH c AS (SELECT x FROM e WHERE x > 100) SELECT x FROM c GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM (SELECT x FROM e WHERE x > 100) GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x, row_number() OVER (ORDER BY x) FROM e WHERE x > 100 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x FROM e WHERE NULL GROUP BY x HAVING (SELECT sum(abs(b)) FROM u) UNION ALL SELECT 99",
        &[],
    ),
    (
        "SELECT 1 WHERE 0 GROUP BY 1 HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT 1 GROUP BY 1 HAVING (SELECT sum(abs(b)) FROM u)",
        &[],
    ),
    (
        "SELECT x, count(*) FROM e GROUP BY x HAVING EXISTS (SELECT 1 FROM ok_u WHERE ok_u.b = e.x) ORDER BY x",
        &[],
    ),
];

async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
    tag: &str,
) -> (Connection, rusqlite::Connection) {
    let (f, r) = if file_backed {
        (
            Connection::open(dir.path().join(format!("f_{tag}.db")).to_str().unwrap())
                .await
                .unwrap(),
            rusqlite::Connection::open(dir.path().join(format!("r_{tag}.db"))).unwrap(),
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

#[test]
fn having_subquery_without_group_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for strict in [false, true] {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) = open_pair(&dir, file_backed, if strict { "strict" } else { "std" }).await;
                if strict {
                    f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                        .await
                        .unwrap();
                }

                for (sql, params) in STRICT_COMPILED_CASES {
                    let stock = rq(&r, sql, params);
                    for prepared in [false, true] {
                        let actual = fq(&f, sql, params, prepared).await;
                        if !outcomes_match(&actual, &stock) {
                            diffs.push(format!(
                                "[STRICT_COMPILED] strict={strict} file={file_backed} prepared={prepared} \
                                 {sql} {params:?}: fsqlite={actual:?}, stock={stock:?}"
                            ));
                        }
                    }
                }

                for (sql, params) in BROADER_CASES {
                    let stock = rq(&r, sql, params);
                    for prepared in [false, true] {
                        let actual = fq(&f, sql, params, prepared).await;
                        let refused = strict
                            && actual
                                .as_ref()
                                .is_err_and(|err| err.contains(STRICT_REFUSAL));
                        if !outcomes_match(&actual, &stock) && !refused {
                            diffs.push(format!(
                                "[BROADER] strict={strict} file={file_backed} prepared={prepared} \
                                 {sql} {params:?}: fsqlite={actual:?}, stock={stock:?}"
                            ));
                        }
                    }
                }

                f.close().await.unwrap();
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn prepared_statement_reuse_across_empty_and_non_empty_groupings() {
    asupersync::test_utils::run_test(|| async {
        let sql = "SELECT x FROM e WHERE x > ?1 GROUP BY x HAVING (SELECT sum(abs(b)) FROM u)";
        let mut diffs = Vec::new();
        for strict in [false, true] {
            for file_backed in [false, true] {
                let dir = tempfile::tempdir().unwrap();
                let (f, r) =
                    open_pair(&dir, file_backed, if strict { "reuse_s" } else { "reuse" }).await;
                if strict {
                    f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
                        .await
                        .unwrap();
                }

                // Reuse in both orders: empty -> non-empty -> empty, and non-empty -> empty.
                for sequence in [[100_i64, 0, 100].as_slice(), [0_i64, 100, 0].as_slice()] {
                    let stmt = match f.prepare(sql).await {
                        Ok(s) => s,
                        Err(err) => {
                            diffs.push(format!(
                                "strict={strict} file={file_backed} seq={sequence:?} prepare failed: {err}"
                            ));
                            continue;
                        }
                    };
                    for &param in sequence {
                        let stock = rq(&r, sql, &[param]);
                        let actual = stmt
                            .query_with_params(&[SqliteValue::Integer(param)])
                            .await
                            .map(|rows| {
                                rows.iter()
                                    .map(|row| row.values().iter().map(tag_f).collect())
                                    .collect()
                            })
                            .map_err(|err| err.to_string());
                        if !outcomes_match(&actual, &stock) {
                            diffs.push(format!(
                                "strict={strict} file={file_backed} seq={sequence:?} ?1={param}: \
                                 fsqlite={actual:?}, stock={stock:?}"
                            ));
                        }
                    }
                }

                f.close().await.unwrap();
            }
        }
        assert!(
            diffs.is_empty(),
            "{} prepared-reuse divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
