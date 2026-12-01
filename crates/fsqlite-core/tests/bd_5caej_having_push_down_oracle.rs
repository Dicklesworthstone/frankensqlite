//! bd-5caej: stock's havingToWhere moves every top-level AND term of HAVING
//! that reads only GROUP BY terms (each with BINARY collation) and constants
//! into WHERE before the aggregate loop, so the rows such a term excludes
//! never join a group and never step an aggregate. fsqlite kept the term in
//! HAVING, so an aggregate stepped over an excluded row failed the statement:
//! `SELECT abs(x), sum(abs(x)) FROM e GROUP BY x HAVING x > -5` with x = 1,
//! -9223372036854775808, 3 raised "integer overflow" (stock: [[1,1],[3,3]]).
//! Stock also finalizes every aggregate of every group before it evaluates
//! HAVING or a result column, so an aggregate under CASE or iif() in a result
//! column still raises its error where fsqlite evaluated it lazily.
//!
//! `having_push_down_matches_stock` compares each statement with rusqlite's
//! bundled SQLite 3.54.1 (rows, or the error message), in memory and
//! file-backed, ad hoc and prepared, with `fsqlite.parity_cert_strict` OFF
//! and ON (ON: the answer equals stock's or the statement is refused as an
//! in-memory fallback). Negative cases, where stock does NOT move a term and a
//! push-everything implementation answers instead of failing: a term mixing a
//! key and an aggregate (`x > -5 OR count(*) > 5`), the always-false `HAVING
//! 0`, a term calling a non-deterministic function, a term with a subquery,
//! a key whose GROUP BY collation is not BINARY (NOCASE column, `GROUP BY k
//! COLLATE NOCASE`), and a term reading a non-key column. Comparison
//! semantics: on a column without affinity holding 1 and 1.0 (one BINARY
//! group), a moved `typeof(a) = 'real'` filters rows, as in stock.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE e(x INTEGER); \
                     INSERT INTO e VALUES (1), (-9223372036854775808), (3); \
                     CREATE TABLE u(b); \
                     INSERT INTO u VALUES (1), (3), (-9223372036854775808); \
                     CREATE TABLE so(x, y); \
                     INSERT INTO so VALUES (1, 9223372036854775807), (1, 1), (2, 5); \
                     CREATE TABLE m(a); \
                     INSERT INTO m VALUES (1), (1.0), (2), (2); \
                     CREATE TABLE c(k TEXT COLLATE NOCASE, v); \
                     INSERT INTO c VALUES ('A', 1), ('a', 2), ('b', 3); \
                     CREATE TABLE b(k TEXT, v); \
                     INSERT INTO b VALUES ('A', 1), ('a', 2), ('b', 3); \
                     CREATE TABLE t(a, c); \
                     INSERT INTO t VALUES (1, 9223372036854775807), (11, 1), (5, 2), (15, 3), (6, 4); \
                     CREATE TABLE one(z); \
                     INSERT INTO one VALUES (1); \
                     CREATE VIEW ve AS SELECT x, sum(abs(x)) AS s FROM e GROUP BY x HAVING x > -5;";

const REFUSAL: &str = "in-memory fallback disabled in strict parity-cert mode";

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
    let values: Vec<SqliteValue> = params.iter().map(|&p| SqliteValue::Integer(p)).collect();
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

/// Statements whose key-only HAVING terms stock moves into WHERE.
const MOVED: &[(&str, &[i64])] = &[
    // The bead's statement, and AND / OR forms of key-only terms.
    ("SELECT abs(x), sum(abs(x)) FROM e GROUP BY x HAVING x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 AND x < 10", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > 2 OR x = 1", &[]),
    // A key-only term beside an aggregate term: only the former moves.
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 AND count(*) > 0", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING count(*) > 0 AND x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING 1 AND x > -5", &[]),
    // A constant NULL moves too: no row reaches a group.
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING NULL", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING (SELECT 1) AND NULL", &[]),
    // bd-2p6wk: every never-true constant but the literal 0 and FALSE moves,
    // beside a key term, and beside a WHERE that already keeps no row (these
    // recursed without end); the subquery beside a moved NULL is never run
    // (its sum overflows).
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING 0.0", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING -0", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING 'a'", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 AND NULL", &[]),
    ("SELECT x, sum(abs(x)) FROM e WHERE NULL GROUP BY x HAVING NULL", &[]),
    ("SELECT x, sum(abs(x)) FROM e WHERE 0 GROUP BY x HAVING 'a'", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING NULL AND (SELECT sum(abs(b)) FROM u)", &[]),
    // A bound parameter is a constant; a result alias names its expression.
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > ?1", &[-5]),
    ("SELECT x AS k, sum(abs(x)) FROM e GROUP BY x HAVING k > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY 1 HAVING x > -5", &[]),
    ("SELECT x + 0 AS k, sum(abs(x)) FROM e GROUP BY k HAVING k > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e AS q GROUP BY q.x HAVING x > -5", &[]),
    // Beside an existing WHERE, a non-key term (rowid), and other key forms.
    ("SELECT x, sum(abs(x)) FROM e WHERE x <> 3 GROUP BY x HAVING x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING rowid > 0 AND x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x, x + 1 HAVING x + 1 > -4", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY +x HAVING +x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING CAST(x AS TEXT) <> '-9223372036854775808'", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 COLLATE NOCASE", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x BETWEEN -5 AND 5 AND x IN (1, 3)", &[]),
    // A deterministic function of a key; a key expression.
    ("SELECT x, count(*) FROM e GROUP BY x HAVING abs(x) < 5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING abs(x) < 5", &[]),
    ("SELECT a % 10 g, abs(sum(c)) s FROM t GROUP BY a % 10 HAVING a % 10 > 4", &[]),
    ("SELECT a % 10 g, sum(c) s FROM t GROUP BY a % 10 HAVING a % 10 < 4", &[]),
    // A join, ORDER BY, LIMIT/OFFSET, DISTINCT, a FROM subquery, a view, a
    // compound arm.
    ("SELECT e.x, sum(abs(e.x)) FROM e JOIN u ON u.b = e.x GROUP BY e.x HAVING e.x > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 ORDER BY x DESC", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 LIMIT 1 OFFSET 1", &[]),
    ("SELECT DISTINCT sum(abs(x)) FROM e GROUP BY x HAVING x > -5", &[]),
    ("SELECT * FROM (SELECT x, sum(abs(x)) AS s FROM e GROUP BY x HAVING x > -5)", &[]),
    ("SELECT * FROM ve", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 UNION ALL SELECT 9, 9", &[]),
    ("WITH w AS (SELECT x, sum(abs(x)) AS s FROM e GROUP BY x HAVING x > -5) SELECT * FROM w", &[]),
    // A grouped subquery in an expression.
    ("SELECT (SELECT sum(abs(x)) FROM e GROUP BY x HAVING x > -5 ORDER BY 1 DESC LIMIT 1)", &[]),
    ("SELECT 1 WHERE EXISTS (SELECT sum(abs(x)) FROM e GROUP BY x HAVING x > -5)", &[]),
    ("SELECT b FROM u WHERE b IN (SELECT sum(abs(x)) FROM e GROUP BY x HAVING x > -5)", &[]),
    // Comparison semantics of a moved term: 1 and 1.0 share a BINARY group.
    ("SELECT a, typeof(a), count(*) FROM m GROUP BY a HAVING typeof(a) = 'real'", &[]),
    ("SELECT a, count(*) FROM m GROUP BY a HAVING typeof(a) = 'integer'", &[]),
    ("SELECT k, count(*) FROM b GROUP BY k HAVING k = 'a' COLLATE NOCASE", &[]),
    // Stock finalizes every aggregate before HAVING and the result columns.
    ("SELECT x FROM so GROUP BY x HAVING count(*) < 2 AND sum(y) > 0", &[]),
    ("SELECT x, CASE WHEN count(*) < 2 THEN sum(y) END FROM so GROUP BY x", &[]),
    ("SELECT x, iif(count(*) < 2, sum(y), 0) FROM so GROUP BY x", &[]),
    ("SELECT x, coalesce(1, sum(y)) FROM so GROUP BY x", &[]),
    ("SELECT x FROM so GROUP BY x HAVING iif(count(*) < 2, sum(y), 0)", &[]),
    ("SELECT x FROM so GROUP BY x HAVING CASE WHEN count(*) < 2 THEN sum(y) END", &[]),
    ("SELECT x, CASE x WHEN 1 THEN 0 ELSE sum(y) END FROM so GROUP BY x", &[]),
    ("SELECT x FROM so GROUP BY x ORDER BY CASE WHEN count(*) < 2 THEN sum(y) END", &[]),
    ("SELECT so.x, CASE WHEN count(*) < 2 THEN sum(y) END FROM so JOIN one ON 1 GROUP BY so.x", &[]),
    ("SELECT so.x, iif(count(*) < 2, sum(y), 0) FROM so JOIN one ON 1 GROUP BY so.x", &[]),
    // With no failing aggregate a CASE over aggregates still answers.
    ("SELECT x, CASE WHEN count(*) > 1 THEN sum(y) - 1 ELSE 0 END FROM so WHERE y < 9 GROUP BY x", &[]),
];

/// Negative: stock keeps these terms in HAVING, so the group is formed and
/// its aggregate (or the term itself) fails, or the term reads the group's
/// value; an implementation that moves them answers differently.
const KEPT: &[(&str, &[i64])] = &[
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 OR count(*) > 5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING 0", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING FALSE", &[]),
    // A one-argument max() is the aggregate, whatever scalar shares its name.
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING max(x) > -5", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x > -5 + (random() & 0)", &[]),
    ("SELECT x, sum(abs(x)) FROM e GROUP BY x HAVING x IN (SELECT b FROM u WHERE b > -5)", &[]),
    ("SELECT k, count(*) FROM c GROUP BY k HAVING k = 'a' COLLATE BINARY", &[]),
    ("SELECT k, count(*) FROM c GROUP BY k HAVING k = 'A' COLLATE BINARY", &[]),
    ("SELECT k, count(*) FROM b GROUP BY k COLLATE NOCASE HAVING k = 'a'", &[]),
    ("SELECT k, count(*) FROM b GROUP BY k COLLATE NOCASE HAVING k = 'A'", &[]),
    ("SELECT a % 10 g, count(*) FROM t GROUP BY a % 10 HAVING a > 4", &[]),
    ("SELECT x, count(*) FROM e GROUP BY x HAVING nosuch > 0", &[]),
];

#[test]
fn having_push_down_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for strict in [false, true] {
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
                for (sql, params) in MOVED.iter().chain(KEPT) {
                    let stock = rq(&r, sql, params);
                    for prepared in [false, true] {
                        let actual = fq(&f, sql, params, prepared).await;
                        let refused = strict
                            && actual
                                .as_ref()
                                .is_err_and(|error| error.contains(REFUSAL));
                        if actual != stock && !refused {
                            diffs.push(format!(
                                "strict={strict} file={file_backed} prepared={prepared} \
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
