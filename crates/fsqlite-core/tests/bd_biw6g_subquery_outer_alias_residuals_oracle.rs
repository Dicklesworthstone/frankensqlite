//! bd-biw6g: residuals of bd-8gd1n — a subquery reading an enclosing SELECT's
//! result alias must match stock SQLite 3.54.1 across:
//! - (a) an inner FROM source labelled like an outer source read by the alias
//!   (capture-proof alpha-renaming of the outer source);
//! - (b) a derived table or CTE inside the subquery (both referencing the outer
//!   alias in the subquery's own WHERE/ORDER BY and inside the derived
//!   table/CTE body);
//! - (c) a nested SELECT's own result aliases, outer SELECTs whose FROM is a
//!   derived table or CTE, and nesting depth of 3;
//! - negative / shadowing cases: an inner FROM column, derived-table column,
//!   CTE column, or middle-level alias/column spelled like the outer alias
//!   still wins as in stock, and unknown/qualified names still fail with
//!   stock's error text.
//!
//! Verified live against bundled rusqlite (SQLite 3.54.1), in memory and
//! file-backed, ad hoc and prepared, and under `PRAGMA fsqlite.parity_cert_strict`
//! both OFF and ON.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "\
CREATE TABLE s(p, q);
INSERT INTO s VALUES (8, 1), (2, 5), (5, 8), (NULL, 9);
CREATE TABLE u(b);
INSERT INTO u VALUES (8), (4), (2);
CREATE TABLE s_idx(p, q);
CREATE INDEX s_idx_q ON s_idx(q);
INSERT INTO s_idx VALUES (8, 1), (2, 5), (5, 8), (NULL, 9);";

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

/// `(alias_sql, written_out_qualified_sql)` — `Some(written_out)` is checked
/// for exact parity under `parity_cert_strict = ON` as well.
const CASES: &[(&str, Option<&str>)] = &[
    // (a) Inner FROM source labelled like the outer one.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = x) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = outer_s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.p = x) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM s WHERE s.p = outer_s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE x IN (SELECT s.p FROM s WHERE s.p > x - 1) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE x IN (SELECT s.p FROM s WHERE s.p > outer_s.p - 1) ORDER BY x"),
    ),
    (
        "SELECT p + 1 AS x FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = x) ORDER BY x",
        Some("SELECT outer_s.p + 1 AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = outer_s.p + 1) ORDER BY x"),
    ),
    (
        "SELECT a.p AS x FROM s AS a WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.q = x) ORDER BY x",
        Some("SELECT outer_a.p AS x FROM s AS outer_a WHERE EXISTS (SELECT 1 FROM s AS a WHERE a.q = outer_a.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE s.q < 8 AND EXISTS (SELECT 1 FROM s WHERE s.q = x) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE outer_s.q < 8 AND EXISTS (SELECT 1 FROM s WHERE s.q = outer_s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = x) AND EXISTS (SELECT 1 FROM u WHERE u.b = s.p) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = outer_s.p) AND EXISTS (SELECT 1 FROM u WHERE u.b = outer_s.p) ORDER BY x"),
    ),
    // Indexed same-label table (compiled semijoin path under strict ON).
    (
        "SELECT p AS x FROM s_idx WHERE EXISTS (SELECT 1 FROM s_idx WHERE s_idx.q = x) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s_idx AS outer_s WHERE EXISTS (SELECT 1 FROM s_idx WHERE s_idx.q = outer_s.p) ORDER BY x"),
    ),
    // (b) Derived table inside the subquery.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE d.b = x) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE d.b = s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE (SELECT count(*) FROM (SELECT b FROM u WHERE b <= x)) = 2 ORDER BY x",
        Some("SELECT p AS x FROM s WHERE (SELECT count(*) FROM (SELECT b FROM u WHERE b <= s.p)) = 2 ORDER BY x"),
    ),
    (
        "SELECT p AS x, q FROM s ORDER BY (SELECT count(*) FROM (SELECT b FROM u WHERE b <= x)), q",
        Some("SELECT p AS x, q FROM s ORDER BY (SELECT count(*) FROM (SELECT b FROM u WHERE b <= s.p)), q"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM (SELECT q AS b FROM s) AS d WHERE d.b = x) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM (SELECT q AS b FROM s) AS d WHERE d.b = outer_s.p) ORDER BY x"),
    ),
    // (b) CTE inside the subquery.
    (
        "SELECT p AS x FROM s WHERE EXISTS (WITH c AS (SELECT b FROM u) SELECT 1 FROM c WHERE c.b = x) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (WITH c AS (SELECT b FROM u) SELECT 1 FROM c WHERE c.b = s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (WITH c(k) AS (SELECT b FROM u) SELECT 1 FROM c WHERE c.k = x) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (WITH c(k) AS (SELECT b FROM u) SELECT 1 FROM c WHERE c.k = s.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (WITH c AS (SELECT b FROM u WHERE b <= x) SELECT 1 FROM c WHERE c.b = 4) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (WITH c AS (SELECT b FROM u WHERE b <= s.p) SELECT 1 FROM c WHERE c.b = 4) ORDER BY x"),
    ),
    // (c) Nested SELECT's own result aliases, and outer derived-table / CTE sources.
    (
        "SELECT y FROM (SELECT p AS y FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = y) LIMIT 10) ORDER BY y",
        Some("SELECT y FROM (SELECT p AS y FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p) LIMIT 10) ORDER BY y"),
    ),
    (
        "WITH c AS MATERIALIZED (SELECT p AS y FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = y)) SELECT y FROM c ORDER BY y",
        Some("WITH c AS MATERIALIZED (SELECT p AS y FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p)) SELECT y FROM c ORDER BY y"),
    ),
    (
        "SELECT q FROM s WHERE EXISTS (SELECT b AS y FROM u WHERE u.b = s.p AND EXISTS (SELECT 1 FROM s AS s2 WHERE s2.q = y)) ORDER BY q",
        Some("SELECT q FROM s WHERE EXISTS (SELECT b AS y FROM u WHERE u.b = s.p AND EXISTS (SELECT 1 FROM s AS s2 WHERE s2.q = u.b)) ORDER BY q"),
    ),
    (
        "SELECT q FROM s WHERE EXISTS (SELECT b AS y FROM u WHERE u.b = s.p AND EXISTS (SELECT 1 FROM u WHERE u.b = y)) ORDER BY q",
        Some("SELECT q FROM s WHERE EXISTS (SELECT outer_u.b AS y FROM u AS outer_u WHERE outer_u.b = s.p AND EXISTS (SELECT 1 FROM u WHERE u.b = outer_u.b)) ORDER BY q"),
    ),
    (
        "SELECT p AS x FROM (SELECT p, q FROM s) AS d WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x) ORDER BY x",
        Some("SELECT p AS x FROM (SELECT p, q FROM s) AS d WHERE EXISTS (SELECT 1 FROM u WHERE u.b = d.p) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM (SELECT p, q FROM s) WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x) ORDER BY x",
        Some("SELECT p AS x FROM (SELECT p, q FROM s) AS outer_d WHERE EXISTS (SELECT 1 FROM u WHERE u.b = outer_d.p) ORDER BY x"),
    ),
    (
        "WITH c AS (SELECT p, q FROM s) SELECT p AS x FROM c WHERE EXISTS (SELECT 1 FROM c WHERE c.q = x) ORDER BY x",
        Some("WITH c AS (SELECT p, q FROM s) SELECT outer_c.p AS x FROM c AS outer_c WHERE EXISTS (SELECT 1 FROM c WHERE c.q = outer_c.p) ORDER BY x"),
    ),
    // Nesting depth of 3.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM u AS v WHERE EXISTS (SELECT 1 FROM u AS w WHERE w.b = x AND v.b = u.b))) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS (SELECT 1 FROM u AS v WHERE EXISTS (SELECT 1 FROM u AS w WHERE w.b = s.p AND v.b = u.b))) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT b AS y FROM u WHERE EXISTS (SELECT 1 FROM s AS s2 WHERE s2.q = y AND EXISTS (SELECT 1 FROM u AS w WHERE w.b = x AND w.b = y))) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT b AS y FROM u WHERE EXISTS (SELECT 1 FROM s AS s2 WHERE s2.q = u.b AND EXISTS (SELECT 1 FROM u AS w WHERE w.b = s.p AND w.b = u.b))) ORDER BY x"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE EXISTS (WITH c AS (SELECT b FROM u) SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM s WHERE s.q = x AND c.b = d.b))) ORDER BY x",
        Some("SELECT outer_s.p AS x FROM s AS outer_s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE EXISTS (WITH c AS (SELECT b FROM u) SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM s WHERE s.q = outer_s.p AND c.b = d.b))) ORDER BY x"),
    ),
    // Inner result list reads outer alias before inner alias enters scope; inner WHERE sees inner alias.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT x + 1 AS x FROM u WHERE x = 9) ORDER BY x",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT s.p + 1 AS x FROM u WHERE x = 9) ORDER BY x"),
    ),
    // Negative / shadowing cases: inner columns and inner/middle aliases still win over outer aliases.
    (
        "SELECT p AS q FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.p = q) ORDER BY q",
        None,
    ),
    (
        "SELECT p AS b FROM s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE d.b = b) ORDER BY b",
        None,
    ),
    (
        "SELECT p AS b FROM s WHERE EXISTS (WITH c AS (SELECT b FROM u) SELECT 1 FROM c WHERE b = 4) ORDER BY b",
        None,
    ),
    (
        "SELECT p AS k FROM s WHERE EXISTS (WITH c(k) AS (SELECT b FROM u) SELECT 1 FROM c WHERE k = 4) ORDER BY k",
        None,
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT b AS x FROM u WHERE EXISTS (SELECT 1 FROM u AS v WHERE v.b = x AND x = 4)) ORDER BY x",
        None,
    ),
    (
        "SELECT p AS b FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = 4 AND EXISTS (SELECT 1 FROM s AS s2 WHERE s2.q > b)) ORDER BY b",
        None,
    ),
    // Unknown and qualified names still fail with stock's error message.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM (SELECT b FROM u) AS d WHERE d.b = nope)",
        None,
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM s WHERE s.q = s.x)",
        None,
    ),
];

async fn open_pair(file_backed: bool) -> (Connection, rusqlite::Connection, tempfile::TempDir) {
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
    (f, r, dir)
}

#[test]
fn residual_outer_alias_shapes_match_stock_off() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let (f, r, _dir) = open_pair(file_backed).await;
            for (sql, _) in CASES {
                let stock = rq(&r, sql);
                for prepared in [false, true] {
                    let actual = fq(&f, sql, prepared).await;
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}:\n  \
                             fsqlite={actual:?}\n  stock  ={stock:?}"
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

#[test]
fn residual_outer_alias_shapes_under_strict_on() {
    asupersync::test_utils::run_test(|| async {
        let (f, r, _dir) = open_pair(true).await;
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        let mut diffs = Vec::new();
        let mut strict_compiled_count = 0usize;
        for (sql, qualified) in CASES {
            let stock = rq(&r, sql);
            for prepared in [false, true] {
                let alias_form = fq(&f, sql, prepared).await;
                if let Some(qualified_sql) = qualified {
                    let written_out = fq(&f, qualified_sql, prepared).await;
                    if alias_form != written_out {
                        diffs.push(format!(
                            "strict=ON prepared={prepared} {sql}:\n  \
                             alias  ={alias_form:?}\n  written={written_out:?}\n  stock  ={stock:?}"
                        ));
                    }
                    if written_out.is_ok() {
                        strict_compiled_count += 1;
                        if alias_form != stock {
                            diffs.push(format!(
                                "strict=ON compiled mismatch prepared={prepared} {sql}:\n  \
                                 fsqlite={alias_form:?}\n  stock  ={stock:?}"
                            ));
                        }
                    }
                } else {
                    let acceptable_strict_refusal = alias_form
                        .as_ref()
                        .err()
                        .is_some_and(|msg| msg.contains(STRICT_REFUSAL));
                    if alias_form != stock && !acceptable_strict_refusal {
                        diffs.push(format!(
                            "strict=ON negative prepared={prepared} {sql}:\n  \
                             fsqlite={alias_form:?}\n  stock  ={stock:?}"
                        ));
                    }
                }
            }
        }
        f.close().await.unwrap();
        assert!(
            diffs.is_empty(),
            "{} strict-ON divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
        // Ensure at least the indexed same-label shape actually compiles and
        // returns stock's rows under strict ON (not vacuously all refused).
        assert!(
            strict_compiled_count >= 2,
            "expected at least 2 compiled strict-ON runs (indexed same-label ad hoc + prepared), got {strict_compiled_count}"
        );
    });
}
