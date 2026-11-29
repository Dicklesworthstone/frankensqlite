//! bd-8gd1n: a subquery in WHERE, HAVING or ORDER BY sees the result aliases
//! of the SELECT that encloses it. Stock's lookupName walks the name contexts
//! outward and, in each, tries the FROM columns first and then (when the
//! clause allows it, NC_UEList) the result aliases, so in
//! `SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x)` the
//! inner `x` is the outer `p` (stock [[8]]); fsqlite failed with "no such
//! column: x".
//!
//! `subquery_sees_outer_result_alias_like_stock` compares each statement with
//! rusqlite's bundled SQLite 3.54.1 (rows, or the error message), in memory
//! and file-backed, ad hoc and prepared. Shapes: EXISTS, IN and a scalar
//! subquery in WHERE, the alias in the subquery's own result column, a
//! subquery in HAVING and in ORDER BY, two levels down, an aliased
//! expression, a collated comparison, either arm of a compound. Negative
//! cases: an inner column or an inner alias spelled like the alias wins
//! (inner scopes first), an outer FROM column spelled like the alias wins
//! over it (columns before aliases in one scope), a subquery in the result
//! list does not see the aliases (stock resolves the result list first), an
//! unknown or qualified name still fails with stock's text, and an
//! aggregate's alias is still a misuse.
//!
//! `strict_alias_form_runs_like_its_qualified_form`: under
//! `fsqlite.parity_cert_strict` ON (file-backed) fsqlite refuses a correlated
//! subquery whichever way it is spelled, so the alias form must give exactly
//! what the same statement with the outer column written out gives.
//!
//! Not covered (still "no such column"): a subquery whose own FROM has a
//! source labelled like the outer one, or a derived table or CTE.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE s(p, q); \
                     INSERT INTO s VALUES (8, 1), (2, 5); \
                     CREATE TABLE u(b); \
                     INSERT INTO u VALUES (8), (4);";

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

/// Each statement reading an outer alias from a subquery, with the same
/// statement spelling the outer column out (`None` for the negative cases).
const CASES: &[(&str, Option<&str>)] = &[
    // The bead's statement, and the alias in IN and scalar subqueries.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x)",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p)"),
    ),
    (
        "SELECT p AS x FROM s WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.b = x)",
        Some("SELECT p AS x FROM s WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.b = s.p)"),
    ),
    (
        "SELECT p AS x, q FROM s WHERE p IN (SELECT b FROM u WHERE b = x)",
        Some("SELECT p AS x, q FROM s WHERE p IN (SELECT b FROM u WHERE b = s.p)"),
    ),
    (
        "SELECT p AS x FROM s WHERE (SELECT count(*) FROM u WHERE u.b = x) > 0",
        Some("SELECT p AS x FROM s WHERE (SELECT count(*) FROM u WHERE u.b = s.p) > 0"),
    ),
    (
        "SELECT p + 0 AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x)",
        Some("SELECT p + 0 AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p + 0)"),
    ),
    (
        "SELECT q, p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x) ORDER BY q",
        Some("SELECT q, p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p) ORDER BY q"),
    ),
    // The alias in the subquery's own result column, and collated.
    (
        "SELECT p AS x FROM s WHERE (SELECT x FROM u LIMIT 1) = 8",
        Some("SELECT p AS x FROM s WHERE (SELECT s.p FROM u LIMIT 1) = 8"),
    ),
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x COLLATE nocase)",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p COLLATE nocase)"),
    ),
    // Two levels down.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS \
         (SELECT 1 FROM u AS v WHERE v.b = x AND v.b = u.b))",
        Some(
            "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE EXISTS \
             (SELECT 1 FROM u AS v WHERE v.b = s.p AND v.b = u.b))",
        ),
    ),
    // HAVING and ORDER BY.
    (
        "SELECT p AS x FROM s GROUP BY p HAVING EXISTS (SELECT 1 FROM u WHERE u.b = x)",
        Some("SELECT p AS x FROM s GROUP BY p HAVING EXISTS (SELECT 1 FROM u WHERE u.b = s.p)"),
    ),
    (
        "SELECT p AS x, q FROM s ORDER BY (SELECT count(*) FROM u WHERE u.b = x), q",
        Some("SELECT p AS x, q FROM s ORDER BY (SELECT count(*) FROM u WHERE u.b = s.p), q"),
    ),
    (
        "SELECT p AS x, q FROM s ORDER BY EXISTS (SELECT 1 FROM u WHERE u.b = x) DESC, q",
        Some("SELECT p AS x, q FROM s ORDER BY EXISTS (SELECT 1 FROM u WHERE u.b = s.p) DESC, q"),
    ),
    ("SELECT p AS x FROM s ORDER BY (SELECT x)", Some("SELECT p AS x FROM s ORDER BY (SELECT s.p)")),
    // Either arm of a compound.
    (
        "SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x) UNION ALL SELECT 9",
        Some("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p) UNION ALL SELECT 9"),
    ),
    (
        "SELECT 9 UNION ALL SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x)",
        Some("SELECT 9 UNION ALL SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.p)"),
    ),
    // Negative: an inner column or alias spelled like the alias wins.
    ("SELECT p AS b FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = b)", None),
    ("SELECT p AS x FROM s WHERE EXISTS (SELECT b AS x FROM u WHERE x = 8)", None),
    // Negative: an outer FROM column spelled like the alias wins (s.p).
    ("SELECT q AS p FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = p)", None),
    // Negative: a subquery in the result list does not see the aliases.
    ("SELECT p AS x, (SELECT count(*) FROM u WHERE u.b = x) FROM s", None),
    // Negative: unknown and qualified names still fail.
    ("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = zz)", None),
    ("SELECT p AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = s.x)", None),
    // Negative: an aggregate's alias is a misuse there.
    ("SELECT count(*) AS c FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = c)", None),
    ("SELECT max(p) AS x FROM s WHERE EXISTS (SELECT 1 FROM u WHERE u.b = x)", None),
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
fn subquery_sees_outer_result_alias_like_stock() {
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
                            "file={file_backed} prepared={prepared} {sql}: \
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

#[test]
fn strict_alias_form_runs_like_its_qualified_form() {
    asupersync::test_utils::run_test(|| async {
        let (f, _r, _dir) = open_pair(true).await;
        f.execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .unwrap();
        let mut diffs = Vec::new();
        for (sql, qualified) in CASES {
            let Some(qualified) = qualified else {
                continue;
            };
            for prepared in [false, true] {
                let alias_form = fq(&f, sql, prepared).await;
                let written_out = fq(&f, qualified, prepared).await;
                if alias_form != written_out {
                    diffs.push(format!(
                        "prepared={prepared} {sql}: fsqlite={alias_form:?}, \
                         written out={written_out:?}"
                    ));
                }
            }
        }
        f.close().await.unwrap();
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
