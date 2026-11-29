//! bd-cogtm: stock resolves a SELECT's names clause by clause in a fixed
//! order (resolveSelectStep): LIMIT and OFFSET (in an empty name context),
//! the result columns, HAVING (refused first when the query is not an
//! aggregate), WHERE, ORDER BY, then GROUP BY, and reports the first name it
//! cannot resolve. fsqlite checked a simple SELECT's ORDER BY while
//! preparing, before any name of its WHERE, result columns or LIMIT, so
//! `SELECT 1 WHERE mb ORDER BY mo` failed with "no such column: mo" (stock:
//! mb), and so did an ORDER BY ordinal out of range or an aggregate there; a
//! result column's name came before LIMIT's (`SELECT mr LIMIT ml`, stock: ml);
//! and a non-aggregate HAVING's name came before stock's "HAVING clause on a
//! non-aggregate query".
//!
//! `select_names_fail_in_stock_order` compares each statement's error (or
//! rows) with rusqlite's bundled SQLite 3.54.1, in memory and file-backed, ad
//! hoc and prepared, and with a LIMIT 0 (the static short circuit) where the
//! statement has no LIMIT of its own. Negative cases: a single unknown name
//! in one clause, a WHERE that a result alias or a double-quoted string
//! satisfies (the ORDER BY name is still the one reported), and statements
//! whose names all resolve.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

const SETUP: &str = "CREATE TABLE z(a); INSERT INTO z VALUES (1);";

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

const CASES: &[&str] = &[
    // Without FROM: every pair of clauses (the bead's statement first).
    "SELECT count(*) WHERE mb HAVING mh",
    "SELECT count(*) GROUP BY mg HAVING mh",
    "SELECT count(*) HAVING mh ORDER BY mo",
    "SELECT count(*) WHERE mb GROUP BY mg",
    "SELECT count(*) WHERE mb ORDER BY mo",
    "SELECT count(*) GROUP BY mg ORDER BY mo",
    "SELECT 1 WHERE mb ORDER BY mo",
    "SELECT max(1) WHERE mb ORDER BY mo",
    "SELECT mr ORDER BY mo",
    // All four, and LIMIT and the result columns ahead of them.
    "SELECT count(*) WHERE mb GROUP BY mg HAVING mh ORDER BY mo",
    "SELECT count(*) WHERE mb HAVING mh LIMIT ml",
    "SELECT mr, count(*) WHERE mb HAVING mh",
    "SELECT mr LIMIT ml",
    "SELECT mr LIMIT 1 OFFSET mo",
    "SELECT mr, count(*) HAVING mh LIMIT 1 OFFSET mo",
    "SELECT 1 WHERE mb LIMIT ml",
    "SELECT 1 ORDER BY mo LIMIT ml",
    // A non-aggregate HAVING is refused before its names are resolved.
    "SELECT 1 HAVING mh ORDER BY mo",
    "SELECT 1 WHERE mb HAVING mh",
    // An aggregate alias misused in WHERE against an unknown HAVING name, and
    // the misuse alone.
    "SELECT count(*) AS c WHERE c HAVING mh",
    "SELECT count(*) AS c WHERE c HAVING 1",
    "SELECT count(*) AS c WHERE mb HAVING c > 0",
    // With FROM.
    "SELECT 1 FROM z WHERE mb ORDER BY mo",
    "SELECT a FROM z WHERE z.mb ORDER BY mo",
    "SELECT a FROM z WHERE y.a ORDER BY mo",
    "SELECT sum(a) FROM z WHERE mb ORDER BY mo",
    "SELECT DISTINCT a FROM z WHERE mb ORDER BY mo",
    "SELECT mr FROM z ORDER BY mo",
    "SELECT mr FROM z LIMIT ml",
    "SELECT 1 FROM z WHERE mb LIMIT ml",
    "SELECT 1 FROM z LIMIT rowid",
    "SELECT 1 FROM z HAVING mh",
    "SELECT a FROM z HAVING mh ORDER BY mo",
    // An ORDER BY ordinal out of range or an aggregate in a non-aggregate
    // query is an ORDER BY error too: WHERE's name comes first.
    "SELECT 1 FROM z WHERE mb ORDER BY 2",
    "SELECT 1 FROM z WHERE mb ORDER BY max(1)",
    "SELECT 1 WHERE mb ORDER BY 2",
    // Negative: one unknown name in one clause.
    "SELECT count(*) WHERE mb",
    "SELECT count(*) HAVING mh",
    "SELECT count(*) GROUP BY mg",
    "SELECT count(*) ORDER BY mo",
    "SELECT a FROM z WHERE a > 0 ORDER BY mo",
    "SELECT a FROM z WHERE mb ORDER BY a",
    "SELECT a FROM z ORDER BY 2",
    // Negative: WHERE resolves (a result alias, a double-quoted string), so
    // the ORDER BY name is the one reported.
    "SELECT a AS v FROM z WHERE v > 0 ORDER BY mo",
    "SELECT 1 AS v WHERE v ORDER BY mo",
    "SELECT a FROM z WHERE \"mb\" ORDER BY mo",
    // Negative: every name resolves, and LIMIT's non-column tokens.
    "SELECT count(*) WHERE 1 HAVING count(*) > 0",
    "SELECT count(*) AS c HAVING c > 0 ORDER BY c",
    "SELECT 5 AS v WHERE v > 1 GROUP BY v HAVING v < 9",
    "SELECT a FROM z WHERE a ORDER BY 1",
    "SELECT a FROM z LIMIT true",
    "SELECT 1 FROM z LIMIT \"x\"",
    "SELECT 1 LIMIT true",
];

#[test]
fn select_names_fail_in_stock_order() {
    asupersync::test_utils::run_test(|| async {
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
            for base in CASES {
                for sql in std::iter::once((*base).to_owned()).chain(limit_zero(base)) {
                    let stock = rq(&r, &sql);
                    for prepared in [false, true] {
                        let actual = fq(&f, &sql, prepared).await;
                        if actual != stock {
                            diffs.push(format!(
                                "file={file_backed} prepared={prepared} {sql}: \
                                 fsqlite={actual:?}, stock={stock:?}"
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

/// The statement with `LIMIT 0` (stock still resolves every name), unless it
/// has a LIMIT of its own.
fn limit_zero(sql: &str) -> Option<String> {
    (!sql.contains(" LIMIT ")).then(|| format!("{sql} LIMIT 0"))
}
