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
//! `subquery_reads_its_own_result_alias_like_stock` (bd-tismu) is the other
//! half of the rule: a name in a subquery's WHERE or ORDER BY that its table
//! does not have is the subquery's own result alias before it is anything of
//! the enclosing SELECT. The compiled one-table scans of EXISTS and scalar
//! subqueries read such a name as NULL (or as an outer column spelled alike),
//! so an UPDATE missed rows and a DELETE ... WHERE NOT EXISTS removed rows
//! stock keeps. SELECTs run ad hoc and prepared; each write runs in a
//! transaction, both ways, and the table it leaves is compared. The ordered
//! scalar subquery also takes its collation and NULLS placement from here.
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
    open_pair_with(SETUP, file_backed).await
}

async fn open_pair_with(
    setup: &str,
    file_backed: bool,
) -> (Connection, rusqlite::Connection, tempfile::TempDir) {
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
    f.execute_batch(setup).await.unwrap();
    r.execute_batch(setup).unwrap();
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

const OWN_ALIAS_SETUP: &str = "CREATE TABLE s(p, q); \
     INSERT INTO s VALUES (8, 1), (2, 5), (3, 7); \
     CREATE TABLE u(b, c, d, t TEXT COLLATE NOCASE); \
     INSERT INTO u VALUES (8, 5, 1, 'B'), (8, 1, 2, 'a'), (8, 9, 3, NULL), \
                          (4, 5, 4, 'x'), (2, 9, 5, 'c'), (2, 6, 6, 'D'); \
     CREATE TABLE k(id INTEGER PRIMARY KEY, b); \
     INSERT INTO k VALUES (8, 1), (2, 5); \
     CREATE TABLE i(b, c); \
     CREATE INDEX i_b ON i(b); \
     INSERT INTO i VALUES (8, 1), (2, 9); \
     CREATE TABLE j(b, c, d); \
     CREATE INDEX j_bc ON j(b, c); \
     INSERT INTO j VALUES (8, 1, 1), (2, 5, 9); \
     CREATE TABLE n(p INTEGER, q); \
     CREATE INDEX n_p ON n(p); \
     INSERT INTO n VALUES (8, 1), (2, 5), (8, 3);";

/// SELECTs whose subquery reads its own result alias.
const OWN_ALIAS_SELECTS: &[&str] = &[
    // The scan, and each seek the compiled EXISTS chooses from its WHERE: the
    // rowid, one index column, two index columns; with the alias as the
    // residual term and as the seek key.
    "SELECT p, EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1) FROM s",
    "SELECT p, EXISTS (SELECT b AS x FROM k WHERE k.id = s.p AND x = 1) FROM s",
    "SELECT p, EXISTS (SELECT c AS x FROM i WHERE i.b = s.p AND x = 1) FROM s",
    "SELECT p, EXISTS (SELECT d AS x FROM j WHERE j.b = s.p AND j.c = s.q AND x = 1) FROM s",
    "SELECT p, EXISTS (SELECT b AS x FROM u WHERE x = s.p) FROM s",
    "SELECT p, EXISTS (SELECT id AS x FROM k WHERE x = s.p) FROM s",
    "SELECT p, EXISTS (SELECT b AS x FROM i WHERE x = s.p) FROM s",
    "SELECT p, NOT EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1) FROM s",
    "SELECT p FROM s WHERE EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1)",
    "SELECT p FROM s WHERE NOT EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1)",
    // Uncorrelated: a prepared statement runs it at each execution.
    "SELECT p FROM s WHERE EXISTS (SELECT b AS x FROM u WHERE x = 8)",
    "SELECT p FROM s WHERE EXISTS (SELECT b AS x FROM u WHERE x = 77)",
    "SELECT p FROM s WHERE p = (SELECT b AS x FROM u WHERE x = 8)",
    "SELECT p FROM s WHERE p IN (SELECT b AS x FROM u WHERE x = 8)",
    // An aliased expression, and an alias of an outer column.
    "SELECT p, EXISTS (SELECT c + 1 AS x FROM u WHERE u.b = s.p AND x = 2) FROM s",
    "SELECT p, EXISTS (SELECT s.q AS x FROM u WHERE u.b = s.p AND x = 1) FROM s",
    // The alias read from a subquery nested in the WHERE.
    "SELECT p, EXISTS (SELECT b AS x FROM u WHERE u.b = s.p AND EXISTS \
     (SELECT 1 FROM k WHERE k.id = x)) FROM s",
    // The indexed COUNT(*) semijoin.
    "SELECT count(*) FROM n WHERE EXISTS (SELECT b AS x FROM k WHERE k.id = n.p AND x = 1)",
    // No FROM.
    "SELECT p FROM s WHERE EXISTS (SELECT 8 AS x WHERE x = 8)",
    "SELECT p FROM s WHERE EXISTS (SELECT 8 AS x WHERE x = 9)",
    "SELECT p FROM s WHERE EXISTS (SELECT s.p AS x WHERE x = 8)",
    "SELECT p, (SELECT s.p AS x WHERE x = 8) FROM s",
    // Scalar subqueries, plain and ordered.
    "SELECT p, (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1) FROM s",
    "SELECT p, (SELECT c AS x FROM u WHERE u.b = s.p ORDER BY x LIMIT 1) FROM s",
    "SELECT p, (SELECT t AS x FROM u WHERE u.b = s.p AND x IS NOT NULL ORDER BY x LIMIT 1) FROM s",
    // Negative: the table's own column spelled like the alias wins.
    "SELECT p, EXISTS (SELECT c AS b FROM u WHERE b = s.p) FROM s",
    // Negative: the alias wins over an outer column spelled like it, and a
    // qualified name reads that outer column.
    "SELECT p, EXISTS (SELECT c AS q FROM u WHERE u.b = s.p AND q = 9) FROM s",
    "SELECT p, EXISTS (SELECT c AS q FROM u WHERE u.b = s.p AND s.q = 1) FROM s",
    // Negative: an unknown name, an aggregate's alias, an alias in the
    // result list.
    "SELECT p, EXISTS (SELECT c AS x FROM u WHERE zz = 1) FROM s",
    "SELECT p, EXISTS (SELECT max(c) AS x FROM u WHERE u.b = s.p AND x = 1) FROM s",
    "SELECT p, EXISTS (SELECT c AS x, x AS y FROM u WHERE y = 1) FROM s",
];

/// Writes to `s` whose subquery reads its own result alias.
const OWN_ALIAS_WRITES: &[&str] = &[
    "UPDATE s SET q = 100 WHERE EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1)",
    "UPDATE s SET q = 100 WHERE EXISTS (SELECT b AS x FROM u WHERE x = 8)",
    "UPDATE s SET q = 100 WHERE (SELECT c AS x FROM u WHERE u.b = s.p AND x = 9) IS NOT NULL",
    "DELETE FROM s WHERE EXISTS (SELECT b AS x FROM u WHERE x = s.p)",
    "DELETE FROM s WHERE NOT EXISTS (SELECT c AS x FROM u WHERE u.b = s.p AND x = 1)",
    "UPDATE s SET q = (SELECT c AS x FROM u WHERE u.b = s.p AND x = 9)",
    "UPDATE s SET q = (SELECT c AS q FROM u WHERE u.b = s.p AND q = 9)",
    // Ordered by the alias, the ordinal, and an expression over the alias; a
    // bare term is the alias before the column, inside an expression after it.
    "UPDATE s SET q = (SELECT c AS x FROM u WHERE u.b = s.p ORDER BY x LIMIT 1)",
    "UPDATE s SET q = (SELECT c AS x FROM u WHERE u.b = s.p ORDER BY x DESC LIMIT 1)",
    "UPDATE s SET q = (SELECT c AS x FROM u WHERE u.b = s.p ORDER BY -x LIMIT 1)",
    "UPDATE s SET q = (SELECT c FROM u WHERE u.b = s.p ORDER BY 1 LIMIT 1)",
    "UPDATE s SET q = (SELECT c AS d FROM u WHERE u.b = s.p ORDER BY d LIMIT 1)",
    "UPDATE s SET q = (SELECT c AS d FROM u WHERE u.b = s.p ORDER BY +d DESC LIMIT 1)",
    "UPDATE s SET q = (SELECT c AS x FROM u WHERE u.b = s.p AND x < 9 \
     ORDER BY x DESC LIMIT 1 OFFSET 1)",
    // The key's collation and NULL placement.
    "UPDATE s SET q = (SELECT t AS x FROM u WHERE u.b = s.p AND x IS NOT NULL ORDER BY x LIMIT 1)",
    "UPDATE s SET q = (SELECT t FROM u WHERE u.b = s.p AND t IS NOT NULL ORDER BY t LIMIT 1)",
    "UPDATE s SET q = (SELECT t FROM u WHERE u.b = s.p AND t IS NOT NULL \
     ORDER BY t COLLATE binary LIMIT 1)",
    "UPDATE s SET q = (SELECT t AS x FROM u WHERE u.b = s.p ORDER BY x NULLS LAST LIMIT 1)",
    "UPDATE s SET q = (SELECT d FROM u WHERE u.b = s.p ORDER BY t DESC NULLS FIRST LIMIT 1)",
];

/// The table `s` after `sql`, run in a transaction that is rolled back.
async fn fq_write(conn: &Connection, sql: &str, prepared: bool) -> Rows {
    conn.execute("BEGIN").await.unwrap();
    let ran = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.execute().await,
            Err(error) => Err(error),
        }
    } else {
        conn.execute(sql).await
    };
    let left = match ran {
        Ok(_) => fq(conn, "SELECT p, q FROM s ORDER BY rowid", false).await,
        Err(error) => Err(error.to_string()),
    };
    conn.execute("ROLLBACK").await.unwrap();
    left
}

fn rq_write(conn: &rusqlite::Connection, sql: &str) -> Rows {
    conn.execute_batch("BEGIN").unwrap();
    let left = match conn.execute(sql, []) {
        Ok(_) => rq(conn, "SELECT p, q FROM s ORDER BY rowid"),
        Err(error) => Err(stock_err(error)),
    };
    conn.execute_batch("ROLLBACK").unwrap();
    left
}

#[test]
fn subquery_reads_its_own_result_alias_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let (f, r, _dir) = open_pair_with(OWN_ALIAS_SETUP, file_backed).await;
            for prepared in [false, true] {
                for sql in OWN_ALIAS_SELECTS {
                    let (actual, stock) = (fq(&f, sql, prepared).await, rq(&r, sql));
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={stock:?}"
                        ));
                    }
                }
                for sql in OWN_ALIAS_WRITES {
                    let (actual, stock) = (fq_write(&f, sql, prepared).await, rq_write(&r, sql));
                    if actual != stock {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite leaves {actual:?}, stock leaves {stock:?}"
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
