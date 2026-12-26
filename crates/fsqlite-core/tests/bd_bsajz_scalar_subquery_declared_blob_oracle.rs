//! bd-bsajz keepers: a scalar subquery whose first result column is a typeless
//! column carries a declared BLOB affinity, against a live stock-SQLite oracle
//! (bundled rusqlite).
//!
//! SQLite gives a typeless column `SQLITE_AFF_BLOB`, which is above
//! `SQLITE_AFF_NONE`, and a scalar subquery takes the affinity of its first
//! result column (from the rightmost compound arm). When both comparison
//! operands carry an affinity and neither is numeric, the comparison converts
//! nothing. So on a TEXT column `a = '1'`, `a = (SELECT d FROM t WHERE k = 1)`
//! with `d` = 1 is false, where fsqlite converted the integer to text and
//! matched. The opposite direction failed too: a correlated subquery whose
//! result has no affinity (`(SELECT 1 FROM u ...)`, `(SELECT +v FROM u ...)`)
//! was marked declared BLOB and so stopped the TEXT conversion stock applies.
//!
//! Negative controls, which a change that never converted, or that treated
//! every subquery as declared, would fail: `(SELECT +d ...)`, `(SELECT 1)`,
//! `(SELECT d || '' ...)`, `(SELECT max(d) ...)` and a compound whose rightmost
//! arm is a literal have no affinity and let TEXT apply; INTEGER and CAST
//! results keep their own affinity; `IN (SELECT d ...)` keeps its rule.
//!
//! bd-h4bns: each bound of `x BETWEEN lo AND hi` is such a comparison too. The
//! evaluators of joins and grouped statements took the bare value of a subquery
//! there, so a TEXT column between two numbers of a table matched nothing. Its
//! control is the same condition as two comparisons, which were right.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Rows = Vec<Vec<String>>;

/// `a` is TEXT, `d` typeless, `b` BLOB, `n` and `k` INTEGER.
const SCHEMAS: &[(&str, &[&str])] = &[
    (
        "rowid",
        &["CREATE TABLE t(a TEXT, d, b BLOB, n INTEGER, k INTEGER)"],
    ),
    (
        "index",
        &[
            "CREATE TABLE t(a TEXT, d, b BLOB, n INTEGER, k INTEGER)",
            "CREATE INDEX ta ON t(a)",
        ],
    ),
    (
        "without_rowid",
        &["CREATE TABLE t(a TEXT PRIMARY KEY, d, b BLOB, n INTEGER, k INTEGER) WITHOUT ROWID"],
    ),
];

/// Row k = 1 holds integer 1 in `d` and `b`; row k = 2 holds text '2'.
const SEED: &[&str] = &[
    "INSERT INTO t VALUES ('1', 1, 1, 1, 1), ('2', '2', '2', 2, 2)",
    "CREATE TABLE u(k INTEGER, v, w TEXT)",
    "INSERT INTO u VALUES (1, 1, '1'), (2, '2', '2')",
];

/// Uncorrelated subqueries in a scan, a range, a CASE, a join and a fromless
/// statement. The last four are controls.
const SCAN_QUERIES: &[&str] = &[
    "SELECT a FROM t WHERE a = (SELECT d FROM t WHERE k = 1) ORDER BY a",
    "SELECT a FROM t WHERE a = (SELECT d FROM t WHERE k = 2) ORDER BY a",
    "SELECT a, a = (SELECT d FROM t WHERE k = 1), a = (SELECT b FROM t WHERE k = 1), \
     (SELECT d FROM t WHERE k = 1) = a FROM t ORDER BY a",
    "SELECT a, CASE a WHEN (SELECT d FROM t WHERE k = 1) THEN 'y' ELSE 'n' END \
     FROM t ORDER BY a",
    "SELECT count(*) FROM t WHERE a > (SELECT d FROM t WHERE k = 1)",
    "SELECT t.a, t.a = (SELECT d FROM t AS t2 WHERE t2.k = 1) \
     FROM t JOIN u ON u.k = t.k ORDER BY t.a",
    "SELECT (SELECT d FROM t WHERE k = 1) = '1', '1' = (SELECT d FROM t WHERE k = 1), \
     (SELECT a FROM t WHERE k = 1) = (SELECT d FROM t WHERE k = 1)",
    "SELECT CASE (SELECT a FROM t WHERE k = 1) WHEN (SELECT d FROM t WHERE k = 1) \
     THEN 'y' ELSE 'n' END",
    "SELECT a, a = (SELECT n FROM t WHERE k = 1), a = (SELECT +d FROM t WHERE k = 1), \
     a = (SELECT 1), a = (SELECT d || '' FROM t WHERE k = 1), \
     a = (SELECT CAST(d AS TEXT) FROM t WHERE k = 1) FROM t ORDER BY a",
    "SELECT a, a = (SELECT max(d) FROM t WHERE k = 1) FROM t ORDER BY a",
    "SELECT a, n = (SELECT d FROM t WHERE k = 2), a = (SELECT b FROM t WHERE k = 2) \
     FROM t ORDER BY a",
    "SELECT a FROM t WHERE a IN (SELECT d FROM t WHERE k = 1) ORDER BY a",
];

/// Correlated subqueries and grouped statements. The last two are controls.
const CORRELATED_QUERIES: &[&str] = &[
    "SELECT a, a = (SELECT 1 FROM u WHERE u.k = t.n), a = (SELECT +v FROM u WHERE u.k = t.n), \
     a = (SELECT v FROM u WHERE u.k = t.n) FROM t ORDER BY a",
    "SELECT a, a = (SELECT d FROM t WHERE k = 1) FROM t GROUP BY a ORDER BY a",
    "SELECT a, sum(a = (SELECT d FROM t WHERE k = 1)) FROM t GROUP BY a ORDER BY a",
    "SELECT a FROM t WHERE a = (SELECT v FROM u WHERE u.k = t.n) ORDER BY a",
    "SELECT a, (SELECT count(*) FROM u WHERE u.w = (SELECT d FROM t AS t3 WHERE t3.k = u.k)) \
     FROM t ORDER BY a",
];

/// The donor is a CTE column, a compound arm or a derived table. The last is
/// a control: the rightmost arm is a literal.
const DERIVED_QUERIES: &[&str] = &[
    "WITH s(x) AS (SELECT d FROM t WHERE k = 1) \
     SELECT a FROM t WHERE a = (SELECT x FROM s) ORDER BY a",
    "WITH s(x) AS (SELECT d FROM t WHERE k = 1) \
     SELECT a, a = (SELECT x FROM s), a = (SELECT +x FROM s) FROM t ORDER BY a",
    "SELECT a, a = (SELECT 5 WHERE 0 UNION ALL SELECT d FROM t WHERE k = 1) \
     FROM t ORDER BY a",
    "SELECT a, a = (SELECT * FROM (SELECT d FROM t WHERE k = 1)) FROM t ORDER BY a",
    "SELECT a, a = (SELECT d FROM t WHERE k = 1 UNION ALL SELECT 5 WHERE 0) \
     FROM t ORDER BY a",
];

/// Statements, each run on a fresh database and followed by [`DML_READ`].
const DML_STATEMENTS: &[&str] = &[
    "UPDATE t SET n = (a = (SELECT d FROM t AS s WHERE s.k = 1)) \
     + 10 * (a = (SELECT +d FROM t AS s WHERE s.k = 1))",
    "DELETE FROM t WHERE a = (SELECT d FROM t AS s WHERE s.k = 1)",
];

const DML_READ: &str = "SELECT a, n FROM t ORDER BY a";

/// A row of `w` for each of `p`, whose columns hold numbers and texts.
const BETWEEN_SETUP: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, s TEXT, c TEXT COLLATE NOCASE, i INTEGER, \
     r REAL, b BLOB, d, hits INTEGER DEFAULT 0)",
    "INSERT INTO p(id, s, c, i, r, b, d) VALUES (1, '10', 'a', 10, 10.0, 10, '10'), \
     (2, '3', 'B', 3, 3.5, '3', 3), (3, '25', '25', 25, 25.0, x'3235', '25'), \
     (4, 'abc', 'C', 'abc', 4.0, 'abc', 4), (5, NULL, NULL, NULL, NULL, NULL, NULL)",
    "CREATE TABLE w(id INTEGER PRIMARY KEY, g INTEGER, t TEXT, f REAL, z)",
    "INSERT INTO w VALUES (1, 5, '5', 5.5, 5), (2, 20, '20', 20.0, '20'), \
     (3, 25, '25', 25.0, 25), (4, 3, '3', 3.0, '3'), (5, 12, 'b', 12.5, NULL)",
];

const BETWEEN_COLUMNS: &[&str] = &["p.s", "p.c", "p.i", "p.r", "p.b", "p.d"];

/// An operand from each kind of column, a NULL, no row, results without an
/// affinity and with a cast, a collated one and a correlated one.
const BETWEEN_VALUES: &[&str] = &[
    "(SELECT g FROM w WHERE id = 2)",
    "(SELECT t FROM w WHERE id = 2)",
    "(SELECT f FROM w WHERE id = 2)",
    "(SELECT z FROM w WHERE id = 2)",
    "(SELECT z FROM w WHERE id = 3)",
    "(SELECT z FROM w WHERE id = 5)",
    "(SELECT g FROM w WHERE id = 99)",
    "(SELECT max(g) FROM w)",
    "(SELECT CAST(t AS INTEGER) FROM w WHERE id = 3)",
    "(SELECT t FROM w WHERE id = 5) COLLATE NOCASE",
    "(SELECT y.g FROM w AS y WHERE y.id = p.id)",
];

/// Conditions on a column `{C}` and a subquery `{V}`, each with the same as two
/// comparisons.
const BETWEEN_CONDITIONS: &[[&str; 2]] = &[
    ["{C} BETWEEN 2 AND {V}", "{C} >= 2 AND {C} <= {V}"],
    ["{C} NOT BETWEEN {V} AND 30", "{C} < {V} OR {C} > 30"],
    [
        "{C} BETWEEN (SELECT g FROM w WHERE id = 4) AND {V}",
        "{C} >= (SELECT g FROM w WHERE id = 4) AND {C} <= {V}",
    ],
    ["{V} BETWEEN 3 AND {C}", "{V} >= 3 AND {V} <= {C}"],
];

/// The places of a condition `{T}`: a scan, a join, an outer join, a group, a
/// CASE and a result column.
const BETWEEN_READS: &[&str] = &[
    "SELECT p.id FROM p WHERE ({T}) AND p.hits = 0 ORDER BY 1",
    "SELECT p.id FROM p JOIN w ON w.id = p.id WHERE ({T}) AND p.hits = 0 ORDER BY 1",
    "SELECT p.id, w.id FROM p LEFT JOIN w ON w.id = p.id AND ({T}) ORDER BY 1",
    "SELECT p.id FROM p JOIN w ON w.id = p.id GROUP BY p.id HAVING {T} ORDER BY 1",
    "SELECT p.id FROM p JOIN w ON w.id = p.id GROUP BY p.id \
     HAVING ({T}) AND count(*) > 0 ORDER BY 1",
    "SELECT p.id, CASE WHEN {T} THEN 'y' ELSE 'n' END FROM p JOIN w ON w.id = p.id ORDER BY 1",
    "SELECT p.id, ({T}) FROM p JOIN w ON w.id = p.id WHERE p.hits = 0 ORDER BY 1",
];

/// Statements, each in a transaction of its own that [`BETWEEN_WRITTEN`] ends.
const BETWEEN_WRITES: &[&str] = &[
    "UPDATE p SET hits = 1 WHERE ({T}) AND hits = 0",
    "DELETE FROM p WHERE ({T}) AND hits = 0",
];

const BETWEEN_WRITTEN: &str = "SELECT id, hits FROM p ORDER BY id";

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(s) => format!("text:{s}"),
        SqliteValue::Blob(b) => format!("blob:{b:?}"),
    }
}

fn tag_r(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => format!("int:{n}"),
        rusqlite::types::Value::Real(f) => format!("real:{f}"),
        rusqlite::types::Value::Text(s) => format!("text:{s}"),
        rusqlite::types::Value::Blob(b) => format!("blob:{b:?}"),
    }
}

fn setup(schema: &[&'static str]) -> Vec<&'static str> {
    schema.iter().chain(SEED).copied().collect()
}

fn stock_open(statements: &[&str]) -> rusqlite::Connection {
    let db = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in statements {
        db.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    }
    db
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Rows {
    let mut statement = db
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"))
        .collect::<rusqlite::Result<Rows>>()
        .unwrap_or_else(|e| panic!("stock rows `{sql}`: {e}"))
}

async fn frank_open(path: String, statements: &[&str], label: &str) -> Connection {
    let conn = Connection::open(path)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}"));
    for sql in statements {
        conn.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"));
    }
    conn
}

async fn frank_rows(conn: &Connection, sql: &str, label: &str) -> Rows {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

async fn frank_close(conn: Connection, label: &str) {
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
}

fn lane_path(dir: &tempfile::TempDir, lane: &str, case: usize) -> String {
    if lane == "memory" {
        ":memory:".to_owned()
    } else {
        dir.path()
            .join(format!("c{case}.db"))
            .to_string_lossy()
            .into_owned()
    }
}

/// Run every query on one database per schema and lane, against stock.
fn assert_queries_match_stock(queries: &[&str]) {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (schema, schema_sql) in SCHEMAS {
            let statements = setup(schema_sql);
            let stock = stock_open(&statements);
            for lane in ["memory", "file"] {
                case += 1;
                let label = format!("{lane}/{schema}");
                let conn = frank_open(lane_path(&dir, lane, case), &statements, &label).await;
                for query in queries {
                    let actual = frank_rows(&conn, query, &label).await;
                    assert_eq!(actual, stock_rows(&stock, query), "[{label}] {query}");
                }
                frank_close(conn, &label).await;
            }
        }
    });
}

#[test]
fn uncorrelated_typeless_subquery_operands_match_stock() {
    // Stock premises: the typeless donor converts nothing, and the controls
    // let TEXT apply.
    let stock = stock_open(&setup(SCHEMAS[0].1));
    assert!(
        stock_rows(&stock, SCAN_QUERIES[0]).is_empty(),
        "stock premise: '1' = (SELECT d) with d = 1 is false"
    );
    assert_eq!(
        stock_rows(&stock, SCAN_QUERIES[8])[0],
        ["text:1", "int:1", "int:1", "int:1", "int:1", "int:1"],
        "stock premise: the controls convert"
    );
    assert_queries_match_stock(SCAN_QUERIES);
}

#[test]
fn correlated_and_grouped_subquery_operands_match_stock() {
    // Stock premise: an affinity-less correlated result lets TEXT apply, a
    // typeless one does not.
    let stock = stock_open(&setup(SCHEMAS[0].1));
    assert_eq!(
        stock_rows(&stock, CORRELATED_QUERIES[0])[0],
        ["text:1", "int:1", "int:1", "int:0"],
        "stock premise: (SELECT 1 ...) and (SELECT +v ...) convert, (SELECT v ...) does not"
    );
    assert_queries_match_stock(CORRELATED_QUERIES);
}

#[test]
fn derived_subquery_donors_match_stock() {
    assert_queries_match_stock(DERIVED_QUERIES);
}

/// bd-h4bns: every condition of the grid in every place, in memory and in a
/// file. All answers are compared before any of them fails the test.
#[test]
fn a_subquery_operand_of_between_keeps_its_type() {
    let mut statements = Vec::new();
    for column in BETWEEN_COLUMNS {
        for value in BETWEEN_VALUES {
            for condition in BETWEEN_CONDITIONS.iter().flatten() {
                let condition = condition.replace("{C}", column).replace("{V}", value);
                let reads = BETWEEN_READS.iter().map(|sql| (sql, false));
                let writes = BETWEEN_WRITES.iter().map(|sql| (sql, true));
                for (sql, writes) in reads.chain(writes) {
                    statements.push((sql.replace("{T}", &condition), writes));
                }
            }
        }
    }

    let stock = stock_open(BETWEEN_SETUP);
    let expected: Vec<Rows> = statements
        .iter()
        .map(|(sql, writes)| {
            if !writes {
                return stock_rows(&stock, sql);
            }
            stock
                .execute_batch(&format!("BEGIN; {sql}"))
                .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
            let rows = stock_rows(&stock, BETWEEN_WRITTEN);
            stock.execute_batch("ROLLBACK").expect("stock ROLLBACK");
            rows
        })
        .collect();
    // Stock premise: a TEXT column is a number beside a number of a table, and
    // a text beside a text of one.
    let join = "SELECT p.id FROM p JOIN w ON w.id = p.id WHERE p.s BETWEEN 2 AND";
    for (value, rows) in [(BETWEEN_VALUES[0], 1), (BETWEEN_VALUES[1], 0)] {
        let sql = format!("{join} {value}");
        assert_eq!(stock_rows(&stock, &sql).len(), rows, "stock premise: {sql}");
    }

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut different = Vec::new();
        for (case, lane) in ["memory", "file"].into_iter().enumerate() {
            let conn = frank_open(lane_path(&dir, lane, case), BETWEEN_SETUP, lane).await;
            for ((sql, writes), expected) in statements.iter().zip(&expected) {
                if *writes {
                    for step in ["BEGIN", sql.as_str()] {
                        conn.execute(step)
                            .await
                            .unwrap_or_else(|e| panic!("[{lane}] fsqlite `{step}`: {e}"));
                    }
                }
                let read = if *writes { BETWEEN_WRITTEN } else { sql };
                let actual = frank_rows(&conn, read, lane).await;
                if *writes {
                    conn.execute("ROLLBACK").await.expect("fsqlite ROLLBACK");
                }
                if actual != *expected {
                    different.push(format!("[{lane}] {sql}: {actual:?}, stock {expected:?}"));
                }
            }
            frank_close(conn, lane).await;
        }
        assert!(
            different.is_empty(),
            "{} of {} answers differ from stock's:\n{}",
            different.len(),
            2 * statements.len(),
            different[..different.len().min(20)].join("\n")
        );
    });
}

#[test]
fn dml_with_typeless_subquery_operands_matches_stock() {
    // Stock premise: the DELETE keeps row '1'.
    let stock = stock_open(&setup(SCHEMAS[0].1));
    stock
        .execute_batch(DML_STATEMENTS[1])
        .expect("stock premise DELETE");
    assert_eq!(
        stock_rows(&stock, DML_READ).len(),
        2,
        "stock premise: nothing deleted"
    );

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (schema, schema_sql) in SCHEMAS {
            let statements = setup(schema_sql);
            for statement in DML_STATEMENTS {
                let stock = stock_open(&statements);
                stock
                    .execute_batch(statement)
                    .unwrap_or_else(|e| panic!("stock `{statement}`: {e}"));
                let expected = stock_rows(&stock, DML_READ);
                for lane in ["memory", "file"] {
                    case += 1;
                    let label = format!("{lane}/{schema}");
                    let conn = frank_open(lane_path(&dir, lane, case), &statements, &label).await;
                    conn.execute(statement)
                        .await
                        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{statement}`: {e}"));
                    let actual = frank_rows(&conn, DML_READ, &label).await;
                    frank_close(conn, &label).await;
                    assert_eq!(actual, expected, "[{label}] {statement}");
                }
            }
        }
    });
}
