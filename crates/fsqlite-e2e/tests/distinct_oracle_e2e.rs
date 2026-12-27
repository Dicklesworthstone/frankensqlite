//! bd-d6vup — Oracle-parity e2e: SELECT DISTINCT vs rusqlite.
//!
//! DISTINCT dedups whole result rows using the same equality SQLite uses for
//! GROUP BY: all NULLs are considered equal (so they collapse to one row),
//! numeric values that compare equal across storage classes collapse (1 and 1.0
//! are the same group), text is distinct from a numeric of the same spelling,
//! and a column's declared collation governs text dedup (a NOCASE column treats
//! 'A' and 'a' as one). `SELECT DISTINCT a` and `SELECT a ... GROUP BY a` must
//! agree. These check all of that against rusqlite; the mixed-storage-class and
//! NOCASE cases are isolated so a divergence is clean.
#![recursion_limit = "512"]

use fsqlite::{Connection, Row};
use fsqlite_types::SqliteValue;

fn render_frank(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

fn render_rows(rows: &[Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect()
}

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(render_rows(&rows))
}

fn sqlite_rows(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
    let n = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let v: rusqlite::types::Value = row.get_unwrap(i);
            out.push(match v {
                rusqlite::types::Value::Null => "NULL".to_owned(),
                rusqlite::types::Value::Integer(x) => x.to_string(),
                rusqlite::types::Value::Real(f) => format!("{f}"),
                rusqlite::types::Value::Text(s) => format!("'{s}'"),
                rusqlite::types::Value::Blob(b) => format!(
                    "X'{}'",
                    b.iter().map(|x| format!("{x:02X}")).collect::<String>()
                ),
            });
        }
        Ok(out)
    })
    .map_err(|e| e.to_string())?
    .collect::<Result<Vec<_>, _>>()
    .map_err(|e| e.to_string())
}

async fn check(f: &Connection, r: &rusqlite::Connection, queries: &[&str], label: &str) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(f, q).await, sqlite_rows(r, q)) {
            (Ok(a), Ok(b)) if a == b => {}
            (Ok(a), Ok(b)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {a:?}\n  csql:  {b:?}"))
            }
            (Err(e), Ok(b)) => mismatches.push(format!(
                "FRANK_ERR: {q}\n  frank: ERROR({e})\n  csql:  {b:?}"
            )),
            (Ok(a), Err(e)) => {
                mismatches.push(format!("CSQL_ERR: {q}\n  frank: {a:?}\n  csql: ERROR({e})"))
            }
            (Err(_), Err(_)) => {}
        }
    }
    assert!(
        mismatches.is_empty(),
        "{label}: {} mismatch(es)\n{}",
        mismatches.len(),
        mismatches.join("\n")
    );
}

async fn setup(stmts: &[&str]) -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in stmts {
        f.execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        r.execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (f, r)
}

#[test]
fn distinct_basic_and_null_collapse() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
            "INSERT INTO t VALUES (1,1),(2,1),(3,2),(4,2),(5,NULL),(6,NULL),(7,3)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                // All NULLs collapse to a single distinct row; ORDER BY puts it first.
                "SELECT DISTINCT v FROM t ORDER BY v",
                // The distinct set has 4 rows (incl. NULL)...
                "SELECT count(*) FROM (SELECT DISTINCT v FROM t)",
                // ...but count(DISTINCT v) excludes NULL -> 3.
                "SELECT count(DISTINCT v) FROM t",
            ],
            "distinct_basic_and_null_collapse",
        )
        .await;
    });
}

#[test]
fn distinct_multi_column_combinations() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE t (a INTEGER, b TEXT)",
            "INSERT INTO t VALUES (1,'x'),(1,'x'),(1,'y'),(2,'x'),(2,NULL),(2,NULL)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                // Distinct (a,b) pairs; the (2,NULL) duplicate collapses.
                "SELECT DISTINCT a, b FROM t ORDER BY a, b",
                "SELECT count(*) FROM (SELECT DISTINCT a, b FROM t)", // 4
            ],
            "distinct_multi_column_combinations",
        )
        .await;
    });
}

/// 240 rows, most of them equal to others in every output but `id`, with an
/// index on each column that a filter of one key reads.
const LIMITED_SCHEMA: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c TEXT, \
     e TEXT COLLATE NOCASE, r REAL, n INTEGER, x)",
    "INSERT INTO t WITH RECURSIVE i(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM i WHERE i < 240) \
     SELECT i, i / 6, i % 2, CASE WHEN i % 10 THEN 'k' ELSE 'm' END, \
     CASE WHEN i % 2 THEN 'x' ELSE 'X' END, i / 40, CASE WHEN i % 5 THEN NULL ELSE i % 3 END, \
     CASE i % 4 WHEN 0 THEN 1 WHEN 1 THEN 1.0 ELSE 'x' END FROM i ORDER BY i",
    "CREATE INDEX t_c ON t (c)",
    "CREATE INDEX t_e ON t (e)",
    "CREATE INDEX t_r ON t (r)",
    "CREATE INDEX t_n ON t (n)",
    "CREATE INDEX t_x ON t (x)",
    "CREATE VIEW v AS SELECT * FROM t",
];

/// bd-lgjue: a LIMIT and an OFFSET count the rows that a DISTINCT leaves. The walk
/// of one key of an index counted every row it met, and the equal ones went only
/// afterwards: `SELECT DISTINCT a ... WHERE c = 'k' LIMIT 3` gave one row.
#[test]
fn distinct_counts_limit_and_offset_after_equal_rows_are_gone() {
    const OUTPUTS: &[&str] = &["a", "a, b", "a / 2", "e", "x", "id, a", "*"];
    const KEYS: &[(&str, &str)] = &[
        ("c", "'k'"),
        ("e", "'x'"),
        ("r", "2"),
        ("n", "1"),
        ("x", "1"),
        ("n", "7"),
    ];
    const ORDERS: &[&str] = &["", " ORDER BY id", " ORDER BY id DESC"];
    const ENDS: &[&str] = &[
        "",
        " LIMIT 3",
        " LIMIT 3 OFFSET 2",
        " LIMIT -1 OFFSET 2",
        " LIMIT 0",
        " LIMIT 100",
    ];
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("a folder for the database");
        let file = dir.path().join("distinct.db");
        let file = file.to_str().expect("a path in UTF-8");
        for path in [":memory:", file] {
            let f = Connection::open(path).await.unwrap();
            let r = rusqlite::Connection::open_in_memory().unwrap();
            for sql in LIMITED_SCHEMA {
                f.execute(sql).await.unwrap();
                r.execute_batch(sql).unwrap();
            }
            let mut wrong = Vec::new();
            let mut told_apart = 0;
            for (column, key) in KEYS {
                let value = key.parse().map_or_else(
                    |_| SqliteValue::Text(key.trim_matches('\'').into()),
                    SqliteValue::Integer,
                );
                for (outputs, order, end) in OUTPUTS.iter().flat_map(|outputs| {
                    ORDERS
                        .iter()
                        .flat_map(move |order| ENDS.iter().map(move |end| (*outputs, *order, *end)))
                }) {
                    // Without DISTINCT every row counts, equal or not.
                    for distinct in ["DISTINCT ", ""] {
                        let of_key = |key: &str| {
                            format!(
                                "SELECT {distinct}{outputs} FROM t WHERE {column} = {key}{order}{end}"
                            )
                        };
                        let sql = of_key(key);
                        let stock = sqlite_rows(&r, &sql).unwrap();
                        if !distinct.is_empty() {
                            // What counting first would give.
                            let counted_first = sqlite_rows(
                                &r,
                                &format!(
                                    "SELECT DISTINCT * FROM \
                                     (SELECT {outputs} FROM t WHERE {column} = {key}{order}{end})"
                                ),
                            )
                            .unwrap();
                            told_apart += usize::from(counted_first.len() != stock.len());
                        }
                        let subquery = of_key(&format!("(SELECT {key})"));
                        let bound = of_key("?1");
                        let values = std::slice::from_ref(&value);
                        let prepared = f.prepare(&bound).await.unwrap();
                        for (form, ours) in [
                            ("text", f.query(&sql).await),
                            ("subquery", f.query(&subquery).await),
                            ("bound", f.query_with_params(&bound, values).await),
                            ("prepared", prepared.query_with_params(values).await),
                        ] {
                            let ours = ours.map(|rows| render_rows(&rows));
                            if ours.as_ref().ok() != Some(&stock) {
                                wrong.push(format!(
                                    "{path} {form}: {sql}\n  ours:  {ours:?}\n  stock: {stock:?}"
                                ));
                            }
                        }
                    }
                }
            }
            assert!(
                wrong.is_empty(),
                "{} answers differ from stock's\n{}",
                wrong.len(),
                wrong[..wrong.len().min(8)].join("\n")
            );
            assert!(
                told_apart > 150,
                "only {told_apart} statements tell the two ways of counting apart"
            );

            // Wherever such a SELECT stands.
            let source = "SELECT DISTINCT a FROM t WHERE c = 'k'";
            for sql in [
                format!("CREATE TABLE made AS {source} LIMIT 4"),
                format!("INSERT INTO made {source} ORDER BY id DESC LIMIT 5 OFFSET 1"),
            ] {
                f.execute(&sql).await.unwrap();
                r.execute_batch(&sql).unwrap();
            }
            let nested = [
                "SELECT a FROM made ORDER BY rowid".to_owned(),
                format!("SELECT count(*) FROM ({source} LIMIT 4)"),
                format!("WITH q AS ({source} LIMIT 4) SELECT count(*), sum(a) FROM q"),
                format!("SELECT * FROM ({source} LIMIT 4) UNION ALL SELECT 99"),
                format!("SELECT ({source} LIMIT 1 OFFSET 3)"),
                format!("SELECT ({source} ORDER BY id DESC LIMIT 1 OFFSET 3)"),
                format!("SELECT count(*) FROM t WHERE a IN ({source} LIMIT 4)"),
                "SELECT DISTINCT a FROM v WHERE c = 'k' LIMIT 3".to_owned(),
                "SELECT DISTINCT e FROM v WHERE 'k' = c LIMIT 3".to_owned(),
                // Not by one key of an index: right before as well.
                "SELECT count(*) FROM (SELECT DISTINCT a FROM t WHERE c IN ('k', 'm') LIMIT 3)"
                    .to_owned(),
                "SELECT count(*) FROM (SELECT DISTINCT a FROM t WHERE c = 'k' AND a > 3 LIMIT 3)"
                    .to_owned(),
                "SELECT count(*) FROM (SELECT DISTINCT a FROM t WHERE r > 1 LIMIT 3 OFFSET 2)"
                    .to_owned(),
            ];
            let nested = nested.iter().map(String::as_str).collect::<Vec<_>>();
            check(&f, &r, &nested, path).await;
        }
    });
}

#[test]
fn distinct_equals_group_by() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, g TEXT)",
            "INSERT INTO t VALUES (1,'a'),(2,'b'),(3,'a'),(4,'c'),(5,'b'),(6,NULL)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                "SELECT DISTINCT g FROM t ORDER BY g",
                "SELECT g FROM t GROUP BY g ORDER BY g",
                "SELECT DISTINCT g FROM t ORDER BY g LIMIT 2",
                "SELECT DISTINCT length(g) FROM t ORDER BY 1", // distinct over an expression
            ],
            "distinct_equals_group_by",
        )
        .await;
    });
}

#[test]
fn distinct_mixed_storage_class() {
    // 1 (int) and 1.0 (real) compare equal -> collapse; '1' (text) is distinct.
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE t (v)",
            "INSERT INTO t VALUES (1),(1.0),('1'),(1),(2),(2.0)",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                "SELECT count(*) FROM (SELECT DISTINCT v FROM t)", // 3: {1==1.0}, '1', {2==2.0}
                "SELECT DISTINCT v FROM t ORDER BY v",
            ],
            "distinct_mixed_storage_class",
        )
        .await;
    });
}

#[test]
fn distinct_respects_nocase_collation() {
    // A NOCASE column dedups case-insensitively.
    asupersync::test_utils::run_test(|| async {
        let (f, r) = setup(&[
            "CREATE TABLE t (s TEXT COLLATE NOCASE)",
            "INSERT INTO t VALUES ('Apple'),('apple'),('BANANA'),('banana'),('Cherry')",
        ])
        .await;
        check(
            &f,
            &r,
            &[
                "SELECT count(*) FROM (SELECT DISTINCT s FROM t)", // 3
                "SELECT DISTINCT s FROM t ORDER BY s",
            ],
            "distinct_respects_nocase_collation",
        )
        .await;
    });
}
