//! bd-qs9kh — Oracle-parity e2e: group_concat/string_agg ordering & DISTINCT.
//!
//! aggregate_function_oracle_e2e covers group_concat separator / NULL-skip /
//! grouping; this covers the ordered-aggregate form `group_concat(x ORDER BY y)`
//! (SQLite 3.44+) — ascending, descending, ordered by a different column, with a
//! custom separator, the `string_agg(x, sep ORDER BY y)` alias, and
//! `group_concat(DISTINCT x)`. Ordered concatenation makes the output
//! deterministic (the plain form follows rowid order). Each scenario compares
//! against rusqlite; the ordered-aggregate cases are isolated so a divergence
//! (e.g. the ORDER-BY-in-aggregate syntax being unsupported) is clean.
//! bd-s4967 adds the per-row separator over joins and FROM subqueries.
#![recursion_limit = "512"]

use fsqlite::Connection;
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

async fn frank_rows(conn: &Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    let rows = conn.query(sql).await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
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

async fn data() -> (Connection, rusqlite::Connection) {
    let f = Connection::open(":memory:").await.unwrap();
    let r = rusqlite::Connection::open_in_memory().unwrap();
    for s in [
        "CREATE TABLE t (id INTEGER PRIMARY KEY, grp TEXT, v INTEGER, name TEXT)",
        "INSERT INTO t VALUES (1,'a',3,'cara'),(2,'a',1,'ann'),(3,'a',2,'bob'),(4,'b',5,'eve'),(5,'b',5,'dan'),(6,'b',4,'fay')",
    ] {
        f.execute(s).await.unwrap();
        r.execute_batch(s).unwrap();
    }
    (f, r)
}

#[test]
fn group_concat_plain_and_grouped() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // Plain form follows rowid order: grp a is 3,1,2.
                "SELECT group_concat(v) FROM t WHERE grp = 'a'", // '3,1,2'
                "SELECT grp, group_concat(v) FROM t GROUP BY grp ORDER BY grp",
            ],
            "group_concat_plain_and_grouped",
        )
        .await;
    });
}

#[test]
fn group_concat_distinct() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                // grp b values 5,5,4 -> distinct.
                "SELECT group_concat(DISTINCT v) FROM t WHERE grp = 'b'",
            ],
            "group_concat_distinct",
        )
        .await;
    });
}

/// Ordered aggregates `group_concat(x ORDER BY y)` (SQLite 3.44+). Isolated so a
/// divergence (including the ORDER-BY-in-aggregate syntax being unsupported)
/// does not taint the plain-form coverage above.
#[test]
fn group_concat_ordered() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                "SELECT group_concat(v ORDER BY v) FROM t WHERE grp = 'a'", // '1,2,3'
                "SELECT group_concat(v ORDER BY v DESC) FROM t WHERE grp = 'a'", // '3,2,1'
                "SELECT group_concat(v, '|' ORDER BY v) FROM t WHERE grp = 'a'", // '1|2|3'
                // Concatenate one column ordered by another (names by salary v).
                "SELECT group_concat(name ORDER BY v) FROM t WHERE grp = 'a'", // 'ann,bob,cara'
                // Grouped + ordered.
                "SELECT grp, group_concat(v ORDER BY v) FROM t GROUP BY grp ORDER BY grp",
            ],
            "group_concat_ordered",
        )
        .await;
    });
}

#[test]
fn string_agg_ordered() {
    asupersync::test_utils::run_test(|| async {
        let (f, r) = data().await;
        check(
            &f,
            &r,
            &[
                "SELECT string_agg(v, '-' ORDER BY v) FROM t WHERE grp = 'a'", // '1-2-3'
            ],
            "string_agg_ordered",
        )
        .await;
    });
}

/// bd-s4967: in `group_concat(X, SEP)` and `string_agg(X, SEP)` each value
/// is preceded by its own row's separator, and a NULL separator adds nothing,
/// as in stock's groupConcatStep. The join and FROM-subquery evaluators used
/// the first row's separator for every gap and read a NULL one as ','. Every
/// `k` case below pins stock's answer, which differs from that first-row
/// output. The `c` cases (literal and default separators, in-aggregate ORDER
/// BY, no rows, a single table) already matched and must stay so. Runs in
/// memory and file-backed against live rusqlite.
#[test]
fn group_concat_per_row_separator_bd_s4967() {
    asupersync::test_utils::run_test(|| async {
        let setup_sql = [
            "CREATE TABLE a(k, x)",
            "CREATE TABLE b(k, s)",
            "CREATE TABLE c(k, s)",
            "INSERT INTO a VALUES (1,'p'),(2,'q'),(3,'r'),(4,NULL)",
            "INSERT INTO b VALUES (1,'-'),(2,'+'),(3,NULL),(4,'*')",
            "INSERT INTO c VALUES (1,1),(2,2.5),(3,X'2D')",
        ];
        let cases: [(&str, &[&[&str]]); 19] = [
            (
                "SELECT group_concat(x, s) FROM (SELECT 'a' AS x, '-' AS s \
                 UNION ALL SELECT 'b', '+' UNION ALL SELECT 'c', '*')",
                &[&["'a+b*c'"]],
            ),
            (
                "SELECT group_concat(x, NULL) FROM (SELECT 'a' AS x UNION ALL SELECT 'b')",
                &[&["'ab'"]],
            ),
            (
                "SELECT string_agg(x, NULL) FROM \
                 (SELECT 'a' AS x UNION ALL SELECT 'b' UNION ALL SELECT 'c')",
                &[&["'abc'"]],
            ),
            (
                "SELECT k, group_concat(x, s) FROM (SELECT 1 AS k, 'a' AS x, '-' AS s \
                 UNION ALL SELECT 1, 'b', '+' UNION ALL SELECT 2, 'c', '*' \
                 UNION ALL SELECT 2, 'd', NULL) GROUP BY k ORDER BY k",
                &[&["1", "'a+b'"], &["2", "'cd'"]],
            ),
            // A NULL X row is skipped together with its separator.
            (
                "SELECT group_concat(x, s) FROM (SELECT 'p' AS x, '-' AS s \
                 UNION ALL SELECT NULL, '+' UNION ALL SELECT 'r', '*')",
                &[&["'p*r'"]],
            ),
            (
                "SELECT group_concat(a.x, b.s) FROM a JOIN b ON a.k = b.k",
                &[&["'p+qr'"]],
            ),
            (
                "SELECT group_concat(a.x, NULL) FROM a JOIN b ON a.k = b.k",
                &[&["'pqr'"]],
            ),
            (
                "SELECT group_concat(a.x, b.s) FILTER (WHERE a.k > 1) \
                 FROM a JOIN b ON a.k = b.k",
                &[&["'qr'"]],
            ),
            (
                "SELECT group_concat(x, s) FROM a JOIN b USING (k)",
                &[&["'p+qr'"]],
            ),
            (
                "SELECT group_concat(a.x, b.s) FROM a LEFT JOIN b ON a.k = b.k + 1",
                &[&["'p-q+r'"]],
            ),
            // INTEGER, REAL and BLOB separators read as text.
            (
                "SELECT group_concat(a.x, c.s) FROM a JOIN c ON a.k = c.k",
                &[&["'p2.5q-r'"]],
            ),
            (
                "SELECT b.s IS NULL, group_concat(a.x, b.s || '|') FROM a JOIN b \
                 ON a.k = b.k GROUP BY b.s IS NULL ORDER BY 1",
                &[&["0", "'p+|q'"], &["1", "'r'"]],
            ),
            (
                "SELECT string_agg(a.x, b.s) FROM a JOIN b ON a.k = b.k",
                &[&["'p+qr'"]],
            ),
            (
                "SELECT group_concat(a.x, ' / ') FROM a JOIN b ON a.k = b.k",
                &[&["'p / q / r'"]],
            ),
            (
                "SELECT group_concat(a.x) FROM a JOIN b ON a.k = b.k",
                &[&["'p,q,r'"]],
            ),
            (
                "SELECT group_concat(a.x, b.s ORDER BY a.k DESC) FROM a JOIN b ON a.k = b.k",
                &[&["'r+q-p'"]],
            ),
            (
                "SELECT group_concat(a.x, b.s), count(*) FROM a JOIN b ON a.k = b.k \
                 WHERE a.k > 5",
                &[&["NULL", "0"]],
            ),
            ("SELECT group_concat(s, s) FROM b", &[&["'-++**'"]]),
            (
                "SELECT group_concat(x, s) FROM (SELECT 'a' AS x, '-' AS s \
                 UNION ALL SELECT 'b', '+') WHERE 0",
                &[&["NULL"]],
            ),
        ];
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (fconn, rconn) = if file_backed {
                let frank_path = dir.path().join("f.db").to_string_lossy().into_owned();
                (
                    Connection::open(&frank_path).await.expect("open frank"),
                    rusqlite::Connection::open(dir.path().join("r.db")).expect("open rusqlite"),
                )
            } else {
                (
                    Connection::open(":memory:").await.expect("open frank"),
                    rusqlite::Connection::open_in_memory().expect("open rusqlite"),
                )
            };
            for s in setup_sql {
                fconn
                    .execute(s)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
                rconn
                    .execute_batch(s)
                    .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
            }
            for (q, stock) in cases {
                let pinned: Vec<Vec<String>> = stock
                    .iter()
                    .map(|row| row.iter().map(|v| (*v).to_owned()).collect())
                    .collect();
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected, pinned, "stock answer: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                assert_eq!(frank, expected, "bd-s4967 (file_backed={file_backed}): {q}");
            }
        }
    });
}
