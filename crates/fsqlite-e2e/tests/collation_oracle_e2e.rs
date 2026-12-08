//! bd-i0tpf — Oracle-parity e2e: SQLite collation sequences (BINARY/NOCASE/RTRIM)
//! across comparisons, ORDER BY, GROUP BY, DISTINCT, UNIQUE indexes, and explicit
//! COLLATE overrides, checked against rusqlite (real SQLite).
//!
//! Collation is a classic clean-room divergence source: the default is BINARY,
//! a column may declare a default collation, an expression may override it with
//! `COLLATE`, and the rules for which operand's collation wins in a comparison
//! are specific (left operand's explicit/column collation takes precedence).
//! These tests pin that behavior end-to-end through the public API.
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

/// Apply identical DDL/DML to a fresh FrankenSQLite and rusqlite in-memory db.
async fn setup(stmts: &[&str]) -> (Connection, rusqlite::Connection) {
    let fconn = Connection::open(":memory:").await.expect("open frank");
    let rconn = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        fconn
            .execute(s)
            .await
            .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
        rconn
            .execute_batch(s)
            .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
    }
    (fconn, rconn)
}

async fn assert_parity(
    fconn: &Connection,
    rconn: &rusqlite::Connection,
    queries: &[&str],
    label: &str,
) {
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(fconn, q).await, sqlite_rows(rconn, q)) {
            (Ok(f), Ok(s)) if f == s => {}
            (Ok(f), Ok(s)) => {
                mismatches.push(format!("MISMATCH: {q}\n  frank: {f:?}\n  csql:  {s:?}"));
            }
            (Err(fe), Ok(s)) => {
                mismatches.push(format!(
                    "FRANK_ERR: {q}\n  frank: ERROR({fe})\n  csql:  {s:?}"
                ));
            }
            (Ok(f), Err(se)) => {
                mismatches.push(format!(
                    "CSQL_ERR: {q}\n  frank: {f:?}\n  csql: ERROR({se})"
                ));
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

#[test]
fn collation_column_default_nocase() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE)",
            "INSERT INTO t VALUES (1,'Alice'),(2,'BOB'),(3,'alice'),(4,'bob'),(5,'Carol')",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                // NOCASE column: equality is case-insensitive.
                "SELECT id FROM t WHERE name = 'alice' ORDER BY id",
                "SELECT id FROM t WHERE name = 'BOB' ORDER BY id",
                // ORDER BY on a NOCASE column groups case-insensitively.
                "SELECT id, name FROM t ORDER BY name, id",
                // IN uses the column collation.
                "SELECT id FROM t WHERE name IN ('ALICE','carol') ORDER BY id",
            ],
            "collation_column_default_nocase",
        )
        .await;
    });
}

#[test]
fn collation_explicit_override_in_expression() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)",
            "INSERT INTO t VALUES (1,'Apple'),(2,'apple'),(3,'BANANA'),(4,'banana')",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                // Default BINARY: case-sensitive equality.
                "SELECT id FROM t WHERE s = 'apple' ORDER BY id",
                // Explicit COLLATE NOCASE override on the comparison.
                "SELECT id FROM t WHERE s = 'apple' COLLATE NOCASE ORDER BY id",
                "SELECT id FROM t WHERE s COLLATE NOCASE = 'BANANA' ORDER BY id",
                // ORDER BY with explicit collation override.
                "SELECT id, s FROM t ORDER BY s COLLATE NOCASE, id",
                "SELECT id, s FROM t ORDER BY s, id",
            ],
            "collation_explicit_override_in_expression",
        )
        .await;
    });
}

#[test]
fn collation_rtrim_semantics() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT COLLATE RTRIM)",
            "INSERT INTO t VALUES (1,'abc'),(2,'abc   '),(3,'abc'),(4,'abcd'),(5,'  abc')",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                // RTRIM: trailing spaces ignored, leading spaces significant.
                "SELECT id FROM t WHERE s = 'abc' ORDER BY id",
                "SELECT id FROM t WHERE s = 'abc ' ORDER BY id",
                "SELECT count(DISTINCT s) FROM t",
                "SELECT id, s FROM t ORDER BY s, id",
            ],
            "collation_rtrim_semantics",
        )
        .await;
    });
}

#[test]
fn collation_distinct_and_group_by() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, tag TEXT COLLATE NOCASE, n INTEGER)",
            "INSERT INTO t VALUES (1,'red',10),(2,'RED',20),(3,'Blue',5),(4,'blue',7),(5,'GREEN',3)",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                // DISTINCT on a NOCASE column collapses case variants.
                "SELECT DISTINCT tag FROM t ORDER BY tag",
                // GROUP BY on a NOCASE column groups case-insensitively.
                "SELECT tag, count(*), sum(n) FROM t GROUP BY tag ORDER BY tag",
                // count(DISTINCT) under NOCASE.
                "SELECT count(DISTINCT tag) FROM t",
            ],
            "collation_distinct_and_group_by",
        )
        .await;
    });
}

#[test]
fn collation_unique_index_nocase() {
    asupersync::test_utils::run_test(|| async {
        // A UNIQUE NOCASE index must treat 'abc' and 'ABC' as a conflict; the
        // differential confirms FrankenSQLite rejects the dup exactly like rusqlite.
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, k TEXT)",
            "CREATE UNIQUE INDEX idx_k_nocase ON t (k COLLATE NOCASE)",
            "INSERT INTO t VALUES (1,'Hello')",
        ])
        .await;
        // Both engines must reject the case-variant duplicate.
        let f = fconn.execute("INSERT INTO t VALUES (2,'HELLO')").await;
        let r = rconn.execute_batch("INSERT INTO t VALUES (2,'HELLO')");
        assert!(
            f.is_err() && r.is_err(),
            "NOCASE UNIQUE dup: frank ok={:?}, rusqlite ok={:?} (both must reject)",
            f.is_ok(),
            r.is_ok()
        );
        // A genuinely distinct key inserts on both.
        fconn
            .execute("INSERT INTO t VALUES (3,'World')")
            .await
            .expect("frank distinct insert");
        rconn
            .execute_batch("INSERT INTO t VALUES (3,'World')")
            .expect("rusqlite distinct insert");
        assert_parity(
            &fconn,
            &rconn,
            &["SELECT id, k FROM t ORDER BY id"],
            "collation_unique_index_nocase",
        )
        .await;
    });
}

#[test]
fn collation_like_is_case_insensitive_regardless() {
    asupersync::test_utils::run_test(|| async {
        // LIKE is ASCII case-insensitive in SQLite independent of column collation;
        // GLOB is case-sensitive. Verify both match rusqlite.
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT)",
            "INSERT INTO t VALUES (1,'Apple'),(2,'apple'),(3,'APPLE'),(4,'banana')",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                "SELECT id FROM t WHERE s LIKE 'app%' ORDER BY id",
                "SELECT id FROM t WHERE s GLOB 'app*' ORDER BY id",
                "SELECT id FROM t WHERE s GLOB 'A*' ORDER BY id",
            ],
            "collation_like_is_case_insensitive_regardless",
        )
        .await;
    });
}

#[test]
fn collation_min_max_respects_column_collation() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE)",
            "INSERT INTO t VALUES (1,'banana'),(2,'Apple'),(3,'cherry'),(4,'APPLE')",
        ])
        .await;
        assert_parity(
            &fconn,
            &rconn,
            &[
                // min/max over a NOCASE column use the column collation.
                "SELECT min(s), max(s) FROM t",
                // Comparison in WHERE against a NOCASE column.
                "SELECT id FROM t WHERE s < 'b' ORDER BY id",
            ],
            "collation_min_max_respects_column_collation",
        )
        .await;
    });
}

/// bd-gmrcg: `b IN (SELECT a ...)` follows sqlite3BinaryCompareCollSeq. A
/// plain column on the left keeps its default BINARY collation, which decides
/// before the subquery column's NOCASE is consulted (as for `b = a`). Covered,
/// in memory and file-backed: the uncorrelated, table-name, indexed and
/// count(*) index forms (bytecode); the correlated WHERE forms, including
/// CAST and LIMIT, and correlated DELETE and UPDATE (the interpreted IN); and
/// a correlated IN in the result list. Each query pins the number of rows
/// stock returns, so a comparison cannot pass vacuously. An explicit COLLATE
/// on the probe value must still win over the plain left column. The controls
/// already agreed before the fix: an explicit COLLATE, a literal or an
/// expression on the left, a NOCASE column on the left, and an uncorrelated
/// IN in the result list.
#[test]
fn collation_in_subquery_left_column_binary_wins_bd_gmrcg() {
    asupersync::test_utils::run_test(|| async {
        let setup_sql = [
            "CREATE TABLE s (a TEXT COLLATE NOCASE, k INTEGER)",
            "INSERT INTO s VALUES ('abc', 1), ('xyz', 2)",
            "CREATE TABLE s1 (a TEXT COLLATE NOCASE)",
            "INSERT INTO s1 VALUES ('abc')",
            "CREATE TABLE u (b TEXT, k INTEGER)",
            "INSERT INTO u VALUES ('ABC', 1), ('abc', 1), ('XYZ', 2), ('Q', 3)",
            "CREATE TABLE ui (b TEXT)",
            "CREATE INDEX ui_b ON ui(b)",
            "INSERT INTO ui VALUES ('ABC'), ('abc')",
            "CREATE TABLE d (b TEXT, k INTEGER)",
            "INSERT INTO d SELECT b, k FROM u",
        ];
        // (query, number of rows stock returns)
        let cases = [
            ("SELECT b FROM u WHERE b IN (SELECT a FROM s) ORDER BY b", 1),
            (
                "SELECT b FROM u WHERE b NOT IN (SELECT a FROM s) ORDER BY b",
                3,
            ),
            (
                "SELECT b FROM u WHERE b IN (SELECT a FROM s WHERE s.k = u.k) ORDER BY b",
                1,
            ),
            (
                "SELECT b FROM u WHERE b NOT IN (SELECT a FROM s WHERE s.k = u.k) ORDER BY b",
                3,
            ),
            // A CAST keeps the column's collation; LIMIT and the result list
            // reach the correlated probe by other routes.
            (
                "SELECT b FROM u WHERE CAST(b AS TEXT) IN \
                 (SELECT a FROM s WHERE s.k = u.k) ORDER BY b",
                1,
            ),
            (
                "SELECT b FROM u WHERE b IN \
                 (SELECT a FROM s WHERE s.k = u.k LIMIT 5) ORDER BY b",
                1,
            ),
            (
                "SELECT b, b IN (SELECT a FROM s WHERE s.k = u.k) FROM u ORDER BY b",
                4,
            ),
            ("SELECT b FROM u WHERE b IN s1 ORDER BY b", 1),
            (
                "SELECT b FROM ui WHERE b IN (SELECT a FROM s) ORDER BY b",
                1,
            ),
            // The count(*) index lane probes the same membership set.
            ("SELECT count(*) FROM ui WHERE b IN (SELECT a FROM s)", 1),
            ("SELECT count(*) FROM ui WHERE b IN s1", 1),
            // An explicit COLLATE on the probe value still beats the plain left
            // column (no index on u.b, so stock's plan does not interfere).
            (
                "SELECT b FROM u WHERE b IN (SELECT a COLLATE NOCASE FROM s) ORDER BY b",
                3,
            ),
            // Controls.
            ("SELECT b, b IN (SELECT a FROM s) FROM u ORDER BY b", 4),
            (
                "SELECT b FROM u WHERE b COLLATE NOCASE IN (SELECT a FROM s) ORDER BY b",
                3,
            ),
            (
                "SELECT b FROM u WHERE b COLLATE NOCASE IN \
                 (SELECT a FROM s WHERE s.k = u.k) ORDER BY b",
                3,
            ),
            (
                "SELECT b FROM u WHERE 'ABC' IN (SELECT a FROM s) ORDER BY b",
                4,
            ),
            (
                "SELECT b FROM u WHERE (b || '') IN (SELECT a FROM s) ORDER BY b",
                3,
            ),
            ("SELECT a FROM s WHERE a IN (SELECT b FROM u) ORDER BY a", 2),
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
            let mut mismatches = Vec::new();
            for (q, stock_rows) in cases {
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected.len(), stock_rows, "stock row count: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                if frank != expected {
                    mismatches.push(format!("{q}\n  frank {frank:?}\n  stock {expected:?}"));
                }
            }
            // A correlated IN in DELETE or UPDATE resolves its rows through
            // the interpreted IN: stock deletes only 'abc' and moves only its k.
            for dml in [
                "DELETE FROM d WHERE b IN (SELECT a FROM s WHERE s.k = d.k)",
                "UPDATE u SET k = k + 10 WHERE b IN (SELECT a FROM s WHERE s.k = u.k)",
            ] {
                fconn
                    .execute(dml)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{dml}`: {e}"));
                rconn
                    .execute_batch(dml)
                    .unwrap_or_else(|e| panic!("rusqlite `{dml}`: {e}"));
            }
            for (q, stock_rows) in [
                ("SELECT b, k FROM d ORDER BY b", 3),
                ("SELECT b, k FROM u ORDER BY b", 4),
            ] {
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected.len(), stock_rows, "stock row count: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                if frank != expected {
                    mismatches.push(format!("{q}\n  frank {frank:?}\n  stock {expected:?}"));
                }
            }
            assert!(
                mismatches.is_empty(),
                "bd-gmrcg (file_backed={file_backed}):\n{}",
                mismatches.join("\n")
            );
        }
    });
}

/// bd-5m2jf: interpreted correlated `IN` must resolve an alias-qualified left
/// column's declared collation (both declared NOCASE beating plain RHS and
/// plain TEXT defining BINARY beating a NOCASE RHS), across SELECT WHERE,
/// CAST, LIMIT, result-list, CTE/derived-subquery, JOIN, GROUP BY, vector IN,
/// NOT IN, and correlated UPDATE/DELETE with aliases, in memory and file-backed.
#[test]
fn collation_in_subquery_alias_left_column_bd_5m2jf() {
    asupersync::test_utils::run_test(|| async {
        let setup_sql = [
            "CREATE TABLE un (b TEXT COLLATE NOCASE, k INTEGER)",
            "INSERT INTO un VALUES ('ABC', 1), ('abc', 1), ('XYZ', 1)",
            "CREATE TABLE pl (b TEXT, k INTEGER)",
            "INSERT INTO pl VALUES ('ABC', 1), ('abc', 1), ('XYZ', 1)",
            "CREATE TABLE sb (a TEXT, k INTEGER)",
            "INSERT INTO sb VALUES ('abc', 1)",
            "CREATE TABLE sb_nc (a TEXT COLLATE NOCASE, k INTEGER)",
            "INSERT INTO sb_nc VALUES ('abc', 1)",
            "CREATE TABLE dun (b TEXT COLLATE NOCASE, k INTEGER)",
            "INSERT INTO dun SELECT b, k FROM un",
            "CREATE TABLE dpl (b TEXT, k INTEGER)",
            "INSERT INTO dpl SELECT b, k FROM pl",
        ];
        let cases = [
            // Primary repros from bd-5m2jf: alias-qualified NOCASE & plain BINARY.
            (
                "SELECT x.b FROM un AS x WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM pl AS x WHERE x.b IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                1,
            ),
            // Controls: unqualified and table-qualified forms.
            (
                "SELECT b FROM un WHERE b IN (SELECT a FROM sb WHERE sb.k = un.k) ORDER BY b",
                2,
            ),
            (
                "SELECT un.b FROM un WHERE un.b IN (SELECT a FROM sb WHERE sb.k = un.k) ORDER BY un.b",
                2,
            ),
            // Explicit COLLATE on RHS / LHS overrides declared column collations.
            (
                "SELECT x.b FROM pl AS x WHERE x.b IN (SELECT a COLLATE NOCASE FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM un AS x WHERE x.b COLLATE BINARY IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                1,
            ),
            // Literal on LHS delegates to RHS declared collation.
            (
                "SELECT x.b FROM pl AS x WHERE 'ABC' IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                3,
            ),
            // CAST, LIMIT, and result-list correlated IN with alias.
            (
                "SELECT x.b FROM un AS x WHERE CAST(x.b AS TEXT) IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM pl AS x WHERE CAST(x.b AS TEXT) IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                1,
            ),
            (
                "SELECT x.b FROM un AS x WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k LIMIT 5) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b, x.b IN (SELECT a FROM sb WHERE sb.k = x.k) FROM un AS x ORDER BY x.b",
                3,
            ),
            (
                "SELECT x.b, x.b IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) FROM pl AS x ORDER BY x.b",
                3,
            ),
            // Derived subquery / CTE / JOIN / GROUP BY / vector IN / NOT IN.
            (
                "SELECT x.b FROM (SELECT b, k FROM un) AS x WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM (SELECT b, k FROM pl) AS x WHERE x.b IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                1,
            ),
            (
                "WITH c AS (SELECT b, k FROM un) \
                 SELECT x.b FROM c AS x WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM un AS x JOIN sb AS y ON x.k = y.k \
                 WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b, count(*) FROM un AS x \
                 WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k) GROUP BY x.b ORDER BY x.b",
                1,
            ),
            (
                "SELECT x.b FROM un AS x WHERE (x.b, x.k) IN (SELECT a, k FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                2,
            ),
            (
                "SELECT x.b FROM pl AS x WHERE (x.b, x.k) IN (SELECT a, k FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                1,
            ),
            (
                "SELECT x.b FROM un AS x WHERE x.b NOT IN (SELECT a FROM sb WHERE sb.k = x.k) ORDER BY x.b",
                1,
            ),
            (
                "SELECT x.b FROM pl AS x WHERE x.b NOT IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k) ORDER BY x.b",
                2,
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
            let mut mismatches = Vec::new();
            for (q, stock_rows) in cases {
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected.len(), stock_rows, "stock row count: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                if frank != expected {
                    mismatches.push(format!("{q}\n  frank {frank:?}\n  stock {expected:?}"));
                }
            }

            // Aliased DELETE and UPDATE with correlated IN.
            for dml in [
                "DELETE FROM dun AS x WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k)",
                "DELETE FROM dpl AS x WHERE x.b IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k)",
                "UPDATE un AS x SET k = k + 10 WHERE x.b IN (SELECT a FROM sb WHERE sb.k = x.k)",
                "UPDATE pl AS x SET k = k + 10 WHERE x.b IN (SELECT a FROM sb_nc WHERE sb_nc.k = x.k)",
            ] {
                fconn
                    .execute(dml)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{dml}`: {e}"));
                rconn
                    .execute_batch(dml)
                    .unwrap_or_else(|e| panic!("rusqlite `{dml}`: {e}"));
            }
            for (q, stock_rows) in [
                ("SELECT b, k FROM dun ORDER BY b", 1),
                ("SELECT b, k FROM dpl ORDER BY b", 2),
                ("SELECT b, k FROM un ORDER BY b", 3),
                ("SELECT b, k FROM pl ORDER BY b", 3),
            ] {
                let expected =
                    sqlite_rows(&rconn, q).unwrap_or_else(|e| panic!("stock `{q}`: {e}"));
                assert_eq!(expected.len(), stock_rows, "stock row count: {q}");
                let frank = frank_rows(&fconn, q)
                    .await
                    .unwrap_or_else(|e| panic!("frank `{q}`: {e}"));
                if frank != expected {
                    mismatches.push(format!("{q}\n  frank {frank:?}\n  stock {expected:?}"));
                }
            }
            assert!(
                mismatches.is_empty(),
                "bd-5m2jf (file_backed={file_backed}):\n{}",
                mismatches.join("\n")
            );
        }
    });
}

fn stock_error_message(error: rusqlite::Error) -> String {
    match error {
        // rusqlite's Display appends "in <sql> at offset N" to a message
        // stock reports with an error offset.
        rusqlite::Error::SqliteFailure(_, Some(msg))
        | rusqlite::Error::SqlInputError { msg, .. } => msg,
        other => other.to_string(),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<Vec<String>>, String> {
    conn.prepare(sql).map_err(stock_error_message)?;
    sqlite_rows(conn, sql)
}

/// bd-0v5x2 — stock's min() and max() aggregates compare under their
/// argument's collation, so an unknown one fails the prepare wherever the
/// aggregate is coded; fsqlite answered. Aggregates that use no collation, and
/// known collations however spelled, still answer.
#[test]
fn collation_unknown_in_min_max_aggregate_argument_bd_0v5x2() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[
            "CREATE TABLE t(a, b TEXT)",
            "INSERT INTO t VALUES (1, 'x'), (2, 'Y')",
        ])
        .await;
        let refused = [
            "SELECT max(b COLLATE nosuch) FROM t",
            "SELECT min(b COLLATE nosuch) FROM t GROUP BY a",
            "SELECT max(b COLLATE nosuch) FROM t WHERE 0",
            "SELECT max(b COLLATE nosuch) FILTER (WHERE a > 5) FROM t",
            "SELECT max(b COLLATE nosuch) FROM t HAVING 1",
            "SELECT (SELECT min(b COLLATE nosuch) FROM t)",
            "SELECT EXISTS (SELECT max(b COLLATE nosuch) FROM t)",
            "SELECT max((b COLLATE nosuch) || 'q') FROM t",
            "SELECT max(CAST(b COLLATE nosuch AS TEXT)) FROM t",
            "SELECT min(DISTINCT b COLLATE nosuch) FROM t",
            "SELECT max(b COLLATE nosuch) OVER () FROM t",
            "SELECT max(b COLLATE nosuch, 'z') FROM t",
        ];
        let answered = [
            (
                "SELECT count(b COLLATE nosuch), group_concat(b COLLATE nosuch) FROM t",
                "2 'x,Y'",
            ),
            (
                "SELECT max(b COLLATE nocase), min(b COLLATE rtrim), max(b COLLATE \"NOCASE\") FROM t",
                "'Y' 'Y' 'Y'",
            ),
            ("SELECT max(b) FROM t", "'x'"),
        ];
        let cases = refused
            .into_iter()
            .map(|q| (q, Err("no such collation sequence: nosuch".to_owned())))
            .chain(
                answered
                    .into_iter()
                    .map(|(q, row)| (q, Ok(vec![row.split(' ').map(str::to_owned).collect()]))),
            );
        let mut mismatches = Vec::new();
        for (q, want) in cases {
            let csql = stock_outcome(&rconn, q);
            let frank = frank_rows(&fconn, q).await;
            if csql != want || frank != want {
                mismatches.push(format!(
                    "`{q}`\n  frank: {frank:?}\n  csql:  {csql:?}\n  want:  {want:?}"
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}

/// bd-0v5x2 — stock's CREATE TABLE ends by running `SELECT * FROM` the new
/// table, which codes every VIRTUAL generated column, so one that compares
/// under an unknown collation fails the statement (after any RAISE, then in
/// column order) and leaves no table. A STORED column, or one that only
/// carries the COLLATE, is created.
#[test]
fn collation_unknown_in_virtual_generated_column_bd_0v5x2() {
    asupersync::test_utils::run_test(|| async {
        let (fconn, rconn) = setup(&[]).await;
        // (statement, the stock error it raises, or "" when it succeeds)
        let cases = [
            (
                "CREATE TABLE g1(a, b AS (a COLLATE nosuch = 'x'))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g2(a, b AS (a COLLATE nosuch BETWEEN 'a' AND 'z'))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g3(a, b AS (CASE a COLLATE nosuch WHEN 'x' THEN 1 END))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g4(a, b AS (nullif(a COLLATE nosuch, 'x')))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g5(a, b AS (a COLLATE nosuch IN ('x', 'y')))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g6(a, b AS (a COLLATE nocase = 'X'), c AS (likely(a = 'x' COLLATE nosuch)))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TEMP TABLE g7(a, b AS (a COLLATE nosuch IS NOT 'x'))",
                "no such collation sequence: nosuch",
            ),
            (
                "CREATE TABLE g8(a, b AS (a COLLATE nosuch1 < 'x'), c AS (a COLLATE nosuch2 < 'x'))",
                "no such collation sequence: nosuch1",
            ),
            (
                "CREATE TABLE g9(a, b AS (a COLLATE nosuch < 'x'), c AS (RAISE(IGNORE)))",
                "RAISE() may only be used within a trigger-program",
            ),
            (
                "CREATE TABLE ok1(a, b AS (a COLLATE nosuch = 'x') STORED)",
                "",
            ),
            ("CREATE TABLE ok2(a, b AS (a COLLATE nosuch))", ""),
            ("CREATE TABLE ok3(a, b AS ((a COLLATE nosuch) || 'x'))", ""),
            ("CREATE TABLE ok4(a, b AS (a COLLATE nocase = 'X'))", ""),
        ];
        let mut mismatches = Vec::new();
        for (sql, error) in cases {
            let want = if error.is_empty() {
                Ok(())
            } else {
                Err(error.to_owned())
            };
            let frank = fconn
                .execute(sql)
                .await
                .map(|_| ())
                .map_err(|e| e.to_string());
            let csql = rconn.execute_batch(sql).map_err(stock_error_message);
            if csql != want || frank != want {
                mismatches.push(format!(
                    "`{sql}`\n  frank: {frank:?}\n  csql:  {csql:?}\n  want:  {want:?}"
                ));
            }
        }
        for s in [
            "INSERT INTO ok4(a) VALUES ('x')",
            "INSERT INTO ok2(a) VALUES ('x')",
        ] {
            fconn
                .execute(s)
                .await
                .unwrap_or_else(|e| panic!("frank `{s}`: {e}"));
            rconn
                .execute_batch(s)
                .unwrap_or_else(|e| panic!("rusqlite `{s}`: {e}"));
        }
        for (q, want) in [
            (
                "SELECT name FROM sqlite_master UNION ALL SELECT name FROM sqlite_temp_master ORDER BY 1",
                vec!["'ok1'", "'ok2'", "'ok3'", "'ok4'"],
            ),
            ("SELECT b FROM ok4", vec!["1"]),
            ("SELECT b FROM ok2", vec!["'x'"]),
        ] {
            let want = Ok(want
                .into_iter()
                .map(|value| vec![value.to_owned()])
                .collect::<Vec<_>>());
            let csql = stock_outcome(&rconn, q);
            let frank = frank_rows(&fconn, q).await;
            if csql != want || frank != want {
                mismatches.push(format!(
                    "`{q}`\n  frank: {frank:?}\n  csql:  {csql:?}\n  want:  {want:?}"
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} mismatch(es)\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}
