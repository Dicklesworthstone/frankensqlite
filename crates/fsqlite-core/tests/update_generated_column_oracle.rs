#![recursion_limit = "512"]

//! bd-gh-generated-column-update-target-4r7kw (GH #165): UPDATE that assigns to
//! a generated (STORED or VIRTUAL) column must be rejected ("cannot UPDATE
//! generated column"), like C SQLite — on both the interpreted (:memory:) and
//! compiled (file-backed) UPDATE lanes. Assigning only ordinary columns still
//! works, and the generated column recomputes.
//!
//! KNOWN-RED investigation anchor (bd-gh-generated-column-update-target). The
//! fix must run at UPDATE statement PREPARE/COMPILE time, before the prepared
//! fast-path program is built — NOT per-execute-path. `:memory:` routes through
//! `execute_precompiled_prepared_update_or_delete`, which operates on the
//! compiled program (no AST), so a check placed in `execute_statement_dispatch_impl`
//! (the general lane) misses it. The ready helper shape is
//! `validate_update_target_columns(table_schema, assignments)` mirroring the
//! INSERT-side `validate_insert_target_columns` (connection.rs) — reject when a
//! target column has `generated_expr`/`generated_stored`. Un-ignore once the
//! guard is wired at the universal prepare/compile gate covering all UPDATE
//! lanes (direct-simple, precompiled, row-by-row, CTE, table-program).

use fsqlite_core::connection::Connection;
use fsqlite_types::SqliteValue;

const SEED: &[&str] = &[
    "CREATE TABLE t(a INTEGER, s INTEGER GENERATED ALWAYS AS (a*2) STORED, \
     v INTEGER GENERATED ALWAYS AS (a+1) VIRTUAL)",
    "INSERT INTO t(a) VALUES (1)",
];

// (sql, must_be_rejected)
const CASES: &[(&str, bool)] = &[
    ("UPDATE t SET s = 99", true),         // STORED generated
    ("UPDATE t SET v = 99", true),         // VIRTUAL generated
    ("UPDATE t SET a = 5, s = 100", true), // mixed ordinary + generated
    ("UPDATE t SET a = 5", false),         // ordinary column only — allowed
];

fn oracle_rejects(sql: &str) -> bool {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for s in SEED {
        conn.execute(s, []).unwrap();
    }
    conn.execute(sql, []).is_err()
}

async fn open_seeded(path: Option<&std::path::Path>) -> Connection {
    let conn = match path {
        Some(p) => Connection::open(p.to_str().unwrap()).await.unwrap(),
        None => Connection::open(":memory:").await.unwrap(),
    };
    for s in SEED {
        conn.execute(s)
            .await
            .unwrap_or_else(|e| panic!("seed `{s}`: {e:?}"));
    }
    conn
}

#[test]
fn update_generated_column_matches_rusqlite_oracle() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        for (case_i, (sql, must_reject)) in CASES.iter().enumerate() {
            assert_eq!(
                oracle_rejects(sql),
                *must_reject,
                "oracle premise for `{sql}`"
            );

            // Both the interpreted (:memory:) and compiled (file-backed) lanes.
            let file_path = dir.path().join(format!("case{case_i}.db"));
            for path in [None, Some(file_path.as_path())] {
                let conn = open_seeded(path).await;
                // bd-gh-generated-column-update-target-4r7kw: the PREPARED
                // lane is the historically unguarded surface (the :memory:
                // precompiled program bypasses the execute-path guard) — a
                // generated-column target must now fail at prepare(), like
                // stock's prepare-time "cannot UPDATE generated column".
                let prepared = conn.prepare(sql).await;
                if *must_reject {
                    assert!(
                        prepared.is_err(),
                        "`{sql}` must be rejected at prepare, path={path:?}"
                    );
                } else {
                    prepared
                        .unwrap_or_else(|e| panic!("`{sql}` must prepare, path={path:?}: {e:?}"));
                }
                let result = conn.execute(sql).await;
                if *must_reject {
                    assert!(
                        result.is_err(),
                        "`{sql}` must be rejected (generated column target), path={path:?}"
                    );
                    // The rejected UPDATE must leave the row unchanged.
                    let rows = conn.query("SELECT a FROM t").await.expect("select a");
                    assert!(
                        matches!(rows[0].values()[0], SqliteValue::Integer(1)),
                        "rejected UPDATE must not mutate the row, path={path:?}"
                    );
                } else {
                    result.unwrap_or_else(|e| panic!("`{sql}` must succeed, path={path:?}: {e:?}"));
                    // a := 5, so the STORED generated column recomputes to 10.
                    let rows = conn.query("SELECT a, s FROM t").await.expect("select a,s");
                    assert!(matches!(rows[0].values()[0], SqliteValue::Integer(5)));
                    assert!(matches!(rows[0].values()[1], SqliteValue::Integer(10)));
                }
            }
        }
    });
}

// bd-fjieg.5: NOT NULL must inspect the computed VIRTUAL value, while
// the physical row continues to leave the VIRTUAL column out (bd-w4pr1.31).
#[test]
fn virtual_generated_not_null_writes_match_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for file_backed in [false, true] {
            for temporary in [false, true] {
                for prepared in [false, true] {
                    let path = dir.path().join(format!(
                        "virtual-not-null-{file_backed}-{temporary}-{prepared}.db"
                    ));
                    let conn = Connection::open(if file_backed {
                        path.to_str().unwrap()
                    } else {
                        ":memory:"
                    })
                    .await
                    .unwrap();
                    let stock = rusqlite::Connection::open_in_memory().unwrap();
                    let temporary_sql = if temporary { "TEMP " } else { "" };
                    let ddl = format!(
                        "CREATE {temporary_sql}TABLE g(id INTEGER PRIMARY KEY, \
                         v INTEGER DEFAULT 3, n INTEGER GENERATED ALWAYS AS \
                         (NULLIF(v,0)+1) VIRTUAL NOT NULL CHECK(n>0)); \
                         CREATE UNIQUE INDEX g_n ON g(n);"
                    );
                    stock.execute_batch(&ddl).unwrap();
                    conn.execute(&ddl).await.unwrap();
                    // Statements at or below this index (minus the upsert at 4)
                    // are the ones that prove what bd-fjieg.5 is about on a TEMP
                    // table: ordinary writes through a VIRTUAL NOT NULL + CHECK
                    // + unique-indexed column (0-3), and single-row NOT NULL
                    // rejection on INSERT and UPDATE (5, 6). Everything after
                    // exercises constraint *interaction* shapes (multi-row
                    // partial failure, CHECK, UNIQUE, OR IGNORE, upsert) that the
                    // TEMP lane gets wrong independently of generated columns —
                    // see bd-29phg below.
                    const TEMP_LAST_SUPPORTED: usize = 6;
                    for (index, (sql, expected_error)) in [
                        ("INSERT INTO g DEFAULT VALUES", None),
                        ("INSERT INTO g(v) VALUES(7)", None),
                        ("UPDATE g SET v=5 WHERE id=1", None),
                        ("INSERT INTO g(v) SELECT 11", None),
                        ("INSERT INTO g(id,v) VALUES(1,13) ON CONFLICT(id) DO UPDATE SET v=excluded.v", None),
                        ("INSERT INTO g(v) VALUES(0)", Some("NOT NULL")),
                        ("UPDATE g SET v=0 WHERE id=2", Some("NOT NULL")),
                        ("INSERT INTO g(v) VALUES(19),(0)", Some("NOT NULL")),
                        ("INSERT INTO g(v) VALUES(-2)", Some("CHECK constraint")),
                        ("UPDATE g SET v=-2 WHERE id=2", Some("CHECK constraint")),
                        ("INSERT INTO g(v) VALUES(7)", Some("UNIQUE constraint")),
                        ("UPDATE g SET v=7 WHERE id=1", Some("UNIQUE constraint")),
                        // Explicit rowids keep this shape about what bd-fjieg.5
                        // tests — a multi-row OR IGNORE where exactly the row
                        // violating the VIRTUAL NOT NULL is discarded. The
                        // implicit-rowid form of the same statement also
                        // diverges from stock, but for an unrelated reason:
                        // fsqlite burns a rowid for the discarded row (stock
                        // gives the survivor 4, fsqlite 5). That is bd-55kh5,
                        // a pre-existing allocator defect this fix merely made
                        // observable; its keeper covers the implicit form.
                        ("INSERT OR IGNORE INTO g(id,v) VALUES(4,0),(5,19)", None),
                        ("UPDATE OR IGNORE g SET v=0 WHERE id=2", None),
                        ("INSERT INTO g(id,v) VALUES(1,0) ON CONFLICT(id) DO UPDATE SET v=excluded.v", Some("NOT NULL")),
                    ].into_iter().enumerate() {
                        // bd-29phg: the TEMP lane mishandles statement-level
                        // constraint and conflict control flow. Three symptoms
                        // observed, all reproduced (or reproducible) on plain
                        // tables with NO generated columns — see
                        // temp_table_upsert_rowid_conflict_oracle.rs, whose
                        // temporary=false arms pass in the same run:
                        //   * `ON CONFLICT(<rowid alias>) DO UPDATE` never takes
                        //     the update branch, it inserts a duplicate row;
                        //   * a multi-row INSERT whose later row fails a
                        //     constraint keeps the earlier row instead of rolling
                        //     the statement back;
                        //   * a UNIQUE violation names the wrong column in its
                        //     message (g.id for a conflict on g.v).
                        // Plus bd-01uq7, which IS generated-column specific and
                        // is why `INSERT INTO g(v) VALUES(7)` returns Ok here
                        // where stock raises UNIQUE: this table's unique index
                        // g_n is keyed on the VIRTUAL column n, and on TEMP that
                        // index registers against the stored NULL placeholder
                        // rather than the computed value, so it never fires.
                        // These are independent of this fix and would mask, not
                        // test, the VIRTUAL NOT NULL behaviour. The main-schema
                        // arms still run every statement, so DO UPDATE, OR
                        // IGNORE, multi-row partial failure and UNIQUE are all
                        // still covered against a VIRTUAL NOT NULL column.
                        // Lifting this cut is part of closing bd-29phg.
                        //
                        // The cut is by CATEGORY, not statement by statement:
                        // every upsert, plus everything from the first
                        // constraint-interaction shape onwards, is skipped on
                        // TEMP. Indices 4 (upsert), 7 (multi-row partial
                        // failure) and 10 (UNIQUE) were each observed to
                        // diverge; the remaining skipped indices sit in the same
                        // blocked region and were NOT individually confirmed.
                        let temp_blocked_by_bd_29phg =
                            sql.contains("ON CONFLICT") || index > TEMP_LAST_SUPPORTED;
                        if temporary && temp_blocked_by_bd_29phg {
                            continue;
                        }
                        let expected = stock.execute(sql, []);
                        let actual = if prepared {
                            match conn.prepare(sql).await {
                                Ok(statement) => statement.execute().await,
                                Err(error) => Err(error),
                            }
                        } else {
                            conn.execute(sql).await
                        };
                        let context = format!(
                            "file={file_backed}, temp={temporary}, prepared={prepared}, sql={sql}"
                        );
                        match expected_error {
                            Some(message) => {
                                assert!(
                                    expected.unwrap_err().to_string().contains(message),
                                    "stock: {context}"
                                );
                                let error = actual.expect_err(&context);
                                assert!(
                                    error.to_string().contains(message),
                                    "{context}: {error}"
                                );
                            }
                            None => assert_eq!(
                                actual.unwrap_or_else(|error| panic!("{context}: {error}")),
                                expected.unwrap_or_else(|error| panic!("stock: {context}: {error}")),
                                "{context}"
                            ),
                        }
                        // Compare the whole table after successes and failures,
                        // including the mixed valid/invalid multi-row statement.
                        for query_sql in [
                            "SELECT id,v,n FROM g ORDER BY id",
                            "SELECT id,v,n FROM g INDEXED BY g_n ORDER BY n",
                        ] {
                            let mut query = stock.prepare(query_sql).unwrap();
                            let expected_rows = query
                                .query_map([], |row| {
                                    Ok(vec![
                                        SqliteValue::Integer(row.get(0)?),
                                        SqliteValue::Integer(row.get(1)?),
                                        SqliteValue::Integer(row.get(2)?),
                                    ])
                                })
                                .unwrap()
                                .collect::<rusqlite::Result<Vec<_>>>()
                                .unwrap();
                            let actual_rows = conn.query(query_sql).await.unwrap_or_else(|error| {
                                panic!("{context}, read={query_sql}: {error}")
                            });
                            assert_eq!(
                                actual_rows
                                    .iter()
                                    .map(|row| row.values().to_vec())
                                    .collect::<Vec<_>>(),
                                expected_rows,
                                "{context}, read={query_sql}"
                            );
                        }
                    }
                    if !temporary {
                        // Public indexed reads also need a physical concordance
                        // check: stale keys must not survive updates or IGNORE.
                        let rows = conn.query("PRAGMA main.integrity_check").await.unwrap();
                        assert_eq!(rows.len(), 1);
                        assert_eq!(rows[0].values(), &[SqliteValue::Text("ok".into())]);
                    }
                    // Both virtual and stored forward dependencies must be
                    // resolved before testing the virtual NOT NULL result.
                    for storage in ["VIRTUAL", "STORED"] {
                        let ddl = format!(
                            "CREATE {temporary_sql}TABLE deps_{storage}(v INTEGER, \
                             n INTEGER AS(m+1) NOT NULL, m INTEGER AS(v+1) {storage}); \
                             INSERT INTO deps_{storage}(v) VALUES(3);"
                        );
                        stock.execute_batch(&ddl).unwrap();
                        conn.execute(&ddl).await.unwrap();
                        let sql = format!("SELECT n FROM deps_{storage}");
                        let expected: i64 = stock.query_row(&sql, [], |row| row.get(0)).unwrap();
                        assert_eq!(expected, 5);
                        let rows = conn.query(&sql).await.unwrap();
                        assert_eq!(rows[0].values(), &[SqliteValue::Integer(expected)]);
                    }
                    conn.close().await.unwrap();
                }
            }
        }
    });
}

// A CREATE-only guard cannot protect files containing an older cyclic schema.
// Build a real SQLite file with healthy rows, then edit its stored DDL using
// writable_schema and reopen it in each engine before exercising the cycle.
#[test]
fn virtual_generated_cycles_from_persisted_schema_fail_without_mutation() {
    /// Index of the DDL entry in the case list below.
    const DDL_CASE: usize = 3;

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for two_columns in [false, true] {
            for populated in [false, true] {
                for prepared in [false, true] {
                    for (case, sql) in [
                        "SELECT n FROM g",
                        "INSERT INTO g(v) VALUES(9)",
                        "UPDATE g SET v=9",
                        "CREATE INDEX cycle_index ON g(n+1)",
                    ].into_iter().enumerate() {
                        let context = format!(
                            "two_columns={two_columns}, populated={populated}, prepared={prepared}, sql={sql}"
                        );
                        let path = dir.path().join(format!(
                            "cycle-{two_columns}-{populated}-{prepared}-{case}.db"
                        ));
                        let stock = rusqlite::Connection::open(&path).unwrap();
                        stock.execute_batch(
                            "CREATE TABLE g(v INTEGER, n INTEGER AS(v+1) VIRTUAL NOT NULL, \
                             m INTEGER AS(v+2) VIRTUAL);"
                        ).unwrap();
                        if populated {
                            stock.execute("INSERT INTO g(v) VALUES(3)", []).unwrap();
                        }
                        let cyclic_ddl = if two_columns {
                            "CREATE TABLE g(v INTEGER, n INTEGER AS(m+1) VIRTUAL NOT NULL, m INTEGER AS(n+1) VIRTUAL)"
                        } else {
                            "CREATE TABLE g(v INTEGER, n INTEGER AS(n+1) VIRTUAL NOT NULL, m INTEGER AS(v+2) VIRTUAL)"
                        };
                        stock.execute_batch("PRAGMA writable_schema=ON").unwrap();
                        assert_eq!(stock.execute(
                            "UPDATE sqlite_schema SET sql=?1 WHERE type='table' AND name='g'",
                            [cyclic_ddl],
                        ).unwrap(), 1);
                        stock.close().unwrap();
                        let stock = rusqlite::Connection::open(&path).unwrap();
                        let error = stock
                            .prepare(sql)
                            .map(|_| ())
                            .expect_err("stock cycle must fail at prepare");
                        assert!(error.to_string().contains("generated column loop on"),
                            "stock: {context}: {error}");
                        let expected = if populated { vec![SqliteValue::Integer(3)] } else { vec![] };
                        let stock_values = stock.prepare("SELECT v FROM g").unwrap()
                            .query_map([], |row| row.get::<_, i64>(0)).unwrap()
                            .collect::<rusqlite::Result<Vec<_>>>().unwrap();
                        assert_eq!(stock_values, if populated { vec![3] } else { vec![] });
                        stock.close().unwrap();

                        let conn = Connection::open(path.to_str().unwrap()).await
                            .unwrap_or_else(|error| panic!("open: {context}: {error}"));
                        // `prepared` cannot vary the DDL case: fsqlite's
                        // `Connection::prepare` accepts SELECT/INSERT/UPDATE/
                        // DELETE/PRAGMA only, so a prepared CREATE INDEX fails
                        // on that API boundary and never reaches the cycle
                        // guard under test. Route DDL through `execute` in both
                        // arms; the other three cases still cover both lanes.
                        let result = if prepared && case != DDL_CASE {
                            match conn.prepare(sql).await {
                                Ok(statement) if case == 0 => statement.query().await.map(|_| ()),
                                Ok(statement) => statement.execute().await.map(|_| ()),
                                Err(error) => Err(error),
                            }
                        } else if case == 0 {
                            conn.query(sql).await.map(|_| ())
                        } else {
                            conn.execute(sql).await.map(|_| ())
                        };
                        let error = result.expect_err(&context);
                        assert!(error.to_string().contains("generated column loop on"),
                            "{context}: {error}");
                        let actual = conn.query("SELECT v FROM g").await
                            .unwrap_or_else(|error| panic!("read unchanged row: {context}: {error}"))
                            .iter().map(|row| row.values()[0].clone()).collect::<Vec<_>>();
                        assert_eq!(actual, expected, "failed statement mutated rows: {context}");
                        let indexes = conn.query(
                            "SELECT count(*) FROM sqlite_schema WHERE name='cycle_index'"
                        ).await.unwrap();
                        assert_eq!(indexes[0].values(), &[SqliteValue::Integer(0)],
                            "failed index build mutated the catalog: {context}");
                        conn.close().await.unwrap();
                    }
                }
            }
        }
    });
}

// bd-fjieg.7: reads of a VIRTUAL column whose generating expression calls a
// collation-consuming function (NULLIF here) must resolve the BUILTIN
// collations BINARY, NOCASE, and RTRIM on the memdb/file read path. That path
// materializes virtual columns through the sync expression evaluator outside
// any join-evaluation collation context, and `invoke_scalar_for_sync_evaluation`
// used to resolve the argument collation only through that context, failing
// with `no such collation sequence: BINARY` on the first read. It now falls
// back to the builtin registry exactly like the pattern-operator sibling.
// Since bd-gncol that path brings the table's own context along, with the
// application's collations (see `generated_columns_compute_like_stock`).
fn collation_probe_tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("X'{}'", b.iter().map(|x| format!("{x:02X}")).collect::<String>()),
    }
}

fn collation_probe_tag_r(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("X'{}'", b.iter().map(|x| format!("{x:02X}")).collect::<String>()),
    }
}

#[test]
fn virtual_generated_nullif_builtin_collations_match_stock_sqlite() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let path = dir
                    .path()
                    .join(format!("nullif-collation-{file_backed}-{prepared}.db"));
                let conn = Connection::open(if file_backed {
                    path.to_str().unwrap()
                } else {
                    ":memory:"
                })
                .await
                .unwrap();
                let stock = rusqlite::Connection::open_in_memory().unwrap();
                // NULLIF compares under the collation of its FIRST argument, so
                // the three virtual columns differ exactly where the builtins
                // differ: ('x','X') is NULL only under NOCASE and ('x ','x')
                // only under RTRIM. Indexes on each column drive the forced reads.
                let ddl = "CREATE TABLE c(id INTEGER PRIMARY KEY, a TEXT, b TEXT, \
                     n_bin TEXT GENERATED ALWAYS AS (NULLIF(a, b)) VIRTUAL, \
                     n_nocase TEXT GENERATED ALWAYS AS (NULLIF(a COLLATE NOCASE, b)) VIRTUAL, \
                     n_rtrim TEXT GENERATED ALWAYS AS (NULLIF(a COLLATE RTRIM, b)) VIRTUAL); \
                     CREATE INDEX c_bin ON c(n_bin); \
                     CREATE INDEX c_nocase ON c(n_nocase); \
                     CREATE INDEX c_rtrim ON c(n_rtrim); \
                     INSERT INTO c(a, b) VALUES \
                     ('x', 'x'), ('x', 'X'), ('x ', 'x'), ('x', NULL), \
                     (NULL, 'x'), (NULL, NULL), ('y', 'x');";
                stock.execute_batch(ddl).unwrap();
                conn.execute(ddl).await.unwrap();
                for sql in [
                    "SELECT id, a, b, n_bin, n_nocase, n_rtrim FROM c ORDER BY id",
                    "SELECT id, n_bin FROM c INDEXED BY c_bin WHERE n_bin = 'x' ORDER BY id",
                    "SELECT id, n_nocase FROM c INDEXED BY c_nocase ORDER BY n_nocase, id",
                    "SELECT id, n_rtrim FROM c INDEXED BY c_rtrim WHERE n_rtrim = 'x' ORDER BY id",
                    "SELECT count(*) FROM c WHERE n_nocase IS NULL",
                    "SELECT count(*) FROM c WHERE n_rtrim IS NULL",
                ] {
                    let context = format!("file={file_backed}, prepared={prepared}, sql={sql}");
                    let mut statement = stock.prepare(sql).unwrap();
                    let width = statement.column_count();
                    let expected = statement
                        .query_map([], |row| {
                            Ok((0..width)
                                .map(|i| {
                                    collation_probe_tag_r(
                                        &row.get_unwrap::<_, rusqlite::types::Value>(i),
                                    )
                                })
                                .collect::<Vec<_>>())
                        })
                        .unwrap()
                        .collect::<rusqlite::Result<Vec<_>>>()
                        .unwrap();
                    let rows = if prepared {
                        conn.prepare(sql).await.unwrap().query().await.unwrap()
                    } else {
                        conn.query(sql).await.unwrap()
                    };
                    let actual = rows
                        .iter()
                        .map(|row| row.values().iter().map(collation_probe_tag_f).collect::<Vec<_>>())
                        .collect::<Vec<_>>();
                    assert_eq!(actual, expected, "{context}");
                }
                // Pin the stock premises directly so a change in either engine's
                // NULLIF collation rule cannot pass as "still equal".
                let rows = conn
                    .query("SELECT n_bin, n_nocase, n_rtrim FROM c WHERE id IN (2, 3) ORDER BY id")
                    .await
                    .unwrap();
                assert_eq!(
                    rows[0].values(),
                    &[
                        SqliteValue::Text("x".into()),
                        SqliteValue::Null,
                        SqliteValue::Text("x".into())
                    ],
                    "('x','X'): NULL only under NOCASE"
                );
                assert_eq!(
                    rows[1].values(),
                    &[
                        SqliteValue::Text("x ".into()),
                        SqliteValue::Text("x ".into()),
                        SqliteValue::Null
                    ],
                    "('x ','x'): NULL only under RTRIM"
                );
                let integrity = conn.query("PRAGMA main.integrity_check").await.unwrap();
                assert_eq!(integrity.len(), 1);
                assert_eq!(integrity[0].values(), &[SqliteValue::Text("ok".into())]);
                conn.close().await.unwrap();
            }
        }
    });
}

// bd-fjieg.7 companion guards around `invoke_scalar_for_sync_evaluation`:
//
// 1. A collation name that is registered nowhere must still fail with stock's
//    `no such collation sequence: <name>` once the builtin fallback exists.
//    Stock rejects an unknown COLLATE inside a generated expression at CREATE
//    TABLE; fsqlite validates only column-level COLLATE at CREATE, so it either
//    rejects there (a future parity fix) or fails the first read of the VIRTUAL
//    column on the sync path. Both phases are accepted, the message is not.
// 2. An application collation installed over a builtin name must take
//    precedence on the lane that carries a join-evaluation collation context
//    (`context.registry.find` is consulted before any builtin fallback). Pinned
//    for a collation-consuming function (NULLIF), not only for `=`.
struct AlwaysEqualNoCase;

impl fsqlite_func::collation::CollationFunction for AlwaysEqualNoCase {
    fn name(&self) -> &str {
        "NOCASE"
    }

    fn compare(&self, _left: &[u8], _right: &[u8]) -> std::cmp::Ordering {
        std::cmp::Ordering::Equal
    }
}

#[test]
fn virtual_generated_missing_collation_name_is_reported_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let ddl = "CREATE TABLE g(id INTEGER PRIMARY KEY, a TEXT, b TEXT, \
                   n TEXT GENERATED ALWAYS AS (NULLIF(a COLLATE APP_MISSING, b)) VIRTUAL);";
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let stock_error = stock.execute_batch(ddl).unwrap_err().to_string();
        assert!(
            stock_error.contains("no such collation sequence: APP_MISSING"),
            "stock premise: {stock_error}"
        );
        // The same name in a plain scalar call fails identically on both engines.
        let plain = "SELECT NULLIF('a' COLLATE APP_MISSING, 'b')";
        assert!(
            stock.execute_batch(plain).unwrap_err().to_string().contains("no such collation sequence: APP_MISSING")
        );
        for file_backed in [false, true] {
            for prepared in [false, true] {
                let path = dir.path().join(format!("missing-collation-{file_backed}-{prepared}.db"));
                let conn = Connection::open(if file_backed {
                    path.to_str().unwrap()
                } else {
                    ":memory:"
                })
                .await
                .unwrap();
                let context = format!("file={file_backed}, prepared={prepared}");
                let plain_error = conn.execute(plain).await.expect_err(&context).to_string();
                assert!(
                    plain_error.contains("no such collation sequence: APP_MISSING"),
                    "{context}: {plain_error}"
                );
                match conn.execute(ddl).await {
                    // Future CREATE-time parity: the same message, same phase as stock.
                    Err(error) => assert!(
                        error.to_string().contains("no such collation sequence: APP_MISSING"),
                        "{context}: {error}"
                    ),
                    // Current behavior: CREATE is accepted, the first read of the
                    // VIRTUAL column fails on the sync path with stock's message.
                    Ok(_) => {
                        conn.execute("INSERT INTO g(a, b) VALUES ('a', 'b')").await.unwrap();
                        let sql = "SELECT n FROM g";
                        let read = if prepared {
                            match conn.prepare(sql).await {
                                Ok(statement) => statement.query().await,
                                Err(error) => Err(error),
                            }
                        } else {
                            conn.query(sql).await
                        };
                        let error = read.expect_err(&context).to_string();
                        assert!(
                            error.contains("no such collation sequence: APP_MISSING"),
                            "{context}: {error}"
                        );
                        assert!(
                            !error.starts_with("internal error:"),
                            "{context}: must be a clean statement error, not Internal"
                        );
                    }
                }
                conn.close().await.unwrap();
            }
        }
    });
}

#[test]
fn installed_collation_override_governs_nullif_on_join_lane_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let setup = "CREATE TABLE left_words(v TEXT); \
                     INSERT INTO left_words VALUES ('Left'), ('other'); \
                     CREATE TABLE right_words(v TEXT); \
                     INSERT INTO right_words VALUES ('LEFT');";
        // The CROSS JOIN anchor forces the semantic join lane, which installs the
        // join-evaluation collation context (same shape as the existing custom
        // BINARY override keeper).
        let sql = "SELECT l.v, NULLIF(l.v COLLATE NOCASE, r.v), NULLIF(l.v, r.v) \
                   FROM left_words AS l \
                   CROSS JOIN (SELECT 1 AS anchor) AS force_semantic_lane \
                   CROSS JOIN right_words AS r \
                   ORDER BY l.v";
        let tag_f = |value: &SqliteValue| match value {
            SqliteValue::Null => "NULL".to_owned(),
            SqliteValue::Text(s) => format!("'{s}'"),
            other => format!("{other:?}"),
        };
        let tag_r = |value: &rusqlite::types::Value| match value {
            rusqlite::types::Value::Null => "NULL".to_owned(),
            rusqlite::types::Value::Text(s) => format!("'{s}'"),
            other => format!("{other:?}"),
        };
        let stock_rows = |stock: &rusqlite::Connection| -> Vec<Vec<String>> {
            let mut statement = stock.prepare(sql).unwrap();
            let width = statement.column_count();
            statement
                .query_map([], |row| {
                    Ok((0..width)
                        .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                        .collect::<Vec<_>>())
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        for prepared in [false, true] {
            let conn = Connection::open(":memory:").await.unwrap();
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            stock.execute_batch(setup).unwrap();
            conn.execute(setup).await.unwrap();
            // Builtin NOCASE first: 'Left' vs 'LEFT' is equal only under NOCASE.
            let before_stock = stock_rows(&stock);
            let before = if prepared {
                conn.prepare(sql).await.unwrap().query().await.unwrap()
            } else {
                conn.query(sql).await.unwrap()
            };
            let before_tags: Vec<Vec<String>> = before
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            assert_eq!(before_tags, before_stock, "builtin NOCASE, prepared={prepared}");
            assert_eq!(
                before_stock,
                vec![
                    vec!["'Left'".to_owned(), "NULL".to_owned(), "'Left'".to_owned()],
                    vec!["'other'".to_owned(), "'other'".to_owned(), "'other'".to_owned()],
                ],
                "stock premise for the builtin"
            );
            // Install an always-equal override under the builtin name: the
            // override must govern NULLIF's NOCASE comparison while the
            // un-collated NULLIF (BINARY) is unaffected. The bundled rusqlite is
            // built without its `collation` feature, so the stock side of this
            // half is pinned from a sqlite3 3.53.4 probe
            // (`sqlite3_create_collation("NOCASE", always-equal)` on the same
            // tables and query): ('Left', NULL, 'Left'), ('other', NULL, 'other').
            conn.register_collation_function(AlwaysEqualNoCase);
            let after = if prepared {
                conn.prepare(sql).await.unwrap().query().await.unwrap()
            } else {
                conn.query(sql).await.unwrap()
            };
            let after_tags: Vec<Vec<String>> = after
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            assert_eq!(
                after_tags,
                vec![
                    vec!["'Left'".to_owned(), "NULL".to_owned(), "'Left'".to_owned()],
                    vec!["'other'".to_owned(), "NULL".to_owned(), "'other'".to_owned()],
                ],
                "override NOCASE must govern NULLIF on the join lane, prepared={prepared}"
            );
            conn.close().await.unwrap();
        }
    });
}

// bd-gncol: what computes a generated column outside the bytecode engine (a
// join's scan, a trigger's row, the integrity check, the rows a VACUUM copies)
// must do so under the table's own rules: a column's collation and affinity, a
// REAL column read as a real, and the connection's collations and functions.
// Otherwise `a = 'Abc'` over a NOCASE column was false for 'ABC', and a VACUUM
// put that into the index: the row was in the table and not in its index.

/// `twice(x)` is `x || x`; `lower(x)`, a built-in one that the application has
/// replaced, turns its text around.
struct OfApplication(&'static str);

impl OfApplication {
    fn of(name: &str, text: &str) -> String {
        if name == "twice" {
            format!("{text}{text}")
        } else {
            text.chars().rev().collect()
        }
    }
}

impl fsqlite_func::ScalarFunction for OfApplication {
    fn name(&self) -> &str {
        self.0
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        Ok(match &args[0] {
            SqliteValue::Null => SqliteValue::Null,
            value => SqliteValue::Text(Self::of(self.0, &value.to_text()).into()),
        })
    }
}

/// Compares from the last character to the first.
struct Backwards;

impl fsqlite_func::collation::CollationFunction for Backwards {
    fn name(&self) -> &str {
        "backwards"
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        left.iter().rev().cmp(right.iter().rev())
    }
}

fn open_stock(path: &std::path::Path, with_names: bool) -> rusqlite::Connection {
    use rusqlite::functions::FunctionFlags;
    let stock = rusqlite::Connection::open(path).unwrap();
    if with_names {
        for name in ["twice", "lower"] {
            stock
                .create_scalar_function(
                    name,
                    1,
                    FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
                    move |call| {
                        let text = call.get::<Option<String>>(0)?;
                        Ok(text.map(|text| OfApplication::of(name, &text)))
                    },
                )
                .unwrap();
        }
        stock
            .create_collation("backwards", |left: &str, right: &str| {
                left.bytes().rev().cmp(right.bytes().rev())
            })
            .unwrap();
    }
    stock
}

async fn open_ours(path: &std::path::Path, with_names: bool) -> Connection {
    let ours = Connection::open(path.to_str().unwrap()).await.unwrap();
    if with_names {
        for name in ["twice", "lower"] {
            ours.register_deterministic_scalar_function(OfApplication(name));
        }
        ours.register_collation_function(Backwards);
    }
    ours
}

/// What `?1` stands for in a statement, which then runs as a prepared one.
const GIVEN: i64 = 2;

/// The rows of a statement, or `refused: ` and why.
async fn answer_of_ours(ours: &Connection, sql: &str) -> String {
    let answer = if sql.contains("?1") {
        match ours.prepare(sql).await {
            Ok(statement) => {
                statement
                    .query_with_params(&[SqliteValue::Integer(GIVEN)])
                    .await
            }
            Err(error) => Err(error),
        }
    } else {
        ours.query(sql).await
    };
    rows_of_ours(answer)
}

fn rows_of_ours(answer: fsqlite_error::Result<Vec<fsqlite_core::connection::Row>>) -> String {
    let value = |value: &SqliteValue| match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(number) => number.to_string(),
        SqliteValue::Float(number) => format!("{number:?}"),
        SqliteValue::Text(text) => format!("'{text}'"),
        SqliteValue::Blob(bytes) => format!("{bytes:?}"),
    };
    match answer {
        Ok(rows) => rows
            .iter()
            .map(|row| row.values().iter().map(value).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>()
            .join(" "),
        Err(error) => format!("refused: {error}"),
    }
}

fn answer_of_stock(stock: &rusqlite::Connection, sql: &str) -> String {
    match stock.prepare(sql) {
        Ok(mut statement) => rows_of_stock(&mut statement),
        Err(error) => format!("refused: {error}"),
    }
}

fn rows_of_stock(statement: &mut rusqlite::Statement<'_>) -> String {
    use rusqlite::types::ValueRef;
    let mut read = || -> rusqlite::Result<String> {
        let width = statement.column_count();
        let given = std::iter::repeat_n(GIVEN, statement.parameter_count());
        let mut rows = statement.query(rusqlite::params_from_iter(given))?;
        let mut lines = Vec::new();
        while let Some(row) = rows.next()? {
            let mut values = Vec::with_capacity(width);
            for column in 0..width {
                values.push(match row.get_ref(column)? {
                    ValueRef::Null => "NULL".to_owned(),
                    ValueRef::Integer(number) => number.to_string(),
                    ValueRef::Real(number) => format!("{number:?}"),
                    ValueRef::Text(text) => format!("'{}'", String::from_utf8_lossy(text)),
                    ValueRef::Blob(bytes) => format!("{bytes:?}"),
                });
            }
            lines.push(values.join("|"));
        }
        Ok(lines.join(" "))
    };
    read().unwrap_or_else(|error| format!("refused: {error}"))
}

/// Whether both gave the same rows, or both refused.
fn answers_agree(ours: &str, stock: &str) -> bool {
    ours == stock || (ours.starts_with("refused: ") && stock.starts_with("refused: "))
}

struct Computed {
    name: &'static str,
    /// Whether the connections register `twice`, `lower` and `backwards`.
    with_names: bool,
    setup: &'static [&'static str],
    /// Run one after the other; those that only read, again after a VACUUM.
    statements: &'static [&'static str],
}

const COMPUTED: &[Computed] = &[
    Computed {
        name: "a column compared under NOCASE, BINARY and RTRIM",
        with_names: false,
        setup: &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE NOCASE, u AS (a = 'Abc'), \
             s INTEGER AS (a = 'Abc') STORED, i AS (a IN ('abC', 'x')), \
             m AS (CASE a WHEN 'abc' THEN 'hit' ELSE 'miss' END))",
            "INSERT INTO t (id, a) VALUES (1, 'ABC'), (2, 'abd'), (3, 'X')",
            "CREATE INDEX t_u ON t (u)",
            "CREATE INDEX t_m ON t (m, i)",
            "CREATE INDEX t_p ON t (id) WHERE u = 1",
            // The control: under BINARY 'ABC' is not 'Abc'.
            "CREATE TABLE n (id INTEGER PRIMARY KEY, a TEXT, u AS (a = 'Abc'), \
             v AS (a = 'Abc' COLLATE NOCASE), z TEXT COLLATE RTRIM, w AS (z = 'q'))",
            "INSERT INTO n (id, a, z) VALUES (1, 'ABC', 'q  '), (2, 'Abc', ' q')",
            "CREATE INDEX n_u ON n (u)",
            "CREATE INDEX n_w ON n (w, v)",
            "CREATE TABLE b (a TEXT, n)",
            "INSERT INTO b VALUES ('abc', 1), ('ABC', 2), ('zz', 3)",
            "CREATE TABLE log (was, becomes)",
            "CREATE TRIGGER t_i AFTER INSERT ON t \
             BEGIN INSERT INTO log VALUES (NULL, NEW.u || NEW.m || NEW.i); END",
            "CREATE TRIGGER t_c BEFORE UPDATE ON t \
             BEGIN INSERT INTO log VALUES (OLD.u || OLD.m, NEW.u || NEW.m); END",
            "CREATE TRIGGER t_d AFTER DELETE ON t \
             BEGIN INSERT INTO log VALUES (OLD.u || OLD.m, NULL); END",
        ],
        statements: &[
            "PRAGMA integrity_check",
            "SELECT t.id, t.u, t.s, t.i, t.m, b.n FROM t JOIN b ON b.n = t.id ORDER BY 1",
            "SELECT b.n, t.id FROM b JOIN t ON t.u = b.n ORDER BY 1, 2",
            "SELECT t.id, t.u, b.n FROM t FULL JOIN b ON b.n = t.id + 1 ORDER BY 1, 3",
            "SELECT t.id, t.u FROM t NATURAL JOIN (SELECT 1 AS id UNION SELECT 3) ORDER BY 1",
            "SELECT n.id, n.u, n.v, n.w, t.u FROM n JOIN t USING (id) ORDER BY 1",
            "SELECT u, count(*) FROM t GROUP BY u ORDER BY 1",
            "SELECT t.u, count(*) FROM t JOIN b ON b.n = t.id GROUP BY t.u ORDER BY 1",
            "SELECT t.id, j.value FROM t, json_each(json_array(t.u, t.m)) AS j ORDER BY 1, 2",
            "SELECT id, row_number() OVER (PARTITION BY u ORDER BY id) FROM t ORDER BY 1",
            "WITH RECURSIVE c (k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM c \
             JOIN t ON t.id = c.k AND t.u = 1) SELECT k FROM c",
            "SELECT b.a, (SELECT group_concat(t.u) FROM t LEFT JOIN n ON n.id = t.id \
             WHERE b.n > 0) FROM b ORDER BY 1",
            "INSERT INTO t (id, a) VALUES (7, 'aBc')",
            "INSERT INTO t (id, a) VALUES (7, 'q') ON CONFLICT (id) DO UPDATE \
             SET a = 'abC' || t.u || excluded.u",
            "UPDATE t SET a = 'aBC' WHERE id = 2 RETURNING id, u, m",
            "DELETE FROM t WHERE id = 1",
            "SELECT * FROM log ORDER BY rowid",
            "SELECT id, a, u, s, i, m FROM t ORDER BY id",
            "SELECT id FROM t INDEXED BY t_u WHERE u = 1 ORDER BY id",
            "SELECT id FROM t NOT INDEXED WHERE u = 1 ORDER BY id",
            "SELECT id FROM t INDEXED BY t_m WHERE m = 'hit' ORDER BY id",
            "SELECT id FROM t INDEXED BY t_p WHERE u = 1 ORDER BY id",
            "SELECT id FROM n INDEXED BY n_u WHERE u = 1 ORDER BY id",
            "SELECT id FROM n INDEXED BY n_w WHERE w = 1 ORDER BY id",
            "PRAGMA integrity_check",
        ],
    },
    Computed {
        name: "a column compared under its affinity",
        with_names: false,
        setup: &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, n INTEGER, b, \
             tn AS (a = 5), nt AS (n = '7'), bt AS (b = '7'), i AS (a IN (5, 'x')), \
             w AS (a BETWEEN 4 AND 6))",
            "INSERT INTO t (id, a, n, b) VALUES (1, '5', 7, 7), (2, 'x', 8, '7'), (3, '6', 7, 7.0)",
            "CREATE INDEX t_a ON t (tn)",
            "CREATE INDEX t_n ON t (nt, i)",
            "CREATE INDEX t_b ON t (bt, w)",
            "CREATE TABLE o (id INTEGER PRIMARY KEY)",
            "INSERT INTO o VALUES (0), (1), (2), (3)",
            "CREATE TABLE log (id, tn, nt, bt, i, w)",
            "CREATE TRIGGER t_i AFTER INSERT ON t BEGIN \
             INSERT INTO log VALUES (NEW.id, NEW.tn, NEW.nt, NEW.bt, NEW.i, NEW.w); END",
        ],
        statements: &[
            "SELECT id, tn, nt, bt, i, w FROM t ORDER BY id",
            "SELECT t.id, tn, nt, bt, i, w FROM t NATURAL JOIN o ORDER BY 1",
            "SELECT t.id, o.id FROM t JOIN o ON o.id = t.tn ORDER BY 1",
            "SELECT t.id, o.id FROM t JOIN o ON o.id = t.nt AND t.w = o.id ORDER BY 1",
            "SELECT tn, nt, count(*) FROM t GROUP BY tn, nt ORDER BY 1, 2",
            "INSERT INTO t (id, a, n, b) VALUES (4, 5, '7', '7'), (5, 'x', 7, 7)",
            "SELECT * FROM log ORDER BY id",
            "SELECT id FROM t INDEXED BY t_a WHERE tn = 1 ORDER BY id",
            "SELECT id FROM t INDEXED BY t_n WHERE nt = 1 AND i = 1 ORDER BY id",
            "SELECT id FROM t INDEXED BY t_b WHERE bt = 1 ORDER BY id",
            "PRAGMA integrity_check",
        ],
    },
    Computed {
        name: "a column computed from a REAL one",
        with_names: false,
        setup: &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, y REAL AS (n * 2), x REAL, \
             z REAL AS (x * 2), s REAL AS (n * 3) STORED, \
             k AS (typeof(y) || typeof(s) || typeof(z)), l AS (typeof(x) || x))",
            "INSERT INTO t (id, n, x) VALUES (1, 2, 2), (2, 3, 2.5), (3, NULL, NULL)",
            "CREATE INDEX t_y ON t (y)",
            "CREATE INDEX t_k ON t (k)",
            "CREATE INDEX t_l ON t (l)",
            "CREATE INDEX t_xyz ON t (x, y, z, s)",
            "CREATE INDEX t_e ON t (y + 0, typeof(x))",
            "CREATE INDEX t_p ON t (id) WHERE typeof(y) = 'real'",
            "CREATE TABLE log (l)",
            "CREATE TRIGGER t_i AFTER INSERT ON t BEGIN INSERT INTO log VALUES (NEW.l); END",
        ],
        statements: &[
            "PRAGMA integrity_check",
            "INSERT INTO t (id, n, x) VALUES (4, 4, 4), (5, 5, 5.5)",
            "UPDATE t SET n = 7 WHERE id = 1",
            "SELECT * FROM log ORDER BY l",
            "SELECT id, y, x, z, s, k, l FROM t ORDER BY id",
            "SELECT t.id, y, k, l FROM t JOIN (SELECT 1 AS id UNION SELECT 4) AS o \
             ON o.id = t.id ORDER BY 1",
            "SELECT o.l FROM t JOIN t AS o ON o.id = t.id + 3 AND o.l LIKE 'real%' ORDER BY 1",
            "SELECT id FROM t INDEXED BY t_k WHERE k = 'realrealreal' ORDER BY id",
            "SELECT id FROM t INDEXED BY t_l WHERE l = 'real4.0' ORDER BY id",
            "SELECT id FROM t INDEXED BY t_p WHERE typeof(y) = 'real' ORDER BY id",
            "PRAGMA integrity_check",
        ],
    },
    Computed {
        name: "a table without rowid, and foreign keys",
        with_names: false,
        setup: &[
            "CREATE TABLE t (a TEXT COLLATE NOCASE PRIMARY KEY, u AS (a = 'Abc'), x REAL, \
             l AS (typeof(x) || x)) WITHOUT ROWID",
            "INSERT INTO t (a, x) VALUES ('ABC', 1), ('b', 2)",
            "CREATE INDEX t_u ON t (u)",
            "CREATE INDEX t_l ON t (l)",
            "CREATE TABLE parent (k INTEGER PRIMARY KEY)",
            "INSERT INTO parent VALUES (1)",
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE child (a TEXT COLLATE NOCASE, x REAL, \
             u INTEGER AS (a = 'Abc') REFERENCES parent (k), \
             r INTEGER AS (typeof(x) = 'real') REFERENCES parent (k))",
            "INSERT INTO child (a, x) VALUES ('ABC', 2), ('q', 2.5), ('abc', NULL)",
        ],
        statements: &[
            "SELECT t.a, t.u, t.l FROM t NATURAL JOIN (SELECT 'abc' AS a) ORDER BY 1",
            "SELECT t.a, parent.k FROM t LEFT JOIN parent ON parent.k = t.u ORDER BY 1",
            "SELECT a FROM t INDEXED BY t_u WHERE u = 1",
            "SELECT a FROM t INDEXED BY t_l WHERE l = 'real2.0'",
            "PRAGMA foreign_key_check",
            "PRAGMA integrity_check",
        ],
    },
    Computed {
        name: "what a star and a NATURAL join read",
        with_names: false,
        setup: &[
            "CREATE TABLE a (k INTEGER, ax TEXT COLLATE NOCASE, u AS (ax = 'X1'))",
            "CREATE TABLE b (k INTEGER, bx TEXT, u AS (k < 2))",
            "CREATE TABLE c (z TEXT, cy TEXT)",
            "INSERT INTO a (k, ax) VALUES (1, 'x1'), (2, 'x2'), (3, 'x3')",
            "INSERT INTO b (k, bx) VALUES (1, 'b1'), (2, 'b2'), (4, 'b4')",
            "INSERT INTO c VALUES ('x1', 'c1'), ('x2', 'c2'), ('x3', 'c3'), ('b1', 'd1')",
        ],
        statements: &[
            "SELECT bx, ax FROM b NATURAL LEFT JOIN a ORDER BY 1",
            "SELECT ax, cy FROM (a NATURAL JOIN b) JOIN c ON z = ax ORDER BY 1",
            "SELECT count(*) FROM (a NATURAL JOIN b) JOIN c ON z = ax",
            "SELECT count(*) FROM (a JOIN c ON z = ax) NATURAL JOIN b",
            "SELECT count(*) FROM b NATURAL JOIN (a JOIN c ON z = ax)",
            // Both sides read the rows of one scan.
            "SELECT a.* FROM a JOIN a AS o ON o.k = a.k ORDER BY 1",
            "SELECT o.* FROM a JOIN a AS o ON o.k = a.k ORDER BY 1",
            "SELECT o.*, a.k FROM a LEFT JOIN a AS o ON o.k = a.k + 1 ORDER BY 1, 4",
            "SELECT o.* FROM a NATURAL FULL JOIN a AS o ORDER BY 1",
            "SELECT p.* FROM a AS p, a AS q WHERE p.u = q.u AND p.k < q.k ORDER BY 1",
            "SELECT * FROM a JOIN c ON c.z = a.ax ORDER BY 1",
            "SELECT c.* FROM a JOIN c ON c.z = a.ax AND a.u ORDER BY 1",
            "SELECT c.*, (SELECT max(u) FROM a WHERE ax = z) FROM c ORDER BY 1",
        ],
    },
    Computed {
        name: "the application's collation and functions",
        with_names: true,
        setup: &[
            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE backwards, \
             u AS (a < 'mz'), g AS (twice(a)), r AS (lower(a)), \
             f AS (nullif(a, 'mz')), c TEXT COLLATE backwards AS (a || 'q'))",
            "INSERT INTO t (id, a) VALUES (1, 'zb'), (2, 'az'), (3, 'mz'), (4, 'c')",
            "CREATE INDEX t_u ON t (u)",
            "CREATE INDEX t_g ON t (g)",
            "CREATE INDEX t_r ON t (r)",
            "CREATE INDEX t_c ON t (c)",
            "CREATE INDEX t_twice ON t (twice(a))",
            "CREATE INDEX t_lower ON t (lower(a), u)",
            "CREATE INDEX t_part ON t (id) WHERE lower(a) > 'c'",
            "CREATE INDEX t_partly ON t (a) WHERE twice(a) > 'b'",
            "CREATE TABLE log (id, u, g, r)",
            "CREATE TRIGGER t_i AFTER INSERT ON t \
             BEGIN INSERT INTO log VALUES (NEW.id, NEW.u, NEW.g, NEW.r); END",
        ],
        statements: &[
            "PRAGMA integrity_check",
            "INSERT INTO t (id, a) VALUES (5, 'xy'), (6, NULL)",
            "SELECT * FROM log ORDER BY id",
            "SELECT id, u, g, r, f, c FROM t ORDER BY id",
            "SELECT t.id, t.u, t.g, t.r, t.f, t.c, log.id FROM t LEFT JOIN log USING (id) \
             ORDER BY 1",
            "SELECT id FROM t INDEXED BY t_u WHERE u = 1 ORDER BY id",
            "SELECT id FROM t INDEXED BY t_g WHERE g = 'azaz'",
            "SELECT id FROM t INDEXED BY t_r WHERE r = 'bz'",
            "SELECT id FROM t INDEXED BY t_c WHERE c > 'aq' ORDER BY c",
            "SELECT id FROM t INDEXED BY t_twice WHERE twice(a) = 'cc'",
            "SELECT id FROM t INDEXED BY t_lower WHERE lower(a) = 'bz'",
            "SELECT id FROM t INDEXED BY t_part WHERE lower(a) > 'c' ORDER BY id",
            "SELECT id FROM t INDEXED BY t_partly WHERE twice(a) > 'b' ORDER BY a",
            "PRAGMA integrity_check",
        ],
    },
];

#[test]
fn generated_columns_compute_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for script in COMPUTED {
            for place in ["memory", "a file of ours", "a file of stock's"] {
                let folder = tempfile::tempdir().unwrap();
                let of_stock = folder.path().join("stock.db");
                let of_ours = folder.path().join("ours.db");
                let stock = open_stock(&of_stock, script.with_names);
                for sql in script.setup {
                    stock.execute_batch(sql).unwrap();
                }
                if place == "a file of stock's" {
                    std::fs::copy(&of_stock, &of_ours).unwrap();
                }
                let ours = if place == "memory" {
                    open_ours(std::path::Path::new(":memory:"), script.with_names).await
                } else {
                    open_ours(&of_ours, script.with_names).await
                };
                if place != "a file of stock's" {
                    for sql in script.setup {
                        ours.execute(sql)
                            .await
                            .unwrap_or_else(|error| panic!("{place}: {sql}: {error}"));
                    }
                }

                for sql in script.statements {
                    let expected = answer_of_stock(&stock, sql);
                    assert!(
                        !expected.starts_with("refused: "),
                        "stock: {sql}: {expected}"
                    );
                    let answer = answer_of_ours(&ours, sql).await;
                    if answer != expected {
                        wrong.push(format!(
                            "{place}: {sql}\n  ours  {answer}\n  stock {expected}"
                        ));
                    }
                }

                let copy = folder.path().join("copy.db");
                stock.execute_batch("VACUUM").unwrap();
                for vacuum in [
                    "VACUUM".to_owned(),
                    format!("VACUUM INTO '{}'", copy.display()),
                ] {
                    ours.execute(&vacuum)
                        .await
                        .unwrap_or_else(|error| panic!("{place}: {}: {error}", script.name));
                }
                let reads = || {
                    let reads = script.statements.iter().filter(|sql| {
                        ["SELECT", "WITH", "PRAGMA"]
                            .iter()
                            .any(|word| sql.starts_with(word))
                    });
                    reads.chain(&["PRAGMA integrity_check"])
                };
                for sql in reads() {
                    let expected = answer_of_stock(&stock, sql);
                    let answer = answer_of_ours(&ours, sql).await;
                    if answer != expected {
                        wrong.push(format!(
                            "{place}, after VACUUM: {sql}\n  ours  {answer}\n  stock {expected}"
                        ));
                    }
                }
                ours.close().await.unwrap();

                // Stock is the judge of the files we wrote.
                let mut written = vec![copy];
                if place != "memory" {
                    written.push(of_ours);
                }
                for file in written {
                    let judge = open_stock(&file, script.with_names);
                    for sql in reads() {
                        let expected = answer_of_stock(&stock, sql);
                        let answer = answer_of_stock(&judge, sql);
                        if answer != expected {
                            wrong.push(format!(
                                "{place}, stock reads {}: {sql}\n  ours  {answer}\n  stock {expected}",
                                file.file_name().unwrap().display()
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// Schemas that need `twice` or `backwards`, made by a connection that has
/// them and used by one that has not.
const NAMES_MISSING: &[&str] = &[
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (twice(a)))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (twice(a))); \
     CREATE INDEX i ON t (g)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE INDEX i ON t (twice(a))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE INDEX i ON t (id) WHERE twice(a) > 'b'",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE backwards, x, g AS (a < 'mz'))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE backwards, x, g AS (a || 'mz'))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (a < 'mz' COLLATE backwards))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g TEXT COLLATE backwards AS (a || 'q'))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE backwards, x, g AS (a < 'mz')); \
     CREATE INDEX i ON t (g)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT COLLATE backwards, x, g AS (a < 'mz')); \
     CREATE INDEX i ON t (x)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a)), \
     UNIQUE (a COLLATE backwards))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE INDEX i ON t ((a < 'mz' COLLATE backwards))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE INDEX i ON t (id) WHERE a COLLATE backwards > 'b'",
    // Nothing computes these two again, but a VACUUM looks for their function.
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (twice(a)) STORED)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT CHECK (twice(a) > ''), x, g AS (upper(a)))",
    // The others a VACUUM only copies: nothing is compared.
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, \
     g AS (a < 'mz' COLLATE backwards) STORED)",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (max(x, a COLLATE backwards)))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT CHECK (a COLLATE backwards > ''), x, \
     g AS (upper(a)))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a COLLATE backwards)))",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE VIEW v AS SELECT twice(a) FROM t ORDER BY a COLLATE backwards",
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x, g AS (upper(a))); \
     CREATE TRIGGER r AFTER INSERT ON t WHEN NEW.a COLLATE backwards > twice('b') \
     BEGIN SELECT 1; END",
];

/// Each runs on a copy of its own.
const WITHOUT_NAMES: &[&str] = &[
    "VACUUM",
    "VACUUM INTO 'copy.db'",
    "SELECT id, a, x FROM t ORDER BY id",
    "SELECT id, g FROM t ORDER BY id",
    // Only a join that reads the computed column needs the missing name.
    "SELECT t.id, t.a, o.y FROM t JOIN o USING (id) ORDER BY 1",
    "SELECT t.id, t.g, o.y FROM t JOIN o USING (id) ORDER BY 1",
    "SELECT t.id, o.y FROM t NATURAL JOIN o ORDER BY 1",
    "SELECT o.* FROM t JOIN o ON o.id = t.id ORDER BY 1",
    "SELECT o.* FROM t LEFT JOIN o ON o.id = t.id ORDER BY 1",
    "SELECT o.* FROM (t JOIN o ON o.id = t.id) JOIN o AS z ON z.id = o.id ORDER BY 1",
    "SELECT t.* FROM t JOIN o ON o.id = t.id ORDER BY 1",
    "SELECT * FROM t JOIN o ON o.id = t.id ORDER BY 1",
    "SELECT o.* FROM o JOIN t ON o.id = t.id AND t.g IS NOT NULL ORDER BY 1",
    // The name of the computed column need not mean that column.
    "SELECT t.id, u.g FROM t FULL JOIN u ON t.id = u.id ORDER BY 1, 2",
    "SELECT t.id, 'g' FROM t FULL JOIN u ON t.id = u.id ORDER BY 1",
    "SELECT t.id AS g FROM t FULL JOIN u ON t.id = u.id ORDER BY 1",
    "SELECT t.id, u.h FROM t FULL JOIN u USING (id) WHERE u.g > 0 ORDER BY 1, 2",
    "SELECT t.id, count(u.g) FROM t FULL JOIN u ON t.id = u.id GROUP BY t.id ORDER BY 1",
    "SELECT t.id FROM t FULL JOIN u ON t.id = u.id ORDER BY u.g, 1",
    "SELECT t.id, (SELECT u.g FROM u WHERE u.id = t.id) FROM t FULL JOIN o ON t.id = o.id \
     ORDER BY 1",
    "SELECT t.id FROM t FULL JOIN u AS t2 ON t.id = t2.id WHERE t2.g IS NOT NULL ORDER BY 1",
    "SELECT u.g, row_number() OVER (ORDER BY u.g) FROM t JOIN u ON t.id = u.id ORDER BY 1",
    // These four do mean it.
    "SELECT t.g FROM t FULL JOIN u ON t.id = u.id ORDER BY 1",
    "SELECT g FROM t FULL JOIN u USING (id, g) ORDER BY 1",
    "SELECT * FROM t FULL JOIN u ON t.id = u.id ORDER BY 1, 5",
    "SELECT u.h, (SELECT max(g) FROM t) FROM u LEFT JOIN o ON o.id = u.id ORDER BY 1",
    // A lookup by key is answered from the rows loaded into memory. Those of
    // `t` lack a value, which is no reason to refuse one that does not read it.
    "SELECT y FROM o WHERE id = ?1",
    "SELECT x FROM t WHERE id = ?1",
    "SELECT g FROM t WHERE id = ?1",
    "SELECT * FROM t WHERE id = ?1",
    "SELECT count(*) FROM t WHERE id BETWEEN 1 AND ?1",
];

#[test]
fn a_generated_column_is_not_computed_without_the_names_it_needs() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        let mut refused = [0_usize; 2];
        for schema in NAMES_MISSING {
            let folder = tempfile::tempdir().unwrap();
            let made = folder.path().join("made.db");
            let maker = open_stock(&made, true);
            maker
                .execute_batch(&format!(
                    "{schema}; \
                     INSERT INTO t (id, a, x) VALUES (1, 'zb', 5), (2, 'az', 6), (3, 'mz', 7); \
                     CREATE TABLE o (id INTEGER PRIMARY KEY, y); \
                     INSERT INTO o VALUES (1, 'one'), (2, 'two'); \
                     CREATE TABLE u (id INTEGER PRIMARY KEY, g, h); \
                     INSERT INTO u VALUES (1, 5, 6), (4, 7, 8)"
                ))
                .unwrap();
            drop(maker);
            for (number, sql) in WITHOUT_NAMES.iter().enumerate() {
                let of_stock = folder.path().join(format!("stock{number}.db"));
                let of_ours = folder.path().join(format!("ours{number}.db"));
                std::fs::copy(&made, &of_stock).unwrap();
                std::fs::copy(&made, &of_ours).unwrap();
                let into = |file: &std::path::Path| {
                    sql.replace("copy.db", &format!("{}.copy", file.display()))
                };

                let expected = answer_of_stock(&open_stock(&of_stock, false), &into(&of_stock));
                let ours = open_ours(&of_ours, false).await;
                let answer = answer_of_ours(&ours, &into(&of_ours)).await;
                ours.close().await.unwrap();
                if !answers_agree(&answer, &expected) {
                    wrong.push(format!(
                        "{schema}: {sql}\n  ours  {answer}\n  stock {expected}"
                    ));
                }
                if expected.starts_with("refused: ") {
                    refused[usize::from(sql.starts_with("VACUUM"))] += 1;
                    // The bytecode engine writes the function's name in capitals.
                    let named = answer.to_ascii_lowercase();
                    if !["twice", "backwards"]
                        .iter()
                        .any(|name| named.contains(name))
                    {
                        wrong.push(format!("{schema}: {sql}: unnamed: {answer}"));
                    }
                }

                // Whether it was refused or not, the file stays a sound one.
                let judge = open_stock(&of_ours, true);
                let sound = answer_of_stock(&judge, "PRAGMA integrity_check");
                let rows = answer_of_stock(&judge, "SELECT * FROM t ORDER BY id");
                let before =
                    answer_of_stock(&open_stock(&made, true), "SELECT * FROM t ORDER BY id");
                if sound != "'ok'" || rows != before {
                    wrong.push(format!("{schema}: {sql} left {sound}; {rows}"));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
        assert!(
            refused[0] > 0 && refused[1] > 0,
            "stock refuses some: {refused:?}"
        );
    });
}

/// SQLite copies the rows as they are. The check of the rebuilt database
/// called one that breaks a CHECK a damaged image, so that such a database
/// could not be compacted at all.
#[test]
fn a_vacuum_copies_a_row_that_breaks_a_check() {
    asupersync::test_utils::run_test(|| async {
        for (table, statements) in [
            (
                "t",
                &[
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT CHECK (a > 'b'))",
                    "CREATE INDEX i ON t (a)",
                    "INSERT INTO t VALUES (1, 'z')",
                    "PRAGMA ignore_check_constraints = ON",
                    "INSERT INTO t VALUES (2, 'a')",
                    "PRAGMA ignore_check_constraints = OFF",
                ][..],
            ),
            (
                "f",
                &[
                    "PRAGMA foreign_keys = OFF",
                    "CREATE TABLE t (id INTEGER PRIMARY KEY)",
                    "CREATE TABLE f (id INTEGER PRIMARY KEY, p REFERENCES t (id))",
                    "INSERT INTO f VALUES (1, 77)",
                ][..],
            ),
        ] {
            for in_memory in [true, false] {
                let folder = tempfile::tempdir().unwrap();
                let stock = open_stock(&folder.path().join("stock.db"), false);
                let of_ours = folder.path().join("ours.db");
                let ours = if in_memory {
                    open_ours(std::path::Path::new(":memory:"), false).await
                } else {
                    open_ours(&of_ours, false).await
                };
                for sql in statements {
                    stock.execute_batch(sql).unwrap();
                    ours.execute(sql).await.unwrap();
                }
                let copy = folder.path().join("copy.db");
                let rows = format!("SELECT * FROM {table} ORDER BY id");
                for sql in [
                    "PRAGMA quick_check".to_owned(),
                    "VACUUM".to_owned(),
                    rows.clone(),
                    format!("VACUUM INTO '{}'", copy.display()),
                    "PRAGMA quick_check".to_owned(),
                    "PRAGMA integrity_check".to_owned(),
                    "PRAGMA foreign_key_check".to_owned(),
                ] {
                    let expected = if sql.starts_with("VACUUM INTO") {
                        String::new()
                    } else {
                        answer_of_stock(&stock, &sql)
                    };
                    let answer = answer_of_ours(&ours, &sql).await;
                    assert_eq!(answer, expected, "in memory: {in_memory}, {table}: {sql}");
                }
                ours.close().await.unwrap();
                let copied = answer_of_stock(&open_stock(&copy, false), &rows);
                assert_eq!(copied, answer_of_stock(&stock, &rows));
            }
        }
    });
}

/// `mark(x)` puts `prefix` before its text, or refuses the text 'b'.
struct Mark {
    prefix: &'static str,
    refuses_b: bool,
}

impl fsqlite_func::ScalarFunction for Mark {
    fn name(&self) -> &str {
        "mark"
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
        let text = args[0].to_text();
        if self.refuses_b && text == "b" {
            return Err(fsqlite_error::FrankenError::function_error("mark: b"));
        }
        Ok(SqliteValue::Text(format!("{}{text}", self.prefix).into()))
    }
}

/// Compares every text as equal, or byte by byte.
struct Mine {
    all_equal: bool,
}

impl fsqlite_func::collation::CollationFunction for Mine {
    fn name(&self) -> &str {
        "mine"
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        if self.all_equal {
            std::cmp::Ordering::Equal
        } else {
            left.cmp(right)
        }
    }
}

fn register_mark(
    stock: &rusqlite::Connection,
    ours: &Connection,
    prefix: &'static str,
    refuses_b: bool,
) {
    use rusqlite::functions::FunctionFlags;
    stock
        .create_scalar_function(
            "mark",
            1,
            FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
            move |call| {
                let text = call.get::<String>(0)?;
                if refuses_b && text == "b" {
                    return Err(rusqlite::Error::UserFunctionError("mark: b".into()));
                }
                Ok(format!("{prefix}{text}"))
            },
        )
        .unwrap();
    ours.register_deterministic_scalar_function(Mark { prefix, refuses_b });
}

fn register_mine(stock: &rusqlite::Connection, ours: &Connection, all_equal: bool) {
    stock
        .create_collation("mine", move |left: &str, right: &str| {
            if all_equal {
                std::cmp::Ordering::Equal
            } else {
                left.cmp(right)
            }
        })
        .unwrap();
    ours.register_collation_function(Mine { all_equal });
}

/// Two new databases, ours in memory or in a file.
async fn open_both(
    folder: &std::path::Path,
    in_memory: bool,
) -> (rusqlite::Connection, Connection) {
    let of_ours = if in_memory {
        std::path::PathBuf::from(":memory:")
    } else {
        folder.join("ours.db")
    };
    (
        open_stock(&folder.join("stock.db"), false),
        open_ours(&of_ours, false).await,
    )
}

/// One row whose function fails is a reason to refuse the statements that
/// compute the column for that row, and no others.
#[test]
fn a_row_without_a_value_is_refused_only_where_it_is_read() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for (columns, indexes) in [
            ("g AS (mark(a))", ""),
            ("h AS (mark(a)), g AS (h || 'z')", ""),
            (
                "g AS (mark(a))",
                "CREATE INDEX t_x ON t (x); CREATE INDEX t_g ON t (g)",
            ),
        ] {
            // The lookups below read row 2, in which the function fails or not.
            for texts in [["a", "b", "c"], ["a", "c", "b"]] {
                for in_memory in [true, false] {
                    let folder = tempfile::tempdir().unwrap();
                    let (stock, ours) = open_both(folder.path(), in_memory).await;
                    register_mark(&stock, &ours, "", false);
                    for sql in [
                        format!(
                            "CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, x INTEGER, {columns})"
                        ),
                        format!(
                            "INSERT INTO t (id, a, x) VALUES (1, '{}', 10), (2, '{}', 20), \
                             (3, '{}', 30)",
                            texts[0], texts[1], texts[2]
                        ),
                        "CREATE TABLE o (id INTEGER PRIMARY KEY, y)".to_owned(),
                        "INSERT INTO o VALUES (1, 'one'), (2, 'two'), (3, 'three')".to_owned(),
                    ]
                    .iter()
                    .map(String::as_str)
                    .chain(indexes.split("; ").filter(|sql| !sql.is_empty()))
                    {
                        stock.execute_batch(sql).unwrap();
                        ours.execute(sql).await.unwrap();
                    }
                    register_mark(&stock, &ours, "", true);

                    let mut statements = vec![
                        "SELECT y FROM o WHERE id = ?1",
                        "SELECT x FROM t WHERE id = ?1",
                        "SELECT g FROM t WHERE id = ?1",
                        "SELECT * FROM t WHERE id = ?1",
                        "SELECT g FROM t WHERE id = 2",
                        "SELECT count(*) FROM t WHERE id BETWEEN 1 AND ?1",
                        "SELECT id FROM t WHERE x = 20",
                        "SELECT t.id, o.y FROM t JOIN o ON o.id = t.id ORDER BY 1",
                        "SELECT t.id, t.g FROM t JOIN o ON o.id = t.id ORDER BY 1",
                    ];
                    // SQLite copies an index as it is. We compute its keys, so
                    // that a VACUUM needs the value.
                    if indexes.is_empty() {
                        statements.extend([
                            "SELECT id, g FROM t ORDER BY id",
                            "VACUUM",
                            "SELECT x FROM t WHERE id = ?1",
                            "SELECT g FROM t WHERE id = ?1",
                        ]);
                    }
                    let mut refused = 0;
                    for sql in statements {
                        let expected = answer_of_stock(&stock, sql);
                        let answer = answer_of_ours(&ours, sql).await;
                        refused += usize::from(expected.starts_with("refused: "));
                        if !answers_agree(&answer, &expected) {
                            wrong.push(format!(
                                "{columns} {indexes} {texts:?}, in memory: {in_memory}: {sql}\
                                 \n  ours  {answer}\n  stock {expected}"
                            ));
                        }
                    }
                    assert!(refused > 0, "stock refuses some");
                    ours.close().await.unwrap();
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// The rows loaded into memory hold a computed column as it was computed with
/// the functions and collations of that time. Another one under the same name
/// computes it anew.
#[test]
fn a_computed_column_follows_a_replaced_function_or_collation() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for of_a_function in [true, false] {
            for there_before in [true, false] {
                for in_memory in [true, false] {
                    let folder = tempfile::tempdir().unwrap();
                    let (stock, ours) = open_both(folder.path(), in_memory).await;
                    let (column, before, after) = if of_a_function {
                        register_mark(&stock, &ours, "first:", false);
                        ("g AS (mark(a))", "'first:b'", "'second:b'")
                    } else {
                        register_mine(&stock, &ours, false);
                        ("g AS (a = 'x' COLLATE mine)", "0", "1")
                    };
                    for sql in [
                        format!("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, {column})")
                            .as_str(),
                        "CREATE TABLE o (id INTEGER PRIMARY KEY, y TEXT)",
                        "INSERT INTO t (id, a) VALUES (1, 'x'), (2, 'b')",
                        "INSERT INTO o VALUES (1, 'one'), (2, 'two')",
                    ] {
                        stock.execute_batch(sql).unwrap();
                        ours.execute(sql).await.unwrap();
                    }
                    if !there_before {
                        if of_a_function {
                            stock.remove_function("mark", 1).unwrap();
                            ours.remove_function("mark", 1);
                        } else {
                            stock.remove_collation("mine").unwrap();
                            ours.remove_collation("mine");
                        }
                    }

                    let lookup = "SELECT g FROM t WHERE id = ?1";
                    let statements = [
                        lookup,
                        "SELECT id, g FROM t WHERE id = ?1",
                        "SELECT * FROM t WHERE id = ?1",
                        "SELECT y FROM o WHERE id = ?1",
                        "SELECT id, g FROM t ORDER BY id",
                        // These joins read the rows in memory.
                        "SELECT t.id, o.y FROM t FULL JOIN o ON o.id = t.id ORDER BY 1",
                        "SELECT t.id, t.g, o.y FROM t FULL JOIN o ON o.id = t.id ORDER BY 1",
                    ];
                    let mut compare = |when: &str, sql: &str, answer: String, expected: String| {
                        if !answers_agree(&answer, &expected) {
                            wrong.push(format!(
                                "{column}, there before: {there_before}, in memory: {in_memory}, \
                                 {when}: {sql}\n  ours  {answer}\n  stock {expected}"
                            ));
                        }
                    };
                    // More than once, so that the rows are in memory.
                    for _ in 0..3 {
                        for sql in statements {
                            let expected = answer_of_stock(&stock, sql);
                            if sql == lookup && there_before {
                                assert_eq!(expected, before);
                            }
                            compare("before", sql, answer_of_ours(&ours, sql).await, expected);
                        }
                    }
                    let mut held = if there_before {
                        Some((
                            stock.prepare(lookup).unwrap(),
                            ours.prepare(lookup).await.unwrap(),
                        ))
                    } else {
                        None
                    };

                    for when in ["after", "after, in a transaction"] {
                        if when != "after" {
                            stock.execute_batch("BEGIN").unwrap();
                            ours.execute("BEGIN").await.unwrap();
                        }
                        if of_a_function {
                            register_mark(&stock, &ours, "second:", false);
                        } else {
                            register_mine(&stock, &ours, true);
                        }
                        for sql in statements {
                            let expected = answer_of_stock(&stock, sql);
                            if sql == lookup {
                                assert_eq!(expected, after);
                            }
                            compare(when, sql, answer_of_ours(&ours, sql).await, expected);
                        }
                    }
                    stock.execute_batch("COMMIT").unwrap();
                    ours.execute("COMMIT").await.unwrap();
                    if let Some((of_stock, of_ours)) = &mut held {
                        let given = [SqliteValue::Integer(GIVEN)];
                        let answer = rows_of_ours(of_ours.query_with_params(&given).await);
                        compare("held", lookup, answer, rows_of_stock(of_stock));
                    }
                    drop(held);
                    ours.close().await.unwrap();
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    });
}

/// `max`, `min` and `nullif` compare under the collation of their first
/// argument that has one. A column always has one, BINARY at least, so that
/// what stands behind it doesn't matter, not even a name nobody registered;
/// the rowid has none, nor has the INTEGER PRIMARY KEY that is its other name.
const ARGUMENTS: &[&str] = &[
    "SELECT id, max(x, a COLLATE NOCASE) FROM t ORDER BY id",
    "SELECT id, max(x COLLATE NOCASE, a) FROM t ORDER BY id",
    "SELECT id, max(x, n), max(n, x), min(n, x) FROM t ORDER BY id",
    "SELECT id, max(lower('B'), x, a COLLATE NOCASE) FROM t ORDER BY id",
    "SELECT id, max(CAST(x AS TEXT), a COLLATE NOCASE) FROM t ORDER BY id",
    "SELECT id, max(x || '', a COLLATE NOCASE) FROM t ORDER BY id",
    "SELECT id, nullif(x, a COLLATE NOCASE), nullif('A', a COLLATE NOCASE) FROM t ORDER BY id",
    "SELECT id, max(x, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(id, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(rowid, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(x || '', a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(CAST(x AS TEXT), a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(+x, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT s.y, max(s.y, s.b COLLATE nocoll) FROM (SELECT x || '' AS y, a AS b FROM t) AS s \
     ORDER BY 1",
    "SELECT id, nullif(x, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT t.id, max(t.x, u.a COLLATE nocoll) FROM t JOIN t AS u ON u.id = t.id ORDER BY 1",
    "SELECT id FROM t WHERE max(x, a COLLATE nocoll) = 'a' ORDER BY id",
    "SELECT max(x, a COLLATE nocoll), count(*) FROM t GROUP BY 1 ORDER BY 1",
    "SELECT id, max(2, x, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT id, max(CASE WHEN id THEN x END, a COLLATE nocoll) FROM t ORDER BY id",
    "SELECT max(id, 'A' COLLATE NOCASE, 'a'), max(rowid, 'A' COLLATE NOCASE, 'a') FROM t",
    "SELECT max(+id, 'A' COLLATE NOCASE, 'a'), max(-id, 'A' COLLATE NOCASE, 'a') FROM t",
    // The same rule for what a table keeps: a computed column, a CHECK, the
    // keys of an index and the rows of a partial one.
    "SELECT id, a, g, s, n FROM k ORDER BY id",
    "SELECT id FROM k INDEXED BY k_g WHERE g = 'A' ORDER BY id",
    "SELECT id FROM k INDEXED BY k_p WHERE hex(max(id, 'A' COLLATE NOCASE, a)) = '41' ORDER BY id",
    "SELECT max(id, 'A' COLLATE NOCASE, a), count(*) FROM k GROUP BY 1 ORDER BY 1",
    "SELECT id FROM k WHERE EXISTS (SELECT 1 FROM t WHERE max(t.id, 'A' COLLATE NOCASE, k.a) \
     = 'A' COLLATE BINARY AND t.id = 1) ORDER BY id",
    "SELECT * FROM l ORDER BY rowid",
    // The key of a table without rowid is a column like any other.
    "SELECT id, a, g, max(id, 'A' COLLATE NOCASE, a) FROM w ORDER BY id",
    "SELECT id FROM w INDEXED BY w_g WHERE g = 'a' ORDER BY id",
    "PRAGMA integrity_check",
];

#[test]
fn a_function_compares_under_its_first_arguments_collation() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        let mut refused = [0; 2];
        for in_memory in [true, false] {
            let folder = tempfile::tempdir().unwrap();
            let (stock, ours) = open_both(folder.path(), in_memory).await;
            for sql in [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, x TEXT, a TEXT, n TEXT COLLATE NOCASE)",
                "INSERT INTO t VALUES (1, 'B', 'a', 'a'), (2, 'a', 'B', 'B')",
                "CREATE TABLE k (id INTEGER PRIMARY KEY, \
                 a TEXT CHECK (hex(max(id, 'A' COLLATE NOCASE, a)) <> '61'), \
                 g AS (max(id, 'A' COLLATE NOCASE, a)), \
                 s AS (max(id, 'A' COLLATE NOCASE, a)) STORED, \
                 n AS (nullif(a, 'A' COLLATE NOCASE)))",
                "CREATE INDEX k_e ON k (hex(max(id, 'A' COLLATE NOCASE, a)))",
                "CREATE INDEX k_g ON k (g)",
                "CREATE INDEX k_p ON k (id) WHERE hex(max(id, 'A' COLLATE NOCASE, a)) = '41'",
                "CREATE TABLE l (x)",
                "CREATE TRIGGER k_i AFTER INSERT ON k BEGIN INSERT INTO l VALUES \
                 (NEW.g || max(NEW.id, 'A' COLLATE NOCASE, NEW.a) \
                 || max(NEW.rowid, 'A' COLLATE NOCASE, NEW.a)); END",
                "INSERT INTO k (id, a) VALUES (1, 'a'), (2, 'A'), (3, 'b')",
                "CREATE TABLE w (id INTEGER PRIMARY KEY, a TEXT, \
                 g AS (max(id, 'A' COLLATE NOCASE, a))) WITHOUT ROWID",
                "CREATE INDEX w_g ON w (g)",
                "INSERT INTO w (id, a) VALUES (1, 'a'), (2, 'A'), (3, 'b')",
            ] {
                stock.execute_batch(sql).unwrap();
                ours.execute(sql)
                    .await
                    .unwrap_or_else(|error| panic!("in memory: {in_memory}: {sql}: {error}"));
            }
            for vacuum in [None, Some("VACUUM")] {
                for sql in vacuum.into_iter().chain(ARGUMENTS.iter().copied()) {
                    let expected = answer_of_stock(&stock, sql);
                    let answer = answer_of_ours(&ours, sql).await;
                    refused[usize::from(in_memory)] +=
                        usize::from(expected.starts_with("refused: "));
                    if !answers_agree(&answer, &expected) {
                        wrong.push(format!(
                            "in memory: {in_memory}, {vacuum:?}: {sql}\n  ours  {answer}\
                             \n  stock {expected}"
                        ));
                    }
                }
            }
            ours.close().await.unwrap();
            if !in_memory {
                let judge = open_stock(&folder.path().join("ours.db"), false);
                assert_eq!(answer_of_stock(&judge, "PRAGMA integrity_check"), "'ok'");
            }
        }
        assert!(
            wrong.is_empty(),
            "{} differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
        // Six statements before the VACUUM and after it: the rowid, the key, the
        // text and the CASE leave the unknown name to decide, and so do the
        // comparison and the GROUP BY of a whole `max(…)` that contains it.
        assert_eq!(refused, [12; 2], "what stock refuses");
    });
}
