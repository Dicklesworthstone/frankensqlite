//! bd-kf9wf — Oracle-parity e2e: functional/settable PRAGMAs vs rusqlite.
//!
//! pragma_introspection_oracle covers the schema-introspection pragmas
//! (table_info / index_* / foreign_key_list); this covers the settable and
//! diagnostic ones: the `user_version` and `application_id` header integers
//! (default 0, set then read back), the `foreign_keys` enable setting, and
//! `foreign_key_check` (empty when clean, and the violation rows it reports for
//! an orphaned child). Each scenario asserts per-statement agreement with
//! rusqlite, then compares the pragma query results. The exact-row shape of
//! foreign_key_check is isolated in case the column layout differs.
//!
//! bd-4xgk8: `trusted_schema` OFF refuses persistent views and triggers the
//! virtual tables whose module is not INNOCUOUS, through the validated
//! statement cache and held prepared statements too.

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
    sqlite_statement_rows(&mut stmt)
}

fn sqlite_statement_rows(stmt: &mut rusqlite::Statement<'_>) -> Result<Vec<Vec<String>>, String> {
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

async fn scenario(stmts: &[&str], queries: &[&str], label: &str) {
    let f = Connection::open(":memory:").await.expect("open frank");
    let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
    for s in stmts {
        let fe = f.execute(s).await;
        let re = r.execute_batch(s);
        match (&fe, &re) {
            (Ok(_), Ok(())) | (Err(_), Err(_)) => {}
            (Ok(_), Err(e)) => panic!("{label}: `{s}`\n  frank: OK\n  csql:  ERROR({e})"),
            (Err(e), Ok(())) => panic!("{label}: `{s}`\n  frank: ERROR({e})\n  csql:  OK"),
        }
    }
    let mut mismatches = Vec::new();
    for q in queries {
        match (frank_rows(&f, q).await, sqlite_rows(&r, q)) {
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

#[test]
fn pragma_user_version_default_zero() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[],
            &["PRAGMA user_version"], // 0 on a fresh database
            "pragma_user_version_default_zero",
        )
        .await;
    });
}

#[test]
fn pragma_user_version_roundtrip() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &["PRAGMA user_version = 42"],
            &["PRAGMA user_version"], // 42
            "pragma_user_version_roundtrip",
        )
        .await;
    });
}

#[test]
fn pragma_application_id_roundtrip() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &["PRAGMA application_id = 12345"],
            &["PRAGMA application_id"], // 12345
            "pragma_application_id_roundtrip",
        )
        .await;
    });
}

#[test]
fn pragma_foreign_keys_setting() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &["PRAGMA foreign_keys = ON"],
            &["PRAGMA foreign_keys"], // 1
            "pragma_foreign_keys_setting",
        )
        .await;
    });
}

#[test]
fn pragma_foreign_key_check_clean() {
    asupersync::test_utils::run_test(|| async {
        scenario(
            &[
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
                "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
                "INSERT INTO parent VALUES (1),(2)",
                "INSERT INTO child VALUES (10,1),(11,2)",
            ],
            &["PRAGMA foreign_key_check"], // no violations -> empty
            "pragma_foreign_key_check_clean",
        )
        .await;
    });
}

/// bd-avlou: PRAGMA foreign_key_check is unimplemented — frank returns an empty
/// result even when an orphaned child row exists, so it silently reports a clean
/// database. (The clean-database case passes only because it is also empty.)
#[test]
fn pragma_foreign_key_check_reports_violation() {
    asupersync::test_utils::run_test(|| async {
        // With FK enforcement OFF we can insert an orphan, then foreign_key_check
        // reports it. The reported columns: (table, rowid, referred_table, fkid).
        scenario(
            &[
                "PRAGMA foreign_keys = OFF",
                "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
                "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
                "INSERT INTO parent VALUES (1)",
                "INSERT INTO child VALUES (10,1),(11,99)", // 99 is an orphan
            ],
            &["PRAGMA foreign_key_check"],
            "pragma_foreign_key_check_reports_violation",
        )
        .await;
    });
}

/// br-xugii: `PRAGMA foreign_key_check` must scale. The previous implementation
/// issued one parent-existence query per child row (O(child × parent_lookup),
/// degrading to O(child × parent) and pegging a core for minutes on tens of
/// thousands of rows). The anti-join rewrite runs one set-difference query per
/// FK. This builds a non-trivial table and asserts the orphan report still
/// matches rusqlite at scale (and completes effectively instantly).
#[test]
fn pragma_foreign_key_check_scale() {
    asupersync::test_utils::run_test(|| async {
        const N: i64 = 1500;
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");

        for stmt in [
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE parent (id INTEGER PRIMARY KEY)",
            "CREATE TABLE child (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id))",
        ] {
            f.execute(stmt).await.expect("frank ddl");
            r.execute_batch(stmt).expect("sqlite ddl");
        }

        // Insert N parent rows and N child rows in chunks. Every 200th child is an
        // orphan (pid points past the parent range), so there are exactly N/200.
        let mut parent_chunk = String::new();
        let mut child_chunk = String::new();
        for id in 1..=N {
            if !parent_chunk.is_empty() {
                parent_chunk.push(',');
                child_chunk.push(',');
            }
            parent_chunk.push_str(&format!("({id})"));
            let pid = if id % 200 == 0 { id + 1_000_000 } else { id };
            child_chunk.push_str(&format!("({id},{pid})"));
            if id % 300 == 0 || id == N {
                let psql = format!("INSERT INTO parent (id) VALUES {parent_chunk}");
                let csql = format!("INSERT INTO child (id, pid) VALUES {child_chunk}");
                f.execute(&psql).await.expect("frank parent insert");
                r.execute_batch(&psql).expect("sqlite parent insert");
                f.execute(&csql).await.expect("frank child insert");
                r.execute_batch(&csql).expect("sqlite child insert");
                parent_chunk.clear();
                child_chunk.clear();
            }
        }

        let fc = frank_rows(&f, "PRAGMA foreign_key_check")
            .await
            .expect("frank fkc");
        let rc = sqlite_rows(&r, "PRAGMA foreign_key_check").expect("sqlite fkc");
        assert_eq!(
            fc, rc,
            "foreign_key_check orphan report must match rusqlite at scale"
        );
        assert_eq!(
            i64::try_from(fc.len()).unwrap(),
            N / 200,
            "expected exactly N/200 planted orphans"
        );
    });
}

/// Run `sql` on both engines; each side's error text on failure.
async fn exec_both(
    f: &Connection,
    r: &rusqlite::Connection,
    sql: &str,
) -> (Result<(), String>, Result<(), String>) {
    (
        f.execute(sql).await.map(|_| ()).map_err(|e| e.to_string()),
        r.execute_batch(sql).map_err(|e| e.to_string()),
    )
}

async fn exec_both_ok(f: &Connection, r: &rusqlite::Connection, sql: &str) {
    let (fe, re) = exec_both(f, r, sql).await;
    assert!(
        fe.is_ok() && re.is_ok(),
        "`{sql}`\n  frank: {fe:?}\n  csql:  {re:?}"
    );
}

/// The rows both engines answer `sql` with, which must agree.
async fn rows_both(f: &Connection, r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    match (frank_rows(f, sql).await, sqlite_rows(r, sql)) {
        (Ok(a), Ok(b)) if a == b => a,
        (fe, re) => panic!("`{sql}`\n  frank: {fe:?}\n  csql:  {re:?}"),
    }
}

/// Both sides failed, each naming the virtual table as stock names it.
fn assert_both_unsafe_vtab(
    what: &str,
    frank: &Result<(), String>,
    stock: &Result<(), String>,
    name: &str,
) {
    let needle = format!("unsafe use of virtual table \"{name}\"");
    assert!(
        frank.as_ref().is_err_and(|e| e.contains(&needle))
            && stock.as_ref().is_err_and(|e| e.contains(&needle)),
        "{what}: both must fail with `{needle}`\n  frank: {frank:?}\n  csql:  {stock:?}"
    );
}

async fn query_both_unsafe_vtab(f: &Connection, r: &rusqlite::Connection, sql: &str, name: &str) {
    let frank = frank_rows(f, sql).await.map(|_| ());
    let stock = sqlite_rows(r, sql).map(|_| ());
    assert_both_unsafe_vtab(sql, &frank, &stock, name);
}

async fn held_frank_rows(
    held: &fsqlite::PreparedStatement<'_>,
) -> Result<Vec<Vec<String>>, String> {
    let rows = held.query().await.map_err(|e| e.to_string())?;
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(render_frank).collect())
        .collect())
}

/// bd-4xgk8: with `trusted_schema` OFF, stock refuses a persistent view or
/// trigger a virtual table whose module is not INNOCUOUS (the pragma table
/// functions, fts5vocab) wherever the body reads it: "unsafe use of virtual
/// table "X"", X as the function is spelled or as the table was declared.
/// INNOCUOUS modules (json_each, json_tree, fts5, rtree), a TEMP view's own
/// body, direct statements and a CTE that shadows the name are exempt;
/// creating a view is not reading it; ALTER TABLE ... RENAME, which re-checks
/// every view and trigger, fails and renames nothing.
#[test]
fn trusted_schema_off_refuses_unsafe_virtual_tables_to_schema_sql_bd_4xgk8() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        for sql in [
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)",
            "INSERT INTO t VALUES (1, 'x')",
            "CREATE TABLE log(x)",
            "CREATE VIRTUAL TABLE f5 USING fts5(body)",
            "INSERT INTO f5 VALUES ('hello world')",
            "CREATE VIRTUAL TABLE MyVocab USING fts5vocab(f5, 'row')",
            "CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1)",
            "INSERT INTO rt VALUES (1, 0, 5)",
            "CREATE VIEW v_bare AS SELECT * FROM pragma_quick_check",
            "CREATE VIEW v_main AS SELECT name FROM main.pragma_table_info('t')",
            "CREATE VIEW v_vocab AS SELECT term FROM myvocab",
            "CREATE VIEW v_cte AS WITH c AS (SELECT * FROM pragma_quick_check) SELECT * FROM c",
            "CREATE VIEW v_scalar AS SELECT (SELECT count(*) FROM pragma_table_info('t')) AS n",
            "CREATE VIEW v_in AS SELECT 'ok' IN (SELECT * FROM pragma_quick_check) AS z",
            "CREATE VIEW v_outer AS SELECT * FROM v_bare",
            "CREATE VIEW v_safe AS SELECT (SELECT count(*) FROM json_each('[1,2]')) \
             + (SELECT count(*) FROM json_tree('[1]')) + (SELECT count(*) FROM f5) \
             + (SELECT count(*) FROM rt) AS n",
            "CREATE VIEW v_shadow AS WITH pragma_quick_check AS (SELECT 'cte' AS x) \
             SELECT x FROM pragma_quick_check",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
             INSERT INTO log SELECT quick_check FROM pragma_quick_check(); END",
        ] {
            exec_both_ok(&f, &r, sql).await;
        }
        let refused_when_untrusted = [
            ("SELECT * FROM v_bare", "pragma_quick_check"),
            ("SELECT * FROM v_main", "pragma_table_info"),
            ("SELECT * FROM v_vocab", "MyVocab"),
            ("SELECT * FROM v_cte", "pragma_quick_check"),
            ("SELECT * FROM v_scalar", "pragma_table_info"),
            ("SELECT * FROM v_in", "pragma_quick_check"),
            ("SELECT * FROM v_outer", "pragma_quick_check"),
            ("SELECT EXISTS (SELECT 1 FROM v_bare)", "pragma_quick_check"),
            ("SELECT count(*) FROM t, v_bare", "pragma_quick_check"),
        ];
        let always_allowed = [
            "SELECT * FROM v_safe",
            "SELECT * FROM v_shadow",
            "SELECT * FROM pragma_quick_check",
            "SELECT term FROM myvocab",
        ];
        // trusted_schema ON, stock's default: every view reads.
        for (sql, _) in refused_when_untrusted {
            rows_both(&f, &r, sql).await;
        }
        assert_eq!(rows_both(&f, &r, "SELECT * FROM v_safe").await, [["6"]]);

        exec_both_ok(&f, &r, "PRAGMA trusted_schema = OFF").await;
        assert_eq!(rows_both(&f, &r, "PRAGMA trusted_schema").await, [["0"]]);
        for sql in [
            "CREATE VIEW v_new AS SELECT * FROM pragma_quick_check",
            "CREATE VIEW v_over AS SELECT * FROM v_bare",
            "CREATE TEMP VIEW tv AS SELECT * FROM pragma_quick_check",
            "CREATE TEMP VIEW tv_outer AS SELECT * FROM v_bare",
        ] {
            exec_both_ok(&f, &r, sql).await;
        }
        for sql in always_allowed {
            rows_both(&f, &r, sql).await;
        }
        assert_eq!(rows_both(&f, &r, "SELECT * FROM v_safe").await, [["6"]]);
        assert_eq!(rows_both(&f, &r, "SELECT * FROM tv").await, [["'ok'"]]);
        for (sql, name) in refused_when_untrusted.into_iter().chain([
            ("SELECT * FROM tv_outer", "pragma_quick_check"),
            ("SELECT * FROM v_new", "pragma_quick_check"),
            ("SELECT * FROM v_over", "pragma_quick_check"),
        ]) {
            query_both_unsafe_vtab(&f, &r, sql, name).await;
        }
        // The trigger body is schema SQL: the INSERT that fires it fails whole.
        let (frank, stock) = exec_both(&f, &r, "INSERT INTO t VALUES (2, 'y')").await;
        assert_both_unsafe_vtab("trigger tr", &frank, &stock, "pragma_quick_check");
        assert_eq!(rows_both(&f, &r, "SELECT count(*) FROM t").await, [["1"]]);
        let (frank, stock) = exec_both(&f, &r, "ALTER TABLE log RENAME TO log2").await;
        assert!(
            frank
                .as_ref()
                .is_err_and(|e| e.contains("unsafe use of virtual table"))
                && stock
                    .as_ref()
                    .is_err_and(|e| e.contains("unsafe use of virtual table")),
            "rename\n  frank: {frank:?}\n  csql:  {stock:?}"
        );
        assert_eq!(
            rows_both(
                &f,
                &r,
                "SELECT name FROM sqlite_schema WHERE name IN ('log', 'log2')"
            )
            .await,
            [["'log'"]]
        );

        // Back ON: every view reads again, and the trigger logs.
        exec_both_ok(&f, &r, "PRAGMA trusted_schema = ON").await;
        for (sql, _) in refused_when_untrusted {
            rows_both(&f, &r, sql).await;
        }
        for sql in [
            "SELECT * FROM v_new",
            "SELECT * FROM v_over",
            "SELECT * FROM tv_outer",
        ] {
            assert_eq!(rows_both(&f, &r, sql).await, [["'ok'"]]);
        }
        exec_both_ok(&f, &r, "INSERT INTO t VALUES (2, 'y')").await;
        assert_eq!(rows_both(&f, &r, "SELECT x FROM log").await, [["'ok'"]]);
    });
}

/// bd-4xgk8: a statement validated, or prepared and held, while
/// `trusted_schema` was ON must not go on reading a pragma table function
/// through a persistent view once it is OFF. Stock's flag pragma expires every
/// prepared statement and the re-prepare refuses; ON again reads again. Each
/// state runs the statement three times, so the later runs are the ones a
/// stale validated-statement cache entry would serve.
#[test]
fn trusted_schema_toggle_reaches_cached_and_held_statements_bd_4xgk8() {
    const READ: &str = "SELECT * FROM v";
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("open frank");
        let r = rusqlite::Connection::open_in_memory().expect("open rusqlite");
        exec_both_ok(&f, &r, "CREATE TABLE t(a)").await;
        exec_both_ok(&f, &r, "CREATE VIEW v AS SELECT * FROM pragma_quick_check").await;
        for _ in 0..3 {
            assert_eq!(rows_both(&f, &r, READ).await, [["'ok'"]]);
        }
        let held_frank = f.prepare(READ).await.expect("prepare frank");
        let mut held_stock = r.prepare(READ).expect("prepare stock");
        assert_eq!(
            held_frank_rows(&held_frank).await,
            Ok(vec![vec!["'ok'".to_owned()]])
        );
        assert_eq!(
            sqlite_statement_rows(&mut held_stock),
            Ok(vec![vec!["'ok'".to_owned()]])
        );

        exec_both_ok(&f, &r, "PRAGMA trusted_schema = OFF").await;
        for _ in 0..3 {
            query_both_unsafe_vtab(&f, &r, READ, "pragma_quick_check").await;
            let frank = held_frank_rows(&held_frank).await.map(|_| ());
            let stock = sqlite_statement_rows(&mut held_stock).map(|_| ());
            assert_both_unsafe_vtab("held statement", &frank, &stock, "pragma_quick_check");
        }

        exec_both_ok(&f, &r, "PRAGMA trusted_schema = ON").await;
        for _ in 0..3 {
            assert_eq!(rows_both(&f, &r, READ).await, [["'ok'"]]);
            assert_eq!(
                held_frank_rows(&held_frank).await,
                Ok(vec![vec!["'ok'".to_owned()]])
            );
            assert_eq!(
                sqlite_statement_rows(&mut held_stock),
                Ok(vec![vec!["'ok'".to_owned()]])
            );
        }
    });
}
