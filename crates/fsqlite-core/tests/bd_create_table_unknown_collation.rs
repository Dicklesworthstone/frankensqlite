#![recursion_limit = "512"]

// Keeper (bd-errmsg-parity-batch4, bd-hw3xx): CREATE TABLE with an unknown
// COLLATE name — on a column or on a table-level UNIQUE/PRIMARY KEY indexed
// term — is rejected with stock's "no such collation sequence: <name>", while
// builtin collations (BINARY/NOCASE/RTRIM, case-insensitive), registered custom
// collations, and SQLite's deferred table-level INTEGER PRIMARY KEY fast-path
// match bundled rusqlite (SQLite 3.54.1) across both :memory: and file-backed
// connections, for both execute() and prepare().
use fsqlite_core::connection::Connection;
use fsqlite_func::collation::CollationFunction;
use fsqlite_types::value::SqliteValue;

async fn err_of(ddl: &str) -> String {
    let c = Connection::open(":memory:").await.unwrap();
    c.execute(ddl)
        .await
        .expect_err("unknown collation must be rejected")
        .to_string()
}

async fn ok(ddl: &str) {
    let c = Connection::open(":memory:").await.unwrap();
    c.execute(ddl)
        .await
        .expect("valid collation DDL must succeed");
}

#[test]
fn create_table_unknown_collation_rejected() {
    asupersync::test_utils::run_test(|| async {
        assert_eq!(
            err_of("CREATE TABLE t(a TEXT COLLATE nope)").await,
            "no such collation sequence: nope",
        );
        // Builtin collations (any case) and no-collation are accepted.
        ok("CREATE TABLE t(a TEXT COLLATE NOCASE)").await;
        ok("CREATE TABLE t(a TEXT COLLATE binary)").await;
        ok("CREATE TABLE t(a TEXT COLLATE RTRIM)").await;
        ok("CREATE TABLE t(a TEXT)").await;
    });
}

struct CustomReverseCollation;

impl CollationFunction for CustomReverseCollation {
    fn name(&self) -> &'static str {
        "mycoll"
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        right.cmp(left)
    }
}

fn stock_err_msg(err: &rusqlite::Error) -> String {
    match err {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg.trim().to_owned(),
        other => other.to_string().trim().to_owned(),
    }
}

fn stock_exec_outcome(conn: &rusqlite::Connection, sql: &str) -> Result<(), String> {
    conn.execute(sql, []).map(|_| ()).map_err(|e| stock_err_msg(&e))
}

fn stock_prepare_outcome(conn: &rusqlite::Connection, sql: &str) -> Result<(), String> {
    conn.prepare(sql).map(|_| ()).map_err(|e| stock_err_msg(&e))
}

async fn frank_exec_outcome(conn: &Connection, sql: &str) -> Result<(), String> {
    conn.execute(sql)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string().trim().to_owned())
}

async fn frank_prepare_outcome(conn: &Connection, sql: &str) -> Result<(), String> {
    conn.prepare(sql)
        .await
        .map(|_| ())
        .map_err(|e| e.to_string().trim().to_owned())
}

fn assert_same_outcome(
    label: &str,
    mode: &str,
    phase: &str,
    sql: &str,
    stock: &Result<(), String>,
    frank: &Result<(), String>,
) {
    assert_eq!(
        frank, stock,
        "bd-hw3xx oracle mismatch ({label} [{mode} / {phase}]): sql={sql}\n  stock={stock:?}\n  frank={frank:?}"
    );
}

async fn run_case_both_modes(label: &str, setup: &[&str], sql: &str, register_custom: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let modes: [(&str, Option<std::path::PathBuf>, Option<std::path::PathBuf>); 2] = [
        ("memory", None, None),
        (
            "file",
            Some(tmp.path().join("stock.db")),
            Some(tmp.path().join("frank.db")),
        ),
    ];

    for (mode, stock_path, frank_path) in modes {
        // Phase 1: prepare()
        {
            let stock = match &stock_path {
                Some(p) => rusqlite::Connection::open(p.with_extension("prep.db")).unwrap(),
                None => rusqlite::Connection::open_in_memory().unwrap(),
            };
            let frank = match &frank_path {
                Some(p) => Connection::open(p.with_extension("prep.db").to_str().unwrap())
                    .await
                    .unwrap(),
                None => Connection::open(":memory:").await.unwrap(),
            };
            if register_custom {
                stock
                    .create_collation("mycoll", |a, b| b.as_bytes().cmp(a.as_bytes()))
                    .unwrap();
                frank.register_collation_function(CustomReverseCollation);
            }
            for s in setup {
                stock.execute(s, []).unwrap();
                frank.execute(s).await.unwrap();
            }
            let s_res = stock_prepare_outcome(&stock, sql);
            let f_res = frank_prepare_outcome(&frank, sql).await;
            frank.close().await.unwrap();
            assert_same_outcome(label, mode, "prepare", sql, &s_res, &f_res);
        }

        // Phase 2: execute() + schema cleanliness check on rejection
        {
            let stock = match &stock_path {
                Some(p) => rusqlite::Connection::open(p).unwrap(),
                None => rusqlite::Connection::open_in_memory().unwrap(),
            };
            let frank = match &frank_path {
                Some(p) => Connection::open(p.to_str().unwrap()).await.unwrap(),
                None => Connection::open(":memory:").await.unwrap(),
            };
            if register_custom {
                stock
                    .create_collation("mycoll", |a, b| b.as_bytes().cmp(a.as_bytes()))
                    .unwrap();
                frank.register_collation_function(CustomReverseCollation);
            }
            for s in setup {
                stock.execute(s, []).unwrap();
                frank.execute(s).await.unwrap();
            }
            let s_res = stock_exec_outcome(&stock, sql);
            let f_res = frank_exec_outcome(&frank, sql).await;
            assert_same_outcome(label, mode, "execute", sql, &s_res, &f_res);

            // Verify sqlite_master count matches stock (no leaked schema rows).
            let stock_cnt: i64 = stock
                .query_row("SELECT count(*) FROM sqlite_master", [], |r| r.get(0))
                .unwrap();
            let frank_rows = frank
                .query("SELECT count(*) FROM sqlite_master")
                .await
                .unwrap();
            let frank_cnt = match frank_rows[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer count, got {other:?}"),
            };
            frank.close().await.unwrap();
            assert_eq!(
                frank_cnt, stock_cnt,
                "bd-hw3xx sqlite_master count drift ({label} [{mode}]): sql={sql}"
            );
        }
    }
}

#[test]
fn table_constraint_unknown_collation_oracle_bd_hw3xx() {
    asupersync::test_utils::run_test(|| async {
        // Core bug shapes & variations (must reject with stock's exact message).
        let cases: &[(&str, &[&str], &str, bool)] = &[
            ("unique_unknown", &[], "CREATE TABLE t(a, UNIQUE (a COLLATE nosuch))", false),
            ("pk_unknown", &[], "CREATE TABLE t(a, PRIMARY KEY (a COLLATE nosuch))", false),
            (
                "composite_unique_unknown",
                &[],
                "CREATE TABLE t(a, b, UNIQUE (a, b COLLATE nosuch))",
                false,
            ),
            (
                "composite_pk_without_rowid_unknown",
                &[],
                "CREATE TABLE t(a, b, PRIMARY KEY (a, b COLLATE nosuch)) WITHOUT ROWID",
                false,
            ),
            (
                "temp_table_unique_unknown",
                &[],
                "CREATE TEMP TABLE t(a, UNIQUE (a COLLATE nosuch))",
                false,
            ),
            (
                "unique_unknown_desc",
                &[],
                "CREATE TABLE t(a, UNIQUE (a COLLATE nosuch DESC))",
                false,
            ),
            (
                "pk_unknown_asc",
                &[],
                "CREATE TABLE t(a, PRIMARY KEY (a COLLATE nosuch ASC))",
                false,
            ),
            (
                "integer_unique_unknown",
                &[],
                "CREATE TABLE t(a INTEGER, UNIQUE (a COLLATE nosuch))",
                false,
            ),
            (
                "int_pk_unknown",
                &[],
                "CREATE TABLE t(a INT, PRIMARY KEY (a COLLATE nosuch))",
                false,
            ),
            (
                "int_pk_strict_unknown",
                &[],
                "CREATE TABLE t(a INT, PRIMARY KEY (a COLLATE nosuch)) STRICT",
                false,
            ),
            (
                "text_pk_without_rowid_unknown",
                &[],
                "CREATE TABLE t(a TEXT, PRIMARY KEY (a COLLATE nosuch)) WITHOUT ROWID",
                false,
            ),
            (
                "untyped_pk_without_rowid_unknown",
                &[],
                "CREATE TABLE t(a, PRIMARY KEY (a COLLATE nosuch)) WITHOUT ROWID",
                false,
            ),
            (
                "composite_integer_pk_unknown",
                &[],
                "CREATE TABLE t(a INTEGER, b, PRIMARY KEY (a COLLATE nosuch, b))",
                false,
            ),
            (
                "col_ipk_collate_unknown",
                &[],
                "CREATE TABLE t(a INTEGER PRIMARY KEY COLLATE nosuch)",
                false,
            ),
            (
                "col_ipk_desc_collate_unknown",
                &[],
                "CREATE TABLE t(a INTEGER PRIMARY KEY DESC COLLATE nosuch)",
                false,
            ),
            (
                "col_repeated_collate_first_unknown",
                &[],
                "CREATE TABLE t(a COLLATE nosuch1 COLLATE binary)",
                false,
            ),
            (
                "col_repeated_collate_second_unknown",
                &[],
                "CREATE TABLE t(a COLLATE binary COLLATE nosuch2)",
                false,
            ),
            (
                "second_unique_unknown",
                &[],
                "CREATE TABLE t(a, UNIQUE(a), UNIQUE(a COLLATE nosuch))",
                false,
            ),
            (
                "quoted_collation_unknown",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE \"nosuch\"))",
                false,
            ),
            (
                "paren_col_unknown",
                &[],
                "CREATE TABLE t(a, UNIQUE((a) COLLATE nosuch))",
                false,
            ),
            (
                "single_quoted_col_unknown",
                &[],
                "CREATE TABLE t(a, UNIQUE('a' COLLATE nosuch))",
                false,
            ),
            (
                "chained_unique_collate_outer_binary_ok",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE nosuch1 COLLATE binary))",
                false,
            ),
            (
                "chained_unique_collate_outer_unknown",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE binary COLLATE nosuch2))",
                false,
            ),
            (
                "if_not_exists_new_unknown",
                &[],
                "CREATE TABLE IF NOT EXISTS t(a, UNIQUE(a COLLATE nosuch))",
                false,
            ),
            (
                "if_not_exists_existing_ok",
                &["CREATE TABLE t(a)"],
                "CREATE TABLE IF NOT EXISTS t(a, UNIQUE(a COLLATE nosuch))",
                false,
            ),
            // Precedence cases matching stock SQLite 3.54.1:
            (
                "missing_col_beats_unknown_collation_unique",
                &[],
                "CREATE TABLE t(a, UNIQUE(nosuchcol COLLATE nosuch))",
                false,
            ),
            (
                "missing_col_beats_unknown_collation_pk",
                &[],
                "CREATE TABLE t(a, PRIMARY KEY(nosuchcol COLLATE nosuch))",
                false,
            ),
            (
                "term0_collation_beats_term1_missing_col",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE nosuch1, b COLLATE nosuch2))",
                false,
            ),
            (
                "first_unique_collation_beats_second_unique_missing_col",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE nosuch1), UNIQUE(b COLLATE nosuch2))",
                false,
            ),
            (
                "unique_collation_beats_conflicting_on_conflict",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE nosuch) ON CONFLICT ABORT, UNIQUE(a COLLATE nosuch) ON CONFLICT REPLACE)",
                false,
            ),
            (
                "unique_collation_beats_check_subquery",
                &[],
                "CREATE TABLE t(a, CHECK((SELECT 1)), UNIQUE(a COLLATE nosuch))",
                false,
            ),
            (
                "unique_collation_beats_generated_missing_col",
                &[],
                "CREATE TABLE t(a, b AS (nosuchcol), UNIQUE(a COLLATE nosuch))",
                false,
            ),
            (
                "unique_before_fk_collation_wins",
                &[],
                "CREATE TABLE t(a, UNIQUE(a COLLATE nosuch), FOREIGN KEY(nosuch) REFERENCES p(x))",
                false,
            ),
            (
                "fk_before_unique_fk_wins",
                &[],
                "CREATE TABLE t(a, FOREIGN KEY(nosuch) REFERENCES p(x), UNIQUE(a COLLATE nosuch))",
                false,
            ),
            (
                "generated_in_pk_beats_collation",
                &[],
                "CREATE TABLE t(a, b AS (a + 1), PRIMARY KEY(b COLLATE nosuch))",
                false,
            ),
            // Subtle SQLite provisional IPK controls (term-level COLLATE is discarded):
            (
                "table_ipk_discards_term_collate_rowid",
                &[],
                "CREATE TABLE t(a INTEGER, PRIMARY KEY (a COLLATE nosuch))",
                false,
            ),
            (
                "table_ipk_discards_term_collate_without_rowid",
                &[],
                "CREATE TABLE t(a INTEGER, PRIMARY KEY (a COLLATE nosuch)) WITHOUT ROWID",
                false,
            ),
            (
                "table_ipk_discards_term_collate_desc",
                &[],
                "CREATE TABLE t(a INTEGER, PRIMARY KEY (a COLLATE nosuch DESC))",
                false,
            ),
            (
                "table_ipk_discards_term_collate_strict",
                &[],
                "CREATE TABLE t(a INTEGER, PRIMARY KEY (a COLLATE nosuch)) STRICT",
                false,
            ),
            (
                "table_ipk_plus_unique_still_rejects_unique_collation",
                &[],
                "CREATE TABLE t(a INTEGER, PRIMARY KEY (a COLLATE nosuch), UNIQUE (a COLLATE nosuch))",
                false,
            ),
            // Accepted controls (CHECK, builtins, registered custom collation):
            (
                "check_collation_deferred",
                &[],
                "CREATE TABLE t(a, CHECK (a COLLATE nosuch = 1))",
                false,
            ),
            (
                "builtin_nocase_unique",
                &[],
                "CREATE TABLE t(a, UNIQUE (a COLLATE NOCASE))",
                false,
            ),
            (
                "builtin_rtrim_pk",
                &[],
                "CREATE TABLE t(a, PRIMARY KEY (a COLLATE RTRIM))",
                false,
            ),
            (
                "builtin_binary_lowercase_unique",
                &[],
                "CREATE TABLE t(a, UNIQUE (a COLLATE binary))",
                false,
            ),
            (
                "custom_collation_unique_ok",
                &[],
                "CREATE TABLE t(a, UNIQUE (a COLLATE mycoll))",
                true,
            ),
            (
                "custom_collation_pk_without_rowid_ok",
                &[],
                "CREATE TABLE t(a TEXT, PRIMARY KEY (a COLLATE mycoll)) WITHOUT ROWID",
                true,
            ),
        ];

        for &(label, setup, sql, register_custom) in cases {
            run_case_both_modes(label, setup, sql, register_custom).await;
        }
    });
}
