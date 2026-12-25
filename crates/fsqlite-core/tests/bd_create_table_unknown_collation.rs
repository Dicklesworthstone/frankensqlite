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

// A database may hold columns declared with an application's collation, here
// `fold`, and be used without it: the file is opened by a program that does
// not register the collation, or the application removes it. Stock refuses
// every statement that has to compare such a column, and answers the others.
// The engine used to compare them as BINARY: `WHERE value = 'A'` found nothing
// and `UPDATE ... WHERE value = 'a'` changed one row of the two it names.

/// ASCII letters without their case, so that `fold` and BINARY disagree on the
/// rows of [`FOLDED_TABLES`].
struct Fold;

impl CollationFunction for Fold {
    fn name(&self) -> &'static str {
        "fold"
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> std::cmp::Ordering {
        left.to_ascii_lowercase().cmp(&right.to_ascii_lowercase())
    }
}

fn register_fold(conn: &rusqlite::Connection) {
    conn.create_collation("fold", |a, b| {
        a.to_ascii_lowercase().cmp(&b.to_ascii_lowercase())
    })
    .unwrap();
}

const FOLDED_TABLES: &[&str] = &[
    "CREATE TABLE items(value TEXT COLLATE fold UNIQUE)",
    "INSERT INTO items VALUES ('b'), ('Z'), ('a')",
    "CREATE TABLE noindex(value TEXT COLLATE fold, n)",
    "INSERT INTO noindex VALUES ('b', 1), ('Z', 2), ('a', 3), ('B', 4)",
    "CREATE TABLE plain(v, other)",
    "CREATE INDEX p ON plain(v COLLATE fold)",
    "INSERT INTO plain VALUES ('k', 0)",
    "CREATE TABLE keyed(k TEXT COLLATE fold PRIMARY KEY, n) WITHOUT ROWID",
    "INSERT INTO keyed VALUES ('b', 1), ('a', 2)",
    "CREATE VIEW seen AS SELECT value AS w, n FROM noindex",
];

/// Statements that compare a column of `fold`, or need an index in its order.
const NEED_FOLD: &[&str] = &[
    "SELECT value FROM items ORDER BY value",
    "SELECT value FROM items WHERE value = 'A'",
    "SELECT value FROM items WHERE value > 'A'",
    "SELECT value FROM items WHERE value IN ('A', 'z')",
    "SELECT value FROM items WHERE value BETWEEN 'A' AND 'C'",
    "SELECT max(value) FROM items",
    "SELECT max(value), min(value) FROM items",
    "SELECT value FROM items WHERE value = 3",
    "SELECT a.value FROM items a JOIN items b ON a.value = b.value",
    "SELECT count(*) FROM items a JOIN noindex b USING (value)",
    "SELECT count(*) FROM items a LEFT JOIN noindex b ON a.value = b.value",
    "SELECT count(*) FROM noindex a FULL JOIN noindex b ON a.value = b.value",
    "SELECT count(*) FROM noindex a NATURAL JOIN noindex b",
    "SELECT DISTINCT value FROM items",
    "SELECT DISTINCT value, n FROM noindex",
    "SELECT count(DISTINCT value) FROM noindex",
    "SELECT value FROM items GROUP BY value",
    "SELECT value FROM noindex GROUP BY value",
    "SELECT value, count(*) FROM noindex GROUP BY 1 HAVING count(*) > 1",
    "SELECT upper(value) || count(*) FROM noindex GROUP BY value",
    "SELECT max(value) FROM noindex GROUP BY n % 2",
    "SELECT n FROM noindex GROUP BY n HAVING max(value) > 'a'",
    "SELECT n FROM noindex GROUP BY n HAVING length(min(value)) = 1",
    "SELECT n, max(value) > 'a' FROM noindex GROUP BY n",
    "SELECT n FROM noindex GROUP BY n ORDER BY max(value)",
    "SELECT n, max(value) FROM noindex GROUP BY n",
    "SELECT n, count(DISTINCT value) FROM noindex GROUP BY n",
    "SELECT value FROM noindex WHERE n = 1 GROUP BY value",
    "SELECT a.n, max(a.value) FROM noindex a, plain b GROUP BY a.n",
    "SELECT value FROM noindex ORDER BY value",
    "SELECT value FROM noindex ORDER BY 1 LIMIT 2",
    "SELECT value FROM noindex ORDER BY n, value DESC",
    "SELECT value FROM noindex WHERE value = 'A'",
    "SELECT value FROM noindex WHERE 'A' = value",
    "SELECT value FROM noindex WHERE NOT value <> 'A'",
    "SELECT value FROM noindex WHERE value IS 'A'",
    "SELECT value FROM noindex WHERE n = 1 OR value = 'A'",
    "SELECT value FROM noindex WHERE (value, n) = ('A', 3)",
    "SELECT value = 'A' FROM noindex",
    "SELECT value FROM noindex WHERE value IN (SELECT 'A')",
    "SELECT value FROM noindex WHERE value IN (SELECT value FROM items)",
    "SELECT n FROM noindex a WHERE EXISTS (SELECT 1 FROM items b WHERE b.value = a.value)",
    "SELECT n FROM noindex a WHERE EXISTS (SELECT 1 FROM noindex b WHERE a.value = b.value)",
    "SELECT n FROM noindex a WHERE EXISTS (SELECT 1 FROM items b WHERE b.value > a.value)",
    "SELECT n FROM noindex a WHERE NOT EXISTS (SELECT 1 FROM noindex b WHERE b.value = a.value AND b.n <> a.n)",
    "SELECT n, (SELECT count(*) FROM items b WHERE b.value = a.value) FROM noindex a",
    "SELECT CASE value WHEN 'A' THEN 1 END FROM noindex",
    "SELECT nullif(value, 'A') FROM noindex",
    "SELECT max(value, 'A') FROM noindex",
    "SELECT count(*) FILTER (WHERE value = 'A') FROM noindex",
    "SELECT group_concat(n ORDER BY value) FROM noindex",
    "SELECT value FROM noindex UNION SELECT 'q'",
    "SELECT value FROM noindex INTERSECT SELECT 'A'",
    "SELECT value FROM noindex EXCEPT SELECT 'A'",
    "SELECT value FROM noindex UNION ALL SELECT 'q' ORDER BY 1",
    "SELECT row_number() OVER (ORDER BY value) FROM noindex",
    "SELECT count(*) OVER (PARTITION BY value) FROM noindex",
    "SELECT max(value) OVER () FROM noindex",
    "SELECT w FROM seen WHERE w = 'A'",
    "SELECT w FROM seen ORDER BY w",
    "SELECT value FROM (SELECT value FROM noindex) WHERE value = 'A'",
    "WITH c AS (SELECT value FROM noindex) SELECT value FROM c WHERE value = 'A'",
    "WITH c AS MATERIALIZED (SELECT value FROM noindex) SELECT count(*) FROM c a JOIN c b USING (value)",
    "SELECT * FROM plain ORDER BY v COLLATE fold",
    "SELECT n FROM keyed WHERE k = 'A'",
    "SELECT n FROM keyed ORDER BY k",
    "INSERT INTO items VALUES ('n')",
    "INSERT INTO plain VALUES ('n', 1)",
    "INSERT INTO keyed VALUES ('n', 1)",
    "UPDATE noindex SET value = 'A' WHERE value = 'a'",
    "UPDATE noindex SET n = value = 'A'",
    "UPDATE plain SET v = 1",
    "DELETE FROM noindex WHERE value = 'A'",
    "DELETE FROM items WHERE value = 'A'",
    "CREATE INDEX late ON noindex(value)",
];

/// Statements that read or write such a column and never compare it, or
/// compare it with another collation.
///
/// Left out, because none of them compares anything and the engine answers
/// them: `SELECT w FROM seen`, which stock refuses when it types the view's
/// columns; `SELECT n FROM keyed`, where stock finds "no query solution"; and
/// `count(*)` of a table wider than its index in the order of `fold`, which
/// stock would count through that index. Left out for the opposite reason: an
/// UPDATE of a column no index holds and a DELETE
/// of every row of a table with an index in the order of `fold`. Stock runs
/// them; the engine checks all indexes of a table it writes and refuses.
const NEED_NO_FOLD: &[&str] = &[
    "SELECT value FROM items",
    "SELECT count(*) FROM items",
    "SELECT count(value) FROM noindex",
    "SELECT value FROM items WHERE value LIKE 'A%'",
    "SELECT value FROM items WHERE value IS NULL",
    "SELECT value FROM noindex WHERE rowid = 2",
    "SELECT value FROM noindex WHERE n = 3",
    "SELECT value FROM noindex ORDER BY n DESC",
    "SELECT value FROM noindex UNION ALL SELECT 'q'",
    "SELECT value FROM items WHERE value COLLATE nocase = 'A'",
    "SELECT value FROM items WHERE value = 'A' COLLATE nocase ORDER BY rowid",
    "SELECT value COLLATE nocase FROM items ORDER BY value COLLATE nocase",
    "SELECT value || '' FROM noindex ORDER BY value || ''",
    "SELECT count(*) FROM noindex GROUP BY lower(value)",
    "SELECT * FROM plain WHERE v > ''",
    "SELECT * FROM plain ORDER BY v",
    "INSERT INTO noindex VALUES ('n', 5)",
    "UPDATE noindex SET value = 'A' WHERE n = 3",
    "DELETE FROM noindex WHERE n = 1",
    "SELECT value, n FROM noindex",
];

fn stock_answer(conn: &rusqlite::Connection, sql: &str) -> Result<Vec<String>, String> {
    let mut statement = conn.prepare(sql).map_err(|e| stock_err_msg(&e))?;
    let columns = statement.column_count();
    let mut rows = statement.query([]).map_err(|e| stock_err_msg(&e))?;
    let mut answer = Vec::new();
    while let Some(row) = rows.next().map_err(|e| stock_err_msg(&e))? {
        let values: Vec<String> = (0..columns)
            .map(|column| match row.get_ref(column).unwrap() {
                rusqlite::types::ValueRef::Null => "NULL".to_owned(),
                rusqlite::types::ValueRef::Integer(value) => value.to_string(),
                rusqlite::types::ValueRef::Text(text) => {
                    format!("'{}'", std::str::from_utf8(text).unwrap())
                }
                other => panic!("no such value in these tables: {other:?}"),
            })
            .collect();
        answer.push(values.join("|"));
    }
    Ok(answer)
}

/// The answer of `sql`, prepared or run from its text.
async fn frank_answer(
    conn: &Connection,
    sql: &str,
    prepared: bool,
) -> Result<Vec<String>, String> {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query().await,
            Err(error) => Err(error),
        }
    } else {
        conn.query(sql).await
    };
    let rows = rows.map_err(|error| error.to_string().trim().to_owned())?;
    Ok(rows
        .iter()
        .map(|row| {
            let values: Vec<String> = row
                .values()
                .iter()
                .map(|value| match value {
                    SqliteValue::Null => "NULL".to_owned(),
                    SqliteValue::Integer(value) => value.to_string(),
                    SqliteValue::Text(text) => format!("'{}'", text.as_str()),
                    other => panic!("no such value in these tables: {other:?}"),
                })
                .collect();
            values.join("|")
        })
        .collect())
}

/// Run every statement on both connections, which lack `fold`, and collect
/// what differs.
async fn compare_without_fold(
    mode: &str,
    stock: &rusqlite::Connection,
    frank: &Connection,
    prepared: bool,
    differences: &mut Vec<String>,
) {
    for (sql, needs_fold) in NEED_FOLD
        .iter()
        .map(|sql| (*sql, true))
        .chain(NEED_NO_FOLD.iter().map(|sql| (*sql, false)))
    {
        let expected = stock_answer(stock, sql);
        if needs_fold {
            assert_eq!(
                expected,
                Err("no such collation sequence: fold".to_owned()),
                "SQLite is expected to refuse this one: {sql}"
            );
        } else {
            assert!(
                expected.is_ok(),
                "SQLite is expected to answer this one: {sql}: {expected:?}"
            );
        }
        let actual = frank_answer(frank, sql, prepared).await;
        if actual != expected {
            differences.push(format!(
                "[{mode}, prepared: {prepared}] {sql}\n    SQLite: {expected:?}\n    ours:   {actual:?}"
            ));
        }
    }
}

#[test]
fn a_column_of_a_missing_collation_is_not_compared_as_binary() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().unwrap();
        let mut differences = Vec::new();
        for prepared in [true, false] {
            // The file of an application that registers `fold`, opened by a
            // program that does not.
            let paths = ["stock", "frank"].map(|engine| {
                let path = dir.path().join(format!("{engine}-{prepared}.db"));
                let writer = rusqlite::Connection::open(&path).unwrap();
                register_fold(&writer);
                for sql in FOLDED_TABLES {
                    writer.execute(sql, []).unwrap();
                }
                writer.close().unwrap();
                path
            });
            let stock = rusqlite::Connection::open(&paths[0]).unwrap();
            let frank = Connection::open(paths[1].to_str().unwrap()).await.unwrap();
            compare_without_fold("file", &stock, &frank, prepared, &mut differences).await;
            frank.close().await.unwrap();

            // An application that removes the collation it had registered.
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let frank = Connection::open(":memory:").await.unwrap();
            register_fold(&stock);
            frank.register_collation_function(Fold);
            for sql in FOLDED_TABLES {
                stock.execute(sql, []).unwrap();
                frank.execute(sql).await.unwrap();
            }
            let with_it = "SELECT n FROM noindex WHERE value = 'A' OR value = 'B' ORDER BY value, n";
            let expected = stock_answer(&stock, with_it);
            assert_eq!(expected, Ok(["3", "1", "4"].map(str::to_owned).to_vec()));
            assert_eq!(frank_answer(&frank, with_it, prepared).await, expected);
            stock.remove_collation("fold").unwrap();
            frank.remove_collation("fold");
            compare_without_fold("removed", &stock, &frank, prepared, &mut differences).await;
            frank.close().await.unwrap();
        }
        assert!(
            differences.is_empty(),
            "{} differences:\n{}",
            differences.len(),
            differences.join("\n")
        );
    });
}
