//! bd-pjuj8: a DELETE with no WHERE, RETURNING, ORDER BY or LIMIT, on a table
//! that no DELETE trigger watches and no enforced foreign key touches, empties
//! its b-trees with `Clear`, as stock's truncate optimization does, instead of
//! deleting row by row.
//!
//! Differential against bundled SQLite (rusqlite) on file-backed databases.
//! Where stock has no counterpart (EXPLAIN shape, concurrent writers), the
//! row-by-row program (`DELETE ... WHERE 1`) is the control the truncate must
//! agree with.

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

const ROWS: i64 = 4000;

fn tag_f(v: &SqliteValue) -> String {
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

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn fq(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e:?}>")]],
    }
}

fn rq(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

async fn f_int(f: &Connection, sql: &str) -> i64 {
    match fq(f, sql).await.first().and_then(|row| row.first()) {
        Some(cell) => cell
            .parse()
            .unwrap_or_else(|_| panic!("{sql} returned {cell}")),
        None => panic!("{sql} returned no row"),
    }
}

/// Whether the program for `sql` empties a b-tree with `Clear`.
async fn uses_clear(f: &Connection, sql: &str) -> bool {
    let rows = fq(f, &format!("EXPLAIN {sql}")).await;
    assert!(
        !rows.is_empty() && !rows[0][0].starts_with("<ERR"),
        "EXPLAIN {sql} failed: {rows:?}"
    );
    rows.iter()
        .any(|row| row.get(1).is_some_and(|op| op == "'Clear'"))
}

/// Rows 1..=ROWS; every 200th `b` is ~10 KB, so its row and its UNIQUE
/// index entry spill onto overflow pages.
fn populate_sql(table: &str) -> String {
    format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {ROWS}) \
         INSERT INTO {table}(id, a, b) SELECT i, i % 97, \
         CASE WHEN i % 200 = 0 THEN hex(zeroblob(5000)) || i ELSE 'b' || i END FROM n"
    )
}

const SCHEMA: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
    "CREATE INDEX t_a ON t(a)",
    "CREATE UNIQUE INDEX t_b ON t(b)",
];

const PROBES: &[&str] = &[
    "SELECT count(*) FROM t",
    "SELECT count(*) FROM t WHERE a = 5",
    "SELECT count(*) FROM t WHERE b = 'b7'",
    "SELECT count(*), sum(length(b)) FROM t WHERE id % 200 = 0",
    "PRAGMA integrity_check",
];

struct Pair {
    _dir: tempfile::TempDir,
    f: Connection,
    r: rusqlite::Connection,
}

async fn pair(setup: &[&str]) -> Pair {
    let dir = tempfile::tempdir().unwrap();
    let f = Connection::open(&dir.path().join("f.db").to_string_lossy().to_string())
        .await
        .unwrap();
    let r = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
    for sql in setup {
        f.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("fsqlite setup {sql}: {e}"));
        r.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock setup {sql}: {e}"));
    }
    Pair { _dir: dir, f, r }
}

async fn assert_probes_agree(p: &Pair, probes: &[&str], context: &str) {
    for probe in probes {
        let fr = fq(&p.f, probe).await;
        let rr = rq(&p.r, probe);
        assert_eq!(fr, rr, "{context}: {probe}\n  fsqlite={fr:?}\n  stock={rr:?}");
    }
}

fn schema_with_rows() -> Vec<String> {
    let mut setup: Vec<String> = SCHEMA.iter().map(|s| (*s).to_owned()).collect();
    setup.push(populate_sql("t"));
    setup
}

#[test]
fn truncate_empties_table_and_indexes_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let setup = schema_with_rows();
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        let p = pair(&setup).await;
        assert!(uses_clear(&p.f, "DELETE FROM t").await);
        assert_probes_agree(&p, PROBES, "before").await;

        let pages_before = f_int(&p.f, "PRAGMA page_count").await;
        let free_before = f_int(&p.f, "PRAGMA freelist_count").await;
        let f_changes = p.f.execute("DELETE FROM t").await.unwrap();
        let r_changes = p.r.execute("DELETE FROM t", []).unwrap();
        assert_eq!(f_changes, r_changes, "changes() of the truncate");
        assert_eq!(f_changes, usize::try_from(ROWS).unwrap());
        assert_probes_agree(&p, PROBES, "after the truncate").await;
        assert_eq!(f_int(&p.f, "PRAGMA page_count").await, pages_before);
        let freed = f_int(&p.f, "PRAGMA freelist_count").await - free_before;
        // Three b-trees of ~4000 entries plus 20 rows and 20 index keys of
        // ~10 KB on overflow chains: well over a hundred pages come free.
        assert!(freed > 100, "only {freed} pages were freed");

        // An empty table truncates to nothing, and changes() says so.
        assert_eq!(p.f.execute("DELETE FROM t").await.unwrap(), 0);
        assert_eq!(p.r.execute("DELETE FROM t", []).unwrap(), 0);

        // The same keys go back in: the UNIQUE index holds none of them.
        let refill = populate_sql("t");
        p.f.execute(&refill).await.unwrap();
        p.r.execute_batch(&refill).unwrap();
        assert_probes_agree(&p, PROBES, "after refilling").await;

        // The insert-transaction cycle the blocking bench runs, twice.
        for round in 0..2 {
            for sql in ["DELETE FROM t", "BEGIN", "INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'y')", "COMMIT"] {
                p.f.execute(sql).await.unwrap();
                p.r.execute_batch(sql).unwrap();
            }
            assert_probes_agree(&p, &["SELECT id, a, b FROM t ORDER BY id", "PRAGMA integrity_check"], &format!("cycle {round}")).await;
        }
    });
}

/// The rowid the next INSERT takes after a truncate is the one it takes after
/// a row-by-row delete, and stock's.
#[test]
fn next_rowid_after_truncate_matches_row_path_and_stock() {
    asupersync::test_utils::run_test(|| async {
        let setup = schema_with_rows();
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        let truncated = pair(&setup).await;
        let row_path = pair(&setup).await;
        assert!(!uses_clear(&row_path.f, "DELETE FROM t WHERE 1").await);

        truncated.f.execute("DELETE FROM t").await.unwrap();
        truncated.r.execute_batch("DELETE FROM t").unwrap();
        row_path.f.execute("DELETE FROM t WHERE 1").await.unwrap();
        for p in [&truncated, &row_path] {
            p.f.execute("INSERT INTO t(a, b) VALUES (1, 'z')").await.unwrap();
        }
        truncated.r.execute_batch("INSERT INTO t(a, b) VALUES (1, 'z')").unwrap();
        let after_truncate = fq(&truncated.f, "SELECT id FROM t").await;
        assert_eq!(after_truncate, fq(&row_path.f, "SELECT id FROM t").await);
        assert_eq!(after_truncate, rq(&truncated.r, "SELECT id FROM t"));
    });
}

/// An AUTOINCREMENT table's truncate keeps its sqlite_sequence row: the next
/// rowid continues past the largest one ever used, as stock's does. A
/// truncate that also cleared or reset the sequence would restart at 1.
#[test]
fn autoincrement_truncate_keeps_the_sequence() {
    asupersync::test_utils::run_test(|| async {
        let p = pair(&[
            "CREATE TABLE s(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)",
            "CREATE INDEX s_v ON s(v)",
            "INSERT INTO s(v) VALUES ('a'), ('b'), ('c')",
            "DELETE FROM s WHERE id = 3",
        ])
        .await;
        assert!(uses_clear(&p.f, "DELETE FROM s").await);
        let probes = [
            "SELECT id, v FROM s ORDER BY id",
            "SELECT name, seq FROM sqlite_sequence ORDER BY name",
            "PRAGMA integrity_check",
        ];
        assert_eq!(p.f.execute("DELETE FROM s").await.unwrap(), 2);
        assert_eq!(p.r.execute("DELETE FROM s", []).unwrap(), 2);
        assert_probes_agree(&p, &probes, "after the truncate").await;
        for sql in ["INSERT INTO s(v) VALUES ('d')", "INSERT INTO s(v) VALUES ('e')"] {
            p.f.execute(sql).await.unwrap();
            p.r.execute_batch(sql).unwrap();
        }
        assert_probes_agree(&p, &probes, "after reinserting").await;
        assert_eq!(
            fq(&p.f, "SELECT min(id) FROM s").await,
            vec![vec!["4".to_owned()]],
            "the sequence continues past 3"
        );
    });
}

#[test]
fn rollback_restores_every_row_and_index_entry() {
    asupersync::test_utils::run_test(|| async {
        let setup = schema_with_rows();
        let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
        let p = pair(&setup).await;
        for script in [
            &["BEGIN", "SAVEPOINT s", "DELETE FROM t", "ROLLBACK TO s", "RELEASE s", "COMMIT"][..],
            &["BEGIN", "DELETE FROM t", "ROLLBACK"][..],
            &["BEGIN", "SAVEPOINT s", "DELETE FROM t", "INSERT INTO t(a, b) VALUES (7, 'in')", "ROLLBACK TO s", "COMMIT"][..],
        ] {
            for sql in script {
                p.f.execute(sql).await.unwrap();
                p.r.execute_batch(sql).unwrap();
            }
            assert_probes_agree(&p, PROBES, &format!("{script:?}")).await;
        }
        // A savepoint released after the truncate keeps it.
        for sql in ["BEGIN", "SAVEPOINT s", "DELETE FROM t", "RELEASE s", "COMMIT"] {
            p.f.execute(sql).await.unwrap();
            p.r.execute_batch(sql).unwrap();
        }
        assert_probes_agree(&p, PROBES, "released truncate").await;
    });
}

#[test]
fn without_rowid_truncate_counts_primary_key_entries() {
    asupersync::test_utils::run_test(|| async {
        let p = pair(&[
            "CREATE TABLE w(k TEXT PRIMARY KEY, v INTEGER, pad TEXT) WITHOUT ROWID",
            "CREATE INDEX w_v ON w(v)",
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000) \
             INSERT INTO w SELECT printf('k%06d', i), i % 13, hex(zeroblob(40)) FROM n",
        ])
        .await;
        assert!(uses_clear(&p.f, "DELETE FROM w").await);
        let f_changes = p.f.execute("DELETE FROM w").await.unwrap();
        let r_changes = p.r.execute("DELETE FROM w", []).unwrap();
        assert_eq!(f_changes, r_changes);
        assert_eq!(f_changes, 3000);
        let probes = [
            "SELECT count(*) FROM w",
            "SELECT count(*) FROM w WHERE v = 3",
            "SELECT count(*) FROM w WHERE k = 'k000042'",
            "PRAGMA integrity_check",
        ];
        assert_probes_agree(&p, &probes, "after the truncate").await;
        p.f.execute("INSERT INTO w VALUES ('k000042', 3, 'x')").await.unwrap();
        p.r.execute_batch("INSERT INTO w VALUES ('k000042', 3, 'x')").unwrap();
        assert_probes_agree(&p, &probes, "after reinserting").await;
    });
}

/// The shapes stock does not truncate keep the row-by-row program, and the
/// trigger still fires once per row.
#[test]
fn triggers_and_filters_keep_the_row_path() {
    asupersync::test_utils::run_test(|| async {
        let p = pair(&[
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE TABLE tt(id INTEGER PRIMARY KEY, a INTEGER)",
            "CREATE TABLE log(id INTEGER)",
            "CREATE TRIGGER tt_del AFTER DELETE ON tt BEGIN INSERT INTO log VALUES (old.id); END",
            "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
            "INSERT INTO tt VALUES (1, 1), (2, 2), (3, 3)",
        ])
        .await;
        assert!(uses_clear(&p.f, "DELETE FROM t").await, "positive control");
        for declined in [
            "DELETE FROM tt",
            "DELETE FROM t WHERE 1",
            "DELETE FROM t RETURNING id",
        ] {
            assert!(!uses_clear(&p.f, declined).await, "{declined} must not truncate");
        }
        // A TEMP trigger on a main table also keeps the row path.
        p.f.execute("CREATE TEMP TRIGGER t_del BEFORE DELETE ON t BEGIN SELECT 1; END")
            .await
            .unwrap();
        assert!(!uses_clear(&p.f, "DELETE FROM t").await, "TEMP trigger");

        assert_eq!(p.f.execute("DELETE FROM tt").await.unwrap(), 3);
        assert_eq!(p.r.execute("DELETE FROM tt", []).unwrap(), 3);
        assert_probes_agree(
            &p,
            &["SELECT id FROM log ORDER BY id", "SELECT count(*) FROM tt"],
            "AFTER DELETE trigger",
        )
        .await;
    });
}

/// Parents and children of every kind of foreign key, with rows that refer to
/// each other and rows nothing refers to.
const FOREIGN_KEYS: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE c(x, pid REFERENCES p(id))",
    "CREATE TABLE cascaded(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE cc(x, pid REFERENCES cascaded(id) ON DELETE CASCADE)",
    "CREATE TABLE deferred(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE dc(x, pid REFERENCES deferred(id) DEFERRABLE INITIALLY DEFERRED)",
    "CREATE TABLE tree(id INTEGER PRIMARY KEY, up REFERENCES tree(id))",
    "CREATE TABLE childless(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE none(x, pid REFERENCES childless(id))",
    "CREATE TABLE wp(k TEXT PRIMARY KEY, v) WITHOUT ROWID",
    "CREATE INDEX wp_v ON wp(v)",
    "CREATE TABLE wc(x, k REFERENCES wp(k))",
    "CREATE TABLE free(id INTEGER PRIMARY KEY, v)",
    "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c')",
    "INSERT INTO c VALUES ('c1', 1), ('c2', 2), ('orphan-free', NULL)",
    "INSERT INTO cascaded VALUES (1, 'a'), (2, 'b')",
    "INSERT INTO cc VALUES ('k1', 1), ('k2', 1), ('k3', 2)",
    "INSERT INTO deferred VALUES (1, 'a'), (2, 'b')",
    "INSERT INTO dc VALUES ('d1', 2)",
    "INSERT INTO tree VALUES (1, NULL), (2, 1), (3, 2)",
    "INSERT INTO childless VALUES (1, 'a'), (2, 'b')",
    "INSERT INTO wp VALUES ('x', 1), ('y', 2)",
    "INSERT INTO wc VALUES ('w1', 'y')",
    "INSERT INTO free VALUES (1, 'a')",
];

const FOREIGN_KEY_TABLES: &[&str] = &[
    "p",
    "c",
    "cascaded",
    "cc",
    "deferred",
    "dc",
    "tree",
    "childless",
    "none",
    "wp",
    "wc",
    "free",
];

/// A statement both engines accept.
async fn run_both(p: &Pair, sql: &str) {
    p.f.execute(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite {sql}: {e}"));
    p.r.execute_batch(sql)
        .unwrap_or_else(|e| panic!("stock {sql}: {e}"));
}

/// Every table, the change counters, and what the foreign keys refer to.
async fn assert_foreign_key_state_agrees(p: &Pair, context: &str) {
    let mut probes: Vec<String> = FOREIGN_KEY_TABLES
        .iter()
        .map(|table| format!("SELECT * FROM {table} ORDER BY 1, 2"))
        .collect();
    probes.push("SELECT changes(), total_changes()".to_owned());
    probes.push("PRAGMA foreign_key_check".to_owned());
    probes.push("PRAGMA integrity_check".to_owned());
    let probes: Vec<&str> = probes.iter().map(String::as_str).collect();
    assert_probes_agree(p, &probes, context).await;
}

/// bd-w4pr1.38.25: stock truncates the parent or child of a foreign key while
/// enforcement is off, and takes the row path for either while it is on.
#[test]
fn foreign_keys_keep_the_row_path_only_while_they_are_enforced() {
    asupersync::test_utils::run_test(|| async {
        for enforced in [false, true] {
            let p = pair(FOREIGN_KEYS).await;
            run_both(&p, &format!("PRAGMA foreign_keys = {enforced}")).await;
            for table in FOREIGN_KEY_TABLES {
                assert_eq!(
                    uses_clear(&p.f, &format!("DELETE FROM {table}")).await,
                    !enforced || *table == "free",
                    "{table}, foreign keys enforced: {enforced}"
                );
            }
            for table in FOREIGN_KEY_TABLES {
                let sql = format!("DELETE FROM {table}");
                // Rolled back first, then for good.
                for script in [
                    &["BEGIN", sql.as_str(), "ROLLBACK"][..],
                    &["BEGIN", sql.as_str(), "COMMIT"][..],
                ] {
                    for sql in script {
                        let ours = p.f.execute(sql).await.is_ok();
                        let stock = p.r.execute_batch(sql).is_ok();
                        assert_eq!(ours, stock, "{sql} in {script:?}, enforced: {enforced}");
                    }
                    if p.f.in_transaction() {
                        run_both(&p, "ROLLBACK").await;
                    }
                    let context = format!("{script:?}, enforced: {enforced}");
                    assert_foreign_key_state_agrees(&p, &context).await;
                }
            }
        }
    });
}

/// A statement prepared under one setting obeys the other after the switch: it
/// must not empty a parent whose rows are still referred to. The refusal is
/// the foreign key's own, not a statement that expired and never ran.
#[test]
fn a_prepared_delete_follows_the_foreign_key_setting() {
    asupersync::test_utils::run_test(|| async {
        for (table, refused) in [("p", true), ("cascaded", false), ("wp", true)] {
            let sql = format!("DELETE FROM {table}");
            let p = pair(FOREIGN_KEYS).await;
            run_both(&p, "PRAGMA foreign_keys = OFF").await;
            let ours = p.f.prepare(&sql).await.unwrap();
            let mut stock = p.r.prepare(&sql).unwrap();
            // Run it once with enforcement off, so its program is cached.
            run_both(&p, "BEGIN").await;
            assert_eq!(
                p.f.execute_prepared(&ours).await.unwrap(),
                stock.execute([]).unwrap(),
                "{sql} with enforcement off"
            );
            run_both(&p, "ROLLBACK").await;
            run_both(&p, "PRAGMA foreign_keys = ON").await;
            let ours_ran = p.f.execute_prepared(&ours).await;
            let stock_ran = stock.execute([]);
            if refused {
                assert!(
                    matches!(ours_ran, Err(FrankenError::ForeignKeyViolation)),
                    "{sql}: {ours_ran:?}"
                );
                assert!(stock_ran.is_err(), "{sql}: {stock_ran:?}");
            } else {
                assert_eq!(ours_ran.unwrap(), stock_ran.unwrap(), "{sql}");
            }
            assert_foreign_key_state_agrees(&p, &format!("{sql} once enforced")).await;
            // And back: the parent goes, its children stay.
            run_both(&p, "PRAGMA foreign_keys = OFF").await;
            assert_eq!(
                p.f.execute_prepared(&ours).await.unwrap(),
                stock.execute([]).unwrap(),
                "{sql} no longer enforced"
            );
            assert_foreign_key_state_agrees(&p, &format!("{sql} no longer enforced")).await;
        }
    });
}

/// `Connection::execute_prepared` and `execute_prepared_with_params` carry on
/// after a schema change, as stock's statements and
/// `PreparedStatement::execute` do: a statement follows its table through new
/// columns, indexes and triggers, and reports the table's own absence once it
/// is gone.
#[test]
fn a_prepared_statement_run_by_the_connection_follows_the_schema() {
    asupersync::test_utils::run_test(|| async {
        let p = pair(&["CREATE TABLE t(a, b)", "CREATE TABLE log(what)"]).await;
        let insert = "INSERT INTO t(a, b) VALUES (?1, ?2)";
        let delete = "DELETE FROM t WHERE b = ?1";
        let ours = [
            p.f.prepare(insert).await.unwrap(),
            p.f.prepare(delete).await.unwrap(),
        ];
        let mut stock = [p.r.prepare(insert).unwrap(), p.r.prepare(delete).unwrap()];
        for (step, ddl) in [
            "CREATE INDEX t_b ON t(b)",
            "ALTER TABLE t ADD COLUMN c DEFAULT 'new'",
            "CREATE TRIGGER t_gone AFTER DELETE ON t BEGIN INSERT INTO log VALUES (old.a); END",
            "CREATE UNIQUE INDEX t_a ON t(a)",
            "DROP INDEX t_b",
            "PRAGMA foreign_keys = ON",
        ]
        .into_iter()
        .enumerate()
        {
            run_both(&p, ddl).await;
            let step = i64::try_from(step).unwrap();
            for (which, values) in [(0, vec![step, step % 2]), (1, vec![1 - step % 2])] {
                let our_values: Vec<_> = values.iter().copied().map(SqliteValue::Integer).collect();
                assert_eq!(
                    p.f.execute_prepared_with_params(&ours[which], &our_values)
                        .await
                        .unwrap(),
                    stock[which]
                        .execute(rusqlite::params_from_iter(&values))
                        .unwrap(),
                    "statement {which} after `{ddl}`"
                );
                let probes = [
                    "SELECT * FROM t ORDER BY a",
                    "SELECT * FROM log",
                    "SELECT changes(), total_changes()",
                ];
                assert_probes_agree(&p, &probes, &format!("statement {which} after `{ddl}`")).await;
            }
        }
        run_both(&p, "DROP TABLE t").await;
        for (which, count) in [(0, 2), (1, 1)] {
            let our_values = vec![SqliteValue::Integer(9); count];
            let ours =
                p.f.execute_prepared_with_params(&ours[which], &our_values)
                    .await
                    .unwrap_err()
                    .to_string();
            let stock = stock[which]
                .execute(rusqlite::params_from_iter(vec![9; count]))
                .unwrap_err()
                .to_string();
            for error in [ours, stock] {
                assert!(
                    error.contains("no such table: t"),
                    "statement {which} without its table: {error}"
                );
            }
        }
    });
}

/// Outcome of two BEGIN CONCURRENT writers on one file: the deleter commits
/// first, then the other writer tries to commit.
async fn concurrent_outcome(delete_sql: &str, other_sql: &str) -> (bool, bool, Vec<Vec<String>>) {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("c.db").to_string_lossy().to_string();
    {
        let setup = Connection::open(&db).await.unwrap();
        for sql in SCHEMA {
            setup.execute(sql).await.unwrap();
        }
        setup.execute(&populate_sql("t")).await.unwrap();
        setup.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, v)").await.unwrap();
        setup.execute("INSERT INTO u VALUES (1, 'one')").await.unwrap();
    }
    let deleter = Connection::open(&db).await.unwrap();
    let other = Connection::open(&db).await.unwrap();
    for conn in [&deleter, &other] {
        conn.execute("PRAGMA busy_timeout=250").await.unwrap();
        assert!(conn.is_concurrent_mode_default());
    }
    deleter.execute("BEGIN CONCURRENT").await.unwrap();
    other.execute("BEGIN CONCURRENT").await.unwrap();
    deleter.execute(delete_sql).await.unwrap();
    let other_wrote = other.execute(other_sql).await;
    let deleter_ok = deleter.execute("COMMIT").await.is_ok();
    let other_ok = match other_wrote {
        Ok(_) => match other.execute("COMMIT").await {
            Ok(_) => true,
            Err(e) => {
                assert!(e.is_transient(), "the losing commit fails retryably: {e}");
                drop(other.execute("ROLLBACK").await);
                false
            }
        },
        Err(e) => {
            assert!(e.is_transient(), "the losing write fails retryably: {e}");
            drop(other.execute("ROLLBACK").await);
            false
        }
    };
    let check = Connection::open(&db).await.unwrap();
    let state = [
        fq(&check, "SELECT count(*) FROM t").await,
        fq(&check, "SELECT count(*) FROM u").await,
        fq(&check, "PRAGMA integrity_check").await,
    ]
    .concat();
    (deleter_ok, other_ok, state)
}

#[test]
fn concurrent_writer_to_the_truncated_table_conflicts() {
    asupersync::test_utils::run_test(|| async {
        let insert = "INSERT INTO t(a, b) VALUES (1, 'late')";
        let (deleter_ok, other_ok, state) = concurrent_outcome("DELETE FROM t", insert).await;
        assert!(deleter_ok, "the first committer wins");
        assert!(!other_ok, "a write into the truncated table must not also commit");
        assert_eq!(
            state,
            vec![vec!["0".to_owned()], vec!["1".to_owned()], vec!["'ok'".to_owned()]]
        );
    });
}

#[test]
fn concurrent_writer_to_another_table_fares_as_with_the_row_path() {
    asupersync::test_utils::run_test(|| async {
        let insert = "INSERT INTO u(v) VALUES ('two')";
        let truncate = concurrent_outcome("DELETE FROM t", insert).await;
        let row_path = concurrent_outcome("DELETE FROM t WHERE 1", insert).await;
        assert_eq!(truncate, row_path);
        assert!(truncate.0);
        assert_eq!(truncate.2[2], vec!["'ok'".to_owned()]);
    });
}
