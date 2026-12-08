//! bd-320n3 keepers: the OLD/NEW image fsqlite computes for an UPDATE or an
//! UPSERT DO UPDATE compares under the table's collations and affinities,
//! against a live stock-SQLite oracle (bundled rusqlite).
//!
//! fsqlite recomputes that image in `connection.rs` instead of reading it from
//! the VDBE program, and the image is load-bearing: the UPDATE triggers read
//! OLD/NEW from it, a BEFORE UPDATE trigger makes the statement store its NEW
//! values, the UPSERT's DO UPDATE WHERE decides from it whether the triggers
//! fire, and foreign-key enforcement checks its NEW values. It evaluated with
//! no collation and no affinity, so on a NOCASE column `SET n = (a = 'ABC')`
//! stored 0 under a BEFORE trigger (stock 1), an UPSERT whose WHERE needed a
//! conversion updated the row without firing its triggers, and a child row
//! whose computed key had no parent was stored (stock: FOREIGN KEY
//! constraint failed).
//!
//! Negative controls, which a change that compared everything as text or
//! converted everything would fail: a typeless column keeps BINARY and
//! converts nothing (`d = 'abc'`, `a = d` on '1' vs 1), `a = +d`,
//! `a = excluded.d` and `a = 1` convert, and plain assignments
//! (`SET r = 5`, `SET n = '7'`) only take the column's affinity.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

type Rows = Vec<Vec<String>>;

/// `a` is TEXT COLLATE NOCASE, `d` typeless, `b` BLOB, `n` INTEGER, `r`
/// REAL.
const TABLES: &[(&str, &str)] = &[
    (
        "rowid",
        "CREATE TABLE t(a TEXT COLLATE NOCASE PRIMARY KEY, d, b BLOB, n INTEGER, r REAL)",
    ),
    (
        "without_rowid",
        "CREATE TABLE t(a TEXT COLLATE NOCASE PRIMARY KEY, d, b BLOB, n INTEGER, r REAL) \
         WITHOUT ROWID",
    ),
];

/// Every trigger logs OLD.a, OLD.n, NEW.n and NEW.r.
const TRIGGERS: &[(&str, &[&str])] = &[
    (
        "after",
        &["CREATE TRIGGER ta AFTER UPDATE ON t BEGIN \
           INSERT INTO log VALUES ('a:' || old.a, old.n, new.n, new.r); END"],
    ),
    (
        "before",
        &[
            "CREATE TRIGGER tb BEFORE UPDATE ON t BEGIN \
             INSERT INTO log VALUES ('b:' || old.a, old.n, new.n, new.r); END",
            "CREATE TRIGGER ta AFTER UPDATE ON t BEGIN \
             INSERT INTO log VALUES ('a:' || old.a, old.n, new.n, new.r); END",
        ],
    ),
];

const SEED: &[&str] = &[
    "CREATE TABLE u(x TEXT)",
    "INSERT INTO u VALUES ('abc')",
    "CREATE TABLE log(k, o, w, x)",
];

const ROWS: &str = "INSERT INTO t VALUES ('abc', 'ABC', 'x', 0, 0), ('1', 1, 1, 0, 0)";

const UPSERT: &str = "INSERT INTO t(a, d, b, n, r) VALUES ('ABC', 'x', 'x', 0, 0), \
     ('1', 1, 1, 0, 0) ON CONFLICT(a) DO UPDATE SET";

/// UPDATE statements; the last three are controls.
const UPDATES: &[&str] = &[
    "UPDATE t SET n = (a = 'ABC') WHERE n >= 0",
    "UPDATE t SET n = (n = '0') WHERE n >= 0",
    "UPDATE t SET n = (a > 'ABB') + 10 * (a BETWEEN 'ABA' AND 'ABD') WHERE n >= 0",
    "UPDATE t SET n = CASE a WHEN 'ABC' THEN 7 ELSE 8 END WHERE n >= 0",
    "UPDATE t SET n = (a IN ('ABC')) + 10 * (n IN ('0')) WHERE n >= 0",
    "UPDATE t SET n = (a = 1) + 10 * (a = +d) + 100 * (a = d) + 1000 * (a = b) WHERE n >= 0",
    "UPDATE t SET (n, r) = ((a = 'ABC'), (n = '0') + 0.5) WHERE n >= 0",
    "UPDATE t SET n = (a = 'ABC') + 10 * (SELECT count(*) FROM u WHERE u.x = 'ABC') \
     WHERE n >= 0",
    "UPDATE t SET n = (d = 'abc') + 10 * (d = 'ABC') WHERE n >= 0",
    "UPDATE t SET r = 5 WHERE n >= 0",
    "UPDATE t SET n = '7' WHERE n >= 0",
];

/// DO UPDATE tails for [`UPSERT`]; the last is a control.
const DO_UPDATE: &[&str] = &[
    "n = 9 WHERE a = 'ABC'",
    "n = 9 WHERE a = 1",
    "n = 9 WHERE a = excluded.d",
    "n = 9 WHERE n = '0'",
    "n = 9 WHERE a = d",
    "n = (a = excluded.a) + 10 * (a = +d) + 100 * (a = d)",
    "n = (a = 'ABC') + 10 * (SELECT count(*) FROM u WHERE u.x = 'ABC')",
    "r = 5",
];

/// Foreign keys: the child key is computed by the SET value.
const FK_SCHEMA: &[&str] = &[
    "PRAGMA foreign_keys = 1",
    "CREATE TABLE p(x INTEGER PRIMARY KEY)",
    "INSERT INTO p VALUES (1)",
    "CREATE TABLE c(a TEXT COLLATE NOCASE, y INTEGER REFERENCES p(x))",
    "INSERT INTO c VALUES ('abc', NULL), ('1', NULL)",
];

/// The first two are valid (key 1), the next two violate (key 2); the last
/// is a control that violates under any comparison.
const FK_UPDATES: &[&str] = &[
    "UPDATE c SET y = (a = 'ABC') WHERE a = 'abc'",
    "UPDATE c SET y = (a = 1) WHERE a = '1'",
    "UPDATE c SET y = (a = 'ABC') + 1 WHERE a = 'abc'",
    "UPDATE c SET y = (a = 1) + 1 WHERE a = '1'",
    "UPDATE c SET y = (a = 'XYZ') + 3 WHERE a = 'abc'",
];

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

async fn frank_rows(conn: &Connection, sql: &str, label: &str) -> Rows {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

/// What a statement did: whether it failed, then each read afterwards.
type Outcome = (bool, Vec<Rows>);

fn stock_outcome(setup: &[String], statement: &str, reads: &[&str]) -> Outcome {
    let db = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in setup {
        db.execute_batch(sql)
            .unwrap_or_else(|e| panic!("stock `{sql}`: {e}"));
    }
    let failed = db.execute_batch(statement).is_err();
    (
        failed,
        reads.iter().map(|sql| stock_rows(&db, sql)).collect(),
    )
}

async fn frank_outcome(
    path: String,
    setup: &[String],
    statement: &str,
    reads: &[&str],
    label: &str,
) -> Outcome {
    let conn = Connection::open(path)
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite open: {e}"));
    for sql in setup {
        conn.execute(sql)
            .await
            .unwrap_or_else(|e| panic!("[{label}] fsqlite `{sql}`: {e}"));
    }
    let failed = conn.execute(statement).await.is_err();
    let mut rows = Vec::with_capacity(reads.len());
    for sql in reads {
        rows.push(frank_rows(&conn, sql, label).await);
    }
    conn.close()
        .await
        .unwrap_or_else(|e| panic!("[{label}] fsqlite close: {e}"));
    (failed, rows)
}

fn trigger_setup(create: &str, triggers: &[&str]) -> Vec<String> {
    let mut setup = vec![create.to_owned()];
    setup.extend(SEED.iter().map(|sql| (*sql).to_owned()));
    setup.extend(triggers.iter().map(|sql| (*sql).to_owned()));
    setup.push(ROWS.to_owned());
    setup
}

fn trigger_statements() -> Vec<String> {
    UPDATES
        .iter()
        .map(|sql| (*sql).to_owned())
        .chain(DO_UPDATE.iter().map(|tail| format!("{UPSERT} {tail}")))
        .collect()
}

const TRIGGER_READS: &[&str] = &[
    "SELECT a, n, r FROM t ORDER BY a",
    "SELECT * FROM log ORDER BY rowid",
];

const FK_READS: &[&str] = &["SELECT a, y FROM c ORDER BY a"];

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

#[test]
fn update_and_upsert_trigger_images_match_stock() {
    // Stock premise: NOCASE holds in the image, so the BEFORE and AFTER
    // triggers both see NEW.n = 1 for 'abc'.
    let setup = trigger_setup(TABLES[0].1, TRIGGERS[1].1);
    let (_, premise) = stock_outcome(&setup, UPDATES[0], TRIGGER_READS);
    assert!(
        premise[1].contains(&vec![
            "text:b:abc".to_owned(),
            "int:0".to_owned(),
            "int:1".to_owned(),
            "real:0".to_owned(),
        ]),
        "stock premise: BEFORE sees NEW.n = 1, got {:?}",
        premise[1]
    );

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for (table, create) in TABLES {
            for (triggers, trigger_sql) in TRIGGERS {
                let setup = trigger_setup(create, trigger_sql);
                for statement in trigger_statements() {
                    let expected = stock_outcome(&setup, &statement, TRIGGER_READS);
                    for lane in ["memory", "file"] {
                        case += 1;
                        let label = format!("{lane}/{table}/{triggers}");
                        let actual = frank_outcome(
                            lane_path(&dir, lane, case),
                            &setup,
                            &statement,
                            TRIGGER_READS,
                            &label,
                        )
                        .await;
                        assert_eq!(actual, expected, "[{label}] {statement}");
                    }
                }
            }
        }
    });
}

#[test]
fn update_foreign_key_checks_use_the_stock_new_values() {
    let setup = FK_SCHEMA
        .iter()
        .map(|sql| (*sql).to_owned())
        .collect::<Vec<_>>();
    // Stock premises: the first update is valid, the third violates.
    assert!(
        !stock_outcome(&setup, FK_UPDATES[0], FK_READS).0,
        "stock premise: y = 1 has a parent"
    );
    assert!(
        stock_outcome(&setup, FK_UPDATES[2], FK_READS).0,
        "stock premise: y = 2 has no parent"
    );

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut case = 0_usize;
        for statement in FK_UPDATES {
            let expected = stock_outcome(&setup, statement, FK_READS);
            for lane in ["memory", "file"] {
                case += 1;
                let actual = frank_outcome(
                    lane_path(&dir, lane, case),
                    &setup,
                    statement,
                    FK_READS,
                    lane,
                )
                .await;
                assert_eq!(actual, expected, "[{lane}] {statement}");
            }
        }
    });
}
