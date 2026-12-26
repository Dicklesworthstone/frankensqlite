#![recursion_limit = "512"]

//! bd-az48n: ALTER TABLE on an attached schema's table (ADD COLUMN, RENAME
//! COLUMN, DROP COLUMN, RENAME TO) runs on the attached connection, as every
//! other attached write already did, instead of failing with "not yet
//! supported", and inside an explicit transaction it commits and rolls back
//! with it; a TEMP table's `rootpage` in `sqlite_temp_master` is a positive
//! integer; and schema-qualified table-valued functions / eponymous pragmas
//! (`temp.pragma_table_info(...)`, `aux.json_each(...)`, `temp.pragma_database_list`)
//! follow SQLite's `sqlite3LocateTable` catalog lookup and fallback semantics.
//! Compared with stock SQLite (rusqlite).
//!
//! Not covered: after RENAME TO, stock stores every reference to the table as
//! `"new"` (always quoted) where FrankenSQLite quotes it only when needed, in
//! the MAIN schema too (tracked separately under `bd-w4pr1.29`), so the stored
//! text is compared only before the rename.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("X'{}'", b.len()),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("X'{}'", b.len()),
    }
}

async fn frank(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e}>")]],
    }
}

fn stock(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(
            rusqlite::Error::SqliteFailure(_, Some(m)) | rusqlite::Error::SqlInputError { msg: m, .. },
        ) => return vec![vec![format!("<ERR {m}>")]],
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    match st
        .query_map([], |row| {
            Ok((0..n)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
    {
        Ok(rows) => rows,
        Err(rusqlite::Error::SqliteFailure(_, Some(m))) => vec![vec![format!("<ERR {m}>")]],
        Err(e) => vec![vec![format!("<ERR {e}>")]],
    }
}

/// Phases of statements run on both engines; each outcome (ok / error
/// message) is compared, then every query of the phase.
const PHASES: &[(&[&str], &[&str])] = &[
    (
        &[
            "CREATE TEMP TABLE tt(x INTEGER PRIMARY KEY, y TEXT DEFAULT 'q')",
            "CREATE TABLE m(a)",
            "ATTACH ':memory:' AS aux",
            "CREATE TABLE aux.t(a, b, d)",
            "CREATE INDEX aux.ix ON t(b)",
            "INSERT INTO aux.t VALUES (1, 2, 3)",
            "BEGIN",
            "ALTER TABLE aux.t ADD COLUMN z DEFAULT 9",
            "SELECT z FROM aux.t",
            "ROLLBACK",
            "BEGIN",
            "ALTER TABLE aux.t ADD COLUMN c DEFAULT 7",
            "COMMIT",
            "ALTER TABLE aux.t RENAME COLUMN b TO bb",
            "ALTER TABLE aux.t DROP COLUMN d",
        ],
        &[
            "SELECT type, name, tbl_name, rootpage > 0, typeof(rootpage) FROM sqlite_temp_master ORDER BY name",
            "SELECT type, name, tbl_name, rootpage > 0, typeof(rootpage) FROM temp.sqlite_master ORDER BY name",
            "SELECT * FROM aux.t",
            "SELECT z FROM aux.t",
            "PRAGMA aux.table_info(t)",
            "SELECT type, name, tbl_name, sql FROM aux.sqlite_master ORDER BY name",
            "SELECT name FROM main.sqlite_master ORDER BY name",
        ],
    ),
    (
        &[
            "ALTER TABLE aux.t RENAME TO t2",
            "INSERT INTO aux.t2 VALUES (4, 5, 6)",
        ],
        &[
            "SELECT * FROM aux.t2 ORDER BY a",
            "SELECT * FROM aux.t",
            "PRAGMA aux.table_info(t2)",
            "SELECT type, name, tbl_name FROM aux.sqlite_master ORDER BY name",
            "SELECT bb FROM aux.t2 INDEXED BY ix WHERE bb = 5",
        ],
    ),
];

/// Runs every phase against both engines. With `file_backed`, each engine
/// attaches its own database file, and stock then opens FrankenSQLite's
/// altered file: `integrity_check` must pass and its rows must match.
async fn run_phases(file_backed: bool) -> Vec<String> {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("frank.db");
    let (frank_aux, stock_aux) = if file_backed {
        (
            dir.path().join("frank_aux.db").to_str().expect("utf-8 path").to_owned(),
            dir.path().join("stock_aux.db").to_str().expect("utf-8 path").to_owned(),
        )
    } else {
        (":memory:".to_owned(), ":memory:".to_owned())
    };
    let f = Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open");
    let r = rusqlite::Connection::open_in_memory().expect("stock open");
    let mut failures = Vec::new();
    for (steps, queries) in PHASES {
        for sql in *steps {
            let (frank_sql, stock_sql) = if sql.starts_with("ATTACH") {
                (
                    format!("ATTACH '{frank_aux}' AS aux"),
                    format!("ATTACH '{stock_aux}' AS aux"),
                )
            } else {
                ((*sql).to_owned(), (*sql).to_owned())
            };
            let fo = match f.execute(&frank_sql).await {
                Ok(_) => "ok".to_owned(),
                Err(e) => format!("error: {e}"),
            };
            let so = match r.execute_batch(&stock_sql) {
                Ok(()) => "ok".to_owned(),
                Err(rusqlite::Error::SqliteFailure(_, Some(m))) => format!("error: {m}"),
                Err(e) => format!("error: {e}"),
            };
            if fo != so {
                failures.push(format!("`{sql}`: frank {fo:?} vs stock {so:?}"));
            }
        }
        for sql in *queries {
            let (fv, sv) = (frank(&f, sql).await, stock(&r, sql));
            if fv != sv {
                failures.push(format!("`{sql}`:\n  frank {fv:?}\n  stock {sv:?}"));
            }
        }
    }
    f.close().await.expect("close");
    if file_backed {
        let reopened = rusqlite::Connection::open(&frank_aux).expect("stock opens frank aux");
        for sql in ["PRAGMA integrity_check", "SELECT * FROM t2 ORDER BY a"] {
            let (fv, sv) = (stock(&reopened, sql), stock(&r, &sql.replace("t2", "aux.t2")));
            let sv = if sql.starts_with("PRAGMA") {
                vec![vec!["'ok'".to_owned()]]
            } else {
                sv
            };
            if fv != sv {
                failures.push(format!(
                    "stock reading frank's aux file, `{sql}`:\n  got {fv:?}\n  want {sv:?}"
                ));
            }
        }
    }
    failures
}

#[test]
fn temp_and_attached_schemas_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for file_backed in [false, true] {
            for failure in run_phases(file_backed).await {
                failures.push(format!("[file_backed={file_backed}] {failure}"));
            }
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

#[test]
fn schema_qualified_tvf_and_attached_pragma_table_info_match_stock() {
    let setup = [
        "CREATE TABLE m(ma INT, mb TEXT)",
        "CREATE TEMP TABLE tt(tx INTEGER PRIMARY KEY, ty TEXT)",
        "CREATE INDEX tix ON tt(ty)",
        "CREATE TEMP VIEW tv AS SELECT tx FROM tt",
        "CREATE TEMP TRIGGER ttr AFTER INSERT ON tt BEGIN SELECT 1; END",
        "ATTACH ':memory:' AS aux",
        "CREATE TABLE aux.c(ax INT, ay TEXT)",
        "CREATE INDEX aux.cix ON c(ax)",
        "CREATE VIEW aux.cv AS SELECT ax FROM c",
        "CREATE TABLE main.json_each(z INT)",
        "INSERT INTO main.json_each VALUES (99)",
        "CREATE TABLE main.pragma_database_list(z INT)",
        "INSERT INTO main.pragma_database_list VALUES (77)",
    ];
    let queries = [
        // Attached pragma_table_info / table_xinfo / index_list / index_info (qualified & unqualified).
        "SELECT cid, name, type FROM pragma_table_info('c', 'aux') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('c') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('c', NULL) ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('c', 'main') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('c', 'temp') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('tt', 'temp') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('m', 'main') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('c', 'nosuch') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_info('cv') ORDER BY cid",
        "SELECT cid, name, type FROM pragma_table_xinfo('c') ORDER BY cid",
        "SELECT name FROM pragma_index_list('c') ORDER BY name",
        "SELECT seqno, cid, name FROM pragma_index_info('cix') ORDER BY seqno",
        "PRAGMA table_info(c)",
        "PRAGMA index_list(c)",
        "PRAGMA index_info(cix)",
        // Schema-qualified table-valued pragmas and json_each (matching SQLite's sqlite3LocateTable).
        "SELECT cid, name, type FROM temp.pragma_table_info('c', 'aux') ORDER BY cid",
        "SELECT cid, name, type FROM main.pragma_table_info('c', 'aux') ORDER BY cid",
        "SELECT cid, name, type FROM aux.pragma_table_info('c') ORDER BY cid",
        "SELECT cid, name, type FROM temp.pragma_table_info('tt') ORDER BY cid",
        "SELECT cid, name, type FROM temp.pragma_table_info('m') ORDER BY cid",
        "SELECT cid, name, type FROM nosuch.pragma_table_info('m') ORDER BY cid",
        "SELECT value FROM temp.json_each('[1, 2]') ORDER BY value",
        "SELECT value FROM aux.json_each('[3]')",
        "SELECT value FROM nosuch.json_each('[4]')",
        // Shadowing: real table in main blocks main.tvf(...), while temp.tvf(...) still hits eponymous.
        "SELECT * FROM main.json_each('[1]')",
        "SELECT * FROM json_each('[1]')",
        "SELECT z FROM main.json_each",
        "SELECT z FROM main.pragma_database_list",
        "SELECT count(*) FROM temp.pragma_database_list",
        "SELECT count(*) FROM aux.pragma_database_list",
        "SELECT count(*) FROM nosuch.pragma_database_list",
        "SELECT count(*) FROM temp.pragma_database_list()",
        "SELECT * FROM main.pragma_database_list()",
        // Non-vtab table called as TVF, and unknown schema-qualified TVF.
        "SELECT * FROM main.m(1)",
        "SELECT * FROM main.sqlite_master(1)",
        "SELECT * FROM temp.sqlite_master(1)",
        "SELECT * FROM aux.sqlite_master(1)",
        "SELECT * FROM nosuch.sqlite_master(1)",
        "SELECT * FROM nosuch.nosuch_tvf(1)",
        // Subquery and CTE interaction with schema-qualified TVFs / parenless pragmas.
        "SELECT (SELECT count(*) FROM temp.pragma_table_info('c', 'aux'))",
        "SELECT (SELECT sum(value) FROM temp.json_each('[10, 20, 30]'))",
        "WITH pragma_database_list(x) AS (SELECT 1) SELECT count(*) FROM temp.pragma_database_list",
        // TEMP catalog rootpage checks across table, index, view, trigger.
        "SELECT type, name, rootpage > 0, typeof(rootpage) FROM sqlite_temp_master ORDER BY type, name",
        "SELECT type, name, rootpage > 0, typeof(rootpage) FROM temp.sqlite_master ORDER BY type, name",
    ];

    let r = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in setup {
        r.execute_batch(sql).expect(sql);
    }

    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = if file_backed {
                dir.path()
                    .join("bd_az48n_tvf.db")
                    .to_str()
                    .expect("utf-8")
                    .to_owned()
            } else {
                ":memory:".to_owned()
            };
            let f = Connection::open(&path).await.expect("frank open");
            for sql in setup {
                f.execute(sql).await.expect(sql);
            }
            for sql in queries {
                let (fv, sv) = (frank(&f, sql).await, stock(&r, sql));
                if fv != sv {
                    failures.push(format!(
                        "[file_backed={file_backed}] `{sql}`:\n  frank {fv:?}\n  stock {sv:?}"
                    ));
                }
            }
            f.close().await.expect("close");
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// What `frank` answers when the statement is prepared first, as Python and
/// every C program do it.
async fn frank_prepared(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    let answer = match f.prepare(sql).await {
        Ok(statement) => statement.query().await,
        Err(e) => Err(e),
    };
    match answer {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e}>")]],
    }
}

/// Runs `script` on both engines and reports every statement whose rows or
/// error differ. Every statement runs through `query`, as the shell runs it.
/// With `prepared`, one that returns rows is prepared and then queried, and
/// one that returns none runs through `execute`, which compiles it.
async fn compare_script(name: &str, script: &[&str], prepared: bool, failures: &mut Vec<String>) {
    let f = Connection::open(":memory:").await.expect("open");
    let r = rusqlite::Connection::open_in_memory().expect("stock open");
    for sql in script {
        let returns_rows = r
            .prepare(sql)
            .is_ok_and(|statement| statement.column_count() > 0);
        let (ours, theirs) = if prepared && !returns_rows {
            let ours = match f.execute(sql).await {
                Ok(_) => Vec::new(),
                Err(e) => vec![vec![format!("<ERR {e}>")]],
            };
            (ours, stock(&r, sql))
        } else if prepared {
            (frank_prepared(&f, sql).await, stock(&r, sql))
        } else {
            (frank(&f, sql).await, stock(&r, sql))
        };
        if ours != theirs {
            failures.push(format!(
                "[{name}, prepared={prepared}] `{sql}`:\n  frank {ours:?}\n  stock {theirs:?}"
            ));
        }
    }
    f.close().await.expect("close");
}

fn assert_scripts_match_stock(scripts: &'static [(&'static str, &'static [&'static str])]) {
    asupersync::test_utils::run_test(move || async move {
        let mut failures = Vec::new();
        for (name, script) in scripts {
            for prepared in [false, true] {
                Box::pin(compare_script(name, script, prepared, &mut failures)).await;
            }
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-attdm: a bare name means TEMP's table, then MAIN's, then the first
/// attached database's that has it. Only SELECT followed that; every write,
/// ALTER TABLE and DROP failed with "no such table".
#[test]
fn bare_names_reach_objects_only_an_attached_database_has() {
    assert_scripts_match_stock(&[
        (
            "writes",
            &[
                "ATTACH ':memory:' AS x",
                "ATTACH ':memory:' AS y",
                "CREATE TABLE x.t(id INTEGER PRIMARY KEY, a UNIQUE, b DEFAULT 'd')",
                "CREATE TABLE y.t(only_y)",
                "CREATE TABLE y.u(k, v)",
                "CREATE TABLE x.log(m)",
                "CREATE TRIGGER x.g AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.id); END",
                "INSERT INTO t(a) VALUES (10), (20)",
                "SELECT last_insert_rowid(), changes(), total_changes()",
                "INSERT OR IGNORE INTO t VALUES (1, 99, 'i'), (3, 20, 'i'), (4, 40, 'i')",
                "INSERT OR REPLACE INTO t VALUES (9, 40, 'r')",
                "INSERT INTO t VALUES (9, 1, 'u') ON CONFLICT(id) DO UPDATE SET b = excluded.b || 'p'",
                "INSERT INTO t VALUES (9, 1, 'u')",
                "INSERT INTO t(a, nope) VALUES (1, 2)",
                "INSERT INTO t(a) VALUES (50) RETURNING id, a, b",
                "UPDATE t SET b = t.b || '!' WHERE t.id < 3",
                "UPDATE OR REPLACE t SET a = 10 WHERE id = 2",
                "SELECT * FROM t ORDER BY id",
                "SELECT * FROM log ORDER BY m",
                "INSERT INTO u SELECT id, a FROM t",
                "UPDATE u SET v = (SELECT max(k) FROM u)",
                "SELECT * FROM u ORDER BY k",
                "UPDATE t SET b = (SELECT count(*) FROM u) WHERE id = 9",
                "DELETE FROM u WHERE EXISTS (SELECT 1 FROM u AS o WHERE o.k < u.k - 5)",
                "DELETE FROM u WHERE k IN (SELECT id FROM t WHERE a = 10)",
                "SELECT * FROM u ORDER BY k",
                "WITH q(n) AS (SELECT 7) INSERT INTO u SELECT n, n FROM q",
                "WITH q(n) AS (SELECT 8) UPDATE u SET v = (SELECT n FROM q)",
                "SELECT * FROM u ORDER BY k",
                "WITH q(n) AS (SELECT 8) DELETE FROM u WHERE v IN (SELECT n FROM q)",
                "SELECT count(*) FROM u",
                "BEGIN",
                "INSERT INTO t(a) VALUES (60)",
                "SELECT count(*) FROM t",
                "ROLLBACK",
                "SELECT count(*) FROM t",
                "SELECT count(*) FROM y.t",
            ],
        ),
        (
            "schema changes",
            &[
                "ATTACH ':memory:' AS x",
                "ATTACH ':memory:' AS y",
                "CREATE TABLE x.t(a, b)",
                "INSERT INTO x.t VALUES (1, 2)",
                "CREATE TABLE y.t(only_y)",
                "CREATE TABLE y.u(k)",
                "ALTER TABLE t ADD COLUMN c DEFAULT 5",
                "ALTER TABLE t RENAME COLUMN c TO d",
                "ALTER TABLE t DROP COLUMN a",
                "SELECT * FROM t",
                "ALTER TABLE u RENAME TO w",
                "INSERT INTO w VALUES (3)",
                "SELECT * FROM y.w",
                "CREATE INDEX x.ib ON t(b)",
                "CREATE VIEW x.vt AS SELECT b FROM t",
                "CREATE TRIGGER x.g AFTER INSERT ON t BEGIN SELECT 1; END",
                "SELECT type, name FROM x.sqlite_schema ORDER BY name",
                "DROP INDEX ib",
                "DROP TRIGGER g",
                "DROP TABLE vt",
                "DROP VIEW vt",
                "SELECT type, name FROM x.sqlite_schema ORDER BY name",
                "DROP TABLE t",
                "INSERT INTO t VALUES ('y')",
                "SELECT * FROM t",
                "SELECT name FROM x.sqlite_schema",
                "DETACH y",
                "DROP TABLE IF EXISTS y.t",
                "DROP INDEX IF EXISTS y.i",
                "DROP VIEW IF EXISTS y.v",
                "DROP TRIGGER IF EXISTS y.g",
                "DROP TABLE y.t",
                "DROP INDEX y.i",
            ],
        ),
        (
            "local names stay local",
            &[
                "ATTACH ':memory:' AS x",
                "CREATE TABLE x.t(a)",
                "INSERT INTO t VALUES ('x')",
                "CREATE TABLE t(a)",
                "INSERT INTO t VALUES ('main')",
                "CREATE TEMP TABLE t(a)",
                "INSERT INTO t VALUES ('temp')",
                "UPDATE t SET a = a || '!'",
                "SELECT * FROM x.t",
                "SELECT * FROM main.t",
                "SELECT * FROM temp.t",
                "DROP TABLE t",
                "DELETE FROM t",
                "SELECT * FROM x.t",
                "SELECT * FROM main.t",
                "INSERT INTO nowhere VALUES (1)",
                "UPDATE nowhere SET a = 1",
                "DELETE FROM nowhere",
                "ALTER TABLE nowhere ADD COLUMN c",
                "DROP TABLE nowhere",
                "DROP TABLE IF EXISTS nowhere",
                "DROP VIEW nowhere",
                "DROP INDEX nowhere",
                "DROP TRIGGER nowhere",
            ],
        ),
        // bd-barea: SELECT refused these bare names, and did not look at the
        // index of an attached table joined with one of MAIN.
        (
            "index hints",
            &[
                "ATTACH ':memory:' AS x",
                "ATTACH ':memory:' AS y",
                "CREATE TABLE here(a)",
                "INSERT INTO here VALUES (1), (3)",
                "CREATE TABLE x.t(a, b)",
                "CREATE INDEX x.i ON t(a)",
                "CREATE INDEX x.p ON t(b) WHERE b > 3",
                "CREATE VIEW x.seen AS SELECT a FROM t",
                "INSERT INTO t VALUES (1, 2), (3, 4)",
                "CREATE TABLE y.t(only_y)",
                "CREATE INDEX y.oy ON t(only_y)",
                "SELECT b FROM t INDEXED BY i WHERE a = 1",
                "SELECT s.b FROM t AS s INDEXED BY i WHERE s.a = 1",
                "SELECT b FROM (SELECT b FROM t INDEXED BY i WHERE a = 1)",
                "SELECT (SELECT b FROM t INDEXED BY i WHERE a = 1)",
                "SELECT a FROM here WHERE a IN (SELECT a FROM t INDEXED BY i WHERE a > 1)",
                "SELECT b FROM t INDEXED BY i WHERE a = 1 UNION ALL SELECT a FROM here",
                "SELECT here.a, t.b FROM t INDEXED BY i LEFT JOIN here ON here.a = t.a WHERE t.a = 1",
                "SELECT here.a, s.b FROM here, x.t AS s INDEXED BY i WHERE s.a = here.a ORDER BY 1",
                "SELECT b FROM t INDEXED BY p WHERE b > 3",
                "INSERT INTO here SELECT b FROM t INDEXED BY i WHERE a = 3",
                "SELECT a FROM here ORDER BY a",
                "UPDATE t INDEXED BY i SET b = 9 WHERE a = 1",
                "DELETE FROM t INDEXED BY i WHERE a = 3",
                "SELECT * FROM x.t",
                "SELECT b FROM t INDEXED BY p WHERE a = 1",
                "SELECT b FROM t INDEXED BY nosuch WHERE a = 1",
                "SELECT b FROM t INDEXED BY oy WHERE a = 1",
                "SELECT s.b FROM here, x.t AS s INDEXED BY nosuch WHERE s.a = here.a",
                "SELECT s.b FROM here, x.t AS s INDEXED BY p WHERE s.a = here.a",
                "SELECT s.b FROM here, t AS s INDEXED BY nosuch WHERE s.a = here.a",
                "SELECT a FROM seen INDEXED BY i",
                "SELECT a FROM x.seen INDEXED BY i",
                "SELECT a FROM nosuch INDEXED BY i",
                "SELECT a FROM x.nosuch INDEXED BY i",
                "SELECT a FROM nosuch.t INDEXED BY i",
                "UPDATE t INDEXED BY nosuch SET b = 9",
                "DELETE FROM t INDEXED BY nosuch",
                "CREATE TABLE t(a, b)",
                "SELECT b FROM t INDEXED BY i WHERE a = 1",
                "SELECT b FROM x.t INDEXED BY i WHERE a = 1",
            ],
        ),
        (
            "reads",
            &[
                "ATTACH ':memory:' AS x",
                "ATTACH ':memory:' AS y",
                "CREATE TABLE x.one(o TEXT)",
                "CREATE TABLE y.one(o TEXT)",
                "CREATE TABLE y.n(z INTEGER, w)",
                "CREATE VIEW x.v AS SELECT o || '!' AS loud FROM one",
                "INSERT INTO one VALUES ('x')",
                "INSERT INTO y.one VALUES ('y')",
                "INSERT INTO n VALUES (1, 'a'), (2, 'b'), (3, 'b')",
                "SELECT * FROM one",
                "SELECT o FROM one",
                "SELECT one.o, rowid FROM one",
                "SELECT x.one.o FROM one",
                "SELECT y.one.o FROM one",
                "SELECT * FROM v",
                "SELECT p.* FROM n AS p WHERE p.z > 1 ORDER BY z",
                "SELECT w, count(*), max(z) FROM n GROUP BY w ORDER BY w",
                "SELECT count(*) FROM n",
                "SELECT DISTINCT w FROM n ORDER BY 1 LIMIT 1 OFFSET 1",
                "SELECT z, sum(z) OVER (ORDER BY z) FROM n ORDER BY z",
                "SELECT * FROM one, n WHERE z = 2",
                "SELECT * FROM (SELECT z FROM n) ORDER BY z",
                "SELECT (SELECT max(z) FROM n), 2 IN (SELECT z FROM n)",
                "SELECT z FROM n UNION SELECT o FROM one ORDER BY 1",
                "WITH c AS (SELECT z FROM n) SELECT * FROM c ORDER BY z",
                "WITH n(z) AS (SELECT 'shadow') SELECT * FROM n",
                "CREATE INDEX y.nz ON n(z)",
                "SELECT w FROM n WHERE z = 2",
                "SELECT nope FROM n",
                "SELECT * FROM nowhere",
                "INSERT INTO n VALUES (4, 'c') RETURNING z, w",
                "UPDATE n SET w = 'd' WHERE z = 4 RETURNING w",
                "DELETE FROM n WHERE z = 4 RETURNING *",
                "DETACH y",
                "SELECT count(*) FROM n",
            ],
        ),
    ]);
}

/// The meaning of a bare name is looked up again for every execution of a
/// statement that was prepared before a table of that name came or went. It
/// then answers as a statement does that SQLite prepares at that moment.
///
/// SQLite's own held statement keeps the database its name meant, until the
/// schema of a database it uses changes: after `CREATE TABLE x.t` it still
/// reads `y.t`, where the same text prepared anew reads `x.t`.
#[test]
fn a_prepared_select_follows_a_bare_name_from_database_to_database() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("open");
        let r = rusqlite::Connection::open_in_memory().expect("stock open");
        for sql in [
            "ATTACH ':memory:' AS x",
            "ATTACH ':memory:' AS y",
            "CREATE TABLE y.t(a)",
            "INSERT INTO y.t VALUES ('y')",
        ] {
            f.execute(sql).await.expect(sql);
            r.execute_batch(sql).expect(sql);
        }
        let select = "SELECT a FROM t WHERE a > ''";
        let ours = f.prepare(select).await.expect("prepare");
        for step in [
            "SELECT 1",
            "CREATE TABLE x.t(a)",
            "INSERT INTO x.t VALUES ('x')",
            "CREATE TABLE main.t(a)",
            "INSERT INTO main.t VALUES ('main')",
            "CREATE TEMP TABLE t(a)",
            "INSERT INTO temp.t VALUES ('temp')",
            "DROP TABLE temp.t",
            "DROP TABLE main.t",
            "DROP TABLE x.t",
            "DROP TABLE y.t",
            "CREATE TABLE y.t(a)",
            "INSERT INTO y.t VALUES ('again')",
        ] {
            f.query(step).await.expect(step);
            r.execute_batch(step).expect(step);
            let ours = match ours.query().await {
                Ok(rows) => rows
                    .iter()
                    .map(|row| tag_f(&row.values()[0]))
                    .collect::<Vec<_>>(),
                Err(e) => vec![format!("<ERR {e}>")],
            };
            let theirs: Vec<String> = stock(&r, select).into_iter().flatten().collect();
            assert_eq!(ours, theirs, "after `{step}`");
        }
        drop(ours);
        f.close().await.expect("close");
    });
}

/// bd-retat: a RETURNING clause has the columns of the table the statement
/// changes, whichever database has it, also when MAIN has another table of the
/// same name (`t` here), and those of a view. A prepared `RETURNING *` on any
/// but a MAIN or TEMP table had one column named `*`, and callers that size
/// their rows by the names lost the others.
#[test]
fn prepared_returning_has_the_columns_of_its_own_target() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.expect("open");
        let r = rusqlite::Connection::open_in_memory().expect("stock open");
        for sql in [
            "CREATE TABLE t(Id INTEGER PRIMARY KEY, a REAL)",
            "ATTACH ':memory:' AS other",
            "CREATE TABLE other.o(k INTEGER PRIMARY KEY, a REAL, b TEXT)",
            "CREATE TABLE other.t(x TEXT, y TEXT)",
            "CREATE VIEW v AS SELECT Id AS n, a, a || '' AS made FROM t",
            "CREATE TRIGGER vi INSTEAD OF INSERT ON v
             BEGIN INSERT INTO t VALUES (NEW.n, NEW.a); END",
            "CREATE TRIGGER vu INSTEAD OF UPDATE ON v
             BEGIN UPDATE t SET a = NEW.a WHERE Id = OLD.n; END",
            "CREATE TRIGGER vd INSTEAD OF DELETE ON v
             BEGIN DELETE FROM t WHERE Id = OLD.n; END",
        ] {
            f.execute(sql).await.expect(sql);
            r.execute_batch(sql).expect(sql);
        }
        let mut wrong = Vec::new();
        for sql in [
            "INSERT INTO other.o VALUES (1, 1, 'q') RETURNING *",
            "INSERT INTO o VALUES (2, 1.5, 'q') RETURNING *",
            "INSERT INTO o VALUES (3, 1.5, 'q') RETURNING K, B AS bee, *",
            "INSERT INTO other.t VALUES ('x', 'y') RETURNING *",
            "INSERT INTO other.t VALUES ('x', 'y') RETURNING X, rowid, x || y",
            "INSERT INTO t VALUES (7, 8) RETURNING *",
            "INSERT INTO t VALUES (8, 8) RETURNING ID, rowid, A",
            "UPDATE other.o SET a = 2 WHERE k = 1 RETURNING *",
            "UPDATE o SET a = 2 WHERE k = 2 RETURNING rowid, A",
            "UPDATE other.t SET y = 'z' RETURNING *",
            "DELETE FROM other.t WHERE rowid = 1 RETURNING *",
            "DELETE FROM o WHERE k = 1 RETURNING *",
            // The values of an INSERT into a view reach its trigger as they
            // are, and RETURNING as the column's type.
            "INSERT INTO v VALUES (20, 2, 3) RETURNING *",
            "INSERT INTO v VALUES (21, 2, 3) RETURNING N, A, made, a || 'x', a + 1",
            "INSERT INTO v(n, a) VALUES (22, '2'), (23, NULL) RETURNING *",
            "UPDATE v SET a = 5 WHERE n = 20 RETURNING *",
            "DELETE FROM v WHERE n = 20 RETURNING *",
            "SELECT * FROM t",
            "SELECT * FROM other.t",
            "SELECT * FROM other.o",
        ] {
            let ours = f.prepare(sql).await.expect(sql);
            let mut theirs = r.prepare(sql).expect(sql);
            let names: Vec<String> = theirs.column_names().map(str::to_owned).collect();
            if ours.column_names() != names {
                wrong.push(format!("{sql}: named {:?}, not {names:?}", ours.column_names()));
            }
            let rows: Vec<Vec<String>> = ours
                .query()
                .await
                .expect(sql)
                .iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect();
            let width = theirs.column_count();
            let expected: Vec<Vec<String>> = theirs
                .query_map([], |row| {
                    (0..width)
                        .map(|column| row.get(column).map(|value| tag_r(&value)))
                        .collect()
                })
                .and_then(Iterator::collect)
                .expect(sql);
            if rows != expected {
                wrong.push(format!("{sql}: {rows:?}, not {expected:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
        f.close().await.expect("close");
    });
}

/// bd-tmpwr: a TEMP table declared WITHOUT ROWID took every INSERT and always
/// read back empty. Scans carry an ORDER BY: the rows are kept in insertion
/// order, where stock's unordered scan happens to follow the key.
#[test]
fn temp_without_rowid_tables_hold_their_rows() {
    assert_scripts_match_stock(&[
        (
            "one-column key",
            &[
                "CREATE TABLE seed(z INTEGER PRIMARY KEY)",
                "INSERT INTO seed VALUES (77)",
                "CREATE TEMP TABLE w(id INTEGER PRIMARY KEY, a, b) WITHOUT ROWID",
                "INSERT INTO w VALUES (3, 'a', 'z'), (1, 'a', 'x'), (2, 'b', 'y')",
                "SELECT last_insert_rowid(), changes(), total_changes()",
                "SELECT * FROM w ORDER BY id",
                "SELECT count(*), min(id), max(id) FROM w",
                "SELECT b FROM w WHERE id = 2",
                "SELECT id FROM w WHERE id > 1 ORDER BY id DESC",
                "SELECT id FROM w WHERE a = 'a' ORDER BY id",
                "INSERT INTO w VALUES (2, 0, 0)",
                "INSERT INTO w VALUES (NULL, 0, 0)",
                "INSERT INTO w SELECT NULL, z, z FROM seed",
                "INSERT INTO w(a) SELECT z FROM seed",
                "UPDATE w SET id = NULL WHERE id = 1",
                "INSERT INTO w(rowid, id) VALUES (1, 9)",
                "INSERT INTO w VALUES ('4', 0, 0)",
                "SELECT id, typeof(id) FROM w WHERE id = 4",
                "INSERT OR IGNORE INTO w VALUES (2, 0, 0), (5, 'n', 'n')",
                "INSERT OR REPLACE INTO w VALUES (2, 'r', 'r')",
                "INSERT INTO w VALUES (2, 'q', 'q') ON CONFLICT(id) DO UPDATE SET b = excluded.b || w.b",
                "INSERT INTO w VALUES (6, 6, 6) RETURNING id, a",
                "UPDATE w SET b = b || '!' WHERE a = 'a'",
                "UPDATE w SET id = id + 10 WHERE id > 4",
                "UPDATE w SET id = 1 WHERE id = 2",
                "UPDATE OR REPLACE w SET id = 1 WHERE id = 2",
                "SELECT * FROM w ORDER BY id",
                "DELETE FROM w WHERE id = 1",
                "SELECT changes()",
                "BEGIN",
                "DELETE FROM w",
                "INSERT INTO w VALUES (100, 1, 1)",
                "SAVEPOINT s",
                "INSERT INTO w VALUES (101, 1, 1)",
                "ROLLBACK TO s",
                "SELECT id FROM w ORDER BY id",
                "ROLLBACK",
                "SELECT id FROM w ORDER BY id",
            ],
        ),
        (
            "with other tables",
            &[
                "CREATE TABLE temp.w(k TEXT, n INTEGER, v, PRIMARY KEY(k COLLATE NOCASE, n DESC), UNIQUE(v)) WITHOUT ROWID",
                "INSERT INTO w VALUES ('a', 1, 'p'), ('B', 1, 'q'), ('a', 2, 'r')",
                "INSERT INTO w VALUES ('A', 1, 's')",
                "INSERT INTO w VALUES ('c', 1, 'p')",
                "SELECT * FROM w ORDER BY v",
                "CREATE TABLE q(k)",
                "INSERT INTO q VALUES ('a'), ('b'), ('z')",
                "SELECT q.k, w.v FROM q JOIN w ON w.k = q.k ORDER BY w.v",
                "SELECT q.k, w.v FROM q LEFT JOIN w ON w.k = q.k COLLATE NOCASE ORDER BY q.k, w.v",
                "SELECT k FROM q WHERE k IN (SELECT k FROM w)",
                "SELECT k, count(*) FROM w GROUP BY k ORDER BY k",
                "INSERT INTO q SELECT v FROM w",
                "SELECT k FROM q ORDER BY k",
                "CREATE TABLE c AS SELECT * FROM w",
                "SELECT * FROM c ORDER BY v",
                "CREATE INDEX temp.wi ON w(n)",
                "SELECT v FROM w WHERE n = 1 ORDER BY v",
                "CREATE TEMP TRIGGER g AFTER INSERT ON q BEGIN INSERT INTO w VALUES (new.k, 50, new.k || '#'); END",
                "INSERT INTO q VALUES ('t')",
                "SELECT * FROM w WHERE n = 50",
                "ALTER TABLE w ADD COLUMN extra DEFAULT 7",
                "SELECT v, extra FROM w ORDER BY v",
                "PRAGMA table_list(w)",
                "PRAGMA table_info(w)",
                "PRAGMA index_list(w)",
                "SELECT type, name, tbl_name FROM sqlite_temp_schema ORDER BY name",
                "DROP TABLE w",
                "SELECT type, name FROM sqlite_temp_schema",
            ],
        ),
        (
            "STRICT, a hidden main table",
            &[
                "CREATE TABLE w(k TEXT PRIMARY KEY DESC, v) WITHOUT ROWID",
                "INSERT INTO w VALUES ('m1', 1), ('m2', 2)",
                "CREATE TEMP TABLE w(id INT PRIMARY KEY, v ANY) STRICT, WITHOUT ROWID",
                "INSERT INTO w VALUES (1, 'old')",
                "INSERT OR REPLACE INTO w VALUES (1, 'new'), (2, 'two')",
                "INSERT INTO w VALUES ('x', 'two')",
                "SELECT * FROM w ORDER BY id",
                "INSERT INTO main.w VALUES ('m3', 3)",
                "SELECT * FROM main.w ORDER BY k",
                "SELECT k FROM main.w WHERE k < 'm3' ORDER BY k DESC",
                "DROP TABLE w",
                "SELECT * FROM w ORDER BY k",
            ],
        ),
    ]);
}

/// bd-temp-wr-order-593sn: the key of a TEMP table WITHOUT ROWID is held in an
/// index of its own, and the catalog showed it: `index_xinfo` listed a rowid
/// and nothing under the table's name, `foreign_key_check` gave rowids, and a
/// key that repeats a term was an index in `sqlite_temp_schema`.
#[test]
fn a_temp_without_rowid_key_is_the_table_in_the_catalog() {
    assert_scripts_match_stock(&[
        (
            "beside other keys and indexes",
            &[
                "CREATE TEMP TABLE a(v TEXT, k TEXT COLLATE NOCASE, id INTEGER, g AS (id + 1), UNIQUE(k), PRIMARY KEY(k, id DESC), UNIQUE(id)) WITHOUT ROWID",
                "CREATE INDEX temp.ax ON a(v DESC) WHERE v > 'a'",
                "CREATE INDEX temp.ay ON a(lower(v), id)",
                "PRAGMA temp.index_list(a)",
                "PRAGMA temp.index_info(a)",
                "PRAGMA temp.index_xinfo(a)",
                "PRAGMA index_xinfo(a)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_a_1)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_a_2)",
                "PRAGMA temp.index_info(sqlite_autoindex_a_2)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_a_3)",
                "PRAGMA temp.index_xinfo(ax)",
                "PRAGMA temp.index_xinfo(ay)",
                "PRAGMA temp.table_xinfo(a)",
                "ALTER TABLE temp.a RENAME TO renamed",
                "ALTER TABLE temp.renamed RENAME COLUMN k TO kk",
                "PRAGMA temp.index_list(renamed)",
                "PRAGMA temp.index_xinfo(renamed)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_renamed_2)",
                "SELECT type, name, tbl_name FROM sqlite_temp_schema ORDER BY name",
            ],
        ),
        (
            "one column under two collations",
            &[
                "CREATE TEMP TABLE u(k TEXT, v, UNIQUE(k COLLATE BINARY), PRIMARY KEY(k COLLATE NOCASE)) WITHOUT ROWID",
                "PRAGMA temp.index_list(u)",
                "PRAGMA temp.index_xinfo(u)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_u_1)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_u_2)",
                "SELECT type, name FROM sqlite_temp_schema ORDER BY name",
                "INSERT INTO u VALUES ('a', 1)",
                "INSERT INTO u VALUES ('A', 2)",
                "CREATE TABLE m(k TEXT, v, UNIQUE(k COLLATE BINARY), PRIMARY KEY(k COLLATE NOCASE)) WITHOUT ROWID",
                "PRAGMA index_list(m)",
                "PRAGMA index_xinfo(m)",
            ],
        ),
        (
            "a term repeated",
            &[
                "CREATE TEMP TABLE c(k TEXT, v, PRIMARY KEY(k, k COLLATE NOCASE, v, k DESC)) WITHOUT ROWID",
                "CREATE UNIQUE INDEX temp.cu ON c(k, v)",
                "PRAGMA temp.index_list(c)",
                "PRAGMA temp.index_info(c)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_c_1)",
                "PRAGMA temp.index_xinfo(cu)",
                "SELECT type, name FROM sqlite_temp_schema ORDER BY name",
                "INSERT INTO c VALUES ('a', 1), ('A', 1), ('b', 2)",
                "INSERT OR IGNORE INTO c VALUES ('a', 1), ('c', 3)",
                "INSERT INTO c VALUES ('b', 2)",
                "INSERT OR REPLACE INTO c VALUES ('b', 2), ('B', 2)",
                "SELECT k, v FROM c ORDER BY k, v",
                "DELETE FROM c WHERE k = 'a' AND v = 1",
                "SELECT k, v FROM c ORDER BY k, v",
            ],
        ),
        (
            "foreign keys",
            &[
                "PRAGMA foreign_keys = OFF",
                "CREATE TEMP TABLE p(k TEXT PRIMARY KEY, v) WITHOUT ROWID",
                "CREATE TEMP TABLE ch(a INTEGER, b TEXT, p TEXT REFERENCES p(k), PRIMARY KEY(b, a)) WITHOUT ROWID",
                "CREATE TEMP TABLE lost(a INTEGER PRIMARY KEY, p REFERENCES nowhere(k)) WITHOUT ROWID",
                "INSERT INTO p VALUES ('one', 1)",
                "INSERT INTO ch VALUES (1, 'x', 'one'), (2, 'y', 'two')",
                "INSERT INTO lost VALUES (5, 'three'), (6, NULL)",
                "PRAGMA temp.foreign_key_check(ch)",
                "PRAGMA temp.foreign_key_check(lost)",
            ],
        ),
        (
            "tables with a rowid",
            &[
                "CREATE TEMP TABLE r(k TEXT PRIMARY KEY, v UNIQUE)",
                "PRAGMA temp.index_list(r)",
                "PRAGMA temp.index_xinfo(r)",
                "PRAGMA temp.index_xinfo(sqlite_autoindex_r_1)",
                "SELECT type, name FROM sqlite_temp_schema ORDER BY name",
                "CREATE TABLE i(id INTEGER PRIMARY KEY, v, UNIQUE(id))",
                "PRAGMA index_list(i)",
                "CREATE TABLE j(a, b, PRIMARY KEY(a, b), UNIQUE(a, b))",
                "CREATE UNIQUE INDEX jx ON j(a, b)",
                "PRAGMA index_list(j)",
            ],
        ),
    ]);
}

/// Statements that call the rowid of the table `{t}` by the name `{n}`.
const ROWID_NAMED: &[&str] = &[
    "SELECT {n} FROM {t}",
    "SELECT {t}.{n}, a FROM {t} WHERE n < 9",
    "SELECT a FROM {t} WHERE {n} = 1",
    "SELECT a FROM {t} WHERE a = 'x' AND {t}.{n} = 1",
    "SELECT a FROM {t} WHERE {n} IN (1, 2)",
    "SELECT a FROM {t} ORDER BY {n} DESC",
    "SELECT count(*) FROM {t} GROUP BY {n}",
    "SELECT max({n}), count(*) FROM {t}",
    "SELECT row_number() OVER (ORDER BY {n}) FROM {t}",
    "SELECT (SELECT {n} FROM {t} LIMIT 1)",
    "SELECT (SELECT {t}.{n}) FROM {t}",
    "SELECT v FROM s WHERE EXISTS (SELECT 1 FROM {t} WHERE {t}.{n} = s.v)",
    "SELECT q FROM (SELECT {n} AS q FROM {t})",
    "WITH c AS (SELECT {n} AS q FROM {t}) SELECT sum(q) FROM c",
    "SELECT {n} FROM {t} UNION SELECT 7",
    "SELECT {t}.{n}, s.v FROM {t} JOIN s ON s.v = {t}.n",
    "SELECT {t}.a FROM {t} JOIN s ON s.rowid = {t}.{n}",
    "SELECT s.v FROM s LEFT JOIN {t} ON {t}.{n} = s.v",
    "SELECT a FROM {t}, (SELECT 1) WHERE {n} = 2",
    "INSERT INTO s SELECT {n} + 100 FROM {t}",
    "CREATE TABLE made AS SELECT {n} AS q FROM {t}",
    "UPDATE {t} SET n = 20 WHERE {n} = 1",
    "UPDATE {t} SET n = {n} + 30",
    "UPDATE {t} SET {n} = 50 WHERE a = 'y'",
    "UPDATE {t} SET n = {t}.{n} FROM s WHERE s.v = 1",
    "UPDATE {t} SET n = 9 WHERE a = 'x' RETURNING {n}",
    "INSERT INTO {t} VALUES ('x', 5) ON CONFLICT (a) DO UPDATE SET n = {t}.{n} + 1",
    "INSERT INTO {t} VALUES ('x', 5) ON CONFLICT (a) DO UPDATE SET n = 7 WHERE {n} = 1",
    "INSERT INTO {t} VALUES ('z', 5) RETURNING {n}",
    "CREATE INDEX temp.part ON {t} (n) WHERE {n} > 1",
    "DELETE FROM {t} WHERE {n} = 50",
    "DELETE FROM {t} WHERE n IN (SELECT {n} FROM {t})",
    "INSERT INTO {t} SELECT 't', max({n}) FROM {t}",
    "DELETE FROM {t} RETURNING {n}",
];

/// bd-ru70p: a TEMP table declared WITHOUT ROWID is stored with rowids, and
/// `rowid`, `_rowid_` and `oid` reached them. SQLite knows no such column: the
/// statement is refused and changes nothing. A TEMP table with a rowid answers
/// every one of the same statements.
#[test]
fn a_temp_table_without_rowid_has_no_name_for_one() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for (table, options) in [("w", " WITHOUT ROWID"), ("r", "")] {
            for name in ["rowid", "_rowid_", "oid"] {
                let mut script = vec![
                    "CREATE TABLE s (v)".to_owned(),
                    "INSERT INTO s VALUES (1), (2), (3)".to_owned(),
                    format!("CREATE TEMP TABLE {table} (a TEXT PRIMARY KEY, n){options}"),
                    format!("INSERT INTO {table} VALUES ('x', 1), ('y', 2)"),
                ];
                let reference = rusqlite::Connection::open_in_memory().expect("stock open");
                for sql in &script {
                    assert_eq!(stock(&reference, sql), Vec::<Vec<String>>::new(), "{sql}");
                }
                for template in ROWID_NAMED {
                    let sql = template.replace("{t}", table).replace("{n}", name);
                    let answer = stock(&reference, &sql);
                    let refused = answer
                        .first()
                        .and_then(|row| row.first())
                        .is_some_and(|value| value.starts_with("<ERR no such column: "));
                    assert_eq!(refused, table == "w", "`{sql}` in SQLite: {answer:?}");
                    script.push(sql);
                    script.push(format!("SELECT * FROM {table} ORDER BY a"));
                    script.push("SELECT v FROM s ORDER BY v".to_owned());
                }
                let script: Vec<&str> = script.iter().map(String::as_str).collect();
                for prepared in [false, true] {
                    Box::pin(compare_script(name, &script, prepared, &mut failures)).await;
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-ru70p: `rowid` in a join means the one table that has a rowid. A TEMP
/// table WITHOUT ROWID beside it made the name ambiguous, or took it over in a
/// subquery; and a TEMP table was judged by the MAIN table of its name.
#[test]
fn a_rowid_is_looked_for_past_a_temp_table_without_one() {
    assert_scripts_match_stock(&[
        (
            "beside a table that has one",
            &[
                "CREATE TABLE s (a TEXT, v)",
                "INSERT INTO s VALUES ('b', 100), ('z', 200), ('a', 300)",
                "CREATE TABLE m (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO m VALUES ('a', 1), ('z', 2)",
                "CREATE TEMP TABLE w (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO w VALUES ('a', 1), ('z', 2), ('q', 3)",
                "SELECT rowid, w.a FROM w JOIN s ON s.a = w.a ORDER BY 1",
                "SELECT _rowid_, w.a FROM s JOIN w ON s.a = w.a ORDER BY 1",
                "SELECT rowid, a FROM w JOIN s USING (a) ORDER BY 1",
                "SELECT rowid, w.a FROM w NATURAL JOIN s ORDER BY 1",
                "SELECT oid, w.n FROM s LEFT JOIN w ON w.a = s.a ORDER BY 1",
                "SELECT rowid IS NULL, w.n FROM w LEFT JOIN s ON w.a = s.a ORDER BY w.n",
                "SELECT max(rowid), count(*) FROM w JOIN s ON s.a = w.a",
                "SELECT w.n, count(rowid) FROM w LEFT JOIN s ON s.a = w.a GROUP BY w.n ORDER BY 1",
                "SELECT w.a, row_number() OVER (ORDER BY rowid) FROM w JOIN s ON s.a = w.a \
                 ORDER BY 2",
                "SELECT (SELECT rowid FROM w WHERE w.a = s.a) FROM s ORDER BY 1",
                "SELECT s.a, rowid FROM s WHERE EXISTS (SELECT 1 FROM w WHERE rowid = w.n) \
                 ORDER BY 1",
                "SELECT v FROM s WHERE v IN (SELECT rowid * 100 FROM w) ORDER BY 1",
                "SELECT oid FROM m, w",
                "SELECT oid FROM m LEFT JOIN w ON w.a = m.a",
                "SELECT oid IS NULL FROM (SELECT 1) LEFT JOIN w",
                "SELECT s.a FROM s JOIN w ON w.rowid = s.v",
                "UPDATE w SET n = rowid * 10 FROM s WHERE s.a = w.a",
                "SELECT * FROM w ORDER BY a",
                "SELECT last_insert_rowid()",
            ],
        ),
        (
            "beside the main table of its name",
            &[
                "CREATE TABLE s (a TEXT, v)",
                "INSERT INTO s VALUES ('b', 100), ('z', 200), ('a', 300)",
                "CREATE TABLE t (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO t VALUES ('main', 1)",
                "CREATE TEMP TABLE t (a TEXT, n)",
                "INSERT INTO t VALUES ('one', 1), ('two', 2)",
                "SELECT rowid, a FROM t",
                "SELECT t.rowid, t.a, s.a FROM t JOIN s ON s.v = t.n * 100 ORDER BY 1",
                "SELECT main.t.rowid FROM main.t",
                "SELECT q.rowid FROM main.t AS q JOIN s ON s.v = q.n * 100",
                "UPDATE t SET n = s.v FROM s WHERE s.v = t.n * 100",
                "SELECT rowid, * FROM t",
                "SELECT * FROM main.t",
                "CREATE TABLE y (a TEXT, n)",
                "INSERT INTO y VALUES ('main', 1)",
                "CREATE TEMP TABLE y (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO y VALUES ('one', 1), ('two', 2)",
                "SELECT y.rowid, y.a FROM y JOIN s ON s.v = y.n * 100",
                "SELECT q.rowid, q.a FROM main.y AS q JOIN s ON s.v = q.n * 100",
                "UPDATE y SET n = s.v FROM s WHERE s.v = y.n * 100",
                "SELECT * FROM y ORDER BY a",
                "SELECT rowid, * FROM main.y",
                "SELECT rowid, y.a FROM s JOIN y ON s.v = y.n ORDER BY 1",
            ],
        ),
        (
            "a column of that name",
            &[
                "CREATE TEMP TABLE w (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO w VALUES ('x', 1), ('y', 2)",
                "ALTER TABLE w ADD COLUMN z CHECK (rowid > 0)",
                "ALTER TABLE w ADD COLUMN g AS (oid + 1)",
                "ALTER TABLE w ADD COLUMN rowid DEFAULT 7",
                "SELECT rowid, a FROM w ORDER BY a",
                "UPDATE w SET rowid = 8 WHERE a = 'x' RETURNING rowid",
                "SELECT oid FROM w",
                "ALTER TABLE w RENAME COLUMN rowid TO oid",
                "SELECT oid, a FROM w ORDER BY a",
                "ALTER TABLE w RENAME COLUMN n TO _rowid_",
                "SELECT _rowid_, oid FROM w ORDER BY a",
                "ALTER TABLE w DROP COLUMN oid",
                "SELECT * FROM w ORDER BY a",
                "SELECT oid FROM w",
                "CREATE TEMP TABLE named (rowid TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO named VALUES ('own', 1)",
                "SELECT rowid, n FROM named",
                "SELECT oid FROM named",
                "UPDATE named SET n = 2 WHERE rowid = 'own' RETURNING rowid, n",
                "CREATE TEMP TABLE r (a TEXT PRIMARY KEY, n)",
                "ALTER TABLE r ADD COLUMN rowid DEFAULT 7",
                "ALTER TABLE r RENAME COLUMN n TO oid",
            ],
        ),
    ]);
}

/// bd-ru70p: the rows of a TEMP table WITHOUT ROWID are changed one after the
/// other in the order of its PRIMARY KEY, which is the order its triggers see.
/// They ran in the order the rows had been inserted in. A trigger that names
/// the rowid of such a table fails when it runs.
///
/// The DELETE returns nothing here: a RETURNING lists the rows as the table is
/// scanned, which is still the order they came in (bd-temp-wr-order-593sn).
#[test]
fn triggers_of_a_temp_table_without_rowid_run_in_key_order() {
    assert_scripts_match_stock(&[
        (
            "a key of two columns",
            &[
                "CREATE TEMP TABLE w (a TEXT, b INT, n, PRIMARY KEY (b DESC, a COLLATE NOCASE)) \
                 WITHOUT ROWID",
                "INSERT INTO w VALUES \
                 ('z', 1, 1), ('a', 3, 2), ('M', 2, 3), ('b', 2, 4), ('C', 2, 5)",
                "CREATE TEMP TABLE lg (i INTEGER PRIMARY KEY, t)",
                "CREATE TEMP TRIGGER wu AFTER UPDATE ON w \
                 BEGIN INSERT INTO lg (t) VALUES ('u' || old.a || new.n); END",
                "CREATE TEMP TRIGGER wd BEFORE DELETE ON w \
                 BEGIN INSERT INTO lg (t) VALUES ('d' || old.a); END",
                "CREATE TABLE s (a TEXT, v)",
                "INSERT INTO s VALUES ('b', 100), ('z', 200), ('a', 300)",
                "UPDATE w SET n = n * 10",
                "UPDATE w SET n = s.v FROM s WHERE s.a = w.a",
                "UPDATE w SET n = 7 WHERE b = 2 RETURNING a, n",
                "DELETE FROM w WHERE b < 3",
                "SELECT i, t FROM lg ORDER BY i",
                "SELECT * FROM w",
            ],
        ),
        (
            "the rowid in a trigger",
            &[
                "CREATE TABLE s (v)",
                "CREATE TEMP TABLE w (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
                "INSERT INTO w VALUES ('x', 1)",
                "CREATE TEMP TRIGGER g AFTER INSERT ON w \
                 BEGIN INSERT INTO s VALUES (new.rowid); END",
                "INSERT INTO w VALUES ('y', 2)",
                "DROP TRIGGER g",
                "CREATE TEMP TRIGGER g BEFORE UPDATE ON w \
                 BEGIN INSERT INTO s VALUES (old._rowid_); END",
                "UPDATE w SET n = 3",
                "DROP TRIGGER g",
                "CREATE TEMP TRIGGER g AFTER DELETE ON w WHEN old.oid > 0 BEGIN SELECT 1; END",
                "DELETE FROM w",
                "DROP TRIGGER g",
                "SELECT * FROM w",
                "SELECT * FROM s",
                "CREATE TEMP TABLE r (a TEXT PRIMARY KEY, n)",
                "CREATE TEMP TRIGGER h AFTER INSERT ON r \
                 BEGIN INSERT INTO s VALUES (new.rowid), (new._rowid_), (new.oid); END",
                "INSERT INTO r VALUES ('x', 1), ('y', 2)",
                "SELECT * FROM s",
                "CREATE TEMP TRIGGER k AFTER UPDATE ON r BEGIN DELETE FROM w WHERE rowid = 1; END",
                "UPDATE r SET n = 3",
                "SELECT * FROM r",
                "SELECT * FROM w",
            ],
        ),
    ]);
}

/// bd-ru70p: a UNIQUE index over a VIRTUAL column that ALTER TABLE added to a
/// TEMP table looks at the values of the rows there are. They were read by the
/// table's rowid name, so a table whose columns take all three names could not
/// have such an index; and the refusal named the column without its table.
#[test]
fn a_unique_index_reads_the_added_virtual_column_of_a_temp_table() {
    assert_scripts_match_stock(&[(
        "added after the rows",
        &[
            "CREATE TEMP TABLE w (a TEXT PRIMARY KEY, n) WITHOUT ROWID",
            "INSERT INTO w VALUES ('b', 2), ('a', 1), ('c', 2)",
            "ALTER TABLE w ADD COLUMN u AS (n * 3)",
            "CREATE UNIQUE INDEX temp.wu ON w (u)",
            "CREATE UNIQUE INDEX temp.wau ON w (a, u)",
            "INSERT INTO w VALUES ('b', 7)",
            "CREATE TEMP TABLE c (a TEXT COLLATE NOCASE, n)",
            "INSERT INTO c VALUES ('abc', 1), ('ABC', 2)",
            "ALTER TABLE c ADD COLUMN u AS (a = 'Abc')",
            "CREATE UNIQUE INDEX temp.cu ON c (u)",
            "CREATE TEMP TABLE k (id INTEGER PRIMARY KEY, n)",
            "INSERT INTO k VALUES (5, 1), (6, 2)",
            "ALTER TABLE k ADD COLUMN u AS (id * 10 + n)",
            "CREATE UNIQUE INDEX temp.ku ON k (u)",
            "INSERT INTO k VALUES (4, 11)",
            "SELECT * FROM k ORDER BY id",
            "CREATE TEMP TABLE x (rowid, _rowid_, oid)",
            "INSERT INTO x VALUES (1, 2, 3), (4, 5, 6)",
            "ALTER TABLE x ADD COLUMN u AS (rowid + oid)",
            "CREATE UNIQUE INDEX temp.xu ON x (u)",
            "INSERT INTO x VALUES (2, 0, 2)",
            "INSERT INTO x VALUES (2, 0, 3)",
            "SELECT * FROM x",
            "CREATE TEMP TABLE j (t)",
            "INSERT INTO j VALUES ('{\"a\":1}'), ('{bad')",
            "ALTER TABLE j ADD COLUMN u AS (json_extract(t, '$.a'))",
            "CREATE UNIQUE INDEX temp.ju ON j (u)",
        ],
    )]);
}

/// bd-cdvz7: a TEMP table's rows hold NULL where its INTEGER PRIMARY KEY
/// belongs, and grouping one in a `:memory:` database read that NULL.
#[test]
fn grouping_a_temp_table_reads_its_primary_key() {
    assert_scripts_match_stock(&[
        (
            "the key first",
            &[
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, z INTEGER, n TEXT)",
                "INSERT INTO t VALUES (1, 5, 'a'), (2, 5, 'b'), (7, 6, 'c'), (200, 6, NULL)",
                "SELECT id, count(*) FROM t GROUP BY id",
                "SELECT id % 2, count(*), sum(z) FROM t GROUP BY id % 2",
                "SELECT rowid / 5, max(n) FROM t GROUP BY rowid / 5",
                "SELECT z, count(id), sum(id), total(id), avg(id), min(id), max(id) FROM t GROUP BY z",
                "SELECT z, group_concat(id), count(DISTINCT id) FROM t GROUP BY z",
                "SELECT z, sum(id * 2), max(id + z), max(n) FROM t GROUP BY z",
                "SELECT z, max(id) FROM t GROUP BY z HAVING min(id) > 1",
                "SELECT z, max(id) AS m FROM t GROUP BY z ORDER BY m DESC LIMIT 1",
                "SELECT DISTINCT id > 5 FROM t GROUP BY id",
                "SELECT m FROM (SELECT z, max(id) AS m FROM t GROUP BY z) WHERE m > 5",
                "WITH top AS (SELECT z, sum(id) AS s FROM t GROUP BY z ORDER BY s DESC LIMIT 1) \
                 SELECT t.n, t.id FROM t JOIN top ON t.z = top.z",
                "SELECT octet_length(id), octet_length(n) FROM t ORDER BY id",
                "SELECT id FROM t WHERE octet_length(id) > 1",
                "CREATE TEMP VIEW v AS SELECT z, sum(id) AS s FROM t GROUP BY z",
                "SELECT * FROM v",
                "CREATE TABLE made AS SELECT z, max(id) AS m FROM t GROUP BY z",
                "SELECT * FROM made",
                "INSERT INTO made SELECT z, min(id) FROM t GROUP BY z",
                "SELECT * FROM made",
                "CREATE TEMP TRIGGER g AFTER DELETE ON t BEGIN INSERT INTO made SELECT z, sum(id) FROM t GROUP BY z; END",
                "DELETE FROM t WHERE id = 200",
                "SELECT * FROM made",
            ],
        ),
        (
            "the key last, and a column that is no key",
            &[
                "CREATE TEMP TABLE t(n TEXT, z INTEGER, id INTEGER PRIMARY KEY)",
                "INSERT INTO t(n, z) VALUES ('a', 5), ('b', 5), (NULL, 6)",
                "SELECT z, sum(id), max(n) FROM t GROUP BY z",
                "SELECT n, id, z, count(*) FROM t GROUP BY id",
                "CREATE TEMP TABLE p(id INTEGER, z INTEGER)",
                "INSERT INTO p VALUES (NULL, 5), (4, 5), (NULL, 6)",
                "SELECT z, sum(id), count(id), max(rowid) FROM p GROUP BY z",
                "SELECT id, count(*) FROM p GROUP BY id",
            ],
        ),
    ]);
}

/// Reads of TEMP tables `p(id, k, v)` and `q(id, pid, n)`, most of them of a
/// shape a prepared statement answers without a program, and their parameters.
const KEY_READS: &[(&str, &[i64])] = &[
    ("SELECT * FROM p", &[]),
    ("SELECT id, k, v FROM p", &[]),
    ("SELECT * FROM p ORDER BY id DESC LIMIT 2", &[]),
    ("SELECT id, k, v FROM p ORDER BY v LIMIT 3", &[]),
    (
        "SELECT q.n, (SELECT p.v FROM p WHERE p.id = q.pid) FROM q LIMIT 3",
        &[],
    ),
    (
        "SELECT q.id, (SELECT p.id FROM p WHERE p.id = q.pid) FROM q LIMIT 3",
        &[],
    ),
    ("SELECT count(*) FROM p", &[]),
    ("SELECT count(*), sum(id) FROM p", &[]),
    ("SELECT count(*) FROM p WHERE v LIKE '%a%'", &[]),
    ("SELECT count(*) FROM p WHERE id LIKE '%1%'", &[]),
    (
        "SELECT count(*) FROM q WHERE pid IN (SELECT id FROM p)",
        &[],
    ),
    (
        "SELECT count(*) FROM q WHERE pid IN (SELECT id FROM p WHERE id < 3)",
        &[],
    ),
    ("SELECT upper(v), length(v) FROM p", &[]),
    ("SELECT id, substr(v, 1, 2) FROM p", &[]),
    ("SELECT k, group_concat(id) FROM p GROUP BY k", &[]),
    ("SELECT k, group_concat(v, '-') FROM p GROUP BY k", &[]),
    ("SELECT id, group_concat(v) FROM p GROUP BY id", &[]),
    ("SELECT p.v, q.n FROM p JOIN q ON q.pid = p.id", &[]),
    ("SELECT p.id, q.id FROM p LEFT JOIN q ON q.pid = p.id", &[]),
    ("SELECT p.id, q.n FROM q JOIN p ON p.id = q.pid", &[]),
    (
        "SELECT p.v, count(*), sum(q.id) FROM p JOIN q ON q.pid = p.id GROUP BY p.v",
        &[],
    ),
    (
        "SELECT p.v, count(*), sum(q.id) FROM p JOIN q ON q.pid = p.k GROUP BY p.v",
        &[],
    ),
    (
        "SELECT p.id, count(*), sum(q.n) FROM p JOIN q ON q.pid = p.id GROUP BY p.id",
        &[],
    ),
    (
        "SELECT p.v, count(*) FROM p JOIN q ON q.pid = p.id GROUP BY p.v HAVING count(*) > 1",
        &[],
    ),
    (
        "WITH top AS (SELECT k, sum(id) AS total FROM p GROUP BY k ORDER BY total DESC LIMIT 1) \
         SELECT p.v, p.id FROM p JOIN top ON p.k = top.k",
        &[],
    ),
    ("SELECT * FROM p WHERE id = ?1", &[3]),
    ("SELECT v, id FROM p WHERE id = ?1", &[3]),
    ("SELECT * FROM p WHERE k = ?1", &[2]),
    ("SELECT id, v FROM p WHERE k = ?1", &[2]),
    ("SELECT * FROM p WHERE id >= ?1 AND id < ?2", &[2, 4]),
    ("SELECT count(*) FROM p WHERE id >= ?1 AND id < ?2", &[2, 4]),
    ("SELECT max(id), min(id), total(id) FROM p", &[]),
];

/// Writes into the tables of [`KEY_READS`] and into TEMP table `u(id, a, r)`,
/// which has no index.
const KEY_WRITES: &[(&str, &[i64])] = &[
    ("INSERT INTO p(k, v) VALUES (?1, ?2)", &[9, 90]),
    ("INSERT INTO p(id, k, v) VALUES (?1, ?2, ?3)", &[40, 3, 30]),
    (
        "INSERT OR REPLACE INTO p(id, k, v) VALUES (?1, ?2, ?3)",
        &[2, 8, 80],
    ),
    ("UPDATE p SET v = ?2 WHERE id = ?1", &[3, 33]),
    ("UPDATE p SET id = id + ?1 WHERE id = ?2", &[100, 1]),
    ("UPDATE q SET n = n + 1 WHERE pid = ?1", &[2]),
    ("DELETE FROM q WHERE id = ?1", &[2]),
    ("DELETE FROM p WHERE id = ?1", &[4]),
    ("UPDATE u SET a = ?2 WHERE id = ?1", &[1, 11]),
    ("UPDATE u SET r = ?2 WHERE id = ?1", &[2, 22]),
    ("UPDATE u SET a = ?2, r = ?3 WHERE id = ?1", &[3, 33, 34]),
    ("UPDATE u SET a = 'gone' WHERE id = ?1", &[99]),
    ("DELETE FROM u WHERE id = ?1", &[2]),
    ("DELETE FROM u WHERE id = ?1", &[99]),
    ("INSERT INTO u VALUES (?1, ?2, ?3)", &[2, 5, 6]),
    ("INSERT INTO u(a) VALUES (?1)", &[7]),
];

/// What makes a connection read its catalog again, and whether another
/// connection to the same file does it.
const CATALOG_RELOADS: &[(&str, bool)] = &[
    ("SELECT 1", false),
    ("INSERT INTO m VALUES (1)", false),
    ("CREATE TABLE made(z)", false),
    (
        "BEGIN; CREATE TABLE gone(z); INSERT INTO m VALUES (2); ROLLBACK",
        false,
    ),
    (
        "SAVEPOINT s; CREATE TABLE gone(z); ROLLBACK TO s; RELEASE s",
        false,
    ),
    ("VACUUM", false),
    ("CREATE TABLE by_a_peer(z)", true),
];

async fn run_ours(
    statement: &fsqlite_core::connection::PreparedStatement<'_>,
    params: &[i64],
    writes: bool,
) -> Vec<Vec<String>> {
    let params: Vec<SqliteValue> = params.iter().map(|&n| SqliteValue::Integer(n)).collect();
    let rows = if writes {
        let changed = statement.execute_with_params(&params).await;
        changed.map(|changed| vec![vec![changed.to_string()]])
    } else {
        let rows = statement.query_with_params(&params).await;
        rows.map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(tag_f).collect())
                .collect()
        })
    };
    rows.unwrap_or_else(|e| vec![vec![format!("<ERR {e}>")]])
}

fn run_stock(
    statement: &mut rusqlite::Statement<'_>,
    params: &[i64],
    writes: bool,
) -> Vec<Vec<String>> {
    let params = rusqlite::params_from_iter(params);
    if writes {
        return vec![vec![statement.execute(params).expect("stock").to_string()]];
    }
    let width = statement.column_count();
    statement
        .query_map(params, |row| {
            Ok((0..width)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .expect("stock")
}

/// The rows as they came where the statement orders them, else sorted.
fn in_order(sql: &str, mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let after_subqueries = sql.rsplit(')').next().unwrap_or(sql);
    if !after_subqueries.contains("ORDER BY") {
        rows.sort();
    }
    rows
}

/// Prepares every statement on both engines, reloads the catalog, runs them,
/// and runs the reads once more prepared anew.
async fn compare_after_reload(
    file: bool,
    setup: &str,
    (reload, by_a_peer): (&str, bool),
    failures: &mut Vec<String>,
) {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = |name: &str| {
        if file {
            let path = dir.path().join(name);
            path.to_str().expect("utf-8 path").to_owned()
        } else {
            ":memory:".to_owned()
        }
    };
    let (ours_path, stock_path) = (path("ours.db"), path("stock.db"));
    let f = Connection::open(&ours_path).await.expect("open");
    let r = rusqlite::Connection::open(&stock_path).expect("stock open");
    f.execute_batch(setup).await.expect("setup");
    r.execute_batch(setup).expect("stock setup");

    let mut prepared = Vec::new();
    for (statements, writes) in [(KEY_READS, false), (KEY_WRITES, true)] {
        for &(sql, params) in statements {
            let ours = f.prepare(sql).await.expect(sql);
            prepared.push((sql, params, writes, ours, r.prepare(sql).expect(sql)));
        }
    }
    if by_a_peer {
        let peer = Connection::open(&ours_path).await.expect("open a peer");
        peer.execute_batch(reload).await.expect(reload);
        peer.close().await.expect("close the peer");
        let peer = rusqlite::Connection::open(&stock_path).expect("stock peer");
        peer.execute_batch(reload).expect(reload);
    } else {
        f.execute_batch(reload).await.expect(reload);
        r.execute_batch(reload).expect(reload);
    }

    let mut note = |how: &str, sql: &str, ours, theirs| {
        let (ours, theirs) = (in_order(sql, ours), in_order(sql, theirs));
        if ours != theirs {
            failures.push(format!(
                "[file={file}, {how} `{reload}`] `{sql}`:\n  frank {ours:?}\n  stock {theirs:?}"
            ));
        }
    };
    for (sql, params, writes, ours, theirs) in &mut prepared {
        let rows = run_ours(ours, params, *writes).await;
        let expected = run_stock(theirs, params, *writes);
        note("prepared before", sql, rows, expected);
        let again: &[&str] = if *writes {
            &[
                "SELECT id, k, v, rowid FROM p ORDER BY id",
                "SELECT id, pid, n, rowid FROM q ORDER BY id",
                "SELECT id, a, r, rowid FROM u ORDER BY id",
            ]
        } else {
            &[sql]
        };
        for sql in again {
            let params: &[i64] = if *writes { &[] } else { params };
            let ours = f.prepare(sql).await.expect(sql);
            let rows = run_ours(&ours, params, false).await;
            let expected = run_stock(&mut r.prepare(sql).expect(sql), params, false);
            note("prepared after", sql, rows, expected);
        }
    }
    drop(prepared);
    f.close().await.expect("close");
}

/// bd-6u2mb: which column names a table's rowid was also kept in a map by
/// table name, which every reload of the catalog filled again from the main
/// schema alone. Prepared statements then read the NULL that stands for the
/// INTEGER PRIMARY KEY in a TEMP table's rows.
///
/// bd-az3t8: and with no reload at all, a prepared UPDATE of one TEMP row
/// failed with "database is busy": it looked for the table in the database
/// file.
#[test]
fn prepared_statements_read_a_temp_tables_key_after_a_reload() {
    asupersync::test_utils::run_test(|| async {
        let rows = "\
            INSERT INTO temp.u(id, a, r) VALUES (1, 'x', 1.5), (2, 'y', 2.0), (3, NULL, NULL);\
            INSERT INTO temp.p(id, k, v) VALUES \
              (1, 1, 'ann'), (2, 2, 'bob'), (3, 1, 'cat'), (4, 2, 'dan'), (7, 3, NULL);\
            INSERT INTO temp.q(id, pid, n) VALUES \
              (1, 1, 10), (2, 1, 11), (3, 2, 12), (4, 3, 13), (5, 3, 14), (6, 7, 15);\
            CREATE INDEX temp.p_k ON p(k);\
            CREATE INDEX temp.q_pid ON q(pid);";
        let hidden = "\
            CREATE TABLE p(x TEXT, y TEXT);\
            CREATE TABLE q(other);\
            CREATE TABLE u(id INTEGER PRIMARY KEY, a, r);\
            INSERT INTO p VALUES ('main', 'main');\
            INSERT INTO q VALUES ('main');\
            INSERT INTO u VALUES (1, 'main', 0);";
        let key_first = "\
            CREATE TEMP TABLE p(id INTEGER PRIMARY KEY, k INTEGER, v TEXT);\
            CREATE TEMP TABLE q(id INTEGER PRIMARY KEY, pid INTEGER, n INTEGER);\
            CREATE TEMP TABLE u(id INTEGER PRIMARY KEY, a TEXT, r REAL);";
        let key_last = "\
            CREATE TEMP TABLE p(v TEXT, k INTEGER, id INTEGER PRIMARY KEY);\
            CREATE TEMP TABLE q(n INTEGER, pid INTEGER, id INTEGER PRIMARY KEY);\
            CREATE TEMP TABLE u(id INTEGER PRIMARY KEY, a TEXT, r REAL);";
        let mut failures = Vec::new();
        for (tables, main_tables) in [(key_first, hidden), (key_last, "")] {
            let setup = format!("CREATE TABLE m(a);{main_tables}{tables}{rows}");
            for file in [false, true] {
                for &reload in CATALOG_RELOADS.iter().filter(|reload| file || !reload.1) {
                    Box::pin(compare_after_reload(file, &setup, reload, &mut failures)).await;
                }
            }
        }
        assert!(
            failures.is_empty(),
            "{} differences from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-tshix: `main.` in front of a table that a TEMP table hides.
#[test]
fn a_main_table_hidden_by_a_temp_table_can_be_replaced_into_and_indexed() {
    assert_scripts_match_stock(&[
        (
            "replace",
            &[
                "PRAGMA foreign_keys = ON",
                "PRAGMA recursive_triggers = ON",
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a UNIQUE)",
                "CREATE TABLE child(p REFERENCES t(id) ON DELETE CASCADE)",
                "CREATE TABLE gone(id, a)",
                "CREATE TRIGGER g AFTER DELETE ON t BEGIN INSERT INTO gone VALUES (old.id, old.a); END",
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, a UNIQUE)",
                "INSERT INTO temp.t VALUES (1, 'temp')",
                "INSERT INTO main.t VALUES (1, 'm1'), (2, 'm2')",
                "INSERT INTO child VALUES (1), (2)",
                "INSERT OR REPLACE INTO main.t VALUES (3, 'm2'), (4, 'm4')",
                "UPDATE OR REPLACE main.t SET a = 'm1' WHERE id = 4",
                "SELECT * FROM main.t ORDER BY id",
                "SELECT * FROM temp.t ORDER BY id",
                "SELECT * FROM child ORDER BY p",
                "SELECT * FROM gone ORDER BY id",
            ],
        ),
        (
            "create index",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b)",
                "INSERT INTO t VALUES (1, 5, 'x'), (2, 6, 'x')",
                "CREATE TEMP TABLE t(c)",
                "INSERT INTO t VALUES (1), (1)",
                "CREATE INDEX main.i1 ON t(a)",
                "CREATE UNIQUE INDEX main.i2 ON t(b)",
                "CREATE UNIQUE INDEX main.i3 ON t(a, b)",
                "CREATE INDEX main.i4 ON t(c)",
                "CREATE INDEX i5 ON t(c)",
                "CREATE INDEX temp.i6 ON t(c)",
                "INSERT INTO main.t VALUES (3, 5, 'x')",
                "SELECT id FROM main.t WHERE a = 6",
                "SELECT * FROM t",
                "SELECT type, name, tbl_name FROM main.sqlite_schema ORDER BY name",
                "SELECT type, name, tbl_name FROM sqlite_temp_schema ORDER BY name",
                "PRAGMA integrity_check",
                "DROP TABLE t",
                "SELECT id FROM t WHERE a = 5",
                "CREATE TABLE only_main(a)",
                "CREATE INDEX temp.i7 ON only_main(a)",
                "CREATE TEMP TABLE only_temp(a)",
                "CREATE INDEX main.i8 ON only_temp(a)",
            ],
        ),
    ]);
}

/// bd-tshix: the rows an UPDATE, DELETE or upsert with a trigger works on are
/// found by the key of its own table, whatever kind of table hides it.
#[test]
fn a_hidden_main_table_is_keyed_by_its_own_kind_of_key() {
    assert_scripts_match_stock(&[
        (
            "WITHOUT ROWID behind a rowid table",
            &[
                "CREATE TABLE t(id INT PRIMARY KEY, a UNIQUE, b) WITHOUT ROWID",
                "INSERT INTO t VALUES (1, 'a', 'x'), (2, 'b', 'y'), (3, 'c', 'z')",
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, a, b)",
                "INSERT INTO t VALUES (1, 'ta', 'tx'), (7, 'tb', 'ty')",
                "UPDATE OR REPLACE main.t SET a = 'b' WHERE id = 1",
                "UPDATE main.t SET b = 'u2' RETURNING id, b",
                "CREATE TEMP TRIGGER g AFTER UPDATE ON temp.t BEGIN SELECT 1; END",
                "UPDATE main.t SET b = 'u3' WHERE a = 'c'",
                "UPDATE OR REPLACE main.t SET b = 'u4'",
                "UPDATE OR IGNORE main.t SET b = 'u5' WHERE b IN ('u4', 2)",
                "INSERT INTO main.t VALUES (9, 'n', 'n')",
                "INSERT OR REPLACE INTO main.t VALUES (9, 'c', 'r')",
                "SELECT * FROM main.t ORDER BY id",
                "CREATE TRIGGER main.mg AFTER UPDATE ON t BEGIN SELECT 1; END",
                "CREATE TRIGGER main.md BEFORE DELETE ON t WHEN old.a = 'c' BEGIN SELECT RAISE(IGNORE); END",
                "UPDATE main.t SET b = 'u6' WHERE a = 'c'",
                "INSERT INTO main.t VALUES (9, 'n', 'n') ON CONFLICT(id) DO UPDATE SET b = excluded.b || t.b",
                "INSERT INTO main.t VALUES (8, 'c', 'n') ON CONFLICT(a) DO UPDATE SET b = 'by a'",
                "UPDATE t SET b = 'tu'",
                "DELETE FROM main.t WHERE id > 0",
                "SELECT * FROM main.t ORDER BY id",
                "SELECT * FROM t ORDER BY id",
            ],
        ),
        (
            "a rowid table behind WITHOUT ROWID",
            &[
                "CREATE TABLE r(rowid, a UNIQUE, b)",
                "INSERT INTO r VALUES (7, 'a', 'x'), (7, 'b', 'y'), (7, 'c', 'z')",
                "CREATE TEMP TABLE r(k TEXT PRIMARY KEY, a, b) WITHOUT ROWID",
                "INSERT INTO r VALUES ('k', 'a', 'x')",
                "CREATE TRIGGER main.ru BEFORE UPDATE ON r WHEN old.a = 'b' BEGIN SELECT RAISE(IGNORE); END",
                "CREATE TRIGGER main.rd BEFORE DELETE ON r WHEN old.a = 'b' BEGIN SELECT RAISE(IGNORE); END",
                "UPDATE main.r SET b = 'u1'",
                "SELECT a, b FROM main.r ORDER BY a",
                "UPDATE OR REPLACE main.r SET a = 'c' WHERE a = 'a'",
                "SELECT a, b FROM main.r ORDER BY a",
                "DELETE FROM main.r WHERE a > ''",
                "SELECT a, b FROM main.r ORDER BY a",
                "SELECT * FROM r",
            ],
        ),
    ]);
}

/// bd-fkshd: a foreign key joins tables of one database. With a TEMP table
/// named like a MAIN parent, deleting its rows cascaded into MAIN's children;
/// with one named like a MAIN child, MAIN's keys were not enforced at all.
#[test]
fn foreign_keys_stay_inside_one_database() {
    assert_scripts_match_stock(&[
        (
            "a TEMP table named like the parent",
            &[
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a)",
                "CREATE TABLE child(p REFERENCES t(id) ON DELETE CASCADE ON UPDATE CASCADE)",
                "CREATE TABLE plain(p REFERENCES t(id))",
                "CREATE TABLE late(p REFERENCES t(id) DEFERRABLE INITIALLY DEFERRED)",
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, a)",
                "INSERT INTO main.t VALUES (1, 'm'), (2, 'm'), (3, 'm'), (4, 'm')",
                "INSERT INTO child VALUES (1), (2)",
                "INSERT INTO plain VALUES (3)",
                "INSERT INTO temp.t VALUES (1, 't'), (2, 't'), (3, 't'), (50, 't')",
                "DELETE FROM temp.t WHERE id = 1",
                "UPDATE t SET id = 20 WHERE id = 2",
                "DELETE FROM t WHERE id = 3",
                "INSERT OR REPLACE INTO temp.t VALUES (20, 'r')",
                "SELECT p FROM child ORDER BY p",
                "SELECT * FROM temp.t ORDER BY id",
                "INSERT INTO child VALUES (50)",
                "INSERT INTO child VALUES (3), (50)",
                "INSERT INTO child SELECT id FROM temp.t",
                "UPDATE child SET p = 50 WHERE p = 1",
                "DELETE FROM main.t WHERE id = 3",
                "DELETE FROM main.t WHERE id = 1",
                "UPDATE main.t SET id = 30 WHERE id = 2",
                "INSERT OR REPLACE INTO main.t VALUES (30, 'r')",
                "SELECT p FROM child ORDER BY p",
                "SELECT * FROM main.t ORDER BY id",
                "BEGIN",
                "INSERT INTO late VALUES (50)",
                "COMMIT",
                "INSERT INTO main.t VALUES (50, 'late')",
                "COMMIT",
                "SELECT * FROM late",
                "PRAGMA foreign_key_check",
                "DROP TABLE t",
                "SELECT count(*) FROM child",
                "SELECT count(*) FROM t",
            ],
        ),
        (
            "a TEMP table named like the child",
            &[
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE p(id INTEGER PRIMARY KEY)",
                "CREATE TABLE c(k REFERENCES p(id) ON DELETE CASCADE ON UPDATE SET NULL, note)",
                "CREATE TABLE d(k DEFAULT 4 REFERENCES p ON DELETE SET DEFAULT)",
                "CREATE TEMP TABLE c(note, k)",
                "CREATE TEMP TABLE d(k)",
                "INSERT INTO p VALUES (1), (2), (3), (4)",
                "INSERT INTO main.c VALUES (1, 'main'), (2, 'main')",
                "INSERT INTO main.d VALUES (3)",
                "INSERT INTO temp.c VALUES ('temp', 1), ('temp', 77)",
                "INSERT INTO temp.d VALUES (3)",
                "INSERT INTO main.c VALUES (77, 'bad')",
                "UPDATE main.c SET k = 77",
                "DELETE FROM p WHERE id = 1",
                "UPDATE p SET id = 22 WHERE id = 2",
                "DELETE FROM p WHERE id = 3",
                "DELETE FROM p WHERE id = 4",
                "SELECT * FROM main.c ORDER BY note",
                "SELECT * FROM temp.c ORDER BY k",
                "SELECT * FROM main.d",
                "SELECT * FROM temp.d",
            ],
        ),
        (
            "both tables in TEMP",
            &[
                "PRAGMA foreign_keys = ON",
                "CREATE TABLE q(id INTEGER PRIMARY KEY)",
                "CREATE TEMP TABLE q(id INTEGER PRIMARY KEY)",
                "CREATE TEMP TABLE d(k REFERENCES q(id) ON DELETE SET NULL)",
                "INSERT INTO main.q VALUES (1), (8)",
                "INSERT INTO temp.q VALUES (1)",
                "INSERT INTO d VALUES (1)",
                "INSERT INTO d VALUES (8)",
                "DELETE FROM main.q",
                "SELECT * FROM d",
                "DELETE FROM temp.q",
                "SELECT * FROM d",
            ],
        ),
    ]);
}

/// bd-jnkey: a join of MAIN's table with the TEMP table that hides it read one
/// of them twice. With other column counts the row width no longer fitted and
/// the process panicked; with equal ones the answer was wrong.
#[test]
fn a_join_reads_both_tables_of_one_name() {
    assert_scripts_match_stock(&[
        (
            "other columns",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT)",
                "INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'Y'), (3, 'z')",
                "CREATE TEMP TABLE t(b, a REAL, id TEXT, extra)",
                "INSERT INTO t(id, a, b) VALUES ('k1', 1, 'x'), ('k2', 2.5, 'Y')",
                "SELECT m.id, t.id FROM main.t m JOIN t ON t.a = m.a",
                "SELECT m.id, t.id FROM main.t m, t WHERE t.a = m.a",
                "SELECT m.id, q.id FROM main.t m JOIN temp.t q ON q.a = m.a",
                "SELECT m.id, t.id FROM t JOIN main.t m ON t.a = m.a",
                "SELECT m.id, t.id FROM main.t m LEFT JOIN t ON t.a = m.a ORDER BY 1",
                "SELECT m.id, t.id FROM main.t m JOIN t ON t.a = m.a + 0",
                "SELECT count(*) FROM main.t m JOIN t ON t.a < m.a",
                "SELECT * FROM main.t m JOIN t q USING (b) ORDER BY 1",
                "SELECT m.id, n.id, t.id FROM main.t m JOIN main.t n ON n.id = m.id + 1 \
                 JOIN t ON t.a = m.a",
                "CREATE UNIQUE INDEX main.ta ON t(a)",
                "CREATE UNIQUE INDEX temp.tta ON t(a)",
                "SELECT m.id, t.id FROM main.t m JOIN t ON t.a = m.a",
                "SELECT m.id, t.id FROM t JOIN main.t m ON t.a = m.a",
                "SELECT m.id, t.id FROM main.t m LEFT JOIN t ON t.a = m.a ORDER BY 1",
                "SELECT m.b, count(*), max(t.id) FROM main.t m LEFT JOIN t ON t.a >= m.a \
                 GROUP BY m.b ORDER BY 1",
                "UPDATE main.t SET b = q.id FROM temp.t AS q WHERE q.a = main.t.a",
                "SELECT * FROM main.t ORDER BY id",
            ],
        ),
        (
            "the same columns",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v)",
                "INSERT INTO t VALUES (1, 'm1'), (2, 'm2'), (3, 'm3')",
                "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v)",
                "INSERT INTO t VALUES (2, 't2'), (3, 't3'), (4, 't4')",
                "SELECT m.v, t.v FROM main.t m JOIN t ON t.id = m.id ORDER BY 1",
                "SELECT m.v, t.v FROM main.t m JOIN t ON t.id = m.id + 0 ORDER BY 1",
                "SELECT m.v, t.v FROM t LEFT JOIN main.t m USING (id) ORDER BY t.id",
                "SELECT * FROM main.t m FULL JOIN t USING (id) ORDER BY id",
                "SELECT count(*) FROM main.t m, t",
                "DROP TABLE temp.t",
                "SELECT m.v, t.v FROM main.t m JOIN t ON t.id = m.id ORDER BY 1",
            ],
        ),
    ]);
}

/// bd-shsel: a statement can read MAIN's table and the TEMP table that hides
/// it. With one of them in the FROM clause and the other in an IN subquery
/// both names read MAIN's, so `DELETE FROM main.t WHERE a IN (SELECT a FROM
/// t)` with a trigger or RETURNING deleted every row.
#[test]
fn a_subquery_reads_the_temp_table_beside_the_main_one() {
    assert_scripts_match_stock(&[
        (
            "queries",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT)",
                "CREATE INDEX tb ON t(b)",
                "INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'Y'), (3, 'z'), (4, 'w')",
                "CREATE TABLE o(k INTEGER PRIMARY KEY, v)",
                "INSERT INTO o VALUES (1, 'o1'), (3, 'o3')",
                "CREATE TEMP TABLE t(b, a, id TEXT)",
                "INSERT INTO t(id, a, b) VALUES ('k1', 1, 'tx'), ('k9', 9, 't9')",
                "SELECT id FROM main.t WHERE a IN (SELECT a FROM t)",
                "SELECT id FROM t WHERE a IN (SELECT a FROM main.t)",
                "SELECT id FROM main.t WHERE id IN (SELECT a FROM t)",
                "SELECT id FROM main.t WHERE a NOT IN (SELECT a FROM t) ORDER BY id",
                "SELECT max(id), min(id), count(*) FROM main.t WHERE a NOT IN (SELECT a FROM t)",
                "SELECT count(*) FROM main.t GROUP BY a IN (SELECT a FROM t) ORDER BY 1",
                "SELECT t.id, t.b FROM main.t WHERE t.a IN (SELECT t.a FROM t WHERE t.a = 1)",
                "SELECT t.* FROM main.t WHERE t.rowid IN (SELECT a FROM t)",
                "SELECT main.t.id FROM main.t WHERE main.t.a IN (SELECT a FROM temp.t)",
                "SELECT id FROM main.t WHERE a IN (SELECT a FROM main.t WHERE a IN (SELECT a FROM t))",
                "SELECT k FROM o WHERE k IN (SELECT a FROM main.t WHERE a IN (SELECT a FROM t))",
                "SELECT k FROM o WHERE k IN (SELECT a FROM t WHERE a IN (SELECT a FROM main.t))",
                "WITH q AS (SELECT a FROM main.t WHERE a IN (SELECT a FROM t)) SELECT * FROM q",
                "WITH t AS (SELECT 2 AS a) SELECT id FROM main.t WHERE a IN (SELECT a FROM t)",
                "SELECT id FROM main.t WHERE a IN (SELECT a FROM t UNION SELECT a + 1 FROM main.t WHERE a = 3)",
                "SELECT id FROM main.t WHERE a IN t",
                "SELECT id FROM main.t WHERE a = (SELECT min(a) FROM t)",
                "SELECT id, (SELECT count(*) FROM t) FROM main.t ORDER BY id",
                "SELECT id FROM main.t AS m WHERE EXISTS (SELECT 1 FROM t WHERE t.a = m.a)",
                "SELECT t.rowid, t.b FROM main.t, temp.t x WHERE x.a = t.a",
                "SELECT t.b, x.b FROM main.t JOIN temp.t x ON x.a = t.a",
                "CREATE TABLE copy AS SELECT id FROM main.t WHERE a IN (SELECT a FROM t)",
                "INSERT INTO copy SELECT id FROM main.t WHERE a NOT IN (SELECT a FROM t)",
                "SELECT * FROM copy ORDER BY rowid",
            ],
        ),
        (
            "writes",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT)",
                "CREATE TABLE log(who, x)",
                "INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'Y'), (3, 'z'), (4, 'w')",
                "CREATE TEMP TABLE t(b, a, id TEXT)",
                "INSERT INTO t(id, a, b) VALUES ('k1', 1, 'tx'), ('k9', 9, 't9')",
                "BEGIN",
                "DELETE FROM main.t WHERE a IN (SELECT a FROM t)",
                "SELECT * FROM main.t",
                "ROLLBACK",
                "BEGIN",
                "DELETE FROM main.t WHERE a IN (SELECT a FROM t) RETURNING id",
                "SELECT * FROM main.t",
                "ROLLBACK",
                "BEGIN",
                "UPDATE main.t SET b = (SELECT count(*) FROM t) WHERE a IN (SELECT a FROM t) RETURNING id, b",
                "SELECT * FROM main.t",
                "ROLLBACK",
                "CREATE TRIGGER main.gd AFTER DELETE ON t BEGIN INSERT INTO log VALUES ('d', old.id); END",
                "CREATE TRIGGER main.gu AFTER UPDATE ON t BEGIN INSERT INTO log VALUES ('u', old.id || new.b); END",
                "UPDATE main.t SET b = (SELECT count(*) FROM t) WHERE a IN (SELECT a FROM t)",
                "DELETE FROM main.t WHERE a IN (SELECT a FROM t)",
                "DELETE FROM t WHERE a IN (SELECT a + 5 FROM main.t)",
                "SELECT * FROM main.t",
                "SELECT * FROM t",
                "SELECT * FROM log",
            ],
        ),
    ]);
}

/// bd-shvew: a TEMP view hides a table of MAIN, and a TEMP table a view of
/// MAIN, but `main.` still names the hidden one and the bare name TEMP's.
/// Every write was refused as one to a view.
#[test]
fn a_view_and_a_table_of_one_name_are_told_apart_by_their_database() {
    assert_scripts_match_stock(&[
        (
            "a TEMP view over a table",
            &[
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT)",
                "CREATE TABLE log(x)",
                "INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'Y')",
                "CREATE TEMP VIEW t AS SELECT 'tv' AS z",
                "INSERT INTO main.t(a) VALUES (500)",
                "INSERT INTO main.t(a) SELECT a + 1 FROM main.t",
                "WITH q(n) AS (SELECT 70) INSERT INTO main.t(a) SELECT n FROM q",
                "UPDATE main.t SET b = 'nv' WHERE a = 500",
                "DELETE FROM main.t WHERE a = 1",
                "SELECT * FROM main.t ORDER BY id",
                "SELECT * FROM t",
                "INSERT INTO t VALUES (1)",
                "DELETE FROM t",
                "CREATE TRIGGER temp.iv INSTEAD OF INSERT ON t BEGIN INSERT INTO log VALUES (new.z); END",
                "INSERT INTO t VALUES ('through the view')",
                "INSERT INTO main.t(a) VALUES (8)",
                "SELECT * FROM log",
                "CREATE INDEX main.ti ON t(a)",
                "CREATE INDEX tj ON t(a)",
                "ALTER TABLE main.t ADD COLUMN c DEFAULT 'c'",
                "ALTER TABLE t ADD COLUMN c DEFAULT 'c'",
                "INSERT INTO main.t(a) VALUES (7) RETURNING id, a, c",
                "REPLACE INTO main.t VALUES (1, 1, 'r', 's')",
                "INSERT INTO main.t(id, a) VALUES (1, 1) ON CONFLICT DO UPDATE SET b = 'u'",
                "SELECT * FROM main.t ORDER BY id",
                "DROP TABLE main.t",
                "SELECT name FROM main.sqlite_schema",
                "SELECT * FROM t",
                "INSERT INTO main.t(a) VALUES (1)",
            ],
        ),
        (
            // Shapes a prepared statement answers without a program, from the
            // table with the name.
            "a TEMP view over a table, read directly",
            &[
                "CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, b TEXT)",
                "CREATE TABLE q(id INTEGER PRIMARY KEY, p_id INT)",
                "CREATE INDEX pa ON p(a)",
                "CREATE INDEX qp ON q(p_id)",
                "INSERT INTO p VALUES (1, 3, 'x'), (2, 2, 'y'), (3, 1, 'z')",
                "INSERT INTO q VALUES (1, 1), (2, 12)",
                "SELECT * FROM p",
                "CREATE TEMP VIEW p AS SELECT id + 10 AS id, a * 10 AS a, 'v' || b AS b FROM main.p",
                "SELECT * FROM p",
                "SELECT count(*) FROM p WHERE id > 11",
                "SELECT count(*), sum(a) FROM p",
                "SELECT * FROM p ORDER BY a DESC LIMIT 2",
                "SELECT * FROM p WHERE id = 1",
                "SELECT a, b FROM p WHERE id = 12",
                "SELECT * FROM p WHERE a = 20",
                "SELECT * FROM p WHERE id BETWEEN 2 AND 12",
                "SELECT count(*) FROM p WHERE b LIKE '%vy%'",
                "SELECT upper(b) FROM p",
                "SELECT a, group_concat(b) FROM p GROUP BY a",
                "SELECT q.id, p.b FROM q JOIN p ON p.id = q.p_id",
                "SELECT q.id, (SELECT b FROM p WHERE p.id = q.p_id) FROM q LIMIT 2",
                "SELECT * FROM main.p",
                "DROP VIEW p",
                "SELECT * FROM p",
                "SELECT count(*) FROM p",
            ],
        ),
        (
            "a TEMP table over a view",
            &[
                "CREATE VIEW w AS SELECT 'mw' AS z",
                "CREATE TEMP TABLE w AS SELECT z, 1 AS n FROM w",
                "INSERT INTO w VALUES ('more', 2)",
                "UPDATE w SET n = n + 10",
                "SELECT * FROM w ORDER BY n",
                "SELECT * FROM main.w",
                "INSERT INTO main.w VALUES (1)",
                "UPDATE main.w SET z = 1",
                "DELETE FROM main.w",
                "CREATE INDEX wi ON w(n)",
                "ALTER TABLE w ADD COLUMN extra DEFAULT 'e'",
                "DELETE FROM w WHERE n = 12",
                "SELECT * FROM w",
                "DROP VIEW main.w",
                "SELECT * FROM w",
            ],
        ),
    ]);
}

/// bd-attfk: `foreign_keys`, `defer_foreign_keys`, `recursive_triggers` and
/// `case_sensitive_like` hold for the whole connection. An attached database
/// kept the values it was opened with, so its foreign keys went unenforced,
/// and its deferred violations were found only after main had committed.
#[test]
fn an_attached_database_follows_the_connections_settings() {
    assert_scripts_match_stock(&[(
        "settings made after ATTACH",
        &[
            "PRAGMA foreign_keys = OFF",
            "ATTACH ':memory:' AS x",
            "CREATE TABLE x.p(id INTEGER PRIMARY KEY)",
            "CREATE TABLE x.c(k REFERENCES p(id) DEFERRABLE INITIALLY DEFERRED, v UNIQUE)",
            "CREATE TABLE x.d(k REFERENCES p(id))",
            "CREATE TABLE m(a UNIQUE)",
            "INSERT INTO x.d VALUES (5)",
            "PRAGMA foreign_keys = ON",
            "INSERT INTO x.d VALUES (6)",
            "INSERT INTO x.c VALUES (7, 1)",
            "SELECT count(*) FROM x.c",
            "BEGIN",
            "INSERT INTO m VALUES (1)",
            "INSERT INTO x.c VALUES (8, 2)",
            "COMMIT",
            "SELECT count(*) FROM m",
            "INSERT INTO x.p VALUES (8)",
            "COMMIT",
            "SELECT (SELECT count(*) FROM x.c), (SELECT count(*) FROM m)",
            "BEGIN",
            "PRAGMA defer_foreign_keys = ON",
            "INSERT INTO x.d VALUES (9)",
            "SELECT count(*) FROM x.d",
            "COMMIT",
            "INSERT INTO x.p VALUES (9)",
            "COMMIT",
            "PRAGMA defer_foreign_keys",
            "SELECT count(*) FROM x.d",
            "BEGIN",
            "INSERT INTO m VALUES (2)",
            "INSERT INTO x.c VALUES (10, 3)",
            "COMMIT",
            "ROLLBACK",
            "SELECT (SELECT count(*) FROM x.c), (SELECT count(*) FROM m)",
            "PRAGMA case_sensitive_like = ON",
            "SELECT count(*) FROM x.p WHERE 'A' LIKE 'a'",
            "PRAGMA case_sensitive_like = OFF",
            "SELECT count(*) FROM x.p WHERE 'A' LIKE 'a'",
            "CREATE TABLE x.r(n INTEGER PRIMARY KEY, v)",
            "CREATE TRIGGER x.rt AFTER UPDATE ON r WHEN new.v < 5 \
             BEGIN UPDATE r SET v = v + 1 WHERE n = new.n; END",
            "INSERT INTO x.r VALUES (1, 0)",
            "UPDATE x.r SET v = 1",
            "SELECT * FROM x.r",
            "PRAGMA recursive_triggers = ON",
            "UPDATE x.r SET v = 1",
            "SELECT * FROM x.r",
            "PRAGMA foreign_keys = OFF",
            "INSERT INTO x.d VALUES (77)",
            "SELECT count(*) FROM x.d",
        ],
    )]);
}
