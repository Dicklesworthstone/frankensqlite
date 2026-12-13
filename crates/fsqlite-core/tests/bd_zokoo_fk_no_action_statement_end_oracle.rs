//! bd-zokoo: an immediate NO ACTION foreign key is checked when the statement
//! ends, as stock's per-statement violation counter does, and only for the
//! parent keys the statement took away.
//!
//! A DELETE used to refuse at the first deleted parent row that still had
//! children, before anything was deleted, so deleting a manager together
//! with their reports, or a parent whose AFTER DELETE trigger removes the
//! children, failed. An UPDATE of a parent key and a REPLACE victim did wait
//! for the statement end, but re-checked every row and key of the whole child
//! table, so an unrelated child that was already orphaned refused them.
//!
//! Each script runs on FrankenSQLite in memory and in a file, one-shot and
//! prepared, and every step must answer as stock (rusqlite's bundled SQLite
//! 3.54.1) does; stock's answers are pinned. The negative cases: a partial
//! subtree delete that leaves a real orphan is refused and keeps its rows, a
//! RESTRICT key refuses at once even when the same statement deletes the
//! children, a NOCASE parent key still finds its children (`'ABC'` under
//! `'abc'`) at the statement end, a deferred key still waits for COMMIT, and
//! a refused DELETE inside BEGIN keeps the transaction's earlier rows.
//!
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

type Rows = Result<Vec<Vec<String>>, String>;

const FK_FAILED: &str = "err:FOREIGN KEY constraint failed";

struct Script {
    name: &'static str,
    setup: &'static [&'static str],
    /// Each statement with stock's pinned outcome.
    steps: &'static [(&'static str, &'static str)],
}

const SCRIPTS: &[Script] = &[
    Script {
        name: "self_reference",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE e(id INTEGER PRIMARY KEY, mgr INT REFERENCES e(id))",
            "INSERT INTO e VALUES (1, NULL), (2, 1), (3, 1), (4, 2), (5, NULL), (6, 5)",
        ],
        steps: &[
            // A manager and their report, in one statement.
            ("DELETE FROM e WHERE id IN (5, 6)", "ok"),
            (
                "SELECT group_concat(id) FROM (SELECT id FROM e ORDER BY id)",
                "ok[1,2,3,4]",
            ),
            // 3 and 4 would point at deleted rows.
            ("DELETE FROM e WHERE id IN (1, 2)", FK_FAILED),
            (
                "SELECT group_concat(id) FROM (SELECT id FROM e ORDER BY id)",
                "ok[1,2,3,4]",
            ),
            ("UPDATE e SET id = id + 100, mgr = mgr + 100", "ok"),
            (
                "SELECT group_concat(id || ':' || ifnull(mgr, '-')) FROM (SELECT * FROM e ORDER BY id)",
                "ok[101:-,102:101,103:101,104:102]",
            ),
            ("DELETE FROM e", "ok"),
            ("SELECT count(*) FROM e", "ok[0]"),
        ],
    },
    Script {
        name: "restrict_is_immediate",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE r(id INTEGER PRIMARY KEY, up INT REFERENCES r(id) ON DELETE RESTRICT)",
            "INSERT INTO r VALUES (1, NULL), (2, 1)",
        ],
        steps: &[
            ("DELETE FROM r", FK_FAILED),
            ("SELECT count(*) FROM r", "ok[2]"),
            ("DELETE FROM r WHERE id = 2", "ok"),
            ("DELETE FROM r", "ok"),
        ],
    },
    Script {
        name: "triggers_and_an_unrelated_orphan",
        setup: &[
            // rusqlite's bundled SQLite turns foreign keys on by default
            // (SQLITE_DEFAULT_FOREIGN_KEYS=1); the orphan below is stored
            // with them off, the shell's default.
            "PRAGMA foreign_keys = OFF",
            "CREATE TABLE p(id INTEGER PRIMARY KEY)",
            "INSERT INTO p VALUES (1), (2), (3)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id))",
            // 11 points at no parent; it was stored with foreign keys off.
            "INSERT INTO c VALUES (10, 1), (11, 99), (12, 2), (13, 3)",
            "PRAGMA foreign_keys = ON",
            "CREATE TRIGGER p_au AFTER UPDATE ON p WHEN old.id = 1 \
             BEGIN UPDATE c SET pid = new.id WHERE pid = old.id; END",
            "CREATE TRIGGER p_ad AFTER DELETE ON p WHEN old.id = 7 \
             BEGIN DELETE FROM c WHERE pid = old.id; END",
        ],
        steps: &[
            // The trigger re-points child 10.
            ("UPDATE p SET id = 7 WHERE id = 1", "ok"),
            // Nothing re-points child 12.
            ("UPDATE p SET id = 8 WHERE id = 2", FK_FAILED),
            // The victim's key comes back.
            ("REPLACE INTO p VALUES (3)", "ok"),
            // The trigger deletes child 10.
            ("DELETE FROM p WHERE id = 7", "ok"),
            ("DELETE FROM p WHERE id = 3", FK_FAILED),
            (
                "SELECT group_concat(id) FROM (SELECT id FROM p ORDER BY id)",
                "ok[2,3]",
            ),
            (
                "SELECT group_concat(id || ':' || pid) FROM (SELECT * FROM c ORDER BY id)",
                "ok[11:99,12:2,13:3]",
            ),
        ],
    },
    Script {
        name: "nocase_parent_key",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE np(k TEXT COLLATE NOCASE PRIMARY KEY)",
            "INSERT INTO np VALUES ('abc'), ('xyz')",
            "CREATE TABLE nc(id INTEGER PRIMARY KEY, k TEXT REFERENCES np(k))",
            "INSERT INTO nc VALUES (1, 'ABC')",
        ],
        steps: &[
            ("DELETE FROM np WHERE k = 'abc'", FK_FAILED),
            ("UPDATE np SET k = 'abd' WHERE k = 'abc'", FK_FAILED),
            (
                "SELECT group_concat(k) FROM (SELECT k FROM np ORDER BY k)",
                "ok[abc,xyz]",
            ),
            // The same key under NOCASE: the child still has its parent.
            ("UPDATE np SET k = 'ABC' WHERE k = 'abc'", "ok"),
            ("DELETE FROM nc", "ok"),
            ("DELETE FROM np WHERE k = 'abc'", "ok"),
        ],
    },
    Script {
        name: "deferred_waits_for_commit",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE dp(id INTEGER PRIMARY KEY)",
            "INSERT INTO dp VALUES (1), (2)",
            "CREATE TABLE dc(id INTEGER PRIMARY KEY, pid INT REFERENCES dp(id) \
             DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO dc VALUES (1, 1), (2, 2)",
        ],
        steps: &[
            // Without BEGIN the statement end is the commit.
            ("DELETE FROM dp WHERE id = 1", FK_FAILED),
            ("SELECT count(*) FROM dp", "ok[2]"),
            ("BEGIN", "ok"),
            ("DELETE FROM dp WHERE id = 1", "ok"),
            ("COMMIT", FK_FAILED),
            ("INSERT INTO dp VALUES (1)", "ok"),
            ("COMMIT", "ok"),
            ("BEGIN", "ok"),
            ("UPDATE dp SET id = 5 WHERE id = 2", "ok"),
            ("COMMIT", FK_FAILED),
            ("UPDATE dc SET pid = 5 WHERE pid = 2", "ok"),
            ("COMMIT", "ok"),
            (
                "SELECT group_concat(id || ':' || pid) FROM (SELECT * FROM dc ORDER BY id)",
                "ok[1:1,2:5]",
            ),
        ],
    },
    Script {
        name: "refused_delete_in_a_transaction",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE tp(id INTEGER PRIMARY KEY)",
            "INSERT INTO tp VALUES (1), (2)",
            "CREATE TABLE tc(id INTEGER PRIMARY KEY, pid INT REFERENCES tp(id))",
            "INSERT INTO tc VALUES (10, 1)",
        ],
        steps: &[
            ("BEGIN", "ok"),
            ("INSERT INTO tp VALUES (3)", "ok"),
            ("DELETE FROM tp", FK_FAILED),
            (
                "SELECT group_concat(id) FROM (SELECT id FROM tp ORDER BY id)",
                "ok[1,2,3]",
            ),
            ("COMMIT", "ok"),
            (
                "SELECT group_concat(id) FROM (SELECT id FROM tp ORDER BY id)",
                "ok[1,2,3]",
            ),
        ],
    },
];

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn render_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "N".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f}"),
        SqliteValue::Text(text) => String::from_utf8_lossy(text.as_bytes_direct()).into_owned(),
        SqliteValue::Blob(bytes) => format!("x{}", hex(bytes)),
    }
}

fn render_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "N".to_owned(),
        ValueRef::Integer(n) => n.to_string(),
        ValueRef::Real(f) => format!("{f}"),
        ValueRef::Text(bytes) => String::from_utf8_lossy(bytes).into_owned(),
        ValueRef::Blob(bytes) => format!("x{}", hex(bytes)),
    }
}

/// `ok`, `ok[row;row]` (values joined by `:`), or `err:<message>`.
fn outcome(rows: &Rows) -> String {
    match rows {
        Ok(rows) if rows.is_empty() => "ok".to_owned(),
        Ok(rows) => format!(
            "ok[{}]",
            rows.iter()
                .map(|row| row.join(":"))
                .collect::<Vec<_>>()
                .join(";")
        ),
        Err(message) => format!("err:{message}"),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Rows {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(
                (0..width)
                    .map(|i| render_r(row.get_ref_unwrap(i)))
                    .collect(),
            );
        }
        Ok(out)
    };
    run().map_err(|error| match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    })
}

/// fsqlite's message without the " in <SQL> at offset N" suffix, which
/// rusqlite keeps out of its message.
fn fsqlite_message(error: &dyn std::fmt::Display, sql: &str) -> String {
    let message = error.to_string();
    let suffix = format!(" in {sql} at offset ");
    message
        .split_once(&suffix)
        .map_or_else(|| message.clone(), |(head, _)| head.to_owned())
}

fn render_rows(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(render_f).collect())
        .collect()
}

async fn fsqlite_outcome(conn: &Connection, sql: &str, prepared: bool) -> String {
    let head = sql.trim_start().to_ascii_uppercase();
    let is_query = head.starts_with("SELECT") || head.starts_with("PRAGMA");
    // Transaction control runs one-shot in every mode; the DML and the
    // reads are what run prepared.
    let control = head.starts_with("BEGIN") || head.starts_with("COMMIT");
    let result = if prepared && !control {
        match conn.prepare(sql).await {
            Ok(statement) if is_query => statement.query().await.map(|rows| render_rows(&rows)),
            Ok(statement) => statement.execute().await.map(|_| Vec::new()),
            Err(error) => Err(error),
        }
    } else if is_query {
        conn.query(sql).await.map(|rows| render_rows(&rows))
    } else {
        conn.execute(sql).await.map(|_| Vec::new())
    };
    outcome(&result.map_err(|error| fsqlite_message(&error, sql)))
}

fn stock_outcomes(script: &Script) -> Vec<String> {
    let conn = rusqlite::Connection::open_in_memory().unwrap();
    for sql in script.setup {
        conn.execute_batch(sql)
            .unwrap_or_else(|error| panic!("{}: stock setup `{sql}`: {error}", script.name));
    }
    script
        .steps
        .iter()
        .map(|(sql, _)| outcome(&stock_rows(&conn, sql)))
        .collect()
}

async fn fsqlite_outcomes(conn: &Connection, script: &Script, prepared: bool) -> Vec<String> {
    for sql in script.setup {
        if let Err(error) = conn.execute(sql).await {
            panic!("{}: fsqlite setup `{sql}`: {error}", script.name);
        }
    }
    let mut outcomes = Vec::with_capacity(script.steps.len());
    for (sql, _) in script.steps {
        outcomes.push(fsqlite_outcome(conn, sql, prepared).await);
    }
    outcomes
}

#[test]
fn bd_zokoo_no_action_is_checked_at_statement_end_like_stock() {
    let mut expected = Vec::new();
    for script in SCRIPTS {
        let stock = stock_outcomes(script);
        for ((sql, pinned), got) in script.steps.iter().zip(&stock) {
            assert_eq!(
                got, pinned,
                "{}: stock's answer to `{sql}` moved",
                script.name
            );
        }
        expected.push(stock);
    }

    let dir = tempfile::tempdir().unwrap();
    let mut diffs = Vec::new();
    asupersync::test_utils::run_test(|| async {
        for (index, (script, expected)) in SCRIPTS.iter().zip(&expected).enumerate() {
            for prepared in [false, true] {
                let file = dir.path().join(format!("{index}-{prepared}.db"));
                for target in [":memory:", file.to_str().unwrap()] {
                    let conn = Connection::open(target).await.unwrap();
                    let got = fsqlite_outcomes(&conn, script, prepared).await;
                    let mode = format!(
                        "{} {} {}",
                        script.name,
                        if target == ":memory:" {
                            "memory"
                        } else {
                            "file"
                        },
                        if prepared { "prepared" } else { "one-shot" }
                    );
                    for (((sql, _), actual), stock) in script.steps.iter().zip(&got).zip(expected) {
                        if actual != stock {
                            diffs.push(format!(
                                "{mode} `{sql}`:\n  fsqlite={actual}\n  stock  ={stock}"
                            ));
                        }
                    }
                }
            }
        }
    });
    assert!(
        diffs.is_empty(),
        "{} divergence(s) from stock:\n{}",
        diffs.len(),
        diffs.join("\n")
    );
}
