//! bd-zmqte: with foreign keys on, DROP TABLE of an ordinary table that a
//! foreign key of its own schema references first runs `DELETE FROM` the
//! table with the table's own triggers disabled, as stock's
//! sqlite3FkDropTable does. FrankenSQLite dropped the table outright: a
//! parent whose children still pointed at it went, leaving them orphaned,
//! CASCADE, SET NULL and SET DEFAULT never ran, and changes() was not the
//! deleted row count.
//!
//! Each script runs on FrankenSQLite in memory and in a file, on a fresh
//! connection, and every step must answer as stock (rusqlite's bundled SQLite
//! 3.54.1) does; stock's answers are pinned. The refusals keep the table, its
//! rows and the children an action had already changed: NO ACTION, RESTRICT
//! (also self-referencing, and under DROP TABLE IF EXISTS), a SET DEFAULT
//! whose default names a deleted row, a grandchild NO ACTION reached through
//! a CASCADE, a TEMP parent, and an immediate key inside BEGIN (the
//! transaction keeps its earlier row). A deferred key inside BEGIN lets the
//! DROP through and refuses COMMIT until the child table goes too. The
//! controls, which the base code already passed: an unreferenced table's
//! DROP leaves changes() alone, and with foreign keys off the children stay.
//!
//! A deferred key in autocommit stops after the refusal and the row count:
//! stock's connection afterwards reads that table as missing while still
//! holding its rows, which is no behaviour to copy.
//!
//! Not covered: the implicit DELETE of a dropped child table with a deferred
//! key while violations are outstanding (it changes only changes()), DML on a
//! child whose parent table is gone, and FK mismatch errors (bd-fy65d).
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
        name: "refused_while_children_remain",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT)",
            "INSERT INTO p VALUES (1, 'a'), (2, 'b'), (3, 'c')",
            "CREATE TABLE c_na(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id))",
            "INSERT INTO c_na VALUES (10, 1)",
            "CREATE TABLE log(msg TEXT)",
            "CREATE TRIGGER p_ad AFTER DELETE ON p \
             BEGIN INSERT INTO log VALUES ('p deleted ' || old.id); END",
        ],
        steps: &[
            ("DROP TABLE p", FK_FAILED),
            ("SELECT count(*) FROM p", "ok[3]"),
            ("SELECT count(*) FROM log", "ok[0]"),
            ("DELETE FROM c_na", "ok"),
            ("DROP TABLE p", "ok"),
            ("SELECT changes()", "ok[3]"),
            (
                "SELECT count(*) FROM sqlite_master WHERE name IN ('p', 'p_ad')",
                "ok[0]",
            ),
            // The parent's own trigger stayed silent.
            ("SELECT count(*) FROM log", "ok[0]"),
        ],
    },
    Script {
        name: "actions_run_parent_triggers_silent",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE log(msg TEXT)",
            "CREATE TABLE q(id INTEGER PRIMARY KEY)",
            "INSERT INTO q VALUES (1), (2)",
            "CREATE TABLE c_cas(id INTEGER PRIMARY KEY, qid INT REFERENCES q(id) ON DELETE CASCADE)",
            "INSERT INTO c_cas VALUES (20, 1), (21, 2), (22, NULL)",
            "CREATE TABLE c_sn(id INTEGER PRIMARY KEY, qid INT REFERENCES q(id) ON DELETE SET NULL)",
            "INSERT INTO c_sn VALUES (30, 1)",
            "CREATE TRIGGER c_cas_ad AFTER DELETE ON c_cas \
             BEGIN INSERT INTO log VALUES ('cascade ' || old.id); END",
            "CREATE TRIGGER q_bd BEFORE DELETE ON q \
             BEGIN SELECT RAISE(ABORT, 'q trigger fired'); END",
        ],
        steps: &[
            ("DROP TABLE q", "ok"),
            ("SELECT changes()", "ok[2]"),
            (
                "SELECT group_concat(id || ':' || ifnull(qid, '-')) FROM (SELECT * FROM c_cas ORDER BY id)",
                "ok[22:-]",
            ),
            (
                "SELECT group_concat(id || ':' || ifnull(qid, '-')) FROM (SELECT * FROM c_sn ORDER BY id)",
                "ok[30:-]",
            ),
            // The children's trigger fired for the cascade.
            (
                "SELECT group_concat(msg, '|') FROM (SELECT msg FROM log ORDER BY rowid)",
                "ok[cascade 20|cascade 21]",
            ),
            (
                "SELECT count(*) FROM sqlite_master WHERE name LIKE 'q%'",
                "ok[0]",
            ),
        ],
    },
    Script {
        name: "self_reference",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE s(id INTEGER PRIMARY KEY, up INT REFERENCES s(id))",
            "INSERT INTO s VALUES (1, NULL), (2, 1), (3, 2)",
            "CREATE TABLE sr(id INTEGER PRIMARY KEY, up INT REFERENCES sr(id) ON DELETE RESTRICT)",
            "INSERT INTO sr VALUES (1, NULL), (2, 1)",
        ],
        steps: &[
            ("DROP TABLE s", "ok"),
            (
                "SELECT count(*) FROM sqlite_master WHERE name = 's'",
                "ok[0]",
            ),
            ("DROP TABLE sr", FK_FAILED),
            ("SELECT count(*) FROM sr", "ok[2]"),
        ],
    },
    Script {
        name: "set_default",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE g(id INTEGER PRIMARY KEY)",
            "INSERT INTO g VALUES (1), (2)",
            "CREATE TABLE c_g(id INTEGER PRIMARY KEY, \
             gid INT DEFAULT 2 REFERENCES g(id) ON DELETE SET DEFAULT)",
            "INSERT INTO c_g VALUES (1, 1)",
            "CREATE TABLE g2(id INTEGER PRIMARY KEY)",
            "INSERT INTO g2 VALUES (1)",
            "CREATE TABLE c_g2(id INTEGER PRIMARY KEY, \
             gid INT DEFAULT NULL REFERENCES g2(id) ON DELETE SET DEFAULT)",
            "INSERT INTO c_g2 VALUES (1, 1)",
        ],
        steps: &[
            // The default names row 2, which the DELETE removes too.
            ("DROP TABLE g", FK_FAILED),
            ("SELECT count(*) FROM g", "ok[2]"),
            ("SELECT group_concat(id || ':' || gid) FROM c_g", "ok[1:1]"),
            ("DROP TABLE g2", "ok"),
            (
                "SELECT group_concat(id || ':' || ifnull(gid, '-')) FROM c_g2",
                "ok[1:-]",
            ),
        ],
    },
    Script {
        name: "grandchild_under_cascade",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE a(id INTEGER PRIMARY KEY)",
            "INSERT INTO a VALUES (1)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, aid INT REFERENCES a(id) ON DELETE CASCADE)",
            "INSERT INTO b VALUES (5, 1)",
            "CREATE TABLE gc(id INTEGER PRIMARY KEY, bid INT REFERENCES b(id))",
            "INSERT INTO gc VALUES (9, 5)",
        ],
        steps: &[
            ("DROP TABLE a", FK_FAILED),
            ("SELECT count(*) FROM a", "ok[1]"),
            // The cascade the refused DROP ran is undone.
            ("SELECT count(*) FROM b", "ok[1]"),
            ("DELETE FROM gc", "ok"),
            ("DROP TABLE a", "ok"),
            ("SELECT count(*) FROM b", "ok[0]"),
        ],
    },
    Script {
        name: "deferred_in_transaction",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE d(id INTEGER PRIMARY KEY)",
            "INSERT INTO d VALUES (1)",
            "CREATE TABLE c_d(id INTEGER PRIMARY KEY, did INT REFERENCES d(id) \
             DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO c_d VALUES (60, 1)",
        ],
        steps: &[
            ("BEGIN", "ok"),
            ("DROP TABLE d", "ok"),
            ("COMMIT", FK_FAILED),
            (
                "SELECT group_concat(name) FROM sqlite_master WHERE name IN ('d', 'c_d')",
                "ok[c_d]",
            ),
            ("DROP TABLE c_d", "ok"),
            ("COMMIT", "ok"),
            (
                "SELECT count(*) FROM sqlite_master WHERE name IN ('d', 'c_d')",
                "ok[0]",
            ),
        ],
    },
    Script {
        name: "immediate_in_transaction",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE e(id INTEGER PRIMARY KEY)",
            "INSERT INTO e VALUES (1)",
            "CREATE TABLE c_e(id INTEGER PRIMARY KEY, eid INT REFERENCES e(id))",
            "INSERT INTO c_e VALUES (70, 1)",
        ],
        steps: &[
            ("BEGIN", "ok"),
            ("INSERT INTO e VALUES (2)", "ok"),
            ("DROP TABLE e", FK_FAILED),
            ("SELECT count(*) FROM e", "ok[2]"),
            ("COMMIT", "ok"),
            ("SELECT count(*) FROM e", "ok[2]"),
        ],
    },
    Script {
        name: "deferred_autocommit",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE de(id INTEGER PRIMARY KEY)",
            "INSERT INTO de VALUES (1)",
            "CREATE TABLE c_de(id INTEGER PRIMARY KEY, eid INT REFERENCES de(id) \
             DEFERRABLE INITIALLY DEFERRED)",
            "INSERT INTO c_de VALUES (70, 1)",
        ],
        steps: &[
            ("DROP TABLE de", FK_FAILED),
            ("SELECT count(*) FROM de", "ok[1]"),
        ],
    },
    Script {
        name: "without_rowid_composite",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE w(a INT, b INT, PRIMARY KEY (a, b)) WITHOUT ROWID",
            "INSERT INTO w VALUES (1, 1), (1, 2)",
            "CREATE TABLE c_w(id INTEGER PRIMARY KEY, a INT, b INT, \
             FOREIGN KEY (a, b) REFERENCES w(a, b) ON DELETE CASCADE)",
            "INSERT INTO c_w VALUES (80, 1, 2), (81, 1, NULL)",
        ],
        steps: &[
            ("DROP TABLE w", "ok"),
            ("SELECT group_concat(id) FROM c_w", "ok[81]"),
        ],
    },
    Script {
        name: "restrict_if_exists",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TABLE x(id INTEGER PRIMARY KEY)",
            "INSERT INTO x VALUES (1)",
            "CREATE TABLE c_x(id INTEGER PRIMARY KEY, xid INT REFERENCES x(id) ON DELETE RESTRICT)",
            "INSERT INTO c_x VALUES (90, 1)",
        ],
        steps: &[
            ("DROP TABLE IF EXISTS x", FK_FAILED),
            ("SELECT count(*) FROM x", "ok[1]"),
        ],
    },
    Script {
        name: "temp_tables",
        setup: &[
            "PRAGMA foreign_keys = ON",
            "CREATE TEMP TABLE tp(id INTEGER PRIMARY KEY)",
            "INSERT INTO tp VALUES (1), (2)",
            "CREATE TEMP TABLE tc(id INTEGER PRIMARY KEY, pid INT REFERENCES tp(id) ON DELETE CASCADE)",
            "INSERT INTO tc VALUES (1, 1)",
            "CREATE TEMP TABLE tp2(id INTEGER PRIMARY KEY)",
            "INSERT INTO tp2 VALUES (1)",
            "CREATE TEMP TABLE tc2(id INTEGER PRIMARY KEY, pid INT REFERENCES tp2(id))",
            "INSERT INTO tc2 VALUES (1, 1)",
        ],
        steps: &[
            ("DROP TABLE tp2", FK_FAILED),
            ("SELECT count(*) FROM tp2", "ok[1]"),
            ("DROP TABLE tp", "ok"),
            ("SELECT changes()", "ok[2]"),
            ("SELECT count(*) FROM tc", "ok[0]"),
        ],
    },
    Script {
        name: "unreferenced_table_control",
        setup: &["PRAGMA foreign_keys = ON", "CREATE TABLE plain(a)"],
        steps: &[
            ("INSERT INTO plain VALUES (1), (2)", "ok"),
            ("DROP TABLE plain", "ok"),
            ("SELECT changes()", "ok[2]"),
        ],
    },
    Script {
        name: "foreign_keys_off_control",
        setup: &[
            "CREATE TABLE r(id INTEGER PRIMARY KEY)",
            "INSERT INTO r VALUES (1)",
            "CREATE TABLE c_r(id INTEGER PRIMARY KEY, rid INT REFERENCES r(id) ON DELETE CASCADE)",
            "INSERT INTO c_r VALUES (40, 1)",
            "PRAGMA foreign_keys = OFF",
        ],
        steps: &[
            ("DROP TABLE r", "ok"),
            ("SELECT count(*) FROM c_r", "ok[1]"),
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

async fn fsqlite_outcome(conn: &Connection, sql: &str) -> String {
    let result = if sql.trim_start().to_ascii_uppercase().starts_with("SELECT") {
        conn.query(sql).await.map(|rows| {
            rows.iter()
                .map(|row| row.values().iter().map(render_f).collect())
                .collect()
        })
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

async fn fsqlite_outcomes(conn: &Connection, script: &Script) -> Vec<String> {
    for sql in script.setup {
        if let Err(error) = conn.execute(sql).await {
            panic!("{}: fsqlite setup `{sql}`: {error}", script.name);
        }
    }
    let mut outcomes = Vec::with_capacity(script.steps.len());
    for (sql, _) in script.steps {
        outcomes.push(fsqlite_outcome(conn, sql).await);
    }
    outcomes
}

#[test]
fn bd_zmqte_drop_table_runs_the_foreign_key_delete_like_stock() {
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
            let file = dir.path().join(format!("{index}.db"));
            for target in [":memory:", file.to_str().unwrap()] {
                let conn = Connection::open(target).await.unwrap();
                let got = fsqlite_outcomes(&conn, script).await;
                let mode = if target == ":memory:" {
                    "memory"
                } else {
                    "file"
                };
                for (((sql, _), actual), stock) in script.steps.iter().zip(&got).zip(expected) {
                    if actual != stock {
                        diffs.push(format!(
                            "{} {mode} `{sql}`:\n  fsqlite={actual}\n  stock  ={stock}",
                            script.name
                        ));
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
