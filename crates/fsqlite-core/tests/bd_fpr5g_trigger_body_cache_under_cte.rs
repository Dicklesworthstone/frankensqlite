#![recursion_limit = "512"]
//! bd-fpr5g: a statement with a WITH clause compiled its trigger bodies again
//! for every firing row. The statement turns the compiled-program cache off
//! for its own scope (its CTE names resolve to temporary roots), and the
//! trigger scope kept that bypass, although a trigger body cannot see the
//! caller's CTEs (they are hidden for the trigger's duration) and binds
//! NEW / OLD as parameters, so its text identifies its program. The trigger
//! scope now reuses compiled programs.
//!
//! The keepers pin the compile count of a CTE-fed trigger insert (a constant
//! handful, not two per firing row) and, against bundled SQLite 3.54.1 on
//! `:memory:` and on a file, that the reuse does not leak a scope: a CTE named
//! like a body table shadows it for the outer statement only, programs cached
//! inside a WITH scope serve a plain statement afterwards and the other way
//! round, and a body that names only a caller's CTE fails as stock fails. The
//! hot-path profile counters are process-global, so the tests run one at a
//! time. A statement that fires a trigger is replayed row by row, which strict
//! mode refuses, so these run without it.
//!
//! Lever 2 shares the trigger definitions (`Arc`) between the connection's
//! list, its savepoint snapshots and each firing, and keeps only trigger names
//! on the recursion stack. The last two keepers hold what that touches: an
//! ALTER TABLE RENAME / RENAME COLUMN rolled back (or rolled back to a
//! savepoint) leaves the trigger as it was, a committed one rewrites it, and
//! `recursive_triggers` OFF stops only the trigger re-entering itself, while ON
//! lets it recurse.
//!
//! Lever 3b runs a bound INSERT, UPDATE or DELETE through its compiled program
//! after its first firing (the kernel in connection/insert_batch.rs, whose lib
//! tests count the kernel runs). The last keeper holds what that kernel must
//! give up or keep: a trigger on its target, foreign keys turned on, a failing
//! firing, conflict overrides, rollback, and a TEMP target.
//!
//! Lever RC (retained cursors) keeps the cursor a trigger body's program
//! displaces from the engine's slot as a spare, which the next open of its
//! root takes back (fsqlite-vdbe's lib test pins that). Its keeper writes the
//! bodies' tables and the firing table from everywhere a spare could go stale
//! under: outside the bodies, from the firing table's own trigger with
//! recursion off and on, after a DROP / CREATE / CREATE INDEX, and after a
//! savepoint rollback and a failed statement.
//!
//! Lever 5 runs the outer INSERT ... SELECT replay of a materialized SELECT,
//! and of a stream while temp roots exist, through GH#516's compiled row
//! program; its keeper replays across a chunk boundary, through RAISE,
//! conflict overrides, a source-writing trigger, a view read in a body and a
//! rollback.
//!
//! Lever W1 evaluates a WHEN guard of literals and operators on the
//! synchronous twin; lever W2 binds such a guard once per trigger and frame
//! shape, and each firing writes only its own OLD / NEW values into that
//! bound tree. Their keepers run guards over rows that make them TRUE, FALSE
//! and NULL, and W2's also between drops, re-creations, ALTERs, TEMP objects
//! and a savepoint rollback, which change a template's trigger or shape.
//!
//! Lever W3 skips a bound body UPDATE or DELETE whose WHERE has an AND
//! conjunct over OLD / NEW alone that is FALSE or NULL for the firing row, as
//! stock codes such a constant term once, ahead of its loop. Its keeper runs
//! such conjuncts TRUE, FALSE and NULL beside column terms, OR operands, twin
//! declines, a raising constant term before and after one, body statements
//! stock refuses when it compiles the trigger, and a view's INSTEAD OF
//! triggers.
//!
//! Lever N1 takes the NEW row of an INSERT ... VALUES row whose terms are all
//! in-range `?NNN` placeholders (every replayed row's template) from its
//! parameters, without evaluating the terms. Its keeper logs every NEW column
//! from replays and from prepared INSERTs whose parameters come in order,
//! permuted, repeated and mixed with expressions and literals, and checks a
//! foreign-key child INSERT with permuted parameters.
//!
//! Lever 2b (bd-1rcrx) counts a `CASE` whose operand, `WHEN`/`THEN` arms, and
//! `ELSE` are all plain as plain so DML and SELECT statements holding one skip
//! placeholder renumbering and pre-dispatch subquery rewriting. Its keeper
//! checks plain `CASE`, numbered/anonymous/named placeholders inside `CASE`,
//! subqueries inside `CASE` arms, and trigger bodies with `CASE` against stock
//! 3.54.1 (ad hoc and prepared, `:memory:` and file-backed).

use fsqlite_core::connection::{
    Connection, hot_path_profile_snapshot, reset_hot_path_profile, set_hot_path_profile_enabled,
};
use fsqlite_types::value::SqliteValue;

static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn render_fsqlite(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".into(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!("x{b:02x?}"),
    }
}

fn render_stock(value: &rusqlite::types::Value) -> String {
    match value {
        rusqlite::types::Value::Null => "NULL".into(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!("x{b:02x?}"),
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut statement = conn.prepare(sql).expect("stock verify prepares");
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .expect("stock verify runs")
}

async fn fsqlite_rows(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite verify `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect()
}

fn database_path(dir: &tempfile::TempDir, file_backed: bool) -> String {
    if file_backed {
        dir.path().join("fpr5g.db").to_str().unwrap().to_owned()
    } else {
        ":memory:".to_owned()
    }
}

/// The bead's trigger: a WHEN guard, an INSERT and an UPDATE in the body.
const BEAD_SCHEMA: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER)",
    "CREATE TABLE lg(k, m)",
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
       INSERT INTO lg VALUES (NEW.id, NEW.a = 'x' OR NEW.b = 'Y' OR NEW.n > 10); \
       UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
     END",
];

const BEAD_ROWS: i64 = 300;

const BEAD_INSERT: &str = "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s \
    WHERE i < 300) INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s";

const BEAD_VERIFY: &[&str] = &[
    "SELECT count(*), sum(id), sum(n) FROM t",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "SELECT k, c FROM u ORDER BY k",
];

/// Compilations allowed for the 300-row CTE-fed insert: a constant handful
/// for the statement, its CTE and the two body statements. Compiling the body
/// per firing row is two programs for each of the 257 firing rows.
const MAX_BEAD_COMPILATIONS: u64 = 40;

#[test]
fn cte_fed_trigger_bodies_compile_once_and_match_stock() {
    let _serial = serial();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in BEAD_SCHEMA {
        stock.execute_batch(sql).unwrap();
    }
    stock.execute_batch(BEAD_INSERT).unwrap();
    let expected: Vec<_> = BEAD_VERIFY.iter().map(|sql| stock_rows(&stock, sql)).collect();
    // Not vacuous: every row arrives and the trigger fires for all but the
    // rows with n % 7 = 3.
    let firing = (1..=BEAD_ROWS).filter(|n| n % 7 != 3).count();
    assert_eq!(expected[0][0][0], BEAD_ROWS.to_string(), "{expected:?}");
    assert_eq!(expected[1][0][0], firing.to_string(), "{expected:?}");
    asupersync::test_utils::run_test(|| async move {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for sql in BEAD_SCHEMA {
                conn.execute(sql).await.unwrap();
            }
            set_hot_path_profile_enabled(true);
            reset_hot_path_profile();
            let outcome = conn.execute(BEAD_INSERT).await;
            let compilations = hot_path_profile_snapshot().parser.compiled_cache_misses;
            set_hot_path_profile_enabled(false);
            outcome.unwrap_or_else(|e| panic!("file_backed={file_backed}: {e}"));
            eprintln!(
                "bd-fpr5g: file_backed={file_backed}: {firing} firing rows compiled \
                 {compilations} programs"
            );
            assert!(
                compilations <= MAX_BEAD_COMPILATIONS,
                "bd-fpr5g: file_backed={file_backed}: {compilations} compilations for \
                 {firing} firing rows; trigger bodies compile per row under a WITH scope \
                 (limit {MAX_BEAD_COMPILATIONS})"
            );
            for (sql, want) in BEAD_VERIFY.iter().zip(&expected) {
                assert_eq!(
                    &fsqlite_rows(&conn, sql).await,
                    want,
                    "file_backed={file_backed}: {sql}"
                );
            }
        }
    });
}

/// A body that reads and writes `u` while callers bind a CTE named `u`, and a
/// trigger whose body names a relation that only a caller's CTE binds.
const SCOPE_SCHEMA: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)",
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "CREATE TABLE lg(id, seen, total)",
    "CREATE TRIGGER ti AFTER INSERT ON t BEGIN \
       INSERT INTO lg VALUES (NEW.id, (SELECT count(*) FROM u), (SELECT sum(c) FROM u)); \
       UPDATE u SET c = c + NEW.n WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
     END",
    "CREATE TABLE q(x)",
    "CREATE TRIGGER qi AFTER INSERT ON q BEGIN \
       INSERT INTO lg SELECT NEW.x, count(*), 0 FROM only_cte; END",
];

/// Each step runs on both engines; a step either succeeds on both or fails on
/// both. Plain statements warm the cache before and after the WITH scopes.
const SCOPE_STEPS: &[&str] = &[
    "INSERT INTO t VALUES (1, 1)",
    // The outer SELECT reads the three-row CTE u; the body still sees the
    // two-row table u.
    "WITH u(k, c) AS (SELECT 'a', 100 UNION ALL SELECT 'b', 200 UNION ALL SELECT 'c', 301) \
     INSERT INTO t SELECT 10 + c / 100, c FROM u",
    // A CTE u with another shape: a body program bound to it would have no c.
    "WITH RECURSIVE u(i) AS (SELECT 20 UNION ALL SELECT i + 1 FROM u WHERE i < 24) \
     INSERT INTO t SELECT i, i FROM u",
    "INSERT INTO t VALUES (2, 3)",
    "WITH u(k, c) AS (SELECT 'z', 7) INSERT INTO t SELECT 40, c FROM u",
    // Only the caller binds only_cte: the body fails, and the statement with it.
    "WITH only_cte(v) AS (SELECT 1) INSERT INTO q SELECT v FROM only_cte",
    "INSERT INTO t VALUES (3, 4)",
];

const SCOPE_VERIFY: &[&str] = &[
    "SELECT * FROM t ORDER BY id",
    "SELECT * FROM u ORDER BY k",
    "SELECT * FROM lg ORDER BY rowid",
    "SELECT count(*) FROM q",
];

#[test]
fn caller_ctes_stay_invisible_to_cached_trigger_bodies() {
    let _serial = serial();
    let stock = rusqlite::Connection::open_in_memory().unwrap();
    for sql in SCOPE_SCHEMA {
        stock.execute_batch(sql).unwrap();
    }
    let stock_outcomes: Vec<Option<String>> = SCOPE_STEPS
        .iter()
        .map(|sql| stock.execute_batch(sql).err().map(|e| e.to_string()))
        .collect();
    let expected: Vec<_> = SCOPE_VERIFY.iter().map(|sql| stock_rows(&stock, sql)).collect();
    // Not vacuous: the body under a CTE named u counted the table's two rows,
    // not the CTE's three, and the caller-only name failed.
    let row_11 = expected[2]
        .iter()
        .find(|row| row[0] == "11")
        .unwrap_or_else(|| panic!("stock logs no id 11: {expected:?}"));
    assert_eq!(row_11[1], "2", "{expected:?}");
    let only_cte = stock_outcomes[5]
        .as_deref()
        .unwrap_or_else(|| panic!("stock accepts the caller-only CTE: {stock_outcomes:?}"));
    assert!(only_cte.contains("no such table"), "{only_cte}");
    asupersync::test_utils::run_test(|| async move {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for sql in SCOPE_SCHEMA {
                conn.execute(sql).await.unwrap();
            }
            for (sql, stock_error) in SCOPE_STEPS.iter().zip(&stock_outcomes) {
                match (conn.execute(sql).await, stock_error) {
                    (Ok(_), None) => {}
                    (Err(error), Some(_)) => assert!(
                        error.to_string().contains("no such table"),
                        "file_backed={file_backed}: `{sql}`: {error}"
                    ),
                    (outcome, stock_error) => panic!(
                        "file_backed={file_backed}: `{sql}`: fsqlite {outcome:?}, \
                         stock {stock_error:?}"
                    ),
                }
            }
            for (sql, want) in SCOPE_VERIFY.iter().zip(&expected) {
                assert_eq!(
                    &fsqlite_rows(&conn, sql).await,
                    want,
                    "file_backed={file_backed}: {sql}"
                );
            }
        }
    });
}

/// Runs every statement on both engines; a statement returning rows is a
/// checkpoint whose rows must be stock's.
async fn assert_script_matches_stock(script: &[&str], context: &str) {
    for file_backed in [false, true] {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let conn = Connection::open(&database_path(&dir, file_backed))
            .await
            .unwrap();
        for sql in script {
            if sql.trim_start().starts_with("SELECT") {
                assert_eq!(
                    fsqlite_rows(&conn, sql).await,
                    stock_rows(&stock, sql),
                    "{context}: file_backed={file_backed}: {sql}"
                );
            } else {
                stock.execute_batch(sql).unwrap();
                conn.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("{context}: file_backed={file_backed}: {sql}: {e}"));
            }
        }
    }
}

#[test]
fn renamed_trigger_tables_and_columns_roll_back_with_the_transaction() {
    const SCRIPT: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER)",
        "CREATE TABLE lg(tag, v)",
        "CREATE TRIGGER ti AFTER INSERT ON t BEGIN \
           INSERT INTO lg VALUES ('ti', (SELECT count(*) FROM t) * 100 + NEW.a); END",
        "INSERT INTO t VALUES (1, 1)",
        "BEGIN",
        "ALTER TABLE t RENAME TO t2",
        "INSERT INTO t2 VALUES (2, 2)",
        // The rename reached the trigger inside the transaction.
        "SELECT name, tbl_name FROM sqlite_master WHERE type = 'trigger'",
        "SELECT * FROM lg ORDER BY rowid",
        "ROLLBACK",
        // Rolled back: the trigger is on t again and reads t.
        "INSERT INTO t VALUES (3, 3)",
        "SAVEPOINT s",
        "ALTER TABLE t RENAME COLUMN a TO b",
        "INSERT INTO t VALUES (4, 4)",
        "ROLLBACK TO s",
        "RELEASE s",
        "INSERT INTO t VALUES (5, 5)",
        "BEGIN",
        "ALTER TABLE t RENAME COLUMN a TO c",
        "INSERT INTO t VALUES (6, 6)",
        "COMMIT",
        // Committed: the trigger now reads NEW.c.
        "INSERT INTO t VALUES (7, 7)",
        "SELECT * FROM lg ORDER BY rowid",
        "SELECT name, tbl_name, sql FROM sqlite_master WHERE type = 'trigger'",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_script_matches_stock(SCRIPT, "rename rollback").await;
    });
}

#[test]
fn same_named_triggers_survive_ddl_and_rollback_in_their_own_catalogs() {
    const SCRIPT: &[&str] = &[
        "CREATE TABLE src(n)",
        "CREATE TABLE log(tag, n)",
        "CREATE TEMP TRIGGER same AFTER INSERT ON main.src BEGIN \
           INSERT INTO log VALUES ('temp', NEW.n); END",
        "CREATE TRIGGER Same AFTER INSERT ON src BEGIN \
           INSERT INTO log VALUES ('main', NEW.n); END",
        "CREATE TABLE scratch(n)",
        "DROP TABLE scratch",
        "INSERT INTO src VALUES (1)",
        "SAVEPOINT s",
        "DROP TRIGGER main.Same",
        "INSERT INTO src VALUES (2)",
        "SELECT * FROM log ORDER BY n, tag",
        "ROLLBACK TO s",
        "RELEASE s",
        "INSERT INTO src VALUES (3)",
        "DROP TRIGGER SAME",
        "INSERT INTO src VALUES (4)",
        "SELECT * FROM log ORDER BY n, tag",
        "SELECT name FROM main.sqlite_master WHERE type = 'trigger'",
        "SELECT name FROM temp.sqlite_master WHERE type = 'trigger'",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_script_matches_stock(SCRIPT, "schema-qualified trigger names").await;
    });
}

#[test]
fn recursion_guard_allows_another_catalogs_trigger_of_the_same_name() {
    const SCRIPT: &[&str] = &[
        "PRAGMA recursive_triggers = OFF",
        "CREATE TABLE src(n)",
        "CREATE TABLE dest(n)",
        "CREATE TABLE log(n)",
        "CREATE TRIGGER shared AFTER INSERT ON src BEGIN INSERT INTO dest VALUES (NEW.n); END",
        "CREATE TEMP TRIGGER SHARED AFTER INSERT ON main.dest BEGIN INSERT INTO log VALUES (NEW.n); END",
        "INSERT INTO src VALUES (1)",
        "SELECT * FROM log ORDER BY n",
        "DROP TRIGGER temp.SHARED",
        "CREATE TEMP TRIGGER SHARED BEFORE INSERT ON main.dest BEGIN INSERT INTO log VALUES (NEW.n); END",
        "INSERT INTO src VALUES (2)",
        "SELECT * FROM log ORDER BY n",
        "DROP TRIGGER shared",
        "DROP TRIGGER main.shared",
        "CREATE VIEW v AS SELECT n FROM dest",
        "CREATE TEMP TRIGGER shared AFTER INSERT ON main.src BEGIN INSERT INTO v VALUES (NEW.n); END",
        "CREATE TRIGGER SHARED INSTEAD OF INSERT ON v BEGIN INSERT INTO log VALUES (NEW.n); END",
        "INSERT INTO src VALUES (3)",
        "SELECT * FROM log ORDER BY n",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_script_matches_stock(SCRIPT, "recursion across trigger catalogs").await;
    });
}

#[test]
fn recursive_triggers_off_stops_only_self_reentry() {
    const SCRIPT: &[&str] = &[
        "CREATE TABLE r(n INTEGER)",
        "CREATE TABLE rl(tag, n)",
        "CREATE TRIGGER r_self AFTER INSERT ON r WHEN NEW.n < 4 BEGIN \
           INSERT INTO rl VALUES ('self', NEW.n); INSERT INTO r VALUES (NEW.n + 1); END",
        "CREATE TRIGGER r_sib AFTER INSERT ON r BEGIN INSERT INTO rl VALUES ('sib', NEW.n); END",
        // OFF (the default): r_self's own INSERT does not fire r_self again,
        // but it does fire r_sib.
        "INSERT INTO r VALUES (1)",
        "SELECT * FROM rl ORDER BY rowid",
        "SELECT count(*) FROM r",
        "DELETE FROM rl",
        "DELETE FROM r",
        "PRAGMA recursive_triggers = ON",
        // ON: r_self recurses until its WHEN stops it.
        "INSERT INTO r VALUES (1)",
        "SELECT * FROM rl ORDER BY rowid",
        "SELECT * FROM r ORDER BY rowid",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_script_matches_stock(SCRIPT, "recursive_triggers").await;
    });
}

/// Lever 3a binds a parameter-bound body statement once, and reuses it while
/// the trigger, the statement, the firing statement's conflict override, the
/// schema and the frame's shape stay the same. Each of those changes between
/// firings here, and every result is stock's.
/// - Multi-row firings under OR IGNORE and then OR REPLACE: the override goes
///   into the bound statement, so a template must not cross from one to the
///   other.
/// - A plain INSERT whose body collides fails as a whole, as in stock. The
///   `!` statements must fail on both engines.
/// - A new column (a new frame), a dropped and recreated trigger of the same
///   name (a new body), and a renamed column the body reads.
#[test]
fn bound_trigger_bodies_follow_conflict_overrides_and_schema_changes() {
    const SCRIPT: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT)",
        "CREATE TABLE lg(k INTEGER PRIMARY KEY, v TEXT)",
        "CREATE TABLE src(id INTEGER PRIMARY KEY, a TEXT)",
        "INSERT INTO src VALUES (1, 'a'), (4, 'b'), (7, 'c'), (10, 'd'), (13, 'e')",
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
           INSERT INTO lg VALUES (NEW.id % 3, NEW.a); \
           UPDATE lg SET v = v || '+' WHERE k = NEW.id % 3; END",
        "INSERT OR IGNORE INTO t SELECT id, a FROM src WHERE id < 8",
        "SELECT * FROM lg ORDER BY k",
        "DELETE FROM t",
        "INSERT OR REPLACE INTO t SELECT id, a FROM src",
        "SELECT * FROM lg ORDER BY k",
        "!INSERT INTO t VALUES (16, 'f')",
        "SELECT * FROM t ORDER BY id",
        "ALTER TABLE t ADD COLUMN b TEXT DEFAULT 'z'",
        "INSERT INTO t VALUES (17, 'g', 'h')",
        "DROP TRIGGER tr",
        "CREATE TRIGGER tr AFTER INSERT ON t BEGIN \
           INSERT INTO lg VALUES (NEW.id + 100, NEW.b); END",
        "INSERT INTO t VALUES (18, 'i', 'j')",
        "INSERT INTO t (id, a) VALUES (19, 'k')",
        "ALTER TABLE t RENAME COLUMN b TO bb",
        "INSERT INTO t VALUES (20, 'l', 'm')",
        "SELECT * FROM lg ORDER BY k",
        "SELECT * FROM t ORDER BY id",
    ];
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for sql in SCRIPT {
                if let Some(failing) = sql.strip_prefix('!') {
                    assert!(
                        stock.execute_batch(failing).is_err(),
                        "stock must refuse `{failing}`"
                    );
                    assert!(
                        conn.execute(failing).await.is_err(),
                        "file_backed={file_backed}: fsqlite must refuse `{failing}`"
                    );
                } else if sql.starts_with("SELECT") {
                    assert_eq!(
                        fsqlite_rows(&conn, sql).await,
                        stock_rows(&stock, sql),
                        "file_backed={file_backed}: {sql}"
                    );
                } else {
                    stock.execute_batch(sql).unwrap();
                    conn.execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("file_backed={file_backed}: {sql}: {e}"));
                }
            }
        }
    });
}

/// Lever 3b runs a parameter-bound body INSERT, UPDATE or DELETE through its
/// compiled program after the statement's first firing, without the
/// dispatcher's validation and rewriting, while the program is still the one
/// the dispatcher would run and the connection's state lets the shortcut
/// stand. Every result here is stock's, on `:memory:` and on a file; the `!`
/// statements must fail on both engines. The negatives are what a kernel that
/// cached its program and ran it unconditionally gets wrong:
/// - a trigger created on the UPDATE's target must fire on every later firing
///   (the UPDATE arm's tail does not fire triggers, so that target leaves the
///   kernel);
/// - foreign keys turned on, without a schema change, must be enforced on the
///   body's UPDATE of a child row;
/// - a body UPDATE that fails on one firing refuses the whole statement and
///   leaves no row behind, and the change counters stay stock's;
/// - the firing statement's OR IGNORE / OR REPLACE reaches the body, REPLACE
///   deleting the conflicting row;
/// - work done through the kernel inside a transaction or a savepoint rolls
///   back;
/// - a TEMP trigger's unqualified target becomes a new TEMP table.
const KERNEL_SCRIPT: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER)",
    "CREATE TABLE lg(k, m)",
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
    "CREATE TABLE ulog(k, c)",
    "CREATE TABLE par(id INTEGER PRIMARY KEY)",
    "CREATE TABLE ch(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES par(id))",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "INSERT INTO par VALUES (1), (2)",
    "INSERT INTO ch VALUES (1, 1)",
    "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
       INSERT INTO lg VALUES (NEW.id, NEW.n > 10); \
       UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
       DELETE FROM lg WHERE k = NEW.id - 20; \
       UPDATE ch SET pid = CASE WHEN NEW.n % 2 = 0 THEN 2 ELSE 1 END WHERE id = 1; \
     END",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 60) \
     INSERT INTO t SELECT i, i FROM s",
    "SELECT changes(), total_changes()",
    "SELECT * FROM lg ORDER BY rowid",
    "SELECT * FROM u ORDER BY k",
    "SELECT * FROM ch",
    // A body UPDATE that fails on its 15th firing.
    "CREATE TABLE t2(id INTEGER PRIMARY KEY, n INTEGER)",
    "CREATE TRIGGER t2i AFTER INSERT ON t2 BEGIN \
       UPDATE u SET k = CASE WHEN NEW.n = 15 THEN 'odd' ELSE k END WHERE k = 'even'; \
       INSERT INTO lg VALUES (NEW.id + 1000, -NEW.n); \
     END",
    "!WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 30) \
     INSERT INTO t2 SELECT i, i FROM s",
    "SELECT count(*) FROM t2",
    "SELECT count(*), sum(m) FROM lg",
    "SELECT * FROM u ORDER BY k",
    "SELECT total_changes()",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 30) \
     INSERT OR IGNORE INTO t2 SELECT i, i FROM s",
    "SELECT changes(), total_changes()",
    "SELECT * FROM u ORDER BY k",
    "SELECT count(*), sum(m) FROM lg",
    "DELETE FROM t2",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 30) \
     INSERT OR REPLACE INTO t2 SELECT i, i FROM s",
    "SELECT changes(), total_changes()",
    "SELECT * FROM u ORDER BY k",
    "SELECT count(*), sum(m) FROM lg",
    "UPDATE u SET k = 'even', c = 0 WHERE k = 'odd'",
    "INSERT INTO u VALUES ('odd', 0)",
    // A trigger on the body UPDATE's target.
    "CREATE TRIGGER tu AFTER UPDATE ON u BEGIN INSERT INTO ulog VALUES (NEW.k, NEW.c); END",
    "WITH RECURSIVE s(i) AS (SELECT 61 UNION ALL SELECT i + 1 FROM s WHERE i < 80) \
     INSERT INTO t SELECT i, i FROM s",
    "SELECT * FROM ulog ORDER BY rowid",
    "SELECT * FROM u ORDER BY k",
    "SELECT * FROM ch",
    // Foreign keys turned on: the body's UPDATE of ch must find its parent.
    "DELETE FROM par WHERE id = 2",
    "PRAGMA foreign_keys = ON",
    "!INSERT INTO t VALUES (82, 82)",
    "SELECT count(*) FROM t",
    "SELECT * FROM ch",
    "SELECT count(*), sum(m) FROM lg",
    "INSERT INTO t VALUES (83, 83)",
    "SELECT * FROM ch",
    "PRAGMA foreign_keys = OFF",
    "INSERT INTO par VALUES (2)",
    // Rolled back with the transaction, and to a savepoint.
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 100 UNION ALL SELECT i + 1 FROM s WHERE i < 140) \
     INSERT INTO t SELECT i, i FROM s",
    "SELECT count(*), sum(m) FROM lg",
    "ROLLBACK",
    "SELECT count(*), sum(m) FROM lg",
    "SELECT * FROM u ORDER BY k",
    "BEGIN",
    "INSERT INTO t VALUES (199, 199)",
    "SAVEPOINT a",
    "WITH RECURSIVE s(i) AS (SELECT 200 UNION ALL SELECT i + 1 FROM s WHERE i < 210) \
     INSERT INTO t SELECT i, i FROM s",
    "ROLLBACK TO a",
    "RELEASE a",
    "INSERT INTO t VALUES (211, 211)",
    "COMMIT",
    "SELECT * FROM lg ORDER BY rowid DESC LIMIT 4",
    "SELECT * FROM u ORDER BY k",
    "SELECT count(*) FROM ulog",
    // A TEMP trigger whose unqualified target becomes a TEMP table.
    "CREATE TEMP TRIGGER tt AFTER INSERT ON t BEGIN INSERT INTO lg VALUES (NEW.id, 'temp'); END",
    "WITH RECURSIVE s(i) AS (SELECT 300 UNION ALL SELECT i + 1 FROM s WHERE i < 310) \
     INSERT INTO t SELECT i, i FROM s",
    "CREATE TEMP TABLE lg(k, m)",
    "WITH RECURSIVE s(i) AS (SELECT 311 UNION ALL SELECT i + 1 FROM s WHERE i < 320) \
     INSERT INTO t SELECT i, i FROM s",
    "SELECT * FROM temp.lg ORDER BY rowid",
    "SELECT count(*) FROM main.lg WHERE m = 'temp'",
    "SELECT count(*), sum(k) FROM main.lg",
    "PRAGMA integrity_check",
];

/// Runs `script` on stock and on fsqlite (`:memory:`, then a file). A step
/// marked `!` must fail on both; a SELECT or `PRAGMA integrity_check` must
/// answer as stock does; every other step must succeed on both.
async fn assert_marked_script_matches_stock(script: &[&str], context: &str) {
    for file_backed in [false, true] {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let conn = Connection::open(&database_path(&dir, file_backed))
            .await
            .unwrap();
        for sql in script {
            if let Some(failing) = sql.strip_prefix('!') {
                assert!(
                    stock.execute_batch(failing).is_err(),
                    "{context}: stock must refuse `{failing}`"
                );
                assert!(
                    conn.execute(failing).await.is_err(),
                    "{context}: file_backed={file_backed}: fsqlite must refuse `{failing}`"
                );
            } else if sql.starts_with("SELECT") || sql.starts_with("PRAGMA integrity") {
                assert_eq!(
                    fsqlite_rows(&conn, sql).await,
                    stock_rows(&stock, sql),
                    "{context}: file_backed={file_backed}: {sql}"
                );
            } else {
                stock.execute_batch(sql).unwrap();
                conn.execute(sql).await.unwrap_or_else(|e| {
                    panic!("{context}: file_backed={file_backed}: {sql}: {e}")
                });
            }
        }
    }
}

#[test]
fn kernel_run_trigger_bodies_follow_targets_pragmas_failures_and_rollback() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(KERNEL_SCRIPT, "kernel").await;
    });
}

/// The engine keeps a retained cursor that a program on another root
/// displaces from its slot as a spare, and the next open of that root takes it
/// back (fsqlite-vdbe's lib test pins the mechanism). Every statement below
/// that fires or follows a trigger reopens cursors the bodies displaced. A
/// spare must never write over another cursor's work, so the steps write each
/// table the bodies write from outside the bodies, write the firing table
/// from its own trigger (recursive_triggers OFF and ON, an INSERT body and a
/// DELETE of the row before), drop and create a body's table again, index
/// it, and roll back to a savepoint and a failed statement between firings,
/// inside one transaction (where spares live) and in autocommit.
const SPARE_CURSOR_SCRIPT: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER)",
    "CREATE TABLE lg(k, m)",
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
       INSERT INTO lg VALUES (NEW.id, NEW.a = 'x' OR NEW.b = 'Y' OR NEW.n > 10); \
       UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
     END",
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    // The bodies' tables written from outside them, between firings.
    "INSERT INTO lg VALUES (-1, -1)",
    "UPDATE u SET c = c + 1000 WHERE k = 'odd'",
    "INSERT INTO t VALUES (401, 'x1', 'y1', 401)",
    "DELETE FROM lg WHERE k % 50 = 0",
    "WITH RECURSIVE s(i) AS (SELECT 402 UNION ALL SELECT i + 1 FROM s WHERE i < 700) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "SELECT * FROM u ORDER BY k",
    "SELECT count(*), sum(id) FROM t",
    // A body's table dropped and created again (its pages may serve the new
    // table), then indexed, between firings.
    "DROP TABLE lg",
    "CREATE TABLE lg(k, m)",
    "INSERT INTO t VALUES (701, 'x', 'Y', 701)",
    "CREATE INDEX lg_k ON lg(k)",
    "WITH RECURSIVE s(i) AS (SELECT 702 UNION ALL SELECT i + 1 FROM s WHERE i < 800) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "SELECT k FROM lg WHERE k BETWEEN 750 AND 760 ORDER BY k",
    // Rolled back to a savepoint, and a statement failed in a body, between
    // firings.
    "SAVEPOINT a",
    "WITH RECURSIVE s(i) AS (SELECT 801 UNION ALL SELECT i + 1 FROM s WHERE i < 850) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    "ROLLBACK TO a",
    "RELEASE a",
    "CREATE TABLE ck(v INTEGER CHECK (v <> 250))",
    "CREATE TRIGGER cki AFTER INSERT ON t WHEN NEW.id > 900 BEGIN \
       INSERT INTO ck VALUES (NEW.id - 700); END",
    "!WITH RECURSIVE s(i) AS (SELECT 901 UNION ALL SELECT i + 1 FROM s WHERE i < 1000) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    "WITH RECURSIVE s(i) AS (SELECT 1001 UNION ALL SELECT i + 1 FROM s WHERE i < 1050) \
     INSERT INTO t SELECT i, 'x' || (i % 10), 'y' || (i % 5), i FROM s",
    "COMMIT",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "SELECT * FROM u ORDER BY k",
    "SELECT count(*), sum(id), max(id) FROM t",
    "SELECT count(*), sum(v) FROM ck",
    "PRAGMA integrity_check",
    // A body that writes the firing table: an INSERT of a row past the right
    // edge (the outer rows that follow are no longer appends) and a DELETE of
    // the row before.
    "CREATE TABLE s2(id INTEGER PRIMARY KEY, n INTEGER)",
    "CREATE TABLE s2log(id, n)",
    "CREATE TRIGGER s2i AFTER INSERT ON s2 WHEN NEW.n > 0 BEGIN \
       INSERT INTO s2 VALUES (NEW.id + 100000, NEW.n - 1); \
       INSERT INTO s2log VALUES (NEW.id, NEW.n); \
       DELETE FROM s2 WHERE id = NEW.id - 1 AND NEW.id % 5 = 0; \
     END",
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 300) \
     INSERT INTO s2 SELECT i, i % 4 FROM s",
    "SELECT count(*), sum(id), sum(n) FROM s2",
    "SELECT count(*), sum(id), sum(n) FROM s2log",
    "COMMIT",
    "PRAGMA recursive_triggers = ON",
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 301 UNION ALL SELECT i + 1 FROM s WHERE i < 600) \
     INSERT INTO s2 SELECT i, i % 4 FROM s",
    "COMMIT",
    "SELECT count(*), sum(id), sum(n) FROM s2",
    "SELECT count(*), sum(id), sum(n) FROM s2log",
    "SELECT id, n FROM s2 WHERE id > 300000 ORDER BY id LIMIT 5",
    "PRAGMA recursive_triggers = OFF",
    "INSERT INTO s2 VALUES (601, 3)",
    "SELECT count(*), sum(id), sum(n) FROM s2",
    "CREATE INDEX s2_n ON s2(n)",
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 602 UNION ALL SELECT i + 1 FROM s WHERE i < 700) \
     INSERT INTO s2 SELECT i, i % 4 FROM s",
    "COMMIT",
    "SELECT n, count(*), sum(id) FROM s2 GROUP BY n ORDER BY n",
    "SELECT count(*), sum(id), sum(n) FROM s2log",
    "PRAGMA integrity_check",
];

/// Lever 2a gives a column with no DEFAULT its NULL without the evaluator.
/// The NEW row a trigger sees (BEFORE and AFTER, from VALUES, a SELECT,
/// DEFAULT VALUES, and the foreign-key path) must still hold every omitted
/// column's DEFAULT: a literal, an empty string, an explicit NULL, a quoted
/// text, an expression, and a column with none.
const DEFAULT_ROW_SCRIPT: &[&str] = &[
    "CREATE TABLE p(id INTEGER PRIMARY KEY)",
    "INSERT INTO p VALUES (1), (7)",
    "CREATE TABLE d(id INTEGER PRIMARY KEY, none_ INTEGER, lit INTEGER DEFAULT 7, \
       empty TEXT DEFAULT '', nul DEFAULT NULL, q TEXT DEFAULT 'q''s', e INTEGER DEFAULT (3 * 4), \
       r INTEGER DEFAULT 7 REFERENCES p(id), last_none TEXT)",
    "CREATE TABLE dl(tag, id, none_, lit, empty, nul, q, e, r, last_none, types)",
    // (A BEFORE trigger's NEW.id for a rowid not yet chosen is not this
    // lever's: the WHEN leaves that row out.)
    "CREATE TRIGGER db BEFORE INSERT ON d WHEN NEW.id > 0 BEGIN INSERT INTO dl VALUES ('before', NEW.id, \
       NEW.none_, NEW.lit, NEW.empty, NEW.nul, NEW.q, NEW.e, NEW.r, NEW.last_none, \
       typeof(NEW.none_) || typeof(NEW.empty) || typeof(NEW.nul) || typeof(NEW.last_none)); END",
    "CREATE TRIGGER da AFTER INSERT ON d BEGIN INSERT INTO dl VALUES ('after', NEW.id, \
       NEW.none_, NEW.lit, NEW.empty, NEW.nul, NEW.q, NEW.e, NEW.r, NEW.last_none, \
       typeof(NEW.none_) || typeof(NEW.empty) || typeof(NEW.nul) || typeof(NEW.last_none)); END",
    "INSERT INTO d(id) VALUES (1), (2)",
    "INSERT INTO d(id, lit, last_none) VALUES (3, 30, 'x')",
    "INSERT INTO d(id, none_, nul) SELECT 10 + id, id, 'n' FROM p",
    "INSERT INTO d DEFAULT VALUES",
    "PRAGMA foreign_keys = ON",
    "INSERT INTO d(id, e) VALUES (20, 99)",
    "!INSERT INTO d(id, r) VALUES (21, 5)",
    "SELECT * FROM dl ORDER BY rowid",
    "SELECT * FROM d ORDER BY id",
];

#[test]
fn trigger_new_rows_hold_every_omitted_columns_default() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(DEFAULT_ROW_SCRIPT, "default row").await;
    });
}

/// Lever 5 replays a SELECT-fed stream whose rows were materialized, and a
/// stream while temp roots exist, through the compiled row program
/// (connection/insert_batch.rs's lib tests count which streams do). Each
/// replayed row must still do what the prepared replay did: across the
/// 10,000-row chunk boundary, with BEFORE triggers that RAISE(IGNORE) or
/// RAISE(ABORT), OR IGNORE and OR REPLACE, a trigger that writes the source
/// table (within one chunk), a CTE source with a TEMP table present, a body
/// that reads a view (a materialized binding while it runs), and a rollback.
const REPLAY_SCRIPT: &[&str] = &[
    "CREATE TABLE src(i INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 10020) \
     INSERT INTO src SELECT i, i, 'g' || (i % 3) FROM s",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "CREATE TABLE lg(k, m)",
    "CREATE TRIGGER tb BEFORE INSERT ON t WHEN NEW.n % 1000 = 999 BEGIN \
       SELECT RAISE(IGNORE); END",
    "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 5 = 0 BEGIN \
       INSERT INTO lg VALUES (NEW.id, NEW.n * 2); END",
    "INSERT INTO t SELECT i, n + 0, tag FROM src",
    "SELECT changes(), total_changes()",
    "SELECT count(*), sum(id), sum(n) FROM t",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "INSERT OR IGNORE INTO t SELECT i, n + 1, 'x' FROM src WHERE i % 10 = 0",
    "SELECT changes(), total_changes()",
    "INSERT OR REPLACE INTO t SELECT i, n + 2, 'r' FROM src WHERE i % 7 = 0 AND i < 500",
    "SELECT changes(), total_changes()",
    "SELECT count(*), sum(n), sum(tag = 'r') FROM t",
    "SELECT count(*), sum(m) FROM lg",
    // A trigger that writes the source table, within one chunk.
    "CREATE TABLE t2(id INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "CREATE TRIGGER t2i AFTER INSERT ON t2 WHEN NEW.n % 5 = 0 BEGIN \
       UPDATE src SET tag = 'seen' WHERE i = NEW.id + 1; \
       INSERT INTO src VALUES (NEW.id + 100000, 0, 'new'); END",
    "INSERT INTO t2 SELECT i, n + 0, tag FROM src WHERE i <= 500",
    "SELECT count(*), sum(tag = 'seen') FROM t2",
    "SELECT count(*), sum(tag = 'seen'), sum(tag = 'new') FROM src",
    "CREATE TRIGGER t2a BEFORE INSERT ON t2 WHEN NEW.id = 777 BEGIN \
       SELECT RAISE(ABORT, 'stop at 777'); END",
    "!INSERT INTO t2 SELECT i, n + 0, tag FROM src WHERE i > 500 AND i <= 1000",
    "SELECT count(*), sum(n) FROM t2",
    "SELECT count(*), sum(tag = 'new') FROM src",
    // A CTE source while a TEMP table exists; the body reads a view.
    "CREATE TEMP TABLE scratch(x)",
    "INSERT INTO scratch VALUES (1)",
    "CREATE TABLE t3(id INTEGER PRIMARY KEY, n INTEGER)",
    "CREATE TABLE l3(id, c)",
    "CREATE VIEW v3 AS SELECT count(*) AS c, sum(n) AS s FROM t3",
    "CREATE TRIGGER t3i AFTER INSERT ON t3 BEGIN \
       INSERT INTO l3 SELECT NEW.id, c * 1000 + s FROM v3; END",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 400) \
     INSERT INTO t3 SELECT i, i FROM s",
    "SELECT count(*), sum(n) FROM t3",
    "SELECT count(*), sum(c) FROM l3",
    "SELECT * FROM scratch",
    // The rollback runs without the TEMP table: on main (eb7cd85b2, before
    // this lever) a ROLLBACK after CTE-fed INSERTs into a table with a trigger
    // empties a TEMP table, a separate defect reported by trig lane round 2.
    "DROP TABLE scratch",
    "BEGIN",
    "WITH RECURSIVE s(i) AS (SELECT 401 UNION ALL SELECT i + 1 FROM s WHERE i < 600) \
     INSERT INTO t3 SELECT i, i FROM s",
    "SELECT count(*), sum(c) FROM l3",
    "ROLLBACK",
    "SELECT count(*), sum(n) FROM t3",
    "SELECT count(*), sum(c) FROM l3",
    "PRAGMA integrity_check",
];

#[test]
fn replayed_select_rows_follow_chunks_raises_conflicts_and_temp_roots() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(REPLAY_SCRIPT, "replay").await;
    });
}

#[test]
fn spare_cursors_follow_self_writes_recursion_schema_changes_and_rollbacks() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(SPARE_CURSOR_SCRIPT, "spare cursors").await;
    });
}

/// Lever W1 evaluates a WHEN guard on the connection's synchronous truthiness
/// twin when the bound guard is made only of literals (the binder turned
/// NEW / OLD into them), comparisons, arithmetic, CAST, COLLATE, IS [NOT]
/// NULL, unary operators, AND / OR / NOT and searched CASE; every other guard
/// keeps the async evaluator. Each INSERT guard below fires one trigger that
/// logs its tag and the row, and must fire on exactly stock's rows. `null`
/// marks a guard that some row makes NULL (checked on stock, so the NULL arm
/// is exercised, not assumed). `TAG` is the guard's own tag, so a guard
/// that reads `lg` sees only its own earlier firings, whatever order the
/// triggers on one row fire in.
const WHEN_GUARDS: &[(&str, bool)] = &[
    // Arithmetic: the bead's guard, `%` by zero, integer overflow to REAL.
    ("NEW.n % 7 <> 3", true),
    ("NEW.n % (NEW.n - 4) > 0", true),
    ("NEW.n * 4611686018427387904 = 9223372036854775808.0", true),
    ("-NEW.n < -5", true),
    ("~NEW.n = -6", true),
    ("NEW.a || NEW.b = 'xY'", true),
    // Collations: b is NOCASE, a is BINARY; left, right, explicit, mixed.
    ("NEW.b = 'Y'", true),
    ("NEW.a = 'Y'", true),
    ("'Y' = NEW.b", true),
    ("NEW.b COLLATE BINARY = 'Y'", true),
    ("NEW.b < 'm'", true),
    ("NEW.a = NEW.b", true),
    ("NEW.b = NEW.a", true),
    // Classes: INTEGER and REAL columns against literals of other classes.
    // Bundled 3.54.1 fires `NEW.n = '5'` on no row (NEW.n compares without
    // its column's affinity), and an INTEGER sorts below any TEXT.
    ("NEW.n = 5.0", true),
    ("NEW.n < '5'", true),
    ("NEW.r = 2", true),
    // IS / IS NOT, NULL tests, NOT, AND / OR chains with a NULL arm.
    ("NEW.n IS 5", false),
    ("NEW.a IS NOT NULL", false),
    ("NOT (NEW.n > 5)", true),
    ("NEW.n > 100 OR NEW.r > 1.0", true),
    ("NEW.n > 3 AND NEW.r IS NULL", true),
    ("CASE WHEN NEW.n > 10 THEN 1 WHEN NEW.n IS NULL THEN NULL ELSE 0 END", true),
    ("CAST(NEW.a AS INTEGER) = 7", true),
    ("CASE WHEN NEW.n > 3 THEN 'big' ELSE 'small' END = 'big'", false),
    // An AND in a value position: the twin declines it (None), so this guard
    // runs on the async evaluator after the twin's attempt.
    ("(NEW.n > 3 AND NEW.r > 1.0) = 1", true),
    // Guards that keep the async evaluator: BETWEEN, an IN list, LIKE, a
    // function, an uncorrelated scalar subquery and EXISTS that read rows
    // this statement's firings wrote, and EXISTS on NEW (a parameter).
    ("NEW.n BETWEEN 3 AND 9", true),
    ("NEW.n IN (1, 2, 3)", true),
    ("NEW.a LIKE 'x%'", true),
    ("abs(NEW.n) > 3", true),
    ("(SELECT count(*) FROM lg WHERE tag = TAG) % 2 = 0", false),
    ("NOT EXISTS (SELECT 1 FROM lg WHERE tag = TAG AND id > 8)", false),
    ("EXISTS (SELECT 1 FROM u WHERE u.k = NEW.a)", false),
];

/// UPDATE guards over OLD and NEW; tags start at 100.
const WHEN_UPDATE_GUARDS: &[&str] = &[
    "OLD.n <> NEW.n AND NEW.b = 'Y'",
    "OLD.b IS NOT NEW.b",
    "NEW.n % 3 = OLD.n % 3",
    "OLD.a = NEW.b",
];

/// Rows (a, b, n, r) that make the guards TRUE, FALSE and NULL.
const WHEN_ROWS: &[&str] = &[
    "('x', 'Y', 1, 1.5)",
    "('y', 'y', 2, 2.0)",
    "('Y', 'n', 3, NULL)",
    "('1', 'Y', 4, 0.5)",
    "('7', 'y', 5, 2.0)",
    "(NULL, NULL, NULL, NULL)",
    "('x', 'M', NULL, 3.0)",
    "('5', 'a', 11, NULL)",
    "('Y', 'Y', -3, 1.0)",
    "('x', 'z', 12, 2.5)",
    "('7', NULL, -7, NULL)",
    "('x', 'Y', '5', '2')",
    "('y', 'Y', 6, 1.0)",
];

const WHEN_SCHEMA: &[&str] = &[
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b TEXT COLLATE NOCASE, n INTEGER, r REAL)",
    "CREATE TABLE lg(tag, id)",
    "CREATE TABLE u(k TEXT PRIMARY KEY)",
    "INSERT INTO u VALUES ('x'), ('Y')",
    "CREATE TRIGGER gr BEFORE INSERT ON t WHEN NEW.n = 666 BEGIN \
       SELECT RAISE(ABORT, 'six six six'); END",
];

fn when_guard_triggers() -> Vec<String> {
    let mut sql = Vec::new();
    for (tag, (guard, _)) in WHEN_GUARDS.iter().enumerate() {
        let guard = guard.replace("TAG", &tag.to_string());
        sql.push(format!(
            "CREATE TRIGGER g{tag} AFTER INSERT ON t WHEN {guard} BEGIN \
               INSERT INTO lg VALUES ({tag}, NEW.id); END"
        ));
    }
    for (i, guard) in WHEN_UPDATE_GUARDS.iter().enumerate() {
        let tag = 100 + i;
        sql.push(format!(
            "CREATE TRIGGER gu{tag} AFTER UPDATE ON t WHEN {guard} BEGIN \
               INSERT INTO lg VALUES ({tag}, NEW.id); END"
        ));
    }
    sql
}

/// The steps: each row in its own autocommit INSERT, all rows through the
/// bead's CTE-fed INSERT ... SELECT, each row again inside one transaction, a
/// RAISE that fails its statement on both engines, then UPDATEs.
fn when_guard_steps() -> Vec<String> {
    let mut steps: Vec<String> = WHEN_ROWS
        .iter()
        .map(|row| format!("INSERT INTO t(a, b, n, r) VALUES {row}"))
        .collect();
    steps.push(format!(
        "WITH v(a, b, n, r) AS (VALUES {}) INSERT INTO t(a, b, n, r) SELECT * FROM v",
        WHEN_ROWS.join(", ")
    ));
    steps.push("BEGIN".to_owned());
    steps.extend(
        WHEN_ROWS
            .iter()
            .map(|row| format!("INSERT INTO t(a, b, n, r) VALUES {row}")),
    );
    steps.push("COMMIT".to_owned());
    steps.push("!INSERT INTO t(a, b, n, r) VALUES ('x', 'Y', 666, 1.0)".to_owned());
    steps.push("UPDATE t SET n = n + 1 WHERE id % 2 = 0".to_owned());
    // Only the case of b changes: NOCASE OLD.b IS NOT NEW.b stays FALSE.
    steps.push("UPDATE t SET b = upper(b) WHERE id % 3 = 0".to_owned());
    steps.push("UPDATE t SET b = b || '!' WHERE id % 5 = 0".to_owned());
    steps
}

const WHEN_VERIFY: &[&str] = &[
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "SELECT count(*), sum(n), sum(id) FROM t",
];

#[test]
fn trigger_when_guards_fire_on_stocks_rows_on_both_evaluators() {
    let _serial = serial();
    let triggers = when_guard_triggers();
    let steps = when_guard_steps();
    // Not vacuous, on stock: in the first pass (one autocommit INSERT a row)
    // every INSERT guard fires on some rows and not on others, and each guard
    // marked `null` is NULL on some row, its truth taken as
    // CASE WHEN g THEN 1 WHEN NOT g THEN 0 END over the same rows.
    let probe = rusqlite::Connection::open_in_memory().unwrap();
    for sql in WHEN_SCHEMA.iter().copied().chain(triggers.iter().map(String::as_str)) {
        probe.execute_batch(sql).unwrap();
    }
    for step in &steps[..WHEN_ROWS.len()] {
        probe.execute_batch(step).unwrap();
    }
    for (tag, (guard, null)) in WHEN_GUARDS.iter().enumerate() {
        let fired = stock_rows(&probe, &format!("SELECT count(*) FROM lg WHERE tag = {tag}"));
        let fired: usize = fired[0][0].parse().unwrap();
        assert!(
            fired > 0 && fired < WHEN_ROWS.len(),
            "guard {tag} `{guard}` fired on {fired} of {} rows",
            WHEN_ROWS.len()
        );
        if *null {
            let guard = guard.replace("NEW.", "t.");
            let nulls = stock_rows(
                &probe,
                &format!(
                    "SELECT count(*) FROM t WHERE \
                     (CASE WHEN {guard} THEN 1 WHEN NOT ({guard}) THEN 0 END) IS NULL"
                ),
            );
            assert_ne!(nulls[0][0], "0", "guard {tag} `{guard}` is never NULL");
        }
    }
    asupersync::test_utils::run_test(|| async move {
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for sql in WHEN_SCHEMA.iter().copied().chain(triggers.iter().map(String::as_str)) {
                stock.execute_batch(sql).unwrap();
                conn.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("file_backed={file_backed}: {sql}: {e}"));
            }
            for step in &steps {
                if let Some(failing) = step.strip_prefix('!') {
                    let stock_error = stock.execute_batch(failing).unwrap_err().to_string();
                    let error = conn.execute(failing).await.unwrap_err().to_string();
                    assert!(
                        stock_error.contains("six six six") && error.contains("six six six"),
                        "file_backed={file_backed}: `{failing}`: stock `{stock_error}`, \
                         fsqlite `{error}`"
                    );
                } else {
                    stock.execute_batch(step).unwrap();
                    conn.execute(step)
                        .await
                        .unwrap_or_else(|e| panic!("file_backed={file_backed}: {step}: {e}"));
                }
                for sql in WHEN_VERIFY {
                    assert_eq!(
                        fsqlite_rows(&conn, sql).await,
                        stock_rows(&stock, sql),
                        "file_backed={file_backed}: after `{step}`: {sql}"
                    );
                }
            }
            // Not vacuous: every UPDATE guard fired somewhere and not everywhere.
            let fired = stock_rows(
                &stock,
                "SELECT tag, count(*) FROM lg WHERE tag >= 100 GROUP BY tag ORDER BY tag",
            );
            assert_eq!(fired.len(), WHEN_UPDATE_GUARDS.len(), "{fired:?}");
        }
    });
}

/// Lever W2's script. The guards log `(tag, rowid)` into `lg`; unguarded
/// triggers log every firing their table could see: tag 0 for an INSERT into
/// `s`, 100 for an UPDATE of `s`, 200 and 300 for `r`, 400 for `c`.
/// - One template is refilled with every storage class in turn: `s.v` has no
///   type, and its rows hold integers, reals, text, blobs and NULLs.
/// - OLD and NEW of one column (tags 5 and 6), one column named twice in
///   different case (5), the rowid through its aliases on a table with an
///   INTEGER PRIMARY KEY (4) and on one without, through a plain UPDATE and
///   an UPSERT's DO UPDATE (7 and 8).
/// - At the end, a TEMP trigger with the main trigger `t1`'s name on the same
///   table and another guard (21 and 11): two triggers of one name, one frame
///   shape and one schema generation, which only their identity tells apart.
/// - Guards the twin declines on some rows (9, 10), and a DQS guard (17).
/// - Between firings: the main trigger `t1` dropped and created again with
///   another guard (11), a column added (12), a table recreated with a
///   NOCASE column where it had BINARY (13, 14), a TEMP table that pins the
///   main triggers' relations, and a savepoint rolled back across a DROP
///   TRIGGER.
const WHEN_TEMPLATE_SCRIPT: &[&str] = &[
    "CREATE TABLE s(id INTEGER PRIMARY KEY, v)",
    "CREATE TABLE r(k TEXT UNIQUE, c INTEGER)",
    "CREATE TABLE lg(tag, id)",
    "CREATE TRIGGER a0 AFTER INSERT ON s BEGIN INSERT INTO lg VALUES (0, NEW.id); END",
    "CREATE TRIGGER a100 AFTER UPDATE ON s BEGIN INSERT INTO lg VALUES (100, NEW.id); END",
    "CREATE TRIGGER a200 AFTER INSERT ON r BEGIN INSERT INTO lg VALUES (200, NEW.rowid); END",
    "CREATE TRIGGER a300 AFTER UPDATE ON r BEGIN INSERT INTO lg VALUES (300, NEW.rowid); END",
    "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v > 2 BEGIN \
       INSERT INTO lg VALUES (1, NEW.id); END",
    "CREATE TRIGGER n1 AFTER INSERT ON s WHEN NOT (NEW.v > 2) OR (NEW.v > 2) IS NULL BEGIN \
       INSERT INTO lg VALUES (1001, NEW.id); END",
    "CREATE TRIGGER t2 AFTER INSERT ON s WHEN NEW.v IS NULL OR NEW.v = x'01' BEGIN \
       INSERT INTO lg VALUES (2, NEW.id); END",
    "CREATE TRIGGER t3 AFTER INSERT ON s WHEN NEW.v || '' = '3' BEGIN \
       INSERT INTO lg VALUES (3, NEW.id); END",
    "CREATE TRIGGER t4 AFTER INSERT ON s WHEN NEW.id % 3 = 1 AND NEW.rowid = NEW.id BEGIN \
       INSERT INTO lg VALUES (4, NEW.id); END",
    "CREATE TRIGGER t5 AFTER UPDATE ON s WHEN OLD.v IS NOT NEW.v AND new.V > 2 AND NEW.v < 9 \
       BEGIN INSERT INTO lg VALUES (5, NEW.id); END",
    "CREATE TRIGGER t6 AFTER UPDATE ON s WHEN OLD.v > NEW.v BEGIN \
       INSERT INTO lg VALUES (6, NEW.id); END",
    "CREATE TRIGGER t7 AFTER UPDATE ON r WHEN NEW.rowid % 2 = 0 AND OLD.oid = NEW._rowid_ \
       BEGIN INSERT INTO lg VALUES (7, NEW.rowid); END",
    "CREATE TRIGGER t8 AFTER INSERT ON r WHEN NEW.rowid > 2 BEGIN \
       INSERT INTO lg VALUES (8, NEW.rowid); END",
    "CREATE TRIGGER t9 AFTER INSERT ON s WHEN (NEW.v > 3 AND NEW.v < 6) = 1 BEGIN \
       INSERT INTO lg VALUES (9, NEW.id); END",
    "CREATE TRIGGER t10 AFTER INSERT ON s WHEN \
       CASE WHEN NEW.v > 4 THEN (NEW.v > 5 OR NEW.v IS NULL) = 1 ELSE 0 END BEGIN \
       INSERT INTO lg VALUES (10, NEW.id); END",
    "INSERT INTO s(v) VALUES (1), (3), ('a'), (2.5), (x'01'), (NULL), (5), ('2'), (x'00'), \
       (-7), (3.0), (4), (NULL), ('3')",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "INSERT INTO s(v) VALUES (6)",
    "INSERT INTO s(v) VALUES ('x')",
    "UPDATE s SET v = v + 1 WHERE id % 2 = 0",
    "UPDATE s SET v = v - 4 WHERE id % 3 = 0",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "INSERT INTO r VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)",
    "UPDATE r SET c = c + 1",
    "INSERT INTO r VALUES ('b', 10), ('e', 5) ON CONFLICT(k) DO UPDATE SET c = excluded.c",
    "INSERT INTO r VALUES ('d', 7) ON CONFLICT(k) DO UPDATE SET c = c + excluded.c",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "DROP TRIGGER main.t1",
    "CREATE TRIGGER t1 AFTER INSERT ON s WHEN NEW.v < 2 BEGIN \
       INSERT INTO lg VALUES (11, NEW.id); END",
    "INSERT INTO s(v) VALUES (1), (3), ('a'), (NULL), (0)",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "ALTER TABLE s ADD COLUMN w TEXT COLLATE NOCASE",
    "CREATE TRIGGER t12 AFTER INSERT ON s WHEN NEW.w = 'Y' AND NEW.v > 0 BEGIN \
       INSERT INTO lg VALUES (12, NEW.id); END",
    "CREATE TRIGGER t17 AFTER INSERT ON s WHEN NEW.w = \"Y\" BEGIN \
       INSERT INTO lg VALUES (17, NEW.id); END",
    "INSERT INTO s(v, w) VALUES (1, 'y'), (2, 'Y'), (3, 'n'), (4, NULL), (NULL, 'Y')",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "CREATE TABLE c(id INTEGER PRIMARY KEY, b TEXT)",
    "CREATE TRIGGER a400 AFTER INSERT ON c BEGIN INSERT INTO lg VALUES (400, NEW.id); END",
    "CREATE TRIGGER c1 AFTER INSERT ON c WHEN NEW.b = 'Y' BEGIN \
       INSERT INTO lg VALUES (13, NEW.id); END",
    "INSERT INTO c(b) VALUES ('y'), ('Y'), ('n')",
    "DROP TABLE c",
    "CREATE TABLE c(id INTEGER PRIMARY KEY, b TEXT COLLATE NOCASE)",
    "CREATE TRIGGER a400 AFTER INSERT ON c BEGIN INSERT INTO lg VALUES (400, NEW.id); END",
    "CREATE TRIGGER c1 AFTER INSERT ON c WHEN NEW.b = 'Y' BEGIN \
       INSERT INTO lg VALUES (14, NEW.id); END",
    "INSERT INTO c(b) VALUES ('y'), ('Y'), ('n')",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "CREATE TEMP TABLE lg(tag, id)",
    "INSERT INTO s(v) VALUES (5), (1), (NULL)",
    "SELECT tag, id FROM main.lg ORDER BY tag, id",
    "SELECT tag, id FROM temp.lg ORDER BY tag, id",
    "DROP TABLE temp.lg",
    "SAVEPOINT sp",
    "DROP TRIGGER t2",
    "INSERT INTO s(v) VALUES (NULL)",
    "ROLLBACK TO sp",
    "RELEASE sp",
    "INSERT INTO s(v) VALUES (NULL), (x'01'), (4)",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    // Last, with no DDL after it: a TEMP trigger named like the main `t1`, on
    // the same table, with another guard. (When this was written, fsqlite's
    // trigger name index keyed on the name alone, and its debug-build schema
    // check tripped on the next DDL while both existed: bd-gqg6d, fixed by
    // da840826c.)
    "CREATE TEMP TRIGGER t1 AFTER INSERT ON main.s WHEN NEW.v > 4 BEGIN \
       INSERT INTO lg VALUES (21, NEW.id); END",
    "INSERT INTO s(v) VALUES (1), (5), ('a'), (NULL), (7), (3)",
    "SELECT tag, id FROM lg ORDER BY tag, id",
    "SELECT count(*), sum(id), sum(length(v)) FROM s",
];

/// Each guard's tag, and the tag of the unguarded trigger that logs every
/// firing it could see.
const WHEN_TEMPLATE_TAGS: &[(u32, u32)] = &[
    (1, 0),
    (1001, 0),
    (2, 0),
    (3, 0),
    (4, 0),
    (5, 100),
    (6, 100),
    (7, 300),
    (8, 200),
    (9, 0),
    (10, 0),
    (11, 0),
    (12, 0),
    (13, 400),
    (14, 400),
    (17, 0),
    (21, 0),
];

#[test]
fn trigger_when_templates_take_each_rows_values_across_shapes_and_schema_changes() {
    let _serial = serial();
    // Not vacuous, on stock: every guard fires on some rows and not on every
    // row its table saw.
    let probe = rusqlite::Connection::open_in_memory().unwrap();
    for sql in WHEN_TEMPLATE_SCRIPT {
        if !sql.starts_with("SELECT") {
            probe.execute_batch(sql).unwrap();
        }
    }
    for (tag, seen_tag) in WHEN_TEMPLATE_TAGS {
        let count = |tag: u32| -> usize {
            stock_rows(&probe, &format!("SELECT count(*) FROM lg WHERE tag = {tag}"))[0][0]
                .parse()
                .unwrap()
        };
        let (fired, seen) = (count(*tag), count(*seen_tag));
        assert!(
            fired > 0 && fired < seen,
            "guard {tag} fired on {fired} of the {seen} firings its table saw"
        );
    }
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(WHEN_TEMPLATE_SCRIPT, "when templates").await;
    });
}

/// Lever W3: trigger body UPDATE / DELETE statements whose WHERE has AND
/// conjuncts over OLD / NEW alone. Each such conjunct is TRUE on some firings,
/// FALSE on others, and NULL on rows whose value is NULL. `changes()` is read
/// by the statement after each one (the first body statement of `g1` changes
/// a row first, so a stale count would show). A row-level trigger on the
/// bodies' target logs every row they change. `g3`'s OLD / NEW term is an OR
/// operand, not a conjunct; `g5`'s conjunct is one the synchronous twin
/// declines at run time; `g6`'s WHERE has no column term at all. `g9` fails a
/// UNIQUE constraint when its conjunct is TRUE, and `g10` names a column that
/// does not exist, which refuses the firing statement however its conjunct
/// comes out; so do `r1`-`r9`, body statements stock refuses when it compiles
/// the trigger, whose conjunct is FALSE on every firing row. `g12` updates and
/// deletes through a view's INSTEAD OF triggers. `e1`-`e4` hold stock's
/// order: a constant term that raises an error raises it only when it comes
/// before the FALSE conjunct.
const BODY_GUARD_SCRIPT: &[&str] = &[
    "CREATE TABLE src(i INTEGER PRIMARY KEY, w INTEGER, x TEXT COLLATE NOCASE)",
    "WITH RECURSIVE q(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM q WHERE i < 80) \
       INSERT INTO src SELECT i, 0, 'x' || i FROM q",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n, r REAL, s TEXT COLLATE NOCASE)",
    "CREATE TABLE lg(tag, a, b, c)",
    "CREATE TABLE uq(k INTEGER PRIMARY KEY, v UNIQUE)",
    "INSERT INTO uq VALUES (1, 'a'), (2, 'b')",
    "CREATE TRIGGER s_up AFTER UPDATE ON src BEGIN \
       INSERT INTO lg VALUES (90, NEW.i, OLD.w, NEW.w); END",
    "CREATE TRIGGER s_del AFTER DELETE ON src BEGIN \
       INSERT INTO lg VALUES (91, OLD.i, OLD.w, NULL); END",
    "CREATE TRIGGER g1 AFTER INSERT ON t BEGIN \
       INSERT INTO lg VALUES (0, NEW.id, NULL, NULL); \
       UPDATE src SET w = w + 1 WHERE i = NEW.id AND NEW.n % 3 = 0; \
       INSERT INTO lg VALUES (1, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g2 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 10 WHERE NEW.n > 5 AND i = NEW.id + 1; \
       INSERT INTO lg VALUES (2, NEW.id, changes(), NULL); END",
    "CREATE TABLE o(i INTEGER PRIMARY KEY, w INTEGER)",
    "INSERT INTO o VALUES (1, 0), (2, 0), (3, 0), (4, 0), (5, 0)",
    "CREATE TRIGGER g3 AFTER INSERT ON t BEGIN \
       UPDATE o SET w = w + 1 WHERE i = NEW.id % 5 + 1 OR NEW.n % 4 = 0; \
       INSERT INTO lg VALUES (3, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g4 AFTER INSERT ON t BEGIN \
       DELETE FROM src WHERE i = NEW.id + 40 AND NEW.s = 'DEL'; \
       INSERT INTO lg VALUES (4, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g5 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1000 WHERE i = NEW.id AND (NEW.n > 3 AND NEW.r > 1.0) = 1; \
       INSERT INTO lg VALUES (5, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g6 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1 WHERE NEW.n = 7 AND NEW.r < 2.0; \
       INSERT INTO lg VALUES (6, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g7 AFTER UPDATE ON t BEGIN \
       UPDATE src SET x = NEW.s WHERE i = OLD.id AND OLD.n IS NOT NEW.n AND NEW.s > 'b'; \
       INSERT INTO lg VALUES (7, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g8 BEFORE INSERT ON t BEGIN \
       UPDATE src SET w = -w WHERE i = 50 AND NEW.r >= 2.5 AND NEW.rowid % 2 = 0; \
       INSERT INTO lg VALUES (8, NEW.id, changes(), NULL); END",
    "CREATE TRIGGER g9 AFTER INSERT ON t BEGIN \
       UPDATE uq SET v = 'a' WHERE k = 2 AND NEW.n = 99; \
       INSERT INTO lg VALUES (9, NEW.id, changes(), NULL); END",
    "INSERT INTO t VALUES (1, 3, 1.5, 'del'), (2, 4, 2.5, 'a'), (3, NULL, 0.5, 'DEL'), \
       (4, 6, 3.0, 'c'), (5, '6', 2.0, 'x'), (6, 7, 1.0, 'Del'), (7, 8, 1.5, NULL), \
       (8, 9.0, 4.5, 'b'), (9, 12, NULL, 'del'), (10, 7, 1.5, 'z'), (11, 'a', 2.5, 'DEL'), \
       (12, 5, 0.0, 'q')",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "WITH RECURSIVE q(i) AS (SELECT 13 UNION ALL SELECT i + 1 FROM q WHERE i < 42) \
       INSERT INTO t SELECT i, CASE WHEN i % 11 = 0 THEN NULL ELSE i % 13 END, i * 0.25, \
       CASE i % 3 WHEN 0 THEN 'del' WHEN 1 THEN 'B' ELSE 'c' END FROM q",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "UPDATE t SET n = n + 1 WHERE id % 2 = 0",
    "UPDATE t SET s = 'zz' WHERE id % 5 = 0",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "SELECT i, w, x FROM src ORDER BY i",
    "SAVEPOINT sp",
    "INSERT INTO t VALUES (43, 9, 3.5, 'del'), (44, 10, 0.5, 'DEL')",
    "ROLLBACK TO sp",
    "RELEASE sp",
    "ALTER TABLE src ADD COLUMN y",
    "INSERT INTO t VALUES (45, 9, 3.5, 'del'), (46, 10, 0.5, 'DEL'), (47, 7, 1.0, 'x')",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "SELECT i, w, x, y FROM src ORDER BY i",
    "CREATE TRIGGER g10 AFTER INSERT ON t BEGIN \
       UPDATE src SET nosuch = 1 WHERE NEW.n = -12345; END",
    "!INSERT INTO t VALUES (48, 1, 1.0, 'a')",
    "DROP TRIGGER g10",
    "!INSERT INTO t VALUES (49, 99, 1.0, 'a')",
    "INSERT INTO t VALUES (50, 98, 1.0, 'a')",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    // Body statements stock refuses when it compiles the trigger, each with a
    // conjunct over NEW that is FALSE on the firing row (r1-r9). The firing
    // statement must be refused however the conjunct comes out.
    "CREATE TABLE gc(a, b AS (a + 1))",
    "INSERT INTO gc(a) VALUES (1)",
    "CREATE VIEW gv AS SELECT a FROM gc",
    "CREATE TRIGGER r1 AFTER INSERT ON t BEGIN UPDATE gc SET b = 1 WHERE NEW.n = -1; END",
    "!INSERT INTO t VALUES (60, 5, 1.0, 'a')",
    "DROP TRIGGER r1",
    "CREATE TRIGGER r2 AFTER INSERT ON t BEGIN UPDATE gv SET a = 1 WHERE NEW.n = -1; END",
    "!INSERT INTO t VALUES (61, 5, 1.0, 'a')",
    "DROP TRIGGER r2",
    "CREATE TRIGGER r3 AFTER INSERT ON t BEGIN DELETE FROM gv WHERE NEW.n = -1; END",
    "!INSERT INTO t VALUES (62, 5, 1.0, 'a')",
    "DROP TRIGGER r3",
    "CREATE TRIGGER r4 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = nosuchfn(1) WHERE NEW.n = -1; END",
    "!INSERT INTO t VALUES (63, 5, 1.0, 'a')",
    "DROP TRIGGER r4",
    "CREATE TRIGGER r5 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = (SELECT 1, 2) WHERE NEW.n = -1; END",
    "!INSERT INTO t VALUES (64, 5, 1.0, 'a')",
    "DROP TRIGGER r5",
    // (Stock refuses this one already at CREATE TRIGGER.)
    "!CREATE TRIGGER r6 AFTER INSERT ON t BEGIN \
       UPDATE src SET (w, x) = (1, 2, 3) WHERE NEW.n = -1; END",
    "CREATE TRIGGER r7 AFTER INSERT ON t BEGIN \
       DELETE FROM src WHERE NEW.n = -1 AND (i, w) = (1, 2, 3); END",
    "!INSERT INTO t VALUES (66, 5, 1.0, 'a')",
    "DROP TRIGGER r7",
    "CREATE TRIGGER r8 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = 1 WHERE NEW.n = -1 AND w = 'a' COLLATE nosuch; END",
    "!INSERT INTO t VALUES (67, 5, 1.0, 'a')",
    "DROP TRIGGER r8",
    "CREATE TRIGGER r9 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = 1 WHERE NEW.s = 'a' COLLATE nosuch AND NEW.n = -1; END",
    "!INSERT INTO t VALUES (68, 5, 1.0, 'a')",
    "DROP TRIGGER r9",
    // A view target reached through INSTEAD OF triggers, with conjuncts over
    // NEW that are TRUE on some firings and FALSE on others.
    "CREATE VIEW vs AS SELECT i, w FROM src",
    "CREATE TRIGGER vs_up INSTEAD OF UPDATE ON vs BEGIN \
       INSERT INTO lg VALUES (92, OLD.i, OLD.w, NEW.w); END",
    "CREATE TRIGGER vs_del INSTEAD OF DELETE ON vs BEGIN \
       INSERT INTO lg VALUES (93, OLD.i, OLD.w, NULL); END",
    "CREATE TRIGGER g12 AFTER INSERT ON t BEGIN \
       UPDATE vs SET w = w + 1 WHERE i = NEW.id - 50 AND NEW.n % 2 = 0; \
       DELETE FROM vs WHERE NEW.n % 3 = 0 AND i = NEW.id - 49; END",
    "INSERT INTO t VALUES (69, 2, 1.0, 'a'), (70, 3, 1.0, 'a'), (71, 6, 1.0, 'a'), \
       (72, NULL, 1.0, 'a'), (73, 9, 1.0, 'a')",
    "DROP TRIGGER g12",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "SELECT count(*) FROM t",
    // Stock codes constant WHERE terms ahead of its loop in WHERE order: a
    // FALSE conjunct over NEW before a term that raises leaves first (e1); a
    // raising constant term before it raises first, also behind a column term
    // (e2, e3). In e4 the raising term reads NEW and raises on one firing
    // only, after earlier firings ran the statement cleanly: it must still
    // raise ahead of the FALSE conjunct that follows it.
    "CREATE TRIGGER e1 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1 WHERE NEW.n = -1 AND abs(-9223372036854775807 - 1) > 0; \
       INSERT INTO lg VALUES (11, NEW.id, changes(), NULL); END",
    "INSERT INTO t VALUES (51, 5, 1.0, 'a')",
    "DROP TRIGGER e1",
    "CREATE TRIGGER e2 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1 WHERE abs(-9223372036854775807 - 1) > 0 AND NEW.n = -1; END",
    "!INSERT INTO t VALUES (52, 5, 1.0, 'a')",
    "DROP TRIGGER e2",
    "CREATE TRIGGER e3 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1 WHERE i = 1 AND abs(-9223372036854775807 - 1) > 0 \
       AND NEW.n = -1; END",
    "!INSERT INTO t VALUES (53, 5, 1.0, 'a')",
    "DROP TRIGGER e3",
    "CREATE TRIGGER e4 AFTER INSERT ON t BEGIN \
       UPDATE src SET w = w + 1 WHERE abs(NEW.n - 9223372036854775807 - 2) > 0 \
       AND NEW.n = -1; \
       INSERT INTO lg VALUES (14, NEW.id, changes(), NULL); END",
    "INSERT INTO t VALUES (54, 5, 1.0, 'a'), (55, 6, 1.0, 'a')",
    "!INSERT INTO t VALUES (56, 1, 1.0, 'a')",
    "INSERT INTO t VALUES (57, 7, 1.0, 'a')",
    "DROP TRIGGER e4",
    "SELECT tag, a, b, c FROM lg ORDER BY tag, a, b, c",
    "SELECT count(*), sum(w), group_concat(x) FROM src",
    "SELECT i, w FROM o ORDER BY i",
    "SELECT count(*) FROM t",
];

#[test]
fn trigger_body_where_terms_over_old_and_new_alone_match_stock() {
    let _serial = serial();
    // Not vacuous, on stock: each guarded statement changed rows on some
    // firings and none on others, and some firing rows hold a NULL `n`.
    let probe = rusqlite::Connection::open_in_memory().unwrap();
    for sql in BODY_GUARD_SCRIPT {
        if let Some(failing) = sql.strip_prefix('!') {
            assert!(probe.execute_batch(failing).is_err(), "stock must refuse `{failing}`");
        } else if !sql.starts_with("SELECT") {
            probe.execute_batch(sql).unwrap();
        }
    }
    for tag in [1, 2, 4, 5, 6, 7, 8] {
        let counts = stock_rows(
            &probe,
            &format!("SELECT sum(b = 0), sum(b > 0) FROM lg WHERE tag = {tag}"),
        );
        let none: u64 = counts[0][0].parse().unwrap();
        let some: u64 = counts[0][1].parse().unwrap();
        assert!(
            none > 0 && some > 0,
            "body statement {tag} changed no row on {none} firings and rows on {some}"
        );
    }
    for tag in [92, 93] {
        let rows = stock_rows(&probe, &format!("SELECT count(*) FROM lg WHERE tag = {tag}"));
        let logged: u64 = rows[0][0].parse().unwrap();
        assert!(
            logged > 0 && logged < 5,
            "view statement {tag} reached its INSTEAD OF trigger on {logged} of 5 firings"
        );
    }
    assert_ne!(
        stock_rows(&probe, "SELECT count(*) FROM t WHERE n IS NULL")[0][0],
        "0",
        "no firing row with a NULL n"
    );
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(BODY_GUARD_SCRIPT, "body where guards").await;
    });
}

/// A bound parameter of a [`NEW_ROW_STEPS`] statement.
#[derive(Debug, Clone, Copy)]
enum Np {
    Null,
    Int(i64),
    Real(f64),
    Text(&'static str),
    Blob(&'static [u8]),
}

impl Np {
    fn fsqlite(self) -> SqliteValue {
        match self {
            Self::Null => SqliteValue::Null,
            Self::Int(v) => SqliteValue::Integer(v),
            Self::Real(v) => SqliteValue::Float(v),
            Self::Text(v) => SqliteValue::Text(v.into()),
            Self::Blob(v) => SqliteValue::Blob(v.into()),
        }
    }

    fn stock(self) -> rusqlite::types::Value {
        match self {
            Self::Null => rusqlite::types::Value::Null,
            Self::Int(v) => rusqlite::types::Value::Integer(v),
            Self::Real(v) => rusqlite::types::Value::Real(v),
            Self::Text(v) => rusqlite::types::Value::Text(v.to_owned()),
            Self::Blob(v) => rusqlite::types::Value::Blob(v.to_vec()),
        }
    }
}

/// Logs every NEW column of `t` (and NEW.rowid) as `typeof:quote`.
const NEW_ROW_LOG_T: &str = "typeof(NEW.rowid) || ':' || quote(NEW.rowid), \
    typeof(NEW.id) || ':' || quote(NEW.id), typeof(NEW.a) || ':' || quote(NEW.a), \
    typeof(NEW.b) || ':' || quote(NEW.b), typeof(NEW.n) || ':' || quote(NEW.n), \
    typeof(NEW.r) || ':' || quote(NEW.r)";

const NEW_ROW_LOG_W: &str = "typeof(NEW.rowid) || ':' || quote(NEW.rowid), \
    typeof(NEW.x) || ':' || quote(NEW.x), typeof(NEW.y) || ':' || quote(NEW.y)";

const NEW_ROW_CHECK: &str = "SELECT ord, tag, rid, c1, c2, c3, c4, c5 FROM lg ORDER BY ord";

/// Lever N1 takes the NEW row of an INSERT ... VALUES row of in-range `?NNN`
/// terms (the template every replayed INSERT ... SELECT row runs) straight
/// from its parameters. BEFORE and AFTER triggers log every NEW column, with
/// its storage class, from replayed SELECTs (every class, affinity both ways,
/// a permuted and a partial column list over DEFAULTs, a NULL and an explicit
/// INTEGER PRIMARY KEY, a rowid table written through `rowid`), from a
/// replayed multi-row VALUES, and from prepared single-row INSERTs whose
/// parameters come in order, permuted, repeated, inside an expression and
/// beside a literal; a foreign-key child INSERT with
/// permuted parameters is checked against its parent (no triggers). A step
/// marked `!` must fail on both engines.
const NEW_ROW_STEPS: &[(&str, &[Np])] = &[
    (
        "CREATE TABLE src(k INTEGER PRIMARY KEY, v1, v2, v3, v4)",
        &[],
    ),
    (
        "INSERT INTO src VALUES (1, NULL, 7, 2.5, 'txt'), (2, x'beef', '12', '12', -3.0), \
         (3, 'abc', 0.5, NULL, x'00'), (4, 9223372036854775807, -1, 7.0, 4)",
        &[],
    ),
    (
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b BLOB DEFAULT x'0a', n INTEGER, \
         r REAL DEFAULT 2.5)",
        &[],
    ),
    ("CREATE TABLE w(x, y)", &[]),
    (
        "CREATE TABLE lg(ord INTEGER PRIMARY KEY, tag TEXT, rid, c1, c2, c3, c4, c5)",
        &[],
    ),
    ("SELECT 'triggers'", &[]),
    ("INSERT INTO t SELECT k, v1, v2, v3, v4 FROM src", &[]),
    (NEW_ROW_CHECK, &[]),
    ("DELETE FROM lg", &[]),
    (
        "INSERT INTO t(n, a, id) SELECT v3, v2, k + 10 FROM src",
        &[],
    ),
    (NEW_ROW_CHECK, &[]),
    ("DELETE FROM lg", &[]),
    ("INSERT INTO t(id, a) SELECT NULL, v4 FROM src", &[]),
    (NEW_ROW_CHECK, &[]),
    ("DELETE FROM lg", &[]),
    (
        "INSERT INTO w(rowid, y, x) SELECT k + 100, v1, v2 FROM src",
        &[],
    ),
    ("INSERT INTO w(y) SELECT v3 FROM src", &[]),
    (NEW_ROW_CHECK, &[]),
    ("DELETE FROM lg", &[]),
    (
        "INSERT INTO t(a, id, n) VALUES ('m1', 50, 1), ('m2', 51, '2'), ('m3', NULL, x'01')",
        &[],
    ),
    (NEW_ROW_CHECK, &[]),
    ("DELETE FROM lg", &[]),
    (
        "INSERT INTO t VALUES (?1, ?2, ?3, ?4, ?5)",
        &[
            Np::Int(60),
            Np::Text("p"),
            Np::Blob(&[1]),
            Np::Text("33"),
            Np::Int(4),
        ],
    ),
    (
        "INSERT INTO t(id, a, n) VALUES (?3, ?1, ?2)",
        &[Np::Text("q"), Np::Real(7.0), Np::Int(61)],
    ),
    (
        "INSERT INTO t(a, n, r, id) VALUES (?2, ?2, ?1, ?3)",
        &[Np::Real(1.5), Np::Text("8"), Np::Int(62)],
    ),
    // An anonymous `?` after `?2` is left out here: its NEW value is stock's
    // (?3; the lib test trigger_new_row_snapshot_tests pins the snapshot's
    // numbering), but main stores parameter 1 in the row, a separate defect
    // (trig lane r14 finding, coord/FINDING_insert_values_anonymous_after_
    // numbered_placeholder_from_trig_r14.md).
    (
        "INSERT INTO t(id, a) VALUES (?1, ?1 || 'z')",
        &[Np::Int(64)],
    ),
    ("INSERT INTO t(id, a) VALUES (?1, NULL)", &[Np::Int(65)]),
    (
        "INSERT INTO t(id, a) VALUES (?2, ?2)",
        &[Np::Null, Np::Int(66)],
    ),
    (
        "INSERT INTO w(rowid, x) VALUES (?2, ?1)",
        &[Np::Text("wx"), Np::Int(200)],
    ),
    (
        "!INSERT INTO t(id, a) VALUES (?2, ?1)",
        &[Np::Text("dup"), Np::Int(60)],
    ),
    (NEW_ROW_CHECK, &[]),
    (
        "SELECT id, typeof(a), quote(a), quote(b), quote(n), quote(r) FROM t ORDER BY id",
        &[],
    ),
    (
        "SELECT rowid, quote(x), quote(y) FROM w ORDER BY rowid",
        &[],
    ),
    ("PRAGMA foreign_keys = ON", &[]),
    ("CREATE TABLE parent(k INTEGER PRIMARY KEY)", &[]),
    ("INSERT INTO parent VALUES (1), (2)", &[]),
    (
        "CREATE TABLE child(c INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(k), q)",
        &[],
    ),
    (
        "INSERT INTO child(q, p) VALUES (?2, ?1)",
        &[Np::Int(1), Np::Int(99)],
    ),
    (
        "!INSERT INTO child(q, p) VALUES (?2, ?1)",
        &[Np::Int(99), Np::Int(1)],
    ),
    ("INSERT INTO child(p, q) VALUES (?1, ?1)", &[Np::Int(2)]),
    ("SELECT c, p, q FROM child ORDER BY c", &[]),
    ("PRAGMA integrity_check", &[]),
];

/// The triggers [`NEW_ROW_STEPS`] creates at its `SELECT 'triggers'` step.
fn new_row_triggers() -> Vec<String> {
    vec![
        format!(
            "CREATE TRIGGER tb BEFORE INSERT ON t BEGIN INSERT INTO lg(tag, rid, c1, c2, c3, c4, \
             c5) VALUES ('tb', {NEW_ROW_LOG_T}); END"
        ),
        format!(
            "CREATE TRIGGER ta AFTER INSERT ON t BEGIN INSERT INTO lg(tag, rid, c1, c2, c3, c4, \
             c5) VALUES ('ta', {NEW_ROW_LOG_T}); END"
        ),
        format!(
            "CREATE TRIGGER wb BEFORE INSERT ON w BEGIN INSERT INTO lg(tag, rid, c1, c2) \
             VALUES ('wb', {NEW_ROW_LOG_W}); END"
        ),
        format!(
            "CREATE TRIGGER wa AFTER INSERT ON w BEGIN INSERT INTO lg(tag, rid, c1, c2) \
             VALUES ('wa', {NEW_ROW_LOG_W}); END"
        ),
    ]
}

#[test]
fn trigger_new_rows_from_parameters_match_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            let context = |sql: &str| format!("new rows: file_backed={file_backed}: {sql}");
            for &(sql, params) in NEW_ROW_STEPS {
                if sql == "SELECT 'triggers'" {
                    for trigger in new_row_triggers() {
                        stock.execute_batch(&trigger).unwrap();
                        conn.execute(&trigger)
                            .await
                            .unwrap_or_else(|e| panic!("{}: {e}", context(&trigger)));
                    }
                    continue;
                }
                let stock_params: Vec<_> = params.iter().map(|p| p.stock()).collect();
                let fsqlite_params: Vec<_> = params.iter().map(|p| p.fsqlite()).collect();
                if let Some(failing) = sql.strip_prefix('!') {
                    assert!(
                        stock
                            .execute(failing, rusqlite::params_from_iter(&stock_params))
                            .is_err(),
                        "stock must refuse `{failing}`"
                    );
                    assert!(
                        conn.execute_with_params(failing, &fsqlite_params)
                            .await
                            .is_err(),
                        "{}: fsqlite must refuse it",
                        context(failing)
                    );
                } else if sql.starts_with("SELECT") || sql.starts_with("PRAGMA integrity") {
                    assert_eq!(
                        fsqlite_rows(&conn, sql).await,
                        stock_rows(&stock, sql),
                        "{}",
                        context(sql)
                    );
                } else if params.is_empty() {
                    stock.execute_batch(sql).unwrap();
                    conn.execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("{}: {e}", context(sql)));
                } else {
                    stock
                        .execute(sql, rusqlite::params_from_iter(&stock_params))
                        .unwrap();
                    conn.execute_with_params(sql, &fsqlite_params)
                        .await
                        .unwrap_or_else(|e| panic!("{}: {e}", context(sql)));
                }
            }
        }
    });
}

fn stock_query_params(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[rusqlite::types::Value],
) -> Vec<Vec<String>> {
    let mut statement = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
    let columns = statement.column_count();
    statement
        .query_map(rusqlite::params_from_iter(params), |row| {
            Ok((0..columns)
                .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })
        .and_then(Iterator::collect)
        .unwrap_or_else(|e| panic!("stock query `{sql}`: {e}"))
}

async fn fsqlite_query_params(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
) -> Vec<Vec<String>> {
    conn.query_with_params(sql, params)
        .await
        .unwrap_or_else(|e| panic!("fsqlite query `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect()
}

/// bd-fpr5g lever 2b / bd-1rcrx keeper: `CASE` statements whose parts are plain
/// AND `CASE` statements containing anonymous/named placeholders, `x AND 0`,
/// `IN`, or scalar/IN subqueries in any arm (including trigger bodies) must
/// match live SQLite 3.54.1 across ad-hoc and prepared execution, `:memory:`
/// and file-backed.
#[test]
fn case_statements_bind_every_placeholder_as_stock_does() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();

            let ddl = [
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
                "CREATE TABLE ref(k INTEGER PRIMARY KEY, tag TEXT)",
                "CREATE TABLE lg(id INTEGER PRIMARY KEY AUTOINCREMENT, src TEXT, val TEXT)",
                "INSERT INTO ref VALUES (1, 'one'), (2, 'two'), (3, 'three')",
                "CREATE TRIGGER tr_ins AFTER INSERT ON t BEGIN \
                   INSERT INTO lg(src, val) VALUES (\
                     'ins', \
                     CASE WHEN NEW.a % 2 = 0 THEN 'even-' || NEW.b ELSE 'odd-' || NEW.b END\
                   ); \
                 END",
                "CREATE TRIGGER tr_upd AFTER UPDATE ON t BEGIN \
                   INSERT INTO lg(src, val) VALUES (\
                     'upd', \
                     CASE WHEN NEW.a IN (SELECT k FROM ref) THEN (SELECT tag FROM ref WHERE k = NEW.a) \
                          ELSE CASE NEW.a WHEN 10 THEN 'ten' ELSE 'other' END END\
                   ); \
                 END",
            ];
            for sql in ddl {
                stock.execute_batch(sql).unwrap();
                conn.execute(sql)
                    .await
                    .unwrap_or_else(|e| panic!("file_backed={file_backed} ddl `{sql}`: {e}"));
            }

            let dml_steps: &[(&str, &[Np])] = &[
                // Plain CASE (no placeholders) and numbered placeholders in INSERT.
                (
                    "INSERT INTO t(id, a, b) VALUES (1, CASE WHEN 2 > 1 THEN 1 ELSE 9 END, 'p0')",
                    &[],
                ),
                (
                    "INSERT INTO t(id, a, b) VALUES (?1, CASE WHEN ?2 > 0 THEN ?2 ELSE 0 END, CASE ?3 WHEN 'a' THEN 'alpha' ELSE 'beta' END)",
                    &[Np::Int(2), Np::Int(2), Np::Text("a")],
                ),
                // Anonymous `?` placeholders inside CASE (must NOT skip renumbering!).
                (
                    "INSERT INTO t(id, a, b) VALUES (?, CASE WHEN ? > 1 THEN ? ELSE ? END, ?)",
                    &[
                        Np::Int(3),
                        Np::Int(5),
                        Np::Int(3),
                        Np::Int(99),
                        Np::Text("anon"),
                    ],
                ),
                // Scalar subquery with anonymous `?` inside CASE + trailing `?` (kills naive CASE=>plain mutant!).
                (
                    "INSERT INTO t(id, a, b) VALUES (?, CASE WHEN ? = 1 THEN (SELECT k FROM ref WHERE tag = ?) ELSE ? END, ?)",
                    &[
                        Np::Int(4),
                        Np::Int(1),
                        Np::Text("two"),
                        Np::Int(88),
                        Np::Text("sub_ins"),
                    ],
                ),
                // Plain CASE UPDATE (the lever 2b fast path) with numbered placeholders.
                (
                    "UPDATE t SET a = CASE WHEN a % 2 = 0 THEN a + ?2 ELSE a + ?1 END, b = CASE b WHEN 'alpha' THEN 'ALPHA' ELSE b END WHERE id = ?3",
                    &[Np::Int(1), Np::Int(2), Np::Int(2)],
                ),
                // Anonymous `?` + scalar subquery ONLY inside CASE (every
                // expression outside CASE is plain!): kills `Expr::Case { .. } => true`.
                (
                    "INSERT INTO t(id, a, b) VALUES (5, CASE WHEN ? = 1 THEN (SELECT k FROM ref WHERE tag = ?) ELSE ? END, 'only_case_ins')",
                    &[Np::Int(1), Np::Text("three"), Np::Int(77)],
                ),
                (
                    "UPDATE t SET a = CASE WHEN id = ?1 THEN (SELECT k FROM ref WHERE tag = ?) ELSE ?2 END WHERE id = ?1",
                    &[Np::Int(5), Np::Text("two")],
                ),
                (
                    "UPDATE t SET a = CASE WHEN id = ? THEN ? ELSE a END WHERE id = 5",
                    &[Np::Int(5), Np::Int(10)],
                ),
                (
                    "DELETE FROM t WHERE CASE WHEN id = ? AND a = ? THEN 1 ELSE 0 END = 1",
                    &[Np::Int(5), Np::Int(10)],
                ),
                // Anonymous `?` + scalar subquery inside CASE in UPDATE SET and WHERE.
                (
                    "UPDATE t SET a = CASE WHEN a = ? THEN (SELECT k FROM ref WHERE tag = ?) ELSE ? END, b = ? WHERE id = ?",
                    &[
                        Np::Int(3),
                        Np::Text("one"),
                        Np::Int(10),
                        Np::Text("upd_sub"),
                        Np::Int(3),
                    ],
                ),
                // Named placeholders `:k` / `$v` inside CASE in UPDATE.
                (
                    "UPDATE t SET a = CASE WHEN id = :id THEN $new_a ELSE a END WHERE CASE WHEN id = :id THEN 1 ELSE 0 END = 1",
                    &[Np::Int(4), Np::Int(10)],
                ),
                // Plain CASE in DELETE WHERE with numbered placeholders.
                (
                    "DELETE FROM t WHERE CASE WHEN a = ?1 AND b = ?2 THEN 1 ELSE 0 END = 1",
                    &[Np::Int(999), Np::Text("none")],
                ),
                // Anonymous `?` + subquery inside CASE in DELETE WHERE.
                (
                    "DELETE FROM t WHERE id = CASE WHEN ? = 1 THEN (SELECT min(id) FROM t WHERE a = ?) ELSE ? END",
                    &[Np::Int(1), Np::Int(1), Np::Int(-1)],
                ),
            ];

            let select_steps: &[(&str, &[Np])] = &[
                // Plain CASE SELECT (the lever 2b fast path).
                (
                    "SELECT id, CASE WHEN a % 2 = 0 THEN 'E' ELSE 'O' END, CASE b WHEN 'ALPHA' THEN 1 ELSE 2 END FROM t WHERE CASE WHEN id >= ?1 THEN 1 ELSE 0 END = 1 ORDER BY id",
                    &[Np::Int(1)],
                ),
                // Anonymous `?` + scalar subquery ONLY inside CASE in SELECT
                // (WHERE id = 4 is plain!): kills `Expr::Case { .. } => true`.
                (
                    "SELECT id, CASE WHEN a > ? THEN (SELECT tag FROM ref WHERE k = ?) ELSE ? END FROM t WHERE id = 4",
                    &[Np::Int(2), Np::Int(3), Np::Text("small")],
                ),
                // Anonymous `?` inside CASE in SELECT result and WHERE.
                (
                    "SELECT id, CASE WHEN a > ? THEN ? ELSE ? END FROM t WHERE CASE WHEN id = ? THEN 1 ELSE 0 END = 1",
                    &[
                        Np::Int(2),
                        Np::Text("big"),
                        Np::Text("small"),
                        Np::Int(4),
                    ],
                ),
                // Scalar subquery + IN subquery inside CASE in SELECT (kills naive CASE=>plain mutant!).
                (
                    "SELECT id, CASE WHEN a IN (SELECT k FROM ref) THEN (SELECT tag FROM ref WHERE k = t.a) ELSE ? END FROM t ORDER BY id",
                    &[Np::Text("miss")],
                ),
                (
                    "SELECT id, CASE WHEN a = (SELECT k FROM ref WHERE tag = ?) THEN ? ELSE ? END FROM t ORDER BY id",
                    &[
                        Np::Text("one"),
                        Np::Text("hit1"),
                        Np::Text("other"),
                    ],
                ),
                // `x AND 0` inside CASE (must not skip rewrite).
                (
                    "SELECT id, CASE WHEN a = 1 AND 0 THEN 'never' ELSE b END FROM t ORDER BY id",
                    &[],
                ),
            ];

            // Run three rounds (round 0 ad-hoc, rounds 1-2 prepared/cached).
            for round in 0..3 {
                if round > 0 {
                    for reset in [
                        "DELETE FROM t",
                        "DELETE FROM lg",
                    ] {
                        stock.execute_batch(reset).unwrap();
                        conn.execute(reset).await.unwrap();
                    }
                }
                for &(sql, params) in dml_steps {
                    let s_params: Vec<_> = params.iter().map(|p| p.stock()).collect();
                    let f_params: Vec<_> = params.iter().map(|p| p.fsqlite()).collect();
                    if round == 0 {
                        stock
                            .execute(sql, rusqlite::params_from_iter(&s_params))
                            .unwrap_or_else(|e| panic!("stock dml r{round} `{sql}`: {e}"));
                        conn.execute_with_params(sql, &f_params)
                            .await
                            .unwrap_or_else(|e| panic!("fsqlite dml r{round} `{sql}`: {e}"));
                    } else {
                        let mut s_stmt = stock.prepare(sql).unwrap();
                        s_stmt
                            .execute(rusqlite::params_from_iter(&s_params))
                            .unwrap_or_else(|e| panic!("stock prep dml r{round} `{sql}`: {e}"));
                        let f_stmt = conn.prepare(sql).await.unwrap();
                        f_stmt
                            .execute_with_params(&f_params)
                            .await
                            .unwrap_or_else(|e| panic!("fsqlite prep dml r{round} `{sql}`: {e}"));
                    }
                    assert_eq!(
                        fsqlite_rows(&conn, "SELECT id, a, b FROM t ORDER BY id").await,
                        stock_rows(&stock, "SELECT id, a, b FROM t ORDER BY id"),
                        "table t mismatch file_backed={file_backed} round={round} after `{sql}`"
                    );
                    assert_eq!(
                        fsqlite_rows(&conn, "SELECT src, val FROM lg ORDER BY id").await,
                        stock_rows(&stock, "SELECT src, val FROM lg ORDER BY id"),
                        "table lg mismatch file_backed={file_backed} round={round} after `{sql}`"
                    );
                }

                for &(sql, params) in select_steps {
                    let s_params: Vec<_> = params.iter().map(|p| p.stock()).collect();
                    let f_params: Vec<_> = params.iter().map(|p| p.fsqlite()).collect();
                    let expected = stock_query_params(&stock, sql, &s_params);
                    let actual = if round == 0 {
                        fsqlite_query_params(&conn, sql, &f_params).await
                    } else {
                        let f_stmt = conn.prepare(sql).await.unwrap();
                        f_stmt
                            .query_with_params(&f_params)
                            .await
                            .unwrap_or_else(|e| panic!("fsqlite prep sel r{round} `{sql}`: {e}"))
                            .iter()
                            .map(|row| row.values().iter().map(render_fsqlite).collect())
                            .collect()
                    };
                    assert_eq!(
                        actual, expected,
                        "select mismatch file_backed={file_backed} round={round} on `{sql}`"
                    );
                }
            }
            conn.close().await.unwrap();
        }
    });
}

/// bd-fpr5g lever 6: bare-column and equi-join triggered `INSERT ... SELECT`
/// pre-materialize their source tables before entering `CompiledInsertReplay`,
/// and `WITH ... INSERT INTO t SELECT ...` releases its consumed CTE tables
/// before row replay when neither UPSERT nor RETURNING is present.
const LEVER6_SCRIPT: &[&str] = &[
    "CREATE TABLE src(i INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < 200) \
     INSERT INTO src SELECT i, i, 'g' || (i % 3) FROM s",
    "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "CREATE TABLE lg(k, m)",
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER)",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "CREATE TRIGGER tb BEFORE INSERT ON t WHEN NEW.n % 25 = 0 BEGIN \
       SELECT RAISE(IGNORE); END",
    "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n % 7 <> 3 BEGIN \
       INSERT INTO lg VALUES (NEW.id, NEW.n * 2); \
       UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
     END",
    // Bare-column triggered INSERT ... SELECT (takes lever 6 pre-materialized replay).
    "INSERT INTO t(id, n, tag) SELECT i, n, tag FROM src",
    "SELECT changes(), total_changes()",
    "SELECT count(*), sum(id), sum(n) FROM t",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    "SELECT k, c FROM u ORDER BY k",
    // OR IGNORE and OR REPLACE over bare-column source.
    "INSERT OR IGNORE INTO t(id, n, tag) SELECT i, n, tag FROM src",
    "SELECT changes(), total_changes()",
    "INSERT OR REPLACE INTO t(id, n, tag) SELECT i, n, tag FROM src",
    "SELECT changes(), total_changes()",
    "SELECT count(*), sum(id), sum(n) FROM t",
    "SELECT count(*), sum(k), sum(m) FROM lg",
    // Trigger mutating source table during bare-column INSERT ... SELECT: must
    // match stock useTempTable (source snapshot taken before row 1).
    "CREATE TABLE t2(id INTEGER PRIMARY KEY, n INTEGER, tag TEXT)",
    "CREATE TRIGGER t2i AFTER INSERT ON t2 WHEN NEW.n % 5 = 0 BEGIN \
       UPDATE src SET tag = 'mut' WHERE i = NEW.id + 1; \
       INSERT INTO src VALUES (NEW.id + 10000, 0, 'new'); END",
    "INSERT INTO t2(id, n, tag) SELECT i, n, tag FROM src",
    "SELECT count(*), sum(tag = 'mut'), sum(tag = 'new') FROM t2",
    "SELECT count(*), sum(tag = 'mut'), sum(tag = 'new') FROM src",
    // Bare-column self-insert into triggered table (must not infinite-loop).
    "CREATE TABLE self_t(a INTEGER, b TEXT)",
    "CREATE TABLE self_lg(a, b)",
    "CREATE TRIGGER self_ti AFTER INSERT ON self_t BEGIN \
       INSERT INTO self_lg VALUES (NEW.a, NEW.b); END",
    "INSERT INTO self_t VALUES (1, 'x'), (2, 'y'), (3, 'z')",
    "INSERT INTO self_t SELECT a, b FROM self_t",
    "SELECT count(*), sum(a) FROM self_t",
    "SELECT count(*), sum(a) FROM self_lg",
    // Equi-join bare-column INSERT ... SELECT with trigger mutating source + RAISE(ABORT).
    "CREATE TABLE left_s(k INTEGER PRIMARY KEY, v INTEGER)",
    "CREATE TABLE right_s(k INTEGER PRIMARY KEY, tag TEXT)",
    "INSERT INTO left_s VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
    "INSERT INTO right_s VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')",
    "CREATE TABLE jt(k INTEGER PRIMARY KEY, v INTEGER, tag TEXT)",
    "CREATE TABLE jlg(k, v)",
    "CREATE TRIGGER jti AFTER INSERT ON jt BEGIN \
       INSERT INTO jlg VALUES (NEW.k, NEW.v); \
       UPDATE right_s SET tag = 'changed' WHERE k = NEW.k + 1; END",
    "INSERT INTO jt SELECT l.k, l.v, r.tag FROM left_s l JOIN right_s r ON l.k = r.k",
    "SELECT k, v, tag FROM jt ORDER BY k",
    "SELECT k, v FROM jlg ORDER BY k",
    "CREATE TRIGGER jta BEFORE INSERT ON jt WHEN NEW.k = 3 BEGIN \
       SELECT RAISE(ABORT, 'abort join at 3'); END",
    "DELETE FROM jt",
    "!INSERT INTO jt SELECT l.k, l.v, r.tag FROM left_s l JOIN right_s r ON l.k = r.k",
    "SELECT count(*) FROM jt",
    "SELECT count(*) FROM jlg",
    // Early CTE release: CTE named like target table, CTE named like trigger table,
    // and UPSERT subquery reading CTE.
    "WITH t(id, n, tag) AS (SELECT 501, 501, 'same' UNION ALL SELECT 502, 502, 'same') \
     INSERT INTO t(id, n, tag) SELECT id, n, tag FROM t",
    "SELECT id, n, tag FROM t WHERE id >= 500 ORDER BY id",
    "WITH u(k, c) AS (SELECT 601, 601 UNION ALL SELECT 602, 602) \
     INSERT INTO t(id, n, tag) SELECT k, c, 'shadow' FROM u",
    "SELECT k, c FROM u ORDER BY k",
    "WITH c(v) AS (SELECT 9999) \
     INSERT INTO t(id, n, tag) SELECT 1, 1, 'up' FROM c WHERE true \
     ON CONFLICT(id) DO UPDATE SET n = (SELECT v FROM c)",
    "SELECT id, n, tag FROM t WHERE id = 1",
    // Direct AFTER-INSERT-only plan (no BEFORE trigger): LIFO ordering, NULL
    // IPK auto-rowid, TEXT/REAL IPK coercion, OR IGNORE skip, OR REPLACE, and
    // permuted column order fallback.
    "CREATE TABLE da(id INTEGER PRIMARY KEY, a TEXT, n INTEGER)",
    "CREATE TABLE dalg(seq INTEGER PRIMARY KEY AUTOINCREMENT, who TEXT, rid INTEGER, a TEXT, n INTEGER)",
    "CREATE TRIGGER da_t1 AFTER INSERT ON da BEGIN \
       INSERT INTO dalg(who, rid, a, n) VALUES ('first', NEW.id, NEW.a, NEW.n); END",
    "CREATE TRIGGER da_t2 AFTER INSERT ON da WHEN NEW.n > 10 BEGIN \
       INSERT INTO dalg(who, rid, a, n) VALUES ('second', NEW.id, NEW.a, NEW.n); END",
    "CREATE TABLE dasrc(id, a, n)",
    "INSERT INTO dasrc VALUES (NULL, 'n1', 5), ('10', 't10', 20), (11.0, 'f11', 30), (NULL, 'n2', 40)",
    "INSERT INTO da(id, a, n) SELECT id, a, n FROM dasrc",
    "SELECT id, a, n FROM da ORDER BY id",
    "SELECT who, rid, a, n FROM dalg ORDER BY seq",
    "INSERT OR IGNORE INTO da(id, a, n) VALUES (10, 'dup', 99), (15, 'ok', 25)",
    "SELECT changes(), total_changes()",
    "SELECT id, a, n FROM da ORDER BY id",
    "SELECT who, rid, a, n FROM dalg ORDER BY seq",
    "INSERT OR REPLACE INTO da(id, a, n) VALUES (10, 'rep', 50), (16, 'new', 60)",
    "SELECT changes(), total_changes()",
    "SELECT id, a, n FROM da ORDER BY id",
    "SELECT who, rid, a, n FROM dalg ORDER BY seq",
    "PRAGMA integrity_check",
];

#[test]
fn lever6_bare_select_compiled_replay_and_early_cte_release_match_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(LEVER6_SCRIPT, "lever6").await;
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for setup in [
                "CREATE TABLE rt(id INTEGER PRIMARY KEY, n INTEGER)",
                "CREATE TABLE rlg(k, m)",
                "CREATE TRIGGER rti AFTER INSERT ON rt BEGIN INSERT INTO rlg VALUES (NEW.id, NEW.n); END",
            ] {
                stock.execute_batch(setup).unwrap();
                conn.execute(setup).await.unwrap();
            }
            let returning_sql = "WITH c(v) AS (SELECT 77) \
                 INSERT INTO rt(id, n) SELECT 10, 20 FROM c \
                 RETURNING id, n, (SELECT v FROM c)";
            assert_eq!(
                fsqlite_rows(&conn, returning_sql).await,
                stock_rows(&stock, returning_sql),
                "lever6 returning CTE file_backed={file_backed}"
            );
            assert_eq!(
                fsqlite_rows(&conn, "SELECT k, m FROM rlg ORDER BY rowid").await,
                stock_rows(&stock, "SELECT k, m FROM rlg ORDER BY rowid"),
                "lever6 returning trigger log file_backed={file_backed}"
            );
        }
    });
}

const LEVER7_SCRIPT: &[&str] = &[
    // 1. STOREP2 3-valued comparison logic + OR/AND + untyped FusedAppendInsert
    "CREATE TABLE lg(k, m)",
    "INSERT INTO lg VALUES (1, 'x' = 'x' OR 'a' = 'Y' OR 1 > 10)",
    "INSERT INTO lg VALUES (2, 'a' = 'x' OR 'Y' = 'Y' OR 1 > 10)",
    "INSERT INTO lg VALUES (3, 'a' = 'x' OR 'a' = 'Y' OR 11 > 10)",
    "INSERT INTO lg VALUES (4, 'a' = 'x' OR 'a' = 'Y' OR 10 > 10)",
    "INSERT INTO lg VALUES (5, NULL = 'x' OR 'a' = 'Y' OR 1 > 10)",
    "INSERT INTO lg VALUES (6, NULL = 'x' OR 'Y' = 'Y' OR 1 > 10)",
    "INSERT INTO lg VALUES (7, NULL = 'x' AND 'a' = 'Y')",
    "INSERT INTO lg VALUES (8, NULL = 'x' AND 'x' = 'x')",
    "INSERT INTO lg VALUES (9, NULL IS NULL)",
    "INSERT INTO lg VALUES (10, NULL IS NOT 1)",
    "INSERT INTO lg VALUES (11, 1 IS NULL)",
    "INSERT INTO lg VALUES (12, NULL IS 1)",
    "INSERT INTO lg VALUES (13, NULL OR 1)",
    "INSERT INTO lg VALUES (14, NULL AND 0)",
    "SELECT k, typeof(m), m FROM lg ORDER BY k",
    "SELECT NULL IS NOT 1, NULL IS 1, NULL IS NULL, 1 IS NOT NULL, NULL OR 1, NULL AND 0",
    // Explicit rowid on untyped table: peephole_fuse_append_insert must not fuse across Goto target.
    "CREATE TABLE w_rid(x, y)",
    "INSERT INTO w_rid(rowid, y, x) VALUES (101, NULL, 7), (102, 'b', 'a'), (NULL, 'c', 'd')",
    "SELECT rowid, x, y FROM w_rid ORDER BY rowid",
    // 2. Direct-mapped explicit column-list INSERT with out-of-order columns,
    //    omitted IPK, DEFAULT, and CHECK.
    "CREATE TABLE ins_map(id INTEGER PRIMARY KEY, a INT DEFAULT 7, b TEXT DEFAULT 'def', c INT)",
    "INSERT INTO ins_map(c, b) VALUES (100, 'hi'), (200, 'yo')",
    "INSERT INTO ins_map(b, a, c) VALUES ('z', '42', 300)",
    "INSERT INTO ins_map(id, c) VALUES (NULL, 400), (10, 500)",
    "SELECT id, a, typeof(a), b, c FROM ins_map ORDER BY id",
    // 3. UPDATE with hoisted CASE on empty table, NULL CASE result, non-indexed
    //    update (unmodified unique index + NO_RESTORE), AND unique-key conflict
    //    with OR ABORT / OR IGNORE / OR REPLACE (proving restore & index maintenance).
    "CREATE TABLE u(k TEXT PRIMARY KEY, c INT)",
    "UPDATE u SET c = c + 1 WHERE k = CASE WHEN 2 % 2 = 0 THEN 'even' ELSE 'odd' END",
    "SELECT count(*) FROM u",
    "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
    "UPDATE u SET c = c + 1 WHERE k = CASE WHEN 2 % 2 = 0 THEN 'even' ELSE 'odd' END",
    "UPDATE u SET c = c + 1 WHERE k = CASE WHEN 3 % 2 = 0 THEN 'even' ELSE 'odd' END",
    "UPDATE u SET c = c + 10 WHERE k = CASE WHEN NULL = 0 THEN 'even' ELSE NULL END",
    "SELECT k, c FROM u ORDER BY k",
    "!UPDATE u SET k = 'odd', c = 99 WHERE k = 'even'",
    "SELECT k, c FROM u ORDER BY k",
    "UPDATE OR IGNORE u SET k = 'odd', c = 99 WHERE k = 'even'",
    "SELECT k, c FROM u ORDER BY k",
    "UPDATE OR REPLACE u SET k = 'odd', c = 99 WHERE k = 'even'",
    "SELECT k, c FROM u ORDER BY k",
    // 4. SELECT and DELETE with hoisted compound comparison operands (including NULL).
    "CREATE TABLE sd(k TEXT, v INT)",
    "INSERT INTO sd VALUES ('even', 1), ('odd', 2), ('even', 3), (NULL, 4)",
    "SELECT k, v FROM sd WHERE k = CASE WHEN 4 % 2 = 0 THEN 'even' ELSE 'odd' END ORDER BY v",
    "SELECT k, v FROM sd WHERE k = CASE WHEN 4 % 2 = 1 THEN 'even' ELSE NULL END ORDER BY v",
    "DELETE FROM sd WHERE k = CASE WHEN 5 % 2 = 0 THEN 'even' ELSE 'odd' END",
    "SELECT k, v FROM sd ORDER BY v",
    "PRAGMA integrity_check",
];

#[test]
fn lever7_vdbe_storep2_hoisted_case_and_unique_conflict_match_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        assert_marked_script_matches_stock(LEVER7_SCRIPT, "lever7").await;
        // Also verify parameterized trigger workload with NULLs, CASE, and
        // anonymous placeholders matches stock bit-for-bit (:memory: & file).
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            for setup in [
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT, c TEXT, d INT)",
                "CREATE TABLE lg(k, m)",
                "CREATE TABLE u(k TEXT PRIMARY KEY, c INT)",
                "INSERT INTO u VALUES ('even', 0), ('odd', 0)",
                "CREATE TRIGGER tr AFTER INSERT ON t WHEN NEW.a % 7 != 0 BEGIN \
                   INSERT INTO lg VALUES (NEW.id, NEW.b = 'x' OR NEW.c = 'Y' OR NEW.d > 10); \
                   UPDATE u SET c = c + 1 WHERE k = CASE WHEN NEW.a % 2 = 0 THEN 'even' ELSE 'odd' END; \
                 END",
            ] {
                stock.execute_batch(setup).unwrap();
                conn.execute(setup).await.unwrap();
            }
            for step in [
                "INSERT INTO t(a, b, c, d) VALUES (1, 'x', 'a', 5), (2, NULL, 'Y', 5), \
                 (3, NULL, NULL, 5), (4, 'a', 'b', 15), (7, 'x', 'Y', 99), (8, 'a', 'b', 1)",
                "WITH RECURSIVE s(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM s WHERE i < 30) \
                 INSERT INTO t(a, b, c, d) SELECT i, CASE WHEN i % 3 = 0 THEN 'x' ELSE NULL END, \
                 CASE WHEN i % 5 = 0 THEN 'Y' ELSE 'n' END, i % 15 FROM s",
                "UPDATE u SET c = c + ? WHERE k = CASE WHEN ?2 % 2 = 0 THEN 'even' ELSE 'odd' END AND c >= ?",
            ] {
                if step.contains('?') {
                    stock.execute(step, rusqlite::params![5_i64, 4_i64, 1_i64]).unwrap();
                    conn.execute_with_params(
                        step,
                        &[
                            fsqlite_types::SqliteValue::Integer(5),
                            fsqlite_types::SqliteValue::Integer(4),
                            fsqlite_types::SqliteValue::Integer(1),
                        ],
                    )
                    .await
                    .unwrap();
                } else {
                    stock.execute_batch(step).unwrap();
                    conn.execute(step).await.unwrap();
                }
            }
            for query in [
                "SELECT id, a, b, c, d FROM t ORDER BY id",
                "SELECT k, typeof(m), m FROM lg ORDER BY rowid",
                "SELECT k, c FROM u ORDER BY k",
            ] {
                assert_eq!(
                    fsqlite_rows(&conn, query).await,
                    stock_rows(&stock, query),
                    "lever7 parameterized trigger file_backed={file_backed}: {query}"
                );
            }
        }
    });
}

#[test]
fn lever8_sync_staged_btree_and_savepoint_split_overflow_match_stock() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for file_backed in [false, true] {
            let stock = rusqlite::Connection::open_in_memory().unwrap();
            let dir = tempfile::tempdir().unwrap();
            let conn = Connection::open(&database_path(&dir, file_backed))
                .await
                .unwrap();
            let setup_sql = [
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, n INTEGER)",
                "CREATE TABLE lg(k, tag TEXT, payload TEXT)",
                "CREATE TABLE u(k TEXT PRIMARY KEY, c INTEGER, note TEXT)",
                "INSERT INTO u VALUES ('even', 0, 's'), ('odd', 0, 's')",
                "CREATE TRIGGER ti AFTER INSERT ON t WHEN NEW.n <> 999 BEGIN \
                   INSERT INTO lg VALUES (NEW.id, NEW.a, NEW.a || '-' || NEW.n); \
                   UPDATE u SET c = c + NEW.n, note = CASE \
                     WHEN NEW.n = 777 THEN printf('%05000d', NEW.id) \
                     WHEN NEW.n % 50 = 0 THEN printf('%0200d', NEW.id) \
                     ELSE 'x' || (c + NEW.n) \
                   END WHERE k = CASE WHEN NEW.n % 2 = 0 THEN 'even' ELSE 'odd' END; \
                 END",
            ];
            for sql in setup_sql {
                stock.execute_batch(sql).unwrap();
                conn.execute(sql).await.unwrap();
            }

            let steps = [
                // 1. Staged-image writes + SAVEPOINT rollback + post-rollback writes.
                "BEGIN",
                "INSERT INTO t(id, a, n) VALUES (1, 'init', 120), (2, 'grow', 129)",
                "SAVEPOINT sp1",
                "INSERT INTO t(id, a, n) VALUES (3, 'sp_a', 50), (4, 'sp_b', 33000)",
                "ROLLBACK TO sp1",
                "INSERT INTO t(id, a, n) VALUES (3, 'after_rb', 2), (4, 'after_rb2', 3)",
                // 1b. Mid-transaction read cursor retention across trigger writes:
                // SELECT parks an OpenRead cursor on u with the pre-write root image,
                // then triggered INSERT mutates u's staged root page, then SELECT
                // re-scans u on the retained cursor and must observe the updated image.
                "SELECT k, c FROM u ORDER BY k",
                "UPDATE u SET c = c + (SELECT max(c) FROM u) WHERE k = 'even'",
                "SELECT k, c FROM u ORDER BY k",
                "INSERT INTO t(id, a, n) VALUES (5, 'after_self_subq', 2), (6, 'after_self_subq2', 3)",
                "SELECT k, c FROM u ORDER BY k",
                "RELEASE sp1",
                // 2. Leaf splits across 300 rows on both t and lg + resized overwrites on u.
                "WITH RECURSIVE s(i) AS (SELECT 10 UNION ALL SELECT i + 1 FROM s WHERE i < 310) \
                 INSERT INTO t(id, a, n) SELECT i, printf('row_%04d_padding_padding_padding_padding', i), i FROM s",
                // 3. Overflow payloads (6000-byte on t & lg, 5000-byte overwrite on u) then shrink back.
                "INSERT INTO t(id, a, n) VALUES (400, printf('%06000d', 400), 777)",
                "INSERT INTO t(id, a, n) VALUES (401, 'small_again', 2), (402, 'shrink_odd', 3)",
                // 4. Mid-program constraint failure + rowid reclaim parity (no gap).
                "!INSERT INTO t(id, a, n) VALUES (401, 'dup', 5)",
                "INSERT INTO t(a, n) VALUES ('auto_after_fail', 6)",
                // 5. Delete + non-append re-insert.
                "DELETE FROM t WHERE id BETWEEN 20 AND 40",
                "INSERT INTO t(id, a, n) VALUES (25, 'gap_fill', 8)",
                // 6. Cross-cursor staged-page staleness: one trigger statement retains an
                // OpenRead cursor scanning u while the second statement mutates u's root
                // page via OpenWrite. On the next row, try_first_resident MUST reject the
                // stale image_token and reload the updated staged page.
                "CREATE TABLE u_probe(id INTEGER PRIMARY KEY, seen_sum INTEGER)",
                "CREATE TABLE t_probe(id INTEGER PRIMARY KEY)",
                "CREATE TRIGGER ti_probe AFTER INSERT ON t_probe BEGIN \
                   INSERT INTO u_probe VALUES (NEW.id, (SELECT sum(c) FROM u)); \
                   UPDATE u SET c = c + 1 WHERE k = 'even'; \
                 END",
                "WITH RECURSIVE p(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM p WHERE i < 10) \
                 INSERT INTO t_probe SELECT i FROM p",
                "SELECT id, seen_sum FROM u_probe ORDER BY id",
                "COMMIT",
                "PRAGMA integrity_check",
            ];
            for sql in steps {
                if let Some(failing) = sql.strip_prefix('!') {
                    assert!(stock.execute_batch(failing).is_err());
                    assert!(
                        conn.execute(failing).await.is_err(),
                        "lever8 file_backed={file_backed}: must fail: {failing}"
                    );
                } else if sql.starts_with("PRAGMA integrity") || sql.starts_with("SELECT") {
                    assert_eq!(
                        fsqlite_rows(&conn, sql).await,
                        stock_rows(&stock, sql),
                        "lever8 file_backed={file_backed}: {sql}"
                    );
                } else {
                    stock.execute_batch(sql).unwrap();
                    conn.execute(sql).await.unwrap_or_else(|e| {
                        panic!("lever8 file_backed={file_backed}: {sql}: {e}")
                    });
                }
            }
            for query in [
                "SELECT count(*), min(id), max(id), sum(length(a)), sum(n) FROM t",
                "SELECT count(*), min(rowid), max(rowid), sum(k), sum(length(payload)) FROM lg",
                "SELECT k, c, length(note), substr(note, 1, 16) FROM u ORDER BY k",
            ] {
                assert_eq!(
                    fsqlite_rows(&conn, query).await,
                    stock_rows(&stock, query),
                    "lever8 file_backed={file_backed}: {query}"
                );
            }
        }
    });
}
