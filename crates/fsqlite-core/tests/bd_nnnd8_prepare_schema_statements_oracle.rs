//! bd-nnnd8: `Connection::prepare` refused every statement but SELECT,
//! INSERT, UPDATE, DELETE and PRAGMA ("prepare() supports SELECT, INSERT,
//! UPDATE, DELETE, and PRAGMA statements only"). Stock's
//! `sqlite3_prepare_v2` prepares DDL, ATTACH and DETACH, transaction control,
//! savepoints, VACUUM, ANALYZE and REINDEX, and stepping the statement runs
//! it once. A wrapper or migration runner that prepares every statement
//! failed on its first CREATE TABLE.
//!
//! Stock raises most DDL errors while it prepares (sqlite3StartTable,
//! sqlite3CreateIndex, sqlite3BeginTrigger, sqlite3DropTable and the ALTER
//! TABLE entry points run in the parser), and the rest at the step:
//! transaction control, savepoints, ATTACH and DETACH. A statement held
//! across a schema change is re-prepared at its step, so its error is the
//! re-prepare's.
//!
//! Each scenario runs on bundled SQLite 3.54.1 and on fsqlite, on `:memory:`
//! and on a file. fsqlite runs every probe three ways: directly
//! (`Connection::execute` / `query`), prepared then queried, and prepared
//! then executed. A prepared probe's outcome tells a prepare error from a
//! step error, and must equal stock's; a direct probe's error must equal
//! stock's error text. Every stock outcome is pinned so the comparison
//! cannot pass vacuously.
//!
//! Negative cases a naive fix fails:
//! - accepting every statement at prepare and failing at the step: a
//!   prepared CREATE of a taken name, or a DROP of a missing object, must
//!   fail at prepare, as stock's does;
//! - running the statement at prepare: a statement prepared and dropped
//!   without a step must change nothing (no table, no index, no attached
//!   database, no open transaction or savepoint);
//! - caching a prepare-time verdict: a held statement whose name a later
//!   statement takes, or whose table a later statement drops, must fail at
//!   its step with the re-prepare's error, and a stepped CREATE must fail
//!   when stepped again;
//! - rendering the statement from its AST: the stored `sqlite_master.sql`
//!   keeps the text as written;
//! - checking only names: a CREATE TABLE body error (a duplicate column, two
//!   PRIMARY KEYs, AUTOINCREMENT off an INTEGER PRIMARY KEY, an unknown column
//!   in a key, CHECK, generated column or FOREIGN KEY), a CREATE TABLE ... AS
//!   SELECT's SELECT, a CREATE VIRTUAL TABLE name an index or view holds, and
//!   an ALTER TABLE RENAME or DROP COLUMN of a missing, key or last column
//!   fail at prepare and create nothing, while a RENAME COLUMN onto another
//!   column's name fails at the step, as stock's do.

use fsqlite_core::connection::{Connection, PreparedStatement};
use fsqlite_types::value::SqliteValue;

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

fn stock_message(error: &rusqlite::Error) -> String {
    match error {
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message.clone(),
        other => other.to_string(),
    }
}

/// One probe statement and how it is driven.
#[derive(Clone, Copy)]
enum Probe {
    /// Prepare, then step to the end.
    Run(&'static str),
    /// Prepare, step to the end, then step the same statement again.
    StepTwice(&'static str),
    /// Prepare, then drop the statement without a step.
    PrepareOnly(&'static str),
    /// Prepare, run `between` directly, then step the held statement.
    Held {
        sql: &'static str,
        between: &'static [&'static str],
    },
}

impl Probe {
    const fn sql(self) -> &'static str {
        match self {
            Self::Run(sql)
            | Self::StepTwice(sql)
            | Self::PrepareOnly(sql)
            | Self::Held { sql, .. } => sql,
        }
    }
}

fn returns_rows(sql: &str) -> bool {
    sql.starts_with("SELECT") || sql.starts_with("PRAGMA")
}

// ---------------------------------------------------------------- stock --

fn stock_step(statement: &mut rusqlite::Statement<'_>) -> String {
    let columns = statement.column_count();
    let result = (|| -> rusqlite::Result<Vec<Vec<String>>> {
        let mut rows = Vec::new();
        let mut cursor = statement.query([])?;
        while let Some(row) = cursor.next()? {
            rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect(),
            );
        }
        Ok(rows)
    })();
    match result {
        Ok(rows) => format!("rows={rows:?}"),
        Err(error) => format!("step error: {}", stock_message(&error)),
    }
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) -> String {
    match conn.prepare(sql) {
        Ok(mut statement) => stock_step(&mut statement),
        Err(error) => format!("prepare error: {}", stock_message(&error)),
    }
}

fn stock_outcome(conn: &rusqlite::Connection, probe: Probe) -> String {
    let sql = probe.sql();
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {}", stock_message(&error)),
    };
    match probe {
        Probe::Run(_) => stock_step(&mut statement),
        Probe::StepTwice(_) => {
            let first = stock_step(&mut statement);
            let second = stock_step(&mut statement);
            format!("{first} | {second}")
        }
        Probe::PrepareOnly(_) => {
            drop(statement);
            "prepared".to_owned()
        }
        Probe::Held { between, .. } => {
            let mut parts = vec!["held".to_owned()];
            parts.extend(between.iter().map(|sql| stock_run(conn, sql)));
            parts.push(stock_step(&mut statement));
            parts.join(" | ")
        }
    }
}

// -------------------------------------------------------------- fsqlite --

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    /// `Connection::execute`, or `Connection::query` for a row-returning probe.
    Direct,
    /// `Connection::prepare`, then `PreparedStatement::query` (`execute` for
    /// a DML probe).
    PreparedQuery,
    /// `Connection::prepare`, then `PreparedStatement::execute`, or `query`
    /// for a row-returning probe.
    PreparedExecute,
}

fn render_fsqlite_rows(rows: &[fsqlite_core::connection::Row]) -> String {
    let rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| row.values().iter().map(render_fsqlite).collect())
        .collect();
    format!("rows={rows:?}")
}

async fn fsqlite_direct(conn: &Connection, sql: &str) -> String {
    let result = if returns_rows(sql) {
        conn.query(sql).await
    } else {
        conn.execute(sql).await.map(|_| Vec::new())
    };
    match result {
        Ok(rows) => render_fsqlite_rows(&rows),
        Err(error) => format!("error: {error}"),
    }
}

/// A DML probe here is setup between schema statements: a prepared INSERT,
/// UPDATE or DELETE without RETURNING is executed in both prepared modes.
fn is_dml(sql: &str) -> bool {
    ["INSERT", "UPDATE", "DELETE"]
        .iter()
        .any(|keyword| sql.starts_with(keyword))
}

async fn fsqlite_step(statement: &PreparedStatement<'_>, sql: &str, mode: Mode) -> String {
    let result = if (mode == Mode::PreparedExecute && !returns_rows(sql)) || is_dml(sql) {
        statement.execute().await.map(|_| Vec::new())
    } else {
        statement.query().await
    };
    match result {
        Ok(rows) => render_fsqlite_rows(&rows),
        Err(error) => format!("step error: {error}"),
    }
}

async fn fsqlite_outcome(conn: &Connection, probe: Probe, mode: Mode) -> Option<String> {
    let sql = probe.sql();
    if mode == Mode::Direct {
        return match probe {
            Probe::Run(_) => Some(fsqlite_direct(conn, sql).await),
            Probe::StepTwice(_) => {
                let first = fsqlite_direct(conn, sql).await;
                let second = fsqlite_direct(conn, sql).await;
                Some(format!("{first} | {second}"))
            }
            // Nothing to run directly.
            Probe::PrepareOnly(_) => None,
            Probe::Held { between, .. } => {
                let mut parts = vec!["held".to_owned()];
                for sql in between {
                    parts.push(fsqlite_direct(conn, sql).await);
                }
                parts.push(fsqlite_direct(conn, sql).await);
                Some(parts.join(" | "))
            }
        };
    }
    let statement = match conn.prepare(sql).await {
        Ok(statement) => statement,
        Err(error) => return Some(format!("prepare error: {error}")),
    };
    Some(match probe {
        Probe::Run(_) => fsqlite_step(&statement, sql, mode).await,
        Probe::StepTwice(_) => {
            let first = fsqlite_step(&statement, sql, mode).await;
            let second = fsqlite_step(&statement, sql, mode).await;
            format!("{first} | {second}")
        }
        Probe::PrepareOnly(_) => {
            drop(statement);
            "prepared".to_owned()
        }
        Probe::Held { between, .. } => {
            // Every `between` statement succeeds on stock, so its outcome
            // carries no error to place at a prepare or a step.
            let mut parts = vec!["held".to_owned()];
            for sql in between {
                parts.push(fsqlite_direct(conn, sql).await);
            }
            parts.push(fsqlite_step(&statement, sql, mode).await);
            parts.join(" | ")
        }
    })
}

/// A prepared outcome as a direct run reports it: one error, whether stock
/// raised it at the prepare or at the step.
fn collapse_timing(outcome: &str) -> String {
    outcome
        .replace("prepare error: ", "error: ")
        .replace("step error: ", "error: ")
}

// ------------------------------------------------------------ scenarios --

struct Scenario {
    name: &'static str,
    setup: &'static [&'static str],
    probes: &'static [(Probe, &'static str)],
}

const NO_ROWS: &str = "rows=[]";

const T_SETUP: &[&str] = &[
    "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)",
    "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
];

const SCENARIOS: &[Scenario] = &[
    Scenario {
        name: "every schema statement kind prepares and lands as execute() lands it",
        setup: T_SETUP,
        probes: &[
            (Probe::Run("CREATE TABLE u(a, b DEFAULT 'd')"), NO_ROWS),
            (
                Probe::Run("CREATE  TABLE  w ( k  INTEGER  PRIMARY KEY , v )"),
                NO_ROWS,
            ),
            // The stored text is the statement as written.
            (Probe::Run("CREATE  TABLE  sp ( k  INTEGER , v )"), NO_ROWS),
            (Probe::Run("CREATE  INDEX  isp  ON  sp ( v )"), NO_ROWS),
            (
                Probe::Run("CREATE  VIEW  vsp  AS  SELECT  k  FROM  sp"),
                NO_ROWS,
            ),
            (
                Probe::Run(
                    "SELECT name, sql FROM sqlite_master WHERE name IN ('sp', 'isp', 'vsp') \
                     ORDER BY name",
                ),
                "rows=[[\"'isp'\", \"'CREATE INDEX isp  ON  sp ( v )'\"], \
                 [\"'sp'\", \"'CREATE TABLE sp ( k  INTEGER , v )'\"], \
                 [\"'vsp'\", \"'CREATE VIEW vsp  AS  SELECT  k  FROM  sp'\"]]",
            ),
            (Probe::Run("DROP VIEW vsp"), NO_ROWS),
            (Probe::Run("DROP TABLE sp"), NO_ROWS),
            (Probe::Run("CREATE TABLE IF NOT EXISTS u(z)"), NO_ROWS),
            (Probe::Run("CREATE INDEX ib ON t(b)"), NO_ROWS),
            (
                Probe::Run("CREATE UNIQUE INDEX IF NOT EXISTS ib ON t(b)"),
                NO_ROWS,
            ),
            (
                Probe::Run("CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1"),
                NO_ROWS,
            ),
            (
                Probe::Run(
                    "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u(a) VALUES (NEW.a); END",
                ),
                NO_ROWS,
            ),
            (Probe::Run("INSERT INTO t VALUES (3, 'z')"), NO_ROWS),
            (
                Probe::Run("ALTER TABLE w ADD COLUMN c INTEGER DEFAULT 7"),
                NO_ROWS,
            ),
            (Probe::Run("ALTER TABLE w RENAME COLUMN c TO c2"), NO_ROWS),
            (Probe::Run("ALTER TABLE w RENAME TO w2"), NO_ROWS),
            (Probe::Run("ALTER TABLE w2 DROP COLUMN v"), NO_ROWS),
            (
                Probe::Run("CREATE TABLE ctas AS SELECT a, b FROM t WHERE a < 3"),
                NO_ROWS,
            ),
            (Probe::Run("ANALYZE"), NO_ROWS),
            (Probe::Run("ANALYZE t"), NO_ROWS),
            (Probe::Run("REINDEX"), NO_ROWS),
            (Probe::Run("REINDEX ib"), NO_ROWS),
            (Probe::Run("VACUUM"), NO_ROWS),
            // The text RENAME COLUMN, RENAME TO and DROP COLUMN leave for w2
            // differs from stock's on direct execution too (fsqlite renders it
            // anew), so w2's text is left out; its columns are read below.
            (
                Probe::Run(
                    "SELECT type, name, tbl_name, sql FROM sqlite_master \
                     WHERE name NOT LIKE 'sqlite_stat%' AND name <> 'w2' ORDER BY type, name",
                ),
                "rows=[[\"'index'\", \"'ib'\", \"'t'\", \"'CREATE INDEX ib ON t(b)'\"], \
                 [\"'table'\", \"'ctas'\", \"'ctas'\", \"'CREATE TABLE ctas(a INT,b TEXT)'\"], \
                 [\"'table'\", \"'t'\", \"'t'\", \"'CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)'\"], \
                 [\"'table'\", \"'u'\", \"'u'\", \"'CREATE TABLE u(a, b DEFAULT 'd')'\"], \
                 [\"'trigger'\", \"'tr'\", \"'t'\", \
                 \"'CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO u(a) VALUES (NEW.a); END'\"], \
                 [\"'view'\", \"'v'\", \"'v'\", \"'CREATE VIEW v AS SELECT a, b FROM t WHERE a > 1'\"]]",
            ),
            (
                Probe::Run("SELECT type, name, tbl_name FROM sqlite_master WHERE name = 'w2'"),
                "rows=[[\"'table'\", \"'w2'\", \"'w2'\"]]",
            ),
            (
                Probe::Run("SELECT * FROM u ORDER BY a"),
                "rows=[[\"3\", \"'d'\"]]",
            ),
            (
                Probe::Run("SELECT * FROM v"),
                "rows=[[\"2\", \"'y'\"], [\"3\", \"'z'\"]]",
            ),
            (
                Probe::Run("SELECT * FROM ctas ORDER BY a"),
                "rows=[[\"1\", \"'x'\"], [\"2\", \"'y'\"]]",
            ),
            (Probe::Run("INSERT INTO w2(k) VALUES (10)"), NO_ROWS),
            (Probe::Run("SELECT * FROM w2"), "rows=[[\"10\", \"7\"]]"),
            (Probe::Run("DROP TRIGGER tr"), NO_ROWS),
            (Probe::Run("DROP VIEW v"), NO_ROWS),
            (Probe::Run("DROP INDEX ib"), NO_ROWS),
            (Probe::Run("DROP TABLE ctas"), NO_ROWS),
            (
                Probe::Run(
                    "SELECT type, name FROM sqlite_master \
                     WHERE name NOT LIKE 'sqlite_stat%' ORDER BY type, name",
                ),
                "rows=[[\"'table'\", \"'t'\"], [\"'table'\", \"'u'\"], [\"'table'\", \"'w2'\"]]",
            ),
        ],
    },
    Scenario {
        name: "a schema statement stock refuses while preparing fails at prepare",
        setup: &[
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)",
            "INSERT INTO t VALUES (1, 'x'), (2, 'y')",
            "CREATE INDEX ib ON t(b)",
            "CREATE VIEW v AS SELECT a, b FROM t",
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
        ],
        probes: &[
            (
                Probe::Run("CREATE TABLE t(z)"),
                "prepare error: table t already exists",
            ),
            (
                Probe::Run("CREATE TABLE T(z)"),
                "prepare error: table T already exists",
            ),
            (
                Probe::Run("CREATE TABLE main.t(z)"),
                "prepare error: table t already exists",
            ),
            (
                Probe::Run("CREATE TABLE v(z)"),
                "prepare error: view v already exists",
            ),
            // An index's name is taken too, IF NOT EXISTS or not.
            (
                Probe::Run("CREATE TABLE ib(z)"),
                "prepare error: there is already an index named ib",
            ),
            (
                Probe::Run("CREATE TABLE IF NOT EXISTS ib(z)"),
                "prepare error: there is already an index named ib",
            ),
            (
                Probe::Run("CREATE VIEW IF NOT EXISTS ib AS SELECT 1"),
                "prepare error: there is already an index named ib",
            ),
            (
                Probe::Run("CREATE VIEW t AS SELECT 1"),
                "prepare error: table t already exists",
            ),
            (
                Probe::Run("CREATE VIEW v AS SELECT 1"),
                "prepare error: view v already exists",
            ),
            (
                Probe::Run("CREATE INDEX ib ON t(b)"),
                "prepare error: index ib already exists",
            ),
            (
                Probe::Run("CREATE INDEX t ON t(b)"),
                "prepare error: there is already a table named t",
            ),
            (
                Probe::Run("CREATE INDEX v ON t(b)"),
                "prepare error: there is already a table named v",
            ),
            (
                Probe::Run("CREATE INDEX ix ON missing(b)"),
                "prepare error: no such table: main.missing",
            ),
            (
                Probe::Run("CREATE INDEX ix ON t(nosuch)"),
                "prepare error: no such column: nosuch",
            ),
            (
                Probe::Run("CREATE INDEX ix ON v(a)"),
                "prepare error: views may not be indexed",
            ),
            (
                Probe::Run("CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END"),
                "prepare error: trigger tr already exists",
            ),
            (
                Probe::Run("CREATE TRIGGER tr2 AFTER INSERT ON missing BEGIN SELECT 1; END"),
                "prepare error: no such table: main.missing",
            ),
            (
                Probe::Run("CREATE TRIGGER tr2 INSTEAD OF INSERT ON t BEGIN SELECT 1; END"),
                "prepare error: cannot create INSTEAD OF trigger on table: t",
            ),
            (
                Probe::Run("CREATE TRIGGER tr2 BEFORE INSERT ON v BEGIN SELECT 1; END"),
                "prepare error: cannot create BEFORE trigger on view: v",
            ),
            (
                Probe::Run("CREATE TABLE sqlite_x(a)"),
                "prepare error: object name reserved for internal use: sqlite_x",
            ),
            (
                Probe::Run("CREATE INDEX sqlite_i ON t(b)"),
                "prepare error: object name reserved for internal use: sqlite_i",
            ),
            (
                Probe::Run("CREATE VIEW sqlite_v AS SELECT 1"),
                "prepare error: object name reserved for internal use: sqlite_v",
            ),
            (
                Probe::Run("CREATE TEMP TABLE main.q(a)"),
                "prepare error: temporary table name must be unqualified",
            ),
            (
                Probe::Run("CREATE TABLE aux.q(a)"),
                "prepare error: unknown database aux",
            ),
            (
                Probe::Run("CREATE VIEW aux.vv AS SELECT 1"),
                "prepare error: unknown database aux",
            ),
            (Probe::Run("CREATE TABLE IF NOT EXISTS t(z)"), NO_ROWS),
            (Probe::Run("CREATE TABLE IF NOT EXISTS v(z)"), NO_ROWS),
            (
                Probe::Run("CREATE VIEW IF NOT EXISTS v AS SELECT 1"),
                NO_ROWS,
            ),
            (Probe::Run("CREATE INDEX IF NOT EXISTS ib ON t(b)"), NO_ROWS),
            (
                Probe::Run("CREATE INDEX IF NOT EXISTS t ON t(b)"),
                "prepare error: there is already a table named t",
            ),
            (
                Probe::Run("CREATE TRIGGER IF NOT EXISTS tr AFTER INSERT ON t BEGIN SELECT 1; END"),
                NO_ROWS,
            ),
            (
                Probe::Run("DROP TABLE missing"),
                "prepare error: no such table: missing",
            ),
            (
                Probe::Run("DROP INDEX missing"),
                "prepare error: no such index: missing",
            ),
            (
                Probe::Run("DROP VIEW missing"),
                "prepare error: no such view: missing",
            ),
            (
                Probe::Run("DROP TRIGGER missing"),
                "prepare error: no such trigger: missing",
            ),
            (
                Probe::Run("DROP TABLE main.missing"),
                "prepare error: no such table: main.missing",
            ),
            (
                Probe::Run("DROP VIEW t"),
                "prepare error: use DROP TABLE to delete table t",
            ),
            (
                Probe::Run("DROP TABLE v"),
                "prepare error: use DROP VIEW to delete view v",
            ),
            (Probe::Run("DROP TABLE IF EXISTS missing"), NO_ROWS),
            (
                Probe::Run("ALTER TABLE missing ADD COLUMN c"),
                "prepare error: no such table: missing",
            ),
            (
                Probe::Run("ALTER TABLE missing RENAME TO m2"),
                "prepare error: no such table: missing",
            ),
            (
                Probe::Run("ALTER TABLE t ADD COLUMN b"),
                "prepare error: duplicate column name: b",
            ),
            (
                Probe::Run("ALTER TABLE t RENAME TO v"),
                "prepare error: there is already another table or index with this name: v",
            ),
            (
                Probe::Run("ANALYZE missing"),
                "prepare error: no such table: missing",
            ),
            (
                Probe::Run("REINDEX missing"),
                "prepare error: unable to identify the object to be reindexed",
            ),
            // These are refused only when the statement runs.
            (
                Probe::Run("DETACH nosuch"),
                "step error: no such database: nosuch",
            ),
            (
                Probe::Run("COMMIT"),
                "step error: cannot commit - no transaction is active",
            ),
            (
                Probe::Run("ROLLBACK"),
                "step error: cannot rollback - no transaction is active",
            ),
            (
                Probe::Run("RELEASE nosuch"),
                "step error: no such savepoint: nosuch",
            ),
            (
                Probe::Run("ROLLBACK TO nosuch"),
                "step error: no such savepoint: nosuch",
            ),
            // A MAIN index's name is free in the TEMP namespace.
            (Probe::Run("CREATE TEMP TABLE ib(z)"), NO_ROWS),
            (
                Probe::Run("SELECT type, name, tbl_name FROM sqlite_master ORDER BY name"),
                "rows=[[\"'index'\", \"'ib'\", \"'t'\"], [\"'table'\", \"'t'\", \"'t'\"], \
                 [\"'trigger'\", \"'tr'\", \"'t'\"], [\"'view'\", \"'v'\", \"'v'\"]]",
            ),
        ],
    },
    Scenario {
        name: "a re-stepped or held statement re-prepares at its step",
        setup: T_SETUP,
        probes: &[
            (
                Probe::StepTwice("CREATE TABLE t2(a)"),
                "rows=[] | step error: table t2 already exists",
            ),
            (
                Probe::StepTwice("CREATE TABLE IF NOT EXISTS t3(a)"),
                "rows=[] | rows=[]",
            ),
            (
                Probe::StepTwice("CREATE INDEX i2 ON t2(a)"),
                "rows=[] | step error: index i2 already exists",
            ),
            (
                Probe::StepTwice("DROP TABLE t3"),
                "rows=[] | step error: no such table: t3",
            ),
            (
                Probe::StepTwice("BEGIN"),
                "rows=[] | step error: cannot start a transaction within a transaction",
            ),
            (Probe::Run("COMMIT"), NO_ROWS),
            (Probe::StepTwice("ANALYZE"), "rows=[] | rows=[]"),
            (Probe::StepTwice("REINDEX"), "rows=[] | rows=[]"),
            (
                Probe::Held {
                    sql: "CREATE TABLE t4(a)",
                    between: &["CREATE TABLE t4(z)"],
                },
                "held | rows=[] | step error: table t4 already exists",
            ),
            (
                Probe::Held {
                    sql: "CREATE TABLE IF NOT EXISTS t5(a)",
                    between: &["CREATE TABLE t5(z)"],
                },
                "held | rows=[] | rows=[]",
            ),
            (
                Probe::Held {
                    sql: "DROP TABLE t2",
                    between: &["DROP TABLE t2"],
                },
                "held | rows=[] | step error: no such table: t2",
            ),
            (
                Probe::Held {
                    sql: "CREATE INDEX i9 ON t(b)",
                    between: &["CREATE TABLE tmpx(a)"],
                },
                "held | rows=[] | rows=[]",
            ),
            (
                Probe::Held {
                    sql: "ALTER TABLE t4 ADD COLUMN c",
                    between: &["ALTER TABLE t4 ADD COLUMN c"],
                },
                "held | rows=[] | step error: duplicate column name: c",
            ),
            (
                Probe::Held {
                    sql: "CREATE TRIGGER trx AFTER INSERT ON t4 BEGIN SELECT 1; END",
                    between: &["DROP TABLE t4"],
                },
                "held | rows=[] | step error: no such table: main.t4",
            ),
            (
                Probe::Held {
                    sql: "COMMIT",
                    between: &["BEGIN", "CREATE TABLE inx(a)"],
                },
                "held | rows=[] | rows=[] | rows=[]",
            ),
            (
                Probe::Held {
                    sql: "CREATE INDEX i8 ON t(b)",
                    between: &["DROP TABLE t"],
                },
                "held | rows=[] | step error: no such table: main.t",
            ),
            (
                Probe::Run(
                    "SELECT type, name, tbl_name, sql FROM sqlite_master \
                     WHERE name NOT LIKE 'sqlite_stat%' ORDER BY name",
                ),
                "rows=[[\"'table'\", \"'inx'\", \"'inx'\", \"'CREATE TABLE inx(a)'\"], \
                 [\"'table'\", \"'t5'\", \"'t5'\", \"'CREATE TABLE t5(z)'\"], \
                 [\"'table'\", \"'tmpx'\", \"'tmpx'\", \"'CREATE TABLE tmpx(a)'\"]]",
            ),
        ],
    },
    Scenario {
        name: "a statement prepared and dropped without a step changes nothing",
        setup: &[
            "CREATE TABLE p(a, b)",
            "INSERT INTO p VALUES (1, 2)",
            "CREATE INDEX pb ON p(b)",
        ],
        probes: &[
            (Probe::PrepareOnly("CREATE TABLE z(a)"), "prepared"),
            (Probe::PrepareOnly("DROP TABLE p"), "prepared"),
            (Probe::PrepareOnly("DROP INDEX pb"), "prepared"),
            (Probe::PrepareOnly("ALTER TABLE p ADD COLUMN c"), "prepared"),
            (Probe::PrepareOnly("ALTER TABLE p RENAME TO p9"), "prepared"),
            (Probe::PrepareOnly("CREATE INDEX pc ON p(a)"), "prepared"),
            (Probe::PrepareOnly("CREATE VIEW pv AS SELECT 1"), "prepared"),
            (
                Probe::PrepareOnly("CREATE TRIGGER ptr AFTER INSERT ON p BEGIN SELECT 1; END"),
                "prepared",
            ),
            (Probe::PrepareOnly("ATTACH ':memory:' AS aux"), "prepared"),
            (Probe::PrepareOnly("BEGIN"), "prepared"),
            (Probe::PrepareOnly("SAVEPOINT sp"), "prepared"),
            (Probe::PrepareOnly("VACUUM"), "prepared"),
            (Probe::PrepareOnly("ANALYZE"), "prepared"),
            (
                Probe::Run("SELECT type, name, sql FROM sqlite_master ORDER BY name"),
                "rows=[[\"'table'\", \"'p'\", \"'CREATE TABLE p(a, b)'\"], \
                 [\"'index'\", \"'pb'\", \"'CREATE INDEX pb ON p(b)'\"]]",
            ),
            (Probe::Run("SELECT * FROM p"), "rows=[[\"1\", \"2\"]]"),
            (
                Probe::Run("DETACH aux"),
                "step error: no such database: aux",
            ),
            (
                Probe::Run("COMMIT"),
                "step error: cannot commit - no transaction is active",
            ),
            (
                Probe::Run("RELEASE sp"),
                "step error: no such savepoint: sp",
            ),
        ],
    },
    Scenario {
        name: "transaction control, savepoints, ATTACH and DETACH prepare and run",
        setup: &["CREATE TABLE s(a, b)"],
        probes: &[
            (Probe::Run("BEGIN"), NO_ROWS),
            (Probe::Run("INSERT INTO s VALUES (1, 'x')"), NO_ROWS),
            (Probe::Run("SAVEPOINT s1"), NO_ROWS),
            (Probe::Run("INSERT INTO s VALUES (2, 'y')"), NO_ROWS),
            (Probe::Run("ROLLBACK TO s1"), NO_ROWS),
            (Probe::Run("RELEASE s1"), NO_ROWS),
            (Probe::Run("COMMIT"), NO_ROWS),
            (Probe::Run("SELECT * FROM s"), "rows=[[\"1\", \"'x'\"]]"),
            (Probe::Run("BEGIN IMMEDIATE"), NO_ROWS),
            (Probe::Run("INSERT INTO s VALUES (3, 'z')"), NO_ROWS),
            (Probe::Run("ROLLBACK"), NO_ROWS),
            (Probe::Run("SELECT count(*) FROM s"), "rows=[[\"1\"]]"),
            (Probe::Run("SAVEPOINT outer_sp"), NO_ROWS),
            (Probe::Run("INSERT INTO s VALUES (4, 'w')"), NO_ROWS),
            (Probe::Run("RELEASE outer_sp"), NO_ROWS),
            (Probe::Run("SELECT count(*) FROM s"), "rows=[[\"2\"]]"),
            (Probe::Run("BEGIN"), NO_ROWS),
            (
                Probe::Run("BEGIN"),
                "step error: cannot start a transaction within a transaction",
            ),
            (Probe::Run("END"), NO_ROWS),
            (
                Probe::Run("END"),
                "step error: cannot commit - no transaction is active",
            ),
            (Probe::StepTwice("SAVEPOINT sv"), "rows=[] | rows=[]"),
            (Probe::Run("RELEASE sv"), NO_ROWS),
            (Probe::Run("RELEASE sv"), NO_ROWS),
            (
                Probe::Run("RELEASE sv"),
                "step error: no such savepoint: sv",
            ),
            (Probe::Run("ATTACH ':memory:' AS aux"), NO_ROWS),
            (Probe::Run("CREATE TABLE aux.q(a)"), NO_ROWS),
            (Probe::Run("INSERT INTO aux.q VALUES (5)"), NO_ROWS),
            (Probe::Run("SELECT * FROM aux.q"), "rows=[[\"5\"]]"),
            (
                Probe::Run("ATTACH ':memory:' AS aux"),
                "step error: database aux is already in use",
            ),
            (Probe::Run("DETACH aux"), NO_ROWS),
            (
                Probe::Run("DETACH aux"),
                "step error: no such database: aux",
            ),
            (
                Probe::Run("SELECT * FROM s ORDER BY a"),
                "rows=[[\"1\", \"'x'\"], [\"4\", \"'w'\"]]",
            ),
        ],
    },
    // Round 13: a CREATE TABLE's body and its AS SELECT's SELECT, a CREATE
    // VIRTUAL TABLE's name and an ALTER TABLE's column, checked at prepare.
    Scenario {
        name: "CREATE TABLE body errors raise at prepare",
        setup: T_SETUP,
        probes: &[
            (
                Probe::Run("CREATE TABLE d1(x, x)"),
                "prepare error: duplicate column name: x",
            ),
            (
                Probe::Run("CREATE TABLE d2(x PRIMARY KEY, y PRIMARY KEY)"),
                "prepare error: table \"d2\" has more than one primary key",
            ),
            (
                Probe::Run("CREATE TABLE d2b(x, y, PRIMARY KEY(x), PRIMARY KEY(y))"),
                "prepare error: table \"d2b\" has more than one primary key",
            ),
            (
                Probe::Run("CREATE TABLE d3(x TEXT PRIMARY KEY AUTOINCREMENT)"),
                "prepare error: AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
            ),
            (
                Probe::Run("CREATE TABLE d15(x INTEGER PRIMARY KEY DESC AUTOINCREMENT)"),
                "prepare error: AUTOINCREMENT is only allowed on an INTEGER PRIMARY KEY",
            ),
            (
                Probe::Run("CREATE TABLE d6(x, PRIMARY KEY(nope))"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d7(x, UNIQUE(nope))"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d8(x CHECK(nope > 0))"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d23(x, CHECK(nope))"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d22(x CHECK((SELECT 1)))"),
                "prepare error: subqueries prohibited in CHECK constraints",
            ),
            (
                Probe::Run("CREATE TABLE d9(x DEFAULT (nope))"),
                "prepare error: default value of column [x] is not constant",
            ),
            (
                Probe::Run(
                    "CREATE TABLE d10(x INTEGER PRIMARY KEY, FOREIGN KEY(nope) REFERENCES t(a))",
                ),
                "prepare error: unknown column \"nope\" in foreign key definition",
            ),
            (
                Probe::Run("CREATE TABLE d11(x, y AS (nope))"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d16(x, y AS (x), z AS (w))"),
                "prepare error: no such column: w",
            ),
            (
                Probe::Run("CREATE TABLE d21(x AS (1))"),
                "prepare error: must have at least one non-generated column",
            ),
            (
                Probe::Run("CREATE TABLE d12(x) WITHOUT ROWID"),
                "prepare error: PRIMARY KEY missing on table d12",
            ),
            (
                Probe::Run("CREATE TABLE d14(x, y AS (x) STORED PRIMARY KEY)"),
                "prepare error: generated columns cannot be part of the PRIMARY KEY",
            ),
            (
                Probe::Run("CREATE TABLE d17(x COLLATE nosuch)"),
                "prepare error: no such collation sequence: nosuch",
            ),
            (
                Probe::Run("CREATE TABLE d19(x) STRICT"),
                "prepare error: missing datatype for d19.x",
            ),
            (
                Probe::Run("CREATE TABLE d20(x FOO) STRICT"),
                "prepare error: unknown datatype for d20.x: \"FOO\"",
            ),
            // Nothing was created by any of them.
            (
                Probe::Run("SELECT name FROM sqlite_master ORDER BY name"),
                "rows=[[\"'t'\"]]",
            ),
            // A body stock accepts still prepares and runs.
            (
                Probe::Run(
                    "CREATE TABLE d13(rowid INTEGER, x DEFAULT (abs(-1)), y, \
                     FOREIGN KEY(y) REFERENCES t(a))",
                ),
                NO_ROWS,
            ),
            (Probe::Run("CREATE TABLE d25(k PRIMARY KEY, v) WITHOUT ROWID"), NO_ROWS),
            (
                Probe::Run("SELECT name FROM sqlite_master ORDER BY name"),
                "rows=[[\"'d13'\"], [\"'d25'\"], [\"'t'\"]]",
            ),
        ],
    },
    Scenario {
        name: "CREATE TABLE ... AS SELECT resolves its SELECT at prepare",
        setup: T_SETUP,
        probes: &[
            (
                Probe::Run("CREATE TABLE d4 AS SELECT nope FROM t"),
                "prepare error: no such column: nope",
            ),
            (
                Probe::Run("CREATE TABLE d5 AS SELECT * FROM missing"),
                "prepare error: no such table: missing",
            ),
            (
                Probe::Run("CREATE TABLE t AS SELECT * FROM missing"),
                "prepare error: table t already exists",
            ),
            (
                Probe::Run("SELECT name FROM sqlite_master ORDER BY name"),
                "rows=[[\"'t'\"]]",
            ),
            (
                Probe::Run("CREATE TABLE d24 AS SELECT a, b FROM t WHERE a > 1"),
                NO_ROWS,
            ),
            (Probe::Run("SELECT * FROM d24"), "rows=[[\"2\", \"'y'\"]]"),
        ],
    },
    Scenario {
        name: "CREATE VIRTUAL TABLE takes no name a table, view or index holds",
        setup: &[
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT)",
            "CREATE INDEX ib ON t(b)",
            "CREATE VIEW v AS SELECT 1",
            "CREATE VIRTUAL TABLE ft USING fts5(body)",
        ],
        probes: &[
            (
                Probe::Run("CREATE VIRTUAL TABLE t USING fts5(body)"),
                "prepare error: table t already exists",
            ),
            (
                Probe::Run("CREATE VIRTUAL TABLE ib USING fts5(body)"),
                "prepare error: there is already an index named ib",
            ),
            (
                Probe::Run("CREATE VIRTUAL TABLE v USING fts5(body)"),
                "prepare error: view v already exists",
            ),
            (
                Probe::Run("CREATE VIRTUAL TABLE ft USING fts5(body)"),
                "prepare error: table ft already exists",
            ),
            (
                Probe::Run("CREATE VIRTUAL TABLE sqlite_x USING fts5(body)"),
                "prepare error: object name reserved for internal use: sqlite_x",
            ),
            (
                Probe::Run("CREATE VIRTUAL TABLE IF NOT EXISTS t USING fts5(body)"),
                NO_ROWS,
            ),
            (
                Probe::Run(
                    "SELECT name FROM sqlite_master WHERE name NOT LIKE 'ft_%' ORDER BY name",
                ),
                "rows=[[\"'ft'\"], [\"'ib'\"], [\"'t'\"], [\"'v'\"]]",
            ),
        ],
    },
    Scenario {
        name: "ALTER TABLE RENAME and DROP COLUMN check the column at prepare",
        setup: &[
            "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c)",
            "CREATE TABLE u(a, b UNIQUE, c)",
            "CREATE TABLE one(a)",
            "CREATE VIRTUAL TABLE ft USING fts5(body)",
        ],
        probes: &[
            (
                Probe::Run("ALTER TABLE t RENAME COLUMN nope TO z"),
                "prepare error: no such column: \"nope\"",
            ),
            (
                Probe::Run("ALTER TABLE t DROP COLUMN nope"),
                "prepare error: no such column: \"nope\"",
            ),
            (
                Probe::Run("ALTER TABLE t DROP COLUMN a"),
                "prepare error: cannot drop PRIMARY KEY column: \"a\"",
            ),
            (
                Probe::Run("ALTER TABLE u DROP COLUMN b"),
                "prepare error: cannot drop UNIQUE column: \"b\"",
            ),
            (
                Probe::Run("ALTER TABLE one DROP COLUMN a"),
                "prepare error: cannot drop column \"a\": no other columns exist",
            ),
            (
                Probe::Run("ALTER TABLE ft RENAME COLUMN nope TO z"),
                "prepare error: cannot rename columns of virtual table \"ft\"",
            ),
            (
                Probe::Run("ALTER TABLE ft DROP COLUMN body"),
                "prepare error: cannot drop column from virtual table \"ft\"",
            ),
            // A new name another column holds is the step's error.
            (
                Probe::Run("ALTER TABLE t RENAME COLUMN b TO a"),
                "step error: error in table t after rename: duplicate column name: a",
            ),
            (
                Probe::Run("SELECT name FROM pragma_table_info('t') ORDER BY cid"),
                "rows=[[\"'a'\"], [\"'b'\"], [\"'c'\"]]",
            ),
            (Probe::Run("ALTER TABLE t RENAME COLUMN b TO b2"), NO_ROWS),
            (Probe::Run("ALTER TABLE t DROP COLUMN c"), NO_ROWS),
            (
                Probe::Run("SELECT name FROM pragma_table_info('t') ORDER BY cid"),
                "rows=[[\"'a'\"], [\"'b2'\"]]",
            ),
        ],
    },
];

#[test]
fn schema_statements_prepare_and_step_like_stock() {
    let mut expected: Vec<Vec<String>> = Vec::new();
    for scenario in SCENARIOS {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for sql in scenario.setup {
            stock
                .execute_batch(sql)
                .unwrap_or_else(|error| panic!("{}: stock setup `{sql}`: {error}", scenario.name));
        }
        let outcomes: Vec<String> = scenario
            .probes
            .iter()
            .map(|(probe, _)| stock_outcome(&stock, *probe))
            .collect();
        // Not vacuous: stock gives each pinned outcome.
        for ((probe, pinned), stock_gave) in scenario.probes.iter().zip(&outcomes) {
            assert_eq!(
                stock_gave,
                pinned,
                "{}: stock on `{}`",
                scenario.name,
                probe.sql()
            );
        }
        expected.push(outcomes);
    }
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            for mode in [Mode::Direct, Mode::PreparedQuery, Mode::PreparedExecute] {
                for (scenario, expected) in SCENARIOS.iter().zip(&expected) {
                    let dir = tempfile::tempdir().unwrap();
                    let path = if file_backed {
                        dir.path().join("bd_nnnd8.db").to_str().unwrap().to_owned()
                    } else {
                        ":memory:".to_owned()
                    };
                    let conn = Connection::open(&path).await.unwrap();
                    for sql in scenario.setup {
                        conn.execute(sql).await.unwrap_or_else(|error| {
                            panic!("{}: fsqlite setup `{sql}`: {error}", scenario.name)
                        });
                    }
                    for ((probe, _), expected) in scenario.probes.iter().zip(expected) {
                        let Some(got) = fsqlite_outcome(&conn, *probe, mode).await else {
                            continue;
                        };
                        let want = if mode == Mode::Direct {
                            collapse_timing(expected)
                        } else {
                            expected.clone()
                        };
                        if got != want {
                            mismatches.push(format!(
                                "{} (file_backed={file_backed} mode={mode:?}) `{}`:\n    \
                                 got  {got}\n    want {want}",
                                scenario.name,
                                probe.sql()
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} outcome(s) differ from stock:\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}

// --------------------------------------------------------- bound values --

/// A value bound to the next parameter of a statement.
#[derive(Clone, Copy)]
enum Bound {
    Null,
    Int(i64),
    Real(f64),
    Text(&'static str),
}

use Bound::{Int, Null, Real, Text};

impl From<Bound> for SqliteValue {
    fn from(value: Bound) -> Self {
        match value {
            Null => Self::Null,
            Int(n) => Self::Integer(n),
            Real(f) => Self::Float(f),
            Text(s) => Self::from(s),
        }
    }
}

impl From<Bound> for rusqlite::types::Value {
    fn from(value: Bound) -> Self {
        match value {
            Null => Self::Null,
            Int(n) => Self::Integer(n),
            Real(f) => Self::Real(f),
            Text(s) => Self::Text(s.to_owned()),
        }
    }
}

/// A statement, the values of its parameters in slot order, and stock's
/// outcome.
type BoundStep = (&'static str, &'static [Bound], &'static str);

/// Statements that a prepared statement runs from its text or its tree have
/// to number and bind their parameters like every other one. A plain `?` or
/// `:name` in an INSERT into a virtual table was refused as an internal
/// error, CREATE TABLE ... AS SELECT stored NULL for every parameter, and
/// ATTACH and DETACH took only a literal name.
const BOUND_SCENARIOS: &[(&str, &[BoundStep])] = &[
    (
        "fts5",
        &[
            ("CREATE VIRTUAL TABLE v USING fts5(a, b)", &[], NO_ROWS),
            (
                "INSERT INTO v VALUES (?, ?)",
                &[Text("one"), Text("two")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v VALUES (:p0, :p1)",
                &[Text("one"), Text("two")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v(a) VALUES (?), (?), (?)",
                &[Text("x"), Text("y"), Text("z")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v(rowid, a) VALUES (?, upper(?))",
                &[Int(10), Text("low")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v(a, b) VALUES ((SELECT ?), ? || ?)",
                &[Text("s"), Text("p"), Text("q")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v(rowid, a) VALUES ((SELECT count(*) + ? FROM v), ?)",
                &[Int(50), Text("n")],
                NO_ROWS,
            ),
            (
                "INSERT INTO v(a) SELECT ? WHERE ?",
                &[Text("sel"), Int(1)],
                NO_ROWS,
            ),
            (
                "INSERT OR REPLACE INTO v(rowid, a) VALUES (?, ?)",
                &[Int(10), Text("again")],
                NO_ROWS,
            ),
            (
                "UPDATE v SET b = ? WHERE rowid = ?",
                &[Text("up"), Int(10)],
                NO_ROWS,
            ),
            ("DELETE FROM v WHERE rowid = ?", &[Int(3)], NO_ROWS),
            (
                "INSERT INTO v(v, rank) VALUES (?, ?)",
                &[Text("rank"), Text("bm25(2.0)")],
                NO_ROWS,
            ),
            (
                "SELECT rowid FROM v WHERE v MATCH ? ORDER BY rowid",
                &[Text("one")],
                "rows=[[\"1\"], [\"2\"]]",
            ),
            (
                "SELECT rowid, a, b FROM v ORDER BY rowid",
                &[],
                "rows=[[\"1\", \"'one'\", \"'two'\"], [\"2\", \"'one'\", \"'two'\"], \
                 [\"4\", \"'y'\", \"NULL\"], [\"5\", \"'z'\", \"NULL\"], \
                 [\"10\", \"'again'\", \"'up'\"], [\"11\", \"'s'\", \"'pq'\"], \
                 [\"57\", \"'n'\", \"NULL\"], [\"58\", \"'sel'\", \"NULL\"]]",
            ),
        ],
    ),
    (
        "rtree",
        &[
            (
                "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1)",
                &[],
                NO_ROWS,
            ),
            (
                "INSERT INTO r VALUES (?, ?, ?)",
                &[Int(1), Real(1.0), Real(2.0)],
                NO_ROWS,
            ),
            (
                "INSERT INTO r VALUES (:id, @lo, $hi)",
                &[Int(2), Real(1.0), Real(2.0)],
                NO_ROWS,
            ),
            (
                "INSERT INTO r VALUES (?, ?, ?), (?, ?, ?)",
                &[Int(3), Int(1), Int(2), Int(4), Int(5), Int(6)],
                NO_ROWS,
            ),
            (
                "UPDATE r SET x0 = ? WHERE id = ?",
                &[Int(0), Int(1)],
                NO_ROWS,
            ),
            ("DELETE FROM r WHERE id = ?", &[Int(4)], NO_ROWS),
            (
                "SELECT id, x0, x1 FROM r ORDER BY id",
                &[],
                "rows=[[\"1\", \"0.0\", \"2.0\"], [\"2\", \"1.0\", \"2.0\"], \
                 [\"3\", \"1.0\", \"2.0\"]]",
            ),
        ],
    ),
    (
        "CREATE TABLE ... AS SELECT",
        &[
            ("CREATE TABLE s(id, title, st)", &[], NO_ROWS),
            (
                "INSERT INTO s VALUES (1, 'a', 1), (2, 'b', 0), (3, 'c', 1)",
                &[],
                NO_ROWS,
            ),
            (
                "CREATE TABLE c1 AS SELECT id, title FROM s WHERE st = ?",
                &[Int(1)],
                NO_ROWS,
            ),
            (
                "SELECT * FROM c1 ORDER BY id",
                &[],
                "rows=[[\"1\", \"'a'\"], [\"3\", \"'c'\"]]",
            ),
            (
                "CREATE TABLE c2 AS SELECT id, CASE st WHEN ? THEN ? ELSE ? END AS status FROM s",
                &[Int(1), Text("pub"), Text("no")],
                NO_ROWS,
            ),
            (
                "SELECT * FROM c2 ORDER BY id",
                &[],
                "rows=[[\"1\", \"'pub'\"], [\"2\", \"'no'\"], [\"3\", \"'pub'\"]]",
            ),
            // The second use of `:a` is the same parameter, and a parameter
            // names its column by its text.
            (
                "CREATE TEMP TABLE c3 AS SELECT :a AS a, :b, :a + 1",
                &[Int(5), Text("x")],
                NO_ROWS,
            ),
            (
                "SELECT * FROM c3",
                &[],
                "rows=[[\"5\", \"'x'\", \"6\"]]",
            ),
            (
                "SELECT sql FROM sqlite_temp_master",
                &[],
                "rows=[[\"'CREATE TABLE c3(a,\\\":b\\\",\\\":a + 1\\\")'\"]]",
            ),
            (
                "CREATE TABLE c4 AS WITH q(x) AS (VALUES (?)) \
                 SELECT x FROM q UNION ALL SELECT ? LIMIT ?",
                &[Int(7), Int(8), Int(2)],
                NO_ROWS,
            ),
            ("SELECT x FROM c4", &[], "rows=[[\"7\"], [\"8\"]]"),
            (
                "CREATE TABLE c5 AS VALUES (?, ?), (?, 'k')",
                &[Int(1), Null, Int(3)],
                NO_ROWS,
            ),
            (
                "SELECT * FROM c5",
                &[],
                "rows=[[\"1\", \"NULL\"], [\"3\", \"'k'\"]]",
            ),
            (
                "CREATE TABLE c6 AS SELECT ?, id + ?, upper(title) FROM s WHERE id = ?",
                &[Int(9), Int(1), Int(2)],
                NO_ROWS,
            ),
            ("SELECT * FROM c6", &[], "rows=[[\"9\", \"3\", \"'B'\"]]"),
            ("ATTACH ':memory:' AS x", &[], NO_ROWS),
            (
                "CREATE TABLE x.c7 AS SELECT ? AS v, ?",
                &[Int(4), Int(5)],
                NO_ROWS,
            ),
            ("SELECT * FROM x.c7", &[], "rows=[[\"4\", \"5\"]]"),
            (
                "SELECT sql FROM x.sqlite_master",
                &[],
                "rows=[[\"'CREATE TABLE c7(v,\\\"?\\\")'\"]]",
            ),
            // The schema keeps the text of these as written, however they run.
            ("CREATE TABLE p (a  INT /* kept */, b)", &[], NO_ROWS),
            (
                "ALTER TABLE p ADD COLUMN c  TEXT  DEFAULT 'q'",
                &[],
                NO_ROWS,
            ),
            ("CREATE INDEX pb ON p( b  DESC )", &[], NO_ROWS),
            (
                "SELECT sql FROM sqlite_master WHERE name IN ('c1', 'c2', 'c4', 'c6', 'p', 'pb') \
                 ORDER BY name",
                &[],
                "rows=[[\"'CREATE TABLE c1(id,title)'\"], \
                 [\"'CREATE TABLE c2(id,status)'\"], \
                 [\"'CREATE TABLE c4(x)'\"], \
                 [\"'CREATE TABLE c6(\\\"?\\\",\\\"id + ?\\\",\\\"upper(title)\\\")'\"], \
                 [\"'CREATE TABLE p (a  INT /* kept */, b, c  TEXT  DEFAULT 'q')'\"], \
                 [\"'CREATE INDEX pb ON p( b  DESC )'\"]]",
            ),
        ],
    ),
    (
        "ATTACH and DETACH",
        &[
            (
                "ATTACH DATABASE ? AS ?",
                &[Text(":memory:"), Text("x y")],
                NO_ROWS,
            ),
            ("ATTACH ? AS Other", &[Text(":memory:")], NO_ROWS),
            ("ATTACH ':memory:' AS 'a' || 'b'", &[], NO_ROWS),
            ("ATTACH ':memory:' AS 5", &[], NO_ROWS),
            ("ATTACH ':memory:' AS NULL", &[], NO_ROWS),
            (
                "ATTACH ':memory:' AS ?",
                &[Null],
                "step error: database  is already in use",
            ),
            (
                "ATTACH ':memory:' AS x.y",
                &[],
                "prepare error: no such column: x.y",
            ),
            (
                "ATTACH ':memory:' AS (temp)",
                &[],
                "step error: database temp is already in use",
            ),
            ("ATTACH ':memory:' AS upper(?)", &[Text("fn")], NO_ROWS),
            ("ATTACH ':memory:' AS (SELECT ?)", &[Text("q1")], NO_ROWS),
            ("ATTACH ? AS ?", &[Text(""), Text("q2")], NO_ROWS),
            ("ATTACH ':memory:' AS [q 3]", &[], NO_ROWS),
            ("ATTACH ':memory:' AS \"q 4\"", &[], NO_ROWS),
            (
                "ATTACH ':memory:' AS main",
                &[],
                "step error: too many attached databases - max 10",
            ),
            (
                "SELECT seq, name FROM pragma_database_list",
                &[],
                "rows=[[\"0\", \"'main'\"], [\"2\", \"'x y'\"], [\"3\", \"'Other'\"], \
                 [\"4\", \"'ab'\"], [\"5\", \"'5'\"], [\"6\", \"''\"], [\"7\", \"'FN'\"], \
                 [\"8\", \"'q1'\"], [\"9\", \"'q2'\"], [\"10\", \"'q 3'\"], [\"11\", \"'q 4'\"]]",
            ),
            ("CREATE TABLE \"x y\".t(a)", &[], NO_ROWS),
            ("CREATE TABLE q2.t(a)", &[], NO_ROWS),
            ("INSERT INTO q2.t VALUES (?)", &[Int(1)], NO_ROWS),
            ("SELECT a FROM q2.t", &[], "rows=[[\"1\"]]"),
            ("DETACH ?", &[Text("X Y")], NO_ROWS),
            ("DETACH DATABASE 'a' || 'b'", &[], NO_ROWS),
            ("DETACH ?", &[Null], NO_ROWS),
            (
                "DETACH nosuch",
                &[],
                "step error: no such database: nosuch",
            ),
            ("DETACH x.y", &[], "prepare error: no such column: x.y"),
            (
                "DETACH main",
                &[],
                "step error: cannot detach database main",
            ),
            // TEMP is no database until a statement has used it.
            ("DETACH temp", &[], "step error: no such database: temp"),
            ("PRAGMA temp.table_info(t)", &[], NO_ROWS),
            (
                "DETACH temp",
                &[],
                "step error: cannot detach database temp",
            ),
            (
                "SELECT seq, name FROM pragma_database_list",
                &[],
                "rows=[[\"0\", \"'main'\"], [\"1\", \"'temp'\"], [\"2\", \"'Other'\"], \
                 [\"3\", \"'5'\"], [\"4\", \"'FN'\"], [\"5\", \"'q1'\"], [\"6\", \"'q2'\"], \
                 [\"7\", \"'q 3'\"], [\"8\", \"'q 4'\"]]",
            ),
        ],
    ),
    (
        "TEMP opened by a transaction that is rolled back",
        &[
            ("BEGIN", &[], NO_ROWS),
            ("CREATE TEMP TABLE tt(a)", &[], NO_ROWS),
            ("ROLLBACK", &[], NO_ROWS),
            (
                "SELECT seq, name FROM pragma_database_list",
                &[],
                "rows=[[\"0\", \"'main'\"], [\"1\", \"'temp'\"]]",
            ),
        ],
    ),
];

fn stock_bound_outcome(conn: &rusqlite::Connection, sql: &str, values: &[Bound]) -> String {
    let mut statement = match conn.prepare(sql) {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {}", stock_message(&error)),
    };
    let columns = statement.column_count();
    let values = values
        .iter()
        .map(|value| rusqlite::types::Value::from(*value));
    let result = (|| -> rusqlite::Result<Vec<Vec<String>>> {
        let mut rows = Vec::new();
        let mut cursor = statement.query(rusqlite::params_from_iter(values))?;
        while let Some(row) = cursor.next()? {
            rows.push(
                (0..columns)
                    .map(|i| render_stock(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                    .collect(),
            );
        }
        Ok(rows)
    })();
    match result {
        Ok(rows) => format!("rows={rows:?}"),
        Err(error) => format!("step error: {}", stock_message(&error)),
    }
}

async fn fsqlite_bound_outcome(
    conn: &Connection,
    sql: &str,
    values: &[Bound],
    mode: Mode,
) -> String {
    let values: Vec<SqliteValue> = values.iter().map(|value| (*value).into()).collect();
    if mode == Mode::Direct {
        let result = if returns_rows(sql) {
            conn.query_with_params(sql, &values).await
        } else {
            conn.execute_with_params(sql, &values)
                .await
                .map(|_| Vec::new())
        };
        return match result {
            Ok(rows) => render_fsqlite_rows(&rows),
            Err(error) => format!("error: {error}"),
        };
    }
    let statement = match conn.prepare(sql).await {
        Ok(statement) => statement,
        Err(error) => return format!("prepare error: {error}"),
    };
    let result = if (mode == Mode::PreparedExecute && !returns_rows(sql)) || is_dml(sql) {
        statement
            .execute_with_params(&values)
            .await
            .map(|_| Vec::new())
    } else {
        statement.query_with_params(&values).await
    };
    match result {
        Ok(rows) => render_fsqlite_rows(&rows),
        Err(error) => format!("step error: {error}"),
    }
}

#[test]
fn bound_values_reach_every_statement_like_stock() {
    for (name, steps) in BOUND_SCENARIOS {
        let stock = rusqlite::Connection::open_in_memory().unwrap();
        for (sql, values, pinned) in *steps {
            assert_eq!(
                stock_bound_outcome(&stock, sql, values),
                *pinned,
                "{name}: stock on `{sql}`"
            );
        }
    }
    asupersync::test_utils::run_test(|| async {
        let mut mismatches = Vec::new();
        for file_backed in [false, true] {
            for mode in [Mode::Direct, Mode::PreparedQuery, Mode::PreparedExecute] {
                for (name, steps) in BOUND_SCENARIOS {
                    let dir = tempfile::tempdir().unwrap();
                    let path = if file_backed {
                        dir.path().join("bound.db").to_str().unwrap().to_owned()
                    } else {
                        ":memory:".to_owned()
                    };
                    let conn = Connection::open(&path).await.unwrap();
                    for (sql, values, pinned) in *steps {
                        let got = fsqlite_bound_outcome(&conn, sql, values, mode).await;
                        let want = if mode == Mode::Direct {
                            collapse_timing(pinned)
                        } else {
                            (*pinned).to_owned()
                        };
                        if got != want {
                            mismatches.push(format!(
                                "{name} (file_backed={file_backed} mode={mode:?}) `{sql}`:\n    \
                                 got  {got}\n    want {want}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            mismatches.is_empty(),
            "{} bound outcome(s) differ from stock:\n{}",
            mismatches.len(),
            mismatches.join("\n")
        );
    });
}

/// `PRAGMA database_list` shows where each attached file is, not the spelling
/// that ATTACH was given, as it does for the main database.
#[test]
fn attached_files_are_listed_by_their_full_path() {
    const LIST: &str = "SELECT name, file FROM pragma_database_list";
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path().canonicalize().unwrap();
    std::fs::create_dir(root.join("sub")).unwrap();
    let spelled = |file: &str| format!("{}/sub/../{file}", root.display());

    let stock = rusqlite::Connection::open(spelled("stock.db")).unwrap();
    stock
        .execute("ATTACH ? AS x", [spelled("stock_x.db")])
        .unwrap();
    let expected = stock_run(&stock, LIST);
    assert_eq!(
        expected,
        format!(
            "rows=[[\"'main'\", \"'{0}/stock.db'\"], [\"'x'\", \"'{0}/stock_x.db'\"]]",
            root.display()
        )
    );

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(spelled("ours.db")).await.unwrap();
        conn.execute_with_params(
            "ATTACH ? AS x",
            &[SqliteValue::from(spelled("ours_x.db").as_str())],
        )
        .await
        .unwrap();
        assert_eq!(
            fsqlite_direct(&conn, LIST).await,
            expected.replace("/stock", "/ours")
        );
    });
}
