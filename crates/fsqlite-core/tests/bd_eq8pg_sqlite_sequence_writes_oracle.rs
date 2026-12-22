//! bd-eq8pg keepers: AUTOINCREMENT reads the `sqlite_sequence` row the user
//! (or a trigger, or another connection) wrote, against a live stock-SQLite
//! oracle (bundled rusqlite).
//!
//! Stock reads `sqlite_sequence` at every INSERT into an AUTOINCREMENT table:
//! the first row (in rowid order) whose name equals the table's byte for byte
//! holds the counter, integerified as `CAST(seq AS INTEGER)` reads it. The
//! next rowid is `max(max(rowid), counter) + 1`; at the end the counter goes
//! back into that row when it rose, or into a new row when there was none
//! (even after an INSERT that stored nothing). So the reset ORMs issue
//! (`DELETE FROM sqlite_sequence WHERE name = 't'`, or `SET seq = 0`, after
//! emptying the table) restarts at 1, and a raised counter is skipped to.
//! fsqlite kept a connection cache of the counters that no user write
//! refreshed, folded name case, let the last duplicate row win, wrote the
//! INSERT's spelling of the name, and its shared allocator's AUTOINCREMENT
//! tip never fell.
//!
//! Each case runs on `:memory:`, on a file through `execute`, on a file
//! through `prepare` (every DML step), and on a file with `RETURNING id` on
//! every AUTOINCREMENT insert (a VDBE program and the shared allocator), and
//! compares every inserted rowid, the table, `sqlite_sequence` and the
//! integrity check with stock's. A step prefixed `!` must fail in both; a step
//! prefixed `?` is a query whose rows must match.
//!
//! Negative controls: a reset or raise rolled back (by ROLLBACK or ROLLBACK
//! TO) is undone, emptying the table without touching `sqlite_sequence` keeps
//! the counter (bd-hyw7c), a counter that did not rise is not written, and an
//! INSERT that stored nothing writes the rowid it tried, not the table's
//! largest.
//!
//! Left out, recorded on bd-eq8pg: after a lowered counter, a multi-row INSERT
//! of explicit rowids only records the table's maximum rather than the
//! statement's (the rowids taken match stock); `ALTER TABLE ... RENAME`
//! matches the old rows by the statement's spelling, case folded; an attached
//! database's `sqlite_sequence` is not read; TEMP has no `sqlite_sequence`
//! (bd-nedk9); the creating connection types its columns (bd-52alj), so no
//! check here reads a user-written `seq` back before an INSERT rewrote it.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

/// One case at a time: each opens its own databases, but a failure is easier
/// to read without interleaving.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn serial() -> std::sync::MutexGuard<'static, ()> {
    SERIAL
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

type Rows = Vec<Vec<String>>;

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

fn stock_query(db: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Rows> {
    let mut statement = db.prepare(sql)?;
    let columns = statement.column_count();
    statement
        .query_map([], |row| {
            Ok((0..columns)
                .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
                .collect::<Vec<_>>())
        })?
        .collect()
}

fn stock_rows(db: &rusqlite::Connection, sql: &str) -> Rows {
    stock_query(db, sql).unwrap_or_else(|e| panic!("stock `{sql}`: {e}"))
}

async fn frank_query(conn: &Connection, sql: &str) -> fsqlite_error::Result<Rows> {
    Ok(conn
        .query(sql)
        .await?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

async fn frank_rows(conn: &Connection, sql: &str) -> Rows {
    frank_query(conn, sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite `{sql}`: {e}"))
}

#[derive(Clone, Copy, Debug)]
enum Lane {
    /// `:memory:` through `execute`.
    Memory,
    /// A file through `execute`.
    File,
    /// A file; every DML step through `prepare` and `execute`.
    Prepared,
    /// A file; every AUTOINCREMENT insert carries `RETURNING id` and runs
    /// through `query`: a VDBE program and the shared allocator.
    Returning,
}

const LANES: [Lane; 4] = [Lane::Memory, Lane::File, Lane::Prepared, Lane::Returning];

/// The AUTOINCREMENT tables the cases create.
const AUTOINC_TABLES: [&str; 2] = ["p", "mytab"];

/// An INSERT (or REPLACE) into one of [`AUTOINC_TABLES`].
fn autoinc_insert(sql: &str) -> bool {
    let Some(rest) = sql
        .strip_prefix("INSERT INTO ")
        .or_else(|| sql.strip_prefix("REPLACE INTO "))
    else {
        return false;
    };
    let table: String = rest
        .chars()
        .take_while(|c| c.is_ascii_alphanumeric() || *c == '_')
        .collect();
    AUTOINC_TABLES
        .iter()
        .any(|name| name.eq_ignore_ascii_case(&table))
}

fn is_dml(sql: &str) -> bool {
    ["INSERT", "REPLACE", "UPDATE", "DELETE", "WITH"]
        .iter()
        .any(|keyword| sql.starts_with(keyword))
}

/// Run `sql` on fsqlite as `lane` runs it; the rows a RETURNING insert gave.
async fn frank_step(conn: &Connection, lane: Lane, sql: &str) -> fsqlite_error::Result<Rows> {
    match lane {
        Lane::Returning if autoinc_insert(sql) => {
            frank_query(conn, &format!("{sql} RETURNING id")).await
        }
        Lane::Prepared if is_dml(sql) => {
            conn.prepare(sql).await?.execute().await?;
            Ok(Vec::new())
        }
        _ => conn.execute(sql).await.map(|_| Vec::new()),
    }
}

fn stock_step(stock: &rusqlite::Connection, lane: Lane, sql: &str) -> rusqlite::Result<Rows> {
    if matches!(lane, Lane::Returning) && autoinc_insert(sql) {
        stock_query(stock, &format!("{sql} RETURNING id"))
    } else {
        stock.execute_batch(sql).map(|()| Vec::new())
    }
}

async fn run_step(stock: &rusqlite::Connection, conn: &Connection, lane: Lane, step: &str) {
    if let Some(query) = step.strip_prefix('?') {
        assert_eq!(
            frank_rows(conn, query).await,
            stock_rows(stock, query),
            "{lane:?} `{query}`"
        );
        return;
    }
    let (must_fail, sql) = step
        .strip_prefix('!')
        .map_or((false, step), |sql| (true, sql));
    let label = format!("{lane:?} `{sql}`");
    let stock_result = stock_step(stock, lane, sql);
    let frank_result = frank_step(conn, lane, sql).await;
    if must_fail {
        assert!(stock_result.is_err(), "stock must refuse {label}");
        assert!(
            frank_result.is_err(),
            "fsqlite must refuse {label} as stock does ({:?}), got {:?}",
            stock_result.err(),
            frank_result.ok()
        );
        return;
    }
    let stock_got = stock_result.unwrap_or_else(|e| panic!("stock {label}: {e}"));
    let frank_got = frank_result.unwrap_or_else(|e| panic!("fsqlite {label}: {e}"));
    assert_eq!(frank_got, stock_got, "the rowids {label} took");
    if autoinc_insert(sql) && !matches!(lane, Lane::Returning) {
        assert_eq!(
            frank_rows(conn, "SELECT last_insert_rowid()").await,
            stock_rows(stock, "SELECT last_insert_rowid()"),
            "the rowid {label} took"
        );
    }
}

const SETUP: [&str; 2] = [
    "CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
    "INSERT INTO p(v) VALUES (1)",
];

const CHECKS: [&str; 3] = [
    "SELECT id, v FROM p ORDER BY id",
    "SELECT rowid, name, seq FROM sqlite_sequence ORDER BY rowid",
    "PRAGMA integrity_check",
];

const RESET_ROW: &str = "DELETE FROM sqlite_sequence WHERE name = 'p'";
const ZERO_ROW: &str = "UPDATE sqlite_sequence SET seq = 0 WHERE name = 'p'";
const INSERT_5: &str = "INSERT INTO p(v) VALUES (5)";

/// (name, steps), each step a statement of its own, after [`SETUP`].
const CASES: &[(&str, &[&str])] = &[
    // The reset idioms.
    (
        "empty the table, delete its sequence row",
        &["DELETE FROM p", RESET_ROW, INSERT_5],
    ),
    (
        "empty the table, zero its counter",
        &["DELETE FROM p", ZERO_ROW, INSERT_5],
    ),
    (
        "empty the table, delete every sequence row",
        &["DELETE FROM p", "DELETE FROM sqlite_sequence", INSERT_5],
    ),
    (
        "reset and insert in one transaction",
        &["BEGIN", "DELETE FROM p", RESET_ROW, INSERT_5, "COMMIT"],
    ),
    (
        "reset committed, insert after",
        &["BEGIN", "DELETE FROM p", ZERO_ROW, "COMMIT", INSERT_5],
    ),
    (
        "reset, then a multi-row insert",
        &[
            "DELETE FROM p",
            RESET_ROW,
            "INSERT INTO p(v) VALUES (5), (6)",
        ],
    ),
    (
        "reset, then INSERT ... SELECT",
        &["DELETE FROM p", RESET_ROW, "INSERT INTO p(v) SELECT 7"],
    ),
    (
        "reset, then DEFAULT VALUES",
        &["DELETE FROM p", RESET_ROW, "INSERT INTO p DEFAULT VALUES"],
    ),
    (
        "reset, then REPLACE",
        &["DELETE FROM p", RESET_ROW, "REPLACE INTO p(v) VALUES (5)"],
    ),
    (
        "the sequence row deleted while rows remain",
        &[RESET_ROW, INSERT_5, "INSERT INTO p(v) VALUES (6)"],
    ),
    // Raises.
    (
        "raise the counter",
        &[
            "UPDATE sqlite_sequence SET seq = 10 WHERE name = 'p'",
            INSERT_5,
        ],
    ),
    (
        "raise and insert in one transaction",
        &[
            "BEGIN",
            "UPDATE sqlite_sequence SET seq = 10 WHERE name = 'p'",
            INSERT_5,
            "COMMIT",
        ],
    ),
    (
        "raise inside a released savepoint",
        &[
            "BEGIN",
            "SAVEPOINT s",
            "UPDATE sqlite_sequence SET seq = 10 WHERE name = 'p'",
            "RELEASE s",
            INSERT_5,
            "COMMIT",
        ],
    ),
    (
        "raise with RETURNING",
        &[
            "UPDATE sqlite_sequence SET seq = 20 WHERE name = 'p' RETURNING seq",
            INSERT_5,
        ],
    ),
    (
        "a CTE drives the raise",
        &[
            "WITH s(n) AS (SELECT 30) UPDATE sqlite_sequence SET seq = (SELECT n FROM s) WHERE name = 'p'",
            INSERT_5,
        ],
    ),
    (
        "a trigger raises the counter",
        &[
            "CREATE TABLE q(x)",
            "CREATE TRIGGER tq AFTER INSERT ON q BEGIN UPDATE sqlite_sequence SET seq = 50 WHERE name = 'p'; END",
            "INSERT INTO q VALUES (1)",
            INSERT_5,
        ],
    ),
    (
        "a trigger resets the counter",
        &[
            "CREATE TABLE q(x)",
            "CREATE TRIGGER tq AFTER INSERT ON q BEGIN DELETE FROM sqlite_sequence WHERE name = 'p'; END",
            "DELETE FROM p",
            "INSERT INTO q VALUES (1)",
            INSERT_5,
        ],
    ),
    (
        "insert a sequence row for a table that has none",
        &[
            RESET_ROW,
            "INSERT INTO sqlite_sequence(name, seq) VALUES ('p', 40)",
            INSERT_5,
        ],
    ),
    // Negative controls: undone writes, the kept counter.
    (
        "a raise rolled back",
        &[
            "BEGIN",
            "UPDATE sqlite_sequence SET seq = 10 WHERE name = 'p'",
            "ROLLBACK",
            INSERT_5,
        ],
    ),
    (
        "a reset rolled back",
        &[
            "DELETE FROM p",
            "BEGIN",
            "DELETE FROM sqlite_sequence",
            "ROLLBACK",
            INSERT_5,
        ],
    ),
    (
        "a raise rolled back to a savepoint",
        &[
            "BEGIN",
            "SAVEPOINT s",
            "UPDATE sqlite_sequence SET seq = 10 WHERE name = 'p'",
            "ROLLBACK TO s",
            INSERT_5,
            "COMMIT",
        ],
    ),
    (
        "a reset rolled back to a savepoint",
        &[
            "DELETE FROM p",
            "BEGIN",
            "SAVEPOINT s",
            RESET_ROW,
            "ROLLBACK TO s",
            INSERT_5,
            "COMMIT",
        ],
    ),
    (
        "emptying the table keeps the counter",
        &[
            "INSERT INTO p(v) VALUES (2)",
            "DELETE FROM p",
            INSERT_5,
            "DELETE FROM p WHERE id = (SELECT max(id) FROM p)",
            "INSERT INTO p(v) VALUES (6)",
        ],
    ),
    (
        "a counter that did not rise is not written",
        &[
            "UPDATE sqlite_sequence SET seq = 5",
            "INSERT INTO p(v) SELECT 1 WHERE 0",
            "UPDATE sqlite_sequence SET seq = 0",
            "INSERT INTO p(id, v) VALUES (-3, 1)",
        ],
    ),
    (
        "a rolled-back insert's rowid is taken again",
        &["BEGIN", "INSERT INTO p(v) VALUES (2)", "ROLLBACK", INSERT_5],
    ),
    // Which row, and which name.
    (
        "the first of two rows holds the counter",
        &[
            "INSERT INTO sqlite_sequence VALUES ('p', 100)",
            INSERT_5,
            "INSERT INTO p(v) VALUES (6)",
        ],
    ),
    (
        "names match byte for byte",
        &[
            "INSERT INTO sqlite_sequence VALUES ('P', 100)",
            "DELETE FROM p",
            RESET_ROW,
            INSERT_5,
        ],
    ),
    (
        "the schema's spelling is written",
        &[
            "CREATE TABLE MyTab(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
            "INSERT INTO mytab(v) VALUES (1)",
            "INSERT INTO MYTAB(v) VALUES (2)",
            "UPDATE sqlite_sequence SET seq = 7 WHERE name = 'MyTab'",
            "INSERT INTO mytab(v) VALUES (3)",
            "?SELECT id, v FROM MyTab ORDER BY id",
        ],
    ),
    (
        "a table without a row gets one from an insert that stores nothing",
        &[
            "DELETE FROM sqlite_sequence",
            "INSERT INTO p(v) SELECT 1 WHERE 0",
        ],
    ),
    // An insert that stored nothing raises the counter to the rowid it tried,
    // below the table's largest (stock: 1, then (p, 2)).
    (
        "an ignored rowid raises a lowered counter only to itself",
        &[
            "INSERT INTO p(v) VALUES (2), (3)",
            ZERO_ROW,
            "INSERT OR IGNORE INTO p(id, v) VALUES (1, 9)",
        ],
    ),
    (
        "an ignored rowid is what a table without a row records",
        &[
            "INSERT INTO p(v) VALUES (2), (3)",
            RESET_ROW,
            "INSERT OR IGNORE INTO p(id, v) VALUES (2, 9)",
        ],
    ),
    (
        "an ignored rowid of an INSERT ... SELECT",
        &[
            "INSERT INTO p(v) VALUES (2), (3)",
            ZERO_ROW,
            "INSERT OR IGNORE INTO p(id, v) SELECT 2, 9",
        ],
    ),
    (
        "the ignored rowids of a whole-table copy",
        &[
            "CREATE TABLE mytab(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
            "INSERT INTO mytab(id, v) VALUES (1, 8), (30, 9)",
            "INSERT INTO p(id, v) VALUES (30, 3)",
            ZERO_ROW,
            "INSERT OR IGNORE INTO p SELECT * FROM mytab",
        ],
    ),
    // Any row a constraint discards raises it too, stored or not: stock takes
    // the rowid before it checks a constraint.
    (
        "DO NOTHING on the rowid, then on a UNIQUE column",
        &[
            "CREATE TABLE mytab(id INTEGER PRIMARY KEY AUTOINCREMENT, v UNIQUE)",
            "INSERT INTO mytab(v) VALUES (1), (2), (3)",
            "UPDATE sqlite_sequence SET seq = 0 WHERE name = 'mytab'",
            "INSERT INTO mytab(id, v) VALUES (2, 9) ON CONFLICT DO NOTHING",
            "?SELECT name, seq FROM sqlite_sequence",
            "INSERT INTO mytab(id, v) VALUES (20, 3) ON CONFLICT DO NOTHING",
        ],
    ),
    (
        "DO UPDATE of the row in the way",
        &[
            "CREATE TABLE mytab(id INTEGER PRIMARY KEY AUTOINCREMENT, v UNIQUE)",
            "INSERT INTO mytab(v) VALUES (1), (2), (3)",
            "INSERT INTO mytab(id, v) VALUES (20, 3) ON CONFLICT(v) DO UPDATE SET v = 33",
        ],
    ),
    (
        "OR IGNORE of a UNIQUE, a NOT NULL and a CHECK failure",
        &[
            "CREATE TABLE mytab(id INTEGER PRIMARY KEY AUTOINCREMENT, \
             v NOT NULL UNIQUE CHECK (v > 0))",
            "INSERT INTO mytab(v) VALUES (1), (2), (3)",
            "INSERT OR IGNORE INTO mytab(id, v) VALUES (20, 3)",
            "?SELECT name, seq FROM sqlite_sequence",
            "INSERT OR IGNORE INTO mytab(id, v) VALUES (30, NULL)",
            "?SELECT name, seq FROM sqlite_sequence",
            "INSERT OR IGNORE INTO mytab(id, v) SELECT 40, -1",
        ],
    ),
    (
        "a constraint's own ON CONFLICT IGNORE",
        &[
            "CREATE TABLE mytab(id INTEGER PRIMARY KEY AUTOINCREMENT, \
             v UNIQUE ON CONFLICT IGNORE)",
            "INSERT INTO mytab(v) VALUES (1), (2), (3)",
            "INSERT INTO mytab(id, v) VALUES (20, 3)",
        ],
    ),
    // The counter's value, integerified.
    (
        "a text counter's integer prefix",
        &[
            "UPDATE sqlite_sequence SET seq = '12abc'",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a text counter with a leading space",
        &[
            "UPDATE sqlite_sequence SET seq = ' 7'",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a real counter truncated",
        &[
            "UPDATE sqlite_sequence SET seq = 9.9",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a negative real counter",
        &[
            "UPDATE sqlite_sequence SET seq = -9.9",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a blob counter",
        &[
            "UPDATE sqlite_sequence SET seq = x'3132'",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a NULL counter",
        &[
            "UPDATE sqlite_sequence SET seq = NULL",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "a hex text counter reads 0",
        &[
            "UPDATE sqlite_sequence SET seq = '0x10'",
            "DELETE FROM p",
            INSERT_5,
        ],
    ),
    (
        "an exhausted counter refuses the insert",
        &[
            "UPDATE sqlite_sequence SET seq = 9223372036854775807",
            "!INSERT INTO p(v) VALUES (5)",
        ],
    ),
    (
        "a huge real counter saturates and refuses",
        &[
            "UPDATE sqlite_sequence SET seq = 1e30",
            "!INSERT INTO p(v) VALUES (5)",
        ],
    ),
];

async fn open_lane(lane: Lane, dir: &tempfile::TempDir) -> Connection {
    let path = match lane {
        Lane::Memory => ":memory:".to_owned(),
        Lane::File | Lane::Prepared | Lane::Returning => {
            dir.path().join("seq.db").to_string_lossy().into_owned()
        }
    };
    Connection::open(path).await.expect("fsqlite open")
}

#[test]
fn autoincrement_reads_the_sequence_rows_as_stock_does() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for &(name, steps) in CASES {
            for lane in LANES {
                let stock = rusqlite::Connection::open_in_memory().expect("stock");
                let dir = tempfile::tempdir().expect("tempdir");
                let conn = open_lane(lane, &dir).await;
                for step in SETUP.into_iter().chain(steps.iter().copied()) {
                    run_step(&stock, &conn, lane, step).await;
                }
                for query in CHECKS {
                    assert_eq!(
                        frank_rows(&conn, query).await,
                        stock_rows(&stock, query),
                        "[{name}] {lane:?}: {query}"
                    );
                }
            }
        }
    });
}

/// The reset or raise another connection commits takes effect at this
/// connection's next INSERT, as stock reads the row anew every time.
#[test]
fn a_counter_another_connection_writes_takes_effect() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for lane in [Lane::File, Lane::Prepared, Lane::Returning] {
            let stock_dir = tempfile::tempdir().expect("tempdir");
            let stock_path = stock_dir.path().join("stock.db");
            let stock_a = rusqlite::Connection::open(&stock_path).expect("stock a");
            let stock_b = rusqlite::Connection::open(&stock_path).expect("stock b");
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("seq.db").to_string_lossy().into_owned();
            let a = Connection::open(path.clone()).await.expect("fsqlite a");
            for step in SETUP {
                run_step(&stock_a, &a, lane, step).await;
            }
            run_step(&stock_a, &a, lane, "INSERT INTO p(v) VALUES (2)").await;
            let b = Connection::open(path).await.expect("fsqlite b");
            // Writer per step: false is A, true is B.
            let steps: [(bool, &str); 6] = [
                (true, "DELETE FROM p"),
                (true, RESET_ROW),
                (false, INSERT_5),
                (true, "UPDATE sqlite_sequence SET seq = 40 WHERE name = 'p'"),
                (false, "INSERT INTO p(v) VALUES (6)"),
                (true, "INSERT INTO p(v) VALUES (7)"),
            ];
            for (on_b, step) in steps {
                if on_b {
                    run_step(&stock_b, &b, lane, step).await;
                } else {
                    run_step(&stock_a, &a, lane, step).await;
                }
            }
            for query in CHECKS {
                let expected = stock_rows(&stock_a, query);
                assert_eq!(frank_rows(&a, query).await, expected, "{lane:?} A: {query}");
                assert_eq!(frank_rows(&b, query).await, expected, "{lane:?} B: {query}");
            }
        }
    });
}
