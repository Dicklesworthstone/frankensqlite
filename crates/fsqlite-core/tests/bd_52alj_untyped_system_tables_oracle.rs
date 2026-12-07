//! bd-52alj keepers: `sqlite_sequence` and `sqlite_stat1` are untyped in the
//! connection that creates them, as in stock, against a live stock-SQLite
//! oracle (bundled rusqlite).
//!
//! Stock creates them as `CREATE TABLE sqlite_sequence(name,seq)` and
//! `CREATE TABLE sqlite_stat1(tbl,idx,stat)`: no declared types, BLOB
//! affinity, so a value the user writes keeps its type (`seq = '5'` stays
//! text, `stat = 12` stays an integer) and compares without conversion. fsqlite
//! stored that SQL but gave the creating connection's schema TEXT and INTEGER
//! columns; only a reopened connection, which parses the stored SQL, matched.
//!
//! Each case runs on `:memory:`, on a file in the creating connection, and on
//! a file reopened after the setup (the control: it matched before the fix).
//! Engine-written rows keep their types (an integer counter, text names and
//! statistics): the first cases check that untouched.
//!
//! Local-only: no CI workflow runs `crates/fsqlite-core/tests/`.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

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
        .unwrap_or_else(|e| panic!("stock query `{sql}`: {e}"))
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap_or_else(|e| panic!("stock rows `{sql}`: {e}"))
}

async fn frank_rows(conn: &Connection, sql: &str) -> Rows {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("fsqlite query `{sql}`: {e}"))
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

#[derive(Clone, Copy, Debug)]
enum Lane {
    /// `:memory:`, the connection that created both tables.
    Memory,
    /// A file, in the connection that created both tables.
    File,
    /// A file reopened after the setup: its schema comes from the stored SQL.
    Reopened,
}

/// Creates `sqlite_sequence` (the AUTOINCREMENT insert) and `sqlite_stat1`
/// (ANALYZE): rows (p, NULL, '1') and (s, s_a, '3 2'). Stock writes s's first
/// and fsqlite p's (bd-q12ji: stock walks the schema hash), so statistics
/// queries order by `tbl, idx`.
const SETUP: [&str; 6] = [
    "CREATE TABLE p(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
    "INSERT INTO p(v) VALUES (1)",
    "CREATE TABLE s(a, b)",
    "CREATE INDEX s_a ON s(a)",
    "INSERT INTO s VALUES (1, 1), (1, 2), (2, 3)",
    "ANALYZE",
];

/// (name, steps): a step prefixed `?` is a query whose rows must match.
const CASES: &[(&str, &[&str])] = &[
    (
        "engine-written rows keep their types",
        &[
            "?SELECT name, typeof(name), seq, typeof(seq) FROM sqlite_sequence",
            "?SELECT tbl, typeof(tbl), idx, typeof(idx), stat, typeof(stat) FROM sqlite_stat1 ORDER BY tbl",
            "INSERT INTO p(v) VALUES (2)",
            "?SELECT name, typeof(name), seq, typeof(seq) FROM sqlite_sequence",
        ],
    ),
    (
        "no declared types",
        &[
            "?SELECT name, type FROM pragma_table_info('sqlite_sequence')",
            "?SELECT name, type FROM pragma_table_info('sqlite_stat1')",
        ],
    ),
    (
        "a text counter stays text",
        &[
            "UPDATE sqlite_sequence SET seq = '5'",
            "?SELECT seq, typeof(seq) FROM sqlite_sequence",
        ],
    ),
    (
        "a row inserted with swapped types keeps them",
        &[
            "INSERT INTO sqlite_sequence VALUES (5, '12')",
            "?SELECT rowid, name, typeof(name), seq, typeof(seq) FROM sqlite_sequence ORDER BY rowid",
        ],
    ),
    (
        "the counter compares without conversion",
        &[
            "?SELECT name FROM sqlite_sequence WHERE seq = '1'",
            "?SELECT name FROM sqlite_sequence WHERE seq = 1",
        ],
    ),
    (
        "a text counter still drives the next rowid",
        &[
            "UPDATE sqlite_sequence SET seq = '10'",
            "INSERT INTO p(v) VALUES (2)",
            "?SELECT id FROM p ORDER BY id",
            "?SELECT seq, typeof(seq) FROM sqlite_sequence",
        ],
    ),
    (
        "an integer statistic stays an integer",
        &[
            "UPDATE sqlite_stat1 SET stat = 12",
            "?SELECT tbl, stat, typeof(stat) FROM sqlite_stat1 ORDER BY tbl",
        ],
    ),
    (
        "a statistics row of other types keeps them",
        &[
            "INSERT INTO sqlite_stat1 VALUES (1, 2.5, x'01')",
            "?SELECT tbl, typeof(tbl), typeof(idx), typeof(stat) FROM sqlite_stat1 ORDER BY tbl, idx",
        ],
    ),
    (
        "statistics compare without conversion",
        &[
            "?SELECT count(*) FROM sqlite_stat1 WHERE stat = 1",
            "?SELECT tbl, stat > 5 FROM sqlite_stat1 ORDER BY tbl",
        ],
    ),
];

#[test]
fn system_tables_are_untyped_in_their_creating_connection() {
    let _serial = serial();
    asupersync::test_utils::run_test(|| async {
        for &(name, steps) in CASES {
            for lane in [Lane::Memory, Lane::File, Lane::Reopened] {
                let stock = rusqlite::Connection::open_in_memory().expect("stock");
                for sql in SETUP {
                    stock
                        .execute_batch(sql)
                        .unwrap_or_else(|e| panic!("stock setup `{sql}`: {e}"));
                }
                let dir = tempfile::tempdir().expect("tempdir");
                let path = match lane {
                    Lane::Memory => ":memory:".to_owned(),
                    Lane::File | Lane::Reopened => {
                        dir.path().join("sys.db").to_string_lossy().into_owned()
                    }
                };
                let mut conn = Connection::open(path.clone()).await.expect("fsqlite");
                for sql in SETUP {
                    conn.execute(sql)
                        .await
                        .unwrap_or_else(|e| panic!("fsqlite setup `{sql}`: {e}"));
                }
                if matches!(lane, Lane::Reopened) {
                    drop(conn);
                    conn = Connection::open(path).await.expect("fsqlite reopen");
                }
                for step in steps {
                    if let Some(query) = step.strip_prefix('?') {
                        assert_eq!(
                            frank_rows(&conn, query).await,
                            stock_rows(&stock, query),
                            "[{name}] {lane:?}: {query}"
                        );
                    } else {
                        stock
                            .execute_batch(step)
                            .unwrap_or_else(|e| panic!("stock `{step}`: {e}"));
                        conn.execute(step)
                            .await
                            .unwrap_or_else(|e| panic!("fsqlite [{name}] {lane:?} `{step}`: {e}"));
                    }
                }
                assert_eq!(
                    frank_rows(&conn, "PRAGMA integrity_check").await,
                    stock_rows(&stock, "PRAGMA integrity_check"),
                    "[{name}] {lane:?}: integrity"
                );
            }
        }
    });
}
