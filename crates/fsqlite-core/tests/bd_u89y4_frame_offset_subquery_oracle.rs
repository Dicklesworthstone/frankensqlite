//! bd-u89y4: a window frame offset holding a subquery was folded into a
//! literal before the offset check, so fsqlite returned rows where stock
//! fails. Stock's parser turns an offset that is not a constant (a subquery,
//! a column, a function call) into NULL, and the window then fails at its
//! first row with "frame starting offset must be a non-negative integer"
//! ("number" for RANGE; the ending offset is checked after the start). A
//! correlated offset came out worse: every row's sum NULL. Both subquery
//! walkers now leave frame offsets as written.
//!
//! Each statement runs on fresh tables on stock (rusqlite's bundled SQLite
//! 3.54.1) and on fsqlite, in memory and file-backed after a reopen, ad hoc
//! and prepared. The rows, or the error text, must match stock's.
//! Non-vacuity: each case names stock's result in compact form (rows as
//! `value|value`, or `ERR <message>`), which the base code missed for every
//! case but the controls. The controls are constant offsets that work and
//! non-constant ones that already failed.
//! Local-only: no CI workflow runs fsqlite-core integration targets.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

/// Text that is valid UTF-8 reads as itself; other text is hex.
fn tag_text(bytes: &[u8]) -> String {
    std::str::from_utf8(bytes).map_or_else(
        |_| tag_bytes("text-bytes", bytes),
        |text| format!("text:{text}"),
    )
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_text(text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_text(bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

/// A statement's rows, each value tagged with its type, or its error text.
type Outcome = Result<Vec<Vec<String>>, String>;

/// Rows as `value|value` joined by spaces, with the type tags dropped and
/// NULL as `N`; an error as `ERR <message>`.
fn compact(outcome: &Outcome) -> String {
    let value = |tagged: &String| -> String {
        if tagged == "NULL" {
            return "N".to_owned();
        }
        tagged
            .split_once(':')
            .map_or_else(|| tagged.clone(), |(_, value)| value.to_owned())
    };
    match outcome {
        Ok(rows) => rows
            .iter()
            .map(|row| row.iter().map(value).collect::<Vec<_>>().join("|"))
            .collect::<Vec<_>>()
            .join(" "),
        Err(message) => format!("ERR {message}"),
    }
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Outcome {
    let run = || -> rusqlite::Result<Vec<Vec<String>>> {
        let mut statement = conn.prepare(sql)?;
        let width = statement.column_count();
        let mut rows = statement.query([])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
        }
        Ok(out)
    };
    run().map_err(|error| match error {
        rusqlite::Error::SqlInputError { msg, .. }
        | rusqlite::Error::SqliteFailure(_, Some(msg)) => msg,
        other => other.to_string(),
    })
}

/// fsqlite's outcome, ad hoc (`false`) or through a prepared statement
/// (`true`).
async fn fsqlite(conn: &Connection, sql: &str, prepared: bool) -> Outcome {
    let rows = if prepared {
        let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
        statement.query().await.map_err(|e| e.to_string())?
    } else {
        conn.query(sql).await.map_err(|e| e.to_string())?
    };
    Ok(rows
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect())
}

const SETUP: &str = "\
    CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, x INT); \
    INSERT INTO t VALUES (1, 'a', 1), (2, 'a', 2), (3, 'a', 2), (4, 'b', NULL), \
        (5, 'b', 5), (6, 'b', 5), (7, 'c', 7); \
    CREATE TABLE names(k TEXT PRIMARY KEY, w INT); \
    INSERT INTO names VALUES ('a', 3), ('b', 1), ('c', 2);";

/// `SELECT id, sum(x) OVER (ORDER BY id <frame>) FROM t ORDER BY id`.
macro_rules! frame {
    ($frame:literal) => {
        concat!(
            "SELECT id, sum(x) OVER (ORDER BY id ",
            $frame,
            ") FROM t ORDER BY id"
        )
    };
}

const START: &str = "ERR frame starting offset must be a non-negative integer";
const START_NUMBER: &str = "ERR frame starting offset must be a non-negative number";
const END: &str = "ERR frame ending offset must be a non-negative integer";
/// The running sum of `x` over the row and the one before it.
const ONE_PRECEDING: &str = "1|1 2|3 3|4 4|2 5|5 6|10 7|12";

/// Each statement and stock's compact result.
const CASES: &[(&str, &str)] = &[
    // A subquery offset, which the walkers folded into a literal.
    (
        frame!("ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        frame!("ROWS BETWEEN 1 PRECEDING AND (SELECT 2) FOLLOWING"),
        END,
    ),
    (frame!("ROWS (SELECT 1) PRECEDING"), START),
    (
        frame!(
            "ROWS BETWEEN (SELECT 1) PRECEDING \
             AND (SELECT w FROM names WHERE k = 'c') FOLLOWING"
        ),
        START,
    ),
    (
        frame!("RANGE BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW"),
        START_NUMBER,
    ),
    (
        frame!("GROUPS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        frame!("ROWS BETWEEN CASE WHEN (SELECT 1) THEN 1 END PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        frame!("ROWS BETWEEN EXISTS (SELECT 1) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        frame!("ROWS BETWEEN (SELECT 1 FROM names LIMIT 1) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        "SELECT id, sum(x) OVER w FROM t \
         WINDOW w AS (ORDER BY id ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW) ORDER BY id",
        START,
    ),
    (
        "SELECT id, sum(x) OVER (PARTITION BY g ORDER BY id \
         ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW) FROM t ORDER BY id",
        START,
    ),
    (
        "SELECT g, sum(sum(x)) OVER (ORDER BY g \
         ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW) FROM t GROUP BY g ORDER BY g",
        START,
    ),
    (
        frame!("ROWS BETWEEN (SELECT w FROM names WHERE k = t.g) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        "SELECT k, (SELECT group_concat(s, ' ') FROM (SELECT sum(x) OVER (ORDER BY id \
         ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW) AS s FROM t WHERE t.g = names.k)) \
         FROM names ORDER BY k",
        START,
    ),
    // Controls: constant offsets, and offsets that already failed.
    (
        frame!("ROWS BETWEEN 1 + 0 PRECEDING AND CURRENT ROW"),
        ONE_PRECEDING,
    ),
    (
        frame!("ROWS BETWEEN '1' PRECEDING AND CURRENT ROW"),
        ONE_PRECEDING,
    ),
    (
        frame!("ROWS BETWEEN true PRECEDING AND CURRENT ROW"),
        ONE_PRECEDING,
    ),
    (
        frame!("ROWS BETWEEN CAST('2' AS INT) PRECEDING AND CURRENT ROW"),
        "1|1 2|3 3|5 4|4 5|7 6|10 7|17",
    ),
    (
        frame!("ROWS BETWEEN abs(-1) PRECEDING AND CURRENT ROW"),
        START,
    ),
    (frame!("ROWS BETWEEN x PRECEDING AND CURRENT ROW"), START),
    (
        frame!("ROWS BETWEEN (SELECT w FROM names WHERE k = 'c') PRECEDING AND CURRENT ROW"),
        START,
    ),
    (
        "SELECT sum(1) OVER (ROWS BETWEEN (SELECT 1) PRECEDING AND CURRENT ROW)",
        START,
    ),
    (
        "SELECT k, (SELECT sum(x) OVER (ORDER BY id ROWS BETWEEN names.w PRECEDING AND CURRENT ROW) \
         FROM t WHERE t.g = names.k ORDER BY id DESC LIMIT 1) FROM names ORDER BY k",
        START,
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`. File-backed,
/// both are closed and reopened first.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if file_backed {
        let f_path = dir.path().join("f.db");
        let f_path = f_path.to_str().unwrap();
        let f = Connection::open(f_path).await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        f.close().await.unwrap();
        let r_path = dir.path().join("r.db");
        let r = rusqlite::Connection::open(&r_path).unwrap();
        r.execute_batch(SETUP).unwrap();
        drop(r);
        (
            Connection::open(f_path).await.unwrap(),
            rusqlite::Connection::open(&r_path).unwrap(),
        )
    } else {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).unwrap();
        (f, r)
    }
}

#[test]
fn frame_offset_subquery_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for &(sql, stock_compact) in CASES {
            for file_backed in [false, true] {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = stock(&r, sql);
                    assert_eq!(compact(&expected), stock_compact, "stock: {sql}");
                    let actual = fsqlite(&f, sql, prepared).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                    f.close().await.unwrap();
                }
            }
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
