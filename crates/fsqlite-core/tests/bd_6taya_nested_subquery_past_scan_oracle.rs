//! bd-6taya: UPDATE SET (with or without FROM), UPDATE and DELETE WHERE,
//! RETURNING and UPSERT DO UPDATE wrote wrong values, and a SELECT's
//! correlated EXISTS outside its WHERE answered wrong, when a subquery the
//! compiled one-table scan answers held a nested subquery reading the outer
//! row, the FROM source, or a table further out than the scan. The routers
//! sent such a subquery to the codegen, which compiles a subquery nested in
//! the scan with the scan's row as its only outer row, so the far column
//! read as NULL (`count(*)` came out 0, a DELETE removed nothing, EXISTS came
//! out false). Those statements now run row by row through the SELECT path.
//!
//! Each statement runs on fresh tables on stock (rusqlite's bundled SQLite
//! 3.54.1) and on fsqlite, in memory and file-backed after a reopen, ad hoc
//! and prepared. The returned rows, `changes()` and the table afterwards must
//! match stock's. Non-vacuity: each case names stock's result in compact form
//! (returned rows, then `id:r:g` per row of `o`), which the base code missed
//! for every case but the controls. The controls nest subqueries that read
//! only their parent scan's table, or read the FROM source from the scan
//! itself, which the codegen compiles right.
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

/// What a statement did: its returned rows, `changes()`, and the rows of `o`
/// afterwards, each value tagged with its type.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    returned: Vec<Vec<String>>,
    changes: i64,
    table: Vec<Vec<String>>,
}

/// `o` read back, in rowid order.
const TABLE: &str = "SELECT id, r, g FROM o ORDER BY id";

impl Outcome {
    /// The returned rows (values joined by `|`, then ` / `), then `id:r:g`
    /// per row of `o`, with the type tags dropped and NULL as `N`.
    fn compact(&self) -> String {
        let value = |tagged: &String| -> String {
            if tagged == "NULL" {
                return "N".to_owned();
            }
            tagged
                .split_once(':')
                .map_or_else(|| tagged.clone(), |(_, value)| value.to_owned())
        };
        let join = |rows: &[Vec<String>], separator: &str| -> String {
            rows.iter()
                .map(|row| row.iter().map(value).collect::<Vec<_>>().join(separator))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let table = join(&self.table, ":");
        if self.returned.is_empty() {
            table
        } else {
            format!("{} / {table}", join(&self.returned, "|"))
        }
    }
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut statement = conn.prepare(sql)?;
    let width = statement.column_count();
    let mut rows = statement.query([])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
    }
    Ok(out)
}

fn stock(conn: &rusqlite::Connection, sql: &str) -> Result<Outcome, String> {
    let run = || -> rusqlite::Result<Outcome> {
        let returned = stock_rows(conn, sql)?;
        let changes = conn.query_row("SELECT changes()", [], |row| row.get(0))?;
        let table = stock_rows(conn, TABLE)?;
        Ok(Outcome {
            returned,
            changes,
            table,
        })
    };
    run().map_err(|error| error.to_string())
}

fn rows_f(rows: &[fsqlite_core::connection::Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect()
}

/// fsqlite's outcome, ad hoc (`false`) or through a prepared statement
/// (`true`).
async fn fsqlite(conn: &Connection, sql: &str, prepared: bool) -> Result<Outcome, String> {
    let returns_rows = sql.starts_with("SELECT") || sql.contains("RETURNING");
    let returned = if prepared {
        let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
        if returns_rows {
            rows_f(&statement.query().await.map_err(|e| e.to_string())?)
        } else {
            statement.execute().await.map_err(|e| e.to_string())?;
            Vec::new()
        }
    } else if returns_rows {
        rows_f(&conn.query(sql).await.map_err(|e| e.to_string())?)
    } else {
        conn.execute(sql).await.map_err(|e| e.to_string())?;
        Vec::new()
    };
    let changes = conn
        .query("SELECT changes()")
        .await
        .map_err(|e| e.to_string())?;
    let changes = match changes.first().and_then(|row| row.values().first()) {
        Some(SqliteValue::Integer(n)) => *n,
        other => return Err(format!("changes() read {other:?}")),
    };
    let table = rows_f(&conn.query(TABLE).await.map_err(|e| e.to_string())?);
    Ok(Outcome {
        returned,
        changes,
        table,
    })
}

const SETUP: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, x INT); \
    INSERT INTO t VALUES (1,'a',1),(2,'a',2),(3,'a',2),(4,'b',NULL),(5,'b',5),(6,'b',5),(7,'c',7); \
    CREATE TABLE o(id INTEGER PRIMARY KEY, g TEXT, r INT); \
    INSERT INTO o(id, g) SELECT id, g FROM t;";

/// The scalar subquery most cases use: how many rows of `t` share the group
/// of `t`'s row with the id of `o`'s row. `v.id = o.id` sits two levels
/// below `o`, inside the scan of `u`.
macro_rules! group_size {
    () => {
        "(SELECT count(*) FROM t AS u WHERE u.g = (SELECT g FROM t AS v WHERE v.id = o.id))"
    };
}

/// Whether a row of `o`'s group in `t` has a larger `x` than `t`'s row with
/// the id of `o`'s row. `v.id = o.id` again sits inside the scan of `u`.
macro_rules! larger_in_group {
    () => {
        "EXISTS (SELECT 1 FROM t AS u WHERE u.g = o.g \
         AND u.x > (SELECT x FROM t AS v WHERE v.id = o.id))"
    };
}

/// `o` as `SETUP` leaves it, after a SELECT.
macro_rules! unchanged {
    () => {
        "1:N:a 2:N:a 3:N:a 4:N:b 5:N:b 6:N:b 7:N:c"
    };
}

/// `o` with each row's group size in `r`.
const GROUP_SIZES: &str = "1:3:a 2:3:a 3:3:a 4:3:b 5:3:b 6:3:b 7:1:c";
/// `o` with each row's id in `r` (how many ids of `t` are at most it).
const IDS: &str = "1:1:a 2:2:a 3:3:a 4:4:b 5:5:b 6:6:b 7:7:c";

/// Each statement and stock's compact result.
const CASES: &[(&str, &str)] = &[
    // UPDATE SET: the nested subquery reads `o` past the scan of `u`.
    (concat!("UPDATE o SET r = ", group_size!()), GROUP_SIZES),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.g = (SELECT g FROM t WHERE id = o.id))",
        GROUP_SIZES,
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.id <= (SELECT o.id))",
        IDS,
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.id <= (SELECT (SELECT o.id)))",
        IDS,
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u \
         WHERE u.id <= (SELECT max(v.id) FROM t AS v WHERE v.id <= o.id))",
        IDS,
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u \
         WHERE EXISTS (SELECT 1 FROM t AS v WHERE v.id = o.id AND v.g = u.g))",
        GROUP_SIZES,
    ),
    // Three levels down: `(SELECT o.id)` inside the scan of `v`.
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.id <= \
         (SELECT max(v.id) FROM t AS v WHERE v.g = u.g AND v.id <= (SELECT o.id)))",
        IDS,
    ),
    // `w` reads `u`, its grandparent scan, not the changed row.
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.g = o.g AND u.id <= \
         (SELECT max(v.id) FROM t AS v WHERE v.g = (SELECT w.g FROM t AS w WHERE w.id = u.id)))",
        GROUP_SIZES,
    ),
    // In the scan's result column, ORDER BY, and under ORDER BY + LIMIT.
    (
        "UPDATE o SET r = (SELECT (SELECT count(*) FROM t AS v WHERE v.g = o.g AND v.id <= u.id) \
         FROM t AS u WHERE u.id = 2)",
        "1:2:a 2:2:a 3:2:a 4:0:b 5:0:b 6:0:b 7:0:c",
    ),
    (
        "UPDATE o SET r = (SELECT u.id FROM t AS u WHERE u.g = 'a' \
         ORDER BY (SELECT v.x FROM t AS v WHERE v.id = o.id) * u.id DESC LIMIT 1)",
        "1:3:a 2:3:a 3:3:a 4:1:b 5:3:b 6:3:b 7:3:c",
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = o.id) ORDER BY 1 LIMIT 1)",
        GROUP_SIZES,
    ),
    (
        concat!("UPDATE o SET r = 100 + ", group_size!(), " WHERE id < 5"),
        "1:103:a 2:103:a 3:103:a 4:103:b 5:N:b 6:N:b 7:N:c",
    ),
    // A row-value SET reads the subquery one column at a time.
    (
        "UPDATE o SET (r, g) = (SELECT count(*), max(u.g) || '!' FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = o.id))",
        "1:3:a! 2:3:a! 3:3:a! 4:3:b! 5:3:b! 6:3:b! 7:1:c!",
    ),
    // UPDATE and DELETE WHERE.
    (
        "UPDATE o SET r = 1 WHERE EXISTS (SELECT 1 FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = o.id) AND u.x = 7)",
        "1:N:a 2:N:a 3:N:a 4:N:b 5:N:b 6:N:b 7:1:c",
    ),
    (concat!("DELETE FROM o WHERE 3 = ", group_size!()), "7:N:c"),
    (
        "DELETE FROM o WHERE EXISTS (SELECT 1 FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = o.id) AND u.x IS NULL)",
        "1:N:a 2:N:a 3:N:a 7:N:c",
    ),
    // RETURNING and UPSERT DO UPDATE.
    (
        concat!(
            "UPDATE o SET r = 5 WHERE id >= 6 RETURNING id, ",
            group_size!()
        ),
        "6|3 7|1 / 1:N:a 2:N:a 3:N:a 4:N:b 5:N:b 6:5:b 7:5:c",
    ),
    (
        concat!(
            "INSERT INTO o(id, g) VALUES (1, 'z'), (7, 'z'), (8, 'z') \
             ON CONFLICT(id) DO UPDATE SET r = ",
            group_size!()
        ),
        "1:3:a 2:N:a 3:N:a 4:N:b 5:N:b 6:N:b 7:1:c 8:N:z",
    ),
    // UPDATE ... FROM: the nested subquery reads the FROM source, or `o`,
    // past the scan of `u`.
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = s.id)) FROM t AS s WHERE s.id = o.id",
        GROUP_SIZES,
    ),
    (
        concat!(
            "UPDATE o SET r = ",
            group_size!(),
            " FROM t AS s WHERE s.id = o.id AND s.x > 1"
        ),
        "1:N:a 2:3:a 3:3:a 4:N:b 5:3:b 6:3:b 7:1:c",
    ),
    (
        "UPDATE o SET r = s.x + (SELECT count(*) FROM t AS u WHERE u.id <= (SELECT s.id)) \
         FROM t AS s WHERE s.id = o.id",
        "1:2:a 2:4:a 3:5:a 4:N:b 5:10:b 6:11:b 7:14:c",
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u \
         WHERE u.g = (SELECT g FROM t AS v WHERE v.id = s.id)) \
         FROM (SELECT id FROM t WHERE x >= 2) AS s WHERE s.id = o.id",
        "1:N:a 2:3:a 3:3:a 4:N:b 5:3:b 6:3:b 7:1:c",
    ),
    // A SELECT's correlated EXISTS outside its WHERE.
    (
        concat!("SELECT id, ", larger_in_group!(), " FROM o"),
        concat!("1|1 2|0 3|0 4|0 5|0 6|0 7|0 / ", unchanged!()),
    ),
    (
        concat!("SELECT id, NOT ", larger_in_group!(), " FROM o"),
        concat!("1|0 2|1 3|1 4|1 5|1 6|1 7|1 / ", unchanged!()),
    ),
    (
        concat!(
            "SELECT id, CASE WHEN ",
            larger_in_group!(),
            " THEN 'y' ELSE 'n' END FROM o"
        ),
        concat!("1|y 2|n 3|n 4|n 5|n 6|n 7|n / ", unchanged!()),
    ),
    (
        concat!(
            "SELECT id, ",
            larger_in_group!(),
            " FROM o WHERE id < 4 UNION ALL SELECT 9, 9"
        ),
        concat!("1|1 2|0 3|0 9|9 / ", unchanged!()),
    ),
    (
        "SELECT id, EXISTS (SELECT 1 FROM t AS u WHERE u.g = o.g \
         AND EXISTS (SELECT 1 FROM t AS v WHERE v.id = o.id AND v.x < u.x)) FROM o",
        concat!("1|1 2|0 3|0 4|0 5|0 6|0 7|0 / ", unchanged!()),
    ),
    // Controls: nested subqueries that read only their parent scan's table,
    // a scan-less subquery whose nested subquery reads `o`, a scan that reads
    // the FROM source itself, and an EXISTS whose rowid probe reads `o` with
    // the nested read in its residual.
    (
        "SELECT id, EXISTS (SELECT 1 FROM t AS u WHERE u.g = o.g \
         AND EXISTS (SELECT 1 FROM t AS v WHERE v.g = u.g AND v.x < u.x)) FROM o",
        concat!("1|1 2|1 3|1 4|0 5|0 6|0 7|0 / ", unchanged!()),
    ),
    (
        "SELECT id, EXISTS (SELECT 1 FROM t AS u WHERE u.id = o.id \
         AND u.x >= (SELECT max(v.x) FROM t AS v WHERE v.g = o.g)) FROM o",
        concat!("1|0 2|1 3|1 4|0 5|1 6|1 7|1 / ", unchanged!()),
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.g = s.g) \
         FROM t AS s WHERE s.id = o.id",
        GROUP_SIZES,
    ),
    (
        "UPDATE o SET r = (SELECT count(*) FROM t AS u WHERE u.g = o.g \
         AND EXISTS (SELECT 1 FROM t AS v WHERE v.g = u.g AND v.x > u.x))",
        "1:1:a 2:1:a 3:1:a 4:0:b 5:0:b 6:0:b 7:0:c",
    ),
    (
        "UPDATE o SET r = (SELECT (SELECT count(*) FROM t AS v WHERE v.g = u.g) \
         FROM t AS u WHERE u.id = o.id)",
        GROUP_SIZES,
    ),
    (
        "UPDATE o SET r = (SELECT max((SELECT count(*) FROM t AS v WHERE v.g = u.g)) \
         FROM t AS u WHERE u.id <= o.id)",
        "1:3:a 2:3:a 3:3:a 4:3:b 5:3:b 6:3:b 7:3:c",
    ),
    (
        "UPDATE o SET r = (SELECT (SELECT x FROM t AS v WHERE v.id = o.id))",
        "1:1:a 2:2:a 3:2:a 4:N:b 5:5:b 6:5:b 7:7:c",
    ),
    (
        "DELETE FROM o WHERE EXISTS (SELECT 1 FROM t AS u WHERE u.g = o.g AND u.x IS NULL)",
        "1:N:a 2:N:a 3:N:a 7:N:c",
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
fn nested_subquery_past_scan_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for &(sql, stock_compact) in CASES {
            for file_backed in [false, true] {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = stock(&r, sql);
                    assert_eq!(
                        expected.as_ref().map(Outcome::compact).as_deref(),
                        Ok(stock_compact),
                        "stock: {sql}"
                    );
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
