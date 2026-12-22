//! bd-z9o9g: an UPDATE or DELETE whose target is a main or TEMP table was
//! refused ("statements mixing attached schemas with main/temp ... are not
//! yet supported") when a subquery in its SET or WHERE read an ATTACHed
//! table, and `prepare()` refused the same statements. Stock runs them; the
//! common shape is `DELETE FROM t WHERE id IN (SELECT id FROM aux.u)`. The
//! dispatcher now binds the statement's parameters, inlines its uncorrelated
//! subqueries on the outer connection (as it already did for an attached
//! target), and runs the statement, which then reads main/temp only, here.
//! Prepare defers such a statement to the dispatcher instead of refusing it.
//!
//! Each statement runs on fresh databases on stock (rusqlite's bundled SQLite
//! 3.54.1) and on fsqlite, in memory and file-backed (main and both attached
//! databases are files, reopened and reattached), ad hoc and prepared. The
//! returned rows, `changes()` and the target table afterwards must match
//! stock's. Non-vacuity: each case names stock's result in compact form
//! (returned rows, then `id:value` per row of the target), which the base
//! code refused for every case but the controls. The cases cover an IN
//! subquery whose comparison applies TEXT affinity to the left side, a
//! subquery reading the target itself (evaluated once, before any row
//! changes), two attached databases in one statement, a TEMP target,
//! RETURNING, and numbered, anonymous and named parameters inside the
//! inlined subqueries on main and attached targets. The controls are
//! statements that already ran: an attached target's uncorrelated main
//! subquery, a main-only subquery, INSERT ... SELECT from an attached table,
//! and two main-target shapes the subquery rewrite already inlined.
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

/// What a statement did: its returned rows, `changes()`, and the rows of its
/// target afterwards, each value tagged with its type.
#[derive(Debug, PartialEq, Eq)]
struct Outcome {
    returned: Vec<Vec<String>>,
    changes: i64,
    table: Vec<Vec<String>>,
}

impl Outcome {
    /// The returned rows (values joined by `|`, then ` / `), then
    /// `id:value` per row of the target, with the type tags dropped and NULL
    /// as `N`.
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

/// The table a case writes, read back in rowid order.
#[derive(Clone, Copy)]
enum Target {
    Main,
    Temp,
    Attached,
}

impl Target {
    const fn readback(self) -> &'static str {
        match self {
            Self::Main => "SELECT id, x FROM t ORDER BY id",
            Self::Temp => "SELECT id, x FROM tt ORDER BY id",
            Self::Attached => "SELECT id, y FROM aux.u ORDER BY id",
        }
    }
}

fn stock_rows(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[i64],
) -> rusqlite::Result<Vec<Vec<String>>> {
    let mut statement = conn.prepare(sql)?;
    let width = statement.column_count();
    let mut rows = statement.query(rusqlite::params_from_iter(params.iter()))?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push((0..width).map(|i| tag_r(row.get_ref_unwrap(i))).collect());
    }
    Ok(out)
}

fn stock(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[i64],
    target: Target,
) -> Result<Outcome, String> {
    let run = || -> rusqlite::Result<Outcome> {
        let returned = stock_rows(conn, sql, params)?;
        let changes = conn.query_row("SELECT changes()", [], |row| row.get(0))?;
        let table = stock_rows(conn, target.readback(), &[])?;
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
/// (`true`). A case without parameters runs through the parameterless calls.
async fn fsqlite(
    conn: &Connection,
    sql: &str,
    params: &[i64],
    target: Target,
    prepared: bool,
) -> Result<Outcome, String> {
    let values: Vec<SqliteValue> = params.iter().map(|&n| SqliteValue::Integer(n)).collect();
    let returns_rows = sql.contains("RETURNING");
    let returned = if prepared {
        let statement = conn.prepare(sql).await.map_err(|e| e.to_string())?;
        match (returns_rows, values.is_empty()) {
            (true, true) => rows_f(&statement.query().await.map_err(|e| e.to_string())?),
            (true, false) => rows_f(
                &statement
                    .query_with_params(&values)
                    .await
                    .map_err(|e| e.to_string())?,
            ),
            (false, true) => {
                statement.execute().await.map_err(|e| e.to_string())?;
                Vec::new()
            }
            (false, false) => {
                statement
                    .execute_with_params(&values)
                    .await
                    .map_err(|e| e.to_string())?;
                Vec::new()
            }
        }
    } else {
        match (returns_rows, values.is_empty()) {
            (true, true) => rows_f(&conn.query(sql).await.map_err(|e| e.to_string())?),
            (true, false) => rows_f(
                &conn
                    .query_with_params(sql, &values)
                    .await
                    .map_err(|e| e.to_string())?,
            ),
            (false, true) => {
                conn.execute(sql).await.map_err(|e| e.to_string())?;
                Vec::new()
            }
            (false, false) => {
                conn.execute_with_params(sql, &values)
                    .await
                    .map_err(|e| e.to_string())?;
                Vec::new()
            }
        }
    };
    let changes = conn
        .query("SELECT changes()")
        .await
        .map_err(|e| e.to_string())?;
    let changes = match changes.first().and_then(|row| row.values().first()) {
        Some(SqliteValue::Integer(n)) => *n,
        other => return Err(format!("changes() read {other:?}")),
    };
    let table = rows_f(
        &conn
            .query(target.readback())
            .await
            .map_err(|e| e.to_string())?,
    );
    Ok(Outcome {
        returned,
        changes,
        table,
    })
}

/// The persistent tables, created with `aux` and `aux2` attached.
const SETUP: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, g TEXT, x INT); \
    INSERT INTO t VALUES (1,'a',1),(2,'a',2),(3,'a',3),(4,'b',4),(5,'b',5),(6,'c',6),(7,'d',7); \
    CREATE TABLE k(g TEXT PRIMARY KEY, w INT); \
    INSERT INTO k VALUES ('a',100),('b',200); \
    CREATE TABLE aux.u(id INTEGER PRIMARY KEY, g TEXT, y INT, s TEXT); \
    INSERT INTO aux.u VALUES (1,'a',10,'4'),(2,'b',20,'5'),(3,'b',30,'x'),(9,'z',90,'6'); \
    CREATE TABLE aux2.w(id INTEGER PRIMARY KEY, v TEXT); \
    INSERT INTO aux2.w VALUES (2,'p'),(4,'q'),(6,'r');";

/// The TEMP table, created on the connection a case runs on.
const SESSION: &str = "CREATE TEMP TABLE tt(id INTEGER PRIMARY KEY, x INT); \
    INSERT INTO tt VALUES (1,1),(2,2),(3,3);";

/// `t` as `SETUP` leaves it.
macro_rules! t_unchanged {
    () => {
        "1:1 2:2 3:3 4:4 5:5 6:6 7:7"
    };
}

/// Each statement, its parameters, its target and stock's compact result.
const CASES: &[(&str, &[i64], Target, &str)] = &[
    (
        "DELETE FROM t WHERE id IN (SELECT id FROM aux.u WHERE y > 25)",
        &[],
        Target::Main,
        "1:1 2:2 4:4 5:5 6:6 7:7",
    ),
    (
        "DELETE FROM t WHERE id NOT IN (SELECT id FROM aux.u)",
        &[],
        Target::Main,
        "1:1 2:2 3:3",
    ),
    (
        "UPDATE t SET x = (SELECT max(y) FROM aux.u) WHERE g = 'a'",
        &[],
        Target::Main,
        "1:90 2:90 3:90 4:4 5:5 6:6 7:7",
    ),
    (
        "UPDATE t SET x = x + 100 WHERE g IN (SELECT g FROM aux.u WHERE y < 25)",
        &[],
        Target::Main,
        "1:101 2:102 3:103 4:104 5:105 6:6 7:7",
    ),
    (
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM aux.u WHERE y = 30)",
        &[],
        Target::Main,
        "",
    ),
    // An EXISTS that finds nothing deletes nothing.
    (
        "DELETE FROM t WHERE EXISTS (SELECT 1 FROM aux.u WHERE y = 31)",
        &[],
        Target::Main,
        t_unchanged!(),
    ),
    (
        "DELETE FROM t WHERE id IN (SELECT id FROM aux.u) RETURNING id, x",
        &[],
        Target::Main,
        "1|1 2|2 3|3 / 4:4 5:5 6:6 7:7",
    ),
    // Two attached databases in one statement.
    (
        "DELETE FROM t WHERE id IN (SELECT id FROM aux.u) OR id IN (SELECT id FROM aux2.w)",
        &[],
        Target::Main,
        "5:5 7:7",
    ),
    // A TEMP target, unqualified and qualified.
    (
        "DELETE FROM tt WHERE id IN (SELECT id FROM aux.u WHERE g = 'b')",
        &[],
        Target::Temp,
        "1:1",
    ),
    (
        "UPDATE temp.tt SET x = (SELECT sum(y) FROM aux.u) WHERE id = 1",
        &[],
        Target::Temp,
        "1:150 2:2 3:3",
    ),
    // `x + 0` has no affinity and `s` is TEXT, so stock compares as TEXT:
    // the integers 4, 5 and 6 match '4', '5' and '6'.
    (
        "DELETE FROM t WHERE x + 0 IN (SELECT s FROM aux.u)",
        &[],
        Target::Main,
        "1:1 2:2 3:3 7:7",
    ),
    (
        "DELETE FROM t WHERE x + 0 NOT IN (SELECT s FROM aux.u)",
        &[],
        Target::Main,
        "4:4 5:5 6:6",
    ),
    // The subquery reading the target sees it before any row changes.
    (
        "UPDATE t SET x = (SELECT max(x) FROM t) + (SELECT max(y) FROM aux.u)",
        &[],
        Target::Main,
        "1:97 2:97 3:97 4:97 5:97 6:97 7:97",
    ),
    (
        "UPDATE t SET x = 0 WHERE x IN (SELECT y / 10 FROM aux.u) RETURNING id, x",
        &[],
        Target::Main,
        "1|0 2|0 3|0 / 1:0 2:0 3:0 4:4 5:5 6:6 7:7",
    ),
    // Parameters inside the inlined subqueries: numbered, anonymous (`?`
    // numbered in text order, SET before WHERE) and named.
    (
        "DELETE FROM t WHERE id IN (SELECT id FROM aux.u WHERE y > ?1)",
        &[25],
        Target::Main,
        "1:1 2:2 4:4 5:5 6:6 7:7",
    ),
    (
        "UPDATE t SET x = ? WHERE id IN (SELECT id FROM aux.u WHERE y > ?)",
        &[-5, 15],
        Target::Main,
        "1:1 2:-5 3:-5 4:4 5:5 6:6 7:7",
    ),
    (
        "UPDATE t SET x = :v WHERE g = (SELECT g FROM aux.u WHERE id = :i)",
        &[-7, 2],
        Target::Main,
        "1:1 2:2 3:3 4:-7 5:-7 6:6 7:7",
    ),
    // An attached target whose main subquery holds a parameter.
    (
        "UPDATE aux.u SET y = 0 WHERE id IN (SELECT id FROM main.t WHERE x > ?1)",
        &[1],
        Target::Attached,
        "1:10 2:0 3:0 9:90",
    ),
    (
        "DELETE FROM aux.u WHERE id NOT IN (SELECT id FROM t WHERE x < ?1)",
        &[3],
        Target::Attached,
        "1:10 2:20",
    ),
    (
        "UPDATE aux.u SET y = ?1 + (SELECT max(x) FROM main.t)",
        &[1000],
        Target::Attached,
        "1:1007 2:1007 3:1007 9:1007",
    ),
    // Controls: statements the base code already ran.
    (
        "UPDATE t SET x = -x WHERE id IN (SELECT u.id FROM aux.u JOIN k ON k.g = u.g)",
        &[],
        Target::Main,
        "1:-1 2:-2 3:-3 4:4 5:5 6:6 7:7",
    ),
    (
        "UPDATE t SET x = (SELECT count(*) FROM aux.u) + (SELECT count(*) FROM aux2.w) \
         WHERE id <= 2",
        &[],
        Target::Main,
        "1:7 2:7 3:3 4:4 5:5 6:6 7:7",
    ),
    (
        "UPDATE aux.u SET y = -1 WHERE id IN (SELECT id FROM main.t WHERE g = 'a')",
        &[],
        Target::Attached,
        "1:-1 2:-1 3:-1 9:90",
    ),
    (
        "DELETE FROM t WHERE g IN (SELECT g FROM k)",
        &[],
        Target::Main,
        "6:6 7:7",
    ),
    (
        "INSERT INTO t(id, g, x) SELECT id + 100, g, y FROM aux.u",
        &[],
        Target::Main,
        concat!(t_unchanged!(), " 101:10 102:20 103:30 109:90"),
    ),
    (
        "DELETE FROM t WHERE x > ?1",
        &[5],
        Target::Main,
        "1:1 2:2 3:3 4:4 5:5",
    ),
];

fn attach_sql(dir: &tempfile::TempDir, prefix: &str, file_backed: bool) -> [String; 2] {
    ["aux", "aux2"].map(|schema| {
        let path = if file_backed {
            let path = dir.path().join(format!("{prefix}_{schema}.db"));
            path.to_str().unwrap().to_owned()
        } else {
            ":memory:".to_owned()
        };
        format!("ATTACH '{path}' AS {schema}")
    })
}

async fn open_f(dir: &tempfile::TempDir, file_backed: bool) -> Connection {
    let attach = attach_sql(dir, "f", file_backed);
    let path = if file_backed {
        let path = dir.path().join("f.db");
        path.to_str().unwrap().to_owned()
    } else {
        ":memory:".to_owned()
    };
    let conn = Connection::open(&path).await.unwrap();
    for sql in &attach {
        conn.execute(sql).await.unwrap();
    }
    conn.execute_batch(SETUP).await.unwrap();
    let conn = if file_backed {
        conn.close().await.unwrap();
        let conn = Connection::open(&path).await.unwrap();
        for sql in &attach {
            conn.execute(sql).await.unwrap();
        }
        conn
    } else {
        conn
    };
    conn.execute_batch(SESSION).await.unwrap();
    conn
}

fn open_r(dir: &tempfile::TempDir, file_backed: bool) -> rusqlite::Connection {
    let attach = attach_sql(dir, "r", file_backed);
    let path = dir.path().join("r.db");
    let conn = if file_backed {
        rusqlite::Connection::open(&path).unwrap()
    } else {
        rusqlite::Connection::open_in_memory().unwrap()
    };
    for sql in &attach {
        conn.execute_batch(sql).unwrap();
    }
    conn.execute_batch(SETUP).unwrap();
    let conn = if file_backed {
        drop(conn);
        let conn = rusqlite::Connection::open(&path).unwrap();
        for sql in &attach {
            conn.execute_batch(sql).unwrap();
        }
        conn
    } else {
        conn
    };
    conn.execute_batch(SESSION).unwrap();
    conn
}

#[test]
fn main_dml_with_attached_subqueries_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for &(sql, params, target, stock_compact) in CASES {
            for file_backed in [false, true] {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let f = open_f(&dir, file_backed).await;
                    let r = open_r(&dir, file_backed);
                    let expected = stock(&r, sql, params, target);
                    assert_eq!(
                        expected.as_ref().map(Outcome::compact).as_deref(),
                        Ok(stock_compact),
                        "stock: {sql}"
                    );
                    let actual = fsqlite(&f, sql, params, target, prepared).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql} {params:?}: \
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
