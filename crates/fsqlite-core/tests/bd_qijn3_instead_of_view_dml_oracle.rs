//! bd-qijn3: DML on a view that an INSTEAD OF trigger handles diverged from
//! stock in four ways.
//!
//! - `changes()` kept the previous statement's count; stock counts no row a
//!   trigger handles, so it is 0 once the statement runs (a statement refused
//!   before it runs keeps the previous count, as a prepare error does).
//! - A WITH clause was dropped ("no such table: c"): the INSTEAD OF dispatch
//!   ran before the WITH materializer.
//! - `UPDATE ... FROM` ignored its FROM ("no such column: ks.k"). Stock reads
//!   every OLD row and its SET values in one SELECT before the first firing,
//!   and fires once per joined row.
//! - A correlated SET subquery without FROM was refused ("eval_join_expr:
//!   unsupported expression type: Subquery"). Stock computes each row's NEW
//!   image just before its trigger fires, so a correlated subquery sees
//!   earlier firings' writes while an uncorrelated one is evaluated once.
//!   An aggregate or window call in SET ran as a scalar instead of failing
//!   as stock's misuse, and an unknown SET column was an internal error.
//!
//! Each statement runs on a fresh database on stock (rusqlite's bundled
//! SQLite 3.54.1) and on fsqlite, in memory and file-backed after a reopen,
//! ad hoc and prepared. Its rows (or error) and the rows of the check query
//! (`changes()`, `total_changes()`, the base table and the trigger log, whose
//! order witnesses when each NEW image was computed) must match stock's.
//! Non-vacuity: each case names the log stock's triggers write, or stock's
//! error. The `control` case already matched.

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::ValueRef;

fn tag_bytes(kind: &str, bytes: &[u8]) -> String {
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("{kind}:{hex}")
}

fn tag_f(value: &SqliteValue) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => format!("int:{n}"),
        SqliteValue::Float(f) => format!("real:{f}"),
        SqliteValue::Text(text) => tag_bytes("text", text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

fn tag_r(value: ValueRef<'_>) -> String {
    match value {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(n) => format!("int:{n}"),
        ValueRef::Real(f) => format!("real:{f}"),
        ValueRef::Text(bytes) => tag_bytes("text", bytes),
        ValueRef::Blob(bytes) => tag_bytes("blob", bytes),
    }
}

/// Rows as sorted lists of tagged values, or an error's text.
type Outcome = Result<Vec<Vec<String>>, String>;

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
    let mut rows = run().map_err(|error| match error {
        // The message alone: rusqlite's text adds the SQL and the offset.
        rusqlite::Error::SqliteFailure(_, Some(message))
        | rusqlite::Error::SqlInputError { msg: message, .. } => message,
        other => other.to_string(),
    })?;
    rows.sort();
    Ok(rows)
}

/// fsqlite's rows, ad hoc (`false`) or through a prepared statement (`true`).
async fn fsqlite(conn: &Connection, sql: &str, prepared: bool) -> Outcome {
    let rows = if prepared {
        match conn.prepare(sql).await {
            Ok(statement) => statement.query_with_params(&[]).await,
            Err(error) => Err(error),
        }
    } else {
        conn.query_with_params(sql, &[]).await
    };
    let mut rows: Vec<Vec<String>> = rows
        .map_err(|error| error.to_string())?
        .iter()
        .map(|row| row.values().iter().map(tag_f).collect())
        .collect();
    rows.sort();
    Ok(rows)
}

/// `v` has INSTEAD OF INSERT, UPDATE and DELETE triggers that write `base`
/// and log each firing to `audit`; `nv` has none. The last statement leaves
/// `changes()` at 2.
const SETUP: &str = "CREATE TABLE base(id INTEGER PRIMARY KEY, name TEXT, qty INT DEFAULT 0); \
     INSERT INTO base VALUES (1, 'a', 5), (2, 'b', 7), (3, 'c', 9); \
     CREATE VIEW v AS SELECT id, name, qty * 2 AS dbl FROM base; \
     CREATE TABLE audit(m); \
     CREATE TRIGGER vi INSTEAD OF INSERT ON v BEGIN \
         INSERT INTO base(id, name, qty) VALUES (new.id, new.name, new.dbl / 2); \
         INSERT INTO audit VALUES ('i:' || new.id || new.name); \
     END; \
     CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN \
         UPDATE base SET name = new.name, qty = new.dbl / 2 WHERE id = old.id; \
         INSERT INTO audit VALUES \
             ('u:' || old.id || old.name || '>' || new.name || '/' || new.dbl); \
     END; \
     CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN \
         DELETE FROM base WHERE id = old.id; \
         INSERT INTO audit VALUES ('d:' || old.id); \
     END; \
     CREATE VIEW nv AS SELECT id, name FROM base; \
     CREATE TABLE ks(k); \
     INSERT INTO ks VALUES (2), (3);";

const CHECK: &str = "SELECT changes(), total_changes(), \
     (SELECT group_concat(id || name || qty, ',') FROM (SELECT * FROM base ORDER BY id)), \
     (SELECT group_concat(m, ' ') FROM (SELECT m FROM audit ORDER BY rowid))";

/// Each statement with a tagged value (the trigger log) or the error text
/// stock gives.
const CASES: &[(&str, &str)] = &[
    // changes() is 0 after each kind of view DML.
    ("INSERT INTO v VALUES (4, 'd', 22)", "text:693a3464"),
    (
        "UPDATE v SET name = 'B' WHERE id = 2",
        "text:753a32623e422f3134",
    ),
    ("DELETE FROM v WHERE id = 3", "text:643a33"),
    // A WITH clause, on each kind (an outer one beside the SELECT's own, a
    // CTE named like the view, and RETURNING).
    (
        "WITH c(x) AS (SELECT 2) UPDATE v SET name = 'w' WHERE id IN (SELECT x FROM c)",
        "text:753a32623e772f3134",
    ),
    (
        "WITH c(x) AS (SELECT 3) DELETE FROM v WHERE id = (SELECT x FROM c)",
        "text:643a33",
    ),
    (
        "WITH c(x) AS (SELECT 10) INSERT INTO v VALUES ((SELECT x FROM c), 'cv', 2)",
        "text:693a31306376",
    ),
    (
        "WITH c(x) AS (SELECT 11) INSERT INTO v SELECT x, 'cs', 4 FROM c",
        "text:693a31316373",
    ),
    (
        "WITH c(x) AS (SELECT 12) INSERT INTO v \
         WITH d(y) AS (SELECT x + 1 FROM c) SELECT y, 'cd', 6 FROM d",
        "text:693a31336364",
    ),
    (
        "WITH c(x) AS (VALUES (1), (3)) DELETE FROM v WHERE id IN (SELECT x FROM c) RETURNING *",
        "text:643a3120643a33",
    ),
    (
        "WITH v(a) AS (SELECT 2) UPDATE v SET name = 'sh' WHERE id IN (SELECT a FROM v)",
        "text:753a32623e73682f3134",
    ),
    // UPDATE ... FROM: one firing per joined row, every SET value read before
    // the first firing (an aggregate SET makes it one aggregate row).
    (
        "UPDATE v SET name = 'f' || ks.k FROM ks WHERE ks.k = v.id",
        "text:753a32623e66322f313420753a33633e66332f3138",
    ),
    (
        "WITH c(x, n) AS (VALUES (1, 'X'), (2, 'Y')) \
         UPDATE v SET name = c.n FROM c WHERE c.x = v.id",
        "text:753a31613e582f313020753a32623e592f3134",
    ),
    (
        "UPDATE v SET name = 'm' FROM ks AS a, ks AS b WHERE v.id = 1",
        "text:753a31613e6d2f313020753a31613e6d2f313020753a31613e6d2f313020753a31613e6d2f3130",
    ),
    (
        "UPDATE v SET name = 'r' || s.k FROM (SELECT k FROM ks) AS s WHERE s.k = v.id \
         RETURNING id, name, dbl",
        "text:753a32623e72322f313420753a33633e72332f3138",
    ),
    (
        "UPDATE v SET name = 'g' || max(ks.k) FROM ks WHERE v.id > 1",
        "text:753a32623e67332f3134",
    ),
    (
        "UPDATE v SET name = 'n' || (SELECT count(*) FROM audit) FROM ks WHERE ks.k = v.id",
        "text:753a32623e6e302f313420753a33633e6e302f3138",
    ),
    // SET subqueries without FROM: correlated ones per row, after earlier
    // firings; an uncorrelated one (scalar, IN or EXISTS) once, before the
    // first firing; row-value, alias and EXISTS forms.
    (
        "UPDATE v SET dbl = (SELECT max(k) FROM ks WHERE ks.k <> v.id) * 2 \
         WHERE id IN (SELECT k FROM ks)",
        "text:753a32623e622f3620753a33633e632f34",
    ),
    (
        "UPDATE v SET name = 'c' || (SELECT count(*) FROM audit WHERE m <> v.name)",
        "text:753a31613e63302f313020753a32623e63312f313420753a33633e63322f3138",
    ),
    (
        "UPDATE v SET name = (SELECT count(*) FROM audit) || '/' || \
         (SELECT count(*) FROM audit WHERE m <> v.name)",
        "text:753a31613e302f302f313020753a32623e302f312f313420753a33633e302f322f3138",
    ),
    (
        "UPDATE v SET name = 'i' || (1 IN (SELECT count(*) FROM audit)) || \
         (SELECT count(*) FROM audit WHERE m <> v.name)",
        "text:753a31613e6930302f313020753a32623e6930312f313420753a33633e6930322f3138",
    ),
    (
        "UPDATE v SET name = 'x' || EXISTS (SELECT 1 FROM audit) || \
         (SELECT count(*) FROM audit WHERE m <> v.name)",
        "text:753a31613e7830302f313020753a32623e7830312f313420753a33633e7830322f3138",
    ),
    (
        "UPDATE v SET (name, dbl) = (SELECT 'rv' || k, k * 2 FROM ks WHERE ks.k = v.id) \
         WHERE id > 1",
        "text:753a32623e7276322f3420753a33633e7276332f36",
    ),
    (
        "UPDATE v AS t SET name = (SELECT 'al' || count(*) FROM ks WHERE ks.k >= t.id)",
        "text:753a31613e616c322f313020753a32623e616c322f313420753a33633e616c312f3138",
    ),
    (
        "UPDATE v SET name = 'e' || EXISTS (SELECT 1 FROM ks WHERE ks.k = v.id) WHERE id < 3",
        "text:753a31613e65302f313020753a32623e65312f3134",
    ),
    (
        "UPDATE v SET name = 't' || total_changes()",
        "text:753a31613e74352f313020753a32623e74372f313420753a33633e74392f3138",
    ),
    // Refused before it runs, changes() untouched.
    (
        "UPDATE v SET name = max(id)",
        "misuse of aggregate function max()",
    ),
    (
        "UPDATE v SET name = max(id) + (SELECT 1)",
        "misuse of aggregate function max()",
    ),
    (
        "UPDATE v SET name = row_number() OVER ()",
        "misuse of window function row_number()",
    ),
    ("UPDATE v SET zz = (SELECT 1)", "no such column: zz"),
    // control: this already matched.
    (
        "UPDATE nv SET name = 'x'",
        "cannot modify nv because it is a view",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`. File-backed,
/// both are closed and reopened first, so both start with zero change counts
/// and fsqlite's view and triggers are the ones its schema reload rebuilds.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if file_backed {
        let path = dir.path().join("f.db");
        let path = path.to_str().unwrap();
        let f = Connection::open(path).await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        f.close().await.unwrap();
        let f = Connection::open(path).await.unwrap();
        let r_path = dir.path().join("r.db");
        rusqlite::Connection::open(&r_path)
            .unwrap()
            .execute_batch(SETUP)
            .unwrap();
        let r = rusqlite::Connection::open(&r_path).unwrap();
        (f, r)
    } else {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).unwrap();
        (f, r)
    }
}

#[test]
fn instead_of_view_dml_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for &(sql, needle) in CASES {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = (stock(&r, sql), stock(&r, CHECK));
                    // A reopened connection counts from zero, so the needle of
                    // the case that reads total_changes() holds in memory only.
                    let counts_from_zero = file_backed && sql.contains("total_changes()");
                    assert!(
                        counts_from_zero
                            || format!("{expected:?}").contains(&format!("\"{needle}\"")),
                        "stock: {sql} -> {expected:?} lacks {needle}"
                    );
                    let returned = fsqlite(&f, sql, prepared).await;
                    let actual = (returned, fsqlite(&f, CHECK, false).await);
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
