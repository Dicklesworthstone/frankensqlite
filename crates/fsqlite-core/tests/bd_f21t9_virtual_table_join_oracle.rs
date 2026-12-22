//! bd-f21t9: a join that reads a virtual table was compiled by the VDBE join
//! codegen, which opens every source as a B-tree. A virtual table has none
//! (its root page is 0), so the statement failed with "OpenRead failed: could
//! not open storage cursor on root page 0". Every route to that codegen did
//! it: an ON join, a LIMIT or lookup join, a WHERE-joined lookup, the grouped
//! count/sum lane, the join under a GROUP BY or an aggregate, and the joins
//! inside scalar and IN subqueries, derived tables, views, CTEs and compound
//! arms. An uncorrelated IN subquery over one virtual table failed the same
//! way (the native IN probe scans a B-tree), and so did `UPDATE ... FROM` a
//! virtual table (its compiled program joins the FROM clause), and an UPDATE
//! or DELETE of a virtual table that joins it to a FROM source or in an IN
//! subquery. Stock reads a virtual table with VFilter/VNext in every one of
//! these plans.
//!
//! Each statement runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite, in memory and file-backed after a reopen (the virtual tables are
//! rebuilt from the file), ad hoc and prepared; the rows must match as sorted
//! multisets. A DML statement runs on a fresh database, and its RETURNING rows
//! and the table it leaves (with `changes()`) must match. Non-vacuity: each
//! case names a value stock's answer holds. The `control` cases already
//! matched in memory and in a file (a WHERE-joined or sorted top-N join of a
//! virtual table, a MATCH join, plain tables, correlated subqueries over one
//! virtual table, the compiled `UPDATE ... FROM` of a plain table): the new
//! routing must not break them. The file-backed run reopens the database, so
//! its virtual tables are the ones the schema reload rebuilds from the file.

#![cfg(all(feature = "ext-rtree", feature = "ext-fts5"))]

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
    let mut rows = run().map_err(|error| error.to_string())?;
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

/// `r` is an R-tree, `f` an FTS5 table, `t` and `u` plain tables, `vj` a view
/// over a join that reads `r`.
const SETUP: &str = "CREATE VIRTUAL TABLE r USING rtree(id, x0, x1); \
     INSERT INTO r VALUES (1, 0, 10), (2, 5, 15), (3, 20, 30); \
     CREATE VIRTUAL TABLE f USING fts5(body); \
     INSERT INTO f VALUES ('alpha beta'), ('beta gamma'); \
     CREATE TABLE t(k INTEGER PRIMARY KEY, lo, hi); \
     INSERT INTO t VALUES (1, 6, 7), (2, 25, 26); \
     CREATE TABLE u(k INTEGER PRIMARY KEY, v); \
     INSERT INTO u VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'); \
     CREATE VIEW vj AS SELECT t.k AS k, r.id AS id FROM t JOIN r ON r.x0 <= t.hi;";

/// Each query with a tagged value stock's answer holds.
const CASES: &[(&str, &str)] = &[
    // Joins the VDBE join codegen accepted.
    (
        "SELECT t.k, r.id FROM t JOIN r ON r.x0 <= t.hi AND r.x1 >= t.lo",
        "int:3",
    ),
    ("SELECT t.k, r.id FROM r JOIN t ON r.x0 <= t.hi", "int:3"),
    ("SELECT t.k, r.id FROM t LEFT JOIN r ON r.x0 > t.hi", "NULL"),
    (
        "SELECT r.id, t.k FROM r JOIN t ON t.k = r.id LIMIT 5",
        "int:2",
    ),
    ("SELECT t.k, r.id FROM r, t WHERE t.k = r.id", "int:2"),
    (
        "SELECT a.id, b.id FROM r a JOIN r b ON b.x0 <= a.x1 AND b.x1 >= a.x0 WHERE a.id < b.id",
        "int:2",
    ),
    // This one failed only in a file.
    (
        "SELECT t.k, r.id FROM t LEFT JOIN r ON r.id = t.k + 1",
        "int:3",
    ),
    (
        "SELECT t.k, f.rowid FROM t JOIN f ON f.rowid <= t.k",
        "int:2",
    ),
    // A WHERE term on the other table's column is not the virtual table's
    // constraint, wherever that table stands in the join.
    (
        "SELECT t.k, r.id FROM t JOIN r ON r.id <= t.k WHERE t.lo = 25",
        "int:2",
    ),
    (
        "SELECT t.k, r.id FROM r JOIN t ON r.id <= t.k WHERE t.lo = 25 AND r.x0 = 5",
        "int:2",
    ),
    (
        "SELECT a.id, b.id FROM r a JOIN r b ON b.id > a.id WHERE a.x0 = 5",
        "int:3",
    ),
    // A RIGHT or FULL join gives the first table NULL rows, which a WHERE term
    // on it removes after the join.
    (
        "SELECT r.id, t.k FROM r RIGHT JOIN t ON r.id = t.k WHERE r.x0 = 5",
        "int:2",
    ),
    (
        "SELECT r.id, t.k FROM r FULL JOIN t ON r.id = t.k WHERE r.x0 >= 5",
        "NULL",
    ),
    // Aggregates and GROUP BY over such a join.
    ("SELECT count(*) FROM t JOIN r ON r.x0 <= t.hi", "int:5"),
    (
        "SELECT max(r.id), min(t.k) FROM t JOIN r ON r.x0 <= t.hi",
        "int:3",
    ),
    // A virtual table joined to itself; a LEFT JOIN filtered on its NULL row.
    (
        "SELECT a.id, b.id FROM r a JOIN r b ON b.x0 > a.x0 AND b.x0 < a.x1",
        "int:2",
    ),
    (
        "SELECT t.k, r.id FROM t LEFT JOIN r ON r.x0 <= t.hi AND r.x1 >= t.lo \
         WHERE r.id IS NULL OR r.id > 1",
        "int:3",
    ),
    (
        "SELECT t.k, count(*), sum(r.x1) FROM t JOIN r ON r.id = t.k GROUP BY t.k",
        "real:15",
    ),
    (
        "SELECT r.id, count(*) FROM t JOIN r ON r.x0 <= t.hi GROUP BY r.id",
        "int:3",
    ),
    (
        "SELECT t.k, count(r.id) FROM t LEFT JOIN r ON r.x0 > t.hi GROUP BY t.k",
        "int:0",
    ),
    // The join inside a subquery, derived table, view, CTE or compound.
    (
        "SELECT (SELECT count(*) FROM t JOIN r ON r.x0 <= t.hi)",
        "int:5",
    ),
    (
        "SELECT u.k FROM u WHERE u.k IN (SELECT r.id FROM t JOIN r ON r.x0 <= t.hi)",
        "int:3",
    ),
    (
        "SELECT d.k, d.id FROM (SELECT t.k AS k, r.id AS id FROM t JOIN r ON r.x0 <= t.hi) AS d",
        "int:3",
    ),
    ("SELECT count(*), sum(id) FROM vj", "int:9"),
    (
        "WITH c AS (SELECT k, lo, hi FROM t) SELECT c.k, r.id FROM c JOIN r ON r.x0 <= c.hi",
        "int:3",
    ),
    (
        "WITH c AS (SELECT k FROM t) SELECT c.k, r.id FROM c LEFT JOIN r ON r.id = c.k + 1",
        "int:3",
    ),
    (
        "SELECT k FROM (SELECT t.k AS k FROM t JOIN r ON r.x0 <= t.hi UNION SELECT 9)",
        "int:9",
    ),
    (
        "SELECT t.k, r.id FROM t JOIN r ON r.x0 <= t.hi UNION ALL SELECT 0, 0",
        "int:0",
    ),
    // An uncorrelated IN subquery over one virtual table.
    (
        "SELECT u.k FROM u WHERE u.k IN (SELECT id FROM r WHERE x0 >= 5)",
        "int:3",
    ),
    (
        "SELECT u.k FROM u WHERE u.k NOT IN (SELECT id FROM r)",
        "int:4",
    ),
    // control: these already matched, in memory and in a file.
    (
        "SELECT t.k, r.id FROM t JOIN r ON r.x0 <= t.hi ORDER BY t.k, r.id LIMIT 2 OFFSET 1",
        "int:2",
    ),
    ("SELECT t.k, r.id FROM t, r WHERE r.id = t.k", "int:2"),
    (
        "SELECT u.k FROM u WHERE EXISTS \
         (SELECT 1 FROM t JOIN r ON r.x0 <= t.hi WHERE r.id = u.k)",
        "int:3",
    ),
    (
        "SELECT t.k, f.rowid FROM t JOIN f ON f.rowid = t.k WHERE f MATCH 'gamma'",
        "int:2",
    ),
    ("SELECT t.k, u.v FROM t JOIN u ON u.k = t.k", "text:62"),
    ("SELECT t.k, u.k FROM t JOIN u ON u.k <= t.k", "int:2"),
    (
        "SELECT u.k, (SELECT x1 FROM r WHERE r.id = u.k) FROM u",
        "real:30",
    ),
    (
        "SELECT u.k, EXISTS (SELECT 1 FROM r WHERE r.id = u.k) FROM u",
        "int:0",
    ),
    (
        "SELECT u.k FROM u WHERE EXISTS (SELECT 1 FROM r WHERE x0 > 15)",
        "int:4",
    ),
    (
        "SELECT u.k FROM u WHERE u.k = (SELECT id FROM r WHERE x0 = 5)",
        "int:2",
    ),
];

/// The table most DML cases leave, with the statement's `changes()`.
const U: &str = "SELECT changes(), k, v FROM u";
/// The rtree's coordinate sums, which a DML statement targeting it changes.
const R: &str = "SELECT changes(), count(*), sum(x0), sum(x1) FROM r";

/// Each DML or CREATE TABLE ... AS statement with the query that reads what it
/// leaves and a tagged value stock's RETURNING rows or that query hold.
const DML_CASES: &[(&str, &str, &str)] = &[
    // UPDATE ... FROM a virtual table: several rows, every row, one row, none.
    (
        "UPDATE u SET v = v || '!' FROM r WHERE r.id = u.k AND r.x0 >= 5 RETURNING u.k, v",
        U,
        "text:6321",
    ),
    (
        "UPDATE u SET v = r.x1 FROM r WHERE r.id = u.k RETURNING k, v",
        U,
        "real:30",
    ),
    (
        "UPDATE u SET v = 'z' FROM r WHERE r.id = u.k AND r.x0 = 20 RETURNING k",
        U,
        "text:7a",
    ),
    (
        "UPDATE u SET v = 'z' FROM r WHERE r.id = u.k AND r.x0 = 99 RETURNING k",
        U,
        "int:0",
    ),
    (
        "UPDATE u SET v = f.body FROM f WHERE f.rowid = u.k - 2 RETURNING k, v",
        U,
        "text:626574612067616d6d61",
    ),
    (
        "UPDATE u SET v = t.hi FROM t JOIN r ON r.id = t.k WHERE u.k = r.id + 1 RETURNING k, v",
        U,
        "int:26",
    ),
    ("UPDATE u SET v = 'w' FROM r WHERE r.id = u.k", U, "text:77"),
    // An IN, NOT IN or scalar subquery that reads a virtual table (alone, or
    // joined) in DELETE and UPDATE; a join in INSERT ... SELECT and in
    // CREATE TABLE ... AS.
    (
        "DELETE FROM u WHERE k IN \
         (SELECT r.id FROM t JOIN r ON r.x0 <= t.hi WHERE t.k = 2 AND r.id = 3) RETURNING k",
        U,
        "int:3",
    ),
    (
        "DELETE FROM u WHERE k IN (SELECT id FROM r WHERE x0 >= 5) RETURNING k",
        U,
        "int:3",
    ),
    (
        "UPDATE u SET v = 'q' WHERE k IN (SELECT id FROM r WHERE x0 >= 5) RETURNING k, v",
        U,
        "text:71",
    ),
    (
        "DELETE FROM u WHERE k NOT IN (SELECT id FROM r) RETURNING k",
        U,
        "int:4",
    ),
    (
        "UPDATE u SET v = (SELECT count(*) FROM t JOIN r ON r.x0 <= t.hi) WHERE k = 1 \
         RETURNING k, v",
        U,
        "int:5",
    ),
    (
        "DELETE FROM u WHERE k = (SELECT max(r.id) FROM t JOIN r ON r.x0 <= t.hi) RETURNING k",
        U,
        "int:3",
    ),
    (
        "INSERT INTO u(k, v) SELECT 10 + r.id, t.k FROM t JOIN r \
         ON r.x0 <= t.hi AND r.x1 >= t.lo RETURNING k, v",
        U,
        "int:13",
    ),
    (
        "CREATE TABLE c AS SELECT t.k AS k, r.id AS id FROM t JOIN r ON r.x0 <= t.hi",
        "SELECT count(*), sum(id) FROM c",
        "int:9",
    ),
    // The virtual table as the DML target: its new rows come from a SELECT
    // joining it to the FROM source (a table, or a derived table that joins
    // it again), and a DELETE's rows from an IN subquery that joins it.
    (
        "UPDATE r SET x1 = t.hi + 50 FROM t WHERE t.k = r.id",
        R,
        "real:163",
    ),
    (
        "UPDATE r SET x1 = 99 FROM (SELECT r3.id AS rid FROM r AS r3 JOIN t ON t.k = r3.id) AS s \
         WHERE s.rid = r.id",
        R,
        "real:228",
    ),
    (
        "DELETE FROM r WHERE id IN \
         (SELECT r2.id FROM t JOIN r AS r2 ON r2.x0 <= t.hi WHERE t.k = 1)",
        R,
        "real:30",
    ),
    // control: the compiled UPDATE ... FROM of a plain table.
    (
        "UPDATE u SET v = t.lo FROM t WHERE t.k = u.k RETURNING k, v",
        U,
        "int:25",
    ),
];

/// A stock connection and an fsqlite connection holding `SETUP`; a file-backed
/// fsqlite database is closed and reopened, so its virtual tables are rebuilt
/// from the file.
async fn open_pair(
    dir: &tempfile::TempDir,
    file_backed: bool,
) -> (Connection, rusqlite::Connection) {
    if !file_backed {
        let f = Connection::open(":memory:").await.unwrap();
        f.execute_batch(SETUP).await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        r.execute_batch(SETUP).unwrap();
        return (f, r);
    }
    let path = dir.path().join("f.db");
    let path = path.to_str().unwrap();
    let f = Connection::open(path).await.unwrap();
    f.execute_batch(SETUP).await.unwrap();
    f.close().await.unwrap();
    let f = Connection::open(path).await.unwrap();
    let r = rusqlite::Connection::open(dir.path().join("r.db")).unwrap();
    r.execute_batch(SETUP).unwrap();
    (f, r)
}

#[test]
fn virtual_table_joins_read_the_vtab_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = open_pair(&dir, file_backed).await;
            for &(sql, needle) in CASES {
                let expected = stock(&r, sql);
                assert!(
                    format!("{expected:?}").contains(&format!("\"{needle}\"")),
                    "stock: {sql} -> {expected:?} lacks {needle}"
                );
                for prepared in [false, true] {
                    let actual = fsqlite(&f, sql, prepared).await;
                    if actual != expected {
                        diffs.push(format!(
                            "file={file_backed} prepared={prepared} {sql}: \
                             fsqlite={actual:?}, stock={expected:?}"
                        ));
                    }
                }
            }
            f.close().await.unwrap();
        }
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}

#[test]
fn dml_reading_a_virtual_table_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            for &(sql, check, needle) in DML_CASES {
                for prepared in [false, true] {
                    let dir = tempfile::tempdir().unwrap();
                    let (f, r) = open_pair(&dir, file_backed).await;
                    let expected = (stock(&r, sql), stock(&r, check));
                    assert!(
                        format!("{expected:?}").contains(&format!("\"{needle}\"")),
                        "stock: {sql} -> {expected:?} lacks {needle}"
                    );
                    let returned = fsqlite(&f, sql, prepared).await;
                    let actual = (returned, fsqlite(&f, check, false).await);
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
