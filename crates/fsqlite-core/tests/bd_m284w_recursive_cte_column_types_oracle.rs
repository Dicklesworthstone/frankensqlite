//! bd-m284w: a recursive CTE's columns had no affinity and no collation, so
//! the consumer and the recursive arms compared them BINARY without affinity,
//! and the UNION's distinct set compared rows byte for byte. Stock types a
//! recursive CTE as any FROM subquery (`sqlite3SubqueryColumnTypes`): the
//! collation of the anchor's expression, the affinity of the anchor or of the
//! first later arm that has one, BLOB when another arm may produce the other
//! kind of value. The recursive arms read the CTE while it is typed: earlier
//! columns final, the column itself as it stands, later columns untyped. The
//! UNION compares rows with `multiSelectCollSeq`'s collations: per column, the
//! first arm (left to right) whose expression has one, a column reference
//! counting as BINARY.
//!
//! Each statement runs on stock (rusqlite's bundled SQLite 3.54.1) and on
//! fsqlite, in memory and file-backed, ad hoc and prepared; the rows must match
//! (as sorted multisets). Non-vacuity: each case names a value stock's answer
//! holds. The BINARY / untyped engine answered differently for the cases
//! marked `typed`; the ones marked `control` it already answered, and a fix
//! that typed too much (every column TEXT, later columns final, the anchor's
//! affinity kept past a disagreeing arm, the leftmost collation used for the
//! UNION when a literal leads) would fail them.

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

/// `n` is TEXT COLLATE NOCASE, `t` TEXT, `i` INTEGER, `r` REAL, `x` untyped.
const SETUP: &str = "CREATE TABLE b(g, n TEXT COLLATE NOCASE, t TEXT, i INTEGER, r REAL, x); \
     INSERT INTO b VALUES (1, 'abc', '5', 5, 5.0, '5'), (1, 'ABC', '7', 7, 7.5, 7), \
     (1, 'Abd', '08', 8, 8.0, x'35'), (1, 'abd', ' 9', 9, 9.0, NULL);";

/// Two levels of `b`'s column `col` as `c(k, s)`.
macro_rules! two_levels {
    ($col:literal, $consumer:literal) => {
        concat!(
            "WITH RECURSIVE c(k, s) AS (SELECT 1, ",
            $col,
            " FROM b UNION ALL SELECT k + 1, s FROM c WHERE k < 2) ",
            $consumer
        )
    };
}

/// Each statement with a tagged value stock's answer holds.
const CASES: &[(&str, &str)] = &[
    // typed: the anchor's NOCASE in the consumer (the streaming filter, a
    // join, IN, GROUP BY, DISTINCT, min / max, ORDER BY).
    (
        two_levels!("n", "SELECT count(*) FROM c WHERE s = 'ABC'"),
        "int:4",
    ),
    (
        two_levels!("n", "SELECT k, count(*) FROM c GROUP BY k, s"),
        "int:2",
    ),
    (
        two_levels!("n", "SELECT count(*) FROM (SELECT DISTINCT s FROM c)"),
        "int:2",
    ),
    (
        two_levels!("n", "SELECT count(DISTINCT s), min(s), max(s) FROM c"),
        "text:416264",
    ),
    (
        two_levels!(
            "n",
            "SELECT group_concat(s, ',') FROM (SELECT s FROM c ORDER BY s, k, s COLLATE BINARY)"
        ),
        "text:4142432c6162632c4142432c6162632c4162642c6162642c4162642c616264",
    ),
    (
        two_levels!("n", "SELECT count(*) FROM c WHERE s IN ('ABC', 'ABD')"),
        "int:8",
    ),
    (
        two_levels!(
            "n",
            "SELECT count(*) FROM c JOIN b ON c.s = b.t OR c.s = upper(b.n)"
        ),
        "int:16",
    ),
    // typed: an explicit COLLATE in the anchor.
    (
        "WITH RECURSIVE c(k, s) AS (SELECT 1, 'x' COLLATE NOCASE UNION ALL \
         SELECT k + 1, 'X' FROM c WHERE k < 2) SELECT k, s = 'X' FROM c",
        "int:1",
    ),
    // typed: the anchor's TEXT / INTEGER / REAL / CAST affinity in the consumer.
    (
        two_levels!(
            "t",
            "SELECT k, count(*) FROM c WHERE s = 5 OR s = 8 OR s = 9 GROUP BY k"
        ),
        "int:1",
    ),
    (
        two_levels!("t", "SELECT k, s FROM c WHERE s = 5 OR s = 7"),
        "text:35",
    ),
    (
        two_levels!(
            "i",
            "SELECT k, count(*) FROM c WHERE s = '5' OR s = '08' GROUP BY k"
        ),
        "int:2",
    ),
    (
        two_levels!("i", "SELECT count(*) FROM c WHERE s IN ('5', '08')"),
        "int:4",
    ),
    (
        two_levels!(
            "r",
            "SELECT k, count(*) FROM c WHERE s = '5' OR s = '7.5' GROUP BY k"
        ),
        "int:2",
    ),
    (
        two_levels!(
            "CAST(x AS TEXT)",
            "SELECT k, count(*) FROM c WHERE s = 5 OR s = 7 GROUP BY k"
        ),
        "int:3",
    ),
    // typed: a later arm donates the affinity the anchor (NULL) lacks.
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, NULL UNION ALL SELECT 1, t FROM b UNION ALL \
         SELECT k + 1, v FROM c WHERE k < 2) \
         SELECT k, count(*) FROM c WHERE v = 5 OR v = 8 GROUP BY k",
        "int:2",
    ),
    // typed: an earlier column is final when a later one reads it.
    (
        "WITH RECURSIVE c(k, a, b) AS (SELECT 1, t, NULL FROM b UNION ALL \
         SELECT k + 1, a, a FROM c WHERE k < 2) SELECT count(*) FROM c WHERE b = 5",
        "int:1",
    ),
    // typed: the recursive arm's own WHERE (statement and SUM consumer paths).
    (
        "WITH RECURSIVE c(k, s) AS (SELECT 1, n FROM b WHERE rowid = 1 UNION ALL \
         SELECT k + 1, s FROM c WHERE s = 'ABC' AND k < 3) SELECT count(*) FROM c",
        "int:3",
    ),
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, t FROM b UNION ALL \
         SELECT k + 1, v FROM c WHERE k < 3 AND v = 5) SELECT count(*) FROM c",
        "int:6",
    ),
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, t FROM b UNION ALL \
         SELECT k + 1, v FROM c WHERE k < 2 AND v = 5) SELECT sum(k) FROM c",
        "int:6",
    ),
    // typed: UNION dedup with the anchor's NOCASE: base rows, the seen set,
    // the SUM consumer and the ordered queue.
    (
        "WITH RECURSIVE c(s) AS (SELECT n FROM b UNION SELECT s FROM c) SELECT count(*) FROM c",
        "int:2",
    ),
    (
        "WITH RECURSIVE c(k, s) AS (SELECT 1, n FROM b UNION SELECT k, upper(s) FROM c) \
         SELECT count(*) FROM c",
        "int:2",
    ),
    (
        "WITH RECURSIVE c(k, s) AS (SELECT 1, 'abc' COLLATE NOCASE UNION \
         SELECT k, upper(s) FROM c) SELECT count(*) FROM c",
        "int:1",
    ),
    (
        "WITH RECURSIVE c(k, s) AS (SELECT 1, n FROM b UNION SELECT k, s FROM c) \
         SELECT sum(k) FROM c",
        "int:2",
    ),
    (
        "WITH RECURSIVE c(s) AS (SELECT n FROM b UNION SELECT s FROM c ORDER BY 1) \
         SELECT count(*) FROM c",
        "int:2",
    ),
    // typed + control: a literal anchor leaves the column BINARY, while the
    // UNION takes NOCASE from the next arm.
    (
        "WITH RECURSIVE c(s) AS (SELECT 'zzz' UNION SELECT n FROM b UNION SELECT s FROM c) \
         SELECT count(*), sum(s = 'ABC') FROM c",
        "int:3",
    ),
    // control: a column anchor without COLLATE makes the UNION BINARY.
    (
        "WITH RECURSIVE c(s) AS (SELECT t FROM b UNION SELECT n FROM b UNION SELECT s FROM c) \
         SELECT count(*) FROM c",
        "int:8",
    ),
    // control: a TEXT anchor demoted to BLOB by a numeric arm after it, and
    // by a numeric arm walked past before the donor.
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, t FROM b UNION ALL \
         SELECT k + 1, v + 0 FROM c WHERE k < 2) \
         SELECT k, count(*) FROM c WHERE v = 5 OR v = 8 OR v = 9 GROUP BY k",
        "int:3",
    ),
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, 5 UNION ALL \
         SELECT k + 1, CAST(v AS TEXT) FROM c WHERE k < 3) SELECT count(*) FROM c WHERE v = 5",
        "int:1",
    ),
    // control: a later column is untyped when an earlier one reads it.
    (
        "WITH RECURSIVE c(k, a, b) AS (SELECT 1, NULL, t FROM b UNION ALL \
         SELECT k + 1, b, b FROM c WHERE k < 2) SELECT count(*) FROM c WHERE a = 5",
        "int:0",
    ),
    // control: values keep their type; an untyped anchor; a join that
    // converts either way; the integer-series SUM fast path.
    (
        "WITH RECURSIVE c(k, v) AS (SELECT 1, t FROM b UNION ALL \
         SELECT k + 1, v + 0 FROM c WHERE k < 2) SELECT k, typeof(v), v FROM c",
        "text:696e7465676572",
    ),
    (
        two_levels!(
            "x",
            "SELECT k, count(*) FROM c WHERE s = 5 OR s = 7 GROUP BY k"
        ),
        "int:1",
    ),
    (
        two_levels!("t", "SELECT count(*) FROM c JOIN b ON c.s = b.i"),
        "int:8",
    ),
    (
        "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 100) \
         SELECT sum(x) FROM c",
        "int:5050",
    ),
];

#[test]
fn recursive_cte_columns_are_typed_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let mut diffs = Vec::new();
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (f, r) = if file_backed {
                (
                    Connection::open(dir.path().join("f.db").to_str().unwrap())
                        .await
                        .unwrap(),
                    rusqlite::Connection::open(dir.path().join("r.db")).unwrap(),
                )
            } else {
                (
                    Connection::open(":memory:").await.unwrap(),
                    rusqlite::Connection::open_in_memory().unwrap(),
                )
            };
            f.execute_batch(SETUP).await.unwrap();
            r.execute_batch(SETUP).unwrap();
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

/// `INSERT INTO sink WITH RECURSIVE ...` with a tagged value stock stores. The
/// streaming insert (GH#491) evaluates the arms itself. Every recursion has a
/// second bound, so a wrong comparison stores wrong rows and still ends.
const INSERTS: &[(&str, &str)] = &[
    // typed: INTEGER against a text bound, in the arm. Untyped, it ran on.
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, i FROM b WHERE rowid = 1 \
         UNION ALL SELECT k + 1, v + 1 FROM c WHERE v < '8' AND k < 20) SELECT k, v FROM c",
        "int:8",
    ),
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, r FROM b WHERE rowid = 1 \
         UNION ALL SELECT k + 1, v + 1 FROM c WHERE NOT v > '7' AND k < 20) SELECT k, v FROM c",
        "real:8",
    ),
    // typed: TEXT against a number. Untyped, it stopped at once.
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, t FROM b WHERE rowid = 1 \
         UNION ALL SELECT k + 1, v FROM c WHERE v = 5 AND k < 4) SELECT k, v FROM c",
        "int:4",
    ),
    // typed: NOCASE in the arm, and in the consumer.
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, n FROM b WHERE rowid = 1 \
         UNION ALL SELECT k + 1, v FROM c WHERE v = 'ABC' AND k < 3) SELECT k, v FROM c",
        "int:3",
    ),
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, n FROM b UNION ALL \
         SELECT k + 1, v FROM c WHERE k < 2) SELECT k, v FROM c WHERE v = 'ABD'",
        "text:616264",
    ),
    // control: untyped columns, more rows than one batch, a filter and a LIMIT.
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, 1 UNION ALL \
         SELECT k + 1, v + 2 FROM c WHERE k < 700) SELECT k, v FROM c WHERE v > 201",
        "int:1399",
    ),
    (
        "INSERT INTO sink WITH RECURSIVE c(k, v) AS (SELECT 1, '1' UNION ALL \
         SELECT k + 1, v || k FROM c WHERE v < 5 OR k < 9 LIMIT 5 OFFSET 2) SELECT k, v FROM c",
        "int:7",
    ),
];

#[test]
fn recursive_cte_inserts_store_the_rows_stock_stores() {
    asupersync::test_utils::run_test(|| async {
        let f = Connection::open(":memory:").await.unwrap();
        let r = rusqlite::Connection::open_in_memory().unwrap();
        f.execute_batch(SETUP).await.unwrap();
        r.execute_batch(SETUP).unwrap();
        f.execute("CREATE TABLE sink(k, v)").await.unwrap();
        r.execute_batch("CREATE TABLE sink(k, v)").unwrap();
        let stored = "SELECT k, v, changes() FROM sink";
        let mut diffs = Vec::new();
        for &(sql, needle) in INSERTS {
            r.execute_batch(sql).unwrap();
            let expected = stock(&r, stored);
            assert!(
                format!("{expected:?}").contains(&format!("\"{needle}\"")),
                "stock: {sql} -> {expected:?} lacks {needle}"
            );
            r.execute_batch("DELETE FROM sink").unwrap();
            for prepared in [false, true] {
                if prepared {
                    f.prepare(sql)
                        .await
                        .unwrap()
                        .execute_with_params(&[])
                        .await
                        .unwrap();
                } else {
                    f.execute(sql).await.unwrap();
                }
                let actual = fsqlite(&f, stored, false).await;
                if actual != expected {
                    diffs.push(format!(
                        "prepared={prepared} {sql}: fsqlite={actual:?}, stock={expected:?}"
                    ));
                }
                f.execute("DELETE FROM sink").await.unwrap();
            }
        }
        f.close().await.unwrap();
        assert!(
            diffs.is_empty(),
            "{} divergence(s):\n{}",
            diffs.len(),
            diffs.join("\n")
        );
    });
}
