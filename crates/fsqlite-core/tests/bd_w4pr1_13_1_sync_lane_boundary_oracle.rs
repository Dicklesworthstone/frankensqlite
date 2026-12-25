#![recursion_limit = "512"]

//! bd-w4pr1.13.1: the interpreter runs `Next` and `Column` without awaiting
//! when the row is at hand, and falls back to the async path otherwise. This
//! keeper drives both sides of every boundary those lanes have and compares
//! each result with stock SQLite (rusqlite), file-backed and `:memory:`:
//!
//! - `Next` inside a leaf page and across leaf and interior boundaries, on
//!   multi-level trees, including scans that delete or update as they go;
//! - `Column` on payloads local to the leaf, local but longer than the
//!   layout prefix, and spilled to overflow pages, read in every order;
//! - the INTEGER PRIMARY KEY alias first, in the middle and absent;
//! - rows shorter than the table (ALTER TABLE ADD COLUMN defaults);
//! - index cursors, WITHOUT ROWID tables and records wider than 64 columns;
//! - rows that change between local and overflow storage.
//!
//! bd-w4pr1.13.4 added a `Column` lane that decodes a value from the leaf
//! page when it needs no heap, and leaves the rest to the copying lane. Its
//! boundaries are covered here as well:
//!
//! - text on both sides of the inline limit, with every column read twice
//!   per row, beside NULL, 0, 1, each integer width, reals and blobs;
//! - a file written by stock SQLite, whose records store a NULL in the
//!   rowid-alias slot, read and then mutated;
//! - rows one column short of the table that hold their own rowid in the
//!   alias slot (the shape old FrankenSQLite files have).
//!
//! bd-w4pr1.13 added a top-N preflight that compares a candidate's packed sort
//! key with the heap's worst row without decoding it; `ORDER BY ... LIMIT`
//! over every key class, ties, NULLS FIRST/LAST, NOCASE and BLOB keys (which
//! take the decoding path) are compared here too.
//!
//! A lane that skipped or repeated a cell at a page boundary, read a stale
//! row image, or mis-mapped a column past the rowid alias fails here.

use std::fmt::Write as _;

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

fn tag_f(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(n) => n.to_string(),
        SqliteValue::Float(f) => format!("{f:?}"),
        SqliteValue::Text(s) => format!("'{s}'"),
        SqliteValue::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

fn tag_r(v: &rusqlite::types::Value) -> String {
    match v {
        rusqlite::types::Value::Null => "NULL".to_owned(),
        rusqlite::types::Value::Integer(n) => n.to_string(),
        rusqlite::types::Value::Real(f) => format!("{f:?}"),
        rusqlite::types::Value::Text(s) => format!("'{s}'"),
        rusqlite::types::Value::Blob(b) => format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        ),
    }
}

async fn frank_rows(f: &Connection, sql: &str) -> Vec<Vec<String>> {
    match f.query(sql).await {
        Ok(rows) => rows
            .iter()
            .map(|r| r.values().iter().map(tag_f).collect())
            .collect(),
        Err(e) => vec![vec![format!("<ERR {e}>")]],
    }
}

fn stock_rows(r: &rusqlite::Connection, sql: &str) -> Vec<Vec<String>> {
    let mut st = match r.prepare(sql) {
        Ok(st) => st,
        Err(e) => return vec![vec![format!("<ERR {e}>")]],
    };
    let n = st.column_count();
    st.query_map([], |row| {
        Ok((0..n)
            .map(|i| tag_r(&row.get_unwrap::<_, rusqlite::types::Value>(i)))
            .collect())
    })
    .unwrap()
    .map(Result::unwrap)
    .collect()
}

const ROWS: i64 = 3000;
/// Longer than the 256-byte layout prefix, still local to a 4096-byte page.
const LONG_LOCAL: usize = 400;
/// Spills to overflow pages.
const OVERFLOW: usize = 6000;

/// TEXT for row `i`: short for most rows, long-but-local for every 10th, and
/// overflowing for every 97th.
fn text_for(i: i64) -> String {
    if i % 97 == 0 {
        format!("ov-{i}-{}", "y".repeat(OVERFLOW))
    } else if i % 10 == 0 {
        format!("ll-{i}-{}", "x".repeat(LONG_LOCAL))
    } else {
        format!("row-{i}")
    }
}

/// A literal for column `d`: NULL, a small blob, or an integer of each width.
fn mixed_for(i: i64) -> String {
    match i % 8 {
        0 => "NULL".to_owned(),
        1 => format!("X'{:04X}'", i & 0xFFFF),
        2 => "0".to_owned(),
        3 => "1".to_owned(),
        4 => (i % 100 - 50).to_string(),
        5 => (i * 40_000).to_string(),
        6 => (i * 5_000_000_000).to_string(),
        _ => "''".to_owned(),
    }
}

/// `INSERT` statements for `rows`, 100 rows per statement.
fn inserts(table: &str, rows: &[String]) -> String {
    let mut sql = String::new();
    for chunk in rows.chunks(100) {
        write!(sql, "INSERT INTO {table} VALUES {};", chunk.join(",")).unwrap();
    }
    sql
}

fn setup_sql() -> String {
    let mut sql = String::from(
        "CREATE TABLE t1(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, c REAL, d);\
         CREATE TABLE t2(a INTEGER, id INTEGER PRIMARY KEY, b TEXT, c);\
         CREATE TABLE t3(a, b, c);\
         CREATE TABLE t4(k1 INTEGER, k2 TEXT, v TEXT, w INTEGER, PRIMARY KEY(k2, k1)) WITHOUT ROWID;",
    );
    let wide_cols: Vec<String> = (0..70).map(|c| format!("c{c}")).collect();
    write!(sql, "CREATE TABLE t5({});", wide_cols.join(", ")).unwrap();

    let t1: Vec<String> = (1..=ROWS)
        .map(|i| {
            // c = 1.5 * i, written out so no float formatting is involved.
            format!(
                "({i}, {}, '{}', {}.{}, {})",
                (i * 7919) % 1000,
                text_for(i),
                i * 3 / 2,
                if i % 2 == 0 { 0 } else { 5 },
                mixed_for(i)
            )
        })
        .collect();
    let t2: Vec<String> = (1..=ROWS / 2)
        .map(|i| format!("({}, {}, '{}', {})", i % 13, i * 2, text_for(i), mixed_for(i)))
        .collect();
    let t3: Vec<String> = (1..=ROWS / 2)
        .map(|i| format!("({}, 'k-{}', '{}')", (i * 31) % ROWS + 1, i % 40, text_for(i * 3)))
        .collect();
    let t4: Vec<String> = (1..=ROWS / 3)
        .map(|i| format!("({i}, 'k-{}', '{}', {})", i % 25, text_for(i * 7), i * 3))
        .collect();
    let t5: Vec<String> = (1..=60_i64)
        .map(|i| {
            let cells: Vec<String> = (0..70_i64)
                .map(|c| match c {
                    0 => i.to_string(),
                    64 => format!("'{}'", text_for(i * 10)),
                    _ if (i + c) % 9 == 0 => "NULL".to_owned(),
                    _ if c % 3 == 0 => format!("'t{i}-{c}'"),
                    _ => (i * 100 + c).to_string(),
                })
                .collect();
            format!("({})", cells.join(", "))
        })
        .collect();

    sql.push_str("BEGIN;");
    sql.push_str(&inserts("t1", &t1));
    sql.push_str(&inserts("t2", &t2));
    sql.push_str(&inserts("t3", &t3));
    sql.push_str(&inserts("t4", &t4));
    sql.push_str(&inserts("t5", &t5));
    sql.push_str("COMMIT;");
    // Rows written before these ALTERs stay two columns short of the table.
    sql.push_str(
        "ALTER TABLE t2 ADD COLUMN e DEFAULT 'dflt';\
         ALTER TABLE t2 ADD COLUMN f INTEGER DEFAULT 7;\
         INSERT INTO t2 VALUES (3, 3001, 'new-1', 1.5, 'e1', 11), (4, 3003, 'new-2', NULL, NULL, 12);\
         CREATE INDEX t1_a ON t1(a);\
         CREATE INDEX t3_b ON t3(b);",
    );
    sql
}

const T1_QUERIES: [&str; 9] = [
    "SELECT count(*), sum(a), sum(length(b)), sum(c), count(d) FROM t1",
    "SELECT id, a, length(b), substr(b, 1, 8), c, typeof(d), hex(d) FROM t1 WHERE a > 900 ORDER BY id",
    "SELECT c, b, a, id FROM t1 WHERE id IN (1, 5, 10, 97, 194, 970, 2910, 3000) ORDER BY id",
    "SELECT id, length(b), d FROM t1 ORDER BY id LIMIT 400 OFFSET 2000",
    "SELECT a, count(*), min(id), max(id), sum(length(b)) FROM t1 GROUP BY a ORDER BY a",
    "SELECT id FROM t1 WHERE b LIKE 'row-12%' ORDER BY id",
    "SELECT rowid, id, a, d FROM t1 WHERE id BETWEEN 90 AND 100 ORDER BY rowid DESC",
    "SELECT d, c, id FROM t1 WHERE a = 77 ORDER BY id",
    "SELECT count(*), sum(t1.a), sum(length(t1.b)) FROM t3 JOIN t1 ON t1.id = t3.a",
];

const OTHER_QUERIES: [&str; 12] = [
    "SELECT a, id, b, c, e, f FROM t2 WHERE id % 50 = 0 OR id > 2990 ORDER BY id",
    "SELECT f, e, c, length(b), id, a FROM t2 ORDER BY id DESC LIMIT 60",
    "SELECT count(*), sum(id), sum(f), count(e), sum(length(b)), sum(a) FROM t2",
    "SELECT id, typeof(c), e FROM t2 WHERE a = 5 ORDER BY id",
    "SELECT rowid, a, b, length(c) FROM t3 WHERE a % 7 = 0 ORDER BY rowid",
    "SELECT b, count(*) FROM t3 WHERE b >= 'k-2' AND b < 'k-3' GROUP BY b ORDER BY b",
    "SELECT count(*), sum(a), sum(length(c)) FROM t3",
    "SELECT k1, k2, length(v), w FROM t4 ORDER BY k2, k1",
    "SELECT w, substr(v, 1, 10) FROM t4 WHERE k2 = 'k-17' ORDER BY k1",
    "SELECT sum(w), count(v), sum(length(v)), sum(k1) FROM t4",
    "SELECT c0, c1, c33, length(c64), c65, c69, c2, c63 FROM t5 ORDER BY c0",
    "SELECT sum(c69), sum(length(c64)), count(c1), count(c66) FROM t5",
];

/// Scans that write as they go, then rows that move between local and
/// overflow storage. The t1 queries run again after each step.
fn mutations() -> [String; 5] {
    [
        "UPDATE t1 SET a = a + 1, b = b || '!' WHERE id % 10 = 0".to_owned(),
        "DELETE FROM t1 WHERE id % 3 = 0".to_owned(),
        format!("UPDATE t1 SET b = '{}' WHERE id = 5", "z".repeat(OVERFLOW)),
        "UPDATE t1 SET b = 'tiny' WHERE id = 97".to_owned(),
        "DELETE FROM t2 WHERE id % 4 = 0; UPDATE t2 SET f = f + id WHERE a < 3".to_owned(),
    ]
}

async fn compare(
    label: &str,
    frank: &Connection,
    stock: &rusqlite::Connection,
    queries: &[&str],
    failures: &mut Vec<String>,
) {
    for query in queries {
        let (f, s) = (frank_rows(frank, query).await, stock_rows(stock, query));
        if f != s {
            let first = f
                .iter()
                .zip(&s)
                .position(|(a, b)| a != b)
                .unwrap_or_else(|| f.len().min(s.len()));
            let show = |rows: &[Vec<String>]| {
                rows.get(first).map_or_else(
                    || "<no row>".to_owned(),
                    |row| format!("{row:?}").chars().take(300).collect(),
                )
            };
            failures.push(format!(
                "{label}: `{query}`: {} rows vs SQLite {}; first difference at row {first}:\n  frank {}\n  stock {}",
                f.len(),
                s.len(),
                show(&f),
                show(&s)
            ));
        }
    }
}

async fn run_case(file_backed: bool, failures: &mut Vec<String>) {
    let mode = if file_backed { "file" } else { "memory" };
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("frank.db");
    let frank = if file_backed {
        Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open")
    } else {
        Connection::open(":memory:").await.expect("open")
    };
    let stock = rusqlite::Connection::open_in_memory().expect("stock open");
    let setup = setup_sql();
    frank.execute_batch(&setup).await.expect("frank setup");
    stock.execute_batch(&setup).expect("stock setup");
    let edge_setup = inline_edge_setup();
    frank.execute_batch(&edge_setup).await.expect("frank edge setup");
    stock.execute_batch(&edge_setup).expect("stock edge setup");

    compare(&format!("[{mode}] loaded"), &frank, &stock, &T1_QUERIES, failures).await;
    compare(&format!("[{mode}] loaded"), &frank, &stock, &OTHER_QUERIES, failures).await;
    compare(&format!("[{mode}] loaded"), &frank, &stock, &INLINE_EDGE_QUERIES, failures).await;
    compare(&format!("[{mode}] loaded"), &frank, &stock, &TOP_N_QUERIES, failures).await;
    compare(&format!("[{mode}] loaded"), &frank, &stock, &TYPED_AGG_QUERIES, failures).await;
    for (step, mutation) in mutations().iter().enumerate() {
        frank.execute_batch(mutation).await.expect("frank mutation");
        stock.execute_batch(mutation).expect("stock mutation");
        let label = format!("[{mode}] after mutation {step}");
        compare(&label, &frank, &stock, &T1_QUERIES, failures).await;
        compare(&label, &frank, &stock, &OTHER_QUERIES[..4], failures).await;
    }
    frank.close().await.expect("close");
}

/// Text on both sides of the 23-byte inline limit, each column read twice per
/// row, next to values of every class the in-place lane decodes.
const INLINE_EDGE_QUERIES: [&str; 4] = [
    "SELECT id, s, length(s), s || '|', n, r, n + 0, typeof(z) FROM edge ORDER BY id",
    "SELECT s, s, id, id, n, n FROM edge WHERE length(s) BETWEEN 22 AND 25 ORDER BY id",
    "SELECT count(*), sum(n), sum(r), sum(length(s)), count(z) FROM edge WHERE s >= 'a'",
    "SELECT z, r, n, s, id FROM edge WHERE id % 7 = 3 ORDER BY id DESC",
];

/// `ORDER BY ... LIMIT` over `edge`: the top-N preflight compares each
/// candidate's packed key with the heap's worst row without decoding it when
/// the key is TEXT under BINARY, an integer, a real or NULL, and decodes it
/// otherwise (BLOB keys, NOCASE, TEXT against a number). The first queries
/// are decided by ties (`s` repeats every 41 rows), where only a strict
/// "better than the worst row" admits a candidate.
const TOP_N_QUERIES: [&str; 13] = [
    "SELECT id, s FROM edge ORDER BY s DESC LIMIT 7",
    "SELECT id, s FROM edge ORDER BY s LIMIT 5 OFFSET 30",
    "SELECT count(*), sum(id) FROM (SELECT id FROM edge ORDER BY s DESC LIMIT 10)",
    "SELECT id, n FROM edge ORDER BY n LIMIT 9",
    "SELECT id, n FROM edge ORDER BY n DESC NULLS FIRST LIMIT 5",
    "SELECT id, n FROM edge ORDER BY n NULLS LAST LIMIT 6",
    "SELECT id, r FROM edge ORDER BY r DESC LIMIT 4",
    "SELECT id, z FROM edge ORDER BY z DESC LIMIT 3",
    "SELECT id, s FROM edge ORDER BY s COLLATE NOCASE DESC LIMIT 6",
    "SELECT id FROM edge ORDER BY coalesce(n, r, s) LIMIT 8",
    "SELECT id FROM edge ORDER BY coalesce(z, s, n) DESC LIMIT 8",
    "SELECT id, s, n FROM edge ORDER BY length(s) DESC, n, id DESC LIMIT 10",
    "SELECT id, s FROM edge ORDER BY s, r DESC LIMIT 12",
];

/// `sum`, `total`, `count` and `avg` over `edge`: a plain `AggStep` of the
/// built-in `sum`, `count(*)` or `count(X)` steps its accumulator's typed state
/// itself (bd-w4pr1.13). Integers of every width with NULLs, reals, numeric and
/// non-numeric text, blobs, an all-NULL input (`sum` NULL, `total` 0.0) and a
/// column that mixes classes from row to row, grouped and not.
const TYPED_AGG_QUERIES: [&str; 8] = [
    "SELECT sum(n), total(n), count(n), count(*), avg(n) FROM edge",
    "SELECT sum(r), total(r), sum(n + r), count(r) FROM edge",
    "SELECT sum(s), total(s), sum(z), count(z), count(s) FROM edge",
    "SELECT sum(CASE WHEN id % 3 = 0 THEN NULL END), total(CASE WHEN id < 0 THEN 1 END), \
     count(CASE WHEN id < 0 THEN 1 END) FROM edge",
    "SELECT id % 7, count(*), count(n), sum(n), sum(r), total(n) FROM edge GROUP BY 1 ORDER BY 1",
    "SELECT sum(id), count(*), sum(length(s)) FROM edge WHERE n IS NULL",
    "SELECT sum('12' || id), sum(' 7 '), sum('1e3'), sum(id || 'x') FROM edge",
    "SELECT sum(CASE WHEN id % 2 THEN n ELSE r END), sum(CASE WHEN id % 5 = 0 THEN z ELSE id END) \
     FROM edge",
];

fn inline_edge_setup() -> String {
    let rows: Vec<String> = (1..=600_i64)
        .map(|i| {
            // Lengths 0..=40 cycle through the inline limit; `n` cycles
            // through NULL, 0, 1 and every integer width, both signs. The
            // 8-byte values stay small enough that `sum(n)` does not overflow.
            let len = usize::try_from(i % 41).unwrap();
            let n = match i % 9 {
                0 => "NULL".to_owned(),
                1 => "0".to_owned(),
                2 => "1".to_owned(),
                3 => "-1".to_owned(),
                4 => (i * 100).to_string(),
                5 => (-i * 40_000).to_string(),
                6 => (i * 3_000_000).to_string(),
                7 => (-i * 5_000_000_000).to_string(),
                _ => (150_000_000_000_000 + i).to_string(),
            };
            let z = if i % 5 == 0 { "X'00FF'" } else { "NULL" };
            format!(
                "({i}, '{}', {n}, {}.25, {z})",
                "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJ"[..len].to_owned(),
                i - 300
            )
        })
        .collect();
    format!(
        "CREATE TABLE edge(id INTEGER PRIMARY KEY, s TEXT, n INTEGER, r REAL, z);BEGIN;{}COMMIT;",
        inserts("edge", &rows)
    )
}

/// Rows of a rowid-alias table that are one column short of the table and
/// hold their own rowid in the alias slot: the shape old FrankenSQLite files
/// have after ALTER TABLE ADD COLUMN. Built with stock through
/// `writable_schema`, since no current writer produces it.
const LEGACY_QUERIES: [&str; 4] = [
    "SELECT a, id, b, c FROM legacy ORDER BY id",
    "SELECT b, a FROM legacy WHERE id IN (1, 7, 200) ORDER BY id",
    "SELECT count(*), sum(id), sum(a), count(b), count(c) FROM legacy",
    "SELECT id, b FROM legacy WHERE a % 5 = 2 ORDER BY id DESC",
];

fn legacy_setup(stock: &rusqlite::Connection) {
    let rows: Vec<String> = (1..=200_i64)
        .map(|i| format!("({}, {i}, 'b-{i}')", i * 3))
        .collect();
    stock
        .execute_batch(&format!(
            "CREATE TABLE legacy(a INTEGER, id INTEGER, b TEXT);BEGIN;{}COMMIT;\
             PRAGMA writable_schema=ON;\
             UPDATE sqlite_master \
                SET sql='CREATE TABLE legacy(a INTEGER, id INTEGER PRIMARY KEY, b TEXT, c TEXT)' \
              WHERE name='legacy';\
             PRAGMA writable_schema=OFF;",
            inserts("legacy", &rows)
        ))
        .expect("legacy setup");
}

/// A file written by stock SQLite, which stores a NULL in the rowid-alias
/// slot of every record, read and then mutated by FrankenSQLite. Stock runs
/// the same statements on its own copy of the file.
async fn run_stock_written_case(failures: &mut Vec<String>) {
    let dir = tempfile::tempdir().expect("temp dir");
    let seed = dir.path().join("seed.db");
    {
        let writer = rusqlite::Connection::open(&seed).expect("stock seed open");
        writer.execute_batch(&setup_sql()).expect("stock seed setup");
        writer
            .execute_batch(&inline_edge_setup())
            .expect("stock seed edge setup");
        legacy_setup(&writer);
    }
    let frank_path = dir.path().join("frank.db");
    let stock_path = dir.path().join("stock.db");
    std::fs::copy(&seed, &frank_path).expect("copy seed for frank");
    std::fs::copy(&seed, &stock_path).expect("copy seed for stock");

    let frank = Connection::open(frank_path.to_str().expect("utf-8 path"))
        .await
        .expect("open stock-written file");
    let stock = rusqlite::Connection::open(&stock_path).expect("stock open");

    let label = "[stock-written file] loaded";
    compare(label, &frank, &stock, &T1_QUERIES, failures).await;
    compare(label, &frank, &stock, &OTHER_QUERIES, failures).await;
    compare(label, &frank, &stock, &INLINE_EDGE_QUERIES, failures).await;
    compare(label, &frank, &stock, &TOP_N_QUERIES, failures).await;
    compare(label, &frank, &stock, &TYPED_AGG_QUERIES, failures).await;
    compare(label, &frank, &stock, &LEGACY_QUERIES, failures).await;
    for (step, mutation) in mutations().iter().enumerate() {
        frank.execute_batch(mutation).await.expect("frank mutation");
        stock.execute_batch(mutation).expect("stock mutation");
        let label = format!("[stock-written file] after mutation {step}");
        compare(&label, &frank, &stock, &T1_QUERIES, failures).await;
        compare(&label, &frank, &stock, &OTHER_QUERIES[..4], failures).await;
    }
    frank.close().await.expect("close");
}

#[test]
fn scans_and_column_reads_match_sqlite_on_both_sides_of_every_sync_lane_boundary() {
    asupersync::test_utils::run_test(|| async {
        let mut failures = Vec::new();
        for file_backed in [true, false] {
            run_case(file_backed, &mut failures).await;
        }
        run_stock_written_case(&mut failures).await;
        assert!(
            failures.is_empty(),
            "{} queries differ from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-w4pr1.13.8 lever G2: `Column` on a sorter cursor runs on the
/// synchronous lane. On a file database under strict mode each GROUP BY below
/// runs its sorter program (including descending `ORDER BY` over the grouping
/// key, promoted onto the substrate by `bd-vbqub` / `d5ae43248`, and an ordinal
/// `ORDER BY 1` over an expression key). Groups under a collation exercise
/// strict `group_by_fallback` refusal on the same connection (`bd-gqns8`). The
/// queries read sorter key and non-key columns over NULL, INTEGER, REAL, TEXT
/// and BLOB keys and several key columns, on rows that change from one sorter
/// row to the next (a lane that kept a previous row's decoded column, or read a
/// non-key column from the key prefix, fails here).
const SORTER_COLUMN_QUERIES: [&str; 13] = [
    "SELECT k, count(*) FROM g GROUP BY k HAVING count(*) > 1 ORDER BY k",
    "SELECT k, count(*) FROM g GROUP BY k HAVING count(*) + 0 > 1 ORDER BY k",
    "SELECT k, count(*), sum(n), min(r), max(r) FROM g GROUP BY k ORDER BY k",
    "SELECT k, n, count(*) FROM g GROUP BY k, n ORDER BY k, n",
    "SELECT b, count(*), sum(n) FROM g GROUP BY b ORDER BY b",
    "SELECT r, count(*) FROM g GROUP BY r ORDER BY r",
    "SELECT k, count(*) FROM g WHERE n > 40 GROUP BY k ORDER BY k",
    "SELECT k, n, count(*), sum(r), max(b), min(id) FROM g GROUP BY k, n ORDER BY k, n",
    "SELECT b, k, min(n), max(r), count(r) FROM g GROUP BY b, k ORDER BY b, k",
    "SELECT n, min(k), max(k), total(r) FROM g GROUP BY n ORDER BY n",
    "SELECT n, count(*), sum(length(s)), max(s) FROM g GROUP BY n ORDER BY n DESC",
    "SELECT n % 7, count(DISTINCT k), sum(DISTINCT n), avg(r) FROM g GROUP BY n % 7 ORDER BY 1",
    "SELECT typeof(k), count(*), min(k), max(k) FROM g GROUP BY typeof(k) ORDER BY 1",
];

/// GROUP BY shapes that strict mode still refuses on the same file (groups
/// under the NOCASE collation of `s`, and grouped derived tables): they do not
/// run the sorter program, so they are compared with strict mode off, as plain
/// answers. (The key `s` itself is left out: on main it prints the first row's
/// spelling of a group where stock prints the last row's, a divergence of the
/// grouped evaluator reported on bd-w4pr1.13.8.)
const SORTER_REFUSED_IN_STRICT_QUERIES: [&str; 4] = [
    "SELECT count(*), sum(n) FROM g GROUP BY s",
    "SELECT k, count(*) FROM g GROUP BY k, s",
    "SELECT count(*), sum(c) FROM (SELECT n, count(*) c FROM g GROUP BY n)",
    "SELECT count(*), sum(c) FROM (SELECT k, s, count(*) c FROM g GROUP BY k, s)",
];

fn sorter_column_setup() -> String {
    let mut rows = Vec::new();
    for i in 0..1500_i64 {
        let k = match i % 9 {
            0 => "NULL".to_owned(),
            1 => format!("{}", i % 13),
            2 => format!("{}.5", i % 11),
            3 => format!("'{}'", i % 13),
            4 => format!("x'{:02x}'", i % 7),
            5 => format!("{}", -(i % 5)),
            6 => "9223372036854775807".to_owned(),
            _ => format!("'k-{}'", i % 17),
        };
        let s = match i % 4 {
            0 => format!("'Name-{}'", i % 23),
            1 => format!("'name-{}'", i % 23),
            2 => "NULL".to_owned(),
            _ => format!("'NAME-{}'", i % 19),
        };
        let r = if i % 6 == 0 {
            "NULL".to_owned()
        } else {
            format!("{}.25", i % 31)
        };
        let b = if i % 5 == 0 {
            "NULL".to_owned()
        } else {
            format!("x'{:04x}'", i % 29)
        };
        rows.push(format!("({i}, {k}, {}, {r}, {s}, {b})", i % 61));
    }
    format!(
        "CREATE TABLE g(id INTEGER PRIMARY KEY, k, n INTEGER, r REAL, s TEXT COLLATE NOCASE, b BLOB);
         INSERT INTO g VALUES {};",
        rows.join(", ")
    )
}

#[test]
fn sorter_column_reads_match_sqlite_on_a_strict_file_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("sorter.db");
        let frank = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open");
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        let setup = sorter_column_setup();
        frank.execute_batch(&setup).await.expect("frank setup");
        stock.execute_batch(&setup).expect("stock setup");
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .expect("strict");
        for refused_sql in &SORTER_REFUSED_IN_STRICT_QUERIES[..2] {
            let error = frank
                .query(refused_sql)
                .await
                .expect_err("groups under a collation must hit grouped fallback");
            assert!(
                error
                    .to_string()
                    .contains("decision_reason=group_by_fallback"),
                "{refused_sql}: {error}"
            );
        }
        let mut failures = Vec::new();
        compare(
            "[strict file] sorter",
            &frank,
            &stock,
            &SORTER_COLUMN_QUERIES,
            &mut failures,
        )
        .await;
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = OFF;")
            .await
            .expect("strict off");
        compare(
            "[file] grouped",
            &frank,
            &stock,
            &SORTER_REFUSED_IN_STRICT_QUERIES,
            &mut failures,
        )
        .await;
        frank.close().await.expect("close");
        assert!(
            failures.is_empty(),
            "{} queries differ from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-w4pr1.13.8 lever G3: a sorter whose records repeat keeps one row and a
/// count per distinct record once it holds 4,096 records. The 20,000 rows of
/// `r` take every sorter below past that first check. Columns, by the path
/// they drive:
/// - `a` (37 groups), `t` (TEXT), `bk` (BLOB), `n` (with NULLs): runs kept;
/// - `k1` turns REAL (3.0) at row 6,001 and `k2` holds -0.0 and 0.0 at rows
///   7,001 and 7,002, after the runs started: they must give way, so 3.0 sorts
///   among the 3s and `sum(k1)` of that group is REAL (a collapse by value
///   prints 4,001 INTEGER 3s and an INTEGER sum);
/// - `p` is a function of `a` for 6,000 rows and then varies: a record
///   `(a, p)` repeats its key in other bytes, so `ORDER BY a` and
///   `group_concat(p)` keep each group's insertion order (a collapse by key
///   alone repeats the first `p`);
/// - `q` has ten values for 8,000 rows and is then unique (the runs turn back
///   into rows at the 16,384 check), `u` is unique at first (declined at
///   4,096), `c` is REAL (never collected);
/// - `s` is NOCASE (a collation: never collected); only its group count is
///   compared, since which spelling a group prints is bd-ukvhn's divergence.
///
/// On the strict file database each query of the first list runs its sorter
/// program; the second list holds shapes strict mode refuses there, compared
/// with strict mode off. Then CREATE INDEX over duplicated values, a CREATE
/// UNIQUE INDEX that must fail, and the index contents.
const SORTER_RUNS_SETUP: &str = "
    CREATE TABLE r(id INTEGER PRIMARY KEY, a INTEGER, k1, k2, t TEXT, bk BLOB, p, q, n, u,
                   c REAL, s TEXT COLLATE NOCASE);
    WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < 20000)
    INSERT INTO r SELECT i,
      i % 37,
      CASE WHEN i = 6001 THEN 3.0 ELSE i % 5 END,
      CASE WHEN i = 7001 THEN -0.0 WHEN i = 7002 THEN 0.0 ELSE i % 3 END,
      'v' || (i % 23),
      CAST('b' || (i % 11) AS BLOB),
      CASE WHEN i <= 6000 THEN (i % 37) * 10 ELSE i END,
      CASE WHEN i <= 8000 THEN i % 10 ELSE i END,
      CASE WHEN i % 7 = 0 THEN NULL ELSE i % 3 END,
      i % 9000,
      (i % 37) * 0.5,
      CASE i % 3 WHEN 0 THEN 'Name' || (i % 5) WHEN 1 THEN 'name' || (i % 5)
                 ELSE 'NAME' || (i % 5) END
    FROM seq;";

const SORTER_RUNS_QUERIES: [&str; 32] = [
    "SELECT a, count(*) FROM r GROUP BY a HAVING count(*) > 1 ORDER BY a",
    "SELECT a, count(*) FROM r GROUP BY a HAVING count(*) + 0 > 1 ORDER BY a",
    "SELECT a, count(*), min(a), max(a), sum(a) FROM r GROUP BY a ORDER BY a",
    "SELECT k1, count(*) FROM r GROUP BY k1 ORDER BY k1",
    "SELECT k1, count(*), sum(k1), max(k1) FROM r GROUP BY k1 ORDER BY k1",
    "SELECT k2, count(*), sum(k2), min(k2) FROM r GROUP BY k2 ORDER BY k2",
    "SELECT t, count(*) FROM r GROUP BY t ORDER BY t",
    "SELECT bk, count(*) FROM r GROUP BY bk ORDER BY bk",
    "SELECT a, group_concat(p) FROM r GROUP BY a ORDER BY a",
    "SELECT a, sum(p), count(p), min(p), max(p) FROM r GROUP BY a ORDER BY a",
    "SELECT q, count(*) FROM r GROUP BY q ORDER BY q",
    "SELECT n, count(*) FROM r GROUP BY n ORDER BY n",
    "SELECT a, t, count(*) FROM r GROUP BY a, t ORDER BY a, t",
    "SELECT n, a, count(*) FROM r GROUP BY n, a ORDER BY n, a",
    "SELECT c, count(*) FROM r GROUP BY c ORDER BY c",
    "SELECT u, count(*) FROM r GROUP BY u ORDER BY u",
    "SELECT a FROM r ORDER BY a",
    "SELECT a FROM r ORDER BY a DESC",
    "SELECT a, id FROM r ORDER BY a",
    "SELECT a, p FROM r ORDER BY a",
    "SELECT n, a FROM r ORDER BY n, a",
    "SELECT k1 FROM r ORDER BY k1",
    "SELECT k2 FROM r ORDER BY k2",
    "SELECT k1, k2 FROM r ORDER BY k1, k2",
    "SELECT q FROM r ORDER BY q",
    "SELECT bk, t FROM r ORDER BY bk, t",
    "SELECT DISTINCT a FROM r ORDER BY a",
    "SELECT DISTINCT t, n FROM r ORDER BY t, n",
    "SELECT t, count(*), min(t), max(t) FROM r WHERE a > 3 GROUP BY t ORDER BY t",
    "SELECT a, count(*) FROM r GROUP BY a ORDER BY a DESC",
    "SELECT a % 5, count(*) FROM r GROUP BY a % 5 ORDER BY 1",
    "SELECT k1, count(*), typeof(k1) FROM r GROUP BY k1 ORDER BY k1",
];

const SORTER_RUNS_REFUSED_IN_STRICT_QUERIES: [&str; 5] = [
    "SELECT count(*), sum(p) FROM r GROUP BY s",
    "SELECT a, count(*) FROM r GROUP BY a, s",
    "SELECT count(*), sum(c2) FROM (SELECT a, count(*) c2 FROM r GROUP BY a)",
    "SELECT count(*) FROM (SELECT s FROM r GROUP BY s)",
    "SELECT count(*) FROM (SELECT DISTINCT s FROM r)",
];

/// Read after the indexes are built: the index entries in their order, a
/// count through each index, and the integrity check.
const SORTER_RUNS_INDEX_QUERIES: [&str; 5] = [
    "SELECT a, id FROM r INDEXED BY r_a WHERE a BETWEEN 3 AND 9 ORDER BY a, id",
    "SELECT t, k1, id FROM r INDEXED BY r_t_k1 WHERE t >= 'v1' ORDER BY t, k1, id",
    "SELECT count(*) FROM r INDEXED BY r_a WHERE a = 5",
    "SELECT name FROM sqlite_master WHERE type = 'index' ORDER BY name",
    "PRAGMA integrity_check",
];

#[test]
fn sorter_runs_match_sqlite_on_a_strict_file_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("runs.db");
        let frank = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open");
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        frank
            .execute_batch(SORTER_RUNS_SETUP)
            .await
            .expect("frank setup");
        stock.execute_batch(SORTER_RUNS_SETUP).expect("stock setup");
        let mut failures = Vec::new();
        compare(
            "[file] runs setup",
            &frank,
            &stock,
            &["SELECT count(*), sum(a), total(k1), sum(p), sum(q), sum(length(s)) FROM r"],
            &mut failures,
        )
        .await;
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .expect("strict");
        for refused_sql in &SORTER_RUNS_REFUSED_IN_STRICT_QUERIES[..2] {
            let error = frank
                .query(refused_sql)
                .await
                .expect_err("groups under a collation must hit grouped fallback");
            assert!(
                error
                    .to_string()
                    .contains("decision_reason=group_by_fallback"),
                "{refused_sql}: {error}"
            );
        }
        compare(
            "[strict file] runs",
            &frank,
            &stock,
            &SORTER_RUNS_QUERIES,
            &mut failures,
        )
        .await;
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = OFF;")
            .await
            .expect("strict off");
        compare(
            "[file] runs, refused in strict",
            &frank,
            &stock,
            &SORTER_RUNS_REFUSED_IN_STRICT_QUERIES,
            &mut failures,
        )
        .await;
        for ddl in [
            "CREATE INDEX r_a ON r(a)",
            "CREATE INDEX r_t_k1 ON r(t, k1)",
        ] {
            frank.execute(ddl).await.expect("frank index");
            stock.execute_batch(ddl).expect("stock index");
        }
        let unique = "CREATE UNIQUE INDEX r_a_unique ON r(a)";
        assert!(
            frank.execute(unique).await.is_err() && stock.execute_batch(unique).is_err(),
            "a UNIQUE index over duplicated values must fail on both"
        );
        compare(
            "[file] runs, indexes",
            &frank,
            &stock,
            &SORTER_RUNS_INDEX_QUERIES,
            &mut failures,
        )
        .await;
        frank.close().await.expect("close");
        assert!(
            failures.is_empty(),
            "{} queries differ from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}

/// bd-w4pr1.13.8 lever H1: a GROUP BY over a table scan aggregates each row
/// into its group through a hash table and sorts the groups. 30,000 rows of
/// `h`, by the case each column drives:
/// - `k` (23 groups, scattered over the table), `id % 10000` (10,000 groups:
///   the table stops at its first check and the sorted plan reads the table
///   again), `d` (ten keys for 3,000 rows, then a new key every row: a later
///   check stops it), expression keys and two-column keys; no ORDER BY, so the
///   output order is the sorter's, which a hash table's order would break;
/// - `t` TEXT, `b` BLOB, `r` REAL with NULLs and 0.0, `x` mixing NULL,
///   INTEGER 0-3, TEXT '1' (a group apart from 1), REAL 2.5, a BLOB and TEXT;
///   `m` spells its keys 3 and 3.0, and 0 and -0.0, in one group each, whose
///   first row is a REAL: the group prints that spelling (bd-36aed);
/// - `r` summed and averaged in insertion order (a REAL sum depends on it);
/// - `big` overflows an INTEGER sum in group 5 only: the whole statement fails
///   as stock's does, and a LIMIT that stops before group 5 returns its rows
///   without the error (a table that finalized every group at once, or failed
///   while stepping, would not);
/// - DISTINCT, LIMIT / OFFSET, a WHERE, an empty input, min / max of NOCASE and
///   RTRIM columns.
///
/// On the strict file database every statement of the first list runs the
/// program, and the first is checked to hash-group. The second list holds the
/// shapes that keep the sorted plan or another route (NOCASE and RTRIM keys,
/// FILTER, HAVING, group_concat, derived tables, a DESC order, random() in the
/// WHERE), compared with strict off.
const HASH_GROUP_SETUP: &str = "
    CREATE TABLE h(id INTEGER PRIMARY KEY, k INTEGER, r REAL, t TEXT, b BLOB, x, big INTEGER,
                   s TEXT COLLATE NOCASE, rt TEXT COLLATE RTRIM, m, d INTEGER);
    WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM seq WHERE i < 30000)
    INSERT INTO h SELECT i,
      (i * 7919) % 23,
      CASE WHEN i % 17 = 0 THEN NULL ELSE (i % 13) * 0.5 END,
      'w' || (i % 29),
      CAST('b' || (i % 5) AS BLOB),
      CASE i % 6 WHEN 0 THEN NULL WHEN 1 THEN i % 4 WHEN 2 THEN '1' WHEN 3 THEN 2.5
                 WHEN 4 THEN CAST('z' AS BLOB) ELSE 'x' || (i % 3) END,
      CASE WHEN (i * 7919) % 23 = 5 THEN 4611686018427387904 ELSE i END,
      CASE i % 3 WHEN 0 THEN 'Ab' || (i % 4) WHEN 1 THEN 'ab' || (i % 4)
                 ELSE 'AB' || (i % 4) END,
      'r' || (i % 4) || substr('   ', 1, i % 3),
      CASE i % 8 WHEN 1 THEN 3.0 WHEN 2 THEN -0.0 WHEN 5 THEN 3 WHEN 6 THEN 0 ELSE i % 5 END,
      CASE WHEN i <= 3000 THEN i % 10 ELSE i END
    FROM seq;";

const HASH_GROUP_QUERIES: [&str; 20] = [
    "SELECT k, count(*), sum(r), avg(r), total(r), min(r), max(r), count(r) FROM h GROUP BY k",
    "SELECT k % 7, count(*), sum(id) FROM h GROUP BY k % 7",
    "SELECT t, count(*), min(id), max(id) FROM h GROUP BY t",
    "SELECT b, count(*), sum(k) FROM h GROUP BY b",
    "SELECT x, count(*), sum(id), min(r) FROM h GROUP BY x",
    "SELECT r, count(*), sum(k) FROM h GROUP BY r",
    "SELECT k, t, count(*), sum(r) FROM h GROUP BY k, t",
    "SELECT x, k % 3, count(*) FROM h GROUP BY x, k % 3",
    "SELECT k, count(DISTINCT t), count(DISTINCT r), count(x) FROM h GROUP BY k",
    "SELECT k, sum(r), max(t) FROM h WHERE id % 3 = 0 GROUP BY k",
    "SELECT k, count(*) FROM h GROUP BY k LIMIT 5 OFFSET 3",
    "SELECT k, count(*) FROM h WHERE id < 0 GROUP BY k",
    "SELECT id % 10000, count(*), sum(r), min(t) FROM h GROUP BY id % 10000",
    "SELECT k, avg(id), total(id) FROM h GROUP BY k ORDER BY k",
    "SELECT min(t), max(t), k FROM h GROUP BY k",
    "SELECT k, sum(big) FROM h GROUP BY k LIMIT 2",
    "SELECT k, max(s), min(s), max(rt), min(rt) FROM h GROUP BY k",
    "SELECT m, count(*), sum(id), total(r) FROM h GROUP BY m",
    "SELECT d, count(*), sum(k) FROM h GROUP BY d LIMIT 20 OFFSET 5",
    "SELECT count(*), sum(k) FROM h GROUP BY d",
];

const HASH_GROUP_OTHER_ROUTE_QUERIES: [&str; 9] = [
    "SELECT s, count(*) FROM h GROUP BY s",
    "SELECT rt, count(*), sum(k) FROM h GROUP BY rt",
    "SELECT k, count(*) FILTER (WHERE id % 2 = 0), sum(r) FROM h GROUP BY k",
    "SELECT k, count(*) FROM h GROUP BY k HAVING count(*) > 1300",
    "SELECT k, group_concat(id) FROM h WHERE id < 300 GROUP BY k",
    "SELECT count(*), sum(s2) FROM (SELECT k, sum(r) s2 FROM h GROUP BY k)",
    "SELECT count(*), sum(n) FROM (SELECT id % 10000 g, count(*) n FROM h GROUP BY id % 10000)",
    "SELECT k, sum(r) FROM h GROUP BY k ORDER BY k DESC",
    "SELECT k % 5, count(*) FROM h WHERE random() IS NOT NULL GROUP BY k % 5",
];

#[test]
fn hash_grouped_aggregates_match_sqlite_on_a_strict_file_database() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("temp dir");
        let path = dir.path().join("hash_groups.db");
        let frank = Connection::open(path.to_str().expect("utf-8 path"))
            .await
            .expect("open");
        let stock = rusqlite::Connection::open_in_memory().expect("stock open");
        frank
            .execute_batch(HASH_GROUP_SETUP)
            .await
            .expect("frank setup");
        stock.execute_batch(HASH_GROUP_SETUP).expect("stock setup");
        let mut failures = Vec::new();
        compare(
            "[file] hash setup",
            &frank,
            &stock,
            &["SELECT count(*), sum(k), total(r), count(x), sum(length(s)), sum(length(rt)) FROM h"],
            &mut failures,
        )
        .await;
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = ON;")
            .await
            .expect("strict");
        let program = frank_rows(&frank, &format!("EXPLAIN {}", HASH_GROUP_QUERIES[0])).await;
        assert!(
            program
                .iter()
                .any(|row| row.iter().any(|value| value.contains("HashAggStep"))),
            "the first statement must hash-group for these rows to mean anything: {program:?}"
        );
        compare(
            "[strict file] hash groups",
            &frank,
            &stock,
            &HASH_GROUP_QUERIES,
            &mut failures,
        )
        .await;
        // An INTEGER sum that overflows in one group fails the statement.
        let overflow = "SELECT k, sum(big) FROM h GROUP BY k";
        let frank_overflow = frank_rows(&frank, overflow).await;
        let stock_overflow = stock
            .prepare(overflow)
            .and_then(|mut statement| {
                statement
                    .query_map([], |row| row.get::<_, rusqlite::types::Value>(1))?
                    .collect::<Result<Vec<_>, _>>()
            })
            .map_err(|error| error.to_string());
        let frank_error = frank_overflow
            .first()
            .and_then(|row| row.first())
            .filter(|cell| cell.starts_with("<ERR"))
            .cloned();
        match (&frank_error, &stock_overflow) {
            (Some(frank_error), Err(stock_error))
                if frank_error.contains("integer overflow")
                    && stock_error.contains("integer overflow") => {}
            _ => failures.push(format!(
                "`{overflow}`: frank {frank_overflow:?}, stock {stock_overflow:?}; both must fail \
                 with integer overflow"
            )),
        }
        frank
            .execute("PRAGMA fsqlite.parity_cert_strict = OFF;")
            .await
            .expect("strict off");
        compare(
            "[file] hash groups, other routes",
            &frank,
            &stock,
            &HASH_GROUP_OTHER_ROUTE_QUERIES,
            &mut failures,
        )
        .await;
        // An index stock walks for GROUP BY k, whose keys go past k: a group's
        // rows step in the walk's order (bd-af27p). Integer sums cannot show
        // that and keep hashing; a REAL sum can and sorts.
        let index = "CREATE INDEX hkd ON h(k, d)";
        frank.execute(index).await.expect("frank index");
        stock.execute_batch(index).expect("stock index");
        for (query, hashes) in [
            (
                "SELECT k, count(*), sum(id), avg(id), min(t), max(big) FROM h GROUP BY k",
                true,
            ),
            (HASH_GROUP_QUERIES[0], false),
        ] {
            let program = frank_rows(&frank, &format!("EXPLAIN {query}")).await;
            assert_eq!(
                program
                    .iter()
                    .any(|row| row.iter().any(|value| value.contains("HashAggStep"))),
                hashes,
                "hash grouping behind an index walk, {query}: {program:?}"
            );
            compare(
                "[file] hash groups behind an index",
                &frank,
                &stock,
                &[query],
                &mut failures,
            )
            .await;
        }
        compare(
            "[file] hash groups behind an index",
            &frank,
            &stock,
            &HASH_GROUP_QUERIES,
            &mut failures,
        )
        .await;
        frank.close().await.expect("close");
        assert!(
            failures.is_empty(),
            "{} queries differ from SQLite:\n{}",
            failures.len(),
            failures.join("\n")
        );
    });
}
