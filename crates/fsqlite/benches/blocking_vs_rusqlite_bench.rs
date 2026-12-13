//! `fsqlite::blocking` against rusqlite on what a Rust application does: a
//! prepared rowid lookup, a prepared index lookup, prepared INSERTs in one
//! transaction (into a table without and with a secondary index), autocommit
//! INSERTs, ad hoc UPDATE text, and prepared UPDATEs
//! and DELETEs with foreign keys enabled. Each workload is
//! written once and compiled against both APIs, so both engines run the same
//! code, in this process, on file-backed WAL databases of the same contents,
//! interleaved per round (the incumbent is live, never a remembered number).
//!
//! The first stdout line is the SHA-256 of the executing ELF. Each row reports
//! nanoseconds per operation (median over rounds) and the median per-round
//! ratio fsqlite/stock; the `A/A` row runs stock against itself to show the
//! noise floor of that ratio.
//!
//! Run:
//! `rch exec -- cargo bench --profile release-perf -p fsqlite --bench blocking_vs_rusqlite_bench`
//! Name workloads after `--` to run only those (e.g. `-- insert_txn`).

#![allow(clippy::cast_precision_loss)]

use std::fmt::Write as _;
use std::hint::black_box;
use std::path::Path;
use std::time::Instant;

use sha2::{Digest, Sha256};

const ROWS: i64 = 100_000;
const ROUNDS: usize = 7;

mod stock {
    pub use rusqlite::*;
}

mod ours {
    pub use fsqlite::blocking::*;
}

/// Open `$path` with module `$m` and load the shared table.
macro_rules! open_loaded {
    ($m:ident, $path:expr) => {{
        let mut conn = $m::Connection::open($path).expect("open");
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
             CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
             CREATE INDEX t_a ON t(a);
             CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
             CREATE TABLE v(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
             CREATE INDEX v_a ON v(a);",
        )
        .expect("schema");
        let tx = conn.transaction().expect("begin");
        {
            let mut insert = tx
                .prepare("INSERT INTO t VALUES (?1, ?2, ?3)")
                .expect("prepare");
            for id in 1..=ROWS {
                insert
                    .execute($m::params![id, (id * 7_919) % ROWS, format!("row-{id}")])
                    .expect("load");
            }
        }
        tx.commit().expect("commit");
        conn
    }};
}

/// Run workload `$name` once with module `$m` on `$conn`; returns (ops, checksum).
macro_rules! workload {
    ($m:ident, $conn:expr, $name:expr, $round:expr) => {{
        let conn = $conn;
        let round = $round as i64;
        let key = |i: i64| (i * 104_729 + round * 31) % ROWS + 1;
        match $name {
            "point_rowid" => {
                let mut stmt = conn
                    .prepare("SELECT b FROM t WHERE id = ?1")
                    .expect("prepare");
                let mut sum = 0_usize;
                for i in 0..20_000 {
                    let b: String = stmt.query_row([key(i)], |row| row.get(0)).expect("row");
                    sum += b.len();
                }
                (20_000_u64, sum as u64)
            }
            "point_index" => {
                let mut stmt = conn
                    .prepare("SELECT id FROM t WHERE a = ?1")
                    .expect("prepare");
                let mut sum = 0_i64;
                for i in 0..20_000 {
                    let mut rows = stmt.query([key(i) - 1]).expect("query");
                    while let Some(row) = rows.next().expect("next") {
                        sum += row.get::<_, i64>(0).expect("id");
                    }
                }
                (20_000_u64, sum as u64)
            }
            "insert_txn" => {
                conn.execute("DELETE FROM u", []).expect("clear");
                conn.execute_batch("BEGIN").expect("begin");
                {
                    let mut stmt = conn
                        .prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")
                        .expect("prepare");
                    for i in 0..20_000_i64 {
                        stmt.execute($m::params![i, "payload"]).expect("insert");
                    }
                }
                conn.execute_batch("COMMIT").expect("commit");
                // Rows, not last_insert_rowid(): after the table is emptied
                // fsqlite does not restart rowids at 1 (bd-mkon7).
                let rows: i64 = conn
                    .query_row("SELECT count(*), sum(a) FROM u", [], |row| {
                        Ok(row.get::<_, i64>(0)? * 1_000_003 + row.get::<_, i64>(1)?)
                    })
                    .expect("count");
                (20_000_u64, rows as u64)
            }
            "insert_index_txn" => {
                // insert_txn into a table with a secondary index: the rowid
                // appends, the index key lands anywhere in the index.
                conn.execute("DELETE FROM v", []).expect("clear");
                conn.execute_batch("BEGIN").expect("begin");
                {
                    let mut stmt = conn
                        .prepare("INSERT INTO v(a, b) VALUES (?1, ?2)")
                        .expect("prepare");
                    for i in 0..20_000_i64 {
                        stmt.execute($m::params![(i * 7_919 + round) % 20_000, "payload"])
                            .expect("insert");
                    }
                }
                conn.execute_batch("COMMIT").expect("commit");
                let rows: i64 = conn
                    .query_row(
                        "SELECT count(*), sum(a), (SELECT count(*) FROM v INDEXED BY v_a WHERE a >= 0) FROM v",
                        [],
                        |row| {
                            Ok(row.get::<_, i64>(0)? * 1_000_003
                                + row.get::<_, i64>(1)?
                                + row.get::<_, i64>(2)? * 7)
                        },
                    )
                    .expect("count");
                (20_000_u64, rows as u64)
            }
            "insert_autocommit" => {
                let mut stmt = conn
                    .prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")
                    .expect("prepare");
                for i in 0..1_000_i64 {
                    stmt.execute($m::params![i, "one"]).expect("insert");
                }
                (1_000_u64, 1)
            }
            // Read-after-write: each lookup follows an autocommit INSERT, so
            // every read runs against a commit it has not seen.
            "rw_point_rowid" => {
                let mut insert = conn
                    .prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")
                    .expect("prepare");
                let mut stmt = conn
                    .prepare("SELECT b FROM t WHERE id = ?1")
                    .expect("prepare");
                let mut sum = 0_usize;
                for i in 0..500 {
                    insert.execute($m::params![i, "rw"]).expect("insert");
                    let b: String = stmt.query_row([key(i)], |row| row.get(0)).expect("row");
                    sum += b.len();
                }
                (500_u64, sum as u64)
            }
            "rw_point_index" => {
                let mut insert = conn
                    .prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")
                    .expect("prepare");
                let mut stmt = conn
                    .prepare("SELECT id FROM t WHERE a = ?1")
                    .expect("prepare");
                let mut sum = 0_i64;
                for i in 0..500 {
                    insert.execute($m::params![i, "rw"]).expect("insert");
                    let mut rows = stmt.query([key(i) - 1]).expect("query");
                    while let Some(row) = rows.next().expect("next") {
                        sum += row.get::<_, i64>(0).expect("id");
                    }
                }
                (500_u64, sum as u64)
            }
            "adhoc_update" => {
                let mut changed = 0_usize;
                for i in 0..2_000 {
                    let sql = format!("UPDATE t SET b = 'u{i}-{round}' WHERE id = {}", key(i));
                    changed += conn.execute(&sql, []).expect("update");
                }
                (2_000_u64, changed as u64)
            }
            // An application that turns foreign keys on, as ORMs do, writing
            // a table no foreign key touches (bd-eywmw).
            "fk_update" => {
                conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN").expect("begin");
                let mut changed = 0_usize;
                {
                    let mut stmt = conn
                        .prepare("UPDATE t SET b = ?1 WHERE id = ?2")
                        .expect("prepare");
                    for i in 0..5_000 {
                        changed += stmt
                            .execute($m::params![format!("f{i}-{round}"), key(i)])
                            .expect("update");
                    }
                }
                conn.execute_batch("COMMIT; PRAGMA foreign_keys = OFF").expect("commit");
                (5_000_u64, changed as u64)
            }
            "fk_delete" => {
                conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN").expect("begin");
                let mut changed = 0_usize;
                {
                    let mut delete = conn
                        .prepare("DELETE FROM t WHERE id = ?1")
                        .expect("prepare");
                    let mut insert = conn
                        .prepare("INSERT INTO t VALUES (?1, ?2, ?3)")
                        .expect("prepare");
                    for i in 0..5_000 {
                        let id = key(i);
                        changed += delete.execute([id]).expect("delete");
                        insert
                            .execute($m::params![id, (id * 7_919) % ROWS, format!("row-{id}")])
                            .expect("reinsert");
                    }
                }
                conn.execute_batch("COMMIT; PRAGMA foreign_keys = OFF").expect("commit");
                (10_000_u64, changed as u64)
            }
            // The same two through the indexed column `a` (a permutation of
            // 0..ROWS, so each key names one row): a WHERE the prepared rowid
            // lanes do not take.
            "fk_update_index" => {
                conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN").expect("begin");
                let mut changed = 0_usize;
                {
                    let mut stmt = conn
                        .prepare("UPDATE t SET b = ?1 WHERE a = ?2")
                        .expect("prepare");
                    for i in 0..2_000 {
                        changed += stmt
                            .execute($m::params![format!("g{i}-{round}"), (key(i) * 7_919) % ROWS])
                            .expect("update");
                    }
                }
                conn.execute_batch("COMMIT; PRAGMA foreign_keys = OFF").expect("commit");
                (2_000_u64, changed as u64)
            }
            "fk_delete_index" => {
                conn.execute_batch("PRAGMA foreign_keys = ON; BEGIN").expect("begin");
                let mut changed = 0_usize;
                {
                    let mut delete = conn
                        .prepare("DELETE FROM t WHERE a = ?1")
                        .expect("prepare");
                    let mut insert = conn
                        .prepare("INSERT INTO t VALUES (?1, ?2, ?3)")
                        .expect("prepare");
                    for i in 0..2_000 {
                        let id = key(i);
                        changed += delete.execute([(id * 7_919) % ROWS]).expect("delete");
                        insert
                            .execute($m::params![id, (id * 7_919) % ROWS, format!("row-{id}")])
                            .expect("reinsert");
                    }
                }
                conn.execute_batch("COMMIT; PRAGMA foreign_keys = OFF").expect("commit");
                (4_000_u64, changed as u64)
            }
            other => panic!("unknown workload {other}"),
        }
    }};
}

/// Run a prepared-loop workload through the async `fsqlite::Connection` behind
/// `conn`, inside ONE `block_on`: the engine calls `fsqlite::blocking` makes,
/// without its per-call `block_on` or parameter binding. Comparing this column
/// with the blocking one splits facade overhead from engine cost (bd-w4pr1.23).
/// `None` for workloads that are not loops of prepared calls.
fn workload_async(
    runtime: &asupersync::runtime::Runtime,
    conn: &ours::Connection,
    name: &str,
    round: usize,
) -> Option<(u64, u64)> {
    use fsqlite::SqliteValue;
    let conn = conn.as_async();
    let round = round as i64;
    let key = |i: i64| (i * 104_729 + round * 31) % ROWS + 1;
    Some(match name {
        "point_rowid" => runtime.block_on(async {
            let stmt = conn
                .prepare("SELECT b FROM t WHERE id = ?1")
                .await
                .expect("prepare");
            let mut sum = 0_usize;
            for i in 0..20_000 {
                let row = stmt
                    .query_row_with_params(&[SqliteValue::from(key(i))])
                    .await
                    .expect("row");
                sum += row
                    .get(0)
                    .and_then(SqliteValue::as_text)
                    .expect("text")
                    .len();
            }
            (20_000_u64, sum as u64)
        }),
        "point_index" => runtime.block_on(async {
            let stmt = conn
                .prepare("SELECT id FROM t WHERE a = ?1")
                .await
                .expect("prepare");
            let mut sum = 0_i64;
            for i in 0..20_000 {
                for row in stmt
                    .query_with_params(&[SqliteValue::from(key(i) - 1)])
                    .await
                    .expect("query")
                {
                    sum += row.get(0).and_then(SqliteValue::as_integer).expect("id");
                }
            }
            (20_000_u64, sum as u64)
        }),
        "insert_txn" => runtime.block_on(async {
            conn.execute("DELETE FROM u").await.expect("clear");
            conn.execute("BEGIN").await.expect("begin");
            {
                let stmt = conn
                    .prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")
                    .await
                    .expect("prepare");
                for i in 0..20_000_i64 {
                    stmt.execute_with_params(&[SqliteValue::from(i), SqliteValue::from("payload")])
                        .await
                        .expect("insert");
                }
            }
            conn.execute("COMMIT").await.expect("commit");
            let row = conn
                .query_row("SELECT count(*), sum(a) FROM u")
                .await
                .expect("count");
            let value = |i| {
                row.get(i)
                    .and_then(SqliteValue::as_integer)
                    .expect("integer")
            };
            (20_000_u64, (value(0) * 1_000_003 + value(1)) as u64)
        }),
        _ => return None,
    })
}

const WORKLOADS: &[&str] = &[
    "point_rowid",
    "point_index",
    "insert_txn",
    "insert_index_txn",
    "insert_autocommit",
    "rw_point_rowid",
    "rw_point_index",
    "adhoc_update",
    "fk_update",
    "fk_delete",
    "fk_update_index",
    "fk_delete_index",
];

fn elf_sha256() -> String {
    let exe = std::env::current_exe().expect("current_exe");
    let bytes = std::fs::read(exe).expect("read own ELF");
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        })
}

fn median(values: &mut [f64]) -> f64 {
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn time<T>(f: impl FnOnce() -> (u64, T)) -> (f64, T) {
    let start = Instant::now();
    let (ops, check) = f();
    (start.elapsed().as_nanos() as f64 / ops as f64, check)
}

/// [`time`] for a workload that may not exist (`None` returns at once).
fn time_if<T>(f: impl FnOnce() -> Option<(u64, T)>) -> Option<(f64, T)> {
    let start = Instant::now();
    let (ops, check) = f()?;
    Some((start.elapsed().as_nanos() as f64 / ops as f64, check))
}

fn db(dir: &Path, name: &str) -> String {
    dir.join(name).to_string_lossy().into_owned()
}

fn main() {
    println!("elf_sha256 {}", elf_sha256());
    // `cargo bench` passes `--bench`; any other argument names a workload.
    let selected: Vec<String> = std::env::args()
        .skip(1)
        .filter(|arg| !arg.starts_with("--"))
        .collect();
    if let Some(unknown) = selected
        .iter()
        .find(|name| !WORKLOADS.contains(&name.as_str()))
    {
        eprintln!("unknown workload {unknown}; known: {WORKLOADS:?}");
        std::process::exit(2);
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let ours_conn = open_loaded!(ours, db(dir.path(), "fsqlite.db"));
    let stock_conn = open_loaded!(stock, db(dir.path(), "stock.db"));
    let stock_twin = open_loaded!(stock, db(dir.path(), "stock_twin.db"));
    let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
        .build()
        .expect("bench runtime");
    // `async ns`/`Async/C`: the same engine calls without the facade (see
    // workload_async); `-` for workloads that have no prepared loop.
    println!(
        "{:18} {:>12} {:>12} {:>12} {:>9} {:>9} {:>9}",
        "workload", "fsqlite ns", "async ns", "stock ns", "F/C", "Async/C", "A/A"
    );
    for name in WORKLOADS
        .iter()
        .filter(|name| selected.is_empty() || selected.iter().any(|s| s == *name))
    {
        let (mut f_ns, mut c_ns, mut ratios, mut nulls) = (vec![], vec![], vec![], vec![]);
        let (mut a_ns, mut a_ratios) = (vec![], vec![]);
        for round in 0..ROUNDS {
            // Alternate which engine goes first.
            let (f, a, c, twin) = if round % 2 == 0 {
                let f = time(|| workload!(ours, &ours_conn, *name, round));
                let a = time_if(|| workload_async(&runtime, &ours_conn, name, round));
                let c = time(|| workload!(stock, &stock_conn, *name, round));
                let twin = time(|| workload!(stock, &stock_twin, *name, round));
                (f, a, c, twin)
            } else {
                let twin = time(|| workload!(stock, &stock_twin, *name, round));
                let c = time(|| workload!(stock, &stock_conn, *name, round));
                let a = time_if(|| workload_async(&runtime, &ours_conn, name, round));
                let f = time(|| workload!(ours, &ours_conn, *name, round));
                (f, a, c, twin)
            };
            assert_eq!(f.1, c.1, "{name} round {round}: fsqlite and stock disagree");
            if let Some(a) = a {
                assert_eq!(
                    a.1, c.1,
                    "{name} round {round}: fsqlite async and stock disagree"
                );
                a_ns.push(a.0);
                a_ratios.push(a.0 / c.0);
            }
            black_box((f.1, twin.1));
            f_ns.push(f.0);
            c_ns.push(c.0);
            ratios.push(f.0 / c.0);
            nulls.push(twin.0 / c.0);
        }
        let (async_ns, async_ratio) = if a_ns.is_empty() {
            ("-".to_owned(), "-".to_owned())
        } else {
            (
                format!("{:.0}", median(&mut a_ns)),
                format!("{:.2}", median(&mut a_ratios)),
            )
        };
        println!(
            "{:18} {:>12.0} {:>12} {:>12.0} {:>9.2} {:>9} {:>9.2}",
            name,
            median(&mut f_ns),
            async_ns,
            median(&mut c_ns),
            median(&mut ratios),
            async_ratio,
            median(&mut nulls)
        );
    }
}
