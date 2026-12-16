//! `prepared-dml-probe` — an instruction-count harness for prepared-statement
//! levers (bd-w4pr1.13.35).
//!
//! Runs N executions of one prepared single-row INSERT through
//! `fsqlite::blocking` on a file database, the API and statement shape of
//! `blocking_vs_rusqlite_bench`'s `insert_autocommit` and `insert_txn` rows:
//! either each execution in its own autocommit transaction, or all of them in
//! one explicit transaction. Run it under `perf stat` or callgrind at two
//! values of N; the difference divided by the difference in N is the cost of
//! one prepared execution, free of the open, schema and exit costs the two
//! runs share. It prints the final row count and `sum(a)` so two builds can
//! be checked for the same answer.
//!
//! The `select-rowid` and `select-index` modes run the bench's `point_rowid`
//! and `point_index` rows instead (bd-w4pr1.13.18): N executions of one
//! prepared lookup, each in its own autocommit transaction, over the bench's
//! 100,000-row table, which the first run on a new file creates. They print
//! the sum of what the lookups returned.
//!
//! The `gap`, `append` and `interleaved` modes measure inserts by explicit
//! rowid (bd-o7leh): N executions of one prepared
//! `INSERT INTO g(id, v) VALUES (?1, ?2)` in one explicit transaction, over a
//! 100,000-row table holding ids 1..=50,000 and 51,001..=101,000, which the
//! first run on a new file creates (run it with N = 0 to build a template).
//! `gap` inserts 50,001, 50,002, ... in order, below the table's maximum;
//! `append` inserts 101,001, 101,002, ... above it; `interleaved` inserts the
//! gap's keys out of order (blocks of eight in a stride-7 block order, each
//! block in the order 7, 0, 6, 1, 5, 2, 4, 3). The gap holds 1,000 keys. They
//! print `max(id)`, which costs the same at every N. Add `-csqlite` to
//! each of these three modes to run the same workload on bundled SQLite.
//! Compare ordered contents on independent copies of the same template
//! after counting. The maximum alone cannot detect a missed gap insert.
//!
//! The `open-fsqlite`, `open-csqlite`, `writers-fsqlite`, and `writers-csqlite`
//! modes measure connection-open cost and 2/4/8/16/64 concurrent writers with
//! live bundled SQLite (`rusqlite`) and published-page slot-exhaustion fallback
//! counts (bd-qlc7z).
//!
//! The `wal-prep` mode runs `N` iterations of `WalFile::prepare_frame_bytes_with_transforms_into`
//! at a chosen batch size (`1, 2, 8, 64, ...`) and prints an exact checksum digest
//! across all transforms and serialized bytes for Callgrind / `perf stat` attribution
//! (bd-ocljy).
//!
//! usage: `prepared-dml-probe DB_PATH N [autocommit|txn|select-rowid|select-index|gap[-csqlite]|append[-csqlite]|interleaved[-csqlite]|open-fsqlite|open-csqlite|writers-fsqlite|writers-csqlite|wal-prep]`
//! (default autocommit)

use std::path::Path;
use std::sync::{Arc, Barrier};
use std::thread;

use fsqlite::blocking::Connection;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::VfsOpenFlags;
use fsqlite_vfs::{MemoryVfs, Vfs};
use fsqlite_wal::wal::WalAppendFrameRef;
use fsqlite_wal::{SqliteWalChecksum, WalFile, WalSalts};
use serde_json::json;

/// Rows of the lookup modes' table, as in `blocking_vs_rusqlite_bench`.
const LOOKUP_ROWS: i64 = 100_000;

/// The gap modes' table holds ids 1..=`GAP_LOW_END` and
/// `GAP_HIGH_START`..=`GAP_TABLE_END`.
const GAP_LOW_END: i64 = 50_000;
const GAP_HIGH_START: i64 = 51_001;
const GAP_TABLE_END: i64 = 101_000;
/// Keys free below the gap table's maximum.
const GAP_KEYS: i64 = GAP_HIGH_START - GAP_LOW_END - 1;
const GAP_PAD: &str = "abcdefghijklmnopqrstuvwxyzabcdef";
/// The value every measured gap-mode insert binds.
const GAP_ROW: &str = "g-abcdefghijklmnopqrstuvwxyzabcdef-0123456789";

#[derive(Clone, Copy)]
enum GapOrder {
    Gap,
    Append,
    Interleaved,
}

/// The `i`-th key a gap mode inserts.
fn gap_key(order: GapOrder, i: i64) -> i64 {
    match order {
        GapOrder::Gap => GAP_LOW_END + 1 + i,
        GapOrder::Append => GAP_TABLE_END + 1 + i,
        GapOrder::Interleaved => {
            const WITHIN: [i64; 8] = [7, 0, 6, 1, 5, 2, 4, 3];
            let block = (i / 8 * 7) % (GAP_KEYS / 8);
            GAP_LOW_END + 1 + block * 8 + WITHIN[usize::try_from(i % 8).unwrap_or(0)]
        }
    }
}

/// Run `count` prepared inserts of the gap modes in one transaction, creating
/// the table first on a new file.
fn run_gap_inserts(
    path: &str,
    count: i64,
    order: GapOrder,
    use_csqlite: bool,
) -> Result<i64, Box<dyn std::error::Error>> {
    let max_count = match order {
        GapOrder::Append => i64::MAX - GAP_TABLE_END,
        GapOrder::Gap | GapOrder::Interleaved => GAP_KEYS,
    };
    if !(0..=max_count).contains(&count) {
        return Err(format!("invalid insert count {count} for the selected key range").into());
    }
    // The same prepared calls type-check on both drivers. Select the
    // connection once so there is no driver dispatch in the measured loop.
    macro_rules! run {
        ($conn:expr) => {{
            let conn = $conn;
            conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")?;
            let loaded: i64 = conn.query_row(
                "SELECT count(*) FROM sqlite_master WHERE name = 'g'",
                [],
                |row| row.get(0),
            )?;
            if loaded == 0 {
                conn.execute_batch("CREATE TABLE g(id INTEGER PRIMARY KEY, v TEXT); BEGIN;")?;
                {
                    let mut insert = conn.prepare("INSERT INTO g(id, v) VALUES (?1, ?2)")?;
                    for id in (1..=GAP_LOW_END).chain(GAP_HIGH_START..=GAP_TABLE_END) {
                        insert.execute((id, format!("v-{id}-{GAP_PAD}")))?;
                    }
                }
                conn.execute_batch("COMMIT")?;
            }
            conn.execute_batch("BEGIN")?;
            {
                let mut insert = conn.prepare("INSERT INTO g(id, v) VALUES (?1, ?2)")?;
                for i in 0..count {
                    insert.execute((gap_key(order, i), GAP_ROW))?;
                }
            }
            conn.execute_batch("COMMIT")?;
            Ok(conn.query_row("SELECT max(id) FROM g", [], |row| row.get(0))?)
        }};
    }
    if use_csqlite {
        run!(rusqlite::Connection::open(path)?)
    } else {
        run!(Connection::open(path)?)
    }
}

/// Run `count` prepared lookups by rowid (`by_index == false`) or by the
/// indexed column `a`, with the bench's key sequence for its round 0.
fn run_lookups(conn: &Connection, count: i64, by_index: bool) -> fsqlite::blocking::Result<i64> {
    let loaded: i64 = conn.query_row(
        "SELECT count(*) FROM sqlite_master WHERE name = 't'",
        [],
        |row| row.get(0),
    )?;
    if loaded == 0 {
        conn.execute_batch(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
             CREATE INDEX t_a ON t(a);
             BEGIN;",
        )?;
        {
            let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2, ?3)")?;
            for id in 1..=LOOKUP_ROWS {
                insert.execute((id, (id * 7_919) % LOOKUP_ROWS, format!("row-{id}")))?;
            }
        }
        conn.execute_batch("COMMIT")?;
    }
    let key = |i: i64| (i * 104_729) % LOOKUP_ROWS + 1;
    let mut sum = 0_i64;
    if by_index {
        let mut stmt = conn.prepare("SELECT id FROM t WHERE a = ?1")?;
        for i in 0..count {
            let mut rows = stmt.query([key(i) - 1])?;
            while let Some(row) = rows.next()? {
                sum += row.get::<_, i64>(0)?;
            }
        }
    } else {
        let mut stmt = conn.prepare("SELECT b FROM t WHERE id = ?1")?;
        for i in 0..count {
            let b: String = stmt.query_row([key(i)], |row| row.get(0))?;
            sum += i64::try_from(b.len()).unwrap_or(i64::MAX);
        }
    }
    Ok(sum)
}

fn run_open_fsqlite(path: &str, iters: usize) -> Result<(), Box<dyn std::error::Error>> {
    {
        let init = Connection::open(path)?;
        init.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY);",
        )?;
    }
    let fb_before = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    let mut sum = 0_i64;
    for _ in 0..iters {
        let conn = Connection::open(path)?;
        let val: i64 = conn.query_row("SELECT 1;", [], |r| r.get(0))?;
        sum += val;
    }
    let fb_after = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    if sum != i64::try_from(iters)? {
        return Err(format!("open-fsqlite sum mismatch: {sum} != {iters}").into());
    }
    println!(
        "BD_QLC7Z_RESULT {}",
        json!({
            "mode": "open-fsqlite",
            "iters": iters,
            "sqlite_version": rusqlite::version(),
            "fallbacks": fb_after.saturating_sub(fb_before),
        })
    );
    Ok(())
}

fn run_open_csqlite(path: &str, iters: usize) -> Result<(), Box<dyn std::error::Error>> {
    {
        let init = rusqlite::Connection::open(path)?;
        init.execute_batch(
            "PRAGMA journal_mode=WAL; CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY);",
        )?;
    }
    let mut sum = 0_i64;
    for _ in 0..iters {
        let conn = rusqlite::Connection::open(path)?;
        let val: i64 = conn.query_row("SELECT 1;", [], |r| r.get(0))?;
        sum += val;
    }
    if sum != i64::try_from(iters)? {
        return Err(format!("open-csqlite sum mismatch: {sum} != {iters}").into());
    }
    println!(
        "BD_QLC7Z_RESULT {}",
        json!({
            "mode": "open-csqlite",
            "iters": iters,
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn run_writers_fsqlite(
    path: &str,
    threads: usize,
    batches_per_thread: usize,
    rows_per_batch: usize,
    payload_bytes: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    {
        let setup = Connection::open(path)?;
        assert!(
            setup.as_async().is_concurrent_mode_default(),
            "concurrent_mode_default must remain ON"
        );
        setup.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;",
        )?;
        for w in 0..threads {
            setup.execute_batch(&format!(
                "CREATE TABLE t_{w} (id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL, payload TEXT NOT NULL);"
            ))?;
        }
    }
    let fb_before = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    let payload = "x".repeat(payload_bytes);
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let db_str = path.to_owned();
            let bar = Arc::clone(&barrier);
            let body = payload.clone();
            thread::spawn(move || -> Result<(u64, u64), String> {
                let conn = Connection::open(&db_str).map_err(|e| format!("open {tid}: {e}"))?;
                fsqlite::blocking::block_on(conn.as_async().execute("PRAGMA synchronous=NORMAL;"))
                    .map_err(|e| format!("pragma sync {tid}: {e}"))?;
                fsqlite::blocking::block_on(conn.as_async().execute("PRAGMA busy_timeout=15000;"))
                    .map_err(|e| format!("pragma busy {tid}: {e}"))?;
                let insert_sql =
                    format!("INSERT INTO t_{tid} (id, batch_id, payload) VALUES (?1, ?2, ?3);");
                let stmt = fsqlite::blocking::block_on(conn.as_async().prepare(&insert_sql))
                    .map_err(|e| format!("prepare {tid}: {e}"))?;
                let mut committed = 0_u64;
                let mut retries = 0_u64;
                bar.wait();
                for batch in 0..batches_per_thread {
                    let mut attempt = 0_u32;
                    loop {
                        let res: Result<(), fsqlite_error::FrankenError> = (|| {
                            fsqlite::blocking::block_on(
                                conn.as_async().execute("BEGIN CONCURRENT;"),
                            )?;
                            for r in 0..rows_per_batch {
                                let row_id =
                                    i64::try_from(tid * 1_000_000 + batch * rows_per_batch + r + 1)
                                        .expect("rowid fits i64");
                                let batch_i64 = i64::try_from(batch + 1).expect("batch fits i64");
                                let params = [
                                    fsqlite_types::value::SqliteValue::Integer(row_id),
                                    fsqlite_types::value::SqliteValue::Integer(batch_i64),
                                    fsqlite_types::value::SqliteValue::Text(body.as_str().into()),
                                ];
                                fsqlite::blocking::block_on(stmt.execute_with_params(&params))?;
                            }
                            fsqlite::blocking::block_on(conn.as_async().execute("COMMIT;"))?;
                            Ok(())
                        })(
                        );
                        match res {
                            Ok(()) => {
                                committed += 1;
                                break;
                            }
                            Err(err) if err.is_transient() => {
                                let _ = fsqlite::blocking::block_on(
                                    conn.as_async().execute("ROLLBACK;"),
                                );
                                retries += 1;
                                attempt = attempt.saturating_add(1);
                                if attempt >= 2048 {
                                    return Err(format!(
                                        "writer {tid} exhausted retries on batch {batch}: {err}"
                                    ));
                                }
                                let sleep_us =
                                    (50_u64 << attempt.min(8)).min(10_000).saturating_add(
                                        ((tid as u64 * 31 + u64::from(attempt) * 17) % 127) * 5,
                                    );
                                thread::sleep(std::time::Duration::from_micros(sleep_us));
                            }
                            Err(err) => {
                                let _ = fsqlite::blocking::block_on(
                                    conn.as_async().execute("ROLLBACK;"),
                                );
                                return Err(format!("writer {tid} batch {batch}: {err}"));
                            }
                        }
                    }
                }
                Ok((committed, retries))
            })
        })
        .collect();

    let mut total_txns = 0_u64;
    let mut total_retries = 0_u64;
    for h in handles {
        let (txns, retries) = h
            .join()
            .map_err(|_| "writer thread panicked".to_owned())??;
        total_txns += txns;
        total_retries += retries;
    }
    let fb_after = fsqlite_pager::published_page_slot_exhaustion_fallbacks_total();
    let verify = Connection::open(path)?;
    let integrity: String = verify.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Err(format!("integrity_check failed: {integrity}").into());
    }
    let page_count: i64 = verify.query_row("PRAGMA page_count;", [], |r| r.get(0))?;
    let expected = i64::try_from(batches_per_thread * rows_per_batch)?;
    for w in 0..threads {
        let count: i64 =
            verify.query_row(&format!("SELECT count(*) FROM t_{w};"), [], |r| r.get(0))?;
        if count != expected {
            return Err(format!("t_{w} count {count} != {expected}").into());
        }
    }
    println!(
        "BD_QLC7Z_RESULT {}",
        json!({
            "mode": "writers-fsqlite",
            "threads": threads,
            "batches_per_thread": batches_per_thread,
            "rows_per_batch": rows_per_batch,
            "payload_bytes": payload_bytes,
            "committed_txns": total_txns,
            "retries": total_retries,
            "page_count": page_count,
            "fallbacks": fb_after.saturating_sub(fb_before),
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn bd_qlc7z_table_name(worker_idx: usize) -> Result<String, Box<dyn std::error::Error>> {
    if worker_idx >= 256 {
        return Err(format!("worker index out of range: {worker_idx}").into());
    }
    Ok(format!("t_{worker_idx}"))
}

fn run_writers_csqlite(
    path: &str,
    threads: usize,
    batches_per_thread: usize,
    rows_per_batch: usize,
    payload_bytes: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let table_names: Vec<String> = (0..threads)
        .map(bd_qlc7z_table_name)
        .collect::<Result<Vec<_>, _>>()?;
    {
        let setup = rusqlite::Connection::open(path)?;
        setup.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;",
        )?;
        for tbl in &table_names {
            let mut ddl = String::from("CREATE TABLE ");
            ddl.push_str(tbl);
            ddl.push_str(
                " (id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL, payload TEXT NOT NULL);",
            );
            setup.execute(&ddl, [])?;
        }
    }
    let payload = "x".repeat(payload_bytes);
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let db_str = path.to_owned();
            let bar = Arc::clone(&barrier);
            let body = payload.clone();
            let tbl = table_names[tid].clone();
            thread::spawn(move || -> Result<u64, String> {
                let conn =
                    rusqlite::Connection::open(&db_str).map_err(|e| format!("open {tid}: {e}"))?;
                conn.execute_batch("PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;")
                    .map_err(|e| format!("pragma {tid}: {e}"))?;
                let mut insert_sql = String::from("INSERT INTO ");
                insert_sql.push_str(&tbl);
                insert_sql.push_str(" (id, batch_id, payload) VALUES (?1, ?2, ?3);");
                let mut stmt = conn
                    .prepare(&insert_sql)
                    .map_err(|e| format!("prep {tid}: {e}"))?;
                let mut committed = 0_u64;
                bar.wait();
                for batch in 0..batches_per_thread {
                    loop {
                        let res: rusqlite::Result<()> = (|| {
                            conn.execute_batch("BEGIN IMMEDIATE;")?;
                            for r in 0..rows_per_batch {
                                let row_id =
                                    i64::try_from(tid * 1_000_000 + batch * rows_per_batch + r + 1)
                                        .expect("rowid fits i64");
                                let batch_i64 = i64::try_from(batch + 1).expect("batch fits i64");
                                stmt.execute(rusqlite::params![row_id, batch_i64, body.as_str()])?;
                            }
                            conn.execute_batch("COMMIT;")?;
                            Ok(())
                        })();
                        match res {
                            Ok(()) => {
                                committed += 1;
                                break;
                            }
                            Err(err)
                                if err.to_string().contains("locked")
                                    || err.to_string().contains("busy") =>
                            {
                                let _ = conn.execute_batch("ROLLBACK;");
                                thread::sleep(std::time::Duration::from_millis(1));
                            }
                            Err(err) => return Err(format!("csqlite {tid} batch {batch}: {err}")),
                        }
                    }
                }
                Ok(committed)
            })
        })
        .collect();
    let mut total_txns = 0_u64;
    for h in handles {
        total_txns += h
            .join()
            .map_err(|_| "csqlite writer thread panicked".to_owned())??;
    }
    let verify = rusqlite::Connection::open(path)?;
    let page_count: i64 = verify.query_row("PRAGMA page_count;", [], |r| r.get(0))?;
    let expected = i64::try_from(batches_per_thread * rows_per_batch)?;
    for tbl in &table_names {
        let mut count_sql = String::from("SELECT count(*) FROM ");
        count_sql.push_str(tbl);
        count_sql.push(';');
        let count: i64 = verify.query_row(&count_sql, [], |r| r.get(0))?;
        if count != expected {
            return Err(format!("csqlite {tbl} count {count} != {expected}").into());
        }
    }
    println!(
        "BD_QLC7Z_RESULT {}",
        json!({
            "mode": "writers-csqlite",
            "threads": threads,
            "batches_per_thread": batches_per_thread,
            "rows_per_batch": rows_per_batch,
            "payload_bytes": payload_bytes,
            "committed_txns": total_txns,
            "page_count": page_count,
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn run_wal_prep(
    iters: usize,
    batch_size: usize,
    page_size: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let cx = Cx::new();
    let vfs = MemoryVfs::new();
    let (file, _) = vfs.open(
        &cx,
        Some(Path::new("/bd-ocljy-probe.db-wal")),
        VfsOpenFlags::READWRITE | VfsOpenFlags::CREATE | VfsOpenFlags::WAL,
    )?;
    let salts = WalSalts {
        salt1: 0x73A6_C921,
        salt2: 0x28D5_B407,
    };
    let page_size_u32 = u32::try_from(page_size)?;
    let wal = fsqlite::blocking::block_on(WalFile::create(&cx, file, page_size_u32, 0, salts))?;

    let mut pages = Vec::with_capacity(batch_size);
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for f_idx in 0..batch_size {
        let mut page = vec![0_u8; page_size];
        for chunk in page.as_chunks_mut::<8>().0 {
            state = state
                .wrapping_mul(0xBF58_476D_1CE4_E5B9)
                .wrapping_add(u64::try_from(f_idx + 1).unwrap_or(1));
            state ^= state >> 27;
            *chunk = state.to_le_bytes();
        }
        pages.push(page);
    }

    let mut frame_buf = Vec::new();
    let mut transforms = Vec::new();
    let mut running = SqliteWalChecksum {
        s1: 0x1357_9BDF,
        s2: 0x2468_ACE0,
    };
    let mut digest_a: u64 = 0;

    for iter in 0..iters {
        let base_pg = u32::try_from((iter % 1024) + 1).unwrap_or(1);
        let frames_iter = pages.iter().enumerate().map(|(idx, page)| {
            let page_number = base_pg.saturating_add(u32::try_from(idx).unwrap_or(0));
            let db_size_if_commit = if idx + 1 == batch_size {
                page_number
            } else {
                0
            };
            WalAppendFrameRef {
                page_number,
                page_data: page.as_slice(),
                db_size_if_commit,
            }
        });
        let _last_commit = wal.prepare_frame_bytes_with_transforms_into(
            batch_size,
            frames_iter,
            &mut frame_buf,
            &mut transforms,
        )?;
        for t in &transforms {
            running = t.apply(running);
            digest_a = digest_a.rotate_left(7)
                ^ ((u64::from(t.a11) << 32) | u64::from(t.a22))
                ^ ((u64::from(t.c1) << 32) | u64::from(t.c2));
        }
    }

    println!(
        "BD_OCLJY_RESULT {}",
        json!({
            "mode": "wal-prep",
            "iters": iters,
            "batch_size": batch_size,
            "page_size": page_size,
            "total_frames": iters * batch_size,
            "final_s1": running.s1,
            "final_s2": running.s2,
            "digest_a": digest_a,
            "frame_buf_len": frame_buf.len(),
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn run_rowid_insert_select(
    path: &str,
    rows: i64,
    autoinc: bool,
    use_csqlite: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let ddl = if autoinc {
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v INTEGER NOT NULL, pad TEXT NOT NULL);"
    } else {
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT NOT NULL);"
    };
    let insert_sql = "INSERT INTO t (v, pad) WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM cnt WHERE x < ?1) SELECT x, 'bd-w4pr1.9-payload' FROM cnt;";
    let (count, min_id, max_id, sum_v): (i64, i64, i64, i64) = if use_csqlite {
        let conn = rusqlite::Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        conn.execute_batch(ddl)?;
        conn.execute("BEGIN;", [])?;
        conn.execute(insert_sql, [rows])?;
        conn.execute("COMMIT;", [])?;
        conn.query_row(
            "SELECT count(*), min(id), max(id), sum(v) FROM t;",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
    } else {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        conn.execute_batch(ddl)?;
        conn.execute_batch("BEGIN CONCURRENT;")?;
        fsqlite::blocking::block_on(conn.as_async().execute_with_params(
            insert_sql,
            &[fsqlite_types::value::SqliteValue::Integer(rows)],
        ))?;
        conn.execute_batch("COMMIT;")?;
        conn.query_row(
            "SELECT count(*), min(id), max(id), sum(v) FROM t;",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
    };
    if count != rows || min_id != 1 || max_id != rows {
        return Err(format!(
            "rowid-insert-select mismatch: count={count} min={min_id} max={max_id} expected={rows}"
        )
        .into());
    }
    println!(
        "BD_W4PR1_9_RESULT {}",
        json!({
            "mode": if use_csqlite { "rowid-insert-select-csqlite" } else { "rowid-insert-select-fsqlite" },
            "rows": rows,
            "autoinc": autoinc,
            "count": count,
            "min_id": min_id,
            "max_id": max_id,
            "sum_v": sum_v,
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn run_rowid_indexed_txn(
    path: &str,
    rows: i64,
    autoinc: bool,
    autocommit: bool,
    use_csqlite: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let ddl = if autoinc {
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT, v INTEGER NOT NULL, pad TEXT NOT NULL); CREATE INDEX idx_v ON t(v);"
    } else {
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL, pad TEXT NOT NULL); CREATE INDEX idx_v ON t(v);"
    };
    let insert_sql = "INSERT INTO t (v, pad) VALUES (?1, ?2);";
    let (count, min_id, max_id, sum_v): (i64, i64, i64, i64) = if use_csqlite {
        let conn = rusqlite::Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        conn.execute_batch(ddl)?;
        if !autocommit {
            conn.execute("BEGIN;", [])?;
        }
        {
            let mut stmt = conn.prepare(insert_sql)?;
            for i in 1..=rows {
                stmt.execute((i, "bd-w4pr1.9-payload"))?;
            }
        }
        if !autocommit {
            conn.execute("COMMIT;", [])?;
        }
        conn.query_row(
            "SELECT count(*), min(id), max(id), sum(v) FROM t;",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
    } else {
        let conn = Connection::open(path)?;
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")?;
        conn.execute_batch(ddl)?;
        if !autocommit {
            conn.execute_batch("BEGIN CONCURRENT;")?;
        }
        {
            let stmt = fsqlite::blocking::block_on(conn.as_async().prepare(insert_sql))?;
            for i in 1..=rows {
                let params = [
                    fsqlite_types::value::SqliteValue::Integer(i),
                    fsqlite_types::value::SqliteValue::Text("bd-w4pr1.9-payload".into()),
                ];
                fsqlite::blocking::block_on(stmt.execute_with_params(&params))?;
            }
        }
        if !autocommit {
            conn.execute_batch("COMMIT;")?;
        }
        conn.query_row(
            "SELECT count(*), min(id), max(id), sum(v) FROM t;",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?
    };
    if count != rows || min_id != 1 || max_id != rows {
        return Err(format!(
            "rowid-indexed-txn mismatch: count={count} min={min_id} max={max_id} expected={rows}"
        )
        .into());
    }
    let mode_name = match (autocommit, use_csqlite) {
        (true, true) => "rowid-autocommit-csqlite",
        (true, false) => "rowid-autocommit-fsqlite",
        (false, true) => "rowid-indexed-txn-csqlite",
        (false, false) => "rowid-indexed-txn-fsqlite",
    };
    println!(
        "BD_W4PR1_9_RESULT {}",
        json!({
            "mode": mode_name,
            "rows": rows,
            "autoinc": autoinc,
            "autocommit": autocommit,
            "count": count,
            "min_id": min_id,
            "max_id": max_id,
            "sum_v": sum_v,
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn run_rowid_shared_writers(
    path: &str,
    threads: usize,
    batches_per_thread: usize,
    rows_per_batch: usize,
    indexed: bool,
    use_csqlite: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let ddl = if indexed {
        "CREATE TABLE t (id INTEGER PRIMARY KEY, w INTEGER NOT NULL, seq INTEGER NOT NULL, pad TEXT NOT NULL); CREATE INDEX idx_w ON t(w);"
    } else {
        "CREATE TABLE t (id INTEGER PRIMARY KEY, w INTEGER NOT NULL, seq INTEGER NOT NULL, pad TEXT NOT NULL);"
    };
    let insert_sql = "INSERT INTO t (w, seq, pad) VALUES (?1, ?2, ?3);";
    if use_csqlite {
        let setup = rusqlite::Connection::open(path)?;
        setup.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;",
        )?;
        setup.execute_batch(ddl)?;
    } else {
        let setup = Connection::open(path)?;
        setup.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;",
        )?;
        setup.execute_batch(ddl)?;
    }

    let payload = "x".repeat(48);
    let barrier = Arc::new(Barrier::new(threads));
    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let db_str = path.to_owned();
            let bar = Arc::clone(&barrier);
            let body = payload.clone();
            thread::spawn(move || -> Result<(u64, u64), String> {
                if use_csqlite {
                    let conn = rusqlite::Connection::open(&db_str)
                        .map_err(|e| format!("open {tid}: {e}"))?;
                    conn.execute_batch("PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=15000;")
                        .map_err(|e| format!("pragma {tid}: {e}"))?;
                    let mut stmt = conn
                        .prepare(insert_sql)
                        .map_err(|e| format!("prepare {tid}: {e}"))?;
                    let w_i64 = i64::try_from(tid).expect("tid fits i64");
                    let mut committed = 0_u64;
                    bar.wait();
                    for batch in 0..batches_per_thread {
                        conn.execute("BEGIN IMMEDIATE;", [])
                            .map_err(|e| format!("begin {tid}/{batch}: {e}"))?;
                        for r in 0..rows_per_batch {
                            let seq = i64::try_from(batch * rows_per_batch + r + 1)
                                .expect("seq fits i64");
                            stmt.execute((w_i64, seq, body.as_str()))
                                .map_err(|e| format!("ins {tid}/{batch}/{r}: {e}"))?;
                        }
                        conn.execute("COMMIT;", [])
                            .map_err(|e| format!("commit {tid}/{batch}: {e}"))?;
                        committed += 1;
                    }
                    Ok((committed, 0))
                } else {
                    let conn = Connection::open(&db_str).map_err(|e| format!("open {tid}: {e}"))?;
                    fsqlite::blocking::block_on(
                        conn.as_async().execute("PRAGMA synchronous=NORMAL;"),
                    )
                    .map_err(|e| format!("pragma sync {tid}: {e}"))?;
                    fsqlite::blocking::block_on(
                        conn.as_async().execute("PRAGMA busy_timeout=15000;"),
                    )
                    .map_err(|e| format!("pragma busy {tid}: {e}"))?;
                    let stmt = fsqlite::blocking::block_on(conn.as_async().prepare(insert_sql))
                        .map_err(|e| format!("prepare {tid}: {e}"))?;
                    let w_i64 = i64::try_from(tid).expect("tid fits i64");
                    let mut committed = 0_u64;
                    let mut retries = 0_u64;
                    bar.wait();
                    for batch in 0..batches_per_thread {
                        let mut attempt = 0_u32;
                        loop {
                            let res: Result<(), fsqlite_error::FrankenError> = (|| {
                                fsqlite::blocking::block_on(
                                    conn.as_async().execute("BEGIN CONCURRENT;"),
                                )?;
                                for r in 0..rows_per_batch {
                                    let seq = i64::try_from(batch * rows_per_batch + r + 1)
                                        .expect("seq fits i64");
                                    let params = [
                                        fsqlite_types::value::SqliteValue::Integer(w_i64),
                                        fsqlite_types::value::SqliteValue::Integer(seq),
                                        fsqlite_types::value::SqliteValue::Text(
                                            body.as_str().into(),
                                        ),
                                    ];
                                    fsqlite::blocking::block_on(stmt.execute_with_params(&params))?;
                                }
                                fsqlite::blocking::block_on(conn.as_async().execute("COMMIT;"))?;
                                Ok(())
                            })(
                            );
                            match res {
                                Ok(()) => {
                                    committed += 1;
                                    break;
                                }
                                Err(err) if err.is_transient() => {
                                    let _ = fsqlite::blocking::block_on(
                                        conn.as_async().execute("ROLLBACK;"),
                                    );
                                    retries += 1;
                                    attempt = attempt.saturating_add(1);
                                    if attempt >= 2048 {
                                        return Err(format!(
                                            "writer {tid} exhausted retries on batch {batch}: {err}"
                                        ));
                                    }
                                    let sleep_us =
                                        (50_u64 << attempt.min(8)).min(10_000).saturating_add(
                                            ((tid as u64 * 31 + u64::from(attempt) * 17) % 127) * 5,
                                        );
                                    thread::sleep(std::time::Duration::from_micros(sleep_us));
                                }
                                Err(err) => {
                                    let _ = fsqlite::blocking::block_on(
                                        conn.as_async().execute("ROLLBACK;"),
                                    );
                                    return Err(format!("writer {tid} batch {batch}: {err}"));
                                }
                            }
                        }
                    }
                    Ok((committed, retries))
                }
            })
        })
        .collect();

    let mut total_txns = 0_u64;
    let mut total_retries = 0_u64;
    for h in handles {
        let (txns, retries) = h
            .join()
            .map_err(|_| "writer thread panicked".to_owned())??;
        total_txns += txns;
        total_retries += retries;
    }

    // Verify with stock SQLite (rusqlite) for both engines to prove exact wire/row parity.
    let verify = rusqlite::Connection::open(path)?;
    let integrity: String = verify.query_row("PRAGMA integrity_check;", [], |r| r.get(0))?;
    if integrity != "ok" {
        return Err(format!("integrity_check failed: {integrity}").into());
    }
    let (row_count, min_id, max_id): (i64, i64, i64) =
        verify.query_row("SELECT count(*), min(id), max(id) FROM t;", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })?;
    let expected_rows = i64::try_from(threads * batches_per_thread * rows_per_batch)?;
    if row_count != expected_rows {
        return Err(format!("row_count {row_count} != expected {expected_rows}").into());
    }
    let mut stmt = verify.prepare("SELECT w FROM t ORDER BY id;")?;
    let mut rowid_runs = 0_u64;
    let mut prev_w: Option<i64> = None;
    let mut rows_iter = stmt.query([])?;
    while let Some(row) = rows_iter.next()? {
        let w: i64 = row.get(0)?;
        if prev_w != Some(w) {
            rowid_runs += 1;
            prev_w = Some(w);
        }
    }

    println!(
        "BD_W4PR1_9_RESULT {}",
        json!({
            "mode": if use_csqlite { "rowid-shared-writers-csqlite" } else { "rowid-shared-writers-fsqlite" },
            "threads": threads,
            "batches_per_thread": batches_per_thread,
            "rows_per_batch": rows_per_batch,
            "indexed": indexed,
            "committed_txns": total_txns,
            "retries": total_retries,
            "row_count": row_count,
            "min_id": min_id,
            "max_id": max_id,
            "rowid_runs": rowid_runs,
            "sqlite_version": rusqlite::version(),
        })
    );
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .ok_or("usage: prepared-dml-probe DB_PATH N [autocommit|txn|select-rowid|select-index|gap[-csqlite]|append[-csqlite]|interleaved[-csqlite]|open-fsqlite|open-csqlite|writers-fsqlite|writers-csqlite|wal-prep|rowid-*]")?;
    let count: i64 = args.next().ok_or("missing N")?.parse()?;
    let mode = args.next();
    if mode.as_deref() == Some("wal-prep") {
        let batch_size: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(8);
        let page_size: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(4096);
        return run_wal_prep(usize::try_from(count)?, batch_size, page_size);
    }
    let _temp_dir;
    let resolved_path = if path == "@temp" {
        let dir = tempfile::tempdir()?;
        let p = dir.path().join("probe.db").to_string_lossy().into_owned();
        _temp_dir = Some(dir);
        p
    } else {
        _temp_dir = None;
        path
    };
    match mode.as_deref() {
        Some("open-fsqlite") => return run_open_fsqlite(&resolved_path, usize::try_from(count)?),
        Some("open-csqlite") => return run_open_csqlite(&resolved_path, usize::try_from(count)?),
        Some("rowid-insert-select-fsqlite") => {
            let autoinc = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(0) != 0;
            return run_rowid_insert_select(&resolved_path, count, autoinc, false);
        }
        Some("rowid-insert-select-csqlite") => {
            let autoinc = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(0) != 0;
            return run_rowid_insert_select(&resolved_path, count, autoinc, true);
        }
        Some("rowid-indexed-txn-fsqlite") => {
            let autoinc = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(0) != 0;
            return run_rowid_indexed_txn(&resolved_path, count, autoinc, false, false);
        }
        Some("rowid-indexed-txn-csqlite") => {
            let autoinc = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(0) != 0;
            return run_rowid_indexed_txn(&resolved_path, count, autoinc, false, true);
        }
        Some("rowid-autocommit-fsqlite") => {
            return run_rowid_indexed_txn(&resolved_path, count, false, true, false);
        }
        Some("rowid-autocommit-csqlite") => {
            return run_rowid_indexed_txn(&resolved_path, count, false, true, true);
        }
        Some("rowid-shared-writers-fsqlite") => {
            let batches: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(5);
            let rows_per_batch: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(100);
            let indexed = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(1) != 0;
            return run_rowid_shared_writers(
                &resolved_path,
                usize::try_from(count)?,
                batches,
                rows_per_batch,
                indexed,
                false,
            );
        }
        Some("rowid-shared-writers-csqlite") => {
            let batches: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(5);
            let rows_per_batch: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(100);
            let indexed = args.next().and_then(|s| s.parse::<u8>().ok()).unwrap_or(1) != 0;
            return run_rowid_shared_writers(
                &resolved_path,
                usize::try_from(count)?,
                batches,
                rows_per_batch,
                indexed,
                true,
            );
        }
        Some("writers-fsqlite") => {
            let batches: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(10);
            let rows_per_batch: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(100);
            let payload_bytes: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(64);
            return run_writers_fsqlite(
                &resolved_path,
                usize::try_from(count)?,
                batches,
                rows_per_batch,
                payload_bytes,
            );
        }
        Some("writers-csqlite") => {
            let batches: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(10);
            let rows_per_batch: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(100);
            let payload_bytes: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(64);
            return run_writers_csqlite(
                &resolved_path,
                usize::try_from(count)?,
                batches,
                rows_per_batch,
                payload_bytes,
            );
        }
        _ => {}
    }
    let path = resolved_path;
    let lookup = match mode.as_deref() {
        Some("select-rowid") => Some(false),
        Some("select-index") => Some(true),
        _ => None,
    };
    if let Some(by_index) = lookup {
        let conn = Connection::open(&path)?;
        conn.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;")?;
        println!("{}", run_lookups(&conn, count, by_index)?);
        return Ok(());
    }
    let gap_order = match mode.as_deref() {
        Some("gap") => Some((GapOrder::Gap, false)),
        Some("gap-csqlite") => Some((GapOrder::Gap, true)),
        Some("append") => Some((GapOrder::Append, false)),
        Some("append-csqlite") => Some((GapOrder::Append, true)),
        Some("interleaved") => Some((GapOrder::Interleaved, false)),
        Some("interleaved-csqlite") => Some((GapOrder::Interleaved, true)),
        _ => None,
    };
    if let Some((order, use_csqlite)) = gap_order {
        println!("{}", run_gap_inserts(&path, count, order, use_csqlite)?);
        return Ok(());
    }
    let in_transaction = match mode.as_deref() {
        None | Some("autocommit") => false,
        Some("txn") => true,
        Some(other) => return Err(format!("unknown mode {other}").into()),
    };
    let conn = Connection::open(&path)?;
    conn.execute_batch(
        "PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
         CREATE TABLE u(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);",
    )?;
    if in_transaction {
        conn.execute_batch("BEGIN")?;
    }
    {
        let mut stmt = conn.prepare("INSERT INTO u(a, b) VALUES (?1, ?2)")?;
        for i in 0..count {
            stmt.execute((i, "one"))?;
        }
    }
    if in_transaction {
        conn.execute_batch("COMMIT")?;
    }
    let (rows, sum): (i64, i64) = conn.query_row("SELECT count(*), sum(a) FROM u", [], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    println!("{rows}|{sum}");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gap_probes_insert_the_same_keys_and_payload_on_both_drivers()
    -> Result<(), Box<dyn std::error::Error>> {
        for (order, keys) in [
            (GapOrder::Gap, [50_001, 50_002, 50_003]),
            (GapOrder::Append, [101_001, 101_002, 101_003]),
            (GapOrder::Interleaved, [50_001, 50_007, 50_008]),
        ] {
            for stock in [false, true] {
                let dir = tempfile::tempdir()?;
                let file = dir.path().join("probe.db");
                let path = file.to_str().ok_or("non-UTF-8 test path")?;
                rusqlite::Connection::open(path)?.execute_batch(
                    "CREATE TABLE g(id INTEGER PRIMARY KEY, v TEXT);
                     INSERT INTO g VALUES(50000,'left'),(101000,'right');",
                )?;
                assert_eq!(
                    run_gap_inserts(path, 3, order, stock)?,
                    keys[2].max(101_000)
                );
                assert!(run_gap_inserts(path, 3, order, stock).is_err());
                let check = rusqlite::Connection::open(path)?;
                let rows = check
                    .prepare("SELECT id, v FROM g ORDER BY id")?
                    .query_map([], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let mut expected = vec![(50_000, "left".into()), (101_000, "right".into())];
                expected.extend(keys.map(|k| (k, GAP_ROW.to_owned())));
                expected.sort_unstable();
                assert_eq!(rows, expected);
            }
        }
        Ok(())
    }

    #[test]
    fn gap_probes_refuse_invalid_key_ranges_before_opening_the_file()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let file = dir.path().join("invalid.db");
        let path = file.to_str().ok_or("non-UTF-8 test path")?;
        for stock in [false, true] {
            for (order, n) in [
                (GapOrder::Gap, -1),
                (GapOrder::Interleaved, GAP_KEYS + 1),
                (GapOrder::Append, i64::MAX),
            ] {
                assert!(run_gap_inserts(path, n, order, stock).is_err());
                assert!(!file.exists());
            }
        }
        Ok(())
    }
}
