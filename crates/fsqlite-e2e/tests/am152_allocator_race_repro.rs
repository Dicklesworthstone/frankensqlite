//! am#152 — page-allocator cross-connection race stress repro.
//!
//! External report (am#152): under 10+ concurrent writers, the FrankenSQLite
//! page allocator can hand the SAME physical page number to two different
//! transactions which use it for different b-trees, producing overlapping
//! pages on disk ("2nd reference to page Q" / "database disk image is
//! malformed" / lost data).
//!
//! Architecture under test (verified in crates/fsqlite-pager/src/pager.rs):
//!
//! - Each `fsqlite::Connection::open` constructs its OWN `PagerInner`
//!   (`Arc::new(Mutex::new(PagerInner{..}))`), so `next_page` / `freelist` are
//!   per-connection; the inner Mutex only serializes transactions within ONE
//!   connection.
//! - Cross-connection (cross-process) allocation safety relies on (a) the
//!   file-lock protocol and (b) commit-time first-committer-wins.
//! - That commit-time conflict check (`cross_process_conflict_pages`,
//!   pager.rs:9271) is WAL-only; in rollback-journal (DELETE) mode it is empty,
//!   so the only cross-connection defenses are the EXCLUSIVE commit lock plus
//!   the per-begin page-1 refresh and the read-side snapshot-db_size guard.
//!
//! This test drives many writers, each on its own Connection to the same
//! file-backed db, each forcing heavy page allocation (CREATE TABLE + bulk
//! INSERT to force leaf/interior splits), then runs PRAGMA integrity_check.
//!
//! Two scenarios: `am152_allocator_race_rollback_journal` (DELETE journal,
//! default) and `am152_allocator_race_wal` (explicit WAL, the harness's normal
//! mode), used to compare conflict-detection behaviour.
//!
//! RESULT (bd-9inpb): REPRODUCED + FIXED. The rollback-journal scenario
//! reproduces the page-aliasing corruption ("page N referenced multiple times"
//! / "2nd reference to page N", canonical sqlite3 confirms the malformed image)
//! because rollback-journal commits previously had NO cross-connection
//! page-conflict check (the WAL path's `cross_process_conflict_pages` is empty
//! for non-WAL commits). The WAL scenario stayed clean (its first-committer-wins
//! page-conflict check protected it). Fix: `commit_journal` now re-reads the
//! on-disk page-1 db size under the EXCLUSIVE commit lock and aborts with
//! `BusySnapshot` (first-committer-wins) when a write-set page aliases the
//! peer-claimed page range. These remain `#[ignore]`d heavy stress harnesses;
//! run with `--ignored` on demand to validate that the fix holds.
#![recursion_limit = "512"]
// Each writer owns its non-`Send` connection on one dedicated OS thread, and
// the deliberately full-stack engine operations produce large futures. Boxing
// every await would change the stress workload this regression test measures.
#![allow(clippy::future_not_send, clippy::large_futures)]

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::{Duration, Instant};

use fsqlite::{Connection, FrankenError, Row, SqliteValue};
use fsqlite_e2e::corruption_fingerprint::classify_sqlite_artifact;

const WRITERS: usize = 14;
const TABLES_PER_WRITER: usize = 6;
const ROWS_PER_TABLE: usize = 800;
const RETRY_BUDGET: Duration = Duration::from_secs(60);

fn is_transient(err: &FrankenError) -> bool {
    matches!(
        err,
        FrankenError::Busy
            | FrankenError::BusyRecovery
            | FrankenError::BusySnapshot { .. }
            | FrankenError::DatabaseLocked { .. }
    )
}

fn backoff(attempt: u32) -> Duration {
    let shift = attempt.min(6);
    Duration::from_millis((1_u64 << shift).min(40))
}

/// Run `f` retrying on transient (busy/snapshot) errors until RETRY_BUDGET.
async fn with_retry<T, Fut, F>(label: &str, mut f: F) -> Result<T, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, FrankenError>>,
{
    let deadline = Instant::now() + RETRY_BUDGET;
    let mut attempt = 0_u32;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(err) if is_transient(&err) && Instant::now() < deadline => {
                attempt = attempt.saturating_add(1);
                thread::sleep(backoff(attempt));
            }
            Err(err) => return Err(format!("{label}: {err}")),
        }
    }
}

async fn open(path: &Path, wal: bool) -> Result<Connection, String> {
    let path = path.to_string_lossy().into_owned();
    let conn = with_retry("open", || Connection::open(path.clone())).await?;
    // Generous busy_timeout so the engine's own retry loop has room.
    let _ = conn.execute("PRAGMA busy_timeout=10000;").await;
    if wal {
        with_retry("journal_mode=WAL", || async {
            conn.execute("PRAGMA journal_mode=WAL;").await.map(|_| ())
        })
        .await?;
    }
    // concurrent_mode is ON by default; assert it stayed on (that is the
    // whole point of the repro).
    if !conn.is_concurrent_mode_default() {
        return Err("concurrent_mode default must be ON".to_owned());
    }
    Ok(conn)
}

async fn disable_retained_autocommit(conn: &Connection) -> Result<(), String> {
    with_retry("disable retained autocommit", || async {
        conn.execute("PRAGMA fsqlite.autocommit_retain=OFF;")
            .await
            .map(|_| ())
    })
    .await?;
    if query_scalar_i64(conn, "PRAGMA fsqlite.autocommit_retain;").await? != 0 {
        return Err("retained autocommit must be disabled for this discriminator".to_owned());
    }
    Ok(())
}

async fn writer_body(
    path: &Path,
    writer_id: usize,
    wal: bool,
    retain_autocommit: bool,
) -> Result<(), String> {
    let conn = open(path, wal).await?;
    if !retain_autocommit {
        disable_retained_autocommit(&conn).await?;
    }
    for t in 0..TABLES_PER_WRITER {
        // Tables are pre-created in the seed phase so the DDL schema-visibility
        // window does not short-circuit this writer before it builds enough
        // allocation pressure. This isolates the allocator-aliasing race.
        let table = format!("w{writer_id}_t{t}");
        // Force leaf + interior splits: many rows, wide-ish payloads.
        for r in 0..ROWS_PER_TABLE {
            let payload_a = format!(
                "w{writer_id}-t{t}-r{r}-{:040x}",
                (writer_id * 131 + r) as u128
            );
            let payload_b = format!("{:050x}", (t * 977 + r) as u128);
            with_retry(&format!("insert {table} r{r}"), || async {
                conn.query_with_params(
                    &format!("INSERT INTO {table} (a, b, c) VALUES (?, ?, ?);"),
                    &[
                        SqliteValue::Text(payload_a.clone().into()),
                        SqliteValue::Text(payload_b.clone().into()),
                        SqliteValue::Integer((writer_id * 1000 + r) as i64),
                    ],
                )
                .await
                .map(|_| ())
            })
            .await?;
        }
    }
    Ok(())
}

async fn integrity_messages(conn: &Connection) -> Result<Vec<String>, String> {
    let rows: Vec<Row> = with_retry("integrity_check", || async {
        conn.query("PRAGMA integrity_check;").await
    })
    .await?;
    rows.iter()
        .map(|row| match row.values().first() {
            Some(SqliteValue::Text(t)) => Ok(t.to_string()),
            other => Err(format!("non-text integrity row: {other:?}")),
        })
        .collect()
}

fn run_scenario(wal: bool, retain_autocommit: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db_path = dir.path().join("am152.db");

    // Seed the file so all writers open an existing db (shared committed
    // db_size baseline => identical next_page snapshots => maximal aliasing
    // opportunity). Pre-create every writer's tables here so the only
    // concurrent work is page-allocating INSERTs.
    {
        let mut seed_outcome: Result<(), String> = Ok(());
        asupersync::test_utils::run_test(|| async {
            seed_outcome = async {
                let conn = open(&db_path, wal).await?;
                with_retry("seed", || async {
                    conn.execute("CREATE TABLE IF NOT EXISTS _seed (id INTEGER PRIMARY KEY, v TEXT);")
                        .await
                        .map(|_| ())
                })
                .await?;
                for w in 0..WRITERS {
                    for t in 0..TABLES_PER_WRITER {
                        let table = format!("w{w}_t{t}");
                        with_retry(&format!("seed create {table}"), || async {
                            conn.execute(&format!(
                                "CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c INTEGER);"
                            ))
                            .await
                            .map(|_| ())
                        })
                        .await?;
                    }
                }
                Ok(())
            }
            .await;
        });
        seed_outcome?;
    }

    let errors = Arc::new(AtomicUsize::new(0));
    let path_arc = Arc::new(db_path.clone());
    let handles: Vec<_> = (0..WRITERS)
        .map(|w| {
            let path = Arc::clone(&path_arc);
            let errors = Arc::clone(&errors);
            thread::spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    if let Err(e) = writer_body(&path, w, wal, retain_autocommit).await {
                        eprintln!("[writer {w}] FAILED: {e}");
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                });
            })
        })
        .collect();
    for h in handles {
        let _ = h.join();
    }

    let writer_errors = errors.load(Ordering::Relaxed);

    // Integrity check via frank.
    let mut verify_outcome: Result<Vec<String>, String> = Ok(Vec::new());
    asupersync::test_utils::run_test(|| async {
        verify_outcome = async {
            let verify = open(&db_path, wal).await?;
            if wal {
                // Fold the WAL back so a fresh rusqlite open sees everything.
                let _ = verify.execute("PRAGMA wal_checkpoint(TRUNCATE);").await;
            }
            let frank_msgs = integrity_messages(&verify).await?;
            drop(verify);
            Ok(frank_msgs)
        }
        .await;
    });
    let frank_msgs = verify_outcome?;

    // Cross-check with canonical rusqlite (stock SQLite) too.
    let rusqlite_msg: String = {
        let c = rusqlite::Connection::open(&db_path).map_err(|e| format!("rusqlite open: {e}"))?;
        let _ = c.execute_batch("PRAGMA busy_timeout=10000; PRAGMA wal_checkpoint(TRUNCATE);");
        c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .map_err(|e| format!("rusqlite integrity_check: {e}"))?
    };

    eprintln!(
        "[am152 wal={wal}] writer_errors={writer_errors} frank_integrity={frank_msgs:?} rusqlite_integrity={rusqlite_msg:?}"
    );

    // Lost-data / overlap detection: count rows in every table via rusqlite.
    // A page-aliasing corruption typically shows up as wrong counts or a
    // malformed-image error even when integrity_check (which only walks
    // reachable structure) reports ok.
    let mut count_problems = Vec::new();
    {
        let c = rusqlite::Connection::open(&db_path)
            .map_err(|e| format!("rusqlite count open: {e}"))?;
        for w in 0..WRITERS {
            for t in 0..TABLES_PER_WRITER {
                let table = format!("w{w}_t{t}");
                match c.query_row(&format!("SELECT COUNT(*) FROM {table};"), [], |r| {
                    r.get::<_, i64>(0)
                }) {
                    Ok(n) if n == ROWS_PER_TABLE as i64 => {}
                    Ok(n) => count_problems.push(format!("{table}: {n}/{ROWS_PER_TABLE}")),
                    Err(e) => count_problems.push(format!("{table}: query err {e}")),
                }
            }
        }
    }

    let frank_ok = frank_msgs == ["ok"];
    let rusqlite_ok = rusqlite_msg == "ok";

    eprintln!(
        "[am152 wal={wal}] count_mismatches={} (note: writers that hit non-transient errors will legitimately under-count)",
        count_problems.len()
    );
    if !count_problems.is_empty() {
        eprintln!(
            "[am152 wal={wal}] sample count problems: {:?}",
            &count_problems[..count_problems.len().min(10)]
        );
    }

    // bd-9inpb release acceptance: a run whose writers failed can neither
    // prove nor disprove lost writes, so it must not report success on the
    // strength of a green `integrity_check`. Fail it explicitly as
    // inconclusive instead.
    if writer_errors > 0 {
        return Err(format!(
            "WRITER FAILURES (wal={wal}): {writer_errors} writer(s) failed; run is inconclusive (frank={frank_msgs:?} rusqlite={rusqlite_msg:?} count_problems={count_problems:?})"
        ));
    }

    // bd-9inpb: `integrity_check` only walks reachable structure, so a green
    // check cannot witness the release symptom ("wrong row counts with zero
    // writer errors"). Every writer returned Ok above, so each table must hold
    // exactly ROWS_PER_TABLE rows; any deviation is silent write corruption.
    // Both directions matter: page aliasing makes a scan of one table observe
    // another table's rows, so over-counts are as diagnostic as shortfalls.
    // The explicit-BEGIN barrier scenario already enforces the equivalent
    // conservation check (`actual_total == total_committed`); this brings the
    // implicit-autocommit scenario to the same standard.
    if !count_problems.is_empty() {
        return Err(format!(
            "ROW-COUNT MISMATCH (wal={wal}): {} table(s) with wrong row counts and zero writer errors (over- or under-count): {:?} (frank={frank_msgs:?} rusqlite={rusqlite_msg:?})",
            count_problems.len(),
            &count_problems[..count_problems.len().min(10)]
        ));
    }

    if frank_ok && rusqlite_ok {
        Ok(())
    } else {
        Err(format!(
            "CORRUPTION DETECTED (wal={wal}): frank={frank_msgs:?} rusqlite={rusqlite_msg:?} writer_errors={writer_errors} count_problems={count_problems:?}"
        ))
    }
}

#[test]
#[ignore = "am#152 / bd-9inpb stress harness: reproduced+fixed; run on demand with --ignored to validate the page-alias fix"]
fn am152_allocator_race_rollback_journal() {
    // The suspected-vulnerable path: concurrent_mode ON + DELETE journal,
    // where commit-time cross-process conflict detection is empty.
    match run_scenario(false, true) {
        Ok(()) => eprintln!("[am152 rollback] clean"),
        Err(e) => panic!("{e}"),
    }
}

#[test]
#[ignore = "am#152 / bd-9inpb stress harness: reproduced+fixed; run on demand with --ignored to validate the page-alias fix"]
fn am152_allocator_race_wal() {
    // Control: WAL mode has the first-committer-wins page conflict check.
    match run_scenario(true, true) {
        Ok(()) => eprintln!("[am152 wal] clean"),
        Err(e) => panic!("{e}"),
    }
}

/// Negative control for bd-9inpb: this keeps concurrent mode and the same
/// DELETE-journal contention while explicitly disabling retained autocommit.
/// Concurrent autocommit normally does not park retained batches, so a firing
/// difference would expose an unexpected lifecycle divergence rather than by
/// itself proving retained-autocommit causality.
#[test]
#[ignore = "bd-9inpb discriminator: compare implicit DELETE writers with retained autocommit disabled; run with --ignored"]
fn am152_allocator_race_rollback_journal_without_retained_autocommit() {
    match run_scenario(false, false) {
        Ok(()) => eprintln!("[am152 rollback no-retain] clean"),
        Err(e) => panic!("{e}"),
    }
}

// Bounded bd-9inpb discriminator: 128 separate implicit file-backed commits
// are enough to force repeated EOF growth contention without turning the
// no-retain control into the full 67,200-commit stress workload.
const NO_RETAIN_WRITERS: usize = 2;
const NO_RETAIN_ROWS_PER_WRITER: usize = 64;

async fn bounded_no_retain_writer(
    path: &Path,
    writer_id: usize,
    start_barrier: &Barrier,
) -> Result<(), String> {
    let arrival = BarrierArrivalGuard::new(start_barrier);
    let conn = open(path, false).await?;
    let work_result = async {
        disable_retained_autocommit(&conn).await?;
        // Begin the two implicit write streams together so their repeated EOF
        // allocations contend from the same published baseline. The armed guard
        // also releases the peer if setup fails before this rendezvous.
        arrival.arrive();
        let table = format!("nr_w{writer_id}");
        for row in 0..NO_RETAIN_ROWS_PER_WRITER {
            let payload = format!(
                "nr-w{writer_id}-r{row}-{:0400x}",
                (writer_id * NO_RETAIN_ROWS_PER_WRITER + row) as u128
            );
            with_retry(
                &format!("bounded no-retain insert {table} r{row}"),
                || async {
                    conn.query_with_params(
                        &format!("INSERT INTO {table} (payload) VALUES (?1);"),
                        &[SqliteValue::Text(payload.clone().into())],
                    )
                    .await
                    .map(|_| ())
                },
            )
            .await?;
        }
        Ok::<(), String>(())
    }
    .await;
    let close_result = conn
        .close_without_checkpoint()
        .await
        .map_err(|error| format!("bounded no-retain writer {writer_id} close: {error}"));
    work_result?;
    close_result
}

fn run_bounded_no_retain_scenario() -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db_path = dir.path().join("am152_no_retain.db");

    let mut seed: Result<(), String> = Ok(());
    asupersync::test_utils::run_test(|| async {
        seed = async {
            let conn = open(&db_path, false).await?;
            let work_result = async {
                for writer in 0..NO_RETAIN_WRITERS {
                    conn.execute(&format!(
                        "CREATE TABLE nr_w{writer} (id INTEGER PRIMARY KEY, payload TEXT);"
                    ))
                    .await
                    .map_err(|error| {
                        format!("bounded no-retain seed create nr_w{writer}: {error}")
                    })?;
                }
                Ok::<(), String>(())
            }
            .await;
            let close_result = conn
                .close_without_checkpoint()
                .await
                .map_err(|error| format!("bounded no-retain seed close: {error}"));
            work_result?;
            close_result
        }
        .await;
    });
    seed?;

    let errors = Arc::new(AtomicUsize::new(0));
    let path = Arc::new(db_path.clone());
    let start_barrier = Arc::new(Barrier::new(NO_RETAIN_WRITERS));
    let handles: Vec<_> = (0..NO_RETAIN_WRITERS)
        .map(|writer| {
            let errors = Arc::clone(&errors);
            let path = Arc::clone(&path);
            let start_barrier = Arc::clone(&start_barrier);
            thread::spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    if let Err(error) =
                        bounded_no_retain_writer(&path, writer, &start_barrier).await
                    {
                        eprintln!("[bounded no-retain writer {writer}] FAILED: {error}");
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                });
            })
        })
        .collect();
    for (writer, handle) in handles.into_iter().enumerate() {
        if handle.join().is_err() {
            return Err(format!("bounded no-retain writer {writer} panicked"));
        }
    }
    let writer_errors = errors.load(Ordering::Relaxed);

    let mut frank: Result<(Vec<String>, Vec<i64>), String> = Err("verify skipped".to_owned());
    asupersync::test_utils::run_test(|| async {
        frank = async {
            let conn = open(&db_path, false).await?;
            let work_result = async {
                let integrity = integrity_messages(&conn).await?;
                let mut counts = Vec::with_capacity(NO_RETAIN_WRITERS);
                for writer in 0..NO_RETAIN_WRITERS {
                    counts.push(
                        query_scalar_i64(&conn, &format!("SELECT COUNT(*) FROM nr_w{writer};"))
                            .await?,
                    );
                }
                Ok::<(Vec<String>, Vec<i64>), String>((integrity, counts))
            }
            .await;
            let close_result = conn
                .close_without_checkpoint()
                .await
                .map_err(|error| format!("bounded no-retain verifier close: {error}"));
            let (integrity, counts) = work_result?;
            close_result?;
            Ok((integrity, counts))
        }
        .await;
    });
    let (frank_integrity, frank_counts) = frank?;

    let canonical =
        rusqlite::Connection::open(&db_path).map_err(|error| format!("rusqlite open: {error}"))?;
    let rusqlite_integrity: String = canonical
        .query_row("PRAGMA integrity_check;", [], |row| row.get(0))
        .map_err(|error| format!("rusqlite integrity_check: {error}"))?;
    let mut canonical_counts = Vec::with_capacity(NO_RETAIN_WRITERS);
    for writer in 0..NO_RETAIN_WRITERS {
        canonical_counts.push(
            canonical
                .query_row(&format!("SELECT COUNT(*) FROM nr_w{writer};"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| format!("rusqlite count nr_w{writer}: {error}"))?,
        );
    }

    eprintln!(
        "[am152 bounded no-retain] writer_errors={writer_errors} frank={frank_integrity:?} canonical={rusqlite_integrity:?} frank_counts={frank_counts:?} canonical_counts={canonical_counts:?}"
    );
    let expected = vec![NO_RETAIN_ROWS_PER_WRITER as i64; NO_RETAIN_WRITERS];
    if writer_errors == 0
        && frank_integrity == ["ok"]
        && rusqlite_integrity == "ok"
        && frank_counts == expected
        && canonical_counts == expected
    {
        Ok(())
    } else {
        Err(format!(
            "bounded no-retain discriminator failed: writer_errors={writer_errors} frank={frank_integrity:?} canonical={rusqlite_integrity:?} frank_counts={frank_counts:?} canonical_counts={canonical_counts:?}"
        ))
    }
}

#[test]
#[ignore = "bd-9inpb discriminator: bounded implicit DELETE writers without retained autocommit; run with --ignored"]
fn am152_bounded_rollback_journal_without_retained_autocommit() {
    match run_bounded_no_retain_scenario() {
        Ok(()) => eprintln!("[am152 bounded no-retain] clean"),
        Err(error) => panic!("{error}"),
    }
}

// Small statement-surface matrix for bd-9inpb.  Each arm uses the same two
// writers, wide payload, retry budget, and verification; only the route from
// SQL text to an insert (or the explicit transaction boundary) changes.
const MATRIX_ROWS_PER_WRITER: usize = 96;

#[derive(Clone, Copy, Debug)]
enum MatrixInsertSurface {
    QueryWithParams,
    ExecuteWithParams,
    PreparedExecute,
    ExplicitConcurrent,
}

impl MatrixInsertSurface {
    const fn label(self) -> &'static str {
        match self {
            Self::QueryWithParams => "query_with_params",
            Self::ExecuteWithParams => "execute_with_params",
            Self::PreparedExecute => "prepared_execute",
            Self::ExplicitConcurrent => "explicit_begin_concurrent",
        }
    }
}

async fn explicit_concurrent_insert_with_retry(
    conn: &Connection,
    sql: &str,
    params: &[SqliteValue],
    label: &str,
) -> Result<(), String> {
    let deadline = Instant::now() + RETRY_BUDGET;
    let mut attempt = 0_u32;
    loop {
        let result = match conn.execute("BEGIN CONCURRENT;").await {
            Ok(_) => match conn.execute_with_params(sql, params).await {
                Ok(_) => conn.execute("COMMIT;").await.map(|_| ()),
                Err(error) => Err(error),
            },
            Err(error) => Err(error),
        };
        match result {
            Ok(()) => return Ok(()),
            Err(error) if is_transient(&error) && Instant::now() < deadline => {
                // A failed INSERT or COMMIT can leave the explicit transaction
                // open.  Roll it back before retrying from a fresh snapshot.
                let _ = conn.execute("ROLLBACK;").await;
                attempt = attempt.saturating_add(1);
                thread::sleep(backoff(attempt));
            }
            Err(error) => {
                let _ = conn.execute("ROLLBACK;").await;
                return Err(format!("{label}: {error}"));
            }
        }
    }
}

async fn matrix_writer(
    path: &Path,
    writer: usize,
    surface: MatrixInsertSurface,
    start_barrier: &Barrier,
) -> Result<(), String> {
    let arrival = BarrierArrivalGuard::new(start_barrier);
    let conn = open(path, false).await?;
    let work_result = async {
        let table = format!("mx_w{writer}");
        let sql = format!("INSERT INTO {table} (payload) VALUES (?1);");
        let prepared = if matches!(surface, MatrixInsertSurface::PreparedExecute) {
            Some(
                conn.prepare(&sql)
                    .await
                    .map_err(|error| format!("prepare {table}: {error}"))?,
            )
        } else {
            None
        };
        arrival.arrive();

        for row in 0..MATRIX_ROWS_PER_WRITER {
            let payload = SqliteValue::Text(
                format!(
                    "mx-{surface:?}-w{writer}-r{row}-{:0400x}",
                    writer * 10_000 + row
                )
                .into(),
            );
            let params = [payload];
            let label = format!("matrix {} writer {writer} row {row}", surface.label());
            match surface {
                MatrixInsertSurface::QueryWithParams => {
                    with_retry(&label, || async {
                        conn.query_with_params(&sql, &params).await.map(|_| ())
                    })
                    .await?;
                }
                MatrixInsertSurface::ExecuteWithParams => {
                    with_retry(&label, || async {
                        conn.execute_with_params(&sql, &params).await.map(|_| ())
                    })
                    .await?;
                }
                MatrixInsertSurface::PreparedExecute => {
                    let prepared = prepared.as_ref().ok_or_else(|| {
                        "prepared matrix arm started without its prepared statement".to_owned()
                    })?;
                    with_retry(&label, || async {
                        conn.execute_prepared_with_params(prepared, &params)
                            .await
                            .map(|_| ())
                    })
                    .await?;
                }
                MatrixInsertSurface::ExplicitConcurrent => {
                    explicit_concurrent_insert_with_retry(&conn, &sql, &params, &label).await?;
                }
            }
        }
        Ok::<(), String>(())
    }
    .await;
    let close_result = conn
        .close_without_checkpoint()
        .await
        .map_err(|error| format!("matrix {} writer {writer} close: {error}", surface.label()));
    work_result?;
    close_result
}

fn run_statement_surface_matrix_arm(surface: MatrixInsertSurface) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|error| format!("tempdir: {error}"))?;
    let db_path = dir
        .path()
        .join(format!("am152_matrix_{}.db", surface.label()));

    let mut seed: Result<(), String> = Ok(());
    asupersync::test_utils::run_test(|| async {
        seed = async {
            let conn = open(&db_path, false).await?;
            let work_result = async {
                for writer in 0..NO_RETAIN_WRITERS {
                    conn.execute(&format!(
                        "CREATE TABLE mx_w{writer} (id INTEGER PRIMARY KEY, payload TEXT);"
                    ))
                    .await
                    .map_err(|error| {
                        format!(
                            "matrix {} seed create mx_w{writer}: {error}",
                            surface.label()
                        )
                    })?;
                }
                Ok::<(), String>(())
            }
            .await;
            let close_result = conn
                .close_without_checkpoint()
                .await
                .map_err(|error| format!("matrix {} seed close: {error}", surface.label()));
            work_result?;
            close_result
        }
        .await;
    });
    seed?;

    let errors = Arc::new(AtomicUsize::new(0));
    let path = Arc::new(db_path.clone());
    let start_barrier = Arc::new(Barrier::new(NO_RETAIN_WRITERS));
    let handles: Vec<_> = (0..NO_RETAIN_WRITERS)
        .map(|writer| {
            let errors = Arc::clone(&errors);
            let path = Arc::clone(&path);
            let start_barrier = Arc::clone(&start_barrier);
            thread::spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    if let Err(error) = matrix_writer(&path, writer, surface, &start_barrier).await
                    {
                        eprintln!(
                            "[matrix {} writer {writer}] FAILED: {error}",
                            surface.label()
                        );
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                });
            })
        })
        .collect();
    for (writer, handle) in handles.into_iter().enumerate() {
        if handle.join().is_err() {
            return Err(format!(
                "matrix {} writer {writer} panicked",
                surface.label()
            ));
        }
    }
    let writer_errors = errors.load(Ordering::Relaxed);

    let mut frank: Result<(Vec<String>, Vec<i64>), String> = Err("verify skipped".to_owned());
    asupersync::test_utils::run_test(|| async {
        frank = async {
            let conn = open(&db_path, false).await?;
            let work_result = async {
                let integrity = integrity_messages(&conn).await?;
                let mut counts = Vec::with_capacity(NO_RETAIN_WRITERS);
                for writer in 0..NO_RETAIN_WRITERS {
                    counts.push(
                        query_scalar_i64(&conn, &format!("SELECT COUNT(*) FROM mx_w{writer};"))
                            .await?,
                    );
                }
                Ok::<(Vec<String>, Vec<i64>), String>((integrity, counts))
            }
            .await;
            let close_result = conn
                .close_without_checkpoint()
                .await
                .map_err(|error| format!("matrix {} verifier close: {error}", surface.label()));
            let (integrity, counts) = work_result?;
            close_result?;
            Ok((integrity, counts))
        }
        .await;
    });
    let (frank_integrity, frank_counts) = frank?;

    let canonical =
        rusqlite::Connection::open(&db_path).map_err(|error| format!("rusqlite open: {error}"))?;
    let canonical_integrity: String = canonical
        .query_row("PRAGMA integrity_check;", [], |row| row.get(0))
        .map_err(|error| format!("rusqlite integrity_check: {error}"))?;
    let mut canonical_counts = Vec::with_capacity(NO_RETAIN_WRITERS);
    for writer in 0..NO_RETAIN_WRITERS {
        canonical_counts.push(
            canonical
                .query_row(&format!("SELECT COUNT(*) FROM mx_w{writer};"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| format!("rusqlite count mx_w{writer}: {error}"))?,
        );
    }

    eprintln!(
        "[am152 matrix {}] writer_errors={writer_errors} frank={frank_integrity:?} canonical={canonical_integrity:?} frank_counts={frank_counts:?} canonical_counts={canonical_counts:?}",
        surface.label()
    );
    let expected = vec![MATRIX_ROWS_PER_WRITER as i64; NO_RETAIN_WRITERS];
    if writer_errors == 0
        && frank_integrity == ["ok"]
        && canonical_integrity == "ok"
        && frank_counts == expected
        && canonical_counts == expected
    {
        Ok(())
    } else {
        Err(format!(
            "statement-surface matrix {} failed: writer_errors={writer_errors} frank={frank_integrity:?} canonical={canonical_integrity:?} frank_counts={frank_counts:?} canonical_counts={canonical_counts:?}",
            surface.label()
        ))
    }
}

#[test]
#[ignore = "bd-9inpb discriminator: bounded statement-surface matrix; run with --ignored"]
fn am152_statement_surface_query_with_params() {
    run_statement_surface_matrix_arm(MatrixInsertSurface::QueryWithParams).unwrap_or_else(
        |error| {
            panic!("{error}");
        },
    );
}

#[test]
#[ignore = "bd-9inpb discriminator: bounded statement-surface matrix; run with --ignored"]
fn am152_statement_surface_execute_with_params() {
    run_statement_surface_matrix_arm(MatrixInsertSurface::ExecuteWithParams)
        .unwrap_or_else(|error| panic!("{error}"));
}

#[test]
#[ignore = "bd-9inpb discriminator: bounded statement-surface matrix; run with --ignored"]
fn am152_statement_surface_prepared_execute() {
    run_statement_surface_matrix_arm(MatrixInsertSurface::PreparedExecute)
        .unwrap_or_else(|error| panic!("{error}"));
}

#[test]
#[ignore = "bd-9inpb discriminator: bounded statement-surface matrix; run with --ignored"]
fn am152_statement_surface_explicit_begin_concurrent() {
    run_statement_surface_matrix_arm(MatrixInsertSurface::ExplicitConcurrent)
        .unwrap_or_else(|error| panic!("{error}"));
}

// ===========================================================================
// Deterministic barrier scenario — force the allocation window wide open.
//
// In CONCURRENT mode, `ensure_writer` does NOT take any cross-process file
// lock at write-upgrade time (pager.rs:8497 "Concurrent writers don't acquire
// the global writer_active lock"). The cross-process lock (RESERVED/EXCLUSIVE)
// is only taken at COMMIT. So every writer can allocate EOF pages from its OWN
// snapshot's `next_page` simultaneously, before anyone commits.
//
// Each writer opens BEGIN CONCURRENT, inserts enough rows into its OWN table
// to grow the file by several pages (so its allocations are at EOF = N+1,
// N+2, ...), waits on a barrier so ALL writers have allocated the same page
// numbers in different b-trees, THEN all commit. If the allocator hands the
// same physical page to two trees without commit-time detection, the result
// is overlap / lost rows / malformed image.
// ===========================================================================

const BARRIER_WRITERS: usize = 16;
const BARRIER_ROUNDS: usize = 40;
const BARRIER_ROWS_PER_TXN: usize = 60;

/// Ensures a barrier participant cannot strand its peers by returning or
/// unwinding before its explicit rendezvous.
struct BarrierArrivalGuard<'a> {
    barrier: Option<&'a Barrier>,
}

impl<'a> BarrierArrivalGuard<'a> {
    const fn new(barrier: &'a Barrier) -> Self {
        Self {
            barrier: Some(barrier),
        }
    }

    fn arrive(mut self) {
        if let Some(barrier) = self.barrier.take() {
            barrier.wait();
        }
    }
}

impl Drop for BarrierArrivalGuard<'_> {
    fn drop(&mut self) {
        if let Some(barrier) = self.barrier.take() {
            barrier.wait();
        }
    }
}

#[test]
fn barrier_arrival_guard_releases_peer_on_early_return() {
    let barrier = Arc::new(Barrier::new(2));
    let (tx, rx) = mpsc::channel();

    let early_barrier = Arc::clone(&barrier);
    let early = thread::spawn(move || {
        let _arrival = BarrierArrivalGuard::new(&early_barrier);
        // Returning drops the armed guard and therefore still arrives.
    });

    let peer_barrier = Arc::clone(&barrier);
    let peer = thread::spawn(move || {
        BarrierArrivalGuard::new(&peer_barrier).arrive();
        let _ = tx.send(());
    });

    assert!(
        rx.recv_timeout(Duration::from_secs(2)).is_ok(),
        "an early-returning participant must not strand its barrier peer"
    );
    assert!(early.join().is_ok(), "early-returning participant panicked");
    assert!(peer.join().is_ok(), "barrier peer panicked");
}

/// Open a BEGIN CONCURRENT txn, bulk-insert, and COMMIT as ONE retryable
/// unit. BusySnapshot anywhere inside (eager first-committer-wins abort during
/// INSERT, or at COMMIT) rolls back and retries the whole txn. This is the
/// correct concurrent-writer contract: the engine may abort a writer that
/// raced on a page, and the writer retries against a fresh snapshot.
async fn concurrent_txn_insert(
    conn: &Connection,
    table: &str,
    writer_id: usize,
    round: usize,
    rows: usize,
) -> Result<(), String> {
    let attempt_once = || async {
        conn.execute("BEGIN CONCURRENT;").await?;
        for r in 0..rows {
            let payload = format!(
                "{table}-rnd{round}-r{r}-{:0220x}",
                (writer_id * 7919 + round * 131 + r) as u128
            );
            if let Err(e) = conn
                .query_with_params(
                    &format!("INSERT INTO {table} (payload) VALUES (?);"),
                    &[SqliteValue::Text(payload.into())],
                )
                .await
            {
                let _ = conn.execute("ROLLBACK;").await;
                return Err(e);
            }
        }
        match conn.execute("COMMIT;").await {
            Ok(_) => Ok(()),
            Err(e) => {
                let _ = conn.execute("ROLLBACK;").await;
                Err(e)
            }
        }
    };
    with_retry(&format!("concurrent txn {table} rnd{round}"), attempt_once).await
}

async fn barrier_writer(
    path: &Path,
    writer_id: usize,
    wal: bool,
    barrier: &Barrier,
) -> Result<usize, String> {
    // Every spawned participant must arrive at the rendezvous, including one
    // whose open ultimately fails. Returning before `wait` would strand all
    // successful peers forever because `Barrier` has a fixed participant
    // count. Keep the open result until after the rendezvous so a setup error
    // becomes an ordinary scenario failure instead of a harness deadlock.
    let arrival = BarrierArrivalGuard::new(barrier);
    let conn = open(path, wal).await;
    arrival.arrive();
    let conn = conn?;
    let table = format!("bw{writer_id}");
    // Tables are pre-created in the seed phase. After this point we do NOT use
    // the barrier inside the loop; every writer just hammers retryable
    // concurrent transactions.

    let mut committed_rows = 0usize;
    for round in 0..BARRIER_ROUNDS {
        concurrent_txn_insert(&conn, &table, writer_id, round, BARRIER_ROWS_PER_TXN).await?;
        committed_rows += BARRIER_ROWS_PER_TXN;
    }
    Ok(committed_rows)
}

fn run_barrier_scenario(wal: bool) -> Result<(), String> {
    let dir = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let db_path = dir.path().join("am152_barrier.db");
    {
        let mut seed_outcome: Result<(), String> = Ok(());
        asupersync::test_utils::run_test(|| async {
            seed_outcome = async {
                let conn = open(&db_path, wal).await?;
                with_retry("seed", || async {
                    conn.execute("CREATE TABLE IF NOT EXISTS _seed (id INTEGER PRIMARY KEY);")
                        .await
                        .map(|_| ())
                })
                .await?;
                for w in 0..BARRIER_WRITERS {
                    with_retry(&format!("seed create bw{w}"), || async {
                        conn.execute(&format!(
                            "CREATE TABLE IF NOT EXISTS bw{w} (id INTEGER PRIMARY KEY, payload TEXT);"
                        ))
                        .await
                        .map(|_| ())
                    })
                    .await?;
                }
                Ok(())
            }
            .await;
        });
        seed_outcome?;
    }

    let barrier = Arc::new(Barrier::new(BARRIER_WRITERS));
    let path_arc = Arc::new(db_path.clone());
    let committed = Arc::new(AtomicUsize::new(0));
    let errors = Arc::new(AtomicUsize::new(0));

    let handles: Vec<_> = (0..BARRIER_WRITERS)
        .map(|w| {
            let path = Arc::clone(&path_arc);
            let barrier = Arc::clone(&barrier);
            let committed = Arc::clone(&committed);
            let errors = Arc::clone(&errors);
            thread::spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    match barrier_writer(&path, w, wal, &barrier).await {
                        Ok(n) => {
                            committed.fetch_add(n, Ordering::Relaxed);
                        }
                        Err(e) => {
                            eprintln!("[barrier writer {w}] FAILED: {e}");
                            errors.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            })
        })
        .collect();
    for handle in handles {
        if handle.join().is_err() {
            errors.fetch_add(1, Ordering::Relaxed);
        }
    }

    let total_committed = committed.load(Ordering::Relaxed);

    // Verify via frank.
    let mut verify_outcome: Result<(Vec<String>, i64), String> = Ok((Vec::new(), 0));
    asupersync::test_utils::run_test(|| async {
        verify_outcome = async {
            let verify = open(&db_path, wal).await?;
            if wal {
                let _ = verify.execute("PRAGMA wal_checkpoint(TRUNCATE);").await;
            }
            let frank_msgs = integrity_messages(&verify).await?;
            // Sum actual rows present per writer table.
            let mut actual_total = 0i64;
            for w in 0..BARRIER_WRITERS {
                let rows = with_retry(&format!("count bw{w}"), || async {
                    verify.query(&format!("SELECT COUNT(*) FROM bw{w};")).await
                })
                .await?;
                if let Some(SqliteValue::Integer(n)) = rows.first().and_then(|r| r.values().first())
                {
                    actual_total += *n;
                }
            }
            drop(verify);
            Ok((frank_msgs, actual_total))
        }
        .await;
    });
    let (frank_msgs, actual_total) = verify_outcome?;

    // Cross-check with rusqlite.
    let rusqlite_msg: String = {
        let c = rusqlite::Connection::open(&db_path).map_err(|e| format!("rusqlite open: {e}"))?;
        let _ = c.execute_batch("PRAGMA busy_timeout=10000; PRAGMA wal_checkpoint(TRUNCATE);");
        c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .map_err(|e| format!("rusqlite integrity_check: {e}"))?
    };

    eprintln!(
        "[am152 barrier wal={wal}] committed_rows_reported={total_committed} actual_rows={actual_total} writer_errors={} frank={frank_msgs:?} rusqlite={rusqlite_msg:?}",
        errors.load(Ordering::Relaxed)
    );

    let frank_ok = frank_msgs == ["ok"];
    let rusqlite_ok = rusqlite_msg == "ok";
    // Each successfully-committed concurrent txn must have all its rows. If
    // pages were aliased, actual_total < total_committed (lost data) or the
    // image is malformed.
    if frank_ok && rusqlite_ok && actual_total == total_committed as i64 {
        Ok(())
    } else {
        Err(format!(
            "CORRUPTION/LOST-DATA (barrier wal={wal}): committed_reported={total_committed} actual={actual_total} frank={frank_msgs:?} rusqlite={rusqlite_msg:?}"
        ))
    }
}

#[test]
#[ignore = "am#152 / bd-9inpb stress harness: reproduced+fixed; run on demand with --ignored to validate the page-alias fix"]
fn am152_allocator_race_barrier_rollback_journal() {
    match run_barrier_scenario(false) {
        Ok(()) => eprintln!("[am152 barrier rollback] clean"),
        Err(e) => panic!("{e}"),
    }
}

#[test]
#[ignore = "am#152 / bd-9inpb stress harness: reproduced+fixed; run on demand with --ignored to validate the page-alias fix"]
fn am152_allocator_race_barrier_wal() {
    match run_barrier_scenario(true) {
        Ok(()) => eprintln!("[am152 barrier wal] clean"),
        Err(e) => panic!("{e}"),
    }
}

// ---------------------------------------------------------------------------
// bd-9inpb deterministic discriminator: two writers, one EOF page.
//
// The stress scenarios above reproduce the corruption but cannot say WHERE the
// duplicate page came from. This rendezvous pins it: two file-backed
// connections start from a byte-identical committed db_size with an empty
// freelist, so the next allocation for either writer must extend the file at
// EOF, and both hold that allocation inside an open concurrent transaction
// before either publishes.
//
// Exactly two outcomes are correct, and they answer different questions:
//   * one commit succeeds and the peer aborts transiently  => the connection
//     layer's first-committer-wins adjudicated the collision;
//   * both commit AND the file grew by >= 2 pages          => the pager
//     allocator handed out distinct pages, so there was nothing to adjudicate.
// The defect is the third outcome: both commit while the file grew by one
// page, i.e. one physical page was published by two b-trees.
// ---------------------------------------------------------------------------

/// Hard wall-clock ceiling for the rendezvous. The test fails closed rather
/// than hanging if a peer never reports.
const EOF_RACE_RESULT_TIMEOUT: Duration = Duration::from_secs(60);

/// Too wide for one row to fit in its table's root leaf, so each insert must
/// allocate an overflow page. With the default 4096-byte page a table leaf
/// holds at most 4061 payload bytes locally; a 3000-byte row fit in the root
/// page and allocated nothing, which left the race unexercised. 6000 bytes
/// spill exactly one overflow page per writer. The overflow assertion in the
/// test checks this premise instead of assuming it.
const EOF_RACE_PAYLOAD_BYTES: usize = 6_000;

#[derive(Debug)]
struct EofRaceOutcome {
    writer: usize,
    page_count_before: i64,
    concurrent_txn: bool,
    committed: bool,
    commit_error: Option<String>,
    commit_transient: bool,
}

async fn query_scalar_i64(conn: &Connection, sql: &str) -> Result<i64, String> {
    let rows: Vec<Row> = with_retry(sql, || async { conn.query(sql).await }).await?;
    match rows.first().and_then(|row| row.values().first()) {
        Some(SqliteValue::Integer(n)) => Ok(*n),
        other => Err(format!("{sql}: unexpected scalar row {other:?}")),
    }
}

async fn eof_race_worker(
    path: &Path,
    writer: usize,
    table: &str,
    begin_barrier: &Barrier,
    allocated_barrier: &Barrier,
) -> Result<EofRaceOutcome, String> {
    // Rendezvous 1: the guard is armed BEFORE any fallible work, so an open or
    // query failure releases the peer on unwind instead of stranding it.
    let begin_guard = BarrierArrivalGuard::new(begin_barrier);
    let conn = open(path, false).await?;
    let page_count_before = query_scalar_i64(&conn, "PRAGMA page_count;").await?;
    begin_guard.arrive();

    // Rendezvous 2 is armed before BEGIN so a failed BEGIN or INSERT cannot
    // strand the peer either.
    let allocated_guard = BarrierArrivalGuard::new(allocated_barrier);

    // Default concurrent mode must promote this BEGIN; the assertion below is
    // what keeps this test honest if that default ever regresses.
    with_retry("begin", || async {
        conn.execute("BEGIN;").await.map(|_| ())
    })
    .await?;
    let concurrent_txn = conn.is_concurrent_transaction();

    // Distinct per-writer marker: if two b-trees ever share a page, a scan of
    // one table surfaces the other writer's payload.
    let marker = if writer == 0 { 'x' } else { 'y' };
    let payload: String = std::iter::repeat_n(marker, EOF_RACE_PAYLOAD_BYTES).collect();
    if let Err(err) = conn
        .execute_with_params(
            &format!("INSERT INTO {table} (p) VALUES (?1);"),
            &[SqliteValue::Text(payload.into())],
        )
        .await
    {
        let _ = conn.execute("ROLLBACK;").await;
        return Err(format!("writer {writer} insert: {err}"));
    }

    // Both writers now hold a freshly allocated EOF page inside an open
    // concurrent transaction. Publication is next.
    allocated_guard.arrive();

    let (committed, commit_error, commit_transient) = match conn.execute("COMMIT;").await {
        Ok(_) => (true, None, false),
        Err(err) => {
            let transient = is_transient(&err);
            let _ = conn.execute("ROLLBACK;").await;
            (false, Some(format!("{err}")), transient)
        }
    };

    Ok(EofRaceOutcome {
        writer,
        page_count_before,
        concurrent_txn,
        committed,
        commit_error,
        commit_transient,
    })
}

#[test]
fn two_eof_allocators_never_publish_the_same_page() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("am152_eof_race.db");

    // Seed both tables inside ONE explicit serialized transaction. Default
    // concurrent DDL can lease pages it never uses and return them to the
    // freelist, which would give the writers a reusable page and defeat the
    // "must extend at EOF" premise. The freelist assertion below is what makes
    // that premise checked rather than assumed.
    let mut seed: Result<i64, String> = Err("seed skipped".to_owned());
    asupersync::test_utils::run_test(|| async {
        seed = async {
            let conn = open(&db_path, false).await?;
            with_retry("seed begin", || async {
                conn.execute("BEGIN IMMEDIATE;").await.map(|_| ())
            })
            .await?;
            for table in ["a", "b"] {
                with_retry(&format!("seed {table}"), || async {
                    conn.execute(&format!(
                        "CREATE TABLE IF NOT EXISTS {table} (id INTEGER PRIMARY KEY, p TEXT);"
                    ))
                    .await
                    .map(|_| ())
                })
                .await?;
            }
            with_retry("seed commit", || async {
                conn.execute("COMMIT;").await.map(|_| ())
            })
            .await?;
            query_scalar_i64(&conn, "PRAGMA freelist_count;").await
        }
        .await;
    });
    let seed_freelist = seed.expect("seed");
    assert_eq!(
        seed_freelist, 0,
        "seed must leave an empty freelist so the next allocation has to extend at EOF"
    );

    let begin_barrier = Arc::new(Barrier::new(2));
    let allocated_barrier = Arc::new(Barrier::new(2));
    let path = Arc::new(db_path.clone());
    let (tx, rx) = mpsc::channel();

    let handles: Vec<_> = [(0_usize, "a"), (1_usize, "b")]
        .into_iter()
        .map(|(writer, table)| {
            let path = Arc::clone(&path);
            let begin_barrier = Arc::clone(&begin_barrier);
            let allocated_barrier = Arc::clone(&allocated_barrier);
            let tx = tx.clone();
            thread::spawn(move || {
                let mut outcome: Result<EofRaceOutcome, String> =
                    Err(format!("writer {writer} never reported"));
                asupersync::test_utils::run_test(|| async {
                    outcome =
                        eof_race_worker(&path, writer, table, &begin_barrier, &allocated_barrier)
                            .await;
                });
                let _ = tx.send(outcome);
            })
        })
        .collect();
    drop(tx);

    let mut outcomes = Vec::new();
    for _ in 0..2 {
        match rx.recv_timeout(EOF_RACE_RESULT_TIMEOUT) {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(err)) => panic!("EOF-race worker failed: {err}"),
            Err(err) => panic!(
                "EOF-race rendezvous did not report within {EOF_RACE_RESULT_TIMEOUT:?}: {err}"
            ),
        }
    }
    for handle in handles {
        let _ = handle.join();
    }

    assert_eq!(
        outcomes[0].page_count_before, outcomes[1].page_count_before,
        "writers must start from an identical committed db_size: {outcomes:?}"
    );
    for outcome in &outcomes {
        assert!(
            outcome.concurrent_txn,
            "writer {} did not run a concurrent transaction; concurrent mode must stay ON: {outcome:?}",
            outcome.writer
        );
    }

    let committed: Vec<&EofRaceOutcome> = outcomes.iter().filter(|o| o.committed).collect();
    let aborted: Vec<&EofRaceOutcome> = outcomes.iter().filter(|o| !o.committed).collect();
    assert!(
        !committed.is_empty(),
        "both EOF allocators failed to commit; expected at least one winner: {outcomes:?}"
    );
    for outcome in &aborted {
        assert!(
            outcome.commit_transient,
            "writer {} aborted with a non-transient error; FCW must reject with a retryable busy/snapshot error: {:?}",
            outcome.writer, outcome.commit_error
        );
    }

    let mut verify: Result<(i64, Vec<String>, i64, i64), String> = Err("verify skipped".to_owned());
    asupersync::test_utils::run_test(|| async {
        verify = async {
            let conn = open(&db_path, false).await?;
            let page_count_after = query_scalar_i64(&conn, "PRAGMA page_count;").await?;
            let msgs = integrity_messages(&conn).await?;
            let rows_a = query_scalar_i64(&conn, "SELECT COUNT(*) FROM a;").await?;
            let rows_b = query_scalar_i64(&conn, "SELECT COUNT(*) FROM b;").await?;
            Ok((page_count_after, msgs, rows_a, rows_b))
        }
        .await;
    });
    let (page_count_after, frank_msgs, rows_a, rows_b) = verify.expect("verify");

    let rusqlite_msg: String = {
        let c = rusqlite::Connection::open(&db_path).expect("rusqlite open");
        c.query_row("PRAGMA integrity_check;", [], |r| r.get(0))
            .expect("rusqlite integrity_check")
    };

    let pages_grown = page_count_after - outcomes[0].page_count_before;
    eprintln!(
        "[am152 eof-race] committed={} aborted={} pages_grown={pages_grown} rows_a={rows_a} rows_b={rows_b} frank={frank_msgs:?} rusqlite={rusqlite_msg:?}",
        committed.len(),
        aborted.len()
    );

    // Direct page-set receipt. Every Franken and rusqlite handle opened above
    // is closed by this point, so the on-disk image can be classified.
    // `pages_grown` stays diagnostic only: concurrent page leases can advance
    // db_size or hand back unused pages, so file growth proves nothing about
    // ownership in either direction.
    let classification =
        classify_sqlite_artifact(&db_path, None).expect("classify sqlite artifact");
    let owned = |name: &str| -> BTreeSet<u32> {
        classification
            .ownership
            .iter()
            .filter(|owner| owner.name == name)
            .flat_map(|owner| {
                owner
                    .pages
                    .iter()
                    .copied()
                    .chain(owner.overflow_pages.iter().copied())
            })
            .collect()
    };
    // Premise: every committed writer allocated at least one fresh page (an
    // overflow page) instead of fitting its row into the seed root page.
    // Without this the race below has nothing to collide on.
    for outcome in &committed {
        let table = if outcome.writer == 0 { "a" } else { "b" };
        let allocated_overflow = classification
            .ownership
            .iter()
            .any(|owner| owner.name == table && !owner.overflow_pages.is_empty());
        assert!(
            allocated_overflow,
            "writer {} committed without allocating an overflow page in table {table}; \
             the EOF race was not exercised (pages_grown={pages_grown}): {outcomes:?}",
            outcome.writer
        );
    }
    let owned_a = owned("a");
    let owned_b = owned("b");
    let shared: Vec<u32> = owned_a.intersection(&owned_b).copied().collect();
    assert!(
        shared.is_empty(),
        "SHARED PAGE PUBLISHED: tables a and b own overlapping page(s) {shared:?} (a={owned_a:?} b={owned_b:?}); \
         first-committer-wins did not adjudicate the collision: {outcomes:?}"
    );
    assert!(
        classification.multiply_owned_pages.is_empty(),
        "multiply-owned pages after the EOF race: {:?} (outcomes: {outcomes:?})",
        classification.multiply_owned_pages
    );

    assert_eq!(
        rows_a + rows_b,
        committed.len() as i64,
        "row count must equal the number of committed writers: a={rows_a} b={rows_b} committed={} frank={frank_msgs:?} rusqlite={rusqlite_msg:?}",
        committed.len()
    );
    assert_eq!(
        frank_msgs,
        ["ok"],
        "fsqlite integrity_check must be clean after the EOF race: {frank_msgs:?}"
    );
    assert_eq!(
        rusqlite_msg, "ok",
        "stock SQLite integrity_check must be clean after the EOF race: {rusqlite_msg:?}"
    );
}
