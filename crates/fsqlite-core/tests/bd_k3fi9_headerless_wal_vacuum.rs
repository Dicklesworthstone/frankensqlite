#![recursion_limit = "512"]
#![cfg(unix)]

//! bd-k3fi9 keepers: in-place `VACUUM` of a WAL database whose `-wal` is
//! HEADER-LESS (zero bytes beside a `-shm`), as stock SQLite leaves it.
//!
//! In-place WAL `VACUUM` publishes the rebuilt image as one WAL transaction
//! and refuses it at the append gate when the WAL moved since the
//! transaction's snapshot (bd-kvfbb). A header-less WAL has no salts, so each
//! observation of it is a new generation (bd-yxqs9), and the header the
//! `VACUUM`'s own first append writes (bd-reality-check-1022-llk6g.5.6) read
//! as a peer's reset: every such `VACUUM` failed with `BusySnapshot` on page 1.
//! Stock vacuums in both positions below.
//!
//! - K1 `vacuum_beside_a_live_stock_peer_after_its_truncate_checkpoint`: a
//!   stock connection ran `wal_checkpoint(TRUNCATE)` and stays open. The
//!   `VACUUM` succeeds and compacts the file as stock's own `VACUUM` of the
//!   same image does; the open stock connection then reads it with integrity
//!   ok and writes to it.
//! - K2 `vacuum_after_a_crashed_stock_process_left_a_headerless_wal`: a stock
//!   process opened the database (creating the empty `-wal` and its index),
//!   read, and died. The next `VACUUM`, the first write after an fsqlite open,
//!   succeeds; stock reads the result with integrity ok.
//! - N1 (negative)
//!   `a_stock_peer_cannot_commit_inside_the_vacuum_publication_window`: the
//!   same fixture as K1, and inside the `VACUUM`'s publication window (after
//!   its transaction re-verified the source, before its commit appends) the
//!   stock peer tries to commit a row, which would write the WAL's header, and
//!   then asks for `wal_checkpoint(TRUNCATE)`, a reset of the generation the
//!   `VACUUM` read. The `VACUUM`'s reservation holds WAL_WRITE_LOCK to its end
//!   as stock's `VACUUM` does (bd-kw1zu, owner decision 2026-12-17: stock
//!   order), so both are refused as busy, nothing changes under the `VACUUM`,
//!   and it compacts the database; the peer then commits its row, which
//!   survives. A reservation without WRITE lets the peer commit there.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use fsqlite_core::connection::{Connection, Row};
use fsqlite_types::value::SqliteValue;

const KEPT_ROWS: i64 = 10;

fn wal_of(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-wal", db.display()))
}

fn shm_of(db: &Path) -> PathBuf {
    PathBuf::from(format!("{}-shm", db.display()))
}

fn int_cell(rows: &[Row]) -> i64 {
    match rows[0].values()[0] {
        SqliteValue::Integer(n) => n,
        ref other => panic!("expected an integer, got {other:?}"),
    }
}

async fn frank_int(conn: &Connection, sql: &str) -> i64 {
    int_cell(&conn.query(sql).await.expect(sql))
}

/// A WAL database written by stock: 400 rows of ~900 bytes, all but
/// `KEPT_ROWS` deleted, so `VACUUM` has most of the file to reclaim.
fn stock_seed_bloated(stock: &rusqlite::Connection) {
    let mode: String = stock
        .query_row("PRAGMA journal_mode = WAL;", [], |r| r.get(0))
        .expect("journal_mode");
    assert_eq!(mode, "wal");
    stock
        .execute_batch(&format!(
            "CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT NOT NULL);
             INSERT INTO t
               WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400)
               SELECT i, printf('%0900d', i) FROM n;
             DELETE FROM t WHERE id > {KEPT_ROWS};"
        ))
        .expect("stock seed");
}

/// K1's and N1's fixture: the seeded database after a stock
/// `wal_checkpoint(TRUNCATE)`, with that stock connection kept open, so the
/// `-wal` is zero bytes beside its live `-shm`.
fn stock_peer_after_truncate(db: &Path) -> rusqlite::Connection {
    let stock = rusqlite::Connection::open(db).expect("stock open");
    stock_seed_bloated(&stock);
    let busy: i64 = stock
        .query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| r.get(0))
        .expect("truncate checkpoint");
    assert_eq!(busy, 0, "the stock TRUNCATE checkpoint must complete");
    assert_header_less(db, "after the stock TRUNCATE checkpoint");
    stock
}

fn assert_header_less(db: &Path, context: &str) {
    let wal_len = std::fs::metadata(wal_of(db)).map(|m| m.len());
    assert!(
        matches!(wal_len, Ok(len) if len < 32) && shm_of(db).exists(),
        "{context}: the shape needs a header-less -wal beside a -shm; -wal length {wal_len:?}, \
         -shm present {}",
        shm_of(db).exists()
    );
}

/// The page count stock's own `VACUUM` reaches on a copy of `db`'s main file,
/// whose WAL holds no frame, so the main file is the whole database.
fn stock_vacuumed_page_count(db: &Path, scratch: &Path) -> i64 {
    let copy = scratch.join("stock_vacuum_copy.db");
    std::fs::copy(db, &copy).expect("copy the main file");
    let stock = rusqlite::Connection::open(&copy).expect("stock open copy");
    stock.execute_batch("VACUUM;").expect("stock vacuum");
    stock
        .query_row("PRAGMA page_count;", [], |r| r.get(0))
        .expect("stock page_count")
}

/// The pages, the free pages and the rows fsqlite reads after its `VACUUM`.
async fn frank_shape(conn: &Connection) -> (i64, i64, i64) {
    (
        frank_int(conn, "PRAGMA page_count;").await,
        frank_int(conn, "PRAGMA freelist_count;").await,
        frank_int(conn, "SELECT count(*) FROM t;").await,
    )
}

fn stock_integrity_and_rows(stock: &rusqlite::Connection) -> (String, i64) {
    let integrity: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("stock integrity_check");
    let rows: i64 = stock
        .query_row("SELECT count(*) FROM t;", [], |r| r.get(0))
        .expect("stock count");
    (integrity, rows)
}

#[test]
fn vacuum_beside_a_live_stock_peer_after_its_truncate_checkpoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("k3fi9_k1.db");
    let stock = stock_peer_after_truncate(&db);
    let pre_pages: i64 = stock
        .query_row("PRAGMA page_count;", [], |r| r.get(0))
        .expect("pre page_count");
    let stock_pages = stock_vacuumed_page_count(&db, dir.path());
    assert!(
        stock_pages * 2 < pre_pages,
        "precondition: a bloated file ({pre_pages} pages; stock vacuums it to {stock_pages})"
    );
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db.to_string_lossy().into_owned())
            .await
            .expect("fsqlite open");
        assert_header_less(&db, "after the fsqlite open");
        conn.execute("VACUUM;").await.unwrap_or_else(|error| {
            panic!(
                "bd-k3fi9: in-place VACUUM over a header-less WAL beside a live stock peer \
                 (stock vacuums here): {error:?}"
            )
        });
        let (pages, free, rows) = frank_shape(&conn).await;
        assert_eq!(
            (free, rows),
            (0, KEPT_ROWS),
            "after the VACUUM: free pages and rows (pages {pages}, stock's VACUUM {stock_pages})"
        );
        assert!(
            (pages - stock_pages).abs() <= 2,
            "the VACUUM must compact as stock's does: {pages} pages, stock's VACUUM \
             {stock_pages}, before {pre_pages}"
        );

        let stock_seen: i64 = stock
            .query_row("PRAGMA page_count;", [], |r| r.get(0))
            .expect("stock page_count");
        assert_eq!(
            stock_seen, pages,
            "the open stock peer reads the vacuumed image"
        );
        assert_eq!(
            stock_integrity_and_rows(&stock),
            ("ok".to_owned(), KEPT_ROWS),
            "the open stock peer after the VACUUM"
        );
        stock
            .execute("INSERT INTO t VALUES (9001, 'stock after the vacuum');", [])
            .expect("the stock peer writes after the VACUUM");
        assert_eq!(
            frank_int(&conn, "SELECT count(*) FROM t;").await,
            KEPT_ROWS + 1,
            "fsqlite reads the stock peer's row"
        );
        conn.close().await.expect("close");
    });
    drop(stock);
    let stock = rusqlite::Connection::open(&db).expect("stock reopen");
    assert_eq!(
        stock_integrity_and_rows(&stock),
        ("ok".to_owned(), KEPT_ROWS + 1),
        "stock reading the final file"
    );
}

const CHILD_DB_ENV: &str = "K3FI9_CHILD_DB";
const CHILD_OUT_ENV: &str = "K3FI9_CHILD_OUT";

/// K2's crashing stock process: a re-run of this binary that opens the
/// database with stock SQLite, reads it (creating the empty `-wal` and its
/// index), reports, and dies without closing (`abort` runs no destructor, as
/// SIGKILL). A no-op in the normal test run.
#[test]
fn k3fi9_child_entry() {
    let Some(db) = std::env::var_os(CHILD_DB_ENV).map(PathBuf::from) else {
        return;
    };
    let out = PathBuf::from(std::env::var_os(CHILD_OUT_ENV).expect("child report path"));
    let stock = rusqlite::Connection::open(&db).expect("child stock open");
    let rows: i64 = stock
        .query_row("SELECT count(*) FROM t;", [], |r| r.get(0))
        .expect("child read");
    let wal_len = std::fs::metadata(wal_of(&db)).map_or(u64::MAX, |m| m.len());
    let partial = out.with_extension("partial");
    std::fs::write(&partial, format!("rows={rows} wal={wal_len}\n")).expect("child report");
    std::fs::rename(&partial, &out).expect("child report in place");
    std::process::abort();
}

#[test]
fn vacuum_after_a_crashed_stock_process_left_a_headerless_wal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("k3fi9_k2.db");
    {
        let stock = rusqlite::Connection::open(&db).expect("stock open");
        stock_seed_bloated(&stock);
    }
    assert!(
        !wal_of(&db).exists() && !shm_of(&db).exists(),
        "precondition: stock's last close removed -wal and -shm"
    );
    let pre_pages: i64 = rusqlite::Connection::open(&db)
        .expect("stock open")
        .query_row("PRAGMA page_count;", [], |r| r.get(0))
        .expect("pre page_count");
    let stock_pages = stock_vacuumed_page_count(&db, dir.path());
    assert!(
        !wal_of(&db).exists() && !shm_of(&db).exists(),
        "precondition: the page-count reads closed cleanly"
    );

    let out = dir.path().join("child.report");
    let status = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            "k3fi9_child_entry",
            "--exact",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_DB_ENV, &db)
        .env(CHILD_OUT_ENV, &out)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .expect("spawn the crashing stock child");
    let report = std::fs::read_to_string(&out).unwrap_or_default();
    assert!(
        !status.success() && report.trim() == format!("rows={KEPT_ROWS} wal=0"),
        "the stock child must open, read through an empty -wal, report and die: {status:?}, \
         report {report:?}"
    );
    assert_header_less(&db, "after the stock child died");

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db.to_string_lossy().into_owned())
            .await
            .expect("fsqlite open after the crash");
        assert_header_less(&db, "after the fsqlite open");
        conn.execute("VACUUM;").await.unwrap_or_else(|error| {
            panic!(
                "bd-k3fi9: in-place VACUUM over the header-less WAL a crashed stock process \
                 left (stock vacuums here): {error:?}"
            )
        });
        let (pages, free, rows) = frank_shape(&conn).await;
        assert_eq!(
            (free, rows),
            (0, KEPT_ROWS),
            "after the VACUUM (pages {pages})"
        );
        assert!(
            (pages - stock_pages).abs() <= 2,
            "the VACUUM must compact as stock's does: {pages} pages, stock's VACUUM \
             {stock_pages}, before {pre_pages}"
        );
        conn.execute("INSERT INTO t VALUES (9002, 'fsqlite after the vacuum');")
            .await
            .expect("a commit after the VACUUM");
        conn.close().await.expect("close");
    });
    let stock = rusqlite::Connection::open(&db).expect("stock reopen");
    assert_eq!(
        stock_integrity_and_rows(&stock),
        ("ok".to_owned(), KEPT_ROWS + 1),
        "stock reading the file after the crash, the VACUUM and a commit"
    );
}

/// Clears the process-wide publication-window observer however the test ends.
struct ObserverGuard;

impl Drop for ObserverGuard {
    fn drop(&mut self) {
        fsqlite_pager::pager::set_whole_image_publish_observer(None);
    }
}

#[test]
fn a_stock_peer_cannot_commit_inside_the_vacuum_publication_window() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("k3fi9_n1.db");
    let stock = stock_peer_after_truncate(&db);
    let stock_pages_before = stock_vacuumed_page_count(&db, dir.path());

    // The peer acts once, on this test's database only (other tests of this
    // binary VACUUM in parallel).
    let fired = Arc::new(AtomicBool::new(false));
    let peer_refused = Arc::new(AtomicBool::new(false));
    let peer_report = Arc::new(std::sync::Mutex::new(String::new()));
    let observer_db = db.clone();
    let (observer_fired, observer_refused, observer_report) = (
        Arc::clone(&fired),
        Arc::clone(&peer_refused),
        Arc::clone(&peer_report),
    );
    let _guard = ObserverGuard;
    fsqlite_pager::pager::set_whole_image_publish_observer(Some(Arc::new(move |path: &Path| {
        if path.file_name() != observer_db.file_name() || observer_fired.swap(true, Ordering::SeqCst)
        {
            return;
        }
        let peer = rusqlite::Connection::open(&observer_db).expect("window peer open");
        peer.busy_timeout(std::time::Duration::from_millis(250))
            .expect("window peer busy_timeout");
        let insert = peer.execute("INSERT INTO t VALUES (9003, 'peer inside the window');", []);
        let checkpoint: rusqlite::Result<(i64, i64, i64)> =
            peer.query_row("PRAGMA wal_checkpoint(TRUNCATE);", [], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            });
        // A refused TRUNCATE reports busy as its first column (SQLite's
        // `wal_checkpoint` returns rows, not SQLITE_BUSY).
        let busy = |error: &rusqlite::Error| {
            error.sqlite_error_code() == Some(rusqlite::ErrorCode::DatabaseBusy)
        };
        observer_refused.store(
            insert.as_ref().is_err_and(busy)
                && checkpoint.as_ref().is_ok_and(|(busy_flag, _, _)| *busy_flag == 1),
            Ordering::SeqCst,
        );
        *observer_report
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) =
            format!("insert={insert:?} truncate={checkpoint:?}");
    })));

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db.to_string_lossy().into_owned())
            .await
            .expect("fsqlite open");
        assert_header_less(&db, "after the fsqlite open");
        let vacuum = conn.execute("VACUUM;").await;
        let report = peer_report
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        assert!(
            fired.load(Ordering::SeqCst) && peer_refused.load(Ordering::SeqCst),
            "inside the VACUUM's publication window the stock peer's commit and TRUNCATE \
             must both be refused as busy: fired {}, peer {report}",
            fired.load(Ordering::SeqCst)
        );
        vacuum.unwrap_or_else(|error| {
            panic!("the VACUUM nothing could write under must succeed: {error} (peer {report})")
        });
        let (pages, free, rows) = frank_shape(&conn).await;
        assert_eq!(
            (free, rows),
            (0, KEPT_ROWS),
            "after the VACUUM (pages {pages}, peer {report})"
        );
        assert!(
            (pages - stock_pages_before).abs() <= 2,
            "the VACUUM compacts: {pages} pages, stock's VACUUM of the same image \
             {stock_pages_before}"
        );
        conn.close().await.expect("close");
    });
    // With the window closed, the peer commits its row after the VACUUM.
    stock
        .execute("INSERT INTO t VALUES (9003, 'peer after the window');", [])
        .expect("the peer's commit after the VACUUM");
    assert_eq!(
        stock_integrity_and_rows(&stock),
        ("ok".to_owned(), KEPT_ROWS + 1),
        "the open stock peer after the VACUUM and its own commit"
    );
    drop(stock);
    let stock = rusqlite::Connection::open(&db).expect("stock reopen");
    let peer_row: String = stock
        .query_row("SELECT payload FROM t WHERE id = 9003;", [], |r| r.get(0))
        .expect("the peer's row");
    assert_eq!(peer_row, "peer after the window");
    assert_eq!(
        stock_integrity_and_rows(&stock),
        ("ok".to_owned(), KEPT_ROWS + 1),
        "stock reading the final file"
    );
}
