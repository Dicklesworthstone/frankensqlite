//! bd-emim5 keepers: two writers that grow DISJOINT tables from the same
//! committed page count, and the commit-time relocation of the later one's fresh
//! pages (bd-emim5 (b) step 2).
//!
//! Each connection has its own pager, so each hands out "committed size + 1" for
//! its first page past the end of the file. Two disjoint writers that both grow the
//! file inside one window therefore take the same page NUMBERS (gc1's attribution
//! on the bead: page 4, the first page past the committed end of file). Step 1
//! (a182075c8) keeps those pages private to their transaction until COMMIT, so the
//! second no longer waits on the first's page lock; it was refused at COMMIT
//! (`BusySnapshot`) and its whole transaction retried. Step 2 renumbers the later
//! committer's fresh pages past the file the first one committed (a constant shift)
//! and rewrites every pointer to them in its own pages, so both commit first time.
//!
//! - K1 `disjoint_growers_*`: both connections `BEGIN CONCURRENT`, both grow their
//!   own table (interleaved, so both allocate from the same committed size), and both
//!   `COMMIT` the first time, in either commit order. After both close, stock SQLite
//!   reads the file: `integrity_check` = ok and every row is there; fsqlite reopens
//!   it with `integrity_check` = ok.
//! - K5 `live_readers_*`: while the holder still holds its fresh pages and the peer
//!   has committed its own growth, a third fsqlite connection and a stock reader in
//!   another process read a clean file; the holder then commits, and both read a
//!   clean file again. No hole is visible at any time.
//! - K4 `crash_image_*`: the same state copied as a crash image. Stock reads the copy
//!   clean BEFORE any fsqlite open (the holder's pages never reached the file), and
//!   after one fsqlite open; the holder then commits on the live file.
//! - One keeper per pointer kind that relocation rewrites (`relocation_rewrites_*`):
//!   an interior page's right child, an interior cell's left child, a cell's first
//!   overflow page, an overflow page's next pointer. The second committer's fresh
//!   pages are referenced only (or mainly) through that kind, and the first's
//!   committed growth covers every fresh number, so a pointer left unrewritten names
//!   a page of the other table and stock `integrity_check` fails.
//! - Fallbacks that stay refused (`BusySnapshot`) and retry: an auto_vacuum database
//!   (pointer maps), a transaction that freed one of its fresh pages (or every one
//!   of them, so only COMMIT's tracking of the freed pages can refuse it), and one
//!   that created a table (its root is named by a sqlite_master record, not a
//!   pointer).
//! - Another process: a stock writer in a child process grows the file while an
//!   fsqlite grower holds fresh pages; the fsqlite COMMIT relocates past it. The S3
//!   and S4 gate keepers: a peer in another process that also changed a committed
//!   page the grower writes, or changed page 1 beyond the page count, still refuses
//!   the grower (the lost update / page-1 regression a naive relocation commits).
//! - SSI: a grower's reads of its own fresh pages are not reads of the other
//!   grower's pages that share their numbers, so they give no rw-antidependency; a
//!   real write skew still aborts.
//!
//! Stock processes are this test binary re-run with `EMIM5_CHILD_ROLE` set; the
//! `emim5_child_entry` test is a no-op without it.
#![cfg(unix)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_core::migration::{hole_marker_path, migration_marker_path};
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;
use rusqlite::OpenFlags;

/// Rows each writer inserts into its own table, in `CHUNKS` interleaved chunks.
const ROWS: i64 = 1_000;
const CHUNKS: i64 = 10;
/// About 18 rows per 4096-byte leaf, so each chunk of 100 rows needs about 5 new
/// pages and each writer allocates past the shared committed size in every chunk.
const PAD: usize = 200;
const BUSY_TIMEOUT: Duration = Duration::from_millis(5000);
/// Rows a peer inserts to grow the file in the step-2 keepers: about 24 pages of
/// 300-byte rows, more than any second committer's fresh pages here.
const GROWTH_ROWS: i64 = 300;
const GROWTH_PAD: usize = 300;

fn db_str(db: &Path) -> String {
    db.to_string_lossy().into_owned()
}

fn companion(db: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", db.display()))
}

async fn open_ms(db: &Path, busy_timeout_ms: u32) -> Connection {
    let conn = Connection::open(db_str(db)).await.expect("open");
    conn.execute(&format!("PRAGMA busy_timeout={busy_timeout_ms}"))
        .await
        .expect("busy_timeout");
    conn
}

async fn open(db: &Path) -> Connection {
    open_ms(db, 5000).await
}

async fn exec(conn: &Connection, sql: &str) {
    conn.execute(sql)
        .await
        .unwrap_or_else(|error| panic!("{}: {error:?}", &sql[..sql.len().min(120)]));
}

async fn scalar(conn: &Connection, sql: &str) -> i64 {
    let rows = conn.query(sql).await.expect("query");
    match rows[0].values()[0] {
        SqliteValue::Integer(value) => value,
        ref other => panic!("expected an integer from {sql}, got {other:?}"),
    }
}

async fn text_scalar(conn: &Connection, sql: &str) -> String {
    let rows = conn.query(sql).await.expect("query");
    match rows[0].values()[0] {
        SqliteValue::Text(ref text) => text.to_string(),
        ref other => panic!("expected text from {sql}, got {other:?}"),
    }
}

/// fsqlite's own `integrity_check`, every row of the report joined.
async fn fsqlite_integrity(conn: &Connection) -> String {
    let rows = conn
        .query("PRAGMA integrity_check")
        .await
        .expect("fsqlite integrity_check");
    rows.iter()
        .map(|row| match row.values()[0] {
            SqliteValue::Text(ref text) => text.to_string(),
            ref other => format!("{other:?}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// A database with two empty tables, `a` (root page 2) and `b` (root page 3), and
/// nothing on the freelist; returns the committed page count.
async fn create(db: &Path) -> i64 {
    create_with(
        db,
        &[
            "CREATE TABLE a(id INTEGER PRIMARY KEY, pad TEXT)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, pad TEXT)",
        ],
    )
    .await
}

/// A WAL database built by `statements`, with nothing on the freelist; returns
/// the committed page count.
async fn create_with(db: &Path, statements: &[&str]) -> i64 {
    let conn = open(db).await;
    exec(&conn, "PRAGMA journal_mode=WAL").await;
    for sql in statements {
        exec(&conn, sql).await;
    }
    let pages = scalar(&conn, "PRAGMA page_count").await;
    assert_eq!(
        scalar(&conn, "PRAGMA freelist_count").await,
        0,
        "precondition: an empty freelist, so every new page comes from EOF"
    );
    conn.close().await.expect("close creator");
    pages
}

/// A deterministic payload of `len` bytes that names its table and row, so a
/// pointer into another row's or table's page reads back as the wrong text.
fn payload(tag: &str, id: i64, len: usize) -> String {
    let stem = format!("{tag}{id}-");
    stem.repeat(len / stem.len() + 1)[..len].to_owned()
}

async fn insert_rows(conn: &Connection, table: &str, ids: impl Iterator<Item = i64>, len: usize) {
    for id in ids {
        let pad = payload(table, id, len);
        conn.execute(&format!("INSERT INTO {table}(id, pad) VALUES ({id}, '{pad}')"))
            .await
            .unwrap_or_else(|error| panic!("insert {table} id {id}: {error:?}"));
    }
}

async fn insert_chunk(conn: &Connection, table: &str, chunk: i64) {
    let per_chunk = ROWS / CHUNKS;
    for i in 0..per_chunk {
        let id = chunk * per_chunk + i + 1;
        conn.execute(&format!(
            "INSERT INTO {table}(id, pad) VALUES ({id}, '{}')",
            "x".repeat(PAD)
        ))
        .await
        .unwrap_or_else(|error| panic!("insert {table} id {id}: {error:?}"));
    }
}

/// Both connections hold an open CONCURRENT transaction that has grown its own
/// table by `ROWS` rows, interleaved chunk by chunk. Returns the pair.
async fn two_growers(db: &Path) -> (Connection, Connection) {
    let first = open(db).await;
    let second = open(db).await;
    exec(&first, "BEGIN CONCURRENT").await;
    exec(&second, "BEGIN CONCURRENT").await;
    for chunk in 0..CHUNKS {
        insert_chunk(&first, "a", chunk).await;
        insert_chunk(&second, "b", chunk).await;
    }
    (first, second)
}

#[derive(Debug)]
struct StockReport {
    integrity: String,
    page_count: i64,
    freelist_count: i64,
    rows_a: i64,
    rows_b: i64,
}

fn stock_ro(db: &Path) -> rusqlite::Connection {
    let stock = rusqlite::Connection::open_with_flags(
        db,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .expect("stock open");
    stock.busy_timeout(BUSY_TIMEOUT).expect("stock busy");
    stock
}

fn stock_integrity_of(stock: &rusqlite::Connection) -> String {
    let mut stmt = stock
        .prepare("PRAGMA integrity_check(100000)")
        .expect("prepare integrity_check");
    let rows: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .expect("integrity_check")
        .collect::<Result<_, _>>()
        .expect("integrity rows");
    rows.join("\n")
}

fn stock_i64(db: &Path, sql: &str) -> i64 {
    stock_ro(db)
        .query_row(sql, [], |row| row.get(0))
        .unwrap_or_else(|error| panic!("stock {sql}: {error}"))
}

fn stock_text(db: &Path, sql: &str) -> String {
    stock_ro(db)
        .query_row(sql, [], |row| row.get(0))
        .unwrap_or_else(|error| panic!("stock {sql}: {error}"))
}

fn stock_read(db: &Path) -> StockReport {
    let stock = stock_ro(db);
    let count = |sql: &str| -> i64 { stock.query_row(sql, [], |r| r.get(0)).expect(sql) };
    StockReport {
        integrity: stock_integrity_of(&stock),
        page_count: count("PRAGMA page_count"),
        freelist_count: count("PRAGMA freelist_count"),
        rows_a: count("SELECT count(*) FROM a"),
        rows_b: count("SELECT count(*) FROM b"),
    }
}

fn is_refusal(error: &FrankenError) -> bool {
    matches!(
        error,
        FrankenError::Busy
            | FrankenError::BusySnapshot { .. }
            | FrankenError::WriteConflict { .. }
            | FrankenError::SerializationFailure { .. }
    )
}

/// K1 with the given commit order; `late_first` commits the second connection
/// (whose allocations came after the first's in every chunk) first.
async fn k1(late_first: bool) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("k1.db");
    let base_pages = create(&db).await;
    let (first, second) = two_growers(&db).await;
    let (winner, loser) = if late_first {
        (&second, &first)
    } else {
        (&first, &second)
    };
    winner
        .execute("COMMIT")
        .await
        .expect("the first committer commits");
    let grown = scalar(winner, "PRAGMA page_count").await;
    assert!(
        grown > base_pages + 10,
        "vacuity: the first commit must grow the file past the shared committed size \
         ({base_pages} -> {grown})"
    );
    let second_commit = loser.execute("COMMIT").await;
    assert!(
        second_commit.is_ok(),
        "bd-emim5 K1 (late_first={late_first}): a disjoint-table grower must commit the first \
         time after its peer's growth, got {second_commit:?}"
    );
    for conn in [&first, &second] {
        assert_eq!(scalar(conn, "SELECT count(*) FROM a").await, ROWS);
        assert_eq!(scalar(conn, "SELECT count(*) FROM b").await, ROWS);
    }
    first.close().await.expect("close first");
    second.close().await.expect("close second");

    let stock = stock_read(&db);
    assert_eq!(
        stock.integrity, "ok",
        "K1: stock integrity_check after both close (every page in a b-tree or free): {stock:?}"
    );
    assert_eq!((stock.rows_a, stock.rows_b), (ROWS, ROWS), "K1: stock rows");
    let reopened = open(&db).await;
    assert_eq!(
        fsqlite_integrity(&reopened).await,
        "ok",
        "K1: fsqlite reopen"
    );
    reopened.close().await.expect("close reopened");
}

#[test]
fn disjoint_growers_both_commit_first_time_late_allocator_commits_first() {
    asupersync::test_utils::run_test(|| async { k1(true).await });
}

#[test]
fn disjoint_growers_both_commit_first_time_early_allocator_commits_first() {
    asupersync::test_utils::run_test(|| async { k1(false).await });
}

// ---------------------------------------------------------------------------
// A peer's committed growth while a grower still holds its fresh pages
// ---------------------------------------------------------------------------

/// The holder (`a`) holds its growth; the peer (`b`) has committed its own growth.
/// Returns (holder, peer, the page count the peer's commit published, the base size).
async fn holder_and_committed_peer(db: &Path) -> (Connection, Connection, i64, i64) {
    let base_pages = create(db).await;
    let (holder, peer) = two_growers(db).await;
    exec(&peer, "COMMIT").await;
    let grown = scalar(&peer, "PRAGMA page_count").await;
    assert!(
        grown > base_pages + 10,
        "vacuity: the peer's commit must grow the file ({base_pages} -> {grown})"
    );
    (holder, peer, grown, base_pages)
}

/// The holder commits its growth over the peer's (relocated), and both close.
async fn holder_commits(holder: Connection, peer: Connection) {
    let commit = holder.execute("COMMIT").await;
    assert!(
        commit.is_ok(),
        "bd-emim5 step 2: the holder commits the first time after the peer's growth, got \
         {commit:?}"
    );
    assert_eq!(scalar(&holder, "SELECT count(*) FROM a").await, ROWS);
    holder.close().await.expect("close holder");
    peer.close().await.expect("close peer");
}

/// Live readers: a fresh fsqlite connection's integrity_check and row count of
/// `table`, and the same from a stock reader in another process.
async fn live_readers(db: &Path, out: &Path, table: &str) -> (String, i64, HashMap<String, String>) {
    let reader = open(db).await;
    let fsqlite_report = fsqlite_integrity(&reader).await;
    let rows = scalar(&reader, &format!("SELECT count(*) FROM {table}")).await;
    reader.close().await.expect("close reader");
    let child = spawn_child("stock_integrity", db, out, &[]);
    let report = read_report(out);
    reap(child);
    (fsqlite_report, rows, report)
}

#[test]
fn live_readers_see_a_clean_database_while_a_grower_holds_pages() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("k5.db");
        let (holder, peer, grown, _) = holder_and_committed_peer(&db).await;

        let (fsqlite_report, reader_rows, report) =
            live_readers(&db, &dir.path().join("stock1.out"), "b").await;
        assert_eq!(
            reader_rows, ROWS,
            "K5: the live fsqlite reader sees the peer's rows"
        );
        assert_eq!(
            fsqlite_report, "ok",
            "bd-emim5 K5: a live fsqlite reader's integrity_check while a grower holds pages \
             numbered below the peer's committed page count {grown}"
        );
        assert_eq!(
            field(&report, "rows_b"),
            ROWS.to_string(),
            "K5: the stock reader sees the peer's rows: {report:?}"
        );
        assert_eq!(
            field(&report, "integrity"),
            "ok",
            "bd-emim5 K5: a live stock reader's integrity_check (another process) while a grower \
             holds pages numbered below the peer's committed page count {grown}: {report:?}"
        );

        holder_commits(holder, peer).await;
        let (fsqlite_report, reader_rows, report) =
            live_readers(&db, &dir.path().join("stock2.out"), "a").await;
        assert_eq!(reader_rows, ROWS, "K5: the holder's rows after its commit");
        assert_eq!(
            fsqlite_report, "ok",
            "bd-emim5 K5: fsqlite integrity_check after the holder's relocated commit"
        );
        assert_eq!(
            (field(&report, "integrity"), field(&report, "rows_a")),
            ("ok", ROWS.to_string().as_str()),
            "bd-emim5 K5: stock integrity_check after the holder's relocated commit: {report:?}"
        );
    });
}

#[test]
fn crash_image_taken_while_a_grower_holds_pages_reads_clean_after_one_fsqlite_open() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("k4.db");
        let (holder, peer, grown, _) = holder_and_committed_peer(&db).await;

        let crash_dir = dir.path().join("crash");
        std::fs::create_dir(&crash_dir).expect("crash dir");
        let image = crash_dir.join("k4.db");
        let pairs = [
            (db.clone(), image.clone()),
            (companion(&db, "-wal"), companion(&image, "-wal")),
            (companion(&db, "-shm"), companion(&image, "-shm")),
            (hole_marker_path(&db), hole_marker_path(&image)),
            (
                migration_marker_path(&db_str(&db)),
                migration_marker_path(&db_str(&image)),
            ),
        ];
        let marker_published = hole_marker_path(&db).exists();
        for (from, to) in &pairs {
            if from.exists() {
                std::fs::copy(from, to).expect("copy companion");
            }
        }
        holder_commits(holder, peer).await;

        // Before any fsqlite open: the holder's fresh pages never reached the
        // file, so there is no hole to repair.
        let before = stock_read(&image);
        eprintln!(
            "EMIM5_K4 before_fsqlite_open grown={grown} page_count={} freelist_count={} \
             marker={marker_published} integrity={:?}",
            before.page_count,
            before.freelist_count,
            before.integrity.lines().take(4).collect::<Vec<_>>()
        );
        assert_eq!(
            before.integrity, "ok",
            "bd-emim5 K4: the crash image must read clean before any fsqlite open: {before:?}"
        );
        let conn = open(&image).await;
        assert_eq!(
            scalar(&conn, "SELECT count(*) FROM b").await,
            ROWS,
            "K4: the peer's committed rows survive"
        );
        conn.close().await.expect("close image");
        let after = stock_read(&image);
        assert_eq!(
            after.integrity, "ok",
            "bd-emim5 K4: the crash image must read clean after one fsqlite open (before: {before:?})"
        );
        assert_eq!(after.rows_b, ROWS, "K4: stock rows after the open");

        let live = stock_read(&db);
        assert_eq!(
            (live.integrity.as_str(), live.rows_a, live.rows_b),
            ("ok", ROWS, ROWS),
            "bd-emim5 K4: the live file after the holder's relocated commit: {live:?}"
        );
    });
}

// ---------------------------------------------------------------------------
// Step 2: one keeper per pointer kind the relocation rewrites
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    RightChild,
    LeftChild,
    OverflowHead,
    OverflowNext,
}

/// `b`'s committed rows, the second committer's rows (id, payload length), and the
/// exact number of fresh pages they take when it is known.
type Shape = (Vec<(i64, usize)>, Vec<(i64, usize)>, Option<i64>);

fn shape(kind: Kind) -> Shape {
    match kind {
        // About 13 rows of 300 bytes per leaf: 60 rows make a root over five
        // leaves. Thirteen more at the right edge add exactly one leaf, which
        // becomes the root's right child.
        Kind::RightChild => (
            (1..=60).map(|id| (id, 300)).collect(),
            (61..=73).map(|id| (id, 300)).collect(),
            None,
        ),
        // 120 rows keyed 10, 20, .., 1200 make a root over about ten leaves.
        // Thirteen keys inside the first leaf's range split that leaf; its new
        // sibling hangs off a divider cell (a left child), while the root's right
        // child stays the committed last leaf.
        Kind::LeftChild => (
            (1..=120).map(|i| (i * 10, 300)).collect(),
            (1..=9).chain(11..=14).map(|id| (id, 300)).collect(),
            None,
        ),
        // A 4200-byte row keeps 489 bytes on the leaf and needs one overflow page.
        // Three of them fit on `b`'s committed root leaf, so the fresh pages are
        // exactly those three overflow pages, each named by a cell.
        Kind::OverflowHead => (
            vec![(1, 100), (2, 100)],
            (3..=5).map(|id| (id, 4_200)).collect(),
            Some(3),
        ),
        // A 10000-byte row keeps 1816 bytes on the leaf and needs two overflow
        // pages: the cell names the first, the first names the second. Two such
        // rows fit on the committed root leaf: four fresh pages.
        Kind::OverflowNext => (
            vec![(1, 100)],
            (2..=3).map(|id| (id, 10_000)).collect(),
            Some(4),
        ),
    }
}

/// The interior-page pointers of `table`'s root in the checkpointed file:
/// (right child, left child of every cell).
fn raw_root_pointers(db: &Path, table: &str) -> (u32, Vec<u32>) {
    {
        let stock = rusqlite::Connection::open(db).expect("stock rw open");
        stock.busy_timeout(BUSY_TIMEOUT).expect("stock busy");
        let (busy, _, _): (i64, i64, i64) = stock
            .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })
            .expect("stock checkpoint");
        assert_eq!(busy, 0, "the stock checkpoint completes");
    }
    let root = u32::try_from(stock_i64(
        db,
        &format!("SELECT rootpage FROM sqlite_master WHERE name = '{table}'"),
    ))
    .expect("root page");
    let file = std::fs::read(db).expect("read the checkpointed file");
    let page_size = match u16::from_be_bytes([file[16], file[17]]) {
        1 => 65_536,
        size => usize::from(size),
    };
    let page = &file[(root as usize - 1) * page_size..root as usize * page_size];
    assert_eq!(page[0], 0x05, "{table}'s root is an interior table page");
    let cells = usize::from(u16::from_be_bytes([page[3], page[4]]));
    let right = u32::from_be_bytes(page[8..12].try_into().expect("right child"));
    let lefts = (0..cells)
        .map(|i| {
            let at = usize::from(u16::from_be_bytes([page[12 + 2 * i], page[13 + 2 * i]]));
            u32::from_be_bytes(page[at..at + 4].try_into().expect("left child"))
        })
        .collect();
    (right, lefts)
}

async fn pointer_kind_case(kind: Kind) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("kind.db");
    let (committed, fresh_rows, expected_fresh) = shape(kind);
    let base = {
        let setup_sql = [
            "CREATE TABLE a(id INTEGER PRIMARY KEY, pad TEXT)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, pad TEXT)",
        ];
        create_with(&db, &setup_sql).await;
        let setup = open(&db).await;
        exec(&setup, "BEGIN").await;
        for &(id, len) in &committed {
            insert_rows(&setup, "b", std::iter::once(id), len).await;
        }
        exec(&setup, "COMMIT").await;
        let pages = scalar(&setup, "PRAGMA page_count").await;
        setup.close().await.expect("close setup");
        pages
    };

    let first = open(&db).await;
    let second = open(&db).await;
    exec(&first, "BEGIN CONCURRENT").await;
    exec(&second, "BEGIN CONCURRENT").await;
    for &(id, len) in &fresh_rows {
        insert_rows(&second, "b", std::iter::once(id), len).await;
    }
    insert_rows(&first, "a", 1..=GROWTH_ROWS, GROWTH_PAD).await;
    exec(&first, "COMMIT").await;
    let grown = scalar(&first, "PRAGMA page_count").await;

    let second_commit = second.execute("COMMIT").await;
    assert!(
        second_commit.is_ok(),
        "bd-emim5 step 2 ({kind:?}): the second committer's fresh pages are renumbered past \
         the first's growth and it commits the first time, got {second_commit:?}"
    );
    let final_pages = scalar(&second, "PRAGMA page_count").await;
    let fresh = final_pages - grown;
    match expected_fresh {
        Some(expected) => assert_eq!(
            fresh, expected,
            "vacuity ({kind:?}): the second committer's fresh pages are exactly the pages of \
             this kind (base {base}, first grew to {grown}, final {final_pages})"
        ),
        None => assert!(
            fresh >= 1,
            "vacuity ({kind:?}): the second committer took fresh pages (base {base}, first \
             grew to {grown}, final {final_pages})"
        ),
    }
    assert!(
        fresh <= grown - base,
        "vacuity ({kind:?}): the first's growth ({base} -> {grown}) covers every fresh number \
         of the second ({fresh}), so an unrewritten pointer names a page of table a"
    );
    first.close().await.expect("close first");
    second.close().await.expect("close second");

    // Stock SQLite first (condition 4: a pointer left unrewritten is caught by
    // stock's integrity_check), then fsqlite's own reading of the same file.
    let integrity = stock_integrity_of(&stock_ro(&db));
    assert_eq!(
        integrity, "ok",
        "bd-emim5 step 2 ({kind:?}): stock integrity_check after the relocated commit"
    );
    let stock = stock_read(&db);
    assert_eq!(
        (stock.rows_a, stock.rows_b),
        (
            GROWTH_ROWS,
            i64::try_from(committed.len() + fresh_rows.len()).expect("rows")
        ),
        "({kind:?}) stock rows"
    );
    for &(id, len) in committed.iter().chain(&fresh_rows) {
        assert_eq!(
            stock_text(&db, &format!("SELECT pad FROM b WHERE id = {id}")),
            payload("b", id, len),
            "({kind:?}) stock reads b row {id} back"
        );
    }
    let reopened = open(&db).await;
    assert_eq!(
        fsqlite_integrity(&reopened).await,
        "ok",
        "({kind:?}) fsqlite reopen"
    );
    for &(id, len) in committed.iter().chain(&fresh_rows) {
        assert_eq!(
            text_scalar(&reopened, &format!("SELECT pad FROM b WHERE id = {id}")).await,
            payload("b", id, len),
            "({kind:?}) fsqlite reads b row {id} back"
        );
    }
    reopened.close().await.expect("close reopened");

    // The pointer this keeper is about really named a fresh page.
    match kind {
        Kind::RightChild => {
            let (right, _) = raw_root_pointers(&db, "b");
            assert!(
                i64::from(right) > grown,
                "vacuity: b's root's right child {right} is one of the relocated pages (> {grown})"
            );
        }
        Kind::LeftChild => {
            let (right, lefts) = raw_root_pointers(&db, "b");
            assert!(
                i64::from(right) <= base,
                "vacuity: b's root's right child {right} stays a committed leaf (<= {base})"
            );
            assert!(
                lefts.iter().any(|&left| i64::from(left) > grown),
                "vacuity: a left child of b's root is one of the relocated pages (> {grown}): \
                 {lefts:?}"
            );
        }
        Kind::OverflowHead | Kind::OverflowNext => {}
    }
}

#[test]
fn relocation_rewrites_an_interior_right_child() {
    asupersync::test_utils::run_test(|| async { pointer_kind_case(Kind::RightChild).await });
}

#[test]
fn relocation_rewrites_an_interior_left_child() {
    asupersync::test_utils::run_test(|| async { pointer_kind_case(Kind::LeftChild).await });
}

#[test]
fn relocation_rewrites_a_cell_overflow_head() {
    asupersync::test_utils::run_test(|| async { pointer_kind_case(Kind::OverflowHead).await });
}

#[test]
fn relocation_rewrites_an_overflow_next_pointer() {
    asupersync::test_utils::run_test(|| async { pointer_kind_case(Kind::OverflowNext).await });
}

// ---------------------------------------------------------------------------
// Step 2 fallbacks: refused as before, and the retry commits
// ---------------------------------------------------------------------------

/// The second transaction's refusal, wherever it comes (a statement or COMMIT);
/// panics if it commits over the first's growth.
async fn second_is_refused(second: &Connection, statements: &[String], what: &str) -> FrankenError {
    for sql in statements {
        if let Err(error) = second.execute(sql).await {
            return error;
        }
    }
    match second.execute("COMMIT").await {
        Ok(_) => panic!(
            "bd-emim5 step 2 fallback ({what}): this transaction must not commit over its \
             peer's growth; relocation does not apply to it"
        ),
        Err(error) => error,
    }
}

async fn retry_commits(conn: &Connection, statements: &[String]) {
    conn.execute("ROLLBACK").await.ok();
    exec(conn, "BEGIN CONCURRENT").await;
    for sql in statements {
        exec(conn, sql).await;
    }
    exec(conn, "COMMIT").await;
}

fn inserts(table: &str, ids: impl Iterator<Item = i64>, len: usize) -> Vec<String> {
    ids.map(|id| {
        format!(
            "INSERT INTO {table}(id, pad) VALUES ({id}, '{}')",
            payload(table, id, len)
        )
    })
    .collect()
}

#[test]
fn auto_vacuum_growers_stay_refused_and_retry() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("av.db");
        create_with(
            &db,
            &[
                "PRAGMA auto_vacuum=FULL",
                "CREATE TABLE a(id INTEGER PRIMARY KEY, pad TEXT)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, pad TEXT)",
            ],
        )
        .await;
        let first = open(&db).await;
        let second = open_ms(&db, 200).await;
        assert_eq!(
            scalar(&first, "PRAGMA auto_vacuum").await,
            1,
            "vacuity: pointer maps are on"
        );
        exec(&first, "BEGIN CONCURRENT").await;
        exec(&second, "BEGIN CONCURRENT").await;
        insert_rows(&first, "a", 1..=GROWTH_ROWS, GROWTH_PAD).await;
        let second_sql = inserts("b", 1..=100, GROWTH_PAD);
        let mut refused = None;
        for sql in &second_sql {
            if let Err(error) = second.execute(sql).await {
                refused = Some(error);
                break;
            }
        }
        exec(&first, "COMMIT").await;
        let error = match refused {
            Some(error) => error,
            None => second_is_refused(&second, &[], "auto_vacuum").await,
        };
        assert!(
            is_refusal(&error),
            "auto_vacuum: the second grower is refused (Busy at a statement or BusySnapshot), \
             got {error:?}"
        );
        retry_commits(&second, &second_sql).await;
        first.close().await.expect("close first");
        second.close().await.expect("close second");
        let stock = stock_read(&db);
        assert_eq!(stock.integrity, "ok", "auto_vacuum: stock integrity: {stock:?}");
        assert_eq!((stock.rows_a, stock.rows_b), (GROWTH_ROWS, 100));
    });
}

#[test]
fn a_grower_that_freed_a_fresh_page_stays_refused_and_retries() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("freed.db");
        create(&db).await;
        let first = open(&db).await;
        let second = open(&db).await;
        exec(&first, "BEGIN CONCURRENT").await;
        exec(&second, "BEGIN CONCURRENT").await;
        let mut second_sql = inserts("b", 1..=200, GROWTH_PAD);
        second_sql.push("DELETE FROM b WHERE id > 20".to_owned());
        for sql in &second_sql {
            exec(&second, sql).await;
        }
        insert_rows(&first, "a", 1..=GROWTH_ROWS, GROWTH_PAD).await;
        exec(&first, "COMMIT").await;
        let error = second_is_refused(&second, &[], "freed fresh page").await;
        assert!(
            matches!(error, FrankenError::BusySnapshot { .. }),
            "freed fresh page: the second grower freed fresh pages and is refused at COMMIT, \
             got {error:?}"
        );
        retry_commits(&second, &second_sql).await;
        first.close().await.expect("close first");
        second.close().await.expect("close second");
        let stock = stock_read(&db);
        assert_eq!(stock.integrity, "ok", "freed fresh page: stock integrity: {stock:?}");
        assert_eq!((stock.rows_a, stock.rows_b), (GROWTH_ROWS, 20));
    });
}

/// A grower that frees EVERY fresh page it took keeps no fresh frame for the
/// EOF-growth gate to see, so its COMMIT must still track, lock and check its
/// freed private pages (bd-t26cs frees them without the statement-time lock):
/// the peer committed live pages under the same numbers, and publishing them as
/// free would put the peer's pages on the freelist.
#[test]
fn a_grower_that_freed_every_fresh_page_stays_refused_and_retries() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("freed_all.db");
        let base_pages = create(&db).await;
        let first = open(&db).await;
        let second = open(&db).await;
        exec(&first, "BEGIN CONCURRENT").await;
        exec(&second, "BEGIN CONCURRENT").await;
        let mut second_sql = inserts("b", 1..=200, GROWTH_PAD);
        second_sql.push("DELETE FROM b".to_owned());
        for sql in &second_sql {
            exec(&second, sql).await;
        }
        insert_rows(&first, "a", 1..=GROWTH_ROWS, GROWTH_PAD).await;
        exec(&first, "COMMIT").await;
        let grown = scalar(&first, "PRAGMA page_count").await;
        assert!(
            grown > base_pages + 10,
            "vacuity: the peer's committed growth covers the freed fresh numbers \
             ({base_pages} -> {grown})"
        );
        let error = second_is_refused(&second, &[], "every fresh page freed").await;
        assert!(
            matches!(error, FrankenError::BusySnapshot { .. }),
            "every fresh page freed: the second grower is refused at COMMIT, got {error:?}"
        );
        retry_commits(&second, &second_sql).await;
        first.close().await.expect("close first");
        second.close().await.expect("close second");
        let stock = stock_read(&db);
        assert_eq!(
            stock.integrity, "ok",
            "every fresh page freed: stock integrity: {stock:?}"
        );
        assert_eq!((stock.rows_a, stock.rows_b), (GROWTH_ROWS, 0));
        // The retry replays the same statements alone, and a sole commit returns
        // its freed end-of-file tail to EOF (bd-emim5 B1) or publishes it free;
        // either way no page is live past the peer's growth.
        assert_eq!(
            stock.page_count - stock.freelist_count,
            grown,
            "vacuity: every fresh page the retry took was freed: {stock:?}"
        );
        let reopened = open(&db).await;
        assert_eq!(fsqlite_integrity(&reopened).await, "ok");
        reopened.close().await.expect("close reopened");
    });
}

/// A database for the cross-process keepers: `a` with five committed rows on its
/// root leaf, `b` empty, and `c` for the peer process.
async fn create_for_peer_process(db: &Path) -> i64 {
    let pages = create_with(
        db,
        &[
            "CREATE TABLE a(id INTEGER PRIMARY KEY, pad TEXT)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, pad TEXT)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY, pad TEXT)",
        ],
    )
    .await;
    let setup = open(db).await;
    insert_rows(&setup, "a", 1..=5, 50).await;
    setup.close().await.expect("close setup");
    pages
}

/// Runs a stock writer in another process to completion; returns its report.
fn peer_process(role: &str, db: &Path, out: &Path) -> HashMap<String, String> {
    let child = spawn_child(role, db, out, &[]);
    let report = read_report(out);
    reap(child);
    assert_eq!(field(&report, "ok"), "1", "peer process {role}: {report:?}");
    report
}

#[test]
fn a_grower_that_created_a_table_stays_refused_and_retries() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("ddl.db");
        create_for_peer_process(&db).await;
        let conn = open(&db).await;
        exec(&conn, "BEGIN CONCURRENT").await;
        let mut sql = vec!["CREATE TABLE d(id INTEGER PRIMARY KEY, pad TEXT)".to_owned()];
        sql.extend(inserts("d", 1..=50, GROWTH_PAD));
        for statement in &sql {
            exec(&conn, statement).await;
        }
        peer_process("stock_grow", &db, &dir.path().join("peer.out"));
        let error = second_is_refused(&conn, &[], "created a table").await;
        assert!(
            is_refusal(&error),
            "created a table: refused at COMMIT, got {error:?}"
        );
        retry_commits(&conn, &sql).await;
        assert_eq!(scalar(&conn, "SELECT count(*) FROM d").await, 50);
        conn.close().await.expect("close");
        let stock = stock_ro(&db);
        assert_eq!(stock_integrity_of(&stock), "ok", "created a table: stock integrity");
        let count = |sql: &str| -> i64 { stock.query_row(sql, [], |r| r.get(0)).expect(sql) };
        assert_eq!(count("SELECT count(*) FROM c"), GROWTH_ROWS);
        assert_eq!(count("SELECT count(*) FROM d"), 50);
    });
}

#[test]
fn a_grower_relocates_past_a_peer_process_growth() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("xproc.db");
        create_for_peer_process(&db).await;
        let conn = open(&db).await;
        exec(&conn, "BEGIN CONCURRENT").await;
        insert_rows(&conn, "b", 1..=GROWTH_ROWS, GROWTH_PAD).await;
        let report = peer_process("stock_grow", &db, &dir.path().join("peer.out"));
        let grown: i64 = field(&report, "page_count").parse().expect("peer page_count");
        let commit = conn.execute("COMMIT").await;
        assert!(
            commit.is_ok(),
            "bd-emim5 step 2: a grower commits the first time past growth a peer PROCESS \
             committed (the floor is read under the cross-process append lock), got {commit:?}"
        );
        let final_pages = scalar(&conn, "PRAGMA page_count").await;
        assert!(
            final_pages > grown + 10,
            "vacuity: the grower's pages were renumbered past the peer's ({grown} -> {final_pages})"
        );
        conn.close().await.expect("close");
        let stock = stock_ro(&db);
        assert_eq!(stock_integrity_of(&stock), "ok", "peer process: stock integrity");
        let count = |sql: &str| -> i64 { stock.query_row(sql, [], |r| r.get(0)).expect(sql) };
        assert_eq!(count("SELECT count(*) FROM b"), GROWTH_ROWS);
        assert_eq!(count("SELECT count(*) FROM c"), GROWTH_ROWS);
        for id in [1, GROWTH_ROWS / 2, GROWTH_ROWS] {
            assert_eq!(
                stock_text(&db, &format!("SELECT pad FROM b WHERE id = {id}")),
                payload("b", id, GROWTH_PAD)
            );
        }
    });
}

/// S3 gate keeper: a relocatable grower that also wrote a committed page a peer
/// process changed is still refused (the conflict scan runs on the relocated batch).
#[test]
fn a_relocatable_grower_over_a_page_a_peer_process_changed_stays_refused() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("s3.db");
        create_for_peer_process(&db).await;
        let conn = open(&db).await;
        exec(&conn, "BEGIN CONCURRENT").await;
        let sql = inserts("a", 6..=GROWTH_ROWS, GROWTH_PAD);
        for statement in &sql {
            exec(&conn, statement).await;
        }
        peer_process("stock_update_and_grow", &db, &dir.path().join("peer.out"));
        let error = second_is_refused(&conn, &[], "a page the peer changed").await;
        assert!(
            matches!(error, FrankenError::BusySnapshot { .. }),
            "S3: a grower that wrote a's committed root leaf, which the peer process also \
             changed, is refused, got {error:?}"
        );
        retry_commits(&conn, &sql).await;
        conn.close().await.expect("close");
        assert_eq!(
            stock_text(&db, "SELECT pad FROM a WHERE id = 1"),
            "peer",
            "S3: the peer's committed update survives"
        );
        assert_eq!(stock_i64(&db, "SELECT count(*) FROM a"), GROWTH_ROWS);
        assert_eq!(stock_integrity_of(&stock_ro(&db)), "ok", "S3: stock integrity");
    });
}

/// S4 gate keeper: a peer process that changed page 1 beyond its page count still
/// refuses a grower (its page 1 is never written over the peer's).
#[test]
fn a_relocatable_grower_after_a_peer_process_changed_page_one_stays_refused() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("s4.db");
        create_for_peer_process(&db).await;
        let conn = open(&db).await;
        exec(&conn, "BEGIN CONCURRENT").await;
        let sql = inserts("b", 1..=GROWTH_ROWS, GROWTH_PAD);
        for statement in &sql {
            exec(&conn, statement).await;
        }
        peer_process(
            "stock_user_version_and_grow",
            &db,
            &dir.path().join("peer.out"),
        );
        let error = second_is_refused(&conn, &[], "page 1 changed").await;
        assert!(
            matches!(error, FrankenError::BusySnapshot { .. }),
            "S4: a grower whose snapshot page 1 differs from the durable one beyond the page \
             count is refused, got {error:?}"
        );
        retry_commits(&conn, &sql).await;
        conn.close().await.expect("close");
        assert_eq!(
            stock_i64(&db, "PRAGMA user_version"),
            7,
            "S4: the peer's page-1 change survives"
        );
        assert_eq!(stock_i64(&db, "SELECT count(*) FROM b"), GROWTH_ROWS);
        assert_eq!(stock_integrity_of(&stock_ro(&db)), "ok", "S4: stock integrity");
    });
}

// ---------------------------------------------------------------------------
// Step 2 and SSI
// ---------------------------------------------------------------------------

/// A's real out-edge (it read c's row, which C then changed and committed) plus a
/// false in-edge from B's reads of B's own fresh pages (which share their numbers
/// with A's fresh pages) would make A a pivot. B's private reads must not count.
#[test]
fn a_growers_reads_of_its_own_fresh_pages_give_no_conflict_edge() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("ssi.db");
        create_with(
            &db,
            &[
                "CREATE TABLE a(id INTEGER PRIMARY KEY, pad TEXT)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, pad TEXT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO c(id, v) VALUES (1, 0)",
            ],
        )
        .await;
        let a = open(&db).await;
        let b = open(&db).await;
        let c = open(&db).await;
        for conn in [&a, &b] {
            assert_eq!(
                scalar(conn, "PRAGMA fsqlite.serializable").await,
                1,
                "vacuity: serializable (SSI) commits"
            );
        }
        exec(&a, "BEGIN CONCURRENT").await;
        insert_rows(&a, "a", 1..=200, GROWTH_PAD).await;
        assert_eq!(scalar(&a, "SELECT v FROM c WHERE id = 1").await, 0);
        exec(&b, "BEGIN CONCURRENT").await;
        insert_rows(&b, "b", 1..=200, GROWTH_PAD).await;
        assert_eq!(scalar(&b, "SELECT count(*) FROM b").await, 200);
        assert_eq!(
            scalar(&b, "SELECT sum(length(pad)) FROM b").await,
            200 * i64::try_from(GROWTH_PAD).expect("pad")
        );
        exec(&c, "UPDATE c SET v = 1 WHERE id = 1").await;
        let a_commit = a.execute("COMMIT").await;
        assert!(
            a_commit.is_ok(),
            "bd-emim5 step 2 SSI: A's only real edge is its read of c; B's reads of B's own fresh \
             pages must not make A a pivot, got {a_commit:?}"
        );
        let b_commit = b.execute("COMMIT").await;
        assert!(
            b_commit.is_ok(),
            "bd-emim5 step 2 SSI: B commits the first time (relocated), got {b_commit:?}"
        );
        a.close().await.expect("close a");
        b.close().await.expect("close b");
        c.close().await.expect("close c");
        let stock = stock_ro(&db);
        assert_eq!(stock_integrity_of(&stock), "ok", "SSI: stock integrity");
        let count = |sql: &str| -> i64 { stock.query_row(sql, [], |r| r.get(0)).expect(sql) };
        assert_eq!(
            (
                count("SELECT count(*) FROM a"),
                count("SELECT count(*) FROM b"),
                count("SELECT v FROM c WHERE id = 1")
            ),
            (200, 200, 1)
        );
    });
}

/// Negative case: a real write skew under SSI still aborts one transaction.
#[test]
fn a_real_write_skew_still_aborts_under_ssi() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = dir.path().join("skew.db");
        create_with(
            &db,
            &[
                "CREATE TABLE t1(id INTEGER PRIMARY KEY, v INTEGER)",
                "CREATE TABLE t2(id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO t1(id, v) VALUES (1, 0)",
                "INSERT INTO t2(id, v) VALUES (1, 0)",
            ],
        )
        .await;
        let x = open(&db).await;
        let y = open(&db).await;
        exec(&x, "BEGIN CONCURRENT").await;
        assert_eq!(scalar(&x, "SELECT v FROM t2 WHERE id = 1").await, 0);
        exec(&x, "UPDATE t1 SET v = 1 WHERE id = 1").await;
        exec(&y, "BEGIN CONCURRENT").await;
        assert_eq!(scalar(&y, "SELECT v FROM t1 WHERE id = 1").await, 0);
        exec(&y, "UPDATE t2 SET v = 1 WHERE id = 1").await;
        // SSI aborts one of the two (fsqlite aborts the pivot, which may be the
        // first committer); never both commit.
        let x_commit = x.execute("COMMIT").await;
        if x_commit.is_err() {
            x.execute("ROLLBACK").await.ok();
        }
        let y_commit = y.execute("COMMIT").await;
        if y_commit.is_err() {
            y.execute("ROLLBACK").await.ok();
        }
        for refused in [&x_commit, &y_commit].into_iter().filter_map(|r| r.as_ref().err()) {
            assert!(is_refusal(refused), "SSI negative case: a refusal, got {refused:?}");
        }
        assert_eq!(
            u8::from(x_commit.is_ok()) + u8::from(y_commit.is_ok()),
            1,
            "SSI negative case: x read t2 and wrote t1, y read t1 and wrote t2; serializable \
             commits refuse exactly one of them, got x {x_commit:?}, y {y_commit:?}"
        );
        x.close().await.expect("close x");
        y.close().await.expect("close y");
        let stock = stock_ro(&db);
        let v = |sql: &str| -> i64 { stock.query_row(sql, [], |r| r.get(0)).expect(sql) };
        assert_eq!(
            v("SELECT v FROM t1 WHERE id = 1") + v("SELECT v FROM t2 WHERE id = 1"),
            1,
            "SSI negative case: only one write of the skew survives"
        );
    });
}

// ---------------------------------------------------------------------------
// Child processes (stock SQLite that is not this process)
// ---------------------------------------------------------------------------

fn spawn_child(role: &str, db: &Path, out: &Path, env: &[(&str, &str)]) -> Child {
    let mut command = Command::new(std::env::current_exe().expect("test binary"));
    command
        .args([
            "--exact",
            "emim5_child_entry",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("EMIM5_CHILD_ROLE", role)
        .env("EMIM5_CHILD_DB", db)
        .env("EMIM5_CHILD_OUT", out)
        .env("RUST_MIN_STACK", "8388608")
        .stdin(Stdio::null());
    for (key, value) in env {
        command.env(key, value);
    }
    command.spawn().expect("spawn child")
}

fn read_report(out: &Path) -> HashMap<String, String> {
    let started = Instant::now();
    while !out.exists() {
        assert!(
            started.elapsed() < Duration::from_secs(90),
            "child report {} never appeared",
            out.display()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    std::fs::read_to_string(out)
        .expect("read child report")
        .lines()
        .filter_map(|line| line.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect()
}

fn reap(mut child: Child) {
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().expect("wait child") {
            assert!(status.success(), "child exited with {status}");
            return;
        }
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "child did not exit"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn field<'a>(report: &'a HashMap<String, String>, key: &str) -> &'a str {
    report.get(key).map_or("", String::as_str)
}

fn publish_report(out: &Path, text: &str) {
    let staging = out.with_extension("tmp");
    std::fs::write(&staging, text).expect("write child report");
    std::fs::rename(&staging, out).expect("publish child report");
}

/// A stock writer: `prelude` in its own statements, then `GROWTH_ROWS` rows into
/// `c` (and `body`) in one IMMEDIATE transaction.
fn stock_write(db: &Path, prelude: &[&str], body: &[&str]) -> i64 {
    let stock = rusqlite::Connection::open(db).expect("stock rw open");
    stock
        .busy_timeout(Duration::from_secs(10))
        .expect("stock busy");
    for sql in prelude {
        stock.execute_batch(sql).expect(sql);
    }
    stock.execute_batch("BEGIN IMMEDIATE").expect("stock begin");
    for sql in body {
        stock.execute_batch(sql).expect(sql);
    }
    for id in 1..=GROWTH_ROWS {
        stock
            .execute(
                "INSERT INTO c(id, pad) VALUES (?1, ?2)",
                rusqlite::params![id, payload("c", id, GROWTH_PAD)],
            )
            .expect("stock insert c");
    }
    stock.execute_batch("COMMIT").expect("stock commit");
    stock
        .query_row("PRAGMA page_count", [], |row| row.get(0))
        .expect("stock page_count")
}

/// Re-run of this binary as a stock process; a no-op in the normal run.
#[test]
fn emim5_child_entry() {
    let Ok(role) = std::env::var("EMIM5_CHILD_ROLE") else {
        return;
    };
    let db = PathBuf::from(std::env::var("EMIM5_CHILD_DB").expect("child db"));
    let out = PathBuf::from(std::env::var("EMIM5_CHILD_OUT").expect("child out"));
    let text = match role.as_str() {
        "stock_integrity" => {
            let report = stock_read(&db);
            // One key per line; the integrity report's own newlines become " | ".
            format!(
                "integrity={}\npage_count={}\nfreelist_count={}\nrows_a={}\nrows_b={}\n",
                report.integrity.replace('\n', " | "),
                report.page_count,
                report.freelist_count,
                report.rows_a,
                report.rows_b
            )
        }
        "stock_grow" => format!("ok=1\npage_count={}\n", stock_write(&db, &[], &[])),
        "stock_update_and_grow" => format!(
            "ok=1\npage_count={}\n",
            stock_write(&db, &[], &["UPDATE a SET pad = 'peer' WHERE id = 1"])
        ),
        "stock_user_version_and_grow" => format!(
            "ok=1\npage_count={}\n",
            stock_write(&db, &["PRAGMA user_version = 7"], &[])
        ),
        other => panic!("unknown child role {other}"),
    };
    publish_report(&out, &text);
}
