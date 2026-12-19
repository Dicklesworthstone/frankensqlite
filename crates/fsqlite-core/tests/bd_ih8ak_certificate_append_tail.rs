#![recursion_limit = "512"]

//! bd-ih8ak — a held certificate append descriptor must not trust its tail
//! past another writer's append.
//!
//! A commit that grows the database appends one record to the `-wal-cert`
//! sidecar. (Since bd-r919y a single commit that does not grow it, once its
//! WAL generation has an authorized record, appends none: its commit marker is
//! counted after the newest record, like a stock commit's.) A backend keeps
//! the sidecar's write descriptor between appends and skips the scan for a
//! safe append boundary when the sidecar still ends where the backend's own
//! last record ended. Two connections that alternate appends each see the
//! sidecar grow behind their back: a backend that appended at its remembered
//! offset regardless would overwrite the other connection's record, and
//! nothing a reader does would notice, because a commit without its record is
//! read as a record-less tail commit.
//!
//! So this reads the sidecar itself: after any interleaving of growing and
//! single commits from two connections, every growing commit has added exactly
//! one record, ending at the WAL's last frame, and the records stay decodable,
//! in WAL order and without overlap.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Barrier};

use asupersync::runtime::RuntimeBuilder;
use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;
use fsqlite_wal::parallel_wal::ParallelWalDurableCertificateRecord;

/// Run `future` to completion on a fresh current-thread runtime and return
/// its output (`run_test` discards it).
fn block_on<F: std::future::Future>(future: F) -> F::Output {
    RuntimeBuilder::current_thread()
        .build()
        .expect("build runtime")
        .block_on(future)
}

const WAL_HEADER_BYTES: u64 = 32;
const WAL_FRAME_BYTES: u64 = 24 + 4096;

async fn open(path: &str) -> Connection {
    let conn = Connection::open(path).await.expect("open");
    conn.execute("PRAGMA busy_timeout=10000")
        .await
        .expect("busy_timeout");
    // No checkpoint may reset the WAL generation while the test counts
    // records: the first append of a new generation compacts the sidecar.
    conn.execute("PRAGMA wal_autocheckpoint=0")
        .await
        .expect("wal_autocheckpoint");
    conn
}

/// Every record of the sidecar, oldest first, as `(first frame, last frame)`.
fn sidecar_intervals(db_path: &str) -> Vec<(u64, u64)> {
    let bytes = std::fs::read(format!("{db_path}-wal-cert")).expect("read sidecar");
    let footer = ParallelWalDurableCertificateRecord::LENGTH_FOOTER_SIZE;
    let mut end = bytes.len();
    let mut intervals = Vec::new();
    while end > 0 {
        assert!(end >= footer, "sidecar ends inside a length footer at {end}");
        let length = u32::from_le_bytes(bytes[end - footer..end].try_into().expect("footer"));
        let length = usize::try_from(length).expect("record length");
        assert!(
            length >= footer && length <= end,
            "record ending at {end} declares {length} bytes"
        );
        let record = ParallelWalDurableCertificateRecord::from_bytes(&bytes[end - length..end])
            .unwrap_or_else(|error| panic!("record ending at {end} does not decode: {error}"));
        intervals.push((record.wal_frame_start, record.wal_frame_end));
        end -= length;
    }
    intervals.reverse();
    intervals
}

fn wal_frame_count(db_path: &str) -> u64 {
    let size = std::fs::metadata(format!("{db_path}-wal"))
        .expect("stat wal")
        .len();
    (size - WAL_HEADER_BYTES) / WAL_FRAME_BYTES
}

/// The sidecar's records in WAL order without overlap, none past the WAL's
/// last frame; returns their intervals.
fn assert_ordered_records(db_path: &str, context: &str) -> Vec<(u64, u64)> {
    let intervals = sidecar_intervals(db_path);
    for &(start, end) in &intervals {
        assert!(
            start >= 1 && start <= end,
            "{context}: a record covers a nonempty frame interval, got {intervals:?}"
        );
    }
    for pair in intervals.windows(2) {
        assert!(
            pair[1].0 > pair[0].1,
            "{context}: records follow each other without overlap, got {intervals:?}"
        );
    }
    assert!(
        intervals
            .last()
            .is_none_or(|interval| interval.1 <= wal_frame_count(db_path)),
        "{context}: no record ends past the WAL's last frame, got {intervals:?}"
    );
    intervals
}

#[test]
fn alternating_writers_append_one_certificate_record_per_growing_commit() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("cert.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT, pad BLOB)")
            .await
            .expect("ddl");
        a.execute("INSERT INTO t(who) VALUES ('a')")
            .await
            .expect("first row");
        let b = open(&path).await;

        let mut records = assert_ordered_records(&path, "after setup").len();
        assert!(records >= 1, "the setup commits left records");

        // Upper case: a commit that grows the database by overflow pages,
        // which always carries a record. Lower case: a one-row commit, which
        // carries one only when it cannot take the record-less path. Runs of
        // one writer (its own tail stays valid) are broken by the other (the
        // tail it remembered is no longer the sidecar's end).
        let schedule = "AAbbABabaBBbbAAabBAaBab";
        let mut record_less_commits = 0_usize;
        for (step, code) in schedule.chars().enumerate() {
            let who = code.to_ascii_lowercase();
            let grows = code.is_ascii_uppercase();
            let conn = if who == 'a' { &a } else { &b };
            let sql = if grows {
                format!("INSERT INTO t(who, pad) VALUES ('{who}', zeroblob(9000))")
            } else {
                format!("INSERT INTO t(who) VALUES ('{who}')")
            };
            conn.execute(&sql)
                .await
                .unwrap_or_else(|error| panic!("step {step} writer {code}: {error}"));
            let context = format!("step {step} writer {code}");
            let intervals = assert_ordered_records(&path, &context);
            if grows {
                assert_eq!(
                    intervals.len(),
                    records + 1,
                    "{context}: a growing commit appends exactly one record, got {intervals:?}"
                );
                assert_eq!(
                    intervals.last().map(|interval| interval.1),
                    Some(wal_frame_count(&path)),
                    "{context}: the growing commit's record ends at the WAL's last frame"
                );
            } else {
                assert!(
                    intervals.len() == records || intervals.len() == records + 1,
                    "{context}: a commit appends at most one record ({records} before), \
                     got {intervals:?}"
                );
                if intervals.len() == records {
                    record_less_commits += 1;
                }
            }
            records = intervals.len();
        }
        assert!(
            record_less_commits > 0,
            "bd-r919y: some one-row commit after the generation's record carried no record"
        );

        let expected_rows = 1 + i64::try_from(schedule.len()).expect("schedule length");
        for (name, conn) in [("a", &a), ("b", &b)] {
            let rows = conn.query("SELECT count(*) FROM t").await.expect("count");
            assert_eq!(
                rows[0].values(),
                &[SqliteValue::Integer(expected_rows)],
                "connection {name} sees every commit's row"
            );
        }
    });
}

async fn count(conn: &Connection, sql: &str) -> i64 {
    let rows = conn.query(sql).await.expect("count");
    match rows[0].values() {
        [SqliteValue::Integer(count)] => *count,
        other => panic!("{sql}: expected one integer, got {other:?}"),
    }
}

async fn count_rows(conn: &Connection) -> i64 {
    count(conn, "SELECT count(*) FROM t").await
}

/// bd-dc6a3: a one-row commit beside a sibling connection's open READ
/// transaction takes the synchronous path, as it does with no sibling at all.
/// A read-only transaction never commits, so it can neither join nor
/// interleave the commit. Only that path is record-less after the generation's
/// first record, so the commit appends no record; and the reader, paused
/// inside its streaming read, keeps its snapshot. A sibling whose open
/// transaction can write (an explicit BEGIN, promoted to CONCURRENT) still
/// sends the commit to the group path, which appends one. The writer runs at
/// synchronous=FULL, where that choice depends on what the sibling can do; a
/// commit that does not sync may go beside a writer as well (bd-mh7cs).
#[test]
fn a_one_row_commit_beside_an_open_read_transaction_keeps_the_sync_path() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("reader.db");
    let path = path.to_str().expect("utf-8 path").to_owned();

    let reader_open = Arc::new(Barrier::new(2));
    let writer_done = Arc::new(Barrier::new(2));
    let reader = {
        let (path, reader_open, writer_done) = (
            path.clone(),
            Arc::clone(&reader_open),
            Arc::clone(&writer_done),
        );
        std::thread::spawn(move || -> Vec<i64> {
            block_on(async move {
                // Wait for the writer's setup before opening.
                reader_open.wait();
                let conn = open(&path).await;
                let stmt = conn
                    .prepare("SELECT id FROM t WHERE id >= ?1 ORDER BY id")
                    .await
                    .expect("prepare");
                let mut seen = Vec::new();
                stmt.query_with_params_for_each(&[SqliteValue::Integer(1)], |row| {
                    if seen.is_empty() {
                        // The read transaction is open: let the writer commit.
                        reader_open.wait();
                        writer_done.wait();
                    }
                    match row.values() {
                        [SqliteValue::Integer(id)] => seen.push(*id),
                        other => panic!("expected an id, got {other:?}"),
                    }
                    Ok(())
                })
                .await
                .expect("streaming read");
                seen
            })
        })
    };

    let seen_by_reader = block_on(async {
        let w = open(&path).await;
        w.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        w.execute("PRAGMA synchronous=FULL")
            .await
            .expect("synchronous");
        w.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT, pad BLOB)")
            .await
            .expect("ddl");
        w.execute("INSERT INTO t(who, pad) VALUES ('w', zeroblob(9000))")
            .await
            .expect("growing row");
        w.execute("INSERT INTO t(who) VALUES ('w')")
            .await
            .expect("one row");
        let alone = assert_ordered_records(&path, "alone").len();
        assert!(alone >= 1, "the setup commits left records");
        w.execute("INSERT INTO t(who) VALUES ('w')")
            .await
            .expect("one row alone");
        assert_eq!(
            assert_ordered_records(&path, "one row alone").len(),
            alone,
            "a one-row commit with no sibling takes the record-less sync path"
        );

        reader_open.wait();
        reader_open.wait();
        w.execute("INSERT INTO t(who) VALUES ('beside the reader')")
            .await
            .expect("one row beside the open read transaction");
        assert_eq!(
            assert_ordered_records(&path, "beside the reader").len(),
            alone,
            "bd-dc6a3: a one-row commit beside an open read transaction takes the \
             record-less sync path"
        );
        writer_done.wait();
        w
    });
    let seen = reader.join().expect("reader thread");
    assert_eq!(
        seen,
        vec![1, 2, 3],
        "the reader's streaming read keeps the snapshot it opened with"
    );

    block_on(async {
        let w = seen_by_reader;
        assert_eq!(count_rows(&w).await, 4);
        let r = open(&path).await;
        assert_eq!(count_rows(&r).await, 4, "a fresh read sees the commit");

        // Negative control: an explicit transaction can write, so the commit
        // beside it is not the sole writer's and goes through the group path.
        let records = assert_ordered_records(&path, "before the control").len();
        r.execute("BEGIN").await.expect("begin");
        assert_eq!(count_rows(&r).await, 4);
        w.execute("INSERT INTO t(who) VALUES ('beside a writer')")
            .await
            .expect("one row beside an open write-capable transaction");
        assert_eq!(
            assert_ordered_records(&path, "beside a write-capable transaction").len(),
            records + 1,
            "a commit beside an open write-capable transaction takes the group path, \
             which appends a record"
        );
        assert_eq!(count_rows(&r).await, 4, "the open transaction keeps its snapshot");
        r.execute("COMMIT").await.expect("commit");
        assert_eq!(count_rows(&r).await, 5);
    });
}

async fn open_normal(path: &str) -> Connection {
    let conn = open(path).await;
    conn.execute("PRAGMA synchronous=NORMAL")
        .await
        .expect("synchronous");
    conn
}

/// bd-mh7cs: at synchronous=NORMAL a one-row commit takes the synchronous
/// path beside a sibling connection's open transaction, and also when a
/// sibling committed since its BEGIN, as long as that commit touched nothing
/// it read or writes. Only that path appends no record after the generation's
/// first one. Commits that a sibling's commit may concern go to the group
/// path, which appends one record per batch: here after a sibling rewrote a
/// page this transaction read, and after a sibling grew the database. So does
/// a commit beside two open transactions, which can share its flush.
#[test]
fn a_commit_beside_siblings_takes_the_sync_path_unless_their_commits_concern_it() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("sibling.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open_normal(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("CREATE TABLE s(id INTEGER PRIMARY KEY, who TEXT)")
            .await
            .expect("ddl s");
        a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT)")
            .await
            .expect("ddl t");
        let b = open_normal(&path).await;
        b.execute("INSERT INTO t(who) VALUES ('b0')")
            .await
            .expect("b0");
        a.execute("INSERT INTO s(who) VALUES ('a0')")
            .await
            .expect("a0");

        // a holds t's leaf in its caches, as b0 left it, when b1 rewrites it.
        assert_eq!(count_rows(&a).await, 1, "a reads b0");
        assert_eq!(
            count(&a, "SELECT count(*) FROM t WHERE id = 2").await,
            0,
            "a looks for b1 before it exists"
        );
        a.execute("BEGIN").await.expect("begin a");
        a.execute("INSERT INTO s(who) VALUES ('a1')")
            .await
            .expect("a1");
        let before = assert_ordered_records(&path, "before b1").len();
        b.execute("INSERT INTO t(who) VALUES ('b1')")
            .await
            .expect("b1 beside the open transaction");
        let after_b = assert_ordered_records(&path, "after b1").len();
        assert_eq!(
            after_b, before,
            "bd-mh7cs: a one-row commit beside an open sibling transaction, with nothing \
             committed since its BEGIN, takes the sync path and appends no record"
        );

        // a1's BEGIN predates b1's commit, which wrote only t's leaf.
        a.execute("COMMIT").await.expect("commit a1");
        assert_eq!(
            assert_ordered_records(&path, "after a1").len(),
            before,
            "bd-mh7cs: a commit whose BEGIN predates a sibling's unrelated commit absorbs \
             it under the append gate and stays on the sync path"
        );

        // a's commit went past b1's without refreshing first, so the leaf of t
        // it had cached is one commit old: neither read may serve it.
        assert_eq!(
            count(&a, "SELECT count(*) FROM t WHERE id = 2").await,
            1,
            "a finds b1 by key after its own commit went past it"
        );
        assert_eq!(count_rows(&a).await, 2, "a counts b1 as well");

        // b2 rewrites t's leaf after a2's transaction read it.
        a.execute("BEGIN").await.expect("begin a2");
        assert_eq!(count_rows(&a).await, 2, "a reads b0 and b1");
        a.execute("INSERT INTO s(who) VALUES ('a2')")
            .await
            .expect("a2");
        b.execute("INSERT INTO t(who) VALUES ('b2')")
            .await
            .expect("b2 over the page a2 read");
        a.execute("COMMIT").await.expect("commit a2");
        let after_read = assert_ordered_records(&path, "after a2").len();
        assert_eq!(
            after_read,
            before + 1,
            "a commit that read a page a sibling rewrote since its BEGIN is left to the \
             group path, which appends a record"
        );

        // The commit after a group flush follows that flush's certificate.
        a.execute("BEGIN").await.expect("begin a3");
        a.execute("INSERT INTO s(who) VALUES ('a3')")
            .await
            .expect("a3");
        b.execute("INSERT INTO t(who) VALUES ('b3')")
            .await
            .expect("b3 after a group flush");
        assert_eq!(
            assert_ordered_records(&path, "after b3").len(),
            after_read,
            "a one-row commit that follows a group flush is back on the sync path"
        );

        // b4 grows the database: a3's staged size is not the current one.
        b.execute("INSERT INTO t(who) VALUES (zeroblob(20000))")
            .await
            .expect("b4 grows the database");
        let after_growth = assert_ordered_records(&path, "after b4").len();
        assert_eq!(
            after_growth,
            after_read + 1,
            "a growing commit appends a record"
        );
        a.execute("COMMIT").await.expect("commit a3");
        assert_eq!(
            assert_ordered_records(&path, "after a3").len(),
            after_growth + 1,
            "a commit whose BEGIN predates a sibling's growth is left to the group path"
        );

        // With two transactions open beside it a commit may share its flush.
        let c = open_normal(&path).await;
        for conn in [&a, &c] {
            conn.execute("BEGIN").await.expect("begin beside b5");
            assert_eq!(count_rows(conn).await, 5, "b0 to b4");
        }
        b.execute("INSERT INTO t(who) VALUES ('b5')")
            .await
            .expect("b5 beside two open transactions");
        assert_eq!(
            assert_ordered_records(&path, "after b5").len(),
            after_growth + 2,
            "a commit beside two open write-capable transactions takes the group path"
        );
        for conn in [&a, &c] {
            conn.execute("COMMIT").await.expect("commit beside b5");
        }

        for (name, conn) in [("a", &a), ("b", &b), ("c", &c)] {
            assert_eq!(
                count(conn, "SELECT count(*) FROM s").await,
                4,
                "connection {name} sees a0 to a3"
            );
            assert_eq!(
                count_rows(conn).await,
                6,
                "connection {name} sees b0 to b5"
            );
        }
        assert_stock_reads_a_copy(&path, &[("s", 4), ("t", 6)]);
    });
}

/// Stock SQLite opens a copy of the live database and `-wal`, recovers the
/// WAL, finds the b-trees sound and counts `tables`' rows.
fn assert_stock_reads_a_copy(db_path: &str, tables: &[(&str, i64)]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let copy = dir.path().join("copy.db");
    let copy = copy.to_str().expect("utf-8 path");
    std::fs::copy(db_path, copy).expect("copy the database");
    std::fs::copy(format!("{db_path}-wal"), format!("{copy}-wal")).expect("copy the WAL");
    let stock = rusqlite::Connection::open(copy).expect("stock opens the copy");
    let verdict: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok");
    for &(table, expected) in tables {
        let rows: i64 = stock
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .expect("stock count");
        assert_eq!(rows, expected, "stock counts {table}");
    }
}

/// Database the child process below writes to; unset in an ordinary test run.
const FOREIGN_WRITER_DB: &str = "BD_MH7CS_FOREIGN_WRITER_DB";

/// Not a test of its own: the stock writer process of
/// `a_commit_past_another_process_commit_is_left_to_the_group_path`.
#[test]
fn foreign_writer_child() {
    let Some(path) = std::env::var_os(FOREIGN_WRITER_DB) else {
        return;
    };
    let stock = rusqlite::Connection::open(path).expect("stock opens the live database");
    stock
        .busy_timeout(std::time::Duration::from_secs(10))
        .expect("busy_timeout");
    let changed = stock
        .execute("INSERT INTO t(who) VALUES ('foreign')", [])
        .expect("stock commits beside the open transaction");
    assert_eq!(changed, 1);
}

/// bd-mh7cs negative case: another process's commit since BEGIN was never
/// judged by this process's SSI graph, so a commit past it is left to the
/// group path (which appends a record), although a sibling has committed
/// since and the newest commit is this process's again.
#[test]
fn a_commit_past_another_process_commit_is_left_to_the_group_path() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("foreign.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open_normal(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        for table in ["s", "t"] {
            a.execute(&format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, who TEXT)"
            ))
            .await
            .expect("ddl");
        }
        let b = open_normal(&path).await;
        b.execute("INSERT INTO t(who) VALUES ('b0')")
            .await
            .expect("b0");
        a.execute("INSERT INTO s(who) VALUES ('a0')")
            .await
            .expect("a0");

        a.execute("BEGIN").await.expect("begin a");
        a.execute("INSERT INTO s(who) VALUES ('a1')")
            .await
            .expect("a1");
        let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args(["foreign_writer_child", "--exact", "--test-threads=1"])
            .env(FOREIGN_WRITER_DB, &path)
            .output()
            .expect("run the stock writer");
        assert!(child.status.success(), "the stock writer failed: {child:?}");
        b.execute("INSERT INTO t(who) VALUES ('b1')")
            .await
            .expect("b1 after the foreign commit");
        let before = assert_ordered_records(&path, "before a1").len();
        a.execute("COMMIT").await.expect("commit a1");
        assert_eq!(
            assert_ordered_records(&path, "after a1").len(),
            before + 1,
            "a commit whose BEGIN predates another process's commit is left to the group path"
        );

        // With the foreign commit behind every snapshot, the path is back.
        a.execute("BEGIN").await.expect("begin a2");
        a.execute("INSERT INTO s(who) VALUES ('a2')")
            .await
            .expect("a2");
        b.execute("INSERT INTO t(who) VALUES ('b2')")
            .await
            .expect("b2 beside the open transaction");
        a.execute("COMMIT").await.expect("commit a2");
        assert_eq!(
            assert_ordered_records(&path, "after a2").len(),
            before + 1,
            "commits past only this process's commits are back on the sync path"
        );
        for (name, conn) in [("a", &a), ("b", &b)] {
            assert_eq!(
                count(conn, "SELECT count(*) FROM s").await,
                3,
                "connection {name} sees a0 to a2"
            );
            assert_eq!(
                count_rows(conn).await,
                4,
                "connection {name} sees b0 to b2 and the foreign row"
            );
        }
        assert_stock_reads_a_copy(&path, &[("s", 3), ("t", 4)]);
    });
}

/// bd-mh7cs: connections on their own threads, each committing one-row
/// transactions to its own table with checkpoints on, lose nothing: a read
/// sees every commit, its own connection's or another's, that returned before
/// the read began, and stock finds every row in the files. Two threads commit
/// mostly on the synchronous path, four mostly through group flushes, and
/// each run mixes both.
#[test]
fn threads_committing_to_their_own_tables_lose_nothing() {
    commit_from_threads::<2>();
    commit_from_threads::<4>();
}

fn commit_from_threads<const THREADS: usize>() {
    const ROWS: i64 = 500;

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("threads.db");
    let path = path.to_str().expect("utf-8 path").to_owned();
    let keeper = block_on(async {
        let conn = Connection::open(&path).await.expect("open");
        conn.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        for table in 0..THREADS {
            conn.execute(&format!(
                "CREATE TABLE t{table}(id INTEGER PRIMARY KEY, pad TEXT)"
            ))
            .await
            .expect("ddl");
        }
        conn
    });

    let start = Arc::new(Barrier::new(THREADS));
    // Rows of each table whose COMMIT has returned.
    let committed: Arc<[AtomicI64; THREADS]> = Arc::new(std::array::from_fn(|_| AtomicI64::new(0)));
    let writers: Vec<_> = (0..THREADS)
        .map(|own| {
            let (path, start, committed) =
                (path.clone(), Arc::clone(&start), Arc::clone(&committed));
            std::thread::spawn(move || {
                block_on(async move {
                    let conn = Connection::open(&path).await.expect("open");
                    for pragma in ["PRAGMA busy_timeout=20000", "PRAGMA synchronous=NORMAL"] {
                        conn.execute(pragma).await.expect("pragma");
                    }
                    let neighbour = (own + 1) % THREADS;
                    start.wait();
                    for row in 1..=ROWS {
                        // The tables share no page, but a commit that grows
                        // the database may still be refused and retried.
                        loop {
                            conn.execute("BEGIN").await.expect("begin");
                            let written = match conn
                                .execute(&format!(
                                    "INSERT INTO t{own}(id, pad) VALUES ({row}, 'row {row}')"
                                ))
                                .await
                            {
                                Ok(_) => conn.execute("COMMIT").await.map(|_| ()),
                                Err(error) => Err(error),
                            };
                            match written {
                                Ok(()) => break,
                                Err(error) => {
                                    assert!(
                                        error.is_transient()
                                            || error.to_string().contains("snapshot"),
                                        "t{own} row {row}: {error}"
                                    );
                                    let _ = conn.execute("ROLLBACK").await;
                                }
                            }
                        }
                        committed[own].store(row, Ordering::Release);
                        if row % 10 == 0 {
                            assert_eq!(
                                count(&conn, &format!("SELECT count(*) FROM t{own}")).await,
                                row,
                                "t{own}: a connection sees each of its own commits"
                            );
                            let returned = committed[neighbour].load(Ordering::Acquire);
                            let seen =
                                count(&conn, &format!("SELECT count(*) FROM t{neighbour}")).await;
                            assert!(
                                seen >= returned,
                                "t{neighbour}: {returned} commits had returned, a later read \
                                 sees {seen}"
                            );
                            let returned = committed[neighbour].load(Ordering::Acquire);
                            let found = count(
                                &conn,
                                &format!("SELECT count(*) FROM t{neighbour} WHERE id = {returned}"),
                            )
                            .await;
                            assert_eq!(
                                found,
                                i64::from(returned > 0),
                                "t{neighbour}: row {returned} was committed before this lookup"
                            );
                        }
                    }
                });
            })
        })
        .collect();
    for writer in writers {
        writer.join().expect("writer thread");
    }

    block_on(async {
        for table in 0..THREADS {
            assert_eq!(
                count(&keeper, &format!("SELECT count(*) FROM t{table}")).await,
                ROWS,
                "t{table}: every commit is present"
            );
        }
    });
    let names: Vec<String> = (0..THREADS).map(|table| format!("t{table}")).collect();
    let expected: Vec<(&str, i64)> = names.iter().map(|name| (name.as_str(), ROWS)).collect();
    assert_stock_reads_a_copy(&path, &expected);
}

/// bd-mh7cs negative case: a transaction that read a page a sibling then
/// committed must not take the synchronous path, which appends the page
/// image its transaction staged without checking the commits since BEGIN.
/// Whatever the general path decides (refuse, or carry the sibling's row
/// into its write), the sibling's row survives.
#[test]
fn a_commit_after_a_sibling_wrote_its_page_since_begin_keeps_the_siblings_row() {
    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("lost_update.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        let a = open_normal(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, who TEXT)")
            .await
            .expect("ddl");
        a.execute("INSERT INTO t(who) VALUES ('a0')")
            .await
            .expect("a0");
        let b = open_normal(&path).await;
        b.execute("INSERT INTO t(who) VALUES ('b0')")
            .await
            .expect("b0");

        a.execute("BEGIN").await.expect("begin a");
        assert_eq!(count_rows(&a).await, 2);
        b.execute("INSERT INTO t(who) VALUES ('b1')")
            .await
            .expect("b1 beside the open reader");
        let a_insert = a.execute("INSERT INTO t(who) VALUES ('a1')").await;
        let a_commit = match a_insert {
            Ok(_) => a.execute("COMMIT").await,
            Err(error) => Err(error),
        };
        if a_commit.is_err() {
            let _ = a.execute("ROLLBACK").await;
        }

        let expected = if a_commit.is_ok() { 4 } else { 3 };
        for (name, conn) in [("a", &a), ("b", &b)] {
            assert_eq!(
                count(conn, "SELECT count(*) FROM t WHERE who = 'b1'").await,
                1,
                "connection {name}: the sibling's committed row survives ({a_commit:?})"
            );
            assert_eq!(
                count_rows(conn).await,
                expected,
                "connection {name}: every committed row is present ({a_commit:?})"
            );
        }
    });
}

/// The live `-shm` maps exactly the WAL's frames, in stock's layout: every
/// segment in use equals one rebuilt from the WAL's own frame headers.
fn assert_wal_index_maps_the_wal(db_path: &str, context: &str) {
    use fsqlite_wal::wal_index::{
        WAL_SHM_FIRST_HEADER_BYTES, WAL_SHM_SEGMENT_BYTES, WalIndexFrameLocation,
        append_native_wal_index_entry,
    };

    let wal = std::fs::read(format!("{db_path}-wal")).expect("read the WAL");
    let shm = std::fs::read(format!("{db_path}-shm")).expect("read the WAL-index");
    let mx_frame = u32::from_ne_bytes(shm[16..20].try_into().expect("mxFrame"));
    assert_eq!(
        u64::from(mx_frame),
        wal_frame_count(db_path),
        "{context}: the header publishes the WAL's last frame"
    );
    let region_of = |frame: u32| {
        let location = WalIndexFrameLocation::new(frame).expect("frame location");
        usize::try_from(location.region).expect("region number")
    };
    let mut rebuilt = vec![vec![0_u8; WAL_SHM_SEGMENT_BYTES]; region_of(mx_frame) + 1];
    let frame_bytes = usize::try_from(WAL_FRAME_BYTES).expect("frame size");
    let frames = wal[usize::try_from(WAL_HEADER_BYTES).expect("header size")..].chunks(frame_bytes);
    for (frame, bytes) in (1..=mx_frame).zip(frames) {
        let page = u32::from_be_bytes(bytes[..4].try_into().expect("page number"));
        append_native_wal_index_entry(&mut rebuilt[region_of(frame)], frame, page)
            .expect("rebuild the mapping");
    }
    for (number, expected) in rebuilt.iter().enumerate() {
        let start = if number == 0 {
            WAL_SHM_FIRST_HEADER_BYTES
        } else {
            0
        };
        let live = &shm[number * WAL_SHM_SEGMENT_BYTES..][..WAL_SHM_SEGMENT_BYTES];
        assert!(
            live[start..] == expected[start..],
            "{context}: segment {number} differs from the one the WAL's frames build"
        );
    }
}

/// Database and expected `sum(n)` the child process below reads; unset in an
/// ordinary test run.
const STOCK_READER_DB: &str = "BD_UMR9L_STOCK_READER_DB";
const STOCK_READER_SUM: &str = "BD_UMR9L_STOCK_READER_SUM";

/// Not a test of its own: the stock reader process of
/// `commits_past_the_first_wal_index_segment_keep_the_sync_path`, which finds
/// every page through the live `-shm`.
#[test]
fn stock_reader_child() {
    let (Some(path), Ok(expected)) = (
        std::env::var_os(STOCK_READER_DB),
        std::env::var(STOCK_READER_SUM),
    ) else {
        return;
    };
    let stock = rusqlite::Connection::open(path).expect("stock opens the live database");
    let sum: i64 = stock
        .query_row(
            "SELECT (SELECT sum(n) FROM s) + (SELECT sum(n) FROM t)",
            [],
            |row| row.get(0),
        )
        .expect("stock sums the rows");
    assert_eq!(sum.to_string(), expected);
    let verdict: String = stock
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("integrity_check");
    assert_eq!(verdict, "ok");
}

/// bd-umr9l: a WAL that does not restart outgrows the WAL-index's first
/// segment at frame 4062, and commits keep the synchronous path past it. On
/// that path a commit appends no certificate record; the group path, which
/// took them all from there on, appends one each. Three crossings: a commit
/// whose frames straddle the end of the first segment, beside a sibling's open
/// transaction; one whose single frame is the third segment's first; and one
/// that starts a segment still holding the mappings of a WAL generation since
/// truncated. After each, the live index is stock's, byte
/// for byte, and a stock process reads the newest rows through it.
#[test]
fn commits_past_the_first_wal_index_segment_keep_the_sync_path() {
    const PAD: &str = "zeroblob(3000)";
    const FILLER_ROWS: u32 = 3_900;

    asupersync::test_utils::run_test(|| async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("segments.db");
        let path = path.to_str().expect("utf-8 path").to_owned();

        // Every row fills a leaf of its own and keeps its size, so an UPDATE
        // of k rows is k frames and never grows the database.
        let a = open_normal(&path).await;
        a.execute("PRAGMA journal_mode=WAL").await.expect("wal");
        a.execute("BEGIN").await.expect("begin the fixture");
        for (table, rows) in [("s", 4), ("t", 4), ("filler", FILLER_ROWS)] {
            a.execute(&format!(
                "CREATE TABLE {table}(id INTEGER PRIMARY KEY, n INTEGER NOT NULL, pad BLOB)"
            ))
            .await
            .expect("ddl");
            for id in 1..=rows {
                a.execute(&format!(
                    "INSERT INTO {table} VALUES ({id}, 1000, {PAD})"
                ))
                .await
                .expect("fixture row");
            }
        }
        a.execute("COMMIT").await.expect("commit the fixture");
        let b = open_normal(&path).await;
        let mut sum = 8 * 1000_i64;
        assert_eq!(count(&b, "SELECT sum(n) FROM s").await, 4000);

        let update_one = "UPDATE s SET n = n + 1 WHERE id = 1";
        // One-frame commits until the WAL ends at `last`.
        macro_rules! commit_up_to {
            ($last:expr) => {{
                let start = wal_frame_count(&path);
                assert!(start <= $last, "the WAL already ends at frame {start}");
                for _ in start..$last {
                    a.execute(update_one).await.expect("one-frame commit");
                    sum += 1;
                }
                assert_eq!(wal_frame_count(&path), $last, "one frame per commit");
            }};
        }
        let check = |context: &str, sum: i64| {
            assert_wal_index_maps_the_wal(&path, context);
            let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args(["stock_reader_child", "--exact", "--test-threads=1"])
                .env(STOCK_READER_DB, &path)
                .env(STOCK_READER_SUM, sum.to_string())
                .output()
                .expect("run the stock reader");
            assert!(child.status.success(), "{context}: the stock reader failed: {child:?}");
        };

        // Frames 4062 to 4064, with a sibling's transaction open over them.
        commit_up_to!(4_061);
        let records = assert_ordered_records(&path, "below the first crossing").len();
        b.execute("BEGIN").await.expect("begin b");
        b.execute("UPDATE t SET n = n + 1 WHERE id = 1")
            .await
            .expect("b writes its own page");
        a.execute("UPDATE s SET n = n + 1 WHERE id <= 3")
            .await
            .expect("the straddling commit");
        assert_eq!(wal_frame_count(&path), 4_064, "it wrote three frames");
        b.execute("COMMIT").await.expect("commit b past it");
        sum += 4;
        assert_eq!(wal_frame_count(&path), 4_065);
        commit_up_to!(4_070);
        assert_eq!(
            assert_ordered_records(&path, "past the first crossing").len(),
            records,
            "commits past the first segment append no record: they took the sync path"
        );
        check("past the first crossing", sum);

        // Frame 8159 alone is the third segment's first.
        a.execute("UPDATE filler SET n = n + 1")
            .await
            .expect("rewrite the filler");
        commit_up_to!(8_158);
        let records = assert_ordered_records(&path, "below the second crossing").len();
        commit_up_to!(8_165);
        assert_eq!(
            assert_ordered_records(&path, "past the second crossing").len(),
            records,
            "commits past the second segment took the sync path"
        );
        check("past the second crossing", sum);

        // The next generation reaches a segment that maps the previous one.
        a.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            .await
            .expect("truncate the WAL");
        assert_eq!(
            wal_frame_count(&path),
            0,
            "the checkpoint truncated the WAL"
        );
        a.execute("UPDATE filler SET n = n + 1")
            .await
            .expect("rewrite the filler in the new generation");
        commit_up_to!(4_062);
        // Counted alone: the sidecar still holds the old generation's records,
        // whose frame numbers do not order against these.
        let records = sidecar_intervals(&path).len();
        commit_up_to!(4_070);
        assert_eq!(
            sidecar_intervals(&path).len(),
            records,
            "commits over a stale segment took the sync path"
        );
        check("in the stale segment", sum);

        for (name, conn) in [("a", &a), ("b", &b)] {
            assert_eq!(
                count(conn, "SELECT (SELECT sum(n) FROM s) + (SELECT sum(n) FROM t)").await,
                sum,
                "connection {name} reads every commit"
            );
        }
        assert_stock_reads_a_copy(
            &path,
            &[("s", 4), ("t", 4), ("filler", i64::from(FILLER_ROWS))],
        );
    });
}
