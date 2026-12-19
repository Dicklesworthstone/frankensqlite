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

async fn count_rows(conn: &Connection) -> i64 {
    let rows = conn.query("SELECT count(*) FROM t").await.expect("count");
    match rows[0].values() {
        [SqliteValue::Integer(count)] => *count,
        other => panic!("expected one integer, got {other:?}"),
    }
}

/// bd-dc6a3: a one-row commit beside a sibling connection's open READ
/// transaction takes the synchronous path, as it does with no sibling at all.
/// A read-only transaction never commits, so it can neither join nor
/// interleave the commit. Only that path is record-less after the generation's
/// first record, so the commit appends no record; and the reader, paused
/// inside its streaming read, keeps its snapshot. A sibling whose open
/// transaction can write (an explicit BEGIN, promoted to CONCURRENT) still
/// sends the commit to the group path, which appends one.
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
