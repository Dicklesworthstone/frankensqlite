//! bd-qgdzb: a torn `-shm` header with no live peer attached must not make
//! `COMMIT` wait out `busy_timeout` and return `SQLITE_BUSY_RECOVERY` (261);
//! the committing writer must rebuild the shared WAL index from the WAL and
//! commit cleanly, matching live stock SQLite 3.54.1, with `PRAGMA
//! integrity_check = ok`.
//!
//! When a live peer holds recovery-blocking WAL locks (`WAL_RECOVER_LOCK` from
//! a peer running recovery, or `WAL_READ_LOCK(k)` from an active peer reader),
//! the refusal (`SQLITE_BUSY_RECOVERY`, code 261) must stay, the transaction
//! must end (bd-3yi6t), and `-shm` must remain untouched while the peer holds
//! its lock.
//!
//! When a dead peer left both a conflicting committed WAL frame and a torn
//! `-shm` header (GH#534), rebuilding the index at `COMMIT` must preserve the
//! peer's committed frame and fail closed with `SQLITE_BUSY_SNAPSHOT` (517)
//! rather than overwriting it.

#![cfg(all(unix, feature = "native"))]
#![recursion_limit = "512"]

use std::io::{BufRead as _, Write as _};
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;
use fsqlite_wal::wal_index::parse_shm_header;

const SQLITE_BUSY_RECOVERY: i32 = 261;
const SQLITE_BUSY_SNAPSHOT: i32 = 517;

/// Byte offsets within `-shm` header copies 1 (0..48) and 2 (48..96).
const I_CHANGE_COPY1_OFFSET: u64 = 8;
const IS_INIT_OFFSETS: [u64; 2] = [12, 60];
const CKSUM_OFFSETS: [u64; 2] = [40, 88];
/// SQLite `WAL_RECOVER_LOCK` byte offset in `-shm` (lock bytes start at 120:
/// 120=WRITE, 121=CKPT, 122=RECOVER).
const WAL_RECOVER_LOCK_BYTE: i64 = 122;

const CHILD_TEST: &str = "bd_qgdzb_child_process";
const CHILD_ROLE_ENV: &str = "FSQLITE_BD_QGDZB_CHILD_ROLE";
const CHILD_DB_ENV: &str = "FSQLITE_BD_QGDZB_CHILD_DB";
const WITNESS_PREFIX: &str = "bd_qgdzb:";

#[derive(Clone, Copy, Debug)]
enum TearShape {
    Copy1IChangeMismatch,
    IsInitZeroedBoth,
    Copy2PublishedOnly,
    BadHeaderChecksum,
}

impl TearShape {
    const ALL: [Self; 4] = [
        Self::Copy1IChangeMismatch,
        Self::IsInitZeroedBoth,
        Self::Copy2PublishedOnly,
        Self::BadHeaderChecksum,
    ];

    const fn label(self) -> &'static str {
        match self {
            Self::Copy1IChangeMismatch => "copy1-ichange-mismatch",
            Self::IsInitZeroedBoth => "is-init-zeroed-both",
            Self::Copy2PublishedOnly => "copy2-published-only",
            Self::BadHeaderChecksum => "bad-header-checksum",
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum TxnShape {
    Deferred,
    ReadWrite,
    Immediate,
}

impl TxnShape {
    const ALL: [Self; 3] = [Self::Deferred, Self::ReadWrite, Self::Immediate];

    const fn label(self) -> &'static str {
        match self {
            Self::Deferred => "begin-insert",
            Self::ReadWrite => "begin-select-insert",
            Self::Immediate => "begin-immediate",
        }
    }
}

fn sidecar(db: &Path, suffix: &str) -> PathBuf {
    let mut path = db.as_os_str().to_owned();
    path.push(suffix);
    PathBuf::from(path)
}

fn read_shm(db: &Path) -> Vec<u8> {
    std::fs::read(sidecar(db, "-shm")).expect("read -shm")
}

fn store_shm(db: &Path, offset: u64, bytes: &[u8]) {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(sidecar(db, "-shm"))
        .expect("open -shm for tear");
    file.write_all_at(bytes, offset).expect("write -shm tear");
    file.sync_all().expect("sync -shm tear");
}

fn tear_shm_header(db: &Path, shape: TearShape) {
    let valid = read_shm(db);
    assert!(
        parse_shm_header(&valid)
            .expect("parse valid -shm")
            .is_some(),
        "precondition: -shm header must be valid before tearing ({})",
        shape.label()
    );
    match shape {
        TearShape::Copy1IChangeMismatch => {
            let mut change = [0_u8; 4];
            change.copy_from_slice(&valid[8..12]);
            let torn = u32::from_ne_bytes(change).wrapping_add(1);
            store_shm(db, I_CHANGE_COPY1_OFFSET, &torn.to_ne_bytes());
        }
        TearShape::IsInitZeroedBoth => {
            for offset in IS_INIT_OFFSETS {
                store_shm(db, offset, &[0_u8; 4]);
            }
        }
        TearShape::Copy2PublishedOnly => {
            store_shm(db, IS_INIT_OFFSETS[0], &[0_u8; 4]);
        }
        TearShape::BadHeaderChecksum => {
            for offset in CKSUM_OFFSETS {
                let start = usize::try_from(offset).expect("offset fits usize");
                let mut flipped = [0_u8; 8];
                flipped.copy_from_slice(&valid[start..start + 8]);
                for byte in &mut flipped {
                    *byte ^= 0xff;
                }
                store_shm(db, offset, &flipped);
            }
        }
    }
    let torn = read_shm(db);
    assert!(
        parse_shm_header(&torn).expect("parse torn -shm").is_none(),
        "non-vacuity: -shm header must parse as invalid after tearing ({})",
        shape.label()
    );
}

fn stock_seed(db: &Path) {
    let conn = rusqlite::Connection::open(db).expect("stock seed open");
    conn.execute_batch(
        "PRAGMA journal_mode=WAL;
         CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL);
         INSERT INTO t VALUES (1, 'seed');",
    )
    .expect("stock seed schema");
}

fn stock_rows(db: &Path) -> Vec<(i64, String)> {
    let conn = rusqlite::Connection::open(db).expect("stock verify open");
    let mut stmt = conn
        .prepare("SELECT id, v FROM t ORDER BY id")
        .expect("stock prepare");
    stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .expect("stock query")
        .collect::<rusqlite::Result<_>>()
        .expect("stock rows")
}

fn stock_integrity(db: &Path) -> String {
    rusqlite::Connection::open(db)
        .expect("stock integrity open")
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .expect("stock integrity_check")
}

async fn fsqlite_rows(conn: &Connection) -> Vec<(i64, String)> {
    conn.query("SELECT id, v FROM t ORDER BY id")
        .await
        .expect("fsqlite rows")
        .iter()
        .map(|row| match row.values() {
            [SqliteValue::Integer(id), SqliteValue::Text(v)] => (*id, v.to_string()),
            other => panic!("unexpected fsqlite row: {other:?}"),
        })
        .collect()
}

async fn fsqlite_integrity(conn: &Connection) -> String {
    let rows = conn
        .query("PRAGMA integrity_check")
        .await
        .expect("fsqlite integrity_check");
    match rows[0].values() {
        [SqliteValue::Text(s)] => s.to_string(),
        other => panic!("unexpected integrity_check result: {other:?}"),
    }
}

struct ChildPeer {
    child: Child,
    stdin: ChildStdin,
    witnesses: Receiver<(String, String)>,
}

impl ChildPeer {
    fn spawn(role: &str, db: &Path) -> Self {
        let mut child = Command::new(std::env::current_exe().expect("current_exe"))
            .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads=1"])
            .env(CHILD_ROLE_ENV, role)
            .env(CHILD_DB_ENV, db)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn child peer");
        let stdin = child.stdin.take().expect("child stdin");
        let stdout = child.stdout.take().expect("child stdout");
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for line in std::io::BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some((_, rest)) = line.split_once(WITNESS_PREFIX) {
                    let (tag, value) = rest.split_once('=').unwrap_or((rest, ""));
                    if tx.send((tag.to_owned(), value.to_owned())).is_err() {
                        break;
                    }
                }
            }
        });
        Self {
            child,
            stdin,
            witnesses: rx,
        }
    }

    fn signal(&mut self, command: &str) {
        writeln!(self.stdin, "{command}").expect("signal child");
        self.stdin.flush().expect("flush child signal");
    }

    fn witness(&self, expected_tag: &str) -> String {
        let (tag, value) = self
            .witnesses
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|err| panic!("timed out waiting for witness {expected_tag}: {err}"));
        assert_eq!(tag, expected_tag, "unexpected witness tag");
        value
    }

    fn finish(mut self) {
        let status = self.child.wait().expect("wait child");
        assert!(status.success(), "child peer exited with {status}");
    }
}

impl Drop for ChildPeer {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn emit_witness(tag: &str, value: impl std::fmt::Display) {
    println!("\n{WITNESS_PREFIX}{tag}={value}");
    std::io::stdout().flush().expect("flush witness");
}

fn read_child_command(stdin: &mut impl std::io::BufRead) -> Option<String> {
    let mut line = String::new();
    match stdin.read_line(&mut line) {
        Ok(0) | Err(_) => None,
        Ok(_) => Some(line.trim().to_owned()),
    }
}

#[test]
fn bd_qgdzb_child_process() {
    let Ok(role) = std::env::var(CHILD_ROLE_ENV) else {
        return;
    };
    let db = PathBuf::from(std::env::var_os(CHILD_DB_ENV).expect("child db env"));
    let mut stdin = std::io::BufReader::new(std::io::stdin());
    match role.as_str() {
        "hold-recover-lock" => {
            use nix::libc;
            let shm = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(sidecar(&db, "-shm"))
                .expect("child open -shm");
            let lock = libc::flock {
                l_type: libc::c_short::try_from(libc::F_WRLCK).expect("F_WRLCK fits"),
                l_whence: libc::c_short::try_from(libc::SEEK_SET).expect("SEEK_SET fits"),
                l_start: WAL_RECOVER_LOCK_BYTE,
                l_len: 1,
                l_pid: 0,
            };
            nix::fcntl::fcntl(&shm, nix::fcntl::FcntlArg::F_SETLK(&lock))
                .expect("child acquire WAL_RECOVER_LOCK");
            emit_witness("holding", "recover");
            while let Some(cmd) = read_child_command(&mut stdin) {
                if cmd == "exit" {
                    break;
                }
            }
            drop(shm);
            emit_witness("exiting", "ok");
        }
        "stock-reader" => {
            let conn = rusqlite::Connection::open(&db).expect("stock reader open");
            conn.busy_timeout(Duration::from_secs(5))
                .expect("stock reader busy_timeout");
            while let Some(cmd) = read_child_command(&mut stdin) {
                match cmd.as_str() {
                    "pin" => {
                        conn.execute_batch("BEGIN").expect("stock reader BEGIN");
                        let count: i64 = conn
                            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                            .expect("stock reader pinned count");
                        emit_witness("pinned", count);
                    }
                    "check-pinned" => {
                        let count: i64 = conn
                            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                            .expect("stock reader re-check pinned count");
                        emit_witness("pinned-count", count);
                    }
                    "release" => {
                        conn.execute_batch("COMMIT").expect("stock reader COMMIT");
                        emit_witness("released", "ok");
                    }
                    "count" => {
                        let count: i64 = conn
                            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                            .expect("stock reader post-release count");
                        emit_witness("count", count);
                    }
                    "exit" => break,
                    other => panic!("unknown stock-reader command: {other}"),
                }
            }
        }
        "stock-conflicting-writer" => {
            let conn = rusqlite::Connection::open(&db).expect("stock writer open");
            conn.busy_timeout(Duration::from_secs(5))
                .expect("stock writer busy_timeout");
            conn.execute_batch(
                "BEGIN IMMEDIATE;
                 UPDATE t SET v = 'peer-committed' WHERE id = 1;
                 COMMIT;",
            )
            .expect("stock conflicting commit");
            emit_witness("committed", "peer-committed");
        }
        other => panic!("unknown child role: {other}"),
    }
}

fn run_stock_torn_shm_case(db: &Path, shape: TearShape, txn: TxnShape) -> Vec<(i64, String)> {
    stock_seed(db);
    let conn = rusqlite::Connection::open(db).expect("stock open");
    conn.busy_timeout(Duration::from_secs(3))
        .expect("stock busy_timeout");
    // Stage an active WAL frame before opening the test transaction.
    conn.execute("INSERT INTO t VALUES (2, 'wal-prior')", [])
        .expect("stock prior wal commit");
    match txn {
        TxnShape::Deferred => {
            conn.execute_batch("BEGIN").expect("stock BEGIN");
            conn.execute("INSERT INTO t VALUES (3, 'recovered')", [])
                .expect("stock INSERT");
        }
        TxnShape::ReadWrite => {
            conn.execute_batch("BEGIN").expect("stock BEGIN");
            let count: i64 = conn
                .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                .expect("stock SELECT");
            assert_eq!(count, 2);
            conn.execute("INSERT INTO t VALUES (3, 'recovered')", [])
                .expect("stock INSERT");
        }
        TxnShape::Immediate => {
            conn.execute_batch("BEGIN IMMEDIATE")
                .expect("stock BEGIN IMMEDIATE");
            conn.execute("INSERT INTO t VALUES (3, 'recovered')", [])
                .expect("stock INSERT");
        }
    }
    tear_shm_header(db, shape);
    let started = Instant::now();
    conn.execute_batch("COMMIT")
        .expect("stock COMMIT over torn -shm with no peer");
    assert!(
        started.elapsed() < Duration::from_millis(2500),
        "stock COMMIT waited unexpectedly long ({:?})",
        started.elapsed()
    );
    assert!(
        parse_shm_header(&read_shm(db))
            .expect("parse stock post-commit -shm")
            .is_some(),
        "stock post-commit -shm header must be valid"
    );
    conn.execute("INSERT INTO t VALUES (4, 'follow-up')", [])
        .expect("stock follow-up");
    drop(conn);
    assert_eq!(stock_integrity(db), "ok");
    stock_rows(db)
}

#[test]
fn torn_shm_without_peer_recovers_and_commits_like_stock() {
    if std::env::var_os(CHILD_ROLE_ENV).is_some() {
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");

    for shape in TearShape::ALL {
        for txn in TxnShape::ALL {
            let label = format!("{}_{}", shape.label(), txn.label());
            let stock_db = dir.path().join(format!("stock_{label}.db"));
            let expected = run_stock_torn_shm_case(&stock_db, shape, txn);

            let frank_db = dir.path().join(format!("frank_{label}.db"));
            stock_seed(&frank_db);
            let path = frank_db.to_str().expect("utf8 path").to_owned();
            let frank_db_for_async = frank_db.clone();
            let label_for_async = label.clone();
            asupersync::test_utils::run_test(|| async move {
                let conn = Connection::open(&path).await.expect("fsqlite open");
                conn.execute("PRAGMA busy_timeout=3000")
                    .await
                    .expect("busy_timeout");
                conn.execute("INSERT INTO t VALUES (2, 'wal-prior')")
                    .await
                    .expect("fsqlite prior wal commit");
                match txn {
                    TxnShape::Deferred => {
                        conn.execute("BEGIN").await.expect("BEGIN");
                        conn.execute("INSERT INTO t VALUES (3, 'recovered')")
                            .await
                            .expect("INSERT");
                    }
                    TxnShape::ReadWrite => {
                        conn.execute("BEGIN").await.expect("BEGIN");
                        let rows = conn.query("SELECT count(*) FROM t").await.expect("SELECT");
                        assert_eq!(rows[0].values(), &[SqliteValue::Integer(2)]);
                        conn.execute("INSERT INTO t VALUES (3, 'recovered')")
                            .await
                            .expect("INSERT");
                    }
                    TxnShape::Immediate => {
                        conn.execute("BEGIN IMMEDIATE")
                            .await
                            .expect("BEGIN IMMEDIATE");
                        conn.execute("INSERT INTO t VALUES (3, 'recovered')")
                            .await
                            .expect("INSERT");
                    }
                }
                tear_shm_header(&frank_db_for_async, shape);
                let started = Instant::now();
                conn.execute("COMMIT")
                    .await
                    .unwrap_or_else(|err| {
                        panic!(
                            "fsqlite COMMIT over torn -shm ({label_for_async}) must recover and commit, got {err:?}"
                        )
                    });
                let elapsed = started.elapsed();
                assert!(
                    elapsed < Duration::from_millis(2500),
                    "fsqlite COMMIT ({label_for_async}) waited too long ({elapsed:?}), approaching busy_timeout"
                );
                assert!(
                    !conn.in_transaction(),
                    "fsqlite must exit transaction after COMMIT ({label_for_async})"
                );
                assert!(
                    parse_shm_header(&read_shm(&frank_db_for_async))
                        .expect("parse rebuilt -shm")
                        .is_some(),
                    "rebuilt -shm header must be valid after COMMIT ({label_for_async})"
                );
                conn.execute("INSERT INTO t VALUES (4, 'follow-up')")
                    .await
                    .expect("follow-up insert after torn-shm recovery");
                assert_eq!(
                    fsqlite_integrity(&conn).await,
                    "ok",
                    "fsqlite integrity ({label_for_async})"
                );
                conn.close().await.expect("close");
            });
            assert_eq!(
                stock_rows(&frank_db),
                expected,
                "durable rows must match live stock 3.54.1 ({label})"
            );
            assert_eq!(
                stock_integrity(&frank_db),
                "ok",
                "stock integrity_check must be ok ({label})"
            );
        }
    }

    // Also cover a fresh empty/headerless WAL (right after stock seed+close,
    // before any fsqlite frame has been appended yet).
    let headerless_db = dir.path().join("frank_headerless_wal.db");
    stock_seed(&headerless_db);
    let path = headerless_db.to_str().expect("utf8 path").to_owned();
    let db_for_async = headerless_db.clone();
    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(&path).await.expect("open headerless");
        conn.execute("PRAGMA busy_timeout=3000")
            .await
            .expect("busy_timeout");
        conn.execute("BEGIN").await.expect("BEGIN headerless");
        conn.execute("INSERT INTO t VALUES (2, 'first-after-tear')")
            .await
            .expect("INSERT headerless");
        tear_shm_header(&db_for_async, TearShape::Copy1IChangeMismatch);
        let started = Instant::now();
        conn.execute("COMMIT")
            .await
            .expect("COMMIT on headerless WAL with torn -shm must recover and commit");
        assert!(
            started.elapsed() < Duration::from_millis(2500),
            "headerless WAL COMMIT waited too long"
        );
        assert!(
            parse_shm_header(&read_shm(&db_for_async))
                .expect("parse rebuilt headerless -shm")
                .is_some()
        );
        conn.close().await.expect("close headerless");
    });
    assert_eq!(
        stock_rows(&headerless_db),
        vec![
            (1, "seed".to_owned()),
            (2, "first-after-tear".to_owned()),
        ]
    );
    assert_eq!(stock_integrity(&headerless_db), "ok");
}

#[test]
fn torn_shm_with_live_peer_keeps_busy_recovery_refusal() {
    if std::env::var_os(CHILD_ROLE_ENV).is_some() {
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");

    // Subtest A: live peer holding WAL_RECOVER_LOCK (stock's exact condition
    // for SQLITE_BUSY_RECOVERY).
    {
        let db = dir.path().join("peer_recover_lock.db");
        stock_seed(&db);
        let path = db.to_str().expect("utf8 path").to_owned();
        let db_for_async = db.clone();
        asupersync::test_utils::run_test(|| async move {
            let conn = Connection::open(&path).await.expect("open");
            conn.execute("PRAGMA busy_timeout=200")
                .await
                .expect("busy_timeout");
            conn.execute("INSERT INTO t VALUES (2, 'prior')")
                .await
                .expect("prior");
            conn.execute("BEGIN").await.expect("BEGIN");
            conn.execute("INSERT INTO t VALUES (3, 'refused')")
                .await
                .expect("INSERT");

            let mut peer = ChildPeer::spawn("hold-recover-lock", &db_for_async);
            assert_eq!(peer.witness("holding"), "recover");
            tear_shm_header(&db_for_async, TearShape::Copy1IChangeMismatch);
            let torn_bytes = read_shm(&db_for_async);

            let err = conn
                .execute("COMMIT")
                .await
                .expect_err("COMMIT while peer holds WAL_RECOVER_LOCK must fail");
            assert!(
                matches!(err, FrankenError::BusyRecovery),
                "expected BusyRecovery (261), got {err:?}"
            );
            assert_eq!(err.extended_error_code(), SQLITE_BUSY_RECOVERY);
            assert!(
                !conn.in_transaction(),
                "BusyRecovery at COMMIT must end the transaction (bd-3yi6t)"
            );
            assert_eq!(
                read_shm(&db_for_async),
                torn_bytes,
                "refused COMMIT must not mutate -shm while peer holds WAL_RECOVER_LOCK"
            );

            peer.signal("exit");
            assert_eq!(peer.witness("exiting"), "ok");
            peer.finish();

            // Once peer exits, next transaction recovers and commits cleanly.
            conn.execute("BEGIN").await.expect("BEGIN after peer exit");
            conn.execute("INSERT INTO t VALUES (3, 'after-peer')")
                .await
                .expect("INSERT after peer exit");
            conn.execute("COMMIT").await.expect("COMMIT after peer exit");
            conn.close().await.expect("close");
        });
        assert_eq!(
            stock_rows(&db),
            vec![
                (1, "seed".to_owned()),
                (2, "prior".to_owned()),
                (3, "after-peer".to_owned()),
            ]
        );
        assert_eq!(stock_integrity(&db), "ok");
    }

    // Subtest B: live stock SQLite 3.54.1 peer process holding an active read
    // snapshot (WAL_READ_LOCK). Recovery must refuse and leave -shm untouched
    // while the stock reader pins its mark; once the stock reader releases its
    // snapshot (staying attached), recovery proceeds and the stock reader sees
    // the newly committed row through the rebuilt index.
    {
        let db = dir.path().join("peer_stock_reader.db");
        stock_seed(&db);
        let path = db.to_str().expect("utf8 path").to_owned();
        let db_for_async = db.clone();
        asupersync::test_utils::run_test(|| async move {
            let conn = Connection::open(&path).await.expect("open");
            conn.execute("PRAGMA busy_timeout=200")
                .await
                .expect("busy_timeout");
            conn.execute("INSERT INTO t VALUES (2, 'prior')")
                .await
                .expect("prior");

            let mut stock_reader = ChildPeer::spawn("stock-reader", &db_for_async);
            stock_reader.signal("pin");
            assert_eq!(stock_reader.witness("pinned"), "2");

            conn.execute("BEGIN").await.expect("BEGIN");
            conn.execute("INSERT INTO t VALUES (3, 'blocked-by-reader')")
                .await
                .expect("INSERT");

            tear_shm_header(&db_for_async, TearShape::Copy1IChangeMismatch);
            let torn_bytes = read_shm(&db_for_async);

            let err = conn
                .execute("COMMIT")
                .await
                .expect_err("COMMIT while live stock reader pins WAL_READ_LOCK must refuse");
            assert!(
                matches!(err, FrankenError::BusyRecovery),
                "expected BusyRecovery (261) beside pinned stock reader, got {err:?}"
            );
            assert_eq!(err.extended_error_code(), SQLITE_BUSY_RECOVERY);
            assert!(
                !conn.in_transaction(),
                "BusyRecovery beside pinned reader must end the transaction"
            );
            assert_eq!(
                read_shm(&db_for_async),
                torn_bytes,
                "refused COMMIT must not touch -shm while stock reader pins its mark"
            );

            // Live stock reader's pinned snapshot must still read cleanly.
            stock_reader.signal("check-pinned");
            assert_eq!(stock_reader.witness("pinned-count"), "2");

            // Once stock reader releases its snapshot (while still attached!),
            // a torn-shm COMMIT rebuilds the index and commits cleanly.
            stock_reader.signal("release");
            assert_eq!(stock_reader.witness("released"), "ok");

            conn.execute("BEGIN").await.expect("BEGIN after release");
            conn.execute("INSERT INTO t VALUES (3, 'after-release')")
                .await
                .expect("INSERT after release");
            conn.execute("COMMIT")
                .await
                .expect("COMMIT after stock reader release");
            assert!(
                parse_shm_header(&read_shm(&db_for_async))
                    .expect("parse rebuilt -shm after release")
                    .is_some()
            );

            stock_reader.signal("count");
            assert_eq!(
                stock_reader.witness("count"),
                "3",
                "still-attached stock peer must read the committed row through rebuilt -shm"
            );
            stock_reader.signal("exit");
            stock_reader.finish();
            conn.close().await.expect("close");
        });
        assert_eq!(
            stock_rows(&db),
            vec![
                (1, "seed".to_owned()),
                (2, "prior".to_owned()),
                (3, "after-release".to_owned()),
            ]
        );
        assert_eq!(stock_integrity(&db), "ok");
    }
}

#[test]
fn torn_shm_with_crashed_peer_conflicting_wal_tail_refuses_with_busy_snapshot() {
    if std::env::var_os(CHILD_ROLE_ENV).is_some() {
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let db = dir.path().join("crashed_peer_conflict.db");
    stock_seed(&db);
    let path = db.to_str().expect("utf8 path").to_owned();
    let db_for_async = db.clone();

    asupersync::test_utils::run_test(|| async move {
        let conn = Connection::open(&path).await.expect("open");
        conn.execute("PRAGMA busy_timeout=2000")
            .await
            .expect("busy_timeout");
        conn.execute("INSERT INTO t VALUES (2, 'prior')")
            .await
            .expect("prior");

        conn.execute("BEGIN").await.expect("BEGIN");
        let before = fsqlite_rows(&conn).await;
        assert_eq!(before, vec![(1, "seed".to_owned()), (2, "prior".to_owned())]);
        conn.execute("UPDATE t SET v = 'ours' WHERE id = 1")
            .await
            .expect("UPDATE id=1");

        // A peer commits a conflicting update on id=1 to the WAL and exits;
        // then we tear `-shm` to simulate the peer crashing mid-SHM-publish
        // after writing its committed WAL frame.
        let peer = ChildPeer::spawn("stock-conflicting-writer", &db_for_async);
        assert_eq!(peer.witness("committed"), "peer-committed");
        peer.finish();
        tear_shm_header(&db_for_async, TearShape::Copy1IChangeMismatch);

        // COMMIT must rebuild `-shm` from the WAL (preserving the peer's
        // committed frame!) and detect the conflict against our BEGIN snapshot
        // -> fail closed with SQLITE_BUSY_SNAPSHOT (517), NEVER overwriting
        // 'peer-committed' with 'ours'.
        let err = conn
            .execute("COMMIT")
            .await
            .expect_err("COMMIT over peer's conflicting WAL frame + torn -shm must fail");
        assert!(
            matches!(err, FrankenError::BusySnapshot { .. }),
            "expected BusySnapshot (517), got {err:?}"
        );
        assert_eq!(err.extended_error_code(), SQLITE_BUSY_SNAPSHOT);
        assert!(
            !conn.in_transaction(),
            "BusySnapshot at COMMIT must end the transaction"
        );
        assert!(
            parse_shm_header(&read_shm(&db_for_async))
                .expect("parse rebuilt -shm")
                .is_some(),
            "-shm should be rebuilt to include the peer's committed frame"
        );
        assert_eq!(
            fsqlite_rows(&conn).await,
            vec![
                (1, "peer-committed".to_owned()),
                (2, "prior".to_owned()),
            ],
            "fsqlite must see the peer's committed update, never 'ours'"
        );
        conn.close().await.expect("close");
    });

    assert_eq!(
        stock_rows(&db),
        vec![
            (1, "peer-committed".to_owned()),
            (2, "prior".to_owned()),
        ],
        "stock must see the peer's committed update preserved"
    );
    assert_eq!(stock_integrity(&db), "ok");
}
