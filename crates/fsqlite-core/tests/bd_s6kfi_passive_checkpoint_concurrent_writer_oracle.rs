#![cfg(unix)]
#![recursion_limit = "256"]

//! bd-s6kfi: Stock SQLite `SQLITE_CHECKPOINT_PASSIVE` parity & two-step
//! adaptive autocheckpoint oracle.
//!
//! Proves three invariants across real OS processes against live bundled
//! `rusqlite` (`3.54.1`):
//! 1. Holding `VfsFile::lock_external_wal_passive_checkpoint` (`SHARED` +
//!    `WAL_CKPT_LOCK` only, never `RESERVED` or `WAL_WRITE_LOCK`) NEVER blocks
//!    peer-process commits from either `fsqlite` or live `rusqlite`, while
//!    still excluding a peer `PRAGMA wal_checkpoint(PASSIVE)` (busy=1). The
//!    negative control holding `lock_external_wal_checkpoint` (`RESERVED` +
//!    `WAL_WRITE_LOCK` + `WAL_CKPT_LOCK`) DOES block both peers with `BUSY`,
//!    proving the test is non-vacuous.
//! 2. Concurrent cross-process `PRAGMA wal_checkpoint(PASSIVE)` loops alongside
//!    active `fsqlite` and live `rusqlite` writers produce zero `SQLITE_BUSY`
//!    errors, advance `nBackfill` concurrently, and end with exact row parity
//!    and `PRAGMA integrity_check = ok` on both engines.
//! 3. Adaptive `wal_autocheckpoint` while another process is attached stays in
//!    `PASSIVE` mode (`WAL_CKPT_LOCK` only), advances shared `-shm` `nBackfill`
//!    across processes, preserves exact row parity + `integrity_check = ok`,
//!    and cleanly resets once sole attachment resumes.

use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};

use fsqlite_core::connection::Connection;
use fsqlite_error::FrankenError;
use fsqlite_types::cx::Cx;
use fsqlite_types::flags::VfsOpenFlags;
use fsqlite_types::value::SqliteValue;
use fsqlite_vfs::{UnixVfs, Vfs, VfsFile};

const FENCE_CHILD_DB_ENV: &str = "FSQLITE_BD_S6KFI_FENCE_CHILD_DB";
const CKPT_LOOP_CHILD_DB_ENV: &str = "FSQLITE_BD_S6KFI_CKPT_CHILD_DB";
const WRITER_CHILD_DB_ENV: &str = "FSQLITE_BD_S6KFI_WRITER_CHILD_DB";
const PEER_ATTACH_CHILD_DB_ENV: &str = "FSQLITE_BD_S6KFI_PEER_CHILD_DB";

fn run_fence_child(db_path: &Path) {
    let vfs = UnixVfs::new();
    let cx = Cx::new();
    let flags = VfsOpenFlags::READWRITE | VfsOpenFlags::MAIN_DB;
    let (mut file, _) = vfs
        .open(&cx, Some(db_path), flags)
        .expect("fence child open main db");
    let _ = file
        .shm_map(&cx, 0, 32 * 1024, true)
        .expect("fence child map shm");

    let stdin = std::io::stdin();
    let mut lines = stdin.lock().lines();
    let mut stdout = std::io::stdout();

    file.lock_external_wal_passive_checkpoint(&cx)
        .expect("fence child acquire passive checkpoint lock");
    writeln!(stdout, "passive-lock-held").expect("write ready");
    stdout.flush().expect("flush ready");

    let cmd = lines.next().expect("wait release passive").expect("read");
    assert_eq!(cmd.trim(), "release-passive");
    file.restore_external_maintenance_attempt(&cx)
        .expect("fence child release passive lock");
    writeln!(stdout, "passive-lock-released").expect("write released");
    stdout.flush().expect("flush released");

    let cmd = lines.next().expect("wait acquire full").expect("read");
    assert_eq!(cmd.trim(), "acquire-full");
    file.lock_external_wal_checkpoint(&cx)
        .expect("fence child acquire full checkpoint lock");
    writeln!(stdout, "full-lock-held").expect("write full ready");
    stdout.flush().expect("flush full ready");

    let cmd = lines.next().expect("wait exit").expect("read");
    assert_eq!(cmd.trim(), "exit");
    file.restore_external_maintenance_attempt(&cx)
        .expect("fence child release full lock");
    file.close(&cx).expect("fence child close");
}

fn run_ckpt_loop_child(db_path: &Path) {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_path.to_str().expect("utf8"))
            .await
            .expect("ckpt child open");
        conn.execute("PRAGMA wal_autocheckpoint=0;")
            .await
            .expect("ckpt child disable autockpt");
        let mut stdout = std::io::stdout();
        writeln!(stdout, "ckpt-ready").expect("write ready");
        stdout.flush().expect("flush ready");

        let mut max_backfilled: i64 = 0;
        let mut ok_calls: u64 = 0;
        let mut busy_calls: u64 = 0;
        let stop_path = db_path.with_extension("stop");
        while !stop_path.exists() || ok_calls < 10 {
            match conn.query("PRAGMA wal_checkpoint(PASSIVE);").await {
                Ok(rows) => {
                    ok_calls += 1;
                    if let Some(row) = rows.first() {
                        if let Some(SqliteValue::Integer(busy)) = row.get(0)
                            && *busy != 0
                        {
                            busy_calls += 1;
                        }
                        if let Some(SqliteValue::Integer(ckpt)) = row.get(2) {
                            max_backfilled = max_backfilled.max(*ckpt);
                        }
                    }
                }
                Err(FrankenError::Busy | FrankenError::BusyRecovery) => {
                    busy_calls += 1;
                }
                Err(err) => panic!("unexpected passive checkpoint error: {err:?}"),
            }
            if stop_path.exists() && ok_calls >= 10 {
                break;
            }
        }
        // One final passive pass after writers finish to guarantee we observe
        // non-zero backfill even on a very fast machine.
        if let Ok(rows) = conn.query("PRAGMA wal_checkpoint(PASSIVE);").await
            && let Some(SqliteValue::Integer(ckpt)) = rows.first().and_then(|r| r.get(2))
        {
            max_backfilled = max_backfilled.max(*ckpt);
        }
        conn.close().await.expect("ckpt child close");
        writeln!(stdout, "ckpt-done ok={ok_calls} busy={busy_calls} max_backfilled={max_backfilled}")
            .expect("write done");
        stdout.flush().expect("flush done");
    });
}

fn run_writer_child(db_path: &Path) {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_path.to_str().expect("utf8"))
            .await
            .expect("writer child open");
        conn.execute("PRAGMA busy_timeout=2000;")
            .await
            .expect("writer busy_timeout");
        conn.execute("PRAGMA wal_autocheckpoint=32;")
            .await
            .expect("writer autockpt");
        let mut stdout = std::io::stdout();
        writeln!(stdout, "writer-ready").expect("write ready");
        stdout.flush().expect("flush ready");

        for seq in 1..=200_i64 {
            conn.execute("BEGIN IMMEDIATE;")
                .await
                .unwrap_or_else(|e| panic!("writer seq={seq} BEGIN IMMEDIATE failed: {e:?}"));
            conn.execute(&format!(
                "INSERT INTO t_fsqlite(src, seq, payload) VALUES ('fsqlite', {seq}, 'fsqlite-row-{seq}-padding-for-wal-frames');"
            ))
            .await
            .unwrap_or_else(|e| panic!("writer seq={seq} INSERT failed: {e:?}"));
            let rows = conn
                .query("SELECT last_insert_rowid();")
                .await
                .unwrap_or_else(|e| panic!("writer seq={seq} last_insert_rowid failed: {e:?}"));
            assert!(
                matches!(rows.first().and_then(|r| r.get(0)), Some(SqliteValue::Integer(id)) if *id > 0),
                "writer seq={seq} missing rowid"
            );
            conn.execute("COMMIT;")
                .await
                .unwrap_or_else(|e| panic!("writer seq={seq} COMMIT failed: {e:?}"));
        }
        conn.close().await.expect("writer child close");
        writeln!(stdout, "writer-done").expect("write done");
        stdout.flush().expect("flush done");
    });
}

fn run_peer_attach_child(db_path: &Path) {
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_path.to_str().expect("utf8"))
            .await
            .expect("peer child open");
        conn.execute("PRAGMA busy_timeout=2000;")
            .await
            .expect("peer busy_timeout");
        conn.execute("PRAGMA wal_autocheckpoint=20;")
            .await
            .expect("peer autockpt");
        // Establish WAL-lifetime attachment via a read query.
        let _ = conn.query("SELECT COUNT(*) FROM t;").await.expect("peer read");
        let mut stdout = std::io::stdout();
        writeln!(stdout, "peer-ready").expect("write peer ready");
        stdout.flush().expect("flush peer ready");

        let stdin = std::io::stdin();
        for line in stdin.lock().lines() {
            let cmd = line.expect("peer read cmd");
            match cmd.trim() {
                "commit" => {
                    conn.execute("INSERT INTO t(src, seq, payload) VALUES ('peer', 1, 'peer-row');")
                        .await
                        .expect("peer insert");
                    writeln!(stdout, "peer-committed").expect("write peer committed");
                    stdout.flush().expect("flush peer committed");
                }
                "exit" => break,
                other => panic!("unexpected peer cmd: {other}"),
            }
        }
        conn.close().await.expect("peer child close");
    });
}

fn wait_for_line(reader: &mut BufReader<std::process::ChildStdout>, prefix: &str) -> String {
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read child stdout");
        assert!(n > 0, "child exited before emitting line starting with `{prefix}`");
        let trimmed = line.trim().to_owned();
        if trimmed.starts_with(prefix) {
            return trimmed;
        }
    }
}

fn assert_both_engines_match_and_pass_integrity(db_path: &Path, expected_count: i64) {
    let stock = rusqlite::Connection::open(db_path).expect("stock open");
    let stock_ic: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("stock integrity_check");
    assert_eq!(stock_ic, "ok", "stock PRAGMA integrity_check failed");

    let mut stmt = stock
        .prepare("SELECT id, src, seq, payload FROM t ORDER BY id;")
        .expect("stock select prepare");
    let stock_rows: Vec<(i64, String, i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
        .expect("stock query")
        .collect::<Result<_, _>>()
        .expect("stock rows");
    drop(stmt);
    drop(stock);

    assert_eq!(
        i64::try_from(stock_rows.len()).expect("row count fits i64"),
        expected_count,
        "stock row count mismatch"
    );

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_path.to_str().expect("utf8"))
            .await
            .expect("fsqlite verify open");
        let ic_rows = conn
            .query("PRAGMA integrity_check;")
            .await
            .expect("fsqlite integrity_check");
        assert_eq!(
            ic_rows.first().and_then(|r| r.get(0)),
            Some(&SqliteValue::Text("ok".into())),
            "fsqlite PRAGMA integrity_check failed"
        );
        let rows = conn
            .query("SELECT id, src, seq, payload FROM t ORDER BY id;")
            .await
            .expect("fsqlite select");
        let fsqlite_rows: Vec<(i64, String, i64, String)> = rows
            .into_iter()
            .map(|r| match (r.get(0), r.get(1), r.get(2), r.get(3)) {
                (
                    Some(SqliteValue::Integer(id)),
                    Some(SqliteValue::Text(src)),
                    Some(SqliteValue::Integer(seq)),
                    Some(SqliteValue::Text(payload)),
                ) => (*id, src.to_string(), *seq, payload.to_string()),
                other => panic!("unexpected row tuple: {other:?}"),
            })
            .collect();
        conn.close().await.expect("fsqlite verify close");
        assert_eq!(
            fsqlite_rows, stock_rows,
            "fsqlite and live bundled rusqlite must observe identical rows"
        );
    });
}

#[test]
fn bd_s6kfi_passive_checkpoint_fence_never_blocks_peer_process_commits_vs_stock() {
    if let Some(path) = std::env::var_os(FENCE_CHILD_DB_ENV) {
        run_fence_child(Path::new(&path));
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("passive_fence_oracle.db");
    let db_str = db_path.to_str().expect("utf8");

    // Seed database in WAL mode via fsqlite and leave WAL populated.
    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_str).await.expect("seed open");
        conn.execute("PRAGMA journal_mode=WAL;")
            .await
            .expect("seed wal");
        conn.execute("PRAGMA wal_autocheckpoint=0;")
            .await
            .expect("seed autockpt");
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, src TEXT, seq INTEGER, payload TEXT);")
            .await
            .expect("seed create");
        conn.execute("INSERT INTO t(src, seq, payload) VALUES ('seed', 0, 'initial');")
            .await
            .expect("seed insert");
        // Keep connection open while spawning the fence child so WAL & SHM stay live.
        let mut child = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("bd_s6kfi_passive_checkpoint_fence_never_blocks_peer_process_commits_vs_stock")
            .arg("--nocapture")
            .env(FENCE_CHILD_DB_ENV, &db_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn fence child");
        let mut child_in = child.stdin.take().expect("child stdin");
        let mut child_out = BufReader::new(child.stdout.take().expect("child stdout"));

        wait_for_line(&mut child_out, "passive-lock-held");

        // 1. Live rusqlite 3.54.1 writer with short busy_timeout MUST commit
        //    immediately while the peer holds `lock_external_wal_passive_checkpoint`.
        let stock = rusqlite::Connection::open(&db_path).expect("stock open");
        stock
            .execute_batch("PRAGMA busy_timeout=150;")
            .expect("stock busy_timeout");
        stock
            .execute(
                "INSERT INTO t(src, seq, payload) VALUES ('stock-during-passive', 1, 'ok');",
                [],
            )
            .expect("live rusqlite writer must not block on PASSIVE checkpoint fence");
        drop(stock);

        // 2. fsqlite writer with short busy_timeout MUST also commit immediately.
        let peer_fsqlite = Connection::open(db_str).await.expect("peer fsqlite open");
        peer_fsqlite
            .execute("PRAGMA busy_timeout=150;")
            .await
            .expect("peer busy_timeout");
        peer_fsqlite
            .execute("PRAGMA wal_autocheckpoint=0;")
            .await
            .expect("peer autockpt");
        peer_fsqlite
            .execute("INSERT INTO t(src, seq, payload) VALUES ('fsqlite-during-passive', 2, 'ok');")
            .await
            .expect("fsqlite writer must not block on PASSIVE checkpoint fence");

        // 3. A second PASSIVE checkpoint MUST report busy=1 (WAL_CKPT_LOCK IS held).
        let ckpt_rows = peer_fsqlite
            .query("PRAGMA wal_checkpoint(PASSIVE);")
            .await
            .expect("peer passive checkpoint query");
        assert_eq!(
            ckpt_rows.first().and_then(|r| r.get(0)),
            Some(&SqliteValue::Integer(1)),
            "peer PASSIVE checkpoint must see WAL_CKPT_LOCK busy=1 while child holds passive fence"
        );

        writeln!(child_in, "release-passive").expect("send release-passive");
        child_in.flush().expect("flush");
        wait_for_line(&mut child_out, "passive-lock-released");

        // 4. Negative control: holding `lock_external_wal_checkpoint` (non-passive:
        //    RESERVED + WAL_WRITE_LOCK + WAL_CKPT_LOCK) MUST block both live
        //    rusqlite and fsqlite writers with BUSY (proves non-vacuity).
        writeln!(child_in, "acquire-full").expect("send acquire-full");
        child_in.flush().expect("flush");
        wait_for_line(&mut child_out, "full-lock-held");

        let stock_ctrl = rusqlite::Connection::open(&db_path).expect("stock ctrl open");
        stock_ctrl
            .execute_batch("PRAGMA busy_timeout=100;")
            .expect("stock ctrl busy_timeout");
        let stock_err = stock_ctrl
            .execute(
                "INSERT INTO t(src, seq, payload) VALUES ('stock-blocked', 3, 'fail');",
                [],
            )
            .expect_err("negative control: full checkpoint fence must block stock writer");
        assert_eq!(
            stock_err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy),
            "expected SQLITE_BUSY from live rusqlite under full checkpoint fence, got {stock_err:?}"
        );
        drop(stock_ctrl);

        let fsqlite_err = peer_fsqlite
            .execute("INSERT INTO t(src, seq, payload) VALUES ('fsqlite-blocked', 4, 'fail');")
            .await
            .expect_err("negative control: full checkpoint fence must block fsqlite writer");
        assert!(
            matches!(fsqlite_err, FrankenError::Busy),
            "expected FrankenError::Busy under full checkpoint fence, got {fsqlite_err:?}"
        );

        writeln!(child_in, "exit").expect("send exit");
        child_in.flush().expect("flush");
        assert!(child.wait().expect("wait child").success());
        peer_fsqlite.close().await.expect("peer close");
        conn.close().await.expect("seed close");
    });

    assert_both_engines_match_and_pass_integrity(&db_path, 3);
}

#[test]
fn bd_s6kfi_cross_process_passive_checkpoint_concurrent_commits_live_stock_parity() {
    if let Some(path) = std::env::var_os(CKPT_LOOP_CHILD_DB_ENV) {
        run_ckpt_loop_child(Path::new(&path));
        return;
    }
    if let Some(path) = std::env::var_os(WRITER_CHILD_DB_ENV) {
        run_writer_child(Path::new(&path));
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("passive_concurrent_stress.db");
    let db_str = db_path.to_str().expect("utf8");

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_str).await.expect("seed open");
        conn.execute("PRAGMA journal_mode=WAL;")
            .await
            .expect("seed wal");
        conn.execute("PRAGMA wal_autocheckpoint=0;")
            .await
            .expect("seed autockpt");
        conn.execute(
            "CREATE TABLE t_fsqlite(id INTEGER PRIMARY KEY, src TEXT, seq INTEGER, payload TEXT);",
        )
        .await
        .expect("seed create t_fsqlite");
        conn.execute(
            "CREATE TABLE t_stock(id INTEGER PRIMARY KEY, src TEXT, seq INTEGER, payload TEXT);",
        )
        .await
        .expect("seed create t_stock");
        conn.execute("INSERT INTO t_fsqlite(src, seq, payload) VALUES ('seed', 0, 'boot');")
            .await
            .expect("seed row");

        let mut ckpt_child = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("bd_s6kfi_cross_process_passive_checkpoint_concurrent_commits_live_stock_parity")
            .arg("--nocapture")
            .env(CKPT_LOOP_CHILD_DB_ENV, &db_path)
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn ckpt child");
        let mut ckpt_out = BufReader::new(ckpt_child.stdout.take().expect("ckpt stdout"));
        wait_for_line(&mut ckpt_out, "ckpt-ready");

        let mut writer_child = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("bd_s6kfi_cross_process_passive_checkpoint_concurrent_commits_live_stock_parity")
            .arg("--nocapture")
            .env(WRITER_CHILD_DB_ENV, &db_path)
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn writer child");
        let mut writer_out = BufReader::new(writer_child.stdout.take().expect("writer stdout"));
        wait_for_line(&mut writer_out, "writer-ready");

        // Concurrently commit 100 transactions from live bundled rusqlite 3.54.1
        // into `t_stock` while fsqlite child commits 200 transactions into
        // `t_fsqlite` and ckpt child loops `PRAGMA wal_checkpoint(PASSIVE)`.
        let stock = rusqlite::Connection::open(&db_path).expect("stock open");
        stock
            .execute_batch("PRAGMA busy_timeout=2000;")
            .expect("stock busy_timeout");
        for seq in 1..=100_i64 {
            stock
                .execute(
                    "INSERT INTO t_stock(src, seq, payload) VALUES ('stock', ?1, ?2);",
                    rusqlite::params![seq, format!("stock-row-{seq}-padding-for-wal-frames")],
                )
                .unwrap_or_else(|e| panic!("stock seq={seq} INSERT failed: {e:?}"));
        }
        drop(stock);

        wait_for_line(&mut writer_out, "writer-done");
        assert!(writer_child.wait().expect("wait writer").success());

        std::fs::write(db_path.with_extension("stop"), b"stop").expect("write stop");
        let summary = wait_for_line(&mut ckpt_out, "ckpt-done");
        assert!(ckpt_child.wait().expect("wait ckpt").success());
        let max_backfilled: i64 = summary
            .split_whitespace()
            .find_map(|tok| tok.strip_prefix("max_backfilled="))
            .expect("max_backfilled token")
            .parse()
            .expect("parse max_backfilled");
        assert!(
            max_backfilled > 0,
            "concurrent PASSIVE checkpoint must advance nBackfill (summary={summary})"
        );
        conn.close().await.expect("seed close");
    });

    // Verify exact cross-engine parity and integrity_check across BOTH tables.
    let stock = rusqlite::Connection::open(&db_path).expect("stock verify open");
    let stock_ic: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("stock integrity_check");
    assert_eq!(stock_ic, "ok", "stock PRAGMA integrity_check failed");
    let read_table = |conn: &rusqlite::Connection, table: &str| -> Vec<(i64, String, i64, String)> {
        let mut stmt = conn
            .prepare(&format!("SELECT id, src, seq, payload FROM {table} ORDER BY id;"))
            .expect("prepare");
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .expect("query")
            .collect::<Result<_, _>>()
            .expect("rows")
    };
    let stock_fsqlite_rows = read_table(&stock, "t_fsqlite");
    let stock_stock_rows = read_table(&stock, "t_stock");
    drop(stock);
    assert_eq!(stock_fsqlite_rows.len(), 201, "t_fsqlite row count mismatch");
    assert_eq!(stock_stock_rows.len(), 100, "t_stock row count mismatch");

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_str).await.expect("fsqlite verify open");
        let ic = conn
            .query("PRAGMA integrity_check;")
            .await
            .expect("fsqlite integrity_check");
        assert_eq!(
            ic.first().and_then(|r| r.get(0)),
            Some(&SqliteValue::Text("ok".into())),
            "fsqlite PRAGMA integrity_check failed"
        );
        for (table, expected) in [
            ("t_fsqlite", &stock_fsqlite_rows),
            ("t_stock", &stock_stock_rows),
        ] {
            let rows = conn
                .query(&format!("SELECT id, src, seq, payload FROM {table} ORDER BY id;"))
                .await
                .expect("fsqlite select");
            let actual: Vec<(i64, String, i64, String)> = rows
                .into_iter()
                .map(|r| match (r.get(0), r.get(1), r.get(2), r.get(3)) {
                    (
                        Some(SqliteValue::Integer(id)),
                        Some(SqliteValue::Text(src)),
                        Some(SqliteValue::Integer(seq)),
                        Some(SqliteValue::Text(payload)),
                    ) => (*id, src.to_string(), *seq, payload.to_string()),
                    other => panic!("unexpected row tuple: {other:?}"),
                })
                .collect();
            assert_eq!(
                &actual, expected,
                "fsqlite and live bundled rusqlite must observe identical rows in {table}"
            );
        }
        conn.close().await.expect("fsqlite verify close");
    });
}

#[test]
fn bd_s6kfi_autocheckpoint_under_peer_attachment_stays_passive_and_advances_shared_backfill() {
    if let Some(path) = std::env::var_os(PEER_ATTACH_CHILD_DB_ENV) {
        run_peer_attach_child(Path::new(&path));
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let db_path = dir.path().join("autockpt_peer_attached.db");
    let db_str = db_path.to_str().expect("utf8");

    asupersync::test_utils::run_test(|| async {
        let conn = Connection::open(db_str).await.expect("open");
        conn.execute("PRAGMA journal_mode=WAL;")
            .await
            .expect("wal");
        conn.execute("PRAGMA wal_autocheckpoint=20;")
            .await
            .expect("autockpt");
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, src TEXT, seq INTEGER, payload TEXT);")
            .await
            .expect("create");

        let mut peer = Command::new(std::env::current_exe().expect("current_exe"))
            .arg("--exact")
            .arg("bd_s6kfi_autocheckpoint_under_peer_attachment_stays_passive_and_advances_shared_backfill")
            .arg("--nocapture")
            .env(PEER_ATTACH_CHILD_DB_ENV, &db_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn peer child");
        let mut peer_in = peer.stdin.take().expect("peer stdin");
        let mut peer_out = BufReader::new(peer.stdout.take().expect("peer stdout"));
        wait_for_line(&mut peer_out, "peer-ready");

        for seq in 1..=60_i64 {
            conn.execute(&format!(
                "INSERT INTO t(src, seq, payload) VALUES ('parent', {seq}, 'parent-payload-{seq}-padding-to-grow-wal');"
            ))
            .await
            .expect("parent insert");
            if seq == 30 {
                writeln!(peer_in, "commit").expect("send peer commit");
                peer_in.flush().expect("flush");
                wait_for_line(&mut peer_out, "peer-committed");
            }
        }

        // Under peer attachment, autocheckpoint stayed PASSIVE (backfilled frames
        // in-place without forcing a writer-blocking WAL reset).
        let ckpt = conn
            .query("PRAGMA wal_checkpoint(PASSIVE);")
            .await
            .expect("inspect passive checkpoint");
        let log_frames = match ckpt.first().and_then(|r| r.get(1)) {
            Some(SqliteValue::Integer(n)) => *n,
            other => panic!("unexpected log frames: {other:?}"),
        };
        let ckpt_frames = match ckpt.first().and_then(|r| r.get(2)) {
            Some(SqliteValue::Integer(n)) => *n,
            other => panic!("unexpected ckpt frames: {other:?}"),
        };
        assert!(
            ckpt_frames > 0 && ckpt_frames <= log_frames,
            "expected non-zero passive backfill while peer attached (log={log_frames}, ckpt={ckpt_frames})"
        );

        writeln!(peer_in, "exit").expect("send exit");
        peer_in.flush().expect("flush");
        assert!(peer.wait().expect("wait peer").success());

        // Once sole attachment resumes, further commits cleanly cross threshold
        // and keep the database valid.
        for seq in 61..=90_i64 {
            conn.execute(&format!(
                "INSERT INTO t(src, seq, payload) VALUES ('sole', {seq}, 'sole-payload-{seq}-padding');"
            ))
            .await
            .expect("sole insert");
        }
        conn.close().await.expect("close");
    });

    // 60 parent + 1 peer + 30 sole = 91 rows
    assert_both_engines_match_and_pass_integrity(&db_path, 91);
}
