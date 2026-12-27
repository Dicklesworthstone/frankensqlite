//! FrankenOS audit #548: Safe merge ladder on real concurrent commits.
//!
//! Covers all three acceptance checklists for Dicklesworthstone/frankensqlite#548:
//! 1. Disjoint rows on the same leaf with two independent file-backed WAL
//!    connections: verifies the production merge-ladder branch is taken, both
//!    acknowledged changes survive close+reopen (verified by both FrankenSQLite
//!    and bundled stock SQLite `integrity_check`), matches both legal serial
//!    executions (`A;B` and `B;A`), and `PRAGMA fsqlite.write_merge = OFF`
//!    forces typed `BusySnapshot` without disabling SSI.
//! 2. Adverse races: conflicting read (write skew -> full SSI abort), same-row
//!    lost-update attempt (`CellOverlap`), unique-index collision, root-leaf
//!    split, exhausted intent budget (`PRAGMA fsqlite.write_merge_max_intents`),
//!    and faulty-merge injection caught by `fsqlite_harness::serializability_oracle`.
//! 3. Multi-threaded concurrent-writer corpus executed with the safe merge
//!    ladder enabled (`SAFE`) and disabled (`OFF`), reporting attempted merges,
//!    successes, retries, abort buckets, and lost updates separately.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Instant;

use asupersync::runtime::RuntimeBuilder;
use fsqlite::{Connection, FrankenError, SqliteValue, WriteMergeMode, WriteMergeStats};
use fsqlite_harness::failure_bundle::{ExecutionLaneEvidence, ObservedExecutionLane};
use fsqlite_harness::serializability_oracle::{
    BeginMode, HistoryEvent, HistoryOperation, HistoryValue, HistoryWorkload, OracleVerdict,
    ScheduleProvenance, TRANSACTION_HISTORY_SCHEMA_VERSION, TransactionHistory, check_history,
};
use fsqlite_harness::test_inventory::ExecutionLane;

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    RuntimeBuilder::current_thread()
        .build()
        .expect("build current-thread runtime")
        .block_on(future)
}

async fn open_wal_concurrent(path: &Path, mode: &str) -> Connection {
    let conn = Connection::open(path.to_str().expect("utf-8 path"))
        .await
        .expect("open fsqlite connection");
    conn.execute("PRAGMA journal_mode = WAL;")
        .await
        .expect("set WAL");
    conn.execute("PRAGMA synchronous = NORMAL;")
        .await
        .expect("set synchronous");
    conn.execute("PRAGMA busy_timeout = 5000;")
        .await
        .expect("set busy_timeout");
    conn.execute("PRAGMA fsqlite.concurrent_mode = ON;")
        .await
        .expect("set concurrent_mode");
    conn.execute(&format!("PRAGMA fsqlite.write_merge = {mode};"))
        .await
        .expect("set write_merge");
    conn
}

async fn query_kv_rows(conn: &Connection, table: &str) -> BTreeMap<i64, String> {
    let rows = conn
        .query(&format!("SELECT id, v FROM {table} ORDER BY id;"))
        .await
        .expect("select rows");
    rows.into_iter()
        .map(|row| {
            let id = match row.values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("expected integer id, got {other:?}"),
            };
            let v = match &row.values()[1] {
                SqliteValue::Text(s) => s.to_string(),
                other => panic!("expected text v, got {other:?}"),
            };
            (id, v)
        })
        .collect()
}

fn stock_check_and_read_kv(path: &Path, table: &str) -> BTreeMap<i64, String> {
    let stock = rusqlite::Connection::open(path).expect("stock sqlite open");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .expect("stock integrity_check");
    assert_eq!(integrity, "ok", "stock SQLite integrity_check failed");

    let mut stmt = stock
        .prepare(&format!("SELECT id, v FROM {table} ORDER BY id;"))
        .expect("prepare stock select");
    let rows = stmt
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .expect("query stock rows");
    rows.map(|r| r.expect("stock row")).collect()
}

fn stock_serial_reference(
    setup_sql: &str,
    first_sql: &str,
    second_sql: &str,
    table: &str,
) -> BTreeMap<i64, String> {
    let stock = rusqlite::Connection::open_in_memory().expect("stock in-memory");
    stock.execute_batch(setup_sql).expect("stock setup");
    stock.execute_batch(first_sql).expect("stock first");
    stock.execute_batch(second_sql).expect("stock second");
    let mut stmt = stock
        .prepare(&format!("SELECT id, v FROM {table} ORDER BY id;"))
        .expect("prepare serial select");
    let rows = stmt
        .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
        .expect("query serial rows");
    rows.map(|r| r.expect("serial row")).collect()
}

fn make_register_history(
    scenario_id: &str,
    initial_state: BTreeMap<String, HistoryValue>,
    final_state: BTreeMap<String, HistoryValue>,
    events: Vec<HistoryEvent>,
    workload: HistoryWorkload,
) -> TransactionHistory {
    let run_id = format!("audit548-{scenario_id}");
    let trace_id = format!("trace-{scenario_id}");
    let evidence = ExecutionLaneEvidence::from_observations(
        ExecutionLane::MvccRequired,
        vec![
            ObservedExecutionLane::SqlResult,
            ObservedExecutionLane::PagerBacked,
            ObservedExecutionLane::Mvcc,
        ],
        &trace_id,
        &run_id,
        scenario_id,
        "UPDATE",
        "file_wal",
        "write_merge_safe",
        "file_wal:write_merge_safe",
        Vec::new(),
        true,
    );
    let mut history = TransactionHistory {
        schema_version: TRANSACTION_HISTORY_SCHEMA_VERSION.to_owned(),
        run_id,
        trace_id,
        scenario_id: scenario_id.to_owned(),
        seed: 548,
        engine_git_sha: "audit548-local".to_owned(),
        engine_dirty: false,
        workload,
        schedule: ScheduleProvenance::observation_only("audit548_safe_merge_ladder"),
        execution_lane_evidence: vec![evidence],
        concurrent_mode_enabled: true,
        reopen_concurrent_mode_enabled: Some(true),
        initial_state,
        final_state,
        final_state_sha256: String::new(),
        events,
    };
    history.refresh_final_state_hash();
    history
}

#[test]
fn acceptance_1_disjoint_same_leaf_merges_survives_reopen_and_matches_serial() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let setup_sql = "
            CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
            INSERT INTO kv (id, v) VALUES
                (1, 'init1'), (2, 'init2'), (3, 'init3'), (4, 'init4'),
                (5, 'init5'), (6, 'init6'), (7, 'init7'), (8, 'init8');
        ";

        // ── SAFE mode: disjoint rows in the same single-leaf table merge ──
        let safe_db = dir.path().join("safe_disjoint.db");
        {
            let setup = open_wal_concurrent(&safe_db, "SAFE").await;
            setup.execute_batch(setup_sql).await.expect("seed safe_db");
            let page_count = match setup.query("PRAGMA page_count;").await.unwrap()[0].values()[0] {
                SqliteValue::Integer(n) => n,
                ref other => panic!("unexpected page_count: {other:?}"),
            };
            // Page 1 = sqlite_master, Page 2 = single LeafTable page holding all 8 rows.
            assert_eq!(
                page_count, 2,
                "all 8 rows must fit on a single leaf page (page 2)"
            );
            setup.close().await.expect("close setup");
        }

        let conn_a = open_wal_concurrent(&safe_db, "SAFE").await;
        let conn_b = open_wal_concurrent(&safe_db, "SAFE").await;
        assert_eq!(conn_a.write_merge_mode(), WriteMergeMode::Safe);
        assert_eq!(conn_b.write_merge_mode(), WriteMergeMode::Safe);

        conn_a.execute("BEGIN CONCURRENT;").await.expect("begin A");
        conn_b.execute("BEGIN CONCURRENT;").await.expect("begin B");
        let snap_a = conn_a
            .current_concurrent_snapshot_seq()
            .expect("snapshot A");
        let snap_b = conn_b
            .current_concurrent_snapshot_seq()
            .expect("snapshot B");
        assert_eq!(
            snap_a, snap_b,
            "both connections must start on the exact same snapshot"
        );

        // Connection A updates row 1 and commits first, advancing page 2 past snap_b.
        conn_a
            .execute("UPDATE kv SET v = 'from_a' WHERE id = 1;")
            .await
            .expect("update A");
        conn_a.execute("COMMIT;").await.expect("commit A");

        // Connection B updates disjoint row 2 on the SAME leaf page 2 from snap_b.
        conn_b
            .execute("UPDATE kv SET v = 'from_b' WHERE id = 2;")
            .await
            .expect("update B");
        conn_b
            .execute("COMMIT;")
            .await
            .expect("safe merge ladder must merge disjoint row 2 on same leaf page");

        let stats_b = conn_b.write_merge_stats();
        assert!(
            stats_b.attempts >= 1 && stats_b.structured_merges >= 1,
            "production merge-ladder branch must be taken: {stats_b:?}"
        );

        // Verify PRAGMA fsqlite.write_merge_stats observability without turning SSI off.
        let pragma_rows = conn_b
            .query("PRAGMA fsqlite.write_merge_stats;")
            .await
            .expect("query write_merge_stats");
        assert_eq!(pragma_rows.len(), 1);
        let vals = pragma_rows[0].values();
        assert_eq!(vals[0], SqliteValue::Text("SAFE".into()));
        assert_eq!(vals[1], SqliteValue::Integer(1), "SSI must remain active");
        assert!(matches!(vals[3], SqliteValue::Integer(n) if n >= 1));
        assert!(matches!(vals[4], SqliteValue::Integer(n) if n >= 1));

        conn_a.close().await.expect("close A");
        conn_b.close().await.expect("close B");

        // Reopen with BOTH FrankenSQLite and stock SQLite; compare with BOTH legal
        // serial executions (A;B and B;A).
        let reopened = open_wal_concurrent(&safe_db, "SAFE").await;
        let fsqlite_rows = query_kv_rows(&reopened, "kv").await;
        reopened.close().await.expect("close reopened");
        let stock_rows = stock_check_and_read_kv(&safe_db, "kv");

        let serial_ab = stock_serial_reference(
            setup_sql,
            "UPDATE kv SET v = 'from_a' WHERE id = 1;",
            "UPDATE kv SET v = 'from_b' WHERE id = 2;",
            "kv",
        );
        let serial_ba = stock_serial_reference(
            setup_sql,
            "UPDATE kv SET v = 'from_b' WHERE id = 2;",
            "UPDATE kv SET v = 'from_a' WHERE id = 1;",
            "kv",
        );
        assert_eq!(fsqlite_rows, stock_rows, "fsqlite vs stock reopen parity");
        assert_eq!(stock_rows, serial_ab, "must match serial order A;B");
        assert_eq!(stock_rows, serial_ba, "must match serial order B;A");

        // Oracle verification of the observed merged execution.
        let initial_state = BTreeMap::from([
            ("kv:1".to_owned(), HistoryValue::Text("init1".to_owned())),
            ("kv:2".to_owned(), HistoryValue::Text("init2".to_owned())),
        ]);
        let final_state = BTreeMap::from([
            (
                "kv:1".to_owned(),
                HistoryValue::Text(stock_rows[&1].clone()),
            ),
            (
                "kv:2".to_owned(),
                HistoryValue::Text(stock_rows[&2].clone()),
            ),
        ]);
        let history = make_register_history(
            "disjoint_same_leaf_safe_merge",
            initial_state,
            final_state,
            vec![
                HistoryEvent {
                    event_id: 0,
                    logical_time: 1,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 1,
                    logical_time: 2,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 2,
                    logical_time: 3,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "kv:1".to_owned(),
                        value: HistoryValue::Text("from_a".to_owned()),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 3,
                    logical_time: 4,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Commit,
                },
                HistoryEvent {
                    event_id: 4,
                    logical_time: 5,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "kv:2".to_owned(),
                        value: HistoryValue::Text("from_b".to_owned()),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 5,
                    logical_time: 6,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Commit,
                },
            ],
            HistoryWorkload::Register,
        );
        let report = check_history(&history).expect("check valid merged history");
        assert_eq!(
            report.verdict,
            OracleVerdict::Serializable,
            "valid disjoint merge must be serializable: {report:?}"
        );

        // ── OFF mode: same scenario fails closed with BusySnapshot, SSI still ON ──
        let off_db = dir.path().join("off_disjoint.db");
        {
            let setup = open_wal_concurrent(&off_db, "OFF").await;
            setup.execute_batch(setup_sql).await.expect("seed off_db");
            setup.close().await.expect("close off setup");
        }
        let off_a = open_wal_concurrent(&off_db, "OFF").await;
        let off_b = open_wal_concurrent(&off_db, "OFF").await;
        assert_eq!(off_b.write_merge_mode(), WriteMergeMode::Off);
        assert!(!off_b.should_skip_ssi_validation(0));

        off_a.execute("BEGIN CONCURRENT;").await.unwrap();
        off_b.execute("BEGIN CONCURRENT;").await.unwrap();
        off_a
            .execute("UPDATE kv SET v = 'from_a' WHERE id = 1;")
            .await
            .unwrap();
        off_a.execute("COMMIT;").await.unwrap();
        off_b
            .execute("UPDATE kv SET v = 'from_b' WHERE id = 2;")
            .await
            .unwrap();
        let off_err = off_b
            .execute("COMMIT;")
            .await
            .expect_err("OFF must reject same-leaf base drift");
        assert!(
            matches!(off_err, FrankenError::BusySnapshot { .. }),
            "OFF must return typed BusySnapshot, got: {off_err:?}"
        );
        if off_b.in_transaction() {
            off_b.execute("ROLLBACK;").await.unwrap();
        }
        let off_stats = off_b.write_merge_stats();
        assert_eq!(off_stats.structured_merges, 0);
        assert!(
            off_stats.aborts_policy_off >= 1,
            "OFF refusal must be recorded in stats: {off_stats:?}"
        );
        let off_pragma = off_b
            .query("PRAGMA fsqlite.write_merge_stats;")
            .await
            .unwrap();
        assert_eq!(off_pragma[0].values()[0], SqliteValue::Text("OFF".into()));
        assert_eq!(
            off_pragma[0].values()[1],
            SqliteValue::Integer(1),
            "OFF must keep SSI active"
        );
        off_a.close().await.unwrap();
        off_b.close().await.unwrap();
    });
}

#[test]
fn acceptance_2_adverse_races_and_faulty_merge_detection() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");

        // ── (2a) Conflicting read (write skew) must still be aborted by full SSI ──
        let skew_db = dir.path().join("write_skew.db");
        {
            let setup = open_wal_concurrent(&skew_db, "SAFE").await;
            setup
                .execute_batch(
                    "CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL);
                     INSERT INTO acct (id, bal) VALUES (1, 100), (2, 100);",
                )
                .await
                .unwrap();
            setup.close().await.unwrap();
        }
        let sa = open_wal_concurrent(&skew_db, "SAFE").await;
        let sb = open_wal_concurrent(&skew_db, "SAFE").await;
        sa.execute("BEGIN CONCURRENT;").await.unwrap();
        sb.execute("BEGIN CONCURRENT;").await.unwrap();
        let _ = sa
            .query("SELECT bal FROM acct WHERE id = 2;")
            .await
            .unwrap();
        let _ = sb
            .query("SELECT bal FROM acct WHERE id = 1;")
            .await
            .unwrap();
        sa.execute("UPDATE acct SET bal = 0 WHERE id = 1;")
            .await
            .unwrap();
        sa.execute("COMMIT;").await.unwrap();
        sb.execute("UPDATE acct SET bal = 0 WHERE id = 2;")
            .await
            .unwrap();
        let skew_err = sb
            .execute("COMMIT;")
            .await
            .expect_err("write skew must be aborted by full SSI even when leaf cells are disjoint");
        assert!(
            matches!(skew_err, FrankenError::BusySnapshot { .. }),
            "write skew must return typed BusySnapshot, got: {skew_err:?}"
        );
        if sb.in_transaction() {
            sb.execute("ROLLBACK;").await.unwrap();
        }
        let skew_stats = sb.write_merge_stats();
        assert_eq!(skew_stats.structured_merges, 0);
        assert!(
            skew_stats.aborts_ssi >= 1,
            "SSI abort counter must record write-skew rejection: {skew_stats:?}"
        );
        sa.close().await.unwrap();
        sb.close().await.unwrap();
        {
            let stock = rusqlite::Connection::open(&skew_db).unwrap();
            let sum: i64 = stock
                .query_row("SELECT SUM(bal) FROM acct;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(sum, 100, "write skew invariant SUM(bal) >= 100 violated");
        }

        // ── (2b) Same-row lost-update attempt must be rejected with CellOverlap ──
        let overlap_db = dir.path().join("same_row.db");
        {
            let setup = open_wal_concurrent(&overlap_db, "SAFE").await;
            setup
                .execute_batch(
                    "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     INSERT INTO kv (id, v) VALUES (1, 'v0'), (2, 'v0'), (3, 'v0');",
                )
                .await
                .unwrap();
            setup.close().await.unwrap();
        }
        let oa = open_wal_concurrent(&overlap_db, "SAFE").await;
        let ob = open_wal_concurrent(&overlap_db, "SAFE").await;
        oa.execute("BEGIN CONCURRENT;").await.unwrap();
        ob.execute("BEGIN CONCURRENT;").await.unwrap();
        oa.execute("UPDATE kv SET v = 'winner' WHERE id = 3;")
            .await
            .unwrap();
        oa.execute("COMMIT;").await.unwrap();
        ob.execute("UPDATE kv SET v = 'loser' WHERE id = 3;")
            .await
            .unwrap();
        let overlap_err = ob
            .execute("COMMIT;")
            .await
            .expect_err("same-row overlap must reject");
        assert!(
            matches!(overlap_err, FrankenError::BusySnapshot { .. }),
            "same-row overlap must return BusySnapshot, got: {overlap_err:?}"
        );
        if ob.in_transaction() {
            ob.execute("ROLLBACK;").await.unwrap();
        }
        let overlap_stats = ob.write_merge_stats();
        assert_eq!(overlap_stats.structured_merges, 0);
        assert!(
            overlap_stats.aborts_cell_overlap >= 1,
            "same-row conflict must record aborts_cell_overlap: {overlap_stats:?}"
        );
        oa.close().await.unwrap();
        ob.close().await.unwrap();
        assert_eq!(stock_check_and_read_kv(&overlap_db, "kv")[&3], "winner");

        // ── (2c) Unique-index collision must fail closed with zero duplicates ──
        let uniq_db = dir.path().join("unique_idx.db");
        {
            let setup = open_wal_concurrent(&uniq_db, "SAFE").await;
            setup
                .execute_batch(
                    "CREATE TABLE uniq_t (id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE);
                     INSERT INTO uniq_t (id, code) VALUES (1, 'A'), (2, 'B');",
                )
                .await
                .unwrap();
            setup.close().await.unwrap();
        }
        let ua = open_wal_concurrent(&uniq_db, "SAFE").await;
        let ub = open_wal_concurrent(&uniq_db, "SAFE").await;
        ua.execute("BEGIN CONCURRENT;").await.unwrap();
        ub.execute("BEGIN CONCURRENT;").await.unwrap();
        ua.execute("INSERT INTO uniq_t (id, code) VALUES (10, 'DUP');")
            .await
            .unwrap();
        ua.execute("COMMIT;").await.unwrap();
        let ins_res = ub
            .execute("INSERT INTO uniq_t (id, code) VALUES (11, 'DUP');")
            .await;
        let uniq_outcome = match ins_res {
            Ok(_) => ub.execute("COMMIT;").await,
            Err(err) => Err(err),
        };
        let uniq_err = uniq_outcome.expect_err("concurrent duplicate UNIQUE key must never commit");
        assert!(
            matches!(
                uniq_err,
                FrankenError::BusySnapshot { .. }
                    | FrankenError::UniqueViolation { .. }
                    | FrankenError::PrimaryKeyViolation { .. }
                    | FrankenError::CheckViolation { .. }
            ),
            "unique-index collision must return typed conflict/constraint error, got: {uniq_err:?}"
        );
        if ub.in_transaction() {
            ub.execute("ROLLBACK;").await.unwrap();
        }
        ua.close().await.unwrap();
        ub.close().await.unwrap();
        {
            let stock = rusqlite::Connection::open(&uniq_db).unwrap();
            let integrity: String = stock
                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                .unwrap();
            assert_eq!(integrity, "ok");
            let dup_count: i64 = stock
                .query_row("SELECT COUNT(*) FROM uniq_t WHERE code = 'DUP';", [], |r| {
                    r.get(0)
                })
                .unwrap();
            assert_eq!(dup_count, 1, "unique index must retain exactly one DUP row");
        }

        // ── (2d) Leaf split race must refuse merge cleanly and keep B-tree intact ──
        let split_db = dir.path().join("leaf_split.db");
        {
            let setup = open_wal_concurrent(&split_db, "SAFE").await;
            setup
                .execute_batch(
                    "CREATE TABLE sp (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     INSERT INTO sp (id, v) VALUES (1, 'seed1'), (2, 'seed2'), (3, 'seed3');",
                )
                .await
                .unwrap();
            setup.close().await.unwrap();
        }
        let pa = open_wal_concurrent(&split_db, "SAFE").await;
        let pb = open_wal_concurrent(&split_db, "SAFE").await;
        pa.execute("BEGIN CONCURRENT;").await.unwrap();
        pb.execute("BEGIN CONCURRENT;").await.unwrap();
        // Force a root leaf split on `sp` in connection A (~50 x 150-byte rows > 4096 bytes).
        let pad = "x".repeat(150);
        for id in 10..65 {
            pa.execute(&format!("INSERT INTO sp (id, v) VALUES ({id}, '{pad}');"))
                .await
                .unwrap();
        }
        pa.execute("COMMIT;").await.unwrap();
        // Connection B (at pre-split snapshot) updates row 2 and commits -> must refuse split!
        let split_upd = pb
            .execute("UPDATE sp SET v = 'stale_b' WHERE id = 2;")
            .await;
        let split_res = match split_upd {
            Ok(_) => pb.execute("COMMIT;").await,
            Err(err) => Err(err),
        };
        let split_err = split_res.expect_err("post-split concurrent update must fail closed");
        assert!(
            matches!(split_err, FrankenError::BusySnapshot { .. }),
            "leaf split race must return typed BusySnapshot, got: {split_err:?}"
        );
        if pb.in_transaction() {
            pb.execute("ROLLBACK;").await.unwrap();
        }
        let split_stats = pb.write_merge_stats();
        assert_eq!(split_stats.structured_merges, 0);
        assert!(
            split_stats.aborts_structural_or_split >= 1,
            "leaf split refusal must be counted in aborts_structural_or_split: {split_stats:?}"
        );
        pa.close().await.unwrap();
        pb.close().await.unwrap();
        let sp_rows = stock_check_and_read_kv(&split_db, "sp");
        assert_eq!(sp_rows.len(), 58, "all 3 seed + 55 split rows must survive");
        assert_eq!(sp_rows[&2], "seed2");

        // ── (2e) Exhausted intent budget must fail closed with typed BusySnapshot ──
        let budget_db = dir.path().join("intent_budget.db");
        {
            let setup = open_wal_concurrent(&budget_db, "SAFE").await;
            setup
                .execute_batch(
                    "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     INSERT INTO kv (id, v) VALUES (1, 'i1'), (2, 'i2'), (3, 'i3'), (4, 'i4');",
                )
                .await
                .unwrap();
            setup.close().await.unwrap();
        }
        let ba = open_wal_concurrent(&budget_db, "SAFE").await;
        let bb = open_wal_concurrent(&budget_db, "SAFE").await;
        bb.execute("PRAGMA fsqlite.write_merge_max_intents = 1;")
            .await
            .unwrap();
        assert_eq!(bb.write_merge_max_intents(), 1);
        ba.execute("BEGIN CONCURRENT;").await.unwrap();
        bb.execute("BEGIN CONCURRENT;").await.unwrap();
        ba.execute("UPDATE kv SET v = 'a1' WHERE id = 1;")
            .await
            .unwrap();
        ba.execute("COMMIT;").await.unwrap();
        // Connection B writes 2 disjoint rows -> exceeds max_intents = 1!
        bb.execute("UPDATE kv SET v = 'b2' WHERE id = 2;")
            .await
            .unwrap();
        bb.execute("UPDATE kv SET v = 'b3' WHERE id = 3;")
            .await
            .unwrap();
        let budget_err = bb
            .execute("COMMIT;")
            .await
            .expect_err("exhausted intent budget must fail closed");
        assert!(
            matches!(budget_err, FrankenError::BusySnapshot { .. }),
            "exhausted intent budget must return typed BusySnapshot, got: {budget_err:?}"
        );
        if bb.in_transaction() {
            bb.execute("ROLLBACK;").await.unwrap();
        }
        let budget_stats = bb.write_merge_stats();
        assert_eq!(budget_stats.structured_merges, 0);
        assert!(
            budget_stats.aborts_intent_budget >= 1,
            "budget exhaustion must increment aborts_intent_budget: {budget_stats:?}"
        );
        ba.close().await.unwrap();
        bb.close().await.unwrap();

        // ── (2f) Faulty merge injected into serializability_oracle MUST be caught ──
        // Case F1: Faulty merge overwrote/dropped tx_a's acknowledged write to kv:1 (lost update).
        let faulty_lost_update = make_register_history(
            "faulty_merge_lost_update",
            BTreeMap::from([
                ("kv:1".to_owned(), HistoryValue::Text("init1".to_owned())),
                ("kv:2".to_owned(), HistoryValue::Text("init2".to_owned())),
            ]),
            // Faulty final state: kv:1 reverted to "init1" even though tx_a committed "from_a"!
            BTreeMap::from([
                ("kv:1".to_owned(), HistoryValue::Text("init1".to_owned())),
                ("kv:2".to_owned(), HistoryValue::Text("from_b".to_owned())),
            ]),
            vec![
                HistoryEvent {
                    event_id: 0,
                    logical_time: 1,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 1,
                    logical_time: 2,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 2,
                    logical_time: 3,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Read {
                        key: "kv:1".to_owned(),
                        value: HistoryValue::Text("init1".to_owned()),
                        version: None,
                        source_transaction_id: None,
                    },
                },
                HistoryEvent {
                    event_id: 3,
                    logical_time: 4,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "kv:1".to_owned(),
                        value: HistoryValue::Text("from_a".to_owned()),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 4,
                    logical_time: 5,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Commit,
                },
                HistoryEvent {
                    event_id: 5,
                    logical_time: 6,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Read {
                        key: "kv:1".to_owned(),
                        value: HistoryValue::Text("init1".to_owned()),
                        version: None,
                        source_transaction_id: None,
                    },
                },
                HistoryEvent {
                    event_id: 6,
                    logical_time: 7,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "kv:1".to_owned(),
                        value: HistoryValue::Text("from_b".to_owned()),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 7,
                    logical_time: 8,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Commit,
                },
            ],
            HistoryWorkload::Register,
        );
        let faulty_report_1 =
            check_history(&faulty_lost_update).expect("oracle runs on faulty lost-update history");
        assert_eq!(
            faulty_report_1.verdict,
            OracleVerdict::Rejected,
            "history checker MUST catch faulty merge that drops an acknowledged row: {faulty_report_1:?}"
        );
        assert!(
            !faulty_report_1.anomalies.is_empty(),
            "faulty merge must emit a concrete anomaly witness"
        );

        // Case F2: Faulty merge that bypassed SSI and allowed a write-skew cycle to commit.
        let faulty_write_skew = make_register_history(
            "faulty_merge_write_skew",
            BTreeMap::from([
                ("acct:1".to_owned(), HistoryValue::Integer(100)),
                ("acct:2".to_owned(), HistoryValue::Integer(100)),
            ]),
            BTreeMap::from([
                ("acct:1".to_owned(), HistoryValue::Integer(0)),
                ("acct:2".to_owned(), HistoryValue::Integer(0)),
            ]),
            vec![
                HistoryEvent {
                    event_id: 0,
                    logical_time: 1,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 1,
                    logical_time: 2,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Begin {
                        mode: BeginMode::Concurrent,
                    },
                },
                HistoryEvent {
                    event_id: 2,
                    logical_time: 3,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Read {
                        key: "acct:2".to_owned(),
                        value: HistoryValue::Integer(100),
                        version: None,
                        source_transaction_id: None,
                    },
                },
                HistoryEvent {
                    event_id: 3,
                    logical_time: 4,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Read {
                        key: "acct:1".to_owned(),
                        value: HistoryValue::Integer(100),
                        version: None,
                        source_transaction_id: None,
                    },
                },
                HistoryEvent {
                    event_id: 4,
                    logical_time: 5,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "acct:1".to_owned(),
                        value: HistoryValue::Integer(0),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 5,
                    logical_time: 6,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_a".to_owned(),
                    transaction_id: Some("tx_a".to_owned()),
                    operation: HistoryOperation::Commit,
                },
                HistoryEvent {
                    event_id: 6,
                    logical_time: 7,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Write {
                        key: "acct:2".to_owned(),
                        value: HistoryValue::Integer(0),
                        page_number: Some(2),
                    },
                },
                HistoryEvent {
                    event_id: 7,
                    logical_time: 8,
                    process_id: "p1".to_owned(),
                    connection_id: "conn_b".to_owned(),
                    transaction_id: Some("tx_b".to_owned()),
                    operation: HistoryOperation::Commit,
                },
            ],
            HistoryWorkload::WriteSkew { minimum_sum: 100 },
        );
        let faulty_report_2 =
            check_history(&faulty_write_skew).expect("oracle runs on faulty write-skew history");
        assert_eq!(
            faulty_report_2.verdict,
            OracleVerdict::Rejected,
            "history checker MUST catch faulty merge that permits write skew: {faulty_report_2:?}"
        );
    });
}

#[derive(Debug, Default)]
struct CorpusRunSummary {
    mode: String,
    committed_txns: u64,
    retries: u64,
    lost_updates: u64,
    stats: WriteMergeStats,
}

fn add_stats(dst: &mut WriteMergeStats, src: WriteMergeStats) {
    dst.attempts += src.attempts;
    dst.structured_merges += src.structured_merges;
    dst.aborts_policy_off += src.aborts_policy_off;
    dst.aborts_cell_overlap += src.aborts_cell_overlap;
    dst.aborts_non_leaf_or_index += src.aborts_non_leaf_or_index;
    dst.aborts_structural_or_split += src.aborts_structural_or_split;
    dst.aborts_intent_budget += src.aborts_intent_budget;
    dst.aborts_ssi += src.aborts_ssi;
    dst.aborts_other += src.aborts_other;
}

fn run_same_leaf_corpus(db_path: &Path, mode: &str) -> CorpusRunSummary {
    const THREADS: usize = 4;
    const ROUNDS: usize = 25;

    block_on(async {
        let setup = open_wal_concurrent(db_path, mode).await;
        setup
            .execute_batch(
                "CREATE TABLE corpus_kv (id INTEGER PRIMARY KEY, cnt INTEGER NOT NULL, tag TEXT NOT NULL);
                 INSERT INTO corpus_kv (id, cnt, tag) VALUES
                    (1, 0, 't0'), (2, 0, 't1'), (3, 0, 't2'), (4, 0, 't3'),
                    (5, 0, 't0b'), (6, 0, 't1b'), (7, 0, 't2b'), (8, 0, 't3b');",
            )
            .await
            .expect("seed corpus");
        setup.close().await.unwrap();
    });

    let start_barrier = Arc::new(Barrier::new(THREADS));
    let round_barriers: Arc<Vec<Barrier>> =
        Arc::new((0..ROUNDS).map(|_| Barrier::new(THREADS)).collect());
    let agg = Arc::new(Mutex::new(CorpusRunSummary {
        mode: mode.to_owned(),
        ..CorpusRunSummary::default()
    }));

    let mut handles = Vec::with_capacity(THREADS);
    for tid in 0..THREADS {
        let path = db_path.to_path_buf();
        let mode_owned = mode.to_owned();
        let start_barrier = Arc::clone(&start_barrier);
        let round_barriers = Arc::clone(&round_barriers);
        let agg = Arc::clone(&agg);
        handles.push(thread::spawn(move || {
            block_on(async move {
                let conn = open_wal_concurrent(&path, &mode_owned).await;
                let row_id = (tid as i64) + 1;
                let mut committed = 0u64;
                let mut retries = 0u64;
                start_barrier.wait();

                for round in 0..ROUNDS {
                    // Synchronize all 4 writers onto the same round so their
                    // BEGIN CONCURRENT snapshots overlap on the single leaf page!
                    round_barriers[round].wait();
                    let mut attempts_this_round = 0usize;
                    loop {
                        attempts_this_round += 1;
                        assert!(
                            attempts_this_round <= 100,
                            "thread {tid} round {round} exceeded 100 retries in mode {mode_owned}"
                        );
                        conn.execute("BEGIN CONCURRENT;").await.unwrap();
                        let upd = conn
                            .execute(&format!(
                                "UPDATE corpus_kv SET cnt = cnt + 1, tag = 'r{round}_t{tid}' WHERE id = {row_id};"
                            ))
                            .await;
                        let outcome = match upd {
                            Ok(_) => conn.execute("COMMIT;").await,
                            Err(err) => Err(err),
                        };
                        match outcome {
                            Ok(_) => {
                                committed += 1;
                                break;
                            }
                            Err(FrankenError::Busy | FrankenError::BusySnapshot { .. }) => {
                                if conn.in_transaction() {
                                    conn.execute("ROLLBACK;").await.unwrap();
                                }
                                retries += 1;
                                thread::yield_now();
                            }
                            Err(other) => {
                                panic!("unexpected non-retryable error in corpus ({mode_owned}): {other:?}");
                            }
                        }
                    }
                }

                let stats = conn.write_merge_stats();
                conn.close().await.unwrap();
                let mut guard = agg.lock().unwrap();
                guard.committed_txns += committed;
                guard.retries += retries;
                add_stats(&mut guard.stats, stats);
            });
        }));
    }

    for h in handles {
        h.join().expect("corpus worker joined");
    }

    let mut summary = Arc::try_unwrap(agg).unwrap().into_inner().unwrap();
    // Verify zero lost updates + stock SQLite integrity_check on the durable file.
    let stock = rusqlite::Connection::open(db_path).expect("open stock corpus db");
    let integrity: String = stock
        .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
        .unwrap();
    assert_eq!(integrity, "ok", "stock integrity_check failed in {mode}");

    let mut lost = 0u64;
    for tid in 0..THREADS {
        let row_id = (tid as i64) + 1;
        let cnt: i64 = stock
            .query_row("SELECT cnt FROM corpus_kv WHERE id = ?1;", [row_id], |r| {
                r.get(0)
            })
            .unwrap();
        let expected = i64::try_from(ROUNDS).unwrap();
        if cnt != expected {
            lost += u64::try_from((expected - cnt).abs()).unwrap();
        }
    }
    summary.lost_updates = lost;
    summary
}

#[test]
fn acceptance_3_concurrent_writer_corpus_safe_vs_off() {
    let dir = tempfile::tempdir().expect("tempdir");
    let safe_summary = run_same_leaf_corpus(&dir.path().join("corpus_safe.db"), "SAFE");
    let off_summary = run_same_leaf_corpus(&dir.path().join("corpus_off.db"), "OFF");

    println!(
        "AUDIT548_CORPUS_REPORT={}",
        serde_json::json!({
            "safe": {
                "mode": safe_summary.mode,
                "committed_txns": safe_summary.committed_txns,
                "attempted_merges": safe_summary.stats.attempts,
                "structured_merges": safe_summary.stats.structured_merges,
                "retries": safe_summary.retries,
                "aborts_policy_off": safe_summary.stats.aborts_policy_off,
                "aborts_cell_overlap": safe_summary.stats.aborts_cell_overlap,
                "aborts_non_leaf_or_index": safe_summary.stats.aborts_non_leaf_or_index,
                "aborts_structural_or_split": safe_summary.stats.aborts_structural_or_split,
                "aborts_intent_budget": safe_summary.stats.aborts_intent_budget,
                "aborts_ssi": safe_summary.stats.aborts_ssi,
                "aborts_other": safe_summary.stats.aborts_other,
                "lost_updates": safe_summary.lost_updates,
            },
            "off": {
                "committed_txns": off_summary.committed_txns,
                "attempted_merges": off_summary.stats.attempts,
                "structured_merges": off_summary.stats.structured_merges,
                "retries": off_summary.retries,
                "aborts_policy_off": off_summary.stats.aborts_policy_off,
                "aborts_cell_overlap": off_summary.stats.aborts_cell_overlap,
                "aborts_non_leaf_or_index": off_summary.stats.aborts_non_leaf_or_index,
                "aborts_structural_or_split": off_summary.stats.aborts_structural_or_split,
                "aborts_intent_budget": off_summary.stats.aborts_intent_budget,
                "aborts_ssi": off_summary.stats.aborts_ssi,
                "aborts_other": off_summary.stats.aborts_other,
                "lost_updates": off_summary.lost_updates,
            }
        })
    );

    assert_eq!(safe_summary.committed_txns, 100);
    assert_eq!(off_summary.committed_txns, 100);
    assert_eq!(
        safe_summary.lost_updates, 0,
        "SAFE must have 0 lost updates"
    );
    assert_eq!(off_summary.lost_updates, 0, "OFF must have 0 lost updates");
    assert!(
        safe_summary.stats.structured_merges > 0,
        "SAFE mode must resolve overlapping same-leaf commits via structured merges: {safe_summary:?}"
    );
    assert_eq!(
        off_summary.stats.structured_merges, 0,
        "OFF mode must never perform structured merges: {off_summary:?}"
    );
    assert!(
        off_summary.stats.aborts_policy_off > 0,
        "OFF mode must report policy-off aborts under same-leaf contention: {off_summary:?}"
    );
}

/// Two transactions each delete one of the last two rows of a leaf. Either
/// alone leaves a row on the page; the two merged leave none, and stock SQLite
/// calls an empty leaf below the root corruption. The merge must refuse that.
#[test]
fn a_merge_that_would_empty_a_leaf_is_refused() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        // Two rows fill a 4 KiB leaf. Every neighbouring pair is tried, since
        // only some of them share one.
        let pad = "x".repeat(1_800);
        let mut refused = 0;
        for first in 1..=5_i64 {
            let path = dir.path().join(format!("empty_leaf_{first}.db"));
            let setup = open_wal_concurrent(&path, "SAFE").await;
            setup
                .execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL);")
                .await
                .unwrap();
            for id in 1..=8 {
                setup
                    .execute(&format!("INSERT INTO kv (id, v) VALUES ({id}, '{pad}');"))
                    .await
                    .unwrap();
            }
            setup.close().await.unwrap();

            let a = open_wal_concurrent(&path, "SAFE").await;
            let b = open_wal_concurrent(&path, "SAFE").await;
            a.execute("BEGIN CONCURRENT;").await.unwrap();
            b.execute("BEGIN CONCURRENT;").await.unwrap();
            a.execute(&format!("DELETE FROM kv WHERE id = {first};"))
                .await
                .unwrap();
            a.execute("COMMIT;").await.unwrap();
            let second = match b
                .execute(&format!("DELETE FROM kv WHERE id = {};", first + 1))
                .await
            {
                Ok(_) => b.execute("COMMIT;").await.map(drop),
                Err(err) => Err(err),
            };
            let mut expected: Vec<i64> = (1..=8).filter(|&id| id != first).collect();
            match second {
                Ok(()) => expected.retain(|&id| id != first + 1),
                Err(err) => {
                    assert!(
                        matches!(err, FrankenError::BusySnapshot { .. }),
                        "a refused delete must return BusySnapshot, got: {err:?}"
                    );
                    refused += 1;
                    if b.in_transaction() {
                        b.execute("ROLLBACK;").await.unwrap();
                    }
                }
            }
            eprintln!(
                "empty leaf {first}+{}: rows left {expected:?} {:?}",
                first + 1,
                b.write_merge_stats()
            );
            a.close().await.unwrap();
            b.close().await.unwrap();
            let rows = stock_check_and_read_kv(&path, "kv");
            assert_eq!(rows.into_keys().collect::<Vec<_>>(), expected);
        }
        assert!(refused >= 1, "no pair of rows shared a leaf");
    });
}

/// Overlapping transactions at the end of `t (id INTEGER PRIMARY KEY, v)`:
/// `(what the two do, first, second, both commit)`.
const APPENDS: &[(&str, &[&str], &[&str], bool)] = &[
    (
        "chosen rowids",
        &["INSERT INTO t (v) VALUES ('a')"],
        &["INSERT INTO t (v) VALUES ('b')"],
        true,
    ),
    (
        "given rowids",
        &["INSERT INTO t VALUES (9001, 'a')"],
        &["INSERT INTO t VALUES (9002, 'b')"],
        true,
    ),
    (
        "given rowids, the lower one second",
        &["INSERT INTO t VALUES (9002, 'a')"],
        &["INSERT INTO t VALUES (9001, 'b')"],
        true,
    ),
    (
        "several statements",
        &[
            "INSERT INTO t (v) VALUES ('a')",
            "INSERT INTO t (v) VALUES ('aa')",
            "INSERT INTO t (v) VALUES ('aaa')",
        ],
        &[
            "INSERT INTO t (v) VALUES ('b')",
            "INSERT INTO t (v) VALUES ('bb')",
        ],
        true,
    ),
    (
        "several rows",
        &["INSERT INTO t (v) VALUES ('a'), ('aa'), ('aaa')"],
        &["INSERT INTO t (v) VALUES ('b'), ('bb')"],
        true,
    ),
    (
        "the same rowid",
        &["INSERT INTO t VALUES (9001, 'a')"],
        &["INSERT INTO t VALUES (9001, 'b')"],
        false,
    ),
    (
        "both read the last row first",
        &["SELECT max(id) FROM t", "INSERT INTO t VALUES (9001, 'a')"],
        &["SELECT max(id) FROM t", "INSERT INTO t VALUES (9002, 'b')"],
        false,
    ),
    (
        "both read the last row afterwards",
        &[
            "INSERT INTO t (v) VALUES ('a')",
            "SELECT id FROM t ORDER BY id DESC LIMIT 2",
        ],
        &[
            "INSERT INTO t (v) VALUES ('b')",
            "SELECT id FROM t ORDER BY id DESC LIMIT 2",
        ],
        false,
    ),
];

/// How a statement reaches the engine. A single-row INSERT through `execute`
/// or `prepare` takes the direct insert lanes, through `query` it does not.
#[derive(Clone, Copy, Debug)]
enum Entry {
    Query,
    Execute,
    Prepare,
}

/// Run `statements` in `conn`'s open transaction and commit it, or roll it back
/// at the first refusal.
async fn run_and_commit(conn: &Connection, statements: &[&str]) -> Result<(), FrankenError> {
    run_and_commit_through(conn, Entry::Query, statements).await
}

/// [`run_and_commit`] with the INSERTs through `entry`.
async fn run_and_commit_through(
    conn: &Connection,
    entry: Entry,
    statements: &[&str],
) -> Result<(), FrankenError> {
    for &sql in statements.iter().chain(&["COMMIT;"]) {
        let entry = if sql.starts_with("INSERT") {
            entry
        } else {
            Entry::Query
        };
        let result = match entry {
            Entry::Query => conn.query(sql).await.map(drop),
            Entry::Execute => conn.execute(sql).await.map(drop),
            Entry::Prepare => match conn.prepare(sql).await {
                Ok(statement) => statement.execute().await.map(drop),
                Err(error) => Err(error),
            },
        };
        if let Err(error) = result {
            if conn.in_transaction() {
                conn.execute("ROLLBACK;").await.expect("roll back");
            }
            return Err(error);
        }
    }
    Ok(())
}

/// Two overlapping transactions append to one leaf of a table without an index
/// (bd-appnd). Both commit, the second by merging, unless they append the same
/// rowid or each has read the end of the table the other appends to.
#[test]
fn two_appends_to_one_leaf_both_commit() {
    const ADDED: &str = "SELECT v FROM t WHERE v >= 'a' ORDER BY v";
    block_on(async {
        let mut wrong = Vec::new();
        // One leaf that is the table's root, and one below it.
        for rows in [5, 1200] {
            for (entry, &(what, first, second, both)) in
                [Entry::Query, Entry::Execute, Entry::Prepare]
                    .into_iter()
                    .flat_map(|entry| APPENDS.iter().map(move |append| (entry, append)))
            {
                let case = format!("{what}, {rows} rows, {entry:?}");
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("append.db");
                let a = open_wal_concurrent(&path, "SAFE").await;
                a.execute_batch(&format!(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
                     INSERT INTO t SELECT i, printf('%05d', i) FROM n;"
                ))
                .await
                .expect("seed the table");
                let b = open_wal_concurrent(&path, "SAFE").await;
                a.execute("BEGIN CONCURRENT;").await.unwrap();
                b.execute("BEGIN CONCURRENT;").await.unwrap();
                run_and_commit_through(&a, entry, first)
                    .await
                    .expect("the first");
                let result = run_and_commit_through(&b, entry, second).await;
                let stats = b.write_merge_stats();
                let committed = match &result {
                    Ok(()) if both => {
                        assert!(stats.structured_merges > 0, "{case}: {stats:?}");
                        true
                    }
                    Err(FrankenError::BusySnapshot { .. }) if !both => false,
                    other => {
                        wrong.push(format!("{case}: {other:?}, {stats:?}"));
                        other.is_ok()
                    }
                };

                let mut expected: Vec<String> = first
                    .iter()
                    .chain(if committed { second } else { &[] })
                    .flat_map(|sql| sql.split('\'').skip(1).step_by(2))
                    .map(str::to_owned)
                    .collect();
                expected.sort();
                for conn in [&a, &b] {
                    let added = conn.query(ADDED).await.expect("the added rows");
                    let added: Vec<String> =
                        added.iter().map(|row| row.values()[0].to_text()).collect();
                    assert_eq!(added, expected, "{case}");
                }
                a.close().await.unwrap();
                b.close().await.unwrap();
                let stock = rusqlite::Connection::open(&path).expect("stock open");
                let integrity: String = stock
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                    .expect("stock integrity_check");
                assert_eq!(integrity, "ok", "{case}, {stats:?}");
                let mut statement = stock.prepare(ADDED).expect("stock prepare");
                let added: Vec<String> = statement
                    .query_map([], |r| r.get(0))
                    .expect("stock query")
                    .map(|v| v.expect("a text"))
                    .collect();
                assert_eq!(added, expected, "stock, {case}");
            }
        }
        assert!(
            wrong.is_empty(),
            "the second transaction:\n{}",
            wrong.join("\n")
        );
    });
}

/// The same with a last leaf that is about full: at some of these table sizes
/// one of the appends splits it. A split leaves the old leaf's bytes alone, so
/// the other append would land past the end of its key range. The second
/// transaction may be refused, but no committed row may be lost.
#[test]
fn an_append_beside_a_split_loses_no_row() {
    const LONG: &str = "INSERT INTO t (v) VALUES (printf('%0400d', 7))";
    const SHORT: &str = "INSERT INTO t (v) VALUES ('short')";
    block_on(async {
        let (mut merged, mut refused) = (0, 0);
        for rows in 1160..1200_i64 {
            for (first, second) in [(LONG, SHORT), (SHORT, LONG), (SHORT, SHORT)] {
                let case = format!("{rows} rows, {first}, {second}");
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("append_split.db");
                let a = open_wal_concurrent(&path, "SAFE").await;
                a.execute_batch(&format!(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows})
                     INSERT INTO t SELECT i, printf('%0100d', i) FROM n;"
                ))
                .await
                .expect("seed the table");
                let b = open_wal_concurrent(&path, "SAFE").await;
                a.execute("BEGIN CONCURRENT;").await.unwrap();
                b.execute("BEGIN CONCURRENT;").await.unwrap();
                run_and_commit(&a, &[first]).await.expect("the first");
                let mut total = rows + 1;
                match run_and_commit(&b, &[second]).await {
                    Ok(()) => {
                        total += 1;
                        merged += usize::from(b.write_merge_stats().structured_merges > 0);
                    }
                    Err(FrankenError::BusySnapshot { .. }) => refused += 1,
                    Err(error) => panic!("{case}: refused for another reason: {error:?}"),
                }
                a.close().await.unwrap();
                b.close().await.unwrap();
                let stock = rusqlite::Connection::open(&path).expect("stock open");
                let integrity: String = stock
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                    .expect("stock integrity_check");
                assert_eq!(integrity, "ok", "{case}");
                // Each row by a seek from the root, not by a scan.
                let found: i64 = stock
                    .query_row(
                        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 3000)
                         SELECT count(t.id) FROM n CROSS JOIN t ON t.id = n.i",
                        [],
                        |r| r.get(0),
                    )
                    .expect("stock seeks");
                assert_eq!(found, total, "{case}");
            }
        }
        eprintln!("appends beside a split: by merging {merged}, refused {refused}");
        assert!(merged >= 20, "too few merges to prove anything: {merged}");
        assert!(refused >= 2, "no split came between: {refused}");
    });
}

/// Two overlapping transactions change neighbouring rows of a leaf that is not
/// the table's root: both commit, the second by merging. If they change the
/// same row, the second is refused.
#[test]
fn two_writers_of_one_leaf_below_the_root_both_commit() {
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        for (second_row, merges) in [(2, true), (1, false)] {
            let path = dir.path().join(format!("below_root_{second_row}.db"));
            let a = open_wal_concurrent(&path, "SAFE").await;
            let mut seed_sql =
                "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL); BEGIN;".to_owned();
            let mut expected = BTreeMap::new();
            for id in 1..=100_i64 {
                let v = "s".repeat(200);
                write!(seed_sql, "INSERT INTO kv (id, v) VALUES ({id}, '{v}');").unwrap();
                expected.insert(id, v);
            }
            seed_sql.push_str("COMMIT;");
            a.execute_batch(&seed_sql).await.expect("seed the table");
            let b = open_wal_concurrent(&path, "SAFE").await;

            a.execute("BEGIN CONCURRENT;").await.unwrap();
            b.execute("BEGIN CONCURRENT;").await.unwrap();
            a.execute("UPDATE kv SET v = 'first' WHERE id = 1;")
                .await
                .unwrap();
            a.execute("COMMIT;").await.expect("the first commit");
            expected.insert(1, "first".to_owned());
            let second = match b
                .execute(&format!(
                    "UPDATE kv SET v = 'second' WHERE id = {second_row};"
                ))
                .await
            {
                Ok(_) => b.execute("COMMIT;").await.map(drop),
                Err(err) => Err(err),
            };
            let stats = b.write_merge_stats();
            if merges {
                second.unwrap_or_else(|err| panic!("the second commit: {err:?}, {stats:?}"));
                assert_eq!(stats.structured_merges, 1, "{stats:?}");
                expected.insert(second_row, "second".to_owned());
            } else {
                assert!(
                    matches!(second, Err(FrankenError::BusySnapshot { .. })),
                    "one row written twice: {second:?}, {stats:?}"
                );
                if b.in_transaction() {
                    b.execute("ROLLBACK;").await.unwrap();
                }
            }
            for conn in [&a, &b] {
                assert!(query_kv_rows(conn, "kv").await == expected, "{stats:?}");
            }
            a.close().await.unwrap();
            b.close().await.unwrap();
            assert_eq!(stock_check_and_read_kv(&path, "kv"), expected);
        }
    });
}

/// bd-commit-witness-n2-3t936: a commit does not cost the square of the rows it
/// changed. Before it is judged, each changed row found by its rowid becomes a
/// witness, and each witness was compared with all those before it, under the
/// lock that every other writer of the process needs to commit. The UPDATE just
/// before, which costs the same for every row, is the measure: this commit took
/// many times as long as it.
#[test]
fn a_commit_of_many_rows_costs_less_than_their_update() {
    const ROWS: i64 = 60_000;
    block_on(async {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("many_rows.db");
        let conn = open_wal_concurrent(&path, "SAFE").await;
        conn.execute_batch(&format!(
            "CREATE TABLE kv (id INTEGER PRIMARY KEY, k INTEGER, n INTEGER);
             CREATE INDEX kv_k ON kv (k);
             WITH RECURSIVE seq (id) AS (
                 SELECT 1 UNION ALL SELECT id + 1 FROM seq WHERE id < {ROWS}
             )
             INSERT INTO kv SELECT id, 7, 20 FROM seq;"
        ))
        .await
        .expect("seed the table");

        // The rows are found through the index and keep their size: a scan or a
        // split page would leave the page witnesses as they are.
        let update = "UPDATE kv SET n = n + 1 WHERE k = 7;";
        let program = conn.query(&format!("EXPLAIN {update}")).await.unwrap();
        assert!(
            program
                .iter()
                .any(|row| row.values()[1] == SqliteValue::Text("IdxRowid".into())),
            "the index finds the rows"
        );
        conn.execute("BEGIN CONCURRENT;").await.unwrap();
        let started = Instant::now();
        conn.execute(update).await.expect("update the rows");
        let updated = started.elapsed();
        let started = Instant::now();
        conn.execute("COMMIT;").await.expect("commit the rows");
        let committed = started.elapsed();
        eprintln!("{ROWS} rows: updated in {updated:?}, committed in {committed:?}");
        assert!(
            committed < updated,
            "{ROWS} rows were updated in {updated:?} and committed in {committed:?}"
        );
        conn.close().await.unwrap();

        let stock = rusqlite::Connection::open(&path).expect("stock open");
        let changed: i64 = stock
            .query_row("SELECT count(*) FROM kv WHERE n = 21;", [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(changed, ROWS);
    });
}

/// Overlapping transactions on one leaf of an index of
/// `t (id INTEGER PRIMARY KEY, k, v)`, which has 1200 rows with ten times their
/// `id` as `k`: `(what the two do, first, second, indexes, both commit)`.
const INDEX_LEAF_CASES: &[(&str, &str, &str, &[&str], bool)] = &[
    (
        "insert neighbouring keys",
        "INSERT INTO t VALUES (2001, 6005, 'a')",
        "INSERT INTO t VALUES (2002, 6006, 'b')",
        &[
            "INDEX i ON t (k)",
            "INDEX i ON t (k DESC)",
            "INDEX i ON t (v COLLATE NOCASE DESC, k)",
            "INDEX i ON t (k + 1)",
            "INDEX i ON t (k) WHERE k > 100",
            "UNIQUE INDEX i ON t (k)",
            "UNIQUE INDEX i ON t (k DESC, v)",
        ],
        true,
    ),
    (
        "insert the same key",
        "INSERT INTO t VALUES (2001, 6005, 'a')",
        "INSERT INTO t VALUES (2002, 6005, 'b')",
        &["INDEX i ON t (k)", "UNIQUE INDEX i ON t (k, v)"],
        true,
    ),
    (
        "insert the same UNIQUE key",
        "INSERT INTO t VALUES (2001, 6005, 'a')",
        "INSERT INTO t VALUES (2002, 6005, 'A')",
        &[
            "UNIQUE INDEX i ON t (k)",
            "UNIQUE INDEX i ON t (k DESC)",
            "UNIQUE INDEX i ON t (v COLLATE NOCASE)",
            "UNIQUE INDEX i ON t (k) WHERE v < 'z'",
        ],
        false,
    ),
    (
        "insert NULL twice",
        "INSERT INTO t VALUES (2001, NULL, 'a')",
        "INSERT INTO t VALUES (2002, NULL, 'b')",
        &["INDEX i ON t (k)", "UNIQUE INDEX i ON t (k)"],
        true,
    ),
    (
        "delete neighbouring keys",
        "DELETE FROM t WHERE id = 600",
        "DELETE FROM t WHERE id = 601",
        &["INDEX i ON t (k)", "UNIQUE INDEX i ON t (k)"],
        true,
    ),
    (
        "insert a key, delete its neighbour",
        "INSERT INTO t VALUES (2001, 6005, 'a')",
        "DELETE FROM t WHERE id = 601",
        &["INDEX i ON t (k)", "UNIQUE INDEX i ON t (k)"],
        true,
    ),
];

/// Two overlapping transactions write one index leaf (bd-idxmg). Both commit,
/// the second by merging, unless together they would break a UNIQUE index.
#[test]
fn two_writers_of_one_index_leaf_both_commit() {
    // What a reader of the index sees around the keys above.
    const LOOKUPS: [&str; 4] = [
        "SELECT id FROM t WHERE k BETWEEN 5990 AND 6020 ORDER BY k, id",
        "SELECT id FROM t WHERE k IS NULL ORDER BY id",
        "SELECT id FROM t WHERE v = 'A' COLLATE NOCASE ORDER BY id",
        "SELECT id FROM t WHERE k = 6005 ORDER BY id",
    ];
    block_on(async {
        let mut wrong = Vec::new();
        for &(what, first, second, indexes, both) in INDEX_LEAF_CASES {
            for index in indexes {
                let case = format!("{what}, {index}");
                let dir = tempfile::tempdir().expect("tempdir");
                let path = dir.path().join("index_leaf.db");
                let a = open_wal_concurrent(&path, "SAFE").await;
                a.execute_batch(&format!(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v TEXT);
                     WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 1200)
                     INSERT INTO t SELECT i, i * 10, printf('%05d', i) FROM n;
                     CREATE {index};
                     DELETE FROM t WHERE id % 7 = 0;"
                ))
                .await
                .expect("seed the table");
                let b = open_wal_concurrent(&path, "SAFE").await;
                a.execute("BEGIN CONCURRENT;").await.unwrap();
                b.execute("BEGIN CONCURRENT;").await.unwrap();
                a.execute(first).await.expect("the first write");
                a.execute("COMMIT;").await.expect("the first commit");
                let second_result = match b.execute(second).await {
                    Ok(_) => b.execute("COMMIT;").await.map(drop),
                    Err(err) => Err(err),
                };
                let stats = b.write_merge_stats();
                match &second_result {
                    Ok(()) if both => assert!(stats.structured_merges > 0, "{case}: {stats:?}"),
                    Err(FrankenError::BusySnapshot { .. }) if !both => {
                        if b.in_transaction() {
                            b.execute("ROLLBACK;").await.unwrap();
                        }
                        let again = b.execute(second).await;
                        assert!(
                            matches!(again, Err(FrankenError::UniqueViolation { .. })),
                            "{case}: on a new snapshot: {again:?}"
                        );
                    }
                    other => {
                        wrong.push(format!("{case}: {other:?}, {stats:?}"));
                        if b.in_transaction() {
                            b.execute("ROLLBACK;").await.unwrap();
                        }
                    }
                }

                let mut seen = Vec::new();
                for conn in [&a, &b] {
                    let mut answers = Vec::new();
                    for sql in LOOKUPS {
                        let rows = conn.query(sql).await.expect("lookup");
                        let ids = rows.iter().map(|row| row.values()[0].to_integer());
                        answers.push(ids.collect::<Vec<i64>>());
                    }
                    seen.push(answers);
                }
                a.close().await.unwrap();
                b.close().await.unwrap();
                let stock = rusqlite::Connection::open(&path).expect("stock open");
                let integrity: String = stock
                    .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                    .expect("stock integrity_check");
                assert_eq!(integrity, "ok", "{case}, {stats:?}");
                for (nth, sql) in LOOKUPS.into_iter().enumerate() {
                    let mut statement = stock.prepare(sql).expect("stock prepare");
                    let ids: Vec<i64> = statement
                        .query_map([], |r| r.get(0))
                        .expect("stock lookup")
                        .map(|id| id.expect("an id"))
                        .collect();
                    for answers in &seen {
                        assert_eq!(answers[nth], ids, "{case}: {sql}");
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "the second transaction:\n{}",
            wrong.join("\n")
        );
    });
}

/// SplitMix64: the schedules below replay from their seed alone.
struct Seeded(u64);

impl Seeded {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % bound as u64).expect("below a usize bound")
    }

    fn text(&mut self) -> String {
        let letter = char::from(b'a' + u8::try_from(self.below(26)).expect("a letter"));
        letter.to_string().repeat(10 + self.below(400))
    }
}

/// One transaction's writes: a few rows anywhere, or a burst of inserts or
/// deletes in one place, which splits or empties the leaves there. Rows are
/// named by key alone and no key is written twice, so if both transactions
/// commit, every serial order gives the same table. New rows take keys ending
/// in `digits`, which differ between the two transactions.
fn random_writes(
    rng: &mut Seeded,
    seeded_ids: &mut Vec<i64>,
    digits: std::ops::Range<i64>,
    model: &mut BTreeMap<i64, String>,
) -> Vec<String> {
    let burst = rng.below(3);
    let count = if burst == 0 {
        1 + rng.below(4)
    } else {
        12 + rng.below(20)
    };
    let start = rng.below(seeded_ids.len());
    let mut writes = Vec::new();
    for step in 0..count {
        let at = if burst == 0 {
            rng.below(seeded_ids.len())
        } else {
            (start + step / 4) % seeded_ids.len()
        };
        let kind = if burst == 0 { rng.below(3) } else { burst };
        if kind == 1 {
            let span = usize::try_from(digits.end - digits.start).expect("a small range");
            let digit = digits.start + i64::try_from(rng.below(span)).expect("a digit");
            let id = seeded_ids[at] + digit;
            if model.contains_key(&id) {
                continue;
            }
            let v = rng.text();
            writes.push(format!("INSERT INTO kv (id, v) VALUES ({id}, '{v}');"));
            model.insert(id, v);
        } else {
            let id = seeded_ids.remove(at % seeded_ids.len());
            if kind == 2 {
                writes.push(format!("DELETE FROM kv WHERE id = {id};"));
                model.remove(&id);
            } else {
                let v = rng.text();
                writes.push(format!("UPDATE kv SET v = '{v}' WHERE id = {id};"));
                model.insert(id, v);
            }
        }
    }
    writes
}

/// The indexes of `kv` in the random schedules. In the last, the entries of a
/// burst are neighbours, so that it splits or empties index leaves too.
const RANDOM_INDEXES: [&str; 4] = [
    "",
    "CREATE INDEX kv_v ON kv (v);",
    "CREATE UNIQUE INDEX kv_v ON kv (v DESC, id);",
    "CREATE INDEX kv_v ON kv (v COLLATE NOCASE); \
     CREATE UNIQUE INDEX kv_i ON kv (id / 10, v DESC, id);",
];

/// Random overlapping transactions over a table of several leaves, so that
/// merges meet peers that split, emptied or rebalanced the leaf. Whatever
/// commits must read back, in stock SQLite, as a serial run left it, and pass
/// its integrity check.
#[test]
fn random_overlapping_commits_match_a_serial_run() {
    random_schedules(RANDOM_INDEXES[0]);
}

/// The same with one index.
#[test]
fn random_overlapping_commits_match_a_serial_run_with_an_index() {
    random_schedules(RANDOM_INDEXES[1]);
}

/// The same with a UNIQUE, descending index.
#[test]
fn random_overlapping_commits_match_a_serial_run_with_a_unique_index() {
    random_schedules(RANDOM_INDEXES[2]);
}

/// The same with two indexes, one of them collated.
#[test]
fn random_overlapping_commits_match_a_serial_run_with_two_indexes() {
    random_schedules(RANDOM_INDEXES[3]);
}

fn random_schedules(indexes: &str) {
    block_on(async {
        let (mut both, mut merged, mut refused) = (0, 0, 0);
        let mut refusals = BTreeMap::<String, usize>::new();
        for seed in 0..300_u64 {
            let mut rng = Seeded(seed);
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join("random.db");
            let mut ids: Vec<i64> = (1..=180).map(|n| n * 10).collect();
            let mut model = BTreeMap::new();
            let mut setup_sql = format!(
                "CREATE TABLE kv (id INTEGER PRIMARY KEY, v TEXT NOT NULL); {indexes} BEGIN;"
            );
            for &id in &ids {
                let v = rng.text();
                write!(setup_sql, "INSERT INTO kv (id, v) VALUES ({id}, '{v}');").unwrap();
                model.insert(id, v);
            }
            // Room in every leaf, or each insert would split one.
            setup_sql.push_str("DELETE FROM kv WHERE id % 30 = 0; COMMIT;");
            ids.retain(|id| id % 30 != 0);
            model.retain(|id, _| id % 30 != 0);
            let a = open_wal_concurrent(&path, "SAFE").await;
            a.execute_batch(&setup_sql).await.expect("seed the table");
            let b = open_wal_concurrent(&path, "SAFE").await;

            a.execute("BEGIN CONCURRENT;").await.unwrap();
            b.execute("BEGIN CONCURRENT;").await.unwrap();
            let writes_a = random_writes(&mut rng, &mut ids, 1..5, &mut model);
            for sql in &writes_a {
                a.execute(sql).await.expect("a's write");
            }
            a.execute("COMMIT;").await.expect("the first commit");
            let mut after_b = model.clone();
            let writes_b = random_writes(&mut rng, &mut ids, 5..10, &mut after_b);
            let mut second = Ok(());
            let mut refused_at = "";
            for sql in writes_b.iter().map(String::as_str).chain(["COMMIT;"]) {
                if let Err(err) = b.execute(sql).await {
                    refused_at = &sql[..6];
                    second = Err(err);
                    break;
                }
            }
            let stats = b.write_merge_stats();
            match second {
                Ok(()) => {
                    both += 1;
                    merged += usize::from(stats.structured_merges > 0);
                    model = after_b;
                }
                Err(err) => {
                    assert!(
                        matches!(err, FrankenError::BusySnapshot { .. }),
                        "seed {seed}: refused for another reason: {err:?}"
                    );
                    refused += 1;
                    *refusals
                        .entry(format!("{refused_at}: {err}, {stats:?}"))
                        .or_default() += 1;
                    if b.in_transaction() {
                        b.execute("ROLLBACK;").await.unwrap();
                    }
                }
            }
            let brief = |writes: &[String]| -> Vec<String> {
                let ends = |sql: &String| format!("{}..{}", &sql[..36], &sql[sql.len() - 16..]);
                writes
                    .iter()
                    .map(|sql| {
                        if sql.len() > 60 {
                            ends(sql)
                        } else {
                            sql.clone()
                        }
                    })
                    .collect()
            };
            let case = format!(
                "{indexes:?} seed {seed}: {stats:?}\nfirst {:?}\nsecond {:?}",
                brief(&writes_a),
                brief(&writes_b)
            );
            assert!(query_kv_rows(&a, "kv").await == model, "wrong rows, {case}");
            a.close().await.unwrap();
            b.close().await.unwrap();
            let stock = rusqlite::Connection::open(&path).expect("stock open");
            let integrity: String = stock
                .query_row("PRAGMA integrity_check;", [], |r| r.get(0))
                .expect("stock integrity_check");
            assert_eq!(integrity, "ok", "{case}");
            drop(stock);
            assert!(
                stock_check_and_read_kv(&path, "kv") == model,
                "stock reads other rows, {case}"
            );
        }
        eprintln!(
            "random schedules {indexes:?}: both committed {both}, by merging {merged}, \
             refused {refused}"
        );
        for (reason, times) in &refusals {
            eprintln!("random schedules {indexes:?}: refused {times} times at {reason}");
        }
        assert!(merged >= 10, "too few merges to prove anything: {merged}");
        assert!(refused >= 10, "too few refusals: {refused}");
    });
}
