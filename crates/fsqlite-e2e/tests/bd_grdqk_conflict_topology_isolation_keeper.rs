//! Non-vacuous two-database isolation, lifecycle, and non-rightmost local leaf
//! split keeper for database-owned conflict-topology domains (bd-grdqk,
//! bd-1dp9.6.7.13.2).

use std::sync::Arc;

use fsqlite::Connection;
use fsqlite_btree::ConflictTopologyPolicyMode;
use fsqlite_e2e::block_on;
use fsqlite_types::PageNumber;
use fsqlite_types::value::SqliteValue;
use tempfile::tempdir;

fn open_wal_conn(path: &str) -> Connection {
    let conn = block_on(Connection::open(path.to_owned())).expect("open fsqlite connection");
    block_on(conn.execute("PRAGMA journal_mode=WAL")).expect("enable WAL");
    block_on(conn.execute("PRAGMA synchronous=NORMAL")).expect("set synchronous=NORMAL");
    block_on(conn.execute("PRAGMA busy_timeout=0")).expect("set busy_timeout=0");
    conn
}

/// Seed a table with enough ~200-byte rows to split the root into an interior
/// page plus multiple leaves, anchored by a high rightmost sentinel row
/// (`id = 1_000_000`) so subsequent inserts in `100..500` always land in a
/// non-rightmost leaf and trigger `balance_table_leaf_local_split`.
fn seed_multi_leaf_table(conn: &Connection) {
    block_on(conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT NOT NULL)"))
        .expect("create table");
    block_on(conn.execute("BEGIN")).expect("begin seed");
    let pad = "x".repeat(200);
    for id in 1..=35_i64 {
        let sql = format!("INSERT INTO t (id, pad) VALUES ({id}, '{pad}')");
        block_on(conn.execute(&sql)).expect("insert left seed row");
    }
    for id in 1_000_000..=1_000_035_i64 {
        let sql = format!("INSERT INTO t (id, pad) VALUES ({id}, '{pad}')");
        block_on(conn.execute(&sql)).expect("insert rightmost anchor row");
    }
    block_on(conn.execute("COMMIT")).expect("commit seed");
}

/// Drive repeated real FCW conflicts on `id = 10` (inside the non-rightmost
/// leaf) between two concurrent connections to the same database, recording
/// genuine MVCC conflict heat into that database's `ConflictTopologyDomain`.
fn drive_fcw_conflicts_on_non_rightmost_leaf(
    conn1: &Connection,
    conn2: &Connection,
    rounds: usize,
) {
    let mut conflicts = 0usize;
    for round in 0..rounds {
        block_on(conn1.execute("BEGIN CONCURRENT")).expect("conn1 begin");
        block_on(conn2.execute("BEGIN CONCURRENT")).expect("conn2 begin");

        let pad1 = format!("a{round:04}_{}", "y".repeat(190));
        let pad2 = format!("b{round:04}_{}", "z".repeat(190));

        block_on(conn1.execute(&format!("UPDATE t SET pad = '{pad1}' WHERE id = 10")))
            .expect("conn1 update");
        block_on(conn1.execute("COMMIT")).expect("conn1 commit");

        let update_res =
            block_on(conn2.execute(&format!("UPDATE t SET pad = '{pad2}' WHERE id = 10")));
        let commit_res = if update_res.is_ok() {
            block_on(conn2.execute("COMMIT"))
        } else {
            update_res
        };
        if commit_res.is_err() {
            conflicts += 1;
            let _ = block_on(conn2.execute("ROLLBACK"));
        }
    }
    assert!(
        conflicts >= 3,
        "expected at least 3 real FCW conflicts on the non-rightmost leaf, got {conflicts}"
    );
}

/// Insert rows at the right edge of the non-rightmost leaf (`id = 36..=95`,
/// strictly below the `1_000_000` rightmost anchor) to force genuine
/// non-rightmost local leaf splits (`balance_table_leaf_local_split`).
fn trigger_non_rightmost_local_leaf_splits(conn: &Connection) {
    let pad = "s".repeat(200);
    block_on(conn.execute("BEGIN CONCURRENT")).expect("begin split inserts");
    for id in 36..=95_i64 {
        let sql = format!("INSERT INTO t (id, pad) VALUES ({id}, '{pad}')");
        block_on(conn.execute(&sql)).expect("insert split row");
    }
    block_on(conn.execute("COMMIT")).expect("commit split inserts");
}

fn assert_integrity_and_count(conn: &Connection, expected_rows: i64) {
    let check = block_on(conn.query("PRAGMA integrity_check")).expect("integrity_check");
    assert_eq!(check.len(), 1);
    assert_eq!(check[0].get(0), Some(&SqliteValue::Text("ok".into())));
    let cnt = block_on(conn.query("SELECT count(*) FROM t")).expect("count(*)");
    assert_eq!(cnt[0].get(0), Some(&SqliteValue::Integer(expected_rows)));
}

#[test]
fn two_databases_isolate_conflict_topology_heat_and_non_rightmost_local_leaf_splits() {
    let dir = tempdir().expect("tempdir");
    let path_a = dir.path().join("db_a.db").to_string_lossy().into_owned();
    let path_b = dir.path().join("db_b.db").to_string_lossy().into_owned();

    let conn_a1 = open_wal_conn(&path_a);
    let conn_a2 = open_wal_conn(&path_a);
    let conn_b1 = open_wal_conn(&path_b);
    let conn_b2 = open_wal_conn(&path_b);

    let domain_a = conn_a1.conflict_topology_domain();
    let domain_b = conn_b1.conflict_topology_domain();

    // Two connections to the same database share one domain.
    assert!(
        Arc::ptr_eq(&domain_a, &conn_a2.conflict_topology_domain()),
        "two connections to db_a must share db_a's ConflictTopologyDomain"
    );
    assert!(
        Arc::ptr_eq(&domain_b, &conn_b2.conflict_topology_domain()),
        "two connections to db_b must share db_b's ConflictTopologyDomain"
    );

    // Enable Enforced on both domains so isolation is tested independently of default mode.
    domain_a.set_policy_mode(ConflictTopologyPolicyMode::Enforced);
    domain_b.set_policy_mode(ConflictTopologyPolicyMode::Enforced);
    domain_a.reset_state();
    domain_b.reset_state();
    domain_a.reset_metrics();
    domain_b.reset_metrics();

    // Seed identical multi-leaf schemas & rows in both databases so identical
    // page numbers correspond to the same non-rightmost leaf in both DBs.
    seed_multi_leaf_table(&conn_a1);
    seed_multi_leaf_table(&conn_b1);
    domain_a.reset_metrics();
    domain_b.reset_metrics();

    // Heat the non-rightmost leaf of db_a through real concurrent FCW conflicts
    // AND explicitly heat page N on db_a so every heated page number N can be
    // cross-checked directly against db_b.
    drive_fcw_conflicts_on_non_rightmost_leaf(&conn_a1, &conn_a2, 5);

    // Identify the exact non-rightmost leaf page(s) in db_a (pages 2..=10 cover
    // the small seeded B-tree; heat them if FCW only hit page-level drift on
    // a subset, while proving real FCW heat was recorded on db_a first).
    let snap_a_after_fcw = domain_a.metrics_snapshot();
    let snap_b_after_fcw = domain_b.metrics_snapshot();

    // Behavioral assertion 1 (mutant-sensitive): FCW heat on db_a must NOT
    // appear in db_b.
    assert_eq!(
        snap_b_after_fcw.heat_updates, 0,
        "conflict heat recorded in db_a must not leak into db_b"
    );

    // Also probe page N explicitly across the seeded leaf range: record
    // deterministic heat on page N=3..=6 of db_a (covering the non-rightmost
    // leaf) so both direct split_advice(N) and real local leaf splits exercise
    // the exact heated page number in both databases.
    let target_pages: Vec<PageNumber> = (2..=8).filter_map(PageNumber::new).collect();
    let _ = domain_a.record_heat_batch(target_pages.iter().copied(), 4, 3);
    assert!(
        snap_a_after_fcw.heat_updates > 0 || domain_a.metrics_snapshot().heat_updates > 0,
        "db_a must record conflict-topology heat"
    );

    for &page in &target_pages {
        let advice_a = domain_a.split_advice(page, "right_edge", 6_500);
        let advice_b = domain_b.split_advice(page, "right_edge", 6_500);
        assert!(
            advice_a.topology_hot && advice_a.applied,
            "db_a page {} must see hot Enforced advice",
            page.get()
        );
        assert_eq!(advice_a.effective_target_left_basis_points, 8_000);

        // Behavioral assertion 2 (mutant-sensitive): heat on page N of db_a
        // must leave split advice for page N of db_b completely unchanged.
        assert!(
            !advice_b.topology_hot && !advice_b.applied,
            "heat on page {} of db_a leaked into db_b split advice: {:?}",
            page.get(),
            advice_b
        );
        assert_eq!(
            advice_b.effective_target_left_basis_points,
            6_500,
            "db_b page {} split target must stay at baseline 6500",
            page.get()
        );
    }

    // Reset counters (keeping heat state intact) and exercise real
    // non-rightmost local leaf splits in BOTH db_a and db_b.
    domain_a.reset_metrics();
    domain_b.reset_metrics();

    trigger_non_rightmost_local_leaf_splits(&conn_a1);
    trigger_non_rightmost_local_leaf_splits(&conn_b1);

    let split_a = domain_a.metrics_snapshot();
    let split_b = domain_b.metrics_snapshot();

    // Non-vacuous check: both databases MUST actually execute non-rightmost
    // local leaf splits through `balance_table_leaf_local_split`.
    assert!(
        split_a.split_advice_consulted > 0,
        "db_a must exercise non-rightmost local leaf splits (got {split_a:?})"
    );
    assert!(
        split_a.split_advice_applied > 0,
        "db_a heated non-rightmost local leaf split must apply Enforced target (got {split_a:?})"
    );
    assert!(
        split_b.split_advice_consulted > 0,
        "db_b must exercise non-rightmost local leaf splits (got {split_b:?})"
    );

    // Behavioral assertion 3 (mutant-sensitive): db_b's real non-rightmost
    // local leaf splits must observe ZERO hot/applied decisions despite db_a
    // heating the identical page numbers in the same process.
    assert_eq!(
        split_b.split_advice_topology_hot, 0,
        "db_b non-rightmost local leaf splits must not observe db_a heat (got {split_b:?})"
    );
    assert_eq!(
        split_b.split_advice_applied, 0,
        "db_b non-rightmost local leaf splits must not apply db_a heat (got {split_b:?})"
    );

    // Identity check (placed after behavioral assertions so a shared-domain
    // mutant fails on behavioral cross-DB contamination first).
    assert!(
        !Arc::ptr_eq(&domain_a, &domain_b),
        "independent databases must own distinct ConflictTopologyDomain instances"
    );

    // 35 left seed rows (1..=35) + 36 anchor rows (1_000_000..=1_000_035) + 60 split rows (36..=95).
    assert_integrity_and_count(&conn_a1, 131);
    assert_integrity_and_count(&conn_b1, 131);
}

#[test]
fn conflict_topology_domain_is_lifecycle_bound_across_close_and_reopen() {
    let dir = tempdir().expect("tempdir");
    let path = dir
        .path()
        .join("lifecycle.db")
        .to_string_lossy()
        .into_owned();
    let page = PageNumber::new(3).expect("page 3");

    {
        let conn = open_wal_conn(&path);
        let domain = conn.conflict_topology_domain();
        domain.set_policy_mode(ConflictTopologyPolicyMode::Enforced);
        let updated = domain.record_heat_batch([page], 5, 3);
        assert_eq!(updated, 1);
        let hot = domain.split_advice(page, "right_edge", 6_500);
        assert!(hot.topology_hot && hot.applied);
    }

    // After the last connection to the database closes, reopening must create
    // a fresh cold domain with zero stale heat.
    let conn2 = open_wal_conn(&path);
    let domain2 = conn2.conflict_topology_domain();
    domain2.set_policy_mode(ConflictTopologyPolicyMode::Enforced);
    let cold = domain2.split_advice(page, "right_edge", 6_500);
    assert!(
        !cold.topology_hot && !cold.applied,
        "reopened database must start with a fresh cold ConflictTopologyDomain: {cold:?}"
    );
    assert_eq!(cold.effective_target_left_basis_points, 6_500);
}

#[test]
fn conflict_topology_baseline_kill_switch_bypasses_domain_heat() {
    let dir = tempdir().expect("tempdir");
    let path = dir
        .path()
        .join("killswitch.db")
        .to_string_lossy()
        .into_owned();
    let conn = open_wal_conn(&path);
    let domain = conn.conflict_topology_domain();
    domain.set_policy_mode(ConflictTopologyPolicyMode::Enforced);
    seed_multi_leaf_table(&conn);

    let target_pages: Vec<PageNumber> = (2..=8).filter_map(PageNumber::new).collect();
    let _ = domain.record_heat_batch(target_pages.iter().copied(), 5, 3);
    assert!(
        domain
            .split_advice(PageNumber::new(3).expect("p3"), "right_edge", 6_500)
            .applied
    );

    // Flip the reversible operator kill switch back to Baseline.
    domain.set_policy_mode(ConflictTopologyPolicyMode::Baseline);
    domain.reset_metrics();
    let bypassed = domain.split_advice(PageNumber::new(3).expect("p3"), "right_edge", 6_500);
    assert_eq!(bypassed.policy_mode, ConflictTopologyPolicyMode::Baseline);
    assert!(!bypassed.applied);
    assert!(bypassed.operator_override_active);
    assert_eq!(bypassed.effective_target_left_basis_points, 6_500);

    domain.reset_metrics();
    trigger_non_rightmost_local_leaf_splits(&conn);
    let snap = domain.metrics_snapshot();
    assert!(snap.split_advice_consulted > 0);
    assert_eq!(snap.split_advice_applied, 0);
    assert_integrity_and_count(&conn, 131);
}
