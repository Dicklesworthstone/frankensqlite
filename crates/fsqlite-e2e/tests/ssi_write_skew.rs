//! E2E Test: CON-3 — SSI Write-Skew Prevention
//!
//! Bead: bd-mblr.4.2.2
//!
//! Validates that FrankenSQLite's Serializable Snapshot Isolation (SSI)
//! correctly detects and aborts transactions that would cause write-skew
//! anomalies.
//!
//! ## Write-Skew Scenario
//!
//! Classic write-skew example with a "sum constraint":
//! - Two accounts (A, B) with balances summing to at least $100
//! - T1 reads both, sees (A=50, B=50), decides to withdraw 50 from A
//! - T2 reads both, sees (A=50, B=50), decides to withdraw 50 from B
//! - Under SI: both commit → sum = 0 → constraint violated
//! - Under SSI: one transaction is aborted to prevent the anomaly
//!
//! ## Test Coverage
//!
//! - `ssi_write_skew_sequential`: Validates correct behavior when transactions
//!   run sequentially (no write-skew possible)
//! - `ssi_no_false_positive_disjoint_writes`: Ensures non-conflicting
//!   concurrent writes succeed
//! - `ssi_mutual_exclusion_scenario`: Tests the on-call schedule constraint
//!
//! Run with:
//! ```sh
//! cargo test -p fsqlite-e2e --test ssi_write_skew -- --nocapture
//! ```

use fsqlite_types::value::SqliteValue;

// ─── Helper: Extract i64 from SqliteValue ───────────────────────────────

fn get_int(row: &fsqlite::Row, index: usize) -> i64 {
    match row.get(index) {
        Some(SqliteValue::Integer(n)) => *n,
        other => panic!("Expected Integer at index {index}, got {other:?}"),
    }
}

// ─── Classic Write-Skew: Sum Constraint (Sequential) ────────────────────
//
// This test validates the basic SSI behavior for a single connection.
// When transactions are sequential, SSI correctly sees committed state.

#[test]
fn ssi_write_skew_sequential() {
    asupersync::test_utils::run_test(|| async {
        // FrankenSQLite with default SSI enabled.
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        // Setup: two accounts with $50 each (sum = $100).
        conn.execute("CREATE TABLE accounts (id INTEGER PRIMARY KEY, balance INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO accounts VALUES (1, 50)") // Account A
            .await
            .expect("insert A");
        conn.execute("INSERT INTO accounts VALUES (2, 50)") // Account B
            .await
            .expect("insert B");

        // Transaction 1: Read both accounts, then withdraw $50 from A.
        conn.execute("BEGIN").await.expect("begin t1");

        let row = conn
            .query_row("SELECT SUM(balance) FROM accounts")
            .await
            .expect("t1 sum");
        let sum_t1 = get_int(&row, 0);
        assert_eq!(sum_t1, 100, "T1 should see sum=100");

        // T1 reads both accounts (establishing read-set).
        let row_a = conn
            .query_row("SELECT balance FROM accounts WHERE id = 1")
            .await
            .expect("t1 read A");
        let _a_t1 = get_int(&row_a, 0);

        let row_b = conn
            .query_row("SELECT balance FROM accounts WHERE id = 2")
            .await
            .expect("t1 read B");
        let _b_t1 = get_int(&row_b, 0);

        // T1 decides to withdraw from A (since B still has money).
        conn.execute("UPDATE accounts SET balance = 0 WHERE id = 1")
            .await
            .expect("t1 update A");

        // Commit T1 — should succeed.
        let t1_commit = conn.execute("COMMIT").await;
        assert!(t1_commit.is_ok(), "T1 commit should succeed");

        // Transaction 2: Same scenario, but runs after T1 committed.
        conn.execute("BEGIN").await.expect("begin t2");

        // T2 reads both accounts — sees T1's committed state now.
        let row2 = conn
            .query_row("SELECT SUM(balance) FROM accounts")
            .await
            .expect("t2 sum");
        let sum_t2 = get_int(&row2, 0);

        // After T1 committed, A=0, B=50, so sum=50.
        // This is correct: T2 sees committed state.
        assert_eq!(sum_t2, 50, "T2 should see T1's committed changes");

        // T2 can see the constraint is still met (sum >= 50), so it could
        // safely withdraw from B. This isn't write-skew because T2 saw T1's commit.
        conn.execute("UPDATE accounts SET balance = 0 WHERE id = 2")
            .await
            .expect("t2 update B");
        let t2_commit = conn.execute("COMMIT").await;
        assert!(
            t2_commit.is_ok(),
            "T2 commit should succeed (saw T1's commit)"
        );

        // Final state: both accounts at 0.
        let final_row = conn
            .query_row("SELECT SUM(balance) FROM accounts")
            .await
            .expect("final sum");
        let final_sum = get_int(&final_row, 0);
        assert_eq!(final_sum, 0, "Final sum after both withdrawals");
    });
}

/// Test that disjoint writes (no read-write conflicts) succeed under SSI.
/// This ensures SSI doesn't produce false positives.
#[test]
fn ssi_no_false_positive_disjoint_writes() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        // Setup: two independent tables.
        conn.execute("CREATE TABLE table_a (id INTEGER PRIMARY KEY, val INTEGER)")
            .await
            .expect("create A");
        conn.execute("CREATE TABLE table_b (id INTEGER PRIMARY KEY, val INTEGER)")
            .await
            .expect("create B");
        conn.execute("INSERT INTO table_a VALUES (1, 100)")
            .await
            .expect("insert A");
        conn.execute("INSERT INTO table_b VALUES (1, 200)")
            .await
            .expect("insert B");

        // Transaction 1: Only reads and writes table_a.
        conn.execute("BEGIN").await.expect("begin t1");
        let row_a = conn
            .query_row("SELECT val FROM table_a WHERE id = 1")
            .await
            .expect("t1 read A");
        let _val_a = get_int(&row_a, 0);

        conn.execute("UPDATE table_a SET val = 150 WHERE id = 1")
            .await
            .expect("t1 update A");
        conn.execute("COMMIT").await.expect("t1 commit");

        // Transaction 2: Only reads and writes table_b.
        conn.execute("BEGIN").await.expect("begin t2");
        let row_b = conn
            .query_row("SELECT val FROM table_b WHERE id = 1")
            .await
            .expect("t2 read B");
        let _val_b = get_int(&row_b, 0);

        conn.execute("UPDATE table_b SET val = 250 WHERE id = 1")
            .await
            .expect("t2 update B");
        conn.execute("COMMIT").await.expect("t2 commit");

        // Verify both updates applied.
        let final_a = conn
            .query_row("SELECT val FROM table_a WHERE id = 1")
            .await
            .expect("verify A");
        let final_b = conn
            .query_row("SELECT val FROM table_b WHERE id = 1")
            .await
            .expect("verify B");

        assert_eq!(get_int(&final_a, 0), 150, "table_a should be updated");
        assert_eq!(get_int(&final_b, 0), 250, "table_b should be updated");
    });
}

/// Test mutual exclusion write-skew (on-call schedule pattern).
/// Sequential transactions correctly see each other's commits.
#[test]
fn ssi_mutual_exclusion_scenario() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        // Setup: two employees, both on-call.
        conn.execute("CREATE TABLE oncall (employee TEXT PRIMARY KEY, is_oncall INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO oncall VALUES ('alice', 1)")
            .await
            .expect("insert alice");
        conn.execute("INSERT INTO oncall VALUES ('bob', 1)")
            .await
            .expect("insert bob");

        // Alice checks: someone else is on-call, so she can go off-call.
        conn.execute("BEGIN").await.expect("begin alice");
        let bob_row = conn
            .query_row("SELECT is_oncall FROM oncall WHERE employee = 'bob'")
            .await
            .expect("alice reads bob");
        let bob_oncall = get_int(&bob_row, 0);
        assert_eq!(bob_oncall, 1, "Bob should be on-call");

        // Alice goes off-call.
        conn.execute("UPDATE oncall SET is_oncall = 0 WHERE employee = 'alice'")
            .await
            .expect("alice goes off-call");

        // Commit Alice's transaction.
        let alice_commit = conn.execute("COMMIT").await;
        assert!(alice_commit.is_ok(), "Alice's commit should succeed");

        // Bob tries the same thing — but now Alice is off-call.
        conn.execute("BEGIN").await.expect("begin bob");
        let alice_row = conn
            .query_row("SELECT is_oncall FROM oncall WHERE employee = 'alice'")
            .await
            .expect("bob reads alice");
        let alice_oncall = get_int(&alice_row, 0);

        // Bob sees Alice's committed state (off-call).
        assert_eq!(alice_oncall, 0, "Bob should see Alice is off-call");

        // Bob should NOT go off-call (constraint violation).
        // In a real app, Bob's app logic would check and abort.
        // Here we verify the data is consistent after Alice's commit.
        let total_row = conn
            .query_row("SELECT SUM(is_oncall) FROM oncall")
            .await
            .expect("total oncall");
        let total_oncall = get_int(&total_row, 0);
        assert_eq!(total_oncall, 1, "After Alice off-call, total should be 1");

        conn.execute("ROLLBACK").await.expect("bob rollback");
    });
}

/// Test SSI with SAVEPOINT and RELEASE.
#[test]
fn ssi_savepoint_behavior() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        conn.execute("CREATE TABLE data (id INTEGER PRIMARY KEY, val INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO data VALUES (1, 100)")
            .await
            .expect("insert");

        // Transaction with savepoint.
        conn.execute("BEGIN").await.expect("begin");
        conn.execute("SAVEPOINT sp1").await.expect("savepoint");

        // Modify within savepoint.
        conn.execute("UPDATE data SET val = 200 WHERE id = 1")
            .await
            .expect("update");

        let row = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("read");
        assert_eq!(get_int(&row, 0), 200, "Should see updated value");

        // Rollback to savepoint.
        conn.execute("ROLLBACK TO sp1")
            .await
            .expect("rollback to sp1");

        let row2 = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("read after rollback");
        assert_eq!(get_int(&row2, 0), 100, "Should see original value");

        // Make another change and commit.
        conn.execute("UPDATE data SET val = 300 WHERE id = 1")
            .await
            .expect("update2");
        conn.execute("RELEASE sp1").await.expect("release sp1");
        conn.execute("COMMIT").await.expect("commit");

        let final_row = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("final read");
        assert_eq!(get_int(&final_row, 0), 300, "Final value should be 300");
    });
}

/// Test SSI with BEGIN CONCURRENT mode.
/// This tests the MVCC concurrent writer path.
#[test]
fn ssi_begin_concurrent_basic() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        conn.execute("CREATE TABLE data (id INTEGER PRIMARY KEY, val INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO data VALUES (1, 100)")
            .await
            .expect("insert");

        // Start a concurrent transaction.
        conn.execute("BEGIN CONCURRENT")
            .await
            .expect("begin concurrent");

        // Read and modify.
        let row = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("read");
        assert_eq!(get_int(&row, 0), 100, "Initial read");

        conn.execute("UPDATE data SET val = 200 WHERE id = 1")
            .await
            .expect("update");

        let row2 = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("read after update");
        assert_eq!(get_int(&row2, 0), 200, "Should see own update");

        // Commit.
        conn.execute("COMMIT").await.expect("commit");

        // Verify committed.
        let final_row = conn
            .query_row("SELECT val FROM data WHERE id = 1")
            .await
            .expect("final read");
        assert_eq!(get_int(&final_row, 0), 200, "Committed value");
    });
}

/// Test SSI with multiple sequential BEGIN CONCURRENT transactions.
#[test]
fn ssi_sequential_concurrent_transactions() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        conn.execute("CREATE TABLE counter (id INTEGER PRIMARY KEY, count INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO counter VALUES (1, 0)")
            .await
            .expect("insert");

        // Run 5 sequential increment transactions.
        for i in 1..=5 {
            conn.execute("BEGIN CONCURRENT")
                .await
                .unwrap_or_else(|_| panic!("begin txn {i}"));

            let row = conn
                .query_row("SELECT count FROM counter WHERE id = 1")
                .await
                .unwrap_or_else(|_| panic!("read txn {i}"));
            let current = get_int(&row, 0);

            conn.execute(&format!(
                "UPDATE counter SET count = {} WHERE id = 1",
                current + 1
            ))
            .await
            .unwrap_or_else(|_| panic!("update txn {i}"));

            conn.execute("COMMIT")
                .await
                .unwrap_or_else(|_| panic!("commit txn {i}"));
        }

        // Verify final count.
        let final_row = conn
            .query_row("SELECT count FROM counter WHERE id = 1")
            .await
            .expect("final read");
        assert_eq!(get_int(&final_row, 0), 5, "Counter should be 5");
    });
}

/// Test SSI detection with rw-antidependency cycle (simulated).
/// This demonstrates the structure that SSI must detect.
#[test]
fn ssi_rw_antidependency_structure() {
    asupersync::test_utils::run_test(|| async {
        let conn = fsqlite::Connection::open(":memory:")
            .await
            .expect("open connection");

        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, owner TEXT, status INTEGER)")
            .await
            .expect("create table");
        conn.execute("INSERT INTO items VALUES (1, 'alice', 1)")
            .await
            .expect("insert alice");
        conn.execute("INSERT INTO items VALUES (2, 'bob', 1)")
            .await
            .expect("insert bob");

        // Simulate a potential rw-antidependency scenario.
        // T1: reads bob's items, writes to alice's.
        conn.execute("BEGIN").await.expect("begin t1");
        let bob_row = conn
            .query_row("SELECT status FROM items WHERE owner = 'bob'")
            .await
            .expect("t1 reads bob");
        let _bob_status = get_int(&bob_row, 0);

        conn.execute("UPDATE items SET status = 0 WHERE owner = 'alice'")
            .await
            .expect("t1 updates alice");
        conn.execute("COMMIT").await.expect("t1 commit");

        // T2: reads alice's (now updated) items, writes to bob's.
        conn.execute("BEGIN").await.expect("begin t2");
        let alice_row = conn
            .query_row("SELECT status FROM items WHERE owner = 'alice'")
            .await
            .expect("t2 reads alice");
        let alice_status = get_int(&alice_row, 0);
        assert_eq!(alice_status, 0, "T2 sees T1's committed update");

        conn.execute("UPDATE items SET status = 0 WHERE owner = 'bob'")
            .await
            .expect("t2 updates bob");
        conn.execute("COMMIT").await.expect("t2 commit");

        // Verify final state.
        let final_alice = conn
            .query_row("SELECT status FROM items WHERE owner = 'alice'")
            .await
            .expect("final alice");
        let final_bob = conn
            .query_row("SELECT status FROM items WHERE owner = 'bob'")
            .await
            .expect("final bob");

        assert_eq!(get_int(&final_alice, 0), 0, "Alice status should be 0");
        assert_eq!(get_int(&final_bob, 0), 0, "Bob status should be 0");
    });
}

// ─── Overlapping Write-Skew Through Every Read Shape ────────────────────
//
// The tests above run one transaction at a time. Here two overlap: each reads
// one table and changes the other so that the peer's read would now answer
// differently. No serial order explains both commits, so one must be refused.
// A table fits in one leaf page, which is where a range that starts with a
// seek and then steps along the leaf has to be seen as reading more than the
// key it sought, or has two rows a leaf below an interior root.

/// `(name, read, change)`; `{t}` is `a` for one transaction and `b` for its
/// peer. Rows are 10, 20, ... 100; `{t}k` has them in the indexed column `k`.
const SKEW_SHAPES: &[(&str, &str, &str)] = &[
    (
        "full scan",
        "SELECT sum(v) FROM {t}",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "range, insert inside",
        "SELECT count(*) FROM {t} WHERE id > 45",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "range, insert at the end",
        "SELECT count(*) FROM {t} WHERE id > 45",
        "INSERT INTO {t} VALUES (105, 1)",
    ),
    (
        "range, update inside",
        "SELECT sum(v) FROM {t} WHERE id > 45",
        "UPDATE {t} SET v = 0 WHERE id = 80",
    ),
    (
        "range, delete inside",
        "SELECT v FROM {t} WHERE id > 45",
        "DELETE FROM {t} WHERE id = 80",
    ),
    (
        "range from a row that exists",
        "SELECT v FROM {t} WHERE id >= 50",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "between",
        "SELECT v FROM {t} WHERE id BETWEEN 45 AND 95",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "range below",
        "SELECT v FROM {t} WHERE id < 45",
        "INSERT INTO {t} VALUES (25, 1)",
    ),
    (
        "descending range",
        "SELECT v FROM {t} WHERE id < 85 ORDER BY id DESC",
        "INSERT INTO {t} VALUES (45, 1)",
    ),
    (
        "first row above",
        "SELECT id FROM {t} WHERE id > 45 ORDER BY id LIMIT 1",
        "INSERT INTO {t} VALUES (47, 1)",
    ),
    (
        "last row",
        "SELECT id FROM {t} ORDER BY id DESC LIMIT 1",
        "INSERT INTO {t} VALUES (105, 1)",
    ),
    (
        "max",
        "SELECT max(id) FROM {t}",
        "INSERT INTO {t} VALUES (105, 1)",
    ),
    (
        "min",
        "SELECT min(id) FROM {t}",
        "INSERT INTO {t} VALUES (5, 1)",
    ),
    (
        "empty range at the end",
        "SELECT count(*) FROM {t} WHERE id > 100",
        "INSERT INTO {t} VALUES (105, 1)",
    ),
    (
        "exists",
        "SELECT EXISTS (SELECT 1 FROM {t} WHERE id > 100)",
        "INSERT INTO {t} VALUES (105, 1)",
    ),
    (
        "missing row",
        "SELECT v FROM {t} WHERE id = 75",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "one row",
        "SELECT v FROM {t} WHERE id = 80",
        "UPDATE {t} SET v = 0 WHERE id = 80",
    ),
    (
        "in list",
        "SELECT v FROM {t} WHERE id IN (75, 85)",
        "INSERT INTO {t} VALUES (75, 1)",
    ),
    (
        "index range",
        "SELECT count(*) FROM {t}k WHERE k > 45",
        "INSERT INTO {t}k VALUES (1000, 75, 1)",
    ),
    (
        "index equality, insert",
        "SELECT v FROM {t}k WHERE k = 80",
        "INSERT INTO {t}k VALUES (1000, 80, 1)",
    ),
    (
        "index equality, update of the row",
        "SELECT v FROM {t}k WHERE k = 80",
        "UPDATE {t}k SET v = 0 WHERE id = 80",
    ),
    (
        "index range, update moves a key in",
        "SELECT v FROM {t}k WHERE k BETWEEN 45 AND 95",
        "UPDATE {t}k SET k = 75 WHERE id = 10",
    ),
];

#[derive(Clone, Copy, Debug)]
enum Order {
    /// Both read, both write, then both commit.
    Interleaved,
    /// The peer reads, writes and commits before the first transaction reads.
    PeerFirst,
}

async fn skew_read(conn: &fsqlite::Connection, sql: &str, prepared: bool) -> Vec<String> {
    let rows = if prepared {
        let statement = conn.prepare(sql).await.expect("prepare the read");
        statement.query().await.expect("prepared read")
    } else {
        conn.query(sql).await.expect("read")
    };
    rows.iter()
        .map(|row| format!("{:?}", row.values()))
        .collect()
}

async fn skew_finish(conn: &fsqlite::Connection, change: &str) -> Result<(), String> {
    let result = match conn.execute(change).await {
        Ok(_) => conn.execute("COMMIT").await.map(drop),
        Err(error) => Err(error),
    };
    result.map_err(|error| {
        assert!(
            matches!(
                error,
                fsqlite_error::FrankenError::BusySnapshot { .. }
                    | fsqlite_error::FrankenError::Busy
            ),
            "{change}: refused for another reason: {error}"
        );
        error.to_string()
    })
}

/// Runs one shape and returns whether both transactions committed. Without
/// `cycle` the peer reads nothing, so both must.
async fn skew_case(
    shape: (&str, &str, &str),
    order: Order,
    prepared: bool,
    cycle: bool,
    many_leaves: bool,
) -> bool {
    let (name, read, change) = shape;
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("skew.db");
    let path = path.to_str().expect("utf-8 path");
    let first = fsqlite::Connection::open(path).await.expect("open first");
    first
        .execute("PRAGMA journal_mode = WAL")
        .await
        .expect("wal");
    for t in ["a", "b"] {
        for sql in [
            format!("CREATE TABLE {t} (id INTEGER PRIMARY KEY, v INTEGER)"),
            format!("CREATE TABLE {t}k (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)"),
            format!("CREATE INDEX {t}ki ON {t}k (k)"),
        ] {
            first.execute(&sql).await.expect("schema");
        }
        for id in (10..=100).step_by(10) {
            // As a number, the text is `id` too.
            let v = if many_leaves {
                format!("'{id}{}'", "x".repeat(1_500))
            } else {
                id.to_string()
            };
            for sql in [
                format!("INSERT INTO {t} VALUES ({id}, {v})"),
                format!("INSERT INTO {t}k VALUES ({id}, {id}, {v})"),
            ] {
                first.execute(&sql).await.expect("seed");
            }
        }
    }
    let peer = fsqlite::Connection::open(path).await.expect("open peer");
    let on = |sql: &str, table: &str| sql.replace("{t}", table);
    let (read_a, read_b) = (on(read, "a"), on(read, "b"));
    let (change_a, change_b) = (on(change, "a"), on(change, "b"));

    for conn in [&first, &peer] {
        conn.execute("BEGIN CONCURRENT").await.expect("begin");
    }
    let peer_saw = if cycle {
        Some(skew_read(&peer, &read_b, prepared).await)
    } else {
        None
    };
    let (first_saw, first_result, peer_result) = match order {
        Order::Interleaved => {
            let saw = skew_read(&first, &read_a, prepared).await;
            // Both changes are staged before either commit.
            first.execute(&change_b).await.expect("first's change");
            let peer_result = skew_finish(&peer, &change_a).await;
            let first_result = first.execute("COMMIT").await.map(drop);
            (saw, first_result.map_err(|e| e.to_string()), peer_result)
        }
        Order::PeerFirst => {
            let peer_result = skew_finish(&peer, &change_a).await;
            let saw = skew_read(&first, &read_a, prepared).await;
            (saw, skew_finish(&first, &change_b).await, peer_result)
        }
    };
    let both = first_result.is_ok() && peer_result.is_ok();
    if both {
        // The shape is a real one: each change alters what the other read.
        assert_ne!(
            skew_read(&first, &read_a, prepared).await,
            first_saw,
            "{name}: the peer's change must alter the first read"
        );
        if let Some(peer_saw) = peer_saw {
            assert_ne!(
                skew_read(&first, &read_b, prepared).await,
                peer_saw,
                "{name}: the first change must alter the peer's read"
            );
        }
    }
    for (conn, result) in [(&first, &first_result), (&peer, &peer_result)] {
        if result.is_err() {
            // A refused COMMIT may already have ended the transaction.
            let _ = conn.execute("ROLLBACK").await;
        }
    }
    eprintln!(
        "skew {name:?} {order:?} prepared={prepared} many_leaves={many_leaves} cycle={cycle}: \
         first={first_result:?} peer={peer_result:?}"
    );
    first.close().await.expect("close first");
    peer.close().await.expect("close peer");
    both
}

#[test]
fn overlapping_write_skew_is_refused_for_every_read_shape() {
    asupersync::test_utils::run_test(|| async {
        let mut committed_skews = Vec::new();
        let mut refused_controls = Vec::new();
        for &shape in SKEW_SHAPES {
            for order in [Order::Interleaved, Order::PeerFirst] {
                for (prepared, many_leaves) in
                    [(false, false), (true, false), (false, true), (true, true)]
                {
                    let case = format!(
                        "{} {order:?} prepared={prepared} many_leaves={many_leaves}",
                        shape.0
                    );
                    if skew_case(shape, order, prepared, true, many_leaves).await {
                        committed_skews.push(case.clone());
                    }
                    if !skew_case(shape, order, prepared, false, many_leaves).await {
                        refused_controls.push(case);
                    }
                }
            }
        }
        assert!(
            committed_skews.is_empty(),
            "both transactions of a write skew committed:\n{}",
            committed_skews.join("\n")
        );
        assert!(
            refused_controls.is_empty(),
            "refused without a cycle, so the refusals above prove nothing:\n{}",
            refused_controls.join("\n")
        );
    });
}

/// Whether both transactions of one schedule committed. `scanner` changes
/// `seen` by `own_write`, reads a row of `t` by `point` and then more rows of
/// the same leaf by `scan`; `updater` changes another row of `t` and, with
/// `cycle`, has read `seen` before. Between the point read and the scan a third
/// connection commits `looks` times: its conflict check looks at what the other
/// two have read so far.
async fn scan_after_a_look(
    (own_write, point, scan): (&str, &str, &str),
    looks: usize,
    scanner_first: bool,
    cycle: bool,
) -> bool {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("look.db");
    let path = path.to_str().expect("utf-8 path");
    let third = fsqlite::Connection::open(path).await.expect("open third");
    for sql in [
        "PRAGMA journal_mode = WAL",
        "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, v INTEGER)",
        "CREATE INDEX tk ON t (k)",
        "CREATE TABLE seen (id INTEGER PRIMARY KEY, n INTEGER, pad BLOB)",
        "CREATE TABLE other (n INTEGER)",
        "INSERT INTO t VALUES (1, 1, 10), (5, 5, 10), (7, 7, 10), (9, 9, 10)",
        "INSERT INTO seen VALUES (1, 0, NULL)",
    ] {
        third.execute(sql).await.expect("seed");
    }
    let scanner = fsqlite::Connection::open(path).await.expect("open scanner");
    let updater = fsqlite::Connection::open(path).await.expect("open updater");
    for conn in [&scanner, &updater] {
        conn.execute("BEGIN CONCURRENT").await.expect("begin");
    }
    if cycle {
        skew_read(&updater, "SELECT n FROM seen WHERE id = 1", false).await;
    }
    scanner
        .execute(own_write)
        .await
        .expect("change what the updater read");
    skew_read(&scanner, point, false).await;
    for look in 0..looks {
        third
            .execute(&format!("INSERT INTO other VALUES ({look})"))
            .await
            .expect("the third connection's commit");
    }
    let saw = skew_read(&scanner, scan, false).await;
    updater
        .execute("UPDATE t SET v = v + 100 WHERE id = 7")
        .await
        .expect("change what the scanner read");
    let mut committers = [&scanner, &updater];
    if !scanner_first {
        committers.reverse();
    }
    let mut committed = 0;
    for conn in committers {
        match conn.execute("COMMIT").await {
            Ok(_) => committed += 1,
            Err(error) => {
                assert!(error.is_transient(), "refused for another reason: {error}");
                let _ = conn.execute("ROLLBACK").await;
            }
        }
    }
    if committed == 2 {
        assert_ne!(
            skew_read(&third, scan, false).await,
            saw,
            "the update must alter what the scan read"
        );
    }
    scanner.close().await.expect("close scanner");
    updater.close().await.expect("close updater");
    third.close().await.expect("close third");
    committed == 2
}

/// A scan counts in full, whatever its transaction read of the same leaf
/// before and whoever's commit looked at those reads in between: that look is
/// kept until the transaction reads something else.
#[test]
fn a_scan_after_a_peers_look_at_the_point_reads_still_conflicts() {
    const OWN_WRITES: &[&str] = &[
        // COMMIT narrows this to the changed row, which by itself drops a
        // summary made before the scan.
        "UPDATE seen SET n = n + 1 WHERE id = 1",
        // This takes overflow pages, so COMMIT narrows nothing and judges the
        // transaction by the summary it finds.
        "UPDATE seen SET n = n + 1, pad = zeroblob(9000) WHERE id = 1",
    ];
    const POINT_READS: &[&str] = &[
        "SELECT v FROM t WHERE id = 5",
        "SELECT v FROM t WHERE id IN (1, 5)",
        "SELECT v FROM t WHERE id = 6",
    ];
    const SCANS: &[&str] = &[
        "SELECT sum(v) FROM t",
        "SELECT id, v FROM t",
        "SELECT v FROM t WHERE id > 1",
        "SELECT v FROM t WHERE id BETWEEN 2 AND 8 ORDER BY id DESC",
    ];
    asupersync::test_utils::run_test(|| async {
        let (mut committed_skews, mut refused_controls) = (Vec::new(), Vec::new());
        let schedules = OWN_WRITES.iter().flat_map(|&own_write| {
            POINT_READS
                .iter()
                .flat_map(move |&point| SCANS.iter().map(move |&scan| (own_write, point, scan)))
        });
        for sql in schedules {
            for looks in 0..3 {
                for scanner_first in [true, false] {
                    let case = format!("{sql:?} looks={looks} scanner_first={scanner_first}");
                    if scan_after_a_look(sql, looks, scanner_first, true).await {
                        committed_skews.push(case.clone());
                    }
                    if !scan_after_a_look(sql, looks, scanner_first, false).await {
                        refused_controls.push(case);
                    }
                }
            }
        }
        assert!(
            committed_skews.is_empty(),
            "both transactions of a write skew committed:\n{}",
            committed_skews.join("\n")
        );
        assert!(
            refused_controls.is_empty(),
            "refused without a cycle, so the refusals above prove nothing:\n{}",
            refused_controls.join("\n")
        );
    });
}

/// Reads of `t` that the peer's insert changes; `{k}` is the key the peer
/// inserts, above all others. Each uses the table, its index, or either.
const READS_BEFORE_AN_INSERT: &[&str] = &[
    "SELECT count(*) FROM t",
    "SELECT count(k) FROM t",
    "SELECT count(*) FROM t WHERE k > 45",
    "SELECT count(*) FROM t NOT INDEXED",
    "SELECT sum(k) FROM t INDEXED BY i WHERE k > 0",
    "SELECT max(k) FROM t",
    "SELECT max(id) FROM t",
    "SELECT k FROM t ORDER BY k DESC LIMIT 1",
    "SELECT id FROM t WHERE k = {k}",
    "SELECT EXISTS (SELECT 1 FROM t WHERE k = {k})",
    "SELECT count(*) FROM t WHERE k IN (15, {k})",
];

/// Two transactions read a table and then insert into it, side by side on one
/// table leaf and one index leaf. The insert finds its place on those leaves
/// without that being a read of them, but what the SELECT read there still is,
/// so the second is refused. Without its SELECT it commits.
#[test]
fn a_read_of_the_leaf_a_transaction_then_inserts_into_still_counts() {
    asupersync::test_utils::run_test(|| async {
        let mut wrong = Vec::new();
        for index in ["INDEX i ON t (k)", "UNIQUE INDEX i ON t (k)"] {
            for rows in [10_i64, 2_000] {
                for read in READS_BEFORE_AN_INSERT {
                    for (prepared, second_reads) in [(false, true), (true, true), (false, false)] {
                        let dir = tempfile::tempdir().expect("temp dir");
                        let path = dir.path().join("same_leaf.db");
                        let path = path.to_str().expect("utf-8 path");
                        let first = fsqlite::Connection::open(path).await.expect("open first");
                        for sql in [
                            "PRAGMA journal_mode = WAL".to_owned(),
                            "CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER)".to_owned(),
                            format!("CREATE {index}"),
                            format!(
                                "WITH RECURSIVE n(i) AS \
                                 (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) \
                                 INSERT INTO t SELECT i, i * 10 FROM n"
                            ),
                        ] {
                            first.execute(&sql).await.expect("seed");
                        }
                        let second = fsqlite::Connection::open(path).await.expect("open second");
                        let keys = [rows * 10 + 5, rows * 10 + 6];
                        let read_for = |peer: usize| read.replace("{k}", &keys[peer].to_string());
                        for conn in [&first, &second] {
                            conn.execute("BEGIN CONCURRENT").await.expect("begin");
                        }
                        let first_saw = skew_read(&first, &read_for(1), prepared).await;
                        if second_reads {
                            skew_read(&second, &read_for(0), prepared).await;
                        }
                        let insert = |nth: usize| {
                            let id = rows + 1 + i64::try_from(nth).expect("0 or 1");
                            format!("INSERT INTO t VALUES ({id}, {})", keys[nth])
                        };
                        skew_finish(&first, &insert(0))
                            .await
                            .expect("the first transaction commits");
                        let result = skew_finish(&second, &insert(1)).await;
                        if result.is_err() {
                            // A refused COMMIT may already have ended it.
                            let _ = second.execute("ROLLBACK").await;
                        } else {
                            assert_ne!(
                                skew_read(&first, &read_for(1), prepared).await,
                                first_saw,
                                "{read}: the second insert must alter it"
                            );
                        }
                        if result.is_ok() == second_reads {
                            wrong.push(format!(
                                "{read}, {index}, rows={rows} prepared={prepared} \
                                 second_reads={second_reads}: {result:?}"
                            ));
                        }
                        first.close().await.expect("close first");
                        second.close().await.expect("close second");
                    }
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "the second transaction should commit only if it read nothing:\n{}",
            wrong.join("\n")
        );
    });
}

/// An insert that succeeds tells its transaction that no other row has the
/// UNIQUE key, and a rollback to a savepoint does not take that back. The peer
/// adds such a row and reads what the first transaction then changes, so one of
/// the two must be refused.
#[test]
fn an_insert_undone_by_a_savepoint_still_counts_as_a_read() {
    asupersync::test_utils::run_test(|| async {
        for (undone, peer_reads) in [(true, true), (true, false), (false, false)] {
            let dir = tempfile::tempdir().expect("temp dir");
            let path = dir.path().join("undone.db");
            let path = path.to_str().expect("utf-8 path");
            let first = fsqlite::Connection::open(path).await.expect("open first");
            for sql in [
                "PRAGMA journal_mode = WAL",
                "CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER UNIQUE)",
                "CREATE TABLE b (id INTEGER PRIMARY KEY, v INTEGER)",
                "INSERT INTO a VALUES (1, 10), (2, 20), (3, 30)",
                "INSERT INTO b VALUES (1, 0)",
            ] {
                first.execute(sql).await.expect("seed");
            }
            let peer = fsqlite::Connection::open(path).await.expect("open peer");
            for conn in [&first, &peer] {
                conn.execute("BEGIN CONCURRENT").await.expect("begin");
            }
            if peer_reads {
                peer.query("SELECT v FROM b WHERE id = 1")
                    .await
                    .expect("the peer's read");
            }
            peer.execute("INSERT INTO a VALUES (4, 25)")
                .await
                .expect("the peer's insert");
            peer.execute("COMMIT").await.expect("the peer's commit");

            // The same key under another rowid, or a key nobody else has.
            let key = if undone { 25 } else { 26 };
            let mut statements = vec![format!("INSERT INTO a VALUES (5, {key})")];
            if undone {
                statements.insert(0, "SAVEPOINT s".to_owned());
                statements.push("ROLLBACK TO s".to_owned());
            }
            statements.push("UPDATE b SET v = 1 WHERE id = 1".to_owned());
            statements.push("COMMIT".to_owned());
            let mut result = Ok(());
            for sql in &statements {
                if let Err(error) = first.execute(sql).await {
                    result = Err(format!("{sql}: {error}"));
                    let _ = first.execute("ROLLBACK").await;
                    break;
                }
            }
            assert_eq!(
                result.is_ok(),
                !peer_reads,
                "undone={undone} peer_reads={peer_reads}: {result:?}"
            );
            first.close().await.expect("close first");
            peer.close().await.expect("close peer");
        }
    });
}

// ─── No Cycle, No Refusal: Different Rows of One Table ──────────────────

/// `(name, the first transaction, its peer)` over rows 10, 20, ... 4000 of a
/// table of many leaves. The two never touch one leaf and read nothing the
/// other changes, so both must commit.
const DISTANT_WRITES: &[(&str, &[&str], &[&str])] = &[
    (
        "update, update",
        &["UPDATE t SET v = 'a' WHERE id = 20"],
        &["UPDATE t SET v = 'b' WHERE id = 3900"],
    ),
    (
        "insert, insert",
        &["INSERT INTO t VALUES (25, 'a')"],
        &["INSERT INTO t VALUES (3905, 'b')"],
    ),
    (
        "delete, delete",
        &["DELETE FROM t WHERE id = 20"],
        &["DELETE FROM t WHERE id = 3900"],
    ),
    (
        "insert, append",
        &["INSERT INTO t VALUES (25, 'a')"],
        &["INSERT INTO t VALUES (4010, 'b')"],
    ),
    (
        "read and update, read and update",
        &[
            "SELECT v FROM t WHERE id = 30",
            "UPDATE t SET v = 'a' WHERE id = 20",
        ],
        &[
            "SELECT v FROM t WHERE id = 3910",
            "UPDATE t SET v = 'b' WHERE id = 3900",
        ],
    ),
    (
        "range read and update, range read and update",
        &[
            "SELECT v FROM t WHERE id BETWEEN 15 AND 35",
            "UPDATE t SET v = 'a' WHERE id = 20",
        ],
        &[
            "SELECT v FROM t WHERE id BETWEEN 3895 AND 3905",
            "UPDATE t SET v = 'b' WHERE id = 3900",
        ],
    ),
    (
        "inserts that split a leaf, update",
        &[
            "INSERT INTO t SELECT id + 1, v FROM t WHERE id BETWEEN 10 AND 300",
            "INSERT INTO t SELECT id + 2, v FROM t WHERE id % 10 = 0 AND id BETWEEN 10 AND 300",
        ],
        &["UPDATE t SET v = 'b' WHERE id = 3900"],
    ),
];

#[test]
fn writers_of_distant_rows_of_one_table_all_commit() {
    asupersync::test_utils::run_test(|| async {
        let mut refused = Vec::new();
        for &(name, first_sql, peer_sql) in DISTANT_WRITES {
            for first_commits_first in [true, false] {
                let dir = tempfile::tempdir().expect("temp dir");
                let path = dir.path().join("distant.db");
                let path = path.to_str().expect("utf-8 path");
                let first = fsqlite::Connection::open(path).await.expect("open first");
                for sql in [
                    "PRAGMA journal_mode = WAL",
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)",
                    "WITH RECURSIVE n(i) AS (SELECT 10 UNION ALL SELECT i + 10 FROM n WHERE i < 4000) \
                     INSERT INTO t SELECT i, printf('%0200d', i) FROM n",
                ] {
                    first.execute(sql).await.expect("seed");
                }
                let peer = fsqlite::Connection::open(path).await.expect("open peer");
                for conn in [&first, &peer] {
                    conn.execute("BEGIN CONCURRENT").await.expect("begin");
                }
                for (conn, statements) in [(&first, first_sql), (&peer, peer_sql)] {
                    for sql in statements {
                        conn.query(sql).await.expect("statement");
                    }
                }
                let mut committers = [("first", &first), ("peer", &peer)];
                if !first_commits_first {
                    committers.reverse();
                }
                for (who, conn) in committers {
                    if let Err(error) = conn.execute("COMMIT").await {
                        refused.push(format!(
                            "{name}, first_commits_first={first_commits_first}: {who}: {error}"
                        ));
                        let _ = conn.execute("ROLLBACK").await;
                    }
                }
                first.close().await.expect("close first");
                peer.close().await.expect("close peer");
            }
        }
        assert!(
            refused.is_empty(),
            "transactions that touch different leaves were refused:\n{}",
            refused.join("\n")
        );
    });
}
