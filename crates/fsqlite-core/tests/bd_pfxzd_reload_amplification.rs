#![recursion_limit = "512"]

//! bd-pfxzd (GH#368) regression guard: the per-write in-txn memdb refresh must
//! take the schema-cookie fast path (bd-ixf69), so N single-row INSERTs inside
//! ONE explicit transaction do NOT each trigger a full `sqlite_master` scan.
//!
//! GH#368 measured 618x whole-database read amplification on published 0.3.5,
//! where the per-write refresh rescanned `sqlite_master` on every statement.
//! bd-ixf69 (db1cf5eb0) enabled the schema-cookie fast path at that site
//! (`allow_dirty_schema_only_fast_path=true`), making the per-statement refresh
//! O(1). This test locks that in by counting `memdb_txn_schema_full_scans`: it
//! must stay a small constant, NEVER proportional to the statement count. bd-dsxu2
//! reverted this same fast path once for a since-fixed FK reason; this keeper (plus
//! the issue110 FK cache tests) is what stops a third round-trip.

use std::sync::{Mutex, MutexGuard};

use fsqlite_core::connection::{
    Connection, hot_path_profile_enabled, hot_path_profile_snapshot, reset_hot_path_profile,
    set_hot_path_profile_enabled,
};

static PROFILE_LOCK: Mutex<()> = Mutex::new(());

struct ProfileGuard {
    _lock: MutexGuard<'static, ()>,
    previous_enabled: bool,
}

impl ProfileGuard {
    fn new() -> Self {
        let lock = PROFILE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let previous_enabled = hot_path_profile_enabled();
        set_hot_path_profile_enabled(true);
        reset_hot_path_profile();
        Self {
            _lock: lock,
            previous_enabled,
        }
    }
}

impl Drop for ProfileGuard {
    fn drop(&mut self) {
        reset_hot_path_profile();
        set_hot_path_profile_enabled(self.previous_enabled);
    }
}

#[test]
fn bd_pfxzd_in_txn_inserts_are_o1_schema_scans() {
    asupersync::test_utils::run_test(|| async {
        let _guard = ProfileGuard::new();
        let conn = Connection::open(":memory:").await.unwrap();

        // A multi-object schema so a per-statement full sqlite_master scan would be
        // a real, countable cost — and so the fast path is meaningful.
        for i in 0..12 {
            conn.execute(&format!(
                "CREATE TABLE t{i}(a INTEGER PRIMARY KEY, b TEXT);"
            ))
            .await
            .unwrap();
        }

        // Measure ONLY the in-txn write phase: reset after the schema is built.
        reset_hot_path_profile();

        const N: u64 = 60;
        conn.execute("BEGIN;").await.unwrap();
        for i in 0..N {
            conn.execute(&format!("INSERT INTO t0(b) VALUES ('row{i}');"))
                .await
                .unwrap();
        }
        conn.execute("COMMIT;").await.unwrap();

        let full_scans = hot_path_profile_snapshot().memdb_txn_schema_full_scans;

        // O(1): the schema-cookie fast path (bd-ixf69) means the per-write refresh
        // never rescans sqlite_master, so only a small constant of full scans can
        // occur (begin/commit boundaries), NEVER ~N. A regression to O(N) reads
        // like a hang from outside (GH#368). N/4 conservatively separates the two
        // populations (constant vs linear) without being flaky on boundary scans.
        assert!(
            full_scans < N / 4,
            "N={N} in-txn INSERTs triggered {full_scans} full sqlite_master scans — \
             the schema-cookie fast path regressed toward O(N) (bd-pfxzd / GH#368; \
             cf. the bd-dsxu2 revert). Expected a small constant."
        );

        // Sanity: the counters are actually wired (profiling on, snapshot works).
        assert!(
            hot_path_profile_enabled(),
            "profiling must be enabled for this measurement"
        );
    });
}

/// bd-w4pr1.38.3: virtual tables must not bring the schema scan back. Every
/// commit advances the visible commit sequence, and with one FTS5 or R-tree
/// table in the database each advance used to read `sqlite_master` again: 100
/// autocommit inserts into an ordinary table made 100 scans. The parsed catalog
/// is current as long as the schema cookie is, so neither the connection's own
/// commits (to ordinary tables, to the virtual tables, or to tables merely
/// named like a shadow table) nor a peer's may scan it.
#[cfg(all(feature = "ext-fts5", feature = "ext-rtree"))]
#[test]
fn commits_beside_virtual_tables_do_not_rescan_the_schema() {
    async fn run(conn: &Connection, sql: &str) {
        conn.query(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
    async fn ids(conn: &Connection, sql: &str) -> Vec<i64> {
        conn.query(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .iter()
            .map(|row| row.values()[0].to_integer())
            .collect()
    }
    fn full_scans() -> u64 {
        hot_path_profile_snapshot().memdb_txn_schema_full_scans
    }
    const MATCH_FOX: &str = "SELECT rowid FROM docs WHERE docs MATCH 'fox' ORDER BY rowid";
    const FAR_BOXES: &str = "SELECT id FROM geo WHERE x0 >= 1000 ORDER BY id";

    asupersync::test_utils::run_test(|| async {
        let _guard = ProfileGuard::new();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("beside_vtabs.db");
        let path = path.to_str().unwrap();
        let conn = Connection::open(path).await.unwrap();
        for sql in [
            "PRAGMA journal_mode = WAL",
            "PRAGMA synchronous = NORMAL",
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
            "CREATE TABLE docs_tags(id INTEGER PRIMARY KEY, v TEXT)",
            "CREATE VIRTUAL TABLE docs USING fts5(body)",
            "CREATE VIRTUAL TABLE geo USING rtree(id, x0, x1)",
            "INSERT INTO docs(rowid, body) VALUES (1, 'the quick fox'), (2, 'a lazy dog')",
            "INSERT INTO geo VALUES (1, 0.0, 1.0), (2, 1000.0, 1001.0)",
            "INSERT INTO t VALUES (1, 'warm')",
        ] {
            run(&conn, sql).await;
        }
        assert_eq!(ids(&conn, MATCH_FOX).await, [1]);
        assert_eq!(ids(&conn, FAR_BOXES).await, [2]);

        // Ordinary tables, by every way a small write is made.
        reset_hot_path_profile();
        #[cfg(debug_assertions)]
        let (inserts_before, commits_before) = (
            conn.sync_autocommit_direct_insert_completed_count(),
            conn.sync_explicit_commit_completed_count(),
        );
        for id in 2..=101 {
            run(&conn, &format!("INSERT INTO t VALUES ({id}, 'row {id}')")).await;
        }
        let prepared = conn
            .prepare("INSERT INTO docs_tags(v) VALUES (?1)")
            .await
            .unwrap();
        for _ in 0..20 {
            prepared.execute_with_params(&["tag".into()]).await.unwrap();
        }
        for id in 0..10 {
            run(&conn, "BEGIN").await;
            for step in 0..3 {
                let id = 200 + id * 3 + step;
                run(&conn, &format!("INSERT INTO t VALUES ({id}, 'row {id}')")).await;
            }
            run(&conn, "COMMIT").await;
        }
        run(&conn, "UPDATE t SET v = 'changed' WHERE id = 5").await;
        run(&conn, "DELETE FROM t WHERE id = 6").await;
        assert_eq!(ids(&conn, "SELECT count(*) FROM t").await, [130]);
        assert_eq!(ids(&conn, MATCH_FOX).await, [1]);
        assert_eq!(ids(&conn, FAR_BOXES).await, [2]);
        assert_eq!(
            full_scans(),
            0,
            "commits to ordinary tables read the schema again"
        );
        #[cfg(debug_assertions)]
        {
            let inserts = conn.sync_autocommit_direct_insert_completed_count() - inserts_before;
            let commits = conn.sync_explicit_commit_completed_count() - commits_before;
            assert!(
                inserts >= 80 && commits >= 8,
                "virtual tables keep plain writes off the synchronous lanes: {inserts} of 100 \
                 autocommit inserts and {commits} of 10 commits took them"
            );
        }

        // The virtual tables themselves, alone and beside an ordinary write.
        for id in 10..20 {
            run(
                &conn,
                &format!("INSERT INTO docs(rowid, body) VALUES ({id}, 'fox number {id}')"),
            )
            .await;
            run(
                &conn,
                &format!(
                    "INSERT INTO geo VALUES ({id}, {}, {})",
                    1000 + id,
                    1001 + id
                ),
            )
            .await;
            run(&conn, &format!("INSERT INTO t VALUES ({}, 'x')", 300 + id)).await;
        }
        let fox = [&[1][..], &(10..20).collect::<Vec<i64>>()].concat();
        let far = [&[2][..], &(10..20).collect::<Vec<i64>>()].concat();
        assert_eq!(ids(&conn, MATCH_FOX).await, fox);
        assert_eq!(ids(&conn, FAR_BOXES).await, far);
        assert_eq!(
            full_scans(),
            0,
            "writes to virtual tables read the schema again"
        );

        // A peer's commits reach the instances without a scan on either side.
        let peer = Connection::open(path).await.unwrap();
        assert_eq!(ids(&peer, MATCH_FOX).await, fox);
        reset_hot_path_profile();
        for sql in [
            "INSERT INTO docs(rowid, body) VALUES (50, 'a fox from the peer')",
            "DELETE FROM docs WHERE rowid = 1",
            "UPDATE geo SET x0 = 5.0, x1 = 6.0 WHERE id = 2",
            "INSERT INTO geo VALUES (50, 2000.0, 2001.0)",
        ] {
            run(&peer, sql).await;
        }
        run(&conn, "INSERT INTO t VALUES (400, 'between')").await;
        let fox = [&fox[1..], &[50]].concat();
        let far = [&far[1..], &[50]].concat();
        assert_eq!(ids(&conn, MATCH_FOX).await, fox);
        assert_eq!(ids(&conn, FAR_BOXES).await, far);
        assert_eq!(
            full_scans(),
            0,
            "a peer's commits had the schema read again"
        );

        // Control: the counter counts, and a changed schema is still read.
        run(&peer, "CREATE TABLE late(x)").await;
        run(&peer, "INSERT INTO late VALUES (7)").await;
        reset_hot_path_profile();
        assert_eq!(ids(&conn, "SELECT x FROM late").await, [7]);
        assert!(full_scans() >= 1, "a peer's new table was found unread");
    });
}
