//! bd-3v5ci, revised by bd-a85uz: `Connection` is `Send` and not `Sync`.
//!
//! The connection keeps `Cell` and `RefCell` state, so two threads must never
//! use it at once: it is not `Sync`, and `&Connection` cannot cross threads.
//! Since bd-a85uz its shared parts are `Arc`s and owner cells
//! (`fsqlite_types::sync_primitives::{OwnerCell, SharedOwnerCell}`), so the
//! connection itself can move to another thread between operations, as
//! rusqlite's can. The two checks below hold both properties at compile time.
#![recursion_limit = "512"]

const _BEAD_ID: &str = "bd-3v5ci";

#[test]
fn connection_is_send() {
    fn require_send<T: Send>() {}
    require_send::<fsqlite::Connection>();
}

/// If `Connection` were `Sync`, both impls of `AmbiguousIfSync` would apply
/// and the `_` below could not be inferred, so this would not compile.
#[test]
fn connection_is_not_sync() {
    trait AmbiguousIfSync<A> {
        fn some_item() {}
    }
    impl<T: ?Sized> AmbiguousIfSync<()> for T {}
    struct IsSync;
    impl<T: ?Sized + Sync> AmbiguousIfSync<IsSync> for T {}

    <fsqlite::Connection as AmbiguousIfSync<_>>::some_item();
}

/// A connection opened and written on one thread, inside a transaction, keeps
/// working on a second thread with its own runtime: the transaction, the
/// statement cache and the change counters move with it.
#[test]
fn connection_moves_to_another_thread_between_operations() {
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_string_lossy().into_owned();

    let conn = std::thread::spawn(move || {
        let mut conn = None;
        asupersync::test_utils::run_test(|| async {
            let opened = fsqlite::Connection::open(path).await.unwrap();
            opened
                .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
                .await
                .unwrap();
            opened.execute("BEGIN").await.unwrap();
            opened
                .execute("INSERT INTO t(v) VALUES ('a'), ('b')")
                .await
                .unwrap();
            conn = Some(opened);
        });
        conn.unwrap()
    })
    .join()
    .unwrap();

    let (rows, rowid) = std::thread::spawn(move || {
        let mut out = None;
        asupersync::test_utils::run_test(|| async {
            assert_eq!(conn.last_insert_rowid(), 2);
            conn.execute("INSERT INTO t(v) VALUES ('c')").await.unwrap();
            conn.execute("COMMIT").await.unwrap();
            let row = conn
                .prepare("SELECT count(*) FROM t")
                .await
                .unwrap()
                .query_row()
                .await
                .unwrap();
            out = Some((row.get(0).cloned(), conn.last_insert_rowid()));
            drop(conn);
        });
        out.unwrap()
    })
    .join()
    .unwrap();

    assert_eq!(rows, Some(fsqlite::SqliteValue::Integer(3)));
    assert_eq!(rowid, 3);
}

#[test]
fn per_thread_connection_pattern_is_correct() {
    // The established multi-threaded pattern in this project opens one
    // Connection per thread inside the thread::spawn closure:
    //
    //   thread::spawn(move || {
    //       let conn = fsqlite::Connection::open(path.to_owned()).unwrap();
    //       // ... use conn exclusively in this thread ...
    //   });
    //
    // This is safe because:
    //   1. Connection is created inside the spawned thread (no Send needed)
    //   2. Connection is never shared via &Connection across threads (no Sync needed)
    //   3. Connection is dropped when the thread exits
    //
    // Confirm the pattern works by opening a connection in a spawned thread.
    let tmp = tempfile::NamedTempFile::new().unwrap();
    let path = tmp.path().to_string_lossy().into_owned();

    let handle = std::thread::spawn(move || {
        let mut val = None;
        asupersync::test_utils::run_test(|| async {
            let conn = fsqlite::Connection::open(path).await.unwrap();
            conn.execute("CREATE TABLE t (x INTEGER)").await.unwrap();
            conn.execute("INSERT INTO t VALUES (42)").await.unwrap();
            let row = conn
                .prepare("SELECT x FROM t")
                .await
                .unwrap()
                .query_row()
                .await
                .unwrap();
            val = row.get(0).cloned();
            drop(conn);
        });
        val
    });

    let result = handle.join().unwrap();
    assert_eq!(
        result,
        Some(fsqlite::SqliteValue::Integer(42)),
        "per-thread Connection pattern must work correctly"
    );
}

#[test]
fn multiple_threads_own_separate_connections() {
    asupersync::test_utils::run_test(|| async {
        let tmp = tempfile::NamedTempFile::new().unwrap();
        let path: String = tmp.path().to_string_lossy().into_owned();

        // Create schema from main thread
        {
            let conn = fsqlite::Connection::open(path.clone()).await.unwrap();
            drop(conn.execute("PRAGMA fsqlite.concurrent_mode=ON;").await);
            conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, val TEXT)")
                .await
                .unwrap();
        }

        let path = std::sync::Arc::new(path);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
        let mut handles = Vec::new();

        for tid in 0..4u32 {
            let path = std::sync::Arc::clone(&path);
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                asupersync::test_utils::run_test(|| async {
                    let conn = fsqlite::Connection::open(path.as_str().to_owned())
                        .await
                        .unwrap();
                    drop(conn.execute("PRAGMA fsqlite.concurrent_mode=ON;").await);
                    drop(conn.execute("PRAGMA busy_timeout=5000;").await);
                    barrier.wait();

                    let id_base = i64::from(tid) * 100;
                    for i in 0..10i64 {
                        drop(
                            conn.execute(&format!(
                                "INSERT INTO t VALUES ({}, 'thread_{tid}')",
                                id_base + i
                            ))
                            .await,
                        );
                    }
                });
                tid
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        // Verify some rows were inserted (exact count depends on contention)
        let conn = fsqlite::Connection::open(path.as_str().to_owned())
            .await
            .unwrap();
        let row = conn
            .prepare("SELECT COUNT(*) FROM t")
            .await
            .unwrap()
            .query_row()
            .await
            .unwrap();
        if let Some(fsqlite::SqliteValue::Integer(count)) = row.get(0) {
            assert!(count > &0, "at least some rows should have been inserted");
        }
    });
}
