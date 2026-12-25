#![recursion_limit = "512"]

//! bd-pragma-data-version-approximation-b3dpn: `PRAGMA data_version` oracle parity.
//!
//! Stock semantics (sqlite pragma docs): `data_version` is a per-connection
//! change counter that ADVANCES when ANOTHER connection commits a change to the
//! database, and is UNCHANGED by commits — DML *or* DDL — made on the same
//! connection. FrankenSQLite previously approximated it with the schema cookie,
//! which both missed peer DML (schema cookie does not move on ordinary
//! INSERT/UPDATE/DELETE) and false-positived on own DDL (schema cookie moves on
//! own CREATE/DROP), and then with a count kept in this process, which missed
//! every commit of another process. The pager now counts the commits of others
//! as it takes them in, wherever they were made.
//!
//! `data_version_moves_with_stock_step_by_step` runs one list of steps on both
//! engines, with the peer in this process, in another fsqlite process and in a
//! stock process.
//!
//! The first test drives the identical four-case scenario against a file-backed
//! FrankenSQLite database (two connections A/B) and a file-backed stock SQLite
//! database (rusqlite, two connections), and asserts the change/no-change
//! vector matches stock on all four:
//!   (a) other-connection data commit  -> CHANGES
//!   (b) own data commit               -> unchanged
//!   (c) own DDL commit                -> unchanged
//!   (d) after reopen, peer commit     -> CHANGES

use fsqlite_core::connection::Connection;
use fsqlite_types::value::SqliteValue;

async fn frank_dv(conn: &Connection) -> i64 {
    let rows = conn
        .query("PRAGMA data_version;")
        .await
        .expect("fsqlite PRAGMA data_version must succeed");
    assert_eq!(rows.len(), 1, "data_version returns exactly one row");
    match rows[0].values()[0] {
        SqliteValue::Integer(n) => n,
        ref other => panic!("data_version must be an integer, got {other:?}"),
    }
}

fn stock_dv(conn: &rusqlite::Connection) -> i64 {
    conn.query_row("PRAGMA data_version;", [], |row| row.get(0))
        .expect("stock PRAGMA data_version must succeed")
}

/// The scenario's expected change vector, identical for stock and FrankenSQLite.
///   [ other-commit-changed, own-commit-changed, own-ddl-changed, reopen-peer-changed ]
const EXPECTED: [bool; 4] = [true, false, false, true];

#[test]
fn data_version_matches_stock_on_all_four_cases() {
    // ── Stock SQLite reference (rusqlite), file-backed, two connections ──
    let stock_vec = {
        let dir = tempfile::tempdir().expect("stock temp dir");
        let db = dir.path().join("dv_stock.db");
        let a = rusqlite::Connection::open(&db).expect("open stock A");
        a.execute_batch("CREATE TABLE t(x INTEGER);")
            .expect("stock setup DDL");
        let b = rusqlite::Connection::open(&db).expect("open stock B");

        let dv0 = stock_dv(&a);
        b.execute("INSERT INTO t VALUES (1);", [])
            .expect("stock peer insert");
        let dv1 = stock_dv(&a);
        a.execute("INSERT INTO t VALUES (2);", [])
            .expect("stock own insert");
        let dv2 = stock_dv(&a);
        a.execute_batch("CREATE TABLE t2(y INTEGER);")
            .expect("stock own DDL");
        let dv3 = stock_dv(&a);

        drop(a);
        let a2 = rusqlite::Connection::open(&db).expect("reopen stock A");
        let dv4 = stock_dv(&a2);
        b.execute("INSERT INTO t VALUES (3);", [])
            .expect("stock peer insert after reopen");
        let dv5 = stock_dv(&a2);

        [dv1 != dv0, dv2 != dv1, dv3 != dv2, dv5 != dv4]
    };
    assert_eq!(
        stock_vec, EXPECTED,
        "stock SQLite reference must exhibit the documented data_version semantics"
    );

    // ── FrankenSQLite under test, file-backed, two connections ──
    // `run_test` requires `Future<Output = ()>`, so the parity assertions live
    // inside the async block, comparing against the stock vector captured above.
    asupersync::test_utils::run_test(move || async move {
        let dir = tempfile::tempdir().expect("fsqlite temp dir");
        let db = dir
            .path()
            .join("dv_frank.db")
            .to_string_lossy()
            .into_owned();

        let a = Connection::open(&db).await.expect("open fsqlite A");
        a.execute("CREATE TABLE t(x INTEGER);")
            .await
            .expect("fsqlite setup DDL");
        let b = Connection::open(&db).await.expect("open fsqlite B");

        let dv0 = frank_dv(&a).await;
        // (a) other-connection data commit.
        b.execute("INSERT INTO t VALUES (1);")
            .await
            .expect("fsqlite peer insert");
        let dv1 = frank_dv(&a).await;
        // (b) own data commit.
        a.execute("INSERT INTO t VALUES (2);")
            .await
            .expect("fsqlite own insert");
        let dv2 = frank_dv(&a).await;
        // (c) own DDL commit.
        a.execute("CREATE TABLE t2(y INTEGER);")
            .await
            .expect("fsqlite own DDL");
        let dv3 = frank_dv(&a).await;

        // (d) reopen behavior: a fully-closed-and-reopened connection still
        // observes subsequent peer commits.
        a.close().await.expect("close fsqlite A");
        let a2 = Connection::open(&db).await.expect("reopen fsqlite A");
        let dv4 = frank_dv(&a2).await;
        b.execute("INSERT INTO t VALUES (3);")
            .await
            .expect("fsqlite peer insert after reopen");
        let dv5 = frank_dv(&a2).await;

        let frank_vec = [dv1 != dv0, dv2 != dv1, dv3 != dv2, dv5 != dv4];
        assert_eq!(
            frank_vec, stock_vec,
            "FrankenSQLite data_version change-vector must match stock SQLite: \
             [other-commit, own-commit, own-ddl, reopen-peer] \
             (frank={frank_vec:?} stock={stock_vec:?})"
        );
        assert!(
            frank_vec[0],
            "(a) another connection's data commit must bump data_version"
        );
        assert!(
            !frank_vec[1],
            "(b) this connection's own data commit must NOT bump data_version"
        );
        assert!(
            !frank_vec[2],
            "(c) this connection's own DDL must NOT bump data_version"
        );
        assert!(
            frank_vec[3],
            "(d) after reopen, a peer commit must still bump data_version"
        );
    });
}

/// Who runs a step: the connection whose `data_version` is read, or its peer.
#[derive(Clone, Copy, PartialEq)]
enum Who {
    Own,
    Peer,
    /// An own TRUNCATE checkpoint and then the peer, with no read between.
    OwnTruncateThenPeer,
}
use Who::{Own, OwnTruncateThenPeer, Peer};

const TRUNCATE: &str = "PRAGMA wal_checkpoint(TRUNCATE)";

type Step = (Who, &'static str);

/// `data_version` is read before and after each step. A step that starts or
/// ends a read transaction of the reading connection is a step like any other.
const STEPS: &[Step] = &[
    (Own, "INSERT INTO t VALUES (1)"),
    (Own, "CREATE TABLE u(y)"),
    (Own, "BEGIN; INSERT INTO t VALUES (2); INSERT INTO u VALUES (2); COMMIT"),
    (Own, "BEGIN; INSERT INTO t VALUES (3); ROLLBACK"),
    (Peer, "INSERT INTO t VALUES (4)"),
    (Peer, "SELECT count(*) FROM t"),
    (Peer, "UPDATE t SET x = x + 1"),
    (Own, "INSERT INTO t VALUES (5)"),
    (Peer, "CREATE TABLE v(z)"),
    (Peer, "BEGIN; INSERT INTO t VALUES (6); ROLLBACK"),
    // The value holds still inside a read transaction and moves after it.
    (Own, "BEGIN; SELECT count(*) FROM t"),
    (Peer, "INSERT INTO t VALUES (7)"),
    (Own, "COMMIT"),
    (Own, "DELETE FROM t WHERE x = 5"),
    (Peer, "DELETE FROM t WHERE x = 7"),
    (Peer, "PRAGMA user_version = 5"),
    (Own, "PRAGMA user_version = 6"),
];

/// Own work that commits nothing new to the database. Kept apart: SQLite
/// promises only that own commits leave the value alone.
const OWN_MAINTENANCE: &[Step] = &[
    (Own, "INSERT INTO t VALUES (1)"),
    (Own, "PRAGMA wal_checkpoint(PASSIVE)"),
    (Own, "INSERT INTO t VALUES (2)"),
    (Own, TRUNCATE),
    (Own, "INSERT INTO t VALUES (3)"),
    (Own, "VACUUM"),
    (Own, "INSERT INTO t VALUES (4)"),
    (Peer, "INSERT INTO t VALUES (5)"),
    (Own, TRUNCATE),
    (Peer, "INSERT INTO t VALUES (6)"),
    (Own, "INSERT INTO t VALUES (7)"),
    // The checkpoint must not hide what the peer did behind it.
    (OwnTruncateThenPeer, "SELECT count(*) FROM t"),
    (Own, "INSERT INTO t VALUES (8)"),
    (OwnTruncateThenPeer, "INSERT INTO t VALUES (9)"),
];

/// Own changes of the journal mode are commits to the main file, and move its
/// change counter (bd-jmode). They must still not look like a peer's.
const OWN_MODE_CHANGES: &[Step] = &[
    (Own, "INSERT INTO t VALUES (1)"),
    (Own, "PRAGMA journal_mode = WAL"),
    (Own, "INSERT INTO t VALUES (2)"),
    (Own, "PRAGMA journal_mode = DELETE"),
    (Own, "INSERT INTO t VALUES (3)"),
    (Peer, "INSERT INTO t VALUES (4)"),
    (Own, "PRAGMA journal_mode = WAL"),
    (Peer, "INSERT INTO t VALUES (5)"),
    (Own, "INSERT INTO t VALUES (6)"),
    (Own, "PRAGMA journal_mode = DELETE"),
    (Peer, "SELECT count(*) FROM t"),
    (Own, "PRAGMA journal_mode = DELETE"),
    (Own, "INSERT INTO t VALUES (7)"),
    (Peer, "INSERT INTO t VALUES (8)"),
];

const CHILD_TEST: &str = "data_version_peer_child";
const ENV_ENGINE: &str = "FSQLITE_DATA_VERSION_ENGINE";
const ENV_DB: &str = "FSQLITE_DATA_VERSION_DB";
const ENV_SQL: &str = "FSQLITE_DATA_VERSION_SQL";

/// Not a test of its own: the peer process of the tests below.
#[test]
fn data_version_peer_child() {
    let Ok(engine) = std::env::var(ENV_ENGINE) else {
        return;
    };
    let db = std::env::var(ENV_DB).unwrap();
    let sql = std::env::var(ENV_SQL).unwrap();
    if engine == "stock" {
        stock_run(&rusqlite::Connection::open(db).unwrap(), &sql);
    } else {
        asupersync::test_utils::run_test(move || async move {
            let conn = Connection::open(db).await.unwrap();
            frank_run(&conn, &sql).await;
            conn.close().await.unwrap();
        });
    }
}

fn run_in_child(engine: &str, db: &str, sql: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([CHILD_TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(ENV_ENGINE, engine)
        .env(ENV_DB, db)
        .env(ENV_SQL, sql)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{engine} peer failed on {sql}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn stock_run(conn: &rusqlite::Connection, sql: &str) {
    for statement in sql.split("; ") {
        let mut prepared = conn.prepare(statement).unwrap();
        let mut rows = prepared.query([]).unwrap();
        while rows
            .next()
            .unwrap_or_else(|error| panic!("stock: {statement}: {error}"))
            .is_some()
        {}
    }
}

async fn frank_run(conn: &Connection, sql: &str) {
    for statement in sql.split("; ") {
        conn.query(statement)
            .await
            .unwrap_or_else(|error| panic!("fsqlite: {statement}: {error}"));
    }
}

fn seed(dir: &tempfile::TempDir, name: &str, journal_mode: &str) -> String {
    let path = dir.path().join(name).to_string_lossy().into_owned();
    let conn = rusqlite::Connection::open(&path).unwrap();
    stock_run(&conn, &format!("PRAGMA journal_mode = {journal_mode}; CREATE TABLE t(x)"));
    path
}

/// Which steps moved the value, on stock with a peer in another process.
fn stock_moves(steps: &[Step], journal_mode: &str) -> Vec<bool> {
    let dir = tempfile::tempdir().unwrap();
    let db = seed(&dir, "stock.db", journal_mode);
    let conn = rusqlite::Connection::open(&db).unwrap();
    steps
        .iter()
        .map(|(who, sql)| {
            let before = stock_dv(&conn);
            if *who == OwnTruncateThenPeer {
                stock_run(&conn, TRUNCATE);
            }
            match who {
                Own => stock_run(&conn, sql),
                Peer | OwnTruncateThenPeer => run_in_child("stock", &db, sql),
            }
            stock_dv(&conn) != before
        })
        .collect()
}

/// The same on fsqlite; `peer` is "local" for a connection in this process.
fn frank_moves(steps: &'static [Step], journal_mode: &str, peer: &'static str) -> Vec<bool> {
    let dir = tempfile::tempdir().unwrap();
    let db = seed(&dir, "frank.db", journal_mode);
    let moves = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let out = std::sync::Arc::clone(&moves);
    asupersync::test_utils::run_test(move || async move {
        let conn = Connection::open(&db).await.unwrap();
        let local = if peer == "local" {
            Some(Connection::open(&db).await.unwrap())
        } else {
            None
        };
        for (who, sql) in steps {
            let before = frank_dv(&conn).await;
            assert!(before > 0, "0 reads as \"never read\" to a caller");
            if *who == OwnTruncateThenPeer {
                frank_run(&conn, TRUNCATE).await;
            }
            match (who, &local) {
                (Own, _) => frank_run(&conn, sql).await,
                (_, Some(local)) => frank_run(local, sql).await,
                (_, None) => run_in_child(peer, &db, sql),
            }
            let after = frank_dv(&conn).await;
            assert_eq!(after, frank_dv(&conn).await, "two reads in a row after {sql}");
            out.lock().unwrap().push(after != before);
        }
    });
    let moves = moves.lock().unwrap().clone();
    assert_eq!(moves.len(), steps.len());
    moves
}

fn assert_moves_with_stock(steps: &'static [Step], journal_mode: &str) {
    let stock = stock_moves(steps, journal_mode);
    assert!(
        stock.iter().any(|moved| *moved) && !stock.iter().all(|moved| *moved),
        "the steps must tell a moving value from a still one: {stock:?}"
    );
    for peer in ["local", "fsqlite", "stock"] {
        let frank = frank_moves(steps, journal_mode, peer);
        let wrong: Vec<_> = steps
            .iter()
            .zip(stock.iter().zip(&frank))
            .filter(|(_, (stock, frank))| stock != frank)
            .map(|((who, sql), (stock, _))| {
                let who = match who {
                    Own => "own",
                    Peer => "peer",
                    OwnTruncateThenPeer => "own TRUNCATE, then peer",
                };
                format!("{who} {sql}: stock moved = {stock}")
            })
            .collect();
        assert!(
            wrong.is_empty(),
            "journal_mode={journal_mode}, {peer} peer, differs from stock on {wrong:#?}"
        );
    }
}

#[test]
fn data_version_moves_with_stock_step_by_step() {
    assert_moves_with_stock(STEPS, "wal");
}

#[test]
fn data_version_stays_put_across_own_checkpoints_and_vacuum() {
    assert_moves_with_stock(OWN_MAINTENANCE, "wal");
}

/// The checkpoints do nothing here; the rest are commits through the journal.
#[test]
fn data_version_moves_with_stock_in_rollback_mode() {
    assert_moves_with_stock(OWN_MAINTENANCE, "delete");
}

#[test]
fn data_version_moves_with_stock_across_own_mode_changes() {
    assert_moves_with_stock(OWN_MODE_CHANGES, "delete");
}
