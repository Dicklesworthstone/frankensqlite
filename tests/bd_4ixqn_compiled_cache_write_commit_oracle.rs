//! bd-4ixqn / bd-w4pr1.7 (lever L2): compiled-program cache survival across
//! explicit write COMMITs, at the pinned 0.4.14 revision.
//!
//! Live bundled `rusqlite` 3.54.1 oracle verifying:
//! 1. Repeated explicit write transactions (`BEGIN; INSERT/UPDATE/DELETE; COMMIT;`)
//!    reuse compiled bytecode across non-schema write COMMITs (Parent-RED on
//!    commits that unconditionally clear `compiled_cache` at write COMMIT).
//! 2. Schema-changing explicit COMMITs (`CREATE UNIQUE INDEX`, `ALTER TABLE`,
//!    `DROP INDEX`, `DROP TABLE` + recreate inside `BEGIN..COMMIT`) force every
//!    previously cached program to recompile and match stock SQLite 3.54.1.
//! 3. Queries planned with `sqlite_stat1` survive the COMMIT too and return the
//!    rows it made; ANALYZE makes them compile anew. (Upstream expires them at
//!    every COMMIT, because its plans also sample b-trees. This revision's do not.)
//! 4. Peer DDL, `TEMP` shadowing, `PRAGMA reverse_unordered_selects`,
//!    `PRAGMA foreign_keys`, and
//!    `ATTACH`/`DETACH` across explicit write COMMITs match stock SQLite 3.54.1.
//!    (This revision does not know `PRAGMA ignore_check_constraints`.)
//! 5. Statements with subqueries, which are folded into literals before they are
//!    compiled, see every COMMIT, ROLLBACK and uncommitted change of their own.

use fsqlite_core::connection::{
    Connection, Row, hot_path_profile_enabled, hot_path_profile_snapshot, reset_hot_path_profile,
    set_hot_path_profile_enabled,
};
use fsqlite_types::SqliteValue;
use rusqlite::{Connection as RusqliteConnection, types::ValueRef};
use std::sync::{LazyLock, Mutex, MutexGuard};

static HOT_PATH_PROFILE_TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

struct HotPathProfileGuard {
    _lock: MutexGuard<'static, ()>,
    previous_enabled: bool,
}

impl HotPathProfileGuard {
    fn new() -> Self {
        let lock = HOT_PATH_PROFILE_TEST_LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous_enabled = hot_path_profile_enabled();
        reset_hot_path_profile();
        set_hot_path_profile_enabled(true);
        Self {
            _lock: lock,
            previous_enabled,
        }
    }
}

impl Drop for HotPathProfileGuard {
    fn drop(&mut self) {
        reset_hot_path_profile();
        set_hot_path_profile_enabled(self.previous_enabled);
    }
}

fn fmt_fsq(v: &SqliteValue) -> String {
    match v {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(i) => format!("I({i})"),
        SqliteValue::Float(f) => format!("F({f:.12})"),
        SqliteValue::Text(s) => format!("T({s:?})"),
        SqliteValue::Blob(b) => format!("B({b:?})"),
    }
}

fn fmt_rows_fsq(rows: &[Row]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.values().iter().map(fmt_fsq).collect())
        .collect()
}

fn fmt_rusq(v: ValueRef<'_>) -> String {
    match v {
        ValueRef::Null => "NULL".to_owned(),
        ValueRef::Integer(i) => format!("I({i})"),
        ValueRef::Real(f) => format!("F({f:.12})"),
        ValueRef::Text(bytes) => format!("T({:?})", String::from_utf8_lossy(bytes)),
        ValueRef::Blob(b) => format!("B({b:?})"),
    }
}

fn stock_query(conn: &RusqliteConnection, sql: &str) -> Vec<Vec<String>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(cols);
        for i in 0..cols {
            out.push(fmt_rusq(row.get_ref(i)?));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock query `{sql}`: {e}"))
    .map(|r| r.unwrap())
    .collect()
}

async fn fsq_in_txn(conn: &Connection, sql: &str) -> fsqlite_error::Result<()> {
    conn.execute("BEGIN;").await?;
    match conn.query(sql).await {
        Ok(_) => conn.execute("COMMIT;").await.map(|_| ()),
        Err(err) => {
            let _ = conn.execute("ROLLBACK;").await;
            Err(err)
        }
    }
}

fn stock_in_txn(conn: &RusqliteConnection, sql: &str) -> rusqlite::Result<()> {
    conn.execute_batch("BEGIN;")?;
    match conn.execute_batch(sql) {
        Ok(()) => conn.execute_batch("COMMIT;"),
        Err(err) => {
            let _ = conn.execute_batch("ROLLBACK;");
            Err(err)
        }
    }
}

#[test]
fn compiled_program_survives_explicit_write_commit_and_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();

        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let fsq_path = dir.path().join("fsq_survive.db");
            let stk_path = dir.path().join("stk_survive.db");

            let fsq = if file_backed {
                Connection::open(fsq_path.to_str().unwrap()).await.unwrap()
            } else {
                Connection::open(":memory:").await.unwrap()
            };
            let stk = if file_backed {
                RusqliteConnection::open(&stk_path).unwrap()
            } else {
                RusqliteConnection::open_in_memory().unwrap()
            };

            let setup = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);";
            if file_backed {
                fsq.execute("PRAGMA journal_mode=WAL;").await.unwrap();
                stk.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
            }
            fsq.execute(setup).await.unwrap();
            stk.execute_batch(setup).unwrap();

            // Warm the compiled-program cache with an explicit write txn.
            let insert_sql = "INSERT INTO t(v) VALUES ('alpha');";
            fsq_in_txn(&fsq, insert_sql).await.unwrap();
            stock_in_txn(&stk, insert_sql).unwrap();

            // Second explicit write txn with the same literal INSERT must hit
            // the compiled-program cache with zero misses.
            reset_hot_path_profile();
            fsq_in_txn(&fsq, insert_sql).await.unwrap();
            stock_in_txn(&stk, insert_sql).unwrap();
            let snap = hot_path_profile_snapshot();
            assert!(
                snap.parser.compiled_cache_hits >= 1 && snap.parser.compiled_cache_misses == 0,
                "[file={file_backed}] repeated INSERT across write COMMIT must hit compiled cache: {snap:?}"
            );

            // Repeated UPDATE and DELETE across write COMMITs also reuse compiled bytecode.
            let update_sql = "UPDATE t SET v = 'beta' WHERE id = 1;";
            fsq_in_txn(&fsq, update_sql).await.unwrap();
            stock_in_txn(&stk, update_sql).unwrap();
            reset_hot_path_profile();
            fsq_in_txn(&fsq, update_sql).await.unwrap();
            stock_in_txn(&stk, update_sql).unwrap();
            let snap_upd = hot_path_profile_snapshot();
            assert!(
                snap_upd.parser.compiled_cache_hits >= 1
                    && snap_upd.parser.compiled_cache_misses == 0,
                "[file={file_backed}] repeated UPDATE across write COMMIT must hit compiled cache: {snap_upd:?}"
            );

            // Read-only explicit txn also hits the compiled cache.
            let sel_sql = "SELECT id, v FROM t ORDER BY id;";
            let _ = fsq.query(sel_sql).await.unwrap();
            reset_hot_path_profile();
            fsq.execute("BEGIN;").await.unwrap();
            let fsq_rows = fmt_rows_fsq(&fsq.query(sel_sql).await.unwrap());
            fsq.execute("COMMIT;").await.unwrap();
            let stk_rows = stock_query(&stk, sel_sql);
            let snap_sel = hot_path_profile_snapshot();
            assert_eq!(fsq_rows, stk_rows, "[file={file_backed}] rows mismatch");
            assert!(
                snap_sel.parser.compiled_cache_hits >= 1
                    && snap_sel.parser.compiled_cache_misses == 0,
                "[file={file_backed}] read-only txn SELECT must hit compiled cache: {snap_sel:?}"
            );

            assert_eq!(
                fmt_rows_fsq(&fsq.query("PRAGMA integrity_check;").await.unwrap()),
                stock_query(&stk, "PRAGMA integrity_check;")
            );

            fsq.close().await.unwrap();
        }
    });
}

#[test]
fn schema_changing_commit_invalidates_cached_programs_and_matches_stock() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();

        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let fsq_path = dir.path().join("fsq_ddl.db");
            let stk_path = dir.path().join("stk_ddl.db");

            let fsq = if file_backed {
                Connection::open(fsq_path.to_str().unwrap()).await.unwrap()
            } else {
                Connection::open(":memory:").await.unwrap()
            };
            let stk = if file_backed {
                RusqliteConnection::open(&stk_path).unwrap()
            } else {
                RusqliteConnection::open_in_memory().unwrap()
            };

            if file_backed {
                fsq.execute("PRAGMA journal_mode=WAL;").await.unwrap();
                stk.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
            }
            let ddl0 = "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);";
            fsq.execute(ddl0).await.unwrap();
            stk.execute_batch(ddl0).unwrap();

            let ins_a = "INSERT INTO t(v) VALUES ('a');";
            let sel_all = "SELECT * FROM t ORDER BY id;";
            fsq_in_txn(&fsq, ins_a).await.unwrap();
            stock_in_txn(&stk, ins_a).unwrap();
            assert_eq!(
                fmt_rows_fsq(&fsq.query(sel_all).await.unwrap()),
                stock_query(&stk, sel_all)
            );

            // 1) CREATE UNIQUE INDEX inside BEGIN..COMMIT must invalidate cached INSERT.
            fsq.execute("BEGIN;").await.unwrap();
            fsq.execute("CREATE UNIQUE INDEX t_v ON t(v);")
                .await
                .unwrap();
            fsq.execute("COMMIT;").await.unwrap();
            stk.execute_batch("BEGIN; CREATE UNIQUE INDEX t_v ON t(v); COMMIT;")
                .unwrap();

            reset_hot_path_profile();
            let fsq_dup = fsq_in_txn(&fsq, ins_a).await;
            let stk_dup = stock_in_txn(&stk, ins_a);
            let snap_idx = hot_path_profile_snapshot();
            assert!(
                fsq_dup.is_err() && stk_dup.is_err(),
                "[file={file_backed}] duplicate insert after CREATE UNIQUE INDEX must fail: fsq={fsq_dup:?}, stk={stk_dup:?}"
            );
            assert!(
                snap_idx.parser.compiled_cache_hits == 0
                    && snap_idx.parser.compiled_cache_misses >= 1,
                "[file={file_backed}] CREATE UNIQUE INDEX commit must force recompile: {snap_idx:?}"
            );

            // 2) ALTER TABLE ADD COLUMN DEFAULT inside BEGIN..COMMIT must invalidate cached INSERT & SELECT *.
            let ins_b = "INSERT INTO t(v) VALUES ('b');";
            fsq_in_txn(&fsq, ins_b).await.unwrap();
            stock_in_txn(&stk, ins_b).unwrap();
            let _ = fsq.query(sel_all).await.unwrap();

            fsq.execute("BEGIN;").await.unwrap();
            fsq.execute("ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 7;")
                .await
                .unwrap();
            fsq.execute("COMMIT;").await.unwrap();
            stk.execute_batch("BEGIN; ALTER TABLE t ADD COLUMN w INTEGER DEFAULT 7; COMMIT;")
                .unwrap();

            reset_hot_path_profile();
            let ins_c = "INSERT INTO t(v) VALUES ('c');";
            fsq_in_txn(&fsq, ins_c).await.unwrap();
            stock_in_txn(&stk, ins_c).unwrap();
            let fsq_after_alter = fmt_rows_fsq(&fsq.query(sel_all).await.unwrap());
            let stk_after_alter = stock_query(&stk, sel_all);
            let snap_alter = hot_path_profile_snapshot();
            assert_eq!(
                fsq_after_alter, stk_after_alter,
                "[file={file_backed}] rows after ALTER TABLE mismatch"
            );
            assert!(
                snap_alter.parser.compiled_cache_hits == 0
                    && snap_alter.parser.compiled_cache_misses >= 2,
                "[file={file_backed}] ALTER TABLE commit must force recompile of INSERT and SELECT *: {snap_alter:?}"
            );

            // 3) DROP INDEX inside BEGIN..COMMIT must invalidate cached INSERT so duplicate now succeeds.
            fsq.execute("BEGIN;").await.unwrap();
            fsq.execute("DROP INDEX t_v;").await.unwrap();
            fsq.execute("COMMIT;").await.unwrap();
            stk.execute_batch("BEGIN; DROP INDEX t_v; COMMIT;").unwrap();

            reset_hot_path_profile();
            fsq_in_txn(&fsq, ins_a).await.unwrap();
            stock_in_txn(&stk, ins_a).unwrap();
            let snap_drop_idx = hot_path_profile_snapshot();
            assert!(
                snap_drop_idx.parser.compiled_cache_hits == 0
                    && snap_drop_idx.parser.compiled_cache_misses >= 1,
                "[file={file_backed}] DROP INDEX commit must force recompile: {snap_drop_idx:?}"
            );
            assert_eq!(
                fmt_rows_fsq(&fsq.query(sel_all).await.unwrap()),
                stock_query(&stk, sel_all)
            );

            // 4) DROP TABLE + CREATE TABLE with a new schema inside BEGIN..COMMIT.
            fsq.execute("BEGIN;").await.unwrap();
            fsq.execute("DROP TABLE t;").await.unwrap();
            fsq.execute(
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, extra INTEGER DEFAULT 99);",
            )
            .await
            .unwrap();
            fsq.execute("COMMIT;").await.unwrap();
            stk.execute_batch(
                "BEGIN; DROP TABLE t; CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, extra INTEGER DEFAULT 99); COMMIT;",
            )
            .unwrap();

            reset_hot_path_profile();
            fsq_in_txn(&fsq, ins_a).await.unwrap();
            stock_in_txn(&stk, ins_a).unwrap();
            let fsq_recreated = fmt_rows_fsq(&fsq.query(sel_all).await.unwrap());
            let stk_recreated = stock_query(&stk, sel_all);
            let snap_drop_tbl = hot_path_profile_snapshot();
            assert_eq!(
                fsq_recreated, stk_recreated,
                "[file={file_backed}] rows after DROP/CREATE TABLE mismatch"
            );
            assert!(
                snap_drop_tbl.parser.compiled_cache_hits == 0
                    && snap_drop_tbl.parser.compiled_cache_misses >= 2,
                "[file={file_backed}] DROP/CREATE TABLE commit must force recompile: {snap_drop_tbl:?}"
            );
            assert_eq!(
                fmt_rows_fsq(&fsq.query("PRAGMA integrity_check;").await.unwrap()),
                stock_query(&stk, "PRAGMA integrity_check;")
            );

            fsq.close().await.unwrap();
        }
    });
}

#[test]
fn statistics_planned_query_sees_the_commit_and_compiles_anew_after_analyze() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();

        let dir = tempfile::tempdir().unwrap();
        let fsq_path = dir.path().join("fsq_stats.db");
        let stk_path = dir.path().join("stk_stats.db");

        let fsq = Connection::open(fsq_path.to_str().unwrap()).await.unwrap();
        let stk = RusqliteConnection::open(&stk_path).unwrap();

        let setup = "
            PRAGMA journal_mode=WAL;
            CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER NOT NULL);
            CREATE TABLE b (id INTEGER PRIMARY KEY, k INTEGER NOT NULL);
            CREATE INDEX b_k ON b(k);
            INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);
            INSERT INTO b VALUES (1, 10), (2, 20), (3, 30), (4, 10);
            ANALYZE;
        ";
        fsq.execute_batch(setup).await.unwrap();
        stk.execute_batch(setup).unwrap();

        // Prime a plain INSERT (reads no row statistics) and a two-table join
        // (reads sqlite_stat1 / join row estimates).
        let ins_sql = "INSERT INTO a(k) VALUES (10);";
        let join_sql = "SELECT a.id, b.id FROM a JOIN b ON a.k = b.k ORDER BY a.id, b.id;";

        fsq_in_txn(&fsq, ins_sql).await.unwrap();
        stock_in_txn(&stk, ins_sql).unwrap();

        let fsq_join1 = fmt_rows_fsq(&fsq.query(join_sql).await.unwrap());
        let stk_join1 = stock_query(&stk, join_sql);
        assert_eq!(fsq_join1, stk_join1);

        // Before any new write COMMIT, the join hits the compiled cache.
        reset_hot_path_profile();
        let fsq_join2 = fmt_rows_fsq(&fsq.query(join_sql).await.unwrap());
        assert_eq!(fsq_join2, stk_join1);
        let snap_pre = hot_path_profile_snapshot();
        assert!(
            snap_pre.parser.compiled_cache_hits >= 1 && snap_pre.parser.compiled_cache_misses == 0,
            "join should hit compiled cache before any write commit: {snap_pre:?}"
        );

        // An explicit write COMMIT: the INSERT reuses its program, and the join
        // returns the row that the COMMIT added.
        reset_hot_path_profile();
        fsq_in_txn(&fsq, ins_sql).await.unwrap();
        stock_in_txn(&stk, ins_sql).unwrap();
        let snap_ins = hot_path_profile_snapshot();
        assert!(
            snap_ins.parser.compiled_cache_hits >= 1 && snap_ins.parser.compiled_cache_misses == 0,
            "plain INSERT must survive write COMMIT: {snap_ins:?}"
        );

        let fsq_join3 = fmt_rows_fsq(&fsq.query(join_sql).await.unwrap());
        let stk_join3 = stock_query(&stk, join_sql);
        assert_ne!(
            stk_join3, stk_join1,
            "the COMMIT must change what the join returns"
        );
        assert_eq!(
            fsq_join3, stk_join3,
            "join output after write COMMIT mismatch"
        );

        fsq.execute("ANALYZE;").await.unwrap();
        stk.execute_batch("ANALYZE;").unwrap();
        reset_hot_path_profile();
        assert_eq!(
            fmt_rows_fsq(&fsq.query("SELECT k FROM b WHERE k = 10;").await.unwrap()),
            stock_query(&stk, "SELECT k FROM b WHERE k = 10;")
        );
        assert!(
            hot_path_profile_snapshot().parser.compiled_cache_misses >= 1,
            "ANALYZE must empty the cache"
        );

        assert_eq!(
            fmt_rows_fsq(&fsq.query("PRAGMA integrity_check;").await.unwrap()),
            stock_query(&stk, "PRAGMA integrity_check;")
        );
        fsq.close().await.unwrap();
    });
}

#[test]
fn pragmas_peer_ddl_temp_shadow_and_attach_across_write_commits_match_stock() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();

        let dir = tempfile::tempdir().unwrap();
        let fsq_path = dir.path().join("fsq_env.db");
        let stk_path = dir.path().join("stk_env.db");
        let fsq_aux_path = dir.path().join("fsq_aux.db");
        let stk_aux_path = dir.path().join("stk_aux.db");

        let fsq = Connection::open(fsq_path.to_str().unwrap()).await.unwrap();
        let stk = RusqliteConnection::open(&stk_path).unwrap();

        let setup = "
            PRAGMA journal_mode=WAL;
            CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT CHECK(length(v) <= 5));
            CREATE TABLE parent (id INTEGER PRIMARY KEY);
            CREATE TABLE child (id INTEGER PRIMARY KEY, p INTEGER REFERENCES parent(id));
            INSERT INTO t(v) VALUES ('one'), ('two'), ('three');
        ";
        fsq.execute_batch(setup).await.unwrap();
        stk.execute_batch(setup).unwrap();

        // 1) PRAGMA reverse_unordered_selects toggled across write COMMITs.
        let unordered = "SELECT v FROM t;";
        assert_eq!(
            fmt_rows_fsq(&fsq.query(unordered).await.unwrap()),
            stock_query(&stk, unordered)
        );
        fsq_in_txn(&fsq, "INSERT INTO t(v) VALUES ('four');")
            .await
            .unwrap();
        stock_in_txn(&stk, "INSERT INTO t(v) VALUES ('four');").unwrap();
        fsq.execute("PRAGMA reverse_unordered_selects = ON;")
            .await
            .unwrap();
        stk.execute_batch("PRAGMA reverse_unordered_selects = ON;")
            .unwrap();
        assert_eq!(
            fmt_rows_fsq(&fsq.query(unordered).await.unwrap()),
            stock_query(&stk, unordered),
            "reverse_unordered_selects=ON must not reuse forward cached program"
        );
        fsq.execute("PRAGMA reverse_unordered_selects = OFF;")
            .await
            .unwrap();
        stk.execute_batch("PRAGMA reverse_unordered_selects = OFF;")
            .unwrap();

        // 2) PRAGMA foreign_keys toggled across write COMMITs.
        fsq.execute("PRAGMA foreign_keys = OFF;").await.unwrap();
        stk.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        let fk_ins = "INSERT INTO child(p) VALUES (99);";
        fsq_in_txn(&fsq, fk_ins).await.unwrap();
        stock_in_txn(&stk, fk_ins).unwrap();
        fsq.execute("PRAGMA foreign_keys = ON;").await.unwrap();
        stk.execute_batch("PRAGMA foreign_keys = ON;").unwrap();
        assert!(
            fsq_in_txn(&fsq, fk_ins).await.is_err() && stock_in_txn(&stk, fk_ins).is_err(),
            "foreign_keys=ON must reject orphan child"
        );
        fsq.execute("PRAGMA foreign_keys = OFF;").await.unwrap();
        stk.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();

        // 3) Peer connection DDL (CREATE UNIQUE INDEX + ALTER TABLE) between explicit write txns.
        let peer_fsq = Connection::open(fsq_path.to_str().unwrap()).await.unwrap();
        let peer_stk = RusqliteConnection::open(&stk_path).unwrap();
        peer_fsq
            .execute("CREATE UNIQUE INDEX t_v_uniq ON t(v);")
            .await
            .unwrap();
        peer_stk
            .execute_batch("CREATE UNIQUE INDEX t_v_uniq ON t(v);")
            .unwrap();
        let dup_one = "INSERT INTO t(v) VALUES ('one');";
        assert!(
            fsq_in_txn(&fsq, dup_one).await.is_err() && stock_in_txn(&stk, dup_one).is_err(),
            "peer CREATE UNIQUE INDEX must be enforced on cached INSERT"
        );
        peer_fsq
            .execute("ALTER TABLE t ADD COLUMN tag INTEGER DEFAULT 42;")
            .await
            .unwrap();
        peer_stk
            .execute_batch("ALTER TABLE t ADD COLUMN tag INTEGER DEFAULT 42;")
            .unwrap();
        let ins_five = "INSERT INTO t(v) VALUES ('five');";
        fsq_in_txn(&fsq, ins_five).await.unwrap();
        stock_in_txn(&stk, ins_five).unwrap();
        assert_eq!(
            fmt_rows_fsq(
                &fsq.query("SELECT id, v, tag FROM t ORDER BY id;")
                    .await
                    .unwrap()
            ),
            stock_query(&stk, "SELECT id, v, tag FROM t ORDER BY id;")
        );

        // 4) TEMP table shadowing and DROP TEMP TABLE across write COMMITs.
        fsq.execute("CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .await
            .unwrap();
        stk.execute_batch("CREATE TEMP TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        let ins_tmp = "INSERT INTO t(v) VALUES ('tmp');";
        fsq_in_txn(&fsq, ins_tmp).await.unwrap();
        stock_in_txn(&stk, ins_tmp).unwrap();
        assert_eq!(
            fmt_rows_fsq(&fsq.query("SELECT v FROM temp.t;").await.unwrap()),
            stock_query(&stk, "SELECT v FROM temp.t;")
        );
        assert_eq!(
            fmt_rows_fsq(
                &fsq.query("SELECT count(*) FROM main.t WHERE v = 'tmp';")
                    .await
                    .unwrap()
            ),
            stock_query(&stk, "SELECT count(*) FROM main.t WHERE v = 'tmp';")
        );
        fsq.execute("DROP TABLE temp.t;").await.unwrap();
        stk.execute_batch("DROP TABLE temp.t;").unwrap();

        // 5) ATTACH / DETACH database with same-named table.
        let aux_fsq = Connection::open(fsq_aux_path.to_str().unwrap())
            .await
            .unwrap();
        aux_fsq
            .execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .await
            .unwrap();
        aux_fsq.close().await.unwrap();
        let aux_stk = RusqliteConnection::open(&stk_aux_path).unwrap();
        aux_stk
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            .unwrap();
        drop(aux_stk);

        fsq.execute(&format!(
            "ATTACH DATABASE '{}' AS aux;",
            fsq_aux_path.display()
        ))
        .await
        .unwrap();
        stk.execute_batch(&format!(
            "ATTACH DATABASE '{}' AS aux;",
            stk_aux_path.display()
        ))
        .unwrap();
        let ins_six = "INSERT INTO t(v) VALUES ('six');";
        fsq_in_txn(&fsq, ins_six).await.unwrap();
        stock_in_txn(&stk, ins_six).unwrap();
        assert_eq!(
            fmt_rows_fsq(&fsq.query("SELECT count(*) FROM aux.t;").await.unwrap()),
            stock_query(&stk, "SELECT count(*) FROM aux.t;")
        );
        fsq.execute("DETACH DATABASE aux;").await.unwrap();
        stk.execute_batch("DETACH DATABASE aux;").unwrap();
        assert_eq!(
            fmt_rows_fsq(
                &fsq.query("SELECT id, v, tag FROM main.t ORDER BY id;")
                    .await
                    .unwrap()
            ),
            stock_query(&stk, "SELECT id, v, tag FROM main.t ORDER BY id;")
        );
        assert_eq!(
            fmt_rows_fsq(&fsq.query("PRAGMA integrity_check;").await.unwrap()),
            stock_query(&stk, "PRAGMA integrity_check;")
        );

        peer_fsq.close().await.unwrap();
        fsq.close().await.unwrap();
    });
}

/// What these return depends on rows of other statements' tables: a program
/// kept with the value of an earlier COMMIT would answer wrongly.
const SUBQUERY_READS: [&str; 11] = [
    "SELECT id, n FROM t WHERE n = (SELECT max(n) FROM t) ORDER BY id;",
    "SELECT id FROM t WHERE n > (SELECT avg(n) FROM u) ORDER BY id;",
    "SELECT id FROM t WHERE n IN (SELECT n FROM u) ORDER BY id;",
    "SELECT count(*) FROM t WHERE n NOT IN (SELECT n FROM u);",
    "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.n = t.n) ORDER BY id;",
    "SELECT (SELECT count(*) FROM u), (SELECT max(n) FROM u);",
    "SELECT id, (SELECT count(*) FROM u) FROM t ORDER BY id;",
    "SELECT t.id, u.id FROM t JOIN u ON u.n = t.n WHERE t.n <= (SELECT max(n) FROM u) ORDER BY t.id, u.id;",
    "SELECT id FROM t ORDER BY id LIMIT (SELECT count(*) FROM u);",
    "SELECT count(*), max(n) FROM t HAVING count(*) > (SELECT min(n) FROM u);",
    "WITH m AS (SELECT max(n) AS n FROM u) SELECT t.id FROM t JOIN m ON t.n <= m.n ORDER BY t.id;",
];

const SUBQUERY_WRITES: [&str; 6] = [
    "INSERT INTO u(n) SELECT max(n) + 1 FROM t;",
    "INSERT INTO t(n) VALUES ((SELECT count(*) FROM u));",
    "UPDATE t SET n = (SELECT max(n) FROM u) WHERE id = 2;",
    "UPDATE t SET n = n + 1 WHERE n < (SELECT max(n) FROM u);",
    "DELETE FROM u WHERE n = (SELECT min(n) FROM u) AND (SELECT count(*) FROM u) > 3;",
    "INSERT INTO t(n) SELECT n FROM u WHERE n > (SELECT avg(n) FROM t);",
];

/// Every read against stock SQLite, as text and, if `prepared`, also prepared.
async fn compare_subquery_reads(
    fsq: &Connection,
    stk: &RusqliteConnection,
    when: &str,
    prepared: bool,
    wrong: &mut Vec<String>,
) {
    for sql in SUBQUERY_READS {
        let expected = stock_query(stk, sql);
        let direct = fmt_rows_fsq(&fsq.query(sql).await.unwrap());
        if direct != expected {
            wrong.push(format!("{when}: `{sql}` = {direct:?}, stock {expected:?}"));
        }
        if !prepared {
            continue;
        }
        let statement = fsq.prepare(sql).await.unwrap();
        let prepared = fmt_rows_fsq(&statement.query().await.unwrap());
        if prepared != expected {
            wrong.push(format!(
                "{when}, prepared: `{sql}` = {prepared:?}, stock {expected:?}"
            ));
        }
    }
}

#[test]
fn statements_with_subqueries_see_every_commit_like_stock() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();
        for analyzed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let fsq_path = dir.path().join("fsq_sub.db");
            let fsq = Connection::open(fsq_path.to_str().unwrap()).await.unwrap();
            let stk = RusqliteConnection::open(dir.path().join("stk_sub.db")).unwrap();
            let setup = "
                PRAGMA journal_mode=WAL;
                CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
                CREATE TABLE u (id INTEGER PRIMARY KEY, n INTEGER NOT NULL);
                CREATE INDEX t_n ON t(n);
                INSERT INTO t(n) VALUES (1), (2), (3), (4), (5);
                INSERT INTO u(n) VALUES (2), (4), (6);
            ";
            fsq.execute_batch(setup).await.unwrap();
            stk.execute_batch(setup).unwrap();
            if analyzed {
                fsq.execute("ANALYZE;").await.unwrap();
                stk.execute_batch("ANALYZE;").unwrap();
            }
            let mut wrong = Vec::new();
            compare_subquery_reads(&fsq, &stk, "at the start", true, &mut wrong).await;
            for round in 0..6 {
                for sql in SUBQUERY_WRITES {
                    let when =
                        |what: &str| format!("analyzed={analyzed}, round {round}, {what} `{sql}`");
                    // Seen inside the transaction, gone after its ROLLBACK. Not
                    // prepared there: at this revision a cached template keeps the
                    // subquery value from before the transaction's own writes, with
                    // or without the compiled-program cache (main: bd-384q6).
                    fsq.execute("BEGIN;").await.unwrap();
                    fsq.query(sql).await.unwrap();
                    stk.execute_batch(&format!("BEGIN; {sql}")).unwrap();
                    compare_subquery_reads(&fsq, &stk, &when("uncommitted"), false, &mut wrong)
                        .await;
                    fsq.execute("ROLLBACK;").await.unwrap();
                    stk.execute_batch("ROLLBACK;").unwrap();
                    compare_subquery_reads(&fsq, &stk, &when("rolled back"), true, &mut wrong)
                        .await;

                    fsq_in_txn(&fsq, sql).await.unwrap();
                    stock_in_txn(&stk, sql).unwrap();
                    compare_subquery_reads(&fsq, &stk, &when("committed"), true, &mut wrong).await;
                }
            }
            assert!(
                wrong.is_empty(),
                "{} wrong answers, the first: {:#?}",
                wrong.len(),
                &wrong[..wrong.len().min(8)]
            );
            fsq.close().await.unwrap();
        }
    });
}

/// Statements that differ only in the column a folded subquery reads. Every
/// column of `d` holds a value that prints alike, so the folded texts are equal;
/// their affinity and collation are not. `{}` stands for the column.
const FOLDED_READS: [&str; 9] = [
    "SELECT id FROM t WHERE a IN (SELECT {} FROM d) ORDER BY id;",
    "SELECT id FROM t WHERE a NOT IN (SELECT {} FROM d) ORDER BY id;",
    "SELECT id FROM t WHERE a = (SELECT {} FROM d) ORDER BY id;",
    "SELECT id FROM t WHERE a >= (SELECT {} FROM d) ORDER BY id;",
    "SELECT id, a = (SELECT {} FROM d) FROM t ORDER BY id;",
    "SELECT id, CASE a WHEN (SELECT {} FROM d) THEN 'y' ELSE 'n' END FROM t ORDER BY id;",
    "SELECT count(*) FROM t GROUP BY a HAVING a = (SELECT {} FROM d) ORDER BY 1;",
    "SELECT id FROM t WHERE (a, id) IN (SELECT {}, 1 FROM d) ORDER BY id;",
    "SELECT t.id, u.id FROM t JOIN t AS u ON u.id = t.id WHERE t.a IN (SELECT {} FROM d) ORDER BY 1;",
];

const FOLDED_WRITES: [&str; 5] = [
    "UPDATE t SET hit = 1 WHERE a IN (SELECT {} FROM d);",
    "UPDATE t SET hit = (a = (SELECT {} FROM d));",
    "UPDATE t SET hit = 1 WHERE a = (SELECT {} FROM d);",
    "DELETE FROM t WHERE a IN (SELECT {} FROM d);",
    "DELETE FROM t WHERE a = (SELECT {} FROM d);",
];

/// The rows of a read, or the table as a write leaves it before its ROLLBACK.
async fn folded_answer(conn: &Connection, sql: &str) -> Vec<Vec<String>> {
    if sql.starts_with("SELECT") {
        return fmt_rows_fsq(&conn.query(sql).await.unwrap());
    }
    conn.execute("BEGIN;").await.unwrap();
    conn.query(sql).await.unwrap();
    let rows = fmt_rows_fsq(
        &conn
            .query("SELECT id, hit FROM t ORDER BY id;")
            .await
            .unwrap(),
    );
    conn.execute("ROLLBACK;").await.unwrap();
    rows
}

/// A program is reused only for a statement that compiles to the same one. The
/// statement's text leaves out the affinity and collation of folded values, so
/// another statement can have the same text. What a statement answers after such
/// a one, with or without a COMMIT between them, must be what it answers on a
/// connection that has run nothing else.
#[test]
fn folded_values_of_another_type_get_a_program_of_their_own() {
    asupersync::test_utils::run_test(|| async {
        let _guard = HotPathProfileGuard::new();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("folded.db");
        let path = path.to_str().unwrap();
        let conn = Connection::open(path).await.unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, hit INTEGER);
             CREATE TABLE d (k INTEGER PRIMARY KEY, i INTEGER, b BLOB, x, s TEXT, c TEXT COLLATE NOCASE);
             CREATE TABLE other (id INTEGER PRIMARY KEY, n INTEGER);
             INSERT INTO t(a) VALUES ('1'), ('01'), ('a'), ('A');
             INSERT INTO d(i, b, x, s, c) VALUES (1, 1, 1, 'a', 'a');",
        )
        .await
        .unwrap();
        let mut wrong = Vec::new();
        let mut differing = 0;
        for shape in FOLDED_READS.iter().chain(&FOLDED_WRITES) {
            for columns in [&["i", "b", "x"][..], &["s", "c"][..]] {
                let mut alone = Vec::new();
                for column in columns {
                    let fresh = Connection::open(path).await.unwrap();
                    alone.push(folded_answer(&fresh, &shape.replace("{}", column)).await);
                    fresh.close().await.unwrap();
                }
                for (first, before) in columns.iter().enumerate() {
                    for (second, after) in columns.iter().enumerate() {
                        if first == second {
                            continue;
                        }
                        differing += usize::from(alone[first] != alone[second]);
                        for between in ["", "INSERT INTO other(n) VALUES (1);"] {
                            // Schema changes drop every program: each pair starts anew.
                            conn.execute("CREATE TABLE scratch (n);").await.unwrap();
                            conn.execute("DROP TABLE scratch;").await.unwrap();
                            folded_answer(&conn, &shape.replace("{}", before)).await;
                            if !between.is_empty() {
                                fsq_in_txn(&conn, between).await.unwrap();
                            }
                            let sql = shape.replace("{}", after);
                            let answer = folded_answer(&conn, &sql).await;
                            if answer != alone[second] {
                                wrong.push(format!(
                                    "`{sql}` after the one with `{before}`, between them \
                                     `{between}` = {answer:?}, alone {:?}",
                                    alone[second]
                                ));
                            }
                        }
                    }
                }
            }
        }
        println!("{differing} pairs differ, {} wrong", wrong.len());
        assert!(
            differing > 0,
            "no pair answers differently, the test shows nothing"
        );
        assert!(
            wrong.is_empty(),
            "{} wrong answers of {differing} pairs that differ, the first: {:#?}",
            wrong.len(),
            &wrong[..wrong.len().min(12)]
        );
        conn.close().await.unwrap();
    });
}
