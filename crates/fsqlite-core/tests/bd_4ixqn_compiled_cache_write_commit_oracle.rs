//! bd-4ixqn / bd-w4pr1.7 (lever L2): compiled-program cache survival across
//! explicit write COMMITs with packed 40-byte `CompiledCacheEntry`.
//!
//! Live bundled `rusqlite` 3.54.1 oracle verifying:
//! 1. Repeated explicit write transactions (`BEGIN; INSERT/UPDATE/DELETE; COMMIT;`)
//!    reuse compiled bytecode across non-schema write COMMITs (Parent-RED on
//!    commits that unconditionally clear `compiled_cache` at write COMMIT).
//! 2. Schema-changing explicit COMMITs (`CREATE UNIQUE INDEX`, `ALTER TABLE`,
//!    `DROP INDEX`, `DROP TABLE` + recreate inside `BEGIN..COMMIT`) force every
//!    previously cached program to recompile and match stock SQLite 3.54.1.
//! 3. Queries whose compile read row statistics (`sqlite_stat1` / join B-tree
//!    sampling) expire at the next explicit write COMMIT (catching any mutant
//!    that forgets to bump `compiled_cache_write_commit_epoch`), while plain
//!    DML programs survive the same COMMIT.
//! 4. Peer DDL, `TEMP` shadowing, `PRAGMA reverse_unordered_selects`,
//!    `PRAGMA ignore_check_constraints`, `PRAGMA foreign_keys`, and
//!    `ATTACH`/`DETACH` across explicit write COMMITs match stock SQLite 3.54.1.
//!
//! The statements whose cache hits and misses 1-3 count are shapes that
//! compile a program: `INSERT ... SELECT` and an UPDATE keyed on a non-rowid
//! column. A one-row `INSERT ... VALUES` and an `UPDATE ... WHERE id = <int>`
//! take the literal parameterizer (bd-5310l) and the prepared direct lanes
//! (bd-w4pr1.23), which compile none, so the cache would never see them
//! (bd-mbnvi).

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
    let mut stmt = conn.prepare(sql).unwrap_or_else(|e| panic!("stock prepare `{sql}`: {e}"));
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

            let setup = "
                CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL);
                CREATE TABLE src (v TEXT);
                INSERT INTO src VALUES ('alpha');
            ";
            if file_backed {
                fsq.execute("PRAGMA journal_mode=WAL;").await.unwrap();
                stk.execute_batch("PRAGMA journal_mode=WAL;").unwrap();
            }
            fsq.execute_batch(setup).await.unwrap();
            stk.execute_batch(setup).unwrap();

            // Warm the compiled-program cache with an explicit write txn. The
            // INSERT reads a table: since GH#491 a SELECT without a FROM is
            // replayed as VALUES, which compiles no program.
            let insert_sql = "INSERT INTO t(v) SELECT v FROM src;";
            fsq_in_txn(&fsq, insert_sql).await.unwrap();
            stock_in_txn(&stk, insert_sql).unwrap();

            // Second explicit write txn with the same INSERT must hit the
            // compiled-program cache with zero misses.
            reset_hot_path_profile();
            fsq_in_txn(&fsq, insert_sql).await.unwrap();
            stock_in_txn(&stk, insert_sql).unwrap();
            let snap = hot_path_profile_snapshot();
            assert!(
                snap.parser.compiled_cache_hits >= 1 && snap.parser.compiled_cache_misses == 0,
                "[file={file_backed}] repeated INSERT across write COMMIT must hit compiled cache: {snap:?}"
            );

            // Repeated UPDATE and DELETE across write COMMITs also reuse compiled bytecode.
            let update_sql = "UPDATE t SET v = 'beta' WHERE v = 'alpha';";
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

            let ins_a = "INSERT INTO t(v) SELECT 'a';";
            let sel_all = "SELECT * FROM t ORDER BY id;";
            fsq_in_txn(&fsq, ins_a).await.unwrap();
            stock_in_txn(&stk, ins_a).unwrap();
            assert_eq!(
                fmt_rows_fsq(&fsq.query(sel_all).await.unwrap()),
                stock_query(&stk, sel_all)
            );

            // 1) CREATE UNIQUE INDEX inside BEGIN..COMMIT must invalidate cached INSERT.
            fsq.execute("BEGIN;").await.unwrap();
            fsq.execute("CREATE UNIQUE INDEX t_v ON t(v);").await.unwrap();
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
            let ins_b = "INSERT INTO t(v) SELECT 'b';";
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
            let ins_c = "INSERT INTO t(v) SELECT 'c';";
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
            fsq.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT, extra INTEGER DEFAULT 99);")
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
fn statistics_planned_query_expires_after_write_commit_while_plain_dml_survives() {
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
            CREATE TABLE src (k INTEGER);
            INSERT INTO a VALUES (1, 10), (2, 20), (3, 30);
            INSERT INTO b VALUES (1, 10), (2, 20), (3, 30), (4, 10);
            INSERT INTO src VALUES (10);
            ANALYZE;
        ";
        fsq.execute_batch(setup).await.unwrap();
        stk.execute_batch(setup).unwrap();

        // Prime a plain INSERT (reads no row statistics; from a table, so that
        // it compiles a program) and a two-table join (reads sqlite_stat1 /
        // join row estimates).
        let ins_sql = "INSERT INTO a(k) SELECT k FROM src;";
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

        // Now execute an explicit write COMMIT: the plain INSERT must reuse
        // its cached program, AND the write COMMIT must advance the statistics
        // epoch so the statistics-planned join expires on its next execution.
        reset_hot_path_profile();
        fsq_in_txn(&fsq, ins_sql).await.unwrap();
        stock_in_txn(&stk, ins_sql).unwrap();
        let snap_ins = hot_path_profile_snapshot();
        assert!(
            snap_ins.parser.compiled_cache_hits >= 1 && snap_ins.parser.compiled_cache_misses == 0,
            "plain INSERT must survive write COMMIT: {snap_ins:?}"
        );

        reset_hot_path_profile();
        let fsq_join3 = fmt_rows_fsq(&fsq.query(join_sql).await.unwrap());
        let stk_join3 = stock_query(&stk, join_sql);
        let snap_post = hot_path_profile_snapshot();
        assert_eq!(fsq_join3, stk_join3, "join output after write COMMIT mismatch");
        assert!(
            snap_post.parser.compiled_cache_misses >= 1,
            "statistics-planned join must expire and recompile after explicit write COMMIT (mutant guard; nested sqlite_stat1 read may still hit): {snap_post:?}"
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

        // 2) PRAGMA ignore_check_constraints toggled across write COMMITs.
        let long_ins = "INSERT INTO t(v) VALUES ('toolong');";
        assert!(fsq_in_txn(&fsq, long_ins).await.is_err());
        assert!(stock_in_txn(&stk, long_ins).is_err());
        fsq.execute("PRAGMA ignore_check_constraints = ON;")
            .await
            .unwrap();
        stk.execute_batch("PRAGMA ignore_check_constraints = ON;")
            .unwrap();
        fsq_in_txn(&fsq, long_ins).await.unwrap();
        stock_in_txn(&stk, long_ins).unwrap();
        fsq.execute("PRAGMA ignore_check_constraints = OFF;")
            .await
            .unwrap();
        stk.execute_batch("PRAGMA ignore_check_constraints = OFF;")
            .unwrap();
        assert!(
            fsq_in_txn(&fsq, long_ins).await.is_err() && stock_in_txn(&stk, long_ins).is_err(),
            "ignore_check_constraints=OFF must re-enforce CHECK"
        );

        // 3) PRAGMA foreign_keys toggled across write COMMITs.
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

        // 4) Peer connection DDL (CREATE UNIQUE INDEX + ALTER TABLE) between explicit write txns.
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
            fmt_rows_fsq(&fsq.query("SELECT id, v, tag FROM t ORDER BY id;").await.unwrap()),
            stock_query(&stk, "SELECT id, v, tag FROM t ORDER BY id;")
        );

        // 5) TEMP table shadowing and DROP TEMP TABLE across write COMMITs.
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
            fmt_rows_fsq(&fsq.query("SELECT count(*) FROM main.t WHERE v = 'tmp';").await.unwrap()),
            stock_query(&stk, "SELECT count(*) FROM main.t WHERE v = 'tmp';")
        );
        fsq.execute("DROP TABLE temp.t;").await.unwrap();
        stk.execute_batch("DROP TABLE temp.t;").unwrap();

        // 6) ATTACH / DETACH database with same-named table.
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

        fsq.execute(&format!("ATTACH DATABASE '{}' AS aux;", fsq_aux_path.display()))
            .await
            .unwrap();
        stk.execute_batch(&format!("ATTACH DATABASE '{}' AS aux;", stk_aux_path.display()))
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
            fmt_rows_fsq(&fsq.query("SELECT id, v, tag FROM main.t ORDER BY id;").await.unwrap()),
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
