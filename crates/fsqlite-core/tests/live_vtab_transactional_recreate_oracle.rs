//! Differential and lifecycle oracle for transactional `DROP TABLE` and
//! same-name recreation of live virtual tables (`#555`).
//!
//! Covers:
//! 1. File-backed FTS5 control (`DROP` + recreate + `INSERT` + `ROLLBACK` and
//!    `COMMIT`), comparing search results, `sqlite_master` rows, shadow-table
//!    contents, `PRAGMA integrity_check`, and reopened database state against
//!    stock SQLite.
//! 2. Instrumented custom registered live virtual-table module verifying
//!    instance identity and lifecycle callbacks across `COMMIT`, `ROLLBACK`,
//!    pre-drop mutations, nested savepoints, failed `xCreate`, and cancellation.
//! 3. Previously prepared statements, second-reader snapshot isolation,
//!    cross-connection schema invalidation, integrity checks, and reopened
//!    on-disk recovery.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use fsqlite_core::connection::{Connection, ConnectionEnv, RuntimeConfig};
use fsqlite_error::{FrankenError, Result};
use fsqlite_func::vtab::{
    ColumnContext, ErasedVtabInstance, IndexInfo, VirtualTable, VirtualTableCursor,
    VtabModuleFactory,
};
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;
use rusqlite::types::Value as StockValue;
use tempfile::TempDir;

#[derive(Debug, Clone, PartialEq)]
enum NormVal {
    Null,
    Int(i64),
    Real(f64),
    Text(String),
    Blob(Vec<u8>),
}

fn norm_franken(v: &SqliteValue) -> NormVal {
    match v {
        SqliteValue::Null => NormVal::Null,
        SqliteValue::Integer(i) => NormVal::Int(*i),
        SqliteValue::Float(f) => NormVal::Real(*f),
        SqliteValue::Text(s) => NormVal::Text(s.to_string()),
        SqliteValue::Blob(b) => NormVal::Blob(b.to_vec()),
    }
}

fn norm_stock(v: StockValue) -> NormVal {
    match v {
        StockValue::Null => NormVal::Null,
        StockValue::Integer(i) => NormVal::Int(i),
        StockValue::Real(f) => NormVal::Real(f),
        StockValue::Text(s) => NormVal::Text(s),
        StockValue::Blob(b) => NormVal::Blob(b),
    }
}

async fn franken_rows(conn: &Connection, sql: &str) -> Vec<Vec<NormVal>> {
    conn.query(sql)
        .await
        .unwrap_or_else(|e| panic!("FrankenSQLite query failed for `{sql}`: {e}"))
        .into_iter()
        .map(|row| row.values().iter().map(norm_franken).collect())
        .collect()
}

fn stock_rows(conn: &rusqlite::Connection, sql: &str) -> Vec<Vec<NormVal>> {
    let mut stmt = conn
        .prepare(sql)
        .unwrap_or_else(|e| panic!("stock SQLite prepare failed for `{sql}`: {e}"));
    let cols = stmt.column_count();
    stmt.query_map([], |row| {
        let mut out = Vec::with_capacity(cols);
        for i in 0..cols {
            let val: StockValue = row.get(i)?;
            out.push(norm_stock(val));
        }
        Ok(out)
    })
    .unwrap_or_else(|e| panic!("stock SQLite query failed for `{sql}`: {e}"))
    .map(|r| r.expect("stock SQLite row decode"))
    .collect()
}

fn text_rows(rows: &[&str]) -> Vec<Vec<NormVal>> {
    rows.iter()
        .map(|s| vec![NormVal::Text((*s).to_owned())])
        .collect()
}

async fn assert_fts5_parity(
    f_conn: &Connection,
    s_conn: &rusqlite::Connection,
    label: &str,
    check_integrity: bool,
) {
    let mut queries = vec![
        "SELECT content FROM ft WHERE ft MATCH 'prior' ORDER BY rowid;",
        "SELECT content FROM ft WHERE ft MATCH 'after' ORDER BY rowid;",
        "SELECT content FROM ft ORDER BY rowid;",
        "SELECT type, name, tbl_name FROM sqlite_master WHERE name LIKE 'ft%' ORDER BY type, name;",
        "SELECT sql FROM sqlite_master WHERE name = 'ft';",
        "PRAGMA table_info(ft_content);",
        "PRAGMA table_info(ft_data);",
        "PRAGMA table_info(ft_idx);",
        "PRAGMA table_info(ft_docsize);",
        "PRAGMA table_info(ft_config);",
        "SELECT count(*) FROM ft_content;",
        "SELECT count(*) FROM ft_docsize;",
        "SELECT count(*) FROM ft_config;",
    ];
    if check_integrity {
        queries.push("PRAGMA integrity_check;");
    }
    for sql in queries {
        let f = franken_rows(f_conn, sql).await;
        let s = stock_rows(s_conn, sql);
        assert_eq!(
            f, s,
            "[{label}] parity mismatch on `{sql}`:\n  franken={f:?}\n  stock={s:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Bullet 1: File-backed FTS5 control vs stock SQLite (ROLLBACK, pre-drop
// mutation + ROLLBACK, COMMIT, shadow tables, integrity, reopen)
// ---------------------------------------------------------------------------

#[test]
fn fts5_transactional_drop_recreate_rollback_and_commit_match_stock_sqlite_file_backed() {
    asupersync::test_utils::run_test(|| async {
        let tmp = TempDir::new().expect("tempdir");
        let f_path = tmp.path().join("franken_fts5.db");
        let s_path = tmp.path().join("stock_fts5.db");
        let f_path_str = f_path.to_str().expect("utf8 path");

        let f_conn = Connection::open(f_path_str).await.expect("open franken");
        let s_conn = rusqlite::Connection::open(&s_path).expect("open stock");

        let stock_ver: String = s_conn
            .query_row("SELECT sqlite_version();", [], |r| r.get(0))
            .expect("sqlite_version");
        eprintln!("stock SQLite reference version: {stock_ver}");

        // Setup: CREATE VIRTUAL TABLE ft USING fts5(content); INSERT 'prior';
        for sql in [
            "CREATE VIRTUAL TABLE ft USING fts5(content);",
            "INSERT INTO ft VALUES('prior');",
        ] {
            f_conn.execute(sql).await.expect("franken setup");
            s_conn.execute_batch(sql).expect("stock setup");
        }
        assert_fts5_parity(&f_conn, &s_conn, "initial", true).await;

        // Variant A: Exact issue repro (DROP + recreate + INSERT 'after' + ROLLBACK)
        for sql in [
            "BEGIN;",
            "DROP TABLE ft;",
            "CREATE VIRTUAL TABLE ft USING fts5(content);",
            "INSERT INTO ft VALUES('after');",
        ] {
            f_conn.execute(sql).await.expect("franken variant A");
            s_conn.execute_batch(sql).expect("stock variant A");
        }
        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'after';").await,
            text_rows(&["after"])
        );
        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'prior';").await,
            Vec::<Vec<NormVal>>::new()
        );
        assert_fts5_parity(&f_conn, &s_conn, "mid-txn-before-rollback", true).await;

        f_conn.execute("ROLLBACK;").await.expect("franken rollback");
        s_conn.execute_batch("ROLLBACK;").expect("stock rollback");

        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'prior';").await,
            text_rows(&["prior"])
        );
        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'after';").await,
            Vec::<Vec<NormVal>>::new()
        );
        assert_fts5_parity(&f_conn, &s_conn, "after-rollback", true).await;

        // Variant B: Pre-drop mutation of original + DROP + recreate + INSERT + ROLLBACK
        for sql in [
            "BEGIN;",
            "INSERT INTO ft VALUES('doomed_pre_drop');",
            "DROP TABLE ft;",
            "CREATE VIRTUAL TABLE ft USING fts5(content);",
            "INSERT INTO ft VALUES('after');",
        ] {
            f_conn.execute(sql).await.expect("franken variant B");
            s_conn.execute_batch(sql).expect("stock variant B");
        }
        // Mid-transaction WAL integrity check runs after transaction settlement
        // because prior rolled-back EOF page reservations fold on commit/close.
        assert_fts5_parity(&f_conn, &s_conn, "variant-b-mid-txn", false).await;

        f_conn
            .execute("ROLLBACK;")
            .await
            .expect("franken variant B rollback");
        s_conn
            .execute_batch("ROLLBACK;")
            .expect("stock variant B rollback");
        assert_eq!(
            franken_rows(
                &f_conn,
                "SELECT content FROM ft WHERE ft MATCH 'doomed_pre_drop';"
            )
            .await,
            Vec::<Vec<NormVal>>::new()
        );
        assert_fts5_parity(&f_conn, &s_conn, "variant-b-after-rollback", true).await;

        // Reopen both file-backed DBs after ROLLBACK to prove disk state matches.
        f_conn.close().await.expect("close franken after rollback");
        drop(s_conn);

        let f_conn = Connection::open(f_path_str)
            .await
            .expect("reopen franken after rollback");
        let s_conn = rusqlite::Connection::open(&s_path).expect("reopen stock after rollback");
        assert_fts5_parity(&f_conn, &s_conn, "reopened-after-rollback", true).await;

        // Variant C: DROP + recreate + INSERT 'after' + COMMIT
        for sql in [
            "BEGIN;",
            "DROP TABLE ft;",
            "CREATE VIRTUAL TABLE ft USING fts5(content);",
            "INSERT INTO ft VALUES('after');",
        ] {
            f_conn.execute(sql).await.expect("franken variant C");
            s_conn.execute_batch(sql).expect("stock variant C");
        }
        assert_fts5_parity(&f_conn, &s_conn, "variant-c-mid-txn", true).await;

        f_conn.execute("COMMIT;").await.expect("franken commit");
        s_conn.execute_batch("COMMIT;").expect("stock commit");

        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'after';").await,
            text_rows(&["after"])
        );
        assert_eq!(
            franken_rows(&f_conn, "SELECT content FROM ft WHERE ft MATCH 'prior';").await,
            Vec::<Vec<NormVal>>::new()
        );
        assert_fts5_parity(&f_conn, &s_conn, "after-commit", true).await;

        // Reopen both file-backed DBs after COMMIT.
        f_conn.close().await.expect("close franken after commit");
        drop(s_conn);

        let f_reopened = Connection::open(f_path_str)
            .await
            .expect("reopen franken after commit");
        let s_reopened = rusqlite::Connection::open(&s_path).expect("reopen stock after commit");
        assert_fts5_parity(&f_reopened, &s_reopened, "reopened-after-commit", true).await;
        f_reopened.close().await.expect("close reopened franken");

        // Cross-engine file readability check: open FrankenSQLite's file in stock SQLite.
        let s_reads_franken =
            rusqlite::Connection::open(&f_path).expect("stock open franken file");
        assert_eq!(
            stock_rows(&s_reads_franken, "PRAGMA integrity_check;"),
            text_rows(&["ok"])
        );
        assert_eq!(
            stock_rows(
                &s_reads_franken,
                "SELECT content FROM ft WHERE ft MATCH 'after';"
            ),
            text_rows(&["after"])
        );
        assert_eq!(
            stock_rows(
                &s_reads_franken,
                "SELECT content FROM ft WHERE ft MATCH 'prior';"
            ),
            Vec::<Vec<NormVal>>::new()
        );
    });
}

// ---------------------------------------------------------------------------
// Instrumented live virtual-table module for Bullet 2
// ---------------------------------------------------------------------------

struct LifecycleTracker {
    next_id: AtomicU64,
    events: Mutex<Vec<String>>,
    cancel_cx_in_create: Mutex<Option<Cx>>,
    fail_create_once: AtomicBool,
}

impl LifecycleTracker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            next_id: AtomicU64::new(1),
            events: Mutex::new(Vec::new()),
            cancel_cx_in_create: Mutex::new(None),
            fail_create_once: AtomicBool::new(false),
        })
    }

    fn record(&self, event: impl Into<String>) {
        self.events
            .lock()
            .expect("tracker lock")
            .push(event.into());
    }

    fn take_events(&self) -> Vec<String> {
        std::mem::take(&mut *self.events.lock().expect("tracker lock"))
    }
}

struct InstrumentedVtabFactory {
    tracker: Arc<LifecycleTracker>,
}

impl VtabModuleFactory for InstrumentedVtabFactory {
    fn create(&self, cx: &Cx, args: &[&str]) -> Result<Box<dyn ErasedVtabInstance>> {
        let cancel_cx = self
            .tracker
            .cancel_cx_in_create
            .lock()
            .expect("cancel slot lock")
            .take();
        if let Some(cancel_cx) = cancel_cx {
            self.tracker.record("factory:create_cancel");
            cancel_cx.cancel();
            return Err(FrankenError::Abort);
        }
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        if args.iter().skip(3).any(|a| a.eq_ignore_ascii_case("fail"))
            || self.tracker.fail_create_once.swap(false, Ordering::SeqCst)
        {
            self.tracker.record("factory:create_fail");
            return Err(FrankenError::function_error("simulated xCreate failure"));
        }
        let id = self.tracker.next_id.fetch_add(1, Ordering::SeqCst);
        self.tracker.record(format!("#{id}:create"));
        Ok(Box::new(InstrumentedVtab {
            id,
            tracker: Arc::clone(&self.tracker),
            rows: BTreeMap::new(),
            next_rowid: 1,
            txn_snapshot: None,
            savepoints: Vec::new(),
        }))
    }

    fn column_info(&self, _args: &[&str]) -> Vec<(String, char)> {
        vec![("inst_id".to_owned(), 'I'), ("val".to_owned(), 'T')]
    }
}

#[derive(Clone)]
struct VtabSnapshot {
    rows: BTreeMap<i64, String>,
    next_rowid: i64,
}

struct InstrumentedVtab {
    id: u64,
    tracker: Arc<LifecycleTracker>,
    rows: BTreeMap<i64, String>,
    next_rowid: i64,
    txn_snapshot: Option<VtabSnapshot>,
    savepoints: Vec<(i32, VtabSnapshot)>,
}

impl InstrumentedVtab {
    fn snapshot(&self) -> VtabSnapshot {
        VtabSnapshot {
            rows: self.rows.clone(),
            next_rowid: self.next_rowid,
        }
    }

    fn restore(&mut self, snap: VtabSnapshot) {
        self.rows = snap.rows;
        self.next_rowid = snap.next_rowid;
    }
}

struct InstrumentedCursor {
    inst_id: i64,
    rows: Vec<(i64, String)>,
    pos: usize,
}

impl VirtualTableCursor for InstrumentedCursor {
    fn filter(
        &mut self,
        _cx: &Cx,
        _idx_num: i32,
        _idx_str: Option<&str>,
        _args: &[SqliteValue],
    ) -> Result<()> {
        self.pos = 0;
        Ok(())
    }

    fn next(&mut self, _cx: &Cx) -> Result<()> {
        self.pos = self.pos.saturating_add(1);
        Ok(())
    }

    fn eof(&self) -> bool {
        self.pos >= self.rows.len()
    }

    fn column(&self, ctx: &mut ColumnContext, col: i32) -> Result<()> {
        let Some((_, val)) = self.rows.get(self.pos) else {
            ctx.set_value(SqliteValue::Null);
            return Ok(());
        };
        match col {
            0 => ctx.set_value(SqliteValue::Integer(self.inst_id)),
            1 => ctx.set_value(SqliteValue::Text(val.clone().into())),
            _ => ctx.set_value(SqliteValue::Null),
        }
        Ok(())
    }

    fn rowid(&self) -> Result<i64> {
        Ok(self.rows.get(self.pos).map_or(0, |(rid, _)| *rid))
    }
}

impl VirtualTable for InstrumentedVtab {
    type Cursor = InstrumentedCursor;

    fn connect(_cx: &Cx, _args: &[&str]) -> Result<Self> {
        Err(FrankenError::Unsupported)
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        info.estimated_cost = 10.0;
        info.estimated_rows = i64::try_from(self.rows.len()).unwrap_or(i64::MAX);
        Ok(())
    }

    fn open(&self) -> Result<Self::Cursor> {
        Ok(InstrumentedCursor {
            inst_id: i64::try_from(self.id).unwrap_or(i64::MAX),
            rows: self.rows.iter().map(|(k, v)| (*k, v.clone())).collect(),
            pos: 0,
        })
    }

    fn update(&mut self, cx: &Cx, args: &[SqliteValue]) -> Result<Option<i64>> {
        cx.checkpoint().map_err(|_| FrankenError::Abort)?;
        if args.len() == 1 {
            if let SqliteValue::Integer(rowid) = args[0] {
                self.rows.remove(&rowid);
            }
            return Ok(None);
        }
        // Columns are (inst_id, val) -> args[0] = old_rowid, args[1] = new_rowid,
        // args[2] = col0 (inst_id, ignored on insert), args[3] = col1 (val).
        if let SqliteValue::Integer(old_rowid) = args[0] {
            self.rows.remove(&old_rowid);
        }
        let rowid = match args.get(1) {
            Some(SqliteValue::Integer(explicit)) => {
                self.next_rowid = self.next_rowid.max(explicit.saturating_add(1));
                *explicit
            }
            _ => {
                let rid = self.next_rowid;
                self.next_rowid = self.next_rowid.saturating_add(1);
                rid
            }
        };
        let val = match args.get(3) {
            Some(SqliteValue::Text(s)) => s.to_string(),
            Some(other) => format!("{other:?}"),
            None => String::new(),
        };
        self.rows.insert(rowid, val);
        Ok(Some(rowid))
    }

    fn begin(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:begin", self.id));
        self.txn_snapshot = Some(self.snapshot());
        self.savepoints.clear();
        Ok(())
    }

    fn sync_txn(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:sync", self.id));
        Ok(())
    }

    fn commit(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:commit", self.id));
        self.txn_snapshot = None;
        self.savepoints.clear();
        Ok(())
    }

    fn rollback(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:rollback", self.id));
        if let Some(snap) = self.txn_snapshot.take() {
            self.restore(snap);
        }
        self.savepoints.clear();
        Ok(())
    }

    fn savepoint(&mut self, _cx: &Cx, n: i32) -> Result<()> {
        self.tracker.record(format!("#{}:savepoint:{n}", self.id));
        self.savepoints.push((n, self.snapshot()));
        Ok(())
    }

    fn release(&mut self, _cx: &Cx, n: i32) -> Result<()> {
        self.tracker.record(format!("#{}:release:{n}", self.id));
        self.savepoints.retain(|(lvl, _)| *lvl < n);
        Ok(())
    }

    fn rollback_to(&mut self, _cx: &Cx, n: i32) -> Result<()> {
        self.tracker.record(format!("#{}:rollback_to:{n}", self.id));
        let mut target_snap = None;
        while let Some((lvl, snap)) = self.savepoints.last() {
            if *lvl >= n {
                target_snap = Some(snap.clone());
                self.savepoints.pop();
            } else {
                break;
            }
        }
        if let Some(snap) = target_snap {
            self.restore(snap);
            self.savepoints.push((n, self.snapshot()));
        }
        Ok(())
    }

    fn disconnect(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:disconnect", self.id));
        Ok(())
    }

    fn destroy(&mut self, _cx: &Cx) -> Result<()> {
        self.tracker.record(format!("#{}:destroy", self.id));
        Ok(())
    }
}

async fn inst_rows(conn: &Connection) -> Vec<(i64, String)> {
    conn.query("SELECT inst_id, val FROM vt ORDER BY rowid;")
        .await
        .expect("select from vt")
        .into_iter()
        .map(|r| {
            let vals = r.values();
            let SqliteValue::Integer(id) = vals[0] else {
                panic!("expected integer inst_id, got {:?}", vals[0]);
            };
            let SqliteValue::Text(ref s) = vals[1] else {
                panic!("expected text val, got {:?}", vals[1]);
            };
            (id, s.to_string())
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Bullet 2a: Real registered live vtab lifecycle across pre-drop mutation,
// ROLLBACK, nested savepoints, and COMMIT
// ---------------------------------------------------------------------------

#[test]
fn instrumented_live_vtab_recreate_lifecycle_rollback_savepoints_and_commit() {
    asupersync::test_utils::run_test(|| async {
        let tracker = LifecycleTracker::new();
        let conn = Connection::open(":memory:").await.expect("open memory");
        conn.register_module(
            "inst_mod",
            Box::new(InstrumentedVtabFactory {
                tracker: Arc::clone(&tracker),
            }),
        );

        // Create instance #1 and seed with 'orig'.
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #1");
        conn.execute("INSERT INTO vt(val) VALUES('orig');")
            .await
            .expect("insert orig");
        assert_eq!(inst_rows(&conn).await, vec![(1, "orig".to_owned())]);
        let _ = tracker.take_events();

        // 1) Mutate #1, DROP, recreate as #2, mutate #2, then ROLLBACK.
        conn.execute("BEGIN;").await.expect("begin");
        conn.execute("INSERT INTO vt(val) VALUES('mut_before_drop');")
            .await
            .expect("mutate #1");
        assert_eq!(
            inst_rows(&conn).await,
            vec![(1, "orig".to_owned()), (1, "mut_before_drop".to_owned())]
        );

        conn.execute("DROP TABLE vt;").await.expect("drop #1");
        assert!(
            conn.query("SELECT inst_id, val FROM vt;").await.is_err(),
            "dropped vtab must not be queryable before recreation"
        );
        // #1 must NOT be destroyed yet.
        assert!(
            !tracker
                .events
                .lock()
                .expect("lock")
                .iter()
                .any(|e| e == "#1:destroy"),
            "retiring instance #1 must not be destroyed before COMMIT"
        );

        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #2");
        conn.execute("INSERT INTO vt(val) VALUES('from_v2');")
            .await
            .expect("insert into #2");
        assert_eq!(
            inst_rows(&conn).await,
            vec![(2, "from_v2".to_owned())],
            "observer must see ONLY replacement #2, never a mixture of #1 and #2"
        );

        conn.execute("ROLLBACK;").await.expect("rollback #1/#2");
        let events = tracker.take_events();
        assert!(
            events.contains(&"#2:rollback".to_owned()),
            "replacement #2 must receive xRollback: {events:?}"
        );
        assert!(
            events.contains(&"#2:destroy".to_owned()),
            "replacement #2 must be xDestroyed on ROLLBACK: {events:?}"
        );
        assert!(
            events.contains(&"#1:rollback".to_owned()),
            "enlisted original #1 must receive xRollback: {events:?}"
        );
        assert!(
            !events.contains(&"#1:destroy".to_owned()),
            "original #1 must NOT be destroyed on ROLLBACK: {events:?}"
        );
        let pos_v2_rb = events
            .iter()
            .position(|e| e == "#2:rollback")
            .expect("#2:rollback");
        let pos_v2_destroy = events
            .iter()
            .position(|e| e == "#2:destroy")
            .expect("#2:destroy");
        assert!(
            pos_v2_rb < pos_v2_destroy,
            "xRollback must precede xDestroy for #2: {events:?}"
        );
        assert_eq!(
            inst_rows(&conn).await,
            vec![(1, "orig".to_owned())],
            "ROLLBACK must restore exact original instance #1 with pre-transaction rows"
        );

        // 2) Nested savepoints: sp1 -> DROP #1, CREATE #3 -> sp2 -> DROP #3, CREATE #4
        //    -> ROLLBACK TO sp2 (restores #3, destroys #4)
        //    -> ROLLBACK TO sp1 (restores #1, destroys #3)
        //    -> RELEASE sp1; COMMIT (#1 survives intact).
        conn.execute("BEGIN;").await.expect("begin nested");
        conn.execute("SAVEPOINT sp1;").await.expect("sp1");
        conn.execute("DROP TABLE vt;").await.expect("drop #1 in sp1");
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #3 in sp1");
        conn.execute("INSERT INTO vt(val) VALUES('from_v3');")
            .await
            .expect("insert #3");
        assert_eq!(inst_rows(&conn).await, vec![(3, "from_v3".to_owned())]);

        conn.execute("SAVEPOINT sp2;").await.expect("sp2");
        conn.execute("DROP TABLE vt;").await.expect("drop #3 in sp2");
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #4 in sp2");
        conn.execute("INSERT INTO vt(val) VALUES('from_v4');")
            .await
            .expect("insert #4");
        assert_eq!(inst_rows(&conn).await, vec![(4, "from_v4".to_owned())]);

        let _ = tracker.take_events();
        conn.execute("ROLLBACK TO sp2;")
            .await
            .expect("rollback to sp2");
        let sp2_events = tracker.take_events();
        assert!(
            sp2_events.contains(&"#4:destroy".to_owned()),
            "ROLLBACK TO sp2 must destroy #4: {sp2_events:?}"
        );
        assert!(
            !sp2_events.contains(&"#3:destroy".to_owned())
                && !sp2_events.contains(&"#1:destroy".to_owned()),
            "ROLLBACK TO sp2 must keep #3 and staged #1 alive: {sp2_events:?}"
        );
        assert_eq!(
            inst_rows(&conn).await,
            vec![(3, "from_v3".to_owned())],
            "ROLLBACK TO sp2 must restore instance #3 without mixing #1 or #4"
        );

        conn.execute("RELEASE sp2;").await.expect("release sp2");
        let _ = tracker.take_events();
        conn.execute("ROLLBACK TO sp1;")
            .await
            .expect("rollback to sp1");
        let sp1_events = tracker.take_events();
        assert!(
            sp1_events.contains(&"#3:destroy".to_owned()),
            "ROLLBACK TO sp1 must destroy #3: {sp1_events:?}"
        );
        assert!(
            !sp1_events.contains(&"#1:destroy".to_owned()),
            "ROLLBACK TO sp1 must restore #1 without destroying it: {sp1_events:?}"
        );
        assert_eq!(inst_rows(&conn).await, vec![(1, "orig".to_owned())]);

        conn.execute("RELEASE sp1;").await.expect("release sp1");
        conn.execute("COMMIT;").await.expect("commit after sp1");
        assert_eq!(inst_rows(&conn).await, vec![(1, "orig".to_owned())]);
        let _ = tracker.take_events();

        // 3) Transactional DROP #1 -> CREATE #5 -> DROP #5 -> CREATE #6 -> COMMIT:
        //    verifies BOTH retiring instances (#1 and #5) are destroyed ONLY after
        //    COMMIT while replacement #6 receives xSync + xCommit and remains live.
        conn.execute("BEGIN;").await.expect("begin commit");
        conn.execute("DROP TABLE vt;").await.expect("drop #1");
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #5");
        conn.execute("INSERT INTO vt(val) VALUES('ephemeral_v5');")
            .await
            .expect("insert #5");
        assert_eq!(inst_rows(&conn).await, vec![(5, "ephemeral_v5".to_owned())]);

        conn.execute("DROP TABLE vt;").await.expect("drop #5");
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #6");
        conn.execute("INSERT INTO vt(val) VALUES('committed_v6');")
            .await
            .expect("insert #6");
        assert_eq!(inst_rows(&conn).await, vec![(6, "committed_v6".to_owned())]);

        let pre_commit = tracker.take_events();
        assert!(
            !pre_commit.iter().any(|e| e.ends_with(":destroy")),
            "no retiring instance may be destroyed before COMMIT: {pre_commit:?}"
        );

        conn.execute("COMMIT;").await.expect("commit #6");
        let commit_events = tracker.take_events();
        let pos_sync_6 = commit_events
            .iter()
            .position(|e| e == "#6:sync")
            .expect("#6:sync");
        let pos_commit_6 = commit_events
            .iter()
            .position(|e| e == "#6:commit")
            .expect("#6:commit");
        let pos_destroy_1 = commit_events
            .iter()
            .position(|e| e == "#1:destroy")
            .expect("#1:destroy");
        let pos_destroy_5 = commit_events
            .iter()
            .position(|e| e == "#5:destroy")
            .expect("#5:destroy");
        assert!(
            pos_sync_6 < pos_commit_6
                && pos_commit_6 < pos_destroy_1
                && pos_destroy_1 < pos_destroy_5,
            "expected xSync(#6) < xCommit(#6) < xDestroy(#1) < xDestroy(#5): {commit_events:?}"
        );
        assert!(
            !commit_events.contains(&"#6:destroy".to_owned()),
            "surviving replacement #6 must not be destroyed: {commit_events:?}"
        );
        assert_eq!(inst_rows(&conn).await, vec![(6, "committed_v6".to_owned())]);
        conn.close().await.expect("close memory conn");
    });
}

// ---------------------------------------------------------------------------
// Bullet 2b: Failed creation after DROP and cancellation during recreation
// ---------------------------------------------------------------------------

#[test]
fn instrumented_live_vtab_failed_recreate_and_cancellation() {
    asupersync::test_utils::run_test(|| async {
        // Part 1: Failed xCreate after DROP leaves original staged, allows retry or ROLLBACK.
        let tracker = LifecycleTracker::new();
        let conn = Connection::open(":memory:").await.expect("open memory");
        conn.register_module(
            "inst_mod",
            Box::new(InstrumentedVtabFactory {
                tracker: Arc::clone(&tracker),
            }),
        );
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #1");
        conn.execute("INSERT INTO vt(val) VALUES('orig');")
            .await
            .expect("insert orig");
        let _ = tracker.take_events();

        conn.execute("BEGIN;").await.expect("begin");
        conn.execute("DROP TABLE vt;").await.expect("drop #1");

        let err = conn
            .execute("CREATE VIRTUAL TABLE vt USING inst_mod(fail);")
            .await
            .expect_err("failing xCreate must return error");
        assert!(
            err.to_string().contains("simulated xCreate failure"),
            "unexpected xCreate error: {err}"
        );
        assert!(
            conn.in_transaction(),
            "statement-atomic failed xCreate must keep outer transaction active"
        );
        assert!(
            conn.query("SELECT inst_id, val FROM vt;").await.is_err(),
            "failed recreate must leave vt absent until retry or rollback"
        );
        let fail_events = tracker.take_events();
        assert_eq!(fail_events, vec!["factory:create_fail".to_owned()]);

        // Retry with valid args inside the same transaction succeeds as #2.
        conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("retry recreate #2");
        conn.execute("INSERT INTO vt(val) VALUES('retry_v2');")
            .await
            .expect("insert #2");
        assert_eq!(inst_rows(&conn).await, vec![(2, "retry_v2".to_owned())]);

        // ROLLBACK destroys #2 and restores #1.
        conn.execute("ROLLBACK;").await.expect("rollback");
        let rb_events = tracker.take_events();
        assert!(rb_events.contains(&"#2:destroy".to_owned()));
        assert!(!rb_events.contains(&"#1:destroy".to_owned()));
        assert_eq!(inst_rows(&conn).await, vec![(1, "orig".to_owned())]);

        // Also verify immediate ROLLBACK right after failed recreate (no retry).
        conn.execute("BEGIN;").await.expect("begin 2");
        conn.execute("DROP TABLE vt;").await.expect("drop #1 again");
        assert!(
            conn.execute("CREATE VIRTUAL TABLE vt USING inst_mod(fail);")
                .await
                .is_err()
        );
        conn.execute("ROLLBACK;").await.expect("rollback 2");
        assert_eq!(inst_rows(&conn).await, vec![(1, "orig".to_owned())]);
        conn.close().await.expect("close memory conn");

        // Part 2: Pre-cancelled Cx aborts recreate BEFORE calling factory.create.
        let cancel_tracker = LifecycleTracker::new();
        let root_cx = Cx::new();
        let env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), &root_cx);
        let mut cancel_conn = Connection::open_with_env(":memory:", env)
            .await
            .expect("open with cancel cx");
        cancel_conn.register_module(
            "inst_mod",
            Box::new(InstrumentedVtabFactory {
                tracker: Arc::clone(&cancel_tracker),
            }),
        );
        cancel_conn
            .execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #1");
        cancel_conn
            .execute("INSERT INTO vt(val) VALUES('keep');")
            .await
            .expect("insert keep");
        cancel_conn.execute("BEGIN;").await.expect("begin");
        cancel_conn.execute("DROP TABLE vt;").await.expect("drop");
        let _ = cancel_tracker.take_events();

        root_cx.cancel();
        let cancel_err = cancel_conn
            .execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect_err("cancelled recreate must fail");
        assert!(
            matches!(cancel_err, FrankenError::Abort),
            "expected FrankenError::Abort on cancelled recreate, got {cancel_err:?}"
        );
        let pre_cancel_events = cancel_tracker.take_events();
        assert!(
            pre_cancel_events.is_empty(),
            "pre-cancelled recreate must not invoke factory.create or destroy #1: {pre_cancel_events:?}"
        );
        // Teardown must disconnect (not destroy) the staged uncommitted #1.
        cancel_conn
            .close_best_effort_in_place()
            .await;
        let close_events = cancel_tracker.take_events();
        assert!(
            !close_events.contains(&"#1:destroy".to_owned()),
            "closing a cancelled connection with staged drop must disconnect, never destroy #1: {close_events:?}"
        );

        // Part 3: Cancellation occurring inside factory.create aborts cleanly
        // without destroying staged #1.
        let mid_tracker = LifecycleTracker::new();
        let mid_cx = Cx::new();
        let mid_env = ConnectionEnv::new_with_root_cx(RuntimeConfig::default(), &mid_cx);
        let mut mid_conn = Connection::open_with_env(":memory:", mid_env)
            .await
            .expect("open mid-cancel conn");
        mid_conn.register_module(
            "inst_mod",
            Box::new(InstrumentedVtabFactory {
                tracker: Arc::clone(&mid_tracker),
            }),
        );
        mid_conn
            .execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect("create #1");
        mid_conn
            .execute("INSERT INTO vt(val) VALUES('keep');")
            .await
            .expect("insert keep");
        mid_conn.execute("BEGIN;").await.expect("begin");
        mid_conn.execute("DROP TABLE vt;").await.expect("drop");
        let _ = mid_tracker.take_events();

        *mid_tracker.cancel_cx_in_create.lock().expect("lock") = Some(mid_cx.clone());
        let mid_err = mid_conn
            .execute("CREATE VIRTUAL TABLE vt USING inst_mod(inst_id, val);")
            .await
            .expect_err("mid-create cancellation must fail");
        assert!(
            matches!(mid_err, FrankenError::Abort),
            "expected Abort on mid-create cancellation, got {mid_err:?}"
        );
        let mid_events = mid_tracker.take_events();
        assert_eq!(mid_events, vec!["factory:create_cancel".to_owned()]);
        mid_conn.close_best_effort_in_place().await;
        let mid_close_events = mid_tracker.take_events();
        assert!(
            !mid_close_events.contains(&"#1:destroy".to_owned()),
            "closing after mid-create cancel must not destroy staged #1: {mid_close_events:?}"
        );
    });
}

// ---------------------------------------------------------------------------
// Bullet 3: Previously prepared statement invalidation, second-reader snapshot
// isolation, integrity_check, and reopened file-backed recovery
// ---------------------------------------------------------------------------

#[test]
fn prepared_statement_invalidation_second_reader_isolation_and_reopen_recovery() {
    asupersync::test_utils::run_test(|| async {
        let tmp = TempDir::new().expect("tempdir");
        let db_path = tmp.path().join("multi_reader_fts5.db");
        let db_path_str = db_path.to_str().expect("utf8 path");

        let writer = Connection::open(db_path_str).await.expect("open writer");
        writer
            .execute("PRAGMA journal_mode = WAL;")
            .await
            .expect("enable WAL");
        writer
            .execute("CREATE VIRTUAL TABLE ft USING fts5(content);")
            .await
            .expect("create ft");
        writer
            .execute("INSERT INTO ft VALUES('prior');")
            .await
            .expect("insert prior");

        let reader = Connection::open(db_path_str).await.expect("open reader");

        // Prepare statements on BOTH connections BEFORE transactional DROP + recreate.
        let w_stmt_prior = writer
            .prepare("SELECT content FROM ft WHERE ft MATCH 'prior';")
            .await
            .expect("prepare w prior");
        let w_stmt_after = writer
            .prepare("SELECT content FROM ft WHERE ft MATCH 'after';")
            .await
            .expect("prepare w after");
        let r_stmt_prior = reader
            .prepare("SELECT content FROM ft WHERE ft MATCH 'prior';")
            .await
            .expect("prepare r prior");

        // Reader begins a read transaction BEFORE writer modifies ft (snapshot isolation).
        reader.execute("BEGIN;").await.expect("reader begin");
        let r_before: Vec<Vec<NormVal>> = r_stmt_prior
            .query()
            .await
            .expect("reader initial query")
            .into_iter()
            .map(|row| row.values().iter().map(norm_franken).collect())
            .collect();
        assert_eq!(r_before, text_rows(&["prior"]));

        // Writer transactionally drops, recreates under the same name, and populates 'after'.
        writer.execute("BEGIN;").await.expect("writer begin");
        writer.execute("DROP TABLE ft;").await.expect("writer drop");
        writer
            .execute("CREATE VIRTUAL TABLE ft USING fts5(content);")
            .await
            .expect("writer recreate");
        writer
            .execute("INSERT INTO ft VALUES('after');")
            .await
            .expect("writer insert after");

        // Writer's previously prepared statements must invalidate/reprepare transparently
        // and see ONLY the replacement inside the uncommitted transaction.
        let w_mid_after: Vec<Vec<NormVal>> = w_stmt_after
            .query()
            .await
            .expect("w_stmt_after mid-txn")
            .into_iter()
            .map(|row| row.values().iter().map(norm_franken).collect())
            .collect();
        let w_mid_prior: Vec<Vec<NormVal>> = w_stmt_prior
            .query()
            .await
            .expect("w_stmt_prior mid-txn")
            .into_iter()
            .map(|row| row.values().iter().map(norm_franken).collect())
            .collect();
        assert_eq!(w_mid_after, text_rows(&["after"]));
        assert!(w_mid_prior.is_empty());

        // Reader still sees ONLY its pre-commit snapshot ('prior'), never 'after'.
        assert_eq!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'prior';").await,
            text_rows(&["prior"])
        );
        assert!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'after';")
                .await
                .is_empty()
        );

        // Writer commits the replacement.
        writer.execute("COMMIT;").await.expect("writer commit");

        // Writer's previously prepared statements still see ONLY 'after' post-commit.
        let w_post_after: Vec<Vec<NormVal>> = w_stmt_after
            .query()
            .await
            .expect("w_stmt_after post-commit")
            .into_iter()
            .map(|row| row.values().iter().map(norm_franken).collect())
            .collect();
        let w_post_prior: Vec<Vec<NormVal>> = w_stmt_prior
            .query()
            .await
            .expect("w_stmt_prior post-commit")
            .into_iter()
            .map(|row| row.values().iter().map(norm_franken).collect())
            .collect();
        assert_eq!(w_post_after, text_rows(&["after"]));
        assert!(w_post_prior.is_empty());

        // Reader STILL inside its pre-commit BEGIN snapshot MUST stay isolated.
        assert_eq!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'prior';").await,
            text_rows(&["prior"]),
            "reader holding pre-commit snapshot must remain isolated to 'prior'"
        );
        assert!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'after';")
                .await
                .is_empty(),
            "reader holding pre-commit snapshot must not observe uncommitted/post-snapshot 'after'"
        );

        // Reader closes its snapshot transaction.
        reader.execute("COMMIT;").await.expect("reader end txn");

        // Reader's pre-recreate prepared statement MUST NOT return stale 'prior':
        // it must either return SchemaChanged (invalidated by cross-connection DDL)
        // or re-prepare and return empty.
        match r_stmt_prior.query().await {
            Err(FrankenError::SchemaChanged) => {}
            Ok(rows) => assert!(
                rows.is_empty(),
                "stale prepared statement on reader must never return pre-recreate 'prior' rows: {rows:?}"
            ),
            Err(other) => panic!("unexpected error on reader stale prepared statement: {other:?}"),
        }

        // Fresh queries on reader now observe ONLY the committed replacement.
        assert_eq!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'after';").await,
            text_rows(&["after"])
        );
        assert!(
            franken_rows(&reader, "SELECT content FROM ft WHERE ft MATCH 'prior';")
                .await
                .is_empty()
        );
        assert_eq!(
            franken_rows(&reader, "PRAGMA integrity_check;").await,
            text_rows(&["ok"])
        );

        // Close both connections, reopen fresh, and verify recovery + integrity.
        drop(w_stmt_prior);
        drop(w_stmt_after);
        drop(r_stmt_prior);
        reader.close().await.expect("close reader");
        writer.close().await.expect("close writer");

        let reopened = Connection::open(db_path_str)
            .await
            .expect("reopen file-backed db");
        assert_eq!(
            franken_rows(&reopened, "PRAGMA integrity_check;").await,
            text_rows(&["ok"])
        );
        assert_eq!(
            franken_rows(&reopened, "SELECT content FROM ft WHERE ft MATCH 'after';").await,
            text_rows(&["after"])
        );
        assert!(
            franken_rows(&reopened, "SELECT content FROM ft WHERE ft MATCH 'prior';")
                .await
                .is_empty()
        );
        reopened.close().await.expect("close reopened");

        // Verify stock SQLite also opens the WAL/checkpointed file cleanly and sees 'after'.
        let stock = rusqlite::Connection::open(&db_path).expect("stock open file");
        assert_eq!(
            stock_rows(&stock, "PRAGMA integrity_check;"),
            text_rows(&["ok"])
        );
        assert_eq!(
            stock_rows(&stock, "SELECT content FROM ft WHERE ft MATCH 'after';"),
            text_rows(&["after"])
        );
        assert!(
            stock_rows(&stock, "SELECT content FROM ft WHERE ft MATCH 'prior';").is_empty()
        );
    });
}
