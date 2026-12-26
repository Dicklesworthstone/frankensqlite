//! Telling a connection's owner what happens to its rows and transactions
//! (bd-aoopz): the hooks of `sqlite3_update_hook`, `sqlite3_commit_hook` and
//! `sqlite3_rollback_hook`.
//!
//! The engine reports each row that a program changes ([`RowObserver`]).
//! While someone is listening, every row therefore has to go through a
//! program: the lanes that write a row to the B-tree themselves stand back,
//! see [`Connection::rows_are_watched`]. Until the first hook is set, or the
//! first BLOB handle opened, there is no [`RowEvents`], and a statement pays
//! for one load.
//!
//! A commit hook can refuse a commit, and then everything has to be put back,
//! in TEMP and attached databases too. ROLLBACK does that. So while a commit
//! or a rollback hook is set, a statement that writes in autocommit runs in a
//! transaction of its own ([`Connection::begin_statement_transaction`]), which
//! COMMIT's and ROLLBACK's code ends. The hooks are called there and nowhere
//! else.
#[allow(clippy::wildcard_imports)]
use super::*;

use super::blob_io::OpenBlobs;
use fsqlite_vdbe::engine::{RowChange, RowObserver};
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{PoisonError, TryLockError};

/// What happened to the row an update hook is told of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RowAction {
    Insert,
    Update,
    Delete,
}

type UpdateCallback = Box<dyn FnMut(RowAction, &str, &str, i64) + Send>;
type CommitCallback = Box<dyn FnMut() -> bool + Send>;
type RollbackCallback = Box<dyn FnMut() + Send>;

/// Where a hook is kept. To call it, take the inner `Arc` out first: no lock
/// but the callback's own may be held while the caller's code runs.
type Slot<T> = Mutex<Option<Arc<Mutex<T>>>>;

/// Put `callback` into `slot`. The one it replaces, whose destructor is the
/// caller's code, is dropped with no lock held.
fn replace_hook<T>(slot: &Slot<T>, callback: Option<T>) {
    let callback = callback.map(|callback| Arc::new(Mutex::new(callback)));
    let previous = std::mem::replace(&mut *lock(slot), callback);
    drop(previous);
}

/// Call the hook in `slot`, if there is one. As in rusqlite, a panic ends the
/// call and not the statement, which could not put its transaction back.
fn call_hook<T, R>(slot: &Slot<T>, call: impl FnOnce(&mut T) -> R) -> Option<R> {
    let hook = lock(slot).clone()?;
    let mut callback = match hook.try_lock() {
        Ok(callback) => callback,
        Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
        // The callback itself used the connection, which SQLite forbids.
        Err(TryLockError::WouldBlock) => return None,
    };
    catch_unwind(AssertUnwindSafe(|| call(&mut callback))).ok()
}

/// The commit and the rollback hook of a connection. An attached database's
/// connection has none, since it commits as a part of the one it belongs to.
#[derive(Default)]
pub(super) struct TransactionHooks {
    commit: Slot<CommitCallback>,
    rollback: Slot<RollbackCallback>,
    /// Whether either is set, to be read without the locks.
    any: Cell<bool>,
    /// A prepared statement is at work in a transaction of its own.
    running: Cell<bool>,
}

/// `SQLITE_CONSTRAINT_COMMITHOOK`: `SQLITE_CONSTRAINT` (19) and 2 << 8.
const COMMIT_REFUSED: i32 = 531;

/// What a connection and the connections of its attached databases share.
#[derive(Default)]
struct Listeners {
    update_hook: Slot<UpdateCallback>,
    /// Whether `update_hook` holds one, to be read without the lock.
    watching: AtomicBool,
    /// Above zero while the connection writes rows on its own account.
    muted: AtomicUsize,
    /// These end when their rows change.
    blobs: Arc<OpenBlobs>,
}

pub(super) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A table that has rowids, by the names a hook is told.
struct WatchedTable {
    name: String,
    temp: bool,
}

/// The tables behind the root pages that the engine reports.
#[derive(Default)]
struct WatchedTables {
    /// The [`Connection::catalog_version`] these were read at.
    catalog_version: Option<u64>,
    by_root_page: HashMap<i32, Arc<WatchedTable>>,
}

/// Passes the row changes of one connection's programs on.
pub(super) struct RowEvents {
    listeners: Arc<Listeners>,
    /// The name of the connection's own database: `main`, or the one that the
    /// ATTACH gave it.
    database: String,
    tables: Mutex<WatchedTables>,
}

impl fmt::Debug for RowEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowEvents")
            .field("database", &self.database)
            .finish_non_exhaustive()
    }
}

impl RowEvents {
    fn new(database: String, listeners: Arc<Listeners>) -> Arc<Self> {
        Arc::new(Self {
            listeners,
            database,
            tables: Mutex::default(),
        })
    }

    pub(super) fn blobs(&self) -> &Arc<OpenBlobs> {
        &self.listeners.blobs
    }

    fn learn_tables(&self, conn: &Connection) {
        let version = conn.catalog_version();
        let mut tables = lock(&self.tables);
        if tables.catalog_version == Some(version) {
            return;
        }
        let temp_names = conn.temp_table_names.borrow();
        let schema = conn.schema.borrow();
        let shadowed = conn.shadowed_main_tables.borrow();
        let own = schema.iter().filter_map(|table| {
            let temp = temp_names.contains(&table.name.to_ascii_lowercase());
            // A statement's own table, such as a materialized subquery, lives
            // beside the TEMP tables but is not one.
            (temp || !conn.is_memdb_only_root_page(table.root_page)).then_some((table, temp))
        });
        // A main table behind a TEMP table of its name is written all the same.
        let hidden = shadowed.values().map(|table| (table, false));
        tables.by_root_page = own
            .chain(hidden)
            .filter(|(table, _)| !table.declared_without_rowid())
            .map(|(table, temp)| {
                let name = table.name.clone();
                (table.root_page, Arc::new(WatchedTable { name, temp }))
            })
            .collect();
        tables.catalog_version = Some(version);
    }
}

impl RowObserver for RowEvents {
    fn row_changed(&self, change: RowChange) {
        self.blobs().row_changed(self, change);
        let (action, root_page, rowid) = match change {
            RowChange::Insert { root_page, rowid } => (RowAction::Insert, root_page, rowid),
            RowChange::Update {
                root_page, rowid, ..
            } => (RowAction::Update, root_page, rowid),
            RowChange::Delete { root_page, rowid } => (RowAction::Delete, root_page, rowid),
            // SQLite's hook is told of neither.
            RowChange::Replace { .. } | RowChange::Clear { .. } => return,
        };
        if self.listeners.muted.load(AtomicOrdering::Relaxed) > 0 {
            return;
        }
        let table = lock(&self.tables).by_root_page.get(&root_page).cloned();
        if let Some(table) = table {
            let database = if table.temp { "temp" } else { &self.database };
            call_hook(&self.listeners.update_hook, |hook| {
                hook(action, database, &table.name, rowid);
            });
        }
    }
}

/// While it lives, the rows its connection writes are nobody's business.
pub(super) struct UnreportedRows(Arc<Listeners>);

impl Drop for UnreportedRows {
    fn drop(&mut self) {
        self.0.muted.fetch_sub(1, AtomicOrdering::Relaxed);
    }
}

impl Connection {
    /// Call `hook` for each row that a statement inserts, updates or deletes,
    /// with the names of its database and table and with its rowid, which for
    /// an UPDATE is the new one. `None` removes the hook.
    ///
    /// It is called while the statement runs, so before the change commits,
    /// and also if the statement fails later on. The hook must not use this
    /// connection. As in SQLite it is not told of rows in a `WITHOUT ROWID`
    /// table, of rows that a REPLACE pushes out, or of a `DELETE` without a
    /// WHERE clause, which empties the table in one step unless a trigger or a
    /// foreign key needs its rows. Unlike SQLite's, it is not told of the rows
    /// that a virtual table writes to its shadow tables, and it is told of a
    /// single row whose INSERT a foreign key then refuses.
    pub fn set_update_hook(&self, hook: Option<UpdateCallback>) {
        if hook.is_none() && self.row_events.get().is_none() {
            return;
        }
        let listeners = &self.row_events().listeners;
        listeners
            .watching
            .store(hook.is_some(), AtomicOrdering::Relaxed);
        replace_hook(&listeners.update_hook, hook);
    }

    /// Ask `hook` each time a transaction that writes is about to commit, a
    /// statement's own in autocommit included. If it returns `true`, the
    /// transaction is rolled back instead, and the COMMIT or the statement
    /// fails with `SQLITE_CONSTRAINT_COMMITHOOK`. `None` removes the hook.
    ///
    /// As in SQLite a transaction counts as writing from its first `INSERT`,
    /// `UPDATE` or `DELETE`, even if that finds no row to change, and a
    /// `BEGIN IMMEDIATE` does so at once. The hook must not use this
    /// connection. Unlike SQLite's, it is not asked when
    /// `PRAGMA journal_mode` or `PRAGMA auto_vacuum` rewrites the file's
    /// header. A transaction that has to be repeated, because another
    /// connection's commit came first, asks and tells its hooks for each try.
    pub fn set_commit_hook(&self, hook: Option<CommitCallback>) {
        replace_hook(&self.transaction_hooks.commit, hook);
        self.note_transaction_hooks();
    }

    /// Call `hook` each time a transaction has been rolled back: by a
    /// `ROLLBACK`, by a commit hook, by a statement that fails in autocommit
    /// after it began to write, or because the connection is closed. It is
    /// not told of `ROLLBACK TO`. `None` removes the hook, which must not use
    /// this connection.
    pub fn set_rollback_hook(&self, hook: Option<RollbackCallback>) {
        replace_hook(&self.transaction_hooks.rollback, hook);
        self.note_transaction_hooks();
    }

    fn note_transaction_hooks(&self) {
        let hooks = &self.transaction_hooks;
        let any = lock(&hooks.commit).is_some() || lock(&hooks.rollback).is_some();
        hooks.any.set(any);
    }

    /// Whether a commit or a rollback hook is set.
    #[inline]
    pub(super) fn has_transaction_hooks(&self) -> bool {
        self.transaction_hooks.any.get()
    }

    /// Open a transaction for a single statement that writes in autocommit,
    /// so that whatever it does can still be put back when the commit hook
    /// refuses it. For everybody else the connection remains in autocommit.
    pub(super) async fn begin_statement_transaction(
        &self,
        mode: TransactionMode,
        cx: &Cx,
    ) -> Result<()> {
        let mode = if mode == TransactionMode::Concurrent {
            fsqlite_ast::TransactionMode::Concurrent
        } else {
            fsqlite_ast::TransactionMode::Immediate
        };
        let begin = fsqlite_ast::BeginStatement { mode: Some(mode) };
        self.execute_begin(begin).await?;
        self.transaction_numbers.note_statement();
        // As before any statement in a transaction, but not when it is there
        // to repair the schema.
        if !self.pragma_state.borrow().writable_schema
            && let Err(error) = self.refresh_memdb_from_active_txn_if_dirty(cx).await
        {
            self.roll_back_hidden_transaction(cx).await?;
            return Err(error);
        }
        Ok(())
    }

    /// Keep [`Self::statement_transaction_is_abandoned`] from ending the
    /// transaction of a prepared statement while the guard lives. For any
    /// other statement the depth of the dispatcher does that.
    pub(super) fn note_running_prepared_dml(&self) -> Option<BoolCellRestoreGuard<'_>> {
        self.has_transaction_hooks()
            .then(|| BoolCellRestoreGuard::new(&self.transaction_hooks.running, true))
    }

    /// Whether a statement's own transaction is open although the statement
    /// is gone: the caller dropped its future.
    pub(super) fn statement_transaction_is_abandoned(&self) -> bool {
        self.in_statement_transaction()
            && self.statement_exec_depth.get() == 0
            && !self.transaction_hooks.running.get()
    }

    /// End the transaction of [`Self::begin_statement_transaction`].
    pub(super) async fn end_statement_transaction(&self, commit: bool, cx: &Cx) -> Result<()> {
        if commit {
            self.commit_hidden_transaction(cx).await
        } else {
            self.roll_back_hidden_transaction(cx).await
        }
    }

    /// Commit a transaction that nobody but this module or a BLOB handle knows
    /// of. If that fails there is no one to try again, so it is rolled back.
    pub(super) async fn commit_hidden_transaction(&self, cx: &Cx) -> Result<()> {
        let committed = boxed_future(|| self.execute_commit_with_attached_participants(cx)).await;
        if committed.is_err()
            && self.in_transaction.get()
            && let Err(error) = self.roll_back_hidden_transaction(cx).await
        {
            tracing::warn!(%error, "rolling back after a refused commit failed");
        }
        committed
    }

    async fn roll_back_hidden_transaction(&self, cx: &Cx) -> Result<()> {
        let everything = fsqlite_ast::RollbackStatement { to_savepoint: None };
        let ended = boxed_future(|| self.execute_rollback_with_cx(cx, &everything)).await;
        if ended.is_err() && self.in_transaction.get() {
            // The next statement has to do it.
            self.mark_transaction_cleanup_required();
        }
        ended
    }

    /// Note that SQLite would have a write transaction by now.
    #[inline]
    pub(super) fn note_transaction_write(&self) {
        self.transaction_numbers.note_write();
    }

    /// Note what `statement` did to the open transaction, now that it has
    /// ended with `result`. `catalog_before` is the [`Self::catalog_version`]
    /// from before a statement that changes the schema of TEMP, whose tables
    /// no pager transaction knows of.
    pub(super) fn note_statement_writes(
        &self,
        statement: &Statement,
        catalog_before: Option<u64>,
        result: &Result<Vec<Row>>,
    ) {
        let writes = match (statement, result) {
            (Statement::Select(_), _) => false,
            // SQLite finds most faults of a statement before it writes. A
            // constraint is only checked while it does.
            (_, Err(error)) => error.extended_error_code() & 0xFF == 19,
            (
                Statement::Insert(_)
                | Statement::Update(_)
                | Statement::Delete(_)
                | Statement::Analyze(_),
                Ok(_),
            ) => true,
            (Statement::Pragma(pragma), Ok(_)) => pragma_writes_header(pragma),
            // A schema change of MAIN or an attached database shows in the
            // pages that it writes.
            (_, Ok(_)) => catalog_before.is_some_and(|before| before != self.catalog_version()),
        };
        if writes {
            self.note_transaction_write();
        }
    }

    /// Whether SQLite would have made the open transaction a write transaction.
    fn transaction_writes(&self) -> bool {
        let has_pages = |conn: &Self| {
            let txn = conn.active_txn.borrow();
            txn.as_ref().is_some_and(|txn| txn.has_pending_writes())
        };
        self.in_written_transaction()
            || has_pages(self)
            || self
                .attached_connections
                .borrow()
                .values()
                .any(|attached| has_pages(attached))
    }

    /// Let the commit hook refuse to commit the open transaction.
    pub(super) fn ask_commit_hook(&self) -> Result<()> {
        if self.has_transaction_hooks()
            && self.transaction_writes()
            && call_hook(&self.transaction_hooks.commit, |hook| hook()) == Some(true)
        {
            return Err(FrankenError::FunctionResultCode {
                code: COMMIT_REFUSED,
                message: "constraint failed".to_owned(),
            });
        }
        Ok(())
    }

    /// Whether the rollback hook is told if the open transaction is rolled
    /// back now. A statement's own is only worth a word if it wrote.
    pub(super) fn rollback_is_told(&self) -> bool {
        self.has_transaction_hooks()
            && self.in_transaction.get()
            && (!self.in_statement_transaction() || self.transaction_writes())
    }

    /// Tell the rollback hook of a rollback for which
    /// [`Self::rollback_is_told`] held.
    pub(super) fn tell_rollback_hook(&self) {
        call_hook(&self.transaction_hooks.rollback, |hook| hook());
    }

    /// What this connection reports its rows to, from the first call on.
    pub(super) fn row_events(&self) -> &Arc<RowEvents> {
        self.row_events
            .get_or_init(|| RowEvents::new("main".to_owned(), Arc::default()))
    }

    /// Whether an update hook sees the rows change, one after the other.
    pub(super) fn has_update_hook(&self) -> bool {
        self.row_events
            .get()
            .is_some_and(|events| events.listeners.watching.load(AtomicOrdering::Relaxed))
    }

    /// Whether each row has to be written by a program, in a transaction that
    /// was opened with [`Self::ensure_autocommit_txn`] or by a BEGIN: someone
    /// is told of the rows this connection changes, or of its transactions.
    #[inline]
    pub(super) fn rows_are_watched(&self) -> bool {
        self.has_transaction_hooks() || self.has_row_listeners()
    }

    #[inline]
    fn has_row_listeners(&self) -> bool {
        self.row_events.get().is_some_and(|events| {
            events.listeners.watching.load(AtomicOrdering::Relaxed) || events.blobs().any()
        })
    }

    /// Point `engine` at whoever is told of the rows `program` changes. A
    /// write without a program of its own passes `None`.
    #[inline]
    pub(super) fn attach_row_observer(
        &self,
        engine: &mut VdbeEngine,
        program: Option<&VdbeProgram>,
    ) {
        if self.has_transaction_hooks() && program.is_none_or(takes_write_lock) {
            self.note_transaction_write();
        }
        // Without events there never was an observer to detach either.
        if self.row_events.get().is_some() {
            engine.set_row_observer(self.row_observer(program));
        }
    }

    pub(super) fn row_observer(
        &self,
        program: Option<&VdbeProgram>,
    ) -> Option<Arc<dyn RowObserver>> {
        let events = self.row_events.get()?;
        if !self.has_row_listeners() || !program.is_none_or(changes_rows) {
            return None;
        }
        events.learn_tables(self);
        Some(Arc::clone(events) as Arc<dyn RowObserver>)
    }

    /// Let the rows of this connection, which `parent` attached as `schema`,
    /// be reported to whoever listens to `parent`.
    #[inline]
    pub(super) fn inherit_row_events(&self, parent: &Self, schema: &str) {
        if let Some(events) = parent.row_events.get()
            && self.row_events.get().is_none()
        {
            let database = parent
                .attached_schemas
                .borrow()
                .find(schema)
                .map_or_else(|| schema.to_owned(), |attached| attached.schema.clone());
            let _ = self
                .row_events
                .set(RowEvents::new(database, Arc::clone(&events.listeners)));
        }
    }

    /// Keep quiet about the rows written until the guard is dropped, for a
    /// statement whose rows SQLite does not report.
    pub(super) fn leave_rows_unreported(&self) -> Option<UnreportedRows> {
        let listeners = Arc::clone(&self.row_events.get()?.listeners);
        listeners.muted.fetch_add(1, AtomicOrdering::Relaxed);
        Some(UnreportedRows(listeners))
    }
}

/// Whether `pragma` writes the header of a database, or takes the write lock
/// for it.
pub(super) fn pragma_writes_header(pragma: &fsqlite_ast::PragmaStatement) -> bool {
    let is = |name: &str| pragma.name.name.eq_ignore_ascii_case(name);
    let sets_one_of = |names: &[&str]| pragma.value.is_some() && names.iter().any(|name| is(name));
    is("incremental_vacuum")
        || sets_one_of(&[
            "user_version",
            "application_id",
            "schema_version",
            "default_cache_size",
        ])
}

/// Whether `pragma` can change a database. `PRAGMA optimize` only does if it
/// finds a table worth an ANALYZE.
pub(super) fn pragma_may_write(pragma: &fsqlite_ast::PragmaStatement) -> bool {
    pragma_writes_header(pragma) || pragma.name.name.eq_ignore_ascii_case("optimize")
}

/// Whether `program` starts the way SQLite's do that need the write lock.
fn takes_write_lock(program: &VdbeProgram) -> bool {
    let mut ops = program.ops().iter();
    ops.find(|op| op.opcode == Opcode::Transaction)
        .is_some_and(|op| op.p2 != 0)
}

fn changes_rows(program: &VdbeProgram) -> bool {
    program.ops().iter().any(|op| {
        matches!(
            op.opcode,
            Opcode::Insert | Opcode::Delete | Opcode::Clear | Opcode::FusedAppendInsert
        )
    })
}
