//! Telling a connection's owner what happens to its rows (bd-aoopz): the
//! update hook, as `sqlite3_update_hook`.
//!
//! The engine reports each row that a program changes ([`RowObserver`]).
//! While someone is listening, every row therefore has to go through a
//! program: the lanes that write a row to the B-tree themselves stand back,
//! see [`Connection::rows_are_watched`]. Until the first hook is set, or the
//! first BLOB handle opened, there is no [`RowEvents`], and a statement pays
//! for one load.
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

/// What a connection and the connections of its attached databases share.
#[derive(Default)]
struct Listeners {
    update_hook: Mutex<Option<Arc<Mutex<UpdateCallback>>>>,
    /// Whether `update_hook` holds one, to be read without the lock.
    watching: AtomicBool,
    /// Above zero while the connection writes rows on its own account.
    muted: AtomicUsize,
    /// These end when their rows change.
    blobs: Arc<OpenBlobs>,
}

impl Listeners {
    fn row_changed(&self, action: RowAction, database: &str, table: &str, rowid: i64) {
        // No lock but the callback's own is held while the caller's code runs.
        let hook = lock(&self.update_hook).clone();
        let Some(hook) = hook else {
            return;
        };
        let mut callback = match hook.try_lock() {
            Ok(callback) => callback,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            // The callback itself changed a row, which SQLite forbids.
            Err(TryLockError::WouldBlock) => return,
        };
        // As in rusqlite, a panic ends the call and not the statement, which
        // could not put its transaction back.
        let _ = catch_unwind(AssertUnwindSafe(|| {
            (*callback)(action, database, table, rowid);
        }));
    }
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
            self.listeners
                .row_changed(action, database, &table.name, rowid);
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
        let hook = hook.map(|callback| Arc::new(Mutex::new(callback)));
        let previous = std::mem::replace(&mut *lock(&listeners.update_hook), hook);
        // The old hook's destructor is the caller's code: no lock is held.
        drop(previous);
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

    /// Whether someone is told of the rows this connection changes, so that
    /// each of them has to be written by a program.
    #[inline]
    pub(super) fn rows_are_watched(&self) -> bool {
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
        if !self.rows_are_watched() || !program.is_none_or(changes_rows) {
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

fn changes_rows(program: &VdbeProgram) -> bool {
    program.ops().iter().any(|op| {
        matches!(
            op.opcode,
            Opcode::Insert | Opcode::Delete | Opcode::Clear | Opcode::FusedAppendInsert
        )
    })
}
