//! Incremental BLOB I/O (bd-aoopz): reading and overwriting a part of one
//! value in place, as `sqlite3_blob_open` and its relatives.
//!
//! What a [`BlobHandle`] works on follows from what SQLite promises for it:
//!
//! - In a transaction it works in that transaction, like any statement.
//! - A handle for writing always has one. Outside of a transaction the first
//!   one starts it, and it commits when the last of them is closed. Meanwhile
//!   the connection still counts as outside of a transaction, and what its
//!   statements write commits together with the handles' bytes.
//! - A handle for reading that is opened outside of a transaction sees the
//!   value as it was then. A value of moderate size is copied. For a large one
//!   in a WAL file a second, read-only connection holds the snapshot, because
//!   this connection's own statements would be bound to a snapshot held here.
//!
//! A handle ends when its row changes, of which it learns from the engine's
//! reports ([`OpenBlobs::row_changed`]). It looks its row up anew for each
//! access, so that nothing else that moves pages about can mislead it.
#[allow(clippy::wildcard_imports)]
use super::*;

use super::hooks::{RowEvents, lock};
use fsqlite_btree::overflow::OverflowChain;
use fsqlite_types::SmallText;
use fsqlite_types::serial_type::{read_varint, serial_type_len};
use fsqlite_vdbe::engine::RowChange;
use std::fmt;
use std::sync::atomic::AtomicI64;

/// The largest value that is copied although its snapshot could be held.
const COPY_LIMIT: usize = 256 * 1024;

/// How often a handle looks for its table again when the schema moves on
/// between reading it and reading the row.
const SCHEMA_ATTEMPTS: usize = 8;

const SQLITE_BUSY: i32 = 5;
const SQLITE_LOCKED: i32 = 6;
const SQLITE_ABORT_ROLLBACK: i32 = 4 | (2 << 8);

fn refusal(code: i32, message: &str) -> FrankenError {
    FrankenError::FunctionResultCode {
        code,
        message: message.to_owned(),
    }
}

fn abort_due_to_rollback() -> FrankenError {
    refusal(SQLITE_ABORT_ROLLBACK, "abort due to ROLLBACK")
}

fn corrupt_record() -> FrankenError {
    FrankenError::DatabaseCorrupt {
        detail: "a record's header does not fit its payload".to_owned(),
    }
}

/// The open BLOB handles of a connection and of its attached databases.
#[derive(Default)]
pub(super) struct OpenBlobs {
    /// How many there are, to be read without the lock.
    count: AtomicUsize,
    targets: Mutex<Vec<Weak<BlobTarget>>>,
}

/// What others need to know of an open handle.
struct BlobTarget {
    blobs: Arc<OpenBlobs>,
    /// Of the connection whose database holds the row.
    owner: Weak<RowEvents>,
    root_page: i32,
    rowid: AtomicI64,
    /// The main connection's transaction that a handle for writing works in.
    writes_in: Option<u64>,
    /// Its row was changed.
    expired: AtomicBool,
    /// Where its row's bytes are has to be found out again.
    moved: AtomicBool,
    /// It wrote, or could have, what a ROLLBACK TO has undone.
    rolled_back: AtomicBool,
}

impl Drop for BlobTarget {
    fn drop(&mut self) {
        self.blobs.count.fetch_sub(1, AtomicOrdering::Relaxed);
    }
}

impl BlobTarget {
    fn belongs_to(&self, owner: &RowEvents) -> bool {
        std::ptr::eq(self.owner.as_ptr(), owner)
    }

    fn is_hit_by(&self, change: RowChange) -> bool {
        let own = self.rowid.load(AtomicOrdering::Relaxed);
        let (changed_root, hit) = match change {
            RowChange::Insert { root_page, rowid }
            | RowChange::Delete { root_page, rowid }
            | RowChange::Replace { root_page, rowid } => (root_page, rowid == own),
            RowChange::Update {
                root_page,
                old_rowid,
                rowid,
            } => (root_page, old_rowid == own || rowid == own),
            RowChange::Clear { root_page } => (root_page, true),
        };
        hit && changed_root == self.root_page
    }
}

impl OpenBlobs {
    pub(super) fn any(&self) -> bool {
        self.count.load(AtomicOrdering::Relaxed) > 0
    }

    fn register(&self, target: BlobTarget) -> Arc<BlobTarget> {
        self.count.fetch_add(1, AtomicOrdering::Relaxed);
        let target = Arc::new(target);
        let mut targets = lock(&self.targets);
        targets.retain(|known| known.strong_count() > 0);
        targets.push(Arc::downgrade(&target));
        target
    }

    fn for_each(&self, mut visit: impl FnMut(&BlobTarget)) {
        if self.any() {
            for target in lock(&self.targets).iter().filter_map(Weak::upgrade) {
                visit(&target);
            }
        }
    }

    fn any_that(&self, matches: impl Fn(&BlobTarget) -> bool) -> bool {
        self.any()
            && lock(&self.targets)
                .iter()
                .filter_map(Weak::upgrade)
                .any(|target| matches(&target))
    }

    /// End the handles whose row `change` hits in the database of `owner`.
    pub(super) fn row_changed(&self, owner: &RowEvents, change: RowChange) {
        self.for_each(|target| {
            if target.is_hit_by(change) && target.belongs_to(owner) {
                target.expired.store(true, AtomicOrdering::Relaxed);
            }
        });
    }
}

/// The numbers of a connection's transactions, for whoever has to recognize
/// one later on.
#[derive(Debug, Default)]
pub(super) struct TransactionNumbers {
    /// How many have been started, by BEGIN or by an outer SAVEPOINT. It is
    /// the number of the one that is open.
    started: Cell<u64>,
    /// The one that a BLOB handle started, if any.
    of_blobs: Cell<u64>,
    /// The one that a statement in autocommit started for a commit or a
    /// rollback hook, if any.
    of_statement: Cell<u64>,
    /// The last one that SQLite would have made a write transaction.
    written: Cell<u64>,
}

impl TransactionNumbers {
    pub(super) fn note_start(&self) {
        self.started.set(self.started.get().wrapping_add(1));
    }

    /// The transaction that has just been started is a statement's own, and
    /// what the statement does is yet to be seen.
    pub(super) fn note_statement(&self) {
        self.of_statement.set(self.started.get());
        self.written.set(0);
    }

    pub(super) fn note_write(&self) {
        self.written.set(self.started.get());
    }
}

/// How the owner of a handle named its value.
#[derive(Clone, Copy)]
struct Names<'a> {
    database: Option<&'a str>,
    table: &'a str,
    column: &'a str,
}

/// Where a value is stored, but for its row.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Place {
    root_page: i32,
    column: usize,
    /// The column's values are the rowids, and the rows hold NULL instead.
    is_rowid: bool,
    temp: bool,
    /// The table belongs to a virtual one, which writes to it unreported.
    shadow: bool,
}

/// What a handle reads from and writes to.
enum Source {
    /// The handle has ended.
    Ended,
    Copied(Vec<u8>),
    /// The open transaction of the database's connection, by its number.
    Transaction(u64),
    /// The transaction of a connection opened for this alone.
    Reader(Box<Connection>),
    /// A TEMP table's row in memory.
    Temp,
}

/// An open handle on one TEXT or BLOB value, for
/// [`Connection::blob_read`] and its relatives.
///
/// Close it with [`Connection::blob_close`] on the connection that opened it.
/// One that is dropped instead leaves the transaction of a handle for writing
/// to the connection's next statement, which commits it first.
pub struct BlobHandle {
    /// `None` once it has ended.
    target: Option<Arc<BlobTarget>>,
    /// The attached database that holds the table, `None` for MAIN and TEMP.
    attached: Option<String>,
    database: Option<String>,
    table: String,
    column: String,
    place: Place,
    len: usize,
    source: Source,
    /// The pages of the row, as [`OverflowChain`] remembers them.
    chain: OverflowChain,
    /// The [`Connection::catalog_version`] that `place` was found at.
    catalog_version: u64,
    /// The [`Connection::peer_changes`] when its transaction was joined.
    peer_changes: u64,
    /// An access found that a ROLLBACK has undone what it wrote. Closing it
    /// tells of that once more.
    undone: bool,
}

impl fmt::Debug for BlobHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobHandle")
            .field("table", &self.table)
            .field("column", &self.column)
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl BlobHandle {
    /// The size of the value in bytes, which stays the same, after a ROLLBACK
    /// too; 0 once the handle has ended.
    #[must_use]
    pub fn len(&self) -> usize {
        if self.target.is_some() { self.len } else { 0 }
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The database name that finds the table on the connection that owns it:
    /// an attached database is MAIN there.
    fn scope(&self) -> Option<&str> {
        if self.attached.is_some() {
            Some("main")
        } else {
            self.database.as_deref()
        }
    }

    fn check_range(&self, offset: usize, len: usize) -> Result<()> {
        if offset.checked_add(len).is_none_or(|end| end > self.len) {
            return Err(FrankenError::function_error("SQL logic error"));
        }
        Ok(())
    }
}

enum Access<'a> {
    /// Only find out what is there.
    Find,
    /// Read all of it if it is no longer than `limit`.
    Copy {
        limit: usize,
        to: &'a mut Option<Vec<u8>>,
    },
    Read {
        offset: usize,
        to: &'a mut [u8],
    },
    Write {
        offset: usize,
        from: &'a [u8],
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Found {
    NoRow,
    /// A value that is neither TEXT nor BLOB, by SQLite's name of its type.
    Other(&'static str),
    /// A value of this many bytes.
    Bytes(usize),
}

impl Found {
    fn bytes(self, rowid: i64) -> Result<usize> {
        match self {
            Self::Bytes(len) => Ok(len),
            Self::NoRow => Err(FrankenError::function_error(format!(
                "no such rowid: {rowid}"
            ))),
            Self::Other(kind) => Err(FrankenError::function_error(format!(
                "cannot open value of type {kind}"
            ))),
        }
    }
}

/// One access to a stored value.
struct Request<'a> {
    place: Place,
    rowid: i64,
    /// The size the value must have for the access to happen at all.
    len: Option<usize>,
    access: Access<'a>,
}

impl Request<'_> {
    /// Carry it out with a cursor on the table's B-tree.
    async fn run<P: PageReader + PageWriter>(
        self,
        cx: &Cx,
        cursor: &mut fsqlite_btree::BtCursor<P>,
        chain: &mut OverflowChain,
    ) -> Result<Found> {
        if !cursor.table_move_to(cx, self.rowid).await?.is_found() {
            return Ok(Found::NoRow);
        }
        let (start, found) = find_value(cx, cursor, self.place.column, chain).await?;
        let Found::Bytes(len) = found else {
            return Ok(found);
        };
        if self.len.is_some_and(|expected| expected != len) {
            return Ok(found);
        }
        match self.access {
            Access::Find => {}
            Access::Copy { limit, to } => {
                if len <= limit {
                    let mut copy = vec![0; len];
                    cursor
                        .table_read_current_payload_at(cx, start, &mut copy, chain)
                        .await?;
                    *to = Some(copy);
                }
            }
            Access::Read { offset, to } => {
                cursor
                    .table_read_current_payload_at(cx, start + offset, to, chain)
                    .await?;
            }
            Access::Write { offset, from } => {
                cursor
                    .table_overwrite_current_payload_at(cx, start + offset, from, chain)
                    .await?;
            }
        }
        Ok(found)
    }
}

/// Find the value of `column` in the record of the row that `cursor` is on:
/// where in the payload it starts, and what it is.
async fn find_value<P: PageReader + PageWriter>(
    cx: &Cx,
    cursor: &fsqlite_btree::BtCursor<P>,
    column: usize,
    chain: &mut OverflowChain,
) -> Result<(usize, Found)> {
    let payload_len = cursor.table_current_payload_len()?;
    // Few headers are longer than this.
    let mut header = vec![0; payload_len.min(64)];
    cursor
        .table_read_current_payload_at(cx, 0, &mut header, chain)
        .await?;
    let (header_len, first) = read_varint(&header).ok_or_else(corrupt_record)?;
    let header_len = usize::try_from(header_len)
        .ok()
        .filter(|len| (first..=payload_len).contains(len))
        .ok_or_else(corrupt_record)?;
    let known = header.len().min(header_len);
    header.resize(header_len, 0);
    cursor
        .table_read_current_payload_at(cx, known, &mut header[known..], chain)
        .await?;

    let mut types = &header[first..];
    let mut start = header_len;
    for index in 0.. {
        if types.is_empty() {
            // Written before the table had this column.
            break;
        }
        let (serial_type, width) = read_varint(types).ok_or_else(corrupt_record)?;
        types = &types[width..];
        let len = serial_type_len(serial_type)
            .and_then(|len| usize::try_from(len).ok())
            .filter(|len| *len <= payload_len - start)
            .ok_or_else(corrupt_record)?;
        if index == column {
            let found = match serial_type {
                0 | 10 | 11 => Found::Other("null"),
                7 => Found::Other("real"),
                1..=9 => Found::Other("integer"),
                _ => Found::Bytes(len),
            };
            return Ok((start, found));
        }
        start += len;
    }
    Ok((start, Found::Other("null")))
}

impl Connection {
    /// Open the TEXT or BLOB value in `column` of the row `rowid` of `table`
    /// for reading, or for reading and writing if `writable`.
    ///
    /// `database` is `main`, `temp` or the name of an attached database. Without
    /// one the table is looked for as a statement does it.
    ///
    /// Writing changes bytes and never the size of the value. As in SQLite no
    /// constraint is checked, no trigger fires and no hook is called, and a
    /// column that an index or an enforced foreign key uses cannot be opened
    /// for writing.
    ///
    /// A handle ends when its row is changed or deleted by a statement of this
    /// connection, and one for writing also when its transaction is rolled
    /// back; using it then fails. While one is open for writing, the
    /// connection's transaction cannot be committed, and no savepoint can be
    /// opened. Outside of a transaction, what is written becomes visible to
    /// others when the last handle for writing is closed, and what the
    /// connection's statements write in the meantime with it. It may be
    /// refused then, as a COMMIT may, if another connection has changed the
    /// same page.
    ///
    /// In one point this differs from SQLite: a handle for reading that was
    /// opened in a transaction ends with it if another connection has committed
    /// in the meantime.
    pub async fn blob_open(
        &self,
        database: Option<&str>,
        table: &str,
        column: &str,
        rowid: i64,
        writable: bool,
    ) -> Result<BlobHandle> {
        let cx = self.start_blob_call().await?;
        let names = Names {
            database,
            table,
            column,
        };
        let opened = boxed_future(|| self.open_blob(&cx, names, rowid, writable)).await;
        if opened.is_err() {
            // The transaction started for it has nothing in it.
            self.settle_blob_transaction(&cx).await?;
        }
        opened
    }

    /// Read the `to.len()` bytes of the value from its byte `offset` on.
    ///
    /// Fails without reading anything if they go beyond the end of the value.
    pub async fn blob_read(
        &self,
        handle: &mut BlobHandle,
        offset: usize,
        to: &mut [u8],
    ) -> Result<()> {
        handle.check_range(offset, to.len())?;
        let cx = self.start_blob_call().await?;
        boxed_future(|| self.use_blob(&cx, handle, Access::Read { offset, to })).await
    }

    /// Overwrite the value with the bytes `from`, from its byte `offset` on.
    ///
    /// Fails without writing anything if they go beyond the end of the value.
    pub async fn blob_write(
        &self,
        handle: &mut BlobHandle,
        offset: usize,
        from: &[u8],
    ) -> Result<()> {
        handle.check_range(offset, from.len())?;
        let cx = self.start_blob_call().await?;
        boxed_future(|| self.use_blob(&cx, handle, Access::Write { offset, from })).await
    }

    /// Move the handle to the value of the same column in the row `rowid`. If
    /// that cannot be opened, the handle ends.
    pub async fn blob_reopen(&self, handle: &mut BlobHandle, rowid: i64) -> Result<()> {
        let cx = self.start_blob_call().await?;
        boxed_future(|| self.move_blob(&cx, handle, rowid)).await
    }

    /// Close the handle. If it was the last one for writing and there is no
    /// transaction that a statement began, what was written is committed; if
    /// that fails, it is rolled back. A handle that was refused an access after
    /// a ROLLBACK is closed too, but with the same error.
    pub async fn blob_close(&self, mut handle: BlobHandle) -> Result<()> {
        let cx = self.op_cx()?;
        let undone = handle.undone;
        self.end_blob(&cx, &mut handle).await?;
        if undone {
            return Err(abort_due_to_rollback());
        }
        Ok(())
    }

    async fn start_blob_call(&self) -> Result<Cx> {
        self.background_status()?;
        self.settle_pending_transaction_cleanup().await?;
        Ok(self.op_cx_after_background_status())
    }

    async fn open_blob(
        &self,
        cx: &Cx,
        names: Names<'_>,
        rowid: i64,
        writable: bool,
    ) -> Result<BlobHandle> {
        let blobs = Arc::clone(self.row_events().blobs());
        self.refresh_schema_for_blob(cx).await?;
        let attached = self.attached_owner_of_blob(names)?;
        let schema = attached.as_deref();
        let scope = schema.map_or(names.database, |_| Some("main"));
        let mut place = self
            .on_database(schema, async |conn| {
                conn.find_blob_place(cx, names, scope, writable).await
            })
            .await?;
        if writable {
            self.enter_blob_transaction(schema, place.temp).await?;
            // The transaction may see a newer schema.
            place = self
                .on_database(schema, async |conn| {
                    conn.find_blob_place(cx, names, scope, writable).await
                })
                .await?;
        }
        let owner = self
            .on_database(schema, async |conn| Ok(Arc::downgrade(conn.row_events())))
            .await?;
        let target = blobs.register(BlobTarget {
            blobs: Arc::clone(&blobs),
            owner,
            root_page: place.root_page,
            rowid: AtomicI64::new(rowid),
            writes_in: self.transaction_number().filter(|_| writable),
            expired: AtomicBool::new(false),
            moved: AtomicBool::new(false),
            rolled_back: AtomicBool::new(false),
        });
        let mut handle = BlobHandle {
            target: Some(target),
            attached: attached.clone(),
            database: names.database.map(str::to_owned),
            table: names.table.to_owned(),
            column: names.column.to_owned(),
            place,
            len: 0,
            source: Source::Ended,
            chain: OverflowChain::default(),
            catalog_version: 0,
            peer_changes: 0,
            undone: false,
        };
        self.move_blob(cx, &mut handle, rowid).await?;
        Ok(handle)
    }

    /// Put `handle` on the row `rowid`, or end it.
    async fn move_blob(&self, cx: &Cx, handle: &mut BlobHandle, rowid: i64) -> Result<()> {
        if self.is_blob_undone(handle) {
            self.end_blob(cx, handle).await?;
            return Err(abort_due_to_rollback());
        }
        let Some(target) = &handle.target else {
            return Err(FrankenError::Abort);
        };
        target.rowid.store(rowid, AtomicOrdering::Relaxed);
        target.expired.store(false, AtomicOrdering::Relaxed);
        let schema = handle.attached.clone();
        let found = self
            .on_database(schema.as_deref(), async |conn| {
                conn.attach_blob(cx, handle).await
            })
            .await
            .and_then(|found| found.bytes(rowid));
        match found {
            Ok(len) => {
                handle.len = len;
                Ok(())
            }
            Err(error) => {
                if let Err(second) = self.end_blob(cx, handle).await {
                    tracing::warn!(error = %second, "ending a BLOB handle failed");
                }
                Err(error)
            }
        }
    }

    /// Read or write through `handle`, unless it has ended or ends now.
    async fn use_blob(&self, cx: &Cx, handle: &mut BlobHandle, access: Access<'_>) -> Result<()> {
        if self.is_blob_undone(handle) {
            handle.undone = true;
            handle.release_source().await;
            return Err(abort_due_to_rollback());
        }
        let Some(target) = &handle.target else {
            return Err(FrankenError::Abort);
        };
        let schema = handle.attached.clone();
        let alive = !target.expired.load(AtomicOrdering::Relaxed)
            && self
                .on_database(schema.as_deref(), async |conn| {
                    conn.access_blob(cx, handle, access).await
                })
                .await?;
        if alive {
            return Ok(());
        }
        self.end_blob(cx, handle).await?;
        Err(FrankenError::Abort)
    }

    /// Whether `handle` is one for writing whose transaction was rolled back,
    /// or which a ROLLBACK TO has undone. It is of no use any more, but it
    /// counts as a running statement until it is closed.
    fn is_blob_undone(&self, handle: &BlobHandle) -> bool {
        handle.target.as_ref().is_some_and(|target| {
            target.writes_in.is_some()
                && (target.writes_in != self.transaction_number()
                    || target.rolled_back.load(AtomicOrdering::Relaxed))
        })
    }

    /// End `handle`, and commit if nobody else is left to write.
    async fn end_blob(&self, cx: &Cx, handle: &mut BlobHandle) -> Result<()> {
        handle.undone = false;
        handle.target = None;
        handle.chain = OverflowChain::default();
        handle.release_source().await;
        self.settle_blob_transaction(cx).await
    }

    /// Commit the transaction that a handle for writing has started, once
    /// there is no such handle any more.
    pub(super) async fn settle_blob_transaction(&self, cx: &Cx) -> Result<()> {
        // A statement that is running has the transaction, and what comes after
        // it will commit.
        if !self.in_blob_transaction()
            || self.has_blob_writer()
            || self.active_txn.borrow().is_none()
        {
            return Ok(());
        }
        self.commit_hidden_transaction(cx).await
    }

    /// The number of the open transaction, an outer SAVEPOINT's included.
    fn transaction_number(&self) -> Option<u64> {
        self.in_transaction
            .get()
            .then(|| self.transaction_numbers.started.get())
    }

    /// Whether there is a transaction that a BLOB handle for writing started and
    /// that no BEGIN has taken over. [`Self::in_transaction`] does not count it.
    #[must_use]
    pub fn in_blob_transaction(&self) -> bool {
        self.transaction_number() == Some(self.transaction_numbers.of_blobs.get())
    }

    /// Whether the open transaction is that of the running statement, see
    /// [`Self::begin_statement_transaction`].
    pub(super) fn in_statement_transaction(&self) -> bool {
        self.transaction_number() == Some(self.transaction_numbers.of_statement.get())
    }

    /// Whether something was noted to write in the open transaction.
    pub(super) fn in_written_transaction(&self) -> bool {
        self.transaction_number() == Some(self.transaction_numbers.written.get())
    }

    /// Let BEGIN have the transaction that a BLOB handle has started. Returns
    /// whether there was one.
    pub(super) fn adopt_blob_transaction(&self) -> bool {
        let there_is_one = self.in_blob_transaction();
        self.transaction_numbers.of_blobs.set(0);
        there_is_one
    }

    pub(super) fn has_open_blobs(&self) -> bool {
        self.row_events
            .get()
            .is_some_and(|events| events.blobs().any())
    }

    /// Whether a handle is open on a table of this connection's own database.
    pub(super) fn has_open_blobs_of_its_own(&self) -> bool {
        self.row_events
            .get()
            .is_some_and(|events| events.blobs().any_that(|target| target.belongs_to(events)))
    }

    /// Whether a handle for writing works in the open transaction.
    fn has_blob_writer(&self) -> bool {
        let Some(number) = self.transaction_number() else {
            return false;
        };
        self.row_events.get().is_some_and(|events| {
            events.blobs().any_that(|target| {
                target.writes_in == Some(number)
                    && !target.rolled_back.load(AtomicOrdering::Relaxed)
            })
        })
    }

    /// Refuse `statement` if SQLite does so while BLOB handles are open, which
    /// it counts as running statements.
    pub(super) fn check_beside_open_blobs(&self, statement: &Statement) -> Result<()> {
        if !self.has_open_blobs() {
            return Ok(());
        }
        let refused = match statement {
            Statement::Commit if self.in_blob_transaction() => {
                return Err(FrankenError::function_error(
                    "cannot commit - no transaction is active",
                ));
            }
            Statement::Rollback(rollback)
                if rollback.to_savepoint.is_none() && self.in_blob_transaction() =>
            {
                return Err(FrankenError::function_error(
                    "cannot rollback - no transaction is active",
                ));
            }
            Statement::Vacuum(_) if !self.in_transaction() => {
                return Err(FrankenError::function_error(
                    "cannot VACUUM - SQL statements in progress",
                ));
            }
            Statement::Drop(drop) if self.drops_table_or_index(drop) => {
                return Err(refusal(SQLITE_LOCKED, "database table is locked"));
            }
            Statement::Commit => "cannot commit transaction - SQL statements in progress",
            Statement::Savepoint(_) => "cannot open savepoint - SQL statements in progress",
            Statement::Release(name)
                if self
                    .savepoints
                    .borrow()
                    .iter()
                    .any(|savepoint| savepoint.name.eq_ignore_ascii_case(name)) =>
            {
                "cannot release savepoint - SQL statements in progress"
            }
            _ => return Ok(()),
        };
        let any_for_writing = self
            .row_events()
            .blobs()
            .any_that(|target| target.writes_in.is_some());
        if any_for_writing {
            return Err(refusal(SQLITE_BUSY, refused));
        }
        Ok(())
    }

    /// Whether `drop` names a table or an index that MAIN or TEMP has.
    fn drops_table_or_index(&self, drop: &fsqlite_ast::DropStatement) -> bool {
        let name = &drop.name.name;
        match drop.object_type {
            DropObjectType::Table => self
                .local_dml_target_table(name, drop.name.schema.as_deref())
                .is_some(),
            DropObjectType::Index => {
                drop.name.schema.as_deref().is_none_or(is_builtin_schema)
                    && self.schema.borrow().iter().any(|table| {
                        table
                            .indexes
                            .iter()
                            .any(|index| index.name.eq_ignore_ascii_case(name))
                    })
            }
            DropObjectType::View | DropObjectType::Trigger => false,
        }
    }

    /// Something other than a statement's own rows has moved pages about.
    pub(super) fn note_moved_blob_pages(&self) {
        if let Some(events) = self.row_events.get() {
            events
                .blobs()
                .for_each(|target| target.moved.store(true, AtomicOrdering::Relaxed));
        }
    }

    /// A virtual table writes the row `rowid` of its own table `root_page`,
    /// which no program of the engine reports.
    #[cfg(any(feature = "ext-fts5", feature = "ext-rtree"))]
    pub(super) fn note_shadow_row_written(&self, root_page: i32, rowid: i64) {
        if let Some(events) = self.row_events.get() {
            events
                .blobs()
                .row_changed(events, RowChange::Replace { root_page, rowid });
        }
    }

    /// The rows of the table `root_page` that handles are open on.
    #[cfg(feature = "ext-fts5")]
    pub(super) fn rows_of_open_blobs(&self, root_page: i32) -> Vec<i64> {
        let mut rows = Vec::new();
        if let Some(events) = self.row_events.get() {
            events.blobs().for_each(|target| {
                if target.root_page == root_page && target.belongs_to(events) {
                    rows.push(target.rowid.load(AtomicOrdering::Relaxed));
                }
            });
        }
        rows
    }

    /// A ROLLBACK TO has undone a part of the transaction. As in SQLite it
    /// ends every handle for writing, while the others go on with the row that
    /// is there now.
    pub(super) fn note_blobs_rolled_back(&self) {
        self.note_moved_blob_pages();
        if let Some(events) = self.row_events.get() {
            events
                .blobs()
                .for_each(|target| target.rolled_back.store(true, AtomicOrdering::Relaxed));
        }
    }

    /// Run `call` on the connection of the attached database `schema`, or on
    /// this one.
    async fn on_database<T>(
        &self,
        schema: Option<&str>,
        call: impl std::ops::AsyncFnOnce(&Self) -> Result<T>,
    ) -> Result<T> {
        match schema {
            None => call(self).await,
            Some(schema) => self.with_attached_connection_async(schema, call).await,
        }
    }

    /// The attached database whose table `names` means, `None` for MAIN, TEMP
    /// and a name that means nothing.
    fn attached_owner_of_blob(&self, names: Names<'_>) -> Result<Option<String>> {
        if let Some(database) = names.database {
            if is_builtin_schema(database) {
                return Ok(None);
            }
            if self.attached_schemas.borrow().find(database).is_some() {
                return Ok(Some(attached_schema_key(database)));
            }
            return Err(names.no_such_table());
        }
        let has_it = |conn: &Self| {
            conn.schema_index_of(names.table).is_some()
                || conn.view_index_of(names.table).is_some()
                || conn.has_live_vtab_instance(names.table)
        };
        if has_it(self) {
            return Ok(None);
        }
        let schemas: Vec<String> = self
            .attached_schemas
            .borrow()
            .all_schemas()
            .into_iter()
            .filter(|schema| !is_builtin_schema(schema))
            .map(attached_schema_key)
            .collect();
        for schema in schemas {
            if self.with_attached_connection(&schema, |conn| Ok(has_it(conn)))? {
                return Ok(Some(schema));
            }
        }
        Ok(None)
    }

    /// Take in what others have done to the schema, as before a statement.
    async fn refresh_schema_for_blob(&self, cx: &Cx) -> Result<()> {
        if self.in_transaction.get() {
            self.refresh_memdb_from_active_txn_if_dirty(cx).await
        } else {
            self.quiesce_pager_export_state(cx).await?;
            self.refresh_memdb_if_stale(cx).await
        }
    }

    async fn find_blob_place(
        &self,
        cx: &Cx,
        names: Names<'_>,
        scope: Option<&str>,
        writable: bool,
    ) -> Result<Place> {
        self.refresh_schema_for_blob(cx).await?;
        self.blob_place(names, scope, writable)
    }

    /// Where `names` leads to in this connection's own database. The refusals
    /// are SQLite's, in its order.
    fn blob_place(&self, names: Names<'_>, scope: Option<&str>, writable: bool) -> Result<Place> {
        let refuse = |what: &str| {
            Err(FrankenError::function_error(format!(
                "cannot open {what}: {}",
                names.table
            )))
        };
        let Some(table) = self.local_dml_target_table(names.table, scope) else {
            let scope = match scope {
                Some(name) if name.eq_ignore_ascii_case("temp") => PragmaSchemaScope::Temp,
                Some(_) => PragmaSchemaScope::Main,
                None => PragmaSchemaScope::Unqualified,
            };
            if self.view_index_for_scope(names.table, scope).is_some() {
                return refuse("view");
            }
            return Err(names.no_such_table());
        };
        let temp = !scope.is_some_and(|name| name.eq_ignore_ascii_case("main"))
            && self
                .temp_table_names
                .borrow()
                .contains(&names.table.to_ascii_lowercase());
        // A virtual table has no root page.
        if table.root_page <= 0 || (!temp && self.has_live_vtab_instance(names.table)) {
            return refuse("virtual table");
        }
        if table.declared_without_rowid() {
            return refuse("table without rowid");
        }
        if table
            .columns
            .iter()
            .any(|column| column.generated_expr.is_some())
        {
            return refuse("table with generated columns");
        }
        let column = table
            .columns
            .iter()
            .position(|column| column.name.eq_ignore_ascii_case(names.column))
            .ok_or_else(|| {
                FrankenError::function_error(format!("no such column: \"{}\"", names.column))
            })?;
        if writable && let Some(user) = self.key_that_uses(&table, column) {
            return Err(FrankenError::function_error(format!(
                "cannot open {user} column for writing"
            )));
        }
        Ok(Place {
            root_page: table.root_page,
            column,
            is_rowid: table.columns[column].is_ipk,
            temp,
            shadow: self.may_be_shadow_table(names.table),
        })
    }

    /// Whether `table` is named like a shadow table of a virtual one.
    fn may_be_shadow_table(&self, table: &str) -> bool {
        self.vtab_instances.borrow().keys().any(|owner| {
            table
                .get(..owner.len())
                .is_some_and(|start| start.eq_ignore_ascii_case(owner))
                && table[owner.len()..].starts_with('_')
        })
    }

    /// What would go wrong if a value of `column` changed behind its back.
    fn key_that_uses(&self, table: &TableSchema, column: usize) -> Option<&'static str> {
        let info = &table.columns[column];
        let indexed = (info.unique && !info.is_ipk)
            || table.indexes.iter().any(|index| {
                // An index on expressions may use any column.
                index.columns.is_empty()
                    || index
                        .columns
                        .iter()
                        .any(|name| name.eq_ignore_ascii_case(&info.name))
            });
        if indexed {
            return Some("indexed");
        }
        let in_foreign_key = self.pragma_state.borrow().foreign_keys
            && table
                .foreign_keys
                .iter()
                .any(|key| key.child_columns.contains(&column));
        in_foreign_key.then_some("foreign key")
    }

    /// Make sure that there is a transaction to write in.
    async fn enter_blob_transaction(&self, schema: Option<&str>, temp: bool) -> Result<()> {
        let readonly = match schema {
            Some(schema) => self.attached_database_is_readonly(schema)?,
            None => !temp && self.pager.is_readonly(),
        };
        if readonly || self.pragma_state.borrow().query_only {
            return Err(FrankenError::ReadOnly);
        }
        if !self.in_transaction.get() {
            let begin = fsqlite_ast::BeginStatement { mode: None };
            boxed_future(|| self.execute_begin(begin)).await?;
            self.transaction_numbers
                .of_blobs
                .set(self.transaction_numbers.started.get());
        }
        self.transaction_numbers.note_write();
        // The record of the transaction's statements has no place for this.
        self.txn_replay_poison();
        if let Some(schema) = schema {
            self.prepare_attached_target_write_in_explicit_transaction("BLOB write", schema)
                .await?;
        }
        Ok(())
    }

    /// Decide where `handle` works from here on, and find its row there.
    async fn attach_blob(&self, cx: &Cx, handle: &mut BlobHandle) -> Result<Found> {
        self.refresh_schema_for_blob(cx).await?;
        handle.chain = OverflowChain::default();
        if let Some(target) = &handle.target {
            target.moved.store(false, AtomicOrdering::Relaxed);
        }
        if !self.blob_is_in_place(handle) {
            return Ok(Found::NoRow);
        }
        handle.catalog_version = self.catalog_version();
        if handle.place.temp {
            handle.source = Source::Temp;
            return self.access_temp_blob(cx, handle.request(None, Access::Find));
        }
        let Some(number) = self.transaction_number() else {
            return self.attach_blob_to_snapshot(cx, handle).await;
        };
        handle.release_source().await;
        handle.source = Source::Transaction(number);
        handle.peer_changes = self.peer_changes();
        let request = handle.request(None, Access::Find);
        self.access_in_transaction(cx, request, &mut handle.chain)
            .await
    }

    /// Whether the table of `handle` still has its column where it was.
    fn blob_is_in_place(&self, handle: &BlobHandle) -> bool {
        let names = Names {
            database: handle.database.as_deref(),
            table: &handle.table,
            column: &handle.column,
        };
        self.blob_place(names, handle.scope(), false)
            .is_ok_and(|place| place == handle.place)
    }

    /// Give `handle` the value as it is committed now.
    async fn attach_blob_to_snapshot(&self, cx: &Cx, handle: &mut BlobHandle) -> Result<Found> {
        // Only in a WAL file can a reader hold a snapshot while others write.
        let mut limit = if !self.pager.is_memory() && self.pager.journal_mode() == JournalMode::Wal
        {
            COPY_LIMIT
        } else {
            usize::MAX
        };
        for _ in 0..SCHEMA_ATTEMPTS {
            let mut copy = None;
            let mut txn = self
                .begin_pager_txn_with_busy_timeout(
                    &self.pager,
                    cx,
                    TransactionMode::ReadOnly,
                    false,
                )
                .await?;
            let request = handle.request(
                None,
                Access::Copy {
                    limit,
                    to: &mut copy,
                },
            );
            let found = self
                .read_committed_blob(cx, &mut txn, request, &mut handle.chain)
                .await;
            handle.chain = OverflowChain::default();
            let ended = txn.rollback(cx).await;
            let found = found?;
            ended?;
            match (found, copy) {
                (Some(found), Some(copy)) => {
                    handle.release_source().await;
                    handle.source = Source::Copied(copy);
                    return Ok(found);
                }
                (Some(Found::Bytes(_)), None) => {
                    match self.attach_blob_to_reader(cx, handle).await {
                        Ok(Some(found)) => return Ok(found),
                        Ok(None) => {}
                        Err(error) => {
                            tracing::debug!(%error, "no reader for a BLOB handle: copying");
                            limit = usize::MAX;
                            continue;
                        }
                    }
                }
                (Some(nothing), None) => return Ok(nothing),
                (None, _) => {}
            }
            // The schema has changed since it was read.
            self.refresh_schema_for_blob(cx).await?;
            if !self.blob_is_in_place(handle) {
                return Ok(Found::NoRow);
            }
        }
        Err(FrankenError::SchemaChanged)
    }

    /// Carry out `request` in `txn`, unless the schema there is another one
    /// than this connection knows.
    async fn read_committed_blob(
        &self,
        cx: &Cx,
        txn: &mut TransactionKind,
        request: Request<'_>,
        chain: &mut OverflowChain,
    ) -> Result<Option<Found>> {
        // Nobody else changes a private database in memory.
        if !self.pager.is_memory() && stored_schema_cookie(cx, txn).await? != self.schema_cookie() {
            return Ok(None);
        }
        let root = page_number_from_schema_root(request.place.root_page, "<blob>", "table")?;
        let mut cursor = Self::new_pager_btree_cursor(cx, txn, root, true).await?;
        request.run(cx, &mut cursor, chain).await.map(Some)
    }

    /// Let a second connection hold the snapshot for `handle`. `None` if it
    /// sees another schema.
    async fn attach_blob_to_reader(
        &self,
        cx: &Cx,
        handle: &mut BlobHandle,
    ) -> Result<Option<Found>> {
        if !matches!(handle.source, Source::Reader(_)) {
            handle.source = Source::Reader(Box::new(self.open_reader_beside().await?));
        }
        let request = handle.request(None, Access::Find);
        let Source::Reader(reader) = &handle.source else {
            return Ok(None);
        };
        let found = reader
            .find_in_new_transaction(cx, request, &mut handle.chain, self.schema_cookie())
            .await;
        if !matches!(found, Ok(Some(Found::Bytes(_)))) {
            handle.release_source().await;
        }
        found
    }

    /// Begin a read transaction, which stays open, and look for a value in it.
    async fn find_in_new_transaction(
        &self,
        cx: &Cx,
        request: Request<'_>,
        chain: &mut OverflowChain,
        schema_cookie: u32,
    ) -> Result<Option<Found>> {
        if self.in_transaction.get() {
            let everything = fsqlite_ast::RollbackStatement { to_savepoint: None };
            boxed_future(|| self.execute_rollback_with_cx(cx, &everything)).await?;
        }
        let begin = fsqlite_ast::BeginStatement {
            mode: Some(fsqlite_ast::TransactionMode::Deferred),
        };
        boxed_future(|| self.execute_begin(begin)).await?;
        let known = {
            let active_txn = self.active_txn.borrow();
            let txn = active_txn.as_ref().ok_or(FrankenError::Busy)?;
            stored_schema_cookie(cx, txn).await?
        };
        if known != schema_cookie {
            return Ok(None);
        }
        self.access_in_transaction(cx, request, chain)
            .await
            .map(Some)
    }

    /// Read or write the value of `handle`, whose table this connection's
    /// database holds. `false` if the value is no longer the one it was opened
    /// on.
    async fn access_blob(
        &self,
        cx: &Cx,
        handle: &mut BlobHandle,
        access: Access<'_>,
    ) -> Result<bool> {
        let left_behind = matches!(
            handle.source,
            Source::Transaction(number) if self.transaction_number() != Some(number)
        );
        let moved = handle
            .target
            .as_ref()
            .is_some_and(|target| target.moved.load(AtomicOrdering::Relaxed))
            || (matches!(handle.source, Source::Transaction(_) | Source::Temp)
                && handle.catalog_version != self.catalog_version());
        if left_behind || moved {
            let peer_changes = handle.peer_changes;
            let found = self.attach_blob(cx, handle).await?;
            if found != Found::Bytes(handle.len)
                || (left_behind && self.peer_changes() != peer_changes)
            {
                return Ok(false);
            }
        }
        if handle.place.shadow && !matches!(handle.source, Source::Reader(_)) {
            handle.chain = OverflowChain::default();
        }
        let writes = matches!(access, Access::Write { .. });
        if writes
            && handle
                .target
                .as_ref()
                .is_none_or(|target| target.writes_in.is_none())
        {
            return Err(FrankenError::ReadOnly);
        }
        if let Source::Copied(value) = &handle.source {
            if let Access::Read { offset, to } = access {
                to.copy_from_slice(&value[offset..offset + to.len()]);
            }
            return Ok(true);
        }
        let request = handle.request(Some(handle.len), access);
        let found = match &handle.source {
            Source::Ended | Source::Copied(_) => return Ok(false),
            Source::Temp => self.access_temp_blob(cx, request)?,
            Source::Reader(reader) => {
                reader
                    .access_in_transaction(cx, request, &mut handle.chain)
                    .await?
            }
            Source::Transaction(_) if writes => {
                self.write_blob(cx, request, &mut handle.chain).await?
            }
            Source::Transaction(_) => {
                self.access_in_transaction(cx, request, &mut handle.chain)
                    .await?
            }
        };
        if writes {
            self.note_blob_written(handle);
        }
        Ok(found == Found::Bytes(handle.len))
    }

    /// Carry out `request` in the open transaction.
    async fn access_in_transaction(
        &self,
        cx: &Cx,
        request: Request<'_>,
        chain: &mut OverflowChain,
    ) -> Result<Found> {
        self.flush_pending_direct_write_runs(cx).await?;
        let root = page_number_from_schema_root(request.place.root_page, "<blob>", "table")?;
        // A statement that is running has the transaction.
        let Some(concurrent) = self.concurrent_page_io_context()? else {
            let mut active_txn = self.active_txn.borrow_mut();
            let txn = active_txn.as_mut().ok_or(FrankenError::Busy)?;
            let mut cursor = Self::new_pager_btree_cursor(cx, txn, root, true).await?;
            return request.run(cx, &mut cursor, chain).await;
        };
        let (usable_size, page_size) = {
            let active_txn = self.active_txn.borrow();
            let txn = active_txn.as_ref().ok_or(FrankenError::Busy)?;
            Self::current_btree_cursor_sizes_in_txn(cx, txn).await?
        };
        let txn = self
            .active_txn
            .borrow_mut()
            .take()
            .ok_or(FrankenError::Busy)?;
        let page_io = SharedTxnPageIo::with_concurrent(
            txn,
            concurrent.handle,
            concurrent.lock_table,
            concurrent.commit_index,
            concurrent.busy_timeout_ms,
        )
        .with_conflict_topology_domain(concurrent.conflict_topology_domain);
        let result = {
            let mut cursor = fsqlite_btree::BtCursor::new(page_io.clone(), root, usable_size, true);
            Self::configure_btree_cursor_page_size(&mut cursor, usable_size, page_size);
            request.run(cx, &mut cursor, chain).await
        };
        *self.active_txn.borrow_mut() = Some(page_io.into_inner()?);
        result
    }

    /// Carry out `request`, which writes, as a statement of the open
    /// transaction: a failure leaves nothing behind.
    async fn write_blob(
        &self,
        cx: &Cx,
        request: Request<'_>,
        chain: &mut OverflowChain,
    ) -> Result<Found> {
        let root_page = request.place.root_page;
        let written = self
            .with_internal_statement_savepoint_and_cx(cx, "blob_write", false, false, async || {
                let found = self.access_in_transaction(cx, request, chain).await?;
                self.sync_memory_concurrent_pending_write_pages(root_page)?;
                Ok(found)
            })
            .await;
        // The row went past everything that remembers rows.
        self.txn_metrics_note_write();
        self.clear_prepared_direct_insert_append_hint();
        self.abandon_exact_memdb_row_mirror();
        self.discard_cached_vdbe_engine();
        written
    }

    /// Carry out `request` on a row of a TEMP table.
    fn access_temp_blob(&self, cx: &Cx, request: Request<'_>) -> Result<Found> {
        let Place {
            root_page, column, ..
        } = request.place;
        let changed_row = {
            let db = self.db.borrow();
            let Some(row) = db
                .get_table(root_page)
                .map(|table| table.read_row_values_by_rowid(cx, request.rowid))
                .transpose()?
                .flatten()
            else {
                return Ok(Found::NoRow);
            };
            let bytes = match row.get(column).filter(|_| !request.place.is_rowid) {
                None | Some(SqliteValue::Null) => return Ok(Found::Other("null")),
                Some(SqliteValue::Integer(_)) => return Ok(Found::Other("integer")),
                Some(SqliteValue::Float(_)) => return Ok(Found::Other("real")),
                Some(SqliteValue::Text(text)) => text.as_bytes_direct(),
                Some(SqliteValue::Blob(blob)) => blob,
            };
            let found = Found::Bytes(bytes.len());
            if request.len.is_some_and(|expected| expected != bytes.len()) {
                return Ok(found);
            }
            let (offset, from) = match request.access {
                Access::Find | Access::Copy { .. } => return Ok(found),
                Access::Read { offset, to } => {
                    to.copy_from_slice(&bytes[offset..offset + to.len()]);
                    return Ok(found);
                }
                Access::Write { offset, from } => (offset, from),
            };
            let mut bytes = bytes.to_vec();
            bytes[offset..offset + from.len()].copy_from_slice(from);
            let is_text = matches!(row[column], SqliteValue::Text(_));
            let mut row = row.into_owned();
            row[column] = if is_text {
                SqliteValue::Text(SmallText::from_bytes(&bytes))
            } else {
                SqliteValue::Blob(bytes.into())
            };
            row
        };
        self.db
            .borrow_mut()
            .upsert_row_checked(cx, root_page, request.rowid, changed_row)?;
        self.txn_metrics_note_write();
        self.discard_cached_vdbe_engine();
        Ok(request.len.map_or(Found::NoRow, Found::Bytes))
    }

    /// Other handles on the row that `handle` has written to may have older
    /// bytes at hand.
    fn note_blob_written(&self, handle: &BlobHandle) {
        let (Some(events), Some(writer)) = (self.row_events.get(), &handle.target) else {
            return;
        };
        let rowid = writer.rowid.load(AtomicOrdering::Relaxed);
        events.blobs().for_each(|target| {
            if !std::ptr::eq(target, &raw const **writer)
                && target.root_page == writer.root_page
                && target.rowid.load(AtomicOrdering::Relaxed) == rowid
                && target.belongs_to(events)
            {
                target.moved.store(true, AtomicOrdering::Relaxed);
            }
        });
    }
}

impl Names<'_> {
    fn no_such_table(self) -> FrankenError {
        FrankenError::NoSuchTable {
            name: self.database.map_or_else(
                || self.table.to_owned(),
                |database| format!("{database}.{}", self.table),
            ),
        }
    }
}

impl BlobHandle {
    fn request<'a>(&self, len: Option<usize>, access: Access<'a>) -> Request<'a> {
        Request {
            place: self.place,
            rowid: self
                .target
                .as_ref()
                .map_or(0, |target| target.rowid.load(AtomicOrdering::Relaxed)),
            len,
            access,
        }
    }

    /// Let go of what the handle has worked on.
    async fn release_source(&mut self) {
        if let Source::Reader(mut reader) = std::mem::replace(&mut self.source, Source::Ended)
            && let Err(error) = boxed_future(|| reader.close_in_place()).await
        {
            tracing::warn!(%error, "closing a BLOB handle's reader failed");
        }
    }
}

/// The schema cookie in the database that `txn` reads.
async fn stored_schema_cookie(cx: &Cx, txn: &TransactionKind) -> Result<u32> {
    let page = txn.get_page(cx, PageNumber::ONE).await?;
    Ok(parse_database_header_checked(page.as_ref())?.schema_cookie)
}
