use std::path::PathBuf;

use thiserror::Error;

/// Durable outcome class for a failed whole-database-image publication.
///
/// This classification is intentionally independent of [`FrankenError`]'s
/// human-readable [`std::fmt::Display`] text. Call
/// [`FrankenError::database_image_publication_error_class`] only on an error
/// returned by a whole-image publication surface. Within that boundary, every
/// failure has exactly one of these outcomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DatabaseImagePublicationErrorClass {
    /// The source or guarded candidate generation changed before publication.
    ///
    /// No candidate bytes should be reused without rebuilding or revalidating
    /// them against the winning source generation.
    SourceChanged,
    /// Publication either stopped before source mutation or synchronously
    /// restored and verified the exact pre-publication source receipt.
    ///
    /// The failed candidate can be discarded without outcome reconciliation.
    PrecommitRolledBack,
    /// The publisher could not prove whether the source or candidate image is
    /// durable.
    ///
    /// Callers must retain recovery artifacts and reconcile from fresh,
    /// identity-bound handles before retrying or deleting the candidate.
    OutcomeIndeterminate,
}

/// Primary error type for FrankenSQLite operations.
///
/// Modeled after SQLite's error codes with Rust-idiomatic structure.
/// Follows the pattern from beads_rust: structured variants for common cases,
/// recovery hints for user-facing errors.
#[derive(Error, Debug)]
pub enum FrankenError {
    // === Database Errors ===
    /// Database file not found.
    #[error("database not found: '{path}'")]
    DatabaseNotFound { path: PathBuf },

    /// Database file is locked by another process.
    #[error("database is locked: '{path}'")]
    DatabaseLocked { path: PathBuf },

    /// Strict multi-process mode (frankensqlite#81) refused to silently
    /// proceed past an ambiguous concurrency state. The variant carries
    /// a human-readable `detail` describing the specific contract
    /// violation (e.g. "freelist trunk page %d exceeds db_size %d",
    /// "F_SETLK contention beyond busy_timeout", "WAL checkpoint in
    /// progress at open"). Returned only when the caller opted in via
    /// `ConnectionEnv::set_strict_multi_process(true)`; default
    /// best-effort mode preserves the existing behavior.
    #[error("multi-process contract violation: {detail}")]
    MultiProcessContractViolation { detail: String },

    /// Database file is corrupt.
    #[error("database disk image is malformed: {detail}")]
    DatabaseCorrupt { detail: String },

    /// A virtual table reported corrupt backing storage (`SQLITE_CORRUPT_VTAB`).
    /// Preserve the module's diagnostic, as SQLite's virtual-table API does.
    #[error("{detail}")]
    VirtualTableCorrupt { detail: String },

    /// Database file is not a valid SQLite database.
    #[error("file is not a database: '{path}'")]
    NotADatabase { path: PathBuf },

    /// The file does not begin with the header of a database (`SQLITE_NOTADB`).
    #[error("file is not a database: {detail}")]
    InvalidDatabaseHeader { detail: String },

    /// The on-disk `.fsqlite` format version is newer than this build supports.
    ///
    /// Refusing to open prevents a downgraded binary from silently corrupting a
    /// database written by a newer release — the rollback-safety handshake
    /// (bd-yaomh.6). `supported` is this build's
    /// `CURRENT_FSQLITE_FORMAT_VERSION`; `on_disk` is the version stored in the
    /// file. Maps to [`SQLITE_OPEN_NEWER_FORMAT`].
    #[error(
        "this database was written by a newer fsqlite ({supported} vs {on_disk}); refusing to open to prevent corruption. Either upgrade fsqlite or restore from a pre-upgrade backup"
    )]
    NewerFormat { on_disk: u32, supported: u32 },

    /// Another process has this WAL database open with an fsqlite engine that
    /// predates the cross-process WAL contract (0.3.x: no `-shm` commit
    /// publication or reader registration), so joining it could corrupt the
    /// file (bd-sz9j5). Detected from the peer's lock signature: it holds the
    /// namespace lease but neither the main-file WAL read lock nor the `-shm`
    /// DMS byte that every 0.4.x WAL connection holds. Maps to
    /// [`SQLITE_OPEN_INCOMPATIBLE_PEER`].
    #[error(
        "database '{path}' is open in another process by an older, incompatible fsqlite engine (0.3.x); refusing to join it to prevent corruption. Close or upgrade that process"
    )]
    IncompatiblePeerEngine { path: PathBuf },

    /// Database is full (max page count reached). The text is SQLite's
    /// `sqlite3ErrStr(SQLITE_FULL)`, which every SQLITE_FULL carries.
    #[error("database or disk is full")]
    DatabaseFull,

    /// Database schema has changed since the statement was prepared.
    #[error("database schema has changed")]
    SchemaChanged,

    // === I/O Errors ===
    /// File I/O error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Disk I/O error during database read.
    #[error("disk I/O error reading page {page}")]
    IoRead { page: u32 },

    /// Disk I/O error during database write.
    #[error("disk I/O error writing page {page}")]
    IoWrite { page: u32 },

    /// Short read (fewer bytes than expected).
    #[error("short read: expected {expected} bytes, got {actual}")]
    ShortRead { expected: usize, actual: usize },

    // === SQL Errors ===
    /// SQL syntax error.
    #[error("near \"{token}\": syntax error")]
    SyntaxError { token: String },

    /// SQL parsing error at a specific position.
    #[error("SQL error at offset {offset}: {detail}")]
    ParseError { offset: usize, detail: String },

    /// Strict PRAGMA handling rejected an unrecognized setting at execution.
    #[error("unknown pragma: {name}")]
    UnknownPragma {
        /// ASCII-lowercased name, including the qualifier but never the value.
        name: String,
    },

    /// Query executed successfully but produced no rows.
    #[error("query returned no rows")]
    QueryReturnedNoRows,

    /// Query executed successfully but produced more than one row.
    #[error("query returned more than one row")]
    QueryReturnedMultipleRows,

    /// No such table.
    #[error("no such table: {name}")]
    NoSuchTable { name: String },

    /// No such column.
    #[error("no such column: {name}")]
    NoSuchColumn { name: String },

    /// No such index.
    #[error("no such index: {name}")]
    NoSuchIndex { name: String },

    /// No such collation (`SQLITE_ERROR_MISSING_COLLSEQ`).
    #[error("no such collation sequence: {name}")]
    NoSuchCollation { name: String },

    /// Table already exists.
    #[error("table {name} already exists")]
    TableExists { name: String },

    /// Index already exists.
    #[error("index {name} already exists")]
    IndexExists { name: String },

    /// Ambiguous column reference.
    #[error("ambiguous column name: {name}")]
    AmbiguousColumn { name: String },

    // === Constraint Errors ===
    /// UNIQUE constraint violation.
    #[error("UNIQUE constraint failed: {columns}")]
    UniqueViolation { columns: String },

    /// NOT NULL constraint violation.
    #[error("NOT NULL constraint failed: {column}")]
    NotNullViolation { column: String },

    /// CHECK constraint violation.
    #[error("CHECK constraint failed: {name}")]
    CheckViolation { name: String },

    /// FOREIGN KEY constraint violation.
    #[error("FOREIGN KEY constraint failed")]
    ForeignKeyViolation,

    /// PRIMARY KEY constraint violation: a duplicate rowid / INTEGER PRIMARY
    /// KEY, or a conflict in the index that implements a PRIMARY KEY (a
    /// non-INTEGER PRIMARY KEY of a rowid table, or any WITHOUT ROWID table's
    /// PRIMARY KEY).
    ///
    /// Stock SQLite words this exactly like a UNIQUE violation ("UNIQUE
    /// constraint failed: t.a, t.b") and tells the two apart only by the
    /// extended code, SQLITE_CONSTRAINT_PRIMARYKEY (1555). `columns` is that
    /// qualified label. It is empty when the layer that raised the conflict
    /// has no schema (the B-tree, an FTS5 table); the message is then the bare
    /// "PRIMARY KEY constraint failed".
    #[error("{}", primary_key_violation_message(.columns))]
    PrimaryKeyViolation { columns: String },

    /// A duplicate rowid in a table whose rowid is hidden (no INTEGER PRIMARY
    /// KEY), e.g. `INSERT INTO t(rowid, a)` onto an existing rowid. Stock
    /// words it "UNIQUE constraint failed: t.rowid" under
    /// SQLITE_CONSTRAINT_ROWID (2579). The rowid is not a PRIMARY KEY there,
    /// so this is not [`Self::PrimaryKeyViolation`]. `table` is the table name.
    #[error("UNIQUE constraint failed: {table}.rowid")]
    RowidViolation { table: String },

    /// STRICT table datatype constraint violation (SQLITE_CONSTRAINT_DATATYPE).
    #[error("cannot store {actual} value in {column_type} column {column}")]
    DatatypeViolation {
        column: String,
        column_type: String,
        actual: String,
    },

    /// R-Tree bounding-box constraint violation: some dimension has min > max.
    ///
    /// `constraint` carries the SQLite-formatted `<table>.(<lo><=<hi>)` clause so
    /// the full message matches stock's `rtree constraint failed: r.(x0<=x1)`
    /// (SQLITE_CONSTRAINT / 19).
    #[error("rtree constraint failed: {constraint}")]
    RtreeConstraint { constraint: String },

    // === Transaction Errors ===
    /// Cannot start a transaction within a transaction.
    #[error("cannot start a transaction within a transaction")]
    NestedTransaction,

    /// No transaction is active.
    #[error("cannot commit - no transaction is active")]
    NoActiveTransaction,

    /// VACUUM cannot run while a transaction/savepoint is active.
    #[error("cannot VACUUM from within a transaction")]
    VacuumWithinTransaction,

    /// Transaction was rolled back due to constraint violation.
    #[error("transaction rolled back: {reason}")]
    TransactionRolledBack { reason: String },

    /// Whole-image publication crossed a durability boundary but could not
    /// prove either an exact rollback or a committed candidate.
    #[error("database image publication outcome is indeterminate: {detail}")]
    DatabaseImagePublicationOutcomeIndeterminate { detail: String },

    // === MVCC Errors ===
    /// Page-level write conflict (another transaction modified the same page).
    #[error("write conflict on page {page}: held by transaction {holder}")]
    WriteConflict { page: u32, holder: u64 },

    /// Serialization failure (first-committer-wins violation).
    #[error("serialization failure: page {page} was modified after snapshot")]
    SerializationFailure { page: u32 },

    /// Snapshot is too old (required versions have been garbage collected).
    #[error("snapshot too old: transaction {txn_id} is below GC horizon")]
    SnapshotTooOld { txn_id: u64 },

    // === BUSY ===
    /// Database is busy (the SQLite classic).
    #[error("database is busy")]
    Busy,

    /// Database is busy due to recovery.
    #[error("database is busy (recovery in progress)")]
    BusyRecovery,

    /// Concurrent transaction commit failed due to page conflict (SQLITE_BUSY_SNAPSHOT).
    /// Another transaction committed changes to pages in the write set since the
    /// snapshot was established.
    #[error("database is busy (snapshot conflict on pages: {conflicting_pages})")]
    BusySnapshot { conflicting_pages: String },

    /// BEGIN CONCURRENT is not available without fsqlite-shm (§5.6.6.2).
    #[error(
        "BEGIN CONCURRENT unavailable: fsqlite-shm not present (multi-writer MVCC requires shared memory coordination)"
    )]
    ConcurrentUnavailable,

    // === Type Errors ===
    /// Type mismatch in column access.
    #[error("type mismatch: expected {expected}, got {actual}")]
    TypeMismatch { expected: String, actual: String },

    /// Stock SQLite's bare "datatype mismatch" (SQLITE_MISMATCH), e.g. a
    /// non-integral explicit rowid / INTEGER PRIMARY KEY value or a
    /// non-integer LIMIT/OFFSET. Wire-identical to stock in both message
    /// and primary result code (20).
    #[error("datatype mismatch")]
    DatatypeMismatch,

    /// Integer overflow during computation.
    #[error("integer overflow")]
    IntegerOverflow,

    /// Value out of range.
    #[error("{what} out of range: {value}")]
    OutOfRange { what: String, value: String },

    // === Limit Errors ===
    /// String or BLOB exceeds the size limit (`sqlite3ErrStr(SQLITE_TOOBIG)`).
    #[error("string or blob too big")]
    TooBig,

    /// Too many columns.
    #[error("too many columns: {count} (max {max})")]
    TooManyColumns { count: usize, max: usize },

    /// SQL statement too long.
    #[error("SQL statement too long: {length} bytes (max {max})")]
    SqlTooLong { length: usize, max: usize },

    /// Expression tree too deep.
    #[error("expression tree too deep (max {max})")]
    ExpressionTooDeep { max: usize },

    /// A SQL trigger or foreign-key action exceeded the shared trigger-program
    /// recursion limit. The text is stock SQLite 3.54.1's, from both of its
    /// depth checks (`OP_Program` and `codeRowTrigger`).
    #[error("triggers nested too deep")]
    TriggerRecursionDepthExceeded,

    /// A statement expands views nested more deeply than the engine's view
    /// nesting limit, `max` views, or nests more than `max` SELECTs that run as
    /// statements of their own, which is all the running thread has stack for.
    /// The text is stock SQLite's.
    #[error("VIEWs and/or subqueries nested too deep")]
    ViewNestingTooDeep { max: usize },

    /// Too many attached databases.
    #[error("too many attached databases (max {max})")]
    TooManyAttached { max: usize },

    /// Too many function arguments.
    #[error("too many arguments to function {name}")]
    TooManyArguments { name: String },

    // === WAL Errors ===
    /// WAL file is corrupt.
    #[error("WAL file is corrupt: {detail}")]
    WalCorrupt { detail: String },

    /// WAL checkpoint failed.
    #[error("WAL checkpoint failed: {detail}")]
    CheckpointFailed { detail: String },

    /// Native ECS erasure-coded reconstruction exceeded its repair budget
    /// (insufficient intact symbols to recover a committed object).
    #[error(
        "native ECS repair budget exceeded for object {object_id}: surviving_symbols={surviving_symbols}, required_symbols={required_symbols} ({detail})"
    )]
    RepairBudgetExceeded {
        object_id: String,
        surviving_symbols: usize,
        required_symbols: usize,
        detail: String,
    },

    // === VFS Errors ===
    /// File locking failed.
    #[error("file locking failed: {detail}")]
    LockFailed { detail: String },

    /// Cannot open file.
    #[error("unable to open database file: '{path}'")]
    CannotOpen { path: PathBuf },

    // === Internal Errors ===
    /// Internal logic error (should never happen).
    #[error("internal error: {0}")]
    Internal(String),

    /// A synchronous streaming callback attempted to dispatch another
    /// operation through the same `AsyncConnection`. The dedicated worker is
    /// still producing that stream, so waiting for it here would deadlock.
    #[error(
        "cannot start another operation on an AsyncConnection while its synchronous row stream is active; use a separate connection or defer it until the callback returns"
    )]
    SynchronousStreamReentrancy,

    /// Operation is not supported by the current backend or configuration.
    #[error("unsupported operation")]
    Unsupported,

    /// Feature not yet implemented.
    #[error("not implemented: {0}")]
    NotImplemented(String),

    /// The operation was aborted: an `sqlite3_exec` callback asked to stop, or
    /// the operation's context was cancelled. The text is SQLite's for
    /// `SQLITE_ABORT` (`sqlite3ErrStr`).
    #[error("query aborted")]
    Abort,

    /// Authorization denied.
    #[error("authorization denied")]
    AuthDenied,

    /// Out of memory.
    #[error("out of memory")]
    OutOfMemory,

    /// The logical page-buffer ceiling was reached even after reclaiming
    /// eligible clean cache entries. This is deliberately distinct from
    /// [`Self::OutOfMemory`]: it describes configured pager capacity, not a
    /// host allocator failure.
    #[error(
        "page buffer capacity exhausted during {operation}: page_size={page_size}, max_buffers={max_buffers}, total_buffers={total_buffers}, available_buffers={available_buffers}, cached_clean={cached_clean}, cached_dirty={cached_dirty}, successful_evictions={successful_evictions}"
    )]
    PageBufferCapacityExhausted {
        operation: &'static str,
        page_size: usize,
        max_buffers: usize,
        total_buffers: usize,
        available_buffers: usize,
        cached_clean: usize,
        cached_dirty: usize,
        successful_evictions: usize,
    },

    /// SQL function domain/runtime error (analogous to `sqlite3_result_error`).
    #[error("{0}")]
    FunctionError(String),

    /// An application function that failed with a result code of its own, as
    /// `sqlite3_result_error_code` sets. `code` may be an extended code.
    #[error("{message}")]
    FunctionResultCode { code: i32, message: String },

    /// `RAISE(FAIL, msg)` (and, semantically, `INSERT/UPDATE OR FAIL`): the
    /// current statement fails, but rows already changed earlier in the same
    /// statement are KEPT — no statement-level rollback. This differs from
    /// `RAISE(ABORT)` (which surfaces as [`FrankenError::TriggerRaise`] and undoes the
    /// statement's prior rows) only in that the statement savepoint is released
    /// rather than rolled back, and an autocommit boundary commits rather than
    /// rolls back. Maps to `SQLITE_CONSTRAINT` (primary 19) and
    /// `SQLITE_CONSTRAINT_TRIGGER` (extended `19 | (7 << 8) = 1811`).
    #[error("{0}")]
    RaiseFail(String),

    /// Trigger `RAISE(ABORT, msg)` or `RAISE(ROLLBACK, msg)`: fails the
    /// statement (and, for `ROLLBACK`, rolls back the enclosing transaction)
    /// with primary error code `SQLITE_CONSTRAINT` (19) and extended code
    /// `SQLITE_CONSTRAINT_TRIGGER` (`19 | (7 << 8) = 1811`), matching stock
    /// SQLite's `OP_Halt P2=OE_Abort/OE_Rollback P3=SQLITE_CONSTRAINT_TRIGGER`.
    #[error("{0}")]
    TriggerRaise(String),

    /// `RAISE(ROLLBACK, msg)` reached inside a statement of a trigger program
    /// (stock's `OP_Halt P2=OE_Rollback`). The trigger runner ends the
    /// enclosing transaction and reports it as [`FrankenError::TriggerRaise`].
    #[error("{0}")]
    RaiseRollback(String),

    /// `RAISE(IGNORE)` reached inside a statement of a trigger program (stock's
    /// `OP_Halt P2=OE_Ignore`): the rows that statement already changed are
    /// kept, the rest of the trigger program is abandoned and a BEFORE
    /// trigger's row change is skipped. The trigger runner consumes it; only a
    /// program coded inside a trigger raises it, so outside one it can only
    /// mean the RAISE stock refuses there.
    #[error("RAISE() may only be used within a trigger-program")]
    RaiseIgnore,

    /// A background runtime worker failed and poisoned the shared database state.
    #[error("background worker failed: {0}")]
    BackgroundWorkerFailed(String),

    /// Attempt to write a read-only database or virtual table.
    #[error("attempt to write a readonly database")]
    ReadOnly,

    /// Interrupted by a cancellation-aware execution context.
    #[error("interrupted")]
    Interrupt,

    /// Execution error within the VDBE bytecode engine.
    #[error("VDBE execution error: {detail}")]
    VdbeExecutionError { detail: String },
}

/// SQLite result/error codes for wire protocol compatibility.
///
/// These match the numeric values from C SQLite's `sqlite3.h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum ErrorCode {
    /// Successful result.
    Ok = 0,
    /// Generic error.
    Error = 1,
    /// Internal logic error.
    Internal = 2,
    /// Access permission denied.
    Perm = 3,
    /// Callback requested abort.
    Abort = 4,
    /// Database file is locked.
    Busy = 5,
    /// Table is locked.
    Locked = 6,
    /// Out of memory.
    NoMem = 7,
    /// Attempt to write a read-only database.
    ReadOnly = 8,
    /// Interrupted by `sqlite3_interrupt()`.
    Interrupt = 9,
    /// Disk I/O error.
    IoErr = 10,
    /// Database disk image is malformed.
    Corrupt = 11,
    /// Not found (internal).
    NotFound = 12,
    /// Database or disk is full.
    Full = 13,
    /// Unable to open database file.
    CantOpen = 14,
    /// Locking protocol error.
    Protocol = 15,
    /// (Not used).
    Empty = 16,
    /// Database schema has changed.
    Schema = 17,
    /// String or BLOB exceeds size limit.
    TooBig = 18,
    /// Constraint violation.
    Constraint = 19,
    /// Data type mismatch.
    Mismatch = 20,
    /// Library used incorrectly.
    Misuse = 21,
    /// OS feature not available.
    NoLfs = 22,
    /// Authorization denied.
    Auth = 23,
    /// Not used.
    Format = 24,
    /// Bind parameter out of range.
    Range = 25,
    /// Not a database file.
    NotADb = 26,
    /// Notification (not an error).
    Notice = 27,
    /// Warning (not an error).
    Warning = 28,
    /// `sqlite3_step()` has another row ready.
    Row = 100,
    /// `sqlite3_step()` has finished executing.
    Done = 101,
}

impl ErrorCode {
    /// The primary code of a possibly extended result code. A code SQLite does
    /// not define counts as [`Self::Error`].
    #[must_use]
    pub const fn from_result_code(code: i32) -> Self {
        match code & 0xff {
            0 => Self::Ok,
            2 => Self::Internal,
            3 => Self::Perm,
            4 => Self::Abort,
            5 => Self::Busy,
            6 => Self::Locked,
            7 => Self::NoMem,
            8 => Self::ReadOnly,
            9 => Self::Interrupt,
            10 => Self::IoErr,
            11 => Self::Corrupt,
            12 => Self::NotFound,
            13 => Self::Full,
            14 => Self::CantOpen,
            15 => Self::Protocol,
            16 => Self::Empty,
            17 => Self::Schema,
            18 => Self::TooBig,
            19 => Self::Constraint,
            20 => Self::Mismatch,
            21 => Self::Misuse,
            22 => Self::NoLfs,
            23 => Self::Auth,
            24 => Self::Format,
            25 => Self::Range,
            26 => Self::NotADb,
            27 => Self::Notice,
            28 => Self::Warning,
            100 => Self::Row,
            101 => Self::Done,
            _ => Self::Error,
        }
    }

    /// The text `sqlite3_errstr` has for a possibly extended result code.
    #[must_use]
    pub const fn message(code: i32) -> &'static str {
        // The codes SQLite compares whole: SQLITE_ABORT_ROLLBACK is the one
        // extended code with a text of its own, and an extended form of ROW or
        // DONE has none.
        match code {
            516 => return "abort due to ROLLBACK",
            100 => return "another row available",
            101 => return "no more rows available",
            _ => {}
        }
        match code & 0xff {
            0 => "not an error",
            1 => "SQL logic error",
            3 => "access permission denied",
            4 => "query aborted",
            5 => "database is locked",
            6 => "database table is locked",
            7 => "out of memory",
            8 => "attempt to write a readonly database",
            9 => "interrupted",
            10 => "disk I/O error",
            11 => "database disk image is malformed",
            12 => "unknown operation",
            13 => "database or disk is full",
            14 => "unable to open database file",
            15 => "locking protocol",
            17 => "database schema has changed",
            18 => "string or blob too big",
            19 => "constraint failed",
            20 => "datatype mismatch",
            21 => "bad parameter or other API misuse",
            23 => "authorization denied",
            25 => "column index out of range",
            26 => "file is not a database",
            27 => "notification message",
            28 => "warning message",
            _ => "unknown error",
        }
    }
}

/// Extended result code for a refused open due to a newer on-disk `.fsqlite`
/// format version (rollback-safety handshake, bd-yaomh.6).
///
/// FrankenSQLite-private extended code built on the `SQLITE_CANTOPEN` (14) base,
/// following SQLite's `extended = (ext_num << 8) | base` convention:
/// `14 | (0x7F << 8) = 32526`. The high private `ext_num` (`0x7F`) sits far
/// above stock SQLite's `SQLITE_CANTOPEN_*` extended codes (max 6), so it can
/// never collide with them. Returned by
/// [`FrankenError::extended_error_code`] for [`FrankenError::NewerFormat`],
/// whose primary code is [`ErrorCode::CantOpen`].
pub const SQLITE_OPEN_NEWER_FORMAT: i32 = 0x0E | (0x7F << 8);

/// Extended result code for a refused open beside a live, older fsqlite engine
/// that does not speak the cross-process WAL contract (bd-sz9j5).
///
/// FrankenSQLite-private extended code on the `SQLITE_CANTOPEN` (14) base:
/// `14 | (0x7E << 8) = 32270`, next to [`SQLITE_OPEN_NEWER_FORMAT`]. Returned by
/// [`FrankenError::extended_error_code`] for
/// [`FrankenError::IncompatiblePeerEngine`].
pub const SQLITE_OPEN_INCOMPATIBLE_PEER: i32 = 0x0E | (0x7E << 8);

/// Extended result code for native ECS repair-budget exhaustion
/// (`SQLITE_CORRUPT` base = 11, private ext = `0x7D` → `32011`).
///
/// Returned by [`FrankenError::extended_error_code`] for
/// [`FrankenError::RepairBudgetExceeded`].
pub const SQLITE_CORRUPT_REPAIR_BUDGET: i32 = 0x0B | (0x7D << 8);

/// `SQLITE_CONSTRAINT_PRIMARYKEY`: `19 | (6 << 8) = 1555`.
///
/// The extended code of [`FrankenError::PrimaryKeyViolation`]. A VDBE
/// constraint halt that carries it is a PRIMARY KEY conflict, as stock's
/// `OP_Halt` P1 does.
pub const SQLITE_CONSTRAINT_PRIMARYKEY: i32 = 0x13 | (6 << 8);

/// `SQLITE_CONSTRAINT_UNIQUE`: `19 | (8 << 8) = 2067`.
pub const SQLITE_CONSTRAINT_UNIQUE: i32 = 0x13 | (8 << 8);

/// `SQLITE_CONSTRAINT_ROWID`: `19 | (10 << 8) = 2579`.
///
/// The extended code of [`FrankenError::RowidViolation`], a duplicate hidden
/// rowid. A VDBE constraint halt that carries it is such a conflict.
pub const SQLITE_CONSTRAINT_ROWID: i32 = 0x13 | (10 << 8);

/// The message of [`FrankenError::PrimaryKeyViolation`]: stock's "UNIQUE
/// constraint failed: <columns>", or the bare "PRIMARY KEY constraint failed"
/// when the raising layer could not name the columns.
fn primary_key_violation_message(columns: &str) -> String {
    if columns.is_empty() {
        "PRIMARY KEY constraint failed".to_owned()
    } else {
        format!("UNIQUE constraint failed: {columns}")
    }
}

impl FrankenError {
    /// Whether this is a uniqueness conflict: a UNIQUE, PRIMARY KEY or rowid
    /// violation. Conflict resolution (OR IGNORE / OR REPLACE, UPSERT,
    /// changeset conflict handlers) treats them alike; only the extended code
    /// tells them apart.
    #[must_use]
    pub const fn is_unique_conflict(&self) -> bool {
        matches!(
            self,
            Self::UniqueViolation { .. }
                | Self::PrimaryKeyViolation { .. }
                | Self::RowidViolation { .. }
        )
    }

    /// Whether this error indicates native ECS erasure-coding repair budget
    /// exhaustion (too many symbols were lost/corrupted to reconstruct).
    #[must_use]
    pub const fn is_repair_budget_exceeded(&self) -> bool {
        matches!(self, Self::RepairBudgetExceeded { .. })
    }

    /// Map this error to a SQLite error code for compatibility.
    #[allow(clippy::match_same_arms)]
    pub const fn error_code(&self) -> ErrorCode {
        match self {
            Self::DatabaseNotFound { .. } | Self::CannotOpen { .. } => ErrorCode::CantOpen,
            Self::DatabaseLocked { .. } | Self::MultiProcessContractViolation { .. } => {
                ErrorCode::Busy
            }
            Self::DatabaseCorrupt { .. }
            | Self::VirtualTableCorrupt { .. }
            | Self::WalCorrupt { .. }
            | Self::RepairBudgetExceeded { .. } => ErrorCode::Corrupt,
            Self::NotADatabase { .. } | Self::InvalidDatabaseHeader { .. } => ErrorCode::NotADb,
            // Refusing to open a newer on-disk format is an open failure
            // (SQLITE_CANTOPEN base); see `SQLITE_OPEN_NEWER_FORMAT` for the
            // FrankenSQLite-private extended code (bd-yaomh.6).
            Self::NewerFormat { .. } | Self::IncompatiblePeerEngine { .. } => ErrorCode::CantOpen,
            Self::DatabaseFull => ErrorCode::Full,
            Self::SchemaChanged => ErrorCode::Schema,
            Self::Io(_)
            | Self::IoRead { .. }
            | Self::IoWrite { .. }
            | Self::ShortRead { .. }
            | Self::CheckpointFailed { .. } => ErrorCode::IoErr,
            Self::SyntaxError { .. }
            | Self::ParseError { .. }
            | Self::UnknownPragma { .. }
            | Self::QueryReturnedNoRows
            | Self::QueryReturnedMultipleRows
            | Self::NoSuchTable { .. }
            | Self::NoSuchColumn { .. }
            | Self::NoSuchIndex { .. }
            | Self::NoSuchCollation { .. }
            | Self::TableExists { .. }
            | Self::IndexExists { .. }
            | Self::AmbiguousColumn { .. }
            | Self::NestedTransaction
            | Self::VacuumWithinTransaction
            | Self::NoActiveTransaction
            | Self::TransactionRolledBack { .. }
            | Self::TooManyColumns { .. }
            | Self::SqlTooLong { .. }
            | Self::ExpressionTooDeep { .. }
            | Self::TriggerRecursionDepthExceeded
            | Self::ViewNestingTooDeep { .. }
            | Self::TooManyAttached { .. }
            | Self::TooManyArguments { .. }
            | Self::NotImplemented(_)
            | Self::FunctionError(_)
            | Self::BackgroundWorkerFailed(_)
            | Self::ConcurrentUnavailable
            | Self::RaiseIgnore
            // Stock raises "integer overflow" (abs, sum, window sum) through
            // sqlite3_result_error: SQLITE_ERROR, not SQLITE_RANGE, which it
            // keeps for a bind index out of range (bd-w4pr1.33).
            | Self::IntegerOverflow => ErrorCode::Error,
            Self::UniqueViolation { .. }
            | Self::NotNullViolation { .. }
            | Self::CheckViolation { .. }
            | Self::ForeignKeyViolation
            | Self::PrimaryKeyViolation { .. }
            | Self::RowidViolation { .. }
            | Self::DatatypeViolation { .. }
            | Self::RtreeConstraint { .. }
            | Self::TriggerRaise(_)
            | Self::RaiseRollback(_)
            | Self::RaiseFail(_) => ErrorCode::Constraint,
            Self::WriteConflict { .. }
            | Self::SerializationFailure { .. }
            | Self::Busy
            | Self::BusyRecovery
            | Self::BusySnapshot { .. }
            | Self::SnapshotTooOld { .. }
            | Self::LockFailed { .. } => ErrorCode::Busy,
            Self::TypeMismatch { .. } | Self::DatatypeMismatch => ErrorCode::Mismatch,
            Self::OutOfRange { .. } => ErrorCode::Range,
            Self::TooBig => ErrorCode::TooBig,
            Self::Internal(_) | Self::DatabaseImagePublicationOutcomeIndeterminate { .. } => {
                ErrorCode::Internal
            }
            Self::SynchronousStreamReentrancy => ErrorCode::Misuse,
            Self::Abort => ErrorCode::Abort,
            Self::AuthDenied => ErrorCode::Auth,
            Self::OutOfMemory | Self::PageBufferCapacityExhausted { .. } => ErrorCode::NoMem,
            Self::Unsupported => ErrorCode::NoLfs,
            Self::ReadOnly => ErrorCode::ReadOnly,
            Self::Interrupt => ErrorCode::Interrupt,
            Self::VdbeExecutionError { .. } => ErrorCode::Error,
            Self::FunctionResultCode { code, .. } => ErrorCode::from_result_code(*code),
        }
    }

    /// Whether the user can likely fix this without code changes.
    pub const fn is_user_recoverable(&self) -> bool {
        matches!(
            self,
            Self::DatabaseNotFound { .. }
                | Self::DatabaseLocked { .. }
                | Self::Busy
                | Self::BusyRecovery
                | Self::BusySnapshot { .. }
                | Self::Unsupported
                | Self::SyntaxError { .. }
                | Self::ParseError { .. }
                | Self::UnknownPragma { .. }
                | Self::QueryReturnedNoRows
                | Self::QueryReturnedMultipleRows
                | Self::NoSuchTable { .. }
                | Self::NoSuchColumn { .. }
                | Self::TypeMismatch { .. }
                | Self::DatatypeMismatch
                | Self::PageBufferCapacityExhausted { .. }
                | Self::CannotOpen { .. }
        )
    }

    /// Human-friendly suggestion for fixing this error.
    pub const fn suggestion(&self) -> Option<&'static str> {
        match self {
            Self::DatabaseNotFound { .. } => Some("Check the file path or create a new database"),
            Self::DatabaseLocked { .. } => {
                Some("Close other connections or wait for the lock to be released")
            }
            Self::Busy | Self::BusyRecovery => Some("Retry the operation after a short delay"),
            Self::BusySnapshot { .. } => {
                Some("Retry the transaction; another writer committed to the same pages")
            }
            Self::WriteConflict { .. } | Self::SerializationFailure { .. } => {
                Some("Retry the transaction; the conflict is transient")
            }
            Self::SnapshotTooOld { .. } => Some("Begin a new transaction to get a fresh snapshot"),
            Self::DatabaseCorrupt { .. } => {
                Some("Run PRAGMA integrity_check; restore from backup if needed")
            }
            Self::RepairBudgetExceeded { .. } => Some(
                "Storage damage exceeded the native ECS repair budget; restore from backup or increase repair overhead",
            ),
            Self::TooBig => Some("Reduce the size of the value being inserted"),
            Self::NotImplemented(_) => Some("This feature is not yet available in FrankenSQLite"),
            Self::ConcurrentUnavailable => Some(
                "Use a filesystem that supports shared memory, or use BEGIN (serialized) instead",
            ),
            Self::BackgroundWorkerFailed(_) => {
                Some("Close and reopen the database; inspect the logged worker failure details")
            }
            Self::QueryReturnedNoRows => Some("Use query() when zero rows are acceptable"),
            Self::QueryReturnedMultipleRows => {
                Some("Use query() when multiple rows are acceptable, or tighten the query")
            }
            Self::PageBufferCapacityExhausted { .. } => Some(
                "Finish or roll back active transactions, then retry; inspect page-buffer diagnostics before raising the configured limit",
            ),
            Self::SynchronousStreamReentrancy => Some(
                "Use a separate connection inside the row callback, or defer the operation until streaming returns",
            ),
            _ => None,
        }
    }

    /// Whether this is a transient error that may succeed on retry.
    pub const fn is_transient(&self) -> bool {
        matches!(
            self,
            Self::Busy
                | Self::BusyRecovery
                | Self::BusySnapshot { .. }
                | Self::DatabaseLocked { .. }
                | Self::WriteConflict { .. }
                | Self::SerializationFailure { .. }
                | Self::PageBufferCapacityExhausted { .. }
        )
    }

    /// Classify an error returned by whole-database-image publication.
    ///
    /// This method must only be called for an error returned by
    /// [`crate::FrankenError`]-producing whole-image publication surfaces:
    /// `Connection::publish_database_image`,
    /// `Connection::publish_database_image_from_receipt`,
    /// `Connection::publish_database_image_from_receipt_with_bounded_validation`,
    /// or the corresponding pager publication primitive. Those surfaces enforce
    /// the invariant that:
    ///
    /// - [`Self::BusySnapshot`] means a guarded source or candidate generation
    ///   changed before publication;
    /// - [`Self::DatabaseImagePublicationOutcomeIndeterminate`] means neither
    ///   exact rollback nor durable commit could be proven; and
    /// - every other returned error happened before source mutation or after an
    ///   exact, synchronously verified rollback.
    ///
    /// The result is a typed contract; callers must not parse [`Self`]'s
    /// display text to decide whether cleanup or retry is safe.
    #[must_use]
    pub const fn database_image_publication_error_class(
        &self,
    ) -> DatabaseImagePublicationErrorClass {
        match self {
            Self::BusySnapshot { .. } => DatabaseImagePublicationErrorClass::SourceChanged,
            Self::DatabaseImagePublicationOutcomeIndeterminate { .. } => {
                DatabaseImagePublicationErrorClass::OutcomeIndeterminate
            }
            _ => DatabaseImagePublicationErrorClass::PrecommitRolledBack,
        }
    }

    /// Get the process exit code for this error (for CLI use).
    pub const fn exit_code(&self) -> i32 {
        self.error_code() as i32
    }

    /// Get the extended SQLite error code.
    ///
    /// SQLite extended error codes encode additional information in the upper bits:
    /// `extended_code = (ext_num << 8) | base_code`
    ///
    /// For most errors, this returns the base error code. For BUSY variants:
    /// - `Busy` → 5 (SQLITE_BUSY)
    /// - `BusyRecovery` → 261 (SQLITE_BUSY_RECOVERY = 5 | (1 << 8))
    /// - `BusySnapshot` → 517 (SQLITE_BUSY_SNAPSHOT = 5 | (2 << 8))
    pub const fn extended_error_code(&self) -> i32 {
        match self {
            // SQLITE_ERROR_MISSING_COLLSEQ = 257
            Self::NoSuchCollation { .. } => 0x01 | (1 << 8),
            // SQLITE_CORRUPT_VTAB = 267
            Self::VirtualTableCorrupt { .. } => 0x0b | (1 << 8),
            Self::Busy => 5,                           // SQLITE_BUSY
            Self::BusyRecovery => 5 | (1 << 8),        // SQLITE_BUSY_RECOVERY = 261
            Self::BusySnapshot { .. } => 5 | (2 << 8), // SQLITE_BUSY_SNAPSHOT = 517
            // SQLITE_CONSTRAINT_TRIGGER = 1811
            Self::TriggerRaise(_) | Self::RaiseRollback(_) | Self::RaiseFail(_) => 0x13 | (7 << 8),
            Self::DatatypeViolation { .. } => 3091, // SQLITE_CONSTRAINT_DATATYPE
            // Applications match these (rusqlite's `extended_code`), e.g.
            // SQLITE_CONSTRAINT_UNIQUE to detect a duplicate insert.
            Self::CheckViolation { .. } => 0x13 | (1 << 8), // SQLITE_CONSTRAINT_CHECK = 275
            Self::ForeignKeyViolation => 0x13 | (3 << 8),   // SQLITE_CONSTRAINT_FOREIGNKEY = 787
            Self::NotNullViolation { .. } => 0x13 | (5 << 8), // SQLITE_CONSTRAINT_NOTNULL = 1299
            Self::PrimaryKeyViolation { .. } => SQLITE_CONSTRAINT_PRIMARYKEY, // 1555
            Self::UniqueViolation { .. } => SQLITE_CONSTRAINT_UNIQUE, // 2067
            Self::RowidViolation { .. } => SQLITE_CONSTRAINT_ROWID, // 2579
            Self::NewerFormat { .. } => SQLITE_OPEN_NEWER_FORMAT, // 14 | (0x7F << 8) = 32526
            // 14 | (0x7E << 8) = 32270
            Self::IncompatiblePeerEngine { .. } => SQLITE_OPEN_INCOMPATIBLE_PEER,
            // 11 | (0x7D << 8) = 32011
            Self::RepairBudgetExceeded { .. } => SQLITE_CORRUPT_REPAIR_BUDGET,
            Self::FunctionResultCode { code, .. } => *code,
            _ => self.error_code() as i32,
        }
    }

    /// Create a syntax error.
    pub fn syntax(token: impl Into<String>) -> Self {
        Self::SyntaxError {
            token: token.into(),
        }
    }

    /// Create a parse error.
    pub fn parse(offset: usize, detail: impl Into<String>) -> Self {
        Self::ParseError {
            offset,
            detail: detail.into(),
        }
    }

    /// Create an internal error.
    pub fn internal(msg: impl Into<String>) -> Self {
        Self::Internal(msg.into())
    }

    /// Create a not-implemented error.
    pub fn not_implemented(feature: impl Into<String>) -> Self {
        Self::NotImplemented(feature.into())
    }

    /// Create a function domain error.
    pub fn function_error(msg: impl Into<String>) -> Self {
        Self::FunctionError(msg.into())
    }
}

/// Result type alias using `FrankenError`.
pub type Result<T> = std::result::Result<T, FrankenError>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_display() {
        let err = FrankenError::syntax("SELEC");
        assert_eq!(err.to_string(), r#"near "SELEC": syntax error"#);
    }

    #[test]
    fn error_display_corrupt() {
        let err = FrankenError::DatabaseCorrupt {
            detail: "invalid page header".to_owned(),
        };
        assert_eq!(
            err.to_string(),
            "database disk image is malformed: invalid page header"
        );
    }

    #[test]
    fn database_image_publication_error_class_is_typed_not_display_parsed() {
        let source_changed = FrankenError::BusySnapshot {
            conflicting_pages: "arbitrary generation mismatch detail".to_owned(),
        };
        let safe_failure = FrankenError::Internal(
            "this wording deliberately says outcome is indeterminate but is not the typed variant"
                .to_owned(),
        );
        let indeterminate = FrankenError::DatabaseImagePublicationOutcomeIndeterminate {
            detail: "arbitrary durability detail with no magic phrase".to_owned(),
        };

        assert_eq!(
            source_changed.database_image_publication_error_class(),
            DatabaseImagePublicationErrorClass::SourceChanged
        );
        assert_eq!(
            safe_failure.database_image_publication_error_class(),
            DatabaseImagePublicationErrorClass::PrecommitRolledBack
        );
        assert_eq!(
            indeterminate.database_image_publication_error_class(),
            DatabaseImagePublicationErrorClass::OutcomeIndeterminate
        );
        assert_eq!(indeterminate.error_code(), ErrorCode::Internal);
        assert!(!indeterminate.is_transient());
    }

    #[test]
    fn error_display_write_conflict() {
        let err = FrankenError::WriteConflict {
            page: 42,
            holder: 7,
        };
        assert_eq!(
            err.to_string(),
            "write conflict on page 42: held by transaction 7"
        );
    }

    #[test]
    fn page_buffer_capacity_error_is_structured_and_retryable() {
        let error = FrankenError::PageBufferCapacityExhausted {
            operation: "transaction_write_stage",
            page_size: 4096,
            max_buffers: 8,
            total_buffers: 8,
            available_buffers: 0,
            cached_clean: 0,
            cached_dirty: 8,
            successful_evictions: 0,
        };

        assert_eq!(error.error_code(), ErrorCode::NoMem);
        assert!(error.is_user_recoverable());
        assert!(error.is_transient());
        assert!(error.suggestion().is_some());
        assert_eq!(
            error.to_string(),
            "page buffer capacity exhausted during transaction_write_stage: page_size=4096, max_buffers=8, total_buffers=8, available_buffers=0, cached_clean=0, cached_dirty=8, successful_evictions=0"
        );
    }

    #[test]
    fn error_code_mapping() {
        assert_eq!(FrankenError::syntax("x").error_code(), ErrorCode::Error);
        assert_eq!(
            FrankenError::QueryReturnedNoRows.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::QueryReturnedMultipleRows.error_code(),
            ErrorCode::Error
        );
        assert_eq!(FrankenError::Busy.error_code(), ErrorCode::Busy);
        assert_eq!(FrankenError::Abort.error_code(), ErrorCode::Abort);
        assert_eq!(
            FrankenError::DatabaseCorrupt {
                detail: String::new()
            }
            .error_code(),
            ErrorCode::Corrupt
        );
        assert_eq!(FrankenError::DatabaseFull.error_code(), ErrorCode::Full);
        assert_eq!(FrankenError::TooBig.error_code(), ErrorCode::TooBig);
        assert_eq!(FrankenError::OutOfMemory.error_code(), ErrorCode::NoMem);
        assert_eq!(FrankenError::AuthDenied.error_code(), ErrorCode::Auth);
    }

    #[test]
    fn user_recoverable() {
        assert!(FrankenError::Busy.is_user_recoverable());
        assert!(FrankenError::QueryReturnedNoRows.is_user_recoverable());
        assert!(FrankenError::QueryReturnedMultipleRows.is_user_recoverable());
        assert!(FrankenError::syntax("x").is_user_recoverable());
        assert!(!FrankenError::internal("bug").is_user_recoverable());
        assert!(!FrankenError::DatabaseFull.is_user_recoverable());
    }

    #[test]
    fn is_transient() {
        assert!(FrankenError::Busy.is_transient());
        assert!(FrankenError::BusyRecovery.is_transient());
        assert!(FrankenError::WriteConflict { page: 1, holder: 1 }.is_transient());
        assert!(!FrankenError::DatabaseFull.is_transient());
        assert!(!FrankenError::syntax("x").is_transient());
    }

    #[test]
    fn suggestions() {
        assert!(FrankenError::Busy.suggestion().is_some());
        assert!(FrankenError::not_implemented("CTE").suggestion().is_some());
        assert!(
            FrankenError::QueryReturnedMultipleRows
                .suggestion()
                .is_some()
        );
        assert!(FrankenError::DatabaseFull.suggestion().is_none());
    }

    #[test]
    fn unknown_pragma_is_a_recoverable_sql_error() {
        let error = FrankenError::UnknownPragma {
            name: "main.jounral_mode".to_owned(),
        };
        assert_eq!(error.to_string(), "unknown pragma: main.jounral_mode");
        assert_eq!(error.error_code(), ErrorCode::Error);
        assert!(error.is_user_recoverable());
    }

    #[test]
    fn convenience_constructors() {
        // Keep test strings clearly non-sensitive so UBS doesn't flag them as secrets.
        let expected_kw = "kw_where";
        let err = FrankenError::syntax(expected_kw);
        assert!(matches!(
            err,
            FrankenError::SyntaxError { token: got_kw } if got_kw == expected_kw
        ));

        let err = FrankenError::parse(42, "unexpected token");
        assert!(matches!(err, FrankenError::ParseError { offset: 42, .. }));

        let err = FrankenError::internal("assertion failed");
        let actual = match &err {
            FrankenError::Internal(msg) => Some(msg.as_str()),
            _ => None,
        };
        assert_eq!(actual, Some("assertion failed"));

        let err = FrankenError::not_implemented("window functions");
        let actual = match &err {
            FrankenError::NotImplemented(msg) => Some(msg.as_str()),
            _ => None,
        };
        assert_eq!(actual, Some("window functions"));
    }

    #[test]
    fn io_error_from() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "file missing");
        let err: FrankenError = io_err.into();
        assert!(matches!(err, FrankenError::Io(_)));
        assert_eq!(err.error_code(), ErrorCode::IoErr);
    }

    #[test]
    fn error_code_values() {
        assert_eq!(ErrorCode::Ok as i32, 0);
        assert_eq!(ErrorCode::Error as i32, 1);
        assert_eq!(ErrorCode::Busy as i32, 5);
        assert_eq!(ErrorCode::Constraint as i32, 19);
        assert_eq!(ErrorCode::Row as i32, 100);
        assert_eq!(ErrorCode::Done as i32, 101);
    }

    #[test]
    fn exit_code() {
        assert_eq!(FrankenError::Busy.exit_code(), 5);
        assert_eq!(FrankenError::internal("x").exit_code(), 2);
        assert_eq!(FrankenError::syntax("x").exit_code(), 1);
    }

    #[test]
    fn extended_error_codes() {
        // Base SQLITE_BUSY = 5
        assert_eq!(FrankenError::Busy.extended_error_code(), 5);
        assert_eq!(FrankenError::Busy.error_code(), ErrorCode::Busy);

        // SQLITE_BUSY_RECOVERY = 5 | (1 << 8) = 261
        assert_eq!(FrankenError::BusyRecovery.extended_error_code(), 261);
        assert_eq!(FrankenError::BusyRecovery.error_code(), ErrorCode::Busy);

        // SQLITE_BUSY_SNAPSHOT = 5 | (2 << 8) = 517
        let busy_snapshot = FrankenError::BusySnapshot {
            conflicting_pages: "1, 2, 3".to_owned(),
        };
        assert_eq!(busy_snapshot.extended_error_code(), 517);
        assert_eq!(busy_snapshot.error_code(), ErrorCode::Busy);

        // All three share the same base error code but distinct extended codes
        assert_eq!(FrankenError::Busy.error_code(), ErrorCode::Busy);
        assert_eq!(FrankenError::BusyRecovery.error_code(), ErrorCode::Busy);
        assert_eq!(busy_snapshot.error_code(), ErrorCode::Busy);
        assert_ne!(
            FrankenError::Busy.extended_error_code(),
            busy_snapshot.extended_error_code()
        );
        assert_ne!(
            FrankenError::BusyRecovery.extended_error_code(),
            busy_snapshot.extended_error_code()
        );
    }

    #[test]
    fn virtual_table_corruption_preserves_module_diagnostic_and_code() {
        let detail = "fts5: missing row 2 from content table 'main'.'docs'";
        let error = FrankenError::VirtualTableCorrupt {
            detail: detail.to_owned(),
        };
        assert_eq!(error.to_string(), detail);
        assert_eq!(error.error_code(), ErrorCode::Corrupt);
        assert_eq!(error.extended_error_code(), 267);
        assert_eq!(error.extended_error_code() & 0xff, 11);
        assert!(!error.is_transient());
    }

    #[test]
    fn constraint_errors() {
        let err = FrankenError::UniqueViolation {
            columns: "users.email".to_owned(),
        };
        assert_eq!(err.to_string(), "UNIQUE constraint failed: users.email");
        assert_eq!(err.error_code(), ErrorCode::Constraint);

        let err = FrankenError::NotNullViolation {
            column: "name".to_owned(),
        };
        assert_eq!(err.to_string(), "NOT NULL constraint failed: name");

        assert_eq!(
            FrankenError::ForeignKeyViolation.to_string(),
            "FOREIGN KEY constraint failed"
        );
    }

    #[test]
    fn mvcc_errors() {
        let err = FrankenError::WriteConflict {
            page: 5,
            holder: 10,
        };
        assert!(err.is_transient());
        assert_eq!(err.error_code(), ErrorCode::Busy);

        let err = FrankenError::SerializationFailure { page: 5 };
        assert!(err.is_transient());

        let err = FrankenError::SnapshotTooOld { txn_id: 42 };
        assert!(!err.is_transient());
        assert!(err.suggestion().is_some());
    }

    // ---- Additional comprehensive tests for bd-2ddl coverage ----

    #[test]
    fn display_database_not_found() {
        let err = FrankenError::DatabaseNotFound {
            path: PathBuf::from("/tmp/test.db"),
        };
        assert_eq!(err.to_string(), "database not found: '/tmp/test.db'");
    }

    #[test]
    fn display_database_locked() {
        let err = FrankenError::DatabaseLocked {
            path: PathBuf::from("/tmp/test.db"),
        };
        assert_eq!(err.to_string(), "database is locked: '/tmp/test.db'");
    }

    #[test]
    fn display_not_a_database() {
        let err = FrankenError::NotADatabase {
            path: PathBuf::from("/tmp/random.bin"),
        };
        assert_eq!(err.to_string(), "file is not a database: '/tmp/random.bin'");
    }

    #[test]
    fn display_database_full() {
        assert_eq!(
            FrankenError::DatabaseFull.to_string(),
            "database or disk is full"
        );
    }

    #[test]
    fn display_schema_changed() {
        assert_eq!(
            FrankenError::SchemaChanged.to_string(),
            "database schema has changed"
        );
    }

    #[test]
    fn display_io_read_write() {
        let err = FrankenError::IoRead { page: 17 };
        assert_eq!(err.to_string(), "disk I/O error reading page 17");

        let err = FrankenError::IoWrite { page: 42 };
        assert_eq!(err.to_string(), "disk I/O error writing page 42");
    }

    #[test]
    fn display_short_read() {
        let err = FrankenError::ShortRead {
            expected: 4096,
            actual: 2048,
        };
        assert_eq!(err.to_string(), "short read: expected 4096 bytes, got 2048");
    }

    #[test]
    fn display_no_such_table_column_index() {
        assert_eq!(
            FrankenError::NoSuchTable {
                name: "users".to_owned()
            }
            .to_string(),
            "no such table: users"
        );
        assert_eq!(
            FrankenError::NoSuchColumn {
                name: "email".to_owned()
            }
            .to_string(),
            "no such column: email"
        );
        assert_eq!(
            FrankenError::NoSuchIndex {
                name: "idx_email".to_owned()
            }
            .to_string(),
            "no such index: idx_email"
        );
    }

    #[test]
    fn display_already_exists() {
        assert_eq!(
            FrankenError::TableExists {
                name: "t1".to_owned()
            }
            .to_string(),
            "table t1 already exists"
        );
        assert_eq!(
            FrankenError::IndexExists {
                name: "i1".to_owned()
            }
            .to_string(),
            "index i1 already exists"
        );
    }

    #[test]
    fn display_ambiguous_column() {
        let err = FrankenError::AmbiguousColumn {
            name: "id".to_owned(),
        };
        assert_eq!(err.to_string(), "ambiguous column name: id");
    }

    #[test]
    fn display_transaction_errors() {
        assert_eq!(
            FrankenError::NestedTransaction.to_string(),
            "cannot start a transaction within a transaction"
        );
        assert_eq!(
            FrankenError::NoActiveTransaction.to_string(),
            "cannot commit - no transaction is active"
        );
        assert_eq!(
            FrankenError::VacuumWithinTransaction.to_string(),
            "cannot VACUUM from within a transaction"
        );
        assert_eq!(
            FrankenError::TransactionRolledBack {
                reason: "constraint".to_owned()
            }
            .to_string(),
            "transaction rolled back: constraint"
        );
    }

    #[test]
    fn display_serialization_failure() {
        let err = FrankenError::SerializationFailure { page: 99 };
        assert_eq!(
            err.to_string(),
            "serialization failure: page 99 was modified after snapshot"
        );
    }

    #[test]
    fn display_snapshot_too_old() {
        let err = FrankenError::SnapshotTooOld { txn_id: 100 };
        assert_eq!(
            err.to_string(),
            "snapshot too old: transaction 100 is below GC horizon"
        );
    }

    #[test]
    fn display_busy_variants() {
        assert_eq!(FrankenError::Busy.to_string(), "database is busy");
        assert_eq!(
            FrankenError::BusyRecovery.to_string(),
            "database is busy (recovery in progress)"
        );
    }

    #[test]
    fn display_concurrent_unavailable() {
        let err = FrankenError::ConcurrentUnavailable;
        assert!(err.to_string().contains("BEGIN CONCURRENT unavailable"));
    }

    #[test]
    fn display_type_errors() {
        let err = FrankenError::TypeMismatch {
            expected: "INTEGER".to_owned(),
            actual: "TEXT".to_owned(),
        };
        assert_eq!(err.to_string(), "type mismatch: expected INTEGER, got TEXT");

        assert_eq!(
            FrankenError::IntegerOverflow.to_string(),
            "integer overflow"
        );

        let err = FrankenError::OutOfRange {
            what: "page number".to_owned(),
            value: "0".to_owned(),
        };
        assert_eq!(err.to_string(), "page number out of range: 0");
    }

    #[test]
    fn display_limit_errors() {
        assert_eq!(FrankenError::TooBig.to_string(), "string or blob too big");

        let err = FrankenError::TooManyColumns {
            count: 2001,
            max: 2000,
        };
        assert_eq!(err.to_string(), "too many columns: 2001 (max 2000)");

        let err = FrankenError::SqlTooLong {
            length: 2_000_000,
            max: 1_000_000,
        };
        assert_eq!(
            err.to_string(),
            "SQL statement too long: 2000000 bytes (max 1000000)"
        );

        let err = FrankenError::ExpressionTooDeep { max: 1000 };
        assert_eq!(err.to_string(), "expression tree too deep (max 1000)");

        let err = FrankenError::TooManyAttached { max: 10 };
        assert_eq!(err.to_string(), "too many attached databases (max 10)");

        let err = FrankenError::TooManyArguments {
            name: "my_func".to_owned(),
        };
        assert_eq!(err.to_string(), "too many arguments to function my_func");
    }

    #[test]
    fn display_wal_errors() {
        let err = FrankenError::WalCorrupt {
            detail: "invalid checksum".to_owned(),
        };
        assert_eq!(err.to_string(), "WAL file is corrupt: invalid checksum");

        let err = FrankenError::CheckpointFailed {
            detail: "busy".to_owned(),
        };
        assert_eq!(err.to_string(), "WAL checkpoint failed: busy");
    }

    #[test]
    fn display_vfs_errors() {
        let err = FrankenError::LockFailed {
            detail: "permission denied".to_owned(),
        };
        assert_eq!(err.to_string(), "file locking failed: permission denied");

        let err = FrankenError::CannotOpen {
            path: PathBuf::from("/readonly/test.db"),
        };
        assert_eq!(
            err.to_string(),
            "unable to open database file: '/readonly/test.db'"
        );
    }

    #[test]
    fn display_internal_errors() {
        assert_eq!(
            FrankenError::Internal("assertion failed".to_owned()).to_string(),
            "internal error: assertion failed"
        );
        assert_eq!(
            FrankenError::Unsupported.to_string(),
            "unsupported operation"
        );
        assert_eq!(
            FrankenError::NotImplemented("CTE".to_owned()).to_string(),
            "not implemented: CTE"
        );
        // bd-koxnt: SQLite's sqlite3ErrStr(SQLITE_ABORT), which sqlite3_exec
        // reports when a callback stops it.
        assert_eq!(FrankenError::Abort.to_string(), "query aborted");
        assert_eq!(FrankenError::AuthDenied.to_string(), "authorization denied");
        assert_eq!(FrankenError::OutOfMemory.to_string(), "out of memory");
        assert_eq!(
            FrankenError::ReadOnly.to_string(),
            "attempt to write a readonly database"
        );
    }

    #[test]
    fn display_function_error() {
        let err = FrankenError::FunctionError("domain error".to_owned());
        assert_eq!(err.to_string(), "domain error");
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn error_code_comprehensive_mapping() {
        // Database errors
        assert_eq!(
            FrankenError::DatabaseNotFound {
                path: PathBuf::new()
            }
            .error_code(),
            ErrorCode::CantOpen
        );
        assert_eq!(
            FrankenError::DatabaseLocked {
                path: PathBuf::new()
            }
            .error_code(),
            ErrorCode::Busy
        );
        assert_eq!(
            FrankenError::NotADatabase {
                path: PathBuf::new()
            }
            .error_code(),
            ErrorCode::NotADb
        );
        assert_eq!(FrankenError::SchemaChanged.error_code(), ErrorCode::Schema);

        // I/O errors
        assert_eq!(
            FrankenError::IoRead { page: 1 }.error_code(),
            ErrorCode::IoErr
        );
        assert_eq!(
            FrankenError::IoWrite { page: 1 }.error_code(),
            ErrorCode::IoErr
        );
        assert_eq!(
            FrankenError::ShortRead {
                expected: 1,
                actual: 0
            }
            .error_code(),
            ErrorCode::IoErr
        );

        // SQL errors map to Error
        assert_eq!(
            FrankenError::NoSuchTable {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::NoSuchColumn {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::NoSuchIndex {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::TableExists {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::IndexExists {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::AmbiguousColumn {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );

        // Transaction errors
        assert_eq!(
            FrankenError::NestedTransaction.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::VacuumWithinTransaction.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::NoActiveTransaction.error_code(),
            ErrorCode::Error
        );

        // MVCC errors map to Busy
        assert_eq!(
            FrankenError::SerializationFailure { page: 1 }.error_code(),
            ErrorCode::Busy
        );
        assert_eq!(
            FrankenError::SnapshotTooOld { txn_id: 1 }.error_code(),
            ErrorCode::Busy
        );
        assert_eq!(
            FrankenError::LockFailed {
                detail: String::new()
            }
            .error_code(),
            ErrorCode::Busy
        );

        // Type errors
        assert_eq!(
            FrankenError::TypeMismatch {
                expected: String::new(),
                actual: String::new()
            }
            .error_code(),
            ErrorCode::Mismatch
        );
        // bd-w4pr1.33: stock reports "integer overflow" as SQLITE_ERROR.
        assert_eq!(FrankenError::IntegerOverflow.error_code(), ErrorCode::Error);
        assert_eq!(FrankenError::IntegerOverflow.extended_error_code(), 1);
        assert_eq!(
            FrankenError::OutOfRange {
                what: String::new(),
                value: String::new()
            }
            .error_code(),
            ErrorCode::Range
        );

        // Limit errors
        assert_eq!(
            FrankenError::TooManyColumns { count: 1, max: 1 }.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::SqlTooLong { length: 1, max: 1 }.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::ExpressionTooDeep { max: 1 }.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::TriggerRecursionDepthExceeded.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::TriggerRecursionDepthExceeded.to_string(),
            "triggers nested too deep"
        );
        assert_eq!(
            FrankenError::ViewNestingTooDeep { max: 999 }.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::ViewNestingTooDeep { max: 999 }.to_string(),
            "VIEWs and/or subqueries nested too deep"
        );
        assert_eq!(
            FrankenError::TooManyAttached { max: 1 }.error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::TooManyArguments {
                name: String::new()
            }
            .error_code(),
            ErrorCode::Error
        );

        // WAL errors
        assert_eq!(
            FrankenError::WalCorrupt {
                detail: String::new()
            }
            .error_code(),
            ErrorCode::Corrupt
        );
        assert_eq!(
            FrankenError::CheckpointFailed {
                detail: String::new()
            }
            .error_code(),
            ErrorCode::IoErr
        );

        // VFS errors
        assert_eq!(
            FrankenError::CannotOpen {
                path: PathBuf::new()
            }
            .error_code(),
            ErrorCode::CantOpen
        );

        // Internal/misc errors
        assert_eq!(
            FrankenError::Internal(String::new()).error_code(),
            ErrorCode::Internal
        );
        assert_eq!(
            FrankenError::SynchronousStreamReentrancy.error_code(),
            ErrorCode::Misuse
        );
        assert!(!FrankenError::SynchronousStreamReentrancy.is_transient());
        assert!(
            FrankenError::SynchronousStreamReentrancy
                .suggestion()
                .is_some()
        );
        assert_eq!(FrankenError::Unsupported.error_code(), ErrorCode::NoLfs);
        assert_eq!(FrankenError::Abort.error_code(), ErrorCode::Abort);
        assert_eq!(FrankenError::ReadOnly.error_code(), ErrorCode::ReadOnly);
        assert_eq!(
            FrankenError::FunctionError(String::new()).error_code(),
            ErrorCode::Error
        );
        assert_eq!(
            FrankenError::ConcurrentUnavailable.error_code(),
            ErrorCode::Error
        );
    }

    #[test]
    fn is_user_recoverable_comprehensive() {
        // Recoverable
        assert!(
            FrankenError::DatabaseNotFound {
                path: PathBuf::new()
            }
            .is_user_recoverable()
        );
        assert!(
            FrankenError::DatabaseLocked {
                path: PathBuf::new()
            }
            .is_user_recoverable()
        );
        assert!(FrankenError::BusyRecovery.is_user_recoverable());
        assert!(FrankenError::Unsupported.is_user_recoverable());
        assert!(
            FrankenError::ParseError {
                offset: 0,
                detail: String::new()
            }
            .is_user_recoverable()
        );
        assert!(
            FrankenError::NoSuchTable {
                name: String::new()
            }
            .is_user_recoverable()
        );
        assert!(
            FrankenError::NoSuchColumn {
                name: String::new()
            }
            .is_user_recoverable()
        );
        assert!(
            FrankenError::TypeMismatch {
                expected: String::new(),
                actual: String::new()
            }
            .is_user_recoverable()
        );
        assert!(
            FrankenError::CannotOpen {
                path: PathBuf::new()
            }
            .is_user_recoverable()
        );

        // Not recoverable
        assert!(
            !FrankenError::NotADatabase {
                path: PathBuf::new()
            }
            .is_user_recoverable()
        );
        assert!(!FrankenError::TooBig.is_user_recoverable());
        assert!(!FrankenError::OutOfMemory.is_user_recoverable());
        assert!(!FrankenError::WriteConflict { page: 1, holder: 1 }.is_user_recoverable());
        assert!(
            !FrankenError::UniqueViolation {
                columns: String::new()
            }
            .is_user_recoverable()
        );
        assert!(!FrankenError::ReadOnly.is_user_recoverable());
        assert!(!FrankenError::Abort.is_user_recoverable());
    }

    #[test]
    fn is_transient_comprehensive() {
        // Transient
        assert!(
            FrankenError::DatabaseLocked {
                path: PathBuf::new()
            }
            .is_transient()
        );
        assert!(FrankenError::SerializationFailure { page: 1 }.is_transient());

        // Not transient
        assert!(
            !FrankenError::DatabaseCorrupt {
                detail: String::new()
            }
            .is_transient()
        );
        assert!(
            !FrankenError::NotADatabase {
                path: PathBuf::new()
            }
            .is_transient()
        );
        assert!(!FrankenError::TooBig.is_transient());
        assert!(!FrankenError::Internal(String::new()).is_transient());
        assert!(!FrankenError::OutOfMemory.is_transient());
        assert!(
            !FrankenError::UniqueViolation {
                columns: String::new()
            }
            .is_transient()
        );
        assert!(!FrankenError::ReadOnly.is_transient());
        assert!(!FrankenError::ConcurrentUnavailable.is_transient());
    }

    #[test]
    fn suggestion_comprehensive() {
        // Has suggestion
        assert!(
            FrankenError::DatabaseNotFound {
                path: PathBuf::new()
            }
            .suggestion()
            .is_some()
        );
        assert!(
            FrankenError::DatabaseLocked {
                path: PathBuf::new()
            }
            .suggestion()
            .is_some()
        );
        assert!(FrankenError::BusyRecovery.suggestion().is_some());
        assert!(
            FrankenError::WriteConflict { page: 1, holder: 1 }
                .suggestion()
                .is_some()
        );
        assert!(
            FrankenError::SerializationFailure { page: 1 }
                .suggestion()
                .is_some()
        );
        assert!(
            FrankenError::SnapshotTooOld { txn_id: 1 }
                .suggestion()
                .is_some()
        );
        assert!(
            FrankenError::DatabaseCorrupt {
                detail: String::new()
            }
            .suggestion()
            .is_some()
        );
        assert!(FrankenError::TooBig.suggestion().is_some());
        assert!(FrankenError::ConcurrentUnavailable.suggestion().is_some());
        assert!(FrankenError::QueryReturnedNoRows.suggestion().is_some());
        assert!(
            FrankenError::QueryReturnedMultipleRows
                .suggestion()
                .is_some()
        );

        // No suggestion
        assert!(FrankenError::Abort.suggestion().is_none());
        assert!(FrankenError::AuthDenied.suggestion().is_none());
        assert!(FrankenError::OutOfMemory.suggestion().is_none());
        assert!(FrankenError::Internal(String::new()).suggestion().is_none());
        assert!(FrankenError::ReadOnly.suggestion().is_none());
    }

    #[test]
    fn a_missing_collation_has_its_own_extended_code() {
        let error = FrankenError::NoSuchCollation {
            name: "nope".to_owned(),
        };
        assert_eq!(error.error_code(), ErrorCode::Error);
        assert_eq!(error.extended_error_code(), 257);
        assert_eq!(error.to_string(), "no such collation sequence: nope");
    }

    #[test]
    fn a_function_result_code_keeps_its_primary_and_extended_code() {
        let error = FrankenError::FunctionResultCode {
            code: 2067,
            message: "taken".to_owned(),
        };
        assert_eq!(error.error_code(), ErrorCode::Constraint);
        assert_eq!(error.extended_error_code(), 2067);
        assert_eq!(error.to_string(), "taken");

        for code in (0..=28).chain([100, 101]) {
            assert_eq!(ErrorCode::from_result_code(code) as i32, code);
        }
        for undefined in [29, 99, 255, -1] {
            assert_eq!(
                ErrorCode::from_result_code(undefined),
                ErrorCode::Error,
                "{undefined}"
            );
        }
    }

    /// The texts are those `sqlite3_errstr` of SQLite 3.54.1 returned for
    /// these codes.
    #[test]
    fn result_code_messages_are_sqlites() {
        for (code, message) in [
            (0, "not an error"),
            (1, "SQL logic error"),
            (2, "unknown error"),
            (5, "database is locked"),
            (16, "unknown error"),
            (21, "bad parameter or other API misuse"),
            (22, "unknown error"),
            (24, "unknown error"),
            (28, "warning message"),
            (29, "unknown error"),
            (100, "another row available"),
            (101, "no more rows available"),
            // An extended code has its primary code's text, except this one.
            (261, "database is locked"),
            (2067, "constraint failed"),
            (516, "abort due to ROLLBACK"),
            (356, "unknown error"),
            (-1, "unknown error"),
        ] {
            assert_eq!(ErrorCode::message(code), message, "{code}");
        }
    }

    #[test]
    fn error_code_enum_repr_values() {
        // Verify all ErrorCode numeric values match C SQLite
        assert_eq!(ErrorCode::Internal as i32, 2);
        assert_eq!(ErrorCode::Perm as i32, 3);
        assert_eq!(ErrorCode::Abort as i32, 4);
        assert_eq!(ErrorCode::Locked as i32, 6);
        assert_eq!(ErrorCode::NoMem as i32, 7);
        assert_eq!(ErrorCode::ReadOnly as i32, 8);
        assert_eq!(ErrorCode::Interrupt as i32, 9);
        assert_eq!(ErrorCode::IoErr as i32, 10);
        assert_eq!(ErrorCode::Corrupt as i32, 11);
        assert_eq!(ErrorCode::NotFound as i32, 12);
        assert_eq!(ErrorCode::Full as i32, 13);
        assert_eq!(ErrorCode::CantOpen as i32, 14);
        assert_eq!(ErrorCode::Protocol as i32, 15);
        assert_eq!(ErrorCode::Empty as i32, 16);
        assert_eq!(ErrorCode::Schema as i32, 17);
        assert_eq!(ErrorCode::TooBig as i32, 18);
        assert_eq!(ErrorCode::Mismatch as i32, 20);
        assert_eq!(ErrorCode::Misuse as i32, 21);
        assert_eq!(ErrorCode::NoLfs as i32, 22);
        assert_eq!(ErrorCode::Auth as i32, 23);
        assert_eq!(ErrorCode::Format as i32, 24);
        assert_eq!(ErrorCode::Range as i32, 25);
        assert_eq!(ErrorCode::NotADb as i32, 26);
        assert_eq!(ErrorCode::Notice as i32, 27);
        assert_eq!(ErrorCode::Warning as i32, 28);
    }

    #[test]
    fn error_code_clone_eq() {
        let code = ErrorCode::Busy;
        let cloned = code;
        assert_eq!(code, cloned);
        assert_eq!(code, ErrorCode::Busy);
        assert_ne!(code, ErrorCode::Error);
    }

    #[test]
    fn function_error_constructor() {
        let err = FrankenError::function_error("division by zero");
        let actual = match &err {
            FrankenError::FunctionError(msg) => Some(msg.as_str()),
            _ => None,
        };
        assert_eq!(actual, Some("division by zero"));
        assert_eq!(err.error_code(), ErrorCode::Error);
    }

    #[test]
    fn background_worker_failed_is_non_transient_generic_error() {
        let err = FrankenError::BackgroundWorkerFailed("gc worker panic".to_owned());
        assert_eq!(err.to_string(), "background worker failed: gc worker panic");
        assert_eq!(err.error_code(), ErrorCode::Error);
        assert!(!err.is_transient());
        assert!(!err.is_user_recoverable());
        assert!(err.suggestion().is_some());
    }

    #[test]
    fn constraint_error_codes_all_variants() {
        assert_eq!(
            FrankenError::CheckViolation {
                name: "ck1".to_owned()
            }
            .error_code(),
            ErrorCode::Constraint
        );
        assert_eq!(
            FrankenError::PrimaryKeyViolation {
                columns: "t.id".to_owned()
            }
            .error_code(),
            ErrorCode::Constraint
        );
        assert_eq!(
            FrankenError::CheckViolation {
                name: "ck1".to_owned()
            }
            .to_string(),
            "CHECK constraint failed: ck1"
        );
        // Stock words a PRIMARY KEY conflict exactly like a UNIQUE one.
        assert_eq!(
            FrankenError::PrimaryKeyViolation {
                columns: "t.a, t.b".to_owned()
            }
            .to_string(),
            "UNIQUE constraint failed: t.a, t.b"
        );
        // A layer without a schema (B-tree, FTS5) cannot name the columns.
        assert_eq!(
            FrankenError::PrimaryKeyViolation {
                columns: String::new()
            }
            .to_string(),
            "PRIMARY KEY constraint failed"
        );

        let err = FrankenError::DatatypeViolation {
            column: "t1.name".to_owned(),
            column_type: "INTEGER".to_owned(),
            actual: "TEXT".to_owned(),
        };
        assert_eq!(
            err.to_string(),
            "cannot store TEXT value in INTEGER column t1.name"
        );
        assert_eq!(err.error_code(), ErrorCode::Constraint);
        assert_eq!(err.extended_error_code(), 3091);
    }

    /// The constraint kinds carry SQLite's extended codes, which applications
    /// match to tell a duplicate key from a NULL in a NOT NULL column.
    #[test]
    fn constraint_violations_report_sqlite_extended_codes() {
        let cases = [
            (
                FrankenError::UniqueViolation {
                    columns: "t.a".to_owned(),
                },
                2067,
            ),
            (
                FrankenError::NotNullViolation {
                    column: "t.a".to_owned(),
                },
                1299,
            ),
            (
                FrankenError::CheckViolation {
                    name: "positive".to_owned(),
                },
                275,
            ),
            (FrankenError::ForeignKeyViolation, 787),
            (
                FrankenError::PrimaryKeyViolation {
                    columns: "t.id".to_owned(),
                },
                1555,
            ),
            (
                FrankenError::RowidViolation {
                    table: "t".to_owned(),
                },
                2579,
            ),
        ];
        for (err, extended) in cases {
            assert_eq!(err.error_code(), ErrorCode::Constraint, "{err}");
            assert_eq!(err.extended_error_code(), extended, "{err}");
            assert_eq!(err.extended_error_code() & 0xff, 19, "{err}");
        }
        assert_eq!(SQLITE_CONSTRAINT_PRIMARYKEY, 1555);
        assert_eq!(SQLITE_CONSTRAINT_UNIQUE, 2067);
        assert_eq!(SQLITE_CONSTRAINT_ROWID, 2579);
        // Stock names the hidden rowid "rowid" whatever alias the statement used.
        assert_eq!(
            FrankenError::RowidViolation {
                table: "h".to_owned()
            }
            .to_string(),
            "UNIQUE constraint failed: h.rowid"
        );
        assert!(
            FrankenError::RowidViolation {
                table: "h".to_owned()
            }
            .is_unique_conflict()
        );
    }

    /// A PRIMARY KEY and a UNIQUE conflict read the same and resolve the same
    /// (OR IGNORE, OR REPLACE, UPSERT); only the extended code differs.
    #[test]
    fn primary_key_and_unique_conflicts_differ_only_in_extended_code() {
        let unique = FrankenError::UniqueViolation {
            columns: "t.id".to_owned(),
        };
        let primary_key = FrankenError::PrimaryKeyViolation {
            columns: "t.id".to_owned(),
        };
        assert_eq!(unique.to_string(), primary_key.to_string());
        assert_eq!(unique.error_code(), primary_key.error_code());
        assert_ne!(
            unique.extended_error_code(),
            primary_key.extended_error_code()
        );
        assert!(unique.is_unique_conflict());
        assert!(primary_key.is_unique_conflict());
        for other in [
            FrankenError::NotNullViolation {
                column: "t.id".to_owned(),
            },
            FrankenError::CheckViolation {
                name: "t.id".to_owned(),
            },
            FrankenError::ForeignKeyViolation,
            FrankenError::RtreeConstraint {
                constraint: "t.(x0<=x1)".to_owned(),
            },
        ] {
            assert!(!other.is_unique_conflict(), "{other}");
        }
    }

    #[test]
    fn exit_code_matches_error_code() {
        // exit_code() should be the i32 repr of error_code()
        let cases: Vec<FrankenError> = vec![
            FrankenError::DatabaseFull,
            FrankenError::TooBig,
            FrankenError::OutOfMemory,
            FrankenError::AuthDenied,
            FrankenError::Abort,
            FrankenError::ReadOnly,
            FrankenError::Unsupported,
        ];
        for err in cases {
            assert_eq!(err.exit_code(), err.error_code() as i32);
        }
    }
}
