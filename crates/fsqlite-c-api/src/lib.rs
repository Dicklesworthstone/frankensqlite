// bd-19u.8: SQLite C API compatibility shim (adoption wedge)
//
// Drop-in replacement for the C library's functions via C FFI: everything
// Python's sqlite3 module links against, and more. This file holds connections,
// statements and their settings; `functions` application-defined functions and
// collations; `backup` online backup and serialized databases; `blob` reading and
// writing parts of values; `files` the databases of a connection and their files;
// `printf` formatted strings; `library` what needs no connection; `utf16` the
// forms of the other functions for UTF-16.
//
// Tracing: span 'compat_api' with fields api_func, duration_us.
// Log level: INFO API calls via compat layer, WARN for unsupported features.
// Metric: fsqlite_compat_api_calls_total counter by api_func.

#![allow(
    unsafe_code,
    unsafe_op_in_unsafe_fn,
    clippy::borrow_as_ptr,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap
)]

mod backup;
mod blob;
mod files;
mod functions;
mod library;
mod printf;
mod utf16;

use std::cell::{Cell, OnceCell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_double, c_int, c_uchar, c_uint, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub use backup::*;
pub use blob::*;
pub use files::*;
use fsqlite::{
    Connection, ConnectionEnv, InterruptHandle, OpenAccess, OpenOptions, RowAction,
    TableColumnMetadata,
};
// The C ABI is a hard synchronous boundary: `extern "C"` functions cannot be
// `async`, and a C caller has no `Cx` to hand down, so the shim drives each
// engine future itself. It uses the driver of `fsqlite::blocking`, which polls
// the future on the calling thread and parks only while it is pending, instead
// of entering a thread-local asupersync runtime for every call (bd-zqr9h).
use fsqlite::blocking::block_on;
use fsqlite::blocking::shared::{self, TransactionUse};
use fsqlite_ast::Statement;
use fsqlite_error::{ErrorCode, FrankenError};
use fsqlite_func::{AuthAction, AuthResult, Authorizer};
use fsqlite_parser::{Lexer, ParseError, ParseErrorKind, Parser, TokenKind};
use fsqlite_types::value::SqliteValue;
use fsqlite_types::{SmallText, TextEncoding as DatabaseEncoding};
pub use functions::*;
pub use library::*;
pub use printf::*;
pub use utf16::*;

// ── SQLite result codes ─────────────────────────────────────────────

pub const SQLITE_OK: c_int = ErrorCode::Ok as c_int;
pub const SQLITE_ERROR: c_int = ErrorCode::Error as c_int;
pub const SQLITE_INTERNAL: c_int = ErrorCode::Internal as c_int;
pub const SQLITE_BUSY: c_int = ErrorCode::Busy as c_int;
pub const SQLITE_LOCKED: c_int = ErrorCode::Locked as c_int;
pub const SQLITE_NOMEM: c_int = ErrorCode::NoMem as c_int;
pub const SQLITE_READONLY: c_int = ErrorCode::ReadOnly as c_int;
pub const SQLITE_INTERRUPT: c_int = ErrorCode::Interrupt as c_int;
pub const SQLITE_IOERR: c_int = ErrorCode::IoErr as c_int;
pub const SQLITE_CORRUPT: c_int = ErrorCode::Corrupt as c_int;
pub const SQLITE_NOTFOUND: c_int = ErrorCode::NotFound as c_int;
pub const SQLITE_FULL: c_int = ErrorCode::Full as c_int;
pub const SQLITE_CANTOPEN: c_int = ErrorCode::CantOpen as c_int;
pub const SQLITE_SCHEMA: c_int = ErrorCode::Schema as c_int;
pub const SQLITE_TOOBIG: c_int = ErrorCode::TooBig as c_int;
pub const SQLITE_CONSTRAINT: c_int = ErrorCode::Constraint as c_int;
pub const SQLITE_MISMATCH: c_int = ErrorCode::Mismatch as c_int;
pub const SQLITE_MISUSE: c_int = ErrorCode::Misuse as c_int;
pub const SQLITE_AUTH: c_int = ErrorCode::Auth as c_int;
pub const SQLITE_RANGE: c_int = ErrorCode::Range as c_int;
pub const SQLITE_NOTADB: c_int = ErrorCode::NotADb as c_int;
pub const SQLITE_ROW: c_int = ErrorCode::Row as c_int;
pub const SQLITE_DONE: c_int = ErrorCode::Done as c_int;
pub const SQLITE_ABORT: c_int = ErrorCode::Abort as c_int;

// ── Column type constants ───────────────────────────────────────────

pub const SQLITE_INTEGER: c_int = 1;
pub const SQLITE_FLOAT: c_int = 2;
pub const SQLITE_TEXT: c_int = 3;
pub const SQLITE_BLOB: c_int = 4;
pub const SQLITE_NULL: c_int = 5;

// ── Metrics ─────────────────────────────────────────────────────────

static COMPAT_OPEN: AtomicU64 = AtomicU64::new(0);
static COMPAT_CLOSE: AtomicU64 = AtomicU64::new(0);
static COMPAT_EXEC: AtomicU64 = AtomicU64::new(0);
static COMPAT_PREPARE: AtomicU64 = AtomicU64::new(0);
static COMPAT_STEP: AtomicU64 = AtomicU64::new(0);
static COMPAT_FINALIZE: AtomicU64 = AtomicU64::new(0);
static COMPAT_COLUMN: AtomicU64 = AtomicU64::new(0);
static COMPAT_ERRMSG: AtomicU64 = AtomicU64::new(0);
static TEMP_DB_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct CompatMetricsSnapshot {
    pub open: u64,
    pub close: u64,
    pub exec: u64,
    pub prepare: u64,
    pub step: u64,
    pub finalize: u64,
    pub column: u64,
    pub errmsg: u64,
}

impl CompatMetricsSnapshot {
    pub fn total(&self) -> u64 {
        self.open
            + self.close
            + self.exec
            + self.prepare
            + self.step
            + self.finalize
            + self.column
            + self.errmsg
    }
}

pub fn compat_metrics_snapshot() -> CompatMetricsSnapshot {
    CompatMetricsSnapshot {
        open: COMPAT_OPEN.load(Ordering::Relaxed),
        close: COMPAT_CLOSE.load(Ordering::Relaxed),
        exec: COMPAT_EXEC.load(Ordering::Relaxed),
        prepare: COMPAT_PREPARE.load(Ordering::Relaxed),
        step: COMPAT_STEP.load(Ordering::Relaxed),
        finalize: COMPAT_FINALIZE.load(Ordering::Relaxed),
        column: COMPAT_COLUMN.load(Ordering::Relaxed),
        errmsg: COMPAT_ERRMSG.load(Ordering::Relaxed),
    }
}

pub fn reset_compat_metrics() {
    COMPAT_OPEN.store(0, Ordering::Relaxed);
    COMPAT_CLOSE.store(0, Ordering::Relaxed);
    COMPAT_EXEC.store(0, Ordering::Relaxed);
    COMPAT_PREPARE.store(0, Ordering::Relaxed);
    COMPAT_STEP.store(0, Ordering::Relaxed);
    COMPAT_FINALIZE.store(0, Ordering::Relaxed);
    COMPAT_COLUMN.store(0, Ordering::Relaxed);
    COMPAT_ERRMSG.store(0, Ordering::Relaxed);
}

// ── Opaque handle types ─────────────────────────────────────────────

const DEFAULT_ERROR_MESSAGE: &str = "not an error";

/// Opaque database connection handle exposed via C FFI.
///
/// Wraps a `Connection` plus the last error message for `sqlite3_errmsg`.
pub struct Sqlite3 {
    /// `None` in the handle of a failed open, which only carries its error,
    /// and once `sqlite3_close_v2` closed it ahead of its statements.
    conn: Option<Connection>,
    /// Holds the files of a temporary database. Dropped after `conn`.
    temporary_folder: Option<TemporaryFolder>,
    /// The newest statement, the head of the list that
    /// `Sqlite3Stmt::older_statement` goes through.
    newest_statement: Cell<*mut Sqlite3Stmt>,
    /// The one field another thread may read, for `sqlite3_interrupt`.
    interrupt: Option<InterruptHandle>,
    last_error: Mutex<CString>,
    /// The extended result code of the last error.
    last_error_code: AtomicI32,
    /// Whether calls return extended result codes.
    extended_result_codes: Cell<bool>,
    /// Statements, backups and `sqlite3_exec` calls that borrow `conn`.
    active_uses: AtomicUsize,
    /// `sqlite3_close_v2` was called; the last active use closes `conn`.
    closing: Cell<bool>,
    checkpoint_on_close: Cell<bool>,
    /// How many statements are executing, one inside a callback of another.
    executing: Cell<u32>,
    trace: Cell<Trace>,
    busy_handler: Cell<Option<BusyHandler>>,
    /// What `sqlite3_update_hook` returns when it is called again.
    update_hook_context: Cell<*mut c_void>,
    commit_hook_context: Cell<*mut c_void>,
    rollback_hook_context: Cell<*mut c_void>,
    /// The strings of the last `sqlite3_table_column_metadata`.
    column_metadata: RefCell<[Option<CString>; 2]>,
    /// The names and paths of databases that calls returned.
    kept_texts: RefCell<BTreeSet<CString>>,
    limits: Cell<shared::Limits>,
    /// The byte offset that the error of the last prepare is about.
    error_offset: Cell<Option<usize>>,
    /// How far a text was read whose statement did not compile.
    error_tail: Cell<usize>,
    /// The text that `sqlite3_errmsg16` returned.
    last_error16: RefCell<Vec<u16>>,
    collation_needed: Cell<Option<CollationNeeded>>,
    /// The data of running statements, those of the innermost one last.
    auxiliary_data: RefCell<Vec<AuxiliaryData>>,
    client_data: RefCell<Vec<ClientData>>,
}

impl Sqlite3 {
    fn new(conn: Connection, temporary_folder: Option<TemporaryFolder>) -> Self {
        Self {
            interrupt: Some(conn.interrupt_handle()),
            conn: Some(conn),
            temporary_folder,
            ..Self::without_connection(DEFAULT_ERROR_MESSAGE, SQLITE_OK)
        }
    }

    /// The handle of a failed open, which reports `message` and `code` until
    /// it is closed.
    fn without_connection(message: &str, code: c_int) -> Self {
        Self {
            conn: None,
            temporary_folder: None,
            newest_statement: Cell::new(std::ptr::null_mut()),
            interrupt: None,
            last_error: Mutex::new(c_string_truncate_on_nul(message)),
            last_error_code: AtomicI32::new(code),
            extended_result_codes: Cell::new(false),
            active_uses: AtomicUsize::new(0),
            closing: Cell::new(false),
            checkpoint_on_close: Cell::new(true),
            executing: Cell::new(0),
            trace: Cell::new(Trace::OFF),
            busy_handler: Cell::new(None),
            update_hook_context: Cell::new(std::ptr::null_mut()),
            commit_hook_context: Cell::new(std::ptr::null_mut()),
            rollback_hook_context: Cell::new(std::ptr::null_mut()),
            column_metadata: RefCell::default(),
            kept_texts: RefCell::default(),
            limits: Cell::new(shared::ENGINE_LIMITS),
            error_offset: Cell::new(None),
            error_tail: Cell::new(0),
            last_error16: RefCell::default(),
            collation_needed: Cell::new(None),
            auxiliary_data: RefCell::default(),
            client_data: RefCell::default(),
        }
    }

    /// A copy of `text` that lasts as long as this handle, always the same one.
    fn kept_text(&self, text: &str) -> *const c_char {
        let text = c_string_truncate_on_nul(text);
        let mut kept = self.kept_texts.borrow_mut();
        if !kept.contains(&text) {
            kept.insert(text.clone());
        }
        kept.get(&text)
            .map_or(std::ptr::null(), |kept| kept.as_ptr())
    }

    /// Ask the busy handler whether to try again what failed with `error`,
    /// `count` tries after the first one.
    fn try_again(
        &self,
        conn: &Connection,
        error: &FrankenError,
        statement: TransactionUse,
        in_transaction: bool,
        count: c_int,
    ) -> bool {
        self.busy_handler.get().is_some_and(|handler| {
            shared::is_for_busy_handler(conn, error, in_transaction, || statement)
                // SAFETY: the caller of `sqlite3_busy_handler` vouches for them.
                && unsafe { (handler.callback)(handler.context, count) != 0 }
        })
    }

    /// The connection, unless the open failed or `sqlite3_close_v2` ended it.
    fn open_connection(&self) -> Option<&Connection> {
        self.conn.as_ref().filter(|_| !self.closing.get())
    }

    /// In which encoding the bytes of a BLOB are read as text.
    fn text_encoding(&self) -> DatabaseEncoding {
        self.conn
            .as_ref()
            .map_or(DatabaseEncoding::Utf8, Connection::text_encoding)
    }

    /// `code` as calls return it: the primary code, unless the caller asked
    /// for extended ones.
    fn visible_code(&self, code: c_int) -> c_int {
        if self.extended_result_codes.get() {
            code
        } else {
            code & 0xff
        }
    }

    /// Record `err` as the last error and return its result code.
    fn set_error(&self, err: &FrankenError) -> c_int {
        self.set_error_message_and_code(&error_text(err), extended_code(err))
    }

    /// Record an error that has no other text than that of its result code.
    fn set_error_code(&self, code: c_int) -> c_int {
        self.set_error_message_and_code(ErrorCode::message(code), code)
    }

    fn set_error_message_and_code(&self, message: &str, code: c_int) -> c_int {
        if let Ok(mut guard) = self.last_error.lock() {
            *guard = c_string_truncate_on_nul(message);
        }
        self.last_error_code.store(code, Ordering::Relaxed);
        self.error_offset.set(None);
        self.visible_code(code)
    }

    /// Record why the first statement of `sql` could not be compiled, with the
    /// place that [`compile_statement`] left in `error_offset`.
    fn set_compile_error(&self, err: &FrankenError, sql: &str) -> c_int {
        let offset = self.error_offset.get();
        let code = self.set_error(err);
        self.error_offset.set(offset);
        ErrorLog::report(extended_code(err), || {
            format!("{} in \"{sql}\"", error_text(err))
        });
        code
    }

    fn clear_error(&self) {
        if self.last_error_code.swap(SQLITE_OK, Ordering::Relaxed) == SQLITE_OK {
            return;
        }
        if let Ok(mut guard) = self.last_error.lock() {
            *guard = c_string_truncate_on_nul(DEFAULT_ERROR_MESSAGE);
        }
    }

    fn last_error_message(&self) -> String {
        self.last_error.lock().map_or_else(
            |_| DEFAULT_ERROR_MESSAGE.to_owned(),
            |message| message.to_string_lossy().into_owned(),
        )
    }

    fn limit(&self, category: c_int) -> usize {
        shared::limit(&self.limits.get(), category)
    }

    /// Whether `value` is over the connection's `SQLITE_LIMIT_LENGTH`.
    fn is_too_long(&self, value: &SqliteValue) -> bool {
        shared::is_too_long(&self.limits.get(), value)
    }

    fn active_use_count(&self) -> usize {
        self.active_uses.load(Ordering::Relaxed)
    }

    /// The statements, newest first.
    ///
    /// # Safety
    /// No statement may be destroyed while the iterator is in use.
    unsafe fn statements(&self) -> impl Iterator<Item = *mut Sqlite3Stmt> {
        let existing = |stmt: *mut Sqlite3Stmt| (!stmt.is_null()).then_some(stmt);
        std::iter::successors(existing(self.newest_statement.get()), move |stmt| {
            existing((**stmt).older_statement.get())
        })
    }

    /// Whether a statement has been stepped and neither ended nor been reset.
    unsafe fn has_busy_statement(&self) -> bool {
        self.statements().any(|stmt| (*stmt).is_busy())
    }

    /// Run `attempt`, and again as long as the callback of
    /// `sqlite3_collation_needed` had the chance to register a collation that
    /// was missing. It is asked for each one once.
    ///
    /// # Safety
    /// `db` must be a live handle. The callback may use it, so the caller must
    /// not hold a mutable reference to it.
    unsafe fn with_collations<T>(
        db: *mut Self,
        attempt: impl Fn() -> Result<T, FrankenError>,
    ) -> Result<T, FrankenError> {
        let mut asked = BTreeSet::new();
        loop {
            let result = attempt();
            if let Err(FrankenError::NoSuchCollation { name }) = &result
                && let Some(needed) = (*db).collation_needed.get()
                && asked.insert(name.to_ascii_lowercase())
            {
                needed.ask(db, name);
            } else {
                return result;
            }
        }
    }

    /// Forget what functions kept for the statement that runs at `depth`.
    fn end_auxiliary_data(&self, depth: u32) {
        let mut entries = self.auxiliary_data.borrow_mut();
        let first = entries.partition_point(|entry| entry.execution < depth);
        let ended = entries.split_off(first);
        // The destructors may use the list again.
        drop(entries);
        drop(ended);
    }

    /// Report `event` to the `sqlite3_trace_v2` callback, if it asked for it.
    ///
    /// # Safety
    /// The callback may use the handles it is given, so the caller must not
    /// hold a mutable reference to `subject`.
    unsafe fn report(&self, event: c_uint, subject: *mut c_void, detail: *mut c_void) {
        let trace = self.trace.get();
        if trace.mask & event != 0
            && let Some(callback) = trace.callback
        {
            callback(event, trace.context, subject, detail);
        }
    }
}

/// Something that borrows the connection of a handle: while one exists,
/// `sqlite3_close` refuses and `sqlite3_close_v2` leaves the closing to it.
struct ConnectionUse(*mut Sqlite3);

impl ConnectionUse {
    /// # Safety
    /// `db` must be a live handle.
    unsafe fn new(db: *mut Sqlite3) -> Self {
        (*db).active_uses.fetch_add(1, Ordering::Relaxed);
        Self(db)
    }
}

impl Drop for ConnectionUse {
    fn drop(&mut self) {
        // SAFETY: the handle outlives its uses, as `active_uses` counts them.
        unsafe {
            let handle = &*self.0;
            let last = handle.active_uses.fetch_sub(1, Ordering::Relaxed) == 1;
            if last && handle.closing.get() {
                destroy_connection(self.0, true);
            }
        }
    }
}

// ── Tracing ─────────────────────────────────────────────────────────

pub const SQLITE_TRACE_STMT: c_uint = 0x01;
pub const SQLITE_TRACE_PROFILE: c_uint = 0x02;
pub const SQLITE_TRACE_ROW: c_uint = 0x04;
pub const SQLITE_TRACE_CLOSE: c_uint = 0x08;

type TraceCallback = unsafe extern "C" fn(
    event: c_uint,
    context: *mut c_void,
    subject: *mut c_void,
    detail: *mut c_void,
) -> c_int;

type StatementCallback = unsafe extern "C" fn(context: *mut c_void, text: *const c_char);
type TimeCallback =
    unsafe extern "C" fn(context: *mut c_void, text: *const c_char, nanoseconds: u64);

/// Who is told about statements: the callback of `sqlite3_trace_v2`, or that of
/// the older `sqlite3_trace`, and besides that of `sqlite3_profile`.
#[derive(Clone, Copy)]
struct Trace {
    /// The events that `callback` asked for.
    mask: c_uint,
    callback: Option<TraceCallback>,
    /// The callback of `sqlite3_trace`, which there is only without `callback`.
    statements: Option<StatementCallback>,
    /// The context of either.
    context: *mut c_void,
    /// The callback of `sqlite3_profile`.
    times: Option<TimeCallback>,
    times_context: *mut c_void,
    /// Whether `times` alone is a reason to time statements: not once one of
    /// the other two was registered after it.
    timed: bool,
}

impl Trace {
    const OFF: Self = Self {
        mask: 0,
        callback: None,
        statements: None,
        context: std::ptr::null_mut(),
        times: None,
        times_context: std::ptr::null_mut(),
        timed: false,
    };

    const fn wants_times(&self) -> bool {
        self.timed || self.mask & SQLITE_TRACE_PROFILE != 0
    }
}

/// The callback of `sqlite3_busy_handler`: whether to try again, by the number
/// of earlier calls for the same lock.
type BusyCallback = unsafe extern "C" fn(context: *mut c_void, count: c_int) -> c_int;

#[derive(Clone, Copy)]
struct BusyHandler {
    callback: BusyCallback,
    context: *mut c_void,
}

/// Whom to tell that a statement needs a collation nobody registered.
#[derive(Clone, Copy)]
struct CollationNeeded {
    callback: CollationNeededCallback,
    context: *mut c_void,
}

#[derive(Clone, Copy)]
enum CollationNeededCallback {
    Utf8(unsafe extern "C" fn(*mut c_void, *mut Sqlite3, c_int, *const c_char)),
    Utf16(unsafe extern "C" fn(*mut c_void, *mut Sqlite3, c_int, *const c_void)),
}

impl CollationNeeded {
    /// Tell the application that a statement of `db` needs collation `name`.
    unsafe fn ask(self, db: *mut Sqlite3, name: &str) {
        let name = c_string_truncate_on_nul(name);
        match self.callback {
            CollationNeededCallback::Utf8(callback) => {
                callback(self.context, db, SQLITE_UTF8, name.as_ptr());
            }
            CollationNeededCallback::Utf16(callback) => {
                let name = TextEncoding::UTF16_NATIVE.encode(name.as_bytes_with_nul());
                callback(self.context, db, SQLITE_UTF8, name.as_ptr().cast());
            }
        }
    }
}

/// Data that an application-defined function keeps for one of its arguments,
/// see `sqlite3_set_auxdata`.
struct AuxiliaryData {
    /// `Sqlite3::executing` while the statement runs that it belongs to.
    execution: u32,
    /// The function, by the address of what it was registered with.
    function: *const c_void,
    argument: c_int,
    /// The argument's value, `None` for data that belongs to no argument.
    value: Option<SqliteValue>,
    data: OwnedPointer,
}

/// Data that the application attached to a connection by name.
struct ClientData {
    name: CString,
    data: OwnedPointer,
}

/// A pointer of the application's that was handed over with its destructor.
struct OwnedPointer {
    pointer: *mut c_void,
    destructor: SqliteDestructor,
}

impl Drop for OwnedPointer {
    fn drop(&mut self) {
        // SAFETY: the application gave the destructor for this pointer.
        unsafe { run_bind_destructor(self.destructor, self.pointer) };
    }
}

// ── Limits ──────────────────────────────────────────────────────────

pub const SQLITE_LIMIT_LENGTH: c_int = 0;
pub const SQLITE_LIMIT_SQL_LENGTH: c_int = 1;
pub const SQLITE_LIMIT_VARIABLE_NUMBER: c_int = 9;

/// Where temporary files go.
fn temporary_directory() -> PathBuf {
    let set = sqlite3_temp_directory.load(Ordering::Acquire);
    // SAFETY: the application vouches for the string.
    let set = (!set.is_null()).then(|| unsafe { CStr::from_ptr(set) });
    set.and_then(|folder| folder.to_str().ok().map(PathBuf::from))
        .into_iter()
        .chain(std::env::var_os("SQLITE_TMPDIR").map(PathBuf::from))
        .find(|folder| folder.is_dir())
        .unwrap_or_else(std::env::temp_dir)
}

/// A folder of its own for a temporary database, whose files only this user
/// can read. Dropping it removes the folder with every file the engine left
/// beside the database.
struct TemporaryFolder(PathBuf);

impl TemporaryFolder {
    fn create() -> std::io::Result<Self> {
        let mut builder = std::fs::DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);

        let temp_dir = temporary_directory();
        for _ in 0..32 {
            let counter = TEMP_DB_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos();
            let folder = temp_dir.join(format!(
                "frankensqlite-c-api-{}-{nanos}-{counter}",
                std::process::id()
            ));
            match builder.create(&folder) {
                Ok(()) => return Ok(Self(folder)),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
        }

        Err(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "failed to reserve a unique folder for a temporary database",
        ))
    }

    /// Where the database goes.
    fn database(&self) -> PathBuf {
        self.0.join("temporary.db")
    }

    /// Create the database and open it with `options`, whose access is also
    /// that of every database attached to it. It exists whatever they allow.
    fn open_new(&self, options: OpenOptions) -> Result<Connection, FrankenError> {
        let path = self.database();
        std::fs::File::create_new(&path).map_err(|_| coded_error(SQLITE_CANTOPEN))?;
        let path = path.to_str().ok_or_else(|| coded_error(SQLITE_CANTOPEN))?;
        block_on(Connection::open_with_options_and_env(
            path,
            options,
            ConnectionEnv::default(),
        ))
    }
}

impl Drop for TemporaryFolder {
    fn drop(&mut self) {
        if let Err(error) = std::fs::remove_dir_all(&self.0) {
            tracing::warn!(
                target: "fsqlite.compat",
                path = %self.0.display(),
                error = %error,
                "failed to remove the folder of a temporary database"
            );
        }
    }
}

/// Opaque prepared statement handle exposed via C FFI.
///
/// Wraps the SQL string, the parent connection, and a row cursor so
/// that `sqlite3_step` can return one row at a time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreparedStepMode {
    Query,
    Execute,
}

/// Why a statement is refused in a callback of a running one. That one has the
/// transaction until it ends, so that a callback can neither end it, nor write
/// in it, nor begin another one.
fn refusal_in_callback(statement: TransactionUse, in_transaction: bool) -> Option<&'static str> {
    match statement {
        TransactionUse::Read => None,
        TransactionUse::Write => {
            in_transaction.then_some("cannot write - SQL statements in progress")
        }
        TransactionUse::Begin => {
            (!in_transaction).then_some("cannot start a transaction - SQL statements in progress")
        }
        TransactionUse::Commit => {
            in_transaction.then_some("cannot commit transaction - SQL statements in progress")
        }
        TransactionUse::Rollback => {
            in_transaction.then_some("cannot rollback transaction - SQL statements in progress")
        }
        TransactionUse::Savepoint => Some("cannot open savepoint - SQL statements in progress"),
        TransactionUse::Release => {
            in_transaction.then_some("cannot release savepoint - SQL statements in progress")
        }
    }
}

pub struct Sqlite3Stmt {
    db: *mut Sqlite3,
    /// The statement's text, as `sqlite3_sql` returns it.
    sql: CString,
    step_mode: PreparedStepMode,
    transaction_use: TransactionUse,
    /// What `sqlite3_stmt_readonly` answers.
    read_only: bool,
    /// What `sqlite3_stmt_isexplain` answers.
    explain: c_int,
    /// Held engine prepared statement borrowing `(&*db).conn` (bd-w9s20).
    ///
    /// # Safety invariant
    /// `db` points to a heap-boxed `Sqlite3` created in `sqlite3_open`, which
    /// stays alive while `connection_use` exists. `Drop` runs in field order,
    /// so this borrow ends before that use does.
    prepared: Option<fsqlite::PreparedStatement<'static>>,
    /// The neighbors in the list of the connection's statements.
    older_statement: Cell<*mut Self>,
    newer_statement: Cell<*mut Self>,
    /// Whether the statement is executing. A callback it calls must neither
    /// run, change nor destroy it.
    running: Cell<bool>,
    /// How often the statement ran since `sqlite3_stmt_status` last reset that.
    runs: Cell<c_int>,
    /// How often it had been compiled again when `sqlite3_stmt_status` last
    /// reset that count.
    forgotten_reprepares: Cell<u64>,
    /// When the execution began, if someone wants to know the time it takes.
    started: Option<Instant>,
    /// Cached rows from last execution.  `None` means not yet stepped.
    rows: Option<Vec<fsqlite::Row>>,
    /// Current row index (0-based, incremented by each `sqlite3_step`).
    cursor: usize,
    /// Whether the most recent `sqlite3_step` returned `SQLITE_ROW`.
    active_row: bool,
    /// Last sqlite3_step-style result code, extended, for sqlite3_reset
    /// semantics.
    last_step_code: c_int,
    /// Column count from the most recent result set.
    column_count: c_int,
    /// Statement-owned labels, independent of per-row conversion buffers.
    /// Their pointers stay valid through ordinary step/reset cycles.
    column_names: Vec<CString>,
    /// Reprepare generation whose labels are held in `column_names`.
    column_names_generation: u64,
    /// Where the result columns come from, looked up on first use.
    column_sources: OnceCell<Vec<ColumnSource>>,
    /// Cached NUL-terminated buffers for coerced text/blob accessors (kept
    /// alive until next step or finalize to satisfy C lifetime expectations,
    /// including values that contain embedded NUL bytes).
    text_cache: Vec<Option<Vec<u8>>>,
    /// The columns of the current row that `sqlite3_column_value` returned. In
    /// an `Rc`, so that a value keeps its place when another one is added.
    column_values: BTreeMap<c_int, Rc<Sqlite3Value>>,
    /// Names and types that were returned in UTF-16, by their UTF-8 text.
    utf16_texts: RefCell<BTreeMap<CString, Vec<u16>>>,
    /// Bound parameter values (0-based; SQL parameter index `i` maps to
    /// `bindings[i - 1]`). Sized to the statement's parameter count at prepare
    /// time; slots left unbound stay NULL, matching SQLite. bd-w2i2w.
    bindings: Vec<SqliteValue>,
    /// The slots of `bindings` that `sqlite3_bind_zeroblob` filled.
    zeroblobs: Vec<usize>,
    /// Full parameter name including its sigil (e.g. `":id"`, `"@x"`, `"$y"`)
    /// for each 1-based index, or `None` for nameless `?` / `?NNN`. Parallel to
    /// `bindings`; drives `sqlite3_bind_parameter_name` / `_index`. bd-w2i2w.
    param_names: Vec<Option<CString>>,
    /// Keeps the connection open. Last, so that it is dropped last.
    _connection_use: ConnectionUse,
}

/// A value of the C API: an argument of an application-defined function, which
/// exists only during the call it is passed to, a column of a statement's
/// current row, or a copy that `sqlite3_value_dup` made.
pub struct Sqlite3Value {
    content: ValueContent,
    /// In which encoding the bytes of a BLOB are read as text.
    blob_encoding: DatabaseEncoding,
    /// The value as null-terminated text, once it was asked for.
    text: OnceCell<Vec<u8>>,
    /// The same in UTF-16, little-endian and big-endian.
    utf16: [OnceCell<Vec<u16>>; 2],
}

enum ValueContent {
    /// Lives at least as long as the `Sqlite3Value`.
    Borrowed(*const SqliteValue),
    Owned(SqliteValue),
}

impl Sqlite3Value {
    fn new(content: ValueContent, blob_encoding: DatabaseEncoding) -> Self {
        Self {
            content,
            blob_encoding,
            text: OnceCell::new(),
            utf16: Default::default(),
        }
    }

    unsafe fn get(&self) -> &SqliteValue {
        match &self.content {
            ValueContent::Borrowed(value) => &**value,
            ValueContent::Owned(value) => value,
        }
    }

    /// The null-terminated text of the value, which is `None` for NULL.
    unsafe fn as_text(&self) -> Option<&[u8]> {
        match self.get() {
            SqliteValue::Null => None,
            value => Some(
                self.text
                    .get_or_init(|| sqlite_value_to_callback_bytes(value, self.blob_encoding)),
            ),
        }
    }

    /// The null-terminated text of the value in `encoding`, a form of UTF-16.
    unsafe fn as_utf16(&self, encoding: TextEncoding) -> Option<&[u16]> {
        let text = self.as_text()?;
        let kept = self.utf16_cell(encoding);
        Some(kept.get_or_init(|| encoding.encode(text)))
    }

    fn utf16_cell(&self, encoding: TextEncoding) -> &OnceCell<Vec<u16>> {
        &self.utf16[usize::from(encoding == TextEncoding::Utf16Be)]
    }
}

/// The form in which text crosses the C API.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TextEncoding {
    Utf8,
    Utf16Le,
    Utf16Be,
}

impl TextEncoding {
    const UTF16_NATIVE: Self = if cfg!(target_endian = "little") {
        Self::Utf16Le
    } else {
        Self::Utf16Be
    };

    const fn from_code(code: c_int) -> Option<Self> {
        match code {
            SQLITE_UTF8 => Some(Self::Utf8),
            SQLITE_UTF16LE => Some(Self::Utf16Le),
            SQLITE_UTF16BE => Some(Self::Utf16Be),
            SQLITE_UTF16 | SQLITE_UTF16_ALIGNED => Some(Self::UTF16_NATIVE),
            _ => None,
        }
    }

    /// The encoding that a function with a 64-bit length is given.
    const fn of_text64(code: c_uchar) -> Self {
        match Self::from_code(code as c_int) {
            Some(encoding) => encoding,
            // Also `SQLITE_UTF8_ZT`: UTF-8 with a terminator after it.
            None => Self::Utf8,
        }
    }

    /// The text at `text`: `length` bytes of it, or up to its terminator if
    /// that is negative. A byte-order mark in UTF-16 has the last word about
    /// the encoding, and U+FFFD stands for what is not Unicode.
    unsafe fn decode(self, text: *const c_void, length: c_int) -> SmallText {
        let length = usize::try_from(length).ok();
        if self == Self::Utf8 {
            return SmallText::from_bytes(match length {
                Some(length) => std::slice::from_raw_parts(text.cast(), length),
                None => CStr::from_ptr(text.cast()).to_bytes(),
            });
        }
        let units = length.map_or_else(|| utf16_length(text, usize::MAX), |length| length / 2);
        let units = std::slice::from_raw_parts(text.cast::<[u8; 2]>(), units);
        let (encoding, units) = match units {
            [[0xFF, 0xFE], rest @ ..] => (Self::Utf16Le, rest),
            [[0xFE, 0xFF], rest @ ..] => (Self::Utf16Be, rest),
            _ => (self, units),
        };
        let unit = if encoding == Self::Utf16Be {
            u16::from_be_bytes
        } else {
            u16::from_le_bytes
        };
        let text: String = char::decode_utf16(units.iter().map(|&bytes| unit(bytes)))
            .map(|character| character.unwrap_or(char::REPLACEMENT_CHARACTER))
            .collect();
        SmallText::from_string(text)
    }

    /// `text` in UTF-16, each unit with its bytes in this order.
    fn encode(self, text: &[u8]) -> Vec<u16> {
        let unit = if self == Self::Utf16Be {
            u16::to_be
        } else {
            u16::to_le
        };
        String::from_utf8_lossy(text)
            .encode_utf16()
            .map(unit)
            .collect()
    }
}

/// The number of units before the terminator of the UTF-16 text at `text`,
/// which are not more than `limit`.
unsafe fn utf16_length(text: *const c_void, limit: usize) -> usize {
    let text = text.cast::<[u8; 2]>();
    let mut units = 0;
    while units < limit && *text.add(units) != [0, 0] {
        units += 1;
    }
    units
}

/// The engine's value behind one of the C API; NULL for a null pointer.
unsafe fn engine_value<'a>(value: *const Sqlite3Value) -> &'a SqliteValue {
    value
        .as_ref()
        .map_or(&SqliteValue::Null, |value| value.get())
}

/// The table column that a result column shows. All `None` for an expression.
struct ColumnSource {
    declared_type: Option<CString>,
    database: Option<CString>,
    table: Option<CString>,
    column: Option<CString>,
}

/// Marks a statement as executing for as long as it exists.
struct Execution<'a> {
    running: &'a Cell<bool>,
    handle: &'a Sqlite3,
}

impl<'a> Execution<'a> {
    fn begin(running: &'a Cell<bool>, handle: &'a Sqlite3) -> Self {
        running.set(true);
        handle.executing.set(handle.executing.get() + 1);
        Self { running, handle }
    }
}

impl Drop for Execution<'_> {
    fn drop(&mut self) {
        let depth = self.handle.executing.get();
        self.handle.end_auxiliary_data(depth);
        self.running.set(false);
        self.handle.executing.set(depth - 1);
    }
}

impl Sqlite3Stmt {
    fn sql(&self) -> &str {
        // SAFETY: `sql` was built from a `&str` without NUL bytes.
        unsafe { std::str::from_utf8_unchecked(self.sql.as_bytes()) }
    }

    /// Whether the statement has been stepped and neither ended nor been reset.
    fn is_busy(&self) -> bool {
        self.running.get() || self.rows.is_some()
    }

    /// Free what was returned from the current row before the row goes.
    fn forget_row(&mut self) {
        self.text_cache.clear();
        self.column_values.clear();
    }

    /// Hand the statement to its C caller, as the newest of its connection.
    unsafe fn into_handle(self: Box<Self>) -> *mut Self {
        let newest = &raw const (*self.db).newest_statement;
        let stmt = Box::into_raw(self);
        let older = (*newest).replace(stmt);
        (*stmt).older_statement.set(older);
        if let Some(older) = older.as_ref() {
            older.newer_statement.set(stmt);
        }
        stmt
    }

    /// Take back what [`Self::into_handle`] handed out.
    unsafe fn from_handle(stmt: *mut Self) -> Box<Self> {
        let (older, newer) = ((*stmt).older_statement.get(), (*stmt).newer_statement.get());
        if let Some(older) = older.as_ref() {
            older.newer_statement.set(newer);
        }
        if let Some(newer) = newer.as_ref() {
            newer.older_statement.set(older);
        } else {
            (*(*stmt).db).newest_statement.set(older);
        }
        Box::from_raw(stmt)
    }

    /// The result code of the last step as `sqlite3_reset` and
    /// `sqlite3_finalize` return it.
    unsafe fn outcome(&self) -> c_int {
        match self.last_step_code {
            SQLITE_ROW | SQLITE_DONE => SQLITE_OK,
            code => (*self.db).visible_code(code),
        }
    }

    fn refresh_column_metadata(&mut self) {
        let Some(prepared) = self.prepared.as_ref() else {
            return;
        };
        self.column_count = usize_to_c_int_saturating(prepared.column_count());
        let generation = prepared.reprepare_count();
        if generation != self.column_names_generation {
            self.column_names = prepared
                .column_names()
                .iter()
                .map(|name| c_string_truncate_on_nul(name))
                .collect();
            self.column_names_generation = generation;
            self.column_sources = OnceCell::new();
        }
    }

    /// Some dynamically shaped results have only partial metadata: name the
    /// columns that their first row adds.
    fn cover_row_width(&mut self, width: usize) {
        for index in self.column_names.len()..width {
            self.column_names
                .push(c_string_truncate_on_nul(&format!("column{index}")));
        }
    }
}

type ExecCallback = unsafe extern "C" fn(
    parg: *mut c_void,
    ncols: c_int,
    values: *mut *mut c_char,
    names: *mut *mut c_char,
) -> c_int;

// ── Helper: convert FrankenError → c_int ────────────────────────────

/// The extended result code of `err`.
fn extended_code(err: &FrankenError) -> c_int {
    parse_embedded_vdbe_result_code(err).unwrap_or_else(|| err.extended_error_code())
}

/// The text of `err` for `sqlite3_errmsg`. The engine tells more about a lock
/// or an I/O failure than SQLite, whose programs look for "database is locked"
/// to learn that they should try again: those have the text of their code.
fn error_text(err: &FrankenError) -> String {
    match err {
        FrankenError::Busy
        | FrankenError::BusyRecovery
        | FrankenError::BusySnapshot { .. }
        | FrankenError::DatabaseLocked { .. }
        | FrankenError::LockFailed { .. }
        | FrankenError::WriteConflict { .. }
        | FrankenError::SerializationFailure { .. }
        | FrankenError::SnapshotTooOld { .. }
        | FrankenError::Io(_)
        | FrankenError::IoRead { .. }
        | FrankenError::IoWrite { .. }
        | FrankenError::ShortRead { .. } => {
            tracing::debug!(target: "fsqlite.compat", error = %err, "lock or I/O failure");
            ErrorCode::message(extended_code(err)).to_owned()
        }
        _ => err.to_string(),
    }
}

/// The error with `code` and the text SQLite has for it.
fn coded_error(code: c_int) -> FrankenError {
    FrankenError::FunctionResultCode {
        code,
        message: ErrorCode::message(code).to_owned(),
    }
}

fn invalid_sql_text() -> FrankenError {
    FrankenError::ParseError {
        offset: 0,
        detail: "SQL text is not valid UTF-8".to_owned(),
    }
}

/// Whether `db` is a handle that can still run statements.
unsafe fn is_open(db: *const Sqlite3) -> bool {
    db.as_ref()
        .is_some_and(|handle| handle.open_connection().is_some())
}

/// The connection of `db`, also while `sqlite3_close_v2` waits for its last
/// statement.
unsafe fn connection_of<'a>(db: *const Sqlite3) -> Option<&'a Connection> {
    db.as_ref().and_then(|handle| handle.conn.as_ref())
}

/// A pointer of the application's, passed back to its callbacks.
#[derive(Clone, Copy)]
struct AppPointer(*mut c_void);

// SAFETY: this library never follows the pointer. The functions that take one
// require callbacks that may use it on the thread that runs the statement.
unsafe impl Send for AppPointer {}
// SAFETY: as above.
unsafe impl Sync for AppPointer {}

impl AppPointer {
    fn get(self) -> *mut c_void {
        self.0
    }
}

/// Whether `SQLITE_CONFIG_URI` made every open and ATTACH read `file:` URIs.
static URI_FILENAMES: AtomicBool = AtomicBool::new(false);

/// Where `SQLITE_CONFIG_LOG` wants to have errors reported.
static ERROR_LOG: Mutex<Option<ErrorLog>> = Mutex::new(None);

#[derive(Clone, Copy)]
struct ErrorLog {
    callback: unsafe extern "C" fn(context: *mut c_void, code: c_int, text: *const c_char),
    context: AppPointer,
}

impl ErrorLog {
    fn current() -> Option<Self> {
        *ERROR_LOG.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Report an error with the extended result code `code`.
    fn report(code: c_int, text: impl FnOnce() -> String) {
        if let Some(log) = Self::current() {
            let text = c_string_truncate_on_nul(&text());
            // SAFETY: the caller of `sqlite3_config` vouches for the callback.
            unsafe { (log.callback)(log.context.get(), code, text.as_ptr()) };
        }
    }
}

/// Run `operation`, reporting a panic of the engine as an internal error of
/// `api`: it must not unwind into the C caller.
fn contained<T>(
    api: &str,
    operation: impl FnOnce() -> Result<T, FrankenError>,
) -> Result<T, FrankenError> {
    catch_unwind(AssertUnwindSafe(operation)).unwrap_or_else(|_| {
        tracing::error!(target: "fsqlite.compat", api_func = api, "engine panicked");
        Err(FrankenError::Internal(format!("Rust panic during {api}")))
    })
}

/// Run `operation` as the statement `sql`, which `sqlite3_interrupt` and the
/// progress handler can stop.
fn interruptible<T>(
    conn: &Connection,
    sql: &str,
    operation: impl FnOnce() -> Result<T, FrankenError>,
) -> Result<T, FrankenError> {
    let Some(statement) = conn.begin_interruptible()? else {
        return operation();
    };
    let result = operation();
    block_on(statement.finish(Some(sql), result))
}

fn parse_embedded_vdbe_result_code(err: &FrankenError) -> Option<c_int> {
    let FrankenError::Internal(message) = err else {
        return None;
    };
    let suffix = message.strip_prefix("VDBE halted with code ")?;
    let (code_text, _) = suffix.split_once(':')?;
    code_text.parse::<c_int>().ok()
}

fn usize_to_c_int_saturating(value: usize) -> c_int {
    c_int::try_from(value).unwrap_or(c_int::MAX)
}

fn c_string_truncate_on_nul(value: &str) -> CString {
    let bytes = value.as_bytes();
    let nul_index = bytes
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(bytes.len());

    // SAFETY: the prefix before the first NUL byte contains no interior NULs.
    unsafe { CString::from_vec_unchecked(bytes[..nul_index].to_vec()) }
}

fn prepared_step_mode(statement: &Statement) -> PreparedStepMode {
    match statement {
        Statement::Insert(stmt) if stmt.returning.is_empty() => PreparedStepMode::Execute,
        Statement::Update(stmt) if stmt.returning.is_empty() => PreparedStepMode::Execute,
        Statement::Delete(stmt) if stmt.returning.is_empty() => PreparedStepMode::Execute,
        _ => PreparedStepMode::Query,
    }
}

/// How far SQLite reads `sql` until it reports `error`: to a token that is
/// none, past one that cannot stand there, or else the whole statement.
fn tail_after_error(sql: &str, error: &ParseError) -> usize {
    let (start, end) = (error.span.start as usize, error.span.end as usize);
    if start == end {
        return sql.len();
    }
    match error.kind {
        ParseErrorKind::Tokenizer if error.message.starts_with("unrecognized token: ") => start,
        ParseErrorKind::UnexpectedToken => end,
        // A number out of range is a token all the same, and other errors may be
        // about what stands before the token.
        _ => Lexer::tokenize(&sql[start..])
            .iter()
            .find(|token| token.kind == TokenKind::Semicolon)
            .map_or(sql.len(), |token| start + token.span.end as usize),
    }
}

/// Compile the next statement of `sql`, whose text begins at `start`, and
/// return it with the offset just past it. `None` when only white space and
/// comments are left. After an error, `error_tail` has that offset.
///
/// # Safety
/// `db` must be a live handle.
unsafe fn compile_statement(
    db: *mut Sqlite3,
    sql: &str,
    parser: &mut Parser,
    start: usize,
) -> Result<Option<(Box<Sqlite3Stmt>, usize)>, FrankenError> {
    // SAFETY: the handle is a stable heap allocation that `connection_use`
    // keeps alive for as long as the statement that borrows it exists.
    let handle: &'static Sqlite3 = &*db;
    let Some(conn) = handle.open_connection() else {
        return Err(coded_error(SQLITE_MISUSE));
    };
    let connection_use = ConnectionUse::new(db);
    handle.error_offset.set(None);
    handle.error_tail.set(sql.len());
    let parsed = match parser.parse_next_statement_with_tail() {
        Ok(parsed) => parsed,
        Err(error) => {
            handle.error_tail.set(tail_after_error(sql, &error));
            let parsed = (error.span.start as usize).saturating_sub(start);
            if parsed > handle.limit(SQLITE_LIMIT_SQL_LENGTH) {
                return Err(FrankenError::TooBig);
            }
            // As in SQLite only an error about a token has a place: a text that
            // ends too early has none.
            let is_about_token = error.span.start < error.span.end
                && matches!(
                    error.kind,
                    ParseErrorKind::Tokenizer | ParseErrorKind::UnexpectedToken
                );
            handle.error_offset.set(is_about_token.then_some(parsed));
            return Err(Connection::parse_error_to_franken_error(sql, error));
        }
    };
    let Some((statement, tail_offset)) = parsed else {
        return Ok(None);
    };
    handle.error_tail.set(tail_offset);
    let consumed_sql = &sql[start..tail_offset];
    let param_info = compute_prepared_param_info(consumed_sql);
    shared::check_statement(
        &handle.limits.get(),
        consumed_sql,
        param_info.bindings.len(),
    )?;
    let step_mode = prepared_step_mode(&statement);
    let prepare = || block_on(conn.prepare(consumed_sql));
    let prepared = Sqlite3::with_collations(db, prepare)
        .inspect_err(|_| handle.error_offset.set(conn.error_offset()))?;
    let column_names = prepared
        .column_names()
        .iter()
        .map(|name| c_string_truncate_on_nul(name))
        .collect();

    let statement = Box::new(Sqlite3Stmt {
        db,
        sql: c_string_truncate_on_nul(consumed_sql),
        step_mode,
        transaction_use: TransactionUse::of(&statement),
        read_only: shared::is_read_only(&statement),
        explain: shared::explain_mode(&statement),
        column_count: usize_to_c_int_saturating(prepared.column_count()),
        column_names_generation: prepared.reprepare_count(),
        prepared: Some(prepared),
        older_statement: Cell::new(std::ptr::null_mut()),
        newer_statement: Cell::new(std::ptr::null_mut()),
        running: Cell::new(false),
        runs: Cell::new(0),
        forgotten_reprepares: Cell::new(0),
        started: None,
        rows: None,
        cursor: 0,
        active_row: false,
        last_step_code: SQLITE_OK,
        column_names,
        column_sources: OnceCell::new(),
        text_cache: Vec::new(),
        column_values: BTreeMap::new(),
        utf16_texts: RefCell::default(),
        bindings: param_info.bindings,
        zeroblobs: Vec::new(),
        param_names: param_info.param_names,
        _connection_use: connection_use,
    });
    Ok(Some((statement, tail_offset)))
}

/// Parameter binding layout computed once at prepare time. bd-w2i2w.
struct PreparedParamInfo {
    /// One NULL slot per bindable parameter (index `i` → `bindings[i - 1]`).
    bindings: Vec<SqliteValue>,
    /// Full name (with sigil) per 1-based index, `None` for anonymous or unused slots.
    param_names: Vec<Option<CString>>,
}

/// Enumerate a statement's bind parameters and their SQLite-canonical indices
/// ([`fsqlite_parser::bind_parameter_slots`]), as `sqlite3_bind_parameter_count`
/// / `_index` / `_name` report them. `bindings` is sized to the largest index
/// (all NULL); `param_names[i - 1]` is the sigil-prefixed name of index `i`, or
/// `None` for anonymous or unused slots. bd-w2i2w.
fn compute_prepared_param_info(sql: &str) -> PreparedParamInfo {
    let slots = fsqlite_parser::bind_parameter_slots(sql);
    let count = slots.count;
    let mut param_names: Vec<Option<CString>> = vec![None; count];
    for (index, full) in slots.names {
        if index >= 1 && index <= count {
            param_names[index - 1] = CString::new(full).ok();
        }
    }

    PreparedParamInfo {
        bindings: vec![SqliteValue::Null; count],
        param_names,
    }
}

fn run_c_statement(
    prepared: &fsqlite::PreparedStatement<'_>,
    mode: PreparedStepMode,
    bindings: &[SqliteValue],
) -> Result<Vec<fsqlite::Row>, FrankenError> {
    match (mode, bindings.is_empty()) {
        (PreparedStepMode::Query, true) => block_on(prepared.query()),
        (PreparedStepMode::Query, false) => block_on(prepared.query_with_params(bindings)),
        (PreparedStepMode::Execute, true) => block_on(prepared.execute()).map(|_| Vec::new()),
        (PreparedStepMode::Execute, false) => {
            block_on(prepared.execute_with_params(bindings)).map(|_| Vec::new())
        }
    }
}

/// Execute `stmt` from the start and return all its rows.
///
/// # Safety
/// `stmt` must be a live handle that is not executing. No reference to it may
/// be held: the trace callback and the functions it calls may use it.
unsafe fn execute_statement(stmt: *mut Sqlite3Stmt) -> Result<Vec<fsqlite::Row>, FrankenError> {
    let handle = &*(*stmt).db;
    let in_callback = handle.executing.get() != 0;
    let _execution = Execution::begin(&(*stmt).running, handle);
    if handle.trace.get().wants_times() {
        (*stmt).started = Some(Instant::now());
    }
    let runs = &(*stmt).runs;
    runs.set(runs.get().wrapping_add(1));
    report_start(stmt);

    let result = contained("statement execution", || {
        let s = &*stmt;
        // The limit may have been lowered since the values were bound.
        if s.bindings.iter().any(|value| handle.is_too_long(value)) {
            return Err(FrankenError::TooBig);
        }
        // Both are gone once `sqlite3_close_v2` has let go of the files.
        let (Some(conn), Some(prepared)) = (handle.conn.as_ref(), s.prepared.as_ref()) else {
            return Err(coded_error(SQLITE_MISUSE));
        };
        let in_transaction = conn.in_transaction() || conn.in_blob_transaction();
        if in_callback && let Some(reason) = refusal_in_callback(s.transaction_use, in_transaction)
        {
            return Err(FrankenError::FunctionResultCode {
                code: SQLITE_BUSY,
                message: reason.to_owned(),
            });
        }
        let run = || run_c_statement(prepared, s.step_mode, &s.bindings);
        interruptible(conn, s.sql(), || {
            let mut count = 0;
            loop {
                match Sqlite3::with_collations(s.db, run) {
                    Err(error)
                        if handle.try_again(
                            conn,
                            &error,
                            s.transaction_use,
                            in_transaction,
                            count,
                        ) =>
                    {
                        count = count.saturating_add(1);
                    }
                    result => return result,
                }
            }
        })
    });
    match result {
        Err(FrankenError::QueryReturnedNoRows) => Ok(Vec::new()),
        result => result,
    }
}

/// Report the beginning of an execution to the callback of `sqlite3_trace` or
/// `sqlite3_trace_v2`.
///
/// # Safety
/// As for [`execute_statement`].
unsafe fn report_start(stmt: *mut Sqlite3Stmt) {
    let handle = &*(*stmt).db;
    let trace = handle.trace.get();
    if let Some(callback) = trace.statements {
        let text = sqlite3_expanded_sql(stmt);
        callback(trace.context, text);
        sqlite3_free(text.cast());
    } else if trace.mask & SQLITE_TRACE_STMT != 0 {
        // A statement that another one runs is shown as a comment.
        let comment = (handle.executing.get() > 1)
            .then(|| c_string_truncate_on_nul(&format!("-- {}", (*stmt).sql())));
        let text = comment.as_ref().unwrap_or(&(*stmt).sql).as_ptr();
        handle.report(SQLITE_TRACE_STMT, stmt.cast(), text.cast_mut().cast());
    }
}

/// Report the end of an execution whose time was taken.
///
/// # Safety
/// As for [`execute_statement`].
unsafe fn report_profile(stmt: *mut Sqlite3Stmt) {
    if let Some(started) = (*stmt).started.take() {
        let elapsed = started.elapsed().as_nanos();
        let handle = &*(*stmt).db;
        let trace = handle.trace.get();
        if let Some(callback) = trace.times {
            let nanoseconds = u64::try_from(elapsed).unwrap_or(u64::MAX);
            callback(trace.times_context, (*stmt).sql.as_ptr(), nanoseconds);
        }
        let mut nanoseconds = i64::try_from(elapsed).unwrap_or(i64::MAX);
        handle.report(
            SQLITE_TRACE_PROFILE,
            stmt.cast(),
            std::ptr::from_mut(&mut nanoseconds).cast(),
        );
    }
}

/// Step `stmt`, as `sqlite3_step` and `sqlite3_exec` do.
///
/// # Safety
/// As for [`execute_statement`], except that it may be executing.
unsafe fn step_statement(stmt: *mut Sqlite3Stmt) -> c_int {
    let handle = &*(*stmt).db;
    if (*stmt).running.get() {
        return handle.set_error_code(SQLITE_MISUSE);
    }

    // First call: execute the statement and keep all its rows.
    if (*stmt).rows.is_none() {
        let result = execute_statement(stmt);
        let s = &mut *stmt;
        s.refresh_column_metadata();
        s.cursor = 0;
        s.active_row = false;
        s.forget_row();
        match result {
            Ok(rows) => {
                handle.clear_error();
                if let Some(first) = rows.first() {
                    s.cover_row_width(first.values().len());
                }
                s.rows = Some(rows);
            }
            Err(error) => {
                tracing::warn!(target: "fsqlite.compat", error = %error, sql = s.sql(), "statement failed");
                s.last_step_code = extended_code(&error);
                let code = handle.set_error(&error);
                ErrorLog::report(s.last_step_code, || {
                    format!("statement aborts: {}; [{}]", error_text(&error), s.sql())
                });
                report_profile(stmt);
                return code;
            }
        }
    }

    let s = &mut *stmt;
    s.forget_row();
    if let Some(row) = s.rows.as_ref().and_then(|rows| rows.get(s.cursor)) {
        s.text_cache.resize(row.values().len(), None);
        s.cursor += 1;
        s.active_row = true;
        s.last_step_code = SQLITE_ROW;
        handle.report(SQLITE_TRACE_ROW, stmt.cast(), std::ptr::null_mut());
        SQLITE_ROW
    } else {
        // The next step after DONE starts a fresh execution with the same
        // bindings. Release the exhausted result, including for DML.
        s.rows = None;
        s.active_row = false;
        s.last_step_code = SQLITE_DONE;
        report_profile(stmt);
        SQLITE_DONE
    }
}

/// Destroy `stmt` and return the outcome of its last step.
///
/// # Safety
/// As for [`execute_statement`]. The connection may be closed when this
/// returns, if `sqlite3_close_v2` left that to its last statement.
unsafe fn destroy_statement(stmt: *mut Sqlite3Stmt) -> c_int {
    report_profile(stmt);
    let outcome = (*stmt).outcome();
    drop(Sqlite3Stmt::from_handle(stmt));
    outcome
}

/// Hand one row to the callback of `sqlite3_exec`.
unsafe fn emit_exec_callback_row(
    column_names: &[CString],
    row: &[SqliteValue],
    blob_encoding: DatabaseEncoding,
    callback: ExecCallback,
    parg: *mut c_void,
) -> c_int {
    let mut texts: Vec<Option<Vec<u8>>> = row
        .iter()
        .map(|value| {
            (!matches!(value, SqliteValue::Null))
                .then(|| sqlite_value_to_callback_bytes(value, blob_encoding))
        })
        .collect();
    let mut c_values: Vec<*mut c_char> = texts
        .iter_mut()
        .map(|text| {
            text.as_mut()
                .map_or(std::ptr::null_mut(), |text| text.as_mut_ptr().cast())
        })
        .collect();
    let mut c_names: Vec<*mut c_char> = column_names
        .iter()
        .take(row.len())
        .map(|name| name.as_ptr().cast_mut())
        .collect();
    callback(
        parg,
        usize_to_c_int_saturating(row.len()),
        c_values.as_mut_ptr(),
        c_names.as_mut_ptr(),
    )
}

/// The NUL-terminated text of `value`, whose bytes are in `blob_encoding` if it
/// is a BLOB.
fn sqlite_value_to_callback_bytes(value: &SqliteValue, blob_encoding: DatabaseEncoding) -> Vec<u8> {
    let mut bytes = sqlite_value_to_text_bytes(value, blob_encoding);
    bytes.push(0);
    bytes
}

/// The NUL-terminated text of `value`, column `i_col` of the current row,
/// built on first use and kept until the next step, reset or finalize. A
/// repeated call returns that same buffer: stock's sqlite3_column_text
/// pointer stays valid until then, and replacing the buffer freed the one an
/// earlier call had returned (bd-ava5f).
unsafe fn cache_stmt_text_bytes(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
    value: &SqliteValue,
) -> *const u8 {
    let blob_encoding = (*(*stmt).db).text_encoding();
    let cache = &mut (*stmt).text_cache;
    let index = i_col as usize;
    if cache.len() <= index {
        cache.resize(index + 1, None);
    }
    cache[index]
        .get_or_insert_with(|| sqlite_value_to_callback_bytes(value, blob_encoding))
        .as_ptr()
}

fn sqlite_value_to_text_bytes(value: &SqliteValue, blob_encoding: DatabaseEncoding) -> Vec<u8> {
    match value {
        SqliteValue::Null => Vec::new(),
        SqliteValue::Integer(number) => number.to_string().into_bytes(),
        value @ SqliteValue::Float(_) => value.to_text().into_bytes(),
        SqliteValue::Text(text) => text.as_bytes_direct().to_vec(),
        SqliteValue::Blob(bytes) if blob_encoding == DatabaseEncoding::Utf8 => bytes.to_vec(),
        SqliteValue::Blob(bytes) => SmallText::from_record_text_bytes(bytes, blob_encoding)
            .as_bytes_direct()
            .to_vec(),
    }
}

/// Run the statements of `sql` for `sqlite3_exec`, which has no binding
/// interface: every parameter is NULL. The result code is also the last error
/// of `db`.
///
/// # Safety
/// `db` must be a live handle that stays open for the whole call.
unsafe fn execute_exec_batch(
    db: *mut Sqlite3,
    sql: &str,
    callback: Option<ExecCallback>,
    parg: *mut c_void,
) -> c_int {
    let handle = &*db;
    let mut parser = Parser::from_sql(sql);
    let mut start = 0;

    loop {
        // Each statement's own text begins at its first visible character.
        let blank = |byte: &u8| matches!(byte, b' ' | b'\t'..=b'\r');
        start += sql.as_bytes()[start..]
            .iter()
            .take_while(|byte| blank(byte))
            .count();
        let compiled = contained("sqlite3_exec", || {
            compile_statement(db, sql, &mut parser, start)
        });
        let (stmt, tail_offset) = match compiled {
            Ok(Some((stmt, tail_offset))) => (stmt.into_handle(), tail_offset),
            Ok(None) => {
                handle.clear_error();
                return SQLITE_OK;
            }
            Err(error) => {
                tracing::warn!(
                    target: "fsqlite.compat",
                    error = %error,
                    "sqlite3_exec failed to compile a statement"
                );
                return handle.set_compile_error(&error, &sql[start..]);
            }
        };

        while step_statement(stmt) == SQLITE_ROW {
            if let Some(callback) = callback
                && let Some(row) = current_row(stmt)
                && emit_exec_callback_row(
                    &(*stmt).column_names,
                    row,
                    handle.text_encoding(),
                    callback,
                    parg,
                ) != SQLITE_OK
            {
                destroy_statement(stmt);
                return handle.set_error_code(SQLITE_ABORT);
            }
        }
        let code = destroy_statement(stmt);
        if code != SQLITE_OK {
            return code;
        }
        start = tail_offset;
    }
}

unsafe fn write_error_message(errmsg: *mut *mut c_char, message: &str) {
    if !errmsg.is_null() {
        *errmsg = allocate_c_string(message.as_bytes());
    }
}

/// Copy `text` into memory that the caller frees with `sqlite3_free`.
unsafe fn allocate_c_string(text: &[u8]) -> *mut c_char {
    let copy = libc_malloc(text.len() + 1);
    if !copy.is_null() {
        std::ptr::copy_nonoverlapping(text.as_ptr(), copy, text.len());
        *copy.add(text.len()) = 0;
    }
    copy.cast()
}

// ── sqlite3_open ────────────────────────────────────────────────────

/// Open a new database connection.
///
/// # Safety
/// `filename` must be a valid null-terminated C string (or null for `:memory:`).
/// `pp_db` must point to a valid `*mut Sqlite3` location.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_open(filename: *const c_char, pp_db: *mut *mut Sqlite3) -> c_int {
    open_database(
        filename,
        pp_db,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE,
        std::ptr::null(),
    )
}

/// Open a new database connection with the `SQLITE_OPEN_*` bits of `flags`.
/// The only VFS is the platform's own, by its SQLite name or null.
///
/// # Safety
/// As for `sqlite3_open`; `vfs` must be null or a null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_open_v2(
    filename: *const c_char,
    pp_db: *mut *mut Sqlite3,
    flags: c_int,
    vfs: *const c_char,
) -> c_int {
    open_database(filename, pp_db, flags, vfs)
}

pub const SQLITE_OPEN_READONLY: c_int = 0x01;
pub const SQLITE_OPEN_READWRITE: c_int = 0x02;
pub const SQLITE_OPEN_CREATE: c_int = 0x04;
pub const SQLITE_OPEN_URI: c_int = 0x40;
pub const SQLITE_OPEN_MEMORY: c_int = 0x80;
pub const SQLITE_OPEN_SHAREDCACHE: c_int = 0x0002_0000;
pub const SQLITE_OPEN_PRIVATECACHE: c_int = 0x0004_0000;
pub const SQLITE_OPEN_NOFOLLOW: c_int = 0x0100_0000;
pub const SQLITE_OPEN_EXRESCODE: c_int = 0x0200_0000;

/// Open `filename` for `sqlite3_open` and `sqlite3_open_v2`. A failed open
/// yields a handle too: it reports the error until it is closed.
unsafe fn open_database(
    filename: *const c_char,
    pp_db: *mut *mut Sqlite3,
    flags: c_int,
    vfs: *const c_char,
) -> c_int {
    COMPAT_OPEN.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "open").entered();

    if pp_db.is_null() {
        return SQLITE_MISUSE;
    }
    let handle =
        contained("sqlite3_open", || open_handle(filename, flags, vfs)).unwrap_or_else(|error| {
            tracing::warn!(target: "fsqlite.compat", error = %error, "sqlite3_open failed");
            let code = extended_code(&error);
            if matches!(code & 0xff, SQLITE_CANTOPEN | SQLITE_NOTADB) {
                Sqlite3::without_connection(ErrorCode::message(code), code)
            } else {
                Sqlite3::without_connection(&error_text(&error), code)
            }
        });
    handle
        .extended_result_codes
        .set(flags & SQLITE_OPEN_EXRESCODE != 0);
    let code = handle.visible_code(handle.last_error_code.load(Ordering::Relaxed));
    *pp_db = Box::into_raw(Box::new(handle));
    code
}

unsafe fn open_handle(
    filename: *const c_char,
    flags: c_int,
    vfs: *const c_char,
) -> Result<Sqlite3, FrankenError> {
    let access = match flags & (SQLITE_OPEN_READONLY | SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE) {
        SQLITE_OPEN_READONLY => OpenAccess::ReadOnly,
        SQLITE_OPEN_READWRITE => OpenAccess::ReadWrite,
        access if access == SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE => {
            OpenAccess::ReadWriteCreate
        }
        _ => return Err(coded_error(SQLITE_MISUSE)),
    };
    let cache = flags & (SQLITE_OPEN_SHAREDCACHE | SQLITE_OPEN_PRIVATECACHE);
    let options = OpenOptions {
        access,
        uri: flags & SQLITE_OPEN_URI != 0 || URI_FILENAMES.load(Ordering::Relaxed),
        shared_cache: cache == SQLITE_OPEN_SHAREDCACHE,
        memory: flags & SQLITE_OPEN_MEMORY != 0,
        no_follow: flags & SQLITE_OPEN_NOFOLLOW != 0,
    };
    if !vfs.is_null() {
        let name = CStr::from_ptr(vfs).to_string_lossy();
        if name != shared::PLATFORM_VFS {
            return Err(FrankenError::function_error(format!("no such vfs: {name}")));
        }
    }
    let path = if filename.is_null() {
        ":memory:"
    } else {
        CStr::from_ptr(filename)
            .to_str()
            .map_err(|_| coded_error(SQLITE_CANTOPEN))?
    };
    if path.is_empty() && !options.memory {
        return open_temporary_handle(options);
    }

    tracing::info!(target: "fsqlite.compat", path = %path, "sqlite3_open");
    let connection = block_on(Connection::open_with_options_and_env(
        path,
        options,
        ConnectionEnv::default(),
    ))?;
    Ok(Sqlite3::new(connection, None))
}

/// Open the private file database that an empty filename asks for. Its files
/// are removed when the handle is closed.
fn open_temporary_handle(options: OpenOptions) -> Result<Sqlite3, FrankenError> {
    let folder = TemporaryFolder::create().map_err(|error| {
        tracing::warn!(
            target: "fsqlite.compat",
            error = %error,
            "sqlite3_open failed to create a folder for a temporary database"
        );
        coded_error(SQLITE_CANTOPEN)
    })?;
    Ok(Sqlite3::new(folder.open_new(options)?, Some(folder)))
}

// ── sqlite3_close ───────────────────────────────────────────────────

/// Close a database connection.
///
/// # Safety
/// `db` must be null or a live handle obtained from `sqlite3_open`.
/// A successful close invalidates the handle. A `SQLITE_BUSY` or other error
/// leaves it open so the caller can finalize statements and retry.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_close(db: *mut Sqlite3) -> c_int {
    close_database(db, false)
}

/// Close a database connection now, or when its last statement and backup
/// are finished.
///
/// # Safety
/// `db` must be null or a live handle obtained from `sqlite3_open`. The caller
/// must not use it again, except through its statements and backups.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_close_v2(db: *mut Sqlite3) -> c_int {
    close_database(db, true)
}

unsafe fn close_database(db: *mut Sqlite3, defer: bool) -> c_int {
    COMPAT_CLOSE.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "close").entered();

    let Some(handle) = db.as_ref() else {
        return SQLITE_OK;
    };
    if handle.closing.get() {
        return SQLITE_MISUSE;
    }
    tracing::info!(target: "fsqlite.compat", "sqlite3_close");
    handle.report(SQLITE_TRACE_CLOSE, db.cast(), std::ptr::null_mut());

    // Prepared statements retain shared borrows of the connection, so nothing
    // may take it by value or by mutable reference before they are gone.
    if handle.active_use_count() == 0 {
        return destroy_connection(db, defer);
    }
    if defer {
        handle.closing.set(true);
        close_ahead_of_statements(db);
        return SQLITE_OK;
    }
    handle.set_error_message_and_code(
        "unable to close due to unfinalized statements or unfinished backups",
        SQLITE_BUSY,
    )
}

/// Let go of the files of a connection that `sqlite3_close_v2` leaves to its
/// statements. Programs that free their statements late, as Python's sqlite3
/// module does, delete the database file after closing the connection and make
/// a new one under its name, which the engine refuses while a connection of
/// this process still has the old one open.
///
/// A statement keeps the rows it has not returned yet; running it again is a
/// misuse. A database in memory has no files, and one in use by a running
/// statement or a backup must stay open: they are closed after their last use.
///
/// # Safety
/// `db` must be a live handle.
unsafe fn close_ahead_of_statements(db: *mut Sqlite3) {
    let handle = &*db;
    let has_files = connection_of(db).is_some_and(|conn| !conn.database_file().is_empty());
    if !has_files
        || handle.executing.get() != 0
        || handle.statements().count() != handle.active_use_count()
    {
        return;
    }
    for stmt in handle.statements() {
        (*stmt).prepared = None;
    }
    let handle = &mut *db;
    if let Err(error) = close_engine(handle) {
        handle.set_error(&error);
    }
    let (conn, folder) = (handle.conn.take(), handle.temporary_folder.take());
    let client_data = handle.client_data.take();
    // A panic here is logged, and the connection is gone either way.
    let _ = contained("sqlite3_close_v2", || {
        drop(conn);
        drop(folder);
        drop(client_data);
        Ok(())
    });
}

/// Close the engine's connection of `handle`, which nothing may use any more.
fn close_engine(handle: &mut Sqlite3) -> Result<(), FrankenError> {
    let checkpoint = handle.checkpoint_on_close.get();
    let Some(conn) = handle.conn.as_mut() else {
        return Ok(());
    };
    contained("sqlite3_close", || {
        if checkpoint {
            block_on(conn.close_in_place())
        } else {
            block_on(conn.close_without_checkpoint_in_place())
        }
    })
    .inspect_err(|error| {
        tracing::warn!(target: "fsqlite.compat", error = %error, "sqlite3_close failed");
    })
}

/// Close the connection of `db` and free the handle. If the engine cannot
/// close it the handle stays, to be closed again, unless `force` is set.
///
/// # Safety
/// `db` must be a live handle whose connection nothing uses any more.
unsafe fn destroy_connection(db: *mut Sqlite3, force: bool) -> c_int {
    let handle = &mut *db;
    if let Err(error) = close_engine(handle) {
        let code = handle.set_error(&error);
        if !force {
            return code;
        }
    }

    let handle = Box::from_raw(db);
    // A panic here is logged, and the handle is gone either way.
    let _ = contained("sqlite3_close", || {
        drop(handle);
        Ok(())
    });
    SQLITE_OK
}

// ── sqlite3_exec ────────────────────────────────────────────────────

/// Execute one or more SQL statements.
///
/// # Safety
/// - `db` must be a valid handle from `sqlite3_open`.
/// - `sql` must be null, which runs nothing, or a null-terminated C string.
/// - `callback` may be null.  If non-null, it is invoked for each result row.
/// - `errmsg` may be null.  If non-null and an error occurs, it is set to a
///   malloc'd string that the caller must free with `sqlite3_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_exec(
    db: *mut Sqlite3,
    sql: *const c_char,
    callback: Option<ExecCallback>,
    parg: *mut c_void,
    errmsg: *mut *mut c_char,
) -> c_int {
    COMPAT_EXEC.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "exec").entered();

    if !errmsg.is_null() {
        *errmsg = std::ptr::null_mut();
    }
    if !is_open(db) {
        return SQLITE_MISUSE;
    }
    let sql = if sql.is_null() { c"".as_ptr() } else { sql };

    let handle = &*db;
    // The callbacks may close the connection. Between two statements nothing
    // else would keep it open.
    let _connection_use = ConnectionUse::new(db);
    let code = match CStr::from_ptr(sql).to_str() {
        Ok(sql) => {
            tracing::info!(target: "fsqlite.compat", sql = %sql, "sqlite3_exec");
            execute_exec_batch(db, sql, callback, parg)
        }
        Err(_) => handle.set_error(&invalid_sql_text()),
    };
    if code != SQLITE_OK {
        write_error_message(errmsg, &handle.last_error_message());
    }
    code
}

/// The strings that `sqlite3_get_table` collects.
#[derive(Default)]
struct TextTable {
    /// The names of the columns, and then the rows.
    cells: Vec<*mut c_char>,
    columns: usize,
    rows: c_int,
    mismatched: bool,
}

unsafe extern "C" fn collect_row(
    table: *mut c_void,
    columns: c_int,
    values: *mut *mut c_char,
    names: *mut *mut c_char,
) -> c_int {
    let table = &mut *table.cast::<TextTable>();
    let columns = usize::try_from(columns).unwrap_or_default();
    let copy = |cell: *mut c_char| {
        if cell.is_null() {
            cell
        } else {
            allocate_c_string(CStr::from_ptr(cell).to_bytes())
        }
    };
    if table.rows == 0 {
        table.columns = columns;
        table
            .cells
            .extend((0..columns).map(|i| copy(*names.add(i))));
    } else if table.columns != columns {
        table.mismatched = true;
        return 1;
    }
    table
        .cells
        .extend((0..columns).map(|i| copy(*values.add(i))));
    table.rows += 1;
    0
}

/// Run the statements of `sql` and collect the rows as strings, NULL as a null
/// pointer. The names of the columns come first. `sqlite3_free_table` frees
/// the result.
///
/// # Safety
/// As for `sqlite3_exec`. `result` must be valid for a write, `rows` and
/// `columns` too unless they are null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_get_table(
    db: *mut Sqlite3,
    sql: *const c_char,
    result: *mut *mut *mut c_char,
    rows: *mut c_int,
    columns: *mut c_int,
    errmsg: *mut *mut c_char,
) -> c_int {
    if result.is_null() {
        return SQLITE_MISUSE;
    }
    *result = std::ptr::null_mut();
    for output in [rows, columns] {
        if let Some(output) = output.as_mut() {
            *output = 0;
        }
    }
    let mut table = TextTable::default();
    let context = (&raw mut table).cast();
    let mut code = sqlite3_exec(db, sql, Some(collect_row), context, errmsg);

    // The number of cells goes in front of them, for `sqlite3_free_table`.
    let count = table.cells.len() + 1;
    let cells: *mut *mut c_char = libc_malloc(count * size_of::<*mut c_char>()).cast();
    if cells.is_null() {
        for cell in table.cells {
            sqlite3_free(cell.cast());
        }
        return SQLITE_NOMEM;
    }
    *cells = std::ptr::without_provenance_mut(count);
    std::ptr::copy_nonoverlapping(table.cells.as_ptr(), cells.add(1), table.cells.len());

    if table.mismatched {
        let message = "sqlite3_get_table() called with two or more incompatible queries";
        code = (*db).set_error_message_and_code(message, SQLITE_ERROR);
        if !errmsg.is_null() {
            sqlite3_free((*errmsg).cast());
            write_error_message(errmsg, message);
        }
    }
    if code != SQLITE_OK {
        sqlite3_free_table(cells.add(1));
        return code;
    }
    *result = cells.add(1);
    if let Some(rows) = rows.as_mut() {
        *rows = table.rows;
    }
    if let Some(columns) = columns.as_mut() {
        *columns = usize_to_c_int_saturating(table.columns);
    }
    SQLITE_OK
}

/// Free what `sqlite3_get_table` returned.
///
/// # Safety
/// `table` must be null or such a result that was not freed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_free_table(table: *mut *mut c_char) {
    if table.is_null() {
        return;
    }
    let cells = table.sub(1);
    for index in 1..(*cells).addr() {
        sqlite3_free((*cells.add(index)).cast());
    }
    sqlite3_free(cells.cast());
}

/// Free memory allocated by this library (for errmsg from `sqlite3_exec`).
///
/// # Safety
/// `ptr` must have been allocated by this library or be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_free(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    // We use a simple Vec<u8> allocation strategy: find the length and dealloc.
    // Since we allocated via libc malloc in sqlite3_exec, use libc free.
    libc_free(ptr);
}

// Thin wrappers around libc malloc/free so we don't depend on the libc crate
// directly (it's in the workspace via nix but we keep the surface minimal).
const ALLOC_HEADER_SIZE: usize = std::mem::size_of::<usize>();
const ALLOC_HEADER_ALIGN: usize = std::mem::align_of::<usize>();

unsafe fn libc_malloc(size: usize) -> *mut u8 {
    // std::alloc requires the exact Layout for deallocation. Since sqlite3_free
    // doesn't receive the size, we must prefix the allocation with its size.
    let Ok(layout) = std::alloc::Layout::from_size_align(
        size.saturating_add(ALLOC_HEADER_SIZE),
        ALLOC_HEADER_ALIGN,
    ) else {
        return std::ptr::null_mut();
    };
    let ptr = std::alloc::alloc(layout);
    if ptr.is_null() {
        return ptr;
    }
    let size_bytes = size.to_ne_bytes();
    std::ptr::copy_nonoverlapping(size_bytes.as_ptr(), ptr, ALLOC_HEADER_SIZE);
    ptr.add(ALLOC_HEADER_SIZE)
}

unsafe fn libc_free(ptr: *mut c_void) {
    if ptr.is_null() {
        return;
    }
    let real_ptr = ptr.cast::<u8>().sub(ALLOC_HEADER_SIZE);
    let mut size_bytes = [0_u8; ALLOC_HEADER_SIZE];
    std::ptr::copy_nonoverlapping(real_ptr, size_bytes.as_mut_ptr(), ALLOC_HEADER_SIZE);
    let size = usize::from_ne_bytes(size_bytes);
    if let Ok(layout) =
        std::alloc::Layout::from_size_align(size + ALLOC_HEADER_SIZE, ALLOC_HEADER_ALIGN)
    {
        std::alloc::dealloc(real_ptr, layout);
    }
}

// ── sqlite3_prepare_v2 ─────────────────────────────────────────────

/// Compile an SQL statement.
///
/// # Safety
/// - `db` must be a valid handle.
/// - `sql` must be a valid UTF-8 C string with at least `n_byte` bytes
///   (or null-terminated if `n_byte` < 0).
/// - `pp_stmt` must point to a valid `*mut Sqlite3Stmt` location.
/// - `pz_tail` may be null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare_v2(
    db: *mut Sqlite3,
    sql: *const c_char,
    n_byte: c_int,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_char,
) -> c_int {
    sqlite3_prepare_v3(db, sql, n_byte, 0, pp_stmt, pz_tail)
}

/// `sqlite3_prepare_v2` under its old name, whose statements SQLite does not
/// compile again when the schema changes. Here they are like the others.
///
/// # Safety
/// As for `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare(
    db: *mut Sqlite3,
    sql: *const c_char,
    n_byte: c_int,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_char,
) -> c_int {
    sqlite3_prepare_v3(db, sql, n_byte, 0, pp_stmt, pz_tail)
}

/// `sqlite3_prepare_v3`: refuse virtual tables.
pub const SQLITE_PREPARE_NO_VTAB: c_uint = 0x04;
/// `sqlite3_prepare_v3`: apply the restrictions on SQL from the schema.
pub const SQLITE_PREPARE_FROM_DDL: c_uint = 0x20;

/// Compile an SQL statement.
///
/// `SQLITE_PREPARE_NO_VTAB` and `SQLITE_PREPARE_FROM_DDL`, which forbid
/// something, are refused with `SQLITE_MISUSE`, as the engine would not enforce
/// them. The other `flags` are hints that change nothing here.
///
/// # Safety
/// As for `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare_v3(
    db: *mut Sqlite3,
    sql: *const c_char,
    n_byte: c_int,
    flags: c_uint,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_char,
) -> c_int {
    COMPAT_PREPARE.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "prepare_v2").entered();

    if pp_stmt.is_null() {
        return SQLITE_MISUSE;
    }
    *pp_stmt = std::ptr::null_mut();
    if !pz_tail.is_null() {
        *pz_tail = std::ptr::null();
    }
    if sql.is_null() || !is_open(db) {
        return SQLITE_MISUSE;
    }

    let handle = &*db;
    if flags & (SQLITE_PREPARE_NO_VTAB | SQLITE_PREPARE_FROM_DDL) != 0 {
        return handle.set_error_message_and_code(
            "SQLITE_PREPARE_NO_VTAB and SQLITE_PREPARE_FROM_DDL are not supported",
            SQLITE_MISUSE,
        );
    }
    let bytes = match usize::try_from(n_byte) {
        Err(_) => CStr::from_ptr(sql).to_bytes(),
        Ok(length) => {
            let bytes = std::slice::from_raw_parts(sql.cast::<u8>(), length);
            // A length that counts the terminator is not a limit on the text.
            if length > handle.limit(SQLITE_LIMIT_SQL_LENGTH) && bytes.last() != Some(&0) {
                return handle.set_error_message_and_code("statement too long", SQLITE_TOOBIG);
            }
            bytes
                .iter()
                .position(|&byte| byte == 0)
                .map_or(bytes, |end| &bytes[..end])
        }
    };
    let Ok(source) = std::str::from_utf8(bytes) else {
        return handle.set_error(&invalid_sql_text());
    };

    let compiled = contained("sqlite3_prepare_v2", || {
        compile_statement(db, source, &mut Parser::from_sql(source), 0)
    });
    match compiled {
        Ok(compiled) => {
            handle.clear_error();
            let tail_offset = if let Some((stmt, tail_offset)) = compiled {
                tracing::info!(target: "fsqlite.compat", sql = %stmt.sql(), "sqlite3_prepare_v2");
                *pp_stmt = stmt.into_handle();
                tail_offset
            } else {
                source.len()
            };
            if !pz_tail.is_null() {
                *pz_tail = sql.add(tail_offset);
            }
            SQLITE_OK
        }
        Err(error) => {
            tracing::warn!(target: "fsqlite.compat", error = %error, "sqlite3_prepare_v2 failed");
            if !pz_tail.is_null() {
                *pz_tail = sql.add(handle.error_tail.get());
            }
            handle.set_compile_error(&error, source)
        }
    }
}

// ── sqlite3_step ────────────────────────────────────────────────────

/// Step through a prepared statement.
///
/// Returns `SQLITE_ROW` when a result row is available, `SQLITE_DONE`
/// when execution is complete.
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_step(stmt: *mut Sqlite3Stmt) -> c_int {
    COMPAT_STEP.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "step").entered();

    if stmt.is_null() {
        return SQLITE_MISUSE;
    }
    step_statement(stmt)
}

// ── sqlite3_finalize ────────────────────────────────────────────────

/// Destroy a prepared statement.
///
/// # Safety
/// `stmt` must have been obtained from `sqlite3_prepare_v2` and must not
/// be used after this call.  Passing null is safe (no-op).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_finalize(stmt: *mut Sqlite3Stmt) -> c_int {
    COMPAT_FINALIZE.fetch_add(1, Ordering::Relaxed);
    let _span = tracing::info_span!("compat_api", api_func = "finalize").entered();

    if stmt.is_null() {
        return SQLITE_OK;
    }

    if (*stmt).running.get() {
        return (*(*stmt).db).set_error_code(SQLITE_MISUSE);
    }
    tracing::info!(target: "fsqlite.compat", "sqlite3_finalize");
    destroy_statement(stmt)
}

// ── sqlite3_reset ───────────────────────────────────────────────────

/// Reset a prepared statement so it can be stepped again.
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_reset(stmt: *mut Sqlite3Stmt) -> c_int {
    if stmt.is_null() {
        return SQLITE_MISUSE;
    }

    if (*stmt).running.get() {
        return (*(*stmt).db).set_error_code(SQLITE_MISUSE);
    }

    report_profile(stmt);
    let s = &mut *stmt;
    let outcome = s.outcome();
    s.forget_row();
    s.rows = None;
    s.cursor = 0;
    s.active_row = false;
    s.last_step_code = SQLITE_OK;
    outcome
}

// ── Parameter binding (bd-w2i2w) ────────────────────────────────────

/// C `void(*)(void*)` destructor sentinel: do not free the caller's buffer.
pub const SQLITE_STATIC: isize = 0;
/// C `void(*)(void*)` destructor sentinel: SQLite must copy the caller's buffer.
pub const SQLITE_TRANSIENT: isize = -1;

/// The 5th argument of `sqlite3_bind_text`/`_blob`: an optional destructor for
/// the caller's buffer, or the `SQLITE_STATIC` / `SQLITE_TRANSIENT` sentinels.
type SqliteDestructor = Option<unsafe extern "C" fn(*mut c_void)>;

/// Invoke a caller-supplied destructor, but never the `SQLITE_STATIC` (null) or
/// `SQLITE_TRANSIENT` (-1) sentinels. Every bind copies the bytes immediately,
/// so a real destructor is safe to call right after the copy. bd-w2i2w.
unsafe fn run_bind_destructor(xdel: SqliteDestructor, ptr: *const c_void) {
    let Some(func) = xdel else {
        return; // SQLITE_STATIC (null): nothing to free.
    };
    let addr = func as usize as isize;
    if addr == SQLITE_TRANSIENT {
        return; // SQLITE_TRANSIENT sentinel is not a callable pointer.
    }
    func(ptr.cast_mut());
}

/// SQLite requires an explicit reset before rebinding a stepped statement,
/// including after DONE or an execution error. Check readiness before range
/// and before copying any caller data.
unsafe fn binding_slot_index(stmt: *mut Sqlite3Stmt, index: c_int) -> Result<usize, c_int> {
    let Some(stmt) = stmt.as_ref() else {
        return Err(SQLITE_MISUSE);
    };
    let db = &*stmt.db;
    if stmt.last_step_code != SQLITE_OK || stmt.running.get() {
        return Err(db.set_error_code(SQLITE_MISUSE));
    }
    if index < 1 || index as usize > stmt.bindings.len() {
        return Err(db.set_error_code(SQLITE_RANGE));
    }
    db.clear_error();
    Ok(index as usize - 1)
}

unsafe fn store_binding(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    value: impl FnOnce() -> SqliteValue,
) -> c_int {
    match binding_slot_index(stmt, index) {
        Ok(slot) => fill_binding_slot(stmt, slot, value()),
        Err(code) => code,
    }
}

/// Put `value` into a slot that [`binding_slot_index`] accepted. A value over
/// the connection's length limit leaves NULL there.
unsafe fn fill_binding_slot(stmt: *mut Sqlite3Stmt, slot: usize, value: SqliteValue) -> c_int {
    let s = &mut *stmt;
    let handle = &*s.db;
    s.zeroblobs.retain(|&zeroblob| zeroblob != slot);
    if handle.is_too_long(&value) {
        s.bindings[slot] = SqliteValue::Null;
        return handle.set_error(&FrankenError::TooBig);
    }
    s.bindings[slot] = value;
    SQLITE_OK
}

/// Bind a 64-bit integer to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_int64(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    value: i64,
) -> c_int {
    store_binding(stmt, index, || SqliteValue::Integer(value))
}

/// Bind a 32-bit integer to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_int(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    value: c_int,
) -> c_int {
    sqlite3_bind_int64(stmt, index, i64::from(value))
}

/// Bind a floating-point value to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_double(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    value: c_double,
) -> c_int {
    store_binding(stmt, index, || {
        if value.is_nan() {
            SqliteValue::Null
        } else {
            SqliteValue::Float(value)
        }
    })
}

/// Bind SQL NULL to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_null(stmt: *mut Sqlite3Stmt, index: c_int) -> c_int {
    store_binding(stmt, index, || SqliteValue::Null)
}

/// Bind UTF-8 text to parameter `index` (1-based).
///
/// `n < 0` treats `text` as NUL-terminated; otherwise exactly `n` bytes are
/// copied (embedded NULs preserved). A NULL `text` pointer binds SQL NULL. The
/// bytes are always copied, so `SQLITE_STATIC` and `SQLITE_TRANSIENT` behave
/// identically; a real destructor is invoked once the copy completes.
///
/// # Safety
/// `stmt` must be a valid handle; when non-null, `text` must point to at least
/// `n` readable bytes (or be NUL-terminated when `n < 0`).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_text(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    text: *const c_char,
    n: c_int,
    xdel: SqliteDestructor,
) -> c_int {
    bind_text(stmt, index, text.cast(), n, TextEncoding::Utf8, xdel)
}

/// `sqlite3_bind_text` for text in `encoding`.
unsafe fn bind_text(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    text: *const c_void,
    length: c_int,
    encoding: TextEncoding,
    xdel: SqliteDestructor,
) -> c_int {
    let code = store_binding(stmt, index, || {
        if text.is_null() {
            SqliteValue::Null
        } else {
            SqliteValue::Text(encoding.decode(text, length))
        }
    });
    // SQLite also disposes of the caller's buffer when binding fails.
    if code != SQLITE_OK || !text.is_null() {
        run_bind_destructor(xdel, text);
    }
    code
}

/// `sqlite3_bind_text` with a 64-bit length in bytes and an encoding: one of
/// the `SQLITE_UTF…` constants.
///
/// # Safety
/// As for `sqlite3_bind_text`; no `text` is longer than a C `int` can say.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_text64(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    text: *const c_char,
    n: u64,
    xdel: SqliteDestructor,
    encoding: c_uchar,
) -> c_int {
    match c_int::try_from(n) {
        Ok(n) => {
            let encoding = TextEncoding::of_text64(encoding);
            bind_text(stmt, index, text.cast(), n, encoding, xdel)
        }
        Err(_) => refuse_to_bind(stmt, index, text.cast(), xdel),
    }
}

/// Bind something longer than any value may be: NULL takes its place.
unsafe fn refuse_to_bind(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    data: *const c_void,
    xdel: SqliteDestructor,
) -> c_int {
    let mut code = store_binding(stmt, index, || SqliteValue::Null);
    if code == SQLITE_OK {
        if data.is_null() {
            return SQLITE_OK;
        }
        code = (*(*stmt).db).set_error(&FrankenError::TooBig);
    }
    run_bind_destructor(xdel, data);
    code
}

/// Bind a BLOB to parameter `index` (1-based).
///
/// `n` must be non-negative; a NULL `data` pointer binds SQL NULL. The bytes are
/// always copied, so `SQLITE_STATIC` and `SQLITE_TRANSIENT` behave identically;
/// a real destructor is invoked once the copy completes.
///
/// # Safety
/// `stmt` must be a valid handle; when non-null, `data` must point to at least
/// `n` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_blob(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    data: *const c_void,
    n: c_int,
    xdel: SqliteDestructor,
) -> c_int {
    let slot = match binding_slot_index(stmt, index) {
        Ok(slot) => slot,
        Err(code) => {
            run_bind_destructor(xdel, data);
            return code;
        }
    };
    if data.is_null() {
        return fill_binding_slot(stmt, slot, SqliteValue::Null);
    }
    if n < 0 {
        return SQLITE_MISUSE;
    }
    let bytes = std::slice::from_raw_parts(data.cast::<u8>(), n as usize);
    let code = fill_binding_slot(stmt, slot, SqliteValue::Blob(bytes.into()));
    run_bind_destructor(xdel, data);
    code
}

/// `sqlite3_bind_blob` with a 64-bit length.
///
/// # Safety
/// As for `sqlite3_bind_blob`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_blob64(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    data: *const c_void,
    n: u64,
    xdel: SqliteDestructor,
) -> c_int {
    match c_int::try_from(n) {
        Ok(n) => sqlite3_bind_blob(stmt, index, data, n, xdel),
        Err(_) => refuse_to_bind(stmt, index, data, xdel),
    }
}

/// Bind a BLOB of `n` zero bytes to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_zeroblob(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    n: c_int,
) -> c_int {
    let slot = match binding_slot_index(stmt, index) {
        Ok(slot) => slot,
        Err(code) => return code,
    };
    let length = n.max(0) as usize;
    let s = &mut *stmt;
    if length > (*s.db).limit(SQLITE_LIMIT_LENGTH) {
        return (*s.db).set_error(&FrankenError::TooBig);
    }
    let code = fill_binding_slot(stmt, slot, SqliteValue::Blob(vec![0_u8; length].into()));
    s.zeroblobs.push(slot);
    code
}

/// `sqlite3_bind_zeroblob` with a 64-bit length. One that no value may have
/// changes nothing.
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_zeroblob64(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    n: u64,
) -> c_int {
    let Some(s) = stmt.as_ref() else {
        return SQLITE_MISUSE;
    };
    match c_int::try_from(n) {
        Ok(n) if n as usize <= (*s.db).limit(SQLITE_LIMIT_LENGTH) => {
            sqlite3_bind_zeroblob(stmt, index, n)
        }
        _ => SQLITE_TOOBIG,
    }
}

/// Bind a copy of `value` to parameter `index` (1-based).
///
/// # Safety
/// `stmt` must be a valid handle, `value` null, which is NULL, or valid.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_value(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    value: *const Sqlite3Value,
) -> c_int {
    store_binding(stmt, index, || engine_value(value).clone())
}

/// Move the bound values of `from` to `to`, which has as many parameters.
/// Those of `from` are NULL afterwards.
///
/// # Safety
/// Both must be valid handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_transfer_bindings(
    from: *mut Sqlite3Stmt,
    to: *mut Sqlite3Stmt,
) -> c_int {
    if from.is_null() || to.is_null() || (*from).running.get() || (*to).running.get() {
        return SQLITE_MISUSE;
    }
    if (*from).bindings.len() != (*to).bindings.len() {
        return SQLITE_ERROR;
    }
    if from != to {
        let (from, to) = (&mut *from, &mut *to);
        std::mem::swap(&mut from.bindings, &mut to.bindings);
        to.zeroblobs = std::mem::take(&mut from.zeroblobs);
        from.bindings.fill(SqliteValue::Null);
    }
    SQLITE_OK
}

/// Number of bindable parameters in the prepared statement (the largest index).
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_parameter_count(stmt: *mut Sqlite3Stmt) -> c_int {
    if stmt.is_null() {
        return 0;
    }
    let s = &*stmt;
    c_int::try_from(s.bindings.len()).unwrap_or(c_int::MAX)
}

/// 1-based index of the parameter named `name` (with its sigil, e.g. `":id"`),
/// or 0 if no such parameter exists.
///
/// # Safety
/// `stmt` must be a valid handle; `name`, when non-null, must be NUL-terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_parameter_index(
    stmt: *mut Sqlite3Stmt,
    name: *const c_char,
) -> c_int {
    if stmt.is_null() || name.is_null() {
        return 0;
    }
    let needle = CStr::from_ptr(name).to_bytes();
    let s = &*stmt;
    for (offset, entry) in s.param_names.iter().enumerate() {
        if let Some(candidate) = entry
            && candidate.as_bytes() == needle
        {
            return (offset + 1) as c_int;
        }
    }
    0
}

/// Name (with sigil) of the parameter at 1-based `index`.
///
/// NULL for anonymous or unused slots or an out-of-range index. The returned
/// pointer is owned by the statement and valid until it is finalized.
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_parameter_name(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
) -> *const c_char {
    if stmt.is_null() || index < 1 {
        return std::ptr::null();
    }
    let s = &*stmt;
    match s.param_names.get((index - 1) as usize) {
        Some(Some(name)) => name.as_ptr(),
        _ => std::ptr::null(),
    }
}

/// Reset every bound parameter back to NULL. bd-w2i2w.
///
/// # Safety
/// `stmt` must be a valid handle from `sqlite3_prepare_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_clear_bindings(stmt: *mut Sqlite3Stmt) -> c_int {
    if stmt.is_null() {
        return SQLITE_MISUSE;
    }
    if (*stmt).running.get() {
        return (*(*stmt).db).set_error_code(SQLITE_MISUSE);
    }
    let s = &mut *stmt;
    s.bindings.fill(SqliteValue::Null);
    s.zeroblobs.clear();
    SQLITE_OK
}

// ── Column accessors ────────────────────────────────────────────────

/// The values of the row that the last step returned, or None if it returned
/// none.
unsafe fn current_row<'a>(stmt: *const Sqlite3Stmt) -> Option<&'a [SqliteValue]> {
    let s = stmt.as_ref()?;
    if !s.active_row {
        return None;
    }
    let row = s.rows.as_ref()?.get(s.cursor.checked_sub(1)?)?;
    Some(row.values())
}

/// Return a reference to the current row's value at column `i_col`, or None if out of bounds.
unsafe fn current_value_ref<'a>(stmt: *const Sqlite3Stmt, i_col: c_int) -> Option<&'a SqliteValue> {
    current_row(stmt)?.get(usize::try_from(i_col).ok()?)
}

/// Number of columns in the result set.
///
/// # Safety
/// `stmt` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_count(stmt: *mut Sqlite3Stmt) -> c_int {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    if stmt.is_null() {
        return 0;
    }

    (*stmt).column_count
}

/// UTF-8 name of result column `i_col`, available before the first step.
///
/// The returned string is owned by the statement. Ordinary steps, column
/// value conversions, and resets preserve it. Automatic reprepare may replace
/// the labels, including when a schema change alters a SELECT * result.
///
/// # Safety
/// `stmt` must be a live handle from `sqlite3_prepare_v2`, or null. The
/// returned pointer is read-only and must not be used after the statement is
/// finalized or automatically reprepared.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_name(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    if stmt.is_null() || i_col < 0 {
        return std::ptr::null();
    }
    let s = &*stmt;
    if i_col >= s.column_count {
        return std::ptr::null();
    }
    s.column_names
        .get(i_col as usize)
        .map_or(std::ptr::null(), |name| name.as_ptr())
}

/// Type of value in column `i_col` of the current row.
///
/// # Safety
/// `stmt` must be a valid handle, and a row must be available via `sqlite3_step`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_type(stmt: *mut Sqlite3Stmt, i_col: c_int) -> c_int {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    match current_value_ref(stmt, i_col) {
        Some(SqliteValue::Integer(_)) => SQLITE_INTEGER,
        Some(SqliteValue::Float(_)) => SQLITE_FLOAT,
        Some(SqliteValue::Text(_)) => SQLITE_TEXT,
        Some(SqliteValue::Blob(_)) => SQLITE_BLOB,
        Some(SqliteValue::Null) | None => SQLITE_NULL,
    }
}

/// Get an integer value from column `i_col`.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_int64(stmt: *mut Sqlite3Stmt, i_col: c_int) -> i64 {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    match current_value_ref(stmt, i_col) {
        Some(v) => v.to_integer(),
        None => 0,
    }
}

/// Get a 32-bit integer value from column `i_col`.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_int(stmt: *mut Sqlite3Stmt, i_col: c_int) -> c_int {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    sqlite3_column_int64(stmt, i_col) as c_int
}

/// Get a double value from column `i_col`.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_double(stmt: *mut Sqlite3Stmt, i_col: c_int) -> c_double {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    match current_value_ref(stmt, i_col) {
        Some(v) => v.to_float(),
        None => 0.0,
    }
}

/// Get a text pointer from column `i_col`.
///
/// The returned pointer is valid until the next `sqlite3_step`,
/// `sqlite3_reset`, or `sqlite3_finalize` on this statement.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_text(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    if stmt.is_null() {
        return std::ptr::null();
    }

    let value = match current_value_ref(stmt, i_col) {
        Some(SqliteValue::Null) | None => return std::ptr::null(),
        Some(value) => value,
    };

    cache_stmt_text_bytes(stmt, i_col, value).cast()
}

/// Get a blob pointer from column `i_col`.
///
/// The returned pointer is valid until the next `sqlite3_step`,
/// `sqlite3_reset`, or `sqlite3_finalize` on this statement.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_blob(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    if stmt.is_null() {
        return std::ptr::null();
    }

    match current_value_ref(stmt, i_col) {
        Some(SqliteValue::Blob(b)) => {
            if b.is_empty() {
                std::ptr::null()
            } else {
                b.as_ptr().cast()
            }
        }
        Some(SqliteValue::Text(s)) => {
            if s.is_empty() {
                std::ptr::null()
            } else {
                s.as_ptr().cast()
            }
        }
        Some(value @ (SqliteValue::Integer(_) | SqliteValue::Float(_))) => {
            cache_stmt_text_bytes(stmt, i_col, value).cast()
        }
        _ => std::ptr::null(),
    }
}

/// Get the byte size of a blob or text value in column `i_col`.
///
/// # Safety
/// `stmt` must be a valid handle with an active row.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_bytes(stmt: *mut Sqlite3Stmt, i_col: c_int) -> c_int {
    COMPAT_COLUMN.fetch_add(1, Ordering::Relaxed);

    if stmt.is_null() || i_col < 0 {
        return 0;
    }

    let s = &*stmt;
    if !s.active_row {
        return 0;
    }
    if let Some(Some(text)) = s.text_cache.get(i_col as usize) {
        return c_int::try_from(text.len().saturating_sub(1)).unwrap_or(c_int::MAX);
    }

    match current_value_ref(stmt, i_col) {
        Some(SqliteValue::Blob(b)) => b.len() as c_int,
        Some(SqliteValue::Text(s)) => s.len() as c_int,
        // C SQLite coerces to text and returns the byte length.
        Some(v @ (SqliteValue::Integer(_) | SqliteValue::Float(_))) => v.to_text().len() as c_int,
        _ => 0,
    }
}

/// Column `i_col` of the current row as a value of the C API, which is NULL if
/// there is no such column or row. It lasts until the next step, reset or
/// finalize.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_value(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *mut Sqlite3Value {
    if stmt.is_null() {
        return std::ptr::null_mut();
    }
    let (key, content) = match current_value_ref(stmt, i_col) {
        Some(value) => (i_col, ValueContent::Borrowed(value)),
        None => (-1, ValueContent::Owned(SqliteValue::Null)),
    };
    let blob_encoding = (*(*stmt).db).text_encoding();
    let values = &mut (*stmt).column_values;
    let value = values
        .entry(key)
        .or_insert_with(|| Rc::new(Sqlite3Value::new(content, blob_encoding)));
    Rc::as_ptr(value).cast_mut()
}

// ── sqlite3_errmsg / sqlite3_errcode ────────────────────────────────

/// Get the most recent error message.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_errmsg(db: *mut Sqlite3) -> *const c_char {
    COMPAT_ERRMSG.fetch_add(1, Ordering::Relaxed);

    // A null handle is what an open that ran out of memory leaves behind.
    db.as_ref()
        .and_then(|handle| {
            handle
                .last_error
                .lock()
                .ok()
                .map(|message| message.as_ptr())
        })
        .unwrap_or_else(|| sqlite3_errstr(SQLITE_NOMEM))
}

/// Get the most recent error code: the extended one, if
/// `sqlite3_extended_result_codes` asked for those.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_errcode(db: *mut Sqlite3) -> c_int {
    db.as_ref().map_or(SQLITE_NOMEM, |handle| {
        handle.visible_code(handle.last_error_code.load(Ordering::Relaxed))
    })
}

/// Get the most recent extended error code.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_extended_errcode(db: *mut Sqlite3) -> c_int {
    db.as_ref().map_or(SQLITE_NOMEM, |handle| {
        handle.last_error_code.load(Ordering::Relaxed)
    })
}

/// Where in the text of a statement its most recent error is, in bytes, or -1
/// if that is not known.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_error_offset(db: *mut Sqlite3) -> c_int {
    db.as_ref()
        .filter(|handle| handle.last_error_code.load(Ordering::Relaxed) != SQLITE_OK)
        .and_then(|handle| handle.error_offset.get())
        .map_or(-1, usize_to_c_int_saturating)
}

/// Make `code` the most recent error of `db`, with `message` or, where that is
/// null, the text of the code.
///
/// # Safety
/// `db` must be null or a valid handle, `message` null or terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_set_errmsg(
    db: *mut Sqlite3,
    code: c_int,
    message: *const c_char,
) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    if code == SQLITE_OK {
        handle.clear_error();
    } else if message.is_null() {
        handle.set_error_code(code);
    } else {
        let message = CStr::from_ptr(message).to_string_lossy();
        handle.set_error_message_and_code(&message, code);
    }
    SQLITE_OK
}

/// Choose whether calls on `db` return extended result codes.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_extended_result_codes(db: *mut Sqlite3, onoff: c_int) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    handle.extended_result_codes.set(onoff != 0);
    SQLITE_OK
}

/// The English text of result code `code`.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_errstr(code: c_int) -> *const c_char {
    // There are only a few dozen texts. Each stays allocated once asked for.
    static TEXTS: LazyLock<Mutex<BTreeMap<&'static str, CString>>> = LazyLock::new(Mutex::default);

    let text = ErrorCode::message(code);
    TEXTS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(text)
        .or_insert_with(|| c_string_truncate_on_nul(text))
        .as_ptr()
}

// ── sqlite3_changes ─────────────────────────────────────────────────

/// Return the number of rows modified by the most recent completed
/// INSERT/UPDATE/DELETE.
///
/// This is the connection's own counter, read without running a statement
/// (bd-zqr9h). As in stock, a statement that fails to prepare leaves it
/// unchanged and one that fails while running leaves 0.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_changes(db: *mut Sqlite3) -> c_int {
    sqlite3_changes64(db) as c_int
}

/// `sqlite3_changes` as a 64-bit number.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_changes64(db: *mut Sqlite3) -> i64 {
    connection_of(db).map_or(0, |conn| conn.last_change_count() as i64)
}

/// Return the number of rows modified by INSERT/UPDATE/DELETE since the
/// connection was opened.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_total_changes(db: *mut Sqlite3) -> c_int {
    sqlite3_total_changes64(db) as c_int
}

/// `sqlite3_total_changes` as a 64-bit number.
///
/// # Safety
/// `db` must be a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_total_changes64(db: *mut Sqlite3) -> i64 {
    connection_of(db).map_or(0, |conn| conn.total_change_count() as i64)
}

/// Return the rowid of the most recent successful INSERT on this connection.
///
/// A rolled-back INSERT still sets this value, as in SQLite. Reading it does
/// not execute SQL or change the connection's error state.
///
/// # Safety
/// `db` must be a live handle from `sqlite3_open`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_last_insert_rowid(db: *mut Sqlite3) -> i64 {
    connection_of(db).map_or(0, Connection::last_insert_rowid)
}

/// Return nonzero when the connection is in autocommit mode.
///
/// Explicit transactions and outermost SAVEPOINTs disable autocommit until
/// they end. Reading this flag does not execute SQL or change error state.
///
/// # Safety
/// `db` must be a live handle from `sqlite3_open`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_get_autocommit(db: *mut Sqlite3) -> c_int {
    if db.is_null() {
        return 0;
    }
    c_int::from(connection_of(db).is_none_or(|conn| !conn.in_transaction()))
}

/// Set the connection's busy timeout in milliseconds, in place of a handler of
/// `sqlite3_busy_handler`.
///
/// A nonpositive timeout disables waiting. Successful configuration preserves
/// the most recent C API error, matching SQLite's configuration API.
///
/// # Safety
/// `db` must be a live handle from `sqlite3_open`, or null.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_busy_timeout(db: *mut Sqlite3, ms: c_int) -> c_int {
    set_waiting(db, ms.max(0), None)
}

/// Let `callback` decide about waiting for a lock of another connection.
///
/// It gets `context` and the number of earlier calls for the same lock. After
/// an answer other than zero the statement starts again; zero makes it fail
/// with `SQLITE_BUSY`. The callback replaces the busy timeout. A null one
/// disables waiting.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed. It must not use
/// the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_busy_handler(
    db: *mut Sqlite3,
    callback: Option<BusyCallback>,
    context: *mut c_void,
) -> c_int {
    let handler = callback.map(|callback| BusyHandler { callback, context });
    set_waiting(db, 0, handler)
}

unsafe fn set_waiting(db: *mut Sqlite3, ms: c_int, handler: Option<BusyHandler>) -> c_int {
    let Some(conn) = connection_of(db) else {
        return SQLITE_MISUSE;
    };
    let sql = format!("PRAGMA busy_timeout = {ms}");
    match contained("sqlite3_busy_timeout", || block_on(conn.execute(&sql))) {
        Ok(_) => {
            (*db).busy_handler.set(handler);
            SQLITE_OK
        }
        Err(error) => (*db).set_error(&error),
    }
}

// ── Statement information ───────────────────────────────────────────

/// The text `stmt` was compiled from.
///
/// # Safety
/// `stmt` must be null or a valid handle, which owns the returned string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_sql(stmt: *mut Sqlite3Stmt) -> *const c_char {
    stmt.as_ref()
        .map_or(std::ptr::null(), |stmt| stmt.sql.as_ptr())
}

/// The text of `stmt` with its bound values in place of the parameters, for
/// the caller to free with `sqlite3_free`. Null when it would be over the
/// length limit.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_expanded_sql(stmt: *mut Sqlite3Stmt) -> *mut c_char {
    let Some(s) = stmt.as_ref() else {
        return std::ptr::null_mut();
    };
    let handle = &*s.db;
    let text = if handle.executing.get() > 1 {
        // A statement that another one runs is shown as a comment.
        s.sql()
            .split_inclusive('\n')
            .flat_map(|line| [b"-- ".as_slice(), line.as_bytes()])
            .flatten()
            .copied()
            .collect()
    } else {
        s.expanded_text()
    };
    if text.len() > handle.limit(SQLITE_LIMIT_LENGTH) {
        return std::ptr::null_mut();
    }
    allocate_c_string(&text)
}

/// The connection that `stmt` belongs to.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_handle(stmt: *mut Sqlite3Stmt) -> *mut Sqlite3 {
    stmt.as_ref().map_or(std::ptr::null_mut(), |stmt| stmt.db)
}

/// The number of columns in the row that the last step returned, or 0.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_data_count(stmt: *mut Sqlite3Stmt) -> c_int {
    current_row(stmt).map_or(0, |row| usize_to_c_int_saturating(row.len()))
}

/// Whether `stmt` was stepped and is neither finished nor reset.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stmt_busy(stmt: *mut Sqlite3Stmt) -> c_int {
    c_int::from(stmt.as_ref().is_some_and(Sqlite3Stmt::is_busy))
}

/// The statement of `db` prepared before `stmt`, or the newest one if `stmt`
/// is null. Null after the oldest.
///
/// # Safety
/// `db` must be null or a valid handle, and `stmt` null or a statement of it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_next_stmt(
    db: *mut Sqlite3,
    stmt: *mut Sqlite3Stmt,
) -> *mut Sqlite3Stmt {
    match (stmt.as_ref(), db.as_ref()) {
        (Some(stmt), _) => stmt.older_statement.get(),
        (None, Some(handle)) => handle.newest_statement.get(),
        (None, None) => std::ptr::null_mut(),
    }
}

/// Whether `stmt` makes no direct changes to a database file.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stmt_readonly(stmt: *mut Sqlite3Stmt) -> c_int {
    c_int::from(stmt.as_ref().is_none_or(|stmt| stmt.read_only))
}

/// 1 if `stmt` is an EXPLAIN, 2 if it is an EXPLAIN QUERY PLAN, else 0.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stmt_isexplain(stmt: *mut Sqlite3Stmt) -> c_int {
    stmt.as_ref().map_or(0, |stmt| stmt.explain)
}

/// Make `stmt` an EXPLAIN (`mode` 1), an EXPLAIN QUERY PLAN (2) or a statement
/// that runs (0), whatever its text begins with. It keeps its text and the
/// values of its parameters.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stmt_explain(stmt: *mut Sqlite3Stmt, mode: c_int) -> c_int {
    let Some(s) = stmt.as_ref() else {
        return SQLITE_MISUSE;
    };
    let explain = match mode {
        _ if mode == s.explain => return SQLITE_OK,
        0 => "",
        1 => "EXPLAIN ",
        2 => "EXPLAIN QUERY PLAN ",
        _ => return SQLITE_ERROR,
    };
    // Also after the last row, until `sqlite3_reset`.
    if s.last_step_code != SQLITE_OK || s.running.get() {
        return SQLITE_BUSY;
    }
    let prefix = [TokenKind::KwExplain, TokenKind::KwQuery, TokenKind::KwPlan];
    let start = Lexer::tokenize(s.sql())
        .iter()
        .find(|token| !prefix.contains(&token.kind))
        .map_or(0, |token| token.span.start as usize);
    let sql = format!("{explain}{}", &s.sql()[start..]);
    let compiled = contained("sqlite3_stmt_explain", || {
        compile_statement(s.db, &sql, &mut Parser::from_sql(&sql), 0)
    });
    let other = match compiled {
        Ok(Some((other, _))) => *other,
        Ok(None) => return SQLITE_ERROR,
        Err(error) => return (*s.db).set_compile_error(&error, &sql),
    };
    let s = &mut *stmt;
    s.prepared = other.prepared;
    s.step_mode = other.step_mode;
    s.transaction_use = other.transaction_use;
    s.explain = other.explain;
    s.column_count = other.column_count;
    s.column_names = other.column_names;
    s.column_names_generation = other.column_names_generation;
    s.column_sources = other.column_sources;
    s.forgotten_reprepares = other.forgotten_reprepares;
    SQLITE_OK
}

/// `sqlite3_stmt_status`: how often the statement was compiled again because
/// the schema or a setting had changed.
pub const SQLITE_STMTSTATUS_REPREPARE: c_int = 5;
/// `sqlite3_stmt_status`: how often the statement ran.
pub const SQLITE_STMTSTATUS_RUN: c_int = 6;

/// Counter `counter` of `stmt`, which starts again at 0 if `reset` is not 0.
/// The engine does not count what the other `SQLITE_STMTSTATUS_*` are about,
/// and they are always 0.
///
/// # Safety
/// `stmt` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stmt_status(
    stmt: *mut Sqlite3Stmt,
    counter: c_int,
    reset: c_int,
) -> c_int {
    let Some(stmt) = stmt.as_ref() else {
        return 0;
    };
    match counter {
        SQLITE_STMTSTATUS_REPREPARE => {
            let forgotten = stmt.forgotten_reprepares.get();
            let count = stmt
                .prepared
                .as_ref()
                .map_or(forgotten, fsqlite::PreparedStatement::reprepare_count);
            if reset != 0 {
                stmt.forgotten_reprepares.set(count);
            }
            c_int::try_from(count.saturating_sub(forgotten)).unwrap_or(c_int::MAX)
        }
        SQLITE_STMTSTATUS_RUN => {
            let count = stmt.runs.get();
            if reset != 0 {
                stmt.runs.set(0);
            }
            count
        }
        _ => 0,
    }
}

/// The declared type of the table column that result column `i_col` shows, or
/// null if it is an expression or the column has no type.
///
/// # Safety
/// `stmt` must be null or a valid handle, which owns the returned string until
/// it is finalized or automatically reprepared.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_decltype(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    column_source_text(stmt, i_col, |source| source.declared_type.as_ref())
}

/// The database of the table column that result column `i_col` shows, by the
/// name it is attached under, or null if the column is an expression.
///
/// # Safety
/// As for [`sqlite3_column_decltype`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_database_name(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    column_source_text(stmt, i_col, |source| source.database.as_ref())
}

/// The table, not its alias, whose column result column `i_col` shows, or null
/// if the column is an expression.
///
/// # Safety
/// As for [`sqlite3_column_decltype`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_table_name(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    column_source_text(stmt, i_col, |source| source.table.as_ref())
}

/// The table column that result column `i_col` shows, by the name it was
/// declared with, or null if the column is an expression.
///
/// # Safety
/// As for [`sqlite3_column_decltype`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_origin_name(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_char {
    column_source_text(stmt, i_col, |source| source.column.as_ref())
}

/// The `text` of what result column `i_col` shows, owned by the statement.
unsafe fn column_source_text(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
    text: fn(&ColumnSource) -> Option<&CString>,
) -> *const c_char {
    let (Some(s), Ok(index)) = (stmt.as_ref(), usize::try_from(i_col)) else {
        return std::ptr::null();
    };
    s.column_sources
        .get_or_init(|| {
            contained("sqlite3_column_origin_name", || {
                Ok(s.look_up_column_sources(&*s.db))
            })
            .unwrap_or_default()
        })
        .get(index)
        .and_then(text)
        .map_or(std::ptr::null(), |text| text.as_ptr())
}

/// Describe `column` of `table`: its declared type, its collation, and whether
/// it is `NOT NULL`, belongs to the primary key, and is `AUTOINCREMENT`.
///
/// Null outputs are left out. A null `column` only asks whether the table
/// exists. The table is looked for in `database`, or in all of them for null.
///
/// # Safety
/// `db` must be a live handle or null, the names null or NUL-terminated, and
/// the outputs null or valid. The two strings are valid until the next call of
/// this function on `db`, or until it is closed.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn sqlite3_table_column_metadata(
    db: *mut Sqlite3,
    database: *const c_char,
    table: *const c_char,
    column: *const c_char,
    data_type: *mut *const c_char,
    collation: *mut *const c_char,
    not_null: *mut c_int,
    primary_key: *mut c_int,
    autoincrement: *mut c_int,
) -> c_int {
    let name =
        |text: *const c_char| (!text.is_null()).then(|| CStr::from_ptr(text).to_string_lossy());
    let (Some(handle), Some(conn), Some(table)) = (db.as_ref(), connection_of(db), name(table))
    else {
        return SQLITE_MISUSE;
    };
    let (database, column) = (name(database), name(column));
    let found = contained("sqlite3_table_column_metadata", || {
        conn.table_column_metadata(database.as_deref(), &table, column.as_deref())
            .ok_or_else(|| {
                FrankenError::function_error(format!(
                    "no such table column: {table}.{}",
                    column.as_deref().unwrap_or_default()
                ))
            })
    });
    let code = match &found {
        Ok(_) => {
            handle.clear_error();
            SQLITE_OK
        }
        Err(error) => handle.set_error(error),
    };
    let found = found.ok();
    let flag = |of: fn(&TableColumnMetadata) -> bool| c_int::from(found.as_ref().is_some_and(of));
    for (output, value) in [
        (not_null, flag(|column| column.not_null)),
        (primary_key, flag(|column| column.primary_key)),
        (autoincrement, flag(|column| column.autoincrement)),
    ] {
        if let Some(output) = output.as_mut() {
            *output = value;
        }
    }
    let texts = found.map_or([None, None], |column| {
        [column.declared_type, Some(column.collation)]
            .map(|text| text.map(|text| c_string_truncate_on_nul(&text)))
    });
    for (output, text) in [data_type, collation].into_iter().zip(&texts) {
        if let Some(output) = output.as_mut() {
            *output = text.as_ref().map_or(std::ptr::null(), |text| text.as_ptr());
        }
    }
    // Moving the strings does not move what the caller's pointers point to.
    handle.column_metadata.replace(texts);
    code
}

impl Sqlite3Stmt {
    fn look_up_column_sources(&self, handle: &Sqlite3) -> Vec<ColumnSource> {
        let (Some(conn), Ok(Some((statement, _)))) = (
            handle.conn.as_ref(),
            Parser::from_sql(self.sql()).parse_next_statement_with_tail(),
        ) else {
            return Vec::new();
        };
        let sources = conn.result_column_sources(&statement);
        // A list of another length belongs to a schema that has changed.
        if usize_to_c_int_saturating(sources.len()) != self.column_count {
            return Vec::new();
        }
        sources
            .iter()
            .map(|source| {
                let origin = source.origin.as_ref();
                ColumnSource {
                    declared_type: source
                        .declared_type
                        .as_deref()
                        .map(c_string_truncate_on_nul),
                    database: origin
                        .and_then(|origin| origin.database.as_deref())
                        .map(c_string_truncate_on_nul),
                    table: origin.map(|origin| c_string_truncate_on_nul(&origin.table)),
                    column: origin.map(|origin| c_string_truncate_on_nul(&origin.column)),
                }
            })
            .collect()
    }

    /// The statement's text with literals in place of its parameters.
    fn expanded_text(&self) -> Vec<u8> {
        let slot_named = |name: &str| {
            self.param_names.iter().position(|entry| {
                entry
                    .as_ref()
                    .is_some_and(|entry| entry.as_bytes() == name.as_bytes())
            })
        };
        shared::expanded_sql(self.sql(), slot_named, |slot, text| {
            match &self.bindings[slot] {
                SqliteValue::Blob(bytes) if self.zeroblobs.contains(&slot) => {
                    text.extend_from_slice(format!("zeroblob({})", bytes.len()).as_bytes());
                }
                value => shared::push_literal(value, text),
            }
        })
    }
}

// ── Interrupts, progress and tracing ────────────────────────────────

/// Stop the statement that `db` is running, which then fails with
/// `SQLITE_INTERRUPT`. The only function that another thread may call while
/// the connection is in use.
///
/// # Safety
/// `db` must be null or a live handle that is not being closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_interrupt(db: *mut Sqlite3) {
    if db.is_null() {
        return;
    }
    // SAFETY: this reads the one field that never changes while the handle is
    // open, without a reference to the others, which its own thread may write.
    if let Some(interrupt) = &*std::ptr::addr_of!((*db).interrupt) {
        interrupt.interrupt();
    }
}

/// Whether an interrupt was asked for since the last statement began.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_is_interrupted(db: *mut Sqlite3) -> c_int {
    c_int::from(connection_of(db).is_some_and(Connection::is_interrupted))
}

/// Call `callback` about every `steps` steps of a running statement and stop
/// the statement with `SQLITE_INTERRUPT` when it returns non-zero. A null
/// callback, or `steps` below one, removes the handler.
///
/// The engine reports its steps a few thousand at a time, so a small `steps`
/// gives fewer calls than in SQLite.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed, also from the
/// worker thread of a parallel query. It must not use the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_progress_handler(
    db: *mut Sqlite3,
    steps: c_int,
    callback: Option<unsafe extern "C" fn(*mut c_void) -> c_int>,
    context: *mut c_void,
) {
    let Some(conn) = connection_of(db) else {
        return;
    };
    let context = AppPointer(context);
    conn.set_progress_handler(
        steps,
        callback.map(|callback| {
            // SAFETY: the caller vouches for the callback and its context.
            Box::new(move || unsafe { callback(context.get()) != 0 })
                as Box<dyn FnMut() -> bool + Send>
        }),
    );
}

pub const SQLITE_DELETE: c_int = 9;
pub const SQLITE_INSERT: c_int = 18;
pub const SQLITE_UPDATE: c_int = 23;

type UpdateHook = unsafe extern "C" fn(
    context: *mut c_void,
    action: c_int,
    database: *const c_char,
    table: *const c_char,
    rowid: i64,
);

/// Call `callback` for each row that a statement inserts, updates or deletes.
/// A null callback removes the hook. Returns the context of the previous hook.
///
/// [`Connection::set_update_hook`] says which rows the hook is told of.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed. It must not use
/// the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_update_hook(
    db: *mut Sqlite3,
    callback: Option<UpdateHook>,
    context: *mut c_void,
) -> *mut c_void {
    let (Some(handle), Some(conn)) = (db.as_ref(), connection_of(db)) else {
        return std::ptr::null_mut();
    };
    let app_context = AppPointer(context);
    conn.set_update_hook(callback.map(|callback| {
        // The names of the last row, which are mostly those of the next one.
        let mut names = [CString::default(), CString::default()];
        Box::new(
            move |action: RowAction, database: &str, table: &str, rowid: i64| {
                for (kept, name) in names.iter_mut().zip([database, table]) {
                    if kept.as_bytes() != name.as_bytes() {
                        *kept = c_string_truncate_on_nul(name);
                    }
                }
                let action = match action {
                    RowAction::Insert => SQLITE_INSERT,
                    RowAction::Update => SQLITE_UPDATE,
                    RowAction::Delete => SQLITE_DELETE,
                };
                let [database, table] = [names[0].as_ptr(), names[1].as_ptr()];
                // SAFETY: the caller vouches for the callback and its context.
                unsafe { callback(app_context.get(), action, database, table, rowid) };
            },
        ) as Box<dyn FnMut(RowAction, &str, &str, i64) + Send>
    }));
    handle.update_hook_context.replace(context)
}

/// Call `callback` each time a transaction that writes is about to commit.
///
/// If it returns a value other than zero, the transaction is rolled back
/// instead (`SQLITE_CONSTRAINT_COMMITHOOK`). A null callback removes the hook.
/// Returns the context of the previous hook.
///
/// [`Connection::set_commit_hook`] says which transactions those are.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed. It must not use
/// the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_commit_hook(
    db: *mut Sqlite3,
    callback: Option<unsafe extern "C" fn(*mut c_void) -> c_int>,
    context: *mut c_void,
) -> *mut c_void {
    let (Some(handle), Some(conn)) = (db.as_ref(), connection_of(db)) else {
        return std::ptr::null_mut();
    };
    let app_context = AppPointer(context);
    conn.set_commit_hook(callback.map(|callback| {
        // SAFETY: the caller vouches for the callback and its context.
        Box::new(move || unsafe { callback(app_context.get()) != 0 })
            as Box<dyn FnMut() -> bool + Send>
    }));
    handle.commit_hook_context.replace(context)
}

/// Call `callback` each time a transaction has been rolled back, but not for
/// `ROLLBACK TO`. A null callback removes the hook. Returns the context of the
/// previous hook.
///
/// [`Connection::set_rollback_hook`] says more about it.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed. It must not use
/// the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_rollback_hook(
    db: *mut Sqlite3,
    callback: Option<unsafe extern "C" fn(*mut c_void)>,
    context: *mut c_void,
) -> *mut c_void {
    let (Some(handle), Some(conn)) = (db.as_ref(), connection_of(db)) else {
        return std::ptr::null_mut();
    };
    let app_context = AppPointer(context);
    conn.set_rollback_hook(callback.map(|callback| {
        // SAFETY: the caller vouches for the callback and its context.
        Box::new(move || unsafe { callback(app_context.get()) }) as Box<dyn FnMut() + Send>
    }));
    handle.rollback_hook_context.replace(context)
}

/// Call `callback` for the events of `mask`, a set of `SQLITE_TRACE_*` bits.
/// A null callback or an empty mask turns tracing off.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_trace_v2(
    db: *mut Sqlite3,
    mask: c_uint,
    callback: Option<TraceCallback>,
    context: *mut c_void,
) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    let callback = callback.filter(|_| mask != 0);
    handle.trace.set(Trace {
        mask: if callback.is_none() { 0 } else { mask },
        callback,
        statements: None,
        context,
        timed: false,
        ..handle.trace.get()
    });
    SQLITE_OK
}

/// Call `callback` with the text of each statement that begins, its bound
/// values in place of the parameters, and return the context of the callback
/// before.
///
/// This is the older form of `sqlite3_trace_v2` and takes its place.
///
/// # Safety
/// As for `sqlite3_trace_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_trace(
    db: *mut Sqlite3,
    callback: Option<StatementCallback>,
    context: *mut c_void,
) -> *mut c_void {
    let Some(handle) = db.as_ref() else {
        return std::ptr::null_mut();
    };
    let earlier = handle.trace.get();
    handle.trace.set(Trace {
        mask: 0,
        callback: None,
        statements: callback,
        context,
        timed: false,
        ..earlier
    });
    earlier.context
}

/// Call `callback` with the text of each statement that ends and the time it
/// took, and return the context of the callback before.
///
/// This is the older form of `SQLITE_TRACE_PROFILE`; as in SQLite it ends a
/// `sqlite3_trace`.
///
/// # Safety
/// As for `sqlite3_trace_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_profile(
    db: *mut Sqlite3,
    callback: Option<TimeCallback>,
    context: *mut c_void,
) -> *mut c_void {
    let Some(handle) = db.as_ref() else {
        return std::ptr::null_mut();
    };
    let earlier = handle.trace.get();
    handle.trace.set(Trace {
        statements: None,
        times: callback,
        times_context: context,
        timed: callback.is_some(),
        ..earlier
    });
    earlier.times_context
}

// ── Connection settings ─────────────────────────────────────────────

/// Let `callback` register the collations that statements name and `db` does
/// not have. It gets `context`, `db`, `SQLITE_UTF8` and the name. A null one
/// ends that.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_collation_needed(
    db: *mut Sqlite3,
    context: *mut c_void,
    callback: Option<unsafe extern "C" fn(*mut c_void, *mut Sqlite3, c_int, *const c_char)>,
) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    let needed = callback.map(|callback| CollationNeeded {
        callback: CollationNeededCallback::Utf8(callback),
        context,
    });
    handle.collation_needed.set(needed);
    SQLITE_OK
}

/// The pointer that `sqlite3_set_clientdata` attached to `db` as `name`, or
/// null.
///
/// # Safety
/// `db` must be null or a valid handle, `name` null or terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_get_clientdata(
    db: *mut Sqlite3,
    name: *const c_char,
) -> *mut c_void {
    let (Some(handle), false) = (db.as_ref(), name.is_null()) else {
        return std::ptr::null_mut();
    };
    let name = CStr::from_ptr(name);
    handle
        .client_data
        .borrow()
        .iter()
        .find(|entry| entry.name.as_c_str() == name)
        .map_or(std::ptr::null_mut(), |entry| entry.data.pointer)
}

/// Attach the pointer `data` to `db` as `name`, in place of an earlier one of
/// that name, or for null take that away.
///
/// `destructor` gets the pointer when it is replaced or taken away and when
/// `db` is closed: after the hooks of `db` were called for the last time, where
/// SQLite calls it before.
///
/// # Safety
/// `db` must be null or a valid handle, `name` null or terminated, and
/// `destructor` null or safe to call with `data`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_set_clientdata(
    db: *mut Sqlite3,
    name: *const c_char,
    data: *mut c_void,
    destructor: SqliteDestructor,
) -> c_int {
    let (Some(handle), false) = (db.as_ref(), name.is_null()) else {
        return SQLITE_MISUSE;
    };
    let name = CStr::from_ptr(name);
    let earlier = {
        let mut entries = handle.client_data.borrow_mut();
        let position = entries
            .iter()
            .position(|entry| entry.name.as_c_str() == name);
        position.map(|position| entries.swap_remove(position))
    };
    // Its destructor may call this function.
    drop(earlier);
    if !data.is_null() {
        handle.client_data.borrow_mut().push(ClientData {
            name: name.to_owned(),
            data: OwnedPointer {
                pointer: data,
                destructor,
            },
        });
    }
    SQLITE_OK
}

/// Read limit `category` and, unless `value` is negative, change it. The
/// engine follows changes of the length, SQL-length and variable-number
/// limits; its other limits are fixed and ignore a new value.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_limit(db: *mut Sqlite3, category: c_int, value: c_int) -> c_int {
    let Some(handle) = db.as_ref() else {
        return -1;
    };
    let mut limits = handle.limits.get();
    let previous = shared::change_limit(&mut limits, category, value);
    handle.limits.set(limits);
    previous.unwrap_or(-1)
}

pub const SQLITE_DBCONFIG_MAINDBNAME: c_int = 1000;
pub const SQLITE_DBCONFIG_LOOKASIDE: c_int = 1001;
pub const SQLITE_DBCONFIG_ENABLE_FKEY: c_int = 1002;
pub const SQLITE_DBCONFIG_ENABLE_TRIGGER: c_int = 1003;
pub const SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE: c_int = 1006;
pub const SQLITE_DBCONFIG_WRITABLE_SCHEMA: c_int = 1011;
pub const SQLITE_DBCONFIG_LEGACY_ALTER_TABLE: c_int = 1012;
pub const SQLITE_DBCONFIG_DQS_DML: c_int = 1013;
pub const SQLITE_DBCONFIG_DQS_DDL: c_int = 1014;
pub const SQLITE_DBCONFIG_ENABLE_VIEW: c_int = 1015;
pub const SQLITE_DBCONFIG_TRUSTED_SCHEMA: c_int = 1017;
pub const SQLITE_DBCONFIG_REVERSE_SCANORDER: c_int = 1019;
pub const SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE: c_int = 1020;
pub const SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE: c_int = 1021;
pub const SQLITE_DBCONFIG_ENABLE_COMMENTS: c_int = 1022;
pub const SQLITE_DBCONFIG_FP_DIGITS: c_int = 1023;

/// Configure a connection. For the options that take an `int` and an `int*`
/// the first switches the option on or off, unless it is negative, and the
/// second receives the resulting state.
///
/// The options that no engine setting stands behind report their fixed state,
/// and asking for the other one fails with `SQLITE_ERROR`.
///
/// # Safety
/// `db` must be null or a valid handle, and the arguments those that SQLite
/// documents for `option`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_config(
    db: *mut Sqlite3,
    option: c_int,
    mut args: ...
) -> c_int {
    if !is_open(db) {
        return SQLITE_MISUSE;
    }
    let handle = &*db;
    match option {
        SQLITE_DBCONFIG_MAINDBNAME => return handle.refuse("renaming the main database"),
        // Sizes SQLite's allocation cache, which the engine does not have.
        SQLITE_DBCONFIG_LOOKASIDE => return SQLITE_OK,
        SQLITE_DBCONFIG_ENABLE_FKEY..=SQLITE_DBCONFIG_FP_DIGITS => {}
        _ => return SQLITE_ERROR,
    }
    let wanted: c_int = args.next_arg();
    let state: *mut c_int = args.next_arg();
    match contained("sqlite3_db_config", || handle.configure(option, wanted)) {
        Ok(Some(now)) => {
            if !state.is_null() {
                *state = now;
            }
            SQLITE_OK
        }
        Ok(None) => handle.refuse("this change of a connection option"),
        Err(error) => handle.set_error(&error),
    }
}

impl Sqlite3 {
    /// Apply a `sqlite3_db_config` switch and return its state, or `None` if
    /// the engine cannot be switched that way.
    fn configure(&self, option: c_int, wanted: c_int) -> Result<Option<c_int>, FrankenError> {
        if option == SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE {
            if wanted >= 0 {
                self.checkpoint_on_close.set(wanted == 0);
            }
            return Ok(Some(c_int::from(!self.checkpoint_on_close.get())));
        }
        let conn = self
            .open_connection()
            .ok_or_else(|| coded_error(SQLITE_MISUSE))?;
        shared::configure(conn, option, wanted)
    }

    /// Fail a call that asks for something the engine does not have.
    fn refuse(&self, what: &str) -> c_int {
        tracing::warn!(target: "fsqlite.compat", what, "unsupported C API request refused");
        self.set_error_message_and_code(&format!("{what} is not supported"), SQLITE_ERROR)
    }
}

/// Allow or forbid loading extensions. FrankenSQLite cannot load any, so only
/// forbidding it succeeds.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_enable_load_extension(db: *mut Sqlite3, onoff: c_int) -> c_int {
    match db.as_ref() {
        None => SQLITE_MISUSE,
        Some(_) if onoff == 0 => SQLITE_OK,
        Some(handle) => handle.refuse("loading extensions"),
    }
}

/// Always fails: FrankenSQLite cannot load SQLite extensions.
///
/// # Safety
/// `db` must be null or a valid handle, and `errmsg` null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_load_extension(
    db: *mut Sqlite3,
    _file: *const c_char,
    _entry_point: *const c_char,
    errmsg: *mut *mut c_char,
) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    let code = handle.refuse("loading extensions");
    write_error_message(errmsg, &handle.last_error_message());
    code
}

pub const SQLITE_DENY: c_int = 1;
pub const SQLITE_IGNORE: c_int = 2;

type AuthorizerCallback = unsafe extern "C" fn(
    context: *mut c_void,
    action: c_int,
    first: *const c_char,
    second: *const c_char,
    database: *const c_char,
    trigger_or_view: *const c_char,
) -> c_int;

struct CAuthorizer {
    callback: AuthorizerCallback,
    context: AppPointer,
}

impl Authorizer for CAuthorizer {
    fn authorize(
        &self,
        action: AuthAction,
        first: Option<&str>,
        second: Option<&str>,
        database: Option<&str>,
        trigger_or_view: Option<&str>,
    ) -> AuthResult {
        let texts = [first, second, database, trigger_or_view]
            .map(|text| text.map(c_string_truncate_on_nul));
        let [first, second, database, trigger_or_view] = texts
            .each_ref()
            .map(|text| text.as_deref().map_or(std::ptr::null(), CStr::as_ptr));
        // SAFETY: the caller of `sqlite3_set_authorizer` vouches for the
        // callback and its context. The texts live until it has returned.
        let answer = unsafe {
            (self.callback)(
                self.context.get(),
                action.code(),
                first,
                second,
                database,
                trigger_or_view,
            )
        };
        match answer {
            SQLITE_OK => AuthResult::Ok,
            SQLITE_DENY => AuthResult::Deny,
            SQLITE_IGNORE => AuthResult::Ignore,
            _ => AuthResult::Malfunction,
        }
    }
}

/// Ask `callback` about everything that a statement prepared from now on does:
/// the tables and columns it reads and changes, the functions it calls, and so
/// on. A null callback asks no one any more.
///
/// The callback answers `SQLITE_OK`, `SQLITE_DENY`, which fails the prepare, or
/// `SQLITE_IGNORE`, which leaves the thing out. [`Connection::set_authorizer`]
/// says where that differs from SQLite.
///
/// # Safety
/// `db` must be null or a valid handle. `callback` must be safe to call with
/// `context` until it is replaced or the connection is closed. It must not use
/// the connection.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_set_authorizer(
    db: *mut Sqlite3,
    callback: Option<AuthorizerCallback>,
    context: *mut c_void,
) -> c_int {
    let Some(conn) = connection_of(db) else {
        return SQLITE_MISUSE;
    };
    conn.set_authorizer(callback.map(|callback| {
        Arc::new(CAuthorizer {
            callback,
            context: AppPointer(context),
        }) as Arc<dyn Authorizer>
    }));
    SQLITE_OK
}

// ── Library functions ───────────────────────────────────────────────

/// Prepare the library for use, which needs no preparation.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_initialize() -> c_int {
    SQLITE_OK
}

/// Release what `sqlite3_initialize` set up, which is nothing.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_shutdown() -> c_int {
    SQLITE_OK
}

/// 2: threads may use the library at once, but not the same connection.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_threadsafe() -> c_int {
    2
}

/// The SQLite version whose behavior the library follows.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_libversion() -> *const c_char {
    static VERSION: LazyLock<CString> =
        LazyLock::new(|| c_string_truncate_on_nul(fsqlite_types::FRANKENSQLITE_SQLITE_VERSION));
    VERSION.as_ptr()
}

/// `sqlite3_libversion` as a number.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_libversion_number() -> c_int {
    fsqlite_types::FRANKENSQLITE_SQLITE_VERSION_NUMBER as c_int
}

/// Suspend the thread for `ms` milliseconds and return how many it was.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_sleep(ms: c_int) -> c_int {
    let ms = ms.max(0);
    std::thread::sleep(Duration::from_millis(ms as u64));
    ms
}

/// Whether `sql` ends with a complete statement: a semicolon outside strings,
/// comments and the body of a CREATE TRIGGER.
///
/// # Safety
/// `sql` must be null or a null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_complete(sql: *const c_char) -> c_int {
    if sql.is_null() {
        return 0;
    }
    c_int::from(is_complete(CStr::from_ptr(sql).to_bytes()))
}

/// How much of a statement `is_complete` has seen.
#[derive(Clone, Copy, PartialEq, Eq)]
enum StatementProgress {
    /// Nothing but white space and comments since the text began.
    Nothing,
    /// Nothing since the end of a statement.
    Ended,
    Explain,
    Create,
    /// A statement that ends at its next semicolon.
    Ordinary,
    /// A CREATE TRIGGER, which ends with `; END ;`.
    Trigger,
    TriggerSemicolon,
    TriggerEnd,
}

/// SQLite's rule, which looks at single words only: it also accepts text that
/// is not SQL, and wants a `--` comment to end with its line.
fn is_complete(sql: &[u8]) -> bool {
    use StatementProgress::{
        Create, Ended, Explain, Nothing, Ordinary, Trigger, TriggerEnd, TriggerSemicolon,
    };

    let mut progress = Nothing;
    let mut rest = sql;
    while let Some(&first) = rest.first() {
        if matches!(first, b' ' | b'\t' | b'\r' | b'\n' | b'\x0c') {
            rest = &rest[1..];
            continue;
        }
        let is_comment = rest.starts_with(b"--") || rest.starts_with(b"/*");
        let past = |start: usize, end: &[u8]| {
            rest[start..]
                .windows(end.len())
                .position(|window| window == end)
                .map(|found| start + found + end.len())
        };
        let length = match first {
            b'-' if is_comment => past(2, b"\n"),
            b'/' if is_comment => past(2, b"*/"),
            b'[' => past(1, b"]"),
            b'\'' | b'"' | b'`' => past(1, &[first]),
            _ => Some(
                rest.iter()
                    .take_while(|&&byte| {
                        byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | 0x80..)
                    })
                    .count()
                    .max(1),
            ),
        };
        // An open string or comment takes in all that follows.
        let Some(length) = length else {
            return false;
        };
        let (token, after) = rest.split_at(length);
        rest = after;
        if is_comment {
            continue;
        }

        let is = |words: &[&str]| {
            words
                .iter()
                .any(|word| token.eq_ignore_ascii_case(word.as_bytes()))
        };
        progress = match progress {
            Trigger | TriggerSemicolon if token == b";" => TriggerSemicolon,
            TriggerSemicolon if is(&["end"]) => TriggerEnd,
            _ if token == b";" => Ended,
            Trigger | TriggerSemicolon | TriggerEnd => Trigger,
            Nothing | Ended if is(&["explain"]) => Explain,
            Nothing | Ended | Explain if is(&["create"]) => Create,
            Explain if !is(&["explain", "temp", "temporary", "trigger", "end"]) => Explain,
            Create if is(&["temp", "temporary"]) => Create,
            Create if is(&["trigger"]) => Trigger,
            _ => Ordinary,
        };
    }
    progress == Ended
}

/// Compare two strings without regard to the case of ASCII letters.
///
/// # Safety
/// `left` and `right` must be null or null-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_stricmp(left: *const c_char, right: *const c_char) -> c_int {
    compare_ignoring_case(left, right, usize::MAX)
}

/// Compare at most `n` bytes of two strings without regard to the case of
/// ASCII letters.
///
/// # Safety
/// `left` and `right` must be null, null-terminated, or `n` bytes long.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_strnicmp(
    left: *const c_char,
    right: *const c_char,
    n: c_int,
) -> c_int {
    compare_ignoring_case(left, right, usize::try_from(n).unwrap_or(0))
}

unsafe fn compare_ignoring_case(left: *const c_char, right: *const c_char, limit: usize) -> c_int {
    match (left.is_null(), right.is_null()) {
        (true, true) => return 0,
        (true, false) => return -1,
        (false, true) => return 1,
        (false, false) => {}
    }
    for index in 0..limit {
        let a = (*left.cast::<u8>().add(index)).to_ascii_lowercase();
        let b = (*right.cast::<u8>().add(index)).to_ascii_lowercase();
        if a != b || a == 0 {
            return c_int::from(a) - c_int::from(b);
        }
    }
    0
}

/// Allocate `size` bytes, to be freed with `sqlite3_free`.
///
/// # Safety
/// The memory is uninitialized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_malloc(size: c_int) -> *mut c_void {
    sqlite3_malloc64(u64::try_from(size).unwrap_or(0))
}

/// Allocate `size` bytes, to be freed with `sqlite3_free`.
///
/// # Safety
/// The memory is uninitialized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_malloc64(size: u64) -> *mut c_void {
    match usize::try_from(size) {
        Ok(size) if size > 0 => libc_malloc(size).cast(),
        _ => std::ptr::null_mut(),
    }
}

/// Resize memory from `sqlite3_malloc`. A null `ptr` allocates, and a `size`
/// below one frees.
///
/// # Safety
/// `ptr` must be null or memory this library allocated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_realloc(ptr: *mut c_void, size: c_int) -> *mut c_void {
    sqlite3_realloc64(ptr, u64::try_from(size).unwrap_or(0))
}

/// Resize memory from `sqlite3_malloc`. A null `ptr` allocates, and a `size`
/// of zero frees.
///
/// # Safety
/// `ptr` must be null or memory this library allocated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_realloc64(ptr: *mut c_void, size: u64) -> *mut c_void {
    if ptr.is_null() {
        return sqlite3_malloc64(size);
    }
    if size == 0 {
        libc_free(ptr);
        return std::ptr::null_mut();
    }
    let resized = sqlite3_malloc64(size);
    if !resized.is_null() {
        let kept = sqlite3_msize(ptr).min(size) as usize;
        std::ptr::copy_nonoverlapping(ptr.cast::<u8>(), resized.cast(), kept);
        libc_free(ptr);
    }
    resized
}

/// The size of memory from `sqlite3_malloc`.
///
/// # Safety
/// `ptr` must be null or memory this library allocated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_msize(ptr: *mut c_void) -> u64 {
    if ptr.is_null() {
        return 0;
    }
    let mut size = [0_u8; ALLOC_HEADER_SIZE];
    let header = ptr.cast::<u8>().sub(ALLOC_HEADER_SIZE);
    std::ptr::copy_nonoverlapping(header, size.as_mut_ptr(), ALLOC_HEADER_SIZE);
    usize::from_ne_bytes(size) as u64
}

// ── Tests ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use std::ptr;

    /// Helper: open an in-memory database via C API.
    unsafe fn open_memory() -> *mut Sqlite3 {
        let mut db: *mut Sqlite3 = ptr::null_mut();
        let path = CString::new(":memory:").unwrap();
        let rc = sqlite3_open(path.as_ptr(), &mut db);
        assert_eq!(rc, SQLITE_OK);
        assert!(!db.is_null());
        db
    }

    #[test]
    fn test_connection_state_getters_preserve_errors_and_track_transactions() {
        unsafe {
            let db = open_memory();
            let other = open_memory();
            assert_eq!(sqlite3_last_insert_rowid(db), 0);
            assert_eq!(sqlite3_get_autocommit(db), 1);
            schema_exec_ok(
                db,
                "CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT UNIQUE)",
            );
            schema_exec_ok(db, "INSERT INTO t VALUES (7, 'first')");
            assert_eq!(sqlite3_last_insert_rowid(db), 7);
            let duplicate = CString::new("INSERT INTO t VALUES (8, 'first')").unwrap();
            assert_eq!(
                sqlite3_exec(
                    db,
                    duplicate.as_ptr(),
                    None,
                    ptr::null_mut(),
                    ptr::null_mut()
                ),
                SQLITE_CONSTRAINT
            );
            let message = CStr::from_ptr(sqlite3_errmsg(db)).to_bytes().to_vec();
            assert_eq!(sqlite3_last_insert_rowid(db), 7);
            assert_eq!(sqlite3_get_autocommit(db), 1);
            assert_eq!(sqlite3_busy_timeout(db, 250), SQLITE_OK);
            assert_eq!(sqlite3_errcode(db), SQLITE_CONSTRAINT);
            assert_eq!(CStr::from_ptr(sqlite3_errmsg(db)).to_bytes(), message);
            assert_eq!(sqlite3_total_changes(db), 1);

            schema_exec_ok(db, "BEGIN; INSERT INTO t VALUES (42, 'rolled back')");
            assert_eq!(sqlite3_get_autocommit(db), 0);
            assert_eq!(sqlite3_last_insert_rowid(db), 42);
            let changes = sqlite3_changes(db);
            let total = sqlite3_total_changes(db);
            assert_eq!(sqlite3_busy_timeout(db, 0), SQLITE_OK);
            assert_eq!(sqlite3_get_autocommit(db), 0);
            assert_eq!(sqlite3_last_insert_rowid(db), 42);
            assert_eq!(sqlite3_changes(db), changes);
            assert_eq!(sqlite3_total_changes(db), total);
            schema_exec_ok(db, "ROLLBACK");
            assert_eq!(sqlite3_get_autocommit(db), 1);
            assert_eq!(sqlite3_last_insert_rowid(db), 42);
            assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 1);

            schema_exec_ok(db, "SAVEPOINT outer_savepoint; SAVEPOINT inner_savepoint");
            assert_eq!(sqlite3_get_autocommit(db), 0);
            schema_exec_ok(db, "ROLLBACK TO inner_savepoint; RELEASE inner_savepoint");
            assert_eq!(sqlite3_get_autocommit(db), 0);
            schema_exec_ok(db, "RELEASE outer_savepoint");
            assert_eq!(sqlite3_get_autocommit(db), 1);

            schema_exec_ok(db, "BEGIN");
            let rollback =
                CString::new("INSERT OR ROLLBACK INTO t VALUES (7, 'duplicate')").unwrap();
            assert_eq!(
                sqlite3_exec(
                    db,
                    rollback.as_ptr(),
                    None,
                    ptr::null_mut(),
                    ptr::null_mut()
                ),
                SQLITE_CONSTRAINT
            );
            assert_eq!(sqlite3_get_autocommit(db), 1);
            assert_eq!(sqlite3_last_insert_rowid(db), 42);
            assert_eq!(sqlite3_errcode(db), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_get_autocommit(other), 1);
            assert_eq!(sqlite3_last_insert_rowid(other), 0);
            assert_eq!(sqlite3_close(other), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_busy_timeout_configuration_boundaries_and_null_handles() {
        unsafe {
            let db = open_memory();
            for timeout in [250, 0, -1, c_int::MIN, c_int::MAX] {
                assert_eq!(sqlite3_busy_timeout(db, timeout), SQLITE_OK);
                assert_eq!(
                    schema_query_int(db, "PRAGMA busy_timeout"),
                    i64::from(timeout.max(0))
                );
            }
            assert_eq!(sqlite3_last_insert_rowid(ptr::null_mut()), 0);
            assert_eq!(sqlite3_get_autocommit(ptr::null_mut()), 0);
            assert_eq!(sqlite3_busy_timeout(ptr::null_mut(), 100), SQLITE_MISUSE);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_open_close_memory() {
        unsafe {
            let db = open_memory();
            let rc = sqlite3_close(db);
            assert_eq!(rc, SQLITE_OK);
        }
    }

    /// bd-zqr9h: a write against a RESERVED lock held by another handle waits
    /// for busy_timeout and then returns SQLITE_BUSY, returns SQLITE_BUSY at
    /// once at busy_timeout 0, and succeeds once the holder commits. The
    /// engine's busy wait sleeps on a timer, so this also checks that the
    /// shim's driver is woken for timers.
    #[test]
    fn test_busy_timeout_waits_then_returns_busy() {
        unsafe fn exec(db: *mut Sqlite3, sql: &str) -> c_int {
            let sql = CString::new(sql).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        }
        unsafe {
            let dir = tempfile::TempDir::new().unwrap();
            let path = CString::new(dir.path().join("busy.db").to_str().unwrap()).unwrap();
            let mut holder: *mut Sqlite3 = ptr::null_mut();
            let mut writer: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(path.as_ptr(), &mut holder), SQLITE_OK);
            assert_eq!(
                exec(holder, "PRAGMA journal_mode=WAL; CREATE TABLE t(x);"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_open(path.as_ptr(), &mut writer), SQLITE_OK);
            assert_eq!(exec(holder, "BEGIN IMMEDIATE;"), SQLITE_OK);
            assert_eq!(exec(holder, "INSERT INTO t VALUES (1);"), SQLITE_OK);
            for (timeout_ms, at_least, below) in [
                (
                    300_u64,
                    std::time::Duration::from_millis(250),
                    std::time::Duration::from_secs(5),
                ),
                (
                    0,
                    std::time::Duration::ZERO,
                    std::time::Duration::from_millis(250),
                ),
            ] {
                assert_eq!(
                    sqlite3_busy_timeout(writer, c_int::try_from(timeout_ms).unwrap()),
                    SQLITE_OK
                );
                let started = std::time::Instant::now();
                let rc = exec(writer, "INSERT INTO t VALUES (2);");
                let waited = started.elapsed();
                assert_eq!(rc, SQLITE_BUSY, "busy_timeout={timeout_ms}");
                // The text that programs look for before they try again.
                assert_eq!(
                    CStr::from_ptr(sqlite3_errmsg(writer)).to_bytes(),
                    b"database is locked"
                );
                assert!(
                    waited >= at_least && waited < below,
                    "busy_timeout={timeout_ms} waited {waited:?}"
                );
            }
            assert_eq!(exec(holder, "COMMIT;"), SQLITE_OK);
            assert_eq!(exec(writer, "INSERT INTO t VALUES (2);"), SQLITE_OK);
            assert_eq!(sqlite3_close(writer), SQLITE_OK);
            assert_eq!(sqlite3_close(holder), SQLITE_OK);
        }
    }

    /// bd-71vt5 (owner decision 2026-11-17): WAL-FEC generation is opt-in, and
    /// the C API has no runtime to run the repair worker on. A default database
    /// written at `synchronous = FULL` gets no `-wal-fec` or lock file, and
    /// opting in is refused with an error naming the PRAGMA and persists
    /// nothing. (The refusal to open a database opted in elsewhere is the same
    /// fsqlite-core path; fsqlite::blocking's
    /// wal_fec_is_off_by_default_and_an_opt_in_is_refused covers it.)
    #[test]
    fn test_wal_fec_is_off_by_default_and_an_opt_in_is_refused() {
        unsafe fn exec(db: *mut Sqlite3, sql: &str) -> c_int {
            let sql = CString::new(sql).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        }
        unsafe fn errmsg(db: *mut Sqlite3) -> String {
            std::ffi::CStr::from_ptr(sqlite3_errmsg(db))
                .to_string_lossy()
                .into_owned()
        }
        unsafe {
            let dir = tempfile::TempDir::new().unwrap();
            let db_path = dir.path().join("fec.db");
            let sidecar = dir.path().join("fec.db-wal-fec");
            let lock = dir.path().join("fec.db-wal-fec.lock");
            let path = CString::new(db_path.to_str().unwrap()).unwrap();
            let mut db: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db), SQLITE_OK);
            assert_eq!(
                exec(
                    db,
                    "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; CREATE TABLE t(x); \
                     INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);"
                ),
                SQLITE_OK
            );
            assert_ne!(exec(db, "PRAGMA raptorq_repair_symbols = 2;"), SQLITE_OK);
            assert!(
                errmsg(db).contains("raptorq_repair_symbols"),
                "{}",
                errmsg(db)
            );
            assert_eq!(exec(db, "INSERT INTO t VALUES (3);"), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
            assert!(!sidecar.exists() && !lock.exists());
        }
    }

    #[test]
    fn test_c_string_truncate_on_nul_discards_suffix() {
        let value = c_string_truncate_on_nul("alpha\0beta");
        assert_eq!(value.as_bytes(), b"alpha");
    }

    #[test]
    fn test_open_null_filename() {
        unsafe {
            let mut db: *mut Sqlite3 = ptr::null_mut();
            let rc = sqlite3_open(ptr::null(), &mut db);
            assert_eq!(rc, SQLITE_OK);
            assert!(!db.is_null());
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_open_empty_filename() {
        unsafe {
            let mut db: *mut Sqlite3 = ptr::null_mut();
            let path = CString::new("").unwrap();
            let rc = sqlite3_open(path.as_ptr(), &mut db);
            assert_eq!(rc, SQLITE_OK);
            assert!(!db.is_null());
            let path = PathBuf::from(connection_of(db).unwrap().path());
            let folder = path.parent().expect("a temporary file").to_path_buf();
            assert!(folder.starts_with(temporary_directory()));
            // Writing leaves lock and journal files beside the database.
            let sql = CString::new("CREATE TABLE t(x); INSERT INTO t VALUES (1);").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);
            assert!(
                folder.join("temporary.db").exists(),
                "temporary database file should exist while handle is open"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(&folder).unwrap().permissions().mode();
                assert_eq!(mode & 0o777, 0o700, "other users could read the database");
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
            assert!(
                !folder.exists(),
                "closing should remove the database and every file beside it"
            );
        }
    }

    #[test]
    fn test_open_named_file_database_roundtrip() {
        // bd-slgya regression guard: solo `-p fsqlite-c-api` builds get only
        // the facade features listed in this crate's manifest; if the native
        // pager is dropped there, file-backed opens fail at runtime with
        // NotImplemented while workspace-unified builds stay green.
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("roundtrip.db");
        let c_path = CString::new(path.to_str().unwrap()).unwrap();
        unsafe {
            let mut db: *mut Sqlite3 = ptr::null_mut();
            let rc = sqlite3_open(c_path.as_ptr(), &mut db);
            assert_eq!(rc, SQLITE_OK, "file-backed open failed");
            assert!(!db.is_null());

            let sql = CString::new("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES(42);").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_eq!(rc, SQLITE_OK, "exec on file-backed database failed");
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
        assert!(path.exists(), "database file was not created on disk");
    }

    #[test]
    fn test_temporary_folder_removes_sidecars() {
        let folder = TemporaryFolder::create().unwrap();
        let path = folder.0.clone();
        let database = folder.database().display().to_string();
        for suffix in ["", "-journal", "-wal", "-shm", "-any-other"] {
            std::fs::write(format!("{database}{suffix}"), b"content").unwrap();
        }

        drop(folder);

        assert!(!path.exists());
    }

    #[test]
    fn test_close_null() {
        unsafe {
            let rc = sqlite3_close(ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);
        }
    }

    #[test]
    fn test_exec_create_insert_select() {
        unsafe {
            unsafe extern "C" fn count_cb(
                parg: *mut c_void,
                _ncols: c_int,
                _values: *mut *mut c_char,
                _names: *mut *mut c_char,
            ) -> c_int {
                let counter = &*(parg.cast::<AtomicU64>());
                counter.fetch_add(1, Ordering::Relaxed);
                0
            }

            let db = open_memory();

            let sql = CString::new("CREATE TABLE t1(id INTEGER PRIMARY KEY, name TEXT);").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);

            let sql = CString::new("INSERT INTO t1 VALUES(1, 'alice');").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);

            let sql = CString::new("INSERT INTO t1 VALUES(2, 'bob');").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);

            // SELECT with callback: pass counter through parg.
            let row_count = AtomicU64::new(0);
            let sql = CString::new("SELECT * FROM t1;").unwrap();
            let rc = sqlite3_exec(
                db,
                sql.as_ptr(),
                Some(count_cb),
                std::ptr::from_ref::<AtomicU64>(&row_count)
                    .cast_mut()
                    .cast(),
                ptr::null_mut(),
            );
            assert_eq!(rc, SQLITE_OK);
            assert_eq!(row_count.load(Ordering::Relaxed), 2);

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_error_sets_errmsg() {
        unsafe {
            let db = open_memory();

            let mut errmsg: *mut c_char = ptr::null_mut();
            let sql = CString::new("SELEC invalid;").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), &mut errmsg);
            assert_ne!(rc, SQLITE_OK);

            if !errmsg.is_null() {
                let msg = CStr::from_ptr(errmsg).to_string_lossy();
                assert!(!msg.is_empty());
                sqlite3_free(errmsg.cast());
            }

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_prepare_step_finalize() {
        unsafe {
            let db = open_memory();

            // Create table and insert data.
            let sql = CString::new(
                "CREATE TABLE t1(a INTEGER, b TEXT); INSERT INTO t1 VALUES(10, 'hello'); INSERT INTO t1 VALUES(20, 'world');",
            ).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());

            // Prepare a SELECT.
            let sql = CString::new("SELECT a, b FROM t1;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);
            assert!(!stmt.is_null());

            // Step through rows.
            let rc = sqlite3_step(stmt);
            assert_eq!(rc, SQLITE_ROW);
            assert_eq!(sqlite3_column_count(stmt), 2);
            assert_eq!(sqlite3_column_int64(stmt, 0), 10);
            assert_eq!(sqlite3_column_type(stmt, 0), SQLITE_INTEGER);

            let text = sqlite3_column_text(stmt, 1);
            assert!(!text.is_null());
            assert_eq!(CStr::from_ptr(text).to_str().unwrap(), "hello");
            assert_eq!(sqlite3_column_type(stmt, 1), SQLITE_TEXT);

            let rc = sqlite3_step(stmt);
            assert_eq!(rc, SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 20);

            let text = sqlite3_column_text(stmt, 1);
            assert!(!text.is_null());
            assert_eq!(CStr::from_ptr(text).to_str().unwrap(), "world");

            let rc = sqlite3_step(stmt);
            assert_eq!(rc, SQLITE_DONE);

            let rc = sqlite3_finalize(stmt);
            assert_eq!(rc, SQLITE_OK);

            sqlite3_close(db);
        }
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_column_type_variants() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 42, 3.14, 'text', X'CAFE', NULL;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            let rc = sqlite3_step(stmt);
            assert_eq!(rc, SQLITE_ROW);

            assert_eq!(sqlite3_column_type(stmt, 0), SQLITE_INTEGER);
            assert_eq!(sqlite3_column_type(stmt, 1), SQLITE_FLOAT);
            assert_eq!(sqlite3_column_type(stmt, 2), SQLITE_TEXT);
            assert_eq!(sqlite3_column_type(stmt, 3), SQLITE_BLOB);
            assert_eq!(sqlite3_column_type(stmt, 4), SQLITE_NULL);

            assert_eq!(sqlite3_column_int64(stmt, 0), 42);
            let f = sqlite3_column_double(stmt, 1);
            assert!((f - 3.14).abs() < 0.001);

            let text = sqlite3_column_text(stmt, 2);
            assert_eq!(CStr::from_ptr(text).to_str().unwrap(), "text");

            let blob_bytes = sqlite3_column_bytes(stmt, 3);
            assert_eq!(blob_bytes, 2); // X'CAFE' = 2 bytes

            let blob_ptr = sqlite3_column_blob(stmt, 3);
            assert!(!blob_ptr.is_null());

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_int_32bit() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 42;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            let rc = sqlite3_step(stmt);
            assert_eq!(rc, SQLITE_ROW);
            assert_eq!(sqlite3_column_int(stmt, 0), 42);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_coercion() {
        unsafe {
            let db = open_memory();

            // Integer as double, text as integer, float as integer.
            let sql = CString::new("SELECT 42, '123', 3.7;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            sqlite3_step(stmt);

            // Int → double.
            let f = sqlite3_column_double(stmt, 0);
            assert!((f - 42.0).abs() < 0.001);

            // Text → int64.
            assert_eq!(sqlite3_column_int64(stmt, 1), 123);

            // Float → int64 (truncation).
            assert_eq!(sqlite3_column_int64(stmt, 2), 3);

            // Int → text.
            let text = sqlite3_column_text(stmt, 0);
            assert_eq!(CStr::from_ptr(text).to_str().unwrap(), "42");

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_blob_coerces_numeric_values_to_text_bytes() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 42, 3.5;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);

            let int_blob = sqlite3_column_blob(stmt, 0);
            assert!(!int_blob.is_null());
            let int_len = sqlite3_column_bytes(stmt, 0) as usize;
            assert_eq!(
                std::slice::from_raw_parts(int_blob.cast::<u8>(), int_len),
                b"42"
            );

            let float_blob = sqlite3_column_blob(stmt, 1);
            assert!(!float_blob.is_null());
            let float_len = sqlite3_column_bytes(stmt, 1) as usize;
            assert_eq!(
                std::slice::from_raw_parts(float_blob.cast::<u8>(), float_len),
                b"3.5"
            );

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    /// bd-ava5f: reading a column as text again in the same row returns the
    /// buffer the first call returned, as stock does (the pointer stays
    /// valid until the next step, reset or finalize). The old code built a
    /// new buffer before dropping the first, so its second pointer always
    /// differed and the first one dangled.
    #[test]
    fn test_repeated_column_text_keeps_the_first_pointer() {
        unsafe {
            let db = open_memory();

            let sql =
                CString::new("SELECT 'abc', 42, 3.5 UNION ALL SELECT 'xyz', 7, 0.25;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );

            for (texts, numbers) in [
                (["abc", "42", "3.5"], [42, 3]),
                (["xyz", "7", "0.25"], [7, 0]),
            ] {
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                let first: Vec<*const c_char> =
                    (0..3).map(|i| sqlite3_column_text(stmt, i)).collect();
                for (i, expected) in texts.iter().enumerate() {
                    let i_col = i as c_int;
                    assert_eq!(
                        sqlite3_column_text(stmt, i_col),
                        first[i],
                        "text twice, col {i}"
                    );
                    assert_eq!(CStr::from_ptr(first[i]).to_bytes(), expected.as_bytes());
                    assert_eq!(sqlite3_column_bytes(stmt, i_col) as usize, expected.len());
                }
                // A number read as text, then as a blob, is the same buffer.
                for (i, (&pointer, expected)) in first.iter().zip(texts).enumerate().skip(1) {
                    assert_eq!(
                        sqlite3_column_blob(stmt, i as c_int).cast::<c_char>(),
                        pointer,
                        "blob after text, col {i}"
                    );
                    assert_eq!(CStr::from_ptr(pointer).to_bytes(), expected.as_bytes());
                }
                assert_eq!(sqlite3_column_int(stmt, 1), numbers[0]);
                assert_eq!(sqlite3_column_int(stmt, 2), numbers[1]);
            }
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_errmsg_default() {
        unsafe {
            let db = open_memory();

            let msg = sqlite3_errmsg(db);
            assert!(!msg.is_null());
            let s = CStr::from_ptr(msg).to_str().unwrap();
            assert_eq!(s, "not an error");

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_errmsg_after_error() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT * FROM nonexistent;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            assert_ne!(rc, SQLITE_OK);

            let msg = sqlite3_errmsg(db);
            assert!(!msg.is_null());
            let s = CStr::from_ptr(msg).to_string_lossy();
            assert!(
                s.contains("no such table") || s.contains("nonexistent"),
                "expected error about missing table, got: {s}"
            );

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_errcode_tracks_last_result() {
        unsafe {
            let db = open_memory();

            assert_eq!(sqlite3_errcode(db), SQLITE_OK);

            let sql = CString::new("SELEC invalid;").unwrap();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());
            assert_ne!(rc, SQLITE_OK);
            assert_eq!(sqlite3_errcode(db), rc);

            let sql = CString::new("SELECT 1;").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_errcode(db), SQLITE_OK);

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_an_application_sets_the_error() {
        unsafe {
            let db = open_memory();
            let set = |code, message| {
                assert_eq!(sqlite3_set_errmsg(db, code, message), SQLITE_OK);
                (last_error(db), sqlite3_error_offset(db))
            };
            assert_eq!(run(db, c"SELECT nosuch"), SQLITE_ERROR);
            assert_eq!(sqlite3_error_offset(db), 7);
            let own = set(SQLITE_BUSY, c"my own".as_ptr());
            assert_eq!(own, ((SQLITE_BUSY, "my own".to_owned()), -1));
            let usual = set(SQLITE_CONSTRAINT, ptr::null());
            let text = "constraint failed".to_owned();
            assert_eq!(usual, ((SQLITE_CONSTRAINT, text), -1));
            let none = set(SQLITE_OK, c"ignored".as_ptr());
            assert_eq!(none, ((SQLITE_OK, "not an error".to_owned()), -1));
            assert_eq!(
                sqlite3_set_errmsg(ptr::null_mut(), SQLITE_BUSY, ptr::null()),
                SQLITE_MISUSE
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_errmsg_null_db() {
        unsafe {
            // As stock answers: a null handle is what an open that ran out of
            // memory leaves.
            let msg = sqlite3_errmsg(ptr::null_mut());
            assert!(!msg.is_null());
            let s = CStr::from_ptr(msg).to_str().unwrap();
            assert_eq!(s, "out of memory");
            assert_eq!(sqlite3_errcode(ptr::null_mut()), SQLITE_NOMEM);
            assert_eq!(sqlite3_extended_errcode(ptr::null_mut()), SQLITE_NOMEM);
        }
    }

    #[test]
    fn test_finalize_null() {
        unsafe {
            let rc = sqlite3_finalize(ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);
        }
    }

    #[test]
    fn test_reset_and_restep() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 1, 2, 3;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            // First pass.
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);

            // Reset and step again.
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_prepare_empty_sql() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("   ").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            assert_eq!(rc, SQLITE_OK);
            assert!(stmt.is_null()); // Empty SQL → no statement.

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_reset_returns_last_error_code_once() {
        unsafe {
            let db = open_memory();

            let setup =
                CString::new("CREATE TABLE t(x INTEGER PRIMARY KEY); INSERT INTO t VALUES(1);")
                    .unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("INSERT INTO t VALUES(1);").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );

            let step_rc = sqlite3_step(stmt);
            assert_ne!(step_rc, SQLITE_OK);
            assert_eq!(sqlite3_reset(stmt), step_rc);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_finalize_returns_last_error_code() {
        unsafe {
            let db = open_memory();

            let setup =
                CString::new("CREATE TABLE t(x INTEGER PRIMARY KEY); INSERT INTO t VALUES(1);")
                    .unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("INSERT INTO t VALUES(1);").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );

            let step_rc = sqlite3_step(stmt);
            assert_eq!(step_rc, SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_finalize(stmt), step_rc);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_prepare_uses_first_statement_and_sets_tail() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 99; SELECT 100;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let mut tail: *const c_char = ptr::null();
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, &mut tail);
            assert_eq!(rc, SQLITE_OK);
            assert!(!stmt.is_null());
            assert!(!tail.is_null());

            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 99);
            assert_eq!(CStr::from_ptr(tail).to_str().unwrap(), " SELECT 100;");
            sqlite3_finalize(stmt);

            let mut tail_stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, tail, -1, &mut tail_stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert!(!tail_stmt.is_null());
            assert_eq!(sqlite3_step(tail_stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(tail_stmt, 0), 100);
            assert_eq!(sqlite3_step(tail_stmt), SQLITE_DONE);

            sqlite3_finalize(tail_stmt);
            sqlite3_close(db);
        }
    }

    /// How far a refused statement was read, as SQLite 3.54.1 tells it.
    #[test]
    fn test_prepare_sets_the_tail_of_a_refused_statement() {
        unsafe {
            let db = open_memory();
            assert_eq!(run(db, c"CREATE TABLE t(a, b)"), SQLITE_OK);
            for (sql, rest) in [
                (c"SELECT nosuch", ""),
                (c"SELECT nosuch /* c */ ; SELECT 2", " SELECT 2"),
                (c"SELECT * FROM nosuch; SELECT 2", " SELECT 2"),
                (c"SELEC 1; SELECT 2", " 1; SELECT 2"),
                (c"SELECT 1 1; SELECT 2", "; SELECT 2"),
                (c"SELECT a FROM ; SELECT 2", " SELECT 2"),
                (c"SELECT a FROM", ""),
                (c"SELECT 1, 'open; SELECT 2", "'open; SELECT 2"),
                (c"SELECT 1 # 2; SELECT 2", "# 2; SELECT 2"),
                (c"SELECT 1 LIMIT 1 UNION SELECT 2; SELECT 2", " SELECT 2"),
                (c"SELECT ?0; SELECT 2", " SELECT 2"),
                (c"SELECT 0x1234567890abcdef0; SELECT 2", " SELECT 2"),
                (c"SELECT a FROM t ORDER BY 3; SELECT 2", " SELECT 2"),
                (c"INSERT INTO t VALUES (1); SELECT 2", " SELECT 2"),
                (
                    c"SELECT 1 FROM t NATURAL JOIN t ON 1; SELECT 2",
                    " SELECT 2",
                ),
            ] {
                let mut stmt = ptr::null_mut();
                let mut tail = ptr::null();
                let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &raw mut stmt, &raw mut tail);
                assert_eq!(rc, SQLITE_ERROR, "{sql:?}");
                assert!(stmt.is_null(), "{sql:?}");
                assert_eq!(CStr::from_ptr(tail).to_str(), Ok(rest), "{sql:?}");
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    /// The bytes of a BLOB are text in the encoding of the database.
    #[test]
    fn test_a_blob_is_text_in_the_encoding_of_the_database() {
        unsafe extern "C" fn keep(
            kept: *mut c_void,
            _: c_int,
            values: *mut *mut c_char,
            _: *mut *mut c_char,
        ) -> c_int {
            let value = CStr::from_ptr(*values).to_bytes();
            (*kept.cast::<Vec<u8>>()).extend_from_slice(value);
            SQLITE_OK
        }

        for (encoding, text) in [
            ("UTF-8", &b"\x41\x26"[..]),
            ("UTF-16le", "\u{2641}".as_bytes()),
            ("UTF-16be", "\u{4126}".as_bytes()),
        ] {
            unsafe {
                let db = open_memory();
                let encoding = CString::new(format!("PRAGMA encoding = '{encoding}'")).unwrap();
                assert_eq!(run(db, &encoding), SQLITE_OK);
                let sql = c"CREATE TABLE t(a); INSERT INTO t VALUES (x'4126')";
                assert_eq!(run(db, sql), SQLITE_OK);

                let stmt = prepare(db, "SELECT a, a FROM t");
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                assert_eq!(sqlite3_column_bytes(stmt, 0), 2);
                let read = CStr::from_ptr(sqlite3_column_text(stmt, 0));
                assert_eq!(read.to_bytes(), text, "{encoding:?}");
                let length = c_int::try_from(text.len()).unwrap();
                assert_eq!(sqlite3_column_bytes(stmt, 0), length);
                let value = sqlite3_column_value(stmt, 1);
                assert_eq!(sqlite3_value_bytes(value), 2);
                let copy = sqlite3_value_dup(value);
                for value in [value, copy] {
                    let read = CStr::from_ptr(sqlite3_value_text(value));
                    assert_eq!(read.to_bytes(), text, "{encoding:?}");
                    assert_eq!(sqlite3_value_bytes(value), length);
                }
                sqlite3_value_free(copy);
                assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);

                let mut kept: Vec<u8> = Vec::new();
                let context = (&raw mut kept).cast();
                let sql = c"SELECT a FROM t".as_ptr();
                let rc = sqlite3_exec(db, sql, Some(keep), context, ptr::null_mut());
                assert_eq!(rc, SQLITE_OK);
                assert_eq!(kept, text, "{encoding:?}");
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
    }

    #[test]
    fn test_prepare_trigger_consumes_full_trigger_statement() {
        unsafe {
            let db = open_memory();

            let setup =
                CString::new("CREATE TABLE t(id INTEGER); CREATE TABLE audit(msg TEXT);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new(
                "CREATE TRIGGER trg AFTER INSERT ON t BEGIN INSERT INTO audit VALUES('first'); INSERT INTO audit VALUES('second'); END; SELECT 1;",
            )
            .unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let mut tail: *const c_char = ptr::null();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, &mut tail),
                SQLITE_OK
            );
            assert!(!stmt.is_null());
            assert!(!tail.is_null());

            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(CStr::from_ptr(tail).to_str().unwrap(), " SELECT 1;");
            sqlite3_finalize(stmt);

            let fire = CString::new("INSERT INTO t VALUES(1);").unwrap();
            assert_eq!(
                sqlite3_exec(db, fire.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let verify = CString::new("SELECT COUNT(*) FROM audit;").unwrap();
            let mut verify_stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, verify.as_ptr(), -1, &mut verify_stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(verify_stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(verify_stmt, 0), 2);

            sqlite3_finalize(verify_stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_prepare_rejects_adjacent_statements_without_separator() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 1 SELECT 2").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            assert_eq!(rc, SQLITE_ERROR);
            assert!(stmt.is_null());

            // The answer of SQLite 3.54.1.
            let msg = CStr::from_ptr(sqlite3_errmsg(db)).to_string_lossy();
            assert_eq!(msg, "near \"SELECT\": syntax error");

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_prepare_with_n_byte() {
        unsafe {
            let db = open_memory();

            // Pass a longer buffer but limit via n_byte.
            let full_sql = "SELECT 99; SELECT 100;";
            let sql = CString::new(full_sql).unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let mut tail: *const c_char = ptr::null();

            // Only prepare "SELECT 99;" (10 chars).
            let rc = sqlite3_prepare_v2(db, sql.as_ptr(), 10, &mut stmt, &mut tail);
            assert_eq!(rc, SQLITE_OK);
            assert!(!stmt.is_null());

            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 99);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    unsafe fn schema_exec_ok(db: *mut Sqlite3, sql: &str) {
        let source = CString::new(sql).unwrap();
        assert_eq!(
            sqlite3_exec(db, source.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
            SQLITE_OK,
            "{sql}: {}",
            CStr::from_ptr(sqlite3_errmsg(db)).to_string_lossy()
        );
    }

    unsafe fn schema_query_int(db: *mut Sqlite3, sql: &str) -> i64 {
        let statement = prepare(db, sql);
        assert_eq!(sqlite3_step(statement), SQLITE_ROW, "{sql}");
        let value = sqlite3_column_int64(statement, 0);
        assert_eq!(sqlite3_step(statement), SQLITE_DONE, "{sql}");
        assert_eq!(sqlite3_finalize(statement), SQLITE_OK);
        value
    }

    const SCHEMA_PREPARE_ERROR_CASES: &[(&str, &str)] = &[
        ("CREATE TABLE t(z)", "table t already exists"),
        ("CREATE TABLE T(z)", "table T already exists"),
        ("CREATE TABLE main.t(z)", "table t already exists"),
        ("CREATE TABLE v(z)", "view v already exists"),
        ("CREATE TABLE ib(z)", "there is already an index named ib"),
        (
            "CREATE TABLE IF NOT EXISTS ib(z)",
            "there is already an index named ib",
        ),
        (
            "CREATE VIEW IF NOT EXISTS ib AS SELECT 1",
            "there is already an index named ib",
        ),
        ("CREATE VIEW t AS SELECT 1", "table t already exists"),
        ("CREATE VIEW v AS SELECT 1", "view v already exists"),
        ("CREATE INDEX ib ON t(b)", "index ib already exists"),
        ("CREATE INDEX t ON t(b)", "there is already a table named t"),
        ("CREATE INDEX v ON t(b)", "there is already a table named v"),
        (
            "CREATE INDEX IF NOT EXISTS t ON t(b)",
            "there is already a table named t",
        ),
        (
            "CREATE INDEX ix ON missing(b)",
            "no such table: main.missing",
        ),
        ("CREATE INDEX ix ON t(nosuch)", "no such column: nosuch"),
        ("CREATE INDEX ix ON v(a)", "views may not be indexed"),
        (
            "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
            "trigger tr already exists",
        ),
        (
            "CREATE TRIGGER tr2 AFTER INSERT ON missing BEGIN SELECT 1; END",
            "no such table: main.missing",
        ),
        (
            "CREATE TRIGGER tr2 INSTEAD OF INSERT ON t BEGIN SELECT 1; END",
            "cannot create INSTEAD OF trigger on table: t",
        ),
        (
            "CREATE TRIGGER tr2 BEFORE INSERT ON v BEGIN SELECT 1; END",
            "cannot create BEFORE trigger on view: v",
        ),
        (
            "CREATE TABLE sqlite_x(a)",
            "object name reserved for internal use: sqlite_x",
        ),
        (
            "CREATE INDEX sqlite_i ON t(b)",
            "object name reserved for internal use: sqlite_i",
        ),
        (
            "CREATE VIEW sqlite_v AS SELECT 1",
            "object name reserved for internal use: sqlite_v",
        ),
        (
            "CREATE TEMP TABLE main.q(a)",
            "temporary table name must be unqualified",
        ),
        ("CREATE TABLE aux.q(a)", "unknown database aux"),
        ("CREATE VIEW aux.vv AS SELECT 1", "unknown database aux"),
        ("DROP TABLE missing", "no such table: missing"),
        ("DROP INDEX missing", "no such index: missing"),
        ("DROP VIEW missing", "no such view: missing"),
        ("DROP TRIGGER missing", "no such trigger: missing"),
        ("DROP TABLE main.missing", "no such table: main.missing"),
        ("DROP VIEW t", "use DROP TABLE to delete table t"),
        ("DROP TABLE v", "use DROP VIEW to delete view v"),
        ("ALTER TABLE missing ADD COLUMN c", "no such table: missing"),
        ("ALTER TABLE missing RENAME TO m2", "no such table: missing"),
        ("ALTER TABLE t ADD COLUMN b", "duplicate column name: b"),
        (
            "ALTER TABLE t RENAME TO v",
            "there is already another table or index with this name: v",
        ),
        ("ANALYZE missing", "no such table: missing"),
        (
            "REINDEX missing",
            "unable to identify the object to be reindexed",
        ),
    ];

    /// bd-b8cfq: all 39 DDL prepare-error shapes from the `bd-nnnd8` live
    /// bundled SQLite 3.54.1 oracle must be raised by the C `sqlite3_prepare_v2`
    /// boundary before a caller can obtain a statement handle, with stock-exact
    /// `SQLITE_ERROR` code and `sqlite3_errmsg`, leaving prior DML counters intact.
    #[test]
    fn test_prepare_schema_errors_match_stock_before_step() {
        for file_backed in [false, true] {
            let dir = tempfile::TempDir::new().unwrap();
            let path = if file_backed {
                CString::new(dir.path().join("prepare.db").to_str().unwrap()).unwrap()
            } else {
                CString::new(":memory:").unwrap()
            };
            unsafe {
                let mut db = ptr::null_mut();
                assert_eq!(sqlite3_open(path.as_ptr(), &mut db), SQLITE_OK);
                schema_exec_ok(
                    db,
                    "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT); \
                     INSERT INTO t VALUES(1, 'x'), (2, 'y'); \
                     CREATE INDEX ib ON t(b); \
                     CREATE VIEW v AS SELECT a, b FROM t; \
                     CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;",
                );
                for &(sql, expected) in SCHEMA_PREPARE_ERROR_CASES {
                    let source = CString::new(sql).unwrap();
                    let mut statement = ptr::null_mut();
                    let rc = sqlite3_prepare_v2(
                        db,
                        source.as_ptr(),
                        -1,
                        &mut statement,
                        ptr::null_mut(),
                    );
                    let message = CStr::from_ptr(sqlite3_errmsg(db))
                        .to_string_lossy()
                        .into_owned();
                    let no_statement = statement.is_null();
                    if !no_statement {
                        sqlite3_finalize(statement);
                    }
                    assert_eq!(rc, SQLITE_ERROR, "{sql}, file={file_backed}: {message}");
                    assert_eq!(message, expected, "{sql}, file={file_backed}");
                    assert!(no_statement, "a failed prepare returned a handle: {sql}");
                    assert_eq!(sqlite3_changes(db), 2, "{sql}");
                    assert_eq!(sqlite3_total_changes(db), 2, "{sql}");
                }
                assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 2);
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
    }

    /// Preparing DDL and control statements validates them without applying
    /// them. Dropping the prepared handle must not mutate schema, rows,
    /// transaction state, or the set of attached databases.
    #[test]
    fn test_prepare_schema_statements_have_no_side_effects() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(
                db,
                "CREATE TABLE t(a, b); INSERT INTO t VALUES(1, 'x'), (2, 'y'); \
                 CREATE INDEX ib ON t(b);",
            );
            for sql in [
                "CREATE TABLE unseen(x)",
                "CREATE TABLE copied AS SELECT * FROM t",
                "CREATE INDEX ia ON t(a)",
                "CREATE VIEW v AS SELECT * FROM t",
                "CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END",
                "ALTER TABLE t ADD COLUMN c",
                "ALTER TABLE t RENAME TO renamed",
                "DROP TABLE t",
                "DROP INDEX ib",
                "BEGIN",
                "SAVEPOINT sp",
                "ATTACH ':memory:' AS aux",
                "ANALYZE",
                "REINDEX",
            ] {
                let statement = prepare(db, sql);
                assert_eq!(sqlite3_column_count(statement), 0, "{sql}");
                assert_eq!(sqlite3_finalize(statement), SQLITE_OK, "{sql}");
            }
            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM sqlite_schema"),
                2
            );
            assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 2);
            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM pragma_table_info('t')"),
                2
            );
            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM pragma_database_list"),
                1
            );
            schema_exec_ok(db, "BEGIN; ROLLBACK;");
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    /// Held schema statements recheck the live schema when stepped. Bound
    /// ATTACH arguments and transaction errors still belong to execution.
    #[test]
    fn test_prepare_schema_statements_revalidate_and_bind_at_step() {
        unsafe {
            let db = open_memory();
            let statement = prepare(db, "CREATE TABLE held(a)");
            schema_exec_ok(db, "CREATE TABLE held(b)");
            assert_eq!(sqlite3_step(statement), SQLITE_ERROR);
            assert_eq!(
                CStr::from_ptr(sqlite3_errmsg(db)).to_str().unwrap(),
                "table held already exists"
            );
            assert_eq!(sqlite3_finalize(statement), SQLITE_ERROR);

            let statement = prepare(db, "CREATE TABLE repeated(a)");
            assert_eq!(sqlite3_step(statement), SQLITE_DONE);
            assert_eq!(sqlite3_reset(statement), SQLITE_OK);
            assert_eq!(sqlite3_step(statement), SQLITE_ERROR);
            assert_eq!(sqlite3_finalize(statement), SQLITE_ERROR);

            let statement = prepare(db, "ATTACH ?1 AS aux");
            assert_eq!(sqlite3_bind_parameter_count(statement), 1);
            let memory = CString::new(":memory:").unwrap();
            assert_eq!(
                sqlite3_bind_text(statement, 1, memory.as_ptr(), -1, None),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(statement), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(statement), SQLITE_OK);
            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM pragma_database_list"),
                2
            );
            schema_exec_ok(db, "DETACH aux");

            // Statements refused only at step time in stock SQLite 3.54.1
            // must prepare cleanly and report stock's exact error on step.
            for (sql, expected) in [
                ("DETACH nosuch", "no such database: nosuch"),
                ("COMMIT", "cannot commit - no transaction is active"),
                ("ROLLBACK", "cannot rollback - no transaction is active"),
                ("RELEASE nosuch", "no such savepoint: nosuch"),
                ("ROLLBACK TO nosuch", "no such savepoint: nosuch"),
            ] {
                let statement = prepare(db, sql);
                assert_eq!(sqlite3_step(statement), SQLITE_ERROR, "{sql}");
                assert_eq!(
                    CStr::from_ptr(sqlite3_errmsg(db)).to_str().unwrap(),
                    expected,
                    "{sql}"
                );
                assert_eq!(sqlite3_finalize(statement), SQLITE_ERROR, "{sql}");
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    /// bd-7c6m7: preparing parenless eponymous pragma TVFs (`pragma_database_list`,
    /// `pragma_collation_list`, `pragma_function_list`, `pragma_compile_options`,
    /// `pragma_table_list`) via `sqlite3_prepare_v2` must succeed with stock-exact
    /// columns and respect CTE / table shadowing.
    #[test]
    fn test_prepare_bare_pragma_table_functions_and_shadowing() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(db, "CREATE TABLE t(a INTEGER, b TEXT);");

            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM pragma_database_list"),
                1
            );
            assert!(schema_query_int(db, "SELECT count(*) FROM pragma_collation_list") >= 3);
            assert!(schema_query_int(db, "SELECT count(*) FROM pragma_function_list") > 10);
            assert!(schema_query_int(db, "SELECT count(*) FROM pragma_compile_options") >= 1);

            let stmt = prepare(db, "SELECT * FROM pragma_database_list");
            assert_eq!(sqlite3_column_count(stmt), 3);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 0);
            assert_eq!(
                CStr::from_ptr(sqlite3_column_text(stmt, 1))
                    .to_str()
                    .unwrap(),
                "main"
            );
            assert_eq!(
                CStr::from_ptr(sqlite3_column_text(stmt, 2))
                    .to_str()
                    .unwrap(),
                ""
            );
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);

            // Hidden columns of pragma_table_list must be omitted by `SELECT *`.
            let tl = prepare(db, "SELECT * FROM pragma_table_list");
            assert_eq!(sqlite3_column_count(tl), 6);
            assert_eq!(sqlite3_finalize(tl), SQLITE_OK);

            // A CTE or real table with the same name shadows the bare pragma TVF.
            assert_eq!(
                schema_query_int(
                    db,
                    "WITH pragma_database_list(x) AS (SELECT 42) SELECT x FROM pragma_database_list"
                ),
                42
            );
            schema_exec_ok(
                db,
                "CREATE TABLE pragma_database_list(x); INSERT INTO pragma_database_list VALUES (99);",
            );
            assert_eq!(
                schema_query_int(db, "SELECT x FROM pragma_database_list"),
                99
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_close_with_unfinalized_statement_returns_busy() {
        unsafe {
            let db = open_memory();

            let stmt = prepare(db, "SELECT 1 AS n UNION ALL SELECT 2");
            let other = prepare(db, "SELECT 9");
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);

            let rc = sqlite3_close(db);
            assert_eq!(rc, SQLITE_BUSY);
            assert_eq!(sqlite3_errcode(db), SQLITE_BUSY);
            let msg = CStr::from_ptr(sqlite3_errmsg(db)).to_str().unwrap();
            assert!(msg.contains("unfinalized statements"));
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            assert_eq!(
                CStr::from_ptr(sqlite3_column_name(stmt, 0)).to_bytes(),
                b"n"
            );
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 2);

            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);
            assert_eq!(sqlite3_step(other), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(other, 0), 9);
            assert_eq!(sqlite3_finalize(other), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_busy_close_preserves_failed_statement_reset_and_rebinding() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(
                db,
                "CREATE TABLE t(x INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)",
            );
            let stmt = prepare(db, "INSERT INTO t VALUES(?1)");
            assert_eq!(sqlite3_bind_int(stmt, 1, 1), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);

            // The connection's BUSY error must not replace the failed step's
            // result, nor invalidate the borrowed prepared plan.
            assert_eq!(sqlite3_reset(stmt), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_bind_int(stmt, 1, 2), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 2);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    unsafe fn result_column_names(stmt: *mut Sqlite3Stmt) -> Vec<String> {
        (0..sqlite3_column_count(stmt))
            .map(|index| {
                let name = sqlite3_column_name(stmt, index);
                assert!(!name.is_null());
                CStr::from_ptr(name).to_str().unwrap().to_owned()
            })
            .collect()
    }

    #[test]
    fn test_column_name_pointers_survive_steps_conversions_and_reset() {
        unsafe {
            let db = open_memory();
            let stmt = prepare(
                db,
                r#"SELECT 7 AS "κόσμος", 'first' AS "spaced name" UNION ALL SELECT 8, 'next'"#,
            );
            assert_eq!(result_column_names(stmt), ["κόσμος", "spaced name"]);
            let first_name = sqlite3_column_name(stmt, 0);
            let second_name = sqlite3_column_name(stmt, 1);
            for expected in [7, 8] {
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                assert_eq!(sqlite3_column_int64(stmt, 0), expected);
                assert!(!sqlite3_column_text(stmt, 0).is_null());
                assert!(!sqlite3_column_blob(stmt, 1).is_null());
                assert_eq!(sqlite3_column_name(stmt, 0), first_name);
                assert_eq!(sqlite3_column_name(stmt, 1), second_name);
                assert_eq!(result_column_names(stmt), ["κόσμος", "spaced name"]);
            }
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_column_name(stmt, 0), first_name);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_column_name(stmt, 1), second_name);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_name(stmt, 0), first_name);
            assert_eq!(sqlite3_column_name(stmt, 1), second_name);
            for index in [-1, 2, c_int::MAX] {
                assert!(sqlite3_column_name(stmt, index).is_null());
            }
            assert!(sqlite3_column_name(ptr::null_mut(), 0).is_null());
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_column_names_for_pragma_explain_and_returning_before_step() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(db, "CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)");
            let cases: &[(&str, &[&str])] = &[
                (
                    "PRAGMA table_info(t)",
                    &["cid", "name", "type", "notnull", "dflt_value", "pk"],
                ),
                (
                    "EXPLAIN SELECT * FROM t",
                    &["addr", "opcode", "p1", "p2", "p3", "p4", "p5", "comment"],
                ),
                (
                    "EXPLAIN QUERY PLAN SELECT * FROM t",
                    &["id", "parent", "notused", "detail"],
                ),
            ];
            for &(sql, names) in cases {
                let stmt = prepare(db, sql);
                assert_eq!(result_column_names(stmt), names, "{sql}");
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW, "{sql}");
                assert_eq!(result_column_names(stmt), names, "{sql}");
                assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            }

            let stmt = prepare(
                db,
                "INSERT INTO t VALUES (41, 'new') RETURNING id AS inserted_id, value",
            );
            assert_eq!(result_column_names(stmt), ["inserted_id", "value"]);
            assert_eq!(sqlite3_last_insert_rowid(db), 0);
            assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 0);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 41);
            assert_eq!(sqlite3_last_insert_rowid(db), 41);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(result_column_names(stmt), ["inserted_id", "value"]);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);

            let ddl = prepare(db, "CREATE TABLE empty_metadata(x)");
            assert_eq!(sqlite3_column_count(ddl), 0);
            assert!(sqlite3_column_name(ddl, 0).is_null());
            assert_eq!(sqlite3_step(ddl), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(ddl), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    // Preserve FrankenSQLite's existing deferred PRAGMA dispatch. SQLite applies
    // some setters during prepare; this regression does not establish timing parity.
    #[test]
    fn test_prepared_pragma_metadata_does_not_execute_setter() {
        unsafe {
            let db = open_memory();
            assert_eq!(sqlite3_busy_timeout(db, 123), SQLITE_OK);
            let stmt = prepare(db, "PRAGMA busy_timeout = 456");
            assert_eq!(result_column_names(stmt), ["timeout"]);
            assert_eq!(schema_query_int(db, "PRAGMA busy_timeout"), 123);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(stmt, 0), 456);
            assert_eq!(result_column_names(stmt), ["timeout"]);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(schema_query_int(db, "PRAGMA busy_timeout"), 456);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_column_count_preserved_for_empty_result_and_reset() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 1 AS empty_label WHERE 0;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert!(!stmt.is_null());

            assert_eq!(sqlite3_column_count(stmt), 1);
            assert_eq!(result_column_names(stmt), ["empty_label"]);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_column_count(stmt), 1);
            assert_eq!(result_column_names(stmt), ["empty_label"]);

            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_column_count(stmt), 1);
            assert_eq!(result_column_names(stmt), ["empty_label"]);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_prepared_insert_steps_through_execute_path() {
        unsafe {
            let db = open_memory();

            let setup = CString::new("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("INSERT INTO t VALUES(1, 'a');").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert!(!stmt.is_null());

            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_changes(db), 1);
            sqlite3_finalize(stmt);

            let verify = CString::new("SELECT COUNT(*) FROM t;").unwrap();
            let mut verify_stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, verify.as_ptr(), -1, &mut verify_stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(verify_stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(verify_stmt, 0), 1);

            sqlite3_finalize(verify_stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_out_of_range() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 1;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            sqlite3_step(stmt);

            // Column 99 is out of range → defaults.
            assert_eq!(sqlite3_column_type(stmt, 99), SQLITE_NULL);
            assert_eq!(sqlite3_column_int64(stmt, 99), 0);
            assert!((sqlite3_column_double(stmt, 99)).abs() < 0.001);
            assert!(sqlite3_column_text(stmt, 99).is_null());

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_accessors_clear_after_done() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 42, 'hello';").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());

            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            let text = sqlite3_column_text(stmt, 1);
            assert!(!text.is_null());
            assert_eq!(CStr::from_ptr(text).to_str().unwrap(), "hello");
            assert_eq!(sqlite3_column_bytes(stmt, 1), 5);

            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_column_type(stmt, 0), SQLITE_NULL);
            assert_eq!(sqlite3_column_int64(stmt, 0), 0);
            assert!((sqlite3_column_double(stmt, 0)).abs() < 0.001);
            assert!(sqlite3_column_text(stmt, 1).is_null());
            assert!(sqlite3_column_blob(stmt, 1).is_null());
            assert_eq!(sqlite3_column_bytes(stmt, 1), 0);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_callback_abort() {
        unsafe {
            unsafe extern "C" fn abort_cb(
                _parg: *mut c_void,
                _ncols: c_int,
                _values: *mut *mut c_char,
                _names: *mut *mut c_char,
            ) -> c_int {
                1 // non-zero → abort
            }

            let db = open_memory();

            let sql = CString::new(
                "CREATE TABLE t1(x); INSERT INTO t1 VALUES(1); INSERT INTO t1 VALUES(2);",
            )
            .unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut());

            // bd-koxnt: stock 3.54.1 (C driver on the amalgamation) returns
            // SQLITE_ABORT and reports "query aborted" through both the errmsg
            // out-parameter and sqlite3_errmsg, for one statement and for a batch
            // whose second statement never runs.
            for batch in ["SELECT * FROM t1;", "SELECT * FROM t1; SELECT 2"] {
                let sql = CString::new(batch).unwrap();
                let mut error = ptr::null_mut();
                let rc = sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(abort_cb),
                    ptr::null_mut(),
                    &mut error,
                );
                assert_eq!(rc, SQLITE_ABORT, "{batch}");
                assert!(!error.is_null(), "{batch}");
                assert_eq!(CStr::from_ptr(error).to_str().unwrap(), "query aborted");
                sqlite3_free(error.cast());
                assert_eq!(sqlite3_errcode(db), SQLITE_ABORT, "{batch}");
                assert_eq!(
                    CStr::from_ptr(sqlite3_errmsg(db)).to_str().unwrap(),
                    "query aborted",
                    "{batch}"
                );
            }

            // A later successful exec clears the error (stock: errcode 0,
            // "not an error") and leaves the out-parameter NULL.
            let sql = CString::new("SELECT * FROM t1;").unwrap();
            let mut error = ptr::null_mut();
            let rc = sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), &mut error);
            assert_eq!(rc, SQLITE_OK);
            assert!(error.is_null());
            assert_eq!(sqlite3_errcode(db), SQLITE_OK);
            assert_eq!(
                CStr::from_ptr(sqlite3_errmsg(db)).to_str().unwrap(),
                "not an error"
            );

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_keeps_connection_live_through_nested_callbacks_and_early_returns() {
        struct CallbackState {
            db: *mut Sqlite3,
            abort: bool,
            closes: Vec<c_int>,
            nested: Vec<c_int>,
        }

        unsafe extern "C" fn callback(
            parg: *mut c_void,
            _ncols: c_int,
            _values: *mut *mut c_char,
            _names: *mut *mut c_char,
        ) -> c_int {
            let state = &mut *parg.cast::<CallbackState>();
            state.nested.push(sqlite3_exec(
                state.db,
                c"SELECT 99".as_ptr(),
                None,
                ptr::null_mut(),
                ptr::null_mut(),
            ));
            state.closes.push(sqlite3_close(state.db));
            c_int::from(state.abort)
        }

        // Closing from a running exec callback violates SQLite's documented
        // caller contract. This is a defensive lifetime regression: reject
        // the misuse without freeing a parent that the execution still uses.
        for (abort, tail, expected_rc, expected_rows, expected_changes) in [
            (false, "INSERT INTO t VALUES(1)", SQLITE_OK, 2, 1),
            (true, "INSERT INTO t VALUES(1)", SQLITE_ABORT, 1, 0),
            (false, "SELECT * FROM missing", SQLITE_ERROR, 2, 0),
            (false, "SELEC invalid", SQLITE_ERROR, 2, 0),
        ] {
            unsafe {
                let db = open_memory();
                schema_exec_ok(db, "CREATE TABLE t(x)");
                let mut state = CallbackState {
                    db,
                    abort,
                    closes: Vec::new(),
                    nested: Vec::new(),
                };
                let sql = CString::new(format!("SELECT 1 UNION ALL SELECT 2; {tail}")).unwrap();
                let mut error = ptr::null_mut();
                let rc = sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(callback),
                    std::ptr::from_mut(&mut state).cast(),
                    &mut error,
                );
                assert_eq!(rc, expected_rc, "{tail}");
                assert_eq!(state.closes, vec![SQLITE_BUSY; expected_rows]);
                assert_eq!(state.nested, vec![SQLITE_OK; expected_rows]);
                assert_eq!(
                    schema_query_int(db, "SELECT count(*) FROM t"),
                    expected_changes
                );
                if expected_rc == SQLITE_OK {
                    assert!(error.is_null());
                } else {
                    assert!(!error.is_null());
                    sqlite3_free(error.cast());
                }
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
    }

    #[test]
    fn test_exec_guard_preserves_other_statement_registration() {
        unsafe {
            let db = open_memory();
            let stmt = prepare(db, "SELECT 7");
            schema_exec_ok(db, "SELECT 1; SELECT 2");
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 7);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_exec_callback_uses_actual_column_names() {
        unsafe {
            unsafe extern "C" fn capture_names_cb(
                parg: *mut c_void,
                ncols: c_int,
                _values: *mut *mut c_char,
                names: *mut *mut c_char,
            ) -> c_int {
                let out = &mut *parg.cast::<Vec<String>>();
                let names =
                    std::slice::from_raw_parts(names.cast::<*const c_char>(), ncols as usize);
                out.extend(
                    names
                        .iter()
                        .map(|ptr| CStr::from_ptr(*ptr).to_str().unwrap().to_owned()),
                );
                SQLITE_OK
            }

            let db = open_memory();
            let mut captured_names: Vec<String> = Vec::new();

            let sql = CString::new("SELECT 1 AS alpha, 2 AS beta;").unwrap();
            assert_eq!(
                sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(capture_names_cb),
                    std::ptr::from_mut(&mut captured_names).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(captured_names, vec!["alpha", "beta"]);

            captured_names.clear();
            let sql = CString::new("PRAGMA busy_timeout").unwrap();
            assert_eq!(
                sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(capture_names_cb),
                    std::ptr::from_mut(&mut captured_names).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(captured_names, ["timeout"]);

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_callback_runs_for_each_query_statement_in_batch() {
        unsafe {
            #[derive(Debug, PartialEq, Eq)]
            struct CallbackRow {
                names: Vec<String>,
                values: Vec<Option<String>>,
            }

            unsafe extern "C" fn capture_rows_cb(
                parg: *mut c_void,
                ncols: c_int,
                values: *mut *mut c_char,
                names: *mut *mut c_char,
            ) -> c_int {
                let out = &mut *parg.cast::<Vec<CallbackRow>>();
                let names =
                    std::slice::from_raw_parts(names.cast::<*const c_char>(), ncols as usize);
                let values =
                    std::slice::from_raw_parts(values.cast::<*const c_char>(), ncols as usize);
                out.push(CallbackRow {
                    names: names
                        .iter()
                        .map(|ptr| CStr::from_ptr(*ptr).to_str().unwrap().to_owned())
                        .collect(),
                    values: values
                        .iter()
                        .map(|ptr| {
                            (!ptr.is_null())
                                .then(|| CStr::from_ptr(*ptr).to_str().unwrap().to_owned())
                        })
                        .collect(),
                });
                SQLITE_OK
            }

            let db = open_memory();
            let mut callback_rows: Vec<CallbackRow> = Vec::new();

            let sql = CString::new("SELECT 1 AS alpha; SELECT 2 AS beta;").unwrap();
            assert_eq!(
                sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(capture_rows_cb),
                    std::ptr::from_mut(&mut callback_rows).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(
                callback_rows,
                vec![
                    CallbackRow {
                        names: vec!["alpha".to_owned()],
                        values: vec![Some("1".to_owned())],
                    },
                    CallbackRow {
                        names: vec!["beta".to_owned()],
                        values: vec![Some("2".to_owned())],
                    },
                ]
            );

            // Exec has no bind calls: fresh positional, numbered, and named
            // slots are SQL NULL in every statement of the batch.
            callback_rows.clear();
            let sql = c"CREATE TABLE t(v); INSERT INTO t VALUES (?3) RETURNING v AS stored; SELECT :a AS named, ? AS positional FROM t;";
            assert_eq!(
                sqlite3_exec(
                    db,
                    sql.as_ptr(),
                    Some(capture_rows_cb),
                    std::ptr::from_mut(&mut callback_rows).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(
                callback_rows,
                vec![
                    CallbackRow {
                        names: vec!["stored".to_owned()],
                        values: vec![None],
                    },
                    CallbackRow {
                        names: vec!["named".to_owned(), "positional".to_owned()],
                        values: vec![None, None],
                    },
                ]
            );
            assert_eq!(
                schema_query_int(db, "SELECT count(*) FROM t WHERE v IS NULL"),
                1
            );
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_text_preserves_embedded_nul_bytes() {
        unsafe {
            let db = open_memory();
            let conn = connection_of(db).unwrap();
            block_on(conn.execute("CREATE TABLE t(v TEXT)")).unwrap();
            block_on(conn.execute_with_params(
                "INSERT INTO t(v) VALUES (?)",
                &[SqliteValue::Text(fsqlite_types::SmallText::from("a\0b"))],
            ))
            .unwrap();

            let sql = CString::new("SELECT v FROM t;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            assert_eq!(
                sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);

            let text = sqlite3_column_text(stmt, 0);
            assert!(
                !text.is_null(),
                "embedded NUL text should still expose a buffer"
            );
            let bytes = std::slice::from_raw_parts(text.cast::<u8>(), 4);
            assert_eq!(bytes, b"a\0b\0");
            assert_eq!(sqlite3_column_bytes(stmt, 0), 3);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_callback_preserves_embedded_nul_bytes() {
        unsafe {
            unsafe extern "C" fn capture_bytes_cb(
                parg: *mut c_void,
                _ncols: c_int,
                values: *mut *mut c_char,
                _names: *mut *mut c_char,
            ) -> c_int {
                let out = &mut *parg.cast::<Vec<u8>>();
                let value_ptr = *values;
                let bytes = std::slice::from_raw_parts(value_ptr.cast::<u8>(), 4);
                out.extend_from_slice(bytes);
                SQLITE_OK
            }

            let conn = block_on(Connection::open(":memory:")).unwrap();
            block_on(conn.execute("CREATE TABLE t(v TEXT)")).unwrap();
            block_on(conn.execute_with_params(
                "INSERT INTO t(v) VALUES (?)",
                &[SqliteValue::Text(fsqlite_types::SmallText::from("a\0b"))],
            ))
            .unwrap();
            let mut handle = Sqlite3::new(conn, None);
            let mut captured: Vec<u8> = Vec::new();

            assert_eq!(
                sqlite3_exec(
                    &raw mut handle,
                    c"SELECT v FROM t".as_ptr(),
                    Some(capture_bytes_cb),
                    std::ptr::from_mut(&mut captured).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(captured, b"a\0b\0");
        }
    }

    #[test]
    fn test_exec_names_the_syntax_error_of_a_later_statement() {
        unsafe {
            let db = open_memory();
            // The answers of SQLite 3.54.1.
            for (sql, expected) in [
                (c"SELECT 1; SELECT * FROM", "incomplete input"),
                (c"SELECT 1; SELECT * FORM t", "near \"FORM\": syntax error"),
                (
                    c"SELECT 1; SELECT 1 SELECT 2",
                    "near \"SELECT\": syntax error",
                ),
                (c"SELECT 1; SELECT 'a", "unrecognized token: \"'a\""),
            ] {
                let mut errmsg: *mut c_char = ptr::null_mut();
                assert_eq!(
                    sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), &mut errmsg),
                    SQLITE_ERROR
                );
                assert!(!errmsg.is_null());
                let message = CStr::from_ptr(errmsg).to_string_lossy().into_owned();
                assert_eq!(message, expected, "{sql:?}");
                assert_eq!(last_error(db), (SQLITE_ERROR, expected.to_owned()));
                sqlite3_free(errmsg.cast());
            }
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_complete_answers_as_sqlite_does() {
        // The answers of SQLite 3.54.1.
        for sql in [
            c"/* a */ select 1;",
            c"select 1; -- b\n",
            c"select 1; /* b */",
            c";",
            c";;",
            c"explain query plan create temp trigger x begin a; end;",
            c"end;",
            c"create trigger x; end;",
            c"$;",
            c"create /* c */ trigger x begin a; -- ; \n end ; ",
            c"create temporary trigger ; end;",
            c"select 1; end;",
            c"select #;",
            c"select 'a';",
            c"create table t(trigger);",
            c"create trigger x begin select 1; end; select 2;",
        ] {
            assert_eq!(unsafe { sqlite3_complete(sql.as_ptr()) }, 1, "{sql:?}");
        }
        for sql in [
            c"select 1; -- b",
            c"select 1; /* b",
            c"",
            c" ",
            c"-- x",
            c"/* c */",
            c"create trigger a; end end;",
            c"select [a; b",
            c"select \"a;",
            c"select 'a;",
            c"explain create trigger ;",
            c"create trigger x begin select 1; end; select 2",
        ] {
            assert_eq!(unsafe { sqlite3_complete(sql.as_ptr()) }, 0, "{sql:?}");
        }
    }

    /// The text of `db`'s last error with its extended code.
    unsafe fn last_error(db: *mut Sqlite3) -> (c_int, String) {
        let message = CStr::from_ptr(sqlite3_errmsg(db)).to_string_lossy();
        (sqlite3_extended_errcode(db), message.into_owned())
    }

    unsafe fn run(db: *mut Sqlite3, sql: &CStr) -> c_int {
        sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
    }

    #[test]
    fn test_failed_open_returns_a_handle_with_the_error() {
        let folder = tempfile::TempDir::new().unwrap();
        let missing = folder.path().join("no-such-folder/x.db");
        let missing = CString::new(missing.to_str().unwrap()).unwrap();
        let folder_name = CString::new(folder.path().to_str().unwrap()).unwrap();
        let file = |name: &str, bytes: &[u8]| {
            let path = folder.path().join(name);
            std::fs::write(&path, bytes).unwrap();
            CString::new(path.to_str().unwrap()).unwrap()
        };
        let short = file("short", b"abc");
        let text = file("text", &b"only a text file\n".repeat(40));
        let read_write = SQLITE_OPEN_READWRITE;
        let create = read_write | SQLITE_OPEN_CREATE;
        let (cannot_open, no_database) = ("unable to open database file", "file is not a database");
        unsafe {
            for (name, flags, vfs, code, message) in [
                (
                    missing.as_c_str(),
                    read_write,
                    ptr::null(),
                    SQLITE_CANTOPEN,
                    cannot_open,
                ),
                (
                    missing.as_c_str(),
                    create,
                    ptr::null(),
                    SQLITE_CANTOPEN,
                    cannot_open,
                ),
                (
                    folder_name.as_c_str(),
                    create,
                    ptr::null(),
                    SQLITE_CANTOPEN,
                    cannot_open,
                ),
                (
                    short.as_c_str(),
                    create,
                    ptr::null(),
                    SQLITE_NOTADB,
                    no_database,
                ),
                (
                    text.as_c_str(),
                    create,
                    ptr::null(),
                    SQLITE_NOTADB,
                    no_database,
                ),
                (
                    text.as_c_str(),
                    SQLITE_OPEN_READONLY,
                    ptr::null(),
                    SQLITE_NOTADB,
                    no_database,
                ),
                (
                    c":memory:",
                    0,
                    ptr::null(),
                    SQLITE_MISUSE,
                    "bad parameter or other API misuse",
                ),
                (
                    c":memory:",
                    read_write,
                    c"nosuchvfs".as_ptr(),
                    SQLITE_ERROR,
                    "no such vfs: nosuchvfs",
                ),
            ] {
                let mut db = ptr::null_mut();
                assert_eq!(
                    sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, vfs),
                    code
                );
                assert!(!db.is_null());
                assert_eq!(last_error(db), (code, message.to_owned()));
                assert_eq!(run(db, c"SELECT 1"), SQLITE_MISUSE);
                assert_eq!(sqlite3_get_autocommit(db), 1);
                assert_eq!(sqlite3_changes(db), 0);
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
    }

    #[test]
    fn test_open_flags_choose_access() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("flags.db");
        let name = CString::new(path.to_str().unwrap()).unwrap();
        unsafe {
            let open = |flags| {
                let mut db = ptr::null_mut();
                let rc = sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, ptr::null());
                (rc, db)
            };
            let (rc, db) = open(SQLITE_OPEN_READWRITE);
            assert_eq!(rc, SQLITE_CANTOPEN, "without CREATE the file must exist");
            sqlite3_close(db);
            assert!(!path.exists());

            let (rc, db) = open(SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXRESCODE);
            assert_eq!(rc, SQLITE_OK);
            assert_eq!(run(db, c"CREATE TABLE t(a UNIQUE)"), SQLITE_OK);
            assert_eq!(run(db, c"INSERT INTO t VALUES (1), (1)"), 2067);
            assert_eq!(sqlite3_errcode(db), 2067);
            assert_eq!(sqlite3_extended_result_codes(db, 0), SQLITE_OK);
            assert_eq!(run(db, c"INSERT INTO t VALUES (1), (1)"), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_errcode(db), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_extended_errcode(db), 2067);
            assert_eq!(sqlite3_close(db), SQLITE_OK);

            let (rc, db) = open(SQLITE_OPEN_READONLY);
            assert_eq!(rc, SQLITE_OK);
            assert_eq!(run(db, c"SELECT * FROM t"), SQLITE_OK);
            assert_eq!(run(db, c"INSERT INTO t VALUES (2)"), SQLITE_READONLY);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    /// The flags mean the same for the private databases `""` and `:memory:`,
    /// which are always there, and for what gets attached to them.
    #[test]
    fn test_open_flags_of_private_databases() {
        let folder = tempfile::TempDir::new().unwrap();
        let other = folder.path().join("other.db");
        let attach_uri = CString::new(format!("ATTACH 'file:{}' AS u", other.display())).unwrap();
        let attach_path = CString::new(format!("ATTACH '{}' AS p", other.display())).unwrap();
        let create = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
        unsafe {
            let open = |name: &CStr, flags| {
                let mut db = ptr::null_mut();
                let rc = sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, ptr::null());
                assert_eq!(rc, SQLITE_OK, "{name:?} {flags:#x}");
                db
            };
            let db = open(&CString::new(other.to_str().unwrap()).unwrap(), create);
            assert_eq!(run(db, c"CREATE TABLE t(a)"), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);

            for name in [c"", c":memory:"] {
                for access in [SQLITE_OPEN_READONLY, SQLITE_OPEN_READWRITE, create] {
                    let writes = if access == SQLITE_OPEN_READONLY {
                        SQLITE_READONLY
                    } else {
                        SQLITE_OK
                    };
                    let db = open(name, access);
                    assert_eq!(run(db, c"CREATE TABLE x(a)"), writes);
                    assert_eq!(run(db, c"PRAGMA user_version = 3"), writes);
                    assert_eq!(run(db, c"CREATE TEMP TABLE y(a)"), SQLITE_OK);
                    assert_eq!(run(db, c"INSERT INTO y VALUES (1), (2)"), SQLITE_OK);
                    assert_eq!(run(db, c"DELETE FROM y WHERE a = 1"), SQLITE_OK);
                    assert_eq!(run(db, c"BEGIN IMMEDIATE; COMMIT"), SQLITE_OK);
                    assert_eq!(run(db, &attach_uri), SQLITE_CANTOPEN, "not a URI");
                    assert_eq!(run(db, &attach_path), SQLITE_OK);
                    assert_eq!(run(db, c"INSERT INTO p.t VALUES (1)"), writes);
                    assert_eq!(run(db, c"INSERT INTO nosuch.t VALUES (1)"), SQLITE_ERROR);
                    let missing = "no such table: nosuch.t".to_owned();
                    assert_eq!(last_error(db), (SQLITE_ERROR, missing));
                    assert_eq!(sqlite3_close(db), SQLITE_OK);

                    let db = open(name, access | SQLITE_OPEN_URI);
                    assert_eq!(run(db, &attach_uri), SQLITE_OK);
                    assert_eq!(run(db, c"INSERT INTO u.t VALUES (1)"), writes);
                    assert_eq!(sqlite3_close(db), SQLITE_OK);
                }
            }
        }
    }

    /// With `SQLITE_OPEN_MEMORY` a name makes no file, that of an attached
    /// database included.
    #[test]
    fn test_open_flag_memory_leaves_files_alone() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("named.db");
        let name = CString::new(path.to_str().unwrap()).unwrap();
        let attach = folder.path().join("attached.db");
        let attach = CString::new(format!("ATTACH '{}' AS a", attach.display())).unwrap();
        let flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY;
        unsafe {
            for name in [name.as_c_str(), c""] {
                let mut db = ptr::null_mut();
                let rc = sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, ptr::null());
                assert_eq!(rc, SQLITE_OK, "{name:?}");
                assert_eq!(run(db, c"CREATE TABLE t(a)"), SQLITE_OK);
                assert_eq!(run(db, &attach), SQLITE_OK);
                assert_eq!(run(db, c"CREATE TABLE a.t(a)"), SQLITE_OK);
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
        assert_eq!(std::fs::read_dir(folder.path()).unwrap().count(), 0);
    }

    /// With `SQLITE_OPEN_NOFOLLOW` a database is not opened through a symbolic
    /// link, and without it is.
    #[cfg(unix)]
    #[test]
    fn test_open_flag_nofollow_refuses_a_link() {
        const SQLITE_CANTOPEN_SYMLINK: c_int = 1550;
        let folder = tempfile::TempDir::new().unwrap();
        // The folder for temporary files may itself be behind a link.
        let folder = folder.path().canonicalize().unwrap();
        let (file, link) = (folder.join("file.db"), folder.join("link.db"));
        std::os::unix::fs::symlink(&file, &link).unwrap();
        let text = |path: &std::path::Path| CString::new(path.to_str().unwrap()).unwrap();
        let (file, link) = (text(&file), text(&link));
        let create = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
        unsafe {
            for (name, flags, expected) in [
                (&file, create | SQLITE_OPEN_NOFOLLOW, SQLITE_OK),
                (&link, create, SQLITE_OK),
                (&link, create | SQLITE_OPEN_NOFOLLOW, SQLITE_CANTOPEN),
            ] {
                let mut db = ptr::null_mut();
                let rc = sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, ptr::null());
                assert_eq!(rc, expected, "{name:?} {flags:#x}");
                if expected == SQLITE_OK {
                    assert_eq!(run(db, c"CREATE TABLE IF NOT EXISTS t(a)"), SQLITE_OK);
                } else {
                    assert_eq!(sqlite3_extended_errcode(db), SQLITE_CANTOPEN_SYMLINK);
                }
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }
        }
    }

    #[test]
    fn test_statement_information() {
        unsafe {
            let db = open_memory();
            let table = c"CREATE TABLE t(a INT, b VARCHAR(10), c);
                          INSERT INTO t VALUES (1, 'x', 3), (2, 'y', 4)";
            assert_eq!(run(db, table), SQLITE_OK);
            let sql = "SELECT a, b, c, a + 1, rowid, t.b AS z, (SELECT b FROM t), max(a) FROM t";
            let stmt = prepare(db, sql);
            let decltypes: Vec<Option<&str>> = (0..=sqlite3_column_count(stmt))
                .map(|column| {
                    let decltype = sqlite3_column_decltype(stmt, column);
                    (!decltype.is_null()).then(|| CStr::from_ptr(decltype).to_str().unwrap())
                })
                .collect();
            let text = Some("VARCHAR(10)");
            assert_eq!(
                decltypes,
                [
                    Some("INT"),
                    text,
                    None,
                    None,
                    Some("INTEGER"),
                    text,
                    text,
                    None,
                    None
                ]
            );
            assert_eq!(sqlite3_db_handle(stmt), db);
            assert_eq!(CStr::from_ptr(sqlite3_sql(stmt)).to_str(), Ok(sql));
            let state = || (sqlite3_data_count(stmt), sqlite3_stmt_busy(stmt));
            assert_eq!(state(), (0, 0));
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(state(), (8, 1));
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(state(), (0, 0));
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);

            for (sql, read_only, explain) in [
                (c"BEGIN", 1, 0),
                (c"BEGIN IMMEDIATE", 0, 0),
                (c"COMMIT", 1, 0),
                (c"SAVEPOINT x", 1, 0),
                (c"INSERT INTO t VALUES (1, 2, 3)", 0, 0),
                (c"INSERT INTO t VALUES (1, 2, 3) RETURNING a", 0, 0),
                (c"EXPLAIN INSERT INTO t VALUES (1, 2, 3)", 0, 1),
                (c"EXPLAIN QUERY PLAN SELECT * FROM t", 1, 2),
                (c"PRAGMA user_version", 1, 0),
                (c"PRAGMA user_version = 3", 0, 0),
                (c"PRAGMA journal_mode", 0, 0),
                (c"PRAGMA foreign_keys = 1", 1, 0),
                (c"VACUUM", 0, 0),
                (c"ATTACH ':memory:' AS z", 1, 0),
                (c"CREATE TABLE IF NOT EXISTS t(a)", 0, 0),
                (c"WITH x AS (SELECT 1) SELECT * FROM x", 1, 0),
                (c"VALUES (1)", 1, 0),
            ] {
                let stmt = prepare(db, sql.to_str().unwrap());
                assert_eq!(sqlite3_stmt_readonly(stmt), read_only, "{sql:?}");
                assert_eq!(sqlite3_stmt_isexplain(stmt), explain, "{sql:?}");
                sqlite3_finalize(stmt);
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_trace_reports_expanded_statements_rows_and_profiles() {
        unsafe extern "C" fn record(
            event: c_uint,
            context: *mut c_void,
            subject: *mut c_void,
            detail: *mut c_void,
        ) -> c_int {
            let events = &mut *context.cast::<Vec<String>>();
            events.push(match event {
                SQLITE_TRACE_STMT => {
                    let expanded = sqlite3_expanded_sql(subject.cast());
                    let text = CStr::from_ptr(expanded).to_str().unwrap().to_owned();
                    sqlite3_free(expanded.cast());
                    format!(
                        "{} => {text}",
                        CStr::from_ptr(detail.cast()).to_str().unwrap()
                    )
                }
                SQLITE_TRACE_ROW => "row".to_owned(),
                SQLITE_TRACE_PROFILE => {
                    assert!(*detail.cast::<i64>() >= 0);
                    "profile".to_owned()
                }
                _ => "close".to_owned(),
            });
            0
        }

        unsafe {
            let db = open_memory();
            let mut events: Vec<String> = Vec::new();
            let context = std::ptr::from_mut(&mut events).cast();
            assert_eq!(sqlite3_trace_v2(db, 0xf, Some(record), context), SQLITE_OK);
            let stmt = prepare(db, "SELECT ?1, :n, @t, $b, ?1, '?', ?9 -- ?");
            sqlite3_bind_double(stmt, 1, 0.1);
            sqlite3_bind_text(stmt, 2, c"it's".as_ptr(), -1, None);
            sqlite3_bind_int64(stmt, 3, -5);
            sqlite3_bind_blob(stmt, 4, [0_u8, 0xff].as_ptr().cast(), 2, None);
            sqlite3_bind_zeroblob(stmt, 9, 3);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(
                (*context.cast::<Vec<String>>()).as_slice(),
                [
                    "SELECT ?1, :n, @t, $b, ?1, '?', ?9 -- ? => \
                     SELECT 0.1, 'it''s', -5, x'00ff', 0.1, '?', zeroblob(3) -- ?",
                    "row",
                    "profile"
                ]
            );
            sqlite3_finalize(stmt);

            (*context.cast::<Vec<String>>()).clear();
            assert_eq!(run(db, c"SELECT 1; SELECT 2"), SQLITE_OK);
            // A null callback or an empty mask turns tracing off.
            assert_eq!(sqlite3_trace_v2(db, 0xf, None, context), SQLITE_OK);
            assert_eq!(run(db, c"SELECT 3"), SQLITE_OK);
            let only_close = SQLITE_TRACE_CLOSE;
            assert_eq!(
                sqlite3_trace_v2(db, only_close, Some(record), context),
                SQLITE_OK
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
            assert_eq!(
                (*context.cast::<Vec<String>>()).as_slice(),
                [
                    "SELECT 1; => SELECT 1;",
                    "row",
                    "profile",
                    "SELECT 2 => SELECT 2",
                    "row",
                    "profile",
                    "close"
                ]
            );
        }
    }

    #[test]
    fn test_close_v2_waits_for_the_last_statement() {
        unsafe {
            let db = open_memory();
            let stmt = prepare(db, "SELECT 1");
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);
            assert_eq!(
                last_error(db).1,
                "unable to close due to unfinalized statements or unfinished backups"
            );
            assert_eq!(sqlite3_close_v2(db), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            let mut late = ptr::null_mut();
            let sql = c"SELECT 2".as_ptr();
            let rc = sqlite3_prepare_v2(db, sql, -1, &raw mut late, ptr::null_mut());
            assert_eq!(rc, SQLITE_MISUSE);
            assert!(late.is_null());
            // Frees the connection as well.
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
        }
    }

    /// `SQLITE_CHECKPOINT_NOOP` counts the frames and copies none.
    #[test]
    fn test_a_noop_checkpoint_only_counts() {
        let folder = tempfile::TempDir::new().unwrap();
        let name = CString::new(folder.path().join("noop.db").to_str().unwrap()).unwrap();
        unsafe {
            let mut db = ptr::null_mut();
            assert_eq!(sqlite3_open(name.as_ptr(), &raw mut db), SQLITE_OK);
            let checkpoint = |mode: c_int| {
                let (mut frames, mut copied) = (7, 7);
                let (to_frames, to_copied) = (&raw mut frames, &raw mut copied);
                let rc = sqlite3_wal_checkpoint_v2(db, ptr::null(), mode, to_frames, to_copied);
                (rc, frames, copied)
            };
            let sql = c"PRAGMA journal_mode = DELETE; CREATE TABLE t(a)";
            assert_eq!(run(db, sql), SQLITE_OK);
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_NOOP), (SQLITE_OK, -1, -1));
            let sql = c"PRAGMA journal_mode = WAL; INSERT INTO t VALUES (1)";
            assert_eq!(run(db, sql), SQLITE_OK);
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_NOOP), (SQLITE_OK, 1, 0));
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_PASSIVE), (SQLITE_OK, 1, 1));
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_NOOP), (SQLITE_OK, 1, 1));
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_TRUNCATE), (SQLITE_OK, 0, 0));
            assert_eq!(checkpoint(SQLITE_CHECKPOINT_NOOP), (SQLITE_OK, 0, 0));
            assert_eq!(checkpoint(-2), (SQLITE_MISUSE, -1, -1));
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    /// Programs delete a database file and make a new one of the same name
    /// after a close that cursors of theirs still keep from finishing.
    #[test]
    fn test_close_v2_lets_go_of_the_files_at_once() {
        let folder = tempfile::TempDir::new().unwrap();
        let path = folder.path().join("again.db");
        let name = CString::new(path.to_str().unwrap()).unwrap();
        unsafe {
            let open = || {
                let mut db = ptr::null_mut();
                assert_eq!(sqlite3_open(name.as_ptr(), &raw mut db), SQLITE_OK);
                db
            };
            let db = open();
            let sql = c"CREATE TABLE t(a); INSERT INTO t VALUES (1), (2);
                BEGIN; INSERT INTO t VALUES (3)";
            assert_eq!(run(db, sql), SQLITE_OK);
            let rows = prepare(db, "SELECT a FROM t");
            let idle = prepare(db, "SELECT a FROM t");
            assert_eq!(sqlite3_step(rows), SQLITE_ROW);
            assert_eq!(sqlite3_close_v2(db), SQLITE_OK);

            // A statement keeps the rows it has, and does not run again.
            assert_eq!(sqlite3_step(rows), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(rows, 0), 2);
            assert_eq!(sqlite3_step(idle), SQLITE_MISUSE);

            // The open transaction was rolled back.
            let peer = open();
            assert_eq!(schema_query_int(peer, "SELECT count(*) FROM t"), 2);
            assert_eq!(sqlite3_close(peer), SQLITE_OK);

            std::fs::remove_file(&path).unwrap();
            let new = open();
            assert_eq!(run(new, c"CREATE TABLE fresh(a)"), SQLITE_OK);
            sqlite3_finalize(idle);
            assert_eq!(sqlite3_finalize(rows), SQLITE_OK);
            assert_eq!(run(new, c"INSERT INTO fresh VALUES (1)"), SQLITE_OK);
            assert_eq!(schema_query_int(new, "SELECT count(*) FROM fresh"), 1);
            assert_eq!(sqlite3_close(new), SQLITE_OK);
        }
    }

    #[test]
    fn test_connections_share_a_named_memory_database() {
        let shared = c"file:capi_shared?mode=memory&cache=shared";
        let named = c"file:capi_shared?mode=memory";
        unsafe {
            let open = |name: &CStr, cache| {
                let mut db = ptr::null_mut();
                let flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI | cache;
                let rc = sqlite3_open_v2(name.as_ptr(), &raw mut db, flags, ptr::null());
                assert_eq!(rc, SQLITE_OK);
                db
            };
            let tables = |db| schema_query_int(db, "SELECT count(*) FROM sqlite_master");
            let first = open(shared, 0);
            assert_eq!(run(first, c"CREATE TABLE t(a)"), SQLITE_OK);
            assert_eq!(run(first, c"INSERT INTO t VALUES (1)"), SQLITE_OK);
            for (name, cache, expected) in [
                (shared, 0, 1),
                (shared, SQLITE_OPEN_PRIVATECACHE, 1),
                (named, SQLITE_OPEN_SHAREDCACHE, 1),
                (named, 0, 0),
                (named, SQLITE_OPEN_SHAREDCACHE | SQLITE_OPEN_PRIVATECACHE, 0),
            ] {
                let db = open(name, cache);
                assert_eq!(tables(db), expected, "{name:?}, {cache:#x}");
                assert_eq!(sqlite3_close(db), SQLITE_OK);
            }

            // It is there while a statement of its last connection is.
            let rows = prepare(first, "SELECT a FROM t");
            assert_eq!(sqlite3_close_v2(first), SQLITE_OK);
            let next = open(shared, 0);
            assert_eq!(tables(next), 1);
            assert_eq!(sqlite3_finalize(rows), SQLITE_OK);
            assert_eq!(sqlite3_close(next), SQLITE_OK);
            let empty = open(shared, 0);
            assert_eq!(tables(empty), 0);
            assert_eq!(sqlite3_close(empty), SQLITE_OK);
        }
    }

    #[test]
    fn test_next_stmt_lists_the_newest_first() {
        unsafe {
            let db = open_memory();
            let list = || {
                let next = |stmt| sqlite3_next_stmt(db, stmt);
                let first = next(ptr::null_mut());
                std::iter::successors(Some(first), |stmt| Some(next(*stmt)))
                    .take_while(|stmt| !stmt.is_null())
                    .collect::<Vec<_>>()
            };
            let none: [*mut Sqlite3Stmt; 0] = [];
            assert_eq!(list(), none);
            let [a, b, c] = ["SELECT 1", "SELECT 2", "SELECT 3"].map(|sql| prepare(db, sql));
            assert_eq!(list(), [c, b, a]);
            assert_eq!(sqlite3_finalize(b), SQLITE_OK);
            assert_eq!(list(), [c, a]);
            assert_eq!(sqlite3_finalize(c), SQLITE_OK);
            assert_eq!(list(), [a]);
            assert_eq!(sqlite3_finalize(a), SQLITE_OK);
            assert_eq!(list(), none);
            assert!(sqlite3_next_stmt(ptr::null_mut(), ptr::null_mut()).is_null());
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_limits_are_clamped_and_enforced() {
        unsafe {
            let db = open_memory();
            let current = |category| sqlite3_limit(db, category, -1);
            assert_eq!(current(-1), -1);
            assert_eq!(current(shared::ENGINE_LIMITS.len() as c_int), -1);
            assert_eq!(
                sqlite3_limit(db, SQLITE_LIMIT_SQL_LENGTH, 20),
                1_000_000_000
            );
            assert_eq!(current(SQLITE_LIMIT_SQL_LENGTH), 20);
            assert_eq!(run(db, c"SELECT 11111111111111111111"), SQLITE_TOOBIG);
            assert_eq!(run(db, c"SELECT 1; SELECT 2; SELECT 3"), SQLITE_OK);
            assert_eq!(sqlite3_limit(db, SQLITE_LIMIT_SQL_LENGTH, c_int::MAX), 20);
            assert_eq!(current(SQLITE_LIMIT_SQL_LENGTH), 1_000_000_000);

            sqlite3_limit(db, SQLITE_LIMIT_VARIABLE_NUMBER, 2);
            assert_eq!(run(db, c"SELECT ?, ?"), SQLITE_OK);
            assert_eq!(run(db, c"SELECT ?, ?, ?"), SQLITE_ERROR);
            assert_eq!(last_error(db).1, "too many SQL variables");
            assert_eq!(run(db, c"SELECT ?3"), SQLITE_ERROR);
            assert_eq!(
                last_error(db).1,
                "variable number must be between ?1 and ?2"
            );

            sqlite3_limit(db, SQLITE_LIMIT_LENGTH, 1);
            assert_eq!(current(SQLITE_LIMIT_LENGTH), 30);
            let stmt = prepare(db, "SELECT ?");
            let text = CString::new("x".repeat(31)).unwrap();
            let bind = |length| sqlite3_bind_text(stmt, 1, text.as_ptr(), length, None);
            assert_eq!(bind(31), SQLITE_TOOBIG);
            assert_eq!(bind(30), SQLITE_OK);
            sqlite3_finalize(stmt);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_db_config_switches_what_the_engine_has() {
        unsafe {
            let db = open_memory();
            let mut state: c_int = -7;
            let state = &raw mut state;
            for (option, expected) in [
                (SQLITE_DBCONFIG_ENABLE_FKEY, 0),
                (SQLITE_DBCONFIG_ENABLE_TRIGGER, 1),
                (SQLITE_DBCONFIG_WRITABLE_SCHEMA, 0),
                (SQLITE_DBCONFIG_DQS_DML, 1),
                (SQLITE_DBCONFIG_TRUSTED_SCHEMA, 1),
                (SQLITE_DBCONFIG_FP_DIGITS, 17),
            ] {
                assert_eq!(sqlite3_db_config(db, option, -1 as c_int, state), SQLITE_OK);
                assert_eq!(*state, expected, "option {option}");
            }
            let foreign_keys = SQLITE_DBCONFIG_ENABLE_FKEY;
            assert_eq!(
                sqlite3_db_config(db, foreign_keys, 1 as c_int, state),
                SQLITE_OK
            );
            assert_eq!(*state, 1);
            let stmt = prepare(db, "PRAGMA foreign_keys");
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(stmt, 0), 1);
            sqlite3_finalize(stmt);

            // Strings in double quotes: one switch for queries and changes, one
            // for new tables and indexes. A statement prepared before goes by
            // what is allowed when it runs.
            assert_eq!(run(db, c"CREATE TABLE t(x)"), SQLITE_OK);
            assert_eq!(run(db, c"INSERT INTO t VALUES ('a')"), SQLITE_OK);
            let held = prepare(db, "SELECT \"nope\" FROM t");
            assert_eq!(sqlite3_step(held), SQLITE_ROW);
            assert_eq!(sqlite3_reset(held), SQLITE_OK);
            let query = c"SELECT x FROM t WHERE x = \"nope\"";
            let table = c"CREATE TABLE checked(x CHECK (x <> \"nope\"))";
            let column = c"ALTER TABLE t ADD COLUMN y CHECK (y <> \"nope\")";
            let refused =
                "no such column: \"nope\" - should this be a string literal in single-quotes?";
            let (dml, ddl) = (SQLITE_DBCONFIG_DQS_DML, SQLITE_DBCONFIG_DQS_DDL);
            assert_eq!(sqlite3_db_config(db, dml, 0 as c_int, state), SQLITE_OK);
            assert_eq!(*state, 0);
            assert_eq!(sqlite3_db_config(db, ddl, -1 as c_int, state), SQLITE_OK);
            assert_eq!(*state, 1);
            assert_eq!(run(db, query), SQLITE_ERROR);
            assert_eq!(last_error(db).1, refused);
            assert_eq!(sqlite3_step(held), SQLITE_ERROR);
            assert_eq!(last_error(db).1, refused);
            assert_eq!(sqlite3_finalize(held), SQLITE_ERROR);
            assert_eq!(sqlite3_db_config(db, ddl, 0 as c_int, state), SQLITE_OK);
            assert_eq!(*state, 0);
            assert_eq!(sqlite3_db_config(db, dml, 5 as c_int, state), SQLITE_OK);
            assert_eq!(*state, 1);
            assert_eq!(run(db, query), SQLITE_OK);
            assert_eq!(run(db, table), SQLITE_ERROR);
            assert_eq!(last_error(db).1, refused);
            assert_eq!(run(db, column), SQLITE_OK);
            assert_eq!(sqlite3_db_config(db, ddl, 1 as c_int, state), SQLITE_OK);
            assert_eq!(run(db, table), SQLITE_OK);

            // Triggers cannot be switched off, so asking for that must fail.
            let triggers = SQLITE_DBCONFIG_ENABLE_TRIGGER;
            *state = -7;
            let null = ptr::null_mut::<c_int>();
            assert_eq!(sqlite3_db_config(db, triggers, 1 as c_int, null), SQLITE_OK);
            assert_eq!(
                sqlite3_db_config(db, triggers, 0 as c_int, state),
                SQLITE_ERROR
            );
            assert_eq!(*state, -7);
            assert_eq!(sqlite3_db_config(db, 1999, 1 as c_int, state), SQLITE_ERROR);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_authorizer_is_asked_and_obeyed() {
        type Asked = (c_int, Vec<(c_int, [Option<String>; 4])>);

        /// Answers what it is told to about column `b`, and allows the rest.
        unsafe extern "C" fn authorizer(
            context: *mut c_void,
            action: c_int,
            first: *const c_char,
            second: *const c_char,
            database: *const c_char,
            trigger_or_view: *const c_char,
        ) -> c_int {
            let texts = [first, second, database, trigger_or_view].map(|text| {
                (!text.is_null()).then(|| CStr::from_ptr(text).to_str().unwrap().to_owned())
            });
            let (answer, asked) = &mut *context.cast::<Asked>();
            let is_b = texts[1].as_deref() == Some("b");
            asked.push((action, texts));
            if is_b { *answer } else { SQLITE_OK }
        }

        unsafe {
            let db = open_memory();
            let exec = |sql: &CStr| assert_eq!(run(db, sql), SQLITE_OK, "{:?}", last_error(db));
            exec(c"CREATE TABLE t(a, b); INSERT INTO t VALUES (1, 2)");
            exec(c"CREATE VIEW v AS SELECT b FROM t");
            let before = prepare(db, "SELECT a, b FROM t");
            let mut asked: Asked = (SQLITE_OK, Vec::new());
            let context = (&raw mut asked).cast::<c_void>();
            assert_eq!(
                sqlite3_set_authorizer(db, Some(authorizer), context),
                SQLITE_OK
            );

            // A statement prepared earlier is asked about when it runs.
            (*context.cast::<Asked>()).0 = SQLITE_IGNORE;
            assert_eq!(sqlite3_step(before), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(before, 0), 1);
            assert_eq!(sqlite3_column_type(before, 1), SQLITE_NULL);
            assert_eq!(sqlite3_finalize(before), SQLITE_OK);
            let text = |text: &str| Some(text.to_owned());
            let main = || text("main");
            assert_eq!(
                std::mem::take(&mut (*context.cast::<Asked>()).1),
                [
                    (21, [None, None, None, None]),
                    (20, [text("t"), text("a"), main(), None]),
                    (20, [text("t"), text("b"), main(), None]),
                ]
            );

            // An ignored column keeps its value, and the others change.
            exec(c"UPDATE t SET a = 7, b = 8");
            assert_eq!(
                std::mem::take(&mut (*context.cast::<Asked>()).1),
                [
                    (SQLITE_UPDATE, [text("t"), text("a"), main(), None]),
                    (SQLITE_UPDATE, [text("t"), text("b"), main(), None]),
                ]
            );

            for (answer, code, message) in [
                (SQLITE_DENY, SQLITE_AUTH, "access to t.b is prohibited"),
                (77, SQLITE_ERROR, "authorizer malfunction"),
            ] {
                (*context.cast::<Asked>()).0 = answer;
                let mut stmt = ptr::null_mut();
                let sql = c"SELECT b FROM v".as_ptr();
                let rc = sqlite3_prepare_v2(db, sql, -1, &raw mut stmt, ptr::null_mut());
                assert_eq!(rc, code, "{answer}");
                assert!(stmt.is_null());
                assert_eq!(last_error(db), (code, message.to_owned()));
                assert!(
                    std::mem::take(&mut (*context.cast::<Asked>()).1)
                        .contains(&(20, [text("t"), text("b"), main(), text("v")]))
                );
            }

            // Taken away, it is not asked again, and all columns are there.
            assert_eq!(sqlite3_set_authorizer(db, None, ptr::null_mut()), SQLITE_OK);
            let after = prepare(db, "SELECT a, v.b FROM v, t");
            assert_eq!(sqlite3_step(after), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(after, 0), 7);
            assert_eq!(sqlite3_column_int(after, 1), 2);
            assert_eq!(sqlite3_finalize(after), SQLITE_OK);
            assert_eq!((*context.cast::<Asked>()).1, []);
            assert_eq!(
                sqlite3_set_authorizer(ptr::null_mut(), None, ptr::null_mut()),
                SQLITE_MISUSE
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_unsupported_requests_are_refused() {
        unsafe {
            let db = open_memory();
            assert_eq!(sqlite3_enable_load_extension(db, 0), SQLITE_OK);
            assert_eq!(sqlite3_enable_load_extension(db, 1), SQLITE_ERROR);
            let mut message = ptr::null_mut();
            let file = c"extension.so".as_ptr();
            let rc = sqlite3_load_extension(db, file, ptr::null(), &raw mut message);
            assert_eq!(rc, SQLITE_ERROR);
            assert_eq!(
                CStr::from_ptr(message),
                c"loading extensions is not supported"
            );
            sqlite3_free(message.cast());

            let sql = c"SELECT 1".as_ptr();
            for (flags, expected) in [
                (0, SQLITE_OK),
                (SQLITE_PREPARE_NO_VTAB, SQLITE_MISUSE),
                (SQLITE_PREPARE_FROM_DDL, SQLITE_MISUSE),
                (0x01 | 0x10, SQLITE_OK), // PERSISTENT and DONT_LOG
            ] {
                let mut stmt = ptr::null_mut();
                let rc = sqlite3_prepare_v3(db, sql, -1, flags, &raw mut stmt, ptr::null_mut());
                assert_eq!((rc, stmt.is_null()), (expected, expected != SQLITE_OK));
                assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_update_hook_and_its_contexts() {
        type Told = Vec<(c_int, String, String, i64)>;

        unsafe extern "C" fn note(
            told: *mut c_void,
            action: c_int,
            database: *const c_char,
            table: *const c_char,
            rowid: i64,
        ) {
            let name = |text| CStr::from_ptr(text).to_str().unwrap().to_owned();
            let row = (action, name(database), name(table), rowid);
            (*told.cast::<Told>()).push(row);
        }

        unsafe {
            let db = open_memory();
            let exec = |sql: &CStr| assert_eq!(run(db, sql), SQLITE_OK, "{:?}", last_error(db));
            exec(c"CREATE TABLE t(a); CREATE TEMP TABLE u(a)");
            let (mut first, mut second) = (Told::new(), Told::new());
            let contexts = [
                (&raw mut first).cast::<c_void>(),
                (&raw mut second).cast::<c_void>(),
            ];
            assert!(sqlite3_update_hook(db, Some(note), contexts[0]).is_null());
            exec(c"INSERT INTO t VALUES (1), (2); INSERT INTO u VALUES (1)");
            assert_eq!(
                sqlite3_update_hook(db, Some(note), contexts[1]),
                contexts[0]
            );
            exec(c"UPDATE t SET a = 3 WHERE a = 2; DELETE FROM t WHERE a = 1");
            assert_eq!(sqlite3_update_hook(db, None, ptr::null_mut()), contexts[1]);
            exec(c"INSERT INTO t VALUES (4)");
            assert!(sqlite3_update_hook(db, None, ptr::null_mut()).is_null());
            assert!(sqlite3_update_hook(ptr::null_mut(), None, contexts[0]).is_null());

            let row = |action, database: &str, table: &str, rowid| {
                (action, database.to_owned(), table.to_owned(), rowid)
            };
            assert_eq!(
                first,
                [
                    row(SQLITE_INSERT, "main", "t", 1),
                    row(SQLITE_INSERT, "main", "t", 2),
                    row(SQLITE_INSERT, "temp", "u", 1),
                ]
            );
            assert_eq!(
                second,
                [
                    row(SQLITE_UPDATE, "main", "t", 2),
                    row(SQLITE_DELETE, "main", "t", 1),
                ]
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_commit_and_rollback_hook_and_their_contexts() {
        /// `context` counts the calls down; the last one refuses the commit.
        unsafe extern "C" fn refuse_at_zero(context: *mut c_void) -> c_int {
            let left = &mut *context.cast::<c_int>();
            *left -= 1;
            c_int::from(*left == 0)
        }
        unsafe extern "C" fn count(context: *mut c_void) {
            *context.cast::<c_int>() += 1;
        }
        const REFUSED: c_int = 531;

        unsafe {
            let db = open_memory();
            assert_eq!(run(db, c"CREATE TABLE t(a)"), SQLITE_OK);
            let (mut commits_left, mut rollbacks): (c_int, c_int) = (3, 0);
            let commits = (&raw mut commits_left).cast::<c_void>();
            let rolled_back = (&raw mut rollbacks).cast::<c_void>();
            assert!(sqlite3_commit_hook(db, Some(refuse_at_zero), commits).is_null());
            assert!(sqlite3_rollback_hook(db, Some(count), rolled_back).is_null());

            assert_eq!(run(db, c"INSERT INTO t VALUES (1)"), SQLITE_OK);
            assert_eq!(run(db, c"SELECT * FROM t"), SQLITE_OK);
            assert_eq!(
                run(db, c"BEGIN; INSERT INTO t VALUES (2); COMMIT"),
                SQLITE_OK
            );
            let calls = || (*commits.cast::<c_int>(), *rolled_back.cast::<c_int>());
            assert_eq!(calls(), (1, 0));
            // The two rows of the refused statement are gone, see below.
            assert_eq!(run(db, c"INSERT INTO t VALUES (3), (4)"), SQLITE_CONSTRAINT);
            assert_eq!(last_error(db), (REFUSED, "constraint failed".to_owned()));
            assert_eq!(calls(), (0, 1));
            assert_eq!(sqlite3_get_autocommit(db), 1);

            assert_eq!(sqlite3_commit_hook(db, None, ptr::null_mut()), commits);
            assert!(sqlite3_commit_hook(db, None, ptr::null_mut()).is_null());
            assert_eq!(
                run(db, c"INSERT INTO t SELECT count(*) + 10 FROM t"),
                SQLITE_OK
            );
            assert_eq!(run(db, c"CREATE UNIQUE INDEX i ON t(a)"), SQLITE_OK);
            assert_eq!(run(db, c"INSERT INTO t VALUES (12)"), SQLITE_CONSTRAINT);
            assert_eq!(*rolled_back.cast::<c_int>(), 2);
            assert_eq!(
                sqlite3_rollback_hook(db, None, ptr::null_mut()),
                rolled_back
            );
            assert_eq!(run(db, c"BEGIN; ROLLBACK"), SQLITE_OK);
            assert_eq!(*rolled_back.cast::<c_int>(), 2);
            assert!(sqlite3_commit_hook(ptr::null_mut(), None, commits).is_null());
            assert!(sqlite3_rollback_hook(ptr::null_mut(), None, commits).is_null());
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_interrupt_and_progress_handler() {
        unsafe extern "C" fn stop_at_the_fourth(calls: *mut c_void) -> c_int {
            let calls = &mut *calls.cast::<c_int>();
            *calls += 1;
            c_int::from(*calls > 3)
        }
        let endless = c"WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c)
                        SELECT count(*) FROM c";
        unsafe {
            let db = open_memory();
            let mut calls: c_int = 0;
            let context = (&raw mut calls).cast();
            sqlite3_progress_handler(db, 1, Some(stop_at_the_fourth), context);
            assert_eq!(run(db, endless), SQLITE_INTERRUPT);
            assert_eq!(last_error(db), (SQLITE_INTERRUPT, "interrupted".to_owned()));
            assert_eq!(calls, 4);
            sqlite3_progress_handler(db, 0, None, ptr::null_mut());

            // An interrupt while nothing runs does not stop the next statement.
            sqlite3_interrupt(db);
            assert_eq!(sqlite3_is_interrupted(db), 1);
            assert_eq!(run(db, c"SELECT 5"), SQLITE_OK);

            let shared = AppPointer(db.cast());
            std::thread::scope(|scope| {
                scope.spawn(move || {
                    std::thread::sleep(Duration::from_millis(100));
                    sqlite3_interrupt(shared.get().cast());
                });
                assert_eq!(run(db, endless), SQLITE_INTERRUPT);
            });
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_memory_and_string_functions() {
        unsafe {
            assert!(sqlite3_malloc(0).is_null());
            assert!(sqlite3_malloc(-1).is_null());
            let memory = sqlite3_malloc(3);
            assert_eq!(sqlite3_msize(memory), 3);
            memory.cast::<[u8; 3]>().write(*b"abc");
            let grown = sqlite3_realloc(memory, 5000);
            assert_eq!(sqlite3_msize(grown), 5000);
            assert_eq!(&*grown.cast::<[u8; 3]>(), b"abc");
            let shrunk = sqlite3_realloc64(grown, 2);
            assert_eq!(&*shrunk.cast::<[u8; 2]>(), b"ab");
            assert!(sqlite3_realloc(shrunk, 0).is_null());

            let compare =
                |left: &CStr, right: &CStr| sqlite3_stricmp(left.as_ptr(), right.as_ptr());
            assert_eq!(compare(c"ABC", c"abd"), -1);
            assert_eq!(compare(c"ABC", c"abc"), 0);
            assert!(compare(c"abcd", c"ABC") > 0);
            assert_eq!(sqlite3_stricmp(ptr::null(), c"a".as_ptr()), -1);
            assert_eq!(sqlite3_strnicmp(c"ABx".as_ptr(), c"aby".as_ptr(), 2), 0);

            let version = CStr::from_ptr(sqlite3_libversion()).to_str().unwrap();
            let parts: Vec<c_int> = version
                .split('.')
                .map(|part| part.parse().unwrap())
                .collect();
            assert_eq!(
                sqlite3_libversion_number(),
                parts[0] * 1_000_000 + parts[1] * 1000 + parts[2]
            );
        }
    }

    #[test]
    fn test_metrics_increment() {
        reset_compat_metrics();

        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 1;").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            sqlite3_step(stmt);
            sqlite3_column_int64(stmt, 0);
            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }

        let snap = compat_metrics_snapshot();
        assert!(snap.open >= 1);
        assert!(snap.prepare >= 1);
        assert!(snap.step >= 1);
        assert!(snap.column >= 1);
        assert!(snap.finalize >= 1);
        assert!(snap.close >= 1);
        assert!(snap.total() >= 6);
    }

    #[test]
    fn test_column_bytes_text_and_blob() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT 'hello', X'DEADBEEF';").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            sqlite3_step(stmt);

            assert_eq!(sqlite3_column_bytes(stmt, 0), 5); // "hello" = 5 bytes
            assert_eq!(sqlite3_column_bytes(stmt, 1), 4); // X'DEADBEEF' = 4 bytes

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_column_text_exposes_raw_blob_bytes() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("SELECT X'CAFE';").unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            sqlite3_prepare_v2(db, sql.as_ptr(), -1, &mut stmt, ptr::null_mut());
            sqlite3_step(stmt);

            let text = sqlite3_column_text(stmt, 0);
            assert!(!text.is_null());
            let bytes = std::slice::from_raw_parts(
                text.cast::<u8>(),
                sqlite3_column_bytes(stmt, 0) as usize + 1,
            );
            assert_eq!(bytes, &[0xCA, 0xFE, 0x00]);
            assert_eq!(sqlite3_column_bytes(stmt, 0), 2);

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_exec_callback_exposes_raw_blob_bytes() {
        unsafe {
            unsafe extern "C" fn capture_blob_cb(
                parg: *mut c_void,
                _ncols: c_int,
                values: *mut *mut c_char,
                _names: *mut *mut c_char,
            ) -> c_int {
                let out = &mut *parg.cast::<Vec<u8>>();
                let value_ptr = *values;
                let bytes = std::slice::from_raw_parts(value_ptr.cast::<u8>(), 3);
                out.extend_from_slice(bytes);
                SQLITE_OK
            }

            let db = open_memory();
            let mut captured: Vec<u8> = Vec::new();

            assert_eq!(
                sqlite3_exec(
                    db,
                    c"SELECT X'CAFE'".as_ptr(),
                    Some(capture_blob_cb),
                    std::ptr::from_mut(&mut captured).cast(),
                    ptr::null_mut(),
                ),
                SQLITE_OK
            );
            assert_eq!(captured, [0xCA, 0xFE, 0x00]);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_misuse_null_args() {
        unsafe {
            // Null pp_db → MISUSE.
            assert_eq!(sqlite3_open(ptr::null(), ptr::null_mut()), SQLITE_MISUSE);

            // Null filename with valid pp_db → :memory: (OK).
            let mut db: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(ptr::null(), &mut db), SQLITE_OK);
            let null = ptr::null_mut();
            assert_eq!(
                sqlite3_exec(db, ptr::null(), None, null, ptr::null_mut()),
                SQLITE_OK
            );
            sqlite3_close(db);
            let no_db = ptr::null_mut();
            let rc = sqlite3_exec(no_db, c"SELECT 1".as_ptr(), None, null, ptr::null_mut());
            assert_eq!(rc, SQLITE_MISUSE);

            assert_eq!(sqlite3_step(ptr::null_mut()), SQLITE_MISUSE);
            assert_eq!(sqlite3_reset(ptr::null_mut()), SQLITE_MISUSE);
            assert_eq!(sqlite3_column_count(ptr::null_mut()), 0);
        }
    }

    #[test]
    fn test_exec_dml() {
        unsafe {
            let db = open_memory();

            // Full DDL + DML cycle via exec.
            let sql = CString::new("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("INSERT INTO t VALUES(1, 'a');").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("UPDATE t SET v = 'b' WHERE id = 1;").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let sql = CString::new("DELETE FROM t WHERE id = 1;").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_changes_tracks_last_dml_and_survives_select() {
        unsafe {
            let db = open_memory();

            let sql = CString::new("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_changes(db), 0);

            let sql = CString::new("INSERT INTO t VALUES(1, 'a');").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_changes(db), 1);

            let sql = CString::new("SELECT v FROM t;").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_changes(db), 1);

            let sql = CString::new("UPDATE t SET v = 'b' WHERE id = 99;").unwrap();
            assert_eq!(
                sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );
            assert_eq!(sqlite3_changes(db), 0);

            sqlite3_close(db);
        }
    }

    /// (prepare rc, last step rc or -1, sqlite3_changes, sqlite3_total_changes,
    /// first column of the first row) after one statement.
    type ChangeLine = (c_int, c_int, c_int, c_int, Option<i64>);

    /// Run each statement through prepare_v2 / step / finalize, as a C caller
    /// does, and record its [`ChangeLine`].
    unsafe fn change_counts_after(db: *mut Sqlite3, statements: &[&str]) -> Vec<ChangeLine> {
        let mut seen = Vec::with_capacity(statements.len());
        for sql in statements {
            let c = CString::new(*sql).unwrap();
            let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
            let prepare_rc = sqlite3_prepare_v2(db, c.as_ptr(), -1, &mut stmt, ptr::null_mut());
            let mut step_rc = -1;
            let mut value = None;
            if prepare_rc == SQLITE_OK && !stmt.is_null() {
                loop {
                    step_rc = sqlite3_step(stmt);
                    if step_rc != SQLITE_ROW {
                        break;
                    }
                    value.get_or_insert_with(|| sqlite3_column_int64(stmt, 0));
                }
                sqlite3_finalize(stmt);
            }
            seen.push((
                prepare_rc,
                step_rc,
                sqlite3_changes(db),
                sqlite3_total_changes(db),
                value,
            ));
        }
        seen
    }

    /// bd-zqr9h L2: sqlite3_changes and sqlite3_total_changes read the
    /// connection's own counters. These are the 19 statements of the bead's
    /// dlopen differential, run as a C caller runs them; `stock` is stock
    /// libsqlite3 3.54.1's line for each, through the same calls. A statement
    /// that fails to prepare keeps the count (#4, #8); one that fails while
    /// running (a UNIQUE violation part-way through a multi-row UPDATE, #11)
    /// leaves 0 and adds nothing to the total; a successful UPDATE of no rows
    /// sets 0 (#13); DDL and SELECT keep the count. The cached count this
    /// replaces kept 2 after #11, and the shim had no sqlite3_total_changes.
    ///
    /// #6 is the one line whose return codes are not stock's. Stock rejects
    /// `UPDATE w SET (x, nope) = (SELECT 1, 2, 3)` in sqlite3_prepare_v2
    /// ("no such column: nope"); fsqlite's prepare accepts it and its step
    /// fails. That prepare acceptance is bd-4l4y3, whose probe owns stock's
    /// line (prepare 1, no step); this test pins main's return codes there.
    /// Its counts are stock's: since bd-rwo47 (2a359ad03) a statement that
    /// fails with a prepare-time error keeps the count wherever fsqlite
    /// raises the error, so #6 to #9 read 3 as in stock.
    #[test]
    fn test_changes_and_total_changes_match_stock() {
        unsafe {
            let dir = tempfile::TempDir::new().unwrap();
            let path = CString::new(dir.path().join("changes.db").to_str().unwrap()).unwrap();
            let mut db: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db), SQLITE_OK);
            let statements = [
                "CREATE TABLE w(x INTEGER PRIMARY KEY, y UNIQUE)",
                "INSERT INTO w VALUES (1, 10), (2, 20), (3, 30)",
                "SELECT count(*) FROM w",
                "UPDATE nosuch SET x = 1",
                "SELECT changes()",
                "UPDATE w SET (x, nope) = (SELECT 1, 2, 3)",
                "SELECT changes()",
                "SELEC 1",
                "SELECT changes()",
                "UPDATE w SET y = y + 1 WHERE x <= 2",
                "UPDATE w SET y = 21 WHERE x >= 1",
                "SELECT changes()",
                "UPDATE w SET y = y WHERE x = 99",
                "INSERT INTO w VALUES (4, 40)",
                "CREATE TABLE z(a)",
                "SELECT changes()",
                "DELETE FROM w WHERE x >= 3",
                "SELECT changes()",
                "SELECT total_changes()",
            ];
            let (ok, err, done) = (SQLITE_OK, SQLITE_ERROR, SQLITE_DONE);
            let stock = [
                (ok, done, 0, 0, None),
                (ok, done, 3, 3, None),
                (ok, done, 3, 3, Some(3)),
                (err, -1, 3, 3, None),
                (ok, done, 3, 3, Some(3)),
                (err, -1, 3, 3, None),
                (ok, done, 3, 3, Some(3)),
                (err, -1, 3, 3, None),
                (ok, done, 3, 3, Some(3)),
                (ok, done, 2, 5, None),
                (ok, SQLITE_CONSTRAINT, 0, 5, None),
                (ok, done, 0, 5, Some(0)),
                (ok, done, 0, 5, None),
                (ok, done, 1, 6, None),
                (ok, done, 1, 6, None),
                (ok, done, 1, 6, Some(1)),
                (ok, done, 2, 8, None),
                (ok, done, 2, 8, Some(2)),
                (ok, done, 2, 8, Some(8)),
            ];
            // #6: main's return codes (bd-4l4y3), stock's counts.
            let mut want_lines = stock;
            want_lines[5] = (ok, err, 3, 3, None);
            let seen = change_counts_after(db, &statements);
            assert_eq!(seen.len(), statements.len());
            for ((sql, want), got) in statements.iter().zip(want_lines).zip(&seen) {
                assert_eq!(*got, want, "{sql}");
            }
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    // ── Parameter binding (bd-w2i2w) ────────────────────────────────

    unsafe fn prepare(db: *mut Sqlite3, sql: &str) -> *mut Sqlite3Stmt {
        let c = CString::new(sql).unwrap();
        let mut stmt: *mut Sqlite3Stmt = ptr::null_mut();
        assert_eq!(
            sqlite3_prepare_v2(db, c.as_ptr(), -1, &mut stmt, ptr::null_mut()),
            SQLITE_OK,
            "prepare failed for: {sql}"
        );
        assert!(!stmt.is_null());
        stmt
    }

    #[test]
    fn step_after_done_reexecutes_with_retained_bindings() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(db, "CREATE TABLE t(v INTEGER)");
            let insert = prepare(db, "INSERT INTO t VALUES (?1)");
            let select = prepare(db, "SELECT v FROM t ORDER BY rowid");

            // The empty SELECT reaches DONE immediately. Its next execution
            // must see subsequent writes.
            assert_eq!(sqlite3_step(select), SQLITE_DONE);
            assert_eq!(sqlite3_bind_int(insert, 1, 42), SQLITE_OK);
            assert_eq!(sqlite3_step(insert), SQLITE_DONE);
            assert_eq!(sqlite3_step(insert), SQLITE_DONE);
            assert_eq!(sqlite3_total_changes(db), 2);

            for _ in 0..2 {
                assert_eq!(sqlite3_step(select), SQLITE_ROW);
                assert_eq!(sqlite3_column_int(select, 0), 42);
            }
            assert_eq!(sqlite3_step(select), SQLITE_DONE);
            schema_exec_ok(db, "DELETE FROM t");
            assert_eq!(sqlite3_step(select), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(select), SQLITE_OK);
            assert_eq!(sqlite3_finalize(insert), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_bind_positional_roundtrip() {
        unsafe {
            let db = open_memory();
            let setup = CString::new("CREATE TABLE t(id INTEGER, name TEXT, score REAL);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let ins = prepare(db, "INSERT INTO t VALUES(?, ?, ?);");
            assert_eq!(sqlite3_bind_parameter_count(ins), 3);
            assert_eq!(sqlite3_bind_int(ins, 1, 42), SQLITE_OK);
            let name = CString::new("hello").unwrap();
            assert_eq!(
                sqlite3_bind_text(ins, 2, name.as_ptr(), -1, None),
                SQLITE_OK
            );
            assert_eq!(sqlite3_bind_double(ins, 3, 3.5), SQLITE_OK);
            assert_eq!(sqlite3_step(ins), SQLITE_DONE);
            sqlite3_finalize(ins);

            // Bound parameter in a SELECT WHERE clause round-trips.
            let sel = prepare(db, "SELECT id, name, score FROM t WHERE id = ?;");
            assert_eq!(sqlite3_bind_int(sel, 1, 42), SQLITE_OK);
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(sel, 0), 42);
            let text = sqlite3_column_text(sel, 1);
            assert_eq!(CStr::from_ptr(text.cast::<c_char>()).to_bytes(), b"hello");
            assert!((sqlite3_column_double(sel, 2) - 3.5).abs() < 1e-9);
            assert_eq!(sqlite3_step(sel), SQLITE_DONE);
            sqlite3_finalize(sel);

            // A non-matching bind yields no rows (proves the value reaches the engine).
            let sel2 = prepare(db, "SELECT id FROM t WHERE id = ?;");
            assert_eq!(sqlite3_bind_int(sel2, 1, 999), SQLITE_OK);
            assert_eq!(sqlite3_step(sel2), SQLITE_DONE);
            sqlite3_finalize(sel2);

            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_parameter_count_variants() {
        unsafe {
            let db = open_memory();
            let cases: &[(&str, c_int)] = &[
                ("SELECT 1;", 0),
                ("SELECT ?, ?, ?;", 3),
                ("SELECT ?1, ?2;", 2),
                // ?1 reused collapses to one slot; ?3 pushes the count to 3.
                ("SELECT ?1, ?1, ?3;", 3),
                ("SELECT :a, @b, $c;", 3),
                // A '?' inside a string literal is not a parameter.
                ("SELECT ?, 'literal ? mark';", 1),
            ];
            for (sql, expected) in cases {
                let stmt = prepare(db, sql);
                assert_eq!(
                    sqlite3_bind_parameter_count(stmt),
                    *expected,
                    "count mismatch for {sql}"
                );
                sqlite3_finalize(stmt);
            }
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_named_parameters() {
        unsafe {
            let db = open_memory();
            let setup = CString::new("CREATE TABLE t(a INTEGER, b INTEGER);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let ins = prepare(db, "INSERT INTO t VALUES(:first, @second);");
            assert_eq!(sqlite3_bind_parameter_count(ins), 2);

            let n1 = CString::new(":first").unwrap();
            let n2 = CString::new("@second").unwrap();
            assert_eq!(sqlite3_bind_parameter_index(ins, n1.as_ptr()), 1);
            assert_eq!(sqlite3_bind_parameter_index(ins, n2.as_ptr()), 2);
            let missing = CString::new(":nope").unwrap();
            assert_eq!(sqlite3_bind_parameter_index(ins, missing.as_ptr()), 0);

            assert_eq!(
                CStr::from_ptr(sqlite3_bind_parameter_name(ins, 1)).to_bytes(),
                b":first"
            );
            assert_eq!(
                CStr::from_ptr(sqlite3_bind_parameter_name(ins, 2)).to_bytes(),
                b"@second"
            );

            // Hash-prefixed `#name` parameter (bd-o8jl1) exposes `"#name"` through
            // sqlite3_bind_parameter_name/_index identically to `:` and `@`.
            let hash_stmt = prepare(db, "SELECT #first, #first + #second;");
            assert_eq!(sqlite3_bind_parameter_count(hash_stmt), 2);
            let h1 = CString::new("#first").unwrap();
            let h2 = CString::new("#second").unwrap();
            assert_eq!(sqlite3_bind_parameter_index(hash_stmt, h1.as_ptr()), 1);
            assert_eq!(sqlite3_bind_parameter_index(hash_stmt, h2.as_ptr()), 2);
            assert_eq!(
                CStr::from_ptr(sqlite3_bind_parameter_name(hash_stmt, 1)).to_bytes(),
                b"#first"
            );
            assert_eq!(
                CStr::from_ptr(sqlite3_bind_parameter_name(hash_stmt, 2)).to_bytes(),
                b"#second"
            );
            assert_eq!(sqlite3_bind_int(hash_stmt, 1, 7), SQLITE_OK);
            assert_eq!(sqlite3_bind_int(hash_stmt, 2, 5), SQLITE_OK);
            assert_eq!(sqlite3_step(hash_stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(hash_stmt, 0), 7);
            assert_eq!(sqlite3_column_int64(hash_stmt, 1), 12);
            sqlite3_finalize(hash_stmt);

            // Bind by resolved index and confirm the row lands.
            assert_eq!(sqlite3_bind_int(ins, 1, 10), SQLITE_OK);
            assert_eq!(sqlite3_bind_int(ins, 2, 20), SQLITE_OK);
            assert_eq!(sqlite3_step(ins), SQLITE_DONE);
            sqlite3_finalize(ins);

            let sel = prepare(db, "SELECT a + b FROM t;");
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(sel, 0), 30);
            sqlite3_finalize(sel);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_range_and_nameless() {
        unsafe {
            let db = open_memory();
            let stmt = prepare(db, "SELECT ?, ?2;");
            assert_eq!(sqlite3_bind_parameter_count(stmt), 2);
            // Out-of-range indices report SQLITE_RANGE without corrupting state.
            assert_eq!(sqlite3_bind_int(stmt, 0, 1), SQLITE_RANGE);
            assert_eq!(sqlite3_bind_int(stmt, 3, 1), SQLITE_RANGE);
            // Bare '?' is nameless; numbered '?2' keeps its original name.
            assert!(sqlite3_bind_parameter_name(stmt, 1).is_null());
            let name = sqlite3_bind_parameter_name(stmt, 2);
            assert!(!name.is_null());
            assert_eq!(CStr::from_ptr(name).to_bytes(), b"?2");
            let numbered = CString::new("?2").unwrap();
            assert_eq!(sqlite3_bind_parameter_index(stmt, numbered.as_ptr()), 2);
            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_requires_reset_after_row_and_done() {
        unsafe {
            static FREES: AtomicUsize = AtomicUsize::new(0);
            unsafe extern "C" fn destructor(_: *mut c_void) {
                FREES.fetch_add(1, Ordering::Relaxed);
            }

            let db = open_memory();
            let stmt = prepare(db, "SELECT ?1");
            assert_eq!(sqlite3_bind_int(stmt, 1, 7), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_bind_int64(stmt, 1, 8), SQLITE_MISUSE);
            assert_eq!(sqlite3_column_int(stmt, 0), 7);
            assert_eq!(
                sqlite3_bind_text(stmt, 2, c"x".as_ptr(), -1, Some(destructor)),
                SQLITE_MISUSE
            );
            assert_eq!(
                sqlite3_bind_blob(stmt, 1, c"y".as_ptr().cast(), 1, Some(destructor)),
                SQLITE_MISUSE
            );
            assert_eq!(FREES.load(Ordering::Relaxed), 2);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_bind_zeroblob(stmt, 0, 8), SQLITE_MISUSE);
            assert_eq!(sqlite3_bind_double(stmt, 1, 3.5), SQLITE_MISUSE);
            // Automatic reexecution retains the original binding.
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(stmt, 0), 7);

            // Clearing bindings during execution preserves the current row.
            assert_eq!(sqlite3_bind_null(stmt, 1), SQLITE_MISUSE);
            assert_eq!(sqlite3_clear_bindings(stmt), SQLITE_OK);
            assert_eq!(sqlite3_errcode(db), SQLITE_MISUSE);
            assert_eq!(sqlite3_column_int(stmt, 0), 7);
            assert_eq!(sqlite3_bind_null(stmt, 1), SQLITE_MISUSE);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_type(stmt, 0), SQLITE_NULL);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);

            assert_eq!(sqlite3_bind_int(stmt, 2, 9), SQLITE_RANGE);
            assert_eq!(sqlite3_errcode(db), SQLITE_RANGE);
            assert_eq!(sqlite3_bind_int(stmt, 1, 9), SQLITE_OK);
            assert_eq!(sqlite3_errcode(db), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int(stmt, 0), 9);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_bind_after_failed_step_requires_reset() {
        unsafe {
            let db = open_memory();
            schema_exec_ok(
                db,
                "CREATE TABLE t(x INTEGER PRIMARY KEY); INSERT INTO t VALUES(1)",
            );
            let stmt = prepare(db, "INSERT INTO t VALUES(?1)");
            assert_eq!(sqlite3_bind_int(stmt, 1, 1), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_bind_int(stmt, 1, 2), SQLITE_MISUSE);
            assert_eq!(sqlite3_errcode(db), SQLITE_MISUSE);
            assert_eq!(sqlite3_reset(stmt), SQLITE_CONSTRAINT);
            assert_eq!(sqlite3_bind_int(stmt, 1, 2), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(schema_query_int(db, "SELECT count(*) FROM t"), 2);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_bind_null_and_clear_bindings() {
        unsafe {
            let db = open_memory();
            let setup = CString::new("CREATE TABLE t(v);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let ins = prepare(db, "INSERT INTO t VALUES(?);");
            assert_eq!(sqlite3_bind_int(ins, 1, 7), SQLITE_OK);
            // clear_bindings resets the slot to NULL before stepping.
            assert_eq!(sqlite3_clear_bindings(ins), SQLITE_OK);
            assert_eq!(sqlite3_step(ins), SQLITE_DONE);
            sqlite3_finalize(ins);

            let sel = prepare(db, "SELECT v, v IS NULL FROM t;");
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_type(sel, 0), SQLITE_NULL);
            assert_eq!(sqlite3_column_int64(sel, 1), 1);
            sqlite3_finalize(sel);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_blob_and_zeroblob() {
        unsafe {
            let db = open_memory();
            let setup = CString::new("CREATE TABLE t(id INTEGER, data BLOB);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let ins = prepare(db, "INSERT INTO t VALUES(?, ?);");
            let blob: [u8; 4] = [0xDE, 0xAD, 0xBE, 0xEF];
            assert_eq!(sqlite3_bind_int(ins, 1, 1), SQLITE_OK);
            assert_eq!(
                sqlite3_bind_blob(ins, 2, blob.as_ptr().cast(), 4, None),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(ins), SQLITE_DONE);
            sqlite3_finalize(ins);

            let ins2 = prepare(db, "INSERT INTO t VALUES(?, ?);");
            assert_eq!(sqlite3_bind_int(ins2, 1, 2), SQLITE_OK);
            assert_eq!(sqlite3_bind_zeroblob(ins2, 2, 3), SQLITE_OK);
            assert_eq!(sqlite3_step(ins2), SQLITE_DONE);
            sqlite3_finalize(ins2);

            let sel = prepare(db, "SELECT length(data) FROM t ORDER BY id;");
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(sel, 0), 4);
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(sel, 0), 3);
            sqlite3_finalize(sel);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_text_preserves_embedded_nul() {
        unsafe {
            let db = open_memory();
            let setup = CString::new("CREATE TABLE t(v TEXT);").unwrap();
            assert_eq!(
                sqlite3_exec(db, setup.as_ptr(), None, ptr::null_mut(), ptr::null_mut()),
                SQLITE_OK
            );

            let ins = prepare(db, "INSERT INTO t VALUES(?);");
            // Explicit length keeps the embedded NUL, unlike the -1 strlen form.
            let raw = b"a\0b";
            assert_eq!(
                sqlite3_bind_text(ins, 1, raw.as_ptr().cast(), 3, None),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(ins), SQLITE_DONE);
            sqlite3_finalize(ins);

            // The stored value keeps all three bytes (verified by the byte count
            // accessor; SQL `length()` would stop at the NUL by C-string rule).
            let sel = prepare(db, "SELECT v FROM t;");
            assert_eq!(sqlite3_step(sel), SQLITE_ROW);
            assert_eq!(sqlite3_column_bytes(sel, 0), 3);
            let text = sqlite3_column_text(sel, 0);
            assert!(!text.is_null());
            let bytes = std::slice::from_raw_parts(text.cast::<u8>(), 3);
            assert_eq!(bytes, b"a\0b");
            sqlite3_finalize(sel);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_destructor_is_invoked_for_custom() {
        unsafe {
            static CALLS: AtomicUsize = AtomicUsize::new(0);
            unsafe extern "C" fn dtor(_ptr: *mut c_void) {
                CALLS.fetch_add(1, Ordering::Relaxed);
            }

            let db = open_memory();
            let stmt = prepare(db, "SELECT ?;");
            let text = CString::new("x").unwrap();
            // A real destructor is called once the bytes are copied; STATIC/None
            // and the TRANSIENT sentinel are not.
            assert_eq!(
                sqlite3_bind_text(stmt, 1, text.as_ptr(), -1, Some(dtor)),
                SQLITE_OK
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 1);

            let transient: SqliteDestructor =
                std::mem::transmute::<isize, SqliteDestructor>(SQLITE_TRANSIENT);
            assert_eq!(
                sqlite3_bind_text(stmt, 1, text.as_ptr(), -1, transient),
                SQLITE_OK
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 1, "TRANSIENT must not call");

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_destructor_invoked_on_error_paths() {
        // bd-3745a: stock SQLite disposes of a real destructor even when the
        // bind fails (out-of-range index → SQLITE_RANGE, null/misused stmt →
        // SQLITE_MISUSE). A heap-backed buffer must not leak on a failed bind.
        unsafe {
            static CALLS: AtomicUsize = AtomicUsize::new(0);
            unsafe extern "C" fn dtor(_ptr: *mut c_void) {
                CALLS.fetch_add(1, Ordering::Relaxed);
            }

            let db = open_memory();
            let stmt = prepare(db, "SELECT ?;"); // one parameter (index 1)
            let text = CString::new("leak-me").unwrap();
            let blob = [1_u8, 2, 3, 4];

            // Out-of-range index: RANGE, destructor still runs.
            assert_eq!(
                sqlite3_bind_text(stmt, 2, text.as_ptr(), -1, Some(dtor)),
                SQLITE_RANGE
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 1);
            assert_eq!(
                sqlite3_bind_blob(stmt, 2, blob.as_ptr().cast(), 4, Some(dtor)),
                SQLITE_RANGE
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 2);

            // Null statement: MISUSE, destructor still runs.
            assert_eq!(
                sqlite3_bind_text(ptr::null_mut(), 1, text.as_ptr(), -1, Some(dtor)),
                SQLITE_MISUSE
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 3);
            assert_eq!(
                sqlite3_bind_blob(ptr::null_mut(), 1, blob.as_ptr().cast(), 4, Some(dtor)),
                SQLITE_MISUSE
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 4);

            // The STATIC (None) sentinel is still a no-op on failure.
            assert_eq!(
                sqlite3_bind_text(stmt, 2, text.as_ptr(), -1, None),
                SQLITE_RANGE
            );
            assert_eq!(CALLS.load(Ordering::Relaxed), 4, "STATIC must not call");

            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bind_on_unparameterized_is_range() {
        unsafe {
            let db = open_memory();
            let stmt = prepare(db, "SELECT 1;");
            assert_eq!(sqlite3_bind_parameter_count(stmt), 0);
            assert_eq!(sqlite3_bind_int(stmt, 1, 5), SQLITE_RANGE);
            // Unparameterized statements still execute normally.
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            sqlite3_finalize(stmt);
            sqlite3_close(db);
        }
    }

    #[test]
    fn test_bd_w9s20_c_api_held_select_star_reprepares_after_cross_and_same_conn_alter() {
        unsafe fn exec(db: *mut Sqlite3, sql: &str) -> c_int {
            let sql = CString::new(sql).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        }
        unsafe {
            let dir = tempfile::TempDir::new().unwrap();
            let path = CString::new(dir.path().join("w9s20_capi.db").to_str().unwrap()).unwrap();
            let mut db_a: *mut Sqlite3 = ptr::null_mut();
            let mut db_b: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db_a), SQLITE_OK);
            assert_eq!(
                exec(
                    db_a,
                    "PRAGMA journal_mode=WAL;
                     CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
                     INSERT INTO t VALUES (1, 'x'), (2, 'y');
                     CREATE TABLE empty_t(a INTEGER PRIMARY KEY, b TEXT);"
                ),
                SQLITE_OK
            );
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db_b), SQLITE_OK);

            // Prepare SELECT * on connection A before connection B alters the table.
            let stmt = prepare(db_a, "SELECT * FROM t ORDER BY a;");
            let empty_stmt = prepare(db_a, "SELECT * FROM empty_t ORDER BY a;");
            assert_eq!(sqlite3_column_count(stmt), 2);
            assert_eq!(sqlite3_column_count(empty_stmt), 2);
            assert_eq!(result_column_names(stmt), ["a", "b"]);
            assert_eq!(result_column_names(empty_stmt), ["a", "b"]);

            // Connection B adds column c DEFAULT 7 to both tables.
            assert_eq!(
                exec(
                    db_b,
                    "ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7;
                     ALTER TABLE empty_t ADD COLUMN c INTEGER DEFAULT 7;"
                ),
                SQLITE_OK
            );

            // Stepping A's held statement must re-prepare and expand `*` to 3 columns.
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(
                sqlite3_column_count(stmt),
                3,
                "cross-connection ALTER TABLE ADD COLUMN must widen sqlite3_column_count"
            );
            assert_eq!(result_column_names(stmt), ["a", "b", "c"]);
            assert_eq!(sqlite3_column_int64(stmt, 0), 1);
            assert_eq!(
                CStr::from_ptr(sqlite3_column_text(stmt, 1))
                    .to_str()
                    .unwrap(),
                "x"
            );
            assert_eq!(sqlite3_column_int64(stmt, 2), 7);

            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_count(stmt), 3);
            assert_eq!(sqlite3_column_int64(stmt, 0), 2);
            assert_eq!(
                CStr::from_ptr(sqlite3_column_text(stmt, 1))
                    .to_str()
                    .unwrap(),
                "y"
            );
            assert_eq!(sqlite3_column_int64(stmt, 2), 7);
            assert_eq!(sqlite3_step(stmt), SQLITE_DONE);

            // Empty table also widens sqlite3_column_count to 3 after stepping.
            assert_eq!(sqlite3_step(empty_stmt), SQLITE_DONE);
            assert_eq!(
                sqlite3_column_count(empty_stmt),
                3,
                "empty table cross-connection ALTER TABLE ADD COLUMN must widen sqlite3_column_count"
            );
            assert_eq!(result_column_names(empty_stmt), ["a", "b", "c"]);

            // Same-connection ALTER TABLE ADD COLUMN on A itself.
            assert_eq!(
                exec(db_a, "ALTER TABLE t ADD COLUMN d INTEGER DEFAULT 9;"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(
                sqlite3_column_count(stmt),
                4,
                "same-connection ALTER TABLE ADD COLUMN must widen sqlite3_column_count"
            );
            assert_eq!(result_column_names(stmt), ["a", "b", "c", "d"]);
            assert_eq!(sqlite3_column_int64(stmt, 3), 9);

            assert_eq!(sqlite3_finalize(empty_stmt), SQLITE_OK);
            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db_b), SQLITE_OK);
            assert_eq!(sqlite3_close(db_a), SQLITE_OK);
        }
    }

    #[test]
    fn test_bd_w9s20_c_api_held_select_reprepares_on_reverse_unordered_selects() {
        unsafe fn exec(db: *mut Sqlite3, sql: &str) -> c_int {
            let sql = CString::new(sql).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        }
        unsafe fn collect_first_col(stmt: *mut Sqlite3Stmt) -> Vec<i64> {
            let mut vals = Vec::new();
            loop {
                match sqlite3_step(stmt) {
                    SQLITE_ROW => vals.push(sqlite3_column_int64(stmt, 0)),
                    SQLITE_DONE => break,
                    other => panic!("unexpected step code {other}"),
                }
            }
            vals
        }
        unsafe {
            let db = open_memory();
            assert_eq!(
                exec(
                    db,
                    "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
                     INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');"
                ),
                SQLITE_OK
            );
            let stmt_col = prepare(db, "SELECT a FROM t;");
            let stmt_star = prepare(db, "SELECT * FROM t;");

            assert_eq!(collect_first_col(stmt_col), vec![1, 2, 3]);
            assert_eq!(collect_first_col(stmt_star), vec![1, 2, 3]);

            assert_eq!(
                exec(db, "PRAGMA reverse_unordered_selects = ON;"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_reset(stmt_col), SQLITE_OK);
            assert_eq!(sqlite3_reset(stmt_star), SQLITE_OK);
            assert_eq!(
                collect_first_col(stmt_col),
                vec![3, 2, 1],
                "held C API SELECT a must reverse when PRAGMA reverse_unordered_selects = ON"
            );
            assert_eq!(
                collect_first_col(stmt_star),
                vec![3, 2, 1],
                "held C API SELECT * must reverse when PRAGMA reverse_unordered_selects = ON"
            );

            assert_eq!(
                exec(db, "PRAGMA reverse_unordered_selects = OFF;"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_reset(stmt_col), SQLITE_OK);
            assert_eq!(sqlite3_reset(stmt_star), SQLITE_OK);
            assert_eq!(collect_first_col(stmt_col), vec![1, 2, 3]);
            assert_eq!(collect_first_col(stmt_star), vec![1, 2, 3]);

            assert_eq!(sqlite3_finalize(stmt_star), SQLITE_OK);
            assert_eq!(sqlite3_finalize(stmt_col), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn test_bd_w9s20_c_api_held_statement_reuses_program_without_schema_change() {
        unsafe fn exec(db: *mut Sqlite3, sql: &str) -> c_int {
            let sql = CString::new(sql).unwrap();
            sqlite3_exec(db, sql.as_ptr(), None, ptr::null_mut(), ptr::null_mut())
        }
        unsafe {
            let dir = tempfile::TempDir::new().unwrap();
            let path = CString::new(dir.path().join("w9s20_reuse.db").to_str().unwrap()).unwrap();
            let mut db_a: *mut Sqlite3 = ptr::null_mut();
            let mut db_b: *mut Sqlite3 = ptr::null_mut();
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db_a), SQLITE_OK);
            assert_eq!(
                exec(
                    db_a,
                    "PRAGMA journal_mode=WAL;
                     CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
                     INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c');"
                ),
                SQLITE_OK
            );
            assert_eq!(sqlite3_open(path.as_ptr(), &mut db_b), SQLITE_OK);

            let stmt = prepare(db_a, "SELECT * FROM t;");
            let initial_id = (*stmt)
                .prepared
                .as_ref()
                .expect("held PreparedStatement")
                .program_identity();
            assert_eq!((*stmt).prepared.as_ref().unwrap().reprepare_count(), 0);

            // Negative case: 5 reset+step cycles with NO schema/pragma change
            // must reuse the exact same compiled program with 0 re-prepares.
            for _ in 0..5 {
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                assert_eq!(sqlite3_column_count(stmt), 2);
                assert_eq!(sqlite3_column_int64(stmt, 0), 1);
                assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
                let prep = (*stmt).prepared.as_ref().unwrap();
                assert_eq!(prep.reprepare_count(), 0);
                assert_eq!(prep.program_identity(), initial_id);
            }

            // Cross-connection ALTER TABLE -> re-prepares ONCE, then reuses 4 times.
            assert_eq!(
                exec(db_b, "ALTER TABLE t ADD COLUMN c INTEGER DEFAULT 7;"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_count(stmt), 3);
            assert_eq!(sqlite3_column_int64(stmt, 2), 7);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            let after_alter_id = (*stmt).prepared.as_ref().unwrap().program_identity();
            assert_eq!((*stmt).prepared.as_ref().unwrap().reprepare_count(), 1);
            assert_ne!(after_alter_id, initial_id);

            for _ in 0..4 {
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                assert_eq!(sqlite3_column_count(stmt), 3);
                assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
                let prep = (*stmt).prepared.as_ref().unwrap();
                assert_eq!(prep.reprepare_count(), 1);
                assert_eq!(prep.program_identity(), after_alter_id);
            }

            // PRAGMA reverse_unordered_selects = ON -> re-prepares ONCE, then reuses.
            assert_eq!(
                exec(db_a, "PRAGMA reverse_unordered_selects = ON;"),
                SQLITE_OK
            );
            assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
            assert_eq!(sqlite3_column_count(stmt), 3);
            assert_eq!(sqlite3_column_int64(stmt, 0), 3);
            assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
            let after_pragma_id = (*stmt).prepared.as_ref().unwrap().program_identity();
            assert_eq!((*stmt).prepared.as_ref().unwrap().reprepare_count(), 2);
            assert_ne!(after_pragma_id, after_alter_id);

            for _ in 0..4 {
                assert_eq!(sqlite3_step(stmt), SQLITE_ROW);
                assert_eq!(sqlite3_column_int64(stmt, 0), 3);
                assert_eq!(sqlite3_reset(stmt), SQLITE_OK);
                let prep = (*stmt).prepared.as_ref().unwrap();
                assert_eq!(prep.reprepare_count(), 2);
                assert_eq!(prep.program_identity(), after_pragma_id);
            }

            assert_eq!(sqlite3_finalize(stmt), SQLITE_OK);
            assert_eq!(sqlite3_close(db_b), SQLITE_OK);
            assert_eq!(sqlite3_close(db_a), SQLITE_OK);
        }
    }
}
