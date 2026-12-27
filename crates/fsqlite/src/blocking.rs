//! A synchronous API shaped like [rusqlite](https://docs.rs/rusqlite), so a
//! Rust application on rusqlite can move to FrankenSQLite by changing its
//! imports and keep its database files.
//!
//! ```ignore
//! use fsqlite::blocking::{Connection, OptionalExtension, params};
//!
//! let conn = Connection::open("app.db")?;
//! conn.execute("INSERT INTO person (name, age) VALUES (?1, ?2)", params!["Ada", 36])?;
//! let age: Option<i64> = conn
//!     .query_row("SELECT age FROM person WHERE name = ?1", ["Ada"], |row| row.get(0))
//!     .optional()?;
//! ```
//!
//! Every call drives the engine on a current-thread runtime owned by the
//! calling thread (the same synchronous boundary as the C API), so there is
//! no thread hop per statement. As with rusqlite, a [`Connection`] is `Send`
//! but not `Sync`: it can move to another thread between calls (a connection
//! pool, `spawn_blocking`, `Arc<Mutex<Connection>>`), and one thread uses it
//! at a time.
//!
//! Covered: opening (`open`, `open_in_memory`, `open_with_flags`), `execute`,
//! `execute_batch`, [`Batch`], `prepare`/`prepare_cached`, `query_row`,
//! `query_one`, statements
//! (`execute`, `insert`, `query`, `query_map`, `query_and_then`, `query_row`,
//! `exists`, `raw_bind_parameter`, `raw_execute`, `raw_query`, `clear_bindings`,
//! column and parameter metadata, `expanded_sql`, `readonly`), `Rows`/`Row` with
//! [`FromSql`] by index or column name, positional and named parameters
//! ([`params!`], [`named_params!`], arrays, tuples, slices, [`params_from_iter`]),
//! transactions and nested [`Savepoint`]s with [`TransactionBehavior`] and
//! [`DropBehavior`], pragmas, `busy_timeout` and [`Connection::busy_handler`],
//! `changes`, `last_insert_rowid`, [`OptionalExtension`],
//! user-defined scalar, aggregate, and window functions ([`Connection::create_scalar_function`],
//! [`Connection::create_aggregate_function`], [`Connection::create_window_function`]),
//! custom collations ([`Connection::create_collation`],
//! [`Connection::collation_needed`]),
//! online [`backup`] and restore, incremental [`blob`] I/O, interrupting a
//! statement from another thread ([`Connection::get_interrupt_handle`]),
//! progress handlers ([`Connection::progress_handler`]), the update, commit
//! and rollback hooks ([`Connection::update_hook`],
//! [`Connection::commit_hook`], [`Connection::rollback_hook`]), the authorizer
//! ([`Connection::authorizer`]), [`limits`], [`config`], [`wal`] checkpoints,
//! tracing ([`Connection::trace_v2`]), databases as bytes ([`serialize`]),
//! and an [`Error`] whose variants and [`ErrorCode`]s match rusqlite's.
//!
//! Not there: the WAL and pre-update hooks, SQLite's error log, sessions,
//! virtual-table modules, loading extensions, value subtypes and pointers,
//! client data, `file_control`, the `chrono`/`uuid`/`serde_json` conversions,
//! and the raw `sqlite3` handle.

use std::borrow::Cow;
use std::cell::{Cell, OnceCell, RefCell};
use std::cmp::Ordering as CmpOrdering;
use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::fmt;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use fsqlite_error::FrankenError;
use fsqlite_parser::{
    BindParameterSlots, ParseErrorKind, Parser, bind_parameter_slots,
    parse_first_statement_with_tail,
};
use fsqlite_types::SmallText;
use fsqlite_types::value::SqliteValue;

pub use crate::compat::OpenFlags;
pub use crate::{InterruptHandle, TransactionState};
pub use fallible_iterator;
pub use fallible_streaming_iterator;
pub use ffi::ErrorCode;
pub use types::{FromSql, ToSql};

/// Drive an engine future to completion on the calling thread.
///
/// A blocking connection never leaves its thread and is opened with
/// [`dedicated_thread_env`], so its futures run their page I/O inline and
/// almost always finish on the first poll. Polling them here, and parking only
/// when one really is pending, costs a few nanoseconds per call. Entering an
/// async runtime for every call cost about 25 µs, several times the statement
/// itself (bd-w4pr1.23). The `AsyncConnection` worker thread drives the same
/// futures the same way.
///
/// This uses no thread-local state that can already be gone, so it also works
/// for a connection dropped from another thread-local's destructor.
///
/// The future is pinned where the caller built it, and the poll loop gets only
/// a pointer to it. Moving it into the loop copied the whole state machine
/// twice per call, 6,664 bytes each time for a prepared execute; a prepared
/// INSERT inside a transaction went from 1,056 to 886 ns without those copies
/// (bd-w4pr1.23).
pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    drive_on_current_stack(future.as_mut())
}

/// [`block_on`] on whatever stack the caller is running on.
fn drive_on_current_stack<F: Future>(mut future: Pin<&mut F>) -> F::Output {
    /// Wakes the thread that is driving the future.
    struct Unpark {
        thread: Thread,
        notified: AtomicBool,
    }

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.notified.store(true, Ordering::Release);
            self.thread.unpark();
        }
    }

    let unpark = Arc::new(Unpark {
        thread: thread::current(),
        notified: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&unpark));
    let mut context = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
        // `park` can return spuriously, and a wake can arrive before it is
        // reached; the flag makes both cases correct.
        while !unpark.notified.swap(false, Ordering::Acquire) {
            thread::park();
        }
    }
}

/// The environment of a blocking connection: each of its operations runs to
/// completion on the thread that calls it, one at a time.
///
/// The type guarantees that (a [`Connection`] is `Send` but not `Sync`, so it
/// changes threads only between calls, and every call blocks its caller until
/// it is done), which is the condition under which the engine may run bounded
/// page reads and writes inline instead of handing each one to another thread.
fn dedicated_thread_env() -> crate::ConnectionEnv {
    let mut env = crate::ConnectionEnv::default();
    env.mark_blocking_io_inline_safe();
    env
}

/// SQLite result codes, as rusqlite's `ffi` module names them.
pub mod ffi {
    use std::fmt;

    /// The primary result code of a failed call.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    #[non_exhaustive]
    pub enum ErrorCode {
        InternalMalfunction,
        PermissionDenied,
        OperationAborted,
        DatabaseBusy,
        DatabaseLocked,
        OutOfMemory,
        ReadOnly,
        OperationInterrupted,
        SystemIoFailure,
        DatabaseCorrupt,
        NotFound,
        DiskFull,
        CannotOpen,
        FileLockingProtocolFailed,
        SchemaChanged,
        TooBig,
        ConstraintViolation,
        TypeMismatch,
        ApiMisuse,
        NoLargeFileSupport,
        AuthorizationForStatementDenied,
        ParameterOutOfRange,
        NotADatabase,
        Unknown,
    }

    /// A result code with its extended code, as in `SqliteFailure`.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct Error {
        pub code: ErrorCode,
        pub extended_code: i32,
    }

    impl Error {
        /// The error for SQLite result code `result_code` (primary or extended).
        #[must_use]
        pub fn new(result_code: i32) -> Self {
            Self {
                code: code_of(result_code & 0xff),
                extended_code: result_code,
            }
        }
    }

    impl fmt::Display for Error {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(
                f,
                "Error code {}: {}",
                self.extended_code,
                code_to_str(self.extended_code)
            )
        }
    }

    impl std::error::Error for Error {}

    /// SQLite's text for a result code, primary or extended.
    #[must_use]
    pub const fn code_to_str(code: i32) -> &'static str {
        fsqlite_error::ErrorCode::message(code)
    }

    const fn code_of(primary: i32) -> ErrorCode {
        match primary {
            SQLITE_INTERNAL => ErrorCode::InternalMalfunction,
            SQLITE_PERM => ErrorCode::PermissionDenied,
            SQLITE_ABORT => ErrorCode::OperationAborted,
            SQLITE_BUSY => ErrorCode::DatabaseBusy,
            SQLITE_LOCKED => ErrorCode::DatabaseLocked,
            SQLITE_NOMEM => ErrorCode::OutOfMemory,
            SQLITE_READONLY => ErrorCode::ReadOnly,
            SQLITE_INTERRUPT => ErrorCode::OperationInterrupted,
            SQLITE_IOERR => ErrorCode::SystemIoFailure,
            SQLITE_CORRUPT => ErrorCode::DatabaseCorrupt,
            SQLITE_NOTFOUND => ErrorCode::NotFound,
            SQLITE_FULL => ErrorCode::DiskFull,
            SQLITE_CANTOPEN => ErrorCode::CannotOpen,
            SQLITE_PROTOCOL => ErrorCode::FileLockingProtocolFailed,
            SQLITE_SCHEMA => ErrorCode::SchemaChanged,
            SQLITE_TOOBIG => ErrorCode::TooBig,
            SQLITE_CONSTRAINT => ErrorCode::ConstraintViolation,
            SQLITE_MISMATCH => ErrorCode::TypeMismatch,
            SQLITE_MISUSE => ErrorCode::ApiMisuse,
            SQLITE_NOLFS => ErrorCode::NoLargeFileSupport,
            SQLITE_AUTH => ErrorCode::AuthorizationForStatementDenied,
            SQLITE_RANGE => ErrorCode::ParameterOutOfRange,
            SQLITE_NOTADB => ErrorCode::NotADatabase,
            _ => ErrorCode::Unknown,
        }
    }

    pub const SQLITE_OK: i32 = 0;
    pub const SQLITE_ERROR: i32 = 1;
    pub const SQLITE_INTERNAL: i32 = 2;
    pub const SQLITE_PERM: i32 = 3;
    pub const SQLITE_ABORT: i32 = 4;
    pub const SQLITE_BUSY: i32 = 5;
    pub const SQLITE_LOCKED: i32 = 6;
    pub const SQLITE_NOMEM: i32 = 7;
    pub const SQLITE_READONLY: i32 = 8;
    pub const SQLITE_INTERRUPT: i32 = 9;
    pub const SQLITE_IOERR: i32 = 10;
    pub const SQLITE_CORRUPT: i32 = 11;
    pub const SQLITE_NOTFOUND: i32 = 12;
    pub const SQLITE_FULL: i32 = 13;
    pub const SQLITE_CANTOPEN: i32 = 14;
    pub const SQLITE_PROTOCOL: i32 = 15;
    pub const SQLITE_EMPTY: i32 = 16;
    pub const SQLITE_SCHEMA: i32 = 17;
    pub const SQLITE_TOOBIG: i32 = 18;
    pub const SQLITE_CONSTRAINT: i32 = 19;
    pub const SQLITE_MISMATCH: i32 = 20;
    pub const SQLITE_MISUSE: i32 = 21;
    pub const SQLITE_NOLFS: i32 = 22;
    pub const SQLITE_AUTH: i32 = 23;
    pub const SQLITE_FORMAT: i32 = 24;
    pub const SQLITE_RANGE: i32 = 25;
    pub const SQLITE_NOTADB: i32 = 26;
    pub const SQLITE_NOTICE: i32 = 27;
    pub const SQLITE_WARNING: i32 = 28;
    pub const SQLITE_ROW: i32 = 100;
    pub const SQLITE_DONE: i32 = 101;

    // The extended codes: a primary code, and a number of its own above it.
    pub const SQLITE_ERROR_MISSING_COLLSEQ: i32 = SQLITE_ERROR | (1 << 8);
    pub const SQLITE_ERROR_RETRY: i32 = SQLITE_ERROR | (2 << 8);
    pub const SQLITE_ERROR_SNAPSHOT: i32 = SQLITE_ERROR | (3 << 8);
    pub const SQLITE_ERROR_RESERVESIZE: i32 = SQLITE_ERROR | (4 << 8);
    pub const SQLITE_ERROR_KEY: i32 = SQLITE_ERROR | (5 << 8);
    pub const SQLITE_ERROR_UNABLE: i32 = SQLITE_ERROR | (6 << 8);
    pub const SQLITE_IOERR_READ: i32 = SQLITE_IOERR | (1 << 8);
    pub const SQLITE_IOERR_SHORT_READ: i32 = SQLITE_IOERR | (2 << 8);
    pub const SQLITE_IOERR_WRITE: i32 = SQLITE_IOERR | (3 << 8);
    pub const SQLITE_IOERR_FSYNC: i32 = SQLITE_IOERR | (4 << 8);
    pub const SQLITE_IOERR_DIR_FSYNC: i32 = SQLITE_IOERR | (5 << 8);
    pub const SQLITE_IOERR_TRUNCATE: i32 = SQLITE_IOERR | (6 << 8);
    pub const SQLITE_IOERR_FSTAT: i32 = SQLITE_IOERR | (7 << 8);
    pub const SQLITE_IOERR_UNLOCK: i32 = SQLITE_IOERR | (8 << 8);
    pub const SQLITE_IOERR_RDLOCK: i32 = SQLITE_IOERR | (9 << 8);
    pub const SQLITE_IOERR_DELETE: i32 = SQLITE_IOERR | (10 << 8);
    pub const SQLITE_IOERR_BLOCKED: i32 = SQLITE_IOERR | (11 << 8);
    pub const SQLITE_IOERR_NOMEM: i32 = SQLITE_IOERR | (12 << 8);
    pub const SQLITE_IOERR_ACCESS: i32 = SQLITE_IOERR | (13 << 8);
    pub const SQLITE_IOERR_CHECKRESERVEDLOCK: i32 = SQLITE_IOERR | (14 << 8);
    pub const SQLITE_IOERR_LOCK: i32 = SQLITE_IOERR | (15 << 8);
    pub const SQLITE_IOERR_CLOSE: i32 = SQLITE_IOERR | (16 << 8);
    pub const SQLITE_IOERR_DIR_CLOSE: i32 = SQLITE_IOERR | (17 << 8);
    pub const SQLITE_IOERR_SHMOPEN: i32 = SQLITE_IOERR | (18 << 8);
    pub const SQLITE_IOERR_SHMSIZE: i32 = SQLITE_IOERR | (19 << 8);
    pub const SQLITE_IOERR_SHMLOCK: i32 = SQLITE_IOERR | (20 << 8);
    pub const SQLITE_IOERR_SHMMAP: i32 = SQLITE_IOERR | (21 << 8);
    pub const SQLITE_IOERR_SEEK: i32 = SQLITE_IOERR | (22 << 8);
    pub const SQLITE_IOERR_DELETE_NOENT: i32 = SQLITE_IOERR | (23 << 8);
    pub const SQLITE_IOERR_MMAP: i32 = SQLITE_IOERR | (24 << 8);
    pub const SQLITE_IOERR_GETTEMPPATH: i32 = SQLITE_IOERR | (25 << 8);
    pub const SQLITE_IOERR_CONVPATH: i32 = SQLITE_IOERR | (26 << 8);
    pub const SQLITE_IOERR_VNODE: i32 = SQLITE_IOERR | (27 << 8);
    pub const SQLITE_IOERR_AUTH: i32 = SQLITE_IOERR | (28 << 8);
    pub const SQLITE_IOERR_BEGIN_ATOMIC: i32 = SQLITE_IOERR | (29 << 8);
    pub const SQLITE_IOERR_COMMIT_ATOMIC: i32 = SQLITE_IOERR | (30 << 8);
    pub const SQLITE_IOERR_ROLLBACK_ATOMIC: i32 = SQLITE_IOERR | (31 << 8);
    pub const SQLITE_IOERR_DATA: i32 = SQLITE_IOERR | (32 << 8);
    pub const SQLITE_IOERR_CORRUPTFS: i32 = SQLITE_IOERR | (33 << 8);
    pub const SQLITE_IOERR_IN_PAGE: i32 = SQLITE_IOERR | (34 << 8);
    pub const SQLITE_IOERR_BADKEY: i32 = SQLITE_IOERR | (35 << 8);
    pub const SQLITE_IOERR_CODEC: i32 = SQLITE_IOERR | (36 << 8);
    pub const SQLITE_LOCKED_SHAREDCACHE: i32 = SQLITE_LOCKED | (1 << 8);
    pub const SQLITE_LOCKED_VTAB: i32 = SQLITE_LOCKED | (2 << 8);
    pub const SQLITE_BUSY_RECOVERY: i32 = SQLITE_BUSY | (1 << 8);
    pub const SQLITE_BUSY_SNAPSHOT: i32 = SQLITE_BUSY | (2 << 8);
    pub const SQLITE_BUSY_TIMEOUT: i32 = SQLITE_BUSY | (3 << 8);
    pub const SQLITE_CANTOPEN_NOTEMPDIR: i32 = SQLITE_CANTOPEN | (1 << 8);
    pub const SQLITE_CANTOPEN_ISDIR: i32 = SQLITE_CANTOPEN | (2 << 8);
    pub const SQLITE_CANTOPEN_FULLPATH: i32 = SQLITE_CANTOPEN | (3 << 8);
    pub const SQLITE_CANTOPEN_CONVPATH: i32 = SQLITE_CANTOPEN | (4 << 8);
    pub const SQLITE_CANTOPEN_DIRTYWAL: i32 = SQLITE_CANTOPEN | (5 << 8);
    pub const SQLITE_CANTOPEN_SYMLINK: i32 = SQLITE_CANTOPEN | (6 << 8);
    pub const SQLITE_CORRUPT_VTAB: i32 = SQLITE_CORRUPT | (1 << 8);
    pub const SQLITE_CORRUPT_SEQUENCE: i32 = SQLITE_CORRUPT | (2 << 8);
    pub const SQLITE_CORRUPT_INDEX: i32 = SQLITE_CORRUPT | (3 << 8);
    pub const SQLITE_READONLY_RECOVERY: i32 = SQLITE_READONLY | (1 << 8);
    pub const SQLITE_READONLY_CANTLOCK: i32 = SQLITE_READONLY | (2 << 8);
    pub const SQLITE_READONLY_ROLLBACK: i32 = SQLITE_READONLY | (3 << 8);
    pub const SQLITE_READONLY_DBMOVED: i32 = SQLITE_READONLY | (4 << 8);
    pub const SQLITE_READONLY_CANTINIT: i32 = SQLITE_READONLY | (5 << 8);
    pub const SQLITE_READONLY_DIRECTORY: i32 = SQLITE_READONLY | (6 << 8);
    pub const SQLITE_ABORT_ROLLBACK: i32 = SQLITE_ABORT | (2 << 8);
    pub const SQLITE_CONSTRAINT_CHECK: i32 = SQLITE_CONSTRAINT | (1 << 8);
    pub const SQLITE_CONSTRAINT_COMMITHOOK: i32 = SQLITE_CONSTRAINT | (2 << 8);
    pub const SQLITE_CONSTRAINT_FOREIGNKEY: i32 = SQLITE_CONSTRAINT | (3 << 8);
    pub const SQLITE_CONSTRAINT_FUNCTION: i32 = SQLITE_CONSTRAINT | (4 << 8);
    pub const SQLITE_CONSTRAINT_NOTNULL: i32 = SQLITE_CONSTRAINT | (5 << 8);
    pub const SQLITE_CONSTRAINT_PRIMARYKEY: i32 = SQLITE_CONSTRAINT | (6 << 8);
    pub const SQLITE_CONSTRAINT_TRIGGER: i32 = SQLITE_CONSTRAINT | (7 << 8);
    pub const SQLITE_CONSTRAINT_UNIQUE: i32 = SQLITE_CONSTRAINT | (8 << 8);
    pub const SQLITE_CONSTRAINT_VTAB: i32 = SQLITE_CONSTRAINT | (9 << 8);
    pub const SQLITE_CONSTRAINT_ROWID: i32 = SQLITE_CONSTRAINT | (10 << 8);
    pub const SQLITE_CONSTRAINT_PINNED: i32 = SQLITE_CONSTRAINT | (11 << 8);
    pub const SQLITE_CONSTRAINT_DATATYPE: i32 = SQLITE_CONSTRAINT | (12 << 8);
    pub const SQLITE_NOTICE_RECOVER_WAL: i32 = SQLITE_NOTICE | (1 << 8);
    pub const SQLITE_NOTICE_RECOVER_ROLLBACK: i32 = SQLITE_NOTICE | (2 << 8);
    pub const SQLITE_NOTICE_RBU: i32 = SQLITE_NOTICE | (3 << 8);
    pub const SQLITE_WARNING_AUTOINDEX: i32 = SQLITE_WARNING | (1 << 8);
    pub const SQLITE_AUTH_USER: i32 = SQLITE_AUTH | (1 << 8);
    pub const SQLITE_OK_LOAD_PERMANENTLY: i32 = SQLITE_OK | (1 << 8);
    pub const SQLITE_OK_SYMLINK: i32 = SQLITE_OK | (2 << 8);

    // What `super::limits` counts.
    pub const SQLITE_LIMIT_LENGTH: i32 = 0;
    pub const SQLITE_LIMIT_SQL_LENGTH: i32 = 1;
    pub const SQLITE_LIMIT_COLUMN: i32 = 2;
    pub const SQLITE_LIMIT_EXPR_DEPTH: i32 = 3;
    pub const SQLITE_LIMIT_COMPOUND_SELECT: i32 = 4;
    pub const SQLITE_LIMIT_VDBE_OP: i32 = 5;
    pub const SQLITE_LIMIT_FUNCTION_ARG: i32 = 6;
    pub const SQLITE_LIMIT_ATTACHED: i32 = 7;
    pub const SQLITE_LIMIT_LIKE_PATTERN_LENGTH: i32 = 8;
    pub const SQLITE_LIMIT_VARIABLE_NUMBER: i32 = 9;
    pub const SQLITE_LIMIT_TRIGGER_DEPTH: i32 = 10;
    pub const SQLITE_LIMIT_WORKER_THREADS: i32 = 11;
    pub const SQLITE_LIMIT_PARSER_DEPTH: i32 = 12;
    pub const SQLITE_LIMIT_SCHEMA: i32 = 13;
    pub const SQLITE_LIMIT_TRIGGER_STEPS: i32 = 14;

    // The switches of `super::config`.
    pub const SQLITE_DBCONFIG_ENABLE_FKEY: i32 = 1002;
    pub const SQLITE_DBCONFIG_ENABLE_TRIGGER: i32 = 1003;
    pub const SQLITE_DBCONFIG_ENABLE_FTS3_TOKENIZER: i32 = 1004;
    pub const SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE: i32 = 1006;
    pub const SQLITE_DBCONFIG_ENABLE_QPSG: i32 = 1007;
    pub const SQLITE_DBCONFIG_TRIGGER_EQP: i32 = 1008;
    pub const SQLITE_DBCONFIG_RESET_DATABASE: i32 = 1009;
    pub const SQLITE_DBCONFIG_DEFENSIVE: i32 = 1010;
    pub const SQLITE_DBCONFIG_WRITABLE_SCHEMA: i32 = 1011;
    pub const SQLITE_DBCONFIG_LEGACY_ALTER_TABLE: i32 = 1012;
    pub const SQLITE_DBCONFIG_DQS_DML: i32 = 1013;
    pub const SQLITE_DBCONFIG_DQS_DDL: i32 = 1014;
    pub const SQLITE_DBCONFIG_ENABLE_VIEW: i32 = 1015;
    pub const SQLITE_DBCONFIG_LEGACY_FILE_FORMAT: i32 = 1016;
    pub const SQLITE_DBCONFIG_TRUSTED_SCHEMA: i32 = 1017;
    pub const SQLITE_DBCONFIG_STMT_SCANSTATUS: i32 = 1018;
    pub const SQLITE_DBCONFIG_REVERSE_SCANORDER: i32 = 1019;
    pub const SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE: i32 = 1020;
    pub const SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE: i32 = 1021;
    pub const SQLITE_DBCONFIG_ENABLE_COMMENTS: i32 = 1022;
    pub const SQLITE_DBCONFIG_FP_DIGITS: i32 = 1023;

    // The modes of `super::wal`.
    pub const SQLITE_CHECKPOINT_NOOP: i32 = -1;
    pub const SQLITE_CHECKPOINT_PASSIVE: i32 = 0;
    pub const SQLITE_CHECKPOINT_FULL: i32 = 1;
    pub const SQLITE_CHECKPOINT_RESTART: i32 = 2;
    pub const SQLITE_CHECKPOINT_TRUNCATE: i32 = 3;

    // The events of `super::trace`.
    pub const SQLITE_TRACE_STMT: u32 = 1;
    pub const SQLITE_TRACE_PROFILE: u32 = 2;
    pub const SQLITE_TRACE_ROW: u32 = 4;
    pub const SQLITE_TRACE_CLOSE: u32 = 8;
}

/// What this module and the C library decide alike about a statement or a
/// connection, in terms of the engine. No part of the API.
#[doc(hidden)]
pub mod shared {
    use fsqlite_ast::{PragmaStatement, Statement, TransactionMode};
    use fsqlite_error::FrankenError;
    use fsqlite_parser::{Lexer, TokenKind};
    use fsqlite_types::limits;
    use fsqlite_types::value::{SqliteValue, format_sqlite_float_g};

    use super::{block_on, ffi};
    use crate::{BackupStep, Connection, OnlineBackup, TransactionState};

    /// The name of the one file system that a program can ask for.
    pub const PLATFORM_VFS: &str = if cfg!(windows) { "win32" } else { "unix" };

    /// What a statement does with the connection's transaction.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TransactionUse {
        Read,
        Write,
        Begin,
        Commit,
        Rollback,
        Savepoint,
        Release,
    }

    impl TransactionUse {
        #[must_use]
        pub fn of(statement: &Statement) -> Self {
            match statement {
                Statement::Begin(_) => Self::Begin,
                Statement::Commit => Self::Commit,
                Statement::Rollback(_) => Self::Rollback,
                Statement::Savepoint(_) => Self::Savepoint,
                Statement::Release(_) => Self::Release,
                statement if is_read_only(statement) => Self::Read,
                _ => Self::Write,
            }
        }
    }

    /// Whether SQLite calls `statement` read-only: running it changes no
    /// database file directly. A transaction's COMMIT counts as read-only, as
    /// do the pragmas that only change the connection.
    #[must_use]
    pub fn is_read_only(statement: &Statement) -> bool {
        match statement {
            Statement::Select(_)
            | Statement::Commit
            | Statement::Rollback(_)
            | Statement::Savepoint(_)
            | Statement::Release(_)
            | Statement::Attach(_)
            | Statement::Detach(_) => true,
            Statement::Begin(begin) => !matches!(
                begin.mode,
                Some(TransactionMode::Immediate | TransactionMode::Exclusive)
            ),
            Statement::Pragma(pragma) => !pragma_writes(pragma),
            Statement::Explain { stmt, .. } => is_read_only(stmt),
            _ => false,
        }
    }

    fn pragma_writes(pragma: &PragmaStatement) -> bool {
        let is = |names: &[&str]| {
            names
                .iter()
                .any(|name| pragma.name.name.eq_ignore_ascii_case(name))
        };
        is(&["journal_mode", "wal_checkpoint", "incremental_vacuum"])
            || pragma.value.is_some()
                && is(&[
                    "application_id",
                    "auto_vacuum",
                    "default_cache_size",
                    "schema_version",
                    "user_version",
                ])
    }

    /// 1 for `EXPLAIN`, 2 for `EXPLAIN QUERY PLAN`, and 0 for the rest.
    #[must_use]
    pub fn explain_mode(statement: &Statement) -> i32 {
        match statement {
            Statement::Explain { query_plan, .. } => 1 + i32::from(*query_plan),
            _ => 0,
        }
    }

    /// Whether it is for a busy handler to say if the statement that failed
    /// with `error` is tried again. `in_transaction` is whether there was a
    /// transaction before it ran.
    ///
    /// As in SQLite the handler decides where this connection holds nothing
    /// that others wait for, so that two of them cannot wait for each other:
    /// for a statement outside of a transaction, and for the commit of one,
    /// unless that has lost a conflict. `PRAGMA busy_timeout` takes the place
    /// of a handler.
    pub fn is_for_busy_handler(
        conn: &Connection,
        error: &FrankenError,
        in_transaction: bool,
        statement: impl FnOnce() -> TransactionUse,
    ) -> bool {
        let locked = if in_transaction {
            matches!(
                error,
                FrankenError::Busy
                    | FrankenError::BusyRecovery
                    | FrankenError::DatabaseLocked { .. }
                    | FrankenError::LockFailed { .. }
            ) && conn.in_transaction()
                && matches!(
                    statement(),
                    TransactionUse::Commit | TransactionUse::Release
                )
        } else {
            error.extended_error_code() & 0xFF == ffi::SQLITE_BUSY
        };
        locked && conn.busy_timeout_ms() == 0
    }

    /// One value for each `SQLITE_LIMIT_*` category, in their order.
    pub type Limits = [i32; 15];

    /// The engine's own limits.
    pub const ENGINE_LIMITS: Limits = [
        limits::MAX_LENGTH as i32,
        limits::MAX_SQL_LENGTH as i32,
        limits::MAX_COLUMN as i32,
        limits::MAX_EXPR_DEPTH as i32,
        limits::MAX_COMPOUND_SELECT as i32,
        limits::MAX_VDBE_OP as i32,
        limits::MAX_FUNCTION_ARG as i32,
        limits::MAX_ATTACHED as i32,
        limits::MAX_LIKE_PATTERN_LENGTH as i32,
        limits::MAX_VARIABLE_NUMBER as i32,
        limits::MAX_TRIGGER_DEPTH as i32,
        0,
        limits::MAX_PARSER_DEPTH as i32,
        10_000_000,
        65_000,
    ];

    /// The smallest value that `SQLITE_LIMIT_LENGTH` can be given.
    pub const MIN_LENGTH_LIMIT: i32 = 30;

    /// Read the limit of `category` and, unless `value` is negative, change it.
    /// `None` if there is no such category.
    ///
    /// The limits on the length of a value, the length of a statement and the
    /// number of its parameters follow. The others are fixed in the engine and
    /// ignore a new value.
    pub fn change_limit(limits: &mut Limits, category: i32, value: i32) -> Option<i32> {
        let index = usize::try_from(category).ok()?;
        let maximum = *ENGINE_LIMITS.get(index)?;
        let previous = limits[index];
        match category {
            _ if value < 0 => {}
            ffi::SQLITE_LIMIT_LENGTH => limits[index] = value.clamp(MIN_LENGTH_LIMIT, maximum),
            ffi::SQLITE_LIMIT_SQL_LENGTH | ffi::SQLITE_LIMIT_VARIABLE_NUMBER => {
                limits[index] = value.min(maximum);
            }
            _ => {}
        }
        Some(previous)
    }

    /// The limit of `category`, which must be one of the `SQLITE_LIMIT_*`.
    #[must_use]
    pub fn limit(limits: &Limits, category: i32) -> usize {
        usize::try_from(limits[category as usize]).unwrap_or_default()
    }

    /// Whether `value` is longer than `limits` allow.
    #[must_use]
    pub fn is_too_long(limits: &Limits, value: &SqliteValue) -> bool {
        let length = match value {
            SqliteValue::Text(text) => text.len(),
            SqliteValue::Blob(bytes) => bytes.len(),
            _ => return false,
        };
        length > limit(limits, ffi::SQLITE_LIMIT_LENGTH)
    }

    /// Refuse the statement `sql`, whose largest parameter is `parameters`, if
    /// it is over `limits`.
    pub fn check_statement(
        limits: &Limits,
        sql: &str,
        parameters: usize,
    ) -> Result<(), FrankenError> {
        if sql.len() > limit(limits, ffi::SQLITE_LIMIT_SQL_LENGTH) {
            return Err(FrankenError::TooBig);
        }
        let most = limit(limits, ffi::SQLITE_LIMIT_VARIABLE_NUMBER);
        if parameters <= most {
            return Ok(());
        }
        let numbered_past = Lexer::tokenize(sql)
            .iter()
            .any(|token| matches!(token.kind, TokenKind::QuestionNum(n) if n as usize > most));
        Err(FrankenError::function_error(if numbered_past {
            format!("variable number must be between ?1 and ?{most}")
        } else {
            "too many SQL variables".to_owned()
        }))
    }

    /// Set the switch `option`, one of the `SQLITE_DBCONFIG_*` from
    /// `ENABLE_FKEY` on except `NO_CKPT_ON_CLOSE`, unless `wanted` is negative,
    /// and return its state. `None` if the engine has only the other state.
    pub fn configure(
        conn: &Connection,
        option: i32,
        wanted: i32,
    ) -> Result<Option<i32>, FrankenError> {
        let pragma = match option {
            ffi::SQLITE_DBCONFIG_DQS_DML | ffi::SQLITE_DBCONFIG_DQS_DDL => {
                let mut allowed = conn.double_quoted_strings();
                let switch = if option == ffi::SQLITE_DBCONFIG_DQS_DML {
                    &mut allowed.statements
                } else {
                    &mut allowed.definitions
                };
                if wanted >= 0 {
                    *switch = wanted != 0;
                }
                let state = i32::from(*switch);
                conn.set_double_quoted_strings(allowed);
                return Ok(Some(state));
            }
            ffi::SQLITE_DBCONFIG_ENABLE_FKEY => "foreign_keys",
            ffi::SQLITE_DBCONFIG_WRITABLE_SCHEMA => "writable_schema",
            ffi::SQLITE_DBCONFIG_LEGACY_ALTER_TABLE => "legacy_alter_table",
            ffi::SQLITE_DBCONFIG_TRUSTED_SCHEMA => "trusted_schema",
            ffi::SQLITE_DBCONFIG_REVERSE_SCANORDER => "reverse_unordered_selects",
            _ => {
                let fixed = match option {
                    ffi::SQLITE_DBCONFIG_FP_DIGITS => 17,
                    ffi::SQLITE_DBCONFIG_ENABLE_TRIGGER
                    | ffi::SQLITE_DBCONFIG_ENABLE_VIEW
                    | ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE
                    | ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE
                    | ffi::SQLITE_DBCONFIG_ENABLE_COMMENTS => 1,
                    _ => 0,
                };
                let unchanged = wanted < 0
                    || if option == ffi::SQLITE_DBCONFIG_FP_DIGITS {
                        wanted == fixed
                    } else {
                        i32::from(wanted != 0) == fixed
                    };
                return Ok(unchanged.then_some(fixed));
            }
        };
        if wanted >= 0 {
            let value = if wanted == 0 { "OFF" } else { "ON" };
            block_on(conn.execute(&format!("PRAGMA {pragma} = {value}")))?;
        }
        let rows = block_on(conn.query(&format!("PRAGMA {pragma}")))?;
        let state = rows
            .first()
            .and_then(|row| row.get(0))
            .is_some_and(|value| value.to_integer() != 0);
        Ok(Some(i32::from(state)))
    }

    /// What a checkpoint did.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Checkpointed {
        /// Whether another connection kept a database from being finished.
        pub busy: bool,
        /// The frames in the WAL of the first database, or -1 without a WAL.
        pub frames: i32,
        /// How many of them are in its file now, or -1 without a WAL.
        pub copied: i32,
    }

    impl Checkpointed {
        /// Before anything is known.
        pub const NOTHING: Self = Self {
            busy: false,
            frames: -1,
            copied: -1,
        };
    }

    /// Checkpoint the database `name`, or all of them, in `mode`, which is one
    /// of the words that `PRAGMA wal_checkpoint` takes. `result` also tells
    /// what was done before an error.
    pub fn checkpoint(
        conn: &Connection,
        name: Option<&str>,
        mode: &str,
        result: &mut Checkpointed,
    ) -> Result<(), FrankenError> {
        *result = Checkpointed::NOTHING;
        let mut databases = conn.databases();
        if let Some(name) = name.filter(|name| !name.is_empty()) {
            databases.retain(|database| database.name.eq_ignore_ascii_case(name));
            if databases.is_empty() {
                let message = format!("unknown database: {name}");
                return Err(FrankenError::function_error(message));
            }
        }
        for (index, database) in databases.iter().enumerate() {
            if conn.transaction_state(Some(&database.name)) != Some(TransactionState::None) {
                return Err(FrankenError::FunctionResultCode {
                    code: ffi::SQLITE_LOCKED,
                    message: ffi::code_to_str(ffi::SQLITE_LOCKED).to_owned(),
                });
            }
            let name = super::quote_identifier(&database.name);
            let sql = format!("PRAGMA {name}.wal_checkpoint({mode})");
            let rows = block_on(conn.query(&sql))?;
            let count = |column: usize| match rows.first().and_then(|row| row.get(column)) {
                Some(SqliteValue::Integer(count)) => i32::try_from(*count).unwrap_or(i32::MAX),
                _ => -1,
            };
            result.busy |= count(0) == 1;
            if index == 0 {
                (result.frames, result.copied) = (count(1), count(2));
            }
        }
        Ok(())
    }

    /// Copy a whole database over another one.
    fn copy_database(
        source: &Connection,
        source_name: &str,
        destination: &Connection,
        destination_name: &str,
    ) -> Result<(), FrankenError> {
        let mut backup = OnlineBackup::new(source, source_name, destination, destination_name)?;
        match block_on(backup.step(-1))? {
            BackupStep::Done => Ok(()),
            BackupStep::More | BackupStep::Busy => Err(FrankenError::Busy),
        }
    }

    /// The bytes that the database `schema` would have as a file. It is a file
    /// in rollback-journal mode, which SQLite can deserialize, also where the
    /// database itself uses a WAL.
    pub fn database_image(conn: &Connection, schema: &str) -> Result<Vec<u8>, FrankenError> {
        let mut copy = block_on(Connection::open(":memory:"))?;
        copy_database(conn, schema, &copy, "main")?;
        let image = block_on(copy.export_bytes())?;
        block_on(copy.close_in_place())?;
        Ok(image)
    }

    /// Replace the contents of the database `schema`, which must be in memory,
    /// with those of a database file whose bytes are `image`.
    pub fn load_image(
        conn: &Connection,
        schema: &str,
        image: &[u8],
        read_only: bool,
    ) -> Result<(), FrankenError> {
        let database = conn
            .databases()
            .into_iter()
            .find(|database| database.name.eq_ignore_ascii_case(schema))
            .ok_or_else(|| FrankenError::function_error(format!("unknown database {schema}")))?;
        if database.file.is_some_and(|file| !file.is_empty()) {
            return Err(FrankenError::not_implemented(
                "deserializing into a database that is a file",
            ));
        }
        let mut source = if image.is_empty() {
            block_on(Connection::open(":memory:"))?
        } else {
            block_on(Connection::import_bytes(image))?
        };
        copy_database(&source, "main", conn, schema)?;
        block_on(source.close_in_place())?;
        if read_only {
            block_on(conn.execute("PRAGMA query_only = ON"))?;
        }
        Ok(())
    }

    /// The statement `sql` with a literal in place of each parameter:
    /// `push_literal` appends that of a slot, counted from zero, and
    /// `slot_named` finds the one of a parameter with a name.
    pub fn expanded_sql(
        sql: &str,
        slot_named: impl Fn(&str) -> Option<usize>,
        mut push_literal: impl FnMut(usize, &mut Vec<u8>),
    ) -> Vec<u8> {
        let mut text = Vec::with_capacity(sql.len());
        let mut copied = 0;
        let mut next = 0;
        for token in Lexer::tokenize(sql) {
            let span = token.span.start as usize..token.span.end as usize;
            let slot = match token.kind {
                TokenKind::Question => Some(next),
                TokenKind::QuestionNum(number) => (number as usize).checked_sub(1),
                TokenKind::ColonParam(_)
                | TokenKind::AtParam(_)
                | TokenKind::DollarParam(_)
                | TokenKind::HashParam(_) => slot_named(&sql[span.clone()]),
                _ => None,
            };
            let Some(slot) = slot else {
                continue;
            };
            next = next.max(slot + 1);
            text.extend_from_slice(&sql.as_bytes()[copied..span.start]);
            copied = span.end;
            push_literal(slot, &mut text);
        }
        text.extend_from_slice(&sql.as_bytes()[copied..]);
        text
    }

    /// Append `value` as an SQL literal.
    pub fn push_literal(value: &SqliteValue, text: &mut Vec<u8>) {
        match value {
            SqliteValue::Null => text.extend_from_slice(b"NULL"),
            SqliteValue::Integer(value) => text.extend_from_slice(value.to_string().as_bytes()),
            SqliteValue::Float(value) => {
                text.extend_from_slice(format_sqlite_float_g(*value, 15).as_bytes());
            }
            SqliteValue::Text(value) => {
                text.push(b'\'');
                for &byte in value
                    .as_bytes_direct()
                    .iter()
                    .take_while(|&&byte| byte != 0)
                {
                    if byte == b'\'' {
                        text.push(b'\'');
                    }
                    text.push(byte);
                }
                text.push(b'\'');
            }
            SqliteValue::Blob(bytes) => {
                text.extend_from_slice(b"x'");
                for byte in bytes.iter() {
                    text.extend_from_slice(format!("{byte:02x}").as_bytes());
                }
                text.push(b'\'');
            }
        }
    }
}

/// Errors, with the variants of `rusqlite::Error` that applications match.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The engine failed; the message is the engine's.
    SqliteFailure(ffi::Error, Option<String>),
    /// SQL text failed to prepare at a token whose byte offset is known: an
    /// unrecognized token, `near "X": syntax error`, or a name that means
    /// nothing there.
    SqlInputError {
        /// The error code (`SQLITE_ERROR`).
        error: ffi::Error,
        /// The engine's message.
        msg: String,
        /// The text of the failing preparation: the input from the start of
        /// the statement that failed, as rusqlite prepares one at a time.
        sql: String,
        /// The byte offset of the offending token in `sql`.
        offset: i32,
    },
    /// A value could not be converted from its SQL type.
    FromSqlConversionFailure(
        usize,
        types::Type,
        Box<dyn std::error::Error + Send + Sync + 'static>,
    ),
    /// An integer column value does not fit the requested type.
    IntegralValueOutOfRange(usize, i64),
    /// TEXT that is not UTF-8 was read as a string, from the column of this
    /// index.
    Utf8Error(usize, std::str::Utf8Error),
    /// A name passed to an API contains an embedded NUL byte.
    NulError(std::ffi::NulError),
    /// A named parameter that the statement does not have.
    InvalidParameterName(String),
    /// A path that is not valid UTF-8.
    InvalidPath(PathBuf),
    /// `execute` ran a statement that returned rows.
    ExecuteReturnedResults,
    /// `query_row` found no row.
    QueryReturnedNoRows,
    /// `query_one` found more than one row.
    QueryReturnedMoreThanOneRow,
    /// A column index past the last column.
    InvalidColumnIndex(usize),
    /// A column name the statement does not have.
    InvalidColumnName(String),
    /// A column value of a type the requested Rust type does not accept.
    InvalidColumnType(usize, String, types::Type),
    /// `insert` changed a number of rows other than one.
    StatementChangedRows(usize),
    /// A parameter value could not be converted to SQL.
    ToSqlConversionFailure(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// The query is not read-only.
    InvalidQuery,
    /// More than one statement where one was expected.
    MultipleStatement,
    /// A positional read or write beyond the end of a [`blob::Blob`].
    BlobSizeError,
    /// The number of parameters given, then the number the statement has.
    InvalidParameterCount(usize, usize),
    /// A user-defined function's argument has a type its requested Rust type
    /// does not accept ([`functions::Context::get`]).
    InvalidFunctionParameterType(usize, types::Type),
    /// An error a user-defined function returns for its own reasons.
    UserFunctionError(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// A user-defined function panicked.
    UnwindingPanic,
    /// [`functions::Context::get_aux`] asked for data of another type than
    /// was stored.
    GetAuxWrongType,
    /// The number of a database that is not open ([`Connection::db_name`]).
    InvalidDatabaseIndex(usize),
}

impl PartialEq for Error {
    /// Errors that carry another error of any type are never equal, as in
    /// rusqlite.
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SqliteFailure(e1, m1), Self::SqliteFailure(e2, m2)) => e1 == e2 && m1 == m2,
            (
                Self::SqlInputError {
                    error: e1,
                    msg: m1,
                    sql: s1,
                    offset: o1,
                },
                Self::SqlInputError {
                    error: e2,
                    msg: m2,
                    sql: s2,
                    offset: o2,
                },
            ) => e1 == e2 && m1 == m2 && s1 == s2 && o1 == o2,
            (Self::IntegralValueOutOfRange(i1, n1), Self::IntegralValueOutOfRange(i2, n2)) => {
                i1 == i2 && n1 == n2
            }
            (Self::Utf8Error(i1, e1), Self::Utf8Error(i2, e2)) => i1 == i2 && e1 == e2,
            (Self::NulError(e1), Self::NulError(e2)) => e1 == e2,
            (Self::InvalidPath(p1), Self::InvalidPath(p2)) => p1 == p2,
            (Self::InvalidParameterName(n1), Self::InvalidParameterName(n2))
            | (Self::InvalidColumnName(n1), Self::InvalidColumnName(n2)) => n1 == n2,
            (Self::InvalidColumnIndex(i1), Self::InvalidColumnIndex(i2))
            | (Self::StatementChangedRows(i1), Self::StatementChangedRows(i2))
            | (Self::InvalidDatabaseIndex(i1), Self::InvalidDatabaseIndex(i2)) => i1 == i2,
            (Self::InvalidColumnType(i1, n1, t1), Self::InvalidColumnType(i2, n2, t2)) => {
                i1 == i2 && t1 == t2 && n1 == n2
            }
            (Self::InvalidParameterCount(g1, n1), Self::InvalidParameterCount(g2, n2)) => {
                g1 == g2 && n1 == n2
            }
            (
                Self::InvalidFunctionParameterType(i1, t1),
                Self::InvalidFunctionParameterType(i2, t2),
            ) => i1 == i2 && t1 == t2,
            (Self::ExecuteReturnedResults, Self::ExecuteReturnedResults)
            | (Self::QueryReturnedNoRows, Self::QueryReturnedNoRows)
            | (Self::QueryReturnedMoreThanOneRow, Self::QueryReturnedMoreThanOneRow)
            | (Self::InvalidQuery, Self::InvalidQuery)
            | (Self::MultipleStatement, Self::MultipleStatement)
            | (Self::BlobSizeError, Self::BlobSizeError)
            | (Self::UnwindingPanic, Self::UnwindingPanic)
            | (Self::GetAuxWrongType, Self::GetAuxWrongType) => true,
            _ => false,
        }
    }
}

/// `std::result::Result` with this module's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// The engine's error, for [`Error::SqliteFailure`].
    #[must_use]
    pub const fn sqlite_error(&self) -> Option<&ffi::Error> {
        match self {
            Self::SqliteFailure(error, _) => Some(error),
            _ => None,
        }
    }

    /// The primary result code, for [`Error::SqliteFailure`].
    #[must_use]
    pub const fn sqlite_error_code(&self) -> Option<ErrorCode> {
        match self {
            Self::SqliteFailure(error, _) => Some(error.code),
            _ => None,
        }
    }

    /// The extended result code, for [`Error::SqliteFailure`].
    #[must_use]
    pub const fn sqlite_extended_error_code(&self) -> Option<i32> {
        match self {
            Self::SqliteFailure(error, _) => Some(error.extended_code),
            _ => None,
        }
    }
}

impl From<FrankenError> for Error {
    fn from(error: FrankenError) -> Self {
        match error {
            FrankenError::QueryReturnedNoRows => Self::QueryReturnedNoRows,
            other => Self::SqliteFailure(
                ffi::Error::new(other.extended_error_code()),
                Some(other.to_string()),
            ),
        }
    }
}

impl From<std::str::Utf8Error> for Error {
    fn from(error: std::str::Utf8Error) -> Self {
        Self::Utf8Error(UNKNOWN_COLUMN, error)
    }
}

impl From<std::ffi::NulError> for Error {
    fn from(error: std::ffi::NulError) -> Self {
        Self::NulError(error)
    }
}

impl From<types::FromSqlError> for Error {
    fn from(error: types::FromSqlError) -> Self {
        match error {
            types::FromSqlError::OutOfRange(value) => {
                Self::IntegralValueOutOfRange(UNKNOWN_COLUMN, value)
            }
            types::FromSqlError::InvalidBlobSize { .. } => {
                Self::FromSqlConversionFailure(UNKNOWN_COLUMN, types::Type::Blob, Box::new(error))
            }
            types::FromSqlError::Other(source) => {
                Self::FromSqlConversionFailure(UNKNOWN_COLUMN, types::Type::Null, source)
            }
            other => {
                Self::FromSqlConversionFailure(UNKNOWN_COLUMN, types::Type::Null, Box::new(other))
            }
        }
    }
}

const UNKNOWN_COLUMN: usize = usize::MAX;

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SqliteFailure(error, None) => write!(f, "{error}"),
            Self::SqliteFailure(_, Some(message)) => f.write_str(message),
            Self::SqlInputError {
                msg, sql, offset, ..
            } => write!(f, "{msg} in {sql} at offset {offset}"),
            Self::FromSqlConversionFailure(index, ty, error) => {
                if *index == UNKNOWN_COLUMN {
                    write!(f, "{error}")
                } else {
                    write!(
                        f,
                        "Conversion error from type {ty} at index: {index}, {error}"
                    )
                }
            }
            Self::IntegralValueOutOfRange(index, value) => {
                if *index == UNKNOWN_COLUMN {
                    write!(f, "Integer {value} out of range")
                } else {
                    write!(f, "Integer {value} out of range at index {index}")
                }
            }
            Self::Utf8Error(index, error) => {
                if *index == UNKNOWN_COLUMN {
                    write!(f, "{error}")
                } else {
                    write!(f, "{error} at index {index}")
                }
            }
            Self::NulError(error) => write!(f, "{error}"),
            Self::InvalidParameterName(name) => write!(f, "Invalid parameter name: {name}"),
            Self::InvalidPath(path) => write!(f, "Invalid path: {}", path.to_string_lossy()),
            Self::ExecuteReturnedResults => {
                f.write_str("Execute returned results - did you mean to call query?")
            }
            Self::QueryReturnedNoRows => f.write_str("Query returned no rows"),
            Self::QueryReturnedMoreThanOneRow => f.write_str("Query returned more than one row"),
            Self::InvalidColumnIndex(index) => write!(f, "Invalid column index: {index}"),
            Self::InvalidColumnName(name) => write!(f, "Invalid column name: {name}"),
            Self::InvalidColumnType(index, name, ty) => {
                write!(
                    f,
                    "Invalid column type {ty} at index: {index}, name: {name}"
                )
            }
            Self::StatementChangedRows(changed) => write!(f, "Query changed {changed} rows"),
            Self::ToSqlConversionFailure(error) => write!(f, "{error}"),
            Self::InvalidQuery => f.write_str("Query is not read-only"),
            Self::MultipleStatement => f.write_str("Multiple statements provided"),
            Self::BlobSizeError => f.write_str("Blob size is insufficient"),
            Self::InvalidParameterCount(given, needed) => write!(
                f,
                "Wrong number of parameters passed to query. Got {given}, needed {needed}"
            ),
            Self::InvalidFunctionParameterType(index, ty) => {
                write!(f, "Invalid function parameter type {ty} at index {index}")
            }
            Self::UserFunctionError(error) => error.fmt(f),
            Self::UnwindingPanic => f.write_str("unwinding panic"),
            Self::GetAuxWrongType => f.write_str("get_aux called with wrong type"),
            Self::InvalidDatabaseIndex(index) => write!(f, "Invalid database index: {index}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SqliteFailure(error, _) | Self::SqlInputError { error, .. } => Some(error),
            Self::Utf8Error(_, error) => Some(error),
            Self::NulError(error) => Some(error),
            Self::FromSqlConversionFailure(_, _, error)
            | Self::ToSqlConversionFailure(error)
            | Self::UserFunctionError(error) => Some(&**error),
            _ => None,
        }
    }
}

/// SQL values and the conversions between them and Rust types.
pub mod types {
    use std::borrow::Cow;
    use std::fmt;
    use std::rc::Rc;
    use std::sync::Arc;

    use super::{Error, Result};

    /// The storage class of a value.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub enum Type {
        Null,
        Integer,
        Real,
        Text,
        Blob,
    }

    impl fmt::Display for Type {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(match self {
                Self::Null => "Null",
                Self::Integer => "Integer",
                Self::Real => "Real",
                Self::Text => "Text",
                Self::Blob => "Blob",
            })
        }
    }

    /// The SQL NULL, as a parameter.
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    pub struct Null;

    /// An owned SQL value.
    #[derive(Clone, Debug, PartialEq)]
    pub enum Value {
        Null,
        Integer(i64),
        Real(f64),
        Text(String),
        Blob(Vec<u8>),
    }

    impl Value {
        #[must_use]
        pub const fn data_type(&self) -> Type {
            match self {
                Self::Null => Type::Null,
                Self::Integer(_) => Type::Integer,
                Self::Real(_) => Type::Real,
                Self::Text(_) => Type::Text,
                Self::Blob(_) => Type::Blob,
            }
        }
    }

    /// A borrowed SQL value. TEXT is bytes: SQLite does not promise UTF-8.
    #[derive(Copy, Clone, Debug, PartialEq)]
    pub enum ValueRef<'a> {
        Null,
        Integer(i64),
        Real(f64),
        Text(&'a [u8]),
        Blob(&'a [u8]),
    }

    impl<'a> ValueRef<'a> {
        #[must_use]
        pub const fn data_type(&self) -> Type {
            match self {
                ValueRef::Null => Type::Null,
                ValueRef::Integer(_) => Type::Integer,
                ValueRef::Real(_) => Type::Real,
                ValueRef::Text(_) => Type::Text,
                ValueRef::Blob(_) => Type::Blob,
            }
        }

        pub const fn as_i64(&self) -> FromSqlResult<i64> {
            match self {
                ValueRef::Integer(i) => Ok(*i),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub const fn as_i64_or_null(&self) -> FromSqlResult<Option<i64>> {
            match self {
                ValueRef::Null => Ok(None),
                ValueRef::Integer(i) => Ok(Some(*i)),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub const fn as_f64(&self) -> FromSqlResult<f64> {
            match self {
                ValueRef::Real(f) => Ok(*f),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub const fn as_f64_or_null(&self) -> FromSqlResult<Option<f64>> {
            match self {
                ValueRef::Null => Ok(None),
                ValueRef::Real(f) => Ok(Some(*f)),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub fn as_str(&self) -> FromSqlResult<&'a str> {
            match *self {
                ValueRef::Text(bytes) => Ok(std::str::from_utf8(bytes)?),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub fn as_str_or_null(&self) -> FromSqlResult<Option<&'a str>> {
            match *self {
                ValueRef::Null => Ok(None),
                _ => self.as_str().map(Some),
            }
        }

        pub const fn as_blob(&self) -> FromSqlResult<&'a [u8]> {
            match *self {
                ValueRef::Blob(bytes) => Ok(bytes),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        pub const fn as_blob_or_null(&self) -> FromSqlResult<Option<&'a [u8]>> {
            match *self {
                ValueRef::Null => Ok(None),
                ValueRef::Blob(bytes) => Ok(Some(bytes)),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        /// The bytes of TEXT or a BLOB.
        pub const fn as_bytes(&self) -> FromSqlResult<&'a [u8]> {
            match *self {
                ValueRef::Text(bytes) | ValueRef::Blob(bytes) => Ok(bytes),
                _ => Err(FromSqlError::InvalidType),
            }
        }

        /// The bytes of TEXT or a BLOB, or `None` for NULL.
        pub const fn as_bytes_or_null(&self) -> FromSqlResult<Option<&'a [u8]>> {
            match *self {
                ValueRef::Null => Ok(None),
                ValueRef::Text(bytes) | ValueRef::Blob(bytes) => Ok(Some(bytes)),
                _ => Err(FromSqlError::InvalidType),
            }
        }
    }

    impl TryFrom<ValueRef<'_>> for Value {
        type Error = FromSqlError;

        /// Fails for TEXT that is not UTF-8, which a `String` cannot hold.
        fn try_from(value: ValueRef<'_>) -> FromSqlResult<Self> {
            Ok(match value {
                ValueRef::Null => Self::Null,
                ValueRef::Integer(i) => Self::Integer(i),
                ValueRef::Real(f) => Self::Real(f),
                ValueRef::Text(bytes) => Self::Text(std::str::from_utf8(bytes)?.to_owned()),
                ValueRef::Blob(bytes) => Self::Blob(bytes.to_vec()),
            })
        }
    }

    impl<T: Into<Self>> From<Option<T>> for ValueRef<'_> {
        fn from(value: Option<T>) -> Self {
            value.map_or(ValueRef::Null, Into::into)
        }
    }

    impl<'a> From<&'a Value> for ValueRef<'a> {
        fn from(value: &'a Value) -> Self {
            match value {
                Value::Null => ValueRef::Null,
                Value::Integer(i) => ValueRef::Integer(*i),
                Value::Real(f) => ValueRef::Real(*f),
                Value::Text(text) => ValueRef::Text(text.as_bytes()),
                Value::Blob(bytes) => ValueRef::Blob(bytes),
            }
        }
    }

    impl<'a> From<&'a str> for ValueRef<'a> {
        fn from(text: &'a str) -> Self {
            ValueRef::Text(text.as_bytes())
        }
    }

    impl<'a> From<&'a [u8]> for ValueRef<'a> {
        fn from(bytes: &'a [u8]) -> Self {
            ValueRef::Blob(bytes)
        }
    }

    macro_rules! value_from {
        ($($ty:ty => |$v:ident| $e:expr),+ $(,)?) => {$(
            impl From<$ty> for Value {
                fn from($v: $ty) -> Self {
                    $e
                }
            }
        )+};
    }

    value_from! {
        Null => |_v| Self::Null,
        bool => |v| Self::Integer(i64::from(v)),
        i8 => |v| Self::Integer(i64::from(v)),
        i16 => |v| Self::Integer(i64::from(v)),
        i32 => |v| Self::Integer(i64::from(v)),
        i64 => |v| Self::Integer(v),
        isize => |v| Self::Integer(v as i64),
        u8 => |v| Self::Integer(i64::from(v)),
        u16 => |v| Self::Integer(i64::from(v)),
        u32 => |v| Self::Integer(i64::from(v)),
        f32 => |v| Self::Real(f64::from(v)),
        f64 => |v| Self::Real(v),
        String => |v| Self::Text(v),
        Vec<u8> => |v| Self::Blob(v),
    }

    impl<T: Into<Self>> From<Option<T>> for Value {
        fn from(value: Option<T>) -> Self {
            value.map_or(Self::Null, Into::into)
        }
    }

    /// What a [`ToSql`] value binds as.
    #[derive(Clone, Debug, PartialEq)]
    #[non_exhaustive]
    pub enum ToSqlOutput<'a> {
        Borrowed(ValueRef<'a>),
        Owned(Value),
        /// A BLOB of this many zero bytes.
        ZeroBlob(u64),
        /// As the result of a user-defined function, its argument of this
        /// index as it was passed. Nothing else can use it.
        Arg(usize),
    }

    impl<'a, T: ?Sized> From<&'a T> for ToSqlOutput<'a>
    where
        &'a T: Into<ValueRef<'a>>,
    {
        fn from(value: &'a T) -> Self {
            ToSqlOutput::Borrowed(value.into())
        }
    }

    impl<'a> From<ValueRef<'a>> for ToSqlOutput<'a> {
        fn from(value: ValueRef<'a>) -> Self {
            ToSqlOutput::Borrowed(value)
        }
    }

    macro_rules! to_sql_output_from_value {
        ($($ty:ty),+ $(,)?) => {$(
            impl From<$ty> for ToSqlOutput<'_> {
                fn from(value: $ty) -> Self {
                    ToSqlOutput::Owned(value.into())
                }
            }
        )+};
    }

    impl From<Value> for ToSqlOutput<'_> {
        fn from(value: Value) -> Self {
            ToSqlOutput::Owned(value)
        }
    }

    to_sql_output_from_value!(
        Null,
        bool,
        i8,
        i16,
        i32,
        i64,
        isize,
        u8,
        u16,
        u32,
        f32,
        f64,
        String,
        Vec<u8>
    );

    /// The non-zero integers, which bind and read as the plain ones do; a
    /// zero in the database is out of their range.
    macro_rules! non_zero_integers {
        ($($ty:ident of $plain:ty),+ $(,)?) => {$(
            impl From<std::num::$ty> for ToSqlOutput<'_> {
                fn from(value: std::num::$ty) -> Self {
                    ToSqlOutput::Owned(value.get().into())
                }
            }

            impl ToSql for std::num::$ty {
                fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
                    Ok(ToSqlOutput::from(*self))
                }
            }

            non_zero_integers!(@read $ty of $plain);
        )+};
        (@read $ty:ident of $plain:ty) => {
            impl FromSql for std::num::$ty {
                fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                    let plain = <$plain>::column_result(value)?;
                    Self::new(plain).ok_or(FromSqlError::OutOfRange(0))
                }
            }
        };
    }

    non_zero_integers!(
        NonZeroI8 of i8,
        NonZeroI16 of i16,
        NonZeroI32 of i32,
        NonZeroI64 of i64,
        NonZeroIsize of isize,
        NonZeroU8 of u8,
        NonZeroU16 of u16,
        NonZeroU32 of u32,
    );
    non_zero_integers!(@read NonZeroU64 of u64);
    non_zero_integers!(@read NonZeroUsize of usize);

    impl ToSql for std::num::NonZeroU64 {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            checked_integer(self.get())
        }
    }

    impl ToSql for std::num::NonZeroUsize {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            checked_integer(self.get())
        }
    }

    /// An integer that SQLite's 64 signed bits may not hold.
    fn checked_integer<N>(value: N) -> Result<ToSqlOutput<'static>>
    where
        i64: TryFrom<N, Error: std::error::Error + Send + Sync + 'static>,
    {
        i64::try_from(value)
            .map(|value| ToSqlOutput::Owned(Value::Integer(value)))
            .map_err(|error| Error::ToSqlConversionFailure(Box::new(error)))
    }

    /// A Rust value that binds as a SQL parameter.
    pub trait ToSql {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>>;
    }

    impl ToSql for ToSqlOutput<'_> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(match self {
                ToSqlOutput::Borrowed(value) => ToSqlOutput::Borrowed(*value),
                ToSqlOutput::Owned(value) => ToSqlOutput::Borrowed(ValueRef::from(value)),
                ToSqlOutput::ZeroBlob(len) => ToSqlOutput::ZeroBlob(*len),
                ToSqlOutput::Arg(index) => ToSqlOutput::Arg(*index),
            })
        }
    }

    impl<T: ToSql + ?Sized> ToSql for &T {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            (**self).to_sql()
        }
    }

    impl<T: ToSql + ?Sized> ToSql for Box<T> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            (**self).to_sql()
        }
    }

    impl<T: ToSql + ?Sized> ToSql for Rc<T> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            (**self).to_sql()
        }
    }

    impl<T: ToSql + ?Sized> ToSql for Arc<T> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            (**self).to_sql()
        }
    }

    impl<T: ToSql + ToOwned + ?Sized> ToSql for Cow<'_, T> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            (**self).to_sql()
        }
    }

    impl<T: ToSql> ToSql for Option<T> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            match self {
                None => Ok(ToSqlOutput::Borrowed(ValueRef::Null)),
                Some(value) => value.to_sql(),
            }
        }
    }

    macro_rules! to_sql_owned {
        ($($ty:ty),+ $(,)?) => {$(
            impl ToSql for $ty {
                fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
                    Ok(ToSqlOutput::from(*self))
                }
            }
        )+};
    }

    to_sql_owned!(Null, bool, i8, i16, i32, i64, isize, u8, u16, u32, f32, f64);

    impl ToSql for u64 {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            checked_integer(*self)
        }
    }

    impl ToSql for usize {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            checked_integer(*self)
        }
    }

    impl ToSql for str {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::Borrowed(ValueRef::Text(self.as_bytes())))
        }
    }

    impl ToSql for String {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            self.as_str().to_sql()
        }
    }

    impl ToSql for [u8] {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::Borrowed(ValueRef::Blob(self)))
        }
    }

    impl ToSql for Vec<u8> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            self.as_slice().to_sql()
        }
    }

    impl<const N: usize> ToSql for [u8; N] {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            self.as_slice().to_sql()
        }
    }

    impl ToSql for Value {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::Borrowed(ValueRef::from(self)))
        }
    }

    impl ToSql for ValueRef<'_> {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::Borrowed(*self))
        }
    }

    /// Why a column value could not become the requested Rust type.
    #[derive(Debug)]
    #[non_exhaustive]
    pub enum FromSqlError {
        InvalidType,
        OutOfRange(i64),
        /// TEXT that is not UTF-8.
        Utf8Error(std::str::Utf8Error),
        InvalidBlobSize {
            expected_size: usize,
            blob_size: usize,
        },
        Other(Box<dyn std::error::Error + Send + Sync + 'static>),
    }

    impl FromSqlError {
        /// `error` as [`Self::Other`], for `map_err`.
        pub fn other<E: std::error::Error + Send + Sync + 'static>(error: E) -> Self {
            Self::Other(Box::new(error))
        }
    }

    impl From<std::str::Utf8Error> for FromSqlError {
        fn from(error: std::str::Utf8Error) -> Self {
            Self::Utf8Error(error)
        }
    }

    impl PartialEq for FromSqlError {
        fn eq(&self, other: &Self) -> bool {
            match (self, other) {
                (Self::InvalidType, Self::InvalidType) => true,
                (Self::OutOfRange(a), Self::OutOfRange(b)) => a == b,
                (Self::Utf8Error(a), Self::Utf8Error(b)) => a == b,
                (
                    Self::InvalidBlobSize {
                        expected_size: a,
                        blob_size: b,
                    },
                    Self::InvalidBlobSize {
                        expected_size: c,
                        blob_size: d,
                    },
                ) => a == c && b == d,
                _ => false,
            }
        }
    }

    impl fmt::Display for FromSqlError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            match self {
                Self::InvalidType => f.write_str("Invalid type"),
                Self::OutOfRange(value) => write!(f, "Value {value} out of range"),
                Self::Utf8Error(error) => write!(f, "{error}"),
                Self::InvalidBlobSize {
                    expected_size,
                    blob_size,
                } => write!(
                    f,
                    "Cannot read {expected_size} byte value out of {blob_size} byte blob"
                ),
                Self::Other(error) => write!(f, "{error}"),
            }
        }
    }

    impl std::error::Error for FromSqlError {
        fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
            match self {
                Self::Utf8Error(error) => Some(error),
                Self::Other(error) => Some(&**error),
                _ => None,
            }
        }
    }

    pub type FromSqlResult<T> = std::result::Result<T, FromSqlError>;

    /// A Rust type a column value converts into.
    pub trait FromSql: Sized {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self>;
    }

    macro_rules! from_sql_integral {
        ($($ty:ty),+ $(,)?) => {$(
            impl FromSql for $ty {
                fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
                    let wide = value.as_i64()?;
                    <$ty>::try_from(wide).map_err(|_| FromSqlError::OutOfRange(wide))
                }
            }
        )+};
    }

    from_sql_integral!(i8, i16, i32, isize, u8, u16, u32, u64, usize);

    impl FromSql for i64 {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_i64()
        }
    }

    impl FromSql for f64 {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            match value {
                ValueRef::Integer(i) => Ok(i as Self),
                ValueRef::Real(f) => Ok(f),
                _ => Err(FromSqlError::InvalidType),
            }
        }
    }

    impl FromSql for f32 {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            match value {
                ValueRef::Integer(i) => Ok(i as Self),
                ValueRef::Real(f) => Ok(f as Self),
                _ => Err(FromSqlError::InvalidType),
            }
        }
    }

    impl FromSql for bool {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_i64().map(|i| i != 0)
        }
    }

    impl FromSql for String {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_str().map(ToOwned::to_owned)
        }
    }

    impl FromSql for Box<str> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_str().map(Into::into)
        }
    }

    impl FromSql for Rc<str> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_str().map(Into::into)
        }
    }

    impl FromSql for Arc<str> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_str().map(Into::into)
        }
    }

    impl FromSql for Vec<u8> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_blob().map(<[u8]>::to_vec)
        }
    }

    impl FromSql for Box<[u8]> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_blob().map(Into::into)
        }
    }

    impl FromSql for Rc<[u8]> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_blob().map(Into::into)
        }
    }

    impl FromSql for Arc<[u8]> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.as_blob().map(Into::into)
        }
    }

    impl<T: ToOwned<Owned: FromSql> + ?Sized> FromSql for Cow<'_, T> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            T::Owned::column_result(value).map(Cow::Owned)
        }
    }

    impl<const N: usize> FromSql for [u8; N] {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            let bytes = value.as_blob()?;
            bytes.try_into().map_err(|_| FromSqlError::InvalidBlobSize {
                expected_size: N,
                blob_size: bytes.len(),
            })
        }
    }

    impl<T: FromSql> FromSql for Option<T> {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            match value {
                ValueRef::Null => Ok(None),
                _ => T::column_result(value).map(Some),
            }
        }
    }

    impl FromSql for Value {
        fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
            value.try_into()
        }
    }
}

use types::{ToSqlOutput, ValueRef};

/// An error of SQLite's with `code`, primary or extended, and `message`.
fn failure(code: i32, message: impl Into<String>) -> Error {
    Error::SqliteFailure(ffi::Error::new(code), Some(message.into()))
}

/// The engine's value for a parameter, or for the result of a user-defined
/// function that was called with `args`.
fn engine_value(output: ToSqlOutput<'_>, args: Option<&[SqliteValue]>) -> Result<SqliteValue> {
    Ok(match output {
        ToSqlOutput::Borrowed(value) => match value {
            ValueRef::Null => SqliteValue::Null,
            ValueRef::Integer(i) => SqliteValue::Integer(i),
            ValueRef::Real(f) => SqliteValue::Float(f),
            ValueRef::Text(bytes) => SqliteValue::Text(SmallText::from_bytes(bytes)),
            ValueRef::Blob(bytes) => SqliteValue::from(bytes),
        },
        ToSqlOutput::Owned(value) => match value {
            types::Value::Null => SqliteValue::Null,
            types::Value::Integer(i) => SqliteValue::Integer(i),
            types::Value::Real(f) => SqliteValue::Float(f),
            types::Value::Text(text) => SqliteValue::from(text),
            types::Value::Blob(bytes) => SqliteValue::from(bytes),
        },
        ToSqlOutput::ZeroBlob(len) => {
            let largest = u64::from(fsqlite_types::limits::MAX_LENGTH);
            match usize::try_from(len) {
                Ok(bytes) if len <= largest => SqliteValue::from(vec![0; bytes]),
                _ => return Err(failure(ffi::SQLITE_TOOBIG, "string or blob too big")),
            }
        }
        ToSqlOutput::Arg(index) => match args {
            Some(args) => args[index].clone(),
            None => {
                return Err(failure(
                    ffi::SQLITE_MISUSE,
                    format!("Unsupported value \"{output:?}\""),
                ));
            }
        },
    })
}

fn bind_one(value: &dyn ToSql) -> Result<SqliteValue> {
    engine_value(value.to_sql()?, None)
}

fn value_ref(value: &SqliteValue) -> ValueRef<'_> {
    match value {
        SqliteValue::Null => ValueRef::Null,
        SqliteValue::Integer(i) => ValueRef::Integer(*i),
        SqliteValue::Float(f) => ValueRef::Real(*f),
        SqliteValue::Text(text) => ValueRef::Text(text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => ValueRef::Blob(bytes),
    }
}

/// User-defined SQL functions, as rusqlite's `functions` module.
///
/// Register a closure with [`Connection::create_scalar_function`] or an
/// aggregate with [`Connection::create_aggregate_function`], or a window
/// aggregate with [`Connection::create_window_function`].
pub mod functions {
    use std::any::Any;
    use std::marker::PhantomData;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};

    use fsqlite_error::FrankenError;
    use fsqlite_types::value::SqliteValue;

    use super::types::{FromSql, FromSqlError, ToSql, ToSqlOutput, ValueRef};
    use super::{Error, Result, engine_value, ffi, value_ref};

    bitflags::bitflags! {
        /// SQLite's function flags, with their `SQLITE_*` names and values.
        /// Text always reaches a function as UTF-8. Without
        /// [`FunctionFlags::SQLITE_DETERMINISTIC`] a scalar function cannot
        /// appear in an index expression. A persistent view's or trigger's
        /// body never calls a [`FunctionFlags::SQLITE_DIRECTONLY`] function,
        /// and calls one without [`FunctionFlags::SQLITE_INNOCUOUS`] only
        /// while `PRAGMA trusted_schema` is ON ("unsafe use of f()"). The
        /// subtype and ordering flags change nothing here.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
        pub struct FunctionFlags: i32 {
            const SQLITE_UTF8 = 1;
            const SQLITE_UTF16LE = 2;
            const SQLITE_UTF16BE = 3;
            const SQLITE_UTF16 = 4;
            const SQLITE_DETERMINISTIC = 0x0000_0800;
            const SQLITE_DIRECTONLY = 0x0008_0000;
            const SQLITE_SUBTYPE = 0x0010_0000;
            const SQLITE_INNOCUOUS = 0x0020_0000;
            const SQLITE_RESULT_SUBTYPE = 0x0100_0000;
            const SQLITE_SELFORDER1 = 0x0200_0000;
        }
    }

    impl Default for FunctionFlags {
        fn default() -> Self {
            Self::SQLITE_UTF8
        }
    }

    impl FunctionFlags {
        /// The `SQLITE_DIRECTONLY` / `SQLITE_INNOCUOUS` bits the engine
        /// freezes with the registration (bd-4xgk8).
        pub(super) const fn trust(self) -> fsqlite_func::FunctionTrust {
            fsqlite_func::FunctionTrust {
                direct_only: self.contains(Self::SQLITE_DIRECTONLY),
                innocuous: self.contains(Self::SQLITE_INNOCUOUS),
            }
        }
    }

    /// How a failed callback ends its statement: with `SQLITE_ERROR` and the
    /// error's text, or, for a result code that came without a text, with that
    /// code (`sqlite3_result_error` and `sqlite3_result_error_code`).
    #[derive(Clone)]
    struct CallFailure {
        code: Option<i32>,
        message: String,
    }

    impl From<Error> for CallFailure {
        fn from(error: Error) -> Self {
            match error {
                Error::SqliteFailure(failure, None) => Self {
                    code: Some(failure.extended_code),
                    message: ffi::code_to_str(failure.extended_code).to_owned(),
                },
                error => Self {
                    code: None,
                    message: error.to_string(),
                },
            }
        }
    }

    impl From<CallFailure> for FrankenError {
        fn from(failure: CallFailure) -> Self {
            match failure {
                CallFailure {
                    code: Some(code),
                    message,
                } => Self::FunctionResultCode { code, message },
                CallFailure {
                    code: None,
                    message,
                } => Self::FunctionError(message),
            }
        }
    }

    type AuxiliaryValue = Arc<dyn Any + Send + Sync>;

    /// What [`Context::set_aux`] stored for one argument value.
    struct AuxiliaryEntry {
        function: usize,
        argument: usize,
        value: SqliteValue,
        data: AuxiliaryValue,
    }

    /// The data that a connection's functions keep while a statement runs.
    #[derive(Default)]
    pub(super) struct AuxiliaryData {
        functions: AtomicUsize,
        in_use: AtomicBool,
        entries: Mutex<Vec<AuxiliaryEntry>>,
    }

    impl AuxiliaryData {
        /// More values than this in one statement push out the oldest.
        const CAPACITY: usize = 16;

        /// Forget everything: the statement has ended.
        pub(super) fn clear(&self) {
            if self.in_use.load(Ordering::Relaxed) {
                self.in_use.store(false, Ordering::Relaxed);
                // Dropping the data can run the application's code.
                let entries = std::mem::take(&mut *self.lock());
                drop(entries);
            }
        }

        fn lock(&self) -> std::sync::MutexGuard<'_, Vec<AuxiliaryEntry>> {
            self.entries.lock().unwrap_or_else(PoisonError::into_inner)
        }
    }

    /// Whose auxiliary data a call can see.
    #[derive(Clone)]
    struct AuxiliaryOwner {
        data: Arc<AuxiliaryData>,
        function: usize,
    }

    impl AuxiliaryOwner {
        fn new(data: &Arc<AuxiliaryData>) -> Self {
            Self {
                data: Arc::clone(data),
                function: data.functions.fetch_add(1, Ordering::Relaxed),
            }
        }

        fn is_owner(&self, entry: &AuxiliaryEntry, argument: usize, value: &SqliteValue) -> bool {
            // As `ValueRef`s, the integer 1 and the number 1.0 differ.
            entry.function == self.function
                && entry.argument == argument
                && value_ref(&entry.value) == value_ref(value)
        }

        fn get(&self, argument: usize, value: &SqliteValue) -> Option<AuxiliaryValue> {
            self.data
                .lock()
                .iter()
                .find(|entry| self.is_owner(entry, argument, value))
                .map(|entry| Arc::clone(&entry.data))
        }

        fn set(&self, argument: usize, value: &SqliteValue, data: AuxiliaryValue) {
            let mut entries = self.data.lock();
            let earlier = entries
                .iter()
                .position(|entry| self.is_owner(entry, argument, value))
                .or_else(|| (entries.len() >= AuxiliaryData::CAPACITY).then_some(0));
            let replaced = earlier.map(|earlier| entries.remove(earlier));
            entries.push(AuxiliaryEntry {
                function: self.function,
                argument,
                value: value.clone(),
                data,
            });
            drop(entries);
            self.data.in_use.store(true, Ordering::Relaxed);
            // Dropping the data can run the application's code.
            drop(replaced);
        }
    }

    /// An argument of a function as its result; see [`Context::get_arg`].
    #[derive(Clone, Copy, Debug)]
    pub struct SqlFnArg {
        idx: usize,
    }

    impl ToSql for SqlFnArg {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::Arg(self.idx))
        }
    }

    /// The arguments of one call of a user-defined function.
    pub struct Context<'a> {
        args: &'a [SqliteValue],
        auxiliary: &'a AuxiliaryOwner,
    }

    impl Context<'_> {
        /// The number of arguments.
        #[must_use]
        pub const fn len(&self) -> usize {
            self.args.len()
        }

        /// Whether the call has no arguments.
        #[must_use]
        pub const fn is_empty(&self) -> bool {
            self.args.is_empty()
        }

        /// Argument `idx` as a `T`.
        ///
        /// # Panics
        ///
        /// If `idx` is not below [`Context::len`], as in rusqlite.
        pub fn get<T: FromSql>(&self, idx: usize) -> Result<T> {
            let value = self.get_raw(idx);
            T::column_result(value).map_err(|error| match error {
                FromSqlError::InvalidType => {
                    Error::InvalidFunctionParameterType(idx, value.data_type())
                }
                FromSqlError::OutOfRange(wide) => Error::IntegralValueOutOfRange(idx, wide),
                FromSqlError::Utf8Error(error) => Error::Utf8Error(idx, error),
                FromSqlError::Other(source) => {
                    Error::FromSqlConversionFailure(idx, value.data_type(), source)
                }
                FromSqlError::InvalidBlobSize { .. } => {
                    Error::FromSqlConversionFailure(idx, value.data_type(), Box::new(error))
                }
            })
        }

        /// Argument `idx` as it is.
        ///
        /// # Panics
        ///
        /// If `idx` is not below [`Context::len`], as in rusqlite.
        #[must_use]
        pub fn get_raw(&self, idx: usize) -> ValueRef<'_> {
            value_ref(&self.args[idx])
        }

        /// Argument `idx` to be returned from the function as it is, without
        /// a copy.
        ///
        /// # Panics
        ///
        /// If `idx` is not below [`Context::len`], as in rusqlite.
        #[must_use]
        pub fn get_arg(&self, idx: usize) -> SqlFnArg {
            assert!(idx < self.len());
            SqlFnArg { idx }
        }

        /// What [`Self::set_aux`] stored for argument `arg`, or else what
        /// `func` makes of the argument, which is stored for the next call: a
        /// compiled regular expression, for example.
        ///
        /// # Panics
        ///
        /// If `arg` is not the index of an argument, as in rusqlite.
        pub fn get_or_create_aux<T, E, F>(&self, arg: i32, func: F) -> Result<Arc<T>>
        where
            T: Send + Sync + 'static,
            E: Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
            F: FnOnce(ValueRef<'_>) -> Result<T, E>,
        {
            if let Some(data) = self.get_aux(arg)? {
                return Ok(data);
            }
            let data = func(value_ref(self.argument(arg).1))
                .map_err(|error| Error::UserFunctionError(error.into()))?;
            self.set_aux(arg, data)
        }

        /// Keep `value` for argument `arg` while the statement runs.
        ///
        /// It is found again when the function is called with the same value of
        /// that argument. SQLite keeps it for constant arguments only, and
        /// there each place that calls the function has data of its own.
        ///
        /// # Panics
        ///
        /// If `arg` is not the index of an argument, as in rusqlite.
        pub fn set_aux<T: Send + Sync + 'static>(&self, arg: i32, value: T) -> Result<Arc<T>> {
            let (argument, argument_value) = self.argument(arg);
            let data = Arc::new(value);
            let stored: AuxiliaryValue = Arc::<T>::clone(&data);
            self.auxiliary.set(argument, argument_value, stored);
            Ok(data)
        }

        /// What [`Self::set_aux`] stored for argument `arg`, if anything.
        /// [`Error::GetAuxWrongType`] if that is not a `T`.
        ///
        /// # Panics
        ///
        /// If `arg` is not the index of an argument, as in rusqlite.
        pub fn get_aux<T: Send + Sync + 'static>(&self, arg: i32) -> Result<Option<Arc<T>>> {
            let (argument, value) = self.argument(arg);
            self.auxiliary
                .get(argument, value)
                .map(|data| data.downcast::<T>().map_err(|_| Error::GetAuxWrongType))
                .transpose()
        }

        fn argument(&self, arg: i32) -> (usize, &SqliteValue) {
            usize::try_from(arg)
                .ok()
                .and_then(|index| Some((index, self.args.get(index)?)))
                .expect("the index of an argument")
        }
    }

    /// Callbacks for a user-defined aggregate registered with
    /// [`Connection::create_aggregate_function`](super::Connection::create_aggregate_function).
    ///
    /// Each SQL group owns a separate accumulator of type `A`. The function
    /// object is shared between groups; keep per-group data in the accumulator.
    pub trait Aggregate<A, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe,
        T: ToSql,
    {
        /// Create an accumulator immediately before the first step.
        ///
        /// The context contains that first row's arguments. This is not called
        /// for an empty group.
        fn init(&self, ctx: &mut Context<'_>) -> Result<A>;

        /// Consume one row's arguments and update its group's accumulator.
        fn step(&self, ctx: &mut Context<'_>, acc: &mut A) -> Result<()>;

        /// Finish a group, including cleanup after an initialization or step
        /// error. The context has no arguments. An empty group, or a failed
        /// initialization, supplies `None`; otherwise it supplies the group's
        /// accumulator. This callback is invoked once for each started group.
        fn finalize(&self, ctx: &mut Context<'_>, acc: Option<A>) -> Result<T>;
    }

    /// Callbacks for an aggregate that also supports sliding SQL window frames.
    pub trait WindowAggregate<A, T>: Aggregate<A, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe,
        T: ToSql,
    {
        /// Read or update the current accumulator without consuming it. A
        /// frame that has received no rows supplies `None`.
        fn value(&self, acc: Option<&mut A>) -> Result<T>;

        /// Remove a previously stepped row from the frame.
        fn inverse(&self, ctx: &mut Context<'_>, acc: &mut A) -> Result<()>;
    }

    /// Adapts rusqlite's lazy, fallible initialization to the engine's state
    /// factory. A state keeps its callback alive even if registration changes.
    pub(super) struct AggregateAdapter<A, D, T> {
        name: String,
        n_arg: i32,
        aggregate: Arc<Mutex<D>>,
        auxiliary: AuxiliaryOwner,
        state: PhantomData<fn() -> (A, T)>,
    }

    impl<A, D, T> AggregateAdapter<A, D, T> {
        pub(super) fn new(
            name: &str,
            n_arg: i32,
            aggregate: D,
            auxiliary: &Arc<AuxiliaryData>,
        ) -> Self {
            Self {
                name: name.to_owned(),
                n_arg,
                aggregate: Arc::new(Mutex::new(aggregate)),
                auxiliary: AuxiliaryOwner::new(auxiliary),
                state: PhantomData,
            }
        }
    }

    pub(super) struct AggregateState<A, D, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe,
        D: Aggregate<A, T>,
        T: ToSql,
    {
        accumulator: Option<A>,
        aggregate: Arc<Mutex<D>>,
        auxiliary: AuxiliaryOwner,
        /// Set before entering init/step, so errors and panics still finalize.
        /// An unstarted state discarded by the engine needs no callback.
        pending_finalization: bool,
        /// Preserve the step error if an engine later attempts normal finalize.
        failure: Option<CallFailure>,
        output: PhantomData<fn() -> T>,
    }

    impl<A, D, T> AggregateState<A, D, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe,
        D: Aggregate<A, T>,
        T: ToSql,
    {
        fn callback<R>(
            &mut self,
            call: impl FnOnce(&D, &mut Option<A>) -> Result<R>,
        ) -> fsqlite_error::Result<R> {
            if let Some(failure) = &self.failure {
                return Err(failure.clone().into());
            }
            self.pending_finalization = true;
            let result = {
                let aggregate = self
                    .aggregate
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                catch_unwind(AssertUnwindSafe(|| call(&aggregate, &mut self.accumulator)))
                    .unwrap_or(Err(Error::UnwindingPanic))
            };
            result.map_err(|error| {
                let failure = CallFailure::from(error);
                self.failure = Some(failure.clone());
                // A failed state may survive until the next statement reset.
                // Release the callback lock before invoking user cleanup.
                let _ = self.finish();
                failure.into()
            })
        }

        fn finish(&mut self) -> Result<SqliteValue> {
            // Disarm before calling user code: an error or panic must not
            // invoke finalize a second time when this state is dropped.
            self.pending_finalization = false;
            let accumulator = self.accumulator.take();
            let aggregate = self
                .aggregate
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            let mut context = Context {
                args: &[],
                auxiliary: &self.auxiliary,
            };
            catch_unwind(AssertUnwindSafe(|| {
                let value = aggregate.finalize(&mut context, accumulator)?;
                engine_value(value.to_sql()?, Some(&[]))
            }))
            .unwrap_or(Err(Error::UnwindingPanic))
        }
    }

    impl<A, D, T> Drop for AggregateState<A, D, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe,
        D: Aggregate<A, T>,
        T: ToSql,
    {
        fn drop(&mut self) {
            if self.pending_finalization {
                // Abandoning execution can discard a state without AggFinal.
                // Preserve cleanup; its result cannot replace the caller's
                // original error or cancellation.
                let _ = self.finish();
            }
        }
    }

    impl<A, D, T> fsqlite_func::AggregateFunction for AggregateAdapter<A, D, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        D: Aggregate<A, T> + Send,
        T: ToSql,
    {
        type State = AggregateState<A, D, T>;

        fn initial_state(&self) -> Self::State {
            AggregateState {
                accumulator: None,
                aggregate: Arc::clone(&self.aggregate),
                auxiliary: self.auxiliary.clone(),
                pending_finalization: false,
                failure: None,
                output: PhantomData,
            }
        }

        fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> fsqlite_error::Result<()> {
            state.callback(|aggregate, accumulator| {
                let mut context = Context {
                    args,
                    auxiliary: &self.auxiliary,
                };
                if accumulator.is_none() {
                    *accumulator = Some(aggregate.init(&mut context)?);
                }
                aggregate.step(
                    &mut context,
                    accumulator.as_mut().expect("initialized aggregate"),
                )
            })
        }

        fn finalize(&self, mut state: Self::State) -> fsqlite_error::Result<SqliteValue> {
            if let Some(failure) = state.failure.take() {
                return Err(failure.into());
            }
            state
                .finish()
                .map_err(|error| CallFailure::from(error).into())
        }

        fn num_args(&self) -> i32 {
            self.n_arg
        }

        fn name(&self) -> &str {
            &self.name
        }
    }

    impl<A, D, T> fsqlite_func::WindowFunction for AggregateAdapter<A, D, T>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send,
        D: WindowAggregate<A, T> + Send,
        T: ToSql,
    {
        // The engine borrows state immutably for xValue. rusqlite permits
        // xValue to mutate the accumulator, including between peer groups.
        type State = std::cell::RefCell<AggregateState<A, D, T>>;

        fn initial_state(&self) -> Self::State {
            std::cell::RefCell::new(fsqlite_func::AggregateFunction::initial_state(self))
        }

        fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> fsqlite_error::Result<()> {
            fsqlite_func::AggregateFunction::step(self, state.get_mut(), args)
        }

        fn inverse(
            &self,
            state: &mut Self::State,
            args: &[SqliteValue],
        ) -> fsqlite_error::Result<()> {
            state.get_mut().callback(|aggregate, accumulator| {
                let acc = accumulator
                    .as_mut()
                    .expect("inverse requires a previously stepped row");
                let mut context = Context {
                    args,
                    auxiliary: &self.auxiliary,
                };
                aggregate.inverse(&mut context, acc)
            })
        }

        fn value(&self, state: &Self::State) -> fsqlite_error::Result<SqliteValue> {
            state.borrow_mut().callback(|aggregate, accumulator| {
                let value = aggregate.value(accumulator.as_mut())?;
                engine_value(value.to_sql()?, Some(&[]))
            })
        }

        fn finalize(&self, state: Self::State) -> fsqlite_error::Result<SqliteValue> {
            fsqlite_func::AggregateFunction::finalize(self, state.into_inner())
        }

        fn num_args(&self) -> i32 {
            self.n_arg
        }

        fn name(&self) -> &str {
            &self.name
        }
    }

    /// A closure registered as a scalar SQL function.
    pub(super) struct ScalarClosure<F, T> {
        name: String,
        n_arg: i32,
        deterministic: bool,
        /// The engine calls functions through `&self` from a `Sync` registry;
        /// the closure is `FnMut + Send`, so it is called under a lock. Only
        /// the connection's own thread ever takes it.
        func: Mutex<F>,
        auxiliary: AuxiliaryOwner,
        output: PhantomData<fn() -> T>,
    }

    impl<F, T> ScalarClosure<F, T> {
        pub(super) fn new(
            name: &str,
            n_arg: i32,
            flags: FunctionFlags,
            func: F,
            auxiliary: &Arc<AuxiliaryData>,
        ) -> Self {
            Self {
                name: name.to_owned(),
                n_arg,
                deterministic: flags.contains(FunctionFlags::SQLITE_DETERMINISTIC),
                func: Mutex::new(func),
                auxiliary: AuxiliaryOwner::new(auxiliary),
                output: PhantomData,
            }
        }

        pub(super) const fn deterministic(&self) -> bool {
            self.deterministic
        }
    }

    impl<F, T> fsqlite_func::ScalarFunction for ScalarClosure<F, T>
    where
        F: FnMut(&Context<'_>) -> Result<T> + Send,
        T: ToSql,
    {
        fn invoke(&self, args: &[SqliteValue]) -> fsqlite_error::Result<SqliteValue> {
            let context = Context {
                args,
                auxiliary: &self.auxiliary,
            };
            // A panic in an earlier call poisons the lock; the closure stays
            // callable, as it does in rusqlite after an `UnwindingPanic`.
            let mut func = self.func.lock().unwrap_or_else(PoisonError::into_inner);
            catch_unwind(AssertUnwindSafe(|| {
                let value = (*func)(&context)?;
                engine_value(value.to_sql()?, Some(args))
            }))
            .unwrap_or(Err(Error::UnwindingPanic))
            .map_err(|error| CallFailure::from(error).into())
        }

        fn is_deterministic(&self) -> bool {
            self.deterministic
        }

        fn num_args(&self) -> i32 {
            self.n_arg
        }

        fn name(&self) -> &str {
            &self.name
        }
    }
}

/// Online backup, as rusqlite's `backup` module: copy a live database into
/// another connection's database a few pages at a time.
///
/// [`Connection::backup`] and [`Connection::restore`] copy to and from a file;
/// a [`Backup`](backup::Backup) copies between two open connections and lets
/// the caller choose the pace. [`crate::OnlineBackup`] says how the engine's
/// backup differs from stock SQLite's.
pub mod backup {
    use std::cell::RefCell;
    use std::path::Path;
    use std::thread;
    use std::time::Duration;

    use super::{Connection, Error, MAIN_DB, Name, Result, block_on, ffi};
    use crate::{BackupStep, OnlineBackup};

    /// Pages per step in [`Connection::backup`] and [`Connection::restore`].
    const PAGES_PER_STEP: i32 = 100;

    /// Ignore backup / restore progress.
    pub const NO_PROGRESS: Option<fn(_: Progress)> = None;

    /// What a [`Backup::step`] did.
    #[derive(Copy, Clone, Debug, PartialEq, Eq)]
    #[non_exhaustive]
    pub enum StepResult {
        /// The backup is complete.
        Done,
        /// Pages were copied and more remain.
        More,
        /// The source or the destination is in use; the step can be retried.
        Busy,
        /// The source connection is writing; the step can be retried. This
        /// engine reports that as [`Self::Busy`], as SQLite does without a
        /// shared cache.
        Locked,
    }

    /// The progress of a backup, as of its last [`Backup::step`].
    #[derive(Copy, Clone, Debug)]
    pub struct Progress {
        /// Source pages that still need to be copied.
        pub remaining: i32,
        /// Pages in the source database.
        pub pagecount: i32,
    }

    /// An online backup from one connection to another.
    #[derive(Debug)]
    pub struct Backup<'a, 'b> {
        inner: RefCell<OnlineBackup<'a, 'b>>,
    }

    impl Backup<'_, '_> {
        /// Prepare to back up the main database of `from` to the main database
        /// of `to`.
        pub fn new<'a, 'b>(from: &'a Connection, to: &'b mut Connection) -> Result<Backup<'a, 'b>> {
            Backup::new_with_names(from, MAIN_DB, to, MAIN_DB)
        }

        /// Prepare to back up database `from_name` of `from` to database
        /// `to_name` of `to`.
        #[allow(clippy::needless_pass_by_value)] // rusqlite's signature
        pub fn new_with_names<'a, 'b, F: Name, T: Name>(
            from: &'a Connection,
            from_name: F,
            to: &'b mut Connection,
            to_name: T,
        ) -> Result<Backup<'a, 'b>> {
            let to: &'b Connection = to;
            let inner = OnlineBackup::new(
                from.as_async(),
                &from_name.as_text()?,
                to.as_async(),
                &to_name.as_text()?,
            )?;
            Ok(Backup {
                inner: RefCell::new(inner),
            })
        }

        /// Progress as of the last [`Self::step`]; zero before the first.
        #[must_use]
        pub fn progress(&self) -> Progress {
            let progress = self.inner.borrow().progress();
            Progress {
                remaining: i32::try_from(progress.remaining).unwrap_or(i32::MAX),
                pagecount: i32::try_from(progress.page_count).unwrap_or(i32::MAX),
            }
        }

        /// Copy up to `num_pages` pages, or all that remain if it is negative.
        pub fn step(&self, num_pages: i32) -> Result<StepResult> {
            let step = block_on(self.inner.borrow_mut().step(num_pages))?;
            Ok(match step {
                BackupStep::Done => StepResult::Done,
                BackupStep::More => StepResult::More,
                BackupStep::Busy => StepResult::Busy,
            })
        }

        /// Run the whole backup, `pages_per_step` pages at a time, sleeping for
        /// `pause_between_pages` after every step and calling `progress` with
        /// the state it left.
        ///
        /// # Panics
        ///
        /// If `pages_per_step` is not positive.
        pub fn run_to_completion(
            &self,
            pages_per_step: i32,
            pause_between_pages: Duration,
            progress: Option<fn(Progress)>,
        ) -> Result<()> {
            assert!(pages_per_step > 0, "pages_per_step must be positive");
            loop {
                let result = self.step(pages_per_step)?;
                if let Some(progress) = progress {
                    progress(self.progress());
                }
                if result == StepResult::Done {
                    return Ok(());
                }
                thread::sleep(pause_between_pages);
            }
        }
    }

    impl Connection {
        /// Back up database `name` to the file at `dst_path`, calling
        /// `progress` after every step.
        pub fn backup<N: Name, P: AsRef<Path>, F: Fn(Progress)>(
            &self,
            name: N,
            dst_path: P,
            progress: Option<F>,
        ) -> Result<()> {
            let mut dst = Self::open(dst_path)?;
            let backup = Backup::new_with_names(self, name, &mut dst, MAIN_DB)?;
            finish(&backup, progress, 1)
        }

        /// Restore database `name` from the file at `src_path`, calling
        /// `progress` after every step. A busy database is tried three times,
        /// 100 ms apart.
        pub fn restore<N: Name, P: AsRef<Path>, F: Fn(Progress)>(
            &mut self,
            name: N,
            src_path: P,
            progress: Option<F>,
        ) -> Result<()> {
            let src = Self::open(src_path)?;
            let restore = Backup::new_with_names(&src, MAIN_DB, self, name)?;
            finish(&restore, progress, 3)
        }
    }

    /// Step `backup` until it is done or a database was busy `busy_limit` times.
    fn finish<F: Fn(Progress)>(
        backup: &Backup<'_, '_>,
        progress: Option<F>,
        busy_limit: u32,
    ) -> Result<()> {
        let mut busy = 0;
        loop {
            let result = backup.step(PAGES_PER_STEP)?;
            if let Some(progress) = &progress {
                progress(backup.progress());
            }
            match result {
                StepResult::Done => return Ok(()),
                StepResult::More => {}
                StepResult::Busy | StepResult::Locked => {
                    busy += 1;
                    if busy >= busy_limit {
                        return Err(Error::SqliteFailure(
                            ffi::Error::new(ffi::SQLITE_BUSY),
                            None,
                        ));
                    }
                    thread::sleep(Duration::from_millis(100));
                }
            }
        }
    }
}

/// Incremental BLOB I/O, as in `rusqlite::blob`: reading and overwriting parts
/// of a large value without loading all of it.
///
/// ```ignore
/// use std::io::{Read, Seek, SeekFrom, Write};
/// use fsqlite::blocking::{Connection, MAIN_DB, blob::ZeroBlob};
///
/// let conn = Connection::open("app.db")?;
/// conn.execute("INSERT INTO file (content) VALUES (?1)", [ZeroBlob(1 << 20)])?;
/// let mut blob =
///     conn.blob_open(MAIN_DB, "file", "content", conn.last_insert_rowid(), false)?;
/// blob.write_all(b"header")?;
/// blob.seek(SeekFrom::Start(0))?;
/// let mut header = [0; 6];
/// blob.read_exact(&mut header)?;
/// ```
///
/// [`Connection::blob_open`](crate::Connection::blob_open) of the engine says
/// what ends a handle and when its writes are committed.
pub mod blob {
    use std::cell::RefCell;
    use std::fmt;
    use std::io;
    use std::mem::MaybeUninit;

    use super::types::{ToSql, ToSqlOutput};
    use super::{Connection, Error, Name, Result, block_on};
    use crate::BlobHandle;

    /// An open handle on one TEXT or BLOB value.
    pub struct Blob<'conn> {
        conn: &'conn Connection,
        /// `None` once it is closed.
        handle: RefCell<Option<BlobHandle>>,
        /// Where [`io::Read`] and [`io::Write`] go on.
        position: usize,
    }

    impl fmt::Debug for Blob<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("Blob")
                .field("handle", &self.handle)
                .field("position", &self.position)
                .finish_non_exhaustive()
        }
    }

    impl Connection {
        /// Open the value in `column` of the row `row_id` of `table` in the
        /// database `db`.
        pub fn blob_open<D: Name, N: Name>(
            &self,
            db: D,
            table: N,
            column: N,
            row_id: i64,
            read_only: bool,
        ) -> Result<Blob<'_>> {
            let handle = block_on(self.as_async().blob_open(
                Some(&db.as_text()?),
                &table.as_text()?,
                &column.as_text()?,
                row_id,
                !read_only,
            ))?;
            Ok(Blob {
                conn: self,
                handle: RefCell::new(Some(handle)),
                position: 0,
            })
        }
    }

    impl Blob<'_> {
        /// Move the handle to the same column of another row, and to its first
        /// byte.
        pub fn reopen(&mut self, row: i64) -> Result<()> {
            if let Some(handle) = self.handle.get_mut() {
                block_on(self.conn.as_async().blob_reopen(handle, row))?;
            }
            self.position = 0;
            Ok(())
        }

        /// The size of the value in bytes; 0 once the handle has ended.
        #[must_use]
        pub fn size(&self) -> i32 {
            i32::try_from(self.len()).unwrap_or(i32::MAX)
        }

        /// The size of the value in bytes; 0 once the handle has ended.
        #[must_use]
        pub fn len(&self) -> usize {
            self.handle.borrow().as_ref().map_or(0, BlobHandle::len)
        }

        /// Whether the value has no bytes, or the handle has ended.
        #[must_use]
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        /// Close the handle, which dropping it does as well. The last handle
        /// that is open for writing outside of a transaction commits here, and
        /// only `close` reports it if that fails.
        pub fn close(mut self) -> Result<()> {
            self.close_handle()
        }

        fn close_handle(&mut self) -> Result<()> {
            if let Some(handle) = self.handle.get_mut().take() {
                block_on(self.conn.as_async().blob_close(handle))?;
            }
            Ok(())
        }

        fn read_bytes(&self, start: usize, buf: &mut [u8]) -> Result<()> {
            if let Some(handle) = self.handle.borrow_mut().as_mut() {
                block_on(self.conn.as_async().blob_read(handle, start, buf))?;
            }
            Ok(())
        }

        fn write_bytes(&mut self, start: usize, buf: &[u8]) -> Result<()> {
            if let Some(handle) = self.handle.get_mut() {
                block_on(self.conn.as_async().blob_write(handle, start, buf))?;
            }
            Ok(())
        }

        /// How many of `wanted` bytes there are from the position on. If the
        /// handle has ended meanwhile, an attempt at all of them says why.
        fn within_reach(&self, wanted: usize) -> usize {
            self.len()
                .checked_sub(self.position)
                .map_or(wanted, |left| left.min(wanted))
        }

        /// Write all of `buf` from the byte `write_start` on, or nothing if
        /// that goes beyond the end of the value. The position stays as it is.
        pub fn write_at(&mut self, buf: &[u8], write_start: usize) -> Result<()> {
            if buf.len().saturating_add(write_start) > self.len() {
                return Err(Error::BlobSizeError);
            }
            self.write_bytes(write_start, buf)
        }

        /// The same as [`Self::write_at`].
        pub fn write_all_at(&mut self, buf: &[u8], write_start: usize) -> Result<()> {
            self.write_at(buf, write_start)
        }

        /// Read into `buf` from the byte `read_start` on. Returns how many
        /// bytes there were, which may be fewer than `buf` holds. The position
        /// stays as it is.
        pub fn read_at(&self, buf: &mut [u8], read_start: usize) -> Result<usize> {
            let len = self.len().saturating_sub(read_start).min(buf.len());
            if len > 0 {
                self.read_bytes(read_start, &mut buf[..len])?;
            }
            Ok(len)
        }

        /// [`Self::read_at`] into memory that needs no initialization. Returns
        /// the part of `buf` that was written.
        pub fn raw_read_at<'a>(
            &self,
            buf: &'a mut [MaybeUninit<u8>],
            read_start: usize,
        ) -> Result<&'a mut [u8]> {
            let mut bytes = vec![0; self.len().saturating_sub(read_start).min(buf.len())];
            let len = self.read_at(&mut bytes, read_start)?;
            Ok(buf[..len].write_copy_of_slice(&bytes))
        }

        /// [`Self::read_at`] that fails if it cannot fill `buf`.
        pub fn read_at_exact(&self, buf: &mut [u8], read_start: usize) -> Result<()> {
            if self.read_at(buf, read_start)? == buf.len() {
                Ok(())
            } else {
                Err(Error::BlobSizeError)
            }
        }

        /// [`Self::raw_read_at`] that fails if it cannot fill `buf`.
        pub fn raw_read_at_exact<'a>(
            &self,
            buf: &'a mut [MaybeUninit<u8>],
            read_start: usize,
        ) -> Result<&'a mut [u8]> {
            let wanted = buf.len();
            let read = self.raw_read_at(buf, read_start)?;
            if read.len() == wanted {
                Ok(read)
            } else {
                Err(Error::BlobSizeError)
            }
        }
    }

    impl io::Read for Blob<'_> {
        /// Returns `Ok(0)` at the end of the value.
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let len = self.within_reach(buf.len());
            if len > 0 {
                self.read_bytes(self.position, &mut buf[..len])
                    .map_err(io::Error::other)?;
                self.position += len;
            }
            Ok(len)
        }
    }

    impl io::Write for Blob<'_> {
        /// Returns `Ok(0)` at the end of the value, which cannot grow.
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let len = self.within_reach(buf.len());
            if len > 0 {
                self.write_bytes(self.position, &buf[..len])
                    .map_err(io::Error::other)?;
                self.position += len;
            }
            Ok(len)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl io::Seek for Blob<'_> {
        fn seek(&mut self, to: io::SeekFrom) -> io::Result<u64> {
            let from = |base: usize, offset: i64| {
                i64::try_from(base)
                    .unwrap_or(i64::MAX)
                    .saturating_add(offset)
            };
            let position = match to {
                io::SeekFrom::Start(offset) => i64::try_from(offset).unwrap_or(i64::MAX),
                io::SeekFrom::Current(offset) => from(self.position, offset),
                io::SeekFrom::End(offset) => from(self.len(), offset),
            };
            let refuse = |what: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, what));
            let Ok(offset) = u64::try_from(position) else {
                return refuse("invalid seek to negative position");
            };
            match usize::try_from(offset) {
                Ok(position) if position <= self.len() => {
                    self.position = position;
                    Ok(offset)
                }
                _ => refuse("invalid seek to position past end of blob"),
            }
        }
    }

    impl Drop for Blob<'_> {
        fn drop(&mut self) {
            let _ = self.close_handle();
        }
    }

    /// A BLOB of this many zero bytes as a parameter, to be filled through a
    /// [`Blob`].
    #[derive(Copy, Clone, Debug)]
    pub struct ZeroBlob(pub u64);

    impl ToSql for ZeroBlob {
        fn to_sql(&self) -> Result<ToSqlOutput<'_>> {
            Ok(ToSqlOutput::ZeroBlob(self.0))
        }
    }
}

/// Being told of data changes, as in `rusqlite::hooks`: see
/// [`Connection::update_hook`].
pub mod hooks {
    use fsqlite_core::connection::RowAction;

    /// What happened to a row.
    #[allow(non_camel_case_types)]
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    #[repr(i32)]
    #[non_exhaustive]
    pub enum Action {
        /// Unsupported / unexpected action
        UNKNOWN = -1,
        /// DELETE command
        SQLITE_DELETE = 9,
        /// INSERT command
        SQLITE_INSERT = 18,
        /// UPDATE command
        SQLITE_UPDATE = 23,
    }

    impl From<i32> for Action {
        fn from(code: i32) -> Self {
            match code {
                9 => Self::SQLITE_DELETE,
                18 => Self::SQLITE_INSERT,
                23 => Self::SQLITE_UPDATE,
                _ => Self::UNKNOWN,
            }
        }
    }

    impl From<RowAction> for Action {
        fn from(action: RowAction) -> Self {
            match action {
                RowAction::Delete => Self::SQLITE_DELETE,
                RowAction::Insert => Self::SQLITE_INSERT,
                RowAction::Update => Self::SQLITE_UPDATE,
            }
        }
    }

    /// What an authorizer is asked: see
    /// [`Connection::authorizer`](super::Connection::authorizer).
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub struct AuthContext<'c> {
        /// The action to be authorized.
        pub action: AuthAction<'c>,
        /// The database name, if applicable.
        pub database_name: Option<&'c str>,
        /// The innermost trigger or view the access comes from. `None` if it
        /// is the statement itself.
        pub accessor: Option<&'c str>,
    }

    /// An action of a statement, and what it acts on.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    #[non_exhaustive]
    #[allow(missing_docs)]
    pub enum AuthAction<'c> {
        /// An action without the names that belong to it.
        Unknown {
            code: i32,
            arg1: Option<&'c str>,
            arg2: Option<&'c str>,
        },
        CreateIndex {
            index_name: &'c str,
            table_name: &'c str,
        },
        CreateTable {
            table_name: &'c str,
        },
        CreateTempIndex {
            index_name: &'c str,
            table_name: &'c str,
        },
        CreateTempTable {
            table_name: &'c str,
        },
        CreateTempTrigger {
            trigger_name: &'c str,
            table_name: &'c str,
        },
        CreateTempView {
            view_name: &'c str,
        },
        CreateTrigger {
            trigger_name: &'c str,
            table_name: &'c str,
        },
        CreateView {
            view_name: &'c str,
        },
        Delete {
            table_name: &'c str,
        },
        DropIndex {
            index_name: &'c str,
            table_name: &'c str,
        },
        DropTable {
            table_name: &'c str,
        },
        DropTempIndex {
            index_name: &'c str,
            table_name: &'c str,
        },
        DropTempTable {
            table_name: &'c str,
        },
        DropTempTrigger {
            trigger_name: &'c str,
            table_name: &'c str,
        },
        DropTempView {
            view_name: &'c str,
        },
        DropTrigger {
            trigger_name: &'c str,
            table_name: &'c str,
        },
        DropView {
            view_name: &'c str,
        },
        Insert {
            table_name: &'c str,
        },
        Pragma {
            pragma_name: &'c str,
            /// The value it is given, if any.
            pragma_value: Option<&'c str>,
        },
        Read {
            table_name: &'c str,
            column_name: &'c str,
        },
        Select,
        Transaction {
            operation: TransactionOperation,
        },
        Update {
            table_name: &'c str,
            column_name: &'c str,
        },
        Attach {
            filename: &'c str,
        },
        Detach {
            database_name: &'c str,
        },
        AlterTable {
            database_name: &'c str,
            table_name: &'c str,
        },
        Reindex {
            index_name: &'c str,
        },
        Analyze {
            table_name: &'c str,
        },
        CreateVtable {
            table_name: &'c str,
            module_name: &'c str,
        },
        DropVtable {
            table_name: &'c str,
            module_name: &'c str,
        },
        Function {
            function_name: &'c str,
        },
        Savepoint {
            operation: TransactionOperation,
            savepoint_name: &'c str,
        },
        Recursive,
    }

    impl<'c> AuthAction<'c> {
        pub(super) fn of(
            action: fsqlite_func::AuthAction,
            arg1: Option<&'c str>,
            arg2: Option<&'c str>,
        ) -> Self {
            use fsqlite_func::AuthAction as Asked;
            match (action, arg1, arg2) {
                (Asked::CreateIndex, Some(index_name), Some(table_name)) => Self::CreateIndex {
                    index_name,
                    table_name,
                },
                (Asked::CreateTable, Some(table_name), _) => Self::CreateTable { table_name },
                (Asked::CreateTempIndex, Some(index_name), Some(table_name)) => {
                    Self::CreateTempIndex {
                        index_name,
                        table_name,
                    }
                }
                (Asked::CreateTempTable, Some(table_name), _) => {
                    Self::CreateTempTable { table_name }
                }
                (Asked::CreateTempTrigger, Some(trigger_name), Some(table_name)) => {
                    Self::CreateTempTrigger {
                        trigger_name,
                        table_name,
                    }
                }
                (Asked::CreateTempView, Some(view_name), _) => Self::CreateTempView { view_name },
                (Asked::CreateTrigger, Some(trigger_name), Some(table_name)) => {
                    Self::CreateTrigger {
                        trigger_name,
                        table_name,
                    }
                }
                (Asked::CreateView, Some(view_name), _) => Self::CreateView { view_name },
                (Asked::Delete, Some(table_name), _) => Self::Delete { table_name },
                (Asked::DropIndex, Some(index_name), Some(table_name)) => Self::DropIndex {
                    index_name,
                    table_name,
                },
                (Asked::DropTable, Some(table_name), _) => Self::DropTable { table_name },
                (Asked::DropTempIndex, Some(index_name), Some(table_name)) => Self::DropTempIndex {
                    index_name,
                    table_name,
                },
                (Asked::DropTempTable, Some(table_name), _) => Self::DropTempTable { table_name },
                (Asked::DropTempTrigger, Some(trigger_name), Some(table_name)) => {
                    Self::DropTempTrigger {
                        trigger_name,
                        table_name,
                    }
                }
                (Asked::DropTempView, Some(view_name), _) => Self::DropTempView { view_name },
                (Asked::DropTrigger, Some(trigger_name), Some(table_name)) => Self::DropTrigger {
                    trigger_name,
                    table_name,
                },
                (Asked::DropView, Some(view_name), _) => Self::DropView { view_name },
                (Asked::Insert, Some(table_name), _) => Self::Insert { table_name },
                (Asked::Pragma, Some(pragma_name), pragma_value) => Self::Pragma {
                    pragma_name,
                    pragma_value,
                },
                (Asked::Read, Some(table_name), Some(column_name)) => Self::Read {
                    table_name,
                    column_name,
                },
                (Asked::Select, ..) => Self::Select,
                (Asked::Transaction, Some(operation), _) => Self::Transaction {
                    operation: TransactionOperation::of(operation),
                },
                (Asked::Update, Some(table_name), Some(column_name)) => Self::Update {
                    table_name,
                    column_name,
                },
                (Asked::Attach, Some(filename), _) => Self::Attach { filename },
                (Asked::Detach, Some(database_name), _) => Self::Detach { database_name },
                (Asked::AlterTable, Some(database_name), Some(table_name)) => Self::AlterTable {
                    database_name,
                    table_name,
                },
                (Asked::Reindex, Some(index_name), _) => Self::Reindex { index_name },
                (Asked::Analyze, Some(table_name), _) => Self::Analyze { table_name },
                (Asked::CreateVtable, Some(table_name), Some(module_name)) => Self::CreateVtable {
                    table_name,
                    module_name,
                },
                (Asked::DropVtable, Some(table_name), Some(module_name)) => Self::DropVtable {
                    table_name,
                    module_name,
                },
                (Asked::Function, _, Some(function_name)) => Self::Function { function_name },
                (Asked::Savepoint, Some(operation), Some(savepoint_name)) => Self::Savepoint {
                    operation: TransactionOperation::of(operation),
                    savepoint_name,
                },
                (Asked::Recursive, ..) => Self::Recursive,
                (action, arg1, arg2) => Self::Unknown {
                    code: action.code(),
                    arg1,
                    arg2,
                },
            }
        }
    }

    /// What a transaction statement does. COMMIT is `Unknown`, as in rusqlite.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    #[non_exhaustive]
    #[allow(missing_docs)]
    pub enum TransactionOperation {
        Unknown,
        Begin,
        Release,
        Rollback,
    }

    impl TransactionOperation {
        fn of(name: &str) -> Self {
            match name {
                "BEGIN" => Self::Begin,
                "RELEASE" => Self::Release,
                "ROLLBACK" => Self::Rollback,
                _ => Self::Unknown,
            }
        }
    }

    /// An authorizer's answer.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    #[non_exhaustive]
    pub enum Authorization {
        /// Authorize the action.
        Allow,
        /// Leave the thing out, but without an error.
        Ignore,
        /// Refuse the statement.
        Deny,
    }

    /// A closure as the engine's authorizer.
    pub(super) struct AuthorizerClosure<F>(pub(super) std::sync::Mutex<F>);

    impl<F> fsqlite_func::Authorizer for AuthorizerClosure<F>
    where
        F: for<'r> FnMut(AuthContext<'r>) -> Authorization + Send,
    {
        fn authorize(
            &self,
            action: fsqlite_func::AuthAction,
            arg1: Option<&str>,
            arg2: Option<&str>,
            database_name: Option<&str>,
            accessor: Option<&str>,
        ) -> fsqlite_func::AuthResult {
            // Locked already: the closure prepares a statement itself. After a
            // panic its state is not to be trusted.
            let Ok(mut closure) = self.0.try_lock() else {
                return fsqlite_func::AuthResult::Deny;
            };
            match (*closure)(AuthContext {
                action: AuthAction::of(action, arg1, arg2),
                database_name,
                accessor,
            }) {
                Authorization::Allow => fsqlite_func::AuthResult::Ok,
                Authorization::Ignore => fsqlite_func::AuthResult::Ignore,
                Authorization::Deny => fsqlite_func::AuthResult::Deny,
            }
        }
    }
}

/// Run-time limits, like rusqlite's `limits` module.
pub mod limits {
    use super::{Connection, Result, failure, ffi, shared};

    /// What [`Connection::set_limit`] limits.
    #[derive(Copy, Clone, Debug)]
    #[repr(i32)]
    #[non_exhaustive]
    #[allow(non_camel_case_types, clippy::enum_variant_names)] // rusqlite's names
    pub enum Limit {
        /// The bytes of a string, a BLOB or a row.
        SQLITE_LIMIT_LENGTH = ffi::SQLITE_LIMIT_LENGTH,
        /// The bytes of a statement.
        SQLITE_LIMIT_SQL_LENGTH = ffi::SQLITE_LIMIT_SQL_LENGTH,
        /// The columns of a table, an index, a result or a clause.
        SQLITE_LIMIT_COLUMN = ffi::SQLITE_LIMIT_COLUMN,
        /// The depth of an expression.
        SQLITE_LIMIT_EXPR_DEPTH = ffi::SQLITE_LIMIT_EXPR_DEPTH,
        /// The terms of a compound SELECT.
        SQLITE_LIMIT_COMPOUND_SELECT = ffi::SQLITE_LIMIT_COMPOUND_SELECT,
        /// The operations of a compiled statement.
        SQLITE_LIMIT_VDBE_OP = ffi::SQLITE_LIMIT_VDBE_OP,
        /// The arguments of a function.
        SQLITE_LIMIT_FUNCTION_ARG = ffi::SQLITE_LIMIT_FUNCTION_ARG,
        /// The attached databases.
        SQLITE_LIMIT_ATTACHED = ffi::SQLITE_LIMIT_ATTACHED,
        /// The bytes of a `LIKE` or `GLOB` pattern.
        SQLITE_LIMIT_LIKE_PATTERN_LENGTH = ffi::SQLITE_LIMIT_LIKE_PATTERN_LENGTH,
        /// The largest index of a parameter.
        SQLITE_LIMIT_VARIABLE_NUMBER = ffi::SQLITE_LIMIT_VARIABLE_NUMBER,
        /// The depth of triggers that fire triggers.
        SQLITE_LIMIT_TRIGGER_DEPTH = ffi::SQLITE_LIMIT_TRIGGER_DEPTH,
        /// The helper threads of a statement.
        SQLITE_LIMIT_WORKER_THREADS = ffi::SQLITE_LIMIT_WORKER_THREADS,
        /// The tables, indexes, views and triggers of a schema.
        SQLITE_LIMIT_SCHEMA = ffi::SQLITE_LIMIT_SCHEMA,
        /// The statements in the body of a trigger.
        SQLITE_LIMIT_TRIGGER_STEPS = ffi::SQLITE_LIMIT_TRIGGER_STEPS,
        /// The depth of the parser's stack.
        SQLITE_LIMIT_PARSER_DEPTH = ffi::SQLITE_LIMIT_PARSER_DEPTH,
    }

    impl Connection {
        /// The present value of `limit`.
        pub fn limit(&self, limit: Limit) -> Result<i32> {
            shared::change_limit(&mut self.limits(), limit as i32, -1).ok_or_else(|| {
                let message = format!("{limit:?} is invalid");
                failure(ffi::SQLITE_RANGE, message)
            })
        }

        /// Change `limit` and return its value from before.
        ///
        /// The limits on the length of a value that is bound or read from a
        /// BLOB handle, on the length of a statement and on the number of its
        /// parameters follow, up to the values that the engine starts with. The
        /// others are fixed: a new value changes nothing, as
        /// [`Connection::limit`] tells.
        pub fn set_limit(&self, limit: Limit, new_val: i32) -> Result<i32> {
            if new_val < 0 {
                let message = format!("{new_val} is invalid");
                return Err(failure(ffi::SQLITE_RANGE, message));
            }
            let mut limits = self.limits();
            let previous = shared::change_limit(&mut limits, limit as i32, new_val);
            if limits != self.limits() {
                self.extras().limits.set(limits);
            }
            previous.ok_or_else(|| {
                let message = format!("{limit:?} is invalid");
                failure(ffi::SQLITE_RANGE, message)
            })
        }
    }
}

/// Switches of a connection, like rusqlite's `config` module.
pub mod config {
    use super::{Connection, Result, failure, ffi, shared};

    /// What [`Connection::set_db_config`] switches.
    #[derive(Copy, Clone, Debug)]
    #[repr(i32)]
    #[non_exhaustive]
    #[allow(non_camel_case_types, clippy::enum_variant_names)] // rusqlite's names
    pub enum DbConfig {
        /// Enforce foreign keys.
        SQLITE_DBCONFIG_ENABLE_FKEY = ffi::SQLITE_DBCONFIG_ENABLE_FKEY,
        /// Let triggers fire. Always on.
        SQLITE_DBCONFIG_ENABLE_TRIGGER = ffi::SQLITE_DBCONFIG_ENABLE_TRIGGER,
        /// Allow `fts3_tokenizer()`. Always off.
        SQLITE_DBCONFIG_ENABLE_FTS3_TOKENIZER = ffi::SQLITE_DBCONFIG_ENABLE_FTS3_TOKENIZER,
        /// Do not checkpoint the WAL when the connection is closed.
        SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE = ffi::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
        /// Keep query plans independent of bound values. Always off.
        SQLITE_DBCONFIG_ENABLE_QPSG = ffi::SQLITE_DBCONFIG_ENABLE_QPSG,
        /// Let `EXPLAIN QUERY PLAN` show the plans of triggers. Always off.
        SQLITE_DBCONFIG_TRIGGER_EQP = ffi::SQLITE_DBCONFIG_TRIGGER_EQP,
        /// Let the next `VACUUM` empty the database. Always off.
        SQLITE_DBCONFIG_RESET_DATABASE = ffi::SQLITE_DBCONFIG_RESET_DATABASE,
        /// Refuse what could damage the database file. Always off.
        SQLITE_DBCONFIG_DEFENSIVE = ffi::SQLITE_DBCONFIG_DEFENSIVE,
        /// Allow writes to `sqlite_schema`.
        SQLITE_DBCONFIG_WRITABLE_SCHEMA = ffi::SQLITE_DBCONFIG_WRITABLE_SCHEMA,
        /// Let `ALTER TABLE ... RENAME` leave triggers and views alone.
        SQLITE_DBCONFIG_LEGACY_ALTER_TABLE = ffi::SQLITE_DBCONFIG_LEGACY_ALTER_TABLE,
        /// Read a name in double quotes that names nothing as a string in
        /// queries and changes.
        SQLITE_DBCONFIG_DQS_DML = ffi::SQLITE_DBCONFIG_DQS_DML,
        /// The same in schema definitions.
        SQLITE_DBCONFIG_DQS_DDL = ffi::SQLITE_DBCONFIG_DQS_DDL,
        /// Allow views. Always on.
        SQLITE_DBCONFIG_ENABLE_VIEW = ffi::SQLITE_DBCONFIG_ENABLE_VIEW,
        /// Create databases that SQLite 3.0 can read. Always off.
        SQLITE_DBCONFIG_LEGACY_FILE_FORMAT = ffi::SQLITE_DBCONFIG_LEGACY_FILE_FORMAT,
        /// Let the schema use functions that are not marked innocuous.
        SQLITE_DBCONFIG_TRUSTED_SCHEMA = ffi::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
        /// Measure how often statements visit their loops. Always off.
        SQLITE_DBCONFIG_STMT_SCANSTATUS = ffi::SQLITE_DBCONFIG_STMT_SCANSTATUS,
        /// Return rows without `ORDER BY` in reverse.
        SQLITE_DBCONFIG_REVERSE_SCANORDER = ffi::SQLITE_DBCONFIG_REVERSE_SCANORDER,
        /// Let `ATTACH` create a database. Always on.
        SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE = ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE,
        /// Let `ATTACH` open a database for writing. Always on.
        SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE = ffi::SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE,
        /// Allow comments in SQL. Always on.
        SQLITE_DBCONFIG_ENABLE_COMMENTS = ffi::SQLITE_DBCONFIG_ENABLE_COMMENTS,
        /// The digits of a floating-point number as text. Always 17.
        SQLITE_DBCONFIG_FP_DIGITS = ffi::SQLITE_DBCONFIG_FP_DIGITS,
    }

    impl Connection {
        /// Whether `config` is on.
        pub fn db_config(&self, config: DbConfig) -> Result<bool> {
            self.configure(config, -1)
        }

        /// Turn `config` on or off, and return what it is then. The engine has
        /// some of them in one state only: the other one is refused.
        pub fn set_db_config(&self, config: DbConfig, new_val: bool) -> Result<bool> {
            self.configure(config, i32::from(new_val))
        }

        fn configure(&self, config: DbConfig, wanted: i32) -> Result<bool> {
            if matches!(config, DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE) {
                if wanted >= 0 {
                    self.extras().checkpoint_on_close.set(wanted == 0);
                }
                return Ok(!self.checkpoints_on_close());
            }
            let state = shared::configure(self.as_async(), config as i32, wanted)?;
            state.map(|state| state != 0).ok_or_else(|| {
                let message = format!("{config:?} cannot be changed");
                failure(ffi::SQLITE_ERROR, message)
            })
        }
    }
}

/// Write-ahead logging, like rusqlite's `wal` module.
pub mod wal {
    use super::{Connection, Name, Result, failure, ffi, shared};

    /// How far a checkpoint goes.
    #[derive(Clone, Copy, Debug, Default)]
    #[repr(i32)]
    #[non_exhaustive]
    pub enum CheckpointMode {
        /// As far as it can without waiting for anyone.
        #[default]
        PASSIVE = ffi::SQLITE_CHECKPOINT_PASSIVE,
        /// To the end of the WAL.
        FULL = ffi::SQLITE_CHECKPOINT_FULL,
        /// And until every reader has left the WAL, so that the next writer
        /// starts it from the beginning.
        RESTART = ffi::SQLITE_CHECKPOINT_RESTART,
        /// And then truncate the WAL.
        TRUNCATE = ffi::SQLITE_CHECKPOINT_TRUNCATE,
        /// Nowhere: only count the frames.
        NOOP = ffi::SQLITE_CHECKPOINT_NOOP,
    }

    impl Connection {
        /// Checkpoint the database `db_name`, or all of them for `None`.
        ///
        /// Returns the number of frames in the WAL and how many of them are in
        /// the database file, those of the first database when there are
        /// several. Both are -1 for a database without a WAL. A checkpoint that
        /// another connection keeps from finishing is a
        /// [`super::ErrorCode::DatabaseBusy`].
        pub fn wal_checkpoint_v2<N: Name>(
            &self,
            db_name: Option<N>,
            mode: CheckpointMode,
        ) -> Result<(i32, i32)> {
            let name = db_name.as_ref().map(N::as_text).transpose()?;
            let mode = match mode {
                CheckpointMode::PASSIVE => "PASSIVE",
                CheckpointMode::FULL => "FULL",
                CheckpointMode::RESTART => "RESTART",
                CheckpointMode::TRUNCATE => "TRUNCATE",
                CheckpointMode::NOOP => "NOOP",
            };
            if self.is_busy() {
                let message = ffi::code_to_str(ffi::SQLITE_LOCKED);
                return Err(failure(ffi::SQLITE_LOCKED, message));
            }
            let mut done = shared::Checkpointed::NOTHING;
            shared::checkpoint(self.as_async(), name.as_deref(), mode, &mut done)?;
            if done.busy {
                let message = ffi::code_to_str(ffi::SQLITE_BUSY);
                return Err(failure(ffi::SQLITE_BUSY, message));
            }
            Ok((done.frames, done.copied))
        }
    }
}

/// Reports about the statements that a connection runs, like rusqlite's `trace`
/// module.
pub mod trace {
    use std::borrow::Cow;
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use super::{Connection, Result, Statement, StatementStatus, ffi};

    bitflags::bitflags! {
        /// The events that [`Connection::trace_v2`] can report.
        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        pub struct TraceEventCodes: u32 {
            /// A statement begins to run.
            const SQLITE_TRACE_STMT = ffi::SQLITE_TRACE_STMT;
            /// A statement has run.
            const SQLITE_TRACE_PROFILE = ffi::SQLITE_TRACE_PROFILE;
            /// A statement returns a row.
            const SQLITE_TRACE_ROW = ffi::SQLITE_TRACE_ROW;
            /// The connection closes.
            const SQLITE_TRACE_CLOSE = ffi::SQLITE_TRACE_CLOSE;
        }
    }

    /// What happened, for the callback of [`Connection::trace_v2`].
    #[derive(Debug)]
    #[non_exhaustive]
    pub enum TraceEvent<'s> {
        /// A statement begins to run; its text.
        Stmt(StmtRef<'s>, &'s str),
        /// A statement has run, or failed; how long it took.
        Profile(StmtRef<'s>, Duration),
        /// A statement returns a row.
        Row(StmtRef<'s>),
        /// The connection closes.
        Close(ConnRef<'s>),
    }

    /// The statement that a [`TraceEvent`] is about.
    #[derive(Debug)]
    pub struct StmtRef<'s>(&'s Statement<'s>);

    impl StmtRef<'_> {
        /// The statement's text.
        #[must_use]
        pub fn sql(&self) -> Cow<'_, str> {
            Cow::Borrowed(self.0.own_sql().unwrap_or_default())
        }

        /// See [`Statement::expanded_sql`].
        #[must_use]
        pub fn expanded_sql(&self) -> Option<String> {
            self.0.expanded_sql()
        }

        /// See [`Statement::get_status`].
        #[must_use]
        pub fn get_status(&self, status: StatementStatus) -> i32 {
            self.0.get_status(status)
        }
    }

    /// The connection that a [`TraceEvent`] is about.
    #[derive(Debug)]
    pub struct ConnRef<'s>(&'s Connection);

    impl ConnRef<'_> {
        /// See [`Connection::is_autocommit`].
        #[must_use]
        pub fn is_autocommit(&self) -> bool {
            self.0.is_autocommit()
        }

        /// See [`Connection::path`].
        #[must_use]
        pub fn db_filename(&self) -> Option<&str> {
            self.0.path()
        }
    }

    /// Shared, so that a call of it holds no borrow of the connection.
    type Callback = Arc<Mutex<dyn FnMut(TraceEvent<'_>) + Send>>;

    /// The callback of [`Connection::trace_v2`] and the events it asked for.
    #[derive(Clone)]
    pub(super) struct Tracer {
        mask: TraceEventCodes,
        callback: Callback,
    }

    impl Tracer {
        fn tell(&self, event: TraceEvent<'_>) {
            if let Ok(mut callback) = self.callback.try_lock() {
                // A panic has nowhere to go: the statement goes on.
                let _ = catch_unwind(AssertUnwindSafe(|| (*callback)(event)));
            }
        }
    }

    impl Connection {
        /// Call `trace_fn` for the events in `mask`, in place of an earlier
        /// callback; for `None` or an empty mask, no more. What it panics with
        /// is dropped.
        ///
        /// As in SQLite, it hears of every statement: also of the `BEGIN` and
        /// `COMMIT` of a [`Transaction`](super::Transaction), and of each one in
        /// a batch. SQLite also reports what it does on its own, as comments
        /// (`-- ...`): the statements of a trigger, and the queries by which it
        /// reads its schema. Those are not reported here, and neither is a
        /// [`Blob`](super::blob::Blob) that is opened, for SQLite a row of a
        /// statement without a text.
        pub fn trace_v2<F>(&mut self, mask: TraceEventCodes, trace_fn: Option<F>) -> Result<()>
        where
            F: FnMut(TraceEvent<'_>) + Send + 'static,
        {
            let tracer = trace_fn
                .filter(|_| !mask.is_empty())
                .map(|trace_fn| Tracer {
                    mask,
                    callback: Arc::new(Mutex::new(trace_fn)),
                });
            let previous = match (self.extras.get(), tracer) {
                (None, None) => None,
                (_, tracer) => self.extras().tracer.replace(tracer),
            };
            // The callback may own anything, so it goes when nothing is
            // borrowed.
            drop(previous);
            Ok(())
        }

        /// Whom to tell of one of `events`, if anyone.
        fn tracer(&self, events: TraceEventCodes) -> Option<Tracer> {
            let tracer = self.extras.get()?.tracer.borrow();
            tracer
                .as_ref()
                .filter(|tracer| tracer.mask.intersects(events))
                .cloned()
        }

        /// Whether anybody is told of statements.
        pub(super) fn traces_statements(&self) -> bool {
            self.tracer(!TraceEventCodes::SQLITE_TRACE_CLOSE).is_some()
        }

        pub(super) fn report_close(&self) {
            if let Some(tracer) = self.tracer(TraceEventCodes::SQLITE_TRACE_CLOSE) {
                tracer.tell(TraceEvent::Close(ConnRef(self)));
            }
        }
    }

    impl Statement<'_> {
        /// Report that a run begins, and time it if someone wants to know.
        pub(super) fn report_start(&self) {
            let conn = self.conn;
            let timed = conn.tracer(TraceEventCodes::SQLITE_TRACE_PROFILE).is_some();
            let tracer = conn.tracer(TraceEventCodes::SQLITE_TRACE_STMT);
            if !timed && tracer.is_none() {
                return;
            }
            // Without a statement, nothing runs.
            let Some(sql) = self.own_sql() else {
                return;
            };
            self.started.set(timed.then(Instant::now));
            if let Some(tracer) = tracer {
                tracer.tell(TraceEvent::Stmt(StmtRef(self), sql));
            }
        }

        pub(super) fn report_row(&self) {
            if let Some(tracer) = self.conn.tracer(TraceEventCodes::SQLITE_TRACE_ROW) {
                tracer.tell(TraceEvent::Row(StmtRef(self)));
            }
        }

        /// Report that a run is over, if it was timed.
        pub(super) fn report_end(&self) {
            if let Some(started) = self.started.take()
                && let Some(tracer) = self.conn.tracer(TraceEventCodes::SQLITE_TRACE_PROFILE)
            {
                tracer.tell(TraceEvent::Profile(StmtRef(self), started.elapsed()));
            }
        }
    }
}

/// Whole databases as bytes, like rusqlite's `serialize` module.
pub mod serialize {
    use std::io::Read;
    use std::ops::{Deref, DerefMut};

    use super::{Connection, Error, Name, Result, failure, ffi, shared};

    /// The bytes that a connection works with, lent out.
    ///
    /// SQLite does that for a database which was deserialized before. This
    /// engine keeps none in one piece, so [`Connection::serialize`] always
    /// returns [`Data::Owned`].
    pub struct SharedData<'conn>(&'conn [u8]);

    /// A copy of a database.
    pub struct OwnedData(Vec<u8>);

    /// In place of rusqlite's `from_raw_nonnull`, which takes a pointer.
    impl From<Vec<u8>> for OwnedData {
        fn from(bytes: Vec<u8>) -> Self {
            Self(bytes)
        }
    }

    /// A serialized database.
    pub enum Data<'conn> {
        /// See [`SharedData`].
        Shared(SharedData<'conn>),
        /// A copy.
        Owned(OwnedData),
    }

    impl Deref for Data<'_> {
        type Target = [u8];

        fn deref(&self) -> &[u8] {
            match self {
                Self::Shared(data) => data,
                Self::Owned(data) => data,
            }
        }
    }

    impl Deref for SharedData<'_> {
        type Target = [u8];

        fn deref(&self) -> &[u8] {
            self.0
        }
    }

    impl Deref for OwnedData {
        type Target = [u8];

        fn deref(&self) -> &[u8] {
            &self.0
        }
    }

    impl DerefMut for OwnedData {
        fn deref_mut(&mut self) -> &mut [u8] {
            &mut self.0
        }
    }

    impl Connection {
        /// The bytes that the database `schema` would have as a file. It fails
        /// while this connection has uncommitted changes.
        pub fn serialize<N: Name>(&mut self, schema: N) -> Result<Data<'_>> {
            let image = shared::database_image(self.as_async(), &schema.as_text()?)?;
            Ok(Data::Owned(image.into()))
        }

        /// [`Connection::deserialize`] with the next `sz` bytes of `read`.
        pub fn deserialize_read_exact<N: Name, R: Read>(
            &mut self,
            schema: N,
            mut read: R,
            sz: usize,
            read_only: bool,
        ) -> Result<()> {
            let mut data = Vec::new();
            data.try_reserve_exact(sz)
                .map_err(|error| failure(ffi::SQLITE_NOMEM, error.to_string()))?;
            data.resize(sz, 0);
            read.read_exact(&mut data).map_err(|error| {
                // Two codes that do not belong together, as in rusqlite.
                let code = ffi::Error {
                    code: ffi::ErrorCode::CannotOpen,
                    extended_code: ffi::SQLITE_IOERR,
                };
                Error::SqliteFailure(code, Some(error.to_string()))
            })?;
            self.deserialize(schema, data.into(), read_only)
        }

        /// [`Connection::deserialize`], read-only, with bytes that are part of
        /// the program.
        pub fn deserialize_bytes<N: Name>(&mut self, schema: N, data: &'static [u8]) -> Result<()> {
            self.load_image(&schema, data, true)
        }

        /// Replace the database `schema` with a serialized one.
        ///
        /// Unlike SQLite this replaces only a database that is in memory, not
        /// one that is a file, and fails for bytes that are no database, where
        /// SQLite does so at their first use. `read_only` makes the whole
        /// connection read-only.
        pub fn deserialize<N: Name>(
            &mut self,
            schema: N,
            data: OwnedData,
            read_only: bool,
        ) -> Result<()> {
            self.load_image(&schema, &data, read_only)
        }

        fn load_image<N: Name>(&self, schema: &N, image: &[u8], read_only: bool) -> Result<()> {
            let schema = schema.as_text()?;
            shared::load_image(self.as_async(), &schema, image, read_only)?;
            Ok(())
        }
    }
}

/// Parameters for a statement, positional or named.
///
/// Positional: `[]`, arrays, tuples, slices of `&dyn ToSql`, [`params!`],
/// [`params_from_iter`]. Named: slices of a [`BindIndex`] and its value,
/// [`named_params!`]. Omitted named parameters retain their previous values;
/// a parameter that has never been bound is NULL.
pub trait Params {
    #[doc(hidden)]
    fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()>;
}

fn bind_positional<I>(
    slots: &BindParameterSlots,
    bindings: &mut [SqliteValue],
    values: I,
) -> Result<()>
where
    I: IntoIterator,
    I::Item: ToSql,
{
    let mut count = 0;
    for value in values {
        count += 1;
        if count > slots.count {
            break;
        }
        bindings[count - 1] = bind_one(&value)?;
    }
    if count != slots.count {
        return Err(Error::InvalidParameterCount(count, slots.count));
    }
    Ok(())
}

fn bind_named<'v, S: BindIndex + 'v, T: ToSql + 'v>(
    slots: &BindParameterSlots,
    bindings: &mut [SqliteValue],
    pairs: impl IntoIterator<Item = &'v (S, T)>,
) -> Result<()> {
    for (name, value) in pairs {
        bind_at(bindings, name.slot_in(slots)?, value)?;
    }
    Ok(())
}

/// Bind `value` to the parameter `index`, counted from one. As in SQLite its
/// conversion comes before the check of the index.
fn bind_at(bindings: &mut [SqliteValue], index: usize, value: &dyn ToSql) -> Result<()> {
    let value = bind_one(value)?;
    let binding = index
        .checked_sub(1)
        .and_then(|index| bindings.get_mut(index))
        .ok_or_else(|| failure(ffi::SQLITE_RANGE, "column index out of range"))?;
    *binding = value;
    Ok(())
}

impl Params for [&(dyn ToSql + Send + Sync); 0] {
    fn bind_to(self, slots: &BindParameterSlots, _bindings: &mut [SqliteValue]) -> Result<()> {
        if slots.count == 0 {
            Ok(())
        } else {
            Err(Error::InvalidParameterCount(0, slots.count))
        }
    }
}

impl Params for () {
    fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
        let empty: [&(dyn ToSql + Send + Sync); 0] = [];
        empty.bind_to(slots, bindings)
    }
}

impl Params for &[&dyn ToSql] {
    fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
        bind_positional(slots, bindings, self.iter().copied())
    }
}

impl<S: BindIndex, T: ToSql> Params for &[(S, T)] {
    fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
        bind_named(slots, bindings, self)
    }
}

macro_rules! params_for_arrays {
    ($($n:literal)+) => {$(
        impl<T: ToSql> Params for [T; $n] {
            fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
                bind_positional(slots, bindings, self)
            }
        }
        impl<T: ToSql + ?Sized> Params for &[&T; $n] {
            fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
                bind_positional(slots, bindings, self.iter().copied())
            }
        }
        impl<S: BindIndex, T: ToSql + ?Sized> Params for &[(S, &T); $n] {
            fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
                bind_named(slots, bindings, self)
            }
        }
    )+};
}

params_for_arrays!(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32);

macro_rules! impls_for_tuples {
    ($(($($field:tt $ty:ident),+))+) => {$(
        /// The leading columns of a row.
        impl<'a, $($ty: FromSql),+> TryFrom<&'a Row<'a>> for ($($ty,)+) {
            type Error = Error;

            fn try_from(row: &'a Row<'a>) -> Result<Self> {
                Ok(($(row.get::<_, $ty>($field)?,)+))
            }
        }
        impl<$($ty: ToSql),+> Params for ($($ty,)+) {
            fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
                let values: &[&dyn ToSql] = &[$(&self.$field),+];
                if values.len() != slots.count {
                    return Err(Error::InvalidParameterCount(values.len(), slots.count));
                }
                bind_positional(slots, bindings, values.iter().copied())
            }
        }
    )+};
}

impls_for_tuples! {
    (0 A)
    (0 A, 1 B)
    (0 A, 1 B, 2 C)
    (0 A, 1 B, 2 C, 3 D)
    (0 A, 1 B, 2 C, 3 D, 4 E)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L, 12 M)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L, 12 M, 13 N)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L, 12 M, 13 N, 14 O)
    (0 A, 1 B, 2 C, 3 D, 4 E, 5 F, 6 G, 7 H, 8 I, 9 J, 10 K, 11 L, 12 M, 13 N, 14 O, 15 P)
}

/// Positional parameters from an iterator, see [`params_from_iter`].
#[derive(Clone, Debug)]
pub struct ParamsFromIter<I>(I);

/// Bind the items of `iter` as positional parameters, in order.
pub fn params_from_iter<I>(iter: I) -> ParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: ToSql,
{
    ParamsFromIter(iter)
}

impl<I> Params for ParamsFromIter<I>
where
    I: IntoIterator,
    I::Item: ToSql,
{
    fn bind_to(self, slots: &BindParameterSlots, bindings: &mut [SqliteValue]) -> Result<()> {
        bind_positional(slots, bindings, self.0)
    }
}

/// Positional parameters, as rusqlite's `params!`:
/// `conn.execute("INSERT INTO t VALUES (?1, ?2)", params![id, name])`.
#[doc(hidden)]
#[macro_export]
macro_rules! __fsqlite_blocking_params {
    () => {
        &[] as &[&dyn $crate::blocking::ToSql]
    };
    ($($param:expr),+ $(,)?) => {
        &[$(&$param as &dyn $crate::blocking::ToSql),+] as &[&dyn $crate::blocking::ToSql]
    };
}

/// Named parameters, as rusqlite's `named_params!`:
/// `stmt.execute(named_params! { ":id": id, ":name": name })`.
#[doc(hidden)]
#[macro_export]
macro_rules! __fsqlite_blocking_named_params {
    () => {
        &[] as &[(&str, &dyn $crate::blocking::ToSql)]
    };
    ($($name:literal: $value:expr),+ $(,)?) => {
        &[$(($name, &$value as &dyn $crate::blocking::ToSql)),+]
            as &[(&str, &dyn $crate::blocking::ToSql)]
    };
}

pub use crate::__fsqlite_blocking_named_params as named_params;
pub use crate::__fsqlite_blocking_params as params;

/// The name of the database that a connection was opened on.
pub const MAIN_DB: &CStr = c"main";
/// The name of the database with the connection's temporary tables.
pub const TEMP_DB: &CStr = c"temp";
/// "No name", where a [`Name`] is optional.
pub const DEFAULT_NAME: Option<&'static str> = None;

/// The version of SQLite whose behaviour the engine has, as SQL
/// `sqlite_version()` reports it.
#[must_use]
pub fn version() -> &'static str {
    fsqlite_types::FRANKENSQLITE_SQLITE_VERSION
}

/// [`version`] as one number: 3.52.0 is `3_052_000`.
#[must_use]
pub fn version_number() -> i32 {
    fsqlite_types::FRANKENSQLITE_SQLITE_VERSION_NUMBER.cast_signed()
}

/// The name of a database (`main`, `temp`, or the one `ATTACH` gave it), of a
/// table, a column, a function or a collation.
pub trait Name: fmt::Debug {
    #[doc(hidden)]
    fn as_text(&self) -> Result<Cow<'_, str>>;
}

impl Name for &str {
    fn as_text(&self) -> Result<Cow<'_, str>> {
        // Refuses a NUL, as the C string that rusqlite makes of it does.
        let _name = CString::new(*self)?;
        Ok(Cow::Borrowed(self))
    }
}

impl Name for &CStr {
    fn as_text(&self) -> Result<Cow<'_, str>> {
        Ok(Cow::Borrowed(self.to_str()?))
    }
}

fn is_identifier(name: &str) -> bool {
    name.chars().enumerate().all(|(index, ch)| {
        ch.is_ascii_alphabetic()
            || ch == '_'
            || ch > '\x7f'
            || (index > 0 && (ch.is_ascii_digit() || ch == '$'))
    })
}

fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// A parameter value as SQL literal text, for `PRAGMA name = value`.
fn sql_literal(value: &dyn ToSql) -> Result<String> {
    let unsupported = |value: &dyn fmt::Debug| {
        let message = format!("Unsupported value \"{value:?}\"");
        failure(ffi::SQLITE_MISUSE, message)
    };
    let output = value.to_sql()?;
    let value = match &output {
        ToSqlOutput::Borrowed(value) => *value,
        ToSqlOutput::Owned(value) => ValueRef::from(value),
        ToSqlOutput::ZeroBlob(_) | ToSqlOutput::Arg(_) => return Err(unsupported(&output)),
    };
    match value {
        ValueRef::Integer(i) => Ok(i.to_string()),
        ValueRef::Real(f) => Ok(f.to_string()),
        ValueRef::Text(bytes) => Ok(format!(
            "'{}'",
            std::str::from_utf8(bytes)?.replace('\'', "''")
        )),
        ValueRef::Null | ValueRef::Blob(_) => Err(unsupported(&value)),
    }
}

/// Entries kept in a connection's parameter-layout cache before it is reset.
const PARAMETER_CACHE_LIMIT: usize = 512;

/// The SQL text SQLite reads from `sql`. rusqlite passes the text with its
/// byte length, and `sqlite3_prepare_v3` parses a copy up to the first NUL,
/// so a NUL ends the SQL: what follows it is never prepared or run.
fn sql_before_nul(sql: &str) -> &str {
    sql.find('\0').map_or(sql, |end| &sql[..end])
}

/// The error for `sql`, the text an API call was given, failing with `error`
/// because it does not parse, or for a reason that is about no token.
///
/// SQLite records the byte offset of the offending token for an
/// unrecognized token and for `near "X": syntax error`, and rusqlite
/// reports those as [`Error::SqlInputError`]. Its `sql` is the text
/// of the failing preparation: rusqlite prepares one statement at a time, so
/// that is the call's text from the failing statement on, including anything
/// after a NUL. Every other failure, including `incomplete input`, stays
/// [`Error::SqliteFailure`]. [`Connection::prepare_error`] also knows the
/// place of a name that means nothing.
fn parse_error(sql: &str, error: FrankenError) -> Error {
    if matches!(
        error,
        FrankenError::SyntaxError { .. } | FrankenError::FunctionError(_)
    ) {
        let parsed = sql_before_nul(sql);
        let mut start = 0;
        loop {
            let text = &parsed[start..];
            match parse_first_statement_with_tail(text) {
                Ok(Some((_, end))) if end > 0 && end < text.len() => start += end,
                Ok(_) => break,
                Err(parse_error) => {
                    let at_token = parse_error.span.start < parse_error.span.end
                        && matches!(
                            parse_error.kind,
                            ParseErrorKind::Tokenizer | ParseErrorKind::UnexpectedToken
                        );
                    let offset = i32::try_from(parse_error.span.start).unwrap_or(i32::MAX);
                    // Reclassify only the engine's own report of this parse
                    // failure, never a runtime error that happens to share a
                    // FunctionError.
                    let msg = error.to_string();
                    if at_token
                        && crate::Connection::parse_error_to_franken_error(text, parse_error)
                            .to_string()
                            == msg
                    {
                        return Error::SqlInputError {
                            error: ffi::Error::new(ffi::SQLITE_ERROR),
                            msg,
                            sql: sql[start..].to_owned(),
                            offset,
                        };
                    }
                    break;
                }
            }
        }
    }
    error.into()
}

fn validate_function_name_arity(name: &str, n_arg: i32) -> Result<()> {
    let max_args = i32::from(fsqlite_types::limits::MAX_FUNCTION_ARG);
    if !(-1..=max_args).contains(&n_arg) || name.len() > 255 {
        return Err(misuse());
    }
    Ok(())
}

fn misuse() -> Error {
    failure(ffi::SQLITE_MISUSE, "bad parameter or other API misuse")
}

/// A mutex accepts Send callbacks with interior state that is not Sync,
/// preserving rusqlite's public callback bound.
struct CollationClosure<F> {
    name: String,
    compare: std::sync::Mutex<F>,
}

impl<F> fsqlite_func::collation::CollationFunction for CollationClosure<F>
where
    F: Fn(&str, &str) -> CmpOrdering + Send,
{
    fn name(&self) -> &str {
        &self.name
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> CmpOrdering {
        let left = String::from_utf8_lossy(left);
        let right = String::from_utf8_lossy(right);
        let compare = self
            .compare
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Collations have no SQL error channel. Match rusqlite's trampoline.
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            (*compare)(left.as_ref(), right.as_ref())
        }))
        .unwrap_or(CmpOrdering::Less)
    }
}

/// A connection to a database file or an in-memory database.
pub struct Connection {
    /// Boxed: the engine connection is kilobytes, and this handle is moved.
    inner: Option<Box<crate::Connection>>,
    parameter_slots: RefCell<HashMap<Box<str>, Arc<BindParameterSlots>>>,
    no_parameters: Arc<BindParameterSlots>,
    /// What functions keep while the current statement runs.
    auxiliary: Arc<functions::AuxiliaryData>,
    transaction_behavior: TransactionBehavior,
    /// How many [`Rows`] have been stepped and not to their end.
    unfinished_queries: Cell<usize>,
    /// What only a few programs ask for, empty until one does.
    extras: OnceCell<Box<Extras>>,
    /// The strings that `column_metadata` has lent out.
    kept_texts: KeptTexts,
}

/// The settings and callbacks of a connection that no statement has to look
/// at until the application sets one.
struct Extras {
    busy_handler: RefCell<Option<BusyHandler>>,
    collation_needed: Cell<Option<CollationNeeded>>,
    limits: Cell<shared::Limits>,
    checkpoint_on_close: Cell<bool>,
    tracer: RefCell<Option<trace::Tracer>>,
}

impl Default for Extras {
    fn default() -> Self {
        Self {
            busy_handler: RefCell::default(),
            collation_needed: Cell::default(),
            limits: Cell::new(shared::ENGINE_LIMITS),
            checkpoint_on_close: Cell::new(true),
            tracer: RefCell::default(),
        }
    }
}

/// Shared, so that a call of it holds no borrow of the connection.
type BusyHandler = Arc<std::sync::Mutex<dyn FnMut(i32) -> bool + Send>>;

/// Whether `handler` wants another try after `tries` of them. A handler that
/// panics does not.
fn ask_busy_handler(handler: &BusyHandler, tries: i32) -> bool {
    handler.try_lock().is_ok_and(|mut handler| {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| (*handler)(tries)))
            .unwrap_or(false)
    })
}

/// What the statement `sql` does with the connection's transaction.
fn transaction_use(sql: &str) -> shared::TransactionUse {
    match parse_first_statement_with_tail(sql) {
        Ok(Some((statement, _))) => shared::TransactionUse::of(&statement),
        _ => shared::TransactionUse::Read,
    }
}

type CollationNeeded = fn(&Connection, &str) -> Result<()>;

/// C strings that last as long as their owner, each kept once.
#[derive(Default)]
struct KeptTexts(OnceCell<Box<KeptText>>);

struct KeptText {
    text: CString,
    next: KeptTexts,
}

impl KeptTexts {
    fn keep(&self, text: &str) -> Result<&CStr> {
        let mut new = Some(CString::new(text)?);
        let mut place = self;
        loop {
            let kept = place.0.get_or_init(|| {
                Box::new(KeptText {
                    text: new.take().unwrap_or_default(),
                    next: Self::default(),
                })
            });
            match &new {
                Some(text) if *text != kept.text => place = &kept.next,
                _ => return Ok(&kept.text),
            }
        }
    }
}

impl Drop for KeptTexts {
    fn drop(&mut self) {
        // One after the other, and not each within the one before it.
        let mut next = self.0.take();
        while let Some(mut kept) = next {
            next = kept.next.0.take();
        }
    }
}

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Connection")
            .field("path", &self.path())
            .finish_non_exhaustive()
    }
}

impl Connection {
    fn wrap(inner: crate::Connection) -> Self {
        Self {
            inner: Some(Box::new(inner)),
            parameter_slots: RefCell::new(HashMap::new()),
            no_parameters: Arc::new(BindParameterSlots::default()),
            auxiliary: Arc::default(),
            transaction_behavior: TransactionBehavior::Deferred,
            unfinished_queries: Cell::new(0),
            extras: OnceCell::new(),
            kept_texts: KeptTexts::default(),
        }
    }

    fn extras(&self) -> &Extras {
        self.extras.get_or_init(Box::default)
    }

    fn path_text(path: &Path) -> Result<&str> {
        path.to_str()
            .ok_or_else(|| Error::InvalidPath(path.to_path_buf()))
    }

    /// Open (and create if missing) the database at `path`; `":memory:"`
    /// opens a private in-memory database. As in rusqlite this is
    /// [`Connection::open_with_flags`] with the default flags, so `path` may be
    /// a `file:` URI, here and in the connection's `ATTACH` statements.
    pub fn open<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_flags(path, OpenFlags::default())
    }

    /// Open a private in-memory database, see [`Connection::open`].
    pub fn open_in_memory() -> Result<Self> {
        Self::open(":memory:")
    }

    /// Open the database at `path` with SQLite's open flags (read-only,
    /// read-write without create, URI filenames).
    pub fn open_with_flags<P: AsRef<Path>>(path: P, flags: OpenFlags) -> Result<Self> {
        let path = Self::path_text(path.as_ref())?;
        Ok(Self::wrap(block_on(
            crate::compat::open_with_flags_with_env(path, flags, dedicated_thread_env()),
        )?))
    }

    /// Open a private in-memory database with `flags`.
    pub fn open_in_memory_with_flags(flags: OpenFlags) -> Result<Self> {
        Self::open_with_flags(":memory:", flags)
    }

    /// [`Connection::open_with_flags`] through the file system that SQLite
    /// calls `vfs`. There is one, the platform's: `unix`, or `win32` on
    /// Windows. [`Connection::open_with_vfs`] takes one of the caller's own.
    pub fn open_with_flags_and_vfs<P: AsRef<Path>, V: Name>(
        path: P,
        flags: OpenFlags,
        vfs: V,
    ) -> Result<Self> {
        let vfs = vfs.as_text()?;
        if vfs != shared::PLATFORM_VFS {
            return Err(failure(ffi::SQLITE_ERROR, format!("no such vfs: {vfs}")));
        }
        Self::open_with_flags(path, flags)
    }

    /// [`Connection::open_with_flags_and_vfs`] of a private in-memory
    /// database.
    pub fn open_in_memory_with_flags_and_vfs<V: Name>(flags: OpenFlags, vfs: V) -> Result<Self> {
        Self::open_with_flags_and_vfs(":memory:", flags, vfs)
    }

    /// Open (and create if missing) the database at `path` through a
    /// caller-provided [`fsqlite_vfs::Vfs`].
    pub fn open_with_vfs<P: AsRef<Path>, V>(path: P, vfs: V) -> Result<Self>
    where
        V: fsqlite_vfs::Vfs + 'static,
        V::File: 'static,
    {
        let path = Self::path_text(path.as_ref())?;
        Ok(Self::wrap(block_on(
            crate::Connection::open_with_vfs_and_env(path, vfs, dedicated_thread_env()),
        )?))
    }

    /// Open the database at `path` through a caller-provided
    /// [`fsqlite_vfs::Vfs`] with SQLite's open flags.
    pub fn open_with_vfs_and_flags<P: AsRef<Path>, V>(
        path: P,
        vfs: V,
        flags: OpenFlags,
    ) -> Result<Self>
    where
        V: fsqlite_vfs::Vfs + 'static,
        V::File: 'static,
    {
        let path = Self::path_text(path.as_ref())?;
        Ok(Self::wrap(block_on(
            crate::compat::open_with_vfs_flags_and_env(path, vfs, flags, dedicated_thread_env()),
        )?))
    }

    /// The engine connection, for FrankenSQLite APIs this module does not
    /// mirror. Its methods are `async`.
    #[must_use]
    pub fn as_async(&self) -> &crate::Connection {
        self.inner
            .as_deref()
            .expect("connection is open until dropped")
    }

    /// Drive one engine call as a statement that an [`InterruptHandle`] or the
    /// progress handler can stop. `sql` is the text being executed, `None`
    /// while it is only being prepared.
    fn run<T>(
        &self,
        sql: Option<&str>,
        operation: impl Future<Output = std::result::Result<T, FrankenError>>,
    ) -> std::result::Result<T, FrankenError> {
        let result = match self.as_async().begin_interruptible()? {
            None => block_on(operation),
            Some(statement) => {
                let result = block_on(operation);
                block_on(statement.finish(sql, result))
            }
        };
        self.auxiliary.clear();
        result
    }

    /// Prepare the first statement of `sql`.
    fn prepare_first(
        &self,
        sql: &str,
    ) -> std::result::Result<crate::PreparedStatement<'_>, FrankenError> {
        let prepare = || self.run(None, self.as_async().prepare(sql));
        match self.extras.get() {
            None => prepare(),
            Some(extras) => self.with_collations(extras, prepare),
        }
    }

    /// Run the statement `sql` with `attempt`, and again as often as the busy
    /// handler wants to, or a collation that was missing may be there now.
    #[inline]
    fn run_statement<T>(
        &self,
        sql: &str,
        mut attempt: impl FnMut() -> std::result::Result<T, FrankenError>,
    ) -> std::result::Result<T, FrankenError> {
        match self.extras.get() {
            None => attempt(),
            Some(extras) => self.run_with_handlers(extras, sql, &mut attempt),
        }
    }

    #[cold]
    fn run_with_handlers<T>(
        &self,
        extras: &Extras,
        sql: &str,
        attempt: &mut dyn FnMut() -> std::result::Result<T, FrankenError>,
    ) -> std::result::Result<T, FrankenError> {
        let conn = self.as_async();
        let in_transaction = conn.in_transaction() || conn.in_blob_transaction();
        let mut tries = 0;
        loop {
            let error = match self.with_collations(extras, &mut *attempt) {
                Err(error) => error,
                done => return done,
            };
            let handler = extras.busy_handler.borrow().clone();
            let try_again = handler.is_some_and(|handler| {
                shared::is_for_busy_handler(conn, &error, in_transaction, || transaction_use(sql))
                    && ask_busy_handler(&handler, tries)
            });
            if !try_again {
                return Err(error);
            }
            tries = tries.saturating_add(1);
        }
    }

    /// Run `attempt`, and again as long as the callback of
    /// [`Connection::collation_needed`] had the chance to register a collation
    /// that was missing. It is asked for each one once.
    fn with_collations<T>(
        &self,
        extras: &Extras,
        mut attempt: impl FnMut() -> std::result::Result<T, FrankenError>,
    ) -> std::result::Result<T, FrankenError> {
        let mut asked = Vec::new();
        loop {
            let result = attempt();
            let Err(FrankenError::NoSuchCollation { name }) = &result else {
                return result;
            };
            let Some(needed) = extras.collation_needed.get() else {
                return result;
            };
            let key = name.to_ascii_lowercase();
            if asked.contains(&key) {
                return result;
            }
            asked.push(key);
            // Neither its error nor a panic has anywhere to go: the statement
            // fails for want of the collation.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| needed(self, name)));
        }
    }

    /// Refuse a text over a limit that the application has set.
    fn check_length(&self, sql: &str) -> Result<()> {
        let Some(extras) = self.extras.get() else {
            return Ok(());
        };
        // The text that SQLite has for a statement given with its length.
        if sql.len() > shared::limit(&extras.limits.get(), ffi::SQLITE_LIMIT_SQL_LENGTH) {
            return Err(failure(ffi::SQLITE_TOOBIG, "statement too long"));
        }
        Ok(())
    }

    /// Refuse a value over a limit that the application has set, and leave NULL
    /// in its place.
    fn check_values(&self, values: &mut [SqliteValue]) -> Result<()> {
        if self.extras.get().is_some() {
            let limits = self.limits();
            let too_long = |value: &&mut SqliteValue| shared::is_too_long(&limits, value);
            if let Some(value) = values.iter_mut().find(too_long) {
                *value = SqliteValue::Null;
                return Err(FrankenError::TooBig.into());
            }
        }
        Ok(())
    }

    fn limits(&self) -> shared::Limits {
        self.extras
            .get()
            .map_or(shared::ENGINE_LIMITS, |extras| extras.limits.get())
    }

    /// A handle that stops whatever statement this connection is running, from
    /// any thread. The statement fails with [`ErrorCode::OperationInterrupted`],
    /// and an interrupted write rolls back the transaction it is in.
    ///
    /// One difference from rusqlite: when a [`Rows`] is still being stepped,
    /// starting another statement ends the interrupt, which here no longer
    /// reaches the older rows.
    #[must_use]
    pub fn get_interrupt_handle(&self) -> InterruptHandle {
        self.as_async().interrupt_handle()
    }

    /// Whether an interrupt is in effect: one was requested, and no statement
    /// has started since.
    #[must_use]
    pub fn is_interrupted(&self) -> bool {
        self.as_async().is_interrupted()
    }

    /// Call `handler` about every `num_ops` virtual-machine instructions of a
    /// running statement; the statement is interrupted when it returns `true`.
    /// `None`, or a `num_ops` below one, removes the handler.
    ///
    /// A handler that panics lets the statement go on. The engine reports
    /// instructions a few thousand at a time, so with a small `num_ops` the
    /// handler is called less often than in rusqlite.
    pub fn progress_handler<F>(&mut self, num_ops: i32, handler: Option<F>) -> Result<()>
    where
        F: FnMut() -> bool + Send + 'static,
    {
        let handler = handler.map(|mut handler| {
            Box::new(move || {
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(&mut handler))
                    .unwrap_or(false)
            }) as Box<dyn FnMut() -> bool + Send>
        });
        self.as_async().set_progress_handler(num_ops, handler);
        Ok(())
    }

    /// Call `hook` for each row that a statement inserts, updates or deletes,
    /// with the names of its database and table and its rowid. `None` removes
    /// the hook.
    ///
    /// The engine's [`set_update_hook`](crate::Connection::set_update_hook)
    /// says which rows it is told of. A hook that panics lets the statement go
    /// on.
    pub fn update_hook<F>(&mut self, hook: Option<F>) -> Result<()>
    where
        F: FnMut(hooks::Action, &str, &str, i64) + Send + 'static,
    {
        let hook = hook.map(|mut hook| {
            Box::new(
                move |action: crate::RowAction, database: &str, table: &str, rowid| {
                    hook(action.into(), database, table, rowid);
                },
            ) as Box<dyn FnMut(crate::RowAction, &str, &str, i64) + Send>
        });
        self.as_async().set_update_hook(hook);
        Ok(())
    }

    /// Call `hook` each time a transaction that writes is about to commit, a
    /// statement's own included. The transaction is rolled back instead when
    /// it returns `true`. `None` removes the hook.
    ///
    /// The engine's [`set_commit_hook`](crate::Connection::set_commit_hook)
    /// says which transactions those are. A hook that panics lets the
    /// transaction commit.
    pub fn commit_hook<F>(&mut self, hook: Option<F>) -> Result<()>
    where
        F: FnMut() -> bool + Send + 'static,
    {
        let hook = hook.map(|hook| Box::new(hook) as Box<dyn FnMut() -> bool + Send>);
        self.as_async().set_commit_hook(hook);
        Ok(())
    }

    /// Call `hook` each time a transaction has been rolled back, a statement's
    /// own included. `None` removes the hook. See the engine's
    /// [`set_rollback_hook`](crate::Connection::set_rollback_hook).
    pub fn rollback_hook<F>(&mut self, hook: Option<F>) -> Result<()>
    where
        F: FnMut() + Send + 'static,
    {
        let hook = hook.map(|hook| Box::new(hook) as Box<dyn FnMut() + Send>);
        self.as_async().set_rollback_hook(hook);
        Ok(())
    }

    /// Ask `hook` about everything a statement does, each time one is
    /// prepared. `None` asks no one any more.
    ///
    /// The engine's [`set_authorizer`](crate::Connection::set_authorizer) says
    /// what the answers do. A hook that panics refuses the statement, and all
    /// that follow until another one is set.
    pub fn authorizer<F>(&mut self, hook: Option<F>) -> Result<()>
    where
        F: for<'r> FnMut(hooks::AuthContext<'r>) -> hooks::Authorization + Send + 'static,
    {
        let hook = hook.map(|hook| {
            Arc::new(hooks::AuthorizerClosure(std::sync::Mutex::new(hook)))
                as Arc<dyn fsqlite_func::Authorizer>
        });
        self.as_async().set_authorizer(hook);
        Ok(())
    }

    /// The parameter layout of `sql`, cached per SQL text.
    fn slots(&self, sql: &str) -> Arc<BindParameterSlots> {
        if !sql
            .bytes()
            .any(|byte| matches!(byte, b'?' | b':' | b'@' | b'$' | b'#'))
        {
            return Arc::clone(&self.no_parameters);
        }
        if let Some(slots) = self.parameter_slots.borrow().get(sql) {
            return Arc::clone(slots);
        }
        let slots = Arc::new(bind_parameter_slots(sql));
        let mut cache = self.parameter_slots.borrow_mut();
        if cache.len() >= PARAMETER_CACHE_LIMIT {
            cache.clear();
        }
        cache.insert(sql.into(), Arc::clone(&slots));
        slots
    }

    /// Run one statement with `params`; returns the number of rows changed.
    /// A SQL batch is rejected before any of its statements can execute; use
    /// [`Connection::execute_batch`] to run multiple statements. A statement
    /// that returns a row, as a `PRAGMA` may, has run but is refused with
    /// [`Error::ExecuteReturnedResults`].
    pub fn execute<P: Params>(&self, sql: &str, params: P) -> Result<usize> {
        self.check_length(sql)?;
        let text = sql_before_nul(sql);
        // bd-8svl6: text that differs from earlier statements only in its
        // literals runs the cached program of its parameterized form instead
        // of parsing, planning and compiling its own. Any template that does
        // not prepare, or whose execution meets a schema change, takes the
        // statement's own path below, which reports exactly as before. So
        // does a statement that is traced: its reports are about this text,
        // and one with columns, whose rows are refused there.
        let engine = self.as_async();
        if !self.traces_statements()
            && let Some((template, values)) = engine
                .literal_parameterized_form(text)
                .or_else(|| block_on(engine.literal_form_of_any_shape(text)))
        {
            match self.run(None, engine.prepare(&template)) {
                Ok(stmt) if stmt.column_names().is_empty() => {
                    // The text has no parameters, so this rejects exactly the
                    // parameter lists its own statement would reject.
                    params.bind_to(&self.slots(text), &mut [])?;
                    let run = || self.run(Some(text), stmt.execute_with_params(&values));
                    return match self.run_statement(text, run).map_err(Error::from) {
                        Err(error)
                            if error.sqlite_error_code() == Some(ErrorCode::SchemaChanged) =>
                        {
                            self.prepare(sql)?.raw_execute()
                        }
                        other => other,
                    };
                }
                Err(error @ FrankenError::Interrupt) => return Err(error.into()),
                _ => {}
            }
        }
        self.prepare(sql)?.execute(params)
    }

    /// Run the statements in order, stopping on the first error or NUL.
    /// Earlier statements have already executed, including transaction control.
    pub fn execute_batch(&self, sql: &str) -> Result<()> {
        self.check_length(sql)?;
        if self.traces_statements() {
            return self.execute_batch_by_statement(sql);
        }
        let text = sql_before_nul(sql);
        if !text.trim_end().trim_end_matches(';').contains(';') {
            return self
                .run_one(text)
                .map_err(|error| self.batch_error(sql, text, error));
        }
        let mut batch = Batch::new(self, sql);
        loop {
            let rest = &sql[batch.start..];
            let ran = batch.next_with(|conn, statement| {
                conn.run_one(statement)
                    .map_err(|error| conn.batch_error(rest, statement, error))
            })?;
            if ran.is_none() {
                return Ok(());
            }
        }
    }

    /// [`Connection::execute_batch`] with a [`Statement`] for each statement,
    /// which the callback of [`Connection::trace_v2`] is told about.
    fn execute_batch_by_statement(&self, sql: &str) -> Result<()> {
        let mut batch = Batch::new(self, sql);
        while let Some(mut stmt) = fallible_iterator::FallibleIterator::next(&mut batch)? {
            if stmt.column_count() == 0 {
                stmt.raw_execute()?;
            } else {
                stmt.raw_query().next()?;
            }
        }
        Ok(())
    }

    /// The error for the statement at `start` of `sql` that the engine just
    /// failed to prepare with `error`: [`parse_error`], and the place of a
    /// column or a function that does not exist, which the engine keeps.
    fn prepare_error(&self, sql: &str, start: usize, error: FrankenError) -> Error {
        let offset = self.as_async().error_offset();
        match (parse_error(sql, error), offset.map(i32::try_from)) {
            (Error::SqliteFailure(error, Some(msg)), Some(Ok(offset)))
                if error.code == ErrorCode::Unknown =>
            {
                Error::SqlInputError {
                    error,
                    msg,
                    sql: sql[start..].to_owned(),
                    offset,
                }
            }
            (error, _) => error,
        }
    }

    /// The error for `statement`, the first one of `rest`, that the engine
    /// failed to run with `error`. It prepares and runs a batch in one go; only
    /// an error of the preparation is about a place in the text.
    fn batch_error(&self, rest: &str, statement: &str, error: FrankenError) -> Error {
        match parse_error(rest, error) {
            Error::SqliteFailure(error, Some(msg)) if error.code == ErrorCode::Unknown => {
                match self.prepare_first(statement) {
                    Err(again) if again.to_string() == msg => self.prepare_error(rest, 0, again),
                    _ => Error::SqliteFailure(error, Some(msg)),
                }
            }
            error => error,
        }
    }

    /// Run `sql`, a single statement without parameters.
    fn run_one(&self, sql: &str) -> std::result::Result<(), FrankenError> {
        self.run_statement(sql, || {
            self.run(Some(sql), self.as_async().execute_batch(sql))
        })
    }

    /// Compile `sql` into a statement. A NUL ends the SQL, as in SQLite.
    pub fn prepare(&self, sql: &str) -> Result<Statement<'_>> {
        self.check_length(sql)?;
        let text = sql_before_nul(sql);
        let stmt: Box<dyn EngineStatement + '_> = match self.prepare_first(text) {
            Ok(stmt) => Box::new(stmt),
            Err(error) => self.prepare_empty_or_multiple(sql, error)?,
        };
        let slots = self.slots(text);
        if let Some(extras) = self.extras.get() {
            shared::check_statement(&extras.limits.get(), text, slots.count)?;
        }
        let names = stmt.column_names();
        let reprepare_count = stmt.reprepare_count();
        Ok(Statement {
            conn: self,
            sql: text.to_owned(),
            stmt,
            bindings: vec![SqliteValue::Null; slots.count],
            slots,
            names,
            sources: OnceCell::new(),
            reprepare_count,
            runs: Cell::new(0),
            reprepares: Cell::new(0),
            started: Cell::new(None),
        })
    }

    /// [`Connection::prepare`] with hints for the compiler, none of which
    /// change anything here. `SQLITE_PREPARE_NO_VTAB` and
    /// `SQLITE_PREPARE_FROM_DDL` are no hints: they forbid statements, which
    /// the engine cannot do, so they are refused.
    pub fn prepare_with_flags(&self, sql: &str, flags: PrepFlags) -> Result<Statement<'_>> {
        let forbidding = PrepFlags::SQLITE_PREPARE_NO_VTAB | PrepFlags::SQLITE_PREPARE_FROM_DDL;
        if flags.intersects(forbidding) {
            let message = format!("{:?} is not supported", flags & forbidding);
            return Err(failure(ffi::SQLITE_MISUSE, message));
        }
        self.prepare(sql)
    }

    /// The core requires exactly one statement. rusqlite also represents an
    /// empty prepared handle, and validates a batch's later statements before
    /// rejecting the batch. Keep this extra parsing off successful prepares.
    /// `given` is the caller's text; only what precedes a NUL is SQL.
    fn prepare_empty_or_multiple(
        &self,
        given: &str,
        original_error: FrankenError,
    ) -> Result<Box<dyn EngineStatement + '_>> {
        // These are the core parser's two single-statement boundary refusals.
        // In particular, never turn an operational error (cancellation, busy,
        // corruption, encryption) into a successful empty prepared handle or
        // retry preparation after such an error.
        let boundary_refusal = match &original_error {
            FrankenError::ParseError { detail, .. } => detail == "no SQL statement provided",
            FrankenError::NotImplemented(detail) => {
                detail == "multiple statements are not supported in this API path"
            }
            _ => false,
        };
        if !boundary_refusal {
            return Err(self.prepare_error(given, 0, original_error));
        }
        let sql = sql_before_nul(given);
        let first_end = match parse_first_statement_with_tail(sql) {
            Ok(None) => return Ok(Box::new(EmptyStatement)),
            Ok(Some((_, end))) if end < sql.len() => end,
            _ => return Err(parse_error(given, original_error)),
        };
        let first = self
            .prepare_first(&sql[..first_end])
            .map_err(|error| self.prepare_error(given, 0, error))?;
        let mut start = first_end;
        let mut multiple = false;
        loop {
            let tail = &sql[start..];
            match parse_first_statement_with_tail(tail) {
                Ok(None) => break,
                Ok(Some((_, end))) => {
                    // Preparing must not run earlier writes or use their schema
                    // changes to make a later statement valid.
                    let _prepared = self
                        .prepare_first(&tail[..end])
                        .map_err(|error| self.prepare_error(given, start, error))?;
                    multiple = true;
                    start += end;
                }
                Err(_) => {
                    // Preserve the core's SQLite error formatting for the tail.
                    let _prepared = self
                        .prepare_first(tail)
                        .map_err(|error| parse_error(given, error))?;
                    return Err(parse_error(given, original_error));
                }
            }
        }
        if multiple {
            Err(Error::MultipleStatement)
        } else {
            Ok(Box::new(first))
        }
    }

    /// [`Connection::prepare`]. The engine keeps the compiled form of every
    /// statement, so that preparing the same text again is cheap either way.
    pub fn prepare_cached(&self, sql: &str) -> Result<CachedStatement<'_>> {
        self.prepare(sql.trim()).map(CachedStatement)
    }

    /// How many compiled statements to keep. The engine keeps some hundred
    /// without being asked, those of [`Connection::execute`] among them, and no
    /// fewer for a smaller `capacity`.
    pub fn set_prepared_statement_cache_capacity(&self, capacity: usize) {
        self.as_async()
            .set_prepared_statement_cache_capacity(capacity);
    }

    /// Forget the compiled statements that no one is using.
    pub fn flush_prepared_statement_cache(&self) {
        self.as_async().clear_compilation_reuse_caches();
    }

    /// Run a query that returns exactly one row, and map it with `f`:
    /// [`Error::QueryReturnedNoRows`] when it has none, and
    /// [`Error::QueryReturnedMoreThanOneRow`] when it has more.
    pub fn query_one<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.prepare(sql)?.query_one(params, f)
    }

    /// Run a query and map its first row with `f`; [`Error::QueryReturnedNoRows`]
    /// when it has none. Further rows are ignored.
    pub fn query_row<T, P, F>(&self, sql: &str, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.prepare(sql)?.query_row(params, f)
    }

    /// [`Connection::query_row`] with a closure returning its own error type.
    pub fn query_row_and_then<T, E, P, F>(&self, sql: &str, params: P, f: F) -> Result<T, E>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T, E>,
        E: From<Error>,
    {
        let mut stmt = self.prepare(sql)?;
        let mut rows = stmt.query(params)?;
        let row = rows.next()?.ok_or(Error::QueryReturnedNoRows)?;
        f(row)
    }

    /// The rowid of the most recent successful INSERT on this connection.
    #[must_use]
    pub fn last_insert_rowid(&self) -> i64 {
        self.as_async().last_insert_rowid()
    }

    /// Rows changed by the most recent INSERT, UPDATE or DELETE: the value
    /// SQL `changes()` returns, read from the connection's counter
    /// (bd-e64z4; this ran `SELECT changes()` per call).
    #[must_use]
    pub fn changes(&self) -> u64 {
        u64::try_from(self.as_async().last_change_count()).unwrap_or(u64::MAX)
    }

    /// Rows changed by INSERT, UPDATE and DELETE since the connection opened:
    /// the value SQL `total_changes()` returns, read from the connection's
    /// counter (bd-e64z4).
    #[must_use]
    pub fn total_changes(&self) -> u64 {
        u64::try_from(self.as_async().total_change_count()).unwrap_or(u64::MAX)
    }

    /// Whether no explicit transaction is open.
    #[must_use]
    pub fn is_autocommit(&self) -> bool {
        !self.as_async().in_transaction()
    }

    /// How far the transaction of the database `db_name` has got, or, for
    /// `None`, that of the database where it has got farthest.
    ///
    /// Unlike in SQLite, where a transaction starts to read with the first
    /// statement that does, `BEGIN` already fixes what the main database shows:
    /// that is [`TransactionState::Read`] from then on. An attached database
    /// takes part from the first write to it, and only then. Outside of a
    /// transaction the state is [`TransactionState::None`] even while the rows
    /// of a query are being read: they are in memory by then, and hold no
    /// snapshot that a checkpoint would have to wait for.
    pub fn transaction_state<N: Name>(&self, db_name: Option<N>) -> Result<TransactionState> {
        let schema = db_name.as_ref().map(N::as_text).transpose()?;
        self.as_async()
            .transaction_state(schema.as_deref())
            .ok_or_else(|| {
                let message = format!("{db_name:?} is not the name of a valid schema");
                failure(ffi::SQLITE_MISUSE, message)
            })
    }

    /// Whether a query has returned a row and has neither been read to its end
    /// nor dropped.
    #[must_use]
    pub fn is_busy(&self) -> bool {
        self.unfinished_queries.get() != 0
    }

    /// Write the changes of the open transaction to the files ahead of its
    /// commit. The engine keeps them in memory until then, so there is nothing
    /// to do.
    pub fn cache_flush(&self) -> Result<()> {
        Ok(())
    }

    /// Free the memory that the connection can do without. The page cache,
    /// which SQLite empties, stays: it has its limit from `PRAGMA cache_size`.
    pub fn release_memory(&self) -> Result<()> {
        self.as_async().clear_compilation_reuse_caches();
        Ok(())
    }

    /// The name of database number `index`: `main` is 0, `temp` 1, and the
    /// attached ones follow.
    pub fn db_name(&self, index: usize) -> Result<String> {
        self.as_async()
            .databases()
            .into_iter()
            .nth(index)
            .map(|database| database.name)
            .ok_or(Error::InvalidDatabaseIndex(index))
    }

    /// Whether the database `db_name` was opened for reading alone.
    pub fn is_readonly<N: Name>(&self, db_name: N) -> Result<bool> {
        let name = db_name.as_text()?;
        self.as_async()
            .databases()
            .into_iter()
            // As for SQLite there is no `temp` before a statement uses it.
            .find(|database| database.file.is_some() && database.name.eq_ignore_ascii_case(&name))
            .map(|database| database.read_only)
            .ok_or_else(|| {
                let message = format!("{db_name:?} is not the name of a database");
                failure(ffi::SQLITE_MISUSE, message)
            })
    }

    /// Whether the table `table_name` exists in the database `db_name`, or, for
    /// `None`, in any of them.
    pub fn table_exists<N: Name>(&self, db_name: Option<N>, table_name: N) -> Result<bool> {
        Ok(self.table_column(db_name, table_name, None)?.is_some())
    }

    /// Whether the table `table_name` exists, as for
    /// [`Connection::table_exists`], and has the column `column_name`.
    pub fn column_exists<N: Name>(
        &self,
        db_name: Option<N>,
        table_name: N,
        column_name: N,
    ) -> Result<bool> {
        let column = self.table_column(db_name, table_name, Some(column_name))?;
        Ok(column.is_some())
    }

    /// The declared type of a table's column and its collation, whether it is
    /// `NOT NULL`, whether it belongs to the primary key, and whether it is
    /// `AUTOINCREMENT`. A column that does not exist is an error.
    #[allow(clippy::type_complexity)] // rusqlite's signature
    pub fn column_metadata<N: Name>(
        &self,
        db_name: Option<N>,
        table_name: N,
        column_name: N,
    ) -> Result<(Option<&CStr>, Option<&CStr>, bool, bool, bool)> {
        let (table, name) = (table_name.as_text()?, column_name.as_text()?);
        let database = db_name.as_ref().map(N::as_text).transpose()?;
        self.column_details(database.as_deref(), &table, &name)
    }

    #[allow(clippy::type_complexity)] // see `column_metadata`
    fn column_details(
        &self,
        database: Option<&str>,
        table: &str,
        name: &str,
    ) -> Result<(Option<&CStr>, Option<&CStr>, bool, bool, bool)> {
        let column = self
            .as_async()
            .table_column_metadata(database, table, Some(name))
            .ok_or_else(|| {
                let message = format!("no such table column: {table}.{name}");
                failure(ffi::SQLITE_ERROR, message)
            })?;
        let keep = |text: &str| self.kept_texts.keep(text);
        Ok((
            column.declared_type.as_deref().map(keep).transpose()?,
            Some(keep(&column.collation)?),
            column.not_null,
            column.primary_key,
            column.autoincrement,
        ))
    }

    fn table_column<N: Name>(
        &self,
        database: Option<N>,
        table: N,
        column: Option<N>,
    ) -> Result<Option<crate::TableColumnMetadata>> {
        let database = database.as_ref().map(N::as_text).transpose()?;
        let column = column.as_ref().map(N::as_text).transpose()?;
        Ok(self.as_async().table_column_metadata(
            database.as_deref(),
            &table.as_text()?,
            column.as_deref(),
        ))
    }

    /// The path of the database file, empty for a database in memory.
    #[must_use]
    pub fn path(&self) -> Option<&str> {
        self.inner.as_deref().map(crate::Connection::database_file)
    }

    /// Begin a transaction, by default a DEFERRED one (FrankenSQLite runs it
    /// as a concurrent writer: `BEGIN` is `BEGIN CONCURRENT`).
    pub fn transaction(&mut self) -> Result<Transaction<'_>> {
        Transaction::new(self, self.transaction_behavior)
    }

    /// How [`Connection::transaction`] and
    /// [`Connection::unchecked_transaction`] begin from now on.
    pub fn set_transaction_behavior(&mut self, behavior: TransactionBehavior) {
        self.transaction_behavior = behavior;
    }

    /// Begin a transaction with `behavior`.
    pub fn transaction_with_behavior(
        &mut self,
        behavior: TransactionBehavior,
    ) -> Result<Transaction<'_>> {
        Transaction::new(self, behavior)
    }

    /// [`Connection::transaction`] through a shared reference; nesting is the
    /// caller's responsibility (a nested BEGIN fails).
    pub fn unchecked_transaction(&self) -> Result<Transaction<'_>> {
        Transaction::new_unchecked(self, self.transaction_behavior)
    }

    /// Begin a savepoint, opening a transaction if necessary. Dropping it
    /// rolls back its changes; [`Savepoint::commit`] releases it instead.
    pub fn savepoint(&mut self) -> Result<Savepoint<'_>> {
        Savepoint::new(self)
    }

    /// Begin a savepoint with a safely quoted, caller-provided name.
    pub fn savepoint_with_name<T: Into<String>>(&mut self, name: T) -> Result<Savepoint<'_>> {
        Savepoint::with_name(self, name)
    }

    /// Wait up to `timeout` for a lock that another connection holds, 5 seconds
    /// by default. It takes the place of a [`Connection::busy_handler`].
    pub fn busy_timeout(&self, timeout: Duration) -> Result<()> {
        self.set_waiting(i32::try_from(timeout.as_millis()).unwrap_or(i32::MAX), None)
    }

    /// Ask `callback`, instead of waiting for a time, whether to try again when
    /// another connection holds a lock. It gets the number of tries so far. For
    /// `None`, and when it answers `false` or panics, the statement fails with
    /// [`ErrorCode::DatabaseBusy`].
    ///
    /// It is asked where this connection holds nothing that others wait for:
    /// for a statement outside of a transaction, and for a `COMMIT`. Within a
    /// transaction the error comes at once, and that transaction is over when
    /// it has lost a conflict.
    pub fn busy_handler<F>(&mut self, callback: Option<F>) -> Result<()>
    where
        F: FnMut(i32) -> bool + Send + 'static,
    {
        self.set_waiting(
            0,
            callback.map(|callback| -> BusyHandler { Arc::new(std::sync::Mutex::new(callback)) }),
        )
    }

    fn set_waiting(&self, millis: i32, handler: Option<BusyHandler>) -> Result<()> {
        // Not a statement of the application, so nobody who traces hears of it.
        self.run_one(&format!("PRAGMA busy_timeout = {millis}"))?;
        let previous = match (self.extras.get(), handler) {
            (None, None) => None,
            (_, handler) => self.extras().busy_handler.replace(handler),
        };
        // The callback may own anything, so it goes when nothing is borrowed.
        drop(previous);
        Ok(())
    }

    fn pragma_sql(schema: Option<&str>, name: &str) -> Result<String> {
        // A pragma name is an identifier, never a fragment of SQL. In
        // particular, validate it before invoking a caller's ToSql conversion.
        if name.is_empty() || !is_identifier(name) {
            let message = format!("Invalid pragma \"{name}\"");
            return Err(failure(ffi::SQLITE_MISUSE, message));
        }
        Ok(match schema {
            None => format!("PRAGMA {name}"),
            Some(schema) if is_identifier(schema) => format!("PRAGMA {schema}.{name}"),
            Some(schema) => format!("PRAGMA {}.{name}", quote_identifier(schema)),
        })
    }

    /// `PRAGMA [schema.]name = value`.
    #[allow(clippy::needless_pass_by_value)] // rusqlite's signature
    pub fn pragma_update<V: ToSql>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: V,
    ) -> Result<()> {
        let sql = format!(
            "{}={}",
            Self::pragma_sql(schema, name)?,
            sql_literal(&value)?
        );
        // A NUL in a schema or value ends the SQL inside the quoted token, so
        // the pragma fails to prepare (an unrecognized token) and never runs.
        self.execute_batch(&sql)
    }

    /// `PRAGMA [schema.]name = value`, mapping the row it returns with `f`.
    #[allow(clippy::needless_pass_by_value)] // rusqlite's signature
    pub fn pragma_update_and_check<V, T, F>(
        &self,
        schema: Option<&str>,
        name: &str,
        value: V,
        f: F,
    ) -> Result<T>
    where
        V: ToSql,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        let sql = format!(
            "{}={}",
            Self::pragma_sql(schema, name)?,
            sql_literal(&value)?
        );
        self.query_row(&sql, [], f)
    }

    /// Read the value of a pragma that has one row (`PRAGMA [schema.]name`).
    pub fn pragma_query_one<T: FromSql>(&self, schema: Option<&str>, name: &str) -> Result<T> {
        self.query_one(&Self::pragma_sql(schema, name)?, [], |row| row.get(0))
    }

    /// Read a one-value pragma (`PRAGMA [schema.]name`) and map its row.
    pub fn pragma_query_value<T, F>(&self, schema: Option<&str>, name: &str, f: F) -> Result<T>
    where
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        self.query_row(&Self::pragma_sql(schema, name)?, [], f)
    }

    /// Read a pragma's rows (`PRAGMA [schema.]name`), calling `f` on each.
    pub fn pragma_query<F>(&self, schema: Option<&str>, name: &str, mut f: F) -> Result<()>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
    {
        let mut stmt = self.prepare(&Self::pragma_sql(schema, name)?)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            f(row)?;
        }
        Ok(())
    }

    /// Read the rows of an argument-bearing pragma, calling the callback on each.
    ///
    /// For example, pragma(None, "table_info", "accounts", callback) inspects a
    /// table. The name must be a SQLite identifier; the value is quoted as
    /// data. Integer, real, and UTF-8 text values are accepted, as in rusqlite.
    /// A callback error stops iteration and is returned to the caller.
    #[allow(clippy::needless_pass_by_value)] // rusqlite's signature
    pub fn pragma<F, V>(&self, schema: Option<&str>, name: &str, value: V, mut f: F) -> Result<()>
    where
        F: FnMut(&Row<'_>) -> Result<()>,
        V: ToSql,
    {
        let sql = format!(
            "{}({})",
            Self::pragma_sql(schema, name)?,
            sql_literal(&value)?
        );
        let mut stmt = self.prepare(&sql)?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            f(row)?;
        }
        Ok(())
    }

    /// Register `x_func` as the SQL function `fn_name` taking `n_arg`
    /// arguments (`-1`: any number), replacing a function with the same name
    /// and argument count, built-in or not. A function named `regexp` with
    /// two arguments also implements the `REGEXP` operator.
    ///
    /// An error `x_func` returns, and a panic in it ([`Error::UnwindingPanic`]),
    /// fails the statement with SQLITE_ERROR and the error's text, as in
    /// SQLite. Statements prepared before the call must be prepared again.
    pub fn create_scalar_function<F, N: Name, T>(
        &self,
        fn_name: N,
        n_arg: i32,
        flags: functions::FunctionFlags,
        x_func: F,
    ) -> Result<()>
    where
        F: FnMut(&functions::Context<'_>) -> Result<T> + Send + 'static,
        T: ToSql + 'static,
    {
        let name = fn_name.as_text()?;
        validate_function_name_arity(&name, n_arg)?;
        let function = functions::ScalarClosure::new(&name, n_arg, flags, x_func, &self.auxiliary);
        let deterministic = function.deterministic();
        self.as_async()
            .register_scalar_function_with_trust(function, deterministic, flags.trust());
        Ok(())
    }

    /// Add or replace an aggregate SQL function, with a separate accumulator
    /// for each group. `n_arg` is its argument count, or `-1` for variadic.
    ///
    /// Initialization is lazy, and finalization receives `None` for empty
    /// input. Started accumulators are finalized once even if a step fails
    /// or execution is abandoned. Callback errors and panics fail the
    /// statement as in [`Connection::create_scalar_function`].
    ///
    /// Text arguments use UTF-8. Of the flags, `SQLITE_DIRECTONLY` and
    /// `SQLITE_INNOCUOUS` decide where schema SQL may call the function, as
    /// [`functions::FunctionFlags`] describes; the others do not change
    /// aggregate execution.
    pub fn create_aggregate_function<A, D, N: Name, T>(
        &self,
        fn_name: N,
        n_arg: i32,
        flags: functions::FunctionFlags,
        aggregate: D,
    ) -> Result<()>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send + 'static,
        D: functions::Aggregate<A, T> + Send + 'static,
        T: ToSql + 'static,
    {
        let name = fn_name.as_text()?;
        validate_function_name_arity(&name, n_arg)?;
        self.as_async().register_aggregate_function_with_trust(
            functions::AggregateAdapter::<A, D, T>::new(&name, n_arg, aggregate, &self.auxiliary),
            flags.trust(),
        );
        Ok(())
    }

    /// Register an aggregate for both `OVER (...)` and ordinary aggregate calls.
    /// Each partition has its own accumulator. The engine calls `step` for
    /// incoming rows and `inverse` for rows leaving a sliding frame.
    /// Name, arity, and flag handling follow [`Self::create_aggregate_function`].
    pub fn create_window_function<A, N: Name, W, T>(
        &self,
        fn_name: N,
        n_arg: i32,
        flags: functions::FunctionFlags,
        aggregate: W,
    ) -> Result<()>
    where
        A: std::panic::RefUnwindSafe + std::panic::UnwindSafe + Send + 'static,
        W: functions::WindowAggregate<A, T> + Send + 'static,
        T: ToSql + 'static,
    {
        let name = fn_name.as_text()?;
        validate_function_name_arity(&name, n_arg)?;
        self.as_async().register_window_function_with_trust(
            functions::AggregateAdapter::<A, W, T>::new(&name, n_arg, aggregate, &self.auxiliary),
            flags.trust(),
        );
        Ok(())
    }

    /// Add or replace a collation used by comparisons, sorting, grouping,
    /// and indexes on this connection. Names are ASCII case-insensitive;
    /// built-in names such as `NOCASE` can also be replaced.
    ///
    /// The comparator must define a deterministic, transitive ordering.
    /// It receives UTF-8 text, with invalid byte sequences replaced as in
    /// rusqlite. A panic is contained and returns [`std::cmp::Ordering::Less`],
    /// matching rusqlite's collation callback behavior.
    ///
    /// Registration invalidates cached comparison bindings. Rebuild any
    /// existing index with `REINDEX` after changing its collation's ordering.
    /// Names containing NUL are rejected with [`Error::NulError`].
    pub fn create_collation<C, N: Name>(&self, collation_name: N, x_compare: C) -> Result<()>
    where
        C: Fn(&str, &str) -> CmpOrdering + Send + 'static,
    {
        let collation = CollationClosure {
            name: collation_name.as_text()?.into_owned(),
            compare: std::sync::Mutex::new(x_compare),
        };
        self.as_async().register_collation_function(collation);
        Ok(())
    }

    /// Call `callback` with the name of a collation that a statement needs and
    /// that does not exist, for it to call [`Connection::create_collation`]. It
    /// may be asked when the statement is prepared or when it runs.
    ///
    /// What it returns has no effect: a statement whose collation is still
    /// missing fails with an error that names it.
    #[allow(clippy::unnecessary_wraps)] // rusqlite's signature
    pub fn collation_needed(&self, callback: fn(&Self, &str) -> Result<()>) -> Result<()> {
        self.extras().collation_needed.set(Some(callback));
        Ok(())
    }

    /// Remove the SQL function `fn_name` registered for `n_arg` arguments. A
    /// built-in function can be removed too. Removing a function that does not
    /// exist does nothing.
    pub fn remove_function<N: Name>(&self, fn_name: N, n_arg: i32) -> Result<()> {
        let name = fn_name.as_text()?;
        validate_function_name_arity(&name, n_arg)?;
        self.as_async().remove_function(&name, n_arg);
        Ok(())
    }

    /// Remove the collation `collation_name`. Removing one that does not exist
    /// does nothing. A built-in collation that it replaced is back in effect.
    pub fn remove_collation<N: Name>(&self, collation_name: N) -> Result<()> {
        self.as_async().remove_collation(&collation_name.as_text()?);
        Ok(())
    }

    /// Close the connection: roll back an open transaction and checkpoint.
    /// Dropping it does the same; `close` reports a failure.
    #[allow(clippy::result_large_err)] // rusqlite's signature: a failed close returns the connection.
    pub fn close(mut self) -> Result<(), (Self, Error)> {
        match self.close_engine() {
            Ok(()) => {
                self.inner = None;
                Ok(())
            }
            Err(error) => Err((self, error.into())),
        }
    }

    fn checkpoints_on_close(&self) -> bool {
        self.extras
            .get()
            .is_none_or(|extras| extras.checkpoint_on_close.get())
    }

    fn close_engine(&mut self) -> std::result::Result<(), FrankenError> {
        if self.inner.is_some() {
            self.report_close();
        }
        let checkpoint = self.checkpoints_on_close();
        match self.inner.as_mut() {
            None => Ok(()),
            Some(inner) if checkpoint => block_on(inner.close_in_place()),
            Some(inner) => block_on(inner.close_without_checkpoint_in_place()),
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let _ = self.close_engine();
    }
}

/// Prepare statements from a SQL script one at a time with
/// [`fallible_iterator::FallibleIterator::next`]. A caller can execute DDL
/// before preparing the statements that depend on it.
pub struct Batch<'conn, 'sql> {
    conn: &'conn Connection,
    sql: &'sql str,
    end: usize,
    start: usize,
    parser: Option<Parser>,
    parser_start: usize,
}

impl fmt::Debug for Batch<'_, '_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batch")
            .field("offset", &self.start)
            .finish_non_exhaustive()
    }
}

impl<'conn, 'sql> Batch<'conn, 'sql> {
    /// Open a batch on `conn`. Preparation starts at the first call to `next`.
    #[must_use]
    pub fn new(conn: &'conn Connection, sql: &'sql str) -> Self {
        Self {
            conn,
            sql,
            end: sql_before_nul(sql).len(),
            start: 0,
            parser: None,
            parser_start: 0,
        }
    }

    fn next_with<T>(
        &mut self,
        run: impl FnOnce(&'conn Connection, &str) -> Result<T>,
    ) -> Result<Option<T>> {
        if self.start == self.end {
            return Ok(None);
        }
        // Keep one token cursor across successful steps. After an error,
        // retry at the same statement, e.g. after the caller creates a table.
        if self.parser.is_none() {
            self.parser_start = self.start;
            self.parser = Some(Parser::from_sql(&self.sql[self.start..self.end]));
        }
        let parser = self.parser.as_mut().expect("initialized above");
        let tail = match parser.parse_next_statement_with_tail() {
            Ok(Some((_, tail))) => self.parser_start + tail,
            Ok(None) => {
                self.start = self.end;
                return Ok(None);
            }
            Err(mut error) => {
                // The parser's spans cover its whole input. SQLite reports
                // diagnostics relative to the current preparation's tail.
                let skipped = u32::try_from(self.start - self.parser_start).unwrap_or(u32::MAX);
                error.span.start = error.span.start.saturating_sub(skipped);
                error.span.end = error.span.end.saturating_sub(skipped);
                let error = crate::Connection::parse_error_to_franken_error(
                    &self.sql[self.start..self.end],
                    error,
                );
                self.parser = None;
                return Err(parse_error(&self.sql[self.start..], error));
            }
        };
        let value = run(self.conn, &self.sql[self.start..tail]).inspect_err(|_| {
            self.parser = None;
        })?;
        self.start = tail;
        Ok(Some(value))
    }
}

impl<'conn> fallible_iterator::FallibleIterator for Batch<'conn, '_> {
    type Item = Statement<'conn>;
    type Error = Error;

    fn next(&mut self) -> Result<Option<Self::Item>> {
        let rest = &self.sql[self.start..];
        self.next_with(Connection::prepare)
            .map_err(|error| match error {
                Error::SqlInputError {
                    error, msg, offset, ..
                } => Error::SqlInputError {
                    error,
                    msg,
                    sql: rest.to_owned(),
                    offset,
                },
                error => error,
            })
    }
}

/// The engine statement behind a [`Statement`].
///
/// Held as a trait object because `dyn EngineStatement + 'conn` is covariant
/// in `'conn` and the engine's `PreparedStatement<'conn>` is not. That lets a
/// [`Row`] hold `&'stmt Statement<'stmt>` and lend it out through `AsRef`,
/// as rusqlite's does (`row.as_ref().column_index(name)`).
///
/// `conn` and `sql` are the statement's own connection and text.
trait EngineStatement {
    fn execute(&self, conn: &Connection, sql: &str, values: &[SqliteValue]) -> Result<usize>;
    fn query(
        &self,
        conn: &Connection,
        sql: &str,
        values: &[SqliteValue],
    ) -> Result<Vec<crate::Row>>;
    fn column_names(&self) -> Vec<String>;
    fn reprepare_count(&self) -> u64;
}

impl EngineStatement for crate::PreparedStatement<'_> {
    fn execute(&self, conn: &Connection, sql: &str, values: &[SqliteValue]) -> Result<usize> {
        Ok(conn.run_statement(sql, || {
            conn.run(Some(sql), self.execute_with_params(values))
        })?)
    }

    fn query(
        &self,
        conn: &Connection,
        sql: &str,
        values: &[SqliteValue],
    ) -> Result<Vec<crate::Row>> {
        Ok(conn.run_statement(sql, || conn.run(Some(sql), self.query_with_params(values)))?)
    }

    fn column_names(&self) -> Vec<String> {
        Self::column_names(self)
    }

    fn reprepare_count(&self) -> u64 {
        Self::reprepare_count(self)
    }
}

/// sqlite3_prepare_v2 succeeds with a NULL statement for comments, separators,
/// or empty text. A later step on that handle reports SQLITE_MISUSE.
struct EmptyStatement;

impl EngineStatement for EmptyStatement {
    fn execute(&self, _conn: &Connection, _sql: &str, _values: &[SqliteValue]) -> Result<usize> {
        Err(misuse())
    }

    fn query(
        &self,
        _conn: &Connection,
        _sql: &str,
        _values: &[SqliteValue],
    ) -> Result<Vec<crate::Row>> {
        Err(misuse())
    }

    fn column_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn reprepare_count(&self) -> u64 {
        0
    }
}

/// A numeric or named parameter index, as in rusqlite.
pub trait BindIndex: Copy {
    /// Resolve this index to a one-based parameter slot of `stmt`.
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize> {
        self.slot_in(&stmt.slots)
    }

    #[doc(hidden)]
    fn slot_in(&self, slots: &BindParameterSlots) -> Result<usize>;
}

impl BindIndex for usize {
    fn slot_in(&self, _slots: &BindParameterSlots) -> Result<usize> {
        // Conversion of the value precedes numeric range checking in SQLite.
        Ok(*self)
    }
}

impl BindIndex for &str {
    fn slot_in(&self, slots: &BindParameterSlots) -> Result<usize> {
        slots
            .index_of(self)
            .ok_or_else(|| Error::InvalidParameterName((*self).to_owned()))
    }
}

impl BindIndex for &CStr {
    fn slot_in(&self, slots: &BindParameterSlots) -> Result<usize> {
        self.to_str()
            .ok()
            .and_then(|name| slots.index_of(name))
            .ok_or_else(|| Error::InvalidParameterName(self.to_string_lossy().into_owned()))
    }
}

/// A compiled statement.
pub struct Statement<'conn> {
    conn: &'conn Connection,
    sql: String,
    stmt: Box<dyn EngineStatement + 'conn>,
    slots: Arc<BindParameterSlots>,
    bindings: Vec<SqliteValue>,
    names: Vec<String>,
    /// Where the columns come from, looked up for the first who asks.
    sources: OnceCell<Vec<crate::ResultColumnSource>>,
    reprepare_count: u64,
    /// What [`Statement::get_status`] counts.
    runs: Cell<i32>,
    reprepares: Cell<i32>,
    /// When the current run began, if it is timed for [`trace`].
    started: Cell<Option<Instant>>,
}

/// Bounded retry budget for transparent `sqlite3_prepare_v2`-style re-prepare
/// when a held statement is invalidated by `SQLITE_SCHEMA` (for example after
/// redefining a user function or collation on the same connection).
const MAX_SCHEMA_REPREPARE_RETRIES: usize = 5;

impl fmt::Debug for Statement<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Statement")
            .field("sql", &self.sql)
            .field("columns", &self.names)
            .field("parameters", &self.slots.count)
            .finish_non_exhaustive()
    }
}

impl Statement<'_> {
    /// Refresh cached column labels if the inner `PreparedStatement`
    /// transparently re-prepared on a schema or pragma change (bd-w9s20).
    /// Steady-state cost is a single `u64` equality check.
    fn sync_metadata_if_reprepared(&mut self) {
        let current = self.stmt.reprepare_count();
        if current != self.reprepare_count {
            let times = current.saturating_sub(self.reprepare_count);
            self.names = self.stmt.column_names();
            self.count_reprepares(times);
            self.reprepare_count = current;
        }
    }

    fn reprepare_from_sql(&mut self) -> Result<()> {
        let fresh = self.conn.prepare_first(&self.sql)?;
        self.names = fresh.column_names();
        self.reprepare_count = fresh.reprepare_count();
        self.stmt = Box::new(fresh);
        self.count_reprepares(1);
        Ok(())
    }

    fn count_reprepares(&mut self, times: u64) {
        let times = i32::try_from(times).unwrap_or(i32::MAX);
        self.reprepares
            .set(self.reprepares.get().saturating_add(times));
        self.sources = OnceCell::new();
    }

    fn count_run(&self) {
        self.runs.set(self.runs.get().saturating_add(1));
    }

    fn bind<P: Params>(&mut self, params: P) -> Result<()> {
        params.bind_to(&self.slots, &mut self.bindings)?;
        self.conn.check_values(&mut self.bindings)
    }

    fn run_execute(&mut self) -> Result<usize> {
        self.count_run();
        self.report_start();
        let result = self.execute_in_engine();
        self.report_end();
        result
    }

    /// The end of the run is reported by the [`Rows`] that hold the result.
    fn run_query(&mut self) -> Result<Vec<crate::Row>> {
        self.count_run();
        self.report_start();
        self.query_in_engine().inspect_err(|_| self.report_end())
    }

    fn execute_in_engine(&mut self) -> Result<usize> {
        if !self.names.is_empty() {
            if self.query_in_engine()?.is_empty() {
                return Ok(self.conn.as_async().last_change_count());
            }
            self.report_row();
            return Err(Error::ExecuteReturnedResults);
        }
        for attempt in 0..=MAX_SCHEMA_REPREPARE_RETRIES {
            let result = self.stmt.execute(self.conn, &self.sql, &self.bindings);
            self.sync_metadata_if_reprepared();
            match result {
                Err(err)
                    if attempt < MAX_SCHEMA_REPREPARE_RETRIES
                        && err.sqlite_error_code() == Some(ErrorCode::SchemaChanged) =>
                {
                    self.reprepare_from_sql()?;
                }
                other => return other,
            }
        }
        unreachable!("reprepare loop returns on the final attempt")
    }

    fn query_in_engine(&mut self) -> Result<Vec<crate::Row>> {
        for attempt in 0..=MAX_SCHEMA_REPREPARE_RETRIES {
            let result = self.stmt.query(self.conn, &self.sql, &self.bindings);
            self.sync_metadata_if_reprepared();
            match result {
                Err(err)
                    if attempt < MAX_SCHEMA_REPREPARE_RETRIES
                        && err.sqlite_error_code() == Some(ErrorCode::SchemaChanged) =>
                {
                    self.reprepare_from_sql()?;
                }
                other => return other,
            }
        }
        unreachable!("reprepare loop returns on the final attempt")
    }

    /// Run the statement with `params`; returns the number of rows changed.
    /// See [`Connection::execute`] for one that returns rows.
    pub fn execute<P: Params>(&mut self, params: P) -> Result<usize> {
        self.bind(params)?;
        self.raw_execute()
    }

    /// Reset every bound parameter to NULL.
    pub fn clear_bindings(&mut self) {
        self.bindings.fill(SqliteValue::Null);
    }

    /// Bind one parameter without executing the statement. Numeric indexes
    /// start at one; named indexes include their sigil, such as `:name`.
    pub fn raw_bind_parameter<I: BindIndex, T: ToSql>(
        &mut self,
        index: I,
        parameter: T,
    ) -> Result<()> {
        let index = index.slot_in(&self.slots)?;
        bind_at(&mut self.bindings, index, &parameter)?;
        self.conn.check_values(&mut self.bindings)
    }

    /// Execute using the current bindings and return the number of rows changed.
    pub fn raw_execute(&mut self) -> Result<usize> {
        self.run_execute()
    }

    /// Query using the current bindings. The engine materializes the result at
    /// the first [`Rows::next`]; dropping unstepped rows does not execute the
    /// statement.
    pub fn raw_query(&mut self) -> Rows<'_> {
        Rows {
            stmt: None,
            deferred: Some(self),
            pending: Vec::new().into_iter(),
            current: None,
            unfinished: None,
        }
    }

    /// Run an INSERT that must insert exactly one row; returns its rowid.
    pub fn insert<P: Params>(&mut self, params: P) -> Result<i64> {
        match self.execute(params)? {
            1 => Ok(self.conn.last_insert_rowid()),
            changed => Err(Error::StatementChangedRows(changed)),
        }
    }

    /// Bind parameters now. The first [`Rows::next`] executes the statement
    /// and materializes its result.
    pub fn query<P: Params>(&mut self, params: P) -> Result<Rows<'_>> {
        self.bind(params)?;
        Ok(self.raw_query())
    }

    /// Run the query and map each row with `f`.
    pub fn query_map<T, P, F>(&mut self, params: P, f: F) -> Result<MappedRows<'_, F>>
    where
        P: Params,
        F: FnMut(&Row<'_>) -> Result<T>,
    {
        Ok(MappedRows {
            rows: self.query(params)?,
            map: f,
        })
    }

    /// Run the query and map each row with `f`, which returns its own error.
    pub fn query_and_then<T, E, P, F>(&mut self, params: P, f: F) -> Result<AndThenRows<'_, F>>
    where
        P: Params,
        E: From<Error>,
        F: FnMut(&Row<'_>) -> Result<T, E>,
    {
        Ok(AndThenRows {
            rows: self.query(params)?,
            map: f,
        })
    }

    /// Run the query and map its first row; [`Error::QueryReturnedNoRows`]
    /// when it has none.
    pub fn query_row<T, P, F>(&mut self, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        let mut rows = self.query(params)?;
        let row = rows.next()?.ok_or(Error::QueryReturnedNoRows)?;
        f(row)
    }

    /// Run a query that returns exactly one row, and map it with `f`, see
    /// [`Connection::query_one`].
    pub fn query_one<T, P, F>(&mut self, params: P, f: F) -> Result<T>
    where
        P: Params,
        F: FnOnce(&Row<'_>) -> Result<T>,
    {
        let mut rows = self.query(params)?;
        let value = f(rows.next()?.ok_or(Error::QueryReturnedNoRows)?)?;
        match rows.next()? {
            None => Ok(value),
            Some(_) => Err(Error::QueryReturnedMoreThanOneRow),
        }
    }

    /// Whether the query returns at least one row.
    pub fn exists<P: Params>(&mut self, params: P) -> Result<bool> {
        Ok(self.query(params)?.next()?.is_some())
    }

    #[must_use]
    pub fn column_count(&self) -> usize {
        self.names.len()
    }

    /// The result column names, in order (an iterator, as in rusqlite 0.41).
    pub fn column_names(&self) -> impl DoubleEndedIterator<Item = &str> + ExactSizeIterator {
        self.names.iter().map(String::as_str)
    }

    pub fn column_name(&self, index: usize) -> Result<&str> {
        self.names
            .get(index)
            .map(String::as_str)
            .ok_or(Error::InvalidColumnIndex(index))
    }

    /// The index of column `name` (ASCII case-insensitive, like SQLite).
    pub fn column_index(&self, name: &str) -> Result<usize> {
        self.names
            .iter()
            .position(|candidate| candidate.eq_ignore_ascii_case(name))
            .ok_or_else(|| Error::InvalidColumnName(name.to_owned()))
    }

    /// The result columns with the types that their table columns were declared
    /// with.
    pub fn columns(&self) -> impl DoubleEndedIterator<Item = Column<'_>> + ExactSizeIterator {
        self.names
            .iter()
            .enumerate()
            .map(move |(index, name)| Column {
                name,
                decl_type: self
                    .source(index)
                    .and_then(|source| source.declared_type.as_deref()),
            })
    }

    /// The result columns with the table columns that they show.
    pub fn columns_with_metadata(
        &self,
    ) -> impl DoubleEndedIterator<Item = ColumnMetadata<'_>> + ExactSizeIterator {
        self.names.iter().enumerate().map(move |(index, name)| {
            let origin = self
                .source(index)
                .and_then(|source| source.origin.as_deref());
            ColumnMetadata {
                name,
                database: origin.and_then(|origin| origin.database.as_deref()),
                table: origin.map(|origin| origin.table.as_str()),
                origin: origin.map(|origin| origin.column.as_str()),
            }
        })
    }

    /// The database, the table and the name of the table column that result
    /// column `col` shows, and then what [`Connection::column_metadata`] tells
    /// about it. `None` for any other expression.
    #[allow(clippy::type_complexity)] // rusqlite's signature
    pub fn column_metadata(
        &self,
        col: usize,
    ) -> Result<
        Option<(
            &CStr,
            &CStr,
            &CStr,
            Option<&CStr>,
            Option<&CStr>,
            bool,
            bool,
            bool,
        )>,
    > {
        let origin = self
            .source(col)
            .and_then(|source| source.origin.as_deref())
            .and_then(|origin| Some((origin.database.as_deref()?, origin)));
        let Some((database, origin)) = origin else {
            return Ok(None);
        };
        let (data_type, collation, not_null, primary_key, autoincrement) = self
            .conn
            .column_details(Some(database), &origin.table, &origin.column)?;
        let kept = &self.conn.kept_texts;
        Ok(Some((
            kept.keep(database)?,
            kept.keep(&origin.table)?,
            kept.keep(&origin.column)?,
            data_type,
            collation,
            not_null,
            primary_key,
            autoincrement,
        )))
    }

    fn source(&self, index: usize) -> Option<&crate::ResultColumnSource> {
        let sources = self.sources.get_or_init(|| {
            let mut sources = self.parsed().map_or_else(Vec::new, |statement| {
                self.conn.as_async().result_column_sources(&statement)
            });
            // A list of another length belongs to a schema that has changed.
            if sources.len() != self.names.len() {
                sources.clear();
            }
            sources
        });
        sources.get(index)
    }

    /// The statement as the parser reads it, or `None` if it is empty.
    fn parsed(&self) -> Option<fsqlite_ast::Statement> {
        let (statement, _) = parse_first_statement_with_tail(&self.sql).ok()??;
        Some(statement)
    }

    /// The statement's text without what follows it, or `None` if there is no
    /// statement.
    fn own_sql(&self) -> Option<&str> {
        let (_, end) = parse_first_statement_with_tail(&self.sql).ok()??;
        Some(&self.sql[..end])
    }

    /// The statement's text with the bound values in place of its parameters,
    /// or `None` if there is no statement or that would be longer than a string
    /// may be.
    #[must_use]
    pub fn expanded_sql(&self) -> Option<String> {
        let slot_named = |name: &str| self.slots.index_of(name).and_then(|i| i.checked_sub(1));
        let text = shared::expanded_sql(self.own_sql()?, slot_named, |slot, text| {
            let value = self.bindings.get(slot).unwrap_or(&SqliteValue::Null);
            shared::push_literal(value, text);
        });
        let most = shared::limit(&self.conn.limits(), ffi::SQLITE_LIMIT_LENGTH);
        (text.len() <= most).then(|| String::from_utf8_lossy(&text).into_owned())
    }

    /// Whether running the statement changes no database directly. As in
    /// SQLite that is so for `COMMIT`, for `ATTACH`, and for a query that calls
    /// a function which writes.
    #[must_use]
    pub fn readonly(&self) -> bool {
        self.parsed()
            .is_none_or(|statement| shared::is_read_only(&statement))
    }

    /// 1 for an `EXPLAIN`, 2 for an `EXPLAIN QUERY PLAN`, and 0 for any other
    /// statement.
    #[must_use]
    pub fn is_explain(&self) -> i32 {
        self.parsed()
            .map_or(0, |statement| shared::explain_mode(&statement))
    }

    /// How often `status` has happened to the statement. The engine counts
    /// [`StatementStatus::Run`] and [`StatementStatus::RePrepare`]; the others
    /// are always 0.
    #[must_use]
    pub fn get_status(&self, status: StatementStatus) -> i32 {
        self.counter(status).map_or(0, Cell::get)
    }

    /// [`Statement::get_status`], counting from zero again afterwards.
    pub fn reset_status(&self, status: StatementStatus) -> i32 {
        self.counter(status).map_or(0, |counter| counter.replace(0))
    }

    const fn counter(&self, status: StatementStatus) -> Option<&Cell<i32>> {
        match status {
            StatementStatus::Run => Some(&self.runs),
            StatementStatus::RePrepare => Some(&self.reprepares),
            _ => None,
        }
    }

    #[must_use]
    pub fn parameter_count(&self) -> usize {
        self.slots.count
    }

    /// The 1-based index of named parameter `name` (sigil included).
    pub fn parameter_index(&self, name: &str) -> Result<Option<usize>> {
        Ok(self.slots.index_of(name))
    }

    /// The name of parameter `index` (1-based), or `None` for an unnamed slot.
    #[must_use]
    pub fn parameter_name(&self, index: usize) -> Option<&str> {
        self.slots.name_of(index)
    }

    /// Drop the statement, reporting a failure (there is none to report).
    pub fn finalize(self) -> Result<()> {
        Ok(())
    }
}

/// A result column and its declared type, see [`Statement::columns`].
#[derive(Debug)]
pub struct Column<'stmt> {
    name: &'stmt str,
    decl_type: Option<&'stmt str>,
}

impl Column<'_> {
    #[must_use]
    pub const fn name(&self) -> &str {
        self.name
    }

    /// The type in the `CREATE TABLE`; `None` without one, and for an
    /// expression.
    #[must_use]
    pub const fn decl_type(&self) -> Option<&str> {
        self.decl_type
    }
}

/// A result column and the table column that it shows, see
/// [`Statement::columns_with_metadata`]. An expression shows none.
#[derive(Debug)]
pub struct ColumnMetadata<'stmt> {
    name: &'stmt str,
    database: Option<&'stmt str>,
    table: Option<&'stmt str>,
    origin: Option<&'stmt str>,
}

impl ColumnMetadata<'_> {
    #[must_use]
    pub const fn name(&self) -> &str {
        self.name
    }

    #[must_use]
    pub const fn database_name(&self) -> Option<&str> {
        self.database
    }

    #[must_use]
    pub const fn table_name(&self) -> Option<&str> {
        self.table
    }

    #[must_use]
    pub const fn origin_name(&self) -> Option<&str> {
        self.origin
    }
}

/// What [`Statement::get_status`] can tell, `SQLITE_STMTSTATUS_*` in SQLite.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
#[non_exhaustive]
pub enum StatementStatus {
    /// Steps of a full table scan.
    FullscanStep = 1,
    /// Sorts.
    Sort = 2,
    /// Rows inserted into automatic indexes.
    AutoIndex = 3,
    /// Operations of the virtual machine.
    VmStep = 4,
    /// Preparations after a change of the schema.
    RePrepare = 5,
    /// Runs.
    Run = 6,
    /// Rows that a Bloom filter let through.
    FilterMiss = 7,
    /// Rows that a Bloom filter kept from a join.
    FilterHit = 8,
    /// Bytes of memory.
    MemUsed = 99,
}

/// A [`Statement`] from [`Connection::prepare_cached`].
#[derive(Debug)]
pub struct CachedStatement<'conn>(Statement<'conn>);

impl<'conn> Deref for CachedStatement<'conn> {
    type Target = Statement<'conn>;

    fn deref(&self) -> &Statement<'conn> {
        &self.0
    }
}

impl<'conn> DerefMut for CachedStatement<'conn> {
    fn deref_mut(&mut self) -> &mut Statement<'conn> {
        &mut self.0
    }
}

impl CachedStatement<'_> {
    /// Drop the statement. The engine may still keep its compiled form, which
    /// no later statement can tell from a new one.
    pub fn discard(self) {}
}

bitflags::bitflags! {
    /// Hints for [`Connection::prepare_with_flags`].
    #[derive(Clone, Copy, Debug, Default, Eq, Hash, PartialEq)]
    pub struct PrepFlags: u32 {
        /// The statement will be used for a long time.
        const SQLITE_PREPARE_PERSISTENT = 0x01;
        /// The statement must use no virtual table.
        const SQLITE_PREPARE_NO_VTAB = 0x04;
        /// Do not log an error.
        const SQLITE_PREPARE_DONT_LOG = 0x10;
        /// The statement comes from a schema.
        const SQLITE_PREPARE_FROM_DDL = 0x20;
    }
}

// Preserve the original connection lifetime behind this object. A mutable
// reference to Statement<'stmt> would incorrectly require that lifetime to
// equal the shorter borrow used by Rows. Return a shared view after stepping.
trait DeferredQuery<'stmt> {
    fn statement(&self) -> &Statement<'stmt>;
    fn run(&mut self) -> Result<Vec<crate::Row>>;
}

impl<'stmt, 'conn: 'stmt> DeferredQuery<'stmt> for Statement<'conn> {
    fn statement(&self) -> &Statement<'stmt> {
        self
    }

    fn run(&mut self) -> Result<Vec<crate::Row>> {
        self.run_query()
    }
}

/// The rows of a query, stepped with [`Rows::next`].
pub struct Rows<'stmt> {
    stmt: Option<&'stmt Statement<'stmt>>,
    deferred: Option<&'stmt mut dyn DeferredQuery<'stmt>>,
    pending: std::vec::IntoIter<crate::Row>,
    current: Option<Row<'stmt>>,
    unfinished: Option<Unfinished<'stmt>>,
}

/// A query that has been stepped. Until dropped, it counts among the unfinished
/// ones of its connection; then its run is over.
struct Unfinished<'stmt>(&'stmt Statement<'stmt>);

impl<'stmt> Unfinished<'stmt> {
    fn new(stmt: &'stmt Statement<'stmt>) -> Self {
        let count = &stmt.conn.unfinished_queries;
        count.set(count.get() + 1);
        Self(stmt)
    }
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        let count = &self.0.conn.unfinished_queries;
        count.set(count.get() - 1);
        self.0.report_end();
    }
}

impl<'stmt> Rows<'stmt> {
    /// The next row, or `None` after the last one.
    #[allow(clippy::should_implement_trait)] // rusqlite's lending `next`
    pub fn next(&mut self) -> Result<Option<&Row<'stmt>>> {
        self.current = None;
        if let Some(query) = self.deferred.take() {
            self.pending = query.run()?.into_iter();
            let stmt = query.statement();
            self.unfinished = Some(Unfinished::new(stmt));
            self.stmt = Some(stmt);
        }
        let Some(stmt) = self.stmt else {
            return Ok(None);
        };
        // The rows are materialized, but as in SQLite an interrupt between two
        // of them ends the query.
        if self.pending.len() > 0 && stmt.conn.is_interrupted() {
            self.pending = Vec::new().into_iter();
            self.stmt = None;
            self.unfinished = None;
            return Err(FrankenError::Interrupt.into());
        }
        self.current = self.pending.next().map(|values| Row { stmt, values });
        if self.current.is_some() {
            stmt.report_row();
        } else {
            self.stmt = None;
            self.unfinished = None;
        }
        Ok(self.current.as_ref())
    }

    /// The statement these rows come from (rusqlite's `Rows::as_ref`).
    #[allow(clippy::should_implement_trait)] // rusqlite's inherent `as_ref`
    #[must_use]
    pub fn as_ref(&self) -> Option<&Statement<'stmt>> {
        match &self.deferred {
            Some(query) => Some(query.statement()),
            None => self.stmt,
        }
    }

    /// Map each remaining row with `f`, as a
    /// [`fallible_iterator::FallibleIterator`].
    pub fn map<F, B>(self, f: F) -> Map<'stmt, F>
    where
        F: FnMut(&Row<'_>) -> Result<B>,
    {
        Map { rows: self, f }
    }

    /// Map each remaining row with `f`.
    pub fn mapped<F, T>(self, f: F) -> MappedRows<'stmt, F>
    where
        F: FnMut(&Row<'_>) -> Result<T>,
    {
        MappedRows { rows: self, map: f }
    }

    /// Map each remaining row with `f`, which returns its own error.
    pub fn and_then<F, T, E>(self, f: F) -> AndThenRows<'stmt, F>
    where
        F: FnMut(&Row<'_>) -> Result<T, E>,
    {
        AndThenRows { rows: self, map: f }
    }
}

/// [`Rows::next`] under the name that generic code knows, with what the trait
/// makes of it (`count`, `any`, `nth`, …).
impl<'stmt> fallible_streaming_iterator::FallibleStreamingIterator for Rows<'stmt> {
    type Item = Row<'stmt>;
    type Error = Error;

    fn advance(&mut self) -> Result<()> {
        Rows::next(self)?;
        Ok(())
    }

    fn get(&self) -> Option<&Row<'stmt>> {
        self.current.as_ref()
    }
}

/// The rows of a query mapped through a closure; a fallible iterator, see
/// [`Rows::map`].
#[must_use = "iterators are lazy and do nothing unless consumed"]
pub struct Map<'stmt, F> {
    rows: Rows<'stmt>,
    f: F,
}

impl<F, B> fallible_iterator::FallibleIterator for Map<'_, F>
where
    F: FnMut(&Row<'_>) -> Result<B>,
{
    type Item = B;
    type Error = Error;

    fn next(&mut self) -> Result<Option<B>> {
        self.rows.next()?.map(&mut self.f).transpose()
    }
}

/// The rows of a query mapped through a closure; an iterator of results.
pub struct MappedRows<'stmt, F> {
    rows: Rows<'stmt>,
    map: F,
}

impl<T, F> Iterator for MappedRows<'_, F>
where
    F: FnMut(&Row<'_>) -> Result<T>,
{
    type Item = Result<T>;

    fn next(&mut self) -> Option<Result<T>> {
        let map = &mut self.map;
        self.rows.next().transpose().map(|row| row.and_then(map))
    }
}

/// The rows of a query mapped through a closure with its own error type.
pub struct AndThenRows<'stmt, F> {
    rows: Rows<'stmt>,
    map: F,
}

impl<T, E, F> Iterator for AndThenRows<'_, F>
where
    E: From<Error>,
    F: FnMut(&Row<'_>) -> Result<T, E>,
{
    type Item = Result<T, E>;

    fn next(&mut self) -> Option<Result<T, E>> {
        let map = &mut self.map;
        self.rows
            .next()
            .transpose()
            .map(|row| row.map_err(E::from).and_then(map))
    }
}

/// A column index or name, for [`Row::get`].
pub trait RowIndex: Copy {
    /// The position of the column that this names among those of `stmt`.
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize>;
}

impl RowIndex for usize {
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize> {
        if *self < stmt.names.len() {
            Ok(*self)
        } else {
            Err(Error::InvalidColumnIndex(*self))
        }
    }
}

impl RowIndex for &str {
    fn idx(&self, stmt: &Statement<'_>) -> Result<usize> {
        stmt.column_index(self)
    }
}

/// One row of a query.
pub struct Row<'stmt> {
    stmt: &'stmt Statement<'stmt>,
    values: crate::Row,
}

/// The type and the value of each column by its name. Of a BLOB it shows the
/// length.
impl fmt::Debug for Row<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut map = f.debug_map();
        for (index, name) in self.stmt.names.iter().enumerate() {
            let value = self.value_at(index);
            let data_type = value.data_type();
            map.key(name);
            match value {
                ValueRef::Null => map.value(&(data_type, ())),
                ValueRef::Integer(integer) => map.value(&(data_type, integer)),
                ValueRef::Real(real) => map.value(&(data_type, real)),
                ValueRef::Text(text) => map.value(&(data_type, String::from_utf8_lossy(text))),
                ValueRef::Blob(bytes) => map.value(&(data_type, bytes.len())),
            };
        }
        map.finish()
    }
}

/// The statement a row comes from, for its column metadata
/// (`row.as_ref().column_index(name)`), as in rusqlite.
impl<'stmt> AsRef<Statement<'stmt>> for Row<'stmt> {
    fn as_ref(&self) -> &Statement<'stmt> {
        self.stmt
    }
}

impl Row<'_> {
    /// Column `index` (a position or a column name) as `T`.
    pub fn get<I: RowIndex, T: FromSql>(&self, index: I) -> Result<T> {
        let index = index.idx(self.stmt)?;
        let value = self.value_at(index);
        T::column_result(value).map_err(|error| match error {
            types::FromSqlError::InvalidType => {
                let name = self.stmt.names[index].clone();
                Error::InvalidColumnType(index, name, value.data_type())
            }
            types::FromSqlError::OutOfRange(wide) => Error::IntegralValueOutOfRange(index, wide),
            types::FromSqlError::Utf8Error(error) => Error::Utf8Error(index, error),
            types::FromSqlError::Other(source) => {
                Error::FromSqlConversionFailure(index, value.data_type(), source)
            }
            other @ types::FromSqlError::InvalidBlobSize { .. } => {
                Error::FromSqlConversionFailure(index, value.data_type(), Box::new(other))
            }
        })
    }

    /// [`Row::get`], panicking on error.
    pub fn get_unwrap<I: RowIndex, T: FromSql>(&self, index: I) -> T {
        self.get(index).expect("Row::get_unwrap failed")
    }

    /// Column `index` as a borrowed value.
    pub fn get_ref<I: RowIndex>(&self, index: I) -> Result<ValueRef<'_>> {
        Ok(self.value_at(index.idx(self.stmt)?))
    }

    /// [`Row::get_ref`], panicking on error.
    pub fn get_ref_unwrap<I: RowIndex>(&self, index: I) -> ValueRef<'_> {
        self.get_ref(index).expect("Row::get_ref_unwrap failed")
    }

    fn value_at(&self, index: usize) -> ValueRef<'_> {
        self.values.get(index).map_or(ValueRef::Null, value_ref)
    }
}

/// How [`Connection::transaction_with_behavior`] begins.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransactionBehavior {
    Deferred,
    Immediate,
    Exclusive,
}

/// What an unfinished [`Transaction`] or [`Savepoint`] does when dropped.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropBehavior {
    Rollback,
    Commit,
    Ignore,
    Panic,
}

/// An open transaction; dereferences to its [`Connection`]. Dropping it
/// without [`commit`](Transaction::commit) rolls back.
pub struct Transaction<'conn> {
    conn: &'conn Connection,
    drop_behavior: DropBehavior,
    finished: bool,
}

impl fmt::Debug for Transaction<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Transaction")
            .field("drop_behavior", &self.drop_behavior)
            .finish_non_exhaustive()
    }
}

impl<'conn> Transaction<'conn> {
    /// Begin a transaction on `conn`.
    pub fn new(conn: &'conn mut Connection, behavior: TransactionBehavior) -> Result<Self> {
        Self::new_unchecked(conn, behavior)
    }

    /// Begin a transaction through a shared reference.
    pub fn new_unchecked(conn: &'conn Connection, behavior: TransactionBehavior) -> Result<Self> {
        conn.execute_batch(match behavior {
            TransactionBehavior::Deferred => "BEGIN",
            TransactionBehavior::Immediate => "BEGIN IMMEDIATE",
            TransactionBehavior::Exclusive => "BEGIN EXCLUSIVE",
        })?;
        Ok(Self {
            conn,
            drop_behavior: DropBehavior::Rollback,
            finished: false,
        })
    }

    /// Begin a nested scope that rolls back independently of this transaction.
    pub fn savepoint(&mut self) -> Result<Savepoint<'_>> {
        Savepoint::begin(self.conn, "_fsqlite_sp".to_owned())
    }

    /// Begin a nested scope with a caller-provided savepoint name.
    pub fn savepoint_with_name<T: Into<String>>(&mut self, name: T) -> Result<Savepoint<'_>> {
        Savepoint::begin(self.conn, name.into())
    }

    #[must_use]
    pub const fn drop_behavior(&self) -> DropBehavior {
        self.drop_behavior
    }

    pub const fn set_drop_behavior(&mut self, drop_behavior: DropBehavior) {
        self.drop_behavior = drop_behavior;
    }

    pub fn commit(mut self) -> Result<()> {
        // A COMMIT that fails with a plain BUSY or a deferred foreign-key
        // violation leaves the SQL transaction open. Keep its drop policy
        // armed until the engine accepts the commit, as rusqlite does. Any
        // other COMMIT error rolls the transaction back, as stock's does; the
        // drop then sees autocommit and does nothing.
        self.conn.execute_batch("COMMIT")?;
        self.finished = true;
        Ok(())
    }

    pub fn rollback(mut self) -> Result<()> {
        self.conn.execute_batch("ROLLBACK")?;
        self.finished = true;
        Ok(())
    }

    /// End the transaction the way dropping it would, reporting a failure.
    pub fn finish(mut self) -> Result<()> {
        self.finish_by_drop_behavior()
    }

    fn finish_by_drop_behavior(&mut self) -> Result<()> {
        if std::mem::replace(&mut self.finished, true) || self.conn.is_autocommit() {
            return Ok(());
        }
        match self.drop_behavior {
            DropBehavior::Commit => self
                .conn
                .execute_batch("COMMIT")
                .or_else(|_| self.conn.execute_batch("ROLLBACK")),
            DropBehavior::Rollback => self.conn.execute_batch("ROLLBACK"),
            DropBehavior::Ignore => Ok(()),
            // The caller opted into this with set_drop_behavior, as in
            // rusqlite: an unfinished transaction is a bug they want loud.
            DropBehavior::Panic => panic!("Transaction dropped unexpectedly."),
        }
    }
}

impl Deref for Transaction<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl Drop for Transaction<'_> {
    fn drop(&mut self) {
        let _ = self.finish_by_drop_behavior();
    }
}

/// A nested transaction scope that dereferences to its [`Connection`].
///
/// Dropping a savepoint rolls back its work and releases the savepoint, leaving
/// an enclosing transaction intact. [`commit`](Self::commit) releases the
/// scope without undoing its changes. Only releasing the outermost savepoint
/// that opened a transaction commits that transaction to the database.
///
/// Unlike [`Transaction::rollback`], [`rollback`](Self::rollback) borrows the
/// savepoint and leaves it active, so callers can retry work within the scope.
pub struct Savepoint<'conn> {
    conn: &'conn Connection,
    name: String,
    drop_behavior: DropBehavior,
    finished: bool,
}

impl fmt::Debug for Savepoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Savepoint")
            .field("name", &self.name)
            .field("drop_behavior", &self.drop_behavior)
            .finish_non_exhaustive()
    }
}

impl<'conn> Savepoint<'conn> {
    fn begin(conn: &'conn Connection, name: String) -> Result<Self> {
        conn.execute_batch(&format!("SAVEPOINT {}", quote_identifier(&name)))?;
        Ok(Self {
            conn,
            name,
            drop_behavior: DropBehavior::Rollback,
            finished: false,
        })
    }

    /// Begin a savepoint on `conn`. The mutable borrow prevents its parent
    /// from being ended while this scope is still in use.
    pub fn new(conn: &'conn mut Connection) -> Result<Self> {
        Self::begin(conn, "_fsqlite_sp".to_owned())
    }

    /// Begin a savepoint with a safely quoted, caller-provided name.
    pub fn with_name<T: Into<String>>(conn: &'conn mut Connection, name: T) -> Result<Self> {
        Self::begin(conn, name.into())
    }

    /// Begin another savepoint inside this one.
    pub fn savepoint(&mut self) -> Result<Savepoint<'_>> {
        Self::begin(self.conn, "_fsqlite_sp".to_owned())
    }

    /// Begin a named savepoint inside this one.
    pub fn savepoint_with_name<T: Into<String>>(&mut self, name: T) -> Result<Savepoint<'_>> {
        Self::begin(self.conn, name.into())
    }

    #[must_use]
    pub const fn drop_behavior(&self) -> DropBehavior {
        self.drop_behavior
    }

    pub const fn set_drop_behavior(&mut self, drop_behavior: DropBehavior) {
        self.drop_behavior = drop_behavior;
    }

    /// Release this savepoint, preserving its changes in the parent scope.
    /// On failure its configured drop policy still applies.
    pub fn commit(mut self) -> Result<()> {
        self.release()
    }

    fn release(&mut self) -> Result<()> {
        self.conn
            .execute_batch(&format!("RELEASE {}", quote_identifier(&self.name)))?;
        self.finished = true;
        Ok(())
    }

    /// Undo work since this savepoint began without releasing it. Further
    /// statements, repeated rollbacks, and a later commit remain valid.
    pub fn rollback(&mut self) -> Result<()> {
        self.conn
            .execute_batch(&format!("ROLLBACK TO {}", quote_identifier(&self.name)))
    }

    /// Apply the drop policy now, reporting any cleanup failure.
    pub fn finish(mut self) -> Result<()> {
        self.finish_by_drop_behavior()
    }

    fn finish_by_drop_behavior(&mut self) -> Result<()> {
        if self.finished {
            return Ok(());
        }
        match self.drop_behavior {
            DropBehavior::Commit => self.release().or_else(|_| {
                self.rollback()?;
                self.release()
            }),
            DropBehavior::Rollback => {
                self.rollback()?;
                self.release()
            }
            DropBehavior::Ignore => {
                self.finished = true;
                Ok(())
            }
            DropBehavior::Panic => {
                // finish() also runs Drop during unwinding; do not panic twice.
                self.finished = true;
                panic!("Savepoint dropped unexpectedly.")
            }
        }
    }
}

impl Deref for Savepoint<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn
    }
}

impl Drop for Savepoint<'_> {
    fn drop(&mut self) {
        let _ = self.finish_by_drop_behavior();
    }
}

/// `.optional()` on a query result: [`Error::QueryReturnedNoRows`] becomes
/// `Ok(None)`.
pub trait OptionalExtension<T> {
    fn optional(self) -> Result<Option<T>>;
}

impl<T> OptionalExtension<T> for Result<T> {
    fn optional(self) -> Result<Option<T>> {
        match self {
            Ok(value) => Ok(Some(value)),
            Err(Error::QueryReturnedNoRows) => Ok(None),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;

    mod stock {
        pub use rusqlite::*;
    }

    mod ours {
        pub use crate::blocking::*;
    }

    /// Pragma helpers must treat names as identifiers and values as data,
    /// including before preparation can apply a pragma's side effects.
    macro_rules! pragma_helper_scenario {
        ($m:ident, $schema:expr, $nul_schema:expr) => {{
            fn outcome<T>(result: $m::Result<T>) -> String {
                match result {
                    Ok(_) => "ok".to_owned(),
                    Err($m::Error::NulError(_)) => "nul".to_owned(),
                    // rusqlite's variant also carries the column index.
                    Err($m::Error::Utf8Error(..)) => "utf8".to_owned(),
                    Err($m::Error::QueryReturnedNoRows) => "no-rows".to_owned(),
                    Err(error) => format!("sql {:?}", error.sqlite_error_code()),
                }
            }

            struct ObservedValue<'a>(&'a std::cell::Cell<usize>);
            impl $m::ToSql for ObservedValue<'_> {
                fn to_sql(&self) -> $m::Result<$m::types::ToSqlOutput<'_>> {
                    self.0.set(self.0.get() + 1);
                    Ok($m::types::ToSqlOutput::Owned($m::types::Value::Integer(9)))
                }
            }

            let conn = $m::Connection::open_in_memory().unwrap();
            conn.execute_batch(
                "CREATE TABLE parent(id INTEGER PRIMARY KEY);
                 CREATE TABLE accounts(
                     id INTEGER PRIMARY KEY,
                     parent_id INTEGER REFERENCES parent(id),
                     balance INTEGER
                 );
                 CREATE INDEX accounts_balance ON accounts(balance);
                 CREATE TABLE \"odd'table\"(id INTEGER, \"odd\"\"column\" TEXT);
                 INSERT INTO parent VALUES (1);
                 INSERT INTO accounts VALUES (1, 1, 100), (2, 1, 200);
                 PRAGMA user_version=5;
                 BEGIN;
                 INSERT INTO accounts VALUES (3, 1, 50);",
            )
            .unwrap();
            let conversions = std::cell::Cell::new(0);
            let callbacks = std::cell::Cell::new(0);
            let mut trace = Vec::new();
            for name in [
                "user_version=77; DELETE FROM accounts; --",
                "user_version; DELETE FROM accounts; --",
                "",
                "user version",
                "user_version()",
                "1user_version",
                "user_version\0",
                "\"user_version\"",
            ] {
                trace.push(outcome(conn.pragma_update(
                    None,
                    name,
                    ObservedValue(&conversions),
                )));
                trace.push(outcome(conn.pragma_update_and_check(
                    None,
                    name,
                    ObservedValue(&conversions),
                    |_| {
                        callbacks.set(callbacks.get() + 1);
                        Ok(())
                    },
                )));
                trace.push(outcome(conn.pragma_query_value(None, name, |_| {
                    callbacks.set(callbacks.get() + 1);
                    Ok(())
                })));
                trace.push(outcome(conn.pragma_query(None, name, |_| {
                    callbacks.set(callbacks.get() + 1);
                    Ok(())
                })));
                trace.push(outcome(conn.pragma(
                    None,
                    name,
                    ObservedValue(&conversions),
                    |_| {
                        callbacks.set(callbacks.get() + 1);
                        Ok(())
                    },
                )));
            }
            assert_eq!(
                conversions.get(),
                0,
                "invalid names must not convert values"
            );
            assert_eq!(
                callbacks.get(),
                0,
                "invalid names must not invoke callbacks"
            );
            assert!(trace.iter().all(|entry| entry == "sql Some(ApiMisuse)"));

            trace.push(outcome(conn.pragma_update(
                Some($nul_schema),
                "user_version",
                ObservedValue(&conversions),
            )));
            assert_eq!(
                conversions.get(),
                1,
                "schema NUL is checked after conversion"
            );
            trace.push(outcome(conn.pragma_update(None, "user_version", "7\0")));
            trace.push(outcome(conn.pragma(
                None,
                "table_info",
                "accounts\0",
                |_| Ok(()),
            )));
            trace.push(outcome(conn.pragma_update(
                None,
                "user_version",
                $m::types::Null,
            )));
            trace.push(outcome(conn.pragma_update(
                None,
                "user_version",
                vec![1_u8, 2],
            )));
            trace.push(outcome(conn.pragma_update(
                None,
                "user_version",
                $m::types::ToSqlOutput::Borrowed($m::types::ValueRef::Text(&[0xff])),
            )));
            trace.push(format!(
                "active {} rows {:?} version {}",
                !conn.is_autocommit(),
                conn.query_row("SELECT count(*), sum(balance) FROM accounts", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .unwrap(),
                conn.pragma_query_value(None, "user_version", |row| row.get::<_, i64>(0))
                    .unwrap(),
            ));
            conn.execute_batch("COMMIT").unwrap();
            assert!(conn.is_autocommit());
            assert_eq!(
                conn.query_row("SELECT sum(balance) FROM accounts", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
                350,
                "rejected helpers must preserve earlier writes",
            );

            // An attached schema name is also data, even when it contains SQL.
            assert!(
                conn.pragma_update(Some($schema), "user_version", 9)
                    .is_err()
            );
            let mut columns = Vec::new();
            conn.pragma(None, "table_info", "accounts", |row| {
                columns.push(row.get::<_, String>(1)?);
                Ok(())
            })
            .unwrap();
            trace.push(format!("columns {columns:?}"));
            let mut index = Vec::new();
            conn.pragma(None, "index_info", "accounts_balance", |row| {
                index.push((row.get::<_, i64>(1)?, row.get::<_, String>(2)?));
                Ok(())
            })
            .unwrap();
            trace.push(format!("index {index:?}"));
            let mut foreign_keys = Vec::new();
            conn.pragma(None, "foreign_key_list", "accounts", |row| {
                foreign_keys.push((
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ));
                Ok(())
            })
            .unwrap();
            trace.push(format!("foreign keys {foreign_keys:?}"));
            let mut quoted_columns = Vec::new();
            conn.pragma(None, "table_info", "odd'table", |row| {
                quoted_columns.push(row.get::<_, String>(1)?);
                Ok(())
            })
            .unwrap();
            trace.push(format!("quoted columns {quoted_columns:?}"));

            let mut unexpected_rows = 0;
            conn.pragma(
                None,
                "table_info",
                "accounts'); DELETE FROM accounts; --",
                |_| {
                    unexpected_rows += 1;
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(unexpected_rows, 0, "quoted text must stay one pragma value");
            let mut visited = 0;
            trace.push(outcome(conn.pragma(None, "table_info", "accounts", |_| {
                visited += 1;
                Err($m::Error::QueryReturnedNoRows)
            })));
            assert_eq!(visited, 1, "callback errors must stop iteration");
            assert_eq!(
                conn.query_row("SELECT count(*) FROM accounts", [], |row| {
                    row.get::<_, i64>(0)
                })
                .unwrap(),
                3,
            );
            trace
        }};
    }

    #[test]
    fn pragma_helpers_validate_inputs_and_support_arguments_like_rusqlite() {
        let theirs = pragma_helper_scenario!(stock, "main\"; DELETE FROM accounts; --", "main\0");
        let mine = pragma_helper_scenario!(ours, "main\"; DELETE FROM accounts; --", "main\0");
        assert_eq!(mine, theirs);
        assert!(
            mine.iter()
                .any(|entry| entry == "active true rows (3, 350) version 5")
        );
        assert!(
            mine.iter()
                .any(|entry| entry == "columns [\"id\", \"parent_id\", \"balance\"]")
        );
        assert!(mine.iter().any(|entry| entry == "index [(2, \"balance\")]"));
        assert!(
            mine.iter()
                .any(|entry| entry == "foreign keys [(\"parent\", \"parent_id\", \"id\")]")
        );
        assert!(
            mine.iter()
                .any(|entry| entry == "quoted columns [\"id\", \"odd\\\"column\"]")
        );
    }

    /// Single-statement APIs must finish preparation before binding or stepping
    /// any statement, including when the tail itself is invalid.
    macro_rules! statement_boundary_scenario {
        ($m:ident) => {{
            fn outcome<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err($m::Error::MultipleStatement) => "multiple-statements".to_owned(),
                    Err($m::Error::NulError(_)) => "nul".to_owned(),
                    Err($m::Error::InvalidParameterCount(given, needed)) => {
                        format!("parameters {given}/{needed}")
                    }
                    Err(error) => format!("sql-error {:?}", error.sqlite_error_code()),
                }
            }
            let conn = $m::Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE events(id INTEGER PRIMARY KEY, value TEXT)")
                .unwrap();
            conn.execute("INSERT INTO events VALUES (1, 'initial'), (2, 'second')", [])
                .unwrap();
            let mut trace = Vec::new();
            for sql in [
                "INSERT INTO events VALUES (3, 'first'); DELETE FROM events",
                "INSERT INTO events VALUES (3, 'first'); SELECT ?2",
                "INSERT INTO events VALUES (3, 'first'); INSERT INTO missing VALUES(1)",
                "INSERT INTO events VALUES (3, 'first'); SELEC 1",
                "INSERT INTO events VALUES (3, 'first')\0; DELETE FROM events",
                "SELECT 1; SELECT 2; SELECT 3",
            ] {
                trace.push(format!("prepare {}", outcome(conn.prepare(sql).map(|_| ()))));
                trace.push(format!("execute {}", outcome(conn.execute(sql, []))));
                trace.push(format!(
                    "state {:?}",
                    conn.query_row("SELECT count(*), sum(id) FROM events", [], |row| {
                        Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                    })
                    .unwrap()
                ));
            }
            conn.execute_batch("BEGIN").unwrap();
            conn.execute("INSERT INTO events VALUES (6, 'earlier write')", [])
                .unwrap();
            trace.push(format!(
                "transaction {}",
                outcome(conn.execute("INSERT INTO events VALUES (7, 'rejected'); DELETE FROM events", []))
            ));
            trace.push(format!(
                "transaction active {} state {:?}",
                !conn.is_autocommit(),
                conn.query_row("SELECT count(*), sum(id) FROM events", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .unwrap()
            ));
            conn.execute_batch("COMMIT").unwrap();
            trace.push(format!(
                "committed {} state {:?}",
                conn.is_autocommit(),
                conn.query_row("SELECT count(*), sum(id) FROM events", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .unwrap()
            ));
            for sql in ["", " \n\t", "; ;", "-- ?1\n/* :not_a_parameter; */;", "; /* tail */"] {
                let mut stmt = conn.prepare(sql).unwrap();
                trace.push(format!(
                    "empty {} {} {}",
                    stmt.column_count(),
                    stmt.parameter_count(),
                    outcome(stmt.execute([]))
                ));
                trace.push(format!(
                    "empty-row {}",
                    outcome(stmt.query([]).unwrap().next().map(|row| row.is_some()))
                ));
                trace.push(format!("empty-bind {}", outcome(stmt.execute([1]))));
            }
            for sql in [
                "INSERT INTO events VALUES (3, 'semi;colon'); -- tail",
                "INSERT INTO events VALUES (4, 'quote'';colon'); /* ; SELECT ?1 */ ; ;",
                "CREATE TRIGGER audit AFTER INSERT ON events WHEN new.id = 5 BEGIN UPDATE events SET value='trigger;body' WHERE id=1; UPDATE events SET value='twice' WHERE id=2; END; -- tail",
                "INSERT INTO events VALUES (5, 'fifth')",
            ] {
                trace.push(outcome(conn.execute(sql, [])));
            }
            trace.push(format!(
                "final {:?}",
                conn.prepare("SELECT id, value FROM events ORDER BY id")
                    .unwrap()
                    .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)))
                    .unwrap()
                    .collect::<$m::Result<Vec<_>>>()
                    .unwrap()
            ));
            trace
        }};
    }

    #[test]
    fn single_statement_boundaries_and_empty_sql_match_rusqlite() {
        let expected = statement_boundary_scenario!(stock);
        assert_eq!(expected[0], "prepare multiple-statements");
        assert_eq!(expected[1], "execute multiple-statements");
        assert_eq!(expected[2], "state (2, 3)");
        // SQLite parses only up to a NUL, so the NUL statement is the single
        // INSERT of row 3, and it runs (bd-fs895: these were pinned as a
        // refusal, which live rusqlite 0.41.1 does not give).
        assert_eq!(expected[12], "prepare ok ()");
        assert_eq!(expected[13], "execute ok 1");
        assert_eq!(expected[14], "state (3, 6)");
        assert_eq!(expected[18], "transaction multiple-statements");
        assert_eq!(expected[19], "transaction active true state (4, 12)");
        assert_eq!(expected[20], "committed true state (4, 12)");
        assert_eq!(statement_boundary_scenario!(ours), expected);
    }

    #[test]
    fn batch_failure_preserves_the_executed_prefix_like_rusqlite() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                    .unwrap();
                let mut trace = Vec::new();
                for sql in [
                    "INSERT INTO t VALUES(1); /* 雪; */ SELEC 2; DELETE FROM t",
                    "BEGIN; INSERT INTO t VALUES(2); SELEC 3; COMMIT",
                    "ROLLBACK; INSERT INTO t VALUES(3); INSERT INTO t VALUES(1); SELEC 4",
                    "INSERT INTO t VALUES(4); -- comment ;\n SELEC 5\0; DELETE FROM t",
                ] {
                    let error = conn.execute_batch(sql).unwrap_err();
                    let class = match error {
                        $m::Error::SqlInputError { sql, offset, .. } => {
                            format!("syntax {offset} {sql}")
                        }
                        $m::Error::SqliteFailure(err, _) => format!("code {}", err.extended_code),
                        other => panic!("unexpected batch error {other:?}"),
                    };
                    let ids: Vec<i64> = conn
                        .prepare("SELECT id FROM t ORDER BY id")
                        .unwrap()
                        .query_map([], |row| row.get(0))
                        .unwrap()
                        .collect::<$m::Result<_>>()
                        .unwrap();
                    trace.push((conn.is_autocommit(), ids, class));
                }
                trace
            }};
        }
        let expected = scenario!(stock);
        assert_eq!(expected[0].1, [1]);
        assert!(!expected[1].0);
        assert_eq!(expected[1].1, [1, 2]);
        assert!(expected[2].0);
        assert_eq!(expected[2].1, [1, 3]);
        assert_eq!(expected[2].2, "code 1555");
        assert_eq!(expected[3].1, [1, 3, 4]);
        assert_eq!(scenario!(ours), expected);
    }

    #[test]
    fn batch_prepares_each_statement_against_the_current_schema() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::fallible_iterator::FallibleIterator as _;
                let conn = $m::Connection::open_in_memory().unwrap();
                let mut batch = $m::Batch::new(
                    &conn,
                    "; /* ; */ CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
                     CREATE TRIGGER tr AFTER INSERT ON t BEGIN
                        UPDATE t SET v = 'semi;colon' WHERE id = NEW.id;
                     END;
                     INSERT INTO t VALUES(?1, 'ignored');
                     SELECT v FROM audit; -- trailing ; \n ;",
                );
                batch.next().unwrap().unwrap().execute([]).unwrap();
                batch.next().unwrap().unwrap().execute([]).unwrap();
                batch.next().unwrap().unwrap().execute([7]).unwrap();
                assert!(batch.next().is_err());
                conn.execute_batch("CREATE TABLE audit(v TEXT); INSERT INTO audit SELECT v FROM t")
                    .unwrap();
                let value = batch
                    .next()
                    .unwrap()
                    .unwrap()
                    .query_row([], |row| row.get::<_, String>(0))
                    .unwrap();
                assert!(batch.next().unwrap().is_none());
                assert!(batch.next().unwrap().is_none());
                value
            }};
        }
        let expected = scenario!(stock);
        assert_eq!(expected, "semi;colon");
        assert_eq!(scenario!(ours), expected);
    }

    /// SQLite reads SQL only up to its first NUL, and records the byte offset
    /// of an unrecognized token, of `near "X": syntax error` and of a column
    /// or a function that does not exist. rusqlite reports exactly those
    /// prepare failures as `SqlInputError`, with the text of the failing
    /// statement's preparation and that offset; every other failure, such as
    /// `incomplete input`, a missing table or an error while running, stays
    /// `SqliteFailure`.
    macro_rules! sql_input_scenario {
        ($m:ident) => {{
            fn outcome<T>(result: $m::Result<T>) -> String {
                match result {
                    Ok(_) => "ok".to_owned(),
                    Err($m::Error::SqlInputError {
                        error,
                        msg,
                        sql,
                        offset,
                    }) => format!("input {:?} {msg:?} at {offset} of {sql:?}", error.code),
                    Err($m::Error::SqliteFailure(error, msg)) => {
                        format!("failure {:?} {msg:?}", error.code)
                    }
                    Err(other) => format!("other {other}"),
                }
            }
            let conn = $m::Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            let mut trace = Vec::new();
            for sql in [
                "SELEC 1",
                "SELECT 'open",
                "SELECT 1; SELEC 2",
                "SELECT 1 FROM t WHERE",
                "SELECT * FROM missing",
                "INSERT INTO t VALUES (1, 'a')\0; DELETE FROM t",
                "PRAGMA user_version = '7\0'",
                "SELECT 1; SELEC 2\0 tail",
                "\0DELETE FROM t",
                "SELECT INVALID_FUNCTION;",
                "SELECT 'é', nosuch FROM t",
                "SELECT nosuch(1)",
                "SELECT v FROM t WHERE t.nosuch = 1",
                "SELECT 1; SELECT 22; SELECT v, nosuch FROM t; SELECT 3\0 tail",
                "SELECT 1; SELECT v, nosuch(v) FROM t",
                "SELECT abs(-9223372036854775808); SELECT nosuch",
                "INSERT INTO t VALUES (1, 'again'); SELECT nosuch",
            ] {
                trace.push(format!(
                    "prepare {sql:?}: {}",
                    outcome(conn.prepare(sql).map(|_| ()))
                ));
                trace.push(format!(
                    "batch {sql:?}: {}",
                    outcome(conn.execute_batch(sql))
                ));
            }
            use $m::fallible_iterator::FallibleIterator as _;
            let text = "SELECT 1; SELECT v, nosuch FROM t; SELECT 3";
            let mut batch = $m::Batch::new(&conn, text);
            for _ in 0..2 {
                let next = batch.next().map(|_| ());
                trace.push(format!("step of a batch: {}", outcome(next)));
            }
            trace.push(format!(
                "rows {:?}",
                conn.query_row("SELECT count(*), group_concat(id) FROM t", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?))
                })
                .unwrap()
            ));
            trace
        }};
    }

    #[test]
    fn sql_input_errors_and_nul_ended_sql_match_rusqlite() {
        let expected = sql_input_scenario!(stock);
        // The stock classes this test exists for, so a scenario edit cannot
        // make it vacuous: a token error, a non-token parse error, and a NUL
        // that ends a batch after its first statement.
        assert!(expected[0].starts_with("prepare \"SELEC 1\": input Unknown"));
        assert!(expected[6].starts_with("prepare \"SELECT 1 FROM t WHERE\": failure Unknown"));
        assert_eq!(expected.last().unwrap(), "rows (1, Some(\"1\"))");
        // And a name in a later statement of a batch, whose place counts from
        // that statement on, beside an error while running, which has none.
        assert!(expected[26].contains("at 11 of \" SELECT v, nosuch FROM t; SELECT 3"));
        assert!(expected[31].contains("failure Unknown Some(\"integer overflow\")"));
        assert!(expected[33].contains("failure ConstraintViolation"));
        for (mine, theirs) in sql_input_scenario!(ours).iter().zip(&expected) {
            assert_eq!(mine, theirs);
        }
    }

    /// Reuse a single statement, including after failed binding attempts. The
    /// successful prefix of a bind survives an error, just as in rusqlite.
    macro_rules! retained_binding_scenario {
        ($m:ident) => {{
            use $m::{Connection, named_params, params, params_from_iter};

            struct Refused;

            impl $m::types::ToSql for Refused {
                fn to_sql(&self) -> $m::Result<$m::types::ToSqlOutput<'_>> {
                    Err($m::Error::ToSqlConversionFailure(Box::new(
                        std::io::Error::other("refused binding"),
                    )))
                }
            }

            fn snapshot(stmt: &mut $m::Statement<'_>) -> String {
                let values: Vec<$m::types::Value> = stmt
                    .query_row(named_params! {}, |row| {
                        Ok(vec![row.get(0)?, row.get(1)?, row.get(2)?])
                    })
                    .unwrap();
                format!("{values:?}")
            }

            fn failure<T>(result: $m::Result<T>) -> String {
                match result {
                    Err($m::Error::InvalidParameterCount(given, needed)) => {
                        format!("count {given}/{needed}")
                    }
                    Err($m::Error::InvalidParameterName(name)) => format!("name {name}"),
                    Err($m::Error::ToSqlConversionFailure(_)) => "conversion".to_owned(),
                    Err(other) => panic!("unexpected binding error: {other}"),
                    Ok(_) => panic!("binding unexpectedly succeeded"),
                }
            }

            let conn = Connection::open_in_memory().unwrap();
            let mut stmt = conn.prepare("SELECT :a, :b, :c").unwrap();
            let mut trace = vec![format!("initial {}", snapshot(&mut stmt))];
            stmt.query_row((1, 2, 3), |_| Ok(())).unwrap();
            stmt.query_row(named_params! { ":a": 4 }, |_| Ok(()))
                .unwrap();
            trace.push(format!("partial {}", snapshot(&mut stmt)));
            stmt.query_row(named_params! { ":b": None::<i64> }, |_| Ok(()))
                .unwrap();
            trace.push(format!("null {}", snapshot(&mut stmt)));
            stmt.query_row(named_params! { ":c": 5, ":c": 6 }, |_| Ok(()))
                .unwrap();
            trace.push(format!("duplicate {}", snapshot(&mut stmt)));

            trace.push(failure(
                stmt.query_row(named_params! { ":a": 7, ":missing": 9 }, |_| Ok(())),
            ));
            trace.push(format!("unknown-name {}", snapshot(&mut stmt)));
            trace.push(failure(
                stmt.query_row(named_params! { ":a": 8, ":b": Refused }, |_| Ok(())),
            ));
            trace.push(format!("named-conversion {}", snapshot(&mut stmt)));
            trace.push(failure(stmt.query_row((9, Refused, 10), |_| Ok(()))));
            trace.push(format!("tuple-conversion {}", snapshot(&mut stmt)));

            // Tuples check their arity before binding. Slices and arrays bind
            // a successful prefix before discovering too few parameters.
            trace.push(failure(stmt.query_row((20, 21), |_| Ok(()))));
            trace.push(format!("short-tuple {}", snapshot(&mut stmt)));
            trace.push(failure(stmt.query_row([30, 31], |_| Ok(()))));
            trace.push(format!("short-array {}", snapshot(&mut stmt)));
            // The first excess item is counted but must not be converted.
            trace.push(failure(
                stmt.query_row(params![40, 41, 42, Refused, 44], |_| Ok(())),
            ));
            trace.push(format!("long-slice {}", snapshot(&mut stmt)));

            let consumed = std::cell::Cell::new(0);
            let items = [50, 51, 52, 53, 54]
                .into_iter()
                .inspect(|_| consumed.set(consumed.get() + 1));
            trace.push(failure(stmt.query_row(params_from_iter(items), |_| Ok(()))));
            trace.push(format!("iterator-consumed {}", consumed.get()));
            trace.push(format!("long-iterator {}", snapshot(&mut stmt)));
            trace.push(failure(stmt.query_row(params_from_iter([60]), |_| Ok(()))));
            trace.push(format!("short-iterator {}", snapshot(&mut stmt)));
            trace.push(failure(stmt.query_row([], |_| Ok(()))));
            trace.push(failure(stmt.query_row((), |_| Ok(()))));
            trace.push(format!("empty-positional {}", snapshot(&mut stmt)));

            stmt.clear_bindings();
            trace.push(format!("cleared {}", snapshot(&mut stmt)));
            stmt.query_row(named_params! { ":c": 70 }, |_| Ok(()))
                .unwrap();
            trace.push(format!("after-clear {}", snapshot(&mut stmt)));
            let mut other = conn.prepare("SELECT :a, :b, :c").unwrap();
            trace.push(format!("other-statement {}", snapshot(&mut other)));
            trace
        }};
    }

    #[test]
    fn retained_bindings_and_partial_binding_failures_match_rusqlite() {
        let expected = retained_binding_scenario!(stock);
        let actual = retained_binding_scenario!(ours);
        assert_eq!(actual, expected);
        assert_eq!(
            actual,
            [
                "initial [Null, Null, Null]",
                "partial [Integer(4), Integer(2), Integer(3)]",
                "null [Integer(4), Null, Integer(3)]",
                "duplicate [Integer(4), Null, Integer(6)]",
                "name :missing",
                "unknown-name [Integer(7), Null, Integer(6)]",
                "conversion",
                "named-conversion [Integer(8), Null, Integer(6)]",
                "conversion",
                "tuple-conversion [Integer(9), Null, Integer(6)]",
                "count 2/3",
                "short-tuple [Integer(9), Null, Integer(6)]",
                "count 2/3",
                "short-array [Integer(30), Integer(31), Integer(6)]",
                "count 4/3",
                "long-slice [Integer(40), Integer(41), Integer(42)]",
                "count 4/3",
                "iterator-consumed 4",
                "long-iterator [Integer(50), Integer(51), Integer(52)]",
                "count 1/3",
                "short-iterator [Integer(60), Integer(51), Integer(52)]",
                "count 0/3",
                "count 0/3",
                "empty-positional [Integer(60), Integer(51), Integer(52)]",
                "cleared [Null, Null, Null]",
                "after-clear [Null, Null, Integer(70)]",
                "other-statement [Null, Null, Null]",
            ]
        );
    }

    macro_rules! retained_write_scenario {
        ($m:ident) => {{
            use $m::types::{ToSqlOutput, Value, ValueRef};
            use $m::{Connection, named_params};

            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(
                "CREATE TABLE retained(id INTEGER PRIMARY KEY, label TEXT, data BLOB)",
            )
            .unwrap();
            let mut insert = conn
                .prepare("INSERT INTO retained VALUES (:id, :label, :data)")
                .unwrap();
            {
                let text = String::from("borrowed");
                let label = ToSqlOutput::Borrowed(ValueRef::Text(text.as_bytes()));
                let data = ToSqlOutput::Owned(Value::Blob(vec![0, 128, 255]));
                assert_eq!(
                    insert
                        .execute(named_params! { ":id": 1, ":label": label, ":data": data })
                        .unwrap(),
                    1
                );
            }
            assert_eq!(insert.execute(named_params! { ":id": 2 }).unwrap(), 1);
            // Execution errors do not clear the successfully bound values.
            assert!(
                insert
                    .execute(named_params! { ":label": "after-error" })
                    .is_err()
            );
            assert_eq!(insert.execute(named_params! { ":id": 3 }).unwrap(), 1);
            assert_eq!(
                insert
                    .execute(named_params! { ":id": 4, ":label": None::<String> })
                    .unwrap(),
                1
            );
            insert.clear_bindings();
            assert_eq!(insert.execute(named_params! { ":id": 5 }).unwrap(), 1);

            let rows: Vec<(i64, Option<String>, Option<Vec<u8>>)> = conn
                .prepare("SELECT id, label, data FROM retained ORDER BY id")
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap()
                .collect::<$m::Result<_>>()
                .unwrap();
            let mut select = conn
                .prepare("SELECT * FROM retained WHERE id = :id")
                .unwrap();
            assert_eq!(
                select
                    .query_row(named_params! { ":id": 3 }, |row| row.get::<_, i64>(0))
                    .unwrap(),
                3
            );
            conn.execute_batch("ALTER TABLE retained ADD COLUMN extra TEXT DEFAULT 'new'")
                .unwrap();
            let after_schema_change: (i64, String) = select
                .query_row(named_params! {}, |row| Ok((row.get(0)?, row.get("extra")?)))
                .unwrap();
            (rows, after_schema_change)
        }};
    }

    #[test]
    fn retained_owned_values_writes_and_reprepare_match_rusqlite() {
        let expected = retained_write_scenario!(stock);
        let actual = retained_write_scenario!(ours);
        assert_eq!(actual, expected);
        assert_eq!(
            actual.0,
            vec![
                (1, Some("borrowed".to_owned()), Some(vec![0, 128, 255])),
                (2, Some("borrowed".to_owned()), Some(vec![0, 128, 255])),
                (3, Some("after-error".to_owned()), Some(vec![0, 128, 255])),
                (4, None, Some(vec![0, 128, 255])),
                (5, None, None),
            ]
        );
        assert_eq!(actual.1, (3, "new".to_owned()));
    }

    macro_rules! raw_binding_scenario {
        ($m:ident) => {{
            use $m::{Connection, named_params};

            struct Refused;

            impl $m::types::ToSql for Refused {
                fn to_sql(&self) -> $m::Result<$m::types::ToSqlOutput<'_>> {
                    Err($m::Error::ToSqlConversionFailure(Box::new(
                        std::io::Error::other("refused raw binding"),
                    )))
                }
            }

            fn values(stmt: &mut $m::Statement<'_>) -> Vec<$m::types::Value> {
                let count = stmt.column_count();
                let mut rows = stmt.raw_query();
                assert!(rows.as_ref().is_some());
                let values = {
                    let row = rows.next().unwrap().unwrap();
                    (0..count)
                        .map(|index| row.get(index))
                        .collect::<$m::Result<Vec<_>>>()
                        .unwrap()
                };
                assert!(rows.as_ref().is_some());
                assert!(rows.next().unwrap().is_none());
                assert!(rows.as_ref().is_none());
                assert!(rows.next().unwrap().is_none());
                values
            }

            fn failure(result: $m::Result<()>) -> String {
                match result {
                    Err($m::Error::SqliteFailure(error, _)) => {
                        assert_eq!(error.extended_code, $m::ffi::SQLITE_RANGE);
                        "range".to_owned()
                    }
                    Err($m::Error::InvalidParameterName(name)) => format!("name {name}"),
                    Err($m::Error::ToSqlConversionFailure(_)) => "conversion".to_owned(),
                    Err(other) => panic!("unexpected raw binding error: {other}"),
                    Ok(()) => panic!("raw binding unexpectedly succeeded"),
                }
            }

            let conn = Connection::open_in_memory().unwrap();
            let mut stmt = conn
                .prepare("SELECT ?2 AS a, :b AS b, :b AS again, ?4 AS d")
                .unwrap();
            assert_eq!(stmt.parameter_count(), 4);
            let mut trace = vec![format!("initial {:?}", values(&mut stmt))];
            // An unused slot below the highest index still accepts a binding.
            stmt.raw_bind_parameter(1_usize, 999).unwrap();
            stmt.raw_bind_parameter(2_usize, 2).unwrap();
            stmt.raw_bind_parameter(":b", String::from("old")).unwrap();
            stmt.raw_bind_parameter(c":b", String::from("named"))
                .unwrap();
            stmt.raw_bind_parameter(4_usize, vec![0_u8, 255]).unwrap();
            trace.push(format!("bound {:?}", values(&mut stmt)));

            // Unknown names are resolved before ToSql; numeric range checks
            // happen after ToSql, matching sqlite3_bind_* error precedence.
            trace.push(failure(stmt.raw_bind_parameter(":missing", Refused)));
            trace.push(failure(stmt.raw_bind_parameter(c":missing", Refused)));
            trace.push(failure(stmt.raw_bind_parameter(0_usize, Refused)));
            trace.push(failure(stmt.raw_bind_parameter(5_usize, Refused)));
            trace.push(failure(stmt.raw_bind_parameter(0_usize, 10)));
            trace.push(failure(stmt.raw_bind_parameter(5_usize, 10)));
            trace.push(format!("after-errors {:?}", values(&mut stmt)));

            stmt.query_row((100, 200, 300, 400), |_| Ok(())).unwrap();
            trace.push(format!("positional {:?}", values(&mut stmt)));
            stmt.raw_bind_parameter(2_usize, 500).unwrap();
            assert_eq!(
                stmt.query_row(named_params! {}, |row| row.get::<_, i64>(0))
                    .unwrap(),
                500
            );
            stmt.raw_bind_parameter(c":b", None::<i64>).unwrap();
            trace.push(format!("null {:?}", values(&mut stmt)));
            stmt.clear_bindings();
            trace.push(format!("cleared {:?}", values(&mut stmt)));
            trace
        }};
    }

    #[test]
    fn raw_binding_indexes_values_and_errors_match_rusqlite() {
        let expected = raw_binding_scenario!(stock);
        let actual = raw_binding_scenario!(ours);
        assert_eq!(actual, expected);
        assert_eq!(
            actual,
            [
                "initial [Null, Null, Null, Null]",
                "bound [Integer(2), Text(\"named\"), Text(\"named\"), Blob([0, 255])]",
                "name :missing",
                "name :missing",
                "conversion",
                "conversion",
                "range",
                "range",
                "after-errors [Integer(2), Text(\"named\"), Text(\"named\"), Blob([0, 255])]",
                "positional [Integer(200), Integer(300), Integer(300), Integer(400)]",
                "null [Integer(500), Null, Null, Integer(400)]",
                "cleared [Null, Null, Null, Null]",
            ]
        );
    }

    macro_rules! hash_named_param_scenario {
        ($m:ident, $conn:expr) => {{
            use $m::{Connection, named_params};

            fn err_msg<T>(result: $m::Result<T>) -> String {
                match result {
                    Ok(_) => "unexpected ok".to_owned(),
                    Err($m::Error::SqlInputError { msg, .. }) => msg,
                    Err($m::Error::SqliteFailure(_, Some(msg))) => msg,
                    Err(other) => other.to_string(),
                }
            }

            let conn: Connection = $conn;
            let mut trace: Vec<String> = Vec::new();

            // Unbound `#a` evaluates to NULL (`named_params! {}` omits bindings
            // without tripping rusqlite's positional arity check on `[]`).
            let typeof_unbound: String = conn
                .query_row("SELECT typeof(#a)", named_params! {}, |row| row.get(0))
                .unwrap();
            trace.push(format!("unbound={typeof_unbound}"));

            // Binding `#a` by name and by index; duplicate `#a` shares slot 1.
            let mut stmt = conn.prepare("SELECT #a, #a + 1, #b").unwrap();
            trace.push(format!(
                "slots={} idx_a={:?} name1={:?} idx_b={:?} name2={:?} idx_miss={:?}",
                stmt.parameter_count(),
                stmt.parameter_index("#a").unwrap(),
                stmt.parameter_name(1),
                stmt.parameter_index("#b").unwrap(),
                stmt.parameter_name(2),
                stmt.parameter_index("a").unwrap(),
            ));
            let by_name: (i64, i64, String) = stmt
                .query_row(named_params! { "#a": 41, "#b": "ok" }, |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .unwrap();
            trace.push(format!("by_name={by_name:?}"));

            let by_index: (i64, i64, String) = stmt
                .query_row((9, "idx"), |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
                .unwrap();
            trace.push(format!("by_index={by_index:?}"));

            // Distinct prefixes (`#a`, `@a`, `:a`, `$a`) get distinct slots.
            let mut mixed = conn.prepare("SELECT #a, @a, :a, $a").unwrap();
            let mixed_row: (i64, i64, i64, i64) = mixed
                .query_row(
                    named_params! { "#a": 1, "@a": 2, ":a": 3, "$a": 4 },
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
                )
                .unwrap();
            trace.push(format!(
                "mixed={} names={:?} row={mixed_row:?}",
                mixed.parameter_count(),
                (1..=4)
                    .map(|i| mixed.parameter_name(i))
                    .collect::<Vec<_>>(),
            ));

            // Additional identifier / Tcl-style `#` names + indexed WHERE seek.
            conn.execute_batch(
                "CREATE TABLE items(id INTEGER PRIMARY KEY, k TEXT, v INTEGER);
                 CREATE INDEX idx_items_k ON items(k);
                 INSERT INTO items VALUES (1,'alpha',10),(2,'beta',20),(3,'gamma',30);",
            )
            .unwrap();
            let mut lookup = conn
                .prepare("SELECT id, #_1, #a5, #a::b, #a(b) FROM items WHERE k >= #lo AND k <= #hi ORDER BY k")
                .unwrap();
            let looked_up: Vec<(i64, i64, i64, String, String)> = lookup
                .query_map(
                    named_params! {
                        "#_1": 100,
                        "#a5": 200,
                        "#a::b": "ns",
                        "#a(b)": "arr",
                        "#lo": "beta",
                        "#hi": "gamma",
                    },
                    |row| {
                        Ok((
                            row.get(0)?,
                            row.get(1)?,
                            row.get(2)?,
                            row.get(3)?,
                            row.get(4)?,
                        ))
                    },
                )
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            trace.push(format!("lookup={looked_up:?}"));

            // Stock syntax/tokenizer refusals: bare `#`, `#(a)`, and digit-leading `#5`/`#1a`.
            for bad in ["SELECT #", "SELECT #(a)", "SELECT #5", "SELECT #1a"] {
                trace.push(format!("bad({bad})={}", err_msg(conn.prepare(bad))));
            }

            trace
        }};
    }

    #[test]
    fn hash_named_parameters_match_rusqlite_bd_o8jl1() {
        for file_backed in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let f_path = dir.path().join("frank_hash_params.db");
            let r_path = dir.path().join("stock_hash_params.db");
            let stock_conn = if file_backed {
                stock::Connection::open(&r_path).unwrap()
            } else {
                stock::Connection::open_in_memory().unwrap()
            };
            let our_conn = if file_backed {
                ours::Connection::open(&f_path).unwrap()
            } else {
                ours::Connection::open_in_memory().unwrap()
            };
            let expected = hash_named_param_scenario!(stock, stock_conn);
            let actual = hash_named_param_scenario!(ours, our_conn);
            assert_eq!(actual, expected, "file_backed={file_backed}");
            assert!(
                actual
                    .iter()
                    .any(|line| line == "bad(SELECT #)=unrecognized token: \"#\""),
                "expected stock unrecognized token text for SELECT #: {actual:?}"
            );
            assert!(
                actual
                    .iter()
                    .any(|line| line == "bad(SELECT #5)=near \"#5\": syntax error"),
                "expected stock syntax error for SELECT #5: {actual:?}"
            );
        }
    }

    macro_rules! raw_query_lifecycle_scenario {
        ($m:ident) => {{
            use $m::{Connection, named_params};

            fn count(conn: &Connection) -> i64 {
                conn.query_row("SELECT count(*) FROM raw_lifecycle", [], |row| row.get(0))
                    .unwrap()
            }

            let conn = Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE raw_lifecycle(id INTEGER PRIMARY KEY, body TEXT)")
                .unwrap();
            let mut insert = conn
                .prepare("INSERT INTO raw_lifecycle VALUES (:id, :body)")
                .unwrap();
            insert.raw_bind_parameter(":id", 1).unwrap();
            insert.raw_bind_parameter(c":body", "retained").unwrap();
            {
                let rows = insert.raw_query();
                assert_eq!(rows.as_ref().unwrap().parameter_count(), 2);
                assert_eq!(count(&conn), 0);
                drop(rows);
            }
            assert_eq!(count(&conn), 0, "unstepped rows must not execute INSERT");
            {
                let mut rows = insert.raw_query();
                assert_eq!(count(&conn), 0);
                assert!(rows.next().unwrap().is_none());
                assert!(rows.as_ref().is_none());
                assert!(rows.next().unwrap().is_none());
            }
            assert_eq!(count(&conn), 1);
            let failure_code = {
                let mut rows = insert.raw_query();
                assert!(rows.as_ref().is_some());
                let error = match rows.next() {
                    Err(error) => error,
                    Ok(_) => panic!("duplicate primary key unexpectedly succeeded"),
                };
                assert!(rows.as_ref().is_none());
                assert!(
                    rows.next().unwrap().is_none(),
                    "a step error is returned once"
                );
                error.sqlite_error().unwrap().extended_code & 0xff
            };
            assert_eq!(failure_code, $m::ffi::SQLITE_CONSTRAINT);
            assert_eq!(count(&conn), 1);
            insert.raw_bind_parameter(1_usize, 2).unwrap();
            assert_eq!(insert.raw_execute().unwrap(), 1);
            assert_eq!(insert.execute(named_params! { ":id": 3 }).unwrap(), 1);
            insert.clear_bindings();
            insert.raw_bind_parameter(1_usize, 4).unwrap();
            assert_eq!(insert.raw_execute().unwrap(), 1);
            let data: Vec<(i64, Option<String>)> = conn
                .prepare("SELECT id, body FROM raw_lifecycle ORDER BY id")
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<$m::Result<_>>()
                .unwrap();

            let mut select = conn
                .prepare("SELECT * FROM raw_lifecycle WHERE id = :id")
                .unwrap();
            select.raw_bind_parameter(c":id", 2).unwrap();
            {
                let mut rows = select.raw_query();
                assert_eq!(rows.next().unwrap().unwrap().get::<_, i64>(0).unwrap(), 2);
            }
            conn.execute_batch("ALTER TABLE raw_lifecycle ADD COLUMN extra TEXT DEFAULT 'new'")
                .unwrap();
            let after_schema_change = {
                let mut rows = select.raw_query();
                let row = rows.next().unwrap().unwrap();
                let result: (i64, String) = (row.get(0).unwrap(), row.get("extra").unwrap());
                assert_eq!(rows.as_ref().unwrap().column_count(), 3);
                assert!(rows.next().unwrap().is_none());
                assert!(rows.as_ref().is_none());
                result
            };
            (failure_code, data, after_schema_change)
        }};
    }

    #[test]
    fn raw_queries_defer_execution_and_reuse_after_errors_like_rusqlite() {
        let expected = raw_query_lifecycle_scenario!(stock);
        let actual = raw_query_lifecycle_scenario!(ours);
        assert_eq!(actual, expected);
        assert_eq!(actual.0, ffi::SQLITE_CONSTRAINT);
        assert_eq!(
            actual.1,
            vec![
                (1, Some("retained".to_owned())),
                (2, Some("retained".to_owned())),
                (3, Some("retained".to_owned())),
                (4, None),
            ]
        );
        assert_eq!(actual.2, (2, "new".to_owned()));
    }

    macro_rules! bound_query_lifecycle {
        ($m:ident) => {{
            let conn = $m::Connection::open_in_memory().unwrap();
            conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY)")
                .unwrap();
            let mut insert = conn
                .prepare("INSERT INTO t VALUES (?1) RETURNING id")
                .unwrap();
            assert!(
                insert.query([]).is_err(),
                "binding errors occur before stepping"
            );
            drop(insert.query([1]).unwrap());
            drop(insert.query_map([2], |row| row.get::<_, i64>(0)).unwrap());
            drop(
                insert
                    .query_and_then([3], |row| -> $m::Result<i64> { row.get(0) })
                    .unwrap(),
            );

            let mut select = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
            let mut rows = select.query([]).unwrap();
            let id = insert.query_row([2], |row| row.get::<_, i64>(0)).unwrap();
            let first = rows.next().unwrap().unwrap().get::<_, i64>(0).unwrap();
            assert!(rows.next().unwrap().is_none());
            let mut duplicate = insert.query_map([2], |row| row.get::<_, i64>(0)).unwrap();
            let error = duplicate.next().unwrap().unwrap_err();
            assert!(
                duplicate.next().is_none(),
                "each step error is yielded once"
            );
            (id, first, error.sqlite_error().unwrap().extended_code)
        }};
    }

    #[test]
    fn bound_queries_defer_effects_snapshots_and_step_errors_like_rusqlite() {
        let stock = bound_query_lifecycle!(stock);
        assert_eq!(stock.0, 2);
        assert_eq!(stock.1, 2);
        assert_eq!(bound_query_lifecycle!(ours), stock);
    }

    macro_rules! numeric_parameter_name_scenario {
        ($m:ident) => {{
            use $m::{Connection, named_params};

            struct Case {
                sql: &'static str,
                names: &'static [Option<&'static str>],
                missing: &'static [&'static str],
                values: &'static [Option<i64>],
            }

            let cases = [
                Case {
                    sql: "SELECT :a, ?1",
                    names: &[Some(":a")],
                    missing: &["?1", "?01"],
                    values: &[Some(10), Some(10)],
                },
                Case {
                    sql: "SELECT ?, ?1",
                    names: &[Some("?1")],
                    missing: &["?01"],
                    values: &[Some(10), Some(10)],
                },
                Case {
                    sql: "SELECT ?01, ?1",
                    names: &[Some("?01")],
                    missing: &["?1"],
                    values: &[Some(10), Some(10)],
                },
                Case {
                    sql: "SELECT ?1, ?01",
                    names: &[Some("?1")],
                    missing: &["?01"],
                    values: &[Some(10), Some(10)],
                },
                Case {
                    sql: "SELECT ?3, ?, ?2, :a, ?5",
                    names: &[None, Some("?2"), Some("?3"), None, Some(":a")],
                    missing: &["?1", "?4", "?5"],
                    values: &[Some(30), None, Some(20), Some(50), Some(50)],
                },
                Case {
                    sql: "SELECT ?0002, ?2",
                    names: &[None, Some("?0002")],
                    missing: &["?2", "?02"],
                    values: &[Some(20), Some(20)],
                },
                Case {
                    sql: "SELECT ?, ?1, :a, ?02",
                    names: &[Some("?1"), Some(":a")],
                    missing: &["?01", "?2", "?02"],
                    values: &[Some(10), Some(10), Some(20), Some(20)],
                },
            ];
            let conn = Connection::open_in_memory().unwrap();
            for case in cases {
                let mut stmt = conn.prepare(case.sql).unwrap();
                assert_eq!(stmt.parameter_count(), case.names.len(), "{}", case.sql);
                assert_eq!(stmt.parameter_name(0), None);
                assert_eq!(stmt.parameter_name(case.names.len() + 1), None);
                for (index, name) in case.names.iter().copied().enumerate() {
                    assert_eq!(stmt.parameter_name(index + 1), name, "{}", case.sql);
                    if let Some(name) = name {
                        assert_eq!(stmt.parameter_index(name).unwrap(), Some(index + 1));
                        let value = i64::try_from(index + 1).unwrap() * 10;
                        stmt.raw_bind_parameter(name, value).unwrap();
                        let name = std::ffi::CString::new(name).unwrap();
                        stmt.raw_bind_parameter(name.as_c_str(), value).unwrap();
                    }
                }
                for &name in case.missing {
                    assert_eq!(stmt.parameter_index(name).unwrap(), None, "{}", case.sql);
                    assert!(matches!(
                        stmt.raw_bind_parameter(name, 999),
                        Err($m::Error::InvalidParameterName(reported)) if reported == name
                    ));
                }
                let mut rows = stmt.raw_query();
                let row = rows.next().unwrap().unwrap();
                let values: Vec<Option<i64>> = (0..case.values.len())
                    .map(|index| row.get(index))
                    .collect::<$m::Result<_>>()
                    .unwrap();
                assert_eq!(values.as_slice(), case.values, "{}", case.sql);
                assert!(rows.next().unwrap().is_none());
            }
            // Numeric names are accepted by the higher-level binding API too.
            let mut stmt = conn.prepare("SELECT ?01, ?1").unwrap();
            let values: (i64, i64) = stmt
                .query_row(named_params! { "?01": 7 }, |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap();
            assert_eq!(values, (7, 7));
        }};
    }

    #[test]
    fn numeric_parameter_names_and_aliases_match_rusqlite() {
        numeric_parameter_name_scenario!(stock);
        numeric_parameter_name_scenario!(ours);
    }

    /// The same rusqlite-style code, compiled against module `$m`, run on a
    /// fresh database at `$path`. Returns a trace of every result, with errors
    /// reduced to their kind and result codes (messages differ by engine).
    macro_rules! scenario {
        ($m:ident, $path:expr) => {{
            use $m::{
                Connection, OptionalExtension, TransactionBehavior, named_params, params,
                params_from_iter,
            };
            fn kind(error: &$m::Error) -> String {
                match error {
                    $m::Error::QueryReturnedNoRows => "no-rows".to_owned(),
                    $m::Error::SqliteFailure(error, _) => {
                        format!("sqlite {:?} {}", error.code, error.extended_code)
                    }
                    $m::Error::InvalidColumnType(index, name, ty) => {
                        format!("column-type {index} {name} {ty}")
                    }
                    $m::Error::IntegralValueOutOfRange(index, value) => {
                        format!("out-of-range {index} {value}")
                    }
                    $m::Error::InvalidParameterCount(given, needed) => {
                        format!("parameter-count {given} {needed}")
                    }
                    $m::Error::InvalidParameterName(name) => format!("parameter-name {name}"),
                    $m::Error::InvalidColumnIndex(index) => format!("column-index {index}"),
                    $m::Error::InvalidColumnName(name) => format!("column-name {name}"),
                    $m::Error::StatementChangedRows(changed) => format!("changed {changed}"),
                    $m::Error::FromSqlConversionFailure(index, ty, _) => {
                        format!("conversion {index} {ty}")
                    }
                    $m::Error::ToSqlConversionFailure(_) => "to-sql".to_owned(),
                    other => format!("other {other}"),
                }
            }
            fn show<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err(error) => format!("err {}", kind(&error)),
                }
            }
            let mut trace: Vec<String> = Vec::new();
            let mut conn = Connection::open($path).unwrap();
            conn.execute_batch(
                "CREATE TABLE person(id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, \
                 age INTEGER, score REAL, data BLOB);
                 CREATE TABLE note(id INTEGER PRIMARY KEY, person INTEGER, body TEXT);",
            )
            .unwrap();
            trace.push(show(conn.execute(
                "INSERT INTO person(name, age, score, data) VALUES (?1, ?2, ?3, ?4)",
                params!["Ada", 36, 9.5, vec![1_u8, 2, 3]],
            )));
            trace.push(show(conn.execute(
                "INSERT INTO person(name, age, score) VALUES (?, ?, ?)",
                ("Grace", 45_i64, None::<f64>),
            )));
            trace.push(show(conn.execute(
                "INSERT INTO person(name, age) VALUES (?1, ?2)",
                ["Linus", "54"],
            )));
            trace.push(show(conn.execute(
                "INSERT INTO person(name, age, score) VALUES (:name, :age, :name_len)",
                named_params! { ":name": "Barbara", ":age": 81, ":name_len": 7.0 },
            )));
            trace.push(show(conn.execute(
                "INSERT INTO person(name, age) VALUES (?1, ?2)",
                params_from_iter(["Ken", "80"]),
            )));
            trace.push(format!("rowid {}", conn.last_insert_rowid()));
            {
                let mut insert = conn
                    .prepare("INSERT INTO note(person, body) VALUES (?1, ?2)")
                    .unwrap();
                for (person, body) in [(1, "analytical engine"), (2, "COBOL"), (2, "bug")] {
                    trace.push(show(insert.insert(params![person, body])));
                }
                trace.push(format!(
                    "parameters {} {:?} {:?}",
                    insert.parameter_count(),
                    insert.parameter_index(":x").unwrap(),
                    insert.column_count()
                ));
            }
            // RETURNING rows read by index and by name, with the statement's
            // column metadata: the usual way to read back an inserted id.
            // A WITH insert, which dispatches at execution, reports its width
            // too.
            conn.execute_batch("CREATE TABLE ret(id INTEGER PRIMARY KEY, body TEXT);")
                .unwrap();
            trace.push(show(conn.query_row(
                "INSERT INTO ret(body) VALUES (?1) RETURNING id, upper(body) AS shout, length(body)",
                ["difference engine"],
                |row| {
                    let stmt = row.as_ref();
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>("shout")?,
                        row.get::<_, i64>(2)?,
                        stmt.column_count(),
                        stmt.column_name(2)?.to_owned(),
                    ))
                },
            )));
            trace.push(show(
                conn.prepare(
                    "WITH c(b) AS (SELECT 'x' UNION ALL SELECT 'yy') \
                     INSERT INTO ret(body) SELECT b FROM c RETURNING *",
                )
                .and_then(|mut stmt| {
                    let columns = (
                        stmt.column_count(),
                        stmt.column_names().map(str::to_owned).collect::<Vec<_>>(),
                    );
                    let rows = stmt
                        .query_map([], |row| {
                            Ok((row.get::<_, i64>("id")?, row.get::<_, String>(1)?))
                        })?
                        .collect::<$m::Result<Vec<_>>>()?;
                    Ok((columns, rows))
                }),
            ));
            trace.push(show(conn.query_row(
                "SELECT id, name, age, score, data FROM person WHERE name = ?1",
                ["Ada"],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>("name")?,
                        row.get::<_, Option<i64>>("AGE")?,
                        row.get::<_, f64>(3)?,
                        row.get::<_, Vec<u8>>(4)?,
                    ))
                },
            )));
            trace.push(show(conn.query_row(
                "SELECT score, age, age > 40 FROM person WHERE name = 'Grace'",
                [],
                |row| {
                    Ok((
                        row.get::<_, Option<f64>>(0)?,
                        row.get::<_, f64>(1)?,
                        row.get::<_, bool>(2)?,
                        row.get_ref(0)?.data_type(),
                        row.get_ref(1)?.data_type(),
                    ))
                },
            )));
            trace.push(show(
                conn.query_row(
                    "SELECT age FROM person WHERE name = ?1",
                    ["Nobody"],
                    |row| row.get::<_, i64>(0),
                )
                .optional(),
            ));
            trace.push(show(conn.query_row(
                "SELECT age FROM person WHERE name = ?1",
                ["Nobody"],
                |row| row.get::<_, i64>(0),
            )));
            trace.push(show(conn.query_row(
                "SELECT name FROM person ORDER BY id",
                [],
                |row| row.get::<_, String>(0),
            )));
            {
                let mut stmt = conn
                    .prepare(
                        "SELECT p.name, count(n.id) AS notes FROM person p LEFT JOIN note n \
                              ON n.person = p.id GROUP BY p.id ORDER BY p.id",
                    )
                    .unwrap();
                trace.push(format!(
                    "columns {:?}",
                    stmt.column_names().collect::<Vec<_>>()
                ));
                let named: $m::Result<Vec<(String, i64)>> = stmt
                    .query_map([], |row| Ok((row.get(0)?, row.get("notes")?)))
                    .unwrap()
                    .collect();
                trace.push(show(named));
                let lengths: Result<Vec<usize>, Box<dyn std::error::Error>> = stmt
                    .query_and_then([], |row| Ok(row.get::<_, String>(0)?.len()))
                    .unwrap()
                    .collect();
                trace.push(format!("{:?}", lengths.map_err(|error| error.to_string())));
                let mut rows = stmt.query([]).unwrap();
                let mut stepped = Vec::new();
                while let Some(row) = rows.next().unwrap() {
                    stepped.push(row.get::<_, i64>(1).unwrap());
                }
                trace.push(format!("stepped {stepped:?}"));
            }
            trace.push(show(
                conn.prepare("SELECT 1 FROM note WHERE body = ?1")
                    .unwrap()
                    .exists(["COBOL"]),
            ));
            // A row lends out its statement's column metadata (casr's
            // tolerant column lookup: `row.as_ref().column_index(name)`).
            trace.push(show(conn.query_row(
                "SELECT 1 AS one, 2 AS Two",
                [],
                |row| {
                    let stmt = row.as_ref();
                    Ok((
                        stmt.column_count(),
                        stmt.column_index("two")?,
                        stmt.column_name(0)?.to_owned(),
                        stmt.column_index("three").is_err(),
                    ))
                },
            )));
            // Errors applications match on.
            trace.push(show(
                conn.execute("INSERT INTO person(name) VALUES (?1)", ["Ada"]),
            ));
            trace.push(show(conn.execute("INSERT INTO person(age) VALUES (1)", [])));
            trace.push(show(conn.query_row(
                "SELECT name FROM person WHERE id = 1",
                [],
                |row| row.get::<_, i64>(0),
            )));
            trace.push(show(
                conn.query_row("SELECT 300", [], |row| row.get::<_, u8>(0)),
            ));
            trace.push(show(
                conn.query_row("SELECT -1", [], |row| row.get::<_, u32>(0)),
            ));
            trace.push(show(
                conn.query_row("SELECT 1", [], |row| row.get::<_, i64>(1)),
            ));
            trace.push(show(
                conn.query_row("SELECT 1 AS a", [], |row| row.get::<_, i64>("b")),
            ));
            trace.push(show(conn.execute("SELECT ?1, ?2", [1])));
            trace.push(show(conn.execute(
                "UPDATE person SET age = :age WHERE id = 1",
                named_params! { ":wrong": 1 },
            )));
            trace.push(show(
                conn.prepare("INSERT INTO note(person) SELECT id FROM person WHERE 0")
                    .unwrap()
                    .insert([]),
            ));
            // Transactions.
            {
                let tx = conn.transaction().unwrap();
                trace.push(format!("autocommit in tx {}", tx.is_autocommit()));
                tx.execute("UPDATE person SET age = age + 1", []).unwrap();
                trace.push(format!("changes {}", tx.changes()));
                tx.commit().unwrap();
            }
            {
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .unwrap();
                tx.execute("DELETE FROM note", []).unwrap();
                // Dropped: rolls back.
            }
            {
                let tx = conn.unchecked_transaction().unwrap();
                tx.execute("INSERT INTO note(person, body) VALUES (3, 'kernel')", [])
                    .unwrap();
                tx.rollback().unwrap();
            }
            trace.push(format!("autocommit {}", conn.is_autocommit()));
            trace.push(show(conn.query_row(
                "SELECT count(*), sum(age) FROM person JOIN note ON note.person = person.id",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )));
            conn.pragma_update(None, "user_version", 7).unwrap();
            trace.push(show(conn.pragma_query_value(None, "user_version", |row| {
                row.get::<_, i64>(0)
            })));
            conn.busy_timeout(std::time::Duration::from_millis(250))
                .unwrap();
            trace.push(show(conn.pragma_query_value(None, "busy_timeout", |row| {
                row.get::<_, i64>(0)
            })));
            trace.push(show(
                conn.execute("DELETE FROM note WHERE person = ?1", [2]),
            ));
            trace.push(format!("changes {}", conn.changes()));
            trace
        }};
    }

    fn temp_path(dir: &tempfile::TempDir, name: &str) -> String {
        dir.path().join(name).to_string_lossy().into_owned()
    }

    #[test]
    fn rusqlite_code_compiles_and_behaves_the_same() {
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, temp_path(&dir, "stock.db"));
        let mine = scenario!(ours, temp_path(&dir, "fsqlite.db"));
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index}");
        }
        assert_eq!(mine.len(), theirs.len());
        assert!(
            theirs
                .iter()
                .any(|line| line.contains("ConstraintViolation")),
            "the scenario must exercise a constraint error: {theirs:?}"
        );
    }

    /// The same backup code, compiled against module `$m`, with its files in
    /// directory `$dir`. Page counts differ by engine, so the trace holds what
    /// a step did and what the databases then answer.
    macro_rules! backup_scenario {
        ($m:ident, $dir:expr) => {{
            use $m::backup::{Backup, NO_PROGRESS, Progress, StepResult};
            use $m::{Connection, MAIN_DB};

            fn answer(conn: &Connection, sql: &str) -> String {
                match conn.query_row(sql, [], |row| row.get::<_, $m::types::Value>(0)) {
                    Ok($m::types::Value::Integer(value)) => value.to_string(),
                    Ok($m::types::Value::Text(value)) => value,
                    Ok(value) => format!("{value:?}"),
                    Err($m::Error::SqliteFailure(error, _)) => format!("code {:?}", error.code),
                    Err(error) => format!("error {error}"),
                }
            }
            fn refusal<T>(result: $m::Result<T>) -> String {
                match result {
                    Ok(_) => "accepted".to_owned(),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("{} {}", error.extended_code, message.unwrap_or_default())
                    }
                    Err(error) => format!("error {error}"),
                }
            }
            const FILL: &str = "WITH RECURSIVE n(i) AS \
                (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
                INSERT INTO t SELECT i, printf('%0400d', i) FROM n";
            const SUM: &str =
                "SELECT count(*) || ' ' || total(id) || ' ' || total(length(v)) FROM t";
            const TABLES: &str = "SELECT group_concat(name, ' ') FROM \
                (SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name)";

            let dir: &std::path::Path = $dir;
            let mut trace: Vec<String> = Vec::new();

            // An in-memory database to a new file, over itself, and back.
            let source = Connection::open_in_memory().unwrap();
            source
                .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            source.execute_batch(FILL).unwrap();
            let steps = std::cell::RefCell::new(Vec::new());
            let copy = dir.join("copy.db");
            source
                .backup(
                    MAIN_DB,
                    &copy,
                    Some(|progress: Progress| {
                        steps
                            .borrow_mut()
                            .push((progress.remaining, progress.pagecount));
                    }),
                )
                .unwrap();
            let steps = steps.into_inner();
            trace.push(format!(
                "copied to the end {} of more than 20 pages {}",
                steps.last().unwrap().0 == 0,
                steps.last().unwrap().1 > 20
            ));
            source.backup(MAIN_DB, &copy, NO_PROGRESS).unwrap();
            let stock_view = rusqlite::Connection::open(&copy).unwrap();
            trace.push(
                stock_view
                    .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                    .unwrap(),
            );
            trace.push(stock_view.query_row(SUM, [], |row| row.get(0)).unwrap());
            drop(stock_view);
            let mut restored = Connection::open_in_memory().unwrap();
            restored
                .execute_batch("CREATE TABLE gone(x); INSERT INTO gone VALUES (1)")
                .unwrap();
            trace.push(answer(&restored, "SELECT x FROM gone"));
            restored.restore(MAIN_DB, &copy, NO_PROGRESS).unwrap();
            trace.push(answer(&restored, SUM));
            trace.push(answer(&restored, "SELECT x FROM gone"));
            trace.push(answer(&restored, TABLES));
            restored
                .execute_batch("INSERT INTO t VALUES (1000, 'after'); CREATE TABLE later(y)")
                .unwrap();
            trace.push(answer(&restored, SUM));

            // Step by step from a WAL file that another connection writes to.
            let live = dir.join("live.db");
            let source = Connection::open(&live).unwrap();
            source
                .query_row("PRAGMA journal_mode = WAL", [], |row| {
                    row.get::<_, String>(0)
                })
                .unwrap();
            source
                .execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            source.execute_batch(FILL).unwrap();
            let writer = Connection::open(&live).unwrap();
            let mut target = Connection::open(dir.join("target.db")).unwrap();
            {
                let backup = Backup::new(&source, &mut target).unwrap();
                let start = backup.progress();
                trace.push(format!("before {} {}", start.remaining, start.pagecount));
                trace.push(format!("{:?}", backup.step(0).unwrap()));
                let none = backup.progress();
                trace.push(format!("all remain {}", none.remaining == none.pagecount));
                trace.push(format!("{:?}", backup.step(5).unwrap()));
                let five = backup.progress();
                trace.push(format!("copied {}", five.pagecount - five.remaining));
                writer
                    .execute_batch(
                        "UPDATE t SET v = 'changed' WHERE id = 1; DELETE FROM t WHERE id = 2",
                    )
                    .unwrap();
                source
                    .execute_batch("INSERT INTO t VALUES (3000, 'own')")
                    .unwrap();
                source
                    .execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (4000, 'open')")
                    .unwrap();
                trace.push(format!("source writing {:?}", backup.step(-1).unwrap()));
                source.execute_batch("ROLLBACK").unwrap();
                source.execute_batch("BEGIN").unwrap();
                trace.push(answer(&source, SUM));
                trace.push(format!("source reading {:?}", backup.step(-1).unwrap()));
                source.execute_batch("COMMIT").unwrap();
                trace.push(format!("again {:?}", backup.step(5).unwrap()));
                trace.push(format!("left {}", backup.progress().remaining));
            }
            trace.push(answer(&target, SUM));
            trace.push(answer(&target, "SELECT v FROM t WHERE id = 1"));
            trace.push(answer(&target, "PRAGMA integrity_check"));

            // A second connection to the target follows a later backup.
            let reader = Connection::open(dir.join("target.db")).unwrap();
            trace.push(answer(&reader, SUM));
            writer.execute_batch("DELETE FROM t WHERE id > 10").unwrap();
            Backup::new(&source, &mut target)
                .unwrap()
                .run_to_completion(1000, std::time::Duration::ZERO, None)
                .unwrap();
            trace.push(answer(&reader, SUM));
            trace.push(answer(&target, SUM));

            // Attached databases, as source and as destination.
            source
                .execute_batch(
                    "ATTACH ':memory:' AS side; CREATE TABLE side.s(x); \
                     INSERT INTO side.s VALUES (42)",
                )
                .unwrap();
            let mut other = Connection::open_in_memory().unwrap();
            other.execute_batch("ATTACH ':memory:' AS dest").unwrap();
            let done = Backup::new_with_names(&source, c"side", &mut other, "main")
                .unwrap()
                .step(-1)
                .unwrap();
            trace.push(format!(
                "{done:?} {}",
                answer(&other, "SELECT x FROM main.s")
            ));
            let done = Backup::new_with_names(&source, MAIN_DB, &mut other, "dest")
                .unwrap()
                .step(-1)
                .unwrap();
            trace.push(format!(
                "{done:?} {}",
                answer(&other, "SELECT max(id) FROM dest.t")
            ));
            trace.push(answer(&other, "SELECT x FROM main.s"));

            // Another page size, into a new file.
            let mut small = Connection::open_in_memory().unwrap();
            small
                .execute_batch(
                    "PRAGMA page_size = 1024; CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)",
                )
                .unwrap();
            small.execute_batch(FILL).unwrap();
            let mut sized = Connection::open(dir.join("sized.db")).unwrap();
            let done = Backup::new(&small, &mut sized).unwrap().step(-1).unwrap();
            trace.push(format!("{done:?} {}", answer(&sized, "PRAGMA page_size")));
            trace.push(answer(&sized, SUM));
            sized
                .execute_batch("INSERT INTO t VALUES (9000, 'x')")
                .unwrap();
            trace.push(answer(&sized, "PRAGMA integrity_check"));

            // An empty source empties the destination.
            let empty = Connection::open_in_memory().unwrap();
            let done = Backup::new(&empty, &mut restored)
                .unwrap()
                .step(-1)
                .unwrap();
            trace.push(format!(
                "{done:?} {}",
                answer(&restored, "SELECT count(*) FROM sqlite_master")
            ));
            restored.execute_batch("CREATE TABLE fresh(x)").unwrap();
            trace.push(answer(&restored, TABLES));

            // Refusals.
            trace.push(refusal(Backup::new_with_names(
                &empty, "nope", &mut small, MAIN_DB,
            )));
            trace.push(refusal(Backup::new_with_names(
                &empty, MAIN_DB, &mut small, "nope",
            )));
            small.execute_batch("BEGIN; CREATE TABLE open(x)").unwrap();
            trace.push(refusal(Backup::new(&empty, &mut small)));
            small.execute_batch("ROLLBACK").unwrap();
            let mut read_only =
                Connection::open_with_flags(&copy, $m::OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
            let step = Backup::new(&empty, &mut read_only).unwrap().step(-1);
            trace.push(match step {
                Err($m::Error::SqliteFailure(error, _)) => format!("{:?}", error.code),
                other => format!("{other:?}"),
            });
            trace.push(answer(&read_only, SUM));
            assert_eq!(StepResult::Done, done);
            trace
        }};
    }

    #[test]
    fn backup_copies_a_live_database_like_rusqlite() {
        let stock_dir = tempfile::tempdir().unwrap();
        let our_dir = tempfile::tempdir().unwrap();
        let theirs = backup_scenario!(stock, stock_dir.path());
        let mine = backup_scenario!(ours, our_dir.path());
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index} of {theirs:#?}");
        }
        assert_eq!(mine.len(), theirs.len());
        for needed in [
            "source writing Busy",
            "source reading Done",
            "copied 5",
            "ReadOnly",
        ] {
            assert!(
                theirs.iter().any(|line| line == needed),
                "the scenario must reach {needed:?}: {theirs:#?}"
            );
        }
    }

    /// The parts stock SQLite does otherwise: the destination keeps its
    /// contents until the last step and may be used meanwhile, an abandoned
    /// backup leaves nothing behind, and no writer waits for a backup.
    #[test]
    fn an_unfinished_backup_leaves_its_destination_and_its_writers_alone() {
        use super::backup::{Backup, StepResult};

        let count = |conn: &Connection| -> i64 {
            conn.query_row("SELECT count(*) FROM t", [], |row| row.get(0))
                .unwrap()
        };
        let files = |dir: &tempfile::TempDir| -> Vec<String> {
            let mut names: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
                .collect();
            names.sort();
            names
        };
        let source_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let source = Connection::open(temp_path(&source_dir, "source.db")).unwrap();
        source
            .execute_batch(
                "CREATE TABLE t(v); WITH RECURSIVE n(i) AS \
                 (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 300) \
                 INSERT INTO t SELECT printf('%0300d', i) FROM n",
            )
            .unwrap();
        for mode in ["wal", "delete"] {
            let name = format!("{mode}.db");
            let mut target = Connection::open(temp_path(&target_dir, &name)).unwrap();
            let set: String = target
                .query_row(&format!("PRAGMA journal_mode = {mode}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(set, mode);
            target
                .execute_batch("CREATE TABLE t(v); INSERT INTO t VALUES ('old')")
                .unwrap();
            let peer = Connection::open(temp_path(&target_dir, &name)).unwrap();
            peer.busy_timeout(Duration::ZERO).unwrap();
            let before = files(&target_dir);
            {
                let backup = Backup::new(&source, &mut target).unwrap();
                assert_eq!(backup.step(3).unwrap(), StepResult::More);
                peer.execute("INSERT INTO t VALUES ('meanwhile')", [])
                    .unwrap();
                source.execute("INSERT INTO t VALUES ('more')", []).unwrap();
                assert_eq!(backup.step(3).unwrap(), StepResult::More);
                assert_eq!(count(&peer), 2);
            }
            assert_eq!(
                files(&target_dir),
                before,
                "{mode}: staging file left behind"
            );
            assert_eq!(count(&target), 2);

            let backup = Backup::new(&source, &mut target).unwrap();
            assert_eq!(backup.step(3).unwrap(), StepResult::More);
            peer.execute("INSERT INTO t VALUES ('replaced')", [])
                .unwrap();
            assert_eq!(backup.step(-1).unwrap(), StepResult::Done);
            drop(backup);
            assert_eq!(count(&target), count(&source));
            assert_eq!(count(&peer), count(&source));
            assert_eq!(
                files(&target_dir),
                before,
                "{mode}: staging file left behind"
            );
            let kept: String = target
                .query_row("PRAGMA journal_mode", [], |row| row.get(0))
                .unwrap();
            assert_eq!(kept, mode);
        }

        let mut target = Connection::open_in_memory().unwrap();
        let temp = Backup::new_with_names(&source, TEMP_DB, &mut target, MAIN_DB).unwrap_err();
        assert!(temp.to_string().contains("temp database"), "{temp}");
    }

    /// 400 rows in `t`: joining it with itself is work for minutes.
    const INTERRUPT_SCHEMA: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER); \
        WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 400) \
        INSERT INTO t SELECT i, i * 7 FROM n";

    /// One statement of each kind of plan the engine has, each far too long to
    /// finish by itself.
    const ENDLESS: [&str; 8] = [
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 500000000) \
         SELECT count(*) FROM n",
        "SELECT count(*) FROM t a, t b, t c, t d WHERE a.id + b.id + c.id + d.id = -1",
        "SELECT a.id, sum(b.id * c.id) FROM t a, t b, t c, t d GROUP BY a.id",
        "SELECT sum((SELECT count(*) FROM t b, t c, t d WHERE b.id + c.id + d.id > a.id)) FROM t a",
        "SELECT count(*) FROM t a LEFT JOIN t b ON a.id * b.id < 0 \
         JOIN t c ON c.id * a.id > 0 JOIN t d ON d.id * c.id < 0 WHERE a.v * c.v * d.v < 0",
        "SELECT count(*) FROM t a WHERE NOT EXISTS \
         (SELECT 1 FROM t b, t c, t d WHERE b.id * c.id * d.id = a.id + 0.5)",
        "UPDATE t SET v = (SELECT count(*) FROM t b, t c, t d WHERE b.id * c.id * d.id > t.id)",
        "INSERT INTO t(v) SELECT a.id * b.id FROM t a, t b, t c, t d WHERE a.id * b.id * c.id = -d.id",
    ];

    /// What an interrupt leaves behind, step by step, as text. A macro because
    /// `rusqlite` and this module share names, not types.
    macro_rules! interrupt_scenario {
        ($m:ident) => {{
            use $m::functions::FunctionFlags;
            use $m::{Connection, InterruptHandle};

            fn shown<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("{value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("{:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(error) => format!("error {error}"),
                }
            }
            fn ints(conn: &Connection, sql: &str) -> $m::Result<Vec<i64>> {
                conn.prepare(sql)?
                    .query_map([], |row| row.get(0))?
                    .collect()
            }
            /// A connection whose SQL function `stop(x)` interrupts it.
            fn open() -> (Connection, InterruptHandle) {
                let conn = Connection::open_in_memory().unwrap();
                conn.execute_batch(INTERRUPT_SCHEMA).unwrap();
                let handle = conn.get_interrupt_handle();
                conn.create_scalar_function("stop", 1, FunctionFlags::default(), move |context| {
                    handle.interrupt();
                    context.get::<i64>(0)
                })
                .unwrap();
                let handle = conn.get_interrupt_handle();
                (conn, handle)
            }
            const STATE: &str = "SELECT count(*) FROM t UNION ALL SELECT ifnull(sum(id), 0) FROM t \
                UNION ALL SELECT ifnull(sum(v), 0) FROM t";

            let mut trace: Vec<String> = Vec::new();
            let (conn, handle) = open();

            // With nothing running, an interrupt only lasts until the next statement.
            trace.push(format!("idle {}", conn.is_interrupted()));
            handle.interrupt();
            trace.push(format!("requested {}", conn.is_interrupted()));
            trace.push(shown(ints(&conn, "SELECT 1")));
            trace.push(format!("after a statement {}", conn.is_interrupted()));

            // A statement that is running stops, and the connection goes on.
            trace.push(shown(ints(&conn, "SELECT stop(id) FROM t")));
            trace.push(format!(
                "after an interrupted one {}",
                conn.is_interrupted()
            ));
            trace.push(shown(ints(&conn, STATE)));

            // Between two rows.
            let mut stmt = conn.prepare("SELECT id FROM t ORDER BY id").unwrap();
            let mut rows = stmt.query([]).unwrap();
            for step in 0..5 {
                if step == 2 {
                    handle.interrupt();
                }
                let row = rows
                    .next()
                    .map(|row| row.map(|row| row.get::<_, i64>(0).unwrap()));
                trace.push(format!("step {step}: {}", shown(row)));
                if step == 3 {
                    break;
                }
            }
            drop(rows);
            drop(stmt);

            // Writes, alone and inside a transaction, which goes with them.
            for write in [
                "INSERT INTO t(v) SELECT stop(id) FROM t",
                "UPDATE t SET v = stop(v) + 1",
                "DELETE FROM t WHERE stop(id) > 0",
                "CREATE TABLE made AS SELECT stop(id) AS id FROM t",
                "INSERT INTO t VALUES (-7, stop(1)), (-8, 2)",
            ] {
                trace.push(format!("{write}: {}", shown(conn.execute(write, []))));
                trace.push(shown(ints(&conn, STATE)));
                conn.execute_batch("BEGIN; INSERT INTO t VALUES (-1, 1)")
                    .unwrap();
                trace.push(format!("in BEGIN: {}", shown(conn.execute_batch(write))));
                trace.push(format!("autocommit {}", conn.is_autocommit()));
                if !conn.is_autocommit() {
                    conn.execute_batch("ROLLBACK").unwrap();
                }
                trace.push(shown(ints(&conn, STATE)));
            }
            trace.push(shown(ints(&conn, "SELECT count(*) FROM sqlite_master")));

            // A read inside a transaction leaves it open.
            conn.execute_batch("BEGIN; INSERT INTO t VALUES (-1, 1)")
                .unwrap();
            trace.push(shown(ints(&conn, "SELECT stop(id) FROM t")));
            trace.push(format!("autocommit {}", conn.is_autocommit()));
            conn.execute_batch("COMMIT").unwrap();
            trace.push(shown(ints(&conn, STATE)));

            // From another thread, whatever the plan. The request is repeated:
            // the first may come before the statement has started.
            for sql in ENDLESS {
                let done = std::sync::atomic::AtomicBool::new(false);
                let start = std::time::Instant::now();
                let result = std::thread::scope(|scope| {
                    scope.spawn(|| {
                        while !done.load(std::sync::atomic::Ordering::Acquire) {
                            std::thread::sleep(std::time::Duration::from_millis(50));
                            handle.interrupt();
                        }
                    });
                    let result = conn.execute_batch(sql);
                    done.store(true, std::sync::atomic::Ordering::Release);
                    result
                });
                let took = start.elapsed();
                assert!(took.as_secs() < 30, "{sql}: stopped after {took:?}");
                trace.push(format!("{sql}: {}", shown(result)));
                trace.push(shown(ints(&conn, STATE)));
            }

            conn.close().unwrap();
            handle.interrupt();
            trace
        }};
    }

    #[test]
    fn interrupting_a_statement_leaves_what_rusqlite_leaves() {
        let theirs = interrupt_scenario!(stock);
        let mine = interrupt_scenario!(ours);
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index} of {theirs:#?}");
        }
        assert_eq!(mine.len(), theirs.len());
        let interrupted = theirs
            .iter()
            .filter(|line| line.contains("OperationInterrupted 9 Some(\"interrupted\")"))
            .count();
        assert!(interrupted >= 18, "only {interrupted}: {theirs:#?}");
        let untouched = theirs
            .iter()
            .filter(|line| *line == "[400, 80200, 561400]")
            .count();
        assert!(untouched >= 10, "only {untouched}: {theirs:#?}");
    }

    macro_rules! progress_scenario {
        ($m:ident) => {{
            use $m::Connection;

            fn shown<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("{value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("{:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(error) => format!("error {error}"),
                }
            }
            fn count(conn: &Connection, sql: &str) -> $m::Result<i64> {
                conn.query_row(sql, [], |row| row.get(0))
            }
            /// Run a statement that the progress handler has to stop. One it
            /// never hears about is interrupted instead, and named.
            fn stopped(conn: &Connection, sql: &str) -> String {
                const LIMIT: std::time::Duration = std::time::Duration::from_secs(60);
                let handle = conn.get_interrupt_handle();
                let (running, ended) = std::sync::mpsc::channel::<()>();
                let start = std::time::Instant::now();
                let result = std::thread::scope(|scope| {
                    scope.spawn(move || {
                        while ended.recv_timeout(LIMIT)
                            == Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        {
                            handle.interrupt();
                        }
                    });
                    let result = conn.execute_batch(sql);
                    drop(running);
                    result
                });
                let took = start.elapsed();
                assert!(took < LIMIT, "{sql}: not stopped by the progress handler");
                shown(result)
            }
            const ROWS: &str = "SELECT count(*) FROM t";
            const WORK: &str = "WITH RECURSIVE n(i) AS \
                (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) SELECT count(*) FROM n";

            let mut trace: Vec<String> = Vec::new();
            let mut conn = Connection::open_in_memory().unwrap();
            conn.execute_batch(INTERRUPT_SCHEMA).unwrap();

            // It is called along the way and may let the statement finish.
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let seen = || calls.load(std::sync::atomic::Ordering::Relaxed);
            let counter = Arc::clone(&calls);
            conn.progress_handler(
                10_000,
                Some(move || {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    false
                }),
            )
            .unwrap();
            trace.push(shown(count(&conn, WORK)));
            trace.push(format!("called often {}", seen() > 10));

            // Neither a step count of zero nor no handler calls it again.
            let before = seen();
            let counter = Arc::clone(&calls);
            conn.progress_handler(
                0,
                Some(move || {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    true
                }),
            )
            .unwrap();
            trace.push(shown(count(&conn, WORK)));
            conn.progress_handler(1, None::<fn() -> bool>).unwrap();
            trace.push(shown(count(&conn, WORK)));
            trace.push(format!("called again {}", seen() != before));

            // It stops the statement on its fifth call.
            for sql in ENDLESS {
                let mut left = 5;
                conn.progress_handler(
                    20_000,
                    Some(move || {
                        left -= 1;
                        left == 0
                    }),
                )
                .unwrap();
                trace.push(format!("{sql}: {}", stopped(&conn, sql)));
                trace.push(format!("flagged {}", conn.is_interrupted()));
                conn.progress_handler(0, None::<fn() -> bool>).unwrap();
                trace.push(shown(count(&conn, ROWS)));
            }

            // A write it stops takes its transaction along; a read does not.
            for (sql, stays_open) in [(ENDLESS[7], false), (ENDLESS[1], true)] {
                conn.execute_batch("BEGIN; INSERT INTO t VALUES (-1, 1)").unwrap();
                conn.progress_handler(20_000, Some(|| true)).unwrap();
                trace.push(stopped(&conn, sql));
                conn.progress_handler(0, None::<fn() -> bool>).unwrap();
                assert_eq!(!conn.is_autocommit(), stays_open, "{sql}");
                trace.push(shown(count(&conn, ROWS)));
                if stays_open {
                    conn.execute_batch("ROLLBACK").unwrap();
                }
                trace.push(shown(count(&conn, ROWS)));
            }

            // One that panics is called again, and the statement finishes.
            let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counter = Arc::clone(&calls);
            conn.progress_handler(
                20_000,
                Some(move || -> bool {
                    counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    std::panic::resume_unwind(Box::new("from a progress handler"))
                }),
            )
            .unwrap();
            trace.push(shown(count(&conn, WORK)));
            let calls = calls.load(std::sync::atomic::Ordering::Relaxed);
            trace.push(format!("panicked more than once {}", calls > 1));

            // With a step count of one, even the shortest statement is stopped.
            conn.progress_handler(1, Some(|| true)).unwrap();
            trace.push(shown(conn.execute_batch("BEGIN; CREATE TABLE foo (t TEXT); COMMIT;")));
            conn.progress_handler(1, None::<fn() -> bool>).unwrap();
            trace.push(shown(count(&conn, "SELECT count(*) FROM sqlite_master")));
            trace
        }};
    }

    #[test]
    fn a_progress_handler_watches_and_stops_statements_like_rusqlite() {
        let theirs = progress_scenario!(stock);
        let mine = progress_scenario!(ours);
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index} of {theirs:#?}");
        }
        assert_eq!(mine.len(), theirs.len());
        assert!(theirs.iter().any(|line| line == "called often true"));
    }

    const HOOK_SCHEMA: &[&str] = &[
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b UNIQUE)",
        "CREATE TABLE plain(x, y)",
        "CREATE INDEX plain_x ON plain(x)",
        "CREATE TABLE counted(id INTEGER PRIMARY KEY AUTOINCREMENT, v)",
        "CREATE TABLE keyed(k PRIMARY KEY, v) WITHOUT ROWID",
        "CREATE TABLE parent(id INTEGER PRIMARY KEY, v)",
        "CREATE TABLE child(id INTEGER PRIMARY KEY, \
         p REFERENCES parent(id) ON DELETE CASCADE ON UPDATE CASCADE)",
        "CREATE TABLE audited(id INTEGER PRIMARY KEY, v)",
        "CREATE TABLE log(what, n)",
        "CREATE TRIGGER audited_ai AFTER INSERT ON audited BEGIN \
         INSERT INTO log VALUES ('insert', new.id); \
         UPDATE audited SET v = v || '!' WHERE id = new.id; END",
        "CREATE TRIGGER audited_bd BEFORE DELETE ON audited BEGIN \
         INSERT INTO log VALUES ('delete', old.id); END",
        "CREATE VIEW seen AS SELECT id, v FROM audited",
        "CREATE TRIGGER seen_ii INSTEAD OF INSERT ON seen BEGIN \
         INSERT INTO plain VALUES (new.id, new.v); END",
        "CREATE TEMP TABLE scratch(id INTEGER PRIMARY KEY, v UNIQUE)",
        "CREATE TABLE main.twice(id INTEGER PRIMARY KEY, v)",
        "CREATE TEMP TABLE twice(id INTEGER PRIMARY KEY, v)",
        "ATTACH ':memory:' AS Other",
        "CREATE TABLE other.t(id INTEGER PRIMARY KEY, a, b UNIQUE)",
        "PRAGMA foreign_keys = ON",
    ];

    const HOOK_STEPS: &[&str] = &[
        "INSERT INTO t(a, b) VALUES (1, 100)",
        "INSERT INTO t VALUES (7, 1, 101), (5, 1, 102), (9, 1, 103)",
        "INSERT INTO t(a, b) VALUES (2, 104), (2, 105)",
        "INSERT INTO t(a, b) SELECT a, b + 100 FROM t WHERE id > 5",
        "INSERT OR IGNORE INTO t VALUES (7, 0, 1), (20, 0, 101), (21, 0, 2)",
        "INSERT OR REPLACE INTO t VALUES (7, 3, 102)",
        "REPLACE INTO t(a, b) VALUES (4, 100), (4, 300)",
        "INSERT INTO t VALUES (21, 9, 9) ON CONFLICT(id) DO UPDATE SET a = excluded.a",
        "INSERT INTO t VALUES (22, 9, 300) ON CONFLICT(b) DO NOTHING",
        "INSERT INTO t VALUES (30, 1, 400), (31, 1, 400), (32, 1, 401)",
        "INSERT INTO t(a, b) VALUES (1, 500) RETURNING id, a",
        "UPDATE t SET a = a + 1 WHERE id = 7",
        "UPDATE t SET a = a + 1 WHERE id < 12",
        "UPDATE t SET a = a WHERE id = 999",
        "UPDATE t SET id = id + 1000 WHERE id > 20",
        "UPDATE t SET b = 7 WHERE id = 7",
        "UPDATE t SET b = 8",
        "UPDATE OR IGNORE t SET b = 7",
        "UPDATE OR REPLACE t SET id = 7 WHERE id = 1021",
        "UPDATE t SET a = p.y FROM (SELECT 7 AS x, 'from' AS y) AS p WHERE t.id = p.x",
        "UPDATE t SET a = 0 WHERE id = 7 RETURNING id",
        "DELETE FROM t WHERE id = 7",
        "DELETE FROM t WHERE a = 2",
        "DELETE FROM t WHERE id > 1000 RETURNING id",
        "DELETE FROM t",
        "INSERT INTO plain VALUES (1, 'a'), (2, 'b'), (2, 'c')",
        "INSERT INTO plain SELECT x + 10, y FROM plain",
        "WITH n(i) AS (VALUES (1), (2), (3)) INSERT INTO plain SELECT i, i FROM n",
        "INSERT INTO plain(rowid, x) VALUES (50, 5), (-3, 6)",
        "UPDATE plain SET y = upper(y) WHERE x = 2",
        "UPDATE plain SET x = x + 1 WHERE x BETWEEN 1 AND 3",
        "DELETE FROM plain WHERE x IN (SELECT x FROM plain WHERE y = 'C')",
        "INSERT INTO counted(v) VALUES ('a'), ('b')",
        "UPDATE sqlite_sequence SET seq = 41 WHERE name = 'counted'",
        "INSERT INTO counted(v) VALUES ('c')",
        "DELETE FROM counted WHERE v = 'a'",
        "DELETE FROM sqlite_sequence WHERE name = 'counted'",
        "INSERT INTO keyed VALUES ('a', 1), ('b', 2)",
        "UPDATE keyed SET v = 3 WHERE k = 'a'",
        "DELETE FROM keyed WHERE k = 'b'",
        "INSERT INTO parent VALUES (1, 'x'), (2, 'y'), (3, 'z')",
        "INSERT INTO child VALUES (10, 1), (11, 1), (12, 2), (13, 3)",
        "UPDATE parent SET id = 20 WHERE id = 2",
        "DELETE FROM parent WHERE id = 1",
        "INSERT OR REPLACE INTO parent VALUES (3, 'again')",
        "INSERT INTO child VALUES (14, 77)",
        "DELETE FROM parent",
        "INSERT INTO audited VALUES (1, 'v'), (2, 'w')",
        "REPLACE INTO audited VALUES (2, 'r')",
        "DELETE FROM audited",
        "INSERT INTO seen VALUES (8, 'through a view')",
        "INSERT INTO scratch VALUES (1, 'a'), (2, 'b')",
        "UPDATE scratch SET v = 'c' WHERE id = 1",
        "REPLACE INTO scratch VALUES (3, 'c')",
        "UPDATE OR REPLACE scratch SET v = 'b' WHERE id = 3",
        "DELETE FROM scratch WHERE id = 3",
        "INSERT INTO twice VALUES (1, 'temp')",
        "INSERT INTO main.twice VALUES (2, 'main')",
        "UPDATE main.twice SET v = 'm' WHERE id = 2",
        "DELETE FROM twice WHERE id = 1",
        "INSERT INTO other.t VALUES (1, 'x', 1), (2, 'y', 2)",
        "INSERT INTO OTHER.t(a, b) SELECT v, id + 10 FROM main.twice",
        "UPDATE other.t SET a = 'z' WHERE id = 2",
        "DELETE FROM other.t WHERE id = 1",
        "BEGIN",
        "INSERT INTO t(a, b) VALUES (1, 1)",
        "SAVEPOINT s",
        "INSERT INTO t(a, b) VALUES (2, 2)",
        "ROLLBACK TO s",
        "INSERT INTO t(a, b) VALUES (3, 3)",
        "COMMIT",
        "CREATE TABLE copy AS SELECT * FROM t",
        "CREATE TEMP TABLE temp_copy AS SELECT * FROM t",
        "INSERT INTO copy VALUES (9, 9, 9)",
        "ALTER TABLE copy ADD COLUMN extra DEFAULT 5",
        "ALTER TABLE copy DROP COLUMN a",
        "ALTER TABLE copy RENAME TO renamed",
        "UPDATE renamed SET extra = 6",
        "CREATE INDEX renamed_b ON renamed(b)",
        "ANALYZE",
        "REINDEX",
        "DROP TABLE renamed",
        "INSERT INTO t(a, b) VALUES (4, 4)",
    ];

    /// What the update hook is told of each of `HOOK_STEPS`, run as text or
    /// prepared, and of prepared statements that run again and again.
    macro_rules! update_hook_scenario {
        ($m:ident, $path:expr, $prepared:expr) => {{
            use $m::Connection;
            use $m::hooks::Action;

            fn outcome<T>(result: $m::Result<T>) -> String {
                result.map_or_else(
                    |error| format!("{:?}", error.sqlite_error_code()),
                    |_| "ok".to_owned(),
                )
            }
            fn step(conn: &Connection, sql: &str, prepared: bool) -> $m::Result<()> {
                if !prepared {
                    return conn.execute_batch(sql);
                }
                let mut stmt = conn.prepare(sql)?;
                let mut rows = stmt.query([])?;
                while rows.next()?.is_some() {}
                Ok(())
            }

            let mut conn = Connection::open($path).unwrap();
            for sql in HOOK_SCHEMA {
                conn.execute_batch(sql).unwrap();
            }
            let told: Arc<std::sync::Mutex<Vec<String>>> = Arc::default();
            let take = || std::mem::take(&mut *told.lock().unwrap()).join(", ");
            let mut trace: Vec<String> = Vec::new();

            let teller = Arc::clone(&told);
            conn.update_hook(Some(
                move |action: Action, database: &str, table: &str, rowid: i64| {
                    let line = format!("{action:?} {database}.{table} {rowid}");
                    teller.lock().unwrap().push(line);
                },
            ))
            .unwrap();
            for sql in HOOK_STEPS {
                let result = outcome(step(&conn, sql, $prepared));
                trace.push(format!("{sql}: {result} [{}]", take()));
            }

            // One statement again and again, in a transaction and on its own.
            for transaction in [false, true] {
                if transaction {
                    conn.execute_batch("BEGIN").unwrap();
                }
                for (sql, rows) in [
                    (
                        "INSERT INTO t(a, b) VALUES (?1, ?2)",
                        [[1, 21], [2, 22], [3, 23], [4, 24]],
                    ),
                    (
                        "INSERT INTO plain VALUES (?1, ?2)",
                        [[1, 21], [2, 22], [2, 22], [4, 24]],
                    ),
                    (
                        "INSERT INTO log VALUES (?1, ?2)",
                        [[1, 21], [2, 22], [2, 22], [4, 24]],
                    ),
                    (
                        "INSERT INTO log(rowid, n) VALUES (?1, ?2)",
                        [[90, 1], [80, 1], [90, 1], [95, 1]],
                    ),
                    (
                        "UPDATE log SET n = ?2 WHERE rowid = ?1",
                        [[80, 9], [90, 9], [91, 9], [80, 9]],
                    ),
                    (
                        "UPDATE t SET a = ?2 WHERE b = ?1",
                        [[21, 5], [22, 5], [99, 5], [21, 6]],
                    ),
                    (
                        "DELETE FROM log WHERE rowid = ?1 AND ?2 = 0",
                        [[80, 0], [80, 0], [90, 1], [90, 0]],
                    ),
                    (
                        "DELETE FROM log WHERE rowid = ?1 OR rowid = ?2",
                        [[1, 2], [1, 2], [3, 3], [4, 5]],
                    ),
                    (
                        "DELETE FROM t WHERE b BETWEEN ?1 AND ?2",
                        [[21, 22], [21, 22], [23, 30], [1, 2]],
                    ),
                ] {
                    let mut stmt = conn.prepare(sql).unwrap();
                    for row in rows {
                        let result = outcome(stmt.execute(row));
                        trace.push(format!(
                            "{sql} {row:?} ({transaction}): {result} [{}]",
                            take()
                        ));
                    }
                }
                let mut one = conn
                    .prepare("UPDATE log SET n = 0 WHERE rowid = ?1")
                    .unwrap();
                conn.execute_batch("INSERT INTO log(rowid, n) VALUES (60, 1), (61, 1)")
                    .unwrap();
                take();
                for rowid in [60, 61, 62] {
                    let result = outcome(one.execute([rowid]));
                    trace.push(format!(
                        "one row {rowid} ({transaction}): {result} [{}]",
                        take()
                    ));
                }
                let mut gone = conn.prepare("DELETE FROM log WHERE rowid = ?1").unwrap();
                for rowid in [60, 61, 62] {
                    let result = outcome(gone.execute([rowid]));
                    trace.push(format!(
                        "gone {rowid} ({transaction}): {result} [{}]",
                        take()
                    ));
                }
                if transaction {
                    conn.execute_batch("ROLLBACK").unwrap();
                }
            }

            // Another hook takes over, even one that panics.
            conn.update_hook(Some(|_: Action, _: &str, _: &str, rowid: i64| {
                assert_ne!(rowid, 71, "this panic belongs to the test");
            }))
            .unwrap();
            let result = outcome(
                conn.execute_batch("INSERT INTO log(rowid, n) VALUES (70, 1), (71, 1), (72, 1)"),
            );
            trace.push(format!("a hook that panics: {result} [{}]", take()));
            conn.update_hook(None::<fn(Action, &str, &str, i64)>)
                .unwrap();
            conn.execute_batch("INSERT INTO log(rowid, n) VALUES (73, 1)")
                .unwrap();
            trace.push(format!("no hook: [{}]", take()));

            // The rows themselves are what they are without a hook.
            for table in [
                "t", "plain", "log", "counted", "child", "scratch", "other.t",
            ] {
                let mut stmt = conn
                    .prepare(&format!("SELECT rowid, * FROM {table} ORDER BY rowid"))
                    .unwrap();
                let width = stmt.column_count();
                let rows: Vec<Vec<$m::types::Value>> = stmt
                    .query_map([], |row| (0..width).map(|column| row.get(column)).collect())
                    .unwrap()
                    .collect::<$m::Result<_>>()
                    .unwrap();
                trace.push(format!("{table}: {rows:?}"));
            }
            trace
        }};
    }

    #[test]
    fn the_update_hook_is_told_what_rusqlite_is_told() {
        /// The one known difference, documented on `update_hook`: SQLite looks
        /// for the parent before it stores the row, this engine after.
        const ORPHAN: &str = "INSERT INTO child VALUES (14, 77): Some(ConstraintViolation)";

        let dir = tempfile::tempdir().unwrap();
        let mut orphans = 0;
        let mut differences = Vec::new();
        for prepared in [false, true] {
            for database in [":memory:", "file.db"] {
                let place = |engine: &str| {
                    if database == ":memory:" {
                        database.to_owned()
                    } else {
                        temp_path(&dir, &format!("{engine}-{prepared}-{database}"))
                    }
                };
                let theirs = update_hook_scenario!(stock, place("stock"), prepared);
                let mine = update_hook_scenario!(ours, place("ours"), prepared);
                assert_eq!(mine.len(), theirs.len());
                assert!(
                    theirs[0].ends_with("[SQLITE_INSERT main.t 1]"),
                    "{}",
                    theirs[0]
                );
                for (expected, actual) in theirs.iter().zip(&mine) {
                    if expected.starts_with(ORPHAN) {
                        assert_eq!(*expected, format!("{ORPHAN} []"));
                        assert_eq!(*actual, format!("{ORPHAN} [SQLITE_INSERT main.child 14]"));
                        orphans += 1;
                    } else if actual != expected {
                        differences.push(format!(
                            "{database} prepared={prepared}\n  SQLite {expected}\n  ours   {actual}"
                        ));
                    }
                }
            }
        }
        assert_eq!(orphans, 4);
        assert!(differences.is_empty(), "{}", differences.join("\n"));
    }

    const TRANSACTION_SCHEMA: &[&str] = &[
        "CREATE TABLE t(a INTEGER PRIMARY KEY, b UNIQUE)",
        "CREATE TABLE p(x INTEGER PRIMARY KEY)",
        "CREATE TABLE c(x REFERENCES p DEFERRABLE INITIALLY DEFERRED)",
        "CREATE TABLE bytes(id INTEGER PRIMARY KEY, data)",
        "CREATE TABLE log(n)",
        "CREATE TRIGGER t_ai AFTER INSERT ON t WHEN new.a > 90 BEGIN \
         INSERT INTO log VALUES (new.a); \
         SELECT raise(FAIL, 'too large') WHERE new.a = 98; \
         SELECT raise(ROLLBACK, 'far too large') WHERE new.a = 99; END",
        "INSERT INTO t VALUES (1, 1), (2, 2)",
        "INSERT INTO bytes VALUES (1, x'0102030405')",
        "PRAGMA foreign_keys = ON",
        "ATTACH ':memory:' AS aux",
        "CREATE TABLE aux.u(a)",
    ];

    const TRANSACTION_STEPS: &[&str] = &[
        "SELECT * FROM t",
        "SELECT abs(-9223372036854775807 - 1)",
        "INSERT INTO t VALUES (3, 3)",
        "INSERT INTO t VALUES (3, 4)",
        "INSERT OR IGNORE INTO t VALUES (3, 4)",
        "INSERT OR FAIL INTO t VALUES (4, 4), (3, 5), (6, 6)",
        "INSERT OR ROLLBACK INTO t VALUES (7, 7), (3, 5)",
        "INSERT INTO t VALUES (97, 'logged')",
        "INSERT INTO t VALUES (91, 'kept'), (98, 'fails'), (92, 'never')",
        "INSERT INTO t VALUES (91, 'gone'), (99, 'rolls back')",
        "DELETE FROM t WHERE a > 90",
        "INSERT INTO nosuch VALUES (1)",
        "UPDATE t SET b = 9 WHERE a = 99",
        "UPDATE t SET b = b",
        "UPDATE t SET b = 1",
        "DELETE FROM t WHERE 0",
        "DELETE FROM t WHERE a = 4",
        "INSERT INTO t SELECT 5, 5 WHERE 0",
        "INSERT INTO t SELECT a + 50, b + 50 FROM t",
        "INSERT INTO t(a, b) VALUES (8, 8) RETURNING a",
        "UPDATE t SET b = -b WHERE a = 8 RETURNING b",
        "INSERT INTO t VALUES (9, 9) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (9, 9) ON CONFLICT(a) DO UPDATE SET b = 10",
        "CREATE TABLE IF NOT EXISTS t(z)",
        "CREATE TABLE t(z)",
        "DROP TABLE IF EXISTS nosuch",
        "CREATE INDEX IF NOT EXISTS i ON t(b)",
        "CREATE INDEX IF NOT EXISTS i ON t(b)",
        "CREATE UNIQUE INDEX j ON p(x + 0)",
        "CREATE VIEW v AS SELECT 1",
        "CREATE TEMP TABLE tt(a)",
        "INSERT INTO tt VALUES (1)",
        "INSERT INTO tt VALUES (2), (3)",
        "UPDATE tt SET a = 2 WHERE a = 77",
        "UPDATE tt SET a = a + 10",
        "DELETE FROM tt WHERE a = 11",
        "CREATE TEMP VIEW tv AS SELECT 1",
        "CREATE TEMP TRIGGER tg AFTER INSERT ON t BEGIN SELECT 1; END",
        "CREATE TEMP TABLE filled AS SELECT * FROM t",
        "CREATE INDEX temp.filled_a ON filled(a)",
        "ALTER TABLE filled RENAME TO renamed",
        "DROP TABLE IF EXISTS renamed",
        "DROP TRIGGER IF EXISTS tg",
        "DROP VIEW tv",
        "DROP TABLE tt",
        "CREATE TABLE cts AS SELECT * FROM t",
        "CREATE UNIQUE INDEX dup ON cts(a > 0)",
        "ALTER TABLE cts RENAME TO cts2",
        "ALTER TABLE cts2 ADD COLUMN n",
        "ALTER TABLE cts2 DROP COLUMN n",
        "DROP TABLE cts2",
        "INSERT INTO aux.u VALUES (1)",
        "INSERT INTO aux.u SELECT a FROM t",
        "UPDATE aux.u SET a = 3 WHERE a = 77",
        "DELETE FROM aux.u WHERE a > 2",
        "CREATE TABLE aux.w(a)",
        "DROP TABLE aux.w",
        "PRAGMA user_version = 5",
        "PRAGMA user_version = 5",
        "PRAGMA user_version",
        "PRAGMA application_id = 7",
        "PRAGMA aux.user_version = 6",
        "PRAGMA aux.user_version = 8",
        "PRAGMA cache_size = 100",
        "PRAGMA journal_mode",
        "REINDEX",
        "REINDEX t",
        "ANALYZE",
        "PRAGMA optimize",
        "PRAGMA optimize(0)",
        "CREATE INDEX IF NOT EXISTS unseen ON t(a, b)",
        "CREATE INDEX IF NOT EXISTS unseen ON t(a, b)",
        "PRAGMA optimize",
        // After a refused `PRAGMA optimize` SQLite takes the table for analysed
        // and does not try again, as this crate does; so something else does it.
        "ANALYZE t",
        "PRAGMA optimize",
        "BEGIN",
        "CREATE INDEX unseen2 ON p(x, x)",
        "PRAGMA optimize",
        "ROLLBACK",
        "DROP INDEX IF EXISTS unseen",
        "PRAGMA optimize",
        "VACUUM",
        "BEGIN",
        "COMMIT",
        "BEGIN",
        "SELECT * FROM t",
        "WITH q AS MATERIALIZED (SELECT a FROM t) SELECT * FROM q JOIN q AS r USING (a)",
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION SELECT i + 1 FROM n WHERE i < 9) \
         SELECT i, (SELECT count(*) FROM t WHERE a < i) FROM n GROUP BY i % 3 ORDER BY 2",
        "SELECT a, sum(a) OVER (ORDER BY b) FROM (SELECT DISTINCT a, b FROM t UNION SELECT 5, 5)",
        "COMMIT",
        "BEGIN",
        "ROLLBACK",
        "BEGIN",
        "INSERT INTO t VALUES (20, 20)",
        "INSERT INTO t VALUES (20, 20)",
        "COMMIT",
        "BEGIN",
        "INSERT INTO t VALUES (21, 21)",
        "ROLLBACK",
        "BEGIN",
        "UPDATE t SET b = 9 WHERE a = 99",
        "COMMIT",
        "BEGIN IMMEDIATE",
        "COMMIT",
        "BEGIN IMMEDIATE",
        "ROLLBACK",
        "BEGIN EXCLUSIVE",
        "COMMIT",
        "BEGIN",
        "INSERT INTO t VALUES (22, 22)",
        "INSERT OR ROLLBACK INTO t VALUES (22, 23)",
        "COMMIT",
        "BEGIN",
        "INSERT INTO c VALUES (5)",
        "COMMIT",
        "DELETE FROM c",
        "COMMIT",
        "INSERT INTO c VALUES (5)",
        "BEGIN",
        "CREATE TEMP TABLE inside(a)",
        "INSERT INTO inside VALUES (1)",
        "COMMIT",
        "DROP TABLE IF EXISTS inside",
        "BEGIN",
        "INSERT INTO t VALUES (30, 30)",
        "INSERT INTO aux.u VALUES (30)",
        "COMMIT",
        "BEGIN",
        "INSERT INTO aux.u VALUES (31)",
        "COMMIT",
        "BEGIN",
        "INSERT INTO aux.u VALUES (32)",
        "PRAGMA aux.user_version = 32",
        "PRAGMA user_version = 32",
        "ROLLBACK",
        "SAVEPOINT s",
        "INSERT INTO t VALUES (40, 40)",
        "SAVEPOINT s2",
        "INSERT INTO t VALUES (41, 41)",
        "ROLLBACK TO s2",
        "RELEASE s2",
        "RELEASE s",
        "COMMIT",
        "SAVEPOINT s",
        "RELEASE s",
        "SAVEPOINT s",
        "INSERT INTO t VALUES (42, 42)",
        "ROLLBACK TO s",
        "RELEASE s",
        "COMMIT",
        "ROLLBACK",
        "DELETE FROM t WHERE a > 10",
        "DELETE FROM t",
        "INSERT INTO t WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM n \
         WHERE i < 5) SELECT i, i FROM n",
        "WITH q AS (SELECT 1) DELETE FROM t WHERE a IN q",
        "REPLACE INTO t VALUES (2, 3)",
        "CREATE VIRTUAL TABLE f USING fts5(x)",
        "INSERT INTO f VALUES ('hello')",
        "INSERT INTO f VALUES ('hello again')",
        "UPDATE f SET x = 'bye' WHERE rowid = 77",
        "SELECT * FROM f('hello')",
        "INSERT INTO f(f) VALUES ('integrity-check')",
        "DROP TABLE f",
        "DETACH aux",
        "PRAGMA incremental_vacuum",
        "INSERT INTO t VALUES (60, 60)",
        "INSERT INTO t VALUES (61, 61)",
    ];

    /// What the commit and the rollback hook hear of `TRANSACTION_STEPS`, run
    /// as text or prepared, and what the steps leave behind. The commit hook
    /// refuses each second commit, beginning with number `$refuse`.
    macro_rules! transaction_hook_scenario {
        ($m:ident, $path:expr, $prepared:expr, $refuse:expr) => {{
            use std::io::Write as _;

            use $m::Connection;

            fn said<T: fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("{value:?}"),
                    // The one for an error with a place in the text.
                    Err($m::Error::SqlInputError { error, msg, .. }) => {
                        format!("{:?} {msg}", Some(error.extended_code))
                    }
                    Err(error) => {
                        let code = error.sqlite_error().map(|error| error.extended_code);
                        format!("{code:?} {error}")
                    }
                }
            }
            fn run(conn: &Connection, sql: &str, prepared: bool) -> $m::Result<()> {
                // rusqlite's `execute_batch` steps once, so that it does not
                // hear of a commit that is refused after a returned row.
                if !prepared && !sql.contains("RETURNING") {
                    return conn.execute_batch(sql);
                }
                let mut stmt = conn.prepare(sql)?;
                let mut rows = stmt.query([])?;
                while rows.next()?.is_some() {}
                Ok(())
            }
            /// What can be seen of the tables, with no write of its own. Only
            /// rusqlite's build of SQLite makes a `sqlite_stat4`.
            fn state(conn: &Connection) -> String {
                [
                    "SELECT group_concat(a || '=' || b, ' ') FROM (SELECT * FROM t ORDER BY a)",
                    "SELECT count(*) || ' ' || total(n) FROM log",
                    "SELECT group_concat(a, ' ') FROM (SELECT a FROM temp.tt ORDER BY a)",
                    "SELECT group_concat(a, ' ') FROM (SELECT a FROM aux.u ORDER BY a)",
                    "SELECT group_concat(name, ' ') FROM (SELECT name FROM sqlite_master \
                     UNION ALL SELECT name FROM aux.sqlite_master ORDER BY name) \
                     WHERE name <> 'sqlite_stat4'",
                    "SELECT group_concat(name, ' ') FROM \
                     (SELECT name FROM sqlite_temp_master ORDER BY name)",
                    "SELECT * FROM pragma_user_version",
                    "SELECT * FROM pragma_application_id",
                    "SELECT group_concat(line, ', ') FROM (SELECT tbl || ' ' || \
                     coalesce(idx, '-') || ' ' || stat AS line FROM sqlite_stat1 ORDER BY line)",
                ]
                .map(|sql| {
                    conn.query_row(sql, [], |row| row.get::<_, $m::types::Value>(0))
                        .map_or_else(|_| "none".to_owned(), |value| format!("{value:?}"))
                })
                .join(" | ")
            }

            let mut conn = Connection::open($path).unwrap();
            for sql in TRANSACTION_SCHEMA {
                conn.execute_batch(sql).unwrap();
            }
            let told: Arc<std::sync::Mutex<Vec<&'static str>>> = Arc::default();
            let take = || std::mem::take(&mut *told.lock().unwrap()).join(", ");
            let mut trace: Vec<String> = Vec::new();

            let refuse: Option<u32> = $refuse;
            let teller = Arc::clone(&told);
            let mut asked = 0;
            conn.commit_hook(Some(move || {
                let refused = refuse.is_some_and(|first| asked % 2 == first % 2);
                asked += 1;
                let line = if refused { "commit refused" } else { "commit" };
                teller.lock().unwrap().push(line);
                refused
            }))
            .unwrap();
            let teller = Arc::clone(&told);
            conn.rollback_hook(Some(move || teller.lock().unwrap().push("rollback")))
                .unwrap();
            for sql in TRANSACTION_STEPS {
                let result = said(run(&conn, sql, $prepared));
                trace.push(format!(
                    "{sql}: {result} [{}] autocommit {}\n         {}",
                    take(),
                    conn.is_autocommit(),
                    state(&conn)
                ));
            }

            // One statement again and again, on its own and in a transaction.
            for transaction in [false, true] {
                if transaction {
                    conn.execute_batch("BEGIN").unwrap();
                }
                for (sql, rows) in [
                    (
                        "INSERT INTO t(a, b) VALUES (?1, ?2)",
                        [[71, 71], [72, 72], [73, 73], [71, 74]],
                    ),
                    (
                        "INSERT INTO p VALUES (?1 * 100 + ?2)",
                        [[1, 1], [1, 2], [1, 3], [1, 4]],
                    ),
                    (
                        "UPDATE t SET b = ?2 WHERE a = ?1",
                        [[71, 761], [72, 762], [99, 763], [72, 764]],
                    ),
                    (
                        "UPDATE log SET n = ?2 WHERE rowid = ?1",
                        [[1, 5], [1, 6], [7, 7], [1, 8]],
                    ),
                    (
                        "DELETE FROM log WHERE rowid = ?1 AND ?2 = 0",
                        [[1, 1], [1, 1], [1, 0], [1, 0]],
                    ),
                    (
                        "DELETE FROM p WHERE x BETWEEN ?1 AND ?2",
                        [[101, 101], [102, 102], [103, 110], [1, 2]],
                    ),
                ] {
                    let mut stmt = conn.prepare(sql).unwrap();
                    for row in rows {
                        let result = said(stmt.execute(row));
                        trace.push(format!(
                            "{sql} {row:?} ({transaction}): {result} [{}]\n         {}",
                            take(),
                            state(&conn)
                        ));
                    }
                }
                if transaction {
                    trace.push(format!(
                        "COMMIT after them: {} [{}]\n         {}",
                        said(conn.execute_batch("COMMIT")),
                        take(),
                        state(&conn)
                    ));
                }
            }

            // Handles for writing commit when the last of them is closed.
            for byte in [0xA0, 0xB0] {
                let mut blob = conn.blob_open("main", "bytes", "data", 1, false).unwrap();
                blob.write_all(&[byte]).unwrap();
                let open = take();
                let closed = said(blob.close());
                trace.push(format!(
                    "blob: [{open}] {closed} [{}] {}",
                    take(),
                    said(conn.query_row("SELECT hex(data) FROM bytes", [], |row| {
                        row.get::<_, String>(0)
                    }))
                ));
            }

            // Hooks that panic leave everything as it is.
            conn.commit_hook(Some(|| -> bool {
                std::panic::resume_unwind(Box::new("from a commit hook"))
            }))
            .unwrap();
            conn.rollback_hook(Some(|| {
                std::panic::resume_unwind(Box::new("from a rollback hook"))
            }))
            .unwrap();
            for sql in [
                "INSERT INTO t VALUES (80, 80)",
                "INSERT INTO t VALUES (80, 80)",
                "BEGIN; INSERT INTO t VALUES (81, 81); ROLLBACK",
            ] {
                let result = said(conn.execute_batch(sql));
                trace.push(format!("panics, {sql}: {result} {}", state(&conn)));
            }

            // Without the one the other goes on.
            let teller = Arc::clone(&told);
            conn.rollback_hook(Some(move || teller.lock().unwrap().push("rollback")))
                .unwrap();
            conn.commit_hook(None::<fn() -> bool>).unwrap();
            for sql in [
                "INSERT INTO t VALUES (82, 82)",
                "INSERT INTO t VALUES (82, 82)",
                "INSERT INTO nosuch VALUES (82)",
            ] {
                let result = said(conn.execute_batch(sql));
                trace.push(format!("rollback hook only, {sql}: {result} [{}]", take()));
            }
            let teller = Arc::clone(&told);
            conn.commit_hook(Some(move || {
                teller.lock().unwrap().push("commit refused");
                true
            }))
            .unwrap();
            conn.rollback_hook(None::<fn()>).unwrap();
            for sql in [
                "INSERT INTO t VALUES (83, 83)",
                "BEGIN; INSERT INTO t VALUES (84, 84); COMMIT",
                "CREATE TABLE never(a)",
            ] {
                let result = said(conn.execute_batch(sql));
                trace.push(format!(
                    "commit hook only, {sql}: {result} [{}] {}",
                    take(),
                    state(&conn)
                ));
            }
            conn.commit_hook(None::<fn() -> bool>).unwrap();
            let result = said(conn.execute_batch("INSERT INTO t VALUES (85, 85)"));
            trace.push(format!("no hook: {result} [{}] {}", take(), state(&conn)));
            trace
        }};
    }

    const AUTHORIZER_SCHEMA: &[&str] = &[
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b TEXT)",
        "CREATE TABLE u(k TEXT PRIMARY KEY, a, c) WITHOUT ROWID",
        "CREATE TABLE plain(x, y)",
        "CREATE TABLE log(msg)",
        "CREATE TABLE deep(msg)",
        "CREATE TABLE p(k PRIMARY KEY, w UNIQUE)",
        "CREATE TABLE c(pid REFERENCES p(k) ON DELETE CASCADE ON UPDATE CASCADE, x)",
        "CREATE TABLE g(a, s AS (upper(a)), CHECK (length(a) > 0))",
        "CREATE INDEX gs ON g(lower(a))",
        "CREATE VIEW v(vid, n) AS SELECT id, a + 1 FROM t WHERE b IS NOT NULL",
        "CREATE VIEW agg AS SELECT b, count(*) AS n FROM t GROUP BY b",
        "CREATE VIEW inner_select AS SELECT s.a FROM (SELECT a FROM t) AS s",
        "CREATE TRIGGER lt AFTER INSERT ON log
         BEGIN INSERT INTO deep SELECT new.msg || c FROM u; END",
        "CREATE TRIGGER t1 BEFORE UPDATE OF a ON t WHEN new.a <> old.a
         BEGIN INSERT INTO log VALUES (old.rowid); END",
        "CREATE TRIGGER t2 AFTER DELETE ON t BEGIN DELETE FROM plain WHERE x = old.a; END",
        "CREATE TRIGGER vu INSTEAD OF UPDATE ON v
         BEGIN UPDATE t SET a = new.n WHERE id = old.vid; END",
        "CREATE TRIGGER vd INSTEAD OF DELETE ON v BEGIN INSERT INTO deep VALUES (old.n); END",
        "CREATE TEMP TRIGGER tmpt AFTER INSERT ON t BEGIN INSERT INTO log VALUES (new.a); END",
        "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y')",
        "INSERT INTO u VALUES ('k', 10, 'c')",
        "INSERT INTO plain VALUES (1, 2)",
        "INSERT INTO p VALUES (1, 1), (2, 2)",
        "INSERT INTO c VALUES (1, 1)",
        "ATTACH ':memory:' AS other",
        "CREATE TABLE other.o(q, r)",
        "CREATE VIEW other.ov AS SELECT q, r FROM o",
        "CREATE TEMP TABLE tt(z)",
    ];

    /// The tables of [`AUTHORIZER_SCHEMA`] that queries read.
    const AUTHORIZER_TABLES: &[&str] = &["t", "u", "plain", "p", "c", "g", "o", "tt"];

    /// Run one after the other, each on what the ones before left.
    const AUTHORIZED_STATEMENTS: &[&str] = &[
        "SELECT 1",
        "SELECT * FROM t",
        "SELECT t.*, u.c FROM t, u WHERE t.a = u.a",
        "SELECT rowid, id, oid FROM t",
        "SELECT rowid FROM plain",
        "SELECT count(*) FROM t",
        "SELECT count(*), max(a) FROM t GROUP BY b HAVING min(id) > 0 ORDER BY b",
        "SELECT vid FROM v",
        "SELECT * FROM agg WHERE n > 1",
        "SELECT a FROM inner_select",
        "SELECT n FROM (SELECT a AS n FROM t) AS s",
        "SELECT a FROM t UNION SELECT c FROM u ORDER BY 1",
        "SELECT (SELECT c FROM u WHERE u.a = t.a) FROM t",
        "SELECT * FROM t JOIN u USING (a)",
        "SELECT a FROM t FULL JOIN u USING (a)",
        "SELECT a FROM t RIGHT JOIN u USING (a)",
        "SELECT * FROM t WHERE (a, b) IN (SELECT a, c FROM u)",
        "SELECT a FROM t WHERE a IN log",
        "SELECT a FROM t WHERE a IN (SELECT n FROM v)",
        "WITH q(n) AS (SELECT a FROM t) SELECT n FROM q",
        "WITH a1 AS (SELECT a FROM t), b1 AS (SELECT a FROM a1) SELECT * FROM b1",
        "WITH a1 AS (SELECT a FROM t) SELECT (SELECT max(a) FROM a1) FROM u",
        "WITH RECURSIVE w(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM w WHERE n < 3) SELECT n FROM w",
        "SELECT a AS x FROM t WHERE (SELECT y FROM plain WHERE y = x) IS NULL",
        "SELECT a FROM t WHERE a = \"b\"",
        "SELECT a FROM t WHERE a = \"nocolumn\"",
        // Not iif() and if(), which only SQLite asks about: here they are a
        // CASE once they are parsed.
        "SELECT b LIKE 'x', b NOT GLOB 'x*', Total(a), Coalesce(a, 2, 3) FROM t",
        "SELECT sum(a) OVER (PARTITION BY b ORDER BY id) FROM t",
        "SELECT key, value FROM json_each('[1]')",
        "SELECT x.value FROM json_each('[1]') AS x WHERE x.root = '$'",
        "SELECT name FROM pragma_table_info('t')",
        "SELECT * FROM other.ov",
        "SELECT q FROM ov",
        "SELECT z FROM tt",
        "SELECT name FROM sqlite_schema WHERE type = 'view'",
        "SELECT name FROM temp.sqlite_schema",
        "SELECT name FROM other.sqlite_master",
        "SELECT nosuch FROM t",
        "SELECT 1 FROM nosuch",
        "SELECT nosuch(1)",
        "INSERT INTO plain VALUES (1, 1)",
        "INSERT INTO plain SELECT vid, n FROM v",
        "INSERT INTO t VALUES (7, 1, 'r')",
        "INSERT INTO other.o VALUES (1, 2)",
        "INSERT INTO t(id, a) VALUES (1, 2) ON CONFLICT(id) DO UPDATE
         SET a = excluded.a, b = (SELECT max(c) FROM u)",
        "INSERT INTO c VALUES (2, 2)",
        "INSERT INTO c VALUES (99, 2)",
        "INSERT INTO g(a) VALUES ('x')",
        "REPLACE INTO p VALUES (3, 3)",
        "UPDATE t SET a = 11",
        "UPDATE t SET b = 'q'",
        "UPDATE v SET n = 3 WHERE vid = 1",
        "UPDATE v SET n = (SELECT max(x) FROM plain) WHERE vid IN (SELECT k FROM p)",
        "UPDATE v SET n = p.w FROM p WHERE vid = p.k RETURNING vid",
        "UPDATE v AS x SET n = 3 WHERE x.vid = 1",
        "UPDATE v SET n = 3 WHERE nosuch = 1",
        "DELETE FROM v WHERE vid = (SELECT k FROM p WHERE w = n) RETURNING n",
        "DELETE FROM v WHERE nosuch = 1",
        "UPDATE p SET k = 5 WHERE k = 1",
        "UPDATE plain SET x = 1 RETURNING rowid, x + y",
        "UPDATE plain SET x = u.a FROM u WHERE u.k = plain.y",
        "DELETE FROM p WHERE k = 5",
        "DELETE FROM t WHERE id = 77",
        "DELETE FROM plain AS pp WHERE pp.x = 1 RETURNING y",
        "WITH d AS (SELECT a FROM t) DELETE FROM u WHERE a IN (SELECT a FROM d)",
        "CREATE TABLE n1(a, b)",
        "CREATE TABLE n2(a PRIMARY KEY, b UNIQUE)",
        "CREATE TABLE IF NOT EXISTS n1(a)",
        "CREATE TABLE n3(id INTEGER PRIMARY KEY AUTOINCREMENT)",
        "CREATE TABLE n4 AS SELECT a FROM t",
        "CREATE TABLE n5(a, b AS (abs(a)), pid REFERENCES p, CHECK (b > 0))",
        "CREATE TEMP TABLE n6(z)",
        "CREATE TABLE other.n7(z)",
        "CREATE INDEX i1 ON n1(a)",
        "CREATE INDEX i2 ON n1(lower(b)) WHERE a > 1",
        "CREATE INDEX temp.i3 ON n6(z)",
        "CREATE INDEX other.i4 ON o(q)",
        "CREATE VIEW w AS SELECT a FROM t",
        "CREATE TEMP VIEW tw AS SELECT a FROM t",
        "CREATE TRIGGER g1 AFTER INSERT ON n1 BEGIN DELETE FROM u WHERE a = new.a; END",
        "CREATE TEMP TRIGGER g2 AFTER INSERT ON n1 BEGIN DELETE FROM u WHERE a = new.a; END",
        "DROP TRIGGER g1",
        "DROP TRIGGER g2",
        "DROP INDEX i1",
        "DROP INDEX temp.i3",
        "DROP VIEW w",
        "DROP VIEW tw",
        "DROP TABLE n1",
        "DROP TABLE n6",
        "DROP TABLE n3",
        "DROP TABLE IF EXISTS nosuch",
        "REINDEX",
        "REINDEX n2",
        "REINDEX main.gs",
        "ANALYZE t",
        "ANALYZE",
        "BEGIN IMMEDIATE",
        "SAVEPOINT s",
        "ROLLBACK TO s",
        "RELEASE s",
        "COMMIT",
        "BEGIN",
        "ROLLBACK",
        "PRAGMA user_version",
        "PRAGMA main.user_version = 3",
        "PRAGMA table_info(t)",
        "ATTACH ':memory:' AS more",
        "DETACH more",
        "ALTER TABLE n2 RENAME TO n9",
        "ALTER TABLE n9 RENAME COLUMN b TO d",
        "ALTER TABLE n9 ADD COLUMN e DEFAULT 5",
    ];

    /// What an authorizer singles out, with `*` for anything: the action, the
    /// two names it is asked about, and the trigger or view. Then the
    /// statement, a query that shows its effect, and, where the engine leaves
    /// out more than SQLite for an ignored part, its own answer.
    type AuthorizerCase = (
        [&'static str; 4],
        &'static str,
        &'static str,
        Option<&'static str>,
    );
    const AUTHORIZER_CASES: &[AuthorizerCase] = &[
        (["Select", "*", "*", "*"], "SELECT a FROM t", "", None),
        // SQLite makes the view a part of the statement and asks in vain.
        (["Select", "*", "*", "v"], "SELECT n FROM v", "", Some("n")),
        (
            ["Select", "*", "*", "c"],
            "WITH c AS (SELECT max(a) AS m FROM t) SELECT m FROM c",
            "",
            None,
        ),
        (["Read", "t", "a", "*"], "SELECT * FROM t", "", None),
        (["Read", "t", "a", "*"], "SELECT t.* FROM t", "", None),
        (
            ["Read", "t", "a", "*"],
            "SELECT a + 1, id FROM t WHERE a IS NULL",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "SELECT a AS z FROM t WHERE z IS NULL",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "SELECT max(a), count(*) FROM t",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "SELECT t.a, count(*) FROM t GROUP BY a",
            "",
            None,
        ),
        (["Read", "t", "a", "v"], "SELECT * FROM v", "", None),
        (["Read", "v", "n", "*"], "SELECT * FROM v", "", None),
        (
            ["Read", "t", "a", "*"],
            "SELECT s.a FROM (SELECT * FROM t) AS s",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "WITH c AS (SELECT * FROM t) SELECT * FROM c",
            "",
            None,
        ),
        (
            ["Read", "t", "id", "*"],
            "SELECT rowid, * FROM t WHERE id = 1",
            "",
            None,
        ),
        (["Read", "t", "", "*"], "SELECT count(*) FROM t", "", None),
        (
            ["Read", "t", "a", "*"],
            "SELECT x FROM plain UNION SELECT a FROM t",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "SELECT p.x, t.a FROM plain AS p JOIN t ON t.id = p.x",
            "",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "UPDATE plain SET x = (SELECT a FROM t WHERE id = 1)",
            "SELECT * FROM plain",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "DELETE FROM t WHERE a = 10",
            "SELECT * FROM t",
            None,
        ),
        (
            ["Read", "t", "a", "*"],
            "INSERT INTO plain SELECT a, id FROM t",
            "SELECT * FROM plain",
            None,
        ),
        // SQLite returns the value all the same.
        (
            ["Read", "t", "a", "*"],
            "INSERT INTO t VALUES (3, 30, 'z') RETURNING a, b",
            "SELECT * FROM t",
            Some("a,b | Null,Text(\"z\")"),
        ),
        (
            ["Read", "t", "a", "*"],
            "CREATE TABLE copy AS SELECT a, b FROM t",
            "SELECT * FROM copy",
            None,
        ),
        // A trigger's program is not rewritten.
        (
            ["Read", "t", "a", "tr"],
            "UPDATE t SET a = 5 WHERE id = 1",
            "SELECT * FROM log",
            Some("23 access to t.a is prohibited"),
        ),
        (
            ["Insert", "log", "*", "*"],
            "UPDATE t SET a = 5 WHERE id = 1",
            "SELECT * FROM log",
            Some("23 not authorized"),
        ),
        (
            ["Insert", "plain", "*", "vi"],
            "INSERT INTO v VALUES (3, 4)",
            "SELECT * FROM plain",
            Some("23 not authorized"),
        ),
        (
            ["Insert", "plain", "*", "*"],
            "INSERT INTO plain VALUES (3, 4)",
            "SELECT * FROM plain",
            None,
        ),
        (
            ["Insert", "plain", "*", "*"],
            "INSERT INTO plain VALUES (3, 4) RETURNING x",
            "SELECT * FROM plain",
            None,
        ),
        (
            ["Update", "t", "a", "*"],
            "UPDATE t SET a = 5, b = 'q' WHERE id = 1",
            "SELECT * FROM t",
            None,
        ),
        (
            ["Update", "t", "a", "*"],
            "UPDATE t SET a = 5",
            "SELECT * FROM t, log",
            None,
        ),
        (
            ["Delete", "t", "*", "*"],
            "DELETE FROM t WHERE id = 1",
            "SELECT * FROM t",
            None,
        ),
        (
            ["Function", "*", "upper", "*"],
            "SELECT upper(b), b FROM t",
            "",
            None,
        ),
        (
            ["Function", "*", "upper", "*"],
            "SELECT id FROM t WHERE upper(b) = 'X' OR id = 2",
            "",
            None,
        ),
        (
            ["Function", "*", "count", "*"],
            "SELECT count(*), 1 FROM t",
            "",
            None,
        ),
        (
            ["Function", "*", "like", "*"],
            "SELECT b FROM t WHERE b LIKE 'x'",
            "",
            None,
        ),
        (
            ["Recursive", "*", "*", "*"],
            "WITH RECURSIVE c(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT n FROM c",
            "",
            None,
        ),
        (
            ["Pragma", "user_version", "*", "*"],
            "PRAGMA user_version = 3",
            "PRAGMA user_version",
            None,
        ),
        (
            ["Pragma", "table_info", "*", "*"],
            "SELECT name FROM pragma_table_info('t')",
            "",
            None,
        ),
        (["Transaction", "Begin", "*", "*"], "BEGIN", "", None),
        (["Savepoint", "Begin", "s", "*"], "SAVEPOINT s", "", None),
        (
            ["Attach", "*", "*", "*"],
            "ATTACH ':memory:' AS o",
            "SELECT name FROM pragma_database_list",
            None,
        ),
        (
            ["CreateTable", "n", "*", "*"],
            "CREATE TABLE n(a)",
            "SELECT * FROM n",
            None,
        ),
        (
            ["Insert", "sqlite_master", "*", "*"],
            "CREATE TABLE n(a)",
            "SELECT * FROM n",
            None,
        ),
        (
            ["CreateView", "n", "*", "*"],
            "CREATE VIEW n AS SELECT 1",
            "SELECT * FROM n",
            None,
        ),
        (
            ["CreateIndex", "n", "t", "*"],
            "CREATE INDEX n ON t(a)",
            "SELECT count(*) FROM sqlite_master WHERE name = 'n'",
            None,
        ),
        (
            ["CreateTrigger", "n", "t", "*"],
            "CREATE TRIGGER n AFTER DELETE ON t BEGIN SELECT 1; END",
            "SELECT count(*) FROM sqlite_master WHERE name = 'n'",
            None,
        ),
        (
            ["DropTable", "plain", "*", "*"],
            "DROP TABLE plain",
            "SELECT * FROM plain",
            None,
        ),
        (
            ["Delete", "plain", "*", "*"],
            "DROP TABLE plain",
            "SELECT * FROM plain",
            None,
        ),
        (
            ["DropView", "v", "*", "*"],
            "DROP VIEW v",
            "SELECT * FROM v",
            None,
        ),
        (
            ["AlterTable", "main", "plain", "*"],
            "ALTER TABLE plain RENAME TO q",
            "SELECT * FROM plain",
            None,
        ),
    ];

    /// For each statement its outcome and what the authorizer was asked, for
    /// each case the outcomes of refusing and of ignoring what it singles
    /// out, and the outcome beside an authorizer that panics.
    macro_rules! authorizer_scenario {
        ($m:ident) => {{
            use $m::Connection;
            use $m::hooks::{AuthAction, AuthContext, Authorization};

            /// The columns and rows of a statement, or its error.
            fn answer(conn: &Connection, sql: &str) -> String {
                let run = || -> $m::Result<String> {
                    let mut stmt = conn.prepare(sql)?;
                    let width = stmt.column_count();
                    let mut lines = vec![stmt.column_names().collect::<Vec<_>>().join(",")];
                    let mut rows = stmt.query([])?;
                    while let Some(row) = rows.next()? {
                        let values: Vec<String> = (0..width)
                            .map(|index| {
                                format!("{:?}", row.get::<_, $m::types::Value>(index).unwrap())
                            })
                            .collect();
                        lines.push(values.join(","));
                    }
                    Ok(lines.join(" | "))
                };
                run().unwrap_or_else(|error| match error {
                    // The one for an error with a place in the text.
                    $m::Error::SqlInputError { error, msg, .. } => {
                        format!("{} {msg}", error.extended_code)
                    }
                    error => {
                        let code = error.sqlite_error().map(|error| error.extended_code);
                        format!("{} {error}", code.unwrap_or_default())
                    }
                })
            }

            /// What is asked, without the statistics only rusqlite's build of
            /// SQLite takes. A table none of whose columns is used is named
            /// alone: SQLite says where from only for some, and names views
            /// and common table expressions too.
            fn described(context: &AuthContext<'_>) -> Option<String> {
                match context.action {
                    AuthAction::Read {
                        table_name,
                        column_name: "",
                    } => AUTHORIZER_TABLES
                        .contains(&table_name)
                        .then(|| format!("nothing of {table_name}")),
                    _ => {
                        let text = format!(
                            "{:?} in {:?} from {:?}",
                            context.action, context.database_name, context.accessor
                        );
                        (!text.contains("sqlite_stat4")).then_some(text)
                    }
                }
            }

            /// Whether `context` is what a case singles out.
            fn singled_out(case: [&str; 4], context: &AuthContext<'_>) -> bool {
                let [action, first, second, accessor] = case;
                let operation;
                let (name, names) = match context.action {
                    AuthAction::Select => ("Select", ["", ""]),
                    AuthAction::Recursive => ("Recursive", ["", ""]),
                    AuthAction::Read {
                        table_name,
                        column_name,
                    } => ("Read", [table_name, column_name]),
                    AuthAction::Insert { table_name } => ("Insert", [table_name, ""]),
                    AuthAction::Update {
                        table_name,
                        column_name,
                    } => ("Update", [table_name, column_name]),
                    AuthAction::Delete { table_name } => ("Delete", [table_name, ""]),
                    AuthAction::Function { function_name } => ("Function", ["", function_name]),
                    AuthAction::Pragma { pragma_name, .. } => ("Pragma", [pragma_name, ""]),
                    AuthAction::Transaction { operation: begins } => {
                        operation = format!("{begins:?}");
                        ("Transaction", [operation.as_str(), ""])
                    }
                    AuthAction::Savepoint {
                        operation: begins,
                        savepoint_name,
                    } => {
                        operation = format!("{begins:?}");
                        ("Savepoint", [operation.as_str(), savepoint_name])
                    }
                    AuthAction::Attach { filename } => ("Attach", [filename, ""]),
                    AuthAction::CreateTable { table_name } => ("CreateTable", [table_name, ""]),
                    AuthAction::CreateView { view_name } => ("CreateView", [view_name, ""]),
                    AuthAction::CreateIndex {
                        index_name,
                        table_name,
                    } => ("CreateIndex", [index_name, table_name]),
                    AuthAction::CreateTrigger {
                        trigger_name,
                        table_name,
                    } => ("CreateTrigger", [trigger_name, table_name]),
                    AuthAction::DropTable { table_name } => ("DropTable", [table_name, ""]),
                    AuthAction::DropView { view_name } => ("DropView", [view_name, ""]),
                    AuthAction::AlterTable {
                        database_name,
                        table_name,
                    } => ("AlterTable", [database_name, table_name]),
                    _ => return false,
                };
                let fits = |wanted: &str, name: &str| wanted == "*" || wanted == name;
                action == name
                    && fits(first, names[0])
                    && fits(second, names[1])
                    && fits(accessor, context.accessor.unwrap_or_default())
            }

            let mut conn = Connection::open_in_memory().unwrap();
            for sql in AUTHORIZER_SCHEMA {
                conn.execute_batch(sql).unwrap();
            }
            let asked: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>> = Arc::default();
            let listener = Arc::clone(&asked);
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                listener.lock().unwrap().extend(described(&context));
                Authorization::Allow
            }))
            .unwrap();
            let mut trace = Vec::new();
            for sql in AUTHORIZED_STATEMENTS {
                let outcome = answer(&conn, sql);
                let mut questions = std::mem::take(&mut *asked.lock().unwrap());
                if sql.starts_with("ANALYZE") {
                    // SQLite asks for this function only where it takes the
                    // statistics that `described` leaves out.
                    questions.retain(|question| !question.contains("function_name: \"count\""));
                }
                trace.push((outcome, questions));
            }

            // It is asked when a statement is prepared, not when it runs.
            let mut prepared = conn.prepare("SELECT max(id) FROM t").unwrap();
            assert!(!asked.lock().unwrap().is_empty());
            asked.lock().unwrap().clear();
            drop(prepared.query([]).unwrap());
            assert!(asked.lock().unwrap().is_empty());
            drop(prepared);
            conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
                .unwrap();
            conn.execute_batch("SELECT 1").unwrap();
            assert!(asked.lock().unwrap().is_empty());

            let mut answers = Vec::new();
            for &(case, sql, effect, _) in AUTHORIZER_CASES {
                answers.push([Authorization::Deny, Authorization::Ignore].map(|refusal| {
                    let mut conn = Connection::open_in_memory().unwrap();
                    conn.execute_batch(
                        "CREATE TABLE t(id INTEGER PRIMARY KEY, a, b TEXT);
                             CREATE TABLE plain(x, y);
                             CREATE TABLE log(msg);
                             CREATE VIEW v AS SELECT id, a AS n FROM t;
                             CREATE TRIGGER tr AFTER UPDATE OF a ON t
                             BEGIN INSERT INTO log VALUES (old.a || '>' || new.a); END;
                             CREATE TRIGGER vi INSTEAD OF INSERT ON v
                             BEGIN INSERT INTO plain VALUES (new.id, new.n); END;
                             INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y');
                             INSERT INTO plain VALUES (1, 2);",
                    )
                    .unwrap();
                    conn.authorizer(Some(move |context: AuthContext<'_>| {
                        if singled_out(case, &context) {
                            refusal
                        } else {
                            Authorization::Allow
                        }
                    }))
                    .unwrap();
                    let outcome = answer(&conn, sql);
                    conn.authorizer(None::<fn(AuthContext<'_>) -> Authorization>)
                        .unwrap();
                    let effect = if effect.is_empty() {
                        String::new()
                    } else {
                        answer(&conn, effect)
                    };
                    (outcome, effect, conn.is_autocommit())
                }));
            }

            // A callback that panics refuses.
            conn.authorizer(Some(|_: AuthContext<'_>| -> Authorization {
                std::panic::resume_unwind(Box::new("from an authorizer"))
            }))
            .unwrap();
            let panicked = answer(&conn, "SELECT 1");
            (trace, answers, panicked)
        }};
    }

    #[test]
    fn an_authorizer_is_asked_and_obeyed_as_rusqlites_is() {
        let (stock_trace, stock_answers, stock_panicked) = authorizer_scenario!(stock);
        let (trace, answers, panicked) = authorizer_scenario!(ours);
        let questions: usize = stock_trace.iter().map(|(_, asked)| asked.len()).sum();
        assert!(questions > 200, "SQLite asked only {questions} times");
        let mut differences = Vec::new();
        for (sql, (theirs, mine)) in AUTHORIZED_STATEMENTS
            .iter()
            .zip(stock_trace.iter().zip(&trace))
        {
            // The key of a WITHOUT ROWID table is the table. SQLite rebuilds it
            // like an index, the engine leaves it alone.
            let is_key = |question: &str| {
                sql.starts_with("REINDEX") && question.contains("\"sqlite_autoindex_u_1\"")
            };
            let unasked: Vec<_> = theirs
                .1
                .difference(&mine.1)
                .filter(|question| !is_key(question))
                .collect();
            let invented: Vec<_> = mine.1.difference(&theirs.1).collect();
            // SQLite runs statements of its own to alter a table.
            let alters = sql.starts_with("ALTER TABLE");
            // It asks as it resolves the names, so not about what comes after
            // an unknown one. The engine finds that one later.
            let refused = theirs.0.starts_with("1 no such column");
            if theirs.0 != mine.0
                || !(refused || invented.is_empty())
                || mine.1.is_empty() != theirs.1.is_empty()
                || !(alters || unasked.is_empty())
            {
                differences.push(format!(
                    "{sql}\n  SQLite: {}\n  here:   {}\n  not asked: {unasked:#?}\n  invented: {invented:#?}",
                    theirs.0, mine.0
                ));
            }
        }
        for (&(case, sql, _, stricter), (theirs, mine)) in AUTHORIZER_CASES
            .iter()
            .zip(stock_answers.iter().zip(&answers))
        {
            let [denied, ignored] = theirs;
            if denied != &mine[0] {
                differences.push(format!(
                    "{case:?} denied, {sql}\n  SQLite: {denied:?}\n  here:   {:?}",
                    mine[0]
                ));
            }
            if let Some(stricter) = stricter {
                assert_ne!(ignored.0, stricter, "{case:?} ignored, {sql}");
                // Refused, it has had no effect: that of a denied one.
                let refused = stricter.starts_with("23 ");
                let effect = if refused { &denied.1 } else { &ignored.1 };
                if mine[1].0 != stricter || &mine[1].1 != effect {
                    differences.push(format!(
                        "{case:?} ignored, {sql}\n  documented: {stricter}, {effect}\n  here: {:?}",
                        mine[1]
                    ));
                }
            } else if ignored != &mine[1] {
                differences.push(format!(
                    "{case:?} ignored, {sql}\n  SQLite: {ignored:?}\n  here:   {:?}",
                    mine[1]
                ));
            }
        }
        assert!(differences.is_empty(), "{}", differences.join("\n"));
        assert_eq!(panicked, stock_panicked);
        assert!(panicked.contains("not authorized"), "{panicked}");
    }

    /// Statements that [`AUTHORIZED_STATEMENTS`] has no place for: a plan is not
    /// that of SQLite, and SQLite asks about the queries its FTS5 runs.
    const ALLOWED_STATEMENTS: &[&str] = &[
        "EXPLAIN SELECT a FROM t WHERE id = 1",
        "EXPLAIN QUERY PLAN SELECT a FROM t WHERE id = 1",
        "EXPLAIN QUERY PLAN UPDATE t SET a = 3",
        "EXPLAIN SELECT nosuch FROM t",
        "EXPLAIN QUERY PLAN SELECT a FROM nosuch",
        "SELECT x, rowid FROM ft('one')",
        "SELECT q.x, rank FROM main.ft('one') AS q",
        "SELECT ft FROM ft WHERE ft MATCH 'one'",
        "SELECT highlight(ft, 0, '[', ']') FROM ft('one')",
        "SELECT highlight(q, 0, '[', ']') FROM ft('one') AS q",
        "SELECT * FROM nosuch('one')",
        "UPDATE t SET rowid = rowid + 100",
        "UPDATE log SET oid = 5",
        "DROP TRIGGER main.nosuch",
        "DROP TRIGGER nodb.nosuch",
        "DROP TRIGGER IF EXISTS main.nosuch",
        "DROP INDEX main.nosuch",
        "DROP INDEX main.sqlite_autoindex_p_1",
        "DROP INDEX temp.nosuch",
        "DROP VIEW main.nosuch",
        "DROP VIEW IF EXISTS main.nosuch",
        "DROP TABLE nodb.nosuch",
        "ALTER TABLE main.nosuch RENAME TO x",
        "CREATE INDEX main.i ON nosuch(a)",
        "CREATE INDEX nodb.i ON t(a)",
        "CREATE TABLE nodb.x(a)",
        "CREATE TRIGGER nodb.x AFTER INSERT ON t BEGIN SELECT 1; END",
        "VACUUM nodb",
    ];

    /// What an authorizer that allows everything is asked as each of
    /// [`ALLOWED_STATEMENTS`] is prepared, and the columns or the error. Then
    /// what it is asked about a REPLACE that was prepared before
    /// `PRAGMA recursive_triggers` let it fire DELETE triggers.
    macro_rules! allowing_authorizer_scenario {
        ($m:ident) => {{
            use $m::hooks::{AuthContext, Authorization};

            let mut conn = $m::Connection::open_in_memory().unwrap();
            conn.execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a);
                 CREATE TABLE p(k PRIMARY KEY);
                 CREATE TABLE log(msg);
                 CREATE TRIGGER gone AFTER DELETE ON t
                 BEGIN INSERT INTO log VALUES (old.a); END;
                 CREATE TEMP TABLE tt(z);
                 CREATE VIRTUAL TABLE ft USING fts5(x, y);
                 INSERT INTO ft VALUES ('one two', 'three');
                 INSERT INTO t VALUES (1, 10);",
            )
            .unwrap();
            let asked: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>> = Arc::default();
            let listener = Arc::clone(&asked);
            conn.authorizer(Some(move |context: AuthContext<'_>| {
                listener.lock().unwrap().insert(format!(
                    "{:?} in {:?} from {:?}",
                    context.action, context.database_name, context.accessor
                ));
                Authorization::Allow
            }))
            .unwrap();
            let questions = || std::mem::take(&mut *asked.lock().unwrap());
            let mut trace = Vec::new();
            for sql in ALLOWED_STATEMENTS {
                let outcome = match conn.prepare(sql) {
                    Ok(stmt) => stmt.column_names().collect::<Vec<_>>().join(","),
                    Err($m::Error::SqlInputError { error, msg, .. }) => {
                        format!("{} {msg}", error.extended_code)
                    }
                    Err(error) => {
                        let code = error.sqlite_error().map(|error| error.extended_code);
                        format!("{} {error}", code.unwrap_or_default())
                    }
                };
                trace.push((outcome, questions()));
            }
            let mut replace = conn.prepare("REPLACE INTO t VALUES (1, 11)").unwrap();
            replace.execute([]).unwrap();
            conn.execute_batch("PRAGMA recursive_triggers = ON")
                .unwrap();
            questions();
            replace.execute([]).unwrap();
            trace.push((String::new(), questions()));
            let logged: String = conn
                .query_row("SELECT group_concat(msg) FROM log", [], |row| row.get(0))
                .unwrap();
            trace.push((logged, std::collections::BTreeSet::new()));
            trace
        }};
    }

    #[test]
    fn an_authorizer_that_allows_everything_changes_no_answer() {
        let theirs = allowing_authorizer_scenario!(stock);
        let mine = allowing_authorizer_scenario!(ours);
        assert_eq!(theirs.last().unwrap().0, "11");
        // The held REPLACE is asked about again, with the trigger it now fires.
        let fired = theirs[theirs.len() - 2].1.iter();
        assert!(
            fired
                .filter(|question| question.contains("Some(\"gone\")"))
                .count()
                > 0,
            "{theirs:#?}"
        );
        let names = ALLOWED_STATEMENTS.iter().copied();
        let names = names.chain(["the held REPLACE", "the log"]);
        let differences: Vec<String> = names
            .zip(theirs.iter().zip(&mine))
            .filter(|(_, (theirs, mine))| theirs != mine)
            .map(|(sql, (theirs, mine))| format!("{sql}\n  SQLite: {theirs:#?}\n  here: {mine:#?}"))
            .collect();
        assert!(differences.is_empty(), "{}", differences.join("\n"));
    }

    /// `EXPLAIN` is prepared like a query: its columns are known, what is wrong
    /// with the explained statement is reported, and a prepared one follows
    /// the schema.
    #[test]
    fn an_explain_is_prepared_as_rusqlite_does_it() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, a)")
                    .unwrap();
                let mut plan = conn
                    .prepare("EXPLAIN QUERY PLAN SELECT id FROM t WHERE a = ?1")
                    .unwrap();
                let mut lines = vec![plan.column_names().collect::<Vec<_>>().join(",")];
                let mut detail = || {
                    plan.query_row([1], |row| row.get::<_, String>("detail"))
                        .unwrap()
                };
                lines.push(detail());
                conn.execute_batch("CREATE INDEX ia ON t(a)").unwrap();
                lines.push(detail());
                let program = conn.prepare("EXPLAIN DELETE FROM t").unwrap();
                lines.push(program.column_names().collect::<Vec<_>>().join(","));
                for wrong in ["SELECT nosuch FROM t", "INSERT INTO nosuch VALUES (1)"] {
                    let error = conn.prepare(&format!("EXPLAIN {wrong}")).unwrap_err();
                    lines.push(match error {
                        $m::Error::SqlInputError { msg, .. } => msg,
                        error => error.to_string(),
                    });
                }
                lines
            }};
        }
        assert_eq!(scenario!(ours), scenario!(stock));
    }

    /// A transaction's state is what rusqlite says it is, once it has read.
    #[test]
    fn transaction_states_are_rusqlites() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "ATTACH ':memory:' AS side;
                     CREATE TABLE t(a); INSERT INTO t VALUES (1), (2);
                     CREATE TABLE side.u(a); INSERT INTO u VALUES (3);",
                )
                .unwrap();
                let states = || {
                    let of = |name| match conn.transaction_state(name) {
                        Ok(state) => format!("{state:?}"),
                        Err(error) => error.to_string(),
                    };
                    [Some("main"), Some("SIDE"), Some("nosuch"), None].map(of)
                };
                // An attached database joins the transaction here with the
                // first write to it, in SQLite already with a read or with
                // BEGIN IMMEDIATE (bd-atttx).
                let but_side = || {
                    let [main, _, nosuch, farthest] = states();
                    [main, String::new(), nosuch, farthest]
                };
                let run = |sql: &str| conn.execute_batch(sql).unwrap();
                let read = |sql: &str| {
                    conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap();
                };
                let mut trace = vec![states()];
                run("BEGIN");
                read("SELECT a FROM t");
                trace.push(states());
                read("SELECT a FROM side.u");
                trace.push(but_side());
                run("INSERT INTO side.u VALUES (4)");
                trace.push(states());
                run("INSERT INTO t VALUES (3)");
                trace.push(states());
                run("ROLLBACK");
                trace.push(states());
                run("BEGIN IMMEDIATE");
                trace.push(but_side());
                run("COMMIT");
                run("DELETE FROM t WHERE a = 1");
                trace.push(states());
                trace
            }};
        }
        assert_eq!(scenario!(ours), scenario!(stock));
    }

    /// The value of a result, or the message alone of its error.
    macro_rules! told {
        ($m:ident, $result:expr) => {
            match $result {
                Ok(value) => format!("{value:?}"),
                Err($m::Error::SqlInputError { msg, .. }) => format!("error: {msg}"),
                Err(error) => format!("error: {error}"),
            }
        };
    }

    /// Compare what a scenario told about both, and report every difference.
    fn assert_same_trace(mine: &[String], theirs: &[String]) {
        assert_eq!(mine.len(), theirs.len(), "{mine:#?}\n{theirs:#?}");
        let differences: Vec<String> = theirs
            .iter()
            .zip(mine)
            .filter(|(theirs, mine)| theirs != mine)
            .map(|(theirs, mine)| format!("SQLite: {theirs}\nhere:   {mine}"))
            .collect();
        assert!(differences.is_empty(), "{}", differences.join("\n\n"));
    }

    /// Statements with a name that names nothing, or more than one thing, and
    /// a few that SQLite prepares all the same. A name in a view's text, an
    /// unknown target of a change and an unknown table have no place.
    const UNKNOWN_NAMES: &[&str] = &[
        "SELECT nosuch",
        "SELECT nosuch;",
        "SELECT 1, x.nosuch",
        "  SELECT 1 + nosuch",
        "SELECT 1 OR nosuch",
        "SELECT CASE WHEN 1 OR nosuch THEN 1 END",
        "SELECT 1 WHERE nosuch = 1",
        "SELECT 1 AS k WHERE nosuch = k",
        "SELECT 1 LIMIT nosuch",
        "SELECT 1 LIMIT 1 OFFSET nosuch",
        "SELECT 1 AS k ORDER BY k + nosuch",
        "SELECT 1 GROUP BY nosuch",
        "SELECT 1 AS k GROUP BY k HAVING nosuch",
        "SELECT max(nosuch)",
        "SELECT max(1) FILTER (WHERE nosuch)",
        "SELECT sum(1) OVER (ORDER BY nosuch)",
        "VALUES (nosuch)",
        "VALUES (1, 2), (3, nosuch)",
        "SELECT (SELECT 1 WHERE nosuch)",
        "SELECT EXISTS (SELECT nosuch)",
        "SELECT 1 UNION SELECT nosuch",
        "SELECT nosuch UNION SELECT 1",
        "WITH q AS (SELECT nosuch) SELECT * FROM q",
        "SELECT * FROM (SELECT 1 AS k) WHERE nosuch",
        "SELECT a, (SELECT nosuch) FROM t",
        "SELECT nosuch, nosuch FROM t",
        "SELECT a, nosuch FROM t WHERE nosuch = 1",
        "SELECT a FROM t WHERE nosuch = 1 ORDER BY nosuch",
        "SELECT a FROM t GROUP BY nosuch",
        "SELECT count(*) FROM t HAVING nosuch",
        "SELECT main.t.nosuch FROM t",
        "SELECT T.NoSuch FROM t",
        "SELECT nosuch.a, nosuch FROM t",
        "SELECT a FROM t WHERE [nosuch] = 1",
        "SELECT a FROM t WHERE \"nosuch\" = 1",
        "SELECT \"nosuch\", nosuch",
        "SELECT 'é', nosuch FROM t",
        "SELECT a FROM t WHERE a IN (SELECT c, nosuch FROM s)",
        "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM s WHERE c = nosuch)",
        "/* first */ SELECT -- nosuch\n nosuch FROM t",
        "EXPLAIN SELECT nosuch",
        "SELECT nosuch FROM good",
        "SELECT * FROM plain",
        "SELECT * FROM frommed",
        "SELECT * FROM vals",
        "SELECT * FROM nested",
        "SELECT * FROM missing",
        "SELECT t.* FROM s",
        "SELECT a FROM t AS x JOIN t AS y",
        "SELECT x.b, b FROM t AS x JOIN t AS y",
        "SELECT t.a FROM t JOIN s ON t.a = s.a WHERE a = 1",
        "SELECT INVALID_FUNCTION;",
        "SELECT nosuch('x')",
        "SELECT a FROM t WHERE nosuch(a)",
        "SELECT abs(a, b, 1) FROM t",
        "SELECT max(max(a)) FROM t",
        "SELECT a FROM t WHERE max(a)",
        "INSERT INTO t VALUES (1, nosuch)",
        "INSERT INTO t SELECT 1, nosuch",
        "INSERT INTO t(a, nosuch) VALUES (1, 2)",
        "INSERT INTO t VALUES (1, 2) RETURNING nosuch",
        "UPDATE t SET a = nosuch",
        "UPDATE t SET a = (SELECT nosuch)",
        "UPDATE t SET nosuch = 1 WHERE a = 1",
        "UPDATE t SET a = 1 WHERE nosuch",
        "UPDATE t SET a = nosuch(a) WHERE b = 2",
        "UPDATE missing SET a = 1",
        "UPDATE t SET a = 1 WHERE b = 2 RETURNING nosuch",
        "UPDATE t SET a = nosuch FROM s WHERE t.a = s.a",
        "UPDATE t SET a = a FROM s WHERE t.a = s.a",
        "DELETE FROM t WHERE nosuch",
        "DELETE FROM t WHERE a = (SELECT nosuch)",
        "CREATE INDEX i ON t(nosuch)",
        "CREATE INDEX i ON t(a) WHERE nosuch > 0",
        "CREATE TABLE n(a, CHECK (nosuch > 0))",
        "CREATE TABLE n(a, b AS (nosuch))",
        "CREATE TABLE made AS SELECT nosuch",
    ];

    /// What preparing `$sql` says of a name, and the place it gives.
    macro_rules! told_of_name {
        ($m:ident, $conn:expr, $sql:expr) => {{
            let sql: &str = $sql;
            let outcome = match $conn.prepare(sql) {
                Ok(_) => "prepared".to_owned(),
                Err($m::Error::SqlInputError {
                    error, msg, offset, ..
                }) => format!("{} {msg} at {offset}", error.extended_code),
                Err(error) => format!("{error} without a place"),
            };
            format!("{sql}: {outcome}")
        }};
    }

    /// An error about a name says where the name stands.
    #[test]
    fn unknown_names_have_their_place_as_in_rusqlite() {
        macro_rules! connection {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(a, b);
                     CREATE TABLE s(a, c);
                     CREATE VIEW good AS SELECT a FROM t;
                     CREATE VIEW plain AS SELECT nosuch;
                     CREATE VIEW frommed AS SELECT nosuch FROM t;
                     CREATE VIEW vals AS VALUES (nosuch);
                     CREATE VIEW nested AS SELECT (SELECT nosuch) FROM t;",
                )
                .unwrap();
                conn
            }};
        }
        let stock_conn = connection!(stock);
        let our_conn = connection!(ours);
        let mut theirs = Vec::new();
        let mut mine = Vec::new();
        for sql in UNKNOWN_NAMES {
            theirs.push(told_of_name!(stock, stock_conn, sql));
            mine.push(told_of_name!(ours, our_conn, sql));
        }
        assert!(theirs.contains(&"SELECT nosuch: 1 no such column: nosuch at 7".to_owned()));
        assert_same_trace(&mine, &theirs);

        // SQLite forgets the place of a name in an ON clause.
        let joined = "SELECT x.a FROM t AS x JOIN t AS y ON x.a = y.nosuch";
        let message = format!("{joined}: 1 no such column: y.nosuch");
        assert_eq!(
            told_of_name!(stock, stock_conn, joined),
            format!("{joined}: no such column: y.nosuch without a place")
        );
        assert_eq!(
            told_of_name!(ours, our_conn, joined),
            format!("{message} at {}", joined.find("y.nosuch").unwrap())
        );
        // It drops this name with the AND, before it looks for it.
        let dropped = "SELECT nosuch AND 0";
        assert_eq!(
            told_of_name!(stock, stock_conn, dropped),
            format!("{dropped}: prepared")
        );
        assert_eq!(
            told_of_name!(ours, our_conn, dropped),
            format!("{dropped}: 1 no such column: nosuch at 7")
        );
        // An INSERT from a table resolves its names here when it runs.
        let copied = "INSERT INTO t SELECT c, nosuch FROM s";
        assert_eq!(
            told_of_name!(stock, stock_conn, copied),
            format!("{copied}: 1 no such column: nosuch at 24")
        );
        assert_eq!(
            our_conn.execute(copied, []).unwrap_err().to_string(),
            "no such column: nosuch"
        );
    }

    /// Rows as `FallibleStreamingIterator` lends them.
    #[test]
    fn rows_stream_as_rusqlites_do() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::fallible_streaming_iterator::FallibleStreamingIterator as _;
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1), (2), (3), (4)")
                    .unwrap();
                let value = |row: Option<&$m::Row<'_>>| row.map(|row| row.get_unwrap::<_, i64>(0));
                let mut trace = Vec::new();
                let mut stmt = conn.prepare("SELECT a FROM t ORDER BY a").unwrap();
                let mut rows = stmt.query([]).unwrap();
                trace.push(format!("{:?}", value(rows.get())));
                rows.advance().unwrap();
                trace.push(format!("{:?} {:?}", value(rows.get()), value(rows.get())));
                trace.push(format!("{:?}", value(rows.nth(1).unwrap())));
                rows.advance().unwrap();
                rows.advance().unwrap();
                trace.push(format!("{:?}", value(rows.get())));
                drop(rows);
                trace.push(told!($m, stmt.query([]).unwrap().count()));
                let even = stmt
                    .query([])
                    .unwrap()
                    .filter(|row| row.get_unwrap::<_, i64>(0) % 2 == 0);
                trace.push(told!($m, even.count()));
                // The third row's value has no absolute value.
                let sql = "SELECT abs(a - 9223372036854775807 - 4) FROM t";
                let mut stmt = conn.prepare(sql).unwrap();
                trace.push(told!($m, stmt.query([]).unwrap().count()));
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(
            theirs,
            [
                "None",
                "Some(1) Some(1)",
                "Some(3)",
                "None",
                "4",
                "2",
                "error: integer overflow"
            ]
        );
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// `open` reads `file:` names, and so does an ATTACH of the connection.
    #[test]
    fn a_plain_open_reads_uris_as_rusqlites_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                let dir = tempfile::tempdir().unwrap();
                let file = temp_path(&dir, "with space.db");
                let uri = |query: &str| format!("file:{}{query}", file.replace(' ', "%20"));
                let exists = || std::path::Path::new(&file).exists();
                let mut trace = Vec::new();
                let missing = $m::Connection::open(uri("?mode=rw"));
                let code = missing.err().and_then(|error| error.sqlite_error_code());
                trace.push(format!("{code:?}, there: {}", exists()));
                let conn = $m::Connection::open(uri("")).unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1)")
                    .unwrap();
                conn.close().unwrap();
                trace.push(format!("there: {}", exists()));
                let reader = $m::Connection::open(uri("?mode=ro")).unwrap();
                let memory = $m::Connection::open_in_memory().unwrap();
                memory
                    .execute("ATTACH ?1 AS other", [uri("?mode=ro")])
                    .unwrap();
                for (conn, table) in [(&reader, "main.t"), (&memory, "other.t")] {
                    let insert = format!("INSERT INTO {table} VALUES (2)");
                    trace.push(told!($m, conn.execute(&insert, [])));
                    let count = format!("SELECT count(*) FROM {table}");
                    trace.push(told!(
                        $m,
                        conn.query_row(&count, [], |row| row.get::<_, i64>(0))
                    ));
                }
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(theirs[0], "Some(CannotOpen), there: false");
        assert_eq!(theirs[2], "error: attempt to write a readonly database");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// What `execute` answers for a statement with columns, by itself and as a
    /// prepared one that runs a second time, and what has changed then.
    #[test]
    fn execute_refuses_rows_as_rusqlite_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(a INTEGER PRIMARY KEY, b);
                     INSERT INTO t VALUES (1, 'x'), (2, 'y')",
                )
                .unwrap();
                let mut trace = Vec::new();
                for sql in [
                    "SELECT 1",
                    "SELECT a FROM t WHERE a = 1",
                    "SELECT a FROM t WHERE a = 9",
                    "SELECT count(*) FROM t WHERE a = 9",
                    "VALUES (1), (2)",
                    "EXPLAIN SELECT 1",
                    "PRAGMA user_version",
                    "PRAGMA user_version = 3",
                    "PRAGMA table_info(nosuch)",
                    "INSERT INTO t VALUES (3, 'z') RETURNING a",
                    "UPDATE t SET b = 'v' WHERE a = 9 RETURNING a",
                    "UPDATE t SET b = 'w' WHERE a > 1 RETURNING a",
                    "SELECT a FROM t WHERE a = 9",
                    "DELETE FROM t WHERE a = 2 RETURNING b",
                    "DELETE FROM t WHERE a = 1",
                ] {
                    let direct = told!($m, conn.execute(sql, []));
                    let prepared = conn.prepare(sql).and_then(|mut stmt| stmt.execute([]));
                    trace.push(format!("{sql}: {direct}, {}", told!($m, prepared)));
                }
                let mut insert = conn
                    .prepare("INSERT INTO t VALUES (?1, 'q') RETURNING a")
                    .unwrap();
                trace.push(told!($m, insert.insert([8])));
                trace.push(told!(
                    $m,
                    conn.query_one(
                        "SELECT group_concat(a || b) FROM (SELECT * FROM t ORDER BY a)",
                        [],
                        |row| row.get::<_, String>(0)
                    )
                ));
                trace
            }};
        }
        let theirs = scenario!(stock);
        let refused = Error::ExecuteReturnedResults.to_string();
        assert_eq!(
            theirs.iter().filter(|line| line.contains(&refused)).count(),
            10,
            "{theirs:#?}"
        );
        assert_eq!(theirs.last().unwrap(), "\"3w,8q\"");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// A query for one row, and whether a query is still running.
    #[test]
    fn one_row_queries_and_busy_connections_are_rusqlites() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1), (2), (3)")
                    .unwrap();
                let mut trace = Vec::new();
                for (sql, least) in [
                    ("SELECT a FROM t WHERE a > ?1", 3),
                    ("SELECT a FROM t WHERE a > ?1", 2),
                    ("SELECT a FROM t WHERE a > ?1", 0),
                    ("SELECT nosuch FROM t WHERE a > ?1", 0),
                    ("SELECT a FROM t", 0),
                ] {
                    let value = |row: &$m::Row<'_>| row.get::<_, i64>(0);
                    let one = told!($m, conn.query_one(sql, [least], value));
                    let first = told!($m, conn.query_row(sql, [least], value));
                    trace.push(format!("{sql} {least}: {one}, {first}"));
                }
                for (schema, name) in [
                    (None, "user_version"),
                    (Some("main"), "table_list"),
                    (None, "user_version; SELECT 1"),
                    (Some("main"), "nosuch"),
                ] {
                    let read = conn.pragma_query_one::<$m::types::Value>(schema, name);
                    trace.push(format!("{name}: {}", told!($m, read)));
                }
                let mut stmt = conn.prepare("SELECT a FROM t").unwrap();
                let mut busy = vec![conn.is_busy()];
                let mut rows = stmt.query([]).unwrap();
                busy.push(conn.is_busy());
                while rows.next().unwrap().is_some() {
                    busy.push(conn.is_busy());
                }
                busy.push(conn.is_busy());
                drop(rows);
                let mut rows = stmt.query([]).unwrap();
                rows.next().unwrap();
                busy.push(conn.is_busy());
                drop(rows);
                busy.push(conn.is_busy());
                trace.push(format!("{busy:?}"));
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(
            theirs.last().unwrap(),
            "[false, false, true, true, true, false, true, false]"
        );
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// Where the columns of a statement come from, and what is known of the
    /// columns and tables of a connection.
    #[test]
    fn what_is_known_of_columns_and_tables_is_rusqlites() {
        macro_rules! scenario {
            ($m:ident) => {{
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "ATTACH ':memory:' AS side;
                     CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT,
                        name VARCHAR(40) NOT NULL COLLATE NOCASE, note, g AS (id + 1));
                     CREATE VIEW v AS SELECT name AS n, id + 1 AS next FROM t;
                     CREATE TRIGGER into_v INSTEAD OF INSERT ON v
                     BEGIN INSERT INTO t(name) VALUES (new.n); END;
                     CREATE TABLE side.w(k TEXT PRIMARY KEY, x DECIMAL(10, 2)) WITHOUT ROWID;
                     CREATE TEMP TABLE own(a BLOB);",
                )
                .unwrap();
                let mut trace = Vec::new();
                for sql in [
                    "SELECT *, id + 1, t.name AS other FROM t",
                    "SELECT * FROM v",
                    "SELECT x, k FROM side.w AS alias",
                    "SELECT a, rowid FROM own",
                    "SELECT *, 1 FROM sqlite_master",
                    "SELECT max(name), (SELECT name FROM t) FROM t",
                    "INSERT INTO t(name) VALUES ('a') RETURNING id, name, 2",
                    "INSERT INTO v(n) VALUES ('a') RETURNING *, N AS other, n || 1",
                    "PRAGMA table_info(t)",
                    "CREATE TABLE other(a)",
                ] {
                    let stmt = conn.prepare(sql).unwrap();
                    for column in stmt.columns() {
                        let told = (column.name(), column.decl_type());
                        trace.push(format!("{sql}: {told:?}"));
                    }
                    for column in stmt.columns_with_metadata() {
                        let told = (
                            column.name(),
                            column.database_name(),
                            column.table_name(),
                            column.origin_name(),
                        );
                        trace.push(format!("{sql}: {told:?}"));
                    }
                    for column in 0..=stmt.column_count() {
                        let told = stmt.column_metadata(column);
                        trace.push(format!("{sql}: {column}: {told:?}"));
                    }
                }
                for (database, table) in [
                    (None, "T"),
                    (Some("main"), "t"),
                    (Some("side"), "t"),
                    (None, "w"),
                    (None, "v"),
                    (Some("TEMP"), "own"),
                    (Some("main"), "own"),
                    (None, "nosuch"),
                    (Some("nosuch"), "t"),
                    (None, "sqlite_master"),
                    (Some("temp"), "sqlite_master"),
                ] {
                    let known = conn.table_exists(database, table);
                    trace.push(format!("{database:?} {table}: {known:?}"));
                    for column in ["ID", "name", "x", "k", "rowid", "a", "g", "type", "nosuch"] {
                        let known = conn.column_exists(database, table, column);
                        let told = conn.column_metadata(database, table, column);
                        trace.push(format!("{database:?} {table} {column}: {known:?} {told:?}"));
                    }
                }
                trace
            }};
        }
        let theirs = scenario!(stock);
        for told in [
            "SELECT * FROM v: (\"n\", Some(\"main\"), Some(\"t\"), Some(\"name\"))",
            // What a change of a view returns comes from the view itself.
            "INSERT INTO v(n) VALUES ('a') RETURNING *, N AS other, n || 1: \
             (\"n\", Some(\"main\"), Some(\"v\"), Some(\"n\"))",
            "None T: Ok(true)",
            "Some(\"side\") t: Ok(false)",
        ] {
            assert!(
                theirs.iter().any(|line| line == told),
                "{told}\n{theirs:#?}"
            );
        }
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// The names of the databases and whether they can be written.
    #[test]
    fn database_names_and_access_are_rusqlites() {
        macro_rules! scenario {
            ($m:ident, $path:expr) => {{
                let path = $path;
                $m::Connection::open(&path)
                    .unwrap()
                    .execute_batch("CREATE TABLE t(a)")
                    .unwrap();
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(&format!(
                    "ATTACH 'file:{path}?mode=ro' AS Shut; ATTACH ':memory:' AS side;
                     CREATE TEMP TABLE own(a);"
                ))
                .unwrap();
                let mut trace = Vec::new();
                for index in 0..5 {
                    trace.push(format!("{index}: {}", told!($m, conn.db_name(index))));
                }
                for name in ["main", "temp", "shut", "SIDE", "nosuch", ""] {
                    trace.push(format!("{name}: {}", told!($m, conn.is_readonly(name))));
                }
                let read_only = $m::OpenFlags::SQLITE_OPEN_READ_ONLY;
                let shut = $m::Connection::open_with_flags(&path, read_only).unwrap();
                trace.push(told!($m, shut.is_readonly("main")));
                trace.push(told!($m, shut.execute_batch("INSERT INTO t VALUES (1)")));
                trace.push(format!("{:?}", conn.path()));
                trace.push(format!("{}", shut.path() == Some(path.as_str())));
                trace
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, temp_path(&dir, "stock.db"));
        assert_eq!(theirs[2], "2: \"Shut\"");
        assert_eq!(theirs[7], "shut: true");
        assert_same_trace(&scenario!(ours, temp_path(&dir, "ours.db")), &theirs);
    }

    /// What a statement tells of itself: its text with the values in it, what
    /// kind it is, and how often it ran.
    #[test]
    fn what_a_statement_tells_of_itself_is_rusqlites() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::StatementStatus::{RePrepare, Run};
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1)")
                    .unwrap();
                let mut trace = Vec::new();
                {
                    let mut stmt = conn
                        .prepare(" SELECT ?1, :b, '?', ?3 /* ?1 */, @d, ?, ?1 FROM t;  -- ?1")
                        .unwrap();
                    trace.push(format!("{:?}", stmt.expanded_sql()));
                    stmt.raw_bind_parameter(1, 7).unwrap();
                    stmt.raw_bind_parameter(":b", "it's").unwrap();
                    stmt.raw_bind_parameter(3, 1.5).unwrap();
                    stmt.raw_bind_parameter(4, [0_u8, 255].as_slice()).unwrap();
                    stmt.raw_bind_parameter(5, "").unwrap();
                    trace.push(format!("{:?}", stmt.expanded_sql()));
                    for value in [0.1 + 0.2, 1e300, 1e-7, 100.0, -0.0] {
                        stmt.raw_bind_parameter(1, value).unwrap();
                        trace.push(format!("{:?}", stmt.expanded_sql()));
                    }
                    stmt.clear_bindings();
                    trace.push(format!("{:?}", stmt.expanded_sql()));
                }
                for sql in [
                    "SELECT 1",
                    "WITH c AS (SELECT 1) SELECT * FROM c",
                    "INSERT INTO t VALUES (2)",
                    "DELETE FROM t RETURNING a",
                    "BEGIN",
                    "BEGIN IMMEDIATE",
                    "COMMIT",
                    "ROLLBACK",
                    "SAVEPOINT s",
                    "RELEASE s",
                    "ATTACH ':memory:' AS x",
                    "DETACH x",
                    "PRAGMA user_version",
                    "PRAGMA user_version = 3",
                    "PRAGMA journal_mode",
                    "PRAGMA cache_size = 100",
                    "EXPLAIN SELECT 1",
                    "EXPLAIN QUERY PLAN SELECT 1",
                    "EXPLAIN DELETE FROM t",
                    "CREATE TABLE other(a)",
                    "CREATE TABLE IF NOT EXISTS t(a)",
                    "DROP TABLE IF EXISTS nosuch",
                    "ANALYZE",
                    "VACUUM",
                    "",
                    " -- nothing",
                ] {
                    let stmt = conn.prepare(sql).unwrap();
                    let told = (stmt.readonly(), stmt.is_explain(), stmt.expanded_sql());
                    trace.push(format!("{sql}: {told:?}"));
                }
                let mut stmt = conn.prepare("SELECT count(*) FROM t WHERE a > ?1").unwrap();
                let shown = format!("{stmt:?}").contains("SELECT count(*) FROM t WHERE a > ?1");
                trace.push(format!("shown with its text: {shown}"));
                let mut run = || {
                    stmt.query_row([0], |_| Ok(())).unwrap();
                    (stmt.get_status(Run), stmt.get_status(RePrepare))
                };
                trace.push(format!("{:?}, {:?}", run(), run()));
                conn.execute_batch("ALTER TABLE t ADD COLUMN b").unwrap();
                let (_, prepared_again) = run();
                trace.push(format!("{prepared_again}"));
                stmt.reset_status(Run);
                let told = (stmt.reset_status(RePrepare), stmt.get_status(RePrepare));
                trace.push(format!("{told:?}"));
                stmt.query_row([0], |_| Ok(())).unwrap();
                trace.push(format!("{}", stmt.reset_status(Run)));
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(
            theirs[1],
            "Some(\" SELECT 7, 'it''s', '?', 1.5 /* ?1 */, x'00ff', '', 7 FROM t;\")"
        );
        assert!(theirs.iter().any(|line| line == "(1, 0)"), "{theirs:#?}");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// The limits that the engine follows, and a refused value for one.
    #[test]
    fn limits_are_kept_as_rusqlite_keeps_them() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::limits::Limit;
                let conn = $m::Connection::open_in_memory().unwrap();
                let mut trace = Vec::new();
                let read = |sql: &str, text: &str| {
                    told!(
                        $m,
                        conn.query_row(sql, [text], |row| row.get::<_, String>(0))
                    )
                };
                conn.set_limit(Limit::SQLITE_LIMIT_VARIABLE_NUMBER, 5)
                    .unwrap();
                trace.push(told!(
                    $m,
                    conn.set_limit(Limit::SQLITE_LIMIT_VARIABLE_NUMBER, 3)
                ));
                for sql in ["SELECT ?1, ?2, ?3", "SELECT ?4", "SELECT ?, ?, ?, ?"] {
                    let prepared = conn.prepare(sql).map(|stmt| stmt.parameter_count());
                    trace.push(format!("{sql}: {}", told!($m, prepared)));
                }
                conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 40).unwrap();
                trace.push(read("SELECT ?1", &"x".repeat(40)));
                trace.push(read("SELECT ?1", &"x".repeat(41)));
                trace.push(told!($m, conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, 1)));
                trace.push(told!($m, conn.limit(Limit::SQLITE_LIMIT_LENGTH)));
                trace.push(told!($m, conn.set_limit(Limit::SQLITE_LIMIT_LENGTH, -1)));
                trace.push(told!($m, conn.limit(Limit::SQLITE_LIMIT_LENGTH)));
                conn.set_limit(Limit::SQLITE_LIMIT_SQL_LENGTH, 20).unwrap();
                trace.push(read("SELECT ?1 || 'abcde'", "x"));
                trace.push(read("SELECT ?1 || 'abcdef'", "x"));
                trace.push(told!($m, conn.execute_batch("SELECT 1; SELECT 2222")));
                trace.push(told!($m, conn.limit(Limit::SQLITE_LIMIT_SQL_LENGTH)));
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert!(theirs[5].starts_with("error: "), "{theirs:#?}");
        assert_eq!(theirs[7], "30");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// The switches of a connection, and what those do that change something.
    #[test]
    fn switches_of_a_connection_are_rusqlites() {
        macro_rules! scenario {
            ($m:ident, $path:expr) => {{
                use $m::config::DbConfig;
                let path = $path;
                let mut trace = Vec::new();
                let conn = $m::Connection::open(&path).unwrap();
                // rusqlite's own build of SQLite starts with foreign keys on.
                conn.execute_batch("PRAGMA foreign_keys = OFF").unwrap();
                for switch in [
                    DbConfig::SQLITE_DBCONFIG_ENABLE_FKEY,
                    DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE,
                    DbConfig::SQLITE_DBCONFIG_WRITABLE_SCHEMA,
                    DbConfig::SQLITE_DBCONFIG_LEGACY_ALTER_TABLE,
                    DbConfig::SQLITE_DBCONFIG_DQS_DML,
                    DbConfig::SQLITE_DBCONFIG_DQS_DDL,
                    DbConfig::SQLITE_DBCONFIG_TRUSTED_SCHEMA,
                    DbConfig::SQLITE_DBCONFIG_REVERSE_SCANORDER,
                ] {
                    let first = conn.db_config(switch).unwrap();
                    let mut states = vec![first];
                    for wanted in [true, false, first] {
                        states.push(conn.set_db_config(switch, wanted).unwrap());
                        states.push(conn.db_config(switch).unwrap());
                    }
                    trace.push(format!("{switch:?}: {states:?}"));
                }
                let word = "SELECT \"word\"";
                let read = || conn.query_row(word, [], |row| row.get::<_, String>(0));
                trace.push(told!($m, read()));
                conn.set_db_config(DbConfig::SQLITE_DBCONFIG_DQS_DML, false)
                    .unwrap();
                trace.push(told!($m, read()));
                let leaves_a_wal = |keep: bool| {
                    let conn = $m::Connection::open(&path).unwrap();
                    conn.execute_batch(
                        "PRAGMA journal_mode = WAL; CREATE TABLE IF NOT EXISTS t(a);
                         INSERT INTO t VALUES (1);",
                    )
                    .unwrap();
                    conn.set_db_config(DbConfig::SQLITE_DBCONFIG_NO_CKPT_ON_CLOSE, keep)
                        .unwrap();
                    conn.close().unwrap();
                    Path::new(&format!("{path}-wal")).exists()
                };
                drop(conn);
                trace.push(format!("{} {}", leaves_a_wal(true), leaves_a_wal(false)));
                trace
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, temp_path(&dir, "stock.db"));
        assert_eq!(theirs.last().unwrap(), "true false");
        assert!(
            theirs[9].starts_with("error: no such column"),
            "{theirs:#?}"
        );
        assert_same_trace(&scenario!(ours, temp_path(&dir, "ours.db")), &theirs);
        // One that the engine has in one state only says so.
        let conn = Connection::open_in_memory().unwrap();
        let triggers = config::DbConfig::SQLITE_DBCONFIG_ENABLE_TRIGGER;
        assert!(conn.set_db_config(triggers, true).unwrap());
        conn.set_db_config(triggers, false).unwrap_err();
        assert!(conn.db_config(triggers).unwrap());
    }

    /// What a checkpoint reports, and when it is refused.
    #[test]
    fn checkpoints_report_what_rusqlites_do() {
        macro_rules! scenario {
            ($m:ident, $path:expr) => {{
                use $m::wal::CheckpointMode;
                let conn = $m::Connection::open($path).unwrap();
                let run = |sql: &str| conn.execute_batch(sql).unwrap();
                let everywhere = None::<&str>;
                run("PRAGMA journal_mode = DELETE; CREATE TABLE t(a); INSERT INTO t VALUES (1)");
                let mut trace = vec![told!(
                    $m,
                    conn.wal_checkpoint_v2(everywhere, CheckpointMode::PASSIVE)
                )];
                run("PRAGMA journal_mode = WAL; INSERT INTO t VALUES (2)");
                for mode in [
                    CheckpointMode::PASSIVE,
                    CheckpointMode::FULL,
                    CheckpointMode::RESTART,
                ] {
                    // How many frames a write takes is each library's affair.
                    let (frames, copied) = conn.wal_checkpoint_v2(Some("main"), mode).unwrap();
                    trace.push(format!("{} {}", frames > 0, frames == copied));
                }
                let mode = CheckpointMode::TRUNCATE;
                trace.push(told!($m, conn.wal_checkpoint_v2(Some("MAIN"), mode)));
                trace.push(told!($m, conn.wal_checkpoint_v2(Some("nosuch"), mode)));
                {
                    let mut stmt = conn.prepare("SELECT a FROM t").unwrap();
                    let mut rows = stmt.query([]).unwrap();
                    rows.next().unwrap();
                    trace.push(told!($m, conn.wal_checkpoint_v2(everywhere, mode)));
                }
                run("BEGIN; INSERT INTO t VALUES (3)");
                let refused = conn.wal_checkpoint_v2(everywhere, mode).unwrap_err();
                trace.push(format!("{refused} {:?}", refused.sqlite_error_code()));
                run("COMMIT");
                trace.push(told!($m, conn.wal_checkpoint_v2(everywhere, mode)));
                trace
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, temp_path(&dir, "stock.db"));
        assert_eq!(theirs[0], "(-1, -1)");
        assert_eq!(theirs[4], "(0, 0)");
        assert!(theirs[7].ends_with("Some(DatabaseLocked)"), "{theirs:#?}");
        assert_same_trace(&scenario!(ours, temp_path(&dir, "ours.db")), &theirs);

        // rusqlite has NOOP only with its feature `modern_sqlite`, so SQLite is
        // asked by PRAGMA here (`journal_modes_and_checkpoints_take_any_word_as_stock`
        // in fsqlite-core compares that one).
        use wal::CheckpointMode;
        let conn = Connection::open(temp_path(&dir, "noop.db")).unwrap();
        let count = || conn.wal_checkpoint_v2(None::<&str>, CheckpointMode::NOOP);
        conn.execute_batch("PRAGMA journal_mode = DELETE; CREATE TABLE t(a)")
            .unwrap();
        assert_eq!(count().unwrap(), (-1, -1));
        conn.execute_batch("PRAGMA journal_mode = WAL; INSERT INTO t VALUES (1)")
            .unwrap();
        assert_eq!(count().unwrap(), (1, 0));
        conn.wal_checkpoint_v2(None::<&str>, CheckpointMode::PASSIVE)
            .unwrap();
        assert_eq!(count().unwrap(), (1, 1));
        conn.execute_batch("BEGIN; INSERT INTO t VALUES (2)")
            .unwrap();
        assert_eq!(
            count().unwrap_err().sqlite_error_code(),
            Some(ErrorCode::DatabaseLocked)
        );
    }

    /// Data that a function keeps for its argument, and errors by code alone.
    #[test]
    fn functions_keep_data_and_report_codes_as_rusqlites_do() {
        use std::sync::atomic::AtomicI64;

        macro_rules! scenario {
            ($m:ident) => {{
                use $m::functions::FunctionFlags;
                type Failure = Box<dyn std::error::Error + Send + Sync>;
                let pure = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(a); INSERT INTO t VALUES ('one'), ('two'), ('oNE'), (NULL)",
                )
                .unwrap();
                let made = Arc::new(AtomicI64::new(0));
                let making = Arc::clone(&made);
                conn.create_scalar_function("holds", 2, pure, move |ctx| {
                    let part = ctx.get_or_create_aux(0, |value| -> Result<String, Failure> {
                        making.fetch_add(1, Ordering::SeqCst);
                        Ok(value.as_str()?.to_lowercase())
                    })?;
                    let text: Option<String> = ctx.get(1)?;
                    Ok(text.map(|text| text.to_lowercase().contains(part.as_str())))
                })
                .unwrap();
                conn.create_scalar_function("confused", 1, pure, |ctx| {
                    let text: Arc<String> = ctx.set_aux(0, "text".to_owned())?;
                    let number = ctx.get_aux::<i64>(0)?;
                    Ok(format!("{text} {number:?}"))
                })
                .unwrap();
                conn.create_scalar_function("coded", 1, pure, |ctx| -> $m::Result<i64> {
                    let error = $m::ffi::Error::new(ctx.get(0)?);
                    Err($m::Error::SqliteFailure(error, None))
                })
                .unwrap();
                let mut trace = Vec::new();
                let count = "SELECT count(*) FROM t WHERE holds(?1, a)";
                let mut stmt = conn.prepare(count).unwrap();
                for part in ["ONE", "ONE", "w", "nosuch"] {
                    let found = stmt.query_row([part], |row| row.get::<_, i64>(0));
                    let made = made.load(Ordering::SeqCst);
                    trace.push(format!("{part}: {}, {made}", told!($m, found)));
                }
                let failed = stmt.query_row([7], |row| row.get::<_, i64>(0));
                trace.push(told!($m, failed));
                let confused = "SELECT confused(1)";
                let failed = conn.query_row(confused, [], |row| row.get::<_, String>(0));
                trace.push(told!($m, failed));
                for code in [1, 5, 19, 275, 2067] {
                    let failed = conn.query_row("SELECT coded(?1)", [code], |_| Ok(()));
                    trace.push(format!("{code}: {failed:?}"));
                }
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(theirs[..2], ["ONE: 2, 1", "ONE: 2, 2"]);
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// Values that are not plain: BLOBs of zeros, text that is not Unicode, and
    /// types that cannot hold what was read.
    #[test]
    fn unusual_values_are_bound_and_read_as_rusqlite_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::types::{ToSqlOutput, Value};
                let conn = $m::Connection::open_in_memory().unwrap();
                let mut trace = Vec::new();
                for size in [0, 3] {
                    let zeros = ToSqlOutput::ZeroBlob(size);
                    let read = conn.query_row("SELECT ?1, typeof(?1)", [zeros], |row| {
                        Ok((row.get::<_, Value>(0)?, row.get::<_, String>(1)?))
                    });
                    trace.push(told!($m, read));
                }
                conn.query_row("SELECT CAST(x'61ff62' AS TEXT)", [], |row| {
                    trace.push(told!($m, row.get::<_, Value>(0)));
                    trace.push(told!($m, row.get::<_, String>(0)));
                    trace.push(told!($m, row.get_ref(0)));
                    Ok(())
                })
                .unwrap();
                for number in [0, 5, -1, i64::MAX] {
                    conn.query_row("SELECT ?1", [number], |row| {
                        trace.push(told!($m, row.get::<_, std::num::NonZeroI64>(0)));
                        trace.push(told!($m, row.get::<_, std::num::NonZeroU8>(0)));
                        trace.push(told!($m, row.get::<_, u32>(0)));
                        trace.push(told!($m, row.get::<_, bool>(0)));
                        Ok(())
                    })
                    .unwrap();
                }
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert_eq!(theirs[1], "(Blob([0, 0, 0]), \"blob\")");
        assert!(theirs[5].starts_with("error: "), "{theirs:#?}");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// Who decides whether a statement waits for a lock, and how often it is
    /// asked.
    #[test]
    fn a_busy_handler_is_asked_as_rusqlites_is() {
        macro_rules! scenario {
            ($m:ident, $path:expr) => {{
                let path = $path;
                let holder = $m::Connection::open(&path).unwrap();
                holder
                    .execute_batch(
                        "PRAGMA journal_mode = WAL; CREATE TABLE t(a);
                         BEGIN IMMEDIATE; INSERT INTO t VALUES (1);",
                    )
                    .unwrap();
                let mut conn = $m::Connection::open(&path).unwrap();
                let asked = Arc::new(std::sync::Mutex::new(Vec::new()));
                let handler = |most: i32| {
                    let asked = Arc::clone(&asked);
                    move |times: i32| {
                        asked.lock().unwrap().push(times);
                        times < most
                    }
                };
                let attempt = |conn: &$m::Connection, sql: &str| {
                    let code = conn.execute_batch(sql).err().map(|e| e.sqlite_error_code());
                    let asked = std::mem::take(&mut *asked.lock().unwrap());
                    format!("{sql}: {code:?} {asked:?}")
                };
                let insert = "INSERT INTO t VALUES (2)";
                conn.busy_handler(Some(handler(3))).unwrap();
                let mut trace = vec![attempt(&conn, "BEGIN IMMEDIATE"), attempt(&conn, insert)];
                conn.busy_handler(Some(handler(0))).unwrap();
                trace.push(attempt(&conn, "BEGIN IMMEDIATE"));
                conn.busy_handler(None::<fn(i32) -> bool>).unwrap();
                trace.push(attempt(&conn, "BEGIN IMMEDIATE"));
                conn.busy_handler(Some(handler(3))).unwrap();
                conn.busy_timeout(std::time::Duration::from_millis(1))
                    .unwrap();
                trace.push(attempt(&conn, "BEGIN IMMEDIATE"));
                conn.busy_handler(Some(handler(3))).unwrap();
                holder.execute_batch("COMMIT").unwrap();
                trace.push(attempt(&conn, insert));
                trace.push(told!(
                    $m,
                    conn.query_one("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0))
                ));
                trace
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, temp_path(&dir, "stock.db"));
        assert_eq!(
            theirs[0],
            "BEGIN IMMEDIATE: Some(Some(DatabaseBusy)) [0, 1, 2, 3]"
        );
        assert_same_trace(&scenario!(ours, temp_path(&dir, "ours.db")), &theirs);
    }

    /// What the callback of a trace hears, and in which order.
    #[test]
    fn a_trace_tells_what_rusqlites_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                use $m::trace::{TraceEvent, TraceEventCodes};
                let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
                let listener = || {
                    let heard = Arc::clone(&heard);
                    move |event: TraceEvent<'_>| {
                        let line = match event {
                            TraceEvent::Stmt(stmt, sql) => {
                                format!("start {sql:?} {:?} {:?}", stmt.sql(), stmt.expanded_sql())
                            }
                            TraceEvent::Profile(stmt, _) => {
                                let runs = stmt.get_status($m::StatementStatus::Run);
                                format!("end {:?} {runs}", stmt.sql())
                            }
                            TraceEvent::Row(stmt) => format!("row {:?}", stmt.expanded_sql()),
                            TraceEvent::Close(conn) => {
                                format!("close {} {:?}", conn.is_autocommit(), conn.db_filename())
                            }
                            #[allow(unreachable_patterns)] // only rusqlite's is non-exhaustive here
                            _ => "something else".to_owned(),
                        };
                        heard.lock().unwrap().push(line);
                    }
                };
                let note = |line: &str| heard.lock().unwrap().push(line.to_owned());
                let mut conn = $m::Connection::open_in_memory().unwrap();
                conn.trace_v2(TraceEventCodes::all(), Some(listener()))
                    .unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(a UNIQUE); INSERT INTO t VALUES (1), (2) ; SELECT a FROM t;
                     PRAGMA user_version = 3; -- the end",
                )
                .unwrap();
                note("one statement at a time");
                conn.execute_batch("INSERT INTO t VALUES (3)").unwrap();
                conn.execute("INSERT INTO t VALUES (4);", []).unwrap();
                conn.execute("INSERT INTO t VALUES (?1)", ["it's"]).unwrap();
                conn.pragma_update(None, "user_version", 5).unwrap();
                note(&told!($m, conn.execute("SELECT a FROM t", [])));
                note("not a statement of the program");
                conn.busy_timeout(std::time::Duration::from_millis(10))
                    .unwrap();
                note("a query that is read to its end");
                {
                    let mut stmt = conn.prepare("SELECT a FROM t WHERE a < :most").unwrap();
                    let read = |rows: &mut $m::Rows<'_>| {
                        while rows.next().unwrap().is_some() {
                            note("read");
                        }
                    };
                    read(&mut stmt.query([3]).unwrap());
                    note("and one that is not, then one without rows");
                    let mut rows = stmt.query([3]).unwrap();
                    rows.next().unwrap();
                    drop(rows);
                    read(&mut stmt.query([0]).unwrap());
                }
                note("statements that fail as they run, and before that");
                note(&told!($m, conn.execute("INSERT INTO t VALUES (1)", [])));
                note(&told!($m, conn.execute_batch("INSERT INTO t VALUES (2)")));
                note(&told!(
                    $m,
                    conn.execute("INSERT INTO nosuch VALUES (1)", [])
                ));
                note("rows only, within a transaction");
                conn.trace_v2(TraceEventCodes::SQLITE_TRACE_ROW, Some(listener()))
                    .unwrap();
                conn.execute_batch("BEGIN; INSERT INTO t VALUES (6); SELECT max(a) FROM t; COMMIT")
                    .unwrap();
                note("a callback that panics, and none");
                conn.trace_v2(
                    TraceEventCodes::SQLITE_TRACE_STMT,
                    Some(|_: TraceEvent<'_>| panic!("must not reach the statement")),
                )
                .unwrap();
                note(&told!($m, conn.execute("INSERT INTO t VALUES (7)", [])));
                conn.trace_v2(TraceEventCodes::all(), None::<fn(TraceEvent<'_>)>)
                    .unwrap();
                note(&told!($m, conn.execute("INSERT INTO t VALUES (8)", [])));
                conn.trace_v2(TraceEventCodes::empty(), Some(listener()))
                    .unwrap();
                note(&told!($m, conn.execute("INSERT INTO t VALUES (9)", [])));
                note("the end");
                conn.trace_v2(TraceEventCodes::SQLITE_TRACE_CLOSE, Some(listener()))
                    .unwrap();
                conn.close().unwrap();
                std::mem::take(&mut *heard.lock().unwrap())
            }};
        }
        let mut theirs = scenario!(stock);
        // How SQLite reads its schema back after the CREATE TABLE. The rows of
        // that have no text.
        theirs.retain(|line| !line.contains("SELECT*FROM") && line != "row None");
        assert_eq!(
            theirs[0],
            r#"start "CREATE TABLE t(a UNIQUE);" "CREATE TABLE t(a UNIQUE);" Some("CREATE TABLE t(a UNIQUE);")"#
        );
        assert_eq!(theirs.last().unwrap(), r#"close true Some("")"#);
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// Databases as bytes: what a connection makes of its own, and of those
    /// that it is given.
    #[test]
    fn a_database_becomes_bytes_and_back_as_rusqlites_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                let first = |conn: &$m::Connection, sql: &str| {
                    let first = conn.query_row(sql, [], |row| row.get::<_, $m::types::Value>(0));
                    format!("{sql}: {}", told!($m, first))
                };
                let content = "SELECT group_concat(a || quote(b)) FROM t";
                let mut source = $m::Connection::open_in_memory().unwrap();
                source
                    .execute_batch(
                        "CREATE TABLE t(a UNIQUE, b);
                         INSERT INTO t VALUES (1, 'one'), (2, x'00ff');
                         ATTACH ':memory:' AS side;
                         CREATE TABLE side.u(c); INSERT INTO side.u VALUES (3);",
                    )
                    .unwrap();
                let image = source.serialize("main").unwrap().to_vec();
                let mut trace = vec![format!("{} bytes", image.len())];
                let side = source.serialize(c"side").unwrap().to_vec();
                trace.push(format!("{} bytes", side.len()));
                trace.push(format!("{}", source.serialize("nosuch").is_err()));

                // In place of what was there, and an ordinary database then.
                let mut target = $m::Connection::open_in_memory().unwrap();
                target.execute_batch("CREATE TABLE old(a)").unwrap();
                let $m::serialize::Data::Owned(data) = source.serialize("main").unwrap() else {
                    panic!("the bytes are a copy");
                };
                target.deserialize("main", data, false).unwrap();
                trace.push(first(&target, content));
                trace.push(first(&target, "SELECT count(*) FROM old"));
                for sql in [
                    "INSERT INTO t VALUES (2, 'again')",
                    "INSERT INTO t VALUES (3, NULL)",
                ] {
                    trace.push(told!($m, target.execute(sql, [])));
                }
                trace.push(first(&target, "PRAGMA integrity_check"));
                trace.push(first(&source, content));

                // From a reader that has enough, and from one that has not.
                target
                    .deserialize_read_exact("main", side.as_slice(), side.len(), false)
                    .unwrap();
                trace.push(first(&target, "SELECT c FROM u"));
                let short = target.deserialize_read_exact("main", &side[1..], side.len(), false);
                trace.push(format!("{short:?}"));
                trace.push(first(&target, "SELECT c FROM u"));

                // Read-only, and nothing at all.
                target
                    .deserialize_bytes("main", image.clone().leak())
                    .unwrap();
                trace.push(first(&target, content));
                trace.push(told!($m, target.execute("INSERT INTO t VALUES (4, 4)", [])));
                let mut empty = $m::Connection::open_in_memory().unwrap();
                empty.execute_batch("CREATE TABLE old(a)").unwrap();
                empty.deserialize_bytes("main", b"").unwrap();
                trace.push(first(&empty, "SELECT count(*) FROM sqlite_schema"));

                // Bytes that are no database: an error at once, or for SQLite
                // at their first use.
                let mut broken = $m::Connection::open_in_memory().unwrap();
                let used = broken
                    .deserialize_bytes("main", &[0x5a; 4096])
                    .and_then(|()| broken.execute_batch("SELECT * FROM sqlite_schema"));
                trace.push(format!("{:?}", used.unwrap_err().sqlite_error_code()));
                (trace, image)
            }};
        }
        let (theirs, stock_image) = scenario!(stock);
        assert_eq!(
            theirs[3].rsplit(": ").next(),
            Some(r#"Text("1'one',2X'00FF'")"#)
        );
        let (mine, our_image) = scenario!(ours);
        assert_same_trace(&mine, &theirs);

        // Each reads the other's bytes.
        let content = "SELECT group_concat(a || quote(b)) FROM t";
        let mut reader = stock::Connection::open_in_memory().unwrap();
        reader
            .deserialize_read_exact("main", our_image.as_slice(), our_image.len(), false)
            .unwrap();
        let text = |row: &stock::Row<'_>| row.get::<_, String>(0);
        assert_eq!(
            reader.query_row(content, [], text).unwrap(),
            "1'one',2X'00FF'"
        );
        let check = "PRAGMA integrity_check";
        assert_eq!(reader.query_row(check, [], text).unwrap(), "ok");
        let mut reader = ours::Connection::open_in_memory().unwrap();
        reader
            .deserialize("main", stock_image.into(), false)
            .unwrap();
        let text = |row: &ours::Row<'_>| row.get::<_, String>(0);
        assert_eq!(
            reader.query_row(content, [], text).unwrap(),
            "1'one',2X'00FF'"
        );
        assert_eq!(reader.query_row(check, [], text).unwrap(), "ok");
    }

    /// Where a database in bytes differs from rusqlite's, as documented.
    #[test]
    fn a_file_is_never_replaced_and_changes_are_committed_before_they_are_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open(temp_path(&dir, "kept.db")).unwrap();
        conn.execute_batch("CREATE TABLE kept(a); INSERT INTO kept VALUES (1); BEGIN")
            .unwrap();
        conn.execute("INSERT INTO kept VALUES (2)", []).unwrap();
        assert!(conn.serialize("main").is_err());
        conn.execute_batch("COMMIT").unwrap();
        // A file in WAL mode becomes one that a program without a WAL can read.
        let image = conn.serialize("main").unwrap().to_vec();
        assert_eq!(image[18..20], [1, 1]);

        let error = conn.deserialize("main", image.clone().into(), false);
        assert!(error.is_err());
        let count = |conn: &Connection, sql: &str| conn.query_row(sql, [], |row| row.get(0));
        let kept: i64 = count(&conn, "SELECT count(*) FROM kept").unwrap();
        assert_eq!(kept, 2);
        // A database in memory beside it can be.
        conn.execute_batch("ATTACH ':memory:' AS side").unwrap();
        conn.deserialize("side", image.into(), false).unwrap();
        let kept: i64 = count(&conn, "SELECT count(*) FROM side.kept").unwrap();
        assert_eq!(kept, 2);
    }

    /// Collations that are supplied when a statement needs them.
    #[test]
    fn a_needed_collation_is_asked_for_as_rusqlite_does() {
        macro_rules! scenario {
            ($m:ident) => {{
                fn supply(conn: &$m::Connection, name: &str) -> $m::Result<()> {
                    match name {
                        "backwards" => conn.create_collation(name, |a, b| b.cmp(a)),
                        "broken" => Err($m::Error::InvalidQuery),
                        _ => Ok(()),
                    }
                }
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES ('a'), ('c'), ('b')")
                    .unwrap();
                let first = |name: &str| {
                    let sql = format!("SELECT a FROM t ORDER BY a COLLATE {name} LIMIT 1");
                    told!($m, conn.query_row(&sql, [], |row| row.get::<_, String>(0)))
                };
                let mut trace = vec![first("backwards")];
                conn.collation_needed(supply).unwrap();
                for name in ["backwards", "BACKWARDS", "broken", "nosuch"] {
                    trace.push(format!("{name}: {}", first(name)));
                }
                trace
            }};
        }
        let theirs = scenario!(stock);
        assert!(theirs[0].starts_with("error: "), "{theirs:#?}");
        assert_eq!(theirs[1], "backwards: \"c\"");
        assert_same_trace(&scenario!(ours), &theirs);
    }

    /// The ways to open a connection and to prepare with flags, with those
    /// that are refused.
    #[test]
    fn connections_open_with_flags_as_rusqlites_do() {
        macro_rules! scenario {
            ($m:ident, $dir:expr) => {{
                use $m::{Connection, OpenFlags, PrepFlags, TransactionBehavior};
                let (read, write, create) = (
                    OpenFlags::SQLITE_OPEN_READ_ONLY,
                    OpenFlags::SQLITE_OPEN_READ_WRITE,
                    OpenFlags::SQLITE_OPEN_CREATE,
                );
                let mut trace = Vec::new();
                for flags in [
                    OpenFlags::empty(),
                    read | write,
                    read | create,
                    read,
                    write,
                    write | create,
                ] {
                    let opened = Connection::open_in_memory_with_flags(flags);
                    // Which misuse it is has another number here.
                    let made = opened.map_or_else(
                        |_| "refused".to_owned(),
                        |conn| told!($m, conn.execute_batch("CREATE TABLE t(a)")),
                    );
                    trace.push(format!("{}: {made}", flags.bits()));
                }
                let platform = if cfg!(windows) { "win32" } else { "unix" };
                for vfs in [platform, "nosuch"] {
                    let path = temp_path($dir, "vfs.db");
                    let opened = Connection::open_with_flags_and_vfs(path, write | create, vfs);
                    trace.push(told!($m, opened.map(|_| ())));
                    let opened = Connection::open_in_memory_with_flags_and_vfs(write, vfs);
                    trace.push(told!($m, opened.map(|_| ())));
                }
                let path = temp_path($dir, "stays-in-memory.db");
                let flags = write | create | OpenFlags::SQLITE_OPEN_MEMORY;
                let conn = Connection::open_with_flags(&path, flags).unwrap();
                conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1)")
                    .unwrap();
                trace.push(format!("{}", Path::new(&path).exists()));
                let missing = temp_path($dir, "missing.db");
                trace.push(format!(
                    "{}",
                    Connection::open_with_flags(&missing, write).is_err()
                ));
                let mut conn = Connection::open_in_memory().unwrap();
                let flags = PrepFlags::SQLITE_PREPARE_PERSISTENT;
                let prepared = conn.prepare_with_flags("SELECT 1, 2", flags);
                trace.push(told!($m, prepared.map(|stmt| stmt.column_count())));
                for behavior in [
                    TransactionBehavior::Immediate,
                    TransactionBehavior::Exclusive,
                ] {
                    conn.set_transaction_behavior(behavior);
                    let tx = conn.transaction().unwrap();
                    trace.push(told!($m, tx.transaction_state(Some("main"))));
                }
                trace
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        let theirs = scenario!(stock, &dir);
        assert_eq!(theirs[0], "0: refused");
        assert_eq!(theirs[5], "6: ()");
        let dir = tempfile::tempdir().unwrap();
        assert_same_trace(&scenario!(ours, &dir), &theirs);
    }

    /// An ignored INSERT does nothing through every way to run one, and one
    /// that was cached before the authorizer was taken away works again.
    #[test]
    fn an_ignored_insert_does_nothing_however_it_is_run() {
        let mut conn = ours::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t(a); INSERT INTO t VALUES (1), (2)")
            .unwrap();
        let mut insert = conn.prepare("INSERT INTO t VALUES (?1)").unwrap();
        assert_eq!(insert.execute([3]).unwrap(), 1);
        drop(insert);
        conn.authorizer(Some(|context: ours::hooks::AuthContext<'_>| {
            if matches!(context.action, ours::hooks::AuthAction::Insert { .. }) {
                ours::hooks::Authorization::Ignore
            } else {
                ours::hooks::Authorization::Allow
            }
        }))
        .unwrap();
        {
            let mut insert = conn.prepare_cached("INSERT INTO t VALUES (?1)").unwrap();
            insert.execute([4]).unwrap();
            insert.execute([5]).unwrap();
        }
        conn.execute("INSERT INTO t VALUES (?1)", [6]).unwrap();
        conn.execute_batch("BEGIN; INSERT INTO t VALUES (7); COMMIT")
            .unwrap();
        let count = |conn: &ours::Connection| {
            conn.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0))
                .unwrap()
        };
        assert_eq!(count(&conn), 3);
        conn.authorizer(None::<fn(ours::hooks::AuthContext<'_>) -> ours::hooks::Authorization>)
            .unwrap();
        conn.prepare_cached("INSERT INTO t VALUES (?1)")
            .unwrap()
            .execute([8])
            .unwrap();
        assert_eq!(count(&conn), 4);
    }

    /// Closing a connection rolls back what is open, and the rollback hook
    /// hears it, as it does from `sqlite3_close`. Not run beside rusqlite,
    /// which crashes here: SQLite frees the closure that rusqlite keeps as
    /// client data before it rolls back and calls the hook.
    #[test]
    fn the_rollback_hook_hears_the_transaction_a_close_ends() {
        let told = Arc::new(std::sync::Mutex::new(0));
        let teller = Arc::clone(&told);
        let mut conn = ours::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE t(a)").unwrap();
        conn.rollback_hook(Some(move || *teller.lock().unwrap() += 1))
            .unwrap();
        conn.execute_batch("BEGIN; INSERT INTO t VALUES (86)")
            .unwrap();
        assert_eq!(*told.lock().unwrap(), 0);
        conn.close().unwrap();
        assert_eq!(*told.lock().unwrap(), 1);
    }

    #[test]
    fn the_commit_and_the_rollback_hook_hear_what_rusqlites_do() {
        let dir = tempfile::tempdir().unwrap();
        let mut differences = Vec::new();
        let mut refused_releases = 0;
        for prepared in [false, true] {
            for database in [":memory:", "file.db"] {
                for refuse in [None, Some(0), Some(1)] {
                    let place = |engine: &str| {
                        if database == ":memory:" {
                            database.to_owned()
                        } else {
                            temp_path(&dir, &format!("{engine}-{prepared}-{refuse:?}-{database}"))
                        }
                    };
                    let theirs =
                        transaction_hook_scenario!(stock, place("stock"), prepared, refuse);
                    let mine = transaction_hook_scenario!(ours, place("ours"), prepared, refuse);
                    assert_eq!(mine.len(), theirs.len());
                    let refusals = |trace: &[String]| {
                        trace.iter().filter(|line| line.contains("refused")).count()
                    };
                    assert!(refuse.is_none() || refusals(&theirs) > 30, "{theirs:#?}");
                    // Where SQLite refuses the RELEASE that would have
                    // committed, it leaves autocommit off with nothing open,
                    // so that the next COMMIT finds something to end.
                    let mut after_refused_release = false;
                    for (expected, actual) in theirs.iter().zip(&mine) {
                        let mut expected = expected.clone();
                        if after_refused_release {
                            assert!(expected.starts_with("COMMIT: () [] autocommit true"));
                            expected = expected.replacen(
                                "()",
                                "Some(1) cannot commit - no transaction is active",
                                1,
                            );
                        }
                        after_refused_release =
                            expected.starts_with("RELEASE s: Some(531) constraint failed");
                        if after_refused_release {
                            refused_releases += 1;
                            assert!(expected.contains("autocommit false"), "{expected}");
                            expected = expected.replacen("autocommit false", "autocommit true", 1);
                        }
                        if *actual != expected {
                            differences.push(format!(
                                "{database} prepared={prepared} refuse={refuse:?}\n  \
                                 SQLite {expected}\n  ours   {actual}"
                            ));
                        }
                    }
                }
            }
        }
        assert_eq!(refused_releases, 8);
        assert!(differences.is_empty(), "{}", differences.join("\n"));
    }

    const BLOB_SCHEMA: &[&str] = &[
        "PRAGMA foreign_keys = ON",
        "CREATE TABLE t(id INTEGER PRIMARY KEY, b, c)",
        "INSERT INTO t VALUES (1, zeroblob(10), 'one'), (2, x'0102030405', 'two'), \
         (3, 'some text', 3), (4, 4, 4), (5, 5.5, 5), (6, NULL, 6), (7, x'', 7), \
         (8, zeroblob(5000), 8), (9, zeroblob(300000), 9)",
        "ATTACH '{other}' AS Other",
        "CREATE TABLE other.t(id INTEGER PRIMARY KEY, b)",
        "INSERT INTO other.t VALUES (1, 'attached'), (2, zeroblob(300000))",
        "CREATE TEMP TABLE scratch(b, c UNIQUE)",
        "INSERT INTO scratch VALUES ('temporary', 1), (zeroblob(9000), 2), (3, 3)",
    ];

    /// Statements, and between them steps with BLOB handles by name:
    /// `open NAME DATABASE.TABLE.COLUMN ROWID rw|ro`, `reopen NAME ROWID`,
    /// `len NAME`, `read NAME AT LEN`, `write NAME AT HEX`, `next NAME LEN`
    /// (through [`std::io::Read`]), `put NAME TEXT` (through
    /// [`std::io::Write`]), `seek NAME start|current|end OFFSET`,
    /// `close NAME`, and `peer SQL` for a statement of a second connection.
    fn blob_scripts() -> Vec<(&'static str, Vec<String>)> {
        let script = |steps: &[&str]| steps.iter().map(|step| (*step).to_owned()).collect();
        let mut scripts: Vec<(&'static str, Vec<String>)> = vec![
            (
                "one handle",
                script(&[
                    "open w main.t.b 1 rw",
                    "len w",
                    "put w Clob",
                    "put w 567890xxxxxx",
                    "put w 5678",
                    "seek w start 2",
                    "next w 5",
                    "seek w current -1",
                    "next w 5",
                    "seek w end -6",
                    "next w 5",
                    "seek w current -20",
                    "seek w end 0",
                    "seek w current 1",
                    "next w 5",
                    "read w 8 5",
                    "read w 10 5",
                    "read w 11 5",
                    "write w 8 010203",
                    "write w 8 0102",
                    "write w 10 -",
                    "write w 11 -",
                    "reopen w 2",
                    "len w",
                    "next w 10",
                    "reopen w 3",
                    "next w 20",
                    "write w 0 53",
                    "reopen w 99",
                    "len w",
                    "next w 1",
                    "read w 0 1",
                    "write w 0 01",
                    "reopen w 1",
                    "close w",
                    "open r MAIN.T.B 1 ro",
                    "write r 0 01",
                    "put r x",
                    "read r 0 10",
                    "next r 10",
                    "reopen r 4",
                    "next r 10",
                    "close r",
                    "open e main.t.b 7 rw",
                    "len e",
                    "next e 5",
                    "put e x",
                    "read e 0 1",
                    "write e 0 01",
                    "close e",
                    "SELECT id, typeof(b), b FROM t WHERE id IN (1, 2, 3, 7)",
                ]),
            ),
            (
                "what cannot be opened",
                script(&[
                    "CREATE VIEW v AS SELECT * FROM t",
                    "CREATE VIRTUAL TABLE f USING fts5(body)",
                    "INSERT INTO f VALUES ('some words')",
                    "CREATE TABLE wr(k PRIMARY KEY, b) WITHOUT ROWID",
                    "INSERT INTO wr VALUES (1, 'x')",
                    "CREATE TABLE g(b, c AS (b))",
                    "INSERT INTO g VALUES ('x')",
                    "CREATE TABLE k(a TEXT PRIMARY KEY, b, c UNIQUE, d, e, \
                     p INTEGER REFERENCES t(id))",
                    "INSERT INTO k VALUES ('a', 'b', 'c', 'd', 'e', 'p')",
                    "PRAGMA foreign_keys = OFF",
                    "INSERT INTO k VALUES ('a', 'b', 'c', 'd', 'e', 'p')",
                    "PRAGMA foreign_keys = ON",
                    "CREATE INDEX k_d ON k(d)",
                    "CREATE TABLE m(a, b, c)",
                    "INSERT INTO m VALUES ('a', 'b', 'c')",
                    "CREATE INDEX m_ab ON m(a, lower(b))",
                    "open x main.nosuch.b 1 rw",
                    "open x nosuch.t.b 1 ro",
                    "open x main.t.nosuch 1 ro",
                    "open x main.t.nosuch 99 rw",
                    "open x main.t.b 99 rw",
                    "open x main.t.b 4 ro",
                    "open x main.t.b 5 ro",
                    "open x main.t.b 6 rw",
                    "open x main.t.id 1 rw",
                    "open x main.t.id 1 ro",
                    "open x main.v.b 1 ro",
                    "open x main.f.body 1 ro",
                    "open x main.wr.b 1 ro",
                    "open x main.g.b 1 ro",
                    "open x temp.t.b 1 ro",
                    "open x main.scratch.b 1 ro",
                    "open x temp.scratch.c 1 rw",
                    "open x other.scratch.b 1 ro",
                    "open x main.k.a 1 rw",
                    "open x main.k.a 1 ro",
                    "read x 0 9",
                    "open x main.k.b 1 rw",
                    "write x 0 42",
                    "open x main.k.c 1 rw",
                    "open x main.k.d 1 rw",
                    "open x main.k.d 1 ro",
                    "open x main.k.p 1 rw",
                    "open x main.k.p 1 ro",
                    "PRAGMA foreign_keys = OFF",
                    "open x main.k.p 1 rw",
                    "write x 0 50",
                    "close x",
                    "PRAGMA foreign_keys = ON",
                    "open x main.m.a 1 rw",
                    "open x main.m.c 1 rw",
                    "open x main.m.c 1 ro",
                    "read x 0 9",
                    "close x",
                    "open x main.f_content.c0 1 ro",
                    "read x 0 100",
                    "UPDATE f SET body = 'other words' WHERE rowid = 1",
                    "read x 0 100",
                    "close x",
                    "SELECT * FROM k",
                ]),
            ),
            (
                "the tables of a virtual table",
                script(&[
                    "CREATE VIRTUAL TABLE f USING fts5(body)",
                    "INSERT INTO f VALUES ('some words'), ('more words')",
                    "open r main.f_content.c0 1 ro",
                    "open q main.f_content.c0 2 ro",
                    "INSERT INTO f VALUES ('third row')",
                    "read r 0 10",
                    "read q 0 10",
                    "UPDATE f SET body = 'other words' WHERE rowid = 2",
                    "read r 0 10",
                    "read q 0 10",
                    "close q",
                    "DELETE FROM f WHERE rowid = 1",
                    "read r 0 10",
                    "close r",
                    "BEGIN",
                    "open d main.f_docsize.sz 2 ro",
                    "read d 0 1",
                    "INSERT INTO f(f) VALUES ('optimize')",
                    "read d 0 1",
                    "DELETE FROM f WHERE rowid = 2",
                    "read d 0 1",
                    "close d",
                    "COMMIT",
                    "CREATE VIRTUAL TABLE r USING rtree(id, a, b)",
                    "INSERT INTO r VALUES (1, 1, 2)",
                    "open n main.r_node.data 1 ro",
                    "len n",
                    "read n 0 4",
                    "INSERT INTO r VALUES (2, 3, 4)",
                    "read n 0 4",
                    "close n",
                ]),
            ),
            (
                "transactions beside a handle for writing",
                script(&[
                    "open w main.t.b 2 rw",
                    "BEGIN",
                    "INSERT INTO t VALUES (17, x'77', 'seven')",
                    "COMMIT",
                    "read w 0 2",
                    "write w 0 09",
                    "ROLLBACK",
                    "SAVEPOINT s",
                    "BEGIN",
                    "COMMIT",
                    "read w 0 2",
                    "read w 0 99",
                    "len w",
                    "INSERT INTO t VALUES (17, x'77', 'seven')",
                    "COMMIT",
                    "close w",
                    "COMMIT",
                    "SELECT count(*), (SELECT hex(b) FROM t WHERE id = 2) FROM t",
                    "BEGIN",
                    "open w main.t.b 2 rw",
                    "ROLLBACK",
                    "close w",
                    "BEGIN",
                    "open w main.t.b 2 rw",
                    "ROLLBACK",
                    "read w 0 1",
                    "reopen w 1",
                    "len w",
                    "read w 0 1",
                    "close w",
                    "BEGIN",
                    "open w main.t.b 2 rw",
                    "SAVEPOINT s",
                    "write w 0 5859",
                    "ROLLBACK TO s",
                    "RELEASE s",
                    "COMMIT",
                    "read w 0 5",
                    "close w",
                    "COMMIT",
                    "SELECT hex(b) FROM t WHERE id = 2",
                    "SAVEPOINT s",
                    "open w main.t.b 2 rw",
                    "write w 0 6161",
                    "RELEASE s",
                    "SAVEPOINT s2",
                    "ROLLBACK TO s",
                    "RELEASE s",
                    "read w 0 2",
                    "RELEASE s",
                    "close w",
                    "RELEASE s",
                    "SELECT hex(b) FROM t WHERE id = 2",
                    "open w main.t.b 2 rw",
                    "COMMIT",
                    "ROLLBACK",
                    "write w 0 6262",
                    "INSERT INTO t VALUES (18, x'78', 'eight')",
                    "INSERT INTO t VALUES (18, x'78', 'eight')",
                    "INSERT OR ROLLBACK INTO t VALUES (18, x'78', 'eight')",
                    "read w 0 2",
                    "close w",
                    "SELECT id, hex(b) FROM t WHERE id IN (2, 18)",
                    "BEGIN",
                    "open v main.t.b 1 rw",
                    "open w main.t.b 2 rw",
                    "write v 0 01",
                    "write w 0 02",
                    "close v",
                    "COMMIT",
                    "close w",
                    "ROLLBACK",
                    "SELECT id, hex(b) FROM t WHERE id IN (1, 2)",
                ]),
            ),
            (
                "transactions beside a handle for reading",
                script(&[
                    "open r main.t.b 2 ro",
                    "BEGIN",
                    "INSERT INTO t VALUES (17, x'77', 'seven')",
                    "COMMIT",
                    "read r 0 2",
                    "ROLLBACK",
                    "read r 1 2",
                    "BEGIN",
                    "SAVEPOINT s",
                    "INSERT INTO t VALUES (18, x'77', 'seven')",
                    "ROLLBACK TO s",
                    "read r 0 2",
                    "RELEASE s",
                    "COMMIT",
                    "read r 0 2",
                    "close r",
                    "BEGIN",
                    "UPDATE t SET b = x'0A0B0C' WHERE id = 2",
                    "open r main.t.b 2 ro",
                    "read r 0 5",
                    "COMMIT",
                    "read r 0 5",
                    "reopen r 1",
                    "read r 0 5",
                    "close r",
                    "SELECT count(*) FROM t",
                ]),
            ),
            (
                "several handles",
                script(&[
                    "open a main.t.b 2 rw",
                    "open b main.t.b 2 rw",
                    "open c main.t.b 2 ro",
                    "open d main.t.c 2 ro",
                    "write a 0 3132",
                    "read b 0 5",
                    "read c 0 5",
                    "write b 0 33",
                    "read a 0 5",
                    "close a",
                    "read c 0 5",
                    "UPDATE t SET c = 'three' WHERE id = 3",
                    "read d 0 5",
                    "reopen b 8",
                    "reopen c 8",
                    "write b 4090 414243444546",
                    "read c 4088 10",
                    "write b 10 31",
                    "read c 8 4",
                    "UPDATE t SET c = 'zwei' WHERE id = 2",
                    "read d 0 5",
                    "read c 0 5",
                    "close b",
                    "close c",
                    "close d",
                    "SELECT id, length(b), hex(substr(b, 1, 12)), hex(substr(b, 4089, 10)) \
                     FROM t WHERE id IN (2, 8)",
                ]),
            ),
            (
                "attached and temporary tables",
                script(&[
                    "open o other.t.b 1 rw",
                    "DETACH other",
                    "write o 0 41",
                    "INSERT INTO other.t VALUES (3, 'three')",
                    "UPDATE t SET c = 1 WHERE id = 1",
                    "read o 0 20",
                    "UPDATE other.t SET b = 'other' WHERE id = 1",
                    "read o 0 20",
                    "close o",
                    "open o OTHER.t.b 2 ro",
                    "read o 299990 20",
                    "INSERT INTO other.t VALUES (4, 'four')",
                    "UPDATE other.t SET b = 'x' WHERE id = 3",
                    "read o 100000 20",
                    "DELETE FROM other.t WHERE id = 2",
                    "read o 0 20",
                    "close o",
                    "BEGIN",
                    "open o other.t.b 1 rw",
                    "write o 1 5454",
                    "ROLLBACK",
                    "read o 0 1",
                    "close o",
                    "SELECT id, b FROM other.t",
                    "open s temp.scratch.b 1 rw",
                    "write s 0 54",
                    "read s 0 20",
                    "INSERT INTO scratch VALUES ('more', 4)",
                    "read s 0 20",
                    "UPDATE scratch SET b = 'less' WHERE rowid = 4",
                    "read s 0 20",
                    "UPDATE scratch SET c = 5 WHERE rowid = 1",
                    "read s 0 20",
                    "close s",
                    "open s temp.scratch.b 2 rw",
                    "write s 8998 4142",
                    "read s 8990 100",
                    "reopen s 1",
                    "write s 0 74",
                    "reopen s 3",
                    "close s",
                    "SELECT rowid, length(b), hex(substr(b, -4)), c FROM scratch",
                    "DETACH other",
                ]),
            ),
        ];

        // What ends a handle, and what does not.
        let mut endings = script(&[
            "CREATE TABLE child(id INTEGER PRIMARY KEY, \
             p REFERENCES t(id) ON DELETE CASCADE, b)",
            "INSERT INTO child VALUES (2, 9, 'child'), (3, 8, 'child')",
            "CREATE TRIGGER touch AFTER INSERT ON child BEGIN \
             UPDATE t SET c = 'touched' WHERE id = new.id; END",
        ]);
        for (table, change) in [
            ("t", "UPDATE t SET c = 'x' WHERE id = 1"),
            ("t", "UPDATE t SET b = x'ffff' WHERE id = 2"),
            ("t", "UPDATE t SET c = 'x' WHERE id = 2"),
            ("t", "UPDATE t SET c = c WHERE id = 2"),
            ("t", "UPDATE t SET c = 'x' WHERE id = 99"),
            ("t", "UPDATE t SET c = c"),
            ("t", "UPDATE t SET c = c WHERE id > 2"),
            ("t", "DELETE FROM t WHERE id = 1"),
            (
                "t",
                "INSERT OR REPLACE INTO t VALUES (2, x'0102030405', 'new')",
            ),
            ("t", "INSERT OR REPLACE INTO t VALUES (3, 'text', 'new')"),
            ("t", "INSERT OR IGNORE INTO t VALUES (2, x'06', 'newer')"),
            (
                "t",
                "INSERT INTO t VALUES (2, 1, 1) ON CONFLICT(id) DO UPDATE SET c = 'up'",
            ),
            ("t", "INSERT INTO t VALUES (10, 1, 1)"),
            ("t", "UPDATE t SET id = 20 WHERE id = 10"),
            ("t", "UPDATE t SET id = 21 WHERE id = 2"),
            ("t", "UPDATE t SET id = 2 WHERE id = 21"),
            ("t", "INSERT INTO child VALUES (4, 3, 1)"),
            ("t", "INSERT INTO child VALUES (22, 3, 1)"),
            ("child", "DELETE FROM t WHERE id = 8"),
            ("child", "DELETE FROM t WHERE id = 9"),
            ("t", "CREATE TABLE IF NOT EXISTS u(a)"),
            ("t", "INSERT INTO u SELECT id FROM t"),
            ("t", "CREATE INDEX i ON t(c)"),
            ("t", "DROP INDEX i"),
            ("t", "DROP TABLE u"),
            ("t", "DROP TABLE nosuch"),
            ("t", "ALTER TABLE t ADD COLUMN d"),
            ("t", "PRAGMA user_version = 3"),
            ("t", "ANALYZE"),
            ("t", "REINDEX"),
            ("t", "VACUUM"),
            ("t", "INSERT INTO t(b) VALUES (zeroblob(100000))"),
            ("t", "DELETE FROM t WHERE id > 2"),
            ("t", "DELETE FROM t"),
        ] {
            for mode in ["rw", "ro"] {
                endings.push(format!("open h main.{table}.b 2 {mode}"));
                endings.push(change.to_owned());
                for step in [
                    "read h 0 2",
                    "write h 0 09",
                    "read h 0 2",
                    "len h",
                    "close h",
                ] {
                    endings.push(step.to_owned());
                }
            }
        }
        scripts.push(("what ends a handle", endings));

        // Many accesses all over large values, with other rows moving about.
        let mut large = script(&["open w main.t.b 9 rw", "open r main.t.b 9 ro"]);
        let mut random = 17_u64;
        let mut below = |limit: u64| {
            random = random
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (random >> 33) % limit
        };
        for round in 0..120 {
            let at = below(300_000);
            let bytes: String = (0..=below(40))
                .map(|_| format!("{:02x}", below(256)))
                .collect();
            large.push(format!("write w {at} {bytes}"));
            large.push(format!(
                "read r {} {}",
                at.saturating_sub(5),
                1 + below(9000)
            ));
            large.push(format!("read w {} 30", below(300_000)));
            match round % 12 {
                3 => large.push(format!(
                    "INSERT INTO t(b) VALUES (zeroblob({}))",
                    below(20_000)
                )),
                7 => large.push(format!(
                    "UPDATE t SET b = zeroblob({}) WHERE id = 8",
                    below(20_000)
                )),
                11 => large.push("DELETE FROM t WHERE id = (SELECT max(id) FROM t)".to_owned()),
                _ => {}
            }
        }
        large.extend(script(&[
            "read w 0 300000",
            "close w",
            "read r 0 300000",
            "close r",
            "open r main.t.b 9 ro",
            "INSERT INTO t(b) VALUES (zeroblob(50000))",
            "UPDATE t SET c = 'again' WHERE id = 8",
            "read r 150000 5000",
            "reopen r 8",
            "read r 0 5000",
            "reopen r 9",
            "read r 295000 9000",
            "UPDATE t SET c = 'again' WHERE id = 9",
            "read r 0 10",
            "close r",
            "SELECT id, length(b), hex(substr(b, 1000, 40)) FROM t",
        ]));
        scripts.push(("large values", large));

        // A handle for reading keeps the value that it was opened on.
        scripts.push((
            "a second connection",
            script(&[
                "open r main.t.b 2 ro",
                "open l main.t.b 9 ro",
                "peer UPDATE t SET b = x'0909090909' WHERE id = 2",
                "peer UPDATE t SET b = zeroblob(7) WHERE id = 9",
                "read r 0 5",
                "read l 299999 5",
                "close r",
                "close l",
                "SELECT hex(b) FROM t WHERE id = 2",
                "open w main.t.b 2 rw",
                "write w 0 01",
                "INSERT INTO t VALUES (17, x'aa', 'own')",
                "peer SELECT hex(b), (SELECT count(*) FROM t) FROM t WHERE id = 2",
                "close w",
                "peer SELECT hex(b), (SELECT count(*) FROM t) FROM t WHERE id = 2",
                "peer CREATE TABLE another(a)",
                "peer INSERT INTO another VALUES (zeroblob(400000))",
                // SQLite's `sqlite3_blob_open` does not look whether its
                // schema is still the stored one. A statement does.
                "SELECT count(*) FROM another",
                "open x main.another.a 1 ro",
                "read x 399990 20",
                "peer ALTER TABLE another ADD COLUMN b",
                "read x 0 3",
                "reopen x 1",
                "read x 0 3",
                "close x",
            ]),
        ));
        scripts
    }

    macro_rules! blob_scenario {
        ($m:ident, $main:expr, $other:expr, $steps:expr) => {{
            use std::io::{Read as _, Seek as _, SeekFrom, Write as _};

            use $m::Connection;
            use $m::blob::Blob;

            fn refused(error: &$m::Error) -> String {
                let code = error.sqlite_error().map(|error| error.extended_code);
                format!("{code:?} {error}")
            }
            fn said<T: fmt::Debug>(result: $m::Result<T>) -> String {
                result.map_or_else(|error| refused(&error), |value| format!("{value:?}"))
            }
            fn io_said<T: fmt::Debug>(result: std::io::Result<T>) -> String {
                match result {
                    Ok(value) => format!("{value:?}"),
                    Err(error) => match error.get_ref().and_then(|inner| inner.downcast_ref()) {
                        Some(inner) => refused(inner),
                        None => format!("{:?} {error}", error.kind()),
                    },
                }
            }
            /// The bytes, or their number and a checksum if there are many.
            fn show(bytes: &[u8]) -> String {
                if bytes.len() <= 40 {
                    return format!("{bytes:02x?}");
                }
                let sum = bytes.iter().fold(0_u64, |sum, byte| {
                    sum.wrapping_mul(1_099_511_628_211)
                        .wrapping_add(u64::from(*byte) + 1)
                });
                format!("{} bytes, {sum:x}", bytes.len())
            }
            fn run(conn: &Connection, sql: &str) -> $m::Result<Vec<Vec<$m::types::Value>>> {
                let mut stmt = conn.prepare(sql)?;
                let width = stmt.column_count();
                let mut rows = stmt.query([])?;
                let mut found = Vec::new();
                while let Some(row) = rows.next()? {
                    found.push(
                        (0..width)
                            .map(|column| row.get(column))
                            .collect::<$m::Result<_>>()?,
                    );
                }
                Ok(found)
            }

            let steps: &[String] = $steps;
            let conn = Connection::open($main).unwrap();
            for sql in BLOB_SCHEMA {
                conn.execute_batch(&sql.replace("{other}", $other)).unwrap();
            }
            let peer = Connection::open($main).unwrap();
            let mut handles: HashMap<&str, Blob<'_>> = HashMap::new();
            let mut trace: Vec<String> = Vec::new();
            for step in steps {
                let words: Vec<&str> = step.split(' ').collect();
                let answer = match words[..] {
                    ["open", name, place, rowid, mode] => {
                        handles.remove(name);
                        let place: Vec<&str> = place.split('.').collect();
                        let rowid = rowid.parse().unwrap();
                        let blob =
                            conn.blob_open(place[0], place[1], place[2], rowid, mode == "ro");
                        said(blob.map(|blob| {
                            let len = blob.len();
                            handles.insert(name, blob);
                            len
                        }))
                    }
                    [
                        "reopen" | "len" | "read" | "write" | "next" | "put" | "seek",
                        name,
                        ..,
                    ] if !handles.contains_key(name) => "no handle".to_owned(),
                    ["reopen", name, rowid] => {
                        let blob = handles.get_mut(name).unwrap();
                        said(blob.reopen(rowid.parse().unwrap()))
                    }
                    ["len", name] => {
                        let blob = &handles[name];
                        format!("{} {} {}", blob.len(), blob.size(), blob.is_empty())
                    }
                    ["read", name, at, len] => {
                        let mut bytes = vec![0; len.parse().unwrap()];
                        let read = handles[name].read_at(&mut bytes, at.parse().unwrap());
                        match read {
                            Ok(len) => show(&bytes[..len]),
                            Err(error) => refused(&error),
                        }
                    }
                    ["write", name, at, hex] => {
                        let bytes: Vec<u8> = (0..hex.len() / 2)
                            .map(|index| {
                                u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap()
                            })
                            .collect();
                        let blob = handles.get_mut(name).unwrap();
                        said(blob.write_at(&bytes, at.parse().unwrap()))
                    }
                    ["next", name, len] => {
                        let mut bytes = vec![0; len.parse().unwrap()];
                        match handles.get_mut(name).unwrap().read(&mut bytes) {
                            Ok(len) => show(&bytes[..len]),
                            Err(error) => io_said::<()>(Err(error)),
                        }
                    }
                    ["put", name, text] => {
                        io_said(handles.get_mut(name).unwrap().write(text.as_bytes()))
                    }
                    ["seek", name, whence, offset] => {
                        let offset: i64 = offset.parse().unwrap();
                        let to = match whence {
                            "start" => SeekFrom::Start(offset.unsigned_abs()),
                            "current" => SeekFrom::Current(offset),
                            _ => SeekFrom::End(offset),
                        };
                        io_said(handles.get_mut(name).unwrap().seek(to))
                    }
                    ["close", name] => handles
                        .remove(name)
                        .map_or_else(|| "no handle".to_owned(), |blob| said(blob.close())),
                    ["peer", ..] => said(run(&peer, &step["peer ".len()..])),
                    _ => said(run(&conn, step)),
                };
                trace.push(format!("{step}: {answer} [{}]", conn.is_autocommit()));
            }
            drop(handles);
            trace.push(said(run(&conn, "PRAGMA integrity_check")));
            trace
        }};
    }

    /// Every answer of a BLOB handle, and of statements beside it, is
    /// rusqlite's: in memory, in a WAL file and in a rollback-journal file.
    #[test]
    fn blob_handles_do_what_rusqlites_do() {
        let dir = tempfile::tempdir().unwrap();
        let mut differences = Vec::new();
        for journal in ["memory", "wal", "delete"] {
            for (number, (title, steps)) in blob_scripts().iter().enumerate() {
                let peers = steps.iter().any(|step| step.starts_with("peer "));
                if peers && journal != "wal" {
                    continue;
                }
                let place = |engine: &str, database: &str| {
                    if journal == "memory" {
                        ":memory:".to_owned()
                    } else {
                        temp_path(&dir, &format!("{engine}-{journal}-{number}-{database}.db"))
                    }
                };
                let paths = ["stock", "ours"].map(|engine| {
                    ["main", "other"].map(|database| {
                        let path = place(engine, database);
                        if journal != "memory" {
                            let file = rusqlite::Connection::open(&path).unwrap();
                            file.pragma_update(None, "journal_mode", journal).unwrap();
                            file.execute_batch("PRAGMA user_version = 1").unwrap();
                        }
                        path
                    })
                });
                let theirs =
                    blob_scenario!(stock, paths[0][0].as_str(), paths[0][1].as_str(), steps);
                let mine = blob_scenario!(ours, paths[1][0].as_str(), paths[1][1].as_str(), steps);
                assert_eq!(theirs.len(), steps.len() + 1);
                assert_eq!(mine.len(), theirs.len());
                for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
                    if actual != expected {
                        differences.push(format!(
                            "{journal}, {title}, step {index}\n  SQLite {expected}\n  ours   {actual}"
                        ));
                    }
                }
            }
        }
        assert!(
            differences.is_empty(),
            "{} differences\n{}",
            differences.len(),
            differences.join("\n")
        );
    }

    /// bd-e64z4: `changes()` and `total_changes()` read the connection's
    /// counters; they ran `SELECT changes()` / `SELECT total_changes()` per
    /// call. These are the 19 statements of the C API's
    /// test_changes_and_total_changes_match_stock (bd-zqr9h L2), each run with
    /// `execute_batch` on stock (rusqlite's bundled SQLite 3.54.1) and on this
    /// API. After every statement both report the same outcome and the same
    /// pair. Covered: statements that fail at prepare keep the count (#4,
    /// #6 and #8; bd-rwo47), a UNIQUE failure part-way through a multi-row
    /// UPDATE leaves 0 and adds nothing to the total (#11), an UPDATE of no
    /// rows sets 0 (#13), DDL and SELECT keep the count. The two counters part
    /// from #10 on, so returning one for the other fails.
    #[test]
    fn changes_and_total_changes_match_stock() {
        let dir = tempfile::tempdir().unwrap();
        let stock = rusqlite::Connection::open(temp_path(&dir, "stock.db")).unwrap();
        let ours = Connection::open(temp_path(&dir, "fsqlite.db")).unwrap();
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
        let mut lines = Vec::new();
        for sql in statements {
            let theirs = (
                stock.execute_batch(sql).is_ok(),
                stock.changes(),
                stock.total_changes(),
            );
            let mine = (
                ours.execute_batch(sql).is_ok(),
                ours.changes(),
                ours.total_changes(),
            );
            assert_eq!(mine, theirs, "{sql}");
            lines.push(mine);
        }
        assert_eq!(lines[1], (true, 3, 3));
        assert_eq!(
            lines[3],
            (false, 3, 3),
            "a prepare-time error keeps the count"
        );
        assert_eq!(lines[9], (true, 2, 5));
        assert_eq!(lines[10], (false, 0, 5), "a failed UPDATE changed nothing");
        assert_eq!(lines[18], (true, 2, 8));
    }

    /// rusqlite code that registers scalar functions, compiled against module
    /// `$m`. A function's own error text is what the application sees in both
    /// engines, so those errors keep their message; errors the engine words
    /// itself (arity, index rules) keep only their codes.
    macro_rules! udf_scenario {
        ($m:ident) => {{
            use std::sync::Arc;
            use std::sync::atomic::{AtomicI64, Ordering};
            use $m::Connection;
            use $m::functions::FunctionFlags;
            use $m::types::Value;
            fn show<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("err {:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(other) => format!("err other {other}"),
                }
            }
            // Errors the engine words itself at prepare (arity, index rules).
            // It does not know the place of each, as SQLite does, so compare
            // only that the statement fails.
            fn fails<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err(_) => "err".to_owned(),
                }
            }
            let mut trace: Vec<String> = Vec::new();
            let conn = Connection::open_in_memory().unwrap();
            let pure = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
            // NULL in, NULL out (rano's `rano_report_utc` shape).
            conn.create_scalar_function("shout", 1, pure, |ctx| {
                let value: Option<String> = ctx.get(0)?;
                Ok(value.map(|value| value.to_uppercase()))
            })
            .unwrap();
            conn.create_scalar_function("halve", 1, pure, |ctx| {
                let value: f64 = ctx.get(0)?;
                Ok(value / 2.0)
            })
            .unwrap();
            // The function's own error (rano's `rano_utc` shape).
            conn.create_scalar_function("checked", 1, pure, |ctx| {
                let value: i64 = ctx.get(0)?;
                if value < 0 {
                    return Err($m::Error::UserFunctionError(Box::new(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("negative input {value}"),
                    ))));
                }
                Ok(value * 10)
            })
            .unwrap();
            conn.create_scalar_function("nargs", -1, pure, |ctx| {
                Ok(i64::try_from(ctx.len()).unwrap())
            })
            .unwrap();
            // Not deterministic: every call must run.
            let calls = Arc::new(AtomicI64::new(0));
            {
                let calls = Arc::clone(&calls);
                conn.create_scalar_function("tick", 0, FunctionFlags::SQLITE_UTF8, move |_ctx| {
                    Ok(calls.fetch_add(1, Ordering::SeqCst) + 1)
                })
                .unwrap();
            }
            // `X REGEXP Y` calls regexp(Y, X).
            conn.create_scalar_function("regexp", 2, pure, |ctx| {
                let pattern: String = ctx.get(0)?;
                let text: Option<String> = ctx.get(1)?;
                Ok(text.is_some_and(|text| text.contains(&pattern)))
            })
            .unwrap();
            conn.create_scalar_function("kind", 1, pure, |ctx| {
                Ok(format!("{:?}", ctx.get_raw(0).data_type()))
            })
            .unwrap();
            conn.create_scalar_function("boom", 0, pure, |_ctx| -> $m::Result<i64> {
                panic!("a user function panicked on purpose")
            })
            .unwrap();
            let value = |sql: &str| show(conn.query_row(sql, [], |row| row.get::<_, Value>(0)));
            trace.push(value("SELECT shout('ada')"));
            trace.push(value("SELECT shout(NULL)"));
            trace.push(value("SELECT halve(9)"));
            trace.push(value("SELECT halve('nine')"));
            trace.push(value("SELECT checked(4)"));
            trace.push(value("SELECT checked(-2)"));
            trace.push(value("SELECT checked(1.5)"));
            trace.push(value("SELECT nargs()"));
            trace.push(value("SELECT nargs(1, 'a', NULL, x'00')"));
            trace.push(value("SELECT tick()"));
            trace.push(value("SELECT tick()"));
            trace.push(value("SELECT boom()"));
            trace.push(value("SELECT checked(3)"));
            trace.push(fails(
                conn.query_row("SELECT halve(1, 2)", [], |row| row.get::<_, Value>(0)),
            ));
            trace.push(show(conn.query_row(
                "SELECT kind(1), kind(1.5), kind('t'), kind(x'00'), kind(NULL)",
                [],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                        row.get::<_, String>(4)?,
                    ))
                },
            )));
            trace.push(show(conn.query_row(
                "SELECT 'banana' REGEXP 'nan', 'banana' REGEXP 'x', NULL REGEXP 'x'",
                [],
                |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                },
            )));
            // In statements over a table, with parameters and an index.
            conn.execute_batch("CREATE TABLE t(name TEXT)").unwrap();
            for name in ["grace", "ada", "linus"] {
                trace.push(show(
                    conn.execute("INSERT INTO t(name) VALUES (shout(?1))", [name]),
                ));
            }
            trace.push(show(conn.execute(
                "UPDATE t SET name = name || halve(5) WHERE name REGEXP 'AD'",
                [],
            )));
            trace.push(fails(conn.execute("CREATE INDEX t_tick ON t(tick())", [])));
            // rusqlite's `execute` of DDL returns `sqlite3_changes()`, which
            // still holds the count of the last INSERT/UPDATE/DELETE; this
            // module returns the statement's own 0. Compare only success.
            trace.push(show(
                conn.execute("CREATE INDEX t_shout ON t(shout(name))", [])
                    .map(|_| ()),
            ));
            trace.push(show(
                conn.prepare("SELECT name FROM t WHERE shout(name) = ?1 ORDER BY name")
                    .and_then(|mut stmt| {
                        stmt.query_map(["LINUS"], |row| row.get::<_, String>(0))?
                            .collect::<$m::Result<Vec<_>>>()
                    }),
            ));
            trace.push(show(conn.query_row(
                "SELECT count(*), sum(tick() > 0) FROM t WHERE name REGEXP 'A'",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
            )));
            trace.push(format!("calls {}", calls.load(Ordering::SeqCst)));
            // A table made of a query, whose functions are checked at prepare.
            trace.push(show(
                conn.execute(
                    "CREATE TABLE made AS SELECT shout(name) AS n, nargs(name, 1) AS k FROM t",
                    [],
                )
                .map(|_| ()),
            ));
            trace.push(show(
                conn.prepare("CREATE TABLE IF NOT EXISTS made AS SELECT checked(1) AS c")
                    .and_then(|mut stmt| stmt.execute([]))
                    .map(|_| ()),
            ));
            trace.push(value("SELECT group_concat(n || k) FROM made"));
            trace.push(fails(conn.execute(
                "CREATE TABLE other AS SELECT nosuch(name) AS n FROM t",
                [],
            )));
            trace.push(fails(conn.execute(
                "CREATE TABLE other AS SELECT checked(name, 1) AS n FROM t",
                [],
            )));
            trace.push(value(
                "SELECT count(*) FROM sqlite_master WHERE name = 'other'",
            ));
            // Replacing a built-in, and the arguments SQLite refuses.
            conn.create_scalar_function("upper", 1, pure, |_ctx| Ok("replaced"))
                .unwrap();
            trace.push(value("SELECT upper('a')"));
            // SQLite leaves the message of a misuse to earlier calls; compare the code.
            trace.push(format!(
                "misuse {:?}",
                conn.create_scalar_function("bad", -2, pure, |_ctx| Ok(0_i64))
                    .err()
                    .and_then(|error| error.sqlite_error_code())
            ));
            // Removing functions: an overload, a built-in, and what is not there.
            let message = |sql: &str| match conn.query_row(sql, [], |row| row.get::<_, Value>(0)) {
                Ok(value) => format!("ok {value:?}"),
                Err(
                    $m::Error::SqlInputError { msg, .. } | $m::Error::SqliteFailure(_, Some(msg)),
                ) => msg,
                Err(other) => format!("other {other}"),
            };
            let owned = Arc::new(());
            {
                let owned = Arc::clone(&owned);
                conn.create_scalar_function("nargs", 1, pure, move |_ctx| {
                    Ok(i64::try_from(Arc::strong_count(&owned)).unwrap() + 98)
                })
                .unwrap();
            }
            trace.push(message("SELECT nargs('one')"));
            trace.push(format!("held {}", Arc::strong_count(&owned)));
            conn.remove_function("NARGS", 1).unwrap();
            trace.push(format!("held {}", Arc::strong_count(&owned)));
            trace.push(message("SELECT nargs('one')"));
            trace.push(message("SELECT nargs('one', 'two')"));
            conn.remove_function("nargs", 1).unwrap();
            conn.remove_function("nargs", 2).unwrap();
            trace.push(message("SELECT nargs('one', 'two')"));
            conn.remove_function("nargs", -1).unwrap();
            trace.push(message("SELECT nargs('one', 'two')"));
            trace.push(message("SELECT nargs('one')"));
            conn.remove_function("upper", 1).unwrap();
            conn.remove_function("lower", 1).unwrap();
            conn.remove_function("sum", 1).unwrap();
            conn.remove_function("nosuch", 1).unwrap();
            for sql in [
                "SELECT upper('a')",
                "SELECT lower('A')",
                "SELECT sum(1)",
                "SELECT total(1)",
                "SELECT max(1), max(1, 2)",
                "SELECT nosuch(1)",
            ] {
                trace.push(message(sql));
            }
            trace.push(message(
                "SELECT count(*) FROM pragma_function_list WHERE name = 'nargs'",
            ));
            conn.create_scalar_function("lower", 1, pure, |_ctx| Ok("back"))
                .unwrap();
            trace.push(message("SELECT lower('A')"));
            trace.push(format!(
                "misuse {:?}",
                conn.remove_function("lower", -2)
                    .err()
                    .and_then(|error| error.sqlite_error_code())
            ));
            trace
        }};
    }

    #[test]
    fn user_functions_behave_like_rusqlite() {
        let theirs = udf_scenario!(stock);
        let mine = udf_scenario!(ours);
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index}");
        }
        assert_eq!(mine.len(), theirs.len());
        // The scenario must reach a function's own error, a type error, a
        // panic, and per-call evaluation of a non-deterministic function.
        for needle in [
            "negative input -2",
            "Invalid function parameter type Text at index 0",
            "unwinding panic",
            "ok Integer(2)",
            "misuse Some(ApiMisuse)",
            "wrong number of arguments to function nargs()",
            "wrong number of arguments to function upper()",
            "no such function: nargs",
        ] {
            assert!(
                theirs.iter().any(|line| line.contains(needle)),
                "the scenario must reach {needle:?}: {theirs:?}"
            );
        }
    }

    /// bd-4xgk8: stock's `sqlite3ExprFunctionUsable`. A persistent view's or
    /// trigger's body never calls a DIRECTONLY application function, and
    /// calls one registered without INNOCUOUS only while `trusted_schema` is
    /// ON; TEMP bodies and top-level SQL call anything. Connection A runs the
    /// kinds and the error precedence (a call's own header errors, a missing
    /// column in its argument, the last call's error, and the clauses stock
    /// resolves before ORDER BY and inside FROM win), B renames under OFF
    /// (stock skips the check while renaming), and C re-registers a function
    /// with other flags after its trigger and view were validated.
    macro_rules! udf_trust_scenario {
        ($m:ident) => {{
            use $m::functions::{Aggregate, Context, FunctionFlags, WindowAggregate};
            use $m::types::Value;

            struct Count;

            impl Aggregate<i64, i64> for Count {
                fn init(&self, _ctx: &mut Context<'_>) -> $m::Result<i64> {
                    Ok(0)
                }

                fn step(&self, _ctx: &mut Context<'_>, acc: &mut i64) -> $m::Result<()> {
                    *acc += 1;
                    Ok(())
                }

                fn finalize(&self, _ctx: &mut Context<'_>, acc: Option<i64>) -> $m::Result<i64> {
                    Ok(acc.unwrap_or(0))
                }
            }

            impl WindowAggregate<i64, i64> for Count {
                fn value(&self, acc: Option<&mut i64>) -> $m::Result<i64> {
                    Ok(acc.map_or(0, |acc| *acc))
                }

                fn inverse(&self, _ctx: &mut Context<'_>, acc: &mut i64) -> $m::Result<()> {
                    *acc -= 1;
                    Ok(())
                }
            }

            fn ident(ctx: &Context<'_>) -> $m::Result<Option<i64>> {
                ctx.get(0)
            }

            fn message(error: $m::Error) -> String {
                match error {
                    $m::Error::SqliteFailure(_, Some(msg))
                    | $m::Error::SqlInputError { msg, .. } => {
                        format!("err {msg}")
                    }
                    other => format!("err other {other}"),
                }
            }

            fn rows(conn: &$m::Connection, sql: &str) -> String {
                let read = || -> $m::Result<Vec<String>> {
                    let mut stmt = conn.prepare(sql)?;
                    let mut rows = stmt.query([])?;
                    let mut out = Vec::new();
                    while let Some(row) = rows.next()? {
                        out.push(format!("{:?}", row.get::<_, Value>(0)?));
                    }
                    Ok(out)
                };
                match read() {
                    Ok(values) => format!("{sql}: ok {values:?}"),
                    Err(error) => format!("{sql}: {}", message(error)),
                }
            }

            fn exec(conn: &$m::Connection, sql: &str) -> String {
                match conn.execute(sql, []) {
                    Ok(changed) => format!("{sql}: ok {changed}"),
                    Err(error) => format!("{sql}: {}", message(error)),
                }
            }

            // DDL: `changes()` after it still counts the last DML statement.
            fn ddl(conn: &$m::Connection, sql: &str) -> String {
                match conn.execute_batch(sql) {
                    Ok(()) => format!("{sql}: ok"),
                    Err(error) => format!("{sql}: {}", message(error)),
                }
            }

            let utf8 = FunctionFlags::SQLITE_UTF8;
            let innocuous = utf8 | FunctionFlags::SQLITE_INNOCUOUS;
            let direct = utf8 | FunctionFlags::SQLITE_DIRECTONLY;
            let mut trace = Vec::new();

            // A: every kind, in persistent and TEMP views and triggers.
            let a = $m::Connection::open_in_memory().unwrap();
            for (name, flags) in [
                ("plain", utf8),
                ("inno", innocuous),
                ("direct", direct),
                ("dinno", direct | FunctionFlags::SQLITE_INNOCUOUS),
            ] {
                a.create_scalar_function(name, 1, flags, ident).unwrap();
            }
            for (name, flags) in [("pagg", utf8), ("iagg", innocuous), ("dagg", direct)] {
                a.create_aggregate_function(name, 1, flags, Count).unwrap();
            }
            for (name, flags) in [("pwin", utf8), ("iwin", innocuous)] {
                a.create_window_function(name, 1, flags, Count).unwrap();
            }
            a.execute_batch(
                "CREATE TABLE t(a, b);
                 INSERT INTO t VALUES (1, 2);
                 CREATE TABLE log(x);
                 CREATE VIEW v_plain AS SELECT plain(a) FROM t;
                 CREATE VIEW v_inno AS SELECT inno(a) FROM t;
                 CREATE VIEW v_direct AS SELECT direct(a) FROM t;
                 CREATE VIEW v_dinno AS SELECT dinno(a) FROM t;
                 CREATE VIEW v_where AS SELECT a FROM t WHERE plain(a);
                 CREATE VIEW v_sub AS SELECT (SELECT plain(b) FROM t) FROM t;
                 CREATE VIEW v_pagg AS SELECT pagg(a) FROM t;
                 CREATE VIEW v_iagg AS SELECT iagg(a) FROM t;
                 CREATE VIEW v_dagg AS SELECT dagg(a) FROM t;
                 CREATE VIEW v_pwin AS SELECT pwin(a) OVER () FROM t;
                 CREATE VIEW v_iwin AS SELECT iwin(a) OVER () FROM t;
                 CREATE VIEW v_case AS SELECT PLAIN(a) FROM t;
                 CREATE VIEW v_order AS SELECT a FROM t ORDER BY plain(a);
                 CREATE VIEW v_over AS SELECT * FROM v_plain;
                 CREATE VIEW v_cte AS WITH c(x) AS (SELECT plain(a) FROM t) SELECT x FROM c;
                 CREATE VIEW v_nest AS SELECT plain(direct(a)) FROM t;
                 CREATE VIEW v_nest2 AS SELECT direct(plain(a)) FROM t;
                 CREATE VIEW v_sib AS SELECT plain(a) + direct(a) FROM t;
                 CREATE VIEW v_col AS SELECT plain(nosuch) FROM t;
                 CREATE VIEW v_args AS SELECT plain(a, b) FROM t;
                 CREATE VIEW v_ordpre AS SELECT a FROM t WHERE plain(a) ORDER BY nosuch;
                 CREATE VIEW v_limpre AS SELECT * FROM (SELECT plain(a), nosuch FROM t) LIMIT 1;
                 CREATE VIEW v_limcol AS SELECT a FROM t WHERE plain(a) LIMIT nosuch;
                 CREATE TEMP VIEW tv_plain AS SELECT plain(a) FROM t;
                 CREATE TEMP VIEW tv_direct AS SELECT direct(a) FROM t;
                 CREATE TEMP VIEW tv_outer AS SELECT * FROM v_direct;
                 CREATE TRIGGER tr_plain AFTER INSERT ON t
                   BEGIN INSERT INTO log VALUES (plain(new.a)); END;
                 CREATE TRIGGER tr_when AFTER UPDATE ON t WHEN plain(new.a) > 0
                   BEGIN INSERT INTO log VALUES (-1); END;
                 CREATE TRIGGER tr_direct AFTER DELETE ON t
                   BEGIN INSERT INTO log VALUES (direct(old.a)); END;
                 CREATE TEMP TRIGGER ttr_direct AFTER INSERT ON t
                   BEGIN INSERT INTO log VALUES (direct(new.a) + 100); END;",
            )
            .unwrap();
            trace.push(rows(&a, "PRAGMA trusted_schema"));
            let views_read_when_trusted =
                "v_direct v_dinno v_dagg tv_outer v_nest tv_direct v_plain tv_plain v_over";
            for view in views_read_when_trusted.split_whitespace() {
                trace.push(rows(&a, &format!("SELECT * FROM {view}")));
            }
            trace.push(rows(&a, "SELECT direct(5)"));
            trace.push(exec(&a, "INSERT INTO t VALUES (3, 4)"));
            trace.push(exec(&a, "DELETE FROM t WHERE a = 3"));
            trace.push(rows(&a, "SELECT count(*) FROM t"));
            trace.push(rows(&a, "SELECT x FROM log ORDER BY x"));
            a.execute_batch("PRAGMA trusted_schema = OFF").unwrap();
            let views_read_when_untrusted = "v_plain v_inno v_where v_sub v_pagg v_iagg v_pwin \
                 v_iwin v_case v_order v_over v_cte v_nest v_nest2 v_sib v_col v_args v_ordpre \
                 v_limpre v_limcol tv_plain tv_direct tv_outer";
            for view in views_read_when_untrusted.split_whitespace() {
                trace.push(rows(&a, &format!("SELECT * FROM {view}")));
            }
            trace.push(rows(
                &a,
                "SELECT a FROM t WHERE a IN (SELECT * FROM v_inno)",
            ));
            // tr_plain fired (and was validated) under ON.
            trace.push(exec(&a, "INSERT INTO t VALUES (5, 6)"));
            trace.push(exec(&a, "UPDATE t SET b = 0"));
            trace.push(rows(&a, "SELECT count(*) FROM t WHERE b = 0"));
            trace.push(ddl(&a, "CREATE VIEW v_new AS SELECT plain(a) FROM t"));
            trace.push(rows(&a, "SELECT * FROM v_new"));
            a.execute_batch("PRAGMA trusted_schema = ON").unwrap();
            for view in ["v_plain", "v_new", "v_direct", "v_ordpre", "v_limpre"] {
                trace.push(rows(&a, &format!("SELECT * FROM {view}")));
            }
            trace.push(exec(&a, "INSERT INTO t VALUES (7, 8)"));
            trace.push(rows(&a, "SELECT x FROM log ORDER BY x"));

            // B: ALTER TABLE ... RENAME does not check the bodies' calls.
            let b = $m::Connection::open_in_memory().unwrap();
            for (name, flags) in [("plain", utf8), ("direct", direct)] {
                b.create_scalar_function(name, 1, flags, ident).unwrap();
            }
            b.execute_batch(
                "CREATE TABLE t(a);
                 CREATE TABLE log(x);
                 CREATE VIEW v AS SELECT plain(a) AS p FROM t;
                 CREATE TRIGGER tr AFTER INSERT ON t
                   BEGIN INSERT INTO log VALUES (plain(new.a)); END;
                 CREATE TRIGGER tr_d AFTER DELETE ON t
                   BEGIN INSERT INTO log VALUES (direct(old.a)); END;
                 PRAGMA trusted_schema = OFF;",
            )
            .unwrap();
            for sql in [
                "ALTER TABLE log RENAME TO log2",
                "ALTER TABLE t RENAME TO t2",
                "ALTER TABLE t2 RENAME COLUMN a TO b",
            ] {
                trace.push(ddl(&b, sql));
            }
            trace.push(rows(&b, "SELECT name FROM sqlite_schema ORDER BY name"));
            trace.push(rows(&b, "SELECT * FROM v"));
            trace.push(exec(&b, "INSERT INTO t2 VALUES (1)"));

            // C: a registration's flags reach bodies validated before it.
            let c = $m::Connection::open_in_memory().unwrap();
            let flip = |flags| c.create_scalar_function("flip", 1, flags, ident).unwrap();
            flip(innocuous);
            c.execute_batch(
                "CREATE TABLE t(a);
                 CREATE TABLE log(x);
                 CREATE VIEW v AS SELECT flip(a) FROM t;
                 CREATE TRIGGER tr AFTER INSERT ON t
                   BEGIN INSERT INTO log VALUES (flip(new.a)); END;
                 PRAGMA trusted_schema = OFF;",
            )
            .unwrap();
            trace.push(exec(&c, "INSERT INTO t VALUES (1)"));
            trace.push(exec(&c, "INSERT INTO t VALUES (2)"));
            trace.push(rows(&c, "SELECT * FROM v"));
            flip(utf8);
            trace.push(exec(&c, "INSERT INTO t VALUES (3)"));
            trace.push(rows(&c, "SELECT * FROM v"));
            flip(direct);
            c.execute_batch("PRAGMA trusted_schema = ON").unwrap();
            trace.push(exec(&c, "INSERT INTO t VALUES (4)"));
            trace.push(rows(&c, "SELECT * FROM v"));
            flip(innocuous);
            trace.push(exec(&c, "INSERT INTO t VALUES (5)"));
            trace.push(rows(&c, "SELECT x FROM log ORDER BY x"));
            trace
        }};
    }

    #[test]
    fn schema_sql_calls_follow_function_trust_flags_like_rusqlite_bd_4xgk8() {
        let theirs = udf_trust_scenario!(stock);
        let mine = udf_trust_scenario!(ours);
        for (index, (expected, actual)) in theirs.iter().zip(&mine).enumerate() {
            assert_eq!(actual, expected, "trace step {index}");
        }
        assert_eq!(mine.len(), theirs.len());
        // Non-vacuity: the oracle must refuse each kind, keep the precedence
        // cases' other errors, and read the INNOCUOUS bodies under OFF.
        for needle in [
            "SELECT * FROM v_dinno: err unsafe use of dinno()",
            "SELECT * FROM tv_outer: err unsafe use of direct()",
            "SELECT * FROM v_pwin: err unsafe use of pwin()",
            "SELECT * FROM v_case: err unsafe use of PLAIN()",
            "SELECT * FROM v_nest2: err unsafe use of plain()",
            "SELECT * FROM v_col: err no such column: nosuch",
            "SELECT * FROM v_args: err wrong number of arguments to function plain()",
            "SELECT * FROM v_ordpre: err unsafe use of plain()",
            "SELECT * FROM v_ordpre: err no such column: nosuch",
            "SELECT * FROM v_limpre: err unsafe use of plain()",
            "SELECT * FROM v_limcol: err no such column: nosuch",
            "SELECT * FROM v_iwin: ok [\"Integer(2)\", \"Integer(2)\"]",
            "INSERT INTO t VALUES (5, 6): err unsafe use of plain()",
            "ALTER TABLE t2 RENAME COLUMN a TO b: ok",
            "INSERT INTO t VALUES (3): err unsafe use of flip()",
            "INSERT INTO t VALUES (5): ok 1",
        ] {
            assert!(
                theirs.iter().any(|line| line == needle),
                "the scenario must reach {needle:?}: {theirs:#?}"
            );
        }
    }

    macro_rules! aggregate_scenario {
        ($m:ident, indexed_minmax_scans_all: $indexed_minmax_scans_all:expr) => {{
            use $m::functions::{Aggregate, Context, FunctionFlags};

            struct Sum {
                factor: i64,
            }

            impl Aggregate<i64, Option<i64>> for Sum {
                fn init(&self, ctx: &mut Context<'_>) -> $m::Result<i64> {
                    // Initialization sees the same arguments as the first step.
                    for index in 0..ctx.len() {
                        let _: Option<i64> = ctx.get(index)?;
                    }
                    Ok(0)
                }

                fn step(&self, ctx: &mut Context<'_>, acc: &mut i64) -> $m::Result<()> {
                    for index in 0..ctx.len() {
                        if let Some(value) = ctx.get::<Option<i64>>(index)? {
                            *acc += value * self.factor;
                        }
                    }
                    Ok(())
                }

                fn finalize(
                    &self,
                    ctx: &mut Context<'_>,
                    acc: Option<i64>,
                ) -> $m::Result<Option<i64>> {
                    assert!(ctx.is_empty());
                    Ok(acc)
                }
            }

            struct Calls;

            impl Aggregate<i64, i64> for Calls {
                fn init(&self, _ctx: &mut Context<'_>) -> $m::Result<i64> {
                    Ok(0)
                }

                fn step(&self, _ctx: &mut Context<'_>, acc: &mut i64) -> $m::Result<()> {
                    *acc += 1;
                    Ok(())
                }

                fn finalize(&self, ctx: &mut Context<'_>, acc: Option<i64>) -> $m::Result<i64> {
                    assert!(ctx.is_empty());
                    Ok(acc.unwrap_or(0))
                }
            }

            fn value(conn: &$m::Connection, sql: &str) -> Option<i64> {
                conn.query_row(sql, [], |row| row.get(0)).unwrap()
            }

            let conn = $m::Connection::open_in_memory().unwrap();
            let flags = FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC;
            conn.create_aggregate_function("custom_sum", 1, flags, Sum { factor: 1 })
                .unwrap();
            conn.create_aggregate_function("variadic_sum", -1, flags, Sum { factor: 1 })
                .unwrap();
            conn.create_aggregate_function("count_callbacks", 1, flags, Calls)
                .unwrap();
            conn.execute_batch(
                "CREATE TABLE aggregate_data(grp TEXT, value INTEGER);
                 INSERT INTO aggregate_data VALUES
                     ('a', 1), ('a', 2), ('a', 2), ('b', 3), ('b', NULL);",
            )
            .unwrap();
            for (sql, expected) in [
                ("SELECT custom_sum(value) FROM aggregate_data", Some(8)),
                (
                    "SELECT custom_sum(DISTINCT value) FROM aggregate_data",
                    Some(6),
                ),
                (
                    "SELECT custom_sum(value) FILTER (WHERE value > 1) FROM aggregate_data",
                    Some(7),
                ),
                (
                    "SELECT custom_sum(value) FILTER (WHERE 0) FROM aggregate_data",
                    None,
                ),
                ("SELECT custom_sum(value) FROM aggregate_data WHERE 0", None),
                (
                    "SELECT variadic_sum(value, 10) FROM aggregate_data",
                    Some(58),
                ),
                ("SELECT variadic_sum() FROM aggregate_data", Some(0)),
                (
                    "SELECT count_callbacks(DISTINCT value) FROM aggregate_data",
                    Some(4),
                ),
                (
                    "SELECT count_callbacks(DISTINCT NULL) FROM aggregate_data",
                    Some(1),
                ),
                ("SELECT count_callbacks(NULL) FROM aggregate_data", Some(5)),
            ] {
                assert_eq!(value(&conn, sql), expected, "{sql}");
            }
            let grouped: Vec<(String, Option<i64>)> = conn
                .prepare(
                    "SELECT grp, custom_sum(value) FROM aggregate_data
                     GROUP BY grp ORDER BY grp",
                )
                .unwrap()
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<$m::Result<_>>()
                .unwrap();
            assert_eq!(
                grouped,
                [("a".to_owned(), Some(5)), ("b".to_owned(), Some(3))]
            );
            conn.execute(
                "CREATE TABLE made AS SELECT grp, custom_sum(value) AS s \
                 FROM aggregate_data GROUP BY grp",
                [],
            )
            .unwrap();
            assert_eq!(
                value(&conn, "SELECT max(s) * 10 + min(s) FROM made"),
                Some(53)
            );
            let mut held = conn
                .prepare("SELECT custom_sum(value * ?1) FROM aggregate_data WHERE value >= ?2")
                .unwrap();
            assert_eq!(
                held.query_row([2_i64, 2], |row| row.get::<_, i64>(0))
                    .unwrap(),
                14
            );
            conn.create_aggregate_function("CUSTOM_SUM", 1, flags, Sum { factor: 10 })
                .unwrap();
            assert_eq!(
                held.query_row([2_i64, 2], |row| row.get::<_, i64>(0))
                    .unwrap(),
                140
            );

            // Built-in names, including collated arguments and indexed
            // inputs, must still invoke the registered implementation.
            conn.execute_batch("CREATE INDEX aggregate_values ON aggregate_data(value)")
                .unwrap();
            for name in ["count", "sum"] {
                conn.create_aggregate_function(name, 1, flags, Sum { factor: 10 })
                    .unwrap();
                for argument in ["value", "value COLLATE NOCASE"] {
                    let sql = format!("SELECT {name}({argument}) FROM aggregate_data");
                    assert_eq!(value(&conn, &sql), Some(80), "{sql}");
                }
            }
            for (name, stock_indexed_extremum) in [("min", 10), ("max", 30)] {
                conn.create_aggregate_function(name, 1, flags, Sum { factor: 10 })
                    .unwrap();
                // Non-indexed and collated inputs scan every row in both engines.
                for sql in [
                    format!("SELECT {name}(value COLLATE NOCASE) FROM aggregate_data"),
                    format!("SELECT {name}(value) FROM aggregate_data NOT INDEXED"),
                ] {
                    assert_eq!(value(&conn, &sql), Some(80), "{sql}");
                }
                // On an indexed column, stock SQLite's minMaxQuery matches
                // "min"/"max" by name (not SQLITE_FUNC_MINMAX) and stops after
                // the single extremum row while still invoking our Sum { factor: 10 }
                // callback (yielding 10/30 instead of builtin 1/3). FrankenSQLite
                // disables one-row min/max seeks when min/max is overridden so
                // every row feeds the registered aggregate (yielding 80).
                let sql = format!("SELECT {name}(value) FROM aggregate_data");
                let expected = if $indexed_minmax_scans_all {
                    Some(80)
                } else {
                    Some(stock_indexed_extremum)
                };
                assert_eq!(value(&conn, &sql), expected, "{sql}");
            }

            // Function names are byte-limited, and empty quoted names are legal.
            for name in ["".to_owned(), "x".repeat(255)] {
                conn.create_aggregate_function(name.as_str(), 1, flags, Sum { factor: 1 })
                    .unwrap();
                let sql = format!("SELECT \"{name}\"(value) FROM aggregate_data");
                assert_eq!(value(&conn, &sql), Some(8));
                conn.create_scalar_function(name.as_str(), 1, flags, |ctx| ctx.get::<i64>(0))
                    .unwrap();
                assert_eq!(value(&conn, &format!("SELECT \"{name}\"(7)")), Some(7));
            }
            for name in ["x".repeat(256), "é".repeat(128)] {
                assert_eq!(
                    conn.create_aggregate_function(name.as_str(), 1, flags, Sum { factor: 1 })
                        .unwrap_err()
                        .sqlite_error_code(),
                    Some($m::ErrorCode::ApiMisuse)
                );
                assert_eq!(
                    conn.create_scalar_function(name.as_str(), 1, flags, |_ctx| Ok(0_i64))
                        .unwrap_err()
                        .sqlite_error_code(),
                    Some($m::ErrorCode::ApiMisuse)
                );
            }
            for n_arg in [-2, i32::MAX] {
                assert_eq!(
                    conn.create_aggregate_function("bad_arity", n_arg, flags, Calls)
                        .unwrap_err()
                        .sqlite_error_code(),
                    Some($m::ErrorCode::ApiMisuse)
                );
                assert_eq!(
                    conn.create_scalar_function("bad_arity", n_arg, flags, |_ctx| Ok(0_i64))
                        .unwrap_err()
                        .sqlite_error_code(),
                    Some($m::ErrorCode::ApiMisuse)
                );
            }
            assert!(matches!(
                conn.create_aggregate_function("bad\0name", 1, flags, Calls),
                Err($m::Error::NulError(_))
            ));
            assert!(matches!(
                conn.create_scalar_function("bad\0name", 1, flags, |_ctx| Ok(0_i64)),
                Err($m::Error::NulError(_))
            ));
        }};
    }

    #[test]
    fn user_aggregates_behave_like_rusqlite() {
        aggregate_scenario!(stock, indexed_minmax_scans_all: false);
        aggregate_scenario!(ours, indexed_minmax_scans_all: true);
    }

    /// bd-lgwjd regression from b8e558996: a grouped expression over a NOCASE
    /// column takes the built-in min()/max() extremes under NOCASE (that commit
    /// asked the function registry first, whose built-in compares BINARY), while
    /// an application aggregate registered as max() still replaces the built-in.
    macro_rules! collated_grouped_minmax_scenario {
        ($m:ident, $conn:expr) => {{
            use $m::functions::{Aggregate, Context, FunctionFlags};

            /// The longest text, first on ties: not what any collation's max is.
            struct Longest;

            impl Aggregate<Option<String>, Option<String>> for Longest {
                fn init(&self, _ctx: &mut Context<'_>) -> $m::Result<Option<String>> {
                    Ok(None)
                }

                fn step(&self, ctx: &mut Context<'_>, acc: &mut Option<String>) -> $m::Result<()> {
                    if let Some(value) = ctx.get::<Option<String>>(0)?
                        && acc.as_ref().is_none_or(|best| value.len() > best.len())
                    {
                        *acc = Some(value);
                    }
                    Ok(())
                }

                fn finalize(
                    &self,
                    _ctx: &mut Context<'_>,
                    acc: Option<Option<String>>,
                ) -> $m::Result<Option<String>> {
                    Ok(acc.flatten())
                }
            }

            fn texts(conn: &$m::Connection, sql: &str) -> Vec<String> {
                let mut stmt = conn.prepare(sql).unwrap();
                stmt.query_map([], |row| row.get::<_, Option<String>>(0))
                    .unwrap()
                    .map(|value| value.unwrap().unwrap_or_else(|| "NULL".to_owned()))
                    .collect()
            }

            let conn: $m::Connection = $conn;
            conn.execute_batch(
                "CREATE TABLE prod(name TEXT COLLATE NOCASE, g INTEGER);
                 INSERT INTO prod VALUES ('q1', 1), ('Z1', 1), ('a3', 1), ('bb22', 2), ('B1', 2);",
            )
            .unwrap();
            let queries = [
                "SELECT max(name)||min(name) FROM prod GROUP BY 1=1",
                "SELECT max(name)||'|'||min(name) FROM prod GROUP BY g ORDER BY g",
                "SELECT min(name)||max(name) FROM prod WHERE g = 1 GROUP BY g",
            ];
            let mut trace = Vec::new();
            for sql in queries {
                trace.push(format!("built-in {sql}: {:?}", texts(&conn, sql)));
            }
            conn.create_aggregate_function(
                "max",
                1,
                FunctionFlags::SQLITE_UTF8 | FunctionFlags::SQLITE_DETERMINISTIC,
                Longest,
            )
            .unwrap();
            for sql in queries {
                trace.push(format!("application max {sql}: {:?}", texts(&conn, sql)));
            }
            trace
        }};
    }

    #[test]
    fn grouped_minmax_over_a_nocase_column_matches_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        let expected =
            collated_grouped_minmax_scenario!(stock, stock::Connection::open_in_memory().unwrap());
        // The stock answers this keeper exists for, over all five rows: NOCASE
        // extremes from the built-in (BINARY would give q1B1), and the
        // application's max() once it is registered (the longest text, bb22).
        assert_eq!(
            expected[0],
            "built-in SELECT max(name)||min(name) FROM prod GROUP BY 1=1: [\"Z1a3\"]"
        );
        assert_eq!(
            expected[3],
            "application max SELECT max(name)||min(name) FROM prod GROUP BY 1=1: [\"bb22a3\"]"
        );
        assert_eq!(
            collated_grouped_minmax_scenario!(
                stock,
                stock::Connection::open(temp_path(&dir, "collated-minmax-stock.db")).unwrap()
            ),
            expected
        );
        assert_eq!(
            collated_grouped_minmax_scenario!(ours, ours::Connection::open_in_memory().unwrap()),
            expected
        );
        assert_eq!(
            collated_grouped_minmax_scenario!(
                ours,
                ours::Connection::open(temp_path(&dir, "collated-minmax-fsqlite.db")).unwrap()
            ),
            expected
        );
    }

    // Exercise the same mutable xValue accumulator and xInverse callbacks
    // through both public APIs. xFinal deliberately produces another value
    // so an aggregate call routed through xValue is observable.
    macro_rules! window_scenario {
        ($m:ident) => {{
            use $m::functions::{Aggregate, Context, FunctionFlags, WindowAggregate};

            struct Rolling;

            // (running sum, number of calls to xValue in this partition)
            impl Aggregate<(i64, i64), i64> for Rolling {
                fn init(&self, ctx: &mut Context<'_>) -> $m::Result<(i64, i64)> {
                    assert_eq!(ctx.len(), 1);
                    Ok((0, 0))
                }

                fn step(&self, ctx: &mut Context<'_>, acc: &mut (i64, i64)) -> $m::Result<()> {
                    acc.0 += ctx.get::<i64>(0)?;
                    Ok(())
                }

                fn finalize(
                    &self,
                    ctx: &mut Context<'_>,
                    acc: Option<(i64, i64)>,
                ) -> $m::Result<i64> {
                    assert!(ctx.is_empty());
                    Ok(acc.map_or(-1, |(sum, _)| sum))
                }
            }

            impl WindowAggregate<(i64, i64), i64> for Rolling {
                fn value(&self, acc: Option<&mut (i64, i64)>) -> $m::Result<i64> {
                    Ok(match acc {
                        Some(acc) => {
                            acc.1 += 1;
                            acc.0 + acc.1 * 100
                        }
                        None => -2,
                    })
                }

                fn inverse(&self, ctx: &mut Context<'_>, acc: &mut (i64, i64)) -> $m::Result<()> {
                    acc.0 -= ctx.get::<i64>(0)?;
                    Ok(())
                }
            }

            let conn = $m::Connection::open_in_memory().unwrap();
            conn.create_window_function("rolling", 1, FunctionFlags::SQLITE_UTF8, Rolling)
                .unwrap();
            conn.execute_batch(
                "CREATE TABLE points(g INTEGER, x INTEGER);
                 INSERT INTO points VALUES (1,1), (1,2), (1,4), (2,8);",
            )
            .unwrap();
            for (sql, expected) in [
                (
                    "SELECT rolling(x) OVER (PARTITION BY g ORDER BY x ROWS 1 PRECEDING)
                  FROM points ORDER BY g,x",
                    vec![101, 203, 306, 108],
                ),
                (
                    "SELECT rolling(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING)
                  FROM points ORDER BY x",
                    vec![-2, 101, 202, 304],
                ),
                (
                    "SELECT rolling(x) FROM points GROUP BY g ORDER BY g",
                    vec![7, 8],
                ),
                ("SELECT rolling(x) FROM points WHERE x < 0", vec![-1]),
                ("SELECT rolling(x) OVER () FROM points WHERE x < 0", vec![]),
            ] {
                let rows = conn
                    .prepare(sql)
                    .unwrap()
                    .query_map([], |r| r.get::<_, i64>(0))
                    .unwrap()
                    .collect::<$m::Result<Vec<_>>>()
                    .unwrap();
                assert_eq!(rows, expected, "{sql}");
            }

            // The rows of a frame without EXCLUDE come from xValue, so an
            // error of xFinal has nowhere to go. An EXCLUDE frame and an
            // aggregate call take their values from xFinal.
            struct FailsAtTheEnd;

            impl Aggregate<i64, i64> for FailsAtTheEnd {
                fn init(&self, _: &mut Context<'_>) -> $m::Result<i64> {
                    Ok(0)
                }

                fn step(&self, ctx: &mut Context<'_>, sum: &mut i64) -> $m::Result<()> {
                    *sum += ctx.get::<i64>(0)?;
                    Ok(())
                }

                fn finalize(&self, _: &mut Context<'_>, _: Option<i64>) -> $m::Result<i64> {
                    Err($m::Error::UserFunctionError("no last value".into()))
                }
            }

            impl WindowAggregate<i64, i64> for FailsAtTheEnd {
                fn value(&self, sum: Option<&mut i64>) -> $m::Result<i64> {
                    Ok(sum.map_or(0, |sum| *sum))
                }

                fn inverse(&self, ctx: &mut Context<'_>, sum: &mut i64) -> $m::Result<()> {
                    *sum -= ctx.get::<i64>(0)?;
                    Ok(())
                }
            }

            conn.create_window_function("ending", 1, FunctionFlags::SQLITE_UTF8, FailsAtTheEnd)
                .unwrap();
            for (sql, expected) in [
                (
                    "SELECT ending(x) OVER (ORDER BY x ROWS 1 PRECEDING) FROM points",
                    Some(vec![1, 3, 6, 12]),
                ),
                (
                    "SELECT ending(x) OVER (PARTITION BY g) FROM points",
                    Some(vec![7, 7, 7, 8]),
                ),
                ("SELECT ending(8) OVER ()", Some(vec![8])),
                (
                    "SELECT ending(x) OVER (ORDER BY x ROWS 1 PRECEDING EXCLUDE CURRENT ROW) FROM points",
                    None,
                ),
                ("SELECT ending(x) FROM points", None),
            ] {
                let rows = conn.prepare(sql).and_then(|mut statement| {
                    statement
                        .query_map([], |r| r.get::<_, i64>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                });
                match expected {
                    Some(expected) => assert_eq!(rows.unwrap(), expected, "{sql}"),
                    None => assert_eq!(rows.unwrap_err().to_string(), "no last value", "{sql}"),
                }
            }
        }};
    }

    #[test]
    fn user_window_aggregate_behaves_like_rusqlite() {
        window_scenario!(stock);
        window_scenario!(ours);
    }

    macro_rules! aggregate_lifecycle_scenario {
        ($m:ident) => {{
            use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
            use std::sync::{Arc, Mutex};
            use $m::functions::{Aggregate, Context, FunctionFlags};

            struct Accumulator {
                value: i64,
                drops: Arc<AtomicUsize>,
            }

            impl Drop for Accumulator {
                fn drop(&mut self) {
                    self.drops.fetch_add(1, AtomicOrdering::SeqCst);
                }
            }

            struct FinalValue {
                value: i64,
                fail: bool,
            }

            impl $m::types::ToSql for FinalValue {
                fn to_sql(&self) -> $m::Result<$m::types::ToSqlOutput<'_>> {
                    if self.fail {
                        return Err($m::Error::ToSqlConversionFailure(Box::new(
                            std::io::Error::other("output failure"),
                        )));
                    }
                    Ok($m::types::ToSqlOutput::Owned($m::types::Value::Integer(
                        self.value,
                    )))
                }
            }

            struct Recorder {
                mode: &'static str,
                events: Arc<Mutex<Vec<String>>>,
                drops: Arc<AtomicUsize>,
                // Send but not Sync, just like a valid rusqlite implementation.
                initializations: std::cell::Cell<usize>,
            }

            fn failure(message: &str) -> $m::Error {
                $m::Error::UserFunctionError(Box::new(std::io::Error::other(message.to_owned())))
            }

            impl Aggregate<Accumulator, FinalValue> for Recorder {
                fn init(&self, ctx: &mut Context<'_>) -> $m::Result<Accumulator> {
                    self.initializations.set(self.initializations.get() + 1);
                    assert_eq!(ctx.len(), 1);
                    self.events
                        .lock()
                        .unwrap()
                        .push(format!("init:{}", ctx.get::<i64>(0)?));
                    if self.mode == "init_error" {
                        return Err(failure("init failure"));
                    }
                    assert_ne!(self.mode, "init_panic", "initialization panic");
                    Ok(Accumulator {
                        value: 0,
                        drops: Arc::clone(&self.drops),
                    })
                }

                fn step(&self, ctx: &mut Context<'_>, acc: &mut Accumulator) -> $m::Result<()> {
                    let value: i64 = ctx.get(0)?;
                    self.events.lock().unwrap().push(format!("step:{value}"));
                    acc.value += value;
                    if value == 2 {
                        if matches!(self.mode, "step_error" | "step_and_final_error") {
                            return Err(failure("step failure"));
                        }
                        assert_ne!(self.mode, "step_panic", "step panic");
                    }
                    Ok(())
                }

                fn finalize(
                    &self,
                    ctx: &mut Context<'_>,
                    acc: Option<Accumulator>,
                ) -> $m::Result<FinalValue> {
                    assert!(ctx.is_empty());
                    let value = acc.as_ref().map(|acc| acc.value);
                    self.events.lock().unwrap().push(format!("final:{value:?}"));
                    if matches!(self.mode, "final_error" | "step_and_final_error") {
                        return Err(failure("final failure"));
                    }
                    assert_ne!(self.mode, "final_panic", "finalization panic");
                    Ok(FinalValue {
                        value: value.unwrap_or(0),
                        fail: self.mode == "output_error",
                    })
                }
            }

            let flags = FunctionFlags::SQLITE_UTF8;
            for mode in [
                "success",
                "init_error",
                "init_panic",
                "step_error",
                "step_panic",
                "step_and_final_error",
                "final_error",
                "final_panic",
                "output_error",
                "external_error",
                "empty",
            ] {
                let conn = $m::Connection::open_in_memory().unwrap();
                conn.execute_batch(
                    "CREATE TABLE lifecycle_data(value INTEGER);
                     INSERT INTO lifecycle_data VALUES (1), (2), (3);",
                )
                .unwrap();
                let events = Arc::new(Mutex::new(Vec::new()));
                let drops = Arc::new(AtomicUsize::new(0));
                conn.create_aggregate_function(
                    "record",
                    1,
                    flags,
                    Recorder {
                        mode,
                        events: Arc::clone(&events),
                        drops: Arc::clone(&drops),
                        initializations: std::cell::Cell::new(0),
                    },
                )
                .unwrap();
                conn.create_scalar_function("check_row", 1, flags, |ctx| {
                    let value: i64 = ctx.get(0)?;
                    if value == 2 {
                        return Err(failure("external failure"));
                    }
                    Ok(value)
                })
                .unwrap();
                let sql = match mode {
                    "external_error" => "SELECT record(check_row(value)) FROM lifecycle_data",
                    "empty" => "SELECT record(value) FROM lifecycle_data WHERE 0",
                    _ => "SELECT record(value) FROM lifecycle_data",
                };
                let mut held = conn.prepare(sql).unwrap();
                let result = held.query_row([], |row| row.get::<_, i64>(0));
                if mode == "success" {
                    assert_eq!(result.unwrap(), 6);
                } else if mode == "empty" {
                    assert_eq!(result.unwrap(), 0);
                } else {
                    let error = result.unwrap_err();
                    let expected = if mode.ends_with("panic") {
                        "unwinding panic"
                    } else if mode.starts_with("init") {
                        "init failure"
                    } else if mode.starts_with("step") {
                        "step failure"
                    } else if mode == "output_error" {
                        "output failure"
                    } else if mode == "external_error" {
                        "external failure"
                    } else {
                        "final failure"
                    };
                    assert!(
                        error.to_string().contains(expected),
                        "{mode}: expected {expected:?}, got {error}"
                    );
                }

                // Check before reusing or dropping the prepared statement:
                // finalization cannot be deferred to a future execution.
                let expected: Vec<&str> = match mode {
                    "empty" => vec!["final:None"],
                    "init_error" | "init_panic" => vec!["init:1", "final:None"],
                    "external_error" => vec!["init:1", "step:1", "final:Some(1)"],
                    "step_error" | "step_panic" | "step_and_final_error" => {
                        vec!["init:1", "step:1", "step:2", "final:Some(3)"]
                    }
                    _ => vec!["init:1", "step:1", "step:2", "step:3", "final:Some(6)"],
                };
                assert_eq!(*events.lock().unwrap(), expected, "{mode}");
                let expected_drops =
                    usize::from(!matches!(mode, "empty" | "init_error" | "init_panic"));
                assert_eq!(drops.load(AtomicOrdering::SeqCst), expected_drops, "{mode}");
                drop(held);
                assert_eq!(*events.lock().unwrap(), expected, "after drop: {mode}");
                assert_eq!(drops.load(AtomicOrdering::SeqCst), expected_drops, "{mode}");
            }
        }};
    }

    #[test]
    fn user_aggregate_lifecycles_behave_like_rusqlite() {
        aggregate_lifecycle_scenario!(stock);
        aggregate_lifecycle_scenario!(ours);
    }

    #[test]
    fn aggregate_state_drop_preserves_callback_lifetime_and_finalizes_once() {
        use fsqlite_func::AggregateFunction as _;
        use std::sync::atomic::AtomicUsize;

        struct Cleanup {
            finalized: Arc<AtomicUsize>,
        }

        impl functions::Aggregate<i64, i64> for Cleanup {
            fn init(&self, _ctx: &mut functions::Context<'_>) -> Result<i64> {
                Ok(0)
            }

            fn step(&self, ctx: &mut functions::Context<'_>, acc: &mut i64) -> Result<()> {
                *acc += ctx.get::<i64>(0)?;
                Ok(())
            }

            fn finalize(&self, ctx: &mut functions::Context<'_>, acc: Option<i64>) -> Result<i64> {
                assert!(ctx.is_empty());
                self.finalized.fetch_add(1, Ordering::SeqCst);
                Ok(acc.unwrap_or(0))
            }
        }

        let finalized = Arc::new(AtomicUsize::new(0));
        let adapter = functions::AggregateAdapter::<i64, _, i64>::new(
            "cleanup",
            1,
            Cleanup {
                finalized: Arc::clone(&finalized),
            },
            &Arc::default(),
        );
        // Speculative allocation without any callback must do nothing.
        drop(adapter.initial_state());
        assert_eq!(finalized.load(Ordering::SeqCst), 0);

        let mut completed = adapter.initial_state();
        adapter
            .step(&mut completed, &[SqliteValue::Integer(4)])
            .unwrap();
        assert_eq!(
            adapter.finalize(completed).unwrap(),
            SqliteValue::Integer(4)
        );
        assert_eq!(finalized.load(Ordering::SeqCst), 1);

        let mut abandoned = adapter.initial_state();
        adapter
            .step(&mut abandoned, &[SqliteValue::Integer(7)])
            .unwrap();
        drop(adapter);
        // The state owns the callback until cleanup, even after replacement
        // or destruction of the registry's adapter.
        drop(abandoned);
        assert_eq!(finalized.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn user_function_output_panics_are_contained_during_result_and_cleanup() {
        use fsqlite_func::AggregateFunction as _;
        use std::sync::atomic::AtomicUsize;

        // Outputs need not be Send: conversion and destruction happen on the
        // callback's thread. Keep this regression ours-only because stock's
        // ToSql conversion runs outside its callback panic boundary.
        struct PanickingOutput(Rc<()>);

        impl ToSql for PanickingOutput {
            fn to_sql(&self) -> Result<types::ToSqlOutput<'_>> {
                assert_eq!(Rc::strong_count(&self.0), 1);
                panic!("output conversion panic");
            }
        }

        struct OutputAggregate {
            finalized: Arc<AtomicUsize>,
        }

        impl functions::Aggregate<(), PanickingOutput> for OutputAggregate {
            fn init(&self, _ctx: &mut functions::Context<'_>) -> Result<()> {
                Ok(())
            }

            fn step(&self, _ctx: &mut functions::Context<'_>, _acc: &mut ()) -> Result<()> {
                Ok(())
            }

            fn finalize(
                &self,
                _ctx: &mut functions::Context<'_>,
                _acc: Option<()>,
            ) -> Result<PanickingOutput> {
                self.finalized.fetch_add(1, Ordering::SeqCst);
                Ok(PanickingOutput(Rc::new(())))
            }
        }

        let conn = Connection::open_in_memory().unwrap();
        let flags = functions::FunctionFlags::SQLITE_UTF8;
        conn.create_scalar_function("output_panic", 0, flags, |_ctx| {
            Ok(PanickingOutput(Rc::new(())))
        })
        .unwrap();
        let finalized = Arc::new(AtomicUsize::new(0));
        conn.create_aggregate_function(
            "aggregate_output_panic",
            1,
            flags,
            OutputAggregate {
                finalized: Arc::clone(&finalized),
            },
        )
        .unwrap();
        for sql in ["SELECT output_panic()", "SELECT aggregate_output_panic(1)"] {
            let error = conn
                .query_row(sql, [], |row| row.get::<_, i64>(0))
                .unwrap_err();
            assert!(error.to_string().contains("unwinding panic"), "{error}");
        }
        assert_eq!(finalized.load(Ordering::SeqCst), 1);

        let adapter = functions::AggregateAdapter::<(), _, PanickingOutput>::new(
            "cleanup_output_panic",
            1,
            OutputAggregate {
                finalized: Arc::clone(&finalized),
            },
            &Arc::default(),
        );
        let mut abandoned = adapter.initial_state();
        adapter
            .step(&mut abandoned, &[SqliteValue::Integer(1)])
            .unwrap();
        drop(abandoned);
        assert_eq!(finalized.load(Ordering::SeqCst), 2);
    }

    /// The same caller code exercises collation binding in scalar expressions,
    /// indexes, sorters, and aggregate grouping against both implementations.
    macro_rules! collation_scenario {
        ($m:ident) => {{
            fn text(conn: &$m::Connection, sql: &str) -> Vec<String> {
                conn.prepare(sql)
                    .unwrap()
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<$m::Result<Vec<_>>>()
                    .unwrap()
            }
            fn integer(conn: &$m::Connection, sql: &str) -> i64 {
                conn.query_row(sql, [], |row| row.get(0)).unwrap()
            }

            let conn = $m::Connection::open_in_memory().unwrap();
            conn.create_collation("fold", |left, right| {
                left.to_lowercase().cmp(&right.to_lowercase())
            })
            .unwrap();
            conn.execute_batch(
                "CREATE TABLE items(value TEXT COLLATE fold UNIQUE);
                 INSERT INTO items VALUES ('b'), ('Ä'), ('a');
                 CREATE TABLE duplicates(value TEXT);
                 INSERT INTO duplicates VALUES ('a'), ('A'), ('b'), ('B'), ('Ä'), ('ä');",
            )
            .unwrap();
            assert_eq!(
                text(&conn, "SELECT value FROM items ORDER BY value COLLATE FoLd"),
                ["a", "b", "Ä"]
            );
            assert_eq!(
                text(&conn, "SELECT value FROM items WHERE value = 'B'"),
                ["b"]
            );
            let error = conn
                .execute("INSERT INTO items VALUES ('B')", [])
                .unwrap_err();
            assert_eq!(
                error.sqlite_error_code(),
                Some($m::ErrorCode::ConstraintViolation)
            );
            assert_eq!(integer(&conn, "SELECT count(*) FROM items"), 3);
            assert_eq!(
                text(
                    &conn,
                    "SELECT CAST(count(*) AS TEXT) FROM duplicates
                     GROUP BY value COLLATE fold ORDER BY value COLLATE fold"
                ),
                ["2", "2", "2"]
            );
            assert_eq!(
                integer(
                    &conn,
                    "SELECT count(DISTINCT value COLLATE fold) FROM duplicates"
                ),
                3
            );

            conn.create_collation("switch", str::cmp).unwrap();
            conn.execute_batch(
                "CREATE TABLE collated_items(value TEXT COLLATE switch UNIQUE);
                 INSERT INTO collated_items VALUES ('a'), ('c'), ('b');",
            )
            .unwrap();
            let mut held = conn.prepare("SELECT ?1 COLLATE switch < ?2").unwrap();
            assert_eq!(
                held.query_row(["a", "z"], |row| row.get::<_, i64>(0))
                    .unwrap(),
                1
            );
            conn.create_collation("SWITCH", |left, right| right.cmp(left))
                .unwrap();
            assert_eq!(
                held.query_row(["a", "z"], |row| row.get::<_, i64>(0))
                    .unwrap(),
                0
            );
            conn.execute_batch("REINDEX switch").unwrap();
            assert_eq!(
                text(&conn, "SELECT value FROM collated_items ORDER BY value"),
                ["c", "b", "a"]
            );
            assert_eq!(
                text(
                    &conn,
                    "SELECT min(value COLLATE switch) FROM collated_items"
                ),
                ["c"]
            );
            assert_eq!(
                text(
                    &conn,
                    "SELECT max(value COLLATE switch) FROM collated_items"
                ),
                ["a"]
            );

            assert_eq!(integer(&conn, "SELECT 'x' = 'x ' COLLATE RTRIM"), 1);
            conn.create_collation("RTRIM", str::cmp).unwrap();
            assert_eq!(integer(&conn, "SELECT 'x' = 'x ' COLLATE RTRIM"), 0);
            conn.execute_batch(
                "CREATE TEMP TABLE temp_items(value TEXT COLLATE RTRIM UNIQUE);
                 INSERT INTO temp_items VALUES ('x'), ('x ');",
            )
            .unwrap();
            assert_eq!(
                text(&conn, "SELECT value FROM temp_items ORDER BY value"),
                ["x", "x "]
            );
            assert_eq!(
                integer(
                    &conn,
                    "SELECT count(DISTINCT value COLLATE RTRIM) FROM temp_items"
                ),
                2
            );

            let other = $m::Connection::open_in_memory().unwrap();
            assert!(
                other
                    .query_row("SELECT 'a' COLLATE fold < 'b'", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .is_err()
            );

            conn.remove_collation("FOLD").unwrap();
            conn.remove_collation("nosuch").unwrap();
            for sql in [
                "SELECT 'a' COLLATE fold < 'b'",
                "SELECT value FROM items ORDER BY value",
                "INSERT INTO items VALUES ('c') RETURNING value",
            ] {
                let error = conn
                    .query_row(sql, [], |row| row.get::<_, $m::types::Value>(0))
                    .unwrap_err()
                    .to_string();
                assert!(
                    error.contains("no such collation sequence: fold"),
                    "{sql}: {error}"
                );
            }
            assert_eq!(integer(&conn, "SELECT count(*) FROM duplicates"), 6);
        }};
    }

    #[test]
    fn custom_collations_behave_like_rusqlite() {
        collation_scenario!(stock);
        collation_scenario!(ours);
    }

    macro_rules! collation_boundary_scenario {
        ($m:ident) => {{
            let conn = $m::Connection::open_in_memory().unwrap();
            assert!(matches!(
                conn.create_collation("bad\0name", str::cmp),
                Err($m::Error::NulError(_))
            ));
            let long_name = "x".repeat(256);
            for name in ["", long_name.as_str()] {
                conn.create_collation(name, str::cmp).unwrap();
                let sql = format!("SELECT 'a' COLLATE \"{name}\" < 'z'");
                assert_eq!(
                    conn.query_row(&sql, [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                    1
                );
            }

            conn.create_collation("lossy", str::cmp).unwrap();
            assert_eq!(
                conn.query_row(
                    "SELECT CAST(x'80' AS TEXT) COLLATE lossy = '�'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
                1
            );

            // Cell is Send but not Sync: it must be accepted by this API.
            // Catching the first panic must not poison later comparisons.
            let panicked = std::cell::Cell::new(false);
            conn.create_collation("fragile", move |left, right| {
                assert!(panicked.replace(true), "collation panic on purpose");
                left.cmp(right)
            })
            .unwrap();
            let mut held = conn.prepare("SELECT ?1 COLLATE fragile < ?2").unwrap();
            assert_eq!(
                held.query_row(["z", "a"], |row| row.get::<_, i64>(0))
                    .unwrap(),
                1
            );
            assert_eq!(
                held.query_row(["z", "a"], |row| row.get::<_, i64>(0))
                    .unwrap(),
                0
            );
        }};
    }

    #[test]
    fn custom_collation_boundaries_behave_like_rusqlite() {
        collation_boundary_scenario!(stock);
        collation_boundary_scenario!(ours);
    }

    /// rusqlite code that hits PRIMARY KEY and UNIQUE conflicts, compiled
    /// against module `$m`, on connection `$conn`. Stock words both "UNIQUE
    /// constraint failed: ..."; applications tell them apart only by the
    /// extended code (SQLITE_CONSTRAINT_PRIMARYKEY 1555, _UNIQUE 2067, and
    /// _ROWID 2579 for a hidden rowid), so errors keep their code, extended
    /// code and message (bd-w4pr1.22, bd-w4pr1.32). The
    /// conflict resolutions that must still treat a PRIMARY KEY conflict as a
    /// uniqueness conflict (OR IGNORE, OR REPLACE, UPSERT) are traced with the
    /// rows they leave.
    macro_rules! key_conflict_scenario {
        ($m:ident, $conn:expr) => {{
            use $m::params;
            fn show<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("err {:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(other) => format!("err other {other}"),
                }
            }
            let conn: $m::Connection = $conn;
            let mut trace: Vec<String> = Vec::new();
            let run = |sql: &str| show(conn.execute(sql, []));
            let rows = |sql: &str| {
                show(conn.prepare(sql).and_then(|mut stmt| {
                    stmt.query_map([], |row| row.get::<_, String>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                }))
            };
            conn.execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE);
                 CREATE TABLE tpk(id TEXT PRIMARY KEY, v INTEGER UNIQUE);
                 CREATE TABLE cpk(a INTEGER, b TEXT, v TEXT UNIQUE, PRIMARY KEY(a, b));
                 CREATE TABLE wr(a INTEGER, b TEXT, v TEXT UNIQUE, PRIMARY KEY(a, b))
                     WITHOUT ROWID;
                 CREATE TABLE upk(k TEXT PRIMARY KEY);
                 CREATE UNIQUE INDEX upk_k ON upk(k);
                 CREATE TABLE Hr(a TEXT);
                 CREATE TABLE Ti(id INTEGER PRIMARY KEY, v TEXT);
                 INSERT INTO Hr(rowid, a) VALUES (1, 'x'), (2, 'y');
                 INSERT INTO Ti VALUES (1, 'x');
                 CREATE TEMP TABLE tmp(id TEXT PRIMARY KEY, v TEXT UNIQUE);
                 CREATE TEMP TABLE tmpi(id INTEGER PRIMARY KEY, v TEXT);
                 INSERT INTO t VALUES (1, 'one'), (2, 'two');
                 INSERT INTO tpk VALUES ('a', 1), ('b', 2);
                 INSERT INTO cpk VALUES (1, 'x', 'p'), (1, 'y', 'q');
                 INSERT INTO wr VALUES (1, 'x', 'p'), (1, 'y', 'q');
                 INSERT INTO upk VALUES ('k');
                 INSERT INTO tmp VALUES ('a', 'p');
                 INSERT INTO tmpi VALUES (1, 'p');",
            )
            .unwrap();
            // INTEGER PRIMARY KEY: the rowid is the key.
            trace.push(run("INSERT INTO t VALUES (1, 'dup')"));
            trace.push(show(
                conn.prepare("INSERT INTO t(id, v) VALUES (?1, ?2)")
                    .and_then(|mut stmt| stmt.execute(params![2, "dup"])),
            ));
            trace.push(run("UPDATE t SET id = 1 WHERE id = 2"));
            // Negative: a UNIQUE column of the same table stays _UNIQUE.
            trace.push(run("INSERT INTO t VALUES (3, 'one')"));
            trace.push(run("UPDATE t SET v = 'one' WHERE id = 2"));
            trace.push(run("INSERT OR IGNORE INTO t VALUES (1, 'ignored')"));
            trace.push(run("INSERT OR REPLACE INTO t VALUES (1, 'replaced')"));
            trace.push(run(
                "INSERT INTO t VALUES (2, 'upsert') ON CONFLICT(id) DO UPDATE SET v = excluded.v",
            ));
            trace.push(run(
                "INSERT INTO t VALUES (2, 'nothing') ON CONFLICT(id) DO NOTHING",
            ));
            trace.push(rows(
                "SELECT quote(id) || '|' || quote(v) FROM t ORDER BY id",
            ));
            // A non-integer PRIMARY KEY of a rowid table is an index.
            trace.push(run("INSERT INTO tpk VALUES ('a', 9)"));
            trace.push(show(
                conn.prepare("INSERT INTO tpk VALUES (?1, ?2)")
                    .and_then(|mut stmt| stmt.execute(params!["b", 9])),
            ));
            trace.push(run("UPDATE tpk SET id = 'a' WHERE id = 'b'"));
            trace.push(run("INSERT INTO tpk VALUES ('c', 1)"));
            trace.push(run("INSERT OR IGNORE INTO tpk VALUES ('a', 7)"));
            trace.push(run("INSERT OR REPLACE INTO tpk VALUES ('a', 7)"));
            trace.push(run(
                "INSERT INTO tpk VALUES ('b', 8) ON CONFLICT(id) DO UPDATE SET v = excluded.v",
            ));
            trace.push(rows(
                "SELECT quote(id) || '|' || quote(v) FROM tpk ORDER BY id",
            ));
            // A composite PRIMARY KEY names every key column.
            trace.push(run("INSERT INTO cpk VALUES (1, 'x', 'r')"));
            trace.push(run("INSERT INTO cpk VALUES (2, 'x', 'p')"));
            trace.push(run("INSERT INTO cpk VALUES (1, 'y', 's') \
                 ON CONFLICT(a, b) DO UPDATE SET v = excluded.v"));
            trace.push(rows(
                "SELECT quote(a) || '|' || quote(b) || '|' || quote(v) FROM cpk ORDER BY a, b",
            ));
            // A WITHOUT ROWID table's PRIMARY KEY is the table itself.
            trace.push(run("INSERT INTO wr VALUES (1, 'x', 'r')"));
            trace.push(run("UPDATE wr SET b = 'x' WHERE b = 'y'"));
            trace.push(run("INSERT INTO wr VALUES (2, 'x', 'p')"));
            trace.push(run("INSERT OR IGNORE INTO wr VALUES (1, 'x', 'z')"));
            trace.push(run("INSERT OR REPLACE INTO wr VALUES (1, 'x', 'z')"));
            trace.push(run("INSERT INTO wr VALUES (1, 'y', 'w') \
                 ON CONFLICT(a, b) DO UPDATE SET v = excluded.v"));
            trace.push(rows(
                "SELECT quote(a) || '|' || quote(b) || '|' || quote(v) FROM wr ORDER BY a, b",
            ));
            // Negative: a user's UNIQUE index over the PRIMARY KEY column is
            // newer, so stock checks it first and reports _UNIQUE.
            trace.push(run("INSERT INTO upk VALUES ('k')"));
            // TEMP tables keep their constraints in the in-memory store.
            trace.push(run("INSERT INTO tmp VALUES ('a', 'q')"));
            trace.push(run("INSERT INTO tmp VALUES ('b', 'p')"));
            trace.push(run("INSERT INTO tmpi VALUES (1, 'q')"));
            // A hidden rowid is not a PRIMARY KEY: stock reports
            // SQLITE_CONSTRAINT_ROWID and names it `<declared table>.rowid`,
            // whichever alias or case the statement used (bd-w4pr1.32).
            trace.push(run("INSERT INTO Hr(rowid, a) VALUES (1, 'dup')"));
            trace.push(run("INSERT INTO hr(_ROWID_, a) VALUES (2, 'dup')"));
            trace.push(show(
                conn.prepare("INSERT INTO HR(oid, a) VALUES (?1, ?2)")
                    .and_then(|mut stmt| stmt.execute(params![1, "dup"])),
            ));
            trace.push(run("UPDATE Hr SET rowid = 1 WHERE rowid = 2"));
            trace.push(run(
                "INSERT OR IGNORE INTO Hr(rowid, a) VALUES (1, 'ignored')",
            ));
            trace.push(run(
                "INSERT OR REPLACE INTO Hr(rowid, a) VALUES (2, 'replaced')",
            ));
            trace.push(rows(
                "SELECT rowid || '|' || quote(a) FROM Hr ORDER BY rowid",
            ));
            // Negative: an INTEGER PRIMARY KEY is the rowid and stays a PRIMARY
            // KEY conflict, named after the declared table.
            trace.push(run("INSERT INTO ti VALUES (1, 'dup')"));
            trace.push(show(
                conn.prepare("INSERT INTO TI(id, v) VALUES (?1, ?2)")
                    .and_then(|mut stmt| stmt.execute(params![1, "dup"])),
            ));
            trace
        }};
    }

    #[test]
    fn primary_key_conflicts_report_constraint_primarykey_like_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        let runs = [
            (
                key_conflict_scenario!(stock, stock::Connection::open_in_memory().unwrap()),
                key_conflict_scenario!(ours, ours::Connection::open_in_memory().unwrap()),
            ),
            (
                key_conflict_scenario!(
                    stock,
                    stock::Connection::open(temp_path(&dir, "keys-stock.db")).unwrap()
                ),
                key_conflict_scenario!(
                    ours,
                    ours::Connection::open(temp_path(&dir, "keys-fsqlite.db")).unwrap()
                ),
            ),
        ];
        for (run, (theirs, mine)) in runs.iter().enumerate() {
            for (index, (expected, actual)) in theirs.iter().zip(mine).enumerate() {
                assert_eq!(actual, expected, "run {run} trace step {index}");
            }
            assert_eq!(mine.len(), theirs.len(), "run {run}");
            // The scenario must reach a PRIMARY KEY conflict of every kind and
            // the UNIQUE conflicts that must not turn into one.
            for needle in [
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: t.id")"#,
                r#"err ConstraintViolation 2067 Some("UNIQUE constraint failed: t.v")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: tpk.id")"#,
                r#"err ConstraintViolation 2067 Some("UNIQUE constraint failed: tpk.v")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: cpk.a, cpk.b")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: wr.a, wr.b")"#,
                r#"err ConstraintViolation 2067 Some("UNIQUE constraint failed: wr.v")"#,
                r#"err ConstraintViolation 2067 Some("UNIQUE constraint failed: upk.k")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: tmp.id")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: tmpi.id")"#,
                r#"err ConstraintViolation 2579 Some("UNIQUE constraint failed: Hr.rowid")"#,
                r#"err ConstraintViolation 1555 Some("UNIQUE constraint failed: Ti.id")"#,
            ] {
                assert!(
                    theirs.iter().any(|line| line == needle),
                    "run {run}: the scenario must reach {needle}: {theirs:?}"
                );
            }
        }
    }

    /// rusqlite code whose WHERE clauses carry terms that read no column,
    /// compiled against module `$m`, on connection `$conn` (bd-w4pr1.13.22).
    /// The engine tests such a term once before the scan instead of per row;
    /// every statement must still answer, change rows and fail exactly as
    /// stock does, including a term that raises (stock raises it even when the
    /// table is empty), bound and named parameters, LEFT JOIN ON terms (not
    /// WHERE terms), and `random()`, which must stay per row.
    macro_rules! constant_where_scenario {
        ($m:ident, $conn:expr) => {{
            use $m::{named_params, params};
            fn show<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("err {:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(other) => format!("err other {other}"),
                }
            }
            let conn: $m::Connection = $conn;
            let mut trace: Vec<String> = Vec::new();
            let run = |sql: &str| show(conn.execute(sql, []));
            let rows = |sql: &str| {
                show(conn.prepare(sql).and_then(|mut stmt| {
                    stmt.query_map([], |row| row.get::<_, String>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                }))
            };
            conn.execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
                 CREATE TABLE empty(x);
                 CREATE TABLE u(id INTEGER PRIMARY KEY, t_id INTEGER);
                 INSERT INTO u VALUES (1, 1), (2, 2), (3, 30);",
            )
            .unwrap();
            {
                let mut insert = conn.prepare("INSERT INTO t VALUES (?1, ?2, ?3)").unwrap();
                for id in 1..=60_i64 {
                    insert
                        .execute(params![id, id % 7, format!("r{id}")])
                        .unwrap();
                }
            }
            for sql in [
                "SELECT quote(count(*)) FROM t WHERE 0",
                "SELECT quote(count(*)) FROM t WHERE 1 = 0",
                "SELECT quote(count(*)) FROM t WHERE NULL",
                "SELECT quote(count(*)) FROM t WHERE 1 != 1",
                "SELECT quote(count(*)) FROM t WHERE 1 = 1 AND a > 3",
                "SELECT quote(count(*)) FROM t WHERE abs(-1) = 1 AND id <= 9",
                "SELECT quote(id) FROM t WHERE 0",
                "SELECT quote(id) FROM t WHERE 'abc'",
                "SELECT quote(id) FROM t WHERE 1 = 1 AND a = 2 ORDER BY id",
                "SELECT quote(sum(a)) || '|' || quote(max(b)) || '|' || quote(count(*)) \
                 FROM t WHERE 0",
                "SELECT quote(sum(a)) FROM t WHERE 2 > 1 AND id <= 10",
                // GROUP BY output kept to a bare key (the bare aggregate is read
                // below): an expression over a key or an aggregate fails on a
                // file today (bd-w4pr1.34).
                "SELECT b FROM t WHERE 0 GROUP BY b",
                "SELECT b FROM t WHERE 1 = 1 AND id <= 3 GROUP BY b ORDER BY b",
                "SELECT quote(t.id) || '|' || quote(u.id) FROM t \
                 LEFT JOIN u ON u.t_id = t.id AND 0 WHERE t.id <= 3 ORDER BY t.id",
                "SELECT quote(t.id) || '|' || quote(u.id) FROM t \
                 LEFT JOIN u ON u.t_id = t.id WHERE 0",
                "SELECT quote(count(*)) FROM t WHERE abs(-9223372036854775808)",
                "SELECT quote(count(*)) FROM empty WHERE abs(-9223372036854775808)",
                "SELECT quote(count(*)) FROM t WHERE random() IS NOT NULL",
                // bd-w4pr1.33: every "integer overflow" is SQLITE_ERROR in stock.
                "SELECT quote(sum(x)) FROM (SELECT 9223372036854775807 AS x UNION ALL SELECT 1)",
                "SELECT quote(sum(x) OVER ()) FROM \
                 (SELECT 9223372036854775807 AS x UNION ALL SELECT 1)",
            ] {
                trace.push(rows(sql));
            }
            for sql in [
                "SELECT count(*) FROM t WHERE 0 GROUP BY a",
                "SELECT count(*) FROM t WHERE 1 = 1 AND id <= 14 GROUP BY a ORDER BY a",
            ] {
                trace.push(show(conn.prepare(sql).and_then(|mut stmt| {
                    stmt.query_map([], |row| row.get::<_, i64>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                })));
            }
            for flag in [0_i64, 1] {
                trace.push(show(
                    conn.prepare("SELECT count(*) FROM t WHERE ?1 = 1")
                        .and_then(|mut stmt| {
                            stmt.query_row(params![flag], |row| row.get::<_, i64>(0))
                        }),
                ));
                trace.push(show(
                    conn.prepare("SELECT count(*) FROM t WHERE :on AND a < 2")
                        .and_then(|mut stmt| {
                            stmt.query_row(named_params! {":on": flag}, |row| row.get::<_, i64>(0))
                        }),
                ));
            }
            trace.push(run("UPDATE t SET b = 'zero' WHERE 0"));
            trace.push(run("UPDATE t SET b = 'one' WHERE 1 = 1 AND id = 3"));
            trace.push(run(
                "UPDATE t SET b = 'raise' WHERE abs(-9223372036854775808)",
            ));
            trace.push(run("DELETE FROM t WHERE 1 = 0"));
            trace.push(rows("DELETE FROM t WHERE 0 RETURNING quote(id)"));
            for flag in [0_i64, 1] {
                trace.push(show(
                    conn.prepare("DELETE FROM t WHERE ?1 = 1 AND id > 55")
                        .and_then(|mut stmt| stmt.execute(params![flag])),
                ));
            }
            trace.push(rows(
                "SELECT quote(count(*)) || '|' || quote(sum(id)) || '|' || \
                 group_concat(b, ',') FROM t",
            ));
            trace
        }};
    }

    /// rusqlite code whose prepared GROUP BY result columns are expressions
    /// over a group key or an aggregate (bd-w4pr1.34): on a file database the
    /// code generator refused these at prepare ("not implemented"), so the
    /// statement now runs through the dispatcher. A real error in a GROUP BY
    /// statement must still fail at prepare, exactly as stock reports it.
    macro_rules! group_by_expression_scenario {
        ($m:ident, $conn:expr) => {{
            use $m::params;
            fn show<T: std::fmt::Debug>(result: $m::Result<T>) -> String {
                match result {
                    Ok(value) => format!("ok {value:?}"),
                    Err($m::Error::SqliteFailure(error, message)) => {
                        format!("err {:?} {} {message:?}", error.code, error.extended_code)
                    }
                    Err(other) => format!("err other {other}"),
                }
            }
            let conn: $m::Connection = $conn;
            conn.execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT, n INTEGER);",
            )
            .unwrap();
            {
                let mut insert = conn
                    .prepare("INSERT INTO t VALUES (?1, ?2, ?3, ?4)")
                    .unwrap();
                for id in 1..=40_i64 {
                    insert
                        .execute(params![id, id % 4, format!("k{}", id % 3), id * 10])
                        .unwrap();
                }
            }
            let mut trace: Vec<String> = Vec::new();
            for sql in [
                "SELECT quote(a) || '|' || quote(count(*)) FROM t GROUP BY a ORDER BY a",
                "SELECT a || ':' || count(*) FROM t GROUP BY a",
                "SELECT quote(count(*)) FROM t GROUP BY a ORDER BY a",
                "SELECT upper(b) FROM t GROUP BY b ORDER BY b",
                "SELECT quote(a) || '|' || quote(count(*)) FROM t WHERE 0 GROUP BY a",
                "SELECT (a + 1) || '/' || (sum(n) * 2) || '/' || max(b) FROM t \
                 WHERE id > 5 GROUP BY a ORDER BY a",
                "SELECT b || '=' || total(n) FROM t GROUP BY b HAVING count(*) > 13 ORDER BY b",
            ] {
                trace.push(show(conn.prepare(sql).and_then(|mut stmt| {
                    stmt.query_map([], |row| row.get::<_, String>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                })));
            }
            trace
        }};
    }

    #[test]
    fn group_by_result_expressions_match_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        let runs = [
            (
                group_by_expression_scenario!(stock, stock::Connection::open_in_memory().unwrap()),
                group_by_expression_scenario!(ours, ours::Connection::open_in_memory().unwrap()),
            ),
            (
                group_by_expression_scenario!(
                    stock,
                    stock::Connection::open(temp_path(&dir, "group-expr-stock.db")).unwrap()
                ),
                group_by_expression_scenario!(
                    ours,
                    ours::Connection::open(temp_path(&dir, "group-expr-fsqlite.db")).unwrap()
                ),
            ),
        ];
        for (run, (theirs, mine)) in runs.iter().enumerate() {
            for (index, (expected, actual)) in theirs.iter().zip(mine).enumerate() {
                assert_eq!(actual, expected, "run {run} trace step {index}");
            }
            assert_eq!(mine.len(), theirs.len(), "run {run}");
            // Non-vacuity: the grouped answers are real rows.
            assert!(
                theirs[0].starts_with("ok [\"0|10\""),
                "run {run}: unexpected stock rows {theirs:?}"
            );
        }

        // Negative: on a file, where an uncompilable GROUP BY now falls back
        // to the dispatcher, a real error is still a prepare-time error.
        let conn = ours::Connection::open(temp_path(&dir, "group-expr-negative.db")).unwrap();
        conn.execute_batch("CREATE TABLE t(a INTEGER, b TEXT);")
            .unwrap();
        let Err(error) = conn.prepare("SELECT quote(nosuch) || count(*) FROM t GROUP BY a") else {
            panic!("an unknown column must fail at prepare");
        };
        assert!(
            error.to_string().contains("no such column: nosuch"),
            "unexpected prepare error: {error}"
        );
    }

    /// bd-w4pr1.35: a SELECT that prepare defers to the dispatcher (GROUP BY
    /// on `:memory:`, a view, sqlite_schema, an ordered aggregate, a join the
    /// VDBE does not take) resolves its names at prepare, as stock does, so an
    /// unknown column or table is a prepare error. Every valid deferred shape
    /// must still prepare and answer as stock does.
    macro_rules! deferred_prepare_scenario {
        ($m:ident, $conn:expr) => {{
            let conn: $m::Connection = $conn;
            conn.execute_batch(
                "CREATE TABLE t(id INTEGER PRIMARY KEY, a INTEGER, b TEXT);
                 CREATE TABLE u(k INTEGER, v TEXT);
                 CREATE VIEW tv AS SELECT a, b FROM t;
                 INSERT INTO t(a, b) VALUES (1, 'x'), (2, 'y'), (2, 'z');
                 INSERT INTO u VALUES (2, 'two'), (3, 'three');",
            )
            .unwrap();
            let mut trace: Vec<String> = Vec::new();
            for sql in [
                // Unknown names: each must fail at prepare.
                "SELECT quote(nosuch) || count(*) FROM t GROUP BY a",
                "SELECT nosuch FROM tv",
                "SELECT a, nosuch FROM tv GROUP BY a",
                "SELECT group_concat(b ORDER BY nosuch) FROM t",
                "SELECT name FROM sqlite_schema WHERE nosuch = 1",
                "SELECT t.a FROM t LEFT JOIN u ON u.k = t.nosuch",
                "SELECT t.a FROM t JOIN u ON u.k = t.a GROUP BY u.nosuch",
                "SELECT a FROM t UNION SELECT nosuch FROM u",
                "SELECT a, count(*) FROM nosuch_table GROUP BY a",
                "SELECT max(a), nosuch FROM t",
                // Valid deferred shapes: each must prepare and answer.
                "WITH c AS (SELECT a FROM t) SELECT a, count(*) FROM c GROUP BY a ORDER BY a",
                "SELECT a, count(*) FROM tv GROUP BY a ORDER BY a",
                "SELECT a AS x, count(*) FROM t GROUP BY x ORDER BY x",
                "SELECT a, (SELECT count(*) FROM u WHERE u.k = t.a) FROM t GROUP BY a ORDER BY a",
                "SELECT a FROM t UNION SELECT k FROM u ORDER BY 1",
                "SELECT a, row_number() OVER (ORDER BY id) FROM t ORDER BY id",
                "SELECT group_concat(b, ',' ORDER BY b DESC) FROM t",
                "SELECT t.a, u.v FROM t LEFT JOIN u ON u.k = t.a GROUP BY t.a ORDER BY t.a",
                "SELECT count(*) FROM sqlite_schema WHERE type = 'table'",
                "SELECT max(a), b FROM t",
            ] {
                let outcome = conn.prepare(sql).and_then(|mut stmt| {
                    stmt.query_map([], |row| row.get::<_, $m::types::Value>(0))?
                        .collect::<$m::Result<Vec<_>>>()
                });
                trace.push(match outcome {
                    Ok(rows) => format!("ok {rows:?}"),
                    Err(error) => {
                        let message = error.to_string();
                        ["no such column: ", "no such table: "]
                            .iter()
                            .find_map(|kind| {
                                message.find(kind).map(|at| {
                                    message[at..]
                                        .split_whitespace()
                                        .take(4)
                                        .collect::<Vec<_>>()
                                        .join(" ")
                                })
                            })
                            .unwrap_or_else(|| format!("err {message}"))
                    }
                });
            }
            trace
        }};
    }

    #[test]
    fn deferred_prepared_selects_resolve_names_at_prepare_like_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        let runs = [
            (
                deferred_prepare_scenario!(stock, stock::Connection::open_in_memory().unwrap()),
                deferred_prepare_scenario!(ours, ours::Connection::open_in_memory().unwrap()),
            ),
            (
                deferred_prepare_scenario!(
                    stock,
                    stock::Connection::open(temp_path(&dir, "deferred-stock.db")).unwrap()
                ),
                deferred_prepare_scenario!(
                    ours,
                    ours::Connection::open(temp_path(&dir, "deferred-fsqlite.db")).unwrap()
                ),
            ),
        ];
        for (run, (theirs, mine)) in runs.iter().enumerate() {
            for (index, (expected, actual)) in theirs.iter().zip(mine).enumerate() {
                assert_eq!(actual, expected, "run {run} step {index}");
            }
            assert_eq!(mine.len(), theirs.len(), "run {run}");
            // Non-vacuity: the negatives are prepare errors in stock, the
            // positives answer.
            assert!(
                theirs[0].starts_with("no such column: nosuch"),
                "{theirs:?}"
            );
            assert!(theirs[10].starts_with("ok ["), "{theirs:?}");
        }
    }

    #[test]
    fn constant_where_terms_match_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        let runs = [
            (
                constant_where_scenario!(stock, stock::Connection::open_in_memory().unwrap()),
                constant_where_scenario!(ours, ours::Connection::open_in_memory().unwrap()),
            ),
            (
                constant_where_scenario!(
                    stock,
                    stock::Connection::open(temp_path(&dir, "const-where-stock.db")).unwrap()
                ),
                constant_where_scenario!(
                    ours,
                    ours::Connection::open(temp_path(&dir, "const-where-fsqlite.db")).unwrap()
                ),
            ),
        ];
        for (run, (theirs, mine)) in runs.iter().enumerate() {
            for (index, (expected, actual)) in theirs.iter().zip(mine).enumerate() {
                assert_eq!(actual, expected, "run {run} trace step {index}");
            }
            assert_eq!(mine.len(), theirs.len(), "run {run}");
            // The comparison must cover the shapes that matter: a constant-false
            // count that still returns its row, a raised term, and a filtered
            // DELETE that really deleted rows.
            for needle in [
                r#"ok ["0"]"#,
                "ok []",
                "err Unknown 1 Some(\"integer overflow\")",
                "ok 5",
                "ok 0",
            ] {
                assert!(
                    theirs.iter().any(|line| line == needle),
                    "run {run}: the scenario must reach {needle}: {theirs:?}"
                );
            }
        }
    }

    /// The drop-in promise: a file rusqlite wrote opens here, takes writes,
    /// and opens again in rusqlite with every row and a clean integrity check.
    #[test]
    fn database_files_move_between_rusqlite_and_fsqlite() {
        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "shared.db");
        {
            let stock = rusqlite::Connection::open(&path).unwrap();
            stock
                .execute_batch(
                    "CREATE TABLE item(id INTEGER PRIMARY KEY, name TEXT, qty INTEGER);
                     CREATE INDEX item_name ON item(name);",
                )
                .unwrap();
            for i in 0..500_i64 {
                stock
                    .execute(
                        "INSERT INTO item(name, qty) VALUES (?1, ?2)",
                        rusqlite::params![format!("item-{i}"), i % 7],
                    )
                    .unwrap();
            }
        }
        {
            let mut conn = Connection::open(&path).unwrap();
            let total: i64 = conn
                .query_row(
                    "SELECT sum(qty) FROM item WHERE name LIKE 'item-1%'",
                    [],
                    |row| row.get(0),
                )
                .unwrap();
            let expected: i64 = (0..500_i64)
                .filter(|i| format!("item-{i}").starts_with("item-1"))
                .map(|i| i % 7)
                .sum();
            assert_eq!(total, expected);
            let tx = conn.transaction().unwrap();
            {
                let mut insert = tx
                    .prepare("INSERT INTO item(name, qty) VALUES (?1, ?2)")
                    .unwrap();
                for i in 500..800_i64 {
                    insert.execute(params![format!("item-{i}"), i % 7]).unwrap();
                }
            }
            tx.execute("UPDATE item SET qty = qty * 10 WHERE id % 50 = 0", [])
                .unwrap();
            tx.commit().unwrap();
            conn.close().map_err(|(_, error)| error).unwrap();
        }
        let stock = rusqlite::Connection::open(&path).unwrap();
        let check: String = stock
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(check, "ok");
        let (count, qty): (i64, i64) = stock
            .query_row("SELECT count(*), sum(qty) FROM item", [], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .unwrap();
        let expected_qty: i64 = (0..800_i64)
            .map(|i| {
                if (i + 1) % 50 == 0 {
                    (i % 7) * 10
                } else {
                    i % 7
                }
            })
            .sum();
        assert_eq!((count, qty), (800, expected_qty));
        let by_index: i64 = stock
            .query_row("SELECT qty FROM item WHERE name = 'item-799'", [], |row| {
                row.get(0)
            })
            .unwrap();
        // item-799 is id 800: 799 % 7 = 1, multiplied by 10 (id % 50 == 0).
        assert_eq!(by_index, 10);
    }

    /// bd-w4pr1.21: resetting a database the SQLite way (deleting the file
    /// and its -wal, -shm and -journal) must let the path be used again, even
    /// though FrankenSQLite's own sidecars stay behind.
    #[test]
    fn a_database_deleted_the_sqlite_way_can_be_created_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "reset.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE old(x); INSERT INTO old VALUES (1), (2), (3);")
                .unwrap();
        }
        for suffix in ["", "-wal", "-shm", "-journal"] {
            let file = format!("{path}{suffix}");
            if std::path::Path::new(&file).exists() {
                std::fs::remove_file(&file).unwrap();
            }
        }
        {
            let conn = Connection::open(&path).expect("a deleted database is created again");
            let tables: i64 = conn
                .query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))
                .unwrap();
            assert_eq!(tables, 0, "the recreated database starts empty");
            conn.execute_batch("CREATE TABLE fresh(y); INSERT INTO fresh VALUES ('new');")
                .unwrap();
        }
        let conn = Connection::open(&path).expect("the recreated database opens again");
        let value: String = conn
            .query_row("SELECT y FROM fresh", [], |row| row.get(0))
            .unwrap();
        assert_eq!(value, "new");
        assert!(
            conn.query_row("SELECT count(*) FROM old", [], |row| row.get::<_, i64>(0))
                .is_err(),
            "nothing of the deleted database comes back"
        );
    }

    /// Only the main file was deleted, and what is left of the WAL or the
    /// journal is empty: a process that died with the database open leaves
    /// that, and CPython's own `sqlite3` tests delete just the main file. It
    /// holds nothing, so the path can be used again. One byte in either still
    /// refuses the open, because it might be committed data.
    #[test]
    fn an_empty_wal_or_journal_does_not_block_a_deleted_database() {
        for suffix in ["-wal", "-journal"] {
            let dir = tempfile::tempdir().unwrap();
            let path = temp_path(&dir, "left.db");
            {
                let conn = Connection::open(&path).unwrap();
                conn.execute_batch("CREATE TABLE old(x); INSERT INTO old VALUES (1);")
                    .unwrap();
            }
            std::fs::remove_file(&path).unwrap();
            let left = format!("{path}{suffix}");

            std::fs::write(&left, b"x").unwrap();
            assert!(
                Connection::open(&path).is_err(),
                "a {suffix} with content must refuse the open"
            );
            assert!(!std::path::Path::new(&path).exists());
            assert_eq!(std::fs::read(&left).unwrap(), b"x");

            std::fs::write(&left, b"").unwrap();
            {
                let conn = Connection::open(&path)
                    .unwrap_or_else(|error| panic!("beside an empty {suffix}: {error}"));
                conn.execute_batch("CREATE TABLE fresh(y); INSERT INTO fresh VALUES (7);")
                    .unwrap();
            }
            let conn = Connection::open(&path).unwrap();
            let names: String = conn
                .query_row("SELECT group_concat(name) FROM sqlite_master", [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(names, "fresh", "beside an empty {suffix}");
        }
    }

    #[test]
    fn dropping_a_connection_rolls_back_its_open_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "drop.db");
        {
            let conn = Connection::open(&path).unwrap();
            conn.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
                .unwrap();
            conn.execute_batch("BEGIN; INSERT INTO t VALUES (2);")
                .unwrap();
            assert!(!conn.is_autocommit());
        }
        let conn = Connection::open(&path).unwrap();
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1, "the uncommitted row must not survive the drop");
    }

    // An idle connection and retained snapshots have different consequences
    // for sole-writer commits: one open sibling leaves a commit on the
    // synchronous path (bd-mh7cs), two send it to the group path. Neither
    // moves a sibling's snapshot. Cover them plus the single-handle case.
    #[test]
    fn blocking_wal_sole_writer_yields_to_a_peer_snapshot()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        // A tracing dispatcher in any other test can disable this route
        // process-wide. Isolate the real blocking connection and require
        // its readback marker, so an unmatched child filter cannot pass.
        const CHILD: &str = "FSQLITE_TEST_BLOCKING_WAL_SNAPSHOT";
        if std::env::var(CHILD).as_deref() != Ok("child") {
            let output = std::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "blocking::tests::blocking_wal_sole_writer_yields_to_a_peer_snapshot",
                    "--nocapture",
                ])
                .env(CHILD, "child")
                .output()?;
            assert!(
                output.status.success()
                    && String::from_utf8_lossy(&output.stderr).contains("blocking WAL verified"),
                "missing blocking WAL receipt: {output:?}"
            );
            return Ok(());
        }
        let dir = tempfile::tempdir()?;
        let path = temp_path(&dir, "blocking-wal.db");
        let settings = "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;";
        {
            let writer = Connection::open(&path)?;
            writer.execute_batch(settings)?;
            writer.execute_batch("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);")?;
            let conn = writer.as_async();
            // Exercise the explicit connection route as well as the WAL
            // pager path used for commits after prepared statements.
            let write = |id: i64| -> fsqlite_error::Result<()> {
                block_on(conn.query("BEGIN;"))?;
                block_on(conn.query(&format!("INSERT INTO t VALUES({id}, {});", id * 7)))?;
                block_on(conn.query("COMMIT;"))?;
                Ok(())
            };
            for id in 1..=32 {
                write(id)?;
            }
            #[cfg(debug_assertions)]
            let hits = (
                conn.sync_explicit_begin_completed_count(),
                conn.sync_explicit_commit_completed_count(),
                conn.stmt_microbatch_counters(),
            );

            let peer = Connection::open(&path)?;
            peer.execute_batch(settings)?;
            let count = || peer.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0));
            peer.execute_batch("BEGIN")?;
            assert_eq!(count()?, 32);
            write(33)?;
            assert_eq!(count()?, 32);
            #[cfg(debug_assertions)]
            assert_eq!(conn.sync_explicit_commit_completed_count(), hits.1 + 1);
            peer.execute_batch("ROLLBACK")?;
            assert_eq!(count()?, 33);
            let mut insert = writer.prepare("INSERT INTO t VALUES(?1, ?2)")?;
            writer.execute_batch("BEGIN")?;
            assert_eq!(insert.execute([34, 999])?, 1);
            writer.execute_batch("ROLLBACK")?;
            write(34)?;
            assert_eq!(count()?, 34);
            // A limited operation must fall back even after the peer left.
            #[cfg(debug_assertions)]
            let before_limited = conn.sync_explicit_commit_completed_count();
            {
                let limited = conn.root_cx().cleanup_scope();
                let _binding = conn.bind_operation_cx(&limited);
                write(35)?;
            }
            #[cfg(debug_assertions)]
            assert_eq!(conn.sync_explicit_commit_completed_count(), before_limited);
            // Cancellation is scoped to one operation. The next writer
            // must be able to reuse this key and the connection.
            block_on(conn.execute("BEGIN CONCURRENT"))?;
            assert_eq!(insert.execute([36, 999])?, 1);
            {
                let cancelled = conn.root_cx().create_child();
                cancelled.cancel();
                let _binding = conn.bind_operation_cx(&cancelled);
                assert!(block_on(conn.execute("COMMIT")).is_err());
            }
            if !writer.is_autocommit() {
                writer.execute_batch("ROLLBACK")?;
            }
            assert_eq!(count()?, 35);
            write(36)?;
            assert_eq!(count()?, 36);

            for id in 37..=68 {
                block_on(conn.execute("BEGIN CONCURRENT"))?;
                assert_eq!(insert.execute([id, id * 7])?, 1);
                block_on(conn.execute("COMMIT"))?;
            }
            peer.execute_batch("BEGIN")?;
            assert_eq!(count()?, 68);
            let second = Connection::open(&path)?;
            second.execute_batch(settings)?;
            let second_count =
                || second.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0));
            second.execute_batch("BEGIN")?;
            assert_eq!(second_count()?, 68);
            #[cfg(debug_assertions)]
            let before_second = conn.sync_explicit_commit_completed_count();
            block_on(conn.execute("BEGIN CONCURRENT"))?;
            assert_eq!(insert.execute([69, 69 * 7])?, 1);
            block_on(conn.execute("COMMIT"))?;
            #[cfg(debug_assertions)]
            assert_eq!(conn.sync_explicit_commit_completed_count(), before_second);
            assert_eq!((count()?, second_count()?), (68, 68));
            second.execute_batch("ROLLBACK")?;
            assert_eq!(second_count()?, 69);
            peer.execute_batch("ROLLBACK")?;
            assert_eq!(count()?, 69);
            #[cfg(debug_assertions)]
            assert!(
                hits.0 >= 24 && hits.1 >= 24,
                "sync BEGIN, COMMIT and microbatch counters {hits:?}"
            );
        }
        let stock = stock::Connection::open(&path)?;
        let rows = stock
            .prepare("SELECT id, v FROM t ORDER BY id")?
            .query_map([], |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)))?
            .collect::<stock::Result<Vec<_>>>()?;
        assert_eq!(rows, (1..=69).map(|id| (id, id * 7)).collect::<Vec<_>>());
        let integrity: String = stock.query_row("PRAGMA integrity_check", [], |row| row.get(0))?;
        assert_eq!(integrity, "ok");
        eprintln!("blocking WAL verified");
        Ok(())
    }

    /// Compile the same nesting and migration-style rollback code against
    /// both APIs, then compare all intermediate rows and transaction states.
    #[test]
    fn savepoint_scopes_match_rusqlite() {
        macro_rules! savepoint_scenario {
            ($m:ident, $path:expr) => {{
                fn snapshot(conn: &$m::Connection) -> (bool, Vec<i64>) {
                    let values = conn
                        .prepare("SELECT id FROM item ORDER BY id")
                        .unwrap()
                        .query_map([], |row| row.get(0))
                        .unwrap()
                        .collect::<$m::Result<Vec<_>>>()
                        .unwrap();
                    (conn.is_autocommit(), values)
                }
                let mut conn = $m::Connection::open($path).unwrap();
                conn.execute_batch(
                    "CREATE TABLE item(id INTEGER PRIMARY KEY); INSERT INTO item VALUES (0);",
                )
                .unwrap();
                let mut trace = Vec::new();
                {
                    let mut tx = conn.transaction().unwrap();
                    tx.execute("INSERT INTO item VALUES (1)", []).unwrap();
                    {
                        let mut outer = tx.savepoint().unwrap();
                        assert_eq!(outer.drop_behavior(), $m::DropBehavior::Rollback);
                        outer.execute("INSERT INTO item VALUES (2)", []).unwrap();
                        {
                            let inner = outer.savepoint().unwrap();
                            inner.execute("INSERT INTO item VALUES (3)", []).unwrap();
                            inner.commit().unwrap();
                        }
                        trace.push(snapshot(&outer));
                        outer.rollback().unwrap();
                        trace.push(snapshot(&outer));
                        outer.execute("INSERT INTO item VALUES (4)", []).unwrap();
                        outer.rollback().unwrap();
                        trace.push(snapshot(&outer));
                        outer.execute("INSERT INTO item VALUES (5)", []).unwrap();
                        {
                            let mut named = outer.savepoint_with_name("same name").unwrap();
                            named.execute("INSERT INTO item VALUES (6)", []).unwrap();
                            {
                                let nested = named.savepoint_with_name("same name").unwrap();
                                nested.execute("INSERT INTO item VALUES (7)", []).unwrap();
                                // Only the most recent savepoint with this name rolls back.
                            }
                            trace.push(snapshot(&named));
                            named.commit().unwrap();
                        }
                        outer.commit().unwrap();
                    }
                    trace.push(snapshot(&tx));
                    tx.rollback().unwrap();
                }
                trace.push(snapshot(&conn));
                {
                    let sp = conn
                        .savepoint_with_name("migration\"; DROP TABLE item; --")
                        .unwrap();
                    sp.execute("INSERT INTO item VALUES (10)", []).unwrap();
                    sp.commit().unwrap();
                }
                trace.push(snapshot(&conn));
                {
                    let sp = conn.savepoint().unwrap();
                    sp.execute("INSERT INTO item VALUES (11)", []).unwrap();
                }
                trace.push(snapshot(&conn));
                {
                    let mut sp = $m::Savepoint::new(&mut conn).unwrap();
                    sp.execute("INSERT INTO item VALUES (12)", []).unwrap();
                    sp.set_drop_behavior($m::DropBehavior::Commit);
                    sp.finish().unwrap();
                }
                trace.push(snapshot(&conn));
                {
                    let mut sp = $m::Savepoint::with_name(&mut conn, "manual").unwrap();
                    sp.execute("INSERT INTO item VALUES (13)", []).unwrap();
                    sp.set_drop_behavior($m::DropBehavior::Ignore);
                    sp.finish().unwrap();
                }
                trace.push(snapshot(&conn));
                conn.execute_batch("ROLLBACK TO manual; RELEASE manual")
                    .unwrap();
                trace.push(snapshot(&conn));
                {
                    let mut outer = conn.savepoint().unwrap();
                    outer.execute("INSERT INTO item VALUES (14)", []).unwrap();
                    let inner = outer.savepoint().unwrap();
                    inner.execute("INSERT INTO item VALUES (15)", []).unwrap();
                    inner.commit().unwrap();
                    // A released child is still undone when its parent rolls back.
                }
                trace.push(snapshot(&conn));
                {
                    let mut tx = conn.transaction().unwrap();
                    let sp = tx.savepoint_with_name("migration step").unwrap();
                    sp.execute("INSERT INTO item VALUES (16)", []).unwrap();
                    sp.finish().unwrap();
                    tx.commit().unwrap();
                }
                trace.push(snapshot(&conn));
                conn.close().map_err(|(_, error)| error).unwrap();
                trace
            }};
        }

        let dir = tempfile::tempdir().unwrap();
        for file_backed in [false, true] {
            let theirs = savepoint_scenario!(
                stock,
                if file_backed {
                    temp_path(&dir, "savepoints-stock.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            let mine = savepoint_scenario!(
                ours,
                if file_backed {
                    temp_path(&dir, "savepoints-fsqlite.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            assert_eq!(mine, theirs, "file_backed={file_backed}");
            assert_eq!(mine.last(), Some(&(true, vec![0, 10, 12])));
        }
        // Reopen through stock SQLite to verify that outer releases persist
        // only the surviving rows and leave a usable, valid database file.
        let conn = rusqlite::Connection::open(temp_path(&dir, "savepoints-fsqlite.db")).unwrap();
        let rows: Vec<i64> = conn
            .prepare("SELECT id FROM item ORDER BY id")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(rows, [0, 10, 12]);
        assert_eq!(
            conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
    }

    #[test]
    fn failed_savepoint_release_cleans_up_like_rusqlite() {
        macro_rules! failed_release {
            ($m:ident, $path:expr) => {{
                let mut conn = $m::Connection::open($path).unwrap();
                conn.execute_batch(
                    "PRAGMA foreign_keys = ON;
                     CREATE TABLE parent(id INTEGER PRIMARY KEY);
                     CREATE TABLE child(pid REFERENCES parent(id)
                         DEFERRABLE INITIALLY DEFERRED);",
                )
                .unwrap();
                let sp = conn.savepoint().unwrap();
                sp.execute("INSERT INTO child VALUES (99)", []).unwrap();
                let error = sp.commit().unwrap_err();
                let after_error = (
                    error.sqlite_error().unwrap().extended_code,
                    conn.is_autocommit(),
                    conn.query_row("SELECT count(*) FROM child", [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                );
                // Releasing a nested savepoint must defer the FK check until
                // the enclosing transaction commits, allowing it to repair it.
                let mut tx = conn.transaction().unwrap();
                let sp = tx.savepoint().unwrap();
                sp.execute("INSERT INTO child VALUES (1)", []).unwrap();
                sp.commit().unwrap();
                tx.execute("INSERT INTO parent VALUES (1)", []).unwrap();
                tx.commit().unwrap();
                (
                    after_error,
                    conn.query_row("SELECT count(*) FROM child", [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                )
            }};
        }
        let dir = tempfile::tempdir().unwrap();
        for file_backed in [false, true] {
            let theirs = failed_release!(
                stock,
                if file_backed {
                    temp_path(&dir, "failed-release-stock.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            let mine = failed_release!(
                ours,
                if file_backed {
                    temp_path(&dir, "failed-release-fsqlite.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            assert_eq!(theirs, ((787, true, 0), 1));
            assert_eq!(mine, theirs, "file_backed={file_backed}");
        }
    }

    /// A failed COMMIT consumes the Rust transaction, but SQLite leaves the
    /// SQL transaction open. Its drop policy must still clean up that work.
    #[test]
    fn failed_transaction_commit_obeys_drop_policy() {
        macro_rules! failed_commit {
            ($m:ident, $path:expr) => {{
                let mut conn = $m::Connection::open($path).unwrap();
                conn.execute_batch(
                    "PRAGMA foreign_keys = ON;
                     CREATE TABLE parent(id INTEGER PRIMARY KEY);
                     CREATE TABLE child(pid REFERENCES parent(id)
                         DEFERRABLE INITIALLY DEFERRED);
                     INSERT INTO parent VALUES (1);
                     INSERT INTO child VALUES (1);",
                )
                .unwrap();
                let mut trace = Vec::new();
                for behavior in [
                    $m::DropBehavior::Rollback,
                    $m::DropBehavior::Commit,
                    $m::DropBehavior::Ignore,
                ] {
                    let mut tx = conn.transaction().unwrap();
                    tx.set_drop_behavior(behavior);
                    tx.execute("INSERT INTO child VALUES (99)", []).unwrap();
                    let error = tx.commit().unwrap_err();
                    let rows: i64 = conn
                        .query_row("SELECT count(*) FROM child", [], |row| row.get(0))
                        .unwrap();
                    trace.push((
                        error.sqlite_error().unwrap().extended_code,
                        conn.is_autocommit(),
                        rows,
                    ));
                    if !conn.is_autocommit() {
                        conn.execute_batch("ROLLBACK").unwrap();
                    }
                    // A failed commit must not strand the connection: the
                    // next valid transaction can both begin and commit.
                    let tx = conn.transaction().unwrap();
                    tx.execute("INSERT INTO parent VALUES (2)", []).unwrap();
                    tx.execute("INSERT INTO child VALUES (2)", []).unwrap();
                    tx.commit().unwrap();
                    conn.execute_batch(
                        "DELETE FROM child WHERE pid = 2; DELETE FROM parent WHERE id = 2;",
                    )
                    .unwrap();
                }
                trace
            }};
        }

        let dir = tempfile::tempdir().unwrap();
        for file_backed in [false, true] {
            let theirs = failed_commit!(
                stock,
                if file_backed {
                    temp_path(&dir, "failed-commit-stock.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            let mine = failed_commit!(
                ours,
                if file_backed {
                    temp_path(&dir, "failed-commit-fsqlite.db")
                } else {
                    ":memory:".to_owned()
                }
            );
            assert_eq!(
                theirs,
                [(787, true, 1), (787, true, 1), (787, false, 2)],
                "stock must distinguish cleanup from an explicit Ignore policy"
            );
            assert_eq!(mine, theirs, "file_backed={file_backed}");
        }
    }

    /// bd-a85uz: a connection is `Send` and not `Sync`, as rusqlite's is. The
    /// second check is a compile-time negative: if `Connection` were `Sync`,
    /// both impls of `AmbiguousIfSync` would apply and `_` could not be
    /// inferred.
    #[test]
    fn connection_is_send_and_not_sync_like_rusqlite() {
        fn assert_send<T: Send>() {}
        trait AmbiguousIfSync<A> {
            fn some_item() {}
        }
        impl<T: ?Sized> AmbiguousIfSync<()> for T {}
        struct IsSync;
        impl<T: ?Sized + Sync> AmbiguousIfSync<IsSync> for T {}

        assert_send::<stock::Connection>();
        assert_send::<ours::Connection>();
        <stock::Connection as AmbiguousIfSync<_>>::some_item();
        <ours::Connection as AmbiguousIfSync<_>>::some_item();
    }

    /// Opens a connection on one thread, moves it with an open transaction
    /// and a warm statement cache to a second, and drops it on a third.
    macro_rules! moved_connection_scenario {
        ($m:ident, $path:expr) => {{
            let path: String = $path;
            let mut trace: Vec<String> = Vec::new();
            let (conn, line) = std::thread::spawn(move || {
                let conn = $m::Connection::open(&path).unwrap();
                conn.execute_batch(
                    "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b INTEGER);
                     CREATE INDEX t_b ON t(b);
                     CREATE TABLE audit(n INTEGER);
                     CREATE TRIGGER t_ins AFTER INSERT ON t
                         BEGIN INSERT INTO audit VALUES (new.id); END;
                     BEGIN;",
                )
                .unwrap();
                {
                    let mut insert = conn
                        .prepare_cached("INSERT INTO t(a, b) VALUES (?1, ?2)")
                        .unwrap();
                    for i in 0..50_i64 {
                        insert.execute((format!("a{i}"), i % 7)).unwrap();
                    }
                }
                let line = format!(
                    "a rowid={} changes={}",
                    conn.last_insert_rowid(),
                    conn.changes()
                );
                (conn, line)
            })
            .join()
            .unwrap();
            trace.push(line);
            // Another connection on the second thread writes first: state the
            // moved connection kept per thread, not per connection, would
            // show up here as the other connection's rowid or change count.
            let (conn, line) = std::thread::spawn(move || {
                let other = $m::Connection::open_in_memory().unwrap();
                other
                    .execute_batch(
                        "CREATE TABLE o(id INTEGER PRIMARY KEY);
                         INSERT INTO o VALUES (9001), (9002), (9003);",
                    )
                    .unwrap();
                let mut line = format!(
                    "b other rowid={} changes={}; moved rowid={} changes={} select={}",
                    other.last_insert_rowid(),
                    other.changes(),
                    conn.last_insert_rowid(),
                    conn.changes(),
                    conn.query_row("SELECT last_insert_rowid()", [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .unwrap(),
                );
                {
                    let mut insert = conn
                        .prepare_cached("INSERT INTO t(a, b) VALUES (?1, ?2)")
                        .unwrap();
                    for i in 50..100_i64 {
                        insert.execute((format!("a{i}"), i % 7)).unwrap();
                    }
                }
                conn.execute_batch("COMMIT").unwrap();
                line.push_str(&format!(
                    "; rows={} rowid={}",
                    conn.query_row("SELECT count(*) FROM t", [], |row| row.get::<_, i64>(0))
                        .unwrap(),
                    conn.last_insert_rowid(),
                ));
                (conn, line)
            })
            .join()
            .unwrap();
            trace.push(line);
            let line = std::thread::spawn(move || {
                let by_b: Vec<(i64, i64)> = {
                    let mut by_b = conn
                        .prepare_cached("SELECT count(*), sum(id) FROM t WHERE b = ?1")
                        .unwrap();
                    (0..7_i64)
                        .map(|b| {
                            by_b.query_row([b], |row| Ok((row.get(0)?, row.get(1)?)))
                                .unwrap()
                        })
                        .collect()
                };
                let audit: i64 = conn
                    .query_row("SELECT count(*) FROM audit", [], |row| row.get(0))
                    .unwrap();
                let integrity: String = conn
                    .query_row("PRAGMA integrity_check", [], |row| row.get(0))
                    .unwrap();
                drop(conn);
                format!("c {by_b:?} audit={audit} integrity={integrity}")
            })
            .join()
            .unwrap();
            trace.push(line);
            trace
        }};
    }

    /// bd-a85uz: a connection moved between threads mid-transaction keeps
    /// its transaction, statement cache, triggers, index and per-connection
    /// counters, the same as rusqlite's, on a file and in memory.
    #[test]
    fn connection_moves_between_threads_like_rusqlite() {
        let dir = tempfile::tempdir().unwrap();
        for (stock_path, our_path) in [
            (
                temp_path(&dir, "moved_stock.db"),
                temp_path(&dir, "moved_ours.db"),
            ),
            (":memory:".to_owned(), ":memory:".to_owned()),
        ] {
            let theirs = moved_connection_scenario!(stock, stock_path);
            let mine = moved_connection_scenario!(ours, our_path);
            assert_eq!(mine, theirs);
            assert!(
                theirs[1].contains("moved rowid=50 changes=1 select=50"),
                "the moved connection keeps its own rowid and count: {theirs:?}"
            );
        }
    }

    /// Connections used in turn on one thread each keep their own
    /// `case_sensitive_like`, text encoding and statement time. The engine
    /// copies those into thread-locals that functions and LIKE read; a
    /// prepared statement that skipped the copy read the previous
    /// connection's values (bd-a85uz thread-local audit).
    macro_rules! interleaved_statement_context_scenario {
        ($m:ident, $dir:expr, $tag:expr) => {{
            let dir: &tempfile::TempDir = $dir;
            let mut trace: Vec<String> = Vec::new();
            let sensitive =
                $m::Connection::open(temp_path(dir, &format!("{}_like.db", $tag))).unwrap();
            sensitive
                .execute_batch(
                    "PRAGMA case_sensitive_like = ON;
                     CREATE TABLE t(x TEXT);
                     INSERT INTO t VALUES ('abc'), ('ABC'), ('Abc');",
                )
                .unwrap();
            let utf16 = $m::Connection::open(temp_path(dir, &format!("{}_u16.db", $tag))).unwrap();
            utf16
                .execute_batch(
                    "PRAGMA encoding = 'UTF-16le';
                     CREATE TABLE u(s TEXT);
                     INSERT INTO u VALUES ('h\u{e9}llo');",
                )
                .unwrap();
            let plain =
                $m::Connection::open(temp_path(dir, &format!("{}_plain.db", $tag))).unwrap();
            plain
                .execute_batch(
                    "CREATE TABLE t(x TEXT);
                     INSERT INTO t VALUES ('abc'), ('ABC'), ('Abc');
                     CREATE TABLE n(s TEXT);
                     INSERT INTO n VALUES ('h\u{e9}llo');
                     CREATE VIEW lr AS SELECT last_insert_rowid() AS r;",
                )
                .unwrap();

            let count = |stmt: &mut $m::Statement<'_>| -> i64 {
                stmt.query_row(["a%"], |row| row.get(0)).unwrap()
            };
            let mut like = sensitive
                .prepare("SELECT count(*) FROM t WHERE x LIKE ?1")
                .unwrap();
            let mut plain_like = plain
                .prepare("SELECT count(*) FROM t WHERE x LIKE ?1")
                .unwrap();
            trace.push(format!("sensitive {}", count(&mut like)));
            trace.push(format!("plain {}", count(&mut plain_like)));
            trace.push(format!("sensitive again {}", count(&mut like)));
            trace.push(format!("plain again {}", count(&mut plain_like)));

            let octets = |conn: &$m::Connection, sql: &str| -> i64 {
                conn.prepare(sql)
                    .unwrap()
                    .query_row([], |row| row.get(0))
                    .unwrap()
            };
            let mut plain_octets = plain.prepare("SELECT octet_length(s) FROM n").unwrap();
            let mut plain_max = plain.prepare("SELECT max(s) FROM n").unwrap();
            trace.push(format!(
                "utf16 {}",
                octets(&utf16, "SELECT octet_length(s) FROM u")
            ));
            trace.push(format!(
                "plain {} {}",
                plain_octets
                    .query_row([], |row| row.get::<_, i64>(0))
                    .unwrap(),
                plain_max
                    .query_row([], |row| row.get::<_, String>(0))
                    .unwrap(),
            ));
            trace.push(format!(
                "utf16 again {}",
                octets(&utf16, "SELECT octet_length(s) FROM u")
            ));

            let mut now = plain.prepare("SELECT julianday('now')").unwrap();
            let first: f64 = now.query_row([], |row| row.get(0)).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(40));
            let second: f64 = now.query_row([], |row| row.get(0)).unwrap();
            trace.push(format!("now advances {}", second > first));

            // A view hides the `last_insert_rowid()` call from the statement
            // text, so the read cannot be detected from it.
            plain.execute("INSERT INTO n VALUES ('x')", []).unwrap();
            sensitive.execute("INSERT INTO t VALUES ('y')", []).unwrap();
            let mut view = plain.prepare("SELECT r FROM lr").unwrap();
            trace.push(format!(
                "view rowid {}",
                view.query_row([], |row| row.get::<_, i64>(0)).unwrap()
            ));
            trace
        }};
    }

    #[test]
    fn interleaved_connections_keep_their_own_statement_context() {
        let dir = tempfile::tempdir().unwrap();
        let theirs = interleaved_statement_context_scenario!(stock, &dir, "stock");
        let mine = interleaved_statement_context_scenario!(ours, &dir, "ours");
        assert_eq!(
            theirs,
            [
                "sensitive 1",
                "plain 3",
                "sensitive again 1",
                "plain again 3",
                "utf16 10",
                "plain 6 h\u{e9}llo",
                "utf16 again 10",
                "now advances true",
                "view rowid 2",
            ]
        );
        assert_eq!(mine, theirs);
    }

    /// Nested drivers on one thread, and a waker kept after its driver
    /// returned, each have their own wake target, so a stale wake cannot
    /// resume another driver.
    #[test]
    fn block_on_nested_and_retained_wakers_are_independent() {
        let old = block_on(std::future::poll_fn(|cx| Poll::Ready(cx.waker().clone())));
        let retained = block_on(std::future::poll_fn(|outer| {
            assert!(!old.will_wake(outer.waker()));
            block_on(std::future::poll_fn(|inner| {
                assert!(!old.will_wake(inner.waker()));
                assert!(!outer.waker().will_wake(inner.waker()));
                Poll::Ready(())
            }));
            Poll::Ready(outer.waker().clone())
        }));
        block_on(std::future::poll_fn(|next| {
            assert!(!retained.will_wake(next.waker()));
            retained.wake_by_ref();
            Poll::Ready(())
        }));
    }

    /// A thread-local destructor may drive a future while its thread exits.
    #[test]
    fn block_on_can_run_during_thread_local_teardown() {
        struct AtExit(Option<std::sync::mpsc::Sender<u32>>);
        impl Drop for AtExit {
            fn drop(&mut self) {
                if let Some(sender) = self.0.take() {
                    sender.send(block_on(std::future::ready(7))).unwrap();
                }
            }
        }
        thread_local! {
            static EXIT: std::cell::RefCell<AtExit> =
                const { std::cell::RefCell::new(AtExit(None)) };
        }
        let (tx, rx) = std::sync::mpsc::channel();
        thread::spawn(move || {
            // Initialize this destructor before the first driver, so it is
            // still pending if the driver has thread-local storage of its own.
            EXIT.with(|slot| slot.borrow_mut().0 = Some(tx));
            block_on(std::future::ready(()));
        })
        .join()
        .unwrap();
        assert_eq!(rx.try_recv().unwrap(), 7);
    }

    /// A future that is pending until another thread wakes it must resume: a
    /// driver that polled once, or lost a wake that arrived before it parked,
    /// would hang or return early here.
    #[test]
    fn block_on_resumes_a_future_woken_from_another_thread() {
        use std::sync::Mutex;

        #[derive(Default)]
        struct Shared {
            ready: bool,
            waker: Option<Waker>,
        }

        struct WaitForSignal(Arc<Mutex<Shared>>);

        impl Future for WaitForSignal {
            type Output = u32;

            fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u32> {
                let mut shared = self.0.lock().unwrap();
                if shared.ready {
                    Poll::Ready(7)
                } else {
                    shared.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        }

        for delay_ms in [0_u64, 1, 20] {
            let shared = Arc::new(Mutex::new(Shared::default()));
            let signal = Arc::clone(&shared);
            let waker_thread = thread::spawn(move || {
                thread::sleep(Duration::from_millis(delay_ms));
                loop {
                    let mut shared = signal.lock().unwrap();
                    if let Some(waker) = shared.waker.take() {
                        shared.ready = true;
                        drop(shared);
                        waker.wake();
                        return;
                    }
                    drop(shared);
                    thread::yield_now();
                }
            });
            assert_eq!(block_on(WaitForSignal(shared)), 7);
            waker_thread.join().unwrap();
        }
    }

    /// Two connections on two threads: a writer that waits for the lock gets
    /// it once the holder commits, and a wait longer than `busy_timeout`
    /// fails with SQLITE_BUSY, as rusqlite's does. Both depend on the engine
    /// waking, or timing out, a call that is parked in `block_on`.
    #[test]
    fn a_blocked_writer_waits_for_the_lock_and_honours_busy_timeout() {
        use std::sync::mpsc;
        use std::time::Instant;

        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "busy.db");
        Connection::open(&path)
            .unwrap()
            .execute_batch("CREATE TABLE t(x);")
            .unwrap();

        // `hold` is how long the first writer keeps its transaction open after
        // the second one has been told to start.
        let run = |hold: Duration, timeout: Duration| {
            let (locked_tx, locked_rx) = mpsc::channel();
            let holder_path = path.clone();
            let holder = thread::spawn(move || {
                let conn = Connection::open(&holder_path).unwrap();
                conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (1);")
                    .unwrap();
                locked_tx.send(()).unwrap();
                thread::sleep(hold);
                conn.execute_batch("COMMIT;").unwrap();
            });
            locked_rx.recv().unwrap();
            let conn = Connection::open(&path).unwrap();
            conn.busy_timeout(timeout).unwrap();
            let started = Instant::now();
            let outcome = conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO t VALUES (2); COMMIT;");
            let waited = started.elapsed();
            holder.join().unwrap();
            (outcome, waited)
        };

        let (outcome, waited) = run(Duration::from_millis(300), Duration::from_secs(20));
        outcome.expect("the waiting writer gets the lock once the holder commits");
        assert!(
            waited < Duration::from_secs(10),
            "waited {waited:?} for a lock held for 300 ms"
        );

        let (outcome, waited) = run(Duration::from_millis(1500), Duration::from_millis(100));
        match outcome {
            Err(Error::SqliteFailure(error, _)) => {
                assert_eq!(error.code, ErrorCode::DatabaseBusy);
            }
            other => panic!("expected SQLITE_BUSY after the timeout, got {other:?}"),
        }
        assert!(
            waited < Duration::from_millis(1400),
            "busy_timeout of 100 ms returned after {waited:?}, not before the holder released"
        );
    }

    /// A connection owned by a thread-local is dropped while the thread shuts
    /// down. The drop still closes it: the open transaction is rolled back
    /// and the file opens cleanly afterwards.
    #[test]
    fn a_connection_dropped_during_thread_teardown_still_closes() {
        thread_local! {
            static HELD: RefCell<Option<Connection>> = const { RefCell::new(None) };
        }

        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "teardown.db");
        let worker_path = path.clone();
        thread::spawn(move || {
            let conn = Connection::open(&worker_path).unwrap();
            conn.execute_batch("CREATE TABLE t(x); INSERT INTO t VALUES (1);")
                .unwrap();
            conn.execute_batch("BEGIN; INSERT INTO t VALUES (2);")
                .unwrap();
            HELD.with(|held| *held.borrow_mut() = Some(conn));
        })
        .join()
        .unwrap();

        let conn = Connection::open(&path).unwrap();
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1, "the uncommitted row must not survive the thread");
        conn.execute("INSERT INTO t VALUES (3)", []).unwrap();
        let check: String = conn
            .query_row("PRAGMA integrity_check", [], |row| row.get(0))
            .unwrap();
        assert_eq!(check, "ok");
    }

    /// bd-71vt5 (owner decision 2026-11-17): WAL-FEC generation is opt-in, and
    /// this API has no runtime to run the repair worker on. A default database
    /// written at `synchronous = FULL` gets no `-wal-fec` or lock file; opting
    /// in is refused with an error naming the PRAGMA and persists nothing; a
    /// database opted in elsewhere is refused at open rather than written
    /// without its repair symbols.
    #[test]
    fn wal_fec_is_off_by_default_and_an_opt_in_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = temp_path(&dir, "fec.db");
        let sidecar = dir.path().join("fec.db-wal-fec");
        let lock = dir.path().join("fec.db-wal-fec.lock");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; \
             CREATE TABLE t(x); INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);",
        )
        .unwrap();
        let budget: i64 = conn
            .query_row("PRAGMA raptorq_repair_symbols", [], |row| row.get(0))
            .unwrap();
        assert_eq!(budget, 0);
        let refused = conn
            .execute_batch("PRAGMA raptorq_repair_symbols = 2")
            .unwrap_err();
        assert!(
            refused.to_string().contains("raptorq_repair_symbols"),
            "{refused}"
        );
        let rows: i64 = conn
            .query_row("SELECT count(*) FROM t", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 2);
        drop(conn);
        assert!(!sidecar.exists() && !lock.exists());

        fsqlite_wal::persist_wal_fec_raptorq_repair_symbols(&sidecar, 2).unwrap();
        let refused = match Connection::open(&path) {
            Ok(conn) => conn.execute_batch("PRAGMA journal_mode = WAL").unwrap_err(),
            Err(error) => error,
        };
        assert!(
            refused.to_string().contains("raptorq_repair_symbols"),
            "{refused}"
        );
    }

    /// `u64`/`usize` convert with range checks (rusqlite has them only behind
    /// its `fallible_uint` feature, so there is no stock oracle here).
    #[test]
    fn unsigned_conversions_are_range_checked() {
        let conn = Connection::open_in_memory().unwrap();
        let big: u64 = conn
            .query_row("SELECT ?1", [i64::MAX as u64], |row| row.get(0))
            .unwrap();
        assert_eq!(big, i64::MAX as u64);
        assert!(matches!(
            conn.query_row("SELECT ?1", [u64::MAX], |row| row.get::<_, u64>(0)),
            Err(Error::ToSqlConversionFailure(_))
        ));
        assert!(matches!(
            conn.query_row("SELECT -1", [], |row| row.get::<_, u64>(0)),
            Err(Error::IntegralValueOutOfRange(0, -1))
        ));
        assert!(matches!(
            conn.query_row("SELECT -1", [], |row| row.get::<_, usize>(0)),
            Err(Error::IntegralValueOutOfRange(0, -1))
        ));
    }
}
