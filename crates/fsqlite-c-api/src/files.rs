//! The databases of a connection and their files.

use std::collections::hash_map::RandomState;
use std::ffi::CStr;
use std::hash::{BuildHasher, Hasher};
use std::os::raw::{c_char, c_int, c_void};
use std::sync::atomic::AtomicPtr;

use fsqlite::blocking::block_on;
use fsqlite::{ConnectedDatabase, TransactionState};
use fsqlite_types::value::SqliteValue;

use super::{
    SQLITE_BUSY, SQLITE_ERROR, SQLITE_LOCKED, SQLITE_MISUSE, SQLITE_NOTFOUND, SQLITE_OK, Sqlite3,
    allocate_c_string, connection_of, contained, temporary_directory,
};

/// `sqlite3_file_control`: how much a file will grow, a hint.
pub const SQLITE_FCNTL_SIZE_HINT: c_int = 5;
/// `sqlite3_file_control`: in which steps a file should grow, a hint.
pub const SQLITE_FCNTL_CHUNK_SIZE: c_int = 6;
/// `sqlite3_file_control`: the name of the VFS, to be freed by the caller.
pub const SQLITE_FCNTL_VFSNAME: c_int = 12;
/// `sqlite3_file_control`: a name for a temporary file, to be freed by the
/// caller.
pub const SQLITE_FCNTL_TEMPFILENAME: c_int = 16;

/// The folder for temporary files, if the application sets it. It must do that
/// before it opens a connection, and leave the string in place.
// C declares it as `char *`, which `AtomicPtr<c_char>` has the layout of.
#[allow(non_upper_case_globals)]
#[unsafe(no_mangle)]
pub static sqlite3_temp_directory: AtomicPtr<c_char> = AtomicPtr::new(std::ptr::null_mut());

/// The database `name` of `db`, by default `main`.
unsafe fn database_of(db: *const Sqlite3, name: *const c_char) -> Option<ConnectedDatabase> {
    let mut databases = connection_of(db)?.databases().into_iter();
    if name.is_null() {
        return databases.next();
    }
    let name = CStr::from_ptr(name).to_bytes();
    databases.find(|database| database.name.as_bytes().eq_ignore_ascii_case(name))
}

/// The name of database number `index`: `main` is 0, `temp` 1, and the attached
/// ones follow. Null when there is none. The string lasts as long as `db`.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_name(db: *mut Sqlite3, index: c_int) -> *const c_char {
    let (Some(conn), Ok(index)) = (connection_of(db), usize::try_from(index)) else {
        return std::ptr::null();
    };
    conn.databases()
        .get(index)
        .map_or(std::ptr::null(), |database| (*db).kept_text(&database.name))
}

/// The path of the file of the database `name`, by default `main`.
///
/// It is empty for a database in memory, and null when there is no such
/// database or, for `temp`, no statement has used it. The string lasts as long
/// as `db`.
///
/// # Safety
/// `db` must be null or a valid handle, and `name` null or a null-terminated C
/// string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_filename(
    db: *mut Sqlite3,
    name: *const c_char,
) -> *const c_char {
    database_of(db, name)
        .and_then(|database| database.file)
        .map_or(std::ptr::null(), |file| (*db).kept_text(&file))
}

/// 1 if the database `name`, by default `main`, was opened for reading alone,
/// 0 if not, and -1 when there is none or, for `temp`, no statement has used it.
///
/// # Safety
/// As for `sqlite3_db_filename`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_readonly(db: *mut Sqlite3, name: *const c_char) -> c_int {
    database_of(db, name)
        .filter(|database| database.file.is_some())
        .map_or(-1, |database| c_int::from(database.read_only))
}

/// Ask the file of the database `name`, by default `main`, for something. The
/// `SQLITE_FCNTL_*` operations of this library are answered, and any other is
/// `SQLITE_NOTFOUND`, as from a VFS that does not know it.
///
/// # Safety
/// As for `sqlite3_db_filename`, and `argument` must be what SQLite documents
/// for `operation`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_file_control(
    db: *mut Sqlite3,
    name: *const c_char,
    operation: c_int,
    argument: *mut c_void,
) -> c_int {
    if connection_of(db).is_none() {
        return SQLITE_MISUSE;
    }
    let Some(file) = database_of(db, name).and_then(|database| database.file) else {
        return SQLITE_ERROR;
    };
    // A database in memory has no file to ask.
    if file.is_empty() {
        return SQLITE_NOTFOUND;
    }
    let answer = match operation {
        SQLITE_FCNTL_SIZE_HINT | SQLITE_FCNTL_CHUNK_SIZE => return SQLITE_OK,
        SQLITE_FCNTL_VFSNAME if cfg!(windows) => "win32".to_owned(),
        SQLITE_FCNTL_VFSNAME => "unix".to_owned(),
        SQLITE_FCNTL_TEMPFILENAME => temporary_file_name(),
        _ => return SQLITE_NOTFOUND,
    };
    if argument.is_null() {
        return SQLITE_MISUSE;
    }
    *argument.cast::<*mut c_char>() = allocate_c_string(answer.as_bytes());
    SQLITE_OK
}

/// `sqlite3_txn_state`: no transaction uses the database.
pub const SQLITE_TXN_NONE: c_int = 0;
/// `sqlite3_txn_state`: a transaction has read the database.
pub const SQLITE_TXN_READ: c_int = 1;
/// `sqlite3_txn_state`: a transaction has changes to the database.
pub const SQLITE_TXN_WRITE: c_int = 2;

/// How far the transaction of the database `name` has got: `SQLITE_TXN_NONE`,
/// `SQLITE_TXN_READ` or `SQLITE_TXN_WRITE`, or -1 if there is no such database.
///
/// For a null name, that of the database where it has got farthest.
///
/// `BEGIN` already fixes what `main` shows, so that is `SQLITE_TXN_READ` from
/// then on, and not only from the first statement that reads.
///
/// # Safety
/// As for `sqlite3_db_filename`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_txn_state(db: *mut Sqlite3, name: *const c_char) -> c_int {
    let Some(conn) = connection_of(db) else {
        return -1;
    };
    let name = (!name.is_null()).then(|| CStr::from_ptr(name).to_string_lossy());
    match conn.transaction_state(name.as_deref()) {
        None => -1,
        Some(TransactionState::None) => SQLITE_TXN_NONE,
        Some(TransactionState::Read) => SQLITE_TXN_READ,
        Some(TransactionState::Write) => SQLITE_TXN_WRITE,
    }
}

/// Write the changes of the open transaction to the files ahead of its commit.
/// The engine keeps them in memory until then, so there is nothing to do.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_cacheflush(db: *mut Sqlite3) -> c_int {
    if connection_of(db).is_some() {
        SQLITE_OK
    } else {
        SQLITE_MISUSE
    }
}

/// `sqlite3_wal_checkpoint_v2`: copy what can be copied without waiting.
pub const SQLITE_CHECKPOINT_PASSIVE: c_int = 0;
/// `sqlite3_wal_checkpoint_v2`: wait until all of the WAL can be copied.
pub const SQLITE_CHECKPOINT_FULL: c_int = 1;
/// `sqlite3_wal_checkpoint_v2`: the same, and the next writer starts the WAL
/// from its beginning.
pub const SQLITE_CHECKPOINT_RESTART: c_int = 2;
/// `sqlite3_wal_checkpoint_v2`: the same, and the WAL's file gets empty.
pub const SQLITE_CHECKPOINT_TRUNCATE: c_int = 3;

/// Copy the WAL of the database `name` into its file, or those of all databases
/// if that is null or empty.
///
/// `frames` and `copied` receive the frames in the WAL (of the first database)
/// and how many of them are in the file now, or -1 if there is no WAL.
/// `SQLITE_CHECKPOINT_NOOP`, which only asks for these, is refused.
///
/// # Safety
/// As for `sqlite3_db_filename`; `frames` and `copied` must be null or valid
/// for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_wal_checkpoint_v2(
    db: *mut Sqlite3,
    name: *const c_char,
    mode: c_int,
    frames: *mut c_int,
    copied: *mut c_int,
) -> c_int {
    for output in [frames, copied] {
        if let Some(output) = output.as_mut() {
            *output = -1;
        }
    }
    let Some(conn) = connection_of(db) else {
        return SQLITE_MISUSE;
    };
    let handle = &*db;
    let mode = match mode {
        SQLITE_CHECKPOINT_PASSIVE => "PASSIVE",
        SQLITE_CHECKPOINT_FULL => "FULL",
        SQLITE_CHECKPOINT_RESTART => "RESTART",
        SQLITE_CHECKPOINT_TRUNCATE => "TRUNCATE",
        -1 => return handle.refuse("SQLITE_CHECKPOINT_NOOP"),
        _ => return SQLITE_MISUSE,
    };
    let databases = if name.is_null() || *name == 0 {
        conn.databases()
    } else {
        let Some(database) = database_of(db, name) else {
            let name = CStr::from_ptr(name).to_string_lossy();
            let message = format!("unknown database: {name}");
            return handle.set_error_message_and_code(&message, SQLITE_ERROR);
        };
        vec![database]
    };

    let mut busy = false;
    for (index, database) in databases.iter().enumerate() {
        let state = conn.transaction_state(Some(&database.name));
        if handle.executing.get() != 0 || state != Some(TransactionState::None) {
            return handle.set_error_code(SQLITE_LOCKED);
        }
        let name = database.name.replace('"', "\"\"");
        let sql = format!("PRAGMA \"{name}\".wal_checkpoint({mode})");
        let counts = match contained("sqlite3_wal_checkpoint_v2", || block_on(conn.query(&sql))) {
            Ok(rows) => rows,
            Err(error) => return handle.set_error(&error),
        };
        let count = |column: usize| match counts.first().map(|row| row.values().get(column)) {
            Some(Some(SqliteValue::Integer(count))) => {
                c_int::try_from(*count).unwrap_or(c_int::MAX)
            }
            _ => -1,
        };
        busy |= count(0) == 1;
        if index == 0 {
            for (output, column) in [(frames, 1), (copied, 2)] {
                if let Some(output) = output.as_mut() {
                    *output = count(column);
                }
            }
        }
    }
    if busy {
        return handle.set_error_code(SQLITE_BUSY);
    }
    handle.clear_error();
    SQLITE_OK
}

/// `sqlite3_wal_checkpoint_v2` with `SQLITE_CHECKPOINT_PASSIVE`.
///
/// # Safety
/// As for `sqlite3_db_filename`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_wal_checkpoint(db: *mut Sqlite3, name: *const c_char) -> c_int {
    let nowhere = std::ptr::null_mut();
    sqlite3_wal_checkpoint_v2(db, name, SQLITE_CHECKPOINT_PASSIVE, nowhere, nowhere)
}

/// Let a commit that leaves `frames` or more in the WAL copy them into the
/// database file, or, if that is not positive, none.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_wal_autocheckpoint(db: *mut Sqlite3, frames: c_int) -> c_int {
    let Some(conn) = connection_of(db) else {
        return SQLITE_MISUSE;
    };
    let sql = format!("PRAGMA wal_autocheckpoint = {}", frames.max(0));
    match contained("sqlite3_wal_autocheckpoint", || block_on(conn.query(&sql))) {
        Ok(_) => SQLITE_OK,
        Err(error) => (*db).set_error(&error),
    }
}

/// A name in the folder for temporary files that nothing has yet.
fn temporary_file_name() -> String {
    let folder = temporary_directory();
    loop {
        // Every `RandomState` has other keys, the first ones from the system.
        let number = RandomState::new().build_hasher().finish();
        let path = folder.join(format!("etilqs_{number:x}"));
        if !path.exists() {
            return path.to_string_lossy().into_owned();
        }
    }
}

/// Free up to `bytes` of memory and return how much that was: nothing, as in a
/// SQLite built without `SQLITE_ENABLE_MEMORY_MANAGEMENT`.
#[unsafe(no_mangle)]
pub extern "C" fn sqlite3_release_memory(_bytes: c_int) -> c_int {
    0
}

/// Free what memory `db` can do without. The page cache, which SQLite empties,
/// stays: it has its limit from `PRAGMA cache_size`.
///
/// # Safety
/// `db` must be null or a valid handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_db_release_memory(db: *mut Sqlite3) -> c_int {
    if connection_of(db).is_some() {
        SQLITE_OK
    } else {
        SQLITE_MISUSE
    }
}
