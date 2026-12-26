//! The databases of a connection and their files.

use std::collections::hash_map::RandomState;
use std::ffi::CStr;
use std::hash::{BuildHasher, Hasher};
use std::os::raw::{c_char, c_int, c_void};
use std::sync::atomic::AtomicPtr;

use fsqlite::ConnectedDatabase;

use super::{
    SQLITE_ERROR, SQLITE_MISUSE, SQLITE_NOTFOUND, SQLITE_OK, Sqlite3, allocate_c_string,
    connection_of, temporary_directory,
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
