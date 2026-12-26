//! Online backup and serialized databases in the C API, both on top of the
//! engine's [`OnlineBackup`].

use std::ffi::CStr;
use std::os::raw::{c_char, c_int, c_uint, c_void};

use fsqlite::blocking::block_on;
use fsqlite::{BackupProgress, BackupStep, Connection, OnlineBackup};
use fsqlite_error::FrankenError;
use fsqlite_types::value::SqliteValue;

use super::{
    ConnectionUse, SQLITE_BUSY, SQLITE_DONE, SQLITE_MISUSE, SQLITE_OK, Sqlite3, TemporaryFolder,
    connection_of, contained, error_text, extended_code, is_open, libc_malloc, sqlite3_free,
    usize_to_c_int_saturating,
};

// ── Online backup ───────────────────────────────────────────────────

/// A backup in progress, from `sqlite3_backup_init` to `sqlite3_backup_finish`.
///
/// Stock SQLite writes to the destination with every step. Here the
/// destination keeps its old contents until the step that returns
/// `SQLITE_DONE`; see [`OnlineBackup`].
pub struct Sqlite3Backup {
    // Fields drop in this order: the backup borrows both connections.
    backup: OnlineBackup<'static, 'static>,
    destination: *mut Sqlite3,
    _connection_uses: [ConnectionUse; 2],
    /// Extended result code of the last step.
    code: c_int,
    /// The text of the last step's error.
    message: String,
}

/// The name at `schema`, or `main` for a null pointer.
unsafe fn schema_name(schema: *const c_char) -> String {
    if schema.is_null() {
        "main".to_owned()
    } else {
        CStr::from_ptr(schema).to_string_lossy().into_owned()
    }
}

/// Begin to copy database `source_name` of `source` over database
/// `destination_name` of `destination`. Returns null and leaves an error in
/// `destination` if that is impossible.
///
/// # Safety
/// Both handles must be null or valid, and both names null or null-terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_backup_init(
    destination: *mut Sqlite3,
    destination_name: *const c_char,
    source: *mut Sqlite3,
    source_name: *const c_char,
) -> *mut Sqlite3Backup {
    if !is_open(destination) || !is_open(source) {
        return std::ptr::null_mut();
    }
    let source_name = schema_name(source_name);
    let destination_name = schema_name(destination_name);
    // SAFETY: a handle and its connection stay in place while a
    // `ConnectionUse` of it exists, and the backup holds one of each.
    let (Some(from), Some(to)): (Option<&'static Connection>, Option<&'static Connection>) =
        (connection_of(source), connection_of(destination))
    else {
        return std::ptr::null_mut();
    };
    match contained("sqlite3_backup_init", || {
        OnlineBackup::new(from, &source_name, to, &destination_name)
    }) {
        Ok(backup) => Box::into_raw(Box::new(Sqlite3Backup {
            backup,
            destination,
            _connection_uses: [ConnectionUse::new(source), ConnectionUse::new(destination)],
            code: SQLITE_OK,
            message: String::new(),
        })),
        Err(error) => {
            (*destination).set_error(&error);
            std::ptr::null_mut()
        }
    }
}

/// Copy up to `pages` pages, or all that remain if it is negative.
///
/// Returns `SQLITE_DONE` when the copy is complete, `SQLITE_OK` when pages
/// remain and `SQLITE_BUSY` when a database is in use, after which the caller
/// may step again. Any other error is final.
///
/// # Safety
/// `backup` must be null or a backup that is not finished.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_backup_step(backup: *mut Sqlite3Backup, pages: c_int) -> c_int {
    let Some(backup) = backup.as_mut() else {
        return SQLITE_MISUSE;
    };
    if matches!(backup.code, SQLITE_OK | SQLITE_BUSY) {
        let step = contained("sqlite3_backup_step", || {
            block_on(backup.backup.step(pages))
        });
        backup.code = match step {
            Ok(BackupStep::More) => SQLITE_OK,
            Ok(BackupStep::Busy) => SQLITE_BUSY,
            Ok(BackupStep::Done) => SQLITE_DONE,
            Err(error) => {
                backup.message = error_text(&error);
                extended_code(&error)
            }
        };
    }
    (*backup.destination).visible_code(backup.code)
}

/// End a backup and free it. Returns `SQLITE_OK` unless its last step failed.
/// A backup that is not complete leaves the destination as it was.
///
/// # Safety
/// `backup` must be null or a backup that is not finished yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_backup_finish(backup: *mut Sqlite3Backup) -> c_int {
    if backup.is_null() {
        return SQLITE_OK;
    }
    let backup = Box::from_raw(backup);
    let destination = &*backup.destination;
    let code = match backup.code {
        SQLITE_OK | SQLITE_DONE => {
            destination.clear_error();
            SQLITE_OK
        }
        code if backup.message.is_empty() => destination.set_error_code(code),
        code => destination.set_error_message_and_code(&backup.message, code),
    };
    // Dropping the backup removes its staging file, and closes a connection
    // that `sqlite3_close_v2` left to it. A panic there is logged.
    let _ = contained("sqlite3_backup_finish", || {
        drop(backup);
        Ok(())
    });
    code
}

unsafe fn progress(backup: *mut Sqlite3Backup) -> BackupProgress {
    backup
        .as_ref()
        .map_or_else(BackupProgress::default, |backup| backup.backup.progress())
}

/// The number of pages still to copy, as of the last step.
///
/// # Safety
/// `backup` must be null or a backup that is not finished.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_backup_remaining(backup: *mut Sqlite3Backup) -> c_int {
    usize_to_c_int_saturating(progress(backup).remaining as usize)
}

/// The number of pages in the source database, as of the last step.
///
/// # Safety
/// `backup` must be null or a backup that is not finished.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_backup_pagecount(backup: *mut Sqlite3Backup) -> c_int {
    usize_to_c_int_saturating(progress(backup).page_count as usize)
}

// ── Serialized databases ────────────────────────────────────────────

pub const SQLITE_SERIALIZE_NOCOPY: c_uint = 1;
pub const SQLITE_DESERIALIZE_FREEONCLOSE: c_uint = 1;
pub const SQLITE_DESERIALIZE_RESIZEABLE: c_uint = 2;
pub const SQLITE_DESERIALIZE_READONLY: c_uint = 4;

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

/// The bytes that database `schema` of `conn` would have as a file. It is a
/// file in rollback-journal mode, which `sqlite3_deserialize` can read, also
/// where the database itself uses a WAL.
fn database_image(conn: &Connection, schema: &str) -> Result<Vec<u8>, FrankenError> {
    let folder = TemporaryFolder::create()?;
    let mut copy = folder.open()?;
    block_on(copy.execute("PRAGMA journal_mode = DELETE"))?;
    copy_database(conn, schema, &copy, "main")?;
    block_on(copy.close_in_place())?;
    drop(copy);
    Ok(std::fs::read(folder.database())?)
}

/// Return a copy of database `schema` in memory from `sqlite3_malloc64`, and
/// its size in `*size`. Null if that fails, for one because the connection has
/// uncommitted changes in it.
///
/// With `SQLITE_SERIALIZE_NOCOPY` the result is always null and only the size
/// is reported: the engine does not keep a database in one block of memory.
///
/// # Safety
/// `db` must be null or a valid handle, `schema` null or null-terminated, and
/// `size` null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_serialize(
    db: *mut Sqlite3,
    schema: *const c_char,
    size: *mut i64,
    flags: c_uint,
) -> *mut u8 {
    if !size.is_null() {
        *size = -1;
    }
    if !is_open(db) {
        return std::ptr::null_mut();
    }
    let Some(conn) = connection_of(db) else {
        return std::ptr::null_mut();
    };
    let schema = schema_name(schema);
    let image = match contained("sqlite3_serialize", || database_image(conn, &schema)) {
        Ok(image) => image,
        Err(error) => {
            (*db).set_error(&error);
            return std::ptr::null_mut();
        }
    };
    if !size.is_null() {
        *size = image.len() as i64;
    }
    if flags & SQLITE_SERIALIZE_NOCOPY != 0 {
        return std::ptr::null_mut();
    }
    let copy = libc_malloc(image.len());
    if !copy.is_null() {
        std::ptr::copy_nonoverlapping(image.as_ptr(), copy, image.len());
    }
    copy
}

/// Whether database `schema` of `conn` lives in memory.
fn is_in_memory(conn: &Connection, schema: &str) -> Result<bool, FrankenError> {
    let databases = block_on(conn.query("PRAGMA database_list"))?;
    let text = |value: Option<&SqliteValue>| value.map(SqliteValue::to_text).unwrap_or_default();
    databases
        .iter()
        .find(|row| text(row.get(1)).eq_ignore_ascii_case(schema))
        .map(|row| text(row.get(2)).is_empty())
        .ok_or_else(|| FrankenError::function_error(format!("unknown database {schema}")))
}

/// Replace the contents of the in-memory database `schema` with those of a
/// database file whose bytes are `image`.
fn load_image(
    conn: &Connection,
    schema: &str,
    image: &[u8],
    read_only: bool,
) -> Result<(), FrankenError> {
    if !is_in_memory(conn, schema)? {
        return Err(FrankenError::not_implemented(
            "sqlite3_deserialize into a database that is a file",
        ));
    }
    let folder = TemporaryFolder::create()?;
    std::fs::write(folder.database(), image)?;
    copy_database(&folder.open()?, "main", conn, schema)?;
    if read_only {
        block_on(conn.execute("PRAGMA query_only = ON"))?;
    }
    Ok(())
}

/// Replace database `schema` with the serialized one in the `size` bytes at
/// `data`, which are copied.
///
/// Differences from stock SQLite: only a database that already lives in memory
/// can be replaced; bytes that are not a database fail here and not at the
/// first use; and `SQLITE_DESERIALIZE_READONLY` makes the whole connection
/// read-only.
///
/// # Safety
/// `db` must be null or a valid handle, `schema` null or null-terminated, and
/// `data` readable for `size` bytes. With `SQLITE_DESERIALIZE_FREEONCLOSE` it
/// must be memory of this library, which this call frees in every case.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_deserialize(
    db: *mut Sqlite3,
    schema: *const c_char,
    data: *mut u8,
    size: i64,
    _buffer_size: i64,
    flags: c_uint,
) -> c_int {
    let code = match (connection_of(db), usize::try_from(size)) {
        (Some(conn), Ok(size)) if is_open(db) && (size == 0 || !data.is_null()) => {
            let schema = schema_name(schema);
            let image: &[u8] = if size == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(data, size)
            };
            let read_only = flags & SQLITE_DESERIALIZE_READONLY != 0;
            match contained("sqlite3_deserialize", || {
                load_image(conn, &schema, image, read_only)
            }) {
                Ok(()) => SQLITE_OK,
                Err(error) => (*db).set_error(&error),
            }
        }
        _ => SQLITE_MISUSE,
    };
    if flags & SQLITE_DESERIALIZE_FREEONCLOSE != 0 {
        sqlite3_free(data.cast::<c_void>());
    }
    code
}

// Python's sqlite3 module exercises the usual paths in tests/python_module.py.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SQLITE_ERROR, sqlite3_close, sqlite3_close_v2, sqlite3_errcode, sqlite3_errmsg,
        sqlite3_exec, sqlite3_open,
    };
    use std::ffi::CString;
    use std::ptr::null_mut;

    unsafe fn open(name: &CStr) -> *mut Sqlite3 {
        let mut db = null_mut();
        assert_eq!(sqlite3_open(name.as_ptr(), &raw mut db), SQLITE_OK);
        db
    }

    unsafe fn run(db: *mut Sqlite3, sql: &CStr) {
        let rc = sqlite3_exec(db, sql.as_ptr(), None, null_mut(), null_mut());
        assert_eq!(rc, SQLITE_OK, "{sql:?}: {}", error(db).1);
    }

    unsafe fn error(db: *mut Sqlite3) -> (c_int, String) {
        let message = CStr::from_ptr(sqlite3_errmsg(db));
        (sqlite3_errcode(db), message.to_string_lossy().into_owned())
    }

    unsafe fn count(db: *mut Sqlite3, table: &str) -> Result<i64, FrankenError> {
        let sql = format!("SELECT count(*) FROM {table}");
        let rows = block_on(connection_of(db).unwrap().query(&sql))?;
        Ok(rows[0].get(0).unwrap().to_integer())
    }

    #[test]
    fn backup_keeps_both_connections_open_and_reports_like_sqlite() {
        unsafe {
            let source = open(c":memory:");
            let target = open(c":memory:");
            run(source, c"CREATE TABLE t(a); INSERT INTO t VALUES (1), (2)");
            let main = c"main".as_ptr();

            // Errors go to the destination, with SQLite's texts.
            let unknown = sqlite3_backup_init(target, main, source, c"nowhere".as_ptr());
            assert!(unknown.is_null());
            let expected = "unknown database nowhere".to_owned();
            assert_eq!(error(target), (SQLITE_ERROR, expected));
            assert!(sqlite3_backup_init(target, main, target, main).is_null());
            let expected = "source and destination must be distinct".to_owned();
            assert_eq!(error(target), (SQLITE_ERROR, expected));

            let backup = sqlite3_backup_init(target, main, source, main);
            assert!(!backup.is_null());
            assert_eq!(sqlite3_backup_pagecount(backup), 0);
            assert_eq!(sqlite3_backup_step(backup, 1), SQLITE_OK);
            assert_eq!(sqlite3_backup_remaining(backup), 1);
            assert_eq!(sqlite3_backup_pagecount(backup), 2);
            assert_eq!(sqlite3_close(source), SQLITE_BUSY);
            assert_eq!(sqlite3_close(target), SQLITE_BUSY);
            // The backup is now the last user of its source.
            assert_eq!(sqlite3_close_v2(source), SQLITE_OK);
            assert_eq!(sqlite3_backup_step(backup, -1), SQLITE_DONE);
            assert_eq!(sqlite3_backup_step(backup, -1), SQLITE_DONE);
            assert_eq!(sqlite3_backup_finish(backup), SQLITE_OK);
            assert_eq!(sqlite3_errcode(target), SQLITE_OK);
            assert_eq!(count(target, "t").unwrap(), 2);
            assert_eq!(sqlite3_close(target), SQLITE_OK);
        }
    }

    #[test]
    fn backup_from_a_connection_that_writes_is_busy_until_it_commits() {
        unsafe {
            let source = open(c":memory:");
            let target = open(c":memory:");
            run(source, c"CREATE TABLE t(a); INSERT INTO t VALUES (1)");
            run(target, c"CREATE TABLE old(a)");
            run(source, c"BEGIN; INSERT INTO t VALUES (2)");
            let main = c"main".as_ptr();
            let backup = sqlite3_backup_init(target, main, source, main);
            assert_eq!(sqlite3_backup_step(backup, -1), SQLITE_BUSY);
            assert_eq!(count(target, "old").unwrap(), 0);
            run(source, c"COMMIT");
            assert_eq!(sqlite3_backup_step(backup, -1), SQLITE_DONE);
            assert_eq!(sqlite3_backup_finish(backup), SQLITE_OK);
            assert_eq!(count(target, "t").unwrap(), 2);
            assert!(count(target, "old").is_err());
            assert_eq!(sqlite3_close(source), SQLITE_OK);
            assert_eq!(sqlite3_close(target), SQLITE_OK);
        }
    }

    #[test]
    fn deserialize_never_replaces_a_file() {
        let folder = tempfile::TempDir::new().unwrap();
        let name = folder.path().join("kept.db").display().to_string();
        let name = CString::new(name).unwrap();
        unsafe {
            let memory = open(c":memory:");
            run(memory, c"CREATE TABLE loaded(a)");
            let mut size = 0;
            let schema = c"main".as_ptr();
            let not_copied =
                sqlite3_serialize(memory, schema, &raw mut size, SQLITE_SERIALIZE_NOCOPY);
            assert!(not_copied.is_null());
            assert_eq!(size, 8192);
            let image = sqlite3_serialize(memory, schema, &raw mut size, 0);
            assert!(!image.is_null());
            assert_eq!(size, 8192);

            let file = open(&name);
            run(file, c"CREATE TABLE kept(a); INSERT INTO kept VALUES (1)");
            // Frees the image, though it fails.
            let rc = sqlite3_deserialize(
                file,
                schema,
                image,
                size,
                size,
                SQLITE_DESERIALIZE_FREEONCLOSE,
            );
            assert_eq!(rc, SQLITE_ERROR);
            assert_eq!(count(file, "kept").unwrap(), 1);
            assert_eq!(sqlite3_close(file), SQLITE_OK);
            assert_eq!(sqlite3_close(memory), SQLITE_OK);
        }
    }

    #[test]
    fn deserialize_read_only_refuses_writes_and_bad_bytes_change_nothing() {
        unsafe {
            let source = open(c":memory:");
            run(source, c"CREATE TABLE t(a); INSERT INTO t VALUES (7)");
            let mut size = 0;
            let image = sqlite3_serialize(source, std::ptr::null(), &raw mut size, 0);
            assert!(!image.is_null());

            let target = open(c":memory:");
            run(target, c"CREATE TABLE old(a)");
            let mut garbage = [0x5a_u8; 4096];
            let rc = sqlite3_deserialize(
                target,
                std::ptr::null(),
                garbage.as_mut_ptr(),
                4096,
                4096,
                0,
            );
            assert_ne!(rc, SQLITE_OK);
            assert_eq!(count(target, "old").unwrap(), 0);

            let flags = SQLITE_DESERIALIZE_READONLY;
            let rc = sqlite3_deserialize(target, std::ptr::null(), image, size, size, flags);
            assert_eq!(rc, SQLITE_OK, "{}", error(target).1);
            sqlite3_free(image.cast());
            assert_eq!(count(target, "t").unwrap(), 1);
            let insert = c"INSERT INTO t VALUES (8)".as_ptr();
            let rc = sqlite3_exec(target, insert, None, null_mut(), null_mut());
            assert_eq!(rc, crate::SQLITE_READONLY);
            assert_eq!(sqlite3_close(target), SQLITE_OK);
            assert_eq!(sqlite3_close(source), SQLITE_OK);
        }
    }
}
