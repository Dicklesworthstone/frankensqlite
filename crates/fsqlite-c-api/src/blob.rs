//! Incremental BLOB I/O in the C API, on top of the engine's [`BlobHandle`].

use std::ffi::CStr;
use std::os::raw::{c_char, c_int, c_void};
use std::sync::atomic::Ordering;

use fsqlite::blocking::block_on;
use fsqlite::{BlobHandle, Connection};
use fsqlite_error::FrankenError;

use super::{
    ConnectionUse, SQLITE_BUSY, SQLITE_ERROR, SQLITE_MISUSE, SQLITE_OK, Sqlite3, connection_of,
    contained, is_open, usize_to_c_int_saturating,
};

/// An open handle on one value, from `sqlite3_blob_open` to
/// `sqlite3_blob_close`.
pub struct Sqlite3Blob {
    handle: BlobHandle,
    db: *mut Sqlite3,
    /// Keeps the connection open. Last, so that it is dropped last.
    _connection_use: ConnectionUse,
}

impl Sqlite3Blob {
    /// Run `operation` and record its outcome in the database handle.
    ///
    /// # Safety
    /// The handle must be one that `sqlite3_blob_open` returned.
    unsafe fn run(
        &mut self,
        api: &str,
        operation: impl AsyncFnOnce(&Connection, &mut BlobHandle) -> Result<(), FrankenError>,
    ) -> c_int {
        let db = &*self.db;
        let Some(conn) = db.conn.as_ref() else {
            return SQLITE_MISUSE;
        };
        match contained(api, || block_on(operation(conn, &mut self.handle))) {
            Ok(()) => {
                db.clear_error();
                SQLITE_OK
            }
            Err(error) => db.set_error(&error),
        }
    }
}

/// The error of a callback that would write with a BLOB handle: the running
/// statement has the transaction.
fn refusal_in_callback() -> FrankenError {
    FrankenError::FunctionResultCode {
        code: SQLITE_BUSY,
        message: "cannot write - SQL statements in progress".to_owned(),
    }
}

/// Open the TEXT or BLOB value in `column` of row `rowid` of `table` for
/// reading, or with a nonzero `flags` for reading and writing. A null `schema`
/// looks for the table as a statement does.
///
/// # Safety
/// `db` must be null or a valid handle, the names null or null-terminated, and
/// `pp_blob` null or valid for a write.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_open(
    db: *mut Sqlite3,
    schema: *const c_char,
    table: *const c_char,
    column: *const c_char,
    rowid: i64,
    flags: c_int,
    pp_blob: *mut *mut Sqlite3Blob,
) -> c_int {
    if pp_blob.is_null() {
        return SQLITE_MISUSE;
    }
    *pp_blob = std::ptr::null_mut();
    if !is_open(db) || table.is_null() || column.is_null() {
        return SQLITE_MISUSE;
    }
    let (db_handle, Some(conn)) = (&*db, connection_of(db)) else {
        return SQLITE_MISUSE;
    };
    let name = |text: *const c_char| CStr::from_ptr(text).to_string_lossy().into_owned();
    let schema = (!schema.is_null()).then(|| name(schema));
    let (table, column) = (name(table), name(column));
    let writable = flags != 0;
    let opened = contained("sqlite3_blob_open", || {
        if writable && db_handle.executing.get() != 0 {
            return Err(refusal_in_callback());
        }
        block_on(conn.blob_open(schema.as_deref(), &table, &column, rowid, writable))
    });
    match opened {
        Ok(handle) => {
            *pp_blob = Box::into_raw(Box::new(Sqlite3Blob {
                handle,
                db,
                _connection_use: ConnectionUse::new(db),
            }));
            db_handle.clear_error();
            SQLITE_OK
        }
        Err(error) => db_handle.set_error(&error),
    }
}

/// Move an open handle to the same column of row `rowid`. If that fails, the
/// handle can only be closed.
///
/// # Safety
/// `blob` must be null or a handle that is not closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_reopen(blob: *mut Sqlite3Blob, rowid: i64) -> c_int {
    let Some(blob) = blob.as_mut() else {
        return SQLITE_MISUSE;
    };
    let code = blob.run("sqlite3_blob_reopen", async |conn, handle| {
        conn.blob_reopen(handle, rowid).await
    });
    // Unlike the other calls, SQLite records no more here than it returns: an
    // extended code only if those are asked for.
    (*blob.db).last_error_code.store(code, Ordering::Relaxed);
    code
}

/// Close a handle and free it, whatever is returned. The last handle for
/// writing commits, if no transaction is open, and reports it if that fails.
///
/// # Safety
/// `blob` must be null or a handle that is not closed yet.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_close(blob: *mut Sqlite3Blob) -> c_int {
    if blob.is_null() {
        return SQLITE_OK;
    }
    let Sqlite3Blob {
        handle,
        db,
        _connection_use: connection_use,
    } = *Box::from_raw(blob);
    let code = {
        let db = &*db;
        let closed = db.conn.as_ref().map_or(Ok(()), |conn| {
            contained("sqlite3_blob_close", || block_on(conn.blob_close(handle)))
        });
        match closed {
            Ok(()) => SQLITE_OK,
            Err(error) => db.set_error(&error),
        }
    };
    // It may close a connection that `sqlite3_close_v2` left to the handle.
    drop(connection_use);
    code
}

/// The size of the value in bytes, 0 for a null handle and for one that has
/// ended.
///
/// # Safety
/// `blob` must be null or a handle that is not closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_bytes(blob: *mut Sqlite3Blob) -> c_int {
    blob.as_ref()
        .map_or(0, |blob| usize_to_c_int_saturating(blob.handle.len()))
}

/// The bytes that a read or write is about. `None` if a number is negative or
/// there is no buffer.
fn range(buffer: *const c_void, length: c_int, offset: c_int) -> Option<(usize, usize)> {
    let length = usize::try_from(length).ok()?;
    let offset = usize::try_from(offset).ok()?;
    (length == 0 || !buffer.is_null()).then_some((offset, length))
}

/// Read `length` bytes from byte `offset` of the value on. Reads nothing if
/// the value does not have that many.
///
/// # Safety
/// `blob` must be null or a handle that is not closed, and `buffer` valid for
/// writes of `length` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_read(
    blob: *mut Sqlite3Blob,
    buffer: *mut c_void,
    length: c_int,
    offset: c_int,
) -> c_int {
    let Some(blob) = blob.as_mut() else {
        return SQLITE_MISUSE;
    };
    let Some((offset, length)) = range(buffer, length, offset) else {
        return (*blob.db).set_error_code(SQLITE_ERROR);
    };
    let mut bytes = vec![0; length];
    let code = blob.run("sqlite3_blob_read", async |conn, handle| {
        conn.blob_read(handle, offset, &mut bytes).await
    });
    if code == SQLITE_OK && length > 0 {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast(), length);
    }
    code
}

/// Overwrite `length` bytes from byte `offset` of the value on. Writes nothing
/// if the value does not have that many: its size cannot change.
///
/// # Safety
/// `blob` must be null or a handle that is not closed, and `data` readable for
/// `length` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_blob_write(
    blob: *mut Sqlite3Blob,
    data: *const c_void,
    length: c_int,
    offset: c_int,
) -> c_int {
    let Some(blob) = blob.as_mut() else {
        return SQLITE_MISUSE;
    };
    let db = &*blob.db;
    let Some((offset, length)) = range(data, length, offset) else {
        return db.set_error_code(SQLITE_ERROR);
    };
    if db.executing.get() != 0 {
        return db.set_error(&refusal_in_callback());
    }
    let bytes: &[u8] = if length == 0 {
        &[]
    } else {
        std::slice::from_raw_parts(data.cast(), length)
    };
    blob.run("sqlite3_blob_write", async |conn, handle| {
        conn.blob_write(handle, offset, bytes).await
    })
}

// What the handles do beside statements is compared with SQLite in
// `fsqlite::blocking`, and through Python's sqlite3 module in
// tests/python_module.py.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SQLITE_ABORT, sqlite3_close, sqlite3_close_v2, sqlite3_errcode, sqlite3_errmsg,
        sqlite3_exec, sqlite3_get_autocommit, sqlite3_open,
    };
    use std::ptr::{null, null_mut};

    unsafe fn open() -> *mut Sqlite3 {
        let mut db = null_mut();
        assert_eq!(sqlite3_open(c":memory:".as_ptr(), &raw mut db), SQLITE_OK);
        run(
            db,
            c"CREATE TABLE t(b); INSERT INTO t VALUES (x'010203'), ('text'), (NULL)",
        );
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

    unsafe fn open_blob(db: *mut Sqlite3, rowid: i64, flags: c_int) -> *mut Sqlite3Blob {
        let mut blob = null_mut();
        let (table, column) = (c"t".as_ptr(), c"b".as_ptr());
        let rc = sqlite3_blob_open(db, null(), table, column, rowid, flags, &raw mut blob);
        assert_eq!(rc, SQLITE_OK, "{}", error(db).1);
        assert!(!blob.is_null());
        blob
    }

    #[test]
    fn a_blob_is_read_and_written_in_place() {
        unsafe {
            let db = open();
            let blob = open_blob(db, 1, 1);
            assert_eq!(sqlite3_blob_bytes(blob), 3);
            assert_eq!(sqlite3_get_autocommit(db), 1);
            let mut bytes = [0_u8; 4];
            let buffer = bytes.as_mut_ptr().cast();
            assert_eq!(sqlite3_blob_read(blob, buffer, 2, 1), SQLITE_OK);
            assert_eq!(bytes, [2, 3, 0, 0]);
            let data = [8_u8, 9];
            assert_eq!(
                sqlite3_blob_write(blob, data.as_ptr().cast(), 2, 0),
                SQLITE_OK
            );
            assert_eq!(sqlite3_blob_read(blob, buffer, 3, 0), SQLITE_OK);
            assert_eq!(bytes, [8, 9, 3, 0]);

            // Nothing is read or written beyond the end, nor at a negative place.
            for (length, offset) in [(4, 0), (1, 3), (-1, 0), (1, -1), (c_int::MAX, c_int::MAX)] {
                assert_eq!(
                    sqlite3_blob_read(blob, buffer, length, offset),
                    SQLITE_ERROR
                );
                assert_eq!(error(db), (SQLITE_ERROR, "SQL logic error".to_owned()));
                assert_eq!(
                    sqlite3_blob_write(blob, buffer, length, offset),
                    SQLITE_ERROR
                );
            }
            assert_eq!(sqlite3_blob_read(blob, null_mut(), 0, 3), SQLITE_OK);
            assert_eq!(error(db).0, SQLITE_OK);

            assert_eq!(sqlite3_blob_reopen(blob, 2), SQLITE_OK);
            assert_eq!(sqlite3_blob_bytes(blob), 4);
            assert_eq!(sqlite3_blob_read(blob, buffer, 4, 0), SQLITE_OK);
            assert_eq!(&bytes, b"text");
            assert_eq!(sqlite3_blob_reopen(blob, 3), SQLITE_ERROR);
            let expected = "cannot open value of type null".to_owned();
            assert_eq!(error(db), (SQLITE_ERROR, expected));
            assert_eq!(sqlite3_blob_bytes(blob), 0);
            assert_eq!(sqlite3_blob_reopen(blob, 1), SQLITE_ABORT);
            assert_eq!(sqlite3_blob_read(blob, buffer, 1, 0), SQLITE_ABORT);
            assert_eq!(sqlite3_blob_close(blob), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn a_blob_keeps_its_connection_open() {
        unsafe {
            let db = open();
            let blob = open_blob(db, 1, 0);
            assert_eq!(sqlite3_close(db), SQLITE_BUSY);
            assert_eq!(sqlite3_close_v2(db), SQLITE_OK);
            let mut byte = 0_u8;
            let buffer = (&raw mut byte).cast();
            assert_eq!(sqlite3_blob_read(blob, buffer, 1, 2), SQLITE_OK);
            assert_eq!(byte, 3);
            assert_eq!(sqlite3_blob_close(blob), SQLITE_OK);
        }
    }

    #[test]
    fn calls_without_a_blob_are_misuses() {
        unsafe {
            let db = open();
            let (table, column) = (c"t".as_ptr(), c"b".as_ptr());
            let mut blob = std::ptr::dangling_mut();
            let mut open = |db, table, column| {
                sqlite3_blob_open(db, null(), table, column, 9, 0, &raw mut blob)
            };
            assert_eq!(open(null_mut(), table, column), SQLITE_MISUSE);
            assert_eq!(open(db, null(), column), SQLITE_MISUSE);
            assert_eq!(open(db, table, null()), SQLITE_MISUSE);
            assert_eq!(open(db, table, column), SQLITE_ERROR);
            assert!(blob.is_null());
            assert_eq!(error(db), (SQLITE_ERROR, "no such rowid: 9".to_owned()));
            let rc = sqlite3_blob_open(db, null(), table, column, 1, 0, null_mut());
            assert_eq!(rc, SQLITE_MISUSE);
            assert_eq!(sqlite3_blob_bytes(null_mut()), 0);
            assert_eq!(sqlite3_blob_reopen(null_mut(), 1), SQLITE_MISUSE);
            assert_eq!(
                sqlite3_blob_read(null_mut(), null_mut(), 0, 0),
                SQLITE_MISUSE
            );
            assert_eq!(sqlite3_blob_write(null_mut(), null(), 0, 0), SQLITE_MISUSE);
            assert_eq!(sqlite3_blob_close(null_mut()), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }
}
