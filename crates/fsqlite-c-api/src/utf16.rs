//! The functions of the C API that take or return UTF-16.
//!
//! The library itself works in UTF-8, so these translate and then do what
//! their UTF-8 forms do. Text that is not valid Unicode has U+FFFD in place of
//! what cannot be translated.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int, c_uint, c_void};

use fsqlite_types::value::SqliteValue;

use super::{
    CollationNeeded, CollationNeededCallback, CompareCallback, FinalCallback, FunctionCallback,
    SQLITE_MISUSE, SQLITE_OK, Sqlite3, Sqlite3Context, Sqlite3Stmt, Sqlite3Value, SqliteDestructor,
    TextEncoding, bind_text, block_on, c_string_truncate_on_nul, connection_of, contained,
    engine_value, is_complete, sqlite3_column_database_name, sqlite3_column_decltype,
    sqlite3_column_name, sqlite3_column_origin_name, sqlite3_column_table_name,
    sqlite3_column_value, sqlite3_create_collation_v2, sqlite3_create_function_v2, sqlite3_open,
    sqlite3_prepare_v3, usize_to_c_int_saturating, utf16_length,
};

/// The terminated UTF-16 text at `text` as a string for the UTF-8 functions.
unsafe fn c_string_from_utf16(text: *const c_void) -> CString {
    let text = TextEncoding::UTF16_NATIVE.decode(text, -1);
    c_string_truncate_on_nul(text.as_ref())
}

// ── Connections ─────────────────────────────────────────────────────

/// `sqlite3_open` with a name in UTF-16. A null name asks for a temporary
/// database. A new database has its text in UTF-16.
///
/// # Safety
/// As for `sqlite3_open`, with `filename` null or terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_open16(
    filename: *const c_void,
    pp_db: *mut *mut Sqlite3,
) -> c_int {
    let filename = if filename.is_null() {
        CString::default()
    } else {
        c_string_from_utf16(filename)
    };
    let code = sqlite3_open(filename.as_ptr(), pp_db);
    if code == SQLITE_OK
        && let Some(conn) = connection_of(*pp_db)
    {
        // Changes nothing for a database that exists.
        let encoded = contained("sqlite3_open16", || {
            block_on(conn.execute("PRAGMA encoding = 'UTF-16'"))
        });
        if let Err(error) = encoded {
            tracing::debug!(target: "fsqlite.compat", error = %error, "the encoding stays UTF-8");
        }
    }
    code
}

/// The text of the most recent error in UTF-16.
///
/// # Safety
/// `db` must be null or a valid handle, which owns the returned string until
/// this function is called again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_errmsg16(db: *mut Sqlite3) -> *const c_void {
    static OUT_OF_MEMORY: [u16; 14] = {
        let (text, mut units) = (b"out of memory", [0; 14]);
        let mut index = 0;
        while index < text.len() {
            units[index] = text[index] as u16;
            index += 1;
        }
        units
    };
    let Some(handle) = db.as_ref() else {
        return (&raw const OUT_OF_MEMORY).cast();
    };
    let mut message = handle.last_error_message();
    message.push('\0');
    let text = TextEncoding::UTF16_NATIVE.encode(message.as_bytes());
    // The same text stays where an earlier call returned it.
    let mut kept = handle.last_error16.borrow_mut();
    if *kept != text {
        *kept = text;
    }
    kept.as_ptr().cast()
}

/// `sqlite3_complete` for text in UTF-16.
///
/// # Safety
/// `sql` must be null or terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_complete16(sql: *const c_void) -> c_int {
    if sql.is_null() {
        return 0;
    }
    c_int::from(is_complete(c_string_from_utf16(sql).as_bytes()))
}

// ── Statements ──────────────────────────────────────────────────────

/// `sqlite3_prepare_v3` for UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_prepare_v3`, with `sql` as described.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare16_v3(
    db: *mut Sqlite3,
    sql: *const c_void,
    n_byte: c_int,
    flags: c_uint,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_void,
) -> c_int {
    if pp_stmt.is_null() || sql.is_null() {
        if let Some(stmt) = pp_stmt.as_mut() {
            *stmt = std::ptr::null_mut();
        }
        return SQLITE_MISUSE;
    }
    // The text ends with its first U+0000 even if it is given a length.
    let limit = usize::try_from(n_byte).map_or(usize::MAX, |length| length / 2);
    let units = utf16_length(sql, limit);
    let length = c_int::try_from(units.saturating_mul(2)).unwrap_or(c_int::MAX - 1);
    let text = TextEncoding::UTF16_NATIVE.decode(sql, length).to_string();
    let source = c_string_truncate_on_nul(&text);

    let mut tail = std::ptr::null();
    let code = sqlite3_prepare_v3(db, source.as_ptr(), -1, flags, pp_stmt, &raw mut tail);
    if let Some(output) = pz_tail.as_mut() {
        *output = if tail.is_null() {
            std::ptr::null()
        } else {
            let compiled = tail.offset_from(source.as_ptr()) as usize;
            let compiled = text[..compiled].encode_utf16().count();
            let start = sql.cast::<[u8; 2]>();
            let mark = units > 0 && matches!(*start, [0xFF, 0xFE] | [0xFE, 0xFF]);
            start.add(compiled + usize::from(mark)).cast()
        };
    }
    code
}

/// `sqlite3_prepare_v2` for UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_prepare16_v3`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare16_v2(
    db: *mut Sqlite3,
    sql: *const c_void,
    n_byte: c_int,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_void,
) -> c_int {
    sqlite3_prepare16_v3(db, sql, n_byte, 0, pp_stmt, pz_tail)
}

/// `sqlite3_prepare` for UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_prepare16_v3`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_prepare16(
    db: *mut Sqlite3,
    sql: *const c_void,
    n_byte: c_int,
    pp_stmt: *mut *mut Sqlite3Stmt,
    pz_tail: *mut *const c_void,
) -> c_int {
    sqlite3_prepare16_v3(db, sql, n_byte, 0, pp_stmt, pz_tail)
}

/// `sqlite3_bind_text` for UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_bind_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_bind_text16(
    stmt: *mut Sqlite3Stmt,
    index: c_int,
    text: *const c_void,
    length: c_int,
    destructor: SqliteDestructor,
) -> c_int {
    let encoding = TextEncoding::UTF16_NATIVE;
    bind_text(stmt, index, text, length, encoding, destructor)
}

/// Column `i_col` of the current row as terminated UTF-16, or null for NULL.
///
/// # Safety
/// As for `sqlite3_column_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_text16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    sqlite3_value_text16(sqlite3_column_value(stmt, i_col))
}

/// The bytes of column `i_col` of the current row as UTF-16, or of a BLOB.
///
/// # Safety
/// As for `sqlite3_column_bytes`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_bytes16(stmt: *mut Sqlite3Stmt, i_col: c_int) -> c_int {
    sqlite3_value_bytes16(sqlite3_column_value(stmt, i_col))
}

/// `sqlite3_column_name` in UTF-16.
///
/// # Safety
/// `stmt` must be null or a valid handle, which owns the returned string until
/// it is finalized.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_name16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    statement_text(stmt, sqlite3_column_name(stmt, i_col))
}

/// `sqlite3_column_decltype` in UTF-16.
///
/// # Safety
/// As for `sqlite3_column_name16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_decltype16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    statement_text(stmt, sqlite3_column_decltype(stmt, i_col))
}

/// `sqlite3_column_database_name` in UTF-16.
///
/// # Safety
/// As for `sqlite3_column_name16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_database_name16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    statement_text(stmt, sqlite3_column_database_name(stmt, i_col))
}

/// `sqlite3_column_table_name` in UTF-16.
///
/// # Safety
/// As for `sqlite3_column_name16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_table_name16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    statement_text(stmt, sqlite3_column_table_name(stmt, i_col))
}

/// `sqlite3_column_origin_name` in UTF-16.
///
/// # Safety
/// As for `sqlite3_column_name16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_column_origin_name16(
    stmt: *mut Sqlite3Stmt,
    i_col: c_int,
) -> *const c_void {
    statement_text(stmt, sqlite3_column_origin_name(stmt, i_col))
}

/// `text`, which belongs to `stmt`, in UTF-16 that belongs to it as well.
unsafe fn statement_text(stmt: *mut Sqlite3Stmt, text: *const c_char) -> *const c_void {
    let (Some(stmt), false) = (stmt.as_ref(), text.is_null()) else {
        return std::ptr::null();
    };
    let text = CStr::from_ptr(text);
    stmt.utf16_texts
        .borrow_mut()
        .entry(text.to_owned())
        .or_insert_with(|| TextEncoding::UTF16_NATIVE.encode(text.to_bytes_with_nul()))
        .as_ptr()
        .cast()
}

// ── Values and results ──────────────────────────────────────────────

/// A value as terminated UTF-16 text in the byte order of this machine, or
/// null for NULL.
///
/// # Safety
/// `value` must be null or a valid value, which owns the returned string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_text16(value: *mut Sqlite3Value) -> *const c_void {
    value_text(value, TextEncoding::UTF16_NATIVE)
}

/// A value as terminated little-endian UTF-16 text, or null for NULL.
///
/// # Safety
/// As for `sqlite3_value_text16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_text16le(value: *mut Sqlite3Value) -> *const c_void {
    value_text(value, TextEncoding::Utf16Le)
}

/// A value as terminated big-endian UTF-16 text, or null for NULL.
///
/// # Safety
/// As for `sqlite3_value_text16`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_text16be(value: *mut Sqlite3Value) -> *const c_void {
    value_text(value, TextEncoding::Utf16Be)
}

unsafe fn value_text(value: *mut Sqlite3Value, encoding: TextEncoding) -> *const c_void {
    value
        .as_ref()
        .and_then(|value| value.as_utf16(encoding))
        .map_or(std::ptr::null(), |text| text.as_ptr().cast())
}

/// The number of bytes of a value as UTF-16 text. For a BLOB it is that of its
/// own bytes, until its text has been asked for.
///
/// # Safety
/// `value` must be null or a valid value.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_bytes16(value: *mut Sqlite3Value) -> c_int {
    let encoding = TextEncoding::UTF16_NATIVE;
    let text = match (value.as_ref(), engine_value(value)) {
        (Some(value), SqliteValue::Blob(bytes)) => match value.utf16_cell(encoding).get() {
            Some(text) => Some(text.as_slice()),
            None => return usize_to_c_int_saturating(bytes.len()),
        },
        (value, _) => value.and_then(|value| value.as_utf16(encoding)),
    };
    // The last unit is the terminator.
    usize_to_c_int_saturating(text.map_or(0, |text| 2 * (text.len() - 1)))
}

/// `sqlite3_result_text` for UTF-16 in the byte order of this machine, whose
/// length is also in bytes.
///
/// # Safety
/// As for `sqlite3_result_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_text16(
    context: *mut Sqlite3Context,
    text: *const c_void,
    length: c_int,
    destructor: SqliteDestructor,
) {
    let encoding = TextEncoding::UTF16_NATIVE;
    Sqlite3Context::return_text(context, text, length, encoding, destructor);
}

/// `sqlite3_result_text` for little-endian UTF-16, whose length is also in
/// bytes.
///
/// # Safety
/// As for `sqlite3_result_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_text16le(
    context: *mut Sqlite3Context,
    text: *const c_void,
    length: c_int,
    destructor: SqliteDestructor,
) {
    Sqlite3Context::return_text(context, text, length, TextEncoding::Utf16Le, destructor);
}

/// `sqlite3_result_text` for big-endian UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_result_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_text16be(
    context: *mut Sqlite3Context,
    text: *const c_void,
    length: c_int,
    destructor: SqliteDestructor,
) {
    Sqlite3Context::return_text(context, text, length, TextEncoding::Utf16Be, destructor);
}

/// `sqlite3_result_error` for UTF-16, whose length is also in bytes.
///
/// # Safety
/// As for `sqlite3_result_error`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_error16(
    context: *mut Sqlite3Context,
    message: *const c_void,
    length: c_int,
) {
    Sqlite3Context::return_error(context, message, length, TextEncoding::UTF16_NATIVE);
}

// ── Functions and collations ────────────────────────────────────────

/// `sqlite3_create_function` with a name in UTF-16.
///
/// # Safety
/// As for `sqlite3_create_function`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_function16(
    db: *mut Sqlite3,
    name: *const c_void,
    n_arg: c_int,
    flags: c_int,
    user_data: *mut c_void,
    call: Option<FunctionCallback>,
    step: Option<FunctionCallback>,
    finalize: Option<FinalCallback>,
) -> c_int {
    if name.is_null() {
        return SQLITE_MISUSE;
    }
    let name = c_string_from_utf16(name);
    let name = name.as_ptr();
    sqlite3_create_function_v2(
        db, name, n_arg, flags, user_data, call, step, finalize, None,
    )
}

/// `sqlite3_create_collation` with a name in UTF-16.
///
/// # Safety
/// As for `sqlite3_create_collation`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_collation16(
    db: *mut Sqlite3,
    name: *const c_void,
    encoding: c_int,
    user_data: *mut c_void,
    compare: Option<CompareCallback>,
) -> c_int {
    if name.is_null() {
        return SQLITE_MISUSE;
    }
    let name = c_string_from_utf16(name);
    sqlite3_create_collation_v2(db, name.as_ptr(), encoding, user_data, compare, None)
}

/// `sqlite3_collation_needed` for a callback that wants the name in UTF-16.
///
/// # Safety
/// As for `sqlite3_collation_needed`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_collation_needed16(
    db: *mut Sqlite3,
    context: *mut c_void,
    callback: Option<unsafe extern "C" fn(*mut c_void, *mut Sqlite3, c_int, *const c_void)>,
) -> c_int {
    let Some(handle) = db.as_ref() else {
        return SQLITE_MISUSE;
    };
    handle
        .collation_needed
        .set(callback.map(|callback| CollationNeeded {
            callback: CollationNeededCallback::Utf16(callback),
            context,
        }));
    SQLITE_OK
}
