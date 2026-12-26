//! Application-defined functions and collations of the C API.
//!
//! The engine calls a registered function through the traits of
//! `fsqlite-func`; the types here turn such a call into one of the caller's C
//! callbacks, which reads its arguments through `sqlite3_value_*` and answers
//! through `sqlite3_result_*`.

use std::cell::RefCell;
use std::cmp::Ordering;
use std::ffi::CStr;
use std::os::raw::{c_char, c_double, c_int, c_uchar, c_void};
use std::sync::Arc;

use fsqlite_error::{ErrorCode, FrankenError};
use fsqlite_func::{
    AggregateFunction, CollationFunction, FunctionTrust, ScalarFunction, WindowFunction,
};
use fsqlite_types::value::SqliteValue;
use fsqlite_types::{SmallText, TypeAffinity, limits};

use super::{
    AppPointer, AuxiliaryData, OwnedPointer, SQLITE_BLOB, SQLITE_BUSY, SQLITE_ERROR, SQLITE_FLOAT,
    SQLITE_INTEGER, SQLITE_LIMIT_LENGTH, SQLITE_MISUSE, SQLITE_NOMEM, SQLITE_NULL, SQLITE_OK,
    SQLITE_TEXT, SQLITE_TOOBIG, Sqlite3, Sqlite3Value, SqliteDestructor, TextEncoding,
    ValueContent, allocate_c_string, connection_of, contained, engine_value, is_open,
    run_bind_destructor, sqlite3_free, usize_to_c_int_saturating,
};

/// An application-defined function, or xStep or xInverse of an aggregate.
pub type FunctionCallback =
    unsafe extern "C" fn(context: *mut Sqlite3Context, argc: c_int, argv: *mut *mut Sqlite3Value);
/// xFinal or xValue of an aggregate.
pub type FinalCallback = unsafe extern "C" fn(context: *mut Sqlite3Context);
/// An application-defined collation.
pub type CompareCallback = unsafe extern "C" fn(
    context: *mut c_void,
    left_length: c_int,
    left: *const c_void,
    right_length: c_int,
    right: *const c_void,
) -> c_int;

/// What the calls for one aggregation share.
#[derive(Default)]
struct AggregateMemory {
    /// The memory of `sqlite3_aggregate_context`, aligned for any C object.
    blocks: Option<Box<[u128]>>,
    /// How often a row was added or taken out.
    steps: c_int,
}

// ── Arguments ───────────────────────────────────────────────────────

fn type_code(value: &SqliteValue) -> c_int {
    match value {
        SqliteValue::Null => SQLITE_NULL,
        SqliteValue::Integer(_) => SQLITE_INTEGER,
        SqliteValue::Float(_) => SQLITE_FLOAT,
        SqliteValue::Text(_) => SQLITE_TEXT,
        SqliteValue::Blob(_) => SQLITE_BLOB,
    }
}

/// The storage class of an argument.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_type(value: *mut Sqlite3Value) -> c_int {
    type_code(engine_value(value))
}

/// The storage class of an argument, counting text that looks like a number
/// as that number.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_numeric_type(value: *mut Sqlite3Value) -> c_int {
    match engine_value(value) {
        text @ SqliteValue::Text(_) => {
            type_code(&text.clone().apply_affinity(TypeAffinity::Numeric))
        }
        other => type_code(other),
    }
}

/// An argument as a 64-bit integer.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_int64(value: *mut Sqlite3Value) -> i64 {
    engine_value(value).to_integer()
}

/// The low 32 bits of an argument as an integer.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_int(value: *mut Sqlite3Value) -> c_int {
    sqlite3_value_int64(value) as c_int
}

/// An argument as a floating-point number.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_double(value: *mut Sqlite3Value) -> c_double {
    engine_value(value).to_float()
}

/// An argument as null-terminated UTF-8 text, or null for NULL.
///
/// # Safety
/// `value` must be null or an argument of the running callback, which owns the
/// returned string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_text(value: *mut Sqlite3Value) -> *const c_char {
    value
        .as_ref()
        .and_then(|value| value.as_text())
        .map_or(std::ptr::null(), |text| text.as_ptr().cast())
}

/// The bytes of an argument, or null for NULL and for a BLOB or text without
/// any.
///
/// # Safety
/// `value` must be null or an argument of the running callback, which owns the
/// returned bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_blob(value: *mut Sqlite3Value) -> *const c_void {
    match engine_value(value) {
        SqliteValue::Blob(bytes) if bytes.is_empty() => std::ptr::null(),
        SqliteValue::Blob(bytes) => bytes.as_ptr().cast(),
        SqliteValue::Text(text) if text.is_empty() => std::ptr::null(),
        _ => sqlite3_value_text(value).cast(),
    }
}

/// The number of bytes of a BLOB argument, or of any other as text.
///
/// # Safety
/// `value` must be null or an argument of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_bytes(value: *mut Sqlite3Value) -> c_int {
    let length = match engine_value(value) {
        SqliteValue::Null => 0,
        SqliteValue::Blob(bytes) => value
            .as_ref()
            .and_then(|value| value.text.get())
            .map_or(bytes.len(), |text| text.len() - 1),
        SqliteValue::Text(text) => text.len(),
        SqliteValue::Integer(_) | SqliteValue::Float(_) => value
            .as_ref()
            .and_then(|value| value.as_text())
            .map_or(0, |text| text.len() - 1),
    };
    usize_to_c_int_saturating(length)
}

/// The encoding of a value's text, which is always UTF-8 here.
///
/// # Safety
/// `value` must be null or a valid value.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_encoding(_value: *mut Sqlite3Value) -> c_int {
    SQLITE_UTF8
}

/// A copy of `value` that lasts until `sqlite3_value_free`, or null for null.
///
/// # Safety
/// `value` must be null or a valid value.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_dup(value: *const Sqlite3Value) -> *mut Sqlite3Value {
    let Some(original) = value.as_ref() else {
        return std::ptr::null_mut();
    };
    let copy = ValueContent::Owned(original.get().clone());
    Box::into_raw(Box::new(Sqlite3Value::new(copy, original.blob_encoding)))
}

/// Free a copy that `sqlite3_value_dup` made.
///
/// # Safety
/// `value` must be null or such a copy, which nothing may use afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_value_free(value: *mut Sqlite3Value) {
    if !value.is_null() {
        drop(Box::from_raw(value));
    }
}

// ── Results ─────────────────────────────────────────────────────────

/// One call of an application-defined function: where the callback finds its
/// surroundings and leaves its result.
pub struct Sqlite3Context {
    db: *mut Sqlite3,
    /// What the function was registered with, which tells it from others.
    function: *const c_void,
    args: *const [SqliteValue],
    user_data: AppPointer,
    /// The result, or the text of an error.
    result: SqliteValue,
    /// 0 for a result, -1 for one that `sqlite3_result_error_code(ctx, 0)`
    /// confirmed, else the code of an error.
    error: c_int,
    /// Null in a call that has no `sqlite3_aggregate_context`.
    memory: *mut AggregateMemory,
}

impl Sqlite3Context {
    fn set_error(&mut self, code: c_int) {
        self.error = code;
        self.result = SqliteValue::Text(SmallText::new(ErrorCode::message(code)));
    }

    /// Leave `value` as the result, or the error of a value over the
    /// connection's length limit.
    unsafe fn set_result(&mut self, value: SqliteValue) {
        if (*self.db).is_too_long(&value) {
            self.set_error(SQLITE_TOOBIG);
        } else {
            self.result = value;
        }
    }

    /// Leave the text at `text` as the result of the call of `context`:
    /// `length` bytes in `encoding`, or up to its terminator if that is
    /// negative.
    pub(super) unsafe fn return_text(
        context: *mut Self,
        text: *const c_void,
        length: c_int,
        encoding: TextEncoding,
        destructor: SqliteDestructor,
    ) {
        if text.is_null() {
            return sqlite3_result_null(context);
        }
        if let Some(context) = context.as_mut() {
            context.set_result(SqliteValue::Text(encoding.decode(text, length)));
        }
        run_bind_destructor(destructor, text);
    }

    /// Fail the call of `context` with the message at `message`, which is given
    /// like the text of [`Self::return_text`].
    pub(super) unsafe fn return_error(
        context: *mut Self,
        message: *const c_void,
        length: c_int,
        encoding: TextEncoding,
    ) {
        if let Some(context) = context.as_mut() {
            context.error = SQLITE_ERROR;
            context.result = if message.is_null() {
                SqliteValue::Null
            } else {
                SqliteValue::Text(encoding.decode(message, length))
            };
        }
    }

    /// Fail the call of `context` over a result longer than any value, which is
    /// then not looked at.
    unsafe fn refuse_length(context: *mut Self, data: *const c_void, destructor: SqliteDestructor) {
        run_bind_destructor(destructor, data);
        sqlite3_result_error_toobig(context);
    }

    /// The argument that auxiliary data belongs to.
    unsafe fn argument(&self, index: c_int) -> Option<&SqliteValue> {
        let args = &*self.args;
        args.get(usize::try_from(index).ok()?)
    }

    /// Whether `entry` is this function's, or this statement's, for `argument`.
    unsafe fn is_entry(&self, entry: &AuxiliaryData, argument: c_int) -> bool {
        entry.execution == (*self.db).executing.get()
            && entry.argument == argument
            && (argument < 0 || entry.function == self.function)
    }

    /// Whether `entry` is what [`Self::is_entry`] says and was kept for the
    /// value that `argument` has now.
    unsafe fn is_current_entry(&self, entry: &AuxiliaryData, argument: c_int) -> bool {
        let value = self.argument(argument);
        self.is_entry(entry, argument)
            && entry.value.as_ref() == value
            // The integer 1 and the number 1.0 are equal, but not the same.
            && entry.value.as_ref().map(type_code) == value.map(type_code)
    }

    /// Drop what the function kept for arguments that it does not have. As in
    /// SQLite, that lasts for one call.
    unsafe fn forget_missing_arguments(&self) {
        let mut entries = (*self.db).auxiliary_data.borrow_mut();
        let forgotten: Vec<AuxiliaryData> = entries
            .extract_if(.., |entry| {
                entry.value.is_none() && entry.argument >= 0 && self.is_entry(entry, entry.argument)
            })
            .collect();
        // The destructors may use the list again.
        drop(entries);
        drop(forgotten);
    }

    fn finish(self) -> Result<SqliteValue, FrankenError> {
        if self.error <= 0 {
            return Ok(self.result);
        }
        let message = match &self.result {
            SqliteValue::Null => ErrorCode::message(self.error).to_owned(),
            text => text.to_text(),
        };
        Err(FrankenError::FunctionResultCode {
            code: self.error,
            message,
        })
    }
}

/// Return NULL from the running function.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_null(context: *mut Sqlite3Context) {
    if let Some(context) = context.as_mut() {
        context.result = SqliteValue::Null;
    }
}

/// Return a 64-bit integer from the running function.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_int64(context: *mut Sqlite3Context, value: i64) {
    if let Some(context) = context.as_mut() {
        context.result = SqliteValue::Integer(value);
    }
}

/// Return a 32-bit integer from the running function.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_int(context: *mut Sqlite3Context, value: c_int) {
    sqlite3_result_int64(context, i64::from(value));
}

/// Return a floating-point number from the running function. NaN is NULL.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_double(context: *mut Sqlite3Context, value: c_double) {
    if let Some(context) = context.as_mut() {
        context.result = if value.is_nan() {
            SqliteValue::Null
        } else {
            SqliteValue::Float(value)
        };
    }
}

/// Return UTF-8 text from the running function: `length` bytes, or up to the
/// first NUL if it is negative. A null pointer is NULL. The text is copied,
/// and a real destructor then runs at once.
///
/// # Safety
/// `context` must be null or the context of the running callback, and `text`
/// null or readable as described.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_text(
    context: *mut Sqlite3Context,
    text: *const c_char,
    length: c_int,
    destructor: SqliteDestructor,
) {
    let encoding = TextEncoding::Utf8;
    Sqlite3Context::return_text(context, text.cast(), length, encoding, destructor);
}

/// Return a BLOB of `length` bytes from the running function. A null pointer is
/// NULL. The bytes are copied, and a real destructor then runs at once.
///
/// # Safety
/// `context` must be null or the context of the running callback, and `data`
/// null or readable for `length` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_blob(
    context: *mut Sqlite3Context,
    data: *const c_void,
    length: c_int,
    destructor: SqliteDestructor,
) {
    if data.is_null() {
        return sqlite3_result_null(context);
    }
    if let Some(context) = context.as_mut() {
        let length = usize::try_from(length).unwrap_or(0);
        let bytes = std::slice::from_raw_parts(data.cast::<u8>(), length);
        context.set_result(SqliteValue::Blob(bytes.into()));
    }
    run_bind_destructor(destructor, data);
}

/// `sqlite3_result_blob` with a 64-bit length.
///
/// # Safety
/// As for `sqlite3_result_blob`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_blob64(
    context: *mut Sqlite3Context,
    data: *const c_void,
    length: u64,
    destructor: SqliteDestructor,
) {
    match c_int::try_from(length) {
        Ok(length) => sqlite3_result_blob(context, data, length, destructor),
        Err(_) => Sqlite3Context::refuse_length(context, data, destructor),
    }
}

/// Return text of `length` bytes in `encoding`, one of `SQLITE_UTF8`,
/// `SQLITE_UTF8_ZT`, `SQLITE_UTF16`, `SQLITE_UTF16LE` and `SQLITE_UTF16BE`,
/// from the running function. Otherwise like `sqlite3_result_text`.
///
/// # Safety
/// As for `sqlite3_result_text`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_text64(
    context: *mut Sqlite3Context,
    text: *const c_char,
    length: u64,
    destructor: SqliteDestructor,
    encoding: c_uchar,
) {
    match c_int::try_from(length) {
        Ok(length) => {
            let encoding = TextEncoding::of_text64(encoding);
            Sqlite3Context::return_text(context, text.cast(), length, encoding, destructor);
        }
        Err(_) => Sqlite3Context::refuse_length(context, text.cast(), destructor),
    }
}

/// Return a BLOB of `length` zero bytes from the running function.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_zeroblob(context: *mut Sqlite3Context, length: c_int) {
    sqlite3_result_zeroblob64(context, u64::try_from(length).unwrap_or(0));
}

/// Return a BLOB of `length` zero bytes from the running function. The answer
/// is `SQLITE_TOOBIG`, which is then also the function's error, if that is over
/// the length limit.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_zeroblob64(
    context: *mut Sqlite3Context,
    length: u64,
) -> c_int {
    let Some(context) = context.as_mut() else {
        return SQLITE_MISUSE;
    };
    match usize::try_from(length) {
        Ok(length) if length <= (*context.db).limit(SQLITE_LIMIT_LENGTH) => {
            context.result = SqliteValue::Blob(vec![0_u8; length].into());
            SQLITE_OK
        }
        _ => {
            context.set_error(SQLITE_TOOBIG);
            SQLITE_TOOBIG
        }
    }
}

/// Return a copy of `value` from the running function.
///
/// # Safety
/// `context` must be null or the context of the running callback, and `value`
/// null or one of its arguments.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_value(
    context: *mut Sqlite3Context,
    value: *mut Sqlite3Value,
) {
    if let Some(context) = context.as_mut() {
        context.set_result(engine_value(value).clone());
    }
}

/// Fail the running function with `SQLITE_ERROR` and a UTF-8 message of
/// `length` bytes, or up to its first NUL if that is negative.
///
/// # Safety
/// `context` must be null or the context of the running callback, and `message`
/// null or readable as described.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_error(
    context: *mut Sqlite3Context,
    message: *const c_char,
    length: c_int,
) {
    Sqlite3Context::return_error(context, message.cast(), length, TextEncoding::Utf8);
}

/// Fail the running function with `code`. A message that
/// `sqlite3_result_error` set before is kept.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_error_code(context: *mut Sqlite3Context, code: c_int) {
    if let Some(context) = context.as_mut() {
        if matches!(context.result, SqliteValue::Null) {
            context.set_error(code);
        }
        context.error = if code == SQLITE_OK { -1 } else { code };
    }
}

/// Fail the running function because a string or BLOB is too long.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_error_toobig(context: *mut Sqlite3Context) {
    if let Some(context) = context.as_mut() {
        context.set_error(SQLITE_TOOBIG);
    }
}

/// Fail the running function because memory ran out.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_error_nomem(context: *mut Sqlite3Context) {
    if let Some(context) = context.as_mut() {
        context.set_error(SQLITE_NOMEM);
    }
}

/// The pointer the running function was registered with.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_user_data(context: *mut Sqlite3Context) -> *mut c_void {
    context
        .as_ref()
        .map_or(std::ptr::null_mut(), |context| context.user_data.get())
}

/// The connection that runs the function.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_context_db_handle(context: *mut Sqlite3Context) -> *mut Sqlite3 {
    context
        .as_ref()
        .map_or(std::ptr::null_mut(), |context| context.db)
}

/// The memory that all calls for one aggregation share. The first call that
/// asks for more than 0 bytes allocates them, filled with zeros; before it the
/// answer is null.
///
/// # Safety
/// `context` must be null or the context of the running callback. The memory
/// is freed after xFinal.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_aggregate_context(
    context: *mut Sqlite3Context,
    size: c_int,
) -> *mut c_void {
    let Some(memory) = context.as_ref().and_then(|context| context.memory.as_mut()) else {
        return std::ptr::null_mut();
    };
    let blocks = &mut memory.blocks;
    if blocks.is_none()
        && let Ok(size @ 1..) = usize::try_from(size)
    {
        let count = size.div_ceil(size_of::<u128>());
        *blocks = Some(vec![0_u128; count].into_boxed_slice());
    }
    blocks
        .as_mut()
        .map_or(std::ptr::null_mut(), |blocks| blocks.as_mut_ptr().cast())
}

/// How often xStep and xInverse have been called for the running aggregation,
/// the current call included.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_aggregate_count(context: *mut Sqlite3Context) -> c_int {
    context
        .as_ref()
        .and_then(|context| context.memory.as_ref())
        .map_or(0, |memory| memory.steps)
}

// ── Auxiliary data ──────────────────────────────────────────────────

/// For how many values of one argument a function's auxiliary data is kept: a
/// statement may call it with several constants.
const MAX_AUXILIARY_VALUES: usize = 8;

/// What `sqlite3_set_auxdata` kept for `argument`, counted from 0, or null.
///
/// SQLite keeps such data while the statement runs, for arguments that are
/// constant. Here it is found again by the value of the argument, constant or
/// not, and kept for the last few values, which all calls of the function in the
/// statement share. Data for a negative `argument` is shared by all functions of
/// the statement, and data for an argument that the function does not have lasts
/// for one call.
///
/// # Safety
/// `context` must be null or the context of the running callback.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_get_auxdata(
    context: *mut Sqlite3Context,
    argument: c_int,
) -> *mut c_void {
    let Some(context) = context.as_ref() else {
        return std::ptr::null_mut();
    };
    (*context.db)
        .auxiliary_data
        .borrow()
        .iter()
        .find(|entry| context.is_current_entry(entry, argument))
        .map_or(std::ptr::null_mut(), |entry| entry.data.pointer)
}

/// Keep `data` for `argument` of the running function, see
/// `sqlite3_get_auxdata`. The destructor runs when the data is replaced or the
/// statement ends, or at once if the data cannot be kept.
///
/// # Safety
/// `context` must be null or the context of the running callback. The
/// destructor must be safe to call with `data`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_set_auxdata(
    context: *mut Sqlite3Context,
    argument: c_int,
    data: *mut c_void,
    destructor: SqliteDestructor,
) {
    // Runs the destructor when it is dropped.
    let data = OwnedPointer {
        pointer: data,
        destructor,
    };
    let Some(context) = context.as_ref() else {
        return;
    };
    let handle = &*context.db;
    if handle.executing.get() == 0 {
        return;
    }
    let entry = AuxiliaryData {
        execution: handle.executing.get(),
        function: context.function,
        argument,
        value: context.argument(argument).cloned(),
        data,
    };
    let mut entries = handle.auxiliary_data.borrow_mut();
    let earlier = entries
        .iter()
        .position(|entry| context.is_current_entry(entry, argument))
        .or_else(|| {
            // The oldest, once there are enough.
            let mut kept = entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| context.is_entry(entry, argument));
            let oldest = kept.next()?.0;
            (kept.count() + 1 >= MAX_AUXILIARY_VALUES).then_some(oldest)
        });
    let replaced = earlier.map(|earlier| entries.remove(earlier));
    entries.push(entry);
    // A destructor may use this list again.
    drop(entries);
    drop(replaced);
}

// ── Callbacks as engine functions ───────────────────────────────────

/// What a function or collation was registered with. Its destructor runs when
/// the last user of the registration is gone.
struct Application {
    db: *mut Sqlite3,
    user_data: AppPointer,
    destructor: SqliteDestructor,
}

// SAFETY: the engine runs application-defined functions on the thread that
// uses the connection. The caller of the C API must not use one connection on
// two threads at once, and vouches for its callbacks.
unsafe impl Send for Application {}
// SAFETY: as above.
unsafe impl Sync for Application {}

impl Drop for Application {
    fn drop(&mut self) {
        if let Some(destructor) = self.destructor {
            // SAFETY: the caller registered the destructor for this pointer.
            unsafe { destructor(self.user_data.get()) };
        }
    }
}

impl Application {
    /// Run `callback` with `args` and return what it left in its context.
    unsafe fn call(
        &self,
        args: &[SqliteValue],
        memory: *mut AggregateMemory,
        callback: impl FnOnce(*mut Sqlite3Context, c_int, *mut *mut Sqlite3Value),
    ) -> Result<SqliteValue, FrankenError> {
        let blob_encoding = (*self.db).text_encoding();
        let mut values: Vec<Sqlite3Value> = args
            .iter()
            .map(|value| Sqlite3Value::new(ValueContent::Borrowed(value), blob_encoding))
            .collect();
        let mut pointers: Vec<*mut Sqlite3Value> =
            values.iter_mut().map(std::ptr::from_mut).collect();
        let mut context = Sqlite3Context {
            db: self.db,
            function: std::ptr::from_ref(self).cast(),
            args,
            user_data: self.user_data,
            result: SqliteValue::Null,
            error: 0,
            memory,
        };
        callback(
            &raw mut context,
            usize_to_c_int_saturating(pointers.len()),
            pointers.as_mut_ptr(),
        );
        context.forget_missing_arguments();
        context.finish()
    }
}

struct ScalarCallback {
    name: String,
    n_arg: c_int,
    deterministic: bool,
    call: FunctionCallback,
    application: Application,
}

impl ScalarFunction for ScalarCallback {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue, FrankenError> {
        // SAFETY: the caller of the C API registered this callback for calls
        // with these arguments.
        unsafe {
            self.application
                .call(args, std::ptr::null_mut(), |context, argc, argv| {
                    (self.call)(context, argc, argv);
                })
        }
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

struct AggregateCallbacks {
    name: String,
    n_arg: c_int,
    step: FunctionCallback,
    finalize: FinalCallback,
    /// xValue and xInverse of a window function.
    window: Option<(FinalCallback, FunctionCallback)>,
    application: Application,
}

/// An aggregate function, shared with the aggregations it has running.
struct Aggregate(Arc<AggregateCallbacks>);

/// One running aggregation.
struct Aggregation {
    callbacks: Arc<AggregateCallbacks>,
    memory: AggregateMemory,
    /// Whether a callback ran and xFinal did not: it then runs even if the
    /// statement fails, so that the application can release what it holds.
    unfinished: bool,
}

impl Aggregation {
    fn call(
        &mut self,
        args: &[SqliteValue],
        callback: impl FnOnce(*mut Sqlite3Context, c_int, *mut *mut Sqlite3Value),
    ) -> Result<SqliteValue, FrankenError> {
        self.unfinished = true;
        // SAFETY: the caller of the C API registered these callbacks for calls
        // with these arguments.
        unsafe {
            self.callbacks
                .application
                .call(args, &raw mut self.memory, callback)
        }
    }

    /// Call xStep or xInverse with a row.
    fn take_row(
        &mut self,
        args: &[SqliteValue],
        callback: FunctionCallback,
    ) -> Result<(), FrankenError> {
        self.memory.steps = self.memory.steps.saturating_add(1);
        // SAFETY: as in `call`.
        self.call(args, |context, argc, argv| unsafe {
            callback(context, argc, argv);
        })
        .map(|_| ())
    }

    fn finish(&mut self) -> Result<SqliteValue, FrankenError> {
        let finalize = self.callbacks.finalize;
        // SAFETY: as in `call`.
        let result = self.call(&[], |context, _, _| unsafe { finalize(context) });
        self.unfinished = false;
        result
    }
}

impl Drop for Aggregation {
    fn drop(&mut self) {
        if self.unfinished {
            // The statement already has its own outcome.
            let _ = self.finish();
        }
    }
}

impl AggregateFunction for Aggregate {
    type State = Aggregation;

    fn initial_state(&self) -> Aggregation {
        Aggregation {
            callbacks: Arc::clone(&self.0),
            memory: AggregateMemory::default(),
            unfinished: false,
        }
    }

    fn step(&self, state: &mut Aggregation, args: &[SqliteValue]) -> Result<(), FrankenError> {
        state.take_row(args, self.0.step)
    }

    fn finalize(&self, mut state: Aggregation) -> Result<SqliteValue, FrankenError> {
        state.finish()
    }

    fn num_args(&self) -> i32 {
        self.0.n_arg
    }

    fn name(&self) -> &str {
        &self.0.name
    }
}

impl WindowFunction for Aggregate {
    // xValue may change the aggregation, which the engine lends it shared.
    type State = RefCell<Aggregation>;

    fn initial_state(&self) -> Self::State {
        RefCell::new(AggregateFunction::initial_state(self))
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<(), FrankenError> {
        AggregateFunction::step(self, state.get_mut(), args)
    }

    fn inverse(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<(), FrankenError> {
        let Some((_, inverse)) = self.0.window else {
            return Err(FrankenError::internal("a window function without xInverse"));
        };
        state.get_mut().take_row(args, inverse)
    }

    fn value(&self, state: &Self::State) -> Result<SqliteValue, FrankenError> {
        let Some((value, _)) = self.0.window else {
            return Err(FrankenError::internal("a window function without xValue"));
        };
        // SAFETY: as in `Aggregation::call`.
        state
            .borrow_mut()
            .call(&[], |context, _, _| unsafe { value(context) })
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue, FrankenError> {
        AggregateFunction::finalize(self, state.into_inner())
    }

    fn num_args(&self) -> i32 {
        self.0.n_arg
    }

    fn name(&self) -> &str {
        &self.0.name
    }
}

// ── Registering functions ───────────────────────────────────────────

pub const SQLITE_UTF8: c_int = 1;
pub const SQLITE_UTF16LE: c_int = 2;
pub const SQLITE_UTF16BE: c_int = 3;
pub const SQLITE_UTF16: c_int = 4;
pub const SQLITE_ANY: c_int = 5;
pub const SQLITE_UTF16_ALIGNED: c_int = 8;
pub const SQLITE_DETERMINISTIC: c_int = 0x800;
pub const SQLITE_DIRECTONLY: c_int = 0x0008_0000;
pub const SQLITE_INNOCUOUS: c_int = 0x0020_0000;

/// The callbacks of one registration, as the C API takes them.
struct Callbacks {
    call: Option<FunctionCallback>,
    step: Option<FunctionCallback>,
    finalize: Option<FinalCallback>,
    value: Option<FinalCallback>,
    inverse: Option<FunctionCallback>,
}

/// The longest name of a function.
const MAX_FUNCTION_NAME: usize = 255;

/// Register the function that `callbacks` describe, or remove the one with
/// this name and number of arguments if they are all null.
///
/// # Safety
/// `db` must be null or a valid handle and `name` null or null-terminated. The
/// callbacks must be safe to call until the destructor of `application` runs.
unsafe fn register_function(
    db: *mut Sqlite3,
    name: *const c_char,
    n_arg: c_int,
    flags: c_int,
    callbacks: &Callbacks,
    application: Application,
) -> c_int {
    let &Callbacks {
        call,
        step,
        finalize,
        value,
        inverse,
    } = callbacks;
    if !is_open(db)
        || name.is_null()
        || (call.is_some() && finalize.is_some())
        || step.is_some() != finalize.is_some()
        || value.is_some() != inverse.is_some()
        || !(-1..=c_int::from(limits::MAX_FUNCTION_ARG)).contains(&n_arg)
    {
        return SQLITE_MISUSE;
    }
    let name = match CStr::from_ptr(name).to_str() {
        Ok(name) if name.len() <= MAX_FUNCTION_NAME => name.to_owned(),
        _ => return SQLITE_MISUSE,
    };
    let handle = &*db;
    let Some(conn) = handle.open_connection() else {
        return SQLITE_MISUSE;
    };
    if handle.has_busy_statement() && conn.has_function(&name, n_arg) {
        return handle.set_error_message_and_code(
            "unable to delete/modify user-function due to active statements",
            SQLITE_BUSY,
        );
    }
    let trust = FunctionTrust {
        direct_only: flags & SQLITE_DIRECTONLY != 0,
        innocuous: flags & SQLITE_INNOCUOUS != 0,
    };

    // A destructor that runs here, of a function this one replaces, may use
    // the connection; the engine then holds none of its own locks.
    let registered = contained("sqlite3_create_function", || {
        match (call, step.zip(finalize)) {
            (Some(call), _) => {
                let deterministic = flags & SQLITE_DETERMINISTIC != 0;
                conn.register_scalar_function_with_trust(
                    ScalarCallback {
                        name,
                        n_arg,
                        deterministic,
                        call,
                        application,
                    },
                    deterministic,
                    trust,
                );
            }
            (None, Some((step, finalize))) => {
                let window = value.zip(inverse);
                let aggregate = Aggregate(Arc::new(AggregateCallbacks {
                    name,
                    n_arg,
                    step,
                    finalize,
                    window,
                    application,
                }));
                if window.is_some() {
                    conn.register_window_function_with_trust(aggregate, trust);
                } else {
                    conn.register_aggregate_function_with_trust(aggregate, trust);
                }
            }
            (None, None) => conn.remove_function(&name, n_arg),
        }
        Ok(())
    });
    match registered {
        Ok(()) => SQLITE_OK,
        Err(error) => handle.set_error(&error),
    }
}

/// Register a scalar function (`call`) or an aggregate (`step` and
/// `finalize`), or remove the function if all three are null.
///
/// # Safety
/// `db` must be null or a valid handle and `name` null or null-terminated. The
/// callbacks must be safe to call with `user_data` until the function is
/// replaced or removed or the connection is closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_function(
    db: *mut Sqlite3,
    name: *const c_char,
    n_arg: c_int,
    flags: c_int,
    user_data: *mut c_void,
    call: Option<FunctionCallback>,
    step: Option<FunctionCallback>,
    finalize: Option<FinalCallback>,
) -> c_int {
    sqlite3_create_function_v2(
        db, name, n_arg, flags, user_data, call, step, finalize, None,
    )
}

/// `sqlite3_create_function` with a destructor for `user_data`, which runs
/// when the function is replaced or removed, when the connection is closed,
/// and when this call fails.
///
/// # Safety
/// As for `sqlite3_create_function`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_function_v2(
    db: *mut Sqlite3,
    name: *const c_char,
    n_arg: c_int,
    flags: c_int,
    user_data: *mut c_void,
    call: Option<FunctionCallback>,
    step: Option<FunctionCallback>,
    finalize: Option<FinalCallback>,
    destructor: SqliteDestructor,
) -> c_int {
    register_function(
        db,
        name,
        n_arg,
        flags,
        &Callbacks {
            call,
            step,
            finalize,
            value: None,
            inverse: None,
        },
        Application {
            db,
            user_data: AppPointer(user_data),
            destructor,
        },
    )
}

/// Register an aggregate that also works as a window function, or remove it if
/// all callbacks are null.
///
/// # Safety
/// As for `sqlite3_create_function_v2`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_window_function(
    db: *mut Sqlite3,
    name: *const c_char,
    n_arg: c_int,
    flags: c_int,
    user_data: *mut c_void,
    step: Option<FunctionCallback>,
    finalize: Option<FinalCallback>,
    value: Option<FinalCallback>,
    inverse: Option<FunctionCallback>,
    destructor: SqliteDestructor,
) -> c_int {
    register_function(
        db,
        name,
        n_arg,
        flags,
        &Callbacks {
            call: None,
            step,
            finalize,
            value,
            inverse,
        },
        Application {
            db,
            user_data: AppPointer(user_data),
            destructor,
        },
    )
}

/// Make sure that there is a function `name` for `n_arg` arguments.
///
/// A new one only fails when it is called: SQLite's virtual tables put
/// functions in its place, which this library cannot do for an application's.
///
/// # Safety
/// `db` must be null or a valid handle, `name` null or terminated.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_overload_function(
    db: *mut Sqlite3,
    name: *const c_char,
    n_arg: c_int,
) -> c_int {
    let (Some(conn), false) = (connection_of(db), name.is_null()) else {
        return SQLITE_MISUSE;
    };
    let text = CStr::from_ptr(name);
    let exists = text
        .to_str()
        .is_ok_and(|text| conn.has_function(text, n_arg) || conn.has_function(text, -1));
    if exists {
        return SQLITE_OK;
    }
    sqlite3_create_function_v2(
        db,
        name,
        n_arg,
        SQLITE_UTF8,
        allocate_c_string(text.to_bytes()).cast(),
        Some(refuse_call),
        None,
        None,
        Some(sqlite3_free),
    )
}

/// The function that `sqlite3_overload_function` registers, with its name.
unsafe extern "C" fn refuse_call(
    context: *mut Sqlite3Context,
    _argc: c_int,
    _argv: *mut *mut Sqlite3Value,
) {
    let name = sqlite3_user_data(context).cast_const().cast();
    let name = CStr::from_ptr(name).to_string_lossy();
    let message = format!("unable to use function {name} in the requested context");
    let length = usize_to_c_int_saturating(message.len());
    Sqlite3Context::return_error(context, message.as_ptr().cast(), length, TextEncoding::Utf8);
}

// ── Collations ──────────────────────────────────────────────────────

struct CollationCallback {
    name: String,
    /// The form in which the callback wants its strings.
    encoding: TextEncoding,
    compare: CompareCallback,
    application: Application,
}

impl CollationCallback {
    /// Compare two strings of `T`, the units of the callback's encoding.
    fn call<T>(&self, left: &[T], right: &[T]) -> Ordering {
        // SAFETY: the caller of the C API registered this callback for strings
        // of this encoding.
        let order = unsafe {
            (self.compare)(
                self.application.user_data.get(),
                usize_to_c_int_saturating(size_of_val(left)),
                left.as_ptr().cast(),
                usize_to_c_int_saturating(size_of_val(right)),
                right.as_ptr().cast(),
            )
        };
        order.cmp(&0)
    }
}

impl CollationFunction for CollationCallback {
    fn name(&self) -> &str {
        &self.name
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> Ordering {
        if self.encoding == TextEncoding::Utf8 {
            return self.call(left, right);
        }
        let (left, right) = (self.encoding.encode(left), self.encoding.encode(right));
        self.call(&left, &right)
    }
}

/// Register a collation, or remove it if `compare` is null.
///
/// # Safety
/// `db` must be null or a valid handle and `name` null or null-terminated. The
/// callback must be safe to call with `user_data` until the collation is
/// replaced or removed or the connection is closed.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_collation(
    db: *mut Sqlite3,
    name: *const c_char,
    encoding: c_int,
    user_data: *mut c_void,
    compare: Option<CompareCallback>,
) -> c_int {
    sqlite3_create_collation_v2(db, name, encoding, user_data, compare, None)
}

/// `sqlite3_create_collation` with a destructor for `user_data`, which runs
/// when the collation is replaced or removed and when the connection is
/// closed, but not when this call fails.
///
/// # Safety
/// As for `sqlite3_create_collation`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_create_collation_v2(
    db: *mut Sqlite3,
    name: *const c_char,
    encoding: c_int,
    user_data: *mut c_void,
    compare: Option<CompareCallback>,
    destructor: SqliteDestructor,
) -> c_int {
    if name.is_null() || !is_open(db) {
        return SQLITE_MISUSE;
    }
    let handle = &*db;
    let (Some(conn), Some(encoding), Ok(name)) = (
        handle.open_connection(),
        TextEncoding::from_code(encoding),
        CStr::from_ptr(name).to_str(),
    ) else {
        return SQLITE_MISUSE;
    };
    if handle.has_busy_statement() && conn.has_collation(name) {
        return handle.set_error_message_and_code(
            "unable to delete/modify collation sequence due to active statements",
            SQLITE_BUSY,
        );
    }
    let application = Application {
        db,
        user_data: AppPointer(user_data),
        destructor,
    };
    let registered = contained("sqlite3_create_collation", || {
        if let Some(compare) = compare {
            conn.register_collation_function(CollationCallback {
                name: name.to_owned(),
                encoding,
                compare,
                application,
            });
        } else {
            conn.remove_collation(name);
            drop(application);
        }
        Ok(())
    });
    match registered {
        Ok(()) => {
            handle.clear_error();
            SQLITE_OK
        }
        Err(error) => handle.set_error(&error),
    }
}

// The expected answers are those of SQLite 3.54.1 to the same calls. What
// Python's sqlite3 module can reach is compared in tests/python_module.py.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        SQLITE_CONSTRAINT, SQLITE_DONE, SQLITE_ROW, sqlite3_close, sqlite3_column_text,
        sqlite3_errmsg, sqlite3_exec, sqlite3_extended_errcode, sqlite3_finalize,
        sqlite3_get_autocommit, sqlite3_open, sqlite3_prepare_v2, sqlite3_step,
    };
    use std::cell::Cell;
    use std::ffi::CString;
    use std::fmt::Write as _;
    use std::ptr::null_mut;

    unsafe fn open_memory() -> *mut Sqlite3 {
        let mut db = null_mut();
        assert_eq!(sqlite3_open(c":memory:".as_ptr(), &raw mut db), SQLITE_OK);
        db
    }

    /// The first column of the first row of `sql`, or the extended code and the
    /// text of its error.
    unsafe fn first(db: *mut Sqlite3, sql: &CStr) -> Result<String, (c_int, String)> {
        let text = |pointer: *const c_char| {
            if pointer.is_null() {
                "NULL".to_owned()
            } else {
                CStr::from_ptr(pointer).to_string_lossy().into_owned()
            }
        };
        let mut stmt = null_mut();
        sqlite3_prepare_v2(db, sql.as_ptr(), -1, &raw mut stmt, null_mut());
        let answer = if !stmt.is_null() && sqlite3_step(stmt) == SQLITE_ROW {
            Ok(text(sqlite3_column_text(stmt, 0)))
        } else {
            Err((sqlite3_extended_errcode(db), text(sqlite3_errmsg(db))))
        };
        sqlite3_finalize(stmt);
        answer
    }

    /// Register `call`, or remove the function if it is `None`.
    unsafe fn create(db: *mut Sqlite3, name: &CStr, n_arg: c_int, call: Option<FunctionCallback>) {
        let name = name.as_ptr();
        let rc =
            sqlite3_create_function(db, name, n_arg, SQLITE_UTF8, null_mut(), call, None, None);
        assert_eq!(rc, SQLITE_OK);
    }

    unsafe extern "C" fn count_call(counter: *mut c_void) {
        let counter = &*counter.cast::<Cell<u32>>();
        counter.set(counter.get() + 1);
    }

    unsafe extern "C" fn mine(
        context: *mut Sqlite3Context,
        _argc: c_int,
        _argv: *mut *mut Sqlite3Value,
    ) {
        sqlite3_result_text(context, c"mine".as_ptr(), -1, None);
    }

    unsafe extern "C" fn finish_with_null(context: *mut Sqlite3Context) {
        sqlite3_result_null(context);
    }

    #[test]
    fn destructor_runs_once_whatever_becomes_of_the_function() {
        unsafe {
            let db = open_memory();
            let destroyed = Cell::new(0);
            let counter = std::ptr::from_ref(&destroyed).cast_mut().cast::<c_void>();
            let create = |name: &CStr, n_arg, call, finalize| {
                sqlite3_create_function_v2(
                    db,
                    name.as_ptr(),
                    n_arg,
                    SQLITE_UTF8,
                    counter,
                    call,
                    None,
                    finalize,
                    Some(count_call),
                )
            };
            let call: Option<FunctionCallback> = Some(mine);

            // Refused calls: xFinal beside xFunc, xFinal without xStep, too
            // many arguments, too few, a name that is too long.
            let long_name = std::ffi::CString::new("x".repeat(256)).unwrap();
            let finalize: Option<FinalCallback> = Some(finish_with_null);
            assert_eq!(create(c"f", 1, call, finalize), SQLITE_MISUSE);
            assert_eq!(create(c"f", 1, None, finalize), SQLITE_MISUSE);
            assert_eq!(create(c"f", 1001, call, None), SQLITE_MISUSE);
            assert_eq!(create(c"f", -2, call, None), SQLITE_MISUSE);
            assert_eq!(create(&long_name, 1, call, None), SQLITE_MISUSE);
            assert_eq!(destroyed.get(), 5);

            // Replaced, removed, and still there when the connection closes.
            assert_eq!(create(c"f", 1, call, None), SQLITE_OK);
            assert_eq!(destroyed.get(), 5);
            assert_eq!(create(c"f", 1, call, None), SQLITE_OK);
            assert_eq!(destroyed.get(), 6);
            assert_eq!(first(db, c"SELECT f(1)"), Ok("mine".to_owned()));
            assert_eq!(create(c"f", 1, None, None), SQLITE_OK);
            assert_eq!(create(c"f", 2, call, None), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
            assert_eq!(destroyed.get(), 9);
        }
    }

    #[test]
    fn a_removed_function_hides_the_others_of_its_name() {
        unsafe {
            let db = open_memory();
            let refused = |name| {
                Err((
                    SQLITE_ERROR,
                    format!("wrong number of arguments to function {name}()"),
                ))
            };
            create(db, c"lower", 1, None);
            assert_eq!(first(db, c"SELECT lower('A')"), refused("lower"));
            let mine_answers = Ok("mine".to_owned());
            create(db, c"f", -1, Some(mine));
            // There is no f of one argument to remove yet.
            create(db, c"f", 1, None);
            assert_eq!(first(db, c"SELECT f(1)"), mine_answers);
            create(db, c"f", 1, Some(mine));
            create(db, c"f", 1, None);
            assert_eq!(first(db, c"SELECT f(1)"), refused("f"));
            assert_eq!(first(db, c"SELECT f(1, 2)"), mine_answers);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn what_exists_is_not_replaced_while_a_statement_has_rows() {
        unsafe extern "C" fn equal(
            _context: *mut c_void,
            _left_length: c_int,
            _left: *const c_void,
            _right_length: c_int,
            _right: *const c_void,
        ) -> c_int {
            0
        }

        unsafe {
            let db = open_memory();
            let destroyed = Cell::new(0);
            let counter = std::ptr::from_ref(&destroyed).cast_mut().cast::<c_void>();
            let function = |name: &CStr, n_arg, call| {
                let name = name.as_ptr();
                let gone: SqliteDestructor = Some(count_call);
                sqlite3_create_function_v2(
                    db,
                    name,
                    n_arg,
                    SQLITE_UTF8,
                    counter,
                    call,
                    None,
                    None,
                    gone,
                )
            };
            let collation = |name: &CStr, compare| {
                let name = name.as_ptr();
                sqlite3_create_collation_v2(
                    db,
                    name,
                    SQLITE_UTF8,
                    counter,
                    compare,
                    Some(count_call),
                )
            };
            let call: Option<FunctionCallback> = Some(mine);
            let compare: Option<CompareCallback> = Some(equal);
            assert_eq!(function(c"g", 1, call), SQLITE_OK);
            assert_eq!(collation(c"low", compare), SQLITE_OK);

            let mut busy = null_mut();
            let two_rows = c"SELECT 1 UNION ALL SELECT 2".as_ptr();
            sqlite3_prepare_v2(db, two_rows, -1, &raw mut busy, null_mut());
            assert_eq!(sqlite3_step(busy), SQLITE_ROW);

            // The destructor of a refused function runs.
            for (name, n_arg, call) in [
                (c"g", 1, call),
                (c"G", 1, None),
                (c"lower", 1, call),
                (c"max", 1, call),
                (c"count", 0, call),
                (c"count", 1, None),
                (c"date", -1, call),
            ] {
                let before = destroyed.get();
                assert_eq!(function(name, n_arg, call), SQLITE_BUSY, "{name:?} {n_arg}");
                assert_eq!(destroyed.get(), before + 1, "{name:?} {n_arg}");
            }
            let text = CStr::from_ptr(sqlite3_errmsg(db));
            assert_eq!(
                text,
                c"unable to delete/modify user-function due to active statements"
            );
            for (name, n_arg, call) in [
                (c"g", 2, call),
                (c"g", 3, None),
                (c"nope", 1, None),
                (c"lower", 2, call),
                (c"max", 3, call),
                (c"date", 1, call),
            ] {
                assert_eq!(function(name, n_arg, call), SQLITE_OK, "{name:?} {n_arg}");
            }

            // The destructor of a refused collation does not.
            let before = destroyed.get();
            for (name, compare) in [
                (c"low", compare),
                (c"LOW", None),
                (c"nocase", compare),
                (c"BINARY", None),
            ] {
                assert_eq!(collation(name, compare), SQLITE_BUSY, "{name:?}");
            }
            assert_eq!(destroyed.get(), before);
            let text = CStr::from_ptr(sqlite3_errmsg(db));
            assert_eq!(
                text,
                c"unable to delete/modify collation sequence due to active statements"
            );
            assert_eq!(collation(c"new", compare), SQLITE_OK);
            assert_eq!(CStr::from_ptr(sqlite3_errmsg(db)), c"not an error");
            assert_eq!(collation(c"nope", None), SQLITE_OK);

            // The statement still has its other row, and then nothing is in use.
            assert_eq!(sqlite3_step(busy), SQLITE_ROW);
            assert_eq!(sqlite3_step(busy), SQLITE_DONE);
            assert_eq!(function(c"g", 1, None), SQLITE_OK);
            assert_eq!(collation(c"low", None), SQLITE_OK);
            assert_eq!(sqlite3_finalize(busy), SQLITE_OK);
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn a_callback_leaves_the_transaction_of_its_statement_alone() {
        /// Run `argv[0]` on the connection that calls, and return the outcome.
        unsafe extern "C" fn run(
            context: *mut Sqlite3Context,
            _argc: c_int,
            argv: *mut *mut Sqlite3Value,
        ) {
            let db = sqlite3_context_db_handle(context);
            let sql = sqlite3_value_text(*argv);
            let code = sqlite3_exec(db, sql, None, null_mut(), null_mut());
            let text = CStr::from_ptr(sqlite3_errmsg(db)).to_string_lossy();
            let answer = CString::new(format!("{code}: {text}")).unwrap();
            sqlite3_result_text(context, answer.as_ptr(), -1, None);
        }

        unsafe {
            let db = open_memory();
            let exec = |sql: &CStr| sqlite3_exec(db, sql.as_ptr(), None, null_mut(), null_mut());
            create(db, c"run", 1, Some(run));
            for sql in [
                c"CREATE TABLE t(a)",
                c"CREATE TABLE u(a)",
                c"INSERT INTO t VALUES (1), (2)",
            ] {
                assert_eq!(exec(sql), SQLITE_OK, "{sql:?}");
            }
            let nested = |sql: &str| {
                let sql = CString::new(format!("SELECT run('{sql}') FROM t LIMIT 1")).unwrap();
                first(db, &sql).unwrap()
            };
            let rows = || first(db, c"SELECT count(*) FROM u").unwrap();

            // Outside of a transaction only a new one is refused.
            for (sql, answer) in [
                ("SELECT count(*) FROM t", "0: not an error"),
                ("INSERT INTO u VALUES (1)", "0: not an error"),
                (
                    "BEGIN",
                    "5: cannot start a transaction - SQL statements in progress",
                ),
                (
                    "SAVEPOINT s",
                    "5: cannot open savepoint - SQL statements in progress",
                ),
                ("COMMIT", "1: cannot commit - no transaction is active"),
                ("ROLLBACK", "1: cannot rollback - no transaction is active"),
                ("RELEASE s", "1: no such savepoint: s"),
            ] {
                assert_eq!(nested(sql), answer, "{sql}");
                assert_eq!(sqlite3_get_autocommit(db), 1, "{sql}");
            }
            assert_eq!(rows(), "1");

            // In one, nothing ends it or writes in it, and it goes on.
            for end in [c"ROLLBACK", c"COMMIT"] {
                for sql in [c"BEGIN", c"SAVEPOINT s", c"INSERT INTO u VALUES (2)"] {
                    assert_eq!(exec(sql), SQLITE_OK, "{sql:?}");
                }
                for (sql, answer) in [
                    (
                        "BEGIN",
                        "1: cannot start a transaction within a transaction",
                    ),
                    (
                        "INSERT INTO u VALUES (3)",
                        "5: cannot write - SQL statements in progress",
                    ),
                    (
                        "SAVEPOINT s2",
                        "5: cannot open savepoint - SQL statements in progress",
                    ),
                    (
                        "RELEASE s",
                        "5: cannot release savepoint - SQL statements in progress",
                    ),
                    (
                        "ROLLBACK TO s",
                        "5: cannot rollback transaction - SQL statements in progress",
                    ),
                    (
                        "ROLLBACK",
                        "5: cannot rollback transaction - SQL statements in progress",
                    ),
                    (
                        "COMMIT",
                        "5: cannot commit transaction - SQL statements in progress",
                    ),
                ] {
                    assert_eq!(nested(sql), answer, "{sql}");
                    assert_eq!(sqlite3_get_autocommit(db), 0, "{sql}");
                    assert_eq!(rows(), "2", "{sql}");
                }
                assert_eq!(exec(end), SQLITE_OK, "{end:?}");
                assert_eq!(rows(), if end == c"COMMIT" { "2" } else { "1" });
            }
            assert_eq!(exec(c"INSERT INTO u VALUES (4)"), SQLITE_OK);
            assert_eq!(rows(), "3");
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn error_results_keep_their_code_and_text() {
        /// Fail with text `argv[0]`, if that is not NULL, and code `argv[1]`.
        unsafe extern "C" fn fail(
            context: *mut Sqlite3Context,
            _argc: c_int,
            argv: *mut *mut Sqlite3Value,
        ) {
            let text = sqlite3_value_text(*argv);
            if !text.is_null() {
                sqlite3_result_error(context, text, -1);
            }
            sqlite3_result_error_code(context, sqlite3_value_int(*argv.add(1)));
        }
        unsafe extern "C" fn too_big(
            context: *mut Sqlite3Context,
            _argc: c_int,
            _argv: *mut *mut Sqlite3Value,
        ) {
            sqlite3_result_error_toobig(context);
        }
        unsafe extern "C" fn no_memory(
            context: *mut Sqlite3Context,
            _argc: c_int,
            _argv: *mut *mut Sqlite3Value,
        ) {
            sqlite3_result_error_nomem(context);
        }

        unsafe {
            let db = open_memory();
            create(db, c"fail", 2, Some(fail));
            create(db, c"big", 0, Some(too_big));
            create(db, c"oom", 0, Some(no_memory));
            for (sql, code, text) in [
                (
                    c"SELECT fail(NULL, 19)",
                    SQLITE_CONSTRAINT,
                    "constraint failed",
                ),
                (c"SELECT fail(NULL, 2067)", 2067, "constraint failed"),
                (c"SELECT fail('text', 19)", SQLITE_CONSTRAINT, "text"),
                (c"SELECT fail('text', 1)", SQLITE_ERROR, "text"),
                (c"SELECT big()", SQLITE_TOOBIG, "string or blob too big"),
                (c"SELECT oom()", SQLITE_NOMEM, "out of memory"),
            ] {
                assert_eq!(first(db, sql), Err((code, text.to_owned())), "{sql:?}");
            }
            // Code 0 is no error, and the text becomes the result.
            let not_an_error = Ok("not an error".to_owned());
            assert_eq!(first(db, c"SELECT fail(NULL, 0)"), not_an_error);
            assert_eq!(first(db, c"SELECT fail('text', 0)"), Ok("text".to_owned()));
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn arguments_convert_as_in_sqlite() {
        unsafe extern "C" fn describe(
            context: *mut Sqlite3Context,
            count: c_int,
            values: *mut *mut Sqlite3Value,
        ) {
            let mut answer = String::new();
            for index in 0..count as usize {
                let value = *values.add(index);
                let types = (sqlite3_value_type(value), sqlite3_value_numeric_type(value));
                let text = sqlite3_value_text(value);
                let text = if text.is_null() {
                    "-".into()
                } else {
                    CStr::from_ptr(text).to_string_lossy()
                };
                write!(
                    answer,
                    "{}:{}:{text}:{}:{}:{} ",
                    types.0,
                    types.1,
                    sqlite3_value_bytes(value),
                    sqlite3_value_int64(value),
                    sqlite3_value_double(value),
                )
                .unwrap();
            }
            let answer = std::ffi::CString::new(answer).unwrap();
            // The library copies the text before this call returns.
            sqlite3_result_text(context, answer.as_ptr(), -1, None);
        }
        unsafe extern "C" fn blobs(
            context: *mut Sqlite3Context,
            count: c_int,
            values: *mut *mut Sqlite3Value,
        ) {
            let mut answer = Vec::new();
            for index in 0..count as usize {
                let value = *values.add(index);
                let data = sqlite3_value_blob(value);
                answer.push(if data.is_null() { b'-' } else { b'd' });
                answer.push(b'0' + u8::try_from(sqlite3_value_bytes(value)).unwrap());
            }
            let length = c_int::try_from(answer.len()).unwrap();
            sqlite3_result_blob(context, answer.as_ptr().cast(), length, None);
        }

        unsafe {
            let db = open_memory();
            create(db, c"describe", -1, Some(describe));
            create(db, c"blobs", -1, Some(blobs));
            assert_eq!(
                first(db, c"SELECT describe(1, 2.5, '12abc', x'3132', NULL, '7')"),
                Ok(
                    "1:1:1:1:1:1 2:2:2.5:3:2:2.5 3:3:12abc:5:12:12 4:4:12:2:12:12 5:5:-:0:0:0 \
                     3:1:7:1:7:7 "
                        .to_owned()
                )
            );
            assert_eq!(
                first(
                    db,
                    c"SELECT CAST(blobs(1, '', 'a', x'', x'00', NULL) AS TEXT)"
                ),
                Ok("d1-0d1-0d1-0".to_owned())
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }

    #[test]
    fn utf16_collation_gets_utf16() {
        /// Orders by the number of bytes, most first.
        unsafe extern "C" fn longest_first(
            _context: *mut c_void,
            left_length: c_int,
            left: *const c_void,
            right_length: c_int,
            _right: *const c_void,
        ) -> c_int {
            assert_eq!(std::slice::from_raw_parts(left.cast::<u8>(), 2), [0xe9, 0]);
            right_length - left_length
        }

        unsafe {
            let db = open_memory();
            let destroyed = Cell::new(0);
            let counter = std::ptr::from_ref(&destroyed).cast_mut().cast::<c_void>();
            let create = |encoding, compare| {
                sqlite3_create_collation_v2(
                    db,
                    c"longest".as_ptr(),
                    encoding,
                    counter,
                    compare,
                    Some(count_call),
                )
            };
            assert_eq!(create(99, Some(longest_first)), SQLITE_MISUSE);
            assert_eq!(destroyed.get(), 0, "a refused collation keeps its pointer");
            assert_eq!(create(SQLITE_UTF16LE, Some(longest_first)), SQLITE_OK);
            assert_eq!(
                first(
                    db,
                    c"SELECT v FROM (SELECT 'é' AS v UNION ALL SELECT 'ééé' UNION ALL SELECT 'éé')
                      ORDER BY v COLLATE longest"
                ),
                Ok("ééé".to_owned())
            );
            assert_eq!(create(SQLITE_UTF8, None), SQLITE_OK);
            assert_eq!(
                first(db, c"SELECT 'a' < 'b' COLLATE longest"),
                Err((257, "no such collation sequence: longest".to_owned()))
            );
            assert_eq!(sqlite3_close(db), SQLITE_OK);
            assert_eq!(destroyed.get(), 2);
        }
    }

    #[test]
    fn xfinal_runs_once_even_after_a_failed_step() {
        struct Calls {
            steps: Cell<u32>,
            finals: Cell<u32>,
        }
        unsafe extern "C" fn step(
            context: *mut Sqlite3Context,
            _argc: c_int,
            argv: *mut *mut Sqlite3Value,
        ) {
            let calls = &*sqlite3_user_data(context).cast::<Calls>();
            calls.steps.set(calls.steps.get() + 1);
            assert!(!sqlite3_context_db_handle(context).is_null());
            let sum = sqlite3_aggregate_context(context, 8).cast::<i64>();
            *sum += sqlite3_value_int64(*argv);
            if sqlite3_value_int(*argv) == 99 {
                sqlite3_result_error(context, c"step says no".as_ptr(), -1);
            }
        }
        unsafe extern "C" fn finalize(context: *mut Sqlite3Context) {
            let calls = &*sqlite3_user_data(context).cast::<Calls>();
            calls.finals.set(calls.finals.get() + 1);
            // Null unless a step allocated the memory.
            let sum = sqlite3_aggregate_context(context, 0).cast::<i64>();
            sqlite3_result_int64(context, sum.as_ref().map_or(-1, |sum| *sum));
        }

        unsafe {
            let db = open_memory();
            let calls = Calls {
                steps: Cell::new(0),
                finals: Cell::new(0),
            };
            let rc = sqlite3_create_function(
                db,
                c"agg".as_ptr(),
                1,
                SQLITE_UTF8,
                std::ptr::from_ref(&calls).cast_mut().cast(),
                None,
                Some(step),
                Some(finalize),
            );
            assert_eq!(rc, SQLITE_OK);
            let table = c"CREATE TABLE t(a); INSERT INTO t VALUES (1), (2);";
            let rc = sqlite3_exec(db, table.as_ptr(), None, null_mut(), null_mut());
            assert_eq!(rc, SQLITE_OK);

            assert_eq!(first(db, c"SELECT agg(a) FROM t"), Ok("3".to_owned()));
            assert_eq!((calls.steps.get(), calls.finals.get()), (2, 1));
            let empty = first(db, c"SELECT agg(a) FROM t WHERE 0");
            assert_eq!(empty, Ok("-1".to_owned()));
            assert_eq!((calls.steps.get(), calls.finals.get()), (2, 2));
            let failed = first(db, c"SELECT agg(99) FROM t");
            assert_eq!(failed, Err((SQLITE_ERROR, "step says no".to_owned())));
            assert_eq!((calls.steps.get(), calls.finals.get()), (3, 3));
            assert_eq!(sqlite3_close(db), SQLITE_OK);
        }
    }
}
