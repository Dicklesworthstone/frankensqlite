//! SQLite's `printf` for C callers: `sqlite3_mprintf` and its relatives, and
//! the string under construction `sqlite3_str`.
//!
//! The conversions are those of the SQL function `format()`. Here they read
//! their arguments from a C argument list.

use std::borrow::Cow;
use std::ffi::{CStr, VaList};
use std::os::raw::{c_char, c_double, c_int, c_long, c_uint, c_ulong, c_void};

use fsqlite_func::{PrintfCaller, PrintfInteger, PrintfTextLimit, sqlite_printf};
use fsqlite_types::limits;

use super::{
    SQLITE_LIMIT_LENGTH, SQLITE_NOMEM, SQLITE_OK, SQLITE_TOOBIG, Sqlite3, Sqlite3Context,
    allocate_c_string, contained, is_open, sqlite3_free, sqlite3_result_error_code,
    sqlite3_result_text, usize_to_c_int_saturating,
};

/// The most bytes of any string.
const MAX_LENGTH: usize = limits::MAX_LENGTH as usize;

/// `sqlite3_result_str` leaves the string as it was.
pub const SQLITE_COPY: c_int = 0;
/// `sqlite3_result_str` leaves the string empty.
pub const SQLITE_XFER: c_int = 1;
/// `sqlite3_result_str` frees the string.
pub const SQLITE_FINISH: c_int = 2;

// ── Arguments ───────────────────────────────────────────────────────

/// The arguments of one call from C.
struct CArguments<'list, 'call> {
    list: &'list mut VaList<'call>,
    /// The length of the text that the result will be appended to.
    written: usize,
    /// The most memory a single conversion may use.
    room: usize,
    /// Whether a conversion was turned away for lack of room.
    turned_away: bool,
}

// SAFETY, of every read here: the C caller of a printf function vouches that
// its arguments are those that the format string asks for.
impl PrintfCaller for CArguments<'_, '_> {
    // `long` has 32 bits on Windows and 64 elsewhere.
    #[allow(clippy::useless_conversion)]
    fn integer(&mut self, kind: PrintfInteger) -> i64 {
        unsafe {
            match kind {
                PrintfInteger::Int => self.list.next_arg::<c_int>().into(),
                PrintfInteger::Unsigned => self.list.next_arg::<c_uint>().into(),
                PrintfInteger::Long => self.list.next_arg::<c_long>().into(),
                PrintfInteger::UnsignedLong => u64::from(self.list.next_arg::<c_ulong>()) as i64,
                PrintfInteger::LongLong => self.list.next_arg::<i64>(),
                PrintfInteger::Pointer => self.list.next_arg::<*mut c_void>() as usize as i64,
            }
        }
    }

    fn float(&mut self) -> f64 {
        unsafe { self.list.next_arg::<c_double>() }
    }

    fn text(&mut self, limit: PrintfTextLimit, handed_over: bool) -> Option<Cow<'_, [u8]>> {
        unsafe {
            let text: *mut c_char = self.list.next_arg();
            if text.is_null() {
                return None;
            }
            let start = text.cast_const().cast::<u8>();
            let length = match limit {
                PrintfTextLimit::Whole => CStr::from_ptr(text).count_bytes(),
                PrintfTextLimit::Bytes(limit) => (0..limit)
                    .take_while(|&index| *start.add(index) != 0)
                    .count(),
                PrintfTextLimit::Characters(limit) => {
                    let mut end = 0;
                    for _ in 0..limit {
                        let first = *start.add(end);
                        if first == 0 {
                            break;
                        }
                        end += 1;
                        if first >= 0xC0 {
                            while *start.add(end) & 0xC0 == 0x80 {
                                end += 1;
                            }
                        }
                    }
                    end
                }
            };
            let bytes = std::slice::from_raw_parts(start, length);
            if !handed_over {
                return Some(Cow::Borrowed(bytes));
            }
            let copy = bytes.to_vec();
            sqlite3_free(text.cast());
            Some(Cow::Owned(copy))
        }
    }

    /// The argument is a code point, written as UTF-8 even where Unicode has
    /// no such character.
    fn character(&mut self) -> Cow<'_, [u8]> {
        let code = unsafe { self.list.next_arg::<c_uint>() };
        let last_bits = |shift: u32| 0x80 | ((code >> shift) & 0x3F) as u8;
        Cow::Owned(match code {
            0..0x80 => vec![code as u8],
            0x80..0x800 => vec![0xC0 | (code >> 6) as u8, last_bits(0)],
            0x800..0x1_0000 => vec![0xE0 | (code >> 12) as u8, last_bits(6), last_bits(0)],
            _ => vec![
                0xF0 | ((code >> 18) & 0x07) as u8,
                last_bits(12),
                last_bits(6),
                last_bits(0),
            ],
        })
    }

    fn length_so_far(&mut self, length: usize) {
        unsafe {
            let place: *mut c_int = self.list.next_arg();
            if !place.is_null() {
                *place = usize_to_c_int_saturating(self.written + length);
            }
        }
    }

    fn has_room(&mut self, bytes: usize) -> bool {
        self.turned_away |= bytes > self.room;
        !self.turned_away
    }
}

/// The text of a printf call that may use `room` bytes for one conversion, and
/// `SQLITE_OK` or the error that ended the text early.
unsafe fn print(
    format: *const c_char,
    list: &mut VaList<'_>,
    written: usize,
    room: usize,
) -> (Vec<u8>, c_int) {
    if format.is_null() {
        return (Vec::new(), SQLITE_OK);
    }
    let mut arguments = CArguments {
        list,
        written,
        room,
        turned_away: false,
    };
    let text = contained("sqlite3_mprintf", || {
        Ok(sqlite_printf(
            CStr::from_ptr(format).to_bytes(),
            &mut arguments,
        ))
    });
    match text {
        Ok(Some(text)) if arguments.turned_away => (text, SQLITE_TOOBIG),
        Ok(Some(text)) => (text, SQLITE_OK),
        Ok(None) => (Vec::new(), SQLITE_TOOBIG),
        Err(_) => (Vec::new(), SQLITE_NOMEM),
    }
}

// ── Whole strings ───────────────────────────────────────────────────

/// Format a string, for the caller to free with `sqlite3_free`. Null when it
/// would be over SQLite's largest length.
///
/// # Safety
/// `format` must be null or a null-terminated C string, and the arguments
/// those that it asks for.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_mprintf(format: *const c_char, mut arguments: ...) -> *mut c_char {
    print_allocated(format, &mut arguments)
}

/// Format a string as `sqlite3_mprintf` does.
///
/// # Safety
/// As for `sqlite3_mprintf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_vmprintf(
    format: *const c_char,
    mut arguments: VaList<'_>,
) -> *mut c_char {
    print_allocated(format, &mut arguments)
}

unsafe fn print_allocated(format: *const c_char, arguments: &mut VaList<'_>) -> *mut c_char {
    if format.is_null() {
        return std::ptr::null_mut();
    }
    let (text, code) = print(format, arguments, 0, MAX_LENGTH);
    if code == SQLITE_OK {
        allocate_c_string(&text)
    } else {
        std::ptr::null_mut()
    }
}

/// Format a string into the `size` bytes at `buffer`, cut off to fit with its
/// NUL, and return `buffer`.
///
/// # Safety
/// `buffer` must be writable for `size` bytes, and the rest as for
/// `sqlite3_mprintf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_snprintf(
    size: c_int,
    buffer: *mut c_char,
    format: *const c_char,
    mut arguments: ...
) -> *mut c_char {
    print_into(size, buffer, format, &mut arguments)
}

/// Format a string as `sqlite3_snprintf` does.
///
/// # Safety
/// As for `sqlite3_snprintf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_vsnprintf(
    size: c_int,
    buffer: *mut c_char,
    format: *const c_char,
    mut arguments: VaList<'_>,
) -> *mut c_char {
    print_into(size, buffer, format, &mut arguments)
}

unsafe fn print_into(
    size: c_int,
    buffer: *mut c_char,
    format: *const c_char,
    arguments: &mut VaList<'_>,
) -> *mut c_char {
    let size = usize::try_from(size).unwrap_or(0);
    if size > 0 && !buffer.is_null() {
        // The buffer keeps what came before a conversion with an error.
        let (text, _) = print(format, arguments, 0, size);
        let length = text.len().min(size - 1);
        std::ptr::copy_nonoverlapping(text.as_ptr(), buffer.cast(), length);
        *buffer.add(length) = 0;
    }
    buffer
}

// ── Strings under construction ──────────────────────────────────────

/// A string under construction, from `sqlite3_str_new` to
/// `sqlite3_str_finish` or `sqlite3_str_free`.
pub struct Sqlite3Str {
    text: Vec<u8>,
    /// Whether anything was appended, be it empty: `sqlite3_str_finish` returns
    /// null for a string that never was.
    begun: bool,
    /// The most bytes that the text and its NUL may take.
    limit: usize,
    /// `SQLITE_OK`, or why the text was given up. Nothing is appended then.
    code: c_int,
}

impl Sqlite3Str {
    fn give_up(&mut self, code: c_int) {
        self.reset();
        self.code = code;
    }

    fn reset(&mut self) {
        self.text = Vec::new();
        self.begun = false;
    }

    /// Append what `write` does, which is `length` bytes.
    fn append(&mut self, length: usize, write: impl FnOnce(&mut Vec<u8>)) {
        if self.code != SQLITE_OK {
            return;
        }
        if self.text.len().saturating_add(length) >= self.limit {
            return self.give_up(SQLITE_TOOBIG);
        }
        self.begun = true;
        write(&mut self.text);
    }
}

/// Begin a string that holds at most what `db` allows for a value, or for a
/// null `db` what SQLite does.
///
/// # Safety
/// `db` must be null or a valid handle. The string must be given to
/// `sqlite3_str_finish` or `sqlite3_str_free` in the end.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_new(db: *mut Sqlite3) -> *mut Sqlite3Str {
    let limit = if is_open(db) {
        (*db).limit(SQLITE_LIMIT_LENGTH)
    } else {
        MAX_LENGTH
    };
    Box::into_raw(Box::new(Sqlite3Str {
        text: Vec::new(),
        begun: false,
        limit,
        code: SQLITE_OK,
    }))
}

/// End `string` and return its text, for the caller to free with
/// `sqlite3_free`. Null after an error, or if nothing was ever appended.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`, and is gone afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_finish(string: *mut Sqlite3Str) -> *mut c_char {
    if string.is_null() {
        return std::ptr::null_mut();
    }
    let string = Box::from_raw(string);
    if string.begun {
        allocate_c_string(&string.text)
    } else {
        std::ptr::null_mut()
    }
}

/// End `string` and free its text.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`, and is gone afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_free(string: *mut Sqlite3Str) {
    if !string.is_null() {
        drop(Box::from_raw(string));
    }
}

/// Append a formatted text to `string`.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`, and the rest as for
/// `sqlite3_mprintf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_appendf(
    string: *mut Sqlite3Str,
    format: *const c_char,
    mut arguments: ...
) {
    append_printed(string, format, &mut arguments);
}

/// Append a formatted text to `string`.
///
/// # Safety
/// As for `sqlite3_str_appendf`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_vappendf(
    string: *mut Sqlite3Str,
    format: *const c_char,
    mut arguments: VaList<'_>,
) {
    append_printed(string, format, &mut arguments);
}

unsafe fn append_printed(
    string: *mut Sqlite3Str,
    format: *const c_char,
    arguments: &mut VaList<'_>,
) {
    let Some(string) = string.as_mut() else {
        return;
    };
    if string.code != SQLITE_OK || format.is_null() || *format == 0 {
        return;
    }
    let (text, code) = print(format, arguments, string.text.len(), string.limit);
    if code == SQLITE_OK {
        string.append(text.len(), |all| all.extend_from_slice(&text));
    } else {
        string.give_up(code);
    }
}

/// Append `length` bytes to `string`.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`, and `text` readable for
/// `length` bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_append(
    string: *mut Sqlite3Str,
    text: *const c_char,
    length: c_int,
) {
    let (Some(string), Ok(length)) = (string.as_mut(), usize::try_from(length)) else {
        return;
    };
    if text.is_null() && length > 0 {
        return;
    }
    string.append(length, |all| {
        if length > 0 {
            all.extend_from_slice(std::slice::from_raw_parts(text.cast(), length));
        }
    });
}

/// Append all of `text` to `string`.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`, and `text` null or a
/// null-terminated C string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_appendall(string: *mut Sqlite3Str, text: *const c_char) {
    if let Some(string) = string.as_mut()
        && !text.is_null()
    {
        let text = CStr::from_ptr(text).to_bytes();
        string.append(text.len(), |all| all.extend_from_slice(text));
    }
}

/// Append `count` times the byte `character` to `string`.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_appendchar(
    string: *mut Sqlite3Str,
    count: c_int,
    character: c_char,
) {
    if let (Some(string), Ok(count)) = (string.as_mut(), usize::try_from(count)) {
        string.append(count, |all| all.resize(all.len() + count, character as u8));
    }
}

/// Empty `string`. An error of it stays.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_reset(string: *mut Sqlite3Str) {
    if let Some(string) = string.as_mut() {
        string.reset();
    }
}

/// Cut `string` off after `length` bytes.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_truncate(string: *mut Sqlite3Str, length: c_int) {
    if let (Some(string), Ok(length)) = (string.as_mut(), usize::try_from(length)) {
        string.text.truncate(length);
    }
}

/// `SQLITE_TOOBIG` or `SQLITE_NOMEM` once `string` was given up.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_errcode(string: *mut Sqlite3Str) -> c_int {
    string.as_ref().map_or(SQLITE_NOMEM, |string| string.code)
}

/// The number of bytes in `string`.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_length(string: *mut Sqlite3Str) -> c_int {
    string
        .as_ref()
        .map_or(0, |string| usize_to_c_int_saturating(string.text.len()))
}

/// Return the text of `string` from the running function, or the error for
/// which it was given up. `ownership` is `SQLITE_COPY`, `SQLITE_XFER` or
/// `SQLITE_FINISH`.
///
/// # Safety
/// `context` must be null or the context of the running callback, and `string`
/// null or from `sqlite3_str_new`; `SQLITE_FINISH` frees it.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_result_str(
    context: *mut Sqlite3Context,
    string: *mut Sqlite3Str,
    ownership: c_int,
) {
    let Some(result) = string.as_mut() else {
        return;
    };
    if result.code == SQLITE_OK {
        let length = usize_to_c_int_saturating(result.text.len());
        sqlite3_result_text(context, result.text.as_ptr().cast(), length, None);
        if ownership != SQLITE_COPY {
            result.reset();
        }
    } else {
        sqlite3_result_error_code(context, result.code);
    }
    if ownership == SQLITE_FINISH {
        sqlite3_str_free(string);
    }
}

/// The text of `string` so far, null if it is empty. It is valid until
/// `string` changes.
///
/// # Safety
/// `string` must be null or from `sqlite3_str_new`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn sqlite3_str_value(string: *mut Sqlite3Str) -> *mut c_char {
    match string.as_mut() {
        Some(string) if !string.text.is_empty() => {
            // The NUL lies behind the text, not in it.
            string.text.push(0);
            string.text.pop();
            string.text.as_mut_ptr().cast()
        }
        _ => std::ptr::null_mut(),
    }
}
