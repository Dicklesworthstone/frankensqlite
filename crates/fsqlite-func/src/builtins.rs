//! Built-in core scalar functions (§13.1).
//!
//! Implements 60+ SQLite scalar functions with exact NULL-propagation
//! semantics. The connection-state helpers `changes()`, `total_changes()`,
//! and `last_insert_rowid()` are projected through thread-local connection
//! state. `sqlite_offset()` remains unwired.
#![allow(
    clippy::unnecessary_literal_bound,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::fn_params_excessive_bools,
    clippy::items_after_statements,
    clippy::match_same_arms,
    clippy::single_match_else,
    clippy::manual_let_else,
    clippy::comparison_chain,
    clippy::suboptimal_flops,
    clippy::unnecessary_wraps,
    clippy::useless_let_if_seq,
    clippy::redundant_closure_for_method_calls,
    clippy::manual_ignore_case_cmp
)]

use std::borrow::Cow;
use std::fmt::Write as _;
use std::sync::Arc;

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::limits::check_max_length;
use fsqlite_types::value::{
    SqliteFloatRounding, check_rendered_length, format_sqlite_float, sql_glob, sql_like_cased,
    sql_pattern_too_long, sqlite_float_printf_digits, text_before_nul,
};
use fsqlite_types::{SmallText, SqliteValue, TextEncoding};

use crate::agg_builtins::register_aggregate_builtins;
use crate::datetime::register_datetime_builtins;
use crate::math::register_math_builtins;
use crate::{FunctionRegistry, ScalarFunction};

// Thread-local storage for connection state that scalar functions need access to.
// Set by the Connection during DML operations; read by stub functions like
// last_insert_rowid(), changes(), total_changes().
thread_local! {
    static LAST_INSERT_ROWID: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    static LAST_CHANGES: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    static TOTAL_CHANGES: std::cell::Cell<i64> = const { std::cell::Cell::new(0) };
    /// `PRAGMA case_sensitive_like` for the connection whose statement is
    /// currently executing on this thread. `false` (the default) folds ASCII
    /// case in LIKE; `true` makes LIKE byte-exact. Set by the Connection before
    /// each statement (see `sync_change_tracking_context`); read by `LikeFunc`
    /// and other LIKE evaluation paths so the pragma never has to be threaded
    /// through every call site.
    static CASE_SENSITIVE_LIKE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// The `'now'` instant captured once for the statement currently executing
    /// on this thread, as date.c's `iJD` (whole milliseconds since Julian day
    /// 0). C SQLite reads the wall clock exactly once per `sqlite3_step()` and
    /// reuses it for every `'now'`/`CURRENT_*` within that statement, so
    /// `julianday('now')` is stable across the rows a single statement
    /// produces. `None` means "not captured yet this statement"; the
    /// Connection resets it to `None` at each statement start (see
    /// `sync_change_tracking_context`) and the datetime path captures it lazily
    /// on the first `'now'` use.
    static STATEMENT_NOW: std::cell::Cell<Option<i64>> = const { std::cell::Cell::new(None) };
    /// The database TEXT encoding for the connection whose statement is
    /// currently executing on this thread (bd-iubwb). `octet_length(X)` must
    /// report the byte length of X's TEXT representation *in the database
    /// encoding*, so a UTF-16 database counts each code unit as two bytes.
    /// Defaults to `Utf8` (the common case, byte-identical to today), and is
    /// projected by the Connection before each statement (see
    /// `sync_change_tracking_context`) and by the VDBE engine before every
    /// scalar-function invocation, mirroring how `CASE_SENSITIVE_LIKE` is
    /// threaded so the encoding never has to be passed through every call site.
    static STATEMENT_TEXT_ENCODING: std::cell::Cell<TextEncoding> =
        const { std::cell::Cell::new(TextEncoding::Utf8) };
}

/// Reset the captured statement `'now'` (called by the Connection at each
/// statement start so the next statement re-reads the wall clock).
pub fn reset_statement_now() {
    STATEMENT_NOW.set(None);
}

/// The `'now'` instant (`iJD` milliseconds) already captured for the current
/// statement, if any.
#[must_use]
pub fn statement_now() -> Option<i64> {
    STATEMENT_NOW.with(std::cell::Cell::get)
}

/// Record the statement `'now'` (`iJD` milliseconds) captured on its first
/// use this statement.
pub fn set_statement_now(now_ijd: i64) {
    STATEMENT_NOW.set(Some(now_ijd));
}

/// Set the active `case_sensitive_like` flag for LIKE evaluation on this thread
/// (called by the Connection before executing a statement).
pub fn set_case_sensitive_like(case_sensitive: bool) {
    CASE_SENSITIVE_LIKE.set(case_sensitive);
}

/// Read the active `case_sensitive_like` flag for LIKE evaluation on this thread.
#[must_use]
pub fn case_sensitive_like_active() -> bool {
    CASE_SENSITIVE_LIKE.get()
}

/// Set the active database TEXT encoding for the statement on this thread.
///
/// Called by the Connection before executing a statement and by the VDBE engine
/// before invoking a scalar function. Read by `octet_length()`.
pub fn set_statement_text_encoding(encoding: TextEncoding) {
    STATEMENT_TEXT_ENCODING.set(encoding);
}

/// Read the active database TEXT encoding for the current statement's thread.
/// Defaults to [`TextEncoding::Utf8`] when nothing has been projected.
#[must_use]
pub fn statement_text_encoding() -> TextEncoding {
    STATEMENT_TEXT_ENCODING.get()
}

/// Byte length of `text` when serialized in the database `encoding`. UTF-8 is
/// the string's own byte length; UTF-16 (either endianness) is two bytes per
/// UTF-16 code unit, which counts a non-BMP scalar (a surrogate pair) as four
/// bytes exactly as SQLite does.
#[must_use]
fn text_octet_length(text: &str, encoding: TextEncoding) -> usize {
    match encoding {
        TextEncoding::Utf8 => text.len(),
        TextEncoding::Utf16le | TextEncoding::Utf16be => 2 * text.encode_utf16().count(),
    }
}

/// Connection-scoped change-tracking state projected into builtin execution context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeTrackingState {
    pub last_insert_rowid: i64,
    pub last_changes: i64,
    pub total_changes: i64,
}

/// Replace the full builtin change-tracking context.
pub fn set_change_tracking_state(state: ChangeTrackingState) {
    LAST_INSERT_ROWID.set(state.last_insert_rowid);
    LAST_CHANGES.set(state.last_changes);
    TOTAL_CHANGES.set(state.total_changes);
}

/// Read the current builtin change-tracking context for this thread.
#[must_use]
pub fn get_change_tracking_state() -> ChangeTrackingState {
    ChangeTrackingState {
        last_insert_rowid: LAST_INSERT_ROWID.get(),
        last_changes: LAST_CHANGES.get(),
        total_changes: TOTAL_CHANGES.get(),
    }
}

/// Set the last insert rowid (called by Connection after INSERT).
pub fn set_last_insert_rowid(rowid: i64) {
    LAST_INSERT_ROWID.set(rowid);
}

/// Get the current last insert rowid.
pub fn get_last_insert_rowid() -> i64 {
    LAST_INSERT_ROWID.get()
}

/// Set the last changes count (called by Connection after DML).
///
/// Also accumulates into the cumulative `total_changes` counter.
pub fn set_last_changes(count: i64) {
    LAST_CHANGES.set(count);
    TOTAL_CHANGES.set(TOTAL_CHANGES.get().saturating_add(count));
}

/// Get the current last changes count.
pub fn get_last_changes() -> i64 {
    LAST_CHANGES.get()
}

/// Get the cumulative total changes since the connection was opened.
pub fn get_total_changes() -> i64 {
    TOTAL_CHANGES.get()
}

/// Reset the cumulative total changes counter (called on new connection open).
pub fn reset_total_changes() {
    TOTAL_CHANGES.set(0);
}

const SQLITE_COMPILE_OPTIONS: &[&str] = &[
    "COMPILER=rustc",
    #[cfg(feature = "ext-fts5")]
    "ENABLE_FTS5",
    #[cfg(feature = "ext-geopoly")]
    "ENABLE_GEOPOLY",
    #[cfg(feature = "ext-icu")]
    "ENABLE_ICU",
    #[cfg(feature = "ext-json")]
    "ENABLE_JSON1",
    #[cfg(feature = "ext-rtree")]
    "ENABLE_RTREE",
    "FRANKENSQLITE",
    "OMIT_LOAD_EXTENSION",
    "THREADSAFE=1",
];

/// Return the canonical compile-option surface exposed by FrankenSQLite.
#[must_use]
pub fn sqlite_compile_options() -> &'static [&'static str] {
    SQLITE_COMPILE_OPTIONS
}

fn is_sqlite_compile_option_match(query: &str, option: &str) -> bool {
    let trimmed = query.trim();
    let normalized = if trimmed
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SQLITE_"))
    {
        &trimmed[7..]
    } else {
        trimmed
    };
    if normalized.is_empty() {
        return false;
    }
    if option.eq_ignore_ascii_case(normalized) {
        return true;
    }
    option
        .get(..normalized.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(normalized))
        && option
            .as_bytes()
            .get(normalized.len())
            .is_none_or(|next| !next.is_ascii_alphanumeric() && *next != b'_')
}

/// Report whether the given SQLite-style compile-option query matches the
/// current FrankenSQLite build surface.
#[must_use]
pub fn sqlite_compileoption_used(query: &str) -> bool {
    sqlite_compile_options()
        .iter()
        .any(|option| is_sqlite_compile_option_match(query, option))
}

// ── Helpers ───────────────────────────────────────────────────────────────

/// Standard NULL propagation: if any arg is NULL, return NULL.
fn null_propagate(args: &[SqliteValue]) -> Option<SqliteValue> {
    if args.iter().any(SqliteValue::is_null) {
        Some(SqliteValue::Null)
    } else {
        None
    }
}

// ── abs(X) ────────────────────────────────────────────────────────────────

pub struct AbsFunc;

impl ScalarFunction for AbsFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        match &args[0] {
            SqliteValue::Integer(i) => {
                if *i == i64::MIN {
                    return Err(FrankenError::IntegerOverflow);
                }
                Ok(SqliteValue::Integer(i.abs()))
            }
            other => {
                let f = other.to_float();
                // Match C SQLite: abs uses `x < 0 ? -x : x`.
                // IEEE 754: -0.0 < 0.0 is false, so abs(-0.0) == -0.0.
                Ok(SqliteValue::Float(if f < 0.0 { -f } else { f }))
            }
        }
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "abs"
    }
}

// ── char(X1, X2, ...) ────────────────────────────────────────────────────

/// Appends `value` as SQLite's `sqlite3AppendOneUtf8Character` writes it.
///
/// The 1- to 4-byte UTF-8 pattern is used with no validity check: a surrogate
/// takes three bytes and a value past U+10FFFF keeps its low 21 bits in four.
/// char() and unistr() both write code points this way.
fn push_unchecked_utf8(bytes: &mut Vec<u8>, value: u32) {
    // Every piece is masked to its field first, so its low byte is all of it.
    let piece = |bits: u32| bits.to_le_bytes()[0];
    if value < 0x80 {
        bytes.push(piece(value));
    } else if value < 0x800 {
        bytes.extend_from_slice(&[
            0xC0 | piece((value >> 6) & 0x1F),
            0x80 | piece(value & 0x3F),
        ]);
    } else if value < 0x1_0000 {
        bytes.extend_from_slice(&[
            0xE0 | piece((value >> 12) & 0x0F),
            0x80 | piece((value >> 6) & 0x3F),
            0x80 | piece(value & 0x3F),
        ]);
    } else {
        bytes.extend_from_slice(&[
            0xF0 | piece((value >> 18) & 0x07),
            0x80 | piece((value >> 12) & 0x3F),
            0x80 | piece((value >> 6) & 0x3F),
            0x80 | piece(value & 0x3F),
        ]);
    }
}

pub struct CharFunc;

impl ScalarFunction for CharFunc {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // func.c charFunc: each argument is read with sqlite3_value_int64
        // (NULL reads as 0, so it yields U+0000); a value outside
        // 0..=0x10FFFF becomes U+FFFD; the code point is written in the
        // 1-4 byte UTF-8 pattern without a surrogate check, so 0xD800 is
        // the bytes ED A0 80 (bd-9edwu). TEXT keeps those bytes as they are.
        let mut bytes = Vec::with_capacity(args.len() * 4);
        for arg in args {
            let x = arg.to_integer();
            let c = if (0..=0x10_FFFF).contains(&x) {
                x as u32
            } else {
                0xFFFD
            };
            push_unchecked_utf8(&mut bytes, c);
        }
        Ok(SqliteValue::Text(SmallText::from_bytes(&bytes)))
    }

    fn is_deterministic(&self) -> bool {
        true
    }

    fn num_args(&self) -> i32 {
        -1 // variadic
    }

    fn name(&self) -> &str {
        "char"
    }
}

// ── coalesce(X, Y, ...) ─────────────────────────────────────────────────

pub struct CoalesceFunc;

impl ScalarFunction for CoalesceFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // Return first non-NULL argument.
        // NOTE: Real short-circuit evaluation happens at the VDBE level.
        // At the scalar level, all args are already evaluated.
        for arg in args {
            if !arg.is_null() {
                return Ok(arg.clone());
            }
        }
        Ok(SqliteValue::Null)
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "coalesce"
    }
}

// ── concat(X, Y, ...) ───────────────────────────────────────────────────

pub struct ConcatFunc;

impl ScalarFunction for ConcatFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // A result past the length limit is SQLITE_TOOBIG before it is built
        // (bd-0f4rg). NULL arguments render as nothing.
        check_rendered_length(args.iter(), 0)?;
        if args.iter().any(text_needs_bytes) {
            let mut bytes = Vec::new();
            for arg in args {
                bytes.extend_from_slice(&arg.text_bytes());
            }
            return Ok(text_from_bytes(bytes));
        }
        let mut result = String::new();
        for arg in args {
            // concat treats NULL as empty string (unlike ||)
            if !arg.is_null() {
                result.push_str(text_arg(arg).as_ref());
            }
        }
        Ok(SqliteValue::Text(SmallText::from_string(result)))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "concat"
    }
}

// ── concat_ws(SEP, X, Y, ...) ───────────────────────────────────────────

pub struct ConcatWsFunc;

impl ScalarFunction for ConcatWsFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.is_empty() {
            return Ok(SqliteValue::Text(SmallText::new("")));
        }
        // C SQLite: concat_ws(NULL, ...) returns NULL when separator is NULL.
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        // The result is the non-NULL parts with one separator between each
        // pair; past the length limit it is SQLITE_TOOBIG before it is built
        // (bd-0f4rg).
        let parts = args[1..].iter().filter(|arg| !arg.is_null());
        let separators = (parts.clone().count() as u64).saturating_sub(1);
        check_rendered_length(parts, separators * args[0].rendered_text_len())?;
        if args.iter().any(text_needs_bytes) {
            let sep = args[0].text_bytes();
            let mut bytes = Vec::new();
            let mut has_part = false;
            for arg in args[1..].iter().filter(|arg| !arg.is_null()) {
                if has_part {
                    bytes.extend_from_slice(&sep);
                }
                bytes.extend_from_slice(&arg.text_bytes());
                has_part = true;
            }
            return Ok(text_from_bytes(bytes));
        }
        let sep = text_arg(&args[0]);
        let mut result = String::new();
        let mut has_part = false;
        for arg in &args[1..] {
            // C SQLite skips only NULL value arguments. Empty text is still a
            // value: `concat_ws('|','','x')` yields `'|x'`.
            if arg.is_null() {
                continue;
            }
            let part = text_arg(arg);
            if has_part {
                result.push_str(sep.as_ref());
            }
            result.push_str(part.as_ref());
            has_part = true;
        }
        Ok(SqliteValue::Text(SmallText::from_string(result)))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "concat_ws"
    }
}

// ── hex(X) ───────────────────────────────────────────────────────────────

pub struct HexFunc;

impl ScalarFunction for HexFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // C SQLite hex() calls sqlite3_value_blob(arg) + sqlite3_value_bytes(arg).
        // For NULL: blob returns NULL ptr, bytes returns 0, producing "" (empty string).
        // This has been consistent across all SQLite versions including 3.52.0.
        if args[0].is_null() {
            return Ok(SqliteValue::Text(SmallText::new("")));
        }
        let encoding = statement_text_encoding();
        let bytes: Cow<'_, [u8]> = match &args[0] {
            SqliteValue::Blob(b) => Cow::Borrowed(b.as_ref()),
            // C SQLite's sqlite3_value_blob() returns a TEXT value's bytes in
            // the database text encoding (UTF-8, UTF-16le, or UTF-16be), while
            // coercing numeric values to UTF-8 decimal text first.
            SqliteValue::Text(text) => text.to_record_text_bytes(encoding),
            other => Cow::Owned(other.to_text().into_bytes()),
        };
        // contextMalloc sizes the 2n digits plus the terminator against the
        // length limit before allocating (bd-0f4rg).
        check_max_length(bytes.len() as u64 * 2 + 1)?;
        let mut hex = String::with_capacity(bytes.len() * 2);
        for b in bytes.as_ref() {
            let _ = write!(hex, "{b:02X}");
        }
        Ok(SqliteValue::Text(SmallText::from_string(hex)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "hex"
    }
}

// ── ifnull(X, Y) ────────────────────────────────────────────────────────

pub struct IfnullFunc;

impl ScalarFunction for IfnullFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            Ok(args[1].clone())
        } else {
            Ok(args[0].clone())
        }
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "ifnull"
    }
}

// ── iif(COND, TRUE_VAL, FALSE_VAL) ──────────────────────────────────────

pub struct IifFunc;

impl ScalarFunction for IifFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // iif(c1, v1 [, c2, v2 ...] [, else]) is CASE WHEN c1 THEN v1 ... ELSE
        // else END (SQLite 3.48+); a missing else is NULL. Parsed SQL is
        // rewritten to that CASE (lazy branches); this covers direct calls.
        let (pairs, rest) = args.as_chunks::<2>();
        for [condition, value] in pairs {
            if condition.is_sql_truthy_in(statement_text_encoding()) {
                return Ok(value.clone());
            }
        }
        Ok(rest.first().cloned().unwrap_or(SqliteValue::Null))
    }

    fn num_args(&self) -> i32 {
        -1 // two or more args
    }

    fn min_args(&self) -> i32 {
        2
    }

    fn max_args(&self) -> Option<i32> {
        None
    }

    fn name(&self) -> &str {
        "iif"
    }
}

// ── instr(X, Y) ─────────────────────────────────────────────────────────

pub struct InstrFunc;

impl ScalarFunction for InstrFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if let Some(null) = null_propagate(args) {
            return Ok(null);
        }
        match (&args[0], &args[1]) {
            (SqliteValue::Blob(haystack), SqliteValue::Blob(needle)) => {
                // SQLite: empty needle returns 1, empty haystack with non-empty needle returns 0.
                if needle.is_empty() {
                    return Ok(SqliteValue::Integer(1));
                }
                if haystack.is_empty() {
                    return Ok(SqliteValue::Integer(0));
                }
                let pos = find_bytes(haystack, needle).map_or(0, |p| p + 1);
                Ok(SqliteValue::Integer(i64::try_from(pos).unwrap_or(0)))
            }
            _ => {
                // Text: character-level search.
                // SQLite: empty needle returns 1, empty haystack with non-empty needle returns 0.
                let haystack = text_arg(&args[0]);
                let needle = text_arg(&args[1]);
                let haystack = haystack.as_ref();
                let needle = needle.as_ref();
                if needle.is_empty() {
                    return Ok(SqliteValue::Integer(1));
                }
                if haystack.is_empty() {
                    return Ok(SqliteValue::Integer(0));
                }
                let pos = haystack
                    .find(needle)
                    .map_or(0, |byte_pos| haystack[..byte_pos].chars().count() + 1);
                Ok(SqliteValue::Integer(i64::try_from(pos).unwrap_or(0)))
            }
        }
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "instr"
    }
}

fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn sqlite_text_until_nul(text: &str) -> &str {
    text.split_once('\0').map_or(text, |(prefix, _)| prefix)
}

// ── length(X) ────────────────────────────────────────────────────────────

/// `length(value)`: the characters of TEXT before its first NUL, the bytes of
/// a BLOB, the characters of a number's text, and NULL for NULL.
#[allow(clippy::cast_possible_wrap)]
#[must_use]
pub fn length_value(value: &SqliteValue) -> SqliteValue {
    let len = match value {
        SqliteValue::Null => return SqliteValue::Null,
        // bd-w4pr1.13.28: a value that is not Raw is valid UTF-8 already,
        // and `as_str` on an inline value would validate it again. Count
        // its stored bytes: up to the first NUL, every byte that does not
        // continue a UTF-8 sequence starts a character.
        SqliteValue::Text(s) if s.is_valid_utf8() => {
            let bytes = s.as_bytes_direct();
            let text = &bytes[..bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len())];
            if text.is_ascii() {
                text.len()
            } else {
                text.iter().filter(|&&b| b & 0xC0 != 0x80).count()
            }
        }
        SqliteValue::Text(s) => {
            // Match bundled SQLite 3.54: a non-ASCII byte starts a
            // character and consumes any following continuation bytes.
            // Count stored bytes without lossy replacement characters.
            let text = text_bytes_until_nul(s.as_bytes_direct());
            let mut length = 0;
            let mut index = 0;
            while index < text.len() {
                let first = text[index];
                index += 1;
                length += 1;
                if first >= 0x80 {
                    while index < text.len() && text[index] & 0xC0 == 0x80 {
                        index += 1;
                    }
                }
            }
            length
        }
        SqliteValue::Blob(b) => b.len(),
        other => {
            // Numbers: length of text representation.
            let text = other.to_text();
            let text = sqlite_text_until_nul(&text);
            if text.is_ascii() {
                text.len()
            } else {
                text.chars().count()
            }
        }
    };
    SqliteValue::Integer(len as i64)
}

pub struct LengthFunc;

impl ScalarFunction for LengthFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(length_value(&args[0]))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "length"
    }
}

// ── octet_length(X) ─────────────────────────────────────────────────────

pub struct OctetLengthFunc;

impl ScalarFunction for OctetLengthFunc {
    #[allow(clippy::cast_possible_wrap)]
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        // bd-iubwb: octet_length reports the byte length of X's TEXT rendering
        // in the DATABASE text encoding (projected via the thread-local), so a
        // UTF-16 database counts two bytes per code unit. BLOB is raw bytes,
        // regardless of encoding.
        let encoding = statement_text_encoding();
        let len = match &args[0] {
            SqliteValue::Text(s) => s.record_text_byte_len(encoding),
            SqliteValue::Blob(b) => b.len(),
            other => text_octet_length(&other.to_text(), encoding),
        };
        Ok(SqliteValue::Integer(len as i64))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "octet_length"
    }
}

// ── lower(X) / upper(X) ─────────────────────────────────────────────────

pub struct LowerFunc;

impl ScalarFunction for LowerFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        if text_needs_bytes(&args[0]) {
            // Stock folds ASCII only, so a byte-wise fold is exact.
            let mut bytes = args[0].text_bytes().into_owned();
            bytes.make_ascii_lowercase();
            return Ok(text_from_bytes(bytes));
        }
        let lowered = text_arg(&args[0]).as_ref().to_ascii_lowercase();
        Ok(SqliteValue::Text(SmallText::from_string(lowered)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "lower"
    }
}

/// `upper(value)`: the value's text with ASCII letters folded to upper case,
/// and NULL for NULL. Non-UTF-8 TEXT and BLOB bytes pass through unchanged.
#[must_use]
pub fn upper_value(value: &SqliteValue) -> SqliteValue {
    if value.is_null() {
        return SqliteValue::Null;
    }
    if text_needs_bytes(value) {
        // Stock folds ASCII only, so a byte-wise fold is exact.
        let mut bytes = value.text_bytes().into_owned();
        bytes.make_ascii_uppercase();
        return text_from_bytes(bytes);
    }
    let upper = text_arg(value).as_ref().to_ascii_uppercase();
    SqliteValue::Text(SmallText::from_string(upper))
}

pub struct UpperFunc;

impl ScalarFunction for UpperFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(upper_value(&args[0]))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "upper"
    }
}

// ── trim/ltrim/rtrim ────────────────────────────────────────────────────

pub struct TrimFunc;
pub struct LtrimFunc;
pub struct RtrimFunc;

fn trim_chars<'a>(s: &'a str, chars: &str) -> &'a str {
    let char_set: Vec<char> = sqlite_text_until_nul(chars).chars().collect();
    s.trim_matches(|c: char| char_set.contains(&c))
}

fn ltrim_chars<'a>(s: &'a str, chars: &str) -> &'a str {
    let char_set: Vec<char> = sqlite_text_until_nul(chars).chars().collect();
    s.trim_start_matches(|c: char| char_set.contains(&c))
}

fn rtrim_chars<'a>(s: &'a str, chars: &str) -> &'a str {
    let char_set: Vec<char> = sqlite_text_until_nul(chars).chars().collect();
    s.trim_end_matches(|c: char| char_set.contains(&c))
}

/// trim/ltrim/rtrim when the input or the character set holds raw bytes (a
/// BLOB or non-UTF-8 TEXT). Mirrors stock's `trimFunc`: the set is split into
/// characters the way `SQLITE_SKIP_UTF8` does (a lead byte >= 0xC0 takes the
/// continuation bytes after it, so invalid bytes still form characters), and
/// whole character byte sequences are stripped from the chosen ends. Returns
/// `None` when both are ordinary UTF-8, so the `str` path stays in charge.
fn trim_raw_bytes(args: &[SqliteValue], left: bool, right: bool) -> Option<SqliteValue> {
    let set_arg = args.get(1);
    if !text_needs_bytes(&args[0]) && !set_arg.is_some_and(text_needs_bytes) {
        return None;
    }
    let input = args[0].text_bytes();
    let set_bytes = set_arg.map_or(Cow::Borrowed(&b" "[..]), SqliteValue::text_bytes);
    let set_bytes = text_bytes_until_nul(&set_bytes);
    let mut set: Vec<&[u8]> = Vec::new();
    let mut i = 0;
    while i < set_bytes.len() {
        let start = i;
        i += 1;
        if set_bytes[start] >= 0xC0 {
            while i < set_bytes.len() && set_bytes[i] & 0xC0 == 0x80 {
                i += 1;
            }
        }
        set.push(&set_bytes[start..i]);
    }
    let mut kept: &[u8] = &input;
    if left {
        while let Some(ch) = set.iter().find(|ch| kept.starts_with(ch)) {
            kept = &kept[ch.len()..];
        }
    }
    if right {
        while let Some(ch) = set.iter().find(|ch| kept.ends_with(ch)) {
            kept = &kept[..kept.len() - ch.len()];
        }
    }
    Some(text_from_bytes(kept.to_vec()))
}

impl ScalarFunction for TrimFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.iter().any(SqliteValue::is_null) {
            return Ok(SqliteValue::Null);
        }
        if let Some(trimmed) = trim_raw_bytes(args, true, true) {
            return Ok(trimmed);
        }
        let s = text_arg(&args[0]);
        let chars = if args.len() > 1 {
            text_arg(&args[1])
        } else {
            Cow::Borrowed(" ")
        };
        Ok(SqliteValue::Text(SmallText::new(trim_chars(
            s.as_ref(),
            chars.as_ref(),
        ))))
    }

    fn num_args(&self) -> i32 {
        -1 // 1 or 2 args
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn max_args(&self) -> Option<i32> {
        Some(2)
    }

    fn name(&self) -> &str {
        "trim"
    }
}

impl ScalarFunction for LtrimFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.iter().any(SqliteValue::is_null) {
            return Ok(SqliteValue::Null);
        }
        if let Some(trimmed) = trim_raw_bytes(args, true, false) {
            return Ok(trimmed);
        }
        let s = text_arg(&args[0]);
        let chars = if args.len() > 1 {
            text_arg(&args[1])
        } else {
            Cow::Borrowed(" ")
        };
        Ok(SqliteValue::Text(SmallText::new(ltrim_chars(
            s.as_ref(),
            chars.as_ref(),
        ))))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn max_args(&self) -> Option<i32> {
        Some(2)
    }

    fn name(&self) -> &str {
        "ltrim"
    }
}

impl ScalarFunction for RtrimFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.iter().any(SqliteValue::is_null) {
            return Ok(SqliteValue::Null);
        }
        if let Some(trimmed) = trim_raw_bytes(args, false, true) {
            return Ok(trimmed);
        }
        let s = text_arg(&args[0]);
        let chars = if args.len() > 1 {
            text_arg(&args[1])
        } else {
            Cow::Borrowed(" ")
        };
        Ok(SqliteValue::Text(SmallText::new(rtrim_chars(
            s.as_ref(),
            chars.as_ref(),
        ))))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn max_args(&self) -> Option<i32> {
        Some(2)
    }

    fn name(&self) -> &str {
        "rtrim"
    }
}

// ── nullif(X, Y) ────────────────────────────────────────────────────────

pub struct NullifFunc;

impl ScalarFunction for NullifFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        self.invoke_with_collation(args, None)
    }

    fn consumes_argument_collation(&self) -> bool {
        true
    }

    fn invoke_with_collation(
        &self,
        args: &[SqliteValue],
        collation: Option<&dyn crate::collation::CollationFunction>,
    ) -> Result<SqliteValue> {
        let equal = match (&args[0], &args[1], collation) {
            (SqliteValue::Text(left), SqliteValue::Text(right), Some(collation)) => {
                collation.compare(left.as_bytes(), right.as_bytes()) == std::cmp::Ordering::Equal
            }
            _ => args[0] == args[1],
        };
        if equal {
            Ok(SqliteValue::Null)
        } else {
            Ok(args[0].clone())
        }
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "nullif"
    }
}

// ── typeof(X) ────────────────────────────────────────────────────────────

pub struct TypeofFunc;

impl ScalarFunction for TypeofFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let type_name = match &args[0] {
            SqliteValue::Null => "null",
            SqliteValue::Integer(_) => "integer",
            SqliteValue::Float(_) => "real",
            SqliteValue::Text(_) => "text",
            SqliteValue::Blob(_) => "blob",
        };
        Ok(SqliteValue::Text(SmallText::new(type_name)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "typeof"
    }
}

// ── subtype(X) ───────────────────────────────────────────────────────────

pub struct SubtypeFunc;

impl ScalarFunction for SubtypeFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        // subtype(NULL) = 0 (does NOT propagate NULL)
        // Without subtype tags in SqliteValue, always return 0.
        Ok(SqliteValue::Integer(0))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "subtype"
    }
}

// ── replace(X, Y, Z) ────────────────────────────────────────────────────

pub struct ReplaceFunc;

fn replace_pattern_is_empty_or_leading_nul(value: &SqliteValue) -> bool {
    match value {
        SqliteValue::Text(s) => s.as_bytes_direct().first().is_none_or(|&b| b == 0),
        SqliteValue::Blob(b) => b.first().is_none_or(|&b| b == 0),
        // Numeric values always stringify to non-empty ASCII starting with `-` or `'0'..='9'`.
        SqliteValue::Integer(_) | SqliteValue::Float(_) | SqliteValue::Null => false,
    }
}

/// replace() over exact bytes, as stock's `replaceFunc` does (a `memcmp`
/// search), for a BLOB or non-UTF-8 TEXT argument.
fn replace_raw_bytes(x: &[u8], y: &[u8], z: &[u8]) -> Result<SqliteValue> {
    if y.first().is_none_or(|&b| b == 0) {
        return Ok(text_from_bytes(x.to_vec()));
    }
    let mut out = Vec::with_capacity(x.len());
    let mut i = 0;
    while i < x.len() {
        if x[i..].starts_with(y) {
            out.extend_from_slice(z);
            i += y.len();
        } else {
            out.push(x[i]);
            i += 1;
        }
        // Same expansion bound as the `str` path.
        if out.len() > 1_000_000_000 {
            return Err(FrankenError::TooBig);
        }
    }
    Ok(text_from_bytes(out))
}

impl ScalarFunction for ReplaceFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        // SQLite's replaceFunc checks `zPattern[0] == 0` right after coercing
        // argv[0] and argv[1] to text — before checking argv[2] for NULL —
        // treating both an empty pattern and any pattern whose first byte is
        // NUL as a no-op returning argv[0] coerced to TEXT (bd-nvfg0).
        if replace_pattern_is_empty_or_leading_nul(&args[1]) {
            return if text_needs_bytes(&args[0]) {
                Ok(text_from_bytes(args[0].text_bytes().into_owned()))
            } else {
                Ok(SqliteValue::Text(SmallText::from_string(text_arg(
                    &args[0],
                ))))
            };
        }
        if args[2].is_null() {
            return Ok(SqliteValue::Null);
        }
        if args.iter().any(text_needs_bytes) {
            return replace_raw_bytes(
                &args[0].text_bytes(),
                &args[1].text_bytes(),
                &args[2].text_bytes(),
            );
        }
        let x = text_arg(&args[0]);
        let y = text_arg(&args[1]);
        let z = text_arg(&args[2]);

        // Prevent OOM from massive string expansion
        if z.len() > y.len() {
            let occurrences = x.matches(y.as_ref()).count();
            let final_len = x.len() + occurrences * (z.len() - y.len());
            if final_len > 1_000_000_000 {
                return Err(FrankenError::TooBig);
            }
        }

        Ok(SqliteValue::Text(SmallText::from_string(
            x.replace(y.as_ref(), z.as_ref()),
        )))
    }

    fn num_args(&self) -> i32 {
        3
    }

    fn name(&self) -> &str {
        "replace"
    }
}

// ── round(X [, N]) ──────────────────────────────────────────────────────

pub struct RoundFunc;

impl ScalarFunction for RoundFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        // C SQLite: a NULL precision argument makes the whole call NULL
        // (`round(123.4, NULL)` → NULL), not a default of 0.
        if args.len() > 1 && args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let x = args[0].to_float();
        // Clamp N to [0, 30]. SQLite 3.51+/3.53 (the pinned oracle) reads N with
        // sqlite3_value_int64 and then clamps, so 4294967298 means 30, not the
        // i32-truncated 2 that 3.46's sqlite3_value_int produced (GH#436).
        let n = if args.len() > 1 {
            args[1].to_integer().clamp(0, 30)
        } else {
            0
        };
        // Values beyond 2^52 have no fractional part — return unchanged
        if !(-4_503_599_627_370_496.0..=4_503_599_627_370_496.0).contains(&x) {
            return Ok(SqliteValue::Float(x));
        }
        // GH#436: SQLite's own N == 0 path, `(double)(i64)(r + (r<0 ? -0.5 : 0.5))`,
        // with no printf round trip. The float addition is part of the contract:
        // round(0.49999999999999994) is 1.0 there.
        if n == 0 {
            #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
            let rounded = (x + if x < 0.0 { -0.5 } else { 0.5 }) as i64 as f64;
            return Ok(SqliteValue::Float(rounded));
        }
        // SQLite uses "round half away from zero" via its custom printf, while
        // Rust's format! uses "round half to even" (IEEE 754 default). They
        // agree on every value except an exact binary tie, which the shared
        // fixed-notation helper detects and adjusts to match SQLite.
        let rounded = format_fixed_round_half_away(x, n as usize)
            .parse::<f64>()
            .unwrap_or(x);
        Ok(SqliteValue::Float(rounded))
    }

    fn num_args(&self) -> i32 {
        -1 // 1 or 2 args
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn max_args(&self) -> Option<i32> {
        Some(2)
    }

    fn name(&self) -> &str {
        "round"
    }
}

// ── sign(X) ──────────────────────────────────────────────────────────────

pub struct SignFunc;

impl ScalarFunction for SignFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        match &args[0] {
            SqliteValue::Null => Ok(SqliteValue::Null),
            SqliteValue::Integer(i) => Ok(SqliteValue::Integer(i.signum())),
            SqliteValue::Float(f) => {
                if f.is_nan() {
                    Ok(SqliteValue::Null)
                } else if *f > 0.0 {
                    Ok(SqliteValue::Integer(1))
                } else if *f < 0.0 {
                    Ok(SqliteValue::Integer(-1))
                } else {
                    Ok(SqliteValue::Integer(0))
                }
            }
            SqliteValue::Text(s) => {
                // C SQLite sign() uses sqlite3AtoF — returns NULL for non-numeric text.
                let trimmed = s.trim_matches(|ch: char| ch.is_ascii_whitespace());
                if trimmed.is_empty() {
                    return Ok(SqliteValue::Null);
                }

                // Reject literal NaN/inf/infinity keywords (case-insensitive,
                // with optional leading sign). Rust's f64::parse accepts these
                // but C SQLite's sqlite3AtoF does not. Note: numeric overflow
                // strings like "1e999" that parse to infinity ARE valid — C
                // SQLite recognises those as numeric and sign() returns 1/-1.
                let stripped = trimmed.strip_prefix(['+', '-']).unwrap_or(trimmed);
                if stripped.eq_ignore_ascii_case("nan")
                    || stripped.eq_ignore_ascii_case("inf")
                    || stripped.eq_ignore_ascii_case("infinity")
                {
                    return Ok(SqliteValue::Null);
                }

                // Try parsing as a number. If the string isn't a valid numeric
                // representation, return NULL (matching C SQLite behavior).
                if let Ok(f) = trimmed.parse::<f64>() {
                    // Use the already-parsed value (avoids a redundant double-parse).
                    if f > 0.0 {
                        Ok(SqliteValue::Integer(1))
                    } else if f < 0.0 {
                        Ok(SqliteValue::Integer(-1))
                    } else {
                        Ok(SqliteValue::Integer(0))
                    }
                } else if let Ok(i) = trimmed.parse::<i64>() {
                    // Handles integers that f64 can't represent exactly but i64 can.
                    Ok(SqliteValue::Integer(i.signum()))
                } else {
                    Ok(SqliteValue::Null)
                }
            }
            SqliteValue::Blob(_) => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "sign"
    }
}

// ── random() ─────────────────────────────────────────────────────────────

pub struct RandomFunc;

impl ScalarFunction for RandomFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        // Simple PRNG using thread_rng is fine for SQLite's random()
        // which is explicitly non-cryptographic.
        let val = simple_random_i64();
        Ok(SqliteValue::Integer(val))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "random"
    }
}

/// Simple PRNG for SQLite's random() and randomblob().
///
/// Not cryptographic, matching SQLite's semantics, but seeded once per process
/// the way C SQLite seeds its PRNG from the VFS: with a fixed seed every
/// process produced the same sequence, so `hex(randomblob(16))` keys repeated
/// across processes.
fn simple_random_i64() -> i64 {
    // splitmix64: fast, decent statistical properties, and requires only a u64 state.
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEED: OnceLock<u64> = OnceLock::new();
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let seed = *SEED.get_or_init(random_seed);
    let mut x = seed.wrapping_add(COUNTER.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed));
    x ^= x >> 30;
    x = x.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    x as i64
}

#[cfg(not(target_arch = "wasm32"))]
fn random_seed() -> u64 {
    rand::random::<u64>()
}

/// Wasm fallback: no entropy source is wired up on this target, so it keeps
/// the fixed seed.
#[cfg(target_arch = "wasm32")]
fn random_seed() -> u64 {
    0xD1B5_4A32_D192_ED03
}

// ── randomblob(N) ────────────────────────────────────────────────────────

pub struct RandomblobFunc;

impl ScalarFunction for RandomblobFunc {
    #[allow(clippy::cast_sign_loss)]
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // C SQLite returns a one-byte blob for NULL and for all lengths below
        // one. `zeroblob()` uses different empty-blob semantics, so keep this
        // rule local to randomblob().
        let n_i64 = if args[0].is_null() {
            1
        } else {
            args[0].to_integer().max(1)
        };
        if n_i64 > 1_000_000_000 {
            return Err(FrankenError::TooBig);
        }
        let n = n_i64 as usize;
        let mut buf = vec![0u8; n];
        let mut i = 0;
        while i < n {
            let rnd = simple_random_i64().to_ne_bytes();
            let to_copy = (n - i).min(8);
            buf[i..i + to_copy].copy_from_slice(&rnd[..to_copy]);
            i += to_copy;
        }
        Ok(SqliteValue::Blob(Arc::from(buf.as_slice())))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "randomblob"
    }
}

// ── zeroblob(N) ──────────────────────────────────────────────────────────

pub struct ZeroblobFunc;

impl ScalarFunction for ZeroblobFunc {
    #[allow(clippy::cast_sign_loss)]
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // C SQLite: zeroblob(NULL) returns x'' (empty blob), not NULL.
        if args[0].is_null() {
            return Ok(SqliteValue::Blob(Arc::from([] as [u8; 0])));
        }
        let n_i64 = args[0].to_integer().max(0);
        if n_i64 > 1_000_000_000 {
            return Err(FrankenError::TooBig);
        }
        let n = n_i64 as usize;
        Ok(SqliteValue::Blob(Arc::from(vec![0u8; n].as_slice())))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "zeroblob"
    }
}

// ── quote(X) ─────────────────────────────────────────────────────────────

pub struct QuoteFunc;

impl ScalarFunction for QuoteFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match &args[0] {
            SqliteValue::Text(text) if !text.is_valid_utf8() => {
                // Non-UTF-8 TEXT keeps its bytes: '...' with quotes doubled, up
                // to the first NUL, as for ordinary text.
                let body = text_bytes_until_nul(text.as_bytes_direct());
                let quoted =
                    quote_sql_bytes(body, b'\'', true, false).ok_or(FrankenError::TooBig)?;
                return Ok(text_from_bytes(quoted));
            }
            // '%Q' refuses a rendering of PRINTF_MAX_LENGTH bytes or more: the
            // text up to its first NUL with each quote doubled, plus the two
            // surrounding quotes (bd-0f4rg). Quotes are counted only when
            // doubling all of them could reach the limit.
            SqliteValue::Text(text) => {
                let body = text_bytes_until_nul(text.as_bytes_direct());
                if body.len().saturating_mul(2).saturating_add(2) >= PRINTF_MAX_LENGTH {
                    // One piece more than there are quotes.
                    let pieces = body.split(|&byte| byte == b'\'').count();
                    if body.len() + pieces + 1 >= PRINTF_MAX_LENGTH {
                        return Err(FrankenError::TooBig);
                    }
                }
            }
            // sqlite3QuoteValue enlarges its StrAccum by 2n+4 bytes for X'..',
            // and the accumulator refuses a size past the limit counting its
            // terminator: 2n+5 past the limit is SQLITE_TOOBIG (bd-0f4rg).
            SqliteValue::Blob(bytes) => check_max_length(bytes.len() as u64 * 2 + 5)?,
            SqliteValue::Null | SqliteValue::Integer(_) | SqliteValue::Float(_) => {}
        }
        let result = quote_sql_value(&args[0], false);
        Ok(SqliteValue::Text(SmallText::from_string(result)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "quote"
    }
}

// ── unistr_quote(X) ───────────────────────────────────────────────────────

pub struct UnistrQuoteFunc;

impl ScalarFunction for UnistrQuoteFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if let SqliteValue::Text(text) = &args[0]
            && !text.is_valid_utf8()
        {
            let body = text_bytes_until_nul(text.as_bytes_direct());
            let escape_controls = body.iter().any(|&byte| matches!(byte, 1..=31));
            let quoted =
                quote_sql_bytes(body, b'\'', true, escape_controls).ok_or(FrankenError::TooBig)?;
            return Ok(text_from_bytes(quoted));
        }
        let result = quote_sql_value(&args[0], true);
        Ok(SqliteValue::Text(SmallText::from_string(result)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "unistr_quote"
    }
}

fn quote_sql_value(value: &SqliteValue, use_unistr_quote: bool) -> String {
    match value {
        SqliteValue::Null => "NULL".to_owned(),
        SqliteValue::Integer(i) => i.to_string(),
        // bd-quote-inf-literal-nk5la: quote() must emit a RE-PARSEABLE SQL
        // literal, and "Inf" is not a recognized numeric literal. C SQLite renders
        // infinity as a huge-exponent number here (which re-parses to ±Inf):
        // quote(1e308*10) == '9.0e+999', quote(-1e308*10) == '-9.0e+999'. The
        // general value->text path (CAST/concat/display) still uses "Inf" via
        // format_sqlite_float, which matches stock there.
        SqliteValue::Float(f) if f.is_infinite() => {
            if f.is_sign_positive() {
                "9.0e+999".to_owned()
            } else {
                "-9.0e+999".to_owned()
            }
        }
        SqliteValue::Float(f) => format_sqlite_float(*f),
        SqliteValue::Text(s) => quote_sql_text_literal(s.as_str(), use_unistr_quote),
        SqliteValue::Blob(b) => {
            let mut hex = String::with_capacity(3 + b.len() * 2);
            hex.push_str("X'");
            for byte in b.iter() {
                let _ = write!(hex, "{byte:02X}");
            }
            hex.push('\'');
            hex
        }
    }
}

fn quote_sql_text_literal(text: &str, use_unistr_quote: bool) -> String {
    let text = sqlite_text_until_nul(text);
    if use_unistr_quote && text.chars().any(is_unistr_control_char) {
        return unistr_quote_sql_text_literal(text);
    }

    let mut quoted = String::with_capacity(text.len() + 2);
    quoted.push('\'');
    append_sql_string_literal_body(&mut quoted, text);
    quoted.push('\'');
    quoted
}

fn unistr_quote_sql_text_literal(text: &str) -> String {
    let mut quoted = String::with_capacity(text.len() + 12);
    quoted.push_str("unistr('");
    for ch in text.chars() {
        match ch {
            '\'' => quoted.push_str("''"),
            '\\' => quoted.push_str("\\\\"),
            _ if is_unistr_control_char(ch) => {
                let _ = write!(quoted, "\\u{:04x}", ch as u32);
            }
            _ => quoted.push(ch),
        }
    }
    quoted.push_str("')");
    quoted
}

fn append_sql_string_literal_body(out: &mut String, text: &str) {
    for ch in text.chars() {
        if ch == '\'' {
            out.push_str("''");
        } else {
            out.push(ch);
        }
    }
}

fn is_unistr_control_char(ch: char) -> bool {
    matches!(ch, '\u{0001}'..='\u{001F}')
}

/// Escape SQL literal/identifier bytes without a lossy UTF-8 conversion.
/// The caller decides whether control escaping is required: %#q always uses
/// it, whereas %#Q and unistr_quote only do so when a retained control byte
/// needs a unistr('...') wrapper. Count the expansion before allocating.
fn quote_sql_bytes(
    bytes: &[u8],
    quote: u8,
    surround: bool,
    escape_controls: bool,
) -> Option<Vec<u8>> {
    let wrapper_len = if surround {
        if escape_controls { 10_usize } else { 2 }
    } else {
        0
    };
    let output_len = bytes.iter().try_fold(wrapper_len, |len, &byte| {
        let extra = if byte == quote || (escape_controls && byte == b'\\') {
            2
        } else if escape_controls && matches!(byte, 1..=31) {
            6
        } else {
            1
        };
        len.checked_add(extra)
    })?;
    if output_len >= PRINTF_MAX_LENGTH {
        return None;
    }
    let mut out = Vec::with_capacity(output_len);
    if surround {
        if escape_controls {
            out.extend_from_slice(b"unistr('");
        } else {
            out.push(quote);
        }
    }
    for &byte in bytes {
        if byte == quote || (escape_controls && byte == b'\\') {
            out.extend_from_slice(&[byte, byte]);
        } else if escape_controls && matches!(byte, 1..=31) {
            const HEX: &[u8; 16] = b"0123456789abcdef";
            out.extend_from_slice(b"\\u00");
            out.push(HEX[usize::from(byte >> 4)]);
            out.push(HEX[usize::from(byte & 0x0F)]);
        } else {
            out.push(byte);
        }
    }
    if surround {
        out.push(quote);
        if escape_controls {
            out.push(b')');
        }
    }
    Some(out)
}

// ── unhex(X [, Y]) ──────────────────────────────────────────────────────

pub struct UnhexFunc;

impl ScalarFunction for UnhexFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        if args.len() > 1 && args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let input = text_arg(&args[0]);
        let ignore_chars: Vec<char> = if args.len() > 1 {
            text_arg(&args[1])
                .chars()
                .filter(|&c| hex_digit(c).is_none())
                .collect()
        } else {
            Vec::new()
        };

        let mut bytes = Vec::with_capacity(input.len() / 2);
        let mut hi_nibble = None;
        // SQLite's unhexFunc walks the hex text as a C string, so it ends at
        // its first NUL (a pending high nibble then makes the result NULL);
        // the ignore set above is read whole (bd-lzng0).
        for c in text_before_nul(input.as_ref()).chars() {
            if ignore_chars.contains(&c) {
                if hi_nibble.is_some() {
                    return Ok(SqliteValue::Null);
                }
                continue;
            }
            let digit = match hex_digit(c) {
                Some(v) => v,
                None => return Ok(SqliteValue::Null),
            };
            if let Some(hi) = hi_nibble.take() {
                bytes.push(hi << 4 | digit);
            } else {
                hi_nibble = Some(digit);
            }
        }
        if hi_nibble.is_some() {
            return Ok(SqliteValue::Null);
        }
        Ok(SqliteValue::Blob(Arc::from(bytes.as_slice())))
    }

    fn num_args(&self) -> i32 {
        -1 // 1 or 2 args
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn max_args(&self) -> Option<i32> {
        Some(2)
    }

    fn name(&self) -> &str {
        "unhex"
    }
}

fn hex_digit(c: char) -> Option<u8> {
    match c {
        '0'..='9' => Some(c as u8 - b'0'),
        'a'..='f' => Some(c as u8 - b'a' + 10),
        'A'..='F' => Some(c as u8 - b'A' + 10),
        _ => None,
    }
}

// ── unicode(X) ───────────────────────────────────────────────────────────

pub struct UnicodeFunc;

impl ScalarFunction for UnicodeFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        if let SqliteValue::Blob(bytes) = &args[0] {
            return Ok(
                sqlite_blob_first_codepoint(bytes).map_or(SqliteValue::Null, SqliteValue::Integer)
            );
        }
        let s = text_arg(&args[0]);
        match sqlite_text_until_nul(s.as_ref()).chars().next() {
            Some(c) => Ok(SqliteValue::Integer(i64::from(c as u32))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "unicode"
    }
}

fn sqlite_blob_first_codepoint(bytes: &[u8]) -> Option<i64> {
    let first = *bytes.first()?;
    if first == 0 {
        return None;
    }
    let mut codepoint = match first {
        0x00..=0xBF => u32::from(first),
        0xC0..=0xDF => u32::from(first & 0x1F),
        0xE0..=0xEF => u32::from(first & 0x0F),
        0xF0..=0xF7 => u32::from(first & 0x07),
        _ => 0xFFFD,
    };

    if first >= 0xC0 && first <= 0xF7 {
        for byte in bytes
            .iter()
            .copied()
            .skip(1)
            .take_while(|byte| byte & 0xC0 == 0x80)
        {
            codepoint = codepoint
                .wrapping_shl(6)
                .wrapping_add(u32::from(byte & 0x3F));
        }
        if codepoint < 0x80
            || (codepoint & 0xFFFF_F800) == 0xD800
            || (codepoint & 0xFFFF_FFFE) == 0xFFFE
        {
            codepoint = 0xFFFD;
        }
    }

    Some(i64::from(codepoint))
}

// ── substr(X, START [, LENGTH]) / substring() ───────────────────────────

/// SQLite's `substrFunc` offsets: the `(skip, take)` characters (bytes for a
/// BLOB) that `substr(X, start [, length])` selects, before clamping to X.
/// `len` is X's length and only matters for a negative `start`.
///
/// This is the pinned oracle's (3.54.1) arithmetic: `start` and `length` are
/// full 64-bit values (`sqlite3_value_int64`; 3.46.1 truncated both to 32
/// bits, which bd-t3tbx had copied), an omitted length is `i64::MAX`, a start
/// of 0 shortens a positive length by one, and a negative length selects up
/// to `-length` characters that end just before the start.
fn sqlite_substr_offsets(start: i64, length: Option<i64>, len: i64) -> (i64, i64) {
    let mut p1 = start;
    let mut p2 = length.unwrap_or(i64::MAX);
    if p1 < 0 {
        // p1 < 0 <= len, so the sum cannot overflow.
        p1 += len;
        if p1 < 0 {
            // A non-negative p2 plus a negative p1 cannot overflow either.
            p2 = if p2 < 0 { 0 } else { p2 + p1 };
            p1 = 0;
        }
    } else if p1 > 0 {
        p1 -= 1;
    } else if p2 > 0 {
        p2 -= 1;
    }
    if p2 < 0 {
        // p1 >= 0 here, so -p1 cannot overflow; on the second arm
        // -p1 <= p2 < 0, so -p2 is at most p1.
        p2 = if p2 < -p1 { p1 } else { -p2 };
        p1 -= p2;
    }
    (p1, p2)
}

/// The `(skip, take)` window that `substr(X, start [, length])` selects from
/// the `len` characters of X (bytes when X is a BLOB), clamped to X.
#[must_use]
pub fn sqlite_substr_window(start: i64, length: Option<i64>, len: usize) -> (usize, usize) {
    let len = i64::try_from(len).unwrap_or(i64::MAX);
    let (p1, p2) = sqlite_substr_offsets(start, length, len);
    let skip = p1.min(len);
    let take = p2.min(len - skip);
    (
        usize::try_from(skip).unwrap_or(0),
        usize::try_from(take).unwrap_or(0),
    )
}

/// `substr(value, start [, length])` for a non-NULL value, start and length.
///
/// A BLOB yields its selected bytes, except that an empty BLOB yields NULL:
/// stock reads it with `sqlite3_value_blob`, which returns a NULL pointer for
/// a zero-length BLOB, and `substrFunc` returns NULL for that. Anything else
/// yields characters of its TEXT form, which ends at the first NUL as in all of
/// SQLite's text functions (bd-7c6g7 #2). TEXT that is not valid UTF-8 is
/// walked byte by byte the way stock walks it, never through a U+FFFD rewrite
/// (bd-w4pr1.18).
#[must_use]
pub fn sqlite_substr(value: &SqliteValue, start: i64, length: Option<i64>) -> SqliteValue {
    if let SqliteValue::Blob(bytes) = value {
        if bytes.is_empty() {
            return SqliteValue::Null;
        }
        let (skip, take) = sqlite_substr_window(start, length, bytes.len());
        return SqliteValue::Blob(Arc::from(&bytes[skip..skip + take]));
    }
    if text_needs_bytes(value) {
        return sqlite_substr_text_bytes(&value.text_bytes(), start, length);
    }
    let text = text_arg(value);
    let s = sqlite_text_until_nul(text.as_ref());
    if s.is_ascii() {
        let (skip, take) = sqlite_substr_window(start, length, s.len());
        return SqliteValue::Text(SmallText::new(&s[skip..skip + take]));
    }
    let (skip, take) = sqlite_substr_window(start, length, s.chars().count());
    // Byte offsets of the character boundaries, the end of the text included.
    let mut boundaries = s
        .char_indices()
        .map(|(offset, _)| offset)
        .chain(std::iter::once(s.len()));
    let begin = boundaries.nth(skip).unwrap_or(s.len());
    let end = match take.checked_sub(1) {
        Some(last) => boundaries.nth(last).unwrap_or(s.len()),
        None => begin,
    };
    SqliteValue::Text(SmallText::new(&s[begin..end]))
}

/// `substr` over TEXT bytes that are not valid UTF-8, as stock's `substrFunc`
/// walks them: a negative start counts characters the `SQLITE_SKIP_UTF8` way
/// (a byte below 0xC0 is a character of its own), while the walk to the
/// window treats every byte of 0x80 or above as a lead that absorbs the
/// continuation bytes after it.
fn sqlite_substr_text_bytes(bytes: &[u8], start: i64, length: Option<i64>) -> SqliteValue {
    let bytes = text_bytes_until_nul(bytes);
    let len = if start < 0 {
        let mut count = 0_usize;
        let mut at = 0;
        while at < bytes.len() {
            let lead = bytes[at];
            at += 1;
            if lead >= 0xC0 {
                while at < bytes.len() && bytes[at] & 0xC0 == 0x80 {
                    at += 1;
                }
            }
            count += 1;
        }
        i64::try_from(count).unwrap_or(i64::MAX)
    } else {
        0
    };
    let (p1, p2) = sqlite_substr_offsets(start, length, len);
    let walk = |mut at: usize, characters: i64| {
        let mut remaining = characters;
        while remaining > 0 && at < bytes.len() {
            at += 1;
            if bytes[at - 1] >= 0x80 {
                while at < bytes.len() && bytes[at] & 0xC0 == 0x80 {
                    at += 1;
                }
            }
            remaining -= 1;
        }
        at
    };
    let begin = walk(0, p1);
    let end = walk(begin, p2);
    text_from_bytes(bytes[begin..end].to_vec())
}

pub struct SubstrFunc;

impl ScalarFunction for SubstrFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.iter().any(SqliteValue::is_null) {
            return Ok(SqliteValue::Null);
        }
        Ok(sqlite_substr(
            &args[0],
            args[1].to_integer(),
            args.get(2).map(SqliteValue::to_integer),
        ))
    }

    fn num_args(&self) -> i32 {
        -1 // 2 or 3 args
    }

    fn min_args(&self) -> i32 {
        2
    }

    fn max_args(&self) -> Option<i32> {
        Some(3)
    }

    fn name(&self) -> &str {
        "substr"
    }
}

// ── soundex(X) ───────────────────────────────────────────────────────────

pub struct SoundexFunc;

impl ScalarFunction for SoundexFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            // SQLite returns "?000" for SOUNDEX(NULL), not NULL.
            return Ok(SqliteValue::Text(SmallText::new("?000")));
        }
        let s = text_arg(&args[0]);
        let code = soundex(s.as_ref());
        let text = std::str::from_utf8(&code).expect("Soundex output must be ASCII");
        Ok(SqliteValue::Text(SmallText::new(text)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "soundex"
    }
}

fn soundex(s: &str) -> [u8; 4] {
    let mut chars = s.chars().filter(|c| c.is_ascii_alphabetic());
    let first = match chars.next() {
        Some(c) => c.to_ascii_uppercase(),
        None => return *b"?000",
    };

    let code = |c: char| -> Option<u8> {
        match c.to_ascii_uppercase() {
            'B' | 'F' | 'P' | 'V' => Some(b'1'),
            'C' | 'G' | 'J' | 'K' | 'Q' | 'S' | 'X' | 'Z' => Some(b'2'),
            'D' | 'T' => Some(b'3'),
            'L' => Some(b'4'),
            'M' | 'N' => Some(b'5'),
            'R' => Some(b'6'),
            _ => None, // A, E, I, O, U, H, W, Y
        }
    };

    let mut result = *b"0000";
    result[0] = first as u8;
    let mut result_len = 1;
    let mut last_code = code(first);

    for c in chars {
        if result_len >= result.len() {
            break;
        }
        let current = code(c);
        if let Some(digit) = current
            && current != last_code
        {
            result[result_len] = digit;
            result_len += 1;
        }
        last_code = current;
    }

    result
}

// ── scalar max(X, Y, ...) ───────────────────────────────────────────────

pub struct ScalarMaxFunc;

impl ScalarFunction for ScalarMaxFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        self.invoke_with_collation(args, None)
    }

    fn consumes_argument_collation(&self) -> bool {
        true
    }

    fn invoke_with_collation(
        &self,
        args: &[SqliteValue],
        collation: Option<&dyn crate::collation::CollationFunction>,
    ) -> Result<SqliteValue> {
        // Scalar max: if ANY argument is NULL, returns NULL
        if let Some(null) = null_propagate(args) {
            return Ok(null);
        }
        let mut max = &args[0];
        for arg in &args[1..] {
            let ordering = match (arg, max, collation) {
                (SqliteValue::Text(left), SqliteValue::Text(right), Some(collation)) => {
                    Some(collation.compare(left.as_bytes(), right.as_bytes()))
                }
                _ => Some(arg.cmp_binary_in(max, statement_text_encoding())),
            };
            if ordering == Some(std::cmp::Ordering::Greater) {
                max = arg;
            }
        }
        Ok(max.clone())
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "max"
    }
}

// ── scalar min(X, Y, ...) ───────────────────────────────────────────────

pub struct ScalarMinFunc;

impl ScalarFunction for ScalarMinFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        self.invoke_with_collation(args, None)
    }

    fn consumes_argument_collation(&self) -> bool {
        true
    }

    fn invoke_with_collation(
        &self,
        args: &[SqliteValue],
        collation: Option<&dyn crate::collation::CollationFunction>,
    ) -> Result<SqliteValue> {
        // Scalar min: if ANY argument is NULL, returns NULL
        if let Some(null) = null_propagate(args) {
            return Ok(null);
        }
        let mut min = &args[0];
        for arg in &args[1..] {
            let ordering = match (arg, min, collation) {
                (SqliteValue::Text(left), SqliteValue::Text(right), Some(collation)) => {
                    Some(collation.compare(left.as_bytes(), right.as_bytes()))
                }
                _ => Some(arg.cmp_binary_in(min, statement_text_encoding())),
            };
            // SQLite's scalar min() selects the later argument on a tie. This
            // is observable when equal numeric values use different storage
            // classes or a collation considers distinct text values equal.
            if matches!(
                ordering,
                Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
            ) {
                min = arg;
            }
        }
        Ok(min.clone())
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn min_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "min"
    }
}

// ── likelihood/likely/unlikely ──────────────────────────────────────────

pub struct LikelihoodFunc;

impl ScalarFunction for LikelihoodFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        // Returns X unchanged; P is a planner hint (ignored at runtime).
        Ok(args[0].clone())
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "likelihood"
    }
}

pub struct LikelyFunc;

impl ScalarFunction for LikelyFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "likely"
    }
}

pub struct UnlikelyFunc;

impl ScalarFunction for UnlikelyFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(args[0].clone())
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "unlikely"
    }
}

// ── sqlite_version() ────────────────────────────────────────────────────

pub struct SqliteVersionFunc;

impl ScalarFunction for SqliteVersionFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Text(SmallText::new(
            fsqlite_types::FRANKENSQLITE_SQLITE_VERSION,
        )))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "sqlite_version"
    }
}

// ── sqlite_source_id() ──────────────────────────────────────────────────

pub struct SqliteSourceIdFunc;

impl ScalarFunction for SqliteSourceIdFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Text(SmallText::new(
            fsqlite_types::FRANKENSQLITE_SOURCE_ID,
        )))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "sqlite_source_id"
    }
}

// ── sqlite_compileoption_used(X) ────────────────────────────────────────

pub struct SqliteCompileoptionUsedFunc;

impl ScalarFunction for SqliteCompileoptionUsedFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        let query = text_arg(&args[0]);
        Ok(SqliteValue::Integer(i64::from(sqlite_compileoption_used(
            query.as_ref(),
        ))))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "sqlite_compileoption_used"
    }
}

// ── sqlite_compileoption_get(N) ─────────────────────────────────────────

pub struct SqliteCompileoptionGetFunc;

impl ScalarFunction for SqliteCompileoptionGetFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        let n = args[0].to_integer();
        #[allow(clippy::cast_sign_loss)]
        match sqlite_compile_options().get(n as usize) {
            Some(opt) => Ok(SqliteValue::Text(SmallText::new(opt))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "sqlite_compileoption_get"
    }
}

// ── like(PATTERN, STRING [, ESCAPE]) ────────────────────────────────────

/// Refuse a LIKE or GLOB pattern longer than SQLite allows, measured in the
/// bytes SQLite reads it as (`sqlite3_value_bytes`); NULL has none.
fn check_pattern_length(pattern: &SqliteValue) -> Result<()> {
    if sql_pattern_too_long(pattern.text_bytes().len()) {
        return Err(FrankenError::function_error(
            "LIKE or GLOB pattern too complex",
        ));
    }
    Ok(())
}

/// `like(PATTERN, STRING [, ESCAPE])` as SQLite's `likeFunc` evaluates it.
///
/// A pattern over 50000 bytes is "LIKE or GLOB pattern too complex", then an
/// ESCAPE that is not one character is refused, and only then does a NULL
/// argument make the result NULL (bd-6lhtj). ASCII case is folded unless
/// `PRAGMA case_sensitive_like` is on (read from the thread-local the
/// Connection sets before a statement runs).
pub fn evaluate_like(
    pattern: &SqliteValue,
    string: &SqliteValue,
    escape: Option<&SqliteValue>,
) -> Result<SqliteValue> {
    check_pattern_length(pattern)?;
    let escape = match escape {
        None => None,
        Some(escape) if escape.is_null() => return Ok(SqliteValue::Null),
        Some(escape) => Some(single_char_escape(text_arg(escape).as_ref())?),
    };
    if pattern.is_null() || string.is_null() {
        return Ok(SqliteValue::Null);
    }
    let matched = sql_like_cased(
        text_arg(pattern).as_ref(),
        text_arg(string).as_ref(),
        escape,
        case_sensitive_like_active(),
    );
    Ok(SqliteValue::Integer(i64::from(matched)))
}

/// `glob(PATTERN, STRING)` as SQLite's `likeFunc` evaluates it (bd-6lhtj): a
/// pattern over 50000 bytes is refused before a NULL argument makes the
/// result NULL.
pub fn evaluate_glob(pattern: &SqliteValue, string: &SqliteValue) -> Result<SqliteValue> {
    check_pattern_length(pattern)?;
    if pattern.is_null() || string.is_null() {
        return Ok(SqliteValue::Null);
    }
    let matched = sql_glob(text_arg(pattern).as_ref(), text_arg(string).as_ref());
    Ok(SqliteValue::Integer(i64::from(matched)))
}

pub struct LikeFunc;

impl ScalarFunction for LikeFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        evaluate_like(&args[0], &args[1], args.get(2))
    }

    fn num_args(&self) -> i32 {
        -1 // 2 or 3 args
    }

    fn min_args(&self) -> i32 {
        2
    }

    fn max_args(&self) -> Option<i32> {
        Some(3)
    }

    fn name(&self) -> &str {
        "like"
    }
}

#[cfg(test)]
mod like_func_pragma_tests {
    use super::{LikeFunc, case_sensitive_like_active, set_case_sensitive_like};
    use crate::ScalarFunction;
    use fsqlite_types::SqliteValue;

    fn like(pattern: &str, text: &str) -> i64 {
        match LikeFunc
            .invoke(&[
                SqliteValue::Text(pattern.into()),
                SqliteValue::Text(text.into()),
            ])
            .unwrap()
        {
            SqliteValue::Integer(n) => n,
            other => panic!("expected integer, got {other:?}"),
        }
    }

    #[test]
    fn like_honors_case_sensitive_like_thread_local() {
        // Default: ASCII-case-insensitive.
        set_case_sensitive_like(false);
        assert_eq!(like("a", "A"), 1);
        assert_eq!(like("A%", "apple"), 1);
        // ON: byte-exact.
        set_case_sensitive_like(true);
        assert!(case_sensitive_like_active());
        assert_eq!(like("a", "A"), 0);
        assert_eq!(like("A%", "apple"), 0);
        assert_eq!(like("A%", "Apple"), 1);
        // Restore so other tests on this thread see the default.
        set_case_sensitive_like(false);
    }
}

/// The ESCAPE character: SQLite counts the characters before the ESCAPE's
/// first NUL (`sqlite3Utf8CharLen(zEsc, -1)`), so `'!' || char(0) || 'x'` is
/// `!` and `char(0)` is refused (bd-7h6sa).
fn single_char_escape(escape: &str) -> Result<char> {
    let mut chars = text_before_nul(escape).chars();
    match (chars.next(), chars.next()) {
        (Some(ch), None) => Ok(ch),
        _ => Err(FrankenError::function_error(
            "ESCAPE expression must be a single character",
        )),
    }
}

// ── glob(PATTERN, STRING) ───────────────────────────────────────────────

pub struct GlobFunc;

impl ScalarFunction for GlobFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        evaluate_glob(&args[0], &args[1])
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "glob"
    }
}

/// `match(PATTERN, VALUE)`, which SQLite registers for virtual tables: a table
/// whose module takes a MATCH constraint never calls it, and any other MATCH
/// is this error.
pub struct MatchFunc;

impl ScalarFunction for MatchFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Err(FrankenError::function_error(
            "unable to use function MATCH in the requested context",
        ))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "match"
    }
}

fn text_arg(value: &SqliteValue) -> Cow<'_, str> {
    match value.as_text_str() {
        Some(text) => Cow::Borrowed(text),
        None => Cow::Owned(value.to_text()),
    }
}

/// True when SQLite's TEXT view of `value` must be handled as raw bytes: a
/// BLOB, or TEXT that is not valid UTF-8. Stock SQLite's string functions pass
/// such bytes through unchanged, where a `str` path would rewrite every invalid
/// byte as U+FFFD (bd-w4pr1.18).
pub(crate) fn text_needs_bytes(value: &SqliteValue) -> bool {
    match value {
        SqliteValue::Blob(_) => true,
        SqliteValue::Text(text) => !text.is_valid_utf8(),
        _ => false,
    }
}

/// TEXT holding `bytes` exactly, reusing the buffer when it is valid UTF-8.
pub(crate) fn text_from_bytes(bytes: Vec<u8>) -> SqliteValue {
    match String::from_utf8(bytes) {
        Ok(text) => SqliteValue::Text(SmallText::from_string(text)),
        Err(raw) => SqliteValue::Text(SmallText::from_bytes(raw.as_bytes())),
    }
}

// ── unistr(X) ───────────────────────────────────────────────────────────

pub struct UnistrFunc;

const INVALID_UNISTR_ESCAPE: &str = "invalid Unicode escape";

/// The value of the `count` ASCII hex digits at `bytes[start..]`, as SQLite's
/// `isNHex` reads them. A digit past the end reads the argument's NUL
/// terminator in stock, so it refuses like any other non-digit.
fn unistr_hex_value(bytes: &[u8], start: usize, count: usize) -> Result<u32> {
    let digits = start
        .checked_add(count)
        .and_then(|end| bytes.get(start..end))
        .ok_or_else(|| FrankenError::function_error(INVALID_UNISTR_ESCAPE))?;
    digits.iter().try_fold(0_u32, |value, &byte| {
        hex_digit(char::from(byte))
            .map(|digit| (value << 4) | u32::from(digit))
            .ok_or_else(|| FrankenError::function_error(INVALID_UNISTR_ESCAPE))
    })
}

impl ScalarFunction for UnistrFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        // SQLite's unistrFunc walks the argument's TEXT bytes, so BLOB and
        // non-UTF-8 TEXT bytes pass through unchanged. It finds each
        // backslash with strchr: an embedded NUL ends the scan, and the rest,
        // NUL included, is copied as it is. An escape's value is written with
        // no validity check (`push_unchecked_utf8`), so a surrogate pair stays
        // two three-byte sequences (bd-09qmg).
        let input = args[0].text_bytes();
        let input = input.as_ref();
        let mut out = Vec::with_capacity(input.len());
        let mut i = 0;
        while let Some(offset) = input[i..]
            .iter()
            .position(|&byte| byte == b'\\' || byte == 0)
        {
            if input[i + offset] == 0 {
                break;
            }
            out.extend_from_slice(&input[i..i + offset]);
            i += offset;
            // At a backslash: a doubled backslash, four bare hex digits, or
            // the `+`, `u` and `U` markers with six, four and eight digits.
            let (skip, count) = match input.get(i + 1) {
                Some(b'\\') => {
                    out.push(b'\\');
                    i += 2;
                    continue;
                }
                Some(byte) if byte.is_ascii_hexdigit() => (1, 4),
                Some(b'+') => (2, 6),
                Some(b'u') => (2, 4),
                Some(b'U') => (2, 8),
                _ => return Err(FrankenError::function_error(INVALID_UNISTR_ESCAPE)),
            };
            push_unchecked_utf8(&mut out, unistr_hex_value(input, i + skip, count)?);
            i += skip + count;
        }
        out.extend_from_slice(&input[i..]);
        Ok(text_from_bytes(out))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "unistr"
    }
}

// ── Connection-state helpers ────────────────────────────────────────────
// These functions reflect connection-local counters projected into this
// thread by the connection layer around statement execution.

pub struct ChangesFunc;

impl ScalarFunction for ChangesFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(LAST_CHANGES.get()))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "changes"
    }
}

pub struct TotalChangesFunc;

impl ScalarFunction for TotalChangesFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(TOTAL_CHANGES.get()))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "total_changes"
    }
}

pub struct LastInsertRowidFunc;

impl ScalarFunction for LastInsertRowidFunc {
    fn invoke(&self, _args: &[SqliteValue]) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(LAST_INSERT_ROWID.get()))
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &str {
        "last_insert_rowid"
    }
}

// ── Register all built-ins ──────────────────────────────────────────────

/// Register all core built-in scalar functions into the given registry.
#[allow(clippy::too_many_lines)]
pub fn register_builtins(registry: &mut FunctionRegistry) {
    // Math
    registry.register_scalar(AbsFunc);
    registry.register_scalar(SignFunc);
    registry.register_scalar(RoundFunc);
    registry.register_scalar(RandomFunc);
    registry.register_scalar(RandomblobFunc);
    registry.register_scalar(ZeroblobFunc);

    // String
    registry.register_scalar(LowerFunc);
    registry.register_scalar(UpperFunc);
    registry.register_scalar(LengthFunc);
    registry.register_scalar(OctetLengthFunc);
    registry.register_scalar(TrimFunc);
    registry.register_scalar(LtrimFunc);
    registry.register_scalar(RtrimFunc);
    registry.register_scalar(ReplaceFunc);
    registry.register_scalar(SubstrFunc);
    registry.register_scalar(InstrFunc);
    registry.register_scalar(CharFunc);
    registry.register_scalar(UnicodeFunc);
    registry.register_scalar(UnistrFunc);
    registry.register_scalar(HexFunc);
    registry.register_scalar(UnhexFunc);
    registry.register_scalar(QuoteFunc);
    registry.register_scalar(UnistrQuoteFunc);
    registry.register_scalar(SoundexFunc);

    // Type
    registry.register_scalar(TypeofFunc);
    registry.register_scalar(SubtypeFunc);

    // Conditional
    registry.register_scalar(CoalesceFunc);
    registry.register_scalar(IfnullFunc);
    registry.register_scalar(NullifFunc);
    registry.register_scalar(IifFunc);

    // Multi-value
    registry.register_scalar(ConcatFunc);
    registry.register_scalar(ConcatWsFunc);
    registry.register_scalar(ScalarMaxFunc);
    registry.register_scalar(ScalarMinFunc);

    // Planner hints
    registry.register_scalar(LikelihoodFunc);
    registry.register_scalar(LikelyFunc);
    registry.register_scalar(UnlikelyFunc);

    // Pattern matching
    registry.register_scalar(LikeFunc);
    registry.register_scalar(GlobFunc);

    // Meta
    registry.register_slow_changing_scalar(SqliteVersionFunc);
    registry.register_slow_changing_scalar(SqliteSourceIdFunc);
    registry.register_slow_changing_scalar(SqliteCompileoptionUsedFunc);
    registry.register_slow_changing_scalar(SqliteCompileoptionGetFunc);

    // Connection-state stubs
    registry.register_scalar(ChangesFunc);
    registry.register_scalar(TotalChangesFunc);
    registry.register_scalar(LastInsertRowidFunc);

    // "if" is an alias for "iif" (3.48+)
    // Register same function under alternate name
    struct IfFunc;
    impl ScalarFunction for IfFunc {
        fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
            IifFunc.invoke(args)
        }

        fn num_args(&self) -> i32 {
            -1 // two or more args, mirroring iif
        }

        fn min_args(&self) -> i32 {
            2
        }

        fn max_args(&self) -> Option<i32> {
            None
        }

        fn name(&self) -> &str {
            "if"
        }
    }
    registry.register_scalar(IfFunc);

    // "substring" is an alias for "substr"
    struct SubstringFunc;
    impl ScalarFunction for SubstringFunc {
        fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
            SubstrFunc.invoke(args)
        }

        fn num_args(&self) -> i32 {
            -1
        }

        fn min_args(&self) -> i32 {
            2
        }

        fn max_args(&self) -> Option<i32> {
            Some(3)
        }

        fn name(&self) -> &str {
            "substring"
        }
    }
    registry.register_scalar(SubstringFunc);

    // "printf" is an alias for "format".
    struct PrintfFunc;
    impl ScalarFunction for PrintfFunc {
        fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
            FormatFunc.invoke(args)
        }

        fn num_args(&self) -> i32 {
            -1
        }

        fn name(&self) -> &str {
            "printf"
        }
    }
    registry.register_scalar(FormatFunc);
    registry.register_scalar(PrintfFunc);

    // §13.2 Math functions (acos, asin, atan, ceil, floor, log, pow, sqrt, etc.)
    register_math_builtins(registry);

    // §13.3 Date/time functions (date, time, datetime, julianday, unixepoch, strftime, timediff)
    register_datetime_builtins(registry);

    // §13.4 Aggregate functions (avg, count, group_concat, max, min, sum, total, etc.)
    register_aggregate_builtins(registry);
}

// ── format(FORMAT, ...) / printf(FORMAT, ...) ───────────────────────────

pub struct FormatFunc;

impl ScalarFunction for FormatFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.is_empty() || args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        let format_bytes = args[0].text_bytes();
        let fmt = text_bytes_until_nul(&format_bytes);
        // Since SQLite 3.54 printf() hands its accumulator to
        // `sqlite3_result_str`, which returns empty TEXT for an empty result, so
        // an empty format (or one whose first byte is NUL) yields '' like any
        // format that renders nothing; only a NULL format or no arguments is
        // NULL. Through 3.53 those were NULL (bd-13ivh).
        let mut values = PrintfValues { values: &args[1..] };
        let Some(result) = sqlite_printf(fmt, &mut values) else {
            // A result that would reach SQLITE_MAX_LENGTH is SQLITE_TOOBIG: an
            // error since 3.54 (`sqlite3_result_str`), NULL through 3.53
            // (bd-mcgdb). The width/precision folds that decide it are unchanged.
            return Err(FrankenError::TooBig);
        };
        Ok(text_from_bytes(result))
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn name(&self) -> &str {
        "format"
    }
}

/// SQLite's maximum result length for the printf()/format() SQL functions
/// (SQLITE_MAX_LENGTH default). A field whose width, or integer/char precision,
/// would grow the result to this many bytes makes printf() fail with
/// SQLITE_TOOBIG, as C SQLite 3.54 does (3.53 and earlier returned NULL,
/// bd-mcgdb).
const PRINTF_MAX_LENGTH: usize = 1_000_000_000;
/// C SQLite caps the fractional/significant digit count of a float conversion
/// (%f/%e/%g) at this many digits rather than erroring (bd-mcgdb).
const PRINTF_FLOAT_PRECISION_CAP: usize = 100_000_000;

/// The C type of an integer argument of SQLite's `printf`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrintfInteger {
    /// `int`, also of a `*` width or precision.
    Int,
    /// `unsigned int`
    Unsigned,
    /// `long`, by the modifier `l`.
    Long,
    /// `unsigned long`
    UnsignedLong,
    /// 64 bits, by the modifier `ll`.
    LongLong,
    /// An address, for `%p`.
    Pointer,
}

/// How much of a text argument of SQLite's `printf` its precision admits. The
/// memory behind it need not be readable, nor hold a NUL, beyond that.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrintfTextLimit {
    /// All of it, up to the NUL.
    Whole,
    Bytes(usize),
    /// UTF-8 characters, by the flag `!`.
    Characters(usize),
}

/// Whoever calls SQLite's `printf`: the conversions take their arguments from
/// it, one after the other. SQL passes values, C a `va_list`.
pub trait PrintfCaller {
    fn integer(&mut self, kind: PrintfInteger) -> i64;

    fn float(&mut self) -> f64;

    /// The next text, `None` for NULL or a missing argument. `handed_over` says
    /// that the conversion was `%z`, with which C gives its string away.
    fn text(&mut self, limit: PrintfTextLimit, handed_over: bool) -> Option<Cow<'_, [u8]>>;

    /// The bytes that one `%c` writes.
    fn character(&mut self) -> Cow<'_, [u8]>;

    /// `%n`: the result is `length` bytes long so far.
    fn length_so_far(&mut self, _length: usize) {}

    /// Whether a conversion may use that much memory of its own. The result
    /// ends before one that may not.
    fn has_room(&mut self, _bytes: usize) -> bool {
        true
    }
}

/// The arguments of the SQL functions `format()` and `printf()`.
struct PrintfValues<'a> {
    values: &'a [SqliteValue],
}

impl<'a> PrintfValues<'a> {
    fn next(&mut self) -> Option<&'a SqliteValue> {
        let (first, rest) = self.values.split_first()?;
        self.values = rest;
        Some(first)
    }
}

impl PrintfCaller for PrintfValues<'_> {
    fn integer(&mut self, _kind: PrintfInteger) -> i64 {
        self.next().map_or(0, SqliteValue::to_integer)
    }

    fn float(&mut self) -> f64 {
        self.next().map_or(0.0, SqliteValue::to_float)
    }

    fn text(&mut self, _limit: PrintfTextLimit, _handed_over: bool) -> Option<Cow<'_, [u8]>> {
        self.next()
            .filter(|value| !value.is_null())
            .map(SqliteValue::text_bytes)
    }

    /// `%c` takes the first text character (65 becomes '6'), keeping malformed
    /// bytes. Its UTF-8 buffer holds at most four bytes; empty and NULL
    /// arguments emit a NUL byte, not empty text.
    fn character(&mut self) -> Cow<'_, [u8]> {
        let bytes = self
            .next()
            .map_or(Cow::Borrowed(&b""[..]), SqliteValue::text_bytes);
        let Some(&first) = bytes.first() else {
            return Cow::Borrowed(b"\0");
        };
        let mut end = 1;
        if first >= 0xC0 {
            while end < bytes.len().min(4) && bytes[end] & 0xC0 == 0x80 {
                end += 1;
            }
        }
        match bytes {
            Cow::Borrowed(bytes) => Cow::Borrowed(&bytes[..end]),
            Cow::Owned(mut bytes) => {
                bytes.truncate(end);
                Cow::Owned(bytes)
            }
        }
    }
}

/// SQLite's `printf`, for SQL and for C.
/// Supports: %d, %f, %e, %g, %s, %q, %Q, %w, %j, %J, %%, %n.
///
/// Returns `None` when the formatted result would reach `PRINTF_MAX_LENGTH`
/// bytes; the caller reports that as SQLITE_TOOBIG (bd-mcgdb).
pub fn sqlite_printf(fmt: &[u8], caller: &mut impl PrintfCaller) -> Option<Vec<u8>> {
    // Every conversion but %f, %e and %g writes into a buffer of this size
    // first, or into memory of its own.
    const BUFFER_SIZE: usize = 70;

    // SQLite TEXT need not be valid UTF-8. Both the format and the output are
    // byte sequences; parsing ASCII directives must not decode literal bytes.
    let mut result = Vec::new();
    let chars = fmt;
    let mut i = 0;

    while i < chars.len() {
        if chars[i] != b'%' {
            result.push(chars[i]);
            i += 1;
            continue;
        }
        i += 1;
        if i >= chars.len() {
            // A trailing bare `%` at the end of the format string stays literal
            // in stock SQLite: printf('abc%') == 'abc%', printf('%') == '%'
            // (bd-printf-incomplete-conversion-edge).
            result.push(b'%');
            break;
        }

        // Parse flags
        let mut left_align = false;
        let mut show_sign = false;
        let mut space_sign = false;
        let mut zero_pad = false;
        let mut alt_form = false;
        let mut alt_form2 = false;
        let mut comma_group = false;
        loop {
            if i >= chars.len() {
                break;
            }
            match chars[i] {
                b'-' => left_align = true,
                b'+' => {
                    show_sign = true;
                    space_sign = false;
                }
                b' ' => {
                    show_sign = false;
                    space_sign = true;
                }
                b'0' => zero_pad = true,
                b'#' => alt_form = true,
                // Alternate-form-2 counts string width/precision in UTF-8
                // characters and selects the extended float representation.
                b'!' => alt_form2 = true,
                // SQLite's comma flag: group the integer digits into
                // thousands separated by commas. Applies to the decimal
                // conversions %d/%i/%u and the integer part of %f; it is
                // accepted-but-inert for %e/%g/%x/%o (matches C SQLite).
                b',' => comma_group = true,
                _ => break,
            }
            i += 1;
        }

        // Parse width: a literal number, or `*` to take the width from the next
        // argument (bd-jvnwt). A negative dynamic width means left-justify with
        // its absolute value, matching C printf.
        let width: usize;
        if i < chars.len() && chars[i] == b'*' {
            i += 1;
            let w = caller.integer(PrintfInteger::Int);
            // bd-printf-dynamic-width-i32-3fpd4: C SQLite reads a `*` width as
            // `va_arg(int)` — it CASTS the i64 to i32 first, then a negative value
            // means left-justify with its magnitude, with INT_MIN (no positive
            // counterpart) collapsing to 0. No 1e8 pre-clamp: a width that reaches
            // PRINTF_MAX_LENGTH is refused by the guard at the conversion, exactly
            // like the literal `%2147483648d`/`%1000000000d` fold (bd-mcgdb).
            let w32 = w as i32;
            if w32 < 0 {
                left_align = true;
                width = if w32 >= -2_147_483_647 {
                    (-w32) as usize
                } else {
                    0
                };
            } else {
                width = w32 as usize;
            }
        } else {
            // bd-mcgdb: match C SQLite's field-width parse exactly — accumulate the
            // digit run with 32-bit wrapping, then take the low 31 bits. So
            // %2147483648d -> width 0 (0x80000000 & 0x7fffffff), %3000000000d ->
            // 852516352, %4294967295d -> 2147483647. A width that reaches
            // PRINTF_MAX_LENGTH later makes the whole call SQLITE_TOOBIG.
            width = parse_printf_field(chars, &mut i);
        }

        // Parse precision: a literal number, or `*` to take the precision from
        // the next argument (like width above). A negative dynamic precision
        // means "no precision", matching C printf.
        let mut precision = None;
        if i < chars.len() && chars[i] == b'.' {
            i += 1;
            if i < chars.len() && chars[i] == b'*' {
                i += 1;
                let p = caller.integer(PrintfInteger::Int);
                // bd-9zzr0 L1 / bd-77dkj: SQLite takes the ABSOLUTE value of a
                // negative dynamic precision (unlike C's "no precision") —
                // printf('%.*d', -3, 42) == printf('%.3d', 42) == '042'. Stock
                // first CASTS the precision arg to i32, so a huge i64 like
                // -4294967293 becomes i32 3 ('042'), NOT a 100M-digit zero-pad
                // blowup; and INT32_MIN (no positive counterpart) escapes to
                // "no precision".
                let p32 = p as i32;
                precision = if p32 == i32::MIN {
                    None
                } else {
                    // bd-printf-dynamic-width-i32-3fpd4: no 1e8 pre-clamp — the
                    // per-spec guard refuses an integer/char conversion past
                    // PRINTF_MAX_LENGTH and caps a float conversion, exactly like a
                    // literal precision (bd-mcgdb).
                    Some(usize::try_from(p32.unsigned_abs()).unwrap_or(usize::MAX))
                };
            } else {
                // bd-mcgdb: same 32-bit-wrapping-then-low-31-bits fold as width.
                // Integer/char conversions refuse the result past PRINTF_MAX_LENGTH;
                // float conversions clamp instead (handled below at the spec).
                precision = Some(parse_printf_field(chars, &mut i));
            }
        }

        // Length modifier: stock accepts `l` or `ll` before the conversion
        // (printf.c `case 'l'`). It only selects the width of a C argument; SQL
        // arguments are already 64-bit, so `%lld` formats exactly like `%d`.
        let mut signed_kind = PrintfInteger::Int;
        let mut unsigned_kind = PrintfInteger::Unsigned;
        if i < chars.len() && chars[i] == b'l' {
            i += 1;
            signed_kind = PrintfInteger::Long;
            unsigned_kind = PrintfInteger::UnsignedLong;
            if i < chars.len() && chars[i] == b'l' {
                i += 1;
                signed_kind = PrintfInteger::LongLong;
                unsigned_kind = PrintfInteger::LongLong;
            }
        }
        let text_limit = match precision {
            None => PrintfTextLimit::Whole,
            Some(precision) if alt_form2 => PrintfTextLimit::Characters(precision),
            Some(precision) => PrintfTextLimit::Bytes(precision),
        };

        if i >= chars.len() {
            // A `%` that consumed flags/width/precision but then hit EOF with no
            // conversion char (printf('%5'), printf('%-'), printf('%.3'), ...) is
            // an incomplete conversion. Stock SQLite STOPS here and returns the
            // output accumulated SO FAR — printf('x%5') == 'x', printf('ab%d%5', 0)
            // == 'ab0', printf(' %5') == ' ' — it does NOT NULL the whole call.
            // With nothing accumulated (printf('%5'), printf('%-')) the result is
            // empty TEXT since 3.54, like any empty result; through 3.53 an empty
            // StrAccum finished as NULL (bd-printf-incomplete-conversion-edge).
            break;
        }

        let spec = char::from(chars[i]);
        i += 1;

        // bd-mcgdb: enforce SQLite's SQLITE_MAX_LENGTH before materializing.
        // A field padded to >= 1e9 bytes (any conversion), or an integer/char
        // conversion whose precision demands >= 1e9 digits/repeats, makes
        // printf() return NULL. Float conversions instead cap their digit count
        // (C SQLite's dtoa limit) and never NULL on precision alone. Detecting
        // this here — before format_integer/pad_string build the padding —
        // avoids allocating the ~GB string just to discard it.
        if width >= PRINTF_MAX_LENGTH {
            return None;
        }
        match spec {
            'f' | 'e' | 'E' | 'g' | 'G' => {
                if let Some(p) = precision.as_mut() {
                    *p = (*p).min(PRINTF_FLOAT_PRECISION_CAP);
                }
            }
            'd' | 'i' | 'u' | 'x' | 'X' | 'o' | 'c' | 'p' | 'r'
                if precision.is_some_and(|p| p >= PRINTF_MAX_LENGTH) =>
            {
                return None;
            }
            _ => {}
        }
        // The memory that an integer takes beside the buffer: none, unless its
        // precision or its field of zeros asks for many digits.
        let digit_memory = |has_sign: bool, commas: bool| {
            let zeros = if zero_pad {
                width.saturating_sub(usize::from(has_sign))
            } else {
                0
            };
            let digits = precision.unwrap_or(0).max(zeros);
            if digits < BUFFER_SIZE - 10 - BUFFER_SIZE / 3 {
                0
            } else {
                digits + 10 + if commas { digits / 3 } else { 0 }
            }
        };

        match spec {
            // A literal `%` honors the field width like any other conversion
            // (space-padded, right/left-justified): `%5%` -> "    %", `%-5%` ->
            // "%    ". The `0` flag pads with spaces (`%` is not numeric), so
            // pad_string is correct (bd-g27fn).
            '%' => result.extend_from_slice(pad_string("%", width, left_align).as_bytes()),
            // Nothing in SQL; C has the length stored.
            'n' => caller.length_so_far(result.len()),
            'd' | 'i' => {
                let val = caller.integer(signed_kind);
                let has_sign = val < 0 || show_sign || space_sign;
                if !caller.has_room(digit_memory(has_sign, comma_group)) {
                    break;
                }
                let formatted = format_integer(
                    val,
                    width,
                    left_align,
                    show_sign,
                    space_sign,
                    zero_pad,
                    comma_group,
                    precision,
                );
                result.extend_from_slice(formatted.as_bytes());
            }
            'u' => {
                // Unsigned decimal (bd-jvnwt): reinterpret the i64 bit pattern as
                // u64, matching C/SQLite %u.
                let val = caller.integer(unsigned_kind);
                if !caller.has_room(digit_memory(false, comma_group)) {
                    break;
                }
                #[allow(clippy::cast_sign_loss)]
                let digits = apply_int_precision(&(val as u64).to_string(), precision);
                let padded = if comma_group {
                    // Zero-pad the raw digits to the field width before grouping,
                    // so the padding zeros participate in comma grouping.
                    let base = if zero_pad && width > digits.len() {
                        format!("{}{}", "0".repeat(width - digits.len()), digits)
                    } else {
                        digits
                    };
                    let grouped = group_thousands(&base);
                    if zero_pad {
                        grouped
                    } else {
                        pad_string(&grouped, width, left_align)
                    }
                } else if zero_pad && width > digits.len() {
                    format!("{}{}", "0".repeat(width - digits.len()), digits)
                } else {
                    pad_string(&digits, width, left_align)
                };
                result.extend_from_slice(padded.as_bytes());
            }
            'f' => {
                let val = caller.float();
                // C SQLite normalizes signed zero for %f/%e/%g: -0.0 renders as
                // 0 (no minus), and any sign flag then applies to +0.0
                // (bd-gh-printf-negative-zero-era4w). `-0.0 == 0.0` is true.
                let val = if val == 0.0 { 0.0 } else { val };
                let formatted = if let Some(s) =
                    nonfinite_float_str(val, width, left_align, show_sign, space_sign, zero_pad)
                {
                    s
                } else {
                    // Build the unsigned magnitude, honoring precision. Alt-form-2
                    // (`!`) applies the requested precision FIRST and then strips
                    // trailing fractional zeros (keeping >=1 digit, forcing ".0"
                    // when precision is 0) — matches C SQLite, e.g. '%!5.2f' 3.14159
                    // -> "3.14", '%!.3f' 1.5 -> "1.5", '%!f' 0.1 -> "0.1".
                    let prec = precision.unwrap_or(6);
                    let (digits, exp) = if val.is_infinite() {
                        (vec![b'9'], 999)
                    } else {
                        sqlite_float_printf_digits(
                            val,
                            SqliteFloatRounding::Fractional(prec),
                            alt_form2,
                        )
                    };
                    let mut mag = altform2_render_fixed(&digits, exp, prec);
                    if !alt_form2 {
                        mag = pad_fixed_fraction(mag, prec, alt_form);
                    }
                    if comma_group {
                        mag = group_float_integer_part(&mag);
                    }
                    let suppress_minus = alt_form
                        && !show_sign
                        && !space_sign
                        && mag.bytes().all(|byte| matches!(byte, b'0' | b'.'));
                    let body = if val.is_sign_negative() && !suppress_minus {
                        format!("-{mag}")
                    } else {
                        mag
                    };
                    finish_float_padding(&body, width, left_align, show_sign, space_sign, zero_pad)
                };
                result.extend_from_slice(formatted.as_bytes());
            }
            'e' | 'E' => {
                let val = caller.float();
                // Normalize signed zero (bd-gh-printf-negative-zero-era4w).
                let val = if val == 0.0 { 0.0 } else { val };
                let prec = precision.unwrap_or(6);
                if let Some(s) =
                    nonfinite_float_str(val, width, left_align, show_sign, space_sign, zero_pad)
                {
                    result.extend_from_slice(s.as_bytes());
                } else {
                    let (digits, exp) = if val.is_infinite() {
                        (vec![b'9'], 999)
                    } else {
                        sqlite_float_printf_digits(
                            val,
                            SqliteFloatRounding::Significant(prec + 1),
                            alt_form2,
                        )
                    };
                    let mut formatted = render_exponential(
                        &digits,
                        exp,
                        spec == 'E',
                        (!alt_form2).then_some(prec),
                        alt_form,
                    );
                    if val.is_sign_negative() {
                        formatted = format!("-{formatted}");
                    }
                    result.extend_from_slice(
                        finish_float_padding(
                            &formatted, width, left_align, show_sign, space_sign, zero_pad,
                        )
                        .as_bytes(),
                    );
                }
            }
            'g' | 'G' => {
                let val = caller.float();
                // Normalize signed zero, incl. the alt-form path that bypasses
                // format_float_g (bd-gh-printf-negative-zero-era4w).
                let val = if val == 0.0 { 0.0 } else { val };
                let prec = precision.unwrap_or(6);
                let sig = prec.max(1);
                if let Some(s) =
                    nonfinite_float_str(val, width, left_align, show_sign, space_sign, zero_pad)
                {
                    result.extend_from_slice(s.as_bytes());
                } else {
                    let (digits, exp) = if val.is_infinite() {
                        (vec![b'9'], 999)
                    } else {
                        sqlite_float_printf_digits(
                            val,
                            SqliteFloatRounding::Significant(sig),
                            alt_form2,
                        )
                    };
                    let last_place = i32::try_from(sig - 1).unwrap_or(i32::MAX);
                    let mut alt = if exp < -4 || exp > last_place {
                        let fraction = if alt_form {
                            Some(sig - 1)
                        } else {
                            (!alt_form2).then_some(digits.len() - 1)
                        };
                        render_exponential(&digits, exp, spec == 'G', fraction, alt_form)
                    } else {
                        let fraction = (last_place - exp).unsigned_abs() as usize;
                        let mut magnitude = altform2_render_fixed(&digits, exp, fraction);
                        if alt_form {
                            magnitude = pad_fixed_fraction(magnitude, fraction, true);
                        } else if !alt_form2 && magnitude.ends_with(".0") {
                            magnitude.truncate(magnitude.len() - 2);
                        }
                        if comma_group {
                            magnitude = group_float_integer_part(&magnitude);
                        }
                        magnitude
                    };
                    if val.is_sign_negative() {
                        alt = format!("-{alt}");
                    }
                    result.extend_from_slice(
                        finish_float_padding(
                            &alt, width, left_align, show_sign, space_sign, zero_pad,
                        )
                        .as_bytes(),
                    );
                }
            }
            's' | 'z' => {
                let bytes = caller
                    .text(text_limit, spec == 'z')
                    .unwrap_or(Cow::Borrowed(b""));
                let truncated = printf_text_prefix(&bytes, precision, alt_form2);
                if !append_printf_text(&mut result, truncated, width, left_align, alt_form2) {
                    return None;
                }
            }
            'q' | 'Q' | 'w' => {
                // Precision applies before escaping, including to the NULL
                // placeholders. Only a non-NULL %Q argument gets outer quotes.
                let argument = caller.text(text_limit, false);
                let is_null = argument.is_none();
                let bytes = argument.unwrap_or(if spec == 'Q' {
                    Cow::Borrowed(b"NULL")
                } else {
                    Cow::Borrowed(b"(NULL)")
                });
                let truncated = printf_text_prefix(&bytes, precision, alt_form2);
                let surround = spec == 'Q' && !is_null;
                let escape_controls = alt_form
                    && (spec == 'q'
                        || (surround && truncated.iter().any(|&byte| matches!(byte, 1..=31))));
                let quote = if spec == 'w' { b'"' } else { b'\'' };
                let rendered = quote_sql_bytes(truncated, quote, surround, escape_controls)?;
                let memory = rendered.len() + if surround && !escape_controls { 1 } else { 3 };
                if memory > BUFFER_SIZE && !caller.has_room(memory) {
                    break;
                }
                if !append_printf_text(&mut result, &rendered, width, left_align, alt_form2) {
                    return None;
                }
            }
            // SQLite 3.54 %J / %j: the argument's text as a JSON string literal,
            // with surrounding double quotes for %J and without for %j. A NULL
            // or missing argument is `null` for %J and nothing for %j.
            // Precision limits the input bytes (code points with `!`) before
            // escaping, and width pads the rendered literal; other flags are
            // ignored (printf.c etESCAPE_J).
            'j' | 'J' => {
                let mut rendered = Vec::new();
                match caller.text(text_limit, false) {
                    Some(bytes) => {
                        let truncated = printf_text_prefix(&bytes, precision, alt_form2);
                        if spec == 'J' {
                            rendered.push(b'"');
                        }
                        push_json_string_bytes(&mut rendered, truncated);
                        if spec == 'J' {
                            rendered.push(b'"');
                        }
                    }
                    None if spec == 'J' => rendered.extend_from_slice(b"null"),
                    None => {}
                }
                if !append_printf_text(&mut result, &rendered, width, left_align, alt_form2) {
                    return None;
                }
            }
            // %p (pointer) renders identically to %X in SQLite's SQL printf:
            // uppercase hex of the value's u64 bit pattern (255 -> "FF", -1 ->
            // "FFFFFFFFFFFFFFFF", non-integers coerced via to_integer).
            'x' | 'X' | 'p' => {
                let val = caller.integer(if spec == 'p' {
                    PrintfInteger::Pointer
                } else {
                    unsigned_kind
                });
                if !caller.has_room(digit_memory(false, false)) {
                    break;
                }
                #[allow(clippy::cast_sign_loss)]
                let digits = apply_int_precision(
                    &if spec == 'x' {
                        format!("{:x}", val as u64)
                    } else {
                        format!("{:X}", val as u64)
                    },
                    precision,
                );
                // Alternate form (`#`) prefixes a nonzero value with 0x / 0X.
                // Only `%X` uses the uppercase `0X`; `%x` and `%p` (which emits
                // uppercase hex DIGITS but a lowercase pointer prefix, matching
                // stock: `printf('%#p',255)` == '0xFF') use lowercase `0x`.
                let prefix = if alt_form && val != 0 {
                    if spec == 'X' { "0X" } else { "0x" }
                } else {
                    ""
                };
                // SQLite's printf zero-pads whenever the `0` flag is present,
                // even alongside `-` (it does NOT let `-` override `0` the way C
                // does). The digits are zero-padded to `width`; the prefix sits
                // outside that pad.
                let padded = if zero_pad && width > digits.len() {
                    let pad = "0".repeat(width - digits.len());
                    format!("{prefix}{pad}{digits}")
                } else {
                    pad_string(&format!("{prefix}{digits}"), width, left_align)
                };
                result.extend_from_slice(padded.as_bytes());
            }
            'o' => {
                let val = caller.integer(unsigned_kind);
                if !caller.has_room(digit_memory(false, false)) {
                    break;
                }
                #[allow(clippy::cast_sign_loss)]
                let digits = apply_int_precision(&format!("{:o}", val as u64), precision);
                // Alternate form (`#`) prefixes a nonzero value with a leading 0.
                let prefix = if alt_form && val != 0 { "0" } else { "" };
                // As with %x, SQLite zero-pads whenever the `0` flag is present
                // (even with `-`).
                let padded = if zero_pad && width > digits.len() {
                    let pad = "0".repeat(width - digits.len());
                    format!("{prefix}{pad}{digits}")
                } else {
                    pad_string(&format!("{prefix}{digits}"), width, left_align)
                };
                result.extend_from_slice(padded.as_bytes());
            }
            'c' => {
                let character = caller.character();
                let character = character.as_ref();
                let repeats = precision.unwrap_or(1).max(1);
                let mut final_width = width.saturating_sub(repeats - 1);
                let leading_pad = if repeats > 1 && !left_align && final_width > 1 {
                    let pad = final_width - 1;
                    final_width = 0;
                    pad
                } else {
                    0
                };
                let final_pad = final_width.saturating_sub(printf_text_width(character, true));
                let output_len = character
                    .len()
                    .checked_mul(repeats)
                    .and_then(|len| len.checked_add(leading_pad))
                    .and_then(|len| len.checked_add(final_pad))
                    .and_then(|len| len.checked_add(result.len()));
                if output_len.is_none_or(|len| len >= PRINTF_MAX_LENGTH) {
                    return None;
                }
                // Stock emits the repeated prefix before padding the final
                // character. That order matters for lone continuation bytes.
                result.resize(result.len() + leading_pad, b' ');
                for _ in 1..repeats {
                    result.extend_from_slice(character);
                }
                if !append_printf_text(&mut result, character, final_width, left_align, true) {
                    return None;
                }
            }
            'r' => {
                // SQLite's %r ordinal: format the integer with its sign, then
                // append the English ordinal suffix (st/nd/rd/th) derived from
                // the ABSOLUTE value's last digits, with the 11/12/13 -> "th"
                // exception. A non-integer arg coerces via to_integer first
                // (255->'255th', -1->'-1st', 3.5->'3rd', 'x'->'0th', NULL->'0th').
                // Precision and the `0` flag count the suffix among the digits:
                // '%05r' of 1 is '001st'.
                let val = caller.integer(signed_kind);
                let sign = if val < 0 {
                    "-"
                } else if show_sign {
                    "+"
                } else if space_sign {
                    " "
                } else {
                    ""
                };
                if !caller.has_room(digit_memory(!sign.is_empty(), false)) {
                    break;
                }
                let abs = val.unsigned_abs();
                let suffix = match (abs % 10, abs % 100) {
                    (1, r) if r != 11 => "st",
                    (2, r) if r != 12 => "nd",
                    (3, r) if r != 13 => "rd",
                    _ => "th",
                };
                let mut digits = apply_int_precision(&format!("{abs}{suffix}"), precision);
                if zero_pad {
                    digits = apply_int_precision(&digits, width.checked_sub(sign.len()));
                }
                let body = format!("{sign}{digits}");
                result.extend_from_slice(pad_string(&body, width, left_align).as_bytes());
            }
            _ => {
                // Unsupported/unknown conversion specifier (e.g. `%a` hex-float,
                // or a positional `%2$s` whose `$` lands here after `2` is parsed
                // as the field width): stock's sqlite3_str_vappendf stops at it
                // and keeps the text accumulated so far (printf('x%a', 1) == 'x'),
                // never emitting the raw `%<spec>`. Like an incomplete conversion,
                // an empty accumulation is empty TEXT since 3.54 (NULL through
                // 3.53). The supported set above is exactly SQLite's documented
                // conversions (% n d i u f e E g G s z q Q w x X o c, and j J
                // since 3.54).
                // bd-printf-unsupported-spec-null.
                break;
            }
        }
        // Suppress unused warnings
        let _ = (left_align, show_sign, space_sign, zero_pad);

        // bd-mcgdb: catch cumulative overflow across multiple fields (each field
        // is individually bounded < PRINTF_MAX_LENGTH by the guards above).
        if result.len() >= PRINTF_MAX_LENGTH {
            return None;
        }
    }
    Some(result)
}

/// Parse a printf width/precision digit run the way C SQLite does: accumulate
/// with 32-bit wrapping arithmetic, then mask off the sign bit so the effective
/// value is the low 31 bits. Reproduces SQLite's behavior at and beyond the
/// INT_MAX boundary — e.g. "2147483648" -> 0, "3000000000" -> 852516352,
/// "4294967295" -> 2147483647 (bd-mcgdb). Advances `*i` past the digits.
fn parse_printf_field(chars: &[u8], i: &mut usize) -> usize {
    let mut acc: u32 = 0;
    while *i < chars.len() && chars[*i].is_ascii_digit() {
        acc = acc
            .wrapping_mul(10)
            .wrapping_add(u32::from(chars[*i] - b'0'));
        *i += 1;
    }
    (acc & 0x7FFF_FFFF) as usize
}

fn text_bytes_until_nul(bytes: &[u8]) -> &[u8] {
    &bytes[..bytes
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(bytes.len())]
}

/// Ordinary precision counts bytes, including partial UTF-8 characters. The
/// `!` flag uses SQLite's permissive character boundaries: a lead >= 0xC0
/// consumes all following continuation bytes, even for malformed sequences.
fn printf_text_prefix(bytes: &[u8], precision: Option<usize>, characters: bool) -> &[u8] {
    let bytes = text_bytes_until_nul(bytes);
    let Some(precision) = precision else {
        return bytes;
    };
    if !characters {
        return &bytes[..bytes.len().min(precision)];
    }
    let mut end = 0;
    for _ in 0..precision {
        if end == bytes.len() {
            break;
        }
        let first = bytes[end];
        end += 1;
        if first >= 0xC0 {
            while end < bytes.len() && bytes[end] & 0xC0 == 0x80 {
                end += 1;
            }
        }
    }
    &bytes[..end]
}

/// Append `bytes` escaped for the inside of a JSON string literal, as
/// SQLite's printf %j/%J does: `"` and `\` get a backslash, the control bytes
/// with short escapes use them (`\b \t \n \f \r`), the remaining bytes below
/// 0x20 become `\u00xx` with lowercase hex, and every other byte, `/` and
/// non-ASCII included, is copied as is.
fn push_json_string_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &byte in bytes {
        match byte {
            b'"' | b'\\' => out.extend_from_slice(&[b'\\', byte]),
            0x08 => out.extend_from_slice(b"\\b"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            0x0C => out.extend_from_slice(b"\\f"),
            b'\r' => out.extend_from_slice(b"\\r"),
            0x00..=0x1F => out.extend_from_slice(&[
                b'\\',
                b'u',
                b'0',
                b'0',
                HEX[usize::from(byte >> 4)],
                HEX[usize::from(byte & 0x0F)],
            ]),
            _ => out.push(byte),
        }
    }
}

fn printf_text_width(bytes: &[u8], characters: bool) -> usize {
    if characters {
        // SQLite corrects byte width by subtracting continuation bytes, even
        // when they occur without a lead byte.
        bytes.iter().filter(|&&byte| byte & 0xC0 != 0x80).count()
    } else {
        bytes.len()
    }
}

fn append_printf_text(
    out: &mut Vec<u8>,
    bytes: &[u8],
    width: usize,
    left_align: bool,
    characters: bool,
) -> bool {
    let pad = width.saturating_sub(printf_text_width(bytes, characters));
    let output_len = out
        .len()
        .checked_add(bytes.len())
        .and_then(|len| len.checked_add(pad));
    if output_len.is_none_or(|len| len >= PRINTF_MAX_LENGTH) {
        return false;
    }
    if !left_align {
        out.resize(out.len() + pad, b' ');
    }
    out.extend_from_slice(bytes);
    if left_align {
        out.resize(out.len() + pad, b' ');
    }
    true
}

// A printf integer conversion carries several independent, non-groupable flags
// (justification, sign mode, zero-pad, comma grouping) plus width and precision;
// bundling them behind a struct would only add indirection for a single caller.
#[allow(clippy::too_many_arguments)]
fn format_integer(
    val: i64,
    width: usize,
    left_align: bool,
    show_sign: bool,
    space_sign: bool,
    zero_pad: bool,
    comma_group: bool,
    precision: Option<usize>,
) -> String {
    let sign = if val < 0 {
        "-".to_owned()
    } else if show_sign {
        "+".to_owned()
    } else if space_sign {
        " ".to_owned()
    } else {
        String::new()
    };
    let digits = apply_int_precision(&format!("{}", val.unsigned_abs()), precision);
    if comma_group {
        // SQLite zero-pads the raw digits up to the field width BEFORE inserting
        // the grouping commas, so the padding zeros are themselves grouped
        // (e.g. '%,08d' 1234 -> "00,001,234"). Space padding, by contrast, is
        // applied to the already-grouped value ('%,10d' 1234567 -> " 1,234,567").
        let padded_digits = if zero_pad && width > sign.len() + digits.len() {
            format!("{}{digits}", "0".repeat(width - sign.len() - digits.len()))
        } else {
            digits
        };
        let body = format!("{sign}{}", group_thousands(&padded_digits));
        if zero_pad || body.len() >= width {
            return body;
        }
        let pad = width - body.len();
        return if left_align {
            format!("{body}{}", " ".repeat(pad))
        } else {
            format!("{}{body}", " ".repeat(pad))
        };
    }
    let body = format!("{sign}{digits}");
    if body.len() >= width {
        return body;
    }
    let pad = width - body.len();
    // bd-9zzr0 M10: SQLite's `0` flag WINS over `-` for integer conversions
    // (unlike C, where `-` disables `0`): printf('%-05d', 42) == '00042',
    // matching the %u/%x/%o paths. So zero-pad is checked before left-align.
    if zero_pad {
        format!("{sign}{}{digits}", "0".repeat(pad))
    } else if left_align {
        format!("{body}{}", " ".repeat(pad))
    } else {
        format!("{}{body}", " ".repeat(pad))
    }
}

/// Insert a comma every three digits, counting from the right, into a string of
/// ASCII digits — SQLite's printf `,` grouping flag. Input with fewer than four
/// digits (or any non-digit byte) is returned unchanged.
fn group_thousands(digits: &str) -> String {
    if digits.len() <= 3 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return digits.to_owned();
    }
    let lead = digits.len() % 3;
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    if lead > 0 {
        out.push_str(&digits[..lead]);
    }
    let mut idx = lead;
    while idx < digits.len() {
        if !out.is_empty() {
            out.push(',');
        }
        out.push_str(&digits[idx..idx + 3]);
        idx += 3;
    }
    out
}

/// Alternate-form-2 (`!`) trailing-zero trim for a `%f` magnitude string: strip
/// trailing fractional zeros but keep at least one digit after the decimal
/// point, and add a ".0" when there is no point at all (precision 0). Matches
/// C SQLite: "5.000000" -> "5.0", "1.500" -> "1.5", "6" -> "6.0", "3.14" -> "3.14".
fn altform2_trim_float(mag: &str) -> String {
    if mag.contains('.') {
        let trimmed = mag.trim_end_matches('0');
        if trimmed.ends_with('.') {
            format!("{trimmed}0")
        } else {
            trimmed.to_owned()
        }
    } else {
        format!("{mag}.0")
    }
}

/// Apply the `,` thousands grouping to the integer part of an unsigned `%f`
/// magnitude string, e.g. "1234.500000" -> "1,234.500000".
fn group_float_integer_part(mag: &str) -> String {
    if let Some(dot) = mag.find('.') {
        format!("{}{}", group_thousands(&mag[..dot]), &mag[dot..])
    } else {
        group_thousands(mag)
    }
}

/// Apply an integer conversion's precision (SQLite/C printf: precision is the
/// MINIMUM number of digits — left-pad with zeros to reach it). Applies to
/// %d/%i/%u/%x/%X/%o. `None` (no precision) leaves the digits untouched. SQLite
/// keeps a single "0" for `%.0d` of 0 (unlike C, which yields ""), which falls
/// out naturally because the "0" digit already satisfies precision 0.
fn apply_int_precision(digits: &str, precision: Option<usize>) -> String {
    match precision {
        Some(p) if digits.len() < p => {
            format!("{}{digits}", "0".repeat(p - digits.len()))
        }
        _ => digits.to_owned(),
    }
}

/// Render an unsigned mantissa and a signed exponent of at least two digits.
/// A missing precision keeps the decoded digits and forces a fractional digit.
fn render_exponential(
    digits: &[u8],
    exp: i32,
    upper: bool,
    precision: Option<usize>,
    force_decimal: bool,
) -> String {
    let e_char = if upper { 'E' } else { 'e' };
    let fraction = &digits[1..];
    let precision = precision.unwrap_or_else(|| fraction.len().max(1));
    let mut output = String::with_capacity(precision + 8);
    output.push(char::from(digits[0]));
    if precision > 0 || force_decimal {
        output.push('.');
        let written = fraction.len().min(precision);
        output.extend(fraction[..written].iter().map(|&b| char::from(b)));
        output.extend(std::iter::repeat_n('0', precision - written));
    }
    let sign = if exp < 0 { '-' } else { '+' };
    let _ = write!(output, "{e_char}{sign}{:02}", exp.unsigned_abs());
    output
}

/// Render alt-form-2 significant `digits` in fixed (`%f`/`%g`) form.
///
/// The first digit is at 10^`exp`; place the digits about the decimal point, keep
/// at most `max_frac` fractional slots, strip trailing zeros (forcing >= 1
/// fractional digit). `max_frac == usize::MAX` shows every significant digit
/// (`%g`). Unsigned — the caller prepends any `-`.
fn altform2_render_fixed(digits: &[u8], exp: i32, max_frac: usize) -> String {
    let n = digits.len();
    let mut out = String::new();
    if exp >= 0 {
        let int_len = usize::try_from(exp).unwrap_or(0) + 1;
        if int_len >= n {
            // All significant digits are integer digits; zero-fill to `int_len`.
            out.extend(digits.iter().map(|&b| char::from(b)));
            out.push_str(&"0".repeat(int_len - n));
        } else {
            out.extend(digits[..int_len].iter().map(|&b| char::from(b)));
            out.push('.');
            let frac = &digits[int_len..];
            let take = frac.len().min(max_frac);
            out.extend(frac[..take].iter().map(|&b| char::from(b)));
        }
    } else {
        out.push_str("0.");
        let lead_zeros = usize::try_from(-exp - 1).unwrap_or(0);
        let take_zeros = lead_zeros.min(max_frac);
        out.push_str(&"0".repeat(take_zeros));
        let remaining = max_frac.saturating_sub(take_zeros);
        let take = n.min(remaining);
        out.extend(digits[..take].iter().map(|&b| char::from(b)));
    }
    altform2_trim_float(&out)
}

/// `printf('%.<prec>f', val)` for a finite `val`, unsigned and unpadded, with
/// the digits the `%f` conversion above writes: at most 16 significant
/// digits, an exact binary tie such as `5.0625` rounded away from zero where
/// Rust's `{:.3}` rounds it to even.
pub(crate) fn format_sqlite_fixed(val: f64, prec: usize) -> String {
    let (digits, exp) =
        sqlite_float_printf_digits(val, SqliteFloatRounding::Fractional(prec), false);
    pad_fixed_fraction(altform2_render_fixed(&digits, exp, prec), prec, false)
}

fn pad_fixed_fraction(mut body: String, precision: usize, force_decimal: bool) -> String {
    let point = body.find('.').unwrap_or(body.len());
    if precision == 0 && !force_decimal {
        body.truncate(point);
        return body;
    }
    if point == body.len() {
        body.push('.');
    }
    let len = point + 1 + precision;
    body.truncate(len);
    body.extend(std::iter::repeat_n('0', len - body.len()));
    body
}

/// Zero padding renders NaN as `null` and sends infinities through the
/// numeric conversion with a synthetic decimal magnitude of 9e999.
fn nonfinite_float_str(
    val: f64,
    width: usize,
    left_align: bool,
    show_sign: bool,
    space_sign: bool,
    zero_pad: bool,
) -> Option<String> {
    let body = if val.is_nan() {
        if zero_pad { "null" } else { "NaN" }.to_owned()
    } else if val.is_infinite() && !zero_pad {
        let sign = if val < 0.0 {
            "-"
        } else if show_sign {
            "+"
        } else if space_sign {
            " "
        } else {
            ""
        };
        format!("{sign}Inf")
    } else {
        return None;
    };
    Some(pad_string(&body, width, left_align))
}

/// Apply printf sign flags and width padding to an already-formatted float
/// body (which may carry a leading `-`). Zero padding is inserted between the
/// sign and the digits, matching C printf.
fn finish_float_padding(
    body: &str,
    width: usize,
    left_align: bool,
    show_sign: bool,
    space_sign: bool,
    zero_pad: bool,
) -> String {
    let (sign, digits) = if let Some(rest) = body.strip_prefix('-') {
        ("-", rest)
    } else if show_sign {
        ("+", body)
    } else if space_sign {
        (" ", body)
    } else {
        ("", body)
    };
    let full_len = sign.len() + digits.len();
    if full_len >= width {
        return format!("{sign}{digits}");
    }
    let pad = width - full_len;
    if left_align {
        format!("{sign}{digits}{}", " ".repeat(pad))
    } else if zero_pad {
        format!("{sign}{}{digits}", "0".repeat(pad))
    } else {
        format!("{}{sign}{digits}", " ".repeat(pad))
    }
}

fn pad_string(s: &str, width: usize, left_align: bool) -> String {
    if s.len() >= width {
        return s.to_owned();
    }
    let pad = width - s.len();
    if left_align {
        format!("{s}{}", " ".repeat(pad))
    } else {
        format!("{}{s}", " ".repeat(pad))
    }
}

/// Normalize an exponent string to match C printf: explicit sign and
/// minimum two digits (e.g. `"1.23e6"` → `"1.23e+06"`).
fn normalize_exponent(s: &str) -> String {
    let (prefix, e_char, exp_part) = if let Some(pos) = s.find('e') {
        (&s[..pos], 'e', &s[pos + 1..])
    } else if let Some(pos) = s.find('E') {
        (&s[..pos], 'E', &s[pos + 1..])
    } else {
        return s.to_owned();
    };
    let (sign, digits) = if let Some(rest) = exp_part.strip_prefix('-') {
        ("-", rest)
    } else if let Some(rest) = exp_part.strip_prefix('+') {
        ("+", rest)
    } else {
        ("+", exp_part)
    };
    let padded = if digits.len() < 2 {
        format!("0{digits}")
    } else {
        digits.to_owned()
    };
    format!("{prefix}{e_char}{sign}{padded}")
}

/// A finite `f64` has at most 1074 fractional decimal digits (the smallest
/// positive subnormal, `2^-1074`). Formatting with this many guard digits
/// therefore reproduces the value's EXACT decimal expansion, so a trailing
/// "…5000…0" is a genuine binary half-tie rather than a rounding artifact.
const MAX_F64_FRACTIONAL_DIGITS: usize = 1074;

/// Increment a non-negative decimal magnitude given as ASCII digit bytes (may
/// contain a single `.`, never a sign) by one unit in its last place,
/// propagating carry and prepending `1` on overflow, e.g. `"2"` → `"3"`,
/// `"9"` → `"10"`, `"9.9"` → `"10.0"`.
fn increment_decimal_digits(digits: &mut Vec<u8>) {
    let mut carry = true;
    for b in digits.iter_mut().rev() {
        if *b == b'.' {
            continue;
        }
        if carry {
            if *b == b'9' {
                *b = b'0';
            } else {
                *b += 1;
                carry = false;
                break;
            }
        }
    }
    if carry {
        digits.insert(0, b'1');
    }
}

/// True iff the non-negative magnitude `mag` is an EXACT binary half-tie at
/// `prec` fractional digits — its exact decimal expansion has digit `prec + 1`
/// equal to `5` with only zeros afterward. Rust's `format!` rounds ties to
/// even while C SQLite rounds them away from zero, so ONLY exact ties diverge;
/// every other value is already correctly rounded by `format!`.
///
/// A real tie shows the "…5000" pattern at any guard length, so a cheap guard
/// is checked first; it is confirmed against the full exact expansion only to
/// reject near-ties whose long 9-/0-runs a short guard would round into a
/// spurious "…5000" (e.g. `0.15` is really `0.14999…`, not a tie).
fn is_exact_decimal_tie(mag: f64, prec: usize) -> bool {
    fn looks_like_tie(mag: f64, prec: usize, guard: usize) -> bool {
        let full = format!("{mag:.guard$}");
        let Some(dot) = full.find('.') else {
            return false;
        };
        let rd_idx = dot + 1 + prec;
        let bytes = full.as_bytes();
        rd_idx < bytes.len()
            && bytes[rd_idx] == b'5'
            && full[rd_idx + 1..].bytes().all(|b| b == b'0')
    }
    looks_like_tie(mag, prec, prec + 18)
        && looks_like_tie(mag, prec, prec + MAX_F64_FRACTIONAL_DIGITS)
}

/// Scientific-notation analogue of [`is_exact_decimal_tie`]: true iff the
/// mantissa of `mag` (normalized to `[1, 10)`) has an exact `5` with only
/// trailing zeros at fractional digit `prec + 1`.
fn is_exact_sci_tie(mag: f64, prec: usize) -> bool {
    fn looks_like_tie(mag: f64, prec: usize, guard: usize) -> bool {
        let s = format!("{mag:.guard$e}");
        let Some((mant, _)) = s.split_once('e') else {
            return false;
        };
        let Some(dot) = mant.find('.') else {
            return false;
        };
        let rd_idx = dot + 1 + prec;
        let bytes = mant.as_bytes();
        rd_idx < bytes.len()
            && bytes[rd_idx] == b'5'
            && mant[rd_idx + 1..].bytes().all(|b| b == b'0')
    }
    looks_like_tie(mag, prec, prec + 18)
        && looks_like_tie(mag, prec, prec + MAX_F64_FRACTIONAL_DIGITS)
}

/// Format a finite float in fixed notation with `prec` fractional digits,
/// rounding exact binary half-ties AWAY FROM ZERO (matching C SQLite's
/// `printf`/`round`) instead of Rust's round-half-to-even. Non-tie values are
/// left to `format!`, which already rounds them exactly as SQLite does; only a
/// confirmed exact tie is adjusted. A leading `-` is preserved for negatives.
fn format_fixed_round_half_away(val: f64, prec: usize) -> String {
    // An f64 carries at most ~767 significant fractional digits, and Rust's
    // `format!("{val:.prec$}")` rejects very large precisions outright
    // ("Formatting argument out of range", observed above ~5e4) — so a printf
    // like `%.100000f` panicked the process. C SQLite instead zero-fills a
    // float's fractional part past its significance (up to its own cap). Match
    // that without panicking: format at a bounded precision that still captures
    // every significant digit, then append '0' up to the requested `prec`.
    const MAX_FMT_PREC: usize = 1024;
    if prec > MAX_FMT_PREC {
        let mut s = format_fixed_round_half_away(val, MAX_FMT_PREC);
        s.extend(core::iter::repeat_n('0', prec - MAX_FMT_PREC));
        return s;
    }
    let base = format!("{val:.prec$}");
    let mag = val.abs();
    if !is_exact_decimal_tie(mag, prec) {
        return base;
    }
    // Exact tie: round the magnitude up (away from zero) by incrementing the
    // truncated digit string, then reattach the sign.
    let src = format!("{mag:.p$}", p = prec + 2);
    let dot = src.find('.').unwrap_or(src.len());
    let rd_idx = dot + 1 + prec;
    let mut digits = src.as_bytes()[..rd_idx].to_vec();
    if digits.last() == Some(&b'.') {
        digits.pop();
    }
    increment_decimal_digits(&mut digits);
    let Ok(body) = String::from_utf8(digits) else {
        return base;
    };
    if val.is_sign_negative() {
        format!("-{body}")
    } else {
        body
    }
}

/// Format a finite float in `%e`/`%E` scientific notation with `prec`
/// fractional mantissa digits, rounding an exact mantissa half-tie AWAY FROM
/// ZERO. A carry out of `[1, 10)` renormalizes the mantissa (e.g. `9.5` at
/// precision 0 → `1e+01`) and bumps the exponent. Returns an un-normalized
/// `d.ddde{exp}` string (sign included, exponent not zero-padded) that mirrors
/// Rust's `{:e}` output, so callers can post-process it with
/// `normalize_exponent`.
fn format_sci_round_half_away(val: f64, prec: usize) -> String {
    let base = format!("{val:.prec$e}");
    let mag = val.abs();
    if mag == 0.0 || !is_exact_sci_tie(mag, prec) {
        return base;
    }
    let src = format!("{mag:.p$e}", p = prec + 2);
    let Some((mant, exp_str)) = src.split_once('e') else {
        return base;
    };
    let mut exp: i64 = exp_str.parse().unwrap_or(0);
    let dot = mant.find('.').unwrap_or(mant.len());
    let rd_idx = dot + 1 + prec;
    let mut digits = mant.as_bytes()[..rd_idx].to_vec();
    if digits.last() == Some(&b'.') {
        digits.pop();
    }
    increment_decimal_digits(&mut digits);
    let Ok(mut mantissa) = String::from_utf8(digits) else {
        return base;
    };
    // A carry out of the `[1, 10)` mantissa produces a two-digit integer part
    // ("10" or "10.0…0"); renormalize to "1.0…0" and bump the exponent.
    let int_len = mantissa.find('.').unwrap_or(mantissa.len());
    if int_len == 2 {
        mantissa = if prec > 0 {
            format!("1.{}", "0".repeat(prec))
        } else {
            "1".to_owned()
        };
        exp += 1;
    }
    let sign = if val.is_sign_negative() { "-" } else { "" };
    format!("{sign}{mantissa}e{exp}")
}

/// Format a float using `%g`/`%G` semantics.
pub(crate) fn format_float_g(
    val: f64,
    sig: usize,
    upper: bool,
    alt_form: bool,
    max_sig: usize,
) -> String {
    if !val.is_finite() {
        return format!("{val}");
    }
    // C SQLite canonicalizes signed zero for %g: both +0.0 and -0.0 render as
    // "0" (no minus sign). `-0.0 == 0.0` is true, so this maps -0.0 to +0.0.
    let val = if val == 0.0 { 0.0 } else { val };
    // The fixed-vs-exponential CHOICE uses the requested `sig`, but the actual
    // digit count never exceeds `max_sig` — C SQLite renders from the shortest
    // round-trip decimal (~16-17 figs) and pads/omits beyond it (bd-o8m86).
    // Rounding to `sig_digits` (not truncating) reproduces the dtoa digits.
    let sig_digits = sig.min(max_sig).max(1);
    // Round to `sig_digits` significant digits half-away, then read the resulting
    // exponent. The rounding may carry across a power of ten (e.g. `9.5` at 1
    // significant digit → `1e1`), and that rounded exponent — not the raw one —
    // selects fixed vs. exponential form below.
    let sci = format_sci_round_half_away(val, sig_digits.saturating_sub(1));
    let exp: i32 = sci
        .rsplit_once('e')
        .and_then(|(_, e)| e.parse().ok())
        .unwrap_or(0);
    #[allow(clippy::cast_possible_wrap)]
    let formatted = if exp < -4 || exp >= sig as i32 {
        let s = if upper { sci.replace('e', "E") } else { sci };
        // Alternate form (`#`) keeps every significant digit (no trailing-zero
        // strip) and forces a decimal point in the mantissa; otherwise strip
        // trailing zeros. The exponent is normalized afterwards.
        let trimmed = if alt_form {
            if let Some(e_pos) = s.find(['e', 'E']) {
                let (mantissa, exp_part) = s.split_at(e_pos);
                if mantissa.contains('.') {
                    s.clone()
                } else {
                    format!("{mantissa}.{exp_part}")
                }
            } else if s.contains('.') {
                s.clone()
            } else {
                format!("{s}.")
            }
        } else if s.contains('.') {
            if let Some(e_pos) = s.find('e').or_else(|| s.find('E')) {
                let mantissa = s[..e_pos].trim_end_matches('0').trim_end_matches('.');
                format!("{mantissa}{}", &s[e_pos..])
            } else {
                s.trim_end_matches('0').trim_end_matches('.').to_owned()
            }
        } else {
            s
        };
        normalize_exponent(&trimmed)
    } else {
        let decimal_places = if exp >= 0 {
            sig_digits.saturating_sub((exp + 1) as usize)
        } else {
            sig_digits + exp.unsigned_abs() as usize - 1
        };
        let s = format_fixed_round_half_away(val, decimal_places);
        // Alternate form (`#`) keeps all digits and forces a decimal point.
        if alt_form {
            if s.contains('.') { s } else { format!("{s}.") }
        }
        // Only strip trailing zeros when there is a fractional part. When
        // decimal_places == 0 (e.g. `%g` of 100000.0 -> exp 5, sig 6), `s` is
        // "100000" with no '.', and an unconditional trim would strip the
        // significant integer zeros down to "1". Mirror the exponential branch's
        // `if s.contains('.')` guard above. (C/SQLite %g never drops integer digits.)
        else if s.contains('.') {
            s.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            s
        }
    };
    formatted
}

#[cfg(test)]
#[allow(clippy::too_many_lines)]
mod tests {
    use super::*;

    fn invoke1(f: &dyn ScalarFunction, v: SqliteValue) -> Result<SqliteValue> {
        f.invoke(&[v])
    }

    fn invoke2(f: &dyn ScalarFunction, a: SqliteValue, b: SqliteValue) -> Result<SqliteValue> {
        f.invoke(&[a, b])
    }

    #[test]
    fn test_string_fn_oracle_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. substr()'s 1-based positions, a 0/negative
        // start, and a negative length are the classic divergence sources; instr
        // and replace have empty-needle quirks. All char-based (not byte-based).
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let run = |f: &dyn ScalarFunction, args: &[SqliteValue]| -> SqliteValue {
            f.invoke(args).unwrap()
        };

        // substr: position 0 means "before char 1", so a length spanning it loses one.
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(0)]), t("abcdef"));
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(0), int(3)]), t("ab"));
        // A negative start counts from the end.
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(-2)]), t("ef"));
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(-2), int(1)]), t("e"));
        // A negative length selects the chars BEFORE the start position.
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(2), int(-1)]), t("a"));
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(2), int(-10)]), t("a"));
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(-3), int(2)]), t("de"));
        // A start before the string with a length that never reaches it -> empty.
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(-10), int(3)]), t(""));
        assert_eq!(run(&SubstrFunc, &[t("abcdef"), int(10)]), t(""));
        assert_eq!(
            run(&SubstrFunc, &[t("abcdef"), int(3), int(100)]),
            t("cdef")
        );
        // Char-based (not byte-based) on multi-byte UTF-8.
        assert_eq!(run(&SubstrFunc, &[t("héllo"), int(2), int(2)]), t("él"));

        // instr / replace / trim.
        assert_eq!(run(&InstrFunc, &[t("abcabc"), t("bc")]), int(2));
        assert_eq!(run(&InstrFunc, &[t("abc"), t("")]), int(1)); // empty needle -> 1
        assert_eq!(run(&InstrFunc, &[t(""), t("x")]), int(0));
        assert_eq!(run(&ReplaceFunc, &[t("aaa"), t("a"), t("bb")]), t("bbbbbb"));
        assert_eq!(run(&ReplaceFunc, &[t("abc"), t(""), t("x")]), t("abc")); // empty needle -> no-op
        assert_eq!(run(&TrimFunc, &[t("xxabcxx"), t("x")]), t("abc"));
        assert_eq!(run(&TrimFunc, &[t("  abc  ")]), t("abc"));
    }

    #[test]
    fn test_substr_i64_extreme_matches_3_54() {
        // Oracle: bundled SQLite 3.54.1 (the pinned oracle). substr() reads the
        // start and length with sqlite3_value_int64, an omitted length is
        // LARGEST_INT64, and a negative length past the start is cut to the
        // characters before it. (3.46.1 truncated both to i32; bd-t3tbx pinned
        // those answers: 'f', 'f', 'abcdef', '', '', '', 'e' for the first seven.)
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let blob = |b: &[u8]| SqliteValue::Blob(Arc::from(b));
        let int = SqliteValue::Integer;
        let run = |args: &[SqliteValue]| -> SqliteValue { SubstrFunc.invoke(args).unwrap() };

        assert_eq!(run(&[t("abcdef"), int(i64::MAX)]), t(""));
        assert_eq!(run(&[t("abcdef"), int(i64::MAX), int(5)]), t(""));
        assert_eq!(run(&[t("abcdef"), int(i64::MIN)]), t("abcde"));
        assert_eq!(run(&[t("abcdef"), int(1), int(i64::MAX)]), t("abcdef"));
        assert_eq!(run(&[t("abcdef"), int(3), int(i64::MIN)]), t("ab"));
        assert_eq!(
            run(&[t("abcdef"), int(i64::MIN), int(i64::MAX)]),
            t("abcde")
        );
        assert_eq!(run(&[t("abcdef"), int(i64::MAX), int(-1)]), t(""));
        // Values whose low 32 bits are small: no truncation.
        assert_eq!(run(&[t("abcdef"), int(4_294_967_298), int(2)]), t(""));
        assert_eq!(run(&[t("abcdef"), int(2), int(4_294_967_297)]), t("bcdef"));
        assert_eq!(run(&[t("abc"), int(-1), int(i64::MIN)]), t("ab"));
        assert_eq!(run(&[t("abc"), int(3), int(-i64::MAX)]), t("ab"));
        assert_eq!(run(&[t("abc"), int(0), int(i64::MAX)]), t("abc"));
        assert_eq!(run(&[t("abc"), int(-5), int(i64::MAX)]), t("abc"));
        assert_eq!(run(&[t("abc"), int(-5), int(-1)]), t(""));
        assert_eq!(run(&[t("héllo"), int(2), int(i64::MAX)]), t("éllo"));
        assert_eq!(run(&[t("héllo"), int(-2), int(-i64::MAX)]), t("hél"));
        assert_eq!(run(&[t("héllo"), int(i64::MAX), int(-2)]), t(""));
        // REAL and TEXT arguments convert like sqlite3_value_int64 (saturating).
        let real = SqliteValue::Float;
        assert_eq!(run(&[t("abc"), real(1e19)]), t(""));
        assert_eq!(run(&[t("abc"), int(1), real(1e19)]), t("abc"));
        assert_eq!(run(&[t("abc"), real(-1e19), int(2)]), t(""));
        assert_eq!(run(&[t("abc"), t("9223372036854775807")]), t(""));
        // BLOBs take the same window over bytes.
        let abcd = blob(b"ABCD");
        assert_eq!(run(&[abcd.clone(), int(4_294_967_298), int(1)]), blob(b""));
        assert_eq!(
            run(&[abcd.clone(), int(1), int(4_294_967_297)]),
            blob(b"ABCD")
        );
        assert_eq!(
            run(&[abcd.clone(), int(i64::MIN), int(i64::MAX)]),
            blob(b"ABC")
        );
        assert_eq!(run(&[abcd.clone(), int(2), int(i64::MIN)]), blob(b"A"));
        assert_eq!(run(&[abcd, int(i64::MAX)]), blob(b""));
        // An empty BLOB has no blob pointer in stock, so substr() is NULL; an
        // empty TEXT is still ''.
        assert_eq!(run(&[blob(b""), int(1)]), SqliteValue::Null);
        assert_eq!(run(&[blob(b""), int(-1), int(-1)]), SqliteValue::Null);
        assert_eq!(run(&[t(""), int(1)]), t(""));
    }

    #[test]
    fn test_substr_walks_non_utf8_text_like_stock() {
        // Oracle: bundled SQLite 3.54.1, hex(substr(CAST(x'..' AS TEXT), ..)).
        // A negative start counts characters the SQLITE_SKIP_UTF8 way (each
        // byte below 0xC0 is one), the walk absorbs continuation bytes after
        // any byte >= 0x80, and the text still ends at its first NUL. A lossy
        // U+FFFD rewrite would answer EFBFBD instead of FF.
        let raw = |b: &[u8]| SqliteValue::Text(SmallText::from_bytes(b));
        let int = SqliteValue::Integer;
        let run = |args: &[SqliteValue]| -> Vec<u8> {
            match SubstrFunc.invoke(args).unwrap() {
                SqliteValue::Text(text) => text.as_bytes_direct().to_vec(),
                other => panic!("substr of TEXT returned {other:?}"),
            }
        };
        let mixed = raw(b"\x41\xff\x42\x80\x80\x80\x43");
        assert_eq!(run(&[mixed.clone(), int(2), int(1)]), b"\xff");
        assert_eq!(run(&[mixed.clone(), int(3), int(2)]), b"\x42\x80\x80\x80");
        assert_eq!(run(&[mixed.clone(), int(-2)]), b"");
        assert_eq!(run(&[mixed, int(-4), int(2)]), b"\x80\x80\x80\x43");
        assert_eq!(run(&[raw(b"\xc3\xa9\xff"), int(2)]), b"\xff");
        assert_eq!(run(&[raw(b"\x41\xff\x00\xff\x42"), int(1)]), b"\x41\xff");
    }

    #[test]
    fn test_round_ndigits_int64_clamp_matches_3_53() {
        // Oracle: bundled SQLite 3.53.2 (and 3.51). round() reads N with
        // sqlite3_value_int64 and clamps to [0,30]: 4294967298 -> 30 and
        // -4294967295 -> 0. (3.46.1 truncated N to i32 first; bd-bv61c.)
        let run = |x: f64, n: i64| -> SqliteValue {
            RoundFunc
                .invoke(&[SqliteValue::Float(x), SqliteValue::Integer(n)])
                .unwrap()
        };
        assert_eq!(run(1.23456, 4_294_967_298), SqliteValue::Float(1.23456));
        assert_eq!(run(1.23456, -4_294_967_295), SqliteValue::Float(1.0));
        assert_eq!(run(1.23456, 2), SqliteValue::Float(1.23));
    }

    #[test]
    fn test_round_n0_uses_sqlite_add_half_truncate() {
        // GH#436. SQLite's N == 0 path is (double)(i64)(r + (r<0 ? -0.5 : 0.5)).
        let run = |x: f64| RoundFunc.invoke(&[SqliteValue::Float(x)]).unwrap();
        assert_eq!(run(0.499_999_999_999_999_94), SqliteValue::Float(1.0));
        assert_eq!(run(-0.499_999_999_999_999_94), SqliteValue::Float(-1.0));
        assert_eq!(run(2.5), SqliteValue::Float(3.0));
        assert_eq!(run(-2.5), SqliteValue::Float(-3.0));
        assert_eq!(run(-0.3), SqliteValue::Float(0.0));
        assert_eq!(
            run(4_503_599_627_370_495.5),
            SqliteValue::Float(4_503_599_627_370_496.0)
        );
        let zero = RoundFunc
            .invoke(&[SqliteValue::Float(2.5), SqliteValue::Integer(0)])
            .unwrap();
        assert_eq!(zero, SqliteValue::Float(3.0));
    }

    #[test]
    fn test_quote_infinity_bd_nk5la() {
        // bd-quote-inf-literal-nk5la. Oracle: sqlite3 3.46.1. quote() must emit a
        // RE-PARSEABLE literal, so infinity renders as '9.0e+999'/'-9.0e+999'
        // (which re-parse to +/-Inf), NOT 'Inf'. Finite values are unchanged.
        let q = |v: SqliteValue| -> String {
            match QuoteFunc.invoke(&[v]).unwrap() {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        assert_eq!(q(SqliteValue::Float(f64::INFINITY)), "9.0e+999");
        assert_eq!(q(SqliteValue::Float(f64::NEG_INFINITY)), "-9.0e+999");
        assert_eq!(q(SqliteValue::Float(1.5)), "1.5"); // finite unchanged
        assert_eq!(q(SqliteValue::Integer(42)), "42");
    }

    #[test]
    fn test_scalar_minmax_and_printf_inf_2026_08() {
        // Oracle: sqlite3 3.46.1. SCALAR max()/min() return NULL if ANY arg is
        // NULL (unlike the aggregates) and order by storage class
        // (NULL < int/real < text < blob). printf renders infinity as "Inf".
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let flt = SqliteValue::Float;
        let blob = |b: &[u8]| SqliteValue::Blob(std::sync::Arc::from(b));

        assert_eq!(
            ScalarMaxFunc.invoke(&[int(1), t("a"), flt(2.5)]).unwrap(),
            t("a")
        );
        assert_eq!(
            ScalarMinFunc.invoke(&[int(1), t("a"), flt(2.5)]).unwrap(),
            int(1)
        );
        // blob sorts after text/number, so it is the max.
        assert_eq!(
            ScalarMaxFunc
                .invoke(&[blob(&[1]), t("z"), int(99)])
                .unwrap(),
            blob(&[1])
        );
        // Any NULL arg -> NULL (scalar-only behavior).
        assert_eq!(
            ScalarMaxFunc.invoke(&[SqliteValue::Null, int(5)]).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            ScalarMinFunc.invoke(&[SqliteValue::Null, int(5)]).unwrap(),
            SqliteValue::Null
        );

        // printf infinity: "Inf"/"+Inf"/"-Inf", with the sign flag and width.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> String {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        assert_eq!(run(&[t("%f"), flt(f64::INFINITY)]), "Inf");
        assert_eq!(run(&[t("%+f"), flt(f64::INFINITY)]), "+Inf");
        assert_eq!(run(&[t("%e"), flt(f64::NEG_INFINITY)]), "-Inf");
        assert_eq!(run(&[t("%f"), flt(f64::NAN)]), "NaN");
        assert_eq!(run(&[t("%+010e"), flt(f64::NAN)]), "      null");
    }

    #[test]
    fn test_hex_unhex_char_unicode_oracle_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. hex() coerces to the argument's text/blob bytes
        // (uppercase); unhex() NULLs on odd length / non-hex and takes an ignore
        // set; char() maps codepoints (incl. beyond BMP) to UTF-8, zero args ->
        // empty; unicode() returns the first codepoint, empty string -> NULL.
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let blob = |b: &[u8]| SqliteValue::Blob(std::sync::Arc::from(b));
        let run = |f: &dyn ScalarFunction, args: &[SqliteValue]| -> SqliteValue {
            f.invoke(args).unwrap()
        };

        // hex.
        assert_eq!(run(&HexFunc, &[t("abc")]), t("616263"));
        assert_eq!(run(&HexFunc, &[blob(&[0x00, 0xFF])]), t("00FF"));
        assert_eq!(run(&HexFunc, &[int(255)]), t("323535")); // integer -> text "255" -> hex
        // unhex: 2-arg ignore-set; NULL on odd length / non-hex.
        assert_eq!(run(&UnhexFunc, &[t("414243")]), blob(b"ABC"));
        assert_eq!(run(&UnhexFunc, &[t("4142"), t("")]), blob(b"AB"));
        assert_eq!(run(&UnhexFunc, &[t("zz")]), SqliteValue::Null);
        assert_eq!(run(&UnhexFunc, &[t("4")]), SqliteValue::Null);
        // char: codepoints -> UTF-8, incl. beyond the BMP; zero args -> empty.
        assert_eq!(run(&CharFunc, &[int(65), int(66), int(67)]), t("ABC"));
        assert_eq!(run(&CharFunc, &[int(0x1_F600)]), t("😀"));
        assert_eq!(run(&CharFunc, &[]), t(""));
        // unicode: first codepoint; empty string -> NULL.
        assert_eq!(run(&UnicodeFunc, &[t("A")]), int(65));
        assert_eq!(run(&UnicodeFunc, &[t("€")]), int(8364));
        assert_eq!(run(&UnicodeFunc, &[t("")]), SqliteValue::Null);
        // typeof.
        assert_eq!(run(&TypeofFunc, &[SqliteValue::Float(1.0)]), t("real"));
    }

    #[test]
    fn test_case_length_trig_oracle_edges_2026_08() {
        use crate::math::{Atan2Func, CosFunc, SinFunc};
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let blob = |b: &[u8]| SqliteValue::Blob(std::sync::Arc::from(b));
        let run = |f: &dyn ScalarFunction, args: &[SqliteValue]| -> SqliteValue {
            f.invoke(args).unwrap()
        };

        // upper()/lower() are ASCII-ONLY (SQLite's built-in): non-ASCII unchanged.
        assert_eq!(run(&UpperFunc, &[t("héllo")]), t("HéLLO"));
        assert_eq!(run(&UpperFunc, &[t("ß")]), t("ß"));
        assert_eq!(run(&LowerFunc, &[t("HÉLLO")]), t("hÉllo"));
        // length: chars for text, BYTES for blob, text-coerced for numbers, NULL->NULL.
        assert_eq!(run(&LengthFunc, &[t("héllo")]), int(5));
        assert_eq!(run(&LengthFunc, &[blob(&[0x00, 0xFF])]), int(2));
        assert_eq!(run(&LengthFunc, &[int(12345)]), int(5));
        assert_eq!(run(&LengthFunc, &[SqliteValue::Null]), SqliteValue::Null);
        // trig (exact f64 wrappers).
        assert_eq!(
            run(&SinFunc, &[SqliteValue::Float(0.0)]),
            SqliteValue::Float(0.0)
        );
        assert_eq!(
            run(&CosFunc, &[SqliteValue::Float(0.0)]),
            SqliteValue::Float(1.0)
        );
        assert_eq!(
            run(&Atan2Func, &[int(1), int(1)]),
            SqliteValue::Float((1.0_f64).atan2(1.0))
        );
    }

    fn assert_wrong_arg_count(registry: &FunctionRegistry, name: &str, arity: i32) {
        let function = registry
            .find_scalar(name, arity)
            .expect("known scalar name with bad arity returns erroring scalar");
        let args = vec![SqliteValue::Null; arity.max(0) as usize];
        let err = function
            .invoke(&args)
            .expect_err("wrong arity should return function error");
        let expected = format!("wrong number of arguments to function {name}()");
        assert!(
            matches!(&err, FrankenError::FunctionError(message) if message == &expected),
            "expected {expected:?}, got {err:?}"
        );
    }

    #[test]
    fn test_get_change_tracking_state_returns_thread_local_snapshot() {
        let original = get_change_tracking_state();
        let expected = ChangeTrackingState {
            last_insert_rowid: 17,
            last_changes: 23,
            total_changes: 42,
        };

        set_change_tracking_state(expected);
        assert_eq!(get_change_tracking_state(), expected);

        set_change_tracking_state(original);
    }

    // ── abs ──────────────────────────────────────────────────────────────

    #[test]
    fn test_abs_positive() {
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Integer(42)).unwrap(),
            SqliteValue::Integer(42)
        );
    }

    #[test]
    fn test_abs_negative() {
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Integer(-42)).unwrap(),
            SqliteValue::Integer(42)
        );
    }

    #[test]
    fn test_abs_null() {
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Null).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_abs_min_i64_overflow() {
        let err = invoke1(&AbsFunc, SqliteValue::Integer(i64::MIN)).unwrap_err();
        assert!(matches!(err, FrankenError::IntegerOverflow));
    }

    #[test]
    fn test_abs_string_coercion() {
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Text(SmallText::from_string("-7.5"))).unwrap(),
            SqliteValue::Float(7.5)
        );
    }

    #[test]
    fn test_abs_whitespace_padded_text() {
        // SQLite's abs() casts non-integers to REAL, even if they parse cleanly as integers
        assert_eq!(
            invoke1(
                &AbsFunc,
                SqliteValue::Text(SmallText::from_string("  42  "))
            )
            .unwrap(),
            SqliteValue::Float(42.0)
        );
        assert_eq!(
            invoke1(
                &AbsFunc,
                SqliteValue::Text(SmallText::from_string("  -7.5  "))
            )
            .unwrap(),
            SqliteValue::Float(7.5)
        );
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Text(SmallText::from_string("abc"))).unwrap(),
            SqliteValue::Float(0.0)
        );
    }

    #[test]
    #[allow(clippy::approx_constant)]
    fn test_abs_float() {
        assert_eq!(
            invoke1(&AbsFunc, SqliteValue::Float(-3.14)).unwrap(),
            SqliteValue::Float(3.14)
        );
    }

    // ── char ─────────────────────────────────────────────────────────────

    #[test]
    fn test_char_basic() {
        let f = CharFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(72),
                SqliteValue::Integer(101),
                SqliteValue::Integer(108),
                SqliteValue::Integer(108),
                SqliteValue::Integer(111),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("Hello")));
    }

    #[test]
    fn test_char_null_skipped() {
        let f = CharFunc;
        // C SQLite: NULL → sqlite3_value_int()=0 → U+0000 (NUL byte).
        let result = f
            .invoke(&[
                SqliteValue::Integer(65),
                SqliteValue::Null,
                SqliteValue::Integer(66),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("A\0B")));
    }

    #[test]
    fn test_char_invalid_scalar_values_use_replacement_character() {
        let f = CharFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(-1),
                SqliteValue::Integer(65),
                SqliteValue::Integer(1_114_112),
            ])
            .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string("\u{fffd}A\u{fffd}"))
        );
    }

    #[test]
    fn test_char_writes_surrogates_and_boundaries_like_stock_bd_9edwu() {
        // hex(char(X)) from rusqlite's bundled SQLite 3.54.1.
        let bytes = |codes: &[i64]| -> Vec<u8> {
            let args: Vec<SqliteValue> = codes.iter().copied().map(SqliteValue::Integer).collect();
            match CharFunc.invoke(&args).unwrap() {
                SqliteValue::Text(text) => text.as_bytes_direct().to_vec(),
                other => unreachable!("char() returned {other:?}"),
            }
        };
        assert_eq!(bytes(&[0xD800]), [0xED, 0xA0, 0x80]);
        assert_eq!(bytes(&[0xDFFF]), [0xED, 0xBF, 0xBF]);
        assert_eq!(bytes(&[0xDC00]), [0xED, 0xB0, 0x80]);
        // A surrogate pair stays two three-byte sequences.
        assert_eq!(
            bytes(&[0xD83D, 0xDE00]),
            [0xED, 0xA0, 0xBD, 0xED, 0xB8, 0x80]
        );
        assert_eq!(bytes(&[0x7F, 0x80]), [0x7F, 0xC2, 0x80]);
        assert_eq!(bytes(&[0x7FF, 0x800]), [0xDF, 0xBF, 0xE0, 0xA0, 0x80]);
        assert_eq!(
            bytes(&[0xFFFF, 0x1_0000]),
            [0xEF, 0xBF, 0xBF, 0xF0, 0x90, 0x80, 0x80]
        );
        assert_eq!(bytes(&[0x10_FFFF]), [0xF4, 0x8F, 0xBF, 0xBF]);
        assert_eq!(
            bytes(&[-1, 0x11_0000]),
            [0xEF, 0xBF, 0xBD, 0xEF, 0xBF, 0xBD]
        );
        // A surrogate is not U+FFFD, so the two TEXT values differ.
        assert_ne!(bytes(&[0xD800]), bytes(&[0xFFFD]));
    }

    // ── coalesce ─────────────────────────────────────────────────────────

    #[test]
    fn test_coalesce_first_non_null() {
        let f = CoalesceFunc;
        let result = f
            .invoke(&[
                SqliteValue::Null,
                SqliteValue::Null,
                SqliteValue::Integer(3),
                SqliteValue::Integer(4),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Integer(3));
    }

    // ── concat ───────────────────────────────────────────────────────────

    #[test]
    fn test_concat_null_as_empty() {
        let f = ConcatFunc;
        let result = f
            .invoke(&[
                SqliteValue::Null,
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Null,
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("hello")));
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_concat_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const TEXT_ARGS: usize = 24;
        const INVOCATIONS: usize = 50_000;
        const REPEATS: usize = 5;

        let f = ConcatFunc;
        let mut args = Vec::with_capacity(TEXT_ARGS);
        for _ in 0..TEXT_ARGS {
            args.push(SqliteValue::Text(SmallText::from_string("payload")));
        }

        let mut best_ns = u128::MAX;
        let mut result_len = 0usize;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("concat benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            best_ns = best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "concat_text_args text_args={TEXT_ARGS} invocations={INVOCATIONS} repeats={REPEATS} best_ns={best_ns} result_len={result_len}"
        );
    }

    // ── concat_ws ────────────────────────────────────────────────────────

    #[test]
    fn test_concat_ws_null_skipped() {
        let f = ConcatWsFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string(",")),
                SqliteValue::Text(SmallText::from_string("a")),
                SqliteValue::Null,
                SqliteValue::Text(SmallText::from_string("b")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("a,b")));
    }

    #[test]
    fn test_concat_ws_empty_string_is_not_skipped() {
        let f = ConcatWsFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("|")),
                SqliteValue::Text(SmallText::new("")),
                SqliteValue::Text(SmallText::from_string("x")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("|x")));
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_concat_ws_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const TEXT_ARGS: usize = 24;
        const INVOCATIONS: usize = 50_000;
        const REPEATS: usize = 5;

        let f = ConcatWsFunc;
        let mut args = Vec::with_capacity(TEXT_ARGS + 1);
        args.push(SqliteValue::Text(SmallText::from_string(",")));
        for _ in 0..TEXT_ARGS {
            args.push(SqliteValue::Text(SmallText::from_string("payload")));
        }

        let mut best_ns = u128::MAX;
        let mut result_len = 0usize;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("concat_ws benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            best_ns = best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "concat_ws_text_args text_args={TEXT_ARGS} invocations={INVOCATIONS} repeats={REPEATS} best_ns={best_ns} result_len={result_len}"
        );
    }

    // ── hex ──────────────────────────────────────────────────────────────

    #[test]
    fn test_hex_blob() {
        let result = invoke1(
            &HexFunc,
            SqliteValue::Blob(Arc::from([0xDE, 0xAD, 0xBE, 0xEF].as_slice())),
        )
        .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string("DEADBEEF"))
        );
    }

    #[test]
    fn test_hex_number_via_text() {
        // hex(42) encodes '42' as UTF-8 hex, not raw bits
        let result = invoke1(&HexFunc, SqliteValue::Integer(42)).unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("3432")));
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_hex_text_blob_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const BYTES: usize = 24;
        const INVOCATIONS: usize = 100_000;
        const REPEATS: usize = 5;

        let f = HexFunc;
        let text_args = [SqliteValue::Text(SmallText::from_string(
            "payload payload sentinel",
        ))];
        let blob_args = [SqliteValue::Blob(Arc::from([0xAB; BYTES].as_slice()))];

        let mut text_best_ns = u128::MAX;
        let mut blob_best_ns = u128::MAX;
        let mut text_result_len = 0usize;
        let mut blob_result_len = 0usize;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(text_args.as_slice()))
                        .expect("hex text benchmark invocation must succeed"),
                );
                text_result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            text_best_ns = text_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(blob_args.as_slice()))
                        .expect("hex blob benchmark invocation must succeed"),
                );
                blob_result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            blob_best_ns = blob_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "hex_text_blob_args bytes={BYTES} invocations={INVOCATIONS} repeats={REPEATS} text_best_ns={text_best_ns} blob_best_ns={blob_best_ns} text_result_len={text_result_len} blob_result_len={blob_result_len}"
        );
    }

    // ── iif ──────────────────────────────────────────────────────────────

    #[test]
    fn test_iif_true() {
        let f = IifFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(1),
                SqliteValue::Text(SmallText::from_string("yes")),
                SqliteValue::Text(SmallText::from_string("no")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("yes")));
    }

    #[test]
    fn test_iif_false() {
        let f = IifFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(0),
                SqliteValue::Text(SmallText::from_string("yes")),
                SqliteValue::Text(SmallText::from_string("no")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("no")));
    }

    #[test]
    fn test_iif_whitespace_padded_text_truthy() {
        // Regression: IIF('  5  ', 'yes', 'no') must return 'yes'
        // because SQLite trims text before numeric coercion.
        let f = IifFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("  5  ")),
                SqliteValue::Text(SmallText::from_string("yes")),
                SqliteValue::Text(SmallText::from_string("no")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("yes")));
    }

    #[test]
    fn test_iif_registered_exponent_truth() {
        let mut registry = FunctionRegistry::new();
        register_builtins(&mut registry);
        for name in ["iif", "if"] {
            let function = registry.find_scalar(name, 3).unwrap();
            for (prefix, expected) in [("1e-999", 0), ("-3e-999", 0), ("-3e-1", 1)] {
                for condition in [
                    SqliteValue::Text(SmallText::from_string(prefix)),
                    SqliteValue::Blob(Arc::from(prefix.as_bytes())),
                ] {
                    let args = [condition, SqliteValue::Integer(1), SqliteValue::Integer(0)];
                    assert_eq!(
                        function.invoke(&args).unwrap(),
                        SqliteValue::Integer(expected),
                        "{name}({prefix:?}, 1, 0)"
                    );
                }
            }
        }
    }

    #[test]
    fn registered_if_uses_statement_encoding_for_blob_conditions() {
        let initial = statement_text_encoding();
        let mut registry = FunctionRegistry::new();
        register_builtins(&mut registry);
        for (encoding, positive) in [
            (TextEncoding::Utf16le, [b'2', 0]),
            (TextEncoding::Utf16be, [0, b'2']),
        ] {
            set_statement_text_encoding(encoding);
            for name in ["if", "iif"] {
                let function = registry.find_scalar(name, 3).unwrap();
                for (bytes, expected) in [(positive.as_slice(), 1), (b"2".as_slice(), 0)] {
                    let args = [
                        SqliteValue::Blob(Arc::from(bytes)),
                        SqliteValue::Integer(1),
                        SqliteValue::Integer(0),
                    ];
                    assert_eq!(
                        function.invoke(&args).unwrap(),
                        SqliteValue::Integer(expected)
                    );
                }
            }
        }
        set_statement_text_encoding(initial);
    }

    #[test]
    fn test_iif_variadic_pairs_and_else() {
        // SQLite 3.48+: iif(c1, v1, c2, v2, ..., else); no else means NULL.
        let int = SqliteValue::Integer;
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let f = IifFunc;
        assert_eq!(
            f.invoke(&[int(0), txt("a"), int(1), txt("b"), txt("c")])
                .unwrap(),
            txt("b")
        );
        assert_eq!(
            f.invoke(&[int(0), txt("a"), int(0), txt("b"), txt("c")])
                .unwrap(),
            txt("c")
        );
        assert_eq!(
            f.invoke(&[int(0), txt("a"), SqliteValue::Null, txt("b")])
                .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(f.invoke(&[int(1), txt("x")]).unwrap(), txt("x"));
        assert_eq!(f.max_args(), None);
    }

    // ── ifnull ───────────────────────────────────────────────────────────

    #[test]
    fn test_ifnull_non_null() {
        assert_eq!(
            invoke2(
                &IfnullFunc,
                SqliteValue::Integer(5),
                SqliteValue::Integer(10)
            )
            .unwrap(),
            SqliteValue::Integer(5)
        );
    }

    #[test]
    fn test_ifnull_null() {
        assert_eq!(
            invoke2(&IfnullFunc, SqliteValue::Null, SqliteValue::Integer(10)).unwrap(),
            SqliteValue::Integer(10)
        );
    }

    // ── instr ────────────────────────────────────────────────────────────

    #[test]
    fn test_instr_found() {
        assert_eq!(
            invoke2(
                &InstrFunc,
                SqliteValue::Text(SmallText::from_string("hello world")),
                SqliteValue::Text(SmallText::from_string("world"))
            )
            .unwrap(),
            SqliteValue::Integer(7)
        );
    }

    #[test]
    fn test_instr_not_found() {
        assert_eq!(
            invoke2(
                &InstrFunc,
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Text(SmallText::from_string("xyz"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_instr_empty_needle_returns_one() {
        // SQLite: instr(X, '') returns 1 (empty string found at position 1).
        assert_eq!(
            invoke2(
                &InstrFunc,
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Text(SmallText::new(""))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    fn test_instr_empty_haystack_returns_zero() {
        assert_eq!(
            invoke2(
                &InstrFunc,
                SqliteValue::Text(SmallText::new("")),
                SqliteValue::Text(SmallText::from_string("x"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_instr_blob_empty_needle_returns_one() {
        // SQLite: instr(X, x'') returns 1 (empty blob found at position 1).
        assert_eq!(
            invoke2(
                &InstrFunc,
                SqliteValue::Blob(Arc::from([1, 2, 3].as_slice())),
                SqliteValue::Blob(Arc::from([].as_slice()))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_instr_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 100_000;
        const REPEATS: usize = 5;

        let f = InstrFunc;
        let args = [
            SqliteValue::Text(SmallText::from_string("payload payload sentinel")),
            SqliteValue::Text(SmallText::from_string("sentinel")),
        ];

        let mut best_ns = u128::MAX;
        let mut result_value = 0i64;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("instr benchmark invocation must succeed"),
                );
                result_value = match result {
                    SqliteValue::Integer(value) => value,
                    SqliteValue::Null
                    | SqliteValue::Float(_)
                    | SqliteValue::Text(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            best_ns = best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "instr_text_args invocations={INVOCATIONS} repeats={REPEATS} best_ns={best_ns} result_value={result_value}"
        );
    }

    // ── length ───────────────────────────────────────────────────────────

    #[test]
    fn test_length_text_chars() {
        // café is 4 characters, 5 bytes
        assert_eq!(
            invoke1(
                &LengthFunc,
                SqliteValue::Text(SmallText::from_string("café"))
            )
            .unwrap(),
            SqliteValue::Integer(4)
        );
    }

    #[test]
    fn test_length_text_stops_at_nul() {
        assert_eq!(
            invoke1(
                &LengthFunc,
                SqliteValue::Text(SmallText::from_string("A\0B"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            invoke1(
                &LengthFunc,
                SqliteValue::Text(SmallText::from_string("\0A"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_length_counts_characters_on_stored_bytes() {
        // bd-w4pr1.13.28: valid UTF-8 is counted on its stored bytes, inline
        // or on the heap; a byte count, or a count without the NUL cut, fails.
        let length = |text: SmallText| invoke1(&LengthFunc, SqliteValue::Text(text)).unwrap();
        let long = "żółć ".repeat(8);
        let cases = [
            (SmallText::from_string("a\u{1F600}b"), 3),
            (SmallText::from_string("日本語\0abc"), 3),
            (SmallText::from_string(long.as_str()), 40),
            (SmallText::from_bytes("é\0é".as_bytes()), 1),
        ];
        for (text, expected) in cases {
            assert_eq!(length(text), SqliteValue::Integer(expected));
        }
        // Invalid UTF-8 also counts characters from the stored bytes.
        let raw = SmallText::from_bytes(&[0xFF, b'a', b'b']);
        assert!(!raw.is_valid_utf8());
        assert_eq!(length(raw), SqliteValue::Integer(3));
    }

    #[test]
    fn test_length_preserves_sqlite_malformed_utf8_character_boundaries() {
        let cases: &[(&[u8], i64)] = &[
            (b"", 0),
            (b"\x80\x80", 1),
            (b"\xC0\x80", 1),
            (b"\xF0\x80\x80\x80", 1),
            (b"\xFF\x80\x80", 1),
            (b"\xED\xA0\x80", 1),
            (b"a\xC0\x80z", 3),
            (b"\x80\xC0\x80", 2),
            (b"\xC2A\x80", 3),
            (b"\xC0\x80\0\xFF", 1),
            (b"\0\xFF", 0),
        ];
        for &(bytes, expected) in cases {
            assert_eq!(
                invoke1(&LengthFunc, raw_text(bytes)).unwrap(),
                SqliteValue::Integer(expected),
                "TEXT bytes: {bytes:?}"
            );
            assert_eq!(
                invoke1(&LengthFunc, raw_blob(bytes)).unwrap(),
                SqliteValue::Integer(i64::try_from(bytes.len()).unwrap()),
                "BLOB bytes: {bytes:?}"
            );
        }
    }

    #[test]
    fn test_length_blob_bytes() {
        assert_eq!(
            invoke1(&LengthFunc, SqliteValue::Blob(Arc::from([1, 2].as_slice()))).unwrap(),
            SqliteValue::Integer(2)
        );
    }

    // ── octet_length ─────────────────────────────────────────────────────

    #[test]
    fn test_octet_length_multibyte() {
        // café: 'c'=1, 'a'=1, 'f'=1, 'é'=2 bytes = 5 bytes total
        assert_eq!(
            invoke1(
                &OctetLengthFunc,
                SqliteValue::Text(SmallText::from_string("café"))
            )
            .unwrap(),
            SqliteValue::Integer(5)
        );
    }

    #[test]
    fn test_octet_length_honors_statement_text_encoding() {
        // Default (UTF-8): byte length is the string's own byte length.
        set_statement_text_encoding(TextEncoding::Utf8);
        assert_eq!(
            invoke1(
                &OctetLengthFunc,
                SqliteValue::Text(SmallText::from_string("abc"))
            )
            .unwrap(),
            SqliteValue::Integer(3)
        );
        assert_eq!(
            invoke1(&OctetLengthFunc, SqliteValue::Integer(12345)).unwrap(),
            SqliteValue::Integer(5)
        );

        // UTF-16le: two bytes per code unit for TEXT and rendered numerics.
        set_statement_text_encoding(TextEncoding::Utf16le);
        assert_eq!(statement_text_encoding(), TextEncoding::Utf16le);
        assert_eq!(
            invoke1(
                &OctetLengthFunc,
                SqliteValue::Text(SmallText::from_string("abc"))
            )
            .unwrap(),
            SqliteValue::Integer(6)
        );
        assert_eq!(
            invoke1(&OctetLengthFunc, SqliteValue::Integer(12345)).unwrap(),
            SqliteValue::Integer(10)
        );
        // A non-BMP scalar is a surrogate pair = two code units = four bytes.
        assert_eq!(
            invoke1(
                &OctetLengthFunc,
                SqliteValue::Text(SmallText::from_string("\u{1F600}"))
            )
            .unwrap(),
            SqliteValue::Integer(4)
        );

        // UTF-16be counts identically to UTF-16le.
        set_statement_text_encoding(TextEncoding::Utf16be);
        assert_eq!(
            invoke1(
                &OctetLengthFunc,
                SqliteValue::Text(SmallText::from_string("abc"))
            )
            .unwrap(),
            SqliteValue::Integer(6)
        );

        // BLOB stays raw bytes regardless of the database encoding.
        assert_eq!(
            invoke1(&OctetLengthFunc, SqliteValue::Blob(vec![1, 2, 3].into())).unwrap(),
            SqliteValue::Integer(3)
        );

        // Restore the default so other tests on this thread are unaffected.
        set_statement_text_encoding(TextEncoding::Utf8);
    }

    #[test]
    fn test_hex_honors_statement_text_encoding() {
        let initial = statement_text_encoding();
        let sample = SqliteValue::Text(SmallText::from_string("café"));
        let nul_text = SqliteValue::Text(SmallText::from_string("a\0b"));
        let emoji = SqliteValue::Text(SmallText::from_string("🚀"));

        set_statement_text_encoding(TextEncoding::Utf8);
        assert_eq!(
            invoke1(&HexFunc, sample.clone()).unwrap(),
            SqliteValue::Text("636166C3A9".into())
        );
        assert_eq!(
            invoke1(&HexFunc, nul_text.clone()).unwrap(),
            SqliteValue::Text("610062".into())
        );
        assert_eq!(
            invoke1(&HexFunc, emoji.clone()).unwrap(),
            SqliteValue::Text("F09F9A80".into())
        );
        assert_eq!(
            invoke1(&HexFunc, SqliteValue::Integer(123)).unwrap(),
            SqliteValue::Text("313233".into())
        );

        set_statement_text_encoding(TextEncoding::Utf16le);
        assert_eq!(
            invoke1(&HexFunc, sample.clone()).unwrap(),
            SqliteValue::Text("630061006600E900".into())
        );
        assert_eq!(
            invoke1(&HexFunc, nul_text.clone()).unwrap(),
            SqliteValue::Text("610000006200".into())
        );
        assert_eq!(
            invoke1(&HexFunc, emoji.clone()).unwrap(),
            SqliteValue::Text("3DD880DE".into())
        );
        // Numeric inputs stringify to UTF-8 digits, matching SQLite's hex().
        assert_eq!(
            invoke1(&HexFunc, SqliteValue::Integer(123)).unwrap(),
            SqliteValue::Text("313233".into())
        );

        set_statement_text_encoding(TextEncoding::Utf16be);
        assert_eq!(
            invoke1(&HexFunc, sample).unwrap(),
            SqliteValue::Text("00630061006600E9".into())
        );
        assert_eq!(
            invoke1(&HexFunc, nul_text).unwrap(),
            SqliteValue::Text("006100000062".into())
        );
        assert_eq!(
            invoke1(&HexFunc, emoji).unwrap(),
            SqliteValue::Text("D83DDE80".into())
        );
        assert_eq!(
            invoke1(&HexFunc, SqliteValue::Blob(vec![0x01, 0x02, 0xFE].into())).unwrap(),
            SqliteValue::Text("0102FE".into())
        );

        set_statement_text_encoding(initial);
    }

    // ── lower/upper ──────────────────────────────────────────────────────

    #[test]
    fn test_lower_ascii() {
        assert_eq!(
            invoke1(
                &LowerFunc,
                SqliteValue::Text(SmallText::from_string("HELLO"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello"))
        );
    }

    #[test]
    fn test_upper_ascii() {
        assert_eq!(
            invoke1(
                &UpperFunc,
                SqliteValue::Text(SmallText::from_string("hello"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("HELLO"))
        );
    }

    // ── trim/ltrim/rtrim ─────────────────────────────────────────────────

    #[test]
    fn test_trim_default() {
        let f = TrimFunc;
        assert_eq!(
            f.invoke(&[SqliteValue::Text(SmallText::from_string("  hello  "))])
                .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello"))
        );
    }

    #[test]
    fn test_ltrim_default() {
        let f = LtrimFunc;
        assert_eq!(
            f.invoke(&[SqliteValue::Text(SmallText::from_string("  hello"))])
                .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello"))
        );
    }

    #[test]
    fn test_ltrim_custom() {
        let f = LtrimFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("xxhello")),
                SqliteValue::Text(SmallText::from_string("x")),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello"))
        );
    }

    #[test]
    fn test_trim_family_propagates_explicit_null_charset() {
        let functions: [&dyn ScalarFunction; 3] = [&TrimFunc, &LtrimFunc, &RtrimFunc];
        let inputs = [
            SqliteValue::Null,
            SqliteValue::Integer(12321),
            SqliteValue::Float(12.5),
            raw_text(b"  value  "),
            raw_text(b""),
            raw_blob(b""),
            raw_blob(b" \xFF "),
            raw_text(b" \xFF "),
        ];
        for function in functions {
            for input in &inputs {
                assert_eq!(
                    function
                        .invoke(&[input.clone(), SqliteValue::Null])
                        .unwrap(),
                    SqliteValue::Null,
                    "{}({input:?}, NULL)",
                    function.name()
                );
            }
            assert_eq!(
                function.invoke(&[SqliteValue::Null]).unwrap(),
                SqliteValue::Null
            );
            assert_eq!(
                function
                    .invoke(&[SqliteValue::Null, raw_text(b"x")])
                    .unwrap(),
                SqliteValue::Null
            );
        }
    }

    #[test]
    fn test_trim_family_distinguishes_omitted_and_empty_charsets() {
        let functions: [(&dyn ScalarFunction, usize, usize); 3] =
            [(&TrimFunc, 1, 2), (&LtrimFunc, 1, 3), (&RtrimFunc, 0, 2)];
        for (function, start, end) in functions {
            for bytes in [b" x ".as_slice(), b" \xFF ".as_slice()] {
                for input in [raw_text(bytes), raw_blob(bytes)] {
                    let result = function.invoke(std::slice::from_ref(&input)).unwrap();
                    assert_eq!(
                        out_bytes(&result),
                        &bytes[start..end],
                        "{}({input:?})",
                        function.name()
                    );
                    for charset in [
                        raw_text(b""),
                        raw_blob(b""),
                        raw_text(b"\0x "),
                        raw_blob(b"\0\xFF "),
                    ] {
                        let result = function.invoke(&[input.clone(), charset.clone()]).unwrap();
                        assert_eq!(
                            out_bytes(&result),
                            bytes,
                            "{}({input:?}, {charset:?})",
                            function.name()
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_trim_family_stops_charset_at_nul_and_preserves_input_nuls() {
        let functions: [(&dyn ScalarFunction, &[u8]); 3] = [
            (&TrimFunc, b"\0x\0"),
            (&LtrimFunc, b"\0x\0 "),
            (&RtrimFunc, b" \0x\0"),
        ];
        for (function, expected) in functions {
            for input in [raw_text(b" \0x\0 "), raw_blob(b" \0x\0 ")] {
                for charset in [
                    raw_text(b" \0x"),
                    raw_blob(b" \0x"),
                    raw_text(b" \0\xFFx"),
                    raw_blob(b" \0\xFFx"),
                ] {
                    let result = function.invoke(&[input.clone(), charset.clone()]).unwrap();
                    assert_eq!(
                        out_bytes(&result),
                        expected,
                        "{}({input:?}, {charset:?})",
                        function.name()
                    );
                }
            }
        }
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_trim_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 100_000;
        const REPEATS: usize = 5;

        let trim = TrimFunc;
        let ltrim = LtrimFunc;
        let rtrim = RtrimFunc;
        let default_args = [SqliteValue::Text(SmallText::from_string("   payload   "))];
        let custom_args = [
            SqliteValue::Text(SmallText::from_string("xxxpayloadxxx")),
            SqliteValue::Text(SmallText::from_string("x")),
        ];

        let mut trim_best_ns = u128::MAX;
        let mut ltrim_best_ns = u128::MAX;
        let mut rtrim_best_ns = u128::MAX;
        let mut custom_best_ns = u128::MAX;
        let mut result_len = 0usize;

        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    trim.invoke(black_box(default_args.as_slice()))
                        .expect("trim benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            trim_best_ns = trim_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    ltrim
                        .invoke(black_box(default_args.as_slice()))
                        .expect("ltrim benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            ltrim_best_ns = ltrim_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    rtrim
                        .invoke(black_box(default_args.as_slice()))
                        .expect("rtrim benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            rtrim_best_ns = rtrim_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    trim.invoke(black_box(custom_args.as_slice()))
                        .expect("custom trim benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            custom_best_ns = custom_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "trim_text_args invocations={INVOCATIONS} repeats={REPEATS} trim_best_ns={trim_best_ns} ltrim_best_ns={ltrim_best_ns} rtrim_best_ns={rtrim_best_ns} custom_best_ns={custom_best_ns} result_len={result_len}"
        );
    }

    // ── nullif ───────────────────────────────────────────────────────────

    #[test]
    fn test_nullif_equal() {
        assert_eq!(
            invoke2(
                &NullifFunc,
                SqliteValue::Integer(5),
                SqliteValue::Integer(5)
            )
            .unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_nullif_different() {
        assert_eq!(
            invoke2(
                &NullifFunc,
                SqliteValue::Integer(5),
                SqliteValue::Integer(3)
            )
            .unwrap(),
            SqliteValue::Integer(5)
        );
    }

    // ── typeof ───────────────────────────────────────────────────────────

    #[test]
    fn test_typeof_each() {
        assert_eq!(
            invoke1(&TypeofFunc, SqliteValue::Null).unwrap(),
            SqliteValue::Text(SmallText::from_string("null"))
        );
        assert_eq!(
            invoke1(&TypeofFunc, SqliteValue::Integer(1)).unwrap(),
            SqliteValue::Text(SmallText::from_string("integer"))
        );
        assert_eq!(
            invoke1(&TypeofFunc, SqliteValue::Float(1.0)).unwrap(),
            SqliteValue::Text(SmallText::from_string("real"))
        );
        assert_eq!(
            invoke1(&TypeofFunc, SqliteValue::Text(SmallText::from_string("x"))).unwrap(),
            SqliteValue::Text(SmallText::from_string("text"))
        );
        assert_eq!(
            invoke1(&TypeofFunc, SqliteValue::Blob(Arc::from([0].as_slice()))).unwrap(),
            SqliteValue::Text(SmallText::from_string("blob"))
        );
    }

    // ── subtype ──────────────────────────────────────────────────────────

    #[test]
    fn test_subtype_null_returns_zero() {
        assert_eq!(
            invoke1(&SubtypeFunc, SqliteValue::Null).unwrap(),
            SqliteValue::Integer(0)
        );
    }

    // ── replace ──────────────────────────────────────────────────────────

    #[test]
    fn test_replace_basic() {
        let f = ReplaceFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("hello world")),
                SqliteValue::Text(SmallText::from_string("world")),
                SqliteValue::Text(SmallText::from_string("earth")),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello earth"))
        );
    }

    #[test]
    fn test_replace_empty_y() {
        let f = ReplaceFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Text(SmallText::new("")),
                SqliteValue::Text(SmallText::from_string("x")),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("hello"))
        );
    }

    #[test]
    fn test_replace_leading_nul_pattern_matches_sqlite_bd_nvfg0() {
        let f = ReplaceFunc;
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        // Leading NUL pattern is treated as an empty pattern (no-op).
        assert_eq!(
            out_bytes(&f.invoke(&[t("a\0b"), t("\0"), t("X")]).unwrap()),
            b"a\0b"
        );
        assert_eq!(
            out_bytes(&f.invoke(&[t("a\0b"), t("\0b"), t("X")]).unwrap()),
            b"a\0b"
        );
        assert_eq!(
            out_bytes(
                &f.invoke(&[raw_blob(b"a\0b"), raw_blob(b"\0"), t("X")])
                    .unwrap()
            ),
            b"a\0b"
        );
        assert_eq!(
            out_bytes(
                &f.invoke(&[raw_blob(b"a\0b"), raw_blob(b"\0b"), t("X")])
                    .unwrap()
            ),
            b"a\0b"
        );
        // Empty or leading-NUL pattern short-circuits before checking argv[2] for NULL.
        assert_eq!(
            f.invoke(&[t("abc"), t(""), SqliteValue::Null]).unwrap(),
            t("abc")
        );
        assert_eq!(
            f.invoke(&[t("abc"), t("\0"), SqliteValue::Null]).unwrap(),
            t("abc")
        );
        assert_eq!(
            f.invoke(&[t("abc"), t("a"), SqliteValue::Null]).unwrap(),
            SqliteValue::Null
        );
        // Pattern with NUL after its first byte still matches and replaces.
        assert_eq!(f.invoke(&[t("a\0"), t("a\0"), t("X")]).unwrap(), t("X"));
        assert_eq!(
            out_bytes(
                &f.invoke(&[raw_blob(b"a\0b"), raw_blob(b"a\0"), t("X")])
                    .unwrap()
            ),
            b"Xb"
        );
    }

    // bd-w4pr1.18: string functions keep BLOB / non-UTF-8 TEXT bytes. Expected
    // bytes are what sqlite3 3.46.1 returned for the same calls; the old lossy
    // path produced EF BF BD for every invalid byte and fails each of these.
    fn raw_blob(bytes: &[u8]) -> SqliteValue {
        SqliteValue::Blob(bytes.to_vec().into())
    }

    fn raw_text(bytes: &[u8]) -> SqliteValue {
        SqliteValue::Text(SmallText::from_bytes(bytes))
    }

    fn out_bytes(value: &SqliteValue) -> Vec<u8> {
        match value {
            SqliteValue::Text(text) => text.as_bytes_direct().to_vec(),
            other => panic!("expected TEXT, got {other:?}"),
        }
    }

    #[test]
    fn test_string_functions_keep_raw_bytes_bd_w4pr1_18() {
        let t = |s: &str| SqliteValue::Text(SmallText::new(s));
        let cases: Vec<(&str, Result<SqliteValue>, &[u8])> = vec![
            (
                "replace(x'41FF42','A','Z')",
                ReplaceFunc.invoke(&[raw_blob(b"A\xFFB"), t("A"), t("Z")]),
                b"Z\xFFB",
            ),
            (
                "trim(x'20FF20')",
                TrimFunc.invoke(&[raw_blob(b" \xFF ")]),
                b"\xFF",
            ),
            (
                "ltrim(x'FFFE41','A')",
                LtrimFunc.invoke(&[raw_blob(b"\xFF\xFEA"), t("A")]),
                b"\xFF\xFEA",
            ),
            (
                "rtrim(CAST(x'41FF20' AS TEXT))",
                RtrimFunc.invoke(&[raw_text(b"A\xFF ")]),
                b"A\xFF",
            ),
            (
                "upper(x'61FF')",
                UpperFunc.invoke(&[raw_blob(b"a\xFF")]),
                b"A\xFF",
            ),
            (
                "lower(x'41FF')",
                LowerFunc.invoke(&[raw_blob(b"A\xFF")]),
                b"a\xFF",
            ),
            (
                "concat(x'FF','a')",
                ConcatFunc.invoke(&[raw_blob(b"\xFF"), t("a")]),
                b"\xFFa",
            ),
            (
                "concat_ws('-',x'FF',x'FE')",
                ConcatWsFunc.invoke(&[t("-"), raw_blob(b"\xFF"), raw_blob(b"\xFE")]),
                b"\xFF-\xFE",
            ),
            (
                "quote(CAST(x'FF' AS TEXT))",
                QuoteFunc.invoke(&[raw_text(b"\xFF")]),
                b"'\xFF'",
            ),
        ];
        for (sql, got, want) in cases {
            let got = got.unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(out_bytes(&got), want, "{sql}");
        }
    }

    #[test]
    fn test_format_preserves_raw_text_and_byte_precision() {
        // Stock SQLite keeps these bytes even when a precision splits UTF-8.
        // Exercise both BLOB coercion and already-stored invalid UTF-8 TEXT.
        let cases: &[(&str, &[u8], &[u8])] = &[
            ("%s", b"\xFF\0tail", b"\xFF"),
            ("%z", b"\xFE\0tail", b"\xFE"),
            ("[%4s]", b"\xFFx", b"[  \xFFx]"),
            ("[%-4s]", b"\xFFx", b"[\xFFx  ]"),
            ("%.1s", b"\xC3\xA9", b"\xC3"),
            ("%!.1s", b"\xC3\xA9", b"\xC3\xA9"),
            ("[%!3s]", b"\xC3\xA9", b"[  \xC3\xA9]"),
            ("[%!3s]", b"\x80", b"[   \x80]"),
            ("%q", b"\xFF'\0tail", b"\xFF''"),
            ("%Q", b"\xFF'\0tail", b"'\xFF'''"),
            ("%w", b"\xFF\"\0tail", b"\xFF\"\""),
            ("%.1Q", b"\xC3\xA9", b"'\xC3'"),
            ("%!.1Q", b"\xC3\xA9", b"'\xC3\xA9'"),
            ("%c", b"\xFFx", b"\xFF"),
            ("[%5.3c]", b"\xC0\x80\xFF", b"[  \xC0\x80\xC0\x80\xC0\x80]"),
            ("%c", b"\xF8\x88\x80\x80\x80x", b"\xF8\x88\x80\x80"),
            ("%!.1s", b"\xF8\x88\x80\x80\x80x", b"\xF8\x88\x80\x80\x80"),
            ("%c", b"", b"\0"),
            ("%.3c", b"", b"\0\0\0"),
        ];
        for &(format, input, expected) in cases {
            for value in [raw_blob(input), raw_text(input)] {
                let result = FormatFunc
                    .invoke(&[raw_text(format.as_bytes()), value])
                    .unwrap();
                assert_eq!(
                    out_bytes(&result),
                    expected,
                    "format={format:?} input={input:?}"
                );
            }
        }
        assert_eq!(
            out_bytes(
                &FormatFunc
                    .invoke(&[raw_text(b"%c"), SqliteValue::Null])
                    .unwrap()
            ),
            b"\0"
        );
    }

    #[test]
    fn test_format_preserves_raw_format_bytes_and_stops_at_nul() {
        for format in [raw_blob(b"\xFF%s\0%d"), raw_text(b"\xFF%s\0%d")] {
            let result = FormatFunc
                .invoke(&[format, raw_blob(b"\xFE"), SqliteValue::Integer(7)])
                .unwrap();
            assert_eq!(out_bytes(&result), b"\xFF\xFE");
        }
        // A format whose first byte is NUL renders nothing: empty TEXT since
        // SQLite 3.54 (NULL through 3.53).
        assert_eq!(
            FormatFunc.invoke(&[raw_text(b"\0ignored")]).unwrap(),
            SqliteValue::Text(SmallText::from_string(String::new()))
        );
        assert_eq!(
            out_bytes(
                &FormatFunc
                    .invoke(&[raw_text(b"%s"), SqliteValue::Null])
                    .unwrap()
            ),
            b""
        );
    }

    #[test]
    fn test_format_repeated_character_checks_expanded_byte_length() {
        // The repeat count alone fits under SQLite's result limit, but the
        // four-byte character would expand to 2 GB. Reject before allocating:
        // SQLITE_TOOBIG, as SQLite 3.54.1 reports it.
        let result = FormatFunc.invoke(&[raw_text(b"%.500000000c"), raw_blob(b"\xF8\x88\x80\x80")]);
        assert!(matches!(result, Err(FrankenError::TooBig)), "{result:?}");
    }

    #[test]
    fn test_unistr_quote_preserves_raw_text_bytes() {
        for (input, expected) in [
            (&b"\xFF'\\"[..], &b"'\xFF''\\'"[..]),
            (&b"\xFF\x01'\\"[..], &b"unistr('\xFF\\u0001''\\\\')"[..]),
            (&b"\xFF\0\x01"[..], &b"'\xFF'"[..]),
        ] {
            let result = UnistrQuoteFunc.invoke(&[raw_text(input)]).unwrap();
            assert_eq!(out_bytes(&result), expected);
        }
    }

    #[test]
    fn test_raw_byte_paths_keep_stock_edge_semantics() {
        let t = |s: &str| SqliteValue::Text(SmallText::new(s));
        // An empty search string returns X unchanged.
        let same = ReplaceFunc
            .invoke(&[raw_blob(b"\xFFx"), t(""), t("q")])
            .unwrap();
        assert_eq!(out_bytes(&same), b"\xFFx");
        // A trim set character is a whole UTF-8 sequence: trimming 'é' (C3 A9)
        // must not strip a lone C3 byte.
        let kept = TrimFunc
            .invoke(&[raw_text(b"\xC3\xFF\xC3\xA9"), t("\u{e9}")])
            .unwrap();
        assert_eq!(out_bytes(&kept), b"\xC3\xFF");
        // quote() stops at the first NUL and doubles single quotes.
        let quoted = QuoteFunc.invoke(&[raw_text(b"a'\xFF\0tail")]).unwrap();
        assert_eq!(out_bytes(&quoted), b"'a''\xFF'");
        // Valid UTF-8 still takes the ordinary path and stays valid text.
        let ascii = ConcatFunc.invoke(&[raw_blob(b"ok"), t("!")]).unwrap();
        assert_eq!(ascii, t("ok!"));
        // NULL arguments of concat are skipped on the byte path too.
        let skipped = ConcatFunc
            .invoke(&[raw_blob(b"\xFF"), SqliteValue::Null, t("z")])
            .unwrap();
        assert_eq!(out_bytes(&skipped), b"\xFFz");
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_replace_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 100_000;
        const REPEATS: usize = 5;

        let f = ReplaceFunc;
        let args = [
            SqliteValue::Text(SmallText::from_string("payload payload payload")),
            SqliteValue::Text(SmallText::from_string("zz")),
            SqliteValue::Text(SmallText::from_string("replacement")),
        ];

        let mut best_ns = u128::MAX;
        let mut result_len = 0usize;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("replace benchmark invocation must succeed"),
                );
                result_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            best_ns = best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "replace_text_args invocations={INVOCATIONS} repeats={REPEATS} best_ns={best_ns} result_len={result_len}"
        );
    }

    // ── round ────────────────────────────────────────────────────────────

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_round_half_away() {
        // round(2.5) = 3.0, round(-2.5) = -3.0
        assert_eq!(
            RoundFunc.invoke(&[SqliteValue::Float(2.5)]).unwrap(),
            SqliteValue::Float(3.0)
        );
        assert_eq!(
            RoundFunc.invoke(&[SqliteValue::Float(-2.5)]).unwrap(),
            SqliteValue::Float(-3.0)
        );
    }

    #[test]
    #[allow(clippy::float_cmp, clippy::approx_constant)]
    fn test_round_precision() {
        assert_eq!(
            RoundFunc
                .invoke(&[SqliteValue::Float(3.14159), SqliteValue::Integer(2)])
                .unwrap(),
            SqliteValue::Float(3.14)
        );
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_round_extreme_n_clamped() {
        // N > 30 is clamped to 30 (matches C SQLite)
        assert_eq!(
            RoundFunc
                .invoke(&[SqliteValue::Float(1.5), SqliteValue::Integer(400)])
                .unwrap(),
            RoundFunc
                .invoke(&[SqliteValue::Float(1.5), SqliteValue::Integer(30)])
                .unwrap(),
        );
        // Negative N is clamped to 0 (matches C SQLite)
        assert_eq!(
            RoundFunc
                .invoke(&[SqliteValue::Float(2.5), SqliteValue::Integer(-5)])
                .unwrap(),
            SqliteValue::Float(3.0)
        );
        // i64::MAX is clamped to 30
        let result = RoundFunc
            .invoke(&[SqliteValue::Float(1.5), SqliteValue::Integer(i64::MAX)])
            .unwrap();
        if let SqliteValue::Float(v) = result {
            assert!(!v.is_nan(), "round must never return NaN");
        }
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn test_round_large_value_no_fractional() {
        // Values beyond 2^52 have no fractional part — returned unchanged
        let big = 9_007_199_254_740_993.0_f64;
        assert_eq!(
            RoundFunc.invoke(&[SqliteValue::Float(big)]).unwrap(),
            SqliteValue::Float(big)
        );
        assert_eq!(
            RoundFunc.invoke(&[SqliteValue::Float(-big)]).unwrap(),
            SqliteValue::Float(-big)
        );
    }

    // ── sign ─────────────────────────────────────────────────────────────

    #[test]
    fn test_sign_positive() {
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Integer(42)).unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    fn test_sign_negative() {
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Integer(-42)).unwrap(),
            SqliteValue::Integer(-1)
        );
    }

    #[test]
    fn test_sign_zero() {
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Integer(0)).unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_sign_null() {
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Null).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_sign_non_numeric() {
        // C SQLite: math functions return NULL for strings that cannot be parsed as numeric.
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Text(SmallText::from_string("abc"))).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_sign_whitespace_padded_text() {
        // Regression: SIGN('  5  ') must return 1, not NULL.
        // SQLite trims ASCII whitespace before numeric parsing.
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("  5  "))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("  -3.14  "))
            )
            .unwrap(),
            SqliteValue::Integer(-1)
        );
    }

    #[test]
    fn test_sign_unicode_space_and_blob_return_null() {
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("\u{00a0}123"))
            )
            .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Blob(Arc::from(b"123".as_slice()))).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_sign_nan_inf_text_returns_null() {
        // C SQLite doesn't recognise "NaN", "inf", "Infinity" etc. as numeric —
        // sign() must return NULL for these, matching the C oracle.
        for s in &[
            "NaN",
            "nan",
            "inf",
            "-inf",
            "Infinity",
            "-Infinity",
            "INF",
            "+nan",
            "+inf",
        ] {
            assert_eq!(
                invoke1(&SignFunc, SqliteValue::Text(SmallText::from_string(*s))).unwrap(),
                SqliteValue::Null,
                "sign('{s}') should be NULL"
            );
        }
    }

    #[test]
    fn test_sign_numeric_overflow_to_infinity() {
        // "1e999" overflows to +inf in both Rust and C. C SQLite's sqlite3AtoF
        // accepts it as numeric, so sign() must return 1 (not NULL).
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("1e999"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("-1e999"))
            )
            .unwrap(),
            SqliteValue::Integer(-1)
        );
        // Underflow to zero
        assert_eq!(
            invoke1(
                &SignFunc,
                SqliteValue::Text(SmallText::from_string("1e-999"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_sign_float_nan_returns_null() {
        // C SQLite: sign(0.0/0.0) = NULL. Float NaN must not return 0.
        assert_eq!(
            invoke1(&SignFunc, SqliteValue::Float(f64::NAN)).unwrap(),
            SqliteValue::Null
        );
    }

    // ── scalar max/min ───────────────────────────────────────────────────

    #[test]
    fn test_scalar_max_null() {
        let f = ScalarMaxFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(1),
                SqliteValue::Null,
                SqliteValue::Integer(3),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_scalar_max_values() {
        let f = ScalarMaxFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(3),
                SqliteValue::Integer(1),
                SqliteValue::Integer(2),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Integer(3));
    }

    #[test]
    fn test_scalar_min_null() {
        let f = ScalarMinFunc;
        let result = f
            .invoke(&[
                SqliteValue::Integer(1),
                SqliteValue::Null,
                SqliteValue::Integer(3),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_scalar_min_selects_later_equal_value_while_max_keeps_first() {
        let min = ScalarMinFunc;
        let max = ScalarMaxFunc;
        let numeric = [SqliteValue::Integer(1), SqliteValue::Float(1.0)];
        assert!(matches!(
            min.invoke(&numeric).unwrap(),
            SqliteValue::Float(value) if value == 1.0
        ));
        assert_eq!(max.invoke(&numeric).unwrap(), SqliteValue::Integer(1));

        let text = [
            SqliteValue::Text(SmallText::new("a")),
            SqliteValue::Text(SmallText::new("A")),
        ];
        let nocase = crate::collation::NoCaseCollation;
        assert_eq!(
            min.invoke_with_collation(&text, Some(&nocase)).unwrap(),
            SqliteValue::Text(SmallText::new("A"))
        );
        assert_eq!(
            max.invoke_with_collation(&text, Some(&nocase)).unwrap(),
            SqliteValue::Text(SmallText::new("a"))
        );
    }

    // ── quote ────────────────────────────────────────────────────────────

    #[test]
    fn test_quote_text() {
        assert_eq!(
            invoke1(
                &QuoteFunc,
                SqliteValue::Text(SmallText::from_string("it's"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("'it''s'"))
        );
    }

    #[test]
    fn test_quote_null() {
        assert_eq!(
            invoke1(&QuoteFunc, SqliteValue::Null).unwrap(),
            SqliteValue::Text(SmallText::from_string("NULL"))
        );
    }

    #[test]
    fn test_quote_blob() {
        assert_eq!(
            invoke1(&QuoteFunc, SqliteValue::Blob(Arc::from([0xAB].as_slice()))).unwrap(),
            SqliteValue::Text(SmallText::from_string("X'AB'"))
        );
    }

    #[test]
    fn test_quote_text_truncates_at_first_nul() {
        assert_eq!(
            invoke1(
                &QuoteFunc,
                SqliteValue::Text(SmallText::from_string("A\0B"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("'A'"))
        );
    }

    #[test]
    fn test_unistr_quote_plain_text_matches_quote() {
        assert_eq!(
            invoke1(
                &UnistrQuoteFunc,
                SqliteValue::Text(SmallText::from_string("it's"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("'it''s'"))
        );
    }

    #[test]
    fn test_unistr_quote_escapes_control_chars_and_backslashes() {
        assert_eq!(
            invoke1(
                &UnistrQuoteFunc,
                SqliteValue::Text(SmallText::from_string("a\nb\\c\x01d"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("unistr('a\\u000ab\\\\c\\u0001d')"))
        );
    }

    #[test]
    fn test_unistr_quote_truncates_at_first_nul_before_wrapping() {
        assert_eq!(
            invoke1(
                &UnistrQuoteFunc,
                SqliteValue::Text(SmallText::from_string("A\0\nB"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("'A'"))
        );
    }

    #[test]
    fn test_unistr_decodes_backslash_and_unicode_escapes() {
        assert_eq!(
            invoke1(
                &UnistrFunc,
                SqliteValue::Text(SmallText::from_string(
                    "a\\\\b\\u0020\\U0001f600\\0041\\+000042"
                ))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("a\\b \u{1f600}AB"))
        );
    }

    /// `input` with each `~` turned into a backslash, so these test inputs
    /// spell escapes without writing them as Rust escape sequences.
    fn unistr_input(input: &[u8]) -> Vec<u8> {
        input
            .iter()
            .map(|&byte| if byte == b'~' { b'\\' } else { byte })
            .collect()
    }

    #[test]
    fn test_unistr_invalid_escape_returns_error() {
        // Each refused by SQLite 3.54.1's unistr() too.
        for input in [
            &b"~u12xz"[..],
            b"~12xz",
            b"~+00xz",
            b"~",
            b"ab~",
            b"~x",
            b"~+12345",
            b"~U0011000",
            // A NUL inside the digits is a non-digit to isNHex.
            b"~u00\x0041",
        ] {
            let input = unistr_input(input);
            let err = invoke1(
                &UnistrFunc,
                SqliteValue::Text(SmallText::from_bytes(&input)),
            )
            .unwrap_err();
            assert_eq!(err.to_string(), INVALID_UNISTR_ESCAPE, "{input:?}");
        }
    }

    #[test]
    fn test_unistr_writes_raw_bytes_like_stock() {
        // SQLite 3.54.1's hex(unistr(...)) for each input (bd-09qmg).
        let text = |bytes: &[u8]| SqliteValue::Text(SmallText::from_bytes(&unistr_input(bytes)));
        for (input, expected) in [
            // Values are written unchecked: surrogates, a pair kept apart, and
            // values past U+10FFFF with their low 21 bits.
            (text(b"~D800"), &b"\xED\xA0\x80"[..]),
            (text(b"~uDFFF"), b"\xED\xBF\xBF"),
            (text(b"~uD83D~uDE00"), b"\xED\xA0\xBD\xED\xB8\x80"),
            (text(b"~U00110000"), b"\xF4\x90\x80\x80"),
            (text(b"~UFFFFFFFF"), b"\xF7\xBF\xBF\xBF"),
            (text(b"~+FFFFFF"), b"\xF7\xBF\xBF\xBF"),
            (text(b"~+10FFFF"), b"\xF4\x8F\xBF\xBF"),
            (text(b"~u00e9~u0000"), b"\xC3\xA9\x00"),
            // An embedded NUL ends the scan; the rest is copied unchanged.
            (text(b"a\x00~u0041"), b"a\x00\\u0041"),
            (text(b"~u0041\x00~u0042"), b"A\x00\\u0042"),
            // Non-UTF-8 TEXT and BLOB bytes pass through.
            (text(b"A\xFF~u0042"), b"A\xFFB"),
            (text(b"\xFF~~"), b"\xFF\\"),
            (
                SqliteValue::Blob(Arc::from(&b"A\xFF\\u0042"[..])),
                b"A\xFFB",
            ),
            (SqliteValue::Integer(12), b"12"),
            (SqliteValue::Float(1.5), b"1.5"),
            (text(b""), b""),
        ] {
            let result = invoke1(&UnistrFunc, input.clone()).unwrap();
            assert!(
                matches!(result, SqliteValue::Text(_)),
                "{input:?} -> {result:?}"
            );
            assert_eq!(result.text_bytes().as_ref(), expected, "{input:?}");
        }
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_unistr_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 500_000;
        const REPEATS: usize = 7;

        let f = UnistrFunc;
        let plain_args = [SqliteValue::Text(SmallText::from_string(
            "plain unicode payload",
        ))];
        let escaped_args = [SqliteValue::Text(SmallText::from_string(
            "a\\\\b\\u0020\\u0048\\u0069\\U0001f600",
        ))];

        let mut plain_best_ns = u128::MAX;
        let mut escaped_best_ns = u128::MAX;
        let mut checksum = 0usize;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(plain_args.as_slice()))
                        .expect("unistr plain benchmark invocation must succeed"),
                );
                if let SqliteValue::Text(text) = result {
                    checksum = checksum.wrapping_add(text.len());
                }
            }
            plain_best_ns = plain_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(escaped_args.as_slice()))
                        .expect("unistr escaped benchmark invocation must succeed"),
                );
                if let SqliteValue::Text(text) = result {
                    checksum = checksum.wrapping_add(text.len());
                }
            }
            escaped_best_ns = escaped_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "unistr_text_args invocations={INVOCATIONS} repeats={REPEATS} plain_best_ns={plain_best_ns} escaped_best_ns={escaped_best_ns} checksum={checksum}"
        );
    }

    // ── random ───────────────────────────────────────────────────────────

    #[test]
    fn test_random_range() {
        let f = RandomFunc;
        let result = f.invoke(&[]).unwrap();
        assert!(matches!(result, SqliteValue::Integer(_)));
    }

    // ── randomblob ───────────────────────────────────────────────────────

    #[test]
    fn test_randomblob_length() {
        let result = invoke1(&RandomblobFunc, SqliteValue::Integer(16)).unwrap();
        match result {
            SqliteValue::Blob(b) => assert_eq!(b.len(), 16),
            other => unreachable!("expected blob, got {other:?}"),
        }
    }

    #[test]
    fn test_randomblob_null_zero_and_negative_lengths_are_one_byte() {
        for arg in [
            SqliteValue::Null,
            SqliteValue::Integer(0),
            SqliteValue::Integer(-5),
        ] {
            let result = invoke1(&RandomblobFunc, arg).unwrap();
            match result {
                SqliteValue::Blob(b) => assert_eq!(b.len(), 1),
                other => unreachable!("expected one-byte blob, got {other:?}"),
            }
        }
    }

    // ── zeroblob ─────────────────────────────────────────────────────────

    #[test]
    fn test_zeroblob_length() {
        let result = invoke1(&ZeroblobFunc, SqliteValue::Integer(100)).unwrap();
        match result {
            SqliteValue::Blob(b) => {
                assert_eq!(b.len(), 100);
                assert!(b.iter().all(|&x| x == 0));
            }
            other => unreachable!("expected blob, got {other:?}"),
        }
    }

    // ── unhex ────────────────────────────────────────────────────────────

    #[test]
    fn test_unhex_valid() {
        let result = invoke1(
            &UnhexFunc,
            SqliteValue::Text(SmallText::from_string("48656C6C6F")),
        )
        .unwrap();
        assert_eq!(result, SqliteValue::Blob(Arc::from(b"Hello".as_slice())));
    }

    #[test]
    fn test_unhex_invalid() {
        let result = invoke1(
            &UnhexFunc,
            SqliteValue::Text(SmallText::from_string("ZZZZ")),
        )
        .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_unhex_ignore_chars() {
        let f = UnhexFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("48-65-6C")),
                SqliteValue::Text(SmallText::from_string("-")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Blob(Arc::from(b"Hel".as_slice())));
    }

    #[test]
    fn test_unhex_ignore_chars_only_between_byte_pairs() {
        let f = UnhexFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("AB CD")),
                SqliteValue::Text(SmallText::from_string(" ")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Blob(Arc::from([0xAB, 0xCD])));

        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("A BCD")),
                SqliteValue::Text(SmallText::from_string(" ")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_unhex_null_ignore_argument_returns_null() {
        let f = UnhexFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("41")),
                SqliteValue::Null,
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_unhex_hex_digits_in_ignore_argument_do_not_ignore_digits() {
        let f = UnhexFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("41")),
                SqliteValue::Text(SmallText::from_string("4")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Blob(Arc::from(b"A".as_slice())));
    }

    #[test]
    fn test_unhex_input_ends_at_first_nul() {
        let text = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let blob = |bytes: &[u8]| SqliteValue::Blob(Arc::from(bytes));
        let unhex = |args: &[SqliteValue]| UnhexFunc.invoke(args).unwrap();
        // bd-lzng0: the hex text ends at its first NUL.
        assert_eq!(unhex(&[text("41\0")]), blob(b"A"));
        assert_eq!(unhex(&[text("41\0zz")]), blob(b"A"));
        assert_eq!(unhex(&[text("41\u{0}42"), text("\0")]), blob(b"A"));
        assert_eq!(unhex(&[text("\0")]), blob(b""));
        // A high nibble pending at the NUL is NULL.
        assert_eq!(unhex(&[text("4\0")]), SqliteValue::Null);
        assert_eq!(unhex(&[text("4\u{0}1"), text("\0")]), SqliteValue::Null);
        // The ignore set is read whole: a character after its NUL counts.
        assert_eq!(unhex(&[text("41x42"), text("\0x")]), blob(b"AB"));
        // An ignored character inside a byte is still NULL.
        assert_eq!(unhex(&[text("4x1"), text("\0x")]), SqliteValue::Null);
        // Controls: no NUL.
        assert_eq!(unhex(&[text("41zz")]), SqliteValue::Null);
        assert_eq!(unhex(&[text("4142")]), blob(b"AB"));
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_unhex_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 300_000;
        const REPEATS: usize = 7;

        let f = UnhexFunc;
        let plain_args = [SqliteValue::Text(SmallText::from_string(
            "48656C6C6F776F726C64",
        ))];
        let ignore_args = [
            SqliteValue::Text(SmallText::from_string("48-65-6C-6C-6F")),
            SqliteValue::Text(SmallText::from_string("-")),
        ];
        let mut plain_best_ns = u128::MAX;
        let mut ignore_best_ns = u128::MAX;
        let mut checksum = 0usize;

        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(plain_args.as_slice()))
                        .expect("unhex benchmark invocation must succeed"),
                );
                if let SqliteValue::Blob(blob) = result {
                    checksum = checksum.wrapping_add(blob.len());
                }
            }
            plain_best_ns = plain_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(ignore_args.as_slice()))
                        .expect("unhex ignore benchmark invocation must succeed"),
                );
                if let SqliteValue::Blob(blob) = result {
                    checksum = checksum.wrapping_add(blob.len());
                }
            }
            ignore_best_ns = ignore_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "unhex_text_args invocations={INVOCATIONS} repeats={REPEATS} plain_best_ns={plain_best_ns} ignore_best_ns={ignore_best_ns} checksum={checksum}"
        );
    }

    // ── unicode ──────────────────────────────────────────────────────────

    #[test]
    fn test_unicode_first_char() {
        assert_eq!(
            invoke1(&UnicodeFunc, SqliteValue::Text(SmallText::from_string("A"))).unwrap(),
            SqliteValue::Integer(65)
        );
    }

    #[test]
    fn test_unicode_text_stops_at_nul() {
        assert_eq!(
            invoke1(
                &UnicodeFunc,
                SqliteValue::Text(SmallText::from_string("\0A"))
            )
            .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            invoke1(
                &UnicodeFunc,
                SqliteValue::Text(SmallText::from_string("A\0"))
            )
            .unwrap(),
            SqliteValue::Integer(65)
        );
    }

    #[test]
    fn test_unicode_blob_uses_sqlite_utf8_reader() {
        let cases: &[(&[u8], SqliteValue)] = &[
            (&[0x00, 0x41], SqliteValue::Null),
            (&[0x80], SqliteValue::Integer(128)),
            (&[0xC2, 0x80], SqliteValue::Integer(128)),
            (&[0xC2, 0x80, 0x80], SqliteValue::Integer(8192)),
            (&[0xED, 0xA0, 0x80], SqliteValue::Integer(65_533)),
            (&[0xF4, 0x90, 0x80, 0x80], SqliteValue::Integer(1_114_112)),
        ];

        for (bytes, expected) in cases {
            assert_eq!(
                invoke1(&UnicodeFunc, SqliteValue::Blob(Arc::from(*bytes))).unwrap(),
                expected.clone()
            );
        }
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_unicode_text_arg() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 1_000_000;
        const REPEATS: usize = 7;

        let f = UnicodeFunc;
        let args = [SqliteValue::Text(SmallText::from_string("Alphabet soup"))];
        let mut text_best_ns = u128::MAX;
        let mut checksum = 0i64;

        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("unicode benchmark invocation must succeed"),
                );
                if let SqliteValue::Integer(codepoint) = result {
                    checksum = checksum.wrapping_add(codepoint);
                }
            }
            text_best_ns = text_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "unicode_text_arg invocations={INVOCATIONS} repeats={REPEATS} text_best_ns={text_best_ns} checksum={checksum}"
        );
    }

    // ── soundex ──────────────────────────────────────────────────────────

    #[test]
    fn test_soundex_basic() {
        assert_eq!(
            invoke1(
                &SoundexFunc,
                SqliteValue::Text(SmallText::from_string("Robert"))
            )
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("R163"))
        );
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_soundex_text_arg() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 1_000_000;
        const REPEATS: usize = 7;

        let f = SoundexFunc;
        let args = [SqliteValue::Text(SmallText::from_string("Robert"))];
        let mut text_best_ns = u128::MAX;
        let mut checksum = 0usize;

        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(args.as_slice()))
                        .expect("soundex benchmark invocation must succeed"),
                );
                if let SqliteValue::Text(text) = result {
                    checksum = checksum.wrapping_add(text.len());
                }
            }
            text_best_ns = text_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "soundex_text_arg invocations={INVOCATIONS} repeats={REPEATS} text_best_ns={text_best_ns} checksum={checksum}"
        );
    }

    // ── substr ───────────────────────────────────────────────────────────

    #[test]
    fn test_substr_basic() {
        let f = SubstrFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Integer(2),
                SqliteValue::Integer(3),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("ell"))
        );
    }

    #[test]
    fn test_substr_propagates_explicit_null_length() {
        let inputs = [
            SqliteValue::Null,
            SqliteValue::Integer(12345),
            raw_text(b"hello"),
            raw_text("héllo".as_bytes()),
            raw_text(b"\xFFvalue"),
            raw_blob(&[0, 1, 255]),
            raw_text(b""),
            raw_blob(b""),
        ];
        for input in inputs {
            for start in [-10, -1, 0, 1, 2, 10] {
                assert_eq!(
                    SubstrFunc
                        .invoke(&[
                            input.clone(),
                            SqliteValue::Integer(start),
                            SqliteValue::Null,
                        ])
                        .unwrap(),
                    SqliteValue::Null,
                    "substr({input:?}, {start}, NULL)"
                );
            }
        }
    }

    #[test]
    fn test_substr_distinguishes_omitted_zero_and_null_lengths() {
        for (input, suffix, empty) in [
            (raw_text(b"hello"), raw_text(b"ello"), raw_text(b"")),
            (raw_blob(&[0, 1, 2]), raw_blob(&[1, 2]), raw_blob(b"")),
        ] {
            assert_eq!(
                SubstrFunc
                    .invoke(&[input.clone(), SqliteValue::Integer(2)])
                    .unwrap(),
                suffix
            );
            assert_eq!(
                SubstrFunc
                    .invoke(&[
                        input.clone(),
                        SqliteValue::Integer(2),
                        SqliteValue::Integer(0),
                    ])
                    .unwrap(),
                empty
            );
            assert_eq!(
                SubstrFunc
                    .invoke(&[input, SqliteValue::Integer(2), SqliteValue::Null])
                    .unwrap(),
                SqliteValue::Null
            );
        }
    }

    #[test]
    fn test_substr_truncates_at_embedded_nul() {
        // bd-7c6g7 #2: SQLite treats an embedded NUL as a string terminator for
        // text functions, so 'a\0bc' behaves as the 1-character string 'a'
        // (matching `length('a'||char(0)||'bc')` == 1 and substr(...,1,4) == 'a').
        let f = SubstrFunc;
        let s = SqliteValue::Text(SmallText::from_string("a\u{0}bc"));
        assert_eq!(
            f.invoke(&[s.clone(), SqliteValue::Integer(1), SqliteValue::Integer(4)])
                .unwrap(),
            SqliteValue::Text(SmallText::from_string("a"))
        );
        assert_eq!(
            f.invoke(&[s, SqliteValue::Integer(3)]).unwrap(),
            SqliteValue::Text(SmallText::from_string(""))
        );
    }

    #[test]
    fn test_substr_start_zero_quirk() {
        // substr('hello', 0, 3) returns 2 chars from start
        let f = SubstrFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Integer(0),
                SqliteValue::Integer(3),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("he")));
    }

    #[test]
    fn test_substr_negative_start() {
        // substr('hello', -2) = 'lo'
        let f = SubstrFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("hello")),
                SqliteValue::Integer(-2),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Text(SmallText::from_string("lo")));
    }

    #[test]
    fn test_substr_negative_length() {
        let f = SubstrFunc;
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let i = SqliteValue::Integer;
        // SUBSTR('hello', 3, -2) => 'he' (2 chars before position 3)
        assert_eq!(f.invoke(&[t("hello"), i(3), i(-2)]).unwrap(), t("he"));
        // SUBSTR('hello', 3, -5) => 'he' (clamped at start)
        assert_eq!(f.invoke(&[t("hello"), i(3), i(-5)]).unwrap(), t("he"));
        // SUBSTR('hello', 1, -1) => '' (nothing before position 1)
        assert_eq!(f.invoke(&[t("hello"), i(1), i(-1)]).unwrap(), t(""));
    }

    #[test]
    fn test_substr_negative_start_negative_length() {
        let f = SubstrFunc;
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let i = SqliteValue::Integer;
        // SUBSTR('hello', -2, -2) => 'el' (C SQLite confirmed)
        assert_eq!(f.invoke(&[t("hello"), i(-2), i(-2)]).unwrap(), t("el"));
    }

    #[test]
    fn test_substr_edge_cases() {
        let f = SubstrFunc;
        let t = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let i = SqliteValue::Integer;
        // Past end
        assert_eq!(f.invoke(&[t("hello"), i(6), i(2)]).unwrap(), t(""));
        // Way before start
        assert_eq!(f.invoke(&[t("hello"), i(-10), i(3)]).unwrap(), t(""));
        // Negative start covering entire string
        assert_eq!(f.invoke(&[t("hello"), i(-5), i(6)]).unwrap(), t("hello"));
        // start=0, length=1 => '' (quirk)
        assert_eq!(f.invoke(&[t("hello"), i(0), i(1)]).unwrap(), t(""));
        // start=0, negative length
        assert_eq!(f.invoke(&[t("hello"), i(0), i(-1)]).unwrap(), t(""));
        // Empty string
        assert_eq!(f.invoke(&[t(""), i(1), i(1)]).unwrap(), t(""));
    }

    #[test]
    fn test_substr_blob_negative_length() {
        let f = SubstrFunc;
        let i = SqliteValue::Integer;
        let blob = SqliteValue::Blob(Arc::from([1, 2, 3, 4, 5].as_slice()));
        // SUBSTR(X'0102030405', -2, -2) => X'0203' (matches text behavior)
        assert_eq!(
            f.invoke(&[blob, i(-2), i(-2)]).unwrap(),
            SqliteValue::Blob(Arc::from([2, 3].as_slice()))
        );
    }

    // ── like ─────────────────────────────────────────────────────────────

    #[test]
    fn test_like_case_insensitive() {
        assert_eq!(
            invoke2(
                &LikeFunc,
                SqliteValue::Text(SmallText::from_string("ABC")),
                SqliteValue::Text(SmallText::from_string("abc"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    fn test_like_escape() {
        let f = LikeFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("10\\%")),
                SqliteValue::Text(SmallText::from_string("10%")),
                SqliteValue::Text(SmallText::from_string("\\")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Integer(1));
    }

    #[test]
    fn test_like_escape_rejects_empty_string() {
        let err = LikeFunc
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("a")),
                SqliteValue::Text(SmallText::from_string("a")),
                SqliteValue::Text(SmallText::new("")),
            ])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("ESCAPE expression must be a single character")
        );
    }

    #[test]
    fn test_like_escape_rejects_multi_character_string() {
        let err = LikeFunc
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("a")),
                SqliteValue::Text(SmallText::from_string("a")),
                SqliteValue::Text(SmallText::from_string("xx")),
            ])
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("ESCAPE expression must be a single character")
        );
    }

    #[test]
    fn test_like_glob_read_operands_up_to_nul() {
        let text = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let like = |args: &[SqliteValue]| LikeFunc.invoke(args);
        // bd-7h6sa: the ESCAPE counts its characters before its first NUL.
        assert_eq!(
            like(&[text("a!%"), text("a%"), text("!\0x")]).unwrap(),
            SqliteValue::Integer(1)
        );
        let err = like(&[text("a"), text("a"), text("\0")]).unwrap_err();
        assert!(
            err.to_string()
                .contains("ESCAPE expression must be a single character")
        );
        // The pattern and the string end at their first NUL.
        assert_eq!(
            like(&[text("a"), text("a\0b")]).unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            like(&[text("a\0x"), text("a")]).unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            like(&[text("a%b"), text("a\0b")]).unwrap(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            GlobFunc.invoke(&[text("a*\0q"), text("abc")]).unwrap(),
            SqliteValue::Integer(1)
        );
        // Controls: the same shapes without a NUL.
        assert_eq!(
            like(&[text("a"), text("ab")]).unwrap(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            like(&[text("a%b"), text("axb")]).unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            GlobFunc.invoke(&[text("a*q"), text("abc")]).unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_like_percent() {
        assert_eq!(
            invoke2(
                &LikeFunc,
                SqliteValue::Text(SmallText::from_string("%ell%")),
                SqliteValue::Text(SmallText::from_string("Hello"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    // ── glob ─────────────────────────────────────────────────────────────

    #[test]
    fn test_glob_star() {
        assert_eq!(
            invoke2(
                &GlobFunc,
                SqliteValue::Text(SmallText::from_string("*.txt")),
                SqliteValue::Text(SmallText::from_string("file.txt"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    fn test_glob_case_sensitive() {
        assert_eq!(
            invoke2(
                &GlobFunc,
                SqliteValue::Text(SmallText::from_string("ABC")),
                SqliteValue::Text(SmallText::from_string("abc"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
    }

    #[test]
    fn test_glob_unterminated_character_class_does_not_match() {
        // Regression (#257): an unterminated '[' character class never matches,
        // matching C SQLite's patternCompare which returns 0 at end-of-pattern.
        assert_eq!(
            invoke2(
                &GlobFunc,
                SqliteValue::Text(SmallText::from_string("[a")),
                SqliteValue::Text(SmallText::from_string("a"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
        // The properly-closed form still matches.
        assert_eq!(
            invoke2(
                &GlobFunc,
                SqliteValue::Text(SmallText::from_string("[a]")),
                SqliteValue::Text(SmallText::from_string("a"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
    }

    #[test]
    fn test_glob_trailing_dash_in_character_class_is_literal() {
        // Regression (found via eidetic_engine_cli bd-1eeyw): C SQLite's
        // patternCompare treats a `-` immediately before `]` as a literal
        // class member, never as a range opener. The old parser consumed
        // `:-]` in `[^A-Za-z0-9._:-]` as a range from ':' to ']', swallowed
        // the class terminator, and derailed the rest of the pattern — so
        // `peer_abc/123 GLOB '*[^A-Za-z0-9._:-]*'` returned 0 and a
        // NOT-GLOB CHECK constraint admitted invalid identifiers.
        let glob = |pattern: &str, text: &str| {
            invoke2(
                &GlobFunc,
                SqliteValue::Text(SmallText::from_string(pattern)),
                SqliteValue::Text(SmallText::from_string(text)),
            )
            .unwrap()
        };
        // '/' is outside the allowed set: the negated class must match it.
        assert_eq!(
            glob("*[^A-Za-z0-9._:-]*", "peer_abc/123"),
            SqliteValue::Integer(1)
        );
        // Every allowed byte class: no negated-class match anywhere.
        assert_eq!(
            glob("*[^A-Za-z0-9._:-]*", "peer_a.b:c-"),
            SqliteValue::Integer(0)
        );
        // Positive class: trailing dash is a literal member.
        assert_eq!(glob("[a-c-]", "-"), SqliteValue::Integer(1));
        assert_eq!(glob("[a-c-]", "b"), SqliteValue::Integer(1));
        assert_eq!(glob("[a-c-]", "d"), SqliteValue::Integer(0));
        // A dash as the very first member is likewise literal.
        assert_eq!(glob("[-a]", "-"), SqliteValue::Integer(1));
        assert_eq!(glob("[-a]", "b"), SqliteValue::Integer(0));
    }

    fn text_value(text: &str) -> SqliteValue {
        SqliteValue::Text(SmallText::from_string(text))
    }

    #[test]
    fn test_bd_6lhtj_like_glob_check_pattern_length_then_escape_then_null() {
        // Expected values are SQLite 3.54.1's (sq354 oracle, 2026-12-07).
        let too_complex = |result: Result<SqliteValue>| {
            result
                .unwrap_err()
                .to_string()
                .contains("LIKE or GLOB pattern too complex")
        };
        let bad_escape = |result: Result<SqliteValue>| {
            result
                .unwrap_err()
                .to_string()
                .contains("ESCAPE expression must be a single character")
        };
        let over = text_value(&"a".repeat(50_001));
        let at_limit = text_value(&"a".repeat(50_000));
        // The length check comes first: a NULL string does not save it ...
        assert!(too_complex(evaluate_like(&over, &SqliteValue::Null, None)));
        assert!(too_complex(evaluate_glob(&over, &SqliteValue::Null)));
        // ... nor a NULL or malformed ESCAPE.
        assert!(too_complex(evaluate_like(
            &over,
            &text_value("a"),
            Some(&SqliteValue::Null)
        )));
        assert!(too_complex(evaluate_like(
            &over,
            &text_value("a"),
            Some(&text_value("xy"))
        )));
        // 50000 bytes is allowed; a NULL pattern counts as no bytes.
        assert_eq!(
            evaluate_like(&at_limit, &SqliteValue::Null, None).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            evaluate_like(&SqliteValue::Null, &over, None).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            evaluate_glob(&text_value(&"*".repeat(50_000)), &text_value("a")).unwrap(),
            SqliteValue::Integer(1)
        );
        // Bytes, not characters: 25000 two-byte characters are allowed and
        // 25001 are not; a BLOB pattern counts its own bytes.
        assert_eq!(
            evaluate_like(&text_value(&"é".repeat(25_000)), &text_value("a"), None).unwrap(),
            SqliteValue::Integer(0)
        );
        assert!(too_complex(evaluate_like(
            &text_value(&"é".repeat(25_001)),
            &text_value("a"),
            None
        )));
        assert!(too_complex(evaluate_like(
            &SqliteValue::Blob(Arc::from(vec![0_u8; 50_001])),
            &SqliteValue::Blob(Arc::from(b"a".as_slice())),
            None
        )));
        // The ESCAPE check comes before NULL operands make the answer NULL,
        // while a NULL ESCAPE itself makes it NULL.
        assert!(bad_escape(evaluate_like(
            &text_value("a"),
            &SqliteValue::Null,
            Some(&text_value("ab"))
        )));
        assert!(bad_escape(evaluate_like(
            &SqliteValue::Null,
            &text_value("a"),
            Some(&text_value("ab"))
        )));
        assert_eq!(
            evaluate_like(&text_value("a"), &text_value("a"), Some(&SqliteValue::Null)).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_bd_6lhtj_glob_classes_follow_sqlite_rules() {
        let glob = |pattern: &str, text: &str| {
            evaluate_glob(&text_value(pattern), &text_value(text)).unwrap()
        };
        // A `]` first in the class is a member and cannot start a range, so
        // `[]-a]` is {']', '-', 'a'}, not the range ']'..'a' (which holds '^').
        let one = SqliteValue::Integer(1);
        let zero = SqliteValue::Integer(0);
        assert_eq!(glob("[]-a]b", "ab"), one);
        assert_eq!(glob("[]-a]b", "^b"), zero);
        assert_eq!(glob("[]-a]b", "]b"), one);
        assert_eq!(glob("[]-a]b", "-b"), one);
        // A range's end is not a range's start: `[a-c-e]` is {a..c, '-', e}.
        assert_eq!(glob("[a-c-e]b", "ab"), one);
        assert_eq!(glob("[a-c-e]b", "-b"), one);
        assert_eq!(glob("[a-c-e]b", "db"), zero);
        assert_eq!(glob("[a-c-e]b", "eb"), one);
        // A reversed range still holds its first character.
        assert_eq!(glob("[c-a]", "c"), one);
        assert_eq!(glob("[c-a]", "b"), zero);
        assert_eq!(glob("[c-a]", "a"), zero);
        assert_eq!(glob("[^]]", "]"), zero);
        assert_eq!(glob("[^]]", "x"), one);
        // Wildcards before a class and an unterminated class.
        assert_eq!(glob("*[A-Z]b", "aXb"), one);
        assert_eq!(glob("*[", "ab"), zero);
        assert_eq!(glob("a[", "a["), zero);
        assert_eq!(glob("a*?", "abc"), one);
        assert_eq!(glob("a*?", "a"), zero);
    }

    #[test]
    fn test_bd_6lhtj_wildcard_heavy_patterns_answer_in_polynomial_time() {
        // Twelve `%a` runs against forty `a`s and no `b`: trying every place
        // for every wildcard took over a minute; SQLite answers in
        // milliseconds. Both answers are 0 (there is no `b`).
        let started = std::time::Instant::now();
        let like_pattern = format!("{}%b", "%a".repeat(12));
        let glob_pattern = format!("{}*b", "*a".repeat(12));
        let text = "a".repeat(40);
        assert_eq!(
            evaluate_like(&text_value(&like_pattern), &text_value(&text), None).unwrap(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            evaluate_glob(&text_value(&glob_pattern), &text_value(&text)).unwrap(),
            SqliteValue::Integer(0)
        );
        // The same shapes with the `b` present must match.
        let text_with_b = format!("{text}b");
        assert_eq!(
            evaluate_like(&text_value(&like_pattern), &text_value(&text_with_b), None).unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            evaluate_glob(&text_value(&glob_pattern), &text_value(&text_with_b)).unwrap(),
            SqliteValue::Integer(1)
        );
        assert!(
            started.elapsed() < std::time::Duration::from_secs(10),
            "wildcard-heavy LIKE/GLOB took {:?}",
            started.elapsed()
        );
    }

    #[test]
    fn test_iif_two_argument_form() {
        // Regression (#183): iif(X, Y) is shorthand for iif(X, Y, NULL) (3.48+).
        let f = IifFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Integer(1),
                SqliteValue::Text(SmallText::from_string("y")),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("y"))
        );
        assert_eq!(
            f.invoke(&[
                SqliteValue::Integer(0),
                SqliteValue::Text(SmallText::from_string("y")),
            ])
            .unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_format_g_negative_zero() {
        // Regression (#258): printf('%g', -0.0) canonicalizes to '0' (no minus).
        let f = FormatFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("%g")),
                SqliteValue::Float(-0.0),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("0"))
        );
    }

    #[test]
    fn test_format_signed_zero_all_specs() {
        // bd-gh-printf-negative-zero-era4w (#258): -0.0 normalizes to 0 for
        // %f/%e/%g and every sub-path (sign flags, width, alt-form), matching
        // C SQLite 3.46.1; real negatives keep the minus sign.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        // Negative zero -> canonical zero across specifiers.
        assert_eq!(fmt("%f", -0.0), "0.000000");
        assert_eq!(fmt("%e", -0.0), "0.000000e+00");
        assert_eq!(fmt("%E", -0.0), "0.000000E+00");
        assert_eq!(fmt("%G", -0.0), "0");
        // Sign flags apply to the normalized +0.0.
        assert_eq!(fmt("%+g", -0.0), "+0");
        assert_eq!(fmt("% g", -0.0), " 0");
        assert_eq!(fmt("%+f", -0.0), "+0.000000");
        // Width/precision.
        assert_eq!(fmt("%8.2f", -0.0), "    0.00");
        // Alt-form (`!`) path also normalizes.
        assert_eq!(fmt("%!g", -0.0), "0.0");
        // Arithmetic-produced negative zero (underflow) normalizes too.
        assert_eq!(fmt("%g", -1e-320 * 1e-10), "0");
        // Real negatives are UNCHANGED (regression guard).
        assert_eq!(fmt("%g", -1.5), "-1.5");
        assert_eq!(fmt("%f", -2.25), "-2.250000");
        assert_eq!(fmt("%+g", -1.5), "-1.5");
    }

    #[test]
    fn test_format_g_integer_trailing_zeros() {
        // bd-v4ujl: %g must not strip significant integer trailing zeros when the
        // value rounds to an integer (decimal_places == 0). C/SQLite 3.46.1:
        // printf('%g', 100000.0) -> "100000", never "1". Expected values below
        // are oracle-verified against sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        // The bug: integer-valued %g stripped its trailing zeros to a single digit.
        assert_eq!(fmt("%g", 100000.0), "100000");
        assert_eq!(fmt("%g", 120000.0), "120000");
        assert_eq!(fmt("%g", 250000.0), "250000");
        assert_eq!(fmt("%g", 100.0), "100");
        assert_eq!(fmt("%g", 999999.0), "999999");
        assert_eq!(fmt("%G", 100000.0), "100000");
        // Fractional %g still trims trailing zeros (regression guard).
        assert_eq!(fmt("%g", 0.5), "0.5");
        assert_eq!(fmt("%g", 1.5), "1.5");
        // Exponential branch (exp >= sig) is unaffected by the guard.
        assert_eq!(fmt("%g", 1000000.0), "1e+06");
        assert_eq!(fmt("%g", 1234560.0), "1.23456e+06");
        assert_eq!(fmt("%G", 1000000.0), "1E+06");
    }

    #[test]
    fn test_format_c_field_width_bd_ul4c0() {
        // bd-ul4c0: printf %c honors field width, counted in CHARACTERS — the
        // single emitted char is one width unit regardless of byte length
        // (unlike %s, which counts bytes) — padded with spaces (the '0' flag is
        // ignored), right- or left-justified. %c still emits the FIRST char of
        // the argument's text form (bd-47mu0). Oracle-verified vs sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: SqliteValue| -> String {
            match f
                .invoke(&[SqliteValue::Text(SmallText::from_string(spec)), v])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        // The bug: %c emitted the char but ignored field width entirely.
        assert_eq!(fmt(">%3c<", SqliteValue::Integer(65)), ">  6<");
        assert_eq!(fmt(">%-3c<", SqliteValue::Integer(65)), ">6  <");
        // First char of the text form, then width padding.
        assert_eq!(fmt(">%5c<", txt("abc")), ">    a<");
        assert_eq!(fmt(">%-5c<", txt("abc")), ">a    <");
        // The '0' flag does NOT zero-pad %c; padding stays spaces.
        assert_eq!(fmt(">%03c<", SqliteValue::Integer(65)), ">  6<");
        // Width counts CHARACTERS, not bytes: 'é' (2 UTF-8 bytes) is one unit.
        assert_eq!(fmt(">%3c<", txt("é")), ">  é<");
        // No width => just the first char (regression guard for bd-47mu0).
        assert_eq!(fmt(">%c<", SqliteValue::Integer(65)), ">6<");
        assert_eq!(fmt(">%c<", txt("abc")), ">a<");
    }

    #[test]
    fn test_format_quote_specifiers_field_width_bd_8959m() {
        // bd-8959m: printf %q/%Q/%w honor field width (byte-counted like %s,
        // space-padded, right/left-justified). %q NULL renders "(NULL)" and %Q
        // NULL renders "NULL", both padded; %w NULL stays empty. Width is a
        // minimum (never truncates). Oracle-verified vs sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: SqliteValue| -> String {
            match f
                .invoke(&[SqliteValue::Text(SmallText::from_string(spec)), v])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        // %q width (the bug: width was ignored) + escaping + NULL.
        assert_eq!(fmt(">%6q<", txt("ab")), ">    ab<");
        assert_eq!(fmt(">%-6q<", txt("ab")), ">ab    <");
        assert_eq!(fmt(">%8q<", SqliteValue::Null), ">  (NULL)<");
        assert_eq!(fmt(">%8q<", txt("a'b")), ">    a''b<");
        assert_eq!(fmt(">%3q<", txt("abcde")), ">abcde<"); // width is a minimum
        // %Q: quote-wrapped, width applies to the whole token.
        assert_eq!(fmt(">%6Q<", txt("ab")), ">  'ab'<");
        assert_eq!(fmt(">%-6Q<", txt("ab")), ">'ab'  <");
        assert_eq!(fmt(">%6Q<", SqliteValue::Null), ">  NULL<");
        // %w: identifier escaping, width on the non-NULL rendering.
        assert_eq!(fmt(">%6w<", txt("ab")), ">    ab<");
        assert_eq!(fmt(">%-6w<", txt("ab")), ">ab    <");
        // Byte-counted width (matches %s): 'é' is two UTF-8 bytes.
        assert_eq!(fmt(">%4q<", txt("é")), ">  é<");
        // No width => unchanged (regression guard).
        assert_eq!(fmt(">%q<", txt("ab")), ">ab<");
        assert_eq!(fmt(">%Q<", txt("ab")), ">'ab'<");
    }

    #[test]
    fn test_format_round_half_away_from_zero_bd_o1tu1() {
        // bd-o1tu1: preserve exact half-ties and nearby values. Replayed every
        // case against bundled SQLite 3.54.1. Its decimal conversion changes
        // %.0e of 250.0 from 3e+02 (3.46.1) to 2e+02.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, f64, &str)] = &[
            // %f exact ties -> away from zero.
            ("%.0f", 2.5, "3"),
            ("%.0f", 0.5, "1"),
            ("%.0f", -2.5, "-3"),
            ("%.0f", 3.5, "4"),
            ("%.0f", -0.5, "-1"),
            ("%.0f", -3.5, "-4"),
            ("%.0f", 1.5, "2"),
            ("%.2f", 0.125, "0.13"),
            ("%.2f", 0.375, "0.38"),
            ("%.2f", 0.625, "0.63"),
            ("%.2f", 2.125, "2.13"),
            ("%.2f", -0.125, "-0.13"),
            ("%.1f", 0.25, "0.3"),
            ("%.1f", 0.75, "0.8"),
            ("%.1f", 2.25, "2.3"),
            ("%.1f", -0.25, "-0.3"),
            ("%.1f", 0.05, "0.1"),
            ("%.0f", 12.5, "13"),
            ("%.2f", 12.5, "12.50"),
            // %f non-ties -> unchanged (correctly-rounded true value).
            ("%.2f", 0.135, "0.14"),
            ("%.2f", 0.35, "0.35"),
            ("%.2f", 0.15, "0.15"),
            ("%.2f", 0.85, "0.85"),
            ("%.2f", 0.95, "0.95"),
            ("%.2f", 1.005, "1.00"),
            ("%.2f", 2.675, "2.67"),
            ("%.2f", 0.005, "0.01"),
            ("%.2f", 0.015, "0.01"),
            ("%.2f", 0.025, "0.03"),
            ("%.1f", 0.35, "0.3"),
            ("%.1f", 0.15, "0.1"),
            ("%.1f", 0.135, "0.1"),
            ("%.0f", 2.675, "3"),
            ("%.0f", 0.49999, "0"),
            // Sign / width / uppercase interplay applied AFTER rounding.
            ("%+.0f", 2.5, "+3"),
            ("%8.0f", 2.5, "       3"),
            // %e mantissa boundaries, including a carry into the exponent.
            ("%.0e", 2.5, "3e+00"),
            ("%.0e", 9.5, "1e+01"),
            ("%.0e", 1.5, "2e+00"),
            ("%.0e", 250.0, "2e+02"),
            ("%.0e", 0.25, "3e-01"),
            ("%.1e", 1.25, "1.3e+00"),
            ("%.1e", 12.5, "1.3e+01"),
            ("%.0E", 2.5, "3E+00"),
            // %e non-ties -> unchanged.
            ("%.1e", 0.5, "5.0e-01"),
            ("%.1e", 9.95, "9.9e+00"),
            ("%.1e", 1.005, "1.0e+00"),
            ("%.1e", 2.675, "2.7e+00"),
            ("%.1e", 1.35, "1.4e+00"),
            ("%.0e", 0.5, "5e-01"),
            ("%.0e", 9.95, "1e+01"),
            ("%.0e", 1.005, "1e+00"),
            // %g exact ties (precision is significant digits) -> away.
            ("%.1g", 0.25, "0.3"),
            ("%.1g", 2.5, "3"),
            ("%.1g", 25.0, "3e+01"),
            ("%.2g", 0.125, "0.13"),
            ("%.2g", 1.25, "1.3"),
            ("%.2g", 12.5, "13"),
            // %g non-ties -> unchanged.
            ("%.1g", 0.35, "0.3"),
            ("%.1g", 0.15, "0.1"),
            ("%.1g", 0.45, "0.5"),
            ("%.1g", 0.125, "0.1"),
            ("%.2g", 0.135, "0.14"),
            ("%.2g", 1.005, "1"),
            ("%.2g", 2.675, "2.7"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_round_half_away_near_ties_match_oracle_bd_o1tu1() {
        // bd-o1tu1: round() shares the fixed-notation half-away helper, so its
        // exact-tie detection must NOT misfire on near-ties whose double is not
        // a true binary half (a small guard would round e.g. 0.15's 0.14999…
        // into a spurious 0.1500…). Values below are stock sqlite3 3.46.1
        // `SELECT round(v, 1);` results.
        #[allow(clippy::float_cmp)]
        fn round1(v: f64) -> f64 {
            match RoundFunc
                .invoke(&[SqliteValue::Float(v), SqliteValue::Integer(1)])
                .unwrap()
            {
                SqliteValue::Float(x) => x,
                other => panic!("expected float, got {other:?}"),
            }
        }
        let cases: &[(f64, f64)] = &[
            (0.15, 0.1),
            (0.35, 0.3),
            (0.85, 0.8),
            (0.95, 0.9),
            (0.135, 0.1),
            (1.005, 1.0),
            (2.675, 2.7),
            // 0.25 is a genuine exact tie -> away from zero (0.3); 0.45's
            // double is 0.45000…111 so it rounds up on its true value; 2.5 has
            // no digit past precision 1 and is returned unchanged.
            (0.25, 0.3),
            (0.45, 0.5),
            (2.5, 2.5),
        ];
        for (v, want) in cases {
            #[allow(clippy::float_cmp)]
            let got = round1(*v);
            assert_eq!(got, *want, "round({v}, 1)");
        }
    }

    #[test]
    fn test_format_altform2_flag() {
        // Regression (#176): the '!' (alternate-form-2) flag is accepted. For
        // string/int conversions the value formats normally; for %f it selects
        // the shortest round-trip form with a decimal point.
        let f = FormatFunc;
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("%!5s")),
                SqliteValue::Text(SmallText::from_string("ab")),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("   ab"))
        );
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("%!d")),
                SqliteValue::Integer(3),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("3"))
        );
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("%!f")),
                SqliteValue::Float(0.1),
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string("0.1"))
        );
    }

    #[test]
    fn test_format_altform2_precision_and_width() {
        // The '!' (alternate-form-2) flag on %f applies the requested precision
        // FIRST and then strips trailing fractional zeros (keeping >= 1 digit;
        // ".0" is forced at precision 0), with width/sign flags applied last.
        // Frank previously used Rust's shortest round-trip form and ignored an
        // explicit precision, so '%!5.2f' 3.14159 rendered "3.14159" instead of
        // " 3.14" (probe-found divergence). Oracle: sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, f64, &str)] = &[
            ("%!f", 0.1, "0.1"),
            ("%!5.2f", 3.14159, " 3.14"),
            ("%!.3f", 1.5, "1.5"),
            ("%!f", 3.14159, "3.14159"),
            ("%!f", 5.0, "5.0"),
            ("%!f", 5.5, "5.5"),
            ("%!.0f", 5.5, "6.0"),
            ("%!f", -0.5, "-0.5"),
            ("%+!f", 0.5, "+0.5"),
            ("%!f", 100.0, "100.0"),
            ("%!8.2f", 3.14159, "    3.14"),
            ("%!08.3f", 1.5, "000001.5"),
            ("%!10.2f", 3.14159, "      3.14"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_format_comma_grouping_flag() {
        // SQLite's `,` printf flag groups the integer digits into thousands.
        // Applies to %d/%i/%u and the integer part of %f; it is accepted but
        // inert for %e/%g/%x. Frank previously did not recognize `,` as a flag
        // and emitted the spec verbatim ('%,d' 1234567 -> "%,d"; probe-found).
        // Zero padding pads the raw digits BEFORE grouping ('%,08d' 1234 ->
        // "00,001,234"); space padding is applied AFTER grouping. Oracle:
        // sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: SqliteValue| -> String {
            match f
                .invoke(&[SqliteValue::Text(SmallText::from_string(spec)), v])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let int_cases: &[(&str, i64, &str)] = &[
            ("%,d", 1234567, "1,234,567"),
            ("%,d", -1234567, "-1,234,567"),
            ("%,d", 123, "123"),
            ("%,d", 1000, "1,000"),
            ("%,d", 0, "0"),
            ("%,d", -100, "-100"),
            ("%,d", 1000000, "1,000,000"),
            ("%,10d", 1234567, " 1,234,567"),
            ("%,08d", 1234, "00,001,234"),
            ("%+,d", 1234567, "+1,234,567"),
            ("%, d", 1234567, " 1,234,567"),
            ("%-,12d", 1234567, "1,234,567   "),
            ("%,i", 1234567, "1,234,567"),
            ("%,u", 1234567, "1,234,567"),
            ("%,x", 1234567, "12d687"),
        ];
        for (spec, v, want) in int_cases {
            assert_eq!(
                fmt(spec, SqliteValue::Integer(*v)),
                *want,
                "spec={spec} v={v}"
            );
        }
        let float_cases: &[(&str, f64, &str)] = &[
            ("%,f", 1234567.5, "1,234,567.500000"),
            ("%,.2f", 1234567.891, "1,234,567.89"),
            ("%,f", -1234.5, "-1,234.500000"),
            ("%,e", 1234.5, "1.234500e+03"),
            // %g is grouped only in fixed (non-exponential) form.
            ("%,g", 1234.5, "1,234.5"),
            ("%,g", 12.0, "12"),
            ("%,g", 1234567.0, "1.23457e+06"),
            ("%,g", 1000000.0, "1e+06"),
            ("%,.2g", 1234.5, "1.2e+03"),
        ];
        for (spec, v, want) in float_cases {
            assert_eq!(
                fmt(spec, SqliteValue::Float(*v)),
                *want,
                "spec={spec} v={v}"
            );
        }
    }

    #[test]
    fn test_format_integer_precision() {
        // Integer precision (%.Nd) is the MINIMUM digit count: the digits are
        // zero-padded to N, with sign/width applied outside. Applies to
        // %d/%i/%u/%x/%X/%o. Frank previously ignored precision on integers
        // ('%.3d' 5 -> "5"; probe-found divergence). Oracle: sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: i64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Integer(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, i64, &str)] = &[
            ("%.3d", 5, "005"),
            ("%.3d", -5, "-005"),
            ("%.0d", 0, "0"),
            ("%.0d", 5, "5"),
            ("%5.3d", 42, "  042"),
            ("%-5.3d", 42, "042  "),
            ("%.3d", 12345, "12345"),
            ("%+.3d", 5, "+005"),
            ("% .3d", 5, " 005"),
            ("%08.3d", 42, "00000042"),
            ("%.3i", 9, "009"),
            ("%.3u", 7, "007"),
            ("%.3x", 10, "00a"),
            ("%.3o", 8, "010"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_format_altform2_exponential() {
        // The '!' flag on %e/%E strips trailing zeros from the mantissa (keeping
        // >= 1 fractional digit), then reattaches the exponent. Oracle: sqlite3
        // 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, f64, &str)] = &[
            ("%!e", 3.14159, "3.14159e+00"),
            ("%!E", 3.14159, "3.14159E+00"),
            ("%!e", 5.0, "5.0e+00"),
            ("%!.2e", 3.14159, "3.14e+00"),
            ("%!.0e", 3.0, "3.0e+00"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_format_altform2_g_honors_precision() {
        // bd-g7pfx: '!' on %g formats at the requested significant digits
        // (precision 0 => 1 sig fig, so the fixed/exponential choice is honored),
        // then ensures a decimal point with >= 1 fractional digit. Previously the
        // path used shortest-round-trip and ignored precision. Oracle: sqlite3
        // 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, f64, &str)] = &[
            ("%!g", 12345.0, "12345.0"),
            ("%!.0g", 12345.0, "1.0e+04"),
            ("%!.1g", 12345.0, "1.0e+04"),
            ("%!.3g", 12345.0, "1.23e+04"),
            ("%!.2g", 0.000123, "0.00012"),
            ("%!g", 100.0, "100.0"),
            ("%!.0g", 5.0, "5.0"),
            ("%!g", 0.1, "0.1"),
            ("%!G", 12345.0, "12345.0"),
            ("%!.0G", 12345.0, "1.0E+04"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    #[allow(clippy::excessive_precision, clippy::unreadable_literal)]
    fn test_format_altform2_high_precision_bd_ixizz() {
        // bd-199z8: bundled SQLite 3.53.2 conversion, shared with shell quote
        // mode. string_printf_oracle independently checks the bound f64 inputs.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let third = 1.0 / 3.0;
        let two_thirds = 2.0 / 3.0;
        let seventh = 1.0 / 7.0;
        let cases: &[(&str, f64, &str)] = &[
            ("%!.40e", two_thirds, "6.6666666666666663e-01"),
            ("%!.40e", third, "3.33333333333333315e-01"),
            ("%!.40e", 0.1, "1.000000000000000056e-01"),
            ("%!.40e", seventh, "1.42857142857142849e-01"),
            ("%!.40e", 1e300, "1.000000000000000052e+300"),
            ("%!.40E", two_thirds, "6.6666666666666663E-01"),
            ("%!.40e", -two_thirds, "-6.6666666666666663e-01"),
            ("%!.16e", two_thirds, "6.6666666666666663e-01"),
            ("%!.17e", two_thirds, "6.6666666666666663e-01"),
            // %!f: same cap in fixed form.
            ("%!.40f", third, "0.333333333333333315"),
            ("%!.40f", 0.1, "0.1000000000000000056"),
            ("%!.18f", third, "0.333333333333333315"),
            ("%!.40f", -two_thirds, "-0.66666666666666663"),
            // 19-fig cap for a >= 1e18 whole number (extra integer zero-fill).
            ("%!.40f", 12345678901234567890.0, "12345678901234567170.0"),
            // %!g: honors the fixed/exponential choice at the wider cap.
            ("%!.17g", two_thirds, "0.66666666666666663"),
            ("%!.18g", two_thirds, "0.66666666666666663"),
            ("%!.40g", two_thirds, "0.66666666666666663"),
            ("%!.40g", -two_thirds, "-0.66666666666666663"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_format_alt_form_hash_floats() {
        // bd-0hgsi: `#` (alt-form) on floats forces a decimal point (%f/%e) and,
        // for %g, retains every significant digit (no trailing-zero strip) plus a
        // decimal point. Oracle: sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let cases: &[(&str, f64, &str)] = &[
            ("%#.0f", 3.0, "3."),
            ("%#.2f", 3.5, "3.50"),
            ("%#.0f", -3.0, "-3."),
            ("%#5.0f", 3.0, "   3."),
            ("%#.0f", 0.0, "0."),
            ("%#.0e", 3.0, "3.e+00"),
            ("%#e", 3.0, "3.000000e+00"),
            ("%#.0g", 3.0, "3."),
            ("%#g", 3.0, "3.00000"),
            ("%#.3g", 3.0, "3.00"),
            ("%#g", 100000.0, "100000."),
            ("%#g", 0.0001, "0.000100000"),
            ("%#.1g", 9.9, "1.e+01"),
            ("%#g", 1234567.0, "1.23457e+06"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    #[test]
    fn test_printf_large_float_precision_no_panic() {
        // Regression: printf('%.100000f', 1.5) panicked ("Formatting argument
        // out of range") because Rust's `format!` rejects very large float
        // precisions. It must instead zero-fill past the value's significance,
        // as C SQLite does (verified against SQLite 3.53). No panic; exact width.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> String {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let real = SqliteValue::Float;

        // 1.5 at precision 100000: "1." + "5" + 99999 zeros -> length 100002.
        let big = run(&[txt("%.100000f"), real(1.5)]);
        assert_eq!(big.len(), 100_002);
        assert!(big.starts_with("1.5"));
        assert!(big["1.5".len()..].bytes().all(|b| b == b'0'));

        // Just above the internal MAX_FMT_PREC (1024): recursion + zero-fill.
        let mid = run(&[txt("%.2000f"), real(0.25)]);
        assert_eq!(mid.len(), 2002);
        assert!(mid.starts_with("0.25"));
        assert!(mid["0.25".len()..].bytes().all(|b| b == b'0'));

        // Moderate precisions are unchanged (no behavioural regression).
        assert_eq!(run(&[txt("%.10f"), real(1.5)]), "1.5000000000");
        assert_eq!(run(&[txt("%.4f"), real(2.0)]), "2.0000");
    }

    #[test]
    fn test_printf_bd_9zzr0_review_fixes() {
        // Oracle: sqlite3 3.46.1. bd-9zzr0 REVIEW-B-printf tail.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> String {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;

        // M9: %c precision repeats the char.
        assert_eq!(run(&[txt("[%.5c]"), txt("A")]), "[AAAAA]");
        assert_eq!(run(&[txt("[%c]"), txt("A")]), "[A]");
        assert_eq!(run(&[txt("[%3c]"), txt("B")]), "[  B]");
        // M10: the `0` flag wins over `-` for integers (matches %x/%o/%u).
        assert_eq!(run(&[txt("[%-05d]"), int(42)]), "[00042]");
        assert_eq!(run(&[txt("[%05d]"), int(42)]), "[00042]");
        assert_eq!(run(&[txt("[%-5d]"), int(42)]), "[42   ]");
        // L1: a negative dynamic precision takes its absolute value.
        assert_eq!(run(&[txt("[%.*d]"), int(-3), int(42)]), "[042]");
        assert_eq!(run(&[txt("[%.*d]"), int(3), int(42)]), "[042]");
        // L2: %w with NULL renders "(NULL)", width-padded.
        assert_eq!(run(&[txt("[%w]"), SqliteValue::Null]), "[(NULL)]");
        assert_eq!(run(&[txt("[%10w]"), SqliteValue::Null]), "[    (NULL)]");
        // L3: %q/%Q/%w precision truncates the raw text BEFORE escaping.
        assert_eq!(run(&[txt("[%.3q]"), txt("ab'cdef")]), "[ab'']");
        assert_eq!(run(&[txt("[%.3Q]"), txt("ab'cdef")]), "['ab''']");
        assert_eq!(run(&[txt("[%.3w]"), txt("a\"bcdef")]), "[a\"\"b]");
        // bd-77dkj: %c precision 0 (and 1) still emits the char ONCE (min repeat 1);
        // stock printf('%.0c','A') == 'A', not '' (a naive repeat(0) dropped it).
        assert_eq!(run(&[txt("[%.0c]"), txt("A")]), "[A]");
        assert_eq!(run(&[txt("[%.1c]"), txt("A")]), "[A]");
        // bd-77dkj: a dynamic precision is CAST TO i32 first. A huge i64 like
        // -4294967293 becomes i32 3 -> "042" (not a 100M-digit zero-pad blowup);
        // INT32_MIN escapes to "no precision".
        assert_eq!(run(&[txt("[%.*d]"), int(-4_294_967_293), int(42)]), "[042]");
        assert_eq!(run(&[txt("[%.*d]"), int(-2_147_483_648), int(42)]), "[42]");
        assert_eq!(run(&[txt("[%.*d]"), int(-1), int(42)]), "[42]");
    }

    #[test]
    fn test_printf_int_max_width_precision_overflow_bd_mcgdb() {
        // bd-mcgdb. Oracle: SQLite 3.54.1 (the bundled rusqlite), every case
        // checked against it on 2026-11-11. A literal width/precision digit run
        // is accumulated with 32-bit wrapping then masked to its low 31 bits;
        // if the resulting field would pad the result to >= SQLITE_MAX_LENGTH
        // (1e9) bytes, printf() fails with SQLITE_TOOBIG (3.53 and earlier
        // returned NULL), never building a giant string. Float precision
        // instead caps its digit count and always succeeds.
        let f = FormatFunc;
        // Some(text) for a TEXT result, None for SQLITE_TOOBIG.
        let run = |args: &[SqliteValue]| -> Option<String> {
            match f.invoke(args) {
                Ok(SqliteValue::Text(s)) => Some(s.as_str().to_owned()),
                Err(FrankenError::TooBig) => None,
                other => panic!("expected text or TooBig, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let some = |s: &str| Some(s.to_owned());

        // --- %d width fold: low 31 bits of the 32-bit-wrapped digit run. ---
        // 2147483648 = 0x80000000 -> masks to 0 (no padding).
        assert_eq!(run(&[txt("%2147483648d"), int(5)]), some("5"));
        assert_eq!(run(&[txt("%2147483649d"), int(5)]), some("5")); // width 1
        assert_eq!(run(&[txt("%2147483650d"), int(5)]), some(" 5")); // width 2
        // Past 2^32 wraps again: 4294967296 -> 0, 4294967301 -> 5.
        assert_eq!(run(&[txt("%4294967296d"), int(5)]), some("5"));
        assert_eq!(run(&[txt("%4294967301d"), int(5)]), some("    5"));
        // Multi-wrap (> 2^33): 8589934592 = 2*2^32 -> 0, +5 -> width 5.
        assert_eq!(run(&[txt("%8589934592d"), int(5)]), some("5"));
        assert_eq!(run(&[txt("%8589934597d"), int(5)]), some("    5"));

        // --- Width that folds to >= 1e9 -> TooBig (never a giant string). ---
        assert_eq!(run(&[txt("%1000000000d"), int(5)]), None);
        assert_eq!(run(&[txt("%2147483647d"), int(5)]), None); // INT_MAX
        assert_eq!(run(&[txt("%4294967295d"), int(5)]), None); // masks to INT_MAX
        assert_eq!(run(&[txt("%1000000000s"), txt("ab")]), None);

        // --- %s width fold. ---
        assert_eq!(run(&[txt("%2147483648s"), txt("ab")]), some("ab")); // width 0
        assert_eq!(run(&[txt("%4294967301s"), txt("ab")]), some("   ab")); // width 5

        // --- Integer precision folds the same way; >= 1e9 zero-pad -> TooBig. ---
        assert_eq!(run(&[txt("%.2147483648d"), int(5)]), some("5")); // precision 0
        assert_eq!(run(&[txt("%.4294967301d"), int(5)]), some("00005")); // precision 5
        assert_eq!(run(&[txt("%.1000000000d"), int(5)]), None);
        // %c precision is a repeat count and folds/refuses identically.
        assert_eq!(run(&[txt("%.2147483648c"), txt("A")]), some("A")); // min repeat 1
        assert_eq!(run(&[txt("%.4294967301c"), txt("A")]), some("AAAAA"));
        assert_eq!(run(&[txt("%.1000000000c"), txt("A")]), None);

        // --- Float precision folds then CAPS (dtoa limit) — never TooBig. ---
        // 2147483648 -> 0 fractional digits, 2147483649 -> 1, 4294967296 -> 0.
        assert_eq!(run(&[txt("%.2147483648f"), int(5)]), some("5"));
        assert_eq!(run(&[txt("%.2147483649f"), int(5)]), some("5.0"));
        assert_eq!(run(&[txt("%.4294967296f"), int(5)]), some("5"));
        // %g strips trailing zeros, so even a huge precision stays short.
        assert_eq!(run(&[txt("%.1000000000g"), int(5)]), some("5"));

        // --- Normal small widths/precisions are unaffected. ---
        assert_eq!(run(&[txt("%5d"), int(5)]), some("    5"));
        assert_eq!(run(&[txt("%-5d"), int(5)]), some("5    "));
        assert_eq!(run(&[txt("%.3d"), int(5)]), some("005"));
    }

    #[test]
    fn test_printf_incomplete_conversion_edges_bd_ybftw() {
        // bd-printf-incomplete-conversion-edge. Oracle: SQLite 3.54.1 (checked
        // 2026-11-11). Two EOF edges of a `%` conversion diverge:
        //  (1) a trailing BARE `%` (nothing consumed after it) stays LITERAL;
        //  (2) a `%` that consumed flags/width/precision but then hit EOF with
        //      no conversion char is incomplete: formatting stops there.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> Option<String> {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => Some(s.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("expected text or null, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let some = |s: &str| Some(s.to_owned());

        // (1) Trailing bare `%` -> literal `%`.
        assert_eq!(run(&[txt("%")]), some("%"));
        assert_eq!(run(&[txt("abc%")]), some("abc%"));
        // A bare `%` ignores any surplus argument, still literal.
        assert_eq!(run(&[txt("x%"), SqliteValue::Integer(9)]), some("x%"));
        // `%%` is a COMPLETE escape (not incomplete) and is unaffected.
        assert_eq!(run(&[txt("%%")]), some("%"));
        assert_eq!(run(&[txt("abc%%def")]), some("abc%def"));

        // (2) An incomplete `%` with NOTHING accumulated before it -> empty
        // TEXT since 3.54 (an empty StrAccum finished as NULL through 3.53).
        for bad in [
            "%5", "%-", "%.", "%+", "%#", "% ", "%05", "%-5", "%.3", "%5.3",
        ] {
            assert_eq!(run(&[txt(bad)]), some(""), "printf('{bad}') must be ''");
        }
        // (3) The SAME incomplete conversion, once ANY output exists, returns the
        // accumulated output so far — it does NOT null the whole call.
        let int = SqliteValue::Integer;
        assert_eq!(run(&[txt("abc%5")]), some("abc"));
        assert_eq!(run(&[txt("x%-")]), some("x"));
        assert_eq!(run(&[txt(" %5")]), some(" ")); // whitespace-only prefix counts
        assert_eq!(run(&[txt("%d%5"), int(0)]), some("0"));
        assert_eq!(run(&[txt("ab%d%5"), int(0)]), some("ab0"));
    }

    #[test]
    fn test_printf_conversion_flag_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. %x/%o reinterpret the i64 as u64 (64-bit); the
        // alt-form flag (#) prefixes 0x/0X/0 for a nonzero value; the comma flag
        // groups %d and the integer part of %f; %c emits the first char of the
        // arg's TEXT (not a codepoint, bd-47mu0) and its precision is a repeat
        // count. All short results.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> String {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let flt = SqliteValue::Float;

        assert_eq!(run(&[txt("%#x"), int(255)]), "0xff");
        assert_eq!(run(&[txt("%#X"), int(255)]), "0XFF");
        assert_eq!(run(&[txt("%#o"), int(8)]), "010");
        assert_eq!(run(&[txt("%08x"), int(255)]), "000000ff");
        assert_eq!(run(&[txt("%-8x|"), int(255)]), "ff      |");
        assert_eq!(run(&[txt("%x"), int(-1)]), "ffffffffffffffff"); // i64 -> u64
        assert_eq!(run(&[txt("%o"), int(-1)]), "1777777777777777777777");
        assert_eq!(run(&[txt("%+d"), int(5)]), "+5");
        assert_eq!(run(&[txt("% d"), int(5)]), " 5");
        assert_eq!(run(&[txt("%+d"), int(-5)]), "-5");
        assert_eq!(run(&[txt("%,d"), int(1_234_567)]), "1,234,567");
        assert_eq!(run(&[txt("%5.3d"), int(7)]), "  007");
        assert_eq!(run(&[txt("%-+8.3d|"), int(7)]), "+007    |");
        // %c: first char of the arg's TEXT (bd-47mu0), precision = repeat count.
        assert_eq!(run(&[txt("%c"), int(65)]), "6");
        assert_eq!(run(&[txt("%.3c"), int(65)]), "666");
        assert_eq!(run(&[txt("%5c|"), int(65)]), "    6|");
        assert_eq!(run(&[txt("%#x"), int(0)]), "0"); // alt-form on 0 -> no prefix
        assert_eq!(run(&[txt("%X"), int(3_735_928_559)]), "DEADBEEF");
        assert_eq!(run(&[txt("%,.2f"), flt(1234.5)]), "1,234.50");
        assert_eq!(run(&[txt("%+.2e"), flt(1234.5)]), "+1.23e+03");
    }

    #[test]
    fn test_printf_ordinals_with_sign_and_zeros() {
        // Oracle: sqlite3 3.54.1. The sign flags and leading zeros apply to %r
        // as to %d, with the suffix counted among the digits.
        for (spec, value, expected) in [
            ("%05r", 1, "001st"),
            ("%05r", -1, "-01st"),
            ("%+r", 2, "+2nd"),
            ("% r", 4, " 4th"),
            ("%.6r", 3, "0003rd"),
            ("%.3r", -12, "-12th"),
            ("%+07r", 122, "+0122nd"),
            ("%-6r|", 11, "11th  |"),
            ("%6r", 21, "  21st"),
            ("%,r", 1_000_001, "1000001st"),
            ("%#r", 5, "5th"),
            ("%r", i64::MIN, "-9223372036854775808th"),
        ] {
            let result = FormatFunc.invoke(&[
                SqliteValue::Text(SmallText::from_string(spec)),
                SqliteValue::Integer(value),
            ]);
            assert_eq!(
                result.unwrap(),
                SqliteValue::Text(SmallText::from_string(expected)),
                "printf('{spec}', {value})"
            );
        }
    }

    #[test]
    fn test_printf_dynamic_width_precision_bd_3fpd4() {
        // bd-printf-dynamic-width-i32-3fpd4. Oracle: SQLite 3.54.1 (the too-big
        // cases checked 2026-11-11). A `*` width/precision is read as
        // va_arg(int) — the i64 arg is CAST to i32 — then a negative width
        // left-justifies (INT_MIN -> 0 pad) and a width reaching 1e9 is
        // SQLITE_TOOBIG, matching the literal fold (bd-mcgdb). Some(text) /
        // None(TooBig).
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> Option<String> {
            match f.invoke(args) {
                Ok(SqliteValue::Text(s)) => Some(s.as_str().to_owned()),
                Err(FrankenError::TooBig) => None,
                other => panic!("expected text or TooBig, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let flt = SqliteValue::Float;
        let some = |s: &str| Some(s.to_owned());

        assert_eq!(run(&[txt("%*d"), int(5), int(7)]), some("    7"));
        assert_eq!(run(&[txt("%*d"), int(-5), int(7)]), some("7    "));
        // i32 cast: 2147483648 -> INT_MIN -> 0 pad; 4294967296 -> 0; 4294967301 -> 5.
        assert_eq!(run(&[txt("%*d"), int(2_147_483_648), int(7)]), some("7"));
        assert_eq!(run(&[txt("%*d"), int(4_294_967_296), int(7)]), some("7"));
        assert_eq!(
            run(&[txt("%*d"), int(4_294_967_301), int(7)]),
            some("    7")
        );
        assert_eq!(run(&[txt("%*d"), int(-2_147_483_648), int(7)]), some("7"));
        // width reaching 1e9 -> TooBig (not a giant string).
        assert_eq!(run(&[txt("%*d"), int(1_000_000_000), int(7)]), None);
        assert_eq!(run(&[txt("%*d"), int(-2_147_483_647), int(7)]), None);
        // dynamic precision: normal, negative-abs (bd-9zzr0 preserved),
        // INT_MIN -> default precision, and >= 1e9 -> TooBig for %d.
        assert_eq!(run(&[txt("%.*f"), int(2), flt(3.14159)]), some("3.14"));
        assert_eq!(run(&[txt("%.*d"), int(-3), int(42)]), some("042"));
        assert_eq!(
            run(&[txt("%.*f"), int(2_147_483_648), flt(5.5)]),
            some("5.500000")
        );
        assert_eq!(run(&[txt("%.*d"), int(1_000_000_000), int(7)]), None);
        // combined dynamic width + precision.
        assert_eq!(
            run(&[txt("%*.*f"), int(10), int(2), flt(3.14159)]),
            some("      3.14")
        );
    }

    #[test]
    fn test_printf_length_modifiers_and_unknown_spec_prefix() {
        // Oracle: sqlite3 3.52.0 printf.c and 3.54.0. `l`/`ll` are accepted
        // length modifiers and change nothing for SQL arguments; an unknown
        // conversion stops formatting but keeps the text accumulated so far.
        let f = FormatFunc;
        let run = |args: &[SqliteValue]| -> Option<String> {
            match f.invoke(args).unwrap() {
                SqliteValue::Text(s) => Some(s.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("expected text or null, got {other:?}"),
            }
        };
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let int = SqliteValue::Integer;
        let flt = SqliteValue::Float;
        let some = |s: &str| Some(s.to_owned());

        assert_eq!(
            run(&[txt("%lld"), int(i64::MAX)]),
            some("9223372036854775807")
        );
        assert_eq!(run(&[txt("%ld|%li"), int(5), int(-5)]), some("5|-5"));
        assert_eq!(run(&[txt("%lu"), int(-1)]), some("18446744073709551615"));
        assert_eq!(
            run(&[txt("%llx|%lX|%llo"), int(255), int(255), int(8)]),
            some("ff|FF|10")
        );
        assert_eq!(
            run(&[
                txt("%5ld|%-5lld|%05ld|%.3ld|%,lld"),
                int(42),
                int(42),
                int(42),
                int(7),
                int(1_234_567)
            ]),
            some("   42|42   |00042|007|1,234,567")
        );
        assert_eq!(run(&[txt("%lld rows"), int(3)]), some("3 rows"));
        assert_eq!(run(&[txt("%lf"), flt(1.5)]), some("1.500000"));
        // Unknown conversion after accumulated text: stock returns the prefix.
        assert_eq!(run(&[txt("x%a"), int(1)]), some("x"));
        assert_eq!(run(&[txt("ab%d|%y|tail"), int(5)]), some("ab5|"));
        assert_eq!(run(&[txt("a%2$s"), int(1), int(2)]), some("a"));
        // Nothing accumulated: empty TEXT in 3.54.1 (checked 2026-11-11);
        // 3.52/3.53 finished an empty accumulator as NULL.
        assert_eq!(run(&[txt("%a"), int(1)]), some(""));
    }

    #[test]
    #[allow(clippy::excessive_precision)] // literals intentionally name specific f64s
    fn test_format_high_precision_shortest_round_trip() {
        // bd-o8m86: beyond the shortest round-trip decimal (~16-17 sig figs) C
        // SQLite pads with zeros rather than showing the true f64 tail. Frank
        // must match. Normal-precision cases (< shortest length) are unchanged.
        // Oracle: sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str, v: f64| -> String {
            match f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(spec)),
                    SqliteValue::Float(v),
                ])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        let third = 1.0 / 3.0;
        let pi = std::f64::consts::PI;
        let cases: &[(&str, f64, &str)] = &[
            // --- beyond shortest: pad zeros, don't show true tail ---
            ("%.20f", 0.1, "0.10000000000000000000"),
            ("%.18f", 0.1, "0.100000000000000000"),
            ("%.30f", 1.5, "1.500000000000000000000000000000"),
            ("%.25f", 1.5, "1.5000000000000000000000000"),
            ("%.17f", third, "0.33333333333333330"),
            ("%.18f", third, "0.333333333333333300"),
            ("%.17g", 0.1, "0.1"),
            ("%.25g", 0.1, "0.1"),
            ("%.17g", third, "0.3333333333333333"),
            ("%.18g", third, "0.3333333333333333"),
            ("%.17g", pi, "3.141592653589793"),
            ("%.17e", 0.1, "1.00000000000000000e-01"),
            ("%.16e", 0.1, "1.0000000000000000e-01"),
            ("%.19e", third, "3.3333333333333330000e-01"),
            ("%.17e", 2.675, "2.67500000000000000e+00"),
            // --- 16-sig-fig dtoa cap: value whose true 16 figs are NOT its
            // minimal-shortest ("1e-20"); C SQLite shows "9.999...e-21" ---
            ("%.17g", 1e-20, "9.999999999999999e-21"),
            ("%.20g", 1e-20, "9.999999999999999e-21"),
            ("%.17e", 1e-20, "9.99999999999999900e-21"),
            ("%.30g", 1.0 / 7.0, "0.1428571428571428"),
            // --- %f 16-fig cap on high-integer-digit + huge-integer values ---
            ("%.2f", 123_456_789_012_345.678, "123456789012345.70"),
            ("%.6f", 123_456_789_012_345.678, "123456789012345.700000"),
            ("%.17g", 123_456_789_012_345.678, "123456789012345.7"),
            ("%f", 6.022e23, "602200000000000000000000.000000"),
            // --- carry through the 16-fig cap + negatives ---
            ("%.17f", 2.675, "2.67500000000000000"),
            ("%.20f", -0.1, "-0.10000000000000000000"),
            ("%.17f", -1.0 / 3.0, "-0.33333333333333330"),
            // --- %!f (alt-form-2) has its own rendering, NOT the 16-cap ---
            ("%!f", 0.1, "0.1"),
            ("%!f", 1.5, "1.5"),
            // --- normal precision (< shortest length): unchanged, must match ---
            ("%.2f", 0.1, "0.10"),
            ("%.6f", 0.1, "0.100000"),
            ("%.15f", 0.1, "0.100000000000000"),
            ("%.1f", 0.15, "0.1"),
            ("%.2f", 2.675, "2.67"),
            ("%.0f", 2.5, "3"),
            ("%g", third, "0.333333"),
            ("%.6e", 0.1, "1.000000e-01"),
            ("%f", 1.5, "1.500000"),
        ];
        for (spec, v, want) in cases {
            assert_eq!(fmt(spec, *v), *want, "spec={spec} v={v}");
        }
    }

    // ── format ───────────────────────────────────────────────────────────

    #[test]
    fn test_format_specifiers() {
        let f = FormatFunc;
        let result = f
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("%d %s")),
                SqliteValue::Integer(42),
                SqliteValue::Text(SmallText::from_string("hello")),
            ])
            .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string("42 hello"))
        );
    }

    #[test]
    fn test_format_n_noop() {
        let f = FormatFunc;
        // %n should not crash or do anything
        let result = f
            .invoke(&[SqliteValue::Text(SmallText::from_string("before%nafter"))])
            .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string("beforeafter"))
        );
    }

    #[test]
    fn test_format_literal_percent_honors_width() {
        // bd-g27fn: a literal `%` conversion honors the field width, space-padded
        // and right/left-justified (the `0` flag pads with spaces since `%` is
        // non-numeric). Oracle: sqlite3 3.46.1.
        let f = FormatFunc;
        let fmt = |spec: &str| -> String {
            match f
                .invoke(&[SqliteValue::Text(SmallText::from_string(spec))])
                .unwrap()
            {
                SqliteValue::Text(s) => s.as_str().to_owned(),
                other => panic!("expected text, got {other:?}"),
            }
        };
        assert_eq!(fmt("%%"), "%");
        assert_eq!(fmt("%5%"), "    %");
        assert_eq!(fmt("%-5%"), "%    ");
        assert_eq!(fmt("%05%"), "    %");
        assert_eq!(fmt("[%3%]"), "[  %]");
    }

    #[test]
    fn test_format_alternate_form_hex_octal() {
        // bd-w54bm: `#` flag prefixes 0x/0X (hex) or 0 (octal) for nonzero values.
        let cases: &[(&str, i64, &str)] = &[
            ("%#x", 255, "0xff"),
            ("%#X", 255, "0XFF"),
            ("%#o", 64, "0100"),
            ("%#x", 0, "0"),        // zero gets no prefix
            ("%#o", 0, "0"),        // zero gets no prefix
            ("%#5x", 255, " 0xff"), // prefix counts toward space pad
            ("%#8x", 255, "    0xff"),
            ("%#08x", 255, "0x000000ff"), // zero pad pads digits, prefix outside
            ("%-#8x", 255, "0xff    "),   // '-' (no '0') -> space pad, left aligned
            ("%-08x", 255, "000000ff"),   // '-' does NOT override '0' in SQLite
            ("%#08o", 64, "000000100"),
            ("%#x", -1, "0xffffffffffffffff"),
        ];
        for (fmt, arg, want) in cases {
            let f = FormatFunc;
            let result = f
                .invoke(&[
                    SqliteValue::Text(SmallText::from_string(*fmt)),
                    SqliteValue::Integer(*arg),
                ])
                .unwrap();
            assert_eq!(
                result,
                SqliteValue::Text(SmallText::from_string((*want).to_owned())),
                "format({fmt:?}, {arg})"
            );
        }
    }

    /// SQLite 3.54 %j / %J, every expectation run on the bundled 3.54.1
    /// (2026-11-11).
    #[test]
    fn test_printf_json_string_conversions() {
        let f = FormatFunc;
        let txt = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let run = |args: &[SqliteValue]| -> Vec<u8> { out_bytes(&f.invoke(args).unwrap()) };
        // Short escapes, lowercase \u00xx for the rest, `"` and `\` escaped;
        // `/` and DEL are not.
        let controls = SqliteValue::Text(SmallText::from_bytes(b"\x01\x08\t\n\x0B\x0C\r\x1F\x1B"));
        assert_eq!(
            run(&[txt("%j"), controls]),
            b"\\u0001\\b\\t\\n\\u000b\\f\\r\\u001f\\u001b".to_vec()
        );
        assert_eq!(
            run(&[txt("%J"), txt("\"\\/\x7F")]),
            b"\"\\\"\\\\/\x7F\"".to_vec()
        );
        // Width pads the literal, precision cuts the input (bytes, or code
        // points with `!`), and the #, 0 and + flags change nothing.
        assert_eq!(
            run(&[
                txt("[%8J][%-8J][%.2J][%!.2J]"),
                txt("ab"),
                txt("ab"),
                txt("abcd"),
                txt("éèx")
            ]),
            "[    \"ab\"][\"ab\"    ][\"ab\"][\"éè\"]"
                .as_bytes()
                .to_vec()
        );
        assert_eq!(
            run(&[txt("%#J|%0J|%+5J"), txt("x"), txt("y"), txt("z")]),
            b"\"x\"|\"y\"|  \"z\"".to_vec()
        );
        // Non-text arguments use their text; the input stops at a NUL.
        assert_eq!(
            run(&[
                txt("[%J][%J][%J][%J]"),
                SqliteValue::Integer(255),
                SqliteValue::Float(1.5),
                SqliteValue::Blob(b"A".to_vec().into()),
                SqliteValue::Text(SmallText::from_bytes(b"a\0b")),
            ]),
            b"[\"255\"][\"1.5\"][\"A\"][\"a\"]".to_vec()
        );
        // NULL: nothing for %j, `null` for %J (also for a missing argument).
        assert_eq!(run(&[txt("[%j]"), SqliteValue::Null]), b"[]".to_vec());
        assert_eq!(run(&[txt("%J")]), b"null".to_vec());
        assert_eq!(run(&[txt("%J"), SqliteValue::Null]), b"null".to_vec());
    }

    #[test]
    fn test_format_empty_string_is_empty_text() {
        // SQLite 3.54 (`sqlite3_result_str`): an empty format, or one whose
        // first byte is NUL, yields empty TEXT like any format that renders
        // nothing (through 3.53 it was NULL, bd-13ivh). Only a NULL format or no
        // arguments is NULL.
        let f = FormatFunc;
        let empty = SqliteValue::Text(SmallText::from_string(String::new()));
        assert_eq!(
            f.invoke(&[SqliteValue::Text(SmallText::from_string(""))])
                .unwrap(),
            empty
        );
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("")),
                SqliteValue::Integer(1),
            ])
            .unwrap(),
            empty
        );
        assert_eq!(
            f.invoke(&[SqliteValue::Blob(vec![0x00, 0x25, 0x73].into())])
                .unwrap(),
            empty
        );
        assert_eq!(f.invoke(&[SqliteValue::Null]).unwrap(), SqliteValue::Null);
        assert_eq!(f.invoke(&[]).unwrap(), SqliteValue::Null);
        // Non-empty format rendering to empty output is still TEXT, not NULL.
        assert_eq!(
            f.invoke(&[
                SqliteValue::Text(SmallText::from_string("%s")),
                SqliteValue::Null,
            ])
            .unwrap(),
            SqliteValue::Text(SmallText::from_string(String::new()))
        );
    }

    // ── sqlite_version ───────────────────────────────────────────────────

    #[test]
    fn test_sqlite_version_format() {
        let result = SqliteVersionFunc.invoke(&[]).unwrap();
        match result {
            SqliteValue::Text(v) => {
                assert_eq!(v.split('.').count(), 3, "version must be N.N.N format");
            }
            other => unreachable!("expected text, got {other:?}"),
        }
    }

    #[test]
    fn test_sqlite_compileoption_used_matches_sqlite_prefix_and_value_options() {
        let func = SqliteCompileoptionUsedFunc;
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Text(SmallText::from_string("THREADSAFE"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
        let expected_icu_enabled = i64::from(cfg!(feature = "ext-icu"));
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Text(SmallText::from_string("SQLITE_ENABLE_ICU"))
            )
            .unwrap(),
            SqliteValue::Integer(expected_icu_enabled)
        );
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Text(SmallText::from_string("sqlite_enable_icu"))
            )
            .unwrap(),
            SqliteValue::Integer(expected_icu_enabled)
        );
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Text(SmallText::from_string("OMIT_LOAD_EXTENSION"))
            )
            .unwrap(),
            SqliteValue::Integer(1)
        );
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Text(SmallText::from_string("ENABLE_FTS3"))
            )
            .unwrap(),
            SqliteValue::Integer(0)
        );
        assert_eq!(
            invoke1(&func, SqliteValue::Null).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_compileoption_used_text_args() {
        use std::hint::black_box;
        use std::time::Instant;

        const INVOCATIONS: usize = 1_000_000;
        const REPEATS: usize = 7;

        let f = SqliteCompileoptionUsedFunc;
        let present_args = [SqliteValue::Text(SmallText::from_string(
            "SQLITE_ENABLE_ICU",
        ))];
        let absent_args = [SqliteValue::Text(SmallText::from_string(
            "ENABLE_NOT_PRESENT",
        ))];

        let mut present_best_ns = u128::MAX;
        let mut absent_best_ns = u128::MAX;
        let mut checksum = 0i64;
        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(present_args.as_slice()))
                        .expect("compileoption present benchmark invocation must succeed"),
                );
                if let SqliteValue::Integer(value) = result {
                    checksum = checksum.wrapping_add(value);
                }
            }
            present_best_ns = present_best_ns.min(started.elapsed().as_nanos());

            let started = Instant::now();
            for _ in 0..INVOCATIONS {
                let result = black_box(
                    f.invoke(black_box(absent_args.as_slice()))
                        .expect("compileoption absent benchmark invocation must succeed"),
                );
                if let SqliteValue::Integer(value) = result {
                    checksum = checksum.wrapping_add(value);
                }
            }
            absent_best_ns = absent_best_ns.min(started.elapsed().as_nanos());
        }

        println!(
            "compileoption_used_text_args invocations={INVOCATIONS} repeats={REPEATS} present_best_ns={present_best_ns} absent_best_ns={absent_best_ns} checksum={checksum}"
        );
    }

    #[test]
    fn test_sqlite_compileoption_get_enumerates_canonical_option_list() {
        let func = SqliteCompileoptionGetFunc;
        for (index, option) in sqlite_compile_options().iter().enumerate() {
            assert_eq!(
                invoke1(&func, SqliteValue::Integer(index as i64)).unwrap(),
                SqliteValue::Text(SmallText::new(option))
            );
        }
        assert_eq!(
            invoke1(&func, SqliteValue::Integer(-1)).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            invoke1(
                &func,
                SqliteValue::Integer(sqlite_compile_options().len() as i64)
            )
            .unwrap(),
            SqliteValue::Null
        );
    }

    // ── register_builtins ────────────────────────────────────────────────

    #[test]
    fn test_register_builtins_all_present() {
        let mut registry = FunctionRegistry::new();
        register_builtins(&mut registry);

        // Spot-check key functions are registered
        assert!(registry.find_scalar("abs", 1).is_some());
        assert!(registry.find_scalar("typeof", 1).is_some());
        assert!(registry.find_scalar("length", 1).is_some());
        assert!(registry.find_scalar("lower", 1).is_some());
        assert!(registry.find_scalar("upper", 1).is_some());
        assert!(registry.find_scalar("hex", 1).is_some());
        assert!(registry.find_scalar("coalesce", 3).is_some());
        assert!(registry.find_scalar("concat", 2).is_some());
        assert!(registry.find_scalar("like", 2).is_some());
        assert!(registry.find_scalar("glob", 2).is_some());
        assert!(registry.find_scalar("round", 1).is_some());
        assert!(registry.find_scalar("substr", 2).is_some());
        assert!(registry.find_scalar("substring", 3).is_some());
        assert!(registry.find_scalar("sqlite_version", 0).is_some());
        assert!(registry.find_scalar("iif", 3).is_some());
        assert!(registry.find_scalar("if", 3).is_some());
        assert!(registry.find_scalar("format", 1).is_some());
        assert!(registry.find_scalar("printf", 1).is_some());
        assert!(registry.find_scalar("max", 2).is_some());
        assert!(registry.find_scalar("min", 2).is_some());
        assert!(registry.find_scalar("sign", 1).is_some());
        assert!(registry.find_scalar("random", 0).is_some());

        // Newer SQLite scalar functions (3.41+)
        assert!(registry.find_scalar("concat_ws", 3).is_some());
        assert!(registry.find_scalar("octet_length", 1).is_some());
        assert!(registry.find_scalar("unhex", 1).is_some());
        assert!(registry.find_scalar("timediff", 2).is_some());
        assert!(registry.find_scalar("unistr", 1).is_some());
        assert!(registry.find_scalar("unistr_quote", 1).is_some());

        // Percentile family enabled by default.
        assert!(registry.find_aggregate("median", 1).is_some());
        assert!(registry.find_aggregate("percentile", 2).is_some());
        assert!(registry.find_aggregate("percentile_cont", 2).is_some());
        assert!(registry.find_aggregate("percentile_disc", 2).is_some());

        // Loadable extensions are not exposed as SQL function by default.
        assert!(registry.find_scalar("load_extension", 1).is_none());
        assert!(registry.find_scalar("load_extension", 2).is_none());
    }

    #[test]
    fn test_register_builtins_rejects_invalid_variadic_arities() {
        let mut registry = FunctionRegistry::new();
        register_builtins(&mut registry);

        for (name, too_few, valid, too_many) in [
            ("coalesce", 1, 2, None),
            ("concat", 0, 1, None),
            ("concat_ws", 1, 2, None),
            ("trim", 0, 1, Some(3)),
            ("ltrim", 0, 1, Some(3)),
            ("rtrim", 0, 1, Some(3)),
            ("round", 0, 1, Some(3)),
            ("unhex", 0, 1, Some(3)),
            ("substr", 1, 2, Some(4)),
            ("substring", 1, 2, Some(4)),
            ("max", 0, 1, None),
            ("min", 0, 1, None),
        ] {
            assert_wrong_arg_count(&registry, name, too_few);
            assert!(
                registry.find_scalar(name, valid).is_some(),
                "{name}/{valid} should resolve"
            );
            if let Some(arity) = too_many {
                assert_wrong_arg_count(&registry, name, arity);
            }
        }

        assert!(registry.find_scalar("char", 0).is_some());
        assert!(registry.find_scalar("format", 0).is_some());
        assert!(registry.find_scalar("printf", 0).is_some());
    }

    #[test]
    fn test_e2e_registry_invoke_through_lookup() {
        let mut registry = FunctionRegistry::new();
        register_builtins(&mut registry);

        // Look up abs, invoke it
        let abs = registry.find_scalar("ABS", 1).unwrap();
        assert_eq!(
            abs.invoke(&[SqliteValue::Integer(-42)]).unwrap(),
            SqliteValue::Integer(42)
        );

        // Look up typeof, invoke it
        let typeof_fn = registry.find_scalar("typeof", 1).unwrap();
        assert_eq!(
            typeof_fn
                .invoke(&[SqliteValue::Text(SmallText::from_string("hello"))])
                .unwrap(),
            SqliteValue::Text(SmallText::from_string("text"))
        );

        // Look up coalesce (variadic), invoke with 4 args
        let coalesce = registry.find_scalar("COALESCE", 4).unwrap();
        assert_eq!(
            coalesce
                .invoke(&[
                    SqliteValue::Null,
                    SqliteValue::Null,
                    SqliteValue::Integer(42),
                    SqliteValue::Integer(99),
                ])
                .unwrap(),
            SqliteValue::Integer(42)
        );
    }

    // ── bd-13r.8: Non-Deterministic Function Evaluation Semantics ──

    #[test]
    fn test_nondeterministic_functions_flagged() {
        // These functions MUST be marked non-deterministic to prevent
        // unsafe planner optimizations (hoisting, CSE).
        assert!(!RandomFunc.is_deterministic());
        assert!(!RandomblobFunc.is_deterministic());
        assert!(!ChangesFunc.is_deterministic());
        assert!(!TotalChangesFunc.is_deterministic());
        assert!(!LastInsertRowidFunc.is_deterministic());
        assert!(!SqliteVersionFunc.is_deterministic());
        assert!(!SqliteSourceIdFunc.is_deterministic());
        assert!(!SqliteCompileoptionUsedFunc.is_deterministic());
        assert!(!SqliteCompileoptionGetFunc.is_deterministic());
    }

    #[test]
    fn test_deterministic_functions_flagged() {
        // Deterministic functions are safe for constant folding/CSE.
        assert!(AbsFunc.is_deterministic());
        assert!(LengthFunc.is_deterministic());
        assert!(TypeofFunc.is_deterministic());
        assert!(UpperFunc.is_deterministic());
        assert!(LowerFunc.is_deterministic());
        assert!(HexFunc.is_deterministic());
        assert!(CoalesceFunc.is_deterministic());
        assert!(IifFunc.is_deterministic());
    }

    #[test]
    fn test_random_produces_different_values() {
        // random() should produce different values on successive calls
        // (verifying per-call evaluation, not constant folding).
        let a = RandomFunc.invoke(&[]).unwrap();
        let b = RandomFunc.invoke(&[]).unwrap();
        // With overwhelming probability, two random i64 values differ.
        // If they're ever equal, it's a 1-in-2^64 coincidence.
        assert_ne!(a.as_integer(), b.as_integer());
    }

    #[test]
    fn test_registry_nondeterministic_lookup() {
        let mut registry = FunctionRegistry::default();
        register_builtins(&mut registry);

        // Non-deterministic functions should be findable and flagged.
        let random = registry.find_scalar("random", 0).unwrap();
        assert!(!random.is_deterministic());

        let changes = registry.find_scalar("changes", 0).unwrap();
        assert!(!changes.is_deterministic());

        let lir = registry.find_scalar("last_insert_rowid", 0).unwrap();
        assert!(!lir.is_deterministic());

        for (name, num_args) in [
            ("sqlite_version", 0),
            ("sqlite_source_id", 0),
            ("sqlite_compileoption_used", 1),
            ("sqlite_compileoption_get", 1),
        ] {
            assert_eq!(
                registry.scalar_is_deterministic(name, num_args),
                Some(false),
                "{name} must publish non-deterministic registry metadata"
            );
        }

        // Deterministic function check.
        let abs = registry.find_scalar("abs", 1).unwrap();
        assert!(abs.is_deterministic());
    }

    #[test]
    fn test_registry_builtin_query_constancy_metadata() {
        use crate::{ScalarQueryConstancy, ScalarSchemaSafety};

        let mut registry = FunctionRegistry::default();
        register_builtins(&mut registry);

        for (name, num_args) in [
            ("sqlite_version", 0),
            ("sqlite_source_id", 0),
            ("sqlite_compileoption_used", 1),
            ("sqlite_compileoption_get", 1),
        ] {
            let resolved = registry.resolve_scalar(name, num_args).unwrap();
            assert_eq!(resolved.schema_safety(), ScalarSchemaSafety::Never);
            assert_eq!(
                resolved.query_constancy(),
                ScalarQueryConstancy::SlowChanging,
                "{name}/{num_args} must match SQLite's slow-changing metadata"
            );
        }

        for (name, num_args) in [
            ("date", 0),
            ("time", 0),
            ("datetime", 0),
            ("julianday", 0),
            ("unixepoch", 0),
            ("strftime", 1),
            ("timediff", 2),
        ] {
            let resolved = registry.resolve_scalar(name, num_args).unwrap();
            assert_eq!(
                resolved.schema_safety(),
                ScalarSchemaSafety::DateTimeConditional
            );
            assert_eq!(
                resolved.query_constancy(),
                ScalarQueryConstancy::SlowChanging,
                "{name}/{num_args} must be query-constant despite conditional schema safety"
            );
        }

        for (name, num_args) in [
            ("random", 0),
            ("randomblob", 1),
            ("changes", 0),
            ("total_changes", 0),
            ("last_insert_rowid", 0),
        ] {
            assert_eq!(
                registry
                    .resolve_scalar(name, num_args)
                    .unwrap()
                    .query_constancy(),
                ScalarQueryConstancy::Volatile,
                "{name}/{num_args} must remain volatile"
            );
        }

        for (name, num_args) in [("abs", 1), ("like", 2), ("like", 3), ("glob", 2)] {
            assert_eq!(
                registry
                    .resolve_scalar(name, num_args)
                    .unwrap()
                    .query_constancy(),
                ScalarQueryConstancy::Constant,
                "{name}/{num_args} must remain constant"
            );
        }

        for (name, num_args) in [
            ("sqlite_version", 1),
            ("sqlite_compileoption_used", 0),
            ("like", 1),
            ("like", 4),
            ("glob", 1),
        ] {
            assert_eq!(
                registry
                    .resolve_scalar(name, num_args)
                    .unwrap()
                    .query_constancy(),
                ScalarQueryConstancy::Volatile,
                "{name}/{num_args} wrong-arity sentinel must fail closed"
            );
        }
    }
}
