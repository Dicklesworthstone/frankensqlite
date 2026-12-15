//! Miscellaneous extensions: generate_series, decimal, uuid, ieee754 (§14.7).
//!
//! Provides four independent extension families:
//!
//! 1. **generate_series(START \[, STOP [, STEP]])**: virtual table that
//!    generates a sequence of integers, commonly used in joins and CTEs.
//!
//! 2. **Decimal arithmetic**: exact string-based decimal operations that avoid
//!    floating-point precision loss. Functions: `decimal`, `decimal_add`,
//!    `decimal_sub`, `decimal_mul`, `decimal_cmp`, `decimal_exp`, `decimal_pow2`.
//!
//! 3. **UUID generation**: `uuid()` generates random UUID v4 strings;
//!    `uuid_str` and `uuid_blob` turn a UUID given as text or as a 16-byte
//!    blob into its string or blob form, and return NULL for anything else.
//!
//! 4. **IEEE 754** decomposition, composition and binary64 bit conversions.

mod decimal_ext;
mod series_scan;

use std::cmp::Ordering;
use std::sync::Arc;

use fsqlite_error::{FrankenError, Result};
use fsqlite_func::FunctionRegistry;
use fsqlite_func::collation::CollationRegistry;
use fsqlite_func::scalar::ScalarFunction;
use fsqlite_func::vtab::{
    ColumnContext, IndexInfo, VirtualTable, VirtualTableCursor, VtabModuleMetadata,
};

pub use decimal_ext::DecimalCollation;
use fsqlite_types::cx::Cx;
use fsqlite_types::value::{SmallText, SqliteValue};
use rand::Rng;
use tracing::{debug, info};

#[must_use]
pub const fn extension_name() -> &'static str {
    "misc"
}

// ══════════════════════════════════════════════════════════════════════
// generate_series virtual table
// ══════════════════════════════════════════════════════════════════════

/// Virtual table that generates a sequence of integers.
///
/// Usage: `SELECT value FROM generate_series(1, 10)` produces rows 1..=10.
/// `START` is required, `STOP` defaults to `4294967295`, `STEP` defaults to
/// `1`, and `STEP=0` is treated as `1` to match SQLite.
pub struct GenerateSeriesTable;

const GENERATE_SERIES_DEFAULT_STOP: i64 = u32::MAX as i64;

const fn normalize_generate_series_step(step: i64) -> i64 {
    if step == 0 { 1 } else { step }
}

impl VirtualTable for GenerateSeriesTable {
    type Cursor = GenerateSeriesCursor;

    /// Stock's `seriesConnect` flags the module `SQLITE_VTAB_INNOCUOUS`, so
    /// views and triggers read it with `PRAGMA trusted_schema` OFF (bd-4xgk8).
    fn module_metadata(_args: &[&str]) -> VtabModuleMetadata {
        VtabModuleMetadata::innocuous()
    }

    /// Stock declares `value, start HIDDEN, stop HIDDEN, step HIDDEN`, all
    /// typeless, so a named instance can constrain the hidden arguments.
    fn column_info(_args: &[&str]) -> Vec<(String, char)> {
        ["value", "start", "stop", "step"]
            .into_iter()
            .map(|name| (name.to_owned(), 'A'))
            .collect()
    }

    fn hidden_column_names(_args: &[&str]) -> Vec<String> {
        ["start", "stop", "step"]
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    fn create(_cx: &Cx, _args: &[&str]) -> Result<Self> {
        Ok(Self)
    }

    fn connect(_cx: &Cx, _args: &[&str]) -> Result<Self> {
        Ok(Self)
    }

    fn best_index(&self, info: &mut IndexInfo) -> Result<()> {
        series_scan::best_index(info)
    }

    fn open(&self) -> Result<Self::Cursor> {
        Ok(GenerateSeriesCursor {
            current: 0,
            start: 0,
            stop: 0,
            step: 1,
            done: true,
            scan_end: 0,
            scan_step: 1,
            rows_until_checkpoint: 0,
        })
    }
}

/// Cursor for iterating over a generated integer series.
pub struct GenerateSeriesCursor {
    current: i64,
    start: i64,
    stop: i64,
    step: i64,
    done: bool,
    // Scan bounds/order may differ from the original hidden column values.
    scan_end: i64,
    // Reversing i64::MIN needs the positive stride 2^63.
    scan_step: i128,
    // Rows to produce before the next cancellation checkpoint. A checkpoint
    // reads the clock and takes a lock, so it runs once per batch of rows
    // rather than on every row; 0 means "check on the next row".
    rows_until_checkpoint: u16,
}

impl GenerateSeriesCursor {
    /// Initialize the cursor from explicit start/stop/step values.
    #[allow(clippy::similar_names)]
    pub fn init(&mut self, start: i64, stop: i64, step: i64) -> Result<()> {
        let step = normalize_generate_series_step(step);
        self.start = start;
        self.current = start;
        self.stop = stop;
        self.step = step;
        self.scan_end = stop;
        self.scan_step = i128::from(step);
        self.done = if step > 0 { start > stop } else { start < stop };
        debug!(start, stop, step, "generate_series: initialized cursor");
        Ok(())
    }
}

impl VirtualTableCursor for GenerateSeriesCursor {
    fn filter(
        &mut self,
        cx: &Cx,
        idx_num: i32,
        idx_str: Option<&str>,
        args: &[SqliteValue],
    ) -> Result<()> {
        series_scan::filter(self, cx, idx_num, idx_str, args)
    }

    fn next(&mut self, cx: &Cx) -> Result<()> {
        series_scan::next(self, cx)
    }

    fn eof(&self) -> bool {
        self.done
    }

    fn column(&self, ctx: &mut ColumnContext, col: i32) -> Result<()> {
        if self.done {
            ctx.set_value(SqliteValue::Null);
            return Ok(());
        }

        let val = match col {
            0 => SqliteValue::Integer(self.current),
            1 => SqliteValue::Integer(self.start),
            2 => SqliteValue::Integer(self.stop),
            3 => SqliteValue::Integer(self.step),
            _ => SqliteValue::Null,
        };
        ctx.set_value(val);
        Ok(())
    }

    fn rowid(&self) -> Result<i64> {
        Ok(if self.done { 0 } else { self.current })
    }
}
// ══════════════════════════════════════════════════════════════════════
// Decimal extension — exact string-based arithmetic
// ══════════════════════════════════════════════════════════════════════
/// Normalize a decimal string to canonical form.
///
/// Strips leading zeros (except the one before the decimal point),
/// ensures there's at least a "0" if the integer part is empty.
fn decimal_normalize(s: &str) -> Option<String> {
    let (negative, int_digits, frac_digits) = parse_decimal(s)?;
    Some(format_decimal(negative, &int_digits, &frac_digits))
}

/// Parse a decimal string into (negative, integer_digits, fractional_digits).
fn parse_decimal(s: &str) -> Option<(bool, Vec<u8>, Vec<u8>)> {
    decimal_ext::parse_decimal(s)
}

/// Add two non-negative decimal digit sequences (aligned by decimal point).
///
/// Returns (integer_digits, fractional_digits) of the sum.
fn add_unsigned(int_a: &[u8], frac_a: &[u8], int_b: &[u8], frac_b: &[u8]) -> (Vec<u8>, Vec<u8>) {
    // Pad fractional parts to equal length
    let frac_len = frac_a.len().max(frac_b.len());
    let mut fa: Vec<u8> = frac_a.to_vec();
    fa.resize(frac_len, 0);
    let mut fb: Vec<u8> = frac_b.to_vec();
    fb.resize(frac_len, 0);

    // Add fractional part right-to-left
    let mut carry: u8 = 0;
    let mut frac_result = vec![0u8; frac_len];
    for i in (0..frac_len).rev() {
        let sum = fa[i] + fb[i] + carry;
        frac_result[i] = sum % 10;
        carry = sum / 10;
    }

    // Pad integer parts to equal length
    let int_len = int_a.len().max(int_b.len());
    let mut ia = vec![0u8; int_len - int_a.len()];
    ia.extend_from_slice(int_a);
    let mut ib = vec![0u8; int_len - int_b.len()];
    ib.extend_from_slice(int_b);

    // Add integer part right-to-left
    let mut int_result = vec![0u8; int_len];
    for i in (0..int_len).rev() {
        let sum = ia[i] + ib[i] + carry;
        int_result[i] = sum % 10;
        carry = sum / 10;
    }
    if carry > 0 {
        int_result.insert(0, carry);
    }

    (int_result, frac_result)
}

/// Subtract unsigned b from unsigned a (assumes a >= b).
fn sub_unsigned(int_a: &[u8], frac_a: &[u8], int_b: &[u8], frac_b: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let frac_len = frac_a.len().max(frac_b.len());
    let mut fa: Vec<u8> = frac_a.to_vec();
    fa.resize(frac_len, 0);
    let mut fb: Vec<u8> = frac_b.to_vec();
    fb.resize(frac_len, 0);

    let mut borrow: i16 = 0;
    let mut frac_result = vec![0u8; frac_len];
    for i in (0..frac_len).rev() {
        let diff = i16::from(fa[i]) - i16::from(fb[i]) - borrow;
        if diff < 0 {
            frac_result[i] = u8::try_from(diff + 10).unwrap_or(0);
            borrow = 1;
        } else {
            frac_result[i] = u8::try_from(diff).unwrap_or(0);
            borrow = 0;
        }
    }

    let int_len = int_a.len().max(int_b.len());
    let mut ia = vec![0u8; int_len - int_a.len()];
    ia.extend_from_slice(int_a);
    let mut ib = vec![0u8; int_len - int_b.len()];
    ib.extend_from_slice(int_b);

    let mut int_result = vec![0u8; int_len];
    for i in (0..int_len).rev() {
        let diff = i16::from(ia[i]) - i16::from(ib[i]) - borrow;
        if diff < 0 {
            int_result[i] = u8::try_from(diff + 10).unwrap_or(0);
            borrow = 1;
        } else {
            int_result[i] = u8::try_from(diff).unwrap_or(0);
            borrow = 0;
        }
    }

    (int_result, frac_result)
}

/// Compare two unsigned decimal values.
fn cmp_unsigned(int_a: &[u8], frac_a: &[u8], int_b: &[u8], frac_b: &[u8]) -> Ordering {
    // Compare by number of significant integer digits first
    let ia = strip_leading_zeros(int_a);
    let ib = strip_leading_zeros(int_b);

    match ia.len().cmp(&ib.len()) {
        Ordering::Equal => {}
        ord => return ord,
    }

    // Same length integer parts — compare digit by digit
    for (a, b) in ia.iter().zip(ib.iter()) {
        match a.cmp(b) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }

    // Integer parts equal — compare fractional parts
    let frac_len = frac_a.len().max(frac_b.len());
    for i in 0..frac_len {
        let a = frac_a.get(i).copied().unwrap_or(0);
        let b = frac_b.get(i).copied().unwrap_or(0);
        match a.cmp(&b) {
            Ordering::Equal => {}
            ord => return ord,
        }
    }

    Ordering::Equal
}

fn strip_leading_zeros(digits: &[u8]) -> &[u8] {
    let start = digits.iter().position(|&d| d != 0).unwrap_or(digits.len());
    if start == digits.len() {
        // All zeros — return single zero
        &digits[digits.len().saturating_sub(1)..]
    } else {
        &digits[start..]
    }
}

/// Format digit vectors back to a decimal string.
fn format_decimal(negative: bool, int_digits: &[u8], frac_digits: &[u8]) -> String {
    let int_str: String = strip_leading_zeros(int_digits)
        .iter()
        .map(|d| char::from(b'0' + d))
        .collect();
    let int_str = if int_str.is_empty() {
        "0".to_owned()
    } else {
        int_str
    };

    // Trim trailing zeros from fractional part
    let frac_end = frac_digits
        .iter()
        .rposition(|&d| d != 0)
        .map_or(0, |p| p + 1);
    let frac = &frac_digits[..frac_end];

    let result = if frac.is_empty() {
        int_str
    } else {
        let frac_str: String = frac.iter().map(|d| char::from(b'0' + d)).collect();
        format!("{int_str}.{frac_str}")
    };

    if negative && result != "0" {
        format!("-{result}")
    } else {
        result
    }
}

/// Perform decimal addition: a + b.
fn decimal_add_impl(a: &str, b: &str) -> Option<String> {
    let (neg_a, int_a, frac_a) = parse_decimal(a)?;
    let (neg_b, int_b, frac_b) = parse_decimal(b)?;

    let result = match (neg_a, neg_b) {
        (false, false) => {
            let (ir, fr) = add_unsigned(&int_a, &frac_a, &int_b, &frac_b);
            format_decimal(false, &ir, &fr)
        }
        (true, true) => {
            let (ir, fr) = add_unsigned(&int_a, &frac_a, &int_b, &frac_b);
            format_decimal(true, &ir, &fr)
        }
        (false, true) => {
            // a - |b|
            match cmp_unsigned(&int_a, &frac_a, &int_b, &frac_b) {
                Ordering::Less => {
                    let (ir, fr) = sub_unsigned(&int_b, &frac_b, &int_a, &frac_a);
                    format_decimal(true, &ir, &fr)
                }
                Ordering::Equal => "0".to_owned(),
                Ordering::Greater => {
                    let (ir, fr) = sub_unsigned(&int_a, &frac_a, &int_b, &frac_b);
                    format_decimal(false, &ir, &fr)
                }
            }
        }
        (true, false) => {
            // -|a| + b = b - |a|
            match cmp_unsigned(&int_b, &frac_b, &int_a, &frac_a) {
                Ordering::Less => {
                    let (ir, fr) = sub_unsigned(&int_a, &frac_a, &int_b, &frac_b);
                    format_decimal(true, &ir, &fr)
                }
                Ordering::Equal => "0".to_owned(),
                Ordering::Greater => {
                    let (ir, fr) = sub_unsigned(&int_b, &frac_b, &int_a, &frac_a);
                    format_decimal(false, &ir, &fr)
                }
            }
        }
    };
    Some(result)
}

/// Perform decimal subtraction: a - b.
fn decimal_sub_impl(a: &str, b: &str) -> Option<String> {
    let b_str = b.trim();
    if b_str.is_empty() {
        return None;
    }
    // a - b = a + (-b)
    let neg_b = if let Some(stripped) = b_str.strip_prefix('-') {
        stripped.to_owned()
    } else if let Some(stripped) = b_str.strip_prefix('+') {
        format!("-{stripped}")
    } else {
        format!("-{b_str}")
    };
    decimal_add_impl(a, &neg_b)
}

/// Perform decimal multiplication: a * b.
fn decimal_mul_impl(a: &str, b: &str) -> Option<String> {
    let (neg_a, int_a, frac_a) = parse_decimal(a)?;
    let (neg_b, int_b, frac_b) = parse_decimal(b)?;

    let result_negative = neg_a != neg_b;
    let frac_places = frac_a.len() + frac_b.len();

    // Combine integer and fractional into a single digit sequence
    let mut digits_a: Vec<u8> = int_a;
    digits_a.extend_from_slice(&frac_a);
    let mut digits_b: Vec<u8> = int_b;
    digits_b.extend_from_slice(&frac_b);

    // Grade-school multiplication
    let len_a = digits_a.len();
    let len_b = digits_b.len();
    let mut product = vec![0u16; len_a + len_b];

    for (i, &da) in digits_a.iter().enumerate().rev() {
        for (j, &db) in digits_b.iter().enumerate().rev() {
            let pos = i + j + 1;
            product[pos] += u16::from(da) * u16::from(db);
            product[i + j] += product[pos] / 10;
            product[pos] %= 10;
        }
    }

    // Convert to u8
    // Each cell is guaranteed to be 0-9 after carry propagation
    let product: Vec<u8> = product
        .iter()
        .map(|&d| u8::try_from(d).unwrap_or(0))
        .collect();

    // Split at decimal point
    let total_len = product.len();
    let int_end = total_len.saturating_sub(frac_places);
    let int_digits = &product[..int_end];
    let frac_digits = &product[int_end..];

    Some(format_decimal(result_negative, int_digits, frac_digits))
}

/// Compare two decimal values, returning -1, 0, or 1.
fn decimal_cmp_impl(a: &str, b: &str) -> Option<i64> {
    let (neg_a, int_a, frac_a) = parse_decimal(a)?;
    let (neg_b, int_b, frac_b) = parse_decimal(b)?;

    let a_is_zero = int_a.iter().all(|&d| d == 0) && frac_a.iter().all(|&d| d == 0);
    let b_is_zero = int_b.iter().all(|&d| d == 0) && frac_b.iter().all(|&d| d == 0);

    if a_is_zero && b_is_zero {
        return Some(0);
    }

    let result = match (neg_a && !a_is_zero, neg_b && !b_is_zero) {
        (true, false) => -1,
        (false, true) => 1,
        (true, true) => {
            // Both negative — larger magnitude is smaller
            match cmp_unsigned(&int_a, &frac_a, &int_b, &frac_b) {
                Ordering::Less => 1,
                Ordering::Equal => 0,
                Ordering::Greater => -1,
            }
        }
        (false, false) => match cmp_unsigned(&int_a, &frac_a, &int_b, &frac_b) {
            Ordering::Less => -1,
            Ordering::Equal => 0,
            Ordering::Greater => 1,
        },
    };
    Some(result)
}

// ── Decimal scalar functions ─────────────────────────────────────────

/// `decimal(X)` — convert a value to canonical decimal text.
pub struct DecimalFunc;

impl ScalarFunction for DecimalFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 1 {
            return Err(FrankenError::internal(
                "decimal requires exactly 1 argument",
            ));
        }
        if args[0].is_null() {
            return Ok(SqliteValue::Null);
        }
        // REAL and eight-byte BLOB inputs describe a binary64 value, not
        // its rounded display text. Preserve the legacy TEXT normalization
        // contract (including pass-through for malformed text) separately.
        if let SqliteValue::Text(text) = &args[0] {
            return Ok(decimal_normalize(text).map_or_else(
                || args[0].clone(),
                |value| SqliteValue::Text(SmallText::from_string(value)),
            ));
        }
        Ok(
            decimal_ext::value_to_decimal(&args[0]).map_or(SqliteValue::Null, |value| {
                SqliteValue::Text(SmallText::from_string(value))
            }),
        )
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "decimal"
    }
}

/// `decimal_add(X, Y)` — exact decimal addition.
pub struct DecimalAddFunc;

impl ScalarFunction for DecimalAddFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(FrankenError::internal(
                "decimal_add requires exactly 2 arguments",
            ));
        }
        if args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let a = args[0].to_text();
        let b = args[1].to_text();
        debug!(a = %a, b = %b, "decimal_add invoked");
        Ok(match decimal_add_impl(&a, &b) {
            Some(result) => SqliteValue::Text(SmallText::from_string(result)),
            None => SqliteValue::Null,
        })
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_add"
    }
}

/// `decimal_sub(X, Y)` — exact decimal subtraction.
pub struct DecimalSubFunc;

impl ScalarFunction for DecimalSubFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(FrankenError::internal(
                "decimal_sub requires exactly 2 arguments",
            ));
        }
        if args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let a = args[0].to_text();
        let b = args[1].to_text();
        debug!(a = %a, b = %b, "decimal_sub invoked");
        Ok(match decimal_sub_impl(&a, &b) {
            Some(result) => SqliteValue::Text(SmallText::from_string(result)),
            None => SqliteValue::Null,
        })
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_sub"
    }
}

/// `decimal_mul(X, Y)` — exact decimal multiplication.
pub struct DecimalMulFunc;

impl ScalarFunction for DecimalMulFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(FrankenError::internal(
                "decimal_mul requires exactly 2 arguments",
            ));
        }
        if args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let a = args[0].to_text();
        let b = args[1].to_text();
        debug!(a = %a, b = %b, "decimal_mul invoked");
        Ok(match decimal_mul_impl(&a, &b) {
            Some(result) => SqliteValue::Text(SmallText::from_string(result)),
            None => SqliteValue::Null,
        })
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_mul"
    }
}

/// `decimal_cmp(X, Y)` — compare two decimals, returning -1, 0, or 1.
pub struct DecimalCmpFunc;

impl ScalarFunction for DecimalCmpFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(FrankenError::internal(
                "decimal_cmp requires exactly 2 arguments",
            ));
        }
        if args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }
        let a = args[0].to_text();
        let b = args[1].to_text();
        debug!(a = %a, b = %b, "decimal_cmp invoked");
        Ok(match decimal_cmp_impl(&a, &b) {
            Some(result) => SqliteValue::Integer(result),
            None => SqliteValue::Null,
        })
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_cmp"
    }
}

// ══════════════════════════════════════════════════════════════════════
// UUID extension
// ══════════════════════════════════════════════════════════════════════

/// Generate a random UUID v4 string.
fn generate_uuid_v4() -> String {
    let mut bytes = [0u8; 16];
    rand::rng().fill_bytes(&mut bytes);

    // Set version (4) and variant (10xx)
    bytes[6] = (bytes[6] & 0x0F) | 0x40; // version 4
    bytes[8] = (bytes[8] & 0x3F) | 0x80; // variant 10xx

    blob_to_uuid_str(&bytes)
}

const fn uuid_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Parse UUID text as stock `sqlite3UuidStrToBlob` does: an optional `{`,
/// sixteen hex pairs each optionally preceded by one `-`, an optional `}`,
/// then the end. The text ends at its first NUL, as stock reads it through
/// a C string. Anything else is `None`.
fn uuid_str_to_blob(text: &[u8]) -> Option<[u8; 16]> {
    let end = text
        .iter()
        .position(|&byte| byte == 0)
        .unwrap_or(text.len());
    let mut rest = &text[..end];
    rest = rest.strip_prefix(b"{").unwrap_or(rest);
    let mut blob = [0u8; 16];
    for slot in &mut blob {
        rest = rest.strip_prefix(b"-").unwrap_or(rest);
        let [high, low, tail @ ..] = rest else {
            return None;
        };
        *slot = (uuid_hex_nibble(*high)? << 4) | uuid_hex_nibble(*low)?;
        rest = tail;
    }
    rest = rest.strip_prefix(b"}").unwrap_or(rest);
    rest.is_empty().then_some(blob)
}

/// The UUID `value` stands for, as stock `sqlite3UuidInputToBlob` reads it:
/// TEXT through [`uuid_str_to_blob`], or a BLOB of exactly 16 bytes. Any
/// other value, NULL included, is `None`, and `uuid_str()` and `uuid_blob()`
/// return NULL for it.
fn uuid_input_to_blob(value: &SqliteValue) -> Option<[u8; 16]> {
    match value {
        SqliteValue::Text(text) => uuid_str_to_blob(text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => <[u8; 16]>::try_from(&bytes[..]).ok(),
        _ => None,
    }
}

/// Format 16 bytes as a lowercase 8-4-4-4-12 UUID string.
fn blob_to_uuid_str(bytes: &[u8; 16]) -> String {
    const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut uuid = String::with_capacity(36);
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(index, 4 | 6 | 8 | 10) {
            uuid.push('-');
        }
        uuid.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        uuid.push(char::from(HEX_DIGITS[usize::from(byte & 0x0F)]));
    }
    uuid
}

// ── UUID scalar functions ────────────────────────────────────────────

/// `uuid()` — generate a random UUID v4 string.
pub struct UuidFunc;

impl ScalarFunction for UuidFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if !args.is_empty() {
            return Err(FrankenError::internal("uuid takes no arguments"));
        }
        let uuid = generate_uuid_v4();
        debug!(uuid = %uuid, "uuid() generated");
        Ok(SqliteValue::Text(SmallText::from_string(uuid)))
    }

    fn is_deterministic(&self) -> bool {
        false // each call returns a new UUID
    }

    fn num_args(&self) -> i32 {
        0
    }

    fn name(&self) -> &'static str {
        "uuid"
    }
}

/// `uuid_str(X)` — the canonical string form of a UUID given as a 16-byte
/// blob or as text, or NULL when `X` is neither a well-formed UUID text nor
/// a 16-byte blob.
pub struct UuidStrFunc;

impl ScalarFunction for UuidStrFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 1 {
            return Err(FrankenError::internal(
                "uuid_str requires exactly 1 argument",
            ));
        }
        let Some(blob) = uuid_input_to_blob(&args[0]) else {
            return Ok(SqliteValue::Null);
        };
        Ok(SqliteValue::Text(SmallText::from_string(blob_to_uuid_str(
            &blob,
        ))))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "uuid_str"
    }
}

/// `uuid_blob(X)` — the 16-byte blob form of a UUID given as text or as a
/// 16-byte blob, or NULL when `X` is neither.
pub struct UuidBlobFunc;

impl ScalarFunction for UuidBlobFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 1 {
            return Err(FrankenError::internal(
                "uuid_blob requires exactly 1 argument",
            ));
        }
        let Some(blob) = uuid_input_to_blob(&args[0]) else {
            return Ok(SqliteValue::Null);
        };
        Ok(SqliteValue::Blob(Arc::from(blob.as_slice())))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "uuid_blob"
    }
}

// ── IEEE 754 binary64 inspection ─────────────────────────────────────

#[derive(Clone, Copy)]
enum Ieee754 {
    Describe,
    Compose,
    Mantissa,
    Exponent,
    ToBlob,
    FromBlob,
    ToInt,
    FromInt,
    Increment,
}

fn binary64_blob(value: &SqliteValue) -> Option<f64> {
    let SqliteValue::Blob(bytes) = value else {
        return None;
    };
    Some(f64::from_be_bytes(bytes.as_ref().try_into().ok()?))
}

fn sql_binary64(value: f64) -> SqliteValue {
    if value.is_nan() {
        SqliteValue::Null
    } else {
        SqliteValue::Float(value)
    }
}

/// The shell removes powers of two only while the exponent is negative.
/// In particular 12.0 is represented by (12, 0), not (3, 2).
fn binary64_parts(value: f64) -> (i64, i64) {
    if value == 0.0 {
        return if value.is_sign_negative() {
            (-1, -3071)
        } else {
            (0, -1075)
        };
    }
    // An eight-byte input can contain a NaN payload. The inspection functions
    // see its signed exponent word even though returning NaN as REAL yields NULL.
    let negative = value < 0.0;
    let magnitude = if negative { -value } else { value };
    let bits = i64::from_ne_bytes(magnitude.to_ne_bytes());
    let encoded = bits >> 52;
    let mut mantissa = bits & ((1_i64 << 52) - 1);
    let mut exponent = if encoded == 0 {
        -1074
    } else {
        mantissa |= 1_i64 << 52;
        encoded - 1075
    };
    if exponent < 0 {
        let shift = i64::from(mantissa.trailing_zeros()).min(-exponent);
        mantissa >>= shift;
        exponent += shift;
    }
    (if negative { -mantissa } else { mantissa }, exponent)
}

/// Assemble the exponent and fraction directly. Multiplying by powi would
/// round wide integers and underflow before scaling subnormal significands.
fn binary64_compose(mantissa: i64, exponent: i64) -> SqliteValue {
    let Some(magnitude) = mantissa.checked_abs() else {
        return SqliteValue::Null;
    };
    let sign = if mantissa < 0 { 1_u64 << 63 } else { 0 };
    let magnitude = magnitude.unsigned_abs();
    let bits = if magnitude == 0 {
        // SQLite 3.52 shortcuts zero only for exponents strictly between
        // -1000 and 1000. Outside this range it encodes the biased exponent.
        if (-999..=999).contains(&exponent) {
            0
        } else {
            exponent.saturating_add(1075).clamp(0, 2047).unsigned_abs() << 52
        }
    } else {
        let top = magnitude.ilog2();
        let normalized = if top > 52 {
            magnitude >> (top - 52)
        } else {
            magnitude << (52 - top)
        };
        let biased = exponent.saturating_add(i64::from(top) + 1023);
        if biased <= 0 {
            normalized >> (1 - biased).min(63)
        } else {
            (biased.min(2047).unsigned_abs() << 52) | (normalized & ((1_u64 << 52) - 1))
        }
    };
    sql_binary64(f64::from_bits(sign | bits))
}

impl ScalarFunction for Ieee754 {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if i32::try_from(args.len()) != Ok(self.num_args()) {
            return Err(FrankenError::function_error(format!(
                "wrong number of arguments to function {}()",
                self.name()
            )));
        }
        let x = &args[0];
        Ok(match self {
            Self::Describe | Self::Mantissa | Self::Exponent => {
                let (m, e) = binary64_parts(binary64_blob(x).unwrap_or_else(|| x.to_float()));
                match self {
                    Self::Mantissa => SqliteValue::Integer(m),
                    Self::Exponent => SqliteValue::Integer(e),
                    _ => SqliteValue::Text(SmallText::from_string(format!("ieee754({m},{e})"))),
                }
            }
            Self::Compose => binary64_compose(x.to_integer(), args[1].to_integer()),
            Self::ToBlob => match x {
                SqliteValue::Integer(_) | SqliteValue::Float(_) => {
                    SqliteValue::Blob(Arc::from(x.to_float().to_be_bytes()))
                }
                _ => SqliteValue::Null,
            },
            Self::FromBlob => binary64_blob(x).map_or(SqliteValue::Null, sql_binary64),
            Self::ToInt => match x {
                SqliteValue::Float(f) => SqliteValue::Integer(i64::from_ne_bytes(f.to_ne_bytes())),
                _ => SqliteValue::Null,
            },
            Self::FromInt => match x {
                SqliteValue::Integer(i) => sql_binary64(f64::from_ne_bytes(i.to_ne_bytes())),
                _ => SqliteValue::Null,
            },
            Self::Increment => sql_binary64(f64::from_bits(
                x.to_float()
                    .to_bits()
                    .wrapping_add_signed(args[1].to_integer()),
            )),
        })
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Describe | Self::Compose => "ieee754",
            Self::Mantissa => "ieee754_mantissa",
            Self::Exponent => "ieee754_exponent",
            Self::ToBlob => "ieee754_to_blob",
            Self::FromBlob => "ieee754_from_blob",
            Self::ToInt => "ieee754_to_int",
            Self::FromInt => "ieee754_from_int",
            Self::Increment => "ieee754_inc",
        }
    }

    fn num_args(&self) -> i32 {
        match self {
            Self::Compose | Self::Increment => 2,
            _ => 1,
        }
    }

    fn is_deterministic(&self) -> bool {
        // The reference extension excludes these functions from expression indexes.
        false
    }
}

// ══════════════════════════════════════════════════════════════════════
// Registration
// ══════════════════════════════════════════════════════════════════════

/// Register all miscellaneous scalar functions.
pub fn register_misc_scalars(registry: &mut FunctionRegistry) {
    info!("misc extension: registering scalar functions");
    registry.register_scalar(DecimalFunc);
    registry.register_scalar(DecimalAddFunc);
    registry.register_scalar(DecimalSubFunc);
    registry.register_scalar(DecimalMulFunc);
    registry.register_scalar(DecimalCmpFunc);
    decimal_ext::register(registry);
    registry.register_scalar(UuidFunc);
    registry.register_scalar(UuidStrFunc);
    registry.register_scalar(UuidBlobFunc);
    for function in [
        Ieee754::Describe,
        Ieee754::Compose,
        Ieee754::Mantissa,
        Ieee754::Exponent,
        Ieee754::ToBlob,
        Ieee754::FromBlob,
        Ieee754::ToInt,
        Ieee754::FromInt,
        Ieee754::Increment,
    ] {
        registry.register_scalar(function);
    }
}

/// Register all miscellaneous collation sequences (`decimal`).
pub fn register_misc_collations(registry: &mut CollationRegistry) {
    info!("misc extension: registering collation sequences");
    registry.register(DecimalCollation);
}

// ══════════════════════════════════════════════════════════════════════
// Tests
// ══════════════════════════════════════════════════════════════════════

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extension_name_matches_crate_suffix() {
        let expected = env!("CARGO_PKG_NAME")
            .strip_prefix("fsqlite-ext-")
            .expect("extension crates should use fsqlite-ext-* naming");
        assert_eq!(extension_name(), expected);
    }

    // ── generate_series ──────────────────────────────────────────────

    #[test]
    fn test_generate_series_basic() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(1, 5, 1).unwrap();

        let mut values = Vec::new();
        let cx = Cx::new();
        while !cursor.eof() {
            let mut ctx = ColumnContext::new();
            cursor.column(&mut ctx, 0).unwrap();
            if let Some(SqliteValue::Integer(v)) = ctx.take_value() {
                values.push(v);
            }
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn test_generate_series_step() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(0, 10, 2).unwrap();

        let mut values = Vec::new();
        let cx = Cx::new();
        while !cursor.eof() {
            let mut ctx = ColumnContext::new();
            cursor.column(&mut ctx, 0).unwrap();
            if let Some(SqliteValue::Integer(v)) = ctx.take_value() {
                values.push(v);
            }
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![0, 2, 4, 6, 8, 10]);
    }

    #[test]
    fn test_generate_series_negative_step() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(5, 1, -1).unwrap();

        let mut values = Vec::new();
        let cx = Cx::new();
        while !cursor.eof() {
            let mut ctx = ColumnContext::new();
            cursor.column(&mut ctx, 0).unwrap();
            if let Some(SqliteValue::Integer(v)) = ctx.take_value() {
                values.push(v);
            }
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![5, 4, 3, 2, 1]);
    }

    #[test]
    fn test_generate_series_single() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(5, 5, 1).unwrap();

        let mut values = Vec::new();
        let cx = Cx::new();
        while !cursor.eof() {
            let mut ctx = ColumnContext::new();
            cursor.column(&mut ctx, 0).unwrap();
            if let Some(SqliteValue::Integer(v)) = ctx.take_value() {
                values.push(v);
            }
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![5]);
    }

    #[test]
    fn test_generate_series_empty() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(5, 1, 1).unwrap();
        assert!(
            cursor.eof(),
            "positive step with start > stop should be empty"
        );
    }

    #[test]
    fn test_generate_series_step_zero_defaults_to_one() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(1, 3, 0).unwrap();

        let mut values = Vec::new();
        let cx = Cx::new();
        while !cursor.eof() {
            values.push(cursor.current);
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![1, 2, 3]);
    }

    #[test]
    fn test_generate_series_filter() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        let cx = Cx::new();
        cursor
            .filter(
                &cx,
                0,
                None,
                &[
                    SqliteValue::Integer(1),
                    SqliteValue::Integer(3),
                    SqliteValue::Integer(1),
                ],
            )
            .unwrap();

        let mut values = Vec::new();
        while !cursor.eof() {
            let mut ctx = ColumnContext::new();
            cursor.column(&mut ctx, 0).unwrap();
            if let Some(SqliteValue::Integer(v)) = ctx.take_value() {
                values.push(v);
            }
            cursor.next(&cx).unwrap();
        }
        assert_eq!(values, vec![1, 2, 3]);
    }

    #[test]
    fn test_generate_series_filter_requires_start_argument() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        let error = cursor.filter(&Cx::new(), 0, None, &[]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("generate_series: start argument is required"),
            "unexpected error: {error}",
        );
    }

    #[test]
    fn test_generate_series_filter_defaults_stop_and_step() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor
            .filter(&Cx::new(), 0, None, &[SqliteValue::Integer(5)])
            .unwrap();

        assert_eq!(cursor.current, 5);
        assert_eq!(cursor.start, 5);
        assert_eq!(cursor.stop, GENERATE_SERIES_DEFAULT_STOP);
        assert_eq!(cursor.step, 1);
        assert!(!cursor.eof());
    }
    // ── decimal ──────────────────────────────────────────────────────

    #[test]
    fn test_decimal_normalize() {
        assert_eq!(decimal_normalize("1.23"), Some("1.23".to_owned()));
        assert_eq!(decimal_normalize("001.230"), Some("1.23".to_owned()));
        assert_eq!(decimal_normalize("0.0"), Some("0".to_owned()));
        assert_eq!(decimal_normalize("-1.50"), Some("-1.5".to_owned()));
        assert_eq!(decimal_normalize("42"), Some("42".to_owned()));
    }

    #[test]
    fn test_decimal_func_basic() {
        let args = [SqliteValue::Text("1.23".into())];
        let result = DecimalFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("1.23".into()));
    }

    #[test]
    fn test_decimal_func_null() {
        let args = [SqliteValue::Null];
        let result = DecimalFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_decimal_add() {
        let args = [
            SqliteValue::Text("1.1".into()),
            SqliteValue::Text("2.2".into()),
        ];
        let result = DecimalAddFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("3.3".into()));
    }

    #[test]
    fn test_decimal_add_no_fp_loss() {
        // This would be 0.30000000000000004 in floating point
        let args = [
            SqliteValue::Text("0.1".into()),
            SqliteValue::Text("0.2".into()),
        ];
        let result = DecimalAddFunc.invoke(&args).unwrap();
        assert_eq!(
            result,
            SqliteValue::Text("0.3".into()),
            "decimal_add should avoid floating-point precision loss"
        );
    }

    #[test]
    fn test_decimal_sub() {
        let args = [
            SqliteValue::Text("5.00".into()),
            SqliteValue::Text("1.23".into()),
        ];
        let result = DecimalSubFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("3.77".into()));
    }

    #[test]
    fn test_decimal_sub_negative_result() {
        let args = [
            SqliteValue::Text("1.0".into()),
            SqliteValue::Text("3.0".into()),
        ];
        let result = DecimalSubFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("-2".into()));
    }

    #[test]
    fn test_decimal_mul() {
        let args = [
            SqliteValue::Text("1.5".into()),
            SqliteValue::Text("2.5".into()),
        ];
        let result = DecimalMulFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("3.75".into()));
    }

    #[test]
    fn test_decimal_mul_large() {
        let args = [
            SqliteValue::Text("1.1".into()),
            SqliteValue::Text("2.0".into()),
        ];
        let result = DecimalMulFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Text("2.2".into()));
    }

    #[test]
    fn test_decimal_cmp_less() {
        let args = [
            SqliteValue::Text("1.23".into()),
            SqliteValue::Text("4.56".into()),
        ];
        let result = DecimalCmpFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Integer(-1));
    }

    #[test]
    fn test_decimal_cmp_greater() {
        let args = [
            SqliteValue::Text("4.56".into()),
            SqliteValue::Text("1.23".into()),
        ];
        let result = DecimalCmpFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Integer(1));
    }

    #[test]
    fn test_decimal_cmp_equal() {
        let args = [
            SqliteValue::Text("1.0".into()),
            SqliteValue::Text("1.0".into()),
        ];
        let result = DecimalCmpFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Integer(0));
    }

    #[test]
    fn test_decimal_cmp_negative() {
        let args = [
            SqliteValue::Text("-5".into()),
            SqliteValue::Text("3".into()),
        ];
        let result = DecimalCmpFunc.invoke(&args).unwrap();
        assert_eq!(result, SqliteValue::Integer(-1));
    }

    #[test]
    fn test_decimal_precision_financial() {
        // Common financial precision test: 19.99 * 100 = 1999
        let result = decimal_mul_impl("19.99", "100");
        assert_eq!(result, Some("1999".to_owned()));

        // Chained operations: (10.50 + 3.75) * 2 = 28.50
        let sum = decimal_add_impl("10.50", "3.75");
        assert_eq!(sum, Some("14.25".to_owned()));
        let product = decimal_mul_impl(sum.as_ref().unwrap(), "2");
        assert_eq!(product, Some("28.5".to_owned()));
    }

    // ── uuid ──────────────────────────────────────────────────────────

    #[test]
    fn test_uuid_v4_format() {
        let uuid = generate_uuid_v4();
        // UUID v4 format: 8-4-4-4-12 hex characters
        let parts: Vec<&str> = uuid.split('-').collect();
        assert_eq!(parts.len(), 5, "UUID should have 5 dash-separated parts");
        assert_eq!(parts[0].len(), 8);
        assert_eq!(parts[1].len(), 4);
        assert_eq!(parts[2].len(), 4);
        assert_eq!(parts[3].len(), 4);
        assert_eq!(parts[4].len(), 12);
    }

    #[test]
    fn test_uuid_v4_version() {
        let uuid = generate_uuid_v4();
        // Version nibble is the first character of the third group
        let version_char = uuid.as_bytes()[14] as char;
        assert_eq!(version_char, '4', "UUID v4 must have version nibble = 4");
    }

    #[test]
    fn test_uuid_v4_variant() {
        let uuid = generate_uuid_v4();
        // Variant bits are the first character of the fourth group
        let variant_char = uuid.as_bytes()[19] as char;
        let variant_nibble = u8::from_str_radix(&variant_char.to_string(), 16).unwrap();
        assert!(
            (0x8..=0xB).contains(&variant_nibble),
            "UUID v4 variant bits should be 10xx, got {variant_nibble:#X}"
        );
    }

    #[test]
    fn test_uuid_uniqueness() {
        let mut uuids: Vec<String> = (0..100).map(|_| generate_uuid_v4()).collect();
        uuids.sort();
        uuids.dedup();
        assert_eq!(
            uuids.len(),
            100,
            "100 uuid() calls should produce 100 unique values"
        );
    }

    #[test]
    fn test_uuid_func() {
        let result = UuidFunc.invoke(&[]).unwrap();
        if let SqliteValue::Text(s) = result {
            assert_eq!(s.len(), 36, "UUID string should be 36 characters");
        } else {
            panic!("uuid() should return Text");
        }
    }

    #[test]
    fn test_uuid_str_blob_roundtrip() {
        let uuid_str = generate_uuid_v4();
        let blob = uuid_str_to_blob(uuid_str.as_bytes()).unwrap();
        let back = blob_to_uuid_str(&blob);
        assert_eq!(back, uuid_str, "uuid_str(uuid_blob(X)) should roundtrip");
    }

    #[test]
    fn test_uuid_blob_length() {
        let result = UuidBlobFunc
            .invoke(&[SqliteValue::Text(SmallText::from_string(
                generate_uuid_v4().as_str(),
            ))])
            .unwrap();
        if let SqliteValue::Blob(b) = result {
            assert_eq!(b.len(), 16, "uuid_blob should return 16-byte blob");
        } else {
            panic!("uuid_blob should return Blob");
        }
    }

    #[test]
    fn test_uuid_str_func() {
        let uuid = generate_uuid_v4();
        let blob = uuid_str_to_blob(uuid.as_bytes()).unwrap();
        let result = UuidStrFunc
            .invoke(&[SqliteValue::Blob(Arc::from(blob.as_slice()))])
            .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string(uuid.as_str()))
        );
    }

    // ── registration ─────────────────────────────────────────────────

    #[test]
    fn ieee754_binary_round_trips_and_extremes() {
        use SqliteValue::{Float, Integer, Null};
        let mut registry = FunctionRegistry::new();
        register_misc_scalars(&mut registry);
        let sql = |name, args: &[SqliteValue]| {
            let f = registry
                .find_scalar(name, i32::try_from(args.len()).unwrap())
                .unwrap();
            assert!(!f.is_deterministic());
            f.invoke(args).unwrap()
        };
        for bits in [
            0,
            1,
            2,
            (1 << 52) - 1,
            1 << 52,
            0x3ff0_0000_0000_0001,
            12.0_f64.to_bits(),
            f64::MAX.to_bits(),
            f64::INFINITY.to_bits(),
        ] {
            for word in [bits, bits | (1 << 63)] {
                let number = Float(f64::from_bits(word));
                let blob = SqliteValue::Blob(Arc::from(word.to_be_bytes()));
                let int = Integer(i64::from_ne_bytes(word.to_ne_bytes()));
                let input = std::slice::from_ref(&number);
                assert_eq!(sql("ieee754_to_blob", input), blob);
                assert_eq!(sql("ieee754_to_int", input), int);
                let parts = [
                    sql("ieee754_mantissa", input),
                    sql("ieee754_exponent", input),
                ];
                for actual in [
                    sql("ieee754_from_blob", &[blob]),
                    sql("ieee754_from_int", &[int]),
                    sql("ieee754", &parts),
                ] {
                    assert!(
                        matches!(actual, Float(value) if value.to_bits() == word),
                        "{word:x} {parts:?} {actual:?}"
                    );
                }
            }
        }
        assert_eq!(
            sql("ieee754", &[Null]),
            SqliteValue::Text("ieee754(0,-1075)".into())
        );
        assert_eq!(
            sql("ieee754", &[Float(-0.0)]),
            SqliteValue::Text("ieee754(-1,-3071)".into())
        );
        assert_eq!(
            sql("ieee754", &[Integer(12)]),
            SqliteValue::Text("ieee754(12,0)".into())
        );
        assert_eq!(
            sql("ieee754", &[Integer(3), Integer(-1075)]),
            Float(f64::from_bits(1))
        );
        assert_eq!(sql("ieee754", &[Integer(1), Integer(i64::MIN)]), Float(0.0));
        assert_eq!(
            sql("ieee754", &[Integer(1), Integer(i64::MAX)]),
            Float(f64::INFINITY)
        );
        assert_eq!(sql("ieee754", &[Integer(i64::MIN), Integer(0)]), Null);
        assert_eq!(
            sql("ieee754_inc", &[Float(-1.0), Integer(1)]),
            Float(f64::from_bits((-1_f64).to_bits() + 1))
        );
        assert_eq!(sql("ieee754_inc", &[Float(0.0), Integer(-1)]), Null);
        assert_eq!(sql("ieee754_from_int", &[Float(1.0)]), Null);
        assert_eq!(sql("ieee754_to_int", &[Integer(1)]), Null);
        assert_eq!(
            sql("ieee754_from_blob", &[SqliteValue::Blob(Arc::from([0; 7]))]),
            Null
        );
        assert_eq!(
            sql(
                "ieee754_from_blob",
                &[SqliteValue::Blob(Arc::from(f64::NAN.to_be_bytes()))]
            ),
            Null
        );
        assert_eq!(
            sql("ieee754_to_blob", &[SqliteValue::Text("1".into())]),
            Null
        );
        for args in [&[][..], &[Null, Null, Null][..]] {
            let function = registry
                .find_scalar("ieee754", i32::try_from(args.len()).unwrap())
                .unwrap();
            assert!(matches!(
                function.invoke(args),
                Err(FrankenError::FunctionError(message))
                    if message == "wrong number of arguments to function ieee754()"
            ));
        }
        assert!(Ieee754::Increment.invoke(&[Integer(0)]).is_err());
    }

    #[test]
    fn test_register_misc_scalars() {
        let mut registry = FunctionRegistry::new();
        register_misc_scalars(&mut registry);
        assert!(registry.find_scalar("decimal", 1).is_some());
        assert!(registry.find_scalar("decimal_add", 2).is_some());
        assert!(registry.find_scalar("decimal_sub", 2).is_some());
        assert!(registry.find_scalar("decimal_mul", 2).is_some());
        assert!(registry.find_scalar("decimal_cmp", 2).is_some());
        assert!(registry.find_scalar("uuid", 0).is_some());
        assert!(registry.find_scalar("uuid_str", 1).is_some());
        assert!(registry.find_scalar("uuid_blob", 1).is_some());
    }

    // ── generate_series: additional edge cases ───────────────────────────

    #[test]
    fn test_generate_series_large_step() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(0, 100, 50).unwrap();
        let mut values = Vec::new();
        while !cursor.eof() {
            values.push(cursor.current);
            cursor.next(&Cx::default()).unwrap();
        }
        assert_eq!(values, vec![0, 50, 100]);
    }

    #[test]
    fn test_generate_series_negative_range() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(-5, -1, 1).unwrap();
        let mut count = 0;
        while !cursor.eof() {
            count += 1;
            cursor.next(&Cx::default()).unwrap();
        }
        assert_eq!(count, 5);
    }

    #[test]
    fn test_generate_series_reverse_with_wrong_step_empty() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        // start > stop with positive step → empty
        cursor.init(10, 1, 1).unwrap();
        assert!(cursor.eof());
    }

    #[test]
    fn test_generate_series_forward_with_negative_step_empty() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        // start < stop with negative step → empty
        cursor.init(1, 10, -1).unwrap();
        assert!(cursor.eof());
    }

    #[test]
    fn test_generate_series_rowid() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(42, 42, 1).unwrap();
        assert_eq!(cursor.rowid().unwrap(), 42);
    }

    #[test]
    fn test_generate_series_column_values() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(10, 20, 5).unwrap();
        // Column 0 = value (current)
        let mut ctx = ColumnContext::new();
        cursor.column(&mut ctx, 0).unwrap();
        assert_eq!(ctx.take_value(), Some(SqliteValue::Integer(10)));
        // Column 2 = stop
        let mut ctx2 = ColumnContext::new();
        cursor.column(&mut ctx2, 2).unwrap();
        assert_eq!(ctx2.take_value(), Some(SqliteValue::Integer(20)));
        // Column 3 = step
        let mut ctx3 = ColumnContext::new();
        cursor.column(&mut ctx3, 3).unwrap();
        assert_eq!(ctx3.take_value(), Some(SqliteValue::Integer(5)));
        // Column out of range = Null
        let mut ctx4 = ColumnContext::new();
        cursor.column(&mut ctx4, 99).unwrap();
        assert_eq!(ctx4.take_value(), Some(SqliteValue::Null));
    }

    #[test]
    fn test_generate_series_past_end_returns_null_and_zero_rowid() {
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(5, 5, 1).unwrap();
        let cx = Cx::new();
        cursor.next(&cx).unwrap();
        assert!(cursor.eof());

        let mut ctx = ColumnContext::new();
        cursor.column(&mut ctx, 0).unwrap();
        assert_eq!(ctx.take_value(), Some(SqliteValue::Null));
        assert_eq!(cursor.rowid().unwrap(), 0);
    }

    #[test]
    fn test_generate_series_vtable_create_connect() {
        let cx = Cx::default();
        let _ = GenerateSeriesTable::create(&cx, &[]).unwrap();
        let _ = GenerateSeriesTable::connect(&cx, &[]).unwrap();
    }

    #[test]
    fn test_generate_series_best_index() {
        let table = GenerateSeriesTable;
        let mut info = IndexInfo::new(Vec::new(), Vec::new());
        table.best_index(&mut info).unwrap();
        assert!(info.estimated_cost > 0.0);
        assert!(info.estimated_rows > 0);
    }

    #[test]
    fn test_generate_series_overflow_terminates() {
        // Regression test: saturating_add caused infinite loop when current hit i64::MAX.
        // With checked_add fix, overflow should terminate iteration gracefully.
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        // Start near i64::MAX with a step that causes overflow
        cursor.init(i64::MAX - 2, i64::MAX, 10).unwrap();

        let mut values = Vec::new();
        let mut iterations = 0;
        while !cursor.eof() && iterations < 100 {
            values.push(cursor.current);
            cursor.next(&Cx::default()).unwrap();
            iterations += 1;
        }
        // Should terminate within a few iterations, not loop forever
        assert!(
            iterations < 10,
            "generate_series should terminate on overflow, got {} iterations",
            iterations
        );
        // Should yield at least the start value
        assert!(!values.is_empty(), "should yield at least the start value");
        assert_eq!(values[0], i64::MAX - 2);
    }

    #[test]
    fn test_generate_series_negative_overflow_terminates() {
        // Same test but for underflow with negative step
        let table = GenerateSeriesTable;
        let mut cursor = table.open().unwrap();
        cursor.init(i64::MIN + 2, i64::MIN, -10).unwrap();

        let mut values = Vec::new();
        let mut iterations = 0;
        while !cursor.eof() && iterations < 100 {
            values.push(cursor.current);
            cursor.next(&Cx::default()).unwrap();
            iterations += 1;
        }
        assert!(
            iterations < 10,
            "generate_series should terminate on underflow, got {} iterations",
            iterations
        );
        assert!(!values.is_empty());
        assert_eq!(values[0], i64::MIN + 2);
    }

    // ── Decimal: normalization edge cases ─────────────────────────────────

    #[test]
    fn test_decimal_normalize_zero() {
        assert_eq!(decimal_normalize("0"), Some("0".to_owned()));
        assert_eq!(decimal_normalize("0.0"), Some("0".to_owned()));
        assert_eq!(decimal_normalize("000.000"), Some("0".to_owned()));
    }

    #[test]
    fn test_decimal_normalize_negative_zero() {
        // Negative zero should normalize to "0"
        let result = decimal_normalize("-0.0");
        assert!(result == Some("0".to_owned()) || result == Some("-0".to_owned()));
    }

    #[test]
    fn test_decimal_normalize_integer() {
        assert_eq!(decimal_normalize("42"), Some("42".to_owned()));
        assert_eq!(decimal_normalize("00042"), Some("42".to_owned()));
    }

    #[test]
    fn test_decimal_normalize_trailing_zeros() {
        assert_eq!(decimal_normalize("1.50000"), Some("1.5".to_owned()));
        assert_eq!(decimal_normalize("3.14000"), Some("3.14".to_owned()));
    }

    // ── Decimal: arithmetic edge cases ───────────────────────────────────

    #[test]
    fn test_decimal_add_zeros() {
        assert_eq!(decimal_add_impl("0", "0"), Some("0".to_owned()));
    }

    #[test]
    fn test_decimal_add_negative_plus_positive() {
        let result = decimal_add_impl("-5", "3");
        assert_eq!(result, Some("-2".to_owned()));
    }

    #[test]
    fn test_decimal_add_positive_plus_negative() {
        let result = decimal_add_impl("3", "-5");
        assert_eq!(result, Some("-2".to_owned()));
    }

    #[test]
    fn test_decimal_sub_same_number() {
        assert_eq!(decimal_sub_impl("42.5", "42.5"), Some("0".to_owned()));
    }

    #[test]
    fn test_decimal_sub_produces_negative() {
        let result = decimal_sub_impl("1", "5");
        assert_eq!(result, Some("-4".to_owned()));
    }

    #[test]
    fn test_decimal_mul_by_zero() {
        assert_eq!(decimal_mul_impl("12345.6789", "0"), Some("0".to_owned()));
    }

    #[test]
    fn test_decimal_mul_by_one() {
        assert_eq!(decimal_mul_impl("3.14", "1"), Some("3.14".to_owned()));
    }

    #[test]
    fn test_decimal_mul_negative_times_negative() {
        let result = decimal_mul_impl("-3", "-4");
        assert_eq!(result, Some("12".to_owned()));
    }

    #[test]
    fn test_decimal_mul_small_decimals() {
        let result = decimal_mul_impl("0.001", "0.001");
        assert_eq!(result, Some("0.000001".to_owned()));
    }

    #[test]
    fn test_decimal_cmp_equal_values() {
        assert_eq!(decimal_cmp_impl("3.14", "3.14"), Some(0));
    }

    #[test]
    fn test_decimal_cmp_leading_zeros_equal() {
        assert_eq!(decimal_cmp_impl("007.50", "7.5"), Some(0));
    }

    #[test]
    fn test_decimal_cmp_negative_ordering() {
        assert_eq!(decimal_cmp_impl("-10", "-5"), Some(-1));
        assert_eq!(decimal_cmp_impl("-5", "-10"), Some(1));
    }

    // ── Decimal: scalar function null handling ───────────────────────────

    #[test]
    fn test_decimal_add_func_null_propagation() {
        let result = DecimalAddFunc
            .invoke(&[
                SqliteValue::Null,
                SqliteValue::Text(SmallText::from_string("1")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_decimal_sub_func_null_propagation() {
        let result = DecimalSubFunc
            .invoke(&[
                SqliteValue::Text(SmallText::from_string("1")),
                SqliteValue::Null,
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_decimal_mul_func_null_propagation() {
        let result = DecimalMulFunc
            .invoke(&[SqliteValue::Null, SqliteValue::Null])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_decimal_cmp_func_null_propagation() {
        let result = DecimalCmpFunc
            .invoke(&[
                SqliteValue::Null,
                SqliteValue::Text(SmallText::from_string("1")),
            ])
            .unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    // ── UUID: malformed input ────────────────────────────────────────────

    #[test]
    fn test_uuid_str_to_blob_invalid_length() {
        // Too short
        assert!(uuid_str_to_blob(b"abc").is_none());
    }

    #[test]
    fn test_uuid_str_to_blob_invalid_hex() {
        assert!(uuid_str_to_blob(b"ZZZZZZZZ-ZZZZ-ZZZZ-ZZZZ-ZZZZZZZZZZZZ").is_none());
    }

    #[test]
    fn test_uuid_str_to_blob_accepts_compact_hex() {
        let blob = uuid_str_to_blob(b"1234567812344abc8def1234567890ab").unwrap();
        assert_eq!(
            blob_to_uuid_str(&blob),
            "12345678-1234-4abc-8def-1234567890ab"
        );
    }

    #[test]
    fn test_uuid_str_to_blob_rejects_trailing_garbage() {
        assert!(uuid_str_to_blob(b"12345678-1234-4abc-8def-1234567890ab!!").is_none());
    }

    #[test]
    fn test_uuid_str_to_blob_rejects_misplaced_hyphen() {
        assert!(uuid_str_to_blob(b"1234567-81234-4abc-8def-1234567890ab").is_none());
    }

    /// bd-qyqir: `uuid_str()` and `uuid_blob()` answer every input as
    /// stock's ext/misc/uuid.c does (expected values captured from it,
    /// loaded into sqlite3 3.46.1). Well-formed UUID text in any of the
    /// forms its parser takes, or a 16-byte blob, maps to the UUID;
    /// everything else is NULL, never an error.
    #[test]
    fn test_uuid_str_and_uuid_blob_match_stock_uuid_c_bd_qyqir() {
        const CANONICAL: &str = "01234567-89ab-cdef-0123-456789abcdef";
        const BYTES: [u8; 16] = [
            0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
            0xcd, 0xef,
        ];
        let text = |s: &str| SqliteValue::Text(SmallText::from_string(s));
        let blob = |bytes: &[u8]| SqliteValue::Blob(Arc::from(bytes));
        let canonical_text = text(CANONICAL);
        let canonical_blob = blob(&BYTES);
        let mut seventeen_bytes = BYTES.to_vec();
        seventeen_bytes.push(0x01);

        let accepted = [
            text("{01234567-89ab-cdef-0123-456789ABCDEF}"),
            text("0123456789abcdef0123456789abcdef}"),
            text("{0123456789abcdef0123456789abcdef"),
            text("-01-23-45-67-89-ab-cd-ef-01-23-45-67-89-ab-cd-ef"),
            text("{-0123456789abcdef0123456789abcdef}"),
            // stock reads the text as a C string, so it ends at the NUL.
            text("0123456789abcdef0123456789abcdef\0zz"),
            blob(&BYTES),
        ];
        for input in &accepted {
            assert_eq!(
                UuidStrFunc.invoke(std::slice::from_ref(input)).unwrap(),
                canonical_text,
                "uuid_str({input:?})"
            );
            assert_eq!(
                UuidBlobFunc.invoke(std::slice::from_ref(input)).unwrap(),
                canonical_blob,
                "uuid_blob({input:?})"
            );
        }

        let rejected = [
            text("xyz"),
            SqliteValue::Integer(123),
            SqliteValue::Float(1.5),
            blob(&[0]),
            blob(&BYTES[..15]),
            blob(&seventeen_bytes),
            text("01234567-89ab-cdef-0123-456789abcdef "),
            text(" 01234567-89ab-cdef-0123-456789abcdef"),
            text("01234567--89ab-cdef-0123-456789abcdef"),
            text("0123456789abcdef0123456789abcdef-"),
            text("{{0123456789abcdef0123456789abcdef}"),
            text("0123456789abcdef0123456789abcdef}}"),
            text("0123456789abcdef0123456789abcde"),
            text("0123456789abcdef0123456789abcdefab"),
            text("g123456789abcdef0123456789abcdef"),
            text(""),
            text("\u{0}0123456789abcdef0123456789abcdef"),
            text("1234567-81234-4abc-8def-1234567890ab"),
            SqliteValue::Null,
        ];
        for input in &rejected {
            assert_eq!(
                UuidStrFunc.invoke(std::slice::from_ref(input)).unwrap(),
                SqliteValue::Null,
                "uuid_str({input:?})"
            );
            assert_eq!(
                UuidBlobFunc.invoke(std::slice::from_ref(input)).unwrap(),
                SqliteValue::Null,
                "uuid_blob({input:?})"
            );
        }
    }

    #[test]
    fn test_uuid_func_with_args_errors() {
        let result = UuidFunc.invoke(&[SqliteValue::Integer(1)]);
        assert!(result.is_err());
    }

    #[test]
    fn test_uuid_str_func_null_returns_null() {
        let result = UuidStrFunc.invoke(&[SqliteValue::Null]).unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_uuid_blob_func_null_returns_null() {
        let result = UuidBlobFunc.invoke(&[SqliteValue::Null]).unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_uuid_blob_func_integer_returns_null() {
        // Neither TEXT nor a BLOB: stock's sqlite3UuidInputToBlob yields no
        // UUID, so the result is NULL, not an error.
        let result = UuidBlobFunc.invoke(&[SqliteValue::Integer(42)]).unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    #[test]
    fn test_uuid_str_func_normalizes_text() {
        // uuid_str with text input should normalize via blob roundtrip
        let uuid = generate_uuid_v4();
        let result = UuidStrFunc
            .invoke(&[SqliteValue::Text(SmallText::from_string(uuid.as_str()))])
            .unwrap();
        assert_eq!(
            result,
            SqliteValue::Text(SmallText::from_string(uuid.as_str()))
        );
    }

    #[test]
    fn test_uuid_str_func_integer_returns_null() {
        let result = UuidStrFunc.invoke(&[SqliteValue::Integer(42)]).unwrap();
        assert_eq!(result, SqliteValue::Null);
    }

    // ── UUID: format validation ──────────────────────────────────────────

    #[test]
    fn test_uuid_all_lowercase_hex() {
        let uuid = generate_uuid_v4();
        // UUID should contain only lowercase hex and dashes
        assert!(uuid.chars().all(|c| c.is_ascii_hexdigit() || c == '-'));
        assert!(!uuid.contains(|c: char| c.is_ascii_uppercase()));
    }

    #[test]
    fn test_uuid_v4_multiple_unique() {
        let uuids: Vec<String> = (0..50).map(|_| generate_uuid_v4()).collect();
        // All should be unique
        let mut sorted = uuids.clone();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), uuids.len(), "all UUIDs should be unique");
    }

    // ── Scalar function names ────────────────────────────────────────────

    #[test]
    fn test_scalar_function_names() {
        assert_eq!(DecimalFunc.name(), "decimal");
        assert_eq!(DecimalAddFunc.name(), "decimal_add");
        assert_eq!(DecimalSubFunc.name(), "decimal_sub");
        assert_eq!(DecimalMulFunc.name(), "decimal_mul");
        assert_eq!(DecimalCmpFunc.name(), "decimal_cmp");
        assert_eq!(UuidFunc.name(), "uuid");
        assert_eq!(UuidStrFunc.name(), "uuid_str");
        assert_eq!(UuidBlobFunc.name(), "uuid_blob");
    }

    #[test]
    fn test_scalar_function_arg_counts() {
        assert_eq!(DecimalFunc.num_args(), 1);
        assert_eq!(DecimalAddFunc.num_args(), 2);
        assert_eq!(DecimalSubFunc.num_args(), 2);
        assert_eq!(DecimalMulFunc.num_args(), 2);
        assert_eq!(DecimalCmpFunc.num_args(), 2);
        assert_eq!(UuidFunc.num_args(), 0);
        assert_eq!(UuidStrFunc.num_args(), 1);
        assert_eq!(UuidBlobFunc.num_args(), 1);
    }

    #[test]
    fn test_uuid_func_not_deterministic() {
        assert!(!UuidFunc.is_deterministic());
    }
}
