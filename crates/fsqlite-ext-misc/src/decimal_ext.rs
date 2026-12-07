//! SQLite's decimal extension (`ext/misc/decimal.c`), ported.
//!
//! A value is stock's `Decimal`: a sign, its digits most significant first,
//! and how many of those digits follow the decimal point. Every digit stock
//! keeps is kept here too, trailing fraction zeros (`decimal('1.10')` is
//! `1.10`) and leading zeros alike. The leading zeros are visible:
//! `decimal_exp(X, N)` trims trailing zeros only while more than N digits
//! remain and counts them, so `decimal_exp(1.1, 4)` is `+1.1e+00` only because
//! stock's REAL expansion (the significand times `decimalPow2`, multiplied
//! through `decimalMul`) leaves leading zeros in front. The arithmetic below
//! follows decimal.c step for step to keep that layout.
//!
//! Stock's failure modes carry over unchanged. More than [`MAX_DIGITS`]
//! digits is SQLITE_NOMEM ("out of memory"), except in `decimal_mul`, which
//! then returns NULL. A NULL operand of `decimal_add`, a NULL minuend of
//! `decimal_sub`, and `decimal_pow2` outside +/-20000 also report
//! "out of memory": decimal.c hands a NULL `Decimal` to `decimal_result`,
//! which reports it that way. The statement fails; the transaction stays open.

use std::cmp::Ordering;

use fsqlite_error::{FrankenError, Result};
use fsqlite_func::FunctionRegistry;
use fsqlite_func::aggregate::AggregateFunction;
use fsqlite_func::collation::CollationFunction;
use fsqlite_func::scalar::ScalarFunction;
use fsqlite_func::window::WindowFunction;
use fsqlite_types::value::{SmallText, SqliteValue};

/// decimal.c's `SQLITE_DECIMAL_MAX_DIGIT`.
const MAX_DIGITS: usize = 10_000_000;

/// decimal.c stops reading exponent digits once the exponent reaches this.
const EXPONENT_READ_LIMIT: i64 = 1_000_000;

/// `decimalPow2` refuses exponents outside this range.
const POW2_LIMIT: i64 = 20_000;

/// decimal.c's `Decimal`.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Decimal {
    negative: bool,
    /// Digits 0..=9, most significant first.
    digits: Vec<u8>,
    /// How many of `digits` follow the decimal point; never more than all.
    frac: usize,
}

/// C `isspace` in the C locale, which decimal.c uses to skip leading space.
const fn is_c_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// A value known to be a single decimal digit, as `u8`.
fn digit(value: u32) -> u8 {
    u8::try_from(value).expect("decimal digit")
}

/// decimal.c's exponent reader, positioned just after the `e`/`E`: one sign,
/// then every byte up to the end, accumulating the digits among them until
/// the exponent reaches [`EXPONENT_READ_LIMIT`] (other bytes are skipped).
/// `None` when nothing follows the `e`, which stock treats as no exponent.
fn read_exponent(rest: &[u8]) -> Option<i64> {
    let (&first, _) = rest.split_first()?;
    let negative = first == b'-';
    let body = if negative || first == b'+' {
        &rest[1..]
    } else {
        rest
    };
    let mut exponent = 0_i64;
    for &byte in body {
        if exponent >= EXPONENT_READ_LIMIT {
            break;
        }
        if byte.is_ascii_digit() {
            exponent = exponent * 10 + i64::from(byte - b'0');
        }
    }
    Some(if negative { -exponent } else { exponent })
}

/// `sqlite3_value_int`: the value as a 64-bit integer, truncated to its low
/// 32 bits as C's `(int)` conversion does.
fn value_int(value: &SqliteValue) -> i32 {
    let [b0, b1, b2, b3, ..] = value.to_integer().to_le_bytes();
    i32::from_le_bytes([b0, b1, b2, b3])
}

fn text_value(text: String) -> SqliteValue {
    SqliteValue::Text(SmallText::from_string(text))
}

impl Decimal {
    /// The accumulator `decimal_sum` starts from on its first row.
    fn zero() -> Self {
        Self {
            negative: false,
            digits: vec![0],
            frac: 0,
        }
    }

    /// `decimalNewFromText`. Leading space, one sign and leading zeros are
    /// skipped; every later digit is kept, the last `.` decides how many of
    /// them are fraction digits, an `e`/`E` ends the number (see
    /// [`read_exponent`]), and any other byte is ignored. `None` is stock's
    /// failure: more than [`MAX_DIGITS`] digits.
    fn from_text(text: &[u8]) -> Option<Self> {
        let mut rest = text;
        while let Some((&byte, tail)) = rest.split_first() {
            if !is_c_space(byte) {
                break;
            }
            rest = tail;
        }
        let mut negative = false;
        if let Some((&sign, tail)) = rest.split_first()
            && (sign == b'-' || sign == b'+')
        {
            negative = sign == b'-';
            rest = tail;
        }
        while let Some((&b'0', tail)) = rest.split_first() {
            rest = tail;
        }
        let mut digits = Vec::new();
        let mut point = None;
        let mut exponent = 0;
        for (index, &byte) in rest.iter().enumerate() {
            if byte.is_ascii_digit() {
                if digits.len() == MAX_DIGITS {
                    // Digits are never removed below, so the value is already
                    // over the limit; stop before reading the rest.
                    return None;
                }
                digits.push(byte - b'0');
            } else if byte == b'.' {
                point = Some(digits.len());
            } else if byte == b'e' || byte == b'E' {
                if let Some(value) = read_exponent(&rest[index + 1..]) {
                    exponent = value;
                }
                break;
            }
        }
        let frac = point.map_or(0, |point| digits.len() - point);
        let mut decimal = Self::with_exponent(negative, digits, frac, exponent)?;
        if decimal.negative && decimal.digits.iter().all(|&d| d == 0) {
            decimal.negative = false;
        }
        Some(decimal)
    }

    /// The exponent step of `decimalNewFromText`, in its C `int` arithmetic:
    /// a positive exponent first consumes fraction digits, then appends zeros;
    /// a negative one first turns integer digits into fraction digits (its
    /// `nExtra` can be -1, which is why the count is signed), then prepends
    /// zeros.
    fn with_exponent(
        negative: bool,
        mut digits: Vec<u8>,
        frac: usize,
        exponent: i64,
    ) -> Option<Self> {
        let n_digit = i64::try_from(digits.len()).ok()?;
        let mut n_frac = i64::try_from(frac).ok()?;
        let mut prepend = 0;
        let mut append = 0;
        if exponent > 0 {
            let mut remaining = exponent;
            if n_frac > 0 {
                if remaining <= n_frac {
                    n_frac -= remaining;
                    remaining = 0;
                } else {
                    remaining -= n_frac;
                    n_frac = 0;
                }
            }
            append = remaining;
        } else if exponent < 0 {
            let mut remaining = -exponent;
            let extra = n_digit - n_frac - 1;
            if extra != 0 {
                if extra >= remaining {
                    n_frac += remaining;
                    remaining = 0;
                } else {
                    remaining -= extra;
                    n_frac = n_digit - 1;
                }
            }
            if remaining > 0 {
                prepend = remaining;
                n_frac += remaining;
            }
        }
        let total = usize::try_from(n_digit + prepend + append).ok()?;
        if total > MAX_DIGITS {
            return None;
        }
        let prepend = usize::try_from(prepend).ok()?;
        if prepend > 0 {
            digits.splice(0..0, std::iter::repeat_n(0, prepend));
        }
        digits.resize(total, 0);
        let frac = usize::try_from(n_frac).ok()?;
        if frac > digits.len() {
            return None;
        }
        Some(Self {
            negative,
            digits,
            frac,
        })
    }

    /// `decimalFromDouble`: the significand as an integer times
    /// `decimalPow2(exponent)` through `decimalMul`, which is exact and
    /// leaves stock's leading zeros. `None` for NaN and the infinities.
    fn from_double(real: f64) -> Option<Self> {
        let negative = real < 0.0;
        let magnitude = if negative { -real } else { real };
        let bits = magnitude.to_bits().cast_signed();
        let (significand, exponent) = if bits == 0 || bits == i64::MIN {
            (0_i64, 0_i64)
        } else {
            // Arithmetic shift, as in C: a NaN with its sign bit set is not
            // `< 0.0`, keeps that bit, and goes through as stock sends it.
            let mut exponent = bits >> 52;
            let mut significand = bits & ((1_i64 << 52) - 1);
            if exponent == 0 {
                significand <<= 1;
            } else {
                significand |= 1_i64 << 52;
            }
            while exponent < 1075 && significand > 0 && significand & 1 == 0 {
                significand >>= 1;
                exponent += 1;
            }
            if negative {
                significand = -significand;
            }
            exponent -= 1075;
            if exponent > 971 {
                return None;
            }
            (significand, exponent)
        };
        let mut decimal = Self::from_text(significand.to_string().as_bytes())?;
        // decimalMul past MAX_DIGITS would be stock's OOM. A binary64 needs a
        // few thousand digits, so neither failure is reachable here.
        let factor = Self::pow2_by_squaring(exponent)?;
        decimal.mul(&factor).then_some(decimal)
    }

    /// `decimalPow2`, step for step: `1.0` times `2.0` or `0.5` raised by
    /// repeated squaring, every product through [`Self::mul`].
    fn pow2_by_squaring(exponent: i64) -> Option<Self> {
        if !(-POW2_LIMIT..=POW2_LIMIT).contains(&exponent) {
            return None;
        }
        let mut result = Self::from_text(b"1.0")?;
        if exponent == 0 {
            return Some(result);
        }
        let (mut remaining, mut factor) = if exponent > 0 {
            (exponent, Self::from_text(b"2.0")?)
        } else {
            (-exponent, Self::from_text(b"0.5")?)
        };
        loop {
            if remaining & 1 == 1 && !result.mul(&factor) {
                return None;
            }
            remaining >>= 1;
            if remaining == 0 {
                return Some(result);
            }
            let square = factor.clone();
            if !factor.mul(&square) {
                return None;
            }
        }
    }

    /// 2^exponent for `decimal_pow2`. Its text is `decimal_result_sci` with
    /// N = 0, which strips every leading and trailing zero, so only the value
    /// is observable and exact base-10 multiplication replaces stock's
    /// squaring (which is quadratic in the 20,000 fraction digits of 2^-20000).
    fn pow2_value(exponent: i64) -> Option<Self> {
        if !(-POW2_LIMIT..=POW2_LIMIT).contains(&exponent) {
            return None;
        }
        let magnitude = u32::try_from(exponent.unsigned_abs()).ok()?;
        let mut little_endian = vec![1];
        multiply_power(
            &mut little_endian,
            if exponent < 0 { 5 } else { 2 },
            magnitude,
        );
        let frac = if exponent < 0 {
            usize::try_from(magnitude).ok()?
        } else {
            0
        };
        if little_endian.len() < frac {
            little_endian.resize(frac, 0);
        }
        little_endian.reverse();
        Some(Self {
            negative: false,
            digits: little_endian,
            frac,
        })
    }

    /// `decimal_new`. NULL is `Ok(None)`. TEXT and INTEGER (and REAL and BLOB
    /// when `text_only`, as add/sub/mul/cmp/sum ask) are read as their text,
    /// a REAL as `sqlite3_value_text` renders it and a BLOB as its bytes; over
    /// [`MAX_DIGITS`] digits is "out of memory". Otherwise a REAL, or an
    /// 8-byte BLOB as a big-endian binary64, is expanded exactly; a non-finite
    /// one or a BLOB of another length is `Ok(None)` with no error.
    fn from_value(value: &SqliteValue, text_only: bool) -> Result<Option<Self>> {
        match value {
            SqliteValue::Null => Ok(None),
            SqliteValue::Float(real) if !text_only => Ok(Self::from_double(*real)),
            SqliteValue::Blob(bytes) if !text_only => Ok(<[u8; 8]>::try_from(bytes.as_ref())
                .ok()
                .and_then(|bytes| Self::from_double(f64::from_bits(u64::from_be_bytes(bytes))))),
            _ => Self::from_text(&value.text_bytes())
                .map(Some)
                .ok_or(FrankenError::OutOfMemory),
        }
    }

    /// `decimal_expand`: zeros in front until the integer part has
    /// `n_digit - n_frac` digits and behind until there are `n_frac` fraction
    /// digits. `false` is stock's OOM (more than [`MAX_DIGITS`] digits).
    fn expand(&mut self, n_digit: usize, n_frac: usize) -> bool {
        let Some(add_frac) = n_frac.checked_sub(self.frac) else {
            return false;
        };
        let Some(add_sig) = n_digit
            .checked_sub(self.digits.len())
            .and_then(|grow| grow.checked_sub(add_frac))
        else {
            return false;
        };
        if add_frac == 0 && add_sig == 0 {
            return true;
        }
        if n_digit + 1 > MAX_DIGITS {
            return false;
        }
        if add_sig > 0 {
            self.digits.splice(0..0, std::iter::repeat_n(0, add_sig));
        }
        self.digits.resize(self.digits.len() + add_frac, 0);
        self.frac += add_frac;
        true
    }

    /// `decimal_add`: self += other. Both are aligned to the larger fraction
    /// and one spare leading digit (one fewer when self already starts with a
    /// zero). `other` is left expanded. `false` is stock's OOM.
    fn add(&mut self, other: &mut Self) -> bool {
        let mut sig = self.digits.len() - self.frac;
        if sig > 0 && self.digits[0] == 0 {
            sig -= 1;
        }
        sig = sig.max(other.digits.len() - other.frac);
        let frac = self.frac.max(other.frac);
        let n_digit = sig + frac + 1;
        let self_expanded = self.expand(n_digit, frac);
        let other_expanded = other.expand(n_digit, frac);
        if !self_expanded
            || !other_expanded
            || self.digits.len() != n_digit
            || other.digits.len() != n_digit
        {
            return false;
        }
        if self.negative == other.negative {
            let mut carry = 0;
            for (mine, theirs) in self.digits.iter_mut().zip(&other.digits).rev() {
                let sum = *mine + *theirs + carry;
                if sum >= 10 {
                    carry = 1;
                    *mine = sum - 10;
                } else {
                    carry = 0;
                    *mine = sum;
                }
            }
        } else {
            // memcmp over the aligned digits picks the larger magnitude; a tie
            // keeps self's sign, so equal magnitudes can give "-0.00".
            let swap = self.digits < other.digits;
            if swap {
                self.negative = !self.negative;
            }
            let mut borrow = 0;
            for (mine, &theirs) in self.digits.iter_mut().zip(&other.digits).rev() {
                let (larger, smaller) = if swap {
                    (theirs, *mine)
                } else {
                    (*mine, theirs)
                };
                let difference = i16::from(larger) - i16::from(smaller) - borrow;
                if difference < 0 {
                    *mine = u8::try_from(difference + 10).expect("decimal digit");
                    borrow = 1;
                } else {
                    *mine = u8::try_from(difference).expect("decimal digit");
                    borrow = 0;
                }
            }
        }
        true
    }

    /// `decimalMul`: self *= other into a product of both lengths plus two
    /// digits, then trailing fraction zeros dropped down to the smaller of the
    /// two fraction lengths. `false` is stock's OOM (more than [`MAX_DIGITS`]
    /// digits), which leaves self unchanged.
    fn mul(&mut self, other: &Self) -> bool {
        let len = self.digits.len() + other.digits.len() + 2;
        if len > MAX_DIGITS {
            return false;
        }
        let min_frac = self.frac.min(other.frac);
        let mut product = vec![0_u8; len];
        for (i, &factor) in self.digits.iter().enumerate().rev() {
            let factor = u32::from(factor);
            let mut carry = 0_u32;
            // Stock's k = i + j + 3 for j = other.len() - 1 down to 0.
            let mut k = i + other.digits.len() + 2;
            for &theirs in other.digits.iter().rev() {
                let x = u32::from(product[k]) + factor * u32::from(theirs) + carry;
                product[k] = digit(x % 10);
                carry = x / 10;
                k -= 1;
            }
            let x = u32::from(product[k]) + carry;
            product[k] = digit(x % 10);
            product[k - 1] += digit(x / 10);
        }
        self.digits = product;
        self.frac += other.frac;
        self.negative ^= other.negative;
        while self.frac > min_frac && self.digits.last() == Some(&0) {
            self.frac -= 1;
            self.digits.pop();
        }
        true
    }

    /// `decimal_round`: keep N significant digits (counted after the leading
    /// zeros), rounding half up; the dropped digits become zeros, so the
    /// fraction length stays. N < 1 does nothing. `false` is stock's OOM.
    fn round(&mut self, significant: i32) -> bool {
        let Ok(mut keep) = usize::try_from(significant) else {
            return true;
        };
        if keep == 0 || self.digits.len() <= keep {
            return true;
        }
        keep += self.digits.iter().take_while(|&&d| d == 0).count();
        if self.digits.len() <= keep {
            return true;
        }
        if self.digits[keep] >= 5 {
            if self.digits[..keep].iter().all(|&d| d == 9) {
                // Stock prepends one zero and still rounds at index keep - 1,
                // now one digit further left: 999.5 to 3 digits is 1000.0.
                if !self.expand(self.digits.len() + 1, self.frac) {
                    return false;
                }
            }
            self.digits[keep - 1] += 1;
            let mut i = keep - 1;
            while i > 0 && self.digits[i] > 9 {
                self.digits[i] = 0;
                self.digits[i - 1] += 1;
                i -= 1;
            }
        }
        for d in &mut self.digits[keep..] {
            *d = 0;
        }
        true
    }

    /// `decimal_cmp`, which drops trailing fraction zeros but compares the
    /// digit arrays as they are otherwise: a value with leading zeros in front
    /// of its integer part compares as the longer number (stock's
    /// `decimal_cmp('1e-1', '0.1')` is 1).
    fn compare(&self, other: &Self) -> Ordering {
        let (mine, my_frac) = self.trimmed();
        let (theirs, their_frac) = other.trimmed();
        if self.negative != other.negative {
            return if self.negative {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let ((a, a_frac), (b, b_frac)) = if self.negative {
            ((theirs, their_frac), (mine, my_frac))
        } else {
            ((mine, my_frac), (theirs, their_frac))
        };
        // The integer-part lengths decide first, leading zeros included.
        let a_integer = a.len() - a_frac;
        let b_integer = b.len() - b_frac;
        let shared = a.len().min(b.len());
        a_integer
            .cmp(&b_integer)
            .then_with(|| a[..shared].cmp(&b[..shared]))
            .then_with(|| a.len().cmp(&b.len()))
    }

    /// The digits without trailing fraction zeros, and the fraction length left.
    fn trimmed(&self) -> (&[u8], usize) {
        let mut len = self.digits.len();
        let mut frac = self.frac;
        while frac > 0 && self.digits[len - 1] == 0 {
            len -= 1;
            frac -= 1;
        }
        (&self.digits[..len], frac)
    }

    /// `decimal_result`: the integer part without its leading zeros (at least
    /// one digit), then every fraction digit. A lone zero digit (or none)
    /// prints without a sign; other all-zero values keep it.
    fn to_text(&self) -> String {
        let len = self.digits.len();
        let negative = self.negative && !(len == 0 || (len == 1 && self.digits[0] == 0));
        let mut text = String::with_capacity(len + 3);
        if negative {
            text.push('-');
        }
        let integer = &self.digits[..len - self.frac];
        let first = integer
            .iter()
            .position(|&d| d != 0)
            .unwrap_or_else(|| integer.len().saturating_sub(1));
        if integer.is_empty() {
            text.push('0');
        }
        text.extend(integer[first..].iter().map(|&d| char::from(b'0' + d)));
        if self.frac > 0 {
            text.push('.');
            text.extend(
                self.digits[len - self.frac..]
                    .iter()
                    .map(|&d| char::from(b'0' + d)),
            );
        }
        text
    }

    /// `decimal_result_sci`: `+D.DDDe+XX`. Trailing zeros are dropped only
    /// while more than N digits remain (N < 1 counts as 0), counting the
    /// leading zeros of the digit array; leading zeros are then skipped.
    fn to_scientific(&self, significant: i32) -> String {
        let keep = usize::try_from(significant).unwrap_or(0);
        let mut end = self.digits.len();
        while end > keep && self.digits[end - 1] == 0 {
            end -= 1;
        }
        let start = self.digits[..end]
            .iter()
            .position(|&d| d != 0)
            .unwrap_or(end);
        let zero = [0_u8];
        let (shown, frac) = if start == end {
            (&zero[..], 0_i64)
        } else {
            let dropped = self.digits.len() - end;
            let frac = i64::try_from(self.frac).unwrap_or(i64::MAX)
                - i64::try_from(dropped).unwrap_or(i64::MAX);
            (&self.digits[start..end], frac)
        };
        let mut text = String::with_capacity(shown.len() + 8);
        text.push(if self.negative { '-' } else { '+' });
        text.push(char::from(b'0' + shown[0]));
        text.push('.');
        if shown.len() == 1 {
            text.push('0');
        } else {
            text.extend(shown[1..].iter().map(|&d| char::from(b'0' + d)));
        }
        let exponent = i64::try_from(shown.len()).unwrap_or(i64::MAX) - frac - 1;
        text.push_str(&format!("e{exponent:+03}"));
        text
    }
}

// Little-endian base-10 digits permit carry growth at the end of the vector.
// Multiplying by a u32 uses u64 intermediates, so every step is exact.
fn multiply_small(digits: &mut Vec<u8>, multiplier: u32) {
    let mut carry = 0_u64;
    for digit in digits.iter_mut() {
        let product = u64::from(*digit) * u64::from(multiplier) + carry;
        *digit = u8::try_from(product % 10).expect("decimal digit");
        carry = product / 10;
    }
    while carry != 0 {
        digits.push(u8::try_from(carry % 10).expect("decimal digit"));
        carry /= 10;
    }
}

fn multiply_power(digits: &mut Vec<u8>, base: u32, mut exponent: u32) {
    // Both 2^12 and 5^12 fit u32. Chunking avoids a full digit traversal
    // for every bit, including at decimal_pow2's +/-20000 boundaries.
    while exponent >= 12 {
        multiply_small(digits, base.pow(12));
        exponent -= 12;
    }
    if exponent != 0 {
        multiply_small(digits, base.pow(exponent));
    }
}

fn arity_error(name: &str, count: usize) -> FrankenError {
    FrankenError::internal(format!("{name} requires exactly {count} argument(s)"))
}

/// `decimalFunc`: `decimal(X [, N])` and `decimal_exp(X [, N])`. X is
/// converted first; N, read as `sqlite3_value_int`, rounds to N significant
/// digits when positive.
fn render(args: &[SqliteValue], scientific: bool) -> Result<SqliteValue> {
    let Some(value) = args.first() else {
        return Err(arity_error(
            if scientific { "decimal_exp" } else { "decimal" },
            1,
        ));
    };
    let decimal = Decimal::from_value(value, false)?;
    let significant = args.get(1).map_or(0, value_int);
    let Some(mut decimal) = decimal else {
        return Ok(SqliteValue::Null);
    };
    if significant > 0 && !decimal.round(significant) {
        return Err(FrankenError::OutOfMemory);
    }
    Ok(text_value(if scientific {
        decimal.to_scientific(significant)
    } else {
        decimal.to_text()
    }))
}

/// `decimal(X)`: X as a decimal; a REAL or an 8-byte BLOB expanded exactly.
pub struct DecimalFunc;

impl ScalarFunction for DecimalFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 1 {
            return Err(arity_error("decimal", 1));
        }
        render(args, false)
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "decimal"
    }
}

/// `decimal(X, N)`: X rounded to N significant digits.
struct DecimalRoundFunc;

impl ScalarFunction for DecimalRoundFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(arity_error("decimal", 2));
        }
        render(args, false)
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal"
    }
}

/// `decimal_exp(X)`: X in exponential notation.
struct DecimalExpFunc;

impl ScalarFunction for DecimalExpFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 1 {
            return Err(arity_error("decimal_exp", 1));
        }
        render(args, true)
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "decimal_exp"
    }
}

/// `decimal_exp(X, N)`: X rounded to N significant digits, in exponential
/// notation.
struct DecimalExpRoundFunc;

impl ScalarFunction for DecimalExpRoundFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() != 2 {
            return Err(arity_error("decimal_exp", 2));
        }
        render(args, true)
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_exp"
    }
}

/// `decimal_add(X, Y)`.
pub struct DecimalAddFunc;

impl ScalarFunction for DecimalAddFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let [left, right] = args else {
            return Err(arity_error("decimal_add", 2));
        };
        let left = Decimal::from_value(left, true)?;
        let right = Decimal::from_value(right, true)?;
        let (Some(mut left), Some(mut right)) = (left, right) else {
            return Err(FrankenError::OutOfMemory);
        };
        if !left.add(&mut right) {
            return Err(FrankenError::OutOfMemory);
        }
        Ok(text_value(left.to_text()))
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_add"
    }
}

/// `decimal_sub(X, Y)`: X plus Y with its sign flipped. A NULL Y is NULL
/// whatever X is.
pub struct DecimalSubFunc;

impl ScalarFunction for DecimalSubFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let [left, right] = args else {
            return Err(arity_error("decimal_sub", 2));
        };
        let left = Decimal::from_value(left, true)?;
        let right = Decimal::from_value(right, true)?;
        let Some(mut right) = right else {
            return Ok(SqliteValue::Null);
        };
        let Some(mut left) = left else {
            return Err(FrankenError::OutOfMemory);
        };
        right.negative = !right.negative;
        if !left.add(&mut right) {
            return Err(FrankenError::OutOfMemory);
        }
        Ok(text_value(left.to_text()))
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_sub"
    }
}

/// `decimal_mul(X, Y)`: NULL when either is NULL or the product would pass
/// the digit limit.
pub struct DecimalMulFunc;

impl ScalarFunction for DecimalMulFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let [left, right] = args else {
            return Err(arity_error("decimal_mul", 2));
        };
        let left = Decimal::from_value(left, true)?;
        let right = Decimal::from_value(right, true)?;
        let (Some(mut left), Some(right)) = (left, right) else {
            return Ok(SqliteValue::Null);
        };
        if !left.mul(&right) {
            return Ok(SqliteValue::Null);
        }
        Ok(text_value(left.to_text()))
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_mul"
    }
}

/// `decimal_cmp(X, Y)`: -1, 0 or 1; NULL when X (checked first) or Y is NULL.
pub struct DecimalCmpFunc;

impl ScalarFunction for DecimalCmpFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let [left, right] = args else {
            return Err(arity_error("decimal_cmp", 2));
        };
        let Some(left) = Decimal::from_value(left, true)? else {
            return Ok(SqliteValue::Null);
        };
        let Some(right) = Decimal::from_value(right, true)? else {
            return Ok(SqliteValue::Null);
        };
        Ok(SqliteValue::Integer(match left.compare(&right) {
            Ordering::Less => -1,
            Ordering::Equal => 0,
            Ordering::Greater => 1,
        }))
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &'static str {
        "decimal_cmp"
    }
}

/// `decimal_pow2(N)`: 2^N in exponential notation for an INTEGER N (read as
/// `sqlite3_value_int`); NULL for any other type.
struct DecimalPow2Func;

impl ScalarFunction for DecimalPow2Func {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let [value] = args else {
            return Err(arity_error("decimal_pow2", 1));
        };
        if !matches!(value, SqliteValue::Integer(_)) {
            return Ok(SqliteValue::Null);
        }
        Decimal::pow2_value(i64::from(value_int(value)))
            .map(|power| text_value(power.to_scientific(0)))
            .ok_or(FrankenError::OutOfMemory)
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &'static str {
        "decimal_pow2"
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CanonicalDecimal<'a> {
    Zero,
    NonZero {
        negative: bool,
        exp10: i128,
        sig_slice: &'a [u8],
    },
}

/// Parse a UTF-8 byte slice according to SQLite `ext/misc/decimal.c`'s
/// `decimalNewFromText` input rules into a zero-allocation canonical scientific
/// representation `(sign, exp10, significant_digits_slice)`.
///
/// Returns `None` if the input exceeds `MAX_DIGITS` digits (matching
/// `decimalCollFunc`'s limit/OOM fallback to `Ordering::Equal`).
fn parse_collation_decimal(bytes: &[u8]) -> Option<CanonicalDecimal<'_>> {
    // Cap exponent magnitudes well inside i128 so shifting by up to
    // MAX_DIGITS can never overflow while preserving total order.
    const MAX_COLL_EXP: i128 = 1_000_000_000_000_000_000_000_000_000_000;

    let mut i = 0;
    while i < bytes.len() && is_c_space(bytes[i]) {
        i += 1;
    }
    let mut negative = false;
    if let Some(&sign) = bytes.get(i) {
        if sign == b'-' {
            negative = true;
            i += 1;
        } else if sign == b'+' {
            i += 1;
        }
    }
    let rest = &bytes[i..];
    let (mantissa, exp_part) = rest
        .iter()
        .position(|&b| matches!(b, b'e' | b'E'))
        .map_or((rest, None), |pos| (&rest[..pos], Some(&rest[pos + 1..])));

    let mut total_digits: usize = 0;
    let mut last_dot_digit_idx: Option<usize> = None;
    let mut first_nonzero: Option<(usize, usize)> = None;
    let mut last_nonzero_byte_idx: usize = 0;

    for (byte_idx, &b) in mantissa.iter().enumerate() {
        if b.is_ascii_digit() {
            if total_digits >= MAX_DIGITS {
                return None;
            }
            if b != b'0' {
                if first_nonzero.is_none() {
                    first_nonzero = Some((byte_idx, total_digits));
                }
                last_nonzero_byte_idx = byte_idx;
            }
            total_digits += 1;
        } else if b == b'.' {
            last_dot_digit_idx = Some(total_digits);
        }
    }

    let Some((first_nonzero_byte_idx, first_nonzero_digit_idx)) = first_nonzero else {
        return Some(CanonicalDecimal::Zero);
    };

    let parsed_exp: i128 = if let Some(exp_bytes) = exp_part {
        let mut j = 0;
        let mut exp_neg = false;
        if let Some(&sign) = exp_bytes.first() {
            if sign == b'-' {
                exp_neg = true;
                j = 1;
            } else if sign == b'+' {
                j = 1;
            }
        }
        let mut mag: i128 = 0;
        for &b in &exp_bytes[j..] {
            if !b.is_ascii_digit() {
                break;
            }
            mag = mag
                .saturating_mul(10)
                .saturating_add(i128::from(b - b'0'))
                .min(MAX_COLL_EXP);
        }
        if exp_neg { -mag } else { mag }
    } else {
        0
    };

    let int_digits = last_dot_digit_idx.unwrap_or(total_digits);
    let exp10 =
        i128::try_from(int_digits).ok()? - i128::try_from(first_nonzero_digit_idx).ok()? - 1
            + parsed_exp;

    Some(CanonicalDecimal::NonZero {
        negative,
        exp10,
        sig_slice: &mantissa[first_nonzero_byte_idx..=last_nonzero_byte_idx],
    })
}

fn compare_canonical(left: CanonicalDecimal<'_>, right: CanonicalDecimal<'_>) -> Ordering {
    match (left, right) {
        (CanonicalDecimal::Zero, CanonicalDecimal::Zero) => Ordering::Equal,
        (CanonicalDecimal::Zero, CanonicalDecimal::NonZero { negative, .. }) => {
            if negative {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (CanonicalDecimal::NonZero { negative, .. }, CanonicalDecimal::Zero) => {
            if negative {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (
            CanonicalDecimal::NonZero {
                negative: l_neg,
                exp10: l_exp,
                sig_slice: l_sig,
            },
            CanonicalDecimal::NonZero {
                negative: r_neg,
                exp10: r_exp,
                sig_slice: r_sig,
            },
        ) => match (l_neg, r_neg) {
            (true, false) => Ordering::Less,
            (false, true) => Ordering::Greater,
            (neg, _) => {
                let mag = l_exp.cmp(&r_exp).then_with(|| {
                    l_sig
                        .iter()
                        .copied()
                        .filter(u8::is_ascii_digit)
                        .cmp(r_sig.iter().copied().filter(u8::is_ascii_digit))
                });
                if neg { mag.reverse() } else { mag }
            }
        },
    }
}

/// Arbitrary-precision decimal collation (`COLLATE decimal`).
///
/// Mirrors SQLite's `ext/misc/decimal.c` `decimalCollFunc` text-parsing rules
/// while comparing canonical scientific significands without allocating or
/// expanding exponents. Inputs exceeding `MAX_DIGITS` digits fall back
/// to `Ordering::Equal`.
#[derive(Debug, Clone, Copy, Default)]
pub struct DecimalCollation;

impl CollationFunction for DecimalCollation {
    fn name(&self) -> &str {
        "decimal"
    }

    fn compare(&self, left: &[u8], right: &[u8]) -> Ordering {
        let (Some(lhs), Some(rhs)) = (
            parse_collation_decimal(left),
            parse_collation_decimal(right),
        ) else {
            return Ordering::Equal;
        };
        compare_canonical(lhs, rhs)
    }
}

/// `decimal_sum`'s accumulator: absent until the first row (so an empty
/// input is NULL), then zero plus every non-NULL row read as text.
#[derive(Debug, Default)]
pub struct DecimalSumState {
    total: Option<Decimal>,
    /// A sum that passed the digit limit, which stock reports when the value
    /// is read.
    out_of_memory: bool,
}

impl DecimalSumState {
    fn accumulate(&mut self, args: &[SqliteValue], negate: bool) -> Result<()> {
        let [value] = args else {
            return Err(arity_error("decimal_sum", 1));
        };
        let total = self.total.get_or_insert_with(Decimal::zero);
        let Some(mut operand) = Decimal::from_value(value, true)? else {
            return Ok(());
        };
        if negate {
            operand.negative = !operand.negative;
        }
        if !self.out_of_memory && !total.add(&mut operand) {
            self.out_of_memory = true;
        }
        Ok(())
    }

    fn result(&self) -> Result<SqliteValue> {
        match &self.total {
            None => Ok(SqliteValue::Null),
            Some(_) if self.out_of_memory => Err(FrankenError::OutOfMemory),
            Some(total) => Ok(text_value(total.to_text())),
        }
    }
}

/// `decimal_sum(X)`: sum() in exact decimal arithmetic, as an aggregate and
/// as a window function (the inverse subtracts a row leaving the frame).
pub struct DecimalSumFunc;

impl AggregateFunction for DecimalSumFunc {
    type State = DecimalSumState;

    fn initial_state(&self) -> Self::State {
        DecimalSumState::default()
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        state.accumulate(args, false)
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        state.result()
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "decimal_sum"
    }
}

impl WindowFunction for DecimalSumFunc {
    type State = DecimalSumState;

    fn initial_state(&self) -> Self::State {
        DecimalSumState::default()
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        state.accumulate(args, false)
    }

    fn inverse(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        state.accumulate(args, true)
    }

    fn value(&self, state: &Self::State) -> Result<SqliteValue> {
        state.result()
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        state.result()
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "decimal_sum"
    }
}

/// Register the decimal extension's functions, as `sqlite3_decimal_init`
/// does (its `decimal` collation is [`DecimalCollation`]).
pub fn register(registry: &mut FunctionRegistry) {
    registry.register_scalar(DecimalFunc);
    registry.register_scalar(DecimalRoundFunc);
    registry.register_scalar(DecimalExpFunc);
    registry.register_scalar(DecimalExpRoundFunc);
    registry.register_scalar(DecimalCmpFunc);
    registry.register_scalar(DecimalAddFunc);
    registry.register_scalar(DecimalSubFunc);
    registry.register_scalar(DecimalMulFunc);
    registry.register_scalar(DecimalPow2Func);
    registry.register_aggregate(DecimalSumFunc);
    registry.register_window(DecimalSumFunc);
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a call returned, in the shape the stock rows below are written.
    #[derive(Debug, PartialEq, Eq)]
    enum Outcome {
        Text(String),
        Integer(i64),
        Null,
        OutOfMemory,
    }

    use Outcome::{Integer as I, Null as N, OutOfMemory as Oom};

    #[allow(non_snake_case)]
    fn T(text: &str) -> Outcome {
        Outcome::Text(text.to_owned())
    }

    fn text(value: &str) -> SqliteValue {
        SqliteValue::Text(value.into())
    }

    fn blob(bytes: &[u8]) -> SqliteValue {
        SqliteValue::Blob(bytes.to_vec().into())
    }

    fn real(value: f64) -> SqliteValue {
        SqliteValue::Float(value)
    }

    fn int(value: i64) -> SqliteValue {
        SqliteValue::Integer(value)
    }

    fn registry() -> FunctionRegistry {
        let mut registry = FunctionRegistry::new();
        crate::register_misc_scalars(&mut registry);
        registry
    }

    fn call(registry: &FunctionRegistry, name: &str, args: &[SqliteValue]) -> Outcome {
        let arity = i32::try_from(args.len()).unwrap();
        let function = registry
            .find_scalar(name, arity)
            .unwrap_or_else(|| panic!("{name}/{arity} is registered"));
        match function.invoke(args) {
            Ok(SqliteValue::Text(value)) => Outcome::Text(value.to_string()),
            Ok(SqliteValue::Integer(value)) => Outcome::Integer(value),
            Ok(SqliteValue::Null) => Outcome::Null,
            Ok(other) => panic!("{name}{args:?} returned {other:?}"),
            Err(FrankenError::OutOfMemory) => Outcome::OutOfMemory,
            Err(error) => panic!("{name}{args:?} failed: {error}"),
        }
    }

    fn check(rows: &[(&str, Vec<SqliteValue>, Outcome)]) {
        let registry = registry();
        let mut wrong = Vec::new();
        for (name, args, expected) in rows {
            let got = call(&registry, name, args);
            if got != *expected {
                wrong.push(format!("{name}{args:?}: got {got:?}, stock {expected:?}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    // Expected values in the tests below are the SQLite 3.54.1 shell's
    // (sqlite-amalgamation-3540100 shell.c, which compiles ext/misc/decimal.c),
    // run 2026-12-07 on the t187 probes p13, p15, p16 and p17 (bd-b0rs4).

    #[test]
    fn decimal_keeps_every_digit_stock_keeps_bd_b0rs4() {
        check(&[
            ("decimal", vec![text("1.10")], T("1.10")),
            ("decimal", vec![text("-00012.3400")], T("-12.3400")),
            ("decimal", vec![text("0.000")], T("0.000")),
            ("decimal", vec![text("-0.0")], T("0.0")),
            ("decimal", vec![text(".5")], T("0.5")),
            ("decimal", vec![text("5.")], T("5")),
            ("decimal", vec![text("1.23")], T("1.23")),
            ("decimal", vec![text("001.230")], T("1.230")),
            ("decimal", vec![text("0.0")], T("0.0")),
            ("decimal", vec![text("-1.50")], T("-1.50")),
            ("decimal", vec![text("42")], T("42")),
            ("decimal", vec![text("0")], T("0")),
            ("decimal", vec![text("000.000")], T("0.000")),
            ("decimal", vec![text("00042")], T("42")),
            ("decimal", vec![text("1.50000")], T("1.50000")),
            ("decimal", vec![text("3.14000")], T("3.14000")),
            ("decimal", vec![text(" -0012.50 ")], T("-12.50")),
            ("decimal", vec![text("\t7")], T("7")),
            ("decimal", vec![text("7\u{0}8")], T("78")),
            ("decimal", vec![text("\u{661}\u{662}")], T("0")),
            ("decimal", vec![text("1,234.5")], T("1234.5")),
            ("decimal", vec![SqliteValue::Null], N),
        ]);
    }

    #[test]
    fn decimal_reads_malformed_text_the_way_stock_does_bd_b0rs4() {
        check(&[
            ("decimal", vec![text("abc")], T("0")),
            ("decimal", vec![text("1a2")], T("12")),
            ("decimal", vec![text(" 12 ")], T("12")),
            ("decimal", vec![text("1.2.3")], T("12.3")),
            ("decimal", vec![text("--5")], T("-5")),
            ("decimal", vec![text("+-5")], T("5")),
            ("decimal", vec![text("")], T("0")),
            ("decimal", vec![text("1e")], T("1")),
            ("decimal", vec![text("1e+")], T("1")),
            ("decimal", vec![text("2e1x2")], T("2000000000000")),
            ("decimal_add", vec![text(""), text("1")], T("1")),
            ("decimal_add", vec![text("."), text("1")], T("1")),
            ("decimal_add", vec![text("+."), text("1")], T("1")),
            ("decimal_add", vec![text("1e"), text("1")], T("2")),
            ("decimal_add", vec![text("1e+"), text("1")], T("2")),
            ("decimal_add", vec![text("1e--2"), text("1")], T("1.01")),
            (
                "decimal_add",
                vec![text("1e2e3"), text("1")],
                T("100000000000000000000001"),
            ),
            ("decimal_add", vec![text("1.2.3"), text("1")], T("13.3")),
            ("decimal_add", vec![text("1e 2"), text("1")], T("101")),
        ]);
    }

    #[test]
    fn decimal_exponents_shift_digits_as_stock_does_bd_b0rs4() {
        check(&[
            ("decimal", vec![text("1e3")], T("1000")),
            ("decimal", vec![text("1.50e1")], T("15.0")),
            ("decimal", vec![text("1.5e-3")], T("0.0015")),
            ("decimal", vec![text("12e-1")], T("1.2")),
            ("decimal", vec![text("100e-2")], T("1.00")),
            ("decimal", vec![text("0.0e5")], T("0")),
            ("decimal", vec![text("-1.0e-1")], T("-0.10")),
            ("decimal", vec![text("123.456e2")], T("12345.6")),
            ("decimal", vec![text("123.456e-5")], T("0.00123456")),
            ("decimal", vec![text("1.25e3")], T("1250")),
            ("decimal", vec![text("-12.5E-2")], T("-0.125")),
            ("decimal", vec![text("+.5e+1")], T("5")),
            ("decimal", vec![text("12.e-1")], T("1.2")),
            ("decimal", vec![text("-0e20")], T("0")),
            ("decimal", vec![text("e-1")], T("0.0")),
            ("decimal", vec![text(".5e-1")], T("0.05")),
            ("decimal", vec![text("e5")], T("0")),
            ("decimal", vec![text("-e3")], T("0")),
            ("decimal", vec![text(".e-2")], T("0.00")),
            ("decimal", vec![text("5e-0")], T("5")),
            ("decimal", vec![text("5.e+0")], T("5")),
            ("decimal", vec![text("0.5e1")], T("5")),
            ("decimal", vec![text("0.05e1")], T("0.5")),
        ]);
    }

    #[test]
    fn decimal_of_integer_real_and_blob_bd_b0rs4() {
        check(&[
            ("decimal", vec![int(12)], T("12")),
            ("decimal", vec![int(-7)], T("-7")),
            ("decimal", vec![int(0)], T("0")),
            ("decimal", vec![int(i64::MAX)], T("9223372036854775807")),
            ("decimal", vec![int(i64::MIN)], T("-9223372036854775808")),
            ("decimal", vec![real(2.0)], T("2")),
            ("decimal", vec![real(0.5)], T("0.5")),
            ("decimal", vec![real(-0.0)], T("0")),
            ("decimal", vec![real(0.0)], T("0")),
            ("decimal", vec![real(1e20)], T("100000000000000000000")),
            ("decimal", vec![real(-0.5)], T("-0.5")),
            ("decimal", vec![real(1.0)], T("1")),
            (
                "decimal",
                vec![real(47.49)],
                T("47.49000000000000198951966012828052043914794921875"),
            ),
            (
                "decimal",
                vec![blob(&[0x3f, 0xf0, 0, 0, 0, 0, 0, 0])],
                T("1"),
            ),
            ("decimal", vec![blob(&[0x40, 0, 0, 0, 0, 0, 0, 0])], T("2")),
            (
                "decimal",
                vec![blob(&[0xbf, 0xe0, 0, 0, 0, 0, 0, 0])],
                T("-0.5"),
            ),
            ("decimal", vec![blob(&[0])], N),
            ("decimal", vec![blob(&[1])], N),
            ("decimal", vec![blob(&[0x7f, 0xf8, 0, 0, 0, 0, 0, 0])], N),
            ("decimal", vec![blob(&[0xff, 0xf0, 0, 0, 0, 0, 0, 0])], N),
            ("decimal", vec![real(f64::INFINITY)], N),
            ("decimal", vec![real(f64::NAN)], N),
        ]);
        // A NaN with its sign bit set goes through stock's expansion as some
        // finite value: 1027 characters, starting with 28 zero digits after
        // the point (probe p16 v10).
        let registry = registry();
        let Outcome::Text(signed_nan) = call(
            &registry,
            "decimal",
            &[blob(&[0xff, 0xf8, 0, 0, 0, 0, 0, 0])],
        ) else {
            panic!("negative NaN blob is not NULL in stock");
        };
        assert_eq!(signed_nan.len(), 1027);
        assert!(signed_nan.starts_with(&format!("0.{}", "0".repeat(28))));
    }

    #[test]
    fn decimal_and_decimal_exp_round_to_n_significant_digits_bd_b0rs4() {
        check(&[
            ("decimal", vec![text("1234.5678"), int(3)], T("1230.0000")),
            ("decimal", vec![text("1234.5678"), int(6)], T("1234.5700")),
            ("decimal", vec![text("9.99"), int(2)], T("10.00")),
            ("decimal", vec![text("-9.95"), int(2)], T("-10.00")),
            ("decimal", vec![text("0.0001234"), int(2)], T("0.0001200")),
            ("decimal", vec![text("123"), int(0)], T("123")),
            ("decimal", vec![text("123"), int(-1)], T("123")),
            (
                "decimal",
                vec![real(1.1), int(5)],
                T("1.100000000000000000000000000000000000000000000000000"),
            ),
            ("decimal", vec![text("99.5"), int(2)], T("100.0")),
            ("decimal", vec![text("5"), int(1)], T("5")),
            ("decimal", vec![text("0.000"), int(1)], T("0.000")),
            ("decimal", vec![text("1.5"), int(4_294_967_298)], T("1.5")),
            ("decimal", vec![text("123.456"), text("2")], T("120.000")),
            ("decimal", vec![text("123.456"), real(2.9)], T("120.000")),
            (
                "decimal",
                vec![text("123.456"), SqliteValue::Null],
                T("123.456"),
            ),
            ("decimal", vec![SqliteValue::Null, int(2)], N),
            ("decimal", vec![text("999.5"), int(3)], T("1000.0")),
            ("decimal", vec![text("0.0"), int(2)], T("0.0")),
            ("decimal", vec![real(123_456_789.0), int(2)], T("120000000")),
            ("decimal", vec![text("9.99"), int(1)], T("10.00")),
            ("decimal", vec![text("-0.05"), int(1)], T("-0.05")),
            ("decimal", vec![text("0.0"), int(1)], T("0.0")),
            ("decimal", vec![text("1"), int(5)], T("1")),
            ("decimal", vec![text("99999.9"), int(3)], T("100000.0")),
            ("decimal", vec![text("1.5"), text("1e1")], T("2.0")),
            ("decimal", vec![text("1234.5"), text(" 2")], T("1200.0")),
            ("decimal", vec![text("1234.5"), text("2abc")], T("1200.0")),
            ("decimal", vec![text("1234.5"), blob(b"2")], T("1200.0")),
            (
                "decimal_exp",
                vec![text("1234.5678"), int(3)],
                T("+1.23e+03"),
            ),
            ("decimal_exp", vec![real(1.1), int(4)], T("+1.1e+00")),
            ("decimal_exp", vec![text("0.00120"), int(3)], T("+1.2e-03")),
            ("decimal_exp", vec![text("0.00120"), int(4)], T("+1.2e-03")),
            ("decimal_exp", vec![text("0.00120"), int(5)], T("+1.20e-03")),
            ("decimal_exp", vec![text("0.00120"), int(9)], T("+1.20e-03")),
            ("decimal_exp", vec![real(0.25), int(2)], T("+2.5e-01")),
            ("decimal_exp", vec![real(0.25), int(30)], T("+2.5e-01")),
            ("decimal_exp", vec![text("999.5"), int(3)], T("+1.00e+03")),
            ("decimal_exp", vec![text("-999.5"), int(3)], T("-1.00e+03")),
            ("decimal_exp", vec![text("0.0"), int(2)], T("+0.0e+00")),
            ("decimal_exp", vec![text("100"), int(2)], T("+1.0e+02")),
            ("decimal_exp", vec![real(1e300), int(5)], T("+1.0e+300")),
            ("decimal_exp", vec![real(5e-324), int(3)], T("+4.94e-324")),
            ("decimal_exp", vec![real(2.5), int(1)], T("+3.0e+00")),
            (
                "decimal_exp",
                vec![blob(&[0x3f, 0xf0, 0, 0, 0, 0, 0, 0]), int(3)],
                T("+1.0e+00"),
            ),
            ("decimal_exp", vec![text("9.99"), int(1)], T("+1.0e+01")),
            ("decimal_exp", vec![text("0.05"), int(1)], T("+5.0e-02")),
            ("decimal_exp", vec![real(0.1), int(3)], T("+1.0e-01")),
            ("decimal_exp", vec![real(-1.5), int(1)], T("-2.0e+00")),
            ("decimal_exp", vec![real(1e-10), int(2)], T("+1.0e-10")),
            (
                "decimal_exp",
                vec![real(123_456.0), int(4)],
                T("+1.235e+05"),
            ),
            ("decimal_exp", vec![real(1e22), int(3)], T("+1.0e+22")),
        ]);
    }

    #[test]
    fn decimal_exp_without_rounding_bd_b0rs4() {
        check(&[
            ("decimal_exp", vec![text("123.45")], T("+1.2345e+02")),
            ("decimal_exp", vec![text("0.00120")], T("+1.2e-03")),
            ("decimal_exp", vec![text("0")], T("+0.0e+00")),
            ("decimal_exp", vec![text("-0.5")], T("-5.0e-01")),
            ("decimal_exp", vec![text("100")], T("+1.0e+02")),
            ("decimal_exp", vec![text("100.00")], T("+1.0e+02")),
            ("decimal_exp", vec![text("abc")], T("+0.0e+00")),
            ("decimal_exp", vec![SqliteValue::Null], N),
            (
                "decimal_exp",
                vec![blob(&[0x3f, 0xf0, 0, 0, 0, 0, 0, 0])],
                T("+1.0e+00"),
            ),
            ("decimal_exp", vec![text("12300")], T("+1.23e+04")),
            ("decimal_exp", vec![text("-0.0012")], T("-1.2e-03")),
            (
                "decimal_exp",
                vec![real(0.1)],
                T("+1.000000000000000055511151231257827021181583404541015625e-01"),
            ),
        ]);
    }

    #[test]
    fn decimal_add_and_sub_keep_the_longer_fraction_bd_b0rs4() {
        check(&[
            ("decimal_add", vec![text("0.10"), text("0.20")], T("0.30")),
            ("decimal_add", vec![text("1.10"), text("-1.1")], T("0.00")),
            ("decimal_add", vec![text("-1"), text("1")], T("-0")),
            ("decimal_add", vec![text("abc"), text("1")], T("1")),
            ("decimal_add", vec![text("999.9"), text("0.1")], T("1000.0")),
            ("decimal_add", vec![text("-5.5"), text("2.25")], T("-3.25")),
            (
                "decimal_add",
                vec![text("0.001"), text("-0.0010")],
                T("0.0000"),
            ),
            ("decimal_add", vec![real(1.5), int(1)], T("2.5")),
            ("decimal_add", vec![text("1e2"), text("1")], T("101")),
            ("decimal_add", vec![text("1.1"), text("2.2")], T("3.3")),
            ("decimal_add", vec![text("0.1"), text("0.2")], T("0.3")),
            ("decimal_add", vec![text("10.50"), text("3.75")], T("14.25")),
            ("decimal_add", vec![text("0"), text("0")], T("0")),
            ("decimal_add", vec![text("-5"), text("3")], T("-2")),
            ("decimal_add", vec![text("3"), text("-5")], T("-2")),
            (
                "decimal_add",
                vec![text("123.450"), text("0.55")],
                T("124.000"),
            ),
            (
                "decimal_add",
                vec![text("123456789.987654321"), text("0.000000001")],
                T("123456789.987654322"),
            ),
            (
                "decimal_add",
                vec![text("1e30"), text("1")],
                T("1000000000000000000000000000001"),
            ),
            ("decimal_add", vec![text(".5"), text("-0.2")], T("0.3")),
            ("decimal_add", vec![real(1.5), text("0.25")], T("1.75")),
            ("decimal_add", vec![blob(b"1.5"), int(1)], T("2.5")),
            ("decimal_add", vec![text("1"), text("-1")], T("0")),
            ("decimal_add", vec![text("-1"), text("1.0")], T("-0.0")),
            ("decimal_add", vec![text("0.5"), text("-0.50")], T("0.00")),
            ("decimal_add", vec![text("-0.0"), text("0")], T("0.0")),
            ("decimal_add", vec![text("999"), text("1")], T("1000")),
            (
                "decimal_add",
                vec![text("-999.99"), text("-0.01")],
                T("-1000.00"),
            ),
            (
                "decimal_add",
                vec![text("0.0001"), text("1000")],
                T("1000.0001"),
            ),
            ("decimal_add", vec![text("00000.5"), text("0.5")], T("1.0")),
            ("decimal_add", vec![real(f64::NEG_INFINITY), int(0)], T("0")),
            ("decimal_sub", vec![text("1"), text("0.001")], T("0.999")),
            ("decimal_sub", vec![text("0.10"), text("0.10")], T("0.00")),
            ("decimal_sub", vec![text("-1"), text("-1.00")], T("-0.00")),
            ("decimal_sub", vec![text("5"), text("x")], T("5")),
            ("decimal_sub", vec![text("5.00"), text("1.23")], T("3.77")),
            ("decimal_sub", vec![text("1.0"), text("3.0")], T("-2.0")),
            ("decimal_sub", vec![text("42.5"), text("42.5")], T("0.0")),
            ("decimal_sub", vec![text("1"), text("5")], T("-4")),
            ("decimal_sub", vec![text("1e-3"), text("2e-3")], T("-0.001")),
            ("decimal_sub", vec![text("0"), text("0")], T("0")),
            ("decimal_sub", vec![text("5"), text("0")], T("5")),
            ("decimal_sub", vec![real(f64::INFINITY), int(1)], T("-1")),
        ]);
    }

    #[test]
    fn decimal_null_operands_follow_stock_bd_b0rs4() {
        // decimal.c gives a NULL Decimal to decimal_result for these, which
        // reports SQLITE_NOMEM: "out of memory", not NULL.
        check(&[
            ("decimal_add", vec![SqliteValue::Null, text("1")], Oom),
            ("decimal_add", vec![text("1"), SqliteValue::Null], Oom),
            ("decimal_sub", vec![SqliteValue::Null, text("1")], Oom),
            ("decimal_sub", vec![text("1"), SqliteValue::Null], N),
            ("decimal_sub", vec![SqliteValue::Null, SqliteValue::Null], N),
            ("decimal_mul", vec![SqliteValue::Null, text("2")], N),
            ("decimal_mul", vec![text("1"), SqliteValue::Null], N),
            ("decimal_mul", vec![SqliteValue::Null, SqliteValue::Null], N),
            ("decimal_cmp", vec![SqliteValue::Null, text("1")], N),
            ("decimal_cmp", vec![text("1"), SqliteValue::Null], N),
            ("decimal_pow2", vec![SqliteValue::Null], N),
        ]);
    }

    #[test]
    fn decimal_mul_trims_only_down_to_the_shorter_fraction_bd_b0rs4() {
        check(&[
            ("decimal_mul", vec![text("1.5"), text("-2.25")], T("-3.375")),
            ("decimal_mul", vec![text("1.50"), text("2")], T("3")),
            ("decimal_mul", vec![text("1.50"), text("2.0")], T("3.0")),
            ("decimal_mul", vec![text("0.10"), text("0.10")], T("0.01")),
            ("decimal_mul", vec![text("-0"), text("5")], T("0")),
            ("decimal_mul", vec![text("100"), text("0.010")], T("1")),
            ("decimal_mul", vec![text("abc"), text("2")], T("0")),
            ("decimal_mul", vec![text("2.5"), text("4")], T("10")),
            ("decimal_mul", vec![real(1.5), int(2)], T("3")),
            ("decimal_mul", vec![text("1.5"), text("2.5")], T("3.75")),
            ("decimal_mul", vec![text("1.1"), text("2.0")], T("2.2")),
            ("decimal_mul", vec![text("19.99"), text("100")], T("1999")),
            ("decimal_mul", vec![text("14.25"), text("2")], T("28.5")),
            ("decimal_mul", vec![text("12345.6789"), text("0")], T("0")),
            ("decimal_mul", vec![text("3.14"), text("1")], T("3.14")),
            ("decimal_mul", vec![text("-3"), text("-4")], T("12")),
            (
                "decimal_mul",
                vec![text("0.001"), text("0.001")],
                T("0.000001"),
            ),
            ("decimal_mul", vec![text("-1"), text("0")], T("-0")),
            ("decimal_mul", vec![text("-0.5"), text("0.0")], T("-0.0")),
            ("decimal_mul", vec![text("12.5e-3"), text("8e1")], T("1")),
            (
                "decimal_mul",
                vec![real(1e20), text("1")],
                T("100000000000000000000"),
            ),
        ]);
    }

    #[test]
    fn decimal_cmp_matches_stock_including_its_leading_zero_quirk_bd_b0rs4() {
        check(&[
            ("decimal_cmp", vec![text("1.0"), text("1")], I(0)),
            ("decimal_cmp", vec![text("-0"), text("0")], I(0)),
            ("decimal_cmp", vec![text("1.10"), text("1.1")], I(0)),
            ("decimal_cmp", vec![text("-2"), text("-10")], I(1)),
            ("decimal_cmp", vec![text("abc"), text("0")], I(0)),
            ("decimal_cmp", vec![text("0.01"), text("0.1")], I(-1)),
            ("decimal_cmp", vec![text("10"), text("9.999")], I(1)),
            ("decimal_cmp", vec![text("-0.5"), text("0.5")], I(-1)),
            ("decimal_cmp", vec![real(1.5), text("1.5")], I(0)),
            ("decimal_cmp", vec![text("1.23"), text("4.56")], I(-1)),
            ("decimal_cmp", vec![text("4.56"), text("1.23")], I(1)),
            ("decimal_cmp", vec![text("1.0"), text("1.0")], I(0)),
            ("decimal_cmp", vec![text("-5"), text("3")], I(-1)),
            ("decimal_cmp", vec![text("3.14"), text("3.14")], I(0)),
            ("decimal_cmp", vec![text("007.50"), text("7.5")], I(0)),
            ("decimal_cmp", vec![text("-10"), text("-5")], I(-1)),
            ("decimal_cmp", vec![text("-5"), text("-10")], I(1)),
            ("decimal_cmp", vec![text("0.10"), text(".1")], I(0)),
            ("decimal_cmp", vec![text("-0.5"), text("-0.50")], I(0)),
            ("decimal_cmp", vec![text("123e-2"), text("1.230")], I(0)),
            ("decimal_cmp", vec![text(".5"), text("0.5")], I(0)),
            ("decimal_cmp", vec![text("1e-1"), text("0.1")], I(1)),
            ("decimal_cmp", vec![blob(b"1"), int(1)], I(0)),
            ("decimal_cmp", vec![text("10.00"), text("9.99")], I(1)),
            ("decimal_cmp", vec![real(f64::INFINITY), int(0)], I(0)),
        ]);
    }

    #[test]
    fn decimal_pow2_reads_an_int_and_refuses_past_twenty_thousand_bd_b0rs4() {
        check(&[
            ("decimal_pow2", vec![int(10)], T("+1.024e+03")),
            ("decimal_pow2", vec![int(-3)], T("+1.25e-01")),
            ("decimal_pow2", vec![int(0)], T("+1.0e+00")),
            (
                "decimal_pow2",
                vec![int(64)],
                T("+1.8446744073709551616e+19"),
            ),
            ("decimal_pow2", vec![int(i64::MIN)], T("+1.0e+00")),
            ("decimal_pow2", vec![int(4_294_967_299)], T("+8.0e+00")),
            ("decimal_pow2", vec![int(20_001)], Oom),
            ("decimal_pow2", vec![int(-20_001)], Oom),
            ("decimal_pow2", vec![text("3")], N),
            ("decimal_pow2", vec![real(1.0)], N),
        ]);
        // The squaring that decimalFromDouble uses and the direct product that
        // decimal_pow2 uses agree in value at the limits. Their scientific text
        // says so: it has every digit but the outer zeros. `compare` does not,
        // since stock counts leading zeros and squaring leaves some.
        // (+/-20000 itself is left to the direct product: squaring there is
        // stock's quadratic cost.)
        for exponent in [-2000, -1076, -1074, -1, 0, 1, 971, 2000] {
            let squared = Decimal::pow2_by_squaring(exponent).unwrap();
            let direct = Decimal::pow2_value(exponent).unwrap();
            assert_eq!(
                squared.to_scientific(0),
                direct.to_scientific(0),
                "2^{exponent}"
            );
        }
    }

    #[test]
    fn digit_limit_is_out_of_memory_except_in_decimal_mul_bd_b0rs4() {
        let registry = registry();
        let length = |outcome: Outcome| match outcome {
            Outcome::Text(value) => value.len(),
            other => panic!("expected text, got {other:?}"),
        };
        // Stock stops reading an exponent once it reaches 1,000,000, so these
        // stay under the 10,000,000-digit limit (probe p15 u06-u08).
        let huge = call(
            &registry,
            "decimal_add",
            &[text("1e9223372036854775807"), text("1")],
        );
        let Outcome::Text(huge) = huge else {
            panic!("1e9223372036854775807 + 1 is text in stock");
        };
        assert_eq!(huge.len(), 9_223_373);
        assert!(huge.ends_with("001"));
        let tiny = call(
            &registry,
            "decimal_add",
            &[text("1e-9223372036854775808"), text("1")],
        );
        let Outcome::Text(tiny) = tiny else {
            panic!("1e-9223372036854775808 + 1 is text in stock");
        };
        assert_eq!(tiny.len(), 9_223_374);
        assert!(tiny.starts_with("1.00") && tiny.ends_with("001"));
        assert_eq!(
            length(call(
                &registry,
                "decimal_add",
                &[text("1e1000000"), text("1")]
            )),
            1_000_001
        );
        assert_eq!(
            length(call(&registry, "decimal", &[text("1e9999999")])),
            10_000_000
        );
        assert_eq!(
            length(call(&registry, "decimal", &[text("1e-9999999")])),
            10_000_001
        );
        assert_eq!(
            length(call(&registry, "decimal", &[text("12e9999998")])),
            10_000_000
        );
        assert_eq!(
            length(call(
                &registry,
                "decimal_add",
                &[text("9e9999997"), text("1")]
            )),
            9_999_998
        );
        // One digit more is SQLITE_NOMEM (probe p17 x02, x05, x09), and NULL
        // from decimal_mul (x03); a NULL first operand of decimal_cmp is
        // checked before the second is read (x10).
        check(&[
            ("decimal", vec![text("12e9999999")], Oom),
            ("decimal_add", vec![text("9e9999998"), text("1")], Oom),
            ("decimal_mul", vec![text("1e5000000"), text("1e5000000")], N),
            (
                "decimal_cmp",
                vec![text("12e9999999"), SqliteValue::Null],
                Oom,
            ),
            (
                "decimal_cmp",
                vec![SqliteValue::Null, text("12e9999999")],
                N,
            ),
        ]);
        let mut digits = "9".repeat(MAX_DIGITS);
        assert!(Decimal::from_text(digits.as_bytes()).is_some());
        digits.push('9');
        assert!(Decimal::from_text(digits.as_bytes()).is_none());
    }

    fn sum_over(rows: &[SqliteValue]) -> Result<SqliteValue> {
        let mut state = AggregateFunction::initial_state(&DecimalSumFunc);
        for row in rows {
            AggregateFunction::step(&DecimalSumFunc, &mut state, std::slice::from_ref(row))?;
        }
        AggregateFunction::finalize(&DecimalSumFunc, state)
    }

    #[test]
    fn decimal_sum_aggregate_matches_stock_bd_b0rs4() {
        // Probe p13 e01-e05.
        assert_eq!(
            sum_over(&[text("0.10"), text("0.2"), text("-0.30")]).unwrap(),
            text("0.00")
        );
        assert_eq!(
            sum_over(&[SqliteValue::Null, SqliteValue::Null]).unwrap(),
            text("0")
        );
        assert_eq!(sum_over(&[]).unwrap(), SqliteValue::Null);
        assert_eq!(
            sum_over(&[real(1.5), text("abc"), int(2)]).unwrap(),
            text("3.5")
        );
        assert_eq!(
            sum_over(&[real(1e20), int(1)]).unwrap(),
            text("100000000000000000001")
        );
        assert!(matches!(
            sum_over(&[text("12e9999999")]),
            Err(FrankenError::OutOfMemory)
        ));
        let registry = registry();
        assert!(registry.find_aggregate("decimal_sum", 1).is_some());
        assert!(registry.find_window("decimal_sum", 1).is_some());
    }

    #[test]
    fn decimal_sum_window_inverse_keeps_stock_fraction_lengths_bd_b0rs4() {
        // Probe p13 w01: ROWS BETWEEN 1 PRECEDING AND CURRENT ROW over
        // '0.1', '0.25', NULL, '1' gives 0.1, 0.35, 0.25, 1.00.
        let rows = [text("0.1"), text("0.25"), SqliteValue::Null, text("1")];
        let mut state = WindowFunction::initial_state(&DecimalSumFunc);
        let mut values = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            WindowFunction::step(&DecimalSumFunc, &mut state, std::slice::from_ref(row)).unwrap();
            if index >= 2 {
                WindowFunction::inverse(
                    &DecimalSumFunc,
                    &mut state,
                    std::slice::from_ref(&rows[index - 2]),
                )
                .unwrap();
            }
            values.push(WindowFunction::value(&DecimalSumFunc, &state).unwrap());
        }
        assert_eq!(
            values,
            [text("0.1"), text("0.35"), text("0.25"), text("1.00")]
        );
        assert_eq!(
            WindowFunction::finalize(&DecimalSumFunc, state).unwrap(),
            text("1.00")
        );
        // Before any row the value is NULL, as stock's empty aggregate context.
        let empty = WindowFunction::initial_state(&DecimalSumFunc);
        assert_eq!(
            WindowFunction::value(&DecimalSumFunc, &empty).unwrap(),
            SqliteValue::Null
        );
    }

    /// A deterministic generator for the value checks below.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            self.0 >> 33
        }
    }

    /// Parse a decimal result into (mantissa, fraction digits).
    fn parse_exact(value: &SqliteValue) -> (i128, u32) {
        let SqliteValue::Text(text) = value else {
            panic!("expected text, got {value:?}");
        };
        let text = text.to_string();
        let (integer, fraction) = text.split_once('.').unwrap_or((&text, ""));
        let mantissa: i128 = format!("{integer}{fraction}").parse().unwrap();
        (mantissa, u32::try_from(fraction.len()).unwrap())
    }

    fn rescale(mantissa: i128, from: u32, to: u32) -> i128 {
        mantissa * 10_i128.pow(to - from)
    }

    #[test]
    fn arithmetic_values_agree_with_i128_bd_b0rs4() {
        // Independent of the stock rows: each result, read back as an exact
        // number, equals i128 arithmetic on the operands, and the fraction
        // lengths follow decimal.c's rules (max for add/sub; sum of both
        // trimmed no lower than the shorter for mul).
        let mut rng = Lcg(0x00b0_5450_dec1_0a15);
        for _ in 0..3000 {
            let a_frac = u32::try_from(rng.next() % 6).unwrap();
            let b_frac = u32::try_from(rng.next() % 6).unwrap();
            let a = i128::from(i64::try_from(rng.next() % 2_000_000_001).unwrap() - 1_000_000_000);
            let b = i128::from(i64::try_from(rng.next() % 2_000_000_001).unwrap() - 1_000_000_000);
            let spell = |mantissa: i128, frac: u32| {
                let digits = mantissa.unsigned_abs().to_string();
                let width = usize::try_from(frac).unwrap() + 1;
                let digits = format!("{digits:0>width$}");
                let (int_part, frac_part) =
                    digits.split_at(digits.len() - usize::try_from(frac).unwrap());
                let sign = if mantissa < 0 { "-" } else { "" };
                if frac == 0 {
                    format!("{sign}{int_part}")
                } else {
                    format!("{sign}{int_part}.{frac_part}")
                }
            };
            let (a_text, b_text) = (text(&spell(a, a_frac)), text(&spell(b, b_frac)));
            let scale = a_frac.max(b_frac);
            let (a_scaled, b_scaled) = (rescale(a, a_frac, scale), rescale(b, b_frac, scale));

            let sum = DecimalAddFunc
                .invoke(&[a_text.clone(), b_text.clone()])
                .unwrap();
            assert_eq!(
                parse_exact(&sum),
                (a_scaled + b_scaled, scale),
                "{a_text:?} + {b_text:?}"
            );
            let difference = DecimalSubFunc
                .invoke(&[a_text.clone(), b_text.clone()])
                .unwrap();
            assert_eq!(
                parse_exact(&difference),
                (a_scaled - b_scaled, scale),
                "{a_text:?} - {b_text:?}"
            );
            let product = DecimalMulFunc
                .invoke(&[a_text.clone(), b_text.clone()])
                .unwrap();
            let (mantissa, frac) = parse_exact(&product);
            assert!(frac >= a_frac.min(b_frac) && frac <= a_frac + b_frac);
            assert_eq!(
                rescale(mantissa, frac, a_frac + b_frac),
                a * b,
                "{a_text:?} * {b_text:?}"
            );
            let ordering = DecimalCmpFunc
                .invoke(&[a_text.clone(), b_text.clone()])
                .unwrap();
            let expected = match a_scaled.cmp(&b_scaled) {
                Ordering::Less => -1,
                Ordering::Equal => 0,
                Ordering::Greater => 1,
            };
            assert_eq!(
                ordering,
                SqliteValue::Integer(expected),
                "cmp {a_text:?} {b_text:?}"
            );
        }
    }

    /// The exact decimal value of a finite binary64, computed independently of
    /// stock's pow2/mul chain.
    fn exact_binary64(bits: u64) -> String {
        let exponent_bits = (bits >> 52) & 0x7ff;
        let mut significand = bits & ((1_u64 << 52) - 1);
        let mut exponent = if exponent_bits == 0 {
            -1074_i64
        } else {
            significand |= 1_u64 << 52;
            i64::try_from(exponent_bits).unwrap() - 1075
        };
        if significand == 0 {
            return "0".to_owned();
        }
        while exponent < 0 && significand & 1 == 0 {
            significand >>= 1;
            exponent += 1;
        }
        let mut digits: Vec<u8> = significand
            .to_string()
            .bytes()
            .rev()
            .map(|b| b - b'0')
            .collect();
        let magnitude = u32::try_from(exponent.unsigned_abs()).unwrap();
        multiply_power(&mut digits, if exponent < 0 { 5 } else { 2 }, magnitude);
        let scale = if exponent < 0 {
            usize::try_from(magnitude).unwrap()
        } else {
            0
        };
        if digits.len() <= scale {
            digits.resize(scale + 1, 0);
        }
        digits.reverse();
        let (integer, fraction) = digits.split_at(digits.len() - scale);
        let first = integer
            .iter()
            .position(|&d| d != 0)
            .unwrap_or(integer.len() - 1);
        let mut text = String::new();
        if bits >> 63 == 1 {
            text.push('-');
        }
        text.extend(integer[first..].iter().map(|&d| char::from(b'0' + d)));
        if !fraction.is_empty() {
            text.push('.');
            text.extend(fraction.iter().map(|&d| char::from(b'0' + d)));
        }
        text
    }

    #[test]
    fn real_expansion_is_exact_bd_b0rs4() {
        let mut rng = Lcg(0x5eed_0000_b0b0_0001);
        let mut patterns = vec![
            1,
            (1_u64 << 52) - 1,
            1_u64 << 52,
            f64::MAX.to_bits(),
            (-f64::MAX).to_bits(),
            0.1_f64.to_bits(),
            (-47.49_f64).to_bits(),
        ];
        for _ in 0..400 {
            let bits = (rng.next() << 32) ^ rng.next() ^ (rng.next() << 61);
            if (bits >> 52) & 0x7ff != 0x7ff {
                patterns.push(bits);
            }
        }
        for bits in patterns {
            let expected = exact_binary64(bits);
            let value = f64::from_bits(bits);
            let expected = if value == 0.0 {
                "0".to_owned()
            } else {
                expected
            };
            assert_eq!(
                DecimalFunc.invoke(&[real(value)]).unwrap(),
                text(&expected),
                "bits {bits:#018x}"
            );
            let blob = SqliteValue::Blob(bits.to_be_bytes().to_vec().into());
            assert_eq!(DecimalFunc.invoke(&[blob]).unwrap(), text(&expected));
        }
    }

    #[test]
    fn wrong_argument_counts_are_internal_errors() {
        assert!(DecimalFunc.invoke(&[]).is_err());
        assert!(DecimalExpFunc.invoke(&[]).is_err());
        assert!(DecimalPow2Func.invoke(&[]).is_err());
        assert!(DecimalAddFunc.invoke(&[text("1")]).is_err());
        assert!(DecimalRoundFunc.invoke(&[text("1")]).is_err());
        let mut state = DecimalSumState::default();
        assert!(state.accumulate(&[], false).is_err());
    }

    #[test]
    fn decimal_collation_orders_and_equates_stock_inputs() {
        let coll = DecimalCollation;
        assert_eq!(coll.name(), "decimal");

        // Equivalence pairs from stock ext/misc/decimal.c decimalCollFunc.
        for (a, b) in [
            ("1.0", "1"),
            ("1.50", "1.5"),
            ("001.500", "1.5"),
            ("  +01.500 ", "1.5"),
            ("\t\n\x0b\x0c\r 42", "42"),
            (".5", "0.5"),
            ("-.5", "-0.5"),
            ("-0", "0"),
            ("-0.000", "0"),
            ("0e999999", "0"),
            ("-0e5", "0"),
            ("abc", "0"),
            ("abc", "xyz"),
            ("", "0"),
            (".", "0"),
            ("-abc", "0"),
            ("1,234.56", "1234.56"),
            ("1.2.3", "12.3"),
            ("1..2", "1.2"),
            ("1.2.", "12"),
            ("--1", "-1"),
            ("+-1", "1"),
            ("-+1", "-1"),
            ("  - 1", "-1"),
            ("abc-123", "123"),
            ("1e", "1"),
            ("1e+", "1"),
            ("1e-", "1"),
            ("1e-abc", "1"),
            ("1e2abc", "100"),
            ("1.5e2", "150"),
            ("1.5e-2", "0.015"),
            ("123e-2", "1.230"),
            ("1\09", "19"),
        ] {
            assert_eq!(
                coll.compare(a.as_bytes(), b.as_bytes()),
                Ordering::Equal,
                "expected {a:?} == {b:?}"
            );
            assert_eq!(
                coll.compare(b.as_bytes(), a.as_bytes()),
                Ordering::Equal,
                "expected {b:?} == {a:?}"
            );
        }

        // Strict ascending chain (verifies sign, magnitude, exponent, and zero ordering).
        let ascending = [
            "-1e200001",
            "-1e200000",
            "-100",
            "-10",
            "-9.5",
            "-1.5",
            "-1.25",
            "-1",
            "-0.5",
            "-0.0001",
            "-1e-999999",
            "abc",
            "1e-999999",
            "0.0001",
            "0.01",
            "0.5",
            "0.9",
            "1",
            "1.25",
            "1.5",
            "2",
            "9.5",
            "10",
            "100",
            "1e200000",
            "1e200001",
        ];
        for (i, left) in ascending.iter().enumerate() {
            for (j, right) in ascending.iter().enumerate() {
                let expected = i.cmp(&j);
                assert_eq!(
                    coll.compare(left.as_bytes(), right.as_bytes()),
                    expected,
                    "compare({left:?}, {right:?})"
                );
            }
        }
    }

    #[test]
    fn decimal_collation_digit_limit_falls_back_to_equal_without_oom() {
        let coll = DecimalCollation;
        let over_limit = "9".repeat(MAX_DIGITS + 1);
        assert_eq!(
            coll.compare(over_limit.as_bytes(), b"1"),
            Ordering::Equal,
            "left over digit limit must fall back to Equal"
        );
        assert_eq!(
            coll.compare(b"1", over_limit.as_bytes()),
            Ordering::Equal,
            "right over digit limit must fall back to Equal"
        );
        // Huge exponents must compare cleanly without allocating.
        assert_eq!(
            coll.compare(b"1e99999999999999999999", b"1e100"),
            Ordering::Greater
        );
        assert_eq!(
            coll.compare(b"1e-99999999999999999999", b"0"),
            Ordering::Greater
        );
        assert_eq!(
            coll.compare(b"1e-99999999999999999999", b"1e-100"),
            Ordering::Less
        );
    }
}
