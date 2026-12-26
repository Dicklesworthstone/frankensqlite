//! SQLite date/time functions (§13.3).
//!
//! Implements: date(), time(), datetime(), julianday(), unixepoch(),
//! strftime(), timediff().
//!
//! Like date.c, a time value is `iJD`: an integer count of milliseconds since
//! Julian day 0. All functions parse input to `iJD`, apply modifiers
//! left-to-right, then format.
//!
//! Invalid inputs return NULL (never error).
#![allow(
    clippy::unnecessary_literal_bound,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_sign_loss,
    clippy::cast_precision_loss,
    clippy::items_after_statements,
    clippy::match_same_arms,
    clippy::float_cmp,
    clippy::suboptimal_flops,
    clippy::manual_let_else,
    clippy::single_match_else,
    clippy::unnecessary_wraps,
    clippy::cognitive_complexity,
    clippy::similar_names,
    clippy::many_single_char_names,
    clippy::unreadable_literal,
    clippy::manual_range_contains,
    clippy::range_plus_one,
    clippy::format_push_string,
    clippy::redundant_else
)]

use std::{
    borrow::Cow,
    fmt::{Arguments, Write as _},
};

use fsqlite_error::Result;
use fsqlite_types::{SmallText, SqliteValue};

use crate::{FunctionRegistry, ScalarFunction};

// ── Per-datetime UTC Offset ───────────────────────────────────────────────
//
// Used by the 'localtime' and 'utc' modifiers.  We compute the UTC offset
// for the *specific* datetime being converted so that DST transitions are
// handled correctly (matching C SQLite's per-call localtime_r behaviour).
// wasm32 has no stable host-local timezone provider through this crate path,
// so wasm builds keep these modifiers as explicit UTC no-ops.

/// Return the UTC offset in seconds, interpreting the components as **UTC** time.
///
/// Used by the `localtime` modifier (UTC → local): the input JDN is UTC,
/// so we convert to a UTC instant and ask chrono what the local offset is
/// at that moment. This correctly handles DST transitions where the UTC
/// time and the resulting local time fall in different DST phases.
#[cfg(not(target_arch = "wasm32"))]
fn utc_offset_for_utc_datetime(y: i32, mo: u32, d: u32, h: u32, mi: u32, s: u32) -> i64 {
    use chrono::{Local, NaiveDate, NaiveDateTime, NaiveTime, TimeZone, Utc};
    let date = NaiveDate::from_ymd_opt(y, mo, d).unwrap_or_default();
    let time = NaiveTime::from_hms_opt(h, mi, s).unwrap_or_default();
    let naive = NaiveDateTime::new(date, time);
    let utc_dt = Utc.from_utc_datetime(&naive);
    let local_dt = utc_dt.with_timezone(&Local);
    local_dt.offset().local_minus_utc() as i64
}

#[cfg(target_arch = "wasm32")]
fn utc_offset_for_utc_datetime(_y: i32, _mo: u32, _d: u32, _h: u32, _mi: u32, _s: u32) -> i64 {
    0
}

/// The instants date.c trusts `localtime_r()` with, as `iJD`: 1970-01-01
/// through 2038-01-18 00:00:00 UTC.
const LOCALTIME_IJD_MIN: i64 = 210_866_760_000_000;
const LOCALTIME_IJD_MAX: i64 = 213_014_145_600_000;

/// Compute the UTC offset in seconds for the `localtime` modifier (UTC →
/// local) at the valid instant `ijd`.
///
/// date.c `toLocaltime`: outside 1970-01-01..2038-01-18 it asks
/// `localtime_r()` about the same wall-clock date and time in year
/// `2000 + Y%4` (same leap-ness), so ancient and far-future dates get that
/// year's rules rather than the zone's history (LMT, wartime offsets).
fn utc_offset_for_utc_ijd(ijd: i64) -> i64 {
    let (y, mo, d) = ijd_to_ymd(ijd);
    let hms = ijd_to_hms(ijd);
    let y = if (LOCALTIME_IJD_MIN..=LOCALTIME_IJD_MAX).contains(&ijd) {
        y
    } else {
        2000 + y % 4
    };
    utc_offset_for_utc_datetime(
        y as i32,
        mo as u32,
        d as u32,
        hms.hour as u32,
        hms.minute as u32,
        hms.second as u32,
    )
}

/// The `localtime` modifier: the valid UTC instant `ijd` as local time, or
/// `None` outside the representable range. (Stock asks `localtime_r()` about
/// a zeroed date there and returns an arbitrary date; this returns NULL.)
fn utc_ijd_to_local_ijd(ijd: i64) -> Option<i64> {
    is_valid_ijd(ijd).then(|| ijd + utc_offset_for_utc_ijd(ijd) * 1000)
}

/// Convert a local-time `iJD` to UTC for the `utc` modifier, mirroring SQLite's
/// iterative fixed-point solver (date.c, the `utc` modifier case): find the UTC
/// instant whose localtime() reproduces the given local wall-clock, iterating up
/// to 4 times. Unlike a single-offset lookup, this resolves DST-transition
/// ambiguity to the pre-transition offset exactly as stock does — both the
/// spring-forward GAP (a nonexistent local time) and the fall-back FOLD (a local
/// time that occurs twice) — while staying exact for all unambiguous times.
/// bd-tl6ly. `None` when a guess leaves the representable range.
#[cfg(not(target_arch = "wasm32"))]
fn local_ijd_to_utc_ijd(local_ijd: i64) -> Option<i64> {
    let mut guess = local_ijd;
    let mut err = 0_i64;
    let mut cnt = 0_u32;
    loop {
        guess -= err;
        err = utc_ijd_to_local_ijd(guess)? - local_ijd;
        // sqlite's `while( iErr && cnt++<3 )`: the 4-iteration cap makes the
        // gap's ±1h oscillation terminate on the same UTC value stock lands on.
        if err == 0 || cnt >= 3 {
            return Some(guess);
        }
        cnt += 1;
    }
}

#[cfg(target_arch = "wasm32")]
fn local_ijd_to_utc_ijd(local_ijd: i64) -> Option<i64> {
    // wasm has no host-local timezone provider through this path; `utc` is a no-op.
    Some(local_ijd)
}

// ── Julian Day Conversions ────────────────────────────────────────────────
//
// date.c keeps a time value as `iJD`, whole milliseconds since Julian day 0
// (-4713-11-24 12:00:00), and rounds to the millisecond at fixed points:
// parsing seconds, taking a raw number, applying each modifier. Holding the
// same integer reproduces its results exactly, where a floating Julian day
// carried sub-millisecond residue into julianday(), '%J' and the printed
// fields (bd-datetime-ms-quantization-6f6ca).

/// Milliseconds per day.
const MS_PER_DAY: i64 = 86_400_000;
/// 1970-01-01 00:00:00, the Unix epoch, as `iJD`.
const UNIX_EPOCH_IJD: i64 = 210_866_760_000_000;
/// date.c validJulianDay: the last representable instant,
/// 9999-12-31 23:59:59.999, as `iJD`.
const MAX_VALID_IJD: i64 = 464_269_060_799_999;
/// 23:59:59.999, the time of day 'end of ...' sets.
const END_OF_DAY_MS: i64 = MS_PER_DAY - 1;
/// A raw number below this (and not negative) is a Julian day number (date.c
/// setRawDateNumber); its `iJD` is then at most `MAX_VALID_IJD + 1`.
const RAW_JULIAN_DAY_LIMIT: f64 = 5_373_484.5;
/// The Unix timestamps 'auto' accepts, -4713-11-24 12:00:00 through
/// 9999-12-31 23:59:59 (date.c autoAdjustDate).
const AUTO_UNIX_MIN: f64 = -210_866_760_000.0;
const AUTO_UNIX_MAX: f64 = 253_402_300_799.0;

/// date.c validJulianDay.
fn is_valid_ijd(ijd: i64) -> bool {
    (0..=MAX_VALID_IJD).contains(&ijd)
}

/// `iJD` as a Julian day number, as julianday() returns it
/// (`iJD/86400000.0`).
fn ijd_to_jdn(ijd: i64) -> f64 {
    ijd as f64 / MS_PER_DAY as f64
}

/// Gregorian (y, m, d) → its Julian day number, the day that starts at the
/// preceding noon: SQLite's computeJD (date.c) without the half day,
/// `X1 + X2 + D + B - 1524`. Its century term `(Y+4800)/100` stays positive
/// for every supported year, where Meeus's `Y/100` with truncating division
/// put BCE dates a day late. A day past the end of the month rolls into the
/// next month (`2023-02-31` is March 3).
fn ymd_to_day_number(y: i64, m: i64, d: i64) -> i64 {
    let (y, m) = if m <= 2 { (y - 1, m + 12) } else { (y, m) };
    let a = (y + 4800) / 100;
    let b = 38 - a + a / 4;
    let x1 = 36525 * (y + 4716) / 100;
    let x2 = 306_001 * (m + 1) / 10000;
    x1 + x2 + d + b - 1524
}

/// Gregorian (y, m, d) at midnight → `iJD`, or `None` for a year outside
/// -4713..=9999 (stock computeJD's error).
fn ymd_to_ijd(y: i64, m: i64, d: i64) -> Option<i64> {
    (-4713..=9999)
        .contains(&y)
        .then(|| ymd_to_day_number(y, m, d) * MS_PER_DAY - MS_PER_DAY / 2)
}

/// The time of day `hms` describes in milliseconds, rounding the seconds
/// as date.c computeJD does: `h*3600000 + m*60000 + (i64)(s*1000 + 0.5)`.
fn time_of_day_ms(hms: UnmodifiedHms) -> i64 {
    hms.hour * 3_600_000
        + hms.minute * 60_000
        + ((hms.second as f64 + hms.fraction) * 1000.0 + 0.5) as i64
}

/// A valid `iJD` → Gregorian (year, month, day).
fn ijd_to_ymd(ijd: i64) -> (i64, i64, i64) {
    day_number_to_ymd((ijd + MS_PER_DAY / 2) / MS_PER_DAY)
}

/// A Julian day number (as `ymd_to_day_number` gives it, 0 being
/// -4713-11-24) → Gregorian (year, month, day): SQLite's computeYMD (date.c),
/// whose proleptic-Gregorian conversion always applies the centurial leap
/// correction.
fn day_number_to_ymd(z: i64) -> (i64, i64, i64) {
    let alpha = ((z as f64 + 32044.75) / 36524.25) as i64 - 52;
    let a = z + 1 + alpha - (alpha + 100) / 4 + 25;
    let b = a + 1524;
    let c = ((b as f64 - 122.1) / 365.25) as i64;
    let d = (36525 * (c & 32767)) / 100;
    let e = ((b - d) as f64 / 30.6001) as i64;
    let x1 = (30.6001 * e as f64) as i64;
    let month = if e < 14 { e - 1 } else { e - 13 };
    let year = if month > 2 { c - 4716 } else { c - 4715 };
    (year, month, b - d - x1)
}

/// A valid `iJD` → its time of day: SQLite's computeHMS (date.c).
fn ijd_to_hms(ijd: i64) -> UnmodifiedHms {
    let day_ms = (ijd + MS_PER_DAY / 2) % MS_PER_DAY;
    UnmodifiedHms {
        hour: day_ms / 3_600_000,
        minute: day_ms / 60_000 % 60,
        second: day_ms / 1000 % 60,
        fraction: (day_ms % 1000) as f64 / 1000.0,
    }
}

/// A valid `iJD` → whole seconds since the Unix epoch, as unixepoch() and
/// '%s' give it (date.c `iJD/1000 - 210866760000`).
fn ijd_to_unix(ijd: i64) -> i64 {
    ijd / 1000 - UNIX_EPOCH_IJD / 1000
}

/// A valid `iJD` → seconds since the Unix epoch with the milliseconds, as
/// unixepoch() and '%s' give it under 'subsec'.
fn ijd_to_unix_subsec(ijd: i64) -> f64 {
    (ijd - UNIX_EPOCH_IJD) as f64 / 1000.0
}

/// The 'unixepoch' modifier: `seconds` since 1970 as `iJD`, or `None`
/// outside the representable range (date.c parseModifier).
fn unix_seconds_to_ijd(seconds: f64) -> Option<i64> {
    let r = seconds * 1000.0 + UNIX_EPOCH_IJD as f64;
    (0.0..(MAX_VALID_IJD + 1) as f64)
        .contains(&r)
        .then_some((r + 0.5) as i64)
}

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(y) {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

fn day_of_year(y: i64, m: i64, d: i64) -> i64 {
    let mut doy = d;
    for mo in 1..m {
        doy = doy.saturating_add(days_in_month(y, mo));
    }
    doy
}

// ── Time String Parsing ───────────────────────────────────────────────────

/// A time value parsed the way date.c's `isDate` leaves its `DateTime`
/// before the modifiers: `iJD` plus the state stock keeps beside it.
#[derive(Clone, Copy)]
struct ParsedTimeValue {
    /// `iJD`, or `None` while stock's `validJD` is unset: a raw number outside
    /// the Julian-day range, which only an 'unixepoch' or 'auto' modifier
    /// can turn into a time.
    ijd: Option<i64>,
    /// A numeric time value as written (date.c `rawS` with `s`), which the
    /// first modifier may reinterpret.
    raw_number: Option<f64>,
    /// Local clock on the default date for a time-only input. Period and weekday
    /// modifiers can use these fields before an offset has been materialized.
    bare_local_ijd: Option<i64>,
    /// Whether a later 'utc' modifier leaves the value alone. A nonzero
    /// offset on a time-only input is still pending at this point in SQLite.
    is_utc: bool,
    /// The `Y-M-D` fields as written (`validYMD`), which stock prints without
    /// normalizing while no modifier recomputes them.
    ymd: Option<(i64, i64, i64)>,
    /// The time fields as written (`validHMS`).
    hms: Option<UnmodifiedHms>,
    /// `nFloor` for the date as written: its day-of-month overflow, which a
    /// 'floor' modifier subtracts (`2023-02-30` floors to `2023-02-28`).
    n_floor: i64,
}

impl ParsedTimeValue {
    fn instant(ijd: i64, is_utc: bool) -> Self {
        Self {
            ijd: Some(ijd),
            raw_number: None,
            bare_local_ijd: None,
            is_utc,
            ymd: None,
            hms: None,
            n_floor: 0,
        }
    }

    /// date.c setRawDateNumber: a number in `0 <= r < 5373484.5` is also a
    /// Julian day, rounded to the millisecond.
    fn raw_number(r: f64) -> Self {
        Self {
            ijd: (0.0..RAW_JULIAN_DAY_LIMIT)
                .contains(&r)
                .then_some((r * 86_400_000.0 + 0.5) as i64),
            raw_number: Some(r),
            ..Self::instant(0, false)
        }
    }
}

/// Parse a SQLite time string.
fn parse_timestring(s: &str) -> Option<ParsedTimeValue> {
    // sqlite3_value_text() exposes a NUL-terminated C string to date.c. Bytes
    // after the first embedded NUL are therefore not part of the time value.
    let s = sqlite_c_string_str(s);

    // Special values are exact (apart from ASCII case): unlike numeric input,
    // SQLite does not ignore surrounding whitespace around these keywords.
    if s.eq_ignore_ascii_case("now")
        || s.eq_ignore_ascii_case("subsec")
        || s.eq_ignore_ascii_case("subsecond")
    {
        return Some(ParsedTimeValue::instant(current_time_ijd(), true));
    }

    // A bare number, possibly a Julian day, read as sqlite3AtoF reads it: the
    // surrounding whitespace it skips includes `\v`, which
    // `char::is_ascii_whitespace` does not.
    if let Some(number) = parse_sqlite_number(s) {
        return Some(ParsedTimeValue::raw_number(number));
    }

    parse_yyyy_mm_dd(s.as_bytes()).or_else(|| parse_bare_time(s.as_bytes()))
}

/// The current time as `iJD`, in whole milliseconds like the VFS clock stock
/// reads (`xCurrentTimeInt64`).
fn current_time_ijd() -> i64 {
    // GH #175: C SQLite reads the wall clock once per sqlite3_step() and reuses
    // it for every `'now'`/`CURRENT_*` within that statement. Capture lazily on
    // the first use this statement and cache it, so `julianday('now')` is stable
    // across the rows a single statement produces (the Connection resets the
    // cache at each statement start).
    if let Some(cached) = crate::builtins::statement_now() {
        return cached;
    }
    use fsqlite_types::sync_primitives::SystemTime;

    let millis = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let ijd = UNIX_EPOCH_IJD.saturating_add(i64::try_from(millis).unwrap_or(i64::MAX));
    crate::builtins::set_statement_now(ijd);
    ijd
}

fn sqlite_c_string_bytes(bytes: &[u8]) -> &[u8] {
    bytes
        .iter()
        .position(|&byte| byte == 0)
        .map_or(bytes, |nul| &bytes[..nul])
}

fn sqlite_c_string_str(text: &str) -> &str {
    let bytes = sqlite_c_string_bytes(text.as_bytes());
    // `bytes` is a prefix of an already-valid UTF-8 string. A NUL is one byte
    // and therefore always lies on a character boundary.
    std::str::from_utf8(bytes).unwrap_or("")
}

fn sqlite_value_datetime_text(value: &SqliteValue) -> Option<Cow<'_, str>> {
    match value {
        SqliteValue::Null => None,
        SqliteValue::Text(text) => Some(Cow::Borrowed(sqlite_c_string_str(text))),
        SqliteValue::Blob(bytes) => std::str::from_utf8(sqlite_c_string_bytes(bytes))
            .ok()
            .map(Cow::Borrowed),
        SqliteValue::Integer(_) | SqliteValue::Float(_) => Some(Cow::Owned(value.to_text())),
    }
}

/// date.c `parseYyyyMmDd`: `[-]YYYY-MM-DD` (a leading '-' makes the year
/// BCE), then any run of spaces and `T`s, then either nothing or a time that
/// [`parse_hh_mm_ss`] accepts.
fn parse_yyyy_mm_dd(s: &[u8]) -> Option<ParsedTimeValue> {
    let (negative, s) = match s {
        [b'-', rest @ ..] => (true, rest),
        _ => (false, s),
    };
    let (year, s) = get_digits(s, 4, 0, 9999, Some(b'-'))?;
    let (m, s) = get_digits(s, 2, 1, 12, Some(b'-'))?;
    let (d, s) = get_digits(s, 2, 1, 31, None)?;
    let separator = s
        .iter()
        .take_while(|&&b| is_sqlite_space(b) || b == b'T')
        .count();
    let s = &s[separator..];
    let y = if negative { -year } else { year };
    let n_floor = compute_floor(y, m, d);
    // A year before -4713 is stock's computeJD error, which no modifier undoes.
    let date_ijd = ymd_to_ijd(y, m, d)?;
    if s.is_empty() {
        return Some(ParsedTimeValue {
            ymd: Some((y, m, d)),
            n_floor,
            ..ParsedTimeValue::instant(date_ijd, false)
        });
    }
    let time = parse_hh_mm_ss(s)?;
    let hms = time.hms;
    let offset_ms = time.tz_minutes * 60_000;
    if hms.hour == 24 {
        // Stock advances the written calendar before applying its year sign
        // and timezone. Thus -0001-12-31 24:00 becomes -0002-01-01.
        let (next_year, month, day) = ijd_to_ymd(ymd_to_ijd(year, m, d)? + MS_PER_DAY);
        if next_year > 9999 {
            return None;
        }
        let year = if negative { -next_year } else { next_year };
        return Some(ParsedTimeValue::instant(
            ymd_to_ijd(year, month, day)? - offset_ms,
            time.has_tz,
        ));
    }
    let ijd = date_ijd + time_of_day_ms(hms) - offset_ms;
    // A non-zero offset makes stock recompute every field from `iJD`.
    let as_written = time.tz_minutes == 0;
    Some(ParsedTimeValue {
        ymd: as_written.then_some((y, m, d)),
        hms: as_written.then_some(hms),
        n_floor,
        ..ParsedTimeValue::instant(ijd, time.has_tz)
    })
}

/// A time with no date, which date.c places on 2000-01-01.
fn parse_bare_time(s: &[u8]) -> Option<ParsedTimeValue> {
    let time = parse_hh_mm_ss(s)?;
    let hms = time.hms;
    let local_ijd = ymd_to_ijd(2000, 1, 1)? + time_of_day_ms(hms);
    let ijd = local_ijd - time.tz_minutes * 60_000;
    Some(ParsedTimeValue {
        bare_local_ijd: Some(local_ijd),
        hms: (time.tz_minutes == 0 && hms.hour != 24).then_some(hms),
        ..ParsedTimeValue::instant(ijd, time.has_tz && time.tz_minutes == 0)
    })
}

/// What date.c's `parseHhMmSs` reads from a time and its timezone suffix.
#[derive(Clone, Copy)]
struct ParsedHms {
    hms: UnmodifiedHms,
    /// Minutes east of UTC given by a `±HH:MM` suffix.
    tz_minutes: i64,
    /// Whether a `Z` or `±HH:MM` suffix was present.
    has_tz: bool,
}

/// date.c `parseHhMmSs`: `HH:MM[:SS[.F...]]`, each field exactly two digits,
/// hours 0..24 and minutes and seconds 0..59. The fraction needs a digit after
/// the '.' and is truncated at .999. A timezone suffix may follow.
fn parse_hh_mm_ss(s: &[u8]) -> Option<ParsedHms> {
    let (hour, s) = get_digits(s, 2, 0, 24, Some(b':'))?;
    let (minute, mut s) = get_digits(s, 2, 0, 59, None)?;
    let mut second = 0;
    let mut fraction = 0.0_f64;
    if let [b':', rest @ ..] = s {
        let (whole, rest) = get_digits(rest, 2, 0, 59, None)?;
        second = whole;
        s = rest;
        if let [b'.', first, ..] = s
            && first.is_ascii_digit()
        {
            let count = s[1..].iter().take_while(|b| b.is_ascii_digit()).count();
            let mut scale = 1.0_f64;
            for &b in &s[1..=count] {
                fraction = fraction * 10.0 + f64::from(b - b'0');
                scale *= 10.0;
            }
            fraction /= scale;
            if fraction > 0.999 {
                fraction = 0.999;
            }
            s = &s[1 + count..];
        }
    }
    if hour == 24 && (minute != 0 || second != 0 || fraction != 0.0) {
        return None;
    }
    let (tz_minutes, has_tz) = parse_timezone(s)?;
    Some(ParsedHms {
        hms: UnmodifiedHms {
            hour,
            minute,
            second,
            fraction,
        },
        tz_minutes,
        has_tz,
    })
}

/// date.c `parseTimezone`: optional spaces, then nothing, `Z`/`z`, or
/// `±HH:MM` with hours 0..14, then optional spaces and the end of the text.
/// Returns the offset in minutes east of UTC and whether a suffix was present.
fn parse_timezone(s: &[u8]) -> Option<(i64, bool)> {
    let (tz_minutes, rest) = match skip_sqlite_spaces(s) {
        [] => return Some((0, false)),
        [b'Z' | b'z', rest @ ..] => (0, rest),
        [sign @ (b'+' | b'-'), rest @ ..] => {
            let (hours, rest) = get_digits(rest, 2, 0, 14, Some(b':'))?;
            let (minutes, rest) = get_digits(rest, 2, 0, 59, None)?;
            let offset = hours * 60 + minutes;
            (if *sign == b'-' { -offset } else { offset }, rest)
        }
        _ => return None,
    };
    skip_sqlite_spaces(rest)
        .is_empty()
        .then_some((tz_minutes, true))
}

/// One field of date.c `getDigits`: exactly `n` ASCII digits with a value in
/// `min..=max`, followed by `separator` when one is given. Returns the value
/// and the text after the field and its separator.
fn get_digits(
    s: &[u8],
    n: usize,
    min: i64,
    max: i64,
    separator: Option<u8>,
) -> Option<(i64, &[u8])> {
    let digits = s.get(..n)?;
    if !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = digits
        .iter()
        .fold(0_i64, |acc, &b| acc * 10 + i64::from(b - b'0'));
    if !(min..=max).contains(&value) {
        return None;
    }
    let rest = &s[n..];
    match separator {
        None => Some((value, rest)),
        Some(separator) => match rest {
            [first, after @ ..] if *first == separator => Some((value, after)),
            _ => None,
        },
    }
}

/// `sqlite3Isspace`: space, `\t`, `\n`, `\v`, `\f` and `\r`.
fn is_sqlite_space(b: u8) -> bool {
    b == b' ' || (b'\t'..=b'\r').contains(&b)
}

fn skip_sqlite_spaces(s: &[u8]) -> &[u8] {
    let count = s.iter().take_while(|&&b| is_sqlite_space(b)).count();
    &s[count..]
}

// ── Modifier Pipeline ─────────────────────────────────────────────────────

/// The calendar date a field-based modifier reads (date.c computeYMD): the
/// date as written while no modifier has recomputed it (`validYMD`, so
/// `2023-02-31` stays February 31), otherwise the date of `ijd`, or `None`
/// (stock's error) when `ijd` is out of range.
fn calendar_fields(ijd: i64, written_ymd: Option<(i64, i64, i64)>) -> Option<(i64, i64, i64)> {
    written_ymd.or_else(|| is_valid_ijd(ijd).then(|| ijd_to_ymd(ijd)))
}

/// The calendar date a month or year shift recomposes (`calendar_fields`)
/// and the time since that date's midnight, which the shift keeps (date.c
/// computeYMD_HMS, then computeJD on the shifted fields).
fn date_and_time(ijd: i64, written_ymd: Option<(i64, i64, i64)>) -> Option<((i64, i64, i64), i64)> {
    let (y, mo, d) = calendar_fields(ijd, written_ymd)?;
    Some(((y, mo, d), ijd - ymd_to_ijd(y, mo, d)?))
}

/// `(y, mo)` shifted by `months` calendar months, with the day of month
/// kept (a day past the new month's end rolls over, as in date.c).
fn shift_months(y: i64, mo: i64, months: i64) -> (i64, i64) {
    let total = y * 12 + (mo - 1) + months;
    (total.div_euclid(12), total.rem_euclid(12) + 1)
}

/// A number the way date.c's `sqlite3AtoF` reads it: surrounding whitespace
/// allowed, nothing else around it, and no "inf" or "nan".
fn parse_sqlite_number(s: &str) -> Option<f64> {
    s.trim_matches(|c: char| c.is_ascii() && is_sqlite_space(c as u8))
        .parse::<f64>()
        .ok()
        .filter(|r| r.is_finite())
}

/// The modifiers spelled as words, on the valid or out-of-range `ijd`:
/// 'start of day|month|year', 'end of day|month|year' and 'weekday N'
/// (date.c parseModifier). `m` is lowercase; `None` is stock's NULL.
/// `written_ymd` holds the date fields no modifier has recomputed yet, and
/// `bare_local` the local clock of a time-only input whose timezone is
/// still pending.
fn apply_word_modifier(
    ijd: i64,
    m: &str,
    written_ymd: Option<(i64, i64, i64)>,
    bare_local: Option<i64>,
) -> Option<i64> {
    // Midnight at the start of the day, month or year (bd-a20bp).
    if let Some(unit) = m.strip_prefix("start of ") {
        let (y, mo, d) = calendar_fields(ijd, written_ymd)?;
        return match unit {
            "day" => ymd_to_ijd(y, mo, d),
            "month" => ymd_to_ijd(y, mo, 1),
            "year" => ymd_to_ijd(y, 1, 1),
            _ => None,
        };
    }
    // The last millisecond, 23:59:59.999, of the day, month or year.
    if let Some(unit) = m.strip_prefix("end of ") {
        let (y, mo, d) = calendar_fields(ijd, written_ymd)?;
        let midnight = match unit {
            "day" => ymd_to_ijd(y, mo, d)?,
            // The first of next month, one day back; past 9999 that is
            // stock's error, not 9999-12-31.
            "month" if mo == 12 => ymd_to_ijd(y + 1, 1, 1)? - MS_PER_DAY,
            "month" => ymd_to_ijd(y, mo + 1, 1)? - MS_PER_DAY,
            "year" => ymd_to_ijd(y, 12, 31)?,
            _ => return None,
        };
        return Some(midnight + END_OF_DAY_MS);
    }
    // 'weekday N' advances to the next day that is weekday N (0=Sunday), or
    // stays on a day that already is. N is a whole number in -6..=6 read by
    // sqlite3AtoF (so '1.0' and ' 1 ' count); any '-' after "weekday " (as
    // in '-0' or '1e-0') goes back to the previous such day instead.
    if let Some(rest) = m.strip_prefix("weekday ") {
        let n = parse_sqlite_number(rest)?;
        if !(-6.0..=6.0).contains(&n) || n.trunc() != n {
            return None;
        }
        // Stock recomputes `iJD` from the fields after dropping a pending
        // timezone, so a time-only input counts from its local clock.
        let base = bare_local.unwrap_or(ijd);
        // date.c computeYMD: a value out of range is an error here too.
        calendar_fields(base, written_ymd)?;
        let weekday = (n as i64).abs();
        let mut current = (base + 129_600_000).div_euclid(MS_PER_DAY).rem_euclid(7);
        if current == weekday {
            return Some(base);
        }
        if current > weekday {
            current -= 7;
        }
        let forward = base + (weekday - current) * MS_PER_DAY;
        return Some(if rest.contains('-') {
            forward - 7 * MS_PER_DAY
        } else {
            forward
        });
    }
    None
}

/// date.c's `aXformType`: each `NNN units` unit, the bound on |NNN| (a C
/// `float`, compared exclusively), and the unit in seconds.
const XFORM_UNITS: [(&str, f32, f64); 6] = [
    ("second", 4.6427e14, 1.0),
    ("minute", 7.7379e12, 60.0),
    ("hour", 1.2897e11, 3600.0),
    ("day", 5_373_485.0, 86_400.0),
    ("month", 176_546.0, 2_592_000.0),
    ("year", 14_713.0, 31_536_000.0),
];

/// The year count of a `(+|-)YYYY-MM-DD` modifier: getDigits' 4 or 5
/// digits, at most 14712.
fn offset_year_count(digits: &[u8]) -> Option<i64> {
    let count = digits.iter().try_fold(0_i64, |acc, &b| {
        b.is_ascii_digit().then(|| acc * 10 + i64::from(b - b'0'))
    })?;
    (count <= 14_712).then_some(count)
}

/// The `HH:MM[:SS[.FFF]]` of an offset modifier in milliseconds, as date.c
/// computes it: parsed like a time value (fraction truncated at .999, an
/// optional timezone suffix that it subtracts), then taken modulo one day,
/// so `+24:00` is a no-op.
fn time_offset_ms(time: &[u8]) -> Option<i64> {
    let parsed = parse_hh_mm_ss(time)?;
    Some((time_of_day_ms(parsed.hms) - parsed.tz_minutes * 60_000).rem_euclid(MS_PER_DAY))
}

/// date.c parseModifier for a modifier starting with '+', '-' or a digit,
/// on `ijd`. `m` is lowercase. Its number ends at a ':', a space, or the '-'
/// after a 4- or 5-digit year, and selects the form:
///
/// * `(+|-)YYYY-MM-DD` shifts by years and months (MM 0..=11) by calendar
///   recomposition, then by days (DD 0..=30) flat. A space and
///   `HH:MM[:SS[.FFF]]` may follow, applied as below with the same sign.
///   The day-of-month overflow is the new pending floor.
/// * `[+|-]HH:MM[:SS[.FFF]]` shifts by that time, modulo one day.
/// * `NNN units` (one optional trailing 's') shifts by NNN units, rounding
///   to the millisecond away from zero. Whole months or years recompose
///   the calendar date and a fraction counts 30 or 365 days; the overflow
///   of that recomposition (otherwise 0) is the new pending floor.
///
/// Returns the new `iJD` and the new pending floor when the form sets one;
/// `None` is stock's NULL. `written_ymd` holds the date fields no modifier
/// has recomputed yet.
fn apply_numeric_modifier(
    ijd: i64,
    m: &str,
    written_ymd: Option<(i64, i64, i64)>,
) -> Option<(i64, Option<i64>)> {
    let bytes = m.as_bytes();
    let signed = matches!(bytes.first(), Some(b'+' | b'-'));
    let sign = if bytes.first() == Some(&b'-') { -1 } else { 1 };
    let mut n = 1;
    while let Some(&c) = bytes.get(n) {
        if c == b':' || is_sqlite_space(c) {
            break;
        }
        if c == b'-' && (n == 5 || n == 6) && offset_year_count(&bytes[1..n]).is_some() {
            break;
        }
        n += 1;
    }
    let r = m[..n].parse::<f64>().ok().filter(|r| r.is_finite())?;
    match bytes.get(n) {
        Some(b'-') => {
            if !signed {
                return None;
            }
            let years = offset_year_count(&bytes[1..n])?;
            let (months, rest) = get_digits(&bytes[n + 1..], 2, 0, 12, Some(b'-'))?;
            let (days, rest) = get_digits(rest, 2, 0, 31, None)?;
            if months >= 12 || days >= 31 {
                return None;
            }
            let ((y, mo, d), time_ms) = date_and_time(ijd, written_ymd)?;
            let (new_y, new_mo) = shift_months(y, mo, sign * (years * 12 + months));
            let shifted = ymd_to_ijd(new_y, new_mo, d)? + time_ms + sign * days * MS_PER_DAY;
            let shifted = match rest {
                [] => shifted,
                [space, time @ ..] if is_sqlite_space(*space) => {
                    shifted.checked_add(sign * time_offset_ms(time)?)?
                }
                _ => return None,
            };
            Some((shifted, Some(compute_floor(new_y, new_mo, d))))
        }
        Some(b':') => {
            let time = if signed { &bytes[1..] } else { bytes };
            Some((ijd.checked_add(sign * time_offset_ms(time)?)?, None))
        }
        _ => {
            let unit = skip_sqlite_spaces(&bytes[n..]);
            if !(3..=10).contains(&unit.len()) {
                return None;
            }
            let unit = match unit {
                [name @ .., b's'] => name,
                _ => unit,
            };
            let &(name, _, seconds) = XFORM_UNITS.iter().find(|(name, limit, _)| {
                name.as_bytes() == unit && r > -f64::from(*limit) && r < f64::from(*limit)
            })?;
            let rounder = if r < 0.0 { -0.5 } else { 0.5 };
            let (base, floor, r) = if name == "month" || name == "year" {
                // C `(int)r`: the whole part, truncated toward zero.
                let whole = r as i64;
                let months = if name == "month" { whole } else { whole * 12 };
                let ((y, mo, d), time_ms) = date_and_time(ijd, written_ymd)?;
                let (new_y, new_mo) = shift_months(y, mo, months);
                (
                    ymd_to_ijd(new_y, new_mo, d)? + time_ms,
                    compute_floor(new_y, new_mo, d),
                    r - whole as f64,
                )
            } else {
                (ijd, 0, r)
            };
            let delta = (r * 1000.0 * seconds + rounder) as i64;
            Some((base.checked_add(delta)?, Some(floor)))
        }
    }
}

/// SQLite's `computeFloor` (date.c): given a (possibly day-of-month-overflowing)
/// Y-M-D, return how many days must be subtracted to bring the date back to the
/// last valid day of month `m`.  Consumed by the `'floor'` datetime modifier.
fn compute_floor(y: i64, m: i64, d: i64) -> i64 {
    if d <= 28 {
        0
    } else if ((1_i64 << m) & 0x15aa) != 0 {
        // 31-day month (Jan, Mar, May, Jul, Aug, Oct, Dec): days 29-31 all valid.
        0
    } else if m != 2 {
        // 30-day month (Apr, Jun, Sep, Nov): only day 31 overflows, by 1.
        i64::from(d == 31)
    } else if y % 4 != 0 || (y % 100 == 0 && y % 400 != 0) {
        d - 28 // non-leap February
    } else {
        d - 29 // leap February
    }
}

/// The time value after its modifiers.
struct ModifiedTime {
    ijd: i64,
    subsec: bool,
    /// No modifier recomputed the fields as written: 'subsec', 'auto' on a
    /// value that is not a raw number, and a 'utc' on a value already in UTC
    /// leave them alone.
    fields_kept: bool,
}

/// Apply a sequence of modifiers, also tracking the 'subsec' flag.
///
/// Like date.c's `DateTime`, this carries `isUtc` and `isLocal` (so 'utc' on
/// a value already in UTC, and a second 'localtime', change nothing) and
/// `nFloor`, the day-of-month overflow a later 'floor' subtracts. A modifier
/// is matched exactly (apart from ASCII case), so surrounding whitespace
/// makes it invalid except where stock's own grammar reads past it.
fn apply_modifiers(start: &ParsedTimeValue, modifiers: &[String]) -> Option<ModifiedTime> {
    let mut ijd = start.ijd;
    let mut is_utc = start.is_utc;
    let mut is_local = false;
    let mut subsec = false;
    let mut fields_kept = true;
    // Pending day-of-month overflow from the date as written or the most
    // recent month/year shift (SQLite's DateTime.nFloor).
    let mut n_floor = start.n_floor;
    for (index, m) in modifiers.iter().enumerate() {
        let m = m.to_ascii_lowercase();
        match m.as_str() {
            "subsec" | "subsecond" => {
                subsec = true;
                continue;
            }
            // These reinterpret a raw numeric time value and are valid only
            // as the first modifier (date.c parseModifier's `idx>1` checks).
            "unixepoch" | "julianday" | "auto" if index != 0 => return None,
            "unixepoch" => {
                ijd = Some(unix_seconds_to_ijd(start.raw_number?)?);
                continue;
            }
            "julianday" => {
                // Only a raw number already in the Julian-day range.
                if start.raw_number.is_none() || ijd.is_none() {
                    return None;
                }
                continue;
            }
            "auto" => {
                // date.c autoAdjustDate: a raw number outside the Julian-day
                // range is a Unix timestamp; any other value is left alone.
                if let Some(raw) = start.raw_number
                    && ijd.is_none()
                    && (AUTO_UNIX_MIN..=AUTO_UNIX_MAX).contains(&raw)
                {
                    ijd = Some((raw * 1000.0 + UNIX_EPOCH_IJD as f64 + 0.5) as i64);
                }
                continue;
            }
            "utc" if is_utc => continue,
            _ => {}
        }
        let bare_local = fields_kept.then_some(start.bare_local_ijd).flatten();
        let written_ymd = fields_kept
            .then_some(start.ymd)
            .flatten()
            .or_else(|| bare_local.map(|_| (2000, 1, 1)));
        fields_kept = false;
        // Every other modifier works on `iJD`, which a raw number outside the
        // Julian-day range lacks (date.c computeJD's `rawS` error).
        let current = ijd?;
        let next = match m.as_bytes().first() {
            Some(b'+' | b'-' | b'0'..=b'9') => {
                let (next, floor) = apply_numeric_modifier(current, &m, written_ymd)?;
                if let Some(floor) = floor {
                    n_floor = floor;
                }
                next
            }
            // 'ceiling' is the default day-of-month-overflow behavior (roll
            // forward into the next month); it merely clears any pending
            // floor adjustment.
            _ if m == "ceiling" => {
                n_floor = 0;
                current
            }
            // 'floor' rolls the date back to the last day of the prior month
            // by subtracting the pending overflow days, which it leaves
            // pending.
            _ if m == "floor" => current - n_floor * MS_PER_DAY,
            _ if m == "localtime" => {
                let local = if is_local {
                    current
                } else {
                    utc_ijd_to_local_ijd(current)?
                };
                is_local = true;
                is_utc = false;
                local
            }
            _ if m == "utc" => {
                // Stock rebuilds its DateTime from the solved `iJD` (a
                // memset), which also drops the pending floor and an earlier
                // 'subsec'.
                n_floor = 0;
                subsec = false;
                is_utc = true;
                is_local = false;
                local_ijd_to_utc_ijd(current)?
            }
            _ => apply_word_modifier(current, &m, written_ymd, bare_local)?,
        };
        ijd = Some(next);
    }
    Some(ModifiedTime {
        ijd: ijd?,
        subsec,
        fields_kept,
    })
}

// ── Output Formatters ─────────────────────────────────────────────────────

/// Fixed-capacity stack `fmt::Write` target. Any date/time output is at most ~26 bytes
/// (a multi-digit year plus `-MM-DD HH:MM:SS.SSS`), so 48 bytes never overflows for a
/// valid date; `write_str` returns `Err` on overflow so `build_small_text` can fall back.
struct StackStr {
    buf: [u8; 48],
    len: usize,
}

impl StackStr {
    fn new() -> Self {
        Self {
            buf: [0; 48],
            len: 0,
        }
    }

    fn as_str(&self) -> &str {
        // Only ASCII digits/separators are ever written, so this is always valid UTF-8.
        core::str::from_utf8(&self.buf[..self.len]).unwrap_or("")
    }
}

impl core::fmt::Write for StackStr {
    fn write_str(&mut self, s: &str) -> core::fmt::Result {
        let end = self.len + s.len();
        if end > self.buf.len() {
            return Err(core::fmt::Error);
        }
        self.buf[self.len..end].copy_from_slice(s.as_bytes());
        self.len = end;
        Ok(())
    }
}

/// Render `write` into a stack buffer and build an inline `SmallText` (no heap) when it
/// fits the 23-byte inline capacity — the common case for every real date/time. Falls
/// back to a heap `String` only when the stack buffer overflows (an absurdly large year),
/// re-running `write` (hence `Fn`, not `FnOnce`). Mirrors the stack-backed Soundex result
/// (bd-t2sf9.1): the transient `format!` heap allocation that `SmallText` immediately
/// inlined is eliminated for the hot path.
fn build_small_text(write: impl Fn(&mut dyn core::fmt::Write) -> core::fmt::Result) -> SmallText {
    let mut buf = StackStr::new();
    if write(&mut buf).is_ok() {
        SmallText::new(buf.as_str())
    } else {
        let mut heap = String::new();
        let _ = write(&mut heap);
        SmallText::from_string(heap)
    }
}

/// Write a calendar year the way C SQLite's `date()`/`datetime()` render it: a
/// 4-digit zero-padded field, but with the minus sign kept *outside* the padding
/// for negative (proleptic BC) years — e.g. -1 renders as `-0001`, not `-001`
/// (Rust's `{:04}` would count the sign inside the width). `strftime('%Y')`
/// differs — it keeps the sign inside a 4-wide field — and is handled separately.
fn write_year(w: &mut dyn core::fmt::Write, y: i64) -> core::fmt::Result {
    if y < 0 {
        write!(w, "-{:04}", y.unsigned_abs())
    } else {
        write!(w, "{y:04}")
    }
}

fn format_date(ijd: i64, unmodified: Option<(i64, i64, i64)>) -> SmallText {
    let (y, m, d) = unmodified.unwrap_or_else(|| ijd_to_ymd(ijd));
    build_small_text(move |w| {
        write_year(w, y)?;
        write!(w, "-{m:02}-{d:02}")
    })
}

#[derive(Clone, Copy)]
struct UnmodifiedHms {
    hour: i64,
    minute: i64,
    second: i64,
    fraction: f64,
}

fn hms_for_output(ijd: i64, unmodified: Option<UnmodifiedHms>) -> UnmodifiedHms {
    unmodified.unwrap_or_else(|| ijd_to_hms(ijd))
}

fn rounded_second_and_millis(hms: UnmodifiedHms) -> (i64, i64) {
    // date.c rounds the seconds field independently of hours/minutes, as
    // `(int)(1000.0*s + 0.5)`. Parsing already truncated the fraction at .999,
    // so text input never rounds up to second 60.
    let total_millis = ((hms.second as f64 + hms.fraction) * 1000.0 + 0.5).floor() as i64;
    (total_millis / 1000, total_millis % 1000)
}

fn format_time(ijd: i64, subsec: bool, unmodified: Option<UnmodifiedHms>) -> SmallText {
    let hms = hms_for_output(ijd, unmodified);
    let (h, m) = (hms.hour, hms.minute);
    if subsec {
        let (s, ms) = rounded_second_and_millis(hms);
        build_small_text(move |w| write!(w, "{h:02}:{m:02}:{s:02}.{ms:03}"))
    } else {
        let s = hms.second;
        build_small_text(move |w| write!(w, "{h:02}:{m:02}:{s:02}"))
    }
}

fn format_datetime(
    ijd: i64,
    subsec: bool,
    unmodified_ymd: Option<(i64, i64, i64)>,
    unmodified: Option<UnmodifiedHms>,
) -> SmallText {
    let (y, mo, d) = unmodified_ymd.unwrap_or_else(|| ijd_to_ymd(ijd));
    let hms = hms_for_output(ijd, unmodified);
    let (h, mi) = (hms.hour, hms.minute);
    if subsec {
        let (s, ms) = rounded_second_and_millis(hms);
        build_small_text(move |w| {
            write_year(w, y)?;
            write!(w, "-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{ms:03}")
        })
    } else {
        let s = hms.second;
        build_small_text(move |w| {
            write_year(w, y)?;
            write!(w, "-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}")
        })
    }
}

#[inline]
fn push_format(result: &mut String, args: Arguments<'_>) {
    let _ = result.write_fmt(args);
}

#[inline]
fn push_zero_padded_2(result: &mut String, value: i64) {
    if (0..=99).contains(&value) {
        let value = value as u8;
        result.push(char::from(b'0' + value / 10));
        result.push(char::from(b'0' + value % 10));
    } else {
        push_format(result, format_args!("{value:02}"));
    }
}

#[inline]
fn push_space_padded_2(result: &mut String, value: i64) {
    if (0..=99).contains(&value) {
        let value = value as u8;
        if value >= 10 {
            result.push(char::from(b'0' + value / 10));
        } else {
            result.push(' ');
        }
        result.push(char::from(b'0' + value % 10));
    } else {
        push_format(result, format_args!("{value:>2}"));
    }
}

#[inline]
fn push_zero_padded_3(result: &mut String, value: i64) {
    if (0..=999).contains(&value) {
        let value = value as u16;
        result.push(char::from(b'0' + (value / 100) as u8));
        result.push(char::from(b'0' + ((value / 10) % 10) as u8));
        result.push(char::from(b'0' + (value % 10) as u8));
    } else {
        push_format(result, format_args!("{value:03}"));
    }
}

#[inline]
fn push_zero_padded_4(result: &mut String, value: i64) {
    if (0..=9999).contains(&value) {
        let value = value as u16;
        result.push(char::from(b'0' + (value / 1000) as u8));
        result.push(char::from(b'0' + ((value / 100) % 10) as u8));
        result.push(char::from(b'0' + ((value / 10) % 10) as u8));
        result.push(char::from(b'0' + (value % 10) as u8));
    } else {
        push_format(result, format_args!("{value:04}"));
    }
}

/// strftime format engine.
fn format_strftime(
    fmt: &str,
    ijd: i64,
    subsec: bool,
    unmodified_ymd: Option<(i64, i64, i64)>,
    unmodified: Option<UnmodifiedHms>,
) -> Option<String> {
    // Like date.c, the calendar fields (and %j, counted from January 1 of the
    // written year) come from the fields as written; weekdays from the day.
    let (y, mo, d) = unmodified_ymd.unwrap_or_else(|| ijd_to_ymd(ijd));
    let hms = hms_for_output(ijd, unmodified);
    let (h, mi, s, frac) = (hms.hour, hms.minute, hms.second, hms.fraction);
    let doy = day_of_year(y, mo, d);
    // Day of week: 0=Sunday, 6=Saturday.
    let dow = ((ijd + MS_PER_DAY / 2) / MS_PER_DAY + 1) % 7;

    let mut result = String::with_capacity(fmt.len().saturating_add(8));
    let bytes = fmt.as_bytes();
    let mut i = 0;
    let mut literal_start = 0;

    while i < bytes.len() {
        if bytes[i] != b'%' {
            i += 1;
            continue;
        }

        result.push_str(&fmt[literal_start..i]);

        let spec_suffix = &fmt[i + 1..];
        // A '%' that ends the format: date.c's strftime reads the
        // terminating NUL as its specifier, which is unknown, so the whole
        // result is NULL (bd-2ewv4).
        let spec = spec_suffix.chars().next()?;
        i += 1 + spec.len_utf8();
        literal_start = i;

        match spec {
            'd' => push_zero_padded_2(&mut result, d),
            'e' => push_space_padded_2(&mut result, d),
            'F' => {
                // ISO 8601 date: %Y-%m-%d (bd-luvv8).
                push_zero_padded_4(&mut result, y);
                result.push('-');
                push_zero_padded_2(&mut result, mo);
                result.push('-');
                push_zero_padded_2(&mut result, d);
            }
            'f' => {
                // Seconds with fractional part: date.c's `%06.3f`, rounded as
                // SQLite's printf rounds (an exact tie away from zero), not as
                // Rust's round-half-even `{:06.3}`.
                let total = (s as f64 + frac).min(59.999);
                let seconds = crate::builtins::format_sqlite_fixed(total, 3);
                let padding = 6_usize.saturating_sub(seconds.len());
                result.extend(core::iter::repeat_n('0', padding));
                result.push_str(&seconds);
            }
            'H' => push_zero_padded_2(&mut result, h),
            'I' => {
                // 12-hour clock.
                let h12 = if h == 0 {
                    12
                } else if h > 12 {
                    h - 12
                } else {
                    h
                };
                push_zero_padded_2(&mut result, h12);
            }
            'j' => push_zero_padded_3(&mut result, doy),
            'J' => {
                // Julian day number. Stock renders %J as C `%.16g`: 16
                // significant figures, trailing zeros stripped (so an integer
                // JDN has no ".0"). The previous fixed `{:.15}` emitted 15
                // decimal *places* (≈22 significant digits); the general
                // REAL->text form over-renders (17 figs) and keeps ".0".
                // bd-565ji.
                result.push_str(&crate::builtins::format_float_g(
                    ijd_to_jdn(ijd),
                    16,
                    false,
                    false,
                    16,
                ));
            }
            'k' => {
                // Space-padded 24-hour.
                push_space_padded_2(&mut result, h);
            }
            'l' => {
                // Space-padded 12-hour.
                let h12 = if h == 0 {
                    12
                } else if h > 12 {
                    h - 12
                } else {
                    h
                };
                push_space_padded_2(&mut result, h12);
            }
            'm' => push_zero_padded_2(&mut result, mo),
            'M' => push_zero_padded_2(&mut result, mi),
            'p' => {
                result.push_str(if h < 12 { "AM" } else { "PM" });
            }
            'P' => {
                result.push_str(if h < 12 { "am" } else { "pm" });
            }
            'R' => {
                push_zero_padded_2(&mut result, h);
                result.push(':');
                push_zero_padded_2(&mut result, mi);
            }
            's' => {
                if subsec {
                    let unix = ijd_to_unix_subsec(ijd);
                    push_format(&mut result, format_args!("{unix:.3}"));
                } else {
                    let unix = ijd_to_unix(ijd);
                    push_format(&mut result, format_args!("{unix}"));
                }
            }
            'S' => push_zero_padded_2(&mut result, s),
            'T' => {
                push_zero_padded_2(&mut result, h);
                result.push(':');
                push_zero_padded_2(&mut result, mi);
                result.push(':');
                push_zero_padded_2(&mut result, s);
            }
            'u' => {
                // ISO 8601 day of week: 1=Monday, 7=Sunday.
                let u = if dow == 0 { 7 } else { dow };
                push_format(&mut result, format_args!("{u}"));
            }
            'w' => push_format(&mut result, format_args!("{dow}")),
            'W' => {
                // Week of year (Monday as first day of week, 00-53).
                let w = (doy + 6 - ((dow + 6) % 7)) / 7;
                push_zero_padded_2(&mut result, w);
            }
            'U' => {
                // Week of year (Sunday as first day of week, 00-53): the C
                // strftime rule (0-based yday + 7 - wday)/7, with `dow`
                // already 0=Sunday. Days before the first Sunday are week 00.
                // bd-zv4ra.
                let u = (doy + 6 - dow) / 7;
                push_zero_padded_2(&mut result, u);
            }
            'Y' => push_zero_padded_4(&mut result, y),
            'G' | 'g' | 'V' => {
                // ISO 8601 week-based year/week.
                let (iso_y, iso_w) = iso_week(y, mo, d);
                match spec {
                    'G' => push_zero_padded_4(&mut result, iso_y),
                    'g' => push_zero_padded_2(&mut result, iso_y % 100),
                    'V' => push_zero_padded_2(&mut result, iso_w),
                    _ => unreachable!(),
                }
            }
            '%' => result.push('%'),
            // An unknown/undefined specifier makes stock strftime return NULL
            // for the ENTIRE result (it does not pass the specifier through
            // literally). bd-13mqo.
            _ => return None,
        }
    }

    if literal_start < fmt.len() {
        result.push_str(&fmt[literal_start..]);
    }

    Some(result)
}

/// ISO 8601 week number and year.
fn iso_week(y: i64, m: i64, d: i64) -> (i64, i64) {
    let day = ymd_to_day_number(y, m, d);
    // ISO day of week: 1=Monday, 7=Sunday.
    let dow = (day + 1) % 7;
    let iso_dow = if dow == 0 { 7 } else { dow };

    // Thursday of the same week determines the year.
    let thu_jdn = day + (4 - iso_dow);
    let (thu_y, _, _) = day_number_to_ymd(thu_jdn);

    // Week 1 is the one with the year's first Thursday.
    let week = (thu_jdn - ymd_to_day_number(thu_y, 1, 1)) / 7 + 1;
    (thu_y, week)
}

// ── timediff ──────────────────────────────────────────────────────────────

/// `iJD` of 0000-01-01 00:00:00. timediffFunc adds the remainder left after
/// its whole years and months to it, so the date computeYMD_HMS spells is a
/// day count (`D - 1`) and a time.
const TIMEDIFF_ZERO_IJD: i64 = 1_486_995_408 * 100_000;

/// One timediff() argument as date.c's computeYMD_HMS leaves it: the instant,
/// and the year, month, day and time of day that timediffFunc reads. Its
/// isDate normalizes a day past the month's end first (`2023-02-31` is
/// March 3).
struct TimediffInstant {
    ijd: i64,
    ymd: (i64, i64, i64),
    time_of_day_ms: i64,
}

impl TimediffInstant {
    fn new(parsed: &ParsedTimeValue, ijd: i64) -> Self {
        Self {
            ijd,
            ymd: parsed
                .ymd
                .filter(|&(_, _, day)| day <= 28)
                .unwrap_or_else(|| ijd_to_ymd(ijd)),
            time_of_day_ms: parsed
                .hms
                .map_or_else(|| (ijd + MS_PER_DAY / 2) % MS_PER_DAY, time_of_day_ms),
        }
    }
}

/// date.c timediffFunc: the `±YYYY-MM-DD HH:MM:SS.SSS` to add to `d2` to
/// reach `d1` (bd-2ewv4). It does not subtract field by field. It moves
/// `d2` to `d1`'s year and then month, keeping `d2`'s day and time (a day
/// past the month's end rolls forward, as computeJD does). It then steps
/// `d2` one month toward `d1` while `d2` is past it, and spells what remains
/// as a date counted from 0000-01-01.
fn timediff_impl(d1: &TimediffInstant, d2: &TimediffInstant) -> String {
    let (y1, m1, _) = d1.ymd;
    let (mut y2, mut m2, d2_day) = d2.ymd;
    // computeJD of d2's day and time in year `y`, month `m`.
    let moved = |y: i64, m: i64| {
        ymd_to_day_number(y, m, d2_day) * MS_PER_DAY - MS_PER_DAY / 2 + d2.time_of_day_ms
    };
    let mut d2_ijd = d2.ijd;
    let forward = d1.ijd >= d2.ijd;
    let mut years = if forward { y1 - y2 } else { y2 - y1 };
    if years != 0 {
        y2 = y1;
        d2_ijd = moved(y2, m2);
    }
    let mut months = if forward { m1 - m2 } else { m2 - m1 };
    if months < 0 {
        years -= 1;
        months += 12;
    }
    if months != 0 {
        m2 = m1;
        d2_ijd = moved(y2, m2);
    }
    while (forward && d1.ijd < d2_ijd) || (!forward && d1.ijd > d2_ijd) {
        months -= 1;
        if months < 0 {
            months = 11;
            years -= 1;
        }
        if forward {
            m2 -= 1;
            if m2 < 1 {
                m2 = 12;
                y2 -= 1;
            }
        } else {
            m2 += 1;
            if m2 > 12 {
                m2 = 1;
                y2 += 1;
            }
        }
        d2_ijd = moved(y2, m2);
    }
    let remainder = if forward {
        d1.ijd - d2_ijd
    } else {
        d2_ijd - d1.ijd
    };
    let rest = TIMEDIFF_ZERO_IJD + remainder;
    let (_, _, day) = ijd_to_ymd(rest);
    let day_ms = (rest + MS_PER_DAY / 2) % MS_PER_DAY;
    let sign = if forward { '+' } else { '-' };
    format!(
        "{sign}{years:04}-{months:02}-{:02} {:02}:{:02}:{:02}.{:03}",
        day - 1,
        day_ms / 3_600_000,
        day_ms / 60_000 % 60,
        day_ms / 1000 % 60,
        day_ms % 1000,
    )
}

// ── Scalar Function Implementations ───────────────────────────────────────

/// Return whether an evaluated built-in date/time call is safe in a schema
/// expression whose value must remain stable for the lifetime of the schema.
///
/// SQLite's date/time functions are conditionally deterministic. Fixed text,
/// numeric, and row-derived values are safe, but the following forms consult
/// wall-clock or host-local state and must not be used while maintaining an
/// expression index, partial index, generated column, or CHECK constraint:
///
/// - an omitted time value (for example, `date()` or `strftime('%Y')`);
/// - `now` as a time value;
/// - `subsec` or `subsecond` in the first time-value position, where SQLite
///   treats it as shorthand for the current time with subsecond precision;
/// - `localtime` or `utc` in a modifier position.
///
/// The argument layout is function-specific: `strftime`'s format occupies
/// `args[0]`, while both `timediff` arguments are time values and neither is a
/// modifier. NULLs preserve SQLite's left-to-right short-circuit behaviour: a
/// NULL encountered before a conditional feature makes the call return NULL
/// without consulting that feature.
///
/// Names other than the seven built-in date/time functions return `true`.
/// Callers that permit user-defined overrides must resolve function identity
/// before relying on this helper; a custom function merely named `date` is not
/// necessarily governed by SQLite's built-in date/time rules.
#[must_use]
pub fn is_datetime_invocation_safe_for_schema(function_name: &str, args: &[SqliteValue]) -> bool {
    if function_name.eq_ignore_ascii_case("strftime") {
        // C SQLite returns NULL before evaluating the time arguments when the
        // format is absent or NULL. With a non-NULL format, an omitted time
        // value means "now".
        return args.first().is_none_or(SqliteValue::is_null)
            || datetime_arguments_are_schema_safe(&args[1..]);
    }

    if function_name.eq_ignore_ascii_case("timediff") {
        // Wrong-arity calls are rejected by function resolution and never
        // invoke timediff. For the valid arity, each argument is independently
        // parsed as a time value; neither position accepts modifiers.
        if args.len() != 2 {
            return true;
        }
        for time_value in args {
            match classify_time_value_for_schema(time_value) {
                SchemaTimeValue::Dynamic => return false,
                SchemaTimeValue::NullOrInvalid => return true,
                SchemaTimeValue::Fixed { .. } => {}
            }
        }
        return true;
    }

    if function_name.eq_ignore_ascii_case("date")
        || function_name.eq_ignore_ascii_case("time")
        || function_name.eq_ignore_ascii_case("datetime")
        || function_name.eq_ignore_ascii_case("julianday")
        || function_name.eq_ignore_ascii_case("unixepoch")
    {
        return datetime_arguments_are_schema_safe(args);
    }

    true
}

/// Check the common `(time-value, modifier...)` date/time call shape.
fn datetime_arguments_are_schema_safe(args: &[SqliteValue]) -> bool {
    let Some(time_value) = args.first() else {
        return false;
    };
    let input = match classify_time_value_for_schema(time_value) {
        SchemaTimeValue::Dynamic => return false,
        SchemaTimeValue::NullOrInvalid => return true,
        SchemaTimeValue::Fixed(input) => input,
    };

    let mut reached_modifiers = Vec::with_capacity(args.len().saturating_sub(1));
    for modifier in &args[1..] {
        if modifier.is_null() {
            return true;
        }
        if sqlite_value_is_keyword(modifier, "localtime")
            || sqlite_value_is_keyword(modifier, "utc")
        {
            return false;
        }
        let Some(modifier) = sqlite_value_datetime_text(modifier) else {
            return true;
        };
        reached_modifiers.push(modifier.into_owned());
        if apply_modifiers(&input, &reached_modifiers).is_none() {
            // Evaluation stops at the first invalid modifier. A conditional
            // token farther to the right is therefore unreachable.
            return true;
        }
    }
    true
}

enum SchemaTimeValue {
    Dynamic,
    NullOrInvalid,
    Fixed(ParsedTimeValue),
}

fn classify_time_value_for_schema(value: &SqliteValue) -> SchemaTimeValue {
    if value.is_null() {
        return SchemaTimeValue::NullOrInvalid;
    }
    if is_implicit_now_time_value(value) {
        return SchemaTimeValue::Dynamic;
    }
    match parse_time_value(value) {
        Some(parsed) => SchemaTimeValue::Fixed(parsed),
        None => SchemaTimeValue::NullOrInvalid,
    }
}

fn is_implicit_now_time_value(value: &SqliteValue) -> bool {
    sqlite_value_is_keyword(value, "now")
        || sqlite_value_is_keyword(value, "subsec")
        || sqlite_value_is_keyword(value, "subsecond")
}

/// Compare SQLite's NUL-terminated text view without allocating. Special
/// date/time words are ASCII-case-insensitive but do not permit surrounding
/// whitespace. Numeric values cannot equal any keyword checked here.
fn sqlite_value_is_keyword(value: &SqliteValue, keyword: &str) -> bool {
    let bytes = match value {
        SqliteValue::Text(text) => sqlite_c_string_bytes(text.as_bytes_direct()),
        SqliteValue::Blob(bytes) => sqlite_c_string_bytes(bytes),
        SqliteValue::Null | SqliteValue::Integer(_) | SqliteValue::Float(_) => return false,
    };
    bytes.eq_ignore_ascii_case(keyword.as_bytes())
}

fn parse_time_value(value: &SqliteValue) -> Option<ParsedTimeValue> {
    match value {
        SqliteValue::Null => None,
        SqliteValue::Integer(integer) => Some(ParsedTimeValue::raw_number(*integer as f64)),
        SqliteValue::Float(float) if float.is_finite() => Some(ParsedTimeValue::raw_number(*float)),
        SqliteValue::Float(_) => None,
        SqliteValue::Text(_) | SqliteValue::Blob(_) => {
            let text = sqlite_value_datetime_text(value)?;
            parse_timestring(text.as_ref())
        }
    }
}

struct ParsedDateTimeArgs {
    ijd: i64,
    subsec: bool,
    unmodified_ymd: Option<(i64, i64, i64)>,
    unmodified_hms: Option<UnmodifiedHms>,
}

/// Parse the common `(time-value, modifier...)` argument layout.
fn parse_args(args: &[SqliteValue]) -> Option<ParsedDateTimeArgs> {
    let first_position_subsec = args.first().is_some_and(|value| {
        sqlite_value_is_keyword(value, "subsec") || sqlite_value_is_keyword(value, "subsecond")
    });
    let parsed = match args.first() {
        None => ParsedTimeValue::instant(current_time_ijd(), true),
        Some(value) => parse_time_value(value)?,
    };

    let mut modifiers = Vec::with_capacity(args.len().saturating_sub(1));
    for modifier in args.get(1..).unwrap_or_default() {
        modifiers.push(sqlite_value_datetime_text(modifier)?.into_owned());
    }

    // A raw number outside the Julian-day range is NULL here unless its first
    // modifier ('unixepoch' or 'auto') makes it a time.
    let ModifiedTime {
        ijd,
        subsec: modifier_subsec,
        fields_kept,
    } = apply_modifiers(&parsed, &modifiers)?;
    // C SQLite's date functions return NULL when the *computed* result (after
    // every modifier) leaves the representable range (date.c isDate's
    // validJulianDay), so a modifier that overflows past 9999-12-31
    // 23:59:59.999 (or below Julian day 0) yields NULL rather than a
    // malformed 5-digit-year string or an out-of-range julianday()/unixepoch()
    // number: datetime('9999-12-31 23:59:59','+1 second') is NULL, while
    // datetime('9999-12-31 23:59:59.999','subsec') is still valid.
    if !is_valid_ijd(ijd) {
        return None;
    }
    // date.c isDate: with no modifier at all, a day of month past 28 is
    // normalized (`2023-02-31` -> `2023-03-03`); otherwise fields that no
    // modifier recomputed are printed as written.
    let unmodified_ymd = parsed
        .ymd
        .filter(|&(_, _, d)| fields_kept && (!modifiers.is_empty() || d <= 28));
    Some(ParsedDateTimeArgs {
        ijd,
        subsec: first_position_subsec || modifier_subsec,
        unmodified_ymd,
        unmodified_hms: parsed.hms.filter(|_| fields_kept),
    })
}

// ── date() ────────────────────────────────────────────────────────────────

pub struct DateFunc;

impl ScalarFunction for DateFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match parse_args(args) {
            Some(parsed) => Ok(SqliteValue::Text(format_date(
                parsed.ijd,
                parsed.unmodified_ymd,
            ))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "date"
    }
}

// ── time() ────────────────────────────────────────────────────────────────

pub struct TimeFunc;

impl ScalarFunction for TimeFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match parse_args(args) {
            Some(parsed) => Ok(SqliteValue::Text(format_time(
                parsed.ijd,
                parsed.subsec,
                parsed.unmodified_hms,
            ))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "time"
    }
}

// ── datetime() ────────────────────────────────────────────────────────────

pub struct DateTimeFunc;

impl ScalarFunction for DateTimeFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match parse_args(args) {
            Some(parsed) => Ok(SqliteValue::Text(format_datetime(
                parsed.ijd,
                parsed.subsec,
                parsed.unmodified_ymd,
                parsed.unmodified_hms,
            ))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "datetime"
    }
}

// ── julianday() ───────────────────────────────────────────────────────────

pub struct JuliandayFunc;

impl ScalarFunction for JuliandayFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match parse_args(args) {
            Some(parsed) => Ok(SqliteValue::Float(ijd_to_jdn(parsed.ijd))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "julianday"
    }
}

// ── unixepoch() ───────────────────────────────────────────────────────────

pub struct UnixepochFunc;

impl ScalarFunction for UnixepochFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        match parse_args(args) {
            // bd-855l7: the 'subsec'/'subsecond' modifier makes unixepoch return
            // a floating-point value carrying the fractional seconds.
            Some(parsed) if parsed.subsec => Ok(SqliteValue::Float(ijd_to_unix_subsec(parsed.ijd))),
            Some(parsed) => Ok(SqliteValue::Integer(ijd_to_unix(parsed.ijd))),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "unixepoch"
    }
}

// ── strftime() ────────────────────────────────────────────────────────────

pub struct StrftimeFunc;

impl ScalarFunction for StrftimeFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        let Some(format_value) = args.first() else {
            return Ok(SqliteValue::Null);
        };
        let Some(fmt) = sqlite_value_datetime_text(format_value) else {
            return Ok(SqliteValue::Null);
        };
        let rest = &args[1..];
        match parse_args(rest) {
            Some(parsed) => Ok(
                match format_strftime(
                    fmt.as_ref(),
                    parsed.ijd,
                    parsed.subsec,
                    parsed.unmodified_ymd,
                    parsed.unmodified_hms,
                ) {
                    // An unknown specifier in the format yields NULL (bd-13mqo).
                    Some(text) => SqliteValue::Text(text.into()),
                    None => SqliteValue::Null,
                },
            ),
            None => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        -1
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "strftime"
    }
}

// ── timediff() ────────────────────────────────────────────────────────────

pub struct TimediffFunc;

impl ScalarFunction for TimediffFunc {
    fn invoke(&self, args: &[SqliteValue]) -> Result<SqliteValue> {
        if args.len() < 2 || args[0].is_null() || args[1].is_null() {
            return Ok(SqliteValue::Null);
        }

        // date.c isDate with no modifiers: a raw number must be a Julian day,
        // and the instant must be representable.
        let instant = |value: &SqliteValue| {
            let parsed = parse_time_value(value)?;
            let ijd = parsed.ijd.filter(|&ijd| is_valid_ijd(ijd))?;
            Some(TimediffInstant::new(&parsed, ijd))
        };
        match (instant(&args[0]), instant(&args[1])) {
            (Some(d1), Some(d2)) => Ok(SqliteValue::Text(timediff_impl(&d1, &d2).into())),
            _ => Ok(SqliteValue::Null),
        }
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn is_deterministic(&self) -> bool {
        false
    }

    fn name(&self) -> &str {
        "timediff"
    }
}

// ── Registration ──────────────────────────────────────────────────────────

/// Register all §13.3 date/time functions.
pub fn register_datetime_builtins(registry: &mut FunctionRegistry) {
    registry.register_conditionally_deterministic_scalar(DateFunc);
    registry.register_conditionally_deterministic_scalar(TimeFunc);
    registry.register_conditionally_deterministic_scalar(DateTimeFunc);
    registry.register_conditionally_deterministic_scalar(JuliandayFunc);
    registry.register_conditionally_deterministic_scalar(UnixepochFunc);
    registry.register_conditionally_deterministic_scalar(StrftimeFunc);
    registry.register_conditionally_deterministic_scalar(TimediffFunc);
}

// ── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    /// `iJD` of a whole-second Gregorian date and time.
    fn ijd_at(y: i64, mo: i64, d: i64, h: i64, mi: i64, s: i64) -> i64 {
        ymd_to_ijd(y, mo, d).expect("supported year")
            + time_of_day_ms(UnmodifiedHms {
                hour: h,
                minute: mi,
                second: s,
                fraction: 0.0,
            })
    }

    // bd-tl6ly: the `utc` modifier must resolve DST-transition ambiguity to the
    // pre-transition offset exactly as stock sqlite3 does. This is TZ-dependent,
    // so it is gated on TZ=America/New_York (set_var is unsafe / forbidden here,
    // so the harness/CI must run the process with that TZ); it skips otherwise
    // so it stays portable. Expected values were captured from sqlite3 3.46.1.
    #[test]
    #[cfg(not(target_arch = "wasm32"))]
    fn utc_modifier_dst_transition_matches_stock_bd_tl6ly() {
        if std::env::var("TZ").ok().as_deref() != Some("America/New_York") {
            eprintln!(
                "SKIP utc_modifier_dst_transition_matches_stock_bd_tl6ly: needs TZ=America/New_York"
            );
            return;
        }
        let utc_of = |y, mo, d, h, mi, s| -> (i64, i64, i64, i64, i64, i64) {
            let out = local_ijd_to_utc_ijd(ijd_at(y, mo, d, h, mi, s)).expect("utc modifier");
            let (yy, mm, dd) = ijd_to_ymd(out);
            let hms = ijd_to_hms(out);
            (yy, mm, dd, hms.hour, hms.minute, hms.second)
        };
        // normal winter EST(-5): 2024-01-15 12:00 local -> 17:00 UTC
        assert_eq!(utc_of(2024, 1, 15, 12, 0, 0), (2024, 1, 15, 17, 0, 0));
        // normal summer EDT(-4): 2024-07-15 12:00 local -> 16:00 UTC
        assert_eq!(utc_of(2024, 7, 15, 12, 0, 0), (2024, 7, 15, 16, 0, 0));
        // near-transition, unambiguous EDT: 2024-03-10 06:30 -> 10:30 (-4)
        assert_eq!(utc_of(2024, 3, 10, 6, 30, 0), (2024, 3, 10, 10, 30, 0));
        // spring-forward GAP (02:30 is nonexistent) -> pre-transition EST(-5) -> 07:30
        assert_eq!(utc_of(2024, 3, 10, 2, 30, 0), (2024, 3, 10, 7, 30, 0));
        // fall-back FOLD (01:30 occurs twice) -> pre-transition EDT(-4) -> 05:30
        assert_eq!(utc_of(2024, 11, 3, 1, 30, 0), (2024, 11, 3, 5, 30, 0));
    }

    fn text(s: &str) -> SqliteValue {
        SqliteValue::Text(s.into())
    }

    fn int(v: i64) -> SqliteValue {
        SqliteValue::Integer(v)
    }

    fn float(v: f64) -> SqliteValue {
        SqliteValue::Float(v)
    }

    fn null() -> SqliteValue {
        SqliteValue::Null
    }

    fn assert_text(result: &SqliteValue, expected: &str) {
        match result {
            SqliteValue::Text(s) => assert_eq!(s.as_ref(), expected, "text mismatch"),
            other => panic!("expected Text(\"{expected}\"), got {other:?}"),
        }
    }

    // ── Schema-expression safety ─────────────────────────────────────────

    fn blob(s: &str) -> SqliteValue {
        SqliteValue::Blob(s.as_bytes().into())
    }

    #[test]
    fn test_schema_safety_common_datetime_argument_layout() {
        for name in ["date", "time", "datetime", "julianday", "unixepoch"] {
            assert!(
                !is_datetime_invocation_safe_for_schema(name, &[]),
                "{name}() implicitly reads the current time"
            );
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15 12:34:56")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(name, &[int(0)]));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[float(2_460_384.5)]
            ));
            assert!(is_datetime_invocation_safe_for_schema(name, &[null()]));

            for current_time in ["now", "NOW", "subsec", "SUBSECOND"] {
                assert!(
                    !is_datetime_invocation_safe_for_schema(name, &[text(current_time)]),
                    "{name}({current_time:?}) must be conditional"
                );
            }
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[blob("NOW")]
            ));
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[text("now\0ignored")]
            ));
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[SqliteValue::Blob(b"subsec\0\xff".as_slice().into())]
            ));
            for invalid_padded in [" now ", "subsec ", " subsecond"] {
                assert!(is_datetime_invocation_safe_for_schema(
                    name,
                    &[text(invalid_padded)]
                ));
            }
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[blob(" NoW ")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("nowhere")]
            ));

            // These words only have conditional meaning in modifier position.
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("localtime")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(name, &[text("utc")]));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), text("subsec")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), text("subsecond")]
            ));

            for modifier in ["localtime", "LOCALTIME", "utc"] {
                assert!(
                    !is_datetime_invocation_safe_for_schema(
                        name,
                        &[text("2024-03-15"), text(modifier)]
                    ),
                    "{name} modifier {modifier:?} depends on host-local state"
                );
            }
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), blob("UTC")]
            ));
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), text("localtime\0ignored")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), text(" utc ")]
            ));

            // A prior NULL returns NULL without reaching later modifiers.
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), null(), text("localtime")]
            ));
            assert!(!is_datetime_invocation_safe_for_schema(
                name,
                &[text("2024-03-15"), text("localtime"), null()]
            ));

            // Invalid input or an invalid modifier stops evaluation before a
            // later conditional token is reached.
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("bogus"), text("localtime")]
            ));
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("2000-01-01"), text("bogus"), text("localtime")]
            ));
        }
    }

    #[test]
    fn test_schema_safety_strftime_uses_shifted_time_arguments() {
        assert!(is_datetime_invocation_safe_for_schema("strftime", &[]));
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[null()]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[null(), text("now")]
        ));

        // A format without a time value implicitly formats the current time.
        assert!(!is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%Y")]
        ));
        assert!(!is_datetime_invocation_safe_for_schema(
            "STRFTIME",
            &[text("%Y"), text("now")]
        ));
        assert!(!is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%s"), text("subsecond")]
        ));

        // Keywords in the format slot are ordinary fixed format strings.
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("now localtime utc"), text("2024-03-15")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%Y"), int(0), text("unixepoch")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%f"), text("2024-03-15"), text("subsec")]
        ));
        assert!(!is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%Y"), text("2024-03-15"), text("localtime")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "strftime",
            &[text("%Y"), text("2024-03-15"), null(), text("localtime")]
        ));
    }

    #[test]
    fn test_schema_safety_timediff_treats_both_inputs_as_time_values() {
        assert!(is_datetime_invocation_safe_for_schema("timediff", &[]));
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[text("2024-03-15")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[text("2024-03-15"), text("2024-03-14")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[int(2_460_384), float(2_460_383.5)]
        ));

        for current_time in ["now", "subsec", "subsecond"] {
            assert!(!is_datetime_invocation_safe_for_schema(
                "timediff",
                &[text(current_time), text("2024-03-14")]
            ));
            assert!(!is_datetime_invocation_safe_for_schema(
                "timediff",
                &[text("2024-03-15"), text(current_time)]
            ));
        }

        // timediff has no modifier positions, so these are fixed (invalid)
        // time strings rather than requests for host-local conversion.
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[text("localtime"), text("utc")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[null(), text("now")]
        ));
        assert!(is_datetime_invocation_safe_for_schema(
            "timediff",
            &[text("bogus"), text("now")]
        ));
        assert!(!is_datetime_invocation_safe_for_schema(
            "timediff",
            &[blob("NOW"), null()]
        ));
    }

    #[test]
    fn test_schema_safety_ignores_non_datetime_function_names() {
        for name in ["", "my_date", "current_date", "date ", "random"] {
            assert!(is_datetime_invocation_safe_for_schema(
                name,
                &[text("now"), text("localtime")]
            ));
        }
    }

    // ── Basic functions ───────────────────────────────────────────────

    #[test]
    fn test_omitted_time_value_uses_current_time() {
        let date = DateFunc.invoke(&[]).unwrap();
        let time = TimeFunc.invoke(&[]).unwrap();
        let datetime = DateTimeFunc.invoke(&[]).unwrap();
        let julianday = JuliandayFunc.invoke(&[]).unwrap();
        let unixepoch = UnixepochFunc.invoke(&[]).unwrap();
        let year = StrftimeFunc.invoke(&[text("%Y")]).unwrap();

        assert!(matches!(&date, SqliteValue::Text(value) if value.len() == 10));
        assert!(matches!(&time, SqliteValue::Text(value) if value.len() == 8));
        assert!(matches!(&datetime, SqliteValue::Text(value) if value.len() == 19));
        assert!(matches!(julianday, SqliteValue::Float(_)));
        assert!(matches!(unixepoch, SqliteValue::Integer(_)));
        assert!(matches!(&year, SqliteValue::Text(value)
            if value.len() == 4 && value.as_bytes().iter().all(u8::is_ascii_digit)));

        assert_eq!(StrftimeFunc.invoke(&[]).unwrap(), SqliteValue::Null);
        assert_eq!(StrftimeFunc.invoke(&[null()]).unwrap(), SqliteValue::Null);
    }

    #[test]
    fn test_datetime_signed_offset_modifiers_and_bce_dates() {
        // Oracle: sqlite3 3.54.0 and the 3.52.0 date.c parseModifier /
        // parseYyyyMmDd. Some(text) for TEXT, None for NULL.
        let date = |args: &[SqliteValue]| -> Option<String> {
            match DateFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("date -> {other:?}"),
            }
        };
        let dtime = |args: &[SqliteValue]| -> Option<String> {
            match DateTimeFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("datetime -> {other:?}"),
            }
        };
        let s = |x: &str| Some(x.to_owned());
        let base = text("2024-01-01 10:00");

        // [+|-]HH:MM[:SS[.FFF]] time shifts, modulo one day.
        assert_eq!(
            dtime(&[base.clone(), text("+01:30")]),
            s("2024-01-01 11:30:00")
        );
        assert_eq!(
            dtime(&[base.clone(), text("01:30")]),
            s("2024-01-01 11:30:00")
        );
        assert_eq!(
            dtime(&[base.clone(), text("-01:30:15")]),
            s("2024-01-01 08:29:45")
        );
        assert_eq!(
            dtime(&[base.clone(), text("+24:00")]),
            s("2024-01-01 10:00:00")
        );
        assert_eq!(
            dtime(&[text("2024-01-01"), text("+01:30:15.5")]),
            s("2024-01-01 01:30:15")
        );
        assert_eq!(dtime(&[base.clone(), text("+1:30")]), None);
        assert_eq!(dtime(&[base.clone(), text("+01:60")]), None);
        assert_eq!(dtime(&[base.clone(), text("+01:30 junk")]), None);

        // (+|-)YYYY-MM-DD[ HH:MM] calendar shifts, with floor support.
        assert_eq!(
            dtime(&[text("2024-01-01 12:00"), text("+0001-02-03 04:05:06")]),
            s("2025-03-04 16:05:06")
        );
        assert_eq!(
            dtime(&[text("2024-03-31"), text("+0000-01-00")]),
            s("2024-05-01 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2024-03-31"), text("+0000-01-00"), text("floor")]),
            s("2024-04-30 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2024-01-01"), text("-0000-00-01")]),
            s("2023-12-31 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2024-01-01"), text("+00000-01-00")]),
            s("2024-02-01 00:00:00")
        );
        assert_eq!(dtime(&[text("2024-01-01"), text("+0000-12-00")]), None);
        assert_eq!(dtime(&[text("2024-01-01"), text("+0000-00-31")]), None);
        assert_eq!(dtime(&[text("2024-01-01"), text("0000-01-00")]), None);

        // A leading '-' is a BCE year.
        assert_eq!(date(&[text("-0001-01-01")]), s("-0001-01-01"));
        assert_eq!(
            date(&[text("-0001-03-01"), text("-1 day")]),
            s("-0001-02-28")
        );
    }

    #[test]
    fn test_datetime_oracle_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. Deterministic (TZ-independent) date/time edge
        // semantics — month/year overflow, floor, weekday, invalid dates, ISO
        // 8601 week/year boundaries, and the newer strftime codes. Some(text)
        // for a TEXT result, None for SQL NULL.
        let date = |args: &[SqliteValue]| -> Option<String> {
            match DateFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("date -> {other:?}"),
            }
        };
        let dtime = |args: &[SqliteValue]| -> Option<String> {
            match DateTimeFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("datetime -> {other:?}"),
            }
        };
        let strf = |args: &[SqliteValue]| -> Option<String> {
            match StrftimeFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("strftime -> {other:?}"),
            }
        };
        let s = |x: &str| Some(x.to_owned());

        // Month/year overflow normalizes forward (ceiling is the default).
        assert_eq!(
            date(&[text("2020-01-31"), text("+1 month")]),
            s("2020-03-02")
        );
        assert_eq!(
            date(&[text("2020-01-31"), text("+1 month"), text("+1 month")]),
            s("2020-04-02")
        );
        assert_eq!(date(&[text("2021-02-28"), text("+1 day")]), s("2021-03-01"));
        assert_eq!(
            date(&[text("2020-02-29"), text("+1 year")]),
            s("2021-03-01")
        );
        // A literal date validates day<=31 (NOT days-in-month), then JDN math
        // normalizes: Feb 30 -> Mar 1.
        assert_eq!(date(&[text("2020-02-30")]), s("2020-03-01"));
        // `floor` rolls a month/year overflow back to the last valid day.
        assert_eq!(
            date(&[text("2020-01-31"), text("+1 month"), text("floor")]),
            s("2020-02-29")
        );
        assert_eq!(
            date(&[text("2020-02-29"), text("+1.0 year"), text("floor")]),
            s("2021-02-28")
        );
        // start-of / weekday (0..=6; 7 is out of range -> NULL).
        assert_eq!(
            date(&[text("2020-01-31"), text("start of month")]),
            s("2020-01-01")
        );
        assert_eq!(
            date(&[text("2020-06-15"), text("weekday 0")]),
            s("2020-06-21")
        );
        assert_eq!(
            date(&[text("2020-06-15"), text("weekday 6")]),
            s("2020-06-20")
        );
        assert_eq!(date(&[text("2020-06-15"), text("weekday 7")]), None);
        // Fractional month/year (bd-datetime-fractional-month-year-ag5fo): the integer part recomposes the
        // calendar; the remainder adds FLAT days (30/month, 365/year) AFTER,
        // signed like the modifier — NOT `value * average-month-length`.
        assert_eq!(
            date(&[text("2020-01-15"), text("+1.5 months")]),
            s("2020-03-01")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+0.5 months")]),
            s("2020-01-30 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+1.5 months")]),
            s("2020-03-01 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+2.5 months")]),
            s("2020-03-30 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+1.25 months")]),
            s("2020-02-22 12:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+1.75 months")]),
            s("2020-03-08 12:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("-0.5 months")]),
            s("2019-12-31 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("-1.5 months")]),
            s("2019-11-30 00:00:00")
        );
        // Integer recomposition (ceiling) happens BEFORE the fractional days.
        assert_eq!(
            dtime(&[text("2020-01-31 00:00:00"), text("+1.5 months")]),
            s("2020-03-17 00:00:00")
        );
        // Fractional years use 365 flat days for the remainder.
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+1.5 years")]),
            s("2021-07-16 12:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-15 00:00:00"), text("+0.5 years")]),
            s("2020-07-15 12:00:00")
        );
        // Invalid month / unparseable -> NULL.
        assert_eq!(date(&[text("2020-13-01")]), None);
        assert_eq!(date(&[text("2020-00-10")]), None);
        assert_eq!(date(&[text("not-a-date")]), None);

        // datetime rendering.
        assert_eq!(
            dtime(&[text("2020-06-15 12:34:56"), text("start of day")]),
            s("2020-06-15 00:00:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-01"), text("+90 minutes")]),
            s("2020-01-01 01:30:00")
        );
        assert_eq!(
            dtime(&[text("2020-01-01"), text("+1.5 days")]),
            s("2020-01-02 12:00:00")
        );
        assert_eq!(
            dtime(&[int(0), text("unixepoch")]),
            s("1970-01-01 00:00:00")
        );

        // strftime format codes.
        assert_eq!(
            strf(&[text("%f"), text("2020-01-01 00:00:01.25")]),
            s("01.250")
        );
        assert_eq!(strf(&[text("%j"), text("2020-03-01")]), s("061"));
        assert_eq!(strf(&[text("%w"), text("2020-06-15")]), s("1"));
        assert_eq!(strf(&[text("%W"), text("2020-01-01")]), s("00"));
        assert_eq!(
            strf(&[text("%s"), text("2020-01-01 00:00:00")]),
            s("1577836800")
        );
        assert_eq!(strf(&[text("%e"), text("2020-06-05")]), s(" 5"));
        assert_eq!(strf(&[text("%I"), text("2020-06-15 13:00:00")]), s("01"));
        assert_eq!(strf(&[text("%p"), text("2020-06-15 13:00:00")]), s("PM"));
        assert_eq!(strf(&[text("%P"), text("2020-06-15 13:00:00")]), s("pm"));
        assert_eq!(strf(&[text("%R"), text("2020-06-15 13:05:00")]), s("13:05"));
        assert_eq!(
            strf(&[text("%T"), text("2020-06-15 13:05:07")]),
            s("13:05:07")
        );
        // ISO 8601 week/year boundaries (the trickiest: a January date whose ISO
        // year is the PRIOR calendar year, and week 53).
        assert_eq!(strf(&[text("%G"), text("2020-12-31")]), s("2020"));
        assert_eq!(strf(&[text("%V"), text("2020-12-31")]), s("53"));
        assert_eq!(strf(&[text("%u"), text("2020-06-15")]), s("1"));
        assert_eq!(strf(&[text("%g"), text("2021-01-01")]), s("20"));
        assert_eq!(strf(&[text("%V"), text("2021-01-01")]), s("53"));
        assert_eq!(
            strf(&[text("%G-%V-%u"), text("2021-01-01")]),
            s("2020-53-5")
        );
        assert_eq!(strf(&[text("%V"), text("2016-01-01")]), s("53"));
        assert_eq!(strf(&[text("%V"), text("2018-12-31")]), s("01"));
        // Day number 0, in the year whose January has negative ones.
        assert_eq!(
            strf(&[text("%G-%V-%u"), SqliteValue::Integer(0)]),
            s("-4713-48-1")
        );
        assert_eq!(
            strf(&[text("%G-%V-%u"), text("-4713-12-31")]),
            s("-4712-01-3")
        );

        // julianday is exact for a round value.
        assert_eq!(
            JuliandayFunc
                .invoke(&[text("2000-01-01 12:00:00")])
                .unwrap(),
            SqliteValue::Float(2451545.0)
        );
    }

    #[test]
    fn test_datetime_more_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. timediff format, %J/%k/%l/%f/%s, subsec, and
        // out-of-range (past year 9999) -> NULL.
        let dtime = |args: &[SqliteValue]| -> Option<String> {
            match DateTimeFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => Some(t.as_str().to_owned()),
                SqliteValue::Null => None,
                other => panic!("datetime -> {other:?}"),
            }
        };
        let strf = |args: &[SqliteValue]| -> String {
            match StrftimeFunc.invoke(args).unwrap() {
                SqliteValue::Text(t) => t.as_str().to_owned(),
                other => panic!("strftime -> {other:?}"),
            }
        };
        let s = |x: &str| Some(x.to_owned());
        let txt = |x: &str| SqliteValue::Text(SmallText::from_string(x));

        // timediff(A, B) = A - B, formatted +YYYY-MM-DD HH:MM:SS.SSS.
        assert_eq!(
            TimediffFunc
                .invoke(&[text("2020-03-01"), text("2020-01-15")])
                .unwrap(),
            txt("+0000-01-15 00:00:00.000")
        );
        assert_eq!(
            TimediffFunc
                .invoke(&[text("2020-01-15 12:00:00"), text("2020-01-15 10:30:00")])
                .unwrap(),
            txt("+0000-00-00 01:30:00.000")
        );

        // strftime codes: %J full julian day, %k/%l space-padded hours, %f, %s.
        assert_eq!(
            strf(&[text("%J"), text("2000-01-01 18:00:00")]),
            "2451545.25"
        );
        assert_eq!(strf(&[text("%k"), text("2020-06-15 09:00:00")]), " 9");
        assert_eq!(strf(&[text("%l"), text("2020-06-15 13:00:00")]), " 1");
        assert_eq!(
            strf(&[text("%f"), text("2020-01-01 00:00:00.999")]),
            "00.999"
        );
        assert_eq!(
            strf(&[text("%s"), text("2020-01-01 00:00:00.5")]),
            "1577836800"
        );

        // subsec / unixepoch-of-float / out-of-range.
        assert_eq!(
            dtime(&[text("2020-01-01 00:00:00"), text("subsec")]),
            s("2020-01-01 00:00:00.000")
        );
        assert_eq!(
            dtime(&[float(1_577_836_800.5), text("unixepoch")]),
            s("2020-01-01 00:00:00")
        );
        assert_eq!(dtime(&[text("2020-01-01"), text("+100000000 days")]), None);

        // julianday / unixepoch subsec (exact float).
        assert_eq!(
            JuliandayFunc.invoke(&[text("1970-01-01")]).unwrap(),
            SqliteValue::Float(2440587.5)
        );
        assert_eq!(
            UnixepochFunc
                .invoke(&[text("2020-01-01"), text("subsec")])
                .unwrap(),
            SqliteValue::Float(1_577_836_800.0)
        );
    }

    #[test]
    fn test_first_position_subsec_aliases_use_current_time() {
        for alias in ["subsec", "subsecond"] {
            assert!(matches!(
                DateFunc.invoke(&[text(alias)]).unwrap(),
                SqliteValue::Text(value) if value.len() == 10
            ));
            assert!(matches!(
                TimeFunc.invoke(&[text(alias)]).unwrap(),
                SqliteValue::Text(value)
                    if value.len() == 12 && value.as_bytes_direct()[8] == b'.'
            ));
            assert!(matches!(
                DateTimeFunc.invoke(&[text(alias)]).unwrap(),
                SqliteValue::Text(value)
                    if value.len() == 23 && value.as_bytes_direct()[19] == b'.'
            ));
            assert!(matches!(
                JuliandayFunc.invoke(&[text(alias)]).unwrap(),
                SqliteValue::Float(_)
            ));
            assert!(matches!(
                UnixepochFunc.invoke(&[text(alias)]).unwrap(),
                SqliteValue::Float(_)
            ));
            assert!(matches!(
                StrftimeFunc.invoke(&[text("%s"), text(alias)]).unwrap(),
                SqliteValue::Text(value)
                    if value.rsplit_once('.').is_some_and(|(_, fraction)| fraction.len() == 3)
            ));
        }
    }

    #[test]
    fn test_padded_and_nul_terminated_special_values() {
        for invalid in [" now ", "subsec ", " subsecond"] {
            assert_eq!(
                DateFunc.invoke(&[text(invalid)]).unwrap(),
                SqliteValue::Null
            );
        }
        assert_eq!(
            DateFunc
                .invoke(&[text("2000-01-01"), text(" localtime ")])
                .unwrap(),
            SqliteValue::Null
        );
        assert!(matches!(
            DateFunc.invoke(&[text("now\0ignored")]).unwrap(),
            SqliteValue::Text(value) if value.len() == 10
        ));
        assert!(matches!(
            TimeFunc
                .invoke(&[SqliteValue::Blob(b"subsec\0\xff".as_slice().into())])
                .unwrap(),
            SqliteValue::Text(value) if value.len() == 12
        ));
    }

    #[test]
    fn test_date_basic() {
        let r = DateFunc.invoke(&[text("2024-03-15 14:30:00")]).unwrap();
        assert_text(&r, "2024-03-15");
    }

    #[test]
    fn test_time_basic() {
        let r = TimeFunc.invoke(&[text("2024-03-15 14:30:45")]).unwrap();
        assert_text(&r, "14:30:45");
    }

    #[test]
    fn test_datetime_basic() {
        let r = DateTimeFunc.invoke(&[text("2024-03-15 14:30:00")]).unwrap();
        assert_text(&r, "2024-03-15 14:30:00");
    }

    #[test]
    fn test_julianday_basic() {
        let r = JuliandayFunc.invoke(&[text("2024-03-15")]).unwrap();
        match r {
            SqliteValue::Float(jdn) => {
                // JDN for 2024-03-15 should be approximately 2460384.5
                assert!((jdn - 2_460_384.5).abs() < 0.01, "unexpected JDN: {jdn}");
            }
            other => panic!("expected Float, got {other:?}"),
        }
    }

    #[test]
    fn test_computed_result_out_of_range_returns_null() {
        // C SQLite returns NULL when a modifier pushes the *computed* time
        // outside the representable Julian-day range — past 9999-12-31 23:59:59
        // or below Julian day 0 — for every date function, rather than emitting
        // a malformed 5-digit-year string or an out-of-range julianday()/
        // unixepoch() number. Verified against SQLite 3.53. Guards the
        // post-modifier range check in `parse_args`.
        let over_datetime = &[text("9999-12-31 23:59:59"), text("+1 second")];
        assert_eq!(
            DateTimeFunc.invoke(over_datetime).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(TimeFunc.invoke(over_datetime).unwrap(), SqliteValue::Null);
        assert_eq!(
            JuliandayFunc.invoke(over_datetime).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            UnixepochFunc.invoke(over_datetime).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            DateFunc
                .invoke(&[text("9999-12-31"), text("+1 day")])
                .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            DateTimeFunc
                .invoke(&[text("9999-12-31"), text("+1 month")])
                .unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            StrftimeFunc
                .invoke(&[
                    text("%Y-%m-%d"),
                    text("9999-12-31 23:59:59"),
                    text("+1 second")
                ])
                .unwrap(),
            SqliteValue::Null
        );
        // Lower bound: a result below Julian day 0 (before ~4714 BC) is NULL.
        assert_eq!(
            DateTimeFunc
                .invoke(&[text("-4714-11-24 12:00:00"), text("-1 day")])
                .unwrap(),
            SqliteValue::Null
        );

        // Valid boundary / in-range cases must still succeed (no over-rejection):
        assert_text(
            &DateTimeFunc.invoke(&[text("9999-12-31 23:59:59")]).unwrap(),
            "9999-12-31 23:59:59",
        );
        // A negative *year* whose Julian day is still >= 0 stays valid (rendered,
        // not NULL) — SQLite formats such instants (e.g. -0001-12-31 ...).
        assert!(matches!(
            DateTimeFunc
                .invoke(&[text("0000-01-01"), text("-1 second")])
                .unwrap(),
            SqliteValue::Text(_)
        ));
    }

    #[test]
    fn test_negative_year_padding_matches_sqlite() {
        // C SQLite's date()/datetime() render a negative (proleptic BC) year with
        // the sign OUTSIDE a 4-digit zero-padded magnitude: -1 -> "-0001", not the
        // "-001" that a naive `{:04}` (sign inside the width) produces. Verified
        // against SQLite 3.53.
        assert_text(
            &DateTimeFunc
                .invoke(&[text("0000-01-01"), text("-1 second")])
                .unwrap(),
            "-0001-12-31 23:59:59",
        );
        assert_text(
            &DateFunc
                .invoke(&[text("0000-01-01"), text("-1 day")])
                .unwrap(),
            "-0001-12-31",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("0000-01-01"), text("-100 years")])
                .unwrap(),
            "-0100-01-01 00:00:00",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("0000-01-01"), text("-4000 years")])
                .unwrap(),
            "-4000-01-01 00:00:00",
        );
        // Non-negative years are unchanged (regression guard).
        assert_text(
            &DateTimeFunc.invoke(&[text("2024-03-15 14:30:00")]).unwrap(),
            "2024-03-15 14:30:00",
        );
        assert_text(
            &DateFunc.invoke(&[text("0000-01-01")]).unwrap(),
            "0000-01-01",
        );
        // strftime('%Y') keeps the sign INSIDE a 4-wide field ("-001"), matching
        // SQLite's separate strftime path — this fix must not touch it.
        assert_text(
            &StrftimeFunc
                .invoke(&[text("%Y"), text("0000-01-01"), text("-1 day")])
                .unwrap(),
            "-001",
        );
    }

    // ── RFC3339 / ISO-8601 timezone suffix parsing ────────────────────
    //
    // Regression coverage for issue #64: julianday() must accept
    // Z / ±HH:MM / ±HHMM / ±HH timezone-bearing timestamps and convert
    // them to UTC before computing the Julian day.  The expected JDN
    // values below match the C SQLite reference implementation.

    fn julianday_float(input: &str) -> f64 {
        match JuliandayFunc.invoke(&[text(input)]).unwrap() {
            SqliteValue::Float(v) => v,
            other => panic!("expected Float, got {other:?} for input {input:?}"),
        }
    }

    fn assert_jdn_close(actual: f64, expected: f64, ctx: &str) {
        // 1 µs precision (86400e6 µs / day) is well within float epsilon.
        assert!(
            (actual - expected).abs() < 1e-6,
            "JDN mismatch for {ctx}: got {actual}, expected {expected}"
        );
    }

    #[test]
    fn test_julianday_rfc3339_z_suffix() {
        // Zulu (UTC) — should match the equivalent naive form exactly.
        let naive = julianday_float("2026-04-07 16:00:00");
        assert_jdn_close(julianday_float("2026-04-07T16:00:00Z"), naive, "T...Z");
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00z"),
            naive,
            "lowercase z",
        );
    }

    #[test]
    fn test_julianday_rfc3339_zero_offset() {
        let naive = julianday_float("2026-04-07 16:00:00");
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00+00:00"),
            naive,
            "+00:00",
        );
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00-00:00"),
            naive,
            "-00:00",
        );
    }

    #[test]
    fn test_julianday_rfc3339_positive_offset() {
        // 16:00 +01:00 = 15:00 UTC → JDN is 1 hour (1/24) earlier.
        let base = julianday_float("2026-04-07 16:00:00");
        let expected = base - 1.0 / 24.0;
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00+01:00"),
            expected,
            "+01:00",
        );
    }

    #[test]
    fn test_julianday_rfc3339_negative_offset() {
        // 16:00 -05:00 = 21:00 UTC → JDN is 5 hours later.
        let base = julianday_float("2026-04-07 16:00:00");
        let expected = base + 5.0 / 24.0;
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00-05:00"),
            expected,
            "-05:00",
        );
    }

    #[test]
    fn test_julianday_rfc3339_half_hour_offset() {
        // India Standard Time is UTC+05:30.
        let base = julianday_float("2026-04-07 16:00:00");
        let expected = base - 5.5 / 24.0;
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00+05:30"),
            expected,
            "+05:30",
        );
    }

    #[test]
    fn test_julianday_compact_offsets_return_null() {
        // date.c parseTimezone takes only `±HH:MM` (hours 0..14): the compact
        // ISO-8601 forms are not SQLite time strings.
        for bad in &[
            "2026-04-07T16:00:00+0100",
            "2026-04-07T16:00:00-0530",
            "2026-04-07T16:00:00+09",
            "2026-04-07T16:00:00+15:00",
        ] {
            let result = JuliandayFunc.invoke(&[text(bad)]).unwrap();
            assert_eq!(result, SqliteValue::Null, "{bad:?}");
        }
    }

    #[test]
    fn test_time_string_grammar_matches_date_c() {
        // SQLite 3.54.1 accepts hour 24 only for midnight on the following day.
        let dtime = |value: &str| match DateTimeFunc.invoke(&[text(value)]).unwrap() {
            SqliteValue::Text(t) => Some(t.to_string()),
            _ => None,
        };
        let cases: &[(&str, Option<&str>)] = &[
            ("2024-01-01 12:00 +01:00", Some("2024-01-01 11:00:00")),
            ("2024-01-01 12:00   -01:30   ", Some("2024-01-01 13:30:00")),
            ("2024-01-01 12:00 Z", Some("2024-01-01 12:00:00")),
            ("2024-01-01 12:00+14:59", Some("2023-12-31 21:01:00")),
            ("2024-01-01  12:00", Some("2024-01-01 12:00:00")),
            ("2024-01-01 T 12:00", Some("2024-01-01 12:00:00")),
            ("2024-01-0112:00", Some("2024-01-01 12:00:00")),
            ("2024-01-01T", Some("2024-01-01 00:00:00")),
            ("2024-01-01\u{b}", Some("2024-01-01 00:00:00")),
            ("12:00 -05:30", Some("2000-01-01 17:30:00")),
            ("2024-01-01 24:00", Some("2024-01-02 00:00:00")),
            ("2024-01-31 24:00", Some("2024-02-01 00:00:00")),
            ("24:00", Some("2000-01-02 00:00:00")),
            ("24:00:00.000", Some("2000-01-02 00:00:00")),
            ("24:00:00.0001", None),
            ("24:01", None),
            ("24:00:01", None),
            ("2024-01-01 24:00+01:00", Some("2024-01-01 23:00:00")),
            ("2024-01-01 25:00", None),
            ("2024-01-01 12:00+01:0", None),
            ("2024-01-01 12:00+", None),
            ("2024-01-01 12:00ZZ", None),
            ("2024-01-01 12:00 x", None),
            ("2024-01-01 12:00:00.", None),
            ("2024-01-01Z", None),
            ("+123-01-01", None),
            ("2024-+1-01", None),
            ("2024-01-+1", None),
        ];
        for &(input, expected) in cases {
            assert_eq!(dtime(input).as_deref(), expected, "datetime({input:?})");
        }
        let with = |args: &[&str]| {
            let args: Vec<SqliteValue> = args.iter().map(|a| text(a)).collect();
            match DateTimeFunc.invoke(&args).unwrap() {
                SqliteValue::Text(t) => Some(t.to_string()),
                _ => None,
            }
        };
        assert_eq!(
            with(&["2024-02-30", "subsec"]).as_deref(),
            Some("2024-02-30 00:00:00.000")
        );
        assert_eq!(
            with(&["2024-02-30"]).as_deref(),
            Some("2024-03-01 00:00:00")
        );
    }

    #[test]
    fn test_utc_is_a_no_op_on_values_already_in_utc() {
        // date.c isUtc: an explicit `Z`/`±HH:MM` makes the value UTC already.
        for (input, expected) in [
            ("2024-06-15 12:00Z", "2024-06-15 12:00:00"),
            ("2024-06-15 12:00+00:00", "2024-06-15 12:00:00"),
            ("2024-06-15 12:00-00:00", "2024-06-15 12:00:00"),
            ("2024-06-15 12:00+02:00", "2024-06-15 10:00:00"),
            ("2024-01-01 24:00Z", "2024-01-02 00:00:00"),
        ] {
            assert_text(
                &DateTimeFunc
                    .invoke(&[text(input), text("utc"), text("UTC")])
                    .unwrap(),
                expected,
            );
        }
    }

    #[test]
    fn test_localtime_outside_1970_2037_uses_an_equivalent_year() {
        // date.c toLocaltime asks localtime_r() about year 2000 + Y%4, so the
        // offset matches that year's whatever the process timezone is.
        for (y, mapped) in [(1800, 2000), (1945, 2001), (-100, 2000), (2050, 2002)] {
            for (mo, d) in [(1, 15), (7, 1)] {
                assert_eq!(
                    utc_offset_for_utc_ijd(ijd_at(y, mo, d, 12, 0, 0)),
                    utc_offset_for_utc_ijd(ijd_at(mapped, mo, d, 12, 0, 0)),
                    "{y}-{mo:02}-{d:02}"
                );
            }
        }
    }

    #[test]
    fn test_floor_state_follows_date_c() {
        // nFloor starts from the date as written, survives the named
        // modifiers, is cleared by `NNN units`, and 'floor' leaves it pending.
        for (args, expected) in [
            (&["2023-02-30", "floor"][..], "2023-02-28"),
            (&["2024-02-30", "floor"][..], "2024-02-29"),
            (&["2023-02-30", "ceiling"][..], "2023-03-02"),
            (&["2023-02-30 12:00+01:00", "floor"][..], "2023-02-28"),
            (
                &["2024-01-31", "+1 month", "start of day", "floor"][..],
                "2024-02-29",
            ),
            (
                &["2024-01-31", "+1 month", "+01:00", "floor"][..],
                "2024-02-29",
            ),
            (
                &["2024-01-31", "+1 month", "+1 day", "floor"][..],
                "2024-03-03",
            ),
            (
                &["2024-01-31", "+1 month", "floor", "floor"][..],
                "2024-02-27",
            ),
        ] {
            let values: Vec<SqliteValue> = args.iter().map(|a| text(a)).collect();
            assert_text(&DateFunc.invoke(&values).unwrap(), expected);
        }
    }

    #[test]
    fn test_julianday_rfc3339_fractional_seconds_with_tz() {
        // Fractional seconds must play nicely with the TZ suffix split.
        let base = julianday_float("2026-04-07 16:00:00.500");
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00.500Z"),
            base,
            "fractional + Z",
        );
        assert_jdn_close(
            julianday_float("2026-04-07T16:00:00.500+01:00"),
            base - 1.0 / 24.0,
            "fractional + +01:00",
        );
    }

    #[test]
    fn test_date_and_time_rfc3339_round_trip() {
        // date()/time()/datetime() all flow through parse_timestring, so
        // they should agree with the timezone conversion above.
        assert_text(
            &DateFunc
                .invoke(&[text("2026-04-07T16:00:00+05:00")])
                .unwrap(),
            // 16:00 +05:00 = 11:00 UTC on the same date.
            "2026-04-07",
        );
        assert_text(
            &TimeFunc
                .invoke(&[text("2026-04-07T16:00:00+05:00")])
                .unwrap(),
            "11:00:00",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2026-04-07T16:00:00+05:00")])
                .unwrap(),
            "2026-04-07 11:00:00",
        );
    }

    #[test]
    fn test_julianday_rfc3339_invalid_offsets_return_null() {
        // Malformed offsets fall through and return NULL (invalid input).
        for bad in &[
            "2026-04-07T16:00:00+25:00", // hour out of range
            "2026-04-07T16:00:00+01:99", // minute out of range
            "2026-04-07T16:00:00+1",     // too short
            "2026-04-07T16:00:00+123",   // wrong width
        ] {
            let result = JuliandayFunc.invoke(&[text(bad)]).unwrap();
            assert_eq!(
                result,
                SqliteValue::Null,
                "expected NULL for malformed offset {bad:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn test_julianday_rejects_malformed_time_fields() {
        // C SQLite's computeHMS requires exactly 2 bare decimal digits
        // for each HH, MM, SS field.  Inputs with wrong digit counts,
        // leading signs, or non-digit characters must return NULL.
        for bad in &[
            "+01:00",        // leading + on hour
            "-05:30",        // leading - on hour
            "+12:30:00",     // leading + on hour (with seconds)
            "12:+30:00",     // leading + on minute
            "12:30:+45",     // leading + on seconds (integer)
            "12:30:+45.123", // leading + on seconds (fractional)
            "0:00:00",       // 1-digit hour
            "12:0:00",       // 1-digit minute
            "12:30:0",       // 1-digit second
            "123:00:00",     // 3-digit hour
            "12:345:00",     // 3-digit minute
        ] {
            let result = JuliandayFunc.invoke(&[text(bad)]).unwrap();
            assert_eq!(
                result,
                SqliteValue::Null,
                "expected NULL for signed time field {bad:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn test_unixepoch_basic() {
        let r = UnixepochFunc
            .invoke(&[text("1970-01-01 00:00:00")])
            .unwrap();
        assert_eq!(r, int(0));
    }

    #[test]
    fn test_unixepoch_known_date() {
        let r = UnixepochFunc
            .invoke(&[text("2024-01-01 00:00:00")])
            .unwrap();
        // 2024-01-01 00:00:00 UTC = 1704067200
        assert_eq!(r, int(1_704_067_200));
    }

    // ── Modifiers ─────────────────────────────────────────────────────

    #[test]
    fn test_modifier_days() {
        let r = DateFunc
            .invoke(&[text("2024-01-15"), text("+10 days")])
            .unwrap();
        assert_text(&r, "2024-01-25");
    }

    #[test]
    fn test_modifier_months() {
        // 2024-01-31 + 1 month: C SQLite lets day=31 overflow via JDN
        // arithmetic → Feb 31 wraps to Mar 2 (2024 is a leap year).
        let r = DateFunc
            .invoke(&[text("2024-01-31"), text("+1 months")])
            .unwrap();
        assert_text(&r, "2024-03-02");
    }

    #[test]
    fn test_modifier_years() {
        // 2024-02-29 + 1 year: 2025 is not a leap year, day=29 overflows
        // via JDN arithmetic → Mar 1.
        let r = DateFunc
            .invoke(&[text("2024-02-29"), text("+1 years")])
            .unwrap();
        assert_text(&r, "2025-03-01");
    }

    #[test]
    fn test_modifier_hours() {
        let r = DateTimeFunc
            .invoke(&[text("2024-01-01 23:00:00"), text("+2 hours")])
            .unwrap();
        assert_text(&r, "2024-01-02 01:00:00");
    }

    #[test]
    fn test_modifier_unsigned_is_positive_bd_t8g1e() {
        // bd-t8g1e: SQLite's date grammar makes the modifier sign optional — a
        // bare `NNN units` is positive, identical to a `+`-prefixed modifier.
        // Frank previously required a sign and returned NULL for the unsigned
        // form (probe: date('2024-01-01','30 days') -> NULL vs sqlite
        // '2024-01-31'). Oracle: sqlite3 3.46.1.
        assert_text(
            &DateFunc
                .invoke(&[text("2024-01-15"), text("10 days")])
                .unwrap(),
            "2024-01-25",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2024-01-01"), text("5 hours")])
                .unwrap(),
            "2024-01-01 05:00:00",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2024-01-01"), text("90 minutes")])
                .unwrap(),
            "2024-01-01 01:30:00",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2024-01-01"), text("86400 seconds")])
                .unwrap(),
            "2024-01-02 00:00:00",
        );
        // Month/year use exact YMD math (not the approximate day-delta) even
        // unsigned: + 2 months = 2024-03-01, + 1 year = 2025-01-01.
        assert_text(
            &DateFunc
                .invoke(&[text("2024-01-01"), text("2 months")])
                .unwrap(),
            "2024-03-01",
        );
        assert_text(
            &DateFunc
                .invoke(&[text("2024-01-01"), text("1 year")])
                .unwrap(),
            "2025-01-01",
        );
        // Fractional unsigned modifier.
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2024-01-01 12:00"), text("1.5 hours")])
                .unwrap(),
            "2024-01-01 13:30:00",
        );
        // Regression guard: named modifiers containing "month"/"year" still work
        // (they reach apply_month_year_exact, fail its numeric parse, and fall
        // through to apply_modifier unchanged).
        assert_text(
            &DateFunc
                .invoke(&[text("2024-03-15"), text("start of month")])
                .unwrap(),
            "2024-03-01",
        );
        assert_text(
            &DateFunc
                .invoke(&[text("2024-06-15"), text("start of year")])
                .unwrap(),
            "2024-01-01",
        );
        // Signed forms unchanged.
        assert_text(
            &DateFunc
                .invoke(&[text("2024-01-15"), text("-10 days")])
                .unwrap(),
            "2024-01-05",
        );
    }

    #[test]
    fn test_modifier_start_of_month() {
        let r = DateFunc
            .invoke(&[text("2024-03-15"), text("start of month")])
            .unwrap();
        assert_text(&r, "2024-03-01");
    }

    #[test]
    fn test_modifier_start_of_year() {
        let r = DateFunc
            .invoke(&[text("2024-06-15"), text("start of year")])
            .unwrap();
        assert_text(&r, "2024-01-01");
    }

    #[test]
    fn test_modifier_start_of_day() {
        let r = DateTimeFunc
            .invoke(&[text("2024-03-15 14:30:00"), text("start of day")])
            .unwrap();
        assert_text(&r, "2024-03-15 00:00:00");
    }

    #[test]
    fn test_modifier_unixepoch() {
        let r = DateTimeFunc.invoke(&[int(0), text("unixepoch")]).unwrap();
        assert_text(&r, "1970-01-01 00:00:00");
    }

    #[test]
    fn test_modifier_weekday() {
        // 2024-03-15 is Friday. `weekday 0` advances to the next Sunday.
        let r = DateFunc
            .invoke(&[text("2024-03-15"), text("weekday 0")])
            .unwrap();
        assert_text(&r, "2024-03-17");
    }

    #[test]
    fn test_modifier_auto_unixepoch() {
        let ts = int(1_710_531_045);
        let r = DateTimeFunc.invoke(&[ts.clone(), text("auto")]).unwrap();
        let expected = DateTimeFunc.invoke(&[ts, text("unixepoch")]).unwrap();
        assert_eq!(
            r, expected,
            "auto and unixepoch should agree for unix-like values"
        );
    }

    #[test]
    fn test_modifier_auto_julian_day() {
        let r = DateFunc
            .invoke(&[float(2_460_384.5), text("auto")])
            .unwrap();
        assert_text(&r, "2024-03-15");
    }

    #[test]
    fn test_modifier_localtime_utc_roundtrip() {
        // localtime→utc should roundtrip back to the original value.
        let r = DateTimeFunc
            .invoke(&[text("2024-03-15 14:30:45"), text("localtime"), text("utc")])
            .unwrap();
        assert_text(&r, "2024-03-15 14:30:45");
    }

    #[test]
    fn test_modifier_localtime_shifts_value() {
        // When system offset != 0, 'localtime' should actually shift the value.
        let offset = utc_offset_for_utc_ijd(ijd_at(2024, 3, 15, 12, 0, 0));
        if offset != 0 {
            let r = DateTimeFunc
                .invoke(&[text("2024-03-15 12:00:00"), text("localtime")])
                .unwrap();
            // The shifted value should differ from the input.
            let shifted = match &r {
                SqliteValue::Text(s) => s.clone(),
                _ => panic!("expected text"),
            };
            assert_ne!(&*shifted, "2024-03-15 12:00:00");
        }
    }

    #[test]
    fn test_modifier_auto_out_of_range_returns_null() {
        let r = DateTimeFunc.invoke(&[float(1.0e20), text("auto")]).unwrap();
        assert_eq!(r, SqliteValue::Null);
    }

    #[test]
    fn test_modifier_order_matters() {
        // 'start of month' then '+1 day' = March 2nd.
        let r1 = DateFunc
            .invoke(&[text("2024-03-15"), text("start of month"), text("+1 days")])
            .unwrap();
        assert_text(&r1, "2024-03-02");

        // '+1 day' then 'start of month' = March 1st.
        let r2 = DateFunc
            .invoke(&[text("2024-03-15"), text("+1 days"), text("start of month")])
            .unwrap();
        assert_text(&r2, "2024-03-01");
    }

    #[test]
    fn test_modifier_weekday_same_day_is_noop() {
        // 2024-03-17 is Sunday; SQLite semantics: already on target weekday, no-op.
        let r = DateFunc
            .invoke(&[text("2024-03-17"), text("weekday 0")])
            .unwrap();
        assert_text(&r, "2024-03-17");
    }

    // ── Input formats ─────────────────────────────────────────────────

    #[test]
    fn test_bare_time_defaults() {
        let r = DateFunc.invoke(&[text("12:30:00")]).unwrap();
        assert_text(&r, "2000-01-01");
    }

    #[test]
    fn test_t_separator() {
        let r = DateTimeFunc.invoke(&[text("2024-03-15T14:30:00")]).unwrap();
        assert_text(&r, "2024-03-15 14:30:00");
    }

    #[test]
    fn test_julian_day_input() {
        // 2460384.5 is 2024-03-15.
        let r = DateFunc.invoke(&[float(2_460_384.5)]).unwrap();
        assert_text(&r, "2024-03-15");
    }

    #[test]
    fn test_null_input() {
        assert_eq!(DateFunc.invoke(&[null()]).unwrap(), SqliteValue::Null);
    }

    #[test]
    fn test_invalid_input() {
        assert_eq!(
            DateFunc.invoke(&[text("not-a-date")]).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_negative_time_component_invalid() {
        let r = TimeFunc.invoke(&[text("-01:00")]).unwrap();
        assert_eq!(r, SqliteValue::Null);
    }

    // ── Leap year ─────────────────────────────────────────────────────

    #[test]
    fn test_leap_year() {
        let r = DateFunc
            .invoke(&[text("2024-02-28"), text("+1 days")])
            .unwrap();
        assert_text(&r, "2024-02-29");
    }

    #[test]
    fn test_non_leap_year() {
        let r = DateFunc
            .invoke(&[text("2023-02-28"), text("+1 days")])
            .unwrap();
        assert_text(&r, "2023-03-01");
    }

    // ── strftime ──────────────────────────────────────────────────────

    #[test]
    fn test_strftime_basic() {
        let r = StrftimeFunc
            .invoke(&[text("%Y-%m-%d"), text("2024-03-15")])
            .unwrap();
        assert_text(&r, "2024-03-15");
    }

    #[test]
    fn test_strftime_time_specifiers() {
        let r = StrftimeFunc
            .invoke(&[text("%H:%M:%S"), text("2024-03-15 14:30:45")])
            .unwrap();
        assert_text(&r, "14:30:45");
    }

    #[test]
    fn test_strftime_unix_seconds() {
        let r = StrftimeFunc
            .invoke(&[text("%s"), text("1970-01-01 00:00:00")])
            .unwrap();
        assert_text(&r, "0");
    }

    #[test]
    fn test_strftime_day_of_year() {
        let r = StrftimeFunc
            .invoke(&[text("%j"), text("2024-03-15")])
            .unwrap();
        // 2024-03-15: Jan(31) + Feb(29) + 15 = 75
        assert_text(&r, "075");
    }

    #[test]
    fn test_strftime_day_of_week() {
        // 2024-03-15 is a Friday → w=5 (0=Sunday), u=5 (1=Monday)
        let r = StrftimeFunc
            .invoke(&[text("%w"), text("2024-03-15")])
            .unwrap();
        assert_text(&r, "5");

        let r = StrftimeFunc
            .invoke(&[text("%u"), text("2024-03-15")])
            .unwrap();
        assert_text(&r, "5");
    }

    #[test]
    fn test_strftime_12hour() {
        let r = StrftimeFunc
            .invoke(&[text("%I %p"), text("2024-03-15 14:30:00")])
            .unwrap();
        assert_text(&r, "02 PM");

        let r = StrftimeFunc
            .invoke(&[text("%I %P"), text("2024-03-15 09:30:00")])
            .unwrap();
        assert_text(&r, "09 am");
    }

    #[test]
    fn test_strftime_all_specifiers_presence() {
        let fmt = "%d|%e|%f|%H|%I|%j|%J|%k|%l|%m|%M|%p|%P|%R|%s|%S|%T|%u|%w|%W|%G|%g|%V|%Y|%%";
        let r = StrftimeFunc
            .invoke(&[text(fmt), text("2024-03-15 14:30:45.123")])
            .unwrap();

        let s = match r {
            SqliteValue::Text(v) => v,
            other => panic!("expected Text, got {other:?}"),
        };
        let parts: Vec<&str> = s.split('|').collect();
        assert_eq!(parts.len(), 25, "unexpected specifier output: {s}");
        assert_eq!(parts[0], "15"); // %d
        assert_eq!(parts[1], "15"); // %e
        assert_eq!(parts[2], "45.123"); // %f
        assert_eq!(parts[3], "14"); // %H
        assert_eq!(parts[4], "02"); // %I
        assert_eq!(parts[5], "075"); // %j
        assert!(
            parts[6].parse::<f64>().is_ok(),
            "expected numeric %J output, got {}",
            parts[6]
        );
        assert_eq!(parts[7], "14"); // %k
        assert_eq!(parts[8], " 2"); // %l
        assert_eq!(parts[9], "03"); // %m
        assert_eq!(parts[10], "30"); // %M
        assert_eq!(parts[11], "PM"); // %p
        assert_eq!(parts[12], "pm"); // %P
        assert_eq!(parts[13], "14:30"); // %R
        assert!(
            parts[14].parse::<i64>().is_ok(),
            "expected numeric %s output, got {}",
            parts[14]
        );
        assert_eq!(parts[15], "45"); // %S
        assert_eq!(parts[16], "14:30:45"); // %T
        assert_eq!(parts[17], "5"); // %u
        assert_eq!(parts[18], "5"); // %w
        assert_eq!(parts[19], "11"); // %W
        assert_eq!(parts[20], "2024"); // %G
        assert_eq!(parts[21], "24"); // %g
        assert_eq!(parts[22], "11"); // %V
        assert_eq!(parts[23], "2024"); // %Y
        assert_eq!(parts[24], "%"); // %%
    }

    #[test]
    fn test_strftime_null() {
        assert_eq!(
            StrftimeFunc.invoke(&[null(), text("2024-01-01")]).unwrap(),
            SqliteValue::Null
        );
        assert_eq!(
            StrftimeFunc.invoke(&[text("%Y"), null()]).unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_strftime_timestamp_rows() {
        use std::hint::black_box;
        use std::time::Instant;

        const ROWS: usize = 200_000;
        const REPEATS: usize = 5;
        const FORMAT: &str = "%Y-%m-%d %H:%M:%S";
        const INPUT: &str = "2024-03-15 14:30:45";

        let func = StrftimeFunc;
        let fmt = text(FORMAT);
        let input = text(INPUT);
        let mut best_ns = u128::MAX;
        let mut output_len = 0usize;

        for _ in 0..REPEATS {
            let started = Instant::now();
            for _ in 0..ROWS {
                let result = black_box(
                    func.invoke(black_box(&[fmt.clone(), input.clone()]))
                        .expect("strftime benchmark invocation must succeed"),
                );
                output_len = match result {
                    SqliteValue::Text(text) => text.len(),
                    SqliteValue::Null
                    | SqliteValue::Integer(_)
                    | SqliteValue::Float(_)
                    | SqliteValue::Blob(_) => 0,
                };
            }
            let elapsed_ns = started.elapsed().as_nanos();
            if elapsed_ns < best_ns {
                best_ns = elapsed_ns;
            }
        }

        println!(
            "strftime_timestamp_rows rows={ROWS} repeats={REPEATS} best_ns={best_ns} output_len={output_len}"
        );
    }

    // ── timediff ──────────────────────────────────────────────────────

    #[test]
    fn test_timediff_basic() {
        let r = TimediffFunc
            .invoke(&[text("2024-03-15"), text("2024-03-10")])
            .unwrap();
        assert_text(&r, "+0000-00-05 00:00:00.000");
    }

    #[test]
    fn test_timediff_negative() {
        let r = TimediffFunc
            .invoke(&[text("2024-03-10"), text("2024-03-15")])
            .unwrap();
        assert_text(&r, "-0000-00-05 00:00:00.000");
    }

    #[test]
    fn test_timediff_year_boundary() {
        let r = TimediffFunc
            .invoke(&[text("2024-01-01 01:00:00"), text("2023-12-31 23:00:00")])
            .unwrap();
        assert_text(&r, "+0000-00-00 02:00:00.000");
    }

    #[test]
    fn test_timediff_steps_months_like_stock_bd_2ewv4() {
        // timediff(A, B) from SQLite 3.54.1.
        let cases = [
            ("2024-03-01", "2024-01-31", "+0000-00-30 00:00:00.000"),
            ("2024-01-31", "2024-03-01", "-0000-01-01 00:00:00.000"),
            ("2024-02-29", "2025-02-28", "-0000-11-28 00:00:00.000"),
            (
                "9999-12-31 23:59:59.999",
                "-4713-11-24 12:00:00",
                "+14712-01-07 11:59:59.999",
            ),
            (
                "-4713-11-24 12:00:00",
                "9999-12-31 23:59:59.999",
                "-14712-01-07 11:59:59.999",
            ),
            // Cases the field-by-field subtraction already got right.
            ("2024-03-31", "2024-02-29", "+0000-01-02 00:00:00.000"),
            ("2024-02-29", "2024-03-31", "-0000-01-02 00:00:00.000"),
            ("2025-02-28", "2024-02-29", "+0000-11-30 00:00:00.000"),
            ("2024-03-31", "2023-04-30", "+0000-11-01 00:00:00.000"),
            ("2024-05-31", "2024-04-30 23:00", "+0000-01-00 01:00:00.000"),
            (
                "2024-07-31 01:00",
                "2024-06-30 02:00",
                "+0000-01-00 23:00:00.000",
            ),
            (
                "2024-01-01 00:00:00",
                "2023-12-31 23:59:59.999",
                "+0000-00-00 00:00:00.001",
            ),
            (
                "2023-12-31 23:59:59.999",
                "2024-01-01 00:00:00",
                "-0000-00-00 00:00:00.001",
            ),
            // February 31 is March 3, on either side.
            ("2023-03-05", "2023-02-31", "+0000-00-02 00:00:00.000"),
            ("2023-02-31", "2023-03-05", "-0000-00-02 00:00:00.000"),
            ("2023-02-31", "2023-02-01", "+0000-01-02 00:00:00.000"),
            ("2024-02-30", "2024-01-01", "+0000-02-00 00:00:00.000"),
            ("2024-01-01", "2024-02-30", "-0000-02-00 00:00:00.000"),
            ("2024-02-29", "2023-02-29", "+0000-11-28 00:00:00.000"),
            // A timezone offset normalizes the fields first.
            (
                "2024-01-01 10:00+05:30",
                "2024-01-01 00:00Z",
                "+0000-00-00 04:30:00.000",
            ),
            ("12:00", "11:59:30.5", "+0000-00-00 00:00:29.500"),
        ];
        for (a, b, expected) in cases {
            let r = TimediffFunc.invoke(&[text(a), text(b)]).unwrap();
            assert_eq!(r, text(expected), "timediff('{a}', '{b}')");
        }
        let r = TimediffFunc
            .invoke(&[
                SqliteValue::Float(2_460_000.5),
                SqliteValue::Float(2_459_000.25),
            ])
            .unwrap();
        assert_eq!(r, text("+0002-08-25 06:00:00.000"), "Julian day numbers");
        // An invalid time value stays NULL.
        let r = TimediffFunc
            .invoke(&[text("2000-03-01"), text("1999-12-31 23:59:60")])
            .unwrap();
        assert_eq!(r, SqliteValue::Null);
    }

    #[test]
    fn test_strftime_trailing_percent_is_null_bd_2ewv4() {
        // SQLite 3.54.1: a '%' that ends the format makes the result NULL,
        // while '%%' is a literal percent sign at the end too.
        for fmt in ["%", "a%", "%Y%"] {
            let r = StrftimeFunc
                .invoke(&[text(fmt), text("2024-01-01")])
                .unwrap();
            assert_eq!(r, SqliteValue::Null, "strftime('{fmt}')");
        }
        for (fmt, expected) in [("a%%", "a%"), ("%Y%%", "2024%"), ("", "")] {
            let r = StrftimeFunc
                .invoke(&[text(fmt), text("2024-01-01")])
                .unwrap();
            assert_eq!(r, text(expected), "strftime('{fmt}')");
        }
    }

    // ── Subsec modifier ───────────────────────────────────────────────

    #[test]
    fn test_modifier_subsec() {
        assert_text(
            &TimeFunc
                .invoke(&[text("2024-01-01 12:00:00"), text("subsec")])
                .unwrap(),
            "12:00:00.000",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("2024-01-01 12:00:00"), text("subsecond")])
                .unwrap(),
            "2024-01-01 12:00:00.000",
        );
        assert_text(
            &TimeFunc
                .invoke(&[text("2024-01-01 12:00:00.123"), text("subsec")])
                .unwrap(),
            "12:00:00.123",
        );
    }

    #[test]
    fn test_subsec_unix_seconds_and_integer_flooring() {
        assert_text(
            &StrftimeFunc
                .invoke(&[text("%s"), text("1970-01-01 00:00:00.125"), text("subsec")])
                .unwrap(),
            "0.125",
        );
        assert_eq!(
            UnixepochFunc
                .invoke(&[text("1970-01-01 00:00:00.125"), text("subsec")])
                .unwrap(),
            float(0.125)
        );

        for input in ["1970-01-01 00:00:00.500", "1970-01-01 00:00:00.999"] {
            assert_eq!(UnixepochFunc.invoke(&[text(input)]).unwrap(), int(0));
            assert_text(
                &StrftimeFunc.invoke(&[text("%s"), text(input)]).unwrap(),
                "0",
            );
        }
        assert_eq!(
            UnixepochFunc
                .invoke(&[text("1969-12-31 23:59:59.999")])
                .unwrap(),
            int(-1)
        );
        assert_text(
            &StrftimeFunc
                .invoke(&[text("%s"), text("1969-12-31 23:59:59.999")])
                .unwrap(),
            "-1",
        );
    }

    #[test]
    fn test_last_representable_millisecond_is_valid() {
        // date.c validJulianDay admits iJD up to 9999-12-31 23:59:59.999.
        assert_text(
            &DateTimeFunc
                .invoke(&[text("9999-12-31 23:59:59.999"), text("subsec")])
                .unwrap(),
            "9999-12-31 23:59:59.999",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[
                    text("9999-12-31 23:59:59"),
                    text("+0.999 seconds"),
                    text("subsec"),
                ])
                .unwrap(),
            "9999-12-31 23:59:59.999",
        );
        assert_eq!(
            DateTimeFunc
                .invoke(&[text("9999-12-31 23:59:59"), text("+1.0 seconds")])
                .unwrap(),
            SqliteValue::Null
        );
    }

    #[test]
    fn test_subsec_fraction_truncates_at_999() {
        // SQLite 3.53 parseHhMmSs truncates fractional seconds past .999
        // (forum post 766a2c9231), so these never round up to second 60.
        assert_text(
            &TimeFunc
                .invoke(&[text("12:34:59.9995"), text("subsec")])
                .unwrap(),
            "12:34:59.999",
        );
        assert_text(
            &DateTimeFunc
                .invoke(&[text("1970-01-01 23:59:59.9995"), text("subsec")])
                .unwrap(),
            "1970-01-01 23:59:59.999",
        );
        assert_text(
            &StrftimeFunc
                .invoke(&[
                    text("%H:%M:%f|%s"),
                    text("1970-01-01 23:59:59.9995"),
                    text("subsec"),
                ])
                .unwrap(),
            "23:59:59.999|86399.999",
        );
    }

    // ── Registration ──────────────────────────────────────────────────

    #[test]
    fn test_register_datetime_builtins_all_present() {
        let mut reg = FunctionRegistry::new();
        register_datetime_builtins(&mut reg);

        let expected = [
            "date",
            "time",
            "datetime",
            "julianday",
            "unixepoch",
            "strftime",
            "timediff",
        ];

        for name in expected {
            assert!(
                reg.find_scalar(name, 1).is_some() || reg.find_scalar(name, 2).is_some(),
                "datetime function '{name}' not registered"
            );
        }
    }

    #[test]
    fn test_public_datetime_function_metadata_fails_closed_for_direct_registration() {
        assert!(!DateFunc.is_deterministic());
        assert!(!TimeFunc.is_deterministic());
        assert!(!DateTimeFunc.is_deterministic());
        assert!(!JuliandayFunc.is_deterministic());
        assert!(!UnixepochFunc.is_deterministic());
        assert!(!StrftimeFunc.is_deterministic());
        assert!(!TimediffFunc.is_deterministic());

        let mut registry = FunctionRegistry::new();
        registry.register_scalar(DateFunc);
        registry.register_scalar(TimeFunc);
        registry.register_scalar(DateTimeFunc);
        registry.register_scalar(JuliandayFunc);
        registry.register_scalar(UnixepochFunc);
        registry.register_scalar(StrftimeFunc);
        registry.register_scalar(TimediffFunc);
        for (name, num_args) in [
            ("date", 0),
            ("time", 0),
            ("datetime", 0),
            ("julianday", 0),
            ("unixepoch", 0),
            ("strftime", 1),
            ("timediff", 2),
        ] {
            assert_eq!(
                registry.scalar_schema_safety(name, num_args),
                Some(crate::ScalarSchemaSafety::Never),
                "generic registration of {name}/{num_args} must fail closed"
            );
        }
    }

    // ── JDN roundtrip ─────────────────────────────────────────────────

    #[test]
    fn test_modifier_year_overflow() {
        // "+9223372036854775807 years" causes i64 overflow in year calculation.
        // Should return NULL, not panic.
        let huge = i64::MAX;
        let modifier = format!("+{huge} years");
        let r = DateFunc.invoke(&[text("2000-01-01"), text(&modifier)]);
        // The implementation should catch overflow and return Ok(Null), or at least not panic.
        // If it panics, the test harness catches it (but we want to prevent panics).
        assert_eq!(r.unwrap(), SqliteValue::Null);
    }

    #[test]
    fn test_jdn_roundtrip() {
        // Test that ymd → iJD → ymd roundtrips correctly.
        let dates = [
            (2024, 3, 15),
            (2000, 1, 1),
            (1970, 1, 1),
            (2024, 2, 29),
            (1900, 1, 1),
            (2099, 12, 31),
            (-4713, 11, 24),
            (9999, 12, 31),
        ];
        for (y, m, d) in dates {
            let ijd = ymd_to_ijd(y, m, d).expect("supported year");
            assert_eq!(
                (y, m, d),
                ijd_to_ymd(ijd),
                "roundtrip failed for {y}-{m}-{d} (iJD={ijd})"
            );
        }
        // -4713-11-24 12:00 is Julian day 0, and the last valid instant is
        // 9999-12-31 23:59:59.999.
        assert_eq!(ijd_at(-4713, 11, 24, 12, 0, 0), 0);
        assert_eq!(ijd_at(9999, 12, 31, 23, 59, 59) + 999, MAX_VALID_IJD);
        // Negative: computeJD rejects a year outside -4713..=9999.
        assert_eq!(ymd_to_ijd(-4714, 12, 31), None);
        assert_eq!(ymd_to_ijd(10000, 1, 1), None);
    }

    #[test]
    fn test_unix_epoch_roundtrip() {
        let epoch = ymd_to_ijd(1970, 1, 1).expect("supported year");
        assert_eq!(epoch, UNIX_EPOCH_IJD);
        assert_eq!(ijd_to_unix(epoch), 0, "Unix epoch should be 0");
        assert_eq!(unix_seconds_to_ijd(0.0), Some(UNIX_EPOCH_IJD));
        // One millisecond before the epoch belongs to Unix second -1.
        assert_eq!(ijd_to_unix(epoch - 1), -1);
        assert_eq!(ijd_to_unix_subsec(epoch - 1), -0.001);
    }

    #[test]
    fn test_hour_24_start_of_uses_next_calendar_day() {
        let cases = [
            (&["2024-01-31 24:00", "start of day"][..], "2024-02-01"),
            (&["2024-01-31 24:00", "start of month"][..], "2024-02-01"),
            (&["2024-01-31 24:00", "start of year"][..], "2024-01-01"),
            (&["2024-12-31 24:00", "start of day"][..], "2025-01-01"),
            (&["2024-12-31 24:00", "start of month"][..], "2025-01-01"),
            (&["2024-12-31 24:00", "start of year"][..], "2025-01-01"),
            (
                &["2024-01-31 24:00", "subsec", "start of month"][..],
                "2024-02-01",
            ),
            (
                &["2024-01-31 24:00Z", "utc", "start of month"][..],
                "2024-02-01",
            ),
            (
                &["2024-01-31 24:00", "+0 days", "start of day"][..],
                "2024-02-01",
            ),
            (
                &["2024-01-31 24:00", "+0 days", "start of month"][..],
                "2024-02-01",
            ),
            (
                &["2024-01-31 24:00", "+1 days", "start of day"][..],
                "2024-02-02",
            ),
            (
                &["2024-01-31 24:00", "+1 days", "start of month"][..],
                "2024-02-01",
            ),
            (
                &["2024-12-31 24:00", "+0 days", "start of year"][..],
                "2025-01-01",
            ),
            (
                &["2024-12-31 24:00", "+1 days", "start of year"][..],
                "2025-01-01",
            ),
        ];

        for (raw_args, expected) in cases {
            let args: Vec<SqliteValue> = raw_args.iter().copied().map(text).collect();
            let got = DateFunc.invoke(&args).expect("date() should succeed");
            assert_eq!(got, text(expected), "failed for args={raw_args:?}");
        }
    }

    /// SQLite 3.54 'weekday -N' and 'end of ...' modifiers. Every expectation
    /// was run on the bundled SQLite 3.54.1 (2026-11-11). 2026-11-11 is a
    /// Wednesday.
    #[test]
    fn test_sqlite_354_weekday_back_and_end_of_modifiers() {
        let run = |func: &dyn ScalarFunction, raw_args: &[&str]| -> SqliteValue {
            let args: Vec<SqliteValue> = raw_args.iter().copied().map(text).collect();
            func.invoke(&args).expect("date function should not error")
        };
        // Backwards to the previous weekday N; a no-op when already on it.
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday -1"]),
            text("2026-11-09")
        );
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday -3"]),
            text("2026-11-11")
        );
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday -0"]),
            text("2026-11-08")
        );
        // Forward is unchanged, and |N| > 6 is invalid in either direction.
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday 1"]),
            text("2026-11-16")
        );
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday -7"]),
            SqliteValue::Null
        );
        assert_eq!(
            run(&DateFunc, &["2026-11-11", "weekday 7"]),
            SqliteValue::Null
        );

        // The last millisecond of the day, month or year.
        let f = "%Y-%m-%d %H:%M:%f";
        assert_eq!(
            run(&StrftimeFunc, &[f, "2026-02-10", "end of month"]),
            text("2026-02-28 23:59:59.999")
        );
        assert_eq!(
            run(&StrftimeFunc, &[f, "2024-02-10 05:06:07", "end of month"]),
            text("2024-02-29 23:59:59.999")
        );
        assert_eq!(
            run(
                &StrftimeFunc,
                &["%H:%M:%f", "2026-11-11 10:00:00", "end of day"]
            ),
            text("23:59:59.999")
        );
        assert_eq!(
            run(&DateTimeFunc, &["2026-12-05", "end of month"]),
            text("2026-12-31 23:59:59")
        );
        assert_eq!(
            run(&DateTimeFunc, &["2026-11-11 10:00:00", "end of year"]),
            text("2026-12-31 23:59:59")
        );
        // Later modifiers start from the new instant.
        assert_eq!(
            run(&DateTimeFunc, &["2026-01-31", "end of month", "+1 day"]),
            text("2026-02-01 23:59:59")
        );
        assert_eq!(
            run(
                &DateTimeFunc,
                &["2026-03-15", "end of month", "start of day"]
            ),
            text("2026-03-31 00:00:00")
        );
        // Only day, month and year are units.
        assert_eq!(
            run(&DateTimeFunc, &["2026-11-11", "end of week"]),
            SqliteValue::Null
        );
    }

    /// Times are integer milliseconds (date.c `iJD`): every input, modifier
    /// and output rounds to a whole millisecond the way SQLite does, and the
    /// modifier grammar and range limits are date.c's. Every expectation was
    /// captured from SQLite 3.54.1 (bd-datetime-ms-quantization-6f6ca).
    #[test]
    fn test_millisecond_time_model_matches_sqlite_354() {
        let call = |func: &dyn ScalarFunction, args: &[SqliteValue]| -> SqliteValue {
            func.invoke(args).expect("date function should not error")
        };
        let run = |func: &dyn ScalarFunction, raw_args: &[&str]| -> SqliteValue {
            let args: Vec<SqliteValue> = raw_args.iter().copied().map(text).collect();
            call(func, &args)
        };
        // The real SQLite printed, parsed back (17 significant digits name
        // exactly one double).
        let real = |printed: &str| SqliteValue::Float(printed.parse().expect("printed real"));

        // A raw Julian day and a text time are both rounded to a millisecond.
        assert_eq!(
            run(&JuliandayFunc, &["2024-01-01 00:00:00.0001"]),
            real("2460310.5")
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(2_460_000.123_456_789)]),
            real("2460000.1234567938")
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(5_373_484.499_999_9)]),
            real("5373484.4999998957")
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(5_373_484.499_999_5), text("auto")]),
            real("5373484.4999995027")
        );
        assert_eq!(
            run(&JuliandayFunc, &["2024-01-01", "-0.0000001 days"]),
            real("2460310.4999998957")
        );
        assert_eq!(
            call(
                &JuliandayFunc,
                &[float(1_700_000_000.000_5), text("unixepoch")]
            ),
            real("2460263.4259259375")
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(100.000_000_005_8), text("auto")]),
            real("100.00000001157407")
        );
        // Each modifier rounds half away from zero on its own.
        assert_eq!(
            run(
                &DateTimeFunc,
                &["2024-01-01 00:00:00", "+0.0005 seconds", "subsec"]
            ),
            text("2024-01-01 00:00:00.001")
        );
        assert_eq!(
            run(&DateTimeFunc, &["2024-01-01", "-0.0005 seconds", "subsec"]),
            text("2023-12-31 23:59:59.999")
        );
        assert_eq!(
            run(
                &DateTimeFunc,
                &["2024-01-01", "+0.0004 seconds", "+0.0004 seconds", "subsec"]
            ),
            text("2024-01-01 00:00:00.000")
        );
        assert_eq!(
            run(&TimeFunc, &["12:00", "+0.0006 seconds", "subsec"]),
            text("12:00:00.001")
        );
        // Output is computed from the rounded instant.
        assert_eq!(
            run(
                &StrftimeFunc,
                &["%J %s %f", "2024-01-01 12:00:00.0004", "subsec"]
            ),
            text("2460311 1704110400.000 00.000")
        );
        for args in [
            &["2024-01-01 00:00:00.0005", "subsec"][..],
            &["2024-01-01 00:00:00.0005", "+0 seconds", "subsec"][..],
        ] {
            assert_eq!(
                run(&DateTimeFunc, args),
                text("2024-01-01 00:00:00.001"),
                "{args:?}"
            );
        }
        assert_eq!(
            run(&UnixepochFunc, &["2024-01-01 00:00:00.0005", "subsec"]),
            real("1704067200.001")
        );
        assert_eq!(
            run(&TimediffFunc, &["2024-01-01 00:00:00.0006", "2024-01-01"]),
            text("+0000-00-00 00:00:00.001")
        );
        assert_eq!(
            call(
                &TimediffFunc,
                &[float(5_373_484.499_999_9), float(5_373_484.499_999_8)]
            ),
            text("+0000-00-00 00:00:00.008")
        );
        // Control: whole milliseconds pass through unchanged.
        assert_eq!(
            run(&DateTimeFunc, &["2024-01-01 12:34:56.789", "subsec"]),
            text("2024-01-01 12:34:56.789")
        );
        assert_eq!(
            run(&JuliandayFunc, &["2000-01-01 12:00"]),
            real("2451545.0")
        );

        // 'auto' keeps a value that is already a time or a Julian day; only
        // the first modifier may reinterpret a raw number.
        assert_eq!(
            run(&DateTimeFunc, &["2024-01-01", "auto"]),
            text("2024-01-01 00:00:00")
        );
        assert_eq!(
            run(&DateTimeFunc, &["2023-02-31", "auto"]),
            text("2023-02-31 00:00:00")
        );
        assert_eq!(
            call(&DateTimeFunc, &[int(-1), text("auto")]),
            text("1969-12-31 23:59:59")
        );
        assert_eq!(
            call(&DateTimeFunc, &[float(5_373_484.5), text("auto")]),
            text("1970-03-04 04:38:04")
        );
        assert_eq!(
            call(
                &DateTimeFunc,
                &[float(2_460_000.5), text("auto"), text("auto")]
            ),
            SqliteValue::Null
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(2_460_000.5), text("julianday")]),
            real("2460000.5")
        );
        assert_eq!(
            call(&JuliandayFunc, &[float(5_373_484.5), text("julianday")]),
            SqliteValue::Null
        );
        assert_eq!(
            run(&JuliandayFunc, &["2024-01-01", "julianday"]),
            SqliteValue::Null
        );
        // 'unixepoch' range is exact.
        assert_eq!(
            call(
                &DateTimeFunc,
                &[
                    float(253_402_300_799.999_4),
                    text("unixepoch"),
                    text("subsec")
                ]
            ),
            text("9999-12-31 23:59:59.999")
        );
        assert_eq!(
            call(
                &DateTimeFunc,
                &[int(253_402_300_800), text("unixepoch"), text("-1 second")]
            ),
            SqliteValue::Null
        );
        assert_eq!(
            call(
                &DateTimeFunc,
                &[
                    float(-210_866_760_000.5),
                    text("unixepoch"),
                    text("+1 second")
                ]
            ),
            SqliteValue::Null
        );

        // 'NNN units': one or more spaces (or tabs) before the unit, one
        // trailing 's', nothing after it, a sign or digit first.
        for (modifier, expected) in [
            ("+1  days", Some("2024-01-04 00:00:00")),
            ("+1\tdays", Some("2024-01-04 00:00:00")),
            ("+1 DAYS", Some("2024-01-04 00:00:00")),
            ("+.5 days", Some("2024-01-03 12:00:00")),
            ("5. days", Some("2024-01-08 00:00:00")),
            ("+1e1 days", Some("2024-01-13 00:00:00")),
            ("+1 dayss", None),
            ("+1 secondss", None),
            ("+1 s", None),
            ("+ 1 days", None),
            (".5 days", None),
            ("+1 days ", None),
            (" +1 days", None),
            ("+0x10 days", None),
            ("+1e days", None),
            ("+inf days", None),
        ] {
            assert_eq!(
                run(&DateTimeFunc, &["2024-01-03", modifier]),
                expected.map_or(SqliteValue::Null, text),
                "{modifier:?}"
            );
        }
        // Unit magnitudes are bounded (exclusive), and an intermediate
        // instant out of range fails even when a later modifier would undo it.
        for (args, expected) in [
            (
                &["2000-01-01", "+5373484 days", "-5373484 days"][..],
                Some("2000-01-01 00:00:00"),
            ),
            (&["2000-01-01", "+5373485 days", "-5373485 days"][..], None),
            (
                &["2000-01-01", "+176546 months", "-176546 months"][..],
                None,
            ),
            (&["2000-01-01", "+14712 years", "-14712 years"][..], None),
            (
                &["2000-01-01", "+4000000 days", "-4000000 days"][..],
                Some("2000-01-01 00:00:00"),
            ),
            (
                &[
                    "2000-01-01",
                    "+4000000 days",
                    "start of year",
                    "-4000000 days",
                ][..],
                None,
            ),
            (
                &["2000-01-01", "+4000000 days", "weekday 1", "-4000000 days"][..],
                None,
            ),
            (
                &["2000-01-01", "+4000000 days", "+1 month", "-4000000 days"][..],
                None,
            ),
            (&["9999-12-15", "end of month"][..], None),
            (
                &["9999-11-15", "end of month"][..],
                Some("9999-11-30 23:59:59"),
            ),
        ] {
            assert_eq!(
                run(&DateTimeFunc, args),
                expected.map_or(SqliteValue::Null, text),
                "{args:?}"
            );
        }

        // 'weekday N': N is any spelling of an integer in -6..=6, and any '-'
        // means backwards.
        for (modifier, expected) in [
            ("weekday 1.0", Some("2024-01-08 00:00:00")),
            ("weekday 1 ", Some("2024-01-08 00:00:00")),
            ("weekday 1e-0", Some("2024-01-01 00:00:00")),
            ("weekday 1.5", None),
            ("weekday1", None),
        ] {
            assert_eq!(
                run(&DateTimeFunc, &["2024-01-03", modifier]),
                expected.map_or(SqliteValue::Null, text),
                "{modifier:?}"
            );
        }

        // '±HH:MM' takes a time zone and trailing spaces; '±YYYY-MM-DD' takes
        // one whitespace character before its time.
        for (modifier, expected) in [
            ("+01:00 ", "2000-01-01 01:00:00"),
            ("+01:00+05:00", "2000-01-01 20:00:00"),
            ("+0001-00-00\t01:00", "2001-01-01 01:00:00"),
        ] {
            assert_eq!(
                run(&DateTimeFunc, &["2000-01-01", modifier]),
                text(expected),
                "{modifier:?}"
            );
        }

        // Month and year arithmetic starts from the date as written.
        for (args, expected) in [
            (&["2023-02-31", "+1 month"][..], "2023-03-31 00:00:00"),
            (&["2023-02-31", "+0000-01-00"][..], "2023-03-31 00:00:00"),
            (&["2023-02-31", "+1 year"][..], "2024-03-02 00:00:00"),
            (&["2023-02-31", "+1.5 months"][..], "2023-04-15 00:00:00"),
            (&["-4713-01-01", "+1 year"][..], "-4712-01-01 00:00:00"),
            (&["10:00-03:00", "+1 month"][..], "2000-02-01 13:00:00"),
            (&["24:00", "+0000-01-00"][..], "2000-02-02 00:00:00"),
        ] {
            assert_eq!(run(&DateTimeFunc, args), text(expected), "{args:?}");
        }
    }

    /// A bare-number time string is read as `sqlite3AtoF` reads it, so a `\v`
    /// around it is whitespace like the other C spaces; text that is not
    /// wholly a number is still no Julian day. Captured from SQLite 3.46.1 and
    /// 3.54.1, which agree.
    #[test]
    fn test_numeric_time_string_skips_c_whitespace_like_sqlite() {
        for input in [
            "\u{b}2460311.5",
            "2460311.5\u{b}",
            "\u{b}\u{c} 2460311.5 \r",
        ] {
            assert_eq!(julianday_float(input), 2_460_311.5, "{input:?}");
        }
        for input in ["x2460311.5", "2460311.5x", ".", "1e5000"] {
            assert_eq!(
                JuliandayFunc.invoke(&[text(input)]).unwrap(),
                SqliteValue::Null,
                "{input:?}"
            );
        }
    }

    /// `%f` is date.c's `%06.3f`: seconds rounded as SQLite's printf rounds
    /// them, an exact binary tie (5.0625) away from zero where Rust's
    /// `{:06.3}` rounds it to even (05.062). Values beside a tie round to the
    /// nearer side: 5.0635 is stored a hair above its tie, 5.0005 and 1.1235 a
    /// hair below, so rounding every written `5` up would get those two wrong.
    /// Captured from SQLite 3.46.1 and 3.54.1, which agree.
    #[test]
    fn test_strftime_fractional_seconds_round_like_sqlite_printf() {
        for (time, expected) in [
            ("2024-01-01 00:00:05.0625", "05.063"),
            ("2024-01-01 00:00:05.0635", "05.064"),
            ("2024-01-01 00:00:05.0005", "05.000"),
            ("2024-01-01 00:00:01.1235", "01.123"),
            ("2024-01-01 00:00:15.5", "15.500"),
            ("00:00:59.9995", "59.999"),
        ] {
            assert_eq!(
                StrftimeFunc.invoke(&[text("%f"), text(time)]).unwrap(),
                text(expected),
                "{time}"
            );
        }
        assert_eq!(
            StrftimeFunc
                .invoke(&[text("%H:%M:%f"), text("12:00:01.1235")])
                .unwrap(),
            text("12:00:01.123")
        );
    }
}
