//! Differential sqllogictest runner (bd-tbnnt).
//!
//! Every record of every corpus file runs on fsqlite and on stock SQLite (the
//! bundled rusqlite build) in the same process, and each query's answer is
//! compared value for value. Stock is also checked against the answers the
//! corpus recorded, which tests this runner's own formatting.
//!
//! One command over a corpus directory:
//!
//! ```text
//! slt_differential_runner --corpus <dir> --out <dir> [--jobs N]
//!     [--timeout-secs S] [--filter SUBSTRING] [--limit N] [--label TEXT]
//!     [--child-memory-mb M] [--record-timeout-secs R]
//! ```
//!
//! Each file runs in a child process of this binary (`--one-file <path>`), so
//! a hang or an abort costs only that file. A watchdog thread in the child
//! stops it once it holds more than M MiB (default 4096) or spends more than
//! R seconds (default 60) on one record, and names that record. Output in
//! `<out>`:
//! - `files.jsonl`: one summary per file;
//! - `divergences.jsonl`: each divergent record, at most 200 per file;
//! - `summary.md`: totals, a table per corpus directory, and fsqlite's error
//!   messages clustered over every record.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fsqlite::blocking as fsq;
use fsqlite_harness::oracle::{SltEntry, SltKind, parse_slt};
use serde::{Deserialize, Serialize};

const DIVERGENCES_PER_FILE: usize = 200;
const SHOWN_VALUES: usize = 24;

#[derive(Debug, Clone)]
enum Cell {
    Null,
    Integer(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

type Outcome = Result<Vec<Vec<Cell>>, String>;

macro_rules! define_engine_run {
    ($run:ident, $engine:ident) => {
        /// Prepare `sql`, step it to completion and collect every row.
        fn $run(conn: &$engine::Connection, sql: &str) -> Outcome {
            let mut stmt = conn.prepare(sql).map_err(|error| error.to_string())?;
            let columns = stmt.column_count();
            let mut rows = stmt.raw_query();
            let mut out = Vec::new();
            while let Some(row) = rows.next().map_err(|error| error.to_string())? {
                let mut cells = Vec::with_capacity(columns);
                for index in 0..columns {
                    let value = row.get_ref(index).map_err(|error| error.to_string())?;
                    cells.push(match value {
                        $engine::types::ValueRef::Null => Cell::Null,
                        $engine::types::ValueRef::Integer(v) => Cell::Integer(v),
                        $engine::types::ValueRef::Real(v) => Cell::Real(v),
                        $engine::types::ValueRef::Text(v) => Cell::Text(v.to_vec()),
                        $engine::types::ValueRef::Blob(v) => Cell::Blob(v.to_vec()),
                    });
                }
                out.push(cells);
            }
            Ok(out)
        }
    };
}

define_engine_run!(run_stock, rusqlite);
define_engine_run!(run_fsqlite, fsq);

// ---------------------------------------------------------------------------
// sqllogictest value formatting (the reference runner's sqliteQuery rules)
// ---------------------------------------------------------------------------

/// The integer prefix of a text value, as `sqlite3_column_int64` reads it.
fn text_prefix_i64(bytes: &[u8]) -> i64 {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim_start();
    let (negative, digits) = match text.as_bytes().first() {
        Some(b'-') => (true, &text[1..]),
        Some(b'+') => (false, &text[1..]),
        _ => (false, text),
    };
    let mut value: i128 = 0;
    for byte in digits.bytes().take_while(u8::is_ascii_digit) {
        value = (value * 10 + i128::from(byte - b'0')).min(i128::from(i64::MAX) + 1);
    }
    let value = if negative { -value } else { value };
    value.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

/// The real prefix of a text value, as `sqlite3_column_double` reads it.
fn text_prefix_f64(bytes: &[u8]) -> f64 {
    let text = String::from_utf8_lossy(bytes);
    let text = text.trim_start();
    let limit = text.len().min(64);
    (1..=limit)
        .rev()
        .filter(|end| text.is_char_boundary(*end))
        .find_map(|end| text[..end].parse::<f64>().ok())
        .filter(|value| value.is_finite())
        .unwrap_or(0.0)
}

fn trim_float_zeros(text: &str) -> String {
    if !text.contains('.') {
        return format!("{text}.0");
    }
    let trimmed = text.trim_end_matches('0');
    if trimmed.ends_with('.') {
        format!("{trimmed}0")
    } else {
        trimmed.to_owned()
    }
}

/// A real as SQLite renders it as text (`%!.15g`).
fn sqlite_real_text(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_owned();
    }
    if value.is_infinite() {
        return if value > 0.0 { "Inf" } else { "-Inf" }.to_owned();
    }
    let scientific = format!("{value:.14e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .unwrap_or((scientific.as_str(), "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if (-4..15).contains(&exponent) {
        let decimals = usize::try_from(14 - exponent).unwrap_or(0);
        trim_float_zeros(&format!("{value:.decimals$}"))
    } else {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!(
            "{}e{sign}{:02}",
            trim_float_zeros(mantissa),
            exponent.unsigned_abs()
        )
    }
}

fn cell_as_i64(cell: &Cell) -> i64 {
    match cell {
        Cell::Null => 0,
        Cell::Integer(value) => *value,
        // `as` saturates and maps NaN to 0, like SQLite's doubleToInt64.
        Cell::Real(value) => *value as i64,
        Cell::Text(bytes) | Cell::Blob(bytes) => text_prefix_i64(bytes),
    }
}

fn cell_as_f64(cell: &Cell) -> f64 {
    match cell {
        Cell::Null => 0.0,
        Cell::Integer(value) => *value as f64,
        Cell::Real(value) => *value,
        Cell::Text(bytes) | Cell::Blob(bytes) => text_prefix_f64(bytes),
    }
}

fn cell_as_text(cell: &Cell) -> Vec<u8> {
    match cell {
        Cell::Null => Vec::new(),
        Cell::Integer(value) => value.to_string().into_bytes(),
        Cell::Real(value) => sqlite_real_text(*value).into_bytes(),
        Cell::Text(bytes) | Cell::Blob(bytes) => bytes.clone(),
    }
}

/// One value as the sqllogictest reference prints it for column type
/// `column_type` (`I`, `R` or `T`).
fn slt_value(cell: &Cell, column_type: u8) -> String {
    if matches!(cell, Cell::Null) {
        return "NULL".to_owned();
    }
    match column_type {
        b'I' => cell_as_i64(cell).to_string(),
        b'R' => format!("{:.3}", cell_as_f64(cell)),
        _ => {
            let bytes = cell_as_text(cell);
            if bytes.is_empty() {
                return "(empty)".to_owned();
            }
            bytes
                .iter()
                .map(|&byte| {
                    if (b' '..=b'~').contains(&byte) {
                        char::from(byte)
                    } else {
                        '@'
                    }
                })
                .collect()
        }
    }
}

/// One value with its storage class, exactly: the strict comparison.
fn typed_value(cell: &Cell) -> String {
    match cell {
        Cell::Null => "NULL".to_owned(),
        Cell::Integer(value) => format!("int {value}"),
        Cell::Real(value) => format!("real {value:?}"),
        Cell::Text(bytes) => format!("text {}", String::from_utf8_lossy(bytes)),
        Cell::Blob(bytes) => bytes.iter().fold("blob ".to_owned(), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortMode {
    /// `nosort`
    Unsorted,
    /// `rowsort`
    ByRow,
    /// `valuesort`
    ByValue,
}

/// The column types and sort mode of a `query <types> <sortmode> [label]`.
fn query_shape(result_type: &str) -> (Vec<u8>, SortMode) {
    let mut tokens = result_type.split_whitespace();
    let types = tokens.next().unwrap_or("").as_bytes().to_vec();
    let sort = match tokens.next().map(str::to_ascii_lowercase).as_deref() {
        Some("rowsort") => SortMode::ByRow,
        Some("valuesort") => SortMode::ByValue,
        _ => SortMode::Unsorted,
    };
    (types, sort)
}

/// Format every value with `format`, apply the sort mode, and flatten to
/// one value per line, as the reference runner does.
fn render_rows(
    rows: &[Vec<Cell>],
    sort: SortMode,
    format: impl Fn(usize, &Cell) -> String,
) -> Vec<String> {
    let mut rendered: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(column, cell)| format(column, cell))
                .collect()
        })
        .collect();
    if sort == SortMode::ByRow {
        rendered.sort();
    }
    let mut values: Vec<String> = rendered.into_iter().flatten().collect();
    if sort == SortMode::ByValue {
        values.sort();
    }
    values
}

fn slt_values(rows: &[Vec<Cell>], types: &[u8], sort: SortMode) -> Vec<String> {
    render_rows(rows, sort, |column, cell| {
        slt_value(cell, types.get(column).copied().unwrap_or(b'T'))
    })
}

fn typed_values(rows: &[Vec<Cell>], sort: SortMode) -> Vec<String> {
    render_rows(rows, sort, |_, cell| typed_value(cell))
}

// ---------------------------------------------------------------------------
// MD5 (RFC 1321), for the corpus's "N values hashing to H" answers
// ---------------------------------------------------------------------------

const MD5_SHIFTS: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

const MD5_CONSTANTS: [u32; 64] = [
    0xd76a_a478,
    0xe8c7_b756,
    0x2420_70db,
    0xc1bd_ceee,
    0xf57c_0faf,
    0x4787_c62a,
    0xa830_4613,
    0xfd46_9501,
    0x6980_98d8,
    0x8b44_f7af,
    0xffff_5bb1,
    0x895c_d7be,
    0x6b90_1122,
    0xfd98_7193,
    0xa679_438e,
    0x49b4_0821,
    0xf61e_2562,
    0xc040_b340,
    0x265e_5a51,
    0xe9b6_c7aa,
    0xd62f_105d,
    0x0244_1453,
    0xd8a1_e681,
    0xe7d3_fbc8,
    0x21e1_cde6,
    0xc337_07d6,
    0xf4d5_0d87,
    0x455a_14ed,
    0xa9e3_e905,
    0xfcef_a3f8,
    0x676f_02d9,
    0x8d2a_4c8a,
    0xfffa_3942,
    0x8771_f681,
    0x6d9d_6122,
    0xfde5_380c,
    0xa4be_ea44,
    0x4bde_cfa9,
    0xf6bb_4b60,
    0xbebf_bc70,
    0x289b_7ec6,
    0xeaa1_27fa,
    0xd4ef_3085,
    0x0488_1d05,
    0xd9d4_d039,
    0xe6db_99e5,
    0x1fa2_7cf8,
    0xc4ac_5665,
    0xf429_2244,
    0x432a_ff97,
    0xab94_23a7,
    0xfc93_a039,
    0x655b_59c3,
    0x8f0c_cc92,
    0xffef_f47d,
    0x8584_5dd1,
    0x6fa8_7e4f,
    0xfe2c_e6e0,
    0xa301_4314,
    0x4e08_11a1,
    0xf753_7e82,
    0xbd3a_f235,
    0x2ad7_d2bb,
    0xeb86_d391,
];

fn md5_hex(data: &[u8]) -> String {
    let mut state: [u32; 4] = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    let bit_len = u64::try_from(data.len())
        .unwrap_or(u64::MAX)
        .wrapping_mul(8);
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_le_bytes());
    for block in message.as_chunks::<64>().0 {
        let mut words = [0_u32; 16];
        for (word, bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_le_bytes(*bytes);
        }
        let [mut a, mut b, mut c, mut d] = state;
        for (step, (constant, shift)) in MD5_CONSTANTS.iter().zip(MD5_SHIFTS).enumerate() {
            let (mixed, word) = match step / 16 {
                0 => ((b & c) | (!b & d), step),
                1 => ((d & b) | (!d & c), (5 * step + 1) % 16),
                2 => (b ^ c ^ d, (3 * step + 5) % 16),
                _ => (c ^ (b | !d), (7 * step) % 16),
            };
            let rotated = a
                .wrapping_add(mixed)
                .wrapping_add(*constant)
                .wrapping_add(words[word])
                .rotate_left(shift);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(rotated);
        }
        for (slot, value) in state.iter_mut().zip([a, b, c, d]) {
            *slot = slot.wrapping_add(value);
        }
    }
    state.iter().flat_map(|word| word.to_le_bytes()).fold(
        String::with_capacity(32),
        |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        },
    )
}

/// Whether stock's rendered values give the answer the corpus recorded:
/// either the values one per line, or `N values hashing to H`.
fn matches_recorded(values: &[String], expected: &[String]) -> bool {
    if let [only] = expected
        && let Some((count, hash)) = only.split_once(" values hashing to ")
        && let Ok(count) = count.trim().parse::<usize>()
    {
        let mut joined = String::new();
        for value in values {
            joined.push_str(value);
            joined.push('\n');
        }
        return values.len() == count && md5_hex(joined.as_bytes()) == hash.trim();
    }
    values.len() == expected.len()
        && values
            .iter()
            .zip(expected)
            .all(|(value, recorded)| value == recorded.trim_end())
}

// ---------------------------------------------------------------------------
// One file
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct FileSummary {
    file: String,
    status: String,
    statements: u64,
    queries: u64,
    matched: u64,
    result_mismatch: u64,
    strict_only_mismatch: u64,
    fsqlite_error_only: u64,
    fsqlite_ok_only: u64,
    not_run_after_panic: u64,
    stock_recorded_checked: u64,
    stock_recorded_mismatch: u64,
    fsqlite_panic: Option<String>,
    fsqlite_error_clusters: BTreeMap<String, u64>,
    stock_error_clusters: BTreeMap<String, u64>,
    elapsed_ms: u64,
    stderr_tail: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Divergence {
    file: String,
    record: usize,
    kind: String,
    sql: String,
    result_type: String,
    stock: String,
    fsqlite: String,
}

/// An error message with the statement it echoes, numbers and quoted names
/// replaced, so that one cause clusters under one key. A quoted SQL keyword
/// (`near "ALL"`) is the cause itself and stays.
fn error_cluster_key(message: &str, sql: &str) -> String {
    let trimmed = sql.trim();
    let message = if trimmed.is_empty() {
        message.to_owned()
    } else {
        message.replace(trimmed, "<sql>")
    };
    let mut key = String::with_capacity(message.len().min(160));
    let mut quote: Option<char> = None;
    let mut previous_digit = false;
    for (at, ch) in message.char_indices() {
        if let Some(open) = quote {
            if ch == open {
                quote = None;
                key.push(ch);
            }
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            key.push(ch);
            let quoted = message[at + 1..].split(ch).next().unwrap_or("");
            let keyword =
                !quoted.is_empty() && quoted.bytes().all(|b| b.is_ascii_uppercase() || b == b'_');
            key.push_str(if keyword { quoted } else { "?" });
            previous_digit = false;
            continue;
        }
        if ch.is_ascii_digit() {
            if !previous_digit {
                key.push('N');
            }
            previous_digit = true;
            continue;
        }
        previous_digit = false;
        key.push(ch);
        if key.len() >= 160 {
            break;
        }
    }
    key
}

fn describe(outcome: &Outcome, types: &[u8], sort: SortMode) -> String {
    match outcome {
        Err(message) => format!("error: {message}"),
        Ok(rows) => {
            let values = slt_values(rows, types, sort);
            let shown: Vec<&str> = values
                .iter()
                .take(SHOWN_VALUES)
                .map(String::as_str)
                .collect();
            let typed = typed_values(rows, sort);
            let shown_typed: Vec<&str> = typed
                .iter()
                .take(SHOWN_VALUES)
                .map(String::as_str)
                .collect();
            format!(
                "{} values [{}] typed [{}]",
                values.len(),
                shown.join(", "),
                shown_typed.join(", ")
            )
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Verdict {
    Match,
    ResultMismatch,
    StrictOnlyMismatch,
    FsqliteErrorOnly,
    FsqliteOkOnly,
}

impl Verdict {
    const fn label(self) -> &'static str {
        match self {
            Self::Match => "match",
            Self::ResultMismatch => "result_mismatch",
            Self::StrictOnlyMismatch => "strict_only_mismatch",
            Self::FsqliteErrorOnly => "fsqlite_error_only",
            Self::FsqliteOkOnly => "fsqlite_ok_only",
        }
    }
}

fn judge(entry: &SltEntry, stock: &Outcome, fsqlite: &Outcome) -> Verdict {
    match (stock, fsqlite) {
        (Err(_), Err(_)) => Verdict::Match,
        (Ok(_), Err(_)) => Verdict::FsqliteErrorOnly,
        (Err(_), Ok(_)) => Verdict::FsqliteOkOnly,
        (Ok(stock_rows), Ok(fsqlite_rows)) => {
            if entry.kind != SltKind::Query {
                return Verdict::Match;
            }
            let (types, sort) = query_shape(&entry.result_type);
            if slt_values(stock_rows, &types, sort) != slt_values(fsqlite_rows, &types, sort) {
                Verdict::ResultMismatch
            } else if typed_values(stock_rows, sort) != typed_values(fsqlite_rows, sort) {
                Verdict::StrictOnlyMismatch
            } else {
                Verdict::Match
            }
        }
    }
}

fn check_stock_against_recorded(entry: &SltEntry, stock: &Outcome, summary: &mut FileSummary) {
    let agrees = match entry.kind {
        SltKind::Statement => {
            let expects_error = entry.result_type.trim_start().starts_with("error");
            expects_error == stock.is_err()
        }
        SltKind::Query if !entry.expected.is_empty() => stock.as_ref().is_ok_and(|rows| {
            let (types, sort) = query_shape(&entry.result_type);
            matches_recorded(&slt_values(rows, &types, sort), &entry.expected)
        }),
        _ => return,
    };
    summary.stock_recorded_checked += 1;
    if !agrees {
        summary.stock_recorded_mismatch += 1;
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    payload
        .downcast_ref::<&str>()
        .map(|message| (*message).to_owned())
        .or_else(|| payload.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "non-string panic payload".to_owned())
}

fn emit(out: &mut impl Write, tag: &str, value: &impl Serialize) {
    if let Ok(json) = serde_json::to_string(value) {
        let _ = writeln!(out, "{tag} {json}");
        let _ = out.flush();
    }
}

/// What one file's child process may use before its watchdog stops it.
#[derive(Debug, Clone, Copy)]
struct ChildLimits {
    memory_bytes: u64,
    record_timeout: Duration,
}

#[derive(Debug, Serialize, Deserialize)]
struct Abort {
    reason: String,
    record: usize,
    sql: String,
}

/// This process's resident set, from `/proc/self/statm` (Linux).
fn resident_bytes() -> Option<u64> {
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    Some(pages.saturating_mul(4096))
}

/// Stop the process, reporting the record it was on, once it holds more
/// than its memory cap or spends longer than the record timeout on one
/// record: a runaway query then costs its file only, and names itself.
fn spawn_watchdog(entries: Arc<Vec<SltEntry>>, progress: Arc<AtomicUsize>, limits: ChildLimits) {
    std::thread::spawn(move || {
        let mut current = usize::MAX;
        let mut since = Instant::now();
        loop {
            std::thread::sleep(Duration::from_millis(100));
            let record = progress.load(Ordering::Relaxed);
            if record != current {
                current = record;
                since = Instant::now();
            }
            let rss = resident_bytes().unwrap_or(0);
            let reason = if rss > limits.memory_bytes {
                format!("memory cap: {} MiB resident", rss >> 20)
            } else if since.elapsed() > limits.record_timeout {
                format!(
                    "record timeout: over {} s on one record",
                    limits.record_timeout.as_secs()
                )
            } else {
                continue;
            };
            let sql = entries
                .get(record)
                .map(|entry| entry.sql.chars().take(400).collect())
                .unwrap_or_default();
            emit(
                &mut std::io::stdout(),
                "X",
                &Abort {
                    reason,
                    record,
                    sql,
                },
            );
            std::process::exit(3);
        }
    });
}

fn run_one_file(path: &Path, limits: ChildLimits) -> i32 {
    let mut summary = FileSummary {
        file: path.display().to_string(),
        status: "done".to_owned(),
        ..FileSummary::default()
    };
    let started = Instant::now();
    let content = match std::fs::read(path) {
        Ok(bytes) => String::from_utf8_lossy(&bytes).into_owned(),
        Err(error) => {
            eprintln!("cannot read {}: {error}", path.display());
            return 2;
        }
    };
    let entries = Arc::new(parse_slt(&content));
    let progress = Arc::new(AtomicUsize::new(0));
    spawn_watchdog(Arc::clone(&entries), Arc::clone(&progress), limits);
    let (stock, fsqlite) = match (
        rusqlite::Connection::open_in_memory(),
        fsq::Connection::open_in_memory(),
    ) {
        (Ok(stock), Ok(fsqlite)) => (stock, fsqlite),
        (stock, fsqlite) => {
            eprintln!(
                "cannot open engines: stock {:?}, fsqlite {:?}",
                stock.err(),
                fsqlite.err()
            );
            return 2;
        }
    };
    // Not locked for the whole file: the watchdog may need to write.
    let mut out = std::io::stdout();
    let mut divergences = 0_usize;
    let mut fsqlite_alive = true;
    for (record, entry) in entries.iter().enumerate() {
        progress.store(record, Ordering::Relaxed);
        match entry.kind {
            SltKind::Halt => break,
            SltKind::Statement => summary.statements += 1,
            SltKind::Query => summary.queries += 1,
        }
        let stock_outcome = run_stock(&stock, &entry.sql);
        check_stock_against_recorded(entry, &stock_outcome, &mut summary);
        if !fsqlite_alive {
            summary.not_run_after_panic += 1;
            continue;
        }
        let fsqlite_outcome = match std::panic::catch_unwind(AssertUnwindSafe(|| {
            run_fsqlite(&fsqlite, &entry.sql)
        })) {
            Ok(outcome) => outcome,
            Err(payload) => {
                fsqlite_alive = false;
                summary.fsqlite_panic = Some(format!(
                    "record {record}: {}: {}",
                    panic_message(payload.as_ref()),
                    entry.sql
                ));
                summary.not_run_after_panic += 1;
                continue;
            }
        };
        let verdict = judge(entry, &stock_outcome, &fsqlite_outcome);
        match verdict {
            Verdict::Match => summary.matched += 1,
            Verdict::ResultMismatch => summary.result_mismatch += 1,
            Verdict::StrictOnlyMismatch => summary.strict_only_mismatch += 1,
            Verdict::FsqliteErrorOnly => {
                summary.fsqlite_error_only += 1;
                if let Err(message) = &fsqlite_outcome {
                    *summary
                        .fsqlite_error_clusters
                        .entry(error_cluster_key(message, &entry.sql))
                        .or_default() += 1;
                }
            }
            Verdict::FsqliteOkOnly => {
                summary.fsqlite_ok_only += 1;
                if let Err(message) = &stock_outcome {
                    *summary
                        .stock_error_clusters
                        .entry(error_cluster_key(message, &entry.sql))
                        .or_default() += 1;
                }
            }
        }
        if verdict != Verdict::Match && divergences < DIVERGENCES_PER_FILE {
            divergences += 1;
            let (types, sort) = query_shape(&entry.result_type);
            emit(
                &mut out,
                "D",
                &Divergence {
                    file: summary.file.clone(),
                    record,
                    kind: verdict.label().to_owned(),
                    sql: entry.sql.clone(),
                    result_type: entry.result_type.clone(),
                    stock: describe(&stock_outcome, &types, sort),
                    fsqlite: describe(&fsqlite_outcome, &types, sort),
                },
            );
        }
    }
    summary.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    emit(&mut out, "S", &summary);
    0
}

// ---------------------------------------------------------------------------
// The corpus: one child process per file
// ---------------------------------------------------------------------------

struct Options {
    corpus: PathBuf,
    out: PathBuf,
    jobs: usize,
    timeout: Duration,
    filter: Option<String>,
    limit: Option<usize>,
    label: String,
    limits: ChildLimits,
}

fn collect_test_files(dir: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_test_files(&path, files);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "test")
        {
            files.push(path);
        }
    }
}

fn spawn_reader(stream: impl Read + Send + 'static) -> std::thread::JoinHandle<Vec<String>> {
    std::thread::spawn(move || {
        BufReader::new(stream)
            .lines()
            .map_while(Result::ok)
            .collect()
    })
}

fn wait_with_timeout(child: &mut Child, timeout: Duration) -> Option<std::process::ExitStatus> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(Some(status)) = child.try_wait() {
            return Some(status);
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return None;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Run one file in a child process; returns its summary and divergence lines.
fn run_file_in_child(
    exe: &Path,
    file: &Path,
    timeout: Duration,
    limits: ChildLimits,
) -> (FileSummary, Vec<String>) {
    let started = Instant::now();
    let mut fallback = FileSummary {
        file: file.display().to_string(),
        ..FileSummary::default()
    };
    let mut child = match Command::new(exe)
        .arg("--one-file")
        .arg(file)
        .arg("--memory-mb")
        .arg((limits.memory_bytes >> 20).to_string())
        .arg("--record-timeout-secs")
        .arg(limits.record_timeout.as_secs().to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
    {
        Ok(child) => child,
        Err(error) => {
            fallback.status = format!("spawn failed: {error}");
            return (fallback, Vec::new());
        }
    };
    let stdout = child.stdout.take().map(spawn_reader);
    let stderr = child.stderr.take().map(spawn_reader);
    let status = wait_with_timeout(&mut child, timeout);
    let lines = stdout
        .and_then(|reader| reader.join().ok())
        .unwrap_or_default();
    let stderr_lines = stderr
        .and_then(|reader| reader.join().ok())
        .unwrap_or_default();
    let mut divergences = Vec::new();
    let mut summary = None;
    let mut abort = None;
    for line in lines {
        if let Some(json) = line.strip_prefix("D ") {
            divergences.push(json.to_owned());
        } else if let Some(json) = line.strip_prefix("S ") {
            summary = serde_json::from_str::<FileSummary>(json).ok();
        } else if let Some(json) = line.strip_prefix("X ") {
            abort = serde_json::from_str::<Abort>(json).ok();
        }
    }
    let mut summary = summary.unwrap_or_else(|| {
        fallback.status = match (abort, status) {
            (Some(abort), _) => format!(
                "stopped: {} at record {}: {}",
                abort.reason,
                abort.record,
                abort.sql.replace('\n', " ")
            ),
            (None, None) => format!("timeout after {} s", timeout.as_secs()),
            (None, Some(status)) => format!("crashed: {status}"),
        };
        fallback.elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        fallback
    });
    if summary.status != "done" || summary.fsqlite_panic.is_some() {
        let tail: Vec<String> = stderr_lines.iter().rev().take(6).rev().cloned().collect();
        if !tail.is_empty() {
            summary.stderr_tail = Some(tail.join("\n"));
        }
    }
    (summary, divergences)
}

#[derive(Default)]
struct Totals {
    files: u64,
    done: u64,
    timeouts: u64,
    crashed: u64,
    panicked: u64,
    records_run: u64,
    statements: u64,
    queries: u64,
    matched: u64,
    result_mismatch: u64,
    strict_only_mismatch: u64,
    fsqlite_error_only: u64,
    fsqlite_ok_only: u64,
    not_run_after_panic: u64,
    stock_recorded_checked: u64,
    stock_recorded_mismatch: u64,
}

impl Totals {
    fn add(&mut self, summary: &FileSummary) {
        self.files += 1;
        if summary.status == "done" {
            self.done += 1;
        } else if summary.status.starts_with("timeout") {
            self.timeouts += 1;
        } else {
            self.crashed += 1;
        }
        if summary.fsqlite_panic.is_some() {
            self.panicked += 1;
        }
        self.statements += summary.statements;
        self.queries += summary.queries;
        self.matched += summary.matched;
        self.result_mismatch += summary.result_mismatch;
        self.strict_only_mismatch += summary.strict_only_mismatch;
        self.fsqlite_error_only += summary.fsqlite_error_only;
        self.fsqlite_ok_only += summary.fsqlite_ok_only;
        self.not_run_after_panic += summary.not_run_after_panic;
        self.stock_recorded_checked += summary.stock_recorded_checked;
        self.stock_recorded_mismatch += summary.stock_recorded_mismatch;
        self.records_run += summary.matched
            + summary.result_mismatch
            + summary.strict_only_mismatch
            + summary.fsqlite_error_only
            + summary.fsqlite_ok_only;
    }

    fn pass_rate(&self) -> f64 {
        if self.records_run == 0 {
            0.0
        } else {
            100.0 * self.matched as f64 / self.records_run as f64
        }
    }

    fn table_row(&self, name: &str) -> String {
        format!(
            "| {name} | {} | {} | {} | {} | {} | {} | {:.3}% | {} | {} | {} | {} | {} |\n",
            self.files,
            self.done,
            self.timeouts + self.crashed,
            self.panicked,
            self.records_run,
            self.matched,
            self.pass_rate(),
            self.result_mismatch,
            self.strict_only_mismatch,
            self.fsqlite_error_only,
            self.fsqlite_ok_only,
            self.stock_recorded_mismatch,
        )
    }
}

fn top_clusters(clusters: &BTreeMap<String, u64>, limit: usize) -> Vec<(&String, &u64)> {
    let mut sorted: Vec<(&String, &u64)> = clusters.iter().collect();
    sorted.sort_by(|left, right| right.1.cmp(left.1).then_with(|| left.0.cmp(right.0)));
    sorted.truncate(limit);
    sorted
}

fn render_summary(options: &Options, summaries: &[FileSummary], elapsed: Duration) -> String {
    let mut totals = Totals::default();
    let mut groups: BTreeMap<String, Totals> = BTreeMap::new();
    let mut fsqlite_errors: BTreeMap<String, u64> = BTreeMap::new();
    let mut stock_errors: BTreeMap<String, u64> = BTreeMap::new();
    for summary in summaries {
        totals.add(summary);
        let group = Path::new(&summary.file)
            .strip_prefix(&options.corpus)
            .ok()
            .and_then(Path::parent)
            .map(|parent| parent.display().to_string())
            .filter(|parent| !parent.is_empty())
            .unwrap_or_else(|| "(top level)".to_owned());
        groups.entry(group).or_default().add(summary);
        for (key, count) in &summary.fsqlite_error_clusters {
            *fsqlite_errors.entry(key.clone()).or_default() += count;
        }
        for (key, count) in &summary.stock_error_clusters {
            *stock_errors.entry(key.clone()).or_default() += count;
        }
    }
    let mut md = String::new();
    let _ = writeln!(md, "# sqllogictest differential run (bd-tbnnt)\n");
    let _ = writeln!(
        md,
        "- Corpus: `{}` ({})",
        options.corpus.display(),
        options.label
    );
    let _ = writeln!(
        md,
        "- Oracle: stock SQLite {} (bundled rusqlite), live in each file's process",
        rusqlite::version()
    );
    let _ = writeln!(
        md,
        "- Per file: fresh `:memory:` connections on both engines; timeout {} s; stopped above {} MiB resident or {} s on one record; {} jobs; wall {:.0} s",
        options.timeout.as_secs(),
        options.limits.memory_bytes >> 20,
        options.limits.record_timeout.as_secs(),
        options.jobs,
        elapsed.as_secs_f64()
    );
    let _ = writeln!(
        md,
        "- Runner check: stock agrees with the corpus's recorded answers on {} of {} checked records ({} disagree)\n",
        totals.stock_recorded_checked - totals.stock_recorded_mismatch,
        totals.stock_recorded_checked,
        totals.stock_recorded_mismatch
    );
    let _ = writeln!(
        md,
        "Records run on fsqlite: {} ({} statements, {} queries in the files; {} not run after an fsqlite panic).\n",
        totals.records_run, totals.statements, totals.queries, totals.not_run_after_panic
    );
    md.push_str("| group | files | done | timeout/crash | fsqlite panic | records | match | pass | result mismatch | strict-only | fsqlite error only | fsqlite ok only | stock vs recorded |\n");
    md.push_str("|---|---|---|---|---|---|---|---|---|---|---|---|---|\n");
    for (name, group) in &groups {
        md.push_str(&group.table_row(name));
    }
    md.push_str(&totals.table_row("**all**"));
    md.push_str("\nColumns: *result mismatch* = both engines answered and the sqllogictest renderings differ; *strict-only* = renderings equal but a value's storage class or exact value differs; *fsqlite error only* = stock answered, fsqlite raised an error; *fsqlite ok only* = stock raised an error, fsqlite did not.\n");
    md.push_str(
        "\n## fsqlite errors where stock answered (clustered)\n\n| count | message |\n|---|---|\n",
    );
    for (key, count) in top_clusters(&fsqlite_errors, 50) {
        let _ = writeln!(md, "| {count} | `{}` |", key.replace('|', "\\|"));
    }
    md.push_str("\n## stock errors where fsqlite answered (clustered)\n\n| count | stock message |\n|---|---|\n");
    for (key, count) in top_clusters(&stock_errors, 30) {
        let _ = writeln!(md, "| {count} | `{}` |", key.replace('|', "\\|"));
    }
    let troubled: Vec<&FileSummary> = summaries
        .iter()
        .filter(|summary| summary.status != "done" || summary.fsqlite_panic.is_some())
        .collect();
    if !troubled.is_empty() {
        md.push_str("\n## Files that timed out, crashed or panicked\n\n");
        for summary in troubled {
            let detail = summary
                .fsqlite_panic
                .as_deref()
                .or(summary.stderr_tail.as_deref())
                .unwrap_or("")
                .lines()
                .next()
                .unwrap_or("");
            let detail: String = detail.chars().take(220).collect();
            let _ = writeln!(md, "- `{}`: {} {}", summary.file, summary.status, detail);
        }
    }
    md
}

fn run_corpus(options: &Options) -> i32 {
    let mut files = Vec::new();
    collect_test_files(&options.corpus, &mut files);
    files.sort();
    if let Some(filter) = &options.filter {
        files.retain(|file| file.display().to_string().contains(filter.as_str()));
    }
    if let Some(limit) = options.limit {
        files.truncate(limit);
    }
    if files.is_empty() {
        eprintln!("no .test files under {}", options.corpus.display());
        return 2;
    }
    let Ok(exe) = std::env::current_exe() else {
        eprintln!("cannot locate this executable");
        return 2;
    };
    if let Err(error) = std::fs::create_dir_all(&options.out) {
        eprintln!("cannot create {}: {error}", options.out.display());
        return 2;
    }
    let Ok(divergence_file) = File::create(options.out.join("divergences.jsonl")) else {
        eprintln!("cannot create divergences.jsonl");
        return 2;
    };
    let divergence_out = Mutex::new(BufWriter::new(divergence_file));
    let summaries = Mutex::new(Vec::with_capacity(files.len()));
    let next = AtomicUsize::new(0);
    let finished = AtomicUsize::new(0);
    let started = Instant::now();
    std::thread::scope(|scope| {
        for _ in 0..options.jobs.max(1) {
            scope.spawn(|| {
                loop {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    let Some(file) = files.get(index) else {
                        break;
                    };
                    let (summary, divergences) = run_file_in_child(&exe, file, options.timeout, options.limits);
                    if let Ok(mut out) = divergence_out.lock() {
                        for line in &divergences {
                            let _ = writeln!(out, "{line}");
                        }
                    }
                    let done = finished.fetch_add(1, Ordering::Relaxed) + 1;
                    eprintln!(
                        "[{done}/{}] {} {} match {} / mismatch {} / fsqlite-error {} / fsqlite-ok {} ({} ms)",
                        files.len(),
                        summary.file,
                        summary.status,
                        summary.matched,
                        summary.result_mismatch + summary.strict_only_mismatch,
                        summary.fsqlite_error_only,
                        summary.fsqlite_ok_only,
                        summary.elapsed_ms
                    );
                    if let Ok(mut all) = summaries.lock() {
                        all.push(summary);
                    }
                }
            });
        }
    });
    if let Ok(mut out) = divergence_out.lock() {
        let _ = out.flush();
    }
    let mut summaries = summaries.into_inner().unwrap_or_default();
    summaries.sort_by(|left, right| left.file.cmp(&right.file));
    let files_written = File::create(options.out.join("files.jsonl")).map(|file| {
        let mut out = BufWriter::new(file);
        for summary in &summaries {
            if let Ok(json) = serde_json::to_string(summary) {
                let _ = writeln!(out, "{json}");
            }
        }
        let _ = out.flush();
    });
    let report = render_summary(options, &summaries, started.elapsed());
    let report_written = std::fs::write(options.out.join("summary.md"), &report);
    if files_written.is_err() || report_written.is_err() {
        eprintln!(
            "cannot write the run's outputs under {}",
            options.out.display()
        );
        return 2;
    }
    print!("{report}");
    0
}

fn usage() -> i32 {
    eprintln!(
        "usage: slt_differential_runner --corpus <dir> --out <dir> [--jobs N] [--timeout-secs S] \
         [--filter SUBSTRING] [--limit N] [--label TEXT] [--child-memory-mb M] \
         [--record-timeout-secs R]\n       slt_differential_runner --one-file <path> \
         [--memory-mb M] [--record-timeout-secs R]"
    );
    2
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut limits = ChildLimits {
        memory_bytes: 4096 << 20,
        record_timeout: Duration::from_secs(60),
    };
    if let [flag, path, rest @ ..] = args.as_slice()
        && flag == "--one-file"
    {
        for pair in rest.chunks(2) {
            if let [name, value] = pair {
                match name.as_str() {
                    "--memory-mb" => {
                        limits.memory_bytes = value.parse::<u64>().unwrap_or(4096) << 20;
                    }
                    "--record-timeout-secs" => {
                        limits.record_timeout = Duration::from_secs(value.parse().unwrap_or(60));
                    }
                    _ => {}
                }
            }
        }
        std::process::exit(run_one_file(Path::new(path), limits));
    }
    let mut options = Options {
        corpus: PathBuf::new(),
        out: PathBuf::new(),
        jobs: 4,
        timeout: Duration::from_secs(600),
        filter: None,
        limit: None,
        label: "unlabelled corpus".to_owned(),
        limits,
    };
    let mut iter = args.iter();
    while let Some(flag) = iter.next() {
        let Some(value) = iter.next() else {
            std::process::exit(usage());
        };
        match flag.as_str() {
            "--corpus" => options.corpus = PathBuf::from(value),
            "--out" => options.out = PathBuf::from(value),
            "--jobs" => options.jobs = value.parse().unwrap_or(4),
            "--timeout-secs" => options.timeout = Duration::from_secs(value.parse().unwrap_or(600)),
            "--filter" => options.filter = Some(value.clone()),
            "--limit" => options.limit = value.parse().ok(),
            "--label" => options.label.clone_from(value),
            "--child-memory-mb" => {
                options.limits.memory_bytes = value.parse::<u64>().unwrap_or(4096) << 20;
            }
            "--record-timeout-secs" => {
                options.limits.record_timeout = Duration::from_secs(value.parse().unwrap_or(60));
            }
            _ => std::process::exit(usage()),
        }
    }
    if options.corpus.as_os_str().is_empty() || options.out.as_os_str().is_empty() {
        std::process::exit(usage());
    }
    std::process::exit(run_corpus(&options));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_matches_the_rfc_1321_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            md5_hex(
                b"12345678901234567890123456789012345678901234567890123456789012345678901234567890"
            ),
            "57edf4a22be3c955ac49da2e2107b67a"
        );
    }

    #[test]
    fn values_render_as_the_reference_runner_prints_them() {
        assert_eq!(slt_value(&Cell::Null, b'I'), "NULL");
        assert_eq!(slt_value(&Cell::Real(2.75), b'I'), "2");
        assert_eq!(slt_value(&Cell::Integer(7), b'R'), "7.000");
        assert_eq!(slt_value(&Cell::Text(Vec::new()), b'T'), "(empty)");
        assert_eq!(slt_value(&Cell::Text(b"a\tb".to_vec()), b'T'), "a@b");
        assert_eq!(slt_value(&Cell::Real(1.0), b'T'), "1.0");
        assert_eq!(slt_value(&Cell::Text(b" -12abc".to_vec()), b'I'), "-12");
        assert_eq!(sqlite_real_text(0.1 + 0.2), "0.3");
        assert_eq!(sqlite_real_text(1e20), "1.0e+20");
    }

    #[test]
    fn hashed_answers_compare_count_and_digest() {
        let values: Vec<String> = ["1", "2", "3"].iter().map(|v| (*v).to_owned()).collect();
        let digest = md5_hex(b"1\n2\n3\n");
        assert!(matches_recorded(
            &values,
            &[format!("3 values hashing to {digest}")]
        ));
        // Negative cases: a wrong count or a different value must not match.
        assert!(!matches_recorded(
            &values,
            &[format!("4 values hashing to {digest}")]
        ));
        let other: Vec<String> = ["1", "2", "4"].iter().map(|v| (*v).to_owned()).collect();
        assert!(!matches_recorded(
            &other,
            &[format!("3 values hashing to {digest}")]
        ));
    }

    #[test]
    fn integer_and_real_storage_classes_differ_only_strictly() {
        let entry = SltEntry {
            kind: SltKind::Query,
            sql: String::new(),
            result_type: "I nosort".to_owned(),
            expected: Vec::new(),
        };
        let stock: Outcome = Ok(vec![vec![Cell::Integer(5)]]);
        let same: Outcome = Ok(vec![vec![Cell::Integer(5)]]);
        let real: Outcome = Ok(vec![vec![Cell::Real(5.0)]]);
        let other: Outcome = Ok(vec![vec![Cell::Integer(6)]]);
        assert_eq!(judge(&entry, &stock, &same), Verdict::Match);
        assert_eq!(judge(&entry, &stock, &real), Verdict::StrictOnlyMismatch);
        assert_eq!(judge(&entry, &stock, &other), Verdict::ResultMismatch);
        assert_eq!(
            judge(&entry, &stock, &Err("boom".to_owned())),
            Verdict::FsqliteErrorOnly
        );
    }

    #[test]
    fn rowsort_and_valuesort_sort_before_flattening() {
        let rows = vec![
            vec![Cell::Integer(2), Cell::Integer(1)],
            vec![Cell::Integer(1), Cell::Integer(9)],
        ];
        assert_eq!(
            slt_values(&rows, b"II", SortMode::Unsorted),
            ["2", "1", "1", "9"]
        );
        assert_eq!(
            slt_values(&rows, b"II", SortMode::ByRow),
            ["1", "9", "2", "1"]
        );
        assert_eq!(
            slt_values(&rows, b"II", SortMode::ByValue),
            ["1", "1", "2", "9"]
        );
    }

    #[test]
    fn error_messages_cluster_without_their_names_and_numbers() {
        assert_eq!(
            error_cluster_key(
                "no such column: \"x7\" in table 'tab3' at 12",
                "SELECT x7 FROM tab3"
            ),
            "no such column: \"?\" in table '?' at N"
        );
        // The echoed statement goes; the keyword a syntax error names stays,
        // so two statements failing on one keyword share a key and two
        // keywords do not.
        let sql = "SELECT ALL AVG ( ALL col3 ) FROM tab0";
        let all = error_cluster_key(
            &format!("near \"ALL\": syntax error in {sql} at offset 17"),
            sql,
        );
        assert_eq!(all, "near \"ALL\": syntax error in <sql> at offset N");
        let other = "SELECT MIN ( ALL + 81 ) AS col1";
        assert_eq!(
            error_cluster_key(
                &format!("near \"ALL\": syntax error in {other} at offset 13"),
                other
            ),
            all
        );
        assert_ne!(
            error_cluster_key(
                &format!("near \"FROM\": syntax error in {sql} at offset 17"),
                sql
            ),
            all
        );
    }
}
