//! Literal parameterization of ad-hoc SQL text (bd-5310l).
//!
//! The parse cache, the compiled-program cache and the prepared-statement
//! cache are all keyed on exact SQL text, so two statements that differ only
//! in their literals share nothing: `INSERT INTO t(a,b) VALUES (1,'x')` and
//! `INSERT INTO t(a,b) VALUES (2,'y')` each parse and compile from scratch.
//! This module recognizes a few statement shapes straight from the text,
//! replaces the literals whose value cannot change the plan with numbered
//! parameters, and returns the rewritten text with the values to bind. Every
//! statement of one shape then presents the same text to those caches.
//!
//! Recognized shapes (plain unquoted ASCII identifiers that are not keywords,
//! one statement, an optional trailing semicolon, no comments):
//!
//! * `INSERT INTO t [(c, ...)] VALUES (v, ...)` (one row)
//! * `SELECT * | c, ... FROM t WHERE k = int`
//! * `SELECT agg, ... FROM t WHERE k = int [AND k = int ...]`
//! * `UPDATE t SET c = v | c2 | c2 +/- num [, ...] WHERE k = int`
//! * `DELETE FROM t WHERE k = int`
//!
//! where `agg` is `count(*)`, or `count`, `sum`, `total`, `avg`, `min` or
//! `max` of one column (a list mixing bare columns and aggregates stays text,
//! since which row a bare column beside an aggregate reports depends on the
//! plan; bd-dyt2n / bd-w4pr1.13.18), and `v` is an optionally signed decimal
//! integer or `digits.digits`
//! float, a string, or `NULL` (which stays in the text). Anything else is not
//! parameterized and takes the ordinary text path: hex, exponents and blobs,
//! an integer too large for `i64` (SQLite reads it as REAL, and
//! `-9223372036854775808` as an integer), and every byte the scan does not
//! expect where it stands.
//!
//! Recognition is a single pass over the bytes, about the price of copying
//! the statement, and reads each accepted token exactly as the SQL lexer
//! does: the same whitespace, the same identifier bytes checked against the
//! lexer's own keyword table, digits parsed by the same routine, and strings
//! closed by the same doubled-quote rule. The tests hold it to a matcher
//! built on the lexer itself.
//!
//! The caller decides whether the statement may run parameterized against the
//! current schema (the target must be an ordinary table, and `k` its rowid
//! alias, so the plan is a rowid seek whatever the value, or, for a SELECT,
//! another column of a rowid table no partial index could serve by reading the
//! literal, bd-05xlf; an aggregate SELECT must also pin either the rowid alias
//! alone or an exact ascending INTEGER-affinity prefix of one plain-column
//! index, bd-dyt2n / bd-w4pr1.13.18). A byte offset an
//! error records in the rewritten text is moved back to the text the caller
//! wrote with [`ParameterizedLiteralStatement::original_offset`].

use std::borrow::Cow;

use fsqlite_parser::TokenKind;
use fsqlite_types::value::{SmallText, SqliteValue};
use smallvec::SmallVec;

/// Most parameters one statement may be rewritten to. A wider row stays
/// literal text.
const MAX_LITERAL_PARAMETERS: usize = 256;

/// 256-byte lookup table matching `u8::is_ascii_whitespace`
/// (`\t`, `\n`, `\x0C`, `\r`, `' '`) for tight branch-free whitespace skipping
/// (`bd-ih8ak` Lever 5 v4).
const WS_LUT: [bool; 256] = {
    let mut lut = [false; 256];
    lut[b' ' as usize] = true;
    lut[b'\t' as usize] = true;
    lut[b'\n' as usize] = true;
    lut[b'\x0C' as usize] = true;
    lut[b'\r' as usize] = true;
    lut
};

/// 256-byte lookup table matching `b.is_ascii_alphanumeric() || b == b'_'`
/// for tight word scanning (`bd-ih8ak` Lever 5 v4).
const WORD_CONT_LUT: [bool; 256] = {
    let mut lut = [false; 256];
    let mut b = b'0';
    while b <= b'9' {
        lut[b as usize] = true;
        b += 1;
    }
    let mut b = b'A';
    while b <= b'Z' {
        lut[b as usize] = true;
        b += 1;
    }
    let mut b = b'a';
    while b <= b'z' {
        lut[b as usize] = true;
        b += 1;
    }
    lut[b'_' as usize] = true;
    lut
};

/// Preformatted 1-based parameter slot labels `"?1"`..`"?99"` so `Scan::slot`
/// appends each placeholder in one contiguous `push_str` (`bd-ih8ak` Lever 5 v4).
const SLOT_LABELS: [&str; 100] = [
    "", "?1", "?2", "?3", "?4", "?5", "?6", "?7", "?8", "?9", "?10", "?11", "?12", "?13", "?14",
    "?15", "?16", "?17", "?18", "?19", "?20", "?21", "?22", "?23", "?24", "?25", "?26", "?27",
    "?28", "?29", "?30", "?31", "?32", "?33", "?34", "?35", "?36", "?37", "?38", "?39", "?40",
    "?41", "?42", "?43", "?44", "?45", "?46", "?47", "?48", "?49", "?50", "?51", "?52", "?53",
    "?54", "?55", "?56", "?57", "?58", "?59", "?60", "?61", "?62", "?63", "?64", "?65", "?66",
    "?67", "?68", "?69", "?70", "?71", "?72", "?73", "?74", "?75", "?76", "?77", "?78", "?79",
    "?80", "?81", "?82", "?83", "?84", "?85", "?86", "?87", "?88", "?89", "?90", "?91", "?92",
    "?93", "?94", "?95", "?96", "?97", "?98", "?99",
];

/// Aggregates a recognized SELECT may apply to one column (`count` also to
/// `*`). None takes a literal, and each is the built-in aggregate in a SELECT
/// with no GROUP BY, whichever value the key literals carry.
const RESULT_AGGREGATES: [&str; 6] = ["count", "sum", "total", "avg", "min", "max"];

/// Which recognized statement shape a [`ParameterizedLiteralStatement`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LiteralStatementKind {
    Insert,
    Select,
    AggregateSelect,
    Update,
    Delete,
}

/// A literal statement rewritten to its parameterized form.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct ParameterizedLiteralStatement<'a> {
    /// The recognized shape.
    pub(super) kind: LiteralStatementKind,
    /// The statement text with each parameterized literal replaced by `?N`.
    /// Everything else is copied verbatim.
    pub(super) sql: String,
    /// The replaced values, in `?N` order.
    pub(super) params: SmallVec<[SqliteValue; 4]>,
    /// The target table, as written.
    pub(super) table: &'a str,
    /// The column compared with the key literal in `WHERE` (not for INSERT).
    /// For [`LiteralStatementKind::AggregateSelect`] with `AND`-joined keys,
    /// the ASCII key column names are joined with `','` in text order so this
    /// struct keeps its exact size and drop glue on one-key statements
    /// (bd-dyt2n / bd-w4pr1.13.18).
    pub(super) key_column: Option<Cow<'a, str>>,
    /// Where each parameter sits, in text order.
    slots: SmallVec<[Slot; 4]>,
}

/// One parameter's place: the bytes `?N` takes in the rewritten text and the
/// bytes of the original text it replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Slot {
    rewritten_start: usize,
    rewritten_end: usize,
    original_start: usize,
    original_end: usize,
}

impl ParameterizedLiteralStatement<'_> {
    /// The byte offset, in the text the caller wrote, of the byte at `offset`
    /// in [`Self::sql`]. An offset inside a parameter is the start of the
    /// literal it replaced. Text outside the parameters is copied verbatim,
    /// so it moves by the difference in length of the parameters before it.
    pub(super) fn original_offset(&self, offset: u32) -> u32 {
        let offset = usize::try_from(offset).unwrap_or(usize::MAX);
        let mut original = offset;
        for slot in &self.slots {
            if offset < slot.rewritten_start {
                break;
            }
            original = if offset < slot.rewritten_end {
                slot.original_start
            } else {
                slot.original_end
                    .saturating_add(offset - slot.rewritten_end)
            };
        }
        u32::try_from(original).unwrap_or(u32::MAX)
    }

    /// Split `self.sql` into the `k + 1` verbatim byte ranges before, between,
    /// and after the `k` parameter placeholders (`?1..=?k`) so consecutive
    /// literal `INSERT` statements matching the exact same template can extract
    /// parameters directly without rewriting `sql` (`bd-ih8ak` Lever 5 v12).
    pub(super) fn template_segments(&self) -> Option<SmallVec<[(u16, u16); 6]>> {
        if self.kind != LiteralStatementKind::Insert || self.slots.is_empty() {
            return None;
        }
        let total_len = u16::try_from(self.sql.len()).ok()?;
        let mut segments = SmallVec::with_capacity(self.slots.len() + 1);
        let mut cursor: u16 = 0;
        for slot in &self.slots {
            let start = u16::try_from(slot.rewritten_start).ok()?;
            let end = u16::try_from(slot.rewritten_end).ok()?;
            if start < cursor || end < start || end > total_len {
                return None;
            }
            segments.push((cursor, start));
            cursor = end;
        }
        segments.push((cursor, total_len));
        Some(segments)
    }
}

/// Match raw `sql` against a cached single-row literal `INSERT` template
/// split into verbatim `segments` (`k + 1` byte ranges into `template_sql`),
/// extracting all `k` literal values directly into `out_params` with zero
/// string rewriting or copying (`bd-ih8ak` Lever 5 v12).
///
/// Returns `true` iff [`parameterize_literal_statement`] would produce
/// `statement.sql == template_sql` and `statement.params == *out_params`.
#[inline]
pub(super) fn try_match_insert_template_fast(
    sql: &str,
    template_sql: &str,
    segments: &[(u16, u16)],
    out_params: &mut SmallVec<[SqliteValue; 4]>,
) -> bool {
    let Some((&(first_start, first_end), rest_segments)) = segments.split_first() else {
        return false;
    };
    if rest_segments.is_empty() {
        return false;
    }
    let template_bytes = template_sql.as_bytes();
    let sql_bytes = sql.as_bytes();
    let first_seg = &template_bytes[usize::from(first_start)..usize::from(first_end)];
    if !sql_bytes.starts_with(first_seg) {
        return false;
    }
    out_params.clear();
    let mut pos = first_seg.len();
    let len = sql_bytes.len();
    for &(seg_start, seg_end) in rest_segments {
        let Some(&first) = sql_bytes.get(pos) else {
            return false;
        };
        let value = if first == b'\'' {
            let Some((val, next_pos)) = parse_single_quoted_string_at(sql, sql_bytes, pos) else {
                return false;
            };
            pos = next_pos;
            val
        } else if first.is_ascii_digit() {
            let Some((val, next_pos)) = parse_unsigned_number_at(sql, sql_bytes, pos, false) else {
                return false;
            };
            pos = next_pos;
            val
        } else if first == b'-' || first == b'+' {
            let negative = first == b'-';
            pos += 1;
            while pos < len && WS_LUT[usize::from(sql_bytes[pos])] {
                pos += 1;
            }
            let Some((val, next_pos)) = parse_unsigned_number_at(sql, sql_bytes, pos, negative)
            else {
                return false;
            };
            pos = next_pos;
            val
        } else {
            return false;
        };
        out_params.push(value);
        let seg = &template_bytes[usize::from(seg_start)..usize::from(seg_end)];
        if !sql_bytes.get(pos..).is_some_and(|tail| tail.starts_with(seg)) {
            return false;
        }
        pos += seg.len();
    }
    pos == len
}

#[inline]
fn parse_unsigned_number_at(
    sql: &str,
    bytes: &[u8],
    start: usize,
    negative: bool,
) -> Option<(SqliteValue, usize)> {
    let len = bytes.len();
    let mut end = start;
    let mut acc: u64 = 0;
    while end < len {
        let b = bytes[end];
        if !b.is_ascii_digit() {
            break;
        }
        acc = acc.wrapping_mul(10).wrapping_add(u64::from(b - b'0'));
        end += 1;
    }
    if end == start {
        return None;
    }
    let next = bytes.get(end).copied();
    if next == Some(b'.') {
        return parse_unsigned_float_at(sql, bytes, start, end, negative);
    }
    if next.is_some_and(|byte| {
        byte.is_ascii_alphabetic() || byte == b'_' || byte == b'.' || byte >= 0x80
    }) {
        return None;
    }
    let value = if end - start <= 18 {
        #[allow(clippy::cast_possible_wrap)]
        let value = acc as i64;
        SqliteValue::Integer(if negative { -value } else { value })
    } else {
        let text = sql.get(start..end)?;
        let value = text.parse::<i64>().ok()?;
        SqliteValue::Integer(if negative { -value } else { value })
    };
    Some((value, end))
}

#[cold]
#[inline(never)]
fn parse_unsigned_float_at(
    sql: &str,
    bytes: &[u8],
    start: usize,
    dot_pos: usize,
    negative: bool,
) -> Option<(SqliteValue, usize)> {
    let fraction = dot_pos + 1;
    let mut end = fraction;
    while bytes.get(end).is_some_and(u8::is_ascii_digit) {
        end += 1;
    }
    if end == fraction {
        return None;
    }
    if bytes
        .get(end)
        .is_some_and(|byte| byte.is_ascii_alphabetic() || *byte == b'_' || *byte == b'.' || *byte >= 0x80)
    {
        return None;
    }
    let text = sql.get(start..end)?;
    let value = text.parse::<f64>().ok()?;
    if !value.is_finite() {
        return None;
    }
    Some((SqliteValue::Float(if negative { -value } else { value }), end))
}

#[inline]
fn parse_single_quoted_string_at(
    sql: &str,
    bytes: &[u8],
    pos: usize,
) -> Option<(SqliteValue, usize)> {
    let start = pos + 1;
    let rel = bytes.get(start..)?.iter().position(|&byte| byte == b'\'')?;
    let quote = start + rel;
    if bytes.get(quote + 1) != Some(&b'\'') {
        return Some((
            SqliteValue::Text(SmallText::new(sql.get(start..quote)?)),
            quote + 1,
        ));
    }
    parse_single_quoted_string_escaped_at(sql, bytes, start, quote)
}

#[cold]
#[inline(never)]
fn parse_single_quoted_string_escaped_at(
    sql: &str,
    bytes: &[u8],
    start: usize,
    first_quote: usize,
) -> Option<(SqliteValue, usize)> {
    let mut value = String::with_capacity((first_quote - start).saturating_add(16));
    value.push_str(sql.get(start..first_quote)?);
    value.push('\'');
    let mut cursor = first_quote + 2;
    loop {
        let quote = cursor + bytes.get(cursor..)?.iter().position(|&byte| byte == b'\'')?;
        value.push_str(sql.get(cursor..quote)?);
        if bytes.get(quote + 1) == Some(&b'\'') {
            value.push('\'');
            cursor = quote + 2;
        } else {
            return Some((SqliteValue::from(value), quote + 1));
        }
    }
}

/// Rewrite `sql` to its parameterized form when it is one of the shapes this
/// module recognizes; `None` for everything else.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn parameterize_literal_statement(
    sql: &str,
) -> Option<ParameterizedLiteralStatement<'_>> {
    parameterize_literal_statement_with_buf(sql, String::new()).ok()
}

/// Rewrite `sql` to its parameterized form while reusing `out`'s heap
/// capacity when available (bd-ih8ak).
///
/// On recognition, returns `Ok(statement)` whose `statement.sql` owns `out`'s
/// buffer (callers can reclaim it after cache lookup via `std::mem::take`).
/// On rejection, returns `Err(out)` so the caller can keep the buffer warm.
pub(super) fn parameterize_literal_statement_with_buf(
    sql: &str,
    mut out: String,
) -> Result<ParameterizedLiteralStatement<'_>, String> {
    out.clear();
    let mut scan = Scan {
        sql,
        bytes: sql.as_bytes(),
        pos: 0,
        out,
        copied_to: 0,
        params: SmallVec::new(),
        slots: SmallVec::new(),
    };
    let Some(verb) = scan.word() else {
        return Err(scan.out);
    };
    let (kind, table, key_column) = if verb.eq_ignore_ascii_case("insert") {
        let Some(table) = scan.insert() else {
            return Err(scan.out);
        };
        (LiteralStatementKind::Insert, table, None)
    } else if verb.eq_ignore_ascii_case("select") {
        let Some(first_byte) = scan.peek() else {
            return Err(scan.out);
        };
        if first_byte == b'*' {
            scan.pos += 1;
        } else {
            let Some(first) = scan.identifier() else {
                return Err(scan.out);
            };
            let Some(next) = scan.peek() else {
                return Err(scan.out);
            };
            if next == b'(' {
                return scan.finish_aggregate_select(first);
            }
            if next == b',' {
                scan.pos += 1;
                loop {
                    if scan.identifier().is_none() {
                        return Err(scan.out);
                    }
                    let Some(sep) = scan.peek() else {
                        return Err(scan.out);
                    };
                    if sep == b',' {
                        scan.pos += 1;
                    } else {
                        break;
                    }
                }
            }
        }
        if scan.keyword("from").is_none() {
            return Err(scan.out);
        }
        let Some(table) = scan.identifier() else {
            return Err(scan.out);
        };
        let Some(key) = scan.key_filter() else {
            return Err(scan.out);
        };
        (LiteralStatementKind::Select, table, Some(key))
    } else if verb.eq_ignore_ascii_case("update") {
        let Some((table, key)) = scan.update() else {
            return Err(scan.out);
        };
        (LiteralStatementKind::Update, table, Some(key))
    } else if verb.eq_ignore_ascii_case("delete") {
        let Some((table, key)) = scan.delete() else {
            return Err(scan.out);
        };
        (LiteralStatementKind::Delete, table, Some(key))
    } else {
        return Err(scan.out);
    };
    if scan.finish().is_none() {
        return Err(scan.out);
    }
    Ok(ParameterizedLiteralStatement {
        kind,
        sql: scan.out,
        params: scan.params,
        table,
        key_column: key_column.map(Cow::Borrowed),
        slots: scan.slots,
    })
}

struct Scan<'a> {
    sql: &'a str,
    bytes: &'a [u8],
    pos: usize,
    /// The rewritten text so far: `sql[..copied_to]` with slots replaced.
    out: String,
    copied_to: usize,
    params: SmallVec<[SqliteValue; 4]>,
    slots: SmallVec<[Slot; 4]>,
}

impl<'a> Scan<'a> {
    /// Skip what the lexer skips between tokens, comments aside: a comment is
    /// simply not skipped here, and whatever token is expected next then
    /// fails to match.
    #[inline]
    fn skip_whitespace(&mut self) {
        let bytes = self.bytes;
        let len = bytes.len();
        let mut pos = self.pos;
        while pos < len && WS_LUT[usize::from(bytes[pos])] {
            pos += 1;
        }
        self.pos = pos;
    }

    #[inline]
    fn peek(&mut self) -> Option<u8> {
        self.skip_whitespace();
        self.bytes.get(self.pos).copied()
    }

    /// The next token when it is a bare word of ASCII letters, digits and
    /// underscores, as the lexer delimits one. A word that runs into a
    /// non-ASCII byte is longer for the lexer than for this scan, so it is
    /// refused.
    fn word(&mut self) -> Option<&'a str> {
        self.skip_whitespace();
        let start = self.pos;
        let bytes = self.bytes;
        let len = bytes.len();
        if start >= len {
            return None;
        }
        let first = bytes[start];
        if !(first.is_ascii_alphabetic() || first == b'_') {
            return None;
        }
        let mut end = start + 1;
        while end < len && WORD_CONT_LUT[usize::from(bytes[end])] {
            end += 1;
        }
        if end < len && bytes[end] >= 0x80 {
            return None;
        }
        self.pos = end;
        self.sql.get(start..end)
    }

    #[allow(
        clippy::inline_always,
        reason = "keep 1-line keyword check inlined in parameterize_literal_statement hot path despite cold aggregate callers (bd-dyt2n)"
    )]
    #[inline(always)]
    fn keyword(&mut self, keyword: &str) -> Option<()> {
        self.word()?.eq_ignore_ascii_case(keyword).then_some(())
    }

    /// A word the lexer reads as a plain identifier, not as a keyword.
    #[allow(
        clippy::inline_always,
        reason = "keep 2-line identifier check inlined in parameterize_literal_statement hot path despite cold aggregate callers (bd-dyt2n)"
    )]
    #[inline(always)]
    fn identifier(&mut self) -> Option<&'a str> {
        let word = self.word()?;
        // Shortest SQLite keyword is 2 bytes (`AS`, `BY`, `DO`, `IF`, `IN`,
        // `IS`, `NO`, `OF`, `ON`, `OR`, `TO`); 1-byte words are always identifiers.
        (word.len() == 1 || TokenKind::lookup_keyword(word).is_none()).then_some(word)
    }

    fn punctuation(&mut self, expected: u8) -> Option<()> {
        (self.peek()? == expected).then(|| self.pos += 1)
    }

    /// `=` as its own token (`==` is a different one).
    fn equals(&mut self) -> Option<()> {
        self.punctuation(b'=')?;
        (self.bytes.get(self.pos) != Some(&b'=')).then_some(())
    }

    /// Replace `sql[start..end]` with the next numbered parameter.
    fn slot(&mut self, start: usize, end: usize, value: SqliteValue) -> Option<()> {
        if self.params.len() >= MAX_LITERAL_PARAMETERS {
            return None;
        }
        if self.out.capacity() < self.sql.len() {
            self.out.reserve(self.sql.len() - self.out.len());
        }
        self.out.push_str(self.sql.get(self.copied_to..start)?);
        let rewritten_start = self.out.len();
        self.params.push(value);
        let idx = self.params.len();
        // `idx` is bounded by `MAX_LITERAL_PARAMETERS` (256).
        if let Some(label) = SLOT_LABELS.get(idx) {
            self.out.push_str(label);
        } else {
            self.out.push('?');
            let mut digits = itoa::Buffer::new();
            self.out.push_str(digits.format(idx));
        }
        self.slots.push(Slot {
            rewritten_start,
            rewritten_end: self.out.len(),
            original_start: start,
            original_end: end,
        });
        self.copied_to = end;
        Some(())
    }

    /// A decimal integer or `digits.digits` float at the current position,
    /// negated when `negative`. The lexer reads the same bytes as one number
    /// token and parses them with the same routines; every other spelling of
    /// a number (hex, digit separators, exponents, a bare leading or trailing
    /// dot) is refused, as is a number the lexer would reject for running
    /// into a letter.
    fn unsigned_number(&mut self, negative: bool) -> Option<SqliteValue> {
        let (value, end) = parse_unsigned_number_at(self.sql, self.bytes, self.pos, negative)?;
        self.pos = end;
        Some(value)
    }

    /// An optionally signed number, with the byte range it spans (sign
    /// included). Whitespace may separate the sign from the digits.
    fn signed_number(&mut self) -> Option<(usize, usize, SqliteValue)> {
        let start = self.pos;
        let negative = match self.bytes.get(self.pos) {
            Some(b'-') => {
                self.pos += 1;
                self.skip_whitespace();
                true
            }
            Some(b'+') => {
                self.pos += 1;
                self.skip_whitespace();
                false
            }
            _ => false,
        };
        let value = self.unsigned_number(negative)?;
        Some((start, self.pos, value))
    }

    /// A single-quoted string at the current position: its value with
    /// doubled quotes undone, and the scan left just past the closing quote.
    fn string(&mut self) -> Option<SqliteValue> {
        let (value, end) = parse_single_quoted_string_at(self.sql, self.bytes, self.pos)?;
        self.pos = end;
        Some(value)
    }

    /// One VALUES term or SET value: a signed number or a string (each
    /// becomes a parameter) or `NULL` (kept as text).
    fn value(&mut self) -> Option<()> {
        let first = self.peek()?;
        let start = self.pos;
        if first == b'\'' {
            let value = self.string()?;
            self.slot(start, self.pos, value)
        } else if first.is_ascii_alphabetic() {
            self.keyword("null")
        } else {
            let (start, end, value) = self.signed_number()?;
            self.slot(start, end, value)
        }
    }

    /// `WHERE k = int`: returns `k`.
    fn key_filter(&mut self) -> Option<&'a str> {
        self.keyword("where")?;
        let key = self.identifier()?;
        self.equals()?;
        self.skip_whitespace();
        let (start, end, value) = self.signed_number()?;
        if !matches!(value, SqliteValue::Integer(_)) {
            return None;
        }
        self.slot(start, end, value)?;
        Some(key)
    }

    /// Cold helper for `AND k = int` terms on aggregate-only SELECTs.
    #[cold]
    fn key_term(&mut self) -> Option<&'a str> {
        let key = self.identifier()?;
        self.equals()?;
        self.skip_whitespace();
        let (start, end, value) = self.signed_number()?;
        if !matches!(value, SqliteValue::Integer(_)) {
            return None;
        }
        self.slot(start, end, value)?;
        Some(key)
    }

    /// Cold helper for one aggregate item `agg(* | col)` once `name` is read
    /// and the next byte is `(` (bd-dyt2n).
    #[cold]
    #[inline(never)]
    fn aggregate_args(&mut self, name: &'a str) -> Option<()> {
        if !RESULT_AGGREGATES
            .iter()
            .any(|aggregate| name.eq_ignore_ascii_case(aggregate))
        {
            return None;
        }
        self.punctuation(b'(')?;
        if self.peek()? == b'*' {
            if !name.eq_ignore_ascii_case("count") {
                return None;
            }
            self.pos += 1;
        } else {
            self.identifier()?;
        }
        self.punctuation(b')')
    }

    /// Finish scanning an aggregate-only SELECT:
    /// `SELECT agg, ... FROM t WHERE k = int [AND k = int ...]`.
    ///
    /// Kept cold and out-of-line so one-key column/star SELECTs stay on the
    /// exact `key_filter` fast path with zero added allocations or moves
    /// (bd-dyt2n / bd-w4pr1.13.18).
    #[cold]
    #[inline(never)]
    fn finish_aggregate_select(
        mut self,
        first: &'a str,
    ) -> Result<ParameterizedLiteralStatement<'a>, String> {
        if self.aggregate_args(first).is_none() {
            return Err(self.out);
        }
        while self.peek() == Some(b',') {
            self.pos += 1;
            let Some(name) = self.identifier() else {
                return Err(self.out);
            };
            // A bare column beside an aggregate reports a row the plan
            // chooses, so any non-aggregate result item refuses the statement.
            if self.peek() != Some(b'(') {
                return Err(self.out);
            }
            if self.aggregate_args(name).is_none() {
                return Err(self.out);
            }
        }
        if self.keyword("from").is_none() {
            return Err(self.out);
        }
        let Some(table) = self.identifier() else {
            return Err(self.out);
        };
        let Some(first_key) = self.key_filter() else {
            return Err(self.out);
        };
        let mut keys: Cow<'a, str> = Cow::Borrowed(first_key);
        // Further terms are `AND k = int`; any other word after a term
        // (OR, ORDER, LIMIT, GROUP, ...) refuses the statement.
        while self
            .peek()
            .is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_')
        {
            if self.keyword("and").is_none() {
                return Err(self.out);
            }
            let Some(next_key) = self.key_term() else {
                return Err(self.out);
            };
            let owned = keys.to_mut();
            owned.push(',');
            owned.push_str(next_key);
        }
        // Inline the finish tail so `Scan::finish` keeps a single hot call site.
        if self.peek() == Some(b';') {
            self.pos += 1;
        }
        if self.peek().is_some() || self.params.is_empty() {
            return Err(self.out);
        }
        let Some(tail) = self.sql.get(self.copied_to..) else {
            return Err(self.out);
        };
        self.out.push_str(tail);
        Ok(ParameterizedLiteralStatement {
            kind: LiteralStatementKind::AggregateSelect,
            sql: self.out,
            params: self.params,
            table,
            key_column: Some(keys),
            slots: self.slots,
        })
    }

    fn insert(&mut self) -> Option<&'a str> {
        self.keyword("into")?;
        let table = self.identifier()?;
        if self.peek()? == b'(' {
            self.pos += 1;
            loop {
                self.identifier()?;
                if self.peek()? == b',' {
                    self.pos += 1;
                } else {
                    break;
                }
            }
            self.punctuation(b')')?;
        }
        self.keyword("values")?;
        // One row only: a multi-row VALUES list has its own batch lane on the
        // text path, and its text would differ with every row count anyway.
        self.punctuation(b'(')?;
        loop {
            self.value()?;
            if self.peek()? == b',' {
                self.pos += 1;
            } else {
                break;
            }
        }
        self.punctuation(b')')?;
        Some(table)
    }

    fn update(&mut self) -> Option<(&'a str, &'a str)> {
        let table = self.identifier()?;
        self.keyword("set")?;
        loop {
            self.identifier()?;
            self.equals()?;
            let first = self.peek()?;
            if first.is_ascii_alphabetic() || first == b'_' {
                let word = self.word()?;
                if word.eq_ignore_ascii_case("null") {
                    // `c = NULL` stays as text.
                } else if TokenKind::lookup_keyword(word).is_some() {
                    return None;
                } else if matches!(self.peek(), Some(b'+' | b'-')) {
                    // `c = c2 +/- number`: the operator stays.
                    self.pos += 1;
                    self.skip_whitespace();
                    let start = self.pos;
                    let value = self.unsigned_number(false)?;
                    self.slot(start, self.pos, value)?;
                }
            } else {
                self.value()?;
            }
            if self.peek()? == b',' {
                self.pos += 1;
            } else {
                break;
            }
        }
        let key = self.key_filter()?;
        Some((table, key))
    }

    fn delete(&mut self) -> Option<(&'a str, &'a str)> {
        self.keyword("from")?;
        let table = self.identifier()?;
        let key = self.key_filter()?;
        Some((table, key))
    }

    /// Accept the end of the statement and complete the rewritten text. A
    /// statement with no parameter to replace is left to the text path.
    #[inline]
    fn finish(&mut self) -> Option<()> {
        if self.peek() == Some(b';') {
            self.pos += 1;
        }
        if self.peek().is_some() || self.params.is_empty() {
            return None;
        }
        self.out.push_str(self.sql.get(self.copied_to..)?);
        Some(())
    }
}

/// The same recognition built on the SQL lexer's own tokens. It is what the
/// byte scan above must agree with wherever the scan accepts a statement, and
/// it accepts more (comments, hex, exponents, blobs); it costs several times
/// as much, which is why it is only the yardstick.
#[cfg(test)]
mod lexer_reference {
    use fsqlite_parser::lexer::Lexer;
    use fsqlite_parser::{Token, TokenKind};
    use fsqlite_types::value::SqliteValue;

    use super::{MAX_LITERAL_PARAMETERS, RESULT_AGGREGATES};

    /// What the reference makes of a statement it recognizes.
    #[derive(Debug, PartialEq)]
    pub(super) struct Recognized {
        pub(super) sql: String,
        pub(super) params: Vec<SqliteValue>,
        pub(super) table: String,
        pub(super) key_column: Option<String>,
        pub(super) is_aggregate: bool,
    }

    pub(super) fn parameterize(sql: &str) -> Option<Recognized> {
        if u32::try_from(sql.len()).is_err() {
            return None;
        }
        let mut matcher = Matcher::new(sql);
        let (table, key_column, is_aggregate) = match matcher.current.kind {
            TokenKind::KwInsert => (matcher.insert()?, None, false),
            TokenKind::KwSelect => {
                let (table, key, agg) = matcher.select()?;
                (table, Some(key), agg)
            }
            TokenKind::KwUpdate => {
                let (table, key) = matcher.update()?;
                (table, Some(key), false)
            }
            TokenKind::KwDelete => {
                let (table, key) = matcher.delete()?;
                (table, Some(key), false)
            }
            _ => return None,
        };
        let (sql, params) = matcher.finish()?;
        Some(Recognized {
            sql,
            params,
            table,
            key_column,
            is_aggregate,
        })
    }

    struct Matcher<'a> {
        sql: &'a str,
        lexer: Lexer<'a>,
        current: Token,
        out: String,
        copied_to: usize,
        params: Vec<SqliteValue>,
    }

    impl<'a> Matcher<'a> {
        fn new(sql: &'a str) -> Self {
            let mut lexer = Lexer::new(sql);
            let current = lexer.next_token();
            Self {
                sql,
                lexer,
                current,
                out: String::with_capacity(sql.len()),
                copied_to: 0,
                params: Vec::new(),
            }
        }

        fn advance(&mut self) {
            self.current = self.lexer.next_token();
        }

        fn eat(&mut self, matches: impl FnOnce(&TokenKind) -> bool) -> Option<()> {
            if matches(&self.current.kind) {
                self.advance();
                Some(())
            } else {
                None
            }
        }

        fn identifier(&mut self) -> Option<String> {
            let TokenKind::Id(name) = &self.current.kind else {
                return None;
            };
            let name = name.to_string();
            self.advance();
            Some(name)
        }

        fn slot(&mut self, start: u32, end: u32, value: SqliteValue) -> Option<()> {
            if self.params.len() >= MAX_LITERAL_PARAMETERS {
                return None;
            }
            let (start, end) = (start as usize, end as usize);
            self.out.push_str(self.sql.get(self.copied_to..start)?);
            self.params.push(value);
            self.out.push('?');
            self.out.push_str(&self.params.len().to_string());
            self.copied_to = end;
            Some(())
        }

        fn signed_number(&mut self) -> Option<(u32, u32, SqliteValue)> {
            let start = self.current.span.start;
            let negative = match self.current.kind {
                TokenKind::Minus => {
                    self.advance();
                    true
                }
                TokenKind::Plus => {
                    self.advance();
                    false
                }
                _ => false,
            };
            let value = match self.current.kind {
                TokenKind::Integer(value) => SqliteValue::Integer(if negative {
                    value.checked_neg()?
                } else {
                    value
                }),
                TokenKind::Float(value) if value.is_finite() => {
                    SqliteValue::Float(if negative { -value } else { value })
                }
                _ => return None,
            };
            let end = self.current.span.end;
            self.advance();
            Some((start, end, value))
        }

        fn value(&mut self) -> Option<()> {
            match &self.current.kind {
                TokenKind::KwNull => {
                    self.advance();
                    Some(())
                }
                TokenKind::String(text) => {
                    let value = SqliteValue::from(text.as_str());
                    let (start, end) = (self.current.span.start, self.current.span.end);
                    self.advance();
                    self.slot(start, end, value)
                }
                TokenKind::Blob(bytes) => {
                    let value = SqliteValue::from(bytes.clone());
                    let (start, end) = (self.current.span.start, self.current.span.end);
                    self.advance();
                    self.slot(start, end, value)
                }
                _ => {
                    let (start, end, value) = self.signed_number()?;
                    self.slot(start, end, value)
                }
            }
        }

        fn key_term(&mut self) -> Option<String> {
            let key = self.identifier()?;
            self.eat(|kind| matches!(kind, TokenKind::Eq))?;
            let (start, end, value) = self.signed_number()?;
            if !matches!(value, SqliteValue::Integer(_)) {
                return None;
            }
            self.slot(start, end, value)?;
            Some(key)
        }

        fn key_filter(&mut self) -> Option<String> {
            self.eat(|kind| matches!(kind, TokenKind::KwWhere))?;
            self.key_term()
        }

        fn result_column(&mut self) -> Option<bool> {
            let name = self.identifier()?;
            if !matches!(self.current.kind, TokenKind::LeftParen) {
                return Some(false);
            }
            if !RESULT_AGGREGATES
                .iter()
                .any(|aggregate| name.eq_ignore_ascii_case(aggregate))
            {
                return None;
            }
            self.advance();
            if matches!(self.current.kind, TokenKind::Star) {
                if !name.eq_ignore_ascii_case("count") {
                    return None;
                }
                self.advance();
            } else {
                self.identifier()?;
            }
            self.eat(|kind| matches!(kind, TokenKind::RightParen))?;
            Some(true)
        }

        fn insert(&mut self) -> Option<String> {
            self.eat(|kind| matches!(kind, TokenKind::KwInsert))?;
            self.eat(|kind| matches!(kind, TokenKind::KwInto))?;
            let table = self.identifier()?;
            if matches!(self.current.kind, TokenKind::LeftParen) {
                self.advance();
                loop {
                    self.identifier()?;
                    if matches!(self.current.kind, TokenKind::Comma) {
                        self.advance();
                    } else {
                        break;
                    }
                }
                self.eat(|kind| matches!(kind, TokenKind::RightParen))?;
            }
            self.eat(|kind| matches!(kind, TokenKind::KwValues))?;
            self.eat(|kind| matches!(kind, TokenKind::LeftParen))?;
            loop {
                self.value()?;
                if matches!(self.current.kind, TokenKind::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            self.eat(|kind| matches!(kind, TokenKind::RightParen))?;
            Some(table)
        }

        fn select(&mut self) -> Option<(String, String, bool)> {
            self.eat(|kind| matches!(kind, TokenKind::KwSelect))?;
            let mut is_aggregate = false;
            if matches!(self.current.kind, TokenKind::Star) {
                self.advance();
            } else {
                is_aggregate = self.result_column()?;
                while matches!(self.current.kind, TokenKind::Comma) {
                    self.advance();
                    if self.result_column()? != is_aggregate {
                        return None;
                    }
                }
            }
            self.eat(|kind| matches!(kind, TokenKind::KwFrom))?;
            let table = self.identifier()?;
            let mut keys = self.key_filter()?;
            if is_aggregate {
                while matches!(self.current.kind, TokenKind::KwAnd) {
                    self.advance();
                    keys.push(',');
                    keys.push_str(&self.key_term()?);
                }
            }
            Some((table, keys, is_aggregate))
        }

        fn update(&mut self) -> Option<(String, String)> {
            self.eat(|kind| matches!(kind, TokenKind::KwUpdate))?;
            let table = self.identifier()?;
            self.eat(|kind| matches!(kind, TokenKind::KwSet))?;
            loop {
                self.identifier()?;
                self.eat(|kind| matches!(kind, TokenKind::Eq))?;
                if matches!(self.current.kind, TokenKind::Id(_)) {
                    self.advance();
                    if matches!(self.current.kind, TokenKind::Plus | TokenKind::Minus) {
                        self.advance();
                        let (start, end) = (self.current.span.start, self.current.span.end);
                        let value = match self.current.kind {
                            TokenKind::Integer(value) => SqliteValue::Integer(value),
                            TokenKind::Float(value) if value.is_finite() => {
                                SqliteValue::Float(value)
                            }
                            _ => return None,
                        };
                        self.advance();
                        self.slot(start, end, value)?;
                    }
                } else {
                    self.value()?;
                }
                if matches!(self.current.kind, TokenKind::Comma) {
                    self.advance();
                } else {
                    break;
                }
            }
            let key = self.key_filter()?;
            Some((table, key))
        }

        fn delete(&mut self) -> Option<(String, String)> {
            self.eat(|kind| matches!(kind, TokenKind::KwDelete))?;
            self.eat(|kind| matches!(kind, TokenKind::KwFrom))?;
            let table = self.identifier()?;
            let key = self.key_filter()?;
            Some((table, key))
        }

        fn finish(mut self) -> Option<(String, Vec<SqliteValue>)> {
            if matches!(self.current.kind, TokenKind::Semicolon) {
                self.advance();
            }
            if !matches!(self.current.kind, TokenKind::Eof) || self.params.is_empty() {
                return None;
            }
            self.out.push_str(self.sql.get(self.copied_to..)?);
            Some((self.out, self.params))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rewritten(sql: &str) -> Option<(String, Vec<SqliteValue>)> {
        parameterize_literal_statement(sql)
            .map(|statement| (statement.sql, statement.params.into_vec()))
    }

    #[test]
    fn insert_literals_become_numbered_parameters_and_null_stays_text() {
        let statement = parameterize_literal_statement(
            "INSERT INTO t(a, b, c, d) VALUES (7, -2.5, 'it''s', NULL);",
        )
        .expect("recognized");
        assert_eq!(statement.kind, LiteralStatementKind::Insert);
        assert_eq!(statement.table, "t");
        assert_eq!(statement.key_column, None);
        assert_eq!(
            statement.sql,
            "INSERT INTO t(a, b, c, d) VALUES (?1, ?2, ?3, NULL);"
        );
        assert_eq!(
            statement.params.as_slice(),
            &[
                SqliteValue::Integer(7),
                SqliteValue::Float(-2.5),
                SqliteValue::from("it's"),
            ]
        );
    }

    #[test]
    fn statements_differing_only_in_literals_share_one_text() {
        let first = rewritten("INSERT INTO e(w,s) VALUES(1,'p-1-1')").expect("recognized");
        let second = rewritten("INSERT INTO e(w,s) VALUES(987654,'a much longer payload')")
            .expect("recognized");
        assert_eq!(first.0, second.0);
        assert_eq!(first.0, "INSERT INTO e(w,s) VALUES(?1,?2)");
        assert_ne!(first.1, second.1);
    }

    #[test]
    fn whitespace_is_copied_verbatim() {
        let (sql, params) =
            rewritten("  insert\tINTO t\nVALUES ( +3 , - 4 , 'a' ) ;\n").expect("recognized");
        assert_eq!(sql, "  insert\tINTO t\nVALUES ( ?1 , ?2 , ?3 ) ;\n");
        assert_eq!(
            params,
            vec![
                SqliteValue::Integer(3),
                SqliteValue::Integer(-4),
                SqliteValue::from("a"),
            ]
        );
    }

    #[test]
    fn aggregate_selects_with_anded_keys_parameterize_every_key() {
        let select = parameterize_literal_statement(
            "SELECT count(*), sum(val) FROM s WHERE g = 919 AND h = -31;",
        )
        .expect("recognized");
        assert_eq!(select.kind, LiteralStatementKind::AggregateSelect);
        assert_eq!(select.table, "s");
        assert_eq!(
            select.sql,
            "SELECT count(*), sum(val) FROM s WHERE g = ?1 AND h = ?2;"
        );
        assert_eq!(
            select.params.as_slice(),
            &[SqliteValue::Integer(919), SqliteValue::Integer(-31)]
        );
        assert_eq!(select.key_column.as_deref(), Some("g,h"));

        let (sql, params) = rewritten(
            "select COUNT ( * ) , Total(v),avg(v), min(v), MAX(v), count(v) from t \
             where a=1 and b = 2 AND id =+3",
        )
        .expect("recognized");
        assert_eq!(
            sql,
            "select COUNT ( * ) , Total(v),avg(v), min(v), MAX(v), count(v) from t \
             where a=?1 and b = ?2 AND id =?3"
        );
        assert_eq!(
            params,
            vec![
                SqliteValue::Integer(1),
                SqliteValue::Integer(2),
                SqliteValue::Integer(3),
            ]
        );

        let single = parameterize_literal_statement("SELECT count(*) FROM t WHERE id = 1")
            .expect("recognized");
        assert_eq!(single.kind, LiteralStatementKind::AggregateSelect);
        assert_eq!(single.key_column.as_deref(), Some("id"));

        // Repeated keys are kept in text order so admission can refuse them.
        let repeated =
            parameterize_literal_statement("SELECT count(*) FROM t WHERE a = 1 AND a = 2")
                .expect("recognized");
        assert_eq!(repeated.kind, LiteralStatementKind::AggregateSelect);
        assert_eq!(repeated.key_column.as_deref(), Some("a,a"));
        assert_eq!(
            repeated.sql,
            "SELECT count(*) FROM t WHERE a = ?1 AND a = ?2"
        );
    }

    #[test]
    fn key_lookups_parameterize_the_integer_key_only() {
        let select =
            parameterize_literal_statement("SELECT a, b FROM t WHERE id = 42").expect("recognized");
        assert_eq!(select.kind, LiteralStatementKind::Select);
        assert_eq!(select.table, "t");
        assert_eq!(select.sql, "SELECT a, b FROM t WHERE id = ?1");
        assert_eq!(select.params.as_slice(), &[SqliteValue::Integer(42)]);
        assert_eq!(select.key_column.as_deref(), Some("id"));

        let star = rewritten("SELECT * FROM t WHERE id = -1;").expect("recognized");
        assert_eq!(star.0, "SELECT * FROM t WHERE id = ?1;");
        assert_eq!(star.1, vec![SqliteValue::Integer(-1)]);

        let delete =
            parameterize_literal_statement("DELETE FROM t WHERE id = 9").expect("recognized");
        assert_eq!(delete.kind, LiteralStatementKind::Delete);
        assert_eq!(delete.key_column.as_deref(), Some("id"));
        assert_eq!(delete.sql, "DELETE FROM t WHERE id = ?1");

        let update = parameterize_literal_statement(
            "UPDATE t SET a = a + 1, b = 'x', c = d, e = NULL, f = g - 0.5 WHERE id = 5",
        )
        .expect("recognized");
        assert_eq!(update.kind, LiteralStatementKind::Update);
        assert_eq!(update.key_column.as_deref(), Some("id"));
        assert_eq!(
            update.sql,
            "UPDATE t SET a = a + ?1, b = ?2, c = d, e = NULL, f = g - ?3 WHERE id = ?4"
        );
        assert_eq!(
            update.params.as_slice(),
            &[
                SqliteValue::Integer(1),
                SqliteValue::from("x"),
                SqliteValue::Float(0.5),
                SqliteValue::Integer(5),
            ]
        );
    }

    /// Statements the scan must leave to the text path.
    const LEFT_AS_TEXT: &[&str] = &[
        // Values SQLite reads differently from a bound parameter: too large
        // for i64 is a REAL, and the negated form is the integer i64::MIN.
        "INSERT INTO t VALUES (9223372036854775808)",
        "INSERT INTO t VALUES (-9223372036854775808)",
        // A sign applies to numbers only.
        "INSERT INTO t VALUES (-'5')",
        "INSERT INTO t VALUES (-NULL)",
        // Number spellings the scan does not read.
        "INSERT INTO t VALUES (0x10)",
        "INSERT INTO t VALUES (1e3)",
        "INSERT INTO t VALUES (1.5e3)",
        "INSERT INTO t VALUES (.5)",
        "INSERT INTO t VALUES (5.)",
        "INSERT INTO t VALUES (1_000)",
        "INSERT INTO t VALUES (12abc)",
        "INSERT INTO t VALUES (1.2.3)",
        "INSERT INTO t VALUES (x'00ff')",
        // Comments.
        "INSERT /* why */ INTO t VALUES (1)",
        "INSERT INTO t VALUES (1) -- tail",
        "INSERT INTO t VALUES (1 /* one */)",
        "INSERT INTO t VALUES (- -1)",
        "INSERT INTO t VALUES (--1\n)",
        // Nothing to parameterize.
        "INSERT INTO t VALUES (NULL)",
        "SELECT a FROM t",
        // Expressions, functions, subqueries, parameters already present.
        "INSERT INTO t VALUES (1 + 2)",
        "INSERT INTO t VALUES (abs(1))",
        "INSERT INTO t VALUES ((SELECT 1))",
        "INSERT INTO t VALUES (?1, 2)",
        "INSERT INTO t VALUES (:a, 2)",
        "INSERT INTO t VALUES (true)",
        "INSERT INTO t SELECT 1",
        "INSERT INTO t DEFAULT VALUES",
        // A multi-row VALUES list keeps its batch lane.
        "INSERT INTO t VALUES (1,'a'),(2,'b')",
        // Clauses whose handling depends on more than the values.
        "INSERT OR REPLACE INTO t VALUES (1)",
        "REPLACE INTO t VALUES (1)",
        "INSERT INTO t VALUES (1) ON CONFLICT DO NOTHING",
        "INSERT INTO t VALUES (1) RETURNING a",
        "INSERT INTO main.t VALUES (1)",
        "INSERT INTO t AS x VALUES (1)",
        "WITH c AS (SELECT 1) INSERT INTO t VALUES (1)",
        // Quoted names keep double-quoted-string handling on the text path.
        "INSERT INTO \"t\" VALUES (1)",
        "INSERT INTO t(\"a\") VALUES (1)",
        "INSERT INTO t VALUES (\"x\")",
        "INSERT INTO [t] VALUES (1)",
        "INSERT INTO `t` VALUES (1)",
        // Names the lexer reads as keywords, or as longer than they look.
        "INSERT INTO t(key) VALUES (1)",
        "INSERT INTO order VALUES (1)",
        "INSERT INTO t\u{e9} VALUES (1)",
        "INSERT INTO t(a\u{e9}) VALUES (1)",
        "INSERT INTO t$ VALUES (1)",
        "SELECT a FROM t WHERE index = 1",
        // Result expressions and anything that orders or limits.
        "SELECT 1 FROM t WHERE id = 1",
        "SELECT a AS b FROM t WHERE id = 1",
        "SELECT a + 1 FROM t WHERE id = 1",
        "SELECT DISTINCT a FROM t WHERE id = 1",
        "SELECT a FROM t WHERE id = 1 ORDER BY 1",
        "SELECT a FROM t WHERE id = 1 LIMIT 1",
        "SELECT a FROM t, u WHERE id = 1",
        // Non-aggregate multi-key SELECT stays on the text path so one-key
        // column SELECTs keep their exact zero-overhead key_filter fast path.
        "SELECT a FROM t WHERE id = 1 AND a = 2",
        "SELECT * FROM t WHERE a = 1 AND b = 2",
        "SELECT a FROM t WHERE id > 1",
        // Functions other than plain aggregates of one column, bare columns
        // beside aggregates, and non-AND clauses (bd-dyt2n / bd-w4pr1.13.18).
        "SELECT abs(a) FROM t WHERE id = 1",
        "SELECT sum(*) FROM t WHERE id = 1",
        "SELECT count() FROM t WHERE id = 1",
        "SELECT count(DISTINCT a) FROM t WHERE id = 1",
        "SELECT max(a, b) FROM t WHERE id = 1",
        "SELECT sum(a + 1) FROM t WHERE id = 1",
        "SELECT sum(a) AS s FROM t WHERE id = 1",
        "SELECT a, count(*) FROM t WHERE id = 1",
        "SELECT a, b, count(*) FROM t WHERE id = 1",
        "SELECT count(*), a FROM t WHERE a = 1 AND b = 2",
        "SELECT id, b, c, count(*) FROM t WHERE a = 5 AND n = 2",
        "SELECT *, count(*) FROM t WHERE id = 1",
        "SELECT count(*) FROM t WHERE a = 1 OR b = 2",
        "SELECT count(*) FROM t WHERE a = 1 AND b = 'x'",
        "SELECT count(*) FROM t WHERE a = 1 AND b = 2.5",
        "SELECT count(*) FROM t WHERE a = 1 AND b = NULL",
        "SELECT count(*) FROM t WHERE a = 1 AND b > 2",
        "SELECT count(*) FROM t WHERE a = 1 AND",
        "SELECT count(*) FROM t WHERE a = 1 AND b = 2 ORDER BY a",
        "SELECT count(*) FROM t WHERE a = 1 AND b = 2 GROUP BY a",
        "SELECT count(*) FROM t WHERE a = 1 AND (b = 2)",
        "SELECT count(*) FROM t WHERE a = 1 AND NOT b = 2",
        "SELECT a FROM t WHERE id == 1",
        "SELECT a FROM t WHERE 1 = id",
        // A key that is not a plain integer.
        "SELECT a FROM t WHERE id = '1'",
        "SELECT a FROM t WHERE id = 1.0",
        "SELECT a FROM t WHERE id = NULL",
        "DELETE FROM t WHERE id = 1 RETURNING a",
        "DELETE FROM t",
        "UPDATE t SET a = 1",
        "UPDATE OR IGNORE t SET a = 1 WHERE id = 1",
        "UPDATE t SET a = a * 2 WHERE id = 1",
        "UPDATE t SET a = a + b WHERE id = 1",
        "UPDATE t SET a = a - -1 WHERE id = 1",
        "UPDATE t SET a = select WHERE id = 1",
        "UPDATE t SET (a, b) = (1, 2) WHERE id = 1",
        // More than one statement, or text after the statement.
        "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2)",
        "INSERT INTO t VALUES (1);;",
        "INSERT INTO t VALUES (1) garbage",
        // Not a statement this module looks at.
        "BEGIN",
        "",
        "   ",
        "INSERT INTO t VALUES ('unterminated",
        "INSERT INTO t VALUES ('a' 'b')",
    ];

    #[test]
    fn every_other_shape_stays_text() {
        for sql in LEFT_AS_TEXT {
            assert_eq!(rewritten(sql), None, "{sql}");
        }
    }

    #[test]
    fn a_row_past_the_parameter_cap_stays_text() {
        let at_cap = format!(
            "INSERT INTO t VALUES ({})",
            vec!["1"; MAX_LITERAL_PARAMETERS].join(",")
        );
        assert_eq!(
            rewritten(&at_cap).map(|(_, params)| params.len()),
            Some(MAX_LITERAL_PARAMETERS)
        );
        let past_cap = format!(
            "INSERT INTO t VALUES ({})",
            vec!["1"; MAX_LITERAL_PARAMETERS + 1].join(",")
        );
        assert_eq!(rewritten(&past_cap), None);
    }

    #[test]
    fn offsets_in_the_rewritten_text_map_back_to_the_text_as_written() {
        let original = "INSERT INTO t(a, b) VALUES (12345, 'x''y') ;";
        let statement = parameterize_literal_statement(original).expect("recognized");
        assert_eq!(statement.sql, "INSERT INTO t(a, b) VALUES (?1, ?2) ;");
        let at = |needle: &str, text: &str| {
            u32::try_from(text.find(needle).expect("present")).expect("fits")
        };
        let rewritten = statement.sql.as_str();
        // Before the first parameter nothing moves.
        assert_eq!(
            statement.original_offset(at("VALUES", rewritten)),
            at("VALUES", original)
        );
        // A parameter, and any byte inside it, is the start of its literal.
        assert_eq!(
            statement.original_offset(at("?1", rewritten)),
            at("12345", original)
        );
        assert_eq!(
            statement.original_offset(at("?1", rewritten) + 1),
            at("12345", original)
        );
        assert_eq!(
            statement.original_offset(at("?2", rewritten)),
            at("'x''y'", original)
        );
        // Text after a parameter moves by the lengths replaced before it; an
        // offset handed back unchanged would point into the middle of a literal.
        assert_eq!(
            statement.original_offset(at(", ?2", rewritten)),
            at(", 'x", original)
        );
        assert_eq!(
            statement.original_offset(at(") ;", rewritten)),
            at(") ;", original)
        );
        assert_eq!(
            statement.original_offset(u32::try_from(rewritten.len()).expect("fits")),
            u32::try_from(original.len()).expect("fits")
        );
    }

    /// The scan's answer for `sql` is the lexer-built matcher's, and every
    /// offset in the rewritten text maps back to the byte it was copied from
    /// (or, inside a parameter, to the start of the literal it replaced).
    fn assert_agrees_with_the_lexer(sql: &str, scanned: &ParameterizedLiteralStatement<'_>) {
        let reference = lexer_reference::parameterize(sql)
            .unwrap_or_else(|| panic!("the lexer refuses what the scan accepts: {sql}"));
        assert_eq!(
            (
                scanned.sql.as_str(),
                scanned.params.as_slice(),
                scanned.table,
                scanned.key_column.as_deref(),
                scanned.kind == LiteralStatementKind::AggregateSelect
            ),
            (
                reference.sql.as_str(),
                reference.params.as_slice(),
                reference.table.as_str(),
                reference.key_column.as_deref(),
                reference.is_aggregate
            ),
            "the scan and the lexer disagree on: {sql}"
        );
        let rewritten = scanned.sql.as_bytes();
        let original = sql.as_bytes();
        for offset in 0..=rewritten.len() {
            let mapped = usize::try_from(
                scanned.original_offset(u32::try_from(offset).expect("fits")),
            )
            .expect("fits");
            let parameter = scanned
                .slots
                .iter()
                .find(|slot| (slot.rewritten_start..slot.rewritten_end).contains(&offset));
            match parameter {
                Some(slot) => assert_eq!(mapped, slot.original_start, "{sql} at {offset}"),
                None => assert_eq!(
                    original.get(mapped),
                    rewritten.get(offset),
                    "{sql} at {offset}"
                ),
            }
        }
    }

    #[test]
    fn the_scan_agrees_with_the_lexer_wherever_it_accepts() {
        // Pieces combined into a few thousand statements: every pairing of a
        // layout with a value spelling, in each statement shape. Whatever the
        // scan accepts, the matcher built on the lexer's own tokens must
        // accept with the same text, the same values and the same names. A
        // scan that read a token differently from the lexer (an identifier
        // boundary, a doubled quote, a sign, a float) would differ here.
        let values = [
            "0",
            "7",
            "-7",
            "+7",
            "- 7",
            "9223372036854775807",
            "-9223372036854775807",
            "9223372036854775808",
            "007",
            "1.5",
            "-0.25",
            "+10.0",
            "0.0",
            "-0.0",
            "123456789.123456789",
            "''",
            "'a'",
            "'it''s'",
            "''''",
            "'semi;colon -- not a comment /* nor this */'",
            "'caf\u{e9} \u{1f600}'",
            "' ? ?1 '",
            "NULL",
            "null",
            "1e3",
            "0x1F",
            ".5",
            "5.",
            "x'00'",
            "1 + 1",
            "a",
            "'a' 'b'",
            "'open",
            "--1",
            "1_000",
            "12ab",
            "1.2.3",
            "TRUE",
        ];
        let layouts: [(&str, &str, &str); 5] = [
            ("INSERT INTO t(a, b) VALUES (", ", ", ")"),
            ("insert into T (a,b) values(", ",", ");"),
            ("  INSERT\tINTO t\nVALUES\n(\n", "\n,\n", "\n)\n;\n"),
            ("UPDATE t SET a = ", ", b = ", " WHERE id = 3"),
            ("UPDATE t SET a = a + 1, b = ", ", c = d - 2.5, e = ", " WHERE id = -3;"),
        ];
        let mut accepted = 0;
        let mut compared = 0;
        for (head, between, tail) in layouts {
            for first in values {
                for second in values {
                    let sql = format!("{head}{first}{between}{second}{tail}");
                    compared += 1;
                    if let Some(scanned) = parameterize_literal_statement(&sql) {
                        accepted += 1;
                        assert_agrees_with_the_lexer(&sql, &scanned);
                    }
                }
            }
        }
        let keys = ["0", "5", "-5", "+5", "- 5", "9223372036854775807", "9223372036854775808", "1.0", "'5'", "5 ", "5;", "5 ;", "5 x", "05", "5e0", "NULL"];
        for head in [
            "SELECT a, b FROM t WHERE id = ",
            "SELECT * FROM t WHERE id=",
            "select a from t where rowid =",
            "DELETE FROM t WHERE id = ",
            "UPDATE t SET a = 'x' WHERE id = ",
            "SELECT count(*), sum(v) FROM t WHERE a = 1 AND id = ",
            "select min(a) , MAX( b ),c from t where a=2 and b =",
            "select min(a) , MAX( b ),count(c) from t where a=2 and b =",
            "SELECT a, b FROM t WHERE a = 1 AND b = ",
            "SELECT count ( * ) FROM t WHERE g = -5 AND h = 0 AND k = ",
            "SELECT total(x), avg(y), count(z) FROM t WHERE id = ",
            "SELECT sum(*) FROM t WHERE id = ",
            "SELECT count(*) FROM t WHERE a = 1 OR b = ",
        ] {
            for key in keys {
                let sql = format!("{head}{key}");
                compared += 1;
                if let Some(scanned) = parameterize_literal_statement(&sql) {
                    accepted += 1;
                    assert_agrees_with_the_lexer(&sql, &scanned);
                }
            }
        }
        // A key literal between two AND terms (bd-dyt2n / bd-w4pr1.13.18).
        for key in keys {
            for sql in [
                format!("SELECT count(*), sum(val) FROM s WHERE g = {key} AND h = 7"),
                format!("SELECT count(*) FROM t WHERE a = 1 AND b = {key} AND c = 3;"),
            ] {
                compared += 1;
                if let Some(scanned) = parameterize_literal_statement(&sql) {
                    accepted += 1;
                    assert_agrees_with_the_lexer(&sql, &scanned);
                }
            }
        }
        for sql in LEFT_AS_TEXT {
            compared += 1;
            assert!(parameterize_literal_statement(sql).is_none(), "{sql}");
        }
        assert!(
            accepted > 1_000 && compared > 2 * accepted,
            "the comparison covers accepted and refused statements alike: {accepted} of {compared}"
        );
    }

    #[test]
    fn bd_ih8ak_literal_params_multi_digit_slots_and_smallvec_spill_match_lexer() {
        let sql = "INSERT INTO wide_tbl VALUES (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 'twelve', -13.5, NULL, 14);";
        let scanned = parameterize_literal_statement(sql).expect("recognized");
        assert_agrees_with_the_lexer(sql, &scanned);
        assert_eq!(
            scanned.sql,
            "INSERT INTO wide_tbl VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, NULL, ?14);"
        );
        assert_eq!(scanned.params.len(), 14);
        assert!(scanned.params.spilled());
        assert_eq!(scanned.table, "wide_tbl");
        assert_eq!(scanned.key_column, None);
    }

    #[test]
    fn bd_ih8ak_l5v12_insert_template_fast_matcher_is_exact_bijection() {
        let seed = parameterize_literal_statement("INSERT INTO t VALUES(1, 3, 'row_1');")
            .expect("seed recognized");
        let segments = seed.template_segments().expect("segments");
        assert_eq!(segments.len(), 4);

        let mut params = SmallVec::new();
        let positive_cases = [
            "INSERT INTO t VALUES(2, 6, 'row_2');",
            "INSERT INTO t VALUES(999999999999999999, -42, 'it''s ''quoted''');",
            "INSERT INTO t VALUES(+ 7, - 3.25, 'café_λ');",
            "INSERT INTO t VALUES(9223372036854775807, 0, '');",
            "INSERT INTO t VALUES('swap_type', 12.5, 'long_string_exceeding_inline_smalltext_23_bytes');",
        ];
        for sql in positive_cases {
            let expected = parameterize_literal_statement(sql).expect(sql);
            assert_eq!(expected.sql, seed.sql, "{sql}");
            assert!(
                try_match_insert_template_fast(sql, &seed.sql, &segments, &mut params),
                "expected fast match for {sql}"
            );
            assert_eq!(params, expected.params, "{sql}");
        }

        let negative_cases = [
            "INSERT INTO t VALUES(1, NULL, 'row_1');",
            "INSERT INTO t VALUES(1, 3, 'row_1')",
            "INSERT INTO t VALUES (1, 3, 'row_1');",
            "INSERT INTO t VALUES(1, 3, 'row_1'); -- trailing comment",
            "INSERT INTO t VALUES(1, 3, 'row_1'); SELECT 1;",
            "INSERT INTO t VALUES(0x10, 3, 'row_1');",
            "INSERT INTO t VALUES(1e5, 3, 'row_1');",
            "INSERT INTO t VALUES(-9223372036854775808, 3, 'row_1');",
            "INSERT INTO t VALUES(9223372036854775808, 3, 'row_1');",
            "INSERT INTO t VALUES(1, 3, 'unterminated);",
            "INSERT INTO t VALUES(1, 3, 'a', 4);",
            "INSERT INTO t VALUES(?1, ?2, ?3);",
            "SELECT * FROM t WHERE id = 1;",
            "BEGIN;",
            "COMMIT;",
        ];
        for sql in negative_cases {
            assert!(
                !try_match_insert_template_fast(sql, &seed.sql, &segments, &mut params),
                "expected fast-match rejection for {sql}"
            );
        }

        // NULL-preserving template matches consecutive NULL inserts too.
        let null_seed = parameterize_literal_statement("INSERT INTO t VALUES(1, NULL, 'a');")
            .expect("null seed");
        let null_segments = null_seed.template_segments().expect("null segments");
        assert_eq!(null_segments.len(), 3);
        assert!(try_match_insert_template_fast(
            "INSERT INTO t VALUES(99, NULL, 'z');",
            &null_seed.sql,
            &null_segments,
            &mut params,
        ));
        assert_eq!(
            params.as_slice(),
            &[
                SqliteValue::Integer(99),
                SqliteValue::Text(SmallText::new("z")),
            ]
        );
        assert!(!try_match_insert_template_fast(
            "INSERT INTO t VALUES(99, 5, 'z');",
            &null_seed.sql,
            &null_segments,
            &mut params,
        ));
    }
}
