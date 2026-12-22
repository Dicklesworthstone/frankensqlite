//! Built-in aggregate functions (§13.4).
//!
//! Implements: avg, count, group_concat, string_agg, max, min, sum, total,
//! median, percentile, percentile_cont, percentile_disc.
//!
//! # NULL handling
//! All aggregate functions skip NULL values (except `count(*)` which counts
//! all rows). Empty-set behavior:
//! - avg / sum / max / min / median → NULL
//! - total → 0.0
//! - count → 0
#![allow(
    clippy::unnecessary_literal_bound,
    clippy::too_many_lines,
    clippy::cast_possible_truncation,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::match_same_arms,
    clippy::items_after_statements,
    clippy::float_cmp,
    clippy::cast_sign_loss,
    clippy::suboptimal_flops
)]

use std::any::Any;
use std::cmp::Ordering;

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::SqliteValue;
use fsqlite_types::value::check_rendered_length;

use crate::builtins::{statement_text_encoding, text_from_bytes};
use crate::{AggregateFunction, FunctionRegistry, TypedAggregateStep, WindowFunction};

impl TypedAggregateStep {
    /// Run one step of this built-in on its type-erased state, doing what the
    /// built-in's [`AggregateFunction::step`] does with `args`.
    ///
    /// Returns `false`, having changed nothing, when `state` is not this
    /// built-in's state or a one-argument step is given no argument; the
    /// caller then calls the function.
    #[inline]
    pub fn step(self, state: &mut (dyn Any + Send), args: &[SqliteValue]) -> bool {
        match self {
            Self::CountStar => match state.downcast_mut::<i64>() {
                Some(count) => {
                    *count += 1;
                    true
                }
                None => false,
            },
            Self::Count => match (state.downcast_mut::<i64>(), args.first()) {
                (Some(count), Some(value)) => {
                    if !value.is_null() {
                        *count += 1;
                    }
                    true
                }
                _ => false,
            },
            Self::Sum => match (state.downcast_mut::<SumState>(), args.first()) {
                (Some(sum), Some(value)) => {
                    sum.add_value(value);
                    true
                }
                _ => false,
            },
        }
    }
}

// ─── Kahan compensated summation ──────────────────────────────────────────

/// Kahan-Babuska-Neumaier compensated summation step.  Uses magnitude-aware
/// error term selection to match the precision behavior of C SQLite's
/// `kahanBabuskaNeumaierStep` aggregate helper.
#[inline]
fn kahan_add(sum: &mut f64, compensation: &mut f64, value: f64) {
    let s = *sum;
    let t = s + value;
    // Compensation is only meaningful for finite arithmetic. In particular,
    // inf - inf in the error term must not turn a valid infinite sum into NaN.
    // Opposite infinities still produce NaN, normalized to SQL NULL at output.
    if !t.is_finite() {
        *sum = t;
        *compensation = 0.0;
        return;
    }
    if s.abs() > value.abs() {
        *compensation += (s - t) + value;
    } else {
        *compensation += (value - t) + s;
    }
    *sum = t;
}

/// Preserve the low bits of an i64 when entering floating-point accumulation.
/// Removing 14 low bits leaves at most 49 significant bits, exactly representable
/// in f64. Subtracting the signed remainder is safe even for i64::MIN/MAX.
#[inline]
fn split_sum_integer(value: i64) -> (f64, f64) {
    if (-4_503_599_627_370_496..4_503_599_627_370_496).contains(&value) {
        (value as f64, 0.0)
    } else {
        let low = value % 16_384;
        ((value - low) as f64, low as f64)
    }
}

#[inline]
fn kahan_add_integer(sum: &mut f64, compensation: &mut f64, value: i64) {
    let (high, low) = split_sum_integer(value);
    kahan_add(sum, compensation, high);
    if low != 0.0 {
        kahan_add(sum, compensation, low);
    }
}

pub(crate) fn aggregate_float(value: f64) -> SqliteValue {
    if value.is_nan() {
        SqliteValue::Null
    } else {
        SqliteValue::Float(value)
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// avg(X)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone)]
pub struct AvgState {
    sum: SumState,
    count: i64,
}

pub struct AvgFunc;

impl AggregateFunction for AvgFunc {
    type State = AvgState;

    fn initial_state(&self) -> Self::State {
        AvgState {
            sum: SumFunc.initial_state(),
            count: 0,
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if state.sum.add_value(&args[0]) {
            state.count += 1;
        }
        Ok(())
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(state.sum.avg_result(state.count))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "avg"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// count(*) and count(X)
// ═══════════════════════════════════════════════════════════════════════════

/// `count(*)` — counts all rows including those with NULL values.
pub struct CountStarFunc;

impl AggregateFunction for CountStarFunc {
    type State = i64;

    fn initial_state(&self) -> Self::State {
        0
    }

    fn step(&self, state: &mut Self::State, _args: &[SqliteValue]) -> Result<()> {
        *state += 1;
        Ok(())
    }

    fn typed_step(&self) -> Option<TypedAggregateStep> {
        Some(TypedAggregateStep::CountStar)
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(state))
    }

    fn num_args(&self) -> i32 {
        0 // count(*) takes no column argument
    }

    fn name(&self) -> &str {
        "count"
    }
}

/// `count(X)` — counts non-NULL values of X.
pub struct CountFunc;

impl AggregateFunction for CountFunc {
    type State = i64;

    fn initial_state(&self) -> Self::State {
        0
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if !args[0].is_null() {
            *state += 1;
        }
        Ok(())
    }

    fn typed_step(&self) -> Option<TypedAggregateStep> {
        Some(TypedAggregateStep::Count)
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(SqliteValue::Integer(state))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "count"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// group_concat(X [, SEP])
// ═══════════════════════════════════════════════════════════════════════════

/// The text group_concat and string_agg build.
///
/// C SQLite appends `separator + value` for each non-NULL value (the separator
/// only before the second and later ones), taking the separator from *that
/// row's* argument, not a single global one. Kept as bytes, so a BLOB or
/// non-UTF-8 TEXT value or separator contributes its exact bytes, as in stock
/// (bd-w4pr1.18), and capped at the length limit as StrAccum is (bd-0f4rg).
/// Shared by the aggregate, the window function and the connection's
/// interpreted aggregate paths, so every group_concat builds the same bytes
/// (bd-zzb7q).
#[derive(Debug, Clone, Default)]
pub struct GroupConcatText {
    bytes: Vec<u8>,
    has_value: bool,
}

impl GroupConcatText {
    /// Append `value` unless it is NULL, after the row's `separator` when it
    /// is not the first value: `None` (no separator argument) is the default
    /// `,`, and a NULL separator adds nothing.
    ///
    /// # Errors
    ///
    /// [`FrankenError::TooBig`], appending nothing, when the grown text plus
    /// StrAccum's terminator would be past the length limit.
    pub fn push(&mut self, value: &SqliteValue, separator: Option<&SqliteValue>) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        // `None` for the first value, `Some(None)` for the default separator.
        let separator = self.has_value.then_some(separator);
        let default_separator = u64::from(matches!(separator, Some(None)));
        let parts = separator
            .flatten()
            .into_iter()
            .chain(std::iter::once(value));
        check_rendered_length(parts, self.bytes.len() as u64 + default_separator + 1)?;
        match separator {
            // A NULL separator's text bytes are empty.
            Some(Some(separator)) => self.bytes.extend_from_slice(&separator.text_bytes()),
            Some(None) => self.bytes.push(b','),
            None => {}
        }
        self.bytes.extend_from_slice(&value.text_bytes());
        self.has_value = true;
        Ok(())
    }

    /// The aggregate's value: TEXT holding the bytes, or NULL when no value
    /// was pushed.
    #[must_use]
    pub fn into_value(self) -> SqliteValue {
        if self.has_value {
            text_from_bytes(self.bytes)
        } else {
            SqliteValue::Null
        }
    }
}

pub struct GroupConcatState {
    text: GroupConcatText,
    /// The text grew past the length limit: SQLITE_TOOBIG at finalize, as
    /// StrAccum keeps the error (having dropped its text) until it is read.
    too_big: bool,
}

impl GroupConcatState {
    fn new() -> Self {
        Self {
            text: GroupConcatText::default(),
            too_big: false,
        }
    }
}

pub struct GroupConcatFunc;

impl AggregateFunction for GroupConcatFunc {
    type State = GroupConcatState;

    fn initial_state(&self) -> Self::State {
        GroupConcatState::new()
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if !state.too_big && state.text.push(&args[0], args.get(1)).is_err() {
            state.too_big = true;
            state.text = GroupConcatText::default();
        }
        Ok(())
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        if state.too_big {
            return Err(FrankenError::TooBig);
        }
        Ok(state.text.into_value())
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
        "group_concat"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// max(X) — aggregate, single arg
// ═══════════════════════════════════════════════════════════════════════════

pub struct AggMaxFunc;

impl AggregateFunction for AggMaxFunc {
    type State = Option<SqliteValue>;

    fn is_builtin_min_max(&self) -> bool {
        true
    }

    fn initial_state(&self) -> Self::State {
        None
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        let candidate = &args[0];
        match state {
            None => *state = Some(candidate.clone()),
            Some(current) => {
                if candidate.cmp_binary_in(current, statement_text_encoding()) == Ordering::Greater
                {
                    *state = Some(candidate.clone());
                }
            }
        }
        Ok(())
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(state.unwrap_or(SqliteValue::Null))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "max"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// min(X) — aggregate, single arg
// ═══════════════════════════════════════════════════════════════════════════

pub struct AggMinFunc;

impl AggregateFunction for AggMinFunc {
    type State = Option<SqliteValue>;

    fn is_builtin_min_max(&self) -> bool {
        true
    }

    fn initial_state(&self) -> Self::State {
        None
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if args[0].is_null() {
            return Ok(());
        }
        let candidate = &args[0];
        match state {
            None => *state = Some(candidate.clone()),
            Some(current) => {
                if candidate.cmp_binary_in(current, statement_text_encoding()) == Ordering::Less {
                    *state = Some(candidate.clone());
                }
            }
        }
        Ok(())
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(state.unwrap_or(SqliteValue::Null))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "min"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// sum(X)
// ═══════════════════════════════════════════════════════════════════════════

/// State for `sum()`: tracks whether all values are integers, the running
/// integer sum, and the float sum as fallback.  Uses Kahan compensated
/// summation for the float path to match C SQLite's precision.
///
/// This is the one SUM / TOTAL / AVG accumulator: an evaluator outside the
/// aggregate registry (a specialized plan, a fallback evaluator) sums through
/// it too, so every path keeps stock's exact-integer prefix, its split of
/// large integers and its handling of an infinite running sum (bd-k303k).
/// Equality lets a cached sum be compared with a rescan's (bd-44403).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SumState {
    int_sum: i64,
    float_sum: f64,
    float_compensation: f64,
    all_integer: bool,
    has_values: bool,
    overflowed: bool,
}

impl Default for SumState {
    fn default() -> Self {
        Self::new()
    }
}

impl SumState {
    /// An empty sum: SUM gives NULL, TOTAL 0.0, AVG NULL.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            int_sum: 0,
            float_sum: 0.0,
            float_compensation: 0.0,
            all_integer: true,
            has_values: false,
            overflowed: false,
        }
    }

    /// The state INTEGER inputs totalling `total` leave when no prefix of them
    /// overflowed; `None` means no non-NULL input.
    #[must_use]
    pub const fn from_exact_integer_sum(total: Option<i64>) -> Self {
        let mut state = Self::new();
        if let Some(total) = total {
            state.int_sum = total;
            state.has_values = true;
        }
        state
    }

    /// The exact total while every input was an INTEGER and no prefix of them
    /// overflowed (`Some(0)` before any input); `None` once a REAL input or an
    /// overflow has made the total approximate.
    #[must_use]
    pub const fn exact_integer_sum(&self) -> Option<i64> {
        if self.all_integer && !self.overflowed {
            Some(self.int_sum)
        } else {
            None
        }
    }

    /// Return whether a non-NULL input was accumulated. SUM, TOTAL and AVG
    /// share both numeric coercion and the exact-integer prefix; AVG alone
    /// counts inputs, and SUM alone reports an all-integer overflow.
    ///
    /// INTEGER and REAL are taken as they are (`to_sum_numeric_value` returns
    /// them unchanged); only TEXT and BLOB go through that coercion, which
    /// builds an owned value.
    #[inline]
    pub fn add_value(&mut self, value: &SqliteValue) -> bool {
        match *value {
            SqliteValue::Integer(value) => self.add_integer(value),
            SqliteValue::Float(value) => self.add_float(value),
            SqliteValue::Null => false,
            SqliteValue::Text(_) | SqliteValue::Blob(_) => match value.to_sum_numeric_value() {
                SqliteValue::Integer(value) => self.add_integer(value),
                SqliteValue::Float(value) => self.add_float(value),
                // The coercion yields only INTEGER or REAL for TEXT and BLOB.
                SqliteValue::Null | SqliteValue::Text(_) | SqliteValue::Blob(_) => false,
            },
        }
    }

    /// Add an INTEGER input (always accumulated; returns `true`).
    #[inline]
    pub fn add_integer(&mut self, value: i64) -> bool {
        self.has_values = true;
        if self.all_integer && !self.overflowed {
            if let Some(total) = self.int_sum.checked_add(value) {
                self.int_sum = total;
                return true;
            }
            (self.float_sum, self.float_compensation) = split_sum_integer(self.int_sum);
            self.overflowed = true;
        }
        kahan_add_integer(&mut self.float_sum, &mut self.float_compensation, value);
        true
    }

    /// Add a REAL input; a NaN (which no SQL value holds) is not accumulated.
    #[inline]
    pub fn add_float(&mut self, value: f64) -> bool {
        if value.is_nan() {
            return false;
        }
        self.has_values = true;
        if self.all_integer && !self.overflowed {
            (self.float_sum, self.float_compensation) = split_sum_integer(self.int_sum);
        }
        self.all_integer = false;
        kahan_add(&mut self.float_sum, &mut self.float_compensation, value);
        true
    }

    /// Remove a contribution to a moving window without rounding an integer
    /// through f64 or negating i64::MIN. Keep approximate mode once entered.
    pub(crate) fn remove_value(&mut self, value: &SqliteValue) -> bool {
        match value.to_sum_numeric_value() {
            SqliteValue::Integer(n) => {
                if self.all_integer && !self.overflowed {
                    if let Some(total) = self.int_sum.checked_sub(n) {
                        self.int_sum = total;
                        return true;
                    }
                    (self.float_sum, self.float_compensation) = split_sum_integer(self.int_sum);
                    self.overflowed = true;
                } else if self.overflowed {
                    self.all_integer = false;
                    self.overflowed = false;
                }
                let (high, low) = split_sum_integer(n);
                kahan_add(&mut self.float_sum, &mut self.float_compensation, -high);
                if low != 0.0 {
                    kahan_add(&mut self.float_sum, &mut self.float_compensation, -low);
                }
                true
            }
            SqliteValue::Float(f) if !f.is_nan() => self.add_float(-f),
            _ => false,
        }
    }

    /// SUM's answer: NULL for no input, the INTEGER while every input was an
    /// integer (an error if that overflowed), else the REAL, NULL for NaN.
    ///
    /// # Errors
    ///
    /// `FrankenError::IntegerOverflow` when only integers were added and
    /// their sum left the i64 range.
    pub fn sum_result(&self) -> Result<SqliteValue> {
        if !self.has_values {
            return Ok(SqliteValue::Null);
        }
        if self.all_integer && self.overflowed {
            return Err(FrankenError::IntegerOverflow);
        }
        if self.all_integer {
            Ok(SqliteValue::Integer(self.int_sum))
        } else {
            Ok(aggregate_float(self.real_total()))
        }
    }

    /// TOTAL's answer: the REAL sum (0.0 for no input), NULL for NaN.
    #[must_use]
    pub fn total_result(&self) -> SqliteValue {
        aggregate_float(self.real_total())
    }

    /// AVG's answer over the `count` inputs `add_value` accepted: NULL for
    /// none, else the REAL mean, NULL for NaN.
    #[must_use]
    pub fn avg_result(&self, count: i64) -> SqliteValue {
        if count == 0 {
            SqliteValue::Null
        } else {
            aggregate_float(self.real_total() / count as f64)
        }
    }

    pub(crate) fn real_total(&self) -> f64 {
        if self.all_integer && !self.overflowed {
            self.int_sum as f64
        } else {
            self.float_sum + self.float_compensation
        }
    }
}

pub struct SumFunc;

impl AggregateFunction for SumFunc {
    type State = SumState;

    fn initial_state(&self) -> Self::State {
        SumState::new()
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        state.add_value(&args[0]);
        Ok(())
    }

    fn typed_step(&self) -> Option<TypedAggregateStep> {
        Some(TypedAggregateStep::Sum)
    }

    /// The step only accumulates; an all-integer overflow is reported by
    /// `finalize`.
    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        state.sum_result()
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "sum"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// total(X) — always returns float, 0.0 for empty set, never overflows.
// ═══════════════════════════════════════════════════════════════════════════

pub struct TotalFunc;

/// State for `total()`: the shared exact/compensated accumulator without SUM's
/// integer-overflow error at finalization.
pub struct TotalState {
    sum: SumState,
}

impl AggregateFunction for TotalFunc {
    type State = TotalState;

    fn initial_state(&self) -> Self::State {
        TotalState {
            sum: SumFunc.initial_state(),
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        state.sum.add_value(&args[0]);
        Ok(())
    }

    fn step_is_pure(&self) -> bool {
        true
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        Ok(state.sum.total_result())
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "total"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// median(X) — equivalent to percentile_cont(X, 0.5)
// ═══════════════════════════════════════════════════════════════════════════

pub struct MedianFunc;

impl AggregateFunction for MedianFunc {
    type State = Vec<f64>;

    fn initial_state(&self) -> Self::State {
        Vec::new()
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        if let Some(value) = percentile_input(&args[0], self.name())? {
            state.push(value);
        }
        Ok(())
    }

    fn finalize(&self, mut state: Self::State) -> Result<SqliteValue> {
        if state.is_empty() {
            return Ok(SqliteValue::Null);
        }
        state.sort_unstable_by(f64::total_cmp);
        Ok(SqliteValue::Float(percentile_of_sorted(&state, 0.5, false)))
    }

    fn num_args(&self) -> i32 {
        1
    }

    fn name(&self) -> &str {
        "median"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// percentile(Y, P) — P in 0..100
// ═══════════════════════════════════════════════════════════════════════════

pub struct PercentileState {
    values: Vec<f64>,
    /// The first row's fraction, normalized to [0, 1] for all three functions.
    /// NULL Y rows still establish and validate the fraction.
    p: Option<f64>,
}

pub struct PercentileFunc;

impl AggregateFunction for PercentileFunc {
    type State = PercentileState;

    fn initial_state(&self) -> Self::State {
        PercentileState {
            values: Vec::new(),
            p: None,
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        percentile_step(state, args, 100.0, self.name())
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        percentile_finalize(state, false)
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "percentile"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// percentile_cont(Y, P) — P in 0..1, continuous interpolation
// ═══════════════════════════════════════════════════════════════════════════

pub struct PercentileContFunc;

impl AggregateFunction for PercentileContFunc {
    type State = PercentileState;

    fn initial_state(&self) -> Self::State {
        PercentileState {
            values: Vec::new(),
            p: None,
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        percentile_step(state, args, 1.0, self.name())
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        percentile_finalize(state, false)
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "percentile_cont"
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// percentile_disc(Y, P) — P in 0..1, discrete (returns actual value)
// ═══════════════════════════════════════════════════════════════════════════

pub struct PercentileDiscFunc;

impl AggregateFunction for PercentileDiscFunc {
    type State = PercentileState;

    fn initial_state(&self) -> Self::State {
        PercentileState {
            values: Vec::new(),
            p: None,
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        percentile_step(state, args, 1.0, self.name())
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        percentile_finalize(state, true)
    }

    fn num_args(&self) -> i32 {
        2
    }

    fn name(&self) -> &str {
        "percentile_disc"
    }
}

// ── Shared percentile helpers ─────────────────────────────────────────────

/// Percentile data must have numeric storage class: unlike SUM, numeric text
/// and blobs are not coerced. SQLite normalizes an input NaN to NULL.
fn percentile_input(value: &SqliteValue, name: &str) -> Result<Option<f64>> {
    match value {
        SqliteValue::Null => Ok(None),
        SqliteValue::Integer(value) => Ok(Some(*value as f64)),
        SqliteValue::Float(value) if value.is_nan() => Ok(None),
        SqliteValue::Float(value) if value.is_finite() => Ok(Some(*value)),
        SqliteValue::Float(_) => Err(FrankenError::FunctionError(format!(
            "Inf input to {name}()"
        ))),
        SqliteValue::Text(_) | SqliteValue::Blob(_) => Err(FrankenError::FunctionError(format!(
            "input to {name}() is not numeric"
        ))),
    }
}

fn percentile_step(
    state: &mut PercentileState,
    args: &[SqliteValue],
    scale: f64,
    name: &str,
) -> Result<()> {
    if let Some(value) = percentile_fraction_and_input(state, args, scale, name)? {
        state.values.push(value);
    }
    Ok(())
}

/// Validate a row's fraction against the first row's, record the first, and
/// return the row's Y value to add (`None` for a NULL Y).
fn percentile_fraction_and_input(
    state: &mut PercentileState,
    args: &[SqliteValue],
    scale: f64,
    name: &str,
) -> Result<Option<f64>> {
    // P follows SQLite's numeric-type conversion (which accepts fully numeric
    // TEXT), not SUM's permissive prefix conversion or Y's storage-class rule.
    let p = match args[1]
        .clone()
        .apply_affinity(fsqlite_types::TypeAffinity::Numeric)
    {
        SqliteValue::Integer(value) => value as f64 / scale,
        SqliteValue::Float(value) => value / scale,
        SqliteValue::Null | SqliteValue::Text(_) | SqliteValue::Blob(_) => f64::NAN,
    };
    if !p.is_finite() || !(0.0..=1.0).contains(&p) {
        return Err(FrankenError::FunctionError(format!(
            "the fraction argument to {name}() is not between 0.0 and {scale:.1}"
        )));
    }
    // SQLite compares normalized fractions against the FIRST row, including
    // rows whose Y is NULL. Do not update the baseline and allow gradual drift.
    if state.p.is_some_and(|first| (first - p).abs() > 0.001) {
        return Err(FrankenError::FunctionError(format!(
            "the fraction argument to {name}() is not the same for all input rows"
        )));
    }
    let value = percentile_input(&args[0], name)?;
    if state.p.is_none() {
        state.p = Some(p);
    }
    Ok(value)
}

fn percentile_finalize(mut state: PercentileState, discrete: bool) -> Result<SqliteValue> {
    if state.values.is_empty() {
        return Ok(SqliteValue::Null);
    }
    let p = state.p.ok_or_else(|| {
        FrankenError::FunctionError("percentile fraction was not initialized".to_owned())
    })?;
    state.values.sort_unstable_by(f64::total_cmp);
    Ok(SqliteValue::Float(percentile_of_sorted(
        &state.values,
        p,
        discrete,
    )))
}

/// The P-th percentile of `sorted` (nonempty, ascending; `p` validated), as
/// stock's `percentCompute` computes it, to the bit: the continuous rank is
/// `p * (n - 1)`; the discrete form takes the element at its integer part
/// (the lower endpoint, not the nearest-rank `ceil(p * n) - 1` some other
/// databases use); the continuous form adds the fraction of the step to the
/// next element, `v1 + (v2 - v1) * frac`. That difference overflows to
/// infinity between finite values of opposite signs near the f64 limits,
/// and stock returns that infinity.
fn percentile_of_sorted(sorted: &[f64], p: f64, discrete: bool) -> f64 {
    debug_assert!(!sorted.is_empty());
    debug_assert!((0.0..=1.0).contains(&p));
    let last = sorted.len() - 1;
    let rank = p * last as f64;
    let lower = rank.floor() as usize;
    if discrete {
        return sorted[lower];
    }
    let upper = if rank == lower as f64 || lower == last {
        lower
    } else {
        lower + 1
    };
    sorted[lower] + (sorted[upper] - sorted[lower]) * (rank - lower as f64)
}

/// `median`, `percentile`, `percentile_cont` and `percentile_disc` as window
/// functions.
///
/// Stock registers all four with `xValue` and `xInverse`, so each
/// also takes an `OVER` clause. The frame's values stay sorted, rows are
/// stepped exactly as the aggregate steps them (the same errors, and the
/// fraction must match the partition's first row), and the inverse takes out
/// one equal value, skipping a NULL as stock's `percentInverse` does. An
/// empty frame yields NULL.
pub struct WindowPercentileFunc {
    name: &'static str,
    /// The fraction's upper bound (100 for `percentile`, 1 for the
    /// `percentile_cont` / `percentile_disc`); `None` for `median`, whose
    /// fraction is 0.5.
    scale: Option<f64>,
    discrete: bool,
}

impl WindowPercentileFunc {
    pub const MEDIAN: Self = Self {
        name: "median",
        scale: None,
        discrete: false,
    };
    pub const PERCENTILE: Self = Self {
        name: "percentile",
        scale: Some(100.0),
        discrete: false,
    };
    pub const PERCENTILE_CONT: Self = Self {
        name: "percentile_cont",
        scale: Some(1.0),
        discrete: false,
    };
    pub const PERCENTILE_DISC: Self = Self {
        name: "percentile_disc",
        scale: Some(1.0),
        discrete: true,
    };
}

impl WindowFunction for WindowPercentileFunc {
    /// The frame's values, kept sorted ascending.
    type State = PercentileState;

    fn initial_state(&self) -> Self::State {
        PercentileState {
            values: Vec::new(),
            p: self.scale.is_none().then_some(0.5),
        }
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        let value = match self.scale {
            Some(scale) => percentile_fraction_and_input(state, args, scale, self.name)?,
            None => percentile_input(&args[0], self.name)?,
        };
        if let Some(value) = value {
            let at = state.values.partition_point(|sorted| *sorted <= value);
            state.values.insert(at, value);
        }
        Ok(())
    }

    fn inverse(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        // Only values the step added come back here, but stock's inverse
        // skips anything else rather than failing, and so does this one.
        let value = match &args[0] {
            SqliteValue::Integer(value) => *value as f64,
            SqliteValue::Float(value) if value.is_finite() => *value,
            _ => return Ok(()),
        };
        let at = state.values.partition_point(|sorted| *sorted < value);
        if state.values.get(at) == Some(&value) {
            state.values.remove(at);
        }
        Ok(())
    }

    fn value(&self, state: &Self::State) -> Result<SqliteValue> {
        Ok(match state.p {
            Some(p) if !state.values.is_empty() => {
                SqliteValue::Float(percentile_of_sorted(&state.values, p, self.discrete))
            }
            _ => SqliteValue::Null,
        })
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        self.value(&state)
    }

    fn num_args(&self) -> i32 {
        if self.scale.is_some() { 2 } else { 1 }
    }

    fn name(&self) -> &str {
        self.name
    }
}

// ── Registration ──────────────────────────────────────────────────────────

/// Register all §13.4 aggregate functions into the given registry.
pub fn register_aggregate_builtins(registry: &mut FunctionRegistry) {
    registry.register_aggregate(AvgFunc);
    registry.register_aggregate(CountStarFunc);
    registry.register_aggregate(CountFunc);
    registry.register_aggregate(GroupConcatFunc);
    registry.register_aggregate(AggMaxFunc);
    registry.register_aggregate(AggMinFunc);
    registry.register_aggregate(SumFunc);
    registry.register_aggregate(TotalFunc);
    registry.register_aggregate(MedianFunc);
    registry.register_aggregate(PercentileFunc);
    registry.register_aggregate(PercentileContFunc);
    registry.register_aggregate(PercentileDiscFunc);

    // string_agg is an alias for group_concat with mandatory separator.
    struct StringAggFunc;
    impl AggregateFunction for StringAggFunc {
        type State = GroupConcatState;

        fn initial_state(&self) -> Self::State {
            GroupConcatState::new()
        }

        fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
            GroupConcatFunc.step(state, args)
        }

        fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
            GroupConcatFunc.finalize(state)
        }

        fn num_args(&self) -> i32 {
            2 // string_agg requires separator
        }

        fn name(&self) -> &str {
            "string_agg"
        }
    }
    registry.register_aggregate(StringAggFunc);
}

// ── Tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    const EPS: f64 = 1e-12;

    fn int(v: i64) -> SqliteValue {
        SqliteValue::Integer(v)
    }

    fn float(v: f64) -> SqliteValue {
        SqliteValue::Float(v)
    }

    fn null() -> SqliteValue {
        SqliteValue::Null
    }

    fn text(s: &str) -> SqliteValue {
        SqliteValue::Text(s.into())
    }

    fn assert_float_eq(result: &SqliteValue, expected: f64) {
        match result {
            SqliteValue::Float(v) => {
                assert!((v - expected).abs() < EPS, "expected {expected}, got {v}");
            }
            other => {
                assert!(
                    matches!(other, SqliteValue::Float(_)),
                    "expected Float({expected}), got {other:?}"
                );
            }
        }
    }

    /// Helper: run an aggregate over a list of single-arg row values.
    fn run_agg<F: AggregateFunction>(func: &F, rows: &[SqliteValue]) -> SqliteValue {
        let mut state = func.initial_state();
        for row in rows {
            func.step(&mut state, std::slice::from_ref(row)).unwrap();
        }
        func.finalize(state).unwrap()
    }

    /// Helper: run an aggregate over a list of two-arg row values.
    fn run_agg2<F: AggregateFunction>(
        func: &F,
        rows: &[(SqliteValue, SqliteValue)],
    ) -> SqliteValue {
        let mut state = func.initial_state();
        for (a, b) in rows {
            func.step(&mut state, &[a.clone(), b.clone()]).unwrap();
        }
        func.finalize(state).unwrap()
    }

    #[test]
    fn test_aggregate_oracle_edges_2026_08() {
        // Oracle: sqlite3 3.46.1. sum() of integers stays integer and ERRORS on
        // i64 overflow (does NOT promote to real); total() is always real and 0.0
        // for an empty/all-NULL input; sum() of all-NULL -> NULL; count() skips
        // NULLs; max()/min() use SQLite's storage-class ordering (int sorts before
        // text) and ignore NULLs; group_concat default separator is ",".
        assert_eq!(run_agg(&SumFunc, &[int(1), int(2)]), int(3));
        assert_eq!(run_agg(&SumFunc, &[null(), null()]), null());
        assert_eq!(
            run_agg(&TotalFunc, &[int(1), int(2)]),
            SqliteValue::Float(3.0)
        );
        assert_eq!(
            run_agg(&TotalFunc, &[null(), null()]),
            SqliteValue::Float(0.0)
        );
        assert_float_eq(&run_agg(&AvgFunc, &[int(1), int(2)]), 1.5);
        assert_eq!(run_agg(&CountFunc, &[int(1), null(), int(3)]), int(2));
        assert_eq!(
            run_agg(&AggMaxFunc, &[int(1), text("a"), null()]),
            text("a")
        );
        assert_eq!(run_agg(&AggMinFunc, &[int(1), text("a"), null()]), int(1));
        assert_eq!(
            run_agg(&GroupConcatFunc, &[int(1), int(2), int(3)]),
            text("1,2,3")
        );
        // bd-w4pr1.18: BLOB values keep their exact bytes (stock: FF 2C FE),
        // where the old lossy path produced EF BF BD 2C EF BF BD.
        let joined = run_agg(
            &GroupConcatFunc,
            &[
                SqliteValue::Blob(vec![0xFF].into()),
                SqliteValue::Blob(vec![0xFE].into()),
            ],
        );
        let SqliteValue::Text(joined) = joined else {
            panic!("group_concat must return TEXT");
        };
        assert_eq!(joined.as_bytes_direct(), &[0xFF, b',', 0xFE]);

        // sum() of all-integer input ERRORS on i64 overflow rather than wrapping
        // or promoting to real (C SQLite raises "integer overflow" while stepping;
        // frank raises it at finalize — observationally identical for a query).
        let sum = SumFunc;
        let mut st = sum.initial_state();
        sum.step(&mut st, &[int(i64::MAX)]).unwrap();
        sum.step(&mut st, &[int(1)]).unwrap();
        assert!(
            sum.finalize(st).is_err(),
            "sum() must error on i64 overflow"
        );
        // But a real value in the mix switches to float accumulation (no error),
        // matching C SQLite's `approx` flag.
        let mut st2 = sum.initial_state();
        sum.step(&mut st2, &[int(i64::MAX)]).unwrap();
        sum.step(&mut st2, &[int(1)]).unwrap();
        sum.step(&mut st2, &[float(0.5)]).unwrap();
        assert!(
            matches!(sum.finalize(st2), Ok(SqliteValue::Float(_))),
            "sum() with a real present returns the float sum, not an overflow error"
        );
    }

    /// `SumState::add_value` as it was before INTEGER and REAL skipped the
    /// coercion: every value through `to_sum_numeric_value`.
    fn add_value_through_coercion(state: &mut SumState, value: &SqliteValue) -> bool {
        let value = value.to_sum_numeric_value();
        if value.is_null() || matches!(value, SqliteValue::Float(v) if v.is_nan()) {
            return false;
        }
        state.has_values = true;
        let exact = state.all_integer && !state.overflowed;
        match value {
            SqliteValue::Integer(value) => {
                if exact {
                    if let Some(total) = state.int_sum.checked_add(value) {
                        state.int_sum = total;
                        return true;
                    }
                    (state.float_sum, state.float_compensation) = split_sum_integer(state.int_sum);
                    state.overflowed = true;
                }
                kahan_add_integer(&mut state.float_sum, &mut state.float_compensation, value);
            }
            SqliteValue::Float(value) => {
                if exact {
                    (state.float_sum, state.float_compensation) = split_sum_integer(state.int_sum);
                }
                state.all_integer = false;
                kahan_add(&mut state.float_sum, &mut state.float_compensation, value);
            }
            SqliteValue::Null | SqliteValue::Text(_) | SqliteValue::Blob(_) => {}
        }
        true
    }

    fn sum_state_fields(state: &SumState) -> (i64, u64, u64, bool, bool, bool) {
        (
            state.int_sum,
            state.float_sum.to_bits(),
            state.float_compensation.to_bits(),
            state.all_integer,
            state.has_values,
            state.overflowed,
        )
    }

    #[test]
    fn test_sum_state_takes_integers_and_reals_as_the_coercion_would() {
        let values = [
            int(0),
            int(1),
            int(-7),
            int(i64::MAX),
            int(i64::MIN),
            int(1 << 53),
            float(0.5),
            float(-0.0),
            float(1e300),
            float(f64::INFINITY),
            float(f64::NEG_INFINITY),
            float(f64::NAN),
            null(),
            text(" 7 "),
            text("12"),
            text("1e3"),
            text("abc"),
            text("9223372036854775808"),
            SqliteValue::Blob(vec![b'4', b'2'].into()),
        ];
        // Every ordered pair and triple of values, from a fresh state, so the
        // integer prefix, its overflow and the switch to REAL are each reached
        // from every earlier state.
        let mut sequences: Vec<Vec<&SqliteValue>> = Vec::new();
        for a in &values {
            for b in &values {
                sequences.push(vec![a, b]);
                for c in &values {
                    sequences.push(vec![a, b, c]);
                }
            }
        }
        for sequence in sequences {
            let mut fast = SumFunc.initial_state();
            let mut reference = SumFunc.initial_state();
            for value in &sequence {
                assert_eq!(
                    fast.add_value(value),
                    add_value_through_coercion(&mut reference, value),
                    "{sequence:?}"
                );
                assert_eq!(
                    sum_state_fields(&fast),
                    sum_state_fields(&reference),
                    "{sequence:?}"
                );
            }
        }
    }

    /// bd-44403: the results other engine paths read off a `SumState` are the
    /// built-ins' own: NULL / 0.0 / NULL for no input, a NaN read as NULL by
    /// all three, and an exact INTEGER prefix that can be rebuilt from its
    /// total until a REAL input makes it approximate.
    #[test]
    fn test_sum_state_results_for_other_engine_paths() {
        let mut state = SumState::new();
        assert_eq!(state, SumState::from_exact_integer_sum(None));
        assert_eq!(state.sum_result().unwrap(), null());
        assert_eq!(state.total_result(), float(0.0));
        assert_eq!(state.avg_result(0), null());
        assert_eq!(state.exact_integer_sum(), Some(0));

        assert!(state.add_value(&int(-7)));
        assert!(!state.add_value(&null()));
        assert!(state.add_value(&int(3)));
        assert_eq!(state.exact_integer_sum(), Some(-4));
        assert_eq!(state, SumState::from_exact_integer_sum(Some(-4)));
        assert_eq!(state.sum_result().unwrap(), int(-4));
        assert_eq!(state.total_result(), float(-4.0));
        assert_eq!(state.avg_result(2), float(-2.0));

        // 2^53 + 1 then 0.5: the INTEGER is split, so no low bit is lost.
        let mut split = SumState::from_exact_integer_sum(Some(9_007_199_254_740_993));
        assert!(split.add_value(&float(0.5)));
        assert_eq!(split.exact_integer_sum(), None);
        assert_eq!(split.sum_result().unwrap(), float(9_007_199_254_740_994.0));
        assert_eq!(split.avg_result(2), float(4_503_599_627_370_497.0));

        // An overflow to an infinity stays one; +Inf with -Inf is NaN: NULL.
        assert!(state.add_value(&float(1e308)));
        assert!(state.add_value(&float(1e308)));
        assert_eq!(state.sum_result().unwrap(), float(f64::INFINITY));
        assert_eq!(state.total_result(), float(f64::INFINITY));
        assert!(state.add_value(&float(f64::NEG_INFINITY)));
        assert_eq!(state.sum_result().unwrap(), null());
        assert_eq!(state.total_result(), null());
        assert_eq!(state.avg_result(5), null());

        // An all-INTEGER prefix that overflowed has no exact total.
        let mut overflowed = SumState::from_exact_integer_sum(Some(i64::MAX));
        assert!(overflowed.add_value(&int(1)));
        assert_eq!(overflowed.exact_integer_sum(), None);
        assert!(overflowed.sum_result().is_err());
    }

    /// Run `values` through `function` once by its typed step and once by
    /// calling it through the adapter; both finalized results.
    fn typed_and_called<F>(
        function: F,
        values: &[SqliteValue],
        arg_count: usize,
    ) -> (
        std::result::Result<SqliteValue, String>,
        std::result::Result<SqliteValue, String>,
    )
    where
        F: AggregateFunction,
        F::State: 'static,
    {
        let adapter = crate::AggregateAdapter::new(function);
        let typed = adapter.typed_step().expect("a built-in with a typed step");
        let mut typed_state = adapter.initial_state();
        let mut called_state = adapter.initial_state();
        for value in values {
            let args = &std::slice::from_ref(value)[..arg_count];
            assert!(typed.step(&mut *typed_state, args));
            adapter.step(&mut called_state, args).unwrap();
        }
        (
            adapter.finalize(typed_state).map_err(|e| e.to_string()),
            adapter.finalize(called_state).map_err(|e| e.to_string()),
        )
    }

    #[test]
    fn test_typed_steps_finalize_to_what_calling_the_function_gives() {
        let values = [
            int(3),
            int(i64::MAX),
            int(1),
            float(0.25),
            float(f64::NAN),
            null(),
            text(" 7 "),
            text("abc"),
            SqliteValue::Blob(vec![b'9'].into()),
            int(i64::MIN),
        ];
        for start in 0..values.len() {
            for end in start..=values.len() {
                let run = &values[start..end];
                let (typed, called) = typed_and_called(SumFunc, run, 1);
                assert_eq!(
                    typed.as_ref().map(|value| format!("{value:?}")),
                    called.as_ref().map(|value| format!("{value:?}")),
                    "sum over {run:?}"
                );
                let (typed, called) = typed_and_called(CountFunc, run, 1);
                assert_eq!(typed, called, "count over {run:?}");
                let (typed, called) = typed_and_called(CountStarFunc, run, 0);
                assert_eq!(typed, called, "count(*) over {run:?}");
            }
        }
        // The cases the planner cares about, spelled out: an all-integer
        // overflow is an error, a REAL after it makes the sum REAL, and the
        // sum of nothing but NULL is NULL.
        assert!(
            typed_and_called(SumFunc, &[int(i64::MAX), int(1)], 1)
                .0
                .is_err()
        );
        assert!(matches!(
            typed_and_called(SumFunc, &[int(i64::MAX), int(1), float(0.5)], 1).0,
            Ok(SqliteValue::Float(_))
        ));
        assert_eq!(
            typed_and_called(SumFunc, &[null(), null()], 1).0,
            Ok(SqliteValue::Null)
        );
    }

    #[test]
    fn test_only_the_built_in_sum_and_counts_report_a_typed_step() {
        struct ApplicationSum;
        impl AggregateFunction for ApplicationSum {
            type State = i64;
            fn initial_state(&self) -> i64 {
                0
            }
            fn step(&self, state: &mut i64, _args: &[SqliteValue]) -> Result<()> {
                *state += 100;
                Ok(())
            }
            fn finalize(&self, state: i64) -> Result<SqliteValue> {
                Ok(SqliteValue::Integer(state))
            }
            fn num_args(&self) -> i32 {
                1
            }
            fn name(&self) -> &str {
                "sum"
            }
        }

        assert_eq!(SumFunc.typed_step(), Some(TypedAggregateStep::Sum));
        assert_eq!(CountFunc.typed_step(), Some(TypedAggregateStep::Count));
        assert_eq!(
            CountStarFunc.typed_step(),
            Some(TypedAggregateStep::CountStar)
        );
        assert_eq!(
            crate::AggregateAdapter::new(SumFunc).typed_step(),
            Some(TypedAggregateStep::Sum)
        );
        assert_eq!(TotalFunc.typed_step(), None);
        assert_eq!(AvgFunc.typed_step(), None);
        assert_eq!(ApplicationSum.typed_step(), None);
        assert_eq!(
            crate::AggregateAdapter::new(ApplicationSum).typed_step(),
            None
        );

        // A typed step handed another function's state, or no argument,
        // changes nothing and says so.
        let mut count: Box<dyn Any + Send> = Box::new(5_i64);
        assert!(!TypedAggregateStep::Sum.step(&mut *count, &[int(1)]));
        assert_eq!(count.downcast_ref::<i64>(), Some(&5));
        let mut sum: Box<dyn Any + Send> = Box::new(SumFunc.initial_state());
        assert!(!TypedAggregateStep::CountStar.step(&mut *sum, &[]));
        assert!(!TypedAggregateStep::Sum.step(&mut *sum, &[]));
        assert!(!TypedAggregateStep::Count.step(&mut *count, &[]));
        assert_eq!(count.downcast_ref::<i64>(), Some(&5));
        assert!(TypedAggregateStep::Count.step(&mut *count, &[null()]));
        assert_eq!(count.downcast_ref::<i64>(), Some(&5));
        assert!(TypedAggregateStep::Count.step(&mut *count, &[int(0)]));
        assert_eq!(count.downcast_ref::<i64>(), Some(&6));
    }

    /// bd-w4pr1.13.8: a hash-grouped GROUP BY steps during the scan, so only
    /// the built-ins whose step can neither fail nor reach outside its state
    /// may report a pure step; everything else, a registered `sum` included,
    /// keeps the sorted plan.
    #[test]
    fn test_only_the_built_in_infallible_aggregates_report_a_pure_step() {
        struct ApplicationSum;
        impl AggregateFunction for ApplicationSum {
            type State = i64;
            fn initial_state(&self) -> i64 {
                0
            }
            fn step(&self, _state: &mut i64, _args: &[SqliteValue]) -> Result<()> {
                Err(FrankenError::IntegerOverflow)
            }
            fn finalize(&self, state: i64) -> Result<SqliteValue> {
                Ok(SqliteValue::Integer(state))
            }
            fn num_args(&self) -> i32 {
                1
            }
            fn name(&self) -> &str {
                "sum"
            }
        }

        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, args) in [
            ("count", 0),
            ("count", 1),
            ("sum", 1),
            ("total", 1),
            ("avg", 1),
            ("min", 1),
            ("max", 1),
        ] {
            let func = registry
                .find_aggregate(name, args)
                .unwrap_or_else(|| panic!("built-in {name}/{args}"));
            assert!(func.step_is_pure(), "{name}/{args} steps purely");
        }
        for (name, args) in [
            ("group_concat", 1),
            ("group_concat", 2),
            ("string_agg", 2),
            ("median", 1),
        ] {
            let func = registry
                .find_aggregate(name, args)
                .unwrap_or_else(|| panic!("built-in {name}/{args}"));
            assert!(!func.step_is_pure(), "{name}/{args} keeps the sorted plan");
        }
        assert!(!ApplicationSum.step_is_pure());
        assert!(!crate::AggregateAdapter::new(ApplicationSum).step_is_pure());
        assert!(crate::AggregateAdapter::new(SumFunc).step_is_pure());
    }

    // ── avg ───────────────────────────────────────────────────────────

    #[test]
    fn test_avg_basic() {
        let r = run_agg(&AvgFunc, &[int(1), int(2), int(3), int(4), int(5)]);
        assert_float_eq(&r, 3.0);
    }

    #[test]
    fn test_avg_with_nulls() {
        let r = run_agg(&AvgFunc, &[int(1), null(), int(3)]);
        assert_float_eq(&r, 2.0);
    }

    #[test]
    fn test_avg_empty() {
        let r = run_agg(&AvgFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    #[test]
    fn test_avg_returns_real() {
        let r = run_agg(&AvgFunc, &[int(2), int(4)]);
        assert!(matches!(r, SqliteValue::Float(_)));
    }

    // ── count ─────────────────────────────────────────────────────────

    #[test]
    fn test_count_star() {
        // count(*) counts all rows including NULLs.
        let mut state = CountStarFunc.initial_state();
        CountStarFunc.step(&mut state, &[]).unwrap(); // row 1
        CountStarFunc.step(&mut state, &[]).unwrap(); // row 2
        CountStarFunc.step(&mut state, &[]).unwrap(); // row 3
        let r = CountStarFunc.finalize(state).unwrap();
        assert_eq!(r, int(3));
    }

    #[test]
    fn test_count_column() {
        let r = run_agg(&CountFunc, &[int(1), null(), int(3), null(), int(5)]);
        assert_eq!(r, int(3));
    }

    #[test]
    fn test_count_empty() {
        let r = run_agg(&CountFunc, &[]);
        assert_eq!(r, int(0));
    }

    // ── group_concat ──────────────────────────────────────────────────

    #[test]
    fn test_group_concat_basic() {
        let r = run_agg(&GroupConcatFunc, &[text("a"), text("b"), text("c")]);
        assert_eq!(r, SqliteValue::Text("a,b,c".into()));
    }

    #[test]
    fn test_group_concat_custom_sep() {
        let rows = vec![
            (text("a"), text("; ")),
            (text("b"), text("; ")),
            (text("c"), text("; ")),
        ];
        let r = run_agg2(&GroupConcatFunc, &rows);
        assert_eq!(r, SqliteValue::Text("a; b; c".into()));
    }

    #[test]
    fn test_group_concat_null_skipped() {
        let r = run_agg(&GroupConcatFunc, &[text("a"), null(), text("c")]);
        assert_eq!(r, SqliteValue::Text("a,c".into()));
    }

    #[test]
    fn test_group_concat_empty() {
        let r = run_agg(&GroupConcatFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    #[test]
    fn test_group_concat_varying_separator() {
        // C SQLite uses the separator from each row's argument, not a single
        // global separator. SELECT group_concat(val, sep) with varying sep
        // produces a+b*c, not a*b*c (the old bug used the last-seen sep).
        let rows = vec![
            (text("a"), text("-")),
            (text("b"), text("+")),
            (text("c"), text("*")),
        ];
        let r = run_agg2(&GroupConcatFunc, &rows);
        assert_eq!(r, SqliteValue::Text("a+b*c".into()));
    }

    #[test]
    fn test_group_concat_single_value() {
        let r = run_agg(&GroupConcatFunc, &[text("only")]);
        assert_eq!(r, SqliteValue::Text("only".into()));
    }

    #[test]
    fn test_group_concat_integer_values_coerced_to_text() {
        let r = run_agg(&GroupConcatFunc, &[int(1), int(2), int(3)]);
        assert_eq!(r, SqliteValue::Text("1,2,3".into()));
    }

    #[test]
    #[ignore = "perf-only benchmark"]
    fn perf_group_concat_text_rows() {
        use std::hint::black_box;
        use std::time::Instant;

        const ROWS: usize = 200_000;
        const REPEATS: usize = 5;

        let rows: Vec<SqliteValue> = (0..ROWS).map(|_| text("payload")).collect();
        let mut best_ns = u128::MAX;
        let mut result_len = 0usize;

        for _ in 0..REPEATS {
            let started = Instant::now();
            let result = black_box(run_agg(&GroupConcatFunc, black_box(rows.as_slice())));
            let elapsed_ns = started.elapsed().as_nanos();
            if elapsed_ns < best_ns {
                best_ns = elapsed_ns;
            }
            result_len = match result {
                SqliteValue::Text(text) => text.len(),
                SqliteValue::Null
                | SqliteValue::Integer(_)
                | SqliteValue::Float(_)
                | SqliteValue::Blob(_) => 0,
            };
        }

        println!(
            "group_concat_text_rows rows={ROWS} repeats={REPEATS} best_ns={best_ns} result_len={result_len}"
        );
    }

    // ── max (aggregate) ───────────────────────────────────────────────

    #[test]
    fn test_max_aggregate() {
        let r = run_agg(&AggMaxFunc, &[int(3), int(7), int(1), int(5)]);
        assert_eq!(r, int(7));
    }

    #[test]
    fn test_max_aggregate_null_skipped() {
        let r = run_agg(&AggMaxFunc, &[int(3), null(), int(7), null()]);
        assert_eq!(r, int(7));
    }

    #[test]
    fn test_max_aggregate_empty() {
        let r = run_agg(&AggMaxFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    // ── min (aggregate) ───────────────────────────────────────────────

    #[test]
    fn test_min_aggregate() {
        let r = run_agg(&AggMinFunc, &[int(3), int(7), int(1), int(5)]);
        assert_eq!(r, int(1));
    }

    #[test]
    fn test_min_aggregate_null_skipped() {
        let r = run_agg(&AggMinFunc, &[int(3), null(), int(1), null()]);
        assert_eq!(r, int(1));
    }

    #[test]
    fn test_min_aggregate_empty() {
        let r = run_agg(&AggMinFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    // ── sum ───────────────────────────────────────────────────────────

    #[test]
    fn test_sum_integers() {
        let r = run_agg(&SumFunc, &[int(1), int(2), int(3)]);
        assert_eq!(r, int(6));
    }

    #[test]
    fn test_sum_reals() {
        let r = run_agg(&SumFunc, &[float(1.5), float(2.5)]);
        assert_float_eq(&r, 4.0);
    }

    #[test]
    fn test_sum_empty_null() {
        let r = run_agg(&SumFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    #[test]
    fn test_sum_overflow_error() {
        let mut state = SumFunc.initial_state();
        SumFunc.step(&mut state, &[int(i64::MAX)]).unwrap();
        SumFunc.step(&mut state, &[int(1)]).unwrap();
        let err = SumFunc.finalize(state);
        assert!(err.is_err(), "sum should raise overflow error");
    }

    #[test]
    fn test_sum_later_real_value_clears_integer_overflow_error() {
        let r = run_agg(&SumFunc, &[int(i64::MAX), int(1), float(0.5)]);
        assert_float_eq(&r, 9_223_372_036_854_776_000.0);
    }

    #[test]
    fn test_sum_integer_text_preserves_overflow_error() -> Result<()> {
        let mut state = SumFunc.initial_state();
        SumFunc.step(&mut state, &[text("9223372036854775807")])?;
        SumFunc.step(&mut state, &[text("1")])?;
        let err = SumFunc.finalize(state);
        assert!(err.is_err(), "integer-text sum should raise overflow");
        Ok(())
    }

    #[test]
    fn test_sum_integer_text_later_real_clears_overflow_error() {
        let r = run_agg(
            &SumFunc,
            &[text("9223372036854775807"), text("1"), text("0.5")],
        );
        assert_float_eq(&r, 9_223_372_036_854_776_000.0);
    }

    #[test]
    fn test_sum_prefix_text_uses_real_accumulator() {
        let r = run_agg(&SumFunc, &[text("123abc"), int(1)]);
        assert_float_eq(&r, 124.0);
    }

    #[test]
    fn test_sum_unicode_whitespace_text_uses_sqlite_ascii_space_rules() {
        let leading = run_agg(&SumFunc, &[text("\u{00a0}123"), int(1)]);
        assert_float_eq(&leading, 1.0);

        let trailing = run_agg(&SumFunc, &[text("123\u{00a0}"), int(1)]);
        assert_float_eq(&trailing, 124.0);
    }

    #[test]
    fn test_sum_null_skipped() {
        let r = run_agg(&SumFunc, &[int(1), null(), int(3)]);
        assert_eq!(r, int(4));
    }

    // ── total ─────────────────────────────────────────────────────────

    #[test]
    fn test_total_basic() {
        let r = run_agg(&TotalFunc, &[int(1), int(2), int(3)]);
        assert_float_eq(&r, 6.0);
    }

    #[test]
    fn test_total_empty_zero() {
        let r = run_agg(&TotalFunc, &[]);
        assert_float_eq(&r, 0.0);
    }

    #[test]
    fn test_total_no_overflow() {
        // total uses f64 and never overflows.
        let r = run_agg(&TotalFunc, &[int(i64::MAX), int(i64::MAX)]);
        assert!(matches!(r, SqliteValue::Float(_)));
    }

    // ── shared numeric accumulation ──────────────────────────────────

    #[test]
    fn test_numeric_aggregates_preserve_large_integer_cancellation() {
        // SQLite 3.46.1 oracle: converting each input to f64 first loses the
        // unit difference, even though the exact integer prefix fits in i64.
        for rows in [
            vec![int(i64::MAX), int(i64::MIN), float(0.0)],
            vec![float(0.0), int(i64::MAX), int(i64::MIN)],
            vec![int(i64::MAX), float(0.0), int(i64::MIN)],
            vec![
                text("9223372036854775807"),
                text("-9223372036854775808"),
                float(0.0),
            ],
        ] {
            assert_eq!(run_agg(&SumFunc, &rows), float(-1.0));
            assert_eq!(run_agg(&TotalFunc, &rows), float(-1.0));
            assert_eq!(run_agg(&AvgFunc, &rows), float(-1.0 / 3.0));
        }
        let rows = [
            int(9_007_199_254_740_993),
            int(-9_007_199_254_740_992),
            float(0.0),
        ];
        assert_eq!(run_agg(&SumFunc, &rows), float(1.0));
        assert_eq!(run_agg(&TotalFunc, &rows), float(1.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(1.0 / 3.0));
    }

    #[test]
    fn test_total_and_avg_keep_exact_integer_prefix() {
        let rows = [int(i64::MAX), int(i64::MIN)];
        assert_eq!(run_agg(&SumFunc, &rows), int(-1));
        assert_eq!(run_agg(&TotalFunc, &rows), float(-1.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(-0.5));
    }

    #[test]
    fn test_numeric_aggregates_recover_low_bits_after_integer_overflow() {
        for (rows, expected) in [
            (vec![int(i64::MAX), int(1), int(i64::MIN), float(0.5)], 0.5),
            (
                vec![int(i64::MIN), int(-1), int(i64::MAX), float(0.5)],
                -1.5,
            ),
        ] {
            assert_eq!(run_agg(&SumFunc, &rows), float(expected));
            assert_eq!(run_agg(&TotalFunc, &rows), float(expected));
            assert_eq!(run_agg(&AvgFunc, &rows), float(expected / 4.0));
        }
    }

    #[test]
    fn test_all_integer_overflow_remains_an_error_after_cancellation() {
        let rows = [int(i64::MAX), int(1), int(i64::MIN)];
        let mut state = SumFunc.initial_state();
        for row in &rows {
            SumFunc.step(&mut state, std::slice::from_ref(row)).unwrap();
        }
        assert!(matches!(
            SumFunc.finalize(state),
            Err(FrankenError::IntegerOverflow)
        ));
        assert_eq!(run_agg(&TotalFunc, &rows), float(0.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(0.0));
    }

    #[test]
    fn test_numeric_aggregates_preserve_signed_infinities() {
        for infinity in [f64::INFINITY, f64::NEG_INFINITY] {
            for rows in [
                vec![float(infinity)],
                vec![float(infinity), float(infinity)],
                vec![int(1), float(infinity), int(-1)],
            ] {
                assert_eq!(run_agg(&SumFunc, &rows), float(infinity));
                assert_eq!(run_agg(&TotalFunc, &rows), float(infinity));
                assert_eq!(run_agg(&AvgFunc, &rows), float(infinity));
            }
        }
    }

    #[test]
    fn test_indeterminate_numeric_aggregates_return_null_not_nan() {
        for rows in [
            vec![float(f64::INFINITY), float(f64::NEG_INFINITY)],
            vec![
                int(1),
                float(f64::NEG_INFINITY),
                int(2),
                float(f64::INFINITY),
                int(3),
            ],
        ] {
            assert_eq!(run_agg(&SumFunc, &rows), null());
            assert_eq!(run_agg(&TotalFunc, &rows), null());
            assert_eq!(run_agg(&AvgFunc, &rows), null());
        }
    }

    #[test]
    fn test_finite_numeric_overflow_preserves_infinity() {
        for sign in [1.0, -1.0] {
            let rows = [
                float(sign * 1e308),
                float(sign * 1e308),
                float(-sign * 1e308),
            ];
            let expected = float(sign * f64::INFINITY);
            assert_eq!(run_agg(&SumFunc, &rows), expected);
            assert_eq!(run_agg(&TotalFunc, &rows), expected);
            assert_eq!(run_agg(&AvgFunc, &rows), expected);
        }
    }

    #[test]
    fn test_nan_inputs_have_null_numeric_aggregate_semantics() {
        let rows = [float(f64::NAN), null()];
        assert_eq!(run_agg(&SumFunc, &rows), null());
        assert_eq!(run_agg(&TotalFunc, &rows), float(0.0));
        assert_eq!(run_agg(&AvgFunc, &rows), null());
        let rows = [float(f64::NAN), int(2), null(), int(4)];
        assert_eq!(run_agg(&SumFunc, &rows), int(6));
        assert_eq!(run_agg(&TotalFunc, &rows), float(6.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(3.0));
    }

    #[test]
    fn test_numeric_aggregate_text_and_blob_coercion_counts_non_numeric_values() {
        let rows = [
            SqliteValue::Blob(vec![b'2'].into()),
            text("3xyz"),
            text("not numeric"),
            null(),
            int(5),
        ];
        assert_eq!(run_agg(&SumFunc, &rows), float(10.0));
        assert_eq!(run_agg(&TotalFunc, &rows), float(10.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(2.5));
    }

    #[test]
    fn test_numeric_aggregate_registry_states_are_independent() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for name in ["sum", "total", "avg"] {
            let aggregate = registry.find_aggregate(name, 1).unwrap();
            let mut first = aggregate.initial_state();
            let mut second = aggregate.initial_state();
            aggregate.step(&mut first, &[int(i64::MAX)]).unwrap();
            aggregate
                .step(&mut second, &[float(f64::INFINITY)])
                .unwrap();
            aggregate.step(&mut first, &[int(i64::MIN)]).unwrap();
            aggregate.step(&mut first, &[float(0.0)]).unwrap();
            assert_eq!(aggregate.finalize(second).unwrap(), float(f64::INFINITY));
            let expected = if name == "avg" { -1.0 / 3.0 } else { -1.0 };
            assert_eq!(aggregate.finalize(first).unwrap(), float(expected));
        }
    }

    #[test]
    fn test_numeric_aggregates_retain_compensated_fractional_residue() {
        let rows = [float(1e16), float(1.0), float(-1e16)];
        assert_eq!(run_agg(&SumFunc, &rows), float(1.0));
        assert_eq!(run_agg(&TotalFunc, &rows), float(1.0));
        assert_eq!(run_agg(&AvgFunc, &rows), float(1.0 / 3.0));
    }

    // ── median ────────────────────────────────────────────────────────

    #[test]
    fn test_median_basic() {
        let r = run_agg(&MedianFunc, &[int(1), int(2), int(3), int(4), int(5)]);
        assert_float_eq(&r, 3.0);
    }

    #[test]
    fn test_median_even() {
        let r = run_agg(&MedianFunc, &[int(1), int(2), int(3), int(4)]);
        assert_float_eq(&r, 2.5);
    }

    #[test]
    fn test_median_null_skipped() {
        let r = run_agg(&MedianFunc, &[int(1), null(), int(3)]);
        assert_float_eq(&r, 2.0);
    }

    #[test]
    fn test_median_empty() {
        let r = run_agg(&MedianFunc, &[]);
        assert_eq!(r, SqliteValue::Null);
    }

    // ── percentile ────────────────────────────────────────────────────

    #[test]
    fn test_percentile_50() {
        // percentile(col, 50) = median
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(1), float(50.0)),
            (int(2), float(50.0)),
            (int(3), float(50.0)),
            (int(4), float(50.0)),
            (int(5), float(50.0)),
        ];
        let r = run_agg2(&PercentileFunc, &rows);
        assert_float_eq(&r, 3.0);
    }

    #[test]
    fn test_percentile_0() {
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(10), float(0.0)),
            (int(20), float(0.0)),
            (int(30), float(0.0)),
        ];
        let r = run_agg2(&PercentileFunc, &rows);
        assert_float_eq(&r, 10.0);
    }

    #[test]
    fn test_percentile_100() {
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(10), float(100.0)),
            (int(20), float(100.0)),
            (int(30), float(100.0)),
        ];
        let r = run_agg2(&PercentileFunc, &rows);
        assert_float_eq(&r, 30.0);
    }

    // ── percentile_cont ───────────────────────────────────────────────

    #[test]
    fn test_percentile_cont_basic() {
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(1), float(0.5)),
            (int(2), float(0.5)),
            (int(3), float(0.5)),
            (int(4), float(0.5)),
            (int(5), float(0.5)),
        ];
        let r = run_agg2(&PercentileContFunc, &rows);
        assert_float_eq(&r, 3.0);
    }

    // ── percentile_disc ───────────────────────────────────────────────

    #[test]
    fn test_percentile_disc_basic() {
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(1), float(0.5)),
            (int(2), float(0.5)),
            (int(3), float(0.5)),
            (int(4), float(0.5)),
            (int(5), float(0.5)),
        ];
        let r = run_agg2(&PercentileDiscFunc, &rows);
        // Discrete: returns an actual input value.
        match r {
            SqliteValue::Float(v) => {
                // Should be one of the actual input values (3.0 for 0.5 in 5 items).
                assert!(
                    [1.0, 2.0, 3.0, 4.0, 5.0].contains(&v),
                    "expected actual value, got {v}"
                );
            }
            other => {
                assert!(
                    matches!(other, SqliteValue::Float(_)),
                    "expected Float, got {other:?}"
                );
            }
        }
    }

    #[test]
    fn test_percentile_disc_no_interpolation() {
        // With 4 items at p=0.5, cont would interpolate, disc should not.
        let rows: Vec<(SqliteValue, SqliteValue)> = vec![
            (int(10), float(0.5)),
            (int(20), float(0.5)),
            (int(30), float(0.5)),
            (int(40), float(0.5)),
        ];
        let r = run_agg2(&PercentileDiscFunc, &rows);
        match r {
            SqliteValue::Float(v) => {
                // Must be one of {10, 20, 30, 40}, not 25.0.
                assert!(
                    [10.0, 20.0, 30.0, 40.0].contains(&v),
                    "disc must not interpolate: got {v}"
                );
            }
            other => {
                assert!(
                    matches!(other, SqliteValue::Float(_)),
                    "expected Float, got {other:?}"
                );
            }
        }
    }

    // ── percentile validation and SQLite rank semantics ───────────────

    #[test]
    fn test_percentile_invalid_fractions_error_even_for_null_data() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, maximum) in [
            ("percentile", 100.0),
            ("percentile_cont", 1.0),
            ("percentile_disc", 1.0),
        ] {
            let aggregate = registry.find_aggregate(name, 2).unwrap();
            for p in [
                null(),
                text("not numeric"),
                text("0.5xyz"),
                text(""),
                SqliteValue::Blob(vec![b'0'].into()),
                float(f64::NAN),
                float(f64::INFINITY),
                float(f64::NEG_INFINITY),
                float(-1.0),
                float(maximum + 1.0),
            ] {
                for y in [null(), int(10)] {
                    let mut state = aggregate.initial_state();
                    let error = aggregate.step(&mut state, &[y, p.clone()]).unwrap_err();
                    assert!(matches!(error, FrankenError::FunctionError(_)));
                }
            }
        }
    }

    #[test]
    fn test_percentile_numeric_text_fraction_is_not_numeric_text_data() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, fraction) in [
            ("percentile", " \t5e1\r\n"),
            ("percentile_cont", " \t.5\r\n"),
            ("percentile_disc", " \t.5\r\n"),
        ] {
            let aggregate = registry.find_aggregate(name, 2).unwrap();
            let mut state = aggregate.initial_state();
            for value in [10, 20, 30] {
                aggregate
                    .step(&mut state, &[int(value), text(fraction)])
                    .unwrap();
            }
            assert_eq!(aggregate.finalize(state).unwrap(), float(20.0));
            let mut state = aggregate.initial_state();
            assert!(
                aggregate
                    .step(&mut state, &[text("10"), text(fraction)])
                    .is_err()
            );
        }
    }

    #[test]
    fn test_median_and_percentiles_reject_non_numeric_and_infinite_data() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, arity) in [
            ("median", 1),
            ("percentile", 2),
            ("percentile_cont", 2),
            ("percentile_disc", 2),
        ] {
            let aggregate = registry.find_aggregate(name, arity).unwrap();
            for value in [
                text("12"),
                text("invalid"),
                SqliteValue::Blob(vec![b'1', b'2'].into()),
                float(f64::INFINITY),
                float(f64::NEG_INFINITY),
            ] {
                let mut state = aggregate.initial_state();
                let args = if arity == 1 {
                    vec![value]
                } else {
                    vec![value, float(0.5)]
                };
                let error = aggregate.step(&mut state, &args).unwrap_err();
                assert!(matches!(error, FrankenError::FunctionError(_)));
            }
        }
    }

    #[test]
    fn test_percentile_fraction_is_checked_on_null_rows() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, scale) in [
            ("percentile", 100.0),
            ("percentile_cont", 1.0),
            ("percentile_disc", 1.0),
        ] {
            let aggregate = registry.find_aggregate(name, 2).unwrap();
            for (first, second) in [(null(), int(10)), (int(10), null())] {
                let mut state = aggregate.initial_state();
                aggregate
                    .step(&mut state, &[first, float(0.5 * scale)])
                    .unwrap();
                assert!(
                    aggregate
                        .step(&mut state, &[second, float(0.6 * scale)])
                        .is_err()
                );
            }
        }
    }

    #[test]
    fn test_percentile_fraction_tolerance_is_normalized_and_does_not_drift() {
        for (name, scale) in [
            ("percentile", 100.0),
            ("percentile_cont", 1.0),
            ("percentile_disc", 1.0),
        ] {
            let mut state = PercentileState {
                values: Vec::new(),
                p: None,
            };
            percentile_step(&mut state, &[null(), float(0.5 * scale)], scale, name).unwrap();
            percentile_step(&mut state, &[int(10), float(0.50075 * scale)], scale, name).unwrap();
            assert!(
                percentile_step(&mut state, &[int(20), float(0.5015 * scale)], scale, name,)
                    .is_err()
            );
            assert_eq!(state.p, Some(0.5));
            assert_eq!(state.values, vec![10.0]);
        }
    }

    #[test]
    fn test_percentile_disc_uses_lower_continuous_rank() {
        for (p, expected) in [
            (0.0, 10.0),
            (0.26, 10.0),
            (0.5, 20.0),
            (0.75, 30.0),
            (0.99, 30.0),
            (1.0, 40.0),
        ] {
            let rows: Vec<_> = [40, 10, 30, 20]
                .into_iter()
                .map(|y| (int(y), float(p)))
                .collect();
            assert_eq!(run_agg2(&PercentileDiscFunc, &rows), float(expected));
        }
        let rows = [(int(10), float(0.99)), (int(20), float(0.99))];
        assert_eq!(run_agg2(&PercentileDiscFunc, &rows), float(10.0));
    }

    #[test]
    fn test_percentile_cont_interpolation_and_percent_scale_agree() {
        for (p, expected) in [(0.0, 10.0), (0.25, 17.5), (0.5, 25.0), (1.0, 40.0)] {
            let rows: Vec<_> = [40, 10, 30, 20]
                .into_iter()
                .map(|y| (int(y), float(p)))
                .collect();
            assert_eq!(run_agg2(&PercentileContFunc, &rows), float(expected));
            let rows: Vec<_> = rows
                .into_iter()
                .map(|(y, _)| (y, float(p * 100.0)))
                .collect();
            assert_eq!(run_agg2(&PercentileFunc, &rows), float(expected));
        }
    }

    #[test]
    fn test_percentile_empty_singleton_and_nan_data() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, arity) in [
            ("median", 1),
            ("percentile", 2),
            ("percentile_cont", 2),
            ("percentile_disc", 2),
        ] {
            let aggregate = registry.find_aggregate(name, arity).unwrap();
            assert_eq!(
                aggregate.finalize(aggregate.initial_state()).unwrap(),
                null()
            );
            let mut state = aggregate.initial_state();
            for value in [null(), float(f64::NAN)] {
                let args = if arity == 1 {
                    vec![value]
                } else {
                    vec![value, float(0.5)]
                };
                aggregate.step(&mut state, &args).unwrap();
            }
            assert_eq!(aggregate.finalize(state).unwrap(), null());
            let mut state = aggregate.initial_state();
            for value in [null(), float(f64::NAN), int(7)] {
                let args = if arity == 1 {
                    vec![value]
                } else {
                    vec![value, float(0.5)]
                };
                aggregate.step(&mut state, &args).unwrap();
            }
            assert_eq!(aggregate.finalize(state).unwrap(), float(7.0));
        }
    }

    #[test]
    fn test_percentile_interpolation_overflows_to_infinity_like_stock() {
        // Stock 3.54.1 built with SQLITE_ENABLE_PERCENTILE returns +Inf
        // (`quote()` shows 9.0e+999) for median(-1e308, 1e308): its
        // `v1 + (v2 - v1) * frac` overflows in the difference. This used to
        // assert a finite 0.0 from a weighted-endpoint formula stock does not
        // use (bd-f9nrj).
        let rows = [float(-f64::MAX), float(f64::MAX)];
        assert_eq!(run_agg(&MedianFunc, &rows), float(f64::INFINITY));
        let rows = [
            (float(-f64::MAX), float(0.5)),
            (float(f64::MAX), float(0.5)),
        ];
        assert_eq!(run_agg2(&PercentileContFunc, &rows), float(f64::INFINITY));
        // The discrete form never interpolates.
        assert_eq!(run_agg2(&PercentileDiscFunc, &rows), float(-f64::MAX));
    }

    #[test]
    fn test_percentile_interpolation_matches_stock_bits() {
        // Each expectation is stock's `printf('%!.17g', ...)` from the
        // amalgamation built with SQLITE_ENABLE_PERCENTILE. The
        // weighted-endpoint formula gave 2.0900000000000003 and 2.0e-300.
        let rows: Vec<_> = [1.1, 2.2, 3.3, 4.4]
            .into_iter()
            .map(|y| (float(y), float(0.3)))
            .collect();
        assert_eq!(run_agg2(&PercentileContFunc, &rows), float(2.09));
        assert_eq!(
            run_agg(&MedianFunc, &[float(1e-300), float(3e-300)]),
            float(2.000_000_000_000_000_4e-300)
        );
        let rows: Vec<_> = [0.3, 0.6, 0.9]
            .into_iter()
            .map(|y| (float(y), float(66.6)))
            .collect();
        assert_eq!(run_agg2(&PercentileFunc, &rows), float(0.6996));
        let rows: Vec<_> = [0.1, 0.7, 0.2]
            .into_iter()
            .map(|y| (float(y), float(0.3)))
            .collect();
        assert_eq!(run_agg2(&PercentileContFunc, &rows), float(0.16));
    }

    #[test]
    fn test_percentile_family_registers_window_forms() {
        let mut registry = FunctionRegistry::new();
        crate::window_builtins::register_window_builtins(&mut registry);
        for (name, arity) in [
            ("median", 1),
            ("percentile", 2),
            ("percentile_cont", 2),
            ("percentile_disc", 2),
        ] {
            let form = registry.find_window(name, arity).expect(name);
            assert!(form.value(&form.initial_state()).is_ok(), "{name}");
            // As in stock, a known name with another number of arguments is
            // that error, not an unknown function.
            let refused = registry.find_window(name, 3 - arity).expect(name);
            let error = refused.value(&refused.initial_state()).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains(&format!("wrong number of arguments to function {name}()")),
                "{name}: {error}"
            );
        }
        assert!(registry.find_window("median_of_nothing", 1).is_none());
    }

    #[test]
    fn test_window_percentile_steps_removes_and_reads_the_frame() {
        let median = WindowPercentileFunc::MEDIAN;
        let mut state = median.initial_state();
        assert_eq!(median.value(&state).unwrap(), null());
        for y in [int(5), int(5), null(), int(1)] {
            median.step(&mut state, &[y]).unwrap();
        }
        assert_eq!(median.value(&state).unwrap(), float(5.0));
        // One of two equal values leaves, as stock's percentInverse takes one.
        median.inverse(&mut state, &[int(5)]).unwrap();
        assert_eq!(median.value(&state).unwrap(), float(3.0));
        // A NULL, a value not in the frame, and a value step would refuse
        // are skipped without an error.
        for y in [null(), int(99), text("x"), float(f64::INFINITY)] {
            median.inverse(&mut state, &[y]).unwrap();
        }
        assert_eq!(median.value(&state).unwrap(), float(3.0));
        median.step(&mut state, &[float(8.0)]).unwrap();
        assert_eq!(median.value(&state).unwrap(), float(5.0));
        for y in [int(1), int(5), float(8.0)] {
            median.inverse(&mut state, &[y]).unwrap();
        }
        assert_eq!(median.value(&state).unwrap(), null());
        assert_eq!(median.finalize(state).unwrap(), null());

        // The same step errors as the aggregate.
        let mut state = median.initial_state();
        let err = median.step(&mut state, &[text("7")]).unwrap_err();
        assert!(err.to_string().contains("input to median() is not numeric"));

        let disc = WindowPercentileFunc::PERCENTILE_DISC;
        let mut state = disc.initial_state();
        for y in [5, 5, 1, 8] {
            disc.step(&mut state, &[int(y), float(0.9)]).unwrap();
        }
        assert_eq!(disc.value(&state).unwrap(), float(5.0));
        disc.inverse(&mut state, &[int(1), float(0.9)]).unwrap();
        assert_eq!(disc.value(&state).unwrap(), float(5.0));
        // The fraction must still match the partition's first row.
        let err = disc
            .step(&mut state, &[int(2), float(0.5)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not the same for all input rows"), "{err}");

        let percentile = WindowPercentileFunc::PERCENTILE;
        let mut state = percentile.initial_state();
        for y in [1, 2, 3, 4] {
            percentile.step(&mut state, &[int(y), int(25)]).unwrap();
        }
        assert_eq!(percentile.value(&state).unwrap(), float(1.75));
        let err = percentile
            .step(&mut state, &[int(1), int(101)])
            .unwrap_err()
            .to_string();
        assert!(err.contains("is not between 0.0 and 100.0"), "{err}");
    }

    #[test]
    fn test_percentile_rejected_row_does_not_change_state() {
        let mut state = PercentileContFunc.initial_state();
        assert!(
            PercentileContFunc
                .step(&mut state, &[text("invalid"), float(0.25)])
                .is_err()
        );
        assert_eq!(state.p, None);
        assert!(state.values.is_empty());
        PercentileContFunc
            .step(&mut state, &[int(10), float(0.5)])
            .unwrap();
        assert!(
            PercentileContFunc
                .step(&mut state, &[int(20), null()])
                .is_err()
        );
        assert_eq!(state.p, Some(0.5));
        assert_eq!(state.values, vec![10.0]);
    }

    #[test]
    fn test_percentile_typed_affinity_keeps_group_fractions_independent() {
        let mut registry = FunctionRegistry::new();
        register_aggregate_builtins(&mut registry);
        for (name, scale) in [
            ("percentile", 100.0),
            ("percentile_cont", 1.0),
            ("percentile_disc", 1.0),
        ] {
            let aggregate = registry.find_aggregate(name, 2).unwrap();
            let mut first = aggregate.initial_state();
            let mut second = aggregate.initial_state();
            let first_p = text(&(0.25 * scale).to_string());
            let second_p = text(&(0.75 * scale).to_string());
            for (a, b) in [(10, 100), (20, 200)] {
                aggregate
                    .step(&mut first, &[int(a), first_p.clone()])
                    .unwrap();
                aggregate
                    .step(&mut second, &[int(b), second_p.clone()])
                    .unwrap();
            }
            assert!(matches!(first_p, SqliteValue::Text(_)));
            assert!(matches!(second_p, SqliteValue::Text(_)));
            let (expected_first, expected_second) = if name == "percentile_disc" {
                (10.0, 100.0)
            } else {
                (12.5, 175.0)
            };
            assert_eq!(aggregate.finalize(first).unwrap(), float(expected_first));
            assert_eq!(aggregate.finalize(second).unwrap(), float(expected_second));
        }
    }

    // ── string_agg (alias) ────────────────────────────────────────────

    #[test]
    fn test_string_agg_alias() {
        let mut reg = FunctionRegistry::new();
        register_aggregate_builtins(&mut reg);
        let sa = reg
            .find_aggregate("string_agg", 2)
            .expect("string_agg registered");
        let mut state = sa.initial_state();
        sa.step(&mut state, &[text("a"), text(",")]).unwrap();
        sa.step(&mut state, &[text("b"), text(",")]).unwrap();
        let r = sa.finalize(state).unwrap();
        assert_eq!(r, SqliteValue::Text("a,b".into()));
    }

    // ── registration ──────────────────────────────────────────────────

    #[test]
    fn test_register_aggregate_builtins_all_present() {
        let mut reg = FunctionRegistry::new();
        register_aggregate_builtins(&mut reg);

        let expected = [
            ("avg", 1),
            ("count", 0), // count(*)
            ("count", 1), // count(X)
            ("max", 1),
            ("min", 1),
            ("sum", 1),
            ("total", 1),
            ("median", 1),
            ("percentile", 2),
            ("percentile_cont", 2),
            ("percentile_disc", 2),
            ("string_agg", 2),
        ];

        for (name, arity) in expected {
            assert!(
                reg.find_aggregate(name, arity).is_some(),
                "aggregate '{name}/{arity}' not registered"
            );
        }

        // group_concat is variadic
        assert!(reg.find_aggregate("group_concat", 1).is_some());
        assert!(reg.find_aggregate("group_concat", 2).is_some());

        let group_concat_zero = reg.find_aggregate("group_concat", 0).unwrap();
        let err = group_concat_zero
            .finalize(group_concat_zero.initial_state())
            .expect_err("group_concat() should reject zero arguments");
        assert!(
            matches!(&err, FrankenError::FunctionError(message)
                if message == "wrong number of arguments to function group_concat()"),
            "unexpected error: {err:?}"
        );
    }

    // ── E2E: full lifecycle through registry ──────────────────────────

    #[test]
    fn test_e2e_registry_invoke_aggregates() {
        let mut reg = FunctionRegistry::new();
        register_aggregate_builtins(&mut reg);

        // avg through registry
        let avg = reg.find_aggregate("avg", 1).unwrap();
        let mut state = avg.initial_state();
        avg.step(&mut state, &[int(10)]).unwrap();
        avg.step(&mut state, &[int(20)]).unwrap();
        avg.step(&mut state, &[int(30)]).unwrap();
        let r = avg.finalize(state).unwrap();
        assert_float_eq(&r, 20.0);

        // sum through registry
        let sum = reg.find_aggregate("sum", 1).unwrap();
        let mut state = sum.initial_state();
        sum.step(&mut state, &[int(1)]).unwrap();
        sum.step(&mut state, &[int(2)]).unwrap();
        sum.step(&mut state, &[int(3)]).unwrap();
        let r = sum.finalize(state).unwrap();
        assert_eq!(r, int(6));
    }
}
