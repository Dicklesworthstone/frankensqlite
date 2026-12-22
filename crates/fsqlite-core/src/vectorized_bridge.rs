//! Live bridge from statement execution to the vectorized operators (#551).
//!
//! It connects `fsqlite-core` to `vectorized_hash_join`, `vectorized_agg` and
//! `vectorized_sort` in `fsqlite-vdbe`, with inspectable execution-route
//! reporting, explicit fallback reasons, cancellation checks, bounded-memory
//! spill, and memory-exhaustion handling.

#![forbid(unsafe_code)]

use std::cell::RefCell;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
#[cfg(not(target_arch = "wasm32"))]
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::time::Instant;

use fsqlite_ast::{JoinKind, NullsOrder};
use fsqlite_error::{FrankenError, Result};
use fsqlite_types::cx::Cx;
use fsqlite_types::value::SqliteValue;
use fsqlite_vdbe::vectorized::{
    Batch, ColumnData, ColumnSpec, ColumnVectorType, DEFAULT_BATCH_ROW_CAPACITY,
};
use fsqlite_vdbe::vectorized_agg::{AggregateOp, AggregateSpec, aggregate_batch_hash};
use fsqlite_vdbe::vectorized_hash_join::{HashJoinProbe, JoinType, hash_join_build};
use fsqlite_vdbe::vectorized_sort::{NullOrdering, SortDirection, SortKeySpec, sort_batch};

use crate::connection::Row;

/// Maximum rows packed into a single `fsqlite_vdbe::vectorized::Batch`
/// (`SelectionVector` indexes rows with `u16`).
const MAX_SINGLE_BATCH_ROWS: usize = 32_768;

/// Connection-level execution route & resource policy for vectorized operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecutionRoutePolicy {
    /// Whether eligible joins, sorts, and aggregates route through
    /// `fsqlite-vdbe::vectorized_*` operators (`PRAGMA fsqlite.vectorized_execution`).
    /// Off by default: up to 20,000 rows, grouping and joins measured up to 2.6
    /// times slower than the scalar route (docs/progress/perf-negative-results.md).
    pub vectorized_enabled: bool,
    /// Optional operator memory budget in bytes (`0` = unbounded).
    /// (`PRAGMA fsqlite.operator_memory_limit_bytes`).
    pub operator_memory_limit_bytes: usize,
    /// When `operator_memory_limit_bytes > 0` is exceeded, spill partitioned or
    /// sorted runs to temporary storage instead of failing with `OutOfMemory`
    /// (`PRAGMA fsqlite.operator_spill_enabled`).
    pub operator_spill_enabled: bool,
}

impl Default for ExecutionRoutePolicy {
    fn default() -> Self {
        Self {
            vectorized_enabled: false,
            operator_memory_limit_bytes: 0,
            operator_spill_enabled: true,
        }
    }
}

/// Inspectable execution-route telemetry recorded per executed SQL statement.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExecutionRouteReport {
    /// Coarse SQL statement category (`select`, `join`, `aggregate`, `sort`,
    /// `cte`, `window`, `insert_select`, `dml`, `ddl`, `pragma`).
    pub statement_kind: String,
    /// Whether `fsqlite-planner` participated in access-path or join-order
    /// planning for this statement.
    pub planner_used: bool,
    /// Primary physical operator that served the statement.
    pub physical_operator: String,
    /// Distinct `fsqlite-vdbe::vectorized_*` operators that processed input rows.
    pub vectorized_operators: Vec<String>,
    /// Total input rows actually processed by `fsqlite-vdbe::vectorized_*` kernels.
    pub vectorized_rows_processed: u64,
    /// Explicit machine-readable reason when a vectorized/optimized path was
    /// disabled or declined in favor of the scalar/compatibility path.
    pub fallback_reason: Option<String>,
    /// Number of external spill runs written to temp storage (0 if in-memory).
    pub spilled_runs: u64,
    /// Total bytes written to temporary spill files (0 if in-memory).
    pub spilled_bytes: u64,
    /// Wall-clock nanoseconds spent in planner decision logic.
    pub planning_ns: u64,
    /// Wall-clock nanoseconds spent converting rows to/from columnar `Batch`es.
    pub conversion_ns: u64,
    /// Wall-clock nanoseconds spent executing the physical operator(s).
    pub execution_ns: u64,
    /// Peak estimated operator working-set memory in bytes (including batches
    /// and hash tables, charged per statement).
    pub peak_operator_bytes: u64,
}

impl ExecutionRouteReport {
    /// True only when at least one real `fsqlite-vdbe::vectorized_*` operator
    /// processed input rows (an all-fallback run always returns `false`).
    #[must_use]
    pub fn has_vectorized_coverage(&self) -> bool {
        !self.vectorized_operators.is_empty() && self.vectorized_rows_processed > 0
    }
}

#[derive(Debug, Default)]
struct ActiveRouteFrame {
    report: ExecutionRouteReport,
    policy: ExecutionRoutePolicy,
    cx: Option<Cx>,
    started_at: Option<Instant>,
}

thread_local! {
    static ACTIVE_ROUTE_STACK: RefCell<Vec<ActiveRouteFrame>> = const { RefCell::new(Vec::new()) };
}

/// RAII scope tracking execution-route telemetry across one SQL statement.
///
/// Nested scopes merge their operator, planner, timing, spill, and peak-memory
/// evidence into their parent upon drop.
pub struct ExecutionRouteScope {
    active: bool,
}

impl ExecutionRouteScope {
    /// Enter a new route-tracking scope for `statement_kind`.
    #[must_use]
    pub fn enter(
        statement_kind: &'static str,
        policy: ExecutionRoutePolicy,
        cx: Option<Cx>,
    ) -> Self {
        ACTIVE_ROUTE_STACK.with(|stack| {
            stack.borrow_mut().push(ActiveRouteFrame {
                report: ExecutionRouteReport {
                    statement_kind: statement_kind.to_owned(),
                    physical_operator: "unclassified".to_owned(),
                    ..ExecutionRouteReport::default()
                },
                policy,
                cx,
                started_at: Some(Instant::now()),
            });
        });
        Self { active: true }
    }

    /// Finish the scope and return its completed [`ExecutionRouteReport`].
    /// If an enclosing scope exists, its telemetry is merged upward as well.
    #[must_use]
    pub fn finish(mut self) -> ExecutionRouteReport {
        self.active = false;
        pop_and_merge_route_frame()
    }
}

impl Drop for ExecutionRouteScope {
    fn drop(&mut self) {
        if self.active {
            self.active = false;
            let _ = pop_and_merge_route_frame();
        }
    }
}

fn pop_and_merge_route_frame() -> ExecutionRouteReport {
    ACTIVE_ROUTE_STACK.with(|stack| {
        let mut guard = stack.borrow_mut();
        let Some(mut frame) = guard.pop() else {
            return ExecutionRouteReport::default();
        };
        if let Some(started) = frame.started_at {
            let total_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            if frame.report.execution_ns == 0 {
                frame.report.execution_ns = total_ns;
            }
        }
        if let Some(parent) = guard.last_mut() {
            parent.report.planner_used |= frame.report.planner_used;
            for op in &frame.report.vectorized_operators {
                if !parent.report.vectorized_operators.contains(op) {
                    parent.report.vectorized_operators.push(op.clone());
                }
            }
            parent.report.vectorized_rows_processed = parent
                .report
                .vectorized_rows_processed
                .saturating_add(frame.report.vectorized_rows_processed);
            parent.report.spilled_runs = parent
                .report
                .spilled_runs
                .saturating_add(frame.report.spilled_runs);
            parent.report.spilled_bytes = parent
                .report
                .spilled_bytes
                .saturating_add(frame.report.spilled_bytes);
            parent.report.planning_ns = parent
                .report
                .planning_ns
                .saturating_add(frame.report.planning_ns);
            parent.report.conversion_ns = parent
                .report
                .conversion_ns
                .saturating_add(frame.report.conversion_ns);
            parent.report.peak_operator_bytes = parent
                .report
                .peak_operator_bytes
                .max(frame.report.peak_operator_bytes);
            if parent.report.physical_operator == "unclassified"
                && frame.report.physical_operator != "unclassified"
            {
                parent
                    .report
                    .physical_operator
                    .clone_from(&frame.report.physical_operator);
            }
            if parent.report.fallback_reason.is_none() && frame.report.fallback_reason.is_some() {
                parent
                    .report
                    .fallback_reason
                    .clone_from(&frame.report.fallback_reason);
            }
        }
        frame.report
    })
}

/// Current nesting depth of active route scopes (0 when outside any scope).
#[must_use]
pub fn active_route_depth() -> usize {
    ACTIVE_ROUTE_STACK.with(|stack| stack.borrow().len())
}

/// Read the active connection's [`ExecutionRoutePolicy`] inside the current
/// statement scope (defaults to enabled/unbounded when outside a scope).
#[must_use]
pub fn current_route_policy() -> ExecutionRoutePolicy {
    ACTIVE_ROUTE_STACK.with(|stack| {
        stack
            .borrow()
            .last()
            .map_or_else(ExecutionRoutePolicy::default, |f| f.policy)
    })
}

/// Clone the active statement's cancellation [`Cx`], if inside an active route scope.
#[must_use]
pub fn current_route_cx() -> Option<Cx> {
    ACTIVE_ROUTE_STACK.with(|stack| stack.borrow().last().and_then(|f| f.cx.clone()))
}

/// Record that `fsqlite-planner` participated in planning the current statement.
pub fn record_planner_activity(planning_ns: u64) {
    ACTIVE_ROUTE_STACK.with(|stack| {
        if let Some(frame) = stack.borrow_mut().last_mut() {
            frame.report.planner_used = true;
            frame.report.planning_ns = frame.report.planning_ns.saturating_add(planning_ns);
        }
    });
}

/// Record the primary physical operator label for the current statement.
pub fn record_physical_operator(op: &str) {
    ACTIVE_ROUTE_STACK.with(|stack| {
        if let Some(frame) = stack.borrow_mut().last_mut() {
            // Do not overwrite a concrete vectorized operator with a generic wrapper label.
            if frame.report.physical_operator == "unclassified"
                || frame.report.physical_operator == "vdbe_table_program"
                || op.starts_with("vectorized_")
            {
                op.clone_into(&mut frame.report.physical_operator);
            }
        }
    });
}

/// Record a real `fsqlite-vdbe::vectorized_*` operator execution with its
/// processed row count, conversion/execution timings, peak bytes, and optional
/// spill stats.
pub fn record_vectorized_operator(
    operator_name: &str,
    rows_processed: u64,
    conversion_ns: u64,
    execution_ns: u64,
    peak_bytes: u64,
    spilled_runs: u64,
    spilled_bytes: u64,
) {
    ACTIVE_ROUTE_STACK.with(|stack| {
        if let Some(frame) = stack.borrow_mut().last_mut() {
            let op = operator_name.to_owned();
            if !frame.report.vectorized_operators.contains(&op) {
                frame.report.vectorized_operators.push(op.clone());
            }
            frame.report.physical_operator = op;
            frame.report.vectorized_rows_processed = frame
                .report
                .vectorized_rows_processed
                .saturating_add(rows_processed);
            frame.report.conversion_ns = frame.report.conversion_ns.saturating_add(conversion_ns);
            frame.report.execution_ns = frame.report.execution_ns.saturating_add(execution_ns);
            frame.report.peak_operator_bytes = frame.report.peak_operator_bytes.max(peak_bytes);
            frame.report.spilled_runs = frame.report.spilled_runs.saturating_add(spilled_runs);
            frame.report.spilled_bytes = frame.report.spilled_bytes.saturating_add(spilled_bytes);
        }
    });
}

/// Record an explicit fallback reason when an optimized/vectorized path was
/// bypassed or declined.
pub fn record_route_fallback(operator_label: &str, reason: &str) {
    ACTIVE_ROUTE_STACK.with(|stack| {
        if let Some(frame) = stack.borrow_mut().last_mut() {
            if frame.report.physical_operator == "unclassified" {
                operator_label.clone_into(&mut frame.report.physical_operator);
            }
            if frame.report.fallback_reason.is_none() {
                frame.report.fallback_reason = Some(reason.to_owned());
            }
        }
    });
}

/// Outcome of attempting a vectorized operator before falling back to scalar.
#[derive(Debug)]
pub enum VectorizedOutcome<T> {
    /// Vectorized operator executed and produced the exact SQL result.
    Executed(T),
    /// Input or policy was ineligible; caller should run the exact scalar path
    /// (reason has already been recorded in the active route scope).
    Fallback(&'static str),
}

// ── Homogeneous Column Type Inference & Row <-> Batch Conversion ───────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InferredColumnType {
    AllNull,
    Int64,
    Float64,
    Text,
    Binary,
}

impl InferredColumnType {
    fn to_vector_type(self) -> ColumnVectorType {
        match self {
            // All-NULL columns are represented as Int64 with an all-0 validity bitmap;
            // batch_to_rows restores every invalid lane to SqliteValue::Null.
            Self::AllNull | Self::Int64 => ColumnVectorType::Int64,
            Self::Float64 => ColumnVectorType::Float64,
            Self::Text => ColumnVectorType::Text,
            Self::Binary => ColumnVectorType::Binary,
        }
    }
}

fn infer_column_types(
    rows: &[Vec<SqliteValue>],
    width: usize,
) -> std::result::Result<Vec<InferredColumnType>, &'static str> {
    let mut types = vec![InferredColumnType::AllNull; width];
    for row in rows {
        if row.len() < width {
            return Err("ragged_row_width");
        }
        for (col_idx, slot) in types.iter_mut().enumerate() {
            let v_kind = match &row[col_idx] {
                SqliteValue::Null => continue,
                SqliteValue::Integer(_) => InferredColumnType::Int64,
                SqliteValue::Float(f) if f.is_nan() => continue,
                SqliteValue::Float(_) => InferredColumnType::Float64,
                SqliteValue::Text(_) => InferredColumnType::Text,
                SqliteValue::Blob(_) => InferredColumnType::Binary,
            };
            if *slot == InferredColumnType::AllNull {
                *slot = v_kind;
            } else if *slot != v_kind {
                return Err("mixed_column_storage_class");
            }
        }
    }
    Ok(types)
}

fn infer_row_struct_column_types(
    rows: &[Row],
    width: usize,
) -> std::result::Result<Vec<InferredColumnType>, &'static str> {
    let mut types = vec![InferredColumnType::AllNull; width];
    for row in rows {
        let vals = row.values();
        if vals.len() < width {
            return Err("ragged_row_width");
        }
        for (col_idx, slot) in types.iter_mut().enumerate() {
            let v_kind = match &vals[col_idx] {
                SqliteValue::Null => continue,
                SqliteValue::Integer(_) => InferredColumnType::Int64,
                SqliteValue::Float(f) if f.is_nan() => continue,
                SqliteValue::Float(_) => InferredColumnType::Float64,
                SqliteValue::Text(_) => InferredColumnType::Text,
                SqliteValue::Blob(_) => InferredColumnType::Binary,
            };
            if *slot == InferredColumnType::AllNull {
                *slot = v_kind;
            } else if *slot != v_kind {
                return Err("mixed_column_storage_class");
            }
        }
    }
    Ok(types)
}

fn estimate_row_bytes(values: &[SqliteValue]) -> usize {
    let mut bytes = std::mem::size_of::<Vec<SqliteValue>>() + std::mem::size_of_val(values);
    for val in values {
        match val {
            SqliteValue::Text(s) => bytes += s.len(),
            SqliteValue::Blob(b) => bytes += b.len(),
            SqliteValue::Null | SqliteValue::Integer(_) | SqliteValue::Float(_) => {}
        }
    }
    bytes.max(16)
}

fn estimate_rows_bytes(rows: &[Vec<SqliteValue>]) -> usize {
    rows.iter().map(|r| estimate_row_bytes(r)).sum()
}

fn estimate_row_structs_bytes(rows: &[Row]) -> usize {
    rows.iter().map(|r| estimate_row_bytes(r.values())).sum()
}

fn build_batch_from_slice(
    rows: &[Vec<SqliteValue>],
    types: &[InferredColumnType],
) -> std::result::Result<Batch, String> {
    let specs: Vec<ColumnSpec> = types
        .iter()
        .enumerate()
        .map(|(i, ty)| ColumnSpec::new(format!("c{i}"), ty.to_vector_type()))
        .collect();
    let capacity = rows.len().max(DEFAULT_BATCH_ROW_CAPACITY);
    // Normalize NaN floats to NULL (SQLite semantics) and exact widths.
    let width = types.len();
    let mut normalized = Vec::with_capacity(rows.len());
    for row in rows {
        let mut out = Vec::with_capacity(width);
        for v in &row[..width] {
            match v {
                SqliteValue::Float(f) if f.is_nan() => out.push(SqliteValue::Null),
                other => out.push(other.clone()),
            }
        }
        normalized.push(out);
    }
    Batch::from_rows(&normalized, &specs, capacity).map_err(|e| e.to_string())
}

fn extract_batch_rows(batch: &Batch) -> Vec<Vec<SqliteValue>> {
    let sel = batch.selection();
    let cols = batch.columns();
    let mut out = Vec::with_capacity(sel.len());
    for &row_idx_u16 in sel.as_slice() {
        let row_idx = usize::from(row_idx_u16);
        let mut row = Vec::with_capacity(cols.len());
        for col in cols {
            if !col.validity.is_valid(row_idx) {
                row.push(SqliteValue::Null);
                continue;
            }
            let val = match &col.data {
                ColumnData::Int8(v) => SqliteValue::Integer(i64::from(v.as_slice()[row_idx])),
                ColumnData::Int16(v) => SqliteValue::Integer(i64::from(v.as_slice()[row_idx])),
                ColumnData::Int32(v) => SqliteValue::Integer(i64::from(v.as_slice()[row_idx])),
                ColumnData::Int64(v) => SqliteValue::Integer(v.as_slice()[row_idx]),
                ColumnData::Float32(v) => SqliteValue::Float(f64::from(v.as_slice()[row_idx])),
                ColumnData::Float64(v) => SqliteValue::Float(v.as_slice()[row_idx]),
                ColumnData::Text { offsets, data } => {
                    let start = offsets[row_idx] as usize;
                    let end = offsets[row_idx + 1] as usize;
                    let text = String::from_utf8_lossy(&data[start..end]).into_owned();
                    SqliteValue::Text(text.into())
                }
                ColumnData::Binary { offsets, data } => {
                    let start = offsets[row_idx] as usize;
                    let end = offsets[row_idx + 1] as usize;
                    SqliteValue::Blob(data[start..end].to_vec().into())
                }
            };
            row.push(val);
        }
        out.push(row);
    }
    out
}

// ── Compact Binary Spill Codec (Native Anonymous Temp Files) ───────────────

#[cfg(not(target_arch = "wasm32"))]
fn write_spilled_row(writer: &mut impl Write, row: &[SqliteValue]) -> Result<u64> {
    let mut written = 0u64;
    let col_count = u32::try_from(row.len()).map_err(|_| FrankenError::OutOfMemory)?;
    writer
        .write_all(&col_count.to_le_bytes())
        .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
    written += 4;
    for val in row {
        match val {
            SqliteValue::Null => {
                writer
                    .write_all(&[0u8])
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                written += 1;
            }
            SqliteValue::Integer(i) => {
                writer
                    .write_all(&[1u8])
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(&i.to_le_bytes())
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                written += 9;
            }
            SqliteValue::Float(f) => {
                writer
                    .write_all(&[2u8])
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(&f.to_bits().to_le_bytes())
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                written += 9;
            }
            SqliteValue::Text(s) => {
                let bytes = s.as_bytes();
                let len = u32::try_from(bytes.len()).map_err(|_| FrankenError::OutOfMemory)?;
                writer
                    .write_all(&[3u8])
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(&len.to_le_bytes())
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(bytes)
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                written += 5 + u64::from(len);
            }
            SqliteValue::Blob(b) => {
                let len = u32::try_from(b.len()).map_err(|_| FrankenError::OutOfMemory)?;
                writer
                    .write_all(&[4u8])
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(&len.to_le_bytes())
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                writer
                    .write_all(b)
                    .map_err(|e| FrankenError::Internal(format!("spill write failed: {e}")))?;
                written += 5 + u64::from(len);
            }
        }
    }
    Ok(written)
}

#[cfg(not(target_arch = "wasm32"))]
fn read_spilled_row(reader: &mut impl Read) -> Result<Option<Vec<SqliteValue>>> {
    let mut header = [0u8; 4];
    match reader.read_exact(&mut header) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(FrankenError::Internal(format!("spill read failed: {e}"))),
    }
    let col_count = u32::from_le_bytes(header) as usize;
    let mut row = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let mut tag = [0u8; 1];
        reader
            .read_exact(&mut tag)
            .map_err(|e| FrankenError::Internal(format!("spill read tag failed: {e}")))?;
        match tag[0] {
            0 => row.push(SqliteValue::Null),
            1 => {
                let mut buf = [0u8; 8];
                reader
                    .read_exact(&mut buf)
                    .map_err(|e| FrankenError::Internal(format!("spill read i64 failed: {e}")))?;
                row.push(SqliteValue::Integer(i64::from_le_bytes(buf)));
            }
            2 => {
                let mut buf = [0u8; 8];
                reader
                    .read_exact(&mut buf)
                    .map_err(|e| FrankenError::Internal(format!("spill read f64 failed: {e}")))?;
                row.push(SqliteValue::Float(f64::from_bits(u64::from_le_bytes(buf))));
            }
            3 => {
                let mut lbuf = [0u8; 4];
                reader
                    .read_exact(&mut lbuf)
                    .map_err(|e| FrankenError::Internal(format!("spill read text len failed: {e}")))?;
                let len = u32::from_le_bytes(lbuf) as usize;
                let mut buf = vec![0u8; len];
                reader
                    .read_exact(&mut buf)
                    .map_err(|e| FrankenError::Internal(format!("spill read text failed: {e}")))?;
                let text = String::from_utf8(buf)
                    .map_err(|e| FrankenError::Internal(format!("spill utf8 invalid: {e}")))?;
                row.push(SqliteValue::Text(text.into()));
            }
            4 => {
                let mut lbuf = [0u8; 4];
                reader
                    .read_exact(&mut lbuf)
                    .map_err(|e| FrankenError::Internal(format!("spill read blob len failed: {e}")))?;
                let len = u32::from_le_bytes(lbuf) as usize;
                let mut buf = vec![0u8; len];
                reader
                    .read_exact(&mut buf)
                    .map_err(|e| FrankenError::Internal(format!("spill read blob failed: {e}")))?;
                row.push(SqliteValue::Blob(buf.into()));
            }
            other => {
                return Err(FrankenError::Internal(format!(
                    "corrupt spill value tag {other}"
                )));
            }
        }
    }
    Ok(Some(row))
}

fn check_cancelled(cx: Option<&Cx>) -> Result<()> {
    if let Some(cx) = cx
        && (cx.is_cancel_requested() || cx.checkpoint().is_err())
    {
        return Err(FrankenError::Abort);
    }
    Ok(())
}

// ── 1. Vectorized Hash Join Bridge ─────────────────────────────────────────

/// Execute an eligible binary equi-join (`INNER` or `LEFT`) vectorized.
///
/// Runs `fsqlite_vdbe::vectorized_hash_join::{hash_join_build, HashJoinProbe}`
/// with cancellation, memory-limit enforcement, and optional hash-partitioned
/// temp-file spill.
#[allow(clippy::too_many_arguments)]
pub fn try_vectorized_hash_join(
    cx: Option<&Cx>,
    left: &[Vec<SqliteValue>],
    right: &[Vec<SqliteValue>],
    left_width: usize,
    right_width: usize,
    kind: JoinKind,
    equi_pairs: &[(usize, usize)],
    pair_is_numeric_affinity: &[bool],
    policy: ExecutionRoutePolicy,
) -> Result<VectorizedOutcome<Vec<Vec<SqliteValue>>>> {
    if !policy.vectorized_enabled {
        record_route_fallback("scalar_hash_join", "vectorized_disabled");
        return Ok(VectorizedOutcome::Fallback("vectorized_disabled"));
    }
    let join_type = match kind {
        JoinKind::Inner => JoinType::Inner,
        JoinKind::Left => JoinType::Left,
        _ => {
            record_route_fallback("scalar_hash_join", "unsupported_vectorized_join_kind");
            return Ok(VectorizedOutcome::Fallback(
                "unsupported_vectorized_join_kind",
            ));
        }
    };
    if equi_pairs.is_empty() || left_width == 0 || right_width == 0 {
        record_route_fallback("scalar_hash_join", "empty_equi_join_keys");
        return Ok(VectorizedOutcome::Fallback("empty_equi_join_keys"));
    }
    check_cancelled(cx)?;

    // Reject duplicate build/probe key column indices so build/probe schema stays unambiguous.
    let mut probe_keys = Vec::with_capacity(equi_pairs.len());
    let mut build_keys = Vec::with_capacity(equi_pairs.len());
    for &(l_idx, r_idx) in equi_pairs {
        if l_idx >= left_width || r_idx >= right_width {
            record_route_fallback("scalar_hash_join", "join_key_index_out_of_bounds");
            return Ok(VectorizedOutcome::Fallback("join_key_index_out_of_bounds"));
        }
        if probe_keys.contains(&l_idx) || build_keys.contains(&r_idx) {
            record_route_fallback("scalar_hash_join", "duplicate_join_key_column");
            return Ok(VectorizedOutcome::Fallback("duplicate_join_key_column"));
        }
        probe_keys.push(l_idx);
        build_keys.push(r_idx);
    }

    let left_types = match infer_column_types(left, left_width) {
        Ok(t) => t,
        Err(reason) => {
            record_route_fallback("scalar_hash_join", reason);
            return Ok(VectorizedOutcome::Fallback(reason));
        }
    };
    let right_types = match infer_column_types(right, right_width) {
        Ok(t) => t,
        Err(reason) => {
            record_route_fallback("scalar_hash_join", reason);
            return Ok(VectorizedOutcome::Fallback(reason));
        }
    };

    // Vectorized HashJoinProbe compares raw column vectors without SQLite
    // cross-type comparison affinity (e.g. INTEGER vs TEXT `'1' = 1`, INTEGER
    // vs REAL `2 = 2.0`, or TEXT under NUMERIC affinity `'01' = '1'`). Fall
    // back to the affinity-aware scalar hash join whenever any equi-join key
    // pair has mismatched runtime storage classes or requires NUMERIC coercion
    // on TEXT keys.
    for (pair_idx, &(l_idx, r_idx)) in equi_pairs.iter().enumerate() {
        let lt = left_types[l_idx];
        let rt = right_types[r_idx];
        let types_compatible = lt == rt
            || matches!(
                (lt, rt),
                (InferredColumnType::AllNull, InferredColumnType::Int64)
                    | (InferredColumnType::Int64, InferredColumnType::AllNull)
            );
        if !types_compatible {
            record_route_fallback("scalar_hash_join", "mismatched_join_key_storage_class");
            return Ok(VectorizedOutcome::Fallback(
                "mismatched_join_key_storage_class",
            ));
        }
        if pair_is_numeric_affinity.get(pair_idx).copied().unwrap_or(false)
            && lt == InferredColumnType::Text
        {
            record_route_fallback("scalar_hash_join", "numeric_affinity_text_join_key");
            return Ok(VectorizedOutcome::Fallback(
                "numeric_affinity_text_join_key",
            ));
        }
    }

    // Fast path for empty probe side (still records vectorized route so empty
    // relations don't silently trigger fallback).
    if left.is_empty() {
        record_vectorized_operator("vectorized_hash_join", 0, 0, 0, 0, 0, 0);
        return Ok(VectorizedOutcome::Executed(Vec::new()));
    }

    // Estimate build + probe working set in bytes.
    let working_bytes = estimate_rows_bytes(left)
        .saturating_add(estimate_rows_bytes(right))
        .saturating_add(right.len().saturating_mul(64));
    let total_input_rows = (left.len() + right.len()) as u64;

    if policy.operator_memory_limit_bytes > 0 && working_bytes > policy.operator_memory_limit_bytes
    {
        if !policy.operator_spill_enabled {
            return Err(FrankenError::OutOfMemory);
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            return execute_spilled_vectorized_hash_join(
                cx,
                left,
                right,
                left_width,
                right_width,
                &left_types,
                &right_types,
                join_type,
                &probe_keys,
                &build_keys,
                policy.operator_memory_limit_bytes,
            );
        }
        #[cfg(target_arch = "wasm32")]
        {
            return Err(FrankenError::OutOfMemory);
        }
    }

    // Spilling only to split an oversized build side is far slower than the
    // scalar join.
    if right.len() > MAX_SINGLE_BATCH_ROWS {
        record_route_fallback("scalar_hash_join", "build_side_exceeds_batch_limit");
        return Ok(VectorizedOutcome::Fallback("build_side_exceeds_batch_limit"));
    }

    let (rows, conv_ns, exec_ns) = run_in_memory_vectorized_hash_join(
        cx,
        left,
        right,
        left_width,
        right_width,
        &left_types,
        &right_types,
        join_type,
        &probe_keys,
        &build_keys,
    )?;

    record_vectorized_operator(
        "vectorized_hash_join",
        total_input_rows,
        conv_ns,
        exec_ns,
        working_bytes as u64,
        0,
        0,
    );
    Ok(VectorizedOutcome::Executed(rows))
}

#[allow(clippy::too_many_arguments)]
fn run_in_memory_vectorized_hash_join(
    cx: Option<&Cx>,
    left: &[Vec<SqliteValue>],
    right: &[Vec<SqliteValue>],
    left_width: usize,
    right_width: usize,
    left_types: &[InferredColumnType],
    right_types: &[InferredColumnType],
    join_type: JoinType,
    probe_keys: &[usize],
    build_keys: &[usize],
) -> Result<(Vec<Vec<SqliteValue>>, u64, u64)> {
    let conv_start = Instant::now();
    // Append duplicate copies of right-side key columns as trailing payload columns
    // on the build batch so HashJoinProbe's automatic exclusion of `build_keys`
    // still preserves the EXACT original right-side key values (preserving
    // INTEGER vs REAL storage class and NULL padding on LEFT misses!).
    let mut ext_right_types = Vec::with_capacity(right_width + build_keys.len());
    ext_right_types.extend_from_slice(right_types);
    for &bk in build_keys {
        ext_right_types.push(right_types[bk]);
    }
    let mut ext_right_rows = Vec::with_capacity(right.len());
    for r in right {
        let mut ext = Vec::with_capacity(right_width + build_keys.len());
        ext.extend_from_slice(&r[..right_width]);
        for &bk in build_keys {
            ext.push(r[bk].clone());
        }
        ext_right_rows.push(ext);
    }

    let build_batch = build_batch_from_slice(&ext_right_rows, &ext_right_types)
        .map_err(|e| FrankenError::Internal(format!("vectorized join build batch: {e}")))?;
    let mut conversion_ns = u64::try_from(conv_start.elapsed().as_nanos()).unwrap_or(u64::MAX);

    check_cancelled(cx)?;
    let exec_start = Instant::now();
    let hash_table = hash_join_build(build_batch, build_keys)
        .map_err(|e| FrankenError::Internal(format!("vectorized hash_join_build: {e}")))?;
    let mut execution_ns = u64::try_from(exec_start.elapsed().as_nanos()).unwrap_or(u64::MAX);

    // Precompute output column permutation:
    // HashJoinProbe emits: [left[0..left_width], right_non_key_cols..., right_key_copies...].
    let mut non_key_right_positions = Vec::new();
    for r_col in 0..right_width {
        if !build_keys.contains(&r_col) {
            non_key_right_positions.push(r_col);
        }
    }
    let mut right_source_in_probe_out = vec![0usize; right_width];
    for (offset, &r_col) in non_key_right_positions.iter().enumerate() {
        right_source_in_probe_out[r_col] = left_width + offset;
    }
    let key_copy_base = left_width + non_key_right_positions.len();
    for (k_pos, &bk) in build_keys.iter().enumerate() {
        right_source_in_probe_out[bk] = key_copy_base + k_pos;
    }

    let mut combined = Vec::new();
    for left_chunk in left.chunks(MAX_SINGLE_BATCH_ROWS) {
        check_cancelled(cx)?;
        let c0 = Instant::now();
        let probe_batch = build_batch_from_slice(left_chunk, left_types)
            .map_err(|e| FrankenError::Internal(format!("vectorized join probe batch: {e}")))?;
        conversion_ns = conversion_ns
            .saturating_add(u64::try_from(c0.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let e0 = Instant::now();
        let mut probe = HashJoinProbe::new(
            &hash_table,
            &probe_batch,
            probe_keys,
            join_type,
            MAX_SINGLE_BATCH_ROWS,
        )
        .map_err(|e| FrankenError::Internal(format!("vectorized HashJoinProbe::new: {e}")))?;
        while let Some(out_batch) = probe
            .next_batch()
            .map_err(|e| FrankenError::Internal(format!("vectorized HashJoinProbe: {e}")))?
        {
            execution_ns = execution_ns
                .saturating_add(u64::try_from(e0.elapsed().as_nanos()).unwrap_or(u64::MAX));
            check_cancelled(cx)?;
            let c1 = Instant::now();
            let raw_rows = extract_batch_rows(&out_batch);
            for raw in raw_rows {
                let mut reordered = Vec::with_capacity(left_width + right_width);
                reordered.extend_from_slice(&raw[..left_width]);
                for &src_idx in &right_source_in_probe_out {
                    reordered.push(raw[src_idx].clone());
                }
                combined.push(reordered);
            }
            conversion_ns = conversion_ns
                .saturating_add(u64::try_from(c1.elapsed().as_nanos()).unwrap_or(u64::MAX));
        }
    }

    Ok((combined, conversion_ns, execution_ns))
}

#[cfg(not(target_arch = "wasm32"))]
fn hash_join_partition_key(row: &[SqliteValue], key_cols: &[usize], partitions: usize) -> usize {
    let mut hasher = DefaultHasher::new();
    for &idx in key_cols {
        match &row[idx] {
            SqliteValue::Null => 0u8.hash(&mut hasher),
            SqliteValue::Integer(i) => {
                1u8.hash(&mut hasher);
                i.hash(&mut hasher);
            }
            SqliteValue::Float(f) => {
                // Match SQLite numeric equality: exact integer-valued floats hash like integers.
                if f.is_finite() && f.fract() == 0.0 && *f >= i64::MIN as f64 && *f < 9223372036854775808.0 {
                    #[allow(clippy::cast_possible_truncation)]
                    let i = *f as i64;
                    if i as f64 == *f {
                        1u8.hash(&mut hasher);
                        i.hash(&mut hasher);
                        continue;
                    }
                }
                2u8.hash(&mut hasher);
                let norm = if *f == 0.0 { 0.0f64.to_bits() } else { f.to_bits() };
                norm.hash(&mut hasher);
            }
            SqliteValue::Text(s) => {
                3u8.hash(&mut hasher);
                s.as_bytes().hash(&mut hasher);
            }
            SqliteValue::Blob(b) => {
                4u8.hash(&mut hasher);
                b.as_ref().hash(&mut hasher);
            }
        }
    }
    (hasher.finish() as usize) % partitions
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(clippy::too_many_arguments)]
fn execute_spilled_vectorized_hash_join(
    cx: Option<&Cx>,
    left: &[Vec<SqliteValue>],
    right: &[Vec<SqliteValue>],
    left_width: usize,
    right_width: usize,
    left_types: &[InferredColumnType],
    right_types: &[InferredColumnType],
    join_type: JoinType,
    probe_keys: &[usize],
    build_keys: &[usize],
    memory_limit: usize,
) -> Result<VectorizedOutcome<Vec<Vec<SqliteValue>>>> {
    let total_bytes = estimate_rows_bytes(left).saturating_add(estimate_rows_bytes(right));
    let partitions = (total_bytes / memory_limit.max(1024)).clamp(4, 32);

    let mut left_writers: Vec<BufWriter<std::fs::File>> = Vec::with_capacity(partitions);
    let mut right_writers: Vec<BufWriter<std::fs::File>> = Vec::with_capacity(partitions);
    for _ in 0..partitions {
        left_writers.push(BufWriter::with_capacity(
            64 * 1024,
            tempfile::tempfile()
                .map_err(|e| FrankenError::Internal(format!("join spill temp file: {e}")))?,
        ));
        right_writers.push(BufWriter::with_capacity(
            64 * 1024,
            tempfile::tempfile()
                .map_err(|e| FrankenError::Internal(format!("join spill temp file: {e}")))?,
        ));
    }

    let mut spilled_bytes = 0u64;
    for row in left {
        check_cancelled(cx)?;
        let p = hash_join_partition_key(row, probe_keys, partitions);
        spilled_bytes += write_spilled_row(&mut left_writers[p], &row[..left_width])?;
    }
    for row in right {
        check_cancelled(cx)?;
        let p = hash_join_partition_key(row, build_keys, partitions);
        spilled_bytes += write_spilled_row(&mut right_writers[p], &row[..right_width])?;
    }

    let mut left_files: Vec<std::fs::File> = Vec::with_capacity(partitions);
    for w in left_writers {
        left_files.push(
            w.into_inner()
                .map_err(|e| FrankenError::Internal(format!("join spill flush: {e}")))?,
        );
    }
    let mut right_files: Vec<std::fs::File> = Vec::with_capacity(partitions);
    for w in right_writers {
        right_files.push(
            w.into_inner()
                .map_err(|e| FrankenError::Internal(format!("join spill flush: {e}")))?,
        );
    }

    let mut combined = Vec::new();
    let mut total_conv_ns = 0u64;
    let mut total_exec_ns = 0u64;
    let mut peak_partition_bytes = 0u64;

    for p in 0..partitions {
        check_cancelled(cx)?;
        left_files[p]
            .seek(SeekFrom::Start(0))
            .map_err(|e| FrankenError::Internal(format!("join spill seek: {e}")))?;
        right_files[p]
            .seek(SeekFrom::Start(0))
            .map_err(|e| FrankenError::Internal(format!("join spill seek: {e}")))?;

        let mut left_reader = BufReader::with_capacity(64 * 1024, &mut left_files[p]);
        let mut p_left = Vec::new();
        while let Some(r) = read_spilled_row(&mut left_reader)? {
            p_left.push(r);
        }
        if p_left.is_empty() {
            continue;
        }
        let mut right_reader = BufReader::with_capacity(64 * 1024, &mut right_files[p]);
        let mut p_right = Vec::new();
        while let Some(r) = read_spilled_row(&mut right_reader)? {
            p_right.push(r);
        }
        // One key's rows all share a partition, however many partitions there are.
        if p_right.len() > MAX_SINGLE_BATCH_ROWS {
            record_route_fallback("scalar_hash_join", "partition_exceeds_batch_limit");
            return Ok(VectorizedOutcome::Fallback("partition_exceeds_batch_limit"));
        }
        let p_bytes = (estimate_rows_bytes(&p_left) + estimate_rows_bytes(&p_right)) as u64;
        peak_partition_bytes = peak_partition_bytes.max(p_bytes);

        let (part_rows, conv_ns, exec_ns) = run_in_memory_vectorized_hash_join(
            cx,
            &p_left,
            &p_right,
            left_width,
            right_width,
            left_types,
            right_types,
            join_type,
            probe_keys,
            build_keys,
        )?;
        total_conv_ns = total_conv_ns.saturating_add(conv_ns);
        total_exec_ns = total_exec_ns.saturating_add(exec_ns);
        combined.extend(part_rows);
    }

    record_vectorized_operator(
        "vectorized_hash_join_spilled",
        (left.len() + right.len()) as u64,
        total_conv_ns,
        total_exec_ns,
        peak_partition_bytes,
        (partitions * 2) as u64,
        spilled_bytes,
    );
    Ok(VectorizedOutcome::Executed(combined))
}

// ── 2. Vectorized Sort Bridge (With External Merge-Sort Spill) ─────────────

/// Execute an eligible binary-collated `ORDER BY` sort vectorized.
///
/// Runs `fsqlite_vdbe::vectorized_sort::sort_batch` with cancellation,
/// memory-limit enforcement, and optional bounded-memory external merge-sort
/// spill.
pub fn try_vectorized_sort_rows(
    cx: Option<&Cx>,
    rows: &mut [Row],
    resolved: &[(usize, bool, NullsOrder, Option<String>)],
    policy: ExecutionRoutePolicy,
) -> Result<VectorizedOutcome<()>> {
    if !policy.vectorized_enabled {
        record_route_fallback("scalar_sort", "vectorized_disabled");
        return Ok(VectorizedOutcome::Fallback("vectorized_disabled"));
    }
    if resolved.is_empty() {
        return Ok(VectorizedOutcome::Executed(()));
    }
    // Vectorized sort_batch implements exact BINARY ordering. Non-BINARY
    // collations (NOCASE, RTRIM, user collations) route explicitly to the
    // collation-aware scalar comparator.
    if resolved
        .iter()
        .any(|(_, _, _, coll)| coll.as_deref().is_some_and(|c| !c.eq_ignore_ascii_case("BINARY")))
    {
        record_route_fallback("scalar_sort", "non_binary_collation");
        return Ok(VectorizedOutcome::Fallback("non_binary_collation"));
    }
    check_cancelled(cx)?;

    if rows.len() <= 1 {
        record_vectorized_operator("vectorized_sort", rows.len() as u64, 0, 0, 0, 0, 0);
        return Ok(VectorizedOutcome::Executed(()));
    }

    let width = rows[0].values().len();
    if width == 0 {
        return Ok(VectorizedOutcome::Executed(()));
    }
    let col_types = match infer_row_struct_column_types(rows, width) {
        Ok(t) => t,
        Err(reason) => {
            record_route_fallback("scalar_sort", reason);
            return Ok(VectorizedOutcome::Fallback(reason));
        }
    };

    let sort_keys: Vec<SortKeySpec> = resolved
        .iter()
        .map(|&(idx, desc, nulls, _)| SortKeySpec {
            column_idx: idx,
            direction: if desc {
                SortDirection::Desc
            } else {
                SortDirection::Asc
            },
            null_ordering: match nulls {
                NullsOrder::First => NullOrdering::NullsFirst,
                NullsOrder::Last => NullOrdering::NullsLast,
            },
        })
        .collect();

    let total_bytes = estimate_row_structs_bytes(rows);
    if policy.operator_memory_limit_bytes > 0 && total_bytes > policy.operator_memory_limit_bytes {
        if !policy.operator_spill_enabled {
            return Err(FrankenError::OutOfMemory);
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            return execute_spilled_vectorized_sort(
                cx,
                rows,
                width,
                &col_types,
                &sort_keys,
                resolved,
                policy.operator_memory_limit_bytes,
            );
        }
        #[cfg(target_arch = "wasm32")]
        {
            return Err(FrankenError::OutOfMemory);
        }
    }
    // Spilling only to split an oversized batch is far slower than the scalar
    // sort.
    if rows.len() > MAX_SINGLE_BATCH_ROWS {
        record_route_fallback("scalar_sort", "rows_exceed_batch_limit");
        return Ok(VectorizedOutcome::Fallback("rows_exceed_batch_limit"));
    }

    let c0 = Instant::now();
    let raw_rows: Vec<Vec<SqliteValue>> = rows.iter().map(|r| r.values().to_vec()).collect();
    let batch = build_batch_from_slice(&raw_rows, &col_types)
        .map_err(|e| FrankenError::Internal(format!("vectorized sort batch: {e}")))?;
    let mut conversion_ns = u64::try_from(c0.elapsed().as_nanos()).unwrap_or(u64::MAX);

    check_cancelled(cx)?;
    let e0 = Instant::now();
    let sorted_batch = sort_batch(&batch, &sort_keys)
        .map_err(|e| FrankenError::Internal(format!("vectorized sort_batch: {e}")))?;
    let execution_ns = u64::try_from(e0.elapsed().as_nanos()).unwrap_or(u64::MAX);

    let c1 = Instant::now();
    let sorted_rows = extract_batch_rows(&sorted_batch);
    for (slot, vals) in rows.iter_mut().zip(sorted_rows) {
        *slot = Row::from_values(vals);
    }
    conversion_ns =
        conversion_ns.saturating_add(u64::try_from(c1.elapsed().as_nanos()).unwrap_or(u64::MAX));

    record_vectorized_operator(
        "vectorized_sort",
        rows.len() as u64,
        conversion_ns,
        execution_ns,
        (total_bytes * 2) as u64,
        0,
        0,
    );
    Ok(VectorizedOutcome::Executed(()))
}

#[cfg(not(target_arch = "wasm32"))]
fn compare_binary_sqlite_values(a: &SqliteValue, b: &SqliteValue) -> Ordering {
    let rank = |v: &SqliteValue| -> u8 {
        match v {
            SqliteValue::Null => 0,
            SqliteValue::Integer(_) | SqliteValue::Float(_) => 1,
            SqliteValue::Text(_) => 2,
            SqliteValue::Blob(_) => 3,
        }
    };
    let ra = rank(a);
    let rb = rank(b);
    if ra != rb {
        return ra.cmp(&rb);
    }
    match (a, b) {
        (SqliteValue::Integer(x), SqliteValue::Integer(y)) => x.cmp(y),
        (SqliteValue::Float(x), SqliteValue::Float(y)) => {
            let xn = if *x == 0.0 { 0.0 } else { *x };
            let yn = if *y == 0.0 { 0.0 } else { *y };
            xn.total_cmp(&yn)
        }
        (SqliteValue::Integer(x), SqliteValue::Float(y)) => {
            (*x as f64).total_cmp(if *y == 0.0 { &0.0 } else { y })
        }
        (SqliteValue::Float(x), SqliteValue::Integer(y)) => {
            (if *x == 0.0 { 0.0 } else { *x }).total_cmp(&(*y as f64))
        }
        (SqliteValue::Text(x), SqliteValue::Text(y)) => x.as_bytes().cmp(y.as_bytes()),
        (SqliteValue::Blob(x), SqliteValue::Blob(y)) => x.as_ref().cmp(y.as_ref()),
        _ => Ordering::Equal,
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn compare_rows_binary_resolved(
    a: &[SqliteValue],
    b: &[SqliteValue],
    resolved: &[(usize, bool, NullsOrder, Option<String>)],
) -> Ordering {
    for &(idx, desc, nulls, _) in resolved {
        let av = &a[idx];
        let bv = &b[idx];
        let a_null = av.is_null();
        let b_null = bv.is_null();
        if a_null || b_null {
            if a_null && b_null {
                continue;
            }
            return match (a_null, nulls) {
                (true, NullsOrder::First) | (false, NullsOrder::Last) => Ordering::Less,
                (true, NullsOrder::Last) | (false, NullsOrder::First) => Ordering::Greater,
            };
        }
        let ord = compare_binary_sqlite_values(av, bv);
        let ord = if desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

#[cfg(not(target_arch = "wasm32"))]
struct SpillMergeEntry<'a> {
    row: Vec<SqliteValue>,
    run_idx: usize,
    resolved: &'a [(usize, bool, NullsOrder, Option<String>)],
}

#[cfg(not(target_arch = "wasm32"))]
impl PartialEq for SpillMergeEntry<'_> {
    fn eq(&self, other: &Self) -> bool {
        compare_rows_binary_resolved(&self.row, &other.row, self.resolved) == Ordering::Equal
            && self.run_idx == other.run_idx
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Eq for SpillMergeEntry<'_> {}

#[cfg(not(target_arch = "wasm32"))]
impl PartialOrd for SpillMergeEntry<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Ord for SpillMergeEntry<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_rows_binary_resolved(&self.row, &other.row, self.resolved)
            .then_with(|| self.run_idx.cmp(&other.run_idx))
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn execute_spilled_vectorized_sort(
    cx: Option<&Cx>,
    rows: &mut [Row],
    width: usize,
    col_types: &[InferredColumnType],
    sort_keys: &[SortKeySpec],
    resolved: &[(usize, bool, NullsOrder, Option<String>)],
    run_budget_bytes: usize,
) -> Result<VectorizedOutcome<()>> {
    let avg_row_bytes = (estimate_row_structs_bytes(rows) / rows.len().max(1)).max(16);
    let rows_per_run = (run_budget_bytes / avg_row_bytes)
        .clamp(1, MAX_SINGLE_BATCH_ROWS)
        .min((rows.len() / 2).max(1));

    let mut run_readers: Vec<BufReader<std::fs::File>> = Vec::new();
    let mut spilled_bytes = 0u64;
    let mut total_conv_ns = 0u64;
    let mut total_exec_ns = 0u64;
    let mut peak_run_bytes = 0u64;

    for chunk in rows.chunks(rows_per_run) {
        check_cancelled(cx)?;
        let c0 = Instant::now();
        let raw_chunk: Vec<Vec<SqliteValue>> = chunk.iter().map(|r| r.values().to_vec()).collect();
        let chunk_bytes = estimate_rows_bytes(&raw_chunk) as u64;
        peak_run_bytes = peak_run_bytes.max(chunk_bytes);
        let batch = build_batch_from_slice(&raw_chunk, col_types)
            .map_err(|e| FrankenError::Internal(format!("vectorized spill sort batch: {e}")))?;
        total_conv_ns =
            total_conv_ns.saturating_add(u64::try_from(c0.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let e0 = Instant::now();
        let sorted_batch = sort_batch(&batch, sort_keys)
            .map_err(|e| FrankenError::Internal(format!("vectorized spill sort_batch: {e}")))?;
        total_exec_ns =
            total_exec_ns.saturating_add(u64::try_from(e0.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let c1 = Instant::now();
        let sorted_rows = extract_batch_rows(&sorted_batch);
        total_conv_ns =
            total_conv_ns.saturating_add(u64::try_from(c1.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let mut writer = BufWriter::with_capacity(
            64 * 1024,
            tempfile::tempfile()
                .map_err(|e| FrankenError::Internal(format!("sort spill temp file: {e}")))?,
        );
        for r in &sorted_rows {
            spilled_bytes += write_spilled_row(&mut writer, &r[..width])?;
        }
        let mut file = writer
            .into_inner()
            .map_err(|e| FrankenError::Internal(format!("sort spill flush: {e}")))?;
        file.seek(SeekFrom::Start(0))
            .map_err(|e| FrankenError::Internal(format!("sort spill seek: {e}")))?;
        run_readers.push(BufReader::with_capacity(64 * 1024, file));
    }

    // K-way merge from temp spill runs back into `rows`.
    let merge_start = Instant::now();
    let mut heap: BinaryHeap<Reverse<SpillMergeEntry<'_>>> =
        BinaryHeap::with_capacity(run_readers.len());
    for (run_idx, reader) in run_readers.iter_mut().enumerate() {
        if let Some(row) = read_spilled_row(reader)? {
            heap.push(Reverse(SpillMergeEntry {
                row,
                run_idx,
                resolved,
            }));
        }
    }

    let mut out_idx = 0usize;
    while let Some(Reverse(entry)) = heap.pop() {
        check_cancelled(cx)?;
        if out_idx < rows.len() {
            rows[out_idx] = Row::from_values(entry.row);
            out_idx += 1;
        }
        if let Some(next_row) = read_spilled_row(&mut run_readers[entry.run_idx])? {
            heap.push(Reverse(SpillMergeEntry {
                row: next_row,
                run_idx: entry.run_idx,
                resolved,
            }));
        }
    }
    total_exec_ns = total_exec_ns
        .saturating_add(u64::try_from(merge_start.elapsed().as_nanos()).unwrap_or(u64::MAX));

    record_vectorized_operator(
        "vectorized_sort_spilled",
        rows.len() as u64,
        total_conv_ns,
        total_exec_ns,
        peak_run_bytes,
        run_readers.len() as u64,
        spilled_bytes,
    );
    Ok(VectorizedOutcome::Executed(()))
}

// ── 3. Vectorized Hash Aggregation Bridge ──────────────────────────────────

/// One output column in an eligible vectorized `GROUP BY` / aggregate query.
#[derive(Debug, Clone)]
pub enum VectorizedAggOutput {
    /// Reference to the `group_pos`-th `GROUP BY` key column.
    GroupKey(usize),
    /// Standard SQL aggregate over a plain input column (or `*` for `CountStar`).
    Aggregate {
        op: AggregateOp,
        input_col_idx: usize,
        output_name: String,
    },
}

/// Execute an eligible `GROUP BY` / aggregate query vectorized.
///
/// Runs `fsqlite_vdbe::vectorized_agg::aggregate_batch_hash` with
/// cancellation, integer-overflow parity, memory-limit enforcement, and
/// optional hash-partitioned temp-file spill.
pub fn try_vectorized_hash_aggregate(
    cx: Option<&Cx>,
    raw_rows: &[Row],
    group_by_col_indices: &[usize],
    outputs: &[VectorizedAggOutput],
    policy: ExecutionRoutePolicy,
) -> Result<VectorizedOutcome<Vec<Row>>> {
    if !policy.vectorized_enabled {
        record_route_fallback("scalar_aggregate", "vectorized_disabled");
        return Ok(VectorizedOutcome::Fallback("vectorized_disabled"));
    }
    check_cancelled(cx)?;

    // Reject duplicate group-by column indices (vectorized_agg expects distinct positions).
    let mut needed_cols: Vec<usize> = Vec::new();
    let mut group_batch_cols: Vec<usize> = Vec::with_capacity(group_by_col_indices.len());
    for &src_idx in group_by_col_indices {
        if let Some(pos) = needed_cols.iter().position(|&c| c == src_idx) {
            group_batch_cols.push(pos);
        } else {
            group_batch_cols.push(needed_cols.len());
            needed_cols.push(src_idx);
        }
    }

    let mut agg_specs: Vec<AggregateSpec> = Vec::new();
    let mut output_mapping: Vec<(bool, usize)> = Vec::with_capacity(outputs.len());
    for out in outputs {
        match out {
            VectorizedAggOutput::GroupKey(g_pos) => {
                output_mapping.push((true, *g_pos));
            }
            VectorizedAggOutput::Aggregate {
                op,
                input_col_idx,
                output_name,
            } => {
                let batch_col_idx = if *op == AggregateOp::CountStar {
                    0usize
                } else if let Some(pos) = needed_cols.iter().position(|&c| c == *input_col_idx) {
                    pos
                } else {
                    let pos = needed_cols.len();
                    needed_cols.push(*input_col_idx);
                    pos
                };
                let agg_idx = agg_specs.len();
                agg_specs.push(AggregateSpec {
                    op: *op,
                    column_idx: batch_col_idx,
                    output_name: output_name.clone(),
                });
                output_mapping.push((false, agg_idx));
            }
        }
    }

    // Ensure the input batch always has at least 1 column for COUNT(*).
    if needed_cols.is_empty() {
        needed_cols.push(0);
    }

    // Empty input handling:
    // - With GROUP BY: returns 0 rows.
    // - Without GROUP BY (implicit aggregate): returns 1 row with SQLite defaults.
    if raw_rows.is_empty() {
        let specs: Vec<ColumnSpec> = needed_cols
            .iter()
            .enumerate()
            .map(|(i, _)| ColumnSpec::new(format!("c{i}"), ColumnVectorType::Int64))
            .collect();
        let empty_batch = Batch::from_rows(&[], &specs, DEFAULT_BATCH_ROW_CAPACITY)
            .map_err(|e| FrankenError::Internal(format!("vectorized empty agg batch: {e}")))?;
        let agg_batch = aggregate_batch_hash(&empty_batch, &group_batch_cols, &agg_specs)
            .map_err(|e| FrankenError::Internal(format!("vectorized empty agg: {e}")))?;
        let rows = project_agg_output_rows(&agg_batch, group_batch_cols.len(), &output_mapping);
        record_vectorized_operator("vectorized_hash_aggregate", 0, 0, 0, 0, 0, 0);
        return Ok(VectorizedOutcome::Executed(rows));
    }

    // Project only needed columns and check homogeneous column types.
    let c0 = Instant::now();
    let mut projected: Vec<Vec<SqliteValue>> = Vec::with_capacity(raw_rows.len());
    for row in raw_rows {
        let vals = row.values();
        let mut p = Vec::with_capacity(needed_cols.len());
        for &src_idx in &needed_cols {
            let Some(v) = vals.get(src_idx) else {
                record_route_fallback("scalar_aggregate", "aggregate_column_out_of_bounds");
                return Ok(VectorizedOutcome::Fallback("aggregate_column_out_of_bounds"));
            };
            p.push(v.clone());
        }
        projected.push(p);
    }

    let proj_types = match infer_column_types(&projected, needed_cols.len()) {
        Ok(t) => t,
        Err(reason) => {
            record_route_fallback("scalar_aggregate", reason);
            return Ok(VectorizedOutcome::Fallback(reason));
        }
    };

    // Numeric aggregates (SUM/AVG/MIN/MAX/TOTAL) on Text/Binary columns route
    // explicitly to the scalar SQLite coercion/collation path.
    for spec in &agg_specs {
        if !matches!(spec.op, AggregateOp::CountStar | AggregateOp::Count)
            && matches!(
                proj_types[spec.column_idx],
                InferredColumnType::Text | InferredColumnType::Binary
            )
        {
            record_route_fallback("scalar_aggregate", "text_or_blob_numeric_aggregate");
            return Ok(VectorizedOutcome::Fallback("text_or_blob_numeric_aggregate"));
        }
    }

    let working_bytes = estimate_rows_bytes(&projected).saturating_add(projected.len() * 32);
    let conversion_ns_pre = u64::try_from(c0.elapsed().as_nanos()).unwrap_or(u64::MAX);

    let exceeds_memory_limit =
        policy.operator_memory_limit_bytes > 0 && working_bytes > policy.operator_memory_limit_bytes;
    let exceeds_single_batch = projected.len() > MAX_SINGLE_BATCH_ROWS;

    if exceeds_memory_limit {
        if !policy.operator_spill_enabled {
            return Err(FrankenError::OutOfMemory);
        }
        #[cfg(not(target_arch = "wasm32"))]
        if !group_batch_cols.is_empty() {
            return execute_spilled_vectorized_hash_aggregate(
                cx,
                &projected,
                &proj_types,
                &group_batch_cols,
                &agg_specs,
                &output_mapping,
                policy.operator_memory_limit_bytes.max(4096),
                conversion_ns_pre,
            );
        }
        record_route_fallback("scalar_aggregate", "aggregate_exceeds_memory_limit");
        return Ok(VectorizedOutcome::Fallback(
            "aggregate_exceeds_memory_limit",
        ));
    }

    if exceeds_single_batch {
        // Do not force a disk spill when no operator memory limit was exceeded;
        // fall back cleanly to VDBE HashAggOpen / streaming aggregation.
        record_route_fallback("scalar_aggregate", "aggregate_exceeds_single_batch");
        return Ok(VectorizedOutcome::Fallback("aggregate_exceeds_single_batch"));
    }

    let c1 = Instant::now();
    let batch = build_batch_from_slice(&projected, &proj_types)
        .map_err(|e| FrankenError::Internal(format!("vectorized agg batch: {e}")))?;
    let mut conversion_ns = conversion_ns_pre
        .saturating_add(u64::try_from(c1.elapsed().as_nanos()).unwrap_or(u64::MAX));

    check_cancelled(cx)?;
    let e0 = Instant::now();
    let agg_batch = match aggregate_batch_hash(&batch, &group_batch_cols, &agg_specs) {
        Ok(b) => b,
        // Stock raises the overflow only when it reaches the group, which a
        // LIMIT may stop it from doing. The row-at-a-time path decides.
        Err(msg) if msg == "integer overflow" => {
            record_route_fallback("scalar_aggregate", "sum_overflow");
            return Ok(VectorizedOutcome::Fallback("sum_overflow"));
        }
        Err(msg) => {
            return Err(FrankenError::Internal(format!(
                "vectorized aggregate_batch_hash: {msg}"
            )));
        }
    };
    let execution_ns = u64::try_from(e0.elapsed().as_nanos()).unwrap_or(u64::MAX);

    let c2 = Instant::now();
    let out_rows = project_agg_output_rows(&agg_batch, group_batch_cols.len(), &output_mapping);
    conversion_ns =
        conversion_ns.saturating_add(u64::try_from(c2.elapsed().as_nanos()).unwrap_or(u64::MAX));

    record_vectorized_operator(
        "vectorized_hash_aggregate",
        raw_rows.len() as u64,
        conversion_ns,
        execution_ns,
        working_bytes as u64,
        0,
        0,
    );
    Ok(VectorizedOutcome::Executed(out_rows))
}

fn project_agg_output_rows(
    agg_batch: &Batch,
    num_group_cols: usize,
    output_mapping: &[(bool, usize)],
) -> Vec<Row> {
    let raw = extract_batch_rows(agg_batch);
    let mut out = Vec::with_capacity(raw.len());
    for row in raw {
        let mut values = Vec::with_capacity(output_mapping.len());
        for &(is_group, idx) in output_mapping {
            let src = if is_group { idx } else { num_group_cols + idx };
            values.push(row[src].clone());
        }
        out.push(Row::from_values(values));
    }
    out
}

#[cfg(not(target_arch = "wasm32"))]
#[allow(clippy::too_many_arguments)]
fn execute_spilled_vectorized_hash_aggregate(
    cx: Option<&Cx>,
    projected: &[Vec<SqliteValue>],
    proj_types: &[InferredColumnType],
    group_batch_cols: &[usize],
    agg_specs: &[AggregateSpec],
    output_mapping: &[(bool, usize)],
    memory_limit: usize,
    conversion_ns_pre: u64,
) -> Result<VectorizedOutcome<Vec<Row>>> {
    let total_bytes = estimate_rows_bytes(projected);
    let partitions = (total_bytes / memory_limit.max(1024)).clamp(4, 32);
    let mut part_writers: Vec<BufWriter<std::fs::File>> = Vec::with_capacity(partitions);
    for _ in 0..partitions {
        part_writers.push(BufWriter::with_capacity(
            64 * 1024,
            tempfile::tempfile()
                .map_err(|e| FrankenError::Internal(format!("agg spill temp file: {e}")))?,
        ));
    }

    let mut spilled_bytes = 0u64;
    for row in projected {
        check_cancelled(cx)?;
        let p = hash_join_partition_key(row, group_batch_cols, partitions);
        spilled_bytes += write_spilled_row(&mut part_writers[p], row)?;
    }

    let mut part_files: Vec<std::fs::File> = Vec::with_capacity(partitions);
    for w in part_writers {
        part_files.push(
            w.into_inner()
                .map_err(|e| FrankenError::Internal(format!("agg spill flush: {e}")))?,
        );
    }

    let mut all_out = Vec::new();
    let mut total_conv_ns = conversion_ns_pre;
    let mut total_exec_ns = 0u64;
    let mut peak_part_bytes = 0u64;

    for file in &mut part_files {
        check_cancelled(cx)?;
        file.seek(SeekFrom::Start(0))
            .map_err(|e| FrankenError::Internal(format!("agg spill seek: {e}")))?;
        let mut reader = BufReader::with_capacity(64 * 1024, file);
        let mut p_rows = Vec::new();
        while let Some(r) = read_spilled_row(&mut reader)? {
            p_rows.push(r);
        }
        if p_rows.is_empty() {
            continue;
        }
        // One key's rows all share a partition, however many partitions there are.
        if p_rows.len() > MAX_SINGLE_BATCH_ROWS {
            record_route_fallback("scalar_aggregate", "partition_exceeds_batch_limit");
            return Ok(VectorizedOutcome::Fallback("partition_exceeds_batch_limit"));
        }
        peak_part_bytes = peak_part_bytes.max(estimate_rows_bytes(&p_rows) as u64);

        let c1 = Instant::now();
        let batch = build_batch_from_slice(&p_rows, proj_types)
            .map_err(|e| FrankenError::Internal(format!("vectorized spill agg batch: {e}")))?;
        total_conv_ns =
            total_conv_ns.saturating_add(u64::try_from(c1.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let e0 = Instant::now();
        let agg_batch = match aggregate_batch_hash(&batch, group_batch_cols, agg_specs) {
            Ok(b) => b,
            // As in `try_vectorized_hash_aggregate`.
            Err(msg) if msg == "integer overflow" => {
                record_route_fallback("scalar_aggregate", "sum_overflow");
                return Ok(VectorizedOutcome::Fallback("sum_overflow"));
            }
            Err(msg) => {
                return Err(FrankenError::Internal(format!(
                    "vectorized spill aggregate_batch_hash: {msg}"
                )));
            }
        };
        total_exec_ns =
            total_exec_ns.saturating_add(u64::try_from(e0.elapsed().as_nanos()).unwrap_or(u64::MAX));

        let c2 = Instant::now();
        all_out.extend(project_agg_output_rows(
            &agg_batch,
            group_batch_cols.len(),
            output_mapping,
        ));
        total_conv_ns =
            total_conv_ns.saturating_add(u64::try_from(c2.elapsed().as_nanos()).unwrap_or(u64::MAX));
    }

    record_vectorized_operator(
        "vectorized_hash_aggregate_spilled",
        projected.len() as u64,
        total_conv_ns,
        total_exec_ns,
        peak_part_bytes,
        partitions as u64,
        spilled_bytes,
    );
    Ok(VectorizedOutcome::Executed(all_out))
}
