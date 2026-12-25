// bd-gird: §10.7-10.8 VDBE Instruction Format + Coroutines
//
// This crate provides the VDBE (Virtual Database Engine) program builder,
// label resolution, register allocation, coroutine mechanism, and disassembly.
// The foundational types (Opcode, VdbeOp, P4) live in fsqlite-types.

// bd-h9o9r: the engine's futures are deliberately not `Send` — execution is
// strictly sequential per connection on a current-thread runtime, with
// RefCell-based state throughout. Requiring `Send` futures contradicts that
// design, so the lint is noise here (same rationale as fsqlite-pager); the
// held-across-await sites each carry their own audit tags.
#![allow(clippy::future_not_send)]

use hashbrown::{HashMap, HashSet};

use fsqlite_error::{FrankenError, Result};
use fsqlite_types::opcode::{
    Opcode, P4, SORTER_COMPARE_TOP_N_PREFLIGHT, SORTER_OPEN_TOP_N_REGISTER, VdbeOp,
};
use fsqlite_types::record::PrecomputedSerialTypeKind;
use fsqlite_types::sync_primitives::Instant;
use fsqlite_types::PageSize;
use std::sync::Arc;

pub mod codegen;
pub mod dataflow;
pub mod engine;
pub mod frame;
pub mod jit;
#[cfg(test)]
mod make_record_simd;
mod parallel_aggregate;
#[cfg(test)]
mod repro_delete_skip;
pub mod vectorized;
pub mod vectorized_agg;
#[cfg(not(target_arch = "wasm32"))]
pub mod vectorized_dispatch;
pub mod vectorized_hash_join;
pub mod vectorized_join;
pub mod vectorized_ops;
pub mod vectorized_scan;
pub mod vectorized_sort;

pub use parallel_aggregate::{ParallelIndexBuildPlan, ScanColumn};

/// P1 bits reserved for [`SchemaEvaluationContext`] on `Function`/`PureFunc`.
///
/// SQLite uses the low P1 bits for its constant-argument mask, so schema
/// context metadata lives in the two highest non-sign bits and leaves that
/// existing opcode payload intact.
pub const FUNCTION_SCHEMA_CONTEXT_MASK: i32 = 0x6000_0000;

/// Schema-owned expression currently being evaluated by `Function`/`PureFunc`.
///
/// The execution engine needs the precise owner because SQLite applies
/// different runtime determinism rules to CHECK constraints than it does to
/// indexes and generated columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum SchemaEvaluationContext {
    /// Expression-index key or partial-index predicate.
    Index = 0x2000_0000,
    /// STORED or VIRTUAL generated-column expression.
    GeneratedColumn = 0x4000_0000,
    /// CHECK-constraint expression evaluated for a row mutation.
    CheckConstraint = 0x6000_0000,
}

impl SchemaEvaluationContext {
    /// Encode this context into the reserved `Function`/`PureFunc` P1 bits.
    #[must_use]
    pub const fn function_p1_bits(self) -> i32 {
        self as i32
    }

    /// Decode schema-evaluation metadata from a `Function`/`PureFunc` P1.
    #[must_use]
    pub const fn from_function_p1(p1: i32) -> Option<Self> {
        match p1 & FUNCTION_SCHEMA_CONTEXT_MASK {
            0x2000_0000 => Some(Self::Index),
            0x4000_0000 => Some(Self::GeneratedColumn),
            0x6000_0000 => Some(Self::CheckConstraint),
            _ => None,
        }
    }
}

#[cfg(test)]
mod vectorized_prop_tests;

/// Serializes tests that mutate or assert process-global observability state:
/// JIT and metrics configuration, and the record-decode profile counters that
/// `reset_record_profile` zeroes.
#[cfg(test)]
pub(crate) static VDBE_OBSERVABILITY_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum VdbePipelineStage {
    Decode,
    Execute,
    Commit,
}

impl VdbePipelineStage {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Decode => "decode",
            Self::Execute => "execute",
            Self::Commit => "commit",
        }
    }
}

#[must_use]
pub(crate) struct VdbeProfileMarker {
    stage: VdbePipelineStage,
    started: Option<Instant>,
}

impl Drop for VdbeProfileMarker {
    fn drop(&mut self) {
        let Some(started) = self.started.take() else {
            return;
        };
        let elapsed_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        tracing::trace!(
            target: "fsqlite_vdbe::profile",
            stage = self.stage.as_str(),
            event = "end",
            elapsed_ns,
            "vdbe pipeline stage"
        );
    }
}

#[inline(never)]
fn enter_vdbe_profile_stage(stage: VdbePipelineStage) -> VdbeProfileMarker {
    if tracing::enabled!(target: "fsqlite_vdbe::profile", tracing::Level::TRACE) {
        tracing::trace!(
            target: "fsqlite_vdbe::profile",
            stage = stage.as_str(),
            event = "begin",
            "vdbe pipeline stage"
        );
        VdbeProfileMarker {
            stage,
            started: Some(Instant::now()),
        }
    } else {
        VdbeProfileMarker {
            stage,
            started: None,
        }
    }
}

pub(crate) fn enter_vdbe_decode_profile_stage() -> VdbeProfileMarker {
    enter_vdbe_profile_stage(VdbePipelineStage::Decode)
}

pub(crate) fn enter_vdbe_execute_profile_stage() -> VdbeProfileMarker {
    enter_vdbe_profile_stage(VdbePipelineStage::Execute)
}

pub(crate) fn enter_vdbe_commit_profile_stage() -> VdbeProfileMarker {
    enter_vdbe_profile_stage(VdbePipelineStage::Commit)
}

pub fn profile_vdbe_decode_stage<R>(f: impl FnOnce() -> R) -> R {
    let _profile_stage = enter_vdbe_decode_profile_stage();
    f()
}

pub fn profile_vdbe_execute_stage<R>(f: impl FnOnce() -> R) -> R {
    let _profile_stage = enter_vdbe_execute_profile_stage();
    f()
}

pub fn profile_vdbe_commit_stage<R>(f: impl FnOnce() -> R) -> R {
    let _profile_stage = enter_vdbe_commit_profile_stage();
    f()
}

/// Register spans touched by an opcode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct OpcodeRegisterSpans {
    pub(crate) read_start: i32,
    pub(crate) read_len: i32,
    pub(crate) write_start: i32,
    pub(crate) write_len: i32,
}

impl OpcodeRegisterSpans {
    pub(crate) const NONE: Self = Self {
        read_start: -1,
        read_len: 0,
        write_start: -1,
        write_len: 0,
    };

    pub(crate) fn max_touched_register(self) -> i32 {
        let read_end = if self.read_start > 0 {
            self.read_start + self.read_len - 1
        } else {
            0
        };
        let write_end = if self.write_start > 0 {
            self.write_start + self.write_len - 1
        } else {
            0
        };
        read_end.max(write_end)
    }
}

fn register_range(start: i32, len: i32) -> (i32, i32) {
    if start <= 0 {
        (-1, 0)
    } else {
        (start, len.max(1))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JumpTargetBounds {
    Instruction,
    InitEntry,
}

fn verify_jump_target_operand(
    pc: usize,
    opcode: Opcode,
    operand_name: &'static str,
    target: i32,
    op_count: usize,
    bounds: JumpTargetBounds,
) -> Result<()> {
    let Ok(target_usize) = usize::try_from(target) else {
        return Err(FrankenError::Internal(format!(
            "bytecode verification failed at pc {pc}: {} {operand_name} target {target} is negative",
            opcode.name()
        )));
    };

    let in_bounds = match bounds {
        JumpTargetBounds::Instruction => target_usize < op_count,
        JumpTargetBounds::InitEntry => target_usize <= op_count,
    };
    if in_bounds {
        return Ok(());
    }

    let allowed_range = match bounds {
        JumpTargetBounds::Instruction => format!("0..{op_count}"),
        JumpTargetBounds::InitEntry => format!("0..={op_count}"),
    };
    Err(FrankenError::Internal(format!(
        "bytecode verification failed at pc {pc}: {} {operand_name} target {target} is outside {allowed_range}",
        opcode.name()
    )))
}

pub(crate) fn opcode_register_spans(op: &VdbeOp) -> OpcodeRegisterSpans {
    let (read_start, read_len, write_start, write_len) = match op.opcode {
        Opcode::Integer
        | Opcode::Int64
        | Opcode::Real
        | Opcode::String
        | Opcode::String8
        | Opcode::Blob
        | Opcode::Variable => {
            let (write_start, write_len) = register_range(op.p2, 1);
            (-1, 0, write_start, write_len)
        }
        Opcode::Null => {
            let write_count = if op.p3 > 0 { op.p3 - op.p2 + 1 } else { 1 };
            let (write_start, write_len) = register_range(op.p2, write_count);
            (-1, 0, write_start, write_len)
        }
        Opcode::SoftNull
        | Opcode::Cast
        | Opcode::RealAffinity
        | Opcode::AddImm
        | Opcode::MustBeInt
        | Opcode::InitCoroutine
        | Opcode::Yield
        | Opcode::EndCoroutine => {
            let (start, len) = register_range(op.p1, 1);
            (start, len, start, len)
        }
        Opcode::Move => {
            let (read_start, read_len) = register_range(op.p1, op.p3);
            let (write_start, write_len) = register_range(op.p2, op.p3);
            (read_start, read_len, write_start, write_len)
        }
        Opcode::Copy => {
            let copy_len = op.p3.saturating_add(1);
            let (read_start, read_len) = register_range(op.p1, copy_len);
            let (write_start, write_len) = register_range(op.p2, copy_len);
            (read_start, read_len, write_start, write_len)
        }
        Opcode::SCopy | Opcode::IntCopy | Opcode::BitNot | Opcode::Not => {
            let (read_start, read_len) = register_range(op.p1, 1);
            let (write_start, write_len) = register_range(op.p2, 1);
            (read_start, read_len, write_start, write_len)
        }
        Opcode::ResultRow => {
            let (read_start, read_len) = register_range(op.p1, op.p2);
            (read_start, read_len, -1, 0)
        }
        // IMPL-13: Fused Integer+ResultRow. P2 is the (write+drain) register.
        Opcode::FusedLiteralResultRow => {
            let (start, len) = register_range(op.p2, 1);
            // The opcode writes the literal into `p2`, then drains it. From a
            // liveness standpoint it both reads and writes that single slot.
            (start, len, start, len)
        }
        Opcode::ColumnSubstrPrefix | Opcode::ColumnOctetLength | Opcode::ColumnStored => {
            let (write_start, write_len) = register_range(op.p3, 1);
            (-1, 0, write_start, write_len)
        }
        Opcode::Add
        | Opcode::Subtract
        | Opcode::Multiply
        | Opcode::Divide
        | Opcode::Remainder
        | Opcode::Concat
        | Opcode::BitAnd
        | Opcode::BitOr
        | Opcode::ShiftLeft
        | Opcode::ShiftRight
        | Opcode::And
        | Opcode::Or => {
            let (read_start, read_len) = register_range(op.p1, 2);
            let (write_start, write_len) = register_range(op.p3, 1);
            (read_start, read_len, write_start, write_len)
        }
        Opcode::Eq | Opcode::Ne | Opcode::Lt | Opcode::Le | Opcode::Gt | Opcode::Ge => {
            let (lhs_start, lhs_len) = register_range(op.p1, 1);
            let (rhs_start, rhs_len) = register_range(op.p3, 1);
            let (normalized_start, normalized_len) = if lhs_start > 0 && rhs_start > 0 {
                let start = lhs_start.min(rhs_start);
                let end = (lhs_start + lhs_len - 1).max(rhs_start + rhs_len - 1);
                (start, end - start + 1)
            } else if lhs_start > 0 {
                (lhs_start, lhs_len)
            } else if rhs_start > 0 {
                (rhs_start, rhs_len)
            } else {
                (-1, 0)
            };
            let (write_start, write_len) = if (op.p5 & 0x20) != 0 {
                register_range(op.p2, 1)
            } else {
                (-1, 0)
            };
            (normalized_start, normalized_len, write_start, write_len)
        }
        Opcode::If | Opcode::IfNot | Opcode::IsNull | Opcode::NotNull | Opcode::IsTrue => {
            let (read_start, read_len) = register_range(op.p1, 1);
            (read_start, read_len, -1, 0)
        }
        Opcode::SorterCompare => {
            // A top-N preflight reads its P4 key registers from P3; the
            // ordinary form reads the record in P3. Neither writes.
            let key_registers = match op.p4 {
                P4::Int(count) if (op.p5 & SORTER_COMPARE_TOP_N_PREFLIGHT) != 0 => count,
                _ => 1,
            };
            let (read_start, read_len) = register_range(op.p3, key_registers);
            (read_start, read_len, -1, 0)
        }
        Opcode::SorterOpen if (op.p5 & SORTER_OPEN_TOP_N_REGISTER) != 0 => {
            let (read_start, read_len) = register_range(op.p3, 1);
            (read_start, read_len, -1, 0)
        }
        Opcode::Halt if op.p5 == OPFLAG_HALT_RAISE && op.p3 > 0 => {
            let (read_start, read_len) = register_range(op.p3, 1);
            (read_start, read_len, -1, 0)
        }
        Opcode::MakeRecord => {
            let (read_start, read_len) = register_range(op.p1, op.p2);
            let (write_start, write_len) = register_range(op.p3, 1);
            (read_start, read_len, write_start, write_len)
        }
        // bd-w4pr1.13.8: a hash-grouped row's keys are read from P3, and a
        // group's keys are written there for its output.
        Opcode::HashAggStep => {
            let (read_start, read_len) = register_range(op.p3, i32::from(op.p5));
            (read_start, read_len, -1, 0)
        }
        Opcode::HashAggSort | Opcode::HashAggNext => {
            let (write_start, write_len) = register_range(op.p3, i32::from(op.p5));
            (-1, 0, write_start, write_len)
        }
        _ => (
            OpcodeRegisterSpans::NONE.read_start,
            OpcodeRegisterSpans::NONE.read_len,
            OpcodeRegisterSpans::NONE.write_start,
            OpcodeRegisterSpans::NONE.write_len,
        ),
    };

    OpcodeRegisterSpans {
        read_start,
        read_len,
        write_start,
        write_len,
    }
}

// ── Label System ────────────────────────────────────────────────────────────

/// An opaque handle representing a forward-reference label.
///
/// Labels allow codegen to emit jump instructions before the target address
/// is known. All labels MUST be resolved before execution begins; unresolved
/// labels are a codegen bug.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Label(usize);

/// Internal tracking for label resolution.
#[derive(Debug)]
enum LabelState {
    /// Not yet resolved. Contains the indices of instructions whose `p2`
    /// field should be patched when the label is resolved.
    Unresolved(Vec<usize>),
    /// Resolved to a concrete instruction address.
    Resolved(i32),
}

// ── Sort Order ──────────────────────────────────────────────────────────────

/// Sort direction for key comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrder {
    /// Ascending order (default).
    Asc,
    /// Descending order.
    Desc,
}

// ── KeyInfo ─────────────────────────────────────────────────────────────────

/// Describes the key structure for multi-column index comparisons.
///
/// Used by Compare, IdxInsert, IdxDelete, and seek operations. Each field
/// has an associated collation sequence and sort order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyInfo {
    /// Number of key fields.
    pub num_fields: u16,
    /// Collation sequence name per field (one entry per `num_fields`).
    pub collations: Vec<String>,
    /// Sort direction per field.
    pub sort_orders: Vec<SortOrder>,
}

// ── Coroutine State ─────────────────────────────────────────────────────────

/// Tracks the execution state of a coroutine.
///
/// Coroutines in VDBE are cooperative PC-swap state machines (NOT async).
/// `InitCoroutine` initializes the state, `Yield` swaps PCs bidirectionally,
/// and `EndCoroutine` marks exhaustion and returns to the caller.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoroutineState {
    /// The register that stores the yield/resume PC.
    pub yield_reg: i32,
    /// The saved program counter (where to resume).
    pub saved_pc: i32,
    /// Whether the coroutine has been exhausted (EndCoroutine reached).
    pub exhausted: bool,
}

impl CoroutineState {
    /// Create a new coroutine state with the given yield register and
    /// initial body address.
    pub fn new(yield_reg: i32, body_pc: i32) -> Self {
        Self {
            yield_reg,
            saved_pc: body_pc,
            exhausted: false,
        }
    }

    /// Perform a bidirectional PC swap (Yield semantics).
    ///
    /// The current PC is saved into this state, and the previously saved PC
    /// is returned as the new PC to jump to.
    pub fn yield_swap(&mut self, current_pc: i32) -> i32 {
        let resume_at = self.saved_pc;
        self.saved_pc = current_pc;
        resume_at
    }

    /// Mark the coroutine as exhausted (EndCoroutine semantics).
    ///
    /// Returns the saved PC to return to the caller.
    pub fn end(&mut self) -> i32 {
        self.exhausted = true;
        self.saved_pc
    }
}

// ── Register Allocator ──────────────────────────────────────────────────────

/// Sequential register allocator for the VDBE register file.
///
/// Registers are numbered starting at 1 (register 0 is reserved/unused,
/// matching C SQLite convention). The allocator supports both persistent
/// registers (held for statement lifetime) and temporary registers that
/// can be returned to a reuse pool.
#[derive(Debug)]
pub struct RegisterAllocator {
    /// The next register number to allocate (starts at 1).
    next_reg: i32,
    /// Pool of returned temporary registers available for reuse.
    temp_pool: Vec<i32>,
}

impl RegisterAllocator {
    /// Create a new allocator. First allocation returns register 1.
    pub fn new() -> Self {
        Self {
            next_reg: 1,
            temp_pool: Vec::new(),
        }
    }

    /// Allocate a single persistent register.
    pub fn alloc_reg(&mut self) -> i32 {
        let reg = self.next_reg;
        self.next_reg += 1;
        reg
    }

    /// Allocate a contiguous block of `n` persistent registers.
    ///
    /// Returns the first register number. The block spans `[result, result+n)`.
    pub fn alloc_regs(&mut self, n: i32) -> i32 {
        let first = self.next_reg;
        self.next_reg += n;
        first
    }

    /// Allocate a temporary register (reuses from pool if available).
    pub fn alloc_temp(&mut self) -> i32 {
        self.temp_pool.pop().unwrap_or_else(|| {
            let reg = self.next_reg;
            self.next_reg += 1;
            reg
        })
    }

    /// Return a temporary register to the reuse pool.
    pub fn free_temp(&mut self, reg: i32) {
        self.temp_pool.push(reg);
    }

    /// The total number of registers allocated (high water mark).
    pub fn count(&self) -> i32 {
        self.next_reg - 1
    }
}

impl Default for RegisterAllocator {
    fn default() -> Self {
        Self::new()
    }
}

// ── VDBE Program Builder ────────────────────────────────────────────────────

/// Stock's refusal of a `RAISE(...)` it codes outside a trigger program
/// (`sqlite3ExprCodeTarget`, `TK_RAISE`).
pub const RAISE_OUTSIDE_TRIGGER_PROGRAM: &str = "RAISE() may only be used within a trigger-program";

/// `OP_Halt` P5 flag of a coded `RAISE(...)`: P2 holds the action as stock's
/// `OE_*` code and P4 the message.
pub(crate) const OPFLAG_HALT_RAISE: u16 = 0x04;

/// Stock's `OE_Rollback`, `OE_Abort`, `OE_Fail` and `OE_Ignore`: the action a
/// coded RAISE's halt carries in P2.
const fn raise_action_oe(action: fsqlite_ast::RaiseAction) -> i32 {
    match action {
        fsqlite_ast::RaiseAction::Rollback => 1,
        fsqlite_ast::RaiseAction::Abort => 2,
        fsqlite_ast::RaiseAction::Fail => 3,
        fsqlite_ast::RaiseAction::Ignore => 4,
    }
}

/// The error a `RAISE(action, message)` raises when a trigger program
/// evaluates it: the trigger runner turns each into the action stock takes.
#[must_use]
pub fn raise_error(action: fsqlite_ast::RaiseAction, message: String) -> FrankenError {
    match action {
        fsqlite_ast::RaiseAction::Rollback => FrankenError::RaiseRollback(message),
        fsqlite_ast::RaiseAction::Abort => FrankenError::TriggerRaise(message),
        fsqlite_ast::RaiseAction::Fail => FrankenError::RaiseFail(message),
        fsqlite_ast::RaiseAction::Ignore => FrankenError::RaiseIgnore,
    }
}

/// Convert a dynamically evaluated `RAISE(action, expr)` message value to text.
///
/// Matches SQLite's `OP_Halt` + `sqlite3_errmsg` conversion: NULL produces an
/// empty string, integers/floats use SQLite's canonical text formatting, and
/// TEXT/BLOB values truncate at the first NUL byte.
#[must_use]
pub fn raise_message_from_value(value: &fsqlite_types::SqliteValue) -> String {
    match value {
        fsqlite_types::SqliteValue::Blob(bytes) => {
            let prefix = bytes.split(|&byte| byte == 0).next().unwrap_or(&[]);
            String::from_utf8_lossy(prefix).into_owned()
        }
        fsqlite_types::SqliteValue::Text(text) => text.split('\0').next().unwrap_or("").to_owned(),
        other => other.to_text(),
    }
}

/// The error a coded RAISE's halt (P2 action, resolved message) raises.
pub(crate) fn raise_halt_error_with_message(action_oe: i32, message: String) -> FrankenError {
    let action = match action_oe {
        1 => fsqlite_ast::RaiseAction::Rollback,
        3 => fsqlite_ast::RaiseAction::Fail,
        4 => fsqlite_ast::RaiseAction::Ignore,
        _ => fsqlite_ast::RaiseAction::Abort,
    };
    raise_error(action, message)
}

/// The error a coded RAISE's halt (P2 action, P4 message) raises.
pub(crate) fn raise_halt_error(action_oe: i32, message: &P4) -> FrankenError {
    let message = match message {
        P4::Str(message) => message.clone(),
        _ => String::new(),
    };
    raise_halt_error_with_message(action_oe, message)
}

#[derive(Debug, Default)]
struct GeneratedColumnEmission {
    active: Vec<(usize, usize)>,
    error: Option<String>,
}

/// The first number [`ProgramBuilder`] gives a helper cursor: above every
/// number an emitter picks itself for its tables, indexes and sorters. The
/// engine keeps the slots from here on apart from those before.
const FIRST_AUX_CURSOR: i32 = 16_384;

/// A VDBE bytecode program under construction.
///
/// Provides methods to emit instructions, create/resolve labels for forward
/// jumps, and allocate registers. Once construction is complete, call
/// [`finish`](Self::finish) to validate and extract the final instruction
/// sequence.
#[derive(Debug)]
pub struct ProgramBuilder {
    /// The instruction sequence.
    ops: smallvec::SmallVec<[VdbeOp; 64]>,
    /// Label states (indexed by `Label.0`).
    labels: Vec<LabelState>,
    /// Register allocator.
    regs: RegisterAllocator,
    /// Counter for anonymous placeholder numbering (1-based).
    next_anon_placeholder: u32,
    /// Next cursor reserved for nested subqueries and other auxiliary scans.
    next_aux_cursor: i32,
    /// Table-to-index cursor metadata for REPLACE conflict resolution.
    table_index_meta: HashMap<i32, Vec<fsqlite_types::opcode::IndexCursorMeta>>,
    /// Schema-owned expression surrounding the current emission, if any.
    schema_evaluation_context: Option<SchemaEvaluationContext>,
    /// Allocated only when expanding a VIRTUAL generated column.
    generated_column_emission: Option<Box<GeneratedColumnEmission>>,
    /// bd-5bq6u: true when this statement is `OR FAIL`, whose semantics keep the
    /// rows already written when a later row violates a constraint.
    preserves_rows_on_constraint: bool,
    /// bd-hja9y: true when `PRAGMA ignore_check_constraints = ON` is active for
    /// this compilation, suppressing CHECK constraint bytecode emission.
    ignore_check_constraints: bool,
    /// MemDatabase-backed (TEMP) table roots this statement writes
    /// ([`Self::set_mem_table_roots`]).
    mem_table_roots: Vec<i32>,
    /// bd-w4pr1.13.31: literals loaded once, in the prologue `Init` jumps to,
    /// with the register each one lives in (see [`Self::hoisted_literal`]).
    hoisted_literals: Vec<(HoistedLiteral, i32)>,
    /// bd-w4pr1.13.11: the aggregate loop the engine may run on several
    /// threads instead (see [`Self::set_parallel_aggregate`]).
    parallel_aggregate: Option<parallel_aggregate::ParallelAggregatePlan>,
    /// bd-w4pr1.13.11.1: the `ORDER BY ... LIMIT` scan the engine may run on
    /// several threads instead (see [`Self::set_parallel_top_n`]).
    parallel_top_n: Option<parallel_aggregate::ParallelTopNPlan>,
    /// bd-w4pr1.13.11.3: the join aggregate loop the engine may run on
    /// several threads instead (see [`Self::set_parallel_join_aggregate`]).
    parallel_join_aggregate: Option<parallel_aggregate::ParallelJoinAggregatePlan>,
    /// bd-w4pr1.13.11.4: the index backfill scan the engine may run on
    /// several threads instead (see [`Self::set_parallel_index_build`]).
    parallel_index_build: Option<ParallelIndexBuildPlan>,
    /// The top-level SELECT's remaining OFFSET, excluding nested subqueries.
    result_offset_register: Option<i32>,
    /// Where a `RAISE(...)` this program codes stands.
    raise_scope: RaiseScope,
}

/// Where a [`ProgramBuilder`] codes a `RAISE(...)`. Stock codes one only as
/// part of a trigger program (`pParse->pTriggerTab`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RaiseScope {
    /// Not part of a trigger program, and no `RAISE(...)` coded.
    OutsideTrigger,
    /// A `RAISE(...)` was coded outside a trigger program: stock refuses the
    /// statement, which [`ProgramBuilder::finish`] reports whatever the
    /// builder is told afterwards.
    CodedOutsideTrigger,
    /// Part of a trigger program, where a `RAISE(...)` is a halt.
    TriggerProgram,
}

/// A literal a program loads once, before its first instruction after
/// `Init`, instead of at each use (bd-w4pr1.13.31).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HoistedLiteral {
    Integer(i64),
    /// The value's bits: equal literals share one register.
    Real(u64),
    Text(String),
}

impl ProgramBuilder {
    /// Create a new empty program builder.
    pub fn new() -> Self {
        Self {
            ops: smallvec::SmallVec::new(),
            labels: Vec::new(),
            regs: RegisterAllocator::new(),
            next_anon_placeholder: 1,
            next_aux_cursor: FIRST_AUX_CURSOR,
            table_index_meta: HashMap::new(),
            schema_evaluation_context: None,
            generated_column_emission: None,
            preserves_rows_on_constraint: false,
            ignore_check_constraints: false,
            mem_table_roots: Vec::new(),
            hoisted_literals: Vec::new(),
            parallel_aggregate: None,
            parallel_top_n: None,
            parallel_join_aggregate: None,
            parallel_index_build: None,
            result_offset_register: None,
            raise_scope: RaiseScope::OutsideTrigger,
        }
    }

    /// Mark this program as coded for a statement of a trigger program, where
    /// `RAISE(...)` halts it instead of refusing the statement.
    pub fn set_trigger_program(&mut self, trigger_program: bool) {
        if self.raise_scope != RaiseScope::CodedOutsideTrigger {
            self.raise_scope = if trigger_program {
                RaiseScope::TriggerProgram
            } else {
                RaiseScope::OutsideTrigger
            };
        }
    }

    /// Whether this builder is currently compiling a trigger program (where
    /// `RAISE(...)` is permitted).
    #[must_use]
    pub fn is_trigger_program(&self) -> bool {
        self.raise_scope == RaiseScope::TriggerProgram
    }

    /// Code `RAISE(action, message)` in the position whose value goes to
    /// `reg`. Inside a trigger program it is a halt the engine turns into the
    /// raise's error, as stock's `OP_Halt P2=OE_<action>`; anywhere else stock
    /// refuses the statement as it codes it, which [`Self::finish`] reports.
    /// `reg` is set to NULL first, so it is written on every path that reads it.
    pub fn emit_raise(
        &mut self,
        action: fsqlite_ast::RaiseAction,
        message: Option<&str>,
        reg: i32,
    ) {
        self.emit_op(Opcode::Null, 0, reg, 0, P4::None, 0);
        if self.raise_scope != RaiseScope::TriggerProgram {
            self.raise_scope = RaiseScope::CodedOutsideTrigger;
            return;
        }
        let message = message.map_or(P4::None, |message| P4::Str(message.to_owned()));
        // SQLITE_CONSTRAINT_TRIGGER in P1 keeps the halt off every fast path
        // that ends a program at a `Halt` whose P1 is 0.
        self.emit_op(
            Opcode::Halt,
            0x13 | (7 << 8),
            raise_action_oe(action),
            0,
            message,
            OPFLAG_HALT_RAISE,
        );
    }

    /// Code `RAISE(action, expr)` using a message value already evaluated into `msg_reg`.
    ///
    /// `P3` carries `msg_reg` (> 0) so the VDBE engine converts `regs[P3]` to
    /// text via [`raise_message_from_value`] when the halt executes.
    pub fn emit_raise_from_reg(
        &mut self,
        action: fsqlite_ast::RaiseAction,
        msg_reg: i32,
        reg: i32,
    ) {
        self.emit_op(Opcode::Null, 0, reg, 0, P4::None, 0);
        if self.raise_scope != RaiseScope::TriggerProgram {
            self.raise_scope = RaiseScope::CodedOutsideTrigger;
            return;
        }
        self.emit_op(
            Opcode::Halt,
            0x13 | (7 << 8),
            raise_action_oe(action),
            msg_reg,
            P4::None,
            OPFLAG_HALT_RAISE,
        );
    }

    /// Record the top-level SELECT's OFFSET counter.
    ///
    /// Nested subqueries must not replace the enclosing SELECT's counter.
    pub(crate) fn set_result_offset_register(&mut self, register: i32) {
        debug_assert!(register > 0 && register <= self.regs.count());
        self.result_offset_register = Some(register);
    }

    /// bd-w4pr1.13.11: record that the aggregate loop starting at `plan`'s
    /// `OpenRead` may instead run on several threads and continue at its
    /// `ResultRow`. The program's instructions do not change.
    pub(crate) fn set_parallel_aggregate(
        &mut self,
        plan: parallel_aggregate::ParallelAggregatePlan,
    ) {
        self.parallel_aggregate = Some(plan);
    }

    /// bd-w4pr1.13.11.1: record that the scan starting at `plan`'s
    /// `OpenRead` may instead run on several threads, which fill its bounded
    /// sorter with the rows the scan would have left there. The program's
    /// instructions do not change.
    pub(crate) fn set_parallel_top_n(&mut self, plan: parallel_aggregate::ParallelTopNPlan) {
        self.parallel_top_n = Some(plan);
    }

    /// bd-w4pr1.13.11.3: record that the join aggregate loop whose tables
    /// `plan`'s two `OpenRead`s open may instead run on several threads and
    /// continue at its `ResultRow`. The program's instructions do not change.
    pub(crate) fn set_parallel_join_aggregate(
        &mut self,
        plan: parallel_aggregate::ParallelJoinAggregatePlan,
    ) {
        self.parallel_join_aggregate = Some(plan);
    }

    /// bd-w4pr1.13.11.4: record that the index backfill scan feeding the
    /// sorter `plan`'s `SorterOpen` opens may instead run on several threads,
    /// which leave the sorter holding the records the scan would have
    /// inserted. The program's instructions do not change.
    pub fn set_parallel_index_build(&mut self, plan: ParallelIndexBuildPlan) {
        self.parallel_index_build = Some(plan);
    }

    /// A register holding `literal` for the whole run of the program, loaded
    /// once in the prologue [`Self::finish`] appends and the leading `Init`
    /// jumps to (bd-w4pr1.13.31); `None` when the program does not start with
    /// `Init`, which then has no prologue to load it in. Equal literals share
    /// a register. Nothing may write the register: it is read-only for every
    /// instruction after the prologue, as a comparison operand is.
    pub fn hoisted_literal(&mut self, literal: HoistedLiteral) -> Option<i32> {
        if self.ops.first().is_none_or(|op| op.opcode != Opcode::Init) {
            return None;
        }
        if let Some((_, reg)) = self
            .hoisted_literals
            .iter()
            .find(|(hoisted, _)| *hoisted == literal)
        {
            return Some(*reg);
        }
        let reg = self.alloc_reg();
        self.hoisted_literals.push((literal, reg));
        Some(reg)
    }

    /// bd-5bq6u: record that this statement preserves prior rows on a constraint
    /// failure (`OR FAIL`). Consulted by the MemDatabase statement boundary.
    pub fn set_preserves_rows_on_constraint(&mut self, preserves: bool) {
        self.preserves_rows_on_constraint = preserves;
    }

    /// The MemDatabase-backed (TEMP) table roots this statement may write. A
    /// `MemTable` holds row values, not stock's file format, so a row written
    /// to one of them differs from a main-database record in two ways:
    ///
    /// - bd-01uq7: it keeps every declared column, with the computed value of
    ///   each VIRTUAL generated column, because a `MemTable` enforces UNIQUE
    ///   over its stored cells and has no index B-tree to hold a computed key.
    ///   Reads still recompute the column. Every other table's record leaves
    ///   VIRTUAL columns out, as stock does (bd-w4pr1.31).
    /// - bd-wbefq: it keeps an integral real of a REAL column as a real. Stock
    ///   stores one as an integer and turns it back into a real when it reads
    ///   the column; `MemTable` readers take values as they are stored.
    pub fn set_mem_table_roots(&mut self, roots: impl IntoIterator<Item = i32>) {
        self.mem_table_roots = roots.into_iter().collect();
    }

    /// Whether `root_page` is one of [`Self::set_mem_table_roots`]'s roots.
    fn writes_mem_table(&self, root_page: i32) -> bool {
        self.mem_table_roots.contains(&root_page)
    }

    /// Reserve a contiguous range of auxiliary cursor identifiers.
    fn alloc_aux_cursor_range(&mut self, count: i32) -> i32 {
        assert!(count > 0, "auxiliary cursor range must be non-empty");
        let base = self.next_aux_cursor;
        self.next_aux_cursor = self
            .next_aux_cursor
            .checked_add(count)
            .expect("auxiliary cursor identifier overflow");
        base
    }

    /// Configure whether CHECK constraint bytecode emission is suppressed
    /// (`PRAGMA ignore_check_constraints = ON`, bd-hja9y).
    pub fn set_ignore_check_constraints(&mut self, ignore: bool) {
        self.ignore_check_constraints = ignore;
    }

    /// Whether CHECK constraint bytecode emission is suppressed for this program.
    #[must_use]
    pub const fn ignore_check_constraints(&self) -> bool {
        self.ignore_check_constraints
    }

    /// Emit a complete schema-owned expression under `context`.
    ///
    /// Every scalar-function opcode emitted by `emit` is tagged so execution
    /// can apply the owner-specific determinism policy before the surrounding
    /// row mutation proceeds. Nested contexts restore the caller's metadata.
    pub fn with_schema_evaluation_context<T>(
        &mut self,
        context: SchemaEvaluationContext,
        emit: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let previous = self.schema_evaluation_context.replace(context);
        let result = emit(self);
        self.schema_evaluation_context = previous;
        result
    }

    /// Get the next anonymous placeholder index (1-based) and increment the counter.
    pub fn next_anon_placeholder_idx(&mut self) -> u32 {
        let idx = self.next_anon_placeholder;
        self.next_anon_placeholder += 1;
        idx
    }

    /// Set the anonymous placeholder counter to a specific value.
    /// Used when codegen emission order differs from SQL textual order.
    pub fn set_next_anon_placeholder(&mut self, val: u32) {
        self.next_anon_placeholder = val;
    }

    /// Get the current anonymous placeholder counter without incrementing.
    pub fn current_anon_placeholder(&self) -> u32 {
        self.next_anon_placeholder
    }

    // ── Instruction emission ────────────────────────────────────────────

    /// Emit a single instruction and return its address (index in `ops`).
    pub fn emit(&mut self, op: VdbeOp) -> usize {
        let addr = self.ops.len();
        self.ops.push(op);
        addr
    }

    /// Emit a simple instruction from parts.
    pub fn emit_op(&mut self, opcode: Opcode, p1: i32, p2: i32, p3: i32, p4: P4, p5: u16) -> usize {
        let p1 = if matches!(opcode, Opcode::Function | Opcode::PureFunc) {
            (p1 & !FUNCTION_SCHEMA_CONTEXT_MASK)
                | self
                    .schema_evaluation_context
                    .map_or(0, SchemaEvaluationContext::function_p1_bits)
        } else {
            p1
        };
        self.emit(VdbeOp {
            opcode,
            p1,
            p2,
            p3,
            p4,
            p5,
        })
    }

    /// The current address (index of the next instruction to be emitted).
    pub fn current_addr(&self) -> usize {
        self.ops.len()
    }

    /// Get a reference to the instruction at `addr`.
    pub fn op_at(&self, addr: usize) -> Option<&VdbeOp> {
        self.ops.get(addr)
    }

    /// Get a mutable reference to the instruction at `addr`.
    pub fn op_at_mut(&mut self, addr: usize) -> Option<&mut VdbeOp> {
        self.ops.get_mut(addr)
    }

    // ── Label system ────────────────────────────────────────────────────

    /// Create a new label for forward-reference jumps.
    pub fn emit_label(&mut self) -> Label {
        let id = self.labels.len();
        self.labels.push(LabelState::Unresolved(Vec::new()));
        Label(id)
    }

    /// Emit a jump instruction whose p2 target is a label (forward reference).
    ///
    /// The label's address will be patched into p2 when `resolve_label` is called.
    pub fn emit_jump_to_label(
        &mut self,
        opcode: Opcode,
        p1: i32,
        p3: i32,
        label: Label,
        p4: P4,
        p5: u16,
    ) -> usize {
        let addr = self.emit(VdbeOp {
            opcode,
            p1,
            p2: -1, // placeholder; will be patched
            p3,
            p4,
            p5,
        });

        let idx = label.0;
        match &mut self.labels[idx] {
            LabelState::Unresolved(refs) => refs.push(addr),
            LabelState::Resolved(target) => {
                // Label already resolved; patch immediately.
                self.ops[addr].p2 = *target;
            }
        }

        addr
    }

    /// Resolve a label to the current instruction address.
    ///
    /// All instructions that reference this label have their `p2` patched.
    pub fn resolve_label(&mut self, label: Label) {
        let Ok(target) = i32::try_from(self.ops.len()) else {
            // Keep label unresolved so finish() returns a deterministic internal
            // error instead of panicking on oversized programs.
            return;
        };
        let idx = label.0;

        let refs = match std::mem::replace(&mut self.labels[idx], LabelState::Resolved(target)) {
            LabelState::Unresolved(refs) => refs,
            LabelState::Resolved(_) => {
                // Double resolve is a codegen bug, but we tolerate it
                // if the target is the same.
                return;
            }
        };

        for op_idx in refs {
            self.ops[op_idx].p2 = target;
        }
    }

    /// Resolve a label to a specific address (not necessarily current).
    pub fn resolve_label_to(&mut self, label: Label, address: i32) {
        let idx = label.0;

        let refs = match std::mem::replace(&mut self.labels[idx], LabelState::Resolved(address)) {
            LabelState::Unresolved(refs) => refs,
            LabelState::Resolved(_) => return,
        };

        for op_idx in refs {
            self.ops[op_idx].p2 = address;
        }
    }

    // ── Register allocation (delegates to RegisterAllocator) ────────────

    /// Allocate a single persistent register.
    pub fn alloc_reg(&mut self) -> i32 {
        self.regs.alloc_reg()
    }

    /// Allocate a contiguous block of `n` persistent registers.
    pub fn alloc_regs(&mut self, n: i32) -> i32 {
        self.regs.alloc_regs(n)
    }

    /// Allocate a temporary register (reusable).
    pub fn alloc_temp(&mut self) -> i32 {
        self.regs.alloc_temp()
    }

    /// Return a temporary register to the pool.
    pub fn free_temp(&mut self, reg: i32) {
        self.regs.free_temp(reg);
    }

    /// Total registers allocated (high water mark).
    pub fn register_count(&self) -> i32 {
        self.regs.count()
    }

    // ── Table-index metadata ─────────────────────────────────────────────

    /// Register the index cursors associated with a table cursor.
    ///
    /// Used by the engine during REPLACE conflict resolution to delete
    /// orphaned secondary index entries before replacing the table row.
    pub fn register_table_indexes(
        &mut self,
        table_cursor: i32,
        indexes: Vec<fsqlite_types::opcode::IndexCursorMeta>,
    ) {
        if !indexes.is_empty() {
            self.table_index_meta
                .entry(table_cursor)
                .or_default()
                .extend(indexes);
        }
    }

    // ── Peephole Passes (IMPL-13) ───────────────────────────────────────

    /// Fuse `Integer(lit, reg) + ResultRow(reg, 1)` pairs into
    /// `FusedLiteralResultRow(lit, reg)` + `Noop`.
    ///
    /// Rewrites in place so program counters, jump targets, and the label
    /// tables remain valid without rewiring. The `ResultRow` is replaced
    /// with a `Noop` rather than removed so no following instruction
    /// shifts.
    ///
    /// Conservative preconditions per fusion site:
    /// - The `Integer`'s target register equals the `ResultRow`'s start
    ///   register.
    /// - The `ResultRow` emits exactly one column (`p2 == 1`).
    /// - The `ResultRow` is NOT a resolved jump target from any prior jump
    ///   in this program (a mid-pair jump would otherwise skip the
    ///   `Integer` write and run `ResultRow` against an unrelated register
    ///   value).
    /// - Neither instruction carries a non-`None` P4 payload.
    /// - Both instructions carry P5 == 0 and P3 == 0.
    ///
    /// Returns the number of fusions performed.
    pub fn apply_fuse_literal_result_row(&mut self) -> usize {
        let mut jump_targets: HashSet<i32> = HashSet::new();
        for op in self.ops.iter() {
            if op.opcode.is_jump() {
                jump_targets.insert(op.p2);
            }
        }

        let mut fused = 0usize;
        let len = self.ops.len();
        let mut i = 0;
        while i + 1 < len {
            let is_int = matches!(self.ops[i].opcode, Opcode::Integer)
                && self.ops[i].p3 == 0
                && self.ops[i].p5 == 0
                && matches!(self.ops[i].p4, P4::None);
            let is_row = matches!(self.ops[i + 1].opcode, Opcode::ResultRow)
                && self.ops[i + 1].p2 == 1
                && self.ops[i + 1].p3 == 0
                && self.ops[i + 1].p5 == 0
                && matches!(self.ops[i + 1].p4, P4::None);
            let same_reg = is_int && is_row && self.ops[i].p2 == self.ops[i + 1].p1;
            let row_addr = i32::try_from(i + 1).ok();
            let row_is_target = row_addr.is_some_and(|a| jump_targets.contains(&a));

            if same_reg && !row_is_target {
                let lit = self.ops[i].p1;
                let reg = self.ops[i].p2;
                self.ops[i] = VdbeOp {
                    opcode: Opcode::FusedLiteralResultRow,
                    p1: lit,
                    p2: reg,
                    p3: 0,
                    p4: P4::None,
                    p5: 0,
                };
                self.ops[i + 1] = VdbeOp {
                    opcode: Opcode::Noop,
                    p1: 0,
                    p2: 0,
                    p3: 0,
                    p4: P4::None,
                    p5: 0,
                };
                fused += 1;
                i += 2;
            } else {
                i += 1;
            }
        }
        fused
    }

    // ── Finalization ────────────────────────────────────────────────────

    /// Validate all labels are resolved and return the finished program.
    pub fn finish(self) -> Result<VdbeProgram> {
        if let Some(emission) = self.generated_column_emission
            && let Some(message) = emission.error
        {
            // Reject before execution, including for an empty table where a
            // runtime Halt inside the row loop would never be reached.
            return Err(FrankenError::FunctionError(message));
        }
        if self.raise_scope == RaiseScope::CodedOutsideTrigger {
            return Err(FrankenError::FunctionError(
                RAISE_OUTSIDE_TRIGGER_PROGRAM.to_owned(),
            ));
        }
        // Check for unresolved labels.
        for (i, state) in self.labels.iter().enumerate() {
            if let LabelState::Unresolved(refs) = state
                && !refs.is_empty()
            {
                return Err(FrankenError::Internal(format!(
                    "unresolved label {i} referenced by {} instruction(s)",
                    refs.len()
                )));
            }
        }
        let mut ops = self.ops;
        append_hoisted_literal_prologue(&mut ops, &self.hoisted_literals);
        let bind_parameter_requirement = compute_bind_parameter_requirement(&ops);
        let table_index_meta = self
            .table_index_meta
            .into_iter()
            .map(|(table_cursor, indexes)| (table_cursor, indexes.into_boxed_slice()))
            .collect();

        let inferred_register_count = ops.iter().fold(0, |max_register, op| {
            max_register.max(opcode_register_spans(op).max_touched_register())
        });
        let has_insert = ops.iter().any(|op| op.opcode == Opcode::Insert);
        let has_idx_insert = ops.iter().any(|op| op.opcode == Opcode::IdxInsert);
        // bd-perf (V2.1): Peephole pass — fuse NewRowid+MakeRecord+Insert
        // into FusedAppendInsert for simple sequential append patterns.
        peephole_fuse_append_insert(&mut ops);
        // SAFETY: The VDBE dispatch loop relies on every non-empty program
        // terminating via OP_Halt (bounds check was removed in V2.3).
        // Empty programs are fine — the loop's debug_assert catches pc=0 >= len=0.
        if !ops.is_empty() {
            debug_assert!(
                ops.last().is_some_and(|op| op.opcode == Opcode::Halt),
                "VDBE program does not end with Halt — last opcode is {:?}",
                ops.last().map(|op| op.opcode)
            );
        }
        let requires_attached_memdb = compute_requires_attached_memdb(&ops);
        let requires_version_store = ops.iter().any(|op| op.opcode == Opcode::SetSnapshot);
        let default_page_make_record_capacity = compute_default_page_make_record_capacity(&ops);
        let program = VdbeProgram {
            ops,
            register_count: self.regs.count().max(inferred_register_count),
            bind_parameter_requirement,
            table_index_meta: Arc::new(table_index_meta),
            has_insert,
            has_idx_insert,
            requires_attached_memdb,
            requires_version_store,
            default_page_make_record_capacity,
            constraint_failure_rows: if self.preserves_rows_on_constraint {
                ConstraintFailureRows::Preserve
            } else {
                ConstraintFailureRows::Discard
            },
            parallel_aggregate: self.parallel_aggregate.map(Arc::new),
            parallel_top_n: self.parallel_top_n.map(Arc::new),
            parallel_join_aggregate: self.parallel_join_aggregate.map(Arc::new),
            parallel_index_build: self.parallel_index_build.map(Arc::new),
            result_offset_register: self.result_offset_register,
        };
        program.verify_control_flow_targets()?;
        Ok(program)
    }
}

impl Default for ProgramBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// bd-w4pr1.13.31: append the loads of the hoisted literals after the last
/// instruction and route the leading `Init` through them. `Init` jumps to the
/// loads; they end with a jump to where `Init` went before (its own target
/// when that named an instruction, else the next instruction), and an
/// unreachable `Halt` keeps the program ending in `Halt`. Only the leading
/// `Init` reaches the loads, so they run once per execution, before any
/// instruction that reads their registers.
fn append_hoisted_literal_prologue(
    ops: &mut smallvec::SmallVec<[VdbeOp; 64]>,
    hoisted: &[(HoistedLiteral, i32)],
) {
    if hoisted.is_empty() {
        return;
    }
    let Some(init) = ops.first() else {
        return;
    };
    debug_assert_eq!(
        init.opcode,
        Opcode::Init,
        "hoisted literals need a leading Init"
    );
    let len = ops.len();
    let resume = usize::try_from(init.p2)
        .ok()
        .filter(|target| *target > 0 && *target < len)
        .unwrap_or(1);
    let op = |opcode, p1, p2, p4| VdbeOp {
        opcode,
        p1,
        p2,
        p3: 0,
        p4,
        p5: 0,
    };
    for (literal, reg) in hoisted {
        ops.push(match literal {
            HoistedLiteral::Integer(value) => match i32::try_from(*value) {
                Ok(small) => op(Opcode::Integer, small, *reg, P4::None),
                Err(_) => op(Opcode::Int64, 0, *reg, P4::Int64(*value)),
            },
            HoistedLiteral::Real(bits) => op(Opcode::Real, 0, *reg, P4::Real(f64::from_bits(*bits))),
            HoistedLiteral::Text(text) => op(Opcode::String8, 0, *reg, P4::Str(text.clone())),
        });
    }
    let resume = i32::try_from(resume).expect("instruction address fits i32");
    let start = i32::try_from(len).expect("instruction address fits i32");
    ops.push(op(Opcode::Goto, 0, resume, P4::None));
    ops.push(op(Opcode::Halt, 0, 0, P4::None));
    ops[0].p2 = start;
    // Any later Init that pointed past the old end fell through; past the new
    // end it still does. Left alone it would now enter the loads, whose jump
    // back would bring it round again.
    let new_end = i32::try_from(ops.len()).expect("instruction address fits i32");
    for later in ops.iter_mut().take(len).skip(1) {
        if later.opcode == Opcode::Init && later.p2 >= start {
            later.p2 = new_end;
        }
    }
}

/// Mark every instruction address targeted by a jump in `ops`.
///
/// Used by peephole passes so an instruction that is a branch target is never
/// folded into a predecessor or replaced with `Noop` (which would cause jumps
/// to skip the fused instruction).
fn collect_jump_targets(ops: &[VdbeOp]) -> smallvec::SmallVec<[bool; 64]> {
    let mut is_target = smallvec::smallvec![false; ops.len()];
    let mut mark = |target: i32| {
        if let Ok(idx) = usize::try_from(target)
            && idx < is_target.len()
        {
            is_target[idx] = true;
        }
    };
    for op in ops {
        match op.opcode {
            Opcode::Goto
            | Opcode::Gosub
            | Opcode::Once
            | Opcode::If
            | Opcode::IfNot
            | Opcode::IsNull
            | Opcode::NotNull
            | Opcode::Rewind
            | Opcode::Sort
            | Opcode::SorterSort
            | Opcode::Last
            | Opcode::Next
            | Opcode::SorterNext
            | Opcode::Prev
            | Opcode::SeekRowid
            | Opcode::SeekGE
            | Opcode::SeekGT
            | Opcode::SeekLE
            | Opcode::SeekLT
            | Opcode::NotFound
            | Opcode::NotExists
            | Opcode::IfNoHope
            | Opcode::Found
            | Opcode::NoConflict
            | Opcode::SorterCompare
            | Opcode::IfNullRow
            | Opcode::IfNotOpen
            | Opcode::IsType
            | Opcode::IfEmpty
            | Opcode::IfSizeBetween
            | Opcode::IdxLE
            | Opcode::IdxGT
            | Opcode::IdxLT
            | Opcode::IdxGE
            | Opcode::DecrJumpZero
            | Opcode::IfPos
            | Opcode::RowSetRead
            | Opcode::RowSetTest
            | Opcode::FkIfZero
            | Opcode::IfNotZero
            | Opcode::IncrVacuum
            | Opcode::Filter
            | Opcode::VFilter
            | Opcode::VNext
            | Opcode::IdxBulkLoad
            | Opcode::HashAggOpen
            | Opcode::HashAggStep
            | Opcode::HashAggSort
            | Opcode::HashAggNext => mark(op.p2),
            Opcode::Init | Opcode::MustBeInt | Opcode::InitCoroutine if op.p2 > 0 => mark(op.p2),
            Opcode::Eq | Opcode::Ne | Opcode::Lt | Opcode::Le | Opcode::Gt | Opcode::Ge
                if (op.p5 & 0x20) == 0 =>
            {
                mark(op.p2);
            }
            Opcode::Jump => {
                mark(op.p1);
                mark(op.p2);
                mark(op.p3);
            }
            _ => {}
        }
    }
    is_target
}

/// bd-perf (V2.1): Peephole optimizer — fuse NewRowid+MakeRecord+Insert into
/// FusedAppendInsert. Called from `ProgramBuilder::finish()` after label resolution.
///
/// FusedAppendInsert P1 is the cursor, P2 the first data register, P3 the
/// column count, P4 MakeRecord's P4 and P5 Insert's flags. It allocates the
/// rowid and stores it in register P2-1, appends the record, and does not
/// materialize the record register. So the fusion applies only when
/// NewRowid's register is exactly P2-1, the layout the INSERT codegen emits.
/// Later instructions read the new rowid from that register: RETURNING
/// re-reads the inserted row with `SeekRowid cursor, skip, rowid_reg`, which
/// found NULL there and returned no row (bd-vpa87).
fn peephole_fuse_append_insert(ops: &mut smallvec::SmallVec<[VdbeOp; 64]>) {
    let len = ops.len();
    if len < 3 {
        return;
    }
    let is_jump_target = collect_jump_targets(ops);
    let mut i = 0;
    while i + 2 < len {
        if ops[i].opcode == Opcode::NewRowid
            && ops[i + 1].opcode == Opcode::MakeRecord
            && ops[i + 2].opcode == Opcode::Insert
            && !is_jump_target[i + 1]
            && !is_jump_target[i + 2]
        {
            let cursor = ops[i].p1;
            let r_rowid = ops[i].p2;
            let r_start = ops[i + 1].p1;
            let n_cols = ops[i + 1].p2;
            let r_record = ops[i + 1].p3;
            let make_record_p4 = ops[i + 1].p4.clone();
            let insert_cursor = ops[i + 2].p1;
            let insert_record_reg = ops[i + 2].p2;
            let insert_rowid_reg = ops[i + 2].p3;
            let insert_flags = ops[i + 2].p5;
            let oe_flag = insert_flags & 0x0F;
            let rowid_in_record_inputs =
                r_rowid >= r_start && r_rowid < r_start.saturating_add(n_cols);
            let mut reg_read_elsewhere = rowid_in_record_inputs;
            if !reg_read_elsewhere {
                for (j, other) in ops.iter().enumerate() {
                    if j == i || j == i + 1 || j == i + 2 {
                        continue;
                    }
                    let spans = opcode_register_spans(other);
                    if spans.read_len > 0 {
                        let read_end = spans.read_start.saturating_add(spans.read_len);
                        if (r_rowid >= spans.read_start && r_rowid < read_end)
                            || (r_record >= spans.read_start && r_record < read_end)
                        {
                            reg_read_elsewhere = true;
                            break;
                        }
                    }
                }
            }

            if cursor == insert_cursor
                && r_record == insert_record_reg
                && r_rowid == insert_rowid_reg
                && r_rowid.saturating_add(1) == r_start
                && oe_flag == 2
                && (insert_flags & 0x10) == 0
                && !reg_read_elsewhere
            // OE_ABORT plain append only
            {
                ops[i] = VdbeOp {
                    opcode: Opcode::FusedAppendInsert,
                    p1: cursor,
                    p2: r_start,
                    p3: n_cols,
                    p4: make_record_p4,
                    p5: insert_flags,
                };
                ops[i + 1] = VdbeOp {
                    opcode: Opcode::Noop,
                    p1: 0,
                    p2: 0,
                    p3: 0,
                    p4: P4::None,
                    p5: 0,
                };
                ops[i + 2] = VdbeOp {
                    opcode: Opcode::Noop,
                    p1: 0,
                    p2: 0,
                    p3: 0,
                    p4: P4::None,
                    p5: 0,
                };
                i += 3;
                continue;
            }
        }
        i += 1;
    }

    // bd-perf (V2.2): FusedOpenWriteLast DISABLED — Last has a P2 jump-if-empty
    // target that must be preserved. The Noop replacement silently dropped the
    // jump, causing data corruption when tables are empty (rowid 0 inserted
    // instead of jumping past the insert body). The ~5-7ns savings isn't worth
    // the correctness risk. Keep opcode defined for future proper implementation.
}

/// Returns `true` when a finalized program still needs an attached
/// `MemDatabase` to preserve its current semantics.
///
/// This is intentionally conservative. It only returns `false` for programs
/// that stay on storage cursors plus pure register/control-flow opcodes, which
/// lets hot prepared table executions skip the `MemDatabase` handoff entirely.
fn compute_requires_attached_memdb(ops: &[VdbeOp]) -> bool {
    compute_attached_memdb_requirement_reason(ops).is_some()
}

/// Return the first conservative reason a finalized program still needs an
/// attached `MemDatabase`.
fn compute_attached_memdb_requirement_reason(ops: &[VdbeOp]) -> Option<&'static str> {
    let mut storage_cursor_ids = HashSet::new();
    let mut sorter_cursor_ids = HashSet::new();

    for op in ops {
        match op.opcode {
            Opcode::OpenRead | Opcode::OpenWrite | Opcode::FusedOpenWriteLast => {
                if op.p3 == 1 {
                    return Some("temp_database_cursor");
                }
                storage_cursor_ids.insert(op.p1);
            }
            Opcode::SorterOpen => {
                sorter_cursor_ids.insert(op.p1);
            }
            Opcode::Close => {
                storage_cursor_ids.remove(&op.p1);
                sorter_cursor_ids.remove(&op.p1);
            }
            // A TEMP Clear empties a MemDatabase table; a main-database one
            // empties the pager b-tree and needs none (bd-pjuj8).
            Opcode::Clear if op.p2 != 0 => return Some("temp_database_cursor"),
            // The engine holds a membership set's keys itself. Any other
            // automatic index numbers its root from the MemDatabase.
            Opcode::OpenAutoindex if op.p5 & codegen::OPFLAG_MEMBERSHIP_SET != 0 => {
                storage_cursor_ids.insert(op.p1);
            }
            Opcode::OpenEphemeral
            | Opcode::OpenAutoindex
            | Opcode::OpenPseudo
            | Opcode::OpenDup
            | Opcode::ReopenIdx
            | Opcode::CreateBtree
            | Opcode::Destroy
            | Opcode::Pagecount
            | Opcode::Program
            | Opcode::VBegin
            | Opcode::VCreate
            | Opcode::VDestroy
            | Opcode::VOpen
            | Opcode::VCheck
            | Opcode::VInitIn
            | Opcode::VFilter
            | Opcode::VColumn
            | Opcode::VNext
            | Opcode::VRename
            | Opcode::VUpdate => return Some("memdb_or_virtual_table_opcode"),
            Opcode::Rewind
            | Opcode::Last
            | Opcode::Next
            | Opcode::Prev
            | Opcode::Column
            | Opcode::ColumnSubstrPrefix
            | Opcode::ColumnOctetLength
            | Opcode::ColumnStored
            | Opcode::Count
            | Opcode::SeekLT
            | Opcode::SeekLE
            | Opcode::SeekGE
            | Opcode::SeekGT
            | Opcode::IfNoHope
            | Opcode::NoConflict
            | Opcode::NotFound
            | Opcode::Found
            | Opcode::SeekRowid
            | Opcode::NotExists
            | Opcode::Insert
            | Opcode::Delete
            | Opcode::RowData
            | Opcode::Rowid
            | Opcode::NullRow
            | Opcode::IfNullRow
            | Opcode::IfEmpty
            | Opcode::IfSizeBetween
            | Opcode::IdxInsert
            | Opcode::IdxDelete
            | Opcode::DeferredSeek
            | Opcode::IdxRowid
            | Opcode::FinishSeek
            | Opcode::IdxLE
            | Opcode::IdxGT
            | Opcode::IdxLT
            | Opcode::IdxGE
            | Opcode::SetSnapshot
            | Opcode::CountIndexEqRun
            | Opcode::IdxCountBefore
            | Opcode::FusedAppendInsert
            | Opcode::IdxBulkLoad
                if !storage_cursor_ids.contains(&op.p1) && !sorter_cursor_ids.contains(&op.p1) =>
            {
                return Some("cursor_opcode_without_storage_or_sorter_open");
            }
            _ => {}
        }
    }

    None
}

// ── VDBE Program ────────────────────────────────────────────────────────────

pub(crate) type TableIndexMetaMap = HashMap<i32, Box<[fsqlite_types::opcode::IndexCursorMeta]>>;

/// Static storage role inferred from a VDBE root cursor open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageRootRole {
    Table,
    Index,
    Unknown,
}

/// Static storage access kind inferred from a VDBE root cursor open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageRootAccess {
    Read,
    Write,
}

/// Deterministic storage-root usage emitted by finalized bytecode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageRootUsage {
    pub pc: usize,
    /// The cursor the op opens, or -1 for `Clear`, which opens none.
    pub cursor_id: i32,
    pub root_page: i32,
    pub access: StorageRootAccess,
    pub role: StorageRootRole,
}

fn storage_root_usage_for_op(pc: usize, op: &VdbeOp) -> Option<StorageRootUsage> {
    let (access, cursor_id, root_page) = match op.opcode {
        Opcode::OpenRead => (StorageRootAccess::Read, op.p1, op.p2),
        Opcode::OpenWrite | Opcode::FusedOpenWriteLast => (StorageRootAccess::Write, op.p1, op.p2),
        // bd-pjuj8: Clear writes its root (P1) without a cursor.
        Opcode::Clear => (StorageRootAccess::Write, -1, op.p1),
        _ => return None,
    };
    let role = match &op.p4 {
        P4::Table(_) => StorageRootRole::Table,
        P4::Index(_) => StorageRootRole::Index,
        _ => StorageRootRole::Unknown,
    };

    Some(StorageRootUsage {
        pc,
        cursor_id,
        root_page,
        access,
        role,
    })
}

/// Whether a constraint failure retains rows written earlier in the statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConstraintFailureRows {
    Discard,
    Preserve,
}

/// A finalized VDBE bytecode program ready for execution.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::struct_excessive_bools)]
pub struct VdbeProgram {
    /// The instruction sequence.
    ops: smallvec::SmallVec<[VdbeOp; 64]>,
    /// Number of registers needed (high water mark from allocation).
    register_count: i32,
    /// Precomputed bind parameter requirement for `Opcode::Variable` opcodes.
    ///
    /// `Ok(max_index)` means all variable opcodes carry valid 1-based indexes.
    /// `Err(raw_index)` stores the first invalid raw index encountered.
    bind_parameter_requirement: std::result::Result<usize, i32>,
    /// Table-to-index cursor metadata for REPLACE conflict resolution.
    table_index_meta: Arc<TableIndexMetaMap>,
    /// Precomputed flag: true when the program contains at least one Insert
    /// opcode, meaning column defaults may be needed during execution.
    has_insert: bool,
    /// Precomputed flag: true when the program contains at least one
    /// `Opcode::IdxInsert`, meaning a table insert may need provisional
    /// rollback metadata for secondary-index conflict unwinding.
    has_idx_insert: bool,
    /// Precomputed flag: true when execution still needs an attached
    /// `MemDatabase` to preserve current opcode semantics.
    requires_attached_memdb: bool,
    /// Precomputed flag: true when execution can request historical pages.
    requires_version_store: bool,
    /// Precomputed MakeRecord lookaside buffer capacity hint for
    /// [`PageSize::DEFAULT`] (`0` iff the program contains no `Opcode::MakeRecord`)
    /// so repeated executions do not re-scan `ops` (bd-fpr5g lever 5 v2).
    default_page_make_record_capacity: u32,
    /// bd-5bq6u: `OR FAIL` keeps rows already written when a later row
    /// violates a constraint; ABORT discards them.
    constraint_failure_rows: ConstraintFailureRows,
    /// bd-w4pr1.13.11: an aggregate loop the engine may run on several
    /// threads instead, continuing at its `ResultRow`.
    parallel_aggregate: Option<Arc<parallel_aggregate::ParallelAggregatePlan>>,
    /// bd-w4pr1.13.11.1: an `ORDER BY ... LIMIT` scan the engine may run on
    /// several threads instead, continuing after the scan.
    parallel_top_n: Option<Arc<parallel_aggregate::ParallelTopNPlan>>,
    /// bd-w4pr1.13.11.3: a join aggregate loop the engine may run on several
    /// threads instead, continuing at its `ResultRow`.
    parallel_join_aggregate: Option<Arc<parallel_aggregate::ParallelJoinAggregatePlan>>,
    /// bd-w4pr1.13.11.4: an index backfill scan the engine may run on
    /// several threads instead, continuing at its `SorterSort`.
    parallel_index_build: Option<Arc<ParallelIndexBuildPlan>>,
    /// The top-level SELECT's remaining OFFSET, excluding nested subqueries.
    result_offset_register: Option<i32>,
}

const MAKE_RECORD_FIXED_WIDTH_RESERVE_BYTES: usize = 9;
const MAKE_RECORD_VARIABLE_WIDTH_RESERVE_MIN: usize = 64;
const MAKE_RECORD_VARIABLE_WIDTH_RESERVE_MAX: usize = 512;

#[inline]
fn compute_record_header_size_hint(content_size: usize) -> usize {
    let mut header_size = content_size + 1;
    loop {
        let needed = fsqlite_types::serial_type::varint_len(header_size as u64) + content_size;
        if needed <= header_size {
            return header_size;
        }
        header_size = needed;
    }
}

#[inline]
fn make_record_variable_width_reserve(page_size: PageSize) -> usize {
    usize::try_from(page_size.get())
        .unwrap_or(fsqlite_types::limits::DEFAULT_PAGE_SIZE as usize)
        .div_ceil(16)
        .clamp(
            MAKE_RECORD_VARIABLE_WIDTH_RESERVE_MIN,
            MAKE_RECORD_VARIABLE_WIDTH_RESERVE_MAX,
        )
}

fn estimate_make_record_capacity_for_affinity(
    affinity: Option<&str>,
    n_cols: usize,
    variable_width_hint: usize,
) -> usize {
    let chars = affinity.map_or_else(
        || smallvec::SmallVec::<[char; 16]>::from_elem('C', n_cols),
        |aff| aff.chars().collect(),
    );
    let column_count = chars.len().max(n_cols);
    let mut header_content_size = 0usize;
    let mut body_size = 0usize;

    for idx in 0..column_count {
        match chars.get(idx).copied().unwrap_or('C') {
            'X' => {
                header_content_size += 1;
            }
            'C' | 'D' | 'E' => {
                header_content_size += 1;
                body_size += MAKE_RECORD_FIXED_WIDTH_RESERVE_BYTES;
            }
            _ => {
                header_content_size += 2;
                body_size += variable_width_hint;
            }
        }
    }

    compute_record_header_size_hint(header_content_size) + body_size
}

pub(crate) fn compute_make_record_buffer_capacity(ops: &[VdbeOp], page_size: PageSize) -> usize {
    let variable_width_hint = make_record_variable_width_reserve(page_size);
    ops.iter()
        .filter(|op| op.opcode == Opcode::MakeRecord)
        .map(|op| -> usize {
            let n_cols = usize::try_from(op.p2.max(0)).unwrap_or(0);
            match &op.p4 {
                P4::Affinity(aff) => estimate_make_record_capacity_for_affinity(
                    Some(aff.as_str()),
                    n_cols,
                    variable_width_hint,
                ),
                P4::PrecomputedHeader(header) => {
                    let body_size = header
                        .slots
                        .iter()
                        .map(|slot| match slot.kind {
                            PrecomputedSerialTypeKind::NullPlaceholder => 0,
                            PrecomputedSerialTypeKind::AnyOneByteVarintOrNull => {
                                MAKE_RECORD_VARIABLE_WIDTH_RESERVE_MIN
                            }
                            PrecomputedSerialTypeKind::IntegerOrNull
                            | PrecomputedSerialTypeKind::RealOrNull => {
                                MAKE_RECORD_FIXED_WIDTH_RESERVE_BYTES
                            }
                        })
                        .sum::<usize>();
                    header.template.len() + body_size
                }
                _ => estimate_make_record_capacity_for_affinity(None, n_cols, variable_width_hint),
            }
        })
        .max()
        .unwrap_or(0)
}

fn compute_default_page_make_record_capacity(ops: &[VdbeOp]) -> u32 {
    let cap = compute_make_record_buffer_capacity(ops, PageSize::DEFAULT);
    u32::try_from(cap).unwrap_or(u32::MAX)
}

impl VdbeProgram {
    /// Precomputed MakeRecord lookaside buffer capacity hint for `page_size`
    /// (O(1) for programs without `MakeRecord` or at `PageSize::DEFAULT`).
    #[must_use]
    #[inline]
    pub fn estimated_make_record_buffer_capacity(&self, page_size: PageSize) -> usize {
        if self.default_page_make_record_capacity == 0 {
            return 0;
        }
        if page_size == PageSize::DEFAULT && self.default_page_make_record_capacity < u32::MAX {
            return self.default_page_make_record_capacity as usize;
        }
        compute_make_record_buffer_capacity(self.ops.as_slice(), page_size)
    }
    /// bd-5bq6u: does a constraint failure in this statement keep the rows it
    /// already wrote? True for `OR FAIL`; false for the default ABORT.
    #[must_use]
    pub fn preserves_rows_on_constraint(&self) -> bool {
        self.constraint_failure_rows == ConstraintFailureRows::Preserve
    }

    /// Route storage-root opens for connection-local TEMP objects through
    /// SQLite's database-number 1 namespace.
    ///
    /// Code generation deliberately operates on schema metadata rather than
    /// connection state, so it cannot know which otherwise ordinary table
    /// roots belong to the TEMP database. The connection applies this final
    /// annotation after codegen. Execution then uses the attached
    /// [`MemDatabase`](crate::engine::MemDatabase) instead of ever consulting
    /// or mutating pages in the main pager.
    pub fn route_storage_roots_to_temp_database(
        &mut self,
        temp_roots: impl IntoIterator<Item = i32>,
    ) {
        let temp_roots: HashSet<i32> = temp_roots.into_iter().collect();
        if temp_roots.is_empty() {
            return;
        }

        let mut routed_any = false;
        for op in &mut self.ops {
            if matches!(
                op.opcode,
                Opcode::OpenRead | Opcode::OpenWrite | Opcode::FusedOpenWriteLast
            ) && temp_roots.contains(&op.p2)
            {
                op.p3 = 1;
                routed_any = true;
            } else if op.opcode == Opcode::Clear && temp_roots.contains(&op.p1) {
                op.p2 = 1;
                routed_any = true;
            }
        }
        if routed_any {
            self.requires_attached_memdb = true;
        }
    }

    fn verify_control_flow_targets(&self) -> Result<()> {
        let op_count = self.ops.len();
        for (pc, op) in self.ops.iter().enumerate() {
            match op.opcode {
                Opcode::Init => verify_jump_target_operand(
                    pc,
                    op.opcode,
                    "p2",
                    op.p2,
                    op_count,
                    JumpTargetBounds::InitEntry,
                )?,
                Opcode::Goto
                | Opcode::Gosub
                | Opcode::Once
                | Opcode::If
                | Opcode::IfNot
                | Opcode::IsNull
                | Opcode::NotNull
                | Opcode::Rewind
                | Opcode::Sort
                | Opcode::SorterSort
                | Opcode::Last
                | Opcode::Next
                | Opcode::SorterNext
                | Opcode::Prev
                | Opcode::SeekRowid
                | Opcode::SeekGE
                | Opcode::SeekGT
                | Opcode::SeekLE
                | Opcode::SeekLT
                | Opcode::NotFound
                | Opcode::NotExists
                | Opcode::IfNoHope
                | Opcode::Found
                | Opcode::NoConflict
                | Opcode::SorterCompare
                | Opcode::IfNullRow
                | Opcode::IfNotOpen
                | Opcode::IsType
                | Opcode::IfEmpty
                | Opcode::IfSizeBetween
                | Opcode::IdxRowid
                | Opcode::IdxLE
                | Opcode::IdxGT
                | Opcode::IdxLT
                | Opcode::IdxGE
                | Opcode::DecrJumpZero
                | Opcode::IfPos
                | Opcode::RowSetRead
                | Opcode::RowSetTest
                | Opcode::FkIfZero
                | Opcode::IfNotZero
                | Opcode::IncrVacuum
                | Opcode::Filter
                | Opcode::VFilter
                | Opcode::VNext
                | Opcode::IdxBulkLoad
                | Opcode::HashAggOpen
                | Opcode::HashAggStep
                | Opcode::HashAggSort
                | Opcode::HashAggNext => verify_jump_target_operand(
                    pc,
                    op.opcode,
                    "p2",
                    op.p2,
                    op_count,
                    JumpTargetBounds::Instruction,
                )?,
                Opcode::MustBeInt | Opcode::InitCoroutine if op.p2 > 0 => {
                    verify_jump_target_operand(
                        pc,
                        op.opcode,
                        "p2",
                        op.p2,
                        op_count,
                        JumpTargetBounds::Instruction,
                    )?;
                }
                Opcode::Eq | Opcode::Ne | Opcode::Lt | Opcode::Le | Opcode::Gt | Opcode::Ge
                    if (op.p5 & 0x20) == 0 =>
                {
                    verify_jump_target_operand(
                        pc,
                        op.opcode,
                        "p2",
                        op.p2,
                        op_count,
                        JumpTargetBounds::Instruction,
                    )?;
                }
                Opcode::Jump => {
                    verify_jump_target_operand(
                        pc,
                        op.opcode,
                        "p1",
                        op.p1,
                        op_count,
                        JumpTargetBounds::Instruction,
                    )?;
                    verify_jump_target_operand(
                        pc,
                        op.opcode,
                        "p2",
                        op.p2,
                        op_count,
                        JumpTargetBounds::Instruction,
                    )?;
                    verify_jump_target_operand(
                        pc,
                        op.opcode,
                        "p3",
                        op.p3,
                        op_count,
                        JumpTargetBounds::Instruction,
                    )?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The instruction sequence.
    pub fn ops(&self) -> &[VdbeOp] {
        &self.ops
    }

    /// Whether the program codes a `RAISE(...)`, which only a program coded
    /// for a trigger program does.
    #[must_use]
    pub fn contains_raise(&self) -> bool {
        self.ops
            .iter()
            .any(|op| op.opcode == Opcode::Halt && op.p5 == OPFLAG_HALT_RAISE)
    }

    /// Number of instructions.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Whether the program is empty.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Number of registers required.
    pub fn register_count(&self) -> i32 {
        self.register_count
    }

    /// The top-level SELECT's OFFSET counter, when codegen exposes one.
    ///
    /// Absence means this program cannot report OFFSET progress. In particular,
    /// a nested subquery's counter is never a substitute for the result counter.
    #[must_use]
    pub fn result_offset_register(&self) -> Option<i32> {
        self.result_offset_register
    }

    /// Highest 1-based bind parameter index referenced by the program.
    ///
    /// Returns `Ok(0)` when no `Variable` opcodes are present.
    /// Returns `Err(raw_index)` if the bytecode contains an invalid
    /// parameter index (`<= 0` or not representable as `usize`).
    pub fn max_bind_parameter_index(&self) -> std::result::Result<usize, i32> {
        self.bind_parameter_requirement
    }

    /// Get the instruction at the given program counter.
    pub fn get(&self, pc: usize) -> Option<&VdbeOp> {
        self.ops.get(pc)
    }

    /// Table-to-index cursor metadata for REPLACE conflict resolution.
    pub fn table_index_meta(&self) -> &TableIndexMetaMap {
        self.table_index_meta.as_ref()
    }

    /// Returns storage B-tree root usage in deterministic instruction order.
    ///
    /// Conflict-topology and backend-identity diagnostics can use this to tie
    /// bytecode to root-page level heat without ad hoc opcode scans.
    pub fn storage_root_usages(&self) -> impl Iterator<Item = StorageRootUsage> + '_ {
        self.ops
            .iter()
            .enumerate()
            .filter_map(|(pc, op)| storage_root_usage_for_op(pc, op))
    }

    /// Names of the collations the instructions compare text with, once per
    /// mention. The collations of an index's key columns are not among them:
    /// a cursor takes those from its root page (see
    /// [`Self::storage_root_usages`]).
    pub fn collation_names(&self) -> impl Iterator<Item = &str> {
        self.ops.iter().flat_map(|op| {
            let list = match &op.p4 {
                P4::Collation(name) | P4::FuncNameCollated(_, name) => name.as_str(),
                P4::Str(spec) => match op.opcode {
                    // One order character per key column, `|`, one name each.
                    Opcode::SorterOpen => spec.split_once('|').map_or("", |(_, names)| names),
                    Opcode::OpenAutoindex | Opcode::Compare => spec.as_str(),
                    _ => "",
                },
                _ => "",
            };
            list.split([',', '|', '\0'])
                .map(str::trim)
                .filter(|name| !name.is_empty())
        })
    }

    /// Names of the functions the instructions call, once per call. Those that
    /// the program calls for a constraint, a default, a generated column or an
    /// index are among them.
    pub fn function_names(&self) -> impl Iterator<Item = &str> {
        self.ops.iter().filter_map(|op| match &op.p4 {
            P4::FuncName(name) | P4::FuncNameCollated(name, _) => Some(name.as_str()),
            _ => None,
        })
    }

    pub(crate) fn shared_table_index_meta(&self) -> &Arc<TableIndexMetaMap> {
        &self.table_index_meta
    }

    /// Returns `true` if the program contains any `Insert` opcodes,
    /// meaning column defaults may be needed during execution.
    /// Precomputed at build time — O(1) at call time.
    pub fn has_insert_ops(&self) -> bool {
        self.has_insert
    }

    /// Returns `true` if the program contains any `IdxInsert` opcodes.
    /// Precomputed at build time — O(1) at call time.
    #[must_use]
    #[inline]
    pub fn has_idx_insert_ops(&self) -> bool {
        self.has_idx_insert
    }

    /// Returns `true` when this program still requires an attached
    /// `MemDatabase` for opcode semantics.
    pub fn requires_attached_memdb(&self) -> bool {
        self.requires_attached_memdb
    }

    /// Returns the first conservative reason this program still requires an
    /// attached `MemDatabase`, or `None` for storage-only VDBE programs.
    pub fn attached_memdb_requirement_reason(&self) -> Option<&'static str> {
        compute_attached_memdb_requirement_reason(&self.ops)
    }

    /// Returns `true` when this program can read historical page versions.
    pub fn requires_version_store(&self) -> bool {
        self.requires_version_store
    }

    /// bd-w4pr1.13.11: the aggregate loop the engine may run on several
    /// threads instead, if codegen proved one.
    pub(crate) fn parallel_aggregate(&self) -> Option<&parallel_aggregate::ParallelAggregatePlan> {
        self.parallel_aggregate.as_deref()
    }

    /// bd-w4pr1.13.11.1: the `ORDER BY ... LIMIT` scan the engine may run on
    /// several threads instead, if codegen proved one.
    pub(crate) fn parallel_top_n(&self) -> Option<&parallel_aggregate::ParallelTopNPlan> {
        self.parallel_top_n.as_deref()
    }

    /// bd-w4pr1.13.11.3: the join aggregate loop the engine may run on
    /// several threads instead, if codegen proved one.
    pub(crate) fn parallel_join_aggregate(
        &self,
    ) -> Option<&parallel_aggregate::ParallelJoinAggregatePlan> {
        self.parallel_join_aggregate.as_deref()
    }

    /// bd-w4pr1.13.11.4: the index backfill scan the engine may run on
    /// several threads instead, if codegen proved one.
    #[must_use]
    pub fn parallel_index_build(&self) -> Option<&ParallelIndexBuildPlan> {
        self.parallel_index_build.as_deref()
    }

    /// Whether executing this program can make use of `parallel_workers > 1`
    /// (a proven parallel aggregate, top-N, join aggregate or index build
    /// plan, or an `Opcode::Count` B-tree count). Programs that return
    /// `false` never inspect a worker count above 1, letting `Connection`
    /// defer Linux cgroup `available_parallelism()` probes on short-lived
    /// opens (`bd-w4pr1.13.10`).
    #[must_use]
    pub fn may_use_parallel_workers(&self) -> bool {
        self.parallel_aggregate.is_some()
            || self.parallel_top_n.is_some()
            || self.parallel_join_aggregate.is_some()
            || self.parallel_index_build.is_some()
            || self.ops.iter().any(|op| op.opcode == Opcode::Count)
    }

    /// Disassemble the program to a human-readable string.
    ///
    /// Output format matches SQLite's `EXPLAIN` output:
    /// ```text
    /// addr  opcode         p1    p2    p3    p4             p5
    /// ----  ----------     ----  ----  ----  -----          --
    /// 0     Init           0     8     0                    0
    /// ```
    pub fn disassemble(&self) -> String {
        use std::fmt::Write;

        let mut out = std::string::String::with_capacity(self.ops.len() * 60);
        out.push_str("addr  opcode           p1    p2    p3    p4                 p5\n");
        out.push_str("----  ---------------  ----  ----  ----  -----------------  --\n");

        for (addr, op) in self.ops.iter().enumerate() {
            let p4_str = match &op.p4 {
                P4::None => String::new(),
                P4::Int(v) => format!("(int){v}"),
                P4::Int64(v) => format!("(i64){v}"),
                P4::Real(v) => format!("(real){v}"),
                P4::Str(s) => format!("(str){s}"),
                P4::Blob(b) => format!("(blob)[{}B]", b.len()),
                P4::Collation(c) => format!("(coll){c}"),
                P4::FuncName(f) => format!("(func){f}"),
                P4::FuncNameCollated(f, c) => format!("(func){f} coll={c}"),
                P4::Table(t) => format!("(tbl){t}"),
                P4::Index(i) => format!("(idx){i}"),
                P4::Affinity(a) => format!("(aff){a}"),
                P4::PrecomputedHeader(header) => format!("(hdr)[{}B]", header.template.len()),
                P4::TimeTravelCommitSeq(seq) => format!("(tt-seq){seq}"),
                P4::TimeTravelTimestamp(ts) => format!("(tt-ts){ts}"),
            };

            let _ = writeln!(
                &mut out,
                "{addr:<4}  {:<15}  {:<4}  {:<4}  {:<4}  {:<17}  {:<2}",
                op.opcode.name(),
                op.p1,
                op.p2,
                op.p3,
                p4_str,
                op.p5,
            );
        }

        out
    }
}

fn compute_bind_parameter_requirement(ops: &[VdbeOp]) -> std::result::Result<usize, i32> {
    let mut max_required = 0_usize;
    for op in ops {
        if op.opcode != Opcode::Variable {
            continue;
        }
        let one_based = match usize::try_from(op.p1) {
            Ok(index) if index > 0 => index,
            _ => return Err(op.p1),
        };
        max_required = max_required.max(one_based);
    }
    Ok(max_required)
}

// ── PRAGMA Handling ──────────────────────────────────────────────────────────

/// Minimal PRAGMA dispatch for early phases.
///
/// The full engine will execute PRAGMA statements through the SQL pipeline,
/// but we keep these handlers in VDBE (the execution boundary) so higher layers
/// can remain declarative.
pub mod pragma {
    use std::path::Path;
    use std::sync::atomic::{AtomicI64, Ordering};

    use fsqlite_ast::{Expr, Literal, PragmaStatement, PragmaValue, QualifiedName, UnaryOp};
    use fsqlite_error::{FrankenError, Result};
    use fsqlite_mvcc::TransactionManager;
    use fsqlite_wal::{
        DEFAULT_RAPTORQ_REPAIR_SYMBOLS, MAX_RAPTORQ_REPAIR_SYMBOLS,
        persist_wal_fec_raptorq_repair_symbols, read_wal_fec_raptorq_repair_symbols,
    };
    use tracing::{debug, error, info, warn};

    /// Process-global soft heap limit in bytes (0 = no limit). Mirrors C SQLite's
    /// `sqlite3_soft_heap_limit64`: the limit is shared across every connection in
    /// the process, not per-connection (GH #280 / bd-pgdi6). `0` means unlimited.
    static SOFT_HEAP_LIMIT: AtomicI64 = AtomicI64::new(0);
    /// Process-global hard heap limit in bytes (0 = no limit). Mirrors C SQLite's
    /// `sqlite3_hard_heap_limit64`. From SQL the hard limit can only be *lowered*
    /// (never raised, never cleared to 0), and lowering it retroactively lowers the
    /// soft limit (GH #280 / bd-pgdi6).
    static HARD_HEAP_LIMIT: AtomicI64 = AtomicI64::new(0);

    /// Result of applying a PRAGMA statement.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub enum PragmaOutput {
        /// PRAGMA not recognized by this handler.
        Unsupported,
        /// PRAGMA yields a boolean value (e.g. query or echo after set).
        Bool(bool),
        /// PRAGMA yields an integer value.
        Int(i64),
        /// PRAGMA yields a text value (e.g. `journal_mode`).
        Text(String),
    }

    /// Connection-level settings controlled by PRAGMA statements.
    ///
    /// These mirror the standard SQLite PRAGMAs that the E2E harness needs to
    /// set consistently across both `sqlite3` and FrankenSQLite runs.  Values
    /// are stored here for future backend wiring (Phase 5+) and are immediately
    /// queryable via `PRAGMA <name>`.
    #[derive(Debug, Clone, Copy)]
    pub enum DifferentialViewsSetting {
        Off,
        On,
    }

    impl DifferentialViewsSetting {
        #[must_use]
        pub const fn is_enabled(&self) -> bool {
            matches!(self, Self::On)
        }

        #[must_use]
        pub const fn from_enabled(enabled: bool) -> Self {
            if enabled { Self::On } else { Self::Off }
        }
    }

    #[derive(Debug, Clone)]
    #[allow(clippy::struct_excessive_bools)]
    pub struct ConnectionPragmaState {
        /// Journal mode (`delete`, `truncate`, `persist`, `memory`, `wal`, `off`).
        pub journal_mode: String,
        /// Synchronous level (`OFF`, `NORMAL`, `FULL`, `EXTRA`).
        pub synchronous: String,
        /// Page cache size (negative = KiB, positive = pages).
        pub cache_size: i64,
        /// TEMP schema's independent suggestion. TEMP rows currently live in
        /// MemDatabase, so this must never resize the main pager's cache.
        pub temp_cache_size: i64,
        /// Page size in bytes (512..=65536, power of two).
        pub page_size: u32,
        /// Busy timeout in milliseconds for lock contention.
        pub busy_timeout_ms: i64,
        /// Temporary storage mode (`0` default, `1` file, `2` memory).
        pub temp_store: i64,
        /// Memory-map size in bytes (`PRAGMA mmap_size`).
        pub mmap_size: i64,
        /// Auto-vacuum mode (`0` none, `1` full, `2` incremental).
        pub auto_vacuum: i64,
        /// WAL auto-checkpoint threshold in pages.
        pub wal_autocheckpoint: i64,
        /// Soft cap on the WAL/journal file size in bytes
        /// (`PRAGMA journal_size_limit`). Default `-1` (no limit). A negative
        /// value disables the limit (stored as-is, not clamped). When set to a
        /// non-negative `N`, a checkpoint truncates the WAL back down to at most
        /// `N` bytes instead of leaving it grown.
        pub journal_size_limit: i64,
        /// User schema version (`PRAGMA user_version`).
        pub user_version: i64,
        /// Application ID (`PRAGMA application_id`).
        pub application_id: i64,
        /// Persistent suggested default page-cache size, header bytes 48..52
        /// (`PRAGMA default_cache_size`). `0` means unset — a bare query then
        /// reports the compiled default (`-2000`). Stock stores `abs(N)` as a
        /// page count (legacy `sqlite3AbsInt32`); loaded from the header at open.
        pub default_cache_size: i64,
        /// TEMP schema's connection-local default, with no main-header write.
        pub temp_default_cache_size: i64,
        /// Foreign key enforcement toggle (`PRAGMA foreign_keys`).
        pub foreign_keys: bool,
        /// Recursive trigger toggle (`PRAGMA recursive_triggers`).
        pub recursive_triggers: bool,
        /// Query-only toggle (`PRAGMA query_only`).
        pub query_only: bool,
        /// Connection-level SSI toggle (`PRAGMA fsqlite.serializable`).
        pub serializable: bool,
        /// Differential-view streaming toggle (`PRAGMA fsqlite_differential_views`).
        pub differential_views: DifferentialViewsSetting,
        /// WAL-FEC repair symbol budget (`PRAGMA raptorq_repair_symbols`).
        pub raptorq_repair_symbols: u8,
        /// MVCC maximum committed versions per page chain before eager GC.
        /// `PRAGMA fsqlite.mvcc_max_chain_length`.
        pub mvcc_max_chain_length: usize,
        /// MVCC serialized writer lease duration in seconds.
        /// `PRAGMA fsqlite.mvcc_writer_lease_secs`.
        pub mvcc_writer_lease_secs: u64,
        /// `PRAGMA writable_schema` toggle — allows direct DML on sqlite_master.
        pub writable_schema: bool,
        /// `PRAGMA case_sensitive_like` toggle. When `false` (the default) LIKE
        /// folds ASCII case; when `true` LIKE is byte-exact (case-sensitive).
        pub case_sensitive_like: bool,
        /// `PRAGMA trusted_schema` toggle. Default ON (1), matching the C library
        /// default (`SQLITE_TRUSTED_SCHEMA` unset). Set/readback surface only.
        pub trusted_schema: bool,
        /// `PRAGMA read_uncommitted` toggle (default OFF). Set/readback surface.
        pub read_uncommitted: bool,
        /// `PRAGMA cell_size_check` toggle (default OFF). Set/readback surface.
        pub cell_size_check: bool,
        /// `PRAGMA checkpoint_fullfsync` toggle (default OFF). Set/readback surface.
        pub checkpoint_fullfsync: bool,
        /// `PRAGMA automatic_index` toggle (default ON). Set/readback surface.
        pub automatic_index: bool,
        /// `PRAGMA reverse_unordered_selects` toggle (default OFF). When ON, a
        /// SELECT whose row order is otherwise unspecified (no ORDER BY) walks
        /// its full-table scan in reverse. Consumed by codegen via
        /// `CodegenContext::reverse_unordered_selects` (GH #236 / bd-3gk2x).
        pub reverse_unordered_selects: bool,
        /// `PRAGMA ignore_check_constraints` toggle (default OFF). When ON,
        /// CHECK constraints are not evaluated during DML (`INSERT`, `UPDATE`,
        /// `UPSERT DO UPDATE`, `REPLACE`) or `PRAGMA integrity_check` /
        /// `quick_check`, matching stock SQLite's `SQLITE_IgnoreChecks`
        /// (bd-hja9y).
        pub ignore_check_constraints: bool,
        /// `PRAGMA locking_mode` (`normal` or `exclusive`; default `normal`).
        /// Set/readback surface only.
        pub locking_mode: String,
        /// `PRAGMA secure_delete` tri-state: 0 = OFF, 1 = ON, 2 = FAST (default 0).
        /// The connection applies this erasure policy to pager transactions.
        pub secure_delete: i64,
        /// TEMP has its own erasure policy once its database is opened. An
        /// unqualified assignment affects it only after that initialization.
        pub temp_secure_delete: Option<i64>,
        /// `PRAGMA threads` auxiliary worker-thread limit (default 0, clamped
        /// to stock `SQLITE_MAX_WORKER_THREADS = 8`). An explicit non-negative
        /// assignment binds the connection's live auxiliary execution limit
        /// (`threads = 0` forces serial execution with 0 auxiliary helpers;
        /// `threads = N` admits up to `N` auxiliary helpers alongside the
        /// caller thread, subject to tree size and process helper budget).
        /// (GH #279, bd-dwjnq.7)
        pub threads: i64,
        /// Monotonic count of explicit non-negative `PRAGMA threads = N`
        /// assignments applied to this state, allowing `Connection` to
        /// distinguish an explicit `PRAGMA threads = 0` from an unchanged
        /// negative query like `PRAGMA threads = -1`.
        pub threads_set_count: u64,
        /// `PRAGMA cache_spill` page threshold (C SQLite's `szSpill`). Default
        /// `1`. A bare query reports `0` when spilling is disabled, otherwise
        /// `max(cache_pages, cache_spill_pages)` where `cache_pages` is derived
        /// from `cache_size`/`page_size` (GH #275 / bd-uaxab).
        pub cache_spill_pages: i64,
        /// Whether cache spilling is enabled (`PRAGMA cache_spill = ON|OFF`).
        /// Default `true`.
        pub cache_spill_enabled: bool,
        /// `PRAGMA analysis_limit` row-sampling cap for `ANALYZE` (default 0 =
        /// unlimited, masked to 31 bits matching SQLite `db->nAnalysisLimit`,
        /// bd-e8ynp).
        pub analysis_limit: u32,
        /// `PRAGMA count_changes` toggle (default OFF). When ON, top-level
        /// `INSERT`/`UPDATE`/`DELETE` without `RETURNING` emit a 1-row change
        /// count (`rows inserted` / `rows updated` / `rows deleted`, bd-e8ynp).
        pub count_changes: bool,
        /// `PRAGMA empty_result_callbacks` toggle (default OFF, bd-e8ynp).
        pub empty_result_callbacks: bool,
        /// `PRAGMA full_column_names` toggle (default OFF, bd-e8ynp).
        pub full_column_names: bool,
        /// `PRAGMA short_column_names` toggle (default ON, bd-e8ynp).
        pub short_column_names: bool,
        /// `PRAGMA fullfsync` toggle (default OFF, bd-e8ynp).
        pub fullfsync: bool,
        /// `PRAGMA legacy_alter_table` toggle (default OFF). When ON,
        /// `ALTER TABLE ... RENAME TO ...` skips view/trigger-body/FK rewrites
        /// and pre-rename schema validation, matching stock SQLite (bd-e8ynp).
        pub legacy_alter_table: bool,
    }

    impl Default for ConnectionPragmaState {
        fn default() -> Self {
            Self {
                journal_mode: "wal".to_owned(),
                synchronous: "NORMAL".to_owned(),
                cache_size: -2000,
                temp_cache_size: 0,
                page_size: 4096,
                busy_timeout_ms: 5000,
                temp_store: 0,
                mmap_size: 0,
                auto_vacuum: 0,
                wal_autocheckpoint: 1000,
                journal_size_limit: -1,
                user_version: 0,
                application_id: 0,
                default_cache_size: 0,
                temp_default_cache_size: 0,
                foreign_keys: false,
                recursive_triggers: false,
                query_only: false,
                serializable: true,
                differential_views: DifferentialViewsSetting::Off,
                raptorq_repair_symbols: DEFAULT_RAPTORQ_REPAIR_SYMBOLS,
                mvcc_max_chain_length: 64,
                mvcc_writer_lease_secs: 30,
                writable_schema: false,
                case_sensitive_like: false,
                trusted_schema: true,
                read_uncommitted: false,
                cell_size_check: false,
                checkpoint_fullfsync: false,
                automatic_index: true,
                reverse_unordered_selects: false,
                ignore_check_constraints: false,
                locking_mode: "normal".to_owned(),
                secure_delete: 0,
                temp_secure_delete: None,
                threads: 0,
                threads_set_count: 0,
                cache_spill_pages: 1,
                cache_spill_enabled: true,
                analysis_limit: 0,
                count_changes: false,
                empty_result_callbacks: false,
                full_column_names: false,
                short_column_names: true,
                fullfsync: false,
                legacy_alter_table: false,
            }
        }
    }

    /// Apply a PRAGMA statement to the provided connection-scoped state.
    ///
    /// Currently supports:
    /// - `PRAGMA fsqlite.serializable`
    /// - `PRAGMA fsqlite.serializable = ON|OFF|TRUE|FALSE|1|0`
    /// - `PRAGMA raptorq_repair_symbols`
    /// - `PRAGMA raptorq_repair_symbols = N` (N in [0, 255])
    ///
    /// Unknown pragmas return [`PragmaOutput::Unsupported`].
    pub fn apply(mgr: &mut TransactionManager, stmt: &PragmaStatement) -> Result<PragmaOutput> {
        apply_with_sidecar(mgr, stmt, None)
    }

    /// Apply a PRAGMA statement with optional `.wal-fec` sidecar persistence.
    pub fn apply_with_sidecar(
        mgr: &mut TransactionManager,
        stmt: &PragmaStatement,
        wal_fec_sidecar_path: Option<&Path>,
    ) -> Result<PragmaOutput> {
        if is_fsqlite_serializable(&stmt.name) {
            return apply_serializable(mgr, stmt);
        }
        if is_raptorq_repair_symbols(&stmt.name) {
            return apply_raptorq_repair_symbols(mgr, stmt, wal_fec_sidecar_path);
        }
        Ok(PragmaOutput::Unsupported)
    }

    /// Apply a PRAGMA to connection-level settings.
    ///
    /// Handles common connection-scoped PRAGMAs used by the harness and
    /// compatibility paths. Returns `Unsupported` for pragmas not handled at
    /// this layer, allowing the caller to chain with [`apply`].
    pub fn apply_connection_pragma(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        let name = &stmt.name.name;
        if is_fsqlite_serializable(&stmt.name) {
            return apply_serializable_connection(state, stmt);
        }
        if is_fsqlite_differential_views(&stmt.name) {
            return apply_differential_views_connection(state, stmt);
        }
        if is_raptorq_repair_symbols(&stmt.name) {
            return apply_raptorq_repair_symbols_connection(state, stmt);
        }
        if name.eq_ignore_ascii_case("journal_mode") {
            return apply_journal_mode(state, stmt);
        }
        if name.eq_ignore_ascii_case("synchronous") {
            return apply_synchronous(state, stmt);
        }
        if name.eq_ignore_ascii_case("cache_size") {
            return Ok(apply_cache_size(state, stmt));
        }
        if name.eq_ignore_ascii_case("page_size") {
            return apply_page_size(state, stmt);
        }
        if name.eq_ignore_ascii_case("cache_spill") {
            return Ok(apply_cache_spill(state, stmt));
        }
        if name.eq_ignore_ascii_case("busy_timeout") {
            return apply_busy_timeout(state, stmt);
        }
        if name.eq_ignore_ascii_case("temp_store") {
            return apply_temp_store(state, stmt);
        }
        if name.eq_ignore_ascii_case("mmap_size") {
            return apply_mmap_size(state, stmt);
        }
        if name.eq_ignore_ascii_case("auto_vacuum") {
            return apply_auto_vacuum(state, stmt);
        }
        if name.eq_ignore_ascii_case("wal_autocheckpoint") {
            return apply_wal_autocheckpoint(state, stmt);
        }
        if name.eq_ignore_ascii_case("journal_size_limit") {
            return apply_journal_size_limit(state, stmt);
        }
        if name.eq_ignore_ascii_case("user_version") {
            return apply_user_version(state, stmt);
        }
        if name.eq_ignore_ascii_case("application_id") {
            return apply_application_id(state, stmt);
        }
        if name.eq_ignore_ascii_case("default_cache_size") {
            return Ok(apply_default_cache_size(state, stmt));
        }
        if name.eq_ignore_ascii_case("foreign_keys") {
            return apply_foreign_keys(state, stmt);
        }
        if name.eq_ignore_ascii_case("recursive_triggers") {
            return apply_recursive_triggers(state, stmt);
        }
        if name.eq_ignore_ascii_case("query_only") {
            return apply_query_only(state, stmt);
        }
        if name.eq_ignore_ascii_case("writable_schema") {
            return apply_writable_schema(state, stmt);
        }
        if name.eq_ignore_ascii_case("case_sensitive_like") {
            return apply_case_sensitive_like(state, stmt);
        }
        if name.eq_ignore_ascii_case("trusted_schema") {
            return apply_bool_toggle(&mut state.trusted_schema, stmt);
        }
        if name.eq_ignore_ascii_case("read_uncommitted") {
            return apply_bool_toggle(&mut state.read_uncommitted, stmt);
        }
        if name.eq_ignore_ascii_case("cell_size_check") {
            return apply_bool_toggle(&mut state.cell_size_check, stmt);
        }
        if name.eq_ignore_ascii_case("checkpoint_fullfsync") {
            return apply_bool_toggle(&mut state.checkpoint_fullfsync, stmt);
        }
        if name.eq_ignore_ascii_case("automatic_index") {
            return apply_bool_toggle(&mut state.automatic_index, stmt);
        }
        if name.eq_ignore_ascii_case("reverse_unordered_selects") {
            return apply_bool_toggle(&mut state.reverse_unordered_selects, stmt);
        }
        if name.eq_ignore_ascii_case("ignore_check_constraints") {
            return Ok(apply_sqlite_flag_bool(
                &mut state.ignore_check_constraints,
                stmt,
            ));
        }
        if name.eq_ignore_ascii_case("analysis_limit") {
            return Ok(apply_analysis_limit(state, stmt));
        }
        if name.eq_ignore_ascii_case("count_changes") {
            return Ok(apply_sqlite_flag_bool(&mut state.count_changes, stmt));
        }
        if name.eq_ignore_ascii_case("empty_result_callbacks") {
            return Ok(apply_sqlite_flag_bool(
                &mut state.empty_result_callbacks,
                stmt,
            ));
        }
        if name.eq_ignore_ascii_case("full_column_names") {
            return Ok(apply_sqlite_flag_bool(&mut state.full_column_names, stmt));
        }
        if name.eq_ignore_ascii_case("short_column_names") {
            return Ok(apply_sqlite_flag_bool(&mut state.short_column_names, stmt));
        }
        if name.eq_ignore_ascii_case("fullfsync") {
            return Ok(apply_sqlite_flag_bool(&mut state.fullfsync, stmt));
        }
        if name.eq_ignore_ascii_case("legacy_alter_table") {
            return Ok(apply_sqlite_flag_bool(&mut state.legacy_alter_table, stmt));
        }
        if name.eq_ignore_ascii_case("soft_heap_limit") {
            return Ok(apply_soft_heap_limit(stmt));
        }
        if name.eq_ignore_ascii_case("hard_heap_limit") {
            return Ok(apply_hard_heap_limit(stmt));
        }
        if name.eq_ignore_ascii_case("locking_mode") {
            return apply_locking_mode(state, stmt);
        }
        if name.eq_ignore_ascii_case("secure_delete") {
            return Ok(apply_secure_delete(state, stmt));
        }
        if name.eq_ignore_ascii_case("threads") {
            return apply_threads(state, stmt);
        }
        if is_fsqlite_mvcc_max_chain_length(&stmt.name) {
            return apply_mvcc_max_chain_length(state, stmt);
        }
        if is_fsqlite_mvcc_writer_lease_secs(&stmt.name) {
            return apply_mvcc_writer_lease_secs(state, stmt);
        }
        Ok(PragmaOutput::Unsupported)
    }

    fn apply_serializable_connection(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Bool(state.serializable)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.serializable = enabled;
                Ok(PragmaOutput::Bool(enabled))
            }
        }
    }

    /// Generic boolean-toggle PRAGMA: a bare query echoes the current value and an
    /// assignment stores and echoes the new value, matching C SQLite's integer
    /// 0/1 readback. Used for the set/readback-only pragmas trusted_schema,
    /// read_uncommitted, cell_size_check, checkpoint_fullfsync, and
    /// automatic_index. (GH #282, #278, #262, #281, #283)
    fn apply_bool_toggle(flag: &mut bool, stmt: &PragmaStatement) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Bool(*flag)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                *flag = enabled;
                Ok(PragmaOutput::Bool(enabled))
            }
        }
    }

    /// Stock SQLite `PragTyp_FLAG` boolean toggle (`sqlite3GetBoolean(z, 0)`):
    /// bare queries return the current 0/1 flag; assignments evaluate `expr`
    /// with SQLite's permissive flag-pragma rules (leading ASCII digits ->
    /// `atoi != 0`; `"on"`/`"yes"`/`"true"` -> `true`; anything else -> `false`)
    /// without raising an error on non-boolean tokens.
    fn apply_sqlite_flag_bool(flag: &mut bool, stmt: &PragmaStatement) -> PragmaOutput {
        match &stmt.value {
            None => PragmaOutput::Bool(*flag),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_sqlite_flag_bool(expr);
                *flag = enabled;
                PragmaOutput::Bool(enabled)
            }
        }
    }

    fn parse_sqlite_flag_bool(expr: &Expr) -> bool {
        fn from_text(s: &str) -> bool {
            let bytes = s.as_bytes();
            if let Some(&first) = bytes.first()
                && first.is_ascii_digit()
            {
                let digits_end = bytes
                    .iter()
                    .position(|b| !b.is_ascii_digit())
                    .unwrap_or(bytes.len());
                return s[..digits_end].parse::<i64>().map_or_else(
                    |_| bytes[..digits_end].iter().any(|&b| b != b'0'),
                    |n| n != 0,
                );
            }
            s.eq_ignore_ascii_case("on")
                || s.eq_ignore_ascii_case("yes")
                || s.eq_ignore_ascii_case("true")
        }

        match expr {
            Expr::Literal(Literal::Integer(n), _) => *n > 0,
            Expr::Literal(Literal::True, _) => true,
            Expr::Literal(Literal::String(s), _) => from_text(s),
            Expr::Column(col, _) => from_text(&col.column),
            _ => false,
        }
    }

    /// Parse a decimal or hexadecimal signed 64-bit integer string matching
    /// stock SQLite's `sqlite3DecOrHexToI64` for `PRAGMA analysis_limit`.
    fn parse_sqlite_dec_or_hex_str(raw: &str) -> Option<i64> {
        let s = raw.trim();
        if s.is_empty() {
            return None;
        }
        if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
            if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                return None;
            }
            #[allow(clippy::cast_possible_wrap)]
            return u64::from_str_radix(hex, 16).ok().map(|v| v as i64);
        }
        if let Some(rest) = s.strip_prefix('-') {
            if let Some(hex) = rest.strip_prefix("0x").or_else(|| rest.strip_prefix("0X")) {
                if hex.is_empty() || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return None;
                }
                #[allow(clippy::cast_possible_wrap)]
                let mag = u64::from_str_radix(hex, 16).ok()? as i64;
                return Some(mag.wrapping_neg());
            }
            if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            return s.parse::<i64>().ok();
        }
        let digits = s.strip_prefix('+').unwrap_or(s);
        if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        digits.parse::<i64>().ok()
    }

    fn parse_sqlite_dec_or_hex_i64(expr: &Expr) -> Option<i64> {
        match expr {
            Expr::Literal(Literal::Integer(n), _) => Some(*n),
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr,
                ..
            } => parse_sqlite_dec_or_hex_i64(expr).and_then(i64::checked_neg),
            Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr,
                ..
            } => parse_sqlite_dec_or_hex_i64(expr),
            Expr::Literal(Literal::String(s), _) => parse_sqlite_dec_or_hex_str(s),
            Expr::Column(col, _) if col.table.is_none() => {
                parse_sqlite_dec_or_hex_str(&col.column)
            }
            _ => None,
        }
    }

    /// `PRAGMA analysis_limit [= N]` (bd-e8ynp). Both bare queries and
    /// assignments emit one integer row with the effective value. Negative or
    /// non-integer arguments leave the limit unchanged; non-negative 64-bit
    /// integers are masked to 31 bits (`n & 0x7fff_ffff`), matching SQLite
    /// 3.54.1's `PragTyp_ANALYSIS_LIMIT`.
    fn apply_analysis_limit(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> PragmaOutput {
        if let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &stmt.value
            && let Some(n) = parse_sqlite_dec_or_hex_i64(expr)
            && n >= 0
        {
            #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
            {
                state.analysis_limit = (n as u64 & 0x7fff_ffff) as u32;
            }
        }
        PragmaOutput::Int(i64::from(state.analysis_limit))
    }

    /// `PRAGMA soft_heap_limit [= N]`. Process-global, mirroring C SQLite's
    /// `sqlite3_soft_heap_limit64` (GH #280). Both the bare query and an
    /// assignment emit exactly one integer row = the value *after* any mutation.
    /// Assignment rules (matches pragma.c + malloc.c): `N < 0` is a no-op; a
    /// non-numeric argument is a no-op readback; otherwise the new soft limit is
    /// `N`, except that when a hard limit is in force (`hard > 0`) an `N` that
    /// exceeds it or equals `0` is clamped down to `hard`.
    fn apply_soft_heap_limit(stmt: &PragmaStatement) -> PragmaOutput {
        if let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &stmt.value
            && let Ok(n) = parse_integer_expr(expr)
            && n >= 0
        {
            let hard = HARD_HEAP_LIMIT.load(Ordering::Relaxed);
            let effective = if hard > 0 && (n > hard || n == 0) {
                hard
            } else {
                n
            };
            SOFT_HEAP_LIMIT.store(effective, Ordering::Relaxed);
        }
        PragmaOutput::Int(SOFT_HEAP_LIMIT.load(Ordering::Relaxed))
    }

    /// `PRAGMA hard_heap_limit [= N]`. Process-global, mirroring C SQLite's
    /// `sqlite3_hard_heap_limit64` (GH #280). Both forms emit one integer row =
    /// the value *after* any mutation. From SQL the hard limit can only be
    /// *lowered*: pragma.c invokes the setter only when `N > 0 && (prior == 0 ||
    /// prior > N)`, so a non-positive `N` (including `0`) and any attempt to raise
    /// it are no-ops. Lowering the hard limit retroactively lowers the soft limit
    /// when `N < soft` or `soft == 0`. A non-numeric argument is a no-op readback.
    fn apply_hard_heap_limit(stmt: &PragmaStatement) -> PragmaOutput {
        if let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &stmt.value
            && let Ok(n) = parse_integer_expr(expr)
        {
            let prior = HARD_HEAP_LIMIT.load(Ordering::Relaxed);
            if n > 0 && (prior == 0 || prior > n) {
                HARD_HEAP_LIMIT.store(n, Ordering::Relaxed);
                let soft = SOFT_HEAP_LIMIT.load(Ordering::Relaxed);
                if n < soft || soft == 0 {
                    SOFT_HEAP_LIMIT.store(n, Ordering::Relaxed);
                }
            }
        }
        PragmaOutput::Int(HARD_HEAP_LIMIT.load(Ordering::Relaxed))
    }

    /// Current process-global soft heap limit in bytes (`0` = unlimited).
    #[must_use]
    pub fn soft_heap_limit() -> i64 {
        SOFT_HEAP_LIMIT.load(Ordering::Relaxed)
    }

    /// Current process-global hard heap limit in bytes (`0` = unlimited).
    #[must_use]
    pub fn hard_heap_limit() -> i64 {
        HARD_HEAP_LIMIT.load(Ordering::Relaxed)
    }

    /// Compute the active temporary-storage spill budget in bytes from
    /// connection pragmas (`temp.cache_size`, `cache_size`, `page_size`) and
    /// process-global heap limits (`soft_heap_limit`, `hard_heap_limit`).
    ///
    /// Rules (mirroring SQLite's cache-size byte algebra):
    /// 1. When `temp_cache_size != 0`, it governs the base temporary budget
    ///    (`N > 0` => `N * page_size` bytes; `N < 0` => `|N| * 1024` bytes).
    /// 2. Otherwise `cache_size` governs the base budget using the same rule
    ///    (with `0` clamped to 1 page).
    /// 3. Positive `soft_heap_limit` and `hard_heap_limit` clamp the budget down
    ///    so spills begin before heap ceilings are crossed.
    #[must_use]
    pub fn effective_temp_budget_bytes(
        temp_cache_size: i64,
        cache_size: i64,
        page_size: u32,
    ) -> usize {
        let page_bytes = u64::from(page_size.max(512));
        let active_setting = if temp_cache_size != 0 {
            temp_cache_size
        } else {
            cache_size
        };
        let mut budget_u64 = match active_setting.cmp(&0) {
            std::cmp::Ordering::Less => active_setting.unsigned_abs().saturating_mul(1024),
            std::cmp::Ordering::Greater => active_setting.unsigned_abs().saturating_mul(page_bytes),
            std::cmp::Ordering::Equal => page_bytes,
        };
        let soft = soft_heap_limit();
        if soft > 0 {
            budget_u64 = budget_u64.min(soft.unsigned_abs());
        }
        let hard = hard_heap_limit();
        if hard > 0 {
            budget_u64 = budget_u64.min(hard.unsigned_abs());
        }
        usize::try_from(budget_u64.max(1)).unwrap_or(usize::MAX)
    }

    /// Test-only: reset the process-global heap limits to `0/0` so unit tests that
    /// exercise the lower-only hard-limit semantics can replay C SQLite's
    /// fresh-process oracle scenarios from a known state (the hard limit cannot be
    /// cleared to `0` from SQL, so there is no PRAGMA-only reset).
    #[cfg(test)]
    pub(crate) fn reset_heap_limits_for_test() {
        SOFT_HEAP_LIMIT.store(0, Ordering::Relaxed);
        HARD_HEAP_LIMIT.store(0, Ordering::Relaxed);
    }

    /// `PRAGMA locking_mode [= NORMAL|EXCLUSIVE]`. A bare query echoes the current
    /// mode; an assignment accepts NORMAL/EXCLUSIVE case-insensitively and echoes
    /// the lowercased mode. Any other value is ignored and the current mode is
    /// echoed unchanged, matching C SQLite. (GH #273)
    fn apply_locking_mode(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Text(state.locking_mode.clone())),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let requested = parse_text_expr(expr)?.to_ascii_lowercase();
                if requested == "normal" || requested == "exclusive" {
                    state.locking_mode = requested;
                }
                Ok(PragmaOutput::Text(state.locking_mode.clone()))
            }
        }
    }

    /// `PRAGMA secure_delete [= OFF|ON|FAST|0|1]`. Tri-state: 0 = OFF, 1 = ON,
    /// 2 = FAST. C SQLite reports the integer on readback and echoes the new value
    /// on assignment. Only the FAST keyword selects mode 2; other arguments use
    /// SQLite's boolean PRAGMA conversion. The connection applies the policy to
    /// the pager and propagates unqualified assignments to attached databases.
    fn apply_secure_delete(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> PragmaOutput {
        let is_temp = stmt
            .name
            .schema
            .as_deref()
            .is_some_and(|schema| schema.eq_ignore_ascii_case("temp"));
        if is_temp {
            state.temp_secure_delete.get_or_insert(0);
        }
        match &stmt.value {
            None => PragmaOutput::Int(if is_temp {
                state.temp_secure_delete.unwrap_or(0)
            } else {
                state.secure_delete
            }),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let value = parse_secure_delete_value(expr);
                if is_temp {
                    state.temp_secure_delete = Some(value);
                } else {
                    state.secure_delete = value;
                    if stmt.name.schema.is_none() && state.temp_secure_delete.is_some() {
                        state.temp_secure_delete = Some(value);
                    }
                }
                PragmaOutput::Int(value)
            }
        }
    }

    fn parse_secure_delete_value(expr: &Expr) -> i64 {
        let text = match expr {
            Expr::Literal(Literal::True, _) => return 1,
            Expr::Literal(Literal::False, _) => return 0,
            _ => cache_pragma_argument_text(expr),
        };
        if text.eq_ignore_ascii_case("fast") {
            return 2;
        }
        i64::from(
            text.eq_ignore_ascii_case("on")
                || text.eq_ignore_ascii_case("yes")
                || text.eq_ignore_ascii_case("true")
                || (text.as_bytes().first().is_some_and(u8::is_ascii_digit)
                    && parse_cache_pragma_int32(expr) != 0),
        )
    }

    /// `PRAGMA threads [= N]`. A bare query reports the current limit; an
    /// assignment with a non-negative N clamps to the stock maximum (8), stores
    /// it, increments `threads_set_count` so `Connection` binds live auxiliary
    /// execution, and echoes the effective value. A negative argument leaves
    /// the limit unchanged and just reports it, matching C SQLite.
    /// (GH #279, bd-dwjnq.7)
    fn apply_threads(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        /// Stock `SQLITE_MAX_WORKER_THREADS`.
        const MAX_WORKER_THREADS: i64 = 8;
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.threads)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let n = parse_integer_expr(expr)?;
                if n >= 0 {
                    state.threads = n.min(MAX_WORKER_THREADS);
                    state.threads_set_count = state.threads_set_count.saturating_add(1);
                }
                Ok(PragmaOutput::Int(state.threads))
            }
        }
    }

    /// `PRAGMA case_sensitive_like = ON|OFF`. SQLite treats this as write-only,
    /// but mirroring the other boolean toggles we also echo the current value on
    /// the no-argument query form. When ON, LIKE becomes byte-exact; the actual
    /// matching behavior is honored by the LIKE evaluation paths that read this
    /// flag (via the connection's pragma state).
    fn apply_case_sensitive_like(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Bool(state.case_sensitive_like)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.case_sensitive_like = enabled;
                Ok(PragmaOutput::Bool(enabled))
            }
        }
    }

    fn apply_raptorq_repair_symbols_connection(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.raptorq_repair_symbols))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let value = parse_integer_expr(expr)?;
                if !(0..=i64::from(MAX_RAPTORQ_REPAIR_SYMBOLS)).contains(&value) {
                    return Err(FrankenError::OutOfRange {
                        what: "raptorq_repair_symbols".to_owned(),
                        value: value.to_string(),
                    });
                }
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                {
                    state.raptorq_repair_symbols = value as u8;
                }
                Ok(PragmaOutput::Int(i64::from(state.raptorq_repair_symbols)))
            }
        }
    }

    fn apply_differential_views_connection(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Bool(state.differential_views.is_enabled())),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.differential_views = DifferentialViewsSetting::from_enabled(enabled);
                Ok(PragmaOutput::Bool(enabled))
            }
        }
    }

    fn apply_journal_mode(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Text(state.journal_mode.clone())),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let mode = parse_text_expr(expr)?;
                let lower = mode.to_ascii_lowercase();
                match lower.as_str() {
                    "delete" | "truncate" | "persist" | "memory" | "wal" | "off" => {
                        state.journal_mode.clone_from(&lower);
                        Ok(PragmaOutput::Text(lower))
                    }
                    _ => Err(FrankenError::TypeMismatch {
                        expected: "delete|truncate|persist|memory|wal|off".to_owned(),
                        actual: mode,
                    }),
                }
            }
        }
    }

    fn apply_synchronous(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Text(state.synchronous.clone())),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_synchronous_value(expr)?;
                state.synchronous.clone_from(&val);
                Ok(PragmaOutput::Text(val))
            }
        }
    }

    fn parse_synchronous_value(expr: &Expr) -> Result<String> {
        // Accept both text names and integer codes (0=OFF, 1=NORMAL, 2=FULL, 3=EXTRA).
        if let Expr::Literal(Literal::Integer(n), _) = expr {
            match n {
                0 => Ok("OFF".to_owned()),
                1 => Ok("NORMAL".to_owned()),
                2 => Ok("FULL".to_owned()),
                3 => Ok("EXTRA".to_owned()),
                _ => Err(FrankenError::OutOfRange {
                    what: "synchronous".to_owned(),
                    value: n.to_string(),
                }),
            }
        } else {
            let text = parse_text_expr(expr)?;
            let upper = text.to_ascii_uppercase();
            match upper.as_str() {
                "OFF" | "NORMAL" | "FULL" | "EXTRA" => Ok(upper),
                _ => Err(FrankenError::TypeMismatch {
                    expected: "OFF|NORMAL|FULL|EXTRA|0|1|2|3".to_owned(),
                    actual: text,
                }),
            }
        }
    }

    fn apply_cache_size(state: &mut ConnectionPragmaState, stmt: &PragmaStatement) -> PragmaOutput {
        let cache_size = if stmt
            .name
            .schema
            .as_deref()
            .is_some_and(|schema| schema.eq_ignore_ascii_case("temp"))
        {
            &mut state.temp_cache_size
        } else {
            &mut state.cache_size
        };
        match &stmt.value {
            None => PragmaOutput::Int(*cache_size),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = i64::from(parse_cache_pragma_int32(expr));
                *cache_size = val;
                PragmaOutput::Int(val)
            }
        }
    }

    /// Cache PRAGMAs use SQLite's integer-prefix conversion, including zero
    /// for overflow/non-numeric input. Source parsing retains numeric lexemes
    /// as strings; an AST constructed directly has only its numeric value.
    fn cache_pragma_argument_text(expr: &Expr) -> String {
        match expr {
            Expr::Literal(Literal::String(value), _) => value.clone(),
            Expr::Literal(Literal::Integer(value), _) => value.to_string(),
            Expr::Literal(Literal::Float(value), _) => value.to_string(),
            Expr::Column(column, _) => column.column.to_string(),
            Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr,
                ..
            } => cache_pragma_argument_text(expr),
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr,
                ..
            } => {
                format!("-{}", cache_pragma_argument_text(expr))
            }
            _ => String::new(),
        }
    }

    fn parse_cache_pragma_int32(expr: &Expr) -> i32 {
        let text = cache_pragma_argument_text(expr);
        // A sign selects decimal parsing even when followed by "0x". Do not
        // trim leading whitespace; trailing non-digits terminate the prefix.
        let (negative, digits, radix) = if let Some(digits) = text.strip_prefix('-') {
            (true, digits, 10_i64)
        } else if let Some(digits) = text.strip_prefix('+') {
            (false, digits, 10)
        } else if let Some(digits) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
            (false, digits, 16)
        } else {
            (false, text.as_str(), 10)
        };
        let limit = i64::from(i32::MAX) + i64::from(negative);
        let mut value = 0_i64;
        for byte in digits.bytes() {
            let digit = match byte {
                b'0'..=b'9' => i64::from(byte - b'0'),
                b'a'..=b'f' if radix == 16 => i64::from(byte - b'a') + 10,
                b'A'..=b'F' if radix == 16 => i64::from(byte - b'A') + 10,
                _ => break,
            };
            // value <= 2^31 before multiplication, so this cannot overflow i64.
            value = value * radix + digit;
            if value > limit {
                return 0;
            }
        }
        i32::try_from(if negative { -value } else { value }).unwrap_or(0)
    }

    fn apply_page_size(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.page_size))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_integer_expr(expr)?;
                if !(512..=65536).contains(&val) || !is_power_of_two(val) {
                    return Err(FrankenError::OutOfRange {
                        what: "page_size".to_owned(),
                        value: val.to_string(),
                    });
                }
                #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
                {
                    state.page_size = val as u32;
                }
                Ok(PragmaOutput::Int(val))
            }
        }
    }

    /// Per-page cache metadata overhead in 64-bit SQLite 3.54.1.
    ///
    /// Equals `ROUND8(sizeof(MemPage))` and is added to `page_size` by
    /// `numberOfCachePages()` and `sqlite3PcacheSetSpillsize()` when converting
    /// negative KiB budgets into page counts (`(-1024 * N) / (page_size +
    /// szExtra)`). At default `cache_size = -2000` and `page_size = 4096`, this
    /// yields `483` pages (bd-8zi1b).
    pub const SQLITE_PCACHE_EXTRA_BYTES: i64 = 136;

    /// Upper clamp matching SQLite's `numberOfCachePages()` (`1_000_000_000`).
    const SQLITE_PCACHE_MAX_PAGES: i64 = 1_000_000_000;

    /// Convert a cache-size suggestion into a resident-page target.
    ///
    /// Following SQLite's `numberOfCachePages()` (`pcache.c`), a non-negative
    /// value is a literal page count and a negative value is a `-cache_size`
    /// KiB budget divided by `page_size + SQLITE_PCACHE_EXTRA_BYTES`, clamped
    /// to `1_000_000_000` (GH #275 / bd-uaxab / bd-8zi1b).
    #[must_use]
    pub fn cache_pages_from_size(cache_size: i64, page_size: u32) -> i64 {
        if cache_size >= 0 {
            cache_size
        } else {
            let page_bytes = i64::from(page_size).max(1) + SQLITE_PCACHE_EXTRA_BYTES;
            (cache_size.saturating_mul(-1024) / page_bytes).min(SQLITE_PCACHE_MAX_PAGES)
        }
    }

    /// `PRAGMA cache_spill [= N|ON|OFF]`. Per-connection (GH #275 / bd-uaxab / bd-8zi1b).
    /// A bare query emits one integer row: `0` when spilling is disabled, else
    /// `max(cache_pages, szSpill)`. An assignment emits NO rows (suppressed by
    /// the `has_value` gate in `pragma_result_columns`) and does two independent
    /// things, mirroring pragma.c: (1) `sqlite3GetInt32` sets the spill threshold
    /// — `n > 0` stores `n` pages, `n < 0` stores the `-n`-KiB budget converted to
    /// pages via `(-1024 * n) / (page_size + SQLITE_PCACHE_EXTRA_BYTES)`,
    /// `n == 0` leaves it unchanged; (2) `sqlite3GetBoolean` sets the enabled
    /// flag, defaulting to `n != 0` when the argument is not a recognized
    /// boolean (so `= ON`/`= OFF` toggle without touching the threshold, while a
    /// bare number sets the threshold and enables spilling).
    fn apply_cache_spill(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> PragmaOutput {
        if let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &stmt.value {
            let n = parse_integer_expr(expr).unwrap_or(0);
            if n > 0 {
                state.cache_spill_pages = n;
            } else if n < 0 {
                let page_bytes = i64::from(state.page_size).max(1) + SQLITE_PCACHE_EXTRA_BYTES;
                state.cache_spill_pages =
                    (n.saturating_mul(-1024) / page_bytes).min(i64::from(i32::MAX));
            }
            state.cache_spill_enabled = parse_bool(expr).unwrap_or(n != 0);
        }
        let value = if state.cache_spill_enabled {
            cache_pages_from_size(state.cache_size, state.page_size).max(state.cache_spill_pages)
        } else {
            0
        };
        PragmaOutput::Int(value)
    }

    fn apply_busy_timeout(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.busy_timeout_ms)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_integer_expr(expr)?;
                state.busy_timeout_ms = val.max(0);
                Ok(PragmaOutput::Int(state.busy_timeout_ms))
            }
        }
    }

    fn apply_temp_store(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.temp_store)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_temp_store_value(expr)?;
                state.temp_store = val;
                Ok(PragmaOutput::Int(val))
            }
        }
    }

    fn apply_mmap_size(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        const MAX_MMAP_SIZE_I64: i64 = 0x7fff_0000;
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.mmap_size)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_integer_expr(expr)?;
                state.mmap_size = val.clamp(0, MAX_MMAP_SIZE_I64);
                Ok(PragmaOutput::Int(state.mmap_size))
            }
        }
    }

    fn apply_auto_vacuum(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.auto_vacuum)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_auto_vacuum_value(expr)?;
                state.auto_vacuum = val;
                Ok(PragmaOutput::Int(val))
            }
        }
    }

    fn apply_wal_autocheckpoint(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.wal_autocheckpoint)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_integer_expr(expr)?;
                state.wal_autocheckpoint = val.max(0);
                Ok(PragmaOutput::Int(state.wal_autocheckpoint))
            }
        }
    }

    fn apply_journal_size_limit(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.journal_size_limit)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let val = parse_integer_expr(expr)?;
                // Unlike page-count limits, a NEGATIVE journal_size_limit is
                // meaningful (SQLite: "no limit"), so store the value as-is
                // rather than clamping to 0. The pragma reports the new limit.
                state.journal_size_limit = val;
                Ok(PragmaOutput::Int(state.journal_size_limit))
            }
        }
    }

    fn apply_user_version(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.user_version)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                // Stock stores user_version as a signed 32-bit header field via
                // sqlite3GetInt32: a value outside the i32 range becomes 0
                // (GH #264). In-range values (incl. negatives) round-trip.
                let val = i64::from(i32::try_from(parse_integer_expr(expr)?).unwrap_or(0));
                state.user_version = val;
                Ok(PragmaOutput::Int(val))
            }
        }
    }

    fn apply_application_id(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.application_id)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                // Signed 32-bit header field, same sqlite3GetInt32 rule as
                // user_version: out-of-i32-range assignments store 0 (GH #264).
                let val = i64::from(i32::try_from(parse_integer_expr(expr)?).unwrap_or(0));
                state.application_id = val;
                Ok(PragmaOutput::Int(val))
            }
        }
    }

    /// `PRAGMA default_cache_size [= N]` — the persistent, header-backed cache
    /// size (header bytes 48..52). Stock stores `abs(N)` as a page count (legacy
    /// `sqlite3AbsInt32`); `0` means "unset", for which a bare query reports the
    /// compiled default `-2000`. Assigning also updates the connection's runtime
    /// `cache_size`, matching stock. The header write itself is performed by the
    /// caller (`Connection::update_database_header_metadata`), which reads the
    /// value stashed here.
    fn apply_default_cache_size(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> PragmaOutput {
        let (default_cache_size, cache_size) = if stmt
            .name
            .schema
            .as_deref()
            .is_some_and(|schema| schema.eq_ignore_ascii_case("temp"))
        {
            (
                &mut state.temp_default_cache_size,
                &mut state.temp_cache_size,
            )
        } else {
            (&mut state.default_cache_size, &mut state.cache_size)
        };
        // Header 0 ("unset") is reported to the caller as the compiled default.
        let report = |stored: i64| {
            if stored == 0 {
                -2000
            } else {
                stored.saturating_abs()
            }
        };
        match &stmt.value {
            None => PragmaOutput::Int(report(*default_cache_size)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let stored = i64::from(parse_cache_pragma_int32(expr).saturating_abs());
                *default_cache_size = stored;
                *cache_size = stored;
                PragmaOutput::Int(report(stored))
            }
        }
    }

    fn apply_foreign_keys(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.foreign_keys))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.foreign_keys = enabled;
                Ok(PragmaOutput::Int(i64::from(enabled)))
            }
        }
    }

    fn apply_recursive_triggers(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.recursive_triggers))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.recursive_triggers = enabled;
                Ok(PragmaOutput::Int(i64::from(enabled)))
            }
        }
    }

    fn apply_query_only(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.query_only))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                state.query_only = enabled;
                Ok(PragmaOutput::Int(i64::from(enabled)))
            }
        }
    }

    fn apply_writable_schema(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(i64::from(state.writable_schema))),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                // The connection reloads its parsed catalog after the toggle
                // is cleared, using the current transaction's view.
                if is_writable_schema_reset(stmt) {
                    state.writable_schema = false;
                    return Ok(PragmaOutput::Int(0));
                }
                let enabled = parse_bool(expr)?;
                state.writable_schema = enabled;
                Ok(PragmaOutput::Int(i64::from(enabled)))
            }
        }
    }

    /// Whether this pragma requests a reparse of the live schema catalog.
    #[must_use]
    pub fn is_writable_schema_reset(stmt: &PragmaStatement) -> bool {
        let Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) = &stmt.value else {
            return false;
        };
        stmt.name.name.eq_ignore_ascii_case("writable_schema") && match expr {
            Expr::Column(col, _) => col.column.eq_ignore_ascii_case("reset"),
            Expr::Literal(Literal::String(s), _) => s.eq_ignore_ascii_case("reset"),
            _ => false,
        }
    }

    fn parse_temp_store_value(expr: &Expr) -> Result<i64> {
        if let Expr::Literal(Literal::Integer(n), _) = expr {
            return match *n {
                0..=2 => Ok(*n),
                _ => Err(FrankenError::OutOfRange {
                    what: "temp_store".to_owned(),
                    value: n.to_string(),
                }),
            };
        }

        let text = parse_text_expr(expr)?;
        match text.to_ascii_lowercase().as_str() {
            "default" => Ok(0),
            "file" => Ok(1),
            "memory" => Ok(2),
            _ => Err(FrankenError::TypeMismatch {
                expected: "DEFAULT|FILE|MEMORY|0|1|2".to_owned(),
                actual: text,
            }),
        }
    }

    fn parse_auto_vacuum_value(expr: &Expr) -> Result<i64> {
        if let Expr::Literal(Literal::Integer(n), _) = expr {
            return match *n {
                0..=2 => Ok(*n),
                _ => Err(FrankenError::OutOfRange {
                    what: "auto_vacuum".to_owned(),
                    value: n.to_string(),
                }),
            };
        }

        let text = parse_text_expr(expr)?;
        match text.to_ascii_lowercase().as_str() {
            "none" => Ok(0),
            "full" => Ok(1),
            "incremental" => Ok(2),
            _ => Err(FrankenError::TypeMismatch {
                expected: "NONE|FULL|INCREMENTAL|0|1|2".to_owned(),
                actual: text,
            }),
        }
    }

    fn is_power_of_two(n: i64) -> bool {
        n > 0 && (n & (n - 1)) == 0
    }

    /// Extract a text value from a PRAGMA assignment expression.
    fn parse_text_expr(expr: &Expr) -> Result<String> {
        match expr {
            Expr::Literal(Literal::String(s), _) => Ok(s.clone()),
            Expr::Column(col, _) => Ok(col.column.to_string()),
            Expr::Literal(Literal::Integer(n), _) => Ok(n.to_string()),
            other => Err(FrankenError::TypeMismatch {
                expected: "text or identifier".to_owned(),
                actual: format!("{other:?}"),
            }),
        }
    }

    fn apply_serializable(
        mgr: &mut TransactionManager,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Bool(mgr.ssi_enabled())),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let enabled = parse_bool(expr)?;
                mgr.set_ssi_enabled(enabled);
                Ok(PragmaOutput::Bool(mgr.ssi_enabled()))
            }
        }
    }

    fn is_fsqlite_serializable(name: &QualifiedName) -> bool {
        name.schema
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("fsqlite"))
            && name.name.eq_ignore_ascii_case("serializable")
    }

    fn is_fsqlite_differential_views(name: &QualifiedName) -> bool {
        match name.schema.as_deref() {
            Some(schema) => {
                schema.eq_ignore_ascii_case("fsqlite")
                    && name.name.eq_ignore_ascii_case("differential_views")
            }
            None => name.name.eq_ignore_ascii_case("fsqlite_differential_views"),
        }
    }

    fn is_raptorq_repair_symbols(name: &QualifiedName) -> bool {
        let schema_ok = match name.schema.as_deref() {
            None => true,
            Some(schema) => schema.eq_ignore_ascii_case("fsqlite"),
        };
        schema_ok && name.name.eq_ignore_ascii_case("raptorq_repair_symbols")
    }

    fn is_fsqlite_mvcc_max_chain_length(name: &QualifiedName) -> bool {
        name.schema
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("fsqlite"))
            && name.name.eq_ignore_ascii_case("mvcc_max_chain_length")
    }

    fn is_fsqlite_mvcc_writer_lease_secs(name: &QualifiedName) -> bool {
        name.schema
            .as_deref()
            .is_some_and(|s| s.eq_ignore_ascii_case("fsqlite"))
            && name.name.eq_ignore_ascii_case("mvcc_writer_lease_secs")
    }

    fn apply_mvcc_max_chain_length(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.mvcc_max_chain_length as i64)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let value = parse_integer_expr(expr)?;
                if value < 2 {
                    return Err(FrankenError::OutOfRange {
                        what: "fsqlite.mvcc_max_chain_length".into(),
                        value: format!("{value} (minimum 2)"),
                    });
                }
                #[allow(clippy::cast_sign_loss)]
                {
                    state.mvcc_max_chain_length = value as usize;
                }
                // Note: value is stored in pragma_state and will be read by
                // the MVCC layer when creating concurrent execution contexts.
                // The MvccCoordinator's own max_chain_length is set at
                // construction; this PRAGMA value takes effect for new
                // concurrent transactions opened on this connection.
                Ok(PragmaOutput::Int(value))
            }
        }
    }

    fn apply_mvcc_writer_lease_secs(
        state: &mut ConnectionPragmaState,
        stmt: &PragmaStatement,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => Ok(PragmaOutput::Int(state.mvcc_writer_lease_secs as i64)),
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let value = parse_integer_expr(expr)?;
                if value < 1 {
                    return Err(FrankenError::OutOfRange {
                        what: "fsqlite.mvcc_writer_lease_secs".into(),
                        value: format!("{value} (minimum 1)"),
                    });
                }
                #[allow(clippy::cast_sign_loss)]
                {
                    state.mvcc_writer_lease_secs = value as u64;
                }
                // Note: same propagation model as mvcc_max_chain_length above.
                Ok(PragmaOutput::Int(value))
            }
        }
    }

    fn apply_raptorq_repair_symbols(
        mgr: &mut TransactionManager,
        stmt: &PragmaStatement,
        wal_fec_sidecar_path: Option<&Path>,
    ) -> Result<PragmaOutput> {
        match &stmt.value {
            None => {
                if let Some(sidecar) = wal_fec_sidecar_path {
                    let persisted = read_wal_fec_raptorq_repair_symbols(sidecar)?;
                    mgr.set_raptorq_repair_symbols(persisted);
                    debug!(
                        sidecar = %sidecar.display(),
                        raptorq_repair_symbols = persisted,
                        "loaded raptorq_repair_symbols from wal-fec sidecar"
                    );
                }
            }
            Some(PragmaValue::Assign(expr) | PragmaValue::Call(expr)) => {
                let requested = parse_raptorq_repair_symbols(expr)?;
                mgr.set_raptorq_repair_symbols(requested);

                if let Some(sidecar) = wal_fec_sidecar_path {
                    persist_wal_fec_raptorq_repair_symbols(sidecar, requested)?;
                    info!(
                        sidecar = %sidecar.display(),
                        raptorq_repair_symbols = requested,
                        "persisted raptorq_repair_symbols to wal-fec sidecar"
                    );
                }
            }
        }
        Ok(PragmaOutput::Int(i64::from(mgr.raptorq_repair_symbols())))
    }

    fn parse_raptorq_repair_symbols(expr: &Expr) -> Result<u8> {
        let raw = parse_integer_expr(expr)?;
        if raw < 0 {
            warn!(
                value = raw,
                "rejecting negative raptorq_repair_symbols value"
            );
            return Err(FrankenError::OutOfRange {
                what: "raptorq_repair_symbols".to_owned(),
                value: raw.to_string(),
            });
        }

        let max = i64::from(MAX_RAPTORQ_REPAIR_SYMBOLS);
        if raw > max {
            warn!(
                value = raw,
                max = MAX_RAPTORQ_REPAIR_SYMBOLS,
                "rejecting out-of-range raptorq_repair_symbols value"
            );
            return Err(FrankenError::OutOfRange {
                what: "raptorq_repair_symbols".to_owned(),
                value: raw.to_string(),
            });
        }

        u8::try_from(raw).map_err(|_| {
            error!(
                value = raw,
                "failed to convert validated raptorq_repair_symbols to u8"
            );
            FrankenError::OutOfRange {
                what: "raptorq_repair_symbols".to_owned(),
                value: raw.to_string(),
            }
        })
    }

    fn parse_integer_expr(expr: &Expr) -> Result<i64> {
        match expr {
            Expr::Literal(Literal::Integer(n), _) => Ok(*n),
            Expr::UnaryOp {
                op: UnaryOp::Negate,
                expr,
                ..
            } => Ok(-parse_integer_expr(expr)?),
            Expr::UnaryOp {
                op: UnaryOp::Plus,
                expr,
                ..
            } => parse_integer_expr(expr),
            Expr::Column(col, _) => {
                col.column
                    .parse::<i64>()
                    .map_err(|_| FrankenError::TypeMismatch {
                        expected: "integer (0..255)".to_owned(),
                        actual: col.column.to_string(),
                    })
            }
            other => Err(FrankenError::TypeMismatch {
                expected: "integer (0..255)".to_owned(),
                actual: format!("{other:?}"),
            }),
        }
    }

    fn parse_bool(expr: &Expr) -> Result<bool> {
        let (raw, parsed) = match expr {
            Expr::Literal(Literal::Integer(n), _) => (format!("{n}"), parse_int_bool(*n)),
            Expr::Literal(Literal::String(s), _) => (s.clone(), parse_str_bool(s)),
            Expr::Literal(Literal::True, _) => ("TRUE".to_owned(), Some(true)),
            Expr::Literal(Literal::False, _) => ("FALSE".to_owned(), Some(false)),
            Expr::Column(col, _) => (col.column.to_string(), parse_str_bool(&col.column)),
            other => {
                return Err(FrankenError::TypeMismatch {
                    expected: "ON|OFF|TRUE|FALSE|1|0".to_owned(),
                    actual: format!("{other:?}"),
                });
            }
        };

        parsed.ok_or_else(|| FrankenError::TypeMismatch {
            expected: "ON|OFF|TRUE|FALSE|1|0".to_owned(),
            actual: raw,
        })
    }

    fn parse_int_bool(n: i64) -> Option<bool> {
        match n {
            0 => Some(false),
            1 => Some(true),
            _ => None,
        }
    }

    fn parse_str_bool(s: &str) -> Option<bool> {
        if s.eq_ignore_ascii_case("on") || s.eq_ignore_ascii_case("true") {
            Some(true)
        } else if s.eq_ignore_ascii_case("off") || s.eq_ignore_ascii_case("false") {
            Some(false)
        } else if s == "1" {
            Some(true)
        } else if s == "0" {
            Some(false)
        } else {
            None
        }
    }
}

/// Live `PRAGMA temp_store` policy, VFS-backed temporary file abstraction, and
/// observable resource telemetry (bd-dwjnq.5 / bd-dwjnq.6).
pub mod temp_store {
    use std::fmt;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};

    use fsqlite_error::{FrankenError, Result};
    use fsqlite_types::cx::Cx;

    /// Canonical `PRAGMA temp_store` integer values.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    #[repr(i64)]
    pub enum TempStoreMode {
        /// `0` / `DEFAULT`: resolves to compile-time default (`FILE` on native,
        /// `MEMORY` on wasm32).
        #[default]
        Default = 0,
        /// `1` / `FILE`: prefer temporary VFS files when exceeding the byte budget.
        File = 1,
        /// `2` / `MEMORY`: keep all temporary structures strictly in memory.
        Memory = 2,
    }

    impl TempStoreMode {
        #[must_use]
        pub const fn from_pragma_i64(value: i64) -> Self {
            match value {
                1 => Self::File,
                2 => Self::Memory,
                _ => Self::Default,
            }
        }

        #[must_use]
        pub const fn as_pragma_i64(self) -> i64 {
            self as i64
        }
    }

    /// Resolved runtime temporary storage behavior after considering mode and
    /// platform/backend capability.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum EffectiveTempStore {
        /// Spill temporary runs, ephemeral B-trees, and TEMP tables to VFS temp files.
        File,
        /// Keep all temporary data in memory (never create temp files).
        Memory,
    }

    impl EffectiveTempStore {
        /// Resolve effective mode from `PRAGMA temp_store` and whether the
        /// active backend/platform permits real temporary files.
        #[must_use]
        pub const fn resolve(mode: TempStoreMode, backend_supports_file: bool) -> Self {
            match mode {
                TempStoreMode::Memory => Self::Memory,
                TempStoreMode::File => {
                    if backend_supports_file {
                        Self::File
                    } else {
                        Self::Memory
                    }
                }
                TempStoreMode::Default => {
                    #[cfg(target_arch = "wasm32")]
                    {
                        let _ = backend_supports_file;
                        Self::Memory
                    }
                    #[cfg(not(target_arch = "wasm32"))]
                    {
                        if backend_supports_file {
                            Self::File
                        } else {
                            Self::Memory
                        }
                    }
                }
            }
        }
    }

    /// Map an OS/VFS I/O error from a temporary spill file into a canonical
    /// `FrankenError`, preserving `SQLITE_FULL` for disk-full / quota conditions.
    #[must_use]
    pub fn map_io_error_for_temp_store(err: std::io::Error) -> FrankenError {
        if err.kind() == std::io::ErrorKind::StorageFull {
            return FrankenError::DatabaseFull;
        }
        #[cfg(unix)]
        if matches!(err.raw_os_error(), Some(28 | 122)) {
            // ENOSPC (28) / EDQUOT (122) on Linux/POSIX.
            return FrankenError::DatabaseFull;
        }
        #[cfg(windows)]
        if matches!(err.raw_os_error(), Some(39 | 112)) {
            // ERROR_HANDLE_DISK_FULL (39) / ERROR_DISK_FULL (112).
            return FrankenError::DatabaseFull;
        }
        FrankenError::Io(err)
    }

    /// An open, connection-private temporary file handle backed by the VFS.
    ///
    /// Implementations must enforce delete-on-close semantics so dropping or
    /// closing the handle leaves zero residual files on disk.
    pub trait TempFileHandle: Send + Sync {
        /// Write `data` starting at byte `offset`.
        fn write_at(&self, cx: &Cx, offset: u64, data: &[u8]) -> Result<()>;

        /// Read up to `buf.len()` bytes starting at byte `offset`, returning
        /// the number of bytes read (`0` at EOF).
        fn read_at(&self, cx: &Cx, offset: u64, buf: &mut [u8]) -> Result<usize>;

        /// Current file size in bytes.
        fn file_size(&self, cx: &Cx) -> Result<u64>;

        /// Truncate the file to `size` bytes.
        fn truncate(&self, cx: &Cx, size: u64) -> Result<()>;

        /// Close and unlink the temporary file. Idempotent.
        fn close(&self, cx: &Cx) -> Result<()>;
    }

    /// Factory for opening VFS-backed temporary files for sorters, ephemeral
    /// B-trees, and spilled TEMP tables.
    pub trait TempFileBackend: Send + Sync {
        /// Create a new private, delete-on-close temporary file.
        fn create_temp_file(&self, cx: &Cx, purpose: &str) -> Result<Box<dyn TempFileHandle>>;

        /// Whether this backend can create file-backed temporary storage.
        fn supports_file_storage(&self) -> bool {
            true
        }
    }

    /// Snapshot of live temporary-storage execution metrics for a connection.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct TempStoreStatsSnapshot {
        pub configured_mode: i64,
        pub effective_mode_is_file: bool,
        pub budget_bytes: usize,
        pub sorter_memory_bytes_peak: u64,
        pub sorter_spill_runs: u64,
        pub sorter_spill_bytes: u64,
        pub temp_table_spill_events: u64,
        pub temp_table_spill_bytes: u64,
        pub temp_index_spill_events: u64,
        pub temp_index_spill_bytes: u64,
        pub temp_files_opened: u64,
        pub temp_files_closed: u64,
        pub active_temp_files: u64,
        pub memory_only_allocations: u64,
        /// Ephemeral indexes built from a staged arena (bd-w4pr1.13.15).
        pub staged_index_builds: u64,
        /// Staged arenas built early because the next record would have
        /// taken them past the temp budget (bd-w4pr1.13.9).
        pub staged_index_budget_spills: u64,
        /// Ephemeral indexes opened as membership sets (bd-w4pr1.13.15).
        pub membership_sets_opened: u64,
        /// Membership sets moved into their b-tree because a new key would
        /// have taken them past the temp budget (bd-w4pr1.13.9).
        pub membership_set_budget_spills: u64,
        /// The most bytes one staged arena or membership set counted against
        /// its temp budget (bd-w4pr1.13.9).
        pub in_memory_index_bytes_peak: u64,
    }

    /// Atomic live counters shared across a connection's temporary structures.
    #[derive(Debug)]
    pub struct TempStoreStats {
        configured_mode: AtomicI64,
        effective_mode_is_file: AtomicBool,
        budget_bytes: AtomicUsize,
        sorter_memory_bytes_peak: AtomicU64,
        sorter_spill_runs: AtomicU64,
        sorter_spill_bytes: AtomicU64,
        temp_table_spill_events: AtomicU64,
        temp_table_spill_bytes: AtomicU64,
        temp_index_spill_events: AtomicU64,
        temp_index_spill_bytes: AtomicU64,
        temp_files_opened: AtomicU64,
        temp_files_closed: AtomicU64,
        active_temp_files: AtomicU64,
        memory_only_allocations: AtomicU64,
        staged_index_builds: AtomicU64,
        staged_index_budget_spills: AtomicU64,
        membership_sets_opened: AtomicU64,
        membership_set_budget_spills: AtomicU64,
        in_memory_index_bytes_peak: AtomicU64,
    }

    impl Default for TempStoreStats {
        fn default() -> Self {
            Self::new()
        }
    }

    impl TempStoreStats {
        #[must_use]
        pub fn new() -> Self {
            Self {
                configured_mode: AtomicI64::new(TempStoreMode::Default.as_pragma_i64()),
                effective_mode_is_file: AtomicBool::new(!cfg!(target_arch = "wasm32")),
                budget_bytes: AtomicUsize::new(0),
                sorter_memory_bytes_peak: AtomicU64::new(0),
                sorter_spill_runs: AtomicU64::new(0),
                sorter_spill_bytes: AtomicU64::new(0),
                temp_table_spill_events: AtomicU64::new(0),
                temp_table_spill_bytes: AtomicU64::new(0),
                temp_index_spill_events: AtomicU64::new(0),
                temp_index_spill_bytes: AtomicU64::new(0),
                temp_files_opened: AtomicU64::new(0),
                temp_files_closed: AtomicU64::new(0),
                active_temp_files: AtomicU64::new(0),
                memory_only_allocations: AtomicU64::new(0),
                staged_index_builds: AtomicU64::new(0),
                staged_index_budget_spills: AtomicU64::new(0),
                membership_sets_opened: AtomicU64::new(0),
                membership_set_budget_spills: AtomicU64::new(0),
                in_memory_index_bytes_peak: AtomicU64::new(0),
            }
        }

        pub fn update_policy(
            &self,
            mode: TempStoreMode,
            effective: EffectiveTempStore,
            budget_bytes: usize,
        ) {
            self.configured_mode
                .store(mode.as_pragma_i64(), Ordering::Relaxed);
            self.effective_mode_is_file.store(
                matches!(effective, EffectiveTempStore::File),
                Ordering::Relaxed,
            );
            self.budget_bytes.store(budget_bytes, Ordering::Relaxed);
        }

        pub fn record_sorter_memory(&self, bytes: u64) {
            self.sorter_memory_bytes_peak
                .fetch_max(bytes, Ordering::Relaxed);
        }

        pub fn record_sorter_spill(&self, bytes: u64) {
            self.sorter_spill_runs.fetch_add(1, Ordering::Relaxed);
            self.sorter_spill_bytes.fetch_add(bytes, Ordering::Relaxed);
        }

        pub fn record_temp_table_spill(&self, bytes: u64) {
            self.temp_table_spill_events.fetch_add(1, Ordering::Relaxed);
            self.temp_table_spill_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }

        pub fn record_temp_index_spill(&self, bytes: u64) {
            self.temp_index_spill_events.fetch_add(1, Ordering::Relaxed);
            self.temp_index_spill_bytes
                .fetch_add(bytes, Ordering::Relaxed);
        }

        pub fn record_memory_only_allocation(&self) {
            self.memory_only_allocations.fetch_add(1, Ordering::Relaxed);
        }

        pub fn record_staged_index_build(&self) {
            self.staged_index_builds.fetch_add(1, Ordering::Relaxed);
        }

        pub fn record_staged_index_budget_spill(&self) {
            self.staged_index_budget_spills
                .fetch_add(1, Ordering::Relaxed);
        }

        pub fn record_membership_set_opened(&self) {
            self.membership_sets_opened.fetch_add(1, Ordering::Relaxed);
        }

        pub fn record_membership_set_budget_spill(&self) {
            self.membership_set_budget_spills
                .fetch_add(1, Ordering::Relaxed);
        }

        pub fn record_in_memory_index_bytes(&self, bytes: usize) {
            self.in_memory_index_bytes_peak
                .fetch_max(u64::try_from(bytes).unwrap_or(u64::MAX), Ordering::Relaxed);
        }

        fn record_file_opened(&self) {
            self.temp_files_opened.fetch_add(1, Ordering::Relaxed);
            self.active_temp_files.fetch_add(1, Ordering::Relaxed);
        }

        fn record_file_closed(&self) {
            self.temp_files_closed.fetch_add(1, Ordering::Relaxed);
            let _ = self
                .active_temp_files
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(1))
                });
        }

        #[must_use]
        pub fn snapshot(&self) -> TempStoreStatsSnapshot {
            TempStoreStatsSnapshot {
                configured_mode: self.configured_mode.load(Ordering::Relaxed),
                effective_mode_is_file: self.effective_mode_is_file.load(Ordering::Relaxed),
                budget_bytes: self.budget_bytes.load(Ordering::Relaxed),
                sorter_memory_bytes_peak: self.sorter_memory_bytes_peak.load(Ordering::Relaxed),
                sorter_spill_runs: self.sorter_spill_runs.load(Ordering::Relaxed),
                sorter_spill_bytes: self.sorter_spill_bytes.load(Ordering::Relaxed),
                temp_table_spill_events: self.temp_table_spill_events.load(Ordering::Relaxed),
                temp_table_spill_bytes: self.temp_table_spill_bytes.load(Ordering::Relaxed),
                temp_index_spill_events: self.temp_index_spill_events.load(Ordering::Relaxed),
                temp_index_spill_bytes: self.temp_index_spill_bytes.load(Ordering::Relaxed),
                temp_files_opened: self.temp_files_opened.load(Ordering::Relaxed),
                temp_files_closed: self.temp_files_closed.load(Ordering::Relaxed),
                active_temp_files: self.active_temp_files.load(Ordering::Relaxed),
                memory_only_allocations: self.memory_only_allocations.load(Ordering::Relaxed),
                staged_index_builds: self.staged_index_builds.load(Ordering::Relaxed),
                staged_index_budget_spills: self
                    .staged_index_budget_spills
                    .load(Ordering::Relaxed),
                membership_sets_opened: self.membership_sets_opened.load(Ordering::Relaxed),
                membership_set_budget_spills: self
                    .membership_set_budget_spills
                    .load(Ordering::Relaxed),
                in_memory_index_bytes_peak: self
                    .in_memory_index_bytes_peak
                    .load(Ordering::Relaxed),
            }
        }
    }

    /// RAII wrapper around a [`TempFileHandle`] that enforces cancellation
    /// checks and guarantees exactly-once close/unlink accounting.
    pub struct TrackedTempFile {
        inner: Box<dyn TempFileHandle>,
        stats: Arc<TempStoreStats>,
        closed: AtomicBool,
    }

    impl fmt::Debug for TrackedTempFile {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TrackedTempFile")
                .field("closed", &self.closed.load(Ordering::Relaxed))
                .finish_non_exhaustive()
        }
    }

    impl TrackedTempFile {
        fn new(inner: Box<dyn TempFileHandle>, stats: Arc<TempStoreStats>) -> Self {
            stats.record_file_opened();
            Self {
                inner,
                stats,
                closed: AtomicBool::new(false),
            }
        }

        pub fn write_at(&self, cx: &Cx, offset: u64, data: &[u8]) -> Result<()> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            self.inner.write_at(cx, offset, data)
        }

        pub fn read_at(&self, cx: &Cx, offset: u64, buf: &mut [u8]) -> Result<usize> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            self.inner.read_at(cx, offset, buf)
        }

        pub fn read_exact_at(&self, cx: &Cx, mut offset: u64, mut buf: &mut [u8]) -> Result<()> {
            while !buf.is_empty() {
                let n = self.read_at(cx, offset, buf)?;
                if n == 0 {
                    return Err(FrankenError::Io(std::io::Error::new(
                        std::io::ErrorKind::UnexpectedEof,
                        "unexpected EOF reading temporary spill file",
                    )));
                }
                offset = offset.saturating_add(n as u64);
                buf = &mut buf[n..];
            }
            Ok(())
        }

        pub fn file_size(&self, cx: &Cx) -> Result<u64> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            self.inner.file_size(cx)
        }

        pub fn truncate(&self, cx: &Cx, size: u64) -> Result<()> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            self.inner.truncate(cx, size)
        }

        pub fn close_with_cx(&self, cx: &Cx) -> Result<()> {
            if !self.closed.swap(true, Ordering::AcqRel) {
                let res = self.inner.close(cx);
                self.stats.record_file_closed();
                return res;
            }
            Ok(())
        }
    }

    impl Drop for TrackedTempFile {
        fn drop(&mut self) {
            if !self.closed.swap(true, Ordering::AcqRel) {
                // Drop may follow statement cancellation. The spill file still needs
                // its one close/unlink attempt before we retire its accounting.
                let cx = Cx::detached_rebind();
                #[cfg(all(not(target_arch = "wasm32"), feature = "native"))]
                if let Some(native_task_cx) = asupersync::Cx::current() {
                    cx.set_native_cx(native_task_cx);
                }
                let _mask = cx.masked();
                let _ = self.inner.close(&cx);
                self.stats.record_file_closed();
            }
        }
    }

    /// Live runtime policy passed from `Connection` into `VdbeEngine`,
    /// `SorterCursor`, `TempSpillPageStore`, and `TEMP`/ephemeral `MemTable`s.
    #[derive(Clone)]
    pub struct TempStoreRuntime {
        mode: TempStoreMode,
        effective_mode: EffectiveTempStore,
        budget_bytes: usize,
        hard_heap_limit_bytes: Option<usize>,
        backend: Option<Arc<dyn TempFileBackend>>,
        stats: Arc<TempStoreStats>,
    }

    impl fmt::Debug for TempStoreRuntime {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TempStoreRuntime")
                .field("mode", &self.mode)
                .field("effective_mode", &self.effective_mode)
                .field("budget_bytes", &self.budget_bytes)
                .field("hard_heap_limit_bytes", &self.hard_heap_limit_bytes)
                .field("has_backend", &self.backend.is_some())
                .finish_non_exhaustive()
        }
    }

    impl Default for TempStoreRuntime {
        fn default() -> Self {
            #[cfg(not(target_arch = "wasm32"))]
            let backend: Option<Arc<dyn TempFileBackend>> = Some(Arc::new(OsTempFileBackend));
            #[cfg(target_arch = "wasm32")]
            let backend: Option<Arc<dyn TempFileBackend>> = None;
            Self::new(
                TempStoreMode::Default,
                100 * 1024 * 1024,
                None,
                backend,
                Arc::new(TempStoreStats::new()),
            )
        }
    }

    impl TempStoreRuntime {
        #[must_use]
        pub fn new(
            mode: TempStoreMode,
            budget_bytes: usize,
            hard_heap_limit_bytes: Option<usize>,
            backend: Option<Arc<dyn TempFileBackend>>,
            stats: Arc<TempStoreStats>,
        ) -> Self {
            let backend_supports_file = backend
                .as_ref()
                .is_some_and(|b| b.supports_file_storage());
            let effective_mode = EffectiveTempStore::resolve(mode, backend_supports_file);
            let effective_budget = budget_bytes.max(1);
            stats.update_policy(mode, effective_mode, effective_budget);
            Self {
                mode,
                effective_mode,
                budget_bytes: effective_budget,
                hard_heap_limit_bytes,
                backend,
                stats,
            }
        }

        #[must_use]
        pub const fn mode(&self) -> TempStoreMode {
            self.mode
        }

        #[must_use]
        pub const fn effective_mode(&self) -> EffectiveTempStore {
            self.effective_mode
        }

        #[must_use]
        pub const fn is_file_backed(&self) -> bool {
            matches!(self.effective_mode, EffectiveTempStore::File)
        }

        #[must_use]
        pub const fn budget_bytes(&self) -> usize {
            self.budget_bytes
        }

        #[must_use]
        pub const fn hard_heap_limit_bytes(&self) -> Option<usize> {
            self.hard_heap_limit_bytes
        }

        #[must_use]
        pub fn stats(&self) -> &Arc<TempStoreStats> {
            &self.stats
        }

        /// Whether this runtime already carries the exact policy, budget,
        /// backend `Arc`, and telemetry `Arc` requested by a connection.
        /// Used on steady-state `VdbeEngine` reuse to skip rebuilding a fresh
        /// `TempStoreRuntime` (and repeating atomic policy updates) per
        /// statement (bd-fpr5g lever 5).
        #[must_use]
        pub fn matches_policy(
            &self,
            mode: TempStoreMode,
            budget_bytes: usize,
            hard_heap_limit_bytes: Option<usize>,
            backend: Option<&Arc<dyn TempFileBackend>>,
            stats: &Arc<TempStoreStats>,
        ) -> bool {
            self.mode == mode
                && self.budget_bytes == budget_bytes.max(1)
                && self.hard_heap_limit_bytes == hard_heap_limit_bytes
                && Arc::ptr_eq(&self.stats, stats)
                && match (self.backend.as_ref(), backend) {
                    (Some(current), Some(next)) => Arc::ptr_eq(current, next),
                    (None, None) => true,
                    _ => false,
                }
        }

        /// Enforce `hard_heap_limit` when operating in memory-only mode.
        pub fn check_memory_limit(&self, current_bytes: usize) -> Result<()> {
            if let Some(limit) = self.hard_heap_limit_bytes
                && limit > 0
                && current_bytes > limit
            {
                return Err(FrankenError::OutOfMemory);
            }
            Ok(())
        }

        /// Open a tracked VFS-backed temporary file under this runtime.
        pub fn create_temp_file(&self, cx: &Cx, purpose: &str) -> Result<Arc<TrackedTempFile>> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let Some(backend) = self.backend.as_ref() else {
                return Err(FrankenError::internal(
                    "temporary file spill requested without an active TempFileBackend",
                ));
            };
            let handle = backend.create_temp_file(cx, purpose)?;
            Ok(Arc::new(TrackedTempFile::new(
                handle,
                Arc::clone(&self.stats),
            )))
        }
    }

    /// Fallback OS temporary-file backend used by standalone `fsqlite-vdbe`
    /// unit tests that do not construct a `Connection`-owned `VfsTempFileBackend`.
    #[cfg(not(target_arch = "wasm32"))]
    #[derive(Debug, Default)]
    pub struct OsTempFileBackend;

    #[cfg(not(target_arch = "wasm32"))]
    struct OsTempFileHandle {
        file: std::sync::Mutex<Option<tempfile::NamedTempFile>>,
    }

    #[cfg(not(target_arch = "wasm32"))]
    impl TempFileHandle for OsTempFileHandle {
        fn write_at(&self, cx: &Cx, offset: u64, data: &[u8]) -> Result<()> {
            use std::io::{Seek, SeekFrom, Write};
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let mut guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(tmp) = guard.as_mut() else {
                return Err(FrankenError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "temporary spill file already closed",
                )));
            };
            let file = tmp.as_file_mut();
            file.seek(SeekFrom::Start(offset))
                .map_err(map_io_error_for_temp_store)?;
            file.write_all(data).map_err(map_io_error_for_temp_store)?;
            Ok(())
        }

        fn read_at(&self, cx: &Cx, offset: u64, buf: &mut [u8]) -> Result<usize> {
            use std::io::{Read, Seek, SeekFrom};
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let mut guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(tmp) = guard.as_mut() else {
                return Err(FrankenError::Io(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "temporary spill file already closed",
                )));
            };
            let file = tmp.as_file_mut();
            file.seek(SeekFrom::Start(offset))
                .map_err(map_io_error_for_temp_store)?;
            file.read(buf).map_err(map_io_error_for_temp_store)
        }

        fn file_size(&self, cx: &Cx) -> Result<u64> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(tmp) = guard.as_ref() else {
                return Ok(0);
            };
            tmp.as_file()
                .metadata()
                .map(|m| m.len())
                .map_err(map_io_error_for_temp_store)
        }

        fn truncate(&self, cx: &Cx, size: u64) -> Result<()> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let mut guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(tmp) = guard.as_mut() else {
                return Ok(());
            };
            tmp.as_file_mut()
                .set_len(size)
                .map_err(map_io_error_for_temp_store)
        }

        fn close(&self, _cx: &Cx) -> Result<()> {
            let mut guard = self
                .file
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let _ = guard.take();
            Ok(())
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    impl TempFileBackend for OsTempFileBackend {
        fn create_temp_file(&self, cx: &Cx, _purpose: &str) -> Result<Box<dyn TempFileHandle>> {
            if cx.is_cancel_requested() {
                return Err(FrankenError::Abort);
            }
            let tmp = tempfile::NamedTempFile::new().map_err(map_io_error_for_temp_store)?;
            Ok(Box::new(OsTempFileHandle {
                file: std::sync::Mutex::new(Some(tmp)),
            }))
        }
    }
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn test_failure() -> bool {
        false
    }

    // ── test_vdbe_op_struct_size ─────────────────────────────────────────
    #[test]
    fn test_vdbe_op_struct_size() {
        // Verify VdbeOp fields are accessible and correctly typed.
        let op = VdbeOp {
            opcode: Opcode::Integer,
            p1: 42,
            p2: 1,
            p3: 0,
            p4: P4::None,
            p5: 0,
        };
        assert_eq!(op.opcode, Opcode::Integer);
        assert_eq!(op.p1, 42_i32);
        assert_eq!(op.p2, 1_i32);
        assert_eq!(op.p3, 0_i32);
        assert_eq!(op.p4, P4::None);
        assert_eq!(op.p5, 0_u16);
    }

    #[test]
    fn test_schema_evaluation_context_encoding_and_nested_restoration() {
        const CONSTANT_ARGUMENT_MASK: i32 = 0x15;

        let mut builder = ProgramBuilder::new();
        let output = builder.alloc_reg();
        builder.with_schema_evaluation_context(SchemaEvaluationContext::Index, |builder| {
            builder.emit_op(
                Opcode::PureFunc,
                CONSTANT_ARGUMENT_MASK,
                0,
                output,
                P4::FuncName("INDEX_FN".to_owned()),
                0,
            );
            builder.with_schema_evaluation_context(
                SchemaEvaluationContext::CheckConstraint,
                |builder| {
                    builder.emit_op(
                        Opcode::Function,
                        CONSTANT_ARGUMENT_MASK,
                        0,
                        output,
                        P4::FuncName("CHECK_FN".to_owned()),
                        0,
                    );
                },
            );
            builder.emit_op(
                Opcode::PureFunc,
                CONSTANT_ARGUMENT_MASK,
                0,
                output,
                P4::FuncName("INDEX_AGAIN_FN".to_owned()),
                0,
            );
        });
        builder.with_schema_evaluation_context(
            SchemaEvaluationContext::GeneratedColumn,
            |builder| {
                builder.emit_op(
                    Opcode::PureFunc,
                    CONSTANT_ARGUMENT_MASK,
                    0,
                    output,
                    P4::FuncName("GENERATED_FN".to_owned()),
                    0,
                );
            },
        );
        builder.emit_op(
            Opcode::PureFunc,
            CONSTANT_ARGUMENT_MASK,
            0,
            output,
            P4::FuncName("ORDINARY_FN".to_owned()),
            0,
        );
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder
            .finish()
            .expect("schema-context program should build");
        let function_ops: Vec<_> = program
            .ops()
            .iter()
            .filter(|op| matches!(op.opcode, Opcode::Function | Opcode::PureFunc))
            .collect();
        let contexts: Vec<_> = function_ops
            .iter()
            .map(|op| SchemaEvaluationContext::from_function_p1(op.p1))
            .collect();

        assert_eq!(
            contexts,
            [
                Some(SchemaEvaluationContext::Index),
                Some(SchemaEvaluationContext::CheckConstraint),
                Some(SchemaEvaluationContext::Index),
                Some(SchemaEvaluationContext::GeneratedColumn),
                None,
            ]
        );
        assert!(
            function_ops
                .iter()
                .all(|op| { op.p1 & !FUNCTION_SCHEMA_CONTEXT_MASK == CONSTANT_ARGUMENT_MASK })
        );
    }

    // ── test_p4_variant_all_types ───────────────────────────────────────
    #[test]
    fn test_p4_variant_all_types() {
        // Each P4 variant can be constructed and pattern-matched.
        let variants: Vec<P4> = vec![
            P4::None,
            P4::Int(42),
            P4::Int64(i64::MAX),
            P4::Real(1.234_567_89),
            P4::Str("hello".to_owned()),
            P4::Blob(vec![0xDE, 0xAD]),
            P4::Collation("BINARY".to_owned()),
            P4::FuncName("count".to_owned()),
            P4::Table("users".to_owned()),
            P4::Affinity("ddd".to_owned()),
            P4::PrecomputedHeader(fsqlite_types::record::PrecomputedRecordHeader::new(&[
                fsqlite_types::record::PrecomputedSerialTypeKind::NullPlaceholder,
                fsqlite_types::record::PrecomputedSerialTypeKind::RealOrNull,
            ])),
        ];
        assert_eq!(variants.len(), 11);

        // Verify each variant matches itself.
        assert!(matches!(variants[0], P4::None));
        assert!(matches!(variants[1], P4::Int(42)));
        assert!(matches!(variants[2], P4::Int64(i64::MAX)));
        assert!(matches!(variants[3], P4::Real(_)));
        assert!(matches!(variants[4], P4::Str(_)));
        assert!(matches!(variants[5], P4::Blob(_)));
        assert!(matches!(variants[6], P4::Collation(_)));
        assert!(matches!(variants[7], P4::FuncName(ref s) if s == "count"));
        assert!(matches!(variants[8], P4::Table(ref s) if s == "users"));
        assert!(matches!(variants[9], P4::Affinity(ref s) if s == "ddd"));
        assert!(matches!(
            variants[10],
            P4::PrecomputedHeader(ref header) if header.template == vec![3, 0, 0]
        ));
    }

    // ── test_append_fusion_requires_the_rowid_register_before_the_data ──
    #[test]
    fn test_append_fusion_requires_the_rowid_register_before_the_data() {
        // bd-vpa87: FusedAppendInsert stores the new rowid in register P2-1,
        // so NewRowid+MakeRecord+Insert fuse only when NewRowid's register
        // sits right before the data registers.
        fn append(rowid_reg: i32) -> Vec<VdbeOp> {
            let mut b = ProgramBuilder::new();
            let end = b.emit_label();
            b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
            b.emit_op(Opcode::OpenWrite, 0, 2, 0, P4::Int(2), 0);
            b.emit_op(Opcode::Integer, 7, 2, 0, P4::None, 0);
            b.emit_op(Opcode::Integer, 8, 3, 0, P4::None, 0);
            b.emit_op(Opcode::NewRowid, 0, rowid_reg, 0, P4::None, 0);
            b.emit_op(Opcode::MakeRecord, 2, 2, 4, P4::None, 0);
            b.emit_op(Opcode::Insert, 0, 4, rowid_reg, P4::None, 2);
            b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
            b.resolve_label(end);
            b.finish().unwrap().ops().to_vec()
        }

        let fused = append(1);
        assert_eq!(
            (fused[4].opcode, fused[4].p1, fused[4].p2, fused[4].p3),
            (Opcode::FusedAppendInsert, 0, 2, 2),
            "{fused:?}"
        );
        assert_eq!((fused[5].opcode, fused[6].opcode), (Opcode::Noop, Opcode::Noop));

        // The rowid lives in register 5, not P2-1 = 1. Fusing would leave
        // register 5 unwritten for anything that reads it later.
        let unfused = append(5);
        assert_eq!(
            unfused[4..7]
                .iter()
                .map(|op| (op.opcode, op.p1, op.p2, op.p3))
                .collect::<Vec<_>>(),
            [
                (Opcode::NewRowid, 0, 5, 0),
                (Opcode::MakeRecord, 2, 2, 4),
                (Opcode::Insert, 0, 4, 5),
            ],
            "{unfused:?}"
        );
    }

    // ── test_hoisted_literals_load_once_in_the_init_prologue ────────────
    #[test]
    fn test_hoisted_literals_load_once_in_the_init_prologue() {
        // bd-w4pr1.13.31: the usual shape, Init's target past the end.
        let mut b = ProgramBuilder::new();
        let end = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        let seven = b.hoisted_literal(HoistedLiteral::Integer(7)).unwrap();
        let big = b
            .hoisted_literal(HoistedLiteral::Integer(i64::from(i32::MAX) + 1))
            .unwrap();
        let half = b.hoisted_literal(HoistedLiteral::Real(0.5_f64.to_bits())).unwrap();
        let text = b.hoisted_literal(HoistedLiteral::Text("x".to_owned())).unwrap();
        assert_eq!(
            b.hoisted_literal(HoistedLiteral::Integer(7)),
            Some(seven),
            "equal literals share a register"
        );
        assert_eq!(
            [seven, big, half, text]
                .iter()
                .collect::<HashSet<_>>()
                .len(),
            4
        );
        b.emit_op(Opcode::Integer, 1, 9, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end);
        let prog = b.finish().unwrap();
        let ops = prog.ops();
        // Init, Integer, Halt, then four loads, the jump back to 1 and a Halt.
        assert_eq!(ops.len(), 3 + 4 + 2);
        assert_eq!(ops[0].opcode, Opcode::Init);
        assert_eq!(ops[0].p2, 3, "Init jumps to the loads");
        assert_eq!((ops[3].opcode, ops[3].p1, ops[3].p2), (Opcode::Integer, 7, seven));
        assert_eq!(
            (ops[4].opcode, &ops[4].p4, ops[4].p2),
            (Opcode::Int64, &P4::Int64(i64::from(i32::MAX) + 1), big)
        );
        assert_eq!((ops[5].opcode, &ops[5].p4, ops[5].p2), (Opcode::Real, &P4::Real(0.5), half));
        assert_eq!(
            (ops[6].opcode, &ops[6].p4, ops[6].p2),
            (Opcode::String8, &P4::Str("x".to_owned()), text)
        );
        assert_eq!((ops[7].opcode, ops[7].p2), (Opcode::Goto, 1));
        assert_eq!(ops[8].opcode, Opcode::Halt);
        assert!(prog.register_count() >= text);

        // An Init that already named an instruction resumes there.
        let mut b = ProgramBuilder::new();
        let target = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, target, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(target);
        b.emit_op(Opcode::Goto, 0, 0, 0, P4::None, 0);
        b.hoisted_literal(HoistedLiteral::Integer(1)).unwrap();
        let ops = b.finish().unwrap().ops().to_vec();
        assert_eq!(ops[0].p2, 3);
        assert_eq!((ops[4].opcode, ops[4].p2), (Opcode::Goto, 2));

        // A later Init that fell through past the end still falls through: it
        // must not enter the loads, whose jump back to 1 would reach it again.
        let mut b = ProgramBuilder::new();
        let end = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        b.emit_op(Opcode::Transaction, 0, 0, 0, P4::None, 0);
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end);
        b.hoisted_literal(HoistedLiteral::Integer(1)).unwrap();
        let ops = b.finish().unwrap().ops().to_vec();
        assert_eq!(ops.len(), 4 + 3);
        assert_eq!(ops[0].p2, 4, "the leading Init enters the loads");
        assert_eq!(ops[2].opcode, Opcode::Init);
        assert_eq!(ops[2].p2, 7, "a later Init still points past the end");

        // No leading Init: nothing to load the literal in, so no register.
        let mut b = ProgramBuilder::new();
        b.emit_op(Opcode::Integer, 1, 1, 0, P4::None, 0);
        assert_eq!(b.hoisted_literal(HoistedLiteral::Integer(1)), None);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        assert_eq!(b.finish().unwrap().ops().len(), 2);
    }

    // ── test_label_emit_and_resolve ─────────────────────────────────────
    #[test]
    fn test_label_emit_and_resolve() {
        let mut b = ProgramBuilder::new();

        // Emit two distinct labels.
        let label_a = b.emit_label();
        let label_b = b.emit_label();
        assert_ne!(label_a, label_b);

        // Emit a jump to label_a (forward reference).
        let jump_addr = b.emit_jump_to_label(Opcode::Goto, 0, 0, label_a, P4::None, 0);
        assert_eq!(b.op_at(jump_addr).unwrap().p2, -1); // unresolved placeholder

        // Emit some instructions.
        b.emit_op(Opcode::Integer, 1, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Integer, 2, 2, 0, P4::None, 0);

        // Resolve label_a to the current address (2 instructions after the jump).
        b.resolve_label(label_a);

        // The jump's p2 should now be patched to address 3.
        assert_eq!(b.op_at(jump_addr).unwrap().p2, 3);

        // Emit another jump to label_b.
        let jump2 = b.emit_jump_to_label(Opcode::If, 1, 0, label_b, P4::None, 0);
        b.resolve_label(label_b);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        assert_eq!(b.op_at(jump2).unwrap().p2, 4);

        // Finish should succeed (all labels resolved).
        let prog = b.finish().unwrap();
        assert_eq!(prog.len(), 5);
    }

    // ── test_unresolved_label_error ─────────────────────────────────────
    #[test]
    fn test_unresolved_label_error() {
        let mut b = ProgramBuilder::new();
        let label = b.emit_label();
        b.emit_jump_to_label(Opcode::Goto, 0, 0, label, P4::None, 0);

        // Don't resolve the label — finish should fail.
        let result = b.finish();
        assert!(result.is_err());
    }

    // ── test_register_alloc_sequential ──────────────────────────────────
    #[test]
    fn test_register_alloc_sequential() {
        let mut alloc = RegisterAllocator::new();

        // Sequential single allocations start at 1.
        assert_eq!(alloc.alloc_reg(), 1);
        assert_eq!(alloc.alloc_reg(), 2);
        assert_eq!(alloc.alloc_reg(), 3);

        // Block allocation returns first register of contiguous block.
        let block_start = alloc.alloc_regs(3);
        assert_eq!(block_start, 4);
        // Next single alloc continues after the block.
        assert_eq!(alloc.alloc_reg(), 7);

        assert_eq!(alloc.count(), 7);
    }

    // ── test_register_temp_pool_reuse ───────────────────────────────────
    #[test]
    fn test_register_temp_pool_reuse() {
        let mut alloc = RegisterAllocator::new();

        let r1 = alloc.alloc_reg(); // 1
        let t1 = alloc.alloc_temp(); // 2 (new allocation)
        let t2 = alloc.alloc_temp(); // 3 (new allocation)
        assert_eq!(r1, 1);
        assert_eq!(t1, 2);
        assert_eq!(t2, 3);

        // Return temps to pool.
        alloc.free_temp(t1);
        alloc.free_temp(t2);

        // Next temp allocations reuse from pool (LIFO order).
        let t3 = alloc.alloc_temp();
        let t4 = alloc.alloc_temp();
        assert_eq!(t3, t2); // 3 (last freed)
        assert_eq!(t4, t1); // 2

        // High water mark unchanged (no new registers needed).
        assert_eq!(alloc.count(), 3);
    }

    // ── test_coroutine_init_yield_end ───────────────────────────────────
    #[test]
    fn test_coroutine_init_yield_end() {
        // InitCoroutine: set yield register to body PC.
        let yield_reg = 1;
        let body_pc = 10;
        let mut co = CoroutineState::new(yield_reg, body_pc);
        assert_eq!(co.yield_reg, yield_reg);
        assert_eq!(co.saved_pc, body_pc);
        assert!(!co.exhausted);

        // Yield: bidirectional PC swap.
        // Caller is at PC=5, coroutine body is at PC=10.
        let resume = co.yield_swap(5);
        assert_eq!(resume, 10); // jump to body
        assert_eq!(co.saved_pc, 5); // caller's PC saved

        // Body yields back: caller at 5, body at 15.
        let resume2 = co.yield_swap(15);
        assert_eq!(resume2, 5); // back to caller
        assert_eq!(co.saved_pc, 15);

        // EndCoroutine: marks exhaustion, returns to caller.
        let final_pc = co.end();
        assert_eq!(final_pc, 15); // returns saved_pc
        assert!(co.exhausted);
    }

    // ── test_coroutine_multi_row_production ─────────────────────────────
    #[test]
    fn test_coroutine_multi_row_production() {
        // Simulate a CTE body producing 5 rows via Yield loop.
        let mut co = CoroutineState::new(1, 10); // body starts at PC=10
        let mut rows_consumed = 0;
        let caller_start_pc = 5;

        // Caller yields to body.
        let mut next_pc = co.yield_swap(caller_start_pc);
        assert_eq!(next_pc, 10); // first entry into body

        // Body produces rows.
        for row in 1..=5 {
            // Body "produces" a row, then yields back to caller.
            let body_pc = 10 + row; // body advances its PC
            next_pc = co.yield_swap(body_pc);
            // Caller resumes at its saved PC.
            assert_eq!(next_pc, caller_start_pc);
            rows_consumed += 1;

            if row < 5 {
                // Caller yields back to body to get next row.
                next_pc = co.yield_swap(caller_start_pc);
                assert_eq!(next_pc, body_pc); // resume body
            }
        }

        assert_eq!(rows_consumed, 5);

        // Body signals exhaustion.
        let final_pc = co.end();
        assert!(co.exhausted);
        assert!(final_pc > 0); // valid return PC
    }

    #[test]
    fn test_program_builder_infers_register_count_from_manual_opcode_registers() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::Integer, 11, 3, 0, P4::None, 0);
        builder.emit_op(Opcode::ResultRow, 3, 1, 0, P4::None, 0);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder.finish().expect("program should build");
        assert_eq!(
            program.register_count(),
            3,
            "bytecode that writes raw registers must still allocate a large enough register file",
        );
    }

    #[test]
    fn test_program_builder_infers_register_count_for_non_contiguous_comparison_operands() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::Eq, 2, 0, 7, P4::None, 0);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder.finish().expect("program should build");
        assert_eq!(
            program.register_count(),
            7,
            "comparison opcodes must account for both read registers even when they are not contiguous",
        );
    }

    #[test]
    fn test_program_builder_infers_register_count_for_store_p2_comparisons() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::Eq, 2, 9, 7, P4::None, 0x20);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder.finish().expect("program should build");
        assert_eq!(
            program.register_count(),
            9,
            "SQLITE_STOREP2 comparisons must reserve the destination register in the pre-sized register file",
        );
    }

    #[test]
    fn test_program_builder_tracks_sorter_preflight_and_runtime_bound_registers() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(
            Opcode::SorterOpen,
            0,
            1,
            8,
            P4::None,
            SORTER_OPEN_TOP_N_REGISTER,
        );
        builder.emit_op(
            Opcode::SorterCompare,
            0,
            2,
            7,
            P4::Int(3),
            fsqlite_types::opcode::SORTER_COMPARE_TOP_N_PREFLIGHT,
        );
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder.finish().expect("program should build");
        assert_eq!(
            program.register_count(),
            9,
            "runtime SorterOpen.p3 and every SorterCompare preflight key register must contribute to register sizing"
        );
    }

    #[test]
    fn test_sorter_compare_register_spans_read_the_preflight_key_registers() {
        let ordinary = VdbeOp {
            opcode: Opcode::SorterCompare,
            p1: 0,
            p2: 1,
            p3: 7,
            p4: P4::None,
            p5: 0,
        };
        let ordinary_spans = opcode_register_spans(&ordinary);
        let preflight = VdbeOp {
            p4: P4::Int(3),
            p5: SORTER_COMPARE_TOP_N_PREFLIGHT,
            ..ordinary
        };
        let preflight_spans = opcode_register_spans(&preflight);

        assert_eq!(
            ordinary_spans,
            OpcodeRegisterSpans {
                read_start: 7,
                read_len: 1,
                write_start: -1,
                write_len: 0,
            },
            "ordinary SorterCompare must leave P3 read-only"
        );
        assert_eq!(
            preflight_spans,
            OpcodeRegisterSpans {
                read_start: 7,
                read_len: 3,
                write_start: -1,
                write_len: 0,
            },
            "a top-N preflight reads its P4 key registers from P3 and writes none"
        );
    }

    #[test]
    fn test_program_builder_does_not_treat_immediate_sorter_bound_as_register() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::SorterOpen, 0, 1, 500, P4::None, 0);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let program = builder.finish().expect("program should build");
        assert_eq!(
            program.register_count(),
            0,
            "legacy immediate SorterOpen.p3 is not a register operand"
        );
    }

    #[test]
    fn test_program_builder_rejects_out_of_bounds_goto_target() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::Goto, 0, 99, 0, P4::None, 0);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let err = builder.finish().expect_err("invalid jump target must fail");
        match err {
            FrankenError::Internal(message) => {
                assert!(message.contains("Goto"));
                assert!(message.contains("p2"));
            }
            other => assert!(
                matches!(other, FrankenError::Internal(_)),
                "expected internal verifier error, got {other:?}"
            ),
        }
    }

    #[test]
    fn test_program_builder_rejects_out_of_bounds_jump_branch_target() {
        let mut builder = ProgramBuilder::new();
        builder.emit_op(Opcode::Jump, 0, 1, 42, P4::None, 0);
        builder.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let err = builder
            .finish()
            .expect_err("invalid branch target must fail");
        match err {
            FrankenError::Internal(message) => {
                assert!(message.contains("Jump"));
                assert!(message.contains("p3"));
            }
            other => assert!(
                matches!(other, FrankenError::Internal(_)),
                "expected internal verifier error, got {other:?}"
            ),
        }
    }

    // ── test_all_opcode_dispatch_coverage ────────────────────────────────
    #[test]
    fn test_all_opcode_dispatch_coverage() {
        // Every assigned Opcode enum byte has a valid name and can be
        // constructed from its byte value. This ensures no gaps in the enum.
        for byte in 1..Opcode::COUNT as u8 {
            let opcode = Opcode::from_byte(byte);
            assert!(
                opcode.is_some(),
                "Opcode::from_byte({byte}) returned None — gap in opcode enum"
            );
            let opcode = opcode.unwrap();
            let name = opcode.name();
            assert!(!name.is_empty(), "opcode {byte} has empty name");
        }
        assert_eq!(Opcode::from_byte(Opcode::COUNT as u8), None);
    }

    // ── test_p5_flags_u16_range ─────────────────────────────────────────
    #[test]
    fn test_p5_flags_u16_range() {
        // Confirm p5 is u16 and accepts values above 0xFF.
        let op = VdbeOp {
            opcode: Opcode::Eq,
            p1: 1,
            p2: 5,
            p3: 2,
            p4: P4::None,
            p5: 0x1FF, // 511, exceeds u8 range
        };
        assert_eq!(op.p5, 0x1FF);
        assert!(op.p5 > 255);

        let op2 = VdbeOp {
            opcode: Opcode::Noop,
            p1: 0,
            p2: 0,
            p3: 0,
            p4: P4::None,
            p5: u16::MAX,
        };
        assert_eq!(op2.p5, 65535);
    }

    // ── test_program_builder_basic ──────────────────────────────────────
    #[test]
    fn test_program_builder_basic() {
        let mut b = ProgramBuilder::new();

        // Build: Init -> Integer 42 into r1 -> ResultRow r1,1 -> Halt
        let end_label = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end_label, P4::None, 0);
        let r1 = b.alloc_reg();
        assert_eq!(r1, 1);
        b.emit_op(Opcode::Integer, 42, r1, 0, P4::None, 0);
        b.emit_op(Opcode::ResultRow, r1, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end_label);

        let prog = b.finish().unwrap();
        assert_eq!(prog.len(), 4);
        assert_eq!(prog.register_count(), 1);
        assert_eq!(prog.max_bind_parameter_index().unwrap(), 0);

        // The Init instruction's p2 should point to address 4 (after Halt).
        assert_eq!(prog.get(0).unwrap().opcode, Opcode::Init);
        assert_eq!(prog.get(0).unwrap().p2, 4);
    }

    #[test]
    fn test_program_precomputes_max_bind_parameter_index() {
        let mut b = ProgramBuilder::new();
        b.emit_op(Opcode::Variable, 1, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Variable, 4, 2, 0, P4::None, 0);
        b.emit_op(Opcode::Variable, 2, 3, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        let prog = b.finish().unwrap();
        assert_eq!(prog.max_bind_parameter_index(), Ok(4));
    }

    #[test]
    fn test_program_tracks_invalid_bind_parameter_index() {
        let mut b = ProgramBuilder::new();
        b.emit_op(Opcode::Variable, 0, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        let prog = b.finish().unwrap();
        assert_eq!(prog.max_bind_parameter_index(), Err(0));
    }

    #[test]
    fn test_program_storage_only_hot_path_does_not_require_attached_memdb() {
        let mut b = ProgramBuilder::new();
        let end = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        b.emit_op(Opcode::OpenWrite, 0, 256, 0, P4::Int(1), 0);
        b.emit_op(Opcode::Integer, 1, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Integer, 42, 2, 0, P4::None, 0);
        b.emit_op(Opcode::MakeRecord, 2, 1, 3, P4::None, 0);
        b.emit_op(Opcode::Insert, 0, 3, 1, P4::None, 0);
        b.emit_op(Opcode::Count, 0, 4, 0, P4::None, 0);
        b.emit_op(Opcode::ResultRow, 4, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end);

        // ubs:ignore - VDBE ProgramBuilder finalization in a unit test; no token or randomness.
        let prog = match b.finish() {
            Ok(prog) => prog,
            Err(err) => {
                assert!(test_failure(), "program should build: {err}");
                return;
            }
        };
        assert!(
            !prog.requires_attached_memdb(),
            "storage-only table hot paths should not force a MemDatabase handoff"
        );
    }

    #[test]
    fn test_program_with_ephemeral_cursor_requires_attached_memdb() {
        let mut b = ProgramBuilder::new();
        let end = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        b.emit_op(Opcode::OpenEphemeral, 0, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end);

        let prog = b.finish().expect("program should build");
        assert!(
            prog.requires_attached_memdb(),
            "ephemeral table programs still depend on the attached MemDatabase"
        );
    }

    #[test]
    fn test_program_with_sorter_cursor_does_not_require_attached_memdb() -> Result<()> {
        let mut b = ProgramBuilder::new();
        let end = b.emit_label();
        b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
        b.emit_op(Opcode::SorterOpen, 0, 1, 0, P4::Str("+".to_owned()), 0);
        b.emit_op(Opcode::Column, 0, 0, 1, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        b.resolve_label(end);

        let prog = b.finish()?;
        assert!(
            !prog.requires_attached_memdb(),
            "sorter-backed temp/exchange state is owned by VDBE and should not force a MemDatabase handoff"
        );
        Ok(())
    }

    #[test]
    fn test_only_a_membership_set_autoindex_does_without_the_memdb() -> Result<()> {
        for (flags, needs_memdb) in [(codegen::OPFLAG_MEMBERSHIP_SET, false), (0, true)] {
            let mut b = ProgramBuilder::new();
            let end = b.emit_label();
            b.emit_jump_to_label(Opcode::Init, 0, 0, end, P4::None, 0);
            b.emit_op(Opcode::OpenAutoindex, 0, 1, 0, P4::None, flags);
            b.emit_jump_to_label(Opcode::Found, 0, 1, end, P4::None, 1);
            b.emit_op(Opcode::IdxInsert, 0, 1, 0, P4::None, 0);
            b.resolve_label(end);
            b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

            let prog = b.finish()?;
            assert_eq!(prog.requires_attached_memdb(), needs_memdb, "p5 {flags}");
        }
        Ok(())
    }

    #[test]
    fn test_program_builder_accumulates_table_index_meta_by_table_cursor() {
        use fsqlite_types::opcode::IndexCursorMeta;

        let mut b = ProgramBuilder::new();
        b.register_table_indexes(
            3,
            vec![IndexCursorMeta {
                cursor_id: 4,
                column_indices: vec![0, 2],
            }],
        );
        b.register_table_indexes(
            3,
            vec![IndexCursorMeta {
                cursor_id: 5,
                column_indices: vec![1],
            }],
        );

        let prog = b.finish().expect("program should build");
        let metas = prog
            .table_index_meta()
            .get(&3)
            .expect("table cursor metadata should be present");
        assert_eq!(metas.len(), 2);
        assert_eq!(metas[0].cursor_id, 4);
        assert_eq!(metas[0].column_indices, vec![0, 2]);
        assert_eq!(metas[1].cursor_id, 5);
        assert_eq!(metas[1].column_indices, vec![1]);
    }

    // ── test_disassemble ────────────────────────────────────────────────
    #[test]
    fn test_disassemble() {
        let mut b = ProgramBuilder::new();
        b.emit_op(Opcode::Init, 0, 2, 0, P4::None, 0);
        b.emit_op(Opcode::Integer, 42, 1, 0, P4::None, 0);
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        let prog = b.finish().unwrap();

        let asm = prog.disassemble();
        assert!(asm.contains("Init"));
        assert!(asm.contains("Integer"));
        assert!(asm.contains("Halt"));
        assert!(asm.contains("42")); // p1 of Integer
    }

    // ── test_key_info ───────────────────────────────────────────────────
    #[test]
    fn test_key_info() {
        let ki = KeyInfo {
            num_fields: 3,
            collations: vec![
                "BINARY".to_owned(),
                "NOCASE".to_owned(),
                "BINARY".to_owned(),
            ],
            sort_orders: vec![SortOrder::Asc, SortOrder::Desc, SortOrder::Asc],
        };
        assert_eq!(ki.num_fields, 3);
        assert_eq!(ki.collations.len(), 3);
        assert_eq!(ki.sort_orders[1], SortOrder::Desc);
    }

    // ── test_label_already_resolved ─────────────────────────────────────
    #[test]
    fn test_label_already_resolved() {
        // If a label is resolved before a jump references it, the jump
        // should be patched immediately.
        let mut b = ProgramBuilder::new();
        let label = b.emit_label();
        b.emit_op(Opcode::Noop, 0, 0, 0, P4::None, 0);
        b.resolve_label(label); // resolved to address 1
        b.emit_op(Opcode::Noop, 0, 0, 0, P4::None, 0);

        // Now emit a jump referencing the already-resolved label.
        let jump_addr = b.emit_jump_to_label(Opcode::Goto, 0, 0, label, P4::None, 0);
        // p2 should already be patched to 1.
        assert_eq!(b.op_at(jump_addr).unwrap().p2, 1);

        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);

        let prog = b.finish().unwrap();
        assert_eq!(prog.len(), 4);
    }

    // ── test_builder_register_via_builder ────────────────────────────────
    #[test]
    fn test_builder_register_via_builder() {
        let mut b = ProgramBuilder::new();
        let r1 = b.alloc_reg();
        let r2 = b.alloc_reg();
        let block = b.alloc_regs(4);
        assert_eq!(r1, 1);
        assert_eq!(r2, 2);
        assert_eq!(block, 3);
        assert_eq!(b.register_count(), 6);

        // Temp allocation.
        let t1 = b.alloc_temp();
        assert_eq!(t1, 7);
        b.free_temp(t1);
        let t2 = b.alloc_temp();
        assert_eq!(t2, t1); // reused
    }

    // ── test_resolve_label_to_specific_address ──────────────────────────
    #[test]
    fn test_resolve_label_to_specific_address() {
        let mut b = ProgramBuilder::new();
        let label = b.emit_label();
        let jump_addr = b.emit_jump_to_label(Opcode::Goto, 0, 0, label, P4::None, 0);
        b.emit_op(Opcode::Noop, 0, 0, 0, P4::None, 0);
        b.emit_op(Opcode::Noop, 0, 0, 0, P4::None, 0);

        // Resolve to a specific address (not current).
        b.resolve_label_to(label, 42);
        assert_eq!(b.op_at(jump_addr).unwrap().p2, 42);
    }

    // ── test_empty_program_finishes ─────────────────────────────────────
    #[test]
    fn test_empty_program_finishes() {
        let b = ProgramBuilder::new();
        let prog = b.finish().unwrap();
        assert!(prog.is_empty());
        assert_eq!(prog.register_count(), 0);
    }

    // ── test_unreferenced_unresolved_label_ok ───────────────────────────
    #[test]
    fn test_unreferenced_unresolved_label_ok() {
        // A label that was created but never referenced or resolved should
        // not cause an error (it's unused, not a dangling reference).
        let mut b = ProgramBuilder::new();
        let _label = b.emit_label();
        b.emit_op(Opcode::Halt, 0, 0, 0, P4::None, 0);
        let prog = b.finish().unwrap();
        assert_eq!(prog.len(), 1);
    }

    // ── PRAGMA handling (bd-iwu.5) ───────────────────────────────────────

    #[cfg(not(target_arch = "wasm32"))]
    use std::fs;

    use fsqlite_ast::Statement;
    use fsqlite_error::FrankenError;
    use fsqlite_mvcc::{BeginKind, MvccError, TransactionManager};
    use fsqlite_parser::Parser;
    use fsqlite_types::{CommitSeq, ObjectId, Oti, PageData, PageNumber, PageSize};
    use fsqlite_wal::{
        DEFAULT_RAPTORQ_REPAIR_SYMBOLS, WalFecGroupMeta, WalFecGroupMetaInit, WalFecGroupRecord,
        WalFecRecoveryOutcome, WalFrameCandidate, WalSalts, append_wal_fec_group,
        build_source_page_hashes, generate_wal_fec_repair_symbols,
        recover_wal_fec_group_with_decoder, scan_wal_fec,
    };
    #[cfg(not(target_arch = "wasm32"))]
    use tempfile::tempdir;

    fn parse_pragma(sql: &str) -> std::result::Result<fsqlite_ast::PragmaStatement, String> {
        let mut p = Parser::from_sql(sql);
        let stmt = p.parse_statement().expect("parse statement");
        match stmt {
            Statement::Pragma(p) => Ok(p),
            other => Err(format!("expected PRAGMA, got: {other:?}")),
        }
    }

    fn test_page(first_byte: u8) -> PageData {
        let mut page = PageData::zeroed(PageSize::DEFAULT);
        page.as_bytes_mut()[0] = first_byte;
        page
    }

    fn make_source_pages(seed: u8, k_source: u32) -> Vec<Vec<u8>> {
        let page_len = usize::try_from(PageSize::DEFAULT.get()).expect("page size fits usize");
        (0..k_source)
            .map(|idx| {
                let idx_u8 = u8::try_from(idx).expect("test k_source fits u8");
                let mut page = vec![seed.wrapping_add(idx_u8); page_len];
                page[0] = idx_u8;
                page
            })
            .collect()
    }

    fn make_wal_fec_group(
        start_frame_no: u32,
        r_repair: u8,
        seed: u8,
    ) -> (WalFecGroupRecord, Vec<Vec<u8>>) {
        let k_source = 5_u32;
        let source_pages = make_source_pages(seed, k_source);
        let page_size = PageSize::DEFAULT.get();
        let source_hashes = build_source_page_hashes(&source_pages);
        let page_numbers = (0..k_source).map(|i| 10 + i).collect::<Vec<_>>();
        let oti = Oti {
            f: u64::from(k_source) * u64::from(page_size),
            al: 1,
            t: page_size,
            z: 1,
            n: 1,
        };
        let meta = WalFecGroupMeta::from_init(WalFecGroupMetaInit {
            wal_salt1: 0xA11C_E001,
            wal_salt2: 0xA11C_E002,
            start_frame_no,
            end_frame_no: start_frame_no + (k_source - 1),
            db_size_pages: 256,
            page_size,
            k_source,
            r_repair: u32::from(r_repair),
            oti,
            object_id: ObjectId::from_bytes([seed; 16]),
            page_numbers,
            source_page_xxh3_128: source_hashes,
        })
        .expect("meta");
        let repair_symbols =
            generate_wal_fec_repair_symbols(&meta, &source_pages).expect("symbols");
        (
            WalFecGroupRecord::new(meta, repair_symbols).expect("group"),
            source_pages,
        )
    }

    #[test]
    fn test_pragma_serializable_query_returns_current_setting() {
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);

        let stmt = parse_pragma("PRAGMA fsqlite.serializable").expect("parse pragma");
        let out = pragma::apply(&mut mgr, &stmt).unwrap();
        assert_eq!(out, pragma::PragmaOutput::Bool(true));
    }

    #[test]
    fn test_connection_pragma_differential_views_default_query_returns_false() {
        let mut state = pragma::ConnectionPragmaState::default();

        let stmt = parse_pragma("PRAGMA fsqlite_differential_views").expect("parse pragma");
        let out = pragma::apply_connection_pragma(&mut state, &stmt).expect("query pragma");
        assert_eq!(out, pragma::PragmaOutput::Bool(false));
    }

    #[test]
    fn test_connection_pragma_differential_views_set_and_query_across_aliases() {
        let mut state = pragma::ConnectionPragmaState::default();

        let set_on = parse_pragma("PRAGMA fsqlite.differential_views = ON").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &set_on).expect("set pragma"),
            pragma::PragmaOutput::Bool(true)
        );
        assert!(state.differential_views.is_enabled());

        let query = parse_pragma("PRAGMA fsqlite_differential_views").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &query).expect("query pragma"),
            pragma::PragmaOutput::Bool(true)
        );
    }

    #[test]
    fn test_connection_pragma_differential_views_rejects_non_boolean_values() {
        let mut state = pragma::ConnectionPragmaState::default();

        let stmt = parse_pragma("PRAGMA fsqlite_differential_views = 2").expect("parse pragma");
        assert!(matches!(
            pragma::apply_connection_pragma(&mut state, &stmt),
            Err(FrankenError::TypeMismatch { .. })
        ));
    }

    #[test]
    fn test_connection_pragma_query_only_set_and_query() {
        let mut state = pragma::ConnectionPragmaState::default();

        let query = parse_pragma("PRAGMA query_only").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &query).expect("query pragma"),
            pragma::PragmaOutput::Int(0)
        );

        let set_on = parse_pragma("PRAGMA query_only = ON").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &set_on).expect("set pragma"),
            pragma::PragmaOutput::Int(1)
        );
        assert!(state.query_only);

        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &query).expect("query pragma"),
            pragma::PragmaOutput::Int(1)
        );
    }

    #[test]
    fn test_connection_pragma_journal_size_limit_set_and_query() {
        let mut state = pragma::ConnectionPragmaState::default();

        // bd-yoa57: default is -1 (no limit), and the pragma is RECOGNIZED
        // (not silently Unsupported).
        let query = parse_pragma("PRAGMA journal_size_limit").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &query).expect("query pragma"),
            pragma::PragmaOutput::Int(-1)
        );

        // Setting a non-negative byte limit stores and reports it.
        let set = parse_pragma("PRAGMA journal_size_limit = 32768").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &set).expect("set pragma"),
            pragma::PragmaOutput::Int(32768)
        );
        assert_eq!(state.journal_size_limit, 32768);
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &query).expect("query pragma"),
            pragma::PragmaOutput::Int(32768)
        );

        // A negative value means "no limit" and is stored verbatim (NOT clamped
        // to 0, unlike page-count limits like wal_autocheckpoint).
        let set_neg = parse_pragma("PRAGMA journal_size_limit = -1").expect("parse pragma");
        assert_eq!(
            pragma::apply_connection_pragma(&mut state, &set_neg).expect("set pragma"),
            pragma::PragmaOutput::Int(-1)
        );
        assert_eq!(state.journal_size_limit, -1);
    }

    #[test]
    fn test_connection_pragma_query_only_rejects_non_boolean_values() {
        let mut state = pragma::ConnectionPragmaState::default();

        let stmt = parse_pragma("PRAGMA query_only = 2").expect("parse pragma");
        assert!(matches!(
            pragma::apply_connection_pragma(&mut state, &stmt),
            Err(FrankenError::TypeMismatch { .. })
        ));
    }

    fn apply_sql(state: &mut pragma::ConnectionPragmaState, sql: &str) -> pragma::PragmaOutput {
        let stmt = parse_pragma(sql).expect("parse pragma");
        pragma::apply_connection_pragma(state, &stmt).expect("apply pragma")
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn test_connection_pragma_cache_size_numeric_oracle() {
        use pragma::PragmaOutput::Int;

        let oracle = rusqlite::Connection::open_in_memory().expect("SQLite oracle");
        oracle
            .execute_batch("CREATE TEMP TABLE cache_argument_probe(x);")
            .expect("TEMP schema");
        let mut state = pragma::ConnectionPragmaState::default();
        for schema in ["main", "temp"] {
            for name in ["cache_size", "default_cache_size"] {
                for value in [
                    "0",
                    "8",
                    "-8",
                    "2147483647",
                    "2147483648",
                    "-2147483648",
                    "-2147483649",
                    "9223372036854775808",
                    "-9223372036854775809",
                    "'123abc'",
                    "'123_45'",
                    "'123.45'",
                    "'123e3'",
                    "' 123'",
                    "'\t123'",
                    "'123 '",
                    "'+123abc'",
                    "'-123abc'",
                    "'--123'",
                    "'0x10'",
                    "'-0x10'",
                    "'+0x10'",
                    "0x10",
                    "+0x10",
                    "-0x10",
                    "0x7fffffff",
                    "0x80000000",
                    "0xffffffff",
                    "0x100000000",
                    "'0x0000000010g'",
                    "'0xg'",
                    "'0x8000000000000000'",
                    "'00000000000000000000001'",
                    "'2147483648x'",
                    "'-2147483648x'",
                    "'2147483647x'",
                    "1.5",
                    "1e3",
                    "1E-3",
                    "+ 1.9",
                    "- 1.9",
                    ".5",
                    "-.5",
                    "abc",
                    "TRUE",
                    "FALSE",
                    "ON",
                    "OFF",
                ] {
                    let sql = format!("PRAGMA {schema}.{name}={value}");
                    oracle.execute_batch(&sql).expect(&sql);
                    let expected: i64 = oracle
                        .query_row(&format!("PRAGMA {schema}.{name}"), [], |row| row.get(0))
                        .expect("oracle readback");
                    assert_eq!(apply_sql(&mut state, &sql), Int(expected), "{sql}");
                    for observed_schema in ["main", "temp"] {
                        let query = format!("PRAGMA {observed_schema}.cache_size");
                        let expected: i64 = oracle
                            .query_row(&query, [], |row| row.get(0))
                            .expect("oracle effective request");
                        assert_eq!(
                            apply_sql(&mut state, &query),
                            Int(expected),
                            "{sql}: {query}"
                        );
                    }
                    eprintln!(
                        "bead_id=bd-dwjnq.2 event=cache_argument_oracle sqlite={} sql={sql:?} readback={expected}",
                        rusqlite::version()
                    );
                }
            }
        }
    }

    #[test]
    fn test_connection_pragma_default_cache_size_signed_header_readback() {
        use pragma::PragmaOutput::Int;

        for (stored, expected) in [(0, -2000), (-32, 32), (i64::from(i32::MIN), 2_147_483_648)] {
            let mut state = pragma::ConnectionPragmaState {
                default_cache_size: stored,
                temp_default_cache_size: stored,
                ..pragma::ConnectionPragmaState::default()
            };
            assert_eq!(
                apply_sql(&mut state, "PRAGMA main.default_cache_size"),
                Int(expected)
            );
            assert_eq!(
                apply_sql(&mut state, "PRAGMA temp.default_cache_size"),
                Int(expected)
            );
            assert_eq!(
                state.default_cache_size, stored,
                "readback must not rewrite the header"
            );
        }
    }

    #[test]
    fn test_connection_pragma_boolean_readbacks() {
        // GH #282/#278/#262/#281/#283: set/readback surfaces for boolean pragmas.
        use pragma::PragmaOutput::Bool;
        let mut state = pragma::ConnectionPragmaState::default();

        // trusted_schema and automatic_index default ON; the rest default OFF.
        assert_eq!(apply_sql(&mut state, "PRAGMA trusted_schema"), Bool(true));
        assert_eq!(apply_sql(&mut state, "PRAGMA automatic_index"), Bool(true));
        assert_eq!(
            apply_sql(&mut state, "PRAGMA read_uncommitted"),
            Bool(false)
        );
        assert_eq!(apply_sql(&mut state, "PRAGMA cell_size_check"), Bool(false));
        assert_eq!(
            apply_sql(&mut state, "PRAGMA checkpoint_fullfsync"),
            Bool(false)
        );

        // Set then read back each toggle.
        assert_eq!(
            apply_sql(&mut state, "PRAGMA trusted_schema = OFF"),
            Bool(false)
        );
        assert_eq!(apply_sql(&mut state, "PRAGMA trusted_schema"), Bool(false));
        assert_eq!(
            apply_sql(&mut state, "PRAGMA read_uncommitted = ON"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA cell_size_check = 1"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA checkpoint_fullfsync = TRUE"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA automatic_index = 0"),
            Bool(false)
        );
    }

    #[test]
    fn test_connection_pragma_bd_e8ynp_defaults_and_clamping() {
        use pragma::PragmaOutput::{Bool, Int};
        let mut state = pragma::ConnectionPragmaState::default();

        // Defaults verified against SQLite 3.54.1.
        assert_eq!(apply_sql(&mut state, "PRAGMA analysis_limit"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA count_changes"), Bool(false));
        assert_eq!(
            apply_sql(&mut state, "PRAGMA empty_result_callbacks"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA full_column_names"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA short_column_names"),
            Bool(true)
        );
        assert_eq!(apply_sql(&mut state, "PRAGMA fullfsync"), Bool(false));
        assert_eq!(
            apply_sql(&mut state, "PRAGMA legacy_alter_table"),
            Bool(false)
        );

        // analysis_limit parsing and 31-bit masking.
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = 500"),
            Int(500)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = -1"),
            Int(500)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = 'abc'"),
            Int(500)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = '123abc'"),
            Int(500)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = '  42  '"),
            Int(42)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = '0x10'"),
            Int(16)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = 2147483648"),
            Int(0)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = 2147483649"),
            Int(1)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA analysis_limit = 999999999999"),
            Int(1_420_103_679)
        );

        // Flag pragmas accept permissive SQLite flag tokens.
        assert_eq!(
            apply_sql(&mut state, "PRAGMA count_changes = ON"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA short_column_names = OFF"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA legacy_alter_table = yes"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA full_column_names = 1"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA empty_result_callbacks = true"),
            Bool(true)
        );
        assert_eq!(apply_sql(&mut state, "PRAGMA fullfsync = 1"), Bool(true));
    }

    #[test]
    fn test_connection_pragma_locking_mode_readback() {
        // GH #273: locking_mode echoes normal/exclusive (lowercased).
        use pragma::PragmaOutput::Text;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA locking_mode"),
            Text("normal".to_owned())
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA locking_mode = EXCLUSIVE"),
            Text("exclusive".to_owned())
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA locking_mode"),
            Text("exclusive".to_owned())
        );
        // An unrecognized value is ignored; the current mode is echoed unchanged.
        assert_eq!(
            apply_sql(&mut state, "PRAGMA locking_mode = bogus"),
            Text("exclusive".to_owned())
        );
    }

    #[test]
    fn test_connection_pragma_secure_delete_tristate() {
        // GH #277: secure_delete is a tri-state integer (0=OFF, 1=ON, 2=FAST).
        use pragma::PragmaOutput::Int;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = ON"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = FAST"), Int(2));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = OFF"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = 2"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = -1"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = yes"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete = bogus"), Int(0));
    }

    #[test]
    fn test_connection_pragma_secure_delete_numeric_spelling() {
        use pragma::PragmaOutput::Int;
        let mut state = pragma::ConnectionPragmaState::default();
        // Stock SQLite uses the integer prefix of the original token. Parsing
        // and formatting a float first would silently turn requested ON into OFF.
        for (sql, expected) in [
            ("PRAGMA secure_delete=1e-300", 1),
            ("PRAGMA secure_delete=1e309", 1),
            ("PRAGMA secure_delete=+1e-300", 1),
            ("PRAGMA secure_delete=-1e-300", 0),
            ("PRAGMA secure_delete=0x80000000", 0),
            ("PRAGMA secure_delete(1e-300)", 1),
        ] {
            assert_eq!(apply_sql(&mut state, sql), Int(expected), "{sql}");
        }
    }

    #[test]
    fn test_connection_pragma_secure_delete_temp_scope() {
        use pragma::PragmaOutput::Int;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete=FAST"), Int(2));
        // An unopened TEMP database does not inherit an earlier assignment.
        assert_eq!(apply_sql(&mut state, "PRAGMA temp.secure_delete"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA main.secure_delete"), Int(2));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete=ON"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA temp.secure_delete"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA main.secure_delete=OFF"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA temp.secure_delete"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA temp.secure_delete=FAST"), Int(2));
        assert_eq!(apply_sql(&mut state, "PRAGMA main.secure_delete"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA secure_delete=ON"), Int(1));
        assert_eq!(apply_sql(&mut state, "PRAGMA temp.secure_delete"), Int(1));
    }

    #[test]
    fn test_connection_pragma_heap_limits_gh280() {
        // GH #280 / bd-pgdi6: soft_heap_limit / hard_heap_limit are process-global
        // and both forms echo one integer = the value after any mutation. Each
        // scenario below is a separate C SQLite 3.46.1 oracle transcript, so we
        // reset the shared statics to 0/0 between them.
        use pragma::PragmaOutput::Int;
        let mut state = pragma::ConnectionPragmaState::default();

        // Fresh state reads 0/0.
        pragma::reset_heap_limits_for_test();
        assert_eq!(apply_sql(&mut state, "PRAGMA soft_heap_limit"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA hard_heap_limit"), Int(0));

        // hard=10M then soft=50M -> soft clamps down to hard (10M).
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=10000000"),
            Int(10000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit=50000000"),
            Int(10000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit"),
            Int(10000000)
        );

        // hard=50M then soft=10M -> soft stays 10M (below the hard ceiling).
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=50000000"),
            Int(50000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit=10000000"),
            Int(10000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit"),
            Int(10000000)
        );

        // soft=90M then hard=30M -> lowering hard retroactively lowers soft to 30M.
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit=90000000"),
            Int(90000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=30000000"),
            Int(30000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit"),
            Int(30000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit"),
            Int(30000000)
        );

        // soft=-5 is a no-op (negative), reads back 0.
        pragma::reset_heap_limits_for_test();
        assert_eq!(apply_sql(&mut state, "PRAGMA soft_heap_limit=-5"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA soft_heap_limit"), Int(0));

        // soft=80M then soft=0 -> 0 clears the soft limit (no hard in force).
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit=80000000"),
            Int(80000000)
        );
        assert_eq!(apply_sql(&mut state, "PRAGMA soft_heap_limit=0"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA soft_heap_limit"), Int(0));

        // hard=80M then hard=0 -> 0 cannot clear the hard limit; it stays 80M.
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=80000000"),
            Int(80000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=0"),
            Int(80000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit"),
            Int(80000000)
        );

        // A hard limit can never be raised from SQL: hard=40M then hard=90M stays 40M.
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=40000000"),
            Int(40000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA hard_heap_limit=90000000"),
            Int(40000000)
        );

        // A non-numeric argument is a no-op readback (not an error).
        pragma::reset_heap_limits_for_test();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit=70000000"),
            Int(70000000)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA soft_heap_limit='junk'"),
            Int(70000000)
        );

        pragma::reset_heap_limits_for_test();
    }

    #[test]
    fn test_connection_pragma_cache_spill_gh275() {
        // GH #275 / bd-8zi1b: cache_spill bare query = 0 when disabled, else
        // max(cache_pages, szSpill), using SQLite's szExtra=136 per-page
        // overhead for negative KiB budgets.
        use pragma::PragmaOutput::Int;
        let mut default_state = pragma::ConnectionPragmaState::default();
        assert_eq!(apply_sql(&mut default_state, "PRAGMA cache_spill"), Int(483));
        assert_eq!(
            apply_sql(&mut default_state, "PRAGMA cache_spill=-3000"),
            Int(725)
        );
        for (page_size, expected) in [
            (512_u32, 3160_i64),
            (1024, 1765),
            (2048, 937),
            (4096, 483),
            (8192, 245),
            (16384, 123),
            (32768, 62),
            (65536, 31),
        ] {
            assert_eq!(
                pragma::cache_pages_from_size(-2000, page_size),
                expected,
                "page_size={page_size}"
            );
        }

        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_size=1000"), Int(1000));

        // Default: enabled, szSpill=1 -> max(1000, 1) = 1000.
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1000));

        // OFF disables spilling -> bare reads 0 (threshold left intact).
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill=OFF"), Int(0));
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(0));

        // ON re-enables; threshold still 1 -> 1000.
        apply_sql(&mut state, "PRAGMA cache_spill=ON");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1000));

        // Explicit N above cache_pages: readback = N.
        apply_sql(&mut state, "PRAGMA cache_spill=1234");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1234));

        // ON does NOT reset the threshold (still 1234).
        apply_sql(&mut state, "PRAGMA cache_spill=ON");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1234));

        // N below cache_pages loses: OFF then =77 (enables + sets 77) -> 1000.
        apply_sql(&mut state, "PRAGMA cache_spill=OFF");
        apply_sql(&mut state, "PRAGMA cache_spill=77");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1000));

        // Negative threshold is a KiB budget -> ~1 page, loses to cache_pages.
        apply_sql(&mut state, "PRAGMA cache_spill=-5");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(1000));

        // cache_size drives cache_pages: with szSpill=500 and cache_pages
        // dropped to 100, the threshold now wins.
        apply_sql(&mut state, "PRAGMA cache_spill=500");
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_size=100"), Int(100));
        assert_eq!(apply_sql(&mut state, "PRAGMA cache_spill"), Int(500));
    }

    #[test]
    fn test_connection_pragma_reverse_unordered_selects_gh236() {
        // GH #236: reverse_unordered_selects is a bool-toggle — bare readback
        // echoes 0/1; the codegen effect (reversing unordered scans) is proven
        // end-to-end in the fsqlite-core integration keeper.
        use pragma::PragmaOutput::Bool;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA reverse_unordered_selects"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA reverse_unordered_selects = ON"),
            Bool(true)
        );
        assert!(state.reverse_unordered_selects);
        assert_eq!(
            apply_sql(&mut state, "PRAGMA reverse_unordered_selects"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA reverse_unordered_selects = OFF"),
            Bool(false)
        );
        assert!(!state.reverse_unordered_selects);
    }

    #[test]
    fn test_connection_pragma_ignore_check_constraints_bd_hja9y() {
        use pragma::PragmaOutput::Bool;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints = ON"),
            Bool(true)
        );
        assert!(state.ignore_check_constraints);
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints = 'bogus'"),
            Bool(false)
        );
        assert!(!state.ignore_check_constraints);
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints = YES"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints = NO"),
            Bool(false)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints = 2"),
            Bool(true)
        );
        assert_eq!(
            apply_sql(&mut state, "PRAGMA ignore_check_constraints(0)"),
            Bool(false)
        );
    }

    #[test]
    fn test_connection_pragma_threads_readback() {
        // GH #279 & bd-dwjnq.7: threads reports the stored limit; non-negative
        // sets clamp to 8 and bump `threads_set_count` so Connection binds live
        // auxiliary workers; negative arguments and bare queries leave both
        // `threads` and `threads_set_count` unchanged.
        use pragma::PragmaOutput::Int;
        let mut state = pragma::ConnectionPragmaState::default();
        assert_eq!(state.threads_set_count, 0);
        assert_eq!(apply_sql(&mut state, "PRAGMA threads"), Int(0));
        assert_eq!(state.threads_set_count, 0);
        assert_eq!(apply_sql(&mut state, "PRAGMA threads = 0"), Int(0));
        assert_eq!(state.threads_set_count, 1);
        assert_eq!(apply_sql(&mut state, "PRAGMA threads = 4"), Int(4));
        assert_eq!(state.threads_set_count, 2);
        assert_eq!(apply_sql(&mut state, "PRAGMA threads"), Int(4));
        assert_eq!(state.threads_set_count, 2);
        // Clamps to the stock maximum of 8.
        assert_eq!(apply_sql(&mut state, "PRAGMA threads = 100"), Int(8));
        assert_eq!(state.threads_set_count, 3);
        // A negative argument leaves the current limit and set count unchanged.
        assert_eq!(apply_sql(&mut state, "PRAGMA threads = -1"), Int(8));
        assert_eq!(state.threads_set_count, 3);
    }

    #[test]
    fn test_pragma_serializable_set_and_query() {
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);

        let set_off = parse_pragma("PRAGMA fsqlite.serializable = OFF").expect("parse pragma");
        assert_eq!(
            pragma::apply(&mut mgr, &set_off).unwrap(),
            pragma::PragmaOutput::Bool(false)
        );

        let query = parse_pragma("PRAGMA fsqlite.serializable").expect("parse pragma");
        assert_eq!(
            pragma::apply(&mut mgr, &query).unwrap(),
            pragma::PragmaOutput::Bool(false)
        );
    }

    #[test]
    fn test_pragma_scope_per_connection_via_handler() {
        let mut conn_a = TransactionManager::new(PageSize::DEFAULT);
        let mut conn_b = TransactionManager::new(PageSize::DEFAULT);

        let set_off = parse_pragma("PRAGMA fsqlite.serializable = OFF").expect("parse pragma");
        let _ = pragma::apply(&mut conn_a, &set_off).unwrap();

        let query = parse_pragma("PRAGMA fsqlite.serializable").expect("parse pragma");
        assert_eq!(
            pragma::apply(&mut conn_a, &query).unwrap(),
            pragma::PragmaOutput::Bool(false)
        );
        assert_eq!(
            pragma::apply(&mut conn_b, &query).unwrap(),
            pragma::PragmaOutput::Bool(true)
        );
    }

    #[test]
    fn test_pragma_not_retroactive_to_active_txn_via_handler() {
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);

        let mut txn = mgr.begin(BeginKind::Concurrent).unwrap();
        mgr.write_page(&mut txn, PageNumber::new(1).unwrap(), test_page(0x01))
            .unwrap();
        txn.has_in_rw = true;
        txn.has_out_rw = true;
        assert!(txn.has_dangerous_structure());

        // Flip OFF mid-txn; this must not affect the already-begun transaction.
        let set_off = parse_pragma("PRAGMA fsqlite.serializable = OFF").expect("parse pragma");
        let _ = pragma::apply(&mut mgr, &set_off).unwrap();

        assert_eq!(
            mgr.commit(&mut txn).unwrap_err(),
            MvccError::BusySnapshot,
            "PRAGMA change must not be retroactive to an active txn"
        );
    }

    #[test]
    fn test_e2e_serializable_pragma_switch_changes_behavior() {
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);

        // Run workload with serializable=ON: must abort on dangerous structure.
        let set_on = parse_pragma("PRAGMA fsqlite.serializable = ON").expect("parse pragma");
        let _ = pragma::apply(&mut mgr, &set_on).unwrap();

        let mut txn_on = mgr.begin(BeginKind::Concurrent).unwrap();
        mgr.write_page(&mut txn_on, PageNumber::new(1).unwrap(), test_page(0x10))
            .unwrap();
        txn_on.has_in_rw = true;
        txn_on.has_out_rw = true;
        assert_eq!(
            mgr.commit(&mut txn_on).unwrap_err(),
            MvccError::BusySnapshot,
            "serializable=ON must enforce SSI (abort)"
        );

        // Run the same workload with serializable=OFF: must commit (plain SI).
        let set_off = parse_pragma("PRAGMA fsqlite.serializable = OFF").expect("parse pragma");
        let _ = pragma::apply(&mut mgr, &set_off).unwrap();

        let mut txn_off = mgr.begin(BeginKind::Concurrent).unwrap();
        mgr.write_page(&mut txn_off, PageNumber::new(2).unwrap(), test_page(0x20))
            .unwrap();
        txn_off.has_in_rw = true;
        txn_off.has_out_rw = true;

        let seq = mgr.commit(&mut txn_off).unwrap();
        assert!(
            seq > CommitSeq::ZERO,
            "serializable=OFF must allow write skew"
        );
    }

    #[test]
    fn test_pragma_raptorq_repair_symbols_default_query() {
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);
        let query = parse_pragma("PRAGMA raptorq_repair_symbols").expect("parse query");
        assert_eq!(
            pragma::apply(&mut mgr, &query).expect("query pragma"),
            pragma::PragmaOutput::Int(i64::from(DEFAULT_RAPTORQ_REPAIR_SYMBOLS))
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn test_bd_1hi_12_unit_compliance_gate() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("unit.wal-fec");
        let db_path = dir.path().join("unit.db");
        fs::write(&db_path, vec![0_u8; 100]).expect("seed db header");

        let mut conn_a = TransactionManager::new(PageSize::DEFAULT);
        let mut conn_b = TransactionManager::new(PageSize::DEFAULT);

        let query = parse_pragma("PRAGMA raptorq_repair_symbols").expect("parse query");
        assert_eq!(
            pragma::apply_with_sidecar(&mut conn_a, &query, Some(&sidecar)).expect("query default"),
            pragma::PragmaOutput::Int(i64::from(DEFAULT_RAPTORQ_REPAIR_SYMBOLS))
        );

        let set_max = parse_pragma("PRAGMA raptorq_repair_symbols = 255").expect("parse set max");
        assert_eq!(
            pragma::apply_with_sidecar(&mut conn_a, &set_max, Some(&sidecar)).expect("set max"),
            pragma::PragmaOutput::Int(255)
        );

        let set_too_high =
            parse_pragma("PRAGMA raptorq_repair_symbols = 256").expect("parse set too high");
        assert!(matches!(
            pragma::apply_with_sidecar(&mut conn_a, &set_too_high, Some(&sidecar)),
            Err(FrankenError::OutOfRange { .. })
        ));

        let set_negative =
            parse_pragma("PRAGMA raptorq_repair_symbols = -1").expect("parse set negative");
        assert!(matches!(
            pragma::apply_with_sidecar(&mut conn_a, &set_negative, Some(&sidecar)),
            Err(FrankenError::OutOfRange { .. })
        ));

        let set_non_integer =
            parse_pragma("PRAGMA raptorq_repair_symbols = ON").expect("parse set non-integer");
        assert!(matches!(
            pragma::apply_with_sidecar(&mut conn_a, &set_non_integer, Some(&sidecar)),
            Err(FrankenError::TypeMismatch { .. })
        ));

        let query_new_conn = parse_pragma("PRAGMA raptorq_repair_symbols").expect("parse query");
        assert_eq!(
            pragma::apply_with_sidecar(&mut conn_b, &query_new_conn, Some(&sidecar))
                .expect("query persisted value"),
            pragma::PragmaOutput::Int(255)
        );

        let set_shared = parse_pragma("PRAGMA raptorq_repair_symbols = 7").expect("parse shared");
        let _ = pragma::apply_with_sidecar(&mut conn_a, &set_shared, Some(&sidecar))
            .expect("persist shared setting");
        assert_eq!(
            pragma::apply_with_sidecar(&mut conn_b, &query_new_conn, Some(&sidecar))
                .expect("cross-connection visibility"),
            pragma::PragmaOutput::Int(7)
        );

        let db_bytes = fs::read(&db_path).expect("read db header");
        assert!(
            db_bytes[72..92].iter().all(|&byte| byte == 0),
            "sqlite header reserved bytes must remain untouched"
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn prop_bd_1hi_12_structure_compliance() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("property.wal-fec");
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);
        let query = parse_pragma("PRAGMA raptorq_repair_symbols").expect("parse query");

        for value in 0_u16..=255_u16 {
            let sql = format!("PRAGMA raptorq_repair_symbols = {value}");
            let set_stmt = parse_pragma(&sql).expect("parse set statement");
            assert_eq!(
                pragma::apply_with_sidecar(&mut mgr, &set_stmt, Some(&sidecar)).expect("set value"),
                pragma::PragmaOutput::Int(i64::from(value))
            );
            assert_eq!(
                pragma::apply_with_sidecar(&mut mgr, &query, Some(&sidecar)).expect("query value"),
                pragma::PragmaOutput::Int(i64::from(value))
            );
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_e2e_bd_1hi_12_compliance() {
        let dir = tempdir().expect("tempdir");
        let sidecar = dir.path().join("e2e.wal-fec");
        let mut mgr = TransactionManager::new(PageSize::DEFAULT);

        let set_zero = parse_pragma("PRAGMA raptorq_repair_symbols = 0").expect("parse set 0");
        let _ = pragma::apply_with_sidecar(&mut mgr, &set_zero, Some(&sidecar)).expect("set 0");
        if mgr.raptorq_repair_symbols() > 0 {
            let (group, _) = make_wal_fec_group(1, mgr.raptorq_repair_symbols(), 0x10);
            append_wal_fec_group(&sidecar, &group).expect("append group");
        }
        let after_zero = scan_wal_fec(&sidecar).expect("scan after zero");
        assert!(
            after_zero.groups.is_empty(),
            "N=0 must produce no .wal-fec groups for new commits"
        );

        let set_one = parse_pragma("PRAGMA raptorq_repair_symbols = 1").expect("parse set 1");
        let _ = pragma::apply_with_sidecar(&mut mgr, &set_one, Some(&sidecar)).expect("set 1");
        let (group_r1, _) = make_wal_fec_group(1, mgr.raptorq_repair_symbols(), 0x11);
        append_wal_fec_group(&sidecar, &group_r1).expect("append r=1 group");

        let set_two = parse_pragma("PRAGMA raptorq_repair_symbols = 2").expect("parse set 2");
        let _ = pragma::apply_with_sidecar(&mut mgr, &set_two, Some(&sidecar)).expect("set 2");
        let (group_r2, _) = make_wal_fec_group(6, mgr.raptorq_repair_symbols(), 0x22);
        append_wal_fec_group(&sidecar, &group_r2).expect("append r=2 group");

        let set_four = parse_pragma("PRAGMA raptorq_repair_symbols = 4").expect("parse set 4");
        let _ = pragma::apply_with_sidecar(&mut mgr, &set_four, Some(&sidecar)).expect("set 4");
        let (group_r4, source_pages_r4) =
            make_wal_fec_group(11, mgr.raptorq_repair_symbols(), 0x33);
        append_wal_fec_group(&sidecar, &group_r4).expect("append r=4 group");

        let scan = scan_wal_fec(&sidecar).expect("scan sidecar");
        assert_eq!(scan.groups.len(), 3);
        assert_eq!(scan.groups[0].repair_symbols.len(), 1);
        assert_eq!(scan.groups[1].repair_symbols.len(), 2);
        assert_eq!(scan.groups[2].repair_symbols.len(), 4);
        assert_eq!(scan.groups[1].meta.r_repair, 2);
        assert_eq!(scan.groups[2].meta.r_repair, 4);

        let group_id = group_r4.meta.group_id();
        let wal_salts = WalSalts {
            salt1: group_r4.meta.wal_salt1,
            salt2: group_r4.meta.wal_salt2,
        };
        let k_source = usize::try_from(group_r4.meta.k_source).expect("k fits usize");

        let mut corrupt_three_frames = Vec::new();
        for (idx, page) in source_pages_r4.iter().enumerate() {
            let mut payload = page.clone();
            if idx < 3 {
                payload[0] ^= 0xFF;
            }
            corrupt_three_frames.push(WalFrameCandidate {
                frame_no: group_r4.meta.start_frame_no + u32::try_from(idx).expect("idx fits u32"),
                page_data: payload,
            });
        }
        let expected_pages = source_pages_r4.clone();
        let recovered = recover_wal_fec_group_with_decoder(
            &sidecar,
            group_id,
            wal_salts,
            group_r4.meta.start_frame_no,
            &corrupt_three_frames,
            move |meta: &WalFecGroupMeta, symbols| {
                if symbols.len() < usize::try_from(meta.k_source).expect("k fits usize") {
                    return Err(FrankenError::WalCorrupt {
                        detail: "insufficient symbols".to_owned(),
                    });
                }
                Ok(expected_pages.clone())
            },
        )
        .expect("recover with <=R corruption");
        assert!(
            matches!(recovered, WalFecRecoveryOutcome::Recovered(_)),
            "expected recovered outcome"
        );
        let WalFecRecoveryOutcome::Recovered(group) = recovered else {
            unreachable!("asserted recovered outcome above");
        };
        assert_eq!(group.recovered_pages.len(), k_source);

        let mut corrupt_five_frames = Vec::new();
        for (idx, page) in source_pages_r4.iter().enumerate() {
            let mut payload = page.clone();
            payload[0] ^= 0x55;
            corrupt_five_frames.push(WalFrameCandidate {
                frame_no: group_r4.meta.start_frame_no + u32::try_from(idx).expect("idx fits u32"),
                page_data: payload,
            });
        }
        let truncated = recover_wal_fec_group_with_decoder(
            &sidecar,
            group_id,
            wal_salts,
            group_r4.meta.start_frame_no,
            &corrupt_five_frames,
            |_meta: &WalFecGroupMeta, _symbols| {
                Err(FrankenError::WalCorrupt {
                    detail: "decoder should not be able to recover".to_owned(),
                })
            },
        )
        .expect("recover with >R corruption");
        assert!(matches!(
            truncated,
            WalFecRecoveryOutcome::TruncateBeforeGroup { .. }
        ));
    }
}
