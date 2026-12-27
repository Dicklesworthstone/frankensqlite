//! Coordinator-owned RowId allocator for `BEGIN CONCURRENT` mode (§5.10.1.1).
//!
//! In serialized mode, `OP_NewRowid` uses `max(rowid)+1` because writers hold
//! `WAL_WRITE_LOCK`. In concurrent mode, multiple writers share a snapshot, so
//! a **global per-table allocator** prevents duplicate RowIds.
//!
//! The allocator state lives in the coordinator (§5.9) and is **not** stored in
//! the SQLite file format. Single-process deployments use an in-memory map;
//! multi-process deployments serve reservations over IPC (`ROWID_RESERVE`).
//!
//! bd-hi7qg: the shared tip falls back to `max(rowid)+1` (stock's answer)
//! when that is provably free: no live session holds a claim on the table and
//! no write commit became visible since the allocating transaction's snapshot
//! (see [`ConcurrentRowIdAllocator::allocate_one_above_visible_max`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use foldhash::fast::FixedState;
use fsqlite_types::sync_primitives::{Mutex, MutexGuard, OwnerCell};
use fsqlite_types::{RowId, RowIdMode, SchemaEpoch, TableId};
use tracing::{debug, error, info, warn};

use crate::coordinator_ipc::{RowidReservePayload, RowidReserveResponse};

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// Default range size for range reservations (§5.10.1.1 recommends 32–64).
pub const DEFAULT_RANGE_SIZE: u32 = 64;

/// SQLite error code: database or object is full.
pub const SQLITE_FULL: u32 = 13;

/// SQLite error code: schema changed.
pub const SQLITE_SCHEMA: u32 = 17;

/// One past the positive RowId domain, encoded using the same sentinel as an
/// exact-through-MAX reservation. This is not an available negative rowid.
const EXHAUSTED_NEXT_ROWID: i64 = i64::MIN;

/// Compare allocator tips in allocation order, where exhaustion follows MAX.
/// Signed `max` would revive an exhausted allocator during a floor refresh.
fn max_rowid_tip(left: i64, right: i64) -> i64 {
    if left < 1 || right < 1 {
        EXHAUSTED_NEXT_ROWID
    } else {
        left.max(right)
    }
}

// ---------------------------------------------------------------------------
// Key + per-table state
// ---------------------------------------------------------------------------

/// Composite key for the per-table allocator map.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AllocatorKey {
    pub schema_epoch: SchemaEpoch,
    pub table_id: TableId,
}

/// Per-table allocator state owned by the coordinator.
#[derive(Debug, Clone)]
struct TableAllocatorState {
    /// Next positive rowid, or EXHAUSTED_NEXT_ROWID after the final value.
    next_rowid: i64,
    /// Normal vs AUTOINCREMENT.
    mode: RowIdMode,
    /// High-water mark for AUTOINCREMENT `sqlite_sequence` persistence.
    autoincrement_high_water: i64,
    /// Operation depth on this table: incremented by 1 on every reservation,
    /// session explicit-floor bump, exhaustion observation, or external floor
    /// advance; decremented only when a session proves it owns the entire
    /// contiguous suffix since its mark (`state.depth == mark_depth + ops`).
    ///
    /// Unlike `next_rowid` arithmetic alone, `depth` proves ownership across
    /// arbitrary explicit-rowid jumps (`bump_explicit_floor_for_statement`),
    /// jumps to `EXHAUSTED_NEXT_ROWID`, and sub-tip explicit writes by a
    /// concurrent peer (bd-u65rh / bd-failed-insert-rowid-floor-l53w4).
    depth: u64,
    /// The explicit-rowid run that made this table's latest operation, if any
    /// (bd-w4pr1.13): see [`ExplicitRun`]. Cleared by every other change of
    /// `depth`, so a run is live only while its operation is the table's last.
    run: Option<ExplicitRun>,
}

/// A run of explicit-rowid floor bumps by one session and statement on one
/// table with no other operation between them (bd-w4pr1.13): a bulk INSERT
/// with explicit rowids. The run's first bump is a full operation (a `depth`
/// step, a session op, a claim, a statement mark); every later bump of the
/// run only raises the floor, under the tables lock alone, and is counted as
/// part of that one operation. Every rewind treats the whole run as one
/// operation, which gives the same result as one operation per row: a rewind
/// to a point before the run gives back all of it, and no peer can operate
/// inside it without ending it. The one per-row rewind, of a row discarded by
/// a conflict, restores the floor from [`RunRow`].
#[derive(Debug, Clone, Copy)]
struct ExplicitRun {
    session_id: u64,
    statement: u64,
    /// `TableAllocatorState::depth` right after the run's first bump.
    depth: u64,
    /// The run's latest bump after its first, with the floor just before it.
    last: Option<RunRow>,
}

/// One later bump of an [`ExplicitRun`]: the explicit rowid and the floor the
/// table had just before it, for
/// [`ConcurrentRowIdAllocator::rewind_unlanded_explicit`].
#[derive(Debug, Clone, Copy)]
struct RunRow {
    rowid: i64,
    prior_next_rowid: i64,
    prior_high_water: i64,
}

impl TableAllocatorState {
    /// Whether the next explicit bump by `session_id` in `statement` extends
    /// this table's live run: the run is that statement's and no operation
    /// changed the table since it began.
    #[inline]
    fn continues_run(&self, session_id: u64, statement: u64) -> bool {
        self.run.is_some_and(|run| {
            run.session_id == session_id && run.statement == statement && run.depth == self.depth
        })
    }

    /// End the session's run on this table, if it has one.
    fn end_run_of(&mut self, session_id: u64) {
        if self.run.is_some_and(|run| run.session_id == session_id) {
            self.run = None;
        }
    }

    /// Raise the state to the floor `derived` (a [`Self::new`] from the
    /// table's largest rowid) describes: the next rowid and an AUTOINCREMENT
    /// high-water never fall. Returns `true` if either watermark advanced.
    #[inline]
    fn raise_to(&mut self, derived: &Self, mode: RowIdMode) -> bool {
        let prev_next = self.next_rowid;
        let prev_hw = self.autoincrement_high_water;
        self.next_rowid = max_rowid_tip(self.next_rowid, derived.next_rowid);
        self.mode = mode;
        if mode == RowIdMode::AutoIncrement {
            self.autoincrement_high_water = self
                .autoincrement_high_water
                .max(derived.autoincrement_high_water);
        } else {
            self.autoincrement_high_water = 0;
        }
        self.next_rowid != prev_next || self.autoincrement_high_water != prev_hw
    }

    /// Reserve `count` rowids from the tip, returning the range, the
    /// AUTOINCREMENT high-water just before, and the operation depth just
    /// before.
    fn reserve(
        &mut self,
        key: AllocatorKey,
        count: u32,
    ) -> Result<(RangeReservation, i64, u64), RowIdAllocError> {
        let start = self.next_rowid;
        let prior_high_water = self.autoincrement_high_water;
        let prior_depth = self.depth;

        // In concurrent mode, rowids are always in [1, MAX].  If the allocator
        // wrapped past MAX (via `wrapping_add`), `start` becomes negative and
        // we are exhausted.
        if start < 1 {
            error!(
                attempted_next = start,
                max_rowid = RowId::MAX.get(),
                "MAX_ROWID saturation: SQLITE_FULL"
            );
            return Err(RowIdAllocError::Exhausted);
        }

        let count_i64 = i64::from(count);

        // Remaining capacity: how many rowids [start, MAX] are available.
        // Safe because start >= 1 and MAX = i64::MAX.
        let remaining_capacity = RowId::MAX.get() - start + 1;
        if count_i64 > remaining_capacity {
            error!(
                attempted_next = start,
                count,
                remaining_capacity,
                max_rowid = RowId::MAX.get(),
                "MAX_ROWID saturation: SQLITE_FULL"
            );
            return Err(RowIdAllocError::Exhausted);
        }

        // Advance.  When we allocate exactly through MAX, wrapping_add sends
        // next_rowid to i64::MIN, which the `start < 1` guard catches next time.
        self.next_rowid = start.wrapping_add(count_i64);
        self.depth = self.depth.wrapping_add(1);
        self.run = None;

        // Update AUTOINCREMENT high-water (last allocated rowid in range).
        if self.mode == RowIdMode::AutoIncrement {
            let last_in_range = start + (count_i64 - 1);
            self.autoincrement_high_water = self.autoincrement_high_water.max(last_in_range);
        }

        debug!(
            schema_epoch = key.schema_epoch.get(),
            table_id = key.table_id.get(),
            start_rowid = start,
            count,
            next_rowid_after = self.next_rowid,
            "range reservation"
        );

        Ok((
            RangeReservation {
                start_rowid: RowId::new(start),
                count,
            },
            prior_high_water,
            prior_depth,
        ))
    }

    /// Initialise from the durable tip (§5.10.1.1 "Coordinator Initialization").
    fn new(max_committed_rowid: Option<RowId>, sqlite_sequence_seq: i64, mode: RowIdMode) -> Self {
        let max_committed = max_committed_rowid.map_or(0, RowId::get);
        let base = match mode {
            RowIdMode::Normal => max_committed,
            RowIdMode::AutoIncrement => max_committed.max(sqlite_sequence_seq),
        };
        // Saturating at MAX would hand out an already committed identifier.
        // Preserve exhaustion even when the first observation is after reopen.
        let next = base
            .checked_add(1)
            .map_or(EXHAUSTED_NEXT_ROWID, |next| next.max(1));

        info!(
            max_committed_rowid = max_committed,
            sqlite_sequence_seq,
            next_rowid = next,
            source = "durable_tip",
            "allocator init from durable tip"
        );

        let high_water = if mode == RowIdMode::AutoIncrement {
            base.max(0)
        } else {
            0
        };
        Self {
            next_rowid: next,
            mode,
            autoincrement_high_water: high_water,
            depth: 0,
            run: None,
        }
    }
}

/// bd-hi7qg: record a claim of `session_id` on `key` in the claims map.
fn record_claim(
    claims: &mut HashMap<AllocatorKey, Vec<u64>, FixedState>,
    key: AllocatorKey,
    session_id: u64,
) {
    let claimants = claims.entry(key).or_default();
    if claimants.last() != Some(&session_id) && !claimants.contains(&session_id) {
        claimants.push(session_id);
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Error from the concurrent RowId allocator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RowIdAllocError {
    /// RowId space exhausted (`SQLITE_FULL`).
    Exhausted,
    /// Schema epoch mismatch (`SQLITE_SCHEMA`).
    SchemaMismatch {
        requested: SchemaEpoch,
        current: SchemaEpoch,
    },
    /// Table not yet initialised — call `init_table` first.
    NotInitialized(AllocatorKey),
}

impl std::fmt::Display for RowIdAllocError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Exhausted => f.write_str("rowid space exhausted (SQLITE_FULL)"),
            Self::SchemaMismatch { requested, current } => {
                write!(
                    f,
                    "schema epoch mismatch: requested {}, current {} (SQLITE_SCHEMA)",
                    requested.get(),
                    current.get()
                )
            }
            Self::NotInitialized(key) => {
                write!(
                    f,
                    "table allocator not initialized: epoch={}, table={}",
                    key.schema_epoch.get(),
                    key.table_id.get()
                )
            }
        }
    }
}

impl std::error::Error for RowIdAllocError {}

// ---------------------------------------------------------------------------
// Range reservation
// ---------------------------------------------------------------------------

/// A reserved range of RowIds returned to a connection.
///
/// Represents the half-open interval `[start_rowid, start_rowid + count)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RangeReservation {
    /// First rowid in the range (inclusive).
    pub start_rowid: RowId,
    /// Number of rowids in the range.
    pub count: u32,
}

impl RangeReservation {
    /// The last rowid in the range (inclusive), or `None` when the range is
    /// empty or its externally supplied bounds overflow the RowId domain.
    #[must_use]
    pub fn end_rowid_inclusive(&self) -> Option<RowId> {
        let offset = i64::from(self.count.checked_sub(1)?);
        self.start_rowid.get().checked_add(offset).map(RowId::new)
    }
}

// ---------------------------------------------------------------------------
// Per-connection local cache
// ---------------------------------------------------------------------------

/// Per-connection local RowId cache backed by a range reservation.
///
/// Connections draw from this cache to avoid an atomic op per row. When the
/// cache is exhausted, a new range is reserved from the coordinator.
#[derive(Debug, Clone)]
pub struct LocalRowIdCache {
    /// Current position within the reserved range.
    next: i64,
    /// Number of rowids remaining in the cache.
    remaining: u32,
    /// Table key for re-reservation.
    key: AllocatorKey,
}

impl LocalRowIdCache {
    /// Create a new local cache from a range reservation.
    #[must_use]
    pub fn new(reservation: RangeReservation, key: AllocatorKey) -> Self {
        Self {
            next: reservation.start_rowid.get(),
            remaining: reservation.count,
            key,
        }
    }

    /// Create an exhausted local cache for `key`.
    #[must_use]
    pub const fn empty(key: AllocatorKey) -> Self {
        Self {
            next: 1,
            remaining: 0,
            key,
        }
    }

    /// Allocate the next rowid from the local cache.
    ///
    /// Returns `None` if the cache is exhausted (caller should reserve a new range).
    pub fn allocate(&mut self) -> Option<RowId> {
        if self.remaining > 0 {
            let rowid = RowId::new(self.next);
            self.next = self.next.wrapping_add(1);
            self.remaining -= 1;
            Some(rowid)
        } else {
            None
        }
    }

    /// Peek the next rowid that [`Self::allocate`] will return without consuming it.
    #[must_use]
    pub const fn peek_next(&self) -> i64 {
        self.next
    }

    /// Return an immediately-prior unlanded rowid back to the front of the cache.
    #[inline]
    pub fn put_back(&mut self, rowid: i64) {
        debug_assert_eq!(self.next, rowid.wrapping_add(1));
        self.next = rowid;
        self.remaining = self.remaining.saturating_add(1);
    }

    /// Number of remaining rowids in the cache.
    #[must_use]
    pub const fn remaining(&self) -> u32 {
        self.remaining
    }

    /// The allocator key this cache is associated with.
    #[must_use]
    pub const fn key(&self) -> AllocatorKey {
        self.key
    }
}

/// Result of [`ConcurrentRowIdAllocator::allocate_range_above_visible_max`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AllocatedRange {
    /// Reserved half-open range `[start_rowid, start_rowid + count)`.
    pub reservation: RangeReservation,
    /// Table's `autoincrement_high_water` immediately before this reservation.
    pub prior_high_water: i64,
    /// Table's operation `depth` immediately after this reservation.
    pub range_depth: u64,
}

/// Controls whether [`SessionRowIdCache::flush_all_to`] and
/// [`SessionRowIdCache::flush_key_to`] return unused tail rowids to the shared
/// allocator at transaction/savepoint/explicit-bump boundaries. Always `true`
/// in production so solo transactions never leave spurious gaps.
const FLUSH_UNUSED_TAIL_ON_RELEASE: bool = true;

#[derive(Debug, Clone, Copy)]
struct CachedStatementMark {
    statement: u64,
    prior_next: i64,
    prior_remaining: u32,
    prior_range_start: i64,
    prior_range_end: i64,
    prior_high_water: i64,
    prior_range_depth: u64,
    prior_from_batch_range: bool,
    refilled_in_statement: bool,
}

#[derive(Debug, Clone)]
struct CachedTableSlot {
    session_id: u64,
    mode: RowIdMode,
    cache: LocalRowIdCache,
    range_start: i64,
    range_end: i64,
    prior_high_water: i64,
    range_depth: u64,
    from_batch_range: bool,
    stmt_mark_statement: u64,
    stmt_mark: Option<CachedStatementMark>,
}

impl CachedTableSlot {
    #[cold]
    #[inline(never)]
    fn record_stmt_mark(&mut self, statement: u64) {
        self.stmt_mark_statement = statement;
        self.stmt_mark = Some(CachedStatementMark {
            statement,
            prior_next: self.cache.peek_next(),
            prior_remaining: self.cache.remaining(),
            prior_range_start: self.range_start,
            prior_range_end: self.range_end,
            prior_high_water: self.prior_high_water,
            prior_range_depth: self.range_depth,
            prior_from_batch_range: self.from_batch_range,
            refilled_in_statement: false,
        });
    }

    fn flush_unused_to(&mut self, allocator: &ConcurrentRowIdAllocator) {
        let remaining = self.cache.remaining();
        if remaining == 0 {
            return;
        }
        let unused_start = self.cache.peek_next();
        if FLUSH_UNUSED_TAIL_ON_RELEASE {
            allocator.release_unused_tail(
                self.session_id,
                self.cache.key(),
                self.range_start,
                RangeReservation {
                    start_rowid: RowId::new(unused_start),
                    count: remaining,
                },
                self.prior_high_water,
                self.range_depth,
            );
        }
        if let Some(mark) = self.stmt_mark.as_mut()
            && !mark.refilled_in_statement
        {
            // Keep the exact slice this statement already consumed before the
            // flush so a later statement rollback can still return those ids.
            let consumed = unused_start.wrapping_sub(mark.prior_next);
            mark.prior_remaining = u32::try_from(consumed.max(0)).unwrap_or(0);
            mark.prior_range_end = unused_start;
            mark.refilled_in_statement = true;
        }
        self.cache = LocalRowIdCache::empty(self.cache.key());
        self.range_end = unused_start;
    }
}

/// Per-connection session-scoped cache of [`LocalRowIdCache`] ranges (bd-w4pr1.9).
///
/// Eliminates the 3-mutex-per-row tax (`session_reservations + tables + claims`)
/// on bulk implicit-rowid inserts across both single multi-row statements
/// (`INSERT ... SELECT`, multi-row `VALUES`) and multi-statement `BEGIN CONCURRENT`
/// transactions, while keeping 1-row autocommit and 1-row explicit transactions
/// at zero extra commit-lock overhead and zero slot setup (row 1 delegates
/// directly to `allocate_one_above_visible_max` without populating `hot`, and
/// row 2+ reserves `DEFAULT_RANGE_SIZE`).
///
/// Unused tail rowids are returned cleanly via
/// [`ConcurrentRowIdAllocator::release_unused_tail`] before `SAVEPOINT`, `COMMIT`,
/// and interleaved explicit-rowid bumps, preserving 100% stock `max(rowid) + 1`
/// and `AUTOINCREMENT` parity.
#[derive(Debug, Default)]
pub struct SessionRowIdCache {
    /// Session ID of the most recent single-row allocation (adaptive `1 -> 64`
    /// trigger without constructing a `CachedTableSlot` for 1-row txns).
    last_single_session: u64,
    /// Inline fast slot for the most recently touched `(session, table)`.
    /// Single-table transactions never allocate on the heap.
    hot: Option<CachedTableSlot>,
    /// Additional tables touched in the same concurrent transaction.
    overflow: Vec<CachedTableSlot>,
}

impl SessionRowIdCache {
    /// Create an empty session cache.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            last_single_session: 0,
            hot: None,
            overflow: Vec::new(),
        }
    }

    /// Returns `true` when no reserved-range table slots are currently tracked
    /// in this session cache (always `true` for 0-row and 1-row transactions).
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.hot.is_none()
    }

    /// Drop all locally cached ranges without touching the shared allocator
    /// (used right before `rewind_to_mark` / `ROLLBACK` where the shared
    /// allocator rewinds the entire reserved range via its depth proof).
    pub fn clear(&mut self) {
        self.last_single_session = 0;
        self.hot = None;
        self.overflow.clear();
    }

    fn slot_mut(&mut self, session_id: u64, key: AllocatorKey) -> Option<&mut CachedTableSlot> {
        if let Some(hot) = self.hot.as_mut()
            && hot.session_id == session_id
            && hot.cache.key() == key
        {
            return Some(hot);
        }
        self.overflow
            .iter_mut()
            .find(|slot| slot.session_id == session_id && slot.cache.key() == key)
    }

    /// Allocate one implicit rowid for `(session_id, statement, key)`, serving
    /// from the local [`LocalRowIdCache`] without taking any mutex whenever a
    /// valid cached rowid above `visible_max` (and `sqlite_sequence_seq` for
    /// `AUTOINCREMENT`) is available.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn allocate_above_visible_max(
        &mut self,
        allocator: &ConcurrentRowIdAllocator,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
    ) -> Result<RowId, RowIdAllocError> {
        // Inline hot-slot cache hit: zero mutexes, zero hash lookups, ~12 instructions.
        if let Some(hot) = self.hot.as_mut()
            && hot.session_id == session_id
            && hot.cache.key() == key
            && hot.mode == mode
            && hot.cache.remaining() > 0
        {
            let floor_max = if mode == RowIdMode::AutoIncrement {
                visible_max.max(sqlite_sequence_seq)
            } else {
                visible_max
            };
            if hot.cache.peek_next() > floor_max {
                if statement != 0 && hot.stmt_mark_statement != statement {
                    hot.record_stmt_mark(statement);
                }
                if let Some(rowid) = hot.cache.allocate() {
                    return Ok(rowid);
                }
            }
        }
        self.allocate_above_visible_max_slow(
            allocator,
            key,
            visible_max,
            sqlite_sequence_seq,
            mode,
            session_id,
            statement,
            begin_generation,
        )
    }

    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn allocate_above_visible_max_slow(
        &mut self,
        allocator: &ConcurrentRowIdAllocator,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
    ) -> Result<RowId, RowIdAllocError> {
        let floor_max = if mode == RowIdMode::AutoIncrement {
            visible_max.max(sqlite_sequence_seq)
        } else {
            visible_max
        };

        // Discard stale entries if a new session started without explicit clear.
        if let Some(hot) = self.hot.as_ref()
            && hot.session_id != session_id
        {
            self.clear();
        }

        // Zero-slot row-1 fast path: 1-row autocommit and 1-row explicit txns
        // delegate directly to `allocate_one_above_visible_max` without
        // populating `self.hot`, so COMMIT pays zero flush/RefCell overhead.
        if self.hot.is_none() && self.last_single_session != session_id {
            let rowid = allocator.allocate_one_above_visible_max(
                key,
                visible_max,
                sqlite_sequence_seq,
                mode,
                session_id,
                statement,
                begin_generation,
            )?;
            self.last_single_session = session_id;
            return Ok(rowid);
        }

        // Check overflow slot for multi-table transactions and promote it to `hot`.
        if let Some(idx) = self
            .overflow
            .iter()
            .position(|slot| slot.session_id == session_id && slot.cache.key() == key)
        {
            let matched = self.overflow.swap_remove(idx);
            if let Some(prev_hot) = self.hot.replace(matched) {
                self.overflow.push(prev_hot);
            }
            if let Some(hot) = self.hot.as_mut()
                && hot.mode == mode
                && hot.cache.remaining() > 0
                && hot.cache.peek_next() > floor_max
            {
                if statement != 0 && hot.stmt_mark_statement != statement {
                    hot.record_stmt_mark(statement);
                }
                if let Some(rowid) = hot.cache.allocate() {
                    return Ok(rowid);
                }
            }
        }

        // Ensure `self.hot` holds the slot for `(session_id, key)`.
        let is_hot = self
            .hot
            .as_ref()
            .is_some_and(|hot| hot.session_id == session_id && hot.cache.key() == key);
        if !is_hot {
            let fresh = CachedTableSlot {
                session_id,
                mode,
                cache: LocalRowIdCache::empty(key),
                range_start: 0,
                range_end: 0,
                prior_high_water: 0,
                range_depth: 0,
                from_batch_range: false,
                stmt_mark_statement: 0,
                stmt_mark: None,
            };
            if let Some(prev_hot) = self.hot.replace(fresh) {
                self.overflow.push(prev_hot);
            }
        }

        let slot = self.hot.as_mut().expect("hot slot populated");
        if slot.cache.remaining() > 0 {
            // Visible floor or mode advanced past cached tail; return unused tail first.
            slot.flush_unused_to(allocator);
        }

        let allocated = allocator.allocate_range_above_visible_max(
            key,
            visible_max,
            sqlite_sequence_seq,
            mode,
            session_id,
            statement,
            begin_generation,
            DEFAULT_RANGE_SIZE,
        )?;

        if statement != 0 {
            if let Some(mark) = slot.stmt_mark.as_mut()
                && mark.statement == statement
            {
                mark.refilled_in_statement = true;
            } else {
                slot.stmt_mark_statement = statement;
                slot.stmt_mark = Some(CachedStatementMark {
                    statement,
                    prior_next: 0,
                    prior_remaining: 0,
                    prior_range_start: 0,
                    prior_range_end: 0,
                    prior_high_water: 0,
                    prior_range_depth: 0,
                    prior_from_batch_range: false,
                    refilled_in_statement: true,
                });
            }
        } else {
            slot.stmt_mark_statement = 0;
            slot.stmt_mark = None;
        }

        let mut cache = LocalRowIdCache::new(allocated.reservation, key);
        let rowid = cache.allocate().ok_or(RowIdAllocError::Exhausted)?;
        let range_start = allocated.reservation.start_rowid.get();
        let range_end = range_start.wrapping_add(i64::from(allocated.reservation.count));
        slot.mode = mode;
        slot.cache = cache;
        slot.range_start = range_start;
        slot.range_end = range_end;
        slot.prior_high_water = allocated.prior_high_water;
        slot.range_depth = allocated.range_depth;
        slot.from_batch_range = allocated.reservation.count > 1;
        Ok(rowid)
    }

    /// Reclaim a single unlanded implicit rowid (`OR IGNORE`, `ON CONFLICT DO NOTHING`,
    /// `OR FAIL`). Returns it directly into the local cache without taking any mutex
    /// when it was the most recent rowid drawn from a batch reservation; otherwise
    /// delegates to [`ConcurrentRowIdAllocator::rewind_unlanded_one`].
    pub fn rewind_unlanded_one(
        &mut self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        key: AllocatorKey,
        unlanded_rowid: i64,
    ) {
        if unlanded_rowid <= 0 {
            return;
        }
        if let Some(slot) = self.slot_mut(session_id, key)
            && slot.from_batch_range
            && slot.cache.peek_next() == unlanded_rowid.wrapping_add(1)
            && unlanded_rowid >= slot.range_start
        {
            slot.cache.put_back(unlanded_rowid);
            return;
        }
        allocator.rewind_unlanded_one(session_id, key, unlanded_rowid);
    }

    /// Rewind all allocations made by `statement` in `session_id`, restoring
    /// locally cached rowids (including any pre-refill tail) and delegating to
    /// [`ConcurrentRowIdAllocator::rewind_statement`].
    pub fn rewind_statement(
        &mut self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        statement: u64,
    ) {
        if statement == 0 {
            return;
        }
        for slot in self.hot.iter_mut().chain(self.overflow.iter_mut()) {
            if slot.session_id != session_id {
                continue;
            }
            let Some(mark) = slot.stmt_mark else {
                continue;
            };
            if mark.statement != statement {
                continue;
            }
            let key = slot.cache.key();
            slot.cache = if mark.prior_remaining > 0 {
                LocalRowIdCache::new(
                    RangeReservation {
                        start_rowid: RowId::new(mark.prior_next),
                        count: mark.prior_remaining,
                    },
                    key,
                )
            } else {
                LocalRowIdCache::empty(key)
            };
            if mark.refilled_in_statement {
                slot.range_start = mark.prior_range_start;
                slot.range_end = mark.prior_range_end;
                slot.prior_high_water = mark.prior_high_water;
                slot.range_depth = mark.prior_range_depth;
                slot.from_batch_range = mark.prior_from_batch_range;
            }
            slot.stmt_mark_statement = 0;
            slot.stmt_mark = None;
        }
        allocator.rewind_statement(session_id, statement);
    }

    /// Return any unused cached tail for `(session_id, key)` back to `allocator`.
    /// Fast no-op when this session has no tracked slot for `key`. Returns
    /// `true` when a matching slot existed in this session cache.
    #[inline]
    pub fn flush_key_to(
        &mut self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        key: AllocatorKey,
    ) -> bool {
        if self.hot.is_none() {
            return false;
        }
        if let Some(slot) = self.slot_mut(session_id, key) {
            slot.flush_unused_to(allocator);
            return true;
        }
        false
    }

    /// Return all unused cached tails for `session_id` back to `allocator` and
    /// clear the cache (called before `SAVEPOINT` and before `COMMIT` session teardown).
    #[inline]
    pub fn flush_all_to(&mut self, allocator: &ConcurrentRowIdAllocator, session_id: u64) {
        if self.hot.is_none() {
            self.last_single_session = 0;
            return;
        }
        if let Some(hot) = self.hot.as_mut()
            && hot.session_id == session_id
        {
            hot.flush_unused_to(allocator);
        }
        for slot in &mut self.overflow {
            if slot.session_id == session_id {
                slot.flush_unused_to(allocator);
            }
        }
        self.clear();
    }
}

/// Connection-scoped cell wrapping [`SessionRowIdCache`] with lock-free
/// `has_ranges` + `last_single_session` fast gates (bd-w4pr1.9).
///
/// 1-row autocommit and 1-row explicit transactions bypass the lock completely
/// on both allocation (`allocate_one_above_visible_max`) and commit teardown
/// (`has_ranges() == false`), paying no lock and no slot setup.
///
/// One connection uses it at a time; it is `Sync` only so the connection that
/// owns it can move between threads (bd-a85uz). The gates are relaxed atomics
/// (plain loads and stores on x86-64), and the cache is an [`OwnerCell`],
/// whose conflicting borrow fails loudly as the `RefCell` it replaces did.
#[derive(Debug, Default)]
pub struct SharedSessionRowIdCache {
    has_ranges: AtomicBool,
    last_single_session: AtomicU64,
    inner: OwnerCell<SessionRowIdCache>,
}

impl SharedSessionRowIdCache {
    /// Create an empty shared session rowid cache.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            has_ranges: AtomicBool::new(false),
            last_single_session: AtomicU64::new(0),
            inner: OwnerCell::new(SessionRowIdCache::new()),
        }
    }

    /// Returns `true` iff at least one reserved-range slot (`count > 1`) is
    /// currently cached (always `false` for 0-row and 1-row transactions).
    #[inline]
    #[must_use]
    pub fn has_ranges(&self) -> bool {
        self.has_ranges.load(Ordering::Relaxed)
    }

    #[inline]
    #[track_caller]
    fn inner(&self) -> MutexGuard<'_, SessionRowIdCache> {
        self.inner.borrow_mut()
    }

    #[inline]
    fn last_single_session(&self) -> u64 {
        self.last_single_session.load(Ordering::Relaxed)
    }

    #[inline]
    fn set_last_single_session(&self, session_id: u64) {
        self.last_single_session
            .store(session_id, Ordering::Relaxed);
    }

    #[inline]
    fn set_has_ranges(&self, has_ranges: bool) {
        self.has_ranges.store(has_ranges, Ordering::Relaxed);
    }

    /// Allocate one implicit rowid through the zero-borrow row-1 fast path or
    /// cached 64-rowid range path.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub fn allocate_above_visible_max(
        &self,
        allocator: &ConcurrentRowIdAllocator,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
    ) -> Result<RowId, RowIdAllocError> {
        if !self.has_ranges() && self.last_single_session() != session_id {
            let rowid = allocator.allocate_one_above_visible_max(
                key,
                visible_max,
                sqlite_sequence_seq,
                mode,
                session_id,
                statement,
                begin_generation,
            )?;
            self.set_last_single_session(session_id);
            return Ok(rowid);
        }
        let mut inner = self.inner();
        if !self.has_ranges() {
            inner.last_single_session = self.last_single_session();
        }
        let res = inner.allocate_above_visible_max(
            allocator,
            key,
            visible_max,
            sqlite_sequence_seq,
            mode,
            session_id,
            statement,
            begin_generation,
        );
        if !self.has_ranges() && !inner.is_empty() {
            self.set_has_ranges(true);
        }
        res
    }

    /// Reclaim an unlanded implicit rowid, skipping the lock completely when
    /// no batch ranges are active.
    #[inline]
    pub fn rewind_unlanded_one(
        &self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        key: AllocatorKey,
        unlanded_rowid: i64,
    ) {
        if !self.has_ranges() {
            allocator.rewind_unlanded_one(session_id, key, unlanded_rowid);
            return;
        }
        self.inner()
            .rewind_unlanded_one(allocator, session_id, key, unlanded_rowid);
    }

    /// Rewind all allocations for `statement`, skipping the lock when no batch
    /// ranges are active.
    #[inline]
    pub fn rewind_statement(
        &self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        statement: u64,
    ) {
        if !self.has_ranges() {
            allocator.rewind_statement(session_id, statement);
            return;
        }
        self.inner()
            .rewind_statement(allocator, session_id, statement);
    }

    /// Flush any unused cached tail for `(session_id, key)`. Returns `true` if
    /// a matching batch slot existed in this cache.
    #[inline]
    pub fn flush_key_to(
        &self,
        allocator: &ConcurrentRowIdAllocator,
        session_id: u64,
        key: AllocatorKey,
    ) -> bool {
        if !self.has_ranges() {
            return false;
        }
        self.inner().flush_key_to(allocator, session_id, key)
    }

    /// Flush all unused cached tails for `session_id` and clear the cache.
    /// Zero-cost no-op when `has_ranges()` is `false`.
    #[inline]
    pub fn flush_all_to(&self, allocator: &ConcurrentRowIdAllocator, session_id: u64) {
        if !self.has_ranges() {
            return;
        }
        self.flush_all_to_slow(allocator, session_id);
    }

    #[cold]
    #[inline(never)]
    fn flush_all_to_slow(&self, allocator: &ConcurrentRowIdAllocator, session_id: u64) {
        self.inner().flush_all_to(allocator, session_id);
        self.set_last_single_session(0);
        self.set_has_ranges(false);
    }

    /// Drop all locally cached ranges without touching the shared allocator.
    #[inline]
    pub fn clear(&self) {
        if !self.has_ranges() {
            return;
        }
        self.clear_slow();
    }

    #[cold]
    #[inline(never)]
    fn clear_slow(&self) {
        self.inner().clear();
        self.set_last_single_session(0);
        self.set_has_ranges(false);
    }
}

// ---------------------------------------------------------------------------
// Coordinator-owned allocator
// ---------------------------------------------------------------------------

/// Coordinator-owned concurrent RowId allocator (§5.10.1.1).
///
/// Thread-safe. Maintains a per-`(SchemaEpoch, TableId)` allocator map.
/// Used by both in-process connections and cross-process IPC.
#[derive(Debug)]
pub struct ConcurrentRowIdAllocator {
    /// Current durable schema epoch (for cross-process validation), as the
    /// raw `SchemaEpoch` value. An atomic, not a mutex: every insert into a
    /// file-backed table reads it, and only a newer epoch writes it
    /// (bd-i3csr.4).
    current_epoch: AtomicU64,
    /// Per-table allocator states. Both maps hash with foldhash, not std's
    /// SipHash: every insert into a file-backed table looks its key up, and
    /// the keys are the engine's own (schema epoch, root page), so flooding
    /// resistance buys nothing here (bd-i3csr.4 lever F2).
    tables: Mutex<HashMap<AllocatorKey, TableAllocatorState, FixedState>>,
    /// bd-gh-147 (GH #147): per-`(session, table)` count of rowids this session
    /// has reserved-and-not-yet-rolled-back. Enables a provably-safe savepoint
    /// rewind: on `ROLLBACK TO`, the shared allocator's `next_rowid` is rewound
    /// only when this session reserved the entire contiguous tail since the
    /// savepoint (so no other writer's committed id is ever reissued). A
    /// concurrent writer that intervened leaves the gap intact (§5.10.1.1).
    session_reservations: Mutex<HashMap<(u64, AllocatorKey), SessionReservations, FixedState>>,
    /// bd-hi7qg: per table, the live sessions holding a claim on it: a rowid
    /// they reserved there or a row they insert (explicit or allocated). Their
    /// rows are invisible to every other transaction, so while one holds a
    /// claim the table's `next_rowid` never falls. 0 stands for reservations
    /// made without a session (IPC, standalone callers), which never end.
    /// Kept apart from `tables` so the per-row floor raise of a bulk insert
    /// touches only its state. Lock order: `tables`, then `claims`.
    claims: Mutex<HashMap<AllocatorKey, Vec<u64>, FixedState>>,
    /// bd-hi7qg: the database's count of in-process write commits, bumped
    /// after each commit is physically visible (the core's
    /// `concurrent_write_generation`, bd-11sz4). A transaction whose BEGIN
    /// sample still equals it has seen every committed row.
    write_generation: Arc<AtomicU64>,
    /// Linearizable non-empty hints updated only while holding the matching
    /// mutex (`session_reservations`, `tables`, `claims`). Lets `clear_session`
    /// skip all three mutex locks on transactions that never touched the
    /// allocator (bd-ih8ak Lever 2).
    session_reservations_nonempty: AtomicBool,
    tables_nonempty: AtomicBool,
    active_runs_nonempty: AtomicBool,
    claims_nonempty: AtomicBool,
}

/// Snapshot of a table's allocator state just before an operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PriorTableState {
    /// The table had no entry in `tables` before this operation; rewinding back
    /// to this state removes the entry so the next insert re-derives the tip
    /// from the table's live `max(rowid)` and `sqlite_sequence`.
    Absent,
    /// The table already existed in `tables` at `(next_rowid, high_water, depth)`.
    Present {
        next_rowid: i64,
        high_water: i64,
        depth: u64,
    },
}

impl PriorTableState {
    const fn depth(self) -> u64 {
        match self {
            Self::Absent => 0,
            Self::Present { depth, .. } => depth,
        }
    }
}

/// The session's most recent single-row operation on a table, used by
/// [`ConcurrentRowIdAllocator::rewind_unlanded_one`] and
/// [`ConcurrentRowIdAllocator::rewind_unlanded_explicit`] when a provisional
/// row is discarded by a constraint or secondary-index conflict.
#[derive(Debug, Clone, Copy)]
struct LastSessionOp {
    rowid: i64,
    is_explicit: bool,
    prior: PriorTableState,
}

/// One session's tracked allocations and explicit-rowid bumps on one table
/// (bd-gh-147, bd-8a8pr, bd-u65rh).
#[derive(Debug, Clone, Copy)]
struct SessionReservations {
    /// Number of un-rewound operations (implicit reservations and explicit
    /// floor bumps) this session has contributed to `TableAllocatorState::depth`.
    ops: u64,
    /// Table state just before this session's first un-rewound operation on
    /// the table (when `ops == 0`). When a savepoint or transaction mark had
    /// `sp_ops == 0`, rewinding to `first_prior` reclaims this session's entire
    /// contiguous suffix back to the state immediately before it touched the
    /// table (or removes the entry if this session created it via an explicit
    /// bump).
    first_prior: PriorTableState,
    /// Most recent single-row operation on this table, cleared once consumed
    /// by `rewind_unlanded_one` / `rewind_unlanded_explicit`.
    last_op: Option<LastSessionOp>,
    /// bd-8a8pr / bd-u65rh: `(statement, prior_state, prior_ops)` just before
    /// that statement's first reservation or explicit bump on the table. A
    /// later statement's first operation replaces it, so only the latest
    /// statement can rewind.
    statement: Option<(u64, PriorTableState, u64)>,
}

/// Rewind `tables[key]` to `target` when its operation depth sits exactly
/// `ops_since` steps past `target.depth()`: that proves every mutation on
/// `key` since `target` belongs to the `ops_since` this session is giving
/// back, so no peer's implicit allocation, explicit rowid, or exhaustion
/// observation is ever overwritten. Otherwise the gap stays.
fn rewind_table_to_prior(
    tables: &mut HashMap<AllocatorKey, TableAllocatorState, FixedState>,
    key: AllocatorKey,
    target: PriorTableState,
    ops_since: u64,
) -> bool {
    if ops_since == 0 {
        return false;
    }
    let Some(expected_depth) = target.depth().checked_add(ops_since) else {
        return false;
    };
    let matches = tables
        .get(&key)
        .is_some_and(|state| state.depth == expected_depth);
    if !matches {
        return false;
    }
    match target {
        PriorTableState::Absent => {
            tables.remove(&key);
        }
        PriorTableState::Present {
            next_rowid,
            high_water,
            depth,
        } => {
            if let Some(state) = tables.get_mut(&key) {
                state.next_rowid = next_rowid;
                if state.mode == RowIdMode::AutoIncrement {
                    state.autoincrement_high_water = high_water;
                }
                state.depth = depth;
                state.run = None;
            }
        }
    }
    true
}

/// A savepoint-time mark of the allocator state relevant to one session.
///
/// Taken at `SAVEPOINT` (and at `BEGIN`, bd-gwoit) and consumed by
/// [`ConcurrentRowIdAllocator::rewind_to_mark`] on `ROLLBACK TO` (and on a
/// full `ROLLBACK`). Entries are `(key, prior_state, session_ops)` snapshotted
/// at mark time.
#[derive(Debug, Clone)]
pub struct RowidAllocSavepointMark {
    session_id: u64,
    entries: smallvec::SmallVec<[(AllocatorKey, PriorTableState, u64); 4]>,
}

impl RowidAllocSavepointMark {
    /// The concurrent session this mark was taken for.
    #[must_use]
    pub const fn session_id(&self) -> u64 {
        self.session_id
    }
}

impl ConcurrentRowIdAllocator {
    /// Create a new allocator with the given current schema epoch.
    #[must_use]
    pub fn new(current_epoch: SchemaEpoch) -> Self {
        Self::with_write_generation(current_epoch, Arc::new(AtomicU64::new(0)))
    }

    /// Create an allocator for a database whose in-process write commits
    /// `write_generation` counts (bd-hi7qg): the counter a transaction samples
    /// at BEGIN, before its snapshot binds.
    #[must_use]
    pub fn with_write_generation(
        current_epoch: SchemaEpoch,
        write_generation: Arc<AtomicU64>,
    ) -> Self {
        Self {
            current_epoch: AtomicU64::new(current_epoch.get()),
            tables: Mutex::new(HashMap::with_hasher(FixedState::default())),
            session_reservations: Mutex::new(HashMap::with_hasher(FixedState::default())),
            claims: Mutex::new(HashMap::with_hasher(FixedState::default())),
            write_generation,
            session_reservations_nonempty: AtomicBool::new(false),
            tables_nonempty: AtomicBool::new(false),
            active_runs_nonempty: AtomicBool::new(false),
            claims_nonempty: AtomicBool::new(false),
        }
    }

    fn record_claim_locked(
        &self,
        claims: &mut HashMap<AllocatorKey, Vec<u64>, FixedState>,
        key: AllocatorKey,
        session_id: u64,
    ) {
        record_claim(claims, key, session_id);
        self.claims_nonempty.store(true, Ordering::Release);
    }

    /// Record one depth-advancing operation by `session_id` on `key`, the
    /// table having been at `prior` just before. Called while holding
    /// `session_reservations` (lock order: `session_reservations` -> `tables`
    /// -> `claims`) so mutating `tables` and recording session ownership are
    /// atomic with respect to `mark_savepoint` and `rewind_*`.
    fn note_session_op_locked(
        &self,
        session_reservations: &mut HashMap<(u64, AllocatorKey), SessionReservations, FixedState>,
        session_id: u64,
        key: AllocatorKey,
        prior: PriorTableState,
        last_op: Option<LastSessionOp>,
        statement: u64,
    ) {
        let entry = session_reservations
            .entry((session_id, key))
            .or_insert(SessionReservations {
                ops: 0,
                first_prior: prior,
                last_op,
                statement: None,
            });
        if entry.ops == 0 {
            entry.first_prior = prior;
        }
        entry.last_op = last_op;
        if statement != 0
            && entry
                .statement
                .is_none_or(|(marked, ..)| marked != statement)
        {
            entry.statement = Some((statement, prior, entry.ops));
        }
        entry.ops += 1;
        self.session_reservations_nonempty
            .store(true, Ordering::Release);
    }

    /// Snapshot the allocator state for `session_id` at a `SAVEPOINT` boundary.
    #[must_use]
    pub fn mark_savepoint(&self, session_id: u64) -> RowidAllocSavepointMark {
        if !self.tables_nonempty.load(Ordering::Acquire)
            && !self.session_reservations_nonempty.load(Ordering::Acquire)
        {
            return RowidAllocSavepointMark {
                session_id,
                entries: smallvec::SmallVec::new(),
            };
        }
        let has_reservations = self.session_reservations_nonempty.load(Ordering::Acquire);
        let session_reservations = has_reservations.then(|| self.session_reservations.lock());
        let mut tables = self.tables.lock();
        // bd-w4pr1.13: a bump after the mark is an operation of its own, so a
        // rewind to the mark counts it and gives it back.
        if self.active_runs_nonempty.load(Ordering::Acquire) {
            for state in tables.values_mut() {
                state.end_run_of(session_id);
            }
        }
        let entries = tables
            .iter()
            .map(|(key, state)| {
                let ops = session_reservations
                    .as_ref()
                    .and_then(|res| res.get(&(session_id, *key)))
                    .map_or(0, |reservations| reservations.ops);
                (
                    *key,
                    PriorTableState::Present {
                        next_rowid: state.next_rowid,
                        high_water: state.autoincrement_high_water,
                        depth: state.depth,
                    },
                    ops,
                )
            })
            .collect();
        RowidAllocSavepointMark {
            session_id,
            entries,
        }
    }

    /// Rewind the allocator to `mark` on `ROLLBACK TO` (bd-gh-147, bd-u65rh).
    ///
    /// For each table touched by this session since `mark`, the shared state is
    /// rewound ONLY when the table's operation depth sits exactly
    /// `my_ops_since_mark` past the rewind target's depth. That equality proves
    /// no other writer allocated, bumped an explicit rowid, or observed
    /// exhaustion in between, so the rewind can never reissue or collide with
    /// another writer's id; if a peer intervened the gap is kept. The session's
    /// tracked op count is restored to the mark value either way.
    pub fn rewind_to_mark(&self, mark: &RowidAllocSavepointMark) {
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        // bd-elcjy / bd-u65rh: a table whose first allocation or explicit bump
        // happened AFTER the SAVEPOINT is absent from `mark.entries`. Treat
        // every such table as if the mark captured `first_prior` with zero ops
        // and run it through the identical depth-guarded rewind.
        let marked: HashSet<AllocatorKey> = mark.entries.iter().map(|&(key, ..)| key).collect();
        let absent_entries: Vec<(AllocatorKey, PriorTableState, u64)> = session_reservations
            .iter()
            .filter(|((session, key), _)| *session == mark.session_id && !marked.contains(key))
            .filter(|((_, key), _)| tables.contains_key(key))
            .map(|((_, key), reservations)| (*key, reservations.first_prior, 0))
            .collect();
        for &(key, sp_prior, sp_ops) in mark.entries.iter().chain(absent_entries.iter()) {
            let (current_ops, first_prior) = session_reservations
                .get(&(mark.session_id, key))
                .map_or((0, sp_prior), |reservations| {
                    (reservations.ops, reservations.first_prior)
                });
            let ops_since = current_ops.saturating_sub(sp_ops);
            if ops_since > 0 {
                // When this session had 0 ops on `key` at mark time, every op
                // it performed began at `first_prior` (capturing any peer
                // floor advance, quiescent lowering, or fresh creation that
                // occurred before this session first touched `key`).
                let target = if sp_ops == 0 { first_prior } else { sp_prior };
                rewind_table_to_prior(&mut tables, key, target, ops_since);
            }
            if let Some(state) = tables.get_mut(&key) {
                state.end_run_of(mark.session_id);
            }
            // Every operation since the mark was rolled back — restore the
            // session's tracked count regardless of whether the tip rewound.
            if sp_ops == 0 {
                session_reservations.remove(&(mark.session_id, key));
            } else if let Some(reservations) = session_reservations.get_mut(&(mark.session_id, key))
            {
                reservations.ops = sp_ops;
                reservations.last_op = None;
                reservations.statement = None;
            }
        }
    }

    /// Reclaim a single un-landed implicit rowid `unlanded_rowid` that
    /// `session_id` allocated at the tail of `key` and then discarded (e.g.
    /// `INSERT OR IGNORE` / `ON CONFLICT DO NOTHING` / `ON CONFLICT DO UPDATE`
    /// where the newly-allocated rowid was never stored, or the failing row of
    /// an `OR FAIL` statement). An AUTOINCREMENT table gets it back only when
    /// it is the session's latest operation there, whose prior high-water is
    /// known; callers pass one only for a failed statement, whose
    /// `sqlite_sequence` update stock never runs.
    pub fn rewind_unlanded_one(&self, session_id: u64, key: AllocatorKey, unlanded_rowid: i64) {
        if unlanded_rowid <= 0 {
            return;
        }
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        let Some(reservations) = session_reservations.get_mut(&(session_id, key)) else {
            return;
        };
        if reservations.ops == 0 {
            return;
        }
        let mut rewound = false;
        if let Some(last) = reservations.last_op
            && !last.is_explicit
            && last.rowid == unlanded_rowid
        {
            rewound = rewind_table_to_prior(&mut tables, key, last.prior, 1);
            reservations.last_op = None;
        } else if let Some(state) = tables.get_mut(&key)
            && state.mode == RowIdMode::Normal
            && state.next_rowid == unlanded_rowid.wrapping_add(1)
            && reservations
                .first_prior
                .depth()
                .checked_add(reservations.ops)
                == Some(state.depth)
        {
            state.next_rowid = unlanded_rowid;
            state.depth -= 1;
            state.run = None;
            rewound = true;
        }
        if rewound {
            reservations.ops -= 1;
            if let Some((_, _, stmt_mark_ops)) = reservations.statement
                && reservations.ops == stmt_mark_ops
            {
                reservations.statement = None;
            }
            if reservations.ops == 0 {
                session_reservations.remove(&(session_id, key));
            }
        }
    }

    /// bd-u65rh: reclaim a single provisional explicit-rowid bump on `key`
    /// whose table row was just removed after a secondary-index conflict
    /// (`OR IGNORE` on a normal table, or `OR FAIL` / `OR ABORT` on either
    /// normal or `AUTOINCREMENT` tables).
    ///
    /// On an `AUTOINCREMENT` table, stock burns an explicit rowid discarded by
    /// a succeeding `OR IGNORE` statement (updating `sqlite_sequence`), so
    /// `!statement_failed` leaves the tip and high-water intact there.
    pub fn rewind_unlanded_explicit(
        &self,
        session_id: u64,
        key: AllocatorKey,
        unlanded_rowid: i64,
        statement_failed: bool,
    ) {
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        let Some(reservations) = session_reservations.get_mut(&(session_id, key)) else {
            return;
        };
        if reservations.ops == 0 {
            return;
        }
        // bd-w4pr1.13: a later bump of this session's live run is no
        // operation of its own; give back just its floor raise, the run (and
        // its one operation, which owns the run's earlier rows) stays.
        if let Some(state) = tables.get_mut(&key)
            && let Some(run) = state.run.as_mut()
            && run.session_id == session_id
            && run.depth == state.depth
            && let Some(row) = run.last
            && row.rowid == unlanded_rowid
        {
            if !statement_failed && state.mode == RowIdMode::AutoIncrement {
                return;
            }
            run.last = None;
            state.next_rowid = row.prior_next_rowid;
            if state.mode == RowIdMode::AutoIncrement {
                state.autoincrement_high_water = row.prior_high_water;
            }
            return;
        }
        let Some(last) = reservations.last_op else {
            return;
        };
        if !last.is_explicit || last.rowid != unlanded_rowid {
            return;
        }
        if !statement_failed
            && tables
                .get(&key)
                .is_some_and(|state| state.mode == RowIdMode::AutoIncrement)
        {
            return;
        }
        let rewound = rewind_table_to_prior(&mut tables, key, last.prior, 1);
        reservations.last_op = None;
        if rewound {
            reservations.ops -= 1;
            if let Some((_, _, stmt_mark_ops)) = reservations.statement
                && reservations.ops == stmt_mark_ops
            {
                reservations.statement = None;
            }
            if reservations.ops == 0 {
                session_reservations.remove(&(session_id, key));
            }
        }
    }

    /// bd-8a8pr / bd-u65rh: give back the implicit reservations and explicit
    /// floor bumps the rolled-back statement `statement` made, for every table
    /// where nothing else touched the table since its first operation there
    /// (the same depth proof as [`Self::rewind_to_mark`]). Stock recomputes
    /// `max(rowid) + 1`, so a statement that failed part-way leaves no gap;
    /// neither does this, unless another writer intervened in between. A table
    /// the statement shared with a nested statement keeps the nested
    /// statement's mark instead, and keeps its gap.
    pub fn rewind_statement(&self, session_id: u64, statement: u64) {
        if statement == 0 {
            return;
        }
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        session_reservations.retain(|&(session, key), reservations| {
            if session != session_id {
                return true;
            }
            let Some((marked, mark_prior, mark_ops)) = reservations.statement else {
                return true;
            };
            if marked != statement {
                return true;
            }
            let ops_since = reservations.ops.saturating_sub(mark_ops);
            rewind_table_to_prior(&mut tables, key, mark_prior, ops_since);
            if let Some(state) = tables.get_mut(&key) {
                state.end_run_of(session_id);
            }
            reservations.ops = mark_ops;
            reservations.last_op = None;
            reservations.statement = None;
            mark_ops > 0
        });
    }

    /// Drop all reservation tracking for `session_id` (bd-gh-147). Called when
    /// the session's transaction ends (COMMIT or full ROLLBACK) so the map does
    /// not accumulate dead sessions. It also ends the session's claims
    /// (bd-hi7qg); a committing session calls it after its commit is visible
    /// and the write generation counts it.
    pub fn clear_session(&self, session_id: u64) {
        if self.session_reservations_nonempty.load(Ordering::Acquire) {
            let mut session_reservations = self.session_reservations.lock();
            session_reservations.retain(|&(session, _), _| session != session_id);
            if session_reservations.is_empty() {
                self.session_reservations_nonempty
                    .store(false, Ordering::Release);
            }
        }
        // bd-w4pr1.13: a run's later bumps ride on the claim its first bump
        // recorded, so the run ends with the claim.
        if self.active_runs_nonempty.load(Ordering::Acquire) {
            let mut tables = self.tables.lock();
            let mut any_run = false;
            for state in tables.values_mut() {
                state.end_run_of(session_id);
                any_run |= state.run.is_some();
            }
            if !any_run {
                self.active_runs_nonempty.store(false, Ordering::Release);
            }
        }
        if self.claims_nonempty.load(Ordering::Acquire) {
            let mut claims = self.claims.lock();
            claims.retain(|_, claimants| {
                claimants.retain(|&claimant| claimant != session_id);
                !claimants.is_empty()
            });
            if claims.is_empty() {
                self.claims_nonempty.store(false, Ordering::Release);
            }
        }
    }

    /// Number of live per-`(session, table)` reservation entries.
    ///
    /// bd-elcjy: session ids are monotonic and never recycled, so a finished
    /// concurrent transaction whose entries are not cleared at teardown leaks
    /// here unboundedly. Exposed so a connection-level regression test can
    /// assert the map stays bounded across many transactions.
    #[must_use]
    pub fn session_reservation_len(&self) -> usize {
        self.session_reservations.lock().len()
    }

    /// Initialise (or re-initialise) a table's allocator from the durable tip.
    ///
    /// Called lazily on first use of a `(schema_epoch, table_id)` key, or
    /// after coordinator restart. Idempotent: a later call overwrites the
    /// previous state.
    pub fn init_table(
        &self,
        key: AllocatorKey,
        max_committed_rowid: Option<RowId>,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
    ) {
        let state = TableAllocatorState::new(max_committed_rowid, sqlite_sequence_seq, mode);
        self.tables.lock().insert(key, state);
    }

    /// Ensure a table allocator exists and never regresses below the durable tip.
    ///
    /// This is safe to call repeatedly from multiple concurrent connections.
    /// If the allocator already exists, the next rowid and AUTOINCREMENT
    /// high-water mark are advanced monotonically rather than reset.
    pub fn ensure_table_floor(
        &self,
        key: AllocatorKey,
        max_committed_rowid: Option<RowId>,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
    ) {
        let derived = TableAllocatorState::new(max_committed_rowid, sqlite_sequence_seq, mode);
        self.raise_epoch(key);
        let mut tables = self.tables.lock();
        match tables.get_mut(&key) {
            Some(state) => {
                if state.raise_to(&derived, mode) {
                    state.depth = state.depth.wrapping_add(1);
                    state.run = None;
                }
            }
            None => {
                tables.insert(key, derived);
                self.tables_nonempty.store(true, Ordering::Release);
            }
        }
    }

    /// Raise a table's floor past an explicit-rowid write attributed to
    /// `(session_id, statement)` so a failed statement, `ROLLBACK TO`, full
    /// `ROLLBACK`, or secondary-index conflict can safely rewind it when no
    /// peer intervened (bd-u65rh, bd-failed-insert-rowid-floor-l53w4).
    ///
    /// Always advances `TableAllocatorState::depth` (even if `explicit_rowid`
    /// sits below the current tip) so a concurrent peer inserting a sub-tip
    /// explicit rowid blocks an earlier writer from rewinding past that row.
    ///
    /// bd-w4pr1.13: a bump that extends the statement's live [`ExplicitRun`]
    /// on the table (no operation since the run's last bump) raises the floor
    /// under the tables lock alone: the run's first bump already advanced the
    /// depth, recorded the session's operation and statement mark, and the
    /// claim. Every peer allocation still sees the raised floor at once.
    #[allow(clippy::too_many_arguments)]
    pub fn bump_explicit_floor_for_statement(
        &self,
        key: AllocatorKey,
        max_committed_rowid: Option<RowId>,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        explicit_rowid: i64,
    ) {
        let mut derived = TableAllocatorState::new(max_committed_rowid, sqlite_sequence_seq, mode);
        self.raise_epoch(key);
        if statement != 0 {
            let mut tables = self.tables.lock();
            if let Some(state) = tables.get_mut(&key)
                && state.continues_run(session_id, statement)
            {
                let row = RunRow {
                    rowid: explicit_rowid,
                    prior_next_rowid: state.next_rowid,
                    prior_high_water: state.autoincrement_high_water,
                };
                state.raise_to(&derived, mode);
                if let Some(run) = state.run.as_mut() {
                    run.last = Some(row);
                }
                return;
            }
        }
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        let prior = match tables.entry(key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let state = entry.get_mut();
                let prior = PriorTableState::Present {
                    next_rowid: state.next_rowid,
                    high_water: state.autoincrement_high_water,
                    depth: state.depth,
                };
                state.raise_to(&derived, mode);
                state.depth = state.depth.wrapping_add(1);
                state.run = (statement != 0).then_some(ExplicitRun {
                    session_id,
                    statement,
                    depth: state.depth,
                    last: None,
                });
                if statement != 0 {
                    self.active_runs_nonempty.store(true, Ordering::Release);
                }
                prior
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                derived.depth = 1;
                derived.run = (statement != 0).then_some(ExplicitRun {
                    session_id,
                    statement,
                    depth: 1,
                    last: None,
                });
                if statement != 0 {
                    self.active_runs_nonempty.store(true, Ordering::Release);
                }
                entry.insert(derived);
                self.tables_nonempty.store(true, Ordering::Release);
                PriorTableState::Absent
            }
        };
        self.record_claim_locked(&mut self.claims.lock(), key, session_id);
        drop(tables);
        self.note_session_op_locked(
            &mut session_reservations,
            session_id,
            key,
            prior,
            Some(LastSessionOp {
                rowid: explicit_rowid,
                is_explicit: true,
                prior,
            }),
            statement,
        );
    }

    /// Record that `session_id` holds a claim on `key` until it ends
    /// (bd-hi7qg): it is about to write a row there that no other transaction
    /// can see. The engine calls it before an insert that is not an append to
    /// its own cursor's last row; an append follows an insert that claimed.
    /// No table state is needed: a claim only keeps the tip from falling.
    pub fn claim_table(&self, key: AllocatorKey, session_id: u64) {
        self.record_claim_locked(&mut self.claims.lock(), key, session_id);
    }

    /// Reserve up to `requested_count` contiguous rowids for an implicit-rowid
    /// insert by `session_id` (statement `statement`), clamping `requested_count`
    /// to the remaining positive rowid capacity before `RowId::MAX` so near-`MAX`
    /// allocations never fail spuriously (bd-w4pr1.9, bd-6i9c5).
    ///
    /// Preserves bd-hi7qg quiescent lowering (`max(rowid) + 1` when no live
    /// session holds a claim and `write_generation == begin_generation`).
    #[allow(clippy::too_many_arguments)]
    fn allocate_above_visible_max_inner<const SINGLE: bool>(
        &self,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
        requested_count: u32,
    ) -> Result<AllocatedRange, RowIdAllocError> {
        let max_rowid = (visible_max > 0).then(|| RowId::new(visible_max));
        let mut derived = TableAllocatorState::new(max_rowid, sqlite_sequence_seq, mode);
        let floor = derived.next_rowid;
        let floor_high_water = derived.autoincrement_high_water;
        self.raise_epoch(key);
        let mut session_reservations = self.session_reservations.lock();
        let mut tables = self.tables.lock();
        let (state, raised_from) = match tables.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let state = entry.into_mut();
                let prior = PriorTableState::Present {
                    next_rowid: state.next_rowid,
                    high_water: state.autoincrement_high_water,
                    depth: state.depth,
                };
                let is_raised = state.raise_to(&derived, mode);
                if is_raised {
                    state.depth = state.depth.wrapping_add(1);
                    state.run = None;
                }
                (state, is_raised.then_some(prior))
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                self.tables_nonempty.store(true, Ordering::Release);
                derived.depth = 1;
                (entry.insert(derived), Some(PriorTableState::Absent))
            }
        };
        // bd-j0gh6: rows this transaction wrote without the allocator can have
        // raised the floor. Counted as an operation of the session, the raise is
        // undone with them by a ROLLBACK (TO), instead of standing for a peer
        // whose rowids must stay. It is none of the statement: a failed one
        // leaves the rows before it, and the floor above them.
        if let Some(prior) = raised_from {
            self.note_session_op_locked(&mut session_reservations, session_id, key, prior, None, 0);
        }
        // The claim test, the lowering and this session's claim are one step
        // under both locks, so no claim can land between them.
        //
        // bd-eq8pg: an AUTOINCREMENT table falls back the same way, to
        // `max(max(rowid), seq) + 1` with `seq` the counter its
        // `sqlite_sequence` row holds in the caller's view. Stock reads that
        // row at every INSERT, so a counter a rolled-back statement or
        // transaction raised, or one the user lowered or deleted (the
        // `DELETE FROM sqlite_sequence WHERE name = 't'` reset), restarts
        // there. A counter that sqlite_sequence records is never reissued: it
        // is part of the floor.
        let mut claims = self.claims.lock();
        if floor >= 1
            && (state.next_rowid < 1 || state.next_rowid > floor)
            && claims.get(&key).is_none_or(Vec::is_empty)
            && self.write_generation.load(Ordering::Acquire) == begin_generation
        {
            debug!(
                schema_epoch = key.schema_epoch.get(),
                table_id = key.table_id.get(),
                ?mode,
                next_rowid_before = state.next_rowid,
                next_rowid_after = floor,
                "quiescent table: tip back to the floor its rows and sqlite_sequence set"
            );
            state.next_rowid = floor;
            if mode == RowIdMode::AutoIncrement {
                state.autoincrement_high_water = floor_high_water;
            }
        }
        self.record_claim_locked(&mut claims, key, session_id);
        drop(claims);
        let effective_count = if SINGLE {
            1
        } else {
            let requested_count = requested_count.max(1);
            if state.next_rowid >= 1 {
                let remaining_capacity = RowId::MAX.get() - state.next_rowid + 1;
                u32::try_from(remaining_capacity.min(i64::from(requested_count))).unwrap_or(1)
            } else {
                1
            }
        };
        let (reservation, prior_high_water, prior_depth) = state.reserve(key, effective_count)?;
        let range_depth = state.depth;
        drop(tables);
        let prior = PriorTableState::Present {
            next_rowid: reservation.start_rowid.get(),
            high_water: prior_high_water,
            depth: prior_depth,
        };
        let last_op = if SINGLE || reservation.count == 1 {
            Some(LastSessionOp {
                rowid: reservation.start_rowid.get(),
                is_explicit: false,
                prior,
            })
        } else {
            None
        };
        self.note_session_op_locked(
            &mut session_reservations,
            session_id,
            key,
            prior,
            last_op,
            statement,
        );
        Ok(AllocatedRange {
            reservation,
            prior_high_water,
            range_depth,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn allocate_range_above_visible_max(
        &self,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
        requested_count: u32,
    ) -> Result<AllocatedRange, RowIdAllocError> {
        self.allocate_above_visible_max_inner::<false>(
            key,
            visible_max,
            sqlite_sequence_seq,
            mode,
            session_id,
            statement,
            begin_generation,
            requested_count,
        )
    }

    /// Return the unused tail `[unused_range.start_rowid, unused_range.start_rowid + count)`
    /// of a range reservation previously handed to `session_id` on `key` (bd-w4pr1.9).
    ///
    /// Shrinks `next_rowid` and `autoincrement_high_water` in place without altering
    /// `TableAllocatorState::depth` ONLY when `state.depth == range_depth` and
    /// `state.next_rowid == unused_end` (proving no peer or subsequent operation
    /// intervened after this range reservation). Keeping `depth` unchanged preserves
    /// every existing savepoint and statement rewind proof.
    pub fn release_unused_tail(
        &self,
        _session_id: u64,
        key: AllocatorKey,
        range_start: i64,
        unused_range: RangeReservation,
        prior_high_water: i64,
        range_depth: u64,
    ) {
        if unused_range.count == 0 {
            return;
        }
        let unused_start = unused_range.start_rowid.get();
        let unused_end = unused_start.wrapping_add(i64::from(unused_range.count));
        let mut tables = self.tables.lock();
        if let Some(state) = tables.get_mut(&key)
            && state.depth == range_depth
            && state.next_rowid == unused_end
        {
            state.next_rowid = unused_start;
            if state.mode == RowIdMode::AutoIncrement {
                let restored_hw = if unused_start > range_start {
                    prior_high_water.max(unused_start.wrapping_sub(1))
                } else {
                    prior_high_water
                };
                state.autoincrement_high_water = restored_hw;
            }
        }
    }

    /// Allocate one rowid for an implicit-rowid insert by `session_id`
    /// (statement `statement`, as [`Self::allocate_one_for_statement`]),
    /// whose view shows `visible_max` as the table's largest rowid (its own
    /// writes included; 0 for an empty table), after raising the floor to it
    /// as [`Self::ensure_table_floor`] does.
    ///
    /// bd-hi7qg: stock takes `max(rowid) + 1`, so a deleted maximum is
    /// reused. The tip falls back to `visible_max + 1` when every rowid
    /// between is provably free: no live session holds a claim on the table
    /// (their rows are invisible here), and the database's write generation
    /// still equals `begin_generation`, the transaction's sample taken before
    /// its snapshot bound (so no row committed since is missing from
    /// `visible_max`). Otherwise the tip stays and the gap is kept, as before.
    /// bd-eq8pg: on an AUTOINCREMENT table the floor is
    /// `max(visible_max, sqlite_sequence_seq) + 1`, as stock computes it from
    /// the `sqlite_sequence` row it reads at every INSERT; the caller passes
    /// that row's counter as its view shows it.
    #[allow(clippy::too_many_arguments)]
    pub fn allocate_one_above_visible_max(
        &self,
        key: AllocatorKey,
        visible_max: i64,
        sqlite_sequence_seq: i64,
        mode: RowIdMode,
        session_id: u64,
        statement: u64,
        begin_generation: u64,
    ) -> Result<RowId, RowIdAllocError> {
        self.allocate_above_visible_max_inner::<true>(
            key,
            visible_max,
            sqlite_sequence_seq,
            mode,
            session_id,
            statement,
            begin_generation,
            1,
        )
        .map(|allocated| allocated.reservation.start_rowid)
    }

    /// Raise the current epoch to the key's if it is newer: one load when it
    /// is not (every insert), one atomic max when it is.
    #[inline]
    fn raise_epoch(&self, key: AllocatorKey) {
        let epoch = key.schema_epoch.get();
        if epoch > self.current_epoch.load(Ordering::Acquire) {
            self.current_epoch.fetch_max(epoch, Ordering::AcqRel);
        }
    }

    /// Update the current durable schema epoch.
    pub fn set_current_epoch(&self, epoch: SchemaEpoch) {
        self.current_epoch.store(epoch.get(), Ordering::Release);
    }

    /// Get the current durable schema epoch.
    #[must_use]
    pub fn current_epoch(&self) -> SchemaEpoch {
        SchemaEpoch::new(self.current_epoch.load(Ordering::Acquire))
    }

    /// Reserve a range of RowIds for a table.
    ///
    /// The coordinator advances the allocator by `count` even if the caller
    /// later aborts (gaps are permitted and intentional per §5.10.1.1).
    pub fn reserve_range(
        &self,
        key: AllocatorKey,
        count: u32,
    ) -> Result<RangeReservation, RowIdAllocError> {
        self.reserve_range_reporting_prior(key, count, 0)
            .map(|(reservation, _, _)| reservation)
    }

    /// [`Self::reserve_range`] by `claimant` (0 without a session), also
    /// returning the AUTOINCREMENT high-water and operation depth the table had
    /// just before (its tip before is the range's start).
    fn reserve_range_reporting_prior(
        &self,
        key: AllocatorKey,
        count: u32,
        claimant: u64,
    ) -> Result<(RangeReservation, i64, u64), RowIdAllocError> {
        if count == 0 {
            return Ok((
                RangeReservation {
                    start_rowid: RowId::new(1),
                    count: 0,
                },
                0,
                0,
            ));
        }

        let mut tables = self.tables.lock();
        let state = tables
            .get_mut(&key)
            .ok_or(RowIdAllocError::NotInitialized(key))?;
        let reserved = state.reserve(key, count)?;
        // Under the tables lock, so no lowering runs between the reservation
        // and its claim.
        self.record_claim_locked(&mut self.claims.lock(), key, claimant);
        Ok(reserved)
    }

    /// Allocate a single RowId (convenience wrapper over `reserve_range`).
    pub fn allocate_one(&self, key: AllocatorKey) -> Result<RowId, RowIdAllocError> {
        self.reserve_range(key, 1).map(|r| r.start_rowid)
    }

    /// Like [`allocate_one`](Self::allocate_one), but attributes the reservation
    /// to `session_id` so a later `ROLLBACK TO` can safely reclaim it if it is
    /// the contiguous tail (bd-gh-147).
    pub fn allocate_one_for_session(
        &self,
        key: AllocatorKey,
        session_id: u64,
    ) -> Result<RowId, RowIdAllocError> {
        self.allocate_one_for_statement(key, session_id, 0)
    }

    /// Like [`allocate_one_for_session`](Self::allocate_one_for_session), made
    /// by `statement` (non-zero): its first reservation on `key` marks where
    /// [`Self::rewind_statement`] gives the statement's rowids back to
    /// (bd-8a8pr). The mark rides on the locks the reservation takes anyway.
    pub fn allocate_one_for_statement(
        &self,
        key: AllocatorKey,
        session_id: u64,
        statement: u64,
    ) -> Result<RowId, RowIdAllocError> {
        let mut session_reservations = self.session_reservations.lock();
        let (reservation, prior_high_water, prior_depth) =
            self.reserve_range_reporting_prior(key, 1, session_id)?;
        let prior = PriorTableState::Present {
            next_rowid: reservation.start_rowid.get(),
            high_water: prior_high_water,
            depth: prior_depth,
        };
        self.note_session_op_locked(
            &mut session_reservations,
            session_id,
            key,
            prior,
            Some(LastSessionOp {
                rowid: reservation.start_rowid.get(),
                is_explicit: false,
                prior,
            }),
            statement,
        );
        Ok(reservation.start_rowid)
    }

    /// Like [`reserve_range`](Self::reserve_range), attributed to `session_id`.
    pub fn reserve_range_for_session(
        &self,
        key: AllocatorKey,
        count: u32,
        session_id: u64,
    ) -> Result<RangeReservation, RowIdAllocError> {
        if count == 0 {
            return Ok(RangeReservation {
                start_rowid: RowId::new(1),
                count: 0,
            });
        }
        let mut session_reservations = self.session_reservations.lock();
        let (reservation, prior_high_water, prior_depth) =
            self.reserve_range_reporting_prior(key, count, session_id)?;
        let prior = PriorTableState::Present {
            next_rowid: reservation.start_rowid.get(),
            high_water: prior_high_water,
            depth: prior_depth,
        };
        let last_op = (count == 1).then_some(LastSessionOp {
            rowid: reservation.start_rowid.get(),
            is_explicit: false,
            prior,
        });
        self.note_session_op_locked(
            &mut session_reservations,
            session_id,
            key,
            prior,
            last_op,
            0,
        );
        Ok(reservation)
    }

    /// Bump the allocator past an explicit rowid value (§5.10.1.1).
    ///
    /// If a statement inserts an explicit rowid `r`, the allocator's next value
    /// must be at least `r + 1`. This preserves `max(rowid)+1` behaviour and
    /// AUTOINCREMENT's "highest ever" rule under mixed explicit/implicit inserts.
    pub fn bump_explicit(
        &self,
        key: AllocatorKey,
        explicit_rowid: RowId,
    ) -> Result<(), RowIdAllocError> {
        let mut tables = self.tables.lock();
        let state = tables
            .get_mut(&key)
            .ok_or(RowIdAllocError::NotInitialized(key))?;

        let r = explicit_rowid.get();
        let before = state.next_rowid;

        // An explicit rowid needs no allocator space, so it never fails here. An
        // allocator that already wrapped past MAX stays exhausted: implicit
        // rowids keep failing, but explicit inserts into a table holding MAX
        // succeed, as they do in SQLite.
        if state.next_rowid >= 1 && r >= state.next_rowid {
            // wrapping_add(1) at MAX → i64::MIN, caught by `start < 1` guard
            // in reserve_range.
            state.next_rowid = r.wrapping_add(1);
        }

        // Update AUTOINCREMENT high-water for explicit inserts too.
        if state.mode == RowIdMode::AutoIncrement {
            state.autoincrement_high_water = state.autoincrement_high_water.max(r);
        }
        state.depth = state.depth.wrapping_add(1);
        state.run = None;

        let next_after = state.next_rowid;
        drop(tables);

        info!(
            explicit_rowid = r,
            allocator_next_before = before,
            allocator_next_after = next_after,
            "bump-on-explicit-rowid"
        );

        Ok(())
    }

    /// Get the AUTOINCREMENT high-water mark for `sqlite_sequence` persistence.
    ///
    /// The committing transaction MUST update `sqlite_sequence` to at least
    /// this value via a monotone-max `UpdateExpression`.
    #[must_use]
    pub fn autoincrement_high_water(&self, key: &AllocatorKey) -> Option<i64> {
        self.tables
            .lock()
            .get(key)
            .map(|s| s.autoincrement_high_water)
    }

    /// Handle a cross-process `ROWID_RESERVE` IPC request (§5.9.0).
    ///
    /// Validates schema epoch, then delegates to `reserve_range`.
    pub fn handle_rowid_reserve(&self, payload: &RowidReservePayload) -> RowidReserveResponse {
        let current_epoch = self.current_epoch();
        let requested_epoch = SchemaEpoch::new(payload.schema_epoch);

        if requested_epoch != current_epoch {
            warn!(
                requested_epoch = requested_epoch.get(),
                current_epoch = current_epoch.get(),
                "schema epoch mismatch on ROWID_RESERVE"
            );
            return RowidReserveResponse::Err {
                code: SQLITE_SCHEMA,
            };
        }

        let key = AllocatorKey {
            schema_epoch: requested_epoch,
            table_id: TableId::new(payload.table_id),
        };

        match self.reserve_range(key, payload.count) {
            Ok(reservation) => {
                // In concurrent mode, rowids are always positive (≥ 1), so the
                // i64 → u64 cast is safe.
                #[allow(clippy::cast_sign_loss)]
                let start = reservation.start_rowid.get() as u64;
                RowidReserveResponse::Ok {
                    start_rowid: start,
                    count: reservation.count,
                }
            }
            Err(RowIdAllocError::Exhausted | RowIdAllocError::NotInitialized(_)) => {
                RowidReserveResponse::Err { code: SQLITE_FULL }
            }
            Err(RowIdAllocError::SchemaMismatch { .. }) => RowidReserveResponse::Err {
                code: SQLITE_SCHEMA,
            },
        }
    }

    /// Check whether a table allocator has been initialised.
    #[must_use]
    pub fn is_initialized(&self, key: &AllocatorKey) -> bool {
        self.tables.lock().contains_key(key)
    }

    /// Current `next_rowid` for a table (testing / debugging).
    #[must_use]
    pub fn next_rowid(&self, key: &AllocatorKey) -> Option<i64> {
        self.tables.lock().get(key).map(|s| s.next_rowid)
    }
}

// ===========================================================================
// Tests (bd-3t3.11 §5.10.1.1)
// ===========================================================================

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    fn epoch(n: u64) -> SchemaEpoch {
        SchemaEpoch::new(n)
    }

    fn table(n: u32) -> TableId {
        TableId::new(n)
    }

    fn key(e: u64, t: u32) -> AllocatorKey {
        AllocatorKey {
            schema_epoch: epoch(e),
            table_id: table(t),
        }
    }

    #[test]
    fn durable_maximum_starts_exhausted_including_after_restart() {
        for (mode, committed, sequence) in [
            (RowIdMode::Normal, Some(RowId::MAX), 0),
            (RowIdMode::AutoIncrement, Some(RowId::MAX), 0),
            (RowIdMode::AutoIncrement, None, i64::MAX),
            (RowIdMode::AutoIncrement, Some(RowId::new(7)), i64::MAX),
        ] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.init_table(k, committed, sequence, mode);
            assert_eq!(alloc.next_rowid(&k), Some(EXHAUSTED_NEXT_ROWID));
            assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
            assert_eq!(alloc.reserve_range(k, 64), Err(RowIdAllocError::Exhausted));
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(i64::MAX));
            }
        }
    }

    #[test]
    fn floor_refresh_cannot_revive_an_exhausted_allocator() {
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            for explicit in [false, true] {
                let alloc = ConcurrentRowIdAllocator::new(epoch(1));
                let k = key(1, 1);
                alloc.init_table(k, Some(RowId::new(i64::MAX - 1)), 0, mode);
                if explicit {
                    alloc.bump_explicit(k, RowId::MAX).unwrap();
                } else {
                    assert_eq!(alloc.allocate_one(k).unwrap(), RowId::MAX);
                }
                // A stale connection can report any earlier durable tip.
                // Even a floor derived from MAX must remain terminal.
                for (committed, sequence) in [
                    (None, 0),
                    (Some(RowId::new(10)), 5),
                    (Some(RowId::new(i64::MAX - 1)), i64::MAX - 1),
                    (Some(RowId::MAX), i64::MAX),
                ] {
                    alloc.ensure_table_floor(k, committed, sequence, mode);
                    assert_eq!(alloc.next_rowid(&k), Some(EXHAUSTED_NEXT_ROWID));
                    assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
                    if mode == RowIdMode::AutoIncrement {
                        assert_eq!(alloc.autoincrement_high_water(&k), Some(i64::MAX));
                    }
                }
            }
        }
    }

    #[test]
    fn observing_a_durable_maximum_fences_existing_and_ipc_reservations() {
        for (mode, committed, sequence) in [
            (RowIdMode::Normal, Some(RowId::MAX), 0),
            (RowIdMode::AutoIncrement, None, i64::MAX),
        ] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.init_table(k, None, 0, mode);
            assert_eq!(alloc.allocate_one(k).unwrap().get(), 1);
            alloc.ensure_table_floor(k, committed, sequence, mode);
            alloc.ensure_table_floor(k, None, 0, mode);
            let payload = RowidReservePayload {
                txn: crate::coordinator_ipc::WireTxnToken {
                    txn_id: 1,
                    txn_epoch: 1,
                },
                schema_epoch: 1,
                table_id: 1,
                count: 1,
            };
            assert_eq!(
                alloc.handle_rowid_reserve(&payload),
                RowidReserveResponse::Err { code: SQLITE_FULL }
            );
            assert_eq!(alloc.session_reservation_len(), 0);
        }
    }

    #[test]
    fn durable_high_water_includes_existing_rows_and_normal_mode_ignores_sequence() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, Some(RowId::new(100)), 10, RowIdMode::AutoIncrement);
        assert_eq!(alloc.autoincrement_high_water(&k), Some(100));
        alloc.ensure_table_floor(k, Some(RowId::new(200)), 20, RowIdMode::AutoIncrement);
        assert_eq!(alloc.autoincrement_high_water(&k), Some(200));
        assert_eq!(alloc.allocate_one(k).unwrap().get(), 201);
        alloc.ensure_table_floor(k, Some(RowId::new(50)), 5, RowIdMode::AutoIncrement);
        assert_eq!(alloc.allocate_one(k).unwrap().get(), 202);

        let normal = key(1, 2);
        alloc.init_table(normal, None, i64::MAX, RowIdMode::Normal);
        assert_eq!(alloc.allocate_one(normal).unwrap().get(), 1);
        assert_eq!(alloc.autoincrement_high_water(&normal), Some(0));
        let negative = key(1, 3);
        alloc.init_table(
            negative,
            Some(RowId::new(-10)),
            -5,
            RowIdMode::AutoIncrement,
        );
        assert_eq!(alloc.autoincrement_high_water(&negative), Some(0));
        assert_eq!(alloc.allocate_one(negative).unwrap().get(), 1);
    }

    #[test]
    fn savepoint_reclaims_the_final_owned_rowid_without_overflow() {
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            for fresh in [false, true] {
                let alloc = ConcurrentRowIdAllocator::new(epoch(1));
                let k = key(1, 1);
                if !fresh {
                    alloc.init_table(k, Some(RowId::new(i64::MAX - 1)), 0, mode);
                }
                let mark = alloc.mark_savepoint(10);
                if fresh {
                    alloc.init_table(k, Some(RowId::new(i64::MAX - 1)), 0, mode);
                }
                assert_eq!(alloc.allocate_one_for_session(k, 10).unwrap(), RowId::MAX);
                assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
                alloc.rewind_to_mark(&mark);
                assert_eq!(alloc.next_rowid(&k), Some(i64::MAX));
                assert_eq!(alloc.session_reservation_len(), 0);
                if mode == RowIdMode::AutoIncrement {
                    assert_eq!(alloc.autoincrement_high_water(&k), Some(i64::MAX - 1));
                }
                // Repeating the rollback does not invent another reservation.
                alloc.rewind_to_mark(&mark);
                assert_eq!(alloc.allocate_one_for_session(k, 10).unwrap(), RowId::MAX);
                assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
            }
        }
    }

    #[test]
    fn savepoint_never_reclaims_a_peers_final_rowid() {
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.init_table(k, Some(RowId::new(i64::MAX - 2)), 0, mode);
            let mark = alloc.mark_savepoint(10);
            assert_eq!(
                alloc.allocate_one_for_session(k, 10).unwrap().get(),
                i64::MAX - 1
            );
            assert_eq!(alloc.allocate_one_for_session(k, 20).unwrap(), RowId::MAX);
            alloc.rewind_to_mark(&mark);
            assert_eq!(alloc.next_rowid(&k), Some(EXHAUSTED_NEXT_ROWID));
            assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
            assert_eq!(
                alloc.session_reservation_len(),
                1,
                "peer attribution survives"
            );
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(i64::MAX));
            }
        }
    }

    #[test]
    fn rejected_oversized_range_preserves_the_last_valid_reservation() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(
            k,
            Some(RowId::new(i64::MAX - 3)),
            0,
            RowIdMode::AutoIncrement,
        );
        let mark = alloc.mark_savepoint(10);
        assert_eq!(
            alloc.reserve_range_for_session(k, 4, 10),
            Err(RowIdAllocError::Exhausted)
        );
        assert_eq!(alloc.session_reservation_len(), 0);
        let range = alloc.reserve_range_for_session(k, 3, 10).unwrap();
        assert_eq!(range.end_rowid_inclusive(), Some(RowId::MAX));
        let mut cache = LocalRowIdCache::new(range, k);
        for expected in [i64::MAX - 2, i64::MAX - 1, i64::MAX] {
            assert_eq!(cache.allocate(), Some(RowId::new(expected)));
        }
        assert_eq!(cache.allocate(), None);
        assert_eq!(cache.remaining(), 0);
        alloc.rewind_to_mark(&mark);
        assert_eq!(alloc.reserve_range_for_session(k, 3, 10).unwrap(), range);
    }

    // ── bd-gh-147: CAS savepoint rewind safety ──

    /// GH #147: `ROLLBACK TO` reclaims this session's own contiguous rowid tail,
    /// but the CAS must NEVER reissue an id a concurrent session reserved.
    #[test]
    fn savepoint_rewind_reclaims_own_tail_but_never_reissues_concurrent_id() {
        let (session_a, session_b) = (10u64, 20u64);

        // Single-writer: the rolled-back tail is reclaimed (the #147 case).
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                1
            );
            let mark = alloc.mark_savepoint(session_a);
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                2
            );
            alloc.rewind_to_mark(&mark);
            // id 2 (rolled back) is reclaimed for the next insert; high-water too.
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                2
            );
            assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
        }

        // Concurrent writer intervenes between the savepoint and the rollback:
        // the tip is not this session's contiguous tail, so the CAS declines to
        // rewind — the peer's id is never reissued and the gap is preserved.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                1
            );
            let mark = alloc.mark_savepoint(session_a);
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                2
            );
            // Peer B reserves the next id (3) before A rolls back.
            assert_eq!(
                alloc.allocate_one_for_session(k, session_b).unwrap().get(),
                3
            );
            alloc.rewind_to_mark(&mark);
            // A's next insert must skip B's committed id 3 — never reissue it.
            assert_eq!(
                alloc.allocate_one_for_session(k, session_a).unwrap().get(),
                4,
                "CAS must not reissue peer id 3; the gap at 2 stays"
            );
        }
    }

    // ── bd-8a8pr: lazy statement marks and clean-abort session rewind ──

    /// A rolled-back statement gives back exactly the rowids it reserved: on
    /// every table it allocated from, from its first reservation there, and
    /// never a rowid reserved before it, by another statement, or by a peer.
    #[test]
    fn statement_rewind_gives_back_only_the_statement_own_tail() {
        let (session_a, session_b) = (10u64, 20u64);

        // Alone: the statement's two rowids come back on both tables; rowids
        // reserved by an earlier statement of the transaction stay.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let (t, u) = (key(1, 1), key(1, 2));
            alloc.init_table(t, None, 0, RowIdMode::Normal);
            alloc.init_table(u, Some(RowId::new(40)), 0, RowIdMode::AutoIncrement);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 1)
                    .unwrap()
                    .get(),
                1
            );
            for expected in [2, 3] {
                assert_eq!(
                    alloc
                        .allocate_one_for_statement(t, session_a, 2)
                        .unwrap()
                        .get(),
                    expected
                );
            }
            assert_eq!(
                alloc
                    .allocate_one_for_statement(u, session_a, 2)
                    .unwrap()
                    .get(),
                41
            );
            alloc.rewind_statement(session_a, 2);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 3)
                    .unwrap()
                    .get(),
                2
            );
            assert_eq!(alloc.autoincrement_high_water(&u), Some(40));
            assert_eq!(
                alloc
                    .allocate_one_for_statement(u, session_a, 3)
                    .unwrap()
                    .get(),
                41
            );
            // A statement that never allocated rewinds nothing.
            alloc.rewind_statement(session_a, 4);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 5)
                    .unwrap()
                    .get(),
                3
            );
        }

        // A peer reserved after the statement's first rowid: the gap stays.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let t = key(1, 1);
            alloc.init_table(t, None, 0, RowIdMode::Normal);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 7)
                    .unwrap()
                    .get(),
                1
            );
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_b, 1)
                    .unwrap()
                    .get(),
                2
            );
            alloc.rewind_statement(session_a, 7);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 8)
                    .unwrap()
                    .get(),
                3,
                "peer rowid 2 must never be reissued"
            );
        }

        // A nested statement replaces the outer statement's mark: its own
        // rollback gives back only its rowids. The outer statement then marks
        // afresh, so its rollback gives back what it reserved after that and
        // leaves its earlier rowid 1 as a gap rather than guessing.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let t = key(1, 1);
            alloc.init_table(t, None, 0, RowIdMode::Normal);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 1)
                    .unwrap()
                    .get(),
                1
            );
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 2)
                    .unwrap()
                    .get(),
                2
            );
            alloc.rewind_statement(session_a, 2);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 1)
                    .unwrap()
                    .get(),
                2
            );
            alloc.rewind_statement(session_a, 1);
            assert_eq!(
                alloc
                    .allocate_one_for_statement(t, session_a, 3)
                    .unwrap()
                    .get(),
                2
            );
        }
    }

    // ── bd-elcjy: fresh-table savepoint rewind + session-reservation leak ──

    /// bd-elcjy (GH#147 fresh-table subcase): a table whose first allocation
    /// happens AFTER the SAVEPOINT is absent from the mark; `ROLLBACK TO` must
    /// still rewind it to its tip before that allocation so the next insert
    /// reuses id 1.
    #[test]
    fn rewind_rewinds_a_table_first_allocated_after_the_savepoint() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        let session = 10u64;
        // Savepoint taken BEFORE the table is ever touched → absent from mark.
        let mark = alloc.mark_savepoint(session);
        alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);
        assert_eq!(alloc.allocate_one_for_session(k, session).unwrap().get(), 1);
        alloc.rewind_to_mark(&mark);
        // The rewind restores both the tip and the AUTOINCREMENT high-water to
        // their values before the allocation (checked before the reclaiming
        // insert re-bumps them).
        assert_eq!(
            alloc.autoincrement_high_water(&k),
            Some(0),
            "fresh-table rewind must restore the high-water to its initial value"
        );
        // Previously the tip stayed at 2 (absent tables were never rewound);
        // now the rolled-back id 1 is reclaimed.
        assert_eq!(
            alloc.allocate_one_for_session(k, session).unwrap().get(),
            1,
            "fresh-table ROLLBACK TO must reclaim id 1, not advance to 2"
        );
    }

    /// The fresh-table rewind must keep the CAS guarantee: a peer that allocated
    /// on the same brand-new table between the savepoint and the rollback must
    /// never have its id reissued.
    #[test]
    fn fresh_table_rewind_never_reissues_a_concurrent_peer_id() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        let (session_a, session_b) = (10u64, 20u64);
        let mark = alloc.mark_savepoint(session_a); // k absent from A's mark
        alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);
        assert_eq!(
            alloc.allocate_one_for_session(k, session_a).unwrap().get(),
            1
        );
        // Peer B reserves id 2 before A rolls back.
        assert_eq!(
            alloc.allocate_one_for_session(k, session_b).unwrap().get(),
            2
        );
        alloc.rewind_to_mark(&mark);
        // The tip (3) is not A's contiguous tail (first reservation at 1, + 1),
        // so the CAS declines: B's id 2 is preserved and never reissued.
        assert_eq!(
            alloc.allocate_one_for_session(k, session_a).unwrap().get(),
            3,
            "fresh-table CAS must not reissue peer id 2"
        );
    }

    /// Bead .33: a floor refresh that sees the session's own uncommitted row
    /// (the Insert arm raises the floor past every row it lands) must not move
    /// the rewind target of a table first allocated after the mark. An
    /// autocommit INSERT whose row landed and whose index entry then hit a
    /// UNIQUE conflict used to keep its rowid: the next INSERT got max + 2.
    #[test]
    fn fresh_table_rewind_ignores_a_floor_raised_by_the_sessions_own_row() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        let session = 10u64;
        let mark = alloc.mark_savepoint(session); // k absent from the mark
        alloc.ensure_table_floor(k, Some(RowId::new(1)), 0, RowIdMode::Normal);
        assert_eq!(alloc.allocate_one_for_session(k, session).unwrap().get(), 2);
        alloc.ensure_table_floor(k, Some(RowId::new(2)), 0, RowIdMode::Normal);
        alloc.rewind_to_mark(&mark);
        assert_eq!(
            alloc.next_rowid(&k),
            Some(2),
            "the aborted statement's rowid 2 is given back"
        );
        assert_eq!(alloc.session_reservation_len(), 0);
    }

    /// Bead .33: the failing row of an `OR FAIL` statement gives back an
    /// AUTOINCREMENT rowid together with the high-water it had before that
    /// reservation. An older reservation's prior high-water is unknown, so it
    /// is not given back.
    #[test]
    fn rewind_unlanded_one_restores_the_autoincrement_high_water() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        let session = 10u64;
        alloc.ensure_table_floor(k, Some(RowId::new(1)), 1, RowIdMode::AutoIncrement);
        assert_eq!(alloc.allocate_one_for_session(k, session).unwrap().get(), 2);
        assert_eq!(alloc.allocate_one_for_session(k, session).unwrap().get(), 3);
        alloc.rewind_unlanded_one(session, k, 3);
        assert_eq!(alloc.next_rowid(&k), Some(3));
        assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
        alloc.rewind_unlanded_one(session, k, 2);
        assert_eq!(alloc.next_rowid(&k), Some(3));
        assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
    }

    /// bd-elcjy: `clear_session` must drop a finished session's reservation
    /// entries so the process-shared map does not leak (session ids are
    /// monotonic and never recycled, so a BEGIN-time clear of a fresh id is a
    /// no-op — teardown must clear the real id).
    #[test]
    fn clear_session_releases_reservation_entries() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        let session = 10u64;
        alloc.init_table(k, None, 0, RowIdMode::Normal);
        alloc.allocate_one_for_session(k, session).unwrap();
        assert_eq!(alloc.session_reservation_len(), 1);
        alloc.clear_session(session);
        assert_eq!(
            alloc.session_reservation_len(),
            0,
            "clear_session must release the finished session's entries"
        );
    }

    // ── 1. test_rowid_allocator_basic ──

    #[test]
    fn test_rowid_allocator_basic() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 42);

        // Table with max committed rowid = 5 → allocator starts at 6.
        alloc.init_table(k, Some(RowId::new(5)), 0, RowIdMode::Normal);

        let mut ids = Vec::new();
        for _ in 0..10 {
            ids.push(alloc.allocate_one(k).unwrap());
        }

        // Verify monotonically increasing starting from 6.
        assert_eq!(ids[0].get(), 6);
        for window in ids.windows(2) {
            assert!(window[1].get() > window[0].get(), "must be monotone");
        }
        assert_eq!(ids[9].get(), 15);
    }

    // ── 2. test_rowid_allocator_concurrent_uniqueness ──

    #[test]
    fn test_rowid_allocator_concurrent_uniqueness() {
        use std::sync::Arc;

        let alloc = Arc::new(ConcurrentRowIdAllocator::new(epoch(1)));
        let k = key(1, 100);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        let mut handles = Vec::new();
        for _ in 0..2 {
            let alloc = Arc::clone(&alloc);
            handles.push(std::thread::spawn(move || {
                let mut ids = Vec::with_capacity(100);
                for _ in 0..100 {
                    ids.push(alloc.allocate_one(k).unwrap());
                }
                ids
            }));
        }

        let mut all_ids = HashSet::new();
        for h in handles {
            for id in h.join().unwrap() {
                assert!(all_ids.insert(id.get()), "duplicate rowid {}", id.get());
            }
        }
        assert_eq!(all_ids.len(), 200);
    }

    // ── 3. test_rowid_allocator_gap_on_abort ──

    #[test]
    fn test_rowid_allocator_gap_on_abort() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        // Writer 1 allocates 5 rowids then "aborts" (discards them).
        let first_batch: Vec<_> = (0..5).map(|_| alloc.allocate_one(k).unwrap()).collect();
        assert_eq!(first_batch[0].get(), 1);
        assert_eq!(first_batch[4].get(), 5);

        // Writer 2 gets rowids AFTER the gap — no reuse.
        let next = alloc.allocate_one(k).unwrap();
        assert_eq!(next.get(), 6, "must not reuse aborted rowids");
    }

    // ── 4. test_rowid_bump_on_explicit ──

    #[test]
    fn test_rowid_bump_on_explicit() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        // Allocate a few.
        let _ = alloc.allocate_one(k).unwrap(); // 1
        let _ = alloc.allocate_one(k).unwrap(); // 2

        // Explicit insert at rowid 1000.
        alloc.bump_explicit(k, RowId::new(1000)).unwrap();

        // Next auto-allocated rowid must be >= 1001.
        let next = alloc.allocate_one(k).unwrap();
        assert!(next.get() >= 1001, "got {}", next.get());
    }

    // ── 5. test_rowid_autoincrement_init ──

    #[test]
    fn test_rowid_autoincrement_init() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);

        // sqlite_sequence.seq=500, max_committed_rowid=400.
        // Allocator must start at max(400, 500) + 1 = 501.
        alloc.init_table(k, Some(RowId::new(400)), 500, RowIdMode::AutoIncrement);

        let r = alloc.allocate_one(k).unwrap();
        assert_eq!(r.get(), 501);
    }

    // ── 6. test_rowid_autoincrement_persist ──

    #[test]
    fn test_rowid_autoincrement_persist() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);

        // Allocate 5 rowids (1..5).
        for _ in 0..5 {
            let _ = alloc.allocate_one(k).unwrap();
        }

        // High-water should be at least the max allocated rowid (5).
        let hw = alloc.autoincrement_high_water(&k).unwrap();
        assert!(hw >= 5, "high_water={hw}, expected >= 5");
    }

    // ── 7. test_rowid_autoincrement_monotone_max_merge ──

    #[test]
    fn test_rowid_autoincrement_monotone_max_merge() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::AutoIncrement);

        // Txn A: allocate range of 10 → rowids 1..10.
        let range_a = alloc.reserve_range(k, 10).unwrap();
        assert_eq!(range_a.start_rowid.get(), 1);

        // Txn B: allocate range of 20 → rowids 11..30.
        let range_b = alloc.reserve_range(k, 20).unwrap();
        assert_eq!(range_b.start_rowid.get(), 11);
        assert_eq!(range_b.count, 20);

        // The high-water reflects the max of both (30).
        let hw = alloc.autoincrement_high_water(&k).unwrap();
        assert_eq!(hw, 30, "monotone max must reflect both txns");
    }

    // ── 8. test_rowid_range_reservation ──

    #[test]
    fn test_rowid_range_reservation() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, Some(RowId::new(100)), 0, RowIdMode::Normal);

        // Reserve range of 64 → [101, 164].
        let range = alloc.reserve_range(k, 64).unwrap();
        assert_eq!(range.start_rowid.get(), 101);
        assert_eq!(range.count, 64);
        assert_eq!(range.end_rowid_inclusive().unwrap().get(), 164);

        // Build a local cache and allocate from it.
        let mut cache = LocalRowIdCache::new(range, k);
        assert_eq!(cache.remaining(), 64);

        let first = cache.allocate().unwrap();
        assert_eq!(first.get(), 101);
        assert_eq!(cache.remaining(), 63);

        // Exhaust the cache.
        for _ in 0..63 {
            assert!(cache.allocate().is_some());
        }
        assert_eq!(cache.remaining(), 0);
        assert!(cache.allocate().is_none(), "cache must be exhausted");

        // Next range from coordinator continues from 165.
        let range2 = alloc.reserve_range(k, 32).unwrap();
        assert_eq!(range2.start_rowid.get(), 165);
    }

    // ── 9. test_rowid_max_saturation ──

    #[test]
    fn test_rowid_max_saturation() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);

        // Set allocator near MAX_ROWID.
        alloc.init_table(k, Some(RowId::new(i64::MAX - 5)), 0, RowIdMode::Normal);

        // Can allocate 5 more.
        for i in 0..5 {
            let r = alloc.allocate_one(k);
            assert!(r.is_ok(), "allocation {i} should succeed");
        }

        // Next allocation must fail with Exhausted.
        let r = alloc.allocate_one(k);
        assert_eq!(r, Err(RowIdAllocError::Exhausted));

        // Range reservation that would overflow also fails.
        alloc.init_table(k, Some(RowId::new(i64::MAX - 10)), 0, RowIdMode::Normal);
        let r = alloc.reserve_range(k, 20);
        assert_eq!(r, Err(RowIdAllocError::Exhausted));

        // But a range that fits still works.
        let r = alloc.reserve_range(k, 10);
        assert!(r.is_ok());
    }

    // ── 10. test_rowid_schema_epoch_mismatch ──

    #[test]
    fn test_rowid_schema_epoch_mismatch() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(5));
        let k = key(5, 1);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        // Build a ROWID_RESERVE payload with stale epoch (3 ≠ 5).
        let payload = RowidReservePayload {
            txn: crate::coordinator_ipc::WireTxnToken {
                txn_id: 1,
                txn_epoch: 1,
            },
            schema_epoch: 3,
            table_id: 1,
            count: 10,
        };

        let resp = alloc.handle_rowid_reserve(&payload);
        assert_eq!(
            resp,
            RowidReserveResponse::Err {
                code: SQLITE_SCHEMA
            }
        );

        // Correct epoch works.
        let payload_ok = RowidReservePayload {
            txn: crate::coordinator_ipc::WireTxnToken {
                txn_id: 1,
                txn_epoch: 1,
            },
            schema_epoch: 5,
            table_id: 1,
            count: 10,
        };
        let resp_ok = alloc.handle_rowid_reserve(&payload_ok);
        assert!(matches!(resp_ok, RowidReserveResponse::Ok { .. }));
    }

    // ── 11. test_rowid_coordinator_restart_init ──

    #[test]
    fn test_rowid_coordinator_restart_init() {
        let k = key(1, 1);

        // Coordinator 1: allocate some rowids.
        let alloc1 = ConcurrentRowIdAllocator::new(epoch(1));
        alloc1.init_table(k, Some(RowId::new(100)), 0, RowIdMode::Normal);
        for _ in 0..50 {
            let _ = alloc1.allocate_one(k).unwrap();
        }
        // alloc1.next_rowid is now 151.

        // Simulate restart: new coordinator, re-init from durable tip.
        // The durable tip still shows max_committed = 100 (the 50 allocated
        // rowids were from a writer that committed, pushing max to e.g. 150).
        // Use max_committed = 150 as the new tip.
        let alloc2 = ConcurrentRowIdAllocator::new(epoch(1));
        alloc2.init_table(k, Some(RowId::new(150)), 0, RowIdMode::Normal);

        let r = alloc2.allocate_one(k).unwrap();
        assert_eq!(
            r.get(),
            151,
            "re-init from durable tip must be non-duplicate"
        );

        // Also verify AUTOINCREMENT re-init from sqlite_sequence.
        let ka = key(1, 2);
        alloc2.init_table(ka, Some(RowId::new(80)), 200, RowIdMode::AutoIncrement);
        let ra = alloc2.allocate_one(ka).unwrap();
        assert_eq!(
            ra.get(),
            201,
            "AUTOINCREMENT re-init: max(80, 200) + 1 = 201"
        );
    }

    // ── Additional: test_handle_rowid_reserve_ok ──

    #[test]
    fn test_handle_rowid_reserve_ok() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 42);
        alloc.init_table(k, Some(RowId::new(10)), 0, RowIdMode::Normal);

        let payload = RowidReservePayload {
            txn: crate::coordinator_ipc::WireTxnToken {
                txn_id: 99,
                txn_epoch: 1,
            },
            schema_epoch: 1,
            table_id: 42,
            count: 32,
        };

        let resp = alloc.handle_rowid_reserve(&payload);
        match resp {
            RowidReserveResponse::Ok { start_rowid, count } => {
                assert_eq!(start_rowid, 11);
                assert_eq!(count, 32);
            }
            RowidReserveResponse::Err { code } => panic!("unexpected error: {code}"),
        }
    }

    // ── Additional: test_empty_range_reservation ──

    #[test]
    fn test_empty_range_reservation() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        // Zero-count reservation is a no-op.
        let r = alloc.reserve_range(k, 0).unwrap();
        assert_eq!(r.count, 0);

        // Allocator position unchanged.
        let next = alloc.allocate_one(k).unwrap();
        assert_eq!(next.get(), 1);
    }

    #[test]
    fn test_zero_count_range_end_rowid_must_not_underflow() {
        let empty = RangeReservation {
            start_rowid: RowId::new(1),
            count: 0,
        };
        assert_eq!(
            empty.end_rowid_inclusive(),
            None,
            "an empty half-open interval has no inclusive endpoint"
        );

        let overflowing = RangeReservation {
            start_rowid: RowId::new(i64::MAX),
            count: 2,
        };
        assert_eq!(
            overflowing.end_rowid_inclusive(),
            None,
            "externally constructed invalid bounds must not overflow"
        );
    }

    // ── Additional: test_bump_explicit_no_retreat ──

    #[test]
    fn test_bump_explicit_no_retreat() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, Some(RowId::new(1000)), 0, RowIdMode::Normal);

        // Bump to 500 — should NOT move allocator backwards.
        alloc.bump_explicit(k, RowId::new(500)).unwrap();
        let next = alloc.allocate_one(k).unwrap();
        assert_eq!(next.get(), 1001, "bump below current must not retreat");
    }

    // ── Additional: test_not_initialized_error ──

    #[test]
    fn test_not_initialized_error() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 999);

        let r = alloc.allocate_one(k);
        assert_eq!(r, Err(RowIdAllocError::NotInitialized(k)));

        let r = alloc.bump_explicit(k, RowId::new(5));
        assert_eq!(r, Err(RowIdAllocError::NotInitialized(k)));
    }

    // ── Additional: test_bump_explicit_at_max_rowid ──

    #[test]
    fn test_bump_explicit_at_max_rowid() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, None, 0, RowIdMode::Normal);

        // Bump to MAX_ROWID.
        alloc.bump_explicit(k, RowId::MAX).unwrap();

        // Next allocation must fail.
        let r = alloc.allocate_one(k);
        assert_eq!(r, Err(RowIdAllocError::Exhausted));

        // Explicit rowids need no allocator space: bumping an exhausted
        // allocator (MAX again, or any smaller rowid) succeeds and leaves it
        // exhausted.
        alloc.bump_explicit(k, RowId::MAX).unwrap();
        alloc.bump_explicit(k, RowId::new(7)).unwrap();
        assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
    }

    #[test]
    fn test_bump_explicit_on_exhausted_autoincrement_keeps_high_water() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 1);
        alloc.init_table(k, Some(RowId::MAX), 0, RowIdMode::AutoIncrement);
        assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
        alloc.bump_explicit(k, RowId::new(5)).unwrap();
        assert_eq!(alloc.autoincrement_high_water(&k), Some(i64::MAX));
        assert_eq!(alloc.allocate_one(k), Err(RowIdAllocError::Exhausted));
    }

    /// bd-i3csr.4: after an insert the engine raises the table's floor with
    /// `ensure_table_floor(key, Some(visible), autoinc_max, mode)`, `visible`
    /// at or above the inserted rowid, and no longer calls
    /// `bump_explicit(key, rowid)` after it. Whatever the table held before,
    /// the bump must find nothing left to change.
    #[test]
    fn a_floor_at_or_above_the_inserted_rowid_leaves_bump_explicit_nothing_to_do() {
        #[derive(Clone, Copy, Debug)]
        enum Prior {
            Absent,
            Committed(Option<i64>, i64),
            PeerTail,
            Exhausted,
        }
        let mut checked = 0;
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            for prior in [
                Prior::Absent,
                Prior::Committed(None, 0),
                Prior::Committed(Some(50), 0),
                Prior::Committed(Some(10_000), 20_000),
                Prior::PeerTail,
                Prior::Exhausted,
            ] {
                for rowid in [-5, 0, 1, 7, 100, 10_000, i64::MAX - 1, i64::MAX] {
                    for above in [0, 3] {
                        for autoinc_max in [0, 200] {
                            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
                            let k = key(1, 1);
                            match prior {
                                Prior::Absent => {}
                                Prior::Committed(committed, sequence) => {
                                    alloc.init_table(k, committed.map(RowId::new), sequence, mode);
                                }
                                Prior::PeerTail => {
                                    alloc.init_table(k, Some(RowId::new(40)), 0, mode);
                                    alloc.reserve_range(k, 64).unwrap();
                                }
                                Prior::Exhausted => {
                                    alloc.init_table(k, Some(RowId::MAX), 0, mode);
                                }
                            }
                            // As the engine computes it.
                            let visible = rowid.saturating_add(above).max(autoinc_max);
                            alloc.ensure_table_floor(
                                k,
                                (visible > 0).then(|| RowId::new(visible)),
                                autoinc_max,
                                mode,
                            );
                            let before = (alloc.next_rowid(&k), alloc.autoincrement_high_water(&k));
                            alloc.bump_explicit(k, RowId::new(rowid)).unwrap();
                            let after = (alloc.next_rowid(&k), alloc.autoincrement_high_water(&k));
                            assert_eq!(
                                before, after,
                                "{mode:?} {prior:?} rowid {rowid} visible {visible} autoinc {autoinc_max}"
                            );
                            checked += 1;
                        }
                    }
                }
            }
        }
        assert_eq!(checked, 2 * 6 * 8 * 2 * 2);

        // The bump does act when the floor seen was below the rowid, so the
        // equality above is not vacuous.
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.ensure_table_floor(k, Some(RowId::new(4)), 0, mode);
            assert_eq!(alloc.next_rowid(&k), Some(5));
            alloc.bump_explicit(k, RowId::new(10)).unwrap();
            assert_eq!(alloc.next_rowid(&k), Some(11), "{mode:?}");
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(10));
            }
        }
    }

    /// bd-i3csr.4: `ensure_table_floor` raises the allocator's epoch to a
    /// newer key epoch and never lowers it; `set_current_epoch` sets it.
    #[test]
    fn ensure_table_floor_only_raises_the_current_epoch() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        alloc.ensure_table_floor(key(5, 1), None, 0, RowIdMode::Normal);
        assert_eq!(alloc.current_epoch(), epoch(5));
        alloc.ensure_table_floor(key(3, 2), None, 0, RowIdMode::Normal);
        assert_eq!(alloc.current_epoch(), epoch(5));
        alloc.set_current_epoch(epoch(2));
        assert_eq!(alloc.current_epoch(), epoch(2));
        alloc.ensure_table_floor(key(2, 1), None, 0, RowIdMode::Normal);
        assert_eq!(alloc.current_epoch(), epoch(2));
        alloc.ensure_table_floor(key(4, 1), None, 0, RowIdMode::Normal);
        assert_eq!(alloc.current_epoch(), epoch(4));
    }

    /// bd-hi7qg: an allocator whose table tip sits at 102 after rowid 101 was
    /// reserved by session 1, which has ended; the database's write
    /// generation is 7.
    fn quiescent_tip_above_the_max() -> (ConcurrentRowIdAllocator, Arc<AtomicU64>, AllocatorKey) {
        let generation = Arc::new(AtomicU64::new(7));
        let alloc =
            ConcurrentRowIdAllocator::with_write_generation(epoch(1), Arc::clone(&generation));
        let k = key(1, 1);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 1, 0, 7)
                .unwrap(),
            RowId::new(101)
        );
        alloc.clear_session(1);
        assert_eq!(alloc.next_rowid(&k), Some(102));
        (alloc, generation, k)
    }

    /// bd-hi7qg: with the maximum (101) deleted, a transaction that has seen
    /// every commit and finds no live claim on the table gets stock's
    /// `max(rowid) + 1` again, also from an exhausted tip and on an empty
    /// table, and an AUTOINCREMENT table `max(max(rowid), seq) + 1`
    /// (bd-eq8pg); without those proofs the gap stays.
    #[test]
    fn a_deleted_maximum_is_reused_only_when_provably_free() {
        // Quiescent and current: 101 again.
        let (alloc, _, k) = quiescent_tip_above_the_max();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(101)
        );
        assert_eq!(alloc.next_rowid(&k), Some(102));

        // An empty table starts over at 1 (bd-mkon7) ...
        let (alloc, _, k) = quiescent_tip_above_the_max();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(1)
        );
        // ... but not while another session holds a claim on it, nor after a
        // write commit since the BEGIN sample: the emptied table's old floor
        // stays.
        let (alloc, _, k) = quiescent_tip_above_the_max();
        alloc.claim_table(k, 3);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );
        let (alloc, generation, k) = quiescent_tip_above_the_max();
        generation.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );

        // A live claim of another session (a reservation, or a row it
        // inserted: claimed before the row is written, the floor raised after)
        // keeps the tip: its rows are invisible here.
        let (alloc, _, k) = quiescent_tip_above_the_max();
        alloc.claim_table(k, 3);
        alloc.ensure_table_floor(k, Some(RowId::new(100)), 0, RowIdMode::Normal);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );
        let (alloc, _, k) = quiescent_tip_above_the_max();
        alloc.allocate_one_for_session(k, 3).unwrap();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(103)
        );
        // ... until that session ends.
        alloc.clear_session(3);
        alloc.clear_session(2);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 4, 0, 7)
                .unwrap(),
            RowId::new(101)
        );

        // The allocating session's own earlier claim keeps the tip too.
        let (alloc, _, k) = quiescent_tip_above_the_max();
        alloc.claim_table(k, 2);
        alloc.ensure_table_floor(k, Some(RowId::new(100)), 0, RowIdMode::Normal);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );

        // A write commit after the transaction's BEGIN sample may hold a row
        // above the visible maximum: the tip stays.
        let (alloc, generation, k) = quiescent_tip_above_the_max();
        generation.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );

        // bd-eq8pg: AUTOINCREMENT falls back to max(max(rowid), seq) + 1 under
        // the same proofs, as stock reads its sqlite_sequence row at every
        // INSERT. Session 1 drew 101 (rows to 100, counter 100) and ended.
        let autoinc_tip_above_the_counter = || {
            let generation = Arc::new(AtomicU64::new(7));
            let alloc =
                ConcurrentRowIdAllocator::with_write_generation(epoch(1), Arc::clone(&generation));
            let k = key(1, 1);
            assert_eq!(
                alloc
                    .allocate_one_above_visible_max(k, 100, 100, RowIdMode::AutoIncrement, 1, 0, 7)
                    .unwrap(),
                RowId::new(101)
            );
            alloc.clear_session(1);
            assert_eq!(alloc.next_rowid(&k), Some(102));
            (alloc, generation, k)
        };
        // Nothing committed (session 1 rolled back), the counter still 100:
        // stock reuses 101.
        let (alloc, _, k) = autoinc_tip_above_the_counter();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 100, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(101)
        );
        assert_eq!(alloc.autoincrement_high_water(&k), Some(101));
        // The counter sqlite_sequence records is never reissued, even with its
        // row deleted from the table (committed before this BEGIN sample).
        let (alloc, generation, k) = autoinc_tip_above_the_counter();
        generation.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 101, RowIdMode::AutoIncrement, 2, 0, 8)
                .unwrap(),
            RowId::new(102)
        );
        // A counter above every row is the floor.
        let (alloc, _, k) = autoinc_tip_above_the_counter();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 50, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(51)
        );
        // Rows and sqlite_sequence row deleted (the reset ORMs issue): 1.
        let (alloc, _, k) = autoinc_tip_above_the_counter();
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(1)
        );
        assert_eq!(alloc.autoincrement_high_water(&k), Some(1));
        // Not while another session holds a claim, after a write commit since
        // the BEGIN sample, or with the session's own earlier claim.
        let (alloc, _, k) = autoinc_tip_above_the_counter();
        alloc.claim_table(k, 3);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );
        let (alloc, generation, k) = autoinc_tip_above_the_counter();
        generation.fetch_add(1, Ordering::AcqRel);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );
        let (alloc, _, k) = autoinc_tip_above_the_counter();
        alloc.claim_table(k, 2);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 0, 0, RowIdMode::AutoIncrement, 2, 0, 7)
                .unwrap(),
            RowId::new(102)
        );

        // An exhausted tip comes back when the maximum is gone (stock takes
        // max(rowid) + 1 while that fits).
        let generation = Arc::new(AtomicU64::new(0));
        let alloc = ConcurrentRowIdAllocator::with_write_generation(epoch(1), generation);
        let k = key(1, 1);
        alloc.claim_table(k, 1);
        alloc.ensure_table_floor(k, Some(RowId::MAX), 0, RowIdMode::Normal);
        alloc.clear_session(1);
        assert_eq!(alloc.next_rowid(&k), Some(EXHAUSTED_NEXT_ROWID));
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 5, 0, RowIdMode::Normal, 2, 0, 0)
                .unwrap(),
            RowId::new(6)
        );
    }

    /// bd-hi7qg: a session whose mark predates a quiescent lowering gives back
    /// only the tail it reserved. Before the fix the mark's `sp_next` (104)
    /// proved the tail [104, 105): session 2's ROLLBACK found tip 105 == 104 +
    /// 1 and rewound to 104, which session 1 holds.
    #[test]
    fn a_rewind_after_a_lowering_never_reissues_a_peers_rowid() {
        let generation = Arc::new(AtomicU64::new(0));
        let alloc = ConcurrentRowIdAllocator::with_write_generation(epoch(1), generation);
        let k = key(1, 1);
        alloc.ensure_table_floor(k, Some(RowId::new(103)), 0, RowIdMode::Normal);
        assert_eq!(alloc.next_rowid(&k), Some(104));
        let mark = alloc.mark_savepoint(2);
        // Session 1 sees max 100 (103 was deleted) and lowers the tip.
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 1, 0, 0)
                .unwrap(),
            RowId::new(101)
        );
        assert_eq!(
            alloc.allocate_one_for_session(k, 2).unwrap(),
            RowId::new(102)
        );
        assert_eq!(
            alloc.allocate_one_for_session(k, 1).unwrap(),
            RowId::new(103)
        );
        assert_eq!(
            alloc.allocate_one_for_session(k, 1).unwrap(),
            RowId::new(104)
        );
        alloc.rewind_to_mark(&mark);
        assert_eq!(
            alloc.next_rowid(&k),
            Some(105),
            "102 is not at the tip, so it stays a gap"
        );
        let next = alloc.allocate_one_for_session(k, 3).unwrap();
        assert!(
            ![101, 103, 104].contains(&next.get()),
            "no rowid session 1 holds is reissued: {next:?}"
        );

        // Without a peer, the same session's tail is given back as before.
        let generation = Arc::new(AtomicU64::new(0));
        let alloc = ConcurrentRowIdAllocator::with_write_generation(epoch(1), generation);
        alloc.ensure_table_floor(k, Some(RowId::new(103)), 0, RowIdMode::Normal);
        let mark = alloc.mark_savepoint(2);
        assert_eq!(
            alloc
                .allocate_one_above_visible_max(k, 100, 0, RowIdMode::Normal, 2, 0, 0)
                .unwrap(),
            RowId::new(101)
        );
        alloc.rewind_to_mark(&mark);
        assert_eq!(alloc.next_rowid(&k), Some(101));
    }

    /// bd-j0gh6: a transaction that has the file to itself writes single rows
    /// without the allocator, whose floor its next allocation then raises. A
    /// rollback to a savepoint undoes that raise with the rows, be the table
    /// known to the allocator or not. Before the fix it stood for a peer.
    #[test]
    fn a_rewind_undoes_the_floor_its_own_session_raised() {
        const OWN: u64 = 10;
        const PEER: u64 = 20;
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            for is_known in [false, true] {
                for peer_draws in [false, true] {
                    let alloc = ConcurrentRowIdAllocator::new(epoch(1));
                    let k = key(1, 1);
                    // A live peer's claim keeps the floor from being lowered.
                    alloc.claim_table(k, PEER);
                    let above = |visible_max: i64, session: u64, statement: u64| {
                        alloc
                            .allocate_one_above_visible_max(
                                k,
                                visible_max,
                                0,
                                mode,
                                session,
                                statement,
                                0,
                            )
                            .unwrap()
                            .get()
                    };
                    if is_known {
                        assert_eq!(above(2, OWN, 1), 3);
                    }
                    let mark = alloc.mark_savepoint(OWN);
                    // Rows 4..=8 went in unannounced.
                    assert_eq!(above(8, OWN, 2), 9);
                    // The next statement fails: 4..=9 stay, and the floor
                    // above them.
                    assert_eq!(above(9, OWN, 3), 10);
                    alloc.rewind_statement(OWN, 3);
                    assert_eq!(alloc.next_rowid(&k), Some(10));
                    if peer_draws {
                        assert_eq!(above(3, PEER, 1), 10);
                    }
                    alloc.rewind_to_mark(&mark);
                    let label = format!("{mode:?}, known {is_known}, peer draws {peer_draws}");
                    let expected = if peer_draws { 11 } else { 4 };
                    assert_eq!(above(3, OWN, 4), expected, "{label}");
                }
            }
        }
    }

    /// The failed statement of the test above, when it is the one that raised
    /// the floor: the rows before it keep it (bd-j0gh6).
    #[test]
    fn a_statement_rewind_keeps_the_floor_over_the_rows_before_it() {
        for is_known in [false, true] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let k = key(1, 1);
            alloc.claim_table(k, 20);
            let above = |visible_max: i64, session: u64, statement: u64| {
                alloc
                    .allocate_one_above_visible_max(
                        k,
                        visible_max,
                        0,
                        RowIdMode::Normal,
                        session,
                        statement,
                        0,
                    )
                    .unwrap()
                    .get()
            };
            if is_known {
                assert_eq!(above(2, 10, 1), 3);
            }
            assert_eq!(above(8, 10, 2), 9);
            alloc.rewind_statement(10, 2);
            // The peer sees none of the rows 4..=8 and must not get their
            // numbers.
            assert_eq!(above(3, 20, 1), 9, "known {is_known}");
        }
    }

    /// bd-u65rh / bd-failed-insert-rowid-floor-l53w4: explicit-rowid floor
    /// bumps rewind cleanly on statement rollback, savepoint rollback, full
    /// rollback, fresh-table creation, exhaustion (`RowId::MAX`), and unlanded
    /// secondary-index conflict, while preserving the gap whenever a concurrent
    /// peer allocates, writes a sub-tip explicit rowid, or observes exhaustion.
    #[test]
    fn explicit_floor_bumps_rewind_alone_and_keep_gap_when_peer_intervenes() {
        let (session_a, session_b) = (10u64, 20u64);
        let k = key(1, 1);

        // 1. Statement rewind restores both Normal and AutoIncrement tips &
        // high-water marks (including from EXHAUSTED_NEXT_ROWID).
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 2, mode);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90001)),
                2,
                mode,
                session_a,
                1,
                90001,
            );
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90002)),
                2,
                mode,
                session_a,
                1,
                90002,
            );
            assert_eq!(alloc.next_rowid(&k), Some(90003));
            alloc.rewind_statement(session_a, 1);
            assert_eq!(alloc.next_rowid(&k), Some(3), "{mode:?} statement rewind");
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
            }
            assert_eq!(alloc.session_reservation_len(), 0);

            // Exhausting explicit RowId::MAX rewinds back to 3.
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::MAX),
                2,
                mode,
                session_a,
                2,
                i64::MAX,
            );
            assert_eq!(alloc.next_rowid(&k), Some(EXHAUSTED_NEXT_ROWID));
            alloc.rewind_statement(session_a, 2);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(3),
                "{mode:?} rewind from MAX exhaustion"
            );
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
            }
        }

        // 2. Fresh table (absent from `tables` before the explicit bump):
        // rewinding removes the entry so the next insert re-reads max(rowid).
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mark = alloc.mark_savepoint(session_a);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(7)),
                1,
                RowIdMode::AutoIncrement,
                session_a,
                1,
                7,
            );
            assert_eq!(alloc.next_rowid(&k), Some(8));
            alloc.rewind_to_mark(&mark);
            assert!(
                !alloc.is_initialized(&k),
                "fresh-table explicit bump rollback must remove the uninitialized entry"
            );
            assert_eq!(alloc.session_reservation_len(), 0);
        }

        // 3. Peer allocates an implicit rowid after A's explicit bump: A's
        // rewind keeps the gap and never reissues the peer's rowid.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, RowIdMode::Normal);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90001)),
                0,
                RowIdMode::Normal,
                session_a,
                1,
                90001,
            );
            assert_eq!(
                alloc.allocate_one_for_session(k, session_b).unwrap().get(),
                90002
            );
            alloc.rewind_statement(session_a, 1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(90003),
                "peer allocation 90002 must keep the gap"
            );
        }

        // 4. Peer writes a sub-tip explicit rowid (500 < 90002) while A's
        // explicit bump is active: A's rewind must NOT rewind back to 3 over
        // the peer's row 500.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, RowIdMode::Normal);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90001)),
                0,
                RowIdMode::Normal,
                session_a,
                1,
                90001,
            );
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(500)),
                0,
                RowIdMode::Normal,
                session_b,
                1,
                500,
            );
            alloc.rewind_statement(session_a, 1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(90002),
                "sub-tip peer explicit write 500 must block rewind below it"
            );
        }

        // 5. Peer gets Exhausted after A bumped to RowId::MAX and falls back to
        // inserting a random rowid (which calls bump_explicit_floor_for_statement
        // with `is_implicit_alloc == false`): A must not un-exhaust the table
        // while the peer holds that random rowid.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, RowIdMode::Normal);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::MAX),
                0,
                RowIdMode::Normal,
                session_a,
                1,
                i64::MAX,
            );
            assert_eq!(
                alloc.allocate_one_for_session(k, session_b),
                Err(RowIdAllocError::Exhausted)
            );
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(42_424)),
                0,
                RowIdMode::Normal,
                session_b,
                1,
                42_424,
            );
            alloc.rewind_statement(session_a, 1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(EXHAUSTED_NEXT_ROWID),
                "peer random-rowid insert after exhaustion must prevent un-exhausting"
            );
        }

        // 6. Unlanded explicit rowid (OR FAIL vs OR IGNORE on Normal and
        // AutoIncrement): OR FAIL rewinds both; OR IGNORE rewinds Normal and
        // burns AutoIncrement (matching stock).
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(1)), 1, RowIdMode::AutoIncrement);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(10)),
                1,
                RowIdMode::AutoIncrement,
                session_a,
                1,
                10,
            );
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90001)),
                1,
                RowIdMode::AutoIncrement,
                session_a,
                1,
                90001,
            );
            // OR IGNORE (!statement_failed) keeps AutoIncrement bump.
            alloc.rewind_unlanded_explicit(session_a, k, 90001, false);
            assert_eq!(alloc.next_rowid(&k), Some(90002));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(90001));
            // OR FAIL (statement_failed) rewinds AutoIncrement bump back to 11.
            alloc.rewind_unlanded_explicit(session_a, k, 90001, true);
            assert_eq!(alloc.next_rowid(&k), Some(11));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(10));
        }

        // 7. Nested savepoint after a rolled-back statement still rewinds the
        // earlier statement's explicit bump cleanly.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(1)), 1, RowIdMode::AutoIncrement);
            let sp = alloc.mark_savepoint(session_a);
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(100)),
                1,
                RowIdMode::AutoIncrement,
                session_a,
                1,
                100,
            );
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(90001)),
                1,
                RowIdMode::AutoIncrement,
                session_a,
                2,
                90001,
            );
            alloc.rewind_statement(session_a, 2);
            assert_eq!(alloc.next_rowid(&k), Some(101));
            alloc.rewind_to_mark(&sp);
            assert_eq!(alloc.next_rowid(&k), Some(2));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(1));
        }
    }

    /// bd-w4pr1.13: a statement's run of explicit-rowid bumps raises the floor
    /// on every row (peers see it at once), rewinds exactly like one operation
    /// per row, and ends at every operation between its rows, so no peer's
    /// rewind can lower the floor under a later row of the run.
    #[test]
    fn explicit_run_raises_every_row_rewinds_exactly_and_ends_at_any_other_operation() {
        let (a, b, c) = (10_u64, 20_u64, 30_u64);
        let k = key(1, 1);
        let bump = |alloc: &ConcurrentRowIdAllocator,
                    mode: RowIdMode,
                    session: u64,
                    statement: u64,
                    rowid: i64| {
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(rowid)),
                2,
                mode,
                session,
                statement,
                rowid,
            );
        };

        // 1. Every row of the run raises the floor; a discarded later row gives
        // back just its raise (the high-water too); the statement's rewind
        // gives back the whole run.
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 2, mode);
            for rowid in 101..=110 {
                bump(&alloc, mode, a, 1, rowid);
                assert_eq!(
                    alloc.next_rowid(&k),
                    Some(rowid + 1),
                    "{mode:?} row {rowid}"
                );
            }
            alloc.rewind_unlanded_explicit(a, k, 109, true);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(111),
                "{mode:?}: 109 is not the last row"
            );
            alloc.rewind_unlanded_explicit(a, k, 110, true);
            assert_eq!(alloc.next_rowid(&k), Some(110), "{mode:?} discarded 110");
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(109));
            }
            bump(&alloc, mode, a, 1, 110);
            assert_eq!(alloc.next_rowid(&k), Some(111));
            alloc.rewind_statement(a, 1);
            assert_eq!(alloc.next_rowid(&k), Some(3), "{mode:?} statement rewind");
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(alloc.autoincrement_high_water(&k), Some(2));
            }
            assert_eq!(alloc.session_reservation_len(), 0);
        }

        // 2. OR IGNORE burns a discarded explicit rowid on AUTOINCREMENT, also
        // inside a run; OR FAIL gives it back.
        {
            let mode = RowIdMode::AutoIncrement;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 2, mode);
            bump(&alloc, mode, a, 1, 50);
            bump(&alloc, mode, a, 1, 60);
            alloc.rewind_unlanded_explicit(a, k, 60, false);
            assert_eq!(alloc.next_rowid(&k), Some(61));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(60));
            alloc.rewind_unlanded_explicit(a, k, 60, true);
            assert_eq!(alloc.next_rowid(&k), Some(51));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(50));
        }

        // 3. A sub-tip row inside a run leaves the floor; giving it back too.
        {
            let mode = RowIdMode::Normal;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, mode);
            bump(&alloc, mode, a, 1, 100);
            bump(&alloc, mode, a, 1, 50);
            assert_eq!(alloc.next_rowid(&k), Some(101));
            alloc.rewind_unlanded_explicit(a, k, 50, true);
            assert_eq!(alloc.next_rowid(&k), Some(101));
            alloc.rewind_statement(a, 1);
            assert_eq!(alloc.next_rowid(&k), Some(3));
        }

        // 4. A peer allocating mid-run gets a rowid above the run's last row.
        {
            let mode = RowIdMode::Normal;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, mode);
            for rowid in 101..=200 {
                bump(&alloc, mode, a, 1, rowid);
            }
            assert_eq!(
                alloc.allocate_one_for_statement(k, b, 1).unwrap().get(),
                201
            );
        }

        // 5. A peer's operation ends the run, so A's next row is an operation
        // of its own: the peer's later statement rewind cannot lower the
        // floor under A's row 104, and no one is handed 104.
        {
            let mode = RowIdMode::Normal;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, mode);
            bump(&alloc, mode, a, 1, 101);
            bump(&alloc, mode, a, 1, 102);
            assert_eq!(
                alloc.allocate_one_for_statement(k, b, 1).unwrap().get(),
                103
            );
            bump(&alloc, mode, a, 1, 104);
            alloc.rewind_statement(b, 1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(105),
                "B's rewind must keep A's row 104 below the floor"
            );
            let first = alloc.allocate_one_for_statement(k, c, 1).unwrap().get();
            let second = alloc.allocate_one_for_statement(k, c, 1).unwrap().get();
            assert_eq!((first, second), (105, 106));
            // A's own rewind sees the peers' operations and keeps the gap.
            alloc.rewind_statement(a, 1);
            assert_eq!(alloc.next_rowid(&k), Some(107));
        }

        // 6. A savepoint ends the run: a bump after it, even under the same
        // statement number, is given back by the rewind to the savepoint.
        {
            let mode = RowIdMode::Normal;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, mode);
            for rowid in 101..=103 {
                bump(&alloc, mode, a, 1, rowid);
            }
            let mark = alloc.mark_savepoint(a);
            for rowid in 104..=106 {
                bump(&alloc, mode, a, 1, rowid);
            }
            assert_eq!(alloc.next_rowid(&k), Some(107));
            alloc.rewind_to_mark(&mark);
            assert_eq!(alloc.next_rowid(&k), Some(104));
        }

        // 7. A run never spans statements: the second statement's rewind gives
        // back its own rows only, the transaction's mark all of them.
        {
            let mode = RowIdMode::Normal;
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            alloc.init_table(k, Some(RowId::new(2)), 0, mode);
            let begin = alloc.mark_savepoint(a);
            bump(&alloc, mode, a, 1, 101);
            bump(&alloc, mode, a, 1, 102);
            bump(&alloc, mode, a, 2, 103);
            bump(&alloc, mode, a, 2, 104);
            alloc.rewind_statement(a, 2);
            assert_eq!(alloc.next_rowid(&k), Some(103));
            alloc.rewind_to_mark(&begin);
            assert_eq!(alloc.next_rowid(&k), Some(3));
            assert_eq!(alloc.session_reservation_len(), 0);
        }
    }

    #[test]
    fn bd_ih8ak_clear_session_empty_hint_fast_path_preserves_cleanup() {
        let alloc = ConcurrentRowIdAllocator::new(epoch(1));
        let k = key(1, 7);
        alloc.init_table(k, Some(RowId::new(5)), 0, RowIdMode::Normal);

        // Fresh allocator has all empty hints cleared.
        assert!(!alloc.session_reservations_nonempty.load(Ordering::Acquire));
        assert!(!alloc.active_runs_nonempty.load(Ordering::Acquire));
        assert!(!alloc.claims_nonempty.load(Ordering::Acquire));
        alloc.clear_session(99);

        // Explicit bump with statement != 0 populates all three structures.
        alloc.bump_explicit_floor_for_statement(
            k,
            Some(RowId::new(10)),
            0,
            RowIdMode::Normal,
            11,
            1,
            10,
        );
        assert!(alloc.session_reservations_nonempty.load(Ordering::Acquire));
        assert!(alloc.active_runs_nonempty.load(Ordering::Acquire));
        assert!(alloc.claims_nonempty.load(Ordering::Acquire));
        assert_eq!(alloc.session_reservation_len(), 1);

        // Clearing an unrelated session leaves hints set and session 11 intact.
        alloc.clear_session(12);
        assert!(alloc.session_reservations_nonempty.load(Ordering::Acquire));
        assert!(alloc.active_runs_nonempty.load(Ordering::Acquire));
        assert!(alloc.claims_nonempty.load(Ordering::Acquire));
        assert_eq!(alloc.session_reservation_len(), 1);

        // Clearing session 11 empties all three and resets all three hints.
        alloc.clear_session(11);
        assert_eq!(alloc.session_reservation_len(), 0);
        assert!(!alloc.session_reservations_nonempty.load(Ordering::Acquire));
        assert!(!alloc.active_runs_nonempty.load(Ordering::Acquire));
        assert!(!alloc.claims_nonempty.load(Ordering::Acquire));
        assert!(alloc.claims.lock().is_empty());
        assert!(alloc.tables.lock().get(&k).unwrap().run.is_none());
    }

    #[test]
    fn bd_w4pr1_9_session_rowid_cache_range_reservation_and_exact_rewinds() {
        let k = key(1, 42);
        let s1 = 101_u64;
        let s2 = 102_u64;

        // 1 & 2: Adaptive 1 -> DEFAULT_RANGE_SIZE (64) + exact unused-tail flush
        // on COMMIT for both Normal and AutoIncrement.
        for mode in [RowIdMode::Normal, RowIdMode::AutoIncrement] {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut cache = SessionRowIdCache::new();

            // Row 1 reserves exactly 1 (zero unused tail for 1-row autocommit/txns).
            let r1 = cache
                .allocate_above_visible_max(&alloc, k, 0, 0, mode, s1, 1, 0)
                .unwrap();
            assert_eq!(r1.get(), 1);
            assert_eq!(alloc.next_rowid(&k), Some(2));

            // Row 2 reserves DEFAULT_RANGE_SIZE (64): [2..=65], leaving tip at 66.
            let r2 = cache
                .allocate_above_visible_max(&alloc, k, 1, 1, mode, s1, 1, 0)
                .unwrap();
            assert_eq!(r2.get(), 2);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(2 + i64::from(DEFAULT_RANGE_SIZE))
            );
            let depth_after_refill = alloc.tables.lock().get(&k).unwrap().depth;

            // Rows 3 and 4 come strictly from LocalRowIdCache without advancing depth.
            let r3 = cache
                .allocate_above_visible_max(&alloc, k, 2, 2, mode, s1, 1, 0)
                .unwrap();
            let r4 = cache
                .allocate_above_visible_max(&alloc, k, 3, 3, mode, s1, 1, 0)
                .unwrap();
            assert_eq!((r3.get(), r4.get()), (3, 4));
            assert_eq!(
                alloc.tables.lock().get(&k).unwrap().depth,
                depth_after_refill,
                "cached allocations must not touch shared table state"
            );

            // COMMIT flush returns unused [5..=65] so next solo txn starts at 5.
            cache.flush_all_to(&alloc, s1);
            alloc.clear_session(s1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(5),
                "bead_id=bd-w4pr1.9 partial range flush must return unused tail (mode={mode:?})"
            );
            if mode == RowIdMode::AutoIncrement {
                assert_eq!(
                    alloc.autoincrement_high_water(&k),
                    Some(4),
                    "AUTOINCREMENT high-water must rewind to highest used rowid"
                );
            }
        }

        // 3 & 4: Statement rewind within a cached range AND across a 64-boundary refill.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut cache = SessionRowIdCache::new();
            // Stmt 1 allocates 1 (count=1) and 2 (reserves [2..=65]).
            assert_eq!(
                cache
                    .allocate_above_visible_max(&alloc, k, 0, 0, RowIdMode::Normal, s1, 1, 0)
                    .unwrap()
                    .get(),
                1
            );
            assert_eq!(
                cache
                    .allocate_above_visible_max(&alloc, k, 1, 0, RowIdMode::Normal, s1, 1, 0)
                    .unwrap()
                    .get(),
                2
            );
            // Stmt 2 consumes 3, 4, 5 purely from local cache, then rolls back.
            for expected in 3..=5 {
                let got = cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        expected - 1,
                        0,
                        RowIdMode::Normal,
                        s1,
                        2,
                        0,
                    )
                    .unwrap()
                    .get();
                assert_eq!(got, expected);
            }
            cache.rewind_statement(&alloc, s1, 2);
            // Stmt 3 consumes 3..=63 (leaving [64..=65] in range 1).
            for expected in 3..=63 {
                let got = cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        expected - 1,
                        0,
                        RowIdMode::Normal,
                        s1,
                        3,
                        0,
                    )
                    .unwrap()
                    .get();
                assert_eq!(got, expected);
            }
            // Stmt 4 consumes 64, 65 (exhausting range 1), refills [66..=129],
            // consumes 66, 67, then fails and rolls back across the boundary.
            for expected in 64..=67 {
                let got = cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        expected - 1,
                        0,
                        RowIdMode::Normal,
                        s1,
                        4,
                        0,
                    )
                    .unwrap()
                    .get();
                assert_eq!(got, expected);
            }
            assert_eq!(
                alloc.next_rowid(&k),
                Some(66 + i64::from(DEFAULT_RANGE_SIZE))
            );
            cache.rewind_statement(&alloc, s1, 4);
            assert_eq!(alloc.next_rowid(&k), Some(66));
            // Stmt 5 MUST recover 64, 65 (pre-refill tail) AND 66, 67 (rewound range 2).
            for expected in 64..=67 {
                let got = cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        expected - 1,
                        0,
                        RowIdMode::Normal,
                        s1,
                        5,
                        0,
                    )
                    .unwrap()
                    .get();
                assert_eq!(got, expected);
            }
        }

        // 5: rewind_unlanded_one (including discarding the very first row of a batch range).
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut cache = SessionRowIdCache::new();
            assert_eq!(
                cache
                    .allocate_above_visible_max(&alloc, k, 0, 0, RowIdMode::AutoIncrement, s1, 1, 0)
                    .unwrap()
                    .get(),
                1
            );
            let r2 = cache
                .allocate_above_visible_max(&alloc, k, 1, 1, RowIdMode::AutoIncrement, s1, 2, 0)
                .unwrap()
                .get();
            assert_eq!(r2, 2);
            // Discard row 2 (failed statement) -> put back in cache -> flush restores hw=1, next=2.
            cache.rewind_unlanded_one(&alloc, s1, k, 2);
            cache.flush_all_to(&alloc, s1);
            alloc.clear_session(s1);
            assert_eq!(alloc.next_rowid(&k), Some(2));
            assert_eq!(alloc.autoincrement_high_water(&k), Some(1));
        }

        // 6: Interleaved explicit bump flushes unused tail first and rewinds cleanly.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut cache = SessionRowIdCache::new();
            for expected in 1..=3 {
                assert_eq!(
                    cache
                        .allocate_above_visible_max(
                            &alloc,
                            k,
                            expected - 1,
                            0,
                            RowIdMode::Normal,
                            s1,
                            1,
                            0,
                        )
                        .unwrap()
                        .get(),
                    expected
                );
            }
            cache.flush_key_to(&alloc, s1, k);
            assert_eq!(alloc.next_rowid(&k), Some(4));
            alloc.bump_explicit_floor_for_statement(
                k,
                Some(RowId::new(10)),
                0,
                RowIdMode::Normal,
                s1,
                2,
                10,
            );
            assert_eq!(alloc.next_rowid(&k), Some(11));
            cache.rewind_statement(&alloc, s1, 2);
            assert_eq!(alloc.next_rowid(&k), Some(4));
        }

        // 7: Clamping near RowId::MAX (bd-6i9c5) + unused tail return across i64::MAX wrap.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut cache = SessionRowIdCache::new();
            let start_max = RowId::MAX.get() - 5;
            assert_eq!(
                cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        start_max,
                        0,
                        RowIdMode::Normal,
                        s1,
                        1,
                        0,
                    )
                    .unwrap()
                    .get(),
                RowId::MAX.get() - 4
            );
            // Second call requests 64, clamps cleanly to remaining 4 [MAX-3 ..= MAX].
            assert_eq!(
                cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        RowId::MAX.get() - 4,
                        0,
                        RowIdMode::Normal,
                        s1,
                        1,
                        0,
                    )
                    .unwrap()
                    .get(),
                RowId::MAX.get() - 3
            );
            assert_eq!(
                cache
                    .allocate_above_visible_max(
                        &alloc,
                        k,
                        RowId::MAX.get() - 3,
                        0,
                        RowIdMode::Normal,
                        s1,
                        1,
                        0,
                    )
                    .unwrap()
                    .get(),
                RowId::MAX.get() - 2
            );
            // Returning unused [MAX-1, MAX] must restore next_rowid from EXHAUSTED back to MAX-1.
            cache.flush_all_to(&alloc, s1);
            alloc.clear_session(s1);
            assert_eq!(alloc.next_rowid(&k), Some(RowId::MAX.get() - 1));
            // Draining the last two succeeds and only the next overflows.
            let mut c2 = SessionRowIdCache::new();
            assert_eq!(
                c2.allocate_above_visible_max(
                    &alloc,
                    k,
                    RowId::MAX.get() - 2,
                    0,
                    RowIdMode::Normal,
                    s2,
                    1,
                    0,
                )
                .unwrap()
                .get(),
                RowId::MAX.get() - 1
            );
            assert_eq!(
                c2.allocate_above_visible_max(
                    &alloc,
                    k,
                    RowId::MAX.get() - 1,
                    0,
                    RowIdMode::Normal,
                    s2,
                    1,
                    0,
                )
                .unwrap()
                .get(),
                RowId::MAX.get()
            );
            assert_eq!(
                c2.allocate_above_visible_max(
                    &alloc,
                    k,
                    RowId::MAX.get(),
                    0,
                    RowIdMode::Normal,
                    s2,
                    1,
                    0,
                ),
                Err(RowIdAllocError::Exhausted)
            );
        }

        // 8: Concurrent peer gets a disjoint 64-rowid range; s1 flush never overwrites s2.
        {
            let alloc = ConcurrentRowIdAllocator::new(epoch(1));
            let mut c1 = SessionRowIdCache::new();
            let mut c2 = SessionRowIdCache::new();
            assert_eq!(
                c1.allocate_above_visible_max(&alloc, k, 0, 0, RowIdMode::Normal, s1, 1, 0)
                    .unwrap()
                    .get(),
                1
            );
            assert_eq!(
                c2.allocate_above_visible_max(&alloc, k, 0, 0, RowIdMode::Normal, s2, 1, 0)
                    .unwrap()
                    .get(),
                2
            );
            // s1 refills [3..=66], s2 refills [67..=130] — completely disjoint!
            let s1_b = c1
                .allocate_above_visible_max(&alloc, k, 1, 0, RowIdMode::Normal, s1, 1, 0)
                .unwrap()
                .get();
            let s2_b = c2
                .allocate_above_visible_max(&alloc, k, 2, 0, RowIdMode::Normal, s2, 1, 0)
                .unwrap()
                .get();
            assert_eq!(s1_b, 3);
            assert_eq!(s2_b, 3 + i64::from(DEFAULT_RANGE_SIZE));
            // s1 commits first; its unused [4..=66] cannot rewind past s2's reservation.
            c1.flush_all_to(&alloc, s1);
            alloc.clear_session(s1);
            assert_eq!(
                alloc.next_rowid(&k),
                Some(3 + 2 * i64::from(DEFAULT_RANGE_SIZE))
            );
            // s2 commits next; its unused [68..=130] sits at the tail and rewinds cleanly to 68.
            c2.flush_all_to(&alloc, s2);
            alloc.clear_session(s2);
            assert_eq!(alloc.next_rowid(&k), Some(s2_b + 1));
        }
    }
}
