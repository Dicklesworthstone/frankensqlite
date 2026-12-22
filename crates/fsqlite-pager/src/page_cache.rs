//! Zero-copy page cache backed by [`PageBufPool`] (§1.5 Mechanical Sympathy, bd-22n.2).
//!
//! The cache stores pages as [`PageBuf`] handles indexed by [`PageNumber`].
//! Page reads go directly from VFS into a pool-allocated buffer with no
//! intermediate heap allocation.  Callers receive `&[u8]` references into
//! the cached buffer — never copies.
//!
//! This module is the *plumbing layer* for zero-copy I/O; the full ARC
//! eviction policy lives in a higher-level module (bd-7pu).
//!
//! # Sharded Page Cache (bd-3wop3.2)
//!
//! [`ShardedPageCache`] partitions the page-number space across a power-of-two
//! shard array, each protected by its own mutex. This eliminates the global lock contention
//! that limited concurrent writer throughput to 8-16 threads.
//!
//! Shard selection uses a multiplicative hash of the page number to ensure
//! good distribution even for sequential page access patterns (common during
//! B-tree scans). Each shard is cache-line aligned (64 bytes) to prevent
//! false sharing between adjacent shards.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use asupersync::sync::Notify;

use fsqlite_error::{FrankenError, Result};
use fsqlite_observability::PageCacheEfficiencySnapshot;
use fsqlite_types::cx::Cx;
use fsqlite_types::sync_primitives::Mutex;
use fsqlite_types::{PageData, PageNumber, PageSize};
use fsqlite_vfs::VfsFile;

use crate::arc_cache::{ArcEvictionModel, CacheLookup};
use crate::page_buf::{PageBuf, PageBufPool, PageBufSlotPermit};
use crate::prefetch_l1_read;
use crate::s3_fifo::{QueueKind, S3Fifo, S3FifoConfig, S3FifoEvent};
use crate::thompson_partitioner::ThompsonPartitioner;

// ---------------------------------------------------------------------------
// Page buffer pool sizing
// ---------------------------------------------------------------------------

/// Default maximum number of page buffers when no explicit configuration is
/// provided.  At the standard 4 KiB page size this corresponds to **1 GiB** of
/// buffer memory.
///
/// The previous default was 65 536 (256 MiB), which proved insufficient for
/// multi-GiB databases with several indexed tables — normal B-tree operations
/// during INSERT transactions could exhaust the pool and surface
/// [`FrankenError::OutOfMemory`].
///
/// This value can be overridden at runtime via the `FSQLITE_PAGE_BUFFER_MAX`
/// environment variable, or programmatically through
/// [`PageCache::with_max_buffers`] / [`ShardedPageCache::with_max_buffers`].
pub const DEFAULT_PAGE_BUFFER_MAX: usize = 262_144;

fn default_page_buffer_max_from_env() -> usize {
    static DEFAULT_FROM_ENV: OnceLock<usize> = OnceLock::new();
    *DEFAULT_FROM_ENV.get_or_init(|| {
        std::env::var("FSQLITE_PAGE_BUFFER_MAX")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(DEFAULT_PAGE_BUFFER_MAX)
    })
}

/// Resolve the page-buffer-pool ceiling to use for a new cache.
///
/// Resolution order:
/// 1. If `explicit` is `Some`, use that value.
/// 2. If the `FSQLITE_PAGE_BUFFER_MAX` environment variable is set to a valid
///    `usize`, use that.
/// 3. Otherwise fall back to [`DEFAULT_PAGE_BUFFER_MAX`].
///
/// A value of `0` is silently promoted to `1` (a zero-capacity pool would be
/// useless).
pub fn resolve_page_buffer_max(explicit: Option<usize>) -> usize {
    let raw = explicit.unwrap_or_else(default_page_buffer_max_from_env);
    raw.max(1)
}

// ---------------------------------------------------------------------------
// PageCache
// ---------------------------------------------------------------------------

/// Cheap cache counters (no per-slot iteration, no eviction-policy lock).
///
/// Paired with [`ShardedPageCache::metrics_lightweight_snapshot`] for
/// hot-path callers (e.g. the e-process oracle) that only need the
/// aggregate hit/miss counters. The fields carry the same meaning as the
/// first six fields of [`PageCacheMetricsSnapshot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageCacheLightweightSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub admits: u64,
    pub evictions: u64,
    pub cached_pages: usize,
    pub pool_capacity: usize,
    /// Requested resident-page target, independent of the buffer-pool ceiling.
    pub cache_page_budget: usize,
}

impl PageCacheLightweightSnapshot {
    #[must_use]
    pub fn total_accesses(self) -> u64 {
        self.hits.saturating_add(self.misses)
    }

    #[must_use]
    pub fn hit_rate_percent(self) -> f64 {
        let total = self.total_accesses();
        if total == 0 {
            0.0
        } else {
            (self.hits as f64 * 100.0) / total as f64
        }
    }
}

/// High-water residency evidence for a bounded operation.
///
/// The instantaneous gauges on [`PageCacheMetricsSnapshot`] let a caller assert
/// the ceiling it *configured*; they cannot show the ceiling was never
/// approached, which is the assertion that matters after the fact. This carries
/// the maximum residency actually reached.
///
/// `exact` is the whole contract. In single-connection (fast-path) mode — the
/// mode a bounded migration runs in — residency changes only under a lock the
/// admission path already holds, so the peak is a true maximum. Otherwise the
/// peak is refreshed when a full snapshot is taken and is therefore a **lower
/// bound**: a spike between two samples is invisible. [`Self::proves_ceiling_never_approached`]
/// returns `None` in that case rather than a boolean, so a lower bound cannot be
/// mistaken for proof.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageCachePeakSnapshot {
    /// Maximum pages simultaneously resident since open or since the last
    /// [`ShardedPageCache::reset_peak_residency`].
    pub peak_cached_pages: usize,
    /// Whether `peak_cached_pages` is a true maximum rather than a sampled
    /// lower bound.
    pub exact: bool,
    /// Configured buffer-pool capacity, for context.
    pub pool_capacity: usize,
    /// Page size, so residency converts to bytes without a second call.
    pub page_size_bytes: usize,
}

impl PageCachePeakSnapshot {
    /// Peak resident bytes, saturating.
    #[must_use]
    pub const fn peak_resident_bytes(&self) -> u64 {
        (self.peak_cached_pages as u64).saturating_mul(self.page_size_bytes as u64)
    }

    /// Whether residency provably stayed at or below `ceiling_pages`.
    ///
    /// Returns `None` when the peak is only a sampled lower bound, because no
    /// honest answer exists then. A certifier that treats `None` as "true" has
    /// defeated the point of this type.
    #[must_use]
    pub const fn proves_ceiling_never_approached(&self, ceiling_pages: usize) -> Option<bool> {
        if self.exact {
            Some(self.peak_cached_pages <= ceiling_pages)
        } else {
            None
        }
    }

    /// Peak residency as a percent of the configured pool capacity.
    #[must_use]
    pub fn peak_utilisation_percent(&self) -> f64 {
        if self.pool_capacity == 0 {
            0.0
        } else {
            (self.peak_cached_pages as f64 * 100.0) / self.pool_capacity as f64
        }
    }
}

/// Point-in-time page-cache counters and gauges.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PageCacheMetricsSnapshot {
    /// Number of successful cache probes.
    pub hits: u64,
    /// Number of failed cache probes.
    pub misses: u64,
    /// Number of fresh pages admitted into the cache.
    pub admits: u64,
    /// Number of pages evicted from the cache.
    pub evictions: u64,
    /// Number of pages currently resident in the cache.
    pub cached_pages: usize,
    /// Configured buffer-pool capacity (max page buffers).
    pub pool_capacity: usize,
    /// Requested resident-page target. Dirty pages and active read flights
    /// may temporarily prevent convergence; this is not a total-memory cap.
    pub cache_page_budget: usize,
    /// Percent of cached pages currently dirty (0-100).
    pub dirty_ratio_pct: u64,
    /// Adaptive cache "recent" list size (ARC-compatible gauge).
    pub t1_size: usize,
    /// Adaptive cache "frequent" list size (ARC-compatible gauge).
    pub t2_size: usize,
    /// ARC ghost list B1 size (compatibility gauge).
    pub b1_size: usize,
    /// ARC ghost list B2 size (compatibility gauge).
    pub b2_size: usize,
    /// ARC adaptive target parameter P (compatibility gauge).
    pub p_target: usize,
    /// Number of pages that currently have multiple visible MVCC versions.
    pub mvcc_multi_version_pages: usize,
}

/// Observer-only queue classification for a resident cache page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageCacheQueueKind {
    T1,
    T2,
    B1,
    B2,
}

impl PageCacheQueueKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::T1 => "t1",
            Self::T2 => "t2",
            Self::B1 => "b1",
            Self::B2 => "b2",
        }
    }
}

/// Point-in-time diagnostics for one resident cache page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageCachePageSnapshot {
    pub page_no: PageNumber,
    /// Present when the cache implementation exposes multiple resident MVCC
    /// versions of the same logical page. The active page cache keeps only the
    /// published image, so this is currently `None`.
    pub version_txn_id: Option<u64>,
    pub queue: Option<PageCacheQueueKind>,
    pub dirty: bool,
    pub ref_count: u32,
    pub access_count: u64,
}

impl PageCacheMetricsSnapshot {
    /// Total cache probes (`hits + misses`).
    #[must_use]
    pub fn total_accesses(self) -> u64 {
        self.hits.saturating_add(self.misses)
    }

    /// Hit-rate as a percentage in `[0.0, 100.0]`.
    #[must_use]
    pub fn hit_rate_percent(self) -> f64 {
        let total = self.total_accesses();
        if total == 0 {
            0.0
        } else {
            (self.hits as f64 * 100.0) / total as f64
        }
    }

    /// Convert the raw pager counters into the shared observability snapshot.
    #[must_use]
    pub fn efficiency_snapshot(self) -> PageCacheEfficiencySnapshot {
        PageCacheEfficiencySnapshot {
            hits: self.hits,
            misses: self.misses,
            admits: self.admits,
            evictions: self.evictions,
            cached_pages: self.cached_pages,
            pool_capacity: self.pool_capacity,
            dirty_ratio_pct: self.dirty_ratio_pct,
            t1_size: self.t1_size,
            t2_size: self.t2_size,
            b1_size: self.b1_size,
            b2_size: self.b2_size,
            p_target: self.p_target,
            mvcc_multi_version_pages: self.mvcc_multi_version_pages,
        }
    }
}

/// Eviction policy used by [`PageCache`] and [`ShardedPageCache`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PageCacheEvictionPolicy {
    /// Keep the existing best-effort arbitrary victim selection.
    #[default]
    Arbitrary,
    /// Reconstruct an S3-FIFO queue state from recent accesses and use it to
    /// choose the next victim.
    S3Fifo(S3FifoConfig),
    /// Reconstruct an ARC (Adaptive Replacement Cache) ordering from recent
    /// accesses and use its REPLACE rule to choose the next victim. ARC keeps a
    /// recency list (T1) and a frequency list (T2) with ghost history, giving
    /// strong scan resistance — see [`crate::arc_cache::ArcEvictionModel`].
    Arc(ArcEvictionConfig),
    /// S3-FIFO whose small/main (hot-partition) split is tuned online by a
    /// Thompson-sampling bandit ([`crate::thompson_partitioner::ThompsonPartitioner`])
    /// from cache hit/miss feedback. Starts from the given config's split and
    /// adapts the small-queue size toward whichever ratio yields more hits.
    S3FifoAdaptive(S3FifoConfig),
}

/// Configuration for the ARC eviction policy ([`PageCacheEvictionPolicy::Arc`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArcEvictionConfig {
    capacity: usize,
}

impl ArcEvictionConfig {
    /// Create an ARC eviction config with the given prototype capacity. The
    /// capacity is a sizing hint for the reconstructed model and access-trace
    /// bound; the live capacity used per eviction is the current resident count.
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
        }
    }

    /// Prototype capacity hint.
    #[must_use]
    pub fn capacity(self) -> usize {
        self.capacity
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct S3FifoQueueSnapshot {
    small_len: usize,
    main_len: usize,
    ghost_len: usize,
    small_capacity: usize,
}

/// Diagnostic work receipt for one reconstruction. Counts cover
/// the completion loop, including its final empty scan, not access-trace replay.
#[cfg(any(test, feature = "bench-internals"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct S3FifoReconstructionWork {
    model_built: bool,
    completion_rounds: usize,
    resident_keys_scanned: usize,
    missing_page_insertions: usize,
    /// The loop consumed its budget; this does not assert that its final
    /// insertion left missing residents (there is no extra validation scan).
    completion_budget_exhausted: bool,
}

#[cfg(test)]
thread_local! {
    static S3_FIFO_QUEUE_WORK_CAPTURE: RefCell<Option<Vec<S3FifoReconstructionWork>>> =
        const { RefCell::new(None) };
    static S3_FIFO_QUEUE_WORK_ACTIVE: Cell<bool> = const { Cell::new(false) };
}

/// Scope receipt collection outside the measurement's elapsed interval.
#[cfg(test)]
struct S3FifoQueueWorkCapture;

#[cfg(test)]
impl S3FifoQueueWorkCapture {
    fn start() -> Self {
        S3_FIFO_QUEUE_WORK_CAPTURE.with_borrow_mut(|capture| {
            assert!(capture.is_none(), "queue work capture must not nest");
            *capture = Some(Vec::with_capacity(1));
        });
        Self
    }

    fn finish(self) -> Vec<S3FifoReconstructionWork> {
        let receipts = S3_FIFO_QUEUE_WORK_CAPTURE.with_borrow_mut(|capture| {
            capture.take().expect("queue work capture remains installed")
        });
        drop(self);
        receipts
    }
}

#[cfg(test)]
impl Drop for S3FifoQueueWorkCapture {
    fn drop(&mut self) {
        S3_FIFO_QUEUE_WORK_CAPTURE.with_borrow_mut(|capture| {
            let _ = capture.take();
        });
    }
}

/// Attribute only the synchronous build_model call made by queue_snapshot.
/// Other reconstruction callers cannot publish into the enabled capture.
#[cfg(test)]
struct S3FifoQueueWorkScope {
    enabled: bool,
    previous_active: bool,
}

#[cfg(test)]
impl S3FifoQueueWorkScope {
    fn enter() -> Self {
        let enabled = S3_FIFO_QUEUE_WORK_CAPTURE.with_borrow(Option::is_some);
        let previous_active = enabled && S3_FIFO_QUEUE_WORK_ACTIVE.replace(true);
        Self {
            enabled,
            previous_active,
        }
    }
}

#[cfg(test)]
impl Drop for S3FifoQueueWorkScope {
    fn drop(&mut self) {
        if self.enabled {
            S3_FIFO_QUEUE_WORK_ACTIVE.set(self.previous_active);
        }
    }
}

#[cfg(test)]
fn record_s3_fifo_queue_work(work: S3FifoReconstructionWork) {
    if S3_FIFO_QUEUE_WORK_ACTIVE.get() {
        S3_FIFO_QUEUE_WORK_CAPTURE.with_borrow_mut(|capture| {
            if let Some(receipts) = capture.as_mut() {
                receipts.push(work);
            }
        });
    }
}

/// Opt-in, current-thread observations for the public SQL measurement harness.
/// This records actual reconstruction work without reconstructing a model when
/// a snapshot is read. It does not observe work on other executor threads.
#[cfg(feature = "bench-internals")]
#[doc(hidden)]
pub mod s3_fifo_reconstruction_diagnostics {
    use std::cell::Cell;
    use std::marker::PhantomData;
    use std::rc::Rc;

    use super::S3FifoReconstructionWork;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Caller {
        QueueSnapshot,
        ChooseVictim,
        QueueAssignments,
        Unknown,
    }

    pub const CALLERS: [Caller; 4] = [
        Caller::QueueSnapshot,
        Caller::ChooseVictim,
        Caller::QueueAssignments,
        Caller::Unknown,
    ];

    impl Caller {
        #[must_use]
        pub const fn name(self) -> &'static str {
            match self {
                Self::QueueSnapshot => "queue_snapshot",
                Self::ChooseVictim => "choose_victim",
                Self::QueueAssignments => "queue_assignments",
                Self::Unknown => "unknown",
            }
        }
    }

    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct Tally {
        pub attempts: usize,
        pub models_built: usize,
        pub empty_refusals: usize,
        pub oversized_refusals: usize,
        pub resident_pages: usize,
        pub trace_entries: usize,
        pub replayed_accesses: usize,
        pub replayed_insertions: usize,
        pub completion_rounds: usize,
        pub resident_keys_scanned: usize,
        pub missing_page_insertions: usize,
        pub exhausted_budgets: usize,
    }

    thread_local! {
        static CAPTURE: Cell<Option<[Tally; 4]>> = const { Cell::new(None) };
        static CALLER: Cell<Caller> = const { Cell::new(Caller::Unknown) };
    }

    /// A capture must stay on its originating thread, including across awaits.
    /// No cell borrow is retained while the caller executes SQL.
    pub struct Capture {
        _thread_bound: PhantomData<Rc<()>>,
    }

    impl Capture {
        /// Start an empty current-thread capture.
        ///
        /// # Panics
        /// Panics if a capture is already active, leaving that capture intact.
        #[must_use]
        pub fn start() -> Self {
            assert!(CAPTURE.get().is_none(), "reconstruction capture already active");
            CAPTURE.set(Some([Tally::default(); 4]));
            Self {
                _thread_bound: PhantomData,
            }
        }

        /// Read the current tallies without performing cache work.
        ///
        /// # Panics
        /// Panics if the originating thread no longer has an active capture.
        #[must_use]
        pub fn snapshot(&self) -> [Tally; 4] {
            CAPTURE.get().expect("reconstruction capture is active")
        }

        #[must_use]
        pub fn finish(self) -> [Tally; 4] {
            self.snapshot()
        }
    }

    impl Drop for Capture {
        fn drop(&mut self) {
            CAPTURE.set(None);
        }
    }

    pub(super) struct CallerScope(Caller);

    impl CallerScope {
        pub(super) fn enter(caller: Caller) -> Self {
            Self(CALLER.replace(caller))
        }
    }

    impl Drop for CallerScope {
        fn drop(&mut self) {
            CALLER.set(self.0);
        }
    }

    pub(super) fn record(
        resident_pages: usize,
        trace_entries: usize,
        replayed_accesses: usize,
        replayed_insertions: usize,
        work: S3FifoReconstructionWork,
    ) {
        if let Some(mut tallies) = CAPTURE.get() {
            let tally = &mut tallies[CALLER.get() as usize];
            tally.attempts += 1;
            tally.models_built += usize::from(work.model_built);
            tally.empty_refusals += usize::from(resident_pages == 0);
            tally.oversized_refusals += usize::from(
                resident_pages > super::S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS,
            );
            tally.resident_pages += resident_pages;
            tally.trace_entries += trace_entries;
            tally.replayed_accesses += replayed_accesses;
            tally.replayed_insertions += replayed_insertions;
            tally.completion_rounds += work.completion_rounds;
            tally.resident_keys_scanned += work.resident_keys_scanned;
            tally.missing_page_insertions += work.missing_page_insertions;
            tally.exhausted_budgets += usize::from(work.completion_budget_exhausted);
            CAPTURE.set(Some(tallies));
        }
    }
}

const S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS: usize = 4_096;
const S3_FIFO_RECONSTRUCTED_EVICTION_MAX_TRACE_ENTRIES: usize = 8_192;

/// Entries tested per step when an access trace is searched for one page.
const ACCESS_TRACE_SEARCH_BLOCK: usize = 32;

/// Index of the first `page_no` in `entries`.
///
/// A whole block is tested without an early exit, which compiles to wide
/// compares; only the block that holds the page is searched entry by entry.
/// Every eviction searches the whole trace (bd-w4pr1.13.12), and an evicted
/// page is usually in it once.
fn first_access_trace_position(entries: &[PageNumber], page_no: PageNumber) -> Option<usize> {
    let mut searched = 0;
    let (blocks, _) = entries.as_chunks::<ACCESS_TRACE_SEARCH_BLOCK>();
    for block in blocks {
        let hits = block.iter().fold(0_u32, |hits, candidate| {
            hits | u32::from(*candidate == page_no)
        });
        if hits != 0 {
            break;
        }
        searched += ACCESS_TRACE_SEARCH_BLOCK;
    }
    entries[searched..]
        .iter()
        .position(|candidate| *candidate == page_no)
        .map(|offset| searched + offset)
}

/// Position of the first `page_no` at or after `from` in a trace held as the
/// two halves of a ring (`front`, then `back`); the trace length when there is
/// none.
fn next_access_trace_position(
    front: &[PageNumber],
    back: &[PageNumber],
    page_no: PageNumber,
    from: usize,
) -> usize {
    if from < front.len()
        && let Some(offset) = first_access_trace_position(&front[from..], page_no)
    {
        return from + offset;
    }
    let back_from = from.max(front.len()) - front.len();
    first_access_trace_position(&back[back_from..], page_no).map_or_else(
        || front.len() + back.len(),
        |offset| front.len() + back_from + offset,
    )
}

/// Move the ring entries `run` down so that they start at `to`, where
/// `to < run.start`. Entries are copied in ring order, so a destination never
/// covers an entry that has not been moved yet.
fn move_access_trace_run(
    front: &mut [PageNumber],
    back: &mut [PageNumber],
    run: std::ops::Range<usize>,
    to: usize,
) {
    let front_len = front.len();
    let shift = run.start - to;
    // Entries that start in `front` stay in `front`.
    let front_end = run.end.min(front_len);
    if run.start < front_end {
        front.copy_within(run.start..front_end, to);
    }
    // Entries that start in `back` fill the last `shift` slots of `front`
    // first and move down inside `back` after that.
    let back_start = run.start.max(front_len);
    if back_start < run.end {
        let source = back_start - front_len;
        let source_end = run.end - front_len;
        let into_front = front_len
            .saturating_sub(back_start - shift)
            .min(run.end - back_start);
        if into_front > 0 {
            let target = back_start - shift;
            front[target..target + into_front]
                .copy_from_slice(&back[source..source + into_front]);
        }
        if source + into_front < source_end {
            back.copy_within(
                source + into_front..source_end,
                back_start + into_front - shift - front_len,
            );
        }
    }
}

/// Remove every `page_no` from an access trace held as the two halves of a
/// ring, keeping the other entries in their order, and return how many entries
/// remain. The kept entries occupy the first positions of the ring.
fn compact_access_trace_without(
    front: &mut [PageNumber],
    back: &mut [PageNumber],
    page_no: PageNumber,
) -> usize {
    let len = front.len() + back.len();
    let mut write = next_access_trace_position(front, back, page_no, 0);
    let mut read = write + 1;
    while read < len {
        let hit = next_access_trace_position(front, back, page_no, read);
        move_access_trace_run(front, back, read..hit, write);
        write += hit - read;
        read = hit + 1;
    }
    write
}

/// The odd multiplier of [`ForgottenTracePages::home`] (MurmurHash3's
/// `0x85EB_CA6B`), chosen apart from [`GOLDEN_RATIO_32`].
const FORGOTTEN_TRACE_PAGE_HASH: u32 = 0x85EB_CA6B;

/// Pages forgotten while an [`AccessTrace`] is sparse, waiting for its next
/// compaction (bd-w4pr1.13.18, lever BF1).
///
/// Each waiting page keeps its cut: the trace's length when the page was last
/// forgotten. The page's entries before the cut are dead; entries recorded
/// after it (the page was read back in) are live. Open addressing with linear
/// probing over page numbers, a 0 key marking an empty slot (page numbers are
/// nonzero), never more than half full.
#[derive(Debug, Clone)]
struct ForgottenTracePages {
    keys: Box<[u32]>,
    cuts: Box<[u32]>,
    /// `32 - log2(keys.len())`, for multiplicative hashing of the page number.
    shift: u32,
    len: usize,
}

impl ForgottenTracePages {
    fn for_trace_bound(max_entries: usize) -> Self {
        let slots = (max_entries / 4).next_power_of_two().max(16);
        Self {
            keys: vec![0; slots].into_boxed_slice(),
            cuts: vec![0; slots].into_boxed_slice(),
            shift: 32 - slots.trailing_zeros(),
            len: 0,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[inline]
    fn is_half_full(&self) -> bool {
        self.len.saturating_mul(2) >= self.keys.len()
    }

    /// The slot a page's probe starts at: the top bits of the page number
    /// times [`FORGOTTEN_TRACE_PAGE_HASH`].
    ///
    /// bd-w4pr1.13.18 (lever CP1): the multiplier must not be the flat page
    /// table's [`GOLDEN_RATIO_32`]. The clean-buffer eviction walks the flat
    /// table in slot order, so the pages forgotten between two compactions
    /// are ordered by that table's hash and cover only part of its range.
    /// Under the same multiplier their homes here crowded into part of this
    /// table, and a compaction's probes ran several slots long at half load.
    #[inline]
    fn home(&self, key: u32) -> usize {
        usize::try_from(key.wrapping_mul(FORGOTTEN_TRACE_PAGE_HASH) >> self.shift).unwrap_or(0)
    }

    /// The page's cut, if it is waiting.
    #[inline]
    fn cut(&self, page_no: PageNumber) -> Option<usize> {
        if self.len == 0 {
            return None;
        }
        let key = page_no.get();
        let mask = self.keys.len() - 1;
        let mut slot = self.home(key);
        loop {
            match self.keys[slot] {
                0 => return None,
                found if found == key => {
                    return Some(usize::try_from(self.cuts[slot]).unwrap_or(usize::MAX));
                }
                _ => slot = (slot + 1) & mask,
            }
        }
    }

    /// Whether the entry of `page_no` at `position` belongs to a forgotten
    /// admission of the page.
    #[inline]
    fn kills(&self, page_no: PageNumber, position: usize) -> bool {
        self.cut(page_no).is_some_and(|cut| position < cut)
    }

    /// Wait `page_no` with `cut`. A page forgotten again moves its cut forward,
    /// which kills a superset of the entries the earlier cut did.
    fn insert(&mut self, page_no: PageNumber, cut: usize) {
        let key = page_no.get();
        let cut = u32::try_from(cut).unwrap_or(u32::MAX);
        let mask = self.keys.len() - 1;
        let mut slot = self.home(key);
        loop {
            match self.keys[slot] {
                0 => {
                    self.keys[slot] = key;
                    self.cuts[slot] = cut;
                    self.len += 1;
                    return;
                }
                found if found == key => {
                    self.cuts[slot] = cut;
                    return;
                }
                _ => slot = (slot + 1) & mask,
            }
        }
    }

    fn clear(&mut self) {
        if self.len > 0 {
            self.keys.fill(0);
            self.len = 0;
        }
    }
}

/// The bounded access history an eviction tracker replays.
///
/// Its contents are those of the eager history it replaced, entry for entry:
/// entries in recording order, the oldest dropped at the bound, and every
/// entry of a page removed when the page is forgotten, unless the history is
/// longer than [`S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS`].
///
/// bd-w4pr1.13.18 (lever BF1): every page-cache eviction forgets its page, and
/// the eager removal searched and moved the whole history each time (about
/// 1.5k instructions a miss on random rowid lookups). A forget on a sparse
/// history now touches no entry: the page waits in `forgotten` with its cut,
/// and one compaction pass drops the dead entries of every waiting page once
/// the history reaches half its bound. Replays skip dead entries in between.
/// A forget on a denser history (live entries at least 3/8 of the bound)
/// removes the page at once, as before, so a history of mostly live entries
/// never pays for repeated compactions. Positions stay stable while pages
/// wait, because the front is popped only after a compaction.
#[derive(Debug, Clone)]
struct AccessTrace {
    entries: VecDeque<PageNumber>,
    max_entries: usize,
    forgotten: ForgottenTracePages,
}

impl AccessTrace {
    fn new(max_entries: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(max_entries),
            max_entries,
            forgotten: ForgottenTracePages::for_trace_bound(max_entries),
        }
    }

    #[inline]
    fn record(&mut self, page_no: PageNumber) {
        if self.entries.len() >= self.max_entries {
            self.compact();
            if self.entries.len() >= self.max_entries {
                let _ = self.entries.pop_front();
            }
        }
        self.entries.push_back(page_no);
    }

    fn forget(&mut self, page_no: PageNumber) {
        if !self.forgotten.is_empty()
            && (self.entries.len() >= self.max_entries / 2 || self.forgotten.is_half_full())
        {
            self.compact();
        }
        if self.entries.is_empty() {
            return;
        }
        if self.forgotten.is_empty() {
            // No page waits, so the length is the live length.
            if self.entries.len() > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS {
                return;
            }
            if self.entries.len() >= self.max_entries.saturating_mul(3) / 8 {
                // Keep the exact retained order, including when the deque
                // wraps around: the runs between occurrences of the page move
                // down as blocks, in ring order.
                let (front, back) = self.entries.as_mut_slices();
                let kept = compact_access_trace_without(front, back, page_no);
                self.entries.truncate(kept);
                return;
            }
        }
        // Under half the bound (at most 4,096 entries), so the live length is
        // too, and the forget applies.
        self.forgotten.insert(page_no, self.entries.len());
    }

    /// Drop the entries of every waiting page, keeping the others in order.
    fn compact(&mut self) {
        if self.forgotten.is_empty() {
            return;
        }
        let forgotten = &self.forgotten;
        let entries = self.entries.make_contiguous();
        let mut kept = 0;
        for position in 0..entries.len() {
            let page_no = entries[position];
            if !forgotten.kills(page_no, position) {
                entries[kept] = page_no;
                kept += 1;
            }
        }
        self.entries.truncate(kept);
        self.forgotten.clear();
    }

    /// The live entries, oldest first.
    fn iter(&self) -> impl Iterator<Item = PageNumber> + '_ {
        let forgotten = &self.forgotten;
        self.entries
            .iter()
            .enumerate()
            .filter(move |(position, page_no)| !forgotten.kills(**page_no, *position))
            .map(|(_, page_no)| *page_no)
    }

    /// The number of live entries (tests and reconstruction diagnostics).
    #[cfg(any(test, feature = "bench-internals"))]
    fn len(&self) -> usize {
        if self.forgotten.is_empty() {
            self.entries.len()
        } else {
            self.iter().count()
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.forgotten.clear();
    }
}

#[derive(Debug, Clone)]
struct S3FifoEvictionTracker {
    config: S3FifoConfig,
    adaptation_interval: usize,
    adaptive_bounds: (usize, usize),
    access_trace: AccessTrace,
}

impl S3FifoEvictionTracker {
    fn new(config: S3FifoConfig) -> Self {
        let probe = S3Fifo::with_config(config);
        let max_trace_entries = config
            .capacity()
            .saturating_mul(8)
            .clamp(64, S3_FIFO_RECONSTRUCTED_EVICTION_MAX_TRACE_ENTRIES);
        Self {
            config,
            adaptation_interval: probe.adaptation_interval(),
            adaptive_bounds: probe.adaptive_bounds(),
            access_trace: AccessTrace::new(max_trace_entries),
        }
    }

    fn record_access(&mut self, page_no: PageNumber) {
        self.access_trace.record(page_no);
    }

    fn record_admit(&mut self, page_no: PageNumber) {
        self.record_access(page_no);
    }

    fn forget(&mut self, page_no: PageNumber) {
        self.access_trace.forget(page_no);
    }

    fn clear_history(&mut self) {
        self.access_trace.clear();
    }

    fn choose_victim(&self, resident_pages: &[PageNumber]) -> Option<PageNumber> {
        #[cfg(feature = "bench-internals")]
        let _caller = s3_fifo_reconstruction_diagnostics::CallerScope::enter(
            s3_fifo_reconstruction_diagnostics::Caller::ChooseVictim,
        );
        let resident_set: HashSet<PageNumber> = resident_pages.iter().copied().collect();
        let mut model = self.build_model(resident_pages)?;
        let synthetic_miss = choose_synthetic_miss_page(&resident_set)?;
        let events = model.insert(synthetic_miss);
        events.iter().find_map(|event| match event {
            S3FifoEvent::EvictedFromSmallToGhost(page_no)
            | S3FifoEvent::EvictedFromMain(page_no)
                if resident_set.contains(page_no) =>
            {
                Some(*page_no)
            }
            _ => None,
        })
    }

    fn queue_snapshot(&self, resident_pages: &[PageNumber]) -> Option<S3FifoQueueSnapshot> {
        #[cfg(feature = "bench-internals")]
        let _caller = s3_fifo_reconstruction_diagnostics::CallerScope::enter(
            s3_fifo_reconstruction_diagnostics::Caller::QueueSnapshot,
        );
        #[cfg(test)]
        let _work_scope = S3FifoQueueWorkScope::enter();
        let resident_set: HashSet<PageNumber> = resident_pages.iter().copied().collect();
        let model = self.build_model(resident_pages)?;
        Some(S3FifoQueueSnapshot {
            small_len: model
                .small_pages()
                .into_iter()
                .filter(|page_no| resident_set.contains(page_no))
                .count(),
            main_len: model
                .main_pages()
                .into_iter()
                .filter(|page_no| resident_set.contains(page_no))
                .count(),
            ghost_len: model
                .ghost_pages()
                .into_iter()
                .filter(|page_no| !resident_set.contains(page_no))
                .count(),
            small_capacity: model.config().small_capacity(),
        })
    }

    fn queue_assignments(
        &self,
        resident_pages: &[PageNumber],
    ) -> HashMap<PageNumber, PageCacheQueueKind> {
        #[cfg(feature = "bench-internals")]
        let _caller = s3_fifo_reconstruction_diagnostics::CallerScope::enter(
            s3_fifo_reconstruction_diagnostics::Caller::QueueAssignments,
        );
        let Some(model) = self.build_model(resident_pages) else {
            return HashMap::new();
        };

        resident_pages
            .iter()
            .filter_map(|page_no| {
                let queue = match model.lookup(*page_no) {
                    Some(location) => match location.kind {
                        QueueKind::Small => Some(PageCacheQueueKind::T1),
                        QueueKind::Main => Some(PageCacheQueueKind::T2),
                        QueueKind::Ghost => Some(PageCacheQueueKind::B1),
                    },
                    None => None,
                }?;
                Some((*page_no, queue))
            })
            .collect()
    }

    fn build_model(&self, resident_pages: &[PageNumber]) -> Option<S3Fifo> {
        #[cfg(any(test, feature = "bench-internals"))]
        let mut work = S3FifoReconstructionWork::default();
        if resident_pages.is_empty()
            || resident_pages.len() > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS
        {
            #[cfg(test)]
            record_s3_fifo_queue_work(work);
            #[cfg(feature = "bench-internals")]
            s3_fifo_reconstruction_diagnostics::record(resident_pages.len(), 0, 0, 0, work);
            return None;
        }

        let resident_set: HashSet<PageNumber> = resident_pages.iter().copied().collect();
        let mut resident_order = resident_pages.to_vec();
        resident_order.sort_unstable_by_key(|page_no| page_no.get());

        let mut model = S3Fifo::with_config(self.scaled_config(resident_pages.len()));
        model.set_adaptation_interval(self.adaptation_interval);
        let (min_bound, max_bound) = self.scaled_bounds(resident_pages.len());
        model.set_adaptive_bounds(min_bound, max_bound);

        #[cfg(feature = "bench-internals")]
        let (mut replayed_accesses, mut replayed_insertions) = (0, 0);
        for page_no in self.access_trace.iter() {
            if !resident_set.contains(&page_no) {
                continue;
            }
            #[cfg(feature = "bench-internals")]
            {
                replayed_accesses += 1;
            }
            if !model.access(page_no) {
                #[cfg(feature = "bench-internals")]
                {
                    replayed_insertions += 1;
                }
                let _ = model.insert(page_no);
            }
        }

        let mut remaining_rounds = resident_order.len().saturating_mul(2).max(1);
        while remaining_rounds > 0 {
            #[cfg(any(test, feature = "bench-internals"))]
            {
                work.completion_rounds += 1;
                work.resident_keys_scanned += resident_order.len();
            }
            let missing: Vec<PageNumber> = resident_order
                .iter()
                .copied()
                .filter(|page_no| {
                    !matches!(
                        model.lookup(*page_no),
                        Some(location) if location.kind != QueueKind::Ghost
                    )
                })
                .collect();
            if missing.is_empty() {
                break;
            }
            #[cfg(any(test, feature = "bench-internals"))]
            {
                work.missing_page_insertions += missing.len();
            }
            for page_no in missing {
                let _ = model.insert(page_no);
            }
            remaining_rounds = remaining_rounds.saturating_sub(1);
        }

        #[cfg(any(test, feature = "bench-internals"))]
        {
            work.model_built = true;
            work.completion_budget_exhausted = remaining_rounds == 0;
            #[cfg(test)]
            record_s3_fifo_queue_work(work);
            #[cfg(feature = "bench-internals")]
            s3_fifo_reconstruction_diagnostics::record(
                resident_pages.len(),
                self.access_trace.len(),
                replayed_accesses,
                replayed_insertions,
                work,
            );
        }
        Some(model)
    }

    fn scaled_config(&self, resident_pages: usize) -> S3FifoConfig {
        let capacity = resident_pages.max(1);
        let prototype_capacity = self.config.capacity().max(1);
        let small_capacity = scale_nonzero_for_eviction_policy(
            self.config.small_capacity(),
            prototype_capacity,
            capacity,
        )
        .clamp(1, capacity);
        let ghost_capacity = scale_nonzero_for_eviction_policy(
            self.config.ghost_capacity(),
            prototype_capacity,
            capacity,
        )
        .max(1);
        S3FifoConfig::with_limits(
            capacity,
            small_capacity,
            ghost_capacity,
            self.config.max_reinsert(),
        )
    }

    fn scaled_bounds(&self, resident_pages: usize) -> (usize, usize) {
        let capacity = resident_pages.max(1);
        let prototype_capacity = self.config.capacity().max(1);
        let min_bound =
            scale_nonzero_for_eviction_policy(self.adaptive_bounds.0, prototype_capacity, capacity)
                .clamp(1, capacity);
        let max_bound =
            scale_nonzero_for_eviction_policy(self.adaptive_bounds.1, prototype_capacity, capacity)
                .clamp(min_bound, capacity);
        (min_bound, max_bound)
    }
}

/// Reconstruct-from-trace ARC victim selector (bd-q7zls).
///
/// Mirrors [`S3FifoEvictionTracker`]: keeps a bounded access trace and, on
/// [`Self::choose_victim`], replays it into a data-less [`ArcEvictionModel`]
/// scaled to the current resident set, then applies ARC's REPLACE rule. This
/// reuses the real ARC algorithm without allocating page-data buffers per
/// eviction.
#[derive(Debug, Clone)]
struct ArcEvictionTracker {
    config: ArcEvictionConfig,
    access_trace: AccessTrace,
}

impl ArcEvictionTracker {
    fn new(config: ArcEvictionConfig) -> Self {
        let max_trace_entries = config
            .capacity()
            .saturating_mul(8)
            .clamp(64, S3_FIFO_RECONSTRUCTED_EVICTION_MAX_TRACE_ENTRIES);
        Self {
            config,
            access_trace: AccessTrace::new(max_trace_entries),
        }
    }

    fn record_access(&mut self, page_no: PageNumber) {
        self.access_trace.record(page_no);
    }

    fn record_admit(&mut self, page_no: PageNumber) {
        self.record_access(page_no);
    }

    fn forget(&mut self, page_no: PageNumber) {
        self.access_trace.forget(page_no);
    }

    fn clear_history(&mut self) {
        self.access_trace.clear();
    }

    fn choose_victim(&self, resident_pages: &[PageNumber]) -> Option<PageNumber> {
        if resident_pages.is_empty()
            || resident_pages.len() > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS
        {
            return None;
        }
        let resident_set: HashSet<PageNumber> = resident_pages.iter().copied().collect();
        let mut model = ArcEvictionModel::new(resident_pages.len());

        // Replay the recorded trace (resident pages only) to rebuild ARC's
        // recency (T1) / frequency (T2) split: pages touched 2+ times promote to
        // T2 and are protected; single-touch pages stay in the recency lane.
        for page_no in self.access_trace.iter() {
            if !resident_set.contains(&page_no) {
                continue;
            }
            let lookup = model.request(page_no);
            if !matches!(lookup, CacheLookup::Hit) {
                model.admit(page_no, lookup);
            }
        }

        // Ensure every current resident is represented, in deterministic order.
        let mut resident_order = resident_pages.to_vec();
        resident_order.sort_unstable_by_key(|page_no| page_no.get());
        for &page_no in &resident_order {
            if !model.contains_resident(page_no) {
                let lookup = model.request(page_no);
                if !matches!(lookup, CacheLookup::Hit) {
                    model.admit(page_no, lookup);
                }
            }
        }

        let victim = model.peek_victim()?;
        resident_set.contains(&victim).then_some(victim)
    }
}

/// S3-FIFO eviction whose small/main (hot-partition) split is tuned online by a
/// Thompson-sampling bandit (bd-5ftij). The bandit rewards the current ratio on
/// cache hits and penalises it on misses; at each resample boundary the S3-FIFO
/// small-queue size is retargeted to the winning ratio. This makes
/// [`ThompsonPartitioner`] a live consumer of the cache hit/miss signal.
#[derive(Debug, Clone)]
struct S3FifoAdaptiveTracker {
    inner: S3FifoEvictionTracker,
    thompson: ThompsonPartitioner,
}

impl S3FifoAdaptiveTracker {
    fn new(config: S3FifoConfig) -> Self {
        Self {
            inner: S3FifoEvictionTracker::new(config),
            thompson: ThompsonPartitioner::new(),
        }
    }

    /// Feed the bandit one cache outcome and, on a resample boundary, retarget
    /// the S3-FIFO small-queue size to the newly selected hot-partition ratio.
    fn observe_outcome(&mut self, hit: bool) {
        self.thompson.record_outcome(hit);
        if self.thompson.tick() {
            self.apply_current_ratio();
        }
    }

    fn apply_current_ratio(&mut self) {
        let capacity = self.inner.config.capacity().max(1);
        let ratio = self.thompson.current_hot_ratio();
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss
        )]
        let small = (ratio * capacity as f64).round() as usize;
        let small = small.clamp(1, capacity);
        self.inner.config = S3FifoConfig::with_limits(
            capacity,
            small,
            self.inner.config.ghost_capacity(),
            self.inner.config.max_reinsert(),
        );
    }

    fn record_access(&mut self, page_no: PageNumber) {
        self.inner.record_access(page_no);
        self.observe_outcome(true);
    }

    fn record_admit(&mut self, page_no: PageNumber) {
        self.inner.record_admit(page_no);
        self.observe_outcome(false);
    }

    fn forget(&mut self, page_no: PageNumber) {
        self.inner.forget(page_no);
    }

    fn clear_history(&mut self) {
        self.inner.clear_history();
    }

    fn choose_victim(&self, resident_pages: &[PageNumber]) -> Option<PageNumber> {
        self.inner.choose_victim(resident_pages)
    }

    fn queue_snapshot(&self, resident_pages: &[PageNumber]) -> Option<S3FifoQueueSnapshot> {
        self.inner.queue_snapshot(resident_pages)
    }

    fn queue_assignments(
        &self,
        resident_pages: &[PageNumber],
    ) -> std::collections::HashMap<PageNumber, PageCacheQueueKind> {
        self.inner.queue_assignments(resident_pages)
    }
}

#[derive(Debug, Clone, Default)]
enum PageCacheEvictionTracker {
    #[default]
    Arbitrary,
    S3Fifo(S3FifoEvictionTracker),
    Arc(ArcEvictionTracker),
    S3FifoAdaptive(S3FifoAdaptiveTracker),
}

impl PageCacheEvictionTracker {
    fn from_policy(policy: PageCacheEvictionPolicy) -> Self {
        match policy {
            PageCacheEvictionPolicy::Arbitrary => Self::Arbitrary,
            PageCacheEvictionPolicy::S3Fifo(config) => {
                Self::S3Fifo(S3FifoEvictionTracker::new(config))
            }
            PageCacheEvictionPolicy::Arc(config) => Self::Arc(ArcEvictionTracker::new(config)),
            PageCacheEvictionPolicy::S3FifoAdaptive(config) => {
                Self::S3FifoAdaptive(S3FifoAdaptiveTracker::new(config))
            }
        }
    }

    fn policy(&self) -> PageCacheEvictionPolicy {
        match self {
            Self::Arbitrary => PageCacheEvictionPolicy::Arbitrary,
            Self::S3Fifo(tracker) => PageCacheEvictionPolicy::S3Fifo(tracker.config),
            Self::Arc(tracker) => PageCacheEvictionPolicy::Arc(tracker.config),
            Self::S3FifoAdaptive(tracker) => {
                PageCacheEvictionPolicy::S3FifoAdaptive(tracker.inner.config)
            }
        }
    }

    fn set_policy(&mut self, policy: PageCacheEvictionPolicy) {
        *self = Self::from_policy(policy);
    }

    fn record_access(&mut self, page_no: PageNumber) {
        match self {
            Self::Arbitrary => {}
            Self::S3Fifo(tracker) => tracker.record_access(page_no),
            Self::Arc(tracker) => tracker.record_access(page_no),
            Self::S3FifoAdaptive(tracker) => tracker.record_access(page_no),
        }
    }

    fn record_admit(&mut self, page_no: PageNumber) {
        match self {
            Self::Arbitrary => {}
            Self::S3Fifo(tracker) => tracker.record_admit(page_no),
            Self::Arc(tracker) => tracker.record_admit(page_no),
            Self::S3FifoAdaptive(tracker) => tracker.record_admit(page_no),
        }
    }

    fn forget(&mut self, page_no: PageNumber) {
        match self {
            Self::Arbitrary => {}
            Self::S3Fifo(tracker) => tracker.forget(page_no),
            Self::Arc(tracker) => tracker.forget(page_no),
            Self::S3FifoAdaptive(tracker) => tracker.forget(page_no),
        }
    }

    fn clear_history(&mut self) {
        match self {
            Self::Arbitrary => {}
            Self::S3Fifo(tracker) => tracker.clear_history(),
            Self::Arc(tracker) => tracker.clear_history(),
            Self::S3FifoAdaptive(tracker) => tracker.clear_history(),
        }
    }

    fn choose_victim(&self, resident_pages: &[PageNumber]) -> Option<PageNumber> {
        match self {
            Self::Arbitrary => None,
            Self::S3Fifo(tracker) => tracker.choose_victim(resident_pages),
            Self::Arc(tracker) => tracker.choose_victim(resident_pages),
            Self::S3FifoAdaptive(tracker) => tracker.choose_victim(resident_pages),
        }
    }

    fn queue_snapshot(&self, resident_pages: &[PageNumber]) -> Option<S3FifoQueueSnapshot> {
        match self {
            Self::Arbitrary | Self::Arc(_) => None,
            Self::S3Fifo(tracker) => tracker.queue_snapshot(resident_pages),
            Self::S3FifoAdaptive(tracker) => tracker.queue_snapshot(resident_pages),
        }
    }

    fn queue_assignments(
        &self,
        resident_pages: &[PageNumber],
    ) -> std::collections::HashMap<PageNumber, PageCacheQueueKind> {
        match self {
            Self::Arbitrary | Self::Arc(_) => std::collections::HashMap::new(),
            Self::S3Fifo(tracker) => tracker.queue_assignments(resident_pages),
            Self::S3FifoAdaptive(tracker) => tracker.queue_assignments(resident_pages),
        }
    }
}

fn scale_nonzero_for_eviction_policy(
    value: usize,
    from_capacity: usize,
    to_capacity: usize,
) -> usize {
    if value == 0 || to_capacity == 0 {
        return 0;
    }
    let numerator = value.saturating_mul(to_capacity);
    numerator.saturating_add(from_capacity.saturating_sub(1)) / from_capacity.max(1)
}

fn choose_synthetic_miss_page(resident_pages: &HashSet<PageNumber>) -> Option<PageNumber> {
    let mut candidate = u32::MAX - 1;
    loop {
        let page_no = PageNumber::new(candidate)?;
        if !resident_pages.contains(&page_no) {
            return Some(page_no);
        }
        if candidate == 1 {
            return None;
        }
        candidate = candidate.saturating_sub(1);
    }
}

/// Simple page cache: `PageNumber → PageBuf`.
///
/// All buffers are drawn from a shared [`PageBufPool`].  On eviction the
/// backing allocation is returned to the pool for reuse, avoiding hot-path
/// heap allocations.
///
/// The cache does **not** implement an eviction policy — that is the
/// responsibility of the higher-level ARC cache (§6).  This type is the
/// low-level storage layer that proves the zero-copy invariant.
pub struct PageCache {
    pool: PageBufPool,
    pages: std::collections::HashMap<PageNumber, PageBuf, foldhash::fast::FixedState>,
    page_size: PageSize,
    hits: Cell<u64>,
    misses: Cell<u64>,
    admits: Cell<u64>,
    evictions: Cell<u64>,
    eviction_policy: RefCell<PageCacheEvictionTracker>,
}

impl PageCache {
    /// Create a new, empty `PageCache` configured for the given `page_size`.
    ///
    /// The buffer-pool ceiling is determined by
    /// [`resolve_page_buffer_max`] — i.e. the `FSQLITE_PAGE_BUFFER_MAX`
    /// environment variable if set, otherwise [`DEFAULT_PAGE_BUFFER_MAX`]
    /// (262 144 buffers ≈ 1 GiB at 4 KiB pages).
    pub fn new(page_size: PageSize) -> Self {
        Self::with_max_buffers(page_size, resolve_page_buffer_max(None))
    }

    /// Create a new, empty `PageCache` with an explicit buffer-pool ceiling.
    ///
    /// `max_buffers` is the maximum number of live page buffers (idle + in-use)
    /// the underlying [`PageBufPool`] will allow.  Once the bound is reached,
    /// further buffer acquisitions fail with [`FrankenError::OutOfMemory`].
    pub fn with_max_buffers(page_size: PageSize, max_buffers: usize) -> Self {
        Self::with_pool(PageBufPool::new(page_size, max_buffers), page_size)
    }

    /// Create a new `PageCache` using an existing `PageBufPool`.
    pub fn with_pool(pool: PageBufPool, page_size: PageSize) -> Self {
        Self {
            pool,
            pages: std::collections::HashMap::with_hasher(foldhash::fast::FixedState::default()),
            page_size,
            hits: Cell::new(0),
            misses: Cell::new(0),
            admits: Cell::new(0),
            evictions: Cell::new(0),
            eviction_policy: RefCell::new(PageCacheEvictionTracker::default()),
        }
    }

    /// Access the underlying page pool.
    pub fn pool(&self) -> &PageBufPool {
        &self.pool
    }

    /// Set the eviction policy used by [`Self::evict_any`].
    pub fn set_eviction_policy(&self, policy: PageCacheEvictionPolicy) {
        self.eviction_policy.borrow_mut().set_policy(policy);
    }

    /// Return the current eviction policy.
    #[must_use]
    pub fn eviction_policy(&self) -> PageCacheEvictionPolicy {
        self.eviction_policy.borrow().policy()
    }

    /// Number of pages currently in the cache.
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Retrieve a page from the cache, updating eviction metrics.
    pub fn get(&self, page_no: PageNumber) -> Option<&[u8]> {
        if let Some(page) = self.pages.get(&page_no) {
            self.hits.set(self.hits.get().saturating_add(1));
            self.eviction_policy.borrow_mut().record_access(page_no);
            Some(page.as_slice())
        } else {
            self.misses.set(self.misses.get().saturating_add(1));
            None
        }
    }

    /// Get a mutable reference to a cached page.
    ///
    /// Returns `None` if the page is not in the cache.  Callers can modify
    /// the page in place; the dirty-tracking flag is managed by the higher
    /// layer.
    #[inline]
    pub fn get_mut(&mut self, page_no: PageNumber) -> Option<&mut [u8]> {
        if self.pages.contains_key(&page_no) {
            self.hits.set(self.hits.get().saturating_add(1));
            self.eviction_policy.borrow_mut().record_access(page_no);
            self.pages.get_mut(&page_no).map(PageBuf::as_mut_slice)
        } else {
            self.misses.set(self.misses.get().saturating_add(1));
            None
        }
    }

    /// Returns `true` if the page is present in the cache.
    #[inline]
    #[must_use]
    pub fn contains(&self, page_no: PageNumber) -> bool {
        self.pages.contains_key(&page_no)
    }

    // --- Read / Write through VFS ---

    /// Read a page from a VFS file into the cache.
    ///
    /// If the page is already cached, this is a no-op and returns the
    /// existing reference.  Otherwise a buffer is acquired from the pool,
    /// the page is read directly into it via [`VfsFile::read`], and a
    /// reference to the cached data is returned.
    ///
    /// **Zero-copy guarantee:** the buffer passed to `VfsFile::read` is the
    /// same memory that the returned `&[u8]` points into.
    pub async fn read_page(
        &mut self,
        cx: &Cx,
        file: &impl VfsFile,
        page_no: PageNumber,
    ) -> Result<&[u8]> {
        if self.contains(page_no) {
            self.eviction_policy.borrow_mut().record_access(page_no);
        } else {
            let mut buf = self.pool.acquire()?;
            let offset = page_offset(page_no, self.page_size);
            let bytes_read = file.read(cx, buf.as_mut_slice(), offset).await?;
            if bytes_read < self.page_size.as_usize() {
                return Err(fsqlite_error::FrankenError::DatabaseCorrupt {
                    detail: format!(
                        "short read fetching page {page}: got {bytes_read} of {page_size}",
                        page = page_no.get(),
                        page_size = self.page_size.as_usize()
                    ),
                });
            }
            self.pages.insert(page_no, buf);
            self.admits.set(self.admits.get().saturating_add(1));
            self.eviction_policy.borrow_mut().record_admit(page_no);
        }
        // SAFETY (logical): we just ensured the key exists above.
        Ok(self.pages.get(&page_no).expect("just inserted").as_slice())
    }

    /// Write a cached page out to a VFS file.
    ///
    /// The page data is written directly from the pool-allocated buffer —
    /// no intermediate staging copy.
    ///
    /// Returns `Err` if the page is not in the cache.
    pub async fn write_page(
        &self,
        cx: &Cx,
        file: &impl VfsFile,
        page_no: PageNumber,
    ) -> Result<()> {
        let Some(buf) = self.pages.get(&page_no) else {
            self.misses.set(self.misses.get().saturating_add(1));
            return Err(fsqlite_error::FrankenError::internal(format!(
                "page {} not in cache",
                page_no
            )));
        };
        self.hits.set(self.hits.get().saturating_add(1));
        self.eviction_policy.borrow_mut().record_access(page_no);
        let offset = page_offset(page_no, self.page_size);
        file.write(cx, buf.as_slice(), offset).await?;
        Ok(())
    }

    /// Insert a fresh (zeroed) page into the cache.
    ///
    /// Returns a mutable reference so the caller can populate it.
    pub fn insert_fresh(&mut self, page_no: PageNumber) -> Result<&mut [u8]> {
        // Freshly acquired buffers from the pool may contain stale data.
        // Zero the buffer to match the "new page" semantics.
        let mut buf = self.pool.acquire()?;
        buf.as_mut_slice().fill(0);
        let admitted_new = !self.pages.contains_key(&page_no);
        if admitted_new {
            self.eviction_policy.borrow_mut().record_admit(page_no);
        } else {
            self.eviction_policy.borrow_mut().record_access(page_no);
        }

        let out = match self.pages.entry(page_no) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.insert(buf);
                entry.into_mut().as_mut_slice()
            }
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(buf).as_mut_slice(),
        };
        if admitted_new {
            self.admits.set(self.admits.get().saturating_add(1));
        }
        Ok(out)
    }

    /// Directly insert an existing `PageBuf` into the cache.
    pub fn insert_buffer(&mut self, page_no: PageNumber, buf: PageBuf) {
        let admitted_new = !self.pages.contains_key(&page_no);
        if admitted_new {
            self.eviction_policy.borrow_mut().record_admit(page_no);
        } else {
            self.eviction_policy.borrow_mut().record_access(page_no);
        }
        let admitted_new = match self.pages.entry(page_no) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.insert(buf);
                false
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(buf);
                true
            }
        };
        if admitted_new {
            self.admits.set(self.admits.get().saturating_add(1));
        }
    }

    // --- Eviction ---

    /// Evict a page from the cache, returning its buffer to the pool.
    ///
    /// Returns `true` if the page was present.
    pub fn evict(&mut self, page_no: PageNumber) -> bool {
        // Dropping the PageBuf returns it to the pool via Drop impl.
        let removed = self.pages.remove(&page_no).is_some();
        if removed {
            self.evictions.set(self.evictions.get().saturating_add(1));
            self.eviction_policy.borrow_mut().forget(page_no);
        }
        removed
    }

    /// Evict an arbitrary page from the cache to free up space.
    ///
    /// Returns `true` if a page was evicted, `false` if the cache was empty.
    pub fn evict_any(&mut self) -> bool {
        let policy = self.eviction_policy.borrow().policy();
        let key = match policy {
            PageCacheEvictionPolicy::S3Fifo(_)
            | PageCacheEvictionPolicy::Arc(_)
            | PageCacheEvictionPolicy::S3FifoAdaptive(_)
                if self.pages.len() <= S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS =>
            {
                let residents: Vec<PageNumber> = self.pages.keys().copied().collect();
                let preferred = {
                    let tracker = self.eviction_policy.borrow();
                    tracker.choose_victim(&residents)
                };
                preferred.or_else(|| residents.first().copied())
            }
            PageCacheEvictionPolicy::Arbitrary
            | PageCacheEvictionPolicy::S3Fifo(_)
            | PageCacheEvictionPolicy::Arc(_)
            | PageCacheEvictionPolicy::S3FifoAdaptive(_) => self.pages.keys().next().copied(),
        };
        if let Some(key) = key {
            self.pages.remove(&key);
            self.evictions.set(self.evictions.get().saturating_add(1));
            self.eviction_policy.borrow_mut().forget(key);
            true
        } else {
            false
        }
    }

    /// Evict all pages from the cache.
    pub fn clear(&mut self) {
        let removed = self.pages.len();
        let removed_u64 = u64::try_from(removed).unwrap_or(u64::MAX);
        self.evictions
            .set(self.evictions.get().saturating_add(removed_u64));
        self.pages.clear();
        self.eviction_policy.borrow_mut().clear_history();
    }

    /// Capture current cache metrics.
    #[must_use]
    pub fn metrics_snapshot(&self) -> PageCacheMetricsSnapshot {
        let cached_pages = self.pages.len();
        let queue_snapshot = {
            let tracker = self.eviction_policy.borrow();
            // bd-86ct9: S3FifoAdaptive also implements queue_snapshot (its inner
            // S3-FIFO tracker), so it must report real t1/t2/b1/p metrics rather
            // than the degenerate fallback.
            if matches!(
                &*tracker,
                PageCacheEvictionTracker::S3Fifo(_) | PageCacheEvictionTracker::S3FifoAdaptive(_)
            ) {
                let residents: Vec<PageNumber> = self.pages.keys().copied().collect();
                tracker.queue_snapshot(&residents)
            } else {
                None
            }
        };
        let (t1_size, t2_size, b1_size, p_target) = if let Some(snapshot) = queue_snapshot {
            (
                snapshot.small_len,
                snapshot.main_len,
                snapshot.ghost_len,
                snapshot.small_capacity,
            )
        } else {
            (cached_pages, 0, 0, cached_pages)
        };
        PageCacheMetricsSnapshot {
            hits: self.hits.get(),
            misses: self.misses.get(),
            admits: self.admits.get(),
            evictions: self.evictions.get(),
            cached_pages,
            pool_capacity: self.pool.capacity(),
            cache_page_budget: usize::MAX,
            // The legacy non-sharded cache still stores raw `PageBuf`s, so it
            // does not expose per-page dirty state yet.
            dirty_ratio_pct: 0,
            t1_size,
            t2_size,
            b1_size,
            b2_size: 0,
            p_target,
            mvcc_multi_version_pages: 0,
        }
    }

    /// Reset cache counters while preserving resident pages and configuration.
    pub fn reset_metrics(&mut self) {
        self.hits.set(0);
        self.misses.set(0);
        self.admits.set(0);
        self.evictions.set(0);
    }
}

impl std::fmt::Debug for PageCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageCache")
            .field("page_size", &self.page_size)
            .field("cached_pages", &self.pages.len())
            .field("pool", &self.pool)
            .field("hits", &self.hits)
            .field("misses", &self.misses)
            .field("admits", &self.admits)
            .field("evictions", &self.evictions)
            .field("metrics", &self.metrics_snapshot())
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// ShardedPageCache (bd-3wop3.2)
// ---------------------------------------------------------------------------

/// Default number of shards in [`ShardedPageCache`].
///
/// Must be a power of 2 for efficient masking. The default 128 shards provide
/// good scalability up to ~64 concurrent writers while keeping memory
/// overhead reasonable (~8KB for shard metadata on 64-byte cache lines).
///
/// Future: consider scaling with `std::thread::available_parallelism()` for
/// small embedded targets (fewer shards) or large servers (more shards).
pub const DEFAULT_PAGE_CACHE_SHARDS: usize = 128;
const MIN_PAGE_CACHE_SHARDS: usize = 2;
const MAX_PAGE_CACHE_SHARDS: usize = 1024;

/// Golden ratio constant for multiplicative hashing.
///
/// This is the 32-bit fractional part of the golden ratio (2^32 / φ).
/// Multiplicative hashing with this constant provides excellent distribution
/// even for sequential keys, which is critical for B-tree scan patterns.
const GOLDEN_RATIO_32: u32 = 2_654_435_769;

/// Initial capacity for the fast page array (bd-fzr07).
/// 1024 pages = 4MB at default 4KB page size, covers most small databases.
const FAST_ARRAY_INITIAL_CAPACITY: usize = 1024;

// ---------------------------------------------------------------------------
// FlatPageSlots constants (bd-eorms)
// ---------------------------------------------------------------------------

/// Sentinel for an empty slot. [`PageNumber`] is `NonZeroU32`, so `0` is safe.
const SLOT_EMPTY: u32 = 0;

/// Sentinel for a deleted (tombstone) slot. `u32::MAX` is never a realistic
/// page number (would require a 16 TiB database at 4 KiB pages).
const SLOT_TOMBSTONE: u32 = u32::MAX;

/// Maximum linear probes before declaring a lookup miss. Expected probe
/// length at 50–70% load is 1–3; 32 handles worst-case clustering.
const MAX_PROBE_LENGTH: usize = 32;

/// Minimum flat-table capacity (power of 2). Covers ~350 pages at 70%
/// load (≈ 1.4 MiB at 4 KiB pages), which is enough for tiny databases while
/// keeping connection-open allocation proportional to observed size.
const FLAT_SLOTS_MIN_CAPACITY: usize = 512;
/// Maximum eagerly allocated flat-table capacity.
///
/// The page-buffer pool ceiling is a lazy upper bound used to avoid spurious
/// OOMs on large databases; it is not the steady-state hot set. Keep the
/// lock-free front-cache bounded so connection open does not scale with the
/// configured maximum buffer count while overflow shards still absorb the cold
/// tail.
const FLAT_SLOTS_TARGET_CAPACITY: usize = 16_384;

fn round_flat_slot_capacity(requested: usize) -> usize {
    requested
        .max(1)
        .checked_next_power_of_two()
        .unwrap_or(FLAT_SLOTS_TARGET_CAPACITY)
        .clamp(FLAT_SLOTS_MIN_CAPACITY, FLAT_SLOTS_TARGET_CAPACITY)
}

fn flat_slot_capacity_for_pool(max_buffers: usize) -> usize {
    round_flat_slot_capacity(max_buffers.saturating_mul(2))
}

fn flat_slot_capacity_for_initial_pages(max_buffers: usize, initial_pages: u32) -> usize {
    let page_hint = usize::try_from(initial_pages).unwrap_or(usize::MAX).max(1);
    let hot_page_bound = page_hint.min(max_buffers.max(1));
    round_flat_slot_capacity(hot_page_bound.saturating_mul(2))
}

fn normalize_page_cache_shard_count(requested: usize) -> usize {
    requested
        .clamp(MIN_PAGE_CACHE_SHARDS, MAX_PAGE_CACHE_SHARDS)
        .checked_next_power_of_two()
        .unwrap_or(MAX_PAGE_CACHE_SHARDS)
        .clamp(MIN_PAGE_CACHE_SHARDS, MAX_PAGE_CACHE_SHARDS)
}

#[derive(Debug)]
enum CachedPageStorage {
    /// Compact clean cache image backed by a single `Arc<[u8]>` (`4,128 B` on
    /// glibc for a `4 KiB` page — zero alignment-padding over-allocation and
    /// zero duplicate `shared` snapshot, GH #525).
    Shared {
        bytes: Arc<[u8]>,
        permit: Option<PageBufSlotPermit>,
    },
    /// Mutable / dirty or externally-inserted `PageBuf` with lazy shared
    /// snapshot caching.
    Buffered {
        buf: PageBuf,
        shared: Option<Arc<[u8]>>,
    },
}

#[derive(Debug)]
struct CachedPageEntry {
    storage: CachedPageStorage,
    access_count: AtomicU64,
    dirty: AtomicBool,
    mutation_generation: AtomicU64,
}

struct PageWriteSnapshot {
    page: PageData,
    image_identity: Arc<[u8]>,
    mutation_generation: u64,
}

#[cfg(all(test, feature = "native"))]
fn dirty_writeback_join_error(
    page_no: PageNumber,
    error: asupersync::runtime::JoinError,
) -> FrankenError {
    match &error {
        asupersync::runtime::JoinError::Cancelled(_) => FrankenError::Abort,
        asupersync::runtime::JoinError::Panicked(_)
        | asupersync::runtime::JoinError::PolledAfterCompletion => FrankenError::internal(format!(
            "dirty page {page_no} writeback task failed: {error}"
        )),
    }
}

impl CachedPageEntry {
    #[inline]
    fn new(buf: PageBuf) -> Self {
        Self {
            storage: CachedPageStorage::Buffered { buf, shared: None },
            access_count: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
            mutation_generation: AtomicU64::new(0),
        }
    }

    #[inline]
    fn new_shared(bytes: Arc<[u8]>, permit: Option<PageBufSlotPermit>) -> Self {
        Self {
            storage: CachedPageStorage::Shared { bytes, permit },
            access_count: AtomicU64::new(0),
            dirty: AtomicBool::new(false),
            mutation_generation: AtomicU64::new(0),
        }
    }

    #[inline]
    fn new_dirty(buf: PageBuf) -> Self {
        Self {
            storage: CachedPageStorage::Buffered { buf, shared: None },
            access_count: AtomicU64::new(0),
            dirty: AtomicBool::new(true),
            mutation_generation: AtomicU64::new(1),
        }
    }

    #[inline]
    fn raw_slice(&self) -> &[u8] {
        match &self.storage {
            CachedPageStorage::Shared { bytes, .. } => bytes.as_ref(),
            CachedPageStorage::Buffered { buf, .. } => buf.as_slice(),
        }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        self.record_access();
        self.raw_slice()
    }

    fn promote_to_buffered(&mut self) -> &mut PageBuf {
        if matches!(self.storage, CachedPageStorage::Shared { .. }) {
            let prev = std::mem::replace(
                &mut self.storage,
                CachedPageStorage::Shared {
                    bytes: Arc::from([]),
                    permit: None,
                },
            );
            let buf = match prev {
                CachedPageStorage::Shared { bytes, permit } => match permit {
                    Some(permit) => permit.into_page_buf_with_bytes(&bytes),
                    None => {
                        let ps = PageSize::new(
                            u32::try_from(bytes.len()).expect("cached page size fits u32"),
                        )
                        .expect("cached page size must be valid");
                        let mut buf = PageBuf::new(ps);
                        buf.as_mut_slice().copy_from_slice(&bytes);
                        buf
                    }
                },
                CachedPageStorage::Buffered { .. } => unreachable!(),
            };
            self.storage = CachedPageStorage::Buffered { buf, shared: None };
        }
        match &mut self.storage {
            CachedPageStorage::Buffered { buf, .. } => buf,
            CachedPageStorage::Shared { .. } => unreachable!(),
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        self.record_access();
        self.mark_dirty();
        self.promote_to_buffered().as_mut_slice()
    }

    #[inline]
    fn shared_bytes(&mut self) -> Arc<[u8]> {
        self.record_access();
        match &mut self.storage {
            CachedPageStorage::Shared { bytes, .. } => Arc::clone(bytes),
            CachedPageStorage::Buffered { buf, shared } => {
                if let Some(existing) = shared.as_ref() {
                    Arc::clone(existing)
                } else {
                    let created = Arc::<[u8]>::from(buf.as_slice());
                    *shared = Some(Arc::clone(&created));
                    created
                }
            }
        }
    }

    #[inline]
    fn page_write_snapshot(&mut self) -> PageWriteSnapshot {
        let image_identity = self.shared_bytes();
        let page = PageData::from_shared(Arc::clone(&image_identity));
        PageWriteSnapshot {
            page,
            image_identity,
            mutation_generation: self.mutation_generation(),
        }
    }

    #[inline]
    fn prefetch_hint(&self) {
        prefetch_l1_read(self.raw_slice().as_ptr());
    }

    #[inline]
    fn returns_to_pool(&self, pool: &PageBufPool) -> bool {
        match &self.storage {
            CachedPageStorage::Shared { permit, .. } => {
                permit.as_ref().is_some_and(|p| p.returns_to_pool(pool))
            }
            CachedPageStorage::Buffered { buf, .. } => buf.returns_to_pool(pool),
        }
    }

    fn into_page_buf(self) -> PageBuf {
        match self.storage {
            CachedPageStorage::Buffered { buf, .. } => buf,
            CachedPageStorage::Shared { bytes, permit } => match permit {
                Some(permit) => permit.into_page_buf_with_bytes(&bytes),
                None => {
                    let ps = PageSize::new(
                        u32::try_from(bytes.len()).expect("cached page size fits u32"),
                    )
                    .expect("cached page size must be valid");
                    let mut buf = PageBuf::new(ps);
                    buf.as_mut_slice().copy_from_slice(&bytes);
                    buf
                }
            },
        }
    }

    #[inline]
    fn record_access(&self) {
        self.access_count.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    fn access_count(&self) -> u64 {
        self.access_count.load(Ordering::Relaxed)
    }

    #[inline]
    fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Relaxed)
    }

    #[inline]
    fn mark_dirty(&mut self) {
        // Every mutation retires the identity held by an in-flight writeback.
        // Generation comparison alone is insufficient because replacing a
        // page installs a fresh entry whose generation starts at the same
        // value as the old entry (an ABA collision).
        if let CachedPageStorage::Buffered { shared, .. } = &mut self.storage {
            *shared = None;
        }
        self.mutation_generation.fetch_add(1, Ordering::AcqRel);
        self.dirty.store(true, Ordering::Relaxed);
    }

    #[inline]
    fn mark_clean(&self) {
        self.dirty.store(false, Ordering::Relaxed);
    }

    #[inline]
    fn mutation_generation(&self) -> u64 {
        self.mutation_generation.load(Ordering::Acquire)
    }

    #[inline]
    fn matches_write_snapshot(&self, snapshot: &PageWriteSnapshot) -> bool {
        if self.mutation_generation() != snapshot.mutation_generation {
            return false;
        }
        match &self.storage {
            CachedPageStorage::Shared { bytes, .. } => Arc::ptr_eq(bytes, &snapshot.image_identity),
            CachedPageStorage::Buffered { shared, .. } => shared
                .as_ref()
                .is_some_and(|identity| Arc::ptr_eq(identity, &snapshot.image_identity)),
        }
    }

    #[inline]
    fn shared_ref_count(&self) -> u32 {
        match &self.storage {
            CachedPageStorage::Shared { bytes, .. } => {
                u32::try_from(Arc::strong_count(bytes).saturating_sub(1)).unwrap_or(u32::MAX)
            }
            CachedPageStorage::Buffered { shared, .. } => shared.as_ref().map_or(0, |shared| {
                u32::try_from(Arc::strong_count(shared).saturating_sub(1)).unwrap_or(u32::MAX)
            }),
        }
    }
}

fn snapshot_cached_page(page_no: PageNumber, entry: &CachedPageEntry) -> PageCachePageSnapshot {
    PageCachePageSnapshot {
        page_no,
        version_txn_id: None,
        queue: None,
        dirty: entry.is_dirty(),
        ref_count: entry.shared_ref_count(),
        access_count: entry.access_count(),
    }
}

// ---------------------------------------------------------------------------
// FastPageArray (bd-fzr07)
// ---------------------------------------------------------------------------

/// Slots per lazily allocated block of [`FastPageSlots`]. One
/// `touched_slot_bits` word covers exactly one block.
const FAST_ARRAY_BLOCK_SLOTS: usize = 64;

/// Leading slots [`FastPageSlots`] keeps inline, as the flat vector kept every
/// slot.
///
/// A database of at most this many pages (64 MiB of 4 KiB pages) never leaves
/// the inline head, so its index costs and performs as it did before the
/// block table; only slots past the head are block-allocated. Fully grown, the
/// head is 1.4 MB.
const FAST_ARRAY_HEAD_SLOTS: usize = 16 * 1024;

const _: () = assert!(FAST_ARRAY_HEAD_SLOTS.is_multiple_of(FAST_ARRAY_BLOCK_SLOTS));

/// Emptied blocks kept for reuse rather than returned to the allocator.
///
/// A transaction-scoped `clear` followed by re-admission of the same pages
/// past the inline head recycles their blocks instead of freeing and
/// reallocating them every transaction; the cap bounds what an eviction-heavy
/// scan over a large file can leave allocated.
const FAST_ARRAY_SPARE_BLOCKS: usize = 64;

/// One allocated run of [`FAST_ARRAY_BLOCK_SLOTS`] consecutive slots.
struct FastPageBlock {
    /// Bit `i` is set iff `slots[i]` holds an entry.
    occupied: u64,
    slots: [Option<CachedPageEntry>; FAST_ARRAY_BLOCK_SLOTS],
}

impl FastPageBlock {
    fn empty() -> Box<Self> {
        Box::new(Self {
            occupied: 0,
            slots: [const { None }; FAST_ARRAY_BLOCK_SLOTS],
        })
    }
}

/// `(pgno - 1)`-indexed slot table behind [`FastPageArray`].
///
/// Observably this is a `Vec<Option<CachedPageEntry>>` whose length
/// [`Self::len`] grows exactly as that vector's did. The first
/// [`FAST_ARRAY_HEAD_SLOTS`] slots are stored inline like that vector's; past
/// them, a block of [`FAST_ARRAY_BLOCK_SLOTS`] slots is allocated only while
/// one of its slots holds a page. The flat vector stored every slot inline
/// (88 bytes each) and wrote all of them on growth, so the first read of page
/// N of a large file made N * 88 bytes resident however few pages were
/// cached: 4.75 GB per read-only connection on a 54M-page (221 GB) database.
/// Here an empty block costs one null directory pointer, 8 bytes per 64 slots.
struct FastPageSlots {
    /// Logical slot count (the flat vector's `len()`).
    len: usize,
    /// Slots `0 .. min(len, FAST_ARRAY_HEAD_SLOTS)`, inline.
    head: Vec<Option<CachedPageEntry>>,
    /// Block `b` holds slots `HEAD + b * 64 .. HEAD + (b + 1) * 64`, where
    /// `HEAD` is [`FAST_ARRAY_HEAD_SLOTS`]; `None` while all are empty.
    blocks: Vec<Option<Box<FastPageBlock>>>,
    /// Empty blocks awaiting reuse, at most [`FAST_ARRAY_SPARE_BLOCKS`].
    spare: Vec<Box<FastPageBlock>>,
}

impl FastPageSlots {
    const fn new() -> Self {
        Self {
            len: 0,
            head: Vec::new(),
            blocks: Vec::new(),
            spare: Vec::new(),
        }
    }

    #[inline]
    const fn len(&self) -> usize {
        self.len
    }

    #[inline]
    const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// `(block, slot)` of the post-head slot `idx`; `None` inside the head.
    #[inline]
    fn split(idx: usize) -> Option<(usize, usize)> {
        let rel = idx.checked_sub(FAST_ARRAY_HEAD_SLOTS)?;
        Some((rel / FAST_ARRAY_BLOCK_SLOTS, rel % FAST_ARRAY_BLOCK_SLOTS))
    }

    /// Extend the logical length to `new_len` empty slots.
    fn grow_to(&mut self, new_len: usize) {
        debug_assert!(new_len >= self.len);
        self.len = new_len;
        self.head
            .resize_with(new_len.min(FAST_ARRAY_HEAD_SLOTS), || None);
        self.blocks.resize_with(
            new_len
                .saturating_sub(FAST_ARRAY_HEAD_SLOTS)
                .div_ceil(FAST_ARRAY_BLOCK_SLOTS),
            || None,
        );
    }

    #[inline]
    fn get(&self, idx: usize) -> Option<&CachedPageEntry> {
        if let Some(slot) = self.head.get(idx) {
            return slot.as_ref();
        }
        let (block, slot) = Self::split(idx)?;
        self.blocks.get(block)?.as_deref()?.slots[slot].as_ref()
    }

    /// Software-prefetch the slot at `idx` (when it is inline or its block is
    /// allocated) and the page bytes of any entry it holds.
    fn prefetch_hint(&self, idx: usize) {
        let slot = if let Some(slot) = self.head.get(idx) {
            slot
        } else {
            let Some((block, slot)) = Self::split(idx) else {
                return;
            };
            let Some(Some(block)) = self.blocks.get(block) else {
                return;
            };
            &block.slots[slot]
        };
        prefetch_l1_read(std::ptr::from_ref(slot));
        if let Some(entry) = slot.as_ref() {
            entry.prefetch_hint();
        }
    }

    #[inline]
    fn get_mut(&mut self, idx: usize) -> Option<&mut CachedPageEntry> {
        if let Some(slot) = self.head.get_mut(idx) {
            return slot.as_mut();
        }
        let (block, slot) = Self::split(idx)?;
        self.blocks.get_mut(block)?.as_deref_mut()?.slots[slot].as_mut()
    }

    /// Store `entry` at `idx` (which must be below [`Self::len`]), dropping
    /// any entry it replaces. Returns whether the slot was empty.
    #[inline]
    fn put(&mut self, idx: usize, entry: CachedPageEntry) -> bool {
        debug_assert!(idx < self.len);
        if let Some(slot) = self.head.get_mut(idx) {
            let was_empty = slot.is_none();
            *slot = Some(entry);
            return was_empty;
        }
        let (block, slot) =
            Self::split(idx).expect("a slot past the inline head has a block position");
        let spare = &mut self.spare;
        let block = self.blocks[block]
            .get_or_insert_with(|| spare.pop().unwrap_or_else(FastPageBlock::empty));
        let bit = 1_u64 << slot;
        let was_empty = block.occupied & bit == 0;
        block.occupied |= bit;
        block.slots[slot] = Some(entry);
        was_empty
    }

    /// Remove and return the entry at `idx`, recycling its block once the
    /// block is empty.
    #[inline]
    fn take(&mut self, idx: usize) -> Option<CachedPageEntry> {
        if let Some(slot) = self.head.get_mut(idx) {
            return slot.take();
        }
        let (block_idx, slot) = Self::split(idx)?;
        let block_ref = self.blocks.get_mut(block_idx)?;
        let block = block_ref.as_deref_mut()?;
        let entry = block.slots[slot].take()?;
        block.occupied &= !(1_u64 << slot);
        if block.occupied == 0
            && let Some(block) = block_ref.take()
            && self.spare.len() < FAST_ARRAY_SPARE_BLOCKS
        {
            self.spare.push(block);
        }
        Some(entry)
    }

    /// Occupied slot indices at or after `start`, ascending.
    fn occupied_from(&self, start: usize) -> impl Iterator<Item = usize> + '_ {
        let head = self
            .head
            .iter()
            .enumerate()
            .skip(start)
            .filter(|(_, slot)| slot.is_some())
            .map(|(idx, _)| idx);
        let (first_block, first_slot) = Self::split(start).unwrap_or((0, 0));
        let blocks =
            self.blocks
                .iter()
                .enumerate()
                .skip(first_block)
                .flat_map(move |(block_idx, block)| {
                    let mut bits = block.as_deref().map_or(0, |block| block.occupied);
                    if block_idx == first_block {
                        bits &= u64::MAX << first_slot;
                    }
                    let base = FAST_ARRAY_HEAD_SLOTS + block_idx * FAST_ARRAY_BLOCK_SLOTS;
                    std::iter::from_fn(move || {
                        if bits == 0 {
                            return None;
                        }
                        let slot = bits.trailing_zeros() as usize;
                        bits &= bits - 1;
                        Some(base + slot)
                    })
                });
        head.chain(blocks)
    }

    /// Occupied slots with their entries, ascending by index.
    fn entries(&self) -> impl Iterator<Item = (usize, &CachedPageEntry)> + '_ {
        self.occupied_from(0)
            .filter_map(|idx| Some((idx, self.get(idx)?)))
    }

    /// Allocated blocks (holding at least one entry) and spare blocks.
    #[cfg(any(test, feature = "bench-internals"))]
    fn block_counts(&self) -> (usize, usize) {
        (self.blocks.iter().flatten().count(), self.spare.len())
    }

    /// Bytes held by the inline head, the directory and every allocated or
    /// spare block.
    #[cfg(any(test, feature = "bench-internals"))]
    fn index_bytes(&self) -> usize {
        let (allocated, spare) = self.block_counts();
        self.head.capacity() * std::mem::size_of::<Option<CachedPageEntry>>()
            + self.blocks.capacity() * std::mem::size_of::<Option<Box<FastPageBlock>>>()
            + self.spare.capacity() * std::mem::size_of::<Box<FastPageBlock>>()
            + (allocated + spare) * std::mem::size_of::<FastPageBlock>()
    }
}

/// Flat page array for single-connection :memory: mode (bd-fzr07).
///
/// For single-connection workloads, this provides O(1) page access via direct
/// slot indexing, avoiding the hash computation and shard selection overhead
/// of [`ShardedPageCache`]. Pages are indexed by `(pgno - 1)` since SQLite
/// page numbers are 1-based.
///
/// # Performance
///
/// - **Read latency**: ~5-10ns (Vec index + bounds check) vs 50-150ns (sharded)
/// - **Memory**: 88 bytes per slot for the first 16Ki slots; past them, the
///   resident pages' 64-slot blocks plus 16 bytes per 64 slots of index range
///   ([`FastPageSlots`])
/// - **Best for**: Sequential B-tree scans, single-writer :memory: workloads
struct FastPageArray {
    /// Pages indexed by `(pgno - 1)`. An empty slot = page not cached.
    pages: FastPageSlots,
    /// Packed record of slots touched since the last clear.
    ///
    /// A removed page deliberately leaves its bit set. Re-inserting the same
    /// page therefore cannot duplicate work in `touched_words`, while `clear`
    /// can visit only slots that might still be resident instead of scanning
    /// the full sparse `pages` allocation.
    touched_slot_bits: Vec<u64>,
    /// Indices of non-zero words in `touched_slot_bits`.
    touched_words: Vec<usize>,
    /// Number of non-None entries (tracked for O(1) len()).
    count: usize,
    /// Round-robin cursor for arbitrary eviction scans.
    next_eviction_scan_start: usize,
    /// Local hit counter.
    hits: u64,
    /// Local miss counter.
    misses: u64,
    /// Local admit counter.
    admits: u64,
    /// Local eviction counter.
    evictions: u64,
}

impl FastPageArray {
    /// Create a new, empty fast page array.
    fn new() -> Self {
        Self {
            pages: FastPageSlots::new(),
            touched_slot_bits: Vec::new(),
            touched_words: Vec::new(),
            count: 0,
            next_eviction_scan_start: 0,
            hits: 0,
            misses: 0,
            admits: 0,
            evictions: 0,
        }
    }

    /// Convert page number to array index.
    #[inline]
    fn pgno_to_idx(page_no: PageNumber) -> usize {
        (page_no.get() - 1) as usize
    }

    /// Ensure the array can hold the given page number.
    #[inline]
    fn ensure_capacity(&mut self, page_no: PageNumber) {
        let idx = Self::pgno_to_idx(page_no);
        if idx >= self.pages.len() {
            // Grow to at least idx + 1, but prefer doubling for amortized O(1)
            let new_len = (idx + 1)
                .max(self.pages.len() * 2)
                .max(FAST_ARRAY_INITIAL_CAPACITY);
            self.pages.grow_to(new_len);
            self.touched_slot_bits.resize(new_len.div_ceil(64), 0);
        }
    }

    #[inline]
    fn note_touched_slot(&mut self, idx: usize) {
        let word_idx = idx / 64;
        let bit = 1_u64 << (idx % 64);
        let word = &mut self.touched_slot_bits[word_idx];
        if *word == 0 {
            self.touched_words.push(word_idx);
        }
        *word |= bit;
    }

    /// Get a page from the array.
    #[inline]
    fn get(&mut self, page_no: PageNumber) -> Option<&[u8]> {
        let idx = Self::pgno_to_idx(page_no);
        if let Some(entry) = self.pages.get(idx) {
            self.hits = self.hits.saturating_add(1);
            Some(entry.as_slice())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    #[inline]
    fn get_shared_bytes(&mut self, page_no: PageNumber) -> Option<Arc<[u8]>> {
        let idx = Self::pgno_to_idx(page_no);
        if let Some(entry) = self.pages.get_mut(idx) {
            self.hits = self.hits.saturating_add(1);
            Some(entry.shared_bytes())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    /// Get a mutable reference to a page.
    #[inline]
    fn get_mut(&mut self, page_no: PageNumber) -> Option<&mut [u8]> {
        let idx = Self::pgno_to_idx(page_no);
        if let Some(entry) = self.pages.get_mut(idx) {
            self.hits = self.hits.saturating_add(1);
            Some(entry.as_mut_slice())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    /// Check if a page is present.
    #[inline]
    fn contains(&self, page_no: PageNumber) -> bool {
        let idx = Self::pgno_to_idx(page_no);
        self.pages.get(idx).is_some()
    }

    /// Insert a page buffer.
    fn insert(&mut self, page_no: PageNumber, buf: PageBuf) -> bool {
        self.insert_entry(page_no, CachedPageEntry::new(buf))
    }

    /// Insert a pre-constructed cache entry.
    fn insert_entry(&mut self, page_no: PageNumber, entry: CachedPageEntry) -> bool {
        self.ensure_capacity(page_no);
        let idx = Self::pgno_to_idx(page_no);
        let is_new = self.pages.put(idx, entry);
        if is_new {
            self.note_touched_slot(idx);
            if self.count == 0 {
                self.next_eviction_scan_start = idx;
            }
            self.count += 1;
            self.admits = self.admits.saturating_add(1);
        }
        is_new
    }

    /// Remove a page.
    fn remove(&mut self, page_no: PageNumber) -> bool {
        self.take(page_no).is_some()
    }

    /// Remove and return a page entry.
    fn take(&mut self, page_no: PageNumber) -> Option<CachedPageEntry> {
        let idx = Self::pgno_to_idx(page_no);
        if let Some(entry) = self.pages.take(idx) {
            self.count = self.count.saturating_sub(1);
            if self.count == 0 {
                self.next_eviction_scan_start = 0;
            }
            self.evictions = self.evictions.saturating_add(1);
            return Some(entry);
        }
        None
    }

    /// Remove an arbitrary page (for eviction).
    fn remove_any(&mut self) -> Option<PageNumber> {
        if self.count == 0 || self.pages.is_empty() {
            self.next_eviction_scan_start = 0;
            return None;
        }

        let len = self.pages.len();
        let start = self.next_eviction_scan_start.min(len);
        // The first resident slot of `start..len`, else of `0..start`.
        let victim = self
            .pages
            .occupied_from(start)
            .take_while(|&idx| idx < len)
            .chain(self.pages.occupied_from(0).take_while(|&idx| idx < start))
            .next();
        let Some(idx) = victim else {
            self.next_eviction_scan_start = 0;
            return None;
        };
        let _ = self.pages.take(idx);
        self.count = self.count.saturating_sub(1);
        self.next_eviction_scan_start = if self.count == 0 || idx + 1 >= len {
            0
        } else {
            idx + 1
        };
        self.evictions = self.evictions.saturating_add(1);
        // Convert idx back to page number (1-based).
        // idx is bounded by pages.len() which fits in usize, and we only
        // store pages with valid PageNumber so idx+1 fits in u32.
        #[allow(clippy::cast_possible_truncation)]
        let raw_page_no = (idx + 1) as u32;
        PageNumber::new(raw_page_no)
    }

    /// Remove and return the next clean buffer owned by `pool`.
    ///
    /// The cursor advances past every successful victim so a saturated
    /// sequential scan does not repeatedly walk the sparse-array prefix.
    fn take_any_clean_entry_from_pool(
        &mut self,
        pool: &PageBufPool,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        if self.count == 0 || self.pages.is_empty() {
            self.next_eviction_scan_start = 0;
            return None;
        }

        let len = self.pages.len();
        let start = self.next_eviction_scan_start.min(len);
        // Resident slots of `start..len`, then of `0..start`.
        let pages = &self.pages;
        let (idx, page_no) = pages
            .occupied_from(start)
            .take_while(|&idx| idx < len)
            .chain(pages.occupied_from(0).take_while(|&idx| idx < start))
            .find_map(|idx| {
                let entry = pages.get(idx)?;
                if entry.is_dirty() || !entry.returns_to_pool(pool) {
                    return None;
                }
                let raw = u32::try_from(idx + 1).expect("resident fast-array index fits u32");
                let page_no = PageNumber::new(raw).expect("valid resident page number");
                eligible(page_no).then_some((idx, page_no))
            })?;

        let entry = self
            .pages
            .take(idx)
            .expect("reclaimable fast-array entry must still be present");
        self.count = self.count.saturating_sub(1);
        self.next_eviction_scan_start = if self.count == 0 || idx + 1 >= len {
            0
        } else {
            idx + 1
        };
        self.evictions = self.evictions.saturating_add(1);
        Some((page_no, entry))
    }

    #[cfg(test)]
    fn take_any_clean_from_pool(
        &mut self,
        pool: &PageBufPool,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, PageBuf)> {
        self.take_any_clean_entry_from_pool(pool, eligible)
            .map(|(page_no, entry)| (page_no, entry.into_page_buf()))
    }

    /// Clear all pages.
    fn clear(&mut self) -> usize {
        let removed = self.count;
        self.count = 0;
        self.next_eviction_scan_start = 0;
        for active_idx in 0..self.touched_words.len() {
            let word_idx = self.touched_words[active_idx];
            let mut word = std::mem::take(&mut self.touched_slot_bits[word_idx]);
            while word != 0 {
                let bit_idx = word.trailing_zeros() as usize;
                let slot_idx = word_idx * 64 + bit_idx;
                let _ = self.pages.take(slot_idx);
                word &= word - 1;
            }
        }
        self.touched_words.clear();
        self.evictions = self.evictions.saturating_add(removed as u64);
        removed
    }

    /// Drop all resident pages and release oversized sparse indexing storage.
    fn cold_reset(&mut self) -> usize {
        let removed = self.count;
        self.count = 0;
        self.next_eviction_scan_start = 0;
        self.pages = FastPageSlots::new();
        self.touched_slot_bits = Vec::new();
        self.touched_words = Vec::new();
        self.evictions = self.evictions.saturating_add(removed as u64);
        removed
    }

    /// Number of cached pages (O(1)).
    #[inline]
    fn len(&self) -> usize {
        self.count
    }

    fn resident_pages(&self) -> Vec<PageNumber> {
        self.pages
            .occupied_from(0)
            .filter_map(|idx| {
                let pgno = u32::try_from(idx.saturating_add(1)).ok()?;
                PageNumber::new(pgno)
            })
            .collect()
    }

    /// Reset metrics counters.
    fn reset_metrics(&mut self) {
        self.hits = 0;
        self.misses = 0;
        self.admits = 0;
        self.evictions = 0;
    }

    /// Best-effort software prefetch for an imminent page lookup.
    fn prefetch_page_hint(&self, page_no: PageNumber) {
        self.pages.prefetch_hint(Self::pgno_to_idx(page_no));
    }
}

/// Equivalence oracle and same-invocation A/B for [`FastPageSlots`].
///
/// [`LegacyFlatFastPageArray`] is the fast array as it was before the sparse
/// slot table: a flat `Vec<Option<CachedPageEntry>>`, its methods copied
/// verbatim (only those the oracle and bench call). Both arms sit behind
/// [`FastPageArrayArm`] so a test or bench drives them through identical
/// operation sequences.
#[cfg(any(test, feature = "bench-internals"))]
#[doc(hidden)]
pub mod fast_page_array_ab {
    use fsqlite_types::PageNumber;

    use super::{CachedPageEntry, FAST_ARRAY_INITIAL_CAPACITY, FastPageArray};
    use crate::page_buf::{PageBuf, PageBufPool};

    /// One fast-array implementation, as the oracle and the bench drive it.
    pub trait FastPageArrayArm {
        fn new_empty() -> Self;
        fn insert(&mut self, page_no: PageNumber, buf: PageBuf) -> bool;
        /// `get`, returning the page's first byte.
        fn read_first_byte(&mut self, page_no: PageNumber) -> Option<u8>;
        /// `get_mut` (which marks the page dirty), then overwrite its first byte.
        fn write_first_byte(&mut self, page_no: PageNumber, byte: u8) -> bool;
        fn contains(&self, page_no: PageNumber) -> bool;
        fn remove(&mut self, page_no: PageNumber) -> bool;
        fn remove_any(&mut self) -> Option<PageNumber>;
        fn take_any_clean_from_pool(&mut self, pool: &PageBufPool)
        -> Option<(PageNumber, PageBuf)>;
        fn clear(&mut self) -> usize;
        fn cold_reset(&mut self) -> usize;
        fn resident_count(&self) -> usize;
        /// Logical slot count: the flat vector's `len()`.
        fn index_len(&self) -> usize;
        fn eviction_cursor(&self) -> usize;
        fn resident_pages(&self) -> Vec<PageNumber>;
        /// `(hits, misses, admits, evictions)`.
        fn metrics(&self) -> (u64, u64, u64, u64);
        /// Bytes held by the slot index itself (page buffers excluded).
        fn index_bytes(&self) -> usize;
    }

    /// The production fast array (sparse slot table).
    pub struct Sparse(FastPageArray);

    impl Sparse {
        /// `(allocated, spare)` slot blocks.
        #[must_use]
        pub fn block_counts(&self) -> (usize, usize) {
            self.0.pages.block_counts()
        }
    }

    impl FastPageArrayArm for Sparse {
        fn new_empty() -> Self {
            Self(FastPageArray::new())
        }

        fn insert(&mut self, page_no: PageNumber, buf: PageBuf) -> bool {
            self.0.insert(page_no, buf)
        }

        fn read_first_byte(&mut self, page_no: PageNumber) -> Option<u8> {
            self.0.get(page_no).map(|bytes| bytes[0])
        }

        fn write_first_byte(&mut self, page_no: PageNumber, byte: u8) -> bool {
            let Some(bytes) = self.0.get_mut(page_no) else {
                return false;
            };
            bytes[0] = byte;
            true
        }

        fn contains(&self, page_no: PageNumber) -> bool {
            self.0.contains(page_no)
        }

        fn remove(&mut self, page_no: PageNumber) -> bool {
            self.0.remove(page_no)
        }

        fn remove_any(&mut self) -> Option<PageNumber> {
            self.0.remove_any()
        }

        fn take_any_clean_from_pool(
            &mut self,
            pool: &PageBufPool,
        ) -> Option<(PageNumber, PageBuf)> {
            self.0.take_any_clean_from_pool(pool, |_| true)
        }

        fn clear(&mut self) -> usize {
            self.0.clear()
        }

        fn cold_reset(&mut self) -> usize {
            self.0.cold_reset()
        }

        fn resident_count(&self) -> usize {
            self.0.len()
        }

        fn index_len(&self) -> usize {
            self.0.pages.len()
        }

        fn eviction_cursor(&self) -> usize {
            self.0.next_eviction_scan_start
        }

        fn resident_pages(&self) -> Vec<PageNumber> {
            self.0.resident_pages()
        }

        fn metrics(&self) -> (u64, u64, u64, u64) {
            (self.0.hits, self.0.misses, self.0.admits, self.0.evictions)
        }

        fn index_bytes(&self) -> usize {
            self.0.pages.index_bytes()
                + self.0.touched_slot_bits.capacity() * std::mem::size_of::<u64>()
                + self.0.touched_words.capacity() * std::mem::size_of::<usize>()
        }
    }

    /// The fast array before the sparse slot table (verbatim, flat storage).
    pub struct LegacyFlatFastPageArray {
        pages: Vec<Option<CachedPageEntry>>,
        touched_slot_bits: Vec<u64>,
        touched_words: Vec<usize>,
        count: usize,
        next_eviction_scan_start: usize,
        hits: u64,
        misses: u64,
        admits: u64,
        evictions: u64,
    }

    impl LegacyFlatFastPageArray {
        fn new() -> Self {
            Self {
                pages: Vec::with_capacity(FAST_ARRAY_INITIAL_CAPACITY),
                touched_slot_bits: Vec::new(),
                touched_words: Vec::new(),
                count: 0,
                next_eviction_scan_start: 0,
                hits: 0,
                misses: 0,
                admits: 0,
                evictions: 0,
            }
        }

        fn ensure_capacity(&mut self, page_no: PageNumber) {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if idx >= self.pages.len() {
                // Grow to at least idx + 1, but prefer doubling for amortized O(1)
                let new_len = (idx + 1)
                    .max(self.pages.len() * 2)
                    .max(FAST_ARRAY_INITIAL_CAPACITY);
                self.pages.resize_with(new_len, || None);
                self.touched_slot_bits.resize(new_len.div_ceil(64), 0);
            }
        }

        fn note_touched_slot(&mut self, idx: usize) {
            let word_idx = idx / 64;
            let bit = 1_u64 << (idx % 64);
            let word = &mut self.touched_slot_bits[word_idx];
            if *word == 0 {
                self.touched_words.push(word_idx);
            }
            *word |= bit;
        }

        fn get(&mut self, page_no: PageNumber) -> Option<&[u8]> {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if let Some(Some(entry)) = self.pages.get(idx) {
                self.hits = self.hits.saturating_add(1);
                Some(entry.as_slice())
            } else {
                self.misses = self.misses.saturating_add(1);
                None
            }
        }

        fn get_mut(&mut self, page_no: PageNumber) -> Option<&mut [u8]> {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if let Some(Some(entry)) = self.pages.get_mut(idx) {
                self.hits = self.hits.saturating_add(1);
                Some(entry.as_mut_slice())
            } else {
                self.misses = self.misses.saturating_add(1);
                None
            }
        }

        fn contains(&self, page_no: PageNumber) -> bool {
            let idx = FastPageArray::pgno_to_idx(page_no);
            self.pages.get(idx).is_some_and(Option::is_some)
        }

        fn insert(&mut self, page_no: PageNumber, buf: PageBuf) -> bool {
            self.ensure_capacity(page_no);
            let idx = FastPageArray::pgno_to_idx(page_no);
            let is_new = self.pages[idx].is_none();
            self.pages[idx] = Some(CachedPageEntry::new(buf));
            if is_new {
                self.note_touched_slot(idx);
                if self.count == 0 {
                    self.next_eviction_scan_start = idx;
                }
                self.count += 1;
                self.admits = self.admits.saturating_add(1);
            }
            is_new
        }

        fn take(&mut self, page_no: PageNumber) -> Option<CachedPageEntry> {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if let Some(slot) = self.pages.get_mut(idx)
                && let Some(entry) = slot.take()
            {
                self.count = self.count.saturating_sub(1);
                if self.count == 0 {
                    self.next_eviction_scan_start = 0;
                }
                self.evictions = self.evictions.saturating_add(1);
                return Some(entry);
            }
            None
        }

        fn remove_any(&mut self) -> Option<PageNumber> {
            if self.count == 0 || self.pages.is_empty() {
                self.next_eviction_scan_start = 0;
                return None;
            }

            let len = self.pages.len();
            let start = self.next_eviction_scan_start.min(len);
            for idx in start..len {
                if self.pages[idx].take().is_some() {
                    self.count = self.count.saturating_sub(1);
                    self.next_eviction_scan_start = if self.count == 0 || idx + 1 >= len {
                        0
                    } else {
                        idx + 1
                    };
                    self.evictions = self.evictions.saturating_add(1);
                    return PageNumber::new((idx + 1) as u32);
                }
            }
            for idx in 0..start {
                if self.pages[idx].take().is_some() {
                    self.count = self.count.saturating_sub(1);
                    self.next_eviction_scan_start = if self.count == 0 || idx + 1 >= len {
                        0
                    } else {
                        idx + 1
                    };
                    self.evictions = self.evictions.saturating_add(1);
                    return PageNumber::new((idx + 1) as u32);
                }
            }

            self.next_eviction_scan_start = 0;
            None
        }

        fn take_any_clean_from_pool(
            &mut self,
            pool: &PageBufPool,
        ) -> Option<(PageNumber, PageBuf)> {
            if self.count == 0 || self.pages.is_empty() {
                self.next_eviction_scan_start = 0;
                return None;
            }

            let len = self.pages.len();
            let start = self.next_eviction_scan_start.min(len);
            for idx in (start..len).chain(0..start) {
                let reclaimable = self.pages[idx]
                    .as_ref()
                    .is_some_and(|entry| !entry.is_dirty() && entry.returns_to_pool(pool));
                if !reclaimable {
                    continue;
                }

                let entry = self.pages[idx]
                    .take()
                    .expect("reclaimable fast-array entry must still be present");
                self.count = self.count.saturating_sub(1);
                self.next_eviction_scan_start = if self.count == 0 || idx + 1 >= len {
                    0
                } else {
                    idx + 1
                };
                self.evictions = self.evictions.saturating_add(1);
                let raw_page_no = u32::try_from(idx + 1)
                    .expect("resident fast-array index must fit in a page number");
                let page_no = PageNumber::new(raw_page_no)
                    .expect("resident fast-array index must be a valid page number");
                return Some((page_no, entry.into_page_buf()));
            }

            None
        }

        fn clear(&mut self) -> usize {
            let removed = self.count;
            self.count = 0;
            self.next_eviction_scan_start = 0;
            for active_idx in 0..self.touched_words.len() {
                let word_idx = self.touched_words[active_idx];
                let mut word = std::mem::take(&mut self.touched_slot_bits[word_idx]);
                while word != 0 {
                    let bit_idx = word.trailing_zeros() as usize;
                    let slot_idx = word_idx * 64 + bit_idx;
                    let _ = self.pages[slot_idx].take();
                    word &= word - 1;
                }
            }
            self.touched_words.clear();
            self.evictions = self.evictions.saturating_add(removed as u64);
            removed
        }

        fn cold_reset(&mut self) -> usize {
            let removed = self.count;
            self.count = 0;
            self.next_eviction_scan_start = 0;
            self.pages = Vec::with_capacity(FAST_ARRAY_INITIAL_CAPACITY);
            self.touched_slot_bits = Vec::new();
            self.touched_words = Vec::new();
            self.evictions = self.evictions.saturating_add(removed as u64);
            removed
        }

        fn resident_pages(&self) -> Vec<PageNumber> {
            self.pages
                .iter()
                .enumerate()
                .filter_map(|(idx, slot)| {
                    slot.as_ref()?;
                    let pgno = u32::try_from(idx.saturating_add(1)).ok()?;
                    PageNumber::new(pgno)
                })
                .collect()
        }
    }

    impl FastPageArrayArm for LegacyFlatFastPageArray {
        fn new_empty() -> Self {
            Self::new()
        }

        fn insert(&mut self, page_no: PageNumber, buf: PageBuf) -> bool {
            Self::insert(self, page_no, buf)
        }

        fn read_first_byte(&mut self, page_no: PageNumber) -> Option<u8> {
            self.get(page_no).map(|bytes| bytes[0])
        }

        fn write_first_byte(&mut self, page_no: PageNumber, byte: u8) -> bool {
            let Some(bytes) = self.get_mut(page_no) else {
                return false;
            };
            bytes[0] = byte;
            true
        }

        fn contains(&self, page_no: PageNumber) -> bool {
            Self::contains(self, page_no)
        }

        fn remove(&mut self, page_no: PageNumber) -> bool {
            self.take(page_no).is_some()
        }

        fn remove_any(&mut self) -> Option<PageNumber> {
            Self::remove_any(self)
        }

        fn take_any_clean_from_pool(
            &mut self,
            pool: &PageBufPool,
        ) -> Option<(PageNumber, PageBuf)> {
            Self::take_any_clean_from_pool(self, pool)
        }

        fn clear(&mut self) -> usize {
            Self::clear(self)
        }

        fn cold_reset(&mut self) -> usize {
            Self::cold_reset(self)
        }

        fn resident_count(&self) -> usize {
            self.count
        }

        fn index_len(&self) -> usize {
            self.pages.len()
        }

        fn eviction_cursor(&self) -> usize {
            self.next_eviction_scan_start
        }

        fn resident_pages(&self) -> Vec<PageNumber> {
            Self::resident_pages(self)
        }

        fn metrics(&self) -> (u64, u64, u64, u64) {
            (self.hits, self.misses, self.admits, self.evictions)
        }

        fn index_bytes(&self) -> usize {
            self.pages.capacity() * std::mem::size_of::<Option<CachedPageEntry>>()
                + self.touched_slot_bits.capacity() * std::mem::size_of::<u64>()
                + self.touched_words.capacity() * std::mem::size_of::<usize>()
        }
    }
}

// ---------------------------------------------------------------------------
// FlatPageSlots — CAS-based flat hash page cache (bd-eorms)
// ---------------------------------------------------------------------------

/// A single slot in the flat hash page cache.
///
/// The `pgno` [`AtomicU32`] is the CAS-based state word checked via lock-free
/// atomic loads during probing. The per-slot [`Mutex`] on `data` is only
/// acquired after `pgno` confirms a match, so cache *misses* never take a lock.
struct PageSlot {
    /// `0` = empty, `u32::MAX` = tombstone, else = occupied page number.
    pgno: AtomicU32,
    /// Page data, locked only after `pgno` confirms a match.
    data: Mutex<Option<CachedPageEntry>>,
}

impl PageSlot {
    /// Observe a stable `(pgno, entry)` pair for diagnostics. Writers publish a
    /// new page number before swapping the slot payload, so readers need to
    /// validate the page number again after taking the payload lock.
    fn stable_snapshot(&self) -> Option<PageCachePageSnapshot> {
        self.stable_snapshot_impl(
            #[cfg(test)]
            None,
        )
    }

    fn stable_snapshot_impl(
        &self,
        #[cfg(test)] prelock_barrier: Option<&std::sync::Barrier>,
    ) -> Option<PageCachePageSnapshot> {
        const MAX_ATTEMPTS: usize = 3;

        for _attempt in 0..MAX_ATTEMPTS {
            let pgno_before = self.pgno.load(Ordering::Acquire);
            if pgno_before == SLOT_EMPTY || pgno_before == SLOT_TOMBSTONE {
                return None;
            }

            #[cfg(test)]
            if _attempt == 0
                && let Some(barrier) = prelock_barrier
            {
                barrier.wait();
            }

            let guard = self.data.lock();
            let pgno_after = self.pgno.load(Ordering::Acquire);
            if pgno_before != pgno_after {
                continue;
            }

            let entry = guard.as_ref()?;
            let page_no = PageNumber::new(pgno_after)?;
            return Some(snapshot_cached_page(page_no, entry));
        }

        None
    }

    #[cfg(test)]
    fn stable_snapshot_with_barrier(
        &self,
        prelock_barrier: &std::sync::Barrier,
    ) -> Option<PageCachePageSnapshot> {
        self.stable_snapshot_impl(Some(prelock_barrier))
    }
}

/// Flat hash page cache with CAS-based slot pinning (bd-eorms).
///
/// Models C SQLite's `pcache1`: pages stored in a power-of-2 flat array
/// indexed by `hash(pgno)` with linear probing. Slot claiming uses
/// compare-and-swap on the page-number word, so **cache misses are completely
/// lock-free** (only atomic reads of `pgno` words).
///
/// Cache *hits* acquire a per-slot [`Mutex`] to access page data — much
/// finer-grained than the per-shard mutex of [`ShardedPageCache`]'s
/// overflow path.
/// Log2 of the number of [`PageSlot`]s per lazily initialized chunk in
/// [`FlatPageSlots`] (`128` slots ≈ 13.3 KiB per chunk, `bd-w4pr1.13.10`).
///
/// Opening a large database sets the logical flat-slot capacity to 16,384,
/// which eagerly allocated 1.7 MiB (414 page faults, ~1 ms, ~3M instructions)
/// even when the connection only ever read page 1 (`SELECT 1`). Backing the
/// power-of-two slot table with `OnceLock`-guarded 128-slot chunks preserves
/// full 16,384-slot lock-free lookup capacity while allocating only ~2 KiB at
/// open and ~13 KiB per touched chunk.
const FLAT_SLOTS_CHUNK_SHIFT: usize = 7;
const FLAT_SLOTS_CHUNK_LEN: usize = 1 << FLAT_SLOTS_CHUNK_SHIFT;
const FLAT_SLOTS_CHUNK_MASK: usize = FLAT_SLOTS_CHUNK_LEN - 1;

struct FlatPageSlots {
    chunks: Box<[OnceLock<Box<[PageSlot]>>]>,
    /// `capacity - 1` (capacity is always a power of two >= `FLAT_SLOTS_MIN_CAPACITY`).
    mask: usize,
    /// One bit per slot: bit `idx % 64` of word `idx / 64` is set while slot
    /// `idx` holds a page (bd-w4pr1.13.18, lever FS1).
    ///
    /// The clean-buffer eviction walked every slot from its cursor and read
    /// each page-number word: at the default 500-page budget in a
    /// 16,384-slot table, tens of slots per evicted page, each on its own
    /// cache line (about 230 instructions an eviction on random rowid
    /// lookups). It now walks the set bits, in the same order. A bit
    /// changes only while its slot's payload lock is held, in the critical
    /// section of the page-number transition it mirrors, so at rest bit
    /// `idx` is set exactly when slot `idx` holds a page number. Walkers
    /// still read the slot's page number, as the full walk did.
    occupied: Box<[AtomicU64]>,
    /// Number of occupied (non-empty, non-tombstone) slots.
    count: AtomicUsize,
    /// Conservative hint that deleted slots may be present.
    ///
    /// Tombstones are cheap to reuse during ordinary insert churn, but a
    /// cache-wide clear is supposed to be a cold reset. This flag lets
    /// `clear()` keep the empty fast path without depending on an exact
    /// tombstone count that could race with concurrent evictions.
    has_tombstones: AtomicBool,
    /// Next slot index to probe first for arbitrary eviction.
    ///
    /// Sequential scans can force frequent evictions once the buffer pool
    /// saturates. Advancing a cursor across the flat table avoids repeatedly
    /// rescanning the same prefix on every eviction.
    eviction_cursor: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    admits: AtomicU64,
    evictions: AtomicU64,
}

impl FlatPageSlots {
    /// Create a flat page slot table with the given capacity (rounded up to
    /// the next power of two, clamped to [`FLAT_SLOTS_MIN_CAPACITY`]).
    fn new(capacity: usize) -> Self {
        let capacity = capacity.next_power_of_two().max(FLAT_SLOTS_MIN_CAPACITY);
        debug_assert_eq!(capacity % FLAT_SLOTS_CHUNK_LEN, 0);
        let chunk_count = capacity >> FLAT_SLOTS_CHUNK_SHIFT;
        let chunks: Vec<OnceLock<Box<[PageSlot]>>> =
            (0..chunk_count).map(|_| OnceLock::new()).collect();
        Self {
            mask: capacity - 1,
            chunks: chunks.into_boxed_slice(),
            occupied: (0..capacity.div_ceil(64))
                .map(|_| AtomicU64::new(0))
                .collect(),
            count: AtomicUsize::new(0),
            has_tombstones: AtomicBool::new(false),
            eviction_cursor: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            admits: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    #[inline]
    const fn capacity(&self) -> usize {
        self.mask + 1
    }

    #[cold]
    #[inline(never)]
    fn alloc_chunk() -> Box<[PageSlot]> {
        (0..FLAT_SLOTS_CHUNK_LEN)
            .map(|_| PageSlot {
                pgno: AtomicU32::new(SLOT_EMPTY),
                data: Mutex::new(None),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice()
    }

    #[inline]
    fn get_slot(&self, idx: usize) -> Option<&PageSlot> {
        let chunk = self.chunks[idx >> FLAT_SLOTS_CHUNK_SHIFT].get()?;
        Some(&chunk[idx & FLAT_SLOTS_CHUNK_MASK])
    }

    #[inline]
    fn get_or_init_slot(&self, idx: usize) -> &PageSlot {
        let chunk = self.chunks[idx >> FLAT_SLOTS_CHUNK_SHIFT].get_or_init(Self::alloc_chunk);
        &chunk[idx & FLAT_SLOTS_CHUNK_MASK]
    }

    #[inline]
    fn iter_initialized_slots(&self) -> impl Iterator<Item = &PageSlot> {
        self.chunks
            .iter()
            .filter_map(OnceLock::get)
            .flat_map(|chunk| chunk.iter())
    }

    #[cfg(test)]
    fn slot_pgno_or_empty(&self, idx: usize, ordering: Ordering) -> u32 {
        self.get_slot(idx)
            .map_or(SLOT_EMPTY, |slot| slot.pgno.load(ordering))
    }

    #[cfg(test)]
    fn allocated_chunk_count(&self) -> usize {
        self.chunks.iter().filter(|c| c.get().is_some()).count()
    }

    /// Multiplicative hash of a page number → starting slot index.
    #[inline]
    fn hash_pgno(&self, pgno: u32) -> usize {
        // Use the upper bits of the product for better distribution of
        // sequential page numbers (common in B-tree scans).
        (pgno.wrapping_mul(GOLDEN_RATIO_32) >> 16) as usize & self.mask
    }

    /// Set slot `idx`'s bit in [`Self::occupied`]. Called with the slot's
    /// payload lock held, once its page number is published.
    #[inline]
    fn mark_occupied(&self, idx: usize) {
        self.occupied[idx / 64].fetch_or(1_u64 << (idx % 64), Ordering::Relaxed);
    }

    /// Clear slot `idx`'s bit in [`Self::occupied`]. Called with the slot's
    /// payload lock held, once its page number is retired.
    #[inline]
    fn mark_vacant(&self, idx: usize) {
        self.occupied[idx / 64].fetch_and(!(1_u64 << (idx % 64)), Ordering::Relaxed);
    }

    /// Offer every slot holding a page to `take`, in the order a walk over all
    /// slots from `start & mask`, wrapping once around the table, meets them,
    /// and return `take`'s first answer. `take` gets the slot index and the
    /// page number read from the slot during the walk.
    ///
    /// The walk visits only the slots whose [`Self::occupied`] bit is set:
    /// the first word from `start`'s bit up, the following words, and after
    /// the wrap the first word's bits below `start`'s.
    fn find_map_occupied_from<T>(
        &self,
        start: usize,
        mut take: impl FnMut(usize, PageNumber) -> Option<T>,
    ) -> Option<T> {
        let first = start & self.mask;
        let words = self.occupied.len();
        let before_first = (1_u64 << (first % 64)) - 1;
        let mut word = first / 64;
        let mut bits = self.occupied[word].load(Ordering::Relaxed) & !before_first;
        let mut later_words = 0;
        loop {
            while bits != 0 {
                let idx = word * 64 + bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let Some(slot) = self.get_slot(idx) else {
                    continue;
                };
                let raw_page_no = slot.pgno.load(Ordering::Relaxed);
                if raw_page_no == SLOT_TOMBSTONE {
                    continue;
                }
                let Some(page_no) = PageNumber::new(raw_page_no) else {
                    continue;
                };
                if let Some(found) = take(idx, page_no) {
                    return Some(found);
                }
            }
            if later_words == words {
                return None;
            }
            later_words += 1;
            word = if word + 1 == words { 0 } else { word + 1 };
            bits = self.occupied[word].load(Ordering::Relaxed);
            if later_words == words {
                bits &= before_first;
            }
        }
    }

    /// Lock-free probe for a page. Returns the slot index if found.
    #[inline]
    fn find_slot(&self, page_no: PageNumber) -> Option<usize> {
        let pgno = page_no.get();
        let start = self.hash_pgno(pgno);
        for i in 0..MAX_PROBE_LENGTH {
            let idx = (start + i) & self.mask;
            let slot = self.get_slot(idx)?;
            let slot_pgno = slot.pgno.load(Ordering::Acquire);
            if slot_pgno == pgno {
                return Some(idx);
            }
            if slot_pgno == SLOT_EMPTY {
                return None;
            }
        }
        None
    }

    /// Check if a page is present (lock-free).
    #[inline]
    fn contains(&self, page_no: PageNumber) -> bool {
        self.find_slot(page_no).is_some()
    }

    /// Check whether `page_no` still owns both the probed slot and payload.
    ///
    /// Unlike [`Self::contains`], this closes the probe-to-payload reuse race
    /// and is suitable for decisions that coordinate the flat and overflow
    /// tiers.
    fn contains_stable(&self, page_no: PageNumber) -> bool {
        let Some(idx) = self.find_slot(page_no) else {
            return false;
        };
        let Some(slot) = self.get_slot(idx) else {
            return false;
        };
        let data = slot.data.lock();
        slot.pgno.load(Ordering::Acquire) == page_no.get() && data.is_some()
    }

    /// Get page data as an owned copy (into a recycled page buffer when this
    /// thread has one, bd-w37wf).
    fn get_copy(&self, page_no: PageNumber) -> Option<Vec<u8>> {
        let idx = self.find_slot(page_no)?;
        let slot = self.get_slot(idx)?;
        let guard = slot.data.lock();
        if slot.pgno.load(Ordering::Acquire) != page_no.get() {
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        guard
            .as_ref()
            .map(|entry| fsqlite_types::copy_page_image(entry.as_slice()))
    }

    #[cfg(test)]
    fn get_copy_after_probe_barrier(
        &self,
        page_no: PageNumber,
        barrier: &std::sync::Barrier,
    ) -> Option<Vec<u8>> {
        let idx = self.find_slot(page_no)?;
        let slot = self.get_slot(idx)?;
        barrier.wait();
        barrier.wait();
        let guard = slot.data.lock();
        if slot.pgno.load(Ordering::Acquire) != page_no.get() {
            return None;
        }
        guard.as_ref().map(|entry| entry.as_slice().to_vec())
    }

    /// Get page data as a shared immutable [`Arc<[u8]>`] (16-byte register return).
    #[inline]
    fn get_shared_bytes(&self, page_no: PageNumber) -> Option<Arc<[u8]>> {
        let idx = self.find_slot(page_no)?;
        let slot = self.get_slot(idx)?;
        let mut guard = slot.data.lock();
        if slot.pgno.load(Ordering::Acquire) != page_no.get() {
            return None;
        }
        self.hits.fetch_add(1, Ordering::Relaxed);
        guard.as_mut().map(CachedPageEntry::shared_bytes)
    }

    #[inline]
    fn prefetch_slot(&self, idx: usize) {
        if let Some(slot) = self.get_slot(idx & self.mask) {
            prefetch_l1_read(std::ptr::from_ref(slot));
        }
    }

    /// Prefetch every cache line of slot `idx` (its page number, payload lock
    /// and entry span two or three lines).
    #[inline]
    fn prefetch_slot_lines(&self, idx: usize) {
        if let Some(slot) = self.get_slot(idx & self.mask) {
            let start = std::ptr::from_ref(slot).cast::<u8>();
            prefetch_l1_read(start);
            prefetch_l1_read(start.wrapping_add(64));
            prefetch_l1_read(start.wrapping_add(std::mem::size_of::<PageSlot>() - 1));
        }
    }

    /// The first slot after `idx` whose [`Self::occupied`] bit is set, looking
    /// only at the rest of `idx`'s word and the word after it (wrapping at the
    /// table's end): where the next eviction walk from `idx + 1` will most
    /// likely stop. `None` when both are empty.
    fn next_occupied_after(&self, idx: usize) -> Option<usize> {
        let idx = idx & self.mask;
        let word = idx / 64;
        let above = u64::MAX.checked_shl(u32::try_from(idx % 64 + 1).ok()?).unwrap_or(0);
        let bits = self.occupied[word].load(Ordering::Relaxed) & above;
        if bits != 0 {
            return Some(word * 64 + bits.trailing_zeros() as usize);
        }
        let next_word = if word + 1 == self.occupied.len() { 0 } else { word + 1 };
        let bits = self.occupied[next_word].load(Ordering::Relaxed);
        (bits != 0).then(|| next_word * 64 + bits.trailing_zeros() as usize)
    }

    /// Best-effort software prefetch for the flat-slot probe chain and, when
    /// already resident, the page bytes themselves.
    fn prefetch_page_hint(&self, page_no: PageNumber) {
        let pgno = page_no.get();
        let start = self.hash_pgno(pgno);
        self.prefetch_slot(start);
        self.prefetch_slot(start + 1);

        for probe in 0..MAX_PROBE_LENGTH {
            let idx = (start + probe) & self.mask;
            let Some(slot) = self.get_slot(idx) else {
                return;
            };
            let slot_pgno = slot.pgno.load(Ordering::Acquire);
            if slot_pgno == pgno {
                self.prefetch_slot(idx);
                if let Some(guard) = slot.data.try_lock()
                    && slot.pgno.load(Ordering::Acquire) == pgno
                    && let Some(entry) = guard.as_ref()
                {
                    entry.prefetch_hint();
                }
                return;
            }
            if slot_pgno == SLOT_EMPTY {
                return;
            }
        }
    }

    /// Try to insert a page buffer. Returns `Ok(true)` if newly inserted,
    /// `Ok(false)` if an existing entry was updated, or `Err(buf)` if the
    /// table is full (caller should use overflow shards).
    #[allow(clippy::missing_errors_doc)]
    fn try_insert(&self, page_no: PageNumber, buf: PageBuf) -> std::result::Result<bool, PageBuf> {
        self.try_insert_with_dirty_state(page_no, buf, false)
    }

    /// Insert a newly modified page and publish its dirty state atomically
    /// with the cache entry.
    fn try_insert_dirty(
        &self,
        page_no: PageNumber,
        buf: PageBuf,
    ) -> std::result::Result<bool, PageBuf> {
        self.try_insert_with_dirty_state(page_no, buf, true)
    }

    fn try_insert_with_dirty_state(
        &self,
        page_no: PageNumber,
        buf: PageBuf,
        dirty: bool,
    ) -> std::result::Result<bool, PageBuf> {
        let entry = if dirty {
            CachedPageEntry::new_dirty(buf)
        } else {
            CachedPageEntry::new(buf)
        };
        self.try_insert_entry(page_no, entry)
            .map_err(CachedPageEntry::into_page_buf)
    }

    fn try_insert_entry(
        &self,
        page_no: PageNumber,
        entry: CachedPageEntry,
    ) -> std::result::Result<bool, CachedPageEntry> {
        let pgno = page_no.get();
        // u32::MAX is our tombstone sentinel — cannot store it.
        if pgno == SLOT_TOMBSTONE {
            return Err(entry);
        }
        for _attempt in 0..MAX_PROBE_LENGTH {
            let start = self.hash_pgno(pgno);
            let mut first_available: Option<(usize, u32)> = None;

            for i in 0..MAX_PROBE_LENGTH {
                let idx = (start + i) & self.mask;
                let Some(slot) = self.get_slot(idx) else {
                    if first_available.is_none() {
                        first_available = Some((idx, SLOT_EMPTY));
                    }
                    break; // Unallocated chunk => SLOT_EMPTY => end of probe chain.
                };
                let slot_pgno = slot.pgno.load(Ordering::Acquire);

                if slot_pgno == pgno {
                    // Already present — update data. Re-probe if eviction or
                    // reuse changed slot ownership before the payload lock.
                    let mut data = slot.data.lock();
                    if slot.pgno.load(Ordering::Acquire) != pgno {
                        continue;
                    }
                    *data = Some(entry);
                    return Ok(false);
                }

                if (slot_pgno == SLOT_EMPTY || slot_pgno == SLOT_TOMBSTONE)
                    && first_available.is_none()
                {
                    first_available = Some((idx, slot_pgno));
                }

                if slot_pgno == SLOT_EMPTY {
                    break; // End of probe chain — page not present.
                }
            }

            let Some((avail_idx, expected)) = first_available else {
                return Err(entry); // Probe chain exhausted with no available slot.
            };

            // Hold the payload lock before publishing pgno: readers that
            // observe the new page number must block until bytes are installed.
            let slot = self.get_or_init_slot(avail_idx);
            let mut data_guard = slot.data.lock();
            if slot
                .pgno
                .compare_exchange(expected, pgno, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                *data_guard = Some(entry);
                self.mark_occupied(avail_idx);
                self.count.fetch_add(1, Ordering::Relaxed);
                self.admits.fetch_add(1, Ordering::Relaxed);
                return Ok(true);
            }
            // Another thread claimed the slot between probe and CAS. Retry
            // the full probe so a same-page winner is updated in the flat tier
            // instead of creating a stale duplicate in the overflow shard.
        }

        Err(entry)
    }

    /// Remove a specific page. Returns `true` if evicted.
    fn remove(&self, page_no: PageNumber) -> bool {
        let Some(idx) = self.find_slot(page_no) else {
            return false;
        };
        let Some(slot) = self.get_slot(idx) else {
            return false;
        };
        let pgno = page_no.get();
        let mut data = slot.data.lock();
        if slot.pgno.load(Ordering::Acquire) != pgno {
            return false;
        }
        if slot
            .pgno
            .compare_exchange(pgno, SLOT_TOMBSTONE, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
        {
            let _ = data.take();
            self.mark_vacant(idx);
            self.count.fetch_sub(1, Ordering::Relaxed);
            self.has_tombstones.store(true, Ordering::Release);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Remove `page_no` only while its cache entry is still clean.
    ///
    /// The payload lock spans the dirty check and the page-number CAS, so a
    /// concurrent mutable cache access cannot dirty the page between the
    /// eligibility decision and eviction.
    fn take_if_clean_from_pool(
        &self,
        page_no: PageNumber,
        pool: &PageBufPool,
    ) -> Option<CachedPageEntry> {
        let idx = self.find_slot(page_no)?;
        self.take_if_clean_in_slot(idx, page_no, pool)
    }

    /// [`Self::take_if_clean_from_pool`] for a page an eviction walk just read
    /// in slot `idx`: the probe runs only if the page has left that slot.
    fn take_if_clean_seen_in_slot(
        &self,
        idx: usize,
        page_no: PageNumber,
        pool: &PageBufPool,
    ) -> Option<CachedPageEntry> {
        if self
            .get_slot(idx)
            .is_some_and(|slot| slot.pgno.load(Ordering::Acquire) == page_no.get())
        {
            self.take_if_clean_in_slot(idx, page_no, pool)
        } else {
            self.take_if_clean_from_pool(page_no, pool)
        }
    }

    fn take_if_clean_in_slot(
        &self,
        idx: usize,
        page_no: PageNumber,
        pool: &PageBufPool,
    ) -> Option<CachedPageEntry> {
        let slot = self.get_slot(idx)?;
        let pgno = page_no.get();
        let mut data = slot.data.lock();
        let reclaimable = data
            .as_ref()
            .is_some_and(|entry| !entry.is_dirty() && entry.returns_to_pool(pool));
        if slot.pgno.load(Ordering::Acquire) != pgno || !reclaimable {
            return None;
        }
        if slot
            .pgno
            .compare_exchange(pgno, SLOT_TOMBSTONE, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return None;
        }

        let entry = data
            .take()
            .expect("reclaimable flat cache entry must still be present");
        self.mark_vacant(idx);
        self.count.fetch_sub(1, Ordering::Relaxed);
        self.has_tombstones.store(true, Ordering::Release);
        self.evictions.fetch_add(1, Ordering::Relaxed);
        Some(entry)
    }

    /// Remove an arbitrary page (for eviction) and return its page number.
    fn remove_any_page(&self) -> Option<PageNumber> {
        let start = self.eviction_cursor.fetch_add(1, Ordering::Relaxed);
        self.find_map_occupied_from(start, |idx, page_no| {
            let slot = self.get_slot(idx)?;
            let slot_pgno = page_no.get();
            let mut data = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) != slot_pgno
                || slot
                    .pgno
                    .compare_exchange(
                        slot_pgno,
                        SLOT_TOMBSTONE,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    )
                    .is_err()
            {
                return None;
            }
            let _ = data.take();
            self.mark_vacant(idx);
            self.count.fetch_sub(1, Ordering::Relaxed);
            self.has_tombstones.store(true, Ordering::Release);
            self.eviction_cursor
                .store(idx.wrapping_add(1), Ordering::Relaxed);
            self.evictions.fetch_add(1, Ordering::Relaxed);
            Some(page_no)
        })
    }

    /// Clear all pages. Returns the number of pages evicted.
    fn clear(&self) -> usize {
        // Short-circuit the common "already-empty" case so we don't walk
        // every slot on each clear call. Under MT-writer contention this
        // accounted for 3.02% self-time at 8t on the 2026-04-23 post-T1
        // capture (`fsqlite-mt-post-t1t2t7-184420`).
        let had_tombstones = self.has_tombstones.swap(false, Ordering::AcqRel);
        if self.count.load(Ordering::Acquire) == 0 && !had_tombstones {
            self.eviction_cursor.store(0, Ordering::Relaxed);
            return 0;
        }
        let mut removed = 0_usize;
        for (chunk_idx, cell) in self.chunks.iter().enumerate() {
            let Some(chunk) = cell.get() else {
                continue;
            };
            let base = chunk_idx << FLAT_SLOTS_CHUNK_SHIFT;
            for (offset, slot) in chunk.iter().enumerate() {
                // Pre-filter with Relaxed load: the AcqRel RMW is expensive on
                // every slot even when the slot is already empty, which is the
                // dominant shape for a mostly-drained flat table.
                let observed = slot.pgno.load(Ordering::Relaxed);
                if observed == SLOT_EMPTY {
                    continue;
                }
                let idx = base + offset;
                let pgno = slot.pgno.swap(SLOT_EMPTY, Ordering::AcqRel);
                if pgno != SLOT_EMPTY && pgno != SLOT_TOMBSTONE {
                    let mut data = slot.data.lock();
                    let _ = data.take();
                    // An insert that won the slot after the swap set its bit
                    // under this lock; keep the bit for its page number.
                    if slot.pgno.load(Ordering::Acquire) == SLOT_EMPTY {
                        self.mark_vacant(idx);
                    }
                    drop(data);
                    removed += 1;
                }
            }
        }
        self.count.store(0, Ordering::Relaxed);
        self.eviction_cursor.store(0, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.evictions.fetch_add(removed as u64, Ordering::Relaxed);
        removed
    }

    /// Number of occupied slots.
    #[inline]
    fn len(&self) -> usize {
        self.count.load(Ordering::Relaxed)
    }

    fn resident_pages(&self) -> Vec<PageNumber> {
        self.iter_initialized_slots()
            .filter_map(PageSlot::stable_snapshot)
            .map(|snapshot| snapshot.page_no)
            .collect()
    }

    /// Reset metrics counters.
    fn reset_metrics(&self) {
        self.hits.store(0, Ordering::Relaxed);
        self.misses.store(0, Ordering::Relaxed);
        self.admits.store(0, Ordering::Relaxed);
        self.evictions.store(0, Ordering::Relaxed);
    }
}

impl std::fmt::Debug for FlatPageSlots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FlatPageSlots")
            .field("capacity", &(self.mask + 1))
            .field("count", &self.count.load(Ordering::Relaxed))
            .field(
                "has_tombstones",
                &self.has_tombstones.load(Ordering::Relaxed),
            )
            .field("hits", &self.hits.load(Ordering::Relaxed))
            .field("misses", &self.misses.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// PageCacheShard
// ---------------------------------------------------------------------------

/// A single shard of the page cache.
///
/// Each shard contains its own hash map and metrics counters. The shard is
/// cache-line aligned to prevent false sharing between adjacent shards when
/// accessed by different threads.
#[repr(align(64))]
struct PageCacheShard {
    pages: std::collections::HashMap<PageNumber, CachedPageEntry, foldhash::fast::FixedState>,
    /// Local hit counter (aggregated on metrics snapshot).
    hits: u64,
    /// Local miss counter.
    misses: u64,
    /// Local admit counter.
    admits: u64,
    /// Local eviction counter.
    evictions: u64,
}

impl PageCacheShard {
    /// Create a new empty shard.
    fn new() -> Self {
        Self {
            pages: std::collections::HashMap::with_hasher(foldhash::fast::FixedState::default()),
            hits: 0,
            misses: 0,
            admits: 0,
            evictions: 0,
        }
    }

    /// Number of pages in this shard.
    #[inline]
    fn len(&self) -> usize {
        self.pages.len()
    }

    fn resident_pages(&self) -> Vec<PageNumber> {
        self.pages.keys().copied().collect()
    }

    /// Check if a page is present in this shard.
    #[inline]
    fn contains(&self, page_no: PageNumber) -> bool {
        self.pages.contains_key(&page_no)
    }

    /// Get a page from this shard, updating hit/miss metrics.
    #[inline]
    fn get(&mut self, page_no: PageNumber) -> Option<&[u8]> {
        if let Some(page) = self.pages.get(&page_no) {
            self.hits = self.hits.saturating_add(1);
            Some(page.as_slice())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    #[inline]
    fn get_shared_bytes(&mut self, page_no: PageNumber) -> Option<Arc<[u8]>> {
        if let Some(page) = self.pages.get_mut(&page_no) {
            self.hits = self.hits.saturating_add(1);
            Some(page.shared_bytes())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    /// Get a mutable reference to a page in this shard.
    #[inline]
    fn get_mut(&mut self, page_no: PageNumber) -> Option<&mut [u8]> {
        if let Some(page) = self.pages.get_mut(&page_no) {
            self.hits = self.hits.saturating_add(1);
            Some(page.as_mut_slice())
        } else {
            self.misses = self.misses.saturating_add(1);
            None
        }
    }

    fn insert_with_dirty_state(&mut self, page_no: PageNumber, buf: PageBuf, dirty: bool) -> bool {
        let entry = if dirty {
            CachedPageEntry::new_dirty(buf)
        } else {
            CachedPageEntry::new(buf)
        };
        self.insert_entry(page_no, entry)
    }

    fn insert_entry(&mut self, page_no: PageNumber, new_entry: CachedPageEntry) -> bool {
        let admitted_new = match self.pages.entry(page_no) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                entry.insert(new_entry);
                false
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(new_entry);
                true
            }
        };
        if admitted_new {
            self.admits = self.admits.saturating_add(1);
        }
        admitted_new
    }

    /// Remove a page from this shard.
    fn remove(&mut self, page_no: PageNumber) -> bool {
        let removed = self.pages.remove(&page_no).is_some();
        if removed {
            self.evictions = self.evictions.saturating_add(1);
        }
        removed
    }

    /// Remove an arbitrary page from this shard (for eviction).
    fn remove_any(&mut self) -> Option<PageNumber> {
        let key = self.pages.keys().next().copied();
        if let Some(k) = key {
            self.pages.remove(&k);
            self.evictions = self.evictions.saturating_add(1);
        }
        key
    }

    /// Remove and return an arbitrary clean buffer owned by `pool`.
    ///
    /// `flat_slots` is checked while the shard lock is held, matching the
    /// shard-to-flat lock order in `ShardedPageCache::insert_tiered`. A
    /// duplicate therefore remains fail-closed instead of exposing a stale
    /// overflow image.
    fn take_any_clean_entry_from_pool(
        &mut self,
        pool: &PageBufPool,
        flat_slots: &FlatPageSlots,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        let page_no = self.pages.iter().find_map(|(&page_no, entry)| {
            (eligible(page_no)
                && !entry.is_dirty()
                && entry.returns_to_pool(pool)
                && !flat_slots.contains_stable(page_no))
            .then_some(page_no)
        })?;
        let entry = self
            .pages
            .remove(&page_no)
            .expect("reclaimable overflow entry must still be present");
        self.evictions = self.evictions.saturating_add(1);
        Some((page_no, entry))
    }

    /// Clear all pages from this shard.
    fn clear(&mut self) -> usize {
        let removed = self.pages.len();
        self.evictions = self.evictions.saturating_add(removed as u64);
        self.pages.clear();
        removed
    }

    /// Reset metrics counters.
    fn reset_metrics(&mut self) {
        self.hits = 0;
        self.misses = 0;
        self.admits = 0;
        self.evictions = 0;
    }
}

impl std::fmt::Debug for PageCacheShard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageCacheShard")
            .field("pages", &self.pages.len())
            .field("hits", &self.hits)
            .field("misses", &self.misses)
            .field("admits", &self.admits)
            .field("evictions", &self.evictions)
            .finish()
    }
}

/// Sharded page cache for high-concurrency workloads (bd-3wop3.2).
///
/// This cache partitions the page-number space across a configurable
/// power-of-two number of mutex-protected shards. Concurrent writers
/// operating on different pages acquire different shard locks, enabling
/// near-linear scaling up to ~64 threads with the default configuration.
///
/// # Design Rationale
///
/// - **Partitioned overflow map**: The default 128 shards balance lock
///   granularity and memory overhead. Each shard adds ~64 bytes of
///   cache-line-padded mutex overhead.
/// - **Multiplicative hash**: Ensures good distribution even for sequential
///   page access patterns (B-tree scans, bulk inserts).
/// - **Shared pool**: The underlying `PageBufPool` remains global because
///   buffer allocation is already lock-free (via atomic free-list).
/// - **Per-shard metrics**: Avoids false sharing on metric counters.
///
/// # Single-Connection Fast Path (bd-fzr07)
///
/// For single-connection `:memory:` workloads, the cache can use a flat
/// `FastPageArray` that provides O(1) page access via direct Vec indexing.
/// Enable with [`ShardedPageCache::new_single_connection`] or
/// [`ShardedPageCache::enable_fast_path`].
///
/// # Thread Safety
///
/// Each shard is protected by a `Mutex`. The shard selection is deterministic
/// (based on page number), so deadlock-free access is guaranteed as long as
/// callers don't hold multiple shard locks simultaneously. The API is designed
/// to make multi-shard locking unnecessary.
#[derive(Debug)]
struct InFlightPageRead {
    completed: AtomicBool,
    notify: Notify,
    /// Followers that joined this flight. Incremented only under
    /// `ShardedPageCache::in_flight_reads`' lock, while the flight is still in
    /// the map; the leader reads it under the same lock after removing the
    /// flight, so the count it reads is final (bd-w4pr1.13.18, lever NW).
    followers: AtomicUsize,
}

impl InFlightPageRead {
    fn new() -> Self {
        Self {
            completed: AtomicBool::new(false),
            notify: Notify::new(),
            followers: AtomicUsize::new(0),
        }
    }

    async fn wait(&self) {
        self.notify
            .wait_until(|| self.completed.load(Ordering::Acquire))
            .await;
    }
}

type InFlightReads = HashMap<PageNumber, Arc<InFlightPageRead>, foldhash::fast::FixedState>;

enum InFlightReadRole<'a> {
    Leader(InFlightReadLeader<'a>),
    Follower(Arc<InFlightPageRead>),
}

struct InFlightReadLeader<'a> {
    cache: &'a ShardedPageCache,
    page_no: PageNumber,
    flight: Arc<InFlightPageRead>,
    finished: bool,
}

impl InFlightReadLeader<'_> {
    fn finish(&mut self) {
        if self.finished {
            return;
        }

        // One probe: the page's entry goes only if it is still this flight.
        let mut in_flight = self.cache.in_flight_reads.lock();
        if let std::collections::hash_map::Entry::Occupied(current) =
            in_flight.entry(self.page_no)
            && Arc::ptr_eq(current.get(), &self.flight)
        {
            current.remove();
        }
        // The flight is out of the map, so no follower can join it now.
        let followers = self.flight.followers.load(Ordering::Relaxed);
        drop(in_flight);

        self.flight.completed.store(true, Ordering::Release);
        // A miss nobody else waits for (nearly every miss of one connection)
        // skips the waiter fanout: its generation bump, lock and waker list
        // were about 120 instructions a miss.
        if followers > 0 {
            self.flight.notify.notify_waiters();
        }
        self.finished = true;
        self.cache.trim_to_page_budget();
    }
}

impl Drop for InFlightReadLeader<'_> {
    fn drop(&mut self) {
        // A cancelled leader must never strand followers. Removing the map
        // entry lets the woken tasks elect a replacement read leader.
        self.finish();
    }
}

/// What [`ShardedPageCache::read_page`] reads a page it lacks from.
///
/// Any [`VfsFile`] serves, through [`VfsFile::read`], and so does the
/// positional reader of the database file a WAL transaction takes for its
/// pinned-index misses (bd-ci4kt lever C2).
pub trait PageFileRead {
    /// Read `buf.len()` bytes at `offset` as [`VfsFile::read`] does: the
    /// bytes read, the rest of `buf` zeroed.
    fn read_page_bytes<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a;
}

impl<F: VfsFile> PageFileRead for F {
    fn read_page_bytes<'a>(
        &'a self,
        cx: &'a Cx,
        buf: &'a mut [u8],
        offset: u64,
    ) -> impl std::future::Future<Output = Result<usize>> + Send + 'a {
        self.read(cx, buf, offset)
    }
}

pub struct ShardedPageCache {
    /// CAS-based flat hash page cache (bd-eorms, pcache1 pattern).
    /// Tried first for all lookups; cache misses are lock-free.
    flat_slots: FlatPageSlots,
    /// Overflow: one cache-line aligned shard per configured partition.
    /// Used when the flat table is full or for CAS-failure fallback.
    shards: Box<[Mutex<PageCacheShard>]>,
    /// Conservative hint that one of `shards` may hold a page.
    ///
    /// Set by overflow inserts after the shard lock is released, and cleared
    /// by [`Self::clear`] / [`Self::enable_fast_path`] / [`Self::disable_fast_path`]
    /// after they walk every shard. When the flat-slot path absorbs every
    /// admitted page (the dominant case at MT8), the shards stay empty across
    /// the connection's lifetime; this flag lets the per-connection cold reset
    /// skip the 128-shard mutex walk that previously fired on every
    /// `refresh_committed_state` from `Connection::open_with_env_and_pager`.
    shards_dirty: AtomicBool,
    /// Counts full [`Self::clear`]s and [`Self::evict_changed`] calls. The
    /// pager makes either only when the committed image may have changed under
    /// the cache (another connection's or process's commit, a WAL reset, a
    /// recovery or VACUUM), so a change of this count tells a cache built over
    /// the image, such as a connection's row mirror, that the image moved even
    /// when the commit sequence did not (bd-2mpxx: a stock writer's commit
    /// after a WAL reset can leave the WAL-derived sequence where it was).
    image_epoch: AtomicU64,
    shard_mask: usize,
    shard_shift: u32,
    /// Per-cache round-robin start for clean overflow-buffer recovery.
    overflow_clean_probe_cursor: AtomicUsize,
    /// Shared page buffer pool (lock-free allocation).
    pool: PageBufPool,
    /// Configured page size in bytes (`PageSize::get()`).
    page_size: AtomicU32,
    /// Live residency target, initially unbounded until explicitly configured.
    /// Transaction staging and idle pool allocations retain their independent
    /// hard allocation ceiling.
    cache_page_budget: AtomicUsize,
    /// Fast-path flat array for single-connection mode (bd-fzr07).
    /// When `Some`, page lookups bypass sharded mutexes and use direct indexing.
    fast_array: Option<Mutex<FastPageArray>>,
    /// Whether to use the fast path. Checked first on every operation.
    /// `Relaxed` ordering is sufficient since we're just reading a hint.
    use_fast_path: AtomicBool,
    /// Fast gate for eviction-policy bookkeeping on the read path.
    eviction_policy_enabled: AtomicBool,
    /// Shared eviction-policy tracker used by [`Self::evict_any`].
    eviction_policy: Mutex<PageCacheEvictionTracker>,
    /// High-water residency. Updated on every fast-path admission (where it is
    /// a true maximum) and refreshed from the totals a full snapshot already
    /// computes (where it is a sampled lower bound).
    peak_cached_pages: AtomicUsize,
    /// Cleared whenever the cache leaves single-connection mode, because the
    /// peak stops being a true maximum at that point and must not keep
    /// claiming otherwise.
    peak_is_exact: AtomicBool,
    /// Test-only receipt that distinguishes diagnostic snapshots from the
    /// bounded saturated-buffer reclaim path.
    #[cfg(test)]
    diagnostic_snapshot_calls: AtomicU64,
    /// Test-only receipt for the bounded-size eviction-policy reconstruction
    /// that must also stay off the saturated-buffer reclaim path.
    #[cfg(test)]
    reconstructed_victim_scan_calls: AtomicU64,
    /// Per-page miss flights. The first task for a missing page owns the VFS
    /// read; later tasks await the same completion notification and retry the
    /// cache instead of amplifying disk I/O. Keyed with foldhash like the
    /// shards: every page miss inserts and removes its flight (bd-w4pr1.13.18).
    in_flight_reads: Mutex<InFlightReads>,
    /// Bayesian-mixture e-value evictor (IMPL-19 / AAC-P5).
    ///
    /// Present only when the `evalue-eviction` cargo feature is enabled.
    /// When present, [`Self::get`] / `read_cached_page` routes feed
    /// `record_access`, and [`Self::evalue_choose_victim`] can be consulted
    /// to pick the lowest-e page among a candidate set. When the feature is
    /// disabled this field is compiled out and all integration code is
    /// no-opped.
    #[cfg(feature = "evalue-eviction")]
    evalue_evictor: crate::evalue_eviction::EValueEvictor,
    /// Accesses observed since the last automatic e-value tick. When this
    /// crosses `DEFAULT_TICK_INTERVAL`, a single decay scan is issued.
    #[cfg(feature = "evalue-eviction")]
    evalue_accesses_since_tick: AtomicU64,
}

impl ShardedPageCache {
    /// Create a new sharded page cache with the given page size.
    ///
    /// The buffer-pool ceiling is determined by
    /// [`resolve_page_buffer_max`] — i.e. the `FSQLITE_PAGE_BUFFER_MAX`
    /// environment variable if set, otherwise [`DEFAULT_PAGE_BUFFER_MAX`]
    /// (262 144 buffers ≈ 1 GiB at 4 KiB pages).
    ///
    /// For single-connection `:memory:` workloads, prefer [`Self::new_single_connection`]
    /// which enables the fast-path flat array (bd-fzr07).
    pub fn new(page_size: PageSize) -> Self {
        Self::with_max_buffers_and_shards(
            page_size,
            resolve_page_buffer_max(None),
            DEFAULT_PAGE_CACHE_SHARDS,
        )
    }

    /// Create a new sharded page cache with an explicit buffer-pool ceiling.
    ///
    /// `max_buffers` is the maximum number of live page buffers (idle + in-use)
    /// the underlying [`PageBufPool`] will allow.  Once the bound is reached,
    /// further buffer acquisitions fail with [`FrankenError::OutOfMemory`].
    pub fn with_max_buffers(page_size: PageSize, max_buffers: usize) -> Self {
        Self::with_max_buffers_and_shards(page_size, max_buffers, DEFAULT_PAGE_CACHE_SHARDS)
    }

    /// Create a new sharded page cache with a front-cache sized from the
    /// currently observed database page count.
    ///
    /// The buffer-pool ceiling is a high-water safety bound, not a hot-set
    /// measurement. Empty and tiny databases should not pay to initialize the
    /// full 16K-slot lock-free front-cache on every connection open; existing
    /// larger databases still scale up to the same cap.
    pub fn with_max_buffers_for_initial_pages(
        page_size: PageSize,
        max_buffers: usize,
        initial_pages: u32,
    ) -> Self {
        // Small databases fit comfortably inside the lock-free `FlatPageSlots`
        // front-cache (`FLAT_SLOTS_MIN_CAPACITY = 512`), so allocating 128
        // overflow `Mutex<PageCacheShard>` buckets on every short-lived open
        // wastes allocation and teardown work while leaving overflow shards
        // empty. Scale overflow shard count down for small initial page counts
        // while keeping full sharding for larger databases.
        let shard_count = if initial_pages <= 64 {
            16
        } else if initial_pages <= 256 {
            32
        } else {
            DEFAULT_PAGE_CACHE_SHARDS
        };
        Self::with_max_buffers_for_initial_pages_and_shards(
            page_size,
            max_buffers,
            initial_pages,
            shard_count,
        )
    }

    /// Create a sharded cache with an explicit partition count.
    ///
    /// `shard_count` is normalized to a power of two within a bounded range so
    /// shard selection can stay on the fast multiplicative-hash path.
    pub fn with_max_buffers_and_shards(
        page_size: PageSize,
        max_buffers: usize,
        shard_count: usize,
    ) -> Self {
        Self::with_pool_and_shards(
            PageBufPool::new(page_size, max_buffers),
            page_size,
            shard_count,
        )
    }

    fn with_max_buffers_for_initial_pages_and_shards(
        page_size: PageSize,
        max_buffers: usize,
        initial_pages: u32,
        shard_count: usize,
    ) -> Self {
        Self::with_pool_and_shards_and_flat_capacity(
            PageBufPool::new(page_size, max_buffers),
            page_size,
            shard_count,
            flat_slot_capacity_for_initial_pages(max_buffers, initial_pages),
        )
    }

    /// Create a new sharded page cache optimized for single-connection mode (bd-fzr07).
    ///
    /// Enables a flat page array that provides O(1) page access via direct Vec
    /// indexing, avoiding hash computation and shard selection overhead.
    ///
    /// # Performance
    ///
    /// - **Read latency**: ~5-10ns vs 50-150ns for sharded path
    /// - **Best for**: Single-writer `:memory:` databases, sequential B-tree scans
    pub fn new_single_connection(page_size: PageSize) -> Self {
        let mut cache = Self::new(page_size);
        cache.enable_fast_path();
        cache
    }

    /// Create a new sharded page cache using an existing `PageBufPool`.
    pub fn with_pool(pool: PageBufPool, page_size: PageSize) -> Self {
        Self::with_pool_and_shards(pool, page_size, DEFAULT_PAGE_CACHE_SHARDS)
    }

    fn with_pool_and_shards(pool: PageBufPool, page_size: PageSize, shard_count: usize) -> Self {
        let flat_capacity = flat_slot_capacity_for_pool(pool.capacity());
        Self::with_pool_and_shards_and_flat_capacity(pool, page_size, shard_count, flat_capacity)
    }

    fn with_pool_and_shards_and_flat_capacity(
        pool: PageBufPool,
        page_size: PageSize,
        shard_count: usize,
        flat_capacity: usize,
    ) -> Self {
        let shard_count = normalize_page_cache_shard_count(shard_count);
        let shard_shift = 32 - shard_count.trailing_zeros();
        let shard_mask = shard_count - 1;
        let shards = (0..shard_count)
            .map(|_| Mutex::new(PageCacheShard::new()))
            .collect::<Vec<_>>()
            .into_boxed_slice();

        Self {
            flat_slots: FlatPageSlots::new(flat_capacity),
            shards,
            shards_dirty: AtomicBool::new(false),
            image_epoch: AtomicU64::new(0),
            shard_mask,
            shard_shift,
            overflow_clean_probe_cursor: AtomicUsize::new(0),
            cache_page_budget: AtomicUsize::new(usize::MAX),
            pool,
            page_size: AtomicU32::new(page_size.get()),
            fast_array: None,
            use_fast_path: AtomicBool::new(false),
            eviction_policy_enabled: AtomicBool::new(false),
            eviction_policy: Mutex::new(PageCacheEvictionTracker::default()),
            peak_cached_pages: AtomicUsize::new(0),
            // A freshly built cache has not left single-connection mode, so the
            // peak starts out exact and only ever degrades.
            peak_is_exact: AtomicBool::new(true),
            #[cfg(test)]
            diagnostic_snapshot_calls: AtomicU64::new(0),
            #[cfg(test)]
            reconstructed_victim_scan_calls: AtomicU64::new(0),
            in_flight_reads: Mutex::new(HashMap::with_hasher(
                foldhash::fast::FixedState::default(),
            )),
            #[cfg(feature = "evalue-eviction")]
            evalue_evictor: crate::evalue_eviction::EValueEvictor::new(),
            #[cfg(feature = "evalue-eviction")]
            evalue_accesses_since_tick: AtomicU64::new(0),
        }
    }

    /// Enable the single-connection fast path (bd-fzr07).
    ///
    /// Once enabled, all page operations will use the flat array instead of
    /// the sharded cache. Switching into fast-path mode performs a cold reset
    /// of every cache tier so that hidden pages from a previous mode cannot
    /// later reappear and overwrite newer data.
    pub fn enable_fast_path(&mut self) {
        // Entering single-connection mode does not retroactively measure the
        // sharded period this cache just came from, so the accumulated peak
        // stays a lower bound. Only `reset_peak_residency` can start an exact
        // window, because only it establishes a window that begins here.
        self.peak_is_exact.store(false, Ordering::Relaxed);
        if self.fast_array.is_none() {
            self.fast_array = Some(Mutex::new(FastPageArray::new()));
        }
        if !self.use_fast_path.load(Ordering::Relaxed) {
            if let Some(ref fast) = self.fast_array {
                fast.lock().cold_reset();
            }
            self.flat_slots.clear();
            if self.shards_dirty.swap(false, Ordering::AcqRel) {
                for shard in self.shards.iter() {
                    shard.lock().clear();
                }
            }
            self.clear_eviction_history();
        }
        self.use_fast_path.store(true, Ordering::Release);
    }

    /// Disable the fast path and switch back to sharded cache.
    ///
    /// Switching out of fast-path mode is a cold reset: fast-array residents
    /// are not migrated into the sharded cache, and keeping them hidden would
    /// only waste memory and risk stale pages surfacing after later mode
    /// changes.
    pub fn disable_fast_path(&mut self) {
        // Residency is no longer observed under a single admission lock, so the
        // peak becomes a sampled lower bound from here on. Say so permanently
        // rather than letting a later exact-looking read imply a proof.
        self.peak_is_exact.store(false, Ordering::Relaxed);
        if self.use_fast_path.load(Ordering::Relaxed) {
            if let Some(ref fast) = self.fast_array {
                fast.lock().cold_reset();
            }
            self.flat_slots.clear();
            if self.shards_dirty.swap(false, Ordering::AcqRel) {
                for shard in self.shards.iter() {
                    shard.lock().clear();
                }
            }
            self.clear_eviction_history();
        }
        self.use_fast_path.store(false, Ordering::Release);
    }

    /// Check if fast path is enabled.
    #[inline]
    pub fn is_fast_path_enabled(&self) -> bool {
        self.use_fast_path.load(Ordering::Relaxed)
    }

    /// Set the live resident-page target without restricting transaction
    /// staging allocations. The caller has already converted KiB to pages.
    /// Low-level constructors leave this target unbounded; SQL connection
    /// bootstrap explicitly applies its default after opening the pager.
    ///
    /// Clean pool-backed pages can be reclaimed during a read of another page.
    /// Dirty pages and pages with outstanding miss reads are retained. Trimming
    /// runs again after publication, writeback, or a read completing or cancelling.
    /// A zero target allows transient reads and retains no eligible pages.
    pub fn set_cache_page_budget(&self, page_budget: usize) {
        // Rebuild only the existing policy's bounded history. This is a cold
        // resize operation, not a resident-page reconstruction on admission.
        let capacity = page_budget.min(self.pool.capacity()).max(1);
        let mut tracker = self.eviction_policy.lock();
        let policy = match tracker.policy() {
            PageCacheEvictionPolicy::Arbitrary => PageCacheEvictionPolicy::Arbitrary,
            PageCacheEvictionPolicy::S3Fifo(_) => {
                PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(capacity))
            }
            PageCacheEvictionPolicy::Arc(_) => {
                PageCacheEvictionPolicy::Arc(ArcEvictionConfig::new(capacity))
            }
            PageCacheEvictionPolicy::S3FifoAdaptive(_) => {
                PageCacheEvictionPolicy::S3FifoAdaptive(S3FifoConfig::new(capacity))
            }
        };
        *tracker = PageCacheEvictionTracker::from_policy(policy);
        self.eviction_policy_enabled.store(
            !matches!(policy, PageCacheEvictionPolicy::Arbitrary),
            Ordering::Release,
        );
        // Concurrent setters publish the policy and target under this same
        // existing lock; an older setter cannot install its policy after a
        // newer setter has published a different target.
        self.cache_page_budget.store(page_budget, Ordering::Release);
        drop(tracker);
        self.trim_to_page_budget();
    }

    /// Requested resident-page target, distinct from [`PageBufPool::capacity`].
    #[must_use]
    pub fn cache_page_budget(&self) -> usize {
        self.cache_page_budget.load(Ordering::Acquire)
    }

    /// Count the active representation without constructing diagnostics.
    /// The common fast-array and flat-only cases are O(1); overflow adds one
    /// short lock per configured shard, whose count is bounded at creation.
    fn budget_resident_pages(&self) -> usize {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            return fast.lock().len();
        }
        let flat = self.flat_slots.len();
        if self.shards_dirty.load(Ordering::Acquire) {
            flat + self
                .shards
                .iter()
                .map(|shard| shard.lock().len())
                .sum::<usize>()
        } else {
            flat
        }
    }

    fn trim_to_page_budget(&self) {
        let budget = self.cache_page_budget();
        // bd-cea9i: an unbounded budget can never be exceeded; skip the
        // (possibly locking) residency count entirely so connections that
        // never set PRAGMA cache_size pay no per-admission trim overhead.
        if budget == usize::MAX {
            return;
        }
        if self.budget_resident_pages() <= budget {
            return;
        }
        let excess = self
            .budget_resident_pages()
            .saturating_sub(self.cache_page_budget());
        // Bound work to this observed excess even if another thread keeps
        // admitting pages. Every admission retries after releasing its tier
        // lock, and no dirty entry is discarded to satisfy the target.
        for _ in 0..excess {
            // Serialize this check with the removal: two overlapping trims
            // that observe one page over budget should evict only one page.
            let flights = self.in_flight_reads.lock();
            if self.budget_resident_pages() <= self.cache_page_budget()
                || self.take_clean_entry_outside_flights(&flights).is_none()
            {
                break;
            }
        }
    }

    /// Set the eviction policy used by [`Self::evict_any`].
    pub fn set_eviction_policy(&self, policy: PageCacheEvictionPolicy) {
        *self.eviction_policy.lock() = PageCacheEvictionTracker::from_policy(policy);
        self.eviction_policy_enabled.store(
            !matches!(policy, PageCacheEvictionPolicy::Arbitrary),
            Ordering::Release,
        );
    }

    /// Return the current eviction policy.
    #[must_use]
    pub fn eviction_policy(&self) -> PageCacheEvictionPolicy {
        self.eviction_policy.lock().policy()
    }

    #[inline]
    fn eviction_tracking_enabled(&self) -> bool {
        self.eviction_policy_enabled.load(Ordering::Relaxed)
    }

    #[inline]
    fn record_eviction_access(&self, page_no: PageNumber) {
        if self.eviction_tracking_enabled() {
            self.eviction_policy.lock().record_access(page_no);
        }
        #[cfg(feature = "evalue-eviction")]
        self.evalue_record_access(page_no);
    }

    #[inline]
    fn record_eviction_admit(&self, page_no: PageNumber) {
        if self.eviction_tracking_enabled() {
            self.eviction_policy.lock().record_admit(page_no);
        }
        #[cfg(feature = "evalue-eviction")]
        self.evalue_record_access(page_no);
    }

    #[inline]
    fn forget_eviction_page(&self, page_no: PageNumber) {
        if self.eviction_tracking_enabled() {
            self.eviction_policy.lock().forget(page_no);
        }
        #[cfg(feature = "evalue-eviction")]
        self.evalue_evictor.forget(page_no);
    }

    #[inline]
    fn clear_eviction_history(&self) {
        if self.eviction_tracking_enabled() {
            self.eviction_policy.lock().clear_history();
        }
        #[cfg(feature = "evalue-eviction")]
        self.evalue_evictor.clear();
    }

    /// Feed an access into the e-value evictor and perform periodic decay.
    ///
    /// Only compiled in when the `evalue-eviction` feature is enabled.
    #[cfg(feature = "evalue-eviction")]
    #[inline]
    fn evalue_record_access(&self, page_no: PageNumber) {
        self.evalue_evictor.record_access(page_no);
        let observed = self
            .evalue_accesses_since_tick
            .fetch_add(1, Ordering::Relaxed);
        if observed + 1 >= crate::evalue_eviction::DEFAULT_TICK_INTERVAL {
            self.evalue_accesses_since_tick.store(0, Ordering::Relaxed);
            self.evalue_evictor.tick();
        }
    }

    /// Query the Ville p-value for a page tracked by the e-value evictor.
    ///
    /// Returns `1.0` for untracked pages (no evidence against the null).
    /// Only available when the `evalue-eviction` feature is enabled.
    #[cfg(feature = "evalue-eviction")]
    #[must_use]
    pub fn evalue_ville_pvalue(&self, page_no: PageNumber) -> f64 {
        self.evalue_evictor.ville_pvalue(page_no)
    }

    /// Pick the lowest-e candidate according to the e-value evictor.
    ///
    /// Returns `None` if `candidates` is empty. Untracked candidates are
    /// treated as if they had the initial e-value (the null boundary).
    /// Only available when the `evalue-eviction` feature is enabled.
    #[cfg(feature = "evalue-eviction")]
    #[must_use]
    pub fn evalue_choose_victim(&self, candidates: &[PageNumber]) -> Option<PageNumber> {
        self.evalue_evictor.choose_victim(candidates)
    }

    /// Access the underlying `EValueEvictor` for inspection or test hooks.
    #[cfg(feature = "evalue-eviction")]
    #[must_use]
    pub fn evalue_evictor(&self) -> &crate::evalue_eviction::EValueEvictor {
        &self.evalue_evictor
    }

    fn note_page_access_without_metrics(&self, page_no: PageNumber) {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if let Some(entry) = fast.lock().pages.get(idx) {
                entry.record_access();
            }
            return;
        }

        if let Some(slot_idx) = self.flat_slots.find_slot(page_no)
            && let Some(slot) = self.flat_slots.get_slot(slot_idx)
        {
            let guard = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) == page_no.get()
                && let Some(ref entry) = *guard
            {
                entry.record_access();
                return;
            }
        }

        let idx = self.shard_index(page_no);
        if let Some(entry) = self.shards[idx].lock().pages.get(&page_no) {
            entry.record_access();
        }
    }

    fn mark_page_clean_if_snapshot(&self, page_no: PageNumber, snapshot: &PageWriteSnapshot) {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let idx = FastPageArray::pgno_to_idx(page_no);
            if let Some(entry) = fast.lock().pages.get(idx)
                && entry.matches_write_snapshot(snapshot)
            {
                entry.mark_clean();
            }
            self.trim_to_page_budget();
            return;
        }

        if let Some(slot_idx) = self.flat_slots.find_slot(page_no)
            && let Some(slot) = self.flat_slots.get_slot(slot_idx)
        {
            let guard = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) == page_no.get()
                && let Some(ref entry) = *guard
                && entry.matches_write_snapshot(snapshot)
            {
                entry.mark_clean();
                drop(guard);
                self.trim_to_page_budget();
                return;
            }
        }

        let idx = self.shard_index(page_no);
        if let Some(entry) = self.shards[idx].lock().pages.get(&page_no)
            && entry.matches_write_snapshot(snapshot)
        {
            entry.mark_clean();
        }
        self.trim_to_page_budget();
    }

    fn page_write_snapshot(&self, page_no: PageNumber) -> Option<PageWriteSnapshot> {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let mut fast = fast.lock();
            let entry = fast.pages.get_mut(FastPageArray::pgno_to_idx(page_no))?;
            return Some(entry.page_write_snapshot());
        }

        if let Some(slot_idx) = self.flat_slots.find_slot(page_no)
            && let Some(slot) = self.flat_slots.get_slot(slot_idx)
        {
            let mut guard = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) == page_no.get()
                && let Some(ref mut entry) = *guard
            {
                self.flat_slots.hits.fetch_add(1, Ordering::Relaxed);
                return Some(entry.page_write_snapshot());
            }
        }

        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        shard.hits = shard.hits.saturating_add(1);
        let entry = shard.pages.get_mut(&page_no)?;
        Some(entry.page_write_snapshot())
    }

    fn claim_in_flight_read(&self, page_no: PageNumber) -> InFlightReadRole<'_> {
        let mut in_flight = self.in_flight_reads.lock();
        if let Some(flight) = in_flight.get(&page_no) {
            flight.followers.fetch_add(1, Ordering::Relaxed);
            return InFlightReadRole::Follower(Arc::clone(flight));
        }

        let flight = Arc::new(InFlightPageRead::new());
        in_flight.insert(page_no, Arc::clone(&flight));
        drop(in_flight);
        InFlightReadRole::Leader(InFlightReadLeader {
            cache: self,
            page_no,
            flight,
            finished: false,
        })
    }

    /// Remove an obsolete overflow copy after the authoritative insertion was
    /// admitted into the flat tier. This preserves the one-resident-image
    /// invariant across tombstone reuse and probe-chain contraction.
    fn remove_overflow_duplicate(&self, page_no: PageNumber) -> bool {
        let idx = self.shard_index(page_no);
        self.shards[idx].lock().remove(page_no)
    }

    /// Insert one authoritative cache image while preserving the invariant
    /// that a page resides in exactly one storage tier.
    fn insert_tiered(&self, page_no: PageNumber, buf: PageBuf, dirty: bool) -> bool {
        // Serialize every insertion through the page's overflow shard. The
        // flat table uses open addressing: without this keyed serialization,
        // two inserters can select different available slots for the same page
        // while a tombstone is created between their probes and CASes. Keeping
        // the shard lock across flat admission also makes overflow cleanup and
        // fallback publication one atomic tier-selection decision.
        let shard_idx = self.shard_index(page_no);
        let mut shard = self.shards[shard_idx].lock();
        let try_flat = |buf| {
            if dirty {
                self.flat_slots.try_insert_dirty(page_no, buf)
            } else {
                self.flat_slots.try_insert(page_no, buf)
            }
        };

        match try_flat(buf) {
            Ok(is_new) => {
                let duplicate_removed = shard.remove(page_no);
                is_new && !duplicate_removed
            }
            Err(buf) => {
                let admitted = shard.insert_with_dirty_state(page_no, buf, dirty);
                self.shards_dirty.store(true, Ordering::Release);
                admitted
            }
        }
    }

    /// Admit a clean miss-fill image only while the page is still absent
    /// from both storage tiers (GH #197).
    ///
    /// The read-miss path drops every cache lock during its VFS read, so a
    /// writer can install a **newer** image for the same page while the miss
    /// I/O is in flight. Unconditionally inserting the miss result would
    /// overwrite that newer resident image — including a dirty one, silently
    /// losing the write. Under the same per-page shard serialization used by
    /// [`Self::insert_tiered`], this checks residency first and discards the
    /// stale miss-fill when the page reappeared.
    ///
    /// Returns `true` if the miss-fill was admitted.
    fn insert_tiered_if_absent_entry(&self, page_no: PageNumber, entry: CachedPageEntry) -> bool {
        if self.use_fast_path.load(Ordering::Acquire)
            && let Some(ref fast) = self.fast_array
        {
            // Fast-path reads never consult the flat/sharded tiers. Keep the
            // absence check and insertion under the same array lock so a
            // newer writer image that arrives during VFS I/O wins atomically
            // over this stale miss-fill (GH #197).
            let mut fast = fast.lock();
            if fast.contains(page_no) {
                return false;
            }
            let admitted = fast.insert_entry(page_no, entry);
            // Observe residency under the same lock the admission took, which
            // is what makes the fast-path peak a true maximum rather than a
            // sample taken between admissions.
            let resident = fast.len();
            drop(fast);
            self.observe_residency(resident);
            return admitted;
        }

        let shard_idx = self.shard_index(page_no);
        let mut shard = self.shards[shard_idx].lock();
        if shard.pages.contains_key(&page_no) || self.flat_slots.contains_stable(page_no) {
            // A newer resident image won the race; the stale miss-fill loses.
            return false;
        }
        match self.flat_slots.try_insert_entry(page_no, entry) {
            Ok(is_new) => {
                let duplicate_removed = shard.remove(page_no);
                is_new && !duplicate_removed
            }
            Err(entry) => {
                let admitted = shard.insert_entry(page_no, entry);
                self.shards_dirty.store(true, Ordering::Release);
                admitted
            }
        }
    }

    /// Select the shard index for a given page number.
    ///
    /// Uses multiplicative hashing with the golden ratio constant for good
    /// distribution of sequential page numbers.
    #[inline]
    fn shard_index(&self, page_no: PageNumber) -> usize {
        Self::shard_index_for(page_no, self.shard_shift, self.shard_mask)
    }

    #[inline]
    fn shard_index_for(page_no: PageNumber, shard_shift: u32, shard_mask: usize) -> usize {
        let hash = page_no.get().wrapping_mul(GOLDEN_RATIO_32);
        (hash >> shard_shift) as usize & shard_mask
    }

    /// Number of configured partitions in the overflow shard map.
    #[must_use]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    fn resident_pages(&self) -> Vec<PageNumber> {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            return fast.lock().resident_pages();
        }

        let mut residents = self.flat_slots.resident_pages();
        for shard in self.shards.iter() {
            residents.extend(shard.lock().resident_pages());
        }
        residents
    }

    /// Access the underlying page pool.
    pub fn pool(&self) -> &PageBufPool {
        &self.pool
    }

    /// Record a residency observation, keeping the running maximum.
    #[inline]
    fn observe_residency(&self, resident: usize) {
        // Relaxed is sufficient: this is a monotone maximum over a value that
        // is already only meaningful as an aggregate, and no other state is
        // published through it.
        let mut peak = self.peak_cached_pages.load(Ordering::Relaxed);
        while resident > peak {
            match self.peak_cached_pages.compare_exchange_weak(
                peak,
                resident,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => peak = observed,
            }
        }
    }

    /// High-water residency evidence for this cache.
    ///
    /// See [`PageCachePeakSnapshot`] for what `exact` means and why it is not
    /// optional context.
    #[must_use]
    pub fn peak_snapshot(&self) -> PageCachePeakSnapshot {
        // Fold in the current residency so a caller that never took a full
        // snapshot still sees at least where the cache stands now.
        self.observe_residency(self.len());
        PageCachePeakSnapshot {
            peak_cached_pages: self.peak_cached_pages.load(Ordering::Relaxed),
            exact: self.peak_is_exact.load(Ordering::Relaxed)
                && self.use_fast_path.load(Ordering::Relaxed),
            pool_capacity: self.pool.capacity(),
            page_size_bytes: self.page_size().as_usize(),
        }
    }

    /// Reset the high-water mark, establishing a new measurement window.
    ///
    /// A bounded operation calls this immediately before it starts so the peak
    /// it later reads describes that operation and not the process history.
    /// A reset is the one operation that can restore exactness, because it
    /// starts a window here: if the cache is in single-connection mode now,
    /// every admission for the rest of the window is observed under the
    /// admission lock, so the window's peak is a true maximum regardless of
    /// what the cache did before.
    pub fn reset_peak_residency(&self) {
        // Order matters: mark the window's exactness from the mode in force
        // before publishing the new baseline, so a concurrent reader can never
        // pair a fresh baseline with a stale exactness claim.
        self.peak_is_exact.store(
            self.use_fast_path.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        self.peak_cached_pages.store(self.len(), Ordering::Relaxed);
    }

    /// Total number of pages across all shards (or fast array if enabled).
    ///
    /// Note: This acquires all shard locks briefly. For hot-path metrics,
    /// prefer `metrics_snapshot()` which aggregates all counters atomically.
    pub fn len(&self) -> usize {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            return fast.lock().len();
        }
        // Flat slots (bd-eorms) + overflow shards
        self.flat_slots.len() + self.shards.iter().map(|s| s.lock().len()).sum::<usize>()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            return fast.lock().len() == 0;
        }
        self.flat_slots.len() == 0 && self.shards.iter().all(|s| s.lock().pages.is_empty())
    }

    /// Check if a page is present in the cache.
    #[inline]
    pub fn contains(&self, page_no: PageNumber) -> bool {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            return fast.lock().contains(page_no);
        }
        // Flat slots first (lock-free probe), then overflow shard
        if self.flat_slots.contains(page_no) {
            return true;
        }
        let idx = self.shard_index(page_no);
        self.shards[idx].lock().contains(page_no)
    }

    /// Retrieve a page from the cache.
    ///
    /// Returns `None` if the page is not cached. The returned slice is valid
    /// only while the internal lock is held, so this method returns owned data
    /// via a callback pattern for safety.
    ///
    /// For zero-copy access, use `with_page()` instead.
    #[inline]
    pub fn get(&self, page_no: PageNumber) -> Option<Vec<u8>> {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let result = fast.lock().get(page_no).map(|s| s.to_vec());
            if result.is_some() {
                self.record_eviction_access(page_no);
            }
            return result;
        }
        // Flat slots (bd-eorms) — lock-free probe, per-slot Mutex on hit
        if let Some(data) = self.flat_slots.get_copy(page_no) {
            self.record_eviction_access(page_no);
            return Some(data);
        }
        // Overflow shard
        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        let result = shard.get(page_no).map(|slice| slice.to_vec());
        drop(shard);
        if result.is_some() {
            self.record_eviction_access(page_no);
        }
        result
    }

    /// Access a cached page via a callback (zero-copy pattern).
    ///
    /// The callback receives a reference to the page data. Returns `None` if
    /// the page is not cached.
    #[inline]
    pub fn with_page<R>(&self, page_no: PageNumber, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let result = fast.lock().get(page_no).map(f);
            if result.is_some() {
                self.record_eviction_access(page_no);
            }
            return result;
        }
        // Flat slots (bd-eorms) — find_slot is lock-free; data Mutex on hit only
        if let Some(slot_idx) = self.flat_slots.find_slot(page_no)
            && let Some(slot) = self.flat_slots.get_slot(slot_idx)
        {
            let guard = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) == page_no.get()
                && let Some(ref buf) = *guard
            {
                self.flat_slots.hits.fetch_add(1, Ordering::Relaxed);
                let result = f(buf.as_slice());
                drop(guard);
                self.record_eviction_access(page_no);
                return Some(result);
            }
            // Data cleared between probe and lock (rare race). Fall through.
        }
        // Overflow shard
        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        let result = shard.get(page_no).map(f);
        drop(shard);
        if result.is_some() {
            self.record_eviction_access(page_no);
        }
        result
    }

    /// Access a cached page mutably via a callback.
    #[inline]
    pub fn with_page_mut<R>(
        &self,
        page_no: PageNumber,
        f: impl FnOnce(&mut [u8]) -> R,
    ) -> Option<R> {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let result = fast.lock().get_mut(page_no).map(f);
            if result.is_some() {
                self.record_eviction_access(page_no);
            }
            return result;
        }
        // Flat slots (bd-eorms)
        if let Some(slot_idx) = self.flat_slots.find_slot(page_no)
            && let Some(slot) = self.flat_slots.get_slot(slot_idx)
        {
            let mut guard = slot.data.lock();
            if slot.pgno.load(Ordering::Acquire) == page_no.get()
                && let Some(ref mut buf) = *guard
            {
                self.flat_slots.hits.fetch_add(1, Ordering::Relaxed);
                let result = f(buf.as_mut_slice());
                drop(guard);
                self.record_eviction_access(page_no);
                return Some(result);
            }
        }
        // Overflow shard
        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        let result = shard.get_mut(page_no).map(f);
        drop(shard);
        if result.is_some() {
            self.record_eviction_access(page_no);
        }
        result
    }

    /// Read a page from a VFS file (or another [`PageFileRead`] source) into
    /// the cache.
    ///
    /// If the page is already cached, returns the cached data via the callback.
    /// Otherwise, acquires a buffer from the pool, reads from VFS, caches it,
    /// and returns via the callback.
    pub async fn read_page<R>(
        &self,
        cx: &Cx,
        file: &impl PageFileRead,
        page_no: PageNumber,
        f: impl FnOnce(&[u8]) -> R,
    ) -> Result<R> {
        let mut callback = Some(f);
        loop {
            if let Some(result) = self.with_page(page_no, |data| {
                callback.take().expect("page callback used once")(data)
            }) {
                return Ok(result);
            }

            match self.claim_in_flight_read(page_no) {
                InFlightReadRole::Follower(flight) => {
                    tracing::debug!(page = page_no.get(), "page-cache read coalesced");
                    flight.wait().await;
                }
                InFlightReadRole::Leader(mut leader) => {
                    // A resident page can appear between the first cache probe
                    // and flight election. Re-check before issuing disk I/O.
                    if let Some(result) = self.with_page(page_no, |data| {
                        callback.take().expect("page callback used once")(data)
                    }) {
                        leader.finish();
                        return Ok(result);
                    }

                    self.flat_slots.misses.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(page = page_no.get(), "page-cache read dispatch");
                    let page_size = self.page_size();
                    let mut buf = self.pool.acquire_for_read()?;
                    let offset = page_offset(page_no, page_size);
                    let bytes_read = file.read_page_bytes(cx, buf.as_mut_slice(), offset).await?;
                    if bytes_read < page_size.as_usize() {
                        return Err(FrankenError::DatabaseCorrupt {
                            detail: format!(
                                "short read fetching page {page}: got {bytes_read} of {page_size}",
                                page = page_no.get(),
                                page_size = page_size.as_usize()
                            ),
                        });
                    }

                    let (shared, permit) = buf.into_shared_with_permit();
                    if self.insert_tiered_if_absent_entry(
                        page_no,
                        CachedPageEntry::new_shared(Arc::clone(&shared), permit),
                    ) {
                        self.note_page_access_without_metrics(page_no);
                        self.record_eviction_admit(page_no);
                        let result = callback.take().expect("page callback used once")(&shared);
                        leader.finish();
                        return Ok(result);
                    }
                    tracing::debug!(page = page_no.get(), "page-cache read complete");

                    // The VFS image can become stale while the async read is
                    // in flight. If a writer installed a newer resident page,
                    // `insert_tiered_if_absent_entry` deliberately rejected this
                    // miss-fill. Resolve the callback from the authoritative
                    // cache image after that race, never from the unadmitted
                    // buffer that just came back from storage.
                    if let Some(result) = self.with_page(page_no, |data| {
                        callback.take().expect("page callback used once")(data)
                    }) {
                        leader.finish();
                        return Ok(result);
                    }
                }
            }
        }
    }

    /// Read a page from a VFS file (or [`PageFileRead`]) into the cache and
    /// return its shared immutable `Arc<[u8]>` directly without copying into a
    /// `Vec<u8>` or allocating a second `Arc<[u8]>` (GH #525).
    pub async fn read_page_shared(
        &self,
        cx: &Cx,
        file: &impl PageFileRead,
        page_no: PageNumber,
    ) -> Result<Arc<[u8]>> {
        loop {
            if let Some(shared) = self.get_shared_bytes(page_no) {
                return Ok(shared);
            }

            match self.claim_in_flight_read(page_no) {
                InFlightReadRole::Follower(flight) => {
                    tracing::debug!(page = page_no.get(), "page-cache read coalesced");
                    flight.wait().await;
                }
                InFlightReadRole::Leader(mut leader) => {
                    if let Some(shared) = self.get_shared_bytes(page_no) {
                        leader.finish();
                        return Ok(shared);
                    }

                    self.flat_slots.misses.fetch_add(1, Ordering::Relaxed);
                    tracing::debug!(page = page_no.get(), "page-cache read dispatch");
                    let page_size = self.page_size();
                    let mut buf = self.pool.acquire_for_read()?;
                    let offset = page_offset(page_no, page_size);
                    let bytes_read = file.read_page_bytes(cx, buf.as_mut_slice(), offset).await?;
                    if bytes_read < page_size.as_usize() {
                        return Err(FrankenError::DatabaseCorrupt {
                            detail: format!(
                                "short read fetching page {page}: got {bytes_read} of {page_size}",
                                page = page_no.get(),
                                page_size = page_size.as_usize()
                            ),
                        });
                    }

                    let (shared, permit) = buf.into_shared_with_permit();
                    if self.insert_tiered_if_absent_entry(
                        page_no,
                        CachedPageEntry::new_shared(Arc::clone(&shared), permit),
                    ) {
                        self.note_page_access_without_metrics(page_no);
                        self.record_eviction_admit(page_no);
                        leader.finish();
                        return Ok(shared);
                    }
                    tracing::debug!(page = page_no.get(), "page-cache read complete");

                    if let Some(authoritative) = self.get_shared_bytes(page_no) {
                        leader.finish();
                        return Ok(authoritative);
                    }
                }
            }
        }
    }

    /// Write a cached page out to a VFS file.
    pub async fn write_page(
        &self,
        cx: &Cx,
        file: &impl VfsFile,
        page_no: PageNumber,
    ) -> Result<()> {
        let Some(snapshot) = self.page_write_snapshot(page_no) else {
            return Err(FrankenError::internal(format!(
                "page {page_no} not in cache"
            )));
        };
        let offset = page_offset(page_no, self.page_size());
        file.write(cx, snapshot.page.as_bytes(), offset).await?;
        self.mark_page_clean_if_snapshot(page_no, &snapshot);
        self.record_eviction_access(page_no);
        Ok(())
    }

    /// Insert a fresh (zeroed) page into the cache.
    ///
    /// The callback receives a mutable reference to populate the page.
    pub fn insert_fresh<R>(
        &self,
        page_no: PageNumber,
        f: impl FnOnce(&mut [u8]) -> R,
    ) -> Result<R> {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let mut arr = fast.lock();
            let mut buf = self.pool.acquire()?;
            buf.as_mut_slice().fill(0);
            let result = f(buf.as_mut_slice());
            let admitted_new = arr.insert(page_no, buf);
            if let Some(entry) = arr.pages.get_mut(FastPageArray::pgno_to_idx(page_no)) {
                entry.mark_dirty();
                entry.record_access();
            }
            let resident = arr.len();
            drop(arr);
            self.observe_residency(resident);
            if admitted_new {
                self.record_eviction_admit(page_no);
            } else {
                self.record_eviction_access(page_no);
            }
            self.trim_to_page_budget();
            return Ok(result);
        }

        // Allocate and zero the buffer, call f, then insert into flat slots.
        let mut buf = self.pool.acquire()?;
        buf.as_mut_slice().fill(0);
        let result = f(buf.as_mut_slice());
        let admitted_new = self.insert_tiered(page_no, buf, true);
        self.note_page_access_without_metrics(page_no);
        if admitted_new {
            self.record_eviction_admit(page_no);
        } else {
            self.record_eviction_access(page_no);
        }
        self.trim_to_page_budget();
        Ok(result)
    }

    /// Directly insert an existing `PageBuf` into the cache.
    pub fn insert_buffer(&self, page_no: PageNumber, buf: PageBuf) {
        self.insert_buffer_with_post_install(page_no, buf, || {});
    }

    #[inline]
    fn insert_buffer_with_post_install(
        &self,
        page_no: PageNumber,
        buf: PageBuf,
        post_install: impl FnOnce(),
    ) {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let (admitted_new, resident) = {
                let mut arr = fast.lock();
                let admitted_new = arr.insert(page_no, buf);
                (admitted_new, arr.len())
            };
            self.observe_residency(resident);
            // `FastPageArray::insert` constructs a clean entry. Do not
            // reacquire the array lock to mark by page number: a newer
            // dirty replacement may have won between those two critical
            // sections, and cleaning it would silently lose dirty state.
            post_install();
            if admitted_new {
                self.record_eviction_admit(page_no);
            } else {
                self.record_eviction_access(page_no);
            }
            // bd-cea9i: `resident` is already known from the insert above;
            // only trim when actually over budget, avoiding a redundant
            // fast-array lock in the common under-budget case (trim would
            // early-return anyway when resident <= budget).
            if resident > self.cache_page_budget() {
                self.trim_to_page_budget();
            }
            return;
        }
        // Flat slots first; overflow to shard.
        let admitted_new = self.insert_tiered(page_no, buf, false);
        // `insert_tiered(..., false)` atomically installs the clean state with
        // the buffer. As above, a later page-number-only clean operation would
        // be allowed to target a different, newer cache image.
        post_install();
        if admitted_new {
            self.record_eviction_admit(page_no);
        } else {
            self.record_eviction_access(page_no);
        }
        self.trim_to_page_budget();
    }

    /// Evict a specific page from the cache.
    pub fn evict(&self, page_no: PageNumber) -> bool {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let removed = fast.lock().remove(page_no);
            if removed {
                self.remove_overflow_duplicate(page_no);
                self.forget_eviction_page(page_no);
            }
            return removed;
        }
        // Try flat slots first, then overflow shard.
        if self.flat_slots.remove(page_no) {
            self.remove_overflow_duplicate(page_no);
            self.forget_eviction_page(page_no);
            return true;
        }
        let idx = self.shard_index(page_no);
        let removed = self.shards[idx].lock().remove(page_no);
        if removed {
            self.forget_eviction_page(page_no);
        }
        removed
    }

    /// Take a specific page only if its resident cache image is still clean
    /// and its buffer belongs to this cache's pool.
    ///
    /// Each storage tier rechecks dirtiness while holding the same lock that
    /// protects removal. Shared [`PageData`] snapshots remain valid because
    /// they own an independent `Arc<[u8]>`; evicting the cache's `PageBuf`
    /// cannot invalidate an already-published snapshot.
    ///
    /// `seen_in_flat_slot` is the flat slot an eviction walk read `page_no`
    /// from; the flat tier then checks that slot before probing for the page.
    fn take_clean_entry_at(
        &self,
        page_no: PageNumber,
        seen_in_flat_slot: Option<usize>,
    ) -> Option<CachedPageEntry> {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let mut fast = fast.lock();
            let idx = FastPageArray::pgno_to_idx(page_no);
            let clean = fast
                .pages
                .get(idx)
                .is_some_and(|entry| !entry.is_dirty() && entry.returns_to_pool(&self.pool));
            let entry = clean.then(|| fast.take(page_no)).flatten();
            drop(fast);
            if let Some(entry) = entry {
                self.forget_eviction_page(page_no);
                return Some(entry);
            }
            return None;
        }

        let overflow_idx = self.shard_index(page_no);
        {
            let mut shard = self.shards[overflow_idx].lock();
            if shard.pages.contains_key(&page_no) {
                if self.flat_slots.contains_stable(page_no) {
                    // A duplicate violates the tier invariant. Refuse to
                    // remove either image and accidentally expose the other;
                    // the next authoritative insertion collapses it.
                    return None;
                }

                let clean = shard.pages.get(&page_no).is_some_and(|entry| {
                    !entry.is_dirty() && entry.returns_to_pool(&self.pool)
                });
                if !clean {
                    return None;
                }
                let entry = shard
                    .pages
                    .remove(&page_no)
                    .expect("clean overflow cache entry must still be present");
                shard.evictions = shard.evictions.saturating_add(1);
                drop(shard);
                self.forget_eviction_page(page_no);
                return Some(entry);
            }
        }

        let taken = match seen_in_flat_slot {
            Some(idx) => self
                .flat_slots
                .take_if_clean_seen_in_slot(idx, page_no, &self.pool),
            None => self.flat_slots.take_if_clean_from_pool(page_no, &self.pool),
        };
        if let Some(entry) = taken {
            self.forget_eviction_page(page_no);
            return Some(entry);
        }
        None
    }

    #[cfg(any(test, feature = "bench-internals"))]
    fn take_clean_buffer_at(
        &self,
        page_no: PageNumber,
        seen_in_flat_slot: Option<usize>,
    ) -> Option<PageBuf> {
        self.take_clean_entry_at(page_no, seen_in_flat_slot)
            .map(CachedPageEntry::into_page_buf)
    }

    #[cfg(test)]
    fn take_clean_buffer_from_flat_slots(
        &self,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, PageBuf)> {
        self.take_clean_entry_from_flat_slots(eligible)
            .map(|(page_no, entry)| (page_no, entry.into_page_buf()))
    }

    /// Walk the flat tier's occupied slots from its persistent eviction
    /// cursor and atomically reclaim the first eligible clean entry.
    fn take_clean_entry_from_flat_slots(
        &self,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        let start = self
            .flat_slots
            .eviction_cursor
            .fetch_add(1, Ordering::Relaxed);
        self.flat_slots
            .find_map_occupied_from(start, |idx, page_no| {
                if !eligible(page_no) {
                    return None;
                }
                let entry = self.take_clean_entry_at(page_no, Some(idx))?;
                self.flat_slots
                    .eviction_cursor
                    .store(idx.wrapping_add(1), Ordering::Relaxed);
                // The next eviction most likely takes the next occupied slot.
                // The full slot walk warmed it as a side effect (independent
                // loads running past the victim); the bitmap walk reaches it
                // through the bitmap word, so warm it here instead (lever FS1
                // v2: without this, rowid lookups ran 3-8% more cycles at
                // fewer instructions and cache misses).
                if let Some(next) = self.flat_slots.next_occupied_after(idx) {
                    self.flat_slots.prefetch_slot_lines(next);
                }
                Some((page_no, entry))
            })
    }

    /// Probe overflow shards in round-robin order and reclaim the first
    /// eligible clean entry without allocating a cache-wide snapshot.
    fn take_clean_entry_from_overflow(
        &self,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        let start = self
            .overflow_clean_probe_cursor
            .fetch_add(1, Ordering::Relaxed)
            & self.shard_mask;
        for offset in 0..self.shards.len() {
            let idx = start.wrapping_add(offset) & self.shard_mask;
            let mut shard = self.shards[idx].lock();
            let reclaimed =
                shard.take_any_clean_entry_from_pool(&self.pool, &self.flat_slots, &eligible);
            drop(shard);
            if let Some((page_no, entry)) = reclaimed {
                self.forget_eviction_page(page_no);
                return Some((page_no, entry));
            }
        }
        None
    }

    fn take_clean_entry_outside_flights(
        &self,
        flights: &InFlightReads,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        if flights.is_empty() {
            self.take_clean_entry_if(|_| true)
        } else {
            self.take_clean_entry_if(|page_no| !flights.contains_key(&page_no))
        }
    }

    fn take_clean_entry_if(
        &self,
        eligible: impl Fn(PageNumber) -> bool,
    ) -> Option<(PageNumber, CachedPageEntry)> {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let reclaimed = fast
                .lock()
                .take_any_clean_entry_from_pool(&self.pool, &eligible);
            if let Some((page_no, entry)) = reclaimed {
                self.remove_overflow_duplicate(page_no);
                self.forget_eviction_page(page_no);
                return Some((page_no, entry));
            }
            return None;
        }

        self.take_clean_entry_from_flat_slots(&eligible)
            .or_else(|| self.take_clean_entry_from_overflow(eligible))
    }

    /// Atomically remove and return one clean buffer from this cache's pool.
    ///
    /// This is the write-admission counterpart to [`Self::evict_any`]. It is
    /// intentionally fail-closed for dirty entries: transaction staging must
    /// never recover capacity by discarding an unpublished or unflushed page.
    /// The path is only used after the shared [`PageBufPool`] reaches its
    /// configured ceiling. Tier-local cursors avoid restarting from the same
    /// prefix and keep scans short when eligible residents are dense, without
    /// rebuilding and sorting a cache-wide diagnostic snapshot for every
    /// reclaimed buffer. Worst-case dirty, foreign-pool, duplicate, or sparse
    /// scans remain linear in the tier's backing-table extent or resident-map
    /// capacity. This capacity-recovery path also bypasses reconstructed
    /// eviction-policy selection because that requires a full resident-page
    /// walk; explicit [`Self::evict_any`] calls continue to honor the
    /// configured policy.
    fn take_clean_buffer_entry(&self) -> Option<(PageNumber, PageBuf)> {
        self.take_clean_buffer_outside_flights(&self.in_flight_reads.lock())
    }

    // The registration lock covers selection and removal of one victim. A
    // VFS read may have copied stale bytes while a writer installs newer
    // clean bytes in the cache (GH #197). Only that page is pinned until
    // its read completes or is cancelled.
    fn take_clean_buffer_outside_flights(
        &self,
        flights: &InFlightReads,
    ) -> Option<(PageNumber, PageBuf)> {
        self.take_clean_entry_outside_flights(flights)
            .map(|(page_no, entry)| (page_no, entry.into_page_buf()))
    }

    pub(crate) fn take_clean_buffer(&self) -> Option<PageBuf> {
        self.take_clean_buffer_entry().map(|(_, buffer)| buffer)
    }

    /// Return the saturated-cache victim together with its reusable buffer.
    ///
    /// This hidden adapter lets the GH #326 benchmark reinsert the exact same
    /// page number after every reclaim so its resident set and probe topology
    /// stay fixed. It is absent from default builds and is not a supported API.
    #[cfg(feature = "bench-internals")]
    #[doc(hidden)]
    #[must_use]
    pub fn take_clean_buffer_entry_for_bench(&self) -> Option<(PageNumber, PageBuf)> {
        self.take_clean_buffer_entry()
    }

    /// Reproduce the pre-GH-326 snapshot-and-sort reclaim algorithm.
    ///
    /// This benchmark-only adapter is intentionally control-flow equivalent to
    /// the production algorithm at `0696131c`, except that it retains the
    /// victim page number so the harness can reinsert the exact page after
    /// every measured reclaim. It is absent from default builds and must never
    /// be used as a production capacity-recovery path.
    #[cfg(feature = "bench-internals")]
    #[doc(hidden)]
    #[must_use]
    pub fn take_clean_buffer_entry_legacy_for_bench(&self) -> Option<(PageNumber, PageBuf)> {
        if let Some(preferred) = self.preferred_reconstructed_victim()
            && let Some(buffer) = self.take_clean_buffer_at(preferred, None)
        {
            return Some((preferred, buffer));
        }

        let mut candidates = self.page_snapshots();
        candidates.sort_unstable_by_key(|snapshot| (snapshot.access_count, snapshot.page_no.get()));
        candidates
            .into_iter()
            .filter(|snapshot| !snapshot.dirty)
            .find_map(|snapshot| {
                self.take_clean_buffer_at(snapshot.page_no, None)
                    .map(|buffer| (snapshot.page_no, buffer))
            })
    }

    /// Count overflow residents for a benchmark fixture invariant.
    #[cfg(feature = "bench-internals")]
    #[doc(hidden)]
    #[must_use]
    pub fn overflow_resident_count_for_bench(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }

    /// Evict one clean pool-backed cache page and return its buffer to the
    /// free list. Callers that immediately need the allocation should prefer
    /// `Self::take_clean_buffer` to avoid a free-list race.
    pub fn evict_clean_any(&self) -> bool {
        self.take_clean_buffer().is_some()
    }

    /// Exercise standalone dirty-cache writeback without blocking an executor
    /// worker.
    ///
    /// This is a low-level cache oracle, not a `SimplePager` capacity-recovery
    /// path. Writing a shared-cache image directly to the database would bypass
    /// WAL/journal durability, MVCC conflict validation, and publication
    /// ordering. Production pager recovery must therefore remain clean-only.
    ///
    /// Native tests dispatch the write through the caller's asupersync region;
    /// non-native tests execute the same image-safe write directly.
    #[cfg(test)]
    pub(crate) async fn evict_any_async<F>(self: &Arc<Self>, cx: &Cx, file: Arc<F>) -> Result<bool>
    where
        F: VfsFile + 'static,
    {
        if self.take_clean_buffer().is_some() {
            return Ok(true);
        }

        let Some(page_no) = self.dirty_writeback_victim() else {
            return Ok(false);
        };

        #[cfg(feature = "native")]
        {
            let native_cx = asupersync::Cx::current()
                .or_else(|| cx.attached_native_cx())
                .ok_or_else(|| {
                    FrankenError::internal(
                        "dirty page eviction requires an asupersync runtime region",
                    )
                })?;
            let scope = native_cx.scope_with_budget(cx.native_spawn_budget(&native_cx));
            let task_cache = Arc::clone(self);
            // bd-twmyh: preserve the caller's mask so a dirty-page-eviction
            // writeback spawned during a masked read (e.g. post-VACUUM rebind)
            // does not abort at its own checkpoint. No-op when unmasked.
            let task_cx = cx.create_child_for_spawn_preserving_mask();
            let mut writeback = native_cx
                .spawn_in(&scope, move |task_native_cx| async move {
                    task_cx.set_native_cx(task_native_cx);
                    task_cache
                        .write_page(&task_cx, file.as_ref(), page_no)
                        .await
                })
                .map_err(|error| {
                    FrankenError::internal(format!(
                        "failed to dispatch dirty page {page_no} writeback: {error}"
                    ))
                })?;
            writeback
                .join(&native_cx)
                .await
                .map_err(|error| dirty_writeback_join_error(page_no, error))??;
        }

        #[cfg(not(feature = "native"))]
        self.write_page(cx, file.as_ref(), page_no).await?;

        Ok(self.take_clean_buffer_at(page_no, None).is_some())
    }

    #[cfg(test)]
    fn dirty_writeback_victim(&self) -> Option<PageNumber> {
        let mut candidates = self.page_snapshots();
        if let Some(preferred) = self.preferred_reconstructed_victim()
            && candidates
                .iter()
                .any(|snapshot| snapshot.page_no == preferred && snapshot.dirty)
        {
            return Some(preferred);
        }

        candidates.sort_unstable_by_key(|snapshot| (snapshot.access_count, snapshot.page_no.get()));
        candidates
            .into_iter()
            .find(|snapshot| snapshot.dirty)
            .map(|snapshot| snapshot.page_no)
    }

    /// Evict an arbitrary page from the cache.
    ///
    /// Tries flat slots first, then iterates shards.
    /// Returns `true` if a page was evicted.
    pub fn evict_any(&self) -> bool {
        let preferred_victim = self.preferred_reconstructed_victim();
        if let Some(page_no) = preferred_victim
            && self.evict(page_no)
        {
            return true;
        }

        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let removed = fast.lock().remove_any();
            if let Some(page_no) = removed {
                self.remove_overflow_duplicate(page_no);
                self.forget_eviction_page(page_no);
                return true;
            }
            return false;
        }
        // Flat slots first (bd-eorms)
        if let Some(page_no) = self.flat_slots.remove_any_page() {
            self.remove_overflow_duplicate(page_no);
            self.forget_eviction_page(page_no);
            return true;
        }
        // Overflow shards. Spread the probe start across shards with a
        // deterministic round-robin cursor (bd-w4yc9). The previous
        // `std::time::Instant::now().elapsed()` source measured ~0 ns, so the
        // start was almost always shard 0 (poor spread) AND was a
        // non-deterministic ambient-authority use; a process-global atomic
        // round-robin avoids wall-clock time and actually rotates the start.
        static EVICT_PROBE_CURSOR: AtomicUsize = AtomicUsize::new(0);
        let start = EVICT_PROBE_CURSOR.fetch_add(1, Ordering::Relaxed) & self.shard_mask;
        for i in 0..self.shards.len() {
            let idx = (start + i) & self.shard_mask;
            let mut shard = self.shards[idx].lock();
            if let Some(page_no) = shard.remove_any() {
                drop(shard);
                self.forget_eviction_page(page_no);
                return true;
            }
        }
        false
    }

    fn preferred_reconstructed_victim(&self) -> Option<PageNumber> {
        if !self.eviction_tracking_enabled() {
            return None;
        }
        let tracks_reconstruction = {
            let tracker = self.eviction_policy.lock();
            matches!(
                &*tracker,
                PageCacheEvictionTracker::S3Fifo(_)
                    | PageCacheEvictionTracker::Arc(_)
                    | PageCacheEvictionTracker::S3FifoAdaptive(_)
            )
        };
        if !tracks_reconstruction
            || self.metrics_lightweight_snapshot().cached_pages
                > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS
        {
            return None;
        }

        #[cfg(test)]
        self.reconstructed_victim_scan_calls
            .fetch_add(1, Ordering::Relaxed);
        let residents = self.resident_pages();
        let tracker = self.eviction_policy.lock();
        tracker.choose_victim(&residents)
    }

    /// Evict all pages from the cache.
    ///
    /// Unlike fast-path mode transitions, `clear()` preserves the fast-array's
    /// backing allocation so callers can cheaply reuse the same sparse working
    /// set after an explicit cache flush. Each clear advances
    /// [`Self::image_epoch`].
    pub fn clear(&self) {
        self.image_epoch.fetch_add(1, Ordering::AcqRel);
        if let Some(ref fast) = self.fast_array {
            fast.lock().clear();
        }
        self.flat_slots.clear();
        // Skip the 128-shard mutex walk when overflow shards are
        // observably empty. The flag is set by overflow inserts after
        // their lock release, so any insert ordered before our swap
        // is visible to the subsequent shard walk; an insert ordered
        // after our swap re-arms the flag for the next clear.
        if self.shards_dirty.swap(false, Ordering::AcqRel) {
            for shard in self.shards.iter() {
                shard.lock().clear();
            }
        }
        self.clear_eviction_history();
    }

    /// Evict `pages`, the only ones other connections' commits changed, and
    /// advance [`Self::image_epoch`] as a [`Self::clear`] for those commits
    /// would (bd-w4pr1.8).
    pub fn evict_changed(&self, pages: &[PageNumber]) {
        self.image_epoch.fetch_add(1, Ordering::AcqRel);
        for &page in pages {
            self.evict(page);
        }
    }

    /// How often the committed image this cache was filled from has moved: by
    /// a full [`Self::clear`] or by [`Self::evict_changed`] (bd-2mpxx).
    #[must_use]
    pub fn image_epoch(&self) -> u64 {
        self.image_epoch.load(Ordering::Acquire)
    }

    /// Capture cheap-to-compute cache counters, skipping per-slot iteration.
    ///
    /// This is a hot-path-safe alternative to `metrics_snapshot()` for callers
    /// that only need `{hits, misses, admits, evictions, cached_pages,
    /// pool_capacity}` — notably `Connection::refresh_eprocess_oracle`, which
    /// samples a cache miss-ratio at ~1-of-64 statements.
    ///
    /// Full `metrics_snapshot()` walks every resident `PageSlot` via
    /// `stable_snapshot`, collects a `Vec<PageCachePageSnapshot>`, iterates
    /// again for `dirty_ratio_pct`, and locks the eviction policy to sample
    /// queue sizes. None of that data is needed for the e-process oracle,
    /// yet the iteration cost amortized to ~5% self-time at MT 8t on the
    /// 2026-04-23 hotspot capture (bd-m4s2c).
    #[must_use]
    pub fn metrics_lightweight_snapshot(&self) -> PageCacheLightweightSnapshot {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let arr = fast.lock();
            let cached_pages = arr.len();
            self.observe_residency(cached_pages);
            return PageCacheLightweightSnapshot {
                hits: arr.hits,
                misses: arr.misses,
                admits: arr.admits,
                evictions: arr.evictions,
                cached_pages,
                pool_capacity: self.pool.capacity(),
                cache_page_budget: self.cache_page_budget(),
            };
        }
        let mut total_hits = self.flat_slots.hits.load(Ordering::Relaxed);
        let mut total_misses = self.flat_slots.misses.load(Ordering::Relaxed);
        let mut total_admits = self.flat_slots.admits.load(Ordering::Relaxed);
        let mut total_evictions = self.flat_slots.evictions.load(Ordering::Relaxed);
        let mut total_pages = self.flat_slots.len();
        for shard in self.shards.iter() {
            let s = shard.lock();
            total_hits = total_hits.saturating_add(s.hits);
            total_misses = total_misses.saturating_add(s.misses);
            total_admits = total_admits.saturating_add(s.admits);
            total_evictions = total_evictions.saturating_add(s.evictions);
            total_pages = total_pages.saturating_add(s.len());
        }
        self.observe_residency(total_pages);
        PageCacheLightweightSnapshot {
            hits: total_hits,
            misses: total_misses,
            admits: total_admits,
            evictions: total_evictions,
            cached_pages: total_pages,
            pool_capacity: self.pool.capacity(),
            cache_page_budget: self.cache_page_budget(),
        }
    }

    /// Capture current cache metrics aggregated across all shards.
    #[must_use]
    pub fn metrics_snapshot(&self) -> PageCacheMetricsSnapshot {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let arr = fast.lock();
            let dirty_pages = arr
                .pages
                .entries()
                .filter(|(_, entry)| entry.is_dirty())
                .count();
            let queue_snapshot = {
                let tracker = self.eviction_policy.lock();
                // bd-86ct9: include S3FifoAdaptive so it reports real queue metrics.
                if matches!(
                    &*tracker,
                    PageCacheEvictionTracker::S3Fifo(_)
                        | PageCacheEvictionTracker::S3FifoAdaptive(_)
                ) {
                    let residents = arr.resident_pages();
                    tracker.queue_snapshot(&residents)
                } else {
                    None
                }
            };
            let (t1_size, t2_size, b1_size, p_target) = if let Some(snapshot) = queue_snapshot {
                (
                    snapshot.small_len,
                    snapshot.main_len,
                    snapshot.ghost_len,
                    snapshot.small_capacity,
                )
            } else {
                (arr.len(), 0, 0, arr.len())
            };
            return PageCacheMetricsSnapshot {
                hits: arr.hits,
                misses: arr.misses,
                admits: arr.admits,
                evictions: arr.evictions,
                cached_pages: arr.len(),
                pool_capacity: self.pool.capacity(),
                cache_page_budget: self.cache_page_budget(),
                dirty_ratio_pct: percent_ratio_u64(dirty_pages, arr.len()),
                t1_size,
                t2_size,
                b1_size,
                b2_size: 0,
                p_target,
                mvcc_multi_version_pages: 0,
            };
        }

        // Flat slots metrics (bd-eorms)
        let mut total_hits = self.flat_slots.hits.load(Ordering::Relaxed);
        let mut total_misses = self.flat_slots.misses.load(Ordering::Relaxed);
        let mut total_admits = self.flat_slots.admits.load(Ordering::Relaxed);
        let mut total_evictions = self.flat_slots.evictions.load(Ordering::Relaxed);
        let mut total_pages = self.flat_slots.len();
        let flat_snapshots: Vec<PageCachePageSnapshot> = self
            .flat_slots
            .iter_initialized_slots()
            .filter_map(PageSlot::stable_snapshot)
            .collect();
        let capture_queue_snapshot = {
            let tracker = self.eviction_policy.lock();
            matches!(
                &*tracker,
                PageCacheEvictionTracker::S3Fifo(_) | PageCacheEvictionTracker::S3FifoAdaptive(_)
            )
        };
        let mut dirty_pages = flat_snapshots
            .iter()
            .filter(|snapshot| snapshot.dirty)
            .count();
        let mut residents: Vec<PageNumber> = if capture_queue_snapshot {
            flat_snapshots
                .iter()
                .map(|snapshot| snapshot.page_no)
                .collect()
        } else {
            Vec::new()
        };

        // Add overflow shard metrics
        for shard in self.shards.iter() {
            let s = shard.lock();
            total_hits = total_hits.saturating_add(s.hits);
            total_misses = total_misses.saturating_add(s.misses);
            total_admits = total_admits.saturating_add(s.admits);
            total_evictions = total_evictions.saturating_add(s.evictions);
            total_pages += s.len();
            dirty_pages += s.pages.values().filter(|entry| entry.is_dirty()).count();
            if capture_queue_snapshot {
                residents.extend(s.pages.keys().copied());
            }
        }

        let queue_snapshot = if capture_queue_snapshot {
            self.eviction_policy.lock().queue_snapshot(&residents)
        } else {
            None
        };
        let (t1_size, t2_size, b1_size, p_target) = if let Some(snapshot) = queue_snapshot {
            (
                snapshot.small_len,
                snapshot.main_len,
                snapshot.ghost_len,
                snapshot.small_capacity,
            )
        } else {
            (total_pages, 0, 0, total_pages)
        };

        PageCacheMetricsSnapshot {
            hits: total_hits,
            misses: total_misses,
            admits: total_admits,
            evictions: total_evictions,
            cached_pages: total_pages,
            pool_capacity: self.pool.capacity(),
            cache_page_budget: self.cache_page_budget(),
            dirty_ratio_pct: percent_ratio_u64(dirty_pages, total_pages),
            t1_size,
            t2_size,
            b1_size,
            b2_size: 0,
            p_target,
            mvcc_multi_version_pages: 0,
        }
    }

    /// Capture a read-only snapshot of the resident cache pages.
    #[must_use]
    pub fn page_snapshots(&self) -> Vec<PageCachePageSnapshot> {
        #[cfg(test)]
        self.diagnostic_snapshot_calls
            .fetch_add(1, Ordering::Relaxed);

        let mut snapshots = Vec::new();

        if self.use_fast_path.load(Ordering::Relaxed) {
            if let Some(ref fast) = self.fast_array {
                let arr = fast.lock();
                for (idx, entry) in arr.pages.entries() {
                    let Some(pgno) = u32::try_from(idx.saturating_add(1))
                        .ok()
                        .and_then(PageNumber::new)
                    else {
                        continue;
                    };
                    snapshots.push(snapshot_cached_page(pgno, entry));
                }
            }
        } else {
            snapshots.extend(
                self.flat_slots
                    .iter_initialized_slots()
                    .filter_map(PageSlot::stable_snapshot),
            );

            for shard in self.shards.iter() {
                let shard = shard.lock();
                for (&page_no, entry) in &shard.pages {
                    snapshots.push(snapshot_cached_page(page_no, entry));
                }
            }
        }

        let resident_pages: Vec<PageNumber> =
            snapshots.iter().map(|snapshot| snapshot.page_no).collect();
        let queue_assignments = self
            .eviction_policy
            .lock()
            .queue_assignments(&resident_pages);
        for snapshot in &mut snapshots {
            snapshot.queue = queue_assignments.get(&snapshot.page_no).copied();
        }

        snapshots.sort_unstable_by_key(|snapshot| snapshot.page_no.get());
        snapshots
    }

    /// Reset cache counters while preserving resident pages.
    pub fn reset_metrics(&self) {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            fast.lock().reset_metrics();
            return;
        }
        self.flat_slots.reset_metrics();
        for shard in self.shards.iter() {
            shard.lock().reset_metrics();
        }
    }

    /// Get the configured page size.
    #[must_use]
    pub fn page_size(&self) -> PageSize {
        PageSize::new(self.page_size.load(Ordering::Acquire)).unwrap_or(PageSize::DEFAULT)
    }

    /// Clear all resident pages and switch the cache and its buffer pool to
    /// `new_page_size` (caller must hold exclusive pager maintenance with no
    /// active transactions).
    pub fn reconfigure_page_size(&self, new_page_size: PageSize) {
        self.clear();
        self.pool.reconfigure_page_size(new_page_size);
        self.page_size.store(new_page_size.get(), Ordering::Release);
    }

    /// Get shard distribution statistics (for testing/debugging).
    #[must_use]
    pub fn shard_distribution(&self) -> Vec<usize> {
        let mut distribution = vec![0usize; self.shards.len()];

        if self.use_fast_path.load(Ordering::Relaxed) {
            if let Some(ref fast) = self.fast_array {
                let resident_pages = fast.lock().resident_pages();
                for page_no in resident_pages {
                    let idx = self.shard_index(page_no);
                    distribution[idx] += 1;
                }
            }
            return distribution;
        }

        for snapshot in self
            .flat_slots
            .iter_initialized_slots()
            .filter_map(PageSlot::stable_snapshot)
        {
            let idx = self.shard_index(snapshot.page_no);
            distribution[idx] += 1;
        }

        for (idx, shard) in self.shards.iter().enumerate() {
            distribution[idx] += shard.lock().len();
        }

        distribution
    }

    /// Read a page from VFS and return an owned copy.
    ///
    /// This is a convenience method that wraps `read_page` with a copy
    /// operation, matching the common usage pattern in pager code. The copy
    /// goes into a recycled page buffer when this thread has one (bd-w37wf).
    pub async fn read_page_copy(
        &self,
        cx: &Cx,
        file: &impl PageFileRead,
        page_no: PageNumber,
    ) -> Result<Vec<u8>> {
        self.read_page(cx, file, page_no, fsqlite_types::copy_page_image)
            .await
    }

    /// Get a cached page and return an owned copy (into a recycled page
    /// buffer when this thread has one, bd-w37wf).
    ///
    /// Returns `None` if the page is not cached.
    #[inline]
    pub fn get_copy(&self, page_no: PageNumber) -> Option<Vec<u8>> {
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let result = fast
                .lock()
                .get(page_no)
                .map(fsqlite_types::copy_page_image);
            if result.is_some() {
                self.record_eviction_access(page_no);
            }
            return result;
        }
        // Flat slots (bd-eorms)
        if let Some(data) = self.flat_slots.get_copy(page_no) {
            self.record_eviction_access(page_no);
            return Some(data);
        }
        // Overflow shard
        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        let result = shard.get(page_no).map(fsqlite_types::copy_page_image);
        drop(shard);
        if result.is_some() {
            self.record_eviction_access(page_no);
        }
        result
    }

    /// Record a page read SERVED from outside the buffer pool — a WAL /
    /// committed-refresh serve that bypasses the ARC cache. The page was not
    /// resident, so it counts as a MISS for `PRAGMA cache_stats` (total_accesses
    /// = hits + misses). Metrics-only: the caller returns the bytes unchanged.
    /// Increments the active representation's miss counter so both fast-path and
    /// sharded snapshots see it; `reset_metrics` zeroes it like any miss.
    /// (bd-dk9ra counter-stats ruling, option a.)
    pub fn record_external_read(&self) {
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let mut arr = fast.lock();
            arr.misses = arr.misses.saturating_add(1);
            return;
        }
        self.flat_slots.misses.fetch_add(1, Ordering::Relaxed);
    }

    /// bd-05xlf / bd-i9v91: Return a shared immutable `Arc<[u8]>` instead of
    /// copying the page bytes or constructing a 48-byte `PageData` on misses.
    /// `Option<Arc<[u8]>>` is two words (16 bytes, returned in two registers
    /// on x86_64), narrower than `get_copy`'s three-word `Option<Vec<u8>>`.
    #[inline]
    pub fn get_shared_bytes(&self, page_no: PageNumber) -> Option<Arc<[u8]>> {
        const _: () = assert!(
            std::mem::size_of::<Option<Arc<[u8]>>>() == 2 * std::mem::size_of::<usize>()
        );
        // Fast path (bd-fzr07)
        if self.use_fast_path.load(Ordering::Relaxed)
            && let Some(ref fast) = self.fast_array
        {
            let result = fast.lock().get_shared_bytes(page_no);
            if result.is_some() {
                self.record_eviction_access(page_no);
            }
            return result;
        }
        // Flat slots (bd-eorms)
        if let Some(data) = self.flat_slots.get_shared_bytes(page_no) {
            self.record_eviction_access(page_no);
            return Some(data);
        }
        // Overflow shard
        let idx = self.shard_index(page_no);
        let mut shard = self.shards[idx].lock();
        let result = shard.get_shared_bytes(page_no);
        drop(shard);
        if result.is_some() {
            self.record_eviction_access(page_no);
        }
        result
    }

    /// bd-perf (V1.2): Return a shared `PageData` (Arc) instead of copying
    /// the page bytes. Each cache entry materializes at most one immutable
    /// shared snapshot, then hot reads clone that snapshot until a mutation
    /// invalidates it.
    pub fn get_shared(&self, page_no: PageNumber) -> Option<PageData> {
        self.get_shared_bytes(page_no).map(PageData::from_shared)
    }

    /// Best-effort software prefetch for an upcoming `page_no` lookup.
    ///
    /// This intentionally avoids blocking. It warms the likely flat-slot or
    /// shard metadata, and opportunistically prefetches resident page bytes
    /// when a non-blocking lock can observe them.
    pub fn prefetch_page_hint(&self, page_no: PageNumber) {
        if self.use_fast_path.load(Ordering::Relaxed) {
            if let Some(ref fast) = self.fast_array {
                prefetch_l1_read(std::ptr::from_ref(fast));
                if let Some(guard) = fast.try_lock() {
                    guard.prefetch_page_hint(page_no);
                }
            }
            return;
        }

        self.flat_slots.prefetch_page_hint(page_no);

        let shard_idx = self.shard_index(page_no);
        let shard = &self.shards[shard_idx];
        prefetch_l1_read(std::ptr::from_ref(shard));
        if let Some(guard) = shard.try_lock()
            && let Some(entry) = guard.pages.get(&page_no)
        {
            entry.prefetch_hint();
        }
    }
}

impl std::fmt::Debug for ShardedPageCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let metrics = self.metrics_snapshot();
        let fast_path = self.use_fast_path.load(Ordering::Relaxed);
        f.debug_struct("ShardedPageCache")
            .field("shard_count", &self.shards.len())
            .field("page_size", &self.page_size())
            .field("fast_path_enabled", &fast_path)
            .field("flat_slots", &self.flat_slots)
            .field("cached_pages", &metrics.cached_pages)
            .field("hits", &metrics.hits)
            .field("misses", &metrics.misses)
            .field("admits", &metrics.admits)
            .field("evictions", &metrics.evictions)
            .finish_non_exhaustive()
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn percent_ratio_u64(numerator: usize, denominator: usize) -> u64 {
    if denominator == 0 {
        return 0;
    }

    let numerator = u64::try_from(numerator).unwrap_or(u64::MAX);
    let denominator = u64::try_from(denominator).unwrap_or(u64::MAX).max(1);
    numerator
        .saturating_mul(100)
        .saturating_add(denominator / 2)
        .checked_div(denominator)
        .unwrap_or(0)
}

/// Compute the byte offset of a page within the database file.
///
/// Pages are 1-indexed, so page 1 starts at offset 0.
#[inline]
pub(crate) fn page_offset(page_no: PageNumber, page_size: PageSize) -> u64 {
    u64::from(page_no.get() - 1) * u64::from(page_size.get())
}

/// Read a database file header from a VFS file into a stack-allocated buffer.
///
/// The 100-byte SQLite database header is small enough for a stack buffer.
/// This does NOT violate the zero-copy principle — §1.5 explicitly permits
/// "small stack buffers for fixed-size headers."
///
/// Returns the raw header bytes.
pub async fn read_db_header(cx: &Cx, file: &impl VfsFile) -> Result<[u8; 100]> {
    let mut header = [0u8; 100];
    let bytes_read = file.read(cx, &mut header, 0).await?;
    if bytes_read < 100 {
        return Err(FrankenError::DatabaseCorrupt {
            detail: format!("database header short read: expected 100 bytes, got {bytes_read}"),
        });
    }
    Ok(header)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use super::*;
    use crate::s3_fifo::{QueueKind, S3Fifo, S3FifoConfig, S3FifoEvent};
    use fsqlite_types::LockLevel;
    #[cfg(feature = "native")]
    use fsqlite_types::cx::Budget;
    use fsqlite_types::flags::{SyncFlags, VfsOpenFlags};
    use fsqlite_vfs::{MemoryVfs, ShmRegion, Vfs};
    use serde_json::json;
    use std::collections::{HashMap, VecDeque};
    use std::hint::black_box;
    use std::path::Path;
    use std::sync::atomic::AtomicUsize;
    use std::time::{Duration, Instant};

    const BEAD_ID: &str = "bd-22n.2";
    const BEAD_TRACK_F: &str = "bd-pm1zd";
    const BEAD_TRACK_Q: &str = "bd-aztlm";
    const BEAD_TZLZB: &str = "bd-tzlzb";
    const BEAD_CACHE_MONITOR: &str = "bd-t6sv2.8";

    fn run_async_test<F, Fut>(test: F)
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = ()>,
    {
        let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
            .blocking_threads(1, 1)
            .build()
            .expect("build page-cache test runtime");
        runtime.block_on(test());
    }

    fn elapsed_ns(duration: Duration) -> u64 {
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
    }

    fn page_pattern(page_no: PageNumber) -> u8 {
        let folded = page_no.get().wrapping_mul(37).wrapping_add(11) & 0xFF;
        u8::try_from(folded).expect("masked page pattern must fit in u8")
    }

    fn percentile_u64(samples: &[u64], percentile: u32) -> u64 {
        assert!(
            !samples.is_empty(),
            "percentile input must contain at least one sample"
        );
        let mut sorted = samples.to_vec();
        sorted.sort_unstable();
        let pct = percentile.clamp(1, 100);
        let rank = ((sorted.len() - 1) * usize::try_from(pct).expect("pct fits")) / 100;
        sorted[rank]
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_track_f_log(
        test_name: &str,
        phase: &str,
        elapsed: Duration,
        page_count: usize,
        lock_acquisitions: u64,
        cache_hits: u64,
        cache_misses: u64,
        extra: serde_json::Value,
    ) {
        eprintln!(
            "TRACK_F:{}",
            json!({
                "bead_id": BEAD_TRACK_F,
                "test_name": test_name,
                "phase": phase,
                "elapsed_ns": elapsed_ns(elapsed),
                "page_count": page_count,
                "lock_acquisitions": lock_acquisitions,
                "cache_hits": cache_hits,
                "cache_misses": cache_misses,
                "extra": extra
            })
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn emit_track_q_log(
        test_name: &str,
        phase: &str,
        elapsed: Duration,
        page_count: usize,
        bucket_access_count: u64,
        chain_walk_count: u64,
        resize_count: u64,
        cache_hit_rate: f64,
        extra: serde_json::Value,
    ) {
        eprintln!(
            "TRACK_Q:{}",
            json!({
                "bead_id": BEAD_TRACK_Q,
                "test_name": test_name,
                "phase": phase,
                "elapsed_ns": elapsed_ns(elapsed),
                "page_count": page_count,
                "bucket_access_count": bucket_access_count,
                "chain_walk_count": chain_walk_count,
                "resize_count": resize_count,
                "cache_hit_rate": cache_hit_rate,
                "extra": extra
            })
        );
    }

    fn emit_cache_monitor_log(
        test_name: &str,
        workload_type: &str,
        elapsed: Duration,
        snapshot: PageCacheMetricsSnapshot,
        extra: serde_json::Value,
    ) {
        eprintln!(
            "CACHE_MONITOR:{}",
            json!({
                "bead_id": BEAD_CACHE_MONITOR,
                "test_name": test_name,
                "workload_type": workload_type,
                "elapsed_ns": elapsed_ns(elapsed),
                "hits": snapshot.hits,
                "misses": snapshot.misses,
                "total_accesses": snapshot.total_accesses(),
                "hit_rate_pct": snapshot.hit_rate_percent(),
                "eviction_count": snapshot.evictions,
                "dirty_ratio_pct": snapshot.dirty_ratio_pct,
                "t1_size": snapshot.t1_size,
                "t2_size": snapshot.t2_size,
                "b1_size": snapshot.b1_size,
                "b2_size": snapshot.b2_size,
                "p_target": snapshot.p_target,
                "cached_pages": snapshot.cached_pages,
                "pool_capacity": snapshot.pool_capacity,
                "mvcc_multi_version_pages": snapshot.mvcc_multi_version_pages,
                "extra": extra
            })
        );
    }

    fn track_q_page_buf(page_no: PageNumber) -> PageBuf {
        let pattern = page_pattern(page_no);
        let mut buf = PageBuf::new(PageSize::DEFAULT);
        buf.as_mut_slice().fill(pattern);
        buf.as_mut_slice()[..4].copy_from_slice(&page_no.get().to_le_bytes());
        buf
    }

    fn assert_track_q_page(page_no: PageNumber, data: &[u8]) {
        let header = page_no.get().to_le_bytes();
        assert_eq!(
            &data[..4],
            &header,
            "TRACK_Q page header mismatch for page {}",
            page_no.get()
        );
        assert_eq!(
            data[PageSize::DEFAULT.as_usize() - 1],
            page_pattern(page_no),
            "TRACK_Q page tail mismatch for page {}",
            page_no.get()
        );
    }

    fn track_q_probe_distance(slots: &FlatPageSlots, page_no: PageNumber) -> usize {
        let slot_idx = slots.find_slot(page_no).expect("page should be present");
        let start = slots.hash_pgno(page_no.get());
        slot_idx.wrapping_sub(start) & slots.mask
    }

    fn track_q_collision_pages(
        slots: &FlatPageSlots,
        target_bucket: usize,
        wanted: usize,
    ) -> Vec<PageNumber> {
        let mut pages = Vec::with_capacity(wanted);
        let mut candidate = 1_u32;
        while pages.len() < wanted {
            let page_no = PageNumber::new(candidate).expect("collision candidate page number");
            if slots.hash_pgno(candidate) == target_bucket {
                pages.push(page_no);
            }
            candidate = candidate
                .checked_add(1)
                .expect("collision search should not exhaust page numbers");
        }
        pages
    }

    fn track_q_hit_rate(hits: u64, misses: u64) -> f64 {
        let total = hits.saturating_add(misses);
        if total == 0 {
            return 1.0;
        }
        f64::from(u32::try_from(hits.min(u64::from(u32::MAX))).expect("hit count fits u32"))
            / f64::from(u32::try_from(total.min(u64::from(u32::MAX))).expect("total fits u32"))
    }

    fn monotonic_test_clock() -> Instant {
        let now = Instant::now;
        now()
    }

    fn populate_monitored_page(page_no: PageNumber, data: &mut [u8]) {
        data[..4].copy_from_slice(&page_no.get().to_le_bytes());
        data[4] = page_pattern(page_no);
        let last = data
            .len()
            .checked_sub(1)
            .expect("page buffer should never be empty");
        data[last] = page_pattern(page_no);
    }

    fn touch_monitored_page(cache: &ShardedPageCache, page_no: PageNumber) {
        if cache.get_copy(page_no).is_some() {
            return;
        }

        loop {
            match cache.insert_fresh(page_no, |data| populate_monitored_page(page_no, data)) {
                Ok(()) => return,
                Err(FrankenError::OutOfMemory) => {
                    assert!(
                        cache.evict_any(),
                        "cache monitor workload admission must free one victim"
                    );
                }
                Err(err) => {
                    assert!(
                        matches!(err, FrankenError::OutOfMemory),
                        "cache monitor workload insert failed for page {page_no}: {err}"
                    );
                }
            }
        }
    }

    fn lane_counter(data: &[u8], lane: usize) -> u32 {
        let offset = lane * std::mem::size_of::<u32>();
        let bytes: [u8; 4] = data[offset..offset + 4]
            .try_into()
            .expect("lane counter bytes");
        u32::from_le_bytes(bytes)
    }

    fn set_lane_counter(data: &mut [u8], lane: usize, value: u32) {
        let offset = lane * std::mem::size_of::<u32>();
        data[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
    }

    fn setup() -> (Cx, impl VfsFile) {
        let cx = Cx::new();
        let vfs = MemoryVfs::new();
        let flags = VfsOpenFlags::MAIN_DB | VfsOpenFlags::CREATE | VfsOpenFlags::READWRITE;
        let (file, _) = vfs.open(&cx, Some(Path::new("test.db")), flags).unwrap();
        (cx, file)
    }

    enum ControlledReadMode {
        Delayed,
        FirstPendingThenReady,
        AfterFirstRead(Box<dyn Fn() + Send + Sync>),
    }

    struct ControlledReadFile {
        bytes: Arc<[u8]>,
        read_calls: AtomicUsize,
        mode: ControlledReadMode,
    }

    impl ControlledReadFile {
        fn delayed(bytes: Vec<u8>) -> Self {
            Self {
                bytes: bytes.into(),
                read_calls: AtomicUsize::new(0),
                mode: ControlledReadMode::Delayed,
            }
        }

        fn first_pending_then_ready(bytes: Vec<u8>) -> Self {
            Self {
                bytes: bytes.into(),
                read_calls: AtomicUsize::new(0),
                mode: ControlledReadMode::FirstPendingThenReady,
            }
        }

        fn publishing_replacement(
            bytes: Vec<u8>,
            cache: Arc<ShardedPageCache>,
            page_no: PageNumber,
            replacement_byte: u8,
            dirty: bool,
        ) -> Self {
            Self::after_first_read(bytes, move || {
                if dirty {
                    cache
                        .insert_fresh(page_no, |bytes| bytes.fill(replacement_byte))
                        .expect("install controlled dirty replacement");
                } else {
                    let mut replacement = cache.pool().acquire().expect("clean replacement");
                    replacement.as_mut_slice().fill(replacement_byte);
                    cache.insert_buffer(page_no, replacement);
                }
            })
        }

        fn after_first_read(bytes: Vec<u8>, action: impl Fn() + Send + Sync + 'static) -> Self {
            Self {
                bytes: bytes.into(),
                read_calls: AtomicUsize::new(0),
                mode: ControlledReadMode::AfterFirstRead(Box::new(action)),
            }
        }

        fn read_calls(&self) -> usize {
            self.read_calls.load(Ordering::Acquire)
        }
    }

    impl VfsFile for ControlledReadFile {
        fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn close(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        async fn read(&self, _cx: &Cx, buf: &mut [u8], offset: u64) -> Result<usize> {
            let read_index = self.read_calls.fetch_add(1, Ordering::AcqRel);
            match &self.mode {
                ControlledReadMode::Delayed => {
                    asupersync::runtime::spawn_blocking_io(|| {
                        std::thread::sleep(Duration::from_millis(50));
                        Ok::<(), std::io::Error>(())
                    })
                    .await
                    .map_err(|error| {
                        FrankenError::internal(format!(
                            "controlled page-cache read delay failed: {error}"
                        ))
                    })?;
                }
                ControlledReadMode::FirstPendingThenReady if read_index == 0 => {
                    std::future::pending::<()>().await;
                }
                ControlledReadMode::FirstPendingThenReady
                | ControlledReadMode::AfterFirstRead(_) => {}
            }

            let offset = usize::try_from(offset).map_err(|_| {
                FrankenError::internal("controlled page-cache read offset does not fit usize")
            })?;
            let available = self.bytes.len().saturating_sub(offset);
            let copied = available.min(buf.len());
            if copied > 0 {
                buf[..copied].copy_from_slice(&self.bytes[offset..offset + copied]);
            }
            buf[copied..].fill(0);

            if read_index == 0
                && let ControlledReadMode::AfterFirstRead(action) = &self.mode
            {
                action();
            }
            Ok(copied)
        }

        // Desugared RPITIT form: `clippy::unused_async` ignores allow
        // attributes on async-trait impl methods, and this test file
        // answers synchronously.
        fn write(
            &self,
            _cx: &Cx,
            _buf: &[u8],
            _offset: u64,
        ) -> impl std::future::Future<Output = Result<()>> {
            std::future::ready(Err(FrankenError::Unsupported))
        }

        fn truncate(&mut self, _cx: &Cx, _size: u64) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn sync(&mut self, _cx: &Cx, _flags: SyncFlags) -> Result<()> {
            Ok(())
        }

        fn file_size(&self, _cx: &Cx) -> Result<u64> {
            u64::try_from(self.bytes.len())
                .map_err(|_| FrankenError::internal("controlled file length does not fit u64"))
        }

        fn lock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
            Ok(())
        }

        fn unlock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
            Ok(())
        }

        fn lock_external_shared_snapshot(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_shared_snapshot_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn owns_external_wal_append_write(&self, _cx: &Cx) -> Result<bool> {
            Err(FrankenError::Unsupported)
        }

        fn lock_external_wal_append(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn lock_external_wal_recovery(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_wal_append_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn lock_external_maintenance(&mut self, _cx: &Cx, _wal_mode: bool) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_maintenance_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn check_reserved_lock(&self, _cx: &Cx) -> Result<bool> {
            Ok(false)
        }

        fn shm_map(
            &mut self,
            _cx: &Cx,
            _region: u32,
            _size: u32,
            _extend: bool,
        ) -> Result<ShmRegion> {
            Err(FrankenError::Unsupported)
        }

        fn shm_lock(&mut self, _cx: &Cx, _offset: u32, _n: u32, _flags: u32) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn shm_barrier(&self) {}

        fn shm_unmap(&mut self, _cx: &Cx, _delete: bool) -> Result<()> {
            Ok(())
        }
    }

    struct ControlledWritebackFile {
        bytes: std::sync::Mutex<Vec<u8>>,
        write_calls: AtomicUsize,
        #[cfg(feature = "native")]
        parent_task:
            std::sync::Mutex<Option<(asupersync::types::TaskId, asupersync::types::RegionId)>>,
        #[cfg(feature = "native")]
        observed_child_task: AtomicBool,
        #[cfg(feature = "native")]
        observed_parent_region: AtomicBool,
        #[cfg(feature = "native")]
        observed_inline_io_safe: AtomicBool,
        #[cfg(feature = "native")]
        observed_native_budget: std::sync::Mutex<Option<asupersync::Budget>>,
        fail_writes: bool,
    }

    impl ControlledWritebackFile {
        fn new(page_size: PageSize, fail_writes: bool) -> Self {
            Self {
                bytes: std::sync::Mutex::new(vec![0; page_size.as_usize()]),
                write_calls: AtomicUsize::new(0),
                #[cfg(feature = "native")]
                parent_task: std::sync::Mutex::new(None),
                #[cfg(feature = "native")]
                observed_child_task: AtomicBool::new(false),
                #[cfg(feature = "native")]
                observed_parent_region: AtomicBool::new(false),
                #[cfg(feature = "native")]
                observed_inline_io_safe: AtomicBool::new(false),
                #[cfg(feature = "native")]
                observed_native_budget: std::sync::Mutex::new(None),
                fail_writes,
            }
        }

        #[cfg(feature = "native")]
        fn set_parent(&self, native_cx: &asupersync::Cx) {
            *self
                .parent_task
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                Some((native_cx.task_id(), native_cx.region_id()));
        }

        fn bytes(&self) -> Vec<u8> {
            self.bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        }

        #[cfg(feature = "native")]
        fn native_budget(&self) -> asupersync::Budget {
            self.observed_native_budget
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .expect("writeback task must record its native budget")
        }
    }

    impl VfsFile for ControlledWritebackFile {
        fn wal_reader_mark_exclusive_acquire(&mut self, _: &Cx, _: u32) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn close(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        // Desugared RPITIT form: `clippy::unused_async` ignores allow
        // attributes on async-trait impl methods, and both bodies below
        // answer synchronously.
        fn read(
            &self,
            _cx: &Cx,
            _buf: &mut [u8],
            _offset: u64,
        ) -> impl std::future::Future<Output = Result<usize>> {
            std::future::ready(Err(FrankenError::Unsupported))
        }

        fn write(
            &self,
            cx: &Cx,
            buf: &[u8],
            offset: u64,
        ) -> impl std::future::Future<Output = Result<()>> {
            std::future::ready(self.write_sync(cx, buf, offset))
        }

        fn truncate(&mut self, _cx: &Cx, _size: u64) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn sync(&mut self, _cx: &Cx, _flags: SyncFlags) -> Result<()> {
            Ok(())
        }

        fn file_size(&self, _cx: &Cx) -> Result<u64> {
            u64::try_from(
                self.bytes
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len(),
            )
            .map_err(|_| FrankenError::internal("controlled writeback file is too large"))
        }

        fn lock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
            Ok(())
        }

        fn unlock(&mut self, _cx: &Cx, _level: LockLevel) -> Result<()> {
            Ok(())
        }

        fn lock_external_shared_snapshot(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_shared_snapshot_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn owns_external_wal_append_write(&self, _cx: &Cx) -> Result<bool> {
            Err(FrankenError::Unsupported)
        }

        fn lock_external_wal_append(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn lock_external_wal_recovery(&mut self, _cx: &Cx) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_wal_append_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn lock_external_maintenance(&mut self, _cx: &Cx, _wal_mode: bool) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn restore_external_maintenance_attempt(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn check_reserved_lock(&self, _cx: &Cx) -> Result<bool> {
            Ok(false)
        }

        fn shm_map(
            &mut self,
            _cx: &Cx,
            _region: u32,
            _size: u32,
            _extend: bool,
        ) -> Result<ShmRegion> {
            Err(FrankenError::Unsupported)
        }

        fn shm_lock(&mut self, _cx: &Cx, _offset: u32, _n: u32, _flags: u32) -> Result<()> {
            Err(FrankenError::Unsupported)
        }

        fn shm_barrier(&self) {}

        fn shm_unmap(&mut self, _cx: &Cx, _delete: bool) -> Result<()> {
            Ok(())
        }
    }

    impl ControlledWritebackFile {
        fn write_sync(&self, _cx: &Cx, buf: &[u8], offset: u64) -> Result<()> {
            self.write_calls.fetch_add(1, Ordering::AcqRel);
            #[cfg(feature = "native")]
            {
                let native_cx = _cx.attached_native_cx().ok_or_else(|| {
                    FrankenError::internal(
                        "writeback task did not receive its native asupersync Cx",
                    )
                })?;
                let (parent_task, parent_region) = self
                    .parent_task
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .ok_or_else(|| {
                        FrankenError::internal("writeback parent task was not recorded")
                    })?;
                self.observed_child_task
                    .store(native_cx.task_id() != parent_task, Ordering::Release);
                self.observed_parent_region
                    .store(native_cx.region_id() == parent_region, Ordering::Release);
                self.observed_inline_io_safe
                    .store(_cx.blocking_io_inline_safe(), Ordering::Release);
                *self
                    .observed_native_budget
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(native_cx.budget());
            }

            if self.fail_writes {
                return Err(FrankenError::internal(
                    "injected dirty page writeback failure",
                ));
            }

            let offset = usize::try_from(offset)
                .map_err(|_| FrankenError::internal("writeback offset does not fit usize"))?;
            let end = offset
                .checked_add(buf.len())
                .ok_or_else(|| FrankenError::internal("writeback range overflow"))?;
            let mut bytes = self
                .bytes
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if end > bytes.len() {
                return Err(FrankenError::internal(
                    "writeback extends past controlled file",
                ));
            }
            bytes[offset..end].copy_from_slice(buf);
            Ok(())
        }
    }

    #[test]
    fn bd_2jpu6_2_ten_concurrent_misses_coalesce_to_one_vfs_read() {
        const TASK_COUNT: usize = 10;
        let page_no = PageNumber::ONE;
        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let file = Arc::new(ControlledReadFile::delayed(vec![
            0xA5;
            PageSize::DEFAULT
                .as_usize()
        ]));
        let runtime = asupersync::runtime::RuntimeBuilder::low_latency()
            .worker_threads(4)
            .blocking_threads(1, 2)
            .build()
            .expect("build page-cache coalescing runtime");
        let runtime_handle = runtime.handle();
        let mut tasks = Vec::with_capacity(TASK_COUNT);
        for _ in 0..TASK_COUNT {
            let task_cache = Arc::clone(&cache);
            let task_file = Arc::clone(&file);
            tasks.push(runtime_handle.spawn(async move {
                let cx = Cx::new();
                task_cache
                    .read_page(&cx, task_file.as_ref(), page_no, |data| data[0])
                    .await
            }));
        }

        runtime.block_on(async move {
            for task in tasks {
                assert_eq!(
                    task.await.expect("coalesced page read should succeed"),
                    0xA5
                );
            }
        });

        let metrics = cache.metrics_snapshot();
        assert_eq!(
            file.read_calls(),
            1,
            "ten concurrent misses for one page must issue one VFS read"
        );
        assert_eq!(
            metrics.admits, 1,
            "the single completed flight must admit one cache image"
        );
        println!(
            "PAGER_COALESCING tasks={TASK_COUNT} vfs_reads={} cache_admits={}",
            file.read_calls(),
            metrics.admits
        );
    }

    /// bd-w4pr1.13.18 (lever NW): a flight counts the followers that join it,
    /// under the flight map's lock, and its leader wakes them (here by being
    /// dropped mid-read) through each follower's own waker. A leader whose
    /// flight nobody joined has a zero count, which is what lets it skip the
    /// waiter fanout. A leader that skipped the wake whenever it held a
    /// follower would leave the follower's waker unwoken here.
    #[test]
    fn test_bd_w4pr1_13_18_flight_counts_and_wakes_its_followers() {
        use std::future::Future;
        use std::task::{Context, Poll, Wake, Waker};

        struct CountingWaker(AtomicUsize);
        impl Wake for CountingWaker {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let followers_of = |cache: &ShardedPageCache, page_no: PageNumber| {
            cache
                .in_flight_reads
                .lock()
                .get(&page_no)
                .map(|flight| flight.followers.load(Ordering::Relaxed))
        };

        let page_no = PageNumber::ONE;
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let file =
            ControlledReadFile::first_pending_then_ready(vec![0x3C; PageSize::DEFAULT.as_usize()]);
        let cx = Cx::new();
        let leader_wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let follower_wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let leader_waker = Waker::from(Arc::clone(&leader_wakes));
        let follower_waker = Waker::from(Arc::clone(&follower_wakes));
        let mut leader = Box::pin(cache.read_page(&cx, &file, page_no, |data| data[0]));
        let mut follower = Box::pin(cache.read_page(&cx, &file, page_no, |data| data[0]));

        assert!(leader.as_mut().poll(&mut Context::from_waker(&leader_waker)).is_pending());
        assert_eq!(followers_of(&cache, page_no), Some(0), "a lone leader has no follower");
        assert!(follower.as_mut().poll(&mut Context::from_waker(&follower_waker)).is_pending());
        assert_eq!(followers_of(&cache, page_no), Some(1), "the second miss joined the flight");
        assert_eq!(file.read_calls(), 1);
        assert_eq!(follower_wakes.0.load(Ordering::SeqCst), 0);

        drop(leader);
        assert!(
            follower_wakes.0.load(Ordering::SeqCst) >= 1,
            "the leader's finish must wake the follower that joined its flight"
        );
        assert_eq!(followers_of(&cache, page_no), None, "the finished flight left the map");

        match follower.as_mut().poll(&mut Context::from_waker(&follower_waker)) {
            Poll::Ready(Ok(value)) => assert_eq!(value, 0x3C),
            other => panic!("the woken follower must lead a replacement read, got {other:?}"),
        }
        assert_eq!(file.read_calls(), 2);
        assert!(cache.in_flight_reads.lock().is_empty());
        assert_eq!(leader_wakes.0.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn bd_2jpu6_2_dropped_read_leader_wakes_follower_for_handoff() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let page_no = PageNumber::ONE;
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let file =
            ControlledReadFile::first_pending_then_ready(vec![0x6B; PageSize::DEFAULT.as_usize()]);
        let cx = Cx::new();
        let mut leader = Box::pin(cache.read_page(&cx, &file, page_no, |data| data[0]));
        let mut follower = Box::pin(cache.read_page(&cx, &file, page_no, |data| data[0]));
        let waker = Waker::noop();
        let mut task_cx = Context::from_waker(waker);

        assert!(leader.as_mut().poll(&mut task_cx).is_pending());
        assert!(follower.as_mut().poll(&mut task_cx).is_pending());
        assert_eq!(file.read_calls(), 1, "only the first leader may dispatch");

        drop(leader);

        match follower.as_mut().poll(&mut task_cx) {
            Poll::Ready(Ok(value)) => assert_eq!(
                value, 0x6B,
                "replacement flight must return the recovered page"
            ),
            other => panic!(
                "dropping the leader must wake its follower to claim a replacement flight, got \
                 {other:?}"
            ),
        }
        assert_eq!(
            file.read_calls(),
            2,
            "the replacement leader must issue exactly one recovery read"
        );
        assert_eq!(cache.metrics_snapshot().admits, 1);
    }

    #[cfg(feature = "native")]
    #[test]
    fn bd_2jpu6_2_dirty_eviction_runs_in_parent_asupersync_region() {
        let page_size = PageSize::DEFAULT;
        let cache = Arc::new(ShardedPageCache::with_max_buffers(page_size, 1));
        cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xD7))
            .expect("admit dirty writeback candidate");
        let file = Arc::new(ControlledWritebackFile::new(page_size, false));

        let runtime = asupersync::runtime::RuntimeBuilder::low_latency()
            .worker_threads(2)
            .blocking_threads(1, 1)
            .build()
            .expect("build dirty-eviction runtime");
        let task_cache = Arc::clone(&cache);
        let task_file = Arc::clone(&file);
        let writeback = runtime.handle().spawn(async move {
            let native_cx = asupersync::Cx::current().expect("runtime task must expose native Cx");
            task_file.set_parent(&native_cx);
            let cx = Cx::with_budget(Budget {
                deadline: None,
                poll_quota: 97,
                cost_quota: Some(1_234),
                priority: u8::MAX,
            });
            cx.mark_blocking_io_inline_safe();
            cx.set_native_cx(native_cx);
            task_cache.evict_any_async(&cx, task_file).await
        });

        assert!(
            runtime
                .block_on(writeback)
                .expect("region-owned dirty writeback must succeed")
        );
        assert_eq!(file.write_calls.load(Ordering::Acquire), 1);
        assert!(
            file.observed_child_task.load(Ordering::Acquire),
            "dirty writeback must run in a child task, not inline in the caller"
        );
        assert!(
            file.observed_parent_region.load(Ordering::Acquire),
            "dirty writeback task must remain owned by the caller's region"
        );
        assert!(
            !file.observed_inline_io_safe.load(Ordering::Acquire),
            "a spawned writeback must not inherit the parent OS-thread inline-I/O permission"
        );
        let observed_budget = file.native_budget();
        // bd-5lvnd: the child inherits the caller's quota of 97 exactly. The
        // write is read during its first poll, and asupersync 0.6.2's
        // production scheduler spends one poll of a finite quota before each
        // poll of a task (CHANGELOG v0.6.2 "the production runtime enforces
        // explicit poll quotas", asupersync-r017wv; `consume_budget_poll`,
        // runtime/scheduler/three_lane.rs). So the writeback observes
        // 97 - 1. A lost inheritance reads u32::MAX, and an extra poll before
        // the write reads 95.
        assert_eq!(observed_budget.poll_quota, 97 - 1);
        assert_eq!(observed_budget.cost_quota, Some(1_234));
        assert_eq!(observed_budget.priority, u8::MAX);
        assert_eq!(file.bytes(), vec![0xD7; page_size.as_usize()]);
        assert!(!cache.contains(PageNumber::ONE));
        assert_eq!(cache.pool().available(), 1);
    }

    #[cfg(feature = "native")]
    #[test]
    fn bd_2jpu6_2_failed_dirty_writeback_preserves_resident_dirty_page() {
        let page_size = PageSize::DEFAULT;
        let cache = Arc::new(ShardedPageCache::with_max_buffers(page_size, 1));
        cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xE1))
            .expect("admit dirty writeback candidate");
        let file = Arc::new(ControlledWritebackFile::new(page_size, true));

        let runtime = asupersync::runtime::RuntimeBuilder::low_latency()
            .worker_threads(2)
            .blocking_threads(1, 1)
            .build()
            .expect("build dirty-eviction failure runtime");
        let task_cache = Arc::clone(&cache);
        let task_file = Arc::clone(&file);
        let writeback = runtime.handle().spawn(async move {
            let native_cx = asupersync::Cx::current().expect("runtime task must expose native Cx");
            task_file.set_parent(&native_cx);
            let cx = Cx::new();
            cx.set_native_cx(native_cx);
            task_cache.evict_any_async(&cx, task_file).await
        });

        let error = runtime
            .block_on(writeback)
            .expect_err("injected writeback failure must surface");
        assert!(
            error
                .to_string()
                .contains("injected dirty page writeback failure")
        );
        assert_eq!(file.write_calls.load(Ordering::Acquire), 1);
        assert!(cache.contains(PageNumber::ONE));
        assert!(
            cache
                .page_snapshots()
                .iter()
                .any(|snapshot| snapshot.page_no == PageNumber::ONE && snapshot.dirty)
        );
    }

    #[cfg(not(feature = "native"))]
    #[test]
    fn bd_2jpu6_2_non_native_dirty_eviction_writes_directly() {
        run_async_test(|| async {
            let page_size = PageSize::DEFAULT;
            let cache = Arc::new(ShardedPageCache::with_max_buffers(page_size, 1));
            cache
                .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xD7))
                .expect("admit standalone dirty writeback candidate");
            let file = Arc::new(ControlledWritebackFile::new(page_size, false));

            assert!(
                cache
                    .evict_any_async(&Cx::new(), Arc::clone(&file))
                    .await
                    .expect("direct non-native writeback must succeed")
            );
            assert_eq!(file.write_calls.load(Ordering::Acquire), 1);
            assert_eq!(file.bytes(), vec![0xD7; page_size.as_usize()]);
            assert!(!cache.contains(PageNumber::ONE));
            assert_eq!(cache.pool().available(), 1);
        });
    }

    #[cfg(not(feature = "native"))]
    #[test]
    fn bd_2jpu6_2_non_native_failed_writeback_preserves_dirty_page() {
        run_async_test(|| async {
            let page_size = PageSize::DEFAULT;
            let cache = Arc::new(ShardedPageCache::with_max_buffers(page_size, 1));
            cache
                .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xE1))
                .expect("admit standalone dirty writeback candidate");
            let file = Arc::new(ControlledWritebackFile::new(page_size, true));

            let error = cache
                .evict_any_async(&Cx::new(), Arc::clone(&file))
                .await
                .expect_err("injected direct writeback failure must surface");
            assert!(
                error
                    .to_string()
                    .contains("injected dirty page writeback failure")
            );
            assert_eq!(file.write_calls.load(Ordering::Acquire), 1);
            assert!(cache.contains(PageNumber::ONE));
            assert!(
                cache
                    .page_snapshots()
                    .iter()
                    .any(|snapshot| snapshot.page_no == PageNumber::ONE && snapshot.dirty)
            );
        });
    }

    #[cfg(feature = "native")]
    #[test]
    fn bd_2jpu6_2_dirty_writeback_join_error_preserves_cancellation_class() {
        use asupersync::runtime::JoinError;
        use asupersync::types::{CancelReason, PanicPayload};

        assert!(matches!(
            dirty_writeback_join_error(
                PageNumber::ONE,
                JoinError::Cancelled(CancelReason::timeout())
            ),
            FrankenError::Abort
        ));
        assert!(matches!(
            dirty_writeback_join_error(
                PageNumber::ONE,
                JoinError::Panicked(PanicPayload::new("controlled panic"))
            ),
            FrankenError::Internal(_)
        ));
        assert!(matches!(
            dirty_writeback_join_error(PageNumber::ONE, JoinError::PolledAfterCompletion),
            FrankenError::Internal(_)
        ));
    }

    fn assert_stale_writeback_cannot_clean_replacement(
        cache: &ShardedPageCache,
        page_no: PageNumber,
    ) {
        const OLD_BYTE: u8 = 0xA1;
        const REPLACEMENT_BYTE: u8 = 0xB2;

        let stale = cache
            .page_write_snapshot(page_no)
            .expect("old dirty image must be resident");
        assert!(
            stale.page.as_bytes().iter().all(|byte| *byte == OLD_BYTE),
            "the controlled stale snapshot must retain the old image"
        );

        assert!(cache.evict(page_no), "replace the old resident image");
        cache
            .insert_fresh(page_no, |bytes| bytes.fill(REPLACEMENT_BYTE))
            .expect("install the dirty replacement image");
        let replacement = cache
            .page_write_snapshot(page_no)
            .expect("replacement image must be resident");

        assert_eq!(
            stale.mutation_generation, replacement.mutation_generation,
            "the regression requires the old and replacement entries to share a generation"
        );
        assert!(
            !Arc::ptr_eq(&stale.image_identity, &replacement.image_identity),
            "replacement must have a distinct cache-image identity"
        );

        cache.mark_page_clean_if_snapshot(page_no, &stale);

        assert!(
            cache
                .get_copy(page_no)
                .is_some_and(|bytes| bytes.iter().all(|byte| *byte == REPLACEMENT_BYTE)),
            "stale completion must not replace or mutate the newer bytes"
        );
        assert!(
            cache
                .page_snapshots()
                .iter()
                .any(|snapshot| snapshot.page_no == page_no && snapshot.dirty),
            "stale completion must leave the replacement dirty"
        );
        assert!(
            cache.take_clean_buffer_at(page_no, None).is_none(),
            "the dirty replacement must remain ineligible for clean eviction"
        );
    }

    #[test]
    fn bd_2jpu6_2_stale_writeback_cannot_clean_fast_array_replacement() {
        let mut cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 1, 1);
        cache.enable_fast_path();
        cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xA1))
            .expect("install old fast-array image");

        assert_stale_writeback_cannot_clean_replacement(&cache, PageNumber::ONE);
    }

    #[test]
    fn bd_2jpu6_2_stale_writeback_cannot_clean_flat_slot_replacement() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 1, 1);
        cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xA1))
            .expect("install old flat-slot image");
        assert!(cache.flat_slots.contains(PageNumber::ONE));

        assert_stale_writeback_cannot_clean_replacement(&cache, PageNumber::ONE);
    }

    #[test]
    fn bd_2jpu6_2_stale_writeback_cannot_clean_overflow_replacement() {
        let resident_count = MAX_PROBE_LENGTH + 1;
        let cache =
            ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, resident_count, 1);
        let target_bucket = cache.flat_slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(&cache.flat_slots, target_bucket, resident_count);
        for page_no in colliders.iter().copied() {
            cache
                .insert_fresh(page_no, |bytes| bytes.fill(0xA1))
                .expect("install controlled collision image");
        }
        let page_no = *colliders.last().expect("overflow collision page");
        assert!(!cache.flat_slots.contains(page_no));
        assert!(
            cache.shards[cache.shard_index(page_no)]
                .lock()
                .contains(page_no)
        );

        assert_stale_writeback_cannot_clean_replacement(&cache, page_no);
        assert!(!cache.flat_slots.contains(page_no));
        assert!(
            cache.shards[cache.shard_index(page_no)]
                .lock()
                .contains(page_no)
        );
    }

    #[test]
    fn bd_2jpu6_2_matching_writeback_snapshot_marks_current_image_clean() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 1, 1);
        cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xC3))
            .expect("install current dirty image");
        let current = cache
            .page_write_snapshot(PageNumber::ONE)
            .expect("current image must be resident");

        cache.mark_page_clean_if_snapshot(PageNumber::ONE, &current);

        assert!(
            cache
                .page_snapshots()
                .iter()
                .any(|snapshot| snapshot.page_no == PageNumber::ONE && !snapshot.dirty)
        );
        assert!(cache.take_clean_buffer_at(PageNumber::ONE, None).is_some());
    }

    #[cfg(unix)]
    #[test]
    fn test_spawn_blocking_io_read_page() {
        use asupersync::runtime::{RuntimeBuilder, spawn_blocking_io};
        use std::io::{ErrorKind, Write as _};
        use std::os::unix::fs::FileExt as _;
        use std::sync::Arc;
        use tempfile::NamedTempFile;

        fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
            let mut total = 0_usize;
            while total < buf.len() {
                #[allow(clippy::cast_possible_truncation)]
                let off = offset + total as u64;
                let n = file.read_at(&mut buf[total..], off)?;
                if n == 0 {
                    return Err(std::io::Error::new(ErrorKind::UnexpectedEof, "short read"));
                }
                total += n;
            }
            Ok(())
        }

        let mut tmp = NamedTempFile::new().unwrap();
        let page_data: Vec<u8> = (0..4096u16)
            .map(|i| u8::try_from(i % 256).expect("i % 256 fits in u8"))
            .collect();
        tmp.as_file_mut().write_all(&page_data).unwrap();
        tmp.as_file_mut().flush().unwrap();

        let file = Arc::new(tmp.reopen().unwrap());
        let pool = PageBufPool::new(PageSize::DEFAULT, 1);

        let rt = RuntimeBuilder::low_latency()
            .worker_threads(1)
            .blocking_threads(1, 1)
            .build()
            .unwrap();

        let join = rt.handle().spawn(async move {
            let worker_tid = std::thread::current().id();

            let mut buf = pool.acquire().unwrap();
            let file2 = Arc::clone(&file);
            let (buf, io_tid) = spawn_blocking_io(move || {
                let io_tid = std::thread::current().id();
                read_exact_at(file2.as_ref(), buf.as_mut_slice(), 0)?;
                Ok::<_, std::io::Error>((buf, io_tid))
            })
            .await
            .unwrap();

            assert_ne!(
                io_tid, worker_tid,
                "spawn_blocking_io must dispatch work to a blocking thread"
            );
            assert_eq!(
                buf.as_slice(),
                page_data.as_slice(),
                "bead_id={BEAD_ID} case=spawn_blocking_io_read_page data mismatch"
            );

            drop(buf);
            assert_eq!(
                pool.available(),
                1,
                "bead_id={BEAD_ID} case=spawn_blocking_io_read_page buf must return to pool"
            );
        });

        rt.block_on(join);
    }

    #[test]
    fn test_spawn_blocking_io_no_unsafe() {
        // Workspace-wide lint gate: unsafe code is forbidden.
        let manifest = include_str!("../../../Cargo.toml");
        assert!(
            manifest.contains(r#"unsafe_code = "forbid""#),
            "workspace must keep unsafe_code=forbid for IO dispatch paths"
        );
    }

    #[test]
    fn test_blocking_pool_lab_mode_inline() {
        use asupersync::lab::{LabConfig, LabRuntime};
        use asupersync::runtime::spawn_blocking_io;
        use asupersync::types::Budget;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let mut rt = LabRuntime::new(LabConfig::new(42));
        let region = rt.state.create_root_region(Budget::INFINITE);

        let ok = Arc::new(AtomicBool::new(false));
        let ok_task = Arc::clone(&ok);

        let (task_id, _handle) = rt
            .state
            .create_task(region, Budget::INFINITE, async move {
                let worker_tid = std::thread::current().id();
                let io_tid =
                    spawn_blocking_io(|| Ok::<_, std::io::Error>(std::thread::current().id()))
                        .await
                        .unwrap();
                ok_task.store(worker_tid == io_tid, Ordering::Release);
            })
            .unwrap();

        rt.scheduler.lock().schedule(task_id, 0);
        rt.run_until_quiescent();

        assert!(
            ok.load(Ordering::Acquire),
            "spawn_blocking_io must execute inline when no blocking pool exists (lab determinism)"
        );
    }

    #[test]
    fn test_cancel_mid_io_returns_buf_to_pool() {
        use asupersync::runtime::{RuntimeBuilder, spawn_blocking_io, yield_now};
        use std::future::poll_fn;
        use std::task::Poll;
        use std::time::Duration;

        let rt = RuntimeBuilder::low_latency()
            .worker_threads(1)
            .blocking_threads(1, 1)
            .build()
            .unwrap();

        let pool = PageBufPool::new(PageSize::DEFAULT, 1);
        let join = rt.handle().spawn(async move {
            let buf = pool.acquire().unwrap();

            let mut fut = Box::pin(spawn_blocking_io(move || {
                std::thread::sleep(Duration::from_millis(20));
                Ok::<_, std::io::Error>(buf)
            }));

            // Poll once to ensure the blocking task is enqueued, then drop the
            // future (soft cancel). The owned PageBuf must be returned to the pool.
            let mut polled = false;
            poll_fn(|cx| {
                if !polled {
                    polled = true;
                    let _ = fut.as_mut().poll(cx);
                }
                Poll::Ready(())
            })
            .await;

            drop(fut);

            // The blocking task sleeps 20ms then drops the PageBuf.
            // Yield in a loop with a brief real-time sleep per iteration so
            // the blocking thread has time to finish and return the buffer.
            for _ in 0..200u32 {
                if pool.available() == 1 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
                yield_now().await;
            }
            assert_eq!(
                pool.available(),
                1,
                "bead_id={BEAD_ID} case=cancel_mid_io_returns_buf_to_pool"
            );
        });

        rt.block_on(join);
    }

    #[test]
    fn test_pager_reads_pages_via_pool() {
        run_async_test(|| async {
            let (cx, file) = setup();
            let page_data = vec![0xAB_u8; 4096];
            file.write(&cx, &page_data, 0).await.unwrap();

            let pool = PageBufPool::new(PageSize::DEFAULT, 4);
            let mut cache = PageCache::with_pool(pool.clone(), PageSize::DEFAULT);
            let read = cache.read_page(&cx, &file, PageNumber::ONE).await.unwrap();
            assert_eq!(read, page_data.as_slice());
            assert_eq!(pool.available(), 0, "cached page still holds the buffer");

            assert!(cache.evict(PageNumber::ONE));
            assert_eq!(
                pool.available(),
                1,
                "evicting a cached page should return its buffer to the pool"
            );
        });
    }

    // --- test_vfs_read_no_intermediate_alloc ---

    #[test]
    fn test_vfs_read_no_intermediate_alloc() {
        run_async_test(|| async {
            // Demonstrate that VfsFile::read writes directly into the PageBuf
            // memory with no intermediate buffer.  We verify by checking that
            // the data appears at the same pointer address as the PageBuf slice.
            let (cx, file) = setup();

            // Write a recognizable page to the file.
            let pattern: Vec<u8> = (0..4096u16)
                .map(|i| u8::try_from(i % 256).expect("i % 256 fits in u8"))
                .collect();
            file.write(&cx, &pattern, 0).await.unwrap();

            // Acquire a PageBuf from the pool and read directly into it.
            let pool = PageBufPool::new(PageSize::DEFAULT, 4);
            let mut buf = pool.acquire().unwrap();
            let ptr_before = buf.as_ptr();

            // VfsFile::read takes &mut [u8] — PageBuf::as_mut_slice gives us
            // a reference to the same aligned memory.
            file.read(&cx, buf.as_mut_slice(), 0).await.unwrap();

            let ptr_after = buf.as_ptr();
            assert_eq!(
                ptr_before, ptr_after,
                "bead_id={BEAD_ID} case=vfs_read_no_intermediate_alloc \
                 pointer must not change — read goes directly into PageBuf"
            );
            assert_eq!(
                buf.as_slice(),
                pattern.as_slice(),
                "bead_id={BEAD_ID} case=vfs_read_data_correct"
            );
        });
    }

    // --- test_vfs_write_no_intermediate_alloc ---

    #[test]
    fn test_vfs_write_no_intermediate_alloc() {
        run_async_test(|| async {
            // Demonstrate that VfsFile::write reads directly from the PageBuf
            // memory with no intermediate staging copy.
            let (cx, file) = setup();

            let pool = PageBufPool::new(PageSize::DEFAULT, 4);
            let mut buf = pool.acquire().unwrap();

            // Fill with a recognizable pattern.
            for (i, b) in buf.as_mut_slice().iter_mut().enumerate() {
                *b = u8::try_from(i % 251).expect("i % 251 fits in u8"); // prime-sized pattern
            }

            let ptr_before = buf.as_ptr();

            // VfsFile::write takes &[u8] — PageBuf::as_slice gives us a
            // reference to the same aligned memory, no copy.
            file.write(&cx, buf.as_slice(), 0).await.unwrap();

            let ptr_after = buf.as_ptr();
            assert_eq!(
                ptr_before, ptr_after,
                "bead_id={BEAD_ID} case=vfs_write_no_intermediate_alloc \
                 PageBuf pointer must be stable through write"
            );

            // Verify the data was written correctly.
            let mut verify = vec![0u8; 4096];
            file.read(&cx, &mut verify, 0).await.unwrap();
            assert_eq!(
                verify.as_slice(),
                buf.as_slice(),
                "bead_id={BEAD_ID} case=vfs_write_data_roundtrip"
            );
        });
    }

    // --- test_pager_returns_ref_not_copy ---

    #[test]
    fn test_pager_returns_ref_not_copy() {
        run_async_test(|| async {
            // PageCache::get() returns &[u8] that points to the same memory
            // as the stored PageBuf — a reference, not a copy.
            let (cx, file) = setup();

            // Write a page to the file.
            let data = vec![0xAB_u8; 4096];
            file.write(&cx, &data, 0).await.unwrap();

            let mut cache = PageCache::new(PageSize::DEFAULT);
            let page1 = PageNumber::ONE;

            // Read the page into cache.
            let ref1 = cache.read_page(&cx, &file, page1).await.unwrap();
            let ref1_ptr = ref1.as_ptr();
            assert_eq!(
                &ref1[..4096],
                data.as_slice(),
                "bead_id={BEAD_ID} case=pager_ref_data_correct"
            );

            // Get the same page again — must be same pointer (cached).
            let ref2 = cache.get(page1).unwrap();
            let ref2_ptr = ref2.as_ptr();
            assert_eq!(
                ref1_ptr, ref2_ptr,
                "bead_id={BEAD_ID} case=pager_returns_ref_not_copy \
                 get() must return reference to same memory as read_page()"
            );
        });
    }

    // --- test_wal_uses_buffered_io_compat ---

    #[test]
    fn test_wal_uses_buffered_io_compat() {
        // Verify that WAL frame size (24 + page_size) does NOT preserve
        // sector alignment, proving that WAL I/O requires buffered I/O
        // (not O_DIRECT) in compatibility mode.
        //
        // Per §1.5: "SQLite .wal frames are 24 + page_size bytes — they
        // do NOT preserve sector alignment at frame boundaries."
        let wal_header_size: u64 = 24;

        for &size in &[512u32, 1024, 2048, 4096, 8192, 16384, 32768, 65536] {
            let frame_size = wal_header_size + u64::from(size);

            // Sector alignment: 512 for HDD, 4096 for modern SSD.
            // WAL frame offset after N frames = 32 (WAL header) + N * frame_size.
            let wal_header_bytes: u64 = 32; // WAL file header
            let frame2_offset = wal_header_bytes + frame_size;

            // Frame 2 offset must NOT be sector-aligned for most page sizes.
            // 24 bytes of per-frame header breaks alignment.
            let _sector_4k_aligned = frame2_offset.is_multiple_of(4096);

            // Even for 512-byte sector: 32 + (24+512) = 568, 568 % 512 = 56.
            let sector_512_aligned = frame2_offset.is_multiple_of(512);
            assert!(
                !sector_512_aligned,
                "bead_id={BEAD_ID} case=wal_frame_not_512_aligned \
                 WAL frame 2 at offset {frame2_offset} should NOT be 512-byte aligned \
                 for page_size={size}"
            );
        }
    }

    // --- test_small_header_stack_buffer_ok ---

    #[test]
    fn test_small_header_stack_buffer_ok() {
        run_async_test(|| async {
            // Per §1.5: "Small stack buffers for fixed-size headers ARE permitted."
            // Demonstrate that reading the 100-byte DB header into a stack
            // buffer works correctly and does not violate zero-copy.
            let (cx, file) = setup();

            // Write a minimal SQLite header (first 16 bytes of magic string).
            let mut header_data = [0u8; 100];
            header_data[..16].copy_from_slice(b"SQLite format 3\0");
            header_data[16..18].copy_from_slice(&4096u16.to_be_bytes()); // page size
            file.write(&cx, &header_data, 0).await.unwrap();

            // Read using the stack-buffer helper.
            let header = read_db_header(&cx, &file).await.unwrap();
            assert_eq!(
                &header[..16],
                b"SQLite format 3\0",
                "bead_id={BEAD_ID} case=small_header_stack_buffer_ok"
            );

            // Verify page size field.
            let page_size = u16::from_be_bytes([header[16], header[17]]);
            assert_eq!(
                page_size, 4096,
                "bead_id={BEAD_ID} case=header_page_size_correct"
            );
        });
    }

    // --- test_page_decode_bounds_checked ---

    #[test]
    fn test_page_decode_bounds_checked() {
        run_async_test(|| async {
            // Verify that page structures are decoded with bounds-checked reads
            // in safe Rust — no transmute of variable-length formats.
            //
            // We simulate decoding a B-tree page header from a cached page.
            let (cx, file) = setup();

            // Write a page with a simulated B-tree leaf header.
            let mut page_data = vec![0u8; 4096];
            page_data[0] = 0x0D; // leaf table b-tree page type
            page_data[3..5].copy_from_slice(&10u16.to_be_bytes()); // cell count = 10
            page_data[5..7].copy_from_slice(&100u16.to_be_bytes()); // cell content offset
            file.write(&cx, &page_data, 0).await.unwrap();

            // Read into cache.
            let mut cache = PageCache::new(PageSize::DEFAULT);
            let page = cache.read_page(&cx, &file, PageNumber::ONE).await.unwrap();

            // Bounds-checked decode: every access goes through slice indexing.
            let page_type = page[0];
            assert_eq!(page_type, 0x0D, "bead_id={BEAD_ID} case=page_decode_type");

            let cell_count = u16::from_be_bytes([page[3], page[4]]);
            assert_eq!(
                cell_count, 10,
                "bead_id={BEAD_ID} case=page_decode_cell_count"
            );

            let content_offset = u16::from_be_bytes([page[5], page[6]]);
            assert_eq!(
                content_offset, 100,
                "bead_id={BEAD_ID} case=page_decode_content_offset"
            );

            // Out of bounds access panics (safe Rust guarantee).
            // We verify by checking the page length is exactly page_size.
            assert_eq!(
                page.len(),
                4096,
                "bead_id={BEAD_ID} case=page_decode_bounds_checked"
            );
        });
    }

    // --- Cache operation tests ---

    #[test]
    fn test_cache_insert_fresh_zeroed() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;

        let data = cache.insert_fresh(page1).unwrap();
        assert!(
            data.iter().all(|&b| b == 0),
            "bead_id={BEAD_ID} case=insert_fresh_zeroed"
        );
        assert_eq!(data.len(), 4096);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn test_cache_get_mut_modifies_in_place() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;

        cache.insert_fresh(page1).unwrap();
        let data = cache.get_mut(page1).unwrap();
        data[0] = 0xFF;
        data[4095] = 0xEE;

        let read_back = cache.get(page1).unwrap();
        assert_eq!(read_back[0], 0xFF);
        assert_eq!(read_back[4095], 0xEE);
    }

    #[test]
    fn test_cache_evict_returns_to_pool() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;

        assert_eq!(cache.pool().available(), 0);
        cache.insert_fresh(page1).unwrap();
        assert_eq!(cache.pool().available(), 0); // buffer is in use

        assert!(cache.evict(page1));
        assert!(!cache.contains(page1));
        // Buffer returned to pool via PageBuf::Drop.
        assert_eq!(
            cache.pool().available(),
            1,
            "bead_id={BEAD_ID} case=evict_returns_to_pool"
        );
    }

    #[test]
    fn test_cache_evict_nonexistent() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;
        assert!(!cache.evict(page1));
    }

    #[test]
    fn test_cache_clear_returns_all_to_pool() {
        let mut cache = PageCache::new(PageSize::DEFAULT);

        for i in 1..=5u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.insert_fresh(pn).unwrap();
        }
        assert_eq!(cache.len(), 5);
        assert_eq!(cache.pool().available(), 0);

        cache.clear();
        assert_eq!(cache.len(), 0);
        assert_eq!(
            cache.pool().available(),
            5,
            "bead_id={BEAD_ID} case=clear_returns_all_to_pool"
        );
    }

    #[test]
    fn test_cache_multiple_pages() {
        run_async_test(|| async {
            let (cx, file) = setup();

            // Write 3 pages with distinct content.
            for i in 0..3u32 {
                let seed = u8::try_from(i).expect("i <= 2");
                let data = vec![(seed + 1) * 0x11; 4096];
                let offset = u64::from(i) * 4096;
                file.write(&cx, &data, offset).await.unwrap();
            }

            let mut cache = PageCache::new(PageSize::DEFAULT);

            for i in 1..=3u32 {
                let pn = PageNumber::new(i).unwrap();
                let page = cache.read_page(&cx, &file, pn).await.unwrap();
                let expected = u8::try_from(i).expect("i <= 3") * 0x11;
                assert!(
                    page.iter().all(|&b| b == expected),
                    "bead_id={BEAD_ID} case=multiple_pages page={i} expected={expected:#x}"
                );
            }

            assert_eq!(cache.len(), 3);
        });
    }

    #[test]
    fn test_cache_write_page_roundtrip() {
        run_async_test(|| async {
            let (cx, file) = setup();

            let mut cache = PageCache::new(PageSize::DEFAULT);
            let page1 = PageNumber::ONE;

            // Insert a fresh page, modify it, write to VFS.
            let data = cache.insert_fresh(page1).unwrap();
            data.fill(0xCD);

            cache.write_page(&cx, &file, page1).await.unwrap();

            // Read back from VFS directly (bypassing cache).
            let mut verify = vec![0u8; 4096];
            file.read(&cx, &mut verify, 0).await.unwrap();
            assert!(
                verify.iter().all(|&b| b == 0xCD),
                "bead_id={BEAD_ID} case=write_page_roundtrip"
            );
        });
    }

    #[test]
    fn test_page_offset_calculation() {
        // Page 1 starts at offset 0.
        assert_eq!(
            page_offset(PageNumber::ONE, PageSize::DEFAULT),
            0,
            "bead_id={BEAD_ID} case=page_offset_page1"
        );

        // Page 2 starts at 4096.
        let p2 = PageNumber::new(2).unwrap();
        assert_eq!(
            page_offset(p2, PageSize::DEFAULT),
            4096,
            "bead_id={BEAD_ID} case=page_offset_page2"
        );

        // Page 100 with 512-byte pages starts at 99 * 512 = 50688.
        let p100 = PageNumber::new(100).unwrap();
        let ps512 = PageSize::new(512).unwrap();
        assert_eq!(
            page_offset(p100, ps512),
            50688,
            "bead_id={BEAD_ID} case=page_offset_page100_512"
        );
    }

    // --- E2E: combined zero-copy verification ---

    #[test]
    fn test_e2e_zero_copy_io_no_allocations() {
        run_async_test(|| async {
            // E2E: run a read-heavy workload (simulated point lookups) and
            // verify that steady-state reads are allocation-free by checking
            // pool reuse and pointer stability.
            let (cx, file) = setup();

            // Write 10 pages with distinct content.
            let num_pages: u32 = 10;
            for i in 0..num_pages {
                let byte = u8::try_from(i).expect("i <= 9").wrapping_add(0x10);
                let data = vec![byte; 4096];
                file.write(&cx, &data, u64::from(i) * 4096).await.unwrap();
            }

            let mut cache = PageCache::new(PageSize::DEFAULT);

            // Phase 1: Cold reads — pages load from VFS into cache.
            let mut ptrs: Vec<usize> = Vec::with_capacity(num_pages as usize);
            for i in 1..=num_pages {
                let pn = PageNumber::new(i).unwrap();
                let page = cache.read_page(&cx, &file, pn).await.unwrap();
                ptrs.push(page.as_ptr() as usize);
            }

            // Phase 2: Hot reads — all pages are cached.  Verify no new
            // allocations by checking pointer stability.
            for round in 0..5u32 {
                for i in 1..=num_pages {
                    let pn = PageNumber::new(i).unwrap();
                    let page = cache.get(pn).unwrap();
                    let ptr = page.as_ptr() as usize;
                    assert_eq!(
                        ptr,
                        ptrs[(i - 1) as usize],
                        "bead_id={BEAD_ID} case=e2e_pointer_stable \
                         round={round} page={i}"
                    );

                    // Verify data correctness.
                    let expected = u8::try_from(i - 1).expect("i - 1 <= 9").wrapping_add(0x10);
                    assert!(
                        page.iter().all(|&b| b == expected),
                        "bead_id={BEAD_ID} case=e2e_data_correct \
                         round={round} page={i}"
                    );
                }
            }

            // Phase 3: Evict and re-read — pool reuse avoids new allocation.
            let pool_available_before = cache.pool().available();
            let old_ptr = ptrs[0];

            cache.evict(PageNumber::ONE);
            assert_eq!(
                cache.pool().available(),
                pool_available_before + 1,
                "bead_id={BEAD_ID} case=e2e_evict_returns_to_pool"
            );

            // Re-read page 1: should reuse pool buffer (no new heap alloc).
            let page1_reread = cache.read_page(&cx, &file, PageNumber::ONE).await.unwrap();
            let new_ptr = page1_reread.as_ptr() as usize;

            // The recycled buffer from the pool should be the same allocation.
            assert_eq!(
                new_ptr, old_ptr,
                "bead_id={BEAD_ID} case=e2e_pool_reuse_after_evict \
                 Expected recycled buffer at {old_ptr:#x}, got {new_ptr:#x}"
            );

            // Summary (grep-friendly).
            eprintln!("pages_cached={}", cache.len());
            eprintln!("pool_available={}", cache.pool().available());
            eprintln!("pointer_checks_passed={}", num_pages * 5 + 1);
        });
    }

    // --- Debug ---

    #[test]
    fn test_page_cache_debug() {
        let cache = PageCache::new(PageSize::DEFAULT);
        let debug = format!("{cache:?}");
        assert!(
            debug.contains("PageCache"),
            "bead_id={BEAD_ID} case=debug_format"
        );
    }

    #[test]
    fn test_metrics_snapshot_and_reset() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;

        assert!(cache.get(page1).is_none());
        let fresh = cache.insert_fresh(page1).unwrap();
        fresh[0] = 7;
        assert!(cache.get(page1).is_some());
        assert!(cache.evict(page1));

        let snapshot = cache.metrics_snapshot();
        assert_eq!(snapshot.hits, 1, "bead_id={BEAD_ID} case=metrics_hits");
        assert_eq!(snapshot.misses, 1, "bead_id={BEAD_ID} case=metrics_misses");
        assert_eq!(snapshot.admits, 1, "bead_id={BEAD_ID} case=metrics_admits");
        assert_eq!(
            snapshot.evictions, 1,
            "bead_id={BEAD_ID} case=metrics_evictions"
        );
        assert_eq!(
            snapshot.total_accesses(),
            2,
            "bead_id={BEAD_ID} case=metrics_total_accesses"
        );
        assert!(
            (snapshot.hit_rate_percent() - 50.0).abs() < f64::EPSILON,
            "bead_id={BEAD_ID} case=metrics_hit_rate"
        );
        let efficiency = snapshot.efficiency_snapshot();
        assert_eq!(
            efficiency.hits, snapshot.hits,
            "bead_id={BEAD_ID} case=metrics_efficiency_hits"
        );
        assert_eq!(
            efficiency.misses, snapshot.misses,
            "bead_id={BEAD_ID} case=metrics_efficiency_misses"
        );
        assert_eq!(
            efficiency.evictions, snapshot.evictions,
            "bead_id={BEAD_ID} case=metrics_efficiency_evictions"
        );
        assert!(
            (efficiency.hit_rate_percent() - snapshot.hit_rate_percent()).abs() < f64::EPSILON,
            "bead_id={BEAD_ID} case=metrics_efficiency_hit_rate"
        );

        cache.reset_metrics();
        let reset = cache.metrics_snapshot();
        assert_eq!(reset.hits, 0, "bead_id={BEAD_ID} case=reset_hits");
        assert_eq!(reset.misses, 0, "bead_id={BEAD_ID} case=reset_misses");
        assert_eq!(reset.admits, 0, "bead_id={BEAD_ID} case=reset_admits");
        assert_eq!(reset.evictions, 0, "bead_id={BEAD_ID} case=reset_evictions");
    }

    #[test]
    fn test_page_cache_s3_fifo_evict_any_keeps_hot_pages() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::with_limits(
            4, 1, 1, 1,
        )));

        let hot_a = PageNumber::ONE;
        let hot_b = PageNumber::new(2).unwrap();
        let cold_a = PageNumber::new(3).unwrap();
        let cold_b = PageNumber::new(4).unwrap();

        for page_no in [hot_a, hot_b, cold_a, cold_b] {
            let page = cache.insert_fresh(page_no).unwrap();
            page[0] = u8::try_from(page_no.get()).unwrap();
        }

        for _ in 0..8 {
            assert!(
                cache.get(hot_a).is_some(),
                "hot page A must remain readable"
            );
            assert!(
                cache.get(hot_b).is_some(),
                "hot page B must remain readable"
            );
        }

        assert!(
            cache.evict_any(),
            "S3-FIFO cache should evict one cold page"
        );
        assert!(
            cache.contains(hot_a),
            "hot page A should survive S3-FIFO eviction"
        );
        assert!(
            cache.contains(hot_b),
            "hot page B should survive S3-FIFO eviction"
        );
        assert_eq!(
            [cold_a, cold_b]
                .into_iter()
                .filter(|page_no| cache.contains(*page_no))
                .count(),
            1,
            "exactly one cold page should remain resident after one eviction"
        );

        let snapshot = cache.metrics_snapshot();
        assert_eq!(snapshot.cached_pages, 3, "one page should be evicted");
        assert!(
            snapshot.t2_size >= 1,
            "S3-FIFO metrics should expose a non-empty main queue after hot re-access"
        );
    }

    #[test]
    fn test_page_cache_s3_fifo_adaptive_reports_real_queue_metrics_bd_86ct9() {
        // bd-86ct9: S3FifoAdaptive delegates queue_snapshot to its inner S3-FIFO
        // tracker, so metrics_snapshot must report its real t1/t2/b1/p metrics
        // rather than the degenerate (cached, 0, 0, cached) fallback the match arm
        // previously fell through to for this policy.
        let mut cache = PageCache::new(PageSize::DEFAULT);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3FifoAdaptive(
            S3FifoConfig::with_limits(4, 1, 1, 1),
        ));

        let hot_a = PageNumber::ONE;
        let hot_b = PageNumber::new(2).unwrap();
        let cold_a = PageNumber::new(3).unwrap();
        let cold_b = PageNumber::new(4).unwrap();

        for page_no in [hot_a, hot_b, cold_a, cold_b] {
            let page = cache.insert_fresh(page_no).unwrap();
            page[0] = u8::try_from(page_no.get()).unwrap();
        }

        // Re-access the hot pages so they promote into the main (T2) queue.
        for _ in 0..8 {
            assert!(
                cache.get(hot_a).is_some(),
                "hot page A must remain readable"
            );
            assert!(
                cache.get(hot_b).is_some(),
                "hot page B must remain readable"
            );
        }

        assert!(
            cache.evict_any(),
            "adaptive S3-FIFO should evict a cold page"
        );

        let snapshot = cache.metrics_snapshot();
        assert!(
            snapshot.t2_size >= 1,
            "S3FifoAdaptive must expose a non-empty main queue (bd-86ct9): before the \
             fix this policy fell through to the degenerate t2=0 metric"
        );
    }

    #[test]
    fn test_sharded_page_cache_s3_fifo_adaptive_reports_real_queue_metrics_bd_86ct9() {
        for fast_path in [true, false] {
            let mut cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 4, 1);
            if fast_path {
                cache.enable_fast_path();
            }
            cache.set_eviction_policy(PageCacheEvictionPolicy::S3FifoAdaptive(
                S3FifoConfig::with_limits(4, 1, 1, 1),
            ));
            for raw in 1..=4 {
                let page_no = PageNumber::new(raw).unwrap();
                cache.insert_buffer(page_no, track_q_page_buf(page_no));
            }
            for _ in 0..8 {
                for raw in [1, 2] {
                    let page_no = PageNumber::new(raw).unwrap();
                    let data = cache.get_copy(page_no).expect("hot resident page");
                    assert_track_q_page(page_no, &data);
                }
            }
            assert!(cache.evict_any(), "one cold page must be evicted");
            let snapshot = cache.metrics_snapshot();
            assert_eq!(snapshot.cached_pages, 3);
            assert!(
                snapshot.t2_size >= 1,
                "adaptive main-queue metrics must survive fast_path={fast_path}: {snapshot:?}"
            );
            for raw in [1, 2] {
                let page_no = PageNumber::new(raw).unwrap();
                let data = cache.get_copy(page_no).expect("hot page survives eviction");
                assert_track_q_page(page_no, &data);
            }
        }
    }

    #[test]
    fn test_sharded_page_cache_s3_fifo_evict_any_keeps_hot_pages() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::with_limits(
            4, 1, 1, 1,
        )));

        let hot_a = PageNumber::ONE;
        let hot_b = PageNumber::new(2).unwrap();
        let cold_a = PageNumber::new(3).unwrap();
        let cold_b = PageNumber::new(4).unwrap();

        for page_no in [hot_a, hot_b, cold_a, cold_b] {
            cache.insert_buffer(page_no, track_q_page_buf(page_no));
        }

        for _ in 0..8 {
            assert!(
                cache.get_copy(hot_a).is_some(),
                "hot shard page A must remain readable"
            );
            assert!(
                cache.get_copy(hot_b).is_some(),
                "hot shard page B must remain readable"
            );
        }

        assert!(
            cache.evict_any(),
            "sharded S3-FIFO cache should evict one cold page"
        );
        assert!(
            cache.contains(hot_a),
            "hot shard page A should survive S3-FIFO eviction"
        );
        assert!(
            cache.contains(hot_b),
            "hot shard page B should survive S3-FIFO eviction"
        );
        assert_eq!(
            [cold_a, cold_b]
                .into_iter()
                .filter(|page_no| cache.contains(*page_no))
                .count(),
            1,
            "exactly one cold shard page should remain resident after one eviction"
        );

        let snapshot = cache.metrics_snapshot();
        assert_eq!(
            snapshot.cached_pages, 3,
            "one sharded page should be evicted"
        );
        assert!(
            snapshot.t2_size >= 1,
            "S3-FIFO metrics should expose a non-empty main queue for sharded cache"
        );
    }

    /// GH #197: a cache-miss fill that raced with a concurrent writer must
    /// not overwrite the newer resident image the writer installed while the
    /// miss I/O was in flight.
    ///
    /// The controlled VFS publishes the replacement after copying its stale
    /// bytes into the miss buffer but before the read future returns. The
    /// miss-fill therefore loses an actual post-I/O admission race rather than
    /// relying on the caller callback, which runs only after cache admission.
    #[test]
    fn gh_197_late_miss_fill_does_not_overwrite_newer_resident_page() {
        run_async_test(|| async {
            let cx = Cx::new();
            let page_size = PageSize::DEFAULT.as_usize();
            let page_no = PageNumber::new(7).unwrap();
            let mut stale_file = vec![0_u8; page_size * usize::try_from(page_no.get()).unwrap()];
            let page_offset = usize::try_from(page_offset(page_no, PageSize::DEFAULT)).unwrap();
            stale_file[page_offset..page_offset + page_size].fill(0x11);
            let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
            let file = ControlledReadFile::publishing_replacement(
                stale_file,
                Arc::clone(&cache),
                page_no,
                0x22,
                false,
            );
            cache
                .read_page(&cx, &file, page_no, |authoritative| {
                    assert!(
                        authoritative.iter().all(|&byte| byte == 0x22),
                        "the caller must observe the newer resident image, not stale VFS bytes"
                    );
                })
                .await
                .expect("miss read");

            let resident = cache
                .get_copy(page_no)
                .expect("page must be resident after the race");
            assert!(
                resident.iter().all(|&b| b == 0x22),
                "newer resident image must win over the stale late miss-fill (GH #197)"
            );
        });
    }

    #[test]
    fn cache_page_budget_shrink_and_admission_cover_every_tier() {
        for fast_path in [false, true] {
            let mut cache = ShardedPageCache::with_pool_and_shards_and_flat_capacity(
                PageBufPool::new(PageSize::DEFAULT, 64),
                PageSize::DEFAULT,
                4,
                2,
            );
            if fast_path {
                cache.enable_fast_path();
            }
            assert_eq!(cache.cache_page_budget(), usize::MAX);
            cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(64)));
            let resident_count = MAX_PROBE_LENGTH + 1;
            let pages = if fast_path {
                (1..=u32::try_from(resident_count).unwrap())
                    .map(|page| PageNumber::new(page).unwrap())
                    .collect::<Vec<_>>()
            } else {
                let bucket = cache.flat_slots.hash_pgno(PageNumber::ONE.get());
                track_q_collision_pages(&cache.flat_slots, bucket, resident_count)
            };
            for (index, &page) in pages.iter().enumerate() {
                let mut buffer = cache.pool.acquire().unwrap();
                buffer.as_mut_slice().fill(u8::try_from(index + 1).unwrap());
                cache.insert_buffer(page, buffer);
            }
            if !fast_path {
                assert!(cache.shards.iter().any(|shard| !shard.lock().pages.is_empty()));
            }
            let retained = cache.get_shared(pages[0]).unwrap();
            let before = cache.metrics_lightweight_snapshot();
            assert_eq!(before.cached_pages, resident_count);
            assert_eq!(before.cache_page_budget, usize::MAX);
            cache.set_cache_page_budget(2);
            let after = cache.metrics_lightweight_snapshot();
            assert_eq!(after.cache_page_budget, 2);
            assert_eq!(after.cached_pages, 2);
            assert_eq!(
                after.evictions - before.evictions,
                u64::try_from(resident_count - 2).unwrap()
            );
            assert_eq!(after.pool_capacity, 64);
            assert!(retained.as_bytes().iter().all(|&byte| byte == 1));

            for raw_page in 9..=24 {
                cache.insert_buffer(
                    PageNumber::new(raw_page).unwrap(),
                    cache.pool.acquire().unwrap(),
                );
                assert_eq!(cache.budget_resident_pages(), 2);
            }
            cache.set_cache_page_budget(0);
            assert_eq!(cache.budget_resident_pages(), 0);
            cache.insert_buffer(PageNumber::ONE, cache.pool.acquire().unwrap());
            assert_eq!(cache.budget_resident_pages(), 0);
            cache.set_cache_page_budget(usize::MAX);
            assert_eq!(cache.cache_page_budget(), usize::MAX);
            assert_eq!(cache.pool.capacity(), 64);
            assert_eq!(cache.diagnostic_snapshot_calls.load(Ordering::Relaxed), 0);
            assert_eq!(
                cache.reconstructed_victim_scan_calls.load(Ordering::Relaxed),
                0
            );
        }
    }

    #[test]
    fn cache_page_budget_concurrent_setters_publish_matching_policy() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 64);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(64)));
        cache.set_cache_page_budget(64);
        let start = std::sync::Barrier::new(5);
        std::thread::scope(|scope| {
            for budget in [0, 1, 17, 64] {
                let cache = &cache;
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    for _ in 0..256 {
                        cache.set_cache_page_budget(budget);
                    }
                });
            }
            start.wait();
            for _ in 0..4_096 {
                let tracker = cache.eviction_policy.lock();
                let PageCacheEvictionPolicy::S3Fifo(config) = tracker.policy() else {
                    panic!("resizing must retain the configured eviction policy kind");
                };
                assert_eq!(config.capacity(), cache.cache_page_budget().max(1));
            }
        });
        assert_eq!(cache.pool.capacity(), 64);
    }

    #[test]
    fn cache_page_budget_preserves_dirty_bytes_until_successful_writeback() {
        run_async_test(|| async {
            for fast_path in [false, true] {
                let (cx, file) = setup();
                let mut cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 8);
                if fast_path {
                    cache.enable_fast_path();
                }
                cache
                    .insert_fresh(PageNumber::ONE, |bytes| bytes.fill(0xD7))
                    .unwrap();
                cache.insert_buffer(PageNumber::new(2).unwrap(), cache.pool.acquire().unwrap());
                cache.set_cache_page_budget(0);
                assert_eq!(cache.budget_resident_pages(), 1);
                assert_eq!(cache.metrics_snapshot().dirty_ratio_pct, 100);
                let retained = cache.get_shared(PageNumber::ONE).unwrap();
                cache.write_page(&cx, &file, PageNumber::ONE).await.unwrap();
                assert_eq!(cache.budget_resident_pages(), 0);
                let mut persisted = vec![0; PageSize::DEFAULT.as_usize()];
                assert_eq!(
                    file.read(&cx, &mut persisted, 0).await.unwrap(),
                    persisted.len()
                );
                assert!(persisted.iter().all(|&byte| byte == 0xD7));
                assert_eq!(retained.as_bytes(), persisted);
            }
        });
    }

    #[test]
    fn cache_page_budget_zero_read_returns_newer_writer_image_without_rereading() {
        run_async_test(|| async {
            for fast_path in [false, true] {
                for dirty in [false, true] {
                    let cx = Cx::new();
                    let mut cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 8);
                    if fast_path {
                        cache.enable_fast_path();
                    }
                    cache.set_cache_page_budget(0);
                    let cache = Arc::new(cache);
                    let file = ControlledReadFile::publishing_replacement(
                        vec![0x11; PageSize::DEFAULT.as_usize()],
                        Arc::clone(&cache),
                        PageNumber::ONE,
                        0xA9,
                        dirty,
                    );
                    let value = cache
                        .read_page(&cx, &file, PageNumber::ONE, |bytes| {
                            assert!(bytes.iter().all(|&byte| byte == 0xA9));
                            bytes[0]
                        })
                        .await
                        .unwrap();
                    assert_eq!(value, 0xA9);
                    assert_eq!(file.read_calls(), 1);
                    assert_eq!(cache.budget_resident_pages(), usize::from(dirty));
                    assert!(cache.in_flight_reads.lock().is_empty());
                }
            }
        });
    }

    #[test]
    fn clean_reclaim_keeps_a_newer_image_until_the_read_finishes_in_every_tier() {
        run_async_test(|| async {
            for (fast, overflow) in [(true, false), (false, false), (false, true)] {
                let mut cache = ShardedPageCache::with_pool_and_shards_and_flat_capacity(
                    PageBufPool::new(PageSize::DEFAULT, 64),
                    PageSize::DEFAULT,
                    4,
                    64,
                );
                if fast {
                    cache.enable_fast_path();
                }
                if overflow {
                    // Fill page one's probe chain with dirty pages: its new
                    // image and the second clean candidate must use overflow.
                    let bucket = cache.flat_slots.hash_pgno(1);
                    for page in track_q_collision_pages(&cache.flat_slots, bucket, MAX_PROBE_LENGTH + 1)
                        .into_iter().skip(1)
                    {
                        cache.insert_fresh(page, |bytes| bytes.fill(0xDD)).unwrap();
                    }
                }
                let dirty = cache.budget_resident_pages();
                let cache = Arc::new(cache);
                let writing = Arc::clone(&cache);
                let file = ControlledReadFile::after_first_read(
                    vec![0x11; PageSize::DEFAULT.as_usize()],
                    move || {
                        let mut newer = writing.pool.acquire().unwrap();
                        newer.as_mut_slice().fill(0xA9);
                        writing.insert_buffer(PageNumber::ONE, newer);
                        if overflow {
                            assert!(writing.shards[writing.shard_index(PageNumber::ONE)]
                                .lock().contains(PageNumber::ONE));
                        }
                        // The newer image is clean but cannot be given to a
                        // writer as a spare buffer while this read is pending.
                        assert!(!writing.evict_clean_any());

                        let bucket = writing.flat_slots.hash_pgno(1);
                        let spare = *track_q_collision_pages(&writing.flat_slots, bucket, MAX_PROBE_LENGTH + 2)
                            .last().unwrap();
                        writing.insert_buffer(spare, writing.pool.acquire().unwrap());
                        assert!(writing.evict_clean_any());
                        assert!(!writing.contains(spare));
                        writing.set_cache_page_budget(dirty);
                        assert_eq!(writing.budget_resident_pages(), dirty + 1);
                    },
                );
                let cx = Cx::new();
                let bytes = cache.read_page_copy(&cx, &file, PageNumber::ONE).await.unwrap();
                assert!(bytes.iter().all(|&byte| byte == 0xA9));
                assert_eq!(file.read_calls(), 1);
                assert_eq!(cache.budget_resident_pages(), dirty);
            }
        });
    }

    #[test]
    fn cache_page_budget_cancelled_read_reclaims_and_hands_off_at_zero() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 8);
        cache.set_cache_page_budget(0);
        let file =
            ControlledReadFile::first_pending_then_ready(vec![0x6B; PageSize::DEFAULT.as_usize()]);
        let cx = Cx::new();
        let mut leader = Box::pin(cache.read_page(&cx, &file, PageNumber::ONE, |data| data[0]));
        let mut follower = Box::pin(cache.read_page(&cx, &file, PageNumber::ONE, |data| data[0]));
        let mut task_cx = Context::from_waker(Waker::noop());
        assert!(leader.as_mut().poll(&mut task_cx).is_pending());
        assert!(follower.as_mut().poll(&mut task_cx).is_pending());
        // More admissions than the entire buffer pool while page 1's I/O is
        // suspended. Its flight cannot pin any of these unrelated pages.
        for raw in 2..=128 {
            cache.insert_buffer(PageNumber::new(raw).unwrap(), cache.pool.acquire().unwrap());
            assert_eq!(cache.budget_resident_pages(), 0, "page {raw} stayed pinned");
        }
        drop(leader);
        assert_eq!(
            cache.budget_resident_pages(),
            0,
            "cancellation resumes trimming"
        );
        assert!(matches!(
            follower.as_mut().poll(&mut task_cx),
            Poll::Ready(Ok(0x6B))
        ));
        assert_eq!(file.read_calls(), 2);
        assert_eq!(cache.budget_resident_pages(), 0);
        assert!(cache.in_flight_reads.lock().is_empty());
    }

    #[test]
    fn cache_page_budget_read_error_releases_flight_and_deferred_clean_pages() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};

        let cache = Arc::new(ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 8));
        cache.set_cache_page_budget(0);
        let file = ControlledReadFile::publishing_replacement(
            vec![0x11; 16],
            Arc::clone(&cache),
            PageNumber::ONE,
            0xA9,
            false,
        );
        let cx = Cx::new();
        let mut read = Box::pin(cache.read_page(&cx, &file, PageNumber::ONE, |_| -> () {
            panic!("a short VFS read must never call the user callback");
        }));
        let mut task_cx = Context::from_waker(Waker::noop());
        assert!(matches!(
            read.as_mut().poll(&mut task_cx),
            Poll::Ready(Err(FrankenError::DatabaseCorrupt { .. }))
        ));
        assert_eq!(file.read_calls(), 1);
        assert_eq!(cache.budget_resident_pages(), 0);
        assert!(cache.in_flight_reads.lock().is_empty());
    }

    /// bd-w4pr1.13.18: a finishing read leader removes the page's in-flight
    /// entry only while it is its own flight. A newer flight registered for the
    /// same page stays for its followers; removing the entry by page number
    /// alone would strand them behind a second read.
    #[test]
    fn test_in_flight_finish_removes_only_its_own_flight() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let page_no = PageNumber::new(7).unwrap();
        let InFlightReadRole::Leader(mut leader) = cache.claim_in_flight_read(page_no) else {
            panic!("the first claim of a page leads its read");
        };
        let newer = Arc::new(InFlightPageRead::new());
        cache
            .in_flight_reads
            .lock()
            .insert(page_no, Arc::clone(&newer));
        leader.finish();
        assert!(
            cache
                .in_flight_reads
                .lock()
                .get(&page_no)
                .is_some_and(|current| Arc::ptr_eq(current, &newer)),
            "the newer flight stays registered"
        );
        drop(leader);
        assert_eq!(cache.in_flight_reads.lock().len(), 1);

        let other = PageNumber::new(8).unwrap();
        let InFlightReadRole::Leader(mut leader) = cache.claim_in_flight_read(other) else {
            panic!("the first claim of a page leads its read");
        };
        leader.finish();
        assert!(!cache.in_flight_reads.lock().contains_key(&other));
        assert!(cache.in_flight_reads.lock().contains_key(&page_no));
    }

    #[test]
    fn gh_197_late_miss_fill_preserves_dirty_resident_page() {
        run_async_test(|| async {
            let cx = Cx::new();
            let page_size = PageSize::DEFAULT.as_usize();
            let page_no = PageNumber::new(7).unwrap();
            let mut stale_file = vec![0_u8; page_size * usize::try_from(page_no.get()).unwrap()];
            let page_offset = usize::try_from(page_offset(page_no, PageSize::DEFAULT)).unwrap();
            stale_file[page_offset..page_offset + page_size].fill(0x11);
            let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
            let file = ControlledReadFile::publishing_replacement(
                stale_file,
                Arc::clone(&cache),
                page_no,
                0xD3,
                true,
            );
            cache
                .read_page(&cx, &file, page_no, |authoritative| {
                    assert!(
                        authoritative.iter().all(|&byte| byte == 0xD3),
                        "the caller must observe the dirty resident image, not stale VFS bytes"
                    );
                })
                .await
                .expect("tiered miss read");

            let resident = cache
                .get_copy(page_no)
                .expect("dirty tiered page must remain resident");
            assert!(
                resident.iter().all(|&byte| byte == 0xD3),
                "stale miss-fill must never replace a dirty tiered image"
            );
            assert!(
                cache
                    .page_snapshots()
                    .iter()
                    .any(|snapshot| snapshot.page_no == page_no && snapshot.dirty),
                "the winning tiered writer image must retain its dirty state"
            );
        });
    }

    #[test]
    fn gh_197_fast_array_late_miss_fill_does_not_overwrite_newer_resident_page() {
        run_async_test(|| async {
            let cx = Cx::new();
            let page_size = PageSize::DEFAULT.as_usize();
            let page_no = PageNumber::new(7).unwrap();
            let mut stale_file = vec![0_u8; page_size * usize::try_from(page_no.get()).unwrap()];
            let page_offset = usize::try_from(page_offset(page_no, PageSize::DEFAULT)).unwrap();
            stale_file[page_offset..page_offset + page_size].fill(0x11);
            let cache = Arc::new(ShardedPageCache::new_single_connection(PageSize::DEFAULT));
            let file = ControlledReadFile::publishing_replacement(
                stale_file,
                Arc::clone(&cache),
                page_no,
                0x22,
                false,
            );
            cache
                .read_page(&cx, &file, page_no, |authoritative| {
                    assert!(
                        authoritative.iter().all(|&byte| byte == 0x22),
                        "the caller must observe the newer resident image, not stale VFS bytes"
                    );
                })
                .await
                .expect("fast miss read");

            let resident = cache
                .get_copy(page_no)
                .expect("fast-array page must remain resident after the race");
            assert!(
                resident.iter().all(|&byte| byte == 0x22),
                "newer fast-array image must win over the stale late miss-fill (GH #197)"
            );
        });
    }

    #[test]
    fn gh_197_fast_array_late_miss_fill_preserves_dirty_resident_page() {
        run_async_test(|| async {
            let cx = Cx::new();
            let page_size = PageSize::DEFAULT.as_usize();
            let page_no = PageNumber::new(7).unwrap();
            let mut stale_file = vec![0_u8; page_size * usize::try_from(page_no.get()).unwrap()];
            let page_offset = usize::try_from(page_offset(page_no, PageSize::DEFAULT)).unwrap();
            stale_file[page_offset..page_offset + page_size].fill(0x11);
            let cache = Arc::new(ShardedPageCache::new_single_connection(PageSize::DEFAULT));
            let file = ControlledReadFile::publishing_replacement(
                stale_file,
                Arc::clone(&cache),
                page_no,
                0xD4,
                true,
            );
            cache
                .read_page(&cx, &file, page_no, |authoritative| {
                    assert!(
                        authoritative.iter().all(|&byte| byte == 0xD4),
                        "the caller must observe the dirty resident image, not stale VFS bytes"
                    );
                })
                .await
                .expect("fast miss read");

            let resident = cache
                .get_copy(page_no)
                .expect("dirty fast-array page must remain resident");
            assert!(
                resident.iter().all(|&byte| byte == 0xD4),
                "stale miss-fill must never replace a dirty resident image"
            );
            assert!(
                cache
                    .page_snapshots()
                    .iter()
                    .any(|snapshot| snapshot.page_no == page_no && snapshot.dirty),
                "the winning writer image must retain its dirty state"
            );
        });
    }

    fn assert_clean_install_cannot_clear_newer_dirty_image(cache: Arc<ShardedPageCache>) {
        let page_no = PageNumber::new(7).unwrap();
        let clean_installed = Arc::new(std::sync::Barrier::new(2));
        let allow_clean_inserter_to_return = Arc::new(std::sync::Barrier::new(2));

        let clean_cache = Arc::clone(&cache);
        let clean_installed_worker = Arc::clone(&clean_installed);
        let allow_return_worker = Arc::clone(&allow_clean_inserter_to_return);
        let clean_inserter = std::thread::spawn(move || {
            let mut clean = clean_cache.pool().acquire().expect("acquire clean page");
            clean.as_mut_slice().fill(0xC1);
            clean_cache.insert_buffer_with_post_install(page_no, clean, || {
                clean_installed_worker.wait();
                allow_return_worker.wait();
            });
        });

        // Freeze the clean inserter immediately after its atomic install. A
        // newer writer now replaces that image and marks the replacement
        // dirty before the older call is allowed to finish.
        clean_installed.wait();
        cache
            .insert_fresh(page_no, |bytes| bytes.fill(0xD2))
            .expect("install newer dirty page");
        allow_clean_inserter_to_return.wait();
        clean_inserter.join().expect("clean inserter thread");

        let resident = cache
            .get_copy(page_no)
            .expect("newer dirty page must remain resident");
        assert!(
            resident.iter().all(|&byte| byte == 0xD2),
            "newer cache image must remain authoritative"
        );
        assert!(
            cache
                .page_snapshots()
                .iter()
                .any(|snapshot| snapshot.page_no == page_no && snapshot.dirty),
            "the older clean insertion must not clear the replacement's dirty state"
        );
    }

    #[test]
    fn clean_fast_array_insert_cannot_clear_newer_dirty_replacement() {
        assert_clean_install_cannot_clear_newer_dirty_image(Arc::new(
            ShardedPageCache::new_single_connection(PageSize::DEFAULT),
        ));
    }

    #[test]
    fn clean_tiered_insert_cannot_clear_newer_dirty_replacement() {
        assert_clean_install_cannot_clear_newer_dirty_image(Arc::new(ShardedPageCache::new(
            PageSize::DEFAULT,
        )));
    }

    #[test]
    fn gh_131_clean_eviction_never_discards_dirty_page() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 2);
        let clean_page = PageNumber::ONE;
        let dirty_page = PageNumber::new(2).unwrap();

        let clean_buf = cache.pool().acquire().unwrap();
        cache.insert_buffer(clean_page, clean_buf);
        cache
            .insert_fresh(dirty_page, |bytes| bytes[0] = 0xA5)
            .unwrap();
        assert_eq!(cache.pool().available(), 0, "pool must start saturated");

        assert!(
            cache.evict_clean_any(),
            "clean-cache recovery should reclaim the eligible page"
        );
        assert!(!cache.contains(clean_page));
        assert!(cache.contains(dirty_page));
        assert_eq!(cache.pool().available(), 1);

        assert!(
            !cache.evict_clean_any(),
            "dirty-only cache must fail closed rather than discard data"
        );
        assert!(cache.contains(dirty_page));
    }

    #[test]
    fn gh_131_clean_eviction_skips_buffers_from_other_allocators() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 1);
        for raw_page_no in 1..=8 {
            cache.insert_buffer(
                PageNumber::new(raw_page_no).unwrap(),
                PageBuf::new(PageSize::DEFAULT),
            );
        }
        let pooled_page = PageNumber::new(9).unwrap();
        cache.insert_buffer(pooled_page, cache.pool().acquire().unwrap());
        assert_eq!(cache.pool().available(), 0);

        assert!(cache.evict_clean_any());
        assert!(!cache.contains(pooled_page));
        assert_eq!(cache.pool().available(), 1);
        for raw_page_no in 1..=8 {
            assert!(cache.contains(PageNumber::new(raw_page_no).unwrap()));
        }
    }

    #[test]
    fn gh_326_saturated_clean_reclaim_never_builds_diagnostic_snapshot() {
        fn reclaim_without_snapshot(cache: &ShardedPageCache, tier: &str) -> PageBuf {
            let snapshots_before = cache.diagnostic_snapshot_calls.load(Ordering::Relaxed);
            let reclaimed = cache
                .take_clean_buffer()
                .unwrap_or_else(|| panic!("{tier} must expose one reclaimable pooled buffer"));
            assert_eq!(
                cache.diagnostic_snapshot_calls.load(Ordering::Relaxed),
                snapshots_before,
                "{tier} reclaim must not build the O(cache) diagnostic snapshot"
            );
            assert!(
                reclaimed.returns_to_pool(cache.pool()),
                "{tier} reclaim must return a buffer owned by this cache pool"
            );
            reclaimed
        }

        let mut fast_cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 2, 1);
        fast_cache.enable_fast_path();
        fast_cache
            .insert_fresh(PageNumber::ONE, |bytes| bytes[0] = 0xD1)
            .unwrap();
        let fast_clean_page = PageNumber::new(2).unwrap();
        let fast_buffer = fast_cache.pool().acquire().unwrap();
        fast_cache.insert_buffer(fast_clean_page, fast_buffer);
        let _fast_reclaimed = reclaim_without_snapshot(&fast_cache, "fast-array");
        assert!(
            fast_cache.contains(PageNumber::ONE),
            "fast-array reclaim must skip dirty pages"
        );
        assert!(!fast_cache.contains(fast_clean_page));

        let flat_cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 1, 1);
        let flat_buffer = flat_cache.pool().acquire().unwrap();
        flat_cache.insert_buffer(PageNumber::ONE, flat_buffer);
        let _flat_reclaimed = reclaim_without_snapshot(&flat_cache, "flat-slot");
        assert!(!flat_cache.contains(PageNumber::ONE));

        const STEADY_RESIDENTS: u32 = 64;
        const STEADY_RECLAIMS: u32 = 4_096;
        let steady_cache = ShardedPageCache::with_max_buffers_and_shards(
            PageSize::DEFAULT,
            usize::try_from(STEADY_RESIDENTS).unwrap(),
            4,
        );
        for raw_page_no in 1..=STEADY_RESIDENTS {
            let buffer = steady_cache.pool().acquire().unwrap();
            steady_cache.insert_buffer(PageNumber::new(raw_page_no).unwrap(), buffer);
        }
        steady_cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(
            usize::try_from(STEADY_RESIDENTS).unwrap(),
        )));
        assert_eq!(steady_cache.pool().available(), 0);
        let snapshots_before = steady_cache
            .diagnostic_snapshot_calls
            .load(Ordering::Relaxed);
        let reconstructed_scans_before = steady_cache
            .reconstructed_victim_scan_calls
            .load(Ordering::Relaxed);
        for raw_page_no in (STEADY_RESIDENTS + 1)..=(STEADY_RESIDENTS + STEADY_RECLAIMS) {
            let buffer = steady_cache
                .take_clean_buffer()
                .expect("steady saturated scan must keep reclaiming clean buffers");
            steady_cache.insert_buffer(PageNumber::new(raw_page_no).unwrap(), buffer);
        }
        assert_eq!(
            steady_cache
                .diagnostic_snapshot_calls
                .load(Ordering::Relaxed),
            snapshots_before,
            "repeated saturated reclaims must never rebuild diagnostic snapshots"
        );
        assert_eq!(
            steady_cache
                .reconstructed_victim_scan_calls
                .load(Ordering::Relaxed),
            reconstructed_scans_before,
            "repeated saturated reclaims must never rebuild policy residents"
        );
        assert_eq!(
            steady_cache.len(),
            usize::try_from(STEADY_RESIDENTS).unwrap()
        );
        assert_eq!(steady_cache.pool().available(), 0);

        let overflow_cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 1, 1);
        let target_bucket = overflow_cache.flat_slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(
            &overflow_cache.flat_slots,
            target_bucket,
            MAX_PROBE_LENGTH + 1,
        );
        for page_no in colliders.iter().copied().take(MAX_PROBE_LENGTH) {
            overflow_cache.insert_buffer(page_no, PageBuf::new(PageSize::DEFAULT));
        }
        let overflow_page = *colliders.last().unwrap();
        let overflow_buffer = overflow_cache.pool().acquire().unwrap();
        overflow_cache.insert_buffer(overflow_page, overflow_buffer);
        assert!(!overflow_cache.flat_slots.contains(overflow_page));
        assert!(
            overflow_cache.shards[overflow_cache.shard_index(overflow_page)]
                .lock()
                .contains(overflow_page)
        );

        let _overflow_reclaimed = reclaim_without_snapshot(&overflow_cache, "overflow-shard");
        assert!(!overflow_cache.contains(overflow_page));
        for page_no in colliders.iter().copied().take(MAX_PROBE_LENGTH) {
            assert!(
                overflow_cache.contains(page_no),
                "foreign flat-slot buffers must remain resident"
            );
        }
    }

    #[test]
    fn gh_131_clean_buffer_handoff_preserves_shared_page_snapshot() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 1);
        let page_no = PageNumber::ONE;
        let mut buffer = cache.pool().acquire().unwrap();
        buffer.fill(0xA7);
        cache.insert_buffer(page_no, buffer);
        let snapshot = cache
            .get_shared(page_no)
            .expect("clean cached page should publish a shared snapshot");

        let mut reclaimed = cache
            .take_clean_buffer()
            .expect("shared snapshot must not pin the independent pool buffer");
        reclaimed.fill(0xB8);

        assert!(!cache.contains(page_no));
        assert!(snapshot.as_bytes().iter().all(|byte| *byte == 0xA7));
        assert!(reclaimed.iter().all(|byte| *byte == 0xB8));
    }

    #[test]
    fn gh_131_flat_slot_reader_rejects_reused_slot_payload() {
        let cache = Arc::new(ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 2));
        let original_page = PageNumber::ONE;
        let mut original = PageBuf::new(PageSize::DEFAULT);
        original.fill(0xA1);
        cache.insert_buffer(original_page, original);
        let original_slot = cache.flat_slots.find_slot(original_page).unwrap();
        let replacement_page = (2..u32::MAX)
            .filter_map(PageNumber::new)
            .find(|candidate| {
                cache.flat_slots.hash_pgno(candidate.get()) == original_slot
                    && *candidate != original_page
            })
            .expect("a colliding replacement page must exist");

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let reader_cache = Arc::clone(&cache);
        let reader_barrier = Arc::clone(&barrier);
        let reader = std::thread::spawn(move || {
            reader_cache
                .flat_slots
                .get_copy_after_probe_barrier(original_page, &reader_barrier)
        });

        barrier.wait();
        assert!(cache.evict(original_page));
        let mut replacement = PageBuf::new(PageSize::DEFAULT);
        replacement.fill(0xB2);
        cache.insert_buffer(replacement_page, replacement);
        assert_eq!(
            cache.flat_slots.find_slot(replacement_page),
            Some(original_slot),
            "replacement must reuse the probed slot to exercise the race"
        );
        barrier.wait();

        assert_eq!(
            reader.join().unwrap(),
            None,
            "a reader for the evicted page must not observe replacement bytes"
        );
    }

    #[test]
    fn gh_131_authoritative_flat_update_purges_overflow_duplicate() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 3);
        let page_no = PageNumber::ONE;

        let mut flat = cache.pool().acquire().unwrap();
        flat.fill(0x11);
        cache.insert_buffer(page_no, flat);

        let mut stale = cache.pool().acquire().unwrap();
        stale.fill(0x22);
        let shard_idx = cache.shard_index(page_no);
        cache.shards[shard_idx]
            .lock()
            .insert_with_dirty_state(page_no, stale, false);

        let mut current = cache.pool().acquire().unwrap();
        current.fill(0x33);
        cache.insert_buffer(page_no, current);
        assert!(!cache.shards[shard_idx].lock().contains(page_no));
        assert!(
            cache
                .get_copy(page_no)
                .is_some_and(|bytes| bytes.iter().all(|byte| *byte == 0x33))
        );

        let reclaimed = cache.take_clean_buffer().unwrap();
        assert!(reclaimed.iter().all(|byte| *byte == 0x33));
        assert_eq!(cache.get_copy(page_no), None);
    }

    #[test]
    fn gh_131_concurrent_same_page_insertions_leave_one_authoritative_resident() {
        const WORKERS: usize = 8;
        const ROUNDS: usize = 128;
        const FINAL_BYTE: u8 = 0xA5;

        let cache = Arc::new(ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 1));
        let page_no = PageNumber::new(17).unwrap();
        let start = Arc::new(std::sync::Barrier::new(WORKERS + 1));
        let mut workers = Vec::with_capacity(WORKERS);

        for worker in 0..WORKERS {
            let cache = Arc::clone(&cache);
            let start = Arc::clone(&start);
            workers.push(std::thread::spawn(move || {
                start.wait();
                for round in 0..ROUNDS {
                    if (worker + round) % 3 == 0 {
                        cache.evict(page_no);
                    }
                    let mut buffer = PageBuf::new(PageSize::DEFAULT);
                    buffer.fill(u8::try_from(worker + 1).unwrap());
                    cache.insert_buffer(page_no, buffer);
                }
            }));
        }
        start.wait();
        for worker in workers {
            worker.join().unwrap();
        }

        let mut final_buffer = PageBuf::new(PageSize::DEFAULT);
        final_buffer.fill(FINAL_BYTE);
        cache.insert_buffer(page_no, final_buffer);

        let flat_residents = cache
            .flat_slots
            .iter_initialized_slots()
            .filter_map(PageSlot::stable_snapshot)
            .filter(|snapshot| snapshot.page_no == page_no)
            .count();
        let shard_idx = cache.shard_index(page_no);
        let shard_residents = usize::from(cache.shards[shard_idx].lock().contains(page_no));
        assert_eq!(flat_residents + shard_residents, 1);
        assert!(
            cache
                .get_copy(page_no)
                .is_some_and(|bytes| bytes.iter().all(|byte| *byte == FINAL_BYTE))
        );
    }

    #[test]
    fn gh_131_clean_buffer_handoff_reclaims_overflow_only_resident() {
        let resident_count = MAX_PROBE_LENGTH + 1;
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, resident_count);
        let target_bucket = cache.flat_slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(&cache.flat_slots, target_bucket, resident_count);

        for page_no in colliders.iter().copied() {
            let mut buffer = cache.pool().acquire().unwrap();
            buffer.fill(u8::try_from(page_no.get() & 0xff).unwrap());
            cache.insert_buffer(page_no, buffer);
        }
        assert_eq!(cache.pool().available(), 0, "pool must start saturated");

        let overflow_page = colliders
            .iter()
            .copied()
            .find(|page_no| !cache.flat_slots.contains(*page_no))
            .expect("one forced collider must reside only in overflow");
        let overflow_shard = cache.shard_index(overflow_page);
        assert!(cache.shards[overflow_shard].lock().contains(overflow_page));

        let reclaimed = cache
            .take_clean_buffer_at(overflow_page, None)
            .expect("clean overflow-only resident must be reclaimable");
        assert!(
            reclaimed
                .iter()
                .all(|byte| *byte == u8::try_from(overflow_page.get() & 0xff).unwrap())
        );
        assert!(!cache.contains(overflow_page));
        drop(reclaimed);
        assert_eq!(cache.pool().available(), 1);
    }

    #[test]
    fn test_s3_fifo_forget_preserves_wrapped_history_and_duplicates() {
        let pages: Vec<_> = (1..=5).map(|n| PageNumber::new(n).unwrap()).collect();
        let mut wrapped_cases = 0;
        for len in 0..=32 {
            for rotation in 0..64 {
                for forgotten in &pages {
                    let mut tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(8));
                    let capacity = tracker.access_trace.entries.capacity();
                    // Move the deque head before populating it, exercising both
                    // contiguous and split physical layouts with the same oracle.
                    tracker
                        .access_trace
                        .entries
                        .extend((0..capacity).map(|_| pages[0]));
                    for _ in 0..rotation {
                        tracker.access_trace.entries.pop_front();
                        tracker.access_trace.entries.push_back(pages[0]);
                    }
                    tracker.access_trace.entries.truncate(len);
                    for (i, page) in tracker.access_trace.entries.iter_mut().enumerate() {
                        *page = pages[i % 4];
                    }
                    wrapped_cases +=
                        usize::from(!tracker.access_trace.entries.as_slices().1.is_empty());
                    let expected: Vec<_> = tracker
                        .access_trace
                        .iter()
                        .filter(|page| page != forgotten)
                        .collect();
                    tracker.forget(*forgotten);
                    assert_eq!(tracker.access_trace.iter().collect::<Vec<_>>(), expected);
                    assert_eq!(tracker.access_trace.entries.capacity(), capacity);
                    tracker.forget(*forgotten);
                    assert_eq!(tracker.access_trace.iter().collect::<Vec<_>>(), expected);
                    // bd-w4pr1.13.18 (BF1): a forget on a sparse trace waits;
                    // the compaction leaves exactly the filtered entries.
                    tracker.access_trace.compact();
                    assert_eq!(
                        tracker
                            .access_trace
                            .entries
                            .iter()
                            .copied()
                            .collect::<Vec<_>>(),
                        expected
                    );
                    assert_eq!(tracker.access_trace.entries.capacity(), capacity);
                }
            }
        }
        assert!(
            wrapped_cases > 0,
            "the regression must exercise split deque storage"
        );
        for len in [64, 4096, 4097] {
            let mut tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(1024));
            tracker
                .access_trace
                .entries
                .extend((0..len).map(|_| pages[0]));
            tracker.forget(pages[0]);
            assert_eq!(
                tracker.access_trace.len(),
                if len <= 4096 { 0 } else { len }
            );
        }
    }

    /// bd-w4pr1.13.12: `forget` searches the trace a block at a time and moves
    /// the runs between occurrences as blocks. The oracle is a plain filter of
    /// the trace as it was. The cases put the forgotten page at block edges,
    /// next to the ring seam and several entries apart, on traces longer than
    /// one search block, for every position of the seam.
    #[test]
    fn test_s3_fifo_forget_matches_filter_across_blocks_and_ring_seam() {
        let forgotten = PageNumber::new(1_000_000).unwrap();
        let block = ACCESS_TRACE_SEARCH_BLOCK;
        let mut wrapped_cases = 0_usize;
        let mut cases_with_a_run_across_the_seam = 0_usize;
        for len in [
            0,
            1,
            2,
            block - 1,
            block,
            block + 1,
            2 * block - 1,
            2 * block,
            2 * block + 1,
            3 * block + 7,
            4 * block,
        ] {
            let positions: Vec<usize> = [
                0,
                1,
                block - 1,
                block,
                block + 1,
                len / 2,
                len.saturating_sub(2),
                len.saturating_sub(1),
            ]
            .into_iter()
            .filter(|position| *position < len)
            .collect();
            // No occurrence, each single occurrence, and each pair of them.
            let mut occurrence_sets: Vec<Vec<usize>> = vec![Vec::new()];
            for (i, first) in positions.iter().enumerate() {
                occurrence_sets.push(vec![*first]);
                for second in &positions[i + 1..] {
                    if second != first {
                        occurrence_sets.push(vec![*first, *second]);
                    }
                }
            }
            // And a dense one: every third entry.
            occurrence_sets.push((0..len).step_by(3).collect());

            for rotation in 0..4 * block {
                for occurrences in &occurrence_sets {
                    let populate = |entries: &mut VecDeque<PageNumber>| {
                        let capacity = entries.capacity();
                        entries.extend((0..capacity).map(|_| forgotten));
                        for _ in 0..rotation {
                            entries.pop_front();
                            entries.push_back(forgotten);
                        }
                        entries.truncate(len);
                        for (i, page) in entries.iter_mut().enumerate() {
                            *page = if occurrences.contains(&i) {
                                forgotten
                            } else {
                                PageNumber::new(u32::try_from(i + 1).unwrap()).unwrap()
                            };
                        }
                    };
                    let mut tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(block / 2));
                    let capacity = tracker.access_trace.entries.capacity();
                    assert!(capacity >= 4 * block);
                    populate(&mut tracker.access_trace.entries);
                    let front_len = tracker.access_trace.entries.as_slices().0.len();
                    wrapped_cases += usize::from(front_len < len);
                    cases_with_a_run_across_the_seam += usize::from(
                        occurrences
                            .first()
                            .is_some_and(|first| *first + 1 < front_len && front_len < len),
                    );
                    let expected: Vec<_> = tracker
                        .access_trace
                        .iter()
                        .filter(|page| *page != forgotten)
                        .collect();

                    // The block search itself, on the same ring layout, for
                    // every length (a forget on a sparse trace waits instead).
                    let mut ring = VecDeque::with_capacity(tracker.access_trace.max_entries);
                    populate(&mut ring);
                    assert_eq!(ring.as_slices().0.len(), front_len, "same ring layout");
                    let (front, back) = ring.as_mut_slices();
                    let kept = compact_access_trace_without(front, back, forgotten);
                    ring.truncate(kept);
                    assert_eq!(
                        ring.iter().copied().collect::<Vec<_>>(),
                        expected,
                        "block search: len {len}, rotation {rotation}, occurrences {occurrences:?}"
                    );

                    tracker.forget(forgotten);

                    assert_eq!(
                        tracker.access_trace.iter().collect::<Vec<_>>(),
                        expected,
                        "len {len}, rotation {rotation}, occurrences {occurrences:?}"
                    );
                    assert_eq!(tracker.access_trace.entries.capacity(), capacity);
                }
            }
        }
        assert!(wrapped_cases > 0, "split deque storage must be exercised");
        assert!(
            cases_with_a_run_across_the_seam > 0,
            "a kept run must cross from the back half into the front half"
        );
    }

    /// The eager access history the BF1 trace replaced (bd-w4pr1.13.18), kept
    /// as the oracle: record drops the oldest entry at the bound, forget
    /// removes every entry of the page unless the history is longer than
    /// 4,096 entries, clear empties it.
    struct EagerAccessHistory {
        entries: VecDeque<PageNumber>,
        max_entries: usize,
    }

    impl EagerAccessHistory {
        fn new(max_entries: usize) -> Self {
            Self {
                entries: VecDeque::new(),
                max_entries,
            }
        }

        fn record(&mut self, page_no: PageNumber) {
            if self.entries.len() >= self.max_entries {
                let _ = self.entries.pop_front();
            }
            self.entries.push_back(page_no);
        }

        fn forget(&mut self, page_no: PageNumber) {
            if self.entries.len() > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS {
                return;
            }
            self.entries.retain(|entry| *entry != page_no);
        }

        fn to_vec(&self) -> Vec<PageNumber> {
            self.entries.iter().copied().collect()
        }
    }

    /// xorshift64, so the generated histories repeat run to run.
    fn bd_w4pr1_13_18_next(state: &mut u64, bound: u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state % bound
    }

    /// bd-w4pr1.13.18 (lever BF1): the access trace whose forgets wait for a
    /// compaction keeps exactly the entries of the eager history, checked
    /// after generated records, forgets and clears at four bounds (64, 128,
    /// 4,000 = the default 500-page cache, 8,192). Phases alternate record-heavy,
    /// balanced and forget-heavy mixes, so both the sparse (waiting) and the
    /// dense (eager) forget run. Every case a naive waiting trace gets wrong
    /// must occur, and is counted:
    /// - a page recorded again while its forget waits: its new entries are live;
    /// - a full trace recorded into while forgets wait: the oldest LIVE entry
    ///   goes, not a dead one, and live entries under the bound stay;
    /// - a forget while waiting forgets hold the physical trace above 4,096
    ///   entries but the live one at or under it: the forget still applies;
    /// - compactions from the half bound and from a half-full table;
    /// - forgets skipped above 4,096 live entries, and eager forgets.
    #[test]
    fn test_bd_w4pr1_13_18_access_trace_forgets_like_the_eager_history() {
        let mut rng = 0x2545_F491_4F6C_DD1D_u64;
        let mut readmitted_while_waiting = 0_usize;
        let mut full_while_waiting = 0_usize;
        let mut above_4096_while_waiting = 0_usize;
        let mut half_bound_compactions = 0_usize;
        let mut table_compactions = 0_usize;
        let mut waiting_forgets = 0_usize;
        let mut eager_forgets = 0_usize;
        let mut skipped_forgets = 0_usize;
        for (max_entries, universe, phases) in [
            (64_usize, 40_u64, 120_usize),
            (128, 90, 120),
            (4_000, 700, 40),
            (8_192, 3_000, 30),
        ] {
            let mut trace = AccessTrace::new(max_entries);
            let mut eager = EagerAccessHistory::new(max_entries);
            let phase_len = max_entries.max(400);
            for phase in 0..phases {
                // Percent of steps that record; the rest forget, but for a
                // rare clear.
                let record_percent: u64 = match phase % 4 {
                    0 | 2 => 97,
                    1 => 50,
                    _ => 15,
                };
                for step in 0..phase_len {
                    let page_no = PageNumber::new(
                        u32::try_from(bd_w4pr1_13_18_next(&mut rng, universe) + 1).unwrap(),
                    )
                    .unwrap();
                    let roll = bd_w4pr1_13_18_next(&mut rng, 10_000);
                    let waiting = !trace.forgotten.is_empty();
                    let physical = trace.entries.len();
                    let mut notable = false;
                    if roll < 2 {
                        trace.clear();
                        eager.entries.clear();
                        notable = true;
                    } else if roll < record_percent * 100 {
                        if trace.forgotten.cut(page_no).is_some() {
                            readmitted_while_waiting += 1;
                            notable = true;
                        }
                        if waiting && physical >= max_entries {
                            full_while_waiting += 1;
                            notable = true;
                        }
                        trace.record(page_no);
                        eager.record(page_no);
                    } else {
                        let live = eager.entries.len();
                        if waiting && physical > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS {
                            above_4096_while_waiting +=
                                usize::from(live <= S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS);
                            notable = true;
                        }
                        if waiting && physical >= max_entries / 2 {
                            half_bound_compactions += 1;
                            notable = true;
                        } else if waiting && trace.forgotten.is_half_full() {
                            table_compactions += 1;
                            notable = true;
                        }
                        trace.forget(page_no);
                        eager.forget(page_no);
                        if live > S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS {
                            skipped_forgets += 1;
                        } else if trace.forgotten.cut(page_no) == Some(trace.entries.len()) {
                            waiting_forgets += 1;
                        } else if trace.forgotten.is_empty() && trace.entries.len() < physical {
                            eager_forgets += 1;
                        }
                    }
                    if notable || max_entries <= 128 || step.is_multiple_of(97) {
                        assert_eq!(
                            trace.iter().collect::<Vec<_>>(),
                            eager.to_vec(),
                            "bound {max_entries}, phase {phase}, step {step}"
                        );
                        assert_eq!(trace.len(), eager.entries.len());
                    }
                }
            }
            assert_eq!(trace.iter().collect::<Vec<_>>(), eager.to_vec());
            trace.compact();
            assert_eq!(
                trace.entries.iter().copied().collect::<Vec<_>>(),
                eager.to_vec(),
                "a compaction leaves exactly the live entries"
            );
        }
        for (name, count) in [
            ("readmitted while waiting", readmitted_while_waiting),
            ("recorded into a full trace while waiting", full_while_waiting),
            ("forgot above 4,096 physical while waiting", above_4096_while_waiting),
            ("half-bound compactions", half_bound_compactions),
            ("half-full table compactions", table_compactions),
            ("waiting forgets", waiting_forgets),
            ("eager forgets", eager_forgets),
            ("skipped forgets", skipped_forgets),
        ] {
            assert!(count > 0, "case never exercised: {name}");
        }
    }

    /// bd-w4pr1.13.18 (lever BF1): with forgets waiting, the S3-FIFO and ARC
    /// trackers choose the victims, and S3-FIFO reports the queue snapshot and
    /// assignments, of trackers replaying the eager history. A small cache
    /// model admits on a miss (an admission record and a read record, as the
    /// page cache does) and evicts a resident at random when over capacity.
    #[test]
    fn test_bd_w4pr1_13_18_trackers_replay_the_eager_history_while_forgets_wait() {
        let mut rng = 0x9E37_79B9_7F4A_7C15_u64;
        let mut checks_while_waiting = 0_usize;
        for capacity in [8_usize, 64, 200] {
            let s3_config = S3FifoConfig::new(capacity);
            let arc_config = ArcEvictionConfig::new(capacity);
            let mut s3 = S3FifoEvictionTracker::new(s3_config);
            let mut arc = ArcEvictionTracker::new(arc_config);
            let mut eager = EagerAccessHistory::new(s3.access_trace.max_entries);
            assert_eq!(arc.access_trace.max_entries, eager.max_entries);
            let mut residents: Vec<PageNumber> = Vec::new();
            let universe = u64::try_from(capacity * 3).unwrap();
            for step in 0_usize..6_000 {
                let page_no = PageNumber::new(
                    u32::try_from(bd_w4pr1_13_18_next(&mut rng, universe) + 1).unwrap(),
                )
                .unwrap();
                if residents.contains(&page_no) {
                    // A hit the page cache serves from a resident copy.
                    if bd_w4pr1_13_18_next(&mut rng, 4) == 0 {
                        s3.record_access(page_no);
                        arc.record_access(page_no);
                        eager.record(page_no);
                    }
                } else {
                    residents.push(page_no);
                    s3.record_admit(page_no);
                    arc.record_admit(page_no);
                    eager.record(page_no);
                    s3.record_access(page_no);
                    arc.record_access(page_no);
                    eager.record(page_no);
                    if residents.len() > capacity {
                        let victim_index = usize::try_from(bd_w4pr1_13_18_next(
                            &mut rng,
                            u64::try_from(residents.len()).unwrap(),
                        ))
                        .unwrap();
                        let victim = residents.swap_remove(victim_index);
                        s3.forget(victim);
                        arc.forget(victim);
                        eager.forget(victim);
                    }
                }
                if step.is_multiple_of(50) {
                    checks_while_waiting += usize::from(!s3.access_trace.forgotten.is_empty());
                    let mut s3_reference = S3FifoEvictionTracker::new(s3_config);
                    s3_reference.access_trace.entries = eager.entries.clone();
                    let mut arc_reference = ArcEvictionTracker::new(arc_config);
                    arc_reference.access_trace.entries = eager.entries.clone();
                    assert_eq!(
                        s3.choose_victim(&residents),
                        s3_reference.choose_victim(&residents),
                        "S3-FIFO victim, capacity {capacity}, step {step}"
                    );
                    assert_eq!(
                        s3.queue_snapshot(&residents),
                        s3_reference.queue_snapshot(&residents),
                        "S3-FIFO snapshot, capacity {capacity}, step {step}"
                    );
                    assert_eq!(
                        s3.queue_assignments(&residents),
                        s3_reference.queue_assignments(&residents),
                        "S3-FIFO assignments, capacity {capacity}, step {step}"
                    );
                    assert_eq!(
                        arc.choose_victim(&residents),
                        arc_reference.choose_victim(&residents),
                        "ARC victim, capacity {capacity}, step {step}"
                    );
                }
            }
        }
        assert!(
            checks_while_waiting > 0,
            "victims must be compared while forgets wait"
        );
    }

    /// bd-w4pr1.13.18 (lever CP1): the forgotten-page table stays short to
    /// probe for the pages an eviction run actually forgets. The clean-buffer
    /// eviction walks the flat table in slot order, so between two compactions
    /// the forgotten pages come from a part of the flat table's hash range.
    /// Here, at the default trace bound (4,000 entries, 1,024 slots), 500 pages
    /// drawn from half of a 16,384-slot flat table's range must probe like
    /// random keys at half load (about 1.5 slots waiting, 2.5 not), in each of
    /// eight windows. Homing them by the flat table's own multiplier gave
    /// about 5.6 and 16.5.
    #[test]
    fn test_bd_w4pr1_13_18_forgotten_pages_from_one_flat_sweep_probe_short() {
        let flat = FlatPageSlots::new(16_384);
        assert_eq!(flat.capacity(), 16_384);
        let universe: Vec<PageNumber> = (1..=8_300_u32)
            .map(|page| PageNumber::new(page).unwrap())
            .collect();
        let mut rng = 0x51F1_5EED_0C0F_FEE1_u64;
        for window in 0..8_usize {
            let start = (window * 2_048 + 777) & flat.mask;
            let mut pool: Vec<PageNumber> = universe
                .iter()
                .copied()
                .filter(|page| (flat.hash_pgno(page.get()).wrapping_sub(start) & flat.mask) < 8_192)
                .collect();
            let mut waiting = Vec::new();
            while waiting.len() < 500 {
                let pick = usize::try_from(bd_w4pr1_13_18_next(
                    &mut rng,
                    u64::try_from(pool.len()).unwrap(),
                ))
                .unwrap();
                waiting.push(pool.swap_remove(pick));
            }
            let mut table = ForgottenTracePages::for_trace_bound(4_000);
            assert_eq!(table.keys.len(), 1_024);
            for (cut, &page) in waiting.iter().enumerate() {
                table.insert(page, cut + 1);
            }
            assert!(!table.is_half_full());
            let probes = |page: PageNumber| {
                let mask = table.keys.len() - 1;
                let mut slot = table.home(page.get());
                let mut probed = 1_usize;
                while table.keys[slot] != 0 && table.keys[slot] != page.get() {
                    slot = (slot + 1) & mask;
                    probed += 1;
                }
                probed
            };
            for (cut, &page) in waiting.iter().enumerate() {
                assert_eq!(table.cut(page), Some(cut + 1), "window {window}");
            }
            let others: Vec<PageNumber> = universe
                .iter()
                .copied()
                .filter(|page| !waiting.contains(page))
                .step_by(15)
                .take(500)
                .collect();
            assert_eq!(others.len(), 500);
            for &page in &others {
                assert_eq!(table.cut(page), None, "window {window}");
            }
            let mean = |pages: &[PageNumber]| {
                pages.iter().map(|&page| probes(page)).sum::<usize>() as f64 / pages.len() as f64
            };
            let (waiting_mean, other_mean) = (mean(&waiting), mean(&others));
            assert!(
                waiting_mean <= 2.0 && other_mean <= 3.0,
                "window {window}: mean probe {waiting_mean:.2} waiting, {other_mean:.2} not waiting"
            );
        }
    }

    /// Whether slot `idx`'s bit in the flat table's occupancy bitmap is set.
    fn bd_w4pr1_13_18_bit(slots: &FlatPageSlots, idx: usize) -> bool {
        slots.occupied[idx / 64].load(Ordering::Relaxed) & (1_u64 << (idx % 64)) != 0
    }

    /// The occupancy bitmap holds exactly the slots that hold a page number,
    /// and `count` is its population.
    fn bd_w4pr1_13_18_assert_bits_match(slots: &FlatPageSlots, context: &str) {
        let mut holding = 0_usize;
        for idx in 0..slots.capacity() {
            let raw = slots.slot_pgno_or_empty(idx, Ordering::Acquire);
            let holds_page = raw != SLOT_EMPTY && raw != SLOT_TOMBSTONE;
            holding += usize::from(holds_page);
            assert_eq!(
                bd_w4pr1_13_18_bit(slots, idx),
                holds_page,
                "{context}: slot {idx} holds raw page number {raw}"
            );
        }
        let population: u32 = slots
            .occupied
            .iter()
            .map(|word| word.load(Ordering::Relaxed).count_ones())
            .sum();
        assert_eq!(usize::try_from(population).unwrap(), holding, "{context}");
        assert_eq!(slots.len(), holding, "{context}: count");
    }

    /// The slots holding a page, as the full walk the eviction cursor made
    /// before lever FS1 met them: every slot from `start & mask`, wrapping
    /// once.
    fn bd_w4pr1_13_18_linear_walk(slots: &FlatPageSlots, start: usize) -> Vec<(usize, PageNumber)> {
        let mut seen = Vec::new();
        for offset in 0..slots.capacity() {
            let idx = start.wrapping_add(offset) & slots.mask;
            let raw = slots.slot_pgno_or_empty(idx, Ordering::Relaxed);
            if raw == SLOT_EMPTY || raw == SLOT_TOMBSTONE {
                continue;
            }
            seen.push((idx, PageNumber::new(raw).unwrap()));
        }
        seen
    }

    /// `find_map_occupied_from` offers the slots in the full walk's order, and
    /// stops at the first answer.
    fn bd_w4pr1_13_18_assert_walk_order(slots: &FlatPageSlots, start: usize, context: &str) {
        let expected = bd_w4pr1_13_18_linear_walk(slots, start);
        let mut offered = Vec::new();
        let none: Option<()> = slots.find_map_occupied_from(start, |idx, page_no| {
            offered.push((idx, page_no));
            None
        });
        assert!(none.is_none());
        assert_eq!(offered, expected, "{context}: start {start}");
        if !expected.is_empty() {
            let stop = expected.len() / 2;
            let mut calls = 0_usize;
            let found = slots.find_map_occupied_from(start, |idx, page_no| {
                calls += 1;
                (calls == stop + 1).then_some((idx, page_no))
            });
            assert_eq!(found, Some(expected[stop]), "{context}: start {start}");
            assert_eq!(calls, stop + 1, "{context}: start {start}");
        }
    }

    /// bd-w4pr1.13.18 (lever FS1): the flat table's occupancy bitmap follows
    /// every page-number transition (insert, update, remove, clean take by
    /// probe and by a walk's slot, arbitrary removal, clear), and the walk it
    /// guides meets the occupied slots in the order of the full slot walk it
    /// replaced, from cursors at word boundaries, mid-word, past the table's
    /// end and near `usize::MAX`.
    #[test]
    fn test_bd_w4pr1_13_18_flat_occupancy_bits_follow_every_slot_transition() {
        let mut rng = 0xD1B5_4A32_D192_ED03_u64;
        let pool = PageBufPool::new(PageSize::DEFAULT, 2_048);
        let foreign_pool = PageBufPool::new(PageSize::DEFAULT, 2_048);
        let slots = FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY);
        let capacity = slots.capacity();
        assert_eq!(capacity, FLAT_SLOTS_MIN_CAPACITY);
        assert_eq!(slots.occupied.len(), capacity / 64);
        let mut counts = [0_usize; 9];
        for step in 0..30_000_usize {
            // A universe a little larger than the table, so probe chains
            // cluster and fill, and a page is often already resident.
            let page_no = PageNumber::new(
                u32::try_from(bd_w4pr1_13_18_next(&mut rng, 700) + 1).unwrap(),
            )
            .unwrap();
            let roll = bd_w4pr1_13_18_next(&mut rng, 1_000);
            let op = match roll {
                0..=339 => 0,
                340..=419 => 1,
                420..=479 => 2,
                480..=599 => 3,
                600..=719 => 4,
                720..=839 => 5,
                840..=909 => 6,
                910..=997 => 7,
                _ => 8,
            };
            match op {
                0 => {
                    let _ = slots.try_insert(page_no, pool.acquire().unwrap());
                }
                1 => {
                    let _ = slots.try_insert_dirty(page_no, pool.acquire().unwrap());
                }
                2 => {
                    let _ = slots.try_insert(page_no, foreign_pool.acquire().unwrap());
                }
                3 => {
                    let _ = slots.remove(page_no);
                }
                4 => {
                    let _ = slots.take_if_clean_from_pool(page_no, &pool);
                }
                5 => {
                    // A walk's slot: right for a resident page, or a slot the
                    // page is not in.
                    let idx = match slots.find_slot(page_no) {
                        Some(idx) if bd_w4pr1_13_18_next(&mut rng, 3) != 0 => idx,
                        _ => usize::try_from(bd_w4pr1_13_18_next(
                            &mut rng,
                            u64::try_from(capacity).unwrap(),
                        ))
                        .unwrap(),
                    };
                    let before = slots.find_slot(page_no);
                    let taken = slots.take_if_clean_seen_in_slot(idx, page_no, &pool);
                    if taken.is_some() {
                        assert!(before.is_some(), "step {step}: took an absent page");
                        assert!(slots.find_slot(page_no).is_none());
                    }
                }
                6 => {
                    let _ = slots.remove_any_page();
                }
                7 => {
                    let start = match bd_w4pr1_13_18_next(&mut rng, 4) {
                        0 => usize::try_from(bd_w4pr1_13_18_next(&mut rng, 16)).unwrap() * 64,
                        1 => usize::MAX - usize::try_from(bd_w4pr1_13_18_next(&mut rng, 130)).unwrap(),
                        _ => usize::try_from(bd_w4pr1_13_18_next(&mut rng, 4 * 4_096)).unwrap(),
                    };
                    bd_w4pr1_13_18_assert_walk_order(&slots, start, &format!("step {step}"));
                }
                _ => {
                    let _ = slots.clear();
                }
            }
            counts[op] += 1;
            bd_w4pr1_13_18_assert_bits_match(&slots, &format!("step {step}, op {op}"));
        }
        assert!(counts.iter().all(|&count| count > 0), "{counts:?}");

        // Crafted walks: a lone page right before the cursor in the cursor's
        // own word comes last, after the wrap; a lone page at the cursor comes
        // first; a page in every word but the cursor's word below the cursor.
        let lone = FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY);
        let page = PageNumber::new(3).unwrap();
        assert!(lone.try_insert(page, pool.acquire().unwrap()).unwrap());
        let idx = lone.find_slot(page).unwrap();
        bd_w4pr1_13_18_assert_bits_match(&lone, "lone");
        for start in [idx, idx + 1, idx + capacity, idx.wrapping_sub(1), idx + 63, 0, capacity - 1] {
            bd_w4pr1_13_18_assert_walk_order(&lone, start, "lone");
            let found = lone.find_map_occupied_from(start, |slot, page_no| Some((slot, page_no)));
            assert_eq!(found, Some((idx, page)), "lone page from start {start}");
        }
        let empty = FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY);
        let none: Option<()> = empty.find_map_occupied_from(17, |_, _| panic!("no slot holds a page"));
        assert!(none.is_none());
    }

    /// bd-w4pr1.13.18 (lever FS1 v2): the slot prefetched after an eviction is
    /// the first occupied slot after the victim in the rest of its bitmap word
    /// or the next word (wrapping at the table's end), and none past those:
    /// checked against a linear search over the same span for every slot of
    /// generated tables, plus crafted cases (the victim's own slot is never the
    /// answer; the last word wraps to word 0; two empty words give none even
    /// when a later slot is occupied).
    #[test]
    fn test_bd_w4pr1_13_18_flat_next_occupied_after_looks_two_words_ahead() {
        let pool = PageBufPool::new(PageSize::DEFAULT, 1_024);
        let mut rng = 0x6A09_E667_F3BC_C908_u64;
        let reference = |slots: &FlatPageSlots, idx: usize| {
            let span = (63 - idx % 64) + 64;
            (1..=span)
                .map(|offset| (idx + offset) & slots.mask)
                .find(|&slot| bd_w4pr1_13_18_bit(slots, slot))
        };
        for density in [3_u64, 30, 300, 900] {
            let slots = FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY);
            for _ in 0..density {
                let page = PageNumber::new(
                    u32::try_from(bd_w4pr1_13_18_next(&mut rng, 5_000) + 1).unwrap(),
                )
                .unwrap();
                let _ = slots.try_insert(page, pool.acquire().unwrap());
            }
            bd_w4pr1_13_18_assert_bits_match(&slots, "next_occupied_after table");
            for idx in 0..slots.capacity() {
                assert_eq!(
                    slots.next_occupied_after(idx),
                    reference(&slots, idx),
                    "density {density}, slot {idx}"
                );
            }
        }
        let crafted = FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY);
        let last = crafted.capacity() - 1;
        let page_at = |slot: usize| {
            (1..=1_000_000_u32)
                .map(|page| PageNumber::new(page).unwrap())
                .find(|page| crafted.hash_pgno(page.get()) == slot)
                .unwrap()
        };
        for slot in [5_usize, 9, 200, last] {
            assert!(crafted.try_insert(page_at(slot), pool.acquire().unwrap()).unwrap());
            assert!(bd_w4pr1_13_18_bit(&crafted, slot));
        }
        assert_eq!(crafted.next_occupied_after(4), Some(5));
        assert_eq!(crafted.next_occupied_after(5), Some(9), "the victim's own slot is skipped");
        assert_eq!(
            crafted.next_occupied_after(9),
            None,
            "words 0 and 1 hold nothing after slot 9, though slot 200 is occupied"
        );
        assert_eq!(crafted.next_occupied_after(63), None);
        assert_eq!(crafted.next_occupied_after(150), Some(200));
        assert_eq!(crafted.next_occupied_after(last - 1), Some(last));
        assert_eq!(crafted.next_occupied_after(last), Some(5), "the last word wraps to word 0");
    }

    /// bd-w4pr1.13.18 (lever FS1): through generated admissions, dirty and
    /// foreign-pool residents, removals and budget trims, the clean-buffer
    /// eviction reclaims the same page, leaves the same cursor and the same
    /// residents as the full slot walk it replaced, run on a twin cache.
    #[test]
    fn test_bd_w4pr1_13_18_flat_eviction_takes_the_full_walks_victim() {
        fn linear_take(cache: &ShardedPageCache) -> Option<(PageNumber, PageBuf)> {
            let start = cache
                .flat_slots
                .eviction_cursor
                .fetch_add(1, Ordering::Relaxed);
            for offset in 0..cache.flat_slots.capacity() {
                let idx = start.wrapping_add(offset) & cache.flat_slots.mask;
                let raw = cache.flat_slots.slot_pgno_or_empty(idx, Ordering::Relaxed);
                if raw == SLOT_EMPTY || raw == SLOT_TOMBSTONE {
                    continue;
                }
                let page_no = PageNumber::new(raw).unwrap();
                if let Some(buffer) = cache.take_clean_buffer_at(page_no, None) {
                    cache
                        .flat_slots
                        .eviction_cursor
                        .store(idx.wrapping_add(1), Ordering::Relaxed);
                    return Some((page_no, buffer));
                }
            }
            None
        }
        let make = || {
            ShardedPageCache::with_pool_and_shards_and_flat_capacity(
                PageBufPool::new(PageSize::DEFAULT, 4_096),
                PageSize::DEFAULT,
                4,
                2_048,
            )
        };
        let walked = make();
        let reference = make();
        let foreign_pool = PageBufPool::new(PageSize::DEFAULT, 4_096);
        let mut rng = 0x4F1B_BCDC_BFA5_3E0B_u64;
        let mut victims = 0_usize;
        let mut victims_beside_dirty = 0_usize;
        for step in 0..20_000_usize {
            let page_no = PageNumber::new(
                u32::try_from(bd_w4pr1_13_18_next(&mut rng, 3_000) + 1).unwrap(),
            )
            .unwrap();
            let roll = bd_w4pr1_13_18_next(&mut rng, 100);
            if roll < 55 {
                for cache in [&walked, &reference] {
                    let mut buffer = cache.pool.acquire().unwrap();
                    buffer.as_mut_slice()[0] = u8::try_from(page_no.get() % 251).unwrap();
                    cache.insert_buffer(page_no, buffer);
                }
            } else if roll < 63 {
                for cache in [&walked, &reference] {
                    let _ = cache.insert_tiered(page_no, cache.pool.acquire().unwrap(), true);
                }
            } else if roll < 66 {
                for cache in [&walked, &reference] {
                    let _ = cache.insert_tiered(page_no, foreign_pool.acquire().unwrap(), false);
                }
            } else if roll < 72 {
                assert_eq!(walked.evict(page_no), reference.evict(page_no), "step {step}");
            } else {
                let dirty_before = walked
                    .page_snapshots()
                    .iter()
                    .filter(|snapshot| snapshot.dirty)
                    .count();
                let got = walked.take_clean_buffer_from_flat_slots(|_| true);
                let want = linear_take(&reference);
                assert_eq!(
                    got.as_ref().map(|(page, _)| *page),
                    want.as_ref().map(|(page, _)| *page),
                    "step {step}: victim"
                );
                if let (Some((_, got)), Some((_, want))) = (&got, &want) {
                    assert_eq!(got.as_slice()[0], want.as_slice()[0], "step {step}: bytes");
                    victims += 1;
                    victims_beside_dirty += usize::from(dirty_before > 0);
                }
            }
            assert_eq!(
                walked.flat_slots.eviction_cursor.load(Ordering::Relaxed),
                reference.flat_slots.eviction_cursor.load(Ordering::Relaxed),
                "step {step}: cursor"
            );
            let mut walked_residents = walked.flat_slots.resident_pages();
            let mut reference_residents = reference.flat_slots.resident_pages();
            walked_residents.sort_unstable();
            reference_residents.sort_unstable();
            assert_eq!(walked_residents, reference_residents, "step {step}: residents");
            bd_w4pr1_13_18_assert_bits_match(&walked.flat_slots, &format!("step {step}"));
        }
        assert!(victims > 1_000, "{victims}");
        assert!(victims_beside_dirty > 100, "{victims_beside_dirty}");
    }

    #[test]
    fn test_s3_fifo_reconstructed_tracker_bounds_large_resident_sets() {
        let mut tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(
            S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 1,
        ));
        let residents: Vec<PageNumber> = (1..=S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 1)
            .map(|page_no| PageNumber::new(u32::try_from(page_no).unwrap()).unwrap())
            .collect();

        for page_no in 1..=S3_FIFO_RECONSTRUCTED_EVICTION_MAX_TRACE_ENTRIES + 10 {
            let page_no = PageNumber::new(u32::try_from(page_no).unwrap()).unwrap();
            tracker.record_access(page_no);
        }

        assert_eq!(
            tracker.access_trace.len(),
            S3_FIFO_RECONSTRUCTED_EVICTION_MAX_TRACE_ENTRIES,
            "large reconstructed S3-FIFO trackers must keep bounded history"
        );
        let len_before_forget = tracker.access_trace.len();
        tracker.forget(residents[0]);
        assert_eq!(
            tracker.access_trace.len(),
            len_before_forget,
            "large reconstructed S3-FIFO trackers must not linearly retain history on eviction"
        );
        assert!(
            tracker.choose_victim(&residents).is_none(),
            "large resident sets must fall back to the cache's O(1) arbitrary eviction path"
        );
        assert!(
            tracker.queue_snapshot(&residents).is_none(),
            "large resident sets must not rebuild S3-FIFO diagnostics on the hot path"
        );
    }

    #[test]
    fn test_sharded_s3_fifo_eviction_falls_back_before_collecting_large_residents() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(
            PageSize::DEFAULT,
            S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 2,
            1,
        );
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(
            S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 2,
        )));

        for page_no in 1..=S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 1 {
            let page_no = PageNumber::new(u32::try_from(page_no).unwrap()).unwrap();
            cache.insert_buffer(page_no, track_q_page_buf(page_no));
        }

        assert!(
            cache.preferred_reconstructed_victim().is_none(),
            "large sharded caches must skip reconstructed S3-FIFO victim selection"
        );
        assert!(
            cache.evict_any(),
            "large sharded caches must still evict via arbitrary fallback"
        );
        assert_eq!(
            cache.metrics_lightweight_snapshot().cached_pages,
            S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS,
            "arbitrary fallback must remove exactly one page"
        );
    }

    #[test]
    fn test_s3_fifo_queue_work_receipts_exclude_eviction_and_report_completion() {
        let tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(6144));
        let one = [PageNumber::new(1).unwrap()];
        let four: Vec<_> = (1..=4).map(|raw| PageNumber::new(raw).unwrap()).collect();
        let oversized: Vec<_> = (1..=S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 1)
            .map(|raw| PageNumber::new(u32::try_from(raw).unwrap()).unwrap())
            .collect();

        let capture = S3FifoQueueWorkCapture::start();
        assert!(tracker.choose_victim(&one).is_some());
        assert_eq!(tracker.queue_assignments(&one).len(), 1);
        assert!(capture.finish().is_empty(), "only queue_snapshot is attributed");

        for (residents, expected_work) in [
            (&[][..], S3FifoReconstructionWork::default()),
            (oversized.as_slice(), S3FifoReconstructionWork::default()),
            (
                one.as_slice(),
                S3FifoReconstructionWork {
                    model_built: true,
                    completion_rounds: 2,
                    resident_keys_scanned: 2,
                    missing_page_insertions: 1,
                    completion_budget_exhausted: false,
                },
            ),
            (
                four.as_slice(),
                S3FifoReconstructionWork {
                    model_built: true,
                    completion_rounds: 8,
                    resident_keys_scanned: 32,
                    missing_page_insertions: 25,
                    completion_budget_exhausted: true,
                },
            ),
        ] {
            let expected_snapshot = tracker.queue_snapshot(residents);
            let capture = S3FifoQueueWorkCapture::start();
            assert_eq!(tracker.queue_snapshot(residents), expected_snapshot);
            assert_eq!(capture.finish(), vec![expected_work]);
        }

        // A dropped measurement must not leak capture state into the next one.
        let capture = S3FifoQueueWorkCapture::start();
        let _ = tracker.queue_snapshot(&one);
        drop(capture);
        assert!(S3FifoQueueWorkCapture::start().finish().is_empty());
    }

    #[cfg(feature = "bench-internals")]
    #[test]
    fn test_s3_fifo_reconstruction_diagnostic_capture_reports_callers_and_actual_work() {
        use s3_fifo_reconstruction_diagnostics::{CALLERS, Caller, Capture, Tally};

        let tracker = S3FifoEvictionTracker::new(S3FifoConfig::new(6144));
        let four: Vec<_> = (1..=4).map(|raw| PageNumber::new(raw).unwrap()).collect();
        let capture = Capture::start();
        let one_call = Tally {
            attempts: 1,
            models_built: 1,
            resident_pages: 4,
            completion_rounds: 8,
            resident_keys_scanned: 32,
            missing_page_insertions: 25,
            exhausted_budgets: 1,
            ..Tally::default()
        };
        let mut expected = [Tally::default(); CALLERS.len()];
        assert!(tracker.queue_snapshot(&four).is_some());
        expected[Caller::QueueSnapshot as usize] = one_call;
        assert_eq!(capture.snapshot(), expected);
        assert!(tracker.choose_victim(&four).is_some());
        expected[Caller::ChooseVictim as usize] = one_call;
        assert_eq!(capture.snapshot(), expected);
        assert!(!tracker.queue_assignments(&four).is_empty());
        expected[Caller::QueueAssignments as usize] = one_call;
        assert_eq!(capture.snapshot(), expected);
        assert!(tracker.build_model(&four).is_some());
        expected[Caller::Unknown as usize] = one_call;
        assert_eq!(capture.finish(), expected);

        let oversized: Vec<_> = (1..=S3_FIFO_RECONSTRUCTED_EVICTION_MAX_RESIDENTS + 1)
            .map(|raw| PageNumber::new(u32::try_from(raw).unwrap()).unwrap())
            .collect();
        let capture = Capture::start();
        assert!(tracker.queue_snapshot(&[]).is_none());
        assert!(tracker.queue_snapshot(&oversized).is_none());
        let mut expected = [Tally::default(); 4];
        expected[Caller::QueueSnapshot as usize] = Tally {
            attempts: 2,
            empty_refusals: 1,
            oversized_refusals: 1,
            resident_pages: oversized.len(),
            ..Tally::default()
        };
        assert_eq!(capture.finish(), expected);

        let mut tracker = tracker;
        tracker.record_access(four[0]);
        tracker.record_access(four[0]);
        tracker.record_access(PageNumber::new(9).unwrap());
        let capture = Capture::start();
        let _ = tracker.queue_snapshot(&four);
        let actual = capture.finish()[Caller::QueueSnapshot as usize];
        assert_eq!(actual.trace_entries, 3);
        assert_eq!(actual.replayed_accesses, 2);
        assert_eq!(actual.replayed_insertions, 1);

        // A rejected nested capture must leave the original observation intact.
        let capture = Capture::start();
        let _ = tracker.queue_snapshot(&four);
        let before = capture.snapshot();
        assert!(std::panic::catch_unwind(Capture::start).is_err());
        assert_eq!(capture.snapshot(), before);
        drop(capture);
        let _ = tracker.queue_snapshot(&four);
        assert_eq!(Capture::start().finish(), [Tally::default(); 4]);
    }

    /// Isolate GH402's statistics cost from SQL, WAL I/O and connection open.
    /// Keep the first call, three warmups and ten measured calls; timings are
    /// observations, while unchanged counters and page contents are required.
    /// Test-only completion counters run inside the timed reconstruction, so
    /// these instrumented timings are not comparable to earlier uninstrumented
    /// baselines. Capture allocation, receipt consumption and formatting stay
    /// outside the elapsed time; counter updates and publication remain inside.
    #[test]
    #[ignore = "GH402 cache statistics measurement; run explicitly with --nocapture"]
    fn gh402_measure_cache_metrics_reconstruction() {
        for resident_count in [0_usize, 103, 307, 500] {
            for fast_path in [false, true] {
                for adaptive in [false, true] {
                    for hot_trace in [false, true] {
                        let mut cache = ShardedPageCache::with_max_buffers_and_shards(
                            PageSize::DEFAULT,
                            resident_count.max(1),
                            1,
                        );
                        if fast_path {
                            cache.enable_fast_path();
                        }
                        let config = S3FifoConfig::new(6144);
                        cache.set_eviction_policy(if adaptive {
                            PageCacheEvictionPolicy::S3FifoAdaptive(config)
                        } else {
                            PageCacheEvictionPolicy::S3Fifo(config)
                        });
                        for raw in 1..=resident_count {
                            let page_no = PageNumber::new(u32::try_from(raw).unwrap()).unwrap();
                            cache.insert_buffer(page_no, track_q_page_buf(page_no));
                        }
                        if hot_trace {
                            for _ in 0..3 {
                                for raw in 1..=resident_count {
                                    let page_no =
                                        PageNumber::new(u32::try_from(raw).unwrap()).unwrap();
                                    let data = cache.get_copy(page_no).expect("resident page");
                                    assert_track_q_page(page_no, &data);
                                }
                            }
                        }
                        let counters_before = cache.metrics_lightweight_snapshot();
                        let mut expected = None;
                        for sample in 0..13 {
                            let capture = S3FifoQueueWorkCapture::start();
                            let started = Instant::now();
                            let snapshot = cache.metrics_snapshot();
                            let elapsed_ns = started.elapsed().as_nanos();
                            let receipts = capture.finish();
                            assert_eq!(receipts.len(), 1, "one queue snapshot per metrics call");
                            let work = receipts[0];
                            assert_eq!(work.model_built, resident_count != 0);
                            assert_eq!(
                                work.resident_keys_scanned,
                                work.completion_rounds * resident_count,
                            );
                            assert!(work.missing_page_insertions <= work.resident_keys_scanned);
                            println!(
                                "[gh402-cache-work] {}",
                                json!({
                                    "residents": resident_count,
                                    "fast_path": fast_path,
                                    "adaptive": adaptive,
                                    "hot_trace": hot_trace,
                                    "sample": sample,
                                    "warmup": sample < 3,
                                    "timing_kind": "instrumented_reconstruction",
                                    "queue_snapshot_calls": receipts.len(),
                                    "model_built": work.model_built,
                                    "completion_rounds": work.completion_rounds,
                                    "resident_keys_scanned": work.resident_keys_scanned,
                                    "missing_page_insertions": work.missing_page_insertions,
                                    "completion_budget_exhausted": work.completion_budget_exhausted,
                                }),
                            );
                            assert_eq!(snapshot.cached_pages, resident_count);
                            assert_eq!(snapshot.dirty_ratio_pct, 0);
                            assert_eq!(cache.metrics_lightweight_snapshot(), counters_before);
                            if let Some(before) = expected {
                                assert_eq!(snapshot, before, "statistics must be read-only");
                            } else {
                                expected = Some(snapshot);
                                println!(
                                    "[gh402-cache-golden] {}",
                                    json!({
                                        "residents": resident_count,
                                        "fast_path": fast_path,
                                        "adaptive": adaptive,
                                        "hot_trace": hot_trace,
                                        "hits": snapshot.hits,
                                        "misses": snapshot.misses,
                                        "admits": snapshot.admits,
                                        "evictions": snapshot.evictions,
                                        "cached_pages": snapshot.cached_pages,
                                        "pool_capacity": snapshot.pool_capacity,
                                        "cache_page_budget": snapshot.cache_page_budget,
                                        "dirty_ratio_pct": snapshot.dirty_ratio_pct,
                                        "t1_size": snapshot.t1_size,
                                        "t2_size": snapshot.t2_size,
                                        "b1_size": snapshot.b1_size,
                                        "b2_size": snapshot.b2_size,
                                        "p_target": snapshot.p_target,
                                        "mvcc_multi_version_pages": snapshot.mvcc_multi_version_pages,
                                    })
                                );
                            }
                            println!(
                                "[gh402-cache-sample] residents={resident_count} fast_path={fast_path} adaptive={adaptive} hot_trace={hot_trace} sample={sample} warmup={} elapsed_ns={elapsed_ns}",
                                sample < 3
                            );
                        }
                        for raw in 1..=resident_count {
                            let page_no = PageNumber::new(u32::try_from(raw).unwrap()).unwrap();
                            let data = cache.get_copy(page_no).expect("statistics retain pages");
                            assert_track_q_page(page_no, &data);
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_cache_monitor_sequential_scan_reports_recency_queue_bias() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 8, 1);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(8)));
        cache.reset_metrics();

        let started = Instant::now();
        for raw_pgno in 1..=32_u32 {
            touch_monitored_page(&cache, PageNumber::new(raw_pgno).unwrap());
        }
        let elapsed = started.elapsed();

        let snapshot = cache.metrics_snapshot();
        emit_cache_monitor_log(
            "test_cache_monitor_sequential_scan_reports_recency_queue_bias",
            "sequential",
            elapsed,
            snapshot,
            json!({
                "unique_pages": 32,
                "expected_capacity": 8,
                "replay_hint": "cargo test -p fsqlite-pager test_cache_monitor_sequential_scan_reports_recency_queue_bias -- --nocapture"
            }),
        );

        assert_eq!(
            snapshot.total_accesses(),
            32,
            "cache monitor sequential scenario should account for every page touch"
        );
        assert!(
            snapshot.hit_rate_percent() <= 10.0,
            "sequential scan should remain miss-heavy, got {:.2}%",
            snapshot.hit_rate_percent()
        );
        assert!(
            snapshot.evictions > 0,
            "sequential scan should force evictions once the working set exceeds capacity"
        );
        assert!(
            snapshot.t1_size >= snapshot.t2_size,
            "recency queue should dominate after a pure scan: t1={} t2={}",
            snapshot.t1_size,
            snapshot.t2_size
        );
        assert!(
            snapshot.cached_pages <= 8,
            "resident cache must stay bounded by configured capacity"
        );
    }

    #[test]
    fn test_cache_monitor_hotset_reports_frequency_queue_bias() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 16, 1);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(16)));
        cache.reset_metrics();

        let hot_pages = [
            PageNumber::ONE,
            PageNumber::new(2).unwrap(),
            PageNumber::new(3).unwrap(),
            PageNumber::new(4).unwrap(),
        ];

        let started = Instant::now();
        for round in 0..160_u32 {
            for page_no in hot_pages {
                touch_monitored_page(&cache, page_no);
            }
            let cold_page = PageNumber::new(100 + (round % 24)).unwrap();
            touch_monitored_page(&cache, cold_page);
        }
        let elapsed = started.elapsed();

        let snapshot = cache.metrics_snapshot();
        let page_snapshots = cache.page_snapshots();
        let queue_by_page: HashMap<PageNumber, Option<PageCacheQueueKind>> = page_snapshots
            .iter()
            .map(|entry| (entry.page_no, entry.queue))
            .collect();
        let hot_pages_in_t2 = hot_pages
            .iter()
            .filter(|page_no| queue_by_page.get(page_no) == Some(&Some(PageCacheQueueKind::T2)))
            .count();

        emit_cache_monitor_log(
            "test_cache_monitor_hotset_reports_frequency_queue_bias",
            "zipfian",
            elapsed,
            snapshot,
            json!({
                "hot_pages": hot_pages.iter().map(|page_no| page_no.get()).collect::<Vec<_>>(),
                "resident_pages": page_snapshots.len(),
                "hot_pages_in_t2": hot_pages_in_t2,
                "replay_hint": "cargo test -p fsqlite-pager test_cache_monitor_hotset_reports_frequency_queue_bias -- --nocapture"
            }),
        );

        assert_eq!(
            snapshot.total_accesses(),
            800,
            "hot-set workload should account for four hot reads plus one cold read per round"
        );
        assert!(
            snapshot.hit_rate_percent() >= 80.0,
            "hot-set workload should be hit-heavy, got {:.2}%",
            snapshot.hit_rate_percent()
        );
        assert!(
            snapshot.t2_size >= snapshot.t1_size,
            "frequency queue should dominate for the hot-set workload: t1={} t2={}",
            snapshot.t1_size,
            snapshot.t2_size
        );
        assert!(
            hot_pages_in_t2 >= 3,
            "most hot pages should graduate into the frequency queue, got {hot_pages_in_t2}"
        );
    }

    /// bd-q7zls: the ARC eviction policy is wired into `PageCache::evict_any`
    /// and reuses `ArcEvictionModel` to protect frequently-accessed pages. After
    /// pages 1 & 2 are promoted to ARC's frequency lane (T2), eviction must fall
    /// on a single-access recency page (3 or 4), never on a frequent page.
    #[test]
    fn test_page_cache_arc_policy_protects_frequently_accessed_pages() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        cache.set_eviction_policy(PageCacheEvictionPolicy::Arc(ArcEvictionConfig::new(8)));
        assert!(
            matches!(cache.eviction_policy(), PageCacheEvictionPolicy::Arc(_)),
            "bead_id=bd-q7zls case=arc_policy_round_trips"
        );

        let pages: [PageNumber; 4] = [1, 2, 3, 4].map(|n| PageNumber::new(n).unwrap());
        for &p in &pages {
            cache.insert_fresh(p).unwrap();
        }
        // Promote pages 1 and 2 into ARC's frequency lane (T2) via repeat access.
        for _ in 0..3 {
            assert!(cache.get(pages[0]).is_some());
            assert!(cache.get(pages[1]).is_some());
        }

        assert!(cache.evict_any(), "evict_any must free a page");
        assert!(
            cache.get(pages[0]).is_some(),
            "bead_id=bd-q7zls case=arc_keeps_frequent_page_1"
        );
        assert!(
            cache.get(pages[1]).is_some(),
            "bead_id=bd-q7zls case=arc_keeps_frequent_page_2"
        );
        let three_resident = cache.get(pages[2]).is_some();
        let four_resident = cache.get(pages[3]).is_some();
        assert!(
            three_resident ^ four_resident,
            "bead_id=bd-q7zls case=arc_evicts_exactly_one_recency_page three={three_resident} four={four_resident}"
        );
    }

    /// bd-5ftij: the Thompson-adaptive S3-FIFO tracker is a live consumer of the
    /// cache hit/miss signal. After a full resample interval of outcomes it
    /// retargets the S3-FIFO small-queue size to the bandit's selected
    /// hot-partition ratio (`round(ratio * capacity)`, ratio in [0.1, 0.9]).
    #[test]
    fn test_s3fifo_adaptive_tracker_retargets_small_queue_on_resample() {
        use crate::thompson_partitioner::RESAMPLE_INTERVAL;
        let mut tracker = S3FifoAdaptiveTracker::new(S3FifoConfig::new(100));
        let page = PageNumber::new(1).unwrap();
        // Drive one full resample interval of (hit) outcomes; tick() crosses the
        // RESAMPLE_INTERVAL boundary exactly once and retargets the small queue.
        for _ in 0..RESAMPLE_INTERVAL {
            tracker.record_access(page);
        }
        let small = tracker.inner.config.small_capacity();
        assert!(
            (10..=90).contains(&small),
            "bead_id=bd-5ftij case=thompson_retargets_small_queue small={small} (expected round(ratio*100), ratio in [0.1,0.9])"
        );
    }

    /// bd-5ftij: the adaptive policy round-trips through the cache and still
    /// protects frequently-accessed pages (it delegates victim choice to its
    /// inner S3-FIFO model, now with a Thompson-tuned split).
    #[test]
    fn test_page_cache_s3fifo_adaptive_policy_round_trips_and_evicts() {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3FifoAdaptive(S3FifoConfig::new(
            8,
        )));
        assert!(
            matches!(
                cache.eviction_policy(),
                PageCacheEvictionPolicy::S3FifoAdaptive(_)
            ),
            "bead_id=bd-5ftij case=adaptive_policy_round_trips"
        );
        for n in 1..=4 {
            cache.insert_fresh(PageNumber::new(n).unwrap()).unwrap();
        }
        for _ in 0..3 {
            assert!(cache.get(PageNumber::new(1).unwrap()).is_some());
        }
        assert!(
            cache.evict_any(),
            "bead_id=bd-5ftij case=adaptive_policy_evicts"
        );
        assert!(
            cache.get(PageNumber::new(1).unwrap()).is_some(),
            "bead_id=bd-5ftij case=adaptive_keeps_frequent_page"
        );
    }

    /// bd-9johq: real-policy hit-rate comparison through the live
    /// `ShardedPageCache` (not the s3_fifo simulator). Deterministic hot-set +
    /// cold-scan workload — a small hot set touched every round, interleaved
    /// with cold-scan bursts that drive the resident set past capacity. Scan-
    /// resistant policies (S3-FIFO main, ARC T2) keep the hot set resident
    /// across the cold churn; recency-blind `Arbitrary` does not. The printed
    /// numbers feed the default-policy decision (bd-9johq); the asserts guard
    /// that the ARC / adaptive policies actually engage and protect the hot set
    /// end-to-end (not that one policy wins).
    #[test]
    fn bench_real_eviction_policies_hot_cold_scan_hit_rate() {
        const MAX_BUFFERS: usize = 64;
        const HOT: u32 = 8;
        const COLD_BURST: u32 = 24;
        const ROUNDS: usize = 200;

        fn touch(cache: &ShardedPageCache, page: u32) {
            let pn = PageNumber::new(page).unwrap();
            if cache.get_copy(pn).is_some() {
                return;
            }
            loop {
                match cache.insert_fresh(pn, |_| {}) {
                    Ok(()) => return,
                    Err(FrankenError::OutOfMemory) => assert!(
                        cache.evict_any(),
                        "bead_id=bd-9johq case=admission_must_free_a_victim"
                    ),
                    Err(err) => panic!("bead_id=bd-9johq insert_fresh failed: {err}"),
                }
            }
        }

        fn hot_cold_hit_rate(policy: PageCacheEvictionPolicy) -> f64 {
            let cache =
                ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, MAX_BUFFERS, 1);
            cache.set_eviction_policy(policy);
            cache.reset_metrics();
            let mut cold = 1_000_u32;
            for _ in 0..ROUNDS {
                for hot in 1..=HOT {
                    touch(&cache, hot);
                }
                for _ in 0..COLD_BURST {
                    touch(&cache, cold);
                    cold += 1;
                }
            }
            cache.metrics_snapshot().hit_rate_percent()
        }

        let arbitrary = hot_cold_hit_rate(PageCacheEvictionPolicy::Arbitrary);
        let s3fifo = hot_cold_hit_rate(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(
            MAX_BUFFERS,
        )));
        let arc = hot_cold_hit_rate(PageCacheEvictionPolicy::Arc(ArcEvictionConfig::new(
            MAX_BUFFERS,
        )));
        let adaptive = hot_cold_hit_rate(PageCacheEvictionPolicy::S3FifoAdaptive(
            S3FifoConfig::new(MAX_BUFFERS),
        ));

        // Perfect hot-set protection yields ~HOT/(HOT+COLD_BURST).
        let ideal = f64::from(HOT) / f64::from(HOT + COLD_BURST) * 100.0;
        eprintln!(
            "bead_id=bd-9johq workload=hot_cold_scan max_buffers={MAX_BUFFERS} hot={HOT} cold_burst={COLD_BURST} rounds={ROUNDS} ideal_protected={ideal:.2}%"
        );
        eprintln!(
            "bead_id=bd-9johq hit_rate%: arbitrary={arbitrary:.2} s3fifo={s3fifo:.2} arc={arc:.2} s3fifo_adaptive={adaptive:.2}"
        );

        // The scan-resistant policies must protect the hot set (proves they are
        // wired end-to-end and choose cold victims) — within reach of the ideal.
        for (name, rate) in [
            ("s3fifo", s3fifo),
            ("arc", arc),
            ("s3fifo_adaptive", adaptive),
        ] {
            assert!(
                rate >= 20.0,
                "bead_id=bd-9johq case=scan_resistant_protects_hot_set policy={name} hit_rate={rate:.2} ideal={ideal:.2}"
            );
        }
        for (name, rate) in [
            ("arbitrary", arbitrary),
            ("s3fifo", s3fifo),
            ("arc", arc),
            ("s3fifo_adaptive", adaptive),
        ] {
            assert!(
                (0.0..=100.0).contains(&rate),
                "bead_id=bd-9johq case=valid_hit_rate policy={name} hit_rate={rate}"
            );
        }
    }

    /// bd-9johq (hardening): real-policy hit-rate comparison on a deterministic
    /// SKEWED-frequency (Zipf-ish) workload over a key space larger than the
    /// cache — the family where ARC's frequency-awareness and S3FifoAdaptive's
    /// Thompson resampling (the workload exceeds RESAMPLE_INTERVAL accesses)
    /// could most plausibly diverge from plain S3-FIFO. Confirms the "keep
    /// S3-FIFO default" decision beyond the scan-resistance workload.
    #[test]
    fn bench_real_eviction_policies_zipfian_hit_rate() {
        const MAX_BUFFERS: usize = 64;
        const DOMAIN: u32 = 512;
        const ACCESSES: usize = 20_000;
        const SKEW: f64 = 2.0;
        const SEED: u64 = 0x5DEE_CE66_D1B5_4A32;

        fn touch(cache: &ShardedPageCache, page: u32) {
            let pn = PageNumber::new(page).unwrap();
            if cache.get_copy(pn).is_some() {
                return;
            }
            loop {
                match cache.insert_fresh(pn, |_| {}) {
                    Ok(()) => return,
                    Err(FrankenError::OutOfMemory) => assert!(
                        cache.evict_any(),
                        "bead_id=bd-9johq case=zipf_admission_frees_victim"
                    ),
                    Err(err) => panic!("bead_id=bd-9johq zipf insert_fresh failed: {err}"),
                }
            }
        }

        // Deterministic SplitMix64 -> Zipf-ish key (low keys hot).
        fn zipf_key(state: &mut u64, domain: u32, skew: f64) -> u32 {
            *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = *state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            let bits = z >> 11; // 53 random bits
            #[allow(clippy::cast_precision_loss)]
            let u = (bits as f64) * (1.0_f64 / ((1_u64 << 53) as f64));
            #[allow(
                clippy::cast_possible_truncation,
                clippy::cast_sign_loss,
                clippy::cast_precision_loss
            )]
            let idx = (u.powf(skew) * f64::from(domain)) as u32;
            1 + idx.min(domain - 1)
        }

        fn zipf_hit_rate(policy: PageCacheEvictionPolicy) -> f64 {
            let cache =
                ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, MAX_BUFFERS, 1);
            cache.set_eviction_policy(policy);
            cache.reset_metrics();
            let mut state = SEED;
            for _ in 0..ACCESSES {
                touch(&cache, zipf_key(&mut state, DOMAIN, SKEW));
            }
            cache.metrics_snapshot().hit_rate_percent()
        }

        let arbitrary = zipf_hit_rate(PageCacheEvictionPolicy::Arbitrary);
        let s3fifo = zipf_hit_rate(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(
            MAX_BUFFERS,
        )));
        let arc = zipf_hit_rate(PageCacheEvictionPolicy::Arc(ArcEvictionConfig::new(
            MAX_BUFFERS,
        )));
        let adaptive = zipf_hit_rate(PageCacheEvictionPolicy::S3FifoAdaptive(S3FifoConfig::new(
            MAX_BUFFERS,
        )));

        eprintln!(
            "bead_id=bd-9johq workload=zipfian domain={DOMAIN} max_buffers={MAX_BUFFERS} skew={SKEW} accesses={ACCESSES}"
        );
        eprintln!(
            "bead_id=bd-9johq hit_rate%: arbitrary={arbitrary:.2} s3fifo={s3fifo:.2} arc={arc:.2} s3fifo_adaptive={adaptive:.2}"
        );

        for (name, rate) in [
            ("arbitrary", arbitrary),
            ("s3fifo", s3fifo),
            ("arc", arc),
            ("s3fifo_adaptive", adaptive),
        ] {
            assert!(
                (0.0..=100.0).contains(&rate),
                "bead_id=bd-9johq case=zipf_valid_hit_rate policy={name} hit_rate={rate}"
            );
        }
        // Frequency-aware reconstruction policies must exploit the skew (keep
        // hot keys resident) — proves they engage end-to-end on this workload.
        for (name, rate) in [
            ("s3fifo", s3fifo),
            ("arc", arc),
            ("s3fifo_adaptive", adaptive),
        ] {
            assert!(
                rate >= 10.0,
                "bead_id=bd-9johq case=zipf_freq_aware_exploits_skew policy={name} hit_rate={rate:.2}"
            );
        }
    }

    #[test]
    fn test_cache_monitor_page_snapshots_rank_hot_pages_by_access_frequency() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 32, 1);
        cache.set_eviction_policy(PageCacheEvictionPolicy::S3Fifo(S3FifoConfig::new(32)));
        cache.reset_metrics();

        let hot_pages = [
            PageNumber::ONE,
            PageNumber::new(2).unwrap(),
            PageNumber::new(3).unwrap(),
        ];
        let cold_pages = [
            PageNumber::new(21).unwrap(),
            PageNumber::new(22).unwrap(),
            PageNumber::new(23).unwrap(),
            PageNumber::new(24).unwrap(),
            PageNumber::new(25).unwrap(),
            PageNumber::new(26).unwrap(),
        ];

        let clock_start = monotonic_test_clock();
        for page_no in cold_pages {
            touch_monitored_page(&cache, page_no);
        }
        for _ in 0..48 {
            for page_no in hot_pages {
                touch_monitored_page(&cache, page_no);
            }
        }
        let elapsed = clock_start.elapsed();

        let snapshot = cache.metrics_snapshot();
        let access_counts: HashMap<PageNumber, u64> = cache
            .page_snapshots()
            .into_iter()
            .map(|entry| (entry.page_no, entry.access_count))
            .collect();
        let hot_min = hot_pages
            .iter()
            .map(|page_no| {
                *access_counts
                    .get(page_no)
                    .expect("hot page must appear in page snapshots")
            })
            .min()
            .expect("hot pages should not be empty");
        let cold_max = cold_pages
            .iter()
            .map(|page_no| {
                *access_counts
                    .get(page_no)
                    .expect("cold page must appear in page snapshots")
            })
            .max()
            .expect("cold pages should not be empty");

        emit_cache_monitor_log(
            "test_cache_monitor_page_snapshots_rank_hot_pages_by_access_frequency",
            "working_set",
            elapsed,
            snapshot,
            json!({
                "hot_pages": hot_pages.iter().map(|page_no| page_no.get()).collect::<Vec<_>>(),
                "cold_pages": cold_pages.iter().map(|page_no| page_no.get()).collect::<Vec<_>>(),
                "hot_min_access_count": hot_min,
                "cold_max_access_count": cold_max,
                "replay_hint": "cargo test -p fsqlite-pager test_cache_monitor_page_snapshots_rank_hot_pages_by_access_frequency -- --nocapture"
            }),
        );

        assert!(
            hot_min > cold_max,
            "page snapshots should preserve access-frequency separation for working-set analysis: hot_min={hot_min} cold_max={cold_max}"
        );
    }

    #[derive(Debug, Clone, Copy)]
    enum BenchEvictionPolicy {
        Arbitrary,
        ReconstructedS3Fifo(S3FifoConfig),
    }

    #[derive(Debug, Clone)]
    struct PrototypeTrace {
        config: S3FifoConfig,
        adaptation_interval: usize,
        adaptive_bounds: (usize, usize),
        access_trace: VecDeque<PageNumber>,
        max_trace_entries: usize,
    }

    impl PrototypeTrace {
        fn new(config: S3FifoConfig) -> Self {
            let probe = S3Fifo::with_config(config);
            let max_trace_entries = config.capacity().saturating_mul(8).max(64);
            Self {
                config,
                adaptation_interval: probe.adaptation_interval(),
                adaptive_bounds: probe.adaptive_bounds(),
                access_trace: VecDeque::with_capacity(max_trace_entries),
                max_trace_entries,
            }
        }

        fn record_access(&mut self, page_no: PageNumber) {
            if self.access_trace.len() >= self.max_trace_entries {
                let _ = self.access_trace.pop_front();
            }
            self.access_trace.push_back(page_no);
        }

        fn record_admit(&mut self, page_no: PageNumber) {
            self.record_access(page_no);
        }

        fn choose_victim(&self, cache: &PageCache) -> Option<PageNumber> {
            let mut model = self.build_model(cache)?;
            let synthetic_miss = choose_synthetic_miss_page_for_bench(cache)?;
            let events = model.insert(synthetic_miss);
            events.iter().find_map(|event| match event {
                S3FifoEvent::EvictedFromSmallToGhost(page_no)
                | S3FifoEvent::EvictedFromMain(page_no)
                    if cache.pages.contains_key(page_no) =>
                {
                    Some(*page_no)
                }
                _ => None,
            })
        }

        fn build_model(&self, cache: &PageCache) -> Option<S3Fifo> {
            let resident_pages = cache.pages.len();
            if resident_pages == 0 {
                return None;
            }

            let resident_keys: std::collections::HashSet<PageNumber> =
                cache.pages.keys().copied().collect();
            let mut resident_order: Vec<PageNumber> = resident_keys.iter().copied().collect();
            resident_order.sort_unstable_by_key(|page_no| page_no.get());

            let mut model = S3Fifo::with_config(self.scaled_config(resident_pages));
            model.set_adaptation_interval(self.adaptation_interval);
            let (min_bound, max_bound) = self.scaled_bounds(resident_pages);
            model.set_adaptive_bounds(min_bound, max_bound);

            for &page_no in &self.access_trace {
                if !resident_keys.contains(&page_no) {
                    continue;
                }
                if !model.access(page_no) {
                    let _ = model.insert(page_no);
                }
            }

            let mut remaining_rounds = resident_order.len().saturating_mul(2).max(1);
            while remaining_rounds > 0 {
                let missing: Vec<PageNumber> = resident_order
                    .iter()
                    .copied()
                    .filter(|page_no| {
                        !matches!(
                            model.lookup(*page_no),
                            Some(location) if location.kind != QueueKind::Ghost
                        )
                    })
                    .collect();
                if missing.is_empty() {
                    break;
                }
                for page_no in missing {
                    let _ = model.insert(page_no);
                }
                remaining_rounds = remaining_rounds.saturating_sub(1);
            }

            Some(model)
        }

        fn scaled_config(&self, resident_pages: usize) -> S3FifoConfig {
            let capacity = resident_pages.max(1);
            let prototype_capacity = self.config.capacity().max(1);
            let small_capacity =
                scale_nonzero_for_bench(self.config.small_capacity(), prototype_capacity, capacity)
                    .clamp(1, capacity);
            let ghost_capacity =
                scale_nonzero_for_bench(self.config.ghost_capacity(), prototype_capacity, capacity)
                    .max(1);
            S3FifoConfig::with_limits(
                capacity,
                small_capacity,
                ghost_capacity,
                self.config.max_reinsert(),
            )
        }

        fn scaled_bounds(&self, resident_pages: usize) -> (usize, usize) {
            let capacity = resident_pages.max(1);
            let prototype_capacity = self.config.capacity().max(1);
            let min_bound =
                scale_nonzero_for_bench(self.adaptive_bounds.0, prototype_capacity, capacity)
                    .clamp(1, capacity);
            let max_bound =
                scale_nonzero_for_bench(self.adaptive_bounds.1, prototype_capacity, capacity)
                    .clamp(min_bound, capacity);
            (min_bound, max_bound)
        }
    }

    fn scale_nonzero_for_bench(value: usize, from_capacity: usize, to_capacity: usize) -> usize {
        if value == 0 || to_capacity == 0 {
            return 0;
        }
        let numerator = value.saturating_mul(to_capacity);
        numerator.saturating_add(from_capacity.saturating_sub(1)) / from_capacity.max(1)
    }

    fn choose_synthetic_miss_page_for_bench(cache: &PageCache) -> Option<PageNumber> {
        let mut candidate = u32::MAX - 1;
        loop {
            let page_no = PageNumber::new(candidate)?;
            if !cache.pages.contains_key(&page_no) {
                return Some(page_no);
            }
            if candidate == 1 {
                return None;
            }
            candidate = candidate.saturating_sub(1);
        }
    }

    #[derive(Debug, Clone, Copy)]
    struct HotColdEvictionBenchResult {
        elapsed: Duration,
        hot_hits: u64,
        hot_misses: u64,
        resident_hot_checks: u64,
        resident_hot_kept: u64,
        checksum: u64,
    }

    impl HotColdEvictionBenchResult {
        fn hot_hit_pct(self) -> f64 {
            let total = self.hot_hits.saturating_add(self.hot_misses);
            if total == 0 {
                0.0
            } else {
                (self.hot_hits as f64 * 100.0) / total as f64
            }
        }

        fn resident_hot_pct(self) -> f64 {
            if self.resident_hot_checks == 0 {
                0.0
            } else {
                (self.resident_hot_kept as f64 * 100.0) / self.resident_hot_checks as f64
            }
        }
    }

    fn benchmark_hot_cold_eviction(policy: BenchEvictionPolicy) -> HotColdEvictionBenchResult {
        const CAPACITY: usize = 64;
        const HOT_SET: usize = 8;
        const HOT_TOUCHES_PER_ROUND: usize = 6;
        const COLD_BURST: usize = 16;
        const ROUNDS: usize = 250;

        let mut cache = PageCache::new(PageSize::DEFAULT);
        let mut prototype = match policy {
            BenchEvictionPolicy::Arbitrary => None,
            BenchEvictionPolicy::ReconstructedS3Fifo(config) => Some(PrototypeTrace::new(config)),
        };
        let hot_pages = [7_u32, 113, 251, 389, 521, 659, 797, 941]
            .map(|page_no| PageNumber::new(page_no).unwrap());
        let mut next_cold_page = 10_000_u32;
        let mut hot_hits = 0_u64;
        let mut hot_misses = 0_u64;
        let mut resident_hot_checks = 0_u64;
        let mut resident_hot_kept = 0_u64;
        let mut checksum = 0_u64;

        for (idx, page_no) in hot_pages.iter().copied().enumerate() {
            let page = cache.insert_fresh(page_no).unwrap();
            page[0] = u8::try_from(idx + 1).unwrap();
            if let Some(trace) = &mut prototype {
                trace.record_admit(page_no);
            }
        }

        let started = Instant::now();
        for round in 0..ROUNDS {
            for _ in 0..HOT_TOUCHES_PER_ROUND {
                for (idx, page_no) in hot_pages.iter().copied().enumerate() {
                    if let Some(page) = cache.get_mut(page_no) {
                        hot_hits = hot_hits.saturating_add(1);
                        checksum = checksum.saturating_add(u64::from(page[0]));
                        if let Some(trace) = &mut prototype {
                            trace.record_access(page_no);
                        }
                    } else {
                        hot_misses = hot_misses.saturating_add(1);
                        let page = cache.insert_fresh(page_no).unwrap();
                        page[0] = u8::try_from((idx + round) % 251).unwrap_or(0);
                        if let Some(trace) = &mut prototype {
                            trace.record_admit(page_no);
                        }
                        if cache.len() > CAPACITY {
                            match &prototype {
                                Some(trace) => {
                                    let victim = trace
                                        .choose_victim(&cache)
                                        .or_else(|| cache.pages.keys().next().copied());
                                    assert!(
                                        victim.is_some_and(|page_no| cache.evict(page_no)),
                                        "test-only prototype eviction must free capacity"
                                    );
                                }
                                None => assert!(
                                    cache.evict_any(),
                                    "arbitrary hot-page reinsertion must free capacity"
                                ),
                            }
                        }
                    }
                }
            }

            for burst_idx in 0..COLD_BURST {
                let page_no = PageNumber::new(next_cold_page).unwrap();
                next_cold_page = next_cold_page.saturating_add(1);
                let page = cache.insert_fresh(page_no).unwrap();
                page[0] = u8::try_from((round + burst_idx) % 251).unwrap_or(0);
                if let Some(trace) = &mut prototype {
                    trace.record_admit(page_no);
                }
                if cache.len() > CAPACITY {
                    match &prototype {
                        Some(trace) => {
                            let victim = trace
                                .choose_victim(&cache)
                                .or_else(|| cache.pages.keys().next().copied());
                            assert!(
                                victim.is_some_and(|page_no| cache.evict(page_no)),
                                "test-only prototype eviction must free capacity"
                            );
                        }
                        None => {
                            assert!(cache.evict_any(), "cold-page admission must free capacity");
                        }
                    }
                }
            }

            resident_hot_checks = resident_hot_checks.saturating_add(HOT_SET as u64);
            resident_hot_kept = resident_hot_kept.saturating_add(
                hot_pages
                    .iter()
                    .filter(|page_no| cache.contains(**page_no))
                    .count() as u64,
            );
        }

        HotColdEvictionBenchResult {
            elapsed: started.elapsed(),
            hot_hits,
            hot_misses,
            resident_hot_checks,
            resident_hot_kept,
            checksum: black_box(checksum),
        }
    }

    fn median_duration(samples: &[HotColdEvictionBenchResult]) -> Duration {
        let mut elapsed_nanos: Vec<u128> = samples
            .iter()
            .map(|sample| sample.elapsed.as_nanos())
            .collect();
        elapsed_nanos.sort_unstable();
        let middle = elapsed_nanos[elapsed_nanos.len() / 2];
        let nanos = u64::try_from(middle).unwrap_or(u64::MAX);
        Duration::from_nanos(nanos)
    }

    #[test]
    #[ignore = "benchmark evidence only"]
    fn page_cache_hot_cold_eviction_microbench_report() {
        const SAMPLE_COUNT: usize = 3;

        let _ = benchmark_hot_cold_eviction(BenchEvictionPolicy::Arbitrary);
        let _ = benchmark_hot_cold_eviction(BenchEvictionPolicy::ReconstructedS3Fifo(
            S3FifoConfig::new(64),
        ));

        let arbitrary_samples: Vec<HotColdEvictionBenchResult> = (0..SAMPLE_COUNT)
            .map(|_| benchmark_hot_cold_eviction(BenchEvictionPolicy::Arbitrary))
            .collect();
        let prototype_samples: Vec<HotColdEvictionBenchResult> = (0..SAMPLE_COUNT)
            .map(|_| {
                benchmark_hot_cold_eviction(BenchEvictionPolicy::ReconstructedS3Fifo(
                    S3FifoConfig::new(64),
                ))
            })
            .collect();

        let arbitrary = arbitrary_samples[0];
        let prototype = prototype_samples[0];
        let arbitrary_median = median_duration(&arbitrary_samples);
        let prototype_median = median_duration(&prototype_samples);

        println!(
            "policy=Arbitrary median_ms={:.3} hot_hit_pct={:.2} resident_hot_pct={:.2} checksum={}",
            arbitrary_median.as_secs_f64() * 1_000.0,
            arbitrary.hot_hit_pct(),
            arbitrary.resident_hot_pct(),
            arbitrary.checksum
        );
        println!(
            "policy=ReconstructedS3Fifo median_ms={:.3} hot_hit_pct={:.2} resident_hot_pct={:.2} checksum={}",
            prototype_median.as_secs_f64() * 1_000.0,
            prototype.hot_hit_pct(),
            prototype.resident_hot_pct(),
            prototype.checksum
        );
        println!(
            "delta_hot_hit_pct={:.2} delta_resident_hot_pct={:.2} slowdown_x={:.2}",
            prototype.hot_hit_pct() - arbitrary.hot_hit_pct(),
            prototype.resident_hot_pct() - arbitrary.resident_hot_pct(),
            prototype_median.as_secs_f64() / arbitrary_median.as_secs_f64()
        );

        assert!(
            prototype.hot_hit_pct() > arbitrary.hot_hit_pct(),
            "prototype must improve hot hit rate on the focused hot/cold workload"
        );
        assert!(
            prototype.resident_hot_pct() > arbitrary.resident_hot_pct(),
            "prototype must retain more hot pages across cold bursts"
        );
    }

    // -----------------------------------------------------------------------
    // bd-22n.8 — Allocation-Free Read Path Tests (Pager Layer)
    // -----------------------------------------------------------------------

    const BEAD_22N8: &str = "bd-22n.8";

    #[test]
    fn test_cache_lookup_no_alloc() {
        run_async_test(|| async {
            // bd-22n.8: Buffer pool cache lookup is allocation-free.
            //
            // PageCache::get() returns Option<&[u8]> — a reference into the
            // pool-allocated buffer.  It does a HashMap::get + PageBuf::as_slice,
            // neither of which allocates.
            //
            // We verify by: (a) checking the returned &[u8] is the same pointer
            // as the original PageBuf, and (b) repeating the lookup many times
            // and verifying pointer stability (proves no reallocation).
            let (cx, file) = setup();

            let data = vec![0xBE_u8; 4096];
            file.write(&cx, &data, 0).await.unwrap();

            let mut cache = PageCache::new(PageSize::DEFAULT);
            let page1 = PageNumber::ONE;

            // Cold read — allocates from pool.
            let initial = cache.read_page(&cx, &file, page1).await.unwrap();
            let initial_ptr = initial.as_ptr();

            // Hot reads — must be allocation-free (same pointer).
            for round in 0..100u32 {
                let cached = cache.get(page1).unwrap();
                assert_eq!(
                    cached.as_ptr(),
                    initial_ptr,
                    "bead_id={BEAD_22N8} case=cache_lookup_no_alloc \
                     round={round} pointer must be stable (no realloc)"
                );
            }
        });
    }

    #[test]
    fn test_cache_lookup_hit_returns_reference() {
        // bd-22n.8: Verify structurally that get() returns a borrow, not a copy.
        // We insert a page, mutate it via get_mut, then verify get() sees the
        // mutation at the same pointer — proving it's a reference into the
        // same memory.
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let page1 = PageNumber::ONE;

        // Insert a fresh page and write a sentinel.
        let fresh = cache.insert_fresh(page1).unwrap();
        fresh[0] = 0xAA;
        let ptr_after_insert = cache.get(page1).unwrap().as_ptr();

        // Mutate in place.
        let mutref = cache.get_mut(page1).unwrap();
        mutref[1] = 0xBB;

        // get() must see the mutation AND return the same pointer.
        let read_back = cache.get(page1).unwrap();
        assert_eq!(
            read_back.as_ptr(),
            ptr_after_insert,
            "bead_id={BEAD_22N8} case=cache_lookup_returns_reference \
             pointer must be stable through mutation"
        );
        assert_eq!(read_back[0], 0xAA);
        assert_eq!(read_back[1], 0xBB);
    }

    #[test]
    fn test_pool_reuse_avoids_alloc_on_reread() {
        run_async_test(|| async {
            // bd-22n.8: After eviction, re-reading a page reuses a pool buffer
            // rather than allocating fresh memory.  This ensures the read path
            // is allocation-free in steady state (pool has recycled buffers).
            let (cx, file) = setup();

            let data = vec![0xDD_u8; 4096];
            file.write(&cx, &data, 0).await.unwrap();

            let mut cache = PageCache::new(PageSize::DEFAULT);
            let page1 = PageNumber::ONE;

            // Cold read, then evict.
            let _ = cache.read_page(&cx, &file, page1).await.unwrap();
            assert_eq!(cache.pool().available(), 0);
            cache.evict(page1);
            assert_eq!(
                cache.pool().available(),
                1,
                "bead_id={BEAD_22N8} case=evicted_buffer_returned_to_pool"
            );

            // Re-read: pool has a buffer, so no new allocation needed.
            let reread = cache.read_page(&cx, &file, page1).await.unwrap();
            assert_eq!(
                reread,
                data.as_slice(),
                "bead_id={BEAD_22N8} case=pool_reuse_data_correct"
            );
            assert_eq!(
                cache.pool().available(),
                0,
                "bead_id={BEAD_22N8} case=pool_buffer_consumed_on_reread"
            );
        });
    }

    // -----------------------------------------------------------------------
    // bd-3wop3.2 — ShardedPageCache Tests
    // -----------------------------------------------------------------------

    const BEAD_3WOP3_2: &str = "bd-3wop3.2";
    const SHARDED_CACHE_PERF_REPLAY: &str = "cargo test --locked --profile release-perf \
        --package fsqlite-pager --lib page_cache::tests::test_sharded_cache_throughput_vs_single \
        -- --exact --ignored --nocapture --test-threads=1";
    const FAST_PATH_LATENCY_REPLAY: &str = "cargo test --locked --profile release-perf \
        --package fsqlite-pager --lib page_cache::tests::test_fast_path_vs_sharded_latency_comparison \
        -- --exact --ignored --nocapture --test-threads=1";

    fn measure_single_cache_insert_read(iterations: u32) -> Duration {
        let mut cache = PageCache::new(PageSize::DEFAULT);
        let mut checksum = 0_u8;
        let started = Instant::now();
        for i in 1..=iterations {
            let page_no = PageNumber::new(i).unwrap();
            let value = u8::try_from(i & 0xff).unwrap();
            cache.insert_fresh(page_no).unwrap()[0] = value;
            checksum ^= black_box(cache.get(page_no).unwrap()[0]);
        }
        black_box(checksum);
        started.elapsed()
    }

    fn measure_sharded_cache_insert_read(iterations: u32) -> Duration {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let mut checksum = 0_u8;
        let started = Instant::now();
        for i in 1..=iterations {
            let page_no = PageNumber::new(i).unwrap();
            let value = u8::try_from(i & 0xff).unwrap();
            cache.insert_fresh(page_no, |data| data[0] = value).unwrap();
            checksum ^= black_box(cache.with_page(page_no, |data| data[0]).unwrap());
        }
        black_box(checksum);
        started.elapsed()
    }

    fn latency_lookup_page(lookup: u32, working_set_pages: u32) -> PageNumber {
        let page_index = lookup.wrapping_mul(17) % working_set_pages;
        PageNumber::new(page_index + 1).expect("latency lookup page number is nonzero")
    }

    fn populate_latency_lookup_cache(cache: &ShardedPageCache, working_set_pages: u32) {
        for page_index in 1..=working_set_pages {
            let page_no =
                PageNumber::new(page_index).expect("latency setup page number is nonzero");
            let expected = u8::try_from(page_index & 0xff).expect("page marker fits in a byte");
            cache
                .insert_fresh(page_no, |data| data[0] = expected)
                .expect("latency setup page insertion succeeds");
            assert_eq!(
                cache
                    .with_page(page_no, |data| data[0])
                    .expect("latency setup page remains resident"),
                expected,
                "bead_id={BEAD_FZR07} case=latency_setup_lookup_correct page={page_index}"
            );
        }
        assert_eq!(
            cache.len(),
            usize::try_from(working_set_pages).expect("working set length fits usize"),
            "bead_id={BEAD_FZR07} case=latency_setup_residency"
        );
    }

    fn hot_latency_lookup(cache: &ShardedPageCache, lookup: u32, working_set_pages: u32) -> u8 {
        let page_no = latency_lookup_page(lookup, working_set_pages);
        cache
            .with_page(page_no, |data| black_box(data[0]))
            .expect("warmed latency lookup remains resident")
    }

    fn measure_warmed_latency_lookup(
        use_fast_path: bool,
        working_set_pages: u32,
        warmup_lookups: u32,
        timed_lookups: u32,
    ) -> Duration {
        let cache = if use_fast_path {
            ShardedPageCache::new_single_connection(PageSize::DEFAULT)
        } else {
            ShardedPageCache::new(PageSize::DEFAULT)
        };
        populate_latency_lookup_cache(&cache, working_set_pages);

        let mut warmup_checksum = 0_u8;
        for lookup in 0..warmup_lookups {
            warmup_checksum =
                warmup_checksum.wrapping_add(hot_latency_lookup(&cache, lookup, working_set_pages));
        }
        black_box(warmup_checksum);

        let mut checksum = 0_u8;
        let started = Instant::now();
        for lookup in 0..timed_lookups {
            checksum = checksum.wrapping_add(hot_latency_lookup(&cache, lookup, working_set_pages));
        }
        black_box(checksum);
        started.elapsed()
    }

    fn median_ratio(ratios: &mut [f64]) -> f64 {
        assert!(!ratios.is_empty(), "median requires at least one ratio");
        ratios.sort_by(f64::total_cmp);
        ratios[ratios.len() / 2]
    }

    #[test]
    fn test_sharded_cache_perf_median_uses_middle_sample() {
        let mut ratios = [9.0, 1.0, 7.0, 3.0, 5.0];
        assert_eq!(median_ratio(&mut ratios), 5.0);
    }

    #[test]
    fn test_sharded_cache_basic_operations() {
        // Basic insert/get/evict operations on sharded cache.
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();

        // Insert two pages
        cache.insert_fresh(p1, |data| data[0] = 0xAA).unwrap();
        cache.insert_fresh(p2, |data| data[0] = 0xBB).unwrap();

        assert_eq!(cache.len(), 2);
        assert!(cache.contains(p1));
        assert!(cache.contains(p2));

        // Read back
        cache.with_page(p1, |data| assert_eq!(data[0], 0xAA));
        cache.with_page(p2, |data| assert_eq!(data[0], 0xBB));

        // Evict one
        assert!(cache.evict(p1));
        assert!(!cache.contains(p1));
        assert!(cache.contains(p2));
        assert_eq!(cache.len(), 1);

        // Metrics
        let m = cache.metrics_snapshot();
        assert_eq!(m.admits, 2, "bead_id={BEAD_3WOP3_2} case=basic_admits");
        assert_eq!(
            m.evictions, 1,
            "bead_id={BEAD_3WOP3_2} case=basic_evictions"
        );
    }

    #[test]
    fn test_sharded_cache_prefetch_preserves_pages_and_metrics() {
        for (case, fast_path, overflow) in [
            ("fast_array", true, false),
            ("flat_slots", false, false),
            ("overflow_shard", false, true),
        ] {
            let mut cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 4, 4);
            if fast_path {
                cache.enable_fast_path();
            }
            let resident = PageNumber::new(2).unwrap();
            let missing = PageNumber::new(5).unwrap();

            let assert_hint_preserves_state = |page_no| {
                let metrics = cache.metrics_snapshot();
                let pages = cache.page_snapshots();
                let pool_state = (
                    cache.pool().total_buffers(),
                    cache.pool().available(),
                    cache.pool().metrics_snapshot(),
                );

                cache.prefetch_page_hint(page_no);

                assert_eq!(cache.metrics_snapshot(), metrics, "case={case}");
                assert_eq!(cache.page_snapshots(), pages, "case={case}");
                assert_eq!(
                    (
                        cache.pool().total_buffers(),
                        cache.pool().available(),
                        cache.pool().metrics_snapshot(),
                    ),
                    pool_state,
                    "prefetch must not allocate or acquire a page buffer: case={case}"
                );
            };

            // An absent page hint must not create a page or count as a miss.
            assert_hint_preserves_state(resident);
            assert!(cache.is_empty(), "case={case}");

            if overflow {
                // Place the fixture in the overflow tier explicitly so this
                // test covers its resident-byte hint without depending on a
                // particular hash-table capacity or collision distribution.
                let mut buf = cache.pool().acquire().unwrap();
                buf.as_mut_slice().fill(0x5A);
                let shard_idx = cache.shard_index(resident);
                assert!(
                    cache.shards[shard_idx]
                        .lock()
                        .insert_with_dirty_state(resident, buf, true)
                );
                cache.shards_dirty.store(true, Ordering::Release);
                assert!(!cache.flat_slots.contains(resident));
            } else {
                cache.insert_fresh(resident, |data| data.fill(0x5A)).unwrap();
                if !fast_path {
                    assert!(cache.flat_slots.contains(resident));
                }
            }

            // Hints must leave dirtiness, access counts, and eviction state
            // alone for both resident and missing pages.
            assert_hint_preserves_state(resident);
            assert_hint_preserves_state(missing);
            assert_eq!(
                cache.get_copy(resident).unwrap(),
                vec![0x5A; PageSize::DEFAULT.as_usize()],
                "case={case}"
            );
            assert!(!cache.contains(missing), "case={case}");

            assert!(cache.evict(resident), "case={case}");
            assert_hint_preserves_state(resident);
            assert!(cache.is_empty(), "case={case}");
        }
    }

    #[test]
    fn test_sharded_cache_shard_distribution() {
        // Verify that pages are distributed across multiple shards.
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        // Insert 256 sequential pages (should use multiple shards)
        for i in 1..=256u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.insert_fresh(pn, |_| {}).unwrap();
        }

        let dist = cache.shard_distribution();
        assert_eq!(dist.len(), cache.shard_count());

        // Count non-empty shards
        let non_empty = dist.iter().filter(|&&n| n > 0).count();

        // With 256 pages and the default shard count, we expect good distribution.
        // Multiplicative hashing should spread sequential keys well.
        assert!(
            non_empty >= 64,
            "bead_id={BEAD_3WOP3_2} case=shard_distribution \
             expected at least 64 non-empty shards, got {non_empty}"
        );

        // No shard should have more than ~10 pages (avg is 2)
        let max_per_shard = *dist.iter().max().unwrap();
        assert!(
            max_per_shard <= 16,
            "bead_id={BEAD_3WOP3_2} case=shard_balance \
             expected max 16 pages per shard, got {max_per_shard}"
        );
    }

    #[test]
    fn test_sharded_cache_cross_shard_eviction() {
        // Verify evict_any() can find pages across different shards.
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        // Insert pages that should land in different shards
        for i in 1..=16u32 {
            let pn = PageNumber::new(i * 100).unwrap();
            cache.insert_fresh(pn, |_| {}).unwrap();
        }

        assert_eq!(cache.len(), 16);

        // Evict all via evict_any()
        let mut evicted = 0;
        while cache.evict_any() {
            evicted += 1;
            assert!(
                evicted <= 100,
                "bead_id={BEAD_3WOP3_2} case=cross_shard_eviction infinite loop"
            );
        }

        assert_eq!(
            evicted, 16,
            "bead_id={BEAD_3WOP3_2} case=cross_shard_eviction_count"
        );
        assert!(cache.is_empty());
    }

    #[test]
    fn test_flat_slot_snapshot_retries_after_pgno_flip_before_lock() {
        let slots = std::sync::Arc::new(FlatPageSlots::new(8));
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);
        let old_page = PageNumber::ONE;
        let new_page = PageNumber::new(2).unwrap();

        let old_buf = pool.acquire().unwrap();
        assert!(slots.try_insert(old_page, old_buf).unwrap());

        let slot_idx = slots.find_slot(old_page).unwrap();
        let slot = slots.get_slot(slot_idx).unwrap();
        let mut guard = slot.data.lock();
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let slots_for_thread = std::sync::Arc::clone(&slots);
        let barrier_for_thread = std::sync::Arc::clone(&barrier);

        let handle = std::thread::spawn(move || {
            slots_for_thread
                .get_slot(slot_idx)
                .unwrap()
                .stable_snapshot_with_barrier(&barrier_for_thread)
        });

        barrier.wait();
        slot.pgno.store(new_page.get(), Ordering::Release);

        let new_buf = pool.acquire().unwrap();
        *guard = Some(CachedPageEntry::new(new_buf));
        drop(guard);

        let snapshot = handle
            .join()
            .unwrap()
            .expect("snapshot should retry and observe the replacement page");
        assert_eq!(
            snapshot.page_no, new_page,
            "snapshot must not pair a stale page number with a newer slot entry"
        );
    }

    #[test]
    fn test_atomic_slot_publish_waits_for_payload_install() {
        let slots = std::sync::Arc::new(FlatPageSlots::new(8));
        let page_no = PageNumber::ONE;
        let slot_idx = slots.hash_pgno(page_no.get());
        let slot = slots.get_or_init_slot(slot_idx);
        let guard = slot.data.lock();
        let start = std::sync::Arc::new(std::sync::Barrier::new(2));
        let thread_slots = std::sync::Arc::clone(&slots);
        let thread_start = std::sync::Arc::clone(&start);

        let handle = std::thread::spawn(move || {
            thread_start.wait();
            let mut buf = PageBuf::new(PageSize::DEFAULT);
            buf.as_mut_slice().fill(page_pattern(page_no));
            thread_slots
                .try_insert(page_no, buf)
                .expect("atomic slot insert should stay in flat slots")
        });

        start.wait();
        let clock_start = monotonic_test_clock();
        while clock_start.elapsed() < Duration::from_millis(20) {
            assert_ne!(
                slot.pgno.load(Ordering::Acquire),
                page_no.get(),
                "bead_id={BEAD_TZLZB} case=publish_after_payload_install"
            );
            std::thread::yield_now();
        }

        drop(guard);
        assert!(
            handle.join().expect("slot insert thread must not panic"),
            "bead_id={BEAD_TZLZB} case=insert_new_after_payload_lock_released"
        );
        let copy = slots
            .get_copy(page_no)
            .expect("published page should be readable after payload install");
        assert_eq!(
            copy[0],
            page_pattern(page_no),
            "bead_id={BEAD_TZLZB} case=published_payload_matches"
        );
    }

    #[test]
    fn test_sharded_cache_clear() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        for i in 1..=100u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.insert_fresh(pn, |_| {}).unwrap();
        }

        assert_eq!(cache.len(), 100);
        cache.clear();
        assert!(cache.is_empty());
        assert_eq!(cache.len(), 0);

        let m = cache.metrics_snapshot();
        assert_eq!(
            m.evictions, 100,
            "bead_id={BEAD_3WOP3_2} case=clear_evictions"
        );
    }

    /// Shape: connection-open `refresh_committed_state` calls `cache.clear()`
    /// on a freshly-allocated cache where the flat-slot fast path has absorbed
    /// every admit (the dominant case at MT8). Before the `shards_dirty`
    /// short-circuit, this still walked all 128 shard mutexes per call.
    ///
    /// Toggling the flag's "true at start" state via `shards_dirty.store(true)`
    /// lets us pair an apples-to-apples baseline (forced 128-shard walk) and
    /// optimized run (early swap returns false) inside one bench, in one build,
    /// avoiding cross-binary noise.
    ///
    /// Run via:
    ///   cargo test -p fsqlite-pager --lib --profile release-perf --
    ///     --ignored --nocapture
    ///     bench_sharded_cache_clear_empty_shards_microbench
    #[test]
    #[ignore = "microbench, run with --ignored --nocapture"]
    fn bench_sharded_cache_clear_empty_shards_microbench() {
        const ITERS: usize = 1_000_000;
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        // Warmup the optimized fast path.
        for _ in 0..ITERS / 10 {
            cache.clear();
        }

        // Optimized: shards_dirty starts false, swap returns false, no walk.
        let start = std::time::Instant::now();
        for _ in 0..ITERS {
            cache.clear();
        }
        let elapsed_opt = start.elapsed();
        let per_call_opt = elapsed_opt / u32::try_from(ITERS).unwrap();

        // Baseline: force shards_dirty=true at the top of every clear so the
        // 128-shard mutex walk fires, the same shape the previous
        // unconditional walk paid on every connection open.
        let start = std::time::Instant::now();
        for _ in 0..ITERS {
            cache.shards_dirty.store(true, Ordering::Release);
            cache.clear();
        }
        let elapsed_base = start.elapsed();
        let per_call_base = elapsed_base / u32::try_from(ITERS).unwrap();

        let speedup = per_call_base.as_nanos() as f64 / per_call_opt.as_nanos().max(1) as f64;
        eprintln!(
            "bench_sharded_cache_clear_empty_shards_microbench: ITERS={ITERS} \
             baseline={per_call_base:?} optimized={per_call_opt:?} \
             speedup={speedup:.2}x"
        );
    }

    #[test]
    fn test_sharded_cache_metrics_aggregation() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);

        // Generate cache hits and misses across multiple shards
        for i in 1..=50u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.insert_fresh(pn, |_| {}).unwrap();
        }

        // Hit existing pages
        for i in 1..=50u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.with_page(pn, |_| {});
        }

        // Miss non-existent pages
        for i in 51..=100u32 {
            let pn = PageNumber::new(i).unwrap();
            cache.with_page(pn, |_| {});
        }

        let m = cache.metrics_snapshot();
        assert_eq!(m.admits, 50, "bead_id={BEAD_3WOP3_2} case=metrics_admits");
        assert_eq!(m.hits, 50, "bead_id={BEAD_3WOP3_2} case=metrics_hits");
        assert_eq!(m.misses, 50, "bead_id={BEAD_3WOP3_2} case=metrics_misses");
        assert_eq!(
            m.cached_pages, 50,
            "bead_id={BEAD_3WOP3_2} case=metrics_cached_pages"
        );

        cache.reset_metrics();
        let reset = cache.metrics_snapshot();
        assert_eq!(reset.hits, 0, "bead_id={BEAD_3WOP3_2} case=reset_metrics");
        assert_eq!(reset.misses, 0);
        assert_eq!(reset.admits, 0);
        // cached_pages should still be 50 (reset doesn't clear data)
        assert_eq!(reset.cached_pages, 50);
    }

    #[test]
    fn test_sharded_cache_shard_padding_alignment() {
        // Verify cache-line alignment by checking struct sizes.
        // PageCacheShard is #[repr(align(64))], so size must be multiple of 64.
        let shard_size = std::mem::size_of::<PageCacheShard>();
        assert!(
            shard_size >= 64,
            "bead_id={BEAD_3WOP3_2} case=shard_padding \
             PageCacheShard size {shard_size} should be >= 64 bytes"
        );
        assert_eq!(
            shard_size % 64,
            0,
            "bead_id={BEAD_3WOP3_2} case=shard_alignment \
             PageCacheShard size {shard_size} must be multiple of 64"
        );

        // Verify alignment requirement
        let shard_align = std::mem::align_of::<PageCacheShard>();
        assert_eq!(
            shard_align, 64,
            "bead_id={BEAD_3WOP3_2} case=shard_align_req \
             PageCacheShard alignment should be 64, got {shard_align}"
        );
    }

    #[test]
    fn test_sharded_cache_with_page_mut() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data.fill(0)).unwrap();

        // Mutate via callback
        cache.with_page_mut(p1, |data| {
            data[0] = 0x12;
            data[1] = 0x34;
        });

        // Verify mutation persisted
        cache.with_page(p1, |data| {
            assert_eq!(data[0], 0x12, "bead_id={BEAD_3WOP3_2} case=with_page_mut_0");
            assert_eq!(data[1], 0x34, "bead_id={BEAD_3WOP3_2} case=with_page_mut_1");
        });
    }

    #[test]
    fn test_sharded_cache_insert_buffer() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        // Acquire a buffer from the pool
        let mut buf = cache.pool().acquire().unwrap();
        buf.as_mut_slice().fill(0xEE);

        cache.insert_buffer(p1, buf);

        assert!(cache.contains(p1));
        cache.with_page(p1, |data| {
            assert!(
                data.iter().all(|&b| b == 0xEE),
                "bead_id={BEAD_3WOP3_2} case=insert_buffer_data"
            );
        });
    }

    #[test]
    fn test_sharded_cache_vfs_read_write() {
        run_async_test(|| async {
            let (cx, file) = setup();

            // Write test data to VFS
            let test_data = vec![0xAB_u8; 4096];
            file.write(&cx, &test_data, 0).await.unwrap();

            let cache = ShardedPageCache::new(PageSize::DEFAULT);
            let p1 = PageNumber::ONE;

            // Read through cache
            let result = cache
                .read_page(&cx, &file, p1, |data| {
                    assert_eq!(
                        data,
                        test_data.as_slice(),
                        "bead_id={BEAD_3WOP3_2} case=vfs_read_data"
                    );
                    data[0]
                })
                .await;
            assert_eq!(result.unwrap(), 0xAB);

            // Modify and write back
            cache.with_page_mut(p1, |data| data[0] = 0xCD);
            cache.write_page(&cx, &file, p1).await.unwrap();

            // Verify write
            let mut verify = vec![0u8; 4096];
            file.read(&cx, &mut verify, 0).await.unwrap();
            assert_eq!(
                verify[0], 0xCD,
                "bead_id={BEAD_3WOP3_2} case=vfs_write_verify"
            );
        });
    }

    // --- Concurrency tests ---

    #[test]
    fn test_sharded_cache_8_threads_no_deadlock() {
        // 8 threads performing concurrent operations without deadlock.
        use std::sync::Arc;
        use std::thread;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let num_threads = 8;
        let ops_per_thread = 1000;

        let handles: Vec<_> = (0..num_threads)
            .map(|tid| {
                let c = Arc::clone(&cache);
                thread::spawn(move || {
                    for i in 0..ops_per_thread {
                        // Each thread works on different page ranges to avoid conflicts
                        let base = tid * 10000 + i;
                        let pn = PageNumber::new(base as u32 + 1).unwrap();

                        // Insert
                        c.insert_fresh(pn, |data| data[0] = (tid & 0xFF) as u8)
                            .unwrap();

                        // Read back
                        c.with_page(pn, |data| {
                            assert_eq!(data[0], (tid & 0xFF) as u8);
                        });

                        // Evict every 10th
                        if i % 10 == 0 {
                            c.evict(pn);
                        }
                    }
                })
            })
            .collect();

        for h in handles {
            h.join()
                .expect("bead_id={BEAD_3WOP3_2} case=8t_no_deadlock thread panic");
        }

        // Verify no deadlock occurred (we reached here)
        let m = cache.metrics_snapshot();
        assert!(
            m.admits >= (num_threads * ops_per_thread) as u64,
            "bead_id={BEAD_3WOP3_2} case=8t_admits"
        );
    }

    #[test]
    fn test_sharded_cache_16_threads_no_deadlock() {
        // 16 threads performing concurrent operations without deadlock.
        use std::sync::Arc;
        use std::thread;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let num_threads = 16;
        let ops_per_thread = 500;

        let handles: Vec<_> = (0..num_threads)
            .map(|tid| {
                let c = Arc::clone(&cache);
                thread::spawn(move || {
                    for i in 0..ops_per_thread {
                        let base = tid * 10000 + i;
                        let pn = PageNumber::new(base as u32 + 1).unwrap();

                        c.insert_fresh(pn, |data| data[0] = ((tid * 7) & 0xFF) as u8)
                            .unwrap();
                        c.with_page(pn, |data| {
                            assert_eq!(data[0], ((tid * 7) & 0xFF) as u8);
                        });

                        if i % 5 == 0 {
                            c.evict(pn);
                        }
                    }
                })
            })
            .collect();

        for h in handles {
            h.join()
                .expect("bead_id={BEAD_3WOP3_2} case=16t_no_deadlock thread panic");
        }

        let m = cache.metrics_snapshot();
        assert!(
            m.admits >= (num_threads * ops_per_thread) as u64,
            "bead_id={BEAD_3WOP3_2} case=16t_admits"
        );
    }

    #[test]
    #[ignore = "production performance gate; replay with cargo test --locked --profile release-perf --package fsqlite-pager --lib page_cache::tests::test_sharded_cache_throughput_vs_single -- --exact --ignored --nocapture --test-threads=1"]
    fn test_sharded_cache_throughput_vs_single() {
        // This is a production-profile gate, not a debug-build timing smoke
        // test. Warm both paths, alternate their order to cancel sequential
        // drift, and gate on the median paired ratio so one scheduler outlier
        // cannot make an otherwise healthy full-workspace run fail.
        const ITERATIONS: u32 = 10_000;
        const SAMPLE_COUNT: usize = 11;

        let _ = measure_single_cache_insert_read(ITERATIONS);
        let _ = measure_sharded_cache_insert_read(ITERATIONS);

        let mut evidence = Vec::with_capacity(SAMPLE_COUNT);
        let mut ratios = Vec::with_capacity(SAMPLE_COUNT);
        for sample in 0..SAMPLE_COUNT {
            let (single_elapsed, sharded_elapsed, order) = if sample % 2 == 0 {
                (
                    measure_single_cache_insert_read(ITERATIONS),
                    measure_sharded_cache_insert_read(ITERATIONS),
                    "single_first",
                )
            } else {
                let sharded_elapsed = measure_sharded_cache_insert_read(ITERATIONS);
                let single_elapsed = measure_single_cache_insert_read(ITERATIONS);
                (single_elapsed, sharded_elapsed, "sharded_first")
            };
            let ratio =
                sharded_elapsed.as_secs_f64() / single_elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
            evidence.push((sample, order, single_elapsed, sharded_elapsed, ratio));
            ratios.push(ratio);
        }
        let ratio_median = median_ratio(&mut ratios);

        for (sample, order, single_elapsed, sharded_elapsed, ratio) in &evidence {
            eprintln!(
                "bead_id={BEAD_3WOP3_2} sample={sample} order={order} \
                 throughput_ratio={ratio:.2}x single={single_elapsed:?} \
                 sharded={sharded_elapsed:?}"
            );
        }
        eprintln!(
            "bead_id={BEAD_3WOP3_2} median_throughput_ratio={ratio_median:.2}x \
             samples={SAMPLE_COUNT} iterations={ITERATIONS} replay={SHARDED_CACHE_PERF_REPLAY}"
        );

        // Preserve the original production budget: locking and callback
        // indirection may cost at most 3x the non-sharded path.
        assert!(
            ratio_median < 3.0,
            "bead_id={BEAD_3WOP3_2} case=throughput_overhead \
             sharded cache median is {ratio_median:.2}x slower than single \
             (max 3x allowed); evidence={evidence:?}; replay={SHARDED_CACHE_PERF_REPLAY}"
        );
    }

    #[test]
    fn test_sharded_cache_concurrent_same_shard() {
        // Multiple threads hitting the same shard should work correctly.
        use std::sync::Arc;
        use std::thread;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let num_threads = 4;
        let ops_per_thread = 500;

        // All threads use page numbers that hash to the same shard
        // We find pages with the same shard index
        let base_page = PageNumber::ONE;
        let base_shard = cache.shard_index(base_page);

        // Find other pages in the same shard
        let mut same_shard_pages = vec![1u32];
        for i in 2..10000u32 {
            let pn = PageNumber::new(i).unwrap();
            if cache.shard_index(pn) == base_shard {
                same_shard_pages.push(i);
                if same_shard_pages.len() >= (num_threads * ops_per_thread) {
                    break;
                }
            }
        }

        let pages = Arc::new(same_shard_pages);

        let handles: Vec<_> = (0..num_threads)
            .map(|tid| {
                let c = Arc::clone(&cache);
                let p = Arc::clone(&pages);
                thread::spawn(move || {
                    let start = tid * ops_per_thread;
                    for i in 0..ops_per_thread {
                        let idx = start + i;
                        if idx >= p.len() {
                            break;
                        }
                        let pn = PageNumber::new(p[idx]).unwrap();

                        c.insert_fresh(pn, |data| data[0] = (tid & 0xFF) as u8)
                            .unwrap();
                        c.with_page(pn, |_| {});
                    }
                })
            })
            .collect();

        for h in handles {
            h.join()
                .expect("bead_id={BEAD_3WOP3_2} case=concurrent_same_shard panic");
        }

        // Verify we inserted to the expected shard
        let dist = cache.shard_distribution();
        assert!(
            dist[base_shard] > 0,
            "bead_id={BEAD_3WOP3_2} case=same_shard_populated"
        );
    }

    #[test]
    fn test_sharded_cache_normalizes_configured_partition_count() {
        let cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 64, 37);
        assert_eq!(
            cache.shard_count(),
            64,
            "bead_id={BEAD_3WOP3_2} case=normalize_to_next_power_of_two"
        );
        assert_eq!(cache.shard_distribution().len(), 64);

        let min_cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 64, 1);
        assert_eq!(
            min_cache.shard_count(),
            2,
            "bead_id={BEAD_3WOP3_2} case=clamp_minimum_partitions"
        );

        let max_cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 64, 8_192);
        assert_eq!(
            max_cache.shard_count(),
            1024,
            "bead_id={BEAD_3WOP3_2} case=clamp_maximum_partitions"
        );
    }

    // =========================================================================
    // FastPageArray (bd-fzr07) tests
    // =========================================================================

    const BEAD_FZR07: &str = "bd-fzr07";
    const BEAD_EORMS: &str = "bd-eorms";

    // --- FastPageArray unit tests ---

    #[test]
    fn test_fast_page_array_basic_insert_get() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 16);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();
        let p10 = PageNumber::new(10).unwrap();

        // Insert page 1
        let mut buf1 = pool.acquire().unwrap();
        buf1.as_mut_slice().fill(0xAA);
        assert!(arr.insert(p1, buf1), "bead_id={BEAD_FZR07} case=insert_new");

        // Insert page 2
        let mut buf2 = pool.acquire().unwrap();
        buf2.as_mut_slice().fill(0xBB);
        assert!(
            arr.insert(p2, buf2),
            "bead_id={BEAD_FZR07} case=insert_new_2"
        );

        // Insert page 10 (sparse)
        let mut buf10 = pool.acquire().unwrap();
        buf10.as_mut_slice().fill(0xCC);
        assert!(
            arr.insert(p10, buf10),
            "bead_id={BEAD_FZR07} case=insert_sparse"
        );

        // Verify contents
        assert!(arr.contains(p1));
        assert!(arr.contains(p2));
        assert!(arr.contains(p10));
        assert!(!arr.contains(PageNumber::new(5).unwrap()));

        // Verify data
        let data1 = arr.get(p1).unwrap();
        assert!(
            data1.iter().all(|&b| b == 0xAA),
            "bead_id={BEAD_FZR07} case=get_data_1"
        );

        let data10 = arr.get(p10).unwrap();
        assert!(
            data10.iter().all(|&b| b == 0xCC),
            "bead_id={BEAD_FZR07} case=get_data_10"
        );
    }

    #[test]
    fn test_fast_page_array_get_mut() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);

        let p1 = PageNumber::ONE;
        let mut buf = pool.acquire().unwrap();
        buf.as_mut_slice().fill(0);
        arr.insert(p1, buf);

        // Mutate via get_mut
        let data = arr.get_mut(p1).unwrap();
        data[0] = 0x12;
        data[1] = 0x34;
        data[4095] = 0xFF;

        // Verify mutation persisted
        let read_back = arr.get(p1).unwrap();
        assert_eq!(read_back[0], 0x12, "bead_id={BEAD_FZR07} case=get_mut_0");
        assert_eq!(read_back[1], 0x34, "bead_id={BEAD_FZR07} case=get_mut_1");
        assert_eq!(
            read_back[4095], 0xFF,
            "bead_id={BEAD_FZR07} case=get_mut_4095"
        );
    }

    #[test]
    fn test_fast_page_array_remove() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();

        arr.insert(p1, pool.acquire().unwrap());
        arr.insert(p2, pool.acquire().unwrap());

        assert_eq!(arr.len(), 2);

        // Remove existing page
        assert!(arr.remove(p1), "bead_id={BEAD_FZR07} case=remove_existing");
        assert!(!arr.contains(p1));
        assert!(arr.contains(p2));
        assert_eq!(arr.len(), 1);

        // Remove non-existing page
        assert!(
            !arr.remove(PageNumber::new(100).unwrap()),
            "bead_id={BEAD_FZR07} case=remove_nonexistent"
        );
    }

    #[test]
    fn test_fast_page_array_remove_any() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 8);

        // Insert pages 1, 5, 10
        for i in [1u32, 5, 10] {
            let pn = PageNumber::new(i).unwrap();
            arr.insert(pn, pool.acquire().unwrap());
        }

        assert_eq!(arr.len(), 3);

        // Remove any - should succeed 3 times
        let evicted1 = arr.remove_any();
        assert!(evicted1.is_some(), "bead_id={BEAD_FZR07} case=remove_any_1");

        let evicted2 = arr.remove_any();
        assert!(evicted2.is_some(), "bead_id={BEAD_FZR07} case=remove_any_2");

        let evicted3 = arr.remove_any();
        assert!(evicted3.is_some(), "bead_id={BEAD_FZR07} case=remove_any_3");

        // Now array is empty
        assert_eq!(arr.len(), 0);
        assert!(
            arr.remove_any().is_none(),
            "bead_id={BEAD_FZR07} case=remove_any_empty"
        );
    }

    #[test]
    fn test_fast_page_array_remove_any_honors_sparse_eviction_cursor() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let low = PageNumber::ONE;
        let high = PageNumber::new(4096).unwrap();

        arr.insert(low, pool.acquire().unwrap());
        arr.insert(high, pool.acquire().unwrap());
        arr.next_eviction_scan_start = FastPageArray::pgno_to_idx(high);

        assert_eq!(
            arr.remove_any(),
            Some(high),
            "bead_id={BEAD_FZR07} case=cursor_prefers_high_sparse_slot"
        );
        assert_eq!(
            arr.next_eviction_scan_start, 0,
            "bead_id={BEAD_FZR07} case=cursor_wraps_after_high_slot"
        );
        assert_eq!(
            arr.remove_any(),
            Some(low),
            "bead_id={BEAD_FZR07} case=cursor_wraps_to_low_slot"
        );
        assert_eq!(
            arr.next_eviction_scan_start, 0,
            "bead_id={BEAD_FZR07} case=cursor_resets_when_empty"
        );
    }

    #[test]
    fn test_fast_page_array_clear() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 16);
        let sparse_page = PageNumber::new(4096).unwrap();

        for i in 1..=10u32 {
            arr.insert(PageNumber::new(i).unwrap(), pool.acquire().unwrap());
        }
        arr.insert(sparse_page, pool.acquire().unwrap());
        assert!(arr.remove(PageNumber::new(5).unwrap()));
        arr.insert(PageNumber::new(5).unwrap(), pool.acquire().unwrap());

        assert_eq!(arr.len(), 11);
        assert_eq!(
            arr.touched_words.len(),
            2,
            "bead_id={BEAD_FZR07} case=clear_tracks_sparse_words_once"
        );

        let removed = arr.clear();
        assert_eq!(removed, 11, "bead_id={BEAD_FZR07} case=clear_count");
        assert_eq!(arr.len(), 0);
        assert!(arr.touched_words.is_empty());
        assert!(arr.touched_slot_bits.iter().all(|&word| word == 0));
        assert!(!arr.contains(sparse_page));

        arr.insert(sparse_page, pool.acquire().unwrap());
        assert_eq!(arr.clear(), 1);
        assert!(arr.touched_words.is_empty());
    }

    #[test]
    fn test_fast_page_array_cold_reset_releases_sparse_index_storage() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 2);
        let sparse_page = PageNumber::new(4096).unwrap();

        arr.insert(sparse_page, pool.acquire().unwrap());
        assert!(
            arr.pages.len() > FAST_ARRAY_INITIAL_CAPACITY,
            "bead_id={BEAD_FZR07} case=sparse_insert_grows_backing_storage"
        );

        arr.cold_reset();

        assert_eq!(
            arr.len(),
            0,
            "bead_id={BEAD_FZR07} case=cold_reset_clears_entries"
        );
        assert_eq!(
            arr.pages.len(),
            0,
            "bead_id={BEAD_FZR07} case=cold_reset_releases_sparse_index_storage"
        );
        assert_eq!(
            arr.evictions, 1,
            "bead_id={BEAD_FZR07} case=cold_reset_tracks_eviction"
        );
    }

    #[test]
    fn test_fast_page_array_metrics() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 8);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();

        // Insert (admits)
        arr.insert(p1, pool.acquire().unwrap());
        arr.insert(p2, pool.acquire().unwrap());
        assert_eq!(arr.admits, 2, "bead_id={BEAD_FZR07} case=metrics_admits");

        // Hits
        arr.get(p1);
        arr.get(p2);
        arr.get(p1);
        assert_eq!(arr.hits, 3, "bead_id={BEAD_FZR07} case=metrics_hits");

        // Misses
        arr.get(PageNumber::new(100).unwrap());
        arr.get(PageNumber::new(200).unwrap());
        assert_eq!(arr.misses, 2, "bead_id={BEAD_FZR07} case=metrics_misses");

        // Evictions
        arr.remove(p1);
        assert_eq!(
            arr.evictions, 1,
            "bead_id={BEAD_FZR07} case=metrics_evictions"
        );

        // Reset
        arr.reset_metrics();
        assert_eq!(arr.hits, 0, "bead_id={BEAD_FZR07} case=metrics_reset_hits");
        assert_eq!(
            arr.misses, 0,
            "bead_id={BEAD_FZR07} case=metrics_reset_misses"
        );
        assert_eq!(
            arr.admits, 0,
            "bead_id={BEAD_FZR07} case=metrics_reset_admits"
        );
        assert_eq!(
            arr.evictions, 0,
            "bead_id={BEAD_FZR07} case=metrics_reset_evictions"
        );
    }

    #[test]
    fn test_fast_page_array_capacity_growth() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 2048);

        // Insert page 2000 (sparse, requires growth)
        let p2000 = PageNumber::new(2000).unwrap();
        arr.insert(p2000, pool.acquire().unwrap());

        assert!(
            arr.pages.len() >= 2000,
            "bead_id={BEAD_FZR07} case=capacity_growth array grew to {}",
            arr.pages.len()
        );
        assert!(arr.contains(p2000));

        // Verify sparse pages are None
        assert!(!arr.contains(PageNumber::new(1000).unwrap()));
        assert!(!arr.contains(PageNumber::new(1999).unwrap()));
    }

    /// xorshift64* for the fast-array oracle's operation streams.
    struct FastArrayOracleRng(u64);

    impl FastArrayOracleRng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
    }

    /// Drive the production fast array and the verbatim pre-sparse flat array
    /// through one seeded operation stream over pages
    /// `first_page .. first_page + page_space`, requiring identical results,
    /// resident sets, eviction victims, cursors, logical lengths and metrics
    /// after every step (resident sets every `resident_check_every` steps and
    /// at the end).
    fn run_fast_array_oracle(
        seed: u64,
        first_page: u32,
        page_space: u32,
        steps: usize,
        resident_check_every: usize,
    ) {
        use super::fast_page_array_ab::{FastPageArrayArm, LegacyFlatFastPageArray, Sparse};

        const MAX_RESIDENT: usize = 256;
        let last_page = first_page + (page_space - 1);
        let legacy_pool = PageBufPool::new(PageSize::DEFAULT, 2 * MAX_RESIDENT);
        let sparse_pool = PageBufPool::new(PageSize::DEFAULT, 2 * MAX_RESIDENT);
        let mut legacy = LegacyFlatFastPageArray::new_empty();
        let mut sparse = Sparse::new_empty();
        let mut rng = FastArrayOracleRng(seed | 1);
        let mut hot_base = first_page;
        for step in 0..steps {
            if step % 512 == 0 {
                hot_base = first_page + (rng.next() % u64::from(page_space)) as u32;
            }
            let pick = rng.next();
            let raw_page = if pick.is_multiple_of(4) {
                first_page + ((pick >> 8) % u64::from(page_space)) as u32
            } else {
                (hot_base + ((pick >> 8) % 96) as u32).min(last_page)
            };
            let page_no = PageNumber::new(raw_page).unwrap();
            let case = format!("seed={seed} space={page_space} step={step} page={raw_page}");
            match rng.next() % 16 {
                0..=5 => {
                    if legacy.resident_count() >= MAX_RESIDENT {
                        assert_eq!(legacy.remove_any(), sparse.remove_any(), "{case} cap");
                    }
                    let mut legacy_buf = legacy_pool.acquire().unwrap();
                    let mut sparse_buf = sparse_pool.acquire().unwrap();
                    legacy_buf.as_mut_slice()[0] = step as u8;
                    sparse_buf.as_mut_slice()[0] = step as u8;
                    assert_eq!(
                        legacy.insert(page_no, legacy_buf),
                        sparse.insert(page_no, sparse_buf),
                        "{case} insert"
                    );
                }
                6..=8 => assert_eq!(
                    legacy.read_first_byte(page_no),
                    sparse.read_first_byte(page_no),
                    "{case} get"
                ),
                9 => assert_eq!(
                    legacy.write_first_byte(page_no, !(step as u8)),
                    sparse.write_first_byte(page_no, !(step as u8)),
                    "{case} get_mut"
                ),
                10 => assert_eq!(
                    legacy.contains(page_no),
                    sparse.contains(page_no),
                    "{case} contains"
                ),
                11 => assert_eq!(
                    legacy.remove(page_no),
                    sparse.remove(page_no),
                    "{case} remove"
                ),
                12 => assert_eq!(
                    legacy.remove_any(),
                    sparse.remove_any(),
                    "{case} remove_any"
                ),
                13 => {
                    let legacy_victim = legacy
                        .take_any_clean_from_pool(&legacy_pool)
                        .map(|(page, buf)| (page, buf.as_slice()[0]));
                    let sparse_victim = sparse
                        .take_any_clean_from_pool(&sparse_pool)
                        .map(|(page, buf)| (page, buf.as_slice()[0]));
                    assert_eq!(legacy_victim, sparse_victim, "{case} take_any_clean");
                }
                14 if rng.next().is_multiple_of(8) => {
                    assert_eq!(legacy.clear(), sparse.clear(), "{case} clear");
                }
                15 if rng.next().is_multiple_of(32) => {
                    assert_eq!(
                        legacy.cold_reset(),
                        sparse.cold_reset(),
                        "{case} cold_reset"
                    );
                }
                _ => {}
            }
            assert_eq!(
                legacy.resident_count(),
                sparse.resident_count(),
                "{case} len"
            );
            assert_eq!(legacy.index_len(), sparse.index_len(), "{case} index_len");
            assert_eq!(
                legacy.eviction_cursor(),
                sparse.eviction_cursor(),
                "{case} cursor"
            );
            assert_eq!(legacy.metrics(), sparse.metrics(), "{case} metrics");
            if step % resident_check_every == 0 {
                assert_eq!(
                    legacy.resident_pages(),
                    sparse.resident_pages(),
                    "{case} residents"
                );
            }
        }
        assert_eq!(legacy.resident_pages(), sparse.resident_pages());
        assert_eq!(legacy.clear(), sparse.clear());
        let (allocated, spare) = sparse.block_counts();
        assert_eq!(allocated, 0, "clear leaves no allocated block");
        assert!(spare <= super::FAST_ARRAY_SPARE_BLOCKS);
    }

    #[test]
    fn test_fast_page_array_sparse_slots_match_legacy_flat_array() {
        // Pages 1..=HEAD sit in the inline head; later pages are in blocks.
        let head_pages = FAST_ARRAY_HEAD_SLOTS as u32;
        for seed in [1, 0x9E37_79B9_7F4A_7C15, 0xDEAD_BEEF] {
            // Dense: the :memory: shape, every page inside the inline head.
            run_fast_array_oracle(seed, 1, 300, 20_000, 64);
            // Dense across the head's end and the first few blocks.
            run_fast_array_oracle(seed, head_pages - 150, 300, 20_000, 64);
            // Sparse: resident pages scattered over a few thousand blocks.
            run_fast_array_oracle(seed, 1, 200_000, 20_000, 64);
        }
        // Wide: a large file's page range, where the flat array's length (and
        // its cursor wrap point) is set by the highest page ever touched.
        run_fast_array_oracle(7, 1, 1_500_000, 6_000, 256);
    }

    #[test]
    fn test_fast_page_array_high_page_keeps_index_sparse() {
        // The canonical cass archive: 54,020,823 pages (221 GB). One read of
        // its last page made the flat array 54,020,823 inline 88-byte slots,
        // 4.75 GB resident per read-only connection.
        const LAST_PAGE: u32 = 54_020_823;
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);
        let high = PageNumber::new(LAST_PAGE).unwrap();

        assert!(arr.insert(high, pool.acquire().unwrap()));
        assert_eq!(
            arr.pages.len(),
            LAST_PAGE as usize,
            "bead_id={BEAD_FZR07} case=logical_length_grows_as_before"
        );
        assert_eq!(arr.pages.block_counts(), (1, 0));
        // Inline head (1.4 MB) + directory (6.8 MB) + one block, against
        // 4.75 GB for the flat array.
        assert!(
            arr.pages.index_bytes() < 9 << 20,
            "bead_id={BEAD_FZR07} case=high_page_index_stays_sparse bytes={}",
            arr.pages.index_bytes()
        );
        assert_eq!(arr.get(high).map(<[u8]>::len), Some(4096));
        assert!(!arr.contains(PageNumber::new(LAST_PAGE - 1).unwrap()));

        assert!(arr.remove(high));
        assert_eq!(
            arr.pages.block_counts(),
            (0, 1),
            "bead_id={BEAD_FZR07} case=empty_block_is_recycled"
        );
        assert!(arr.insert(PageNumber::ONE, pool.acquire().unwrap()));
        assert_eq!(
            arr.pages.block_counts(),
            (0, 1),
            "bead_id={BEAD_FZR07} case=head_page_needs_no_block"
        );
        let other_block = PageNumber::new(LAST_PAGE - 64).unwrap();
        assert!(arr.insert(other_block, pool.acquire().unwrap()));
        assert_eq!(
            arr.pages.block_counts(),
            (1, 0),
            "bead_id={BEAD_FZR07} case=spare_block_is_reused"
        );
        assert_eq!(arr.resident_pages(), vec![PageNumber::ONE, other_block]);
    }

    #[test]
    fn test_fast_page_array_spare_blocks_are_bounded() {
        let blocks = FAST_ARRAY_SPARE_BLOCKS + 6;
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, blocks);
        // One page in each of the first `blocks` blocks past the inline head.
        let pages: Vec<PageNumber> = (0..blocks)
            .map(|block| {
                let idx = FAST_ARRAY_HEAD_SLOTS + block * FAST_ARRAY_BLOCK_SLOTS;
                PageNumber::new((idx + 1) as u32).unwrap()
            })
            .collect();
        for &page_no in &pages {
            arr.insert(page_no, pool.acquire().unwrap());
        }
        assert_eq!(arr.pages.block_counts(), (blocks, 0));

        assert_eq!(arr.clear(), blocks);
        assert_eq!(
            arr.pages.block_counts(),
            (0, FAST_ARRAY_SPARE_BLOCKS),
            "bead_id={BEAD_FZR07} case=clear_keeps_at_most_the_spare_cap"
        );
        for &page_no in &pages {
            assert!(!arr.contains(page_no));
        }
        for &page_no in &pages[..3] {
            arr.insert(page_no, pool.acquire().unwrap());
        }
        assert_eq!(arr.pages.block_counts(), (3, FAST_ARRAY_SPARE_BLOCKS - 3));
    }

    #[test]
    fn test_fast_page_array_overwrite() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);

        let p1 = PageNumber::ONE;

        // Insert first version
        let mut buf1 = pool.acquire().unwrap();
        buf1.as_mut_slice().fill(0xAA);
        assert!(arr.insert(p1, buf1));

        // Overwrite with second version
        let mut buf2 = pool.acquire().unwrap();
        buf2.as_mut_slice().fill(0xBB);
        assert!(
            !arr.insert(p1, buf2),
            "bead_id={BEAD_FZR07} case=overwrite_not_new"
        );

        // Verify overwritten data
        let data = arr.get(p1).unwrap();
        assert!(
            data.iter().all(|&b| b == 0xBB),
            "bead_id={BEAD_FZR07} case=overwrite_data"
        );
    }

    // --- ShardedPageCache fast path tests ---

    #[test]
    fn test_sharded_cache_new_single_connection() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);

        assert!(
            cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=single_connection_enabled"
        );

        // Basic operations should work
        let p1 = PageNumber::ONE;
        cache.insert_fresh(p1, |data| data.fill(0xDD)).unwrap();

        assert!(cache.contains(p1));
        cache.with_page(p1, |data| {
            assert!(
                data.iter().all(|&b| b == 0xDD),
                "bead_id={BEAD_FZR07} case=single_connection_data"
            );
        });
    }

    #[test]
    fn test_sharded_cache_caps_eager_flat_slot_capacity() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, DEFAULT_PAGE_BUFFER_MAX);

        assert_eq!(
            cache.flat_slots.capacity(),
            FLAT_SLOTS_TARGET_CAPACITY,
            "flat-slot front-cache should stay bounded even when the buffer pool ceiling is large"
        );
        assert_eq!(
            cache.flat_slots.allocated_chunk_count(),
            0,
            "flat-slot chunks should allocate lazily instead of eagerly faulting 1.7 MiB on open"
        );
    }

    #[test]
    fn test_sharded_cache_initial_page_hint_keeps_tiny_db_open_small() {
        let cache = ShardedPageCache::with_max_buffers_for_initial_pages(
            PageSize::DEFAULT,
            DEFAULT_PAGE_BUFFER_MAX,
            1,
        );

        assert_eq!(
            cache.flat_slots.capacity(),
            FLAT_SLOTS_MIN_CAPACITY,
            "tiny databases should not allocate the full flat-slot target on open"
        );
        assert_eq!(cache.flat_slots.allocated_chunk_count(), 0);
    }

    #[test]
    fn test_sharded_cache_initial_page_hint_scales_large_db_to_target() {
        let cache = ShardedPageCache::with_max_buffers_for_initial_pages(
            PageSize::DEFAULT,
            DEFAULT_PAGE_BUFFER_MAX,
            u32::try_from(FLAT_SLOTS_TARGET_CAPACITY).unwrap_or(u32::MAX),
        );

        assert_eq!(
            cache.flat_slots.capacity(),
            FLAT_SLOTS_TARGET_CAPACITY,
            "large databases should still get the full lock-free front-cache cap"
        );
        assert_eq!(
            cache.flat_slots.allocated_chunk_count(),
            0,
            "large-DB open must not eagerly allocate all 128 flat-slot chunks before caching pages"
        );
        cache.insert_buffer(PageNumber::ONE, PageBuf::new(PageSize::DEFAULT));
        assert_eq!(
            cache.flat_slots.allocated_chunk_count(),
            1,
            "caching page 1 alone should initialize only one 128-slot chunk"
        );
    }

    #[test]
    fn test_sharded_cache_enable_disable_fast_path() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);

        // Initially disabled
        assert!(
            !cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=initially_disabled"
        );

        // Enable fast path
        cache.enable_fast_path();
        assert!(
            cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=enabled"
        );

        // Insert some data while in fast path mode
        let p1 = PageNumber::ONE;
        cache.insert_fresh(p1, |data| data[0] = 0xEE).unwrap();
        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().len(),
            1,
            "bead_id={BEAD_FZR07} case=fast_array_contains_inserted_page_before_disable"
        );

        // Disable fast path
        cache.disable_fast_path();
        assert!(
            !cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=disabled"
        );
        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().len(),
            0,
            "bead_id={BEAD_FZR07} case=disable_clears_hidden_fast_array_pages"
        );

        // Operations now go through the sharded path with a cold cache.
        assert!(
            !cache.contains(p1),
            "bead_id={BEAD_FZR07} case=disabled_cold_reset_no_hidden_fast_page"
        );
        assert_eq!(
            cache.len(),
            0,
            "bead_id={BEAD_FZR07} case=disabled_len_reset"
        );

        cache.enable_fast_path();
        assert!(
            cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=re_enabled"
        );
        assert!(
            !cache.contains(p1),
            "bead_id={BEAD_FZR07} case=re_enabled_cold_resets_fast_array_visibility"
        );
        assert_eq!(
            cache.len(),
            0,
            "bead_id={BEAD_FZR07} case=re_enabled_len_reset"
        );
    }

    #[test]
    fn test_disable_fast_path_is_idempotent_for_sharded_cache() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data[0] = 0x5A).unwrap();
        assert!(
            cache.contains(p1),
            "bead_id={BEAD_FZR07} case=pre_disable_sharded_page_visible"
        );

        cache.disable_fast_path();

        assert!(
            !cache.is_fast_path_enabled(),
            "bead_id={BEAD_FZR07} case=disable_idempotent_stays_off"
        );
        assert!(
            cache.contains(p1),
            "bead_id={BEAD_FZR07} case=disable_idempotent_preserves_sharded_page"
        );
        assert_eq!(
            cache.len(),
            1,
            "bead_id={BEAD_FZR07} case=disable_idempotent_preserves_sharded_len"
        );
    }

    #[test]
    fn test_disable_fast_path_releases_sparse_fast_array_storage() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        let sparse_page = PageNumber::new(4096).unwrap();

        cache.enable_fast_path();
        cache
            .insert_fresh(sparse_page, |data| data[0] = 0xA5)
            .unwrap();
        assert!(
            cache.fast_array.as_ref().unwrap().lock().pages.len() > FAST_ARRAY_INITIAL_CAPACITY,
            "bead_id={BEAD_FZR07} case=sparse_fast_insert_grows_backing_storage"
        );

        cache.disable_fast_path();

        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().pages.len(),
            0,
            "bead_id={BEAD_FZR07} case=disable_releases_sparse_fast_storage"
        );
        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().len(),
            0,
            "bead_id={BEAD_FZR07} case=disable_releases_sparse_fast_entries"
        );
    }

    #[test]
    fn test_sharded_cache_clear_preserves_sparse_fast_path_storage() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        let sparse_page = PageNumber::new(4096).unwrap();

        cache.enable_fast_path();
        cache
            .insert_fresh(sparse_page, |data| data[0] = 0x7C)
            .unwrap();
        let pages_len_before_clear = cache.fast_array.as_ref().unwrap().lock().pages.len();
        assert!(
            pages_len_before_clear > FAST_ARRAY_INITIAL_CAPACITY,
            "bead_id={BEAD_FZR07} case=clear_sparse_fast_insert_grows_backing_storage"
        );

        cache.clear();

        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().pages.len(),
            pages_len_before_clear,
            "bead_id={BEAD_FZR07} case=clear_preserves_sparse_fast_storage"
        );
        assert_eq!(
            cache.fast_array.as_ref().unwrap().lock().len(),
            0,
            "bead_id={BEAD_FZR07} case=clear_releases_sparse_fast_entries"
        );
    }

    #[test]
    fn test_enable_fast_path_clears_now_inactive_sharded_tiers() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data[0] = 0xCD).unwrap();
        assert!(
            cache.contains(p1),
            "bead_id={BEAD_FZR07} case=pre_enable_contains"
        );

        cache.enable_fast_path();
        assert!(
            cache.is_empty(),
            "bead_id={BEAD_FZR07} case=enable_clears_inactive_sharded_tiers"
        );

        cache.disable_fast_path();
        assert!(
            !cache.contains(p1),
            "bead_id={BEAD_FZR07} case=disabled_does_not_resurrect_old_sharded_pages"
        );
        assert_eq!(
            cache.len(),
            0,
            "bead_id={BEAD_FZR07} case=enable_then_disable_keeps_old_sharded_tiers_cleared"
        );
    }

    #[test]
    fn test_enable_fast_path_drops_stale_fast_array_pages() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.enable_fast_path();
        cache.insert_fresh(p1, |data| data[0] = 0x11).unwrap();
        cache.disable_fast_path();

        cache.insert_fresh(p1, |data| data[0] = 0x22).unwrap();
        assert!(
            cache.contains(p1),
            "bead_id={BEAD_FZR07} case=sharded_write_visible"
        );

        cache.enable_fast_path();
        assert!(
            !cache.contains(p1),
            "bead_id={BEAD_FZR07} case=re_enable_discards_old_fast_array_state"
        );
        assert_eq!(
            cache.len(),
            0,
            "bead_id={BEAD_FZR07} case=re_enable_after_sharded_write_is_cold_reset"
        );
    }

    #[test]
    fn test_sharded_cache_clear_removes_inactive_fast_path_pages() {
        let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
        cache.enable_fast_path();

        let p1 = PageNumber::ONE;
        cache.insert_fresh(p1, |data| data[0] = 0xAB).unwrap();
        cache.disable_fast_path();

        cache.clear();
        cache.enable_fast_path();

        assert!(
            !cache.contains(p1),
            "bead_id={BEAD_FZR07} case=clear_removes_hidden_fast_array_pages"
        );
        assert_eq!(
            cache.len(),
            0,
            "bead_id={BEAD_FZR07} case=clear_resets_all_tiers"
        );
    }

    /// bd-w4pr1.8: adopting other connections' commits drops the pages they
    /// changed, keeps the others and moves the image epoch, also when none of
    /// the changed pages was cached.
    #[test]
    fn evict_changed_drops_only_the_named_pages_and_moves_the_epoch() {
        for fast_path in [false, true] {
            let mut cache = ShardedPageCache::new(PageSize::DEFAULT);
            if fast_path {
                cache.enable_fast_path();
            }
            let page = |number: u32| PageNumber::new(number).unwrap();
            for number in 1..=4 {
                cache.insert_fresh(page(number), |_| {}).unwrap();
            }
            let epoch = cache.image_epoch();

            cache.evict_changed(&[page(2), page(4), page(9)]);
            assert_eq!(
                [1, 2, 3, 4].map(|number| cache.contains(page(number))),
                [true, false, true, false],
                "fast_path={fast_path}"
            );
            assert_eq!(cache.image_epoch(), epoch + 1, "fast_path={fast_path}");

            cache.evict_changed(&[page(9)]);
            assert_eq!(cache.image_epoch(), epoch + 2, "fast_path={fast_path}");
        }
    }

    #[test]
    fn test_sharded_cache_fast_path_basic_operations() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();
        let p100 = PageNumber::new(100).unwrap();

        // Insert
        cache.insert_fresh(p1, |data| data.fill(0x11)).unwrap();
        cache.insert_fresh(p2, |data| data.fill(0x22)).unwrap();
        cache.insert_fresh(p100, |data| data.fill(0x99)).unwrap();

        assert_eq!(cache.len(), 3, "bead_id={BEAD_FZR07} case=fp_len");

        // Contains
        assert!(cache.contains(p1));
        assert!(cache.contains(p100));
        assert!(!cache.contains(PageNumber::new(50).unwrap()));

        // Get
        let v1 = cache.get(p1).unwrap();
        assert!(
            v1.iter().all(|&b| b == 0x11),
            "bead_id={BEAD_FZR07} case=fp_get_1"
        );

        // With_page
        cache.with_page(p100, |data| {
            assert!(
                data.iter().all(|&b| b == 0x99),
                "bead_id={BEAD_FZR07} case=fp_with_page"
            );
        });

        // With_page_mut
        cache.with_page_mut(p2, |data| {
            data[0] = 0xFF;
        });
        cache.with_page(p2, |data| {
            assert_eq!(data[0], 0xFF, "bead_id={BEAD_FZR07} case=fp_with_page_mut");
        });

        // Evict
        assert!(cache.evict(p1));
        assert!(!cache.contains(p1));
        assert_eq!(cache.len(), 2);

        // Evict_any
        assert!(cache.evict_any());
        assert_eq!(cache.len(), 1);

        // Clear
        cache.clear();
        assert!(cache.is_empty());
    }

    #[test]
    fn test_sharded_cache_fast_path_metrics() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();

        // Insert (admits)
        cache.insert_fresh(p1, |_| {}).unwrap();
        cache.insert_fresh(p2, |_| {}).unwrap();

        // Hits
        cache.with_page(p1, |_| {});
        cache.with_page(p2, |_| {});
        cache.with_page(p1, |_| {});

        // Misses
        cache.with_page(PageNumber::new(100).unwrap(), |_| {});

        // Evictions
        cache.evict(p1);

        let m = cache.metrics_snapshot();
        assert_eq!(m.admits, 2, "bead_id={BEAD_FZR07} case=fp_metrics_admits");
        assert_eq!(m.hits, 3, "bead_id={BEAD_FZR07} case=fp_metrics_hits");
        assert_eq!(m.misses, 1, "bead_id={BEAD_FZR07} case=fp_metrics_misses");
        assert_eq!(
            m.evictions, 1,
            "bead_id={BEAD_FZR07} case=fp_metrics_evictions"
        );
        assert_eq!(
            m.cached_pages, 1,
            "bead_id={BEAD_FZR07} case=fp_metrics_cached"
        );

        cache.reset_metrics();
        let reset = cache.metrics_snapshot();
        assert_eq!(reset.hits, 0, "bead_id={BEAD_FZR07} case=fp_metrics_reset");
        assert_eq!(reset.misses, 0);
        assert_eq!(reset.admits, 0);
        assert_eq!(reset.evictions, 0);
        // cached_pages preserved
        assert_eq!(reset.cached_pages, 1);
    }

    #[test]
    fn test_sharded_cache_fast_path_vfs_roundtrip() {
        run_async_test(|| async {
            let (cx, file) = setup();

            // Write test data to VFS
            let test_data = vec![0xAB_u8; 4096];
            file.write(&cx, &test_data, 0).await.unwrap();

            let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
            let p1 = PageNumber::ONE;

            // Read through fast path
            let result = cache
                .read_page(&cx, &file, p1, |data| {
                    assert_eq!(
                        data,
                        test_data.as_slice(),
                        "bead_id={BEAD_FZR07} case=fp_vfs_read"
                    );
                    data[0]
                })
                .await;
            assert_eq!(result.unwrap(), 0xAB);

            // Modify and write back
            cache.with_page_mut(p1, |data| data[0] = 0xCD);
            cache.write_page(&cx, &file, p1).await.unwrap();

            // Verify write
            let mut verify = vec![0u8; 4096];
            file.read(&cx, &mut verify, 0).await.unwrap();
            assert_eq!(verify[0], 0xCD, "bead_id={BEAD_FZR07} case=fp_vfs_write");
        });
    }

    #[test]
    fn test_sharded_cache_fast_path_insert_buffer() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        // Acquire buffer from pool and fill it
        let mut buf = cache.pool().acquire().unwrap();
        buf.as_mut_slice().fill(0xFE);

        // Insert via fast path
        cache.insert_buffer(p1, buf);

        assert!(cache.contains(p1));
        cache.with_page(p1, |data| {
            assert!(
                data.iter().all(|&b| b == 0xFE),
                "bead_id={BEAD_FZR07} case=fp_insert_buffer"
            );
        });
    }

    #[test]
    fn test_sharded_cache_fast_path_get_copy() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data.fill(0x77)).unwrap();

        let copy = cache.get_copy(p1);
        assert!(copy.is_some());
        let data = copy.unwrap();
        assert!(
            data.iter().all(|&b| b == 0x77),
            "bead_id={BEAD_FZR07} case=fp_get_copy"
        );
        assert_eq!(data.len(), 4096);
    }

    #[test]
    fn test_sharded_cache_fast_path_get_shared_reuses_snapshot_until_mutation() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data.fill(0x77)).unwrap();

        let first = cache.get_shared(p1).unwrap();
        let second = cache.get_shared(p1).unwrap();

        assert_eq!(
            first.as_bytes().as_ptr(),
            second.as_bytes().as_ptr(),
            "bead_id={BEAD_FZR07} case=fp_get_shared_reuses_snapshot"
        );

        cache.with_page_mut(p1, |data| data[0] = 0x11).unwrap();

        let refreshed = cache.get_shared(p1).unwrap();
        assert_eq!(
            refreshed.as_bytes()[0],
            0x11,
            "bead_id={BEAD_FZR07} case=fp_get_shared_refreshes_after_mutation"
        );
        assert_ne!(
            second.as_bytes().as_ptr(),
            refreshed.as_bytes().as_ptr(),
            "bead_id={BEAD_FZR07} case=fp_get_shared_invalidates_stale_snapshot"
        );
    }

    #[test]
    fn test_sharded_cache_flat_slots_get_shared_reuses_snapshot_until_mutation() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let p1 = PageNumber::ONE;

        cache.insert_fresh(p1, |data| data.fill(0x5A)).unwrap();

        let first = cache.get_shared(p1).unwrap();
        let second = cache.get_shared(p1).unwrap();

        assert_eq!(
            first.as_bytes().as_ptr(),
            second.as_bytes().as_ptr(),
            "bead_id={BEAD_EORMS} case=flat_get_shared_reuses_snapshot"
        );

        cache.with_page_mut(p1, |data| data[0] = 0x22).unwrap();

        let refreshed = cache.get_shared(p1).unwrap();
        assert_eq!(
            refreshed.as_bytes()[0],
            0x22,
            "bead_id={BEAD_EORMS} case=flat_get_shared_refreshes_after_mutation"
        );
        assert_ne!(
            second.as_bytes().as_ptr(),
            refreshed.as_bytes().as_ptr(),
            "bead_id={BEAD_EORMS} case=flat_get_shared_invalidates_stale_snapshot"
        );
    }

    #[test]
    fn test_sharded_cache_fast_path_read_page_copy() {
        run_async_test(|| async {
            let (cx, file) = setup();

            let test_data = vec![0x88_u8; 4096];
            file.write(&cx, &test_data, 0).await.unwrap();

            let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
            let p1 = PageNumber::ONE;

            let copy = cache.read_page_copy(&cx, &file, p1).await.unwrap();
            assert!(
                copy.iter().all(|&b| b == 0x88),
                "bead_id={BEAD_FZR07} case=fp_read_page_copy"
            );
        });
    }

    #[test]
    fn test_track_f_flat_slots_lock_free_read_correctness() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        const THREADS: usize = 8;
        const ITERATIONS_PER_THREAD: usize = 2_048;
        const HOT_PAGES: usize = 16;

        let slots = Arc::new(FlatPageSlots::new(FLAT_SLOTS_MIN_CAPACITY));
        for page_idx in 0..HOT_PAGES {
            let page_no = PageNumber::new(u32::try_from(page_idx + 1).expect("page idx fits"))
                .expect("hot page number");
            let pattern = page_pattern(page_no);
            let mut buf = PageBuf::new(PageSize::DEFAULT);
            buf.as_mut_slice().fill(pattern);
            let inserted = slots
                .try_insert(page_no, buf)
                .expect("hot page should stay in flat slots");
            assert!(inserted, "hot page should be newly inserted");
        }

        let start_barrier = Arc::new(Barrier::new(THREADS + 1));
        let started = Instant::now();
        let handles: Vec<_> = (0..THREADS)
            .map(|thread_idx| {
                let slots = Arc::clone(&slots);
                let start_barrier = Arc::clone(&start_barrier);
                thread::spawn(move || {
                    start_barrier.wait();
                    for iter in 0..ITERATIONS_PER_THREAD {
                        let hot_page_idx = (thread_idx + iter) % HOT_PAGES;
                        let hot_page = PageNumber::new(
                            u32::try_from(hot_page_idx + 1).expect("hot page idx fits"),
                        )
                        .expect("hot page");
                        let expected = page_pattern(hot_page);
                        let page = slots.get_copy(hot_page).expect("hot page must exist");
                        assert_eq!(
                            page[0],
                            expected,
                            "TRACK_F hot read returned wrong prefix byte for page {}",
                            hot_page.get()
                        );
                        assert_eq!(
                            page[PageSize::DEFAULT.as_usize() - 1],
                            expected,
                            "TRACK_F hot read returned wrong tail byte for page {}",
                            hot_page.get()
                        );

                        let cold_page = PageNumber::new(
                            10_000
                                + u32::try_from((thread_idx * HOT_PAGES) + hot_page_idx)
                                    .expect("cold page idx fits"),
                        )
                        .expect("cold page");
                        assert!(
                            slots.get_copy(cold_page).is_none(),
                            "cold page {} should miss the flat slots table",
                            cold_page.get()
                        );
                    }
                })
            })
            .collect();

        start_barrier.wait();
        for handle in handles {
            handle
                .join()
                .expect("flat-slot concurrent reader must not panic");
        }
        let elapsed = started.elapsed();

        let expected_hits = u64::try_from(THREADS * ITERATIONS_PER_THREAD).expect("hit count fits");
        assert_eq!(
            slots.hits.load(Ordering::Relaxed),
            expected_hits,
            "flat-slot concurrent hit count should match the hot-read workload"
        );
        assert_eq!(
            slots.len(),
            HOT_PAGES,
            "flat-slot table should keep every hot page resident"
        );

        emit_track_f_log(
            "test_track_f_flat_slots_lock_free_read_correctness",
            "verify",
            elapsed,
            HOT_PAGES,
            expected_hits,
            expected_hits,
            expected_hits,
            json!({
                "threads": THREADS,
                "iterations_per_thread": ITERATIONS_PER_THREAD,
                "resident_pages": slots.len(),
                "observed_misses": expected_hits
            }),
        );
    }

    #[test]
    fn test_track_f_page_cache_latency_microbenchmark_under_load() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        const HOT_PAGES: usize = 32;
        const BACKGROUND_THREADS: usize = 4;
        const BACKGROUND_READS_PER_THREAD: usize = 4_096;
        const SAMPLES: usize = 2_048;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        for page_idx in 0..HOT_PAGES {
            let page_no = PageNumber::new(u32::try_from(page_idx + 1).expect("page idx fits"))
                .expect("hot page");
            let pattern = page_pattern(page_no);
            cache
                .insert_fresh(page_no, |data| data.fill(pattern))
                .expect("hot page insert should succeed");
        }

        let before = cache.metrics_snapshot();
        let start_barrier = Arc::new(Barrier::new(BACKGROUND_THREADS + 1));
        let workers: Vec<_> = (0..BACKGROUND_THREADS)
            .map(|thread_idx| {
                let cache = Arc::clone(&cache);
                let start_barrier = Arc::clone(&start_barrier);
                thread::spawn(move || {
                    start_barrier.wait();
                    for iter in 0..BACKGROUND_READS_PER_THREAD {
                        let page_idx =
                            (thread_idx * BACKGROUND_READS_PER_THREAD + iter) % HOT_PAGES;
                        let page_no =
                            PageNumber::new(u32::try_from(page_idx + 1).expect("page idx fits"))
                                .expect("background hot page");
                        let page = cache
                            .get_copy(page_no)
                            .expect("background hot page should stay cached");
                        black_box(page[0]);
                    }
                })
            })
            .collect();

        start_barrier.wait();
        let started = Instant::now();
        let mut latencies = Vec::with_capacity(SAMPLES);
        for sample_idx in 0..SAMPLES {
            let page_no = PageNumber::new(
                u32::try_from((sample_idx % HOT_PAGES) + 1).expect("page idx fits"),
            )
            .expect("sample page");
            let read_started = Instant::now();
            let page = cache
                .get_copy(page_no)
                .expect("latency sample page should stay cached");
            latencies.push(elapsed_ns(read_started.elapsed()));
            black_box(page[0]);
        }
        for worker in workers {
            worker
                .join()
                .expect("background latency worker must not panic");
        }
        let elapsed = started.elapsed();

        let after = cache.metrics_snapshot();
        let hit_delta = after.hits.saturating_sub(before.hits);
        let miss_delta = after.misses.saturating_sub(before.misses);
        let p50 = percentile_u64(&latencies, 50);
        let p95 = percentile_u64(&latencies, 95);
        let p99 = percentile_u64(&latencies, 99);

        assert_eq!(
            latencies.len(),
            SAMPLES,
            "latency run should keep all samples"
        );
        assert!(
            p50 <= p95 && p95 <= p99,
            "latency percentiles must be monotonic: p50={p50} p95={p95} p99={p99}"
        );
        assert_eq!(
            miss_delta, 0,
            "hot-read latency microbenchmark should not miss the page cache"
        );
        assert!(
            hit_delta
                >= u64::try_from(SAMPLES + BACKGROUND_THREADS * BACKGROUND_READS_PER_THREAD)
                    .expect("read count fits"),
            "latency microbenchmark should record every hot read as a cache hit"
        );

        emit_track_f_log(
            "test_track_f_page_cache_latency_microbenchmark_under_load",
            "verify",
            elapsed,
            HOT_PAGES,
            hit_delta,
            hit_delta,
            miss_delta,
            json!({
                "samples": SAMPLES,
                "background_threads": BACKGROUND_THREADS,
                "background_reads_per_thread": BACKGROUND_READS_PER_THREAD,
                "p50_ns": p50,
                "p95_ns": p95,
                "p99_ns": p99
            }),
        );
    }

    #[test]
    fn test_track_f_page_cache_stress_concurrent_access() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        const THREADS: usize = 8;
        const SHARED_PAGES: usize = 6;
        const ITERATIONS_PER_THREAD: usize = 512;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        for page_idx in 0..SHARED_PAGES {
            let page_no = PageNumber::new(u32::try_from(page_idx + 1).expect("page idx fits"))
                .expect("shared page");
            cache
                .insert_fresh(page_no, |data| data.fill(0))
                .expect("shared page insert should succeed");
        }

        let before = cache.metrics_snapshot();
        let start_barrier = Arc::new(Barrier::new(THREADS + 1));
        let handles: Vec<_> = (0..THREADS)
            .map(|thread_idx| {
                let cache = Arc::clone(&cache);
                let start_barrier = Arc::clone(&start_barrier);
                thread::spawn(move || {
                    start_barrier.wait();
                    for iter in 0..ITERATIONS_PER_THREAD {
                        for page_idx in 0..SHARED_PAGES {
                            let page_no = PageNumber::new(
                                u32::try_from(page_idx + 1).expect("page idx fits"),
                            )
                            .expect("shared page");
                            cache
                                .with_page_mut(page_no, |data| {
                                    let next = lane_counter(data, thread_idx).saturating_add(1);
                                    set_lane_counter(data, thread_idx, next);
                                    data[256 + thread_idx] =
                                        u8::try_from((iter + page_idx) & 0xFF).expect("byte fits");
                                })
                                .expect("shared page must stay resident");

                            if page_idx % 2 == 0 {
                                let snapshot = cache
                                    .get_copy(page_no)
                                    .expect("shared page copy should succeed");
                                assert!(
                                    lane_counter(&snapshot, thread_idx) >= 1,
                                    "stress reader should observe at least one write on lane {thread_idx}"
                                );
                            }
                        }
                    }
                })
            })
            .collect();

        start_barrier.wait();
        let started = Instant::now();
        for handle in handles {
            handle
                .join()
                .expect("page-cache stress worker must not panic");
        }
        let elapsed = started.elapsed();

        for page_idx in 0..SHARED_PAGES {
            let page_no = PageNumber::new(u32::try_from(page_idx + 1).expect("page idx fits"))
                .expect("shared page");
            let page = cache
                .get_copy(page_no)
                .expect("shared page should remain cached after stress");
            for thread_idx in 0..THREADS {
                assert_eq!(
                    lane_counter(&page, thread_idx),
                    u32::try_from(ITERATIONS_PER_THREAD).expect("iteration count fits"),
                    "shared page {} lane {} lost writes under concurrent access",
                    page_no.get(),
                    thread_idx
                );
            }
        }

        let after = cache.metrics_snapshot();
        let hit_delta = after.hits.saturating_sub(before.hits);
        let miss_delta = after.misses.saturating_sub(before.misses);
        let mutation_ops =
            u64::try_from(THREADS * SHARED_PAGES * ITERATIONS_PER_THREAD).expect("ops fit");
        let read_ops = u64::try_from(THREADS * SHARED_PAGES.div_ceil(2) * ITERATIONS_PER_THREAD)
            .expect("ops fit");

        assert_eq!(
            miss_delta, 0,
            "stress workload should operate entirely on hot pages"
        );
        assert!(
            hit_delta >= mutation_ops.saturating_add(read_ops),
            "stress workload should account for every shared-page probe as a cache hit"
        );

        emit_track_f_log(
            "test_track_f_page_cache_stress_concurrent_access",
            "verify",
            elapsed,
            SHARED_PAGES,
            mutation_ops.saturating_add(read_ops),
            hit_delta,
            miss_delta,
            json!({
                "threads": THREADS,
                "iterations_per_thread": ITERATIONS_PER_THREAD,
                "shared_pages": SHARED_PAGES,
                "mutation_ops": mutation_ops,
                "read_ops": read_ops
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_basic_insert_get_on_100_pages() {
        let slots = FlatPageSlots::new(128);

        for raw_pgno in 1_u32..=100 {
            let page_no = PageNumber::new(raw_pgno).expect("page number");
            let inserted = slots
                .try_insert(page_no, track_q_page_buf(page_no))
                .expect("basic insert should stay in flat slots");
            assert!(inserted, "page {} should be newly inserted", page_no.get());
        }

        assert_eq!(slots.len(), 100, "all basic pages should remain resident");
        slots.reset_metrics();

        let started = Instant::now();
        let mut bucket_access_count = 0_u64;
        let mut chain_walk_count = 0_u64;
        for raw_pgno in 1_u32..=100 {
            let page_no = PageNumber::new(raw_pgno).expect("page number");
            assert!(
                slots.contains(page_no),
                "page {} should be present",
                page_no.get()
            );
            let copy = slots
                .get_copy(page_no)
                .expect("inserted page should round-trip through flat slots");
            assert_track_q_page(page_no, &copy);
            let distance = u64::try_from(track_q_probe_distance(&slots, page_no))
                .expect("probe distance fits u64");
            bucket_access_count = bucket_access_count.saturating_add(distance.saturating_add(1));
            chain_walk_count = chain_walk_count.saturating_add(distance);
        }
        let elapsed = started.elapsed();

        let hits = slots.hits.load(Ordering::Relaxed);
        let misses = slots.misses.load(Ordering::Relaxed);
        assert_eq!(hits, 100, "basic readback should record one hit per page");
        assert_eq!(misses, 0, "basic readback should not record misses");

        emit_track_q_log(
            "test_track_q_flat_hash_basic_insert_get_on_100_pages",
            "verify",
            elapsed,
            100,
            bucket_access_count,
            chain_walk_count,
            0,
            track_q_hit_rate(hits, misses),
            json!({
                "resident_pages": slots.len(),
                "admits": slots.admits.load(Ordering::Relaxed),
                "capacity": slots.mask + 1
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_reinsert_updates_existing_slot_in_place() {
        let slots = FlatPageSlots::new(64);
        let page_no = PageNumber::new(42).expect("page number");
        let original_slot = slots.hash_pgno(page_no.get());

        let inserted = slots
            .try_insert(page_no, track_q_page_buf(page_no))
            .expect("initial page insert should stay in flat slots");
        assert!(inserted, "initial page should be newly inserted");
        assert_eq!(
            slots.find_slot(page_no),
            Some(original_slot),
            "initial page should occupy its home bucket"
        );
        assert_eq!(
            slots.len(),
            1,
            "initial insert should add one resident page"
        );
        assert_eq!(
            slots.admits.load(Ordering::Relaxed),
            1,
            "initial insert should count as one flat-slot admission"
        );

        let mut replacement = track_q_page_buf(page_no);
        replacement.as_mut_slice()[4] = 0xA5;
        replacement.as_mut_slice()[PageSize::DEFAULT.as_usize() - 1] = 0x5A;

        let inserted = slots
            .try_insert(page_no, replacement)
            .expect("reinserted page should update the resident flat slot");
        assert!(
            !inserted,
            "reinserting the same page should report an in-place update"
        );
        assert_eq!(
            slots.find_slot(page_no),
            Some(original_slot),
            "same-page update must not move the flat-slot entry"
        );
        assert_eq!(
            slots.len(),
            1,
            "same-page update must not grow flat-slot occupancy"
        );
        assert_eq!(
            slots.admits.load(Ordering::Relaxed),
            1,
            "same-page update must not double-count flat-slot admissions"
        );

        let copy = slots
            .get_copy(page_no)
            .expect("updated page should remain readable");
        assert_eq!(
            &copy[..4],
            &page_no.get().to_le_bytes(),
            "updated page should retain the page-number header"
        );
        assert_eq!(copy[4], 0xA5, "updated page body byte should be visible");
        assert_eq!(
            copy[PageSize::DEFAULT.as_usize() - 1],
            0x5A,
            "updated page tail byte should be visible"
        );
    }

    #[test]
    fn test_track_q_flat_hash_forced_probe_collision_chain() {
        let slots = FlatPageSlots::new(64);
        let target_bucket = slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(&slots, target_bucket, 8);

        for (expected_distance, page_no) in colliders.iter().copied().enumerate() {
            let inserted = slots
                .try_insert(page_no, track_q_page_buf(page_no))
                .expect("forced-collision page should stay in flat slots");
            assert!(
                inserted,
                "collider {} should be newly inserted",
                page_no.get()
            );
            assert_eq!(
                track_q_probe_distance(&slots, page_no),
                expected_distance,
                "collider {} should occupy the next probe slot in the chain",
                page_no.get()
            );
        }

        slots.reset_metrics();
        let started = Instant::now();
        let mut bucket_access_count = 0_u64;
        let mut chain_walk_count = 0_u64;
        for page_no in colliders.iter().copied() {
            let copy = slots
                .get_copy(page_no)
                .expect("collider should be retrievable from probe chain");
            assert_track_q_page(page_no, &copy);
            let distance = u64::try_from(track_q_probe_distance(&slots, page_no))
                .expect("probe distance fits u64");
            bucket_access_count = bucket_access_count.saturating_add(distance.saturating_add(1));
            chain_walk_count = chain_walk_count.saturating_add(distance);
        }
        let elapsed = started.elapsed();

        let absent = track_q_collision_pages(&slots, target_bucket, colliders.len() + 1)
            .last()
            .copied()
            .expect("absent collider");
        assert!(
            slots.get_copy(absent).is_none(),
            "non-inserted collider should miss after walking the probe chain"
        );

        let hits = slots.hits.load(Ordering::Relaxed);
        assert_eq!(
            hits,
            u64::try_from(colliders.len()).expect("collider hit count fits u64"),
            "forced collision test should record one hit per inserted collider"
        );
        assert!(
            chain_walk_count > 0,
            "forced collision test should accumulate non-zero probe-chain walks"
        );

        emit_track_q_log(
            "test_track_q_flat_hash_forced_probe_collision_chain",
            "verify",
            elapsed,
            colliders.len(),
            bucket_access_count,
            chain_walk_count,
            0,
            1.0,
            json!({
                "target_bucket": target_bucket,
                "max_probe_distance": colliders.len() - 1,
                "resident_pages": slots.len()
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_capacity_growth_uses_overflow_shards_without_resize() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let target_bucket = cache.flat_slots.hash_pgno(PageNumber::ONE.get());
        let colliders =
            track_q_collision_pages(&cache.flat_slots, target_bucket, MAX_PROBE_LENGTH + 4);

        for page_no in colliders.iter().copied() {
            cache.insert_buffer(page_no, track_q_page_buf(page_no));
        }

        let overflow_pages = cache
            .shards
            .iter()
            .map(|shard| shard.lock().len())
            .sum::<usize>();
        assert_eq!(
            cache.flat_slots.len(),
            MAX_PROBE_LENGTH,
            "flat slots should saturate exactly at the probe-window limit for one bucket"
        );
        assert_eq!(
            overflow_pages,
            colliders.len() - MAX_PROBE_LENGTH,
            "pages beyond the probe window should spill into overflow shards"
        );
        assert_eq!(
            cache.len(),
            colliders.len(),
            "composite cache should retain every page even when flat slots saturate"
        );

        cache.reset_metrics();
        let started = Instant::now();
        let mut bucket_access_count = 0_u64;
        let mut chain_walk_count = 0_u64;
        for page_no in colliders.iter().copied() {
            let copy = cache
                .get_copy(page_no)
                .expect("all saturated pages should remain readable through the composite cache");
            assert_track_q_page(page_no, &copy);
            if cache.flat_slots.contains(page_no) {
                let distance = u64::try_from(track_q_probe_distance(&cache.flat_slots, page_no))
                    .expect("probe distance fits u64");
                bucket_access_count =
                    bucket_access_count.saturating_add(distance.saturating_add(1));
                chain_walk_count = chain_walk_count.saturating_add(distance);
            }
        }
        let elapsed = started.elapsed();

        let metrics = cache.metrics_snapshot();
        assert_eq!(
            metrics.cached_pages,
            colliders.len(),
            "metrics snapshot should include flat-slot and overflow pages"
        );
        assert!(
            metrics.hits >= u64::try_from(colliders.len()).expect("collider count fits u64"),
            "composite cache lookups should register hits for saturated pages"
        );

        emit_track_q_log(
            "test_track_q_flat_hash_capacity_growth_uses_overflow_shards_without_resize",
            "verify",
            elapsed,
            colliders.len(),
            bucket_access_count,
            chain_walk_count,
            0,
            track_q_hit_rate(metrics.hits, metrics.misses),
            json!({
                "target_bucket": target_bucket,
                "flat_slot_pages": cache.flat_slots.len(),
                "overflow_pages": overflow_pages,
                "probe_window_limit": MAX_PROBE_LENGTH
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_eviction_under_pool_pressure_stays_bounded() {
        const POOL_CAPACITY: usize = 4;
        const PAGE_COUNT: u32 = 12;

        let cache =
            ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, POOL_CAPACITY, 1);
        let started = monotonic_test_clock();
        let mut eviction_attempts = 0_u64;

        for raw_pgno in 1..=PAGE_COUNT {
            let page_no = PageNumber::new(raw_pgno).expect("page number");
            loop {
                let result = cache.insert_fresh(page_no, |data| {
                    let page = track_q_page_buf(page_no);
                    data.copy_from_slice(page.as_slice());
                });
                match result {
                    Ok(()) => break,
                    Err(FrankenError::OutOfMemory) => {
                        eviction_attempts = eviction_attempts.saturating_add(1);
                        assert!(
                            cache.evict_any(),
                            "bounded cache should have a resident victim before retrying page {}",
                            page_no.get()
                        );
                    }
                    Err(err) => {
                        assert!(
                            matches!(err, FrankenError::OutOfMemory),
                            "unexpected insert error for page {}: {err}",
                            page_no.get()
                        );
                    }
                }
            }

            assert!(
                cache.len() <= POOL_CAPACITY,
                "resident pages should stay within pool capacity after admitting page {}",
                page_no.get()
            );
            let copy = cache
                .get_copy(page_no)
                .expect("latest admitted page should survive pressure eviction");
            assert_track_q_page(page_no, &copy);
        }
        let elapsed = started.elapsed();

        let metrics = cache.metrics_snapshot();
        assert_eq!(
            metrics.pool_capacity, POOL_CAPACITY,
            "metrics should report the configured pressure-test pool capacity"
        );
        assert!(
            metrics.cached_pages <= POOL_CAPACITY,
            "metrics should never report more resident pages than the pool capacity"
        );
        assert!(
            metrics.evictions >= u64::from(PAGE_COUNT) - u64::try_from(POOL_CAPACITY).unwrap(),
            "pressure test should evict enough pages to admit the over-capacity workload"
        );

        emit_track_q_log(
            "test_track_q_flat_hash_eviction_under_pool_pressure_stays_bounded",
            "verify",
            elapsed,
            usize::try_from(PAGE_COUNT).expect("page count fits usize"),
            u64::from(PAGE_COUNT),
            0,
            metrics.evictions,
            track_q_hit_rate(metrics.hits, metrics.misses),
            json!({
                "pool_capacity": POOL_CAPACITY,
                "resident_pages": metrics.cached_pages,
                "eviction_attempts": eviction_attempts
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_capacity_rehash_preserves_pages() {
        const COLLIDERS: usize = 16;

        let small_capacity = round_flat_slot_capacity(FLAT_SLOTS_MIN_CAPACITY / 2);
        let large_capacity = round_flat_slot_capacity(FLAT_SLOTS_MIN_CAPACITY + 1);
        assert_eq!(
            small_capacity, FLAT_SLOTS_MIN_CAPACITY,
            "small profile should clamp to the minimum flat-slot capacity"
        );
        assert_eq!(
            large_capacity,
            FLAT_SLOTS_MIN_CAPACITY * 2,
            "large profile should round to the next flat-slot capacity"
        );

        let small_slots = FlatPageSlots::new(small_capacity);
        let large_slots = FlatPageSlots::new(large_capacity);
        let small_bucket = small_slots.hash_pgno(PageNumber::ONE.get());
        let mut colliders = Vec::with_capacity(COLLIDERS);
        let mut candidate = 1_u32;
        let mut first_large_bucket = None;
        let mut split_across_large_buckets = false;
        while colliders.len() < COLLIDERS || !split_across_large_buckets {
            let page_no = PageNumber::new(candidate).expect("rehash candidate page number");
            if small_slots.hash_pgno(candidate) == small_bucket {
                let large_bucket = large_slots.hash_pgno(candidate);
                if let Some(first) = first_large_bucket {
                    split_across_large_buckets |= large_bucket != first;
                } else {
                    first_large_bucket = Some(large_bucket);
                }
                if colliders.len() < COLLIDERS {
                    colliders.push(page_no);
                }
            }
            candidate = candidate
                .checked_add(1)
                .expect("rehash collision search should not exhaust page numbers");
        }
        assert!(
            split_across_large_buckets,
            "larger flat-slot mask should rehash the small-bucket collision set"
        );

        for page_no in colliders.iter().copied() {
            assert!(
                small_slots
                    .try_insert(page_no, track_q_page_buf(page_no))
                    .expect("small-capacity collider should fit in the probe window"),
                "small-capacity collider should be newly inserted"
            );
            assert!(
                large_slots
                    .try_insert(page_no, track_q_page_buf(page_no))
                    .expect("large-capacity collider should fit after rehashing"),
                "large-capacity collider should be newly inserted"
            );
        }

        small_slots.reset_metrics();
        large_slots.reset_metrics();
        let started = monotonic_test_clock();
        let mut small_chain_walk_count = 0_u64;
        let mut large_chain_walk_count = 0_u64;
        for page_no in colliders.iter().copied() {
            let small_copy = small_slots
                .get_copy(page_no)
                .expect("small-capacity collider should remain readable");
            assert_track_q_page(page_no, &small_copy);
            let large_copy = large_slots
                .get_copy(page_no)
                .expect("large-capacity collider should remain readable");
            assert_track_q_page(page_no, &large_copy);

            small_chain_walk_count = small_chain_walk_count.saturating_add(
                u64::try_from(track_q_probe_distance(&small_slots, page_no))
                    .expect("small probe distance fits u64"),
            );
            large_chain_walk_count = large_chain_walk_count.saturating_add(
                u64::try_from(track_q_probe_distance(&large_slots, page_no))
                    .expect("large probe distance fits u64"),
            );
        }
        let elapsed = started.elapsed();

        assert_eq!(
            small_slots.len(),
            colliders.len(),
            "small-capacity table should retain the whole collision set"
        );
        assert_eq!(
            large_slots.len(),
            colliders.len(),
            "large-capacity table should retain the whole rehashed collision set"
        );
        assert!(
            large_chain_walk_count < small_chain_walk_count,
            "larger capacity should rehash the collision set into shorter probe chains"
        );

        let hits = large_slots.hits.load(Ordering::Relaxed);
        emit_track_q_log(
            "test_track_q_flat_hash_capacity_rehash_preserves_pages",
            "verify",
            elapsed,
            colliders.len(),
            hits,
            large_chain_walk_count,
            1,
            track_q_hit_rate(hits, large_slots.misses.load(Ordering::Relaxed)),
            json!({
                "small_capacity": small_capacity,
                "large_capacity": large_capacity,
                "small_chain_walk_count": small_chain_walk_count,
                "large_chain_walk_count": large_chain_walk_count,
                "small_bucket": small_bucket,
                "resident_pages": large_slots.len()
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_fast_path_transitions_cold_reset_hidden_tiers() {
        let mut cache = ShardedPageCache::with_max_buffers_and_shards(PageSize::DEFAULT, 16, 1);
        let sharded_page = PageNumber::new(201).expect("sharded transition page");
        let fast_page = PageNumber::new(202).expect("fast transition page");
        let replacement_page = PageNumber::new(203).expect("replacement transition page");

        assert!(
            !cache.is_fast_path_enabled(),
            "Track Q transition test should start on the sharded flat-cache path"
        );
        cache.insert_buffer(sharded_page, track_q_page_buf(sharded_page));
        let sharded_copy = cache
            .get_copy(sharded_page)
            .expect("sharded page should be visible before enabling fast path");
        assert_track_q_page(sharded_page, &sharded_copy);
        assert!(
            cache.flat_slots.contains(sharded_page),
            "default sharded mode should admit the setup page into flat slots"
        );

        let started = monotonic_test_clock();
        cache.enable_fast_path();
        assert!(
            cache.is_fast_path_enabled(),
            "fast path should be enabled after transition"
        );
        assert!(
            cache.get_copy(sharded_page).is_none(),
            "enabling fast path should cold-reset hidden sharded pages"
        );
        assert_eq!(
            cache.len(),
            0,
            "fast-path enable should leave a cold resident set"
        );

        cache.insert_buffer(fast_page, track_q_page_buf(fast_page));
        let fast_copy = cache
            .get_copy(fast_page)
            .expect("fast-path page should be visible while fast path is enabled");
        assert_track_q_page(fast_page, &fast_copy);
        assert_eq!(
            cache
                .fast_array
                .as_ref()
                .expect("fast array should exist after enabling fast path")
                .lock()
                .len(),
            1,
            "fast path should hold exactly the fast setup page"
        );

        cache.disable_fast_path();
        assert!(
            !cache.is_fast_path_enabled(),
            "fast path should be disabled after transition"
        );
        assert!(
            cache.get_copy(fast_page).is_none(),
            "disabling fast path should cold-reset hidden fast-array pages"
        );
        assert_eq!(
            cache.len(),
            0,
            "fast-path disable should return to a cold sharded resident set"
        );

        cache.insert_buffer(replacement_page, track_q_page_buf(replacement_page));
        let replacement_copy = cache
            .get_copy(replacement_page)
            .expect("replacement sharded page should be visible after fast disable");
        assert_track_q_page(replacement_page, &replacement_copy);
        assert!(
            cache.flat_slots.contains(replacement_page),
            "replacement page should return to the flat-slot tier"
        );

        cache.enable_fast_path();
        assert!(
            cache.get_copy(replacement_page).is_none(),
            "re-enabling fast path should not resurrect replacement sharded pages"
        );
        cache.disable_fast_path();
        assert!(
            cache.get_copy(replacement_page).is_none(),
            "disabling again should keep the re-enabled fast path cold reset"
        );
        let elapsed = started.elapsed();

        let metrics = cache.metrics_snapshot();
        assert_eq!(
            metrics.cached_pages, 0,
            "final transition state should have no hidden resident pages"
        );

        emit_track_q_log(
            "test_track_q_flat_hash_fast_path_transitions_cold_reset_hidden_tiers",
            "verify",
            elapsed,
            3,
            metrics.hits,
            0,
            metrics.evictions,
            track_q_hit_rate(metrics.hits, metrics.misses),
            json!({
                "transitions": 4,
                "final_fast_path_enabled": cache.is_fast_path_enabled(),
                "final_resident_pages": metrics.cached_pages,
                "evictions": metrics.evictions
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_remove_and_reclaim_tombstone_slots() {
        let slots = FlatPageSlots::new(64);
        let target_bucket = slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(&slots, target_bucket, 4);

        for page_no in colliders.iter().copied().take(3) {
            slots
                .try_insert(page_no, track_q_page_buf(page_no))
                .expect("reclaim setup insert should stay in flat slots");
        }

        let removed = colliders[1];
        let removed_slot = slots
            .find_slot(removed)
            .expect("removed page should be present");
        assert!(slots.remove(removed), "middle collider should be removable");
        assert_eq!(
            slots.len(),
            2,
            "remove should decrement occupied slot count"
        );
        assert!(
            slots.get_copy(removed).is_none(),
            "removed collider should no longer be visible"
        );

        let tail_copy = slots
            .get_copy(colliders[2])
            .expect("later collider must stay visible across the tombstone");
        assert_track_q_page(colliders[2], &tail_copy);

        let replacement = colliders[3];
        let inserted = slots
            .try_insert(replacement, track_q_page_buf(replacement))
            .expect("replacement collider should reuse the tombstone slot");
        assert!(inserted, "replacement collider should be newly inserted");
        assert_eq!(
            slots.find_slot(replacement).expect("replacement slot"),
            removed_slot,
            "replacement collider should reclaim the tombstoned slot"
        );

        slots.reset_metrics();
        let started = Instant::now();
        for page_no in [colliders[0], colliders[2], replacement] {
            let copy = slots
                .get_copy(page_no)
                .expect("resident collider should read after tombstone reuse");
            assert_track_q_page(page_no, &copy);
        }
        let elapsed = started.elapsed();

        let distances = [colliders[0], colliders[2], replacement]
            .into_iter()
            .map(|page_no| {
                u64::try_from(track_q_probe_distance(&slots, page_no)).expect("probe distance")
            })
            .collect::<Vec<_>>();
        let chain_walk_count = distances.iter().copied().sum::<u64>();
        let bucket_access_count = chain_walk_count
            .saturating_add(u64::try_from(distances.len()).expect("distance count fits u64"));
        let hits = slots.hits.load(Ordering::Relaxed);

        emit_track_q_log(
            "test_track_q_flat_hash_remove_and_reclaim_tombstone_slots",
            "verify",
            elapsed,
            slots.len(),
            bucket_access_count,
            chain_walk_count,
            0,
            track_q_hit_rate(hits, slots.misses.load(Ordering::Relaxed)),
            json!({
                "target_bucket": target_bucket,
                "removed_page": removed.get(),
                "replacement_page": replacement.get(),
                "reclaimed_slot": removed_slot
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_clear_reclaims_tombstones_after_full_drain() {
        let slots = FlatPageSlots::new(64);
        let target_bucket = slots.hash_pgno(PageNumber::ONE.get());
        let colliders = track_q_collision_pages(&slots, target_bucket, 6);

        for page_no in colliders.iter().copied().take(4) {
            slots
                .try_insert(page_no, track_q_page_buf(page_no))
                .expect("tombstone-clear setup insert should stay in flat slots");
        }

        for page_no in colliders.iter().copied().take(4) {
            assert!(
                slots.remove(page_no),
                "setup page {} should be removable",
                page_no.get()
            );
        }

        assert_eq!(
            slots.len(),
            0,
            "all resident pages should be drained before clear"
        );
        assert!(
            slots.has_tombstones.load(Ordering::Acquire),
            "drained colliders should leave a tombstone cleanup hint before clear"
        );

        let removed = slots.clear();
        assert_eq!(
            removed, 0,
            "clearing a fully drained table should not report extra page evictions"
        );
        assert!(
            !slots.has_tombstones.load(Ordering::Acquire),
            "clear should consume the tombstone cleanup hint when no eviction races it"
        );
        assert!(
            slots
                .iter_initialized_slots()
                .all(|slot| slot.pgno.load(Ordering::Acquire) == SLOT_EMPTY),
            "clear should restore every flat slot to the empty sentinel"
        );

        let replacement = colliders[4];
        assert!(
            slots
                .try_insert(replacement, track_q_page_buf(replacement))
                .expect("replacement insert after clear should stay in flat slots"),
            "replacement page should be newly inserted after clear"
        );
        assert_eq!(
            track_q_probe_distance(&slots, replacement),
            0,
            "replacement should start a fresh probe chain after tombstone cleanup"
        );
    }

    #[test]
    fn test_track_q_flat_hash_latency_hot_probe_sub_15ns() {
        const ITERATIONS: u32 = 1_000_000;

        let slots = FlatPageSlots::new(64);
        let hot_page = PageNumber::ONE;
        let inserted = slots
            .try_insert(hot_page, track_q_page_buf(hot_page))
            .expect("hot latency page should stay in flat slots");
        assert!(inserted, "hot latency page should be newly inserted");
        assert_eq!(
            track_q_probe_distance(&slots, hot_page),
            0,
            "hot latency page should be a direct bucket hit"
        );

        let clock_start = monotonic_test_clock();
        let mut hits = 0_u64;
        for _ in 0..ITERATIONS {
            if slots.contains(hot_page) {
                hits = hits.saturating_add(1);
            }
        }
        let elapsed = clock_start.elapsed();
        let avg_ns = (elapsed.as_secs_f64() * 1_000_000_000.0) / f64::from(ITERATIONS);

        assert_eq!(
            hits,
            u64::from(ITERATIONS),
            "hot latency probe should hit on every iteration"
        );
        if !cfg!(debug_assertions) {
            assert!(
                avg_ns <= 15.0,
                "release/perf hot-probe average should stay under 15ns, got {avg_ns:.2}ns"
            );
        }

        emit_track_q_log(
            "test_track_q_flat_hash_latency_hot_probe_sub_15ns",
            "verify",
            elapsed,
            1,
            hits,
            0,
            0,
            1.0,
            json!({
                "iterations": ITERATIONS,
                "average_ns_per_probe": avg_ns,
                "debug_assertions": cfg!(debug_assertions)
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_concurrent_reads_eight_threads() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        const THREADS: usize = 8;
        const ITERATIONS_PER_THREAD: usize = 1_024;
        const HOT_COLLIDERS: usize = 8;

        let slots = Arc::new(FlatPageSlots::new(64));
        let target_bucket = slots.hash_pgno(PageNumber::ONE.get());
        let hot_pages = track_q_collision_pages(&slots, target_bucket, HOT_COLLIDERS);
        for page_no in hot_pages.iter().copied() {
            let inserted = slots
                .try_insert(page_no, track_q_page_buf(page_no))
                .expect("concurrent-read collider should stay in flat slots");
            assert!(inserted, "hot collider should be newly inserted");
        }
        slots.reset_metrics();

        let start_barrier = Arc::new(Barrier::new(THREADS + 1));
        let handles: Vec<_> = (0..THREADS)
            .map(|thread_idx| {
                let slots = Arc::clone(&slots);
                let start_barrier = Arc::clone(&start_barrier);
                let hot_pages = hot_pages.clone();
                thread::spawn(move || {
                    start_barrier.wait();
                    for iter in 0..ITERATIONS_PER_THREAD {
                        let page_no = hot_pages[(thread_idx + iter) % hot_pages.len()];
                        let copy = slots
                            .get_copy(page_no)
                            .expect("concurrent hot collider should remain readable");
                        assert_track_q_page(page_no, &copy);
                    }
                })
            })
            .collect();

        let started = Instant::now();
        start_barrier.wait();
        for handle in handles {
            handle
                .join()
                .expect("track q concurrent reader should not panic");
        }
        let elapsed = started.elapsed();

        let expected_hits =
            u64::try_from(THREADS * ITERATIONS_PER_THREAD).expect("expected hit count fits u64");
        assert_eq!(
            slots.hits.load(Ordering::Relaxed),
            expected_hits,
            "every concurrent hot read should register as a flat-slot hit"
        );

        let mut bucket_access_count = 0_u64;
        let mut chain_walk_count = 0_u64;
        for thread_idx in 0..THREADS {
            for iter in 0..ITERATIONS_PER_THREAD {
                let page_no = hot_pages[(thread_idx + iter) % hot_pages.len()];
                let distance = u64::try_from(track_q_probe_distance(&slots, page_no))
                    .expect("probe distance fits u64");
                bucket_access_count =
                    bucket_access_count.saturating_add(distance.saturating_add(1));
                chain_walk_count = chain_walk_count.saturating_add(distance);
            }
        }

        emit_track_q_log(
            "test_track_q_flat_hash_concurrent_reads_eight_threads",
            "verify",
            elapsed,
            hot_pages.len(),
            bucket_access_count,
            chain_walk_count,
            0,
            1.0,
            json!({
                "threads": THREADS,
                "iterations_per_thread": ITERATIONS_PER_THREAD,
                "target_bucket": target_bucket,
                "resident_pages": slots.len()
            }),
        );
    }

    #[test]
    fn test_track_q_flat_hash_concurrent_reader_writer_slot_consistency() {
        use std::sync::{Arc, Barrier};
        use std::thread;

        const READERS: usize = 4;
        const READS_PER_READER: usize = 512;
        const WRITE_GENERATIONS: u8 = 64;

        fn versioned_page_buf(page_no: PageNumber, generation: u8) -> PageBuf {
            let mut buf = track_q_page_buf(page_no);
            let data = buf.as_mut_slice();
            data[4] = generation;
            data[5] = generation ^ 0xFF;
            data[6] = generation.wrapping_add(17);
            buf
        }

        fn assert_versioned_page(page_no: PageNumber, data: &[u8]) {
            assert_track_q_page(page_no, data);
            let generation = data[4];
            assert_eq!(
                data[5],
                generation ^ 0xFF,
                "reader saw a torn version complement for page {}",
                page_no.get()
            );
            assert_eq!(
                data[6],
                generation.wrapping_add(17),
                "reader saw a torn version offset for page {}",
                page_no.get()
            );
        }

        let slots = Arc::new(FlatPageSlots::new(64));
        let page_no = PageNumber::new(117).expect("page number");
        assert!(
            slots
                .try_insert(page_no, versioned_page_buf(page_no, 0))
                .expect("initial versioned page should stay in flat slots"),
            "initial versioned page should be newly inserted"
        );
        slots.reset_metrics();

        let start_barrier = Arc::new(Barrier::new(READERS + 2));
        let reader_handles = (0..READERS)
            .map(|_| {
                let slots = Arc::clone(&slots);
                let start_barrier = Arc::clone(&start_barrier);
                thread::spawn(move || {
                    start_barrier.wait();
                    for _ in 0..READS_PER_READER {
                        let copy = slots
                            .get_copy(page_no)
                            .expect("concurrent reader should find the hot slot");
                        assert_versioned_page(page_no, &copy);
                    }
                })
            })
            .collect::<Vec<_>>();

        let writer_slots = Arc::clone(&slots);
        let writer_barrier = Arc::clone(&start_barrier);
        let writer_handle = thread::spawn(move || {
            writer_barrier.wait();
            for generation in 1..=WRITE_GENERATIONS {
                let inserted = writer_slots
                    .try_insert(page_no, versioned_page_buf(page_no, generation))
                    .expect("same-page writer update should stay in the resident flat slot");
                assert!(
                    !inserted,
                    "same-page writer update should replace the slot in place"
                );
            }
        });

        let started = monotonic_test_clock();
        start_barrier.wait();
        writer_handle
            .join()
            .expect("track q flat-slot writer should not panic");
        for handle in reader_handles {
            handle
                .join()
                .expect("track q flat-slot reader should not panic");
        }
        let elapsed = started.elapsed();

        let final_copy = slots
            .get_copy(page_no)
            .expect("hot slot should remain readable after writer completes");
        assert_versioned_page(page_no, &final_copy);
        assert_eq!(
            final_copy[4], WRITE_GENERATIONS,
            "final slot copy should contain the last writer generation"
        );
        assert_eq!(
            slots.len(),
            1,
            "reader/writer churn should keep a single resident slot"
        );
        assert_eq!(
            slots.admits.load(Ordering::Relaxed),
            0,
            "same-page updates after metric reset should not count as new admissions"
        );

        let expected_reader_hits =
            u64::try_from(READERS * READS_PER_READER).expect("reader hit count fits u64");
        let hits = slots.hits.load(Ordering::Relaxed);
        assert!(
            hits >= expected_reader_hits,
            "reader/writer test should record at least one hit per reader copy"
        );

        emit_track_q_log(
            "test_track_q_flat_hash_concurrent_reader_writer_slot_consistency",
            "verify",
            elapsed,
            1,
            hits,
            u64::try_from(track_q_probe_distance(&slots, page_no)).expect("probe distance fits"),
            0,
            track_q_hit_rate(hits, slots.misses.load(Ordering::Relaxed)),
            json!({
                "readers": READERS,
                "reads_per_reader": READS_PER_READER,
                "write_generations": WRITE_GENERATIONS,
                "resident_pages": slots.len()
            }),
        );
    }

    #[test]
    #[ignore = "benchmark evidence only"]
    fn test_fast_path_vs_sharded_latency_comparison() {
        // This is a hot lookup gate. Setup, allocation growth, and initial cache
        // warming are deliberately outside the timed region so the comparison
        // represents the single-connection lookup fast path rather than growth.
        // Pair and alternate the order to cancel directional scheduler drift.
        const WORKING_SET_PAGES: u32 = 256;
        const WARMUP_LOOKUPS: u32 = 50_000;
        const TIMED_LOOKUPS: u32 = 100_000;
        const SAMPLE_COUNT: usize = 11;

        let _ =
            measure_warmed_latency_lookup(true, WORKING_SET_PAGES, WARMUP_LOOKUPS, TIMED_LOOKUPS);
        let _ =
            measure_warmed_latency_lookup(false, WORKING_SET_PAGES, WARMUP_LOOKUPS, TIMED_LOOKUPS);

        let mut evidence = Vec::with_capacity(SAMPLE_COUNT);
        let mut speedups = Vec::with_capacity(SAMPLE_COUNT);
        for sample in 0..SAMPLE_COUNT {
            let (fast_elapsed, sharded_elapsed, order) = if sample % 2 == 0 {
                (
                    measure_warmed_latency_lookup(
                        true,
                        WORKING_SET_PAGES,
                        WARMUP_LOOKUPS,
                        TIMED_LOOKUPS,
                    ),
                    measure_warmed_latency_lookup(
                        false,
                        WORKING_SET_PAGES,
                        WARMUP_LOOKUPS,
                        TIMED_LOOKUPS,
                    ),
                    "fast_first",
                )
            } else {
                let sharded_elapsed = measure_warmed_latency_lookup(
                    false,
                    WORKING_SET_PAGES,
                    WARMUP_LOOKUPS,
                    TIMED_LOOKUPS,
                );
                let fast_elapsed = measure_warmed_latency_lookup(
                    true,
                    WORKING_SET_PAGES,
                    WARMUP_LOOKUPS,
                    TIMED_LOOKUPS,
                );
                (fast_elapsed, sharded_elapsed, "sharded_first")
            };
            let speedup =
                sharded_elapsed.as_secs_f64() / fast_elapsed.as_secs_f64().max(f64::MIN_POSITIVE);
            evidence.push((sample, order, fast_elapsed, sharded_elapsed, speedup));
            speedups.push(speedup);
        }
        let median_speedup = median_ratio(&mut speedups);

        for (sample, order, fast_elapsed, sharded_elapsed, speedup) in &evidence {
            eprintln!(
                "bead_id={BEAD_FZR07} sample={sample} order={order} \
                 fast_path={fast_elapsed:?} sharded={sharded_elapsed:?} speedup={speedup:.2}x"
            );
        }
        eprintln!(
            "bead_id={BEAD_FZR07} median_speedup={median_speedup:.2}x samples={SAMPLE_COUNT} \
             working_set_pages={WORKING_SET_PAGES} warmup_lookups={WARMUP_LOOKUPS} \
             timed_lookups={TIMED_LOOKUPS} replay={FAST_PATH_LATENCY_REPLAY}"
        );

        // Fast path should be faster (at least 1.2x for single-thread).
        assert!(
            median_speedup >= 1.2,
            "bead_id={BEAD_FZR07} case=latency_comparison \
             fast path median should be at least 1.2x faster, got {median_speedup:.2}x; \
             evidence={evidence:?}; replay={FAST_PATH_LATENCY_REPLAY}"
        );
    }

    // -- Pure-logic snapshot/metric type tests --

    #[test]
    fn lightweight_snapshot_total_accesses() {
        let snap = PageCacheLightweightSnapshot {
            hits: 75,
            misses: 25,
            ..PageCacheLightweightSnapshot::default()
        };
        assert_eq!(snap.total_accesses(), 100);
    }

    #[test]
    fn lightweight_snapshot_hit_rate_zero_accesses() {
        let snap = PageCacheLightweightSnapshot::default();
        assert!((snap.hit_rate_percent() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn lightweight_snapshot_hit_rate_percent() {
        let snap = PageCacheLightweightSnapshot {
            hits: 80,
            misses: 20,
            ..PageCacheLightweightSnapshot::default()
        };
        assert!((snap.hit_rate_percent() - 80.0).abs() < 0.01);
    }

    /// Drive residency past a bound and prove the peak records the excursion
    /// after the cache has already shrunk back below it.
    ///
    /// This is the acceptance evidence for the high-water counters, and it is
    /// deliberately run in single-connection mode with NO intermediate
    /// snapshot: nothing samples residency between the climb and the fall, so
    /// the recorded peak can only have come from the per-admission hook. A
    /// counter that is merely sampled at a convenient moment would report
    /// whatever the caller happened to look at, which is not evidence.
    #[test]
    fn peak_records_an_excursion_that_instantaneous_gauges_miss() {
        let page_size = PageSize::new(512).unwrap();
        let mut cache = ShardedPageCache::with_max_buffers(page_size, 64);
        cache.enable_fast_path();
        // Entering fast-path mode degrades exactness because the history before
        // it was only sampled; a reset starts a window here, and from here every
        // admission is observed under the admission lock.
        cache.reset_peak_residency();
        assert!(
            cache.peak_snapshot().exact,
            "a reset window in single-connection mode must be exact"
        );

        // Climb to 40 resident pages. Nothing observes residency in this loop
        // except the admission path itself.
        for pgno in 1..=40_u32 {
            let page = PageNumber::new(pgno).unwrap();
            cache.insert_buffer_with_post_install(page, cache.pool.acquire().unwrap(), || {});
        }

        // Fall back to a handful of pages.
        for pgno in 6..=40_u32 {
            cache.evict(PageNumber::new(pgno).unwrap());
        }
        let resident_now = cache.len();
        assert!(
            resident_now <= 5,
            "precondition: residency must have fallen, got {resident_now}"
        );

        // The instantaneous gauge now reports the low value...
        let live = cache.metrics_lightweight_snapshot();
        assert!(
            live.cached_pages <= 5,
            "instantaneous gauge should show the low residency, got {live:?}"
        );
        // ...while the peak reports the excursion that gauge can never show.
        let peak = cache.peak_snapshot();
        assert_eq!(
            peak.peak_cached_pages, 40,
            "the peak must be the true maximum reached, got {peak:?}"
        );
        assert!(
            peak.exact,
            "single-connection mode after a reset must be exact, got {peak:?}"
        );

        // And it answers the question a bounded-operation certifier asks.
        assert_eq!(
            peak.proves_ceiling_never_approached(64),
            Some(true),
            "40 pages stayed within a 64-page ceiling"
        );
        assert_eq!(
            peak.proves_ceiling_never_approached(8),
            Some(false),
            "40 pages breached an 8-page ceiling and the peak must say so"
        );
        assert_eq!(peak.peak_resident_bytes(), 40 * 512);
    }

    /// In sharded mode the peak is only a sampled lower bound, and the type
    /// refuses to answer the ceiling question rather than answering it wrongly.
    #[test]
    fn sampled_peak_refuses_to_certify_a_ceiling() {
        let page_size = PageSize::new(512).unwrap();
        let cache = ShardedPageCache::with_max_buffers(page_size, 64);
        // No fast path: residency is only observed when a full snapshot walks
        // the shards, so a spike between samples is invisible.
        for pgno in 1..=40_u32 {
            let page = PageNumber::new(pgno).unwrap();
            cache.insert_buffer_with_post_install(page, cache.pool.acquire().unwrap(), || {});
        }
        let peak = cache.peak_snapshot();
        assert!(
            !peak.exact,
            "a multi-connection cache must not claim an exact peak, got {peak:?}"
        );
        assert_eq!(
            peak.proves_ceiling_never_approached(64),
            None,
            "a sampled lower bound cannot certify a ceiling, and must not pretend to"
        );
        assert_eq!(
            peak.proves_ceiling_never_approached(1),
            None,
            "not even an obviously breached ceiling may be answered from a sample"
        );
    }

    /// A reset establishes a new measurement window so a bounded operation's
    /// peak describes that operation and not the process history.
    #[test]
    fn peak_reset_starts_a_new_measurement_window() {
        let page_size = PageSize::new(512).unwrap();
        let cache = ShardedPageCache::with_max_buffers(page_size, 64);

        for pgno in 1..=32_u32 {
            let page = PageNumber::new(pgno).unwrap();
            cache.insert_buffer_with_post_install(page, cache.pool.acquire().unwrap(), || {});
        }
        assert!(cache.peak_snapshot().peak_cached_pages >= 32);

        for pgno in 1..=32_u32 {
            cache.evict(PageNumber::new(pgno).unwrap());
        }
        cache.reset_peak_residency();
        let after_reset = cache.peak_snapshot();
        assert!(
            after_reset.peak_cached_pages <= 1,
            "a reset window must not inherit the previous peak, got {after_reset:?}"
        );

        // A small excursion inside the new window is recorded on its own terms.
        for pgno in 1..=3_u32 {
            let page = PageNumber::new(pgno).unwrap();
            cache.insert_buffer_with_post_install(page, cache.pool.acquire().unwrap(), || {});
        }
        let windowed = cache.peak_snapshot();
        assert!(
            (3..32).contains(&windowed.peak_cached_pages),
            "the new window must report its own peak, got {windowed:?}"
        );
    }

    #[test]
    fn metrics_snapshot_total_accesses() {
        let snap = PageCacheMetricsSnapshot {
            hits: 50,
            misses: 50,
            ..PageCacheMetricsSnapshot::default()
        };
        assert_eq!(snap.total_accesses(), 100);
    }

    #[test]
    fn metrics_snapshot_hit_rate_zero() {
        let snap = PageCacheMetricsSnapshot::default();
        assert!((snap.hit_rate_percent() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn metrics_snapshot_hit_rate_100() {
        let snap = PageCacheMetricsSnapshot {
            hits: 100,
            misses: 0,
            ..PageCacheMetricsSnapshot::default()
        };
        assert!((snap.hit_rate_percent() - 100.0).abs() < 0.01);
    }

    #[test]
    fn metrics_snapshot_efficiency_snapshot_preserves_fields() {
        let snap = PageCacheMetricsSnapshot {
            hits: 42,
            misses: 8,
            admits: 20,
            evictions: 10,
            cached_pages: 15,
            pool_capacity: 100,
            cache_page_budget: 100,
            dirty_ratio_pct: 30,
            t1_size: 5,
            t2_size: 10,
            b1_size: 3,
            b2_size: 2,
            p_target: 50,
            mvcc_multi_version_pages: 1,
        };
        let eff = snap.efficiency_snapshot();
        assert_eq!(eff.hits, 42);
        assert_eq!(eff.misses, 8);
        assert_eq!(eff.admits, 20);
        assert_eq!(eff.evictions, 10);
        assert_eq!(eff.cached_pages, 15);
        assert_eq!(eff.pool_capacity, 100);
        assert_eq!(eff.dirty_ratio_pct, 30);
        assert_eq!(eff.t1_size, 5);
        assert_eq!(eff.t2_size, 10);
        assert_eq!(eff.mvcc_multi_version_pages, 1);
    }

    #[test]
    fn queue_kind_as_str_covers_all_variants() {
        assert_eq!(PageCacheQueueKind::T1.as_str(), "t1");
        assert_eq!(PageCacheQueueKind::T2.as_str(), "t2");
        assert_eq!(PageCacheQueueKind::B1.as_str(), "b1");
        assert_eq!(PageCacheQueueKind::B2.as_str(), "b2");
    }

    #[test]
    fn eviction_policy_default_is_arbitrary() {
        assert_eq!(
            PageCacheEvictionPolicy::default(),
            PageCacheEvictionPolicy::Arbitrary
        );
    }

    #[test]
    fn resolve_page_buffer_max_explicit_overrides_default() {
        let explicit = resolve_page_buffer_max(Some(42));
        assert_eq!(explicit, 42);
    }

    #[test]
    fn resolve_page_buffer_max_none_uses_default() {
        let default_val = resolve_page_buffer_max(None);
        assert!(default_val > 0);
    }

    #[test]
    fn lightweight_snapshot_total_accesses_and_hit_rate() {
        let snap = PageCacheLightweightSnapshot {
            hits: 80,
            misses: 20,
            admits: 0,
            evictions: 0,
            cached_pages: 0,
            pool_capacity: 0,
            cache_page_budget: 0,
        };
        assert_eq!(snap.total_accesses(), 100);
        let rate = snap.hit_rate_percent();
        assert!((rate - 80.0).abs() < f64::EPSILON);
        let empty = PageCacheLightweightSnapshot::default();
        assert_eq!(empty.total_accesses(), 0);
        assert!((empty.hit_rate_percent() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn metrics_snapshot_default_and_computed_methods() {
        let def = PageCacheMetricsSnapshot::default();
        assert_eq!(def.hits, 0);
        assert_eq!(def.total_accesses(), 0);
        assert!((def.hit_rate_percent() - 0.0).abs() < f64::EPSILON);
        let snap = PageCacheMetricsSnapshot {
            hits: 90,
            misses: 10,
            admits: 5,
            evictions: 3,
            cached_pages: 50,
            pool_capacity: 100,
            cache_page_budget: 100,
            dirty_ratio_pct: 25,
            t1_size: 30,
            t2_size: 20,
            b1_size: 5,
            b2_size: 3,
            p_target: 40,
            mvcc_multi_version_pages: 2,
        };
        assert_eq!(snap.total_accesses(), 100);
        let eff = snap.efficiency_snapshot();
        assert_eq!(eff.hits, 90);
        assert_eq!(eff.pool_capacity, 100);
    }

    #[test]
    fn page_cache_page_snapshot_debug_clone_copy_eq() {
        let snap = PageCachePageSnapshot {
            page_no: PageNumber::new(7).unwrap(),
            version_txn_id: Some(42),
            queue: Some(PageCacheQueueKind::T2),
            dirty: true,
            ref_count: 3,
            access_count: 99,
        };
        let copied = snap;
        assert_eq!(copied, snap);
        let other = PageCachePageSnapshot {
            dirty: false,
            ..snap
        };
        assert_ne!(snap, other);
        let dbg = format!("{snap:?}");
        assert!(dbg.contains("PageCachePageSnapshot"));
    }

    #[test]
    fn page_cache_eviction_policy_default_is_arbitrary() {
        let def = PageCacheEvictionPolicy::default();
        assert_eq!(def, PageCacheEvictionPolicy::Arbitrary);
        let dbg = format!("{def:?}");
        assert!(dbg.contains("Arbitrary"));
        let copied = def;
        assert_eq!(copied, def);
    }

    // ---------------------------------------------------------------
    // bd-pm1zd Track F verification tests
    // ---------------------------------------------------------------

    #[test]
    fn test_flat_page_array_basic() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 8);
        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(2).unwrap();
        let p3 = PageNumber::new(3).unwrap();

        let mut b1 = pool.acquire().unwrap();
        b1.as_mut_slice()[0] = 0x11;
        arr.insert(p1, b1);

        let mut b2 = pool.acquire().unwrap();
        b2.as_mut_slice()[0] = 0x22;
        arr.insert(p2, b2);

        let mut b3 = pool.acquire().unwrap();
        b3.as_mut_slice()[0] = 0x33;
        arr.insert(p3, b3);

        assert_eq!(arr.get(p1).map(|s| s[0]), Some(0x11));
        assert_eq!(arr.get(p2).map(|s| s[0]), Some(0x22));
        assert_eq!(arr.get(p3).map(|s| s[0]), Some(0x33));

        arr.remove(p2);
        assert!(arr.get(p2).is_none());
        assert_eq!(arr.get(p1).map(|s| s[0]), Some(0x11));
        assert_eq!(arr.get(p3).map(|s| s[0]), Some(0x33));
    }

    #[test]
    fn test_flat_page_array_bounds() {
        let mut arr = FastPageArray::new();
        let pool = PageBufPool::new(PageSize::DEFAULT, 4);

        let within = PageNumber::new(32).unwrap();
        let mut bw = pool.acquire().unwrap();
        bw.as_mut_slice()[0] = 0xAA;
        arr.insert(within, bw);
        assert_eq!(arr.get(within).map(|s| s[0]), Some(0xAA));

        let beyond = PageNumber::new(33).unwrap();
        let mut bb = pool.acquire().unwrap();
        bb.as_mut_slice()[0] = 0xBB;
        arr.insert(beyond, bb);
        assert!(
            arr.get(beyond).is_some(),
            "FastPageArray should grow to accommodate pages beyond initial capacity"
        );
        assert_eq!(arr.get(beyond).map(|s| s[0]), Some(0xBB));
    }

    #[test]
    fn test_single_connection_fast_path_bypasses_shards() {
        let cache = ShardedPageCache::new_single_connection(PageSize::DEFAULT);
        assert!(cache.is_fast_path_enabled());

        let p1 = PageNumber::ONE;
        let p2 = PageNumber::new(100).unwrap();
        cache.insert_fresh(p1, |data| data[0] = 0x11).unwrap();
        cache.insert_fresh(p2, |data| data[0] = 0x22).unwrap();

        cache.with_page(p1, |data| assert_eq!(data[0], 0x11));
        cache.with_page(p2, |data| assert_eq!(data[0], 0x22));

        assert_eq!(cache.len(), 2, "fast array must retain both pages");
        assert_eq!(
            cache.flat_slots.len(),
            0,
            "single-connection fast path must bypass flat slots"
        );
        let total_in_shards: usize = cache.shards.iter().map(|shard| shard.lock().len()).sum();
        assert_eq!(
            total_in_shards, 0,
            "single-connection fast path should not populate overflow shards"
        );
    }

    #[test]
    fn test_concurrent_page_reads_8_threads() {
        use std::sync::Arc;
        use std::thread;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let page_count = 64_u32;
        for i in 1..=page_count {
            let pn = PageNumber::new(i).unwrap();
            cache
                .insert_fresh(pn, |data| {
                    data[0] = (i & 0xFF) as u8;
                    data[1] = ((i >> 8) & 0xFF) as u8;
                })
                .unwrap();
        }

        let handles: Vec<_> = (0..8)
            .map(|_| {
                let c = Arc::clone(&cache);
                thread::spawn(move || {
                    for round in 0..100 {
                        for i in 1..=page_count {
                            let pn = PageNumber::new(i).unwrap();
                            c.with_page(pn, |data| {
                                assert_eq!(
                                    data[0],
                                    (i & 0xFF) as u8,
                                    "round={round} page={i} byte mismatch"
                                );
                            });
                        }
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().expect("reader thread panicked");
        }

        let m = cache.metrics_snapshot();
        assert!(
            m.hits >= 8 * 100 * u64::from(page_count),
            "expected at least {} hits, got {}",
            8 * 100 * u64::from(page_count),
            m.hits
        );
    }

    #[test]
    fn test_page_eviction_correctness() {
        let cache = ShardedPageCache::with_max_buffers(PageSize::DEFAULT, 128);

        let p1 = PageNumber::new(1).unwrap();
        let p2 = PageNumber::new(2).unwrap();
        let p3 = PageNumber::new(3).unwrap();

        cache.insert_fresh(p1, |data| data.fill(0x11)).unwrap();
        cache.insert_fresh(p2, |data| data.fill(0x22)).unwrap();
        cache.insert_fresh(p3, |data| data.fill(0x33)).unwrap();

        assert!(cache.evict(p2));
        assert!(!cache.contains(p2));
        assert!(cache.contains(p1));
        assert!(cache.contains(p3));

        cache.insert_fresh(p2, |data| data.fill(0xDD)).unwrap();

        cache.with_page(p2, |data| {
            assert!(
                data.iter().all(|&b| b == 0xDD),
                "re-loaded page should have new data, not stale evicted data"
            );
        });

        cache.with_page(p1, |data| {
            assert!(
                data.iter().all(|&b| b == 0x11),
                "untouched page should still have original data"
            );
        });
        cache.with_page(p3, |data| {
            assert!(
                data.iter().all(|&b| b == 0x33),
                "untouched page should still have original data"
            );
        });
    }

    #[test]
    fn test_flat_slots_lock_free_miss() {
        let cache = ShardedPageCache::new(PageSize::DEFAULT);
        let absent = PageNumber::new(999).unwrap();

        assert!(!cache.contains(absent));
        assert!(cache.get(absent).is_none());
        assert!(cache.with_page(absent, |_| ()).is_none());
        assert!(cache.get_shared(absent).is_none());

        let m = cache.metrics_snapshot();
        assert!(m.misses >= 1, "cache miss on absent page should be tracked");
    }

    #[test]
    fn test_flat_slots_concurrent_insert_and_read() {
        use std::sync::Arc;
        use std::thread;

        let cache = Arc::new(ShardedPageCache::new(PageSize::DEFAULT));
        let barrier = Arc::new(std::sync::Barrier::new(4));

        let mut writer_handles: Vec<thread::JoinHandle<()>> = Vec::new();
        let mut reader_handles: Vec<thread::JoinHandle<u64>> = Vec::new();

        for tid in 0..2_u32 {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&barrier);
            writer_handles.push(thread::spawn(move || {
                b.wait();
                for i in 0..500 {
                    let pn = PageNumber::new(tid * 10000 + i + 1).unwrap();
                    c.insert_fresh(pn, |data| data[0] = (tid & 0xFF) as u8)
                        .unwrap();
                }
            }));
        }

        for tid in 0..2_u32 {
            let c = Arc::clone(&cache);
            let b = Arc::clone(&barrier);
            reader_handles.push(thread::spawn(move || {
                b.wait();
                let mut found = 0_u64;
                for _ in 0..5 {
                    for i in 0..500 {
                        let pn = PageNumber::new(tid * 10000 + i + 1).unwrap();
                        if c.with_page(pn, |_| ()).is_some() {
                            found += 1;
                        }
                    }
                }
                found
            }));
        }

        for h in writer_handles {
            h.join().expect("writer thread panicked");
        }
        for h in reader_handles {
            h.join().expect("reader thread panicked");
        }

        assert!(cache.len() >= 1000);
    }
}
