//! BEGIN CONCURRENT transaction protocol (§12.10).
//!
//! Implements MVCC concurrent-writer mode where multiple transactions can
//! write simultaneously to different pages.  Page-level conflict detection
//! uses first-committer-wins: if two CONCURRENT transactions modify the same
//! page, the second committer receives `SQLITE_BUSY_SNAPSHOT`.
//!
//! # Protocol
//!
//! 1. `BEGIN CONCURRENT` establishes a read snapshot without acquiring the
//!    global write mutex.
//! 2. Reads resolve through MVCC: `resolve(page, snapshot)` returns the
//!    newest committed version with `commit_seq <= snapshot.high`.
//! 3. Writes acquire per-page locks (not a global mutex).
//! 4. At commit time, the write set is validated against the commit index:
//!    any page modified by a concurrent transaction since the snapshot was taken
//!    triggers `BusySnapshot`.
//! 5. Savepoints within concurrent transactions work normally; `ROLLBACK TO`
//!    reverts write-set state but preserves page locks and the snapshot.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque, hash_map};
use std::hash::{BuildHasher, Hash};
use std::sync::Arc;

use fsqlite_types::{
    CommitSeq, PageData, PageNumber, PageNumberBuildHasher, PageSize, Snapshot, TxnEpoch, TxnId,
    TxnToken, WitnessKey,
};

/// HashMap keyed by [`PageNumber`] with identity hashing.
///
/// Per §M5.2: PageNumber keys are already well-distributed u32 values; using
/// std `RandomState` (SipHash13) on PageNumber lookups costs ~70 cycles per
/// probe and shows up at 3-5% of wall time in UPDATE/DELETE hot paths.
/// `PageNumberBuildHasher` reduces this to a single mov+finish.
type PageMap<V> = HashMap<PageNumber, V, PageNumberBuildHasher>;
type PageSet = HashSet<PageNumber, PageNumberBuildHasher>;
use parking_lot::{Mutex, MutexGuard};

use crate::core_types::{CommitIndex, InProcessPageLockTable, TransactionMode, TransactionState};
use crate::lifecycle::MvccError;
use crate::observability::{
    ConflictHeatContext, ConflictHeatEdge, ConflictHeatObservation, ConflictOverlapDirection,
    conflict_heat_telemetry_enabled, emit_fcw_base_drift, emit_ssi_abort,
    record_conflict_heat_observation,
};
use crate::physical_merge::diff_leaf_table_changed_rowids_no_overflow;
use crate::rcu::{ActiveTxnSnapshotEntry, QsbrHandle, RcuActiveTxnSnapshotTable};
use crate::ssi_validation::{
    ActiveTxnView, CommittedReaderInfo, CommittedWriterInfo, DiscoveredEdge, SsiAbortReason,
    discover_incoming_edges, discover_outgoing_edges, evaluate_t3_dro, witness_key_page,
};

/// Maximum number of concurrent writers that can be active simultaneously.
///
/// This is a soft limit enforced at `begin_concurrent` time to prevent
/// unbounded resource consumption.
pub const MAX_CONCURRENT_WRITERS: usize = 128;

// ---------------------------------------------------------------------------
// Registry commit-lock metrics (bd-db300.5.6.1 step 1 instrumentation)
// ---------------------------------------------------------------------------
//
// The first 1-32 writer scaling receipt
// (tests/artifacts/perf/highwriter-baseline-20260728T0510Z-superserver/)
// showed F p95 per-txn latency inflating 10x from 16 to 32 writers at
// near-flat throughput — convoying at a serialization point. The audited
// suspect is the shared `concurrent_registry` mutex held across
// validate → physical write → publish on the COMMIT path. These counters
// quantify exactly that: how long committers WAIT to acquire the registry
// guard, and how long they HOLD it. Additive only; same idiom as
// `commit_combiner`'s metrics.

static REGISTRY_COMMIT_LOCK_HOLDS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_WAIT_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_WAIT_NS_MAX: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_HOLD_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_HOLD_NS_MAX: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

// bd-i0tn6 GATE instrumentation: decompose the single guard HOLD into its three
// sub-phases so the ledger can attribute the convoy to validate/reserve vs the
// physical WAL/pager write vs publish. Only the happy concurrent-write commit
// path (plan present -> txn.commit Ok -> finalize) records a decomposition;
// error and non-concurrent exits still record the total HOLD above but leave
// these at zero. The `io` fraction of the hold is the portion S3 (move physical
// write outside the lock) can recover -- measuring it is the prerequisite for
// admitting that change. This is telemetry ONLY: the guard still spans
// validate -> write -> publish exactly as before (TOCTOU coverage unchanged).
static REGISTRY_COMMIT_LOCK_DECOMPOSED_HOLDS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_VALIDATE_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_IO_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_IO_NS_MAX: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_COMMIT_LOCK_PUBLISH_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
// bd-i0tn6: validators that found a pending publication they must observe
// released the guard and waited for it; these count those waits and their time.
static REGISTRY_PUBLICATION_WAITS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_PUBLICATION_WAIT_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
// bd-i0tn6: a commit whose physical write ran unlocked re-acquires the guard
// to publish; these count those re-acquisitions and their wait.
static REGISTRY_PUBLISH_REACQUIRES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static REGISTRY_PUBLISH_REACQUIRE_WAIT_NS_TOTAL: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn registry_metric_update_max(metric: &std::sync::atomic::AtomicU64, val: u64) {
    use std::sync::atomic::Ordering;
    let mut prev = metric.load(Ordering::Relaxed);
    while val > prev {
        match metric.compare_exchange_weak(prev, val, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => prev = actual,
        }
    }
}

/// Snapshot of commit-path registry lock contention counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct RegistryCommitLockMetrics {
    /// Number of commit-path registry guard acquisitions recorded.
    pub holds_total: u64,
    /// Total nanoseconds committers spent WAITING to acquire the guard.
    pub wait_ns_total: u64,
    /// Worst single wait.
    pub wait_ns_max: u64,
    /// Total nanoseconds the guard was HELD across validate/write/publish.
    pub hold_ns_total: u64,
    /// Worst single hold.
    pub hold_ns_max: u64,
    /// Number of holds that recorded a validate/io/publish decomposition.
    ///
    /// Error and non-concurrent exits count toward `holds_total` and
    /// `hold_ns_total`, but not this subset. Decomposition means must therefore
    /// use `decomposed_holds` as their denominator.
    pub decomposed_holds: u64,
    /// Total time spent in the under-lock validate/reserve phase.
    pub validate_ns_total: u64,
    /// Total time spent in the under-lock physical write phase.
    ///
    /// This covers `txn.commit` (WAL append plus pager write) and is the portion
    /// that the bd-i0tn6 S3 candidate would move outside the guard.
    pub io_ns_total: u64,
    /// Worst single under-lock physical-write phase.
    pub io_ns_max: u64,
    /// Total time spent in the under-lock publish phase.
    pub publish_ns_total: u64,
    /// Validations that waited for a pending publication (bd-i0tn6).
    pub publication_waits_total: u64,
    /// Total nanoseconds those validations waited, guard released.
    pub publication_wait_ns_total: u64,
    /// Publication re-acquisitions after an unlocked physical write
    /// (bd-i0tn6). These are also counted in `holds_total`; for such commits
    /// the decomposition's `io` is the unlocked write, `validate` the first
    /// hold and `publish` this second hold.
    pub publish_reacquires_total: u64,
    /// Total nanoseconds waited for those re-acquisitions (also included in
    /// `wait_ns_total`).
    pub publish_reacquire_wait_ns_total: u64,
}

/// Read the commit-path registry lock counters.
#[must_use]
pub fn registry_commit_lock_metrics() -> RegistryCommitLockMetrics {
    use std::sync::atomic::Ordering;
    RegistryCommitLockMetrics {
        holds_total: REGISTRY_COMMIT_LOCK_HOLDS.load(Ordering::Relaxed),
        wait_ns_total: REGISTRY_COMMIT_LOCK_WAIT_NS_TOTAL.load(Ordering::Relaxed),
        wait_ns_max: REGISTRY_COMMIT_LOCK_WAIT_NS_MAX.load(Ordering::Relaxed),
        hold_ns_total: REGISTRY_COMMIT_LOCK_HOLD_NS_TOTAL.load(Ordering::Relaxed),
        hold_ns_max: REGISTRY_COMMIT_LOCK_HOLD_NS_MAX.load(Ordering::Relaxed),
        decomposed_holds: REGISTRY_COMMIT_LOCK_DECOMPOSED_HOLDS.load(Ordering::Relaxed),
        validate_ns_total: REGISTRY_COMMIT_LOCK_VALIDATE_NS_TOTAL.load(Ordering::Relaxed),
        io_ns_total: REGISTRY_COMMIT_LOCK_IO_NS_TOTAL.load(Ordering::Relaxed),
        io_ns_max: REGISTRY_COMMIT_LOCK_IO_NS_MAX.load(Ordering::Relaxed),
        publish_ns_total: REGISTRY_COMMIT_LOCK_PUBLISH_NS_TOTAL.load(Ordering::Relaxed),
        publication_waits_total: REGISTRY_PUBLICATION_WAITS.load(Ordering::Relaxed),
        publication_wait_ns_total: REGISTRY_PUBLICATION_WAIT_NS_TOTAL.load(Ordering::Relaxed),
        publish_reacquires_total: REGISTRY_PUBLISH_REACQUIRES.load(Ordering::Relaxed),
        publish_reacquire_wait_ns_total: REGISTRY_PUBLISH_REACQUIRE_WAIT_NS_TOTAL
            .load(Ordering::Relaxed),
    }
}

/// Reset the commit-path registry lock counters (bench/test harnesses).
pub fn reset_registry_commit_lock_metrics() {
    use std::sync::atomic::Ordering;
    REGISTRY_COMMIT_LOCK_HOLDS.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_WAIT_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_WAIT_NS_MAX.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_HOLD_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_HOLD_NS_MAX.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_DECOMPOSED_HOLDS.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_VALIDATE_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_IO_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_IO_NS_MAX.store(0, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_PUBLISH_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_PUBLICATION_WAITS.store(0, Ordering::Relaxed);
    REGISTRY_PUBLICATION_WAIT_NS_TOTAL.store(0, Ordering::Relaxed);
    REGISTRY_PUBLISH_REACQUIRES.store(0, Ordering::Relaxed);
    REGISTRY_PUBLISH_REACQUIRE_WAIT_NS_TOTAL.store(0, Ordering::Relaxed);
}

/// Record one publication re-acquisition of the registry guard after an
/// unlocked physical write (bd-i0tn6), and how long it waited.
pub fn record_registry_publish_reacquire_wait(wait_ns: u64) {
    use std::sync::atomic::Ordering;
    REGISTRY_PUBLISH_REACQUIRES.fetch_add(1, Ordering::Relaxed);
    if wait_ns != 0 {
        REGISTRY_PUBLISH_REACQUIRE_WAIT_NS_TOTAL.fetch_add(wait_ns, Ordering::Relaxed);
    }
}

/// Record one validation that released the registry guard to wait for a
/// pending publication (bd-i0tn6), and how long it waited.
pub fn record_registry_publication_wait(wait_ns: u64) {
    use std::sync::atomic::Ordering;
    REGISTRY_PUBLICATION_WAITS.fetch_add(1, Ordering::Relaxed);
    if wait_ns != 0 {
        REGISTRY_PUBLICATION_WAIT_NS_TOTAL.fetch_add(wait_ns, Ordering::Relaxed);
    }
}

/// Record one commit-path registry guard acquisition: how long the committer
/// waited for the lock, then (on drop) how long it held it.
pub fn record_registry_commit_lock_wait(wait_ns: u64) {
    use std::sync::atomic::Ordering;
    REGISTRY_COMMIT_LOCK_HOLDS.fetch_add(1, Ordering::Relaxed);
    if wait_ns != 0 {
        REGISTRY_COMMIT_LOCK_WAIT_NS_TOTAL.fetch_add(wait_ns, Ordering::Relaxed);
        registry_metric_update_max(&REGISTRY_COMMIT_LOCK_WAIT_NS_MAX, wait_ns);
    }
}

/// Record the hold duration of one commit-path registry guard.
pub fn record_registry_commit_lock_hold(hold_ns: u64) {
    use std::sync::atomic::Ordering;
    REGISTRY_COMMIT_LOCK_HOLD_NS_TOTAL.fetch_add(hold_ns, Ordering::Relaxed);
    registry_metric_update_max(&REGISTRY_COMMIT_LOCK_HOLD_NS_MAX, hold_ns);
}

/// Record the validate/write/publish decomposition of one commit guard hold.
///
/// This is called in addition to [`record_registry_commit_lock_hold`] only for
/// concurrent-write commits that reach both phase boundaries. The aggregate
/// hold counters therefore remain authoritative for all paths, while these
/// sub-totals describe the steady-state successful physical-commit path. A
/// later publication failure remains part of the measured publish phase.
pub fn record_registry_commit_lock_hold_decomposed(validate_ns: u64, io_ns: u64, publish_ns: u64) {
    use std::sync::atomic::Ordering;
    REGISTRY_COMMIT_LOCK_DECOMPOSED_HOLDS.fetch_add(1, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_VALIDATE_NS_TOTAL.fetch_add(validate_ns, Ordering::Relaxed);
    REGISTRY_COMMIT_LOCK_IO_NS_TOTAL.fetch_add(io_ns, Ordering::Relaxed);
    registry_metric_update_max(&REGISTRY_COMMIT_LOCK_IO_NS_MAX, io_ns);
    REGISTRY_COMMIT_LOCK_PUBLISH_NS_TOTAL.fetch_add(publish_ns, Ordering::Relaxed);
}

#[inline]
fn same_txn_identity(left: TxnToken, right: TxnToken) -> bool {
    left.id.get() == right.id.get() && left.epoch.get() == right.epoch.get()
}

#[inline]
#[cfg(test)]
fn witness_is_page(witness: &WitnessKey, page: PageNumber) -> bool {
    match witness {
        WitnessKey::Page(candidate) => candidate.get().cmp(&page.get()).is_eq(),
        WitnessKey::Cell { .. }
        | WitnessKey::ByteRange { .. }
        | WitnessKey::KeyRange { .. }
        | WitnessKey::Custom { .. } => false,
    }
}

/// Stable shared handle for one active concurrent transaction.
pub type SharedConcurrentHandle = Arc<Mutex<ConcurrentHandle>>;

/// bd-i0tn6: owned receipt for a session marked publication-pending by
/// [`ConcurrentRegistry::mark_publication_pending`].
///
/// Dropping it clears the mark unless the session has already published or
/// aborted (`mark_committed` / `mark_aborted` clear it themselves), so a
/// commit whose physical write fails, is retried after `Busy`, or whose future
/// is dropped returns to an ordinary active transaction: exactly the state it
/// had before the mark existed. The drop takes only the session handle's own
/// lock, never the registry mutex, so it is safe on every path, including
/// while the caller holds the registry guard (registry before handle is the
/// lock order everywhere). The token is compared, so the lease can never
/// clear a mark another transaction set on the same handle.
///
/// A drop also ends the commit attempt, so the rows it named
/// ([`ConcurrentHandle::name_changed_leaves`]) are forgotten with the mark: the
/// transaction may go on and change others. A commit that publishes ends its
/// lease with [`Self::withdraw_to_publish`].
#[must_use = "dropping the lease clears the publication-pending mark"]
pub struct PublicationPendingLease {
    handle: SharedConcurrentHandle,
    txn_token: TxnToken,
    publishes: bool,
}

impl PublicationPendingLease {
    /// Clear the mark because the session publishes next, under the registry
    /// guard the caller holds. The rows its commit named stay: the finalizer
    /// records them.
    pub fn withdraw_to_publish(mut self) {
        self.publishes = true;
    }
}

impl std::fmt::Debug for PublicationPendingLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PublicationPendingLease")
            .field("txn_token", &self.txn_token)
            .finish_non_exhaustive()
    }
}

impl Drop for PublicationPendingLease {
    fn drop(&mut self) {
        let cleared = {
            let mut handle = self.handle.lock();
            let owned =
                handle.publication_pending && same_txn_identity(handle.txn_token(), self.txn_token);
            if owned {
                handle.publication_pending = false;
                if !self.publishes {
                    handle.forget_changed_leaves();
                }
            }
            owned
        };
        if cleared {
            advance_publication_epoch();
        }
    }
}

/// bd-i0tn6: a count of publication-pending marks withdrawn (published,
/// aborted, or lease dropped), with a condvar, so a validator waiting for a
/// peer's pending publication sleeps until one is withdrawn instead of
/// polling the registry. A leaf lock: nothing else is acquired while it is
/// held. Waiters capture the epoch before they test the registry, so a
/// withdrawal after that test is never missed; spurious wakeups (another
/// database, an unrelated session) only cost a re-check.
///
/// bd-w4pr1.7: the condvar is notified only while a waiter is registered.
/// std's condvar makes a FUTEX_WAKE system call on every notify, waiter or
/// not, and every concurrent commit withdraws one mark, so a commit nobody
/// waits for (every commit at one writer) paid that call for nothing. A
/// waiter registers under the mutex before it sleeps (the wait releases the
/// mutex atomically) and unregisters after it wakes or times out, and the
/// epoch moves under the same mutex, so a withdrawal either sees the waiter
/// registered and notifies it, or comes before the waiter locked and is seen
/// by the wait's predicate. No wakeup is lost.
struct PublicationEpochCell {
    state: std::sync::Mutex<PublicationEpochState>,
    changed: std::sync::Condvar,
}

struct PublicationEpochState {
    epoch: u64,
    /// Threads inside [`PublicationEpochCell::wait_for_change`].
    waiters: u32,
}

impl PublicationEpochCell {
    const fn new() -> Self {
        Self {
            state: std::sync::Mutex::new(PublicationEpochState {
                epoch: 0,
                waiters: 0,
            }),
            changed: std::sync::Condvar::new(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PublicationEpochState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Move the epoch; wake the waiters if there are any. Returns whether it
    /// notified.
    fn advance(&self) -> bool {
        let waiters = {
            let mut state = self.lock();
            state.epoch = state.epoch.wrapping_add(1);
            state.waiters
        };
        let notify = waiters != 0;
        if notify {
            self.changed.notify_all();
        }
        notify
    }

    fn current(&self) -> u64 {
        self.lock().epoch
    }

    fn wait_for_change(&self, observed: u64, timeout: std::time::Duration) -> bool {
        let mut state = self.lock();
        state.waiters = state.waiters.saturating_add(1);
        let (mut state, _timed_out) = self
            .changed
            .wait_timeout_while(state, timeout, |state| state.epoch == observed)
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.waiters = state.waiters.saturating_sub(1);
        state.epoch != observed
    }

    #[cfg(test)]
    fn waiters(&self) -> u32 {
        self.lock().waiters
    }
}

/// Process-wide: one validator may wait for a peer of any database.
static PUBLICATION_EPOCH: PublicationEpochCell = PublicationEpochCell::new();

fn advance_publication_epoch() {
    PUBLICATION_EPOCH.advance();
}

/// bd-i0tn6: the current publication epoch; capture it before testing
/// [`ConcurrentRegistry::pending_publication_blocks`] and pass it to
/// [`wait_for_publication_epoch_change`].
#[must_use]
pub fn publication_epoch() -> u64 {
    PUBLICATION_EPOCH.current()
}

/// bd-i0tn6: block the calling thread until some publication-pending mark is
/// withdrawn after `observed` was captured, or `timeout` elapses. Returns
/// whether the epoch moved. Callers hold no other lock.
#[must_use]
pub fn wait_for_publication_epoch_change(observed: u64, timeout: std::time::Duration) -> bool {
    PUBLICATION_EPOCH.wait_for_change(observed, timeout)
}

/// Result of first-committer-wins validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FcwResult {
    /// No conflicts: the write set is clean relative to the snapshot.
    Clean,
    /// One or more pages were modified by a concurrent transaction after
    /// the snapshot was established.
    Conflict {
        /// Pages that conflict (modified by another committer since snapshot).
        conflicting_pages: Vec<PageNumber>,
        /// The authoritative commit sequence that caused the conflict.
        conflicting_commit_seq: CommitSeq,
    },
    /// SSI abort due to anomalous access patterns.
    Abort {
        reason: crate::ssi_validation::SsiAbortReason,
    },
}

/// A table leaf that a commit changed, with the rows it changed there or with
/// what shows them (GH#548, bd-w4pr1.38.66).
///
/// See [`ConcurrentHandle::name_changed_leaves`].
#[derive(Debug, Clone)]
pub struct ChangedLeaf {
    page: PageNumber,
    rows: ChangedRows,
}

#[derive(Debug, Clone)]
enum ChangedRows {
    /// The changed cells of the b-tree at `btree_root`.
    Known {
        btree_root: PageNumber,
        tags: Vec<u64>,
    },
    /// The leaf as the transaction found it and as it leaves it, not compared
    /// yet.
    InImages {
        base: PageData,
        staged: Vec<u8>,
        page_size: PageSize,
        reserved_per_page: u8,
    },
}

#[cfg(test)]
thread_local! {
    /// Test-local count of leaves compared for the rows a commit changed.
    static LEAF_COMPARISONS: Cell<usize> = const { Cell::new(0) };
}

impl ChangedLeaf {
    /// The leaf `page` of the b-tree at `btree_root` with the rows that differ
    /// between `base`, its image in the transaction's snapshot, and `staged`,
    /// its image now. `None` where no rows can be named: the images are equal
    /// or no table leaves, or a changed row has an overflow chain.
    #[must_use]
    pub fn compared(
        page: PageNumber,
        btree_root: PageNumber,
        base: &[u8],
        staged: &[u8],
        page_size: PageSize,
        reserved_per_page: u8,
    ) -> Option<Self> {
        #[cfg(test)]
        LEAF_COMPARISONS.with(|comparisons| comparisons.set(comparisons.get() + 1));
        let rowids =
            diff_leaf_table_changed_rowids_no_overflow(base, staged, page_size, reserved_per_page)
                .ok()
                .flatten()
                .filter(|rowids| !rowids.is_empty())?;
        let tags = rowids
            .into_iter()
            .map(|rowid| u64::from_ne_bytes(rowid.to_ne_bytes()))
            .collect();
        Some(Self {
            page,
            rows: ChangedRows::Known { btree_root, tags },
        })
    }

    /// The leaf `page` with both of its images, for a commit that may never
    /// be asked for the rows: [`Self::compared`] runs when it is.
    #[must_use]
    pub const fn to_compare(
        page: PageNumber,
        base: PageData,
        staged: Vec<u8>,
        page_size: PageSize,
        reserved_per_page: u8,
    ) -> Self {
        Self {
            page,
            rows: ChangedRows::InImages {
                base,
                staged,
                page_size,
                reserved_per_page,
            },
        }
    }

    /// Whether the leaf still has to be compared.
    const fn is_in_images(&self) -> bool {
        matches!(self.rows, ChangedRows::InImages { .. })
    }
}

/// Lightweight handle representing one active concurrent session.
///
/// A `ConcurrentHandle` tracks the write set, page locks, snapshot, and SSI
/// state for a single `BEGIN CONCURRENT` transaction.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug)]
pub struct ConcurrentHandle {
    /// Read snapshot established at `BEGIN CONCURRENT` time.
    snapshot: Snapshot,
    /// Isolation policy snapped at `BEGIN CONCURRENT` time (GH#390).
    ///
    /// `true` selects full Page-SSI validation at commit; `false`
    /// (`PRAGMA fsqlite.serializable = OFF` on the owning connection when
    /// the transaction began) selects first-committer-wins only. The value
    /// is fixed for the life of the transaction so a mid-transaction PRAGMA
    /// change cannot retroactively alter validation.
    serializable: bool,
    /// Per-page transactional state for staged writes, frees, synthetic
    /// conflict tracking, and held page locks.
    page_states: PageMap<PageTxnState>,
    /// bd-emim5 (b) step 1: pages this transaction allocated from the end of
    /// the file, above every page its snapshot can see. Until COMMIT they are
    /// private: the engine writes them without the in-process page lock, and
    /// they stay out of `page_states`, so out of FCW, `write_set_pages`, held
    /// locks, write witnesses and savepoint snapshots. COMMIT tracks and locks
    /// every page the pager writes, these included.
    private_eof_pages: PageSet,
    /// Transaction state (Active / Committed / Aborted).
    state: TransactionState,
    /// Pages read by this transaction (for SSI rw-antidependency detection).
    read_set: PageSet,
    /// Pages that carried an explicit page-level read witness (e.g. a B-tree
    /// range or full-table scan via `record_read_witness(WitnessKey::Page)`),
    /// as distinct from implicit physical page fetches (`record_read`).
    explicit_page_reads: PageSet,
    /// Leaf pages that carried at least one fine-grained `WitnessKey::Cell`
    /// read witness, allowing an implicit `WitnessKey::Page` fetch on that
    /// same leaf to refine to exact cell witnesses when no range scan occurred.
    cell_read_leaves: PageSet,
    /// Leaves this transaction read to place or remove its own entries, each
    /// with the root of its b-tree (see [`Self::record_covered_leaf_read`]).
    covered_leaves: PageMap<CoveredLeaf>,
    /// Granular read witnesses bucketed by page for O(1) page-level lookup.
    /// Uses SmallVec to avoid allocations for the common case of 1-4 witnesses per page.
    read_index: PageMap<smallvec::SmallVec<[WitnessKey; 4]>>,
    /// Witnesses that are not bound to a specific page (global or custom).
    global_read_witnesses: Vec<WitnessKey>,
    /// Granular write witnesses bucketed by page.
    write_index: PageMap<smallvec::SmallVec<[WitnessKey; 4]>>,
    /// Global write witnesses.
    global_write_witnesses: Vec<WitnessKey>,
    /// bd-w4pr1.38.66: the table leaves changed by the commit attempt in
    /// progress, by page; empty when there is none. A leaf whose rows are
    /// known stands in the write witnesses with them in place of its page.
    ///
    /// `write_index` keeps the page all the same. A commit refused with BUSY
    /// leaves the transaction open, and its next statement can change other
    /// rows of the leaf without a word to this handle, since the engine
    /// rewrites a staged page in place. The rows of one attempt therefore end
    /// with it.
    changed_leaves: Vec<ChangedLeaf>,
    /// Transaction token for SSI tracking and physical page-lock ownership.
    /// Its id is independent of the registry's local session key.
    txn_token: TxnToken,
    /// Whether this transaction has an incoming rw-antidependency edge (SSI).
    has_in_rw: Cell<bool>,
    /// Whether this transaction has an outgoing rw-antidependency edge (SSI).
    has_out_rw: Cell<bool>,
    /// Whether this transaction was marked for abort by another committer.
    marked_for_abort: Cell<bool>,
    /// bd-5310l/bd-aoj0g: incrementally maintained frozen copy of the
    /// conflict-tracking page states, shared into [`ConcurrentSavepoint`]s by
    /// `Arc` clone. Statement savepoints previously rebuilt the whole
    /// snapshot map per statement — O(pages staged this txn) each — which
    /// made bulk DML in one transaction O(n^2). With this cache a savepoint
    /// costs O(pages dirtied since the previous savepoint), amortized via
    /// `Arc::make_mut` once outstanding savepoints are dropped.
    savepoint_snapshot_cache: Option<Arc<PageMap<SavepointPageState>>>,
    /// Pages whose `page_states` entry changed since the cache was built.
    /// Only maintained while a cache exists (a full rebuild ignores it).
    savepoint_snapshot_dirty: PageSet,
    /// bd-i0tn6: this transaction passed commit validation and its physical
    /// commit may run without the registry guard, so it is neither active
    /// (its SSI decision is final) nor published (no `CommitIndex` /
    /// committed-history entry yet). Later validators must not decide against
    /// it until it publishes or aborts: see
    /// [`ConcurrentRegistry::pending_publication_blocks`]. Cleared by
    /// `mark_committed` / `mark_aborted` and on reuse.
    publication_pending: bool,
    /// bd-i0tn6: the witness-derived part of this handle's SSI view, built on
    /// the first validation that needs it after a change and shared, by `Arc`,
    /// with every later one until the next change. Every mutation that can
    /// alter it drops it: a page-state transition or savepoint rollback
    /// through [`ConcurrentHandle::invalidate_view_parts`], a read or write
    /// witness or reuse through
    /// [`ConcurrentHandle::invalidate_witness_summaries`].
    view_parts_cache: Option<Arc<HandleViewParts>>,
    /// bd-umf4y: the summaries of this handle's read and write witnesses,
    /// built on first use after a witness changed and shared with the view
    /// parts, the prepared commit, the publication check and the
    /// committed-history records. Every witness mutation (a read or write
    /// witness, reuse) drops it through
    /// [`ConcurrentHandle::invalidate_witness_summaries`].
    witness_summaries_cache: Option<WitnessSummaries>,
    /// bd-7dxmt / bd-29qkj: this transaction is an internal attempt that its
    /// owner will report as part of one public outcome (a replayed COMMIT).
    /// None of its conflict events reach the shared observer: neither commit
    /// preparation's nor its statements' page-lock contention. Validation and
    /// lock acquisition are unchanged. Cleared on reuse.
    observation_quiet: bool,
    /// Bounded write-intent log captured on the public `Connection` path for
    /// commit-time safe merge eligibility and budget enforcement (GH#548).
    intent_ops: Vec<fsqlite_types::IntentOp>,
    /// Maximum number of write intents retained per concurrent transaction.
    intent_budget: usize,
    /// Set to `true` once a transaction's writes exceed `intent_budget`;
    /// the commit-time merge ladder must fail closed to `BusySnapshot` retry.
    intent_budget_exhausted: bool,
    /// Whether `PRAGMA fsqlite.write_merge` permits commit-time safe merge
    /// evaluation for `LeafTable` base drift (true for `SAFE` and `LAB_UNSAFE`,
    /// false for `OFF`).
    safe_write_merge_enabled: bool,
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
struct PageTxnState {
    staged_data: Option<PageData>,
    has_staged_write: bool,
    is_freed: bool,
    is_conflict_only: bool,
    held_lock: bool,
    /// E3 (bd-wwqen Track E): Metadata pages (e.g., page 1 freelist) can be
    /// marked exempt from conflict checking. These pages are still written,
    /// but don't trigger FCW conflicts. This eliminates false conflicts when
    /// disjoint inserts both update freelist metadata on page 1.
    metadata_exempt: bool,
    /// GH#548: Per-page FCW horizon established by a verified safe merge
    /// against `committed_page` at this `CommitSeq`. Keeping `handle.snapshot.high`
    /// unchanged preserves full SSI edge discovery against all concurrent peers
    /// while admitting only this merged page up to `merged_base_seq`.
    merged_base_seq: Option<CommitSeq>,
}

/// Which b-tree a covered read of a leaf went through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CoveredLeaf {
    /// The one with this root page.
    Of(PageNumber),
    /// More than one, as when the page was freed and used again: nothing can
    /// tell how its entries are ordered.
    OfSeveral,
}

impl PageTxnState {
    #[must_use]
    fn tracks_write_conflict(&self) -> bool {
        // E3: Skip conflict tracking for metadata-exempt pages.
        if self.metadata_exempt {
            return false;
        }
        self.has_staged_write || self.is_freed || self.is_conflict_only
    }

    #[must_use]
    fn is_empty(&self) -> bool {
        !self.held_lock && !self.tracks_write_conflict()
    }
}

pub struct WriteSetView<'a> {
    page_states: &'a PageMap<PageTxnState>,
}

impl WriteSetView<'_> {
    #[must_use]
    pub fn contains_key(&self, page: &PageNumber) -> bool {
        self.page_states
            .get(page)
            .is_some_and(|state| state.has_staged_write)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.page_states
            .values()
            .all(|state| !state.has_staged_write)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.page_states
            .values()
            .filter(|state| state.has_staged_write)
            .count()
    }
}

pub struct HeldLocksView<'a> {
    page_states: &'a PageMap<PageTxnState>,
}

impl HeldLocksView<'_> {
    #[must_use]
    pub fn contains(&self, page: &PageNumber) -> bool {
        self.page_states
            .get(page)
            .is_some_and(|state| state.held_lock)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.page_states.values().all(|state| !state.held_lock)
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.page_states
            .values()
            .filter(|state| state.held_lock)
            .count()
    }
}

/// Snapshot of one page's local concurrent tracking state.
///
/// This is used to restore the in-memory MVCC bookkeeping if the underlying
/// pager rejects a write/free after we already updated the concurrent handle.
/// SSI witnesses are intentionally not rolled back; that remains a safe
/// overapproximation just like savepoint rollback.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct ConcurrentPageState {
    page: PageNumber,
    staged_data: Option<PageData>,
    had_staged_write: bool,
    was_freed: bool,
    was_conflict_only: bool,
    held_lock: bool,
}

impl ConcurrentPageState {
    /// Construct an absent-page state snapshot without hashing `page_states`
    /// when the caller already proved `handle.page_states_len() == 0`
    /// (`bd-ih8ak` Lever 5 v15).
    #[inline]
    #[must_use]
    pub const fn absent(page: PageNumber) -> Self {
        Self {
            page,
            staged_data: None,
            had_staged_write: false,
            was_freed: false,
            was_conflict_only: false,
            held_lock: false,
        }
    }

    #[must_use]
    pub fn is_synthetic_conflict_only(&self) -> bool {
        self.was_conflict_only && !self.had_staged_write && !self.was_freed
    }
}

#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone, Default)]
struct SavepointPageState {
    staged_data: Option<PageData>,
    has_staged_write: bool,
    is_freed: bool,
    is_conflict_only: bool,
    metadata_exempt: bool,
}

impl ConcurrentHandle {
    /// Create a new concurrent handle with the given snapshot and token,
    /// validating under full SSI at commit.
    #[must_use]
    pub fn new(snapshot: Snapshot, txn_token: TxnToken) -> Self {
        Self::new_with_isolation(snapshot, txn_token, true)
    }

    /// Create a new concurrent handle carrying an explicit BEGIN-time
    /// isolation policy: `serializable = true` keeps Page-SSI validation,
    /// `false` commits under first-committer-wins only (GH#390).
    #[must_use]
    pub fn new_with_isolation(snapshot: Snapshot, txn_token: TxnToken, serializable: bool) -> Self {
        Self {
            snapshot,
            serializable,
            page_states: PageMap::default(),
            private_eof_pages: PageSet::default(),
            state: TransactionState::Active,
            read_set: PageSet::default(),
            explicit_page_reads: PageSet::default(),
            cell_read_leaves: PageSet::default(),
            covered_leaves: PageMap::default(),
            read_index: PageMap::default(),
            global_read_witnesses: Vec::new(),
            write_index: PageMap::default(),
            global_write_witnesses: Vec::new(),
            changed_leaves: Vec::new(),
            txn_token,
            has_in_rw: Cell::new(false),
            has_out_rw: Cell::new(false),
            marked_for_abort: Cell::new(false),
            savepoint_snapshot_cache: None,
            savepoint_snapshot_dirty: PageSet::default(),
            publication_pending: false,
            view_parts_cache: None,
            witness_summaries_cache: None,
            observation_quiet: false,
            intent_ops: Vec::new(),
            intent_budget: Self::DEFAULT_INTENT_BUDGET,
            intent_budget_exhausted: false,
            safe_write_merge_enabled: true,
        }
    }

    /// Enable or disable commit-time safe write-merge deferral for this session.
    pub fn set_safe_write_merge_enabled(&mut self, enabled: bool) {
        self.safe_write_merge_enabled = enabled;
    }

    /// Whether commit-time safe write-merge deferral is enabled for this session.
    #[must_use]
    pub const fn safe_write_merge_enabled(&self) -> bool {
        self.safe_write_merge_enabled
    }

    /// Default per-transaction write-intent budget for the safe merge ladder.
    pub const DEFAULT_INTENT_BUDGET: usize = 1024;

    /// Configure the maximum number of write intents retained for this
    /// concurrent transaction before the safe merge ladder fails closed.
    pub fn set_intent_budget(&mut self, budget: usize) {
        self.intent_budget = budget;
        if self.intent_ops.len() > budget {
            self.intent_ops.truncate(budget);
            self.intent_budget_exhausted = true;
        }
    }

    /// Maximum write intents retained for this transaction.
    #[must_use]
    pub const fn intent_budget(&self) -> usize {
        self.intent_budget
    }

    /// Captured bounded write intents for this transaction.
    #[must_use]
    pub fn intent_ops(&self) -> &[fsqlite_types::IntentOp] {
        &self.intent_ops
    }

    /// Whether this transaction exceeded its bounded write-intent budget.
    #[must_use]
    pub const fn intent_budget_exhausted(&self) -> bool {
        self.intent_budget_exhausted
    }

    /// Append a semantic write intent if within budget; otherwise mark the
    /// intent budget exhausted without unbounded growth.
    pub fn record_write_intent(&mut self, intent: fsqlite_types::IntentOp) {
        if self.intent_budget_exhausted || self.intent_ops.len() >= self.intent_budget {
            self.intent_budget_exhausted = true;
            return;
        }
        self.intent_ops.push(intent);
    }

    /// Record the verified committed `CommitSeq` horizon that the safe merge
    /// ladder merged against for `page`, without advancing `snapshot.high`.
    pub fn set_merged_base_seq(&mut self, page: PageNumber, committed_seq: CommitSeq) -> bool {
        if let Some(state) = self.page_states.get_mut(&page) {
            state.merged_base_seq = Some(committed_seq);
            return true;
        }
        false
    }

    /// Per-page FCW horizon established by a verified safe merge, if any.
    #[must_use]
    pub fn merged_base_seq(&self, page: PageNumber) -> Option<CommitSeq> {
        self.page_states
            .get(&page)
            .and_then(|state| state.merged_base_seq)
    }

    /// bd-7dxmt: mark this transaction as an internal attempt whose conflict
    /// events stay out of the shared observer (see `observation_quiet`).
    pub fn set_observation_quiet(&mut self, quiet: bool) {
        self.observation_quiet = quiet;
    }

    /// Whether this transaction's conflict events stay out of the shared
    /// observer (commit preparation and page-lock contention alike).
    #[must_use]
    pub const fn observation_quiet(&self) -> bool {
        self.observation_quiet
    }

    /// Reset this handle for a new concurrent transaction while preserving
    /// allocation capacity across hot autocommit begin/commit cycles. The
    /// recycled session validates under full SSI.
    pub fn reset_for_new_transaction(&mut self, snapshot: Snapshot, txn_token: TxnToken) {
        self.reset_for_new_transaction_with_isolation(snapshot, txn_token, true);
    }

    /// Reset this handle for a new concurrent transaction with an explicit
    /// BEGIN-time isolation policy. Recycled handles must never inherit the
    /// previous session's policy, so the flag is rewritten unconditionally.
    pub fn reset_for_new_transaction_with_isolation(
        &mut self,
        snapshot: Snapshot,
        txn_token: TxnToken,
        serializable: bool,
    ) {
        self.snapshot = snapshot;
        self.serializable = serializable;
        if !self.page_states.is_empty() {
            self.page_states.clear();
        }
        if !self.private_eof_pages.is_empty() {
            self.private_eof_pages.clear();
        }
        self.invalidate_witness_summaries();
        self.savepoint_snapshot_cache = None;
        if !self.savepoint_snapshot_dirty.is_empty() {
            self.savepoint_snapshot_dirty.clear();
        }
        self.state = TransactionState::Active;
        if !self.read_set.is_empty() {
            self.read_set.clear();
        }
        if !self.explicit_page_reads.is_empty() {
            self.explicit_page_reads.clear();
        }
        if !self.cell_read_leaves.is_empty() {
            self.cell_read_leaves.clear();
        }
        if !self.covered_leaves.is_empty() {
            self.covered_leaves.clear();
        }
        if !self.read_index.is_empty() {
            self.read_index.clear();
        }
        if !self.global_read_witnesses.is_empty() {
            self.global_read_witnesses.clear();
        }
        if !self.write_index.is_empty() {
            self.write_index.clear();
        }
        if !self.global_write_witnesses.is_empty() {
            self.global_write_witnesses.clear();
        }
        self.forget_changed_leaves();
        self.txn_token = txn_token;
        self.has_in_rw.set(false);
        self.has_out_rw.set(false);
        self.marked_for_abort.set(false);
        self.publication_pending = false;
        self.observation_quiet = false;
        if !self.intent_ops.is_empty() {
            self.intent_ops.clear();
        }
        self.intent_budget = Self::DEFAULT_INTENT_BUDGET;
        self.intent_budget_exhausted = false;
        self.safe_write_merge_enabled = true;
    }

    /// Returns the read snapshot for this concurrent transaction.
    #[must_use]
    pub const fn snapshot(&self) -> &Snapshot {
        &self.snapshot
    }

    /// BEGIN-time isolation policy: `true` for full Page-SSI validation,
    /// `false` for first-committer-wins only (GH#390).
    #[must_use]
    pub const fn serializable(&self) -> bool {
        self.serializable
    }

    /// Returns the current transaction state.
    #[must_use]
    pub const fn state(&self) -> TransactionState {
        self.state
    }

    /// Returns the set of pages in the write set.
    /// Uses SmallVec to avoid heap allocation for typical transactions (≤16 pages).
    #[must_use]
    pub fn write_set_pages(&self) -> smallvec::SmallVec<[PageNumber; 16]> {
        let mut pages: smallvec::SmallVec<[PageNumber; 16]> =
            self.tracked_write_conflict_pages_iter().collect();
        pages.sort_unstable();
        pages
    }

    /// Iterate tracked write-conflict pages without rebuilding a sorted copy.
    fn tracked_write_conflict_pages_iter(&self) -> impl Iterator<Item = PageNumber> + '_ {
        self.page_states
            .iter()
            .filter_map(|(&page, state)| state.tracks_write_conflict().then_some(page))
    }

    /// Iterate the exact page locks currently held by this handle.
    fn held_lock_pages_iter(&self) -> impl Iterator<Item = PageNumber> + '_ {
        self.page_states
            .iter()
            .filter_map(|(&page, state)| state.held_lock.then_some(page))
    }

    /// Returns the number of pages in the write set.
    #[must_use]
    pub fn write_set_len(&self) -> usize {
        self.page_states
            .values()
            .filter(|state| state.has_staged_write)
            .count()
    }

    /// Access the raw write set (for `is_dirty` checks).
    #[must_use]
    pub fn write_set(&self) -> WriteSetView<'_> {
        WriteSetView {
            page_states: &self.page_states,
        }
    }

    #[must_use]
    pub fn is_page_freed(&self, page: PageNumber) -> bool {
        self.page_states
            .get(&page)
            .is_some_and(|state| state.is_freed)
    }

    #[must_use]
    pub fn tracks_write_conflict_page(&self, page: PageNumber) -> bool {
        self.page_states
            .get(&page)
            .is_some_and(PageTxnState::tracks_write_conflict)
    }

    /// Returns the set of page locks held.
    #[must_use]
    pub fn held_locks(&self) -> HeldLocksView<'_> {
        HeldLocksView {
            page_states: &self.page_states,
        }
    }

    /// Returns the exact set of page locks currently tracked by this handle.
    #[must_use]
    pub fn held_lock_pages(&self) -> Vec<PageNumber> {
        let mut pages = self.held_lock_pages_iter().collect::<Vec<_>>();
        pages.sort_unstable();
        pages
    }

    /// Collect sorted `(write_set_pages, distinct_held_lock_pages)` in one pass
    /// over `page_states` (bd-oidt7).
    ///
    /// When every tracked write-conflict page is also a held lock and no extra
    /// locks are held (the common case), `distinct_held_lock_pages` is `None`,
    /// letting [`PreparedConcurrentCommit::held_lock_pages`] borrow
    /// `write_set_pages` with zero second allocation and zero second sort.
    #[must_use]
    fn collect_commit_page_sets(&self) -> (PreparedPageSet, Option<Vec<PageNumber>>) {
        let mut write_set_pages = PreparedPageSet::new();
        let mut distinct_held_lock_pages: Option<Vec<PageNumber>> = None;

        for (&page, state) in &self.page_states {
            let tracks_write = state.tracks_write_conflict();
            let held_lock = state.held_lock;
            if tracks_write {
                if let Some(held) = distinct_held_lock_pages.as_mut() {
                    if held_lock {
                        held.push(page);
                    }
                } else if !held_lock {
                    let mut held = Vec::with_capacity(write_set_pages.len());
                    held.extend_from_slice(&write_set_pages);
                    distinct_held_lock_pages = Some(held);
                }
                write_set_pages.push(page);
            } else if held_lock {
                let held = distinct_held_lock_pages.get_or_insert_with(|| {
                    let mut v = Vec::with_capacity(write_set_pages.len() + 1);
                    v.extend_from_slice(&write_set_pages);
                    v
                });
                held.push(page);
            }
        }

        write_set_pages.sort_unstable();
        if let Some(held) = distinct_held_lock_pages.as_mut() {
            held.sort_unstable();
        }
        (write_set_pages, distinct_held_lock_pages)
    }

    #[must_use]
    pub fn holds_page_lock(&self, page: PageNumber) -> bool {
        self.page_states
            .get(&page)
            .is_some_and(|state| state.held_lock)
    }

    /// Number of pages currently tracked in `page_states` (`bd-ih8ak` Lever 5 v15).
    #[inline]
    #[must_use]
    pub fn page_states_len(&self) -> usize {
        self.page_states.len()
    }

    /// Whether `page` already holds a page lock and a marker-only staged write
    /// with no freed/conflict-only flag or owned payload (`bd-ih8ak` Lever 5 v15).
    #[inline]
    #[must_use]
    pub fn has_staged_write_marker_only(&self, page: PageNumber) -> bool {
        self.page_states.get(&page).is_some_and(|state| {
            state.held_lock
                && state.has_staged_write
                && !state.is_freed
                && !state.is_conflict_only
                && state.staged_data.is_none()
        })
    }

    /// bd-emim5 (b) step 1: record that the pager just handed this transaction
    /// `page` from the end of the file, above every page its snapshot can see
    /// (see `private_eof_pages`).
    pub fn mark_private_eof_page(&mut self, page: PageNumber) {
        self.private_eof_pages.insert(page);
    }

    /// Whether `page` is one of this transaction's private end-of-file pages.
    /// Both writes and frees of an unlocked private page stay off the
    /// in-process page lock table until COMMIT (bd-emim5 step 1 / bd-t26cs);
    /// a caller that also finds the page in this handle's lock set must still
    /// treat it as locked.
    #[must_use]
    pub fn is_private_eof_page(&self, page: PageNumber) -> bool {
        self.private_eof_pages.contains(&page)
    }

    /// Check whether this transaction is still active.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self.state, TransactionState::Active)
    }

    /// Return the transaction token used by SSI and commit tracking.
    #[must_use]
    pub const fn txn_token(&self) -> TxnToken {
        self.txn_token
    }

    /// Mark the transaction as committed.
    pub fn mark_committed(&mut self) {
        self.state = TransactionState::Committed;
        self.clear_publication_pending();
        // The images hold pages of the transaction's read cache, which gives
        // its buffers back when the transaction is recycled.
        self.forget_changed_leaves();
    }

    /// Mark the transaction as aborted.
    pub fn mark_aborted(&mut self) {
        self.state = TransactionState::Aborted;
        self.clear_publication_pending();
        self.forget_changed_leaves();
    }

    fn clear_publication_pending(&mut self) {
        if std::mem::take(&mut self.publication_pending) {
            advance_publication_epoch();
        }
    }

    /// Whether this transaction passed commit validation and awaits
    /// publication (bd-i0tn6).
    #[must_use]
    pub const fn is_publication_pending(&self) -> bool {
        self.publication_pending
    }

    /// Whether `page` is one of this transaction's private end-of-file pages;
    /// cheap when it has none.
    fn reads_private_eof_page(&self, page: PageNumber) -> bool {
        !self.private_eof_pages.is_empty() && self.private_eof_pages.contains(&page)
    }

    /// Record a page read (for SSI rw-antidependency detection).
    ///
    /// bd-emim5 (b) step 2: a read of one of this transaction's own private
    /// end-of-file pages is not recorded. A peer's fresh page can carry the
    /// same number (every in-process grower starts at the committed size + 1),
    /// so the read would pair with the peer's writes as a false
    /// rw-antidependency. The page holds only this transaction's own rows and
    /// cells it moved off committed pages it also wrote, so any real conflict
    /// through it also meets a write-write conflict on that committed page.
    pub fn record_read(&mut self, page: PageNumber) {
        if self.reads_private_eof_page(page) {
            return;
        }
        if self.read_set.insert(page) {
            self.read_index
                .entry(page)
                .or_default()
                .push(WitnessKey::Page(page));
            self.invalidate_witness_summaries();
        }
    }

    /// Record a metadata page read that does NOT participate in SSI tracking.
    ///
    /// E4 enhancement (bd-wwqen Track E): Page 1 (database header with freelist
    /// metadata) is read by every transaction that allocates pages. Tracking
    /// these reads in the SIREAD set causes massive false rw-antidependency
    /// conflicts between disjoint inserts. By skipping SSI registration for
    /// metadata-only reads, we eliminate this bottleneck.
    ///
    /// # Safety Guarantee
    ///
    /// This is safe because page 1 freelist reads are commutative operations:
    /// multiple transactions can read the freelist pointer, allocate different
    /// pages, and commit without conflict. The write-side is protected by FCW
    /// (and E3's metadata_exempt for the actual freelist pointer update).
    pub fn record_metadata_read(&mut self, _page: PageNumber) {
        // Intentionally skip read_set and read_index registration.
        // The page is still read, but won't trigger rw-antidependency edges.
    }

    /// Record a granular read witness for fine-grained SSI.
    ///
    /// bd-emim5 (b) step 2: a page-level witness (`Page`, `ByteRange`) on one
    /// of this transaction's private end-of-file pages is not recorded, as in
    /// [`Self::record_read`]. Cell and key-range witnesses name a b-tree key,
    /// not a page number, and are kept.
    pub fn record_read_witness(&mut self, key: WitnessKey) {
        if let WitnessKey::Page(page) | WitnessKey::ByteRange { page, .. } = &key
            && self.reads_private_eof_page(*page)
        {
            return;
        }
        // The first explicit or cell read of a page changes whether its implicit
        // read counts (`is_superseded_implicit_page_read`), so it changes the
        // summaries even where `key` itself is a duplicate: a scan of a leaf
        // whose rows were looked up before.
        let is_first_of_its_kind = match &key {
            WitnessKey::Page(page) => self.explicit_page_reads.insert(*page),
            WitnessKey::Cell { leaf_page, .. } => self.cell_read_leaves.insert(*leaf_page),
            _ => false,
        };
        if is_first_of_its_kind {
            self.invalidate_witness_summaries();
        }
        if let Some(p) = witness_key_page(&key) {
            if self.read_set.insert(p) {
                self.read_index.entry(p).or_default().push(key);
            } else {
                let witnesses = self.read_index.entry(p).or_default();
                // Deduplicate bounded per-page slots (avoiding SmallVec spills on
                // repeated same-page witnesses like multi-row B-tree leaf appends)
                // without ever incurring O(N^2) scans on large witness vectors
                // (`bd-ih8ak` Lever 5 v16 C35).
                if witnesses.len() <= 4 && witnesses.iter().any(|existing| existing == &key) {
                    return;
                }
                witnesses.push(key);
            }
        } else {
            self.global_read_witnesses.push(key);
        }
        self.invalidate_witness_summaries();
    }

    /// Capture a bounded write-intent footprint alongside a cell write witness
    /// so the commit-time safe merge ladder can enforce the intent budget
    /// without touching uncontended read-only paths.
    fn record_cell_write_intent(&mut self, btree_root: PageNumber, tag: u64) {
        let table = fsqlite_types::TableId::new(btree_root.get());
        #[allow(clippy::cast_possible_wrap)]
        let row_key = fsqlite_types::RowId::new(tag as i64);
        let mut footprint = fsqlite_types::IntentFootprint::empty();
        footprint.structural = fsqlite_types::StructuralEffects::NONE;
        self.record_write_intent(fsqlite_types::IntentOp {
            schema_epoch: self.snapshot.schema_epoch.get(),
            footprint,
            op: fsqlite_types::IntentOpKind::Update {
                table,
                key: row_key,
                new_record: Vec::new(),
            },
        });
    }

    /// Record that a write read `leaf_page` of the table or index rooted at
    /// `btree_root` only to find the place of its own entry, which it then
    /// wrote or removed there (bd-idxmg, bd-appnd).
    ///
    /// The write covers such a read. A peer that writes the same leaf meets
    /// first-committer-wins on it, and the merge that resolves that conflict
    /// checks again what the read established: that the entry was there, or
    /// that no other has its rowid or UNIQUE key. So the leaf is not a read for
    /// SSI, which would otherwise find each of two inserts to have read the
    /// leaf the other wrote. Any other read of the leaf is recorded as usual
    /// and counts.
    pub fn record_covered_leaf_read(&mut self, btree_root: PageNumber, leaf_page: PageNumber) {
        if self.reads_private_eof_page(leaf_page) {
            return;
        }
        match self.covered_leaves.entry(leaf_page) {
            hash_map::Entry::Occupied(mut covered) => {
                if *covered.get() != CoveredLeaf::Of(btree_root) {
                    covered.insert(CoveredLeaf::OfSeveral);
                }
            }
            hash_map::Entry::Vacant(slot) => {
                slot.insert(CoveredLeaf::Of(btree_root));
                // A plain fetch of the page may be on record already.
                self.invalidate_witness_summaries();
            }
        }
    }

    /// The root of the b-tree that every covered read of `leaf_page` went
    /// through, if there was one and only one.
    #[must_use]
    pub fn covered_leaf_root(&self, leaf_page: PageNumber) -> Option<PageNumber> {
        match self.covered_leaves.get(&leaf_page)? {
            CoveredLeaf::Of(root) => Some(*root),
            CoveredLeaf::OfSeveral => None,
        }
    }

    /// Record the covered leaves for which `uncovered` holds as read as a whole,
    /// because no write of this transaction covers what it learned there.
    fn uncover_leaf_reads(&mut self, uncovered: impl Fn(&Self, PageNumber) -> bool) {
        let leaves: smallvec::SmallVec<[PageNumber; 8]> = self
            .covered_leaves
            .keys()
            .copied()
            .filter(|&leaf| !self.explicit_page_reads.contains(&leaf) && uncovered(self, leaf))
            .collect();
        for leaf in leaves {
            self.record_read_witness(WitnessKey::Page(leaf));
        }
    }

    /// Whether first-committer-wins would not look at some covered leaf, because
    /// this transaction's write set does not hold it (any more).
    fn has_unwritten_covered_leaf(&self) -> bool {
        self.covered_leaves.keys().any(|leaf| {
            !self.explicit_page_reads.contains(leaf) && !self.tracks_write_conflict_page(*leaf)
        })
    }

    /// Record a granular write witness for fine-grained SSI.
    ///
    /// Looks for a duplicate among all witnesses filed under the same page, and
    /// a cell is filed under its b-tree's root: name the rows of a commit with
    /// [`Self::name_changed_leaves`].
    pub fn record_write_witness(&mut self, key: WitnessKey) {
        if let WitnessKey::Cell {
            btree_root, tag, ..
        } = &key
        {
            self.record_cell_write_intent(*btree_root, *tag);
        }
        if let Some(p) = witness_key_page(&key) {
            let witnesses = self.write_index.entry(p).or_default();
            if !witnesses.iter().any(|existing| existing == &key) {
                witnesses.push(key);
                self.invalidate_witness_summaries();
            }
        } else if !self
            .global_write_witnesses
            .iter()
            .any(|existing| existing == &key)
        {
            self.global_write_witnesses.push(key);
            self.invalidate_witness_summaries();
        }
    }

    /// bd-i0tn6: drop the cached view parts; the next validation that views
    /// this handle rebuilds them from the current witnesses and page states.
    fn invalidate_view_parts(&mut self) {
        self.view_parts_cache = None;
    }

    /// bd-umf4y: drop the cached witness summaries and the view parts built
    /// from them, after a witness changed.
    fn invalidate_witness_summaries(&mut self) {
        self.witness_summaries_cache = None;
        self.view_parts_cache = None;
    }

    /// bd-umf4y: the summaries of this handle's witnesses, the cached pair
    /// when no witness changed since it was built, otherwise a fresh build
    /// that later users share.
    fn witness_summaries(&mut self) -> WitnessSummaries {
        if let Some(summaries) = &self.witness_summaries_cache {
            return summaries.clone();
        }
        self.compare_changed_leaves();
        let summaries = WitnessSummaries::build(self);
        self.witness_summaries_cache = Some(summaries.clone());
        summaries
    }

    /// The witness-derived part of this handle's SSI view: the cached copy
    /// when nothing changed since it was built, otherwise a fresh build that
    /// later validations share.
    fn view_parts(&mut self) -> Arc<HandleViewParts> {
        if let Some(parts) = &self.view_parts_cache {
            return Arc::clone(parts);
        }
        let summaries = self.witness_summaries();
        let parts = Arc::new(HandleViewParts::build(self, &summaries));
        self.view_parts_cache = Some(Arc::clone(&parts));
        parts
    }

    /// Returns the set of pages that were read.
    #[must_use]
    pub fn read_set(&self) -> &PageSet {
        &self.read_set
    }

    /// Physical dependencies for WAL validation. Local SSI indexes a cell
    /// by tree root and logical key. Another process publishes only pages,
    /// so retain the leaf a seek reached, including an unsuccessful seek.
    /// The pager removes staged writes and deduplicates before publication.
    pub fn wal_read_pages(&self) -> impl Iterator<Item = PageNumber> + '_ {
        let leaves = self.read_index.values().flatten().filter_map(|key| {
            if let WitnessKey::Cell { leaf_page, .. } = key
                && !self.read_set.contains(leaf_page)
                && !self.reads_private_eof_page(*leaf_page)
            {
                return Some(*leaf_page);
            }
            None
        });
        self.read_set.iter().copied().chain(leaves)
    }

    /// Returns the number of pages in the read set.
    #[must_use]
    pub fn read_set_len(&self) -> usize {
        self.read_set.len()
    }

    #[inline]
    fn is_superseded_implicit_page_read(&self, key: &WitnessKey) -> bool {
        matches!(
            key,
            WitnessKey::Page(page)
                if !self.explicit_page_reads.contains(page)
                    && (self.cell_read_leaves.contains(page)
                        || self.covered_leaves.contains_key(page))
        )
    }

    /// The root of the B-tree whose cells this transaction read on each of
    /// `leaves` (distinct pages), in their order: `None` for a leaf without a
    /// cell read, or with point reads of more than one B-tree.
    ///
    /// One pass over the reads answers for all the leaves. A commit asks for
    /// every table leaf it wrote, and a pass for each would cost the rows it
    /// read times those leaves (bd-commit-witness-n2-3t936).
    #[must_use]
    pub fn cell_read_roots(
        &self,
        leaves: &[PageNumber],
    ) -> smallvec::SmallVec<[Option<PageNumber>; 4]> {
        struct Wanted {
            leaf: PageNumber,
            place: usize,
            root: Option<PageNumber>,
            several_roots: bool,
        }

        let mut roots = smallvec::smallvec![None; leaves.len()];
        let mut wanted: smallvec::SmallVec<[Wanted; 4]> = leaves
            .iter()
            .enumerate()
            .filter(|(_, leaf)| self.cell_read_leaves.contains(leaf))
            .map(|(place, &leaf)| Wanted {
                leaf,
                place,
                root: None,
                several_roots: false,
            })
            .collect();
        if wanted.is_empty() {
            return roots;
        }
        wanted.sort_unstable_by_key(|wanted| wanted.leaf);
        // Rows are read leaf by leaf: try the leaf of the read before.
        let mut at = 0;
        for key in self.read_index.values().flatten() {
            let WitnessKey::Cell {
                btree_root,
                leaf_page,
                ..
            } = key
            else {
                continue;
            };
            if wanted[at].leaf != *leaf_page {
                match wanted.binary_search_by_key(leaf_page, |wanted| wanted.leaf) {
                    Ok(found) => at = found,
                    Err(_) => continue,
                }
            }
            let leaf = &mut wanted[at];
            leaf.several_roots |= leaf.root.is_some_and(|root| root != *btree_root);
            leaf.root = Some(*btree_root);
        }
        for leaf in wanted {
            if !leaf.several_roots {
                roots[leaf.place] = leaf.root;
            }
        }
        roots
    }

    /// The root under which the changed rows of each of `leaves` (distinct
    /// pages) can be named, in their order: that of the cells read there
    /// ([`Self::cell_read_roots`]), that of the entries placed there
    /// ([`Self::covered_leaf_root`]), or the leaf itself where the transaction
    /// read no page beside it and page 1. `None` for a leaf that stands as a
    /// whole.
    #[must_use]
    pub fn changed_leaf_roots(
        &self,
        leaves: &[PageNumber],
    ) -> smallvec::SmallVec<[Option<PageNumber>; 4]> {
        let mut roots = self.cell_read_roots(leaves);
        for (root, leaf) in roots.iter_mut().zip(leaves) {
            *root = root.or_else(|| self.covered_leaf_root(*leaf)).or_else(|| {
                self.read_set
                    .iter()
                    .all(|page| *page == PageNumber::ONE || page == leaf)
                    .then_some(*leaf)
            });
        }
        roots
    }

    /// Name the table leaves that the commit now being attempted changed
    /// (GH#548), in place of those an earlier attempt named.
    ///
    /// SSI then judges its writes there by the rows, not by the page, so
    /// transactions that change different rows of a leaf are no conflict,
    /// while a scan of the leaf still is one with each of its rows. The pages
    /// stay in `page_states`: first-committer-wins and the merge ladder go on
    /// comparing them.
    ///
    /// Leaves given with their images are compared when a validation first
    /// asks for the rows, which can be under the registry lock: pass only a
    /// few of them. A transaction alone in its process is never asked.
    ///
    /// The names hold until the attempt ends: the commit publishes, the
    /// transaction aborts, or the [`PublicationPendingLease`] is dropped.
    pub fn name_changed_leaves(&mut self, mut leaves: Vec<ChangedLeaf>) {
        if leaves.is_empty() && self.changed_leaves.is_empty() {
            return;
        }
        leaves.sort_unstable_by_key(|leaf| leaf.page);
        self.changed_leaves = leaves;
        self.invalidate_witness_summaries();
    }

    /// The commit attempt is over: every written leaf stands as a whole again.
    fn forget_changed_leaves(&mut self) {
        self.name_changed_leaves(Vec::new());
    }

    /// Compare the images of the changed leaves that came with them.
    fn compare_changed_leaves(&mut self) {
        if !self.changed_leaves.iter().any(ChangedLeaf::is_in_images) {
            return;
        }
        let leaves = std::mem::take(&mut self.changed_leaves);
        let pages: smallvec::SmallVec<[PageNumber; 4]> =
            leaves.iter().map(|leaf| leaf.page).collect();
        let roots = self.changed_leaf_roots(&pages);
        self.changed_leaves = leaves
            .into_iter()
            .zip(roots)
            .filter_map(|(leaf, root)| match &leaf.rows {
                ChangedRows::Known { .. } => Some(leaf),
                ChangedRows::InImages {
                    base,
                    staged,
                    page_size,
                    reserved_per_page,
                } => ChangedLeaf::compared(
                    leaf.page,
                    root?,
                    base.as_bytes(),
                    staged,
                    *page_size,
                    *reserved_per_page,
                ),
            })
            .collect();
    }

    /// Returns witness keys for all read pages (for SSI validation).
    #[must_use]
    pub fn read_witness_keys(&self) -> Vec<WitnessKey> {
        let capacity = self.global_read_witnesses.len()
            + self
                .read_index
                .values()
                .map(smallvec::SmallVec::len)
                .sum::<usize>();
        let mut keys = Vec::with_capacity(capacity);
        for witnesses in self.read_index.values() {
            for key in witnesses {
                if !self.is_superseded_implicit_page_read(key) {
                    keys.push(key.clone());
                }
            }
        }
        keys.extend(self.global_read_witnesses.iter().cloned());
        keys
    }

    /// Returns witness keys for all written pages (for SSI validation).
    ///
    /// A leaf whose changed rows are known ([`Self::name_changed_leaves`])
    /// comes as those rows, any other written page as itself.
    #[must_use]
    pub fn write_witness_keys(&self) -> Vec<WitnessKey> {
        let known_rows = |leaf: &ChangedLeaf| match &leaf.rows {
            ChangedRows::Known { tags, .. } => tags.len(),
            ChangedRows::InImages { .. } => 0,
        };
        let capacity = self.global_write_witnesses.len()
            + self
                .write_index
                .values()
                .map(smallvec::SmallVec::len)
                .sum::<usize>()
            + self.changed_leaves.iter().map(known_rows).sum::<usize>();
        let mut keys = Vec::with_capacity(capacity);
        for witnesses in self.write_index.values() {
            keys.extend(
                witnesses
                    .iter()
                    .filter(|key| !self.is_page_of_known_rows(key))
                    .cloned(),
            );
        }
        for leaf in &self.changed_leaves {
            if let ChangedRows::Known { btree_root, tags } = &leaf.rows {
                keys.extend(tags.iter().map(|&tag| WitnessKey::Cell {
                    btree_root: *btree_root,
                    leaf_page: leaf.page,
                    tag,
                }));
            }
        }
        keys.extend(self.global_write_witnesses.iter().cloned());
        keys
    }

    /// Whether `key` is the page of a changed leaf whose rows are known.
    fn is_page_of_known_rows(&self, key: &WitnessKey) -> bool {
        let WitnessKey::Page(page) = key else {
            return false;
        };
        self.changed_leaves
            .binary_search_by_key(page, |leaf| leaf.page)
            .is_ok_and(|at| !self.changed_leaves[at].is_in_images())
    }

    #[must_use]
    pub fn has_global_read_witnesses(&self) -> bool {
        !self.global_read_witnesses.is_empty()
    }

    #[must_use]
    pub fn has_global_write_witnesses(&self) -> bool {
        !self.global_write_witnesses.is_empty()
    }

    /// Whether this handle has incoming rw-antidependency (SSI).
    #[must_use]
    pub fn has_in_rw(&self) -> bool {
        self.has_in_rw.get()
    }

    /// Whether this handle has outgoing rw-antidependency (SSI).
    #[must_use]
    pub fn has_out_rw(&self) -> bool {
        self.has_out_rw.get()
    }

    /// Whether this transaction was marked for abort by another committer.
    #[must_use]
    pub fn is_marked_for_abort(&self) -> bool {
        self.marked_for_abort.get()
    }

    fn page_state(&self, page: PageNumber) -> Option<&PageTxnState> {
        self.page_states.get(&page)
    }

    fn ensure_page_state(&mut self, page: PageNumber) -> &mut PageTxnState {
        // The returned &mut is how every state transition happens, so the
        // page must be assumed dirtied (bd-5310l savepoint snapshot cache)
        // and the tracked write-conflict set in the view parts stale.
        self.note_savepoint_state_dirty(page);
        self.invalidate_view_parts();
        self.page_states.entry(page).or_default()
    }

    fn remove_page_state_if_empty(&mut self, page: PageNumber) {
        if self
            .page_states
            .get(&page)
            .is_some_and(PageTxnState::is_empty)
        {
            self.note_savepoint_state_dirty(page);
            self.invalidate_view_parts();
            self.page_states.remove(&page);
        }
    }

    /// bd-5310l: mark `page` stale in the savepoint snapshot cache. Cheap
    /// no-op while no cache exists (the first build is a full pass anyway).
    fn note_savepoint_state_dirty(&mut self, page: PageNumber) {
        if self.savepoint_snapshot_cache.is_some() {
            self.savepoint_snapshot_dirty.insert(page);
        }
    }

    /// bd-5310l: bring the savepoint snapshot cache up to date and return a
    /// shared handle to it. First call after a build-invalidating event does
    /// a full O(page_states) pass; steady-state statement savepoints pay
    /// O(pages dirtied since the last savepoint).
    fn refresh_savepoint_snapshot_cache(&mut self) -> Arc<PageMap<SavepointPageState>> {
        if let Some(cache) = self.savepoint_snapshot_cache.as_mut() {
            if !self.savepoint_snapshot_dirty.is_empty() {
                let map = Arc::make_mut(cache);
                for page in self.savepoint_snapshot_dirty.drain() {
                    match self.page_states.get(&page) {
                        Some(state) if state.tracks_write_conflict() => {
                            map.insert(
                                page,
                                SavepointPageState {
                                    staged_data: state.staged_data.clone(),
                                    has_staged_write: state.has_staged_write,
                                    is_freed: state.is_freed,
                                    is_conflict_only: state.is_conflict_only,
                                    metadata_exempt: state.metadata_exempt,
                                },
                            );
                        }
                        _ => {
                            map.remove(&page);
                        }
                    }
                }
            }
            return Arc::clone(cache);
        }
        self.savepoint_snapshot_dirty.clear();
        let built: PageMap<SavepointPageState> = self
            .page_states
            .iter()
            .filter_map(|(&page, state)| {
                state.tracks_write_conflict().then_some((
                    page,
                    SavepointPageState {
                        staged_data: state.staged_data.clone(),
                        has_staged_write: state.has_staged_write,
                        is_freed: state.is_freed,
                        is_conflict_only: state.is_conflict_only,
                        metadata_exempt: state.metadata_exempt,
                    },
                ))
            })
            .collect();
        let arc = Arc::new(built);
        self.savepoint_snapshot_cache = Some(Arc::clone(&arc));
        arc
    }

    /// bd-5310l: drop the savepoint snapshot cache after a wholesale
    /// `page_states` replacement (savepoint rollback) or teardown.
    fn invalidate_savepoint_snapshot_cache(&mut self) {
        self.savepoint_snapshot_cache = None;
        self.savepoint_snapshot_dirty.clear();
    }
}

/// Implement ActiveTxnView for ConcurrentHandle to enable SSI validation.
impl ActiveTxnView for ConcurrentHandle {
    fn token(&self) -> TxnToken {
        self.txn_token
    }

    fn begin_seq(&self) -> CommitSeq {
        self.snapshot.high
    }

    fn is_active(&self) -> bool {
        matches!(self.state, TransactionState::Active)
    }

    fn read_keys(&self) -> &[WitnessKey] {
        // NOTE: We can't return a slice directly since indices are non-contiguous.
        &[]
    }

    fn write_keys(&self) -> &[WitnessKey] {
        &[]
    }

    fn check_read_overlap(&self, key: &WitnessKey) -> bool {
        // First check global witnesses.
        if self
            .global_read_witnesses
            .iter()
            .any(|w| crate::witness_plane::witness_keys_overlap(w, key))
        {
            return true;
        }

        // Level 0: Fast reject if the page isn't in our read set at all.
        let page = match witness_key_page(key) {
            Some(p) => p,
            None => return !self.read_set.is_empty() || !self.global_read_witnesses.is_empty(),
        };

        if !self.read_set.contains(&page) {
            return false;
        }

        // Level 1: Refined check against witnesses for THIS page only.
        if let Some(witnesses) = self.read_index.get(&page) {
            return witnesses.iter().any(|w| {
                !self.is_superseded_implicit_page_read(w)
                    && crate::witness_plane::witness_keys_overlap(w, key)
            });
        }

        // Fallback: If no granular index but page is in read_set, assume overlap.
        true
    }

    fn check_write_overlap(&self, key: &WitnessKey) -> bool {
        if self
            .global_write_witnesses
            .iter()
            .any(|w| crate::witness_plane::witness_keys_overlap(w, key))
        {
            return true;
        }

        let page = match witness_key_page(key) {
            Some(p) => p,
            None => {
                return !self.write_index.is_empty()
                    || self
                        .page_states
                        .values()
                        .any(PageTxnState::tracks_write_conflict)
                    || !self.global_write_witnesses.is_empty();
            }
        };

        if let Some(witnesses) = self.write_index.get(&page) {
            return witnesses
                .iter()
                .any(|w| crate::witness_plane::witness_keys_overlap(w, key));
        }

        self.tracks_write_conflict_page(page)
    }

    fn has_in_rw(&self) -> bool {
        self.has_in_rw.get()
    }

    fn has_out_rw(&self) -> bool {
        self.has_out_rw.get()
    }

    fn set_has_out_rw(&self, val: bool) {
        self.has_out_rw.set(val);
    }

    fn set_has_in_rw(&self, val: bool) {
        self.has_in_rw.set(val);
    }

    fn set_marked_for_abort(&self, val: bool) {
        self.marked_for_abort.set(val);
    }
}

/// Savepoint within a concurrent transaction.
///
/// Per spec §5.4: page locks are NOT released on `ROLLBACK TO`.
/// SSI witnesses are NOT rolled back (safe overapproximation).
#[derive(Debug, Clone)]
pub struct ConcurrentSavepoint {
    /// Savepoint name.
    pub name: String,
    /// Shared view of per-page tracking state at savepoint creation time.
    /// `Arc`-shared with the handle's incrementally maintained cache
    /// (bd-5310l): creating a statement savepoint no longer rebuilds this
    /// map — it clones the `Arc` after an O(dirty-pages) refresh.
    page_states_snapshot: Arc<PageMap<SavepointPageState>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OwnerAllocationDomain {
    Local,
    External,
}

/// A map of the registry keyed by a session id the registry mints itself from
/// `next_session_id` (bd-fuwx0, O-C1).
///
/// No caller chooses a key, so SipHash's flooding resistance buys nothing,
/// while every concurrent commit makes about fourteen lookups here. Readers
/// that iterate sort, take a min, count, or set per-handle flags one handle at
/// a time; the history-bound abort pick breaks ties among equally old sessions
/// in iteration order, which the randomly seeded std hasher left arbitrary too.
type RegistryKeyedMap<V> = HashMap<u64, V, foldhash::fast::FixedState>;

/// bd-i0tn6: the registry's active-session count, readable without the
/// registry mutex.
///
/// The registry stores `active.len()` here on every admission and removal,
/// under its own lock, so a load returns the exact count as of the most
/// recent completed admission or removal. That is what a locked
/// [`ConcurrentRegistry::active_count`] read returns too, the moment its
/// guard drops; callers that only need the count (the auto-checkpoint gate
/// after every commit) read it here instead of queueing for the mutex every
/// writer's BEGIN and commit go through.
#[derive(Debug, Clone)]
pub struct ActiveSessionCount(Arc<std::sync::atomic::AtomicUsize>);

impl ActiveSessionCount {
    /// Active concurrent sessions as of the latest admission or removal.
    #[must_use]
    pub fn get(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Registry tracking all active concurrent writers for a database.
///
/// Enforces the soft limit on concurrent writers and provides the shared
/// state needed for first-committer-wins and SSI validation.
#[derive(Debug)]
pub struct ConcurrentRegistry {
    /// Active concurrent handles, keyed by an opaque session id.
    /// Single-slot inline fast path when at most one concurrent session is
    /// registered (`bd-ih8ak` Lever 5 v16 C36), eliminating two `HashMap`
    /// inserts/lookups/removes per single-writer commit. Invariant: never
    /// populated simultaneously with a non-empty `active` map.
    single_active: Option<(u64, SharedConcurrentHandle, CommitSeq)>,
    /// Multi-session active map storing `(handle, snapshot.high)` when two or
    /// more concurrent sessions overlap, removing the redundant second
    /// `active_snapshot_highs` map.
    active: RegistryKeyedMap<(SharedConcurrentHandle, CommitSeq)>,
    /// `active_count()`, published on every change for lock-free readers.
    active_session_count: ActiveSessionCount,
    /// Single-slot inline fast path for `gc_horizon_counts` when at most one
    /// distinct `CommitSeq` is active across registered sessions (`bd-ih8ak`
    /// Lever 5 v12), avoiding `BTreeMap` node alloc/traversal/dealloc on
    /// single-writer transactions. Invariant: never populated simultaneously
    /// with a non-empty `gc_horizon_counts`.
    single_gc_horizon: Option<(CommitSeq, usize)>,
    /// Refcounted index of registered session snapshot highs (used whenever
    /// two or more distinct `CommitSeq`s are simultaneously active).
    gc_horizon_counts: BTreeMap<CommitSeq, usize>,
    /// Committed-reader history (RCRI-like) for SSI edge discovery.
    committed_readers: CommittedHistory<CommittedReaderInfo>,
    /// Committed-writer history (commit-log-like) for SSI edge discovery.
    committed_writers: CommittedHistory<CommittedWriterInfo>,
    /// Detached handles kept for reuse so hot autocommit loops do not hit the
    /// general allocator for a fresh handle every statement.
    recycled_handles: Vec<SharedConcurrentHandle>,
    /// Next local registry key to assign; not a physical page-lock owner.
    next_session_id: u64,
    /// Largest owner id admitted here in the selected allocation domain.
    /// Keeping a high-water mark rejects reuse without an unbounded history.
    last_owner_id: u64,
    /// The first successful admission fixes this registry's allocation domain.
    /// Local IDs must never consume IDs belonging to an external authority.
    owner_allocation_domain: Option<OwnerAllocationDomain>,
    /// Epoch counter for locally allocated transaction tokens.
    epoch_counter: u32,
    /// bd-i0tn6: sessions marked by [`Self::mark_publication_pending`]. Entries
    /// whose handle has since published, aborted or left the registry are
    /// dropped lazily by [`Self::retain_pending_publications`], so the scan
    /// is proportional to commits in flight, not to active sessions.
    pending_publication_sessions: Vec<u64>,
    /// Database-owned conflict-topology split-policy domain shared with this
    /// database's B-tree writers (bd-1dp9.6.7.13.2 / bd-grdqk).
    conflict_topology_domain: Arc<fsqlite_btree::ConflictTopologyDomain>,
}

impl ConcurrentRegistry {
    /// Create a new, empty registry with its own database-scoped conflict-topology domain.
    #[must_use]
    pub fn new() -> Self {
        Self::with_conflict_topology_domain(Arc::new(fsqlite_btree::ConflictTopologyDomain::new()))
    }

    /// Create a new, empty registry bound to a database-owned conflict-topology domain.
    #[must_use]
    pub fn with_conflict_topology_domain(
        conflict_topology_domain: Arc<fsqlite_btree::ConflictTopologyDomain>,
    ) -> Self {
        Self {
            single_active: None,
            active: RegistryKeyedMap::default(),
            active_session_count: ActiveSessionCount(Arc::new(
                std::sync::atomic::AtomicUsize::new(0),
            )),
            single_gc_horizon: None,
            gc_horizon_counts: BTreeMap::new(),
            committed_readers: CommittedHistory::new(),
            committed_writers: CommittedHistory::new(),
            recycled_handles: Vec::new(),
            next_session_id: 1,
            last_owner_id: 0,
            owner_allocation_domain: None,
            epoch_counter: 0,
            pending_publication_sessions: Vec::new(),
            conflict_topology_domain,
        }
    }

    /// Database-owned conflict-topology domain for this registry.
    #[must_use]
    pub fn conflict_topology_domain(&self) -> &Arc<fsqlite_btree::ConflictTopologyDomain> {
        &self.conflict_topology_domain
    }

    /// Number of currently active concurrent writers.
    #[inline]
    #[must_use]
    pub fn active_count(&self) -> usize {
        usize::from(self.single_active.is_some()) + self.active.len()
    }

    #[inline]
    fn active_handle(&self, session_id: u64) -> Option<&SharedConcurrentHandle> {
        if let Some((id, handle, _)) = self.single_active.as_ref() {
            (*id == session_id).then_some(handle)
        } else {
            self.active.get(&session_id).map(|(handle, _)| handle)
        }
    }

    #[inline]
    fn contains_active(&self, session_id: u64) -> bool {
        if let Some((id, _, _)) = self.single_active.as_ref() {
            *id == session_id
        } else {
            !self.active.is_empty() && self.active.contains_key(&session_id)
        }
    }

    fn iter_active_handles(&self) -> impl Iterator<Item = (u64, &SharedConcurrentHandle)> + '_ {
        self.single_active
            .iter()
            .map(|(id, handle, _)| (*id, handle))
            .chain(self.active.iter().map(|(&id, (handle, _))| (id, handle)))
    }

    /// A lock-free reader of [`Self::active_count`] (bd-i0tn6), shared with
    /// this registry: it follows every later admission and removal.
    #[must_use]
    pub fn active_session_count(&self) -> ActiveSessionCount {
        self.active_session_count.clone()
    }

    fn publish_active_session_count(&self) {
        self.active_session_count
            .0
            .store(self.active_count(), std::sync::atomic::Ordering::Release);
    }

    /// Begin a new concurrent transaction under full SSI validation.
    ///
    /// Establishes a read snapshot and registers a new concurrent handle.
    /// Returns the session id and handle, or an error if the soft limit
    /// is reached. Lower-level callers that never consult a connection's
    /// `PRAGMA fsqlite.serializable` keep this ON/SSI entry point; the
    /// connection pipeline snaps its policy through
    /// [`Self::begin_concurrent_with_isolation`].
    pub fn begin_concurrent(&mut self, snapshot: Snapshot) -> Result<u64, MvccError> {
        self.begin_concurrent_with_isolation(snapshot, true)
    }

    /// Begin a new concurrent transaction carrying the BEGIN-time isolation
    /// policy: `serializable = true` validates with Page-SSI at commit,
    /// `false` with first-committer-wins only (GH#390). Recycled handles are
    /// reset with the new policy every session.
    ///
    /// Refuses registries that have admitted an externally allocated token;
    /// local allocation cannot reserve IDs from that external authority.
    pub fn begin_concurrent_with_isolation(
        &mut self,
        snapshot: Snapshot,
        serializable: bool,
    ) -> Result<u64, MvccError> {
        self.begin_concurrent_with_isolation_and_handle(snapshot, serializable)
            .map(|(session_id, _)| session_id)
    }

    /// Begin a new concurrent transaction carrying the BEGIN-time isolation
    /// policy and return both its `session_id` and shared handle under the
    /// same registry guard (bd-i0tn6 / bd-0hpxh), so the caller can seed its
    /// per-transaction handle cache without a second lookup or mutex lock.
    pub fn begin_concurrent_with_isolation_and_handle(
        &mut self,
        snapshot: Snapshot,
        serializable: bool,
    ) -> Result<(u64, SharedConcurrentHandle), MvccError> {
        if self.active_count() >= MAX_CONCURRENT_WRITERS {
            return Err(MvccError::Busy);
        }
        if self.owner_allocation_domain == Some(OwnerAllocationDomain::External) {
            return Err(MvccError::InvalidState);
        }
        let txn_id = self
            .last_owner_id
            .checked_add(1)
            .and_then(TxnId::new)
            .ok_or(MvccError::TxnIdExhausted)?;
        // Owner ids are never reused, so epoch wrap cannot repeat a token.
        let epoch = self.epoch_counter.wrapping_add(1);
        let registered = self.register_concurrent_token_with_handle(
            snapshot,
            serializable,
            TxnToken::new(txn_id, TxnEpoch::new(epoch)),
            OwnerAllocationDomain::Local,
        )?;
        self.epoch_counter = epoch;
        Ok(registered)
    }

    /// Register a transaction using an already allocated owner token.
    ///
    /// The returned session id is only a local registry key. Page ownership
    /// follows `txn_token.id`, and SSI retains the supplied epoch unchanged.
    /// Owner ids must be in-domain and strictly increase within this registry;
    /// repeated ids are rejected even with a different epoch or after removal.
    /// The first successful admission fixes this registry's allocation domain
    /// for its lifetime: external tokens and local allocation cannot mix,
    /// including after every active handle has been removed.
    ///
    /// A future shared authority must allocate its token while holding this
    /// registry's existing lock, immediately before admission, so local threads
    /// cannot reorder allocations. An older token fails closed and needs a
    /// fresh allocation. This API does not establish cross-process uniqueness,
    /// database identity, generation fencing, or shared transaction-slot claims.
    /// Those remain obligations of the authority supplying the token.
    ///
    /// Refusal leaves the registry and its allocation counters unchanged.
    pub fn begin_concurrent_with_token(
        &mut self,
        snapshot: Snapshot,
        serializable: bool,
        txn_token: TxnToken,
    ) -> Result<u64, MvccError> {
        self.register_concurrent_token(
            snapshot,
            serializable,
            txn_token,
            OwnerAllocationDomain::External,
        )
    }

    fn register_concurrent_token(
        &mut self,
        snapshot: Snapshot,
        serializable: bool,
        txn_token: TxnToken,
        allocation_domain: OwnerAllocationDomain,
    ) -> Result<u64, MvccError> {
        self.register_concurrent_token_with_handle(
            snapshot,
            serializable,
            txn_token,
            allocation_domain,
        )
        .map(|(session_id, _)| session_id)
    }

    fn register_concurrent_token_with_handle(
        &mut self,
        snapshot: Snapshot,
        serializable: bool,
        txn_token: TxnToken,
        allocation_domain: OwnerAllocationDomain,
    ) -> Result<(u64, SharedConcurrentHandle), MvccError> {
        if self.active_count() >= MAX_CONCURRENT_WRITERS {
            return Err(MvccError::Busy);
        }
        if self
            .owner_allocation_domain
            .is_some_and(|selected| selected != allocation_domain)
        {
            return Err(MvccError::InvalidState);
        }
        let owner_id = txn_token.id.get();
        if TxnId::new(owner_id).is_none() || owner_id <= self.last_owner_id {
            return Err(MvccError::InvalidState);
        }
        let session_id = self.next_session_id;
        if session_id == 0 || self.contains_active(session_id) {
            return Err(MvccError::InvalidState);
        }
        let next_session_id = session_id.checked_add(1).ok_or(MvccError::TxnIdExhausted)?;

        let handle = if let Some(mut handle) = self.recycled_handles.pop() {
            if let Some(mutex) = Arc::get_mut(&mut handle) {
                mutex.get_mut().reset_for_new_transaction_with_isolation(
                    snapshot,
                    txn_token,
                    serializable,
                );
            } else {
                handle.lock().reset_for_new_transaction_with_isolation(
                    snapshot,
                    txn_token,
                    serializable,
                );
            }
            handle
        } else {
            Arc::new(Mutex::new(ConcurrentHandle::new_with_isolation(
                snapshot,
                txn_token,
                serializable,
            )))
        };
        let returned_handle = Arc::clone(&handle);
        self.next_session_id = next_session_id;
        self.last_owner_id = owner_id;
        self.owner_allocation_domain = Some(allocation_domain);
        let newly_registered = if self.active.is_empty() {
            if let Some((prev_id, prev_handle, prev_high)) = self.single_active.take() {
                self.active.insert(prev_id, (prev_handle, prev_high));
                self.active
                    .insert(session_id, (handle, snapshot.high))
                    .is_none()
            } else {
                self.single_active = Some((session_id, handle, snapshot.high));
                true
            }
        } else {
            self.active
                .insert(session_id, (handle, snapshot.high))
                .is_none()
        };
        self.publish_active_session_count();
        self.increment_gc_horizon_count(snapshot.high);
        if newly_registered && !fsqlite_observability::metrics::metrics_disabled() {
            fsqlite_observability::metrics::global()
                .active_writers
                .inc();
        }
        Ok((session_id, returned_handle))
    }

    /// Returns an iterator over all active handles (for SSI validation).
    pub fn iter_active(&self) -> impl Iterator<Item = (u64, SharedConcurrentHandle)> + '_ {
        self.single_active
            .iter()
            .map(|(id, handle, _)| (*id, Arc::clone(handle)))
            .chain(
                self.active
                    .iter()
                    .map(|(&id, (handle, _))| (id, Arc::clone(handle))),
            )
    }

    /// Build the immutable active-session image selected by Track E3's RCU
    /// publication mapping.
    ///
    /// This surfaces the active transaction snapshot table as sorted
    /// `(session_id, snapshot_high)` pairs plus the current GC horizon, leaving
    /// the per-session mutable leaves in the existing handle objects.
    #[must_use]
    pub fn active_snapshot_entries(&self) -> smallvec::SmallVec<[ActiveTxnSnapshotEntry; 8]> {
        if let Some((session_id, _, snapshot_high)) = self.single_active.as_ref() {
            let mut entries = smallvec::SmallVec::new();
            entries.push(ActiveTxnSnapshotEntry {
                session_id: *session_id,
                snapshot_high: *snapshot_high,
            });
            return entries;
        }
        let mut entries = self
            .active
            .iter()
            .map(
                |(&session_id, &(_, snapshot_high))| ActiveTxnSnapshotEntry {
                    session_id,
                    snapshot_high,
                },
            )
            .collect::<smallvec::SmallVec<[ActiveTxnSnapshotEntry; 8]>>();
        entries.sort_unstable_by_key(|entry| entry.session_id);
        entries
    }

    /// Publish the current active-session image through the E3.3 RCU/QSBR
    /// prototype without changing the current registry ownership model.
    pub fn publish_active_snapshot_prototype(
        &self,
        table: &RcuActiveTxnSnapshotTable,
        handle: &QsbrHandle<'_>,
    ) {
        let entries = self.active_snapshot_entries();
        table.publish(entries.as_slice(), self.gc_horizon(), handle);
    }

    /// Look up a shared concurrent handle by session id.
    #[must_use]
    pub fn handle(&self, session_id: u64) -> Option<SharedConcurrentHandle> {
        self.active_handle(session_id).map(Arc::clone)
    }

    /// Lock a concurrent handle by session id.
    #[must_use]
    pub fn get(&self, session_id: u64) -> Option<MutexGuard<'_, ConcurrentHandle>> {
        self.active_handle(session_id).map(|handle| handle.lock())
    }

    /// Lock a concurrent handle by session id for mutation.
    pub fn get_mut(&self, session_id: u64) -> Option<MutexGuard<'_, ConcurrentHandle>> {
        self.active_handle(session_id).map(|handle| handle.lock())
    }

    /// Remove a session (after commit or abort).
    pub fn remove(&mut self, session_id: u64) -> Option<SharedConcurrentHandle> {
        let (handle, snapshot_high) = if let Some((id, _, _)) = self.single_active.as_ref() {
            if *id != session_id {
                return None;
            }
            let (_, handle, snapshot_high) = self.single_active.take()?;
            (handle, snapshot_high)
        } else {
            self.active.remove(&session_id)?
        };
        self.publish_active_session_count();
        if !fsqlite_observability::metrics::metrics_disabled() {
            fsqlite_observability::metrics::global()
                .active_writers
                .dec();
        }
        self.decrement_gc_horizon_count(snapshot_high);
        Some(handle)
    }

    /// Remove a session and recycle its handle when the caller no longer
    /// needs to inspect it.
    pub fn remove_and_recycle(&mut self, session_id: u64) -> bool {
        self.remove(session_id)
            .map(|handle| self.recycle_handle(handle))
            .is_some()
    }

    /// Return an idle handle to the local recycle pool when no other strong
    /// references remain.
    pub fn recycle_handle(&mut self, handle: SharedConcurrentHandle) {
        const MAX_RECYCLED_HANDLES: usize = 8;
        if self.recycled_handles.len() >= MAX_RECYCLED_HANDLES || Arc::strong_count(&handle) != 1 {
            return;
        }
        self.recycled_handles.push(handle);
    }

    fn can_use_uncontended_prepare_fast_path(&self, session_id: u64, begin_seq: CommitSeq) -> bool {
        self.active_count() == 1
            && self.contains_active(session_id)
            && self.committed_history_is_at_or_before(begin_seq)
    }

    fn can_use_uncontended_finalize_fast_path(
        &self,
        session_id: u64,
        begin_seq: CommitSeq,
    ) -> bool {
        (self.active_count() == 0 || (self.active_count() == 1 && self.contains_active(session_id)))
            && self.committed_history_is_at_or_before(begin_seq)
    }

    /// Whether every committed-history entry committed at or before
    /// `begin_seq`.
    ///
    /// bd-i0tn6: history is appended in publication order. Once physical
    /// commits run outside the registry guard, two commits can publish in the
    /// opposite order of their commit sequences, so the last entry is not
    /// necessarily the newest and every entry is checked. When this is asked
    /// (one active session) pruning has already dropped everything at or
    /// below the horizon, so the scan stops at the first retained entry.
    fn committed_history_is_at_or_before(&self, begin_seq: CommitSeq) -> bool {
        self.committed_readers
            .iter()
            .all(|reader| reader.commit_seq <= begin_seq)
            && self
                .committed_writers
                .iter()
                .all(|writer| writer.commit_seq <= begin_seq)
    }

    /// bd-i0tn6: record that `session_id` passed commit validation and that
    /// its physical commit may now run without the registry guard.
    ///
    /// Until the session publishes ([`finalize_prepared_concurrent_commit_with_ssi`])
    /// or aborts, [`Self::pending_publication_blocks`] holds back any later
    /// validator whose read or write set could form an SSI rw-antidependency
    /// with it. Called under the registry guard right after a successful plan.
    /// Session ids are never reused and owner ids strictly increase, so the
    /// token check is an exact-identity receipt: a mismatch changes nothing.
    /// The returned lease clears the mark when it ends (see
    /// [`PublicationPendingLease`]); the caller withdraws it right before it
    /// publishes and drops it on any path that does not publish.
    ///
    /// # Errors
    ///
    /// `InvalidState` when the session is missing, no longer active, already
    /// pending publication, or owned by a different transaction token.
    pub fn mark_publication_pending(
        &mut self,
        session_id: u64,
        txn_token: TxnToken,
    ) -> Result<PublicationPendingLease, MvccError> {
        let handle = self
            .active_handle(session_id)
            .map(Arc::clone)
            .ok_or(MvccError::InvalidState)?;
        {
            let mut guard = handle.lock();
            // Dropping a lease clears the fence for this token. A second
            // live owner could therefore expose the first writer too soon.
            if !guard.is_active()
                || guard.is_publication_pending()
                || !same_txn_identity(guard.txn_token(), txn_token)
            {
                return Err(MvccError::InvalidState);
            }
            guard.publication_pending = true;
        }
        if !self.pending_publication_sessions.contains(&session_id) {
            self.pending_publication_sessions.push(session_id);
        }
        Ok(PublicationPendingLease {
            handle,
            txn_token,
            publishes: false,
        })
    }

    /// Drop pending-publication entries whose session has published, aborted
    /// or left the registry.
    fn retain_pending_publications(&mut self) {
        if self.pending_publication_sessions.is_empty() {
            return;
        }
        let single_active = &self.single_active;
        let active = &self.active;
        self.pending_publication_sessions.retain(|session_id| {
            let handle = if let Some((id, handle, _)) = single_active.as_ref() {
                (*id == *session_id).then_some(handle)
            } else {
                active.get(session_id).map(|(handle, _)| handle)
            };
            handle.is_some_and(|handle| {
                let handle = handle.lock();
                handle.is_active() && handle.is_publication_pending()
            })
        });
    }

    /// bd-i0tn6: whether any session other than `except` has passed commit
    /// validation and not yet published or aborted.
    ///
    /// A schema change must not validate in that window: its snapshot can
    /// miss rows the pending commit is about to publish.
    pub fn has_pending_publication(&mut self, except: Option<u64>) -> bool {
        self.retain_pending_publications();
        self.pending_publication_sessions
            .iter()
            .any(|&session_id| Some(session_id) != except)
    }

    /// bd-i0tn6: whether `session_id` must wait for a pending publication
    /// before it validates.
    ///
    /// A session whose commit is pending publication already made its SSI
    /// decision; it can neither abort nor learn a new edge. A later validator
    /// that could form an rw-antidependency with it (its writes against the
    /// pending session's reads, or its reads against the pending session's
    /// writes) must therefore wait until that session publishes, after which
    /// the ordinary committed-history checks apply, exactly as when the
    /// registry guard covered the physical commit. The test is the page-level
    /// candidate relation SSI edge discovery itself starts from, with no
    /// commit-sequence window, so it is a superset of every precise edge.
    /// Write-write overlap cannot arise here: the pending session keeps its
    /// page locks until it publishes.
    #[must_use]
    pub fn pending_publication_blocks(&mut self, session_id: u64) -> bool {
        self.retain_pending_publications();
        if self
            .pending_publication_sessions
            .iter()
            .all(|&pending| pending == session_id)
        {
            return false;
        }
        let Some((token, summaries)) = self
            .get(session_id)
            .map(|mut handle| (handle.token(), handle.witness_summaries()))
        else {
            return false;
        };
        // Each pending peer is tested under its own handle lock and the scan
        // stops at the first candidate (bd-i0tn6 lever 4); no view vector and
        // no candidate index.
        let unbounded = CommitSeq::new(u64::MAX);
        self.pending_publication_sessions
            .iter()
            .filter(|&&pending| pending != session_id)
            .filter_map(|&pending| self.active_handle(pending))
            .any(|handle| {
                let mut guard = handle.lock();
                let view = HandleView::new(&mut guard);
                view.is_edge_peer_of(token, unbounded)
                    && (view.may_have_read(&summaries.write)
                        || view.may_have_written(&summaries.read))
            })
    }

    /// Prune committed SSI history that cannot overlap any active transaction.
    ///
    /// Runs at every commit exit of finalize. The retained set is exactly the
    /// entries committed after the retention horizon (the DRO pivot decision
    /// reads its size); bd-i0tn6 made the index upkeep proportional to the
    /// entries removed instead of rebuilding every index from every retained
    /// entry.
    fn prune_committed_conflict_history(&mut self) {
        if self.committed_readers.is_empty() && self.committed_writers.is_empty() {
            return;
        }
        let horizon = self.history_retention_horizon();
        self.prune_committed_conflict_history_at(horizon);
    }

    /// Push the committed-history records of a transaction finalize has just
    /// marked committed, then prune (bd-zc8di). A side with no keys has no
    /// record. The retention horizon is computed once, after finalize marked
    /// the committing handle and any pivot, and the prune reuses it; a record
    /// that prune would drop at once (no horizon, or committed at or below
    /// it) is not built.
    fn push_finalized_history_then_prune(&mut self, finalized: &FinalizedHistory<'_>) {
        if finalized.read_keys.is_empty() && finalized.write_keys.is_empty() {
            self.prune_committed_conflict_history();
            return;
        }
        let horizon = self.history_retention_horizon();
        if horizon.is_some_and(|horizon| finalized.commit_seq > horizon) {
            if !finalized.read_keys.is_empty() {
                self.committed_readers.push_summarized(
                    CommittedReaderInfo {
                        token: finalized.token,
                        begin_seq: finalized.begin_seq,
                        commit_seq: finalized.commit_seq,
                        had_in_rw: finalized.had_in_rw,
                        keys: finalized.read_keys.to_vec(),
                    },
                    finalized.read_key_summary.clone(),
                );
            }
            if !finalized.write_keys.is_empty() {
                self.committed_writers.push_summarized(
                    CommittedWriterInfo {
                        token: finalized.token,
                        commit_seq: finalized.commit_seq,
                        had_out_rw: finalized.had_out_rw,
                        keys: finalized.write_keys.to_vec(),
                    },
                    finalized.write_key_summary.clone(),
                );
            }
        }
        self.prune_committed_conflict_history_at(horizon);
    }

    /// [`Self::prune_committed_conflict_history`] at `horizon`, which is
    /// [`Self::history_retention_horizon`] as of the last change to the
    /// active handles.
    fn prune_committed_conflict_history_at(&mut self, horizon: Option<CommitSeq>) {
        if self.committed_readers.is_empty() && self.committed_writers.is_empty() {
            return;
        }
        let Some(min_active_begin) = horizon else {
            self.committed_readers.clear();
            self.committed_writers.clear();
            return;
        };
        self.committed_readers.prune_at_or_before(min_active_begin);
        self.committed_writers.prune_at_or_before(min_active_begin);

        // C7 (bd-l9k8e.7): Safety bound for SSI history memory.
        // Reduced from 16384 to 4096 for tighter memory control.
        // Each entry is ~128 bytes, so 4096 entries = ~512KB max SSI history.
        const MAX_HISTORY_ENTRIES: usize = 4096;
        while self.committed_readers.len() + self.committed_writers.len() > MAX_HISTORY_ENTRIES {
            // Find the oldest active transaction and mark it for abort to unpin the horizon.
            let mut oldest_id = None;
            let mut oldest_seq = CommitSeq::new(u64::MAX);
            for (id, handle) in self.iter_active_handles() {
                let handle = handle.lock();
                if handle.is_active()
                    && !handle.is_marked_for_abort()
                    && handle.snapshot.high < oldest_seq
                {
                    oldest_seq = handle.snapshot.high;
                    oldest_id = Some(id);
                }
            }

            if let Some(id) = oldest_id {
                tracing::warn!(
                    session_id = id,
                    snapshot_high = oldest_seq.get(),
                    "prune_committed_conflict_history: marking long-running transaction for abort due to SSI history limit"
                );
                if let Some(handle) = self.active_handle(id) {
                    let handle = handle.lock();
                    handle.set_marked_for_abort(true);
                }

                // Recompute the retained-history horizon and prune again now
                // that the oldest transaction is doomed to abort.
                let new_horizon = self
                    .history_retention_horizon()
                    .unwrap_or(CommitSeq::new(u64::MAX));
                self.committed_readers.prune_at_or_before(new_horizon);
                self.committed_writers.prune_at_or_before(new_horizon);
            } else {
                // If we couldn't find an active transaction to abort (should be impossible if
                // history is bounded by active transactions), just clear everything.
                tracing::warn!("prune_committed_conflict_history: forced to clear SSI history");
                self.committed_readers.clear();
                self.committed_writers.clear();
                break;
            }
        }

        // C7 (bd-l9k8e.7): Log SSI history size for observability.
        let reader_count = self.committed_readers.len();
        let writer_count = self.committed_writers.len();
        if reader_count + writer_count > 0 {
            tracing::debug!(
                reader_entries = reader_count,
                writer_entries = writer_count,
                total = reader_count + writer_count,
                active_txns = self.active_count(),
                "ssi_history_status"
            );
        }
    }

    fn increment_gc_horizon_count(&mut self, snapshot_high: CommitSeq) {
        if !self.gc_horizon_counts.is_empty() {
            *self.gc_horizon_counts.entry(snapshot_high).or_default() += 1;
            return;
        }
        match self.single_gc_horizon {
            None => {
                self.single_gc_horizon = Some((snapshot_high, 1));
            }
            Some((existing, count)) if existing == snapshot_high => {
                self.single_gc_horizon = Some((existing, count + 1));
            }
            Some((existing, count)) => {
                self.single_gc_horizon = None;
                self.gc_horizon_counts.insert(existing, count);
                self.gc_horizon_counts.insert(snapshot_high, 1);
            }
        }
    }

    fn decrement_gc_horizon_count(&mut self, snapshot_high: CommitSeq) {
        if let Some((existing, count)) = self.single_gc_horizon {
            if existing == snapshot_high {
                self.single_gc_horizon = (count > 1).then_some((existing, count - 1));
                return;
            }
            debug_assert!(
                false,
                "missing gc-horizon count for snapshot.high={} (single slot holds {})",
                snapshot_high.get(),
                existing.get()
            );
            return;
        }
        let Some(count) = self.gc_horizon_counts.get_mut(&snapshot_high) else {
            debug_assert!(
                false,
                "missing gc-horizon count for snapshot.high={}",
                snapshot_high.get()
            );
            return;
        };
        let should_remove = if *count == 1 {
            true
        } else {
            *count -= 1;
            false
        };
        if should_remove {
            self.gc_horizon_counts.remove(&snapshot_high);
        }
    }

    fn committed_reader_candidates(
        &self,
        committing_txn: TxnToken,
        committing_begin_seq: CommitSeq,
        committing_commit_seq: CommitSeq,
        write_key_summary: &WitnessKeySummary,
    ) -> Vec<CommittedReaderInfo> {
        if self.committed_readers.is_empty() {
            return Vec::new();
        }
        let committing_begin = committing_begin_seq.get();
        let committing_end = committing_commit_seq.get();
        self.committed_readers
            .candidates(write_key_summary)
            .into_iter()
            .filter(|reader| {
                !same_txn_identity(reader.token, committing_txn)
                    && committing_begin < reader.commit_seq.get()
                    && reader.begin_seq.get() < committing_end
            })
            .cloned()
            .collect()
    }

    fn committed_writer_candidates(
        &self,
        committing_txn: TxnToken,
        committing_begin_seq: CommitSeq,
        _committing_commit_seq: CommitSeq,
        read_key_summary: &WitnessKeySummary,
    ) -> Vec<CommittedWriterInfo> {
        if self.committed_writers.is_empty() {
            return Vec::new();
        }
        let committing_begin = committing_begin_seq.get();
        self.committed_writers
            .candidates(read_key_summary)
            .into_iter()
            .filter(|writer| {
                !same_txn_identity(writer.token, committing_txn)
                    && committing_begin < writer.commit_seq.get()
            })
            .cloned()
            .collect()
    }

    /// Compute the GC horizon: the minimum `snapshot.high` across all active
    /// concurrent transactions.
    ///
    /// Versions with `commit_seq <= horizon` that are superseded by a newer
    /// version are safe to reclaim (no active snapshot can see them).
    ///
    /// Returns `None` if no active transactions exist (caller should use the
    /// current commit_seq as the horizon, meaning all old versions can be pruned
    /// except the latest).
    #[must_use]
    pub fn gc_horizon(&self) -> Option<CommitSeq> {
        if let Some((seq, _)) = self.single_gc_horizon {
            return Some(seq);
        }
        self.gc_horizon_counts.keys().next().copied()
    }

    /// Compute the retention horizon for committed SSI history.
    ///
    /// Unlike page-version GC, committed conflict history only needs to be
    /// retained for active transactions that may still commit. Transactions
    /// already marked for abort still pin MVCC visibility, but they are
    /// excluded here so history can be bounded once they are guaranteed to
    /// fail at commit time.
    #[must_use]
    fn history_retention_horizon(&self) -> Option<CommitSeq> {
        self.iter_active_handles()
            .filter_map(|(_, handle)| {
                let handle = handle.lock();
                (handle.is_active() && !handle.is_marked_for_abort())
                    .then_some(handle.snapshot.high)
            })
            .min()
    }
}

impl Default for ConcurrentRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for ConcurrentRegistry {
    fn drop(&mut self) {
        if !fsqlite_observability::metrics::metrics_disabled() {
            let gauge = &fsqlite_observability::metrics::global().active_writers;
            for _ in 0..self.active_count() {
                gauge.dec();
            }
        }
    }
}

/// Write a page within a concurrent transaction.
///
/// Acquires a page-level lock if not already held, then records the page
/// data in the write set.  Returns an error if the lock is held by another
/// concurrent transaction.
/// Ownership always comes from the handle's token, never its local session key.
pub fn concurrent_prepare_write_page(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    let (holds_lock, was_freed, was_conflict_only, has_staged_write, already_tracked) = handle
        .page_state(page)
        .map_or((false, false, false, false, false), |state| {
            (
                state.held_lock,
                state.is_freed,
                state.is_conflict_only,
                state.has_staged_write,
                state.tracks_write_conflict(),
            )
        });

    if has_staged_write {
        debug_assert!(holds_lock, "staged write pages must retain their page lock");
        debug_assert!(!was_freed, "staged write pages cannot also be marked freed");
        debug_assert!(
            !was_conflict_only,
            "staged write pages cannot also be conflict-only"
        );
        return Ok(());
    }

    if holds_lock && (was_freed || was_conflict_only) {
        let state = handle.ensure_page_state(page);
        state.is_freed = false;
        state.is_conflict_only = false;
        return Ok(());
    }

    if !holds_lock {
        let txn_id = handle.txn_token().id;
        // bd-29qkj: a replay attempt's contention is not public evidence.
        if lock_table
            .try_acquire_observed(page, txn_id, !handle.observation_quiet())
            .is_err()
        {
            handle.remove_page_state_if_empty(page);
            return Err(MvccError::Busy);
        }
    }
    let state = handle.ensure_page_state(page);
    state.held_lock = true;
    state.is_freed = false;
    state.is_conflict_only = false;
    if !already_tracked {
        handle.record_write_witness(fsqlite_types::WitnessKey::Page(page));
    }
    Ok(())
}

fn concurrent_stage_prepared_write_state(
    handle: &mut ConcurrentHandle,
    page: PageNumber,
    data: Option<PageData>,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }

    debug_assert!(
        handle.holds_page_lock(page),
        "prepared page writes must retain their page lock before staging bytes"
    );
    debug_assert!(
        !handle
            .page_state(page)
            .is_some_and(|state| state.is_conflict_only),
        "prepared write staging must clear conflict-only tracking first"
    );
    debug_assert!(
        !handle.page_state(page).is_some_and(|state| state.is_freed),
        "prepared write staging must clear freed-page tracking first"
    );

    let state = handle.ensure_page_state(page);
    state.staged_data = data;
    state.has_staged_write = true;
    Ok(())
}

/// Stage payload bytes for a page that is already prepared for writing.
pub fn concurrent_stage_prepared_write_page(
    handle: &mut ConcurrentHandle,
    page: PageNumber,
    data: PageData,
) -> Result<(), MvccError> {
    concurrent_stage_prepared_write_state(handle, page, Some(data))
}

/// Mark a page as staged for conflict/read-status tracking without copying its bytes.
///
/// This is for upper layers that keep the authoritative same-transaction page
/// image in the pager write-set. The page remains in the MVCC write-conflict
/// surface, but `concurrent_read_page` intentionally returns `None` because
/// MVCC does not own a payload snapshot for marker-only writes.
pub fn concurrent_stage_prepared_write_marker(
    handle: &mut ConcurrentHandle,
    page: PageNumber,
) -> Result<(), MvccError> {
    concurrent_stage_prepared_write_state(handle, page, None)
}

/// Write a page within a concurrent transaction.
///
/// Acquires a page-level lock if not already held, then records the page
/// data in the write set. Returns an error if the lock is held by another
/// concurrent transaction.
pub fn concurrent_write_page(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
    data: PageData,
) -> Result<(), MvccError> {
    concurrent_prepare_write_page(handle, lock_table, page)?;
    concurrent_stage_prepared_write_page(handle, page, data)
}

/// Capture the local concurrent tracking state for a page.
#[must_use]
pub fn concurrent_page_state(handle: &ConcurrentHandle, page: PageNumber) -> ConcurrentPageState {
    let state = handle.page_state(page);
    ConcurrentPageState {
        page,
        staged_data: state.and_then(|state| state.staged_data.clone()),
        had_staged_write: state.is_some_and(|state| state.has_staged_write),
        was_freed: state.is_some_and(|state| state.is_freed),
        was_conflict_only: state.is_some_and(|state| state.is_conflict_only),
        held_lock: state.is_some_and(|state| state.held_lock),
    }
}

/// Return whether a page is tracked only as a synthetic conflict surface.
///
/// This is the predicate-only companion to [`concurrent_page_state`]. Hot
/// cleanup paths use it when they only need the boolean answer, avoiding a
/// full `ConcurrentPageState` construction and possible staged-page clone.
#[must_use]
pub fn concurrent_page_is_synthetic_conflict_only(
    handle: &ConcurrentHandle,
    page: PageNumber,
) -> bool {
    handle
        .page_state(page)
        .is_some_and(|state| state.is_conflict_only && !state.has_staged_write && !state.is_freed)
}

/// Restore a page's local concurrent tracking state after a failed pager write.
pub fn concurrent_restore_page_state(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    state: &ConcurrentPageState,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    let txn_id = handle.txn_token().id;

    {
        let restored = handle.ensure_page_state(state.page);
        restored.staged_data.clone_from(&state.staged_data);
        restored.has_staged_write = state.had_staged_write;
        restored.is_freed = state.was_freed;
        restored.is_conflict_only = state.was_conflict_only;
        restored.held_lock = state.held_lock;
    }

    if !state.held_lock {
        lock_table.release(state.page, txn_id);
    }
    handle.remove_page_state_if_empty(state.page);
    Ok(())
}

/// Clear all local concurrent tracking for a page.
///
/// Upper layers use this when a synthetic conflict surface is no longer part
/// of the transaction's pending commit state. SSI witnesses are intentionally
/// retained as a safe overapproximation.
pub fn concurrent_clear_page_state(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    let txn_id = handle.txn_token().id;

    if let Some(state) = handle.page_state(page)
        && state.held_lock
    {
        lock_table.release(page, txn_id);
    }

    handle.note_savepoint_state_dirty(page);
    handle.invalidate_view_parts();
    handle.page_states.remove(&page);
    Ok(())
}

/// Track a page in the write-conflict surface without staging payload bytes.
pub fn concurrent_track_write_conflict_page(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    let already_tracked = handle.tracks_write_conflict_page(page);
    let holds_lock = handle.holds_page_lock(page);
    if already_tracked && holds_lock {
        debug_assert!(
            holds_lock,
            "tracked conflict pages must retain their page lock"
        );
        return Ok(());
    }
    if holds_lock {
        let state = handle.ensure_page_state(page);
        if !state.has_staged_write && !state.is_freed {
            state.is_conflict_only = true;
        }
        if !already_tracked {
            handle.record_write_witness(fsqlite_types::WitnessKey::Page(page));
        }
        return Ok(());
    }

    let txn_id = handle.txn_token().id;
    if lock_table
        .try_acquire_observed(page, txn_id, !handle.observation_quiet())
        .is_err()
    {
        handle.remove_page_state_if_empty(page);
        return Err(MvccError::Busy);
    }
    let state = handle.ensure_page_state(page);
    state.held_lock = true;
    if !state.has_staged_write && !state.is_freed {
        state.is_conflict_only = true;
    }
    if !already_tracked {
        handle.record_write_witness(fsqlite_types::WitnessKey::Page(page));
    }
    Ok(())
}

/// Record that a page was freed within a concurrent transaction.
///
/// The page remains part of the write-conflict surface even though it no
/// longer has staged payload bytes.
pub fn concurrent_free_page(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    if handle.is_page_freed(page) {
        debug_assert!(
            handle.holds_page_lock(page),
            "freed pages must retain their page lock"
        );
        debug_assert!(
            handle
                .page_state(page)
                .is_none_or(|state| !state.has_staged_write && state.staged_data.is_none()),
            "freed pages cannot retain staged write state"
        );
        return Ok(());
    }
    if handle.holds_page_lock(page) {
        let already_tracked = handle.tracks_write_conflict_page(page);
        let state = handle.ensure_page_state(page);
        state.staged_data = None;
        state.has_staged_write = false;
        state.is_conflict_only = false;
        state.is_freed = true;
        if !already_tracked {
            handle.record_write_witness(fsqlite_types::WitnessKey::Page(page));
        }
        return Ok(());
    }

    let txn_id = handle.txn_token().id;
    let already_tracked = handle.tracks_write_conflict_page(page);
    if lock_table
        .try_acquire_observed(page, txn_id, !handle.observation_quiet())
        .is_err()
    {
        handle.remove_page_state_if_empty(page);
        return Err(MvccError::Busy);
    }
    let state = handle.ensure_page_state(page);
    state.held_lock = true;
    state.staged_data = None;
    state.has_staged_write = false;
    state.is_conflict_only = false;
    state.is_freed = true;
    if !already_tracked {
        handle.record_write_witness(fsqlite_types::WitnessKey::Page(page));
    }
    Ok(())
}

/// Read a page within a concurrent transaction.
///
/// Returns locally staged page bytes when MVCC owns a payload snapshot.
///
/// Marker-only staged writes still participate in write-conflict tracking and
/// [`concurrent_page_read_status`], but return `None` here because their
/// authoritative read-your-writes image lives in the caller's pager write-set.
#[must_use]
pub fn concurrent_read_page(handle: &ConcurrentHandle, page: PageNumber) -> Option<&PageData> {
    handle
        .page_state(page)
        .and_then(|state| state.staged_data.as_ref())
}

/// Whether the page has been freed by this concurrent transaction.
#[must_use]
pub fn concurrent_page_is_freed(handle: &ConcurrentHandle, page: PageNumber) -> bool {
    handle.is_page_freed(page)
}

/// Compound lookup: returns `(is_freed, staged_data)` from a single
/// `page_states` HashMap probe.
///
/// The VDBE hot read path calls `concurrent_page_is_freed` followed by
/// `concurrent_read_page` on every page read, producing two independent
/// lookups on the same key. This helper collapses them into one so read
/// workloads stop paying the double-lookup cost per page.
///
/// `staged_data` is cloned (cheap after first clone because `PageData`
/// lazily promotes to `Arc<[u8]>` on the first clone).
#[must_use]
pub fn concurrent_page_read_state(
    handle: &ConcurrentHandle,
    page: PageNumber,
) -> (bool, Option<PageData>) {
    match handle.page_state(page) {
        Some(state) => (state.is_freed, state.staged_data.clone()),
        None => (false, None),
    }
}

/// Compound status lookup for callers that need write-set visibility without
/// cloning staged page bytes.
#[must_use]
pub fn concurrent_page_read_status(handle: &ConcurrentHandle, page: PageNumber) -> (bool, bool) {
    match handle.page_state(page) {
        Some(state) => (state.is_freed, state.has_staged_write),
        None => (false, false),
    }
}

/// Fast predicate used by read callers to skip compound page-state lookups
/// on read-only transactions (where `page_states` is empty).
#[must_use]
pub fn concurrent_has_page_state(handle: &ConcurrentHandle) -> bool {
    !handle.page_states.is_empty()
}

/// Mark a page as metadata-exempt for MVCC conflict tracking (E3 — bd-wwqen Track E).
///
/// Metadata pages (e.g., page 1 with freelist metadata) are still written but
/// don't participate in first-committer-wins conflict detection. This eliminates
/// false conflicts when disjoint inserts both update structural metadata on the
/// same page (e.g., both bump the freelist pointer on page 1).
///
/// # Safety Guarantee
///
/// The page is still locked and written — only conflict *detection* is skipped.
/// The caller must ensure that concurrent modifications to metadata pages are
/// semantically safe (e.g., freelist operations are commutative).
///
/// # Use Cases
///
/// - Page 1 freelist metadata updates during INSERT
/// - Private page allocation counters that reconcile at commit
/// - Structural B-tree metadata that can be merged safely
pub fn concurrent_mark_metadata_exempt(handle: &mut ConcurrentHandle, page: PageNumber) {
    handle.note_savepoint_state_dirty(page);
    // An exempt page leaves the tracked write-conflict set.
    handle.invalidate_view_parts();
    if let Some(state) = handle.page_states.get_mut(&page) {
        state.metadata_exempt = true;
    }
}

/// Check if a page is marked as metadata-exempt.
#[must_use]
pub fn concurrent_is_metadata_exempt(handle: &ConcurrentHandle, page: PageNumber) -> bool {
    handle
        .page_state(page)
        .is_some_and(|state| state.metadata_exempt)
}

/// Write a page and mark it as metadata-exempt for MVCC conflict tracking.
///
/// This is a convenience function combining `concurrent_write_page` with
/// `concurrent_mark_metadata_exempt`. Use this for freelist/structural metadata
/// pages that should not trigger FCW conflicts with disjoint operations.
pub fn concurrent_write_metadata_page(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    page: PageNumber,
    data: PageData,
) -> Result<(), MvccError> {
    concurrent_write_page(handle, lock_table, page, data)?;
    concurrent_mark_metadata_exempt(handle, page);
    Ok(())
}

/// Record a metadata page read without SSI tracking (E4 — bd-wwqen Track E).
///
/// Page 1 (database header with freelist metadata) is read by every transaction
/// that allocates pages. Tracking these reads in the SSI SIREAD set causes
/// massive false rw-antidependency conflicts between disjoint inserts.
///
/// By calling this function instead of the normal read tracking, the read
/// is not registered in the SIREAD set and won't trigger conflicts with
/// concurrent writers to page 1.
///
/// # Use Cases
///
/// - Reading freelist metadata from page 1 during page allocation
/// - Reading structural B-tree metadata that doesn't affect user data semantics
///
/// # Safety
///
/// Safe because freelist reads are commutative: multiple transactions can
/// read the freelist, allocate different pages, and commit without conflict.
pub fn concurrent_record_metadata_read(handle: &mut ConcurrentHandle, page: PageNumber) {
    handle.record_metadata_read(page);
}

/// Validate the write set against the commit index using first-committer-wins.
///
/// For each page in the write set, checks whether any other transaction
/// committed a newer version since the snapshot was established.  If so,
/// the conflicting pages and the authoritative commit sequence are returned.
pub fn validate_first_committer_wins(
    handle: &ConcurrentHandle,
    commit_index: &CommitIndex,
) -> FcwResult {
    let default_domain = fsqlite_btree::process_default_conflict_topology_domain();
    validate_first_committer_wins_in_domain(handle, commit_index, default_domain.as_ref())
}

/// Inspect write-set pages that have drifted past their FCW baseline without
/// aborting the handle or recording conflict heat.
#[must_use]
pub fn peek_fcw_conflicts(
    handle: &ConcurrentHandle,
    commit_index: &CommitIndex,
) -> Vec<(PageNumber, CommitSeq)> {
    let snapshot_seq = handle.snapshot.high;
    let mut conflicts = Vec::new();
    for page in handle.tracked_write_conflict_pages_iter() {
        let baseline = handle.merged_base_seq(page).unwrap_or(snapshot_seq);
        if let Some(committed_seq) = commit_index.latest(page)
            && committed_seq > baseline
        {
            conflicts.push((page, committed_seq));
        }
    }
    conflicts.sort_unstable_by_key(|(page, _)| *page);
    conflicts
}

/// Validate the write set against the commit index using first-committer-wins,
/// recording conflict heat into the provided database-owned topology domain.
pub fn validate_first_committer_wins_in_domain(
    handle: &ConcurrentHandle,
    commit_index: &CommitIndex,
    conflict_topology_domain: &fsqlite_btree::ConflictTopologyDomain,
) -> FcwResult {
    let snapshot_seq = handle.snapshot.high;
    let mut conflicting_pages = smallvec::SmallVec::<[PageNumber; 8]>::new();
    let mut max_conflicting_seq = CommitSeq::ZERO;

    for page in handle.tracked_write_conflict_pages_iter() {
        let baseline = handle.merged_base_seq(page).unwrap_or(snapshot_seq);
        if let Some(committed_seq) = commit_index.latest(page)
            && committed_seq > baseline
        {
            conflicting_pages.push(page);
            if committed_seq > max_conflicting_seq {
                max_conflicting_seq = committed_seq;
            }
        }
    }

    if conflicting_pages.is_empty() {
        tracing::debug!(
            write_set_size = handle.write_set_len(),
            snapshot_seq = snapshot_seq.get(),
            "fcw_validation: clean (no base drift)"
        );
        FcwResult::Clean
    } else {
        if conflict_topology_domain.policy_enabled() {
            let _updated =
                conflict_topology_domain.record_heat_batch(conflicting_pages.iter().copied(), 1, 2);
        }
        tracing::warn!(
            conflicting_page_count = conflicting_pages.len(),
            max_conflicting_seq = max_conflicting_seq.get(),
            snapshot_seq = snapshot_seq.get(),
            "fcw_validation: base drift detected"
        );
        FcwResult::Conflict {
            conflicting_pages: conflicting_pages.into_vec(),
            conflicting_commit_seq: max_conflicting_seq,
        }
    }
}

fn release_tracked_page_locks(
    lock_table: &InProcessPageLockTable,
    handle: &ConcurrentHandle,
    txn_id: TxnId,
) {
    lock_table.release_set(handle.held_lock_pages_iter(), txn_id);
}

fn finalize_prepared_session_state(
    registry: &ConcurrentRegistry,
    session_id: u64,
    has_in_rw: bool,
    has_out_rw: bool,
    finalize_path: &'static str,
) {
    if let Some(mut handle) = registry.get_mut(session_id) {
        if handle.is_active() {
            handle.has_in_rw.set(has_in_rw);
            handle.has_out_rw.set(has_out_rw);
            handle.mark_committed();
        } else {
            tracing::warn!(
                session_id,
                finalize_path,
                "finalize_prepared_concurrent_commit_with_ssi: session inactive during finalize; applying commit-index/lock-table side effects"
            );
        }
    } else {
        tracing::warn!(
            session_id,
            finalize_path,
            "finalize_prepared_concurrent_commit_with_ssi: session missing during finalize; applying commit-index/lock-table side effects"
        );
    }
}

fn merge_unique_incoming_edges(
    incoming_edges: &mut Vec<DiscoveredEdge>,
    seen_sources: &mut HashSet<TxnToken>,
    discovered_edges: impl IntoIterator<Item = DiscoveredEdge>,
) {
    for edge in discovered_edges {
        if seen_sources.insert(edge.from) {
            incoming_edges.push(edge);
        }
    }
}

fn merge_unique_outgoing_edges(
    outgoing_edges: &mut Vec<DiscoveredEdge>,
    seen_targets: &mut HashSet<TxnToken>,
    discovered_edges: impl IntoIterator<Item = DiscoveredEdge>,
) {
    for edge in discovered_edges {
        if seen_targets.insert(edge.to) {
            outgoing_edges.push(edge);
        }
    }
}

/// SSI validation result for concurrent commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SsiResult {
    /// SSI validation passed.
    Clean,
    /// SSI validation failed — dangerous structure detected.
    Abort { reason: SsiAbortReason },
}

/// Inline page-set buffer for [`PreparedConcurrentCommit`] (bd-oidt7).
///
/// Inline capacity 4 matches `size_of::<Vec<PageNumber>>()` (24 bytes), so
/// `PreparedConcurrentCommit` does not grow when moved through the commit
/// pipeline while single-row and small multi-page transactions avoid heap
/// allocation and spill transparently above 4 pages.
const PREPARED_PAGE_SET_INLINE_CAP: usize = 4;
type PreparedPageSet = smallvec::SmallVec<[PageNumber; PREPARED_PAGE_SET_INLINE_CAP]>;

// On 32-bit targets the inline buffer (16 bytes) outgrows a 12-byte `Vec`;
// the layout claim above is about the 64-bit hosts the commit path runs on.
#[cfg(target_pointer_width = "64")]
const _: () =
    assert!(std::mem::size_of::<PreparedPageSet>() == std::mem::size_of::<Vec<PageNumber>>());
const _: () = assert!(
    std::mem::size_of::<Option<Vec<PageNumber>>>() == std::mem::size_of::<Vec<PageNumber>>()
);

/// Prepared concurrent commit plan produced by SSI validation.
///
/// This captures the pre-commit validation result without publishing commit
/// side effects. Callers should run physical pager commit first, then pass
/// this plan to [`finalize_prepared_concurrent_commit_with_ssi`] to publish
/// conflict history and edge propagation. `planned_commit_seq` is an
/// optimistic planning frontier, not necessarily the final published commit
/// sequence if another commit slips in between prepare and finalize.
#[allow(clippy::struct_excessive_bools)]
#[derive(Debug, Clone)]
pub struct PreparedConcurrentCommit {
    session_id: u64,
    planned_commit_seq: CommitSeq,
    txn_token: TxnToken,
    begin_seq: CommitSeq,
    read_keys: Vec<WitnessKey>,
    read_key_summary: SharedWitnessKeySummary,
    write_keys: Vec<WitnessKey>,
    write_key_summary: SharedWitnessKeySummary,
    write_set_pages: PreparedPageSet,
    /// `None` when the held-lock set equals `write_set_pages` (the common case).
    distinct_held_lock_pages: Option<Vec<PageNumber>>,
    has_in_rw: bool,
    has_out_rw: bool,
    incoming_edges: Vec<DiscoveredEdge>,
    outgoing_edges: Vec<DiscoveredEdge>,
    dro_t3_decision: Option<crate::ssi_abort_policy::DroHotPathDecision>,
    used_uncontended_prepare_fast_path: bool,
    used_candidate_free_prepare_fast_path: bool,
}

impl PreparedConcurrentCommit {
    #[must_use]
    pub const fn session_id(&self) -> u64 {
        self.session_id
    }

    #[must_use]
    pub const fn planned_commit_seq(&self) -> CommitSeq {
        self.planned_commit_seq
    }

    #[must_use]
    pub const fn txn_token(&self) -> TxnToken {
        self.txn_token
    }

    #[must_use]
    pub const fn begin_seq(&self) -> CommitSeq {
        self.begin_seq
    }

    #[must_use]
    pub const fn has_in_rw(&self) -> bool {
        self.has_in_rw
    }

    #[must_use]
    pub const fn has_out_rw(&self) -> bool {
        self.has_out_rw
    }

    #[must_use]
    pub const fn used_uncontended_prepare_fast_path(&self) -> bool {
        self.used_uncontended_prepare_fast_path
    }

    #[must_use]
    pub const fn used_candidate_free_prepare_fast_path(&self) -> bool {
        self.used_candidate_free_prepare_fast_path
    }

    #[must_use]
    pub fn read_keys(&self) -> &[WitnessKey] {
        &self.read_keys
    }

    #[must_use]
    pub fn write_keys(&self) -> &[WitnessKey] {
        &self.write_keys
    }

    #[must_use]
    pub fn read_pages(&self) -> Vec<PageNumber> {
        self.read_key_summary.pages.clone()
    }

    #[inline]
    #[must_use]
    pub fn write_set_pages(&self) -> &[PageNumber] {
        &self.write_set_pages
    }

    #[inline]
    #[must_use]
    pub fn held_lock_pages(&self) -> &[PageNumber] {
        self.distinct_held_lock_pages
            .as_deref()
            .unwrap_or(&self.write_set_pages)
    }

    #[must_use]
    pub fn conflicting_txns(&self) -> Vec<TxnToken> {
        let mut txns = self
            .incoming_edges
            .iter()
            .map(|edge| edge.from)
            .chain(self.outgoing_edges.iter().map(|edge| edge.to))
            .collect::<Vec<_>>();
        txns.sort_by(|left, right| {
            left.id
                .get()
                .cmp(&right.id.get())
                .then_with(|| left.epoch.get().cmp(&right.epoch.get()))
        });
        txns.dedup();
        txns
    }

    #[must_use]
    pub fn conflict_pages(&self) -> Vec<PageNumber> {
        let mut pages = self
            .incoming_edges
            .iter()
            .chain(self.outgoing_edges.iter())
            .filter_map(|edge| witness_key_page(&edge.overlap_key))
            .collect::<Vec<_>>();
        if pages.is_empty() {
            pages.extend(self.write_set_pages.iter().copied());
        }
        pages.sort_unstable();
        pages.dedup();
        pages
    }

    #[must_use]
    pub const fn dro_t3_decision(&self) -> Option<crate::ssi_abort_policy::DroHotPathDecision> {
        self.dro_t3_decision
    }
}

/// Snapshot of one active transaction used during SSI edge discovery.
#[derive(Debug, Clone, Copy, Default)]
struct HandleViewFlags(u8);

impl HandleViewFlags {
    const ACTIVE: u8 = 1 << 0;
    const GLOBAL_READ_WITNESSES: u8 = 1 << 1;
    const GLOBAL_WRITE_WITNESSES: u8 = 1 << 2;

    fn from_handle(handle: &ConcurrentHandle) -> Self {
        let mut bits = 0;
        if handle.is_active() {
            bits |= Self::ACTIVE;
        }
        if handle.has_global_read_witnesses() {
            bits |= Self::GLOBAL_READ_WITNESSES;
        }
        if handle.has_global_write_witnesses() {
            bits |= Self::GLOBAL_WRITE_WITNESSES;
        }
        Self(bits)
    }

    const fn contains(self, flag: u8) -> bool {
        self.0 & flag != 0
    }

    const fn is_active(self) -> bool {
        self.contains(Self::ACTIVE)
    }

    const fn has_global_read_witnesses(self) -> bool {
        self.contains(Self::GLOBAL_READ_WITNESSES)
    }

    const fn has_global_write_witnesses(self) -> bool {
        self.contains(Self::GLOBAL_WRITE_WITNESSES)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
struct ExactCellWitness {
    btree_root: PageNumber,
    leaf_page: PageNumber,
    tag: u64,
}

impl ExactCellWitness {
    const fn new(btree_root: PageNumber, leaf_page: PageNumber, tag: u64) -> Self {
        Self {
            btree_root,
            leaf_page,
            tag,
        }
    }

    const fn exact_key(self) -> (PageNumber, u64) {
        (self.btree_root, self.tag)
    }
}

/// One validation's view of an active handle: identity, flags and rw bits read
/// fresh, plus the witness-derived page sets shared through the handle's
/// cache (bd-i0tn6). Field access goes through `Deref` to the parts.
struct HandleView {
    token: TxnToken,
    begin_seq: CommitSeq,
    flags: HandleViewFlags,
    parts: Arc<HandleViewParts>,
    has_in_rw: Cell<bool>,
    has_out_rw: Cell<bool>,
}

/// The witness-derived page sets of a [`HandleView`]: a pure function of the
/// handle's read/write witnesses and tracked write-conflict pages, so one
/// build serves every validation until one of those changes.
#[derive(Debug, PartialEq, Eq)]
struct HandleViewParts {
    // Sorted, dedup'd page sets queried via `binary_search`. Storing these
    // as `HashSet<PageNumber>` (default `RandomState` hasher) cost
    // SipHash13 on every insert + every overlap probe — `HandleView::new`
    // showed 0.10% MT8 self-time as the residual SSI hot path, dominated
    // by the six-HashSet build. The summaries handed to us by
    // `summarize_witness_keys` are already sorted+dedup'd, so the page
    // fields move in directly without a re-sort.
    read_pages: Vec<PageNumber>,
    read_page_witness_pages: Vec<PageNumber>,
    read_exact_cells: Vec<(PageNumber, u64)>,
    /// Whether `read_page_witness_pages` holds the root of a key-range read.
    reads_key_range: bool,
    write_pages: Vec<PageNumber>,
    write_page_witness_pages: Vec<PageNumber>,
    write_exact_cells: Vec<(PageNumber, u64)>,
    /// `write_pages` without the b-tree roots that only cell writes name: a
    /// cell write changes its leaf, not the root above it.
    write_changed_pages: Vec<PageNumber>,
}

impl std::ops::Deref for HandleView {
    type Target = HandleViewParts;

    fn deref(&self) -> &HandleViewParts {
        &self.parts
    }
}

impl HandleView {
    /// The view validation and publication take of `handle`, sharing the
    /// handle's cached parts when nothing changed since they were built.
    fn new(handle: &mut ConcurrentHandle) -> Self {
        Self {
            token: handle.token(),
            begin_seq: handle.begin_seq(),
            flags: HandleViewFlags::from_handle(handle),
            parts: handle.view_parts(),
            has_in_rw: Cell::new(handle.has_in_rw()),
            has_out_rw: Cell::new(handle.has_out_rw()),
        }
    }

    const fn is_currently_active(&self) -> bool {
        self.flags.is_active()
    }

    fn has_read_witnesses(&self) -> bool {
        !self.read_pages.is_empty() || self.has_global_read_witnesses()
    }

    fn has_write_witnesses(&self) -> bool {
        !self.write_pages.is_empty() || self.has_global_write_witnesses()
    }

    const fn has_global_read_witnesses(&self) -> bool {
        self.flags.has_global_read_witnesses()
    }

    const fn has_global_write_witnesses(&self) -> bool {
        self.flags.has_global_write_witnesses()
    }

    /// Whether this peer may have read something that a committer whose
    /// writes `write_summary` describes wrote: an incoming rw-antidependency
    /// candidate. The rules are the ones the per-commit candidate index
    /// applied (bd-i0tn6 lever 4 replaced the index with this test): a global
    /// key on either side, a committer page-witness page among the peer's
    /// read pages, a committer cell whose root or leaf is one of the peer's
    /// read page-witness pages, or the same exact cell.
    fn may_have_read(&self, write_summary: &WitnessKeySummary) -> bool {
        self.has_read_witnesses()
            && (write_summary.has_global_keys
                || self.has_global_read_witnesses()
                || overlaps_pages_or_cells(
                    write_summary,
                    &self.read_pages,
                    &self.read_page_witness_pages,
                    &self.read_exact_cells,
                ))
    }

    /// Whether this peer may have written something that a committer whose
    /// reads `read_summary` describes read: an outgoing candidate, by the
    /// same rules on the write side.
    fn may_have_written(&self, read_summary: &WitnessKeySummary) -> bool {
        self.has_write_witnesses()
            && (read_summary.has_global_keys
                || self.has_global_write_witnesses()
                || overlaps_pages_or_cells(
                    read_summary,
                    &self.write_pages,
                    &self.write_page_witness_pages,
                    &self.write_exact_cells,
                ))
    }

    /// Whether this peer can be the other end of an edge with the committer:
    /// not the committer itself, still active, and begun before the
    /// committer's commit sequence.
    fn is_edge_peer_of(&self, committing_txn: TxnToken, committing_commit_seq: CommitSeq) -> bool {
        !same_txn_identity(self.token, committing_txn)
            && self.is_currently_active()
            && self.begin_seq.get() < committing_commit_seq.get()
    }
}

/// The page / cell part of the candidate rules: a page-witness page of
/// `probe` among `pages`, a cell of `probe` whose root or leaf is among
/// `page_witness_pages`, or a cell of `probe` among `exact_cells` by
/// `(btree_root, tag)`. The three peer sets are sorted and deduplicated.
fn overlaps_pages_or_cells(
    probe: &WitnessKeySummary,
    pages: &[PageNumber],
    page_witness_pages: &[PageNumber],
    exact_cells: &[(PageNumber, u64)],
) -> bool {
    probe
        .page_witness_pages
        .iter()
        .any(|page| pages.binary_search(page).is_ok())
        || probe.cell_witnesses.iter().any(|cell| {
            page_witness_pages.binary_search(&cell.btree_root).is_ok()
                || page_witness_pages.binary_search(&cell.leaf_page).is_ok()
                || exact_cells.binary_search(&cell.exact_key()).is_ok()
        })
}

/// Active peers in `views` that may have read what the committer wrote and
/// can be an edge's other end, in `views` order.
///
/// bd-i0tn6 lever 4: one pass over the views. Every prepare and finalize
/// used to build a hash index of every peer's pages and cells
/// (`ActiveEdgeDiscoveryIndex`, kept below as the test oracle) to answer
/// this one question, which cost more than the question. The cheap peer test
/// runs first, so the committer's own view and finished peers are never
/// searched (lever 4 v2).
fn active_incoming_candidates<'a>(
    views: &'a [HandleView],
    committing_txn: TxnToken,
    committing_commit_seq: CommitSeq,
    write_key_summary: &WitnessKeySummary,
) -> Vec<&'a dyn ActiveTxnView> {
    views
        .iter()
        .filter(|view| {
            view.is_edge_peer_of(committing_txn, committing_commit_seq)
                && view.may_have_read(write_key_summary)
        })
        .map(|view| view as &dyn ActiveTxnView)
        .collect()
}

/// Active peers in `views` that may have written what the committer read and
/// can be an edge's other end, in `views` order (see
/// [`active_incoming_candidates`]).
fn active_outgoing_candidates<'a>(
    views: &'a [HandleView],
    committing_txn: TxnToken,
    committing_commit_seq: CommitSeq,
    read_key_summary: &WitnessKeySummary,
) -> Vec<&'a dyn ActiveTxnView> {
    views
        .iter()
        .filter(|view| {
            view.is_edge_peer_of(committing_txn, committing_commit_seq)
                && view.may_have_written(read_key_summary)
        })
        .map(|view| view as &dyn ActiveTxnView)
        .collect()
}

impl HandleViewParts {
    /// Build from `handle`'s tracked write-conflict pages and `summaries`, the
    /// summaries of its current witnesses (bd-umf4y).
    fn build(handle: &ConcurrentHandle, summaries: &WitnessSummaries) -> Self {
        let read_summary = &*summaries.read;
        let write_summary = &*summaries.write;

        // Union tracked-write-conflict pages with witness pages. The tracked
        // iter yields HashMap-iteration order; the witness side is already
        // sorted. Sort+dedup the combined Vec once instead of paying
        // per-insert hashing.
        let mut write_pages: Vec<PageNumber> = handle.tracked_write_conflict_pages_iter().collect();
        let mut write_changed_pages = write_pages.clone();
        write_changed_pages.extend_from_slice(&write_summary.page_witness_pages);
        write_changed_pages.extend(
            write_summary
                .cell_witnesses
                .iter()
                .map(|cell| cell.leaf_page),
        );
        write_changed_pages.sort_unstable();
        write_changed_pages.dedup();
        write_pages.extend_from_slice(&write_summary.pages);
        write_pages.sort_unstable();
        write_pages.dedup();

        // `summary.cell_witnesses` is sorted by full (root, leaf, tag);
        // projecting to (root, tag) drops `leaf_page`, so the result may
        // hold dup (root, tag) pairs across distinct leaves — sort+dedup.
        let mut read_exact_cells: Vec<(PageNumber, u64)> = read_summary
            .cell_witnesses
            .iter()
            .map(|cell| cell.exact_key())
            .collect();
        read_exact_cells.sort_unstable();
        read_exact_cells.dedup();

        let mut write_exact_cells: Vec<(PageNumber, u64)> = write_summary
            .cell_witnesses
            .iter()
            .map(|cell| cell.exact_key())
            .collect();
        write_exact_cells.sort_unstable();
        write_exact_cells.dedup();

        Self {
            read_pages: read_summary.pages.clone(),
            read_page_witness_pages: read_summary.page_witness_pages.clone(),
            read_exact_cells,
            reads_key_range: read_summary.has_key_ranges,
            write_pages,
            write_page_witness_pages: write_summary.page_witness_pages.clone(),
            write_exact_cells,
            write_changed_pages,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct WitnessKeySummary {
    pages: Vec<PageNumber>,
    page_witness_pages: Vec<PageNumber>,
    cell_witnesses: Vec<ExactCellWitness>,
    has_key_ranges: bool,
    has_global_keys: bool,
}

/// The summary of no witnesses, which [`SharedWitnessKeySummary`] reads
/// through when it holds none.
static EMPTY_WITNESS_KEY_SUMMARY: WitnessKeySummary = WitnessKeySummary {
    pages: Vec::new(),
    page_witness_pages: Vec::new(),
    cell_witnesses: Vec::new(),
    has_key_ranges: false,
    has_global_keys: false,
};

/// bd-umf4y: a witness-key summary shared by `Arc` between the handle that
/// built it, the prepared commit and the committed-history record, so one
/// transaction's keys are summarized once. It holds nothing for an empty key
/// set and dereferences to the empty summary then.
#[derive(Debug, Clone, Default)]
struct SharedWitnessKeySummary(Option<Arc<WitnessKeySummary>>);

#[cfg(test)]
thread_local! {
    /// Test-local count of non-empty witness-key summaries built (bd-umf4y).
    static WITNESS_SUMMARY_BUILDS: Cell<usize> = const { Cell::new(0) };
}

impl SharedWitnessKeySummary {
    /// The summary of `keys`.
    fn of(keys: &[WitnessKey]) -> Self {
        if keys.is_empty() {
            return Self(None);
        }
        #[cfg(test)]
        WITNESS_SUMMARY_BUILDS.with(|builds| builds.set(builds.get() + 1));
        Self(Some(Arc::new(summarize_witness_keys(keys))))
    }
}

impl std::ops::Deref for SharedWitnessKeySummary {
    type Target = WitnessKeySummary;

    fn deref(&self) -> &WitnessKeySummary {
        self.0.as_deref().unwrap_or(&EMPTY_WITNESS_KEY_SUMMARY)
    }
}

impl PartialEq for SharedWitnessKeySummary {
    fn eq(&self, other: &Self) -> bool {
        **self == **other
    }
}

impl Eq for SharedWitnessKeySummary {}

/// bd-umf4y: the summaries of one handle's read and write witnesses.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WitnessSummaries {
    read: SharedWitnessKeySummary,
    write: SharedWitnessKeySummary,
}

impl WitnessSummaries {
    /// Summarize `handle`'s current witnesses.
    fn build(handle: &ConcurrentHandle) -> Self {
        Self {
            read: SharedWitnessKeySummary::of(&handle.read_witness_keys()),
            write: SharedWitnessKeySummary::of(&handle.write_witness_keys()),
        }
    }
}

fn summarize_witness_keys(keys: &[WitnessKey]) -> WitnessKeySummary {
    let mut pages = Vec::new();
    let mut page_witness_pages = Vec::new();
    let mut cell_witnesses = Vec::new();
    let mut has_key_ranges = false;
    let mut has_global_keys = false;
    for key in keys {
        match key {
            WitnessKey::Page(page) | WitnessKey::ByteRange { page, .. } => {
                pages.push(*page);
                page_witness_pages.push(*page);
            }
            WitnessKey::KeyRange { btree_root, .. } => {
                has_key_ranges = true;
                pages.push(*btree_root);
                page_witness_pages.push(*btree_root);
            }
            WitnessKey::Cell {
                btree_root,
                leaf_page,
                tag,
            } => {
                pages.push(*btree_root);
                pages.push(*leaf_page);
                cell_witnesses.push(ExactCellWitness::new(*btree_root, *leaf_page, *tag));
            }
            WitnessKey::Custom { .. } => {
                has_global_keys = true;
            }
        }
    }
    pages.sort_unstable();
    pages.dedup();
    page_witness_pages.sort_unstable();
    page_witness_pages.dedup();
    cell_witnesses.sort_unstable();
    cell_witnesses.dedup();
    WitnessKeySummary {
        pages,
        page_witness_pages,
        cell_witnesses,
        has_key_ranges,
        has_global_keys,
    }
}

/// The sorted witness keys of `session_id` and their summaries, which come
/// from the handle's cache (bd-umf4y): a summary depends only on the set of
/// keys, so the cached one is the summary of the sorted keys too.
fn hydrate_finalize_witness_state(
    registry: &ConcurrentRegistry,
    session_id: u64,
) -> Option<(
    Vec<WitnessKey>,
    SharedWitnessKeySummary,
    Vec<WitnessKey>,
    SharedWitnessKeySummary,
)> {
    let mut handle = registry.get(session_id)?;
    if !handle.is_active() {
        return None;
    }

    handle.compare_changed_leaves();
    let mut read_keys = handle.read_witness_keys();
    read_keys.sort_unstable();
    let mut write_keys = handle.write_witness_keys();
    write_keys.sort_unstable();
    let WitnessSummaries { read, write } = handle
        .witness_summaries_cache
        .get_or_insert_with(|| WitnessSummaries {
            read: SharedWitnessKeySummary::of(&read_keys),
            write: SharedWitnessKeySummary::of(&write_keys),
        })
        .clone();

    Some((read_keys, read, write_keys, write))
}

/// A committed-history record as `CommittedHistory` stores it.
trait CommittedHistoryInfo {
    fn commit_seq(&self) -> CommitSeq;
    fn keys(&self) -> &[WitnessKey];
}

impl CommittedHistoryInfo for CommittedReaderInfo {
    fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    fn keys(&self) -> &[WitnessKey] {
        &self.keys
    }
}

impl CommittedHistoryInfo for CommittedWriterInfo {
    fn commit_seq(&self) -> CommitSeq {
        self.commit_seq
    }

    fn keys(&self) -> &[WitnessKey] {
        &self.keys
    }
}

/// What a finalized transaction's committed-history records are built from
/// (bd-zc8di): its identity, commit, rw flags and sorted witness keys with
/// their summaries.
struct FinalizedHistory<'a> {
    token: TxnToken,
    begin_seq: CommitSeq,
    commit_seq: CommitSeq,
    had_in_rw: bool,
    had_out_rw: bool,
    read_keys: &'a [WitnessKey],
    read_key_summary: &'a SharedWitnessKeySummary,
    write_keys: &'a [WitnessKey],
    write_key_summary: &'a SharedWitnessKeySummary,
}

/// One retained committed-history record and the witness summary its index
/// entries were made from, kept so removal can find them again.
#[derive(Debug)]
struct CommittedHistoryEntry<E> {
    info: E,
    summary: SharedWitnessKeySummary,
}

/// Scan size (slots plus held exact-cell witnesses) above which a
/// [`CommittedHistory`] keeps its id indexes (bd-zc8di). At 2-8 writers a
/// history holds a handful of records, and scanning them touches fewer cache
/// lines than keeping the indexes does: every push allocates a list per new
/// page key, and the next prune, usually a peer's commit on another core,
/// frees it again.
const COMMITTED_HISTORY_INDEX_ABOVE: usize = 48;
/// Scan size at or below which an indexed [`CommittedHistory`] drops its
/// indexes again (bd-zc8di). The gap to the threshold above keeps a history
/// near it from rebuilding them at every commit.
const COMMITTED_HISTORY_UNINDEX_AT: usize = 12;

/// The id indexes of an indexed [`CommittedHistory`] (bd-i0tn6). Every list
/// holds ids in ascending (publication) order.
#[derive(Debug, Default)]
struct CommittedHistoryIndexes {
    /// `(commit_seq, id)` of every retained record, least first, so a prune
    /// finds each record at or below its horizon without scanning the rest.
    by_commit_seq: BinaryHeap<Reverse<(CommitSeq, u64)>>,
    /// Records with a page in their summary's `pages` (identity-hashed).
    by_page: PageMap<VecDeque<u64>>,
    /// Records with a page in their summary's `page_witness_pages`.
    by_page_witness: PageMap<VecDeque<u64>>,
    /// Records with an exact cell witness, by `(btree_root, tag)`.
    by_exact_cell: HashMap<(PageNumber, u64), VecDeque<u64>>,
    /// Records with at least one global witness.
    with_global_keys: VecDeque<u64>,
}

impl CommittedHistoryIndexes {
    /// Index record `id`, committed at `commit_seq`, under its pages, page
    /// witnesses, exact cells and global keys.
    fn insert(&mut self, id: u64, commit_seq: CommitSeq, summary: &WitnessKeySummary) {
        if summary.has_global_keys {
            self.with_global_keys.push_back(id);
        }
        for &page in &summary.pages {
            self.by_page.entry(page).or_default().push_back(id);
        }
        for &page in &summary.page_witness_pages {
            self.by_page_witness.entry(page).or_default().push_back(id);
        }
        for cell in &summary.cell_witnesses {
            // Two cells of one record can share `(btree_root, tag)`; list the
            // record once.
            let ids = self.by_exact_cell.entry(cell.exact_key()).or_default();
            if ids.back() != Some(&id) {
                ids.push_back(id);
            }
        }
        self.by_commit_seq.push(Reverse((commit_seq, id)));
    }

    /// Remove record `id` from the lists of its own pages, cells and global
    /// keys. Its `by_commit_seq` entry is the caller's to pop.
    fn remove(&mut self, id: u64, summary: &WitnessKeySummary) {
        if summary.has_global_keys {
            remove_history_id(&mut self.with_global_keys, id);
        }
        for &page in &summary.pages {
            remove_indexed_history_id(&mut self.by_page, page, id);
        }
        for &page in &summary.page_witness_pages {
            remove_indexed_history_id(&mut self.by_page_witness, page, id);
        }
        for cell in &summary.cell_witnesses {
            remove_indexed_history_id(&mut self.by_exact_cell, cell.exact_key(), id);
        }
    }

    fn clear(&mut self) {
        self.by_commit_seq.clear();
        self.by_page.clear();
        self.by_page_witness.clear();
        self.by_exact_cell.clear();
        self.with_global_keys.clear();
    }

    /// Ids, ascending and without repeats, of the records that may overlap a
    /// transaction whose witnesses `summary` (with no global key) describes:
    /// the records with a global key, a page among the summary's page
    /// witnesses, a page witness on a cell's root or leaf, or the same exact
    /// cell.
    fn candidate_ids(&self, summary: &WitnessKeySummary) -> Vec<u64> {
        // Short-circuit: when every index is empty there is nothing to probe
        // per summary page/cell.
        if self.with_global_keys.is_empty()
            && self.by_page.is_empty()
            && self.by_page_witness.is_empty()
            && self.by_exact_cell.is_empty()
        {
            return Vec::new();
        }
        let mut ids: Vec<u64> = self.with_global_keys.iter().copied().collect();
        for page in &summary.page_witness_pages {
            if let Some(page_ids) = self.by_page.get(page) {
                ids.extend(page_ids.iter().copied());
            }
        }
        for cell in &summary.cell_witnesses {
            for page in [cell.btree_root, cell.leaf_page] {
                if let Some(page_ids) = self.by_page_witness.get(&page) {
                    ids.extend(page_ids.iter().copied());
                }
            }
            if let Some(cell_ids) = self.by_exact_cell.get(&cell.exact_key()) {
                ids.extend(cell_ids.iter().copied());
            }
        }
        ids.sort_unstable();
        ids.dedup();
        ids
    }
}

/// Whether a committed record whose keys `record` summarizes may overlap a
/// transaction whose keys `probe` summarizes, `probe` having no global key.
/// It is the record set [`CommittedHistoryIndexes::candidate_ids`] finds,
/// written as a test of one record (bd-zc8di). `pages` and
/// `page_witness_pages` are sorted and deduplicated by
/// [`summarize_witness_keys`].
fn committed_record_may_overlap(probe: &WitnessKeySummary, record: &WitnessKeySummary) -> bool {
    record.has_global_keys
        || probe
            .page_witness_pages
            .iter()
            .any(|page| record.pages.binary_search(page).is_ok())
        || probe.cell_witnesses.iter().any(|cell| {
            record
                .page_witness_pages
                .binary_search(&cell.btree_root)
                .is_ok()
                || record
                    .page_witness_pages
                    .binary_search(&cell.leaf_page)
                    .is_ok()
                || record
                    .cell_witnesses
                    .iter()
                    .any(|own| own.exact_key() == cell.exact_key())
        })
}

/// Committed SSI history (readers or writers), indexed by id once it is
/// large (bd-i0tn6, bd-zc8di).
///
/// Every record gets an id in publication order; `slots[i]` holds record
/// `first_id + i`. A record pruned while an older one is retained
/// (publication order can differ from commit order) leaves an empty slot
/// until every older record is gone, so `len`, iteration and candidate order
/// are those of a vector in publication order with the same records removed.
///
/// While the scan size (slots plus held exact-cell witnesses) is at most
/// [`COMMITTED_HISTORY_INDEX_ABOVE`], candidates and prunes scan the slots.
/// Past it the history builds id indexes, whose lists hold ids, so pruning a
/// record touches only the lists of its own pages; it drops them once a
/// prune leaves a scan size of [`COMMITTED_HISTORY_UNINDEX_AT`] or less.
#[derive(Debug)]
struct CommittedHistory<E> {
    slots: VecDeque<Option<CommittedHistoryEntry<E>>>,
    /// Id of `slots[0]`.
    first_id: u64,
    /// Id the next pushed record gets; `first_id + slots.len()`.
    next_id: u64,
    /// Number of occupied slots.
    live: usize,
    /// Exact-cell witnesses of the retained records' summaries, which a
    /// candidate scan compares one by one.
    held_cells: usize,
    /// Whether `indexes` is kept; it is empty otherwise.
    indexed: bool,
    /// Scan size above which the history indexes
    /// ([`COMMITTED_HISTORY_INDEX_ABOVE`] outside tests).
    index_above: usize,
    /// Scan size at or below which a prune drops the indexes
    /// ([`COMMITTED_HISTORY_UNINDEX_AT`] outside tests).
    unindex_at: usize,
    indexes: CommittedHistoryIndexes,
}

impl<E: CommittedHistoryInfo> CommittedHistory<E> {
    fn new() -> Self {
        Self {
            slots: VecDeque::new(),
            first_id: 0,
            next_id: 0,
            live: 0,
            held_cells: 0,
            indexed: false,
            index_above: COMMITTED_HISTORY_INDEX_ABOVE,
            unindex_at: COMMITTED_HISTORY_UNINDEX_AT,
            indexes: CommittedHistoryIndexes::default(),
        }
    }

    /// Test hook: index above `index_above` and drop the indexes at
    /// `unindex_at` or less, instead of the production thresholds.
    #[cfg(test)]
    fn set_index_thresholds(&mut self, index_above: usize, unindex_at: usize) {
        assert!(
            unindex_at <= index_above,
            "the indexes are dropped at a scan size no larger than they are built above"
        );
        self.index_above = index_above;
        self.unindex_at = unindex_at;
        if !self.indexed && self.scan_size() > self.index_above {
            self.build_indexes();
        } else if self.indexed && self.scan_size() <= self.unindex_at {
            self.indexes.clear();
            self.indexed = false;
        }
    }

    /// What a candidate scan walks: the slots and the held exact cells.
    fn scan_size(&self) -> usize {
        self.slots.len() + self.held_cells
    }

    /// Index every retained record, once the history is too large to scan.
    fn build_indexes(&mut self) {
        for (id, slot) in (self.first_id..).zip(&self.slots) {
            if let Some(entry) = slot {
                self.indexes
                    .insert(id, entry.info.commit_seq(), &entry.summary);
            }
        }
        self.indexed = true;
    }

    /// Number of retained records.
    const fn len(&self) -> usize {
        self.live
    }

    const fn is_empty(&self) -> bool {
        self.live == 0
    }

    /// Retained records in publication order.
    fn iter(&self) -> impl Iterator<Item = &E> {
        self.slots.iter().flatten().map(|entry| &entry.info)
    }

    fn get(&self, id: u64) -> Option<&E> {
        let offset = usize::try_from(id.checked_sub(self.first_id)?).ok()?;
        self.slots.get(offset)?.as_ref().map(|entry| &entry.info)
    }

    /// [`Self::push_summarized`] with the summary made here.
    #[cfg(test)]
    fn push(&mut self, info: E) {
        let summary = SharedWitnessKeySummary::of(info.keys());
        self.push_summarized(info, summary);
    }

    /// Append a record, indexing it if the history is indexed or now too
    /// large to scan. `summary` is the summary of the record's keys, which
    /// the committing transaction already holds (bd-umf4y).
    fn push_summarized(&mut self, info: E, summary: SharedWitnessKeySummary) {
        debug_assert!(
            *summary == summarize_witness_keys(info.keys()),
            "a committed-history record's summary must be the summary of its keys"
        );
        let id = self.next_id;
        self.next_id += 1;
        if self.indexed {
            self.indexes.insert(id, info.commit_seq(), &summary);
        }
        self.held_cells += summary.cell_witnesses.len();
        self.slots
            .push_back(Some(CommittedHistoryEntry { info, summary }));
        self.live += 1;
        if !self.indexed && self.scan_size() > self.index_above {
            self.build_indexes();
        }
    }

    /// Drop every record with `commit_seq <= horizon`, wherever it sits.
    fn prune_at_or_before(&mut self, horizon: CommitSeq) {
        if self.indexed {
            while let Some(&Reverse((commit_seq, id))) = self.indexes.by_commit_seq.peek() {
                if commit_seq > horizon {
                    break;
                }
                self.indexes.by_commit_seq.pop();
                self.remove(id);
            }
        } else {
            for slot in &mut self.slots {
                if let Some(entry) = slot
                    && entry.info.commit_seq() <= horizon
                {
                    self.held_cells -= entry.summary.cell_witnesses.len();
                    self.live -= 1;
                    *slot = None;
                }
            }
        }
        while matches!(self.slots.front(), Some(None)) {
            self.slots.pop_front();
            self.first_id += 1;
        }
        if self.indexed && self.scan_size() <= self.unindex_at {
            self.indexes.clear();
            self.indexed = false;
        }
    }

    /// Remove record `id` from the slots and the indexes of an indexed
    /// history.
    fn remove(&mut self, id: u64) {
        let Some(entry) = id
            .checked_sub(self.first_id)
            .and_then(|offset| usize::try_from(offset).ok())
            .and_then(|offset| self.slots.get_mut(offset))
            .and_then(Option::take)
        else {
            debug_assert!(false, "committed-history id {id} has no retained record");
            return;
        };
        self.live -= 1;
        self.held_cells -= entry.summary.cell_witnesses.len();
        self.indexes.remove(id, &entry.summary);
    }

    fn clear(&mut self) {
        self.slots.clear();
        self.first_id = self.next_id;
        self.live = 0;
        self.held_cells = 0;
        if self.indexed {
            self.indexes.clear();
            self.indexed = false;
        }
    }

    /// Records that may overlap a transaction whose witnesses `summary`
    /// describes, in publication order: every record if the summary has a
    /// global key, else the records with a global key, a page among the
    /// summary's page witnesses, a page witness on a cell's root or leaf, or
    /// the same exact cell.
    fn candidates(&self, summary: &WitnessKeySummary) -> Vec<&E> {
        if summary.has_global_keys {
            return self.iter().collect();
        }
        if !self.indexed {
            return self
                .slots
                .iter()
                .flatten()
                .filter(|entry| committed_record_may_overlap(summary, &entry.summary))
                .map(|entry| &entry.info)
                .collect();
        }
        self.indexes
            .candidate_ids(summary)
            .into_iter()
            .filter_map(|id| self.get(id))
            .collect()
    }

    /// Test check: the incrementally kept state equals what a full rebuild
    /// from the retained records produces, and the indexes are kept exactly
    /// when the thresholds say so (empty otherwise).
    #[cfg(test)]
    fn assert_matches_rebuild(&self) {
        let mut by_page: HashMap<PageNumber, Vec<u64>> = HashMap::new();
        let mut by_page_witness: HashMap<PageNumber, Vec<u64>> = HashMap::new();
        let mut by_exact_cell: HashMap<(PageNumber, u64), Vec<u64>> = HashMap::new();
        let mut with_global_keys = Vec::new();
        let mut by_commit_seq = Vec::new();
        let mut live = 0;
        let mut held_cells = 0;
        for (offset, slot) in self.slots.iter().enumerate() {
            let Some(entry) = slot else {
                continue;
            };
            let id = self.first_id + u64::try_from(offset).expect("slot offset fits u64");
            live += 1;
            let summary = summarize_witness_keys(entry.info.keys());
            assert_eq!(
                summary.pages, entry.summary.pages,
                "stored summary of id {id}"
            );
            assert_eq!(
                summary.page_witness_pages, entry.summary.page_witness_pages,
                "stored summary of id {id}"
            );
            assert_eq!(
                summary.cell_witnesses, entry.summary.cell_witnesses,
                "stored summary of id {id}"
            );
            held_cells += summary.cell_witnesses.len();
            if summary.has_global_keys {
                with_global_keys.push(id);
            }
            for page in summary.pages {
                by_page.entry(page).or_default().push(id);
            }
            for page in summary.page_witness_pages {
                by_page_witness.entry(page).or_default().push(id);
            }
            for cell in summary.cell_witnesses {
                let ids = by_exact_cell.entry(cell.exact_key()).or_default();
                if ids.last() != Some(&id) {
                    ids.push(id);
                }
            }
            by_commit_seq.push((entry.info.commit_seq(), id));
        }
        assert_eq!(self.live, live, "live count");
        assert_eq!(self.held_cells, held_cells, "held exact-cell count");
        assert!(
            !matches!(self.slots.front(), Some(None)),
            "a leading empty slot is popped"
        );
        assert_eq!(
            self.next_id,
            self.first_id + u64::try_from(self.slots.len()).expect("slot count fits u64"),
            "ids are contiguous over the slots"
        );
        let indexes = &self.indexes;
        if !self.indexed {
            assert!(
                self.scan_size() <= self.index_above,
                "a history past the index threshold is indexed (scan size {})",
                self.scan_size()
            );
            assert!(
                indexes.by_commit_seq.is_empty()
                    && indexes.by_page.is_empty()
                    && indexes.by_page_witness.is_empty()
                    && indexes.by_exact_cell.is_empty()
                    && indexes.with_global_keys.is_empty(),
                "an unindexed history holds no index entries"
            );
            return;
        }
        assert!(
            self.scan_size() > self.unindex_at,
            "a prune to the unindex threshold drops the indexes (scan size {})",
            self.scan_size()
        );
        let mut heap: Vec<(CommitSeq, u64)> = indexes
            .by_commit_seq
            .iter()
            .map(|Reverse(key)| *key)
            .collect();
        heap.sort_unstable();
        by_commit_seq.sort_unstable();
        assert_eq!(heap, by_commit_seq, "commit-sequence heap");
        let as_vecs = |index: &PageMap<VecDeque<u64>>| -> HashMap<PageNumber, Vec<u64>> {
            index
                .iter()
                .map(|(&page, ids)| (page, ids.iter().copied().collect()))
                .collect()
        };
        assert_eq!(as_vecs(&indexes.by_page), by_page, "page index");
        assert_eq!(
            as_vecs(&indexes.by_page_witness),
            by_page_witness,
            "page-witness index"
        );
        let exact_cells: HashMap<(PageNumber, u64), Vec<u64>> = indexes
            .by_exact_cell
            .iter()
            .map(|(&key, ids)| (key, ids.iter().copied().collect()))
            .collect();
        assert_eq!(exact_cells, by_exact_cell, "exact-cell index");
        assert_eq!(
            indexes.with_global_keys.iter().copied().collect::<Vec<_>>(),
            with_global_keys,
            "global-key list"
        );
    }
}

/// Remove `id` from an ascending id list.
fn remove_history_id(ids: &mut VecDeque<u64>, id: u64) {
    if ids.front() == Some(&id) {
        ids.pop_front();
    } else if let Ok(position) = ids.binary_search(&id) {
        ids.remove(position);
    }
}

/// Remove `id` from the list under `key`, dropping the key once its list is
/// empty so an index never keeps a page no retained record has.
fn remove_indexed_history_id<K: Eq + Hash, S: BuildHasher>(
    index: &mut HashMap<K, VecDeque<u64>, S>,
    key: K,
    id: u64,
) {
    if let hash_map::Entry::Occupied(mut ids) = index.entry(key) {
        remove_history_id(ids.get_mut(), id);
        if ids.get().is_empty() {
            ids.remove();
        }
    }
}

/// The per-commit candidate index that prepare, finalize and the pending
/// check built before bd-i0tn6 lever 4. Kept only as the oracle that
/// `test_active_candidate_scan_matches_the_candidate_index` compares
/// [`active_incoming_candidates`] / [`active_outgoing_candidates`] against.
#[cfg(test)]
#[derive(Debug, Default)]
struct ActiveEdgeDiscoveryIndex {
    all_readers: Vec<usize>,
    all_writers: Vec<usize>,
    readers_with_global_keys: Vec<usize>,
    writers_with_global_keys: Vec<usize>,
    // Identity-hashed by PageNumber via `PageNumberBuildHasher`. The default
    // `RandomState` was the `reserve_rehash` hotspot under
    // `ActiveEdgeDiscoveryIndex::build` in the MT 16t profile (1.03%
    // self-time — see
    // tests/artifacts/perf/bd-m4s2c-20260423T013614Z/perf-report-mt_writers_16x500.txt).
    readers_by_page: PageMap<Vec<usize>>,
    writers_by_page: PageMap<Vec<usize>>,
    readers_by_page_witness: PageMap<Vec<usize>>,
    writers_by_page_witness: PageMap<Vec<usize>>,
    readers_by_exact_cell: HashMap<(PageNumber, u64), Vec<usize>>,
    writers_by_exact_cell: HashMap<(PageNumber, u64), Vec<usize>>,
}

#[cfg(test)]
impl ActiveEdgeDiscoveryIndex {
    fn build(views: &[HandleView]) -> Self {
        // Pre-size the PageNumber-keyed maps to avoid the reserve_rehash
        // chain that otherwise doubles capacity on every insert
        // (0 → 3 → 7 → 15 → ...). Four slots per view is a conservative
        // lower bound for typical MT workloads; overshooting is cheap
        // because each bucket is pointer-sized.
        let page_cap = views.len().saturating_mul(4);
        let mut index = Self {
            readers_by_page: PageMap::with_capacity_and_hasher(
                page_cap,
                PageNumberBuildHasher::default(),
            ),
            writers_by_page: PageMap::with_capacity_and_hasher(
                page_cap,
                PageNumberBuildHasher::default(),
            ),
            readers_by_page_witness: PageMap::with_capacity_and_hasher(
                page_cap,
                PageNumberBuildHasher::default(),
            ),
            writers_by_page_witness: PageMap::with_capacity_and_hasher(
                page_cap,
                PageNumberBuildHasher::default(),
            ),
            ..Self::default()
        };
        for (idx, view) in views.iter().enumerate() {
            if view.has_read_witnesses() {
                index.all_readers.push(idx);
                if view.has_global_read_witnesses() {
                    index.readers_with_global_keys.push(idx);
                }
                for &page in &view.read_pages {
                    index.readers_by_page.entry(page).or_default().push(idx);
                }
                for &page in &view.read_page_witness_pages {
                    index
                        .readers_by_page_witness
                        .entry(page)
                        .or_default()
                        .push(idx);
                }
                for &cell in &view.read_exact_cells {
                    index
                        .readers_by_exact_cell
                        .entry(cell)
                        .or_default()
                        .push(idx);
                }
            }
            if view.has_write_witnesses() {
                index.all_writers.push(idx);
                if view.has_global_write_witnesses() {
                    index.writers_with_global_keys.push(idx);
                }
                for &page in &view.write_pages {
                    index.writers_by_page.entry(page).or_default().push(idx);
                }
                for &page in &view.write_page_witness_pages {
                    index
                        .writers_by_page_witness
                        .entry(page)
                        .or_default()
                        .push(idx);
                }
                for &cell in &view.write_exact_cells {
                    index
                        .writers_by_exact_cell
                        .entry(cell)
                        .or_default()
                        .push(idx);
                }
            }
        }
        index
    }

    fn incoming_candidate_refs<'a>(
        &'a self,
        views: &'a [HandleView],
        committing_txn: TxnToken,
        _committing_begin_seq: CommitSeq,
        committing_commit_seq: CommitSeq,
        write_key_summary: &WitnessKeySummary,
    ) -> Vec<&'a dyn ActiveTxnView> {
        // Short-circuit: if no active view has any read witnesses, the
        // SireadTable-equivalent indexes are all empty and there can be no
        // incoming rw-antidependency edges regardless of how many pages the
        // committer writes. Skip the per-page probe loop + sort/dedup. This
        // is a very common case on write-heavy workloads where the active
        // set is dominated by writers that have not yet read anything.
        if self.all_readers.is_empty() {
            return Vec::new();
        }
        let mut candidate_indexes = if write_key_summary.has_global_keys {
            self.all_readers.clone()
        } else {
            self.readers_with_global_keys.clone()
        };
        for &page in &write_key_summary.page_witness_pages {
            if let Some(indexes) = self.readers_by_page.get(&page) {
                candidate_indexes.extend(indexes.iter().copied());
            }
        }
        for cell in &write_key_summary.cell_witnesses {
            for page in [cell.btree_root, cell.leaf_page] {
                if let Some(indexes) = self.readers_by_page_witness.get(&page) {
                    candidate_indexes.extend(indexes.iter().copied());
                }
            }
            if let Some(indexes) = self.readers_by_exact_cell.get(&cell.exact_key()) {
                candidate_indexes.extend(indexes.iter().copied());
            }
        }
        candidate_indexes.sort_unstable();
        candidate_indexes.dedup();
        let committing_end = committing_commit_seq.get();
        candidate_indexes
            .into_iter()
            .filter_map(|idx| views.get(idx))
            .filter(|view| {
                !same_txn_identity(view.token, committing_txn)
                    && view.is_currently_active()
                    && view.begin_seq.get() < committing_end
            })
            .map(|view| view as &dyn ActiveTxnView)
            .collect()
    }

    fn outgoing_candidate_refs<'a>(
        &'a self,
        views: &'a [HandleView],
        committing_txn: TxnToken,
        _committing_begin_seq: CommitSeq,
        committing_commit_seq: CommitSeq,
        read_key_summary: &WitnessKeySummary,
    ) -> Vec<&'a dyn ActiveTxnView> {
        // Symmetric short-circuit to `incoming_candidate_refs`: when no
        // active view holds any write witnesses, no outgoing
        // rw-antidependency edge can exist no matter what the reader read.
        // This is the expected shape on read-heavy MT workloads where
        // only a handful of the active sessions are writers.
        if self.all_writers.is_empty() {
            return Vec::new();
        }
        let mut candidate_indexes = if read_key_summary.has_global_keys {
            self.all_writers.clone()
        } else {
            self.writers_with_global_keys.clone()
        };
        for &page in &read_key_summary.page_witness_pages {
            if let Some(indexes) = self.writers_by_page.get(&page) {
                candidate_indexes.extend(indexes.iter().copied());
            }
        }
        for cell in &read_key_summary.cell_witnesses {
            for page in [cell.btree_root, cell.leaf_page] {
                if let Some(indexes) = self.writers_by_page_witness.get(&page) {
                    candidate_indexes.extend(indexes.iter().copied());
                }
            }
            if let Some(indexes) = self.writers_by_exact_cell.get(&cell.exact_key()) {
                candidate_indexes.extend(indexes.iter().copied());
            }
        }
        candidate_indexes.sort_unstable();
        candidate_indexes.dedup();
        let committing_end = committing_commit_seq.get();
        candidate_indexes
            .into_iter()
            .filter_map(|idx| views.get(idx))
            .filter(|view| {
                !same_txn_identity(view.token, committing_txn)
                    && view.is_currently_active()
                    && view.begin_seq.get() < committing_end
            })
            .map(|view| view as &dyn ActiveTxnView)
            .collect()
    }
}

impl ActiveTxnView for HandleView {
    fn token(&self) -> TxnToken {
        self.token
    }

    fn begin_seq(&self) -> CommitSeq {
        self.begin_seq
    }

    fn is_active(&self) -> bool {
        self.is_currently_active()
    }

    fn read_keys(&self) -> &[WitnessKey] {
        &[]
    }

    fn write_keys(&self) -> &[WitnessKey] {
        &[]
    }

    // The two checks decide what `read_overlaps_write` decides for a pair of
    // keys: a page read of a b-tree's root does not see a cell write below it.

    fn check_read_overlap(&self, key: &WitnessKey) -> bool {
        match key {
            WitnessKey::Page(p) | WitnessKey::ByteRange { page: p, .. } => {
                self.read_pages.binary_search(p).is_ok()
            }
            WitnessKey::Cell {
                btree_root,
                leaf_page,
                tag,
            } => {
                self.read_page_witness_pages
                    .binary_search(leaf_page)
                    .is_ok()
                    || (self.reads_key_range
                        && self
                            .read_page_witness_pages
                            .binary_search(btree_root)
                            .is_ok())
                    || self
                        .read_exact_cells
                        .binary_search(&(*btree_root, *tag))
                        .is_ok()
            }
            WitnessKey::KeyRange { btree_root, .. } => {
                self.read_pages.binary_search(btree_root).is_ok()
            }
            WitnessKey::Custom { .. } => {
                !self.read_pages.is_empty() || self.has_global_read_witnesses()
            }
        }
    }

    fn check_write_overlap(&self, key: &WitnessKey) -> bool {
        match key {
            WitnessKey::Page(p) => self.write_changed_pages.binary_search(p).is_ok(),
            WitnessKey::ByteRange { page: p, .. } => self.write_pages.binary_search(p).is_ok(),
            WitnessKey::Cell {
                btree_root,
                leaf_page,
                tag,
            } => {
                self.write_page_witness_pages
                    .binary_search(btree_root)
                    .is_ok()
                    || self
                        .write_page_witness_pages
                        .binary_search(leaf_page)
                        .is_ok()
                    || self
                        .write_exact_cells
                        .binary_search(&(*btree_root, *tag))
                        .is_ok()
            }
            WitnessKey::KeyRange { btree_root, .. } => {
                self.write_pages.binary_search(btree_root).is_ok()
            }
            WitnessKey::Custom { .. } => {
                !self.write_pages.is_empty() || self.has_global_write_witnesses()
            }
        }
    }

    fn has_in_rw(&self) -> bool {
        self.has_in_rw.get()
    }

    fn has_out_rw(&self) -> bool {
        self.has_out_rw.get()
    }

    fn set_has_out_rw(&self, val: bool) {
        self.has_out_rw.set(val);
    }

    fn set_has_in_rw(&self, val: bool) {
        self.has_in_rw.set(val);
    }

    fn set_marked_for_abort(&self, _val: bool) {}
}

fn evaluate_prepare_t3_dro(
    txn: TxnToken,
    incoming_edges: &[DiscoveredEdge],
    outgoing_edges: &[DiscoveredEdge],
    active_txn_count: usize,
    committed_reader_count: usize,
    committed_writer_count: usize,
) -> Option<crate::ssi_abort_policy::DroHotPathDecision> {
    if incoming_edges.is_empty() && outgoing_edges.is_empty() {
        return None;
    }

    let active_other_txns = active_txn_count.saturating_sub(1);
    let active_reader_population = active_other_txns
        .max(incoming_edges.len())
        .saturating_add(committed_reader_count);
    let active_writer_population = active_other_txns
        .max(outgoing_edges.len())
        .saturating_add(committed_writer_count);

    Some(evaluate_t3_dro(
        txn,
        active_reader_population,
        active_writer_population,
    ))
}

fn record_prepare_conflict_heat(
    txn: TxnToken,
    planned_commit_seq: CommitSeq,
    incoming_edges: &[DiscoveredEdge],
    outgoing_edges: &[DiscoveredEdge],
    write_set_pages: &[PageNumber],
    conflict_topology_domain: &fsqlite_btree::ConflictTopologyDomain,
) {
    let telemetry_enabled = conflict_heat_telemetry_enabled();
    let topology_policy_enabled = conflict_topology_domain.policy_enabled();
    if !telemetry_enabled && !topology_policy_enabled {
        return;
    }
    let edge_count = incoming_edges.len().saturating_add(outgoing_edges.len());
    if edge_count == 0 {
        return;
    }

    let mut edges = Vec::with_capacity(edge_count);
    let mut peer_tokens = Vec::with_capacity(edge_count);
    for edge in incoming_edges {
        edges.push(ConflictHeatEdge {
            from: edge.from,
            to: edge.to,
            overlap_page: witness_key_page(&edge.overlap_key),
            direction: ConflictOverlapDirection::Incoming,
            source_is_active: edge.source_is_active,
        });
        peer_tokens.push((
            edge.from.id.get(),
            edge.from.epoch.get(),
            edge.source_is_active,
        ));
    }
    for edge in outgoing_edges {
        edges.push(ConflictHeatEdge {
            from: edge.from,
            to: edge.to,
            overlap_page: witness_key_page(&edge.overlap_key),
            direction: ConflictOverlapDirection::Outgoing,
            source_is_active: edge.source_is_active,
        });
        peer_tokens.push((edge.to.id.get(), edge.to.epoch.get(), edge.source_is_active));
    }
    peer_tokens.sort_unstable();
    peer_tokens.dedup();

    let writer_overlap_estimate = u32::try_from(peer_tokens.len()).unwrap_or(u32::MAX);
    let conflict_heat = u64::try_from(edge_count).unwrap_or(u64::MAX);
    if topology_policy_enabled {
        let updated = conflict_topology_domain.record_heat_batch(
            edges.iter().filter_map(|edge| edge.overlap_page),
            1,
            writer_overlap_estimate,
        );
        if updated == 0 {
            let _updated = conflict_topology_domain.record_heat_batch(
                write_set_pages.iter().copied(),
                conflict_heat.max(1),
                writer_overlap_estimate,
            );
        }
    }
    let observation = ConflictHeatObservation {
        context: ConflictHeatContext {
            trace_id: "mvcc-ssi-prepare",
            run_id: "local",
            scenario_id: "prepare_concurrent_commit_with_ssi",
            btree_id: 0,
            table_or_index_role: "unknown",
            split_pressure: 0,
            allocation_class: "unknown",
            elapsed_ns: 0,
            first_failure_diag: "none",
        },
        commit_seq: planned_commit_seq,
        writer_overlap_estimate,
        conflict_heat,
        overlap_edges: &edges,
        fallback_pages: write_set_pages,
    };
    tracing::debug!(
        target: "fsqlite.mvcc.conflict_heat",
        txn_id = txn.id.get(),
        txn_epoch = txn.epoch.get(),
        commit_seq = planned_commit_seq.get(),
        writer_overlap_estimate,
        conflict_heat,
        edge_count,
        "mvcc conflict heat prepare observation"
    );
    if telemetry_enabled {
        record_conflict_heat_observation(&observation);
    }
}

/// Commit a concurrent transaction.
///
/// Validates with first-committer-wins, then SSI (Serializable Snapshot
/// Isolation), then either commits (returning the assigned sequence) or
/// returns `BusySnapshot` on conflict.
pub fn concurrent_commit(
    handle: &mut ConcurrentHandle,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    assign_commit_seq: CommitSeq,
) -> Result<CommitSeq, (MvccError, FcwResult)> {
    if !handle.is_active() {
        return Err((MvccError::InvalidState, FcwResult::Clean));
    }
    let txn_id = handle.txn_token().id;

    // Step 1: First-committer-wins validation.
    let fcw_result = validate_first_committer_wins(handle, commit_index);
    match &fcw_result {
        FcwResult::Clean => {
            // FCW passed. Now run SSI validation.
            // NOTE: For now, we use a simplified SSI check that only looks at
            // the local handle's has_in_rw/has_out_rw flags and marked_for_abort.
            // Full SSI with cross-transaction edge discovery requires the
            // registry to be passed in (done in concurrent_commit_with_ssi).

            // Check if marked for abort by another committer.
            if handle.is_marked_for_abort() {
                if lock_table.observer().is_some() {
                    emit_ssi_abort(
                        lock_table.observer(),
                        handle.token(),
                        fsqlite_observability::SsiAbortCategory::MarkedForAbort,
                        None,
                        None,
                    );
                }
                tracing::warn!(
                    txn = %txn_id,
                    "concurrent_commit: SSI marked_for_abort"
                );
                release_tracked_page_locks(lock_table, handle, txn_id);
                handle.mark_aborted();
                return Err((MvccError::BusySnapshot, FcwResult::Clean));
            }

            // Check for dangerous structure (both in + out rw edges).
            if handle.has_in_rw() && handle.has_out_rw() {
                tracing::warn!(
                    txn = %txn_id,
                    "concurrent_commit: SSI pivot (in+out rw edges)"
                );
                release_tracked_page_locks(lock_table, handle, txn_id);
                handle.mark_aborted();
                return Err((MvccError::BusySnapshot, FcwResult::Clean));
            }

            // Commit: update commit index for every tracked write-conflict page,
            // including structural frees that no longer have staged bytes.
            let conflict_pages: smallvec::SmallVec<[PageNumber; 16]> =
                handle.tracked_write_conflict_pages_iter().collect();
            commit_index.batch_update(&conflict_pages, assign_commit_seq);
            // Release only the pages this transaction actually locked.
            release_tracked_page_locks(lock_table, handle, txn_id);
            handle.mark_committed();
            Ok(assign_commit_seq)
        }
        FcwResult::Conflict { .. } | FcwResult::Abort { .. } => {
            // Release only the pages this transaction actually locked.
            release_tracked_page_locks(lock_table, handle, txn_id);
            handle.mark_aborted();
            Err((MvccError::BusySnapshot, fcw_result))
        }
    }
}

/// Record rejected FCW pages, preserving each page's authoritative sequence.
/// The summary's maximum sequence is not necessarily the winner for every page.
fn record_prepare_fcw_conflicts(
    result: &FcwResult,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    txn: TxnId,
    quiet: bool,
) {
    if quiet || lock_table.observer().is_none() {
        return;
    }
    if let FcwResult::Conflict {
        conflicting_pages, ..
    } = result
    {
        for &page in conflicting_pages {
            if let Some(winner_commit_seq) = commit_index.latest(page) {
                emit_fcw_base_drift(
                    lock_table.observer(),
                    page,
                    txn,
                    winner_commit_seq,
                    false,
                    false,
                );
            }
        }
    }
}

/// Commit a concurrent transaction with full SSI validation.
///
/// This version takes the registry mutably to perform cross-transaction SSI
/// edge discovery. It handles getting the handle internally.
#[allow(clippy::too_many_lines)]
pub fn prepare_concurrent_commit_with_ssi(
    registry: &mut ConcurrentRegistry,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    session_id: u64,
    planned_commit_seq: CommitSeq,
) -> Result<PreparedConcurrentCommit, (MvccError, FcwResult)> {
    let uncover = registry
        .get(session_id)
        .is_some_and(|handle| handle.has_unwritten_covered_leaf());
    if uncover && let Some(mut handle) = registry.get_mut(session_id) {
        handle.uncover_leaf_reads(|handle, leaf| !handle.tracks_write_conflict_page(leaf));
    }
    let (txn_id, commit_view, quiet) = {
        let handle = registry
            .get(session_id)
            .ok_or((MvccError::InvalidState, FcwResult::Clean))?;
        if !handle.is_active() {
            return Err((MvccError::InvalidState, FcwResult::Clean));
        }
        let quiet = handle.observation_quiet();

        // Step 1: First-committer-wins validation.
        let fcw_result = validate_first_committer_wins_in_domain(
            &handle,
            commit_index,
            registry.conflict_topology_domain().as_ref(),
        );
        record_prepare_fcw_conflicts(
            &fcw_result,
            commit_index,
            lock_table,
            handle.token().id,
            quiet,
        );
        let view = if !matches!(fcw_result, FcwResult::Clean) {
            Err(fcw_result)
        } else {
            let (write_set_pages, distinct_held_lock_pages) = handle.collect_commit_page_sets();
            Ok((
                handle.token(),
                handle.begin_seq(),
                write_set_pages,
                distinct_held_lock_pages,
                handle.is_marked_for_abort(),
            ))
        };
        (handle.txn_token().id, view, quiet)
    };
    let (txn, begin_seq, write_set_pages, distinct_held_lock_pages, marked_for_abort) =
        match commit_view {
            Ok(view) => view,
            Err(fcw_result) => {
                if let Some(mut handle) = registry.get_mut(session_id) {
                    release_tracked_page_locks(lock_table, &handle, txn_id);
                    handle.mark_aborted();
                } else {
                    lock_table.release_all(txn_id);
                }
                return Err((MvccError::BusySnapshot, fcw_result));
            }
        };

    if marked_for_abort {
        // The rejection is real, but this early exit did not discover edges.
        if !quiet && lock_table.observer().is_some() {
            emit_ssi_abort(
                lock_table.observer(),
                txn,
                fsqlite_observability::SsiAbortCategory::MarkedForAbort,
                None,
                None,
            );
        }
        tracing::warn!(
            txn = %txn_id,
            "prepare_concurrent_commit_with_ssi: marked_for_abort"
        );
        if let Some(mut handle) = registry.get_mut(session_id) {
            release_tracked_page_locks(lock_table, &handle, txn_id);
            handle.mark_aborted();
        } else {
            lock_table.release_all(txn_id);
        }
        return Err((MvccError::BusySnapshot, FcwResult::Clean));
    }

    if registry.can_use_uncontended_prepare_fast_path(session_id, begin_seq) {
        if write_set_pages.is_empty() {
            let Some((sorted_read_keys, read_key_summary, sorted_write_keys, write_key_summary)) =
                hydrate_finalize_witness_state(registry, session_id)
            else {
                if let Some(mut handle) = registry.get_mut(session_id) {
                    release_tracked_page_locks(lock_table, &handle, txn_id);
                    handle.mark_aborted();
                } else {
                    lock_table.release_all(txn_id);
                }
                return Err((MvccError::InvalidState, FcwResult::Clean));
            };
            return Ok(PreparedConcurrentCommit {
                session_id,
                planned_commit_seq,
                txn_token: txn,
                begin_seq,
                read_keys: sorted_read_keys,
                read_key_summary,
                write_keys: sorted_write_keys,
                write_key_summary,
                write_set_pages,
                distinct_held_lock_pages,
                has_in_rw: false,
                has_out_rw: false,
                incoming_edges: Vec::new(),
                outgoing_edges: Vec::new(),
                dro_t3_decision: None,
                used_uncontended_prepare_fast_path: true,
                used_candidate_free_prepare_fast_path: false,
            });
        }
        return Ok(PreparedConcurrentCommit {
            session_id,
            planned_commit_seq,
            txn_token: txn,
            begin_seq,
            read_keys: Vec::new(),
            read_key_summary: SharedWitnessKeySummary::default(),
            write_keys: Vec::new(),
            write_key_summary: SharedWitnessKeySummary::default(),
            write_set_pages,
            distinct_held_lock_pages,
            has_in_rw: false,
            has_out_rw: false,
            incoming_edges: Vec::new(),
            outgoing_edges: Vec::new(),
            dro_t3_decision: None,
            used_uncontended_prepare_fast_path: true,
            used_candidate_free_prepare_fast_path: false,
        });
    }

    let Some((sorted_read_keys, read_key_summary, sorted_write_keys, write_key_summary)) =
        hydrate_finalize_witness_state(registry, session_id)
    else {
        if let Some(mut handle) = registry.get_mut(session_id) {
            release_tracked_page_locks(lock_table, &handle, txn_id);
            handle.mark_aborted();
        } else {
            lock_table.release_all(txn_id);
        }
        return Err((MvccError::InvalidState, FcwResult::Clean));
    };

    if sorted_read_keys.is_empty() && sorted_write_keys.is_empty() {
        return Ok(PreparedConcurrentCommit {
            session_id,
            planned_commit_seq,
            txn_token: txn,
            begin_seq,
            read_keys: sorted_read_keys,
            read_key_summary,
            write_keys: sorted_write_keys,
            write_key_summary,
            write_set_pages,
            distinct_held_lock_pages,
            has_in_rw: false,
            has_out_rw: false,
            incoming_edges: Vec::new(),
            outgoing_edges: Vec::new(),
            dro_t3_decision: None,
            used_uncontended_prepare_fast_path: false,
            used_candidate_free_prepare_fast_path: true,
        });
    }

    // bd-v9e8q: the end of this transaction's interval for the concurrency
    // tests below. It has not committed, so every peer that is active now or
    // has committed began before its commit. `planned_commit_seq` is the
    // connection's pager-visible frontier, which is this transaction's own
    // snapshot + 1 while it holds that snapshot; as the end it dropped every
    // peer that began after a commit that followed this snapshot, and an rw
    // edge with such a peer surfaced only at finalize, after the physical
    // commit, too late to abort. Finalize keeps the real commit sequence.
    let interval_end = CommitSeq::new(u64::MAX);

    if sorted_read_keys.is_empty() {
        let views = registry
            .iter_active()
            .filter_map(|(_, handle)| {
                let mut guard = handle.lock();
                guard.is_active().then(|| HandleView::new(&mut guard))
            })
            .collect::<Vec<_>>();
        let active_reader_candidates =
            active_incoming_candidates(&views, txn, interval_end, &write_key_summary);
        let committed_reader_candidates =
            registry.committed_reader_candidates(txn, begin_seq, interval_end, &write_key_summary);
        if active_reader_candidates.is_empty() && committed_reader_candidates.is_empty() {
            return Ok(PreparedConcurrentCommit {
                session_id,
                planned_commit_seq,
                txn_token: txn,
                begin_seq,
                read_keys: sorted_read_keys,
                read_key_summary,
                write_keys: sorted_write_keys,
                write_key_summary,
                write_set_pages,
                distinct_held_lock_pages,
                has_in_rw: false,
                has_out_rw: false,
                incoming_edges: Vec::new(),
                outgoing_edges: Vec::new(),
                dro_t3_decision: None,
                used_uncontended_prepare_fast_path: false,
                used_candidate_free_prepare_fast_path: true,
            });
        }

        let incoming_edges = discover_incoming_edges(
            txn,
            begin_seq,
            interval_end,
            &sorted_write_keys,
            &active_reader_candidates,
            &committed_reader_candidates,
        );
        record_prepare_conflict_heat(
            txn,
            planned_commit_seq,
            &incoming_edges,
            &[],
            &write_set_pages,
            registry.conflict_topology_domain().as_ref(),
        );
        let dro_t3_decision = evaluate_prepare_t3_dro(
            txn,
            &incoming_edges,
            &[],
            registry.active_count(),
            registry.committed_readers.len(),
            registry.committed_writers.len(),
        );
        if incoming_edges
            .iter()
            .any(|edge| !edge.source_is_active && edge.source_has_in_rw)
        {
            if !quiet && lock_table.observer().is_some() {
                emit_ssi_abort(
                    lock_table.observer(),
                    txn,
                    fsqlite_observability::SsiAbortCategory::CommittedPivot,
                    Some(incoming_edges.len()),
                    Some(0), // This write-only validation has no outgoing read edges.
                );
            }
            tracing::warn!(
                ?txn,
                dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
                dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
                "SSI validation aborted"
            );
            return Err((
                MvccError::BusySnapshot,
                FcwResult::Abort {
                    reason: SsiAbortReason::CommittedPivot,
                },
            ));
        }

        return Ok(PreparedConcurrentCommit {
            session_id,
            planned_commit_seq,
            txn_token: txn,
            begin_seq,
            read_keys: sorted_read_keys,
            read_key_summary,
            write_keys: sorted_write_keys,
            write_key_summary,
            write_set_pages,
            distinct_held_lock_pages,
            has_in_rw: !incoming_edges.is_empty(),
            has_out_rw: false,
            incoming_edges,
            outgoing_edges: Vec::new(),
            dro_t3_decision,
            used_uncontended_prepare_fast_path: false,
            used_candidate_free_prepare_fast_path: false,
        });
    }

    // Step 2: Discover SSI edges without publishing side effects yet.
    let views = registry
        .iter_active()
        .filter_map(|(_, handle)| {
            let mut guard = handle.lock();
            guard.is_active().then(|| HandleView::new(&mut guard))
        })
        .collect::<Vec<_>>();
    let active_reader_candidates =
        active_incoming_candidates(&views, txn, interval_end, &write_key_summary);
    let active_writer_candidates =
        active_outgoing_candidates(&views, txn, interval_end, &read_key_summary);
    let committed_reader_candidates =
        registry.committed_reader_candidates(txn, begin_seq, interval_end, &write_key_summary);
    let committed_writer_candidates =
        registry.committed_writer_candidates(txn, begin_seq, interval_end, &read_key_summary);
    if active_reader_candidates.is_empty()
        && active_writer_candidates.is_empty()
        && committed_reader_candidates.is_empty()
        && committed_writer_candidates.is_empty()
    {
        return Ok(PreparedConcurrentCommit {
            session_id,
            planned_commit_seq,
            txn_token: txn,
            begin_seq,
            read_keys: sorted_read_keys,
            read_key_summary,
            write_keys: sorted_write_keys,
            write_key_summary,
            write_set_pages,
            distinct_held_lock_pages,
            has_in_rw: false,
            has_out_rw: false,
            incoming_edges: Vec::new(),
            outgoing_edges: Vec::new(),
            dro_t3_decision: None,
            used_uncontended_prepare_fast_path: false,
            used_candidate_free_prepare_fast_path: true,
        });
    }

    let incoming_edges = discover_incoming_edges(
        txn,
        begin_seq,
        interval_end,
        &sorted_write_keys,
        &active_reader_candidates,
        &committed_reader_candidates,
    );
    let outgoing_edges = discover_outgoing_edges(
        txn,
        begin_seq,
        interval_end,
        &sorted_read_keys,
        &active_writer_candidates,
        &committed_writer_candidates,
    );
    record_prepare_conflict_heat(
        txn,
        planned_commit_seq,
        &incoming_edges,
        &outgoing_edges,
        &write_set_pages,
        registry.conflict_topology_domain().as_ref(),
    );

    let has_in_rw = !incoming_edges.is_empty();
    let has_out_rw = !outgoing_edges.is_empty();
    let dro_t3_decision = evaluate_prepare_t3_dro(
        txn,
        &incoming_edges,
        &outgoing_edges,
        registry.active_count(),
        registry.committed_readers.len(),
        registry.committed_writers.len(),
    );

    let abort_reason = if has_in_rw && has_out_rw {
        Some(SsiAbortReason::Pivot)
    } else if incoming_edges
        .iter()
        .chain(&outgoing_edges)
        .any(|edge| !edge.source_is_active && edge.source_has_in_rw)
    {
        Some(SsiAbortReason::CommittedPivot)
    } else {
        None
    };

    if let Some(reason) = abort_reason {
        let category = match reason {
            SsiAbortReason::Pivot => fsqlite_observability::SsiAbortCategory::Pivot,
            SsiAbortReason::CommittedPivot => {
                fsqlite_observability::SsiAbortCategory::CommittedPivot
            }
            SsiAbortReason::MarkedForAbort => {
                fsqlite_observability::SsiAbortCategory::MarkedForAbort
            }
        };
        if !quiet && lock_table.observer().is_some() {
            emit_ssi_abort(
                lock_table.observer(),
                txn,
                category,
                Some(incoming_edges.len()),
                Some(outgoing_edges.len()),
            );
        }
        tracing::warn!(
            ?txn,
            ?reason,
            dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
            dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
            "SSI validation aborted"
        );
        return Err((MvccError::BusySnapshot, FcwResult::Abort { reason }));
    }

    Ok(PreparedConcurrentCommit {
        session_id,
        planned_commit_seq,
        txn_token: txn,
        begin_seq,
        read_keys: sorted_read_keys,
        read_key_summary,
        write_keys: sorted_write_keys,
        write_key_summary,
        write_set_pages,
        distinct_held_lock_pages,
        has_in_rw,
        has_out_rw,
        incoming_edges,
        outgoing_edges,
        dro_t3_decision,
        used_uncontended_prepare_fast_path: false,
        used_candidate_free_prepare_fast_path: false,
    })
}

/// Commit a concurrent transaction, running only first-committer-wins and
/// skipping the Cahill/Fekete SSI edge discovery + pivot check.
///
/// This is the "fast path" entry point used when the `SsiEProcessGate` (see
/// [`crate::ssi_eprocess_gate::SsiEProcessGate`]) certifies that the current
/// commit's coarse conflict pattern is inside a pivot-free safe region.
///
/// **Safety:** FCW is always preserved — it is required for MVCC invariants
/// INV-1/2/3 (first-committer-wins blocks write-write conflicts regardless
/// of SSI). Only the edge-discovery + pivot-detection step is skipped. The
/// returned plan is structurally indistinguishable from the
/// `used_candidate_free_prepare_fast_path` branch of
/// [`prepare_concurrent_commit_with_ssi`] — `finalize` treats it as having
/// no incoming/outgoing edges.
///
/// This function must only be called under `write_merge = LAB_UNSAFE`. The
/// gate consultation happens at the caller; this entry point just implements
/// the FCW-only shape.
///
/// # Errors
///
/// Returns `Err` if FCW detects a base-drift conflict (the conservative
/// write-write check), or if the handle is missing / marked for abort.
pub fn prepare_concurrent_commit_fcw_only(
    registry: &mut ConcurrentRegistry,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    session_id: u64,
    planned_commit_seq: CommitSeq,
) -> Result<PreparedConcurrentCommit, (MvccError, FcwResult)> {
    let (txn_id, commit_view, quiet) = {
        let handle = registry
            .get(session_id)
            .ok_or((MvccError::InvalidState, FcwResult::Clean))?;
        if !handle.is_active() {
            return Err((MvccError::InvalidState, FcwResult::Clean));
        }
        let quiet = handle.observation_quiet();

        // FCW (Step 1) — mandatory for MVCC write-write invariants.
        let fcw_result = validate_first_committer_wins_in_domain(
            &handle,
            commit_index,
            registry.conflict_topology_domain().as_ref(),
        );
        record_prepare_fcw_conflicts(
            &fcw_result,
            commit_index,
            lock_table,
            handle.token().id,
            quiet,
        );
        let view = if !matches!(fcw_result, FcwResult::Clean) {
            Err(fcw_result)
        } else {
            let (write_set_pages, distinct_held_lock_pages) = handle.collect_commit_page_sets();
            Ok((
                handle.token(),
                handle.begin_seq(),
                write_set_pages,
                distinct_held_lock_pages,
                handle.is_marked_for_abort(),
            ))
        };
        (handle.txn_token().id, view, quiet)
    };
    let (txn, begin_seq, write_set_pages, distinct_held_lock_pages, marked_for_abort) =
        match commit_view {
            Ok(view) => view,
            Err(fcw_result) => {
                if let Some(mut handle) = registry.get_mut(session_id) {
                    release_tracked_page_locks(lock_table, &handle, txn_id);
                    handle.mark_aborted();
                } else {
                    lock_table.release_all(txn_id);
                }
                return Err((MvccError::BusySnapshot, fcw_result));
            }
        };

    if marked_for_abort {
        // FCW-only preparation still honors an existing abort mark. No SSI
        // edge discovery ran here, so report the counts as unmeasured.
        if !quiet && lock_table.observer().is_some() {
            emit_ssi_abort(
                lock_table.observer(),
                txn,
                fsqlite_observability::SsiAbortCategory::MarkedForAbort,
                None,
                None,
            );
        }
        tracing::warn!(
            txn = %txn_id,
            "prepare_concurrent_commit_fcw_only: marked_for_abort"
        );
        if let Some(mut handle) = registry.get_mut(session_id) {
            release_tracked_page_locks(lock_table, &handle, txn_id);
            handle.mark_aborted();
        } else {
            lock_table.release_all(txn_id);
        }
        return Err((MvccError::BusySnapshot, FcwResult::Clean));
    }

    // Hydrate the witness state so finalize can emit the committed-conflict
    // history the same way it would on the candidate-free fast path — this
    // keeps the committed-readers/writers ledger honest even when the gate
    // skips validation on the *current* commit.
    let Some((sorted_read_keys, read_key_summary, sorted_write_keys, write_key_summary)) =
        hydrate_finalize_witness_state(registry, session_id)
    else {
        if let Some(mut handle) = registry.get_mut(session_id) {
            release_tracked_page_locks(lock_table, &handle, txn_id);
            handle.mark_aborted();
        } else {
            lock_table.release_all(txn_id);
        }
        return Err((MvccError::InvalidState, FcwResult::Clean));
    };

    Ok(PreparedConcurrentCommit {
        session_id,
        planned_commit_seq,
        txn_token: txn,
        begin_seq,
        read_keys: sorted_read_keys,
        read_key_summary,
        write_keys: sorted_write_keys,
        write_key_summary,
        write_set_pages,
        distinct_held_lock_pages,
        has_in_rw: false,
        has_out_rw: false,
        incoming_edges: Vec::new(),
        outgoing_edges: Vec::new(),
        dro_t3_decision: None,
        used_uncontended_prepare_fast_path: false,
        used_candidate_free_prepare_fast_path: true,
    })
}

/// Publish a previously prepared concurrent commit after physical pager commit.
///
/// Applies SSI side effects (T3 propagation), records committed conflict
/// history, updates the commit index, and releases page locks.
#[allow(clippy::too_many_lines)]
pub fn finalize_prepared_concurrent_commit_with_ssi(
    registry: &mut ConcurrentRegistry,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    prepared: &PreparedConcurrentCommit,
    committed_seq: CommitSeq,
) {
    debug_assert!(
        committed_seq >= prepared.planned_commit_seq,
        "final commit sequence {committed_seq} must not move backwards from planning frontier {} (session {}, tracked pages {})",
        prepared.planned_commit_seq,
        prepared.session_id,
        prepared.write_set_pages.len(),
    );

    let txn_id = prepared.txn_token.id;

    if prepared.used_uncontended_prepare_fast_path()
        && registry.can_use_uncontended_finalize_fast_path(prepared.session_id, prepared.begin_seq)
    {
        commit_index.batch_update(&prepared.write_set_pages, committed_seq);
        lock_table.release_set(prepared.held_lock_pages().iter().copied(), txn_id);
        finalize_prepared_session_state(registry, prepared.session_id, false, false, "uncontended");
        registry.prune_committed_conflict_history();
        return;
    }

    let hydrated_witness_state;
    let (read_keys, read_key_summary, write_keys, write_key_summary): (
        &[WitnessKey],
        &SharedWitnessKeySummary,
        &[WitnessKey],
        &SharedWitnessKeySummary,
    ) = if prepared.used_uncontended_prepare_fast_path() {
        hydrated_witness_state = hydrate_finalize_witness_state(registry, prepared.session_id)
            .unwrap_or_else(|| {
                (
                    prepared.read_keys.clone(),
                    prepared.read_key_summary.clone(),
                    prepared.write_keys.clone(),
                    prepared.write_key_summary.clone(),
                )
            });
        (
            &hydrated_witness_state.0,
            &hydrated_witness_state.1,
            &hydrated_witness_state.2,
            &hydrated_witness_state.3,
        )
    } else {
        (
            &prepared.read_keys,
            &prepared.read_key_summary,
            &prepared.write_keys,
            &prepared.write_key_summary,
        )
    };

    if prepared.incoming_edges.is_empty()
        && prepared.outgoing_edges.is_empty()
        && read_keys.is_empty()
        && write_keys.is_empty()
    {
        commit_index.batch_update(&prepared.write_set_pages, committed_seq);
        lock_table.release_set(prepared.held_lock_pages().iter().copied(), txn_id);
        if let Some(mut handle) = registry.get_mut(prepared.session_id)
            && handle.is_active()
        {
            handle.has_in_rw.set(false);
            handle.has_out_rw.set(false);
            handle.mark_committed();
        }
        registry.prune_committed_conflict_history();
        return;
    }

    if prepared.incoming_edges.is_empty()
        && prepared.outgoing_edges.is_empty()
        && read_keys.is_empty()
    {
        let active_views: Vec<HandleView> = registry
            .iter_active_handles()
            .map(|(_, handle)| {
                let mut guard = handle.lock();
                HandleView::new(&mut guard)
            })
            .collect();
        let active_reader_candidates = active_incoming_candidates(
            &active_views,
            prepared.txn_token,
            committed_seq,
            write_key_summary,
        );
        let committed_reader_candidates = registry.committed_reader_candidates(
            prepared.txn_token,
            prepared.begin_seq,
            committed_seq,
            write_key_summary,
        );
        if active_reader_candidates.is_empty() && committed_reader_candidates.is_empty() {
            commit_index.batch_update(&prepared.write_set_pages, committed_seq);
            lock_table.release_set(prepared.held_lock_pages().iter().copied(), txn_id);
            if let Some(mut handle) = registry.get_mut(prepared.session_id)
                && handle.is_active()
            {
                handle.has_in_rw.set(false);
                handle.has_out_rw.set(false);
                handle.mark_committed();
            }
            // This branch has no read keys, so only a writer record.
            registry.push_finalized_history_then_prune(&FinalizedHistory {
                token: prepared.txn_token,
                begin_seq: prepared.begin_seq,
                commit_seq: committed_seq,
                had_in_rw: false,
                had_out_rw: false,
                read_keys,
                read_key_summary,
                write_keys,
                write_key_summary,
            });
            return;
        }
    }

    // Re-scan against current active state to capture overlap edges that may
    // appear after prepare but before finalize. This keeps committed pivot
    // decisions deterministic.
    let active_views: Vec<HandleView> = registry
        .iter_active_handles()
        .map(|(_, handle)| {
            let mut guard = handle.lock();
            HandleView::new(&mut guard)
        })
        .collect();
    let active_reader_candidates = active_incoming_candidates(
        &active_views,
        prepared.txn_token,
        committed_seq,
        write_key_summary,
    );
    let active_writer_candidates = active_outgoing_candidates(
        &active_views,
        prepared.txn_token,
        committed_seq,
        read_key_summary,
    );
    let committed_reader_candidates = registry.committed_reader_candidates(
        prepared.txn_token,
        prepared.begin_seq,
        committed_seq,
        write_key_summary,
    );
    let committed_writer_candidates = registry.committed_writer_candidates(
        prepared.txn_token,
        prepared.begin_seq,
        committed_seq,
        read_key_summary,
    );
    if prepared.incoming_edges.is_empty()
        && prepared.outgoing_edges.is_empty()
        && active_reader_candidates.is_empty()
        && active_writer_candidates.is_empty()
        && committed_reader_candidates.is_empty()
        && committed_writer_candidates.is_empty()
    {
        commit_index.batch_update(&prepared.write_set_pages, committed_seq);
        lock_table.release_set(prepared.held_lock_pages().iter().copied(), txn_id);
        if let Some(mut handle) = registry.get_mut(prepared.session_id)
            && handle.is_active()
        {
            handle.has_in_rw.set(false);
            handle.has_out_rw.set(false);
            handle.mark_committed();
        }
        registry.push_finalized_history_then_prune(&FinalizedHistory {
            token: prepared.txn_token,
            begin_seq: prepared.begin_seq,
            commit_seq: committed_seq,
            had_in_rw: false,
            had_out_rw: false,
            read_keys,
            read_key_summary,
            write_keys,
            write_key_summary,
        });
        return;
    }

    let mut incoming_edges = prepared.incoming_edges.clone();
    let mut incoming_sources = incoming_edges.iter().map(|edge| edge.from).collect();
    merge_unique_incoming_edges(
        &mut incoming_edges,
        &mut incoming_sources,
        discover_incoming_edges(
            prepared.txn_token,
            prepared.begin_seq,
            committed_seq,
            write_keys,
            &active_reader_candidates,
            &committed_reader_candidates,
        ),
    );

    let mut outgoing_edges = prepared.outgoing_edges.clone();
    let mut outgoing_targets = outgoing_edges.iter().map(|edge| edge.to).collect();
    merge_unique_outgoing_edges(
        &mut outgoing_edges,
        &mut outgoing_targets,
        discover_outgoing_edges(
            prepared.txn_token,
            prepared.begin_seq,
            committed_seq,
            read_keys,
            &active_writer_candidates,
            &committed_writer_candidates,
        ),
    );

    let has_in_rw = !incoming_edges.is_empty();
    let has_out_rw = !outgoing_edges.is_empty();
    let dro_t3_decision = evaluate_prepare_t3_dro(
        prepared.txn_token,
        &incoming_edges,
        &outgoing_edges,
        registry.active_count(),
        registry.committed_readers.len(),
        registry.committed_writers.len(),
    );
    let should_abort_active_pivot = dro_t3_decision.is_none_or(|decision| decision.should_abort());

    // T3 propagation for active readers on incoming edges.
    for edge in &incoming_edges {
        if !edge.source_is_active {
            continue;
        }
        for (_, reader) in registry.iter_active_handles() {
            let reader = reader.lock();
            if !reader.is_active() || !same_txn_identity(reader.token(), edge.from) {
                continue;
            }
            reader.set_has_out_rw(true);
            if reader.has_in_rw() {
                if should_abort_active_pivot {
                    tracing::debug!(
                        pivot = ?edge.from,
                        dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
                        dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
                        "prepare/finalize T3 rule: active reader is pivot, marking for abort"
                    );
                    reader.set_marked_for_abort(true);
                } else {
                    tracing::debug!(
                        pivot = ?edge.from,
                        dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
                        dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
                        "prepare/finalize T3 rule: active reader is pivot, DRO allows it to continue"
                    );
                }
            }
            break;
        }
    }

    // T3 propagation for active writers on outgoing edges.
    for edge in &outgoing_edges {
        if !edge.source_is_active {
            continue;
        }
        for (_, writer) in registry.iter_active_handles() {
            let writer = writer.lock();
            if !writer.is_active() || !same_txn_identity(writer.token(), edge.to) {
                continue;
            }
            writer.set_has_in_rw(true);
            if writer.has_out_rw() {
                if should_abort_active_pivot {
                    tracing::debug!(
                        pivot = ?edge.to,
                        dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
                        dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
                        "prepare/finalize T3 rule: active writer is pivot, marking for abort"
                    );
                    writer.set_marked_for_abort(true);
                } else {
                    tracing::debug!(
                        pivot = ?edge.to,
                        dro_penalty = dro_t3_decision.map_or(0.0, |decision| decision.cvar_penalty),
                        dro_threshold = dro_t3_decision.map_or(0.0, |decision| decision.threshold),
                        "prepare/finalize T3 rule: active writer is pivot, DRO allows it to continue"
                    );
                }
            }
            break;
        }
    }

    commit_index.batch_update(&prepared.write_set_pages, committed_seq);
    lock_table.release_set(prepared.held_lock_pages().iter().copied(), txn_id);
    finalize_prepared_session_state(
        registry,
        prepared.session_id,
        has_in_rw,
        has_out_rw,
        "edgeful",
    );

    registry.push_finalized_history_then_prune(&FinalizedHistory {
        token: prepared.txn_token,
        begin_seq: prepared.begin_seq,
        commit_seq: committed_seq,
        had_in_rw: has_in_rw,
        had_out_rw: has_out_rw,
        read_keys,
        read_key_summary,
        write_keys,
        write_key_summary,
    });
}

#[allow(clippy::too_many_lines)]
pub fn concurrent_commit_with_ssi(
    registry: &mut ConcurrentRegistry,
    commit_index: &CommitIndex,
    lock_table: &InProcessPageLockTable,
    session_id: u64,
    assign_commit_seq: CommitSeq,
) -> Result<CommitSeq, (MvccError, FcwResult)> {
    let prepared = match prepare_concurrent_commit_with_ssi(
        registry,
        commit_index,
        lock_table,
        session_id,
        assign_commit_seq,
    ) {
        Ok(p) => p,
        Err(e) => {
            if let Some(shared_handle) = registry.remove(session_id) {
                {
                    let mut handle = shared_handle.lock();
                    concurrent_abort(&mut handle, lock_table);
                }
                registry.recycle_handle(shared_handle);
            }
            return Err(e);
        }
    };
    finalize_prepared_concurrent_commit_with_ssi(
        registry,
        commit_index,
        lock_table,
        &prepared,
        assign_commit_seq,
    );
    Ok(assign_commit_seq)
}

/// Abort a concurrent transaction, releasing all page locks.
pub fn concurrent_abort(handle: &mut ConcurrentHandle, lock_table: &InProcessPageLockTable) {
    release_tracked_page_locks(lock_table, handle, handle.txn_token().id);
    handle.mark_aborted();
}

/// Finalize a concurrent transaction that has no remaining staged writes.
///
/// `ROLLBACK TO` deliberately preserves page locks for the outer transaction
/// window.  If those writes are all rolled back, the commit path may become
/// logically read-only while still owning locks.  This helper releases that
/// preserved lock surface and marks the handle committed.
pub fn concurrent_commit_read_only(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
) {
    debug_assert!(
        handle.write_set_pages().is_empty(),
        "read-only concurrent commit cannot finalize tracked write/conflict pages"
    );
    release_tracked_page_locks(lock_table, handle, handle.txn_token().id);
    handle.mark_committed();
}

/// Create a savepoint within a concurrent transaction.
///
/// Captures the current write set state so it can be restored on
/// `ROLLBACK TO`.  Page locks are NOT captured (they persist across
/// rollback).
pub fn concurrent_savepoint(
    handle: &mut ConcurrentHandle,
    name: &str,
) -> Result<ConcurrentSavepoint, MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    // bd-5310l: O(dirty-since-last-savepoint) refresh + Arc clone, instead of
    // rebuilding the whole conflict-tracking snapshot per statement.
    // bd-589a3: nothing here may walk the whole write set; every DML
    // statement of a concurrent transaction opens one of these.
    let page_states_snapshot = handle.refresh_savepoint_snapshot_cache();
    Ok(ConcurrentSavepoint {
        name: name.to_owned(),
        page_states_snapshot,
    })
}

/// Rollback to a savepoint within a concurrent transaction.
///
/// Restores the write set to the state captured by the savepoint.
/// Page locks are NOT released (per spec §5.4).
/// The snapshot remains active for continued operations.
pub fn concurrent_rollback_to_savepoint(
    handle: &mut ConcurrentHandle,
    lock_table: &InProcessPageLockTable,
    savepoint: &ConcurrentSavepoint,
) -> Result<(), MvccError> {
    if !handle.is_active() {
        return Err(MvccError::InvalidState);
    }
    let txn_id = handle.txn_token().id;
    let mut reacquired_pages = Vec::new();
    let observe = !handle.observation_quiet();
    for &page in savepoint.page_states_snapshot.keys() {
        if !handle.page_state(page).is_some_and(|state| state.held_lock) {
            if lock_table
                .try_acquire_observed(page, txn_id, observe)
                .is_err()
            {
                for reacquired in reacquired_pages {
                    lock_table.release(reacquired, txn_id);
                }
                return Err(MvccError::Busy);
            }
            reacquired_pages.push(page);
        }
    }

    let mut restored: PageMap<PageTxnState> = PageMap::with_capacity_and_hasher(
        handle
            .page_states
            .len()
            .max(savepoint.page_states_snapshot.len()),
        PageNumberBuildHasher::default(),
    );

    for (&page, snapshot_state) in savepoint.page_states_snapshot.iter() {
        restored.insert(
            page,
            PageTxnState {
                staged_data: snapshot_state.staged_data.clone(),
                has_staged_write: snapshot_state.has_staged_write,
                is_freed: snapshot_state.is_freed,
                is_conflict_only: snapshot_state.is_conflict_only,
                held_lock: true,
                metadata_exempt: snapshot_state.metadata_exempt,
                merged_base_seq: None,
            },
        );
    }

    for (&page, state) in &handle.page_states {
        if state.held_lock {
            restored.entry(page).or_insert_with(|| PageTxnState {
                held_lock: true,
                ..PageTxnState::default()
            });
        }
    }

    handle.page_states = restored;
    // Wholesale replacement above invalidates the incremental savepoint
    // snapshot cache; the next savepoint rebuilds it in full (bd-5310l).
    handle.invalidate_savepoint_snapshot_cache();
    // ...and the tracked write-conflict pages of the SSI view parts.
    handle.invalidate_view_parts();
    // An entry written since the savepoint is gone, but not what the caller
    // learned from its insert: that no other entry had its key.
    handle.uncover_leaf_reads(|_, _| true);
    Ok(())
}

/// Check whether a transaction mode supports concurrent writers.
#[must_use]
pub const fn is_concurrent_mode(mode: TransactionMode) -> bool {
    matches!(mode, TransactionMode::Concurrent)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::{BTreeMap, BTreeSet},
        sync::Arc,
    };

    use fsqlite_types::{
        CommitSeq, PageData, PageNumber, PageSize, SchemaEpoch, Snapshot, TxnEpoch, TxnId,
        TxnToken, WitnessKey,
    };
    use proptest::{
        collection::vec as prop_vec,
        prelude::*,
        test_runner::{Config as ProptestConfig, TestCaseError},
    };

    use crate::core_types::{CommitIndex, InProcessPageLockTable, TransactionState};
    use crate::lifecycle::MvccError;
    use crate::observability::{
        conflict_heat_telemetry_snapshot, reset_conflict_heat_telemetry,
        set_conflict_heat_telemetry_enabled, set_conflict_heat_test_capture_enabled,
    };
    use crate::ssi_validation::{ActiveTxnView, SsiAbortReason};

    use super::{
        ActiveEdgeDiscoveryIndex, ChangedLeaf, ChangedRows, CommittedHistory, CommittedReaderInfo,
        CommittedWriterInfo, ConcurrentHandle, ConcurrentRegistry, FcwResult, HandleView,
        HandleViewFlags, HandleViewParts, LEAF_COMPARISONS, MAX_CONCURRENT_WRITERS,
        OwnerAllocationDomain, WitnessKeySummary, WitnessSummaries, active_incoming_candidates,
        active_outgoing_candidates, concurrent_abort, concurrent_clear_page_state,
        concurrent_commit, concurrent_commit_read_only, concurrent_commit_with_ssi,
        concurrent_free_page, concurrent_is_metadata_exempt, concurrent_mark_metadata_exempt,
        concurrent_page_is_freed, concurrent_page_is_synthetic_conflict_only,
        concurrent_page_read_status, concurrent_page_state, concurrent_prepare_write_page,
        concurrent_read_page, concurrent_restore_page_state, concurrent_rollback_to_savepoint,
        concurrent_savepoint, concurrent_stage_prepared_write_marker,
        concurrent_track_write_conflict_page, concurrent_write_metadata_page,
        concurrent_write_page, finalize_prepared_concurrent_commit_with_ssi,
        prepare_concurrent_commit_with_ssi, record_registry_commit_lock_hold,
        record_registry_commit_lock_hold_decomposed, record_registry_commit_lock_wait,
        registry_commit_lock_metrics, reset_registry_commit_lock_metrics, same_txn_identity,
        summarize_witness_keys, validate_first_committer_wins, witness_is_page,
    };

    fn test_snapshot(high: u64) -> Snapshot {
        Snapshot {
            high: CommitSeq::new(high),
            schema_epoch: SchemaEpoch::ZERO,
        }
    }

    fn test_page(n: u32) -> PageNumber {
        PageNumber::new(n).expect("page number must be nonzero")
    }

    fn test_data() -> PageData {
        PageData::zeroed(PageSize::DEFAULT)
    }

    fn test_token(id: u64) -> TxnToken {
        TxnToken::new(
            TxnId::new(id).expect("test transaction id"),
            TxnEpoch::new(id as u32 + 1),
        )
    }

    #[test]
    fn external_token_registration_preserves_epoch_and_rejects_reuse() {
        let mut registry = ConcurrentRegistry::new();
        let token = TxnToken::new(TxnId::new(700).unwrap(), TxnEpoch::new(41));
        let session = registry
            .begin_concurrent_with_token(test_snapshot(10), false, token)
            .unwrap();
        assert_eq!(session, 1);
        assert_ne!(session, token.id.get());
        {
            let handle = registry.get(session).unwrap();
            assert_eq!(handle.txn_token(), token);
            assert!(!handle.serializable());
        }
        for refused in [
            token,
            TxnToken::new(token.id, TxnEpoch::new(42)),
            test_token(699),
        ] {
            assert_eq!(
                registry.begin_concurrent_with_token(test_snapshot(99), true, refused),
                Err(MvccError::InvalidState)
            );
            assert_eq!(registry.next_session_id, 2);
            assert_eq!(registry.last_owner_id, 700);
            assert_eq!(registry.epoch_counter, 0);
            assert_eq!(registry.active_count(), 1);
            assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));
            assert_eq!(registry.get(session).unwrap().txn_token(), token);
        }
        assert!(registry.remove_and_recycle(session));
        assert_eq!(registry.recycled_handles.len(), 1);
        assert_eq!(
            registry.begin_concurrent_with_token(test_snapshot(20), true, token),
            Err(MvccError::InvalidState),
            "removing a session must not make its owner reusable"
        );
        assert_eq!(registry.recycled_handles.len(), 1);

        let next_token = TxnToken::new(TxnId::new(900).unwrap(), TxnEpoch::new(u32::MAX));
        let next = registry
            .begin_concurrent_with_token(test_snapshot(20), true, next_token)
            .unwrap();
        assert_eq!(next, 2);
        assert!(registry.recycled_handles.is_empty());
        assert_eq!(registry.get(next).unwrap().txn_token(), next_token);
        assert!(registry.get(next).unwrap().serializable());
        let last_token = TxnToken::new(TxnId::new(901).unwrap(), TxnEpoch::new(1));
        let last = registry
            .begin_concurrent_with_token(test_snapshot(30), true, last_token)
            .unwrap();
        assert_eq!(last, 3);
        assert_eq!(registry.get(last).unwrap().txn_token(), last_token);
        assert_eq!(registry.epoch_counter, 0);
    }

    #[test]
    fn owner_allocation_domain_refuses_mixing_and_survives_recycling() {
        let state = |registry: &ConcurrentRegistry| {
            (
                registry.owner_allocation_domain,
                registry.next_session_id,
                registry.last_owner_id,
                registry.epoch_counter,
                registry.active_count(),
                registry.active_snapshot_entries(),
                registry.gc_horizon_counts.clone(),
                registry.recycled_handles.len(),
            )
        };
        for external_first in [true, false] {
            let mut registry = ConcurrentRegistry::new();
            let locks = InProcessPageLockTable::new();
            let first = if external_first {
                registry.begin_concurrent_with_token(test_snapshot(10), false, test_token(700))
            } else {
                registry.begin_concurrent_with_isolation(test_snapshot(10), false)
            }
            .unwrap();
            let token = registry.get(first).unwrap().txn_token();
            let page = test_page(11);
            {
                let mut handle = registry.get_mut(first).unwrap();
                concurrent_write_page(&mut handle, &locks, page, test_data()).unwrap();
            }
            for retired in [false, true] {
                if retired {
                    concurrent_abort(&mut registry.get_mut(first).unwrap(), &locks);
                    assert!(registry.remove_and_recycle(first));
                    assert_eq!(registry.recycled_handles.len(), 1);
                }
                let before = state(&registry);
                let refused = if external_first {
                    registry.begin_concurrent(test_snapshot(99))
                } else {
                    registry.begin_concurrent_with_token(test_snapshot(99), true, test_token(700))
                };
                assert_eq!(refused, Err(MvccError::InvalidState));
                assert_eq!(state(&registry), before);
                if retired {
                    assert_eq!(locks.holder(page), None);
                    assert_eq!(registry.recycled_handles[0].lock().txn_token(), token);
                } else {
                    let handle = registry.get(first).unwrap();
                    assert_eq!(handle.txn_token(), token);
                    assert!(!handle.serializable());
                    assert_eq!(locks.holder(page), Some(token.id));
                    assert_eq!(concurrent_read_page(&handle, page), Some(&test_data()));
                }
            }
            let next = if external_first {
                registry.begin_concurrent_with_token(test_snapshot(20), true, test_token(701))
            } else {
                registry.begin_concurrent(test_snapshot(20))
            }
            .unwrap();
            assert_eq!(next, 2);
            assert!(registry.recycled_handles.is_empty());
            assert_eq!(
                registry.get(next).unwrap().txn_token().id.get(),
                if external_first { 701 } else { 2 },
                "a refused mixed admission must not consume the next valid owner"
            );
        }
    }

    #[test]
    fn failed_first_admission_does_not_select_an_allocation_domain() {
        let mut registry = ConcurrentRegistry::new();
        registry.next_session_id = u64::MAX;
        assert_eq!(
            registry.begin_concurrent(test_snapshot(10)),
            Err(MvccError::TxnIdExhausted)
        );
        assert_eq!(registry.owner_allocation_domain, None);
        assert_eq!(registry.last_owner_id, 0);
        assert_eq!(registry.epoch_counter, 0);
        assert_eq!(registry.next_session_id, u64::MAX);
        assert_eq!(registry.active_count(), 0);
        assert!(registry.active_snapshot_entries().is_empty());
        assert!(registry.gc_horizon_counts.is_empty());
        assert!(registry.recycled_handles.is_empty());
        registry.next_session_id = 1;
        let token = test_token(700);
        let session = registry
            .begin_concurrent_with_token(test_snapshot(20), true, token)
            .unwrap();
        assert_eq!(session, 1);
        assert_eq!(registry.get(session).unwrap().txn_token(), token);
        assert_eq!(
            registry.owner_allocation_domain,
            Some(OwnerAllocationDomain::External)
        );
    }

    #[test]
    fn external_token_registration_exhaustion_and_capacity_leave_state_unchanged() {
        // Deserialization can supply a nonzero value in the sentinel domain;
        // admission must enforce TxnId's stricter 62-bit owner range as well.
        let decoded = serde_json::from_str::<TxnId>(&u64::MAX.to_string()).unwrap();
        let mut invalid = ConcurrentRegistry::new();
        assert_eq!(
            invalid.begin_concurrent_with_token(
                test_snapshot(10),
                true,
                TxnToken::new(decoded, TxnEpoch::new(1)),
            ),
            Err(MvccError::InvalidState)
        );
        assert_eq!(invalid.active_count(), 0);
        assert_eq!(invalid.next_session_id, 1);
        assert_eq!(invalid.last_owner_id, 0);
        assert_eq!(invalid.epoch_counter, 0);
        assert_eq!(invalid.owner_allocation_domain, None);
        assert!(invalid.active_snapshot_entries().is_empty());
        assert!(invalid.gc_horizon_counts.is_empty());
        let local = invalid.begin_concurrent(test_snapshot(20)).unwrap();
        assert_eq!(local, 1);
        assert_eq!(invalid.get(local).unwrap().txn_token().id.get(), 1);
        assert_eq!(
            invalid.owner_allocation_domain,
            Some(OwnerAllocationDomain::Local)
        );

        let mut registry = ConcurrentRegistry::new();
        let maximum = TxnToken::new(TxnId::new(TxnId::MAX_RAW).unwrap(), TxnEpoch::new(7));
        let session = registry
            .begin_concurrent_with_token(test_snapshot(10), true, maximum)
            .unwrap();
        assert_eq!(session, 1);
        assert_eq!(
            registry.begin_concurrent_with_token(test_snapshot(20), true, maximum),
            Err(MvccError::InvalidState)
        );
        assert_eq!(registry.next_session_id, 2);
        assert_eq!(registry.last_owner_id, TxnId::MAX_RAW);
        assert_eq!(registry.epoch_counter, 0);
        assert_eq!(registry.get(session).unwrap().txn_token(), maximum);

        let mut local_limit = ConcurrentRegistry::new();
        local_limit.last_owner_id = TxnId::MAX_RAW - 1;
        let local_max = local_limit.begin_concurrent(test_snapshot(10)).unwrap();
        assert_eq!(
            local_limit.get(local_max).unwrap().txn_token().id.get(),
            TxnId::MAX_RAW
        );
        assert_eq!(
            local_limit.begin_concurrent(test_snapshot(20)),
            Err(MvccError::TxnIdExhausted)
        );
        assert_eq!(local_limit.last_owner_id, TxnId::MAX_RAW);
        assert_eq!(local_limit.next_session_id, 2);
        assert_eq!(local_limit.epoch_counter, 1);
        assert_eq!(local_limit.active_count(), 1);
        assert_eq!(local_limit.gc_horizon(), Some(CommitSeq::new(10)));

        let mut exhausted = ConcurrentRegistry::new();
        exhausted.next_session_id = u64::MAX;
        assert_eq!(
            exhausted.begin_concurrent_with_token(test_snapshot(10), true, test_token(700)),
            Err(MvccError::TxnIdExhausted)
        );
        assert_eq!(exhausted.next_session_id, u64::MAX);
        assert_eq!(exhausted.last_owner_id, 0);
        assert_eq!(exhausted.active_count(), 0);
        assert_eq!(exhausted.owner_allocation_domain, None);
        exhausted.next_session_id = 1;
        exhausted.epoch_counter = u32::MAX;
        let wrapped = exhausted.begin_concurrent(test_snapshot(10)).unwrap();
        assert_eq!(exhausted.next_session_id, 2);
        assert_eq!(exhausted.last_owner_id, 1);
        assert_eq!(exhausted.epoch_counter, 0);
        assert_eq!(
            exhausted.owner_allocation_domain,
            Some(OwnerAllocationDomain::Local)
        );
        assert_eq!(
            exhausted.get(wrapped).unwrap().txn_token(),
            TxnToken::new(TxnId::new(1).unwrap(), TxnEpoch::new(0))
        );

        let mut full = ConcurrentRegistry::new();
        for _ in 0..MAX_CONCURRENT_WRITERS {
            full.begin_concurrent(test_snapshot(10)).unwrap();
        }
        let before = (full.next_session_id, full.last_owner_id, full.epoch_counter);
        assert_eq!(
            full.begin_concurrent_with_token(test_snapshot(99), false, test_token(700)),
            Err(MvccError::Busy)
        );
        assert_eq!(
            (full.next_session_id, full.last_owner_id, full.epoch_counter),
            before
        );
        assert_eq!(full.active_count(), MAX_CONCURRENT_WRITERS);
        assert_eq!(full.gc_horizon(), Some(CommitSeq::new(10)));
    }

    #[test]
    fn distinct_session_owner_controls_page_acquisition_and_cleanup() {
        let mut registry = ConcurrentRegistry::new();
        let locks = InProcessPageLockTable::new();
        let token = test_token(700);
        let session = registry
            .begin_concurrent_with_token(test_snapshot(10), true, token)
            .unwrap();
        let wrong_owner = TxnId::new(session).unwrap();
        let mut handle = registry.get_mut(session).unwrap();
        let written = test_page(11);
        concurrent_write_page(&mut handle, &locks, written, test_data()).unwrap();
        assert_eq!(locks.holder(written), Some(token.id));
        assert!(!locks.release(written, wrong_owner));
        assert_eq!(locks.holder(written), Some(token.id));

        let prepared_page = test_page(12);
        let empty = concurrent_page_state(&handle, prepared_page);
        concurrent_prepare_write_page(&mut handle, &locks, prepared_page).unwrap();
        assert_eq!(locks.holder(prepared_page), Some(token.id));
        concurrent_restore_page_state(&mut handle, &locks, &empty).unwrap();
        assert_eq!(locks.holder(prepared_page), None);
        let preowned = concurrent_page_state(&handle, written);
        concurrent_free_page(&mut handle, &locks, written).unwrap();
        concurrent_restore_page_state(&mut handle, &locks, &preowned).unwrap();
        assert_eq!(locks.holder(written), Some(token.id));
        assert!(concurrent_read_page(&handle, written).is_some());

        let conflict = test_page(13);
        concurrent_track_write_conflict_page(&mut handle, &locks, conflict).unwrap();
        assert_eq!(locks.holder(conflict), Some(token.id));
        concurrent_clear_page_state(&mut handle, &locks, conflict).unwrap();
        assert_eq!(locks.holder(conflict), None);
        let freed = test_page(14);
        concurrent_free_page(&mut handle, &locks, freed).unwrap();
        assert_eq!(locks.holder(freed), Some(token.id));

        // This unrelated lock belongs to the numeric session key. Teardown
        // must neither release it nor mistake it for this handle's owner.
        let unrelated = test_page(15);
        locks.try_acquire(unrelated, wrong_owner).unwrap();
        concurrent_abort(&mut handle, &locks);
        assert_eq!(locks.holder(written), None);
        assert_eq!(locks.holder(freed), None);
        assert_eq!(locks.holder(unrelated), Some(wrong_owner));
        assert!(locks.release(unrelated, wrong_owner));
    }

    #[test]
    fn distinct_session_owner_savepoint_reacquisition_and_read_only_release() {
        let mut registry = ConcurrentRegistry::new();
        let locks = InProcessPageLockTable::new();
        let token = test_token(700);
        let session = registry
            .begin_concurrent_with_token(test_snapshot(10), true, token)
            .unwrap();
        let mut handle = registry.get_mut(session).unwrap();
        let first = test_page(11);
        let second = test_page(12);
        let later = test_page(13);
        for page in [first, second] {
            concurrent_write_page(&mut handle, &locks, page, test_data()).unwrap();
        }
        let savepoint = concurrent_savepoint(&mut handle, "before_later").unwrap();
        concurrent_write_page(&mut handle, &locks, later, test_data()).unwrap();
        for page in [first, second] {
            concurrent_clear_page_state(&mut handle, &locks, page).unwrap();
        }
        let peer = TxnId::new(800).unwrap();
        // Block the final saved page so this attempt really reacquires an
        // earlier page before failing, regardless of the map's iteration order.
        let blocked = *savepoint.page_states_snapshot.keys().last().unwrap();
        let reacquired = if blocked == first { second } else { first };
        locks.try_acquire(blocked, peer).unwrap();
        assert_eq!(
            concurrent_rollback_to_savepoint(&mut handle, &locks, &savepoint),
            Err(MvccError::Busy)
        );
        assert_eq!(locks.holder(reacquired), None);
        assert_eq!(locks.holder(blocked), Some(peer));
        assert_eq!(locks.holder(later), Some(token.id));
        assert_eq!(handle.write_set_pages().as_slice(), &[later]);
        assert!(locks.release(blocked, peer));

        concurrent_rollback_to_savepoint(&mut handle, &locks, &savepoint).unwrap();
        for page in [first, second, later] {
            assert_eq!(locks.holder(page), Some(token.id));
            assert!(handle.holds_page_lock(page));
        }
        assert!(concurrent_read_page(&handle, first).is_some());
        assert!(concurrent_read_page(&handle, second).is_some());
        assert!(concurrent_read_page(&handle, later).is_none());
        for page in [first, second] {
            concurrent_clear_page_state(&mut handle, &locks, page).unwrap();
        }
        assert!(handle.write_set_pages().is_empty());
        assert_eq!(locks.holder(later), Some(token.id));
        concurrent_commit_read_only(&mut handle, &locks);
        assert_eq!(locks.holder(later), None);
        assert_eq!(locks.lock_count(), 0);
    }

    #[test]
    fn distinct_session_owner_commit_paths_preserve_prepared_ownership() {
        for path in ["direct", "ssi", "fcw", "ssi_detached", "fcw_detached"] {
            let mut registry = ConcurrentRegistry::new();
            let locks = InProcessPageLockTable::new();
            let index = CommitIndex::new();
            let token = test_token(700);
            let session = registry
                .begin_concurrent_with_token(test_snapshot(10), true, token)
                .unwrap();
            let page = test_page(11);
            {
                let mut handle = registry.get_mut(session).unwrap();
                concurrent_write_page(&mut handle, &locks, page, test_data()).unwrap();
            }
            assert_eq!(locks.holder(page), Some(token.id));
            if path == "direct" {
                let mut handle = registry.get_mut(session).unwrap();
                concurrent_commit(&mut handle, &index, &locks, CommitSeq::new(11)).unwrap();
            } else {
                let prepared = if path.starts_with("fcw") {
                    super::prepare_concurrent_commit_fcw_only(
                        &mut registry,
                        &index,
                        &locks,
                        session,
                        CommitSeq::new(11),
                    )
                } else {
                    prepare_concurrent_commit_with_ssi(
                        &mut registry,
                        &index,
                        &locks,
                        session,
                        CommitSeq::new(11),
                    )
                }
                .unwrap();
                assert_eq!(prepared.session_id(), session);
                assert_eq!(prepared.txn_token(), token);
                assert_eq!(prepared.held_lock_pages(), &[page]);
                if path.ends_with("detached") {
                    assert!(registry.remove_and_recycle(session));
                    let replacement = registry
                        .begin_concurrent_with_token(test_snapshot(10), true, test_token(800))
                        .unwrap();
                    let mut handle = registry.get_mut(replacement).unwrap();
                    concurrent_write_page(&mut handle, &locks, test_page(12), test_data()).unwrap();
                }
                finalize_prepared_concurrent_commit_with_ssi(
                    &mut registry,
                    &index,
                    &locks,
                    &prepared,
                    CommitSeq::new(11),
                );
                if path.ends_with("detached") {
                    assert_eq!(locks.holder(test_page(12)), Some(test_token(800).id));
                    assert!(registry.get(2).unwrap().is_active());
                    let mut handle = registry.get_mut(2).unwrap();
                    concurrent_abort(&mut handle, &locks);
                }
            }
            assert_eq!(index.latest(page), Some(CommitSeq::new(11)), "{path}");
            assert_eq!(locks.holder(page), None, "{path}");
            assert_eq!(locks.lock_count(), 0, "{path}");
        }
    }

    #[test]
    fn distinct_session_owner_prepare_rejection_releases_actual_owner() {
        for fcw_only in [false, true] {
            let mut registry = ConcurrentRegistry::new();
            let locks = InProcessPageLockTable::new();
            let index = CommitIndex::new();
            let token = test_token(700);
            let session = registry
                .begin_concurrent_with_token(test_snapshot(10), !fcw_only, token)
                .unwrap();
            let page = test_page(11);
            {
                let mut handle = registry.get_mut(session).unwrap();
                concurrent_write_page(&mut handle, &locks, page, test_data()).unwrap();
            }
            index.update(page, CommitSeq::new(11));
            let rejected = if fcw_only {
                super::prepare_concurrent_commit_fcw_only(
                    &mut registry,
                    &index,
                    &locks,
                    session,
                    CommitSeq::new(12),
                )
            } else {
                prepare_concurrent_commit_with_ssi(
                    &mut registry,
                    &index,
                    &locks,
                    session,
                    CommitSeq::new(12),
                )
            };
            assert_eq!(rejected.unwrap_err().0, MvccError::BusySnapshot);
            assert_eq!(locks.holder(page), None);
            assert_eq!(index.latest(page), Some(CommitSeq::new(11)));
            assert!(!registry.get(session).unwrap().is_active());
        }
    }

    #[test]
    fn registry_commit_lock_metrics_include_phase_decomposition() {
        reset_registry_commit_lock_metrics();

        record_registry_commit_lock_wait(7);
        record_registry_commit_lock_hold(30);
        record_registry_commit_lock_hold_decomposed(10, 15, 5);

        let metrics = registry_commit_lock_metrics();
        assert_eq!(metrics.holds_total, 1);
        assert_eq!(metrics.wait_ns_total, 7);
        assert_eq!(metrics.wait_ns_max, 7);
        assert_eq!(metrics.hold_ns_total, 30);
        assert_eq!(metrics.hold_ns_max, 30);
        assert_eq!(metrics.decomposed_holds, 1);
        assert_eq!(metrics.validate_ns_total, 10);
        assert_eq!(metrics.io_ns_total, 15);
        assert_eq!(metrics.io_ns_max, 15);
        assert_eq!(metrics.publish_ns_total, 5);

        reset_registry_commit_lock_metrics();
        let reset = registry_commit_lock_metrics();
        assert_eq!(reset.holds_total, 0);
        assert_eq!(reset.wait_ns_total, 0);
        assert_eq!(reset.wait_ns_max, 0);
        assert_eq!(reset.hold_ns_total, 0);
        assert_eq!(reset.hold_ns_max, 0);
        assert_eq!(reset.decomposed_holds, 0);
        assert_eq!(reset.validate_ns_total, 0);
        assert_eq!(reset.io_ns_total, 0);
        assert_eq!(reset.io_ns_max, 0);
        assert_eq!(reset.publish_ns_total, 0);
    }

    const MVCC_METAMORPHIC_PROPTEST_CASES: u32 = 64;

    fn tagged_test_data(tag: u8) -> PageData {
        let mut data = test_data();
        data.as_bytes_mut()[0] = tag;
        data
    }

    fn unique_test_pages(raw_pages: &[u32]) -> Vec<PageNumber> {
        let mut seen = BTreeSet::new();
        raw_pages
            .iter()
            .filter_map(|raw| PageNumber::new(*raw))
            .filter(|page| seen.insert(*page))
            .collect()
    }

    fn run_disjoint_commit_schedule(
        pages: &[PageNumber],
        commit_order: &[usize],
    ) -> Result<BTreeMap<PageNumber, u8>, String> {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let mut sessions = Vec::with_capacity(pages.len());

        for _ in pages {
            sessions.push(
                registry
                    .begin_concurrent(test_snapshot(10))
                    .map_err(|err| format!("begin_concurrent failed: {err:?}"))?,
            );
        }

        for (idx, (session_id, page)) in sessions.iter().zip(pages).enumerate() {
            let mut handle = registry
                .get_mut(*session_id)
                .ok_or_else(|| format!("missing session handle {session_id}"))?;
            let tag = u8::try_from(idx + 1).expect("proptest limits writers to <= 8");
            concurrent_write_page(&mut handle, &lock_table, *page, tagged_test_data(tag)).map_err(
                |err| {
                    format!(
                        "write page {} in session {session_id} failed: {err:?}",
                        page.get()
                    )
                },
            )?;
        }

        for (order_idx, writer_idx) in commit_order.iter().copied().enumerate() {
            let session_id = sessions
                .get(writer_idx)
                .copied()
                .ok_or_else(|| format!("commit order references writer {writer_idx}"))?;
            let mut handle = registry
                .get_mut(session_id)
                .ok_or_else(|| format!("missing session handle {session_id}"))?;
            let commit_seq = CommitSeq::new(11 + order_idx as u64);
            concurrent_commit(&mut handle, &commit_index, &lock_table, commit_seq).map_err(
                |(err, fcw)| {
                    format!(
                        "commit writer {writer_idx} session {session_id} failed: {err:?} {fcw:?}"
                    )
                },
            )?;
        }

        if lock_table.lock_count() != 0 {
            return Err(format!(
                "expected all page locks released, found {}",
                lock_table.lock_count()
            ));
        }

        let mut final_state = BTreeMap::new();
        for (idx, (session_id, page)) in sessions.iter().zip(pages).enumerate() {
            let tag = u8::try_from(idx + 1).expect("proptest limits writers to <= 8");
            if commit_index.latest(*page).is_none() {
                return Err(format!("page {} missing committed sequence", page.get()));
            }
            final_state.insert(*page, tag);
            let removed = registry.remove_and_recycle(*session_id);
            if !removed {
                return Err(format!("session {session_id} was not removed"));
            }
        }

        Ok(final_state)
    }

    fn reader_snapshot_view(
        handle: &ConcurrentHandle,
        commit_index: &CommitIndex,
        pages: &[PageNumber],
    ) -> BTreeMap<PageNumber, (Option<u64>, bool, Option<u8>)> {
        let snapshot_high = handle.snapshot().high;
        let mut view = BTreeMap::new();
        for page in pages {
            let committed = commit_index
                .latest(*page)
                .filter(|seq| *seq <= snapshot_high)
                .map(CommitSeq::get);
            let (is_freed, has_staged_write) = concurrent_page_read_status(handle, *page);
            let local_tag = has_staged_write
                .then(|| concurrent_read_page(handle, *page).map(|data| data.as_bytes()[0]))
                .flatten();
            view.insert(*page, (committed, is_freed, local_tag));
        }
        view
    }

    fn union_pages(left: &[PageNumber], right: &[PageNumber]) -> Vec<PageNumber> {
        let mut pages = BTreeSet::new();
        pages.extend(left.iter().copied());
        pages.extend(right.iter().copied());
        pages.into_iter().collect()
    }

    fn write_set_with_extras(overlap: &[PageNumber], extras: &[PageNumber]) -> Vec<PageNumber> {
        union_pages(overlap, extras)
    }

    fn stage_tagged_pages(
        handle: &mut ConcurrentHandle,
        lock_table: &InProcessPageLockTable,
        session_id: u64,
        pages: &[PageNumber],
    ) -> Result<(), String> {
        for (idx, page) in pages.iter().enumerate() {
            let tag = u8::try_from(idx + 1)
                .map_err(|err| format!("tag conversion for page {} failed: {err}", page.get()))?;
            concurrent_write_page(handle, lock_table, *page, tagged_test_data(tag)).map_err(
                |err| {
                    format!(
                        "write page {} in session {session_id} failed: {err:?}",
                        page.get()
                    )
                },
            )?;
        }
        Ok(())
    }

    fn run_conflict_direction(
        first_pages: &[PageNumber],
        second_pages: &[PageNumber],
    ) -> Result<BTreeSet<PageNumber>, String> {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let first_session = registry
            .begin_concurrent(test_snapshot(10))
            .map_err(|err| format!("begin first failed: {err:?}"))?;
        let second_session = registry
            .begin_concurrent(test_snapshot(10))
            .map_err(|err| format!("begin second failed: {err:?}"))?;

        {
            let mut first = registry
                .get_mut(first_session)
                .ok_or_else(|| "missing first handle".to_string())?;
            stage_tagged_pages(&mut first, &lock_table, first_session, first_pages)?;
            concurrent_commit(&mut first, &commit_index, &lock_table, CommitSeq::new(11))
                .map_err(|(err, fcw)| format!("first commit failed: {err:?} {fcw:?}"))?;
        }

        let conflict_pages = {
            let mut second = registry
                .get_mut(second_session)
                .ok_or_else(|| "missing second handle".to_string())?;
            stage_tagged_pages(&mut second, &lock_table, second_session, second_pages)?;
            match concurrent_commit(&mut second, &commit_index, &lock_table, CommitSeq::new(12)) {
                Err((
                    MvccError::BusySnapshot,
                    FcwResult::Conflict {
                        conflicting_pages, ..
                    },
                )) => conflicting_pages.into_iter().collect::<BTreeSet<_>>(),
                Err((err, fcw)) => {
                    return Err(format!(
                        "second commit failed without FCW conflict: {err:?} {fcw:?}"
                    ));
                }
                Ok(seq) => {
                    return Err(format!("second commit unexpectedly succeeded at {seq}"));
                }
            }
        };

        if lock_table.lock_count() != 0 {
            return Err(format!(
                "expected conflict path to release locks, found {}",
                lock_table.lock_count()
            ));
        }
        if !registry.remove_and_recycle(first_session) {
            return Err(format!("first session {first_session} was not removed"));
        }
        if !registry.remove_and_recycle(second_session) {
            return Err(format!("second session {second_session} was not removed"));
        }

        Ok(conflict_pages)
    }

    // Metamorphic strength matrix:
    // - MR1 commit-order independence: fault sensitivity 5, independence 4,
    //   execution cost 1. It detects false global writer serialization or
    //   order-dependent FCW failures for disjoint page writes.
    // - MR2 snapshot isolation: fault sensitivity 5, independence 5,
    //   execution cost 1. It detects leaked uncommitted writer state in a
    //   reader's already-established snapshot view.
    // - MR3 conflict symmetry: fault sensitivity 4, independence 4,
    //   execution cost 1. It detects asymmetric FCW overlap accounting when
    //   the same two write sets are committed in opposite directions.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(MVCC_METAMORPHIC_PROPTEST_CASES))]

        #[test]
        fn metamorphic_commit_order_independence_for_disjoint_writers(
            raw_pages in prop_vec(1_u32..=2048, 1..=8),
        ) {
            let pages = unique_test_pages(&raw_pages);
            prop_assert!(!pages.is_empty());

            let forward_order = (0..pages.len()).collect::<Vec<_>>();
            let mut reverse_order = forward_order.clone();
            reverse_order.reverse();

            let forward_state = run_disjoint_commit_schedule(&pages, &forward_order)
                .map_err(TestCaseError::fail)?;
            let reverse_state = run_disjoint_commit_schedule(&pages, &reverse_order)
                .map_err(TestCaseError::fail)?;

            prop_assert_eq!(forward_state, reverse_state);
        }

        #[test]
        fn metamorphic_snapshot_isolation_hides_uncommitted_writes(
            raw_base_pages in prop_vec(1_u32..=2048, 1..=8),
            raw_writer_pages in prop_vec(1_u32..=2048, 1..=8),
        ) {
            let base_pages = unique_test_pages(&raw_base_pages);
            let writer_pages = unique_test_pages(&raw_writer_pages);
            prop_assert!(!base_pages.is_empty());
            prop_assert!(!writer_pages.is_empty());

            let lock_table = InProcessPageLockTable::new();
            let commit_index = CommitIndex::new();
            for (idx, page) in base_pages.iter().enumerate() {
                commit_index.update(*page, CommitSeq::new(2 + idx as u64));
            }

            let all_pages = union_pages(&base_pages, &writer_pages);
            let mut registry = ConcurrentRegistry::new();
            let reader_session = registry
                .begin_concurrent(test_snapshot(10))
                .map_err(|err| TestCaseError::fail(format!("begin reader failed: {err:?}")))?;
            let writer_session = registry
                .begin_concurrent(test_snapshot(10))
                .map_err(|err| TestCaseError::fail(format!("begin writer failed: {err:?}")))?;

            let before = {
                let reader = registry
                    .get(reader_session)
                    .ok_or_else(|| TestCaseError::fail("missing reader handle"))?;
                reader_snapshot_view(&reader, &commit_index, &all_pages)
            };

            {
                let mut writer = registry
                    .get_mut(writer_session)
                    .ok_or_else(|| TestCaseError::fail("missing writer handle"))?;
                for (idx, page) in writer_pages.iter().enumerate() {
                    let tag = u8::try_from(idx + 1).expect("proptest limits writers to <= 8");
                    concurrent_write_page(
                        &mut writer,
                        &lock_table,
                        *page,
                        tagged_test_data(tag),
                    )
                    .map_err(|err| {
                        TestCaseError::fail(format!(
                            "uncommitted writer page {} failed: {err:?}",
                            page.get()
                        ))
                    })?;
                    let writer_tag = concurrent_read_page(&writer, *page)
                        .map(|data| data.as_bytes()[0]);
                    prop_assert_eq!(writer_tag, Some(tag));
                }
            }

            let after = {
                let reader = registry
                    .get(reader_session)
                    .ok_or_else(|| TestCaseError::fail("missing reader handle"))?;
                reader_snapshot_view(&reader, &commit_index, &all_pages)
            };
            prop_assert_eq!(before, after);

            {
                let mut writer = registry
                    .get_mut(writer_session)
                    .ok_or_else(|| TestCaseError::fail("missing writer handle"))?;
                concurrent_abort(&mut writer, &lock_table);
            }
            prop_assert_eq!(lock_table.lock_count(), 0);
            prop_assert!(registry.remove_and_recycle(reader_session));
            prop_assert!(registry.remove_and_recycle(writer_session));
        }

        #[test]
        fn metamorphic_conflict_symmetry_reports_same_overlap(
            raw_overlap_pages in prop_vec(1_u32..=256, 1..=8),
            raw_left_extra_pages in prop_vec(1001_u32..=2048, 0..=4),
            raw_right_extra_pages in prop_vec(3001_u32..=4096, 0..=4),
        ) {
            let overlap_pages = unique_test_pages(&raw_overlap_pages);
            prop_assert!(!overlap_pages.is_empty());
            let left_extra_pages = unique_test_pages(&raw_left_extra_pages);
            let right_extra_pages = unique_test_pages(&raw_right_extra_pages);
            let left_pages = write_set_with_extras(&overlap_pages, &left_extra_pages);
            let right_pages = write_set_with_extras(&overlap_pages, &right_extra_pages);
            let expected_overlap = overlap_pages.iter().copied().collect::<BTreeSet<_>>();

            let left_then_right = run_conflict_direction(&left_pages, &right_pages)
                .map_err(TestCaseError::fail)?;
            let right_then_left = run_conflict_direction(&right_pages, &left_pages)
                .map_err(TestCaseError::fail)?;

            prop_assert_eq!(&left_then_right, &expected_overlap);
            prop_assert_eq!(&right_then_left, &expected_overlap);
            prop_assert_eq!(left_then_right, right_then_left);
        }
    }

    struct ConflictHeatTelemetryGuard;

    impl Drop for ConflictHeatTelemetryGuard {
        fn drop(&mut self) {
            set_conflict_heat_telemetry_enabled(false);
            set_conflict_heat_test_capture_enabled(false);
            reset_conflict_heat_telemetry();
            fsqlite_btree::reset_conflict_topology_policy_state();
            fsqlite_btree::set_conflict_topology_policy_mode(
                fsqlite_btree::ConflictTopologyPolicyMode::Enforced,
            );
        }
    }

    fn enable_conflict_heat_telemetry_for_test() -> ConflictHeatTelemetryGuard {
        reset_conflict_heat_telemetry();
        fsqlite_btree::reset_conflict_topology_policy_state();
        fsqlite_btree::set_conflict_topology_policy_mode(
            fsqlite_btree::ConflictTopologyPolicyMode::Enforced,
        );
        set_conflict_heat_test_capture_enabled(true);
        set_conflict_heat_telemetry_enabled(true);
        ConflictHeatTelemetryGuard
    }

    // -----------------------------------------------------------------------
    // Test 1: Two connections both BEGIN CONCURRENT; insert into different
    //         pages; both commit successfully.
    // -----------------------------------------------------------------------
    #[test]
    fn test_begin_concurrent_multiple_writers() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // Two concurrent sessions with the same snapshot.
        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");

        // Session 1 writes page 5.
        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data())
                .expect("write page 5");
        }

        // Session 2 writes page 10 (different page => no conflict).
        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            concurrent_write_page(&mut h2, &lock_table, test_page(10), test_data())
                .expect("write page 10");
        }

        // Both commit successfully.
        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            let seq1 = concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11))
                .expect("commit 1");
            assert_eq!(seq1, CommitSeq::new(11));
        }

        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            let seq2 = concurrent_commit(&mut h2, &commit_index, &lock_table, CommitSeq::new(12))
                .expect("commit 2");
            assert_eq!(seq2, CommitSeq::new(12));
        }
    }

    // -----------------------------------------------------------------------
    // Test 2: Page conflict triggers SQLITE_BUSY_SNAPSHOT.
    // -----------------------------------------------------------------------
    #[test]
    fn test_begin_concurrent_page_conflict_busy_snapshot() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");

        // Both write to page 5, but lock contention prevents s2 from
        // acquiring the same lock.  In our model, each session uses its
        // session_id as the lock holder.
        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data())
                .expect("s1 write page 5");
        }

        // s1 commits first (first-committer-wins).
        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11))
                .expect("s1 commits first");
        }

        // Now s2 tries to write and commit the same page.  The lock was
        // released by s1's commit, so s2 can acquire it.
        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            concurrent_write_page(&mut h2, &lock_table, test_page(5), test_data())
                .expect("s2 write page 5");
        }

        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            let result = concurrent_commit(&mut h2, &commit_index, &lock_table, CommitSeq::new(12));
            assert!(result.is_err());
            let (err, fcw) = result.unwrap_err();
            assert_eq!(err, MvccError::BusySnapshot);
            assert!(matches!(fcw, FcwResult::Conflict { .. }));
        }
    }

    #[test]
    fn test_same_page_stale_writer_hits_fcw_after_lock_busy_retry() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let page = test_page(77);

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");

        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            concurrent_write_page(&mut h1, &lock_table, page, tagged_test_data(1))
                .expect("s1 write page");
        }

        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            let result = concurrent_write_page(&mut h2, &lock_table, page, tagged_test_data(2));
            assert_eq!(result, Err(MvccError::Busy));
        }

        let seq1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("s1 commits first");
        assert_eq!(seq1, CommitSeq::new(11));
        assert_eq!(commit_index.latest(page), Some(CommitSeq::new(11)));

        {
            let mut h2 = registry.get_mut(s2).expect("handle 2");
            concurrent_write_page(&mut h2, &lock_table, page, tagged_test_data(2))
                .expect("s2 write page after s1 releases lock");
        }

        let result = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        );
        let (err, fcw) = result.expect_err("stale same-page writer must abort");
        assert_eq!(err, MvccError::BusySnapshot);
        assert_eq!(
            fcw,
            FcwResult::Conflict {
                conflicting_pages: vec![page],
                conflicting_commit_seq: CommitSeq::new(11),
            }
        );
        assert_eq!(commit_index.latest(page), Some(CommitSeq::new(11)));
        assert_eq!(lock_table.lock_count(), 0);
    }

    // -----------------------------------------------------------------------
    // Test 3: First-committer-wins with three concurrent transactions.
    // -----------------------------------------------------------------------
    #[test]
    fn test_begin_concurrent_first_committer_wins() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");
        let s3 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 3");

        // s1 writes page 5, s3 writes page 10 (no overlap).
        {
            let mut h1 = registry.get_mut(s1).expect("h1");
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();
        }

        {
            let mut h3 = registry.get_mut(s3).expect("h3");
            concurrent_write_page(&mut h3, &lock_table, test_page(10), test_data()).unwrap();
        }

        // s1 commits first on page 5.
        {
            let mut h1 = registry.get_mut(s1).expect("h1");
            concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11))
                .expect("s1 commits");
        }

        // s2 now tries page 5 (same as s1, but s1 already committed).
        {
            let mut h2 = registry.get_mut(s2).expect("h2");
            concurrent_write_page(&mut h2, &lock_table, test_page(5), test_data()).unwrap();
        }

        {
            let mut h2 = registry.get_mut(s2).expect("h2");
            let result = concurrent_commit(&mut h2, &commit_index, &lock_table, CommitSeq::new(12));
            assert!(result.is_err());
            let (err, _) = result.unwrap_err();
            assert_eq!(err, MvccError::BusySnapshot);
        }

        // s3 commits on page 10 (no conflict with s1's page 5).
        {
            let mut h3 = registry.get_mut(s3).expect("h3");
            let seq3 = concurrent_commit(&mut h3, &commit_index, &lock_table, CommitSeq::new(13))
                .expect("s3 commits");
            assert_eq!(seq3, CommitSeq::new(13));
        }
    }

    // -----------------------------------------------------------------------
    // Test 4: Savepoint within a concurrent transaction.
    // -----------------------------------------------------------------------
    #[test]
    fn test_savepoint_within_concurrent() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        // Write page 1 (INSERT A).
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(1), test_data()).unwrap();
            assert_eq!(handle.write_set_len(), 1);
        }

        // Create savepoint.
        let sp = {
            let mut handle = registry.get(s1).expect("handle");
            concurrent_savepoint(&mut handle, "sp1").unwrap()
        };

        // Write page 2 (INSERT B).
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(2), test_data()).unwrap();
            assert_eq!(handle.write_set_len(), 2);
        }

        // Rollback to savepoint: page 2 should be removed from write set,
        // but its lock should still be held.
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &sp).unwrap();
            assert_eq!(handle.write_set_len(), 1);
            assert!(handle.held_locks().contains(&test_page(2))); // Lock preserved.
        }

        // Write page 3 (INSERT C).
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(3), test_data()).unwrap();
        }

        // Commit: pages 1 and 3 are in the write set (not page 2).
        {
            let handle = registry.get_mut(s1).expect("handle");
            let mut pages = handle.write_set_pages();
            pages.sort();
            assert_eq!(pages.as_slice(), &[test_page(1), test_page(3)]);
        }

        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_commit(&mut handle, &commit_index, &lock_table, CommitSeq::new(11))
                .expect("commit succeeds");
        }

        let s2 = registry
            .begin_concurrent(test_snapshot(11))
            .expect("session 2");
        let mut handle2 = registry.get_mut(s2).expect("handle 2");
        concurrent_write_page(&mut handle2, &lock_table, test_page(2), test_data())
            .expect("savepoint-preserved lock must be released on commit");
    }

    #[test]
    fn test_savepoint_within_concurrent_restores_freed_pages() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(1), test_data()).unwrap();
        }

        let sp = {
            let mut handle = registry.get(s1).expect("handle");
            concurrent_savepoint(&mut handle, "sp1").unwrap()
        };

        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_free_page(&mut handle, &lock_table, test_page(1)).unwrap();
            assert!(concurrent_page_is_freed(&handle, test_page(1)));

            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &sp).unwrap();
            assert!(!concurrent_page_is_freed(&handle, test_page(1)));
            assert!(concurrent_read_page(&handle, test_page(1)).is_some());
            assert_eq!(handle.write_set_pages().as_slice(), &[test_page(1)]);
        }
    }

    // -----------------------------------------------------------------------
    // Test 5: Read from local write set vs MVCC fallback.
    // -----------------------------------------------------------------------
    #[test]
    fn test_concurrent_read_local_vs_mvcc() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        // Before writing, local read returns None (would fall through to MVCC).
        {
            let handle = registry.get(s1).expect("handle");
            assert!(concurrent_read_page(&handle, test_page(5)).is_none());
        }

        // After writing, local read returns the written data.
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        }

        {
            let handle = registry.get(s1).expect("handle");
            assert!(concurrent_read_page(&handle, test_page(5)).is_some());
            assert!(concurrent_read_page(&handle, test_page(6)).is_none());
        }
    }

    #[test]
    fn test_marker_staged_write_tracks_conflict_without_payload_bytes() -> Result<(), MvccError> {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(10))?;
        let page = test_page(5);
        let mut handle = registry
            .get_mut(session_id)
            .ok_or(MvccError::InvalidState)?;

        concurrent_prepare_write_page(&mut handle, &lock_table, page)?;
        concurrent_stage_prepared_write_marker(&mut handle, page)?;

        assert_eq!(concurrent_page_read_status(&handle, page), (false, true));
        assert!(
            concurrent_read_page(&handle, page).is_none(),
            "marker-only writes must not manufacture an MVCC payload snapshot"
        );
        assert_eq!(handle.write_set_len(), 1);
        assert_eq!(handle.write_set_pages().as_slice(), &[page]);
        assert!(handle.write_set().contains_key(&page));
        assert!(handle.held_locks().contains(&page));
        assert_eq!(
            validate_first_committer_wins(&handle, &commit_index),
            FcwResult::Clean
        );

        commit_index.update(page, CommitSeq::new(11));
        assert_eq!(
            validate_first_committer_wins(&handle, &commit_index),
            FcwResult::Conflict {
                conflicting_pages: vec![page],
                conflicting_commit_seq: CommitSeq::new(11),
            },
            "marker-only writes must remain in the FCW conflict surface"
        );
        Ok(())
    }

    #[test]
    fn test_marker_staged_write_survives_savepoint_rollback() -> Result<(), MvccError> {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(10))?;
        let page = test_page(5);
        let other_page = test_page(6);
        let savepoint = {
            let mut handle = registry
                .get_mut(session_id)
                .ok_or(MvccError::InvalidState)?;
            concurrent_prepare_write_page(&mut handle, &lock_table, page)?;
            concurrent_stage_prepared_write_marker(&mut handle, page)?;
            concurrent_savepoint(&mut handle, "sp1")?
        };

        {
            let mut handle = registry
                .get_mut(session_id)
                .ok_or(MvccError::InvalidState)?;
            concurrent_prepare_write_page(&mut handle, &lock_table, other_page)?;
            concurrent_stage_prepared_write_marker(&mut handle, other_page)?;
            concurrent_free_page(&mut handle, &lock_table, page)?;

            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint)?;

            assert_eq!(concurrent_page_read_status(&handle, page), (false, true));
            assert!(concurrent_read_page(&handle, page).is_none());
            assert!(!handle.write_set().contains_key(&other_page));
            assert!(
                handle.held_locks().contains(&other_page),
                "rollback preserves locks acquired after the savepoint"
            );
            assert_eq!(handle.write_set_pages().as_slice(), &[page]);
        }
        Ok(())
    }

    #[test]
    fn test_concurrent_free_page_removes_local_read_and_still_tracks_conflict_page() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        concurrent_free_page(&mut handle, &lock_table, test_page(5)).unwrap();

        assert!(concurrent_page_is_freed(&handle, test_page(5)));
        assert!(concurrent_read_page(&handle, test_page(5)).is_none());
        assert_eq!(handle.write_set_len(), 0);
        assert_eq!(handle.write_set_pages().as_slice(), &[test_page(5)]);
    }

    #[test]
    fn test_validate_first_committer_wins_considers_freed_pages() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_free_page(&mut handle, &lock_table, test_page(5)).unwrap();

        commit_index.update(test_page(5), CommitSeq::new(11));
        assert_eq!(
            validate_first_committer_wins(&handle, &commit_index),
            FcwResult::Conflict {
                conflicting_pages: vec![test_page(5)],
                conflicting_commit_seq: CommitSeq::new(11),
            }
        );
    }

    #[test]
    fn test_restore_page_state_releases_new_lock_and_clears_failed_free() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let mut handle = registry.get_mut(s1).expect("handle");
        let saved = concurrent_page_state(&handle, test_page(8));

        concurrent_free_page(&mut handle, &lock_table, test_page(8)).unwrap();
        assert!(concurrent_page_is_freed(&handle, test_page(8)));

        concurrent_restore_page_state(&mut handle, &lock_table, &saved).unwrap();
        assert!(!concurrent_page_is_freed(&handle, test_page(8)));
        assert!(concurrent_read_page(&handle, test_page(8)).is_none());
        assert!(!handle.held_locks().contains(&test_page(8)));

        let other_txn = fsqlite_types::TxnId::new(999).unwrap();
        assert!(
            lock_table.try_acquire(test_page(8), other_txn).is_ok(),
            "restoring clean state must release the transient page lock"
        );
        assert!(lock_table.release(test_page(8), other_txn));
    }

    #[test]
    fn test_clear_page_state_releases_lock_and_conflict_tracking() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_track_write_conflict_page(&mut handle, &lock_table, PageNumber::ONE).unwrap();

        assert!(handle.tracks_write_conflict_page(PageNumber::ONE));
        assert!(handle.held_locks().contains(&PageNumber::ONE));
        assert!(
            concurrent_page_is_synthetic_conflict_only(&handle, PageNumber::ONE),
            "a conflict-only page with no staged data or free marker is synthetic"
        );

        concurrent_clear_page_state(&mut handle, &lock_table, PageNumber::ONE).unwrap();

        assert!(
            !handle.tracks_write_conflict_page(PageNumber::ONE),
            "clearing the page state must remove the synthetic conflict surface"
        );
        assert!(
            !concurrent_page_is_synthetic_conflict_only(&handle, PageNumber::ONE),
            "clearing the page state must clear the synthetic predicate"
        );
        assert!(
            !handle.held_locks().contains(&PageNumber::ONE),
            "clearing the page state must release the page lock"
        );

        let other_txn = fsqlite_types::TxnId::new(999).unwrap();
        assert!(
            lock_table.try_acquire(PageNumber::ONE, other_txn).is_ok(),
            "clearing the page state must make the page lock available to other writers"
        );
        assert!(lock_table.release(PageNumber::ONE, other_txn));
    }

    #[test]
    fn test_rollback_to_savepoint_reacquires_cleared_page_state_lock() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let savepoint = {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_track_write_conflict_page(&mut handle, &lock_table, PageNumber::ONE)
                .unwrap();
            concurrent_savepoint(&mut handle, "sp1").unwrap()
        };

        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_clear_page_state(&mut handle, &lock_table, PageNumber::ONE).unwrap();
            assert!(!handle.tracks_write_conflict_page(PageNumber::ONE));
            assert!(!handle.holds_page_lock(PageNumber::ONE));

            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint).unwrap();
            assert!(handle.tracks_write_conflict_page(PageNumber::ONE));
            assert!(handle.holds_page_lock(PageNumber::ONE));
        }

        let other_txn = fsqlite_types::TxnId::new(999).unwrap();
        assert!(
            lock_table.try_acquire(PageNumber::ONE, other_txn).is_err(),
            "rollback-to-savepoint must reacquire the cleared page lock"
        );
    }

    #[test]
    fn test_concurrent_commit_updates_commit_index_for_freed_pages() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_free_page(&mut handle, &lock_table, test_page(11)).unwrap();

        concurrent_commit(&mut handle, &commit_index, &lock_table, CommitSeq::new(11))
            .expect("commit should succeed");

        assert_eq!(commit_index.latest(test_page(11)), Some(CommitSeq::new(11)));
    }

    #[test]
    fn test_concurrent_commit_updates_commit_index_for_conflict_only_pages() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_track_write_conflict_page(&mut handle, &lock_table, PageNumber::ONE).unwrap();

        concurrent_commit(&mut handle, &commit_index, &lock_table, CommitSeq::new(11))
            .expect("commit should succeed");

        assert_eq!(
            commit_index.latest(PageNumber::ONE),
            Some(CommitSeq::new(11))
        );
    }

    #[test]
    fn test_concurrent_write_page_fast_path_reuses_owned_page_without_duplicate_witnesses() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = test_page(5);
        let updated = PageData::from_vec(vec![0x7A; PageSize::DEFAULT.as_usize()]);

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_write_page(&mut handle, &lock_table, page, test_data()).unwrap();
        concurrent_write_page(&mut handle, &lock_table, page, updated.clone()).unwrap();

        assert_eq!(concurrent_read_page(&handle, page), Some(&updated));
        assert_eq!(handle.held_locks().len(), 1);
        assert_eq!(
            handle
                .write_witness_keys()
                .iter()
                .filter(|witness| witness_is_page(witness, page))
                .count(),
            1,
            "rewriting an already-owned page should not duplicate page witnesses"
        );
    }

    #[test]
    fn test_concurrent_track_write_conflict_page_fast_path_reuses_tracked_page_without_duplicate_witnesses()
     {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = PageNumber::ONE;

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_track_write_conflict_page(&mut handle, &lock_table, page).unwrap();
        concurrent_track_write_conflict_page(&mut handle, &lock_table, page).unwrap();

        assert!(handle.tracks_write_conflict_page(page));
        assert_eq!(handle.held_locks().len(), 1);
        assert_eq!(
            handle
                .write_witness_keys()
                .iter()
                .filter(|witness| witness_is_page(witness, page))
                .count(),
            1,
            "retracking an already-owned conflict-only page should not duplicate page witnesses"
        );
    }

    #[test]
    fn test_concurrent_write_page_reuses_savepoint_preserved_lock_without_duplicate_witnesses() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = test_page(11);
        let expected = test_data();

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_write_page(&mut handle, &lock_table, page, expected.clone()).unwrap();
        let savepoint = concurrent_savepoint(&mut handle, "sp1").unwrap();
        concurrent_write_page(&mut handle, &lock_table, test_page(12), test_data()).unwrap();
        concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint).unwrap();
        assert!(handle.held_locks().contains(&test_page(12)));
        assert!(!handle.tracks_write_conflict_page(test_page(12)));

        concurrent_write_page(&mut handle, &lock_table, test_page(12), expected.clone()).unwrap();
        assert_eq!(
            concurrent_read_page(&handle, test_page(12)),
            Some(&expected)
        );
        assert_eq!(
            handle
                .write_witness_keys()
                .iter()
                .filter(|witness| witness_is_page(witness, test_page(12)))
                .count(),
            1,
            "reusing a savepoint-preserved lock should not duplicate page witnesses"
        );
    }

    #[test]
    fn test_concurrent_write_page_promotes_conflict_only_page_without_duplicate_witnesses() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = PageNumber::ONE;
        let expected = test_data();

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_track_write_conflict_page(&mut handle, &lock_table, page).unwrap();
        concurrent_write_page(&mut handle, &lock_table, page, expected.clone()).unwrap();

        assert_eq!(concurrent_read_page(&handle, page), Some(&expected));
        assert!(
            !handle
                .page_state(page)
                .is_some_and(|state| state.is_conflict_only)
        );
        assert_eq!(
            handle
                .write_witness_keys()
                .iter()
                .filter(|witness| witness_is_page(witness, page))
                .count(),
            1,
            "promoting a conflict-only page into the write set should not duplicate page witnesses"
        );
    }

    #[test]
    fn test_concurrent_write_page_rewrites_freed_page_without_duplicate_witnesses() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = test_page(13);
        let expected = test_data();

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_write_page(&mut handle, &lock_table, page, expected.clone()).unwrap();
        concurrent_free_page(&mut handle, &lock_table, page).unwrap();
        concurrent_write_page(&mut handle, &lock_table, page, expected.clone()).unwrap();

        assert_eq!(concurrent_read_page(&handle, page), Some(&expected));
        assert!(!concurrent_page_is_freed(&handle, page));
        assert_eq!(
            handle
                .write_witness_keys()
                .iter()
                .filter(|witness| witness_is_page(witness, page))
                .count(),
            1,
            "rewriting a previously freed page should not duplicate page witnesses"
        );
    }

    #[test]
    fn test_concurrent_registry_remove_keeps_shared_handle_alive_for_existing_clones() {
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let shared = registry.handle(s1).expect("shared handle");
        let removed = registry.remove(s1).expect("removed handle");

        assert!(Arc::ptr_eq(&shared, &removed));
        assert_eq!(registry.active_count(), 0);
        assert!(removed.lock().is_active());
    }

    // -----------------------------------------------------------------------
    // Test 6: Abort releases all page locks.
    // -----------------------------------------------------------------------
    #[test]
    fn test_concurrent_abort_releases_locks() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        concurrent_write_page(&mut handle, &lock_table, test_page(6), test_data()).unwrap();
        assert_eq!(handle.held_locks().len(), 2);
        drop(handle);

        // Abort: locks released.
        let mut handle = registry.get_mut(s1).expect("handle");
        concurrent_abort(&mut handle, &lock_table);
        assert!(!handle.is_active());
        drop(handle);

        // Another session can now acquire the same locks.
        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");
        let mut handle2 = registry.get_mut(s2).expect("handle 2");
        concurrent_write_page(&mut handle2, &lock_table, test_page(5), test_data())
            .expect("lock should be available after abort");
    }

    #[test]
    fn test_concurrent_abort_releases_savepoint_preserved_lock() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
            let savepoint = concurrent_savepoint(&mut handle, "sp1").unwrap();
            concurrent_write_page(&mut handle, &lock_table, test_page(6), test_data()).unwrap();
            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint).unwrap();
            assert!(handle.held_locks().contains(&test_page(6)));
            assert!(!handle.tracks_write_conflict_page(test_page(6)));
            concurrent_abort(&mut handle, &lock_table);
            assert!(!handle.is_active());
        }

        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");
        let mut handle2 = registry.get_mut(s2).expect("handle 2");
        concurrent_write_page(&mut handle2, &lock_table, test_page(6), test_data())
            .expect("savepoint-preserved lock should be available after abort");
    }

    #[test]
    fn test_read_only_commit_releases_savepoint_preserved_lock() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            let savepoint = concurrent_savepoint(&mut handle, "sp1").unwrap();
            concurrent_write_page(&mut handle, &lock_table, test_page(6), test_data()).unwrap();
            concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint).unwrap();
            assert!(
                handle.write_set_pages().is_empty(),
                "ROLLBACK TO removed every staged write/conflict page"
            );
            assert!(
                handle.held_locks().contains(&test_page(6)),
                "ROLLBACK TO keeps post-savepoint page locks until transaction end"
            );
            concurrent_commit_read_only(&mut handle, &lock_table);
            assert!(!handle.is_active());
        }

        let s2 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 2");
        let mut handle2 = registry.get_mut(s2).expect("handle 2");
        concurrent_write_page(&mut handle2, &lock_table, test_page(6), test_data())
            .expect("savepoint-preserved lock should be available after read-only commit");
    }

    // -----------------------------------------------------------------------
    // Test 7: Registry enforces max concurrent writers.
    // -----------------------------------------------------------------------
    #[test]
    fn test_registry_max_concurrent_writers() {
        let mut registry = ConcurrentRegistry::new();
        for _ in 0..MAX_CONCURRENT_WRITERS {
            registry
                .begin_concurrent(test_snapshot(1))
                .expect("should succeed");
        }
        let result = registry.begin_concurrent(test_snapshot(1));
        assert_eq!(result.unwrap_err(), MvccError::Busy);
    }

    #[test]
    fn real_active_writer_gauge_tracks_registry_lifetimes() {
        const MODE: &str = "FSQLITE_WRITER_GAUGE_TEST_MODE";
        let Ok(mode) = std::env::var(MODE) else {
            for mode in ["enabled", "disabled"] {
                let output = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "begin_concurrent::tests::real_active_writer_gauge_tracks_registry_lifetimes",
                        "--nocapture",
                    ])
                    .env(MODE, mode)
                    .env(
                        "FRANKENSQLITE_METRICS_DISABLE",
                        if mode == "disabled" { "1" } else { "0" },
                    )
                    .output()
                    .unwrap();
                let stdout = String::from_utf8_lossy(&output.stdout);
                let stderr = String::from_utf8_lossy(&output.stderr);
                eprintln!("writer_gauge mode={mode}\n{stdout}\n{stderr}");
                assert!(output.status.success(), "isolated {mode} keeper failed");
                assert!(stderr.contains("event=real_active_writer_gauge_verified"));
            }
            return;
        };
        assert!(matches!(mode.as_str(), "enabled" | "disabled"));
        let enabled = mode == "enabled";
        let gauge = &fsqlite_observability::metrics::global().active_writers;
        let count = |expected| assert_eq!(gauge.get(), if enabled { expected } else { 0 });
        count(0);
        let mut first = ConcurrentRegistry::new();
        let mut second = ConcurrentRegistry::new();
        let one = first.begin_concurrent(test_snapshot(10)).unwrap();
        count(1);
        let two = second.begin_concurrent(test_snapshot(20)).unwrap();
        count(2);
        let detached = first.remove(one).unwrap();
        count(1);
        assert!(first.remove(one).is_none());
        first.recycle_handle(detached);
        count(1);
        let recycled = first.begin_concurrent(test_snapshot(30)).unwrap();
        count(2);
        assert!(first.remove_and_recycle(recycled));
        assert!(!first.remove_and_recycle(recycled));
        count(1);
        second.next_session_id = 0;
        assert_eq!(
            second.begin_concurrent(test_snapshot(30)),
            Err(MvccError::InvalidState)
        );
        count(1);
        assert!(second.remove(two).is_some());
        count(0);
        drop(second);
        for _ in 0..MAX_CONCURRENT_WRITERS {
            first.begin_concurrent(test_snapshot(40)).unwrap();
        }
        let maximum = i64::try_from(MAX_CONCURRENT_WRITERS).unwrap();
        count(maximum);
        assert_eq!(
            first.begin_concurrent(test_snapshot(40)),
            Err(MvccError::Busy)
        );
        count(maximum);
        drop(first);
        count(0);
        let exposition = fsqlite_observability::metrics::render_prometheus();
        if enabled {
            assert!(
                exposition
                    .lines()
                    .any(|line| line == "fsqlite_active_writers 0")
            );
        } else {
            assert!(exposition.is_empty());
        }
        eprintln!("event=real_active_writer_gauge_verified mode={mode}");
    }

    // -----------------------------------------------------------------------
    // Test 8: FCW validation with clean write set.
    // -----------------------------------------------------------------------
    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_prepare_conflict_observer_fcw_preserves_each_winner_and_opt_out() {
        for with_ssi in [false, true] {
            for enabled in [false, true] {
                let observer = Arc::new(fsqlite_observability::MetricsObserver::new(8));
                let mut lock_table = InProcessPageLockTable::with_observer(observer.clone());
                if !enabled {
                    lock_table.set_observer(None);
                }
                let commit_index = CommitIndex::new();
                let mut registry = ConcurrentRegistry::new();
                let loser = registry.begin_concurrent(test_snapshot(10)).unwrap();
                let loser_txn = registry.get(loser).unwrap().token().id;

                // Publish two real commits, so each stale page has a different winner.
                for (page, seq) in [(5, 11), (6, 12)] {
                    let winner = registry.begin_concurrent(test_snapshot(seq - 1)).unwrap();
                    concurrent_write_page(
                        &mut registry.get_mut(winner).unwrap(),
                        &lock_table,
                        test_page(page),
                        test_data(),
                    )
                    .unwrap();
                    assert_eq!(
                        concurrent_commit_with_ssi(
                            &mut registry,
                            &commit_index,
                            &lock_table,
                            winner,
                            CommitSeq::new(seq),
                        ),
                        Ok(CommitSeq::new(seq))
                    );
                }
                assert!(
                    observer.log().is_empty(),
                    "clean commits are not resolutions"
                );
                for page in [5, 6] {
                    concurrent_write_page(
                        &mut registry.get_mut(loser).unwrap(),
                        &lock_table,
                        test_page(page),
                        test_data(),
                    )
                    .unwrap();
                }
                let prepare = if with_ssi {
                    prepare_concurrent_commit_with_ssi
                } else {
                    super::prepare_concurrent_commit_fcw_only
                };
                let (error, result) = prepare(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    loser,
                    CommitSeq::new(13),
                )
                .expect_err("stale writes must fail regardless of observation");
                assert_eq!(error, MvccError::BusySnapshot);
                let FcwResult::Conflict {
                    mut conflicting_pages,
                    conflicting_commit_seq,
                } = result
                else {
                    panic!("expected actual FCW conflict, got {result:?}");
                };
                conflicting_pages.sort();
                assert_eq!(conflicting_pages, vec![test_page(5), test_page(6)]);
                assert_eq!(conflicting_commit_seq, CommitSeq::new(12));
                let events = observer.log().snapshot();
                let metrics = observer.metrics().snapshot();
                assert_eq!(events.len(), usize::from(enabled) * 2);
                let expected_count = u64::from(enabled) * 2;
                assert_eq!(metrics.fcw_drifts, expected_count);
                assert_eq!(metrics.conflicts_total, expected_count);
                assert_eq!(metrics.page_contentions, 0);
                assert_eq!(metrics.ssi_aborts, 0);
                assert_eq!(metrics.fcw_merge_attempts, 0);
                assert_eq!(metrics.fcw_merge_successes, 0);
                assert_eq!(metrics.conflicts_resolved, 0);
                for event in &events {
                    let fsqlite_observability::ConflictEvent::FcwBaseDrift {
                        page,
                        loser: event_loser,
                        winner_commit_seq,
                        merge_attempted,
                        merge_succeeded,
                        ..
                    } = event
                    else {
                        panic!("unexpected event: {event:?}");
                    };
                    assert_eq!(*event_loser, loser_txn);
                    assert_eq!(Some(*winner_commit_seq), commit_index.latest(*page));
                    assert!(!*merge_attempted && !*merge_succeeded);
                }
                if enabled {
                    let pages = events
                        .iter()
                        .map(|event| match event {
                            fsqlite_observability::ConflictEvent::FcwBaseDrift { page, .. } => {
                                *page
                            }
                            _ => unreachable!(),
                        })
                        .collect::<BTreeSet<_>>();
                    assert_eq!(pages, BTreeSet::from([test_page(5), test_page(6)]));
                }
                let retry = prepare(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    loser,
                    CommitSeq::new(13),
                );
                assert!(matches!(
                    retry,
                    Err((MvccError::InvalidState, FcwResult::Clean))
                ));
                assert_eq!(
                    observer.log().snapshot(),
                    events,
                    "invalid retry adds no event"
                );
                eprintln!(
                    "bead_id=bd-6hdwo.13 event=fcw_prepare_observed with_ssi={with_ssi} enabled={enabled} events={events:?}"
                );
            }
        }
    }

    #[test]
    fn test_prepare_conflict_observer_pivot_has_discovered_edge_counts() {
        for enabled in [false, true] {
            let observer = Arc::new(fsqlite_observability::MetricsObserver::new(8));
            let mut lock_table = InProcessPageLockTable::with_observer(observer.clone());
            if !enabled {
                lock_table.set_observer(None);
            }
            let commit_index = CommitIndex::new();
            let mut registry = ConcurrentRegistry::new();
            let pivot = registry.begin_concurrent(test_snapshot(10)).unwrap();
            let peer = registry.begin_concurrent(test_snapshot(10)).unwrap();
            let reader = registry.begin_concurrent(test_snapshot(10)).unwrap();
            for (session, read, write) in [(pivot, 10, 20), (peer, 20, 10), (reader, 20, 30)] {
                let mut handle = registry.get_mut(session).unwrap();
                handle.record_read(test_page(read));
                concurrent_write_page(&mut handle, &lock_table, test_page(write), test_data())
                    .unwrap();
            }
            let token = registry.get(pivot).unwrap().token();
            let result = concurrent_commit_with_ssi(
                &mut registry,
                &commit_index,
                &lock_table,
                pivot,
                CommitSeq::new(11),
            );
            assert_eq!(
                result,
                Err((
                    MvccError::BusySnapshot,
                    FcwResult::Abort {
                        reason: SsiAbortReason::Pivot
                    }
                ))
            );
            assert!(
                registry.get(pivot).is_none(),
                "wrapper must still abort the rejected txn"
            );
            assert_eq!(commit_index.latest(test_page(20)), None);
            let events = observer.log().snapshot();
            let metrics = observer.metrics().snapshot();
            assert_eq!(events.len(), usize::from(enabled));
            assert_eq!(metrics.ssi_aborts, u64::from(enabled));
            assert_eq!(metrics.conflicts_total, u64::from(enabled));
            assert_eq!(metrics.page_contentions, 0);
            assert_eq!(metrics.fcw_drifts, 0);
            assert_eq!(metrics.conflicts_resolved, 0);
            if enabled {
                assert!(
                    matches!(events.as_slice(), [fsqlite_observability::ConflictEvent::SsiAbort {
                    txn,
                    reason: fsqlite_observability::SsiAbortCategory::Pivot,
                    in_edge_count: Some(2),
                    out_edge_count: Some(1),
                    ..
                }] if *txn == token)
                );
            }
            assert!(matches!(
                concurrent_commit_with_ssi(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    pivot,
                    CommitSeq::new(11)
                ),
                Err((MvccError::InvalidState, FcwResult::Clean))
            ));
            assert_eq!(
                observer.log().snapshot(),
                events,
                "abort cleanup must not double-count"
            );
            eprintln!(
                "bead_id=bd-6hdwo.13 event=ssi_pivot_observed enabled={enabled} events={events:?}"
            );
        }
    }

    #[test]
    fn test_prepare_conflict_observer_early_abort_has_unmeasured_edges() {
        for enabled in [false, true] {
            for path in ["ssi", "fcw", "legacy"] {
                let observer = Arc::new(fsqlite_observability::MetricsObserver::new(8));
                let mut lock_table = InProcessPageLockTable::with_observer(observer.clone());
                if !enabled {
                    lock_table.set_observer(None);
                }
                let commit_index = CommitIndex::new();
                let mut registry = ConcurrentRegistry::new();
                let pivot = registry.begin_concurrent(test_snapshot(10)).unwrap();
                let upstream = registry.begin_concurrent(test_snapshot(10)).unwrap();
                let downstream = registry.begin_concurrent(test_snapshot(10)).unwrap();
                // Real overlapping sessions make the default DRO policy eagerly
                // abort an active pivot. No abort or edge flags are set by hand.
                for _ in 0..32 {
                    registry.begin_concurrent(test_snapshot(10)).unwrap();
                }
                for (session, read, write) in
                    [(pivot, 10, 30), (upstream, 50, 10), (downstream, 30, 40)]
                {
                    let mut handle = registry.get_mut(session).unwrap();
                    handle.record_read(test_page(read));
                    concurrent_write_page(&mut handle, &lock_table, test_page(write), test_data())
                        .unwrap();
                }
                let token = registry.get(pivot).unwrap().token();
                for (session, sequence) in [(downstream, 11), (upstream, 12)] {
                    assert_eq!(
                        concurrent_commit_with_ssi(
                            &mut registry,
                            &commit_index,
                            &lock_table,
                            session,
                            CommitSeq::new(sequence)
                        ),
                        Ok(CommitSeq::new(sequence))
                    );
                }
                assert!(registry.get(pivot).unwrap().is_marked_for_abort());
                assert!(
                    observer.log().is_empty(),
                    "marking alone is not a rejected commit"
                );
                let rejected = match path {
                    "ssi" => prepare_concurrent_commit_with_ssi(
                        &mut registry,
                        &commit_index,
                        &lock_table,
                        pivot,
                        CommitSeq::new(13),
                    )
                    .map(|_| ()),
                    "fcw" => super::prepare_concurrent_commit_fcw_only(
                        &mut registry,
                        &commit_index,
                        &lock_table,
                        pivot,
                        CommitSeq::new(13),
                    )
                    .map(|_| ()),
                    _ => concurrent_commit(
                        &mut registry.get_mut(pivot).unwrap(),
                        &commit_index,
                        &lock_table,
                        CommitSeq::new(13),
                    )
                    .map(|_| ()),
                };
                assert_eq!(rejected, Err((MvccError::BusySnapshot, FcwResult::Clean)));
                assert_eq!(commit_index.latest(test_page(30)), None);
                assert!(!registry.get(pivot).unwrap().is_active());
                let events = observer.log().snapshot();
                assert_eq!(events.len(), usize::from(enabled));
                if enabled {
                    assert!(
                        matches!(events.as_slice(), [fsqlite_observability::ConflictEvent::SsiAbort {
                        txn,
                        reason: fsqlite_observability::SsiAbortCategory::MarkedForAbort,
                        in_edge_count: None,
                        out_edge_count: None,
                        ..
                    }] if *txn == token)
                    );
                }
                let metrics = observer.metrics().snapshot();
                assert_eq!(metrics.ssi_aborts, u64::from(enabled));
                assert_eq!(metrics.conflicts_total, u64::from(enabled));
                assert_eq!(metrics.conflicts_resolved, 0);
                assert!(matches!(
                    prepare_concurrent_commit_with_ssi(
                        &mut registry,
                        &commit_index,
                        &lock_table,
                        pivot,
                        CommitSeq::new(13)
                    ),
                    Err((MvccError::InvalidState, FcwResult::Clean))
                ));
                assert_eq!(observer.log().snapshot(), events, "retry adds no rejection");
                let replacement = registry.begin_concurrent(test_snapshot(12)).unwrap();
                concurrent_write_page(
                    &mut registry.get_mut(replacement).unwrap(),
                    &lock_table,
                    test_page(30),
                    test_data(),
                )
                .expect("rejected writer releases its page");
                eprintln!(
                    "bead_id=bd-6hdwo.14 event=early_ssi_abort_verified path={path} enabled={enabled} events={events:?}"
                );
            }
        }
    }

    #[test]
    fn test_prepare_conflict_observer_committed_pivot_covers_both_discovery_paths() {
        for writer_reads in [false, true] {
            let observer = Arc::new(fsqlite_observability::MetricsObserver::new(8));
            let lock_table = InProcessPageLockTable::with_observer(observer.clone());
            let commit_index = CommitIndex::new();
            let mut registry = ConcurrentRegistry::new();
            let prior_reader = registry.begin_concurrent(test_snapshot(10)).unwrap();
            let committed_reader = registry.begin_concurrent(test_snapshot(10)).unwrap();
            let writer = registry.begin_concurrent(test_snapshot(10)).unwrap();
            registry
                .get_mut(prior_reader)
                .unwrap()
                .record_read(test_page(20));
            {
                let mut handle = registry.get_mut(committed_reader).unwrap();
                handle.record_read(test_page(10));
                concurrent_write_page(&mut handle, &lock_table, test_page(20), test_data())
                    .unwrap();
            }
            assert_eq!(
                concurrent_commit_with_ssi(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    committed_reader,
                    CommitSeq::new(11)
                ),
                Ok(CommitSeq::new(11))
            );
            assert!(
                observer.log().is_empty(),
                "an incoming edge alone is not an abort"
            );
            {
                let mut handle = registry.get_mut(writer).unwrap();
                if writer_reads {
                    handle.record_read(test_page(30));
                }
                concurrent_write_page(&mut handle, &lock_table, test_page(10), test_data())
                    .unwrap();
            }
            let token = registry.get(writer).unwrap().token();
            assert_eq!(
                concurrent_commit_with_ssi(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    writer,
                    CommitSeq::new(12)
                ),
                Err((
                    MvccError::BusySnapshot,
                    FcwResult::Abort {
                        reason: SsiAbortReason::CommittedPivot
                    }
                ))
            );
            let events = observer.log().snapshot();
            assert!(
                matches!(events.as_slice(), [fsqlite_observability::ConflictEvent::SsiAbort {
                txn,
                reason: fsqlite_observability::SsiAbortCategory::CommittedPivot,
                in_edge_count: Some(1),
                out_edge_count: Some(0),
                ..
            }] if *txn == token)
            );
            let metrics = observer.metrics().snapshot();
            assert_eq!(metrics.ssi_aborts, 1);
            assert_eq!(metrics.conflicts_total, 1);
            assert_eq!(metrics.page_contentions, 0);
            assert_eq!(metrics.fcw_drifts, 0);
            assert_eq!(metrics.conflicts_resolved, 0);
            assert_eq!(commit_index.latest(test_page(10)), None);
            eprintln!(
                "bead_id=bd-6hdwo.13 event=ssi_committed_pivot_observed writer_reads={writer_reads} events={events:?}"
            );
        }
    }

    #[test]
    fn test_fcw_validation_clean() {
        let commit_index = CommitIndex::new();
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        }

        let handle = registry.get(s1).expect("handle");
        assert_eq!(
            validate_first_committer_wins(&handle, &commit_index),
            FcwResult::Clean
        );
    }

    // -----------------------------------------------------------------------
    // Test 9: FCW validation detects conflicts.
    // -----------------------------------------------------------------------
    #[test]
    fn test_fcw_validation_conflict() {
        let commit_index = CommitIndex::new();
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        // Pre-populate commit index: page 5 was committed at seq 15.
        commit_index.update(test_page(5), CommitSeq::new(15));

        // Session with snapshot at seq 10 writes page 5.
        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        }

        let handle = registry.get(s1).expect("handle");
        let result = validate_first_committer_wins(&handle, &commit_index);
        match result {
            FcwResult::Conflict {
                conflicting_pages,
                conflicting_commit_seq,
            } => {
                assert_eq!(conflicting_pages, vec![test_page(5)]);
                assert_eq!(conflicting_commit_seq, CommitSeq::new(15));
            }
            other => assert!(
                matches!(other, FcwResult::Conflict { .. }),
                "expected conflict, got {other:?}"
            ),
        }
    }

    // -----------------------------------------------------------------------
    // Test 10: BUSY_SNAPSHOT is distinguishable from BUSY.
    // -----------------------------------------------------------------------
    #[test]
    fn test_busy_snapshot_vs_busy() {
        // BusySnapshot (stale snapshot) vs Busy (lock contention) are different
        // error codes for application retry logic.
        assert_ne!(MvccError::BusySnapshot, MvccError::Busy);

        // Display representations are distinct.
        assert_eq!(
            format!("{}", MvccError::BusySnapshot),
            "SQLITE_BUSY_SNAPSHOT"
        );
        assert_eq!(format!("{}", MvccError::Busy), "SQLITE_BUSY");
    }

    // -----------------------------------------------------------------------
    // Test 11: Concurrent session lifecycle.
    // -----------------------------------------------------------------------
    #[test]
    fn test_concurrent_session_lifecycle() {
        let mut registry = ConcurrentRegistry::new();
        assert_eq!(registry.active_count(), 0);

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        assert_eq!(registry.active_count(), 1);

        let handle = registry.get(s1).expect("handle");
        assert!(handle.is_active());
        drop(handle);

        let removed = registry.remove(s1);
        assert!(removed.is_some());
        assert_eq!(registry.active_count(), 0);
    }

    /// bd-i0tn6: the lock-free active-session count follows every admission
    /// and removal through a reader taken before the first one. A reader that
    /// copied the count when it was created, or a mirror that only counts
    /// admissions, fails the later assertions.
    #[test]
    fn test_active_session_count_tracks_admission_and_removal() {
        let mut registry = ConcurrentRegistry::new();
        let reader = registry.active_session_count();
        assert_eq!(reader.get(), 0);

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        let s2 = registry
            .begin_concurrent_with_isolation(test_snapshot(11), false)
            .expect("session 2");
        assert_eq!(reader.get(), 2);
        assert_eq!(reader.get(), registry.active_count());

        assert!(registry.remove_and_recycle(s1));
        assert_eq!(reader.get(), 1);

        // Removing an unknown or already-removed session changes nothing.
        assert!(registry.remove(s1).is_none());
        assert_eq!(reader.get(), 1);

        // A recycled handle re-admitted through begin counts again.
        let s3 = registry
            .begin_concurrent(test_snapshot(12))
            .expect("session 3");
        assert_eq!(reader.get(), 2);
        assert!(registry.remove(s2).is_some());
        assert!(registry.remove(s3).is_some());
        assert_eq!(reader.get(), 0);
        assert_eq!(registry.active_session_count().get(), 0);
    }

    #[test]
    fn test_marked_for_abort_txn_still_pins_gc_but_not_history_retention() {
        let mut registry = ConcurrentRegistry::new();
        let doomed = registry
            .begin_concurrent(test_snapshot(10))
            .expect("doomed session");
        let survivor = registry
            .begin_concurrent(test_snapshot(20))
            .expect("survivor session");

        registry
            .get_mut(doomed)
            .expect("doomed handle")
            .set_marked_for_abort(true);
        let survivor_token = registry.get(survivor).expect("survivor handle").txn_token();
        registry
            .committed_readers
            .push(crate::ssi_validation::CommittedReaderInfo {
                token: survivor_token,
                begin_seq: CommitSeq::new(20),
                commit_seq: CommitSeq::new(15),
                had_in_rw: false,
                keys: vec![WitnessKey::Page(test_page(7))],
            });

        assert_eq!(
            registry.gc_horizon(),
            Some(CommitSeq::new(10)),
            "marked-for-abort transactions remain active until they actually abort"
        );
        assert_eq!(
            registry.history_retention_horizon(),
            Some(CommitSeq::new(20)),
            "committed SSI history may ignore transactions already doomed to abort"
        );

        registry.prune_committed_conflict_history();
        assert!(
            registry.committed_readers.is_empty(),
            "history older than the surviving retention horizon should be pruned"
        );
    }

    #[test]
    fn test_gc_horizon_cache_advances_on_remove_and_is_conservative_until_then() {
        let mut registry = ConcurrentRegistry::new();
        let earlier = registry
            .begin_concurrent(test_snapshot(10))
            .expect("earlier session");
        let later = registry
            .begin_concurrent(test_snapshot(20))
            .expect("later session");

        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));

        registry
            .get_mut(earlier)
            .expect("earlier handle")
            .mark_committed();
        assert_eq!(
            registry.gc_horizon(),
            Some(CommitSeq::new(10)),
            "cached horizon remains conservative until the committed session is removed"
        );

        let removed = registry.remove(earlier);
        assert!(removed.is_some());
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(20)));

        let removed = registry.remove(later);
        assert!(removed.is_some());
        assert_eq!(registry.gc_horizon(), None);
    }

    #[test]
    fn test_can_use_uncontended_prepare_fast_path_only_for_single_active_session_without_overlap() {
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        assert!(
            registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)),
            "single active session with no newer committed history should use the fast path"
        );

        let other_session_id = registry
            .begin_concurrent(test_snapshot(10))
            .expect("other session");
        assert!(
            !registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)),
            "multiple active sessions must force full SSI edge discovery"
        );
        registry
            .remove(other_session_id)
            .expect("remove other session");
        let session_token = registry.get(session_id).expect("handle").txn_token();

        registry
            .committed_writers
            .push(crate::ssi_validation::CommittedWriterInfo {
                token: session_token,
                commit_seq: CommitSeq::new(11),
                had_out_rw: false,
                keys: vec![WitnessKey::Page(test_page(7))],
            });

        assert!(
            !registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)),
            "committed history newer than the begin sequence must disable the fast path"
        );
    }

    /// bd-i0tn6: once physical commits run outside the registry guard, history
    /// can be appended out of commit-sequence order. The fast-path predicates
    /// must not read the last entry as the newest one.
    #[test]
    fn test_uncontended_fast_paths_check_every_history_entry_not_only_the_last() {
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        let token = registry.get(session_id).expect("handle").txn_token();
        assert!(registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)));

        // Published out of order: the newer commit (12) first, the older (9) last.
        for seq in [12, 9] {
            registry
                .committed_writers
                .push(crate::ssi_validation::CommittedWriterInfo {
                    token,
                    commit_seq: CommitSeq::new(seq),
                    had_out_rw: false,
                    keys: vec![WitnessKey::Page(test_page(7))],
                });
        }
        assert!(
            !registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)),
            "a writer committed at 12 > begin 10 must disable the prepare fast path even when \
             an older entry was appended after it"
        );
        assert!(
            !registry.can_use_uncontended_finalize_fast_path(session_id, CommitSeq::new(10)),
            "the finalize fast path must apply the same check"
        );
        assert!(
            registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(12)),
            "with every entry at or below the begin sequence the fast path is allowed"
        );

        registry.committed_writers.clear();
        for seq in [13, 8] {
            registry
                .committed_readers
                .push(crate::ssi_validation::CommittedReaderInfo {
                    token,
                    begin_seq: CommitSeq::new(1),
                    commit_seq: CommitSeq::new(seq),
                    had_in_rw: false,
                    keys: vec![WitnessKey::Page(test_page(5))],
                });
        }
        assert!(
            !registry.can_use_uncontended_prepare_fast_path(session_id, CommitSeq::new(10)),
            "committed reader history gets the same every-entry check"
        );
    }

    #[test]
    fn test_mark_publication_pending_requires_exact_token_and_lease_drop_clears() {
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");
        let token = registry.get(session_id).expect("handle").txn_token();
        let other = registry
            .begin_concurrent(test_snapshot(10))
            .expect("other session");
        let other_token = registry.get(other).expect("other handle").txn_token();

        assert_eq!(
            registry
                .mark_publication_pending(session_id, other_token)
                .map(|_| ())
                .unwrap_err(),
            MvccError::InvalidState,
            "a token that does not own the session must be refused"
        );
        assert!(!registry.get(session_id).unwrap().is_publication_pending());
        assert!(!registry.has_pending_publication(None));
        assert_eq!(
            registry
                .mark_publication_pending(9_999, token)
                .map(|_| ())
                .unwrap_err(),
            MvccError::InvalidState
        );

        let lease = registry
            .mark_publication_pending(session_id, token)
            .expect("owner may mark its own session");
        assert!(registry.get(session_id).unwrap().is_publication_pending());
        assert!(registry.has_pending_publication(None));
        assert!(registry.has_pending_publication(Some(other)));
        assert!(
            !registry.has_pending_publication(Some(session_id)),
            "a session never waits for its own publication"
        );

        drop(lease);
        assert!(!registry.get(session_id).unwrap().is_publication_pending());
        assert!(
            !registry.has_pending_publication(None),
            "dropping the lease withdraws the mark and the registry forgets it"
        );

        let lease = registry
            .mark_publication_pending(session_id, token)
            .unwrap();
        registry.get_mut(session_id).unwrap().mark_committed();
        assert!(!registry.has_pending_publication(None));
        drop(lease);

        let aborted = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let aborted_token = registry.get(aborted).unwrap().txn_token();
        let lease = registry
            .mark_publication_pending(aborted, aborted_token)
            .unwrap();
        registry.get_mut(aborted).unwrap().mark_aborted();
        assert!(!registry.has_pending_publication(None));
        assert!(
            registry
                .mark_publication_pending(aborted, aborted_token)
                .is_err(),
            "an aborted session cannot be marked"
        );
        drop(lease);
    }

    /// bd-w4pr1.7: the publication epoch notifies only while a waiter is
    /// registered, and loses no wakeup. On a private cell, so no other test's
    /// commits move it. An advance with nobody waiting must not notify (a
    /// cell that always notifies fails); a registered waiter must be woken
    /// well inside its timeout (a cell that never notifies fails); and every
    /// wait, woken or timed out, must unregister (a cell that forgets on the
    /// timeout path would notify forever after).
    #[test]
    fn test_publication_epoch_notifies_only_registered_waiters() {
        static CELL: super::PublicationEpochCell = super::PublicationEpochCell::new();

        let before = CELL.current();
        assert!(!CELL.advance(), "an advance with no waiter must not notify");
        assert_ne!(CELL.current(), before);

        let observed = CELL.current();
        assert!(
            !CELL.wait_for_change(observed, std::time::Duration::from_millis(20)),
            "nothing advanced, so the wait must time out"
        );
        assert_eq!(CELL.waiters(), 0, "a timed-out wait must unregister");

        let observed = CELL.current();
        let waiter = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let moved = CELL.wait_for_change(observed, std::time::Duration::from_secs(30));
            (moved, started.elapsed())
        });
        let registered_by = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while CELL.waiters() == 0 && std::time::Instant::now() < registered_by {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(
            CELL.waiters(),
            1,
            "the waiter must register before it sleeps"
        );
        assert!(CELL.advance(), "an advance with a waiter must notify");
        let (moved, waited) = waiter.join().unwrap();
        assert!(moved);
        assert!(
            waited < std::time::Duration::from_secs(10),
            "the waiter must be woken, not time out ({waited:?})"
        );
        assert_eq!(CELL.waiters(), 0, "a woken wait must unregister");
        assert!(!CELL.advance(), "with the waiter gone, no notify again");
    }

    #[test]
    fn test_withdrawn_publication_wakes_a_waiter_and_an_unrelated_one_does_not() {
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let token = registry.get(session_id).unwrap().txn_token();
        let lease = registry
            .mark_publication_pending(session_id, token)
            .unwrap();
        // The epoch is process-wide and other tests may move it; the check
        // that matters is that this lease's drop wakes a waiter promptly (a
        // drop that does not notify leaves it asleep for the full timeout).
        let observed = super::publication_epoch();
        let waiter = std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let moved = super::wait_for_publication_epoch_change(
                observed,
                std::time::Duration::from_secs(30),
            );
            (moved, started.elapsed())
        });
        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(lease);
        let (moved, waited) = waiter.join().unwrap();
        assert!(
            moved,
            "dropping the lease must advance the publication epoch"
        );
        assert!(
            waited < std::time::Duration::from_secs(10),
            "the waiter must be woken, not time out ({waited:?})"
        );
        let after_drop = super::publication_epoch();
        // A session committed while pending (finalize without the lease)
        // advances the epoch too.
        let other = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let other_token = registry.get(other).unwrap().txn_token();
        let other_lease = registry
            .mark_publication_pending(other, other_token)
            .unwrap();
        registry.get_mut(other).unwrap().mark_committed();
        assert_ne!(super::publication_epoch(), after_drop);
        drop(other_lease);
    }

    #[test]
    fn test_publication_lease_drop_never_clears_another_transactions_mark() {
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let token = registry.get(session_id).unwrap().txn_token();
        let lease = registry
            .mark_publication_pending(session_id, token)
            .unwrap();
        let handle = registry.handle(session_id).unwrap();
        {
            // The handle object now belongs to a different transaction that
            // has marked itself pending (what reuse would look like).
            let mut guard = handle.lock();
            guard.reset_for_new_transaction(test_snapshot(11), test_token(77));
            guard.publication_pending = true;
        }
        drop(lease);
        assert!(
            handle.lock().is_publication_pending(),
            "a stale lease must leave the new owner's mark in place"
        );
    }

    #[test]
    fn duplicate_publication_lease_cannot_remove_a_live_fence() {
        let mut registry = ConcurrentRegistry::new();
        let writer = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let reader = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let page = test_page(7);
        registry
            .get_mut(writer)
            .unwrap()
            .record_write_witness(WitnessKey::Page(page));
        registry.get_mut(reader).unwrap().record_read(page);
        let token = registry.get(writer).unwrap().txn_token();
        let first = registry.mark_publication_pending(writer, token).unwrap();
        let duplicate = registry.mark_publication_pending(writer, token);
        let rejected = matches!(&duplicate, Err(MvccError::InvalidState));
        drop(duplicate);
        assert!(registry.has_pending_publication(Some(reader)));
        assert!(registry.pending_publication_blocks(reader));
        assert!(rejected);
        drop(first);
        assert!(!registry.pending_publication_blocks(reader));
        let retry = registry.mark_publication_pending(writer, token).unwrap();
        assert!(registry.pending_publication_blocks(reader));
        drop(retry);
        assert!(!registry.has_pending_publication(None));
    }

    #[test]
    fn test_pending_publication_blocks_only_validators_that_could_share_an_rw_edge() {
        let mut registry = ConcurrentRegistry::new();
        let pending = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(pending).unwrap();
            handle.record_read(test_page(5));
            handle.record_write_witness(WitnessKey::Page(test_page(7)));
        }
        let reads_pending_write = registry.begin_concurrent(test_snapshot(10)).unwrap();
        registry
            .get_mut(reads_pending_write)
            .unwrap()
            .record_read(test_page(7));
        let writes_pending_read = registry.begin_concurrent(test_snapshot(10)).unwrap();
        registry
            .get_mut(writes_pending_read)
            .unwrap()
            .record_write_witness(WitnessKey::Page(test_page(5)));
        let read_read_only = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(read_read_only).unwrap();
            handle.record_read(test_page(5));
            handle.record_write_witness(WitnessKey::Page(test_page(9)));
        }
        let disjoint = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(disjoint).unwrap();
            handle.record_read(test_page(11));
            handle.record_write_witness(WitnessKey::Page(test_page(12)));
        }

        let validators = [
            reads_pending_write,
            writes_pending_read,
            read_read_only,
            disjoint,
        ];
        for session in validators {
            assert!(
                !registry.pending_publication_blocks(session),
                "nothing is pending yet"
            );
        }

        let token = registry.get(pending).unwrap().txn_token();
        let lease = registry.mark_publication_pending(pending, token).unwrap();
        assert!(
            registry.pending_publication_blocks(reads_pending_write),
            "reading a page the pending session wrote can form an rw-edge into it"
        );
        assert!(
            registry.pending_publication_blocks(writes_pending_read),
            "writing a page the pending session read can form an rw-edge out of it"
        );
        assert!(
            !registry.pending_publication_blocks(read_read_only),
            "a shared read is not an rw-antidependency; must not wait"
        );
        assert!(
            !registry.pending_publication_blocks(disjoint),
            "a disjoint validator must not wait"
        );
        assert!(
            !registry.pending_publication_blocks(pending),
            "the pending session never waits for itself"
        );

        drop(lease);
        for session in validators {
            assert!(
                !registry.pending_publication_blocks(session),
                "after the mark is withdrawn nobody waits"
            );
        }

        let lease = registry.mark_publication_pending(pending, token).unwrap();
        assert!(registry.pending_publication_blocks(reads_pending_write));
        registry.get_mut(pending).unwrap().mark_committed();
        assert!(
            !registry.pending_publication_blocks(reads_pending_write),
            "a published session is ordinary committed history"
        );
        drop(lease);
    }

    #[test]
    fn test_begin_concurrent_reuses_recycled_handle_and_clears_state() {
        let mut registry = ConcurrentRegistry::new();
        let session1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(session1).unwrap();
            handle.record_read(test_page(5));
            handle.record_write_witness(WitnessKey::Page(test_page(7)));
            handle.has_in_rw.set(true);
            handle.has_out_rw.set(true);
            handle.set_marked_for_abort(true);
            handle.mark_aborted();
        }

        let removed = registry.remove(session1).unwrap();
        let recycled_ptr = Arc::as_ptr(&removed);
        registry.recycle_handle(removed);

        let session2 = registry.begin_concurrent(test_snapshot(20)).unwrap();
        let handle = registry.handle(session2).unwrap();
        assert_eq!(Arc::as_ptr(&handle), recycled_ptr);

        let handle = handle.lock();
        assert_eq!(handle.snapshot().high, CommitSeq::new(20));
        assert!(handle.is_active());
        assert!(handle.read_set().is_empty());
        assert!(handle.write_set_pages().is_empty());
        assert!(!handle.has_in_rw());
        assert!(!handle.has_out_rw());
        assert!(!handle.is_marked_for_abort());
        assert_eq!(handle.txn_token().id.get(), session2);
    }

    #[test]
    fn test_prepare_concurrent_commit_with_ssi_uses_uncontended_fast_path_after_stale_history_is_pruned()
     {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let seed_session = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut seed = registry.get_mut(seed_session).unwrap();
            seed.record_read(test_page(3));
            concurrent_write_page(&mut seed, &lock_table, test_page(5), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            seed_session,
            CommitSeq::new(11),
        )
        .unwrap();
        registry
            .remove(seed_session)
            .expect("remove committed seed");
        assert!(
            registry.committed_writers.is_empty(),
            "once no active sessions remain, stale committed history should already be pruned"
        );

        let session_id = registry.begin_concurrent(test_snapshot(11)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            handle.record_read(test_page(7));
            concurrent_write_page(&mut handle, &lock_table, test_page(9), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(12),
        )
        .expect("prepare should succeed");

        assert!(
            prepared.conflicting_txns().is_empty(),
            "the uncontended fast path should not manufacture SSI conflicts"
        );
        assert!(
            prepared.conflict_pages().contains(&test_page(9)),
            "the plan should still carry the write set pages forward to finalize"
        );
        assert_eq!(
            prepared.dro_t3_decision(),
            None,
            "uncontended fast path should bypass DRO evaluation"
        );
        assert!(
            prepared.used_uncontended_prepare_fast_path(),
            "prepare should tag uncontended plans so finalize can re-check for the matching fast path"
        );
        assert!(
            prepared.read_keys().is_empty() && prepared.write_keys().is_empty(),
            "uncontended prepare should defer witness materialization until slow finalize actually needs it"
        );
    }

    #[test]
    fn test_finalize_uncontended_fast_path_skips_ssi_history_when_still_uncontended() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(11)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            handle.record_read(test_page(7));
            concurrent_write_page(&mut handle, &lock_table, test_page(9), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(12),
        )
        .expect("prepare should succeed");

        assert!(
            prepared.used_uncontended_prepare_fast_path(),
            "setup should hit the uncontended prepare fast path"
        );

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(12),
        );

        let committed = registry.get(session_id).expect("committed handle");
        assert_eq!(
            committed.state(),
            TransactionState::Committed,
            "uncontended finalize should mark the prepared session committed"
        );
        assert!(
            !committed.has_in_rw() && !committed.has_out_rw(),
            "uncontended finalize should not manufacture SSI edges"
        );
        drop(committed);

        assert_eq!(
            commit_index.latest(test_page(9)),
            Some(CommitSeq::new(12)),
            "finalize must still publish the committed page version"
        );
        assert!(
            registry.committed_readers.is_empty(),
            "uncontended finalize should skip committed reader history publication"
        );
        assert!(
            registry.committed_writers.is_empty(),
            "uncontended finalize should skip committed writer history publication"
        );

        let next_session = registry.begin_concurrent(test_snapshot(12)).unwrap();
        let mut next_handle = registry.get_mut(next_session).unwrap();
        concurrent_write_page(&mut next_handle, &lock_table, test_page(9), test_data())
            .expect("uncontended finalize must still release the page lock");
    }

    #[test]
    fn test_finalize_rehydrates_deferred_witnesses_when_fast_path_plan_loses_eligibility() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(11)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            handle.record_read(test_page(7));
            concurrent_write_page(&mut handle, &lock_table, test_page(9), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(12),
        )
        .expect("prepare should succeed");

        assert!(
            prepared.used_uncontended_prepare_fast_path(),
            "setup should hit the uncontended prepare fast path"
        );
        assert!(
            prepared.read_keys().is_empty() && prepared.write_keys().is_empty(),
            "prepare should not materialize witness vectors on the uncontended path"
        );

        let blocker = registry.begin_concurrent(test_snapshot(11)).unwrap();
        {
            let blocker_handle = registry.get(blocker).unwrap();
            assert!(blocker_handle.is_active(), "blocker txn should stay active");
        }

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(12),
        );

        assert_eq!(
            registry.committed_readers.len(),
            1,
            "slow finalize fallback should rehydrate deferred read witnesses before publishing history"
        );
        assert_eq!(
            registry.committed_writers.len(),
            1,
            "slow finalize fallback should rehydrate deferred write witnesses before publishing history"
        );
    }

    #[test]
    fn test_finalize_releases_locks_and_updates_commit_index_when_session_missing() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session 1");
        {
            let mut h1 = registry.get_mut(s1).expect("handle 1");
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data())
                .expect("session 1 writes page 5");
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed");

        let removed = registry.remove(s1);
        assert!(
            removed.is_some(),
            "session should be removable to simulate handle disappearance"
        );

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(11),
        );

        assert_eq!(
            commit_index.latest(test_page(5)),
            Some(CommitSeq::new(11)),
            "finalize must update commit index even if handle is missing"
        );

        let s2 = registry
            .begin_concurrent(test_snapshot(11))
            .expect("session 2");
        let mut h2 = registry.get_mut(s2).expect("handle 2");
        concurrent_write_page(&mut h2, &lock_table, test_page(5), test_data())
            .expect("page lock should be released during finalize");
    }

    #[test]
    fn test_finalize_rechecks_committed_writers_that_commit_after_prepare() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(7));
            concurrent_write_page(&mut h1, &lock_table, test_page(9), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed before the late writer commits");

        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            concurrent_write_page(&mut h2, &lock_table, test_page(7), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(11),
        )
        .expect("late writer should commit before the prepared txn finalizes");

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(12),
        );

        let committed = registry
            .get(s1)
            .expect("prepared txn handle should remain present until explicit removal");
        assert_eq!(
            committed.state(),
            TransactionState::Committed,
            "edgeful finalize should mark the prepared session committed"
        );
        assert!(
            committed.has_out_rw(),
            "finalize must discover committed writers that were not present during prepare"
        );
    }

    #[test]
    fn test_finalize_rechecks_committed_readers_that_commit_after_prepare() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(3));
            concurrent_write_page(&mut h1, &lock_table, test_page(9), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed before the late reader commits");

        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(9));
            concurrent_write_page(&mut h2, &lock_table, test_page(11), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(11),
        )
        .expect("late reader should commit before the prepared txn finalizes");

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(12),
        );

        let committed = registry
            .get(s1)
            .expect("prepared txn handle should remain present until explicit removal");
        assert_eq!(
            committed.state(),
            TransactionState::Committed,
            "edgeful finalize should mark the prepared session committed"
        );
        assert!(
            committed.has_in_rw(),
            "finalize must discover committed readers that were not present during prepare"
        );
    }

    #[test]
    fn test_committed_reader_candidates_include_matching_page_and_global_entries_only() {
        let mut registry = ConcurrentRegistry::new();
        let relevant = test_token(101);
        let global = test_token(102);
        let unrelated = test_token(103);

        registry.committed_readers.push(CommittedReaderInfo {
            token: unrelated,
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(12),
            had_in_rw: false,
            keys: vec![WitnessKey::Page(test_page(99))],
        });
        registry.committed_readers.push(CommittedReaderInfo {
            token: relevant,
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(12),
            had_in_rw: false,
            keys: vec![WitnessKey::Page(test_page(7))],
        });
        registry.committed_readers.push(CommittedReaderInfo {
            token: global,
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(12),
            had_in_rw: false,
            keys: vec![WitnessKey::Custom {
                namespace: 7,
                bytes: b"global-reader".to_vec(),
            }],
        });

        let summary = summarize_witness_keys(&[WitnessKey::Page(test_page(7))]);
        let mut candidates = registry
            .committed_reader_candidates(
                test_token(999),
                CommitSeq::new(10),
                CommitSeq::new(20),
                &summary,
            )
            .into_iter()
            .map(|reader| reader.token)
            .collect::<Vec<_>>();
        candidates.sort_by_key(|token| token.id.get());

        assert_eq!(candidates, vec![relevant, global]);
    }

    #[test]
    fn test_committed_writer_candidates_include_matching_page_and_global_entries_only() {
        let mut registry = ConcurrentRegistry::new();
        let relevant = test_token(201);
        let global = test_token(202);
        let unrelated = test_token(203);

        registry.committed_writers.push(CommittedWriterInfo {
            token: unrelated,
            commit_seq: CommitSeq::new(12),
            had_out_rw: false,
            keys: vec![WitnessKey::Page(test_page(88))],
        });
        registry.committed_writers.push(CommittedWriterInfo {
            token: relevant,
            commit_seq: CommitSeq::new(12),
            had_out_rw: false,
            keys: vec![WitnessKey::Page(test_page(9))],
        });
        registry.committed_writers.push(CommittedWriterInfo {
            token: global,
            commit_seq: CommitSeq::new(12),
            had_out_rw: false,
            keys: vec![WitnessKey::Custom {
                namespace: 9,
                bytes: b"global-writer".to_vec(),
            }],
        });

        let summary = summarize_witness_keys(&[WitnessKey::Page(test_page(9))]);
        let mut candidates = registry
            .committed_writer_candidates(
                test_token(999),
                CommitSeq::new(10),
                CommitSeq::new(20),
                &summary,
            )
            .into_iter()
            .map(|writer| writer.token)
            .collect::<Vec<_>>();
        candidates.sort_by_key(|token| token.id.get());

        assert_eq!(candidates, vec![relevant, global]);
    }

    #[test]
    fn test_committed_reader_candidates_skip_disjoint_point_keys_on_same_root() {
        let mut registry = ConcurrentRegistry::new();
        let global = test_token(212);

        registry.committed_readers.push(CommittedReaderInfo {
            token: test_token(211),
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(12),
            had_in_rw: false,
            keys: vec![WitnessKey::for_cell_read(
                test_page(70),
                test_page(701),
                b"key-b",
            )],
        });
        registry.committed_readers.push(CommittedReaderInfo {
            token: global,
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(12),
            had_in_rw: false,
            keys: vec![WitnessKey::Custom {
                namespace: 70,
                bytes: b"global-reader".to_vec(),
            }],
        });

        let (write_cell, write_page) =
            WitnessKey::for_point_write(test_page(70), b"key-a", test_page(700));
        let write_keys: [WitnessKey; 2] = (write_cell, write_page).into();
        let mut candidates = registry
            .committed_reader_candidates(
                test_token(999),
                CommitSeq::new(10),
                CommitSeq::new(20),
                &summarize_witness_keys(write_keys.as_slice()),
            )
            .into_iter()
            .map(|reader| reader.token)
            .collect::<Vec<_>>();
        candidates.sort_by_key(|token| token.id.get());

        assert_eq!(candidates, vec![global]);
    }

    #[test]
    fn test_committed_writer_candidates_skip_disjoint_point_keys_on_same_root() {
        let mut registry = ConcurrentRegistry::new();
        let global = test_token(222);
        let (writer_cell, writer_page) =
            WitnessKey::for_point_write(test_page(71), b"key-b", test_page(711));

        registry.committed_writers.push(CommittedWriterInfo {
            token: test_token(221),
            commit_seq: CommitSeq::new(12),
            had_out_rw: false,
            keys: vec![writer_cell, writer_page],
        });
        registry.committed_writers.push(CommittedWriterInfo {
            token: global,
            commit_seq: CommitSeq::new(12),
            had_out_rw: false,
            keys: vec![WitnessKey::Custom {
                namespace: 71,
                bytes: b"global-writer".to_vec(),
            }],
        });

        let read_cell = WitnessKey::for_cell_read(test_page(71), test_page(710), b"key-a");
        let mut candidates = registry
            .committed_writer_candidates(
                test_token(999),
                CommitSeq::new(10),
                CommitSeq::new(20),
                &summarize_witness_keys(&[read_cell]),
            )
            .into_iter()
            .map(|writer| writer.token)
            .collect::<Vec<_>>();
        candidates.sort_by_key(|token| token.id.get());

        assert_eq!(candidates, vec![global]);
    }

    #[test]
    fn test_handle_view_custom_overlap_respects_global_witnesses() {
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(301));
        handle.record_read_witness(WitnessKey::Custom {
            namespace: 3,
            bytes: b"read-global".to_vec(),
        });
        handle.record_write_witness(WitnessKey::Custom {
            namespace: 4,
            bytes: b"write-global".to_vec(),
        });
        let view = HandleView::new(&mut handle);

        assert!(view.check_read_overlap(&WitnessKey::Custom {
            namespace: 5,
            bytes: b"candidate".to_vec(),
        }));
        assert!(view.check_write_overlap(&WitnessKey::Custom {
            namespace: 6,
            bytes: b"candidate".to_vec(),
        }));
    }

    #[test]
    fn test_handle_view_disjoint_cell_witnesses_do_not_overlap_on_same_root() {
        let root = test_page(41);
        let leaf_a = test_page(410);
        let leaf_b = test_page(411);

        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(3011));
        handle.record_read_witness(WitnessKey::for_cell_read(root, leaf_a, b"key-a"));
        let view = HandleView::new(&mut handle);

        assert!(view.check_read_overlap(&WitnessKey::for_cell_read(root, leaf_a, b"key-a")));
        assert!(
            !view.check_read_overlap(&WitnessKey::for_cell_read(root, leaf_b, b"key-b")),
            "same-root point witnesses must not overlap when the key tag differs"
        );
    }

    /// The view's checks and `read_overlaps_write` agree on every pair of
    /// page and cell keys, in both directions.
    #[test]
    fn test_handle_view_checks_agree_with_the_key_rule() {
        let cell = |root: u32, leaf: u32, tag| WitnessKey::Cell {
            btree_root: test_page(root),
            leaf_page: test_page(leaf),
            tag,
        };
        let keys = [
            WitnessKey::Page(test_page(41)),
            WitnessKey::Page(test_page(410)),
            WitnessKey::Page(test_page(411)),
            cell(41, 410, 1),
            cell(41, 411, 1),
            cell(41, 411, 2),
            cell(42, 410, 1),
            cell(41, 41, 1),
        ];
        let mut overlapping = 0;
        for read in &keys {
            for write in &keys {
                let expected = crate::witness_plane::read_overlaps_write(read, write);
                overlapping += usize::from(expected);
                let mut reader = ConcurrentHandle::new(test_snapshot(10), test_token(3012));
                reader.record_read_witness(read.clone());
                assert_eq!(
                    HandleView::new(&mut reader).check_read_overlap(write),
                    expected,
                    "reader of {read:?}, write {write:?}"
                );
                let mut writer = ConcurrentHandle::new(test_snapshot(10), test_token(3013));
                writer.record_write_witness(write.clone());
                assert_eq!(
                    HandleView::new(&mut writer).check_write_overlap(read),
                    expected,
                    "writer of {write:?}, read {read:?}"
                );
            }
        }
        assert!(overlapping > keys.len() && overlapping < keys.len() * keys.len());
    }

    /// A table leaf whose cells are `rows`, each a rowid and a value.
    fn table_leaf(rows: &[(u8, u8)]) -> Vec<u8> {
        let mut page = vec![0; PageSize::DEFAULT.as_usize()];
        page[0] = 0x0D;
        page[4] = u8::try_from(rows.len()).expect("a few rows");
        let mut start = page.len();
        for (place, &(rowid, value)) in rows.iter().enumerate() {
            start -= 4;
            page[start..start + 4].copy_from_slice(&[2, rowid, 1, value]);
            let pointer = u16::try_from(start).expect("a page offset").to_be_bytes();
            page[8 + 2 * place..10 + 2 * place].copy_from_slice(&pointer);
        }
        page
    }

    /// The leaf `page` changed from `base` to `staged`, not compared yet.
    fn leaf_to_compare(page: PageNumber, base: &[(u8, u8)], staged: &[(u8, u8)]) -> ChangedLeaf {
        ChangedLeaf::to_compare(
            page,
            PageData::from_vec(table_leaf(base)),
            table_leaf(staged),
            PageSize::DEFAULT,
            0,
        )
    }

    fn known_leaf(page: PageNumber, btree_root: PageNumber, tags: Vec<u64>) -> ChangedLeaf {
        ChangedLeaf {
            page,
            rows: ChangedRows::Known { btree_root, tags },
        }
    }

    fn sorted_write_witnesses(handle: &ConcurrentHandle) -> Vec<WitnessKey> {
        let mut keys = handle.write_witness_keys();
        keys.sort_unstable();
        keys
    }

    /// bd-commit-witness-n2-3t936, bd-wr3zd: asked for all at once, the leaves
    /// of a commit get the roots they get one by one, a root only where the
    /// point reads belong to one b-tree. Named, their rows stand in place of
    /// their pages. A commit tried again names them anew, and no row of its
    /// earlier attempt is left.
    #[test]
    fn test_changed_leaves_stand_by_the_rows_of_the_last_attempt_alone() {
        /// The root of `leaf`, by a pass over the reads for this leaf alone.
        fn root_of(handle: &ConcurrentHandle, leaf: PageNumber) -> Option<PageNumber> {
            let roots: BTreeSet<PageNumber> = handle
                .read_index
                .values()
                .flatten()
                .filter_map(|key| match key {
                    WitnessKey::Cell {
                        btree_root,
                        leaf_page,
                        ..
                    } if *leaf_page == leaf => Some(*btree_root),
                    _ => None,
                })
                .collect();
            if roots.len() == 1 {
                roots.first().copied()
            } else {
                None
            }
        }

        /// A transaction with these reads that wrote pages 1 to 8, the rows of
        /// `leaves` alone on those it names.
        fn writer_of(
            reads: &[WitnessKey],
            leaves: &[(PageNumber, PageNumber, Vec<u64>)],
        ) -> ConcurrentHandle {
            let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(3015));
            for read in reads {
                handle.record_read_witness(read.clone());
            }
            for page in (1..=8).map(test_page) {
                match leaves.iter().find(|(leaf, ..)| *leaf == page) {
                    None => handle.record_write_witness(WitnessKey::Page(page)),
                    Some((leaf_page, btree_root, tags)) => {
                        for &tag in tags {
                            handle.record_write_witness(WitnessKey::Cell {
                                btree_root: *btree_root,
                                leaf_page: *leaf_page,
                                tag,
                            });
                        }
                    }
                }
            }
            handle
        }

        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        let mut below = |bound: u32| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            u32::try_from(state % u64::from(bound)).expect("below a u32 bound")
        };
        let (mut one_root, mut several_roots, mut named_no_more) = (0, 0, 0);
        for case in 0..600 {
            let mut reads = Vec::new();
            for _ in 0..below(12) {
                let page = test_page(1 + below(8));
                reads.push(match below(5) {
                    0 => WitnessKey::Page(page),
                    1 => WitnessKey::KeyRange {
                        btree_root: test_page(1 + below(3)),
                        lo: Vec::new(),
                        hi: vec![1],
                    },
                    _ => WitnessKey::Cell {
                        btree_root: test_page(1 + below(3)),
                        leaf_page: page,
                        tag: u64::from(below(4)),
                    },
                });
            }
            let mut together = writer_of(&reads, &[]);
            let mut named_before: Vec<(PageNumber, PageNumber, Vec<u64>)> = Vec::new();
            // The second round is the commit tried again.
            for round in 0..2 {
                let mut leaves: Vec<(PageNumber, PageNumber, Vec<u64>)> = Vec::new();
                for page in (1..=8).map(test_page) {
                    if below(2) == 0 {
                        let tags: BTreeSet<u64> =
                            (0..=below(4)).map(|_| u64::from(below(6))).collect();
                        let at = usize::try_from(below(3))
                            .expect("a usize")
                            .min(leaves.len());
                        leaves.insert(
                            at,
                            (page, test_page(1 + below(3)), tags.into_iter().collect()),
                        );
                    }
                }
                let mut apart = writer_of(&reads, &leaves);
                let pages: Vec<PageNumber> = leaves.iter().map(|(page, ..)| *page).collect();
                let roots = together.cell_read_roots(&pages);
                let expected: Vec<_> = pages.iter().map(|&page| root_of(&apart, page)).collect();
                assert_eq!(roots.to_vec(), expected, "case {case}, round {round}");
                one_root += roots.iter().flatten().count();
                several_roots += pages
                    .iter()
                    .zip(&roots)
                    .filter(|(page, root)| root.is_none() && apart.cell_read_leaves.contains(page))
                    .count();

                // A view built before must not outlive the naming.
                drop(HandleView::new(&mut together));
                together.name_changed_leaves(
                    leaves
                        .iter()
                        .map(|(page, root, tags)| known_leaf(*page, *root, tags.clone()))
                        .collect(),
                );
                assert_eq!(
                    sorted_write_witnesses(&together),
                    sorted_write_witnesses(&apart),
                    "case {case}, round {round}: {leaves:?}"
                );
                assert!(
                    together.intent_ops().is_empty(),
                    "naming rows is no statement of the transaction"
                );
                named_no_more += named_before
                    .iter()
                    .filter(|(page, ..)| !pages.contains(page))
                    .count();
                named_before.clone_from(&leaves);
                let together = HandleView::new(&mut together);
                let apart = HandleView::new(&mut apart);
                for page in (1..=8).map(test_page) {
                    for read in [
                        WitnessKey::Page(page),
                        WitnessKey::Cell {
                            btree_root: test_page(1),
                            leaf_page: page,
                            tag: 1,
                        },
                    ] {
                        assert_eq!(
                            together.check_write_overlap(&read),
                            apart.check_write_overlap(&read),
                            "case {case}, round {round}: {read:?} against {leaves:?}"
                        );
                    }
                }
            }
        }
        assert!(
            one_root > 100 && several_roots > 100 && named_no_more > 100,
            "leaves with one root {one_root}, with several {several_roots}, \
             named by the first attempt alone {named_no_more}"
        );
    }

    /// bd-wr3zd: the rows a commit attempt names stand for their leaf until
    /// the attempt ends. A lease dropped without a publication (the physical
    /// write was refused, the merge failed) leaves the transaction open to
    /// change other rows of the leaf, so the whole leaf stands again. The
    /// lease of a commit that publishes keeps them for the finalizer.
    #[test]
    fn test_rows_named_by_a_commit_attempt_end_with_it() {
        let (root, leaf) = (test_page(2), test_page(7));
        let row = |tag| WitnessKey::Cell {
            btree_root: root,
            leaf_page: leaf,
            tag,
        };
        let mut registry = ConcurrentRegistry::new();
        let writer = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let token = registry.get(writer).unwrap().txn_token();
        {
            let mut handle = registry.get_mut(writer).unwrap();
            handle.record_read_witness(row(5));
            handle.record_write_witness(WitnessKey::Page(leaf));
        }
        let peer = registry.begin_concurrent(test_snapshot(10)).unwrap();
        registry.get_mut(peer).unwrap().record_read_witness(row(6));

        for published in [false, true] {
            registry
                .get_mut(writer)
                .unwrap()
                .name_changed_leaves(vec![known_leaf(leaf, root, vec![5])]);
            let lease = registry.mark_publication_pending(writer, token).unwrap();
            assert!(!registry.pending_publication_blocks(peer));
            if published {
                lease.withdraw_to_publish();
            } else {
                drop(lease);
            }
            let handle = registry.get(writer).unwrap();
            assert!(!handle.is_publication_pending());
            let expected = if published {
                row(5)
            } else {
                WitnessKey::Page(leaf)
            };
            assert_eq!(
                handle.write_witness_keys(),
                [expected],
                "published {published}"
            );
        }
        // Nor may an attempt that names nothing keep the rows of one before.
        registry
            .get_mut(writer)
            .unwrap()
            .name_changed_leaves(Vec::new());
        let lease = registry.mark_publication_pending(writer, token).unwrap();
        assert!(
            registry.pending_publication_blocks(peer),
            "the peer read a row of a leaf whose changed rows are not known"
        );
        drop(lease);

        // Images are pages of the transaction's read cache: an ended
        // transaction holds none.
        for committed in [false, true] {
            let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(3016));
            handle.name_changed_leaves(vec![leaf_to_compare(leaf, &[(5, 1)], &[(5, 2)])]);
            if committed {
                handle.mark_committed();
            } else {
                handle.mark_aborted();
            }
            assert!(handle.changed_leaves.is_empty(), "committed {committed}");
        }
    }

    /// bd-w4pr1.38.66: a leaf given with its images is compared when a peer
    /// first asks for its rows, and once. The commit of a transaction alone in
    /// its process compares nothing; a peer that begins between its validation
    /// and its publication still finds the rows, not the page, in the history.
    #[test]
    fn test_changed_leaves_are_compared_only_for_a_peer() {
        let (root, leaf) = (test_page(2), test_page(7));
        let row = |tag| WitnessKey::Cell {
            btree_root: root,
            leaf_page: leaf,
            tag,
        };
        let comparisons = || LEAF_COMPARISONS.with(std::cell::Cell::get);
        for peer_begins in [false, true] {
            let locks = InProcessPageLockTable::new();
            let index = CommitIndex::new();
            let mut registry = ConcurrentRegistry::new();
            let writer = registry.begin_concurrent(test_snapshot(10)).unwrap();
            {
                let mut handle = registry.get_mut(writer).unwrap();
                handle.record_read_witness(row(5));
                concurrent_write_page(&mut handle, &locks, leaf, test_data()).unwrap();
                handle.record_write_witness(WitnessKey::Page(leaf));
                handle.name_changed_leaves(vec![leaf_to_compare(
                    leaf,
                    &[(4, 1), (5, 1), (6, 1)],
                    &[(4, 1), (5, 2), (6, 1)],
                )]);
            }
            let before = comparisons();
            let prepared = prepare_concurrent_commit_with_ssi(
                &mut registry,
                &index,
                &locks,
                writer,
                CommitSeq::new(11),
            )
            .unwrap();
            assert!(prepared.used_uncontended_prepare_fast_path());
            let lease = registry
                .mark_publication_pending(writer, prepared.txn_token())
                .unwrap();
            assert_eq!(comparisons(), before, "alone, nobody asks for the rows");

            if peer_begins {
                for (tag, blocked) in [(5, true), (6, false)] {
                    let peer = registry.begin_concurrent(test_snapshot(10)).unwrap();
                    registry
                        .get_mut(peer)
                        .unwrap()
                        .record_read_witness(row(tag));
                    assert_eq!(
                        registry.pending_publication_blocks(peer),
                        blocked,
                        "a reader of row {tag}"
                    );
                }
            }
            lease.withdraw_to_publish();
            finalize_prepared_concurrent_commit_with_ssi(
                &mut registry,
                &index,
                &locks,
                &prepared,
                CommitSeq::new(11),
            );
            assert_eq!(comparisons(), before + usize::from(peer_begins));
            let written: Vec<WitnessKey> = registry
                .committed_writers
                .iter()
                .flat_map(|writer| writer.keys.clone())
                .collect();
            let expected = if peer_begins {
                vec![row(5)]
            } else {
                Vec::new()
            };
            assert_eq!(written, expected, "peer begins {peer_begins}");
        }
    }

    /// A leaf stands as a whole where its rows cannot be named: its reads
    /// leave more than one root open, its images are no table leaves, or a
    /// changed row has an overflow chain.
    #[test]
    fn test_leaves_whose_rows_cannot_be_named_stand_as_a_whole() {
        let leaf = test_page(7);
        let row_of = |root: u32| WitnessKey::Cell {
            btree_root: test_page(root),
            leaf_page: leaf,
            tag: 5,
        };
        let changed = || leaf_to_compare(leaf, &[(5, 1)], &[(5, 2)]);
        let whole = [WitnessKey::Page(leaf)];

        let mut no_leaf = table_leaf(&[(5, 2)]);
        no_leaf[0] = 0x0A;
        // Row 5 with 5,000 bytes, of which the leaf holds the first 908.
        let mut overflowing = table_leaf(&[(5, 2)]);
        let cell = overflowing.len() - 1000;
        overflowing[cell..cell + 3].copy_from_slice(&[0xA7, 0x08, 5]);
        overflowing[8..10].copy_from_slice(&u16::try_from(cell).unwrap().to_be_bytes());
        let images = |staged: Vec<u8>| {
            ChangedLeaf::to_compare(
                leaf,
                PageData::from_vec(table_leaf(&[(5, 1)])),
                staged,
                PageSize::DEFAULT,
                0,
            )
        };
        let cases: [(&str, &[WitnessKey], ChangedLeaf, &[WitnessKey]); 7] = [
            ("one root", &[row_of(2)], changed(), &[row_of(2)]),
            (
                "no page read beside it and page 1",
                &[WitnessKey::Page(test_page(1)), WitnessKey::Page(leaf)],
                changed(),
                &[row_of(7)],
            ),
            ("two roots", &[row_of(2), row_of(3)], changed(), &whole),
            (
                "another page read, no cell",
                &[WitnessKey::Page(test_page(9)), WitnessKey::Page(leaf)],
                changed(),
                &whole,
            ),
            ("no leaf any more", &[row_of(2)], images(no_leaf), &whole),
            ("overflow", &[row_of(2)], images(overflowing), &whole),
            (
                "nothing changed",
                &[row_of(2)],
                images(table_leaf(&[(5, 1)])),
                &whole,
            ),
        ];
        for (case, reads, change, expected) in cases {
            let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(3017));
            for read in reads {
                handle.record_read_witness(read.clone());
            }
            handle.record_write_witness(WitnessKey::Page(leaf));
            handle.name_changed_leaves(vec![change]);
            assert_eq!(handle.write_witness_keys(), whole, "{case}, not compared");
            drop(HandleView::new(&mut handle));
            assert_eq!(handle.write_witness_keys(), expected, "{case}");
        }

        // An insert reads the leaf only to place its row there (bd-idxmg).
        for (roots, expected) in [(&[2][..], [row_of(2)]), (&[2, 3], whole)] {
            let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(3017));
            handle.record_read_witness(WitnessKey::Page(test_page(9)));
            for root in roots {
                handle.record_covered_leaf_read(test_page(*root), leaf);
            }
            handle.record_write_witness(WitnessKey::Page(leaf));
            handle.name_changed_leaves(vec![changed()]);
            drop(HandleView::new(&mut handle));
            assert_eq!(
                handle.write_witness_keys(),
                expected,
                "placed under {roots:?}"
            );
        }
    }

    #[test]
    fn test_page_write_witness_preserves_overlap_without_claiming_lock() {
        let page = test_page(17);
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(302));
        handle.record_write_witness(WitnessKey::Page(page));

        assert!(
            !handle.holds_page_lock(page),
            "page-scoped SSI witnesses must not claim physical page-lock ownership"
        );
        assert!(handle.check_write_overlap(&WitnessKey::Page(page)));
        assert!(!handle.check_write_overlap(&WitnessKey::Page(test_page(18))));
    }

    #[test]
    fn test_active_candidate_scan_finds_page_write_witnesses_without_page_state() {
        let mut page_writer = ConcurrentHandle::new(test_snapshot(10), test_token(303));
        page_writer.record_write_witness(WitnessKey::Page(test_page(7)));
        assert!(
            !page_writer.holds_page_lock(test_page(7)),
            "page-scoped SSI witnesses must not manufacture a held page lock"
        );

        let mut global_writer = ConcurrentHandle::new(test_snapshot(10), test_token(304));
        global_writer.record_write_witness(WitnessKey::Custom {
            namespace: 8,
            bytes: b"global-writer".to_vec(),
        });

        let mut unrelated_writer = ConcurrentHandle::new(test_snapshot(10), test_token(305));
        unrelated_writer.record_write_witness(WitnessKey::Page(test_page(9)));

        let views = vec![
            HandleView::new(&mut page_writer),
            HandleView::new(&mut global_writer),
            HandleView::new(&mut unrelated_writer),
        ];
        let read_summary = summarize_witness_keys(&[WitnessKey::Page(test_page(7))]);

        let mut candidate_tokens =
            active_outgoing_candidates(&views, test_token(399), CommitSeq::new(20), &read_summary)
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>();
        candidate_tokens.sort_by_key(|token| token.id.get());

        assert_eq!(candidate_tokens, vec![test_token(303), test_token(304)]);
    }

    #[test]
    fn test_active_candidate_scan_keeps_tracked_write_pages_without_write_index() {
        let mut tracked_writer = ConcurrentHandle::new(test_snapshot(10), test_token(306));
        tracked_writer
            .ensure_page_state(test_page(11))
            .is_conflict_only = true;
        assert!(tracked_writer.tracks_write_conflict_page(test_page(11)));
        assert!(tracked_writer.write_index.is_empty());

        let views = vec![HandleView::new(&mut tracked_writer)];
        let read_summary = summarize_witness_keys(&[WitnessKey::Page(test_page(11))]);

        let candidate_tokens =
            active_outgoing_candidates(&views, test_token(399), CommitSeq::new(20), &read_summary)
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>();

        assert_eq!(candidate_tokens, vec![test_token(306)]);
    }

    #[test]
    fn test_active_candidate_scan_skips_disjoint_point_keys_on_same_root() {
        let root = test_page(51);
        let leaf_a = test_page(510);
        let leaf_b = test_page(511);

        let mut reader = ConcurrentHandle::new(test_snapshot(10), test_token(307));
        reader.record_read_witness(WitnessKey::for_cell_read(root, leaf_a, b"key-a"));

        let mut writer = ConcurrentHandle::new(test_snapshot(10), test_token(308));
        let (write_cell, write_page) = WitnessKey::for_point_write(root, b"key-b", leaf_b);
        writer.record_write_witness(write_cell.clone());
        writer.record_write_witness(write_page.clone());

        let views = vec![HandleView::new(&mut reader), HandleView::new(&mut writer)];
        let write_summary = summarize_witness_keys(&[write_cell.clone(), write_page.clone()]);
        let read_summary =
            summarize_witness_keys(&[WitnessKey::for_cell_read(root, leaf_a, b"key-a")]);

        let incoming =
            active_incoming_candidates(&views, test_token(399), CommitSeq::new(20), &write_summary)
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>();
        let outgoing =
            active_outgoing_candidates(&views, test_token(399), CommitSeq::new(20), &read_summary)
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>();

        assert!(incoming.is_empty());
        assert!(outgoing.is_empty());
    }

    #[test]
    fn test_active_candidate_scan_uses_presence_flags_without_materialized_keys() {
        let mut page_reader = ConcurrentHandle::new(test_snapshot(10), test_token(311));
        page_reader.record_read(test_page(7));

        let mut global_reader = ConcurrentHandle::new(test_snapshot(10), test_token(312));
        global_reader.record_read_witness(WitnessKey::Custom {
            namespace: 7,
            bytes: b"global-reader".to_vec(),
        });

        let mut unrelated_reader = ConcurrentHandle::new(test_snapshot(10), test_token(313));
        unrelated_reader.record_read(test_page(9));

        let views = vec![
            HandleView::new(&mut page_reader),
            HandleView::new(&mut global_reader),
            HandleView::new(&mut unrelated_reader),
        ];
        let write_summary = summarize_witness_keys(&[WitnessKey::Page(test_page(7))]);

        let mut candidate_tokens =
            active_incoming_candidates(&views, test_token(399), CommitSeq::new(20), &write_summary)
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>();
        candidate_tokens.sort_by_key(|token| token.id.get());

        assert_eq!(candidate_tokens, vec![test_token(311), test_token(312)]);
    }

    /// bd-i0tn6 lever 4: the candidate scan returns exactly what the
    /// per-commit candidate index returned, the same peers in the same order,
    /// for random peer views and committer summaries: page, page-witness and
    /// exact-cell overlaps, global keys on either side, inactive peers, the
    /// committer's own view, and peers that began at or after the commit
    /// sequence.
    #[test]
    fn test_active_candidate_scan_matches_the_candidate_index() {
        struct XorShift(u64);

        impl XorShift {
            fn below(&mut self, bound: u64) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0 % bound
            }

            fn page(&mut self) -> PageNumber {
                test_page(1 + u32::try_from(self.below(10)).expect("page fits u32"))
            }

            fn pages(&mut self) -> Vec<PageNumber> {
                let mut pages: Vec<PageNumber> = (0..self.below(4)).map(|_| self.page()).collect();
                pages.sort_unstable();
                pages.dedup();
                pages
            }

            fn cells(&mut self) -> Vec<(PageNumber, u64)> {
                let mut cells: Vec<(PageNumber, u64)> = (0..self.below(3))
                    .map(|_| {
                        (
                            test_page(1 + u32::try_from(self.below(3)).expect("root fits u32")),
                            self.below(4),
                        )
                    })
                    .collect();
                cells.sort_unstable();
                cells.dedup();
                cells
            }

            fn keys(&mut self) -> Vec<WitnessKey> {
                (0..=self.below(3))
                    .map(|_| match self.below(8) {
                        0..=2 => WitnessKey::Page(self.page()),
                        3..=5 => WitnessKey::Cell {
                            btree_root: test_page(
                                1 + u32::try_from(self.below(3)).expect("root fits u32"),
                            ),
                            leaf_page: self.page(),
                            tag: self.below(4),
                        },
                        6 => WitnessKey::KeyRange {
                            btree_root: test_page(
                                1 + u32::try_from(self.below(3)).expect("root fits u32"),
                            ),
                            lo: Vec::new(),
                            hi: vec![1],
                        },
                        _ => {
                            if self.below(6) == 0 {
                                WitnessKey::Custom {
                                    namespace: 1,
                                    bytes: vec![1],
                                }
                            } else {
                                WitnessKey::Page(self.page())
                            }
                        }
                    })
                    .collect()
            }
        }

        let tokens = |candidates: Vec<&dyn ActiveTxnView>| {
            candidates
                .into_iter()
                .map(|candidate| candidate.token())
                .collect::<Vec<_>>()
        };
        let mut rng = XorShift(0x2545_f491_4f6c_dd1d);
        let committer = test_token(100_000);
        let (mut incoming_hits, mut outgoing_hits) = (0_usize, 0_usize);
        for case in 0..2_000_u64 {
            let peers = rng.below(8);
            let views: Vec<HandleView> = (0..peers)
                .map(|peer| {
                    let mut bits = 0;
                    if rng.below(5) != 0 {
                        bits |= HandleViewFlags::ACTIVE;
                    }
                    if rng.below(8) == 0 {
                        bits |= HandleViewFlags::GLOBAL_READ_WITNESSES;
                    }
                    if rng.below(8) == 0 {
                        bits |= HandleViewFlags::GLOBAL_WRITE_WITNESSES;
                    }
                    HandleView {
                        token: if rng.below(10) == 0 {
                            committer
                        } else {
                            test_token(case * 16 + peer + 1)
                        },
                        begin_seq: CommitSeq::new(5 + rng.below(10)),
                        flags: HandleViewFlags(bits),
                        parts: std::sync::Arc::new(HandleViewParts {
                            read_pages: rng.pages(),
                            read_page_witness_pages: rng.pages(),
                            read_exact_cells: rng.cells(),
                            reads_key_range: false,
                            write_pages: rng.pages(),
                            write_page_witness_pages: rng.pages(),
                            write_exact_cells: rng.cells(),
                            write_changed_pages: Vec::new(),
                        }),
                        has_in_rw: std::cell::Cell::new(false),
                        has_out_rw: std::cell::Cell::new(false),
                    }
                })
                .collect();
            let index = ActiveEdgeDiscoveryIndex::build(&views);
            let commit_seq = CommitSeq::new(5 + rng.below(12));
            let write_summary = summarize_witness_keys(&rng.keys());
            let read_summary = summarize_witness_keys(&rng.keys());

            let expected_incoming = tokens(index.incoming_candidate_refs(
                &views,
                committer,
                CommitSeq::new(1),
                commit_seq,
                &write_summary,
            ));
            let expected_outgoing = tokens(index.outgoing_candidate_refs(
                &views,
                committer,
                CommitSeq::new(1),
                commit_seq,
                &read_summary,
            ));
            assert_eq!(
                tokens(active_incoming_candidates(
                    &views,
                    committer,
                    commit_seq,
                    &write_summary
                )),
                expected_incoming,
                "case {case}: incoming candidates for {write_summary:?}"
            );
            assert_eq!(
                tokens(active_outgoing_candidates(
                    &views,
                    committer,
                    commit_seq,
                    &read_summary
                )),
                expected_outgoing,
                "case {case}: outgoing candidates for {read_summary:?}"
            );
            incoming_hits += expected_incoming.len();
            outgoing_hits += expected_outgoing.len();
        }
        assert!(
            incoming_hits >= 200 && outgoing_hits >= 200,
            "the schedule must produce candidates on both sides (incoming {incoming_hits}, \
             outgoing {outgoing_hits})"
        );
    }

    /// bd-i0tn6 lever 4: the pending-publication check applies the full
    /// candidate rules to each pending peer. A validator that reads the same
    /// key as the pending session wrote, through another leaf (an exact-cell
    /// overlap and nothing else), must wait; one that reads another key on
    /// the same root must not.
    #[test]
    fn test_pending_publication_blocks_on_an_exact_cell_overlap_alone() {
        let root = test_page(61);
        let mut registry = ConcurrentRegistry::new();
        let pending = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(pending).unwrap();
            let (cell, page) = WitnessKey::for_point_write(root, b"key-k", test_page(610));
            handle.record_write_witness(cell);
            handle.record_write_witness(page);
        }
        let same_key = registry.begin_concurrent(test_snapshot(10)).unwrap();
        registry
            .get_mut(same_key)
            .unwrap()
            .record_read_witness(WitnessKey::for_cell_read(root, test_page(611), b"key-k"));
        let other_key = registry.begin_concurrent(test_snapshot(10)).unwrap();
        registry
            .get_mut(other_key)
            .unwrap()
            .record_read_witness(WitnessKey::for_cell_read(root, test_page(612), b"key-z"));

        let token = registry.get(pending).unwrap().txn_token();
        let lease = registry.mark_publication_pending(pending, token).unwrap();
        assert!(
            registry.pending_publication_blocks(same_key),
            "the same key through another leaf can form an rw-edge into the pending session"
        );
        assert!(
            !registry.pending_publication_blocks(other_key),
            "another key on the same root is disjoint"
        );
        drop(lease);
        assert!(!registry.pending_publication_blocks(same_key));
    }

    #[test]
    fn test_prepare_materializes_dro_decision_for_edgeful_commit() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(20));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(30));
            concurrent_write_page(&mut h2, &lock_table, test_page(20), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed");

        let decision = prepared
            .dro_t3_decision()
            .expect("edgeful prepare should materialize a DRO decision");
        assert_eq!(decision.active_readers, 1);
        assert_eq!(decision.active_writers, 1);
        assert!(decision.threshold >= 0.0);
    }

    #[test]
    fn test_conflict_heat_adversarial_overlap_workload_records_page_heat_graph() {
        let _guard = enable_conflict_heat_telemetry_for_test();
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        registry
            .conflict_topology_domain()
            .set_policy_mode(fsqlite_btree::ConflictTopologyPolicyMode::Enforced);

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s3 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(10));
            concurrent_write_page(&mut h1, &lock_table, test_page(20), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(20));
            concurrent_write_page(&mut h2, &lock_table, test_page(10), test_data()).unwrap();
        }
        {
            let mut h3 = registry.get_mut(s3).unwrap();
            h3.record_read(test_page(20));
            concurrent_write_page(&mut h3, &lock_table, test_page(30), test_data()).unwrap();
        }

        let result = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        );

        assert!(matches!(
            result,
            Err((
                MvccError::BusySnapshot,
                FcwResult::Abort {
                    reason: SsiAbortReason::Pivot
                }
            ))
        ));

        let snapshot = conflict_heat_telemetry_snapshot();
        assert_eq!(snapshot.schema_version, "fsqlite.mvcc.conflict_heat.v1");
        assert_eq!(snapshot.observations_total, 1);
        assert_eq!(snapshot.max_writer_overlap_estimate, 2);
        assert_eq!(snapshot.max_conflict_heat, 3);
        assert_eq!(snapshot.overlap_edges.len(), 3);

        let hot_page = snapshot
            .top_pages
            .iter()
            .find(|page| page.page_no == 20)
            .expect("page 20 should be the incoming overlap hotspot");
        assert_eq!(hot_page.conflict_heat, 2);
        assert_eq!(hot_page.writer_overlap_estimate, 2);

        let outgoing_page = snapshot
            .top_pages
            .iter()
            .find(|page| page.page_no == 10)
            .expect("page 10 should record the outgoing overlap");
        assert_eq!(outgoing_page.conflict_heat, 1);

        let split_advice =
            registry
                .conflict_topology_domain()
                .split_advice(test_page(20), "right_edge", 6_500);
        assert!(split_advice.topology_hot);
        assert!(split_advice.applied);
        assert_eq!(split_advice.effective_target_left_basis_points, 8_000);
        assert_eq!(split_advice.split_reason(), "mvcc_conflict_heat_hot_page");

        // Database-scoped isolation: heating this registry's domain must leave
        // the process-default domain cold.
        let default_advice =
            fsqlite_btree::conflict_topology_split_advice(test_page(20), "right_edge", 6_500);
        assert!(!default_advice.topology_hot);
        assert!(!default_advice.applied);
        assert_eq!(default_advice.effective_target_left_basis_points, 6_500);
    }

    #[test]
    fn test_prepare_uses_candidate_free_fast_path_for_disjoint_point_inserts() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let root = test_page(61);
        let leaf_a = test_page(610);
        let leaf_b = test_page(611);

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read_witness(WitnessKey::for_cell_read(root, leaf_a, b"key-a"));
            let (write_cell, _) = WitnessKey::for_point_write(root, b"key-a", leaf_a);
            h1.record_write_witness(write_cell);
            concurrent_write_page(&mut h1, &lock_table, leaf_a, test_data()).unwrap();
        }

        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read_witness(WitnessKey::for_cell_read(root, leaf_b, b"key-b"));
            let (write_cell, _) = WitnessKey::for_point_write(root, b"key-b", leaf_b);
            h2.record_write_witness(write_cell);
            concurrent_write_page(&mut h2, &lock_table, leaf_b, test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("disjoint point inserts should prepare cleanly");

        assert!(prepared.used_candidate_free_prepare_fast_path());
        assert!(!prepared.has_in_rw());
        assert!(!prepared.has_out_rw());
        assert!(prepared.conflicting_txns().is_empty());
    }

    #[test]
    fn test_prepare_uses_candidate_free_fast_path_with_disjoint_committed_history() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let root = test_page(62);
        let leaf_a = test_page(620);
        let leaf_b = test_page(621);

        registry.committed_readers.push(CommittedReaderInfo {
            token: test_token(631),
            begin_seq: CommitSeq::new(5),
            commit_seq: CommitSeq::new(11),
            had_in_rw: false,
            keys: vec![WitnessKey::for_cell_read(root, leaf_b, b"key-b")],
        });
        let (writer_cell, writer_page) = WitnessKey::for_point_write(root, b"key-b", leaf_b);
        registry.committed_writers.push(CommittedWriterInfo {
            token: test_token(632),
            commit_seq: CommitSeq::new(11),
            had_out_rw: false,
            keys: vec![writer_cell, writer_page],
        });

        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            handle.record_read_witness(WitnessKey::for_cell_read(root, leaf_a, b"key-a"));
            let (write_cell, _) = WitnessKey::for_point_write(root, b"key-a", leaf_a);
            handle.record_write_witness(write_cell);
            concurrent_write_page(&mut handle, &lock_table, leaf_a, test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(12),
        )
        .expect("disjoint committed history should not force validation");

        assert!(prepared.used_candidate_free_prepare_fast_path());
        assert!(!prepared.has_in_rw());
        assert!(!prepared.has_out_rw());
        assert!(prepared.conflicting_txns().is_empty());
    }

    #[test]
    fn test_prepare_skips_dro_decision_for_edge_free_commit() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed");

        assert!(
            prepared.dro_t3_decision().is_none(),
            "edge-free prepare should not emit a DRO decision"
        );
    }

    #[test]
    fn test_zero_witness_commit_stays_candidate_free_with_active_peer() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("zero-witness write should not need SSI candidate scans");

        assert!(prepared.used_candidate_free_prepare_fast_path());
        assert!(prepared.read_keys().is_empty());
        assert!(prepared.write_keys().is_empty());

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(11),
        );

        assert!(
            registry.committed_readers.is_empty() && registry.committed_writers.is_empty(),
            "zero-witness commits must not add empty SSI history rows"
        );
        assert!(registry.get(s2).is_some_and(|peer| peer.is_active()));
    }

    #[test]
    fn test_prepare_captures_held_lock_pages_separately_from_write_set() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let txn_id = TxnId::new(session_id).unwrap();
        let extra_lock_page = test_page(99);

        {
            let mut handle = registry.get_mut(session_id).unwrap();
            concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
            lock_table.try_acquire(extra_lock_page, txn_id).unwrap();
            handle.ensure_page_state(extra_lock_page).held_lock = true;
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed");

        assert_eq!(prepared.write_set_pages(), &[test_page(5)]);
        assert_eq!(prepared.held_lock_pages(), &[test_page(5), extra_lock_page]);
    }

    #[test]
    fn test_bd_oidt7_prepared_commit_page_sets_spill_past_inline_capacity_and_release_all_locks() {
        // Case A: 24 written+locked pages (> inline cap 4, > 16) share one
        // spilled SmallVec (distinct_held_lock_pages stays None) and publish +
        // release every single page identically to the Vec path.
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_a = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let pages_a: Vec<PageNumber> = (1..=24).rev().map(test_page).collect();
        let mut expected_a = pages_a.clone();
        expected_a.sort_unstable();
        {
            let mut handle = registry.get_mut(session_a).unwrap();
            for &page in &pages_a {
                concurrent_write_page(&mut handle, &lock_table, page, test_data()).unwrap();
            }
        }

        let prepared_a = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_a,
            CommitSeq::new(11),
        )
        .expect("spilled same-set prepare should succeed");
        assert!(
            prepared_a.write_set_pages.spilled(),
            "24 pages must exercise SmallVec heap spill past inline cap {}",
            super::PREPARED_PAGE_SET_INLINE_CAP
        );
        assert!(
            prepared_a.distinct_held_lock_pages.is_none(),
            "identical write and lock sets must share write_set_pages without a second buffer"
        );
        assert_eq!(prepared_a.write_set_pages(), expected_a.as_slice());
        assert_eq!(prepared_a.held_lock_pages(), expected_a.as_slice());

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared_a,
            CommitSeq::new(11),
        );
        let peer_txn = TxnId::new(9001).unwrap();
        for &page in &expected_a {
            assert_eq!(
                commit_index.latest(page),
                Some(CommitSeq::new(11)),
                "commit_index must record spilled page {page:?}"
            );
            lock_table
                .try_acquire(page, peer_txn)
                .expect("every spilled page lock must be released by finalize");
        }
        lock_table.release_all(peer_txn);

        // Case B: distinct write-set and held-lock-set both past inline
        // capacity (10 locked writes + 2 unlocked conflict-only writes = 12
        // write-set pages; 10 locked writes + 6 lock-only pages = 16 held locks).
        let session_b = registry.begin_concurrent(test_snapshot(11)).unwrap();
        let txn_b = TxnId::new(session_b).unwrap();
        let locked_writes: Vec<PageNumber> = (100..110).map(test_page).collect();
        let unlocked_writes: Vec<PageNumber> = vec![test_page(200), test_page(201)];
        let extra_locks: Vec<PageNumber> = (300..306).map(test_page).collect();
        {
            let mut handle = registry.get_mut(session_b).unwrap();
            for &page in &locked_writes {
                concurrent_write_page(&mut handle, &lock_table, page, test_data()).unwrap();
            }
            for &page in &unlocked_writes {
                let state = handle.ensure_page_state(page);
                state.has_staged_write = true;
                state.held_lock = false;
            }
            for &page in &extra_locks {
                lock_table.try_acquire(page, txn_b).unwrap();
                handle.ensure_page_state(page).held_lock = true;
            }
        }

        let mut expected_writes_b = locked_writes.clone();
        expected_writes_b.extend_from_slice(&unlocked_writes);
        expected_writes_b.sort_unstable();
        let mut expected_locks_b = locked_writes;
        expected_locks_b.extend_from_slice(&extra_locks);
        expected_locks_b.sort_unstable();

        let prepared_b = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_b,
            CommitSeq::new(12),
        )
        .expect("spilled distinct-set prepare should succeed");
        assert!(prepared_b.write_set_pages.spilled());
        assert!(prepared_b.distinct_held_lock_pages.is_some());
        assert_eq!(prepared_b.write_set_pages(), expected_writes_b.as_slice());
        assert_eq!(prepared_b.held_lock_pages(), expected_locks_b.as_slice());

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared_b,
            CommitSeq::new(12),
        );
        for &page in &expected_writes_b {
            assert_eq!(
                commit_index.latest(page),
                Some(CommitSeq::new(12)),
                "commit_index must record distinct spilled write page {page:?}"
            );
        }
        for &page in &extra_locks {
            assert_eq!(
                commit_index.latest(page),
                None,
                "lock-only page {page:?} must not enter commit_index"
            );
        }
        for &page in &expected_locks_b {
            lock_table
                .try_acquire(page, peer_txn)
                .expect("every distinct spilled lock must be released by finalize");
        }
        lock_table.release_all(peer_txn);
    }

    #[test]
    fn test_finalize_releases_prepared_held_lock_pages_when_session_missing() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let txn_id = TxnId::new(session_id).unwrap();
        let extra_lock_page = test_page(101);

        {
            let mut handle = registry.get_mut(session_id).unwrap();
            concurrent_write_page(&mut handle, &lock_table, test_page(7), test_data()).unwrap();
            lock_table.try_acquire(extra_lock_page, txn_id).unwrap();
            handle.ensure_page_state(extra_lock_page).held_lock = true;
        }

        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            session_id,
            CommitSeq::new(11),
        )
        .expect("prepare should succeed");

        let shared_handle = registry.remove(session_id).expect("active handle");
        registry.recycle_handle(shared_handle);

        let other_txn = TxnId::new(999).unwrap();
        assert!(
            lock_table.try_acquire(extra_lock_page, other_txn).is_err(),
            "extra held lock should still be owned before finalize"
        );

        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(11),
        );

        assert!(
            lock_table.try_acquire(extra_lock_page, other_txn).is_ok(),
            "finalize should release held locks captured at prepare time"
        );
        assert!(
            lock_table.try_acquire(test_page(7), other_txn).is_ok(),
            "finalize should also release normal write-set locks"
        );
    }

    // -----------------------------------------------------------------------
    // Test 12: Operations on non-active handle return InvalidState.
    // -----------------------------------------------------------------------
    #[test]
    fn test_operations_on_inactive_handle() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        // Abort the handle.
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            concurrent_abort(&mut handle, &lock_table);
        }

        // Write should fail on aborted handle.
        {
            let mut handle = registry.get_mut(s1).expect("handle");
            let result = concurrent_write_page(&mut handle, &lock_table, test_page(1), test_data());
            assert_eq!(result.unwrap_err(), MvccError::InvalidState);
        }

        // Savepoint should fail on aborted handle.
        {
            let mut handle = registry.get(s1).expect("handle");
            let result = concurrent_savepoint(&mut handle, "sp1");
            assert_eq!(result.unwrap_err(), MvccError::InvalidState);
        }
    }

    // -----------------------------------------------------------------------
    // SSI Tests (bd-1xo1)
    // -----------------------------------------------------------------------

    // Test 13: SSI - read tracking records pages.
    #[test]
    fn test_ssi_read_tracking() {
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry
            .begin_concurrent(test_snapshot(10))
            .expect("session");

        let mut handle = registry.get_mut(s1).expect("handle");
        assert_eq!(handle.read_set_len(), 0);

        handle.record_read(test_page(5));
        handle.record_read(test_page(10));
        handle.record_read(test_page(5)); // Duplicate, should be deduplicated.

        assert_eq!(handle.read_set_len(), 2);
        assert!(handle.read_set().contains(&test_page(5)));
        assert!(handle.read_set().contains(&test_page(10)));
    }

    // Test 14: SSI - no conflict when reads/writes don't overlap.
    #[test]
    fn test_ssi_no_conflict_disjoint() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // T1: reads page 5, writes page 10.
        // T2: reads page 20, writes page 30.
        // No overlap → both commit.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // T1 reads and writes.
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(5));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
            // B
        }

        // T2 reads and writes.
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(20));
            concurrent_write_page(&mut h2, &lock_table, test_page(30), test_data()).unwrap();
        }

        // Both should commit successfully.
        let seq1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("T1 commits");
        assert_eq!(seq1, CommitSeq::new(11));

        let seq2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        )
        .expect("T2 commits");
        assert_eq!(seq2, CommitSeq::new(12));
    }

    // Test 14b: committed SSI history is pruned on transaction completion.
    #[test]
    fn test_ssi_committed_history_pruned_on_completion() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(5));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(10));
            concurrent_write_page(&mut h2, &lock_table, test_page(20), test_data()).unwrap();
        }

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("first txn commits while second is still active");

        assert_eq!(
            registry.committed_readers.len(),
            1,
            "reader history retained while overlapping txn is active"
        );
        assert_eq!(
            registry.committed_writers.len(),
            1,
            "writer history retained while overlapping txn is active"
        );

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(11),
        )
        .expect("second txn commits");

        assert!(
            registry.committed_readers.is_empty(),
            "reader history pruned once no active transactions remain"
        );
        assert!(
            registry.committed_writers.is_empty(),
            "writer history pruned once no active transactions remain"
        );
    }

    /// bd-zc8di: finalize builds no committed-history record that its own
    /// prune drops: none for a commit no active transaction overlaps, none
    /// for one at or below a live peer's snapshot. It still builds (and
    /// keeps) the records of a commit above a live peer's snapshot. Record
    /// ids count the records built.
    #[test]
    fn test_finalize_builds_no_history_record_its_prune_drops() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let built = |registry: &ConcurrentRegistry| {
            (
                registry.committed_readers.next_id,
                registry.committed_writers.next_id,
            )
        };

        // A peer that is active but already sees the commit (snapshot 20)
        // retains nothing committed at 15.
        let late_peer = registry.begin_concurrent(test_snapshot(20)).unwrap();
        let early = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(early).unwrap();
            handle.record_read(test_page(5));
            concurrent_write_page(&mut handle, &lock_table, test_page(10), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            early,
            CommitSeq::new(15),
        )
        .expect("a commit below the live peer's snapshot");
        assert!(
            registry.committed_readers.is_empty() && registry.committed_writers.is_empty(),
            "nothing is retained at or below the horizon"
        );
        assert_eq!(
            built(&registry),
            (0, 0),
            "no record is built for a commit at or below a live peer's snapshot"
        );

        // A commit above the live peer's snapshot keeps both records.
        let overlapping = registry.begin_concurrent(test_snapshot(20)).unwrap();
        {
            let mut handle = registry.get_mut(overlapping).unwrap();
            handle.record_read(test_page(30));
            concurrent_write_page(&mut handle, &lock_table, test_page(31), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            overlapping,
            CommitSeq::new(21),
        )
        .expect("a commit above the live peer's snapshot");
        assert_eq!(
            (
                registry.committed_readers.len(),
                registry.committed_writers.len()
            ),
            (1, 1),
            "the live peer (snapshot 20) overlaps the commit at 21"
        );
        assert_eq!(built(&registry), (1, 1));

        // The peer's own commit leaves no active transaction: its records
        // are not built and the retained ones are cleared.
        {
            let mut handle = registry.get_mut(late_peer).unwrap();
            handle.record_read(test_page(40));
            concurrent_write_page(&mut handle, &lock_table, test_page(41), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            late_peer,
            CommitSeq::new(22),
        )
        .expect("the last active transaction commits");
        assert!(
            registry.committed_readers.is_empty() && registry.committed_writers.is_empty(),
            "the history is cleared once no transaction is active"
        );
        assert_eq!(
            built(&registry),
            (1, 1),
            "no record is built for a commit no active transaction overlaps"
        );
    }

    /// bd-i0tn6: the committed-history lengths are population inputs of the
    /// DRO active-pivot decision (`evaluate_prepare_t3_dro`), so every commit
    /// must prune exactly. A long-running session pins the history of 16
    /// commits, and its own commit moves the retention horizon past all of
    /// them. The pivot decision that follows sees 3 readers and 3 writers,
    /// where the DRO lets the active pivot continue. A prune that lags (keeps
    /// those 16 records) reads 19 / 19, which the default matrix aborts.
    #[test]
    fn test_dro_pivot_decision_reads_the_exactly_pruned_history() {
        use crate::ssi_abort_policy::{DroLiveController, DroLiveControllerConfig};

        let default_matrix =
            DroLiveController::new(DroLiveControllerConfig::default()).current_matrix();
        assert!(
            !default_matrix.evaluate(3, 3).should_abort(),
            "precondition: the default DRO matrix lets a pivot at 3 / 3 continue"
        );
        assert!(
            default_matrix.evaluate(19, 19).should_abort(),
            "precondition: the default DRO matrix aborts a pivot at 19 / 19, so a lagging \
             prune changes the decision"
        );

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let long_running = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(long_running).unwrap();
            handle.record_read(test_page(900));
            concurrent_write_page(&mut handle, &lock_table, test_page(901), test_data()).unwrap();
        }
        for i in 0..16_u32 {
            let session = registry
                .begin_concurrent(test_snapshot(10 + u64::from(i)))
                .unwrap();
            {
                let mut handle = registry.get_mut(session).unwrap();
                handle.record_read(test_page(100 + i));
                concurrent_write_page(&mut handle, &lock_table, test_page(200 + i), test_data())
                    .unwrap();
            }
            concurrent_commit_with_ssi(
                &mut registry,
                &commit_index,
                &lock_table,
                session,
                CommitSeq::new(11 + u64::from(i)),
            )
            .expect("a disjoint transaction commits");
            registry
                .remove(session)
                .expect("the committed session leaves the registry");
        }
        assert_eq!(
            (
                registry.committed_readers.len(),
                registry.committed_writers.len()
            ),
            (16, 16),
            "the long-running session (snapshot 10) pins every later commit"
        );

        // The pivot reads 300 and writes 301. `in_source` reads 301, so its
        // commit gives the pivot an incoming edge; `out_target` writes 300,
        // so its commit gives the pivot the outgoing edge.
        let pivot = registry.begin_concurrent(test_snapshot(26)).unwrap();
        let in_source = registry.begin_concurrent(test_snapshot(26)).unwrap();
        let out_target = registry.begin_concurrent(test_snapshot(26)).unwrap();
        {
            let mut handle = registry.get_mut(pivot).unwrap();
            handle.record_read(test_page(300));
            concurrent_write_page(&mut handle, &lock_table, test_page(301), test_data()).unwrap();
        }
        {
            let mut handle = registry.get_mut(in_source).unwrap();
            handle.record_read(test_page(301));
            concurrent_write_page(&mut handle, &lock_table, test_page(302), test_data()).unwrap();
        }
        {
            let mut handle = registry.get_mut(out_target).unwrap();
            handle.record_read(test_page(303));
            concurrent_write_page(&mut handle, &lock_table, test_page(300), test_data()).unwrap();
        }

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            long_running,
            CommitSeq::new(27),
        )
        .expect("the long-running session commits");
        registry
            .remove(long_running)
            .expect("the long-running session leaves the registry");
        assert_eq!(
            (
                registry.committed_readers.len(),
                registry.committed_writers.len()
            ),
            (1, 1),
            "its commit prunes the 16 records at or below the new horizon 26"
        );

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            in_source,
            CommitSeq::new(28),
        )
        .expect("the incoming-edge source commits");
        registry
            .remove(in_source)
            .expect("the incoming-edge source leaves the registry");
        {
            let handle = registry.get(pivot).unwrap();
            assert!(handle.has_in_rw(), "in_source read what the pivot writes");
            assert!(!handle.has_out_rw());
            assert!(!handle.is_marked_for_abort());
        }
        assert_eq!(
            (
                registry.committed_readers.len(),
                registry.committed_writers.len()
            ),
            (2, 2)
        );

        let live_matrix = DroLiveController::global().current_matrix();
        let expected_mark = live_matrix.evaluate(3, 3).should_abort();
        let prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            out_target,
            CommitSeq::new(29),
        )
        .expect("the outgoing-edge target prepares");
        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &prepared,
            CommitSeq::new(29),
        );

        {
            let handle = registry.get(pivot).unwrap();
            assert!(
                handle.has_in_rw() && handle.has_out_rw(),
                "the pivot carries both rw flags"
            );
            assert_eq!(
                handle.is_marked_for_abort(),
                expected_mark,
                "the active pivot is marked exactly when the DRO decision at the pruned \
                 populations (3 readers, 3 writers) aborts"
            );
        }
        let decision = prepared
            .dro_t3_decision()
            .expect("an edgeful prepare materializes a DRO decision");
        assert_eq!(
            (decision.active_readers, decision.active_writers),
            (3, 3),
            "the DRO populations count 1 other active session plus 2 retained records each side"
        );
    }

    /// bd-i0tn6: physical commits run outside the registry guard, so history
    /// can be published out of commit order. A prune drops every record at or
    /// below the horizon wherever it sits, and its pages stop yielding it as a
    /// candidate; a prune that only pops from the front keeps it.
    #[test]
    fn test_prune_drops_history_published_out_of_commit_order() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let pin = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let later_horizon = registry.begin_concurrent(test_snapshot(20)).unwrap();
        let older = registry.begin_concurrent(test_snapshot(18)).unwrap();
        let newer = registry.begin_concurrent(test_snapshot(18)).unwrap();
        for (session, page) in [(pin, 600), (later_horizon, 610), (older, 620), (newer, 630)] {
            let mut handle = registry.get_mut(session).unwrap();
            handle.record_read(test_page(page));
            concurrent_write_page(&mut handle, &lock_table, test_page(page + 1), test_data())
                .unwrap();
        }
        let newer_token = registry.get(newer).unwrap().txn_token();

        let older_prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            older,
            CommitSeq::new(19),
        )
        .expect("older prepares");
        let newer_prepared = prepare_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            newer,
            CommitSeq::new(21),
        )
        .expect("newer prepares");
        // The later commit publishes first.
        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &newer_prepared,
            CommitSeq::new(21),
        );
        finalize_prepared_concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            &older_prepared,
            CommitSeq::new(19),
        );
        registry.remove(older).expect("older leaves the registry");
        registry.remove(newer).expect("newer leaves the registry");

        let commit_seqs = |registry: &ConcurrentRegistry| {
            (
                registry
                    .committed_readers
                    .iter()
                    .map(|reader| reader.commit_seq.get())
                    .collect::<Vec<_>>(),
                registry
                    .committed_writers
                    .iter()
                    .map(|writer| writer.commit_seq.get())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(
            commit_seqs(&registry),
            (vec![21, 19], vec![21, 19]),
            "published out of commit order and pinned by the snapshot-10 session"
        );

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            pin,
            CommitSeq::new(22),
        )
        .expect("the pinning session commits");
        registry.remove(pin).expect("pin leaves the registry");
        assert_eq!(
            commit_seqs(&registry),
            (vec![21, 22], vec![21, 22]),
            "with the horizon at 20 the record committed at 19 goes although a retained \
             record precedes it"
        );
        registry.committed_readers.assert_matches_rebuild();
        registry.committed_writers.assert_matches_rebuild();

        let probe = |page: u32| summarize_witness_keys(&[WitnessKey::Page(test_page(page))]);
        let reader_hits = |page: u32| {
            registry
                .committed_reader_candidates(
                    test_token(999),
                    CommitSeq::new(0),
                    CommitSeq::new(100),
                    &probe(page),
                )
                .into_iter()
                .map(|reader| reader.token)
                .collect::<Vec<_>>()
        };
        let writer_hits = |page: u32| {
            registry
                .committed_writer_candidates(
                    test_token(999),
                    CommitSeq::new(0),
                    CommitSeq::new(100),
                    &probe(page),
                )
                .into_iter()
                .map(|writer| writer.token)
                .collect::<Vec<_>>()
        };
        assert!(
            reader_hits(620).is_empty(),
            "the pruned reader is unindexed"
        );
        assert!(
            writer_hits(621).is_empty(),
            "the pruned writer is unindexed"
        );
        assert_eq!(reader_hits(630), vec![newer_token]);
        assert_eq!(writer_hits(631), vec![newer_token]);

        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            later_horizon,
            CommitSeq::new(23),
        )
        .expect("the last session commits");
        assert!(registry.committed_readers.is_empty());
        assert!(registry.committed_writers.is_empty());
        registry.committed_readers.assert_matches_rebuild();
        registry.committed_writers.assert_matches_rebuild();
    }

    /// bd-i0tn6: against the earlier layout (a vector in publication order,
    /// `retain` on prune, indexes of positions rebuilt from every record), the
    /// incremental history keeps the same records in the same order, returns
    /// the same candidates in the same order, and its indexes equal a rebuild
    /// after every step. Pushes arrive up to three commits out of order and
    /// horizons move both ways. The history indexes above `index_above` and
    /// drops its indexes at `unindex_at` (bd-zc8di). Returns how often a
    /// prune removed a record behind a retained one, and how often the
    /// history built and dropped its indexes.
    fn committed_history_oracle_run(
        index_above: usize,
        unindex_at: usize,
    ) -> (usize, usize, usize) {
        struct XorShift(u64);

        impl XorShift {
            fn below(&mut self, bound: u64) -> u64 {
                self.0 ^= self.0 << 13;
                self.0 ^= self.0 >> 7;
                self.0 ^= self.0 << 17;
                self.0 % bound
            }

            fn page(&mut self) -> PageNumber {
                test_page(1 + u32::try_from(self.below(12)).expect("page fits u32"))
            }

            fn keys(&mut self) -> Vec<WitnessKey> {
                let count = 1 + self.below(3);
                (0..count)
                    .map(|_| match self.below(9) {
                        0..=3 => WitnessKey::Page(self.page()),
                        4 | 5 => WitnessKey::Cell {
                            btree_root: test_page(1 + u32::try_from(self.below(3)).unwrap()),
                            leaf_page: self.page(),
                            tag: self.below(4),
                        },
                        6 => WitnessKey::ByteRange {
                            page: self.page(),
                            start: 0,
                            len: 8,
                        },
                        7 => WitnessKey::KeyRange {
                            btree_root: test_page(1 + u32::try_from(self.below(3)).unwrap()),
                            lo: Vec::new(),
                            hi: vec![1],
                        },
                        _ => {
                            if self.below(4) == 0 {
                                WitnessKey::Custom {
                                    namespace: 1,
                                    bytes: vec![u8::try_from(self.below(3)).unwrap()],
                                }
                            } else {
                                WitnessKey::Page(self.page())
                            }
                        }
                    })
                    .collect()
            }
        }

        /// The earlier position-index lookup, written as a scan.
        fn reference_candidates(
            model: &[CommittedWriterInfo],
            probe: &WitnessKeySummary,
        ) -> Vec<TxnToken> {
            model
                .iter()
                .filter(|entry| {
                    if probe.has_global_keys {
                        return true;
                    }
                    let own = summarize_witness_keys(&entry.keys);
                    own.has_global_keys
                        || probe
                            .page_witness_pages
                            .iter()
                            .any(|page| own.pages.contains(page))
                        || probe.cell_witnesses.iter().any(|cell| {
                            own.page_witness_pages.contains(&cell.btree_root)
                                || own.page_witness_pages.contains(&cell.leaf_page)
                                || own
                                    .cell_witnesses
                                    .iter()
                                    .any(|own_cell| own_cell.exact_key() == cell.exact_key())
                        })
                })
                .map(|entry| entry.token)
                .collect()
        }

        let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
        let mut history: CommittedHistory<CommittedWriterInfo> = CommittedHistory::new();
        history.set_index_thresholds(index_above, unindex_at);
        let mut model: Vec<CommittedWriterInfo> = Vec::new();
        let mut frontier = 100_u64;
        let mut pruned_out_of_order = 0_usize;
        let mut was_indexed = history.indexed;
        let (mut index_builds, mut index_drops) = (0_usize, 0_usize);
        for step in 1..=2_000_u64 {
            match rng.below(100) {
                0..=54 => {
                    frontier += 1;
                    let info = CommittedWriterInfo {
                        token: test_token(step),
                        commit_seq: CommitSeq::new(frontier - rng.below(4)),
                        had_out_rw: false,
                        keys: rng.keys(),
                    };
                    history.push(info.clone());
                    model.push(info);
                }
                55..=89 => {
                    let horizon = frontier.saturating_sub(rng.below(10));
                    let first_kept = model
                        .iter()
                        .position(|entry| entry.commit_seq.get() > horizon);
                    if let Some(first_kept) = first_kept
                        && model[first_kept..]
                            .iter()
                            .any(|entry| entry.commit_seq.get() <= horizon)
                    {
                        pruned_out_of_order += 1;
                    }
                    history.prune_at_or_before(CommitSeq::new(horizon));
                    model.retain(|entry| entry.commit_seq.get() > horizon);
                }
                90 => {
                    history.clear();
                    model.clear();
                }
                _ => {}
            }

            assert_eq!(history.len(), model.len(), "step {step}: length");
            assert_eq!(history.is_empty(), model.is_empty(), "step {step}");
            assert_eq!(
                history
                    .iter()
                    .map(|entry| (entry.token, entry.commit_seq))
                    .collect::<Vec<_>>(),
                model
                    .iter()
                    .map(|entry| (entry.token, entry.commit_seq))
                    .collect::<Vec<_>>(),
                "step {step}: retained records in publication order"
            );
            history.assert_matches_rebuild();
            if history.indexed != was_indexed {
                if history.indexed {
                    index_builds += 1;
                } else {
                    index_drops += 1;
                }
                was_indexed = history.indexed;
            }
            for _ in 0..3 {
                let probe = summarize_witness_keys(&rng.keys());
                assert_eq!(
                    history
                        .candidates(&probe)
                        .into_iter()
                        .map(|entry| entry.token)
                        .collect::<Vec<_>>(),
                    reference_candidates(&model, &probe),
                    "step {step}: candidates for {probe:?}"
                );
            }
        }
        (pruned_out_of_order, index_builds, index_drops)
    }

    /// The oracle run at the production thresholds, where the schedule's
    /// histories are mostly scanned (bd-zc8di).
    #[test]
    fn test_committed_history_matches_a_rebuilt_vector_under_out_of_order_pushes_and_prunes() {
        let (pruned_out_of_order, index_builds, index_drops) = committed_history_oracle_run(
            super::COMMITTED_HISTORY_INDEX_ABOVE,
            super::COMMITTED_HISTORY_UNINDEX_AT,
        );
        // The fixed seed prunes behind a retained record 47 times in 2,000
        // steps; the bound keeps the schedule from silently losing that case.
        assert!(
            pruned_out_of_order >= 25,
            "the schedule prunes behind a retained record often ({pruned_out_of_order} times)"
        );
        eprintln!("production thresholds: {index_builds} index builds, {index_drops} drops");
    }

    /// The oracle run with the indexes kept whenever a record is held
    /// (bd-i0tn6's indexed mode, bd-zc8di).
    #[test]
    fn test_indexed_committed_history_matches_a_rebuilt_vector() {
        let (pruned_out_of_order, index_builds, index_drops) = committed_history_oracle_run(0, 0);
        assert!(
            pruned_out_of_order >= 25,
            "the schedule prunes behind a retained record often ({pruned_out_of_order} times)"
        );
        assert!(
            index_builds >= 1 && index_builds - index_drops <= 1,
            "an always-indexed history builds its indexes at the first push after each emptying \
             ({index_builds} builds, {index_drops} drops)"
        );
    }

    /// The oracle run with thresholds the schedule crosses often, so every
    /// candidate query and prune also runs right after the history built or
    /// dropped its indexes (bd-zc8di).
    #[test]
    fn test_committed_history_switching_index_modes_matches_a_rebuilt_vector() {
        let (pruned_out_of_order, index_builds, index_drops) = committed_history_oracle_run(6, 2);
        assert!(
            pruned_out_of_order >= 25,
            "the schedule prunes behind a retained record often ({pruned_out_of_order} times)"
        );
        assert!(
            index_builds >= 50 && index_drops >= 50,
            "the schedule crosses both thresholds often ({index_builds} builds, {index_drops} drops)"
        );
    }

    // Test 15: SSI - pivot detection aborts transaction with both in/out edges.
    #[test]
    fn test_ssi_pivot_abort() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // Classic write skew setup:
        // T1: reads A, writes B.
        // T2: reads B, writes A.
        //
        // When T1 tries to commit:
        // - Incoming: T2 read B, T1 writes B → incoming edge from T2 to T1
        // - Outgoing: T1 read A, T2 writes A → outgoing edge to T2
        // T1 has BOTH → T1 must abort.

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // T1: reads page 5 (A), writes page 10 (B).
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(5)); // A
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
            // B
        }

        // T2: reads page 10 (B), writes page 5 (A).
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(10)); // B
            concurrent_write_page(&mut h2, &lock_table, test_page(5), test_data()).unwrap();
            // A
        }

        // T1 tries to commit first: it has both incoming and outgoing edges.
        // Incoming: T2 read B (page 10), T1 writes B → edge from T2 to T1
        // Outgoing: T1 read A (page 5), T2 writes A → edge from T1 to T2
        // T1 is pivot and must abort.
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        );
        assert!(
            result1.is_err(),
            "T1 should abort as pivot (both in and out edges)"
        );
        let (err, _) = result1.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);

        // After T1 aborted, T2 can now commit (T1 is no longer active, so no edges).
        let result2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(11),
        );
        assert!(result2.is_ok(), "T2 should commit after T1 aborted");
    }

    /// bd-i0tn6: the cached view parts equal a fresh build after every kind of
    /// mutation that feeds them. Each check leaves the cache filled, so a
    /// mutation point that forgets to drop it fails at that step.
    #[test]
    fn test_view_parts_cache_matches_a_fresh_build_after_every_mutation() {
        let lock_table = InProcessPageLockTable::new();
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9101));
        let check = |handle: &mut ConcurrentHandle, step: &str| {
            let cached = handle.view_parts();
            let fresh_summaries = WitnessSummaries::build(handle);
            assert_eq!(
                *cached,
                HandleViewParts::build(handle, &fresh_summaries),
                "cached view parts are stale after {step}"
            );
            // bd-umf4y: the summaries cache follows every witness change too.
            assert_eq!(
                handle.witness_summaries(),
                fresh_summaries,
                "cached witness summaries are stale after {step}"
            );
        };
        check(&mut handle, "creation");
        handle.record_read(test_page(3));
        check(&mut handle, "record_read");
        handle.record_read_witness(WitnessKey::for_cell_read(
            test_page(40),
            test_page(41),
            b"k",
        ));
        check(&mut handle, "record_read_witness");
        handle.record_read_witness(WitnessKey::Custom {
            namespace: 2,
            bytes: b"global-read".to_vec(),
        });
        check(&mut handle, "a global read witness");
        handle.record_write_witness(WitnessKey::Page(test_page(6)));
        check(&mut handle, "record_write_witness");
        concurrent_write_page(&mut handle, &lock_table, test_page(7), test_data()).unwrap();
        check(&mut handle, "concurrent_write_page");
        let savepoint = concurrent_savepoint(&mut handle, "sp").unwrap();
        concurrent_track_write_conflict_page(&mut handle, &lock_table, test_page(8)).unwrap();
        check(&mut handle, "concurrent_track_write_conflict_page");
        concurrent_free_page(&mut handle, &lock_table, test_page(9)).unwrap();
        check(&mut handle, "concurrent_free_page");
        concurrent_mark_metadata_exempt(&mut handle, test_page(7));
        check(&mut handle, "concurrent_mark_metadata_exempt");
        concurrent_rollback_to_savepoint(&mut handle, &lock_table, &savepoint).unwrap();
        check(&mut handle, "concurrent_rollback_to_savepoint");
        concurrent_clear_page_state(&mut handle, &lock_table, test_page(7)).unwrap();
        check(&mut handle, "concurrent_clear_page_state");
        handle.reset_for_new_transaction(test_snapshot(20), test_token(9102));
        check(&mut handle, "reset_for_new_transaction");
        assert!(
            HandleViewParts::build(&handle, &WitnessSummaries::build(&handle))
                .write_pages
                .is_empty()
        );
    }

    /// bd-i0tn6: validations with no change in between share one build; the
    /// next change makes the following view a new build. A handle without the
    /// cache builds every time and fails the first assertion.
    #[test]
    fn test_view_parts_are_shared_until_the_handle_changes() {
        let lock_table = InProcessPageLockTable::new();
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9103));
        handle.record_read(test_page(4));
        concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        let first = HandleView::new(&mut handle);
        let second = HandleView::new(&mut handle);
        assert!(Arc::ptr_eq(&first.parts, &second.parts));
        handle.record_read(test_page(12));
        let third = HandleView::new(&mut handle);
        assert!(!Arc::ptr_eq(&second.parts, &third.parts));
        assert!(third.read_pages.binary_search(&test_page(12)).is_ok());
        assert!(second.read_pages.binary_search(&test_page(12)).is_err());
    }

    /// bd-umf4y keeper: a commit summarizes each witness set once. With two
    /// writers active, the first commit summarizes its own read and write
    /// keys and the peer's (four builds), and the peer's commit then reuses
    /// what that validation cached (none). Before bd-umf4y prepare, the
    /// view build and the history records each summarized again, ten builds
    /// for the first commit. Mutants "the summaries cache is never filled"
    /// and "hydrate summarizes without the cache": RED. The history records
    /// carry the same summaries (`push_summarized` checks them against their
    /// keys in debug builds).
    #[test]
    fn test_one_commit_summarizes_each_witness_set_once_bd_umf4y() {
        use std::cell::Cell;

        use super::{WITNESS_SUMMARY_BUILDS, concurrent_commit_with_ssi};

        let builds = || WITNESS_SUMMARY_BUILDS.with(Cell::get);
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(5));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(20));
            concurrent_write_page(&mut h2, &lock_table, test_page(30), test_data()).unwrap();
        }

        let before = builds();
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        )
        .expect("T1 commits");
        assert_eq!(
            builds() - before,
            4,
            "bd-umf4y: the first commit summarizes its own two witness sets and its peer's two"
        );
        assert_eq!(registry.committed_readers.len(), 1);
        assert_eq!(registry.committed_writers.len(), 1);

        let before = builds();
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        )
        .expect("T2 commits");
        assert_eq!(
            builds() - before,
            0,
            "bd-umf4y: the peer's commit reuses the summaries its view cached"
        );
    }

    /// The summaries a transaction keeps are those of its witnesses, whenever
    /// a peer's commit asked for them and whatever is recorded afterwards. An
    /// explicit read of a page (a scan) is news even where the page itself has
    /// been recorded: until then a cell read of the page stood for it.
    #[test]
    fn test_kept_summaries_are_those_of_the_witnesses() {
        let (root, leaf) = (test_page(2), test_page(7));
        let row = |tag| WitnessKey::Cell {
            btree_root: root,
            leaf_page: leaf,
            tag,
        };
        let mut scanner = ConcurrentHandle::new(test_snapshot(10), test_token(9301));
        scanner.record_read(leaf);
        scanner.record_read_witness(row(5));
        let other_row = summarize_witness_keys(&[row(6)]);
        assert!(!HandleView::new(&mut scanner).may_have_read(&other_row));
        scanner.record_read_witness(WitnessKey::Page(leaf));
        assert!(
            HandleView::new(&mut scanner).may_have_read(&other_row),
            "a scan of the leaf has read its other rows"
        );

        let mut state = 0x9e37_79b9_7f4a_7c15_u64;
        let mut below = |bound: u32| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            u32::try_from(state % u64::from(bound)).expect("below a u32 bound")
        };
        let mut covered_pages = 0;
        for case in 0..400 {
            let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9302));
            for step in 0..24 {
                let page = test_page(1 + below(4));
                let cell = WitnessKey::Cell {
                    btree_root: test_page(1 + below(2)),
                    leaf_page: page,
                    tag: u64::from(below(3)),
                };
                match below(9) {
                    0 | 1 => handle.record_read(page),
                    2 => handle.record_read_witness(WitnessKey::Page(page)),
                    3 | 4 => handle.record_read_witness(cell),
                    5 => handle.record_write_witness(WitnessKey::Page(page)),
                    6 => handle.record_write_witness(cell),
                    // Commit attempts, the last of which names no leaf.
                    7 => handle.name_changed_leaves(match below(3) {
                        0 => vec![known_leaf(
                            page,
                            test_page(1 + below(2)),
                            vec![u64::from(below(3))],
                        )],
                        1 => vec![leaf_to_compare(page, &[(1, 1), (2, 1)], &[(1, 1), (2, 2)])],
                        _ => Vec::new(),
                    }),
                    // A peer's commit asks for the summaries.
                    _ => drop(HandleView::new(&mut handle)),
                }
                let read_keys = handle.read_witness_keys();
                covered_pages += usize::from(
                    handle
                        .read_set()
                        .iter()
                        .any(|&page| !read_keys.contains(&WitnessKey::Page(page))),
                );
                // Look at what is kept: asking for it could build it anew.
                if let Some(kept) = &handle.witness_summaries_cache {
                    assert_eq!(
                        *kept.read,
                        summarize_witness_keys(&read_keys),
                        "case {case}, step {step}: the reads"
                    );
                    assert_eq!(
                        *kept.write,
                        summarize_witness_keys(&handle.write_witness_keys()),
                        "case {case}, step {step}: the writes"
                    );
                }
            }
        }
        assert!(covered_pages > 400, "{covered_pages}");
    }

    /// bd-emim5 (b) step 1 keeper: a private end-of-file page belongs to one
    /// transaction and to no conflict surface. It takes no page lock, is not a
    /// tracked write page or write witness, and a new or recycled handle
    /// carries none. Mutant "reset keeps the private pages": RED; the hazard is
    /// a reused handle writing a page, committed by then, with no page lock.
    #[test]
    fn test_private_eof_pages_stay_off_the_conflict_surface_and_end_with_the_transaction_bd_emim5()
    {
        let lock_table = InProcessPageLockTable::new();
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9201));
        assert!(!handle.is_private_eof_page(test_page(40)));
        handle.mark_private_eof_page(test_page(40));
        concurrent_write_page(&mut handle, &lock_table, test_page(5), test_data()).unwrap();
        assert!(handle.is_private_eof_page(test_page(40)));
        assert!(!handle.is_private_eof_page(test_page(5)));
        assert!(!handle.holds_page_lock(test_page(40)));
        assert!(!handle.tracks_write_conflict_page(test_page(40)));
        assert_eq!(handle.write_set_pages().into_vec(), vec![test_page(5)]);
        assert_eq!(handle.held_lock_pages(), vec![test_page(5)]);
        assert!(
            !handle
                .write_witness_keys()
                .contains(&WitnessKey::Page(test_page(40)))
        );
        // The page lock of a private page stays free for whoever commits it.
        let mut peer = ConcurrentHandle::new(test_snapshot(10), test_token(9202));
        concurrent_write_page(&mut peer, &lock_table, test_page(40), test_data()).unwrap();
        concurrent_abort(&mut peer, &lock_table);

        handle.reset_for_new_transaction(test_snapshot(20), test_token(9203));
        assert!(
            !handle.is_private_eof_page(test_page(40)),
            "bd-emim5 step 1: a recycled handle must not inherit the previous transaction's \
             private pages"
        );
        let fresh = ConcurrentHandle::new(test_snapshot(20), test_token(9204));
        assert!(!fresh.is_private_eof_page(test_page(40)));
    }

    /// bd-emim5 (b) step 2 keeper: a read of the transaction's own private
    /// end-of-file page is no SSI read (a peer's fresh page can carry the same
    /// number), at page or byte-range grain; every other read still is, and a
    /// cell witness (a b-tree key, not a page number) is kept. Mutant "record
    /// private reads": RED.
    #[test]
    fn test_reads_of_a_private_eof_page_are_not_ssi_reads_bd_emim5() {
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9211));
        handle.record_read(test_page(41));
        assert!(
            handle.read_set().contains(&test_page(41)),
            "vacuity: before it is private, a read of page 41 is recorded"
        );
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9212));
        handle.mark_private_eof_page(test_page(41));
        handle.record_read(test_page(41));
        handle.record_read_witness(WitnessKey::Page(test_page(41)));
        handle.record_read_witness(WitnessKey::ByteRange {
            page: test_page(41),
            start: 0,
            len: 8,
        });
        assert!(
            !handle.read_set().contains(&test_page(41)),
            "a read of the transaction's own private page is not an SSI read"
        );
        handle.record_read(test_page(6));
        assert!(handle.read_set().contains(&test_page(6)), "other reads are");
        let cell = WitnessKey::Cell {
            btree_root: test_page(3),
            leaf_page: test_page(41),
            tag: 7,
        };
        handle.record_read_witness(cell);
        assert!(
            handle.read_set().contains(&test_page(3)),
            "a cell witness names its b-tree's root and key, and is kept"
        );
        handle.record_read_witness(WitnessKey::Cell {
            btree_root: test_page(3),
            leaf_page: test_page(8),
            tag: 11,
        });
        let mut physical = handle.wal_read_pages().collect::<Vec<_>>();
        physical.sort_unstable();
        assert_eq!(physical, [test_page(3), test_page(6), test_page(8)]);
        assert!(!handle.read_set().contains(&test_page(8)));
    }

    /// bd-i0tn6: a classic write skew whose reads and writes happen after an
    /// unrelated commit already viewed both peers (filling their view-parts
    /// caches). As on the uncached path, the first committer is the pivot and
    /// aborts, and the other then commits. A cache that is not dropped on new
    /// witnesses or page writes lets T1 commit and aborts T2 instead.
    #[test]
    fn test_ssi_write_skew_after_peer_views_were_cached_still_aborts_the_pivot() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s3 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // An unrelated reader-writer commits first: its validation and
        // publication view T1 and T2 while both are still empty.
        {
            let mut h3 = registry.get_mut(s3).unwrap();
            h3.record_read(test_page(91));
            concurrent_write_page(&mut h3, &lock_table, test_page(90), test_data()).unwrap();
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s3,
            CommitSeq::new(11),
        )
        .expect("the unrelated writer commits");
        for session in [s1, s2] {
            assert!(
                registry.get(session).unwrap().view_parts_cache.is_some(),
                "the unrelated commit cached the peer's view parts"
            );
        }

        // T1 reads A (5) and writes B (10); T2 reads B and writes A.
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(5));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(10));
            concurrent_write_page(&mut h2, &lock_table, test_page(5), test_data()).unwrap();
        }

        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(12),
        );
        let (err, _) = result1.expect_err("T1 has both rw edges with active T2 and must abort");
        assert_eq!(err, MvccError::BusySnapshot);
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        )
        .expect("T2 commits once the pivot T1 has aborted");
    }

    /// Two overlapping transactions place an entry on leaf 41 of the b-tree
    /// rooted at 3, and the second merges with the first (bd-idxmg). The first
    /// has scanned the leaf, so a read of it by the second closes a cycle.
    /// `also` does something more in the second. Returns whether it commits.
    fn second_writer_of_a_leaf_commits(
        also: impl Fn(&mut ConcurrentHandle, &InProcessPageLockTable),
    ) -> bool {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();
        let first = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let second = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let (root, leaf) = (test_page(3), test_page(41));
        {
            let mut handle = registry.get_mut(first).unwrap();
            handle.record_read_witness(WitnessKey::Page(leaf));
            handle.record_covered_leaf_read(root, leaf);
            concurrent_write_page(&mut handle, &lock_table, leaf, test_data()).unwrap();
        }
        {
            // Read before the first commits, as its snapshot has the leaf.
            let mut handle = registry.get_mut(second).unwrap();
            handle.record_read(leaf);
            handle.record_covered_leaf_read(root, leaf);
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            first,
            CommitSeq::new(11),
        )
        .expect("the first writer commits");
        {
            let mut handle = registry.get_mut(second).unwrap();
            concurrent_write_page(&mut handle, &lock_table, leaf, test_data()).unwrap();
            also(&mut handle, &lock_table);
            handle.set_merged_base_seq(leaf, CommitSeq::new(11));
        }
        concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            second,
            CommitSeq::new(12),
        )
        .is_ok()
    }

    /// bd-idxmg: finding the place of an entry on a leaf is no read of the leaf
    /// for SSI once the entry is written there, and any other read of it is. If
    /// the covered reads counted, the plain case would be refused.
    #[test]
    fn test_a_covered_leaf_read_is_no_ssi_read_bd_idxmg() {
        let leaf = test_page(41);
        assert!(second_writer_of_a_leaf_commits(|_, _| {}));
        assert!(
            !second_writer_of_a_leaf_commits(|handle, _| {
                handle.record_read_witness(WitnessKey::Page(leaf));
            }),
            "a scan of the leaf the first transaction wrote is a read"
        );
        assert!(
            !second_writer_of_a_leaf_commits(|handle, _| {
                handle.record_read_witness(WitnessKey::Cell {
                    btree_root: test_page(3),
                    leaf_page: leaf,
                    tag: 7,
                });
            }),
            "a lookup on the leaf the first transaction wrote is a read"
        );
    }

    /// bd-idxmg: a rollback to a savepoint takes the entry back but not what the
    /// transaction learned by placing it, so the leaf then counts as read, even
    /// when the transaction writes it again.
    #[test]
    fn test_a_savepoint_rollback_uncovers_leaf_reads_bd_idxmg() {
        let leaf = test_page(41);
        assert!(!second_writer_of_a_leaf_commits(|handle, lock_table| {
            let savepoint = concurrent_savepoint(handle, "sp").unwrap();
            concurrent_rollback_to_savepoint(handle, lock_table, &savepoint).unwrap();
            concurrent_write_page(handle, lock_table, leaf, test_data()).unwrap();
        }));
    }

    /// bd-idxmg: a covered read of a leaf that is not in the write set at COMMIT
    /// has no first-committer-wins check to stand for it, so it counts as read.
    #[test]
    fn test_a_covered_leaf_read_without_its_write_counts_bd_idxmg() {
        use super::concurrent_commit_with_ssi;

        for covered in [true, false] {
            let lock_table = InProcessPageLockTable::new();
            let commit_index = CommitIndex::new();
            let mut registry = ConcurrentRegistry::new();
            let first = registry.begin_concurrent(test_snapshot(10)).unwrap();
            let second = registry.begin_concurrent(test_snapshot(10)).unwrap();
            {
                let mut handle = registry.get_mut(second).unwrap();
                if covered {
                    handle.record_covered_leaf_read(test_page(3), test_page(41));
                }
                concurrent_write_page(&mut handle, &lock_table, test_page(10), test_data())
                    .unwrap();
            }
            {
                let mut handle = registry.get_mut(first).unwrap();
                handle.record_read_witness(WitnessKey::Page(test_page(10)));
                concurrent_write_page(&mut handle, &lock_table, test_page(41), test_data())
                    .unwrap();
            }
            let commits = [(second, 11), (first, 12)].map(|(session, seq)| {
                concurrent_commit_with_ssi(
                    &mut registry,
                    &commit_index,
                    &lock_table,
                    session,
                    CommitSeq::new(seq),
                )
                .is_ok()
            });
            assert_eq!(
                commits.iter().all(|&committed| committed),
                !covered,
                "covered={covered}: {commits:?}"
            );
        }
    }

    /// bd-idxmg: the order of a leaf's entries is known only while one b-tree
    /// has been written through it, and not in the next transaction.
    #[test]
    fn test_covered_leaf_root_is_the_only_one_bd_idxmg() {
        let (root, leaf) = (test_page(3), test_page(41));
        let mut handle = ConcurrentHandle::new(test_snapshot(10), test_token(9213));
        assert_eq!(handle.covered_leaf_root(leaf), None);
        handle.record_covered_leaf_read(root, leaf);
        handle.record_covered_leaf_read(root, leaf);
        assert_eq!(handle.covered_leaf_root(leaf), Some(root));
        assert_eq!(handle.covered_leaf_root(test_page(42)), None);
        handle.record_covered_leaf_read(test_page(4), leaf);
        assert_eq!(handle.covered_leaf_root(leaf), None);
        handle.record_covered_leaf_read(root, leaf);
        assert_eq!(handle.covered_leaf_root(leaf), None);
        handle.reset_for_new_transaction(test_snapshot(20), test_token(9214));
        assert_eq!(handle.covered_leaf_root(leaf), None);
        handle.record_covered_leaf_read(root, leaf);
        assert_eq!(handle.covered_leaf_root(leaf), Some(root));
    }

    // Test 16: SSI - transaction marked for abort fails.
    #[test]
    fn test_ssi_marked_for_abort() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut h1 = registry.get_mut(s1).unwrap();
        concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();

        // Manually mark for abort.
        h1.marked_for_abort.set(true);

        // Commit should fail.
        let result = concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11));
        assert!(result.is_err());
        let (err, _) = result.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
    }

    // Test 17: SSI - only incoming edge allows commit.
    #[test]
    fn test_ssi_only_incoming_edge_commits() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut h1 = registry.get_mut(s1).unwrap();
        concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();

        // Set only incoming edge (no outgoing).
        h1.has_in_rw.set(true);
        h1.has_out_rw.set(false);

        // Commit should succeed (not a pivot).
        let result = concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11));
        assert!(result.is_ok(), "only incoming edge should allow commit");
    }

    // Test 18: SSI - only outgoing edge allows commit.
    #[test]
    fn test_ssi_only_outgoing_edge_commits() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut h1 = registry.get_mut(s1).unwrap();
        concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();

        // Set only outgoing edge (no incoming).
        h1.has_in_rw.set(false);
        h1.has_out_rw.set(true);

        // Commit should succeed (not a pivot).
        let result = concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11));
        assert!(result.is_ok(), "only outgoing edge should allow commit");
    }

    // Test 19: SSI - both edges trigger abort.
    #[test]
    fn test_ssi_both_edges_aborts() {
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut h1 = registry.get_mut(s1).unwrap();
        concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();

        // Set both edges → dangerous structure.
        h1.has_in_rw.set(true);
        h1.has_out_rw.set(true);

        // Commit should fail (pivot).
        let result = concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11));
        assert!(result.is_err());
        let (err, _) = result.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
    }

    // Test 20: SSI - witness keys generated correctly.
    #[test]
    fn test_ssi_witness_keys() {
        let mut registry = ConcurrentRegistry::new();
        let lock_table = InProcessPageLockTable::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let mut h1 = registry.get_mut(s1).unwrap();
        h1.record_read(test_page(5));
        h1.record_read(test_page(10));
        concurrent_write_page(&mut h1, &lock_table, test_page(15), test_data()).unwrap();
        concurrent_write_page(&mut h1, &lock_table, test_page(20), test_data()).unwrap();

        let read_keys = h1.read_witness_keys();
        let write_keys = h1.write_witness_keys();

        assert_eq!(read_keys.len(), 2);
        assert_eq!(write_keys.len(), 2);
    }

    // -----------------------------------------------------------------------
    // bd-mblr.6.7: Critical-path no-mock unit assertions
    //
    // The tests below exercise critical SSI invariants using ONLY real
    // components (ConcurrentHandle, ConcurrentRegistry, InProcessPageLockTable,
    // CommitIndex) — no MockActiveTxn, no manual flag setting.
    // -----------------------------------------------------------------------

    // Test 21 (bd-mblr.6.7): Three-transaction SSI marked-for-abort
    // propagation via real edge detection through concurrent_commit_with_ssi.
    //
    // Scenario:
    //   T1: reads D, writes C      (T1 will commit second)
    //   T2: reads C, writes D      (T2 will get marked_for_abort)
    //   T3: reads A, writes B      (T3 commits first, no overlap)
    //
    // When T3 commits first (disjoint pages → clean):
    //   - No edges, T3 commits cleanly.
    //
    // When T1 commits second:
    //   - Scans T2: T2 reads C, T1 writes C → incoming edge for T1.
    //     T2.has_out_rw = true.
    //   - Scans T2: T2 writes D, T1 reads D → outgoing edge for T1.
    //     T2.has_in_rw = true.
    //   - T1 has both in+out → T1 is pivot → T1 aborts.
    //   - T2 has both flags set, but was NOT marked_for_abort because
    //     has_in_rw was set in the outgoing-check AFTER the incoming-check
    //     tested it (false at that point).
    //
    // After T1 aborts, T2 can now commit because the pivot (T1) is gone.
    //
    // This test exercises the full real-component SSI path without any
    // mock objects or manual flag manipulation.
    #[test]
    fn test_ssi_three_txn_pivot_abort_real_components() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // T1: reads pages {10, 20}, writes page 30.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        // T2: reads page 50, writes page 10.
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        // T3: reads page 30, writes page 40.
        let s3 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // T1 operations.
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(10));
            h1.record_read(test_page(20));
            concurrent_write_page(&mut h1, &lock_table, test_page(30), test_data()).unwrap();
        }
        // T2 operations.
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(50));
            concurrent_write_page(&mut h2, &lock_table, test_page(10), test_data()).unwrap();
        }
        // T3 operations.
        {
            let mut h3 = registry.get_mut(s3).unwrap();
            h3.record_read(test_page(30));
            concurrent_write_page(&mut h3, &lock_table, test_page(40), test_data()).unwrap();
        }

        // Step 1: T3 commits. T1 writes page 30, T3 reads page 30
        // (outgoing check: T1 wrote what T3 read). T1.has_in_rw = true.
        let result3 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s3,
            CommitSeq::new(11),
        );
        assert!(result3.is_ok(), "T3 commits (only outgoing edge)");

        // Verify T1's has_in_rw was set by T3's outgoing edge detection.
        {
            let h1 = registry.get(s1).unwrap();
            assert!(
                h1.has_in_rw(),
                "T1 must have has_in_rw: T1 writes 30, T3 reads 30"
            );
            assert!(!h1.has_out_rw(), "T1 must NOT have has_out_rw yet");
            assert!(
                !h1.is_marked_for_abort(),
                "T1 must NOT be marked_for_abort yet"
            );
        }

        // Step 2: T2 commits. T2 writes page 10, T1 reads page 10
        // (incoming check: T1 read what T2 writes). T1.has_out_rw = true.
        // T1 keeps running because the DRO hot-path decision stays below the
        // abort threshold at this contention level.
        let result2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        );
        assert!(
            result2.is_ok(),
            "T2 commits (only incoming edge, not pivot)"
        );

        // Verify T1 is still live even though it now carries both SSI flags.
        {
            let h1 = registry.get(s1).unwrap();
            assert!(h1.has_in_rw(), "T1 still has has_in_rw (from T3's commit)");
            assert!(
                h1.has_out_rw(),
                "T1 now has has_out_rw (T2's incoming edge scan set it)"
            );
            assert!(
                !h1.is_marked_for_abort(),
                "low-contention DRO should defer the active-pivot abort mark"
            );
        }

        // Step 3: T1 tries to commit → fails with BusySnapshot
        // (actual pivot detected during T1's own commit-time scan).
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(13),
        );
        assert!(
            result1.is_err(),
            "T1 must still abort when its own commit observes the full pivot"
        );
        let (err, _) = result1.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
    }

    // Test 22 (bd-mblr.6.7): SSI edge propagation through real edge detection
    // with the DRO gate left open under low contention.
    //
    // The marked_for_abort path fires when the INCOMING edge check finds
    // that the other handle already has has_in_rw set. The incoming check
    // runs before the outgoing check, so has_in_rw must be set by a PRIOR
    // commit's scan.
    //
    // T1: reads pages {10, 20}, writes page 30
    // T2: reads page 50, writes page 10
    // T3: reads page 30, writes page 40
    //
    // Step 1: T3 commits. Scans T1:
    //   Outgoing check: T1 writes 30, T3 reads 30. Match!
    //   T1.has_in_rw = true. T3 commits (only outgoing, safe).
    //
    // Step 2: T2 commits. Scans T1:
    //   Incoming check: T2 writes 10, T1 reads {10,20}. Match on 10!
    //   T1.has_out_rw = true. T1 has both flags now, but the default
    //   low-contention DRO matrix keeps the active pivot running.
    //   T2 has only incoming edge => T2 commits.
    //
    // Step 3: T1 tries to commit → still fails with BusySnapshot
    // (actual pivot detected during T1's own commit-time scan).
    #[test]
    fn test_ssi_low_contention_dro_defers_marked_for_abort() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // T1: reads pages 10+20, writes page 30.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        // T2: reads page 50, writes page 10.
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        // T3: reads page 30, writes page 40.
        let s3 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // T1 operations.
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(10));
            h1.record_read(test_page(20));
            concurrent_write_page(&mut h1, &lock_table, test_page(30), test_data()).unwrap();
        }
        // T2 operations.
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(50));
            concurrent_write_page(&mut h2, &lock_table, test_page(10), test_data()).unwrap();
        }
        // T3 operations.
        {
            let mut h3 = registry.get_mut(s3).unwrap();
            h3.record_read(test_page(30));
            concurrent_write_page(&mut h3, &lock_table, test_page(40), test_data()).unwrap();
        }

        // Step 1: T3 commits. T1 writes page 30, T3 reads page 30
        // (outgoing check: T1 wrote what T3 read). T1.has_in_rw = true.
        let result3 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s3,
            CommitSeq::new(11),
        );
        assert!(result3.is_ok(), "T3 commits (only outgoing edge)");

        // Verify T1's has_in_rw was set by T3's outgoing edge detection.
        {
            let h1 = registry.get(s1).unwrap();
            assert!(
                h1.has_in_rw(),
                "T1 must have has_in_rw: T1 writes 30, T3 reads 30"
            );
            assert!(!h1.has_out_rw(), "T1 must NOT have has_out_rw yet");
            assert!(
                !h1.is_marked_for_abort(),
                "T1 must NOT be marked_for_abort yet"
            );
        }

        // Step 2: T2 commits. T2 writes page 10, T1 reads page 10
        // (incoming check: T1 read what T2 writes). T1.has_out_rw = true.
        // T1 keeps running because the DRO hot-path decision stays below the
        // abort threshold at this contention level.
        let result2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        );
        assert!(
            result2.is_ok(),
            "T2 commits (only incoming edge, not pivot)"
        );

        // Verify T1 is still live even though it now carries both SSI flags.
        {
            let h1 = registry.get(s1).unwrap();
            assert!(h1.has_in_rw(), "T1 still has has_in_rw (from T3's commit)");
            assert!(
                h1.has_out_rw(),
                "T1 now has has_out_rw (T2's incoming edge scan set it)"
            );
            assert!(
                !h1.is_marked_for_abort(),
                "low-contention DRO should defer the active-pivot abort mark"
            );
        }

        // Step 3: T1 tries to commit → still fails with BusySnapshot
        // (actual pivot detected during T1's own commit-time scan).
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(13),
        );
        assert!(
            result1.is_err(),
            "T1 must still abort when its own commit observes the full pivot"
        );
        let (err, _) = result1.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
    }

    // Test 23 (bd-mblr.6.7): SSI edge propagation — verify that a
    // commit's edge scan correctly sets other transactions' SSI flags
    // without any manual flag manipulation.
    #[test]
    fn test_ssi_edge_propagation_sets_flags_automatically() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // T1: reads page 100, writes page 200.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        // T2: reads page 200, writes page 300.
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(100));
            concurrent_write_page(&mut h1, &lock_table, test_page(200), test_data()).unwrap();
        }
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(200));
            concurrent_write_page(&mut h2, &lock_table, test_page(300), test_data()).unwrap();
        }

        // Before any commit: both T1 and T2 have no SSI flags.
        {
            let h1 = registry.get(s1).unwrap();
            let h2 = registry.get(s2).unwrap();
            assert!(!h1.has_in_rw());
            assert!(!h1.has_out_rw());
            assert!(!h2.has_in_rw());
            assert!(!h2.has_out_rw());
        }

        // T1 commits: T2 reads page 200, T1 writes page 200 →
        // incoming edge from T2→T1. T2.has_out_rw = true.
        // No outgoing edge (T1 reads 100, T2 writes 300 → no overlap).
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        );
        assert!(result1.is_ok(), "T1 commits (only incoming edge)");

        // Verify T2's flags were set by the edge scan.
        {
            let h2 = registry.get(s2).unwrap();
            assert!(
                h2.has_out_rw(),
                "T2.has_out_rw must be set: T2 read page 200 that T1 wrote"
            );
            assert!(
                !h2.has_in_rw(),
                "T2.has_in_rw must NOT be set: no outgoing edge from T1 to T2"
            );
        }

        // T2 can commit (only has outgoing edge, not pivot).
        let result2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(12),
        );
        assert!(
            result2.is_ok(),
            "T2 commits (only outgoing edge, not pivot)"
        );
    }

    // Test 24 (bd-2kkn4.5): FCW conflict detection with real CommitIndex
    // — verifies first-committer-wins uses real commit_index state.
    //
    // T1 and T2 both start with snapshot at seq 10.
    // T1 writes page 42, commits at seq 11 → commit_index[page42] = 11.
    // After T1 commits, the page lock is released.
    // T2 then writes page 42 (lock now available), and tries to commit.
    // FCW detects: commit_index[page42] = 11 > snapshot high = 10 → conflict.
    #[test]
    fn test_fcw_real_commit_index_conflict() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        // T1 writes page 42 and commits first.
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            concurrent_write_page(&mut h1, &lock_table, test_page(42), test_data()).unwrap();
        }
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        );
        assert!(result1.is_ok(), "T1 first-committer wins");

        // After T1 committed, the page lock on page 42 is released.
        // T2 now writes the same page.
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            concurrent_write_page(&mut h2, &lock_table, test_page(42), test_data()).unwrap();
        }

        // T2 commits second — FCW detects page 42 was modified after
        // T2's snapshot (commit_seq 11 > snapshot high 10).
        let result2 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s2,
            CommitSeq::new(11),
        );
        assert!(result2.is_err(), "T2 must fail: FCW conflict on page 42");
        let (err, fcw) = result2.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
        assert!(
            matches!(fcw, FcwResult::Conflict { .. }),
            "FCW must report conflict"
        );
    }

    // Test 25 (bd-2kkn4.5): Deterministic FCW tiebreaker policy.
    //
    // Simultaneous commit window (same commit_seq) is resolved deterministically
    // by ordering commit attempts on txn_id. Lower txn_id commits first and
    // therefore wins; higher txn_id sees BusySnapshot.
    #[test]
    fn test_fcw_deterministic_tiebreak_lower_txn_id_wins() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();

        let token1 = registry.get(s1).unwrap().txn_token();
        let token2 = registry.get(s2).unwrap().txn_token();
        let (winner_session, loser_session, winner_token) = if token1.id <= token2.id {
            (s1, s2, token1)
        } else {
            (s2, s1, token2)
        };

        {
            let mut winner_handle = registry.get_mut(winner_session).unwrap();
            concurrent_write_page(&mut winner_handle, &lock_table, test_page(77), test_data())
                .unwrap();
        }

        // Same commit sequence for both contenders (simultaneous window).
        let winner = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            winner_session,
            CommitSeq::new(11),
        );
        assert!(
            winner.is_ok(),
            "lower txn_id should deterministically win tie window"
        );

        {
            let mut loser_handle = registry.get_mut(loser_session).unwrap();
            concurrent_write_page(&mut loser_handle, &lock_table, test_page(77), test_data())
                .unwrap();
        }

        let loser = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            loser_session,
            CommitSeq::new(11),
        );
        assert!(
            loser.is_err(),
            "higher txn_id should lose deterministic tie"
        );
        let (err, fcw) = loser.unwrap_err();
        assert_eq!(err, MvccError::BusySnapshot);
        assert!(matches!(fcw, FcwResult::Conflict { .. }));

        let committed = registry
            .committed_writers
            .iter()
            .find(|entry| same_txn_identity(entry.token, winner_token))
            .map(|entry| entry.token)
            .expect("winning writer should be recorded");
        assert_eq!(committed, winner_token);
    }

    // Test 26: committed writer pivot forces abort in prepare path.
    //
    // Scenario:
    // - T1 reads B, writes A.
    // - T2 reads C, writes B (active while T1 commits), so T1 has outgoing rw.
    // - T3 reads A, writes D from an old snapshot.
    //
    // T1 commits and should carry had_out_rw=true in committed writer history.
    // T3 then discovers outgoing edge T3 -> T1. Because T1 was already a
    // committed writer pivot source, T3 must abort.
    #[test]
    fn test_prepare_aborts_on_committed_writer_pivot() {
        use super::concurrent_commit_with_ssi;

        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let s3 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        let t1_token = registry.get(s1).unwrap().txn_token();

        // T1: reads B (20), writes A (10)
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            h1.record_read(test_page(20));
            concurrent_write_page(&mut h1, &lock_table, test_page(10), test_data()).unwrap();
        }

        // T2: reads C (30), writes B (20)
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            h2.record_read(test_page(30));
            concurrent_write_page(&mut h2, &lock_table, test_page(20), test_data()).unwrap();
        }

        // T1 commits and should carry had_out_rw=true due to T2 writing B.
        let result1 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s1,
            CommitSeq::new(11),
        );
        assert!(
            result1.is_ok(),
            "T1 should commit with only outgoing rw edge"
        );
        let t1_writer = registry
            .committed_writers
            .iter()
            .find(|entry| same_txn_identity(entry.token, t1_token))
            .expect("T1 writer history should be present");
        assert!(
            t1_writer.had_out_rw,
            "T1 should be recorded with had_out_rw"
        );

        // T3 now performs its workload using the earlier snapshot.
        {
            let mut h3 = registry.get_mut(s3).unwrap();
            h3.record_read(test_page(10));
            concurrent_write_page(&mut h3, &lock_table, test_page(40), test_data()).unwrap();
        }

        // T3 must abort due to outgoing edge to committed writer pivot T1.
        let result3 = concurrent_commit_with_ssi(
            &mut registry,
            &commit_index,
            &lock_table,
            s3,
            CommitSeq::new(12),
        );
        assert!(
            result3.is_err(),
            "T3 must abort when it depends on committed writer pivot T1"
        );
        let (err3, _) = result3.unwrap_err();
        assert_eq!(err3, MvccError::BusySnapshot);
    }

    // -----------------------------------------------------------------------
    // E3 (bd-wwqen Track E): Metadata-exempt pages skip conflict detection.
    // -----------------------------------------------------------------------

    #[test]
    fn test_metadata_exempt_skips_conflict_detection() {
        // Two sessions both write to page 1 (metadata) and different data pages.
        // Without metadata exemption, s2 would conflict on page 1.
        // With exemption, only the data pages are conflict-checked.
        let lock_table = InProcessPageLockTable::new();
        let commit_index = CommitIndex::new();
        let mut registry = ConcurrentRegistry::new();

        // s1 writes page 1 (metadata, exempt) and page 5 (data).
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            concurrent_write_metadata_page(&mut h1, &lock_table, test_page(1), test_data())
                .unwrap();
            concurrent_write_page(&mut h1, &lock_table, test_page(5), test_data()).unwrap();
            assert!(concurrent_is_metadata_exempt(&h1, test_page(1)));
            assert!(!concurrent_is_metadata_exempt(&h1, test_page(5)));
        }

        // s1 commits.
        {
            let mut h1 = registry.get_mut(s1).expect("handle s1");
            concurrent_commit(&mut h1, &commit_index, &lock_table, CommitSeq::new(11))
                .expect("s1 commits");
        }

        // s2 also writes page 1 (metadata, exempt) and page 10 (different data page).
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h2 = registry.get_mut(s2).unwrap();
            concurrent_write_metadata_page(&mut h2, &lock_table, test_page(1), test_data())
                .unwrap();
            concurrent_write_page(&mut h2, &lock_table, test_page(10), test_data()).unwrap();
        }

        // s2 should NOT conflict on page 1 (exempt), only page 10 is checked.
        // Since page 10 wasn't written by s1, s2 should commit successfully.
        {
            let mut h2 = registry.get_mut(s2).expect("handle s2");
            let result = concurrent_commit(&mut h2, &commit_index, &lock_table, CommitSeq::new(12));
            assert!(
                result.is_ok(),
                "s2 should commit: page 1 is metadata-exempt"
            );
        }
    }

    #[test]
    fn test_metadata_exempt_manual_marking() {
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();

        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut h1 = registry.get_mut(s1).unwrap();
            // Write normally first.
            concurrent_write_page(&mut h1, &lock_table, test_page(1), test_data()).unwrap();
            assert!(!concurrent_is_metadata_exempt(&h1, test_page(1)));

            // Mark as metadata-exempt.
            concurrent_mark_metadata_exempt(&mut h1, test_page(1));
            assert!(concurrent_is_metadata_exempt(&h1, test_page(1)));

            // Verify it no longer tracks write conflict.
            assert!(
                !h1.tracks_write_conflict_page(test_page(1)),
                "metadata-exempt pages should not track write conflicts"
            );
        }
    }

    /// Microbench for one validation's active-peer candidate lookup: the
    /// per-commit `ActiveEdgeDiscoveryIndex` (build plus one incoming and one
    /// outgoing query, the pre-bd-i0tn6-lever-4 path) against the two scans
    /// that replaced it. Constructs N handle views with M disjoint read/write
    /// pages each and a committer disjoint from all of them (the
    /// separate-tables shape). Reports ns per lookup for each. Not a
    /// correctness test; ignored by default.
    ///
    /// Run with:
    /// `cargo test -p fsqlite-mvcc --lib --profile release-perf -- \
    ///    bench_active_candidate_scan_against_the_index --ignored --nocapture`
    #[test]
    #[ignore = "microbench — run manually"]
    fn bench_active_candidate_scan_against_the_index() {
        use std::cell::Cell;
        use std::time::Instant;

        use super::{
            ActiveEdgeDiscoveryIndex, HandleView, HandleViewFlags, HandleViewParts,
            active_incoming_candidates, active_outgoing_candidates, summarize_witness_keys,
        };

        fn make_view(token_id: u64, page_base: u32, pages_per_view: u32) -> HandleView {
            let mut read_pages: Vec<PageNumber> = (0..pages_per_view)
                .map(|i| test_page(page_base + i))
                .collect();
            read_pages.sort_unstable();
            let mut write_pages: Vec<PageNumber> = (0..pages_per_view)
                .map(|i| test_page(page_base + pages_per_view + i))
                .collect();
            write_pages.sort_unstable();
            HandleView {
                token: test_token(token_id),
                begin_seq: CommitSeq::new(1),
                flags: HandleViewFlags(HandleViewFlags::ACTIVE),
                parts: std::sync::Arc::new(HandleViewParts {
                    read_pages: read_pages.clone(),
                    read_page_witness_pages: read_pages,
                    read_exact_cells: Vec::new(),
                    reads_key_range: false,
                    write_pages: write_pages.clone(),
                    write_page_witness_pages: write_pages.clone(),
                    write_exact_cells: Vec::new(),
                    write_changed_pages: write_pages,
                }),
                has_in_rw: Cell::new(false),
                has_out_rw: Cell::new(false),
            }
        }

        // MT 16t with ~10 pages-per-txn is the profile scenario the hasher
        // swap targets.
        const VIEWS: usize = 16;
        const PAGES_PER_VIEW: u32 = 10;
        const BUILDS_PER_TRIAL: u32 = 20_000;
        const TRIALS: usize = 7;

        let views: Vec<HandleView> = (0..VIEWS)
            .map(|i| {
                make_view(
                    (i as u64) + 1,
                    (i as u32) * PAGES_PER_VIEW * 2 + 1,
                    PAGES_PER_VIEW,
                )
            })
            .collect();
        // The committer touches pages above every view's range.
        let committer = test_token(999);
        let committer_begin = CommitSeq::new(1);
        let committer_end = CommitSeq::new(2);
        let first_free_page = (VIEWS as u32) * PAGES_PER_VIEW * 2 + 1;
        let committer_keys = |offset: u32| -> Vec<WitnessKey> {
            (0..PAGES_PER_VIEW)
                .map(|i| WitnessKey::Page(test_page(first_free_page + offset + i)))
                .collect()
        };
        let read_summary = summarize_witness_keys(&committer_keys(0));
        let write_summary = summarize_witness_keys(&committer_keys(PAGES_PER_VIEW));

        let index_lookup = || {
            let index = ActiveEdgeDiscoveryIndex::build(&views);
            let incoming = index.incoming_candidate_refs(
                &views,
                committer,
                committer_begin,
                committer_end,
                &write_summary,
            );
            let outgoing = index.outgoing_candidate_refs(
                &views,
                committer,
                committer_begin,
                committer_end,
                &read_summary,
            );
            std::hint::black_box((incoming.len(), outgoing.len()));
        };
        let scan_lookup = || {
            let incoming =
                active_incoming_candidates(&views, committer, committer_end, &write_summary);
            let outgoing =
                active_outgoing_candidates(&views, committer, committer_end, &read_summary);
            std::hint::black_box((incoming.len(), outgoing.len()));
        };

        for (label, lookup) in [
            ("index", &index_lookup as &dyn Fn()),
            ("scan", &scan_lookup as &dyn Fn()),
        ] {
            // Warm-up.
            for _ in 0..BUILDS_PER_TRIAL {
                lookup();
            }
            let mut samples = Vec::with_capacity(TRIALS);
            for _ in 0..TRIALS {
                let start = Instant::now();
                for _ in 0..BUILDS_PER_TRIAL {
                    lookup();
                }
                let elapsed = start.elapsed();
                let ns_per_lookup = elapsed.as_nanos() as f64 / f64::from(BUILDS_PER_TRIAL);
                eprintln!("  {label} trial: {ns_per_lookup:.0} ns/lookup ({elapsed:?} total)");
                samples.push(ns_per_lookup);
            }
            samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let median = samples[TRIALS / 2];
            let mean = samples.iter().sum::<f64>() / samples.len() as f64;
            eprintln!(
                "bench_active_candidate_scan_against_the_index {label}: median={median:.0} \
                 ns/lookup, mean={mean:.0} ns/lookup (n={TRIALS}, views={VIEWS}, \
                 pages_per_view={PAGES_PER_VIEW})"
            );
        }
    }

    /// Microbench comparing the VDBE read hot-path's current double
    /// `page_states` HashMap lookup (`concurrent_page_is_freed` +
    /// `concurrent_read_page`) to the compound `concurrent_page_read_state`
    /// that does a single lookup.
    ///
    /// Not a correctness test; ignored by default. Run with:
    /// `cargo test -p fsqlite-mvcc --lib --profile release-perf -- \
    ///    bench_read_path_page_state_lookup --ignored --nocapture`
    #[test]
    #[ignore = "microbench — run manually"]
    fn bench_read_path_page_state_lookup() {
        use std::time::Instant;

        use super::{concurrent_page_is_freed, concurrent_page_read_state, concurrent_read_page};

        const STAGED_PAGES: u32 = 64;
        const READS_PER_TRIAL: u32 = 200_000;
        const TRIALS: usize = 7;

        // Populate the handle with STAGED_PAGES staged writes so
        // `page_states` is hot and realistic (mix of hits + misses when the
        // read probes pages outside the staged set).
        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            for i in 1..=STAGED_PAGES {
                concurrent_write_page(&mut handle, &lock_table, test_page(i), test_data()).unwrap();
            }
        }

        fn run_trial<F: Fn(PageNumber) -> (bool, bool)>(reads: u32, probe: F) -> f64 {
            let start = Instant::now();
            for i in 0..reads {
                // Alternate hits (pages 1..=STAGED_PAGES) and misses
                // (pages STAGED_PAGES+1..2*STAGED_PAGES) to exercise both
                // the Some/None branches of `page_states.get`.
                let page = test_page((i % (STAGED_PAGES * 2)) + 1);
                std::hint::black_box(probe(page));
            }
            start.elapsed().as_nanos() as f64 / f64::from(reads)
        }

        let handle = registry.get(session_id).unwrap();

        // Baseline: the current engine.rs pattern — two independent
        // `page_states` probes per read.
        let baseline = |page: PageNumber| -> (bool, bool) {
            let is_freed = concurrent_page_is_freed(&handle, page);
            let hit = concurrent_read_page(&handle, page).is_some();
            (is_freed, hit)
        };
        // Optimised: single compound probe returning both flags.
        let optimised = |page: PageNumber| -> (bool, bool) {
            let (is_freed, staged) = concurrent_page_read_state(&handle, page);
            (is_freed, staged.is_some())
        };

        // Warm-up.
        run_trial(READS_PER_TRIAL, baseline);
        run_trial(READS_PER_TRIAL, optimised);

        let mut baseline_samples = Vec::with_capacity(TRIALS);
        let mut optimised_samples = Vec::with_capacity(TRIALS);
        for _ in 0..TRIALS {
            let b = run_trial(READS_PER_TRIAL, baseline);
            let o = run_trial(READS_PER_TRIAL, optimised);
            eprintln!("  baseline: {b:.1} ns/probe   optimised: {o:.1} ns/probe");
            baseline_samples.push(b);
            optimised_samples.push(o);
        }
        baseline_samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        optimised_samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let b_med = baseline_samples[TRIALS / 2];
        let o_med = optimised_samples[TRIALS / 2];
        let delta_pct = (o_med - b_med) / b_med * 100.0;
        eprintln!(
            "bench_read_path_page_state_lookup: baseline median={b_med:.1} ns/probe; \
             optimised median={o_med:.1} ns/probe; delta={delta_pct:+.1}% \
             (n={TRIALS} trials, {READS_PER_TRIAL} reads/trial, staged={STAGED_PAGES})"
        );
    }

    /// Microbench for the incoming-candidate scan over write-only views (no
    /// peer has read anything) and a committer's write summary that covers N
    /// pages. The scan rejects each view on `has_read_witnesses()` before any
    /// page probe; this is the shape the index's `all_readers.is_empty()`
    /// short-circuit was added for before bd-i0tn6 lever 4 replaced the
    /// index.
    #[test]
    #[ignore = "microbench — run manually"]
    fn bench_incoming_candidate_refs_empty_readers() {
        use std::cell::Cell;
        use std::time::Instant;

        use super::{
            HandleView, HandleViewFlags, HandleViewParts, active_incoming_candidates,
            summarize_witness_keys,
        };

        fn make_writer_view(token_id: u64, pages: &[u32]) -> HandleView {
            let mut write_pages: Vec<PageNumber> = pages.iter().copied().map(test_page).collect();
            write_pages.sort_unstable();
            HandleView {
                token: test_token(token_id),
                begin_seq: CommitSeq::new(1),
                flags: HandleViewFlags(HandleViewFlags::ACTIVE),
                // Read side intentionally empty — all_readers stays empty
                // so the short-circuit fires.
                parts: std::sync::Arc::new(HandleViewParts {
                    read_pages: Vec::new(),
                    read_page_witness_pages: Vec::new(),
                    read_exact_cells: Vec::new(),
                    reads_key_range: false,
                    write_pages: write_pages.clone(),
                    write_page_witness_pages: write_pages.clone(),
                    write_exact_cells: Vec::new(),
                    write_changed_pages: write_pages,
                }),
                has_in_rw: Cell::new(false),
                has_out_rw: Cell::new(false),
            }
        }

        // MT 16t shape again: 16 writer-only views, 10 pages each. A
        // committing txn writes 10 pages and asks for incoming edges.
        const VIEWS: usize = 16;
        const PAGES_PER_VIEW: u32 = 10;
        const CALLS_PER_TRIAL: u32 = 500_000;
        const TRIALS: usize = 7;

        let views: Vec<HandleView> = (0..VIEWS)
            .map(|i| {
                let base = (i as u32) * PAGES_PER_VIEW + 1;
                let pages: Vec<u32> = (base..base + PAGES_PER_VIEW).collect();
                make_writer_view((i as u64) + 1, &pages)
            })
            .collect();

        let committer_token = test_token(999);
        let committer_end = CommitSeq::new(2);
        let committer_write_keys: Vec<WitnessKey> = (1..=PAGES_PER_VIEW)
            .map(|i| WitnessKey::Page(test_page(i)))
            .collect();
        let write_summary = summarize_witness_keys(&committer_write_keys);

        // Warm-up.
        for _ in 0..CALLS_PER_TRIAL {
            std::hint::black_box(active_incoming_candidates(
                &views,
                committer_token,
                committer_end,
                &write_summary,
            ));
        }

        let mut samples = Vec::with_capacity(TRIALS);
        for _ in 0..TRIALS {
            let start = Instant::now();
            for _ in 0..CALLS_PER_TRIAL {
                std::hint::black_box(active_incoming_candidates(
                    &views,
                    committer_token,
                    committer_end,
                    &write_summary,
                ));
            }
            let elapsed = start.elapsed();
            let ns_per_call = elapsed.as_nanos() as f64 / f64::from(CALLS_PER_TRIAL);
            eprintln!("  trial: {ns_per_call:.1} ns/call ({elapsed:?} total)");
            samples.push(ns_per_call);
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = samples[TRIALS / 2];
        let mean = samples.iter().sum::<f64>() / samples.len() as f64;
        eprintln!(
            "bench_incoming_candidate_refs_empty_readers: median={median:.1} ns/call, \
             mean={mean:.1} ns/call (n={TRIALS}, views={VIEWS}, write_pages={PAGES_PER_VIEW})"
        );
    }

    /// Microbench for the view-parts build (`HandleViewParts::build`, which
    /// `HandleView::new` paid on every call until bd-i0tn6 cached it per
    /// handle) on the typical MT writer shape:
    /// 10 read-witness pages + 10 staged write pages (which feed both the
    /// `tracked_write_conflict_pages_iter` chain and the write-witness
    /// summary). Six set-shaped fields are built per call; switching the
    /// representation from `HashSet<PageNumber>` (default `RandomState`)
    /// to sorted `Vec<PageNumber>` with `binary_search`-backed
    /// `check_*_overlap` removes per-insert SipHash13 cost and lets the
    /// summary's already-sorted Vecs move in directly.
    ///
    /// Run with:
    /// `cargo test -p fsqlite-mvcc --lib --profile release-perf -- \
    ///    bench_handle_view_new_typical --ignored --nocapture`
    #[test]
    #[ignore = "microbench — run manually"]
    fn bench_handle_view_new_typical() {
        use std::time::Instant;

        use super::HandleViewParts;

        const READ_PAGES: u32 = 10;
        const WRITE_PAGES: u32 = 10;
        const BUILDS_PER_TRIAL: u32 = 200_000;
        const TRIALS: usize = 7;

        let lock_table = InProcessPageLockTable::new();
        let mut registry = ConcurrentRegistry::new();
        let session_id = registry.begin_concurrent(test_snapshot(10)).unwrap();
        {
            let mut handle = registry.get_mut(session_id).unwrap();
            for i in 1..=READ_PAGES {
                handle.record_read_witness(WitnessKey::Page(test_page(i)));
            }
            for i in 1..=WRITE_PAGES {
                concurrent_write_page(
                    &mut handle,
                    &lock_table,
                    test_page(READ_PAGES + i),
                    test_data(),
                )
                .unwrap();
            }
        }

        let handle = registry.get(session_id).unwrap();
        // The summaries are built with the parts, as on a cold cache.
        let build = || HandleViewParts::build(&handle, &WitnessSummaries::build(&handle));

        // Warm-up.
        for _ in 0..BUILDS_PER_TRIAL {
            std::hint::black_box(build());
        }

        let mut samples = Vec::with_capacity(TRIALS);
        for _ in 0..TRIALS {
            let start = Instant::now();
            for _ in 0..BUILDS_PER_TRIAL {
                std::hint::black_box(build());
            }
            let elapsed = start.elapsed();
            let ns_per_build = elapsed.as_nanos() as f64 / f64::from(BUILDS_PER_TRIAL);
            eprintln!("  trial: {ns_per_build:.1} ns/build ({elapsed:?} total)");
            samples.push(ns_per_build);
        }
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let median = samples[TRIALS / 2];
        let mean = samples.iter().sum::<f64>() / samples.len() as f64;
        eprintln!(
            "bench_handle_view_new_typical: median={median:.1} ns/build, \
             mean={mean:.1} ns/build (n={TRIALS}, read={READ_PAGES}, write={WRITE_PAGES})"
        );
    }

    #[test]
    fn bd_ih8ak_l5v12_single_gc_horizon_fast_path_matches_btreemap_across_transitions() {
        let mut registry = ConcurrentRegistry::new();
        assert_eq!(registry.gc_horizon(), None);
        assert!(registry.gc_horizon_counts.is_empty());
        assert_eq!(registry.single_gc_horizon, None);

        // Single session uses inline slot, never touching BTreeMap.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));
        assert!(registry.gc_horizon_counts.is_empty());
        assert_eq!(registry.single_gc_horizon, Some((CommitSeq::new(10), 1)));

        // Second session with identical snapshot stays inline with refcount 2.
        let s2 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));
        assert!(registry.gc_horizon_counts.is_empty());
        assert_eq!(registry.single_gc_horizon, Some((CommitSeq::new(10), 2)));

        // Distinct snapshot spills cleanly into BTreeMap and clears inline slot.
        let s3 = registry.begin_concurrent(test_snapshot(5)).unwrap();
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(5)));
        assert_eq!(registry.single_gc_horizon, None);
        assert_eq!(registry.gc_horizon_counts.len(), 2);

        // Removing minimum advances horizon to 10; removing one of the two 10s keeps 10.
        assert!(registry.remove_and_recycle(s3));
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));
        assert!(registry.remove_and_recycle(s1));
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));
        assert!(registry.remove_and_recycle(s2));
        assert_eq!(registry.gc_horizon(), None);
        assert!(registry.gc_horizon_counts.is_empty());

        // Subsequent single-writer session resumes inline fast path and recycles handle lock-free.
        let s4 = registry.begin_concurrent(test_snapshot(42)).unwrap();
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(42)));
        assert!(registry.gc_horizon_counts.is_empty());
        assert_eq!(registry.single_gc_horizon, Some((CommitSeq::new(42), 1)));
        assert!(registry.remove_and_recycle(s4));
        assert_eq!(registry.gc_horizon(), None);
    }

    #[test]
    fn bd_ih8ak_l5v15_record_read_witness_dedups_and_staged_marker_predicate() {
        let lock_table = InProcessPageLockTable::new();
        let mut handle = ConcurrentHandle::new(
            test_snapshot(5),
            TxnToken::new(TxnId::new(1).unwrap(), TxnEpoch::new(1)),
        );
        let p2 = test_page(2);
        let p3 = test_page(3);

        // Repeated identical page read witnesses deduplicate instead of spilling SmallVec.
        for _ in 0..16 {
            handle.record_read_witness(WitnessKey::Page(p2));
        }
        assert_eq!(handle.read_witness_keys(), vec![WitnessKey::Page(p2)]);
        assert!(!handle.read_index.get(&p2).unwrap().spilled());

        // Distinct witness granularity on the same page is still retained.
        let br = WitnessKey::ByteRange {
            page: p2,
            start: 0,
            len: 32,
        };
        handle.record_read_witness(br.clone());
        handle.record_read_witness(br.clone());
        assert_eq!(handle.read_witness_keys(), vec![WitnessKey::Page(p2), br]);

        // Marker-only staged write predicate distinguishes marker vs payload/freed/absent.
        assert_eq!(handle.page_states_len(), 0);
        assert!(!handle.has_staged_write_marker_only(p2));
        concurrent_prepare_write_page(&mut handle, &lock_table, p2).unwrap();
        assert!(!handle.has_staged_write_marker_only(p2));
        concurrent_stage_prepared_write_marker(&mut handle, p2).unwrap();
        assert!(handle.has_staged_write_marker_only(p2));
        assert_eq!(handle.page_states_len(), 1);

        // Staging an owned payload makes `has_staged_write_marker_only` false.
        concurrent_prepare_write_page(&mut handle, &lock_table, p3).unwrap();
        super::concurrent_stage_prepared_write_page(
            &mut handle,
            p3,
            PageData::zeroed(PageSize::DEFAULT),
        )
        .unwrap();
        assert!(!handle.has_staged_write_marker_only(p3));

        // Freeing a previously marker-staged page clears the predicate.
        concurrent_free_page(&mut handle, &lock_table, p2).unwrap();
        assert!(!handle.has_staged_write_marker_only(p2));

        // `ConcurrentPageState::absent` matches `concurrent_page_state` on an untracked page.
        let p9 = test_page(9);
        let absent = super::ConcurrentPageState::absent(p9);
        let queried = concurrent_page_state(&handle, p9);
        assert_eq!(absent.page, queried.page);
        assert_eq!(absent.had_staged_write, queried.had_staged_write);
        assert_eq!(absent.was_freed, queried.was_freed);
        assert_eq!(absent.was_conflict_only, queried.was_conflict_only);
        assert_eq!(absent.held_lock, queried.held_lock);
        assert!(absent.staged_data.is_none());
    }

    #[test]
    fn bd_ih8ak_l5v16_single_active_session_fast_path_matches_map_across_transitions() {
        let mut registry = ConcurrentRegistry::new();
        let count_reader = registry.active_session_count();
        assert_eq!(registry.active_count(), 0);
        assert_eq!(count_reader.get(), 0);
        assert!(registry.single_active.is_none());
        assert!(registry.active.is_empty());

        // 0 -> 1 stays completely inline in `single_active`.
        let s1 = registry.begin_concurrent(test_snapshot(10)).unwrap();
        assert_eq!(registry.active_count(), 1);
        assert_eq!(count_reader.get(), 1);
        assert!(registry.single_active.is_some());
        assert!(registry.active.is_empty());
        assert!(registry.get(s1).is_some());
        assert!(registry.handle(s1).is_some());
        assert!(registry.remove(s1 + 99).is_none());
        assert_eq!(registry.active_snapshot_entries().len(), 1);
        assert_eq!(registry.active_snapshot_entries()[0].session_id, s1);
        assert_eq!(
            registry.active_snapshot_entries()[0].snapshot_high,
            CommitSeq::new(10)
        );
        assert_eq!(registry.iter_active().count(), 1);

        // 1 -> 2 spills cleanly into `active` map.
        let s2 = registry.begin_concurrent(test_snapshot(20)).unwrap();
        assert_eq!(registry.active_count(), 2);
        assert_eq!(count_reader.get(), 2);
        assert!(registry.single_active.is_none());
        assert_eq!(registry.active.len(), 2);
        assert!(registry.get(s1).is_some());
        assert!(registry.get(s2).is_some());
        assert_eq!(registry.active_snapshot_entries().len(), 2);
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(10)));

        // Drain 2 -> 1 -> 0 and confirm next session resumes inline fast path.
        assert!(registry.remove_and_recycle(s1));
        assert_eq!(registry.active_count(), 1);
        assert_eq!(count_reader.get(), 1);
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(20)));
        assert!(registry.remove_and_recycle(s2));
        assert_eq!(registry.active_count(), 0);
        assert_eq!(count_reader.get(), 0);
        assert!(registry.active.is_empty());
        assert_eq!(registry.gc_horizon(), None);

        let s3 = registry.begin_concurrent(test_snapshot(30)).unwrap();
        assert!(registry.single_active.is_some());
        assert!(registry.active.is_empty());
        assert_eq!(registry.active_count(), 1);
        assert_eq!(registry.gc_horizon(), Some(CommitSeq::new(30)));
        assert!(registry.remove_and_recycle(s3));
        assert_eq!(registry.active_count(), 0);
    }
}
