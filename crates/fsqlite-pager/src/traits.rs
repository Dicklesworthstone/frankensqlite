//! Storage trait hierarchy for MVCC pager and checkpoint operations.
//!
//! This module defines the sealed, internal-only traits that encode
//! MVCC safety invariants. Only the defining crate can implement these
//! traits.
//!
//! # Sealed Trait Discipline (§9)
//!
//! Internal traits use `mod sealed { pub trait Sealed {} }` so that
//! downstream crates cannot provide alternate implementations.
//!
//! - **Sealed:** [`MvccPager`], [`TransactionHandle`], [`CheckpointPageWriter`]
//! - **Open (user-implementable):** `Vfs`, `VfsFile` (in `fsqlite-vfs`)

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::pager::{RollbackCleanup, SimpleTransaction};
use fsqlite_error::{FrankenError, Result};
use fsqlite_types::cx::Cx;
use fsqlite_types::{CommitSeq, PageData, PageNumber, PageSize, SecureDeleteMode};
#[cfg(all(feature = "native", target_os = "linux"))]
use fsqlite_vfs::IoUringVfs;
#[cfg(all(feature = "native", unix))]
use fsqlite_vfs::UnixVfs;
#[cfg(all(feature = "native", target_os = "windows"))]
use fsqlite_vfs::WindowsVfs;
use fsqlite_vfs::{DynVfs, MemoryVfs, VfsWriteCompletion};
use fsqlite_wal::{
    ParallelWalCommitCertificate, TransactionConflictPageBaseline, TransactionConflictSnapshot,
    WalGenerationIdentity, checksum::WalChecksumTransform,
};

// ---------------------------------------------------------------------------
// Sealed trait discipline
// ---------------------------------------------------------------------------

/// Sealed trait module — prevents external crates from implementing
/// internal traits that encode MVCC safety invariants.
pub(crate) mod sealed {
    /// Marker trait restricting implementation to this crate.
    pub trait Sealed {}
}

// ---------------------------------------------------------------------------
// Journal mode
// ---------------------------------------------------------------------------

/// The journal mode for database persistence (PRAGMA journal_mode).
///
/// Determines how changes are committed — either through a rollback journal
/// (the default) or through a write-ahead log (WAL mode). WAL mode enables
/// concurrent readers alongside a single writer without blocking.
///
/// Only `Delete` and `Wal` are currently supported; the remaining SQLite
/// journal modes (`Truncate`, `Persist`, `Memory`, `Off`) may be added in
/// future phases.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum JournalMode {
    /// Rollback journal — the journal file is deleted after each commit.
    /// This is the default mode.
    #[default]
    Delete,
    /// Write-ahead log — frames are appended to a WAL file; checkpoints
    /// transfer committed pages back to the database. Concurrent readers
    /// see consistent snapshots without blocking the writer.
    Wal,
}

// ---------------------------------------------------------------------------
// WAL backend trait (open, for `fsqlite-core` adapter)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Checkpoint mode (mirrors fsqlite-wal::CheckpointMode without adding a dep)
// ---------------------------------------------------------------------------

/// Checkpoint mode for WAL checkpointing.
///
/// This mirrors `fsqlite_wal::CheckpointMode` but is defined here to avoid
/// a circular dependency between `fsqlite-pager` and `fsqlite-wal`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CheckpointMode {
    /// PASSIVE: Checkpoint as many frames as possible without blocking.
    /// Does not wait for readers or acquire a write lock.
    #[default]
    Passive,
    /// FULL: Checkpoint all frames, waiting for readers if necessary.
    /// Does not reset the WAL.
    Full,
    /// RESTART: Like FULL, but also resets the WAL after completion.
    Restart,
    /// TRUNCATE: Like RESTART, but also truncates the WAL file to zero.
    Truncate,
}

/// Result of a checkpoint operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointResult {
    /// Number of frames in the WAL before the checkpoint.
    pub total_frames: u32,
    /// Number of frames actually transferred to the database.
    pub frames_backfilled: u32,
    /// Whether the checkpoint completed (all frames transferred).
    pub completed: bool,
    /// Whether the WAL was reset after the checkpoint.
    pub wal_was_reset: bool,
    /// The mode the caller originally requested.
    pub requested_mode: CheckpointMode,
    /// The mode actually executed (may differ from the requested mode if the
    /// pager conservatively downgraded due to safety constraints).
    pub effective_mode: CheckpointMode,
}

/// Public summary of the commit-published WAL visibility plane.
///
/// This lets callers bind to generation-stamped WAL metadata without reaching
/// into backend-specific page-index storage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalPublicationSnapshot {
    /// Monotonic publication sequence for this backend handle.
    pub publication_seq: u64,
    /// WAL generation visible through this publication.
    pub generation: WalGenerationIdentity,
    /// Latest visible commit frame for this generation, if any.
    pub last_commit_frame: Option<usize>,
    /// Number of committed transactions visible through this publication.
    pub commit_count: u64,
    /// Number of latest-frame entries published in the visibility map.
    pub latest_frame_entries: usize,
    /// Whether the page index is partial and may fall back to bounded scans.
    pub index_is_partial: bool,
}

impl WalPublicationSnapshot {
    #[must_use]
    pub const fn lookup_contract_is_authoritative(self) -> bool {
        !self.index_is_partial
    }
}

/// The newest authorized certificate that seeds a writer's clocks
/// ([`WalBackend::latest_authorized_parallel_wal_commit_seed`]).
#[derive(Debug, Clone)]
pub struct AuthorizedParallelWalSeed {
    /// The seed certificate.
    pub certificate: ParallelWalCommitCertificate,
    /// The certificate's commit sequence plus the commit markers after its
    /// record up to the backend's committed horizon. `None` when the
    /// certificate is not a record of that horizon's generation (a
    /// checkpoint handoff seeds the clock only).
    pub logical_commit_seq: Option<CommitSeq>,
}

/// Logical commit horizon bound to one already-pinned WAL read snapshot.
///
/// A physical WAL commit marker may represent more than one logical parallel
/// commit. Implementations may report that wider horizon only when it is
/// authorized for this exact WAL generation and final committed frame. It is
/// intentionally distinct from a combiner clock seed: a checkpoint handoff
/// from an earlier generation is never a reader-visible snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalLogicalReadSnapshot {
    /// WAL generation containing the authorized logical horizon.
    pub generation: WalGenerationIdentity,
    /// Final committed WAL frame included by the logical horizon.
    pub last_commit_frame: Option<usize>,
    /// Global logical commit sequence visible through that exact horizon.
    pub visible_commit_seq: CommitSeq,
}

/// Durable recovery verdict for one exact certificate/WAL interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParallelWalCommitReconciliation {
    /// The live WAL generation contains the complete interval and its matching
    /// commit marker, and the supplied certificate is the authorizing record.
    Authorized,
    /// Recovery proved that the interval has no matching committed marker.
    NotCommitted,
}

/// Observation requiring revalidation under the canonical WAL recovery owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalNativeRecoveryReason {
    SharedIndexUnavailable,
    SharedHeaderInvalid,
    WalGenerationMismatch,
    WalTerminalMismatch,
    /// A complete unadvertised tail observed under a fresh native WRITE owner,
    /// or by a reader that found WRITE free (GH#534): its writer died between
    /// its WAL sync and its index publication. From a WRITE owner this
    /// survives unwind and requests canonical recovery at later admission.
    UnpublishedWalTail,
    /// Every in-use reader mark sits above the header's mxFrame: the header is
    /// older than the WAL it describes, and a reader that cannot publish a
    /// mark can never be admitted until the index is rebuilt (GH#430).
    StaleReaderMarks,
}

/// Reader admission result; ordinary errors never authorize recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalNativeReadOutcome {
    Ready,
    RecoveryRequired(WalNativeRecoveryReason),
}

/// What [`WalBackend::try_follow_published_commits_sync`] learned besides the
/// pages the followed frames wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FollowedCommits {
    /// The commit sequence visible at the header followed to.
    pub commit_seq: CommitSeq,
    /// How many of the named pages, from the first, were written by commits no
    /// later than the published page images. Those images already show them;
    /// only the pages after them changed since (bd-jf6xg). `None` when the
    /// frame that commit ended at is not known, or lies before the first frame
    /// followed, so that nothing can be said of any image.
    pub pages_in_plane: Option<usize>,
}

/// Identity of one reader attempt, distinct even for identical WAL horizons.
///
/// Uses a process-monotonic `u64` rather than `Arc<()>` so binding/releasing
/// a native read token on every transaction does zero heap allocation (`bd-ih8ak`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalNativeReadToken(u64);

impl WalNativeReadToken {
    pub(crate) fn new() -> Self {
        static NEXT_TOKEN: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let id = NEXT_TOKEN.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        debug_assert!(id != 0, "WalNativeReadToken u64 counter wrapped");
        Self(id)
    }

    #[must_use]
    pub const fn matches(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

/// Captured native publication whose claim is retained by the pager owner.
///
/// This metadata is not a lock. The owner must retire the matching backend
/// pin before releasing its native claim and main-file snapshot fence.
#[derive(Debug, Clone)]
pub struct WalNativeReadBinding {
    pub(crate) token: WalNativeReadToken,
    pub(crate) source_key: usize,
    pub(crate) header: fsqlite_wal::wal_index::WalIndexHdr,
    pub(crate) boundary: fsqlite_wal::wal_index::WalIndexReadBoundary,
}

impl WalNativeReadBinding {
    #[must_use]
    pub fn token(&self) -> &WalNativeReadToken {
        &self.token
    }

    #[must_use]
    pub fn header(&self) -> fsqlite_wal::wal_index::WalIndexHdr {
        self.header
    }

    #[must_use]
    pub fn boundary(&self) -> fsqlite_wal::wal_index::WalIndexReadBoundary {
        self.boundary
    }
}

/// Backend interface for WAL operations consumed by the pager.
///
/// This trait breaks the `pager ↔ wal` circular dependency: it is defined
/// here in `fsqlite-pager` but implemented by an adapter in `fsqlite-core`
/// that wraps `WalFile` from `fsqlite-wal`.
///
/// The pager calls into this trait during WAL-mode commits and page lookups
/// instead of writing a rollback journal.
pub type WalFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

/// A page image a pinned WAL read answers.
///
/// It is bytes read for this caller alone, or the immutable image a backend
/// keeps of a committed frame, which the caller shares instead of copying
/// (bd-05xlf). `Option<WalPageImage>` is as wide as the `Option<Vec<u8>>` the
/// pinned reads answered before, so a lookup that finds no frame moves no more
/// than it did.
#[derive(Debug, Clone)]
pub enum WalPageImage {
    /// Bytes no one else holds.
    Owned(Vec<u8>),
    /// A committed frame's image, shared with the backend's frame cache.
    Shared(Arc<[u8]>),
}

/// Two images are equal when their bytes are, however each is held.
impl PartialEq for WalPageImage {
    fn eq(&self, other: &Self) -> bool {
        self.as_bytes() == other.as_bytes()
    }
}

impl Eq for WalPageImage {}

impl WalPageImage {
    /// The page bytes.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Shared(bytes) => bytes,
        }
    }

    /// The bytes as an owned buffer; a shared image is copied.
    #[must_use]
    pub fn into_vec(self) -> Vec<u8> {
        match self {
            Self::Owned(bytes) => bytes,
            Self::Shared(bytes) => bytes.to_vec(),
        }
    }

    /// The image as page data; a shared image stays shared.
    #[must_use]
    pub fn into_page_data(self) -> PageData {
        match self {
            Self::Owned(bytes) => PageData::from_vec(bytes),
            Self::Shared(bytes) => PageData::from_shared(bytes),
        }
    }
}

/// Source guard for the conservative tracked-WAL defaults.
///
/// Constructing the guard before the async block is returned is intentional:
/// dropping an unpolled future must still make the caller-retained completion
/// token terminal. `VfsWriteCompletion` has sticky terminal states, so the
/// guard's final `Error` cannot overwrite an explicitly recorded `Success`.
struct WalTrackedCompletionGuard(VfsWriteCompletion);

impl WalTrackedCompletionGuard {
    fn complete_success(&self) {
        self.0.complete_success();
    }

    fn complete_error(&self) {
        self.0.complete_error();
    }
}

impl Drop for WalTrackedCompletionGuard {
    fn drop(&mut self) {
        self.0.complete_error();
    }
}

pub trait WalBackend: Send + Sync {
    /// Whether an interrupted checkpoint still owns a fixed reset target.
    fn checkpoint_recovery_pending(&self) -> bool {
        false
    }

    /// Finish the retained physical/shared reset before any checkpoint fence
    /// is released. The caller retains the original maintenance admission and
    /// every native reader/WRITE/CKPT claim throughout this reconciliation.
    fn reconcile_checkpoint_reset<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async move {
            if self.checkpoint_recovery_pending() {
                Err(FrankenError::Unsupported)
            } else {
                Ok(())
            }
        })
    }

    /// A retained native observation that requires full canonical recovery.
    fn native_recovery_required(&self) -> Option<WalNativeRecoveryReason> {
        None
    }

    /// The pager enters (`true`) or leaves (`false`) a section during which
    /// this process continuously holds the cross-process append gate (WAL
    /// write lock and main RESERVED) and this backend's write guard.
    ///
    /// No other writer can change the WAL inside such a section, so a backend
    /// may prove its path and append baseline once there instead of on every
    /// call. Leaving must discard anything proven inside.
    fn note_append_gate_held(&mut self, _held: bool) {}

    /// Supply a freshly-mapped SHM region 0 obtained under the already-held
    /// append-lock database-file guard so native preflight does not re-acquire
    /// the database-file lock just to map region 0 again (bd-ih8ak Lever 3 v3).
    /// Supply it only while that handle holds the main-file WAL-lifetime read
    /// lock: the backend then relies on no stock close unlinking the `-wal`
    /// during the gate (bd-todm5). Ignored outside a held append gate.
    fn note_append_gate_region_zero(&mut self, _region_zero: fsqlite_vfs::ShmRegion) {}

    /// Supply a later WAL-index region that the commit's frames fall in, mapped
    /// under the same append-lock guard as region 0 and after it, in ascending
    /// order. The synchronous append maps nothing itself: it declines when it
    /// holds a frame's region neither as region 0 nor from here (bd-umr9l).
    /// Ignored outside a held append gate.
    fn note_append_gate_later_region(&mut self, _number: u32, _region: fsqlite_vfs::ShmRegion) {}

    /// Under the held append gate, before a commit's durability boundary:
    /// verify that the certificate sidecar ends at a record boundary the
    /// commit's certificate can be appended at, for that commit's append to
    /// reuse (bd-o1wdd). A refusal here fails the commit before anything
    /// durable is written, so a corrupt or foreign sidecar suffix fails closed
    /// instead of leaving the commit in doubt. Backends without a certificate
    /// sidecar have nothing to verify.
    fn prepare_certificate_append<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Synchronous fast path for [`Self::prepare_certificate_append`]
    /// (`bd-ih8ak` Lever 4: avoids boxing a `WalFuture` when the cached sidecar
    /// tail probe runs inline). Returns `None` to fall back to the async path.
    fn try_prepare_certificate_append_sync(&mut self, _cx: &Cx) -> Option<Result<()>> {
        None
    }

    /// The shared WAL-index header this backend last read as its append
    /// baseline, or last published, inside the append gate it currently holds
    /// (see [`Self::note_append_gate_held`]). No other writer can change the
    /// header while the gate is held, so it is the published one. `None`
    /// outside a held gate, before the first preflight inside one, and for a
    /// backend without a native WAL index.
    fn native_header_under_append_gate(&self) -> Option<fsqlite_wal::wal_index::WalIndexHdr> {
        None
    }

    /// Like [`Self::native_header_under_append_gate`], returning both the
    /// header and its serialized 48-byte `-shm` image when already cached by
    /// the backend so callers avoid a redundant `to_bytes()` checksum pass
    /// (`bd-ih8ak` Lever 5 v12).
    fn native_header_and_bytes_under_append_gate(
        &self,
    ) -> Option<(
        fsqlite_wal::wal_index::WalIndexHdr,
        [u8; fsqlite_wal::wal_index::WAL_INDEX_HDR_BYTES],
    )> {
        self.native_header_under_append_gate()
            .map(|header| (header, header.to_bytes()))
    }

    /// Refresh the conflict horizon inside the already acquired append window.
    ///
    /// Native adapters prove their current shared baseline before conflicts
    /// can reject a writer; an orphaned tail requests recovery after unwind.
    /// An implementation advertising native readers must supply this method.
    fn preflight_native_append<'a>(&'a mut self, cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async move {
            if self.native_reader_required() {
                return Err(FrankenError::Unsupported);
            }
            self.refresh_published_snapshot(cx).await.map(|_| ())
        })
    }

    /// Synchronous fast path for [`Self::preflight_native_append`]
    /// (`bd-ih8ak` Lever 4: avoids boxing a `WalFuture` when the append-gate
    /// baseline and WAL path probe succeed without async I/O). Returns `None`
    /// to fall back to the async path.
    fn try_preflight_native_append_sync(&mut self, _cx: &Cx) -> Option<Result<()>> {
        None
    }

    /// Report whether the native shared WAL-index header is invalid under the append gate.
    ///
    /// Used by commit-time recovery (`bd-qgdzb`) to distinguish a torn `-shm`
    /// header left by a dead writer from pending-publication or unpublished-tail
    /// refusals while `WAL_WRITE_LOCK` is held.
    fn native_shared_header_invalid_under_append_gate<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> WalFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }

    /// Whether ordinary pager reads require explicit native reader admission.
    fn native_reader_required(&self) -> bool {
        false
    }

    /// bd-j2dtf item 2: whether this backend reads the WAL through its own
    /// index because the connection may not write the `-shm`. Its read
    /// windows then hold stock's `WAL_READ_LOCK(0)` claim on a read-only
    /// `-shm` descriptor instead of publishing a reader slot.
    fn reads_through_private_index(&self) -> bool {
        false
    }

    /// The exact native reader binding currently protecting the pinned image.
    fn native_read_binding(&self) -> Option<WalNativeReadBinding> {
        None
    }

    /// Pin only the captured native horizon, under the caller-retained claim.
    fn begin_native_read<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _binding: WalNativeReadBinding,
    ) -> WalFuture<'a, WalNativeReadOutcome> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Synchronous fast path for [`Self::begin_native_read`] (`bd-ih8ak`
    /// Lever 4: avoids boxing a `WalFuture` when the native read proof and
    /// published snapshot already match). Returns `Err(binding)` to hand the
    /// binding back for the async fallback with zero clones.
    fn try_begin_native_read_sync(
        &mut self,
        _cx: &Cx,
        binding: WalNativeReadBinding,
    ) -> std::result::Result<Result<WalNativeReadOutcome>, WalNativeReadBinding> {
        Err(binding)
    }

    /// Catch this backend up with the commits published past it, without
    /// suspending, for a begin that holds a reader claim at `header`.
    ///
    /// `from_frame` is the `mxFrame` at which the pager's committed state was
    /// last complete. On success the next [`Self::try_begin_native_read_sync`]
    /// at `header` needs no further read, `pages` names the page of every
    /// frame past `from_frame` in frame order, and the result carries the
    /// commit sequence visible at `header`. Each frame not yet held is read
    /// from the WAL and checked as a refresh checks it.
    ///
    /// `plane_commit_seq` is the commit sequence the pager's published page
    /// images are complete at; see [`FollowedCommits::pages_in_plane`].
    ///
    /// `None` is not an error: the commit sequence is not known without
    /// reading the certificate sidecar, the range is too long, or something
    /// did not check. The asynchronous begin then finds out which, and
    /// `pages` must not be used.
    fn try_follow_published_commits_sync(
        &mut self,
        _cx: &Cx,
        _header: fsqlite_wal::wal_index::WalIndexHdr,
        _from_frame: u32,
        _plane_commit_seq: CommitSeq,
        _pages: &mut smallvec::SmallVec<[PageNumber; 16]>,
    ) -> Option<FollowedCommits> {
        None
    }

    /// The identity of the file at the pager's `<database path>-wal` as the
    /// pager stated it during the begin now in progress, for the next
    /// [`Self::begin_native_read`] to use instead of stating the path again
    /// (bd-ih8ak: one `-wal` probe per transaction begin). The pager calls
    /// this before every `begin_native_read`, `None` when it has no fresh
    /// observation, so no earlier begin's observation survives into a later
    /// one. A backend adopts it only when its own `-wal` path is that path;
    /// backends that do not check the path ignore it.
    fn note_begin_wal_path_identity(&mut self, _identity: Option<fsqlite_vfs::FileIdentity>) {}

    /// Same as [`Self::note_begin_wal_path_identity`], additionally carrying
    /// the `-wal` file size observed by the same `stat` syscall so a headerless
    /// 0-byte WAL handle does not need to re-lock and re-read 32 bytes from an
    /// empty file (`bd-w4pr1.13.10`).
    fn note_begin_wal_path_identity_and_size(
        &mut self,
        identity: Option<(fsqlite_vfs::FileIdentity, Option<u64>)>,
    ) {
        self.note_begin_wal_path_identity(identity.map(|(id, _)| id));
    }

    /// The commit the pager just published through this backend covered WAL
    /// frames `wal_frame_start..=wal_frame_end`, its certificate reached the
    /// sidecar, and the bytes appended for those frames are exactly the bytes
    /// the certificate's payload digest was computed over (bd-w4pr1.13.20
    /// lever D). A backend that appended that certificate's record may treat
    /// it as authorizing its interval without reading the frames back; the
    /// pager never calls this for a failed, partial or unpublished commit.
    /// Backends without a certificate sidecar ignore it.
    fn note_own_certificate_published(&mut self, _wal_frame_start: u64, _wal_frame_end: u64) {}

    /// bd-r919y (owner decisions 2026-12-16 and 2026-12-18): whether a commit
    /// whose WAL commit marker carries it alone may be appended inside the
    /// held append gate without a certificate sidecar record. Such a marker
    /// is its own proof, as in stock SQLite: readers count it after the
    /// newest record of its WAL generation. True only when this backend
    /// knows an authorized record of the current WAL generation (so every
    /// reader of the generation has a certified base) and the gate proved
    /// the WAL path. The caller then moves the `-shm` commit witness
    /// (`fsqlite_wal::wal_index::begin_fsqlite_commit_witness`) around the
    /// append and publication. Backends without a sidecar return `false`.
    fn can_publish_without_certificate_record(&self) -> bool {
        false
    }

    /// The commit the pager just published through this backend covered WAL
    /// frames `wal_frame_start..=wal_frame_end` without a certificate record
    /// ([`Self::can_publish_without_certificate_record`]) and is logical
    /// commit `commit_seq_hi`. Readers in this process whose pinned horizon
    /// ends at that commit marker may take the sequence from memory, as for
    /// a published own record. Backends without a sidecar ignore it.
    fn note_own_uncertified_commit_published(
        &mut self,
        _wal_frame_start: u64,
        _wal_frame_end: u64,
        _commit_seq_hi: u64,
    ) {
    }

    /// bd-reality-check-1022-llk6g.5.7: record where this backend's
    /// certificate sidecar ends now (the open file, its length and its last
    /// complete record), keeping that file open so its identity cannot be
    /// reused, for [`Self::certificate_sidecar_unchanged_since_capture`].
    ///
    /// Every fsqlite commit that writes a certificate record appends it to
    /// the sidecar before it appends a WAL frame. The first append of a new
    /// WAL generation compacts the sidecar to its newest complete
    /// prior-generation record before appending current-generation records
    /// (bd-5eult). That retained record can anchor the later continuity
    /// proof. A stock SQLite commit or checkpoint never touches the sidecar.
    /// An fsqlite commit that writes no record (bd-r919y) moves the `-shm`
    /// commit witness instead, which the pager captures and checks beside
    /// this proof.
    ///
    /// An absent sidecar is captured as absent (every fsqlite commit creates
    /// it, and nothing removes it). An empty sidecar can be captured, but
    /// cannot prove cross-reset continuity: a failed compaction can erase an
    /// intervening commit and return the same file to length zero. `false`
    /// means there is no usable capture (no sidecar facility, or an invalid
    /// nonempty tail). A new capture replaces an older one.
    fn capture_certificate_sidecar_horizon<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }

    /// bd-reality-check-1022-llk6g.5.7: consume the capture of
    /// [`Self::capture_certificate_sidecar_horizon`] and answer whether the
    /// sidecar proves continuity across a WAL reset. The sidecar must still
    /// be the captured file, and the captured complete record must not cover
    /// a commit of `generation` ending past WAL frame `horizon` (a commit
    /// in flight whose frames could have landed after the horizon).
    ///
    /// An unchanged complete tail and length suffice. After a generation
    /// change, an exact byte-for-byte copy of the captured record at offset
    /// zero also suffices when every following record is complete and belongs
    /// to the current WAL generation. An absent capture is sufficient only
    /// while the sidecar remains absent; an empty capture or lost anchor is
    /// never sufficient. Return `false` whenever the proof is unavailable.
    ///
    /// The caller holds the external writer gate while checking this proof.
    /// Success permits subsequent page conflict validation; it does not
    /// prove that no writes occurred. The caller must still reject candidate
    /// pages written anywhere in the current generation (even if their bytes
    /// match) and compare main-file pages against their snapshot baselines.
    fn certificate_sidecar_unchanged_since_capture<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _generation: WalGenerationIdentity,
        _horizon: u64,
    ) -> WalFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }

    /// Drop a capture that will not be checked, closing its file.
    fn discard_certificate_sidecar_capture(&mut self) {}

    /// Retire exactly this pin before the caller releases its physical claim.
    fn end_native_read(&mut self, _token: &WalNativeReadToken) -> Result<()> {
        Err(FrankenError::Unsupported)
    }

    /// Rebuild native reader metadata under the caller's canonical recovery owner.
    ///
    /// The caller first retires every reader/backend pin and its main snapshot,
    /// then acquires the exact WRITE/CKPT/Reserved/RECOVER/all-readers attempt.
    /// A classified observation does not authorize mutation before that fence.
    /// Rebuild must finish with a coherent header or an explicitly invalid
    /// pair before restoration; it cannot abandon an advertised partial index.
    /// This operation never creates or resets the physical WAL generation.
    fn recover_native_read_state<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _reason: WalNativeRecoveryReason,
    ) -> WalFuture<'a, ()> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Prepare WAL state for a newly-started transaction.
    ///
    /// Implementations may refresh internal snapshot metadata so reads during
    /// this transaction see a coherent view without per-page refresh costs.
    fn begin_transaction<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Pin a coherent WAL snapshot for a `PASSIVE` checkpoint without holding
    /// `WAL_WRITE_LOCK` (bd-s6kfi).
    ///
    /// Unlike [`Self::begin_transaction`], concurrent writers may advance the
    /// WAL past the validated shared header `mx_frame`. Returns the pinned
    /// `mx_frame` horizon so the pager can clamp reader-horizon probing and
    /// page-1 change-counter stamping to the exact prefix this pass copies.
    fn begin_passive_checkpoint_snapshot<'a>(&'a mut self, cx: &'a Cx) -> WalFuture<'a, u32> {
        Box::pin(async move {
            self.begin_transaction(cx).await?;
            Ok(u32::try_from(self.frame_count()).unwrap_or(u32::MAX))
        })
    }

    /// The `mx_frame` horizon pinned by the most recent
    /// [`Self::begin_passive_checkpoint_snapshot`], if any.
    #[must_use]
    fn passive_checkpoint_total_frames(&self) -> Option<u32> {
        None
    }

    /// Number of WAL frames already backfilled at the moment the current
    /// snapshot was pinned (`nBackfill` from `-shm` for native backends, or
    /// the local generation watermark otherwise).
    #[must_use]
    fn pinned_backfilled_frame_count(&self) -> usize {
        self.backfilled_frame_count()
    }

    /// Capture the currently published WAL visibility summary for this handle.
    ///
    /// Backends that do not maintain a commit-published visibility plane may
    /// return `None`.
    #[must_use]
    fn published_snapshot(&self) -> Option<WalPublicationSnapshot> {
        None
    }

    /// bd-mh7cs: whether `matches` holds for the page of any frame from
    /// `first_frame` (0-based) through the published snapshot's last commit,
    /// answered from the frame headers this handle holds in memory. `None`
    /// when it does not hold one of them, or the backend keeps none.
    fn any_published_page_since(
        &self,
        _first_frame: usize,
        _matches: &mut dyn FnMut(u32) -> bool,
    ) -> Option<bool> {
        None
    }

    /// Capture the currently pinned read snapshot for this handle, if any.
    ///
    /// Backends that do not pin generation-stamped read snapshots may return
    /// `None`.
    #[must_use]
    fn pinned_read_snapshot(&self) -> Option<WalPublicationSnapshot> {
        None
    }

    /// Number of committed transactions within [`Self::pinned_read_snapshot`]
    /// whose commit frames have already been backfilled into the database file
    /// (`nBackfill` equivalent for the pinned snapshot, bd-r0n0h).
    ///
    /// Used by pager clock-base derivation when no logical parallel-WAL
    /// certificate is present so commits already reflected in the main database
    /// header `change_counter` are not double-counted on top of the WAL's full
    /// visible commit count. Backends that do not track backfill return 0.
    #[must_use]
    fn pinned_backfilled_commit_count(&self) -> u64 {
        0
    }

    /// The frames of the pinned read snapshot and the WAL file's descriptor,
    /// for a [`crate::SnapshotPageReader`] of that snapshot (bd-w4pr1.13.11).
    ///
    /// `publication` must equal [`Self::pinned_read_snapshot`]. `None`, the
    /// default, for a backend that pins no snapshot, whose page index is
    /// partial, or whose WAL file has no positional descriptor.
    #[must_use]
    fn pinned_snapshot_frames(&self) -> Option<crate::snapshot_reader::WalSnapshotFrames> {
        None
    }

    /// The pinned read snapshot and its complete page index: for each page
    /// the snapshot finds in the WAL, its latest frame (bd-ci4kt). A page
    /// that is not a key is one [`Self::read_page_pinned`] answers as no
    /// frame, so a transaction that captures this at BEGIN, together with
    /// that same snapshot, reads such a page from the database file without
    /// asking the backend (or taking its lock) again.
    ///
    /// The snapshot must equal [`Self::pinned_read_snapshot`], and the index
    /// must never change for it (publication replaces it copy-on-write).
    /// `None`, the default, for a backend that pins no snapshot, whose page
    /// index is partial, or that refuses pinned reads (a pending checkpoint
    /// reset): every page is then looked up.
    #[must_use]
    fn pinned_snapshot_page_index(
        &self,
    ) -> Option<(
        WalPublicationSnapshot,
        Arc<crate::snapshot_reader::WalPageIndex>,
    )> {
        None
    }

    /// Return an authorized logical horizon for the currently pinned reader
    /// snapshot, if the backend can prove one.
    ///
    /// The returned generation and final frame must exactly match
    /// [`Self::pinned_read_snapshot`]. Implementations must return `None` when
    /// their only available certificate belongs to an earlier WAL generation.
    fn pinned_logical_read_snapshot<'a>(
        &'a self,
        _cx: &'a Cx,
    ) -> WalFuture<'a, Option<WalLogicalReadSnapshot>> {
        Box::pin(async { Ok(None) })
    }

    /// Refresh the published WAL visibility summary without pinning a new
    /// read transaction.
    ///
    /// The default implementation reports the current published snapshot
    /// unchanged.
    fn refresh_published_snapshot<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> WalFuture<'a, Option<WalPublicationSnapshot>> {
        Box::pin(async { Ok(self.published_snapshot()) })
    }

    /// Publish a commit batch that the pager's parallel-WAL protocol has
    /// already authorized after every tracked write completed.
    ///
    /// This is distinct from [`Self::sync`]: `PRAGMA synchronous=NORMAL` may
    /// make a completed WAL commit visible without forcing an fsync. Backends
    /// that stage visibility until explicit authorization can override this
    /// hook; backends without such staging need no action.
    fn publish_authorized_deferred_commit(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }

    /// Append a single frame to the WAL.
    ///
    /// `page_number` is the 1-based database page.
    /// `page_data` must be exactly `page_size` bytes.
    /// `db_size_if_commit` is the database size in pages for commit frames,
    /// or 0 for non-commit frames.
    fn append_frame<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_number: u32,
        page_data: &'a [u8],
        db_size_if_commit: u32,
    ) -> WalFuture<'a, ()>;

    /// Append a batch of frames to the WAL.
    ///
    /// The default path preserves existing behavior by delegating to
    /// [`Self::append_frame`] one frame at a time.
    fn append_frames<'a>(
        &'a mut self,
        cx: &'a Cx,
        frames: &'a [WalFrameRef<'a>],
    ) -> WalFuture<'a, ()> {
        Box::pin(async move {
            for frame in frames {
                self.append_frame(
                    cx,
                    frame.page_number,
                    frame.page_data,
                    frame.db_size_if_commit,
                )
                .await?;
            }
            Ok(())
        })
    }

    /// Append a batch while retaining a source-level completion observation.
    ///
    /// A backend whose physical write can outlive this returned future must
    /// override this method and complete `completion` at that source. The
    /// conservative default records `Error` when the returned future is
    /// dropped, including before its first poll. That terminal state means
    /// "the wrapper did not observe success", not "zero bytes reached storage";
    /// exact reconciliation must still classify the live WAL boundary.
    fn append_frames_tracked<'a>(
        &'a mut self,
        cx: &'a Cx,
        frames: &'a [WalFrameRef<'a>],
        completion: VfsWriteCompletion,
    ) -> WalFuture<'a, ()> {
        let completion = WalTrackedCompletionGuard(completion);
        Box::pin(async move {
            let result = self.append_frames(cx, frames).await;
            if result.is_ok() {
                completion.complete_success();
            } else {
                completion.complete_error();
            }
            result
        })
    }

    /// Whether [`Self::try_append_frames_tracked_sync`] can append `frames`
    /// inline under the currently held append gate without falling back to the
    /// async path. Callers must check this before persisting a sync commit
    /// certificate so oversized batches (for example batches exceeding
    /// `WAL_APPEND_BUFFER_BYTES` or crossing past WAL-index region 0) fall back
    /// cleanly to the async commit path instead of stranding a certificate.
    fn can_try_append_frames_tracked_sync(&self, _frames: &[WalFrameRef<'_>]) -> bool {
        false
    }

    /// Synchronous fast path for [`Self::append_frames_tracked`] (`bd-ih8ak`
    /// Lever 4: avoids boxing a `WalFuture` and heap-allocating a
    /// `VfsWriteCompletion` when the batch fits in a single inline sync write).
    /// Returns `None` to fall back to the async path.
    fn try_append_frames_tracked_sync(
        &mut self,
        _cx: &Cx,
        _frames: &[WalFrameRef<'_>],
    ) -> Option<(Result<()>, VfsWriteCompletion)> {
        None
    }

    /// Prepare a batch of frames for a later append.
    ///
    /// Implementations may use this to move pure serialization and copy work
    /// ahead of the serialized append window. Returning `None` keeps the
    /// existing `append_frames` path.
    fn prepare_append_frames(
        &self,
        _frames: &[WalFrameRef<'_>],
    ) -> Result<Option<PreparedWalFrameBatch>> {
        Ok(None)
    }

    /// Optionally finalize a prepared batch before the serialized append.
    ///
    /// Backends can use this hook to move seed-dependent checksum stamping or
    /// similar pure compute out of the exclusive publish window. Callers must
    /// still tolerate the backend redoing that work later if the live append
    /// state changed before the actual write.
    fn finalize_prepared_frames(
        &self,
        _cx: &Cx,
        _prepared: &mut PreparedWalFrameBatch,
    ) -> Result<()> {
        Ok(())
    }

    /// Append a previously prepared frame batch.
    ///
    /// The default path rebuilds borrowed frame refs and delegates back to
    /// [`Self::append_frames`]. Backends that can preserve more pre-serialized
    /// state should override this.
    fn append_prepared_frames<'a>(
        &'a mut self,
        cx: &'a Cx,
        prepared: &'a mut PreparedWalFrameBatch,
    ) -> WalFuture<'a, ()> {
        Box::pin(async move {
            for index in 0..prepared.frame_count() {
                let meta = prepared.frame_metas[index];
                self.append_frame(
                    cx,
                    meta.page_number,
                    prepared.page_data(index),
                    meta.db_size_if_commit,
                )
                .await?;
            }
            Ok(())
        })
    }

    /// Append a prepared batch with a caller-retained completion token.
    fn append_prepared_frames_tracked<'a>(
        &'a mut self,
        cx: &'a Cx,
        prepared: &'a mut PreparedWalFrameBatch,
        completion: VfsWriteCompletion,
    ) -> WalFuture<'a, ()> {
        let completion = WalTrackedCompletionGuard(completion);
        Box::pin(async move {
            let result = self.append_prepared_frames(cx, prepared).await;
            if result.is_ok() {
                completion.complete_success();
            } else {
                completion.complete_error();
            }
            result
        })
    }

    /// Append the certificate proof that authorizes the next WAL frame
    /// interval. Implementations must bind the record to their current WAL
    /// generation.
    ///
    /// The ordered VFS write must precede the WAL marker write, but the
    /// record is never fsynced on its own: the WAL sync that makes the commit
    /// marker durable is the commit's only durability barrier, as in stock
    /// SQLite (bd-qyekq). Recovery reads a durable commit marker whose
    /// record a power loss dropped as an uncertified tail commit, so the
    /// receipt never claims more than the matching WAL commit.
    ///
    /// The record is written before the interval's commit marker. A crash may
    /// therefore leave an orphan certificate, which recovery must ignore
    /// unless the matching generation, complete interval, and commit marker
    /// are all present.
    fn persist_parallel_wal_commit_certificate<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _certificate: &'a ParallelWalCommitCertificate,
        _wal_frame_start: u64,
        _wal_frame_end: u64,
    ) -> WalFuture<'a, ()> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Persist the certificate sidecar write with source-level completion
    /// evidence retained independently of this future.
    fn persist_parallel_wal_commit_certificate_tracked<'a>(
        &'a mut self,
        cx: &'a Cx,
        certificate: &'a ParallelWalCommitCertificate,
        wal_frame_start: u64,
        wal_frame_end: u64,
        completion: VfsWriteCompletion,
    ) -> WalFuture<'a, ()> {
        let completion = WalTrackedCompletionGuard(completion);
        Box::pin(async move {
            let result = self
                .persist_parallel_wal_commit_certificate(
                    cx,
                    certificate,
                    wal_frame_start,
                    wal_frame_end,
                )
                .await;
            if result.is_ok() {
                completion.complete_success();
            } else {
                completion.complete_error();
            }
            result
        })
    }

    /// Synchronous fast path for
    /// [`Self::persist_parallel_wal_commit_certificate_tracked`] (`bd-ih8ak`
    /// Lever 4: avoids boxing a `WalFuture`, allocating a `Vec` for the record
    /// bytes, and heap-allocating a `VfsWriteCompletion` when the prepared
    /// sidecar write executes inline). Returns `None` to fall back to async.
    fn try_persist_parallel_wal_commit_certificate_tracked_sync(
        &mut self,
        _cx: &Cx,
        _certificate: &ParallelWalCommitCertificate,
        _wal_frame_start: u64,
        _wal_frame_end: u64,
    ) -> Option<(Result<()>, VfsWriteCompletion)> {
        None
    }

    /// Reconcile one exact in-doubt certificate and WAL interval while the
    /// caller retains the external writer gate.
    ///
    /// Implementations must validate the live WAL generation, complete frame
    /// boundaries, the interval's commit marker, and the exact certificate.
    /// `Error` completion tokens are not evidence of zero bytes. On
    /// [`ParallelWalCommitReconciliation::Authorized`], a synchronous policy
    /// must re-establish the required sidecar, WAL, and directory durability
    /// fences before returning. On `NotCommitted`, any incomplete tail must be
    /// repaired before the ordered combiner residue may be aborted.
    fn reconcile_parallel_wal_commit<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _certificate: &'a ParallelWalCommitCertificate,
        _wal_frame_start: u64,
        _wal_frame_end: u64,
        _sync: bool,
    ) -> WalFuture<'a, ParallelWalCommitReconciliation> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Return the newest durable certificate usable to seed the next logical
    /// commit clock.
    ///
    /// A current-generation record is authorized against its complete frame
    /// boundary and commit marker. After a checkpoint reset, a file-backed
    /// backend may instead return a previous generation's certificate solely
    /// to continue the writer-side clock: the persisted checkpoint handoff,
    /// or (bd-30ip9: a stock reset writes no handoff) the sidecar's newest
    /// record when it is a reset generation's, whichever has the newer epoch.
    /// That certificate is not reader visibility; use
    /// [`Self::pinned_logical_read_snapshot`] for a generation-bound reader
    /// horizon. Backends without a cross-process durable namespace have no
    /// seed.
    fn latest_authorized_parallel_wal_commit_certificate<'a>(
        &'a mut self,
        cx: &'a Cx,
    ) -> WalFuture<'a, Option<ParallelWalCommitCertificate>> {
        Box::pin(async move {
            Ok(self
                .latest_authorized_parallel_wal_commit_seed(cx)
                .await?
                .map(|seed| seed.certificate))
        })
    }

    /// [`Self::latest_authorized_parallel_wal_commit_certificate`], with the
    /// logical commit sequence of the committed horizon this handle has
    /// caught up to, read under the held append gate (bd-r919y).
    ///
    /// A single-commit WAL marker may carry no certificate record, so the
    /// newest record can trail the horizon by any number of commits. The
    /// next certificate's sequence must follow every one of them, whichever
    /// process wrote them: a clock taken at BEGIN misses those made since,
    /// and its record would repeat their sequence numbers.
    fn latest_authorized_parallel_wal_commit_seed<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> WalFuture<'a, Option<AuthorizedParallelWalSeed>> {
        Box::pin(async { Ok(None) })
    }

    /// Return the durable database-size floor for the current committed WAL
    /// horizon.
    ///
    /// An exact authorized certificate may supply the floor. If an external
    /// SQLite writer appends a later commit without a certificate, that
    /// commit's database-size marker supersedes the older certificate in
    /// either direction, including a shrinking `VACUUM`. The older
    /// certificate can remain valid solely as a writer-clock seed. Backends
    /// without exact current-horizon proof must return `None`.
    fn current_parallel_wal_db_size_floor<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> WalFuture<'a, Option<u32>> {
        Box::pin(async { Ok(None) })
    }

    /// Look up the latest version of a page in the current visible WAL snapshot.
    ///
    /// Implementations should prefer an authoritative per-generation lookup
    /// structure for the steady-state path. Any slower fallback path should be
    /// explicit and reserved for exceptional cases such as a deliberately
    /// partial index or recovery-oriented handling.
    fn read_page<'a>(&'a mut self, cx: &'a Cx, page_number: u32) -> WalFuture<'a, Option<Vec<u8>>>;

    /// bd-dw8oe: look up the latest version of a page in the PHYSICAL appended
    /// WAL tail, ignoring any reader-visibility publication plane.
    ///
    /// The published snapshot used by [`Self::read_page`] may clamp to the
    /// fsynced prefix (deferred-sync), hiding PEER commits that are appended
    /// but not yet fsynced. Append-gate guards that validate against "the
    /// current durable freelist / header" must see every appended frame, or a
    /// flusher refreshing mid-flush republishes stale page-1 freelist bytes
    /// over a peer's just-published state (the bd-dw8oe trunk-corruption
    /// mechanism: head=753 republished nine frames after a peer published
    /// head=0). Only call this while the append gate (backend write lock plus
    /// commit-serialization lock) is held: under the gate the appended tail is
    /// stable and every appended frame belongs to a completed batch.
    ///
    /// The default implementation falls back to [`Self::read_page`], which is
    /// exact for backends whose read plane never lags their appended tail.
    fn read_page_at_appended_tail<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_number: u32,
    ) -> WalFuture<'a, Option<Vec<u8>>> {
        self.read_page(cx, page_number)
    }

    /// Read the latest committed WAL image for `page_number`, refreshing past
    /// any pinned read snapshot without disturbing the transaction's own
    /// pinned snapshot. Used by the commit-time safe merge ladder (GH#548) to
    /// inspect concurrent peer commits and verify CAS freshness under the WAL
    /// append gate.
    fn read_latest_committed_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_number: u32,
    ) -> WalFuture<'a, Option<Vec<u8>>> {
        Box::pin(std::future::ready(Ok(None)))
    }

    /// Read a page from the WAL using a previously pinned read snapshot.
    ///
    /// This method takes `&self` instead of `&mut self`, enabling callers to
    /// hold only a shared (read) lock on the WAL backend when the transaction
    /// has already pinned its snapshot via `begin_transaction`.
    ///
    /// The default implementation falls back to `read_page(&mut self)` which
    /// requires exclusive access. Implementors that can serve reads from an
    /// immutable pinned snapshot should override this to avoid contention with
    /// the append path.
    ///
    /// A backend that keeps committed frames in memory answers such a frame
    /// with [`WalPageImage::Shared`], so the caller's read cache holds the
    /// same image instead of a copy (bd-05xlf).
    ///
    /// # bd-db300.3.8.7: write-lock-scope narrowing
    fn read_page_pinned<'a>(
        &'a self,
        _cx: &'a Cx,
        _page_number: u32,
    ) -> WalFuture<'a, Option<WalPageImage>> {
        Box::pin(async {
            // Default: signal that the implementation doesn't support pinned reads.
            // Callers must fall back to read_page(&mut self) via write lock.
            Err(FrankenError::internal(
                "read_page_pinned not supported by this WalBackend; use read_page",
            ))
        })
    }

    /// [`Self::read_page_pinned`]'s answer when the pinned snapshot gives it
    /// without reading the WAL: no frame of `page_number` in the snapshot, the
    /// image of the snapshot's committed frame of it that the backend already
    /// keeps, or the refusal `read_page_pinned` raises before it looks. `None`
    /// means a frame must be read (or a partial index scanned), so only
    /// `read_page_pinned` can answer. Synchronous: a page-cache miss answered
    /// this way skips the boxed read futures (bd-w4pr1.13.18, bd-05xlf).
    ///
    /// The default answers `None` for every page.
    fn read_page_pinned_without_io(
        &self,
        _page_number: u32,
    ) -> Option<Result<Option<WalPageImage>>> {
        None
    }

    /// Whether this backend supports `read_page_pinned` (shared-lock reads).
    ///
    /// Callers check this before choosing the read vs write lock path.
    fn supports_pinned_reads(&self) -> bool {
        false
    }

    /// Count committed transactions that occur after the latest committed
    /// frame for `page_number` in the current visible WAL snapshot.
    ///
    /// This lets the pager derive an exact visible commit sequence even when a
    /// WAL commit does not need to rewrite page 1. Implementations may return
    /// 0 when they cannot provide a more precise answer.
    fn committed_txns_since_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_number: u32,
    ) -> WalFuture<'a, u64> {
        Box::pin(async { Ok(0) })
    }

    /// Return conflict pages that were committed after `snapshot`.
    ///
    /// This is the cross-process half of first-committer-wins. The
    /// connection-local MVCC registry protects writers in one process, but a
    /// WAL flusher can also receive batches from transactions whose stale page
    /// images race with commits made by another process. Implementations that
    /// can inspect the WAL frame stream should reject those stale batches
    /// before append.
    fn conflicting_pages_since_snapshot<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _snapshot: TransactionConflictSnapshot,
        _page_numbers: &'a [u32],
        _page_baselines: &'a [TransactionConflictPageBaseline],
    ) -> WalFuture<'a, Vec<u32>> {
        Box::pin(async { Ok(Vec::new()) })
    }

    /// bd-k3fi9: whether `latest` differs from `snapshot` only by the header
    /// this handle itself wrote, under the held append gate, to the
    /// header-less WAL `snapshot` read (bd-70qrk).
    ///
    /// A header-less WAL has no salts, so every observation of one is a new
    /// generation (bd-yxqs9), and the first append's own header always moves
    /// the generation. A caller that requires an unchanged WAL (the
    /// whole-image check of an in-place WAL `VACUUM`) accepts exactly this
    /// change. Backends that never write a header-less WAL's header say no.
    fn generation_changed_only_by_own_first_append_header(
        &self,
        _snapshot: TransactionConflictSnapshot,
        _latest: &WalPublicationSnapshot,
    ) -> bool {
        false
    }

    /// Count committed transactions visible in the current WAL snapshot.
    ///
    /// This lets the pager derive a connection-local visible commit sequence
    /// from the durable database header change-counter plus the currently
    /// visible WAL commit horizon, without depending on whether page 1 was
    /// rewritten in recent WAL commits.
    fn committed_txn_count<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, u64> {
        Box::pin(async { Ok(0) })
    }

    /// Sync the WAL file to stable storage.
    fn sync(&mut self, cx: &Cx) -> Result<()>;

    /// Attach a caller-owned background repair queue to a native WAL backend.
    /// In-memory and reference backends have no durable filesystem sidecar.
    #[cfg(all(not(target_arch = "wasm32"), feature = "native"))]
    fn set_wal_fec_producer(
        &mut self,
        _cx: &Cx,
        _producer: Option<fsqlite_wal::wal_fec::WalFecRepairProducer>,
    ) -> Result<()> {
        Ok(())
    }

    /// Read the shared state that attaching a repair producer depends on,
    /// immediately before [`Self::set_wal_fec_producer`] (which cannot await)
    /// under the same exclusive borrow. A native backend records whether the
    /// shared WAL index shows every frame of its WAL already backfilled into
    /// the database file, so attaching need not cover frames that are no
    /// longer only in the WAL (GH #294). Backends without a shared index have
    /// nothing to read.
    #[cfg(all(not(target_arch = "wasm32"), feature = "native"))]
    fn prepare_wal_fec_producer<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Number of valid frames currently in the WAL.
    fn frame_count(&self) -> usize;

    /// Number of frames of the CURRENT WAL generation this backend has
    /// already backfilled into the database file (`nBackfill` equivalent,
    /// GH#402). Used by autocheckpoint scheduling so an already-backfilled
    /// WAL does not re-trigger a checkpoint on every commit. Backends that
    /// do not track backfill return 0, which keeps the conservative
    /// re-backfill-from-zero behavior.
    fn backfilled_frame_count(&self) -> usize {
        0
    }

    /// Number of committed transactions in the current WAL generation strictly
    /// after the `frame_prefix`-frame prefix (`frame_index >= frame_prefix`,
    /// bd-r0n0h).
    ///
    /// Used by partial (reader-clamped) checkpoints to stamp the main database
    /// page-1 `change_counter` with the exact backfilled commit horizon instead
    /// of leaping ahead to unbackfilled commits. Backends that do not track
    /// per-frame commit boundaries return 0 (complete-checkpoint behavior).
    fn committed_txn_count_after_frame<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _frame_prefix: u32,
    ) -> WalFuture<'a, u64> {
        Box::pin(async { Ok(0) })
    }

    /// The database size in pages that the last commit within the first
    /// `frame_prefix` frames of the pinned read snapshot recorded (bd-vacpg).
    ///
    /// This is the size of the image those frames describe. The main file says
    /// nothing about it: until a shrinking `VACUUM` is checkpointed, it still
    /// has the pages behind the new end. `None` when the prefix holds no
    /// commit, and for a backend that pins no snapshot or cannot tell.
    fn committed_db_size_in_prefix<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _frame_prefix: u32,
    ) -> WalFuture<'a, Option<u32>> {
        Box::pin(async { Ok(None) })
    }

    /// Refresh and verify that this backend can retire an empty WAL.
    ///
    /// Called under whole-image maintenance before the database header is
    /// changed. Refuse unsupported retirement or any remaining/pending frames.
    fn validate_empty_wal_for_retirement<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Retire a fully checkpointed, empty WAL before leaving WAL mode.
    ///
    /// The caller holds whole-image maintenance and has refreshed and verified
    /// that no frames remain. It writes the rollback-mode database header only
    /// afterwards (bd-jmode): a header-only WAL still makes stock SQLite select
    /// WAL mode, so one left beside that header by a crash would split the
    /// database in two. File backends must truncate the WAL to zero and sync
    /// it. Reject pending frames. Once the header is written the caller
    /// discards this backend, and installs a fresh one if WAL mode is requested
    /// again; until then it must still serve the empty WAL, because writing the
    /// header can fail.
    fn retire_empty_wal<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Err(FrankenError::Unsupported) })
    }

    /// Make the shared index name no frame and no database size, for a WAL
    /// that has no frames (bd-jmode).
    ///
    /// Called under whole-image maintenance whenever the database enters or
    /// leaves WAL mode. An index outlives its WAL, and what it still says about
    /// an earlier one is wrong for the next: stock SQLite takes the size of the
    /// database from it even without a frame. Backends without a shared index
    /// have nothing to do.
    fn publish_index_of_empty_wal<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    /// Run a checkpoint to transfer frames from the WAL to the database.
    ///
    /// Takes a `CheckpointPageWriter` that handles the actual page writes
    /// to the database file. The writer is typically provided by the pager.
    ///
    /// # Arguments
    ///
    /// * `cx` - Cancellation/deadline context
    /// * `mode` - Checkpoint mode (Passive, Full, Restart, Truncate)
    /// * `writer` - Writer to transfer pages to the database file
    /// * `backfilled_frames` - Number of frames already backfilled (for resume)
    /// * `oldest_reader_frame` - Frame index of oldest active reader (None if no readers)
    ///
    /// # Returns
    ///
    /// A `CheckpointResult` describing what was accomplished.
    fn checkpoint<'a>(
        &'a mut self,
        cx: &'a Cx,
        mode: CheckpointMode,
        writer: &'a mut dyn CheckpointPageWriter,
        backfilled_frames: u32,
        oldest_reader_frame: Option<u32>,
    ) -> WalFuture<'a, CheckpointResult>;

    /// Explicitly close the WAL file handle (and any cached companion handles)
    /// owned by this backend during pager/connection teardown.
    ///
    /// Implementations should be idempotent. Backends without an explicit VFS
    /// file handle keep the default no-op implementation.
    fn close(&mut self, _cx: &Cx) -> Result<()> {
        Ok(())
    }
}

/// Borrowed frame descriptor used for WAL batch appends.
#[derive(Debug, Clone, Copy)]
pub struct WalFrameRef<'a> {
    /// Database page number this frame writes.
    pub page_number: u32,
    /// Page data for the frame. Must be exactly `page_size` bytes.
    pub page_data: &'a [u8],
    /// Database size in pages for commit frames, or 0 for non-commit frames.
    pub db_size_if_commit: u32,
}

/// Metadata describing one frame within a prepared WAL batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PreparedWalFrameMeta {
    /// Database page number this frame writes.
    pub page_number: u32,
    /// Database size in pages for commit frames, or 0 for non-commit frames.
    pub db_size_if_commit: u32,
}

/// Affine checksum transform for one prepared WAL frame.
///
/// Alias the canonical WAL transform type so prepared batches can flow through
/// finalize/append paths without a per-frame transform copy.
pub type PreparedWalChecksumTransform = WalChecksumTransform;

/// Rolling-checksum seed/result captured for a prepared WAL batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PreparedWalChecksumSeed {
    /// First checksum word.
    pub s1: u32,
    /// Second checksum word.
    pub s2: u32,
}

/// Live WAL state that a prepared batch was finalized against.
///
/// This lets the append path cheaply decide whether a pre-lock finalize pass
/// is still valid once the serialized publish window opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PreparedWalFinalizationState {
    /// WAL checkpoint sequence for the generation being appended to.
    pub checkpoint_seq: u32,
    /// WAL salt1 for the generation being appended to.
    pub salt1: u32,
    /// WAL salt2 for the generation being appended to.
    pub salt2: u32,
    /// Frame index where this batch expects to start appending.
    pub start_frame_index: usize,
    /// Rolling checksum seed seen before finalizing this batch.
    pub seed: PreparedWalChecksumSeed,
}

/// Owned WAL batch representation that can be prepared before append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedWalFrameBatch {
    /// Byte width of each serialized frame record.
    pub frame_size: usize,
    /// Offset of the page payload inside each serialized frame record.
    pub page_data_offset: usize,
    /// Whether checksum words use big-endian encoding for transform derivation.
    pub big_endian_checksum: bool,
    /// Per-frame metadata in order.
    pub frame_metas: Vec<PreparedWalFrameMeta>,
    /// Per-frame checksum transforms in order.
    pub checksum_transforms: Vec<PreparedWalChecksumTransform>,
    /// Serialized frame bytes in order.
    pub frame_bytes: Vec<u8>,
    /// Offset of the last commit frame inside this batch, if any.
    pub last_commit_frame_offset: Option<usize>,
    /// WAL state that `frame_bytes` were last finalized against.
    pub finalized_for: Option<PreparedWalFinalizationState>,
    /// Final running checksum after the last finalize pass.
    pub finalized_running_checksum: Option<PreparedWalChecksumSeed>,
}

impl PreparedWalFrameBatch {
    /// Number of frames carried by this batch.
    #[must_use]
    pub fn frame_count(&self) -> usize {
        self.frame_metas.len()
    }

    /// Page size carried by each prepared frame.
    #[must_use]
    pub fn page_size(&self) -> usize {
        self.frame_size.saturating_sub(self.page_data_offset)
    }

    /// Borrow this batch as pager-facing frame refs.
    #[must_use]
    pub fn frame_refs(&self) -> Vec<WalFrameRef<'_>> {
        self.frame_metas
            .iter()
            .enumerate()
            .map(|(index, meta)| {
                let frame_start = index * self.frame_size;
                let page_start = frame_start + self.page_data_offset;
                let page_end = frame_start + self.frame_size;
                WalFrameRef {
                    page_number: meta.page_number,
                    page_data: &self.frame_bytes[page_start..page_end],
                    db_size_if_commit: meta.db_size_if_commit,
                }
            })
            .collect()
    }

    /// Borrow the page payload for a prepared frame.
    #[must_use]
    pub fn page_data(&self, index: usize) -> &[u8] {
        let frame_start = index * self.frame_size;
        let page_start = frame_start + self.page_data_offset;
        let page_end = frame_start + self.frame_size;
        &self.frame_bytes[page_start..page_end]
    }

    /// Borrow the full serialized frame record at `index`.
    #[must_use]
    pub fn frame_slice(&self, index: usize) -> &[u8] {
        let frame_start = index * self.frame_size;
        let frame_end = frame_start + self.frame_size;
        &self.frame_bytes[frame_start..frame_end]
    }

    /// Update the commit-marker db-size for one frame and clear stale finalize state.
    pub fn set_db_size_if_commit(&mut self, index: usize, db_size_if_commit: u32) {
        self.frame_metas[index].db_size_if_commit = db_size_if_commit;
        let frame_start = index * self.frame_size;
        let db_size_offset = frame_start + 4;
        self.frame_bytes[db_size_offset..db_size_offset + 4]
            .copy_from_slice(&db_size_if_commit.to_be_bytes());
        self.finalized_for = None;
        self.finalized_running_checksum = None;
    }

    /// Recompute checksum transforms after header-level metadata changes.
    pub fn recompute_checksum_transforms(&mut self) -> Result<()> {
        let page_size = self.page_size();
        self.checksum_transforms = (0..self.frame_count())
            .map(|index| {
                WalChecksumTransform::for_wal_frame(
                    self.frame_slice(index),
                    page_size,
                    self.big_endian_checksum,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        self.finalized_for = None;
        self.finalized_running_checksum = None;
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Transaction mode
// ---------------------------------------------------------------------------

/// How a transaction should be opened.
///
/// Matches SQLite's `BEGIN [DEFERRED|IMMEDIATE|EXCLUSIVE]` semantics
/// adapted for MVCC.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum TransactionMode {
    /// Deferred: starts as read-only, upgrades to writer on first write.
    /// This is the default mode.
    #[default]
    Deferred,
    /// Immediate: acquires write intent at `BEGIN` time. Corresponds to
    /// `BEGIN IMMEDIATE` in SQLite. Under MVCC this takes a reservation
    /// on the serialized writer token.
    Immediate,
    /// Exclusive: like Immediate but also prevents new readers from
    /// starting. Used for schema changes and `VACUUM`.
    Exclusive,
    /// Concurrent: `BEGIN CONCURRENT` mode.
    ///
    /// This is the MVCC concurrent-writer entry point from the SQL layer.
    /// Pager implementations may initially map it to deferred semantics,
    /// but must preserve the mode so upper layers can engage concurrent
    /// conflict detection/commit paths.
    Concurrent,
    /// Read-only: the transaction will never write. The pager can skip
    /// SSI bookkeeping and use a lightweight snapshot.
    ReadOnly,
}

// ---------------------------------------------------------------------------
// MvccPager — primary storage interface
// ---------------------------------------------------------------------------

/// The MVCC-aware page-level storage interface.
///
/// This is the primary interface consumed by the B-tree layer and VDBE.
/// It supports multiple concurrent transactions from different threads,
/// with internal locking (version store `RwLock`, lock table `Mutex`).
///
/// The pager outlives all transactions it creates (via `Arc`).
///
/// # Cx Everywhere
///
/// Every method that touches I/O, acquires locks, or could block accepts
/// `&Cx` for cancellation and deadline propagation (§9 cross-cutting rule).
///
/// # Sealed
///
/// This trait is sealed — only this crate can implement it.
pub trait MvccPager: sealed::Sealed + Send + Sync {
    /// The transaction handle type produced by this pager.
    type Txn: TransactionHandle;

    /// Begin a new transaction.
    ///
    /// Returns a [`TransactionHandle`] that provides page-level access
    /// within the transaction's snapshot. The handle is `Send` so it
    /// can be moved to another thread if needed.
    fn begin<'a>(
        &'a self,
        cx: &'a Cx,
        mode: TransactionMode,
    ) -> impl Future<Output = Result<Self::Txn>> + 'a;

    /// Return the current journal mode.
    fn journal_mode(&self) -> JournalMode;

    /// Whether this pager was opened read-only.
    fn is_readonly(&self) -> bool;

    /// Whether this pager was opened `immutable=1` (bd-j2dtf): read-only,
    /// lock-free, and reading the main file alone, never a `-wal`.
    fn is_immutable(&self) -> bool {
        false
    }

    /// Switch the journal mode.
    ///
    /// Switching from `Delete` to `Wal` requires providing a [`WalBackend`]
    /// via [`set_wal_backend`](Self::set_wal_backend) first; otherwise the
    /// call returns `FrankenError::Unsupported`.
    ///
    /// Returns the mode that is actually in effect after the call.
    fn set_journal_mode<'a>(
        &'a self,
        cx: &'a Cx,
        mode: JournalMode,
    ) -> impl Future<Output = Result<JournalMode>> + 'a;

    /// Install a WAL backend for WAL-mode operation.
    ///
    /// The backend is consumed and stored internally. It must be set before
    /// calling `set_journal_mode(Wal)`.
    fn set_wal_backend(&self, backend: Box<dyn WalBackend>) -> Result<()>;

    /// Set the post-commit rollback-journal cleanup strategy (bd-sw2k5), which
    /// selects the `PRAGMA journal_mode` behavior among the non-WAL modes
    /// (delete / truncate / persist). Has no effect while in WAL mode.
    fn set_rollback_cleanup(&self, cleanup: RollbackCleanup) -> Result<()>;
}

// ---------------------------------------------------------------------------
// TransactionHandle
// ---------------------------------------------------------------------------

/// Pager-owned state of one physical commit attempt.
///
/// `Result<()>` alone cannot distinguish a failure before WAL acceptance from
/// an error observed after the commit marker became durable. Upper layers must
/// only run rollback semantics for [`NotCommitted`](Self::NotCommitted);
/// every other nonterminal state retains a commit obligation that must be
/// reconciled by settling the same attempt, without starting another write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PagerCommitState {
    /// No physical commit is pending and rollback is still permitted.
    NotCommitted,
    /// Physical I/O may have started, but the exact WAL verdict is not final.
    InDoubt,
    /// Durability is authorized; pager publication/finalization remains.
    DurableNeedsPublication,
    /// Pager durability and publication are terminally committed.
    Committed,
}

impl PagerCommitState {
    /// Whether rollback must not interpret the current attempt as uncommitted.
    #[must_use]
    pub const fn retains_commit_obligation(self) -> bool {
        !matches!(self, Self::NotCommitted)
    }
}

/// A handle to an active MVCC transaction.
///
/// Provides page-level read/write access scoped to the transaction's
/// snapshot. Dropping a handle without calling [`commit`](Self::commit)
/// implicitly rolls back.
///
/// # Page resolution chain
///
/// `get_page` resolves through: write-set → version chain → disk.
/// SSI `WitnessKey` tracking records which pages were read.
///
/// # Sealed
///
/// This trait is sealed — only this crate can implement it.
pub trait TransactionHandle: sealed::Sealed + Send {
    /// Scrubbing policy for subsequent mutations on this handle.
    /// Read-only snapshot handles need no policy and retain the default.
    fn secure_delete_mode(&self) -> SecureDeleteMode {
        SecureDeleteMode::Off
    }

    /// Apply the connection-local policy without changing shared pager state.
    /// Like SQLite's PRAGMA, this setting is not undone by a savepoint rollback.
    fn set_secure_delete_mode(&mut self, _mode: SecureDeleteMode) {}

    /// Apply the connection-local `PRAGMA max_page_count` ceiling to this
    /// transaction handle without mutating shared pager state (bd-ssgi3).
    fn set_max_page_count(&mut self, _max_page_count: u32) {}

    /// bd-atttx: refuse this transaction's first write with `BusySnapshot`
    /// when a peer committed after its snapshot, as stock's
    /// `sqlite3WalBeginWriteTransaction` does, instead of letting it write on
    /// the old snapshot and finding the conflict at COMMIT. For an attached
    /// database's transaction that began with a read: its COMMIT runs after
    /// the main database's, so a refusal there would leave the transaction
    /// half committed.
    fn refuse_stale_snapshot_at_first_write(&mut self) {}

    /// Remember that a freed page's contents were already cleared by its
    /// B-tree owner. FAST preserves that clearing if the page becomes a
    /// freelist trunk, without writing it when it remains a freelist leaf.
    fn note_freed_page_zeroed(&mut self, _page_no: PageNumber) {}

    /// Read a page, resolving through the MVCC version chain.
    ///
    /// Resolution order: local write-set → version chain → on-disk.
    /// Records the read in SSI witness tracking for conflict detection
    /// at commit time.
    fn get_page<'a>(
        &'a self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a;

    /// The answer [`Self::get_page`] gives for `page_no` when it needs no
    /// shared state and no storage read: the transaction's own staged image,
    /// an image it already read in this transaction, a rolled-back
    /// allocation's zeros, or the error `get_page` raises from that same state
    /// (bd-w4pr1.13.18). `None` means only a read of shared state can answer.
    /// It is synchronous, so a caller holding a resident page skips the read
    /// future.
    ///
    /// The default answers `None` for every page.
    fn get_resident_page(&self, _cx: &Cx, _page_no: PageNumber) -> Option<Result<PageData>> {
        None
    }

    /// Synchronous read through the transaction's own resident state first,
    /// then any already-published or in-memory cached snapshot page, without
    /// awaiting (`bd-ih8ak` Lever 4 v3).
    ///
    /// Unlike [`Self::get_resident_page`], which intentionally consults only
    /// this transaction's own state, this helper may also answer from the
    /// pager's lock-free published page plane, shared page cache, or pinned
    /// in-memory WAL frame cache when snapshot invariants hold, populating
    /// the transaction's local read cache just like [`Self::get_page`]. A page
    /// none of them holds may be read from the database file here, where
    /// [`Self::get_page`] would block on the same read (bd-05xlf).
    /// `None` means the caller must fall back to [`Self::get_nonresident_page`]
    /// or [`Self::get_page`] (resident checks already passed).
    fn try_get_published_or_cached_page_sync(
        &self,
        cx: &Cx,
        page_no: PageNumber,
    ) -> Option<Result<PageData>> {
        self.get_resident_page(cx, page_no)
    }

    /// Synchronously borrow the bytes of an already-resident page (staged
    /// write-set, transaction read cache, published page plane, or shared
    /// cache) without allocating a published `Arc<[u8]>` clone for a
    /// pool-backed staged buffer (`bd-ih8ak` Lever 5).
    fn try_visit_resident_page_bytes_sync(
        &self,
        cx: &Cx,
        page_no: PageNumber,
        visitor: &mut dyn FnMut(&[u8]),
    ) -> Option<Result<()>> {
        match self.try_get_published_or_cached_page_sync(cx, page_no)? {
            Ok(page) => {
                visitor(page.as_bytes());
                Some(Ok(()))
            }
            Err(err) => Some(Err(err)),
        }
    }

    /// [`Self::get_page`] for a caller that [`Self::get_resident_page`] has
    /// just answered `None` for the same page, with nothing run on this handle
    /// in between: an implementation may skip the checks that answer already
    /// made. The default is `get_page` itself.
    fn get_nonresident_page<'a>(
        &'a self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a {
        self.get_page(cx, page_no)
    }

    /// Hint that `page_no` is likely to be read soon.
    ///
    /// Implementations should keep this best-effort and non-blocking. It is
    /// purely a latency-hiding hint and must not affect correctness.
    fn prefetch_page_hint(&self, _cx: &Cx, _page_no: PageNumber) {}

    /// Drop a just-freed page's buffer from the shared page cache.
    ///
    /// Default is a no-op. Pager-backed transactions override it to evict the
    /// buffer so the bounded DROP teardown path (bd-pirr5, GH#371) releases each
    /// freed page's memory instead of retaining the whole b-tree in the pool.
    /// The page is already on the freelist and re-read fresh if it is
    /// re-allocated, so this only bounds resident memory and never affects
    /// correctness.
    fn forget_cached_page(&self, _page_no: PageNumber) {}

    /// Write a page within this transaction.
    ///
    /// Acquires a page-level lock and records the write for SSI
    /// validation at commit time.
    fn write_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: &'a [u8],
    ) -> impl Future<Output = Result<()>> + 'a;

    /// Write owned page data within this transaction.
    ///
    /// The default implementation borrows the page bytes, but implementations
    /// can override this to adopt owned buffers without another copy.
    fn write_page_data<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: PageData,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move { self.write_page(cx, page_no, data.as_bytes()).await }
    }

    /// Synchronous fast path for [`Self::write_page_data`] when the transaction
    /// can upgrade/stage without awaiting (`bd-ih8ak` Lever 4 v2).
    ///
    /// Returns `Ok(None)` when the write was staged synchronously, or
    /// `Ok(Some(data))` to decline cleanly without mutating transaction state
    /// so the caller can fall back to async [`Self::write_page_data`].
    fn try_write_page_data_sync(
        &mut self,
        _cx: &Cx,
        _page_no: PageNumber,
        data: PageData,
    ) -> Result<Option<PageData>> {
        Ok(Some(data))
    }

    /// Stage an already-resident page directly into a pool-backed write-set
    /// buffer (or mutate an existing staged page in place) and invoke `mutate`
    /// on its mutable bytes synchronously (`bd-ih8ak` Lever 5).
    ///
    /// Eliminates `PageData::as_bytes_mut` copy-on-write heap allocation and
    /// post-commit `StagedPage::into_cache_buf` re-copying. Returns `Ok(true)`
    /// on success or `Ok(false)` with no state mutation when declined.
    fn try_stage_resident_page_and_mutate_sync(
        &mut self,
        _cx: &Cx,
        _page_no: PageNumber,
        _mutate: &mut dyn FnMut(&mut [u8]),
    ) -> Result<bool> {
        Ok(false)
    }

    /// Like [`Self::try_stage_resident_page_and_mutate_sync`], but validates
    /// the resident source bytes via `check` BEFORE staging or copying
    /// (`bd-ih8ak` Lever 5 v11). Returns `Ok(false)` with zero mutation when
    /// `check` declines.
    fn try_stage_resident_page_and_mutate_checked_sync(
        &mut self,
        _cx: &Cx,
        _page_no: PageNumber,
        _check: &mut dyn FnMut(&[u8]) -> bool,
        _mutate: &mut dyn FnMut(&mut [u8]),
    ) -> Result<bool> {
        Ok(false)
    }

    /// Mutate an already-staged page's raw bytes in place without requiring an
    /// `Owned(PageData)` backing (`bd-ih8ak` Lever 5).
    ///
    /// Returns `true` only if the page was staged and `mutate` returned `true`.
    fn try_mutate_staged_page_bytes_sync(
        &mut self,
        _page_no: PageNumber,
        _mutate: &mut dyn FnMut(&mut [u8]) -> bool,
    ) -> bool {
        false
    }

    /// Temporarily take ownership of an unpublished staged page image.
    ///
    /// This exists for hot B-tree append paths that want to mutate the
    /// transaction's authoritative staged page without cloning a separate
    /// compatibility copy first. Implementations may return `None` when the
    /// staged page is unavailable or has already been published for read reuse.
    fn try_take_staged_page_data(&mut self, _page_no: PageNumber) -> Option<PageData> {
        None
    }

    /// Mutate an unpublished staged page image in place.
    ///
    /// This is the cheapest hot-path option for repeated right-edge writes:
    /// the transaction already owns the authoritative staged page, so callers
    /// can patch it without removing and re-inserting the page in the write-set.
    fn try_mutate_staged_page_data(
        &mut self,
        _page_no: PageNumber,
        _f: &mut dyn FnMut(&mut PageData),
    ) -> bool {
        false
    }

    /// Return the image token of an unpublished staged page currently held in
    /// the transaction's write set without publishing or cloning its bytes.
    fn staged_page_image_token(&self, _page_no: PageNumber) -> Option<u64> {
        None
    }

    /// Monotonic counter incremented on every transaction-local page mutation
    /// (`write_page*`, `try_mutate_staged_page_data`, `try_take_staged_page_data`,
    /// `allocate_page`, `free_page`, savepoint rollback, rollback, commit reset).
    /// Returns `None` when the handle does not track mutation epochs.
    fn write_epoch(&self) -> Option<u64> {
        None
    }

    /// Restore a page image previously taken with `try_take_staged_page_data`.
    ///
    /// The default implementation routes through `write_page_data`, which is
    /// correct but may copy. Implementations can override this to restore the
    /// staged page without extra allocation.
    fn restore_staged_page_data<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: PageData,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move { self.write_page_data(cx, page_no, data).await }
    }

    /// Allocate a new page and return its page number.
    ///
    /// Searches the freelist first, then extends the database file.
    fn allocate_page<'a>(&'a mut self, cx: &'a Cx)
    -> impl Future<Output = Result<PageNumber>> + 'a;

    /// Free a page, returning it to the freelist.
    fn free_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a;

    /// Commit this transaction.
    ///
    /// Performs SSI validation, First-Committer-Wins check, merge ladder,
    /// WAL append, and version publish. Returns `SQLITE_BUSY_SNAPSHOT`
    /// (via `FrankenError::Busy`) on serialization failure.
    fn commit<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a;

    /// Attempt a synchronous uncontended commit on the sole-writer steady-state
    /// WAL fast path (`bd-ih8ak` Lever 5 v7), or the exit of a transaction
    /// that never wrote (bd-05xlf).
    ///
    /// Returns `None` with zero durable or transaction state mutation whenever
    /// contention, database growth, freelist metadata changes, peer commits,
    /// recovery, or fault injection require the full asynchronous
    /// [`Self::commit`] path.
    fn try_commit_sync(&mut self, _cx: &Cx) -> Option<Result<()>> {
        None
    }

    /// Return the pager-owned physical commit state for this exact handle.
    ///
    /// Implementations must keep this state monotonic once durability is
    /// authorized: cancellation or a later local error cannot turn
    /// `DurableNeedsPublication` back into `NotCommitted`.
    fn pager_commit_state(&self) -> PagerCommitState {
        PagerCommitState::NotCommitted
    }

    /// Settle an existing physical commit attempt without starting a new one.
    ///
    /// A `NotCommitted` result permits rollback; it does not commit restored
    /// dirty pages. Authorized durability must finish publication, and pending
    /// I/O must retain its recovery ownership. The default only reports state
    /// for handles without asynchronous physical recovery.
    fn settle_commit<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> impl Future<Output = Result<PagerCommitState>> + 'a {
        async move { Ok(self.pager_commit_state()) }
    }

    /// Commit dirty pages and reset for immediate reuse without destroying
    /// the transaction handle.
    ///
    /// This is a performance optimization for `:memory:` autocommit: instead
    /// of commit + destroy + begin, we commit the write set and clear it for
    /// the next statement while keeping the transaction alive.  The pager's
    /// `writer_active` and `active_transactions` state remain set, avoiding
    /// a full begin/commit ceremony on the next statement.
    ///
    /// Returns `Ok(true)` if the transaction was retained and can be reused.
    /// Returns `Ok(false)` if retention is not supported (falls back to
    /// regular commit semantics — the caller should treat the transaction
    /// as finished).
    ///
    /// Default implementation falls back to regular `commit`.
    fn commit_and_retain<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<bool>> + 'a {
        async move {
            self.commit(cx).await?;
            Ok(false)
        }
    }

    /// Whether this transaction has been upgraded to a writer.
    ///
    /// Read-only and deferred transactions that never dirtied a page must
    /// return `false` so upper layers do not synthesize commit sequences for
    /// no-op commits.
    fn is_writer(&self) -> bool;

    /// Whether this transaction still has net page changes to publish.
    ///
    /// This can become `false` again after `ROLLBACK TO` discards all pending
    /// writes, even if the transaction had previously upgraded to writer mode.
    fn has_pending_writes(&self) -> bool;

    /// A reader of this transaction's committed snapshot that other threads
    /// can share while the transaction lives (bd-w4pr1.13.11).
    ///
    /// Offered only for a read-only transaction that has written nothing and
    /// whose every page read resolves through one immutable committed
    /// snapshot; `None`, the default, otherwise. Readers expire with
    /// `BusySnapshot` when the transaction starts committing, rolling back,
    /// upgrading to a writer, or is dropped. Reads that race expiry are also
    /// refused. Join worker threads before ending the transaction to receive
    /// their results rather than an expired-snapshot error.
    fn snapshot_page_reader(&self) -> Option<crate::snapshot_reader::SnapshotPageReader> {
        None
    }

    /// A reader of this transaction's committed snapshot, offered as well
    /// once the transaction has written (bd-w4pr1.13.11.4).
    ///
    /// It refuses, with `BusySnapshot`, page 1 and every page the
    /// transaction has changed, freed, allocated or rolled back when the
    /// reader is made, so each page it does serve is the image the
    /// transaction itself reads. The refused set is fixed then: the caller
    /// must finish every read before the transaction changes another page.
    /// Reads are not recorded for conflict detection, so the caller must
    /// also know the transaction's commit fails if a peer commits after it
    /// began (a schema change). Readers expire as
    /// [`Self::snapshot_page_reader`]'s do. `None`, the default, when the
    /// transaction cannot tell which pages it changed.
    fn snapshot_page_reader_refusing_own_writes(
        &self,
    ) -> Option<crate::snapshot_reader::SnapshotPageReader> {
        None
    }

    /// Visible commit sequence bound to this transaction's current snapshot.
    ///
    /// Pager-backed transactions can expose this so upper layers reuse the
    /// transaction's own visibility boundary instead of re-binding against the
    /// global published plane mid-transaction.
    fn published_visible_commit_seq_hint(&self) -> Option<fsqlite_types::CommitSeq> {
        None
    }

    /// The commit sequence the pager assigned to this handle's own commit,
    /// once that commit is durable (bd-i0tn6).
    ///
    /// This is the commit's identity, not the published visibility horizon:
    /// a group-commit certificate publishes every member at its high-water
    /// sequence, and later commits can publish on top before the caller
    /// reads it. `None` until the commit is durable, and for handles that do
    /// not number their own commits.
    fn committed_commit_seq(&self) -> Option<fsqlite_types::CommitSeq> {
        None
    }

    /// Return the full set of pages this transaction would mutate if it
    /// committed right now, including commit-time metadata synthesis such as
    /// freelist trunk rewrites.
    fn pending_commit_pages(&self) -> Result<Vec<PageNumber>> {
        Ok(Vec::new())
    }

    /// Return the subset of pending commit pages that must participate in
    /// MVCC conflict tracking for concurrent commit planning.
    ///
    /// Pager-backed implementations may exclude commit-time-only synthetic
    /// metadata pages here when those bytes are reconciled under a serialized
    /// commit critical section and therefore do not represent true
    /// user-visible overlap.
    fn pending_conflict_pages(&self) -> Result<Vec<PageNumber>> {
        self.pending_commit_pages()
    }

    /// Lock-free conservative conflict estimate for commit planning
    /// (bd-3qeu9.4).
    ///
    /// Implementations whose commits can mutate pages outside their explicit
    /// write set (for example, freed pages or freelist metadata) must override
    /// this method with a correctness-preserving superset. A shared metadata
    /// page may be used as the conflict token when enumerating every synthesized
    /// metadata page would require the pager-inner lock. The default is suitable
    /// only for implementations whose entire mutation surface is represented by
    /// `write_set_page_numbers()`.
    ///
    /// This avoids a redundant pager-inner lock acquisition on the commit hot
    /// path. The precise set remains available via `pending_conflict_pages()`
    /// when callers need exact commit-time page synthesis.
    fn pending_conflict_pages_conservative(&self) -> Vec<PageNumber> {
        self.write_set_page_numbers()
    }

    /// Populate `out` with the exact same sorted, deduplicated conflict surface
    /// as [`Self::pending_conflict_pages_conservative`] without heap allocation
    /// for small write sets (`bd-ih8ak` Lever 5 v2).
    fn fill_pending_conflict_pages_conservative(
        &self,
        out: &mut smallvec::SmallVec<[PageNumber; 8]>,
    ) {
        out.clear();
        out.extend(self.pending_conflict_pages_conservative());
    }

    /// Sorted page numbers in the current write set, without locking.
    /// Default returns empty; pager-backed implementations override.
    fn write_set_page_numbers(&self) -> Vec<PageNumber> {
        Vec::new()
    }

    /// Return a copy of the transaction's currently staged dirty bytes for
    /// `page_no`, if present in the write set (GH#548).
    fn staged_write_page_bytes(&self, _page_no: PageNumber) -> Option<Vec<u8>> {
        None
    }

    /// Return a copy of the immutable begin-time snapshot image for `page_no`
    /// if retained by the transaction's read cache (GH#548).
    fn snapshot_base_page_bytes(&self, _page_no: PageNumber) -> Option<Vec<u8>> {
        None
    }

    /// Read the latest committed image for `page_no` (consulting the WAL
    /// beyond this transaction's pinned snapshot, then falling back to the
    /// main database file) without modifying this transaction's snapshot
    /// (GH#548).
    fn read_latest_committed_page_bytes<'a>(
        &'a self,
        _cx: &'a Cx,
        _page_no: PageNumber,
    ) -> impl Future<Output = Result<Option<Vec<u8>>>> + 'a {
        std::future::ready(Ok(None))
    }

    /// Replace a staged dirty page in the write set with a safely merged page
    /// image and record the exact committed peer image that the merge was
    /// computed against for append-gate CAS validation (GH#548).
    fn apply_safe_merged_page(
        &mut self,
        _page_no: PageNumber,
        _merged_bytes: Vec<u8>,
        _committed_base_bytes: Vec<u8>,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Conservative check for whether this transaction has allocated or freed
    /// any database pages (used by the safe merge ladder to refuse structural
    /// / split / overflow-churn merges).
    fn has_allocated_or_freed_pages(&self) -> bool {
        true
    }

    /// Whether a cached page image may be stale because of transaction-local
    /// writes, frees, savepoint rollback, or a pending recovery barrier.
    ///
    /// This is a page-visibility query, independent of MVCC conflict tracking.
    /// A `false` result permits a B-tree cursor to reuse its cached image
    /// without calling `get_page`. Implementations without precise dirty-page
    /// information must retain the conservative default.
    fn is_page_dirty(&self, _page_no: PageNumber) -> bool {
        true
    }

    /// Whether page 1 is currently part of this transaction's pending commit
    /// surface, including commit-time allocator/header synthesis.
    fn page_one_in_pending_commit_surface(&self) -> Result<bool> {
        Ok(self.pending_commit_pages()?.contains(&PageNumber::ONE))
    }

    /// Returns the transaction's effective database page size.
    ///
    /// Real pager-backed transactions override this so upper layers can
    /// normalize owned page buffers before staging them in MVCC state.
    fn page_size(&self) -> PageSize {
        PageSize::default()
    }

    /// Whether calling [`allocate_page`](Self::allocate_page) right now must
    /// add page 1 to the MVCC conflict surface before the underlying allocator
    /// state changes.
    ///
    /// Real pager-backed transactions override this with exact allocator
    /// semantics so upper layers can avoid false page-1 conflicts on net-zero
    /// allocator churn or commit-time-only metadata updates. The default
    /// remains conservative.
    fn allocate_page_requires_page_one_conflict_tracking(&self) -> Result<bool> {
        Ok(true)
    }

    /// Whether calling [`free_page`](Self::free_page) for `page_no` right now
    /// must add page 1 to the MVCC conflict surface before the underlying
    /// allocator state changes.
    ///
    /// Real pager-backed transactions override this with exact allocator
    /// semantics so upper layers can avoid false page-1 conflicts on net-zero
    /// allocator churn or commit-time-only metadata updates. The default
    /// remains conservative.
    fn free_page_requires_page_one_conflict_tracking(&self, _page_no: PageNumber) -> Result<bool> {
        Ok(true)
    }

    /// Whether calling [`write_page`](Self::write_page) or
    /// [`write_page_data`](Self::write_page_data) for `page_no` right now must
    /// add page 1 to the MVCC conflict surface before the underlying page
    /// state changes.
    ///
    /// Real pager-backed transactions override this with exact growth
    /// semantics so upper layers can defer page-1 tracking until a newly
    /// allocated high page actually becomes part of the pending commit
    /// surface. The default remains conservative.
    fn write_page_requires_page_one_conflict_tracking(&self, _page_no: PageNumber) -> Result<bool> {
        Ok(true)
    }

    /// Effective `PRAGMA auto_vacuum` mode active for this transaction (bd-1q134).
    fn auto_vacuum_mode(&self) -> fsqlite_types::AutoVacuumMode {
        fsqlite_types::AutoVacuumMode::None
    }

    /// Current `largest_root_page` header value for this transaction (0 when
    /// `auto_vacuum = NONE`).
    fn largest_root_page(&self) -> u32 {
        0
    }

    /// Returns `Some((usable_size, full_page_size))` when pointer-map maintenance
    /// is active for this transaction, or `None` when `auto_vacuum = NONE`.
    fn pointer_map_page_sizes(&self) -> Option<(u32, u32)> {
        None
    }

    /// Whether this transaction is the only write-capable same-process
    /// admission on its database file: no other transaction that can write,
    /// no opener, no maintenance. Read-only transactions beside it do not
    /// count, since they never commit (bd-dc6a3).
    ///
    /// Conservative default is `false` so test/mock transactions never widen
    /// structural write sets onto sibling pages when peers might exist.
    fn is_sole_writing_transaction(&self) -> bool {
        false
    }

    /// bd-mh7cs: whether [`try_commit_sync`](Self::try_commit_sync) may take
    /// this commit although another write-capable transaction of this process
    /// is open on its file: there is only one (from two on, commits share
    /// group flushes instead), the commit does not sync, and this process's
    /// last commit left a size and certificate it can follow. A cheap
    /// pre-check that lets a caller skip planning for a synchronous attempt
    /// that would only give up; under the append gate that attempt proves the
    /// rest, that every commit since this transaction's BEGIN is this
    /// process's and touched nothing it read or writes.
    fn sync_commit_may_run_beside_siblings(&self) -> bool {
        false
    }

    /// bd-emim5 (b) step 1: whether `page_no`, which
    /// [`allocate_page`](Self::allocate_page) has just returned, is a fresh
    /// end-of-file page private to this transaction until it commits.
    ///
    /// Such a page lies above every page this transaction can see, so no peer
    /// holds it as a committed page; a peer can only hold the same number as
    /// its own fresh page, in its own pager. The engine writes and frees it
    /// without the in-process page lock; COMMIT still tracks and locks every
    /// page it writes or frees. A page reused from any freelist is a committed
    /// page and is never private. The conservative default is `false`.
    fn allocated_page_is_private_eof(&self, _page_no: PageNumber) -> bool {
        false
    }

    /// Whether `page_no` is currently in this transaction's freed-page set
    /// (automatically restored across savepoint rollbacks).
    #[inline]
    fn has_freed_pages(&self) -> bool {
        true
    }

    fn is_page_freed(&self, _page_no: PageNumber) -> bool {
        false
    }

    /// bd-emim5 (b) step 2: `page_no` was just written as a raw page (an
    /// overflow page; see the b-tree `PageWriter::write_raw_page_data`), not
    /// as a b-tree page. A transaction whose fresh pages may be renumbered at
    /// commit keeps the set, so the relocator parses each written page as what
    /// it is. The default records nothing.
    fn note_raw_page_write(&mut self, _page_no: PageNumber) {}

    /// Update transaction-local auto-vacuum mode and `largest_root_page`
    /// (e.g. when initializing an empty database, toggling `FULL <-> INCREMENTAL`,
    /// or packing/compacting root pages).
    fn set_auto_vacuum_state(
        &mut self,
        _mode: fsqlite_types::AutoVacuumMode,
        _largest_root_page: u32,
    ) {
    }

    /// Read the 5-byte pointer-map entry for `child_page` when pointer maps are enabled.
    fn read_ptrmap_entry<'a>(
        &'a self,
        _cx: &'a Cx,
        _child_page: PageNumber,
    ) -> impl Future<Output = Result<fsqlite_types::PtrMapEntry>> + 'a {
        async { Err(FrankenError::Unsupported) }
    }

    /// Write the 5-byte pointer-map entry for `child_page` when pointer maps are enabled.
    fn write_ptrmap_entry<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _child_page: PageNumber,
        _entry: fsqlite_types::PtrMapEntry,
    ) -> impl Future<Output = Result<()>> + 'a {
        async { Ok(()) }
    }

    /// Ensure `ptrmap_page` is allocated and zero-initialized if not yet present.
    fn ensure_ptrmap_page_initialized<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _ptrmap_page: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a {
        async { Ok(()) }
    }

    /// Claim a specific free page number (from transaction-local `freed_pages`,
    /// the pager freelist or the allocations of a rollback) without allocating
    /// an arbitrary page. Returns `Ok(true)` if `page_no` was free and claimed,
    /// `Ok(false)` otherwise.
    fn claim_specific_free_page(&mut self, _page_no: PageNumber) -> Result<bool> {
        Ok(false)
    }

    /// Record an explicit auto-vacuum / incremental-vacuum truncation to
    /// `new_db_size` pages with the exact surviving freelist and relocated
    /// source pages (added to MVCC conflict tracking).
    fn apply_auto_vacuum_truncation(
        &mut self,
        _new_db_size: u32,
        _remaining_freelist: Vec<PageNumber>,
        _relocated_src_pages: &[PageNumber],
    ) -> Result<()> {
        Ok(())
    }

    /// Roll back this transaction, discarding the write-set.
    ///
    /// Rollback is infallible in the MVCC model (we simply discard the
    /// local write-set and release page locks), but returns `Result` for
    /// consistency with the trait surface.
    fn rollback<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a;

    /// Record a granular write witness for fine-grained SSI bookkeeping.
    ///
    /// Simple pager-backed transactions may ignore this, but concurrent MVCC
    /// implementations can override it to feed witness-plane validation.
    fn record_write_witness(&mut self, _cx: &Cx, _key: fsqlite_types::WitnessKey) {}

    /// Create a named savepoint, snapshotting the current write-set.
    ///
    /// Corresponds to SQL `SAVEPOINT name`. The snapshot captures the
    /// write-set and freed-pages state at this point so that
    /// [`rollback_to_savepoint`](Self::rollback_to_savepoint) can restore it.
    fn savepoint(&mut self, cx: &Cx, name: &str) -> Result<()>;

    /// Release (collapse) a named savepoint without rolling back.
    ///
    /// Corresponds to SQL `RELEASE name`. All changes since the savepoint
    /// are kept, and the savepoint is removed from the stack. Savepoints
    /// created after the named one are also released.
    fn release_savepoint(&mut self, cx: &Cx, name: &str) -> Result<()>;

    /// Roll back to a named savepoint, restoring the snapshotted state.
    ///
    /// Corresponds to SQL `ROLLBACK TO name`. The write-set and freed-pages
    /// are restored to their state at the time the savepoint was created.
    /// The savepoint itself is retained (it can be rolled back to again).
    /// Savepoints created after the named one are discarded.
    fn rollback_to_savepoint(&mut self, cx: &Cx, name: &str) -> Result<()>;
}

// ---------------------------------------------------------------------------
// CommitPageRelocator (bd-emim5 (b) step 2)
// ---------------------------------------------------------------------------

/// One page of a growing commit, as a [`CommitPageRelocator`] sees it.
#[derive(Debug)]
pub struct RelocationFrame<'a> {
    /// The page's number before relocation.
    pub page_number: u32,
    /// The full page image. The relocator rewrites page pointers in place.
    pub data: &'a mut [u8],
    /// Written as a raw (overflow) page rather than a b-tree page.
    pub raw: bool,
}

/// Renumbers a commit's fresh end-of-file pages (bd-emim5 (b) step 2).
///
/// A concurrent transaction allocates its new pages above the page count it
/// saw at BEGIN. When a peer has committed growth over the same numbers by the
/// time it commits, the pager moves every one of those pages by a constant
/// shift past the peer's pages, and asks the relocator to rewrite every
/// pointer to them. Only the commit's own pages can point to them: they did
/// not exist when its snapshot was taken.
///
/// The b-tree layer implements it (fsqlite-btree), which keeps page parsing
/// out of the pager; fsqlite-core installs it on each pager it opens. Without
/// one, the commit is refused as before relocation existed.
pub trait CommitPageRelocator: Send + Sync + std::fmt::Debug {
    /// Rewrite, in `frames`, every pointer to a page in
    /// `first_moved..=last_moved` to that page number plus `shift`.
    ///
    /// Every page in the range is one of `frames`. The relocator must refuse,
    /// changing no byte, unless it can parse every frame and finds each moved
    /// page referenced exactly once, by a pointer of its kind (a child pointer
    /// for a b-tree page, an overflow pointer for a raw page). A page no
    /// pointer names (a new table's root, which a schema record names) or one
    /// named twice makes the set unsafe to move. `usable_size` is the page size
    /// less the reserved bytes per page. The caller renames the frames.
    ///
    /// # Errors
    ///
    /// Returns the reason for a refusal; the commit is then refused.
    fn rewrite_moved_page_references(
        &self,
        frames: &mut [RelocationFrame<'_>],
        first_moved: u32,
        last_moved: u32,
        shift: u32,
        usable_size: u32,
    ) -> std::result::Result<(), String>;
}

// ---------------------------------------------------------------------------
// CheckpointPageWriter
// ---------------------------------------------------------------------------

/// A write-back interface used during WAL checkpointing.
///
/// This trait breaks the `pager ↔ wal` circular dependency: it is
/// defined here in `fsqlite-pager` but passed to `fsqlite-wal` at
/// runtime from `fsqlite-core`.
///
/// # Sealed
///
/// This trait is sealed — only this crate can implement it.
pub trait CheckpointPageWriter: sealed::Sealed + Send {
    /// Write a page directly to the database file (bypassing the cache).
    fn write_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: &'a [u8],
    ) -> WalFuture<'a, ()>;

    /// Write `data.len() / page_size` consecutive pages starting at
    /// `first_page`: a checkpoint copies a run of pages whose frames lie one
    /// after another in the WAL (bd-w4pr1.13.20.1). The default writes page by
    /// page through [`Self::write_page`].
    fn write_pages<'a>(
        &'a mut self,
        cx: &'a Cx,
        first_page: PageNumber,
        page_size: usize,
        data: &'a [u8],
    ) -> WalFuture<'a, ()> {
        Box::pin(async move {
            for (page, chunk) in (first_page.get()..).zip(data.chunks(page_size)) {
                let page_no = PageNumber::new(page).ok_or_else(|| FrankenError::OutOfRange {
                    what: "checkpoint page number".to_owned(),
                    value: page.to_string(),
                })?;
                self.write_page(cx, page_no, chunk).await?;
            }
            Ok(())
        })
    }

    /// Truncate the database file to `n_pages` pages.
    fn truncate<'a>(&'a mut self, cx: &'a Cx, n_pages: u32) -> WalFuture<'a, ()>;

    /// Sync the database file to stable storage.
    fn sync<'a>(&'a mut self, cx: &'a Cx) -> WalFuture<'a, ()>;

    /// Exact page-1 normalization receipt for checkpoint verification.
    /// Bytes 0..8 hold accepted/written page offsets 24..32, and bytes 8..12
    /// hold 92..96. Capture during checkpoint writes or normalization, never
    /// from the final verification read. `None` permits no page-byte changes.
    fn checkpoint_page1_header_patch(&self) -> Option<[u8; 12]> {
        None
    }

    /// Read the actual database page for post-backfill verification.
    /// Targets without readable storage may explicitly return `None`.
    fn read_page_if_supported<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_no: PageNumber,
        _buf: &'a mut [u8],
    ) -> WalFuture<'a, Option<usize>> {
        Box::pin(async { Ok(None) })
    }

    /// Read `buf.len() / page_size` consecutive database pages starting at
    /// `first_page` for the same verification, which reads back a run of
    /// pages at once (bd-w4pr1.13.20, lever N2). Returns the bytes read,
    /// which end at the first short page, or `None` when the writer cannot
    /// read back. The default reads page by page through
    /// [`Self::read_page_if_supported`].
    fn read_pages_if_supported<'a>(
        &'a mut self,
        cx: &'a Cx,
        first_page: PageNumber,
        page_size: usize,
        buf: &'a mut [u8],
    ) -> WalFuture<'a, Option<usize>> {
        Box::pin(async move {
            let mut read = 0;
            for (page, chunk) in (first_page.get()..).zip(buf.chunks_mut(page_size)) {
                let page_no = PageNumber::new(page).ok_or_else(|| FrankenError::OutOfRange {
                    what: "checkpoint read-back page number".to_owned(),
                    value: page.to_string(),
                })?;
                let Some(n) = self.read_page_if_supported(cx, page_no, chunk).await? else {
                    return Ok(None);
                };
                read += n;
                if n != chunk.len() {
                    break;
                }
            }
            Ok(Some(read))
        })
    }

    /// GH#399: take the cross-process gate that excludes every WAL reader
    /// pinned to the current generation while it is replaced by a
    /// RESTART/TRUNCATE reset. `Ok(false)` means a peer reader still pins the
    /// generation; the backend then keeps the WAL intact instead of resetting
    /// it. The default is the single-process behaviour (never blocked).
    fn acquire_wal_reset_gate<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, bool> {
        Box::pin(async { Ok(true) })
    }

    /// Release the gate taken by a successful [`Self::acquire_wal_reset_gate`].
    fn release_wal_reset_gate<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

// ---------------------------------------------------------------------------
// Exported test mocks (cross-crate)
// ---------------------------------------------------------------------------

/// Test/mock pager implementation exported for cross-crate tests.
#[derive(Debug, Default, Clone, Copy)]
pub struct MockMvccPager;

impl sealed::Sealed for MockMvccPager {}

impl MvccPager for MockMvccPager {
    type Txn = MockTransaction;

    fn begin<'a>(
        &'a self,
        _cx: &'a Cx,
        _mode: TransactionMode,
    ) -> impl Future<Output = Result<Self::Txn>> + 'a {
        async {
            Ok(MockTransaction {
                committed: false,
                next_page: 2,
                savepoint_names: Vec::new(),
                secure_delete_mode: SecureDeleteMode::Off,
            })
        }
    }

    fn journal_mode(&self) -> JournalMode {
        JournalMode::Delete
    }

    fn is_readonly(&self) -> bool {
        false
    }

    fn set_journal_mode<'a>(
        &'a self,
        _cx: &'a Cx,
        mode: JournalMode,
    ) -> impl Future<Output = Result<JournalMode>> + 'a {
        async move { Ok(mode) }
    }

    fn set_wal_backend(&self, _backend: Box<dyn WalBackend>) -> Result<()> {
        Ok(())
    }

    fn set_rollback_cleanup(&self, _cleanup: RollbackCleanup) -> Result<()> {
        Ok(())
    }
}

/// Test/mock transaction handle exported for cross-crate tests.
#[derive(Debug, Clone)]
pub struct MockTransaction {
    committed: bool,
    next_page: u32,
    savepoint_names: Vec<String>,
    secure_delete_mode: SecureDeleteMode,
}

impl sealed::Sealed for MockTransaction {}

impl TransactionHandle for MockTransaction {
    fn secure_delete_mode(&self) -> SecureDeleteMode {
        self.secure_delete_mode
    }

    fn set_secure_delete_mode(&mut self, mode: SecureDeleteMode) {
        self.secure_delete_mode = mode;
    }

    fn get_page<'a>(
        &'a self,
        _cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a {
        async move {
            let size = fsqlite_types::PageSize::default();
            let mut data = PageData::zeroed(size);
            data.as_bytes_mut()[..4].copy_from_slice(&page_no.get().to_le_bytes());
            Ok(data)
        }
    }

    fn write_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_no: PageNumber,
        _data: &'a [u8],
    ) -> impl Future<Output = Result<()>> + 'a {
        async { Ok(()) }
    }

    fn allocate_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> impl Future<Output = Result<PageNumber>> + 'a {
        async move {
            let page = PageNumber::new(self.next_page)
                .expect("mock allocator must always produce non-zero page numbers");
            self.next_page += 1;
            Ok(page)
        }
    }

    fn free_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_no: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a {
        async { Ok(()) }
    }

    fn commit<'a>(&'a mut self, _cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = true;
            Ok(())
        }
    }

    fn pager_commit_state(&self) -> PagerCommitState {
        if self.committed {
            PagerCommitState::Committed
        } else {
            PagerCommitState::NotCommitted
        }
    }

    fn is_writer(&self) -> bool {
        false
    }

    fn has_pending_writes(&self) -> bool {
        false
    }

    fn pending_commit_pages(&self) -> Result<Vec<PageNumber>> {
        Ok(Vec::new())
    }

    fn rollback<'a>(&'a mut self, _cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async { Ok(()) }
    }

    fn record_write_witness(&mut self, _cx: &Cx, _key: fsqlite_types::WitnessKey) {}

    fn savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        self.savepoint_names.push(name.to_owned());
        Ok(())
    }

    fn release_savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        if let Some(pos) = self.savepoint_names.iter().rposition(|n| n == name) {
            self.savepoint_names.truncate(pos);
            Ok(())
        } else {
            Err(fsqlite_error::FrankenError::internal(format!(
                "no savepoint named '{name}'"
            )))
        }
    }

    fn rollback_to_savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        if let Some(pos) = self.savepoint_names.iter().rposition(|n| n == name) {
            self.savepoint_names.truncate(pos + 1);
            Ok(())
        } else {
            Err(fsqlite_error::FrankenError::internal(format!(
                "no savepoint named '{name}'"
            )))
        }
    }
}

/// In-memory pager mock exported for cross-crate tests that need zero-filled
/// pages and durable writes within a transaction.
#[derive(Debug, Default, Clone, Copy)]
pub struct MemoryMockMvccPager;

impl sealed::Sealed for MemoryMockMvccPager {}

impl MvccPager for MemoryMockMvccPager {
    type Txn = MemoryMockTransaction;

    fn begin<'a>(
        &'a self,
        _cx: &'a Cx,
        _mode: TransactionMode,
    ) -> impl Future<Output = Result<Self::Txn>> + 'a {
        async {
            Ok(MemoryMockTransaction {
                committed: false,
                next_page: 2,
                pages: HashMap::new(),
                savepoints: Vec::new(),
                secure_delete_mode: SecureDeleteMode::Off,
            })
        }
    }

    fn journal_mode(&self) -> JournalMode {
        JournalMode::Delete
    }

    fn is_readonly(&self) -> bool {
        false
    }

    fn set_journal_mode<'a>(
        &'a self,
        _cx: &'a Cx,
        mode: JournalMode,
    ) -> impl Future<Output = Result<JournalMode>> + 'a {
        async move { Ok(mode) }
    }

    fn set_wal_backend(&self, _backend: Box<dyn WalBackend>) -> Result<()> {
        Ok(())
    }

    fn set_rollback_cleanup(&self, _cleanup: RollbackCleanup) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct MemoryMockSavepoint {
    name: String,
    next_page: u32,
    pages: HashMap<PageNumber, PageData>,
}

/// In-memory transaction mock that returns zero-filled pages until written and
/// preserves writes for subsequent reads.
#[derive(Debug, Clone)]
pub struct MemoryMockTransaction {
    committed: bool,
    next_page: u32,
    pages: HashMap<PageNumber, PageData>,
    savepoints: Vec<MemoryMockSavepoint>,
    secure_delete_mode: SecureDeleteMode,
}

impl sealed::Sealed for MemoryMockTransaction {}

impl TransactionHandle for MemoryMockTransaction {
    fn secure_delete_mode(&self) -> SecureDeleteMode {
        self.secure_delete_mode
    }

    fn set_secure_delete_mode(&mut self, mode: SecureDeleteMode) {
        self.secure_delete_mode = mode;
    }

    fn get_page<'a>(
        &'a self,
        _cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a {
        async move {
            Ok(self
                .pages
                .get(&page_no)
                .cloned()
                .unwrap_or_else(|| PageData::zeroed(fsqlite_types::PageSize::default())))
        }
    }

    fn write_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        page_no: PageNumber,
        data: &'a [u8],
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = false;
            let page_size = fsqlite_types::PageSize::default().as_usize();
            let mut page = vec![0_u8; page_size];
            let copy_len = data.len().min(page_size);
            page[..copy_len].copy_from_slice(&data[..copy_len]);
            self.pages.insert(page_no, PageData::from_vec(page));
            Ok(())
        }
    }

    fn write_page_data<'a>(
        &'a mut self,
        _cx: &'a Cx,
        page_no: PageNumber,
        data: PageData,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = false;
            let page_size = fsqlite_types::PageSize::default().as_usize();
            let mut page = vec![0_u8; page_size];
            let copy_len = data.len().min(page_size);
            page[..copy_len].copy_from_slice(&data.as_bytes()[..copy_len]);
            self.pages.insert(page_no, PageData::from_vec(page));
            Ok(())
        }
    }

    fn allocate_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
    ) -> impl Future<Output = Result<PageNumber>> + 'a {
        async move {
            self.committed = false;
            let page = PageNumber::new(self.next_page)
                .expect("mock allocator must always produce non-zero page numbers");
            self.next_page += 1;
            self.pages
                .entry(page)
                .or_insert_with(|| PageData::zeroed(fsqlite_types::PageSize::default()));
            Ok(page)
        }
    }

    fn free_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = false;
            self.pages.remove(&page_no);
            Ok(())
        }
    }

    fn commit<'a>(&'a mut self, _cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = true;
            Ok(())
        }
    }

    fn pager_commit_state(&self) -> PagerCommitState {
        if self.committed {
            PagerCommitState::Committed
        } else {
            PagerCommitState::NotCommitted
        }
    }

    fn is_writer(&self) -> bool {
        !self.pages.is_empty()
    }

    fn has_pending_writes(&self) -> bool {
        !self.committed && !self.pages.is_empty()
    }

    fn pending_commit_pages(&self) -> Result<Vec<PageNumber>> {
        let mut pages = self.pages.keys().copied().collect::<Vec<_>>();
        pages.sort_unstable();
        Ok(pages)
    }

    fn rollback<'a>(&'a mut self, _cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async move {
            self.committed = false;
            self.next_page = 2;
            self.pages.clear();
            self.savepoints.clear();
            Ok(())
        }
    }

    fn record_write_witness(&mut self, _cx: &Cx, _key: fsqlite_types::WitnessKey) {}

    fn savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        self.savepoints.push(MemoryMockSavepoint {
            name: name.to_owned(),
            next_page: self.next_page,
            pages: self.pages.clone(),
        });
        Ok(())
    }

    fn release_savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        if let Some(pos) = self.savepoints.iter().rposition(|sp| sp.name == name) {
            self.savepoints.truncate(pos);
            Ok(())
        } else {
            Err(fsqlite_error::FrankenError::internal(format!(
                "no savepoint named '{name}'"
            )))
        }
    }

    fn rollback_to_savepoint(&mut self, _cx: &Cx, name: &str) -> Result<()> {
        if let Some(pos) = self.savepoints.iter().rposition(|sp| sp.name == name) {
            let snapshot = self.savepoints[pos].clone();
            self.next_page = snapshot.next_page;
            self.pages = snapshot.pages;
            self.savepoints.truncate(pos + 1);
            Ok(())
        } else {
            Err(fsqlite_error::FrankenError::internal(format!(
                "no savepoint named '{name}'"
            )))
        }
    }
}

/// Transaction dispatcher used by upper layers.
///
/// Compatibility transactions are boxed so `TransactionKind` and
/// `Option<TransactionKind>` stay compact (`<= 24` bytes) when moved across
/// VDBE execution and `SharedTxnPageIo` drain/refill boundaries, while still
/// dispatching statically without a vtable; native ECS handles use a private
/// type-erased adapter that preserves their original owner and snapshot.
pub enum TransactionKind {
    /// In-memory pager transaction (`:memory:` databases).
    Memory(Box<SimpleTransaction<MemoryVfs>>),
    /// Linux io_uring pager transaction.
    #[cfg(all(feature = "native", target_os = "linux"))]
    IoUring(Box<SimpleTransaction<IoUringVfs>>),
    /// Unix filesystem pager transaction.
    #[cfg(all(feature = "native", unix))]
    Unix(Box<SimpleTransaction<UnixVfs>>),
    /// Windows filesystem pager transaction.
    #[cfg(all(feature = "native", target_os = "windows"))]
    Windows(Box<SimpleTransaction<WindowsVfs>>),
    /// Caller-provided VFS pager transaction (type-erased via [`DynVfs`]).
    Custom(Box<SimpleTransaction<DynVfs>>),
    /// Native ECS transaction, never a compatibility WAL or memory mock.
    Native(crate::native::dispatch::NativeTransactionDispatch),
    /// Generic mock transaction used by cross-crate tests.
    Mock(Box<MockTransaction>),
    /// In-memory mock transaction used by cross-crate tests.
    MemoryMock(Box<MemoryMockTransaction>),
    /// bd-perf: Sentinel used by SharedTxnPageIo::drain() when the real
    /// transaction is extracted while retaining cursor Arc references.
    /// Any page read/write through this variant panics — it should only
    /// exist transiently between drain and the next refill.
    Drained,
}

// bd-fpr5g lever 3: keep TransactionKind and Option<TransactionKind> compact
// so moving the active transaction across execute_table_program /
// SharedTxnPageIo::refill / drain_transaction copies <= 24 bytes instead of
// ~1.5 KiB per VDBE program invocation.
const _: () = assert!(std::mem::size_of::<TransactionKind>() <= 24);
const _: () = assert!(std::mem::size_of::<Option<TransactionKind>>() <= 24);

impl std::fmt::Debug for TransactionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Memory(_) => f.write_str("TransactionKind::Memory"),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(_) => f.write_str("TransactionKind::IoUring"),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(_) => f.write_str("TransactionKind::Unix"),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(_) => f.write_str("TransactionKind::Windows"),
            Self::Custom(_) => f.write_str("TransactionKind::Custom"),
            Self::Native(_) => f.write_str("TransactionKind::Native"),
            Self::Mock(_) => f.write_str("TransactionKind::Mock"),
            Self::MemoryMock(_) => f.write_str("TransactionKind::MemoryMock"),
            Self::Drained => f.write_str("TransactionKind::Drained"),
        }
    }
}

impl TransactionKind {
    /// Record an SQL dependency on mutable file header values. The
    /// serializable policy captured at BEGIN decides whether to validate it.
    pub fn record_header_read(&mut self, field: fsqlite_wal::group_commit::HeaderField) {
        match self {
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.header_reads.record(field),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.header_reads.record(field),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.header_reads.record(field),
            Self::Custom(txn) => txn.header_reads.record(field),
            Self::Memory(_) | Self::Native(_) | Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => {
                let _ = field;
            }
        }
    }

    /// Supply the concurrent session's BEGIN-policy read set at commit.
    /// Only file-backed compatibility WAL transactions need this second
    /// check, since the in-process SSI registry cannot see other processes.
    pub fn set_wal_serializable_reads(&mut self, pages: impl Iterator<Item = PageNumber>) {
        match self {
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.set_wal_serializable_reads(pages),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.set_wal_serializable_reads(pages),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.set_wal_serializable_reads(pages),
            Self::Custom(txn) => txn.set_wal_serializable_reads(pages),
            Self::Memory(_) | Self::Native(_) | Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => {
                let _ = pages;
            }
        }
    }

    /// Whether this handle uses native ECS page addresses and durability.
    /// Native tombstones/holes are not a reusable SQLite freelist; consumers
    /// must not infer dense-file integrity or journal policy from the extent.
    #[must_use]
    pub const fn is_native(&self) -> bool {
        matches!(self, Self::Native(_))
    }

    /// Release all per-transaction resources from a cleanly finished pager
    /// transaction and report whether its boxed shell is safe to park for
    /// reuse on a subsequent `begin` (`bd-ih8ak`).
    #[must_use]
    pub fn prepare_for_recycle(&mut self) -> bool {
        match self {
            Self::Memory(txn) => txn.prepare_for_recycle(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.prepare_for_recycle(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.prepare_for_recycle(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.prepare_for_recycle(),
            Self::Custom(txn) => txn.prepare_for_recycle(),
            Self::Native(_) | Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => false,
        }
    }

    /// The pager's live free-page set for this transaction (see
    /// [`SimpleTransaction::live_freelist_pages`]). Used by `PRAGMA
    /// integrity_check` (GH#113) to validate page ownership against the
    /// authoritative in-transaction freelist rather than the deferred,
    /// commit-time on-disk trunk. Mock and drained variants have no freelist
    /// projection and return an empty set. Native ECS also returns an empty
    /// reusable freelist: versioned tombstones are retained, not recycled.
    #[must_use]
    pub fn live_freelist_pages(&self) -> Vec<PageNumber> {
        match self {
            Self::Memory(txn) => txn.live_freelist_pages(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.live_freelist_pages(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.live_freelist_pages(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.live_freelist_pages(),
            Self::Custom(txn) => txn.live_freelist_pages(),
            Self::Native(_) => Vec::new(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => Vec::new(),
        }
    }

    /// Free-page ownership over the full live integrity extent. Catalog
    /// reload continues to use [`Self::live_freelist_pages`].
    /// Native ECS does not expose its sparse address space as a dense SQLite
    /// freelist; use [`Self::is_native`] before applying dense-file checks.
    #[must_use]
    pub fn live_integrity_freelist_pages(&self) -> Vec<PageNumber> {
        match self {
            Self::Memory(txn) => txn.live_integrity_freelist_pages(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.live_integrity_freelist_pages(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.live_integrity_freelist_pages(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.live_integrity_freelist_pages(),
            Self::Custom(txn) => txn.live_integrity_freelist_pages(),
            Self::Native(_) => Vec::new(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => Vec::new(),
        }
    }

    /// Transaction-private page reservations, separate from reusable free
    /// pages (see [`SimpleTransaction::live_reserved_pages`]). Mock and drained
    /// transactions have no private allocator reservations.
    #[must_use]
    pub fn live_reserved_pages(&self) -> Vec<PageNumber> {
        match self {
            Self::Memory(txn) => txn.live_reserved_pages(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.live_reserved_pages(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.live_reserved_pages(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.live_reserved_pages(),
            Self::Custom(txn) => txn.live_reserved_pages(),
            Self::Native(txn) => txn.live_reserved_pages(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => Vec::new(),
        }
    }

    /// The in-transaction database size in pages (see
    /// [`SimpleTransaction::live_db_size`]). Used as the page-extent bound by
    /// `PRAGMA integrity_check` (GH#113) so the walk does not flag pages
    /// allocated this transaction as past the end of the database. Mock and
    /// drained variants return 0 (the caller falls back to the published size).
    #[must_use]
    pub fn live_db_size(&self) -> u32 {
        match self {
            Self::Memory(txn) => txn.live_db_size(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.live_db_size(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.live_db_size(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.live_db_size(),
            Self::Custom(txn) => txn.live_db_size(),
            Self::Native(txn) => txn.live_db_size(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => 0,
        }
    }

    /// The fixed database-size bound captured by this transaction's pager
    /// snapshot. Mock and drained variants do not expose a pager snapshot and
    /// return 0 so callers can use an explicitly validated fallback.
    #[must_use]
    pub fn snapshot_db_size(&self) -> u32 {
        match self {
            Self::Memory(txn) => txn.snapshot_db_size(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.snapshot_db_size(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.snapshot_db_size(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.snapshot_db_size(),
            Self::Custom(txn) => txn.snapshot_db_size(),
            Self::Native(txn) => txn.snapshot_db_size(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => 0,
        }
    }

    /// Largest page visible through the fixed snapshot plus pages issued or
    /// staged by this transaction. Mock and drained variants return 0 so
    /// callers can use an explicitly validated fallback.
    #[must_use]
    pub fn visible_db_size_bound(&self) -> u32 {
        match self {
            Self::Memory(txn) => txn.visible_db_size_bound(),
            #[cfg(all(feature = "native", target_os = "linux"))]
            Self::IoUring(txn) => txn.visible_db_size_bound(),
            #[cfg(all(feature = "native", unix))]
            Self::Unix(txn) => txn.visible_db_size_bound(),
            #[cfg(all(feature = "native", target_os = "windows"))]
            Self::Windows(txn) => txn.visible_db_size_bound(),
            Self::Custom(txn) => txn.visible_db_size_bound(),
            Self::Native(txn) => txn.visible_db_size_bound(),
            Self::Mock(_) | Self::MemoryMock(_) | Self::Drained => 0,
        }
    }
}

macro_rules! dispatch_transaction_kind {
    ($value:expr, $txn:ident => $body:expr) => {
        match $value {
            TransactionKind::Memory($txn) => $body,
            #[cfg(all(feature = "native", target_os = "linux"))]
            TransactionKind::IoUring($txn) => $body,
            #[cfg(all(feature = "native", unix))]
            TransactionKind::Unix($txn) => $body,
            #[cfg(all(feature = "native", target_os = "windows"))]
            TransactionKind::Windows($txn) => $body,
            TransactionKind::Custom($txn) => $body,
            TransactionKind::Native($txn) => $body,
            TransactionKind::Mock($txn) => $body,
            TransactionKind::MemoryMock($txn) => $body,
            TransactionKind::Drained => {
                panic!("BUG: TransactionKind::Drained accessed while the transaction was extracted")
            }
        }
    };
}

impl From<SimpleTransaction<MemoryVfs>> for TransactionKind {
    fn from(txn: SimpleTransaction<MemoryVfs>) -> Self {
        Self::Memory(Box::new(txn))
    }
}

#[cfg(all(feature = "native", target_os = "linux"))]
impl From<SimpleTransaction<IoUringVfs>> for TransactionKind {
    fn from(txn: SimpleTransaction<IoUringVfs>) -> Self {
        Self::IoUring(Box::new(txn))
    }
}

#[cfg(all(feature = "native", unix))]
impl From<SimpleTransaction<UnixVfs>> for TransactionKind {
    fn from(txn: SimpleTransaction<UnixVfs>) -> Self {
        Self::Unix(Box::new(txn))
    }
}

#[cfg(all(feature = "native", target_os = "windows"))]
impl From<SimpleTransaction<WindowsVfs>> for TransactionKind {
    fn from(txn: SimpleTransaction<WindowsVfs>) -> Self {
        Self::Windows(Box::new(txn))
    }
}

impl From<SimpleTransaction<DynVfs>> for TransactionKind {
    fn from(txn: SimpleTransaction<DynVfs>) -> Self {
        Self::Custom(Box::new(txn))
    }
}

impl From<MockTransaction> for TransactionKind {
    fn from(txn: MockTransaction) -> Self {
        Self::Mock(Box::new(txn))
    }
}

impl From<MemoryMockTransaction> for TransactionKind {
    fn from(txn: MemoryMockTransaction) -> Self {
        Self::MemoryMock(Box::new(txn))
    }
}

impl sealed::Sealed for TransactionKind {}

impl TransactionHandle for TransactionKind {
    fn secure_delete_mode(&self) -> SecureDeleteMode {
        dispatch_transaction_kind!(self, txn => txn.secure_delete_mode())
    }

    fn set_secure_delete_mode(&mut self, mode: SecureDeleteMode) {
        dispatch_transaction_kind!(self, txn => txn.set_secure_delete_mode(mode));
    }

    fn set_max_page_count(&mut self, max_page_count: u32) {
        dispatch_transaction_kind!(self, txn => txn.set_max_page_count(max_page_count));
    }

    fn refuse_stale_snapshot_at_first_write(&mut self) {
        dispatch_transaction_kind!(self, txn => txn.refuse_stale_snapshot_at_first_write());
    }

    fn note_freed_page_zeroed(&mut self, page_no: PageNumber) {
        dispatch_transaction_kind!(self, txn => txn.note_freed_page_zeroed(page_no));
    }

    // These TransactionKind dispatch sites show up in self-time profiles.
    // Routing them through `with_handle` / `with_handle_mut` coerces the
    // concrete `&SimpleTransaction<V>` into `&dyn TransactionHandle` inside the
    // closure, so every call pays a vtable lookup. Inlining the match here lets
    // LLVM see the concrete type and dispatch statically; the rest of
    // `with_handle`'s callers are cold or shape-uniform enough to keep sharing
    // the smaller helper.
    fn get_page<'a>(
        &'a self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.get_page(cx, page_no).await) }
    }

    fn get_resident_page(&self, cx: &Cx, page_no: PageNumber) -> Option<Result<PageData>> {
        dispatch_transaction_kind!(self, txn => txn.get_resident_page(cx, page_no))
    }

    fn try_get_published_or_cached_page_sync(
        &self,
        cx: &Cx,
        page_no: PageNumber,
    ) -> Option<Result<PageData>> {
        dispatch_transaction_kind!(self, txn => txn.try_get_published_or_cached_page_sync(cx, page_no))
    }

    fn try_visit_resident_page_bytes_sync(
        &self,
        cx: &Cx,
        page_no: PageNumber,
        visitor: &mut dyn FnMut(&[u8]),
    ) -> Option<Result<()>> {
        dispatch_transaction_kind!(
            self,
            txn => txn.try_visit_resident_page_bytes_sync(cx, page_no, visitor)
        )
    }

    fn get_nonresident_page<'a>(
        &'a self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<PageData>> + 'a {
        async move {
            dispatch_transaction_kind!(self, txn => txn.get_nonresident_page(cx, page_no).await)
        }
    }

    fn prefetch_page_hint(&self, cx: &Cx, page_no: PageNumber) {
        dispatch_transaction_kind!(self, txn => txn.prefetch_page_hint(cx, page_no));
    }

    fn forget_cached_page(&self, page_no: PageNumber) {
        dispatch_transaction_kind!(self, txn => txn.forget_cached_page(page_no));
    }

    fn write_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: &'a [u8],
    ) -> impl Future<Output = Result<()>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.write_page(cx, page_no, data).await) }
    }

    fn write_page_data<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
        data: PageData,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            dispatch_transaction_kind!(self, txn => txn.write_page_data(cx, page_no, data).await)
        }
    }

    fn try_write_page_data_sync(
        &mut self,
        cx: &Cx,
        page_no: PageNumber,
        data: PageData,
    ) -> Result<Option<PageData>> {
        dispatch_transaction_kind!(self, txn => txn.try_write_page_data_sync(cx, page_no, data))
    }

    fn try_stage_resident_page_and_mutate_sync(
        &mut self,
        cx: &Cx,
        page_no: PageNumber,
        mutate: &mut dyn FnMut(&mut [u8]),
    ) -> Result<bool> {
        dispatch_transaction_kind!(
            self,
            txn => txn.try_stage_resident_page_and_mutate_sync(cx, page_no, mutate)
        )
    }

    fn try_stage_resident_page_and_mutate_checked_sync(
        &mut self,
        cx: &Cx,
        page_no: PageNumber,
        check: &mut dyn FnMut(&[u8]) -> bool,
        mutate: &mut dyn FnMut(&mut [u8]),
    ) -> Result<bool> {
        dispatch_transaction_kind!(
            self,
            txn => txn.try_stage_resident_page_and_mutate_checked_sync(cx, page_no, check, mutate)
        )
    }

    fn try_mutate_staged_page_bytes_sync(
        &mut self,
        page_no: PageNumber,
        mutate: &mut dyn FnMut(&mut [u8]) -> bool,
    ) -> bool {
        dispatch_transaction_kind!(
            self,
            txn => txn.try_mutate_staged_page_bytes_sync(page_no, mutate)
        )
    }

    fn try_mutate_staged_page_data(
        &mut self,
        page_no: PageNumber,
        f: &mut dyn FnMut(&mut PageData),
    ) -> bool {
        dispatch_transaction_kind!(self, txn => txn.try_mutate_staged_page_data(page_no, f))
    }

    fn staged_page_image_token(&self, page_no: PageNumber) -> Option<u64> {
        dispatch_transaction_kind!(self, txn => txn.staged_page_image_token(page_no))
    }

    fn write_epoch(&self) -> Option<u64> {
        dispatch_transaction_kind!(self, txn => txn.write_epoch())
    }

    fn allocate_page<'a>(
        &'a mut self,
        cx: &'a Cx,
    ) -> impl Future<Output = Result<PageNumber>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.allocate_page(cx).await) }
    }

    fn free_page<'a>(
        &'a mut self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.free_page(cx, page_no).await) }
    }

    fn commit<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.commit(cx).await) }
    }

    fn try_commit_sync(&mut self, cx: &Cx) -> Option<Result<()>> {
        dispatch_transaction_kind!(self, txn => txn.try_commit_sync(cx))
    }

    fn pager_commit_state(&self) -> PagerCommitState {
        dispatch_transaction_kind!(self, txn => txn.pager_commit_state())
    }

    fn settle_commit<'a>(
        &'a mut self,
        cx: &'a Cx,
    ) -> impl Future<Output = Result<PagerCommitState>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.settle_commit(cx).await) }
    }

    fn commit_and_retain<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<bool>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.commit_and_retain(cx).await) }
    }

    fn is_writer(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.is_writer())
    }

    fn has_pending_writes(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.has_pending_writes())
    }

    fn snapshot_page_reader(&self) -> Option<crate::snapshot_reader::SnapshotPageReader> {
        dispatch_transaction_kind!(self, txn => txn.snapshot_page_reader())
    }

    fn snapshot_page_reader_refusing_own_writes(
        &self,
    ) -> Option<crate::snapshot_reader::SnapshotPageReader> {
        dispatch_transaction_kind!(self, txn => txn.snapshot_page_reader_refusing_own_writes())
    }

    fn published_visible_commit_seq_hint(&self) -> Option<fsqlite_types::CommitSeq> {
        dispatch_transaction_kind!(self, txn => txn.published_visible_commit_seq_hint())
    }

    fn committed_commit_seq(&self) -> Option<fsqlite_types::CommitSeq> {
        dispatch_transaction_kind!(self, txn => txn.committed_commit_seq())
    }

    fn pending_commit_pages(&self) -> Result<Vec<PageNumber>> {
        dispatch_transaction_kind!(self, txn => txn.pending_commit_pages())
    }

    fn pending_conflict_pages(&self) -> Result<Vec<PageNumber>> {
        dispatch_transaction_kind!(self, txn => txn.pending_conflict_pages())
    }

    fn pending_conflict_pages_conservative(&self) -> Vec<PageNumber> {
        dispatch_transaction_kind!(self, txn => txn.pending_conflict_pages_conservative())
    }

    fn fill_pending_conflict_pages_conservative(
        &self,
        out: &mut smallvec::SmallVec<[PageNumber; 8]>,
    ) {
        dispatch_transaction_kind!(self, txn => txn.fill_pending_conflict_pages_conservative(out));
    }

    fn write_set_page_numbers(&self) -> Vec<PageNumber> {
        dispatch_transaction_kind!(self, txn => txn.write_set_page_numbers())
    }

    fn staged_write_page_bytes(&self, page_no: PageNumber) -> Option<Vec<u8>> {
        dispatch_transaction_kind!(self, txn => txn.staged_write_page_bytes(page_no))
    }

    fn snapshot_base_page_bytes(&self, page_no: PageNumber) -> Option<Vec<u8>> {
        dispatch_transaction_kind!(self, txn => txn.snapshot_base_page_bytes(page_no))
    }

    fn read_latest_committed_page_bytes<'a>(
        &'a self,
        cx: &'a Cx,
        page_no: PageNumber,
    ) -> impl Future<Output = Result<Option<Vec<u8>>>> + 'a {
        async move {
            dispatch_transaction_kind!(self, txn => txn.read_latest_committed_page_bytes(cx, page_no).await)
        }
    }

    fn apply_safe_merged_page(
        &mut self,
        page_no: PageNumber,
        merged_bytes: Vec<u8>,
        committed_base_bytes: Vec<u8>,
    ) -> Result<bool> {
        dispatch_transaction_kind!(
            self,
            txn => txn.apply_safe_merged_page(page_no, merged_bytes, committed_base_bytes)
        )
    }

    fn has_allocated_or_freed_pages(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.has_allocated_or_freed_pages())
    }

    fn is_page_dirty(&self, page_no: PageNumber) -> bool {
        dispatch_transaction_kind!(self, txn => txn.is_page_dirty(page_no))
    }

    fn page_one_in_pending_commit_surface(&self) -> Result<bool> {
        dispatch_transaction_kind!(self, txn => txn.page_one_in_pending_commit_surface())
    }

    fn page_size(&self) -> PageSize {
        dispatch_transaction_kind!(self, txn => txn.page_size())
    }

    fn allocate_page_requires_page_one_conflict_tracking(&self) -> Result<bool> {
        dispatch_transaction_kind!(self, txn => txn.allocate_page_requires_page_one_conflict_tracking())
    }

    fn free_page_requires_page_one_conflict_tracking(&self, page_no: PageNumber) -> Result<bool> {
        dispatch_transaction_kind!(self, txn => txn.free_page_requires_page_one_conflict_tracking(page_no))
    }

    fn write_page_requires_page_one_conflict_tracking(&self, page_no: PageNumber) -> Result<bool> {
        dispatch_transaction_kind!(self, txn => txn.write_page_requires_page_one_conflict_tracking(page_no))
    }

    fn rollback<'a>(&'a mut self, cx: &'a Cx) -> impl Future<Output = Result<()>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.rollback(cx).await) }
    }

    fn record_write_witness(&mut self, cx: &Cx, key: fsqlite_types::WitnessKey) {
        dispatch_transaction_kind!(self, txn => txn.record_write_witness(cx, key));
    }

    fn savepoint(&mut self, cx: &Cx, name: &str) -> Result<()> {
        dispatch_transaction_kind!(self, txn => txn.savepoint(cx, name))
    }

    fn release_savepoint(&mut self, cx: &Cx, name: &str) -> Result<()> {
        dispatch_transaction_kind!(self, txn => txn.release_savepoint(cx, name))
    }

    fn rollback_to_savepoint(&mut self, cx: &Cx, name: &str) -> Result<()> {
        dispatch_transaction_kind!(self, txn => txn.rollback_to_savepoint(cx, name))
    }

    fn auto_vacuum_mode(&self) -> fsqlite_types::AutoVacuumMode {
        dispatch_transaction_kind!(self, txn => txn.auto_vacuum_mode())
    }

    fn largest_root_page(&self) -> u32 {
        dispatch_transaction_kind!(self, txn => txn.largest_root_page())
    }

    fn pointer_map_page_sizes(&self) -> Option<(u32, u32)> {
        dispatch_transaction_kind!(self, txn => txn.pointer_map_page_sizes())
    }

    fn is_sole_writing_transaction(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.is_sole_writing_transaction())
    }

    fn sync_commit_may_run_beside_siblings(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.sync_commit_may_run_beside_siblings())
    }

    fn allocated_page_is_private_eof(&self, page_no: PageNumber) -> bool {
        dispatch_transaction_kind!(self, txn => txn.allocated_page_is_private_eof(page_no))
    }

    #[inline]
    fn has_freed_pages(&self) -> bool {
        dispatch_transaction_kind!(self, txn => txn.has_freed_pages())
    }

    fn is_page_freed(&self, page_no: PageNumber) -> bool {
        dispatch_transaction_kind!(self, txn => txn.is_page_freed(page_no))
    }

    fn note_raw_page_write(&mut self, page_no: PageNumber) {
        dispatch_transaction_kind!(self, txn => txn.note_raw_page_write(page_no));
    }

    fn set_auto_vacuum_state(
        &mut self,
        mode: fsqlite_types::AutoVacuumMode,
        largest_root_page: u32,
    ) {
        dispatch_transaction_kind!(self, txn => txn.set_auto_vacuum_state(mode, largest_root_page));
    }

    fn read_ptrmap_entry<'a>(
        &'a self,
        cx: &'a Cx,
        child_page: PageNumber,
    ) -> impl Future<Output = Result<fsqlite_types::PtrMapEntry>> + 'a {
        async move { dispatch_transaction_kind!(self, txn => txn.read_ptrmap_entry(cx, child_page).await) }
    }

    fn write_ptrmap_entry<'a>(
        &'a mut self,
        cx: &'a Cx,
        child_page: PageNumber,
        entry: fsqlite_types::PtrMapEntry,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            dispatch_transaction_kind!(self, txn => txn.write_ptrmap_entry(cx, child_page, entry).await)
        }
    }

    fn ensure_ptrmap_page_initialized<'a>(
        &'a mut self,
        cx: &'a Cx,
        ptrmap_page: PageNumber,
    ) -> impl Future<Output = Result<()>> + 'a {
        async move {
            dispatch_transaction_kind!(self, txn => txn.ensure_ptrmap_page_initialized(cx, ptrmap_page).await)
        }
    }

    fn claim_specific_free_page(&mut self, page_no: PageNumber) -> Result<bool> {
        dispatch_transaction_kind!(self, txn => txn.claim_specific_free_page(page_no))
    }

    fn apply_auto_vacuum_truncation(
        &mut self,
        new_db_size: u32,
        remaining_freelist: Vec<PageNumber>,
        relocated_src_pages: &[PageNumber],
    ) -> Result<()> {
        dispatch_transaction_kind!(
            self,
            txn => txn.apply_auto_vacuum_truncation(new_db_size, remaining_freelist, relocated_src_pages)
        )
    }
}

/// Test/mock checkpoint writer exported for cross-crate tests.
#[derive(Debug, Default, Clone, Copy)]
pub struct MockCheckpointPageWriter;

impl sealed::Sealed for MockCheckpointPageWriter {}

impl CheckpointPageWriter for MockCheckpointPageWriter {
    fn write_page<'a>(
        &'a mut self,
        _cx: &'a Cx,
        _page_no: PageNumber,
        _data: &'a [u8],
    ) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn truncate<'a>(&'a mut self, _cx: &'a Cx, _n_pages: u32) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }

    fn sync<'a>(&'a mut self, _cx: &'a Cx) -> WalFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use fsqlite_vfs::VfsWriteCompletionState;
    use std::task::Poll;

    // -- Unit tests --

    const fn test_wal_generation_identity() -> WalGenerationIdentity {
        WalGenerationIdentity {
            checkpoint_seq: 0,
            salts: fsqlite_wal::checksum::WalSalts { salt1: 0, salt2: 0 },
        }
    }

    struct PendingTrackedWalBackend;

    impl WalBackend for PendingTrackedWalBackend {
        fn append_frame<'a>(
            &'a mut self,
            _cx: &'a Cx,
            _page_number: u32,
            _page_data: &'a [u8],
            _db_size_if_commit: u32,
        ) -> WalFuture<'a, ()> {
            Box::pin(std::future::pending())
        }

        fn read_page<'a>(
            &'a mut self,
            _cx: &'a Cx,
            _page_number: u32,
        ) -> WalFuture<'a, Option<Vec<u8>>> {
            Box::pin(async { Ok(None) })
        }

        fn sync(&mut self, _cx: &Cx) -> Result<()> {
            Ok(())
        }

        fn frame_count(&self) -> usize {
            0
        }

        fn checkpoint<'a>(
            &'a mut self,
            _cx: &'a Cx,
            mode: CheckpointMode,
            _writer: &'a mut dyn CheckpointPageWriter,
            _backfilled_frames: u32,
            _oldest_reader_frame: Option<u32>,
        ) -> WalFuture<'a, CheckpointResult> {
            Box::pin(async move {
                Ok(CheckpointResult {
                    total_frames: 0,
                    frames_backfilled: 0,
                    completed: true,
                    wal_was_reset: false,
                    requested_mode: mode,
                    effective_mode: mode,
                })
            })
        }
    }

    #[test]
    fn tracked_default_marks_unpolled_drop_terminal_error() {
        let cx = Cx::new();
        let data = [0_u8; 16];
        let frames = [WalFrameRef {
            page_number: 1,
            page_data: &data,
            db_size_if_commit: 1,
        }];
        let completion = VfsWriteCompletion::new();
        let mut backend = PendingTrackedWalBackend;

        let future = backend.append_frames_tracked(&cx, &frames, completion.clone());
        assert_eq!(completion.state(), VfsWriteCompletionState::Pending);
        drop(future);
        assert_eq!(completion.state(), VfsWriteCompletionState::Error);
    }

    #[test]
    fn tracked_default_marks_polled_drop_terminal_error() {
        let cx = Cx::new();
        let data = [0_u8; 16];
        let frames = [WalFrameRef {
            page_number: 1,
            page_data: &data,
            db_size_if_commit: 1,
        }];
        let completion = VfsWriteCompletion::new();
        let mut backend = PendingTrackedWalBackend;
        let mut future = Box::pin(backend.append_frames_tracked(&cx, &frames, completion.clone()));

        let polled = std::future::poll_fn(|poll_cx| {
            assert!(future.as_mut().poll(poll_cx).is_pending());
            Poll::Ready(())
        });
        let runtime = asupersync::runtime::RuntimeBuilder::current_thread()
            .blocking_threads(1, 1)
            .build()
            .expect("tracked-default test runtime should build");
        runtime.block_on(polled);
        assert_eq!(completion.state(), VfsWriteCompletionState::Pending);
        drop(future);
        assert_eq!(completion.state(), VfsWriteCompletionState::Error);
    }

    #[test]
    fn test_pager_trait_is_sealed_mock_impl() {
        asupersync::test_utils::run_test(|| async {
            // This compiles because MockPager is in the same crate.
            // External crates cannot impl Sealed, so they cannot impl MvccPager.
            let pager = MockMvccPager;
            let cx = Cx::new();
            let _txn = pager.begin(&cx, TransactionMode::Deferred).await.unwrap();
        });
    }

    #[test]
    fn test_mvccpager_begin_commit_rollback_signatures() {
        asupersync::test_utils::run_test(|| async {
            let pager = MockMvccPager;
            let cx = Cx::new();

            // Begin takes &Cx and returns Result.
            let mut txn = pager.begin(&cx, TransactionMode::ReadOnly).await.unwrap();

            // All blocking/I/O methods take &Cx and return Result.
            let page_no = PageNumber::new(1).unwrap();
            let data = txn.get_page(&cx, page_no).await.unwrap();
            assert_eq!(
                u32::from_le_bytes(data.as_bytes()[..4].try_into().unwrap()),
                1
            );

            txn.write_page(&cx, page_no, &[0u8; 4096]).await.unwrap();
            let new_page = txn.allocate_page(&cx).await.unwrap();
            assert_eq!(new_page.get(), 2);
            txn.free_page(&cx, new_page).await.unwrap();

            txn.commit(&cx).await.unwrap();
        });
    }

    #[test]
    fn test_transaction_rollback_is_infallible() {
        asupersync::test_utils::run_test(|| async {
            let pager = MockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Deferred).await.unwrap();
            // Rollback should succeed without error.
            txn.rollback(&cx).await.unwrap();
        });
    }

    #[test]
    fn test_checkpoint_page_writer_signatures() {
        asupersync::test_utils::run_test(|| async {
            let mut writer = MockCheckpointPageWriter;
            let cx = Cx::new();
            let page1 = PageNumber::new(1).unwrap();

            writer.write_page(&cx, page1, &[0u8; 4096]).await.unwrap();
            writer.truncate(&cx, 10).await.unwrap();
            writer.sync(&cx).await.unwrap();
        });
    }

    #[test]
    fn test_transaction_mode_default_is_deferred() {
        assert_eq!(TransactionMode::default(), TransactionMode::Deferred);
    }

    #[test]
    fn test_open_traits_are_extensible() {
        // Vfs and VfsFile are open traits — external crates CAN implement them.
        // This test is in fsqlite-vfs, but we verify the concept:
        // sealed traits CANNOT be implemented externally.
        // Open traits CAN be implemented externally.
        //
        // Since we can't directly test "external crate fails to compile"
        // in a unit test, we verify that our mock impls compile and work.
        //
        // `MvccPager` uses `-> impl Future` in its method signatures, so it is
        // not dyn compatible; the bound is asserted generically instead.
        fn assert_is_mvcc_pager<P: MvccPager<Txn = MockTransaction>>(_pager: &P) {}
        let pager = MockMvccPager;
        assert_is_mvcc_pager(&pager);
    }

    #[test]
    fn test_memory_mock_transaction_persists_writes() {
        asupersync::test_utils::run_test(|| async {
            let pager = MemoryMockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Immediate).await.unwrap();
            let page_no = PageNumber::new(256).unwrap();

            let mut bytes = vec![0_u8; fsqlite_types::PageSize::default().as_usize()];
            bytes[0] = 0x0A;
            txn.write_page(&cx, page_no, &bytes).await.unwrap();

            let page = txn.get_page(&cx, page_no).await.unwrap();
            assert_eq!(page.as_bytes()[0], 0x0A);
            assert!(txn.has_pending_writes());
            assert!(txn.is_writer());
        });
    }

    #[test]
    fn test_memory_mock_transaction_commit_clears_pending_writes() {
        asupersync::test_utils::run_test(|| async {
            let pager = MemoryMockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Immediate).await.unwrap();
            let page_no = PageNumber::new(2).unwrap();

            txn.write_page(&cx, page_no, &[1_u8; 4096]).await.unwrap();
            assert!(txn.has_pending_writes());

            txn.commit(&cx).await.unwrap();
            assert!(
                !txn.has_pending_writes(),
                "committed mock transactions must not report pending writes"
            );
        });
    }

    #[test]
    fn test_memory_mock_transaction_rollback_resets_allocator() {
        asupersync::test_utils::run_test(|| async {
            let pager = MemoryMockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Immediate).await.unwrap();

            assert_eq!(txn.allocate_page(&cx).await.unwrap().get(), 2);
            assert_eq!(txn.allocate_page(&cx).await.unwrap().get(), 3);

            txn.rollback(&cx).await.unwrap();

            assert_eq!(
                txn.allocate_page(&cx).await.unwrap().get(),
                2,
                "rollback should restore the mock allocator to its initial state"
            );
        });
    }

    #[test]
    fn test_checkpoint_mode_default_is_passive() {
        assert_eq!(CheckpointMode::default(), CheckpointMode::Passive);
    }

    #[test]
    fn test_journal_mode_default_is_delete() {
        assert_eq!(JournalMode::default(), JournalMode::Delete);
    }

    #[test]
    fn test_wal_publication_snapshot_authoritative_when_index_full() {
        let snap = WalPublicationSnapshot {
            publication_seq: 1,
            generation: test_wal_generation_identity(),
            last_commit_frame: Some(10),
            commit_count: 5,
            latest_frame_entries: 10,
            index_is_partial: false,
        };
        assert!(
            snap.lookup_contract_is_authoritative(),
            "full index must be authoritative"
        );
    }

    #[test]
    fn test_wal_publication_snapshot_not_authoritative_when_partial() {
        let snap = WalPublicationSnapshot {
            publication_seq: 1,
            generation: test_wal_generation_identity(),
            last_commit_frame: None,
            commit_count: 0,
            latest_frame_entries: 0,
            index_is_partial: true,
        };
        assert!(
            !snap.lookup_contract_is_authoritative(),
            "partial index must not be authoritative"
        );
    }

    #[test]
    fn test_prepared_wal_frame_batch_frame_count_and_page_size() {
        let batch = PreparedWalFrameBatch {
            frame_size: 4120,
            page_data_offset: 24,
            big_endian_checksum: false,
            frame_metas: vec![
                PreparedWalFrameMeta {
                    page_number: 1,
                    db_size_if_commit: 0,
                },
                PreparedWalFrameMeta {
                    page_number: 2,
                    db_size_if_commit: 10,
                },
            ],
            checksum_transforms: Vec::new(),
            frame_bytes: vec![0u8; 4120 * 2],
            last_commit_frame_offset: Some(4120),
            finalized_for: None,
            finalized_running_checksum: None,
        };
        assert_eq!(batch.frame_count(), 2);
        assert_eq!(batch.page_size(), 4096);
    }

    #[test]
    fn test_prepared_wal_frame_batch_set_db_size_clears_finalized() {
        let mut batch = PreparedWalFrameBatch {
            frame_size: 32,
            page_data_offset: 8,
            big_endian_checksum: false,
            frame_metas: vec![PreparedWalFrameMeta {
                page_number: 1,
                db_size_if_commit: 0,
            }],
            checksum_transforms: Vec::new(),
            frame_bytes: vec![0u8; 32],
            last_commit_frame_offset: None,
            finalized_for: Some(PreparedWalFinalizationState {
                checkpoint_seq: 1,
                salt1: 0xAA,
                salt2: 0xBB,
                start_frame_index: 0,
                seed: PreparedWalChecksumSeed::default(),
            }),
            finalized_running_checksum: Some(PreparedWalChecksumSeed { s1: 1, s2: 2 }),
        };

        batch.set_db_size_if_commit(0, 42);

        assert_eq!(batch.frame_metas[0].db_size_if_commit, 42);
        assert!(
            batch.finalized_for.is_none(),
            "set_db_size_if_commit must invalidate finalized_for"
        );
        assert!(
            batch.finalized_running_checksum.is_none(),
            "set_db_size_if_commit must invalidate finalized_running_checksum"
        );
        let db_bytes = &batch.frame_bytes[4..8];
        assert_eq!(u32::from_be_bytes(db_bytes.try_into().unwrap()), 42);
    }

    #[test]
    fn test_mock_release_savepoint_unknown_name_returns_error() {
        asupersync::test_utils::run_test(|| async {
            let pager = MockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Deferred).await.unwrap();

            let result = txn.release_savepoint(&cx, "nonexistent");
            assert!(result.is_err(), "releasing unknown savepoint must fail");
        });
    }

    #[test]
    fn test_memory_mock_savepoint_rollback_restores_pages() {
        asupersync::test_utils::run_test(|| async {
            let pager = MemoryMockMvccPager;
            let cx = Cx::new();
            let mut txn = pager.begin(&cx, TransactionMode::Immediate).await.unwrap();

            let p1 = PageNumber::new(1).unwrap();
            let page_size = fsqlite_types::PageSize::default().as_usize();
            let mut data_a = vec![0u8; page_size];
            data_a[0] = 0xAA;
            txn.write_page(&cx, p1, &data_a).await.unwrap();

            txn.savepoint(&cx, "sp1").unwrap();

            let mut data_b = vec![0u8; page_size];
            data_b[0] = 0xBB;
            txn.write_page(&cx, p1, &data_b).await.unwrap();
            assert_eq!(txn.get_page(&cx, p1).await.unwrap().as_bytes()[0], 0xBB);

            txn.rollback_to_savepoint(&cx, "sp1").unwrap();
            assert_eq!(
                txn.get_page(&cx, p1).await.unwrap().as_bytes()[0],
                0xAA,
                "rollback_to_savepoint must restore page state"
            );
        });
    }

    #[test]
    fn test_transaction_mode_default_trait_contract_is_deferred() {
        assert_eq!(TransactionMode::default(), TransactionMode::Deferred);
    }

    #[test]
    fn test_checkpoint_result_fields() {
        let result = CheckpointResult {
            total_frames: 100,
            frames_backfilled: 80,
            completed: false,
            wal_was_reset: false,
            requested_mode: CheckpointMode::Full,
            effective_mode: CheckpointMode::Passive,
        };
        assert_eq!(result.total_frames, 100);
        assert_eq!(result.frames_backfilled, 80);
        assert!(!result.completed);
        assert_ne!(result.requested_mode, result.effective_mode);
    }

    #[test]
    fn test_journal_mode_debug_clone_copy_eq() {
        let a = JournalMode::Wal;
        let b = a;
        assert_eq!(a, b);
        assert_ne!(JournalMode::Delete, JournalMode::Wal);
        let dbg = format!("{a:?}");
        assert!(dbg.contains("Wal"));
    }

    #[test]
    fn test_checkpoint_result_clone_debug() {
        let result = CheckpointResult {
            total_frames: 50,
            frames_backfilled: 50,
            completed: true,
            wal_was_reset: true,
            requested_mode: CheckpointMode::Truncate,
            effective_mode: CheckpointMode::Truncate,
        };
        let cloned = result.clone();
        assert_eq!(result, cloned);
        let dbg = format!("{result:?}");
        assert!(dbg.contains("CheckpointResult"));
        assert!(dbg.contains("Truncate"));
        assert!(dbg.contains("wal_was_reset"));
    }

    #[test]
    fn test_wal_publication_snapshot_clone_copy_debug() {
        let snap = WalPublicationSnapshot {
            publication_seq: 42,
            generation: test_wal_generation_identity(),
            last_commit_frame: Some(100),
            commit_count: 7,
            latest_frame_entries: 50,
            index_is_partial: false,
        };
        let copied = snap;
        assert_eq!(copied, snap);
        let dbg = format!("{snap:?}");
        assert!(dbg.contains("WalPublicationSnapshot"));
        assert!(dbg.contains("publication_seq"));
        assert!(dbg.contains("42"));
    }

    #[test]
    fn test_checkpoint_mode_all_variants_debug() {
        for (mode, expected) in [
            (CheckpointMode::Passive, "Passive"),
            (CheckpointMode::Full, "Full"),
            (CheckpointMode::Restart, "Restart"),
            (CheckpointMode::Truncate, "Truncate"),
        ] {
            let dbg = format!("{mode:?}");
            assert!(dbg.contains(expected), "expected {expected} in {dbg}");
            let copy = mode;
            assert_eq!(mode, copy);
        }
    }

    #[test]
    fn test_prepared_wal_frame_batch_page_data_and_frame_slice() {
        let frame_size = 32;
        let page_data_offset = 8;
        let mut frame_bytes = vec![0u8; frame_size * 2];
        frame_bytes[8] = 0xAA;
        frame_bytes[frame_size + 8] = 0xBB;

        let batch = PreparedWalFrameBatch {
            frame_size,
            page_data_offset,
            big_endian_checksum: false,
            frame_metas: vec![
                PreparedWalFrameMeta {
                    page_number: 1,
                    db_size_if_commit: 0,
                },
                PreparedWalFrameMeta {
                    page_number: 2,
                    db_size_if_commit: 5,
                },
            ],
            checksum_transforms: Vec::new(),
            frame_bytes,
            last_commit_frame_offset: None,
            finalized_for: None,
            finalized_running_checksum: None,
        };

        assert_eq!(batch.page_data(0)[0], 0xAA);
        assert_eq!(batch.page_data(1)[0], 0xBB);
        assert_eq!(batch.frame_slice(0).len(), frame_size);
        assert_eq!(batch.frame_slice(1).len(), frame_size);

        let refs = batch.frame_refs();
        assert_eq!(refs.len(), 2);
        assert_eq!(refs[0].page_number, 1);
        assert_eq!(refs[1].db_size_if_commit, 5);
        assert_eq!(refs[0].page_data[0], 0xAA);
        assert_eq!(refs[1].page_data[0], 0xBB);
    }

    #[test]
    fn prepared_wal_frame_meta_debug_clone_copy_eq() {
        let a = PreparedWalFrameMeta {
            page_number: 5,
            db_size_if_commit: 0,
        };
        let b = PreparedWalFrameMeta {
            page_number: 5,
            db_size_if_commit: 10,
        };
        let copied = a;
        assert_eq!(copied, a);
        assert_ne!(a, b);
        let dbg = format!("{a:?}");
        assert!(dbg.contains("PreparedWalFrameMeta"));
        assert!(dbg.contains("5"));
    }

    #[test]
    fn prepared_wal_checksum_seed_default_and_eq() {
        let def = PreparedWalChecksumSeed::default();
        assert_eq!(def.s1, 0);
        assert_eq!(def.s2, 0);
        let other = PreparedWalChecksumSeed { s1: 1, s2: 2 };
        assert_ne!(def, other);
        let copied = other;
        assert_eq!(copied, other);
        let dbg = format!("{def:?}");
        assert!(dbg.contains("PreparedWalChecksumSeed"));
    }

    #[test]
    fn prepared_wal_finalization_state_default_and_eq() {
        let def = PreparedWalFinalizationState::default();
        assert_eq!(def.checkpoint_seq, 0);
        assert_eq!(def.salt1, 0);
        assert_eq!(def.salt2, 0);
        assert_eq!(def.start_frame_index, 0);
        assert_eq!(def.seed, PreparedWalChecksumSeed::default());
        let other = PreparedWalFinalizationState {
            checkpoint_seq: 1,
            salt1: 0xAA,
            salt2: 0xBB,
            start_frame_index: 42,
            seed: PreparedWalChecksumSeed { s1: 10, s2: 20 },
        };
        assert_ne!(def, other);
        let copied = other;
        assert_eq!(copied, other);
        let dbg = format!("{other:?}");
        assert!(dbg.contains("PreparedWalFinalizationState"));
    }

    #[test]
    fn transaction_mode_all_variants_debug_copy_eq() {
        let variants = [
            (TransactionMode::Deferred, "Deferred"),
            (TransactionMode::Immediate, "Immediate"),
            (TransactionMode::Exclusive, "Exclusive"),
            (TransactionMode::Concurrent, "Concurrent"),
            (TransactionMode::ReadOnly, "ReadOnly"),
        ];
        for (mode, expected) in &variants {
            let dbg = format!("{mode:?}");
            assert!(dbg.contains(expected), "expected {expected} in {dbg}");
            let copied = *mode;
            assert_eq!(copied, *mode);
        }
        assert_ne!(TransactionMode::Deferred, TransactionMode::Concurrent);
    }

    #[test]
    fn wal_frame_ref_debug_clone_copy() {
        let data = [0xABu8; 16];
        let frame = WalFrameRef {
            page_number: 3,
            page_data: &data,
            db_size_if_commit: 0,
        };
        let copied = frame;
        assert_eq!(copied.page_number, 3);
        assert_eq!(copied.page_data.len(), 16);
        assert_eq!(copied.db_size_if_commit, 0);
        let dbg = format!("{frame:?}");
        assert!(dbg.contains("WalFrameRef"));
    }

    #[test]
    fn mock_checkpoint_page_writer_default_and_trait_methods() {
        asupersync::test_utils::run_test(|| async {
            let mut writer = MockCheckpointPageWriter;
            let cx = Cx::new();
            let page = PageNumber::new(1).unwrap();
            writer.write_page(&cx, page, &[0u8; 4096]).await.unwrap();
            writer.truncate(&cx, 10).await.unwrap();
            writer.sync(&cx).await.unwrap();
            let dbg = format!("{writer:?}");
            assert!(dbg.contains("MockCheckpointPageWriter"));
        });
    }

    #[test]
    fn transaction_kind_drained_debug() {
        let kind = TransactionKind::Drained;
        let dbg = format!("{kind:?}");
        assert!(dbg.contains("Drained"));
    }

    #[test]
    fn transaction_kind_stays_compact_and_preserves_boxed_identity_across_moves() {
        assert!(
            std::mem::size_of::<TransactionKind>() <= 24,
            "TransactionKind grew to {} bytes",
            std::mem::size_of::<TransactionKind>()
        );
        assert!(
            std::mem::size_of::<Option<TransactionKind>>() <= 24,
            "Option<TransactionKind> grew to {} bytes",
            std::mem::size_of::<Option<TransactionKind>>()
        );

        asupersync::test_utils::run_test(|| async {
            let cx = Cx::new();
            let txn = MemoryMockMvccPager
                .begin(&cx, TransactionMode::Concurrent)
                .await
                .unwrap();
            let kind = TransactionKind::from(txn);
            let initial_ptr = match &kind {
                TransactionKind::MemoryMock(boxed) => {
                    std::ptr::from_ref::<MemoryMockTransaction>(boxed)
                }
                other => panic!("expected MemoryMock variant, got {other:?}"),
            };

            // Simulate the Connection -> SharedTxnPageIo::refill -> drain ->
            // Connection round-trip: moving TransactionKind must only transfer
            // the Box pointer without relocating the inner transaction state.
            let holder = std::cell::RefCell::new(TransactionKind::Drained);
            let prev = holder.replace(kind);
            assert!(matches!(prev, TransactionKind::Drained));
            let mut active = holder.replace(TransactionKind::Drained);
            let page_no = PageNumber::new(2).unwrap();
            let payload = vec![0x5Au8; PageSize::DEFAULT.as_usize()];
            active.write_page(&cx, page_no, &payload).await.unwrap();
            let read_back = active.get_page(&cx, page_no).await.unwrap();
            assert_eq!(read_back.as_bytes(), payload.as_slice());
            let prev2 = holder.replace(active);
            assert!(matches!(prev2, TransactionKind::Drained));
            let extracted = holder.replace(TransactionKind::Drained);
            let final_ptr = match &extracted {
                TransactionKind::MemoryMock(boxed) => {
                    std::ptr::from_ref::<MemoryMockTransaction>(boxed)
                }
                other => panic!("expected MemoryMock variant after drain, got {other:?}"),
            };
            assert_eq!(
                initial_ptr, final_ptr,
                "boxed TransactionKind must keep heap identity across refill/drain moves"
            );
        });
    }

    #[test]
    fn wal_publication_snapshot_authoritative_boundary() {
        let base = WalPublicationSnapshot {
            publication_seq: 1,
            generation: test_wal_generation_identity(),
            last_commit_frame: Some(10),
            commit_count: 5,
            latest_frame_entries: 10,
            index_is_partial: false,
        };
        assert!(base.lookup_contract_is_authoritative());
        let partial = WalPublicationSnapshot {
            index_is_partial: true,
            ..base
        };
        assert!(!partial.lookup_contract_is_authoritative());
    }
}
